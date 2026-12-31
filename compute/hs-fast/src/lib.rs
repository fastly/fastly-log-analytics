//! Native high-scale ClickHouse RowBinary + zstd encoder for request_facts batches.

mod blake2b;
mod cityhash;
mod cmcd_rollup;
mod derived_rb;
mod phase_b;
mod projections;
mod session_rollup;
mod sha1;
mod value_rollup;

use ahash::{AHashMap, AHashSet};
use phase_b::{HsFastPrepared, HsFastPreparedBatch};
use projections::{ProjectionConfig, ProjectionConfigJson};
use serde::Deserialize;
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::HashMap;
use std::slice;

const MAX_JSON_DEPTH: usize = 128;
const DEFAULT_URL_PROBE_NEEDLES: [&str; 20] = [
    "admin",
    ".env",
    ".git",
    "wp-",
    "phpmyadmin",
    "config",
    "backup",
    "shell",
    "passwd",
    "xmlrpc",
    "actuator",
    "console",
    "cgi-bin",
    ".php",
    ".asp",
    "../../",
    "swagger",
    "api-docs",
    "graphql",
    "debug",
];

#[derive(Deserialize)]
struct Config {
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
    #[serde(default)]
    request_key_actions: HashMap<String, u8>,
    #[serde(default)]
    vcl_enum_decode: Vec<(String, HashMap<String, String>)>,
    #[serde(default)]
    projection_keys: Vec<String>,
    #[serde(default)]
    promoted_v2_types: Vec<u8>,
    #[serde(default)]
    url_probe_needles: Option<Vec<String>>,
    #[serde(default)]
    projection_config: Option<ProjectionConfigJson>,
}

struct InsightSlot {
    name: String,
    slot_idx: Option<usize>,
    bit: u32,
}

/// Persistent encoder state cached across chunks to avoid re-parsing config or reallocating zstd state.
pub struct HsFastHandle {
    event_ns: [u8; 16],
    key_meta: AHashMap<String, KeyMeta>,
    insight_slots: Vec<InsightSlot>,
    waf_rule_bits: Vec<u32>,
    enc_idx: Option<usize>,
    ce_idx: Option<usize>,
    enc_captured_idx: Option<usize>,
    insight_captured_idx: Option<usize>,
    ptype_idx: Option<usize>,
    ts_ms_idx: Option<usize>,
    n_promoted: usize,
    promoted_v2_types: Vec<u8>,
    url_probe_needles: Vec<Box<[u8]>>,
    url_probe_min_len: usize,
    url_probe_first_mask: [u32; 256],
    url_probe_has_empty: bool,
    encoding_bit: u32,
    retrans_bit: u32,
    map_verified_bit: u32,
    ip_bit: u32,
    proxy_type_bit: u32,
    request_key_actions: AHashMap<String, u8>,
    vcl_enum_decode: Vec<(String, AHashMap<String, String>)>,
    projection_keys: AHashSet<String>,
    projection_config: Option<ProjectionConfig>,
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
    Map<String, Value>,            // 10: normalized/enriched row (minus drop-safe core keys)
    Option<Vec<(String, String)>>, // 11: normalized cmcd map pairs
    Option<String>,                // 12: raw_json when retrans verification is needed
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

fn build_key_meta_table(cfg: &Config) -> AHashMap<String, KeyMeta> {
    let mut table: AHashMap<String, KeyMeta> = AHashMap::with_capacity(
        cfg.promoted_keys.len()
            + cfg.presence_bits.len()
            + cfg.insight_bits.len()
            + cfg.core_keys.len()
            + 8,
    );
    for (i, k) in cfg.promoted_keys.iter().enumerate() {
        table.entry(k.clone()).or_default().promoted_idx = i as u32;
    }
    for (k, bit) in &cfg.presence_bits {
        table.entry(k.clone()).or_default().presence_bit |= *bit;
    }
    for (k, bit) in &cfg.insight_bits {
        table.entry(k.clone()).or_default().insight_bit |= *bit;
    }
    for k in &cfg.core_keys {
        table.entry(k.clone()).or_default().flags |= FLAG_CORE;
    }
    for (idx, (k, _)) in cfg.waf_rule_fields.iter().enumerate() {
        let entry = table.entry(k.clone()).or_default();
        entry.flags |= FLAG_WAF;
        entry.waf_idx = idx as u8;
    }
    for ignored in [
        "_fla_capture_v1",
        "_fla_encoding_captured_v1",
        "_fla_insight_capture_v1",
    ] {
        table.entry(ignored.to_owned()).or_default().flags |= FLAG_IGNORE_NESTED;
    }
    table.entry("p_type".to_owned()).or_default().flags |= FLAG_IS_PTYPE;
    table.entry("client_ip".to_owned()).or_default().flags |= FLAG_IS_CLIENT_IP;
    table
        .entry("content_encoding".to_owned())
        .or_default()
        .flags |= FLAG_IS_CONTENT_ENCODING;
    table
}

fn parse_counter_str(s: &str) -> Option<u64> {
    let mut b = s.as_bytes();
    while let Some(&b' ') = b.first() {
        b = &b[1..];
    }
    while let Some(&b' ') = b.last() {
        b = &b[..b.len() - 1];
    }
    let mut i = 0;
    while i < b.len() && b[i].is_ascii_digit() {
        i += 1;
    }
    if i == 0 {
        return None;
    }
    let digits = &b[..i];
    let rest = &b[i..];
    if !rest.is_empty()
        && (rest.len() < 2 || rest[0] != b'.' || !rest[1..].iter().all(|&c| c == b'0'))
    {
        return None;
    }
    let first_nonzero = digits
        .iter()
        .position(|&c| c != b'0')
        .unwrap_or(digits.len() - 1);
    let sig = &digits[first_nonzero..];
    if sig.len() > 19 {
        return None;
    }
    let mut val: u64 = 0;
    for &c in sig {
        val = val * 10 + (c - b'0') as u64;
    }
    (val < (1u64 << 63)).then_some(val)
}

fn retrans_counter_from_value(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                (i >= 0).then_some(i as u64)
            } else if n.as_u64().is_some() {
                // Larger than i64::MAX (2^63 - 1).
                None
            } else if let Some(f) = n.as_f64() {
                // Python formats floats >= 1e16 in scientific notation and -0.0 with '-', neither of which matches _COUNTER.
                if !f.is_finite()
                    || f < 0.0
                    || f.is_sign_negative()
                    || f >= 1e16
                    || f.fract() != 0.0
                {
                    None
                } else {
                    Some(f as u64)
                }
            } else {
                None
            }
        }
        Value::String(s) => parse_counter_str(s),
        _ => None,
    }
}

fn retrans_counter_from_row(
    row_obj: &Map<String, Value>,
    nested_obj: Option<&Map<String, Value>>,
) -> Option<u64> {
    let val = match row_obj.get("retrans") {
        Some(v) => Some(v),
        None => nested_obj.and_then(|no| no.get("retrans")),
    }?;
    retrans_counter_from_value(val)
}

struct RawJsonScanner<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> RawJsonScanner<'a> {
    fn new(raw: &'a str) -> Self {
        Self {
            bytes: raw.as_bytes(),
            pos: 0,
        }
    }

    #[inline]
    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len()
            && matches!(self.bytes[self.pos], b' ' | b'\t' | b'\n' | b'\r')
        {
            self.pos += 1;
        }
    }

    fn parse_literal(&mut self, lit: &[u8]) -> Result<(), ()> {
        if self.pos + lit.len() > self.bytes.len() {
            return Err(());
        }
        if &self.bytes[self.pos..self.pos + lit.len()] != lit {
            return Err(());
        }
        self.pos += lit.len();
        Ok(())
    }

    fn parse_hex4(&mut self) -> Result<u16, ()> {
        if self.pos + 4 > self.bytes.len() {
            return Err(());
        }
        let mut val: u16 = 0;
        for _ in 0..4 {
            let b = self.bytes[self.pos];
            self.pos += 1;
            let d = match b {
                b'0'..=b'9' => (b - b'0') as u16,
                b'a'..=b'f' => (b - b'a' + 10) as u16,
                b'A'..=b'F' => (b - b'A' + 10) as u16,
                _ => return Err(()),
            };
            val = (val << 4) | d;
        }
        Ok(val)
    }

    fn decode_escape(&mut self) -> Result<char, ()> {
        if self.pos >= self.bytes.len() {
            return Err(());
        }
        let esc = self.bytes[self.pos];
        self.pos += 1;
        match esc {
            b'"' => Ok('"'),
            b'\\' => Ok('\\'),
            b'/' => Ok('/'),
            b'b' => Ok('\x08'),
            b'f' => Ok('\x0c'),
            b'n' => Ok('\n'),
            b'r' => Ok('\r'),
            b't' => Ok('\t'),
            b'u' => {
                let u1 = self.parse_hex4()?;
                if (0xD800..=0xDBFF).contains(&u1) {
                    if self.pos + 2 > self.bytes.len()
                        || self.bytes[self.pos] != b'\\'
                        || self.bytes[self.pos + 1] != b'u'
                    {
                        return Err(());
                    }
                    self.pos += 2;
                    let u2 = self.parse_hex4()?;
                    if !(0xDC00..=0xDFFF).contains(&u2) {
                        return Err(());
                    }
                    let code = 0x10000 + (((u1 - 0xD800) as u32) << 10) + ((u2 - 0xDC00) as u32);
                    char::from_u32(code).ok_or(())
                } else if (0xDC00..=0xDFFF).contains(&u1) {
                    Err(())
                } else {
                    char::from_u32(u1 as u32).ok_or(())
                }
            }
            _ => Err(()),
        }
    }

    fn parse_string(&mut self, capture: bool) -> Result<Cow<'a, str>, ()> {
        if self.bytes.get(self.pos) != Some(&b'"') {
            return Err(());
        }
        self.pos += 1;
        let start = self.pos;
        let mut seg_start = start;
        let mut out: Option<String> = None;
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'"' {
                let end = self.pos;
                self.pos += 1;
                if let Some(mut s) = out {
                    let tail = std::str::from_utf8(&self.bytes[seg_start..end]).map_err(|_| ())?;
                    s.push_str(tail);
                    return Ok(Cow::Owned(s));
                }
                if !capture {
                    return Ok(Cow::Borrowed(""));
                }
                let raw = std::str::from_utf8(&self.bytes[start..end]).map_err(|_| ())?;
                return Ok(Cow::Borrowed(raw));
            }
            if b < 0x20 {
                return Err(());
            }
            if b == b'\\' {
                let esc_pos = self.pos;
                self.pos += 1;
                let ch = self.decode_escape()?;
                if capture {
                    let buf = out.get_or_insert_with(String::new);
                    let seg =
                        std::str::from_utf8(&self.bytes[seg_start..esc_pos]).map_err(|_| ())?;
                    buf.push_str(seg);
                    buf.push(ch);
                    seg_start = self.pos;
                }
            } else {
                self.pos += 1;
            }
        }
        Err(())
    }

    fn read_number_slice(&mut self) -> Result<&'a str, ()> {
        let start = self.pos;
        if self.bytes.get(self.pos) == Some(&b'-') {
            self.pos += 1;
        }
        match self.bytes.get(self.pos).copied() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                    self.pos += 1;
                }
            }
            _ => return Err(()),
        }
        if self.bytes.get(self.pos) == Some(&b'.') {
            self.pos += 1;
            let frac_start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
            if self.pos == frac_start {
                return Err(());
            }
        }
        if matches!(self.bytes.get(self.pos), Some(&b'e' | &b'E')) {
            self.pos += 1;
            if matches!(self.bytes.get(self.pos), Some(&b'+' | &b'-')) {
                self.pos += 1;
            }
            let exp_start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
            if self.pos == exp_start {
                return Err(());
            }
        }
        std::str::from_utf8(&self.bytes[start..self.pos]).map_err(|_| ())
    }

    fn skip_value(&mut self, start_depth: usize, max_depth: usize) -> Result<(), ()> {
        enum SkipFrame {
            Obj { expect_key: bool },
            Arr { expect_val: bool },
        }
        let mut stack: Vec<SkipFrame> = Vec::new();
        let mut expecting_value = true;
        loop {
            self.skip_ws();
            if expecting_value {
                if start_depth + stack.len() > max_depth {
                    return Err(());
                }
                match self.bytes.get(self.pos).copied() {
                    Some(b'{') => {
                        self.pos += 1;
                        self.skip_ws();
                        if self.bytes.get(self.pos) == Some(&b'}') {
                            self.pos += 1;
                            expecting_value = false;
                        } else {
                            stack.push(SkipFrame::Obj { expect_key: true });
                            self.parse_string(false)?;
                            self.skip_ws();
                            if self.bytes.get(self.pos) != Some(&b':') {
                                return Err(());
                            }
                            self.pos += 1;
                            if let Some(SkipFrame::Obj { expect_key }) = stack.last_mut() {
                                *expect_key = false;
                            }
                        }
                    }
                    Some(b'[') => {
                        self.pos += 1;
                        self.skip_ws();
                        if self.bytes.get(self.pos) == Some(&b']') {
                            self.pos += 1;
                            expecting_value = false;
                        } else {
                            stack.push(SkipFrame::Arr { expect_val: true });
                        }
                    }
                    Some(b'"') => {
                        self.parse_string(false)?;
                        expecting_value = false;
                    }
                    Some(b't') => {
                        self.parse_literal(b"true")?;
                        expecting_value = false;
                    }
                    Some(b'f') => {
                        self.parse_literal(b"false")?;
                        expecting_value = false;
                    }
                    Some(b'n') => {
                        self.parse_literal(b"null")?;
                        expecting_value = false;
                    }
                    Some(b'-' | b'0'..=b'9') => {
                        self.read_number_slice()?;
                        expecting_value = false;
                    }
                    _ => return Err(()),
                }
            } else {
                match stack.last_mut() {
                    None => return Ok(()),
                    Some(SkipFrame::Obj { expect_key }) => match self.bytes.get(self.pos) {
                        Some(&b',') => {
                            self.pos += 1;
                            self.skip_ws();
                            self.parse_string(false)?;
                            self.skip_ws();
                            if self.bytes.get(self.pos) != Some(&b':') {
                                return Err(());
                            }
                            self.pos += 1;
                            *expect_key = false;
                            expecting_value = true;
                        }
                        Some(&b'}') => {
                            self.pos += 1;
                            stack.pop();
                        }
                        _ => return Err(()),
                    },
                    Some(SkipFrame::Arr { expect_val }) => match self.bytes.get(self.pos) {
                        Some(&b',') => {
                            self.pos += 1;
                            *expect_val = true;
                            expecting_value = true;
                        }
                        Some(&b']') => {
                            self.pos += 1;
                            stack.pop();
                        }
                        _ => return Err(()),
                    },
                }
            }
        }
    }

    fn parse_object_members<F>(
        &mut self,
        depth: usize,
        max_depth: usize,
        mut on_entry: F,
    ) -> Result<(), ()>
    where
        F: FnMut(&mut Self, &str) -> Result<(), ()>,
    {
        if depth > max_depth {
            return Err(());
        }
        if self.bytes.get(self.pos) != Some(&b'{') {
            return Err(());
        }
        self.pos += 1;
        self.skip_ws();
        if self.bytes.get(self.pos) == Some(&b'}') {
            self.pos += 1;
            return Ok(());
        }
        loop {
            self.skip_ws();
            let key = self.parse_string(true)?;
            self.skip_ws();
            if self.bytes.get(self.pos) != Some(&b':') {
                return Err(());
            }
            self.pos += 1;
            self.skip_ws();
            on_entry(self, &key)?;
            self.skip_ws();
            match self.bytes.get(self.pos) {
                Some(&b',') => self.pos += 1,
                Some(&b'}') => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => return Err(()),
            }
        }
    }

    fn parse_retrans_value(
        &mut self,
        depth: usize,
        max_depth: usize,
    ) -> Result<(Option<u64>, bool), ()> {
        self.skip_ws();
        match self.bytes.get(self.pos).copied() {
            Some(b'n') => {
                self.parse_literal(b"null")?;
                Ok((None, true))
            }
            Some(b't') => {
                self.parse_literal(b"true")?;
                Ok((None, false))
            }
            Some(b'f') => {
                self.parse_literal(b"false")?;
                Ok((None, false))
            }
            Some(b'"') => {
                let s = self.parse_string(true)?;
                Ok((parse_counter_str(&s), false))
            }
            Some(b'-' | b'0'..=b'9') => {
                let s = self.read_number_slice()?;
                Ok((parse_counter_str(s), false))
            }
            Some(b'{' | b'[') => {
                self.skip_value(depth, max_depth)?;
                Ok((None, false))
            }
            _ => Err(()),
        }
    }

    fn parse_top_object(&mut self, max_depth: usize) -> Result<Option<u64>, ()> {
        let mut has_top_retrans = false;
        let mut top_retrans: Option<u64> = None;
        let mut top_retrans_is_null = false;
        let mut raw_is_event_record = false;
        let mut cf_retrans: Option<u64> = None;

        self.parse_object_members(0, max_depth, |sc, key| match key {
            "retrans" => {
                has_top_retrans = true;
                let (val, is_null) = sc.parse_retrans_value(1, max_depth)?;
                top_retrans = val;
                top_retrans_is_null = is_null;
                Ok(())
            }
            "_record_kind" => {
                if sc.bytes.get(sc.pos) == Some(&b'"') {
                    let s = sc.parse_string(true)?;
                    raw_is_event_record = s == "event";
                } else {
                    raw_is_event_record = false;
                    sc.skip_value(1, max_depth)?;
                }
                Ok(())
            }
            "custom_fields" => {
                cf_retrans = None;
                if sc.bytes.get(sc.pos) == Some(&b'{') {
                    sc.parse_object_members(1, max_depth, |inner, nested_key| {
                        if nested_key == "retrans" {
                            let (val, _) = inner.parse_retrans_value(2, max_depth)?;
                            cf_retrans = val;
                            Ok(())
                        } else {
                            inner.skip_value(2, max_depth)
                        }
                    })
                } else {
                    sc.skip_value(1, max_depth)
                }
            }
            _ => sc.skip_value(1, max_depth),
        })?;

        if !has_top_retrans || (top_retrans_is_null && raw_is_event_record) {
            Ok(cf_retrans)
        } else {
            Ok(top_retrans)
        }
    }
}

pub(crate) fn parse_raw_retrans_with_depth(raw: &str, max_depth: usize) -> Option<u64> {
    let mut sc = RawJsonScanner::new(raw);
    sc.skip_ws();
    let result = sc.parse_top_object(max_depth).ok()?;
    sc.skip_ws();
    (sc.pos == sc.bytes.len()).then_some(result).flatten()
}

fn parse_raw_retrans(raw: &str) -> Option<u64> {
    parse_raw_retrans_with_depth(raw, MAX_JSON_DEPTH)
}

fn build_handle(cfg_bytes: &[u8]) -> Result<HsFastHandle, &'static str> {
    let cfg: Config = serde_json::from_slice(cfg_bytes).map_err(|_| "bad_config")?;
    if cfg.waf_rule_fields.len() > 32 {
        return Err("too_many_waf_fields");
    }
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
    let ts_ms_idx = lookup_promoted("ts_ms");
    let insight_slots = cfg
        .insight_bits
        .iter()
        .map(|(name, bit)| InsightSlot {
            name: name.clone(),
            slot_idx: lookup_promoted(name.as_str()),
            bit: *bit,
        })
        .collect();
    let waf_rule_bits = cfg.waf_rule_fields.iter().map(|(_, bit)| *bit).collect();
    let projection_config = match cfg.projection_config {
        Some(raw) => Some(ProjectionConfig::from_json(raw)?),
        None => None,
    };
    let raw_probe_needles: Vec<String> = cfg.url_probe_needles.unwrap_or_else(|| {
        DEFAULT_URL_PROBE_NEEDLES
            .iter()
            .map(|s| (*s).to_owned())
            .collect()
    });
    let mut url_probe_has_empty = false;
    let mut url_probe_needles: Vec<Box<[u8]>> = Vec::with_capacity(raw_probe_needles.len());
    let mut url_probe_min_len = usize::MAX;
    let mut url_probe_first_mask = [0u32; 256];
    for needle in raw_probe_needles {
        if needle.is_empty() {
            url_probe_has_empty = true;
            continue;
        }
        let mut lower = needle.into_bytes();
        lower.make_ascii_lowercase();
        if lower.len() < url_probe_min_len {
            url_probe_min_len = lower.len();
        }
        url_probe_needles.push(lower.into_boxed_slice());
    }
    if url_probe_needles.len() <= 32 {
        for (idx, needle) in url_probe_needles.iter().enumerate() {
            let b = needle[0];
            url_probe_first_mask[b as usize] |= 1u32 << idx;
            url_probe_first_mask[b.to_ascii_uppercase() as usize] |= 1u32 << idx;
        }
    }
    let _ = zstd::bulk::Compressor::new(cfg.zstd_level).map_err(|_| "zstd_init_failed")?;
    Ok(HsFastHandle {
        event_ns,
        key_meta,
        insight_slots,
        waf_rule_bits,
        enc_idx,
        ce_idx,
        enc_captured_idx,
        insight_captured_idx,
        ptype_idx,
        ts_ms_idx,
        n_promoted: cfg.promoted_keys.len(),
        promoted_v2_types: cfg.promoted_v2_types,
        url_probe_needles,
        url_probe_min_len,
        url_probe_first_mask,
        url_probe_has_empty,
        encoding_bit: cfg.encoding_bit,
        retrans_bit: cfg.retrans_bit,
        map_verified_bit: cfg.map_verified_bit,
        ip_bit: cfg.ip_bit,
        proxy_type_bit: cfg.proxy_type_bit,
        request_key_actions: cfg.request_key_actions.into_iter().collect(),
        vcl_enum_decode: cfg
            .vcl_enum_decode
            .into_iter()
            .map(|(k, m)| (k, m.into_iter().collect()))
            .collect(),
        projection_keys: cfg.projection_keys.into_iter().collect(),
        projection_config,
        zstd_level: cfg.zstd_level,
    })
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn write_request_row<'a>(
    rb: &mut Vec<u8>,
    handle: &HsFastHandle,
    service_id: &str,
    batch_uuid_rb: &[u8; 16],
    meta: &RowMeta,
    mask: u32,
    insight_mask: u32,
    promoted_vals: &mut [Option<FieldVal<'a>>],
    unknown_map: &mut AHashMap<&'a str, FieldVal<'a>>,
    keys_buf: &mut Vec<&'a str>,
) {
    let need_alias = match handle.enc_idx {
        Some(i) => promoted_vals[i].as_ref().is_none_or(|s| s.is_empty()),
        None => unknown_map
            .get("resp_header_content_encoding")
            .is_none_or(|s| s.is_empty()),
    };
    if need_alias {
        let alias = match handle.ce_idx {
            Some(i) => promoted_vals[i].clone(),
            None => unknown_map.get("content_encoding").cloned(),
        };
        if let Some(a) = alias {
            if !a.is_empty() {
                if let Some(i) = handle.enc_idx {
                    promoted_vals[i] = Some(a);
                } else {
                    unknown_map.insert("resp_header_content_encoding", a);
                }
            }
        }
    }
    if (mask & handle.encoding_bit) != 0 {
        if let Some(i) = handle.enc_captured_idx {
            promoted_vals[i] = Some(FieldVal::Borrowed("1"));
        } else {
            unknown_map.insert("_fla_encoding_captured_v1", FieldVal::Borrowed("1"));
        }
    }
    if insight_mask != 0 {
        let mut present_insight: u32 = 0;
        for slot in &handle.insight_slots {
            let present = match slot.slot_idx {
                Some(i) => promoted_vals[i].is_some(),
                None => unknown_map.contains_key(slot.name.as_str()),
            };
            if present {
                present_insight |= slot.bit;
            }
        }
        let has_ptype = match handle.ptype_idx {
            Some(i) => promoted_vals[i].is_some(),
            None => unknown_map.contains_key("p_type"),
        };
        if has_ptype {
            present_insight |= handle.proxy_type_bit;
        }
        let stored = insight_mask & present_insight;
        if stored != 0 {
            let s = FieldVal::Uint(stored as u64);
            if let Some(i) = handle.insight_captured_idx {
                promoted_vals[i] = Some(s);
            } else {
                unknown_map.insert("_fla_insight_capture_v1", s);
            }
        }
    }

    write_str(rb, service_id);
    let event_uuid = sha1::uuid5_rowbinary(&handle.event_ns, b"event_id:", meta.0.as_bytes());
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

fn encode_with_handle(
    handle: &HsFastHandle,
    service_id: &str,
    batch_uuid_raw: &[u8; 16],
    meta_bytes: &[u8],
) -> Result<Vec<u8>, &'static str> {
    let metas: Vec<RowMeta> = serde_json::from_slice(meta_bytes).map_err(|_| "bad_meta")?;
    let batch_uuid_rb = sha1::uuid_bytes_to_rowbinary(batch_uuid_raw);

    let mut rb = Vec::with_capacity(metas.len() * 640);
    let mut promoted_vals: Vec<Option<FieldVal<'_>>> = vec![None; handle.n_promoted];
    let mut unknown_map: AHashMap<&str, FieldVal<'_>> = AHashMap::with_capacity(16);
    let mut keys_buf: Vec<&str> = Vec::with_capacity(16);
    for meta in &metas {
        if meta.0.is_empty() {
            return Err("empty_event_id");
        }
        let row_obj = &meta.10;
        if matches!(row_obj.get("_record_kind"), Some(Value::String(s)) if s == "event") {
            return Err("replay_event");
        }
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
                let km = handle.key_meta.get(ks).copied().unwrap_or_default();
                mask |= km.presence_bit;
                insight_mask |= km.insight_bit;
                if km.flags & FLAG_IS_PTYPE != 0 && matches!(v, Value::String(_)) {
                    nested_ptype_str = true;
                }
                if km.flags & FLAG_WAF != 0 && !v.is_null() {
                    waf_nested_nonnull |= 1u32 << km.waf_idx;
                }
                if km.flags & FLAG_IS_CONTENT_ENCODING != 0 {
                    mask |= handle.encoding_bit;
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
            let km = handle.key_meta.get(ks).copied().unwrap_or_default();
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
                mask |= handle.ip_bit;
            }
            if km.flags & FLAG_IS_CONTENT_ENCODING != 0 {
                mask |= handle.encoding_bit;
            }
            if km.flags & FLAG_CORE != 0 || ks.starts_with('_') {
                continue;
            }
            match value_to_field_val(v)? {
                None => {
                    if km.flags & FLAG_WAF == 0 && km.insight_bit != 0 {
                        if km.promoted_idx != NO_PROMOTED {
                            promoted_vals[km.promoted_idx as usize] = Some(FieldVal::Borrowed(""));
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
            insight_mask |= handle.proxy_type_bit;
        }
        if insight_mask != 0 {
            mask |= handle.map_verified_bit;
        }
        for (idx, &bit) in handle.waf_rule_bits.iter().enumerate() {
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
        if let Some(ref raw_json) = meta.12 {
            if let Some(expected) = retrans_counter_from_row(row_obj, nested_obj) {
                if parse_raw_retrans(raw_json) == Some(expected) {
                    mask |= handle.retrans_bit;
                }
            }
        }

        write_request_row(
            &mut rb,
            handle,
            service_id,
            &batch_uuid_rb,
            meta,
            mask,
            insight_mask,
            &mut promoted_vals,
            &mut unknown_map,
            &mut keys_buf,
        );
    }

    derived_rb::compress_zstd(handle.zstd_level, &rb)
}

pub(crate) const FINALIZE_FLAG_EMIT_V2: u32 = 1 << 0;
pub(crate) const FINALIZE_FLAG_EMIT_PROJECTIONS: u32 = 1 << 1;
pub(crate) const FINALIZE_FLAG_EMIT_ASSETS_ROLLUP: u32 = 1 << 2;
pub(crate) const FINALIZE_FLAG_EMIT_DERIVED_RB: u32 = 1 << 3;
pub(crate) const FINALIZE_FLAG_OMIT_PROJECTIONS_JSON: u32 = 1 << 4;
pub(crate) const FINALIZE_FLAG_EMIT_VALUE_ROLLUP: u32 = 1 << 5;
pub(crate) const FINALIZE_FLAG_EMIT_CMCD_ROLLUP: u32 = 1 << 6;
pub(crate) const FINALIZE_FLAG_EMIT_SESSION_ROLLUP: u32 = 1 << 7;
pub(crate) const FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS: u32 = 1 << 8;
pub(crate) const FINALIZE_FLAG_EMIT_CMCD_COLS: u32 = 1 << 9;
pub(crate) const FINALIZE_FLAG_OMIT_V1: u32 = 1 << 10;
const ALL_FINALIZE_FLAGS_V6: u32 =
    FINALIZE_FLAG_EMIT_V2 | FINALIZE_FLAG_EMIT_PROJECTIONS | FINALIZE_FLAG_EMIT_ASSETS_ROLLUP;
const ALL_FINALIZE_FLAGS_V7: u32 =
    ALL_FINALIZE_FLAGS_V6 | FINALIZE_FLAG_EMIT_DERIVED_RB | FINALIZE_FLAG_OMIT_PROJECTIONS_JSON;
const ALL_FINALIZE_FLAGS_V8: u32 =
    ALL_FINALIZE_FLAGS_V7 | FINALIZE_FLAG_EMIT_VALUE_ROLLUP | FINALIZE_FLAG_EMIT_CMCD_ROLLUP;
const ALL_FINALIZE_FLAGS_V9: u32 = ALL_FINALIZE_FLAGS_V8 | FINALIZE_FLAG_EMIT_SESSION_ROLLUP;
const ALL_FINALIZE_FLAGS_V10: u32 = ALL_FINALIZE_FLAGS_V9 | FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS;
const ALL_FINALIZE_FLAGS_V12: u32 = ALL_FINALIZE_FLAGS_V10 | FINALIZE_FLAG_EMIT_CMCD_COLS;
const ALL_FINALIZE_FLAGS_V13: u32 = ALL_FINALIZE_FLAGS_V12 | FINALIZE_FLAG_OMIT_V1;

impl HsFastHandle {
    /// Matches ClickHouse `toUInt8(multiSearchAnyCaseInsensitive(url, needles))` using ASCII folding.
    #[inline]
    pub(crate) fn is_url_probe(&self, url: &str) -> u8 {
        if self.url_probe_has_empty {
            return 1;
        }
        let hay = url.as_bytes();
        let min_len = self.url_probe_min_len;
        if self.url_probe_needles.is_empty() || hay.len() < min_len {
            return 0;
        }
        let end = hay.len() - min_len;
        if self.url_probe_needles.len() <= 32 {
            let mut i = 0;
            while i <= end {
                let mut mask = self.url_probe_first_mask[hay[i] as usize];
                while mask != 0 {
                    let idx = mask.trailing_zeros() as usize;
                    mask &= mask - 1;
                    let needle = &self.url_probe_needles[idx];
                    if i + needle.len() <= hay.len()
                        && hay[i + 1..i + needle.len()].eq_ignore_ascii_case(&needle[1..])
                    {
                        return 1;
                    }
                }
                i += 1;
            }
            return 0;
        }
        for needle in &self.url_probe_needles {
            if needle.len() > hay.len() {
                continue;
            }
            let n_end = hay.len() - needle.len();
            if (0..=n_end).any(|i| hay[i..i + needle.len()].eq_ignore_ascii_case(needle)) {
                return 1;
            }
        }
        0
    }
}

#[no_mangle]
pub extern "C" fn hs_fast_version() -> u32 {
    13
}

/// Frees a buffer previously returned by `hs_fast_encode_request_facts_v3`.
///
/// # Safety
/// `ptr` and `len` must come from a successful call to an encoder function in this library.
#[no_mangle]
pub unsafe extern "C" fn hs_fast_free(ptr: *mut u8, len: usize) {
    if !ptr.is_null() && len > 0 {
        let _ = Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len));
    }
}

/// Builds a persistent encoder handle holding parsed static configuration and a reusable zstd compressor.
/// Returns 0 on success, non-zero on invalid config or initialization failure.
///
/// # Safety
/// `cfg_ptr` must be valid for `cfg_len` bytes for the duration of the call, and `out_handle`
/// must be a valid writable pointer.
#[no_mangle]
pub unsafe extern "C" fn hs_fast_handle_create(
    cfg_ptr: *const u8,
    cfg_len: usize,
    out_handle: *mut *mut HsFastHandle,
) -> i32 {
    if cfg_ptr.is_null() || out_handle.is_null() {
        return 1;
    }
    *out_handle = std::ptr::null_mut();
    let cfg = slice::from_raw_parts(cfg_ptr, cfg_len);
    match build_handle(cfg) {
        Ok(handle) => {
            *out_handle = Box::into_raw(Box::new(handle));
            0
        }
        Err(_) => 2,
    }
}

/// Frees a handle previously returned by `hs_fast_handle_create`.
///
/// # Safety
/// `handle` must be null or a pointer returned by `hs_fast_handle_create` that has not yet been freed,
/// and no other thread may be using it concurrently.
#[no_mangle]
pub unsafe extern "C" fn hs_fast_handle_free(handle: *mut HsFastHandle) {
    if !handle.is_null() {
        let _ = Box::from_raw(handle);
    }
}

/// Encodes a batch of request_facts rows using a persistent `HsFastHandle` into
/// zstd-compressed ClickHouse RowBinary. Returns 0 on success, non-zero to fall back to Python.
///
/// # Safety
/// `handle` must be a live handle from `hs_fast_handle_create`, all input pointers must be valid
/// for their given lengths (`batch_uuid_16` must point to 16 bytes), and `out_ptr`/`out_len` must
/// be valid writable pointers.
#[no_mangle]
pub unsafe extern "C" fn hs_fast_encode_request_facts_v3(
    handle: *const HsFastHandle,
    service_ptr: *const u8,
    service_len: usize,
    batch_uuid_16: *const u8,
    meta_ptr: *const u8,
    meta_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null()
        || service_ptr.is_null()
        || batch_uuid_16.is_null()
        || meta_ptr.is_null()
        || out_ptr.is_null()
        || out_len.is_null()
    {
        return 1;
    }
    let handle_ref = &*handle;
    let service_bytes = slice::from_raw_parts(service_ptr, service_len);
    let Ok(service_id) = std::str::from_utf8(service_bytes) else {
        return 2;
    };
    let uuid_slice = slice::from_raw_parts(batch_uuid_16, 16);
    let batch_uuid_raw: [u8; 16] = uuid_slice.try_into().unwrap();
    let meta = slice::from_raw_parts(meta_ptr, meta_len);
    match encode_with_handle(handle_ref, service_id, &batch_uuid_raw, meta) {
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

unsafe fn write_owned_buf(data: Vec<u8>, out_ptr: *mut *mut u8, out_len: *mut usize) {
    let mut boxed = data.into_boxed_slice();
    *out_len = boxed.len();
    *out_ptr = boxed.as_mut_ptr();
    std::mem::forget(boxed);
}

/// Phase B step 1: bounded decompress, single-pass NDJSON parse, normalize, event_id,
/// capture masks (with strict raw retrans check), and unique waf_req_id / dead-letter collection.
///
/// Returns 0 on success, 1 on bad arguments, 2 to fall back to Python, 3 on invalid/oversized payload
/// (with `{"error": ...}` written to `out_stats_ptr`/`out_stats_len`).
///
/// # Safety
/// All non-optional input pointers must be valid for their lengths, and all `out_*` pointers must
/// be valid writable pointers. Outputs are freed with `hs_fast_free` / `hs_fast_prepared_free`.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn hs_fast_prepare_request_object_v4(
    handle: *const HsFastHandle,
    raw_ptr: *const u8,
    raw_len: usize,
    max_decompressed_bytes: usize,
    service_ptr: *const u8,
    service_len: usize,
    obj_key_ptr: *const u8,
    obj_key_len: usize,
    obj_ver_ptr: *const u8,
    obj_ver_len: usize,
    xform_ver_ptr: *const u8,
    xform_ver_len: usize,
    out_prepared: *mut *mut HsFastPrepared,
    out_waf_ids_ptr: *mut *mut u8,
    out_waf_ids_len: *mut usize,
    out_dead_ptr: *mut *mut u8,
    out_dead_len: *mut usize,
    out_stats_ptr: *mut *mut u8,
    out_stats_len: *mut usize,
) -> i32 {
    if handle.is_null()
        || (raw_ptr.is_null() && raw_len > 0)
        || service_ptr.is_null()
        || obj_key_ptr.is_null()
        || obj_ver_ptr.is_null()
        || xform_ver_ptr.is_null()
        || out_prepared.is_null()
        || out_waf_ids_ptr.is_null()
        || out_waf_ids_len.is_null()
        || out_dead_ptr.is_null()
        || out_dead_len.is_null()
        || out_stats_ptr.is_null()
        || out_stats_len.is_null()
    {
        return 1;
    }
    *out_prepared = std::ptr::null_mut();
    *out_waf_ids_ptr = std::ptr::null_mut();
    *out_waf_ids_len = 0;
    *out_dead_ptr = std::ptr::null_mut();
    *out_dead_len = 0;
    *out_stats_ptr = std::ptr::null_mut();
    *out_stats_len = 0;

    let raw_bytes = if raw_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(raw_ptr, raw_len)
    };
    let Ok(service_id) = std::str::from_utf8(slice::from_raw_parts(service_ptr, service_len))
    else {
        return 2;
    };
    let Ok(obj_key) = std::str::from_utf8(slice::from_raw_parts(obj_key_ptr, obj_key_len)) else {
        return 2;
    };
    let Ok(obj_ver) = std::str::from_utf8(slice::from_raw_parts(obj_ver_ptr, obj_ver_len)) else {
        return 2;
    };
    let Ok(xform_ver) = std::str::from_utf8(slice::from_raw_parts(xform_ver_ptr, xform_ver_len))
    else {
        return 2;
    };

    match phase_b::prepare_request_object(
        &*handle,
        raw_bytes,
        max_decompressed_bytes,
        service_id,
        obj_key,
        obj_ver,
        xform_ver,
    ) {
        Ok(prepared) => {
            write_owned_buf(prepared.waf_ids_json(), out_waf_ids_ptr, out_waf_ids_len);
            write_owned_buf(prepared.dead_letters_json(), out_dead_ptr, out_dead_len);
            write_owned_buf(prepared.stats_json(), out_stats_ptr, out_stats_len);
            *out_prepared = Box::into_raw(Box::new(prepared));
            0
        }
        Err(phase_b::PrepareError::Fallback) => 2,
        Err(phase_b::PrepareError::PayloadError(msg)) => {
            let err_json =
                serde_json::to_vec(&serde_json::json!({ "error": msg })).unwrap_or_default();
            if !err_json.is_empty() {
                write_owned_buf(err_json, out_stats_ptr, out_stats_len);
            }
            3
        }
    }
}

/// Frees a prepared object previously returned by `hs_fast_prepare_request_object_v4`.
///
/// # Safety
/// `prepared` must be null or a live pointer returned by `hs_fast_prepare_request_object_v4`.
#[no_mangle]
pub unsafe extern "C" fn hs_fast_prepared_free(prepared: *mut HsFastPrepared) {
    if !prepared.is_null() {
        let _ = Box::from_raw(prepared);
    }
}

/// Phase B step 2: applies optional NGWAF bot map, emits pre-split RowBinary+zstd chunks,
/// canonical SHA-256 `batch.digest`, and compact slim JSON projection rows in one envelope.
///
/// # Safety
/// `handle` and `prepared` must be live pointers, `batch_uuid_16` must point to 16 bytes,
/// `ngwaf_map_ptr` may be null if `ngwaf_map_len == 0`, and `out_ptr`/`out_len` must be writable.
#[no_mangle]
pub unsafe extern "C" fn hs_fast_finalize_request_object_v4(
    handle: *const HsFastHandle,
    prepared: *const HsFastPrepared,
    batch_uuid_16: *const u8,
    ngwaf_map_ptr: *const u8,
    ngwaf_map_len: usize,
    max_chunk_bytes: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null()
        || prepared.is_null()
        || batch_uuid_16.is_null()
        || (ngwaf_map_ptr.is_null() && ngwaf_map_len > 0)
        || out_ptr.is_null()
        || out_len.is_null()
    {
        return 1;
    }
    *out_ptr = std::ptr::null_mut();
    *out_len = 0;

    let uuid_slice = slice::from_raw_parts(batch_uuid_16, 16);
    let batch_uuid_raw: [u8; 16] = uuid_slice.try_into().unwrap();
    let ngwaf_bytes = if ngwaf_map_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(ngwaf_map_ptr, ngwaf_map_len)
    };
    match phase_b::finalize_request_object(
        &*handle,
        &*prepared,
        &batch_uuid_raw,
        ngwaf_bytes,
        max_chunk_bytes,
    ) {
        Ok(envelope) => {
            write_owned_buf(envelope, out_ptr, out_len);
            0
        }
        Err(_) => 2,
    }
}

/// Phase B.2 step 1: bounded multi-source prepare over a contiguous raw buffer.
///
/// `sources_meta_ptr` holds UTF-8 JSON `[[obj_key, obj_ver, raw_offset, raw_len], ...]`.
/// Returns 0 on success, 1 on bad arguments, 2 for whole-batch Python fallback, 3 on fatal
/// source-0 / single-source payload error (with `{"error": ...}` in `out_meta_ptr`/`out_meta_len`).
///
/// # Safety
/// All non-optional input pointers must be valid for their lengths, and all `out_*` pointers must
/// be valid writable pointers. Outputs are freed with `hs_fast_free` / `hs_fast_prepared_batch_free`.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn hs_fast_prepare_request_batch_v5(
    handle: *const HsFastHandle,
    raw_concat_ptr: *const u8,
    raw_concat_len: usize,
    sources_meta_ptr: *const u8,
    sources_meta_len: usize,
    max_batch_decoded_bytes: usize,
    service_ptr: *const u8,
    service_len: usize,
    xform_ver_ptr: *const u8,
    xform_ver_len: usize,
    out_prepared: *mut *mut HsFastPreparedBatch,
    out_waf_ids_ptr: *mut *mut u8,
    out_waf_ids_len: *mut usize,
    out_meta_ptr: *mut *mut u8,
    out_meta_len: *mut usize,
) -> i32 {
    if handle.is_null()
        || (raw_concat_ptr.is_null() && raw_concat_len > 0)
        || sources_meta_ptr.is_null()
        || service_ptr.is_null()
        || xform_ver_ptr.is_null()
        || out_prepared.is_null()
        || out_waf_ids_ptr.is_null()
        || out_waf_ids_len.is_null()
        || out_meta_ptr.is_null()
        || out_meta_len.is_null()
    {
        return 1;
    }
    *out_prepared = std::ptr::null_mut();
    *out_waf_ids_ptr = std::ptr::null_mut();
    *out_waf_ids_len = 0;
    *out_meta_ptr = std::ptr::null_mut();
    *out_meta_len = 0;

    let raw_concat = if raw_concat_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(raw_concat_ptr, raw_concat_len)
    };
    let sources_meta_bytes = slice::from_raw_parts(sources_meta_ptr, sources_meta_len);
    let Ok(sources_meta) =
        serde_json::from_slice::<Vec<(String, String, usize, usize)>>(sources_meta_bytes)
    else {
        return 1;
    };
    if sources_meta.is_empty() {
        return 1;
    }
    for (_, _, offset, len) in &sources_meta {
        match offset.checked_add(*len) {
            Some(end) if end <= raw_concat.len() => {}
            _ => return 1,
        }
    }
    let Ok(service_id) = std::str::from_utf8(slice::from_raw_parts(service_ptr, service_len))
    else {
        return 2;
    };
    let Ok(xform_ver) = std::str::from_utf8(slice::from_raw_parts(xform_ver_ptr, xform_ver_len))
    else {
        return 2;
    };

    match phase_b::prepare_request_batch(
        &*handle,
        raw_concat,
        &sources_meta,
        max_batch_decoded_bytes,
        service_id,
        xform_ver,
    ) {
        Ok(prepared) => {
            write_owned_buf(prepared.waf_ids_json(), out_waf_ids_ptr, out_waf_ids_len);
            write_owned_buf(prepared.meta_json(), out_meta_ptr, out_meta_len);
            *out_prepared = Box::into_raw(Box::new(prepared));
            0
        }
        Err(phase_b::PrepareError::Fallback) => 2,
        Err(phase_b::PrepareError::PayloadError(msg)) => {
            let err_json =
                serde_json::to_vec(&serde_json::json!({ "error": msg })).unwrap_or_default();
            if !err_json.is_empty() {
                write_owned_buf(err_json, out_meta_ptr, out_meta_len);
            }
            3
        }
    }
}

/// Frees a prepared batch previously returned by `hs_fast_prepare_request_batch_v5`.
///
/// # Safety
/// `prepared` must be null or a live pointer returned by `hs_fast_prepare_request_batch_v5`.
#[no_mangle]
pub unsafe extern "C" fn hs_fast_prepared_batch_free(prepared: *mut HsFastPreparedBatch) {
    if !prepared.is_null() {
        let _ = Box::from_raw(prepared);
    }
}

/// Phase B.2 step 2: finalizes surviving `source_indices` into one SHA-256 digest, slim JSON
/// projection array, pre-split v1 RowBinary+zstd chunks, and optional v2 RowBinary+zstd chunks.
///
/// Envelope: `[meta_len: u32 LE][meta_json][v1_zstd_0..][v2_zstd_0..]`.
///
/// # Safety
/// `handle` and `prepared` must be live pointers, `source_indices_ptr` must be valid for
/// `source_indices_len` entries, `batch_uuid_16` must point to 16 bytes, `ngwaf_map_ptr` may be
/// null if `ngwaf_map_len == 0`, and `out_ptr`/`out_len` must be writable.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn hs_fast_finalize_request_batch_v5(
    handle: *const HsFastHandle,
    prepared: *const HsFastPreparedBatch,
    source_indices_ptr: *const usize,
    source_indices_len: usize,
    batch_uuid_16: *const u8,
    ngwaf_map_ptr: *const u8,
    ngwaf_map_len: usize,
    max_chunk_bytes: usize,
    emit_v2: u8,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let flags = if emit_v2 != 0 {
        FINALIZE_FLAG_EMIT_V2
    } else {
        0
    };
    hs_fast_finalize_request_batch_v6(
        handle,
        prepared,
        source_indices_ptr,
        source_indices_len,
        batch_uuid_16,
        ngwaf_map_ptr,
        ngwaf_map_len,
        max_chunk_bytes,
        flags,
        out_ptr,
        out_len,
    )
}

/// Phase C step 2: finalizes surviving `source_indices` into one SHA-256 digest, pre-split v1
/// RowBinary+zstd chunks, optional v2 chunks (`bit 0`), and either fused `projections` +
/// `cmcd_events` (`bit 1`, with optional assets rollup on `bit 2`, omitting `slim_rows`) or
/// legacy `slim_rows`.
///
/// Envelope: `[meta_len: u32 LE][meta_json][v1_zstd_0..][v2_zstd_0..]`.
///
/// # Safety
/// `handle` and `prepared` must be live pointers, `source_indices_ptr` must be valid for
/// `source_indices_len` entries, `batch_uuid_16` must point to 16 bytes, `ngwaf_map_ptr` may be
/// null if `ngwaf_map_len == 0`, and `out_ptr`/`out_len` must be writable.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn hs_fast_finalize_request_batch_v6(
    handle: *const HsFastHandle,
    prepared: *const HsFastPreparedBatch,
    source_indices_ptr: *const usize,
    source_indices_len: usize,
    batch_uuid_16: *const u8,
    ngwaf_map_ptr: *const u8,
    ngwaf_map_len: usize,
    max_chunk_bytes: usize,
    flags: u32,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    if handle.is_null()
        || prepared.is_null()
        || source_indices_ptr.is_null()
        || source_indices_len == 0
        || batch_uuid_16.is_null()
        || (ngwaf_map_ptr.is_null() && ngwaf_map_len > 0)
        || (flags & !ALL_FINALIZE_FLAGS_V6) != 0
        || out_ptr.is_null()
        || out_len.is_null()
    {
        return 1;
    }
    *out_ptr = std::ptr::null_mut();
    *out_len = 0;

    let source_indices = slice::from_raw_parts(source_indices_ptr, source_indices_len);
    let uuid_slice = slice::from_raw_parts(batch_uuid_16, 16);
    let batch_uuid_raw: [u8; 16] = uuid_slice.try_into().unwrap();
    let ngwaf_bytes = if ngwaf_map_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(ngwaf_map_ptr, ngwaf_map_len)
    };
    match phase_b::finalize_request_batch(
        &*handle,
        &*prepared,
        source_indices,
        &batch_uuid_raw,
        ngwaf_bytes,
        &[],
        max_chunk_bytes,
        flags,
        false,
        false,
        false,
    ) {
        Ok(envelope) => {
            write_owned_buf(envelope, out_ptr, out_len);
            0
        }
        Err(_) => 2,
    }
}

/// Phase C/D step 2 (ABI v7): adds optional pre-encoded RowBinary+zstd chunks and canonical
/// SHA-256 batch digests for derived aggregate tables and `cmcd_projection_facts` (`bit 3`),
/// plus optional omission of JSON `projections`/`cmcd_events` payloads (`bit 4`).
///
/// Envelope: `[meta_len: u32 LE][meta_json][v1_zstd_0..][v2_zstd_0..][derived_zstd_0..]`.
///
/// # Safety
/// `handle` and `prepared` must be live pointers, `source_indices_ptr` must be valid for
/// `source_indices_len` entries, `batch_uuid_16` must point to 16 bytes, `ngwaf_map_ptr` and
/// `derived_batch_uuids_ptr` may be null if their lengths are 0, and `out_ptr`/`out_len` must be writable.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn hs_fast_finalize_request_batch_v7(
    handle: *const HsFastHandle,
    prepared: *const HsFastPreparedBatch,
    source_indices_ptr: *const usize,
    source_indices_len: usize,
    batch_uuid_16: *const u8,
    ngwaf_map_ptr: *const u8,
    ngwaf_map_len: usize,
    derived_batch_uuids_ptr: *const u8,
    derived_batch_uuids_len: usize,
    max_chunk_bytes: usize,
    flags: u32,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let emit_projections = (flags & FINALIZE_FLAG_EMIT_PROJECTIONS) != 0;
    let emit_derived_rb = (flags & FINALIZE_FLAG_EMIT_DERIVED_RB) != 0;
    let omit_proj_json = (flags & FINALIZE_FLAG_OMIT_PROJECTIONS_JSON) != 0;
    if handle.is_null()
        || prepared.is_null()
        || source_indices_ptr.is_null()
        || source_indices_len == 0
        || batch_uuid_16.is_null()
        || (ngwaf_map_ptr.is_null() && ngwaf_map_len > 0)
        || (derived_batch_uuids_ptr.is_null() && derived_batch_uuids_len > 0)
        || (flags & !ALL_FINALIZE_FLAGS_V7) != 0
        || (emit_derived_rb && !emit_projections)
        || (omit_proj_json && !emit_derived_rb)
        || out_ptr.is_null()
        || out_len.is_null()
    {
        return 1;
    }
    *out_ptr = std::ptr::null_mut();
    *out_len = 0;

    let source_indices = slice::from_raw_parts(source_indices_ptr, source_indices_len);
    let uuid_slice = slice::from_raw_parts(batch_uuid_16, 16);
    let batch_uuid_raw: [u8; 16] = uuid_slice.try_into().unwrap();
    let ngwaf_bytes = if ngwaf_map_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(ngwaf_map_ptr, ngwaf_map_len)
    };
    let derived_bytes = if derived_batch_uuids_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(derived_batch_uuids_ptr, derived_batch_uuids_len)
    };
    match phase_b::finalize_request_batch(
        &*handle,
        &*prepared,
        source_indices,
        &batch_uuid_raw,
        ngwaf_bytes,
        derived_bytes,
        max_chunk_bytes,
        flags,
        false,
        false,
        false,
    ) {
        Ok(envelope) => {
            write_owned_buf(envelope, out_ptr, out_len);
            0
        }
        Err(_) => 2,
    }
}

/// Phase C/D step 2 (ABI v8): emits expanded 43-column `network_minute_dimensions` (`semantic_version = 2`)
/// plus optional `value_minute_summary` (`bit 5`) and `cmcd_{minute_summary,minute_dims,session_minute}` (`bit 6`).
///
/// Envelope: `[meta_len: u32 LE][meta_json][v1_zstd_0..][v2_zstd_0..][derived_zstd_0..]`.
///
/// # Safety
/// `handle` and `prepared` must be live pointers, `source_indices_ptr` must be valid for
/// `source_indices_len` entries, `batch_uuid_16` must point to 16 bytes, `ngwaf_map_ptr` and
/// `derived_batch_uuids_ptr` may be null if their lengths are 0, and `out_ptr`/`out_len` must be writable.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn hs_fast_finalize_request_batch_v8(
    handle: *const HsFastHandle,
    prepared: *const HsFastPreparedBatch,
    source_indices_ptr: *const usize,
    source_indices_len: usize,
    batch_uuid_16: *const u8,
    ngwaf_map_ptr: *const u8,
    ngwaf_map_len: usize,
    derived_batch_uuids_ptr: *const u8,
    derived_batch_uuids_len: usize,
    max_chunk_bytes: usize,
    flags: u32,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let emit_projections = (flags & FINALIZE_FLAG_EMIT_PROJECTIONS) != 0;
    let emit_derived_rb = (flags & FINALIZE_FLAG_EMIT_DERIVED_RB) != 0;
    let omit_proj_json = (flags & FINALIZE_FLAG_OMIT_PROJECTIONS_JSON) != 0;
    let emit_value_rollup = (flags & FINALIZE_FLAG_EMIT_VALUE_ROLLUP) != 0;
    let emit_cmcd_rollup = (flags & FINALIZE_FLAG_EMIT_CMCD_ROLLUP) != 0;
    if handle.is_null()
        || prepared.is_null()
        || source_indices_ptr.is_null()
        || source_indices_len == 0
        || batch_uuid_16.is_null()
        || (ngwaf_map_ptr.is_null() && ngwaf_map_len > 0)
        || (derived_batch_uuids_ptr.is_null() && derived_batch_uuids_len > 0)
        || (flags & !ALL_FINALIZE_FLAGS_V8) != 0
        || (emit_derived_rb && !emit_projections)
        || (omit_proj_json && !emit_derived_rb)
        || ((emit_value_rollup || emit_cmcd_rollup) && !emit_derived_rb)
        || out_ptr.is_null()
        || out_len.is_null()
    {
        return 1;
    }
    *out_ptr = std::ptr::null_mut();
    *out_len = 0;

    let source_indices = slice::from_raw_parts(source_indices_ptr, source_indices_len);
    let uuid_slice = slice::from_raw_parts(batch_uuid_16, 16);
    let batch_uuid_raw: [u8; 16] = uuid_slice.try_into().unwrap();
    let ngwaf_bytes = if ngwaf_map_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(ngwaf_map_ptr, ngwaf_map_len)
    };
    let derived_bytes = if derived_batch_uuids_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(derived_batch_uuids_ptr, derived_batch_uuids_len)
    };
    match phase_b::finalize_request_batch(
        &*handle,
        &*prepared,
        source_indices,
        &batch_uuid_raw,
        ngwaf_bytes,
        derived_bytes,
        max_chunk_bytes,
        flags,
        true,
        false,
        false,
    ) {
        Ok(envelope) => {
            write_owned_buf(envelope, out_ptr, out_len);
            0
        }
        Err(_) => 2,
    }
}

/// Phase C/D step 2 (ABI v9): adds optional 30-minute `session_gap_buckets` rollup (`bit 7`).
///
/// Envelope: `[meta_len: u32 LE][meta_json][v1_zstd_0..][v2_zstd_0..][derived_zstd_0..]`.
///
/// # Safety
/// `handle` and `prepared` must be live pointers, `source_indices_ptr` must be valid for
/// `source_indices_len` entries, `batch_uuid_16` must point to 16 bytes, `ngwaf_map_ptr` and
/// `derived_batch_uuids_ptr` may be null if their lengths are 0, and `out_ptr`/`out_len` must be writable.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn hs_fast_finalize_request_batch_v9(
    handle: *const HsFastHandle,
    prepared: *const HsFastPreparedBatch,
    source_indices_ptr: *const usize,
    source_indices_len: usize,
    batch_uuid_16: *const u8,
    ngwaf_map_ptr: *const u8,
    ngwaf_map_len: usize,
    derived_batch_uuids_ptr: *const u8,
    derived_batch_uuids_len: usize,
    max_chunk_bytes: usize,
    flags: u32,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let emit_projections = (flags & FINALIZE_FLAG_EMIT_PROJECTIONS) != 0;
    let emit_derived_rb = (flags & FINALIZE_FLAG_EMIT_DERIVED_RB) != 0;
    let omit_proj_json = (flags & FINALIZE_FLAG_OMIT_PROJECTIONS_JSON) != 0;
    let emit_value_rollup = (flags & FINALIZE_FLAG_EMIT_VALUE_ROLLUP) != 0;
    let emit_cmcd_rollup = (flags & FINALIZE_FLAG_EMIT_CMCD_ROLLUP) != 0;
    let emit_session_rollup = (flags & FINALIZE_FLAG_EMIT_SESSION_ROLLUP) != 0;
    if handle.is_null()
        || prepared.is_null()
        || source_indices_ptr.is_null()
        || source_indices_len == 0
        || batch_uuid_16.is_null()
        || (ngwaf_map_ptr.is_null() && ngwaf_map_len > 0)
        || (derived_batch_uuids_ptr.is_null() && derived_batch_uuids_len > 0)
        || (flags & !ALL_FINALIZE_FLAGS_V9) != 0
        || (emit_derived_rb && !emit_projections)
        || (omit_proj_json && !emit_derived_rb)
        || ((emit_value_rollup || emit_cmcd_rollup || emit_session_rollup) && !emit_derived_rb)
        || out_ptr.is_null()
        || out_len.is_null()
    {
        return 1;
    }
    *out_ptr = std::ptr::null_mut();
    *out_len = 0;

    let source_indices = slice::from_raw_parts(source_indices_ptr, source_indices_len);
    let uuid_slice = slice::from_raw_parts(batch_uuid_16, 16);
    let batch_uuid_raw: [u8; 16] = uuid_slice.try_into().unwrap();
    let ngwaf_bytes = if ngwaf_map_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(ngwaf_map_ptr, ngwaf_map_len)
    };
    let derived_bytes = if derived_batch_uuids_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(derived_batch_uuids_ptr, derived_batch_uuids_len)
    };
    match phase_b::finalize_request_batch(
        &*handle,
        &*prepared,
        source_indices,
        &batch_uuid_raw,
        ngwaf_bytes,
        derived_bytes,
        max_chunk_bytes,
        flags,
        true,
        false,
        false,
    ) {
        Ok(envelope) => {
            write_owned_buf(envelope, out_ptr, out_len);
            0
        }
        Err(_) => 2,
    }
}

/// Phase C/D step 2 (ABI v10): adds optional additive `Float64` IPW rollup columns and
/// bumped semantic versions (`bit 8`).
///
/// Envelope: `[meta_len: u32 LE][meta_json][v1_zstd_0..][v2_zstd_0..][derived_zstd_0..]`.
///
/// # Safety
/// `handle` and `prepared` must be live pointers, `source_indices_ptr` must be valid for
/// `source_indices_len` entries, `batch_uuid_16` must point to 16 bytes, `ngwaf_map_ptr` and
/// `derived_batch_uuids_ptr` may be null if their lengths are 0, and `out_ptr`/`out_len` must be writable.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn hs_fast_finalize_request_batch_v10(
    handle: *const HsFastHandle,
    prepared: *const HsFastPreparedBatch,
    source_indices_ptr: *const usize,
    source_indices_len: usize,
    batch_uuid_16: *const u8,
    ngwaf_map_ptr: *const u8,
    ngwaf_map_len: usize,
    derived_batch_uuids_ptr: *const u8,
    derived_batch_uuids_len: usize,
    max_chunk_bytes: usize,
    flags: u32,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let emit_projections = (flags & FINALIZE_FLAG_EMIT_PROJECTIONS) != 0;
    let emit_derived_rb = (flags & FINALIZE_FLAG_EMIT_DERIVED_RB) != 0;
    let omit_proj_json = (flags & FINALIZE_FLAG_OMIT_PROJECTIONS_JSON) != 0;
    let emit_value_rollup = (flags & FINALIZE_FLAG_EMIT_VALUE_ROLLUP) != 0;
    let emit_cmcd_rollup = (flags & FINALIZE_FLAG_EMIT_CMCD_ROLLUP) != 0;
    let emit_session_rollup = (flags & FINALIZE_FLAG_EMIT_SESSION_ROLLUP) != 0;
    let emit_weighted_rollups = (flags & FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS) != 0;
    if handle.is_null()
        || prepared.is_null()
        || source_indices_ptr.is_null()
        || source_indices_len == 0
        || batch_uuid_16.is_null()
        || (ngwaf_map_ptr.is_null() && ngwaf_map_len > 0)
        || (derived_batch_uuids_ptr.is_null() && derived_batch_uuids_len > 0)
        || (flags & !ALL_FINALIZE_FLAGS_V10) != 0
        || (emit_derived_rb && !emit_projections)
        || (omit_proj_json && !emit_derived_rb)
        || ((emit_value_rollup || emit_cmcd_rollup || emit_session_rollup) && !emit_derived_rb)
        || (emit_weighted_rollups && !emit_projections)
        || out_ptr.is_null()
        || out_len.is_null()
    {
        return 1;
    }
    *out_ptr = std::ptr::null_mut();
    *out_len = 0;

    let source_indices = slice::from_raw_parts(source_indices_ptr, source_indices_len);
    let uuid_slice = slice::from_raw_parts(batch_uuid_16, 16);
    let batch_uuid_raw: [u8; 16] = uuid_slice.try_into().unwrap();
    let ngwaf_bytes = if ngwaf_map_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(ngwaf_map_ptr, ngwaf_map_len)
    };
    let derived_bytes = if derived_batch_uuids_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(derived_batch_uuids_ptr, derived_batch_uuids_len)
    };
    match phase_b::finalize_request_batch(
        &*handle,
        &*prepared,
        source_indices,
        &batch_uuid_raw,
        ngwaf_bytes,
        derived_bytes,
        max_chunk_bytes,
        flags,
        true,
        false,
        false,
    ) {
        Ok(envelope) => {
            write_owned_buf(envelope, out_ptr, out_len);
            0
        }
        Err(_) => 2,
    }
}

/// Phase C/D step 2 (ABI v11): emits `request_facts_v2.url_is_probe` (`UInt8`) immediately
/// after `url` in v2 RowBinary chunks so ClickHouse skips per-row `MATERIALIZED` evaluation.
///
/// Envelope: `[meta_len: u32 LE][meta_json][v1_zstd_0..][v2_zstd_0..][derived_zstd_0..]`.
///
/// # Safety
/// `handle` and `prepared` must be live pointers, `source_indices_ptr` must be valid for
/// `source_indices_len` entries, `batch_uuid_16` must point to 16 bytes, `ngwaf_map_ptr` and
/// `derived_batch_uuids_ptr` may be null if their lengths are 0, and `out_ptr`/`out_len` must be writable.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn hs_fast_finalize_request_batch_v11(
    handle: *const HsFastHandle,
    prepared: *const HsFastPreparedBatch,
    source_indices_ptr: *const usize,
    source_indices_len: usize,
    batch_uuid_16: *const u8,
    ngwaf_map_ptr: *const u8,
    ngwaf_map_len: usize,
    derived_batch_uuids_ptr: *const u8,
    derived_batch_uuids_len: usize,
    max_chunk_bytes: usize,
    flags: u32,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let emit_projections = (flags & FINALIZE_FLAG_EMIT_PROJECTIONS) != 0;
    let emit_derived_rb = (flags & FINALIZE_FLAG_EMIT_DERIVED_RB) != 0;
    let omit_proj_json = (flags & FINALIZE_FLAG_OMIT_PROJECTIONS_JSON) != 0;
    let emit_value_rollup = (flags & FINALIZE_FLAG_EMIT_VALUE_ROLLUP) != 0;
    let emit_cmcd_rollup = (flags & FINALIZE_FLAG_EMIT_CMCD_ROLLUP) != 0;
    let emit_session_rollup = (flags & FINALIZE_FLAG_EMIT_SESSION_ROLLUP) != 0;
    let emit_weighted_rollups = (flags & FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS) != 0;
    if handle.is_null()
        || prepared.is_null()
        || source_indices_ptr.is_null()
        || source_indices_len == 0
        || batch_uuid_16.is_null()
        || (ngwaf_map_ptr.is_null() && ngwaf_map_len > 0)
        || (derived_batch_uuids_ptr.is_null() && derived_batch_uuids_len > 0)
        || (flags & !ALL_FINALIZE_FLAGS_V10) != 0
        || (emit_derived_rb && !emit_projections)
        || (omit_proj_json && !emit_derived_rb)
        || ((emit_value_rollup || emit_cmcd_rollup || emit_session_rollup) && !emit_derived_rb)
        || (emit_weighted_rollups && !emit_projections)
        || out_ptr.is_null()
        || out_len.is_null()
    {
        return 1;
    }
    *out_ptr = std::ptr::null_mut();
    *out_len = 0;

    let source_indices = slice::from_raw_parts(source_indices_ptr, source_indices_len);
    let uuid_slice = slice::from_raw_parts(batch_uuid_16, 16);
    let batch_uuid_raw: [u8; 16] = uuid_slice.try_into().unwrap();
    let ngwaf_bytes = if ngwaf_map_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(ngwaf_map_ptr, ngwaf_map_len)
    };
    let derived_bytes = if derived_batch_uuids_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(derived_batch_uuids_ptr, derived_batch_uuids_len)
    };
    match phase_b::finalize_request_batch(
        &*handle,
        &*prepared,
        source_indices,
        &batch_uuid_raw,
        ngwaf_bytes,
        derived_bytes,
        max_chunk_bytes,
        flags,
        true,
        true,
        false,
    ) {
        Ok(envelope) => {
            write_owned_buf(envelope, out_ptr, out_len);
            0
        }
        Err(_) => 2,
    }
}

/// Phase C/D step 2 (ABI v12): optionally emits the 13 `_cmcd_*` columns (`bit 9`) directly in
/// `cmcd_projection_facts` RowBinary chunks so ClickHouse skips per-row `MATERIALIZED` evaluation.
///
/// Envelope: `[meta_len: u32 LE][meta_json][v1_zstd_0..][v2_zstd_0..][derived_zstd_0..]`.
///
/// # Safety
/// `handle` and `prepared` must be live pointers, `source_indices_ptr` must be valid for
/// `source_indices_len` entries, `batch_uuid_16` must point to 16 bytes, `ngwaf_map_ptr` and
/// `derived_batch_uuids_ptr` may be null if their lengths are 0, and `out_ptr`/`out_len` must be writable.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn hs_fast_finalize_request_batch_v12(
    handle: *const HsFastHandle,
    prepared: *const HsFastPreparedBatch,
    source_indices_ptr: *const usize,
    source_indices_len: usize,
    batch_uuid_16: *const u8,
    ngwaf_map_ptr: *const u8,
    ngwaf_map_len: usize,
    derived_batch_uuids_ptr: *const u8,
    derived_batch_uuids_len: usize,
    max_chunk_bytes: usize,
    flags: u32,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let emit_projections = (flags & FINALIZE_FLAG_EMIT_PROJECTIONS) != 0;
    let emit_derived_rb = (flags & FINALIZE_FLAG_EMIT_DERIVED_RB) != 0;
    let omit_proj_json = (flags & FINALIZE_FLAG_OMIT_PROJECTIONS_JSON) != 0;
    let emit_value_rollup = (flags & FINALIZE_FLAG_EMIT_VALUE_ROLLUP) != 0;
    let emit_cmcd_rollup = (flags & FINALIZE_FLAG_EMIT_CMCD_ROLLUP) != 0;
    let emit_session_rollup = (flags & FINALIZE_FLAG_EMIT_SESSION_ROLLUP) != 0;
    let emit_weighted_rollups = (flags & FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS) != 0;
    let emit_cmcd_cols = (flags & FINALIZE_FLAG_EMIT_CMCD_COLS) != 0;
    if handle.is_null()
        || prepared.is_null()
        || source_indices_ptr.is_null()
        || source_indices_len == 0
        || batch_uuid_16.is_null()
        || (ngwaf_map_ptr.is_null() && ngwaf_map_len > 0)
        || (derived_batch_uuids_ptr.is_null() && derived_batch_uuids_len > 0)
        || (flags & !ALL_FINALIZE_FLAGS_V12) != 0
        || (emit_derived_rb && !emit_projections)
        || (omit_proj_json && !emit_derived_rb)
        || ((emit_value_rollup || emit_cmcd_rollup || emit_session_rollup || emit_cmcd_cols)
            && !emit_derived_rb)
        || (emit_weighted_rollups && !emit_projections)
        || out_ptr.is_null()
        || out_len.is_null()
    {
        return 1;
    }
    *out_ptr = std::ptr::null_mut();
    *out_len = 0;

    let source_indices = slice::from_raw_parts(source_indices_ptr, source_indices_len);
    let uuid_slice = slice::from_raw_parts(batch_uuid_16, 16);
    let batch_uuid_raw: [u8; 16] = uuid_slice.try_into().unwrap();
    let ngwaf_bytes = if ngwaf_map_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(ngwaf_map_ptr, ngwaf_map_len)
    };
    let derived_bytes = if derived_batch_uuids_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(derived_batch_uuids_ptr, derived_batch_uuids_len)
    };
    match phase_b::finalize_request_batch(
        &*handle,
        &*prepared,
        source_indices,
        &batch_uuid_raw,
        ngwaf_bytes,
        derived_bytes,
        max_chunk_bytes,
        flags,
        true,
        true,
        emit_cmcd_cols,
    ) {
        Ok(envelope) => {
            write_owned_buf(envelope, out_ptr, out_len);
            0
        }
        Err(_) => 2,
    }
}

/// Phase C/D step 2 (ABI v13): allows omitting v1 `request_facts` RowBinary+zstd chunks (`bit 10`)
/// when `emit_v2` (`bit 0`) is set, keeping `"chunks":[]` in meta JSON.
///
/// Envelope: `[meta_len: u32 LE][meta_json][v2_zstd_0..][derived_zstd_0..]`.
///
/// # Safety
/// `handle` and `prepared` must be live pointers, `source_indices_ptr` must be valid for
/// `source_indices_len` entries, `batch_uuid_16` must point to 16 bytes, `ngwaf_map_ptr` and
/// `derived_batch_uuids_ptr` may be null if their lengths are 0, and `out_ptr`/`out_len` must be writable.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn hs_fast_finalize_request_batch_v13(
    handle: *const HsFastHandle,
    prepared: *const HsFastPreparedBatch,
    source_indices_ptr: *const usize,
    source_indices_len: usize,
    batch_uuid_16: *const u8,
    ngwaf_map_ptr: *const u8,
    ngwaf_map_len: usize,
    derived_batch_uuids_ptr: *const u8,
    derived_batch_uuids_len: usize,
    max_chunk_bytes: usize,
    flags: u32,
    out_ptr: *mut *mut u8,
    out_len: *mut usize,
) -> i32 {
    let emit_v2 = (flags & FINALIZE_FLAG_EMIT_V2) != 0;
    let emit_projections = (flags & FINALIZE_FLAG_EMIT_PROJECTIONS) != 0;
    let emit_derived_rb = (flags & FINALIZE_FLAG_EMIT_DERIVED_RB) != 0;
    let omit_proj_json = (flags & FINALIZE_FLAG_OMIT_PROJECTIONS_JSON) != 0;
    let emit_value_rollup = (flags & FINALIZE_FLAG_EMIT_VALUE_ROLLUP) != 0;
    let emit_cmcd_rollup = (flags & FINALIZE_FLAG_EMIT_CMCD_ROLLUP) != 0;
    let emit_session_rollup = (flags & FINALIZE_FLAG_EMIT_SESSION_ROLLUP) != 0;
    let emit_weighted_rollups = (flags & FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS) != 0;
    let emit_cmcd_cols = (flags & FINALIZE_FLAG_EMIT_CMCD_COLS) != 0;
    let omit_v1 = (flags & FINALIZE_FLAG_OMIT_V1) != 0;
    if handle.is_null()
        || prepared.is_null()
        || source_indices_ptr.is_null()
        || source_indices_len == 0
        || batch_uuid_16.is_null()
        || (ngwaf_map_ptr.is_null() && ngwaf_map_len > 0)
        || (derived_batch_uuids_ptr.is_null() && derived_batch_uuids_len > 0)
        || (flags & !ALL_FINALIZE_FLAGS_V13) != 0
        || (emit_derived_rb && !emit_projections)
        || (omit_proj_json && !emit_derived_rb)
        || ((emit_value_rollup || emit_cmcd_rollup || emit_session_rollup || emit_cmcd_cols)
            && !emit_derived_rb)
        || (emit_weighted_rollups && !emit_projections)
        || (omit_v1 && !emit_v2)
        || out_ptr.is_null()
        || out_len.is_null()
    {
        return 1;
    }
    *out_ptr = std::ptr::null_mut();
    *out_len = 0;

    let source_indices = slice::from_raw_parts(source_indices_ptr, source_indices_len);
    let uuid_slice = slice::from_raw_parts(batch_uuid_16, 16);
    let batch_uuid_raw: [u8; 16] = uuid_slice.try_into().unwrap();
    let ngwaf_bytes = if ngwaf_map_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(ngwaf_map_ptr, ngwaf_map_len)
    };
    let derived_bytes = if derived_batch_uuids_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(derived_batch_uuids_ptr, derived_batch_uuids_len)
    };
    match phase_b::finalize_request_batch(
        &*handle,
        &*prepared,
        source_indices,
        &batch_uuid_raw,
        ngwaf_bytes,
        derived_bytes,
        max_chunk_bytes,
        flags,
        true,
        true,
        emit_cmcd_cols,
    ) {
        Ok(envelope) => {
            write_owned_buf(envelope, out_ptr, out_len);
            0
        }
        Err(_) => 2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    fn sample_config_json() -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "event_ns_hex": "6ba7b8109dad11d180b400c04fd430c8",
            "promoted_keys": ["status", "resp_header_content_encoding", "content_encoding", "_fla_encoding_captured_v1", "_fla_insight_capture_v1", "p_type"],
            "presence_bits": [["url", 1], ["retrans", 2]],
            "insight_bits": [["p_type", 1]],
            "core_keys": ["url", "custom_fields", "raw_json"],
            "waf_rule_fields": [["waf_logged_rules", 4]],
            "encoding_bit": 8,
            "retrans_bit": 16,
            "map_verified_bit": 32,
            "ip_bit": 64,
            "proxy_type_bit": 128,
            "zstd_level": 1
        }))
        .unwrap()
    }

    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn handle_is_send_and_sync() {
        assert_send_sync::<HsFastHandle>();
    }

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
    fn hs_fast_abi_version_is_13() {
        assert_eq!(hs_fast_version(), 13);
    }

    #[test]
    fn finalize_v13_omit_v1_parity_and_guards() {
        let mut cfg_val: serde_json::Value = serde_json::from_slice(&sample_config_json()).unwrap();
        cfg_val["core_keys"] =
            serde_json::json!(["timestamp", "url", "custom_fields", "cmcd", "raw_json"]);
        cfg_val["promoted_v2_types"] = serde_json::json!([1, 1, 1, 1, 1, 1]);
        let handle = build_handle(&serde_json::to_vec(&cfg_val).unwrap()).unwrap();
        let raw = concat!(
            r#"{"timestamp":"2026-12-30T10:00:00Z","url":"/a","status":200,"zebra":"1","alpha":"2","cmcd":{"su":"1","br":"500"}}"#,
            "\n",
            r#"{"timestamp":"2026-12-30T10:00:01Z","url":"/b","status":201,"beta":"3","cmcd_ot":"v"}"#,
            "\n"
        );
        let meta = [("k0".to_owned(), "v0".to_owned(), 0usize, raw.len())];
        let Ok(prepared) =
            phase_b::prepare_request_batch(&handle, raw.as_bytes(), &meta, 0, "svc", "t1")
        else {
            panic!("prepare_request_batch failed");
        };
        let uuid = [7u8; 16];
        let indices = [0usize];

        let unpack = |env: &[u8]| -> (serde_json::Value, Vec<u8>) {
            let meta_len = u32::from_le_bytes(env[..4].try_into().unwrap()) as usize;
            let meta_json: serde_json::Value =
                serde_json::from_slice(&env[4..4 + meta_len]).unwrap();
            let mut off = 4 + meta_len;
            for c in meta_json["chunks"].as_array().unwrap() {
                off += c["zstd_len"].as_u64().unwrap() as usize;
            }
            let mut v2_raw = Vec::new();
            for c in meta_json["chunks_v2"].as_array().unwrap() {
                let zlen = c["zstd_len"].as_u64().unwrap() as usize;
                v2_raw.extend_from_slice(&zstd::decode_all(&env[off..off + zlen]).unwrap());
                off += zlen;
            }
            assert_eq!(off, env.len());
            (meta_json, v2_raw)
        };

        let mut out_ptr: *mut u8 = std::ptr::null_mut();
        let mut out_len: usize = 0;
        unsafe {
            assert_eq!(
                hs_fast_finalize_request_batch_v12(
                    &handle,
                    &prepared,
                    indices.as_ptr(),
                    1,
                    uuid.as_ptr(),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    0,
                    FINALIZE_FLAG_EMIT_V2 | FINALIZE_FLAG_OMIT_V1,
                    &mut out_ptr,
                    &mut out_len,
                ),
                1
            );
            assert_eq!(
                hs_fast_finalize_request_batch_v13(
                    &handle,
                    &prepared,
                    indices.as_ptr(),
                    1,
                    uuid.as_ptr(),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    0,
                    FINALIZE_FLAG_OMIT_V1,
                    &mut out_ptr,
                    &mut out_len,
                ),
                1
            );
            assert_eq!(
                hs_fast_finalize_request_batch_v13(
                    &handle,
                    &prepared,
                    indices.as_ptr(),
                    1,
                    uuid.as_ptr(),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    0,
                    FINALIZE_FLAG_EMIT_V2 | (1 << 11),
                    &mut out_ptr,
                    &mut out_len,
                ),
                1
            );
            assert_eq!(
                hs_fast_finalize_request_batch_v13(
                    &handle,
                    &prepared,
                    indices.as_ptr(),
                    1,
                    uuid.as_ptr(),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    0,
                    FINALIZE_FLAG_EMIT_V2,
                    &mut out_ptr,
                    &mut out_len,
                ),
                0
            );
            let env_both = slice::from_raw_parts(out_ptr, out_len).to_vec();
            hs_fast_free(out_ptr, out_len);
            assert_eq!(
                hs_fast_finalize_request_batch_v13(
                    &handle,
                    &prepared,
                    indices.as_ptr(),
                    1,
                    uuid.as_ptr(),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    0,
                    FINALIZE_FLAG_EMIT_V2 | FINALIZE_FLAG_OMIT_V1,
                    &mut out_ptr,
                    &mut out_len,
                ),
                0
            );
            let env_v2 = slice::from_raw_parts(out_ptr, out_len).to_vec();
            hs_fast_free(out_ptr, out_len);

            let (meta_both, v2_both) = unpack(&env_both);
            let (meta_v2, v2_only) = unpack(&env_v2);
            assert!(!meta_both["chunks"].as_array().unwrap().is_empty());
            assert_eq!(meta_v2["chunks"], serde_json::json!([]));
            assert_eq!(meta_v2["chunks_v2"], meta_both["chunks_v2"]);
            assert_eq!(meta_v2["digest"], meta_both["digest"]);
            assert_eq!(meta_v2["row_count"], meta_both["row_count"]);
            assert_eq!(meta_v2["min_ts_ms"], meta_both["min_ts_ms"]);
            assert_eq!(meta_v2["max_ts_ms"], meta_both["max_ts_ms"]);
            assert_eq!(v2_only, v2_both);
        }

        let bad_cmcd = r#"{"timestamp":"2026-12-30T10:00:00Z","url":"/bad","cmcd":{"br":123}}"#;
        let bad_meta = [("k0".to_owned(), "v0".to_owned(), 0usize, bad_cmcd.len())];
        let Ok(bad_prep) =
            phase_b::prepare_request_batch(&handle, bad_cmcd.as_bytes(), &bad_meta, 0, "svc", "t1")
        else {
            panic!("prepare_request_batch failed for bad_cmcd");
        };
        unsafe {
            assert_eq!(
                hs_fast_finalize_request_batch_v13(
                    &handle,
                    &bad_prep,
                    indices.as_ptr(),
                    1,
                    uuid.as_ptr(),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    0,
                    FINALIZE_FLAG_EMIT_V2,
                    &mut out_ptr,
                    &mut out_len,
                ),
                2
            );
            assert_eq!(
                hs_fast_finalize_request_batch_v13(
                    &handle,
                    &bad_prep,
                    indices.as_ptr(),
                    1,
                    uuid.as_ptr(),
                    std::ptr::null(),
                    0,
                    std::ptr::null(),
                    0,
                    0,
                    FINALIZE_FLAG_EMIT_V2 | FINALIZE_FLAG_OMIT_V1,
                    &mut out_ptr,
                    &mut out_len,
                ),
                2
            );
        }
        assert_eq!(
            phase_b::finalize_request_batch(
                &handle,
                &prepared,
                &indices,
                &uuid,
                &[],
                &[],
                0,
                FINALIZE_FLAG_OMIT_V1,
                true,
                true,
                false,
            ),
            Err("omit_v1_requires_emit_v2")
        );
    }

    #[test]
    fn url_is_probe_matches_ascii_case_insensitive_needles() {
        let handle = build_handle(&sample_config_json()).unwrap();
        for needle in DEFAULT_URL_PROBE_NEEDLES {
            assert_eq!(handle.is_url_probe(needle), 1, "exact {needle}");
            assert_eq!(
                handle.is_url_probe(&format!("/x/{}/y", needle.to_ascii_uppercase())),
                1,
                "upper {needle}"
            );
            let mut mixed = String::new();
            for (i, ch) in needle.chars().enumerate() {
                if i % 2 == 0 {
                    mixed.push(ch.to_ascii_uppercase());
                } else {
                    mixed.push(ch.to_ascii_lowercase());
                }
            }
            assert_eq!(handle.is_url_probe(&mixed), 1, "mixed {needle}");
        }
        for clean in [
            "",
            "/",
            "/index.html",
            "/static/app.js",
            "/products/widget",
            "/admi",
            "/\u{212a}onfig",
            "/\u{017f}hell",
            "/\u{0130}dmin",
        ] {
            assert_eq!(handle.is_url_probe(clean), 0, "clean {clean:?}");
        }

        let many: Vec<String> = (0..35).map(|i| format!("needle-{i:02}")).collect();
        let mut cfg_val: serde_json::Value = serde_json::from_slice(&sample_config_json()).unwrap();
        cfg_val["url_probe_needles"] = serde_json::json!(many);
        let many_handle = build_handle(&serde_json::to_vec(&cfg_val).unwrap()).unwrap();
        assert_eq!(many_handle.is_url_probe("/NEEDLE-34/hit"), 1);
        assert_eq!(many_handle.is_url_probe("/needle-99"), 0);

        cfg_val["url_probe_needles"] = serde_json::json!([""]);
        let empty_handle = build_handle(&serde_json::to_vec(&cfg_val).unwrap()).unwrap();
        assert_eq!(empty_handle.is_url_probe(""), 1);
        assert_eq!(empty_handle.is_url_probe("/anything"), 1);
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

    #[test]
    fn parse_counter_str_matches_python_contract() {
        assert_eq!(parse_counter_str("0"), Some(0));
        assert_eq!(parse_counter_str("001.00"), Some(1));
        assert_eq!(parse_counter_str(" 001.00 "), Some(1));
        assert_eq!(parse_counter_str(&"0".repeat(21)), Some(0));
        assert_eq!(
            parse_counter_str("9223372036854775807"),
            Some(9_223_372_036_854_775_807)
        );
        assert_eq!(parse_counter_str("9223372036854775808"), None);
        assert_eq!(parse_counter_str("12345678901234567890"), None);
        assert_eq!(parse_counter_str("1.5"), None);
        assert_eq!(parse_counter_str("1e2"), None);
        assert_eq!(parse_counter_str("1."), None);
        assert_eq!(parse_counter_str("-1"), None);
        assert_eq!(parse_counter_str("-0"), None);
        assert_eq!(parse_counter_str("\t1"), None);
        assert_eq!(parse_counter_str(""), None);
    }

    #[test]
    fn retrans_counter_from_value_matches_python_float_and_int_rules() {
        assert_eq!(retrans_counter_from_value(&serde_json::json!(0)), Some(0));
        assert_eq!(
            retrans_counter_from_value(&serde_json::json!(9_223_372_036_854_775_807i64)),
            Some(9_223_372_036_854_775_807)
        );
        assert_eq!(
            retrans_counter_from_value(&serde_json::json!(9_223_372_036_854_775_808u64)),
            None
        );
        assert_eq!(retrans_counter_from_value(&serde_json::json!(1.0)), Some(1));
        assert_eq!(
            retrans_counter_from_value(&serde_json::json!(1e15)),
            Some(1_000_000_000_000_000)
        );
        assert_eq!(retrans_counter_from_value(&serde_json::json!(1e16)), None);
        assert_eq!(retrans_counter_from_value(&serde_json::json!(-0.0)), None);
        assert_eq!(retrans_counter_from_value(&serde_json::json!(1.5)), None);
        assert_eq!(retrans_counter_from_value(&serde_json::json!(true)), None);
        assert_eq!(retrans_counter_from_value(&serde_json::json!(false)), None);
        assert_eq!(
            retrans_counter_from_value(&serde_json::json!("001.00")),
            Some(1)
        );
    }

    #[test]
    fn parse_raw_retrans_handles_all_edge_cases() {
        let cases = [
            (r#"{"retrans":0}"#, Some(0)),
            (r#"{"retrans":5.0}"#, Some(5)),
            (r#"{"retrans":1.5}"#, None),
            (r#"{"retrans":1e2}"#, None),
            (r#"{"retrans":"001.00"}"#, Some(1)),
            (r#"{"retrans":"\u0031"}"#, Some(1)),
            (r#"{"retrans":true}"#, None),
            (r#"{"retrans":false}"#, None),
            (r#"{"retrans":null}"#, None),
            (r#"{"retrans":0,"retrans":2}"#, Some(2)),
            (r#"{"retrans":2,"retrans":1.5}"#, None),
            (r#"{"retrans":2,"retrans":null}"#, None),
            (r#"{"re\u0074rans":3}"#, Some(3)),
            (r#"{"retrans":9223372036854775807}"#, Some(i64::MAX as u64)),
            (r#"{"retrans":9223372036854775808}"#, None),
            (r#"{"foo":{"retrans":1}}"#, None),
            (r#"{"custom_fields":{"sub":{"retrans":1}}}"#, None),
            (r#"{"custom_fields":{"retrans":4}}"#, Some(4)),
            (
                r#"{"custom_fields":{"retrans":4},"custom_fields":{}}"#,
                None,
            ),
            (r#"{"retrans":0,"custom_fields":{"retrans":1}}"#, Some(0)),
            (r#"{"retrans":null,"custom_fields":{"retrans":1}}"#, None),
            (
                r#"{"_record_kind":"event","retrans":null,"custom_fields":{"retrans":7}}"#,
                Some(7),
            ),
            (
                r#"{"_record_kind":"event","_record_kind":"other","retrans":null,"custom_fields":{"retrans":7}}"#,
                None,
            ),
            (r#"{"url":"/\"retrans\":1"}"#, None),
            (r#"{"url":"/"}"#, None),
            (r#"{"retrans":01}"#, None),
            (r#"{"retrans":1,"extra":}"#, None),
            (r#"{"retrans":1} trailing"#, None),
            (r#"{"retrans":1,}"#, None),
            (r#"{"retrans":1,"bad":"\uD800"}"#, None),
        ];
        for (raw, expected) in cases {
            assert_eq!(parse_raw_retrans(raw), expected, "raw={raw}");
        }
        let deep = format!(
            "{{\"retrans\":1,\"d\":{}{}{}",
            "[".repeat(130),
            "]".repeat(130),
            "}"
        );
        assert_eq!(parse_raw_retrans(&deep), None);
    }

    #[test]
    fn handle_ffi_lifecycle_and_concurrency() {
        let cfg = sample_config_json();
        let mut handle_ptr: *mut HsFastHandle = std::ptr::null_mut();
        unsafe {
            assert_eq!(
                hs_fast_handle_create(std::ptr::null(), 0, &mut handle_ptr),
                1
            );
            assert_eq!(
                hs_fast_handle_create(b"{bad".as_ptr(), 4, &mut handle_ptr),
                2
            );
            assert!(handle_ptr.is_null());
            assert_eq!(
                hs_fast_handle_create(cfg.as_ptr(), cfg.len(), &mut handle_ptr),
                0
            );
            assert!(!handle_ptr.is_null());
            let mut out_ptr: *mut u8 = std::ptr::null_mut();
            let mut out_len: usize = 0;
            let uuid = [0u8; 16];
            assert_eq!(
                hs_fast_encode_request_facts_v3(
                    handle_ptr,
                    [0xffu8].as_ptr(),
                    1,
                    uuid.as_ptr(),
                    b"[]".as_ptr(),
                    2,
                    &mut out_ptr,
                    &mut out_len,
                ),
                2
            );
            hs_fast_handle_free(handle_ptr);
        }

        let handle = Arc::new(build_handle(&cfg).unwrap());
        let meta = serde_json::to_vec(&serde_json::json!([[
            "evt-1",
            1_700_000_000_000i64,
            1_700_000_000_000i64,
            "k",
            "v",
            0u64,
            "t1",
            "US",
            "198.51.100.1",
            "/",
            {"url": "/", "retrans": 1},
            null,
            "{\"retrans\":1}"
        ]]))
        .unwrap();
        let threads: Vec<_> = (0..4)
            .map(|i| {
                let h = Arc::clone(&handle);
                let m = meta.clone();
                thread::spawn(move || {
                    let svc = format!("svc-{i}");
                    let uuid = [i as u8; 16];
                    let out = encode_with_handle(&h, &svc, &uuid, &m).unwrap();
                    assert!(!out.is_empty());
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
    }
}
