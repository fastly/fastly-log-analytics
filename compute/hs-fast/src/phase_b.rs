//! Phase B single-pass request-object decode, normalize, identity, enrichment,
//! digest, pre-split RowBinary+zstd encoding, and slim projection emission.

use crate::cmcd_rollup::CmcdRollupAccumulator;
use crate::derived_rb::{
    compress_zstd, parse_derived_batch_uuids, sha256_hex_prefixed, CmcdTableEncoder,
    DerivedRbOutput,
};
use crate::projections::ProjectionAccumulator;
use crate::session_rollup::SessionRollupAccumulator;
use crate::sha1;
use crate::value_rollup::ValueRollupAccumulator;
use crate::{
    format_i64_stack, format_u64_stack, is_cmcd_key, parse_raw_retrans_with_depth, write_str,
    write_varuint, HsFastHandle, FINALIZE_FLAG_EMIT_ASSETS_ROLLUP, FINALIZE_FLAG_EMIT_CMCD_ROLLUP,
    FINALIZE_FLAG_EMIT_DERIVED_RB, FINALIZE_FLAG_EMIT_PROJECTIONS,
    FINALIZE_FLAG_EMIT_SESSION_ROLLUP, FINALIZE_FLAG_EMIT_V2, FINALIZE_FLAG_EMIT_VALUE_ROLLUP,
    FINALIZE_FLAG_OMIT_PROJECTIONS_JSON, FINALIZE_FLAG_OMIT_V1, FLAG_CORE, FLAG_IGNORE_NESTED,
    FLAG_IS_CLIENT_IP, FLAG_IS_CONTENT_ENCODING, FLAG_IS_PTYPE, FLAG_WAF, NO_PROMOTED,
};
use ahash::{AHashMap, AHashSet};
use flate2::bufread::GzDecoder;
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::io::{Cursor, Read};

const DEFAULT_MAX_DECOMPRESSED_BYTES: usize = 128 * 1024 * 1024;
const DEFAULT_MAX_CHUNK_BYTES: usize = 17 * 512 * 1024;
const DECOMPRESS_CHUNK_BYTES: usize = 64 * 1024;
const MAX_JSON_DEPTH: usize = 1024;

const V2_TYPE_DROP: u8 = 0;
const V2_TYPE_STRING: u8 = 1;
const V2_TYPE_UINT32_DEFAULT_ZERO: u8 = 2;
const V2_TYPE_BOOL_DEFAULT_ZERO: u8 = 3;
const V2_TYPE_NULLABLE_UINT8: u8 = 4;
const V2_TYPE_NULLABLE_UINT16: u8 = 5;
const V2_TYPE_NULLABLE_UINT32: u8 = 6;
const V2_TYPE_NULLABLE_UINT64: u8 = 7;
const V2_TYPE_NULLABLE_INT64: u8 = 8;
const V2_TYPE_NULLABLE_BOOL: u8 = 9;
const V2_TYPE_NULLABLE_FLOAT64: u8 = 10;

#[derive(Clone, Debug)]
pub(crate) enum JsonValue {
    Null,
    Bool(bool),
    Int(i64),
    Uint(u64),
    Float(f64),
    Str(String),
    Arr(Vec<JsonValue>),
    Obj(AHashMap<String, JsonValue>),
}

impl JsonValue {
    #[inline]
    fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    #[inline]
    pub(crate) fn is_py_truthy(&self) -> bool {
        match self {
            Self::Null => false,
            Self::Bool(b) => *b,
            Self::Int(i) => *i != 0,
            Self::Uint(u) => *u != 0,
            Self::Float(f) => *f != 0.0,
            Self::Str(s) => !s.is_empty(),
            Self::Arr(a) => !a.is_empty(),
            Self::Obj(m) => !m.is_empty(),
        }
    }

    #[inline]
    fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }

    #[inline]
    fn as_i64_exact(&self) -> Option<i64> {
        match self {
            Self::Int(i) => Some(*i),
            Self::Uint(u) => i64::try_from(*u).ok(),
            _ => None,
        }
    }

    fn as_retrans_counter(&self) -> Option<u64> {
        match self {
            Self::Int(i) => (*i >= 0).then_some(*i as u64),
            Self::Uint(u) => (*u < (1u64 << 63)).then_some(*u),
            Self::Float(f) => {
                if !f.is_finite()
                    || *f < 0.0
                    || f.is_sign_negative()
                    || *f >= 1e16
                    || f.fract() != 0.0
                {
                    None
                } else {
                    Some(*f as u64)
                }
            }
            Self::Str(s) => crate::parse_counter_str(s),
            _ => None,
        }
    }
}

pub(crate) struct PreparedRow {
    pub(crate) event: AHashMap<String, JsonValue>,
    pub(crate) event_id: String,
    base_event_ms: Option<i64>,
    event_ms: Option<i64>,
    ingest_ms: Option<i64>,
    ingest_invalid: bool,
    line_ordinal: u64,
    pub(crate) mask: u32,
    insight_mask: u32,
    waf_req_id: Option<String>,
}

pub(crate) struct PreparedSource {
    source_object_key: String,
    source_object_version: String,
    rows: Vec<PreparedRow>,
    waf_req_ids: Vec<String>,
    dead_letters: Vec<(u64, Vec<u8>, String)>,
    decoded_rows: usize,
    decoded_bytes: usize,
    log_lines: usize,
    error: Option<String>,
}

pub struct HsFastPreparedBatch {
    service_id: String,
    transform_version: String,
    sources: Vec<PreparedSource>,
    waf_req_ids: Vec<String>,
    deferred_from_index: Option<usize>,
}

pub struct HsFastPrepared(HsFastPreparedBatch);

fn write_dead_letters_json(out: &mut Vec<u8>, dead_letters: &[(u64, Vec<u8>, String)]) {
    out.push(b'[');
    for (idx, (ord, raw, reason)) in dead_letters.iter().enumerate() {
        if idx > 0 {
            out.push(b',');
        }
        out.push(b'[');
        let mut nbuf = [0u8; 20];
        out.extend_from_slice(format_u64_stack(*ord, &mut nbuf));
        out.push(b',');
        let b64 = encode_base64(raw);
        write_json_str(out, &b64);
        out.push(b',');
        write_json_str(out, reason);
        out.push(b']');
    }
    out.push(b']');
}

impl HsFastPreparedBatch {
    pub fn waf_ids_json(&self) -> Vec<u8> {
        serde_json::to_vec(&self.waf_req_ids).unwrap_or_else(|_| b"[]".to_vec())
    }

    pub fn meta_json(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.sources.len() * 128 + 64);
        let mut nbuf = [0u8; 20];
        out.extend_from_slice(b"{\"deferred_from_index\":");
        match self.deferred_from_index {
            Some(idx) => out.extend_from_slice(format_u64_stack(idx as u64, &mut nbuf)),
            None => out.extend_from_slice(b"null"),
        }
        out.extend_from_slice(b",\"sources\":[");
        for (si, src) in self.sources.iter().enumerate() {
            if si > 0 {
                out.push(b',');
            }
            out.extend_from_slice(b"{\"decoded_rows\":");
            out.extend_from_slice(format_u64_stack(src.decoded_rows as u64, &mut nbuf));
            out.extend_from_slice(b",\"accepted_rows\":");
            out.extend_from_slice(format_u64_stack(src.rows.len() as u64, &mut nbuf));
            out.extend_from_slice(b",\"quarantined_rows\":");
            out.extend_from_slice(format_u64_stack(src.dead_letters.len() as u64, &mut nbuf));
            out.extend_from_slice(b",\"decoded_bytes\":");
            out.extend_from_slice(format_u64_stack(src.decoded_bytes as u64, &mut nbuf));
            out.extend_from_slice(b",\"log_lines\":");
            out.extend_from_slice(format_u64_stack(src.log_lines as u64, &mut nbuf));
            out.extend_from_slice(b",\"error\":");
            match src.error.as_deref() {
                Some(err) => write_json_str(&mut out, err),
                None => out.extend_from_slice(b"null"),
            }
            out.extend_from_slice(b",\"waf_req_ids\":");
            out.push(b'[');
            for (wi, wid) in src.waf_req_ids.iter().enumerate() {
                if wi > 0 {
                    out.push(b',');
                }
                write_json_str(&mut out, wid);
            }
            out.extend_from_slice(b"],\"dead_letters\":");
            write_dead_letters_json(&mut out, &src.dead_letters);
            out.push(b'}');
        }
        out.extend_from_slice(b"]}");
        out
    }
}

impl HsFastPrepared {
    pub fn waf_ids_json(&self) -> Vec<u8> {
        self.0.waf_ids_json()
    }

    pub fn dead_letters_json(&self) -> Vec<u8> {
        let Some(src) = self.0.sources.first() else {
            return b"[]".to_vec();
        };
        let mut out = Vec::with_capacity(src.dead_letters.len() * 64 + 2);
        write_dead_letters_json(&mut out, &src.dead_letters);
        out
    }

    pub fn stats_json(&self) -> Vec<u8> {
        let Some(src) = self.0.sources.first() else {
            return b"{}".to_vec();
        };
        serde_json::to_vec(&serde_json::json!({
            "decoded_rows": src.decoded_rows,
            "accepted_rows": src.rows.len(),
            "quarantined_rows": src.dead_letters.len(),
            "decoded_bytes": src.decoded_bytes,
            "log_lines": src.log_lines,
        }))
        .unwrap_or_else(|_| b"{}".to_vec())
    }
}

pub(crate) enum PrepareError {
    Fallback,
    PayloadError(String),
}

// ---------------------------------------------------------------------------
// Bounded decompression matching backend/high_scale/query.py:184-245
// ---------------------------------------------------------------------------

fn read_bounded<R: Read>(
    reader: &mut R,
    out: &mut Vec<u8>,
    max_bytes: usize,
    err_label: &str,
) -> Result<(), String> {
    let mut buf = vec![0u8; DECOMPRESS_CHUNK_BYTES];
    loop {
        let remaining = max_bytes.saturating_sub(out.len());
        let to_read = buf.len().min(remaining.saturating_add(1));
        let n = reader
            .read(&mut buf[..to_read])
            .map_err(|_| err_label.to_owned())?;
        if n == 0 {
            return Ok(());
        }
        if out.len().saturating_add(n) > max_bytes {
            return Err("Decompressed payload exceeds maximum allowed size".to_owned());
        }
        out.extend_from_slice(&buf[..n]);
    }
}

fn decompress_gzip_bounded(payload: &[u8], max_bytes: usize) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(
        payload
            .len()
            .min(max_bytes)
            .saturating_mul(2)
            .min(max_bytes),
    );
    let mut offset = 0;
    while offset < payload.len() {
        let rest = &payload[offset..];
        if rest.len() < 2 || rest[0] != 0x1f || rest[1] != 0x8b {
            if rest.iter().all(|&b| b == 0) {
                break;
            }
            return Err("source gzip payload is invalid".to_owned());
        }
        let mut cursor = Cursor::new(rest);
        {
            let mut decoder = GzDecoder::new(&mut cursor);
            read_bounded(
                &mut decoder,
                &mut out,
                max_bytes,
                "source gzip payload is invalid",
            )?;
        }
        let consumed = cursor.position() as usize;
        if consumed == 0 {
            return Err("source gzip payload is invalid".to_owned());
        }
        offset += consumed;
    }
    Ok(out)
}

fn decompress_zstd_bounded(payload: &[u8], max_bytes: usize) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(
        payload
            .len()
            .min(max_bytes)
            .saturating_mul(2)
            .min(max_bytes),
    );
    let mut decoder = zstd::stream::read::Decoder::new(Cursor::new(payload))
        .map_err(|_| "source zstd payload is invalid".to_owned())?;
    read_bounded(
        &mut decoder,
        &mut out,
        max_bytes,
        "source zstd payload is invalid",
    )?;
    Ok(out)
}

pub(crate) fn decode_payload<'a>(
    payload: &'a [u8],
    max_decompressed_bytes: usize,
) -> Result<Cow<'a, [u8]>, String> {
    let limit = if max_decompressed_bytes == 0 {
        DEFAULT_MAX_DECOMPRESSED_BYTES
    } else {
        max_decompressed_bytes
    };
    if payload.len() >= 2 && payload[0] == 0x1f && payload[1] == 0x8b {
        return decompress_gzip_bounded(payload, limit).map(Cow::Owned);
    }
    if payload.len() >= 4 && payload[..4] == [0x28, 0xb5, 0x2f, 0xfd] {
        return decompress_zstd_bounded(payload, limit).map(Cow::Owned);
    }
    if payload.len() > limit {
        return Err("Decompressed payload exceeds maximum allowed size".to_owned());
    }
    Ok(Cow::Borrowed(payload))
}

// Python bytes.splitlines() splits on \n, \r\n, and \r only (not \x0b/\x0c/\x1c..).
struct ByteLines<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Iterator for ByteLines<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<Self::Item> {
        if self.pos >= self.bytes.len() {
            return None;
        }
        let start = self.pos;
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'\n' {
                let end = self.pos;
                self.pos += 1;
                return Some(&self.bytes[start..end]);
            }
            if b == b'\r' {
                let end = self.pos;
                self.pos += 1;
                if self.pos < self.bytes.len() && self.bytes[self.pos] == b'\n' {
                    self.pos += 1;
                }
                return Some(&self.bytes[start..end]);
            }
            self.pos += 1;
        }
        Some(&self.bytes[start..self.bytes.len()])
    }
}

#[inline]
fn is_py_bytes_ws(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c)
}

// ---------------------------------------------------------------------------
// Iterative strict JSON parser matching json_compat.loads
// ---------------------------------------------------------------------------

enum ParseFrame {
    Obj {
        map: AHashMap<String, JsonValue>,
        pending_key: Option<String>,
    },
    Arr(Vec<JsonValue>),
}

struct StrictJsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> StrictJsonParser<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    #[inline]
    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len()
            && matches!(self.bytes[self.pos], b' ' | b'\t' | b'\n' | b'\r')
        {
            self.pos += 1;
        }
    }

    fn parse_literal(&mut self, lit: &[u8]) -> Result<(), String> {
        if self.pos + lit.len() > self.bytes.len()
            || &self.bytes[self.pos..self.pos + lit.len()] != lit
        {
            return Err("invalid JSON literal".to_owned());
        }
        self.pos += lit.len();
        Ok(())
    }

    fn parse_hex4(&mut self) -> Result<u16, String> {
        if self.pos + 4 > self.bytes.len() {
            return Err("truncated unicode escape".to_owned());
        }
        let mut val: u16 = 0;
        for _ in 0..4 {
            let b = self.bytes[self.pos];
            self.pos += 1;
            let d = match b {
                b'0'..=b'9' => (b - b'0') as u16,
                b'a'..=b'f' => (b - b'a' + 10) as u16,
                b'A'..=b'F' => (b - b'A' + 10) as u16,
                _ => return Err("invalid hex escape".to_owned()),
            };
            val = (val << 4) | d;
        }
        Ok(val)
    }

    fn parse_string(&mut self) -> Result<String, String> {
        if self.bytes.get(self.pos) != Some(&b'"') {
            return Err("expected string".to_owned());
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
                    let tail = std::str::from_utf8(&self.bytes[seg_start..end])
                        .map_err(|_| "invalid UTF-8 in string".to_owned())?;
                    s.push_str(tail);
                    return Ok(s);
                }
                return std::str::from_utf8(&self.bytes[start..end])
                    .map(str::to_owned)
                    .map_err(|_| "invalid UTF-8 in string".to_owned());
            }
            if b < 0x20 {
                return Err("unescaped control character in string".to_owned());
            }
            if b == b'\\' {
                let esc_pos = self.pos;
                self.pos += 1;
                let esc = *self
                    .bytes
                    .get(self.pos)
                    .ok_or_else(|| "truncated escape".to_owned())?;
                self.pos += 1;
                let ch = match esc {
                    b'"' => '"',
                    b'\\' => '\\',
                    b'/' => '/',
                    b'b' => '\x08',
                    b'f' => '\x0c',
                    b'n' => '\n',
                    b'r' => '\r',
                    b't' => '\t',
                    b'u' => {
                        let u1 = self.parse_hex4()?;
                        if (0xD800..=0xDBFF).contains(&u1) {
                            if self.pos + 2 > self.bytes.len()
                                || self.bytes[self.pos] != b'\\'
                                || self.bytes[self.pos + 1] != b'u'
                            {
                                return Err("lone high surrogate".to_owned());
                            }
                            self.pos += 2;
                            let u2 = self.parse_hex4()?;
                            if !(0xDC00..=0xDFFF).contains(&u2) {
                                return Err("invalid low surrogate".to_owned());
                            }
                            let code =
                                0x10000 + (((u1 - 0xD800) as u32) << 10) + ((u2 - 0xDC00) as u32);
                            char::from_u32(code).ok_or_else(|| "invalid codepoint".to_owned())?
                        } else if (0xDC00..=0xDFFF).contains(&u1) {
                            return Err("lone low surrogate".to_owned());
                        } else {
                            char::from_u32(u1 as u32)
                                .ok_or_else(|| "invalid codepoint".to_owned())?
                        }
                    }
                    _ => return Err("invalid escape sequence".to_owned()),
                };
                let buf = out.get_or_insert_with(String::new);
                let seg = std::str::from_utf8(&self.bytes[seg_start..esc_pos])
                    .map_err(|_| "invalid UTF-8 in string".to_owned())?;
                buf.push_str(seg);
                buf.push(ch);
                seg_start = self.pos;
            } else {
                self.pos += 1;
            }
        }
        Err("unterminated string".to_owned())
    }

    fn parse_number(&mut self) -> Result<JsonValue, String> {
        let start = self.pos;
        let is_neg = if self.bytes.get(self.pos) == Some(&b'-') {
            self.pos += 1;
            true
        } else {
            false
        };
        match self.bytes.get(self.pos).copied() {
            Some(b'0') => {
                self.pos += 1;
                if matches!(self.bytes.get(self.pos), Some(b'0'..=b'9')) {
                    return Err("leading zero in number".to_owned());
                }
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                    self.pos += 1;
                }
            }
            _ => return Err("invalid number".to_owned()),
        }
        let mut is_float = false;
        if self.bytes.get(self.pos) == Some(&b'.') {
            is_float = true;
            self.pos += 1;
            let frac_start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
            if self.pos == frac_start {
                return Err("invalid fractional number".to_owned());
            }
        }
        if matches!(self.bytes.get(self.pos), Some(&b'e' | &b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.bytes.get(self.pos), Some(&b'+' | &b'-')) {
                self.pos += 1;
            }
            let exp_start = self.pos;
            while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_digit() {
                self.pos += 1;
            }
            if self.pos == exp_start {
                return Err("invalid exponent".to_owned());
            }
        }
        let text = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| "invalid number utf8".to_owned())?;
        if !is_float {
            if is_neg {
                if let Ok(i) = text.parse::<i64>() {
                    return Ok(JsonValue::Int(i));
                }
            } else if let Ok(i) = text.parse::<i64>() {
                return Ok(JsonValue::Int(i));
            } else if let Ok(u) = text.parse::<u64>() {
                return Ok(JsonValue::Uint(u));
            }
        }
        let f = text
            .parse::<f64>()
            .map_err(|_| "number is infinity when parsed as double".to_owned())?;
        if !f.is_finite() {
            return Err("number is infinity when parsed as double".to_owned());
        }
        Ok(JsonValue::Float(f))
    }

    fn parse_top_object(&mut self) -> Result<AHashMap<String, JsonValue>, String> {
        self.skip_ws();
        let first = self
            .bytes
            .get(self.pos)
            .copied()
            .ok_or_else(|| "empty JSON".to_owned())?;
        let val = self.parse_value_iterative(first)?;
        self.skip_ws();
        if self.pos != self.bytes.len() {
            return Err("trailing characters after JSON value".to_owned());
        }
        match val {
            JsonValue::Obj(m) => Ok(m),
            _ => Err("record is not a JSON object".to_owned()),
        }
    }

    fn parse_value_iterative(&mut self, first: u8) -> Result<JsonValue, String> {
        let mut stack: Vec<ParseFrame> = Vec::new();
        let mut expecting_value = true;
        let mut current_first = first;
        let mut completed: Option<JsonValue> = None;

        loop {
            if expecting_value {
                let val_opt = match current_first {
                    b'{' => {
                        if stack.len() + 1 > MAX_JSON_DEPTH {
                            return Err("depth limit exceeded".to_owned());
                        }
                        self.pos += 1;
                        self.skip_ws();
                        if self.bytes.get(self.pos) == Some(&b'}') {
                            self.pos += 1;
                            Some(JsonValue::Obj(AHashMap::new()))
                        } else {
                            let key = self.parse_string()?;
                            self.skip_ws();
                            if self.bytes.get(self.pos) != Some(&b':') {
                                return Err("expected ':'".to_owned());
                            }
                            self.pos += 1;
                            self.skip_ws();
                            stack.push(ParseFrame::Obj {
                                map: AHashMap::new(),
                                pending_key: Some(key),
                            });
                            current_first = *self
                                .bytes
                                .get(self.pos)
                                .ok_or_else(|| "unexpected EOF".to_owned())?;
                            None
                        }
                    }
                    b'[' => {
                        if stack.len() + 1 > MAX_JSON_DEPTH {
                            return Err("depth limit exceeded".to_owned());
                        }
                        self.pos += 1;
                        self.skip_ws();
                        if self.bytes.get(self.pos) == Some(&b']') {
                            self.pos += 1;
                            Some(JsonValue::Arr(Vec::new()))
                        } else {
                            stack.push(ParseFrame::Arr(Vec::new()));
                            current_first = *self
                                .bytes
                                .get(self.pos)
                                .ok_or_else(|| "unexpected EOF".to_owned())?;
                            None
                        }
                    }
                    b'"' => Some(JsonValue::Str(self.parse_string()?)),
                    b't' => {
                        self.parse_literal(b"true")?;
                        Some(JsonValue::Bool(true))
                    }
                    b'f' => {
                        self.parse_literal(b"false")?;
                        Some(JsonValue::Bool(false))
                    }
                    b'n' => {
                        self.parse_literal(b"null")?;
                        Some(JsonValue::Null)
                    }
                    b'-' | b'0'..=b'9' => Some(self.parse_number()?),
                    _ => return Err("invalid JSON value".to_owned()),
                };
                if let Some(v) = val_opt {
                    completed = Some(v);
                    expecting_value = false;
                }
            } else {
                let val = completed.take().unwrap();
                match stack.last_mut() {
                    None => return Ok(val),
                    Some(ParseFrame::Obj { map, pending_key }) => {
                        let key = pending_key.take().unwrap();
                        map.insert(key, val);
                        self.skip_ws();
                        match self.bytes.get(self.pos).copied() {
                            Some(b',') => {
                                self.pos += 1;
                                self.skip_ws();
                                let next_key = self.parse_string()?;
                                self.skip_ws();
                                if self.bytes.get(self.pos) != Some(&b':') {
                                    return Err("expected ':'".to_owned());
                                }
                                self.pos += 1;
                                self.skip_ws();
                                *pending_key = Some(next_key);
                                current_first = *self
                                    .bytes
                                    .get(self.pos)
                                    .ok_or_else(|| "unexpected EOF".to_owned())?;
                                expecting_value = true;
                            }
                            Some(b'}') => {
                                self.pos += 1;
                                if let Some(ParseFrame::Obj { map, .. }) = stack.pop() {
                                    completed = Some(JsonValue::Obj(map));
                                }
                            }
                            _ => return Err("expected ',' or '}'".to_owned()),
                        }
                    }
                    Some(ParseFrame::Arr(arr)) => {
                        arr.push(val);
                        self.skip_ws();
                        match self.bytes.get(self.pos).copied() {
                            Some(b',') => {
                                self.pos += 1;
                                self.skip_ws();
                                current_first = *self
                                    .bytes
                                    .get(self.pos)
                                    .ok_or_else(|| "unexpected EOF".to_owned())?;
                                expecting_value = true;
                            }
                            Some(b']') => {
                                self.pos += 1;
                                if let Some(ParseFrame::Arr(arr)) = stack.pop() {
                                    completed = Some(JsonValue::Arr(arr));
                                }
                            }
                            _ => return Err("expected ',' or ']'".to_owned()),
                        }
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Exact float & JSON string formatting matching pydantic_core.to_json and Python str()
// ---------------------------------------------------------------------------

/// Decomposes a finite non-zero float using serde_json's shortest round-trip output
/// into (is_negative, mantissa_digits_no_trailing_zeros, sci_exponent).
fn decompose_float(f: f64) -> (bool, Vec<u8>, i32) {
    let neg = f.is_sign_negative();
    let s = serde_json::to_string(&f.abs()).unwrap();
    let bytes = s.as_bytes();
    let (mant_part, exp_part) = match bytes.iter().position(|&b| b == b'e' || b == b'E') {
        Some(pos) => (&bytes[..pos], Some(&bytes[pos + 1..])),
        None => (bytes, None),
    };
    let explicit_exp: i32 = match exp_part {
        Some(ep) => std::str::from_utf8(ep).unwrap().parse().unwrap(),
        None => 0,
    };
    let mut digits = Vec::with_capacity(mant_part.len());
    let mut dot_pos: Option<usize> = None;
    for &b in mant_part {
        if b == b'.' {
            dot_pos = Some(digits.len());
        } else {
            digits.push(b);
        }
    }
    let frac_len = dot_pos.map_or(0, |dp| digits.len() - dp) as i32;
    let first_nz = digits.iter().position(|&b| b != b'0').unwrap_or(0);
    let last_nz = digits.iter().rposition(|&b| b != b'0').unwrap_or(first_nz);
    let trailing_zeros = (digits.len() - 1 - last_nz) as i32;
    let sig = digits[first_nz..=last_nz].to_vec();
    // Value is int(digits) * 10^(explicit_exp - frac_len) = int(sig) * 10^(explicit_exp - frac_len + trailing_zeros).
    let sci_exp = explicit_exp - frac_len + trailing_zeros + (sig.len() as i32 - 1);
    (neg, sig, sci_exp)
}

fn format_float_with_rules(out: &mut String, f: f64, min_fixed_exp: i32, pad_exp_two: bool) {
    if f == 0.0 {
        out.push_str(if f.is_sign_negative() { "-0.0" } else { "0.0" });
        return;
    }
    let (neg, sig, sci_exp) = decompose_float(f);
    if neg {
        out.push('-');
    }
    if sci_exp >= min_fixed_exp && sci_exp < 16 {
        if sci_exp >= 0 {
            let int_digits = (sci_exp + 1) as usize;
            if int_digits >= sig.len() {
                for &d in &sig {
                    out.push(d as char);
                }
                for _ in 0..(int_digits - sig.len()) {
                    out.push('0');
                }
                out.push_str(".0");
            } else {
                for &d in &sig[..int_digits] {
                    out.push(d as char);
                }
                out.push('.');
                for &d in &sig[int_digits..] {
                    out.push(d as char);
                }
            }
        } else {
            out.push_str("0.");
            for _ in 0..((-sci_exp - 1) as usize) {
                out.push('0');
            }
            for &d in &sig {
                out.push(d as char);
            }
        }
    } else {
        out.push(sig[0] as char);
        if sig.len() > 1 {
            out.push('.');
            for &d in &sig[1..] {
                out.push(d as char);
            }
        }
        out.push('e');
        if sci_exp >= 0 {
            out.push('+');
        } else {
            out.push('-');
        }
        let abs_exp = sci_exp.unsigned_abs() as u64;
        if pad_exp_two && abs_exp < 10 {
            out.push('0');
        }
        let mut buf = [0u8; 20];
        let eb = format_u64_stack(abs_exp, &mut buf);
        for &b in eb {
            out.push(b as char);
        }
    }
}

#[inline]
pub(crate) fn format_py_float(f: f64) -> String {
    let mut s = String::with_capacity(24);
    format_float_with_rules(&mut s, f, -4, true);
    s
}

#[inline]
pub(crate) fn write_pydantic_float(out: &mut Vec<u8>, f: f64) {
    if !f.is_finite() {
        out.extend_from_slice(b"null");
        return;
    }
    let mut s = String::with_capacity(24);
    format_float_with_rules(&mut s, f, -5, false);
    out.extend_from_slice(s.as_bytes());
}

pub(crate) fn write_json_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    let bytes = s.as_bytes();
    let mut seg_start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        let esc: Option<&[u8]> = match b {
            b'"' => Some(b"\\\""),
            b'\\' => Some(b"\\\\"),
            0x08 => Some(b"\\b"),
            0x09 => Some(b"\\t"),
            0x0a => Some(b"\\n"),
            0x0c => Some(b"\\f"),
            0x0d => Some(b"\\r"),
            0x00..=0x1f => None,
            _ => continue,
        };
        if seg_start < i {
            out.extend_from_slice(&bytes[seg_start..i]);
        }
        if let Some(rep) = esc {
            out.extend_from_slice(rep);
        } else {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.extend_from_slice(&[
                b'\\',
                b'u',
                b'0',
                b'0',
                HEX[(b >> 4) as usize],
                HEX[(b & 0x0f) as usize],
            ]);
        }
        seg_start = i + 1;
    }
    if seg_start < bytes.len() {
        out.extend_from_slice(&bytes[seg_start..]);
    }
    out.push(b'"');
}

pub(crate) fn write_canonical_json_value(out: &mut Vec<u8>, val: &JsonValue) {
    match val {
        JsonValue::Null => out.extend_from_slice(b"null"),
        JsonValue::Bool(true) => out.extend_from_slice(b"true"),
        JsonValue::Bool(false) => out.extend_from_slice(b"false"),
        JsonValue::Int(i) => {
            let mut buf = [0u8; 20];
            out.extend_from_slice(format_i64_stack(*i, &mut buf));
        }
        JsonValue::Uint(u) => {
            let mut buf = [0u8; 20];
            out.extend_from_slice(format_u64_stack(*u, &mut buf));
        }
        JsonValue::Float(f) => write_pydantic_float(out, *f),
        JsonValue::Str(s) => write_json_str(out, s),
        JsonValue::Arr(arr) => {
            out.push(b'[');
            for (i, item) in arr.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_canonical_json_value(out, item);
            }
            out.push(b']');
        }
        JsonValue::Obj(map) => {
            let mut keys: Vec<&str> = map.keys().map(String::as_str).collect();
            keys.sort_unstable();
            out.push(b'{');
            for (i, k) in keys.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_json_str(out, k);
                out.push(b':');
                write_canonical_json_value(out, &map[*k]);
            }
            out.push(b'}');
        }
    }
}

pub(crate) fn json_scalar_to_py_str(val: &JsonValue) -> Result<String, PrepareError> {
    match val {
        JsonValue::Str(s) => Ok(s.clone()),
        JsonValue::Bool(true) => Ok("True".to_owned()),
        JsonValue::Bool(false) => Ok("False".to_owned()),
        JsonValue::Int(i) => {
            let mut buf = [0u8; 20];
            Ok(std::str::from_utf8(format_i64_stack(*i, &mut buf))
                .unwrap()
                .to_owned())
        }
        JsonValue::Uint(u) => {
            let mut buf = [0u8; 20];
            Ok(std::str::from_utf8(format_u64_stack(*u, &mut buf))
                .unwrap()
                .to_owned())
        }
        JsonValue::Float(f) => {
            if !f.is_finite() {
                return Err(PrepareError::Fallback);
            }
            Ok(format_py_float(*f))
        }
        JsonValue::Null => Ok("None".to_owned()),
        JsonValue::Arr(_) | JsonValue::Obj(_) => Err(PrepareError::Fallback),
    }
}

fn try_py_int(val: &JsonValue) -> Result<Option<JsonValue>, PrepareError> {
    match val {
        JsonValue::Bool(b) => Ok(Some(JsonValue::Int(if *b { 1 } else { 0 }))),
        JsonValue::Float(f) => {
            if !f.is_finite() {
                return Err(PrepareError::Fallback);
            }
            let t = f.trunc();
            if t >= i64::MIN as f64 && t < 9_223_372_036_854_775_808.0 {
                Ok(Some(JsonValue::Int(t as i64)))
            } else if (0.0..18_446_744_073_709_551_616.0).contains(&t) {
                Ok(Some(JsonValue::Uint(t as u64)))
            } else {
                Err(PrepareError::Fallback)
            }
        }
        JsonValue::Str(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            let cleaned: Cow<'_, str> = if trimmed.contains('_') {
                if trimmed.starts_with('_')
                    || trimmed.ends_with('_')
                    || trimmed.contains("__")
                    || trimmed.contains("+_")
                    || trimmed.contains("-_")
                {
                    return Ok(None);
                }
                Cow::Owned(trimmed.replace('_', ""))
            } else {
                Cow::Borrowed(trimmed)
            };
            let (neg, digits) = if let Some(r) = cleaned.strip_prefix('-') {
                (true, r)
            } else if let Some(r) = cleaned.strip_prefix('+') {
                (false, r)
            } else {
                (false, cleaned.as_ref())
            };
            if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return Ok(None);
            }
            let normalized = if neg {
                format!("-{digits}")
            } else {
                digits.to_owned()
            };
            if let Ok(i) = normalized.parse::<i64>() {
                Ok(Some(JsonValue::Int(i)))
            } else if !neg {
                if let Ok(u) = normalized.parse::<u64>() {
                    Ok(Some(JsonValue::Uint(u)))
                } else {
                    Err(PrepareError::Fallback)
                }
            } else {
                Err(PrepareError::Fallback)
            }
        }
        _ => Ok(None),
    }
}

pub(crate) fn try_py_float(val: &JsonValue) -> Result<Option<JsonValue>, PrepareError> {
    match val {
        JsonValue::Int(i) => Ok(Some(JsonValue::Float(*i as f64))),
        JsonValue::Uint(u) => Ok(Some(JsonValue::Float(*u as f64))),
        JsonValue::Bool(b) => Ok(Some(JsonValue::Float(if *b { 1.0 } else { 0.0 }))),
        JsonValue::Str(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            let low = trimmed.to_ascii_lowercase();
            if matches!(
                low.as_str(),
                "nan"
                    | "+nan"
                    | "-nan"
                    | "inf"
                    | "+inf"
                    | "-inf"
                    | "infinity"
                    | "+infinity"
                    | "-infinity"
            ) {
                return Err(PrepareError::Fallback);
            }
            let cleaned: Cow<'_, str> = if trimmed.contains('_') {
                if trimmed.starts_with('_')
                    || trimmed.ends_with('_')
                    || trimmed.contains("__")
                    || trimmed.contains("+_")
                    || trimmed.contains("-_")
                    || trimmed.contains("._")
                    || trimmed.contains("_.")
                    || trimmed.contains("e_")
                    || trimmed.contains("_e")
                    || trimmed.contains("E_")
                    || trimmed.contains("_E")
                {
                    return Ok(None);
                }
                Cow::Owned(trimmed.replace('_', ""))
            } else {
                Cow::Borrowed(trimmed)
            };
            match cleaned.parse::<f64>() {
                Ok(f) if f.is_finite() => Ok(Some(JsonValue::Float(f))),
                Ok(_) => Err(PrepareError::Fallback),
                Err(_) => Ok(None),
            }
        }
        _ => Ok(None),
    }
}

// ---------------------------------------------------------------------------
// Request field normalizers matching backend/high_scale/_common.py:570-643
// ---------------------------------------------------------------------------

pub(crate) fn normalize_content_type(raw: &str) -> String {
    compute_common::str::normalize_content_type(raw).to_owned()
}

pub(crate) fn normalize_cc_flags(raw: &str) -> String {
    let s = raw.trim();
    if s.is_empty() {
        return String::new();
    }
    let mut bits: u8 = 0;
    for tok in s
        .to_lowercase()
        .split(|c: char| c == ',' || c.is_whitespace())
    {
        match tok {
            "no-store" => bits |= 1 << 0,
            "private" => bits |= 1 << 1,
            "public" => bits |= 1 << 2,
            "no-cache" => bits |= 1 << 3,
            "must-revalidate" => bits |= 1 << 4,
            "immutable" => bits |= 1 << 5,
            "stale-while-revalidate" | "swr" => bits |= 1 << 6,
            _ if tok.starts_with("no-cache=") => bits |= 1 << 3,
            _ if tok.starts_with("stale-while-revalidate=") => bits |= 1 << 6,
            _ => {}
        }
    }
    const ORDER: [&str; 7] = [
        "no-store",
        "private",
        "public",
        "no-cache",
        "must-revalidate",
        "immutable",
        "swr",
    ];
    let mut out = String::new();
    for (i, label) in ORDER.iter().enumerate() {
        if (bits & (1 << i)) != 0 {
            if !out.is_empty() {
                out.push(',');
            }
            out.push_str(label);
        }
    }
    out
}

pub(crate) fn normalize_resp_vary(raw: &str) -> String {
    let s = raw.trim();
    if s.is_empty() {
        return String::new();
    }
    let mut collapsed = String::with_capacity(s.len());
    let chars: Vec<char> = s.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == ',' {
            while collapsed.ends_with(|c: char| c.is_whitespace()) {
                collapsed.pop();
            }
            collapsed.push(',');
            i += 1;
            while i < chars.len() && chars[i].is_whitespace() {
                i += 1;
            }
        } else {
            collapsed.push(chars[i]);
            i += 1;
        }
    }
    collapsed.to_lowercase().chars().take(64).collect()
}

// ---------------------------------------------------------------------------
// event_id SHA-256 matching backend/high_scale/archive/manifests.py:928-962
// ---------------------------------------------------------------------------

pub(crate) fn build_request_event_id(
    service_id: &str,
    source_object_key: &str,
    source_object_version: &str,
    line_ordinal: u64,
    transform_version: &str,
) -> String {
    let mut h = Sha256::new();
    let mut nbuf = [0u8; 20];
    let ord_bytes = format_u64_stack(line_ordinal, &mut nbuf);
    let ord_str = std::str::from_utf8(ord_bytes).unwrap();
    let parts = [
        service_id,
        "request",
        source_object_key,
        source_object_version,
        ord_str,
        transform_version,
    ];
    for (idx, part) in parts.iter().enumerate() {
        if idx > 0 {
            h.update(b"|");
        }
        // CRITICAL: Python len(str) counts Unicode scalar values, not UTF-8 bytes.
        let char_len = part.chars().count() as u64;
        let mut lbuf = [0u8; 20];
        h.update(format_u64_stack(char_len, &mut lbuf));
        h.update(b":");
        h.update(part.as_bytes());
    }
    let digest = h.finalize();
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut hex = [0u8; 32];
    for (i, &b) in digest[..16].iter().enumerate() {
        hex[i * 2] = HEX[(b >> 4) as usize];
        hex[i * 2 + 1] = HEX[(b & 0x0f) as usize];
    }
    let hs = std::str::from_utf8(&hex).unwrap();
    format!(
        "{}-{}-{}-{}-{}",
        &hs[0..8],
        &hs[8..12],
        &hs[12..16],
        &hs[16..20],
        &hs[20..32]
    )
}

// ---------------------------------------------------------------------------
// ISO-8601 UTC timestamp parser + recover_request_timestamp
// ---------------------------------------------------------------------------

fn parse_digits(b: &[u8], start: usize, len: usize) -> Option<i64> {
    if start + len > b.len() {
        return None;
    }
    let mut v: i64 = 0;
    for &ch in &b[start..start + len] {
        if !ch.is_ascii_digit() {
            return None;
        }
        v = v * 10 + (ch - b'0') as i64;
    }
    Some(v)
}

fn is_leap_year(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0)
}

fn days_in_month(y: i64, m: i64) -> i64 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(y) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Howard Hinnant civil-from-date / days-from-civil (exact for all proleptic Gregorian dates).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = y - if m <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

pub(crate) fn parse_iso_utc_ms(s: &str) -> Option<i64> {
    let b = s.trim().as_bytes();
    if b.len() < 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let year = parse_digits(b, 0, 4)?;
    let month = parse_digits(b, 5, 2)?;
    let day = parse_digits(b, 8, 2)?;
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return None;
    }
    let mut pos = 10;
    let (mut hour, mut minute, mut second, mut micros) = (0i64, 0i64, 0i64, 0i64);
    let mut tz_offset_ms = 0i64;
    if pos < b.len() {
        if !matches!(b[pos], b'T' | b't' | b' ') {
            return None;
        }
        pos += 1;
        hour = parse_digits(b, pos, 2)?;
        pos += 2;
        if pos >= b.len() || b[pos] != b':' {
            return None;
        }
        pos += 1;
        minute = parse_digits(b, pos, 2)?;
        pos += 2;
        if !(0..=23).contains(&hour) || !(0..=59).contains(&minute) {
            return None;
        }
        if pos < b.len() && b[pos] == b':' {
            pos += 1;
            second = parse_digits(b, pos, 2)?;
            pos += 2;
            if !(0..=59).contains(&second) {
                return None;
            }
            if pos < b.len() && b[pos] == b'.' {
                pos += 1;
                let frac_start = pos;
                while pos < b.len() && b[pos].is_ascii_digit() {
                    pos += 1;
                }
                let frac_len = pos - frac_start;
                if frac_len == 0 || frac_len > 9 {
                    return None;
                }
                // Match Python datetime.fromisoformat: supports 1..6 (and 9-digit ns rejected? Python 3.11+ accepts 3/6/arbitrary? Keep <=6 or handle 1..6 strictly).
                if frac_len > 6 {
                    return None;
                }
                let mut fval: i64 = 0;
                for &ch in &b[frac_start..pos] {
                    fval = fval * 10 + (ch - b'0') as i64;
                }
                for _ in frac_len..6 {
                    fval *= 10;
                }
                micros = fval;
            }
        }
        if pos < b.len() {
            match b[pos] {
                b'Z' | b'z' => {
                    pos += 1;
                }
                b'+' | b'-' => {
                    let sign = if b[pos] == b'-' { -1i64 } else { 1i64 };
                    pos += 1;
                    let tzh = parse_digits(b, pos, 2)?;
                    pos += 2;
                    let (tzm, tzs) = if pos < b.len() && b[pos] == b':' {
                        pos += 1;
                        let m = parse_digits(b, pos, 2)?;
                        pos += 2;
                        let sec = if pos < b.len() && b[pos] == b':' {
                            pos += 1;
                            let sc = parse_digits(b, pos, 2)?;
                            pos += 2;
                            sc
                        } else {
                            0
                        };
                        (m, sec)
                    } else if pos + 2 <= b.len() && b[pos].is_ascii_digit() {
                        let m = parse_digits(b, pos, 2)?;
                        pos += 2;
                        let sec = if pos + 2 <= b.len() && b[pos].is_ascii_digit() {
                            let sc = parse_digits(b, pos, 2)?;
                            pos += 2;
                            sc
                        } else {
                            0
                        };
                        (m, sec)
                    } else {
                        (0, 0)
                    };
                    if tzh > 23 || tzm > 59 || tzs > 59 {
                        return None;
                    }
                    tz_offset_ms = sign * ((tzh * 3600 + tzm * 60 + tzs) * 1000);
                }
                _ => return None,
            }
        }
        if pos != b.len() {
            return None;
        }
    }
    let days = days_from_civil(year, month, day);
    let secs = days.checked_mul(86_400)? + hour * 3600 + minute * 60 + second;
    let ms = secs.checked_mul(1000)?.checked_add(micros / 1000)?;
    ms.checked_sub(tz_offset_ms)
}

#[inline]
pub(crate) fn recover_request_timestamp_ms(event_ms: i64, ts_ms: Option<i64>) -> i64 {
    if event_ms.rem_euclid(1000) != 0 {
        return event_ms;
    }
    let Some(t) = ts_ms else {
        return event_ms;
    };
    if t >= event_ms && t < event_ms.saturating_add(1000) {
        t
    } else {
        event_ms
    }
}

// ---------------------------------------------------------------------------
// Base64 encoder (RFC 4648 standard alphabet with '=' padding)
// ---------------------------------------------------------------------------

fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    let mut i = 0;
    while i + 3 <= input.len() {
        let n = ((input[i] as u32) << 16) | ((input[i + 1] as u32) << 8) | (input[i + 2] as u32);
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
        out.push(TABLE[(n & 0x3f) as usize] as char);
        i += 3;
    }
    let rem = input.len() - i;
    if rem == 1 {
        let n = (input[i] as u32) << 16;
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push('=');
        out.push('=');
    } else if rem == 2 {
        let n = ((input[i] as u32) << 16) | ((input[i + 1] as u32) << 8);
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
        out.push('=');
    }
    out
}

// ---------------------------------------------------------------------------
// Normalization & capture mask computation for one request event
// ---------------------------------------------------------------------------

fn normalize_request_event(
    handle: &HsFastHandle,
    event: &mut AHashMap<String, JsonValue>,
) -> Result<(), String> {
    if !event.contains_key("custom_fields") {
        event.insert("custom_fields".to_owned(), JsonValue::Obj(AHashMap::new()));
    }
    if !event.contains_key("cmcd") {
        event.insert("cmcd".to_owned(), JsonValue::Obj(AHashMap::new()));
    }
    // Check types early before moving out maps so invalid wire shapes dead-letter like Python.
    let mut custom_fields = match event.remove("custom_fields") {
        Some(JsonValue::Obj(m)) => m,
        Some(other) => {
            event.insert("custom_fields".to_owned(), other);
            return Err("'custom_fields' does not support item assignment".to_owned());
        }
        None => AHashMap::new(),
    };
    let mut cmcd_obj: Option<AHashMap<String, JsonValue>> = match event.remove("cmcd") {
        Some(JsonValue::Obj(m)) => Some(m),
        Some(other) => {
            let had_nonempty_cmcd_key = event.iter().any(|(k, v)| {
                is_cmcd_key(k) && !v.is_null() && !matches!(v, JsonValue::Str(s) if s.is_empty())
            });
            event.insert("cmcd".to_owned(), other);
            if had_nonempty_cmcd_key {
                event.insert("custom_fields".to_owned(), JsonValue::Obj(custom_fields));
                return Err("'cmcd' does not support item assignment".to_owned());
            }
            None
        }
        None => Some(AHashMap::new()),
    };

    let keys: Vec<String> = event.keys().cloned().collect();
    for k in keys {
        let action = if is_cmcd_key(&k) {
            5u8
        } else if let Some(&a) = handle.request_key_actions.get(&k) {
            a
        } else {
            6u8
        };
        if action == 0 {
            continue;
        }
        let val = event.get(&k).unwrap();
        match action {
            4 => {
                if !val.is_null() && !matches!(val, JsonValue::Str(_)) {
                    let s = json_scalar_to_py_str(val).map_err(|_| "fallback:non_scalar_str")?;
                    event.insert(k, JsonValue::Str(s));
                }
            }
            1 => {
                if !matches!(
                    val,
                    JsonValue::Int(_) | JsonValue::Uint(_) | JsonValue::Null
                ) && !matches!(val, JsonValue::Str(s) if s.is_empty())
                {
                    if let Some(coerced) = try_py_int(val).map_err(|_| "fallback:int_coercion")? {
                        event.insert(k, coerced);
                    }
                }
            }
            2 => {
                if !matches!(val, JsonValue::Float(_) | JsonValue::Null)
                    && !matches!(val, JsonValue::Str(s) if s.is_empty())
                {
                    if let Some(coerced) =
                        try_py_float(val).map_err(|_| "fallback:float_coercion")?
                    {
                        event.insert(k, coerced);
                    }
                }
            }
            3 => {
                if !matches!(val, JsonValue::Bool(_)) {
                    if let JsonValue::Str(s) = val {
                        let low = s.to_ascii_lowercase();
                        let b = matches!(low.as_str(), "true" | "1" | "t" | "yes");
                        event.insert(k, JsonValue::Bool(b));
                    } else if !val.is_null() {
                        event.insert(k, JsonValue::Bool(val.is_py_truthy()));
                    }
                }
            }
            5 => {
                if val.is_null() || matches!(val, JsonValue::Str(s) if s.is_empty()) {
                    continue;
                }
                let cmcd = cmcd_obj
                    .as_mut()
                    .ok_or_else(|| "'cmcd' does not support item assignment".to_owned())?;
                let s_val = json_scalar_to_py_str(val).map_err(|_| "fallback:non_scalar_cmcd")?;
                let short_k = &k[5..];
                let starts_lower = k.starts_with("cmcd_");
                if !starts_lower {
                    cmcd.insert(k.clone(), JsonValue::Str(s_val.clone()));
                }
                if !short_k.is_empty() {
                    cmcd.insert(short_k.to_owned(), JsonValue::Str(s_val.clone()));
                    let lower_k = short_k.to_lowercase();
                    if lower_k != short_k {
                        cmcd.insert(lower_k, JsonValue::Str(s_val));
                    }
                } else if starts_lower {
                    cmcd.insert(k.clone(), JsonValue::Str(s_val));
                }
            }
            _ => {
                if val.is_null()
                    && handle
                        .key_meta
                        .get(&k)
                        .is_some_and(|km| km.flags & FLAG_WAF != 0)
                {
                    custom_fields.remove(&k);
                } else {
                    let s = if val.is_null() {
                        String::new()
                    } else {
                        json_scalar_to_py_str(val).map_err(|_| "fallback:non_scalar_cf")?
                    };
                    custom_fields.insert(k, JsonValue::Str(s));
                }
            }
        }
    }

    for (field_name, decode_map) in &handle.vcl_enum_decode {
        if let Some(JsonValue::Str(s)) = event.get(field_name) {
            if let Some(decoded) = decode_map.get(s) {
                event.insert(field_name.clone(), JsonValue::Str(decoded.clone()));
            }
        }
        if let Some(JsonValue::Str(s)) = custom_fields.get(field_name) {
            if let Some(decoded) = decode_map.get(s) {
                custom_fields.insert(field_name.clone(), JsonValue::Str(decoded.clone()));
            }
        }
    }

    for (field_name, norm_fn) in [
        ("content_type", normalize_content_type as fn(&str) -> String),
        ("cc_flags", normalize_cc_flags as fn(&str) -> String),
        ("resp_vary", normalize_resp_vary as fn(&str) -> String),
    ] {
        if let Some(JsonValue::Str(s)) = event.get(field_name) {
            let normed = norm_fn(s);
            event.insert(field_name.to_owned(), JsonValue::Str(normed));
        }
        if let Some(JsonValue::Str(s)) = custom_fields.get(field_name) {
            let normed = norm_fn(s);
            custom_fields.insert(field_name.to_owned(), JsonValue::Str(normed));
        }
    }

    event.insert("custom_fields".to_owned(), JsonValue::Obj(custom_fields));
    if let Some(cmcd) = cmcd_obj {
        event.insert("cmcd".to_owned(), JsonValue::Obj(cmcd));
    }
    Ok(())
}

fn compute_capture_masks(
    handle: &HsFastHandle,
    event: &AHashMap<String, JsonValue>,
    raw_json: &str,
) -> (u32, u32) {
    let nested = match event.get("custom_fields") {
        Some(JsonValue::Obj(m)) => Some(m),
        _ => None,
    };
    let mut mask: u32 = 0;
    let mut insight_mask: u32 = 0;
    let mut nested_ptype_str = false;
    let mut top_has_ptype = false;
    let mut top_ptype_str = false;
    let mut waf_nested_nonnull: u32 = 0;
    let mut waf_top_seen: u32 = 0;
    let mut waf_top_nonnull: u32 = 0;

    if let Some(no) = nested {
        for (k, v) in no {
            let km = handle.key_meta.get(k.as_str()).copied().unwrap_or_default();
            mask |= km.presence_bit;
            insight_mask |= km.insight_bit;
            if km.flags & FLAG_IS_PTYPE != 0 && matches!(v, JsonValue::Str(_)) {
                nested_ptype_str = true;
            }
            if km.flags & FLAG_WAF != 0 && !v.is_null() {
                waf_nested_nonnull |= 1u32 << km.waf_idx;
            }
            if km.flags & FLAG_IS_CONTENT_ENCODING != 0 {
                mask |= handle.encoding_bit;
            }
        }
    }
    for (k, v) in event {
        let km = handle.key_meta.get(k.as_str()).copied().unwrap_or_default();
        mask |= km.presence_bit;
        insight_mask |= km.insight_bit;
        if km.flags & FLAG_IS_PTYPE != 0 {
            top_has_ptype = true;
            top_ptype_str = matches!(v, JsonValue::Str(_));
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
    let retrans_val = event
        .get("retrans")
        .or_else(|| nested.and_then(|no| no.get("retrans")));
    if let Some(expected) = retrans_val.and_then(JsonValue::as_retrans_counter) {
        if parse_raw_retrans_with_depth(raw_json, MAX_JSON_DEPTH) == Some(expected) {
            mask |= handle.retrans_bit;
        }
    }
    (mask, insight_mask)
}

#[allow(clippy::too_many_arguments)]
fn prepare_single_source(
    handle: &HsFastHandle,
    raw_payload: &[u8],
    max_decompressed_bytes: usize,
    service_id: &str,
    source_object_key: &str,
    source_object_version: &str,
    transform_version: &str,
) -> Result<PreparedSource, PrepareError> {
    if service_id.is_empty()
        || source_object_key.is_empty()
        || source_object_version.is_empty()
        || transform_version.is_empty()
    {
        return Err(PrepareError::PayloadError(
            "event identity string fields must be non-empty strings".to_owned(),
        ));
    }
    let decoded =
        decode_payload(raw_payload, max_decompressed_bytes).map_err(PrepareError::PayloadError)?;
    let decoded_bytes = decoded.len();
    let mut rows: Vec<PreparedRow> = Vec::new();
    let mut dead_letters: Vec<(u64, Vec<u8>, String)> = Vec::new();
    let mut waf_seen: AHashSet<String> = AHashSet::new();
    let mut waf_req_ids: Vec<String> = Vec::new();
    let mut decoded_rows: usize = 0;
    let mut log_lines: usize = 0;

    for (line_idx, raw_line) in (ByteLines {
        bytes: decoded.as_ref(),
        pos: 0,
    })
    .enumerate()
    {
        decoded_rows += 1;
        if raw_line.iter().all(|&b| is_py_bytes_ws(b)) {
            continue;
        }
        log_lines += 1;
        let line_ordinal = line_idx as u64;
        let mut parser = StrictJsonParser::new(raw_line);
        let mut event = match parser.parse_top_object() {
            Ok(obj) => obj,
            Err(reason) => {
                dead_letters.push((line_ordinal, raw_line.to_vec(), reason));
                continue;
            }
        };
        let raw_json = match std::str::from_utf8(raw_line) {
            Ok(s) => s.to_owned(),
            Err(_) => {
                dead_letters.push((
                    line_ordinal,
                    raw_line.to_vec(),
                    "invalid UTF-8 in line".to_owned(),
                ));
                continue;
            }
        };
        event.insert(
            "service_id".to_owned(),
            JsonValue::Str(service_id.to_owned()),
        );
        event.insert("domain".to_owned(), JsonValue::Str("request".to_owned()));
        event.insert(
            "source_object_key".to_owned(),
            JsonValue::Str(source_object_key.to_owned()),
        );
        event.insert(
            "source_object_version".to_owned(),
            JsonValue::Str(source_object_version.to_owned()),
        );
        event.insert("line_ordinal".to_owned(), JsonValue::Uint(line_ordinal));
        event.insert(
            "transform_version".to_owned(),
            JsonValue::Str(transform_version.to_owned()),
        );
        event.insert("raw_json".to_owned(), JsonValue::Str(raw_json));

        if let Err(err) = normalize_request_event(handle, &mut event) {
            if err.starts_with("fallback:") {
                return Err(PrepareError::Fallback);
            }
            dead_letters.push((line_ordinal, raw_line.to_vec(), err));
            continue;
        }

        let event_id = build_request_event_id(
            service_id,
            source_object_key,
            source_object_version,
            line_ordinal,
            transform_version,
        );
        event.insert("event_id".to_owned(), JsonValue::Str(event_id.clone()));

        let base_event_ms = match event.get("timestamp") {
            Some(JsonValue::Str(s)) if !s.trim().is_empty() => parse_iso_utc_ms(s),
            _ => None,
        };
        let event_ms = base_event_ms.map(|ms| {
            let ts_ms_opt = event.get("ts_ms").and_then(JsonValue::as_i64_exact);
            recover_request_timestamp_ms(ms, ts_ms_opt)
        });
        let (ingest_ms, ingest_invalid) = match event.get("ingest_timestamp") {
            None => (None, false),
            Some(JsonValue::Str(s)) if !s.trim().is_empty() => match parse_iso_utc_ms(s) {
                Some(ms) => (Some(ms), false),
                None => (None, true),
            },
            Some(_) => (None, true),
        };
        let (mask, insight_mask) = {
            let raw_ref = event
                .get("raw_json")
                .and_then(JsonValue::as_str)
                .unwrap_or("");
            compute_capture_masks(handle, &event, raw_ref)
        };
        let waf_req_id = event
            .get("waf_req_id")
            .and_then(JsonValue::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        if let Some(ref wid) = waf_req_id {
            if waf_seen.insert(wid.clone()) {
                waf_req_ids.push(wid.clone());
            }
        }
        rows.push(PreparedRow {
            event,
            event_id,
            base_event_ms,
            event_ms,
            ingest_ms,
            ingest_invalid,
            line_ordinal,
            mask,
            insight_mask,
            waf_req_id,
        });
    }

    Ok(PreparedSource {
        source_object_key: source_object_key.to_owned(),
        source_object_version: source_object_version.to_owned(),
        rows,
        waf_req_ids,
        dead_letters,
        decoded_rows,
        decoded_bytes,
        log_lines,
        error: None,
    })
}

pub(crate) fn prepare_request_batch(
    handle: &HsFastHandle,
    raw_concat: &[u8],
    sources_meta: &[(String, String, usize, usize)],
    max_batch_decoded_bytes: usize,
    service_id: &str,
    transform_version: &str,
) -> Result<HsFastPreparedBatch, PrepareError> {
    if service_id.is_empty() || transform_version.is_empty() {
        return Err(PrepareError::PayloadError(
            "event identity string fields must be non-empty strings".to_owned(),
        ));
    }
    let limit = if max_batch_decoded_bytes == 0 {
        DEFAULT_MAX_DECOMPRESSED_BYTES
    } else {
        max_batch_decoded_bytes
    };
    let n = sources_meta.len();
    let mut sources: Vec<PreparedSource> = Vec::with_capacity(n);
    let mut waf_seen: AHashSet<String> = AHashSet::new();
    let mut waf_req_ids: Vec<String> = Vec::new();
    let mut cumulative_decoded_bytes: usize = 0;
    let mut deferred_from_index: Option<usize> = None;

    for (k, (obj_key, obj_ver, offset, len)) in sources_meta.iter().enumerate() {
        let remaining = limit.saturating_sub(cumulative_decoded_bytes);
        if remaining == 0 {
            if k == 0 {
                return Err(PrepareError::PayloadError(
                    "Decompressed payload exceeds maximum allowed size".to_owned(),
                ));
            }
            deferred_from_index = Some(k);
            break;
        }
        let source_limit = remaining.min(DEFAULT_MAX_DECOMPRESSED_BYTES);
        let raw_slice = &raw_concat[*offset..(*offset + *len)];
        match prepare_single_source(
            handle,
            raw_slice,
            source_limit,
            service_id,
            obj_key,
            obj_ver,
            transform_version,
        ) {
            Ok(src) => {
                cumulative_decoded_bytes =
                    cumulative_decoded_bytes.saturating_add(src.decoded_bytes);
                for wid in &src.waf_req_ids {
                    if waf_seen.insert(wid.clone()) {
                        waf_req_ids.push(wid.clone());
                    }
                }
                sources.push(src);
            }
            Err(PrepareError::Fallback) => return Err(PrepareError::Fallback),
            Err(PrepareError::PayloadError(msg)) => {
                if n == 1 {
                    return Err(PrepareError::PayloadError(msg));
                }
                if k > 0
                    && remaining < DEFAULT_MAX_DECOMPRESSED_BYTES
                    && msg == "Decompressed payload exceeds maximum allowed size"
                    && sources.iter().any(|s| s.error.is_none())
                {
                    deferred_from_index = Some(k);
                    break;
                }
                sources.push(PreparedSource {
                    source_object_key: obj_key.clone(),
                    source_object_version: obj_ver.clone(),
                    rows: Vec::new(),
                    waf_req_ids: Vec::new(),
                    dead_letters: Vec::new(),
                    decoded_rows: 0,
                    decoded_bytes: 0,
                    log_lines: 0,
                    error: Some(msg),
                });
            }
        }
    }

    Ok(HsFastPreparedBatch {
        service_id: service_id.to_owned(),
        transform_version: transform_version.to_owned(),
        sources,
        waf_req_ids,
        deferred_from_index,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare_request_object(
    handle: &HsFastHandle,
    raw_payload: &[u8],
    max_decompressed_bytes: usize,
    service_id: &str,
    source_object_key: &str,
    source_object_version: &str,
    transform_version: &str,
) -> Result<HsFastPrepared, PrepareError> {
    let meta = [(
        source_object_key.to_owned(),
        source_object_version.to_owned(),
        0usize,
        raw_payload.len(),
    )];
    prepare_request_batch(
        handle,
        raw_payload,
        &meta,
        max_decompressed_bytes,
        service_id,
        transform_version,
    )
    .map(HsFastPrepared)
}

// ---------------------------------------------------------------------------
// Finalization: NGWAF overlay, digest, pre-split RowBinary+zstd, slim JSON
// ---------------------------------------------------------------------------

pub(crate) struct NgwafEntry {
    pub(crate) name: JsonValue,
    pub(crate) cat: JsonValue,
    pub(crate) wk: JsonValue,
}

fn serde_to_json_value(v: &serde_json::Value) -> Result<JsonValue, &'static str> {
    match v {
        serde_json::Value::Null => Ok(JsonValue::Null),
        serde_json::Value::Bool(b) => Ok(JsonValue::Bool(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(JsonValue::Int(i))
            } else if let Some(u) = n.as_u64() {
                Ok(JsonValue::Uint(u))
            } else if let Some(f) = n.as_f64() {
                if !f.is_finite() {
                    return Err("non_finite_ngwaf");
                }
                Ok(JsonValue::Float(f))
            } else {
                Err("bad_ngwaf_num")
            }
        }
        serde_json::Value::String(s) => Ok(JsonValue::Str(s.clone())),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => Err("non_scalar_ngwaf"),
    }
}

fn parse_ngwaf_map(bytes: &[u8]) -> Result<AHashMap<String, NgwafEntry>, &'static str> {
    if bytes.is_empty() {
        return Ok(AHashMap::new());
    }
    let raw: std::collections::HashMap<String, Vec<serde_json::Value>> =
        serde_json::from_slice(bytes).map_err(|_| "bad_ngwaf_map")?;
    let mut out = AHashMap::with_capacity(raw.len());
    for (k, tup) in raw {
        if tup.len() != 3 {
            return Err("bad_ngwaf_tuple");
        }
        out.insert(
            k,
            NgwafEntry {
                name: serde_to_json_value(&tup[0])?,
                cat: serde_to_json_value(&tup[1])?,
                wk: serde_to_json_value(&tup[2])?,
            },
        );
    }
    Ok(out)
}

#[derive(Clone)]
enum OwnedFieldVal {
    Borrowed(&'static str),
    Str(String),
}

impl OwnedFieldVal {
    #[inline]
    fn is_empty(&self) -> bool {
        match self {
            Self::Borrowed(s) => s.is_empty(),
            Self::Str(s) => s.is_empty(),
        }
    }

    #[inline]
    fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(s) => s,
            Self::Str(s) => s.as_str(),
        }
    }
}

fn json_val_to_field_val(v: &JsonValue) -> Result<Option<OwnedFieldVal>, &'static str> {
    match v {
        JsonValue::Null => Ok(None),
        JsonValue::Str(s) => Ok(Some(OwnedFieldVal::Str(s.clone()))),
        JsonValue::Bool(b) => Ok(Some(OwnedFieldVal::Borrowed(if *b {
            "True"
        } else {
            "False"
        }))),
        JsonValue::Int(i) => {
            let mut buf = [0u8; 20];
            let s = std::str::from_utf8(format_i64_stack(*i, &mut buf)).unwrap();
            Ok(Some(OwnedFieldVal::Str(s.to_owned())))
        }
        JsonValue::Uint(u) => {
            let mut buf = [0u8; 20];
            let s = std::str::from_utf8(format_u64_stack(*u, &mut buf)).unwrap();
            Ok(Some(OwnedFieldVal::Str(s.to_owned())))
        }
        JsonValue::Float(f) => {
            if !f.is_finite() {
                return Err("non_finite");
            }
            Ok(Some(OwnedFieldVal::Str(format_py_float(*f))))
        }
        JsonValue::Arr(_) | JsonValue::Obj(_) => Err("non_scalar"),
    }
}

fn write_slim_row(
    out: &mut Vec<u8>,
    handle: &HsFastHandle,
    row: &PreparedRow,
    ngwaf: Option<&NgwafEntry>,
) {
    #[inline]
    fn emit_kv(out: &mut Vec<u8>, first: &mut bool, k: &str, v: &JsonValue) {
        if !*first {
            out.push(b',');
        }
        *first = false;
        write_json_str(out, k);
        out.push(b':');
        write_canonical_json_value(out, v);
    }

    out.push(b'{');
    let mut first = true;

    for (k, v) in &row.event {
        if k == "raw_json" {
            continue;
        }
        if k == "cmcd" {
            if let JsonValue::Obj(m) = v {
                if !m.is_empty() {
                    emit_kv(out, &mut first, k, v);
                }
            }
            continue;
        }
        if k == "custom_fields" {
            if let JsonValue::Obj(m) = v {
                let mut kept: Vec<(&str, &JsonValue)> = Vec::new();
                for (ck, cv) in m {
                    if handle.projection_keys.contains(ck.as_str()) {
                        kept.push((ck.as_str(), cv));
                    }
                }
                if !kept.is_empty() {
                    if !first {
                        out.push(b',');
                    }
                    first = false;
                    write_json_str(out, "custom_fields");
                    out.push(b':');
                    out.push(b'{');
                    for (ci, (ck, cv)) in kept.iter().enumerate() {
                        if ci > 0 {
                            out.push(b',');
                        }
                        write_json_str(out, ck);
                        out.push(b':');
                        write_canonical_json_value(out, cv);
                    }
                    out.push(b'}');
                }
            }
            continue;
        }
        if ngwaf.is_some()
            && matches!(
                k.as_str(),
                "_ngwaf_bot_name"
                    | "ngwaf_bot"
                    | "_ngwaf_bot_category"
                    | "_ngwaf_wellknown_bot_name"
                    | "ngwaf_bot_verification_state"
                    | "ngwaf_bot_category"
                    | "ngwaf_wellknown_bot"
            )
        {
            continue;
        }
        if handle.projection_keys.contains(k.as_str()) {
            emit_kv(out, &mut first, k, v);
        }
    }
    if let Some(entry) = ngwaf {
        emit_kv(out, &mut first, "_ngwaf_bot_name", &entry.name);
        emit_kv(out, &mut first, "ngwaf_bot", &entry.name);
        emit_kv(out, &mut first, "_ngwaf_bot_category", &entry.cat);
        emit_kv(out, &mut first, "_ngwaf_wellknown_bot_name", &entry.wk);
        emit_kv(
            out,
            &mut first,
            "ngwaf_bot_verification_state",
            &JsonValue::Str("verified".to_owned()),
        );
        if entry.cat.is_py_truthy() {
            emit_kv(out, &mut first, "ngwaf_bot_category", &entry.cat);
        }
        if entry.wk.is_py_truthy() {
            emit_kv(out, &mut first, "ngwaf_wellknown_bot", &entry.wk);
        }
    }
    out.push(b'}');
}

fn write_digest_row(
    hasher: &mut Sha256,
    buf: &mut Vec<u8>,
    row: &PreparedRow,
    ngwaf: Option<&NgwafEntry>,
) {
    buf.clear();
    let mut keys: Vec<&str> = Vec::with_capacity(row.event.len() + 7);
    for k in row.event.keys() {
        keys.push(k.as_str());
    }
    let ngwaf_extras: [(&str, &JsonValue); 7];
    let ngwaf_len: usize;
    let verified = JsonValue::Str("verified".to_owned());
    if let Some(entry) = ngwaf {
        let mut extras = [
            ("_ngwaf_bot_name", &entry.name),
            ("ngwaf_bot", &entry.name),
            ("_ngwaf_bot_category", &entry.cat),
            ("_ngwaf_wellknown_bot_name", &entry.wk),
            ("ngwaf_bot_verification_state", &verified),
            ("ngwaf_bot_category", &entry.cat),
            ("ngwaf_wellknown_bot", &entry.wk),
        ];
        let mut n = 5;
        if entry.cat.is_py_truthy() {
            extras[n] = ("ngwaf_bot_category", &entry.cat);
            n += 1;
        }
        if entry.wk.is_py_truthy() {
            extras[n] = ("ngwaf_wellknown_bot", &entry.wk);
            n += 1;
        }
        ngwaf_extras = extras;
        ngwaf_len = n;
        for &(ek, _) in &ngwaf_extras[..ngwaf_len] {
            if !row.event.contains_key(ek) {
                keys.push(ek);
            }
        }
    } else {
        ngwaf_extras = [("", &verified); 7];
        ngwaf_len = 0;
    }
    keys.sort_unstable();
    buf.push(b'{');
    for (i, &k) in keys.iter().enumerate() {
        if i > 0 {
            buf.push(b',');
        }
        write_json_str(buf, k);
        buf.push(b':');
        let override_val = ngwaf_extras[..ngwaf_len]
            .iter()
            .find(|&&(ek, _)| ek == k)
            .map(|&(_, ev)| ev);
        if let Some(ev) = override_val {
            write_canonical_json_value(buf, ev);
        } else {
            write_canonical_json_value(buf, &row.event[k]);
        }
    }
    buf.push(b'}');
    hasher.update(&*buf);
}

pub(crate) fn parse_ch_ipv6_or_null(s: &str) -> Option<[u8; 16]> {
    if s.is_empty() || !s.is_ascii() {
        return None;
    }
    if let Ok(v4) = s.parse::<std::net::Ipv4Addr>() {
        return Some(v4.to_ipv6_mapped().octets());
    }
    if let Ok(v6) = s.parse::<std::net::Ipv6Addr>() {
        return Some(v6.octets());
    }
    // ClickHouse accepts leading zeros in ::ffff:a.b.c.d dotted tails.
    if s.len() > 7 && s[..7].eq_ignore_ascii_case("::ffff:") {
        let mut parts = s[7..].split('.');
        let mut octets = [0u8; 4];
        let mut ok = true;
        for slot in &mut octets {
            match parts.next() {
                Some(p)
                    if !p.is_empty() && p.len() <= 3 && p.bytes().all(|b| b.is_ascii_digit()) =>
                {
                    match p.parse::<u8>() {
                        Ok(v) => *slot = v,
                        Err(_) => {
                            ok = false;
                            break;
                        }
                    }
                }
                _ => {
                    ok = false;
                    break;
                }
            }
        }
        if ok && parts.next().is_none() {
            return Some(std::net::Ipv4Addr::from(octets).to_ipv6_mapped().octets());
        }
    }
    None
}

#[inline]
fn parse_ch_u64_or_null(s: &str) -> Option<u64> {
    if s.is_empty() || !s.is_ascii() {
        return None;
    }
    s.parse::<u64>().ok()
}

#[inline]
fn parse_ch_i64_or_null(s: &str) -> Option<i64> {
    if s.is_empty() || !s.is_ascii() {
        return None;
    }
    s.parse::<i64>().ok()
}

#[inline]
fn parse_ch_f64_or_null(s: &str) -> Option<f64> {
    if s.is_empty() || !s.is_ascii() {
        return None;
    }
    let b = s.as_bytes();
    if b[0].is_ascii_whitespace() || b[b.len() - 1].is_ascii_whitespace() {
        return None;
    }
    if b.iter().any(|&c| c == b'_' || c == b'x' || c == b'X') {
        return None;
    }
    s.parse::<f64>().ok()
}

#[inline]
fn parse_ch_bool(s: &str) -> Option<u8> {
    if s.eq_ignore_ascii_case("true")
        || s == "1"
        || s.eq_ignore_ascii_case("t")
        || s.eq_ignore_ascii_case("yes")
    {
        Some(1)
    } else if s.eq_ignore_ascii_case("false")
        || s == "0"
        || s.eq_ignore_ascii_case("f")
        || s.eq_ignore_ascii_case("no")
    {
        Some(0)
    } else {
        None
    }
}

#[allow(clippy::too_many_arguments)]
fn encode_prepared_row_to_rb(
    rb: Option<&mut Vec<u8>>,
    rb_v2: Option<&mut Vec<u8>>,
    handle: &HsFastHandle,
    service_id: &str,
    transform_version: &str,
    source: &PreparedSource,
    batch_uuid_rb: &[u8; 16],
    row: &PreparedRow,
    event_ms: i64,
    ingest_ms: i64,
    ngwaf: Option<&NgwafEntry>,
    promoted_vals: &mut [Option<OwnedFieldVal>],
    unknown_map: &mut AHashMap<String, OwnedFieldVal>,
    keys_buf: &mut Vec<String>,
    session_rollup_acc: Option<&mut SessionRollupAccumulator>,
    v2_url_is_probe: bool,
) -> Result<(), &'static str> {
    let country = match row.event.get("country") {
        None | Some(JsonValue::Null) => "",
        Some(JsonValue::Str(s)) => s.as_str(),
        _ => return Err("bad_country"),
    };
    let client_ip = match row.event.get("client_ip").filter(|v| v.is_py_truthy()) {
        Some(JsonValue::Str(s)) => s.as_str(),
        Some(_) => return Err("bad_client_ip"),
        None => match row.event.get("ip").filter(|v| v.is_py_truthy()) {
            Some(JsonValue::Str(s)) => s.as_str(),
            Some(_) => return Err("bad_client_ip"),
            None => "",
        },
    };
    let url = match row.event.get("url") {
        None | Some(JsonValue::Null) => "",
        Some(JsonValue::Str(s)) => s.as_str(),
        _ => return Err("bad_url"),
    };
    let nested_obj = match row.event.get("custom_fields") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::Obj(m)) => Some(m),
        _ => return Err("bad_custom_fields"),
    };
    let cmcd_obj = match row.event.get("cmcd") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::Obj(m)) => Some(m),
        _ => return Err("bad_cmcd"),
    };

    promoted_vals.fill(None);
    unknown_map.clear();

    if let Some(no) = nested_obj {
        for (k, v) in no {
            let ks = k.as_str();
            let km = handle.key_meta.get(ks).copied().unwrap_or_default();
            if km.flags & FLAG_IGNORE_NESTED != 0 {
                continue;
            }
            match json_val_to_field_val(v)? {
                None => {
                    if km.flags & FLAG_WAF == 0 {
                        if km.promoted_idx != NO_PROMOTED {
                            promoted_vals[km.promoted_idx as usize] =
                                Some(OwnedFieldVal::Borrowed(""));
                        } else if !is_cmcd_key(ks) {
                            unknown_map.insert(k.clone(), OwnedFieldVal::Borrowed(""));
                        }
                    }
                }
                Some(fv) => {
                    if km.promoted_idx != NO_PROMOTED {
                        promoted_vals[km.promoted_idx as usize] = Some(fv);
                    } else if !is_cmcd_key(ks) {
                        unknown_map.insert(k.clone(), fv);
                    }
                }
            }
        }
    }

    let apply_top = |k: &str,
                     v: &JsonValue,
                     promoted_vals: &mut [Option<OwnedFieldVal>],
                     unknown_map: &mut AHashMap<String, OwnedFieldVal>|
     -> Result<(), &'static str> {
        let km = handle.key_meta.get(k).copied().unwrap_or_default();
        if km.flags & FLAG_CORE != 0 || k.starts_with('_') {
            return Ok(());
        }
        match json_val_to_field_val(v)? {
            None => {
                if km.flags & FLAG_WAF == 0 && km.insight_bit != 0 {
                    if km.promoted_idx != NO_PROMOTED {
                        promoted_vals[km.promoted_idx as usize] = Some(OwnedFieldVal::Borrowed(""));
                    } else if !is_cmcd_key(k) {
                        unknown_map.insert(k.to_owned(), OwnedFieldVal::Borrowed(""));
                    }
                }
            }
            Some(fv) => {
                if km.promoted_idx != NO_PROMOTED {
                    promoted_vals[km.promoted_idx as usize] = Some(fv);
                } else if !is_cmcd_key(k) {
                    unknown_map.insert(k.to_owned(), fv);
                }
            }
        }
        Ok(())
    };

    for (k, v) in &row.event {
        if ngwaf.is_some()
            && matches!(
                k.as_str(),
                "ngwaf_bot" | "ngwaf_bot_category" | "ngwaf_wellknown_bot"
            )
        {
            continue;
        }
        apply_top(k.as_str(), v, promoted_vals, unknown_map)?;
    }
    if let Some(entry) = ngwaf {
        apply_top("ngwaf_bot", &entry.name, promoted_vals, unknown_map)?;
        if entry.cat.is_py_truthy() {
            apply_top("ngwaf_bot_category", &entry.cat, promoted_vals, unknown_map)?;
        } else if let Some(prev) = row.event.get("ngwaf_bot_category") {
            apply_top("ngwaf_bot_category", prev, promoted_vals, unknown_map)?;
        }
        if entry.wk.is_py_truthy() {
            apply_top("ngwaf_wellknown_bot", &entry.wk, promoted_vals, unknown_map)?;
        } else if let Some(prev) = row.event.get("ngwaf_wellknown_bot") {
            apply_top("ngwaf_wellknown_bot", prev, promoted_vals, unknown_map)?;
        }
    }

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
                    unknown_map.insert("resp_header_content_encoding".to_owned(), a);
                }
            }
        }
    }
    if (row.mask & handle.encoding_bit) != 0 {
        if let Some(i) = handle.enc_captured_idx {
            promoted_vals[i] = Some(OwnedFieldVal::Borrowed("1"));
        } else {
            unknown_map.insert(
                "_fla_encoding_captured_v1".to_owned(),
                OwnedFieldVal::Borrowed("1"),
            );
        }
    }
    if row.insight_mask != 0 {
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
        let stored = row.insight_mask & present_insight;
        if stored != 0 {
            let mut nbuf = [0u8; 20];
            let s = std::str::from_utf8(format_u64_stack(stored as u64, &mut nbuf))
                .unwrap()
                .to_owned();
            if let Some(i) = handle.insight_captured_idx {
                promoted_vals[i] = Some(OwnedFieldVal::Str(s));
            } else {
                unknown_map.insert("_fla_insight_capture_v1".to_owned(), OwnedFieldVal::Str(s));
            }
        }
    }

    let event_uuid = sha1::uuid5_rowbinary(&handle.event_ns, b"event_id:", row.event_id.as_bytes());
    if unknown_map.len() > 1 {
        keys_buf.clear();
        keys_buf.extend(unknown_map.keys().cloned());
        keys_buf.sort_unstable();
    }
    let mut cmcd_pairs: Vec<(&str, &str)> = Vec::new();
    if let Some(cm) = cmcd_obj {
        cmcd_pairs.reserve(cm.len());
        for (ck, cv) in cm {
            match cv {
                JsonValue::Null => continue,
                JsonValue::Str(s) => cmcd_pairs.push((ck.as_str(), s.as_str())),
                _ => return Err("bad_cmcd_val"),
            }
        }
        if cmcd_pairs.len() > 1 {
            cmcd_pairs.sort_unstable_by_key(|&(k, _)| k);
        }
    }

    if let Some(rb) = rb {
        write_str(rb, service_id);
        rb.extend_from_slice(&event_uuid);
        rb.extend_from_slice(&event_ms.to_le_bytes());
        rb.extend_from_slice(&ingest_ms.to_le_bytes());
        write_str(rb, &source.source_object_key);
        write_str(rb, &source.source_object_version);
        rb.extend_from_slice(&row.line_ordinal.to_le_bytes());
        write_str(rb, transform_version);
        rb.extend_from_slice(batch_uuid_rb);
        rb.push(2u8); // publication_state = 'visible'
        rb.extend_from_slice(&row.mask.to_le_bytes());
        write_str(rb, country);
        write_str(rb, client_ip);
        write_str(rb, url);

        write_varuint(rb, unknown_map.len());
        if unknown_map.len() > 1 {
            for k in keys_buf.iter() {
                write_str(rb, k);
                write_str(rb, unknown_map[k.as_str()].as_str());
            }
        } else {
            for (k, v) in unknown_map.iter() {
                write_str(rb, k);
                write_str(rb, v.as_str());
            }
        }

        if cmcd_pairs.is_empty() {
            rb.push(0u8);
        } else {
            write_varuint(rb, cmcd_pairs.len());
            for &(ck, cv) in &cmcd_pairs {
                write_str(rb, ck);
                write_str(rb, cv);
            }
        }

        for slot in promoted_vals.iter() {
            if let Some(s) = slot {
                write_str(rb, s.as_str());
            } else {
                rb.push(0u8);
            }
        }
    }

    let effective_event_ms = if rb_v2.is_some() || session_rollup_acc.is_some() {
        // Match request_facts_v2_migration.py _V1_EVENT_TIMESTAMP_SQL when ts_ms arrived as a string.
        if event_ms.rem_euclid(1000) == 0 {
            let ts_ms_str = handle
                .ts_ms_idx
                .and_then(|i| promoted_vals[i].as_ref())
                .map(OwnedFieldVal::as_str)
                .filter(|s| !s.is_empty())
                .or_else(|| unknown_map.get("ts_ms").map(OwnedFieldVal::as_str));
            recover_request_timestamp_ms(event_ms, ts_ms_str.and_then(parse_ch_i64_or_null))
        } else {
            event_ms
        }
    } else {
        event_ms
    };
    if let Some(sacc) = session_rollup_acc {
        let ja4 = match handle.key_meta.get("ja4").map(|km| km.promoted_idx) {
            Some(idx) if idx != NO_PROMOTED => promoted_vals[idx as usize]
                .as_ref()
                .map(OwnedFieldVal::as_str)
                .unwrap_or(""),
            _ => unknown_map
                .get("ja4")
                .map(OwnedFieldVal::as_str)
                .unwrap_or(""),
        };
        let row_weight = crate::projections::request_sample_weight(row);
        sacc.push_row(client_ip, ja4, effective_event_ms, row_weight);
    }

    if let Some(v2) = rb_v2 {
        // request_facts_v2_schema.sql places capture_v1 after cmcd and omits publication_state and _cf_ts_ms.
        write_str(v2, service_id);
        v2.extend_from_slice(&event_uuid);
        v2.extend_from_slice(&effective_event_ms.to_le_bytes());
        v2.extend_from_slice(&ingest_ms.to_le_bytes());
        write_str(v2, &source.source_object_key);
        write_str(v2, &source.source_object_version);
        v2.extend_from_slice(&row.line_ordinal.to_le_bytes());
        write_str(v2, transform_version);
        v2.extend_from_slice(batch_uuid_rb);
        write_str(v2, country);
        if let Some(ip_octets) = parse_ch_ipv6_or_null(client_ip) {
            v2.push(0u8);
            v2.extend_from_slice(&ip_octets);
        } else {
            v2.push(1u8);
        }
        write_str(v2, url);
        if v2_url_is_probe {
            v2.push(handle.is_url_probe(url));
        }

        write_varuint(v2, unknown_map.len());
        if unknown_map.len() > 1 {
            for k in keys_buf.iter() {
                write_str(v2, k);
                write_str(v2, unknown_map[k.as_str()].as_str());
            }
        } else {
            for (k, v) in unknown_map.iter() {
                write_str(v2, k);
                write_str(v2, v.as_str());
            }
        }

        if cmcd_pairs.is_empty() {
            v2.push(0u8);
        } else {
            write_varuint(v2, cmcd_pairs.len());
            for &(ck, cv) in &cmcd_pairs {
                write_str(v2, ck);
                write_str(v2, cv);
            }
        }

        v2.extend_from_slice(&row.mask.to_le_bytes());

        for (slot, &v2_type) in promoted_vals.iter().zip(handle.promoted_v2_types.iter()) {
            let s = slot.as_ref().map(OwnedFieldVal::as_str).unwrap_or("");
            match v2_type {
                V2_TYPE_DROP => {}
                V2_TYPE_STRING => write_str(v2, s),
                V2_TYPE_UINT32_DEFAULT_ZERO => {
                    let val = parse_ch_u64_or_null(s)
                        .and_then(|u| u32::try_from(u).ok())
                        .unwrap_or(0);
                    v2.extend_from_slice(&val.to_le_bytes());
                }
                V2_TYPE_BOOL_DEFAULT_ZERO => v2.push(parse_ch_bool(s).unwrap_or(0)),
                V2_TYPE_NULLABLE_UINT8 => {
                    match parse_ch_u64_or_null(s).and_then(|u| u8::try_from(u).ok()) {
                        Some(x) => {
                            v2.push(0u8);
                            v2.push(x);
                        }
                        None => v2.push(1u8),
                    }
                }
                V2_TYPE_NULLABLE_UINT16 => {
                    match parse_ch_u64_or_null(s).and_then(|u| u16::try_from(u).ok()) {
                        Some(x) => {
                            v2.push(0u8);
                            v2.extend_from_slice(&x.to_le_bytes());
                        }
                        None => v2.push(1u8),
                    }
                }
                V2_TYPE_NULLABLE_UINT32 => {
                    match parse_ch_u64_or_null(s).and_then(|u| u32::try_from(u).ok()) {
                        Some(x) => {
                            v2.push(0u8);
                            v2.extend_from_slice(&x.to_le_bytes());
                        }
                        None => v2.push(1u8),
                    }
                }
                V2_TYPE_NULLABLE_UINT64 => match parse_ch_u64_or_null(s) {
                    Some(x) => {
                        v2.push(0u8);
                        v2.extend_from_slice(&x.to_le_bytes());
                    }
                    None => v2.push(1u8),
                },
                V2_TYPE_NULLABLE_INT64 => match parse_ch_i64_or_null(s) {
                    Some(x) => {
                        v2.push(0u8);
                        v2.extend_from_slice(&x.to_le_bytes());
                    }
                    None => v2.push(1u8),
                },
                V2_TYPE_NULLABLE_BOOL => match parse_ch_bool(s) {
                    Some(x) => {
                        v2.push(0u8);
                        v2.push(x);
                    }
                    None => v2.push(1u8),
                },
                V2_TYPE_NULLABLE_FLOAT64 => match parse_ch_f64_or_null(s) {
                    Some(x) => {
                        v2.push(0u8);
                        v2.extend_from_slice(&x.to_le_bytes());
                    }
                    None => v2.push(1u8),
                },
                _ => return Err("bad_v2_type"),
            }
        }
    }
    Ok(())
}

fn write_chunks_meta(out: &mut Vec<u8>, chunk_meta: &[(usize, usize, usize)], nbuf: &mut [u8; 20]) {
    out.push(b'[');
    for (ci, &(rc, ub, zl)) in chunk_meta.iter().enumerate() {
        if ci > 0 {
            out.push(b',');
        }
        out.extend_from_slice(b"{\"row_count\":");
        out.extend_from_slice(format_u64_stack(rc as u64, nbuf));
        out.extend_from_slice(b",\"uncomp_bytes\":");
        out.extend_from_slice(format_u64_stack(ub as u64, nbuf));
        out.extend_from_slice(b",\"zstd_len\":");
        out.extend_from_slice(format_u64_stack(zl as u64, nbuf));
        out.push(b'}');
    }
    out.push(b']');
}

/// Finalizes surviving `source_indices` into a single length-prefixed binary envelope:
/// `[meta_len: u32 LE][meta_json_utf8][v1_zstd_chunk_0..][v2_zstd_chunk_0..][derived_zstd_0..]`
#[allow(clippy::too_many_arguments)]
pub(crate) fn finalize_request_batch(
    handle: &HsFastHandle,
    prepared: &HsFastPreparedBatch,
    source_indices: &[usize],
    batch_uuid_raw: &[u8; 16],
    ngwaf_bytes: &[u8],
    derived_batch_uuids_bytes: &[u8],
    max_chunk_bytes: usize,
    flags: u32,
    network_v2: bool,
    v2_url_is_probe: bool,
    emit_cmcd_cols: bool,
) -> Result<Vec<u8>, &'static str> {
    let emit_v2 = (flags & FINALIZE_FLAG_EMIT_V2) != 0;
    let emit_v1 = (flags & FINALIZE_FLAG_OMIT_V1) == 0;
    if !emit_v1 && !emit_v2 {
        return Err("omit_v1_requires_emit_v2");
    }
    let emit_projections = (flags & FINALIZE_FLAG_EMIT_PROJECTIONS) != 0;
    let emit_assets_rollup = emit_projections && (flags & FINALIZE_FLAG_EMIT_ASSETS_ROLLUP) != 0;
    let emit_derived_rb = emit_projections && (flags & FINALIZE_FLAG_EMIT_DERIVED_RB) != 0;
    let omit_proj_json = emit_derived_rb && (flags & FINALIZE_FLAG_OMIT_PROJECTIONS_JSON) != 0;
    let emit_value_rollup = emit_derived_rb && (flags & FINALIZE_FLAG_EMIT_VALUE_ROLLUP) != 0;
    let emit_cmcd_rollup = emit_derived_rb && (flags & FINALIZE_FLAG_EMIT_CMCD_ROLLUP) != 0;
    let emit_session_rollup = emit_derived_rb && (flags & FINALIZE_FLAG_EMIT_SESSION_ROLLUP) != 0;
    let emit_weighted_rollups =
        emit_projections && (flags & crate::FINALIZE_FLAG_EMIT_WEIGHTED_ROLLUPS) != 0;
    if emit_v2 && handle.promoted_v2_types.len() != handle.n_promoted {
        return Err("missing_v2_types");
    }
    let derived_uuids = if emit_derived_rb {
        parse_derived_batch_uuids(derived_batch_uuids_bytes)?
    } else {
        AHashMap::new()
    };
    let mut seen_indices: AHashSet<usize> = AHashSet::with_capacity(source_indices.len());
    let mut total_rows: usize = 0;
    for &idx in source_indices {
        let Some(src) = prepared.sources.get(idx) else {
            return Err("source_index_out_of_bounds");
        };
        if src.error.is_some() {
            return Err("source_has_error");
        }
        if !seen_indices.insert(idx) {
            return Err("duplicate_source_index");
        }
        total_rows += src.rows.len();
    }
    let ngwaf_map = parse_ngwaf_map(ngwaf_bytes)?;
    let chunk_limit = if max_chunk_bytes == 0 {
        DEFAULT_MAX_CHUNK_BYTES
    } else {
        max_chunk_bytes
    };
    let batch_uuid_rb = sha1::uuid_bytes_to_rowbinary(batch_uuid_raw);

    let mut digest_hasher = Sha256::new();
    let mut digest_buf = Vec::with_capacity(2048);
    let mut slim_json = if emit_projections {
        Vec::new()
    } else {
        let mut v = Vec::with_capacity(total_rows * 256 + 2);
        v.push(b'[');
        v
    };
    let mut cmcd_json = if emit_projections && !omit_proj_json {
        vec![b'[']
    } else {
        Vec::new()
    };
    let mut cmcd_count: usize = 0;
    let mut cmcd_enc = if emit_derived_rb {
        derived_uuids
            .get("cmcd")
            .copied()
            .map(|uuid| CmcdTableEncoder::new(uuid, emit_cmcd_cols))
    } else {
        None
    };
    let mut proj_acc = if emit_projections {
        Some(ProjectionAccumulator::new(
            handle,
            total_rows,
            emit_assets_rollup,
            network_v2,
            emit_weighted_rollups,
        )?)
    } else {
        None
    };
    let mut value_acc = if emit_value_rollup && derived_uuids.contains_key("value_summary") {
        let cfg = handle
            .projection_config
            .as_ref()
            .ok_or("missing_projection_config")?;
        Some(ValueRollupAccumulator::new(cfg, emit_weighted_rollups))
    } else {
        None
    };
    let want_cmcd_rollup = emit_cmcd_rollup
        && (derived_uuids.contains_key("cmcd_summary")
            || derived_uuids.contains_key("cmcd_dims")
            || derived_uuids.contains_key("cmcd_session_minute"));
    let mut cmcd_rollup_acc =
        want_cmcd_rollup.then(|| CmcdRollupAccumulator::new(emit_weighted_rollups));
    let mut session_rollup_acc = (emit_session_rollup
        && derived_uuids.contains_key("session_gap_buckets"))
    .then(|| SessionRollupAccumulator::new(emit_weighted_rollups));

    let mut chunk_rb = if emit_v1 {
        Vec::with_capacity(chunk_limit.min(total_rows * 640 + 1024))
    } else {
        Vec::new()
    };
    let mut chunk_row_count: usize = 0;
    let mut chunk_meta: Vec<(usize, usize, usize)> = Vec::new();
    let mut zstd_blobs: Vec<u8> = Vec::new();

    let mut chunk_rb_v2 = if emit_v2 {
        Vec::with_capacity(chunk_limit.min(total_rows * 512 + 1024))
    } else {
        Vec::new()
    };
    let mut chunk_row_count_v2: usize = 0;
    let mut chunk_meta_v2: Vec<(usize, usize, usize)> = Vec::new();
    let mut zstd_blobs_v2: Vec<u8> = Vec::new();

    let mut min_ts_ms: Option<i64> = None;
    let mut max_ts_ms: Option<i64> = None;

    let mut promoted_vals: Vec<Option<OwnedFieldVal>> = vec![None; handle.n_promoted];
    let mut unknown_map: AHashMap<String, OwnedFieldVal> = AHashMap::with_capacity(16);
    let mut keys_buf: Vec<String> = Vec::with_capacity(16);

    let zstd_level = handle.zstd_level;
    let flush_chunk = |rb_slice: &[u8],
                       rows_in_chunk: usize,
                       blobs: &mut Vec<u8>,
                       meta: &mut Vec<(usize, usize, usize)>|
     -> Result<(), &'static str> {
        if rows_in_chunk == 0 {
            return Ok(());
        }
        let comp = compress_zstd(zstd_level, rb_slice)?;
        meta.push((rows_in_chunk, rb_slice.len(), comp.len()));
        blobs.extend_from_slice(&comp);
        Ok(())
    };

    let mut global_row_idx: usize = 0;
    for &src_idx in source_indices {
        let source = &prepared.sources[src_idx];
        for row in &source.rows {
            let Some(event_ms) = row.event_ms else {
                return Err("bad_timestamp");
            };
            if row.ingest_invalid {
                return Err("bad_ingest_timestamp");
            }
            let ingest_ms = row.ingest_ms.unwrap_or(event_ms);
            min_ts_ms = Some(min_ts_ms.map_or(event_ms, |m| m.min(event_ms)));
            max_ts_ms = Some(max_ts_ms.map_or(event_ms, |m| m.max(event_ms)));

            let ngwaf = row.waf_req_id.as_deref().and_then(|wid| ngwaf_map.get(wid));

            let row_idx = global_row_idx;
            if row_idx > 0 {
                digest_hasher.update(b"\n");
                if !emit_projections {
                    slim_json.push(b',');
                }
            }
            global_row_idx += 1;
            write_digest_row(&mut digest_hasher, &mut digest_buf, row, ngwaf);
            if let Some(ref mut acc) = proj_acc {
                acc.accumulate(row, event_ms, row_idx, ngwaf)?;
                if let Some(ref mut vacc) = value_acc {
                    vacc.push_row(row, event_ms);
                }
                let has_cmcd =
                    matches!(row.event.get("cmcd"), Some(JsonValue::Obj(m)) if !m.is_empty());
                if has_cmcd {
                    if !omit_proj_json {
                        if cmcd_count > 0 {
                            cmcd_json.push(b',');
                        }
                        cmcd_count += 1;
                        write_slim_row(&mut cmcd_json, handle, row, ngwaf);
                    }
                    if let Some(ref mut enc) = cmcd_enc {
                        let base_ms = row.base_event_ms.ok_or("bad_timestamp")?;
                        enc.push_row(handle, &prepared.service_id, row, base_ms)?;
                    }
                    if let Some(ref mut cacc) = cmcd_rollup_acc {
                        cacc.push_row(row, event_ms)?;
                    }
                }
            } else {
                write_slim_row(&mut slim_json, handle, row, ngwaf);
            }

            let row_start = chunk_rb.len();
            let row_start_v2 = chunk_rb_v2.len();
            encode_prepared_row_to_rb(
                if emit_v1 { Some(&mut chunk_rb) } else { None },
                if emit_v2 {
                    Some(&mut chunk_rb_v2)
                } else {
                    None
                },
                handle,
                &prepared.service_id,
                &prepared.transform_version,
                source,
                &batch_uuid_rb,
                row,
                event_ms,
                ingest_ms,
                ngwaf,
                &mut promoted_vals,
                &mut unknown_map,
                &mut keys_buf,
                session_rollup_acc.as_mut(),
                v2_url_is_probe,
            )?;
            if emit_v1 {
                if chunk_row_count > 0 && chunk_rb.len() > chunk_limit {
                    flush_chunk(
                        &chunk_rb[..row_start],
                        chunk_row_count,
                        &mut zstd_blobs,
                        &mut chunk_meta,
                    )?;
                    chunk_rb.drain(..row_start);
                    chunk_row_count = 1;
                } else {
                    chunk_row_count += 1;
                }
            }
            if emit_v2 {
                if chunk_row_count_v2 > 0 && chunk_rb_v2.len() > chunk_limit {
                    flush_chunk(
                        &chunk_rb_v2[..row_start_v2],
                        chunk_row_count_v2,
                        &mut zstd_blobs_v2,
                        &mut chunk_meta_v2,
                    )?;
                    chunk_rb_v2.drain(..row_start_v2);
                    chunk_row_count_v2 = 1;
                } else {
                    chunk_row_count_v2 += 1;
                }
            }
        }
    }
    if emit_v1 {
        flush_chunk(&chunk_rb, chunk_row_count, &mut zstd_blobs, &mut chunk_meta)?;
    }
    drop(chunk_rb);
    if emit_v2 {
        flush_chunk(
            &chunk_rb_v2,
            chunk_row_count_v2,
            &mut zstd_blobs_v2,
            &mut chunk_meta_v2,
        )?;
    }
    drop(chunk_rb_v2);
    drop(digest_buf);
    drop(promoted_vals);
    drop(unknown_map);
    drop(keys_buf);
    drop(seen_indices);
    drop(ngwaf_map);
    if emit_projections {
        if !omit_proj_json {
            cmcd_json.push(b']');
        }
    } else {
        slim_json.push(b']');
    }

    let digest_hex = sha256_hex_prefixed(&digest_hasher.finalize());
    let mut proj_json = Vec::new();
    let mut derived_outputs: Vec<DerivedRbOutput> = Vec::new();
    if let Some(acc) = proj_acc {
        let json_opt = if omit_proj_json {
            None
        } else {
            Some(&mut proj_json)
        };
        derived_outputs = acc.finish(json_opt, &derived_uuids, &prepared.service_id, zstd_level)?;
        if let Some(enc) = cmcd_enc {
            if let Some(cmcd_out) = enc.finish(zstd_level)? {
                derived_outputs.push(cmcd_out);
            }
        }
        if let Some(vacc) = value_acc {
            if let Some(val_uuid) = derived_uuids.get("value_summary") {
                if let Some(val_out) = vacc.finish(&prepared.service_id, val_uuid, zstd_level)? {
                    derived_outputs.push(val_out);
                }
            }
        }
        if let Some(cacc) = cmcd_rollup_acc {
            cacc.finish(
                &prepared.service_id,
                &derived_uuids,
                zstd_level,
                &mut derived_outputs,
            )?;
        }
        if let Some(sacc) = session_rollup_acc {
            if let Some(sess_uuid) = derived_uuids.get("session_gap_buckets") {
                if let Some(sess_out) = sacc.finish(&prepared.service_id, sess_uuid, zstd_level)? {
                    derived_outputs.push(sess_out);
                }
            }
        }
    }
    drop(derived_uuids);

    // Write meta JSON directly into envelope at offset 4 to avoid holding both meta and envelope copies.
    let derived_blobs_len: usize = derived_outputs.iter().map(|d| d.zstd_blob.len()).sum();
    let mut envelope = Vec::with_capacity(
        4 + slim_json.len()
            + cmcd_json.len()
            + proj_json.len()
            + (chunk_meta.len() + chunk_meta_v2.len()) * 64
            + derived_outputs.len() * 256
            + 512
            + zstd_blobs.len()
            + zstd_blobs_v2.len()
            + derived_blobs_len,
    );
    envelope.extend_from_slice(&[0u8; 4]);
    envelope.extend_from_slice(b"{\"digest\":");
    write_json_str(&mut envelope, &digest_hex);
    envelope.extend_from_slice(b",\"row_count\":");
    let mut nbuf = [0u8; 20];
    envelope.extend_from_slice(format_u64_stack(total_rows as u64, &mut nbuf));
    envelope.extend_from_slice(b",\"min_ts_ms\":");
    match min_ts_ms {
        Some(ms) => envelope.extend_from_slice(format_i64_stack(ms, &mut nbuf)),
        None => envelope.extend_from_slice(b"null"),
    }
    envelope.extend_from_slice(b",\"max_ts_ms\":");
    match max_ts_ms {
        Some(ms) => envelope.extend_from_slice(format_i64_stack(ms, &mut nbuf)),
        None => envelope.extend_from_slice(b"null"),
    }
    envelope.extend_from_slice(b",\"chunks\":");
    write_chunks_meta(&mut envelope, &chunk_meta, &mut nbuf);
    if emit_v2 {
        envelope.extend_from_slice(b",\"chunks_v2\":");
        write_chunks_meta(&mut envelope, &chunk_meta_v2, &mut nbuf);
    }
    if emit_projections {
        if !omit_proj_json {
            envelope.extend_from_slice(b",\"projections\":");
            envelope.extend_from_slice(&proj_json);
            envelope.extend_from_slice(b",\"cmcd_events\":");
            envelope.extend_from_slice(&cmcd_json);
        }
        if emit_derived_rb {
            envelope.extend_from_slice(b",\"derived_rb\":[");
            for (i, d) in derived_outputs.iter().enumerate() {
                if i > 0 {
                    envelope.push(b',');
                }
                d.write_meta_json(&mut envelope, &mut nbuf);
            }
            envelope.push(b']');
        }
    } else {
        envelope.extend_from_slice(b",\"slim_rows\":");
        envelope.extend_from_slice(&slim_json);
    }
    drop(proj_json);
    drop(cmcd_json);
    drop(slim_json);
    envelope.push(b'}');

    let meta_len = u32::try_from(envelope.len() - 4).map_err(|_| "meta_too_large")?;
    envelope[..4].copy_from_slice(&meta_len.to_le_bytes());
    envelope.extend_from_slice(&zstd_blobs);
    drop(zstd_blobs);
    envelope.extend_from_slice(&zstd_blobs_v2);
    drop(zstd_blobs_v2);
    for d in derived_outputs {
        envelope.extend_from_slice(&d.zstd_blob);
    }
    Ok(envelope)
}

pub(crate) fn finalize_request_object(
    handle: &HsFastHandle,
    prepared: &HsFastPrepared,
    batch_uuid_raw: &[u8; 16],
    ngwaf_bytes: &[u8],
    max_chunk_bytes: usize,
) -> Result<Vec<u8>, &'static str> {
    finalize_request_batch(
        handle,
        &prepared.0,
        &[0],
        batch_uuid_raw,
        ngwaf_bytes,
        &[],
        max_chunk_bytes,
        0,
        false,
        false,
        false,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn prepare_request_batch_clamps_single_source_decompression_cap() {
        let cfg = serde_json::to_vec(&serde_json::json!({
            "event_ns_hex": "6ba7b8109dad11d180b400c04fd430c8",
            "promoted_keys": ["status"],
            "presence_bits": [["url", 1]],
            "insight_bits": [],
            "core_keys": ["url", "custom_fields", "raw_json"],
            "waf_rule_fields": [],
            "encoding_bit": 8,
            "retrans_bit": 16,
            "map_verified_bit": 32,
            "ip_bit": 64,
            "proxy_type_bit": 128,
            "zstd_level": 1
        }))
        .unwrap();
        let handle = crate::build_handle(&cfg).unwrap();
        let src0 = br#"{"url":"/ok","status":200}
"#;
        let oversize_len = (DEFAULT_MAX_DECOMPRESSED_BYTES + 1) as u64;
        let src1 = zstd::stream::encode_all(std::io::repeat(b' ').take(oversize_len), 1).unwrap();
        let mut raw_concat = Vec::with_capacity(src0.len() + src1.len());
        raw_concat.extend_from_slice(src0);
        raw_concat.extend_from_slice(&src1);
        let sources_meta = vec![
            ("k0".to_owned(), "v0".to_owned(), 0, src0.len()),
            ("k1".to_owned(), "v1".to_owned(), src0.len(), src1.len()),
        ];

        let Ok(prepared) = prepare_request_batch(
            &handle,
            &raw_concat,
            &sources_meta,
            DEFAULT_MAX_DECOMPRESSED_BYTES * 2,
            "svc",
            "t1",
        ) else {
            panic!("prepare_request_batch failed");
        };

        assert_eq!(prepared.sources.len(), 2);
        assert!(prepared.sources[0].error.is_none());
        assert_eq!(
            prepared.sources[1].error.as_deref(),
            Some("Decompressed payload exceeds maximum allowed size")
        );
        assert_eq!(prepared.deferred_from_index, None);
    }
}
