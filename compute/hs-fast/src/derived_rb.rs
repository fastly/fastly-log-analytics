//! RowBinary + zstd and canonical SHA-256 digest encoders for derived aggregate tables and CMCD.

use crate::cityhash::cityhash64;
use crate::phase_b::{
    write_canonical_json_value, write_json_str, write_pydantic_float, JsonValue, PreparedRow,
};
use crate::projections::py_strip;
use crate::sha1;
use crate::{format_i64_stack, format_u64_stack, write_str, write_varuint, HsFastHandle};
use ahash::AHashMap;
use sha2::{Digest, Sha256};
use std::cell::RefCell;

pub(crate) const KNOWN_DERIVED_DOMAINS: &[&str] = &[
    "request_aggregate",
    "origin_summary",
    "origin_dimensions",
    "performance_dimensions",
    "performance_summary",
    "performance_scatter",
    "security_dimensions",
    "network_dimensions",
    "assets_dims",
    "assets_hotspots",
    "cmcd",
    "value_summary",
    "cmcd_summary",
    "cmcd_dims",
    "cmcd_session_minute",
    "session_gap_buckets",
];

thread_local! {
    static ZSTD_COMPRESSOR: RefCell<Option<(i32, zstd::bulk::Compressor<'static>)>> =
        const { RefCell::new(None) };
}

/// Compresses `src` using a thread-local zstd compressor so worker threads never serialize.
pub(crate) fn compress_zstd(level: i32, src: &[u8]) -> Result<Vec<u8>, &'static str> {
    let mut out = Vec::with_capacity(zstd::zstd_safe::compress_bound(src.len()));
    ZSTD_COMPRESSOR.with(|cell| {
        let mut slot = cell.borrow_mut();
        let need_init = !matches!(slot.as_ref(), Some((cached, _)) if *cached == level);
        if need_init {
            let comp = zstd::bulk::Compressor::new(level).map_err(|_| "zstd_init_failed")?;
            *slot = Some((level, comp));
        }
        let (_, comp) = slot.as_mut().unwrap();
        comp.compress_to_buffer(src, &mut out)
            .map_err(|_| "zstd_compress_failed")?;
        Ok(out)
    })
}

pub(crate) fn sha256_hex_prefixed(digest: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(7 + digest.len() * 2);
    out.push_str("sha256:");
    for &b in digest {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn sha256_uuid(payload: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let d = Sha256::digest(payload.as_bytes());
    let mut h = [0u8; 32];
    for (i, &b) in d[..16].iter().enumerate() {
        h[i * 2] = HEX[(b >> 4) as usize];
        h[i * 2 + 1] = HEX[(b & 0x0f) as usize];
    }
    let mut out = String::with_capacity(36);
    out.push_str(std::str::from_utf8(&h[0..8]).unwrap());
    out.push('-');
    out.push_str(std::str::from_utf8(&h[8..12]).unwrap());
    out.push('-');
    out.push_str(std::str::from_utf8(&h[12..16]).unwrap());
    out.push('-');
    out.push_str(std::str::from_utf8(&h[16..20]).unwrap());
    out.push('-');
    out.push_str(std::str::from_utf8(&h[20..32]).unwrap());
    out
}

fn parse_uuid_bytes(s: &str) -> Result<[u8; 16], &'static str> {
    let mut hex = [0u8; 32];
    let b = s.as_bytes();
    if b.len() == 36 {
        if b[8] != b'-' || b[13] != b'-' || b[18] != b'-' || b[23] != b'-' {
            return Err("bad_derived_uuid");
        }
        hex[0..8].copy_from_slice(&b[0..8]);
        hex[8..12].copy_from_slice(&b[9..13]);
        hex[12..16].copy_from_slice(&b[14..18]);
        hex[16..20].copy_from_slice(&b[19..23]);
        hex[20..32].copy_from_slice(&b[24..36]);
    } else if b.len() == 32 {
        hex.copy_from_slice(b);
    } else {
        return Err("bad_derived_uuid");
    }
    let mut out = [0u8; 16];
    for (i, slot) in out.iter_mut().enumerate() {
        let hi = from_hex(hex[i * 2])?;
        let lo = from_hex(hex[i * 2 + 1])?;
        *slot = (hi << 4) | lo;
    }
    Ok(sha1::uuid_bytes_to_rowbinary(&out))
}

#[inline]
fn from_hex(b: u8) -> Result<u8, &'static str> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err("bad_derived_uuid"),
    }
}

pub(crate) fn parse_derived_batch_uuids(
    raw: &[u8],
) -> Result<AHashMap<String, [u8; 16]>, &'static str> {
    if raw.is_empty() {
        return Ok(AHashMap::new());
    }
    let parsed: std::collections::HashMap<String, String> =
        serde_json::from_slice(raw).map_err(|_| "bad_derived_uuids_json")?;
    let mut out = AHashMap::with_capacity(parsed.len());
    for (domain, uuid_str) in parsed {
        if !KNOWN_DERIVED_DOMAINS.contains(&domain.as_str()) {
            return Err("unknown_derived_domain");
        }
        out.insert(domain, parse_uuid_bytes(&uuid_str)?);
    }
    Ok(out)
}

pub(crate) struct DerivedRbOutput {
    pub(crate) domain: &'static str,
    pub(crate) digest: String,
    pub(crate) row_count: usize,
    pub(crate) uncomp_bytes: usize,
    pub(crate) zstd_blob: Vec<u8>,
    pub(crate) min_ts_ms: i64,
    pub(crate) max_ts_ms: i64,
    pub(crate) touched_hours_ms: Option<Vec<i64>>,
    pub(crate) weighted: bool,
    pub(crate) cmcd_cols: bool,
}

impl DerivedRbOutput {
    pub(crate) fn write_meta_json(&self, out: &mut Vec<u8>, nbuf: &mut [u8; 20]) {
        out.extend_from_slice(b"{\"domain\":");
        write_json_str(out, self.domain);
        out.extend_from_slice(b",\"digest\":");
        write_json_str(out, &self.digest);
        out.extend_from_slice(b",\"row_count\":");
        out.extend_from_slice(format_u64_stack(self.row_count as u64, nbuf));
        out.extend_from_slice(b",\"uncomp_bytes\":");
        out.extend_from_slice(format_u64_stack(self.uncomp_bytes as u64, nbuf));
        out.extend_from_slice(b",\"zstd_len\":");
        out.extend_from_slice(format_u64_stack(self.zstd_blob.len() as u64, nbuf));
        out.extend_from_slice(b",\"min_ts_ms\":");
        out.extend_from_slice(format_i64_stack(self.min_ts_ms, nbuf));
        out.extend_from_slice(b",\"max_ts_ms\":");
        out.extend_from_slice(format_i64_stack(self.max_ts_ms, nbuf));
        if let Some(ref hours) = self.touched_hours_ms {
            out.extend_from_slice(b",\"touched_hours_ms\":[");
            for (i, &h) in hours.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(format_i64_stack(h, nbuf));
            }
            out.push(b']');
        }
        if self.weighted {
            out.extend_from_slice(b",\"weighted\":true");
        }
        if self.cmcd_cols {
            out.extend_from_slice(b",\"cmcd_cols\":true");
        }
        out.push(b'}');
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn finalize_derived_output(
    domain: &'static str,
    digest_writer: DigestWriter,
    rb: Vec<u8>,
    row_count: usize,
    min_ts_ms: i64,
    max_ts_ms: i64,
    touched_hours_ms: Option<Vec<i64>>,
    zstd_level: i32,
) -> Result<Option<DerivedRbOutput>, &'static str> {
    finalize_derived_output_weighted(
        domain,
        digest_writer,
        rb,
        row_count,
        min_ts_ms,
        max_ts_ms,
        touched_hours_ms,
        zstd_level,
        false,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn finalize_derived_output_weighted(
    domain: &'static str,
    digest_writer: DigestWriter,
    rb: Vec<u8>,
    row_count: usize,
    min_ts_ms: i64,
    max_ts_ms: i64,
    touched_hours_ms: Option<Vec<i64>>,
    zstd_level: i32,
    weighted: bool,
) -> Result<Option<DerivedRbOutput>, &'static str> {
    if row_count == 0 {
        return Ok(None);
    }
    let uncomp_bytes = rb.len();
    let zstd_blob = compress_zstd(zstd_level, &rb)?;
    Ok(Some(DerivedRbOutput {
        domain,
        digest: digest_writer.finish(),
        row_count,
        uncomp_bytes,
        zstd_blob,
        min_ts_ms,
        max_ts_ms,
        touched_hours_ms,
        weighted,
        cmcd_cols: false,
    }))
}

#[inline]
pub(crate) fn write_rb_dt_s(out: &mut Vec<u8>, bkt_ms: i64) -> Result<(), &'static str> {
    let sec = u32::try_from(bkt_ms.div_euclid(1000)).map_err(|_| "bucket_out_of_range")?;
    out.extend_from_slice(&sec.to_le_bytes());
    Ok(())
}

#[inline]
pub(crate) fn write_rb_f64(out: &mut Vec<u8>, f: f64) -> Result<(), &'static str> {
    if !f.is_finite() {
        return Err("non_finite_float");
    }
    out.extend_from_slice(&f.to_le_bytes());
    Ok(())
}

#[inline]
pub(crate) fn write_rb_opt_f64(out: &mut Vec<u8>, val: Option<f64>) -> Result<(), &'static str> {
    match val {
        None => {
            out.push(1u8);
            Ok(())
        }
        Some(f) => {
            out.push(0u8);
            write_rb_f64(out, f)
        }
    }
}

#[inline]
pub(crate) fn write_rb_u16(out: &mut Vec<u8>, val: u16) {
    out.extend_from_slice(&val.to_le_bytes());
}

#[inline]
pub(crate) fn write_rb_map_u16_u64(out: &mut Vec<u8>, map: &AHashMap<u16, u64>) {
    write_varuint(out, map.len());
    if map.is_empty() {
        return;
    }
    let mut pairs: Vec<(u16, u64)> = map.iter().map(|(&k, &v)| (k, v)).collect();
    if pairs.len() > 1 {
        pairs.sort_unstable_by_key(|&(k, _)| k);
    }
    for (k, v) in pairs {
        out.extend_from_slice(&k.to_le_bytes());
        out.extend_from_slice(&v.to_le_bytes());
    }
}

#[inline]
pub(crate) fn write_rb_map_u16_f64(
    out: &mut Vec<u8>,
    map: &AHashMap<u16, f64>,
) -> Result<(), &'static str> {
    write_varuint(out, map.len());
    if map.is_empty() {
        return Ok(());
    }
    let mut pairs: Vec<(u16, f64)> = map.iter().map(|(&k, &v)| (k, v)).collect();
    if pairs.len() > 1 {
        pairs.sort_unstable_by_key(|&(k, _)| k);
    }
    for (k, v) in pairs {
        out.extend_from_slice(&k.to_le_bytes());
        write_rb_f64(out, v)?;
    }
    Ok(())
}

/// Shared UInt16 log-bucket slot (0 for <= 0, else clamp(floor(ln(v/100)/ln(600000)*672)+256, 1, 2047)).
#[inline]
pub(crate) fn log_hist_slot_u16(val: f64) -> Option<u16> {
    if !val.is_finite() {
        return None;
    }
    if val <= 0.0 {
        return Some(0);
    }
    let raw_slot = (((val / 100.0).ln() / 600_000.0_f64.ln()) * 672.0).floor() as i64;
    Some((raw_slot + 256).clamp(1, 2047) as u16)
}

#[inline]
pub(crate) fn write_rb_opt_u32(out: &mut Vec<u8>, val: Option<u32>) {
    match val {
        None => out.push(1u8),
        Some(u) => {
            out.push(0u8);
            out.extend_from_slice(&u.to_le_bytes());
        }
    }
}

#[inline]
pub(crate) fn write_rb_arr_f64(out: &mut Vec<u8>, vals: &[f64]) -> Result<(), &'static str> {
    write_varuint(out, vals.len());
    for &f in vals {
        write_rb_f64(out, f)?;
    }
    Ok(())
}

#[inline]
pub(crate) fn write_rb_arr_u32(out: &mut Vec<u8>, vals: &[u64]) -> Result<(), &'static str> {
    write_varuint(out, vals.len());
    for &u in vals {
        let v = u32::try_from(u).map_err(|_| "sketch_weight_overflow")?;
        out.extend_from_slice(&v.to_le_bytes());
    }
    Ok(())
}

/// Canonical SHA-256 JSON digest writer matching `HighScaleBatch.digest` byte-for-byte.
pub(crate) struct DigestWriter {
    hasher: Sha256,
    buf: Vec<u8>,
    nbuf: [u8; 20],
    rows: usize,
    first_field: bool,
}

impl DigestWriter {
    pub(crate) fn new() -> Self {
        Self {
            hasher: Sha256::new(),
            buf: Vec::with_capacity(512),
            nbuf: [0u8; 20],
            rows: 0,
            first_field: true,
        }
    }

    #[inline]
    pub(crate) fn begin_row(&mut self) {
        if self.rows > 0 {
            self.hasher.update(b"\n");
        }
        self.rows += 1;
        self.buf.clear();
        self.buf.push(b'{');
        self.first_field = true;
    }

    #[inline]
    fn write_key(&mut self, key: &str) {
        if !self.first_field {
            self.buf.push(b',');
        }
        self.first_field = false;
        write_json_str(&mut self.buf, key);
        self.buf.push(b':');
    }

    #[inline]
    pub(crate) fn str_field(&mut self, key: &str, val: &str) {
        self.write_key(key);
        write_json_str(&mut self.buf, val);
    }

    #[inline]
    pub(crate) fn u64_field(&mut self, key: &str, val: u64) {
        self.write_key(key);
        self.buf
            .extend_from_slice(format_u64_stack(val, &mut self.nbuf));
    }

    #[inline]
    pub(crate) fn i64_field(&mut self, key: &str, val: i64) {
        self.write_key(key);
        self.buf
            .extend_from_slice(format_i64_stack(val, &mut self.nbuf));
    }

    #[inline]
    pub(crate) fn f64_field(&mut self, key: &str, val: f64) {
        self.write_key(key);
        write_pydantic_float(&mut self.buf, val);
    }

    #[inline]
    pub(crate) fn opt_f64_field(&mut self, key: &str, val: Option<f64>) {
        self.write_key(key);
        match val {
            Some(f) => write_pydantic_float(&mut self.buf, f),
            None => self.buf.extend_from_slice(b"null"),
        }
    }

    #[inline]
    pub(crate) fn opt_u32_field(&mut self, key: &str, val: Option<u32>) {
        self.write_key(key);
        match val {
            Some(u) => self
                .buf
                .extend_from_slice(format_u64_stack(u as u64, &mut self.nbuf)),
            None => self.buf.extend_from_slice(b"null"),
        }
    }

    #[inline]
    pub(crate) fn f64_list_field(&mut self, key: &str, vals: &[f64]) {
        self.write_key(key);
        self.buf.push(b'[');
        for (i, &f) in vals.iter().enumerate() {
            if i > 0 {
                self.buf.push(b',');
            }
            write_pydantic_float(&mut self.buf, f);
        }
        self.buf.push(b']');
    }

    #[inline]
    pub(crate) fn u64_list_field(&mut self, key: &str, vals: &[u64]) {
        self.write_key(key);
        self.buf.push(b'[');
        for (i, &u) in vals.iter().enumerate() {
            if i > 0 {
                self.buf.push(b',');
            }
            self.buf
                .extend_from_slice(format_u64_stack(u, &mut self.nbuf));
        }
        self.buf.push(b']');
    }

    #[inline]
    pub(crate) fn map_u16_u64_field(&mut self, key: &str, map: &AHashMap<u16, u64>) {
        self.write_key(key);
        self.buf.push(b'{');
        if !map.is_empty() {
            let mut pairs: Vec<(u16, u64)> = map.iter().map(|(&k, &v)| (k, v)).collect();
            if pairs.len() > 1 {
                pairs.sort_unstable_by_key(|&(k, _)| k);
            }
            for (i, (k, v)) in pairs.into_iter().enumerate() {
                if i > 0 {
                    self.buf.push(b',');
                }
                self.buf.push(b'"');
                self.buf
                    .extend_from_slice(format_u64_stack(k as u64, &mut self.nbuf));
                self.buf.extend_from_slice(b"\":");
                self.buf
                    .extend_from_slice(format_u64_stack(v, &mut self.nbuf));
            }
        }
        self.buf.push(b'}');
    }

    #[inline]
    pub(crate) fn map_u16_f64_field(&mut self, key: &str, map: &AHashMap<u16, f64>) {
        self.write_key(key);
        self.buf.push(b'{');
        if !map.is_empty() {
            let mut pairs: Vec<(u16, f64)> = map.iter().map(|(&k, &v)| (k, v)).collect();
            if pairs.len() > 1 {
                pairs.sort_unstable_by_key(|&(k, _)| k);
            }
            for (i, (k, v)) in pairs.into_iter().enumerate() {
                if i > 0 {
                    self.buf.push(b',');
                }
                self.buf.push(b'"');
                self.buf
                    .extend_from_slice(format_u64_stack(k as u64, &mut self.nbuf));
                self.buf.extend_from_slice(b"\":");
                write_pydantic_float(&mut self.buf, v);
            }
        }
        self.buf.push(b'}');
    }

    #[inline]
    pub(crate) fn json_val_field(&mut self, key: &str, val: &JsonValue) {
        self.write_key(key);
        write_canonical_json_value(&mut self.buf, val);
    }

    #[inline]
    pub(crate) fn raw_bytes_field(&mut self, key: &str, raw: &[u8]) {
        self.write_key(key);
        self.buf.extend_from_slice(raw);
    }

    #[inline]
    pub(crate) fn end_row(&mut self) {
        self.buf.push(b'}');
        self.hasher.update(&self.buf);
    }

    pub(crate) fn finish(self) -> String {
        let digest = self.hasher.finalize();
        sha256_hex_prefixed(&digest)
    }
}

pub(crate) fn parse_cmcd_asn(val: Option<&JsonValue>) -> Result<Option<u32>, &'static str> {
    match val {
        None | Some(JsonValue::Bool(_)) => Ok(None),
        Some(JsonValue::Int(i)) => {
            if *i > 0 {
                Ok(Some(u32::try_from(*i).map_err(|_| "cmcd_asn_overflow")?))
            } else {
                Ok(None)
            }
        }
        Some(JsonValue::Uint(u)) => {
            if *u > 0 {
                Ok(Some(u32::try_from(*u).map_err(|_| "cmcd_asn_overflow")?))
            } else {
                Ok(None)
            }
        }
        Some(JsonValue::Str(s)) => {
            let t = py_strip(s);
            if t.is_empty() {
                return Ok(None);
            }
            if t.bytes().all(|b| b.is_ascii_digit()) {
                let parsed: u128 = t.parse().map_err(|_| "cmcd_asn_overflow")?;
                if parsed == 0 {
                    Ok(None)
                } else {
                    Ok(Some(
                        u32::try_from(parsed).map_err(|_| "cmcd_asn_overflow")?,
                    ))
                }
            } else if !t.is_ascii() {
                Err("cmcd_asn_non_ascii")
            } else {
                Ok(None)
            }
        }
        Some(_) => Ok(None),
    }
}

/// Matches ClickHouse `toFloat64OrNull(String)` including `inf`, `-inf`, and `nan([A-Za-z0-9_]*)`.
pub(crate) fn parse_ch_f64_or_null(value: &str) -> Option<f64> {
    let bytes = value.as_bytes();
    if bytes.is_empty()
        || !value.is_ascii()
        || bytes[0].is_ascii_whitespace()
        || bytes[bytes.len() - 1].is_ascii_whitespace()
    {
        return None;
    }
    let (neg, body) = match bytes[0] {
        b'-' => (true, &bytes[1..]),
        b'+' => (false, &bytes[1..]),
        _ => (false, bytes),
    };
    if body.len() >= 5
        && body[..4].eq_ignore_ascii_case(b"nan(")
        && body[body.len() - 1] == b')'
        && body[4..body.len() - 1]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        let bits = if neg {
            0xfff8_0000_0000_0000u64
        } else {
            0x7ff8_0000_0000_0000u64
        };
        return Some(f64::from_bits(bits));
    }
    if bytes.iter().any(|&b| b == b'_' || b == b'x' || b == b'X') {
        return None;
    }
    value.parse::<f64>().ok()
}

#[inline]
fn parse_cmcd_bool(value: &str) -> Option<u8> {
    if value.is_empty() {
        None
    } else if matches!(value, "true" | "1" | "True" | "TRUE") {
        Some(1)
    } else {
        Some(0)
    }
}

#[inline]
fn write_rb_opt_f64_ch(out: &mut Vec<u8>, val: Option<f64>) {
    match val {
        None => out.push(1u8),
        Some(f) => {
            out.push(0u8);
            out.extend_from_slice(&f.to_bits().to_le_bytes());
        }
    }
}

#[inline]
fn write_rb_opt_u8(out: &mut Vec<u8>, val: Option<u8>) {
    match val {
        None => out.push(1u8),
        Some(u) => {
            out.push(0u8);
            out.push(u);
        }
    }
}

/// Streaming encoder for `cmcd_projection_facts` RowBinary+zstd and canonical batch digest.
pub(crate) struct CmcdTableEncoder {
    batch_uuid_rb: [u8; 16],
    emit_cmcd_cols: bool,
    rb: Vec<u8>,
    digest: DigestWriter,
    fields_buf: Vec<u8>,
    keys_buf: Vec<String>,
    row_count: usize,
    min_ts_ms: i64,
    max_ts_ms: i64,
}

impl CmcdTableEncoder {
    pub(crate) fn new(batch_uuid_rb: [u8; 16], emit_cmcd_cols: bool) -> Self {
        Self {
            batch_uuid_rb,
            emit_cmcd_cols,
            rb: Vec::new(),
            digest: DigestWriter::new(),
            fields_buf: Vec::with_capacity(256),
            keys_buf: Vec::with_capacity(16),
            row_count: 0,
            min_ts_ms: i64::MAX,
            max_ts_ms: i64::MIN,
        }
    }

    pub(crate) fn push_row(
        &mut self,
        handle: &HsFastHandle,
        service_id: &str,
        row: &PreparedRow,
        base_event_ms: i64,
    ) -> Result<(), &'static str> {
        let Some(JsonValue::Obj(cm)) = row.event.get("cmcd") else {
            return Ok(());
        };
        let has_value = cm.values().any(|v| {
            !matches!(v, JsonValue::Null) && !matches!(v, JsonValue::Str(s) if s.is_empty())
        });
        if !has_value {
            return Ok(());
        }
        let asn = parse_cmcd_asn(row.event.get("asn"))?;
        let country = match row.event.get("country") {
            Some(JsonValue::Str(s)) => py_strip(s),
            _ => "",
        };
        let eid = row.event_id.as_str();
        let proj_key = sha256_uuid(&format!("4:cmcd|{}:{}", eid.chars().count(), eid));
        let sid_val = cm
            .get("sid")
            .filter(|v| v.is_py_truthy())
            .or_else(|| cm.get("cmcd_sid").filter(|v| v.is_py_truthy()));

        // Sort keys once for both canonical digest JSON (`fields`) and RowBinary Map order.
        self.keys_buf.clear();
        self.keys_buf.extend(cm.keys().cloned());
        if self.keys_buf.len() > 1 {
            self.keys_buf.sort_unstable();
        }
        self.fields_buf.clear();
        self.fields_buf.push(b'{');
        let mut non_null_count: usize = 0;
        for (i, k) in self.keys_buf.iter().enumerate() {
            if i > 0 {
                self.fields_buf.push(b',');
            }
            write_json_str(&mut self.fields_buf, k);
            self.fields_buf.push(b':');
            let val = &cm[k.as_str()];
            write_canonical_json_value(&mut self.fields_buf, val);
            match val {
                JsonValue::Null => {}
                JsonValue::Str(_) => non_null_count += 1,
                _ => return Err("bad_cmcd_val"),
            }
        }
        self.fields_buf.push(b'}');

        // Canonical digest keys in exact alphabetical order matching project_cmcd().
        self.digest.begin_row();
        self.digest.opt_u32_field("asn", asn);
        self.digest.json_val_field(
            "cmcd_version",
            row.event.get("cmcd_version").unwrap_or(&JsonValue::Null),
        );
        self.digest.str_field("country", country);
        self.digest.raw_bytes_field("fields", &self.fields_buf);
        self.digest.str_field("projection_key", &proj_key);
        self.digest.str_field("request_event_id", eid);
        self.digest.str_field("service_id", service_id);
        match sid_val {
            Some(v) => self.digest.json_val_field("sid", v),
            None => self.digest.str_field("sid", ""),
        }
        self.digest.json_val_field(
            "timestamp",
            row.event.get("timestamp").unwrap_or(&JsonValue::Null),
        );
        self.digest.end_row();

        // ClickHouse cmcd_projection_facts column order.
        write_str(&mut self.rb, service_id);
        let proj_uuid_rb =
            sha1::uuid5_rowbinary(&handle.event_ns, b"projection_key:", proj_key.as_bytes());
        self.rb.extend_from_slice(&proj_uuid_rb);
        let event_uuid_rb = sha1::uuid5_rowbinary(&handle.event_ns, b"event_id:", eid.as_bytes());
        self.rb.extend_from_slice(&event_uuid_rb);
        self.rb.extend_from_slice(&base_event_ms.to_le_bytes());
        self.rb.extend_from_slice(&self.batch_uuid_rb);
        self.rb.push(2u8); // publication_state = 'visible'
        write_varuint(&mut self.rb, non_null_count);
        let mut sid = "";
        let mut cid = "";
        let mut ot = "";
        let mut sf = "";
        let mut st = "";
        let mut bl = "";
        let mut br = "";
        let mut mtp = "";
        let mut tb = "";
        let mut bs = "";
        let mut su = "";
        let mut has_br = false;
        let mut has_bl = false;
        let mut has_ot = false;
        for k in &self.keys_buf {
            if let JsonValue::Str(s) = &cm[k.as_str()] {
                write_str(&mut self.rb, k);
                write_str(&mut self.rb, s);
                if self.emit_cmcd_cols {
                    match k.as_str() {
                        "sid" => sid = s.as_str(),
                        "cid" => cid = s.as_str(),
                        "ot" => {
                            ot = s.as_str();
                            has_ot = true;
                        }
                        "sf" => sf = s.as_str(),
                        "st" => st = s.as_str(),
                        "bl" => {
                            bl = s.as_str();
                            has_bl = true;
                        }
                        "br" => {
                            br = s.as_str();
                            has_br = true;
                        }
                        "mtp" => mtp = s.as_str(),
                        "tb" => tb = s.as_str(),
                        "bs" => bs = s.as_str(),
                        "su" => su = s.as_str(),
                        _ => {}
                    }
                }
            }
        }
        write_str(&mut self.rb, country);
        write_rb_opt_u32(&mut self.rb, asn);
        if self.emit_cmcd_cols {
            write_str(&mut self.rb, sid);
            self.rb
                .extend_from_slice(&cityhash64(sid.as_bytes()).to_le_bytes());
            write_str(&mut self.rb, cid);
            write_str(&mut self.rb, ot);
            write_str(&mut self.rb, sf);
            write_str(&mut self.rb, st);
            write_rb_opt_f64_ch(&mut self.rb, parse_ch_f64_or_null(bl));
            write_rb_opt_f64_ch(&mut self.rb, parse_ch_f64_or_null(br));
            write_rb_opt_f64_ch(&mut self.rb, parse_ch_f64_or_null(mtp));
            write_rb_opt_f64_ch(&mut self.rb, parse_ch_f64_or_null(tb));
            write_rb_opt_u8(&mut self.rb, parse_cmcd_bool(bs));
            write_rb_opt_u8(&mut self.rb, parse_cmcd_bool(su));
            self.rb
                .push(u8::from(!sid.is_empty() || has_br || has_bl || has_ot));
        }

        self.row_count += 1;
        self.min_ts_ms = self.min_ts_ms.min(base_event_ms);
        self.max_ts_ms = self.max_ts_ms.max(base_event_ms);
        Ok(())
    }

    pub(crate) fn finish(self, zstd_level: i32) -> Result<Option<DerivedRbOutput>, &'static str> {
        let mut out = finalize_derived_output(
            "cmcd",
            self.digest,
            self.rb,
            self.row_count,
            self.min_ts_ms,
            self.max_ts_ms,
            None,
            zstd_level,
        )?;
        if let Some(ref mut derived) = out {
            derived.cmcd_cols = self.emit_cmcd_cols;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_uuid_bytes_matches_rowbinary_order() {
        let got = parse_uuid_bytes("00112233-4455-6677-8899-aabbccddeeff").unwrap();
        let expected = [
            0x77, 0x66, 0x55, 0x44, 0x33, 0x22, 0x11, 0x00, 0xff, 0xee, 0xdd, 0xcc, 0xbb, 0xaa,
            0x99, 0x88,
        ];
        assert_eq!(got, expected);
        assert_eq!(
            parse_uuid_bytes("00112233445566778899aabbccddeeff").unwrap(),
            expected
        );
        assert!(parse_uuid_bytes("not-a-uuid").is_err());
    }

    #[test]
    fn parse_derived_batch_uuids_rejects_unknown_domain_and_bad_uuid() {
        assert!(
            parse_derived_batch_uuids(br#"{"bogus":"00112233-4455-6677-8899-aabbccddeeff"}"#)
                .is_err()
        );
        assert!(parse_derived_batch_uuids(br#"{"cmcd":"bad"}"#).is_err());
        let ok = parse_derived_batch_uuids(
            br#"{"request_aggregate":"00112233-4455-6677-8899-aabbccddeeff"}"#,
        )
        .unwrap();
        assert_eq!(ok.len(), 1);
    }

    #[test]
    fn thread_local_zstd_compressor_roundtrips_across_threads() {
        let payload = vec![b'a'; 4096];
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let p = payload.clone();
                std::thread::spawn(move || {
                    let comp = compress_zstd(1, &p).unwrap();
                    let decomp = zstd::bulk::decompress(&comp, p.len()).unwrap();
                    assert_eq!(decomp, p);
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
    }

    #[test]
    fn map_u16_f64_sorts_keys_and_rejects_non_finite() {
        let mut m = AHashMap::new();
        m.insert(20u16, 1.5);
        m.insert(5u16, 4.0);
        let mut rb = Vec::new();
        write_rb_map_u16_f64(&mut rb, &m).unwrap();
        assert_eq!(rb.len(), 1 + 2 * (2 + 8));
        assert_eq!(rb[0], 2);
        assert_eq!(u16::from_le_bytes(rb[1..3].try_into().unwrap()), 5);
        assert_eq!(f64::from_le_bytes(rb[3..11].try_into().unwrap()), 4.0);
        assert_eq!(u16::from_le_bytes(rb[11..13].try_into().unwrap()), 20);
        assert_eq!(f64::from_le_bytes(rb[13..21].try_into().unwrap()), 1.5);

        let mut bad = AHashMap::new();
        bad.insert(1u16, f64::NAN);
        assert!(write_rb_map_u16_f64(&mut Vec::new(), &bad).is_err());

        let mut dw = DigestWriter::new();
        dw.begin_row();
        dw.map_u16_f64_field("w_hist", &m);
        dw.end_row();
        assert_eq!(
            std::str::from_utf8(&dw.buf).unwrap(),
            r#"{"w_hist":{"5":4.0,"20":1.5}}"#
        );
    }

    #[test]
    fn parse_ch_f64_or_null_matches_clickhouse_edge_cases() {
        assert_eq!(
            parse_ch_f64_or_null("0").unwrap().to_bits(),
            0x0000_0000_0000_0000
        );
        assert_eq!(
            parse_ch_f64_or_null("-0").unwrap().to_bits(),
            0x8000_0000_0000_0000
        );
        assert_eq!(
            parse_ch_f64_or_null("inf").unwrap().to_bits(),
            0x7ff0_0000_0000_0000
        );
        assert_eq!(
            parse_ch_f64_or_null("-inf").unwrap().to_bits(),
            0xfff0_0000_0000_0000
        );
        assert_eq!(
            parse_ch_f64_or_null("nan").unwrap().to_bits(),
            0x7ff8_0000_0000_0000
        );
        assert_eq!(
            parse_ch_f64_or_null("-nan").unwrap().to_bits(),
            0xfff8_0000_0000_0000
        );
        assert_eq!(
            parse_ch_f64_or_null("nan(123)").unwrap().to_bits(),
            0x7ff8_0000_0000_0000
        );
        assert_eq!(
            parse_ch_f64_or_null("-nan(a_1)").unwrap().to_bits(),
            0xfff8_0000_0000_0000
        );
        for bad in [
            "", " 1", "1 ", "1_0", "0x10", "nan(a-b)", "nan(a b)", "nan(", "①",
        ] {
            assert!(
                parse_ch_f64_or_null(bad).is_none(),
                "expected None for {bad:?}"
            );
        }
    }
}
