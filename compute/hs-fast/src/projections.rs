//! Phase C single-pass fused request projection builder matching `backend/high_scale/request_projections.py`.

use crate::blake2b::blake2b_64_be;
use crate::derived_rb::{
    finalize_derived_output, finalize_derived_output_weighted, write_rb_arr_f64, write_rb_arr_u32,
    write_rb_dt_s, write_rb_f64, write_rb_opt_f64, DerivedRbOutput, DigestWriter,
};
use crate::phase_b::{
    json_scalar_to_py_str, normalize_cc_flags, normalize_content_type, normalize_resp_vary,
    try_py_float, write_json_str, write_pydantic_float, JsonValue, NgwafEntry, PreparedRow,
};
use crate::{format_i64_stack, format_u64_stack, write_str, HsFastHandle};
use ahash::{AHashMap, AHashSet};
use serde::Deserialize;
use std::collections::BinaryHeap;
use std::sync::OnceLock;

#[derive(Deserialize)]
pub(crate) struct ProjectionConfigJson {
    dimension_specs: Vec<(String, String, u8, Option<usize>)>,
    sentinel_empty_values: Vec<String>,
    vcl_enum_maps: Vec<std::collections::HashMap<String, String>>,
    cache_state: CacheStateJson,
    assets: AssetsSpecJson,
    ttl_bit: u32,
    hist_bounds: Vec<i64>,
    hist_buckets: usize,
    versions: ProjectionVersionsJson,
}

#[derive(Deserialize)]
struct CacheStateEntryJson {
    outcome: String,
    origin: String,
}

#[derive(Deserialize)]
struct CacheStateJson {
    suffixes: Vec<(String, String)>,
    base_states: std::collections::HashMap<String, CacheStateEntryJson>,
    base_prefixes: Vec<(String, CacheStateEntryJson)>,
    unknown_state: CacheStateEntryJson,
}

#[derive(Deserialize)]
struct AssetsSpecJson {
    asset_type_by_ext: std::collections::HashMap<String, String>,
    compressed_encodings: Vec<String>,
    compressible_exts: Vec<String>,
    semantic_version: u32,
}

#[derive(Deserialize)]
struct ProjectionVersionsJson {
    origin: u32,
    perf_dimensions: u32,
    perf_scatter_sample_size: usize,
    perf_scatter: u32,
    perf_waterfall: u32,
    perf_ttl: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DimRule {
    Plain,
    VirtualCsv,
    ConnRequests,
    Boolean,
    RoundedInt,
    VclEnum(usize),
    ContentType,
    CcFlags,
    RespVary,
}

struct DimSpec {
    dimension: String,
    src_key: String,
    rule: DimRule,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheOutcome {
    Hit,
    Miss,
    Pass,
    Synthetic,
    Error,
    Other,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheOrigin {
    None,
    Fetched,
    Unknown,
}

struct CacheStateSpec {
    suffixes: Vec<(String, bool)>, // (upper "-TOKEN", is_refreshed)
    base_states: AHashMap<String, (CacheOutcome, CacheOrigin)>,
    base_prefixes: Vec<(String, (CacheOutcome, CacheOrigin))>,
    unknown: (CacheOutcome, CacheOrigin),
}

struct AssetsSpec {
    asset_type_by_ext: AHashMap<String, String>,
    compressed_encodings: AHashSet<String>,
    compressible_exts: AHashSet<String>,
    semantic_version: u32,
}

pub(crate) struct ProjectionConfig {
    dimension_specs: Vec<DimSpec>,
    sentinels: AHashSet<String>,
    vcl_enum_maps: Vec<AHashMap<String, String>>,
    cache_state: CacheStateSpec,
    assets: AssetsSpec,
    ttl_bit: u32,
    hist_bounds: Vec<i64>,
    hist_mids: Vec<f64>,
    hist_buckets: usize,
    ln_600k: f64,
    origin_sem_ver: u32,
    perf_dims_sem_ver: u32,
    perf_scatter_sample_size: usize,
    perf_scatter_sem_ver: u32,
    perf_waterfall_sem_ver: u32,
    perf_ttl_sem_ver: u32,
}

fn parse_outcome(s: &str) -> Result<CacheOutcome, &'static str> {
    match s {
        "hit" => Ok(CacheOutcome::Hit),
        "miss" => Ok(CacheOutcome::Miss),
        "pass" => Ok(CacheOutcome::Pass),
        "synthetic" => Ok(CacheOutcome::Synthetic),
        "error" => Ok(CacheOutcome::Error),
        "other" => Ok(CacheOutcome::Other),
        _ => Err("bad_cache_outcome"),
    }
}

fn parse_origin(s: &str) -> Result<CacheOrigin, &'static str> {
    match s {
        "none" => Ok(CacheOrigin::None),
        "fetched" => Ok(CacheOrigin::Fetched),
        "unknown" => Ok(CacheOrigin::Unknown),
        _ => Err("bad_cache_origin"),
    }
}

impl ProjectionConfig {
    pub(crate) fn from_json(raw: ProjectionConfigJson) -> Result<Self, &'static str> {
        if raw.hist_buckets == 0 || raw.hist_bounds.len() != raw.hist_buckets + 1 {
            return Err("bad_hist_spec");
        }
        let mut dimension_specs = Vec::with_capacity(raw.dimension_specs.len());
        for (dimension, src_key, rule_tag, enum_idx) in raw.dimension_specs {
            let rule = match rule_tag {
                0 => DimRule::Plain,
                1 => DimRule::VirtualCsv,
                2 => DimRule::ConnRequests,
                3 => DimRule::Boolean,
                4 => DimRule::RoundedInt,
                5 => {
                    let idx = enum_idx.ok_or("missing_vcl_enum_idx")?;
                    if idx >= raw.vcl_enum_maps.len() {
                        return Err("bad_vcl_enum_idx");
                    }
                    DimRule::VclEnum(idx)
                }
                6 => DimRule::ContentType,
                7 => DimRule::CcFlags,
                8 => DimRule::RespVary,
                _ => return Err("bad_dim_rule"),
            };
            dimension_specs.push(DimSpec {
                dimension,
                src_key,
                rule,
            });
        }
        let suffixes = raw
            .cache_state
            .suffixes
            .into_iter()
            .map(|(tok, flag)| (format!("-{tok}"), flag == "refreshed"))
            .collect();
        let mut base_states = AHashMap::with_capacity(raw.cache_state.base_states.len());
        for (k, v) in raw.cache_state.base_states {
            base_states.insert(k, (parse_outcome(&v.outcome)?, parse_origin(&v.origin)?));
        }
        let mut base_prefixes = Vec::with_capacity(raw.cache_state.base_prefixes.len());
        for (k, v) in raw.cache_state.base_prefixes {
            base_prefixes.push((k, (parse_outcome(&v.outcome)?, parse_origin(&v.origin)?)));
        }
        let unknown = (
            parse_outcome(&raw.cache_state.unknown_state.outcome)?,
            parse_origin(&raw.cache_state.unknown_state.origin)?,
        );
        // Compute from integer bounds via IEEE 754 sqrt; serde_json omits float_roundtrip.
        let hist_mids: Vec<f64> = raw
            .hist_bounds
            .windows(2)
            .map(|w| ((w[0] as f64) * (w[1] as f64)).sqrt())
            .collect();
        Ok(Self {
            dimension_specs,
            sentinels: raw.sentinel_empty_values.into_iter().collect(),
            vcl_enum_maps: raw
                .vcl_enum_maps
                .into_iter()
                .map(|m| m.into_iter().collect())
                .collect(),
            cache_state: CacheStateSpec {
                suffixes,
                base_states,
                base_prefixes,
                unknown,
            },
            assets: AssetsSpec {
                asset_type_by_ext: raw.assets.asset_type_by_ext.into_iter().collect(),
                compressed_encodings: raw.assets.compressed_encodings.into_iter().collect(),
                compressible_exts: raw.assets.compressible_exts.into_iter().collect(),
                semantic_version: raw.assets.semantic_version,
            },
            ttl_bit: raw.ttl_bit,
            hist_bounds: raw.hist_bounds,
            hist_mids,
            hist_buckets: raw.hist_buckets,
            ln_600k: 600_000.0_f64.ln(),
            origin_sem_ver: raw.versions.origin,
            perf_dims_sem_ver: raw.versions.perf_dimensions,
            perf_scatter_sample_size: raw.versions.perf_scatter_sample_size,
            perf_scatter_sem_ver: raw.versions.perf_scatter,
            perf_waterfall_sem_ver: raw.versions.perf_waterfall,
            perf_ttl_sem_ver: raw.versions.perf_ttl,
        })
    }

    pub(crate) fn classify_cache_state(&self, state: &str) -> (CacheOutcome, CacheOrigin) {
        let trimmed = trim_ascii_ws(state);
        let upper = trimmed.to_ascii_uppercase();
        let mut base = upper.as_str();
        let mut refreshed = false;
        let mut stripped = true;
        while stripped {
            stripped = false;
            for (suffix, is_refresh) in &self.cache_state.suffixes {
                if let Some(rest) = base.strip_suffix(suffix.as_str()) {
                    base = rest;
                    if *is_refresh {
                        refreshed = true;
                    }
                    stripped = true;
                }
            }
        }
        let (outcome, mut origin) = if let Some(&pair) = self.cache_state.base_states.get(base) {
            pair
        } else {
            let mut found = None;
            for (prefix, pair) in &self.cache_state.base_prefixes {
                if base.starts_with(prefix.as_str()) {
                    found = Some(*pair);
                    break;
                }
            }
            found.unwrap_or(self.cache_state.unknown)
        };
        if refreshed && origin == CacheOrigin::None {
            origin = CacheOrigin::Fetched;
        }
        (outcome, origin)
    }

    #[inline]
    fn centroid(&self, value: f64) -> f64 {
        if value == 0.0 {
            return 0.0;
        }
        let mag = value.abs();
        let mid = if (100.0..60_000_000.0).contains(&mag) {
            let idx = self.hist_bounds.partition_point(|&b| (b as f64) <= mag);
            let slot = idx.saturating_sub(1).min(self.hist_buckets - 1);
            self.hist_mids[slot]
        } else {
            let raw_slot =
                (((mag / 100.0).ln() / self.ln_600k) * self.hist_buckets as f64).floor() as i64;
            let slot = if mag < 100.0 {
                (-1i64).min(raw_slot)
            } else {
                (self.hist_buckets as i64).max(raw_slot)
            };
            100.0 * 600_000.0_f64.powf((slot as f64 + 0.5) / self.hist_buckets as f64)
        };
        mid.copysign(value)
    }
}

#[inline]
fn is_ascii_cache_ws(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\x0b' | '\x0c' | '\r')
}

#[inline]
fn trim_ascii_ws(s: &str) -> &str {
    s.trim_matches(is_ascii_cache_ws)
}

#[inline]
pub(crate) fn py_strip(s: &str) -> &str {
    s.trim_matches(|c: char| c.is_whitespace() || matches!(c, '\x1c'..='\x1f'))
}

#[inline]
pub(crate) fn row_text(val: Option<&JsonValue>) -> &str {
    match val {
        Some(JsonValue::Str(s)) => py_strip(s),
        _ => "",
    }
}

fn verified_json_value() -> &'static JsonValue {
    static VERIFIED: OnceLock<JsonValue> = OnceLock::new();
    VERIFIED.get_or_init(|| JsonValue::Str("verified".to_owned()))
}

fn effective_field<'a>(
    row: &'a PreparedRow,
    ngwaf: Option<&'a NgwafEntry>,
    key: &str,
) -> Option<&'a JsonValue> {
    if let Some(entry) = ngwaf {
        match key {
            "_ngwaf_bot_name" | "ngwaf_bot" => return Some(&entry.name),
            "_ngwaf_bot_category" => return Some(&entry.cat),
            "_ngwaf_wellknown_bot_name" => return Some(&entry.wk),
            "ngwaf_bot_verification_state" => return Some(verified_json_value()),
            "ngwaf_bot_category" if entry.cat.is_py_truthy() => return Some(&entry.cat),
            "ngwaf_wellknown_bot" if entry.wk.is_py_truthy() => return Some(&entry.wk),
            _ => {}
        }
    }
    row.event.get(key)
}

#[inline]
fn effective_verification_state<'a>(
    row: &'a PreparedRow,
    ngwaf: Option<&'a NgwafEntry>,
) -> &'a str {
    if ngwaf.is_some() {
        return "verified";
    }
    match row.event.get("ngwaf_bot_verification_state") {
        None => "unverified",
        Some(JsonValue::Str(s)) => py_strip(s),
        Some(_) => "",
    }
}

pub(crate) fn finite_float(val: Option<&JsonValue>) -> Option<f64> {
    let v = val?;
    match v {
        JsonValue::Float(f) => f.is_finite().then_some(*f),
        JsonValue::Bool(_) | JsonValue::Null | JsonValue::Arr(_) | JsonValue::Obj(_) => None,
        JsonValue::Int(i) => {
            let f = *i as f64;
            f.is_finite().then_some(f)
        }
        JsonValue::Uint(u) => {
            let f = *u as f64;
            f.is_finite().then_some(f)
        }
        JsonValue::Str(s) => {
            if s.is_empty() {
                return None;
            }
            match try_py_float(v) {
                Ok(Some(JsonValue::Float(f))) if f.is_finite() => Some(f),
                _ => None,
            }
        }
    }
}

fn optional_int(val: Option<&JsonValue>) -> Option<i128> {
    let f = finite_float(val)?;
    if !f.is_finite() || f.fract() != 0.0 {
        return None;
    }
    // Python int(float) accepts arbitrary magnitude; i128 covers practical HTTP/byte/ASN ranges cleanly.
    if f < (i128::MIN as f64) || f >= 1.7014118346046923e38 {
        return None;
    }
    Some(f as i128)
}

fn perf_asn_text(val: Option<&JsonValue>) -> String {
    match val {
        None | Some(JsonValue::Bool(_)) => String::new(),
        Some(JsonValue::Int(i)) => {
            let mut buf = [0u8; 20];
            std::str::from_utf8(format_i64_stack(*i, &mut buf))
                .unwrap()
                .to_owned()
        }
        Some(JsonValue::Uint(u)) => {
            let mut buf = [0u8; 20];
            std::str::from_utf8(format_u64_stack(*u, &mut buf))
                .unwrap()
                .to_owned()
        }
        Some(JsonValue::Float(f)) if f.is_finite() && f.fract() == 0.0 => {
            if *f >= (i128::MIN as f64) && *f < 1.7014118346046923e38 {
                (*f as i128).to_string()
            } else {
                String::new()
            }
        }
        Some(JsonValue::Str(s)) => py_strip(s).to_owned(),
        _ => String::new(),
    }
}

fn ch_field_text(row: &PreparedRow, key: &str) -> Result<String, &'static str> {
    let val = match row.event.get(key) {
        Some(JsonValue::Null) | None => match row.event.get("custom_fields") {
            Some(JsonValue::Obj(m)) => m.get(key),
            _ => None,
        },
        Some(v) => Some(v),
    };
    match val {
        None | Some(JsonValue::Null) | Some(JsonValue::Arr(_)) | Some(JsonValue::Obj(_)) => {
            Ok(String::new())
        }
        Some(JsonValue::Str(s)) => Ok(s.clone()),
        Some(other) => json_scalar_to_py_str(other).map_err(|_| "non_scalar_ch"),
    }
}

fn ch_int_or_zero(s: &str, lo: i128, hi: i128) -> i128 {
    let b = s.as_bytes();
    if b.is_empty() {
        return 0;
    }
    let start = if matches!(b[0], b'+' | b'-') { 1 } else { 0 };
    if start == b.len() || !b[start..].iter().all(|c| c.is_ascii_digit()) {
        return 0;
    }
    match s.parse::<i128>() {
        Ok(v) if (lo..=hi).contains(&v) => v,
        _ => 0,
    }
}

fn ch_float_or_none(s: &str) -> Option<f64> {
    if s.is_empty() || s.contains('_') {
        return None;
    }
    let trimmed = py_strip(s);
    if trimmed.is_empty() {
        return None;
    }
    match try_py_float(&JsonValue::Str(trimmed.to_owned())) {
        Ok(Some(JsonValue::Float(f))) if f.is_finite() => Some(f),
        _ => None,
    }
}

pub(crate) fn format_bucket_iso(bkt_ms: i64) -> String {
    let total_secs = bkt_ms.div_euclid(1000);
    let days = total_secs.div_euclid(86_400);
    let sec_of_day = total_secs.rem_euclid(86_400);
    let hour = sec_of_day / 3600;
    let minute = (sec_of_day % 3600) / 60;

    // Howard Hinnant civil_from_days (exact inverse of days_from_civil).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:00+00:00")
}

fn percentiles_into<const N: usize>(values: &[f64], qs: [f64; N]) -> [Option<f64>; N] {
    if values.is_empty() {
        return [None; N];
    }
    let mut ordered = values.to_vec();
    ordered.sort_unstable_by(f64::total_cmp);
    let last = (ordered.len() - 1) as f64;
    let mut out = [None; N];
    for (slot, q) in out.iter_mut().zip(qs) {
        let pos = last * q;
        let lo = pos.floor() as usize;
        let hi = pos.ceil() as usize;
        *slot = Some(if lo == hi {
            ordered[lo]
        } else {
            ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo as f64)
        });
    }
    out
}

pub(crate) fn canonical_sample_weight(val: Option<&JsonValue>) -> f64 {
    let Some(p) = finite_float(val) else {
        return 1.0;
    };
    if p > 0.0 && p <= 1.0 {
        let w = 1.0 / p;
        if w.is_finite() {
            return w;
        }
    }
    1.0
}

#[inline]
fn is_missing_sample_field(val: Option<&JsonValue>) -> bool {
    matches!(val, None | Some(JsonValue::Null))
        || matches!(val, Some(JsonValue::Str(s)) if s.is_empty())
}

pub(crate) fn request_sample_weight(row: &PreparedRow) -> f64 {
    let top = row.event.get("sample_prob");
    if !is_missing_sample_field(top) {
        return canonical_sample_weight(top);
    }
    let promoted = row.event.get("_cf_sample_prob");
    if !is_missing_sample_field(promoted) {
        return canonical_sample_weight(promoted);
    }
    if let Some(JsonValue::Obj(cf)) = row.event.get("custom_fields") {
        let nested = cf.get("sample_prob");
        if !is_missing_sample_field(nested) {
            return canonical_sample_weight(nested);
        }
    }
    1.0
}

fn sketch(cfg: &ProjectionConfig, values: &[f64]) -> (Vec<f64>, Vec<u64>) {
    if values.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let mut counts: AHashMap<u64, u64> = AHashMap::new();
    for &v in values {
        let c = cfg.centroid(v);
        *counts.entry(c.to_bits()).or_insert(0) += 1;
    }
    let mut pairs: Vec<(f64, u64)> = counts
        .into_iter()
        .map(|(bits, cnt)| (f64::from_bits(bits), cnt))
        .collect();
    pairs.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    let mut vals = Vec::with_capacity(pairs.len());
    let mut weights = Vec::with_capacity(pairs.len());
    for (c, w) in pairs {
        vals.push(c);
        weights.push(w);
    }
    (vals, weights)
}

fn sketch_weighted(
    cfg: &ProjectionConfig,
    values: &[f64],
    obs_weights: &[f64],
) -> (Vec<f64>, Vec<u64>, Vec<f64>) {
    if values.is_empty() {
        return (Vec::new(), Vec::new(), Vec::new());
    }
    let mut counts: AHashMap<u64, (u64, f64)> = AHashMap::new();
    for (&v, &w) in values.iter().zip(obs_weights.iter()) {
        let c = cfg.centroid(v);
        let entry = counts.entry(c.to_bits()).or_insert((0, 0.0));
        entry.0 += 1;
        entry.1 += w;
    }
    let mut pairs: Vec<(f64, u64, f64)> = counts
        .into_iter()
        .map(|(bits, (cnt, wf))| (f64::from_bits(bits), cnt, wf))
        .collect();
    pairs.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    let mut vals = Vec::with_capacity(pairs.len());
    let mut weights = Vec::with_capacity(pairs.len());
    let mut weights_f = Vec::with_capacity(pairs.len());
    for (c, w, wf) in pairs {
        vals.push(c);
        weights.push(w);
        weights_f.push(wf);
    }
    (vals, weights, weights_f)
}

fn normalize_conn_requests(cfg: &ProjectionConfig, s: &str) -> Option<String> {
    let trimmed = py_strip(s);
    if cfg.sentinels.contains(trimmed) {
        return None;
    }
    match trimmed {
        "2\u{2013}5" | "2-5" => return Some("2\u{2013}5".to_owned()),
        "6\u{2013}20" | "6-20" => return Some("6\u{2013}20".to_owned()),
        "21+" => return Some("21+".to_owned()),
        _ => {}
    }
    let num = match try_py_float(&JsonValue::Str(trimmed.to_owned())) {
        Ok(Some(JsonValue::Float(f))) if f.is_finite() && f > 0.0 => f,
        _ => return None,
    };
    let n = num.round_ties_even() as i128;
    if n <= 0 {
        None
    } else if n == 1 {
        Some("1".to_owned())
    } else if n <= 5 {
        Some("2\u{2013}5".to_owned())
    } else if n <= 20 {
        Some("6\u{2013}20".to_owned())
    } else {
        Some("21+".to_owned())
    }
}

fn normalize_dim_str(cfg: &ProjectionConfig, rule: DimRule, s: &str, out: &mut Vec<String>) {
    out.clear();
    match rule {
        DimRule::Plain => {
            if cfg.sentinels.contains(s) {
                return;
            }
            let stripped = py_strip(s);
            if stripped.len() != s.len() && cfg.sentinels.contains(stripped) {
                return;
            }
            out.push(s.to_owned());
        }
        DimRule::VirtualCsv => {
            let raw_s = py_strip(s);
            if cfg.sentinels.contains(raw_s) {
                return;
            }
            for part in raw_s.split(',') {
                let tok = py_strip(part);
                if !tok.is_empty() && !cfg.sentinels.contains(tok) {
                    out.push(tok.to_owned());
                }
            }
        }
        DimRule::ConnRequests => {
            if let Some(b) = normalize_conn_requests(cfg, s) {
                out.push(b);
            }
        }
        DimRule::Boolean => {
            let trimmed = py_strip(s);
            if cfg.sentinels.contains(trimmed) {
                return;
            }
            let low = trimmed.to_lowercase();
            match low.as_str() {
                "true" | "1" | "t" | "yes" => out.push("true".to_owned()),
                "false" | "0" | "f" | "no" => out.push("false".to_owned()),
                _ => out.push(trimmed.to_owned()),
            }
        }
        DimRule::RoundedInt => {
            let trimmed = py_strip(s);
            if cfg.sentinels.contains(trimmed) {
                return;
            }
            if let Ok(Some(JsonValue::Float(f))) = try_py_float(&JsonValue::Str(trimmed.to_owned()))
            {
                if f.is_finite() && f >= (i128::MIN as f64) && f < 1.7014118346046923e38 {
                    let n = f.round_ties_even() as i128;
                    out.push(n.to_string());
                }
            }
        }
        DimRule::VclEnum(idx) => {
            let trimmed = py_strip(s);
            if cfg.sentinels.contains(trimmed) {
                return;
            }
            let mapped = cfg.vcl_enum_maps[idx]
                .get(trimmed)
                .map_or(trimmed, String::as_str);
            out.push(mapped.to_owned());
        }
        DimRule::ContentType => {
            let trimmed = py_strip(s);
            if cfg.sentinels.contains(trimmed) {
                return;
            }
            let norm = normalize_content_type(trimmed);
            if !norm.is_empty() {
                out.push(norm);
            }
        }
        DimRule::CcFlags => {
            let trimmed = py_strip(s);
            if cfg.sentinels.contains(trimmed) {
                return;
            }
            let norm = normalize_cc_flags(trimmed);
            if !norm.is_empty() {
                out.push(norm);
            }
        }
        DimRule::RespVary => {
            let trimmed = py_strip(s);
            if cfg.sentinels.contains(trimmed) {
                return;
            }
            let norm = normalize_resp_vary(trimmed);
            if !norm.is_empty() {
                out.push(norm);
            }
        }
    }
}

/// Insertion-ordered counter matching Python dict / Counter iteration order.
struct OrderedCounter<K> {
    map: AHashMap<K, usize>,
    entries: Vec<(K, u64, f64)>,
}

impl<K: Eq + std::hash::Hash + Clone> OrderedCounter<K> {
    fn new() -> Self {
        Self {
            map: AHashMap::new(),
            entries: Vec::new(),
        }
    }

    #[inline]
    fn add(&mut self, key: K, delta: u64, w_delta: f64) {
        if let Some(&idx) = self.map.get(&key) {
            self.entries[idx].1 += delta;
            self.entries[idx].2 += w_delta;
        } else {
            let idx = self.entries.len();
            self.map.insert(key.clone(), idx);
            self.entries.push((key, delta, w_delta));
        }
    }
}

struct OriginAcc {
    captured: u32,
    requests: u64,
    misses: u64,
    passes: u64,
    origin_5xx: u64,
    status_count: u64,
    origin_bytes: i128,
    latencies: Vec<f64>,
    ttlb_values: Vec<f64>,
    overhead_values: Vec<f64>,
    byte_values: Vec<f64>,
    w_requests: f64,
    w_misses: f64,
    w_passes: f64,
    w_origin_5xx: f64,
    w_status_count: f64,
    w_origin_bytes: f64,
    w_latency_count: f64,
    w_ttlb_count: f64,
    w_overhead_count: f64,
    w_origin_bytes_count: f64,
    latency_weights: Vec<f64>,
    ttlb_weights: Vec<f64>,
    overhead_weights: Vec<f64>,
    byte_weights: Vec<f64>,
}

impl Default for OriginAcc {
    fn default() -> Self {
        Self {
            captured: u32::MAX,
            requests: 0,
            misses: 0,
            passes: 0,
            origin_5xx: 0,
            status_count: 0,
            origin_bytes: 0,
            latencies: Vec::new(),
            ttlb_values: Vec::new(),
            overhead_values: Vec::new(),
            byte_values: Vec::new(),
            w_requests: 0.0,
            w_misses: 0.0,
            w_passes: 0.0,
            w_origin_5xx: 0.0,
            w_status_count: 0.0,
            w_origin_bytes: 0.0,
            w_latency_count: 0.0,
            w_ttlb_count: 0.0,
            w_overhead_count: 0.0,
            w_origin_bytes_count: 0.0,
            latency_weights: Vec::new(),
            ttlb_weights: Vec::new(),
            overhead_weights: Vec::new(),
            byte_weights: Vec::new(),
        }
    }
}

#[derive(Default)]
struct PerfDimAcc {
    requests: u64,
    latencies: Vec<f64>,
    w_requests: f64,
    w_latency_count: f64,
    w_latency_sum_ms: f64,
    latency_weights: Vec<f64>,
}

#[derive(Default)]
struct WaterfallSums {
    count: u64,
    first_byte_count: u64,
    last_byte_count: u64,
    edge_processing: f64,
    origin_wait: f64,
    origin_download: f64,
    client_download: f64,
    ttl_lt_60s: u64,
    ttl_1m_1h: u64,
    ttl_1h_1d: u64,
    ttl_gt_1d: u64,
    w_count: f64,
    w_first_byte_count: f64,
    w_last_byte_count: f64,
    w_edge_processing: f64,
    w_origin_wait: f64,
    w_origin_download: f64,
    w_client_download: f64,
    w_ttl_lt_60s: f64,
    w_ttl_1m_1h: f64,
    w_ttl_1h_1d: f64,
    w_ttl_gt_1d: f64,
}

struct ScatterEntry {
    sample_key: u64,
    index: usize,
    bkt_ms: i64,
    origin_ms: f64,
    edge_ms: f64,
    cache: String,
}

impl PartialEq for ScatterEntry {
    fn eq(&self, other: &Self) -> bool {
        self.sample_key == other.sample_key && self.index == other.index
    }
}

impl Eq for ScatterEntry {}

impl PartialOrd for ScatterEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScatterEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.sample_key, self.index).cmp(&(other.sample_key, other.index))
    }
}

#[derive(Default)]
struct SecurityAcc {
    requests: u64,
    wellknown_bot_name: String,
    bot_category: String,
    verified_count: u64,
    impersonator_count: u64,
    unverified_count: u64,
    w_requests: f64,
    w_verified_count: f64,
    w_impersonator_count: f64,
    w_unverified_count: f64,
}

#[derive(Default)]
struct NetworkAcc {
    requests: u64,
    errors: u64,
    tcp_rtts: Vec<f64>,
    ttfbs: Vec<f64>,
    ploss_sum: f64,
    ploss_count: u64,
    bytes: u64,
    cache_hits: u64,
    cache_cacheable: u64,
    delivery_rate_sum: f64,
    delivery_rate_count: u64,
    non_tq_count: u64,
    retrans_pos_count: u64,
    retrans_unverified_count: u64,
    tcp_count: u64,
    lat: Option<f64>,
    lon: Option<f64>,
    rtt_mins: Vec<f64>,
    rtt_congs: Vec<f64>,
    rtt_vars: Vec<f64>,
    throughputs: Vec<f64>,
    w_requests: f64,
    w_errors: f64,
    w_tcp_rtt_count: f64,
    w_ploss_count: f64,
    w_bytes: f64,
    w_cache_hits: f64,
    w_cache_cacheable: f64,
    w_delivery_rate_sum: f64,
    w_delivery_rate_count: f64,
    w_non_tq_count: f64,
    w_retrans_pos_count: f64,
    w_retrans_unverified_count: f64,
    w_tcp_count: f64,
    w_ttfb_count: f64,
    w_tcp_rtt_sum: f64,
    w_ploss_sum: f64,
    tcp_rtt_weights: Vec<f64>,
    ttfb_weights: Vec<f64>,
    rtt_min_weights: Vec<f64>,
    rtt_cong_weights: Vec<f64>,
    rtt_var_weights: Vec<f64>,
    throughput_weights: Vec<f64>,
}

const NETWORK_DIMENSIONS_V2_SEMANTIC_VERSION: u8 = 2;
const NETWORK_DIMENSIONS_WEIGHTED_SEMANTIC_VERSION: u8 = 3;

#[inline]
fn clean_network_proto(raw: &str) -> &str {
    match raw {
        "3.0" | "3" => "HTTP/3",
        "2.0" | "2" => "HTTP/2",
        "1.1" => "HTTP/1.1",
        "1.0" => "HTTP/1.0",
        "" => "Other",
        other => other,
    }
}

struct AssetsDimAcc {
    requests: u64,
    bytes: u64,
    missing_ttl: u64,
    missing_encoding: u64,
    capture_v1: u32,
    w_requests: f64,
    w_bytes: f64,
    w_missing_ttl: f64,
    w_missing_encoding: f64,
}

impl Default for AssetsDimAcc {
    fn default() -> Self {
        Self {
            requests: 0,
            bytes: 0,
            missing_ttl: 0,
            missing_encoding: 0,
            capture_v1: u32::MAX,
            w_requests: 0.0,
            w_bytes: 0.0,
            w_missing_ttl: 0.0,
            w_missing_encoding: 0.0,
        }
    }
}

#[derive(Default)]
struct AssetsHotspotAcc {
    requests: u64,
    bytes: u64,
    ttl_sum: f64,
    ttl_count: u64,
    w_requests: f64,
    w_bytes: f64,
    w_ttl_sum: f64,
    w_ttl_count: f64,
}

type OriginDimKey = (i64, &'static str, String);
type PerfDimKey = (i64, &'static str, String);
type NetDimKey = (i64, &'static str, String, String);
type AssetsDimKey = (i64, String, String, String, u8, u8);
type AssetsHotspotKey = (i64, &'static str, String, i32, String);

pub(crate) struct ProjectionAccumulator<'a> {
    cfg: &'a ProjectionConfig,
    retrans_bit: u32,
    encoding_bit: u32,
    emit_assets: bool,
    network_v2: bool,
    emit_weighted: bool,
    // dimension_counts: <500 uses direct flat insertion-ordered counter; >=500 groups raw strings per (bkt, dim).
    dim_small: Option<OrderedCounter<(usize, String, i64)>>,
    dim_large_buckets: Vec<(i64, Vec<OrderedCounter<String>>)>,
    dim_large_bkt_idx: AHashMap<i64, usize>,
    origin_summaries: AHashMap<i64, OriginAcc>,
    origin_dims: AHashMap<OriginDimKey, OriginAcc>,
    perf_dims: AHashMap<PerfDimKey, PerfDimAcc>,
    perf_waterfalls: AHashMap<i64, WaterfallSums>,
    perf_scatter: BinaryHeap<ScatterEntry>,
    sec_dims: AHashMap<(i64, String), SecurityAcc>,
    net_dims: AHashMap<NetDimKey, NetworkAcc>,
    assets_dims: AHashMap<AssetsDimKey, AssetsDimAcc>,
    assets_hotspots: AHashMap<AssetsHotspotKey, AssetsHotspotAcc>,
    assets_seen_buckets: AHashSet<i64>,
    norm_buf: Vec<String>,
    bkt_iso_cache: AHashMap<i64, String>,
}

impl<'a> ProjectionAccumulator<'a> {
    pub(crate) fn new(
        handle: &'a HsFastHandle,
        total_rows: usize,
        emit_assets: bool,
        network_v2: bool,
        emit_weighted: bool,
    ) -> Result<Self, &'static str> {
        let cfg = handle
            .projection_config
            .as_ref()
            .ok_or("missing_projection_config")?;
        Ok(Self {
            cfg,
            retrans_bit: handle.retrans_bit,
            encoding_bit: handle.encoding_bit,
            emit_assets,
            network_v2,
            emit_weighted,
            dim_small: (total_rows < 500).then(OrderedCounter::new),
            dim_large_buckets: Vec::new(),
            dim_large_bkt_idx: AHashMap::new(),
            origin_summaries: AHashMap::new(),
            origin_dims: AHashMap::new(),
            perf_dims: AHashMap::new(),
            perf_waterfalls: AHashMap::new(),
            perf_scatter: BinaryHeap::new(),
            sec_dims: AHashMap::new(),
            net_dims: AHashMap::new(),
            assets_dims: AHashMap::new(),
            assets_hotspots: AHashMap::new(),
            assets_seen_buckets: AHashSet::new(),
            norm_buf: Vec::with_capacity(8),
            bkt_iso_cache: AHashMap::new(),
        })
    }

    #[inline]
    fn bucket_iso(&mut self, bkt_ms: i64) -> &str {
        self.bkt_iso_cache
            .entry(bkt_ms)
            .or_insert_with(|| format_bucket_iso(bkt_ms))
            .as_str()
    }

    pub(crate) fn accumulate(
        &mut self,
        row: &PreparedRow,
        event_ms: i64,
        index: usize,
        ngwaf: Option<&NgwafEntry>,
    ) -> Result<(), &'static str> {
        let bkt_ms = event_ms.div_euclid(60_000) * 60_000;
        let captured = row.mask & !self.retrans_bit;
        let w = if self.emit_weighted {
            request_sample_weight(row)
        } else {
            1.0
        };

        // 1. dimension_counts
        if let Some(ref mut small) = self.dim_small {
            for (di, spec) in self.cfg.dimension_specs.iter().enumerate() {
                let val_opt = effective_field(row, ngwaf, &spec.src_key);
                let Some(val) = val_opt else { continue };
                if matches!(val, JsonValue::Null) {
                    continue;
                }
                if spec.rule == DimRule::Boolean {
                    if let JsonValue::Bool(b) = val {
                        small.add(
                            (di, if *b { "true" } else { "false" }.to_owned(), bkt_ms),
                            1,
                            w,
                        );
                        continue;
                    }
                }
                if spec.rule == DimRule::RoundedInt && matches!(val, JsonValue::Bool(_)) {
                    continue;
                }
                let s = json_scalar_to_py_str(val).map_err(|_| "non_scalar_dim")?;
                normalize_dim_str(self.cfg, spec.rule, &s, &mut self.norm_buf);
                for norm in &self.norm_buf {
                    small.add((di, norm.clone(), bkt_ms), 1, w);
                }
            }
        } else {
            let n_dims = self.cfg.dimension_specs.len();
            let bkt_pos = match self.dim_large_bkt_idx.get(&bkt_ms) {
                Some(&pos) => pos,
                None => {
                    let pos = self.dim_large_buckets.len();
                    let mut counters = Vec::with_capacity(n_dims);
                    for _ in 0..n_dims {
                        counters.push(OrderedCounter::new());
                    }
                    self.dim_large_buckets.push((bkt_ms, counters));
                    self.dim_large_bkt_idx.insert(bkt_ms, pos);
                    pos
                }
            };
            let counters = &mut self.dim_large_buckets[bkt_pos].1;
            for (di, spec) in self.cfg.dimension_specs.iter().enumerate() {
                let s = match effective_field(row, ngwaf, &spec.src_key) {
                    None | Some(JsonValue::Null) => "None".to_owned(),
                    Some(v) => json_scalar_to_py_str(v).map_err(|_| "non_scalar_dim")?,
                };
                counters[di].add(s, 1, w);
            }
        }

        // Shared per-row fields matching request_projections.py:255-268
        let url = row_text(row.event.get("url"));
        let pop = row_text(row.event.get("pop"));
        let cache_text = row_text(row.event.get("cache"));
        let (cache_outcome, cache_origin) = self.cfg.classify_cache_state(cache_text);
        let no_origin = cache_origin == CacheOrigin::None;
        let ttfb = finite_float(row.event.get("ttfb"));
        let ottfb = finite_float(row.event.get("ottfb"));
        let ottlb = finite_float(row.event.get("ottlb"));
        let elapsed = finite_float(row.event.get("elapsed"));
        let raw_asn = row.event.get("asn");
        let asn_is_simple = !matches!(raw_asn, Some(JsonValue::Arr(_) | JsonValue::Obj(_)));
        let perf_asn = perf_asn_text(raw_asn);
        let net_asn = if asn_is_simple { perf_asn.as_str() } else { "" };
        let ngwaf_bot = row_text(effective_field(row, ngwaf, "_ngwaf_bot_name"));

        // 2. origin
        {
            let summary = self.origin_summaries.entry(bkt_ms).or_default();
            summary.captured &= captured;
            let latency = if let Some(v) = ottfb {
                Some(v)
            } else if no_origin {
                None
            } else {
                ttfb.map(|t| t * 1_000_000.0)
            };
            let status = optional_int(row.event.get("ost"));
            let origin_bytes = optional_int(row.event.get("obytes")).filter(|&v| v >= 0);
            let is_5xx = status.is_some_and(|s| (500..600).contains(&s));

            if let Some(lat) = latency {
                summary.requests += 1;
                summary.latencies.push(lat);
                summary.misses += (cache_outcome == CacheOutcome::Miss) as u64;
                summary.passes += (cache_outcome == CacheOutcome::Pass) as u64;
                summary.origin_5xx += is_5xx as u64;
                summary.status_count += status.is_some() as u64;
                if self.emit_weighted {
                    summary.w_requests += w;
                    summary.w_latency_count += w;
                    summary.latency_weights.push(w);
                    if cache_outcome == CacheOutcome::Miss {
                        summary.w_misses += w;
                    }
                    if cache_outcome == CacheOutcome::Pass {
                        summary.w_passes += w;
                    }
                    if is_5xx {
                        summary.w_origin_5xx += w;
                    }
                    if status.is_some() {
                        summary.w_status_count += w;
                    }
                }
                if let Some(ob) = origin_bytes {
                    summary.origin_bytes += ob;
                    summary.byte_values.push(ob as f64);
                    if self.emit_weighted {
                        summary.w_origin_bytes += w * (ob as f64);
                        summary.w_origin_bytes_count += w;
                        summary.byte_weights.push(w);
                    }
                }
                if let Some(tl) = ottlb {
                    summary.ttlb_values.push(tl);
                    if self.emit_weighted {
                        summary.w_ttlb_count += w;
                        summary.ttlb_weights.push(w);
                    }
                    if let Some(el) = elapsed {
                        summary.overhead_values.push(el - tl);
                        if self.emit_weighted {
                            summary.w_overhead_count += w;
                            summary.overhead_weights.push(w);
                        }
                    }
                }
            }
            if let Some(st) = status {
                let status_val = if (100..=599).contains(&st) {
                    st.to_string()
                } else {
                    "-1".to_owned()
                };
                let acc = self
                    .origin_dims
                    .entry((bkt_ms, "status", status_val))
                    .or_default();
                acc.requests += 1;
                acc.origin_5xx += ((500..600).contains(&st)) as u64;
                if self.emit_weighted {
                    acc.w_requests += w;
                    if (500..600).contains(&st) {
                        acc.w_origin_5xx += w;
                    }
                }
            }
            if let Some(lat) = latency {
                let emit_weighted = self.emit_weighted;
                let add_lat_dim = |dims: &mut AHashMap<OriginDimKey, OriginAcc>,
                                   dim: &'static str,
                                   val: String| {
                    let acc = dims.entry((bkt_ms, dim, val)).or_default();
                    acc.requests += 1;
                    acc.latencies.push(lat);
                    acc.origin_5xx += is_5xx as u64;
                    if emit_weighted {
                        acc.w_requests += w;
                        acc.w_latency_count += w;
                        acc.latency_weights.push(w);
                        if is_5xx {
                            acc.w_origin_5xx += w;
                        }
                    }
                    if let Some(ob) = origin_bytes {
                        acc.origin_bytes += ob;
                        if emit_weighted {
                            acc.w_origin_bytes += w * (ob as f64);
                        }
                    }
                };
                if !url.is_empty() {
                    add_lat_dim(&mut self.origin_dims, "url", url.to_owned());
                }
                if !pop.is_empty() {
                    add_lat_dim(&mut self.origin_dims, "pop", pop.to_owned());
                }
                if let Some(JsonValue::Bool(edge)) = row.event.get("edge") {
                    add_lat_dim(
                        &mut self.origin_dims,
                        "edge",
                        if *edge { "true" } else { "false" }.to_owned(),
                    );
                }
            }
            let origin_ip = row_text(row.event.get("oip"));
            if !origin_ip.is_empty() && status.is_some() {
                let acc = self
                    .origin_dims
                    .entry((bkt_ms, "oip", origin_ip.to_owned()))
                    .or_default();
                acc.requests += 1;
                if self.emit_weighted {
                    acc.w_requests += w;
                }
                if let Some(lat) = latency {
                    acc.latencies.push(lat);
                    if self.emit_weighted {
                        acc.w_latency_count += w;
                        acc.latency_weights.push(w);
                    }
                }
                acc.origin_5xx += is_5xx as u64;
                if self.emit_weighted && is_5xx {
                    acc.w_origin_5xx += w;
                }
                if let Some(ob) = origin_bytes {
                    acc.origin_bytes += ob;
                    if self.emit_weighted {
                        acc.w_origin_bytes += w * (ob as f64);
                    }
                }
            }
        }

        // 3. performance
        {
            if let Some(ttfb_s) = ttfb {
                let ttfb_ms = ttfb_s * 1000.0;
                let ottfb_ms = if let Some(v) = ottfb.filter(|&x| x >= 0.0) {
                    Some(v / 1000.0)
                } else if no_origin {
                    Some(0.0)
                } else {
                    None
                };
                let ottlb_ms = if no_origin && ottfb.is_none() {
                    Some(0.0)
                } else if ottfb_ms.is_some() {
                    ottlb.filter(|&x| x >= 0.0).map(|v| v / 1000.0)
                } else {
                    None
                };
                if let Some(el_us) = elapsed {
                    let elapsed_ms = el_us / 1000.0;
                    let sums = self.perf_waterfalls.entry(bkt_ms).or_default();
                    sums.count += 1;
                    if self.emit_weighted {
                        sums.w_count += w;
                    }
                    if let Some(of) = ottfb_ms {
                        let edge_proc = (ttfb_ms - of).max(0.0);
                        sums.first_byte_count += 1;
                        sums.edge_processing += edge_proc;
                        sums.origin_wait += of;
                        if self.emit_weighted {
                            sums.w_first_byte_count += w;
                            sums.w_edge_processing += w * edge_proc;
                            sums.w_origin_wait += w * of;
                        }
                    }
                    if let (Some(of), Some(ol)) = (ottfb_ms, ottlb_ms) {
                        let origin_dl = (ol - of).max(0.0);
                        let client_dl = (elapsed_ms - ol.max(ttfb_ms)).max(0.0);
                        sums.last_byte_count += 1;
                        sums.origin_download += origin_dl;
                        sums.client_download += client_dl;
                        if self.emit_weighted {
                            sums.w_last_byte_count += w;
                            sums.w_origin_download += w * origin_dl;
                            sums.w_client_download += w * client_dl;
                        }
                    }
                }
                if let Some(raw_of) = ottfb.filter(|&x| x > 0.0) {
                    let origin_ms = raw_of / 1000.0;
                    let edge_ms = ttfb_ms - origin_ms;
                    if edge_ms >= 0.0 && self.cfg.perf_scatter_sample_size > 0 {
                        let sample_key = blake2b_64_be(row.event_id.as_bytes());
                        let skip = if self.perf_scatter.len() >= self.cfg.perf_scatter_sample_size {
                            self.perf_scatter.peek().is_some_and(|top| {
                                (sample_key, index) > (top.sample_key, top.index)
                            })
                        } else {
                            false
                        };
                        if !skip {
                            self.perf_scatter.push(ScatterEntry {
                                sample_key,
                                index,
                                bkt_ms,
                                origin_ms,
                                edge_ms,
                                cache: cache_text.to_owned(),
                            });
                            if self.perf_scatter.len() > self.cfg.perf_scatter_sample_size {
                                self.perf_scatter.pop();
                            }
                        }
                    }
                }
            }
            if let Some(ttl_val) = finite_float(row.event.get("ttl")) {
                let sums = self.perf_waterfalls.entry(bkt_ms).or_default();
                if ttl_val < 60.0 {
                    sums.ttl_lt_60s += 1;
                    if self.emit_weighted {
                        sums.w_ttl_lt_60s += w;
                    }
                } else if ttl_val < 3600.0 {
                    sums.ttl_1m_1h += 1;
                    if self.emit_weighted {
                        sums.w_ttl_1m_1h += w;
                    }
                } else if ttl_val < 86400.0 {
                    sums.ttl_1h_1d += 1;
                    if self.emit_weighted {
                        sums.w_ttl_1h_1d += w;
                    }
                } else {
                    sums.ttl_gt_1d += 1;
                    if self.emit_weighted {
                        sums.w_ttl_gt_1d += w;
                    }
                }
            }
            let emit_weighted = self.emit_weighted;
            let add_perf_dim =
                |dims: &mut AHashMap<PerfDimKey, PerfDimAcc>, dim: &'static str, val: &str| {
                    let acc = dims.entry((bkt_ms, dim, val.to_owned())).or_default();
                    acc.requests += 1;
                    if emit_weighted {
                        acc.w_requests += w;
                    }
                    if let Some(el) = elapsed {
                        acc.latencies.push(el);
                        if emit_weighted {
                            acc.w_latency_count += w;
                            acc.w_latency_sum_ms += w * el;
                            acc.latency_weights.push(w);
                        }
                    }
                };
            if !url.is_empty() {
                add_perf_dim(&mut self.perf_dims, "url", url);
            }
            if !perf_asn.is_empty() {
                add_perf_dim(&mut self.perf_dims, "asn", &perf_asn);
            }
            if !ngwaf_bot.is_empty() {
                add_perf_dim(&mut self.perf_dims, "bot", ngwaf_bot);
            }
        }

        // 4. security
        if !ngwaf_bot.is_empty() {
            let state = effective_verification_state(row, ngwaf);
            let acc = self
                .sec_dims
                .entry((bkt_ms, ngwaf_bot.to_owned()))
                .or_default();
            acc.requests += 1;
            if self.emit_weighted {
                acc.w_requests += w;
            }
            if state == "verified" {
                acc.verified_count += 1;
                if self.emit_weighted {
                    acc.w_verified_count += w;
                }
            } else if state == "impersonator" {
                acc.impersonator_count += 1;
                if self.emit_weighted {
                    acc.w_impersonator_count += w;
                }
            } else {
                acc.unverified_count += 1;
                if self.emit_weighted {
                    acc.w_unverified_count += w;
                }
            }
            if acc.wellknown_bot_name.is_empty() {
                let wk = row_text(effective_field(row, ngwaf, "_ngwaf_wellknown_bot_name"));
                if !wk.is_empty() {
                    acc.wellknown_bot_name = wk.to_owned();
                }
            }
            if acc.bot_category.is_empty() {
                let cat = row_text(effective_field(row, ngwaf, "_ngwaf_bot_category"));
                if !cat.is_empty() {
                    acc.bot_category = cat.to_owned();
                }
            }
        }

        // 5. network
        {
            let status = optional_int(row.event.get("status"));
            let is_error = status.is_some_and(|s| s >= 500);
            let tcp_rtt = finite_float(row.event.get("tcp_rtt"));
            let ploss = finite_float(row.event.get("ploss"));
            let c_speed = row_text(row.event.get("c_speed"));
            let net_v2 = self.network_v2;
            let resp_bytes_u64 = if net_v2 {
                optional_int(row.event.get("resp_bytes"))
                    .filter(|&v| v > 0)
                    .map_or(0, |v| u64::try_from(v).unwrap_or(u64::MAX))
            } else {
                0
            };
            let is_hit = cache_outcome == CacheOutcome::Hit;
            let is_cacheable = is_hit || cache_outcome == CacheOutcome::Miss;
            let delivery_rate = if net_v2 {
                finite_float(row.event.get("delivery_rate"))
            } else {
                None
            };
            let transport = if net_v2 {
                row_text(row.event.get("transport"))
            } else {
                ""
            };
            let is_tcp = net_v2 && transport == "tcp";
            let is_non_tq = net_v2 && transport != "tcp" && transport != "quic";
            let retrans_pos =
                is_tcp && finite_float(row.event.get("retrans")).is_some_and(|x| x > 0.0);
            // Inspect row.mask directly; `captured` clears retrans_bit above.
            let retrans_unverified = is_tcp && (row.mask & self.retrans_bit) == 0;
            let rtt_min = if net_v2 {
                finite_float(row.event.get("rtt_min"))
            } else {
                None
            };
            let rtt_var = if net_v2 {
                finite_float(row.event.get("rtt_var"))
            } else {
                None
            };
            let lat_val = if net_v2 {
                finite_float(row.event.get("lat"))
            } else {
                None
            };
            let lon_val = if net_v2 {
                finite_float(row.event.get("lon"))
            } else {
                None
            };
            let throughput_bps = if net_v2 && is_hit {
                elapsed
                    .filter(|&e| e > 0.0)
                    .map(|e| (resp_bytes_u64 as f64) * 1_000_000.0 / e)
            } else {
                None
            };
            let emit_weighted = self.emit_weighted;
            let update_net = |dims: &mut AHashMap<NetDimKey, NetworkAcc>,
                              dim: &'static str,
                              val: &str,
                              cs: &str| {
                let acc = dims
                    .entry((bkt_ms, dim, val.to_owned(), cs.to_owned()))
                    .or_default();
                acc.requests += 1;
                acc.errors += is_error as u64;
                if emit_weighted {
                    acc.w_requests += w;
                    if is_error {
                        acc.w_errors += w;
                    }
                }
                if let Some(r) = tcp_rtt.filter(|&x| x > 0.0) {
                    acc.tcp_rtts.push(r);
                    if emit_weighted {
                        acc.w_tcp_rtt_count += w;
                        acc.w_tcp_rtt_sum += w * r;
                        acc.tcp_rtt_weights.push(w);
                    }
                    if net_v2 && dim == "asn" {
                        if let Some(rm) = rtt_min {
                            acc.rtt_mins.push(rm);
                            acc.rtt_congs.push(r - rm);
                            if emit_weighted {
                                acc.rtt_min_weights.push(w);
                                acc.rtt_cong_weights.push(w);
                            }
                        }
                        if let Some(rv) = rtt_var {
                            acc.rtt_vars.push(rv);
                            if emit_weighted {
                                acc.rtt_var_weights.push(w);
                            }
                        }
                    }
                }
                if let Some(t) = ttfb.filter(|&x| x > 0.0) {
                    acc.ttfbs.push(t);
                    if emit_weighted {
                        acc.w_ttfb_count += w;
                        acc.ttfb_weights.push(w);
                    }
                }
                if let Some(p) = ploss {
                    acc.ploss_sum += p;
                    acc.ploss_count += 1;
                    if emit_weighted {
                        acc.w_ploss_sum += w * p;
                        acc.w_ploss_count += w;
                    }
                }
                if net_v2 {
                    acc.bytes = acc.bytes.saturating_add(resp_bytes_u64);
                    acc.cache_hits += is_hit as u64;
                    acc.cache_cacheable += is_cacheable as u64;
                    if emit_weighted {
                        acc.w_bytes += w * (resp_bytes_u64 as f64);
                        if is_hit {
                            acc.w_cache_hits += w;
                        }
                        if is_cacheable {
                            acc.w_cache_cacheable += w;
                        }
                    }
                    if let Some(dr) = delivery_rate {
                        acc.delivery_rate_sum += dr;
                        acc.delivery_rate_count += 1;
                        if emit_weighted {
                            acc.w_delivery_rate_sum += w * dr;
                            acc.w_delivery_rate_count += w;
                        }
                    }
                    acc.non_tq_count += is_non_tq as u64;
                    acc.retrans_pos_count += retrans_pos as u64;
                    acc.retrans_unverified_count += retrans_unverified as u64;
                    acc.tcp_count += is_tcp as u64;
                    if emit_weighted {
                        if is_non_tq {
                            acc.w_non_tq_count += w;
                        }
                        if retrans_pos {
                            acc.w_retrans_pos_count += w;
                        }
                        if retrans_unverified {
                            acc.w_retrans_unverified_count += w;
                        }
                        if is_tcp {
                            acc.w_tcp_count += w;
                        }
                    }
                    if dim == "geo" {
                        if acc.lat.is_none() {
                            acc.lat = lat_val;
                        }
                        if acc.lon.is_none() {
                            acc.lon = lon_val;
                        }
                    }
                    if dim == "asn" {
                        if let Some(tp) = throughput_bps {
                            acc.throughputs.push(tp);
                            if emit_weighted {
                                acc.throughput_weights.push(w);
                            }
                        }
                    }
                }
            };
            let country = row_text(row.event.get("country"));
            if !country.is_empty() {
                update_net(&mut self.net_dims, "country", country, "");
            }
            if !net_asn.is_empty() {
                update_net(&mut self.net_dims, "asn", net_asn, c_speed);
            }
            if !pop.is_empty() {
                update_net(&mut self.net_dims, "pop", pop, "");
            }
            let region = row_text(row.event.get("region"));
            if !region.is_empty() {
                update_net(&mut self.net_dims, "region", region, "");
            }
            if net_v2 {
                update_net(&mut self.net_dims, "summary", "", "");
                let proto = clean_network_proto(row_text(row.event.get("proto")));
                update_net(&mut self.net_dims, "proto", proto, "");
                if !country.is_empty() && tcp_rtt.is_some_and(|x| x > 0.0) {
                    let city = row_text(row.event.get("city"));
                    let metro = match row.event.get("metro") {
                        None | Some(JsonValue::Null) => String::new(),
                        Some(v) => json_scalar_to_py_str(v).unwrap_or_default(),
                    };
                    let geo_key = format!("{country}\t{city}\t{region}\t{metro}");
                    update_net(&mut self.net_dims, "geo", &geo_key, "");
                }
            }
        }

        // 6. assets
        if self.emit_assets {
            self.assets_seen_buckets.insert(bkt_ms);
            if let Some(JsonValue::Str(raw_url)) = row.event.get("url") {
                if !raw_url.is_empty() {
                    let no_q = raw_url.split_once('?').map_or(raw_url.as_str(), |(p, _)| p);
                    let path = no_q.split_once('#').map_or(no_q, |(p, _)| p);
                    let fname = path.rsplit_once('/').map_or(path, |(_, f)| f);
                    let ext = fname.rsplit_once('.').map_or("", |(_, e)| e).to_lowercase();
                    let asset_type = self
                        .cfg
                        .assets
                        .asset_type_by_ext
                        .get(&ext)
                        .map_or("API/Dynamic", String::as_str);
                    let cache_raw = ch_field_text(row, "cache")?;
                    let cache_trimmed = trim_ascii_ws(&cache_raw);
                    let cache_status = if cache_trimmed.is_empty() {
                        "UNKNOWN".to_owned()
                    } else {
                        cache_trimmed.to_ascii_uppercase()
                    };
                    let enc_first = ch_field_text(row, "resp_header_content_encoding")?;
                    let enc_raw = if enc_first.is_empty() {
                        ch_field_text(row, "content_encoding")?
                    } else {
                        enc_first
                    };
                    let enc_lower = enc_raw.to_lowercase();
                    let is_compressed =
                        self.cfg.assets.compressed_encodings.contains(&enc_lower) as u8;
                    let is_compressible = self.cfg.assets.compressible_exts.contains(&ext) as u8;
                    let enc_norm = if enc_lower.contains("br") {
                        "br"
                    } else if enc_lower.contains("gzip") {
                        "gzip"
                    } else if enc_lower.contains("zstd") {
                        "zstd"
                    } else if !enc_raw.is_empty() {
                        enc_raw.as_str()
                    } else {
                        "uncompressed"
                    };

                    let resp_bytes_text = ch_field_text(row, "resp_bytes")?;
                    let resp_bytes =
                        ch_int_or_zero(&resp_bytes_text, i64::MIN as i128, i64::MAX as i128).max(0)
                            as u64;
                    let dim_acc = self
                        .assets_dims
                        .entry((
                            bkt_ms,
                            asset_type.to_owned(),
                            cache_status.clone(),
                            enc_norm.to_owned(),
                            is_compressed,
                            is_compressible,
                        ))
                        .or_default();
                    dim_acc.requests += 1;
                    dim_acc.bytes += resp_bytes;
                    dim_acc.missing_ttl += ((captured & self.cfg.ttl_bit) == 0) as u64;
                    dim_acc.missing_encoding += ((captured & self.encoding_bit) == 0) as u64;
                    dim_acc.capture_v1 &= captured;
                    if self.emit_weighted {
                        dim_acc.w_requests += w;
                        dim_acc.w_bytes += w * (resp_bytes as f64);
                        if (captured & self.cfg.ttl_bit) == 0 {
                            dim_acc.w_missing_ttl += w;
                        }
                        if (captured & self.encoding_bit) == 0 {
                            dim_acc.w_missing_encoding += w;
                        }
                    }

                    let status_text = ch_field_text(row, "status")?;
                    let status_code = if status_text.is_empty() {
                        200i32
                    } else {
                        ch_int_or_zero(&status_text, i32::MIN as i128, i32::MAX as i128) as i32
                    };
                    if is_compressible == 1
                        && is_compressed == 0
                        && status_code != 304
                        && status_code != 204
                    {
                        let large_acc = self
                            .assets_hotspots
                            .entry((
                                bkt_ms,
                                "large",
                                raw_url.clone(),
                                status_code,
                                asset_type.to_owned(),
                            ))
                            .or_default();
                        large_acc.requests += 1;
                        large_acc.bytes += resp_bytes;
                        if self.emit_weighted {
                            large_acc.w_requests += w;
                            large_acc.w_bytes += w * (resp_bytes as f64);
                        }
                    }
                    if self.cfg.classify_cache_state(&cache_status).0 == CacheOutcome::Miss
                        && asset_type != "API/Dynamic"
                    {
                        let ttl_acc = self
                            .assets_hotspots
                            .entry((bkt_ms, "low_ttl", raw_url.clone(), 0, asset_type.to_owned()))
                            .or_default();
                        ttl_acc.requests += 1;
                        if self.emit_weighted {
                            ttl_acc.w_requests += w;
                        }
                        let ttl_text = ch_field_text(row, "ttl")?;
                        if let Some(ttl_val) = ch_float_or_none(&ttl_text) {
                            ttl_acc.ttl_sum += ttl_val;
                            ttl_acc.ttl_count += 1;
                            if self.emit_weighted {
                                ttl_acc.w_ttl_sum += w * ttl_val;
                                ttl_acc.w_ttl_count += w;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish(
        mut self,
        mut json_out: Option<&mut Vec<u8>>,
        derived_uuids: &AHashMap<String, [u8; 16]>,
        service_id: &str,
        zstd_level: i32,
    ) -> Result<Vec<DerivedRbOutput>, &'static str> {
        let mut nbuf = [0u8; 20];
        let mut outputs: Vec<DerivedRbOutput> = Vec::with_capacity(derived_uuids.len());
        if let Some(out) = json_out.as_deref_mut() {
            out.extend_from_slice(b"{\"dimension_counts\":[");
        }
        // 1. request_aggregate (dimension_counts)
        {
            let uuid_opt = derived_uuids.get("request_aggregate").copied();
            let mut rb_priority = Vec::new();
            let mut rb_rest = Vec::new();
            let mut dw = uuid_opt.map(|_| DigestWriter::new());
            let mut row_count: usize = 0;
            let mut min_ms: i64 = i64::MAX;
            let mut max_ms: i64 = i64::MIN;
            let mut hours: AHashSet<i64> = AHashSet::new();
            let mut first = true;
            let emit_weighted = self.emit_weighted;
            let mut emit_dim = |dim_name: &str,
                                val: &str,
                                bkt_ms: i64,
                                bkt_iso: &str,
                                count: u64,
                                w_count: f64,
                                out_opt: Option<&mut Vec<u8>>|
             -> Result<(), &'static str> {
                if let Some(out) = out_opt {
                    if !first {
                        out.push(b',');
                    }
                    first = false;
                    write_dim_count_row(
                        out,
                        dim_name,
                        val,
                        bkt_iso,
                        count,
                        emit_weighted.then_some(w_count),
                        &mut nbuf,
                    );
                }
                if let Some(ref uuid_rb) = uuid_opt {
                    let target = if matches!(dim_name, "cache" | "status") {
                        &mut rb_priority
                    } else {
                        &mut rb_rest
                    };
                    write_str(target, service_id);
                    write_rb_dt_s(target, bkt_ms)?;
                    write_str(target, dim_name);
                    write_str(target, val);
                    target.extend_from_slice(&count.to_le_bytes());
                    if emit_weighted {
                        write_rb_f64(target, w_count)?;
                    }
                    target.extend_from_slice(uuid_rb);
                    target.push(2u8);
                    if let Some(ref mut d) = dw {
                        d.begin_row();
                        d.str_field("bucket_start", bkt_iso);
                        d.u64_field("count", count);
                        d.str_field("dimension", dim_name);
                        d.str_field("value", val);
                        if emit_weighted {
                            d.f64_field("w_count", w_count);
                        }
                        d.end_row();
                    }
                    row_count += 1;
                    min_ms = min_ms.min(bkt_ms);
                    max_ms = max_ms.max(bkt_ms);
                    hours.insert(bkt_ms.div_euclid(3_600_000) * 3_600_000);
                }
                Ok(())
            };
            if let Some(small) = self.dim_small.take() {
                for ((di, val, bkt_ms), count, w_count) in small.entries {
                    let dim_name = &self.cfg.dimension_specs[di].dimension;
                    let bkt_iso = self.bucket_iso(bkt_ms).to_owned();
                    emit_dim(
                        dim_name,
                        &val,
                        bkt_ms,
                        &bkt_iso,
                        count,
                        w_count,
                        json_out.as_deref_mut(),
                    )?;
                }
            } else {
                let mut norm_buf = Vec::with_capacity(8);
                for (bkt_ms, counters) in std::mem::take(&mut self.dim_large_buckets) {
                    let bkt_iso = self.bucket_iso(bkt_ms).to_owned();
                    for (di, counter) in counters.into_iter().enumerate() {
                        let spec = &self.cfg.dimension_specs[di];
                        if spec.rule == DimRule::Plain {
                            for (val, cnt, w_cnt) in counter.entries {
                                if self.cfg.sentinels.contains(&val) {
                                    continue;
                                }
                                let stripped = py_strip(&val);
                                if stripped.len() != val.len()
                                    && self.cfg.sentinels.contains(stripped)
                                {
                                    continue;
                                }
                                emit_dim(
                                    &spec.dimension,
                                    &val,
                                    bkt_ms,
                                    &bkt_iso,
                                    cnt,
                                    w_cnt,
                                    json_out.as_deref_mut(),
                                )?;
                            }
                        } else {
                            let mut col_counts: OrderedCounter<String> = OrderedCounter::new();
                            for (val, cnt, w_cnt) in counter.entries {
                                if self.cfg.sentinels.contains(&val) {
                                    continue;
                                }
                                normalize_dim_str(self.cfg, spec.rule, &val, &mut norm_buf);
                                for norm in &norm_buf {
                                    col_counts.add(norm.clone(), cnt, w_cnt);
                                }
                            }
                            for (val, cnt, w_cnt) in col_counts.entries {
                                emit_dim(
                                    &spec.dimension,
                                    &val,
                                    bkt_ms,
                                    &bkt_iso,
                                    cnt,
                                    w_cnt,
                                    json_out.as_deref_mut(),
                                )?;
                            }
                        }
                    }
                }
            }
            if let Some(d) = dw {
                rb_priority.extend_from_slice(&rb_rest);
                let mut sorted_hours: Vec<i64> = hours.into_iter().collect();
                sorted_hours.sort_unstable();
                if let Some(res) = finalize_derived_output_weighted(
                    "request_aggregate",
                    d,
                    rb_priority,
                    row_count,
                    min_ms,
                    max_ms,
                    Some(sorted_hours),
                    zstd_level,
                    emit_weighted,
                )? {
                    outputs.push(res);
                }
            }
        }
        if let Some(out) = json_out.as_deref_mut() {
            out.extend_from_slice(b"],\"origin\":{\"summary_rows\":[");
        }

        // 2. origin.summary_rows
        let mut origin_sums: Vec<(i64, OriginAcc)> = self.origin_summaries.into_iter().collect();
        origin_sums.sort_unstable_by_key(|(bkt, _)| *bkt);
        let mut origin_captured: AHashMap<i64, u32> = AHashMap::with_capacity(origin_sums.len());
        let origin_sem_ver = if self.emit_weighted {
            self.cfg.origin_sem_ver.max(3)
        } else {
            self.cfg.origin_sem_ver
        };
        {
            let uuid_opt = derived_uuids.get("origin_summary").copied();
            let mut rb = Vec::new();
            let mut dw = uuid_opt.map(|_| DigestWriter::new());
            let mut row_count: usize = 0;
            let mut min_ms: i64 = i64::MAX;
            let mut max_ms: i64 = i64::MIN;
            let origin_sem_ver_u8 =
                u8::try_from(origin_sem_ver).map_err(|_| "semantic_version_overflow")?;
            for (i, (bkt_ms, acc)) in origin_sums.iter().enumerate() {
                origin_captured.insert(*bkt_ms, acc.captured);
                self.origin_dims
                    .entry((*bkt_ms, "_capture", String::new()))
                    .or_default();
                let bkt_iso = format_bucket_iso(*bkt_ms);
                let [lat_p50, lat_p75, lat_p95, lat_p99] =
                    percentiles_into(&acc.latencies, [0.50, 0.75, 0.95, 0.99]);
                let [ttlb_p50, ttlb_p95] = percentiles_into(&acc.ttlb_values, [0.50, 0.95]);
                let [overhead_p50] = percentiles_into(&acc.overhead_values, [0.50]);
                let [bytes_p50] = percentiles_into(&acc.byte_values, [0.50]);
                let (lat_sk, ttlb_sk, overhead_sk, bytes_sk) = if self.emit_weighted {
                    (
                        sketch_weighted(self.cfg, &acc.latencies, &acc.latency_weights),
                        sketch_weighted(self.cfg, &acc.ttlb_values, &acc.ttlb_weights),
                        sketch_weighted(self.cfg, &acc.overhead_values, &acc.overhead_weights),
                        sketch_weighted(self.cfg, &acc.byte_values, &acc.byte_weights),
                    )
                } else {
                    let l = sketch(self.cfg, &acc.latencies);
                    let t = sketch(self.cfg, &acc.ttlb_values);
                    let o = sketch(self.cfg, &acc.overhead_values);
                    let b = sketch(self.cfg, &acc.byte_values);
                    (
                        (l.0, l.1, Vec::new()),
                        (t.0, t.1, Vec::new()),
                        (o.0, o.1, Vec::new()),
                        (b.0, b.1, Vec::new()),
                    )
                };

                if let Some(out) = json_out.as_deref_mut() {
                    if i > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(b"{\"bucket_start\":");
                    write_json_str(out, &bkt_iso);
                    out.extend_from_slice(b",\"capture_v1\":");
                    out.extend_from_slice(format_u64_stack(acc.captured as u64, &mut nbuf));
                    out.extend_from_slice(b",\"requests\":");
                    out.extend_from_slice(format_u64_stack(acc.requests, &mut nbuf));
                    out.extend_from_slice(b",\"misses\":");
                    out.extend_from_slice(format_u64_stack(acc.misses, &mut nbuf));
                    out.extend_from_slice(b",\"passes\":");
                    out.extend_from_slice(format_u64_stack(acc.passes, &mut nbuf));
                    out.extend_from_slice(b",\"origin_5xx\":");
                    out.extend_from_slice(format_u64_stack(acc.origin_5xx, &mut nbuf));
                    out.extend_from_slice(b",\"status_count\":");
                    out.extend_from_slice(format_u64_stack(acc.status_count, &mut nbuf));
                    out.extend_from_slice(b",\"origin_bytes\":");
                    out.extend_from_slice(acc.origin_bytes.to_string().as_bytes());
                    out.extend_from_slice(b",\"latency_count\":");
                    out.extend_from_slice(format_u64_stack(acc.latencies.len() as u64, &mut nbuf));
                    out.extend_from_slice(b",\"ttlb_count\":");
                    out.extend_from_slice(format_u64_stack(
                        acc.ttlb_values.len() as u64,
                        &mut nbuf,
                    ));
                    out.extend_from_slice(b",\"overhead_count\":");
                    out.extend_from_slice(format_u64_stack(
                        acc.overhead_values.len() as u64,
                        &mut nbuf,
                    ));
                    out.extend_from_slice(b",\"origin_bytes_count\":");
                    out.extend_from_slice(format_u64_stack(
                        acc.byte_values.len() as u64,
                        &mut nbuf,
                    ));
                    out.extend_from_slice(b",\"latency_p50_us\":");
                    write_opt_float(out, lat_p50);
                    out.extend_from_slice(b",\"latency_p75_us\":");
                    write_opt_float(out, lat_p75);
                    out.extend_from_slice(b",\"latency_p95_us\":");
                    write_opt_float(out, lat_p95);
                    out.extend_from_slice(b",\"latency_p99_us\":");
                    write_opt_float(out, lat_p99);
                    out.extend_from_slice(b",\"ttlb_p50_us\":");
                    write_opt_float(out, ttlb_p50);
                    out.extend_from_slice(b",\"ttlb_p95_us\":");
                    write_opt_float(out, ttlb_p95);
                    out.extend_from_slice(b",\"cdn_overhead_p50_us\":");
                    write_opt_float(out, overhead_p50);
                    out.extend_from_slice(b",\"origin_bytes_p50\":");
                    write_opt_float(out, bytes_p50);
                    out.extend_from_slice(b",\"latency_sk_v\":");
                    write_f64_list(out, &lat_sk.0);
                    out.extend_from_slice(b",\"latency_sk_w\":");
                    write_u64_list(out, &lat_sk.1, &mut nbuf);
                    out.extend_from_slice(b",\"ttlb_sk_v\":");
                    write_f64_list(out, &ttlb_sk.0);
                    out.extend_from_slice(b",\"ttlb_sk_w\":");
                    write_u64_list(out, &ttlb_sk.1, &mut nbuf);
                    out.extend_from_slice(b",\"overhead_sk_v\":");
                    write_f64_list(out, &overhead_sk.0);
                    out.extend_from_slice(b",\"overhead_sk_w\":");
                    write_u64_list(out, &overhead_sk.1, &mut nbuf);
                    out.extend_from_slice(b",\"origin_bytes_sk_v\":");
                    write_f64_list(out, &bytes_sk.0);
                    out.extend_from_slice(b",\"origin_bytes_sk_w\":");
                    write_u64_list(out, &bytes_sk.1, &mut nbuf);
                    out.extend_from_slice(b",\"semantic_version\":");
                    out.extend_from_slice(format_u64_stack(origin_sem_ver as u64, &mut nbuf));
                    if self.emit_weighted {
                        out.extend_from_slice(b",\"w_requests\":");
                        write_pydantic_float(out, acc.w_requests);
                        out.extend_from_slice(b",\"w_misses\":");
                        write_pydantic_float(out, acc.w_misses);
                        out.extend_from_slice(b",\"w_passes\":");
                        write_pydantic_float(out, acc.w_passes);
                        out.extend_from_slice(b",\"w_origin_5xx\":");
                        write_pydantic_float(out, acc.w_origin_5xx);
                        out.extend_from_slice(b",\"w_status_count\":");
                        write_pydantic_float(out, acc.w_status_count);
                        out.extend_from_slice(b",\"w_origin_bytes\":");
                        write_pydantic_float(out, acc.w_origin_bytes);
                        out.extend_from_slice(b",\"w_latency_count\":");
                        write_pydantic_float(out, acc.w_latency_count);
                        out.extend_from_slice(b",\"w_ttlb_count\":");
                        write_pydantic_float(out, acc.w_ttlb_count);
                        out.extend_from_slice(b",\"w_overhead_count\":");
                        write_pydantic_float(out, acc.w_overhead_count);
                        out.extend_from_slice(b",\"w_origin_bytes_count\":");
                        write_pydantic_float(out, acc.w_origin_bytes_count);
                        out.extend_from_slice(b",\"latency_sk_wf\":");
                        write_f64_list(out, &lat_sk.2);
                        out.extend_from_slice(b",\"ttlb_sk_wf\":");
                        write_f64_list(out, &ttlb_sk.2);
                        out.extend_from_slice(b",\"overhead_sk_wf\":");
                        write_f64_list(out, &overhead_sk.2);
                        out.extend_from_slice(b",\"origin_bytes_sk_wf\":");
                        write_f64_list(out, &bytes_sk.2);
                    }
                    out.push(b'}');
                }
                if let Some(ref uuid_rb) = uuid_opt {
                    let origin_bytes_u64 =
                        u64::try_from(acc.origin_bytes).map_err(|_| "origin_bytes_overflow")?;
                    write_str(&mut rb, service_id);
                    write_rb_dt_s(&mut rb, *bkt_ms)?;
                    rb.extend_from_slice(&acc.captured.to_le_bytes());
                    rb.extend_from_slice(&acc.requests.to_le_bytes());
                    rb.extend_from_slice(&acc.misses.to_le_bytes());
                    rb.extend_from_slice(&acc.passes.to_le_bytes());
                    rb.extend_from_slice(&acc.origin_5xx.to_le_bytes());
                    rb.extend_from_slice(&acc.status_count.to_le_bytes());
                    rb.extend_from_slice(&origin_bytes_u64.to_le_bytes());
                    rb.extend_from_slice(&(acc.latencies.len() as u64).to_le_bytes());
                    rb.extend_from_slice(&(acc.ttlb_values.len() as u64).to_le_bytes());
                    rb.extend_from_slice(&(acc.overhead_values.len() as u64).to_le_bytes());
                    rb.extend_from_slice(&(acc.byte_values.len() as u64).to_le_bytes());
                    write_rb_opt_f64(&mut rb, lat_p50)?;
                    write_rb_opt_f64(&mut rb, lat_p75)?;
                    write_rb_opt_f64(&mut rb, lat_p95)?;
                    write_rb_opt_f64(&mut rb, lat_p99)?;
                    write_rb_opt_f64(&mut rb, ttlb_p50)?;
                    write_rb_opt_f64(&mut rb, ttlb_p95)?;
                    write_rb_opt_f64(&mut rb, overhead_p50)?;
                    write_rb_opt_f64(&mut rb, bytes_p50)?;
                    write_rb_arr_f64(&mut rb, &lat_sk.0)?;
                    write_rb_arr_u32(&mut rb, &lat_sk.1)?;
                    write_rb_arr_f64(&mut rb, &ttlb_sk.0)?;
                    write_rb_arr_u32(&mut rb, &ttlb_sk.1)?;
                    write_rb_arr_f64(&mut rb, &overhead_sk.0)?;
                    write_rb_arr_u32(&mut rb, &overhead_sk.1)?;
                    write_rb_arr_f64(&mut rb, &bytes_sk.0)?;
                    write_rb_arr_u32(&mut rb, &bytes_sk.1)?;
                    rb.push(origin_sem_ver_u8);
                    if self.emit_weighted {
                        write_rb_f64(&mut rb, acc.w_requests)?;
                        write_rb_f64(&mut rb, acc.w_misses)?;
                        write_rb_f64(&mut rb, acc.w_passes)?;
                        write_rb_f64(&mut rb, acc.w_origin_5xx)?;
                        write_rb_f64(&mut rb, acc.w_status_count)?;
                        write_rb_f64(&mut rb, acc.w_origin_bytes)?;
                        write_rb_f64(&mut rb, acc.w_latency_count)?;
                        write_rb_f64(&mut rb, acc.w_ttlb_count)?;
                        write_rb_f64(&mut rb, acc.w_overhead_count)?;
                        write_rb_f64(&mut rb, acc.w_origin_bytes_count)?;
                        write_rb_arr_f64(&mut rb, &lat_sk.2)?;
                        write_rb_arr_f64(&mut rb, &ttlb_sk.2)?;
                        write_rb_arr_f64(&mut rb, &overhead_sk.2)?;
                        write_rb_arr_f64(&mut rb, &bytes_sk.2)?;
                    }
                    rb.extend_from_slice(uuid_rb);
                    rb.push(2u8);

                    if let Some(ref mut d) = dw {
                        d.begin_row();
                        d.str_field("bucket_start", &bkt_iso);
                        d.u64_field("capture_v1", acc.captured as u64);
                        d.opt_f64_field("cdn_overhead_p50_us", overhead_p50);
                        d.u64_field("latency_count", acc.latencies.len() as u64);
                        d.opt_f64_field("latency_p50_us", lat_p50);
                        d.opt_f64_field("latency_p75_us", lat_p75);
                        d.opt_f64_field("latency_p95_us", lat_p95);
                        d.opt_f64_field("latency_p99_us", lat_p99);
                        d.f64_list_field("latency_sk_v", &lat_sk.0);
                        d.u64_list_field("latency_sk_w", &lat_sk.1);
                        if self.emit_weighted {
                            d.f64_list_field("latency_sk_wf", &lat_sk.2);
                        }
                        d.u64_field("misses", acc.misses);
                        d.u64_field("origin_5xx", acc.origin_5xx);
                        d.u64_field("origin_bytes", origin_bytes_u64);
                        d.u64_field("origin_bytes_count", acc.byte_values.len() as u64);
                        d.opt_f64_field("origin_bytes_p50", bytes_p50);
                        d.f64_list_field("origin_bytes_sk_v", &bytes_sk.0);
                        d.u64_list_field("origin_bytes_sk_w", &bytes_sk.1);
                        if self.emit_weighted {
                            d.f64_list_field("origin_bytes_sk_wf", &bytes_sk.2);
                        }
                        d.u64_field("overhead_count", acc.overhead_values.len() as u64);
                        d.f64_list_field("overhead_sk_v", &overhead_sk.0);
                        d.u64_list_field("overhead_sk_w", &overhead_sk.1);
                        if self.emit_weighted {
                            d.f64_list_field("overhead_sk_wf", &overhead_sk.2);
                        }
                        d.u64_field("passes", acc.passes);
                        d.u64_field("requests", acc.requests);
                        d.u64_field("semantic_version", origin_sem_ver as u64);
                        d.u64_field("status_count", acc.status_count);
                        d.u64_field("ttlb_count", acc.ttlb_values.len() as u64);
                        d.opt_f64_field("ttlb_p50_us", ttlb_p50);
                        d.opt_f64_field("ttlb_p95_us", ttlb_p95);
                        d.f64_list_field("ttlb_sk_v", &ttlb_sk.0);
                        d.u64_list_field("ttlb_sk_w", &ttlb_sk.1);
                        if self.emit_weighted {
                            d.f64_list_field("ttlb_sk_wf", &ttlb_sk.2);
                            d.f64_field("w_latency_count", acc.w_latency_count);
                            d.f64_field("w_misses", acc.w_misses);
                            d.f64_field("w_origin_5xx", acc.w_origin_5xx);
                            d.f64_field("w_origin_bytes", acc.w_origin_bytes);
                            d.f64_field("w_origin_bytes_count", acc.w_origin_bytes_count);
                            d.f64_field("w_overhead_count", acc.w_overhead_count);
                            d.f64_field("w_passes", acc.w_passes);
                            d.f64_field("w_requests", acc.w_requests);
                            d.f64_field("w_status_count", acc.w_status_count);
                            d.f64_field("w_ttlb_count", acc.w_ttlb_count);
                        }
                        d.end_row();
                    }
                    row_count += 1;
                    min_ms = min_ms.min(*bkt_ms);
                    max_ms = max_ms.max(*bkt_ms);
                }
            }
            if let Some(d) = dw {
                if let Some(res) = finalize_derived_output_weighted(
                    "origin_summary",
                    d,
                    rb,
                    row_count,
                    min_ms,
                    max_ms,
                    None,
                    zstd_level,
                    self.emit_weighted,
                )? {
                    outputs.push(res);
                }
            }
        }
        origin_sums.clear();

        // 3. origin.dimension_rows
        if let Some(out) = json_out.as_deref_mut() {
            out.extend_from_slice(b"],\"dimension_rows\":[");
        }
        let mut origin_dims: Vec<(OriginDimKey, OriginAcc)> =
            self.origin_dims.into_iter().collect();
        origin_dims.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        {
            let uuid_opt = derived_uuids.get("origin_dimensions").copied();
            let mut rb = Vec::new();
            let mut dw = uuid_opt.map(|_| DigestWriter::new());
            let mut row_count: usize = 0;
            let mut min_ms: i64 = i64::MAX;
            let mut max_ms: i64 = i64::MIN;
            let origin_sem_ver_u8 =
                u8::try_from(origin_sem_ver).map_err(|_| "semantic_version_overflow")?;
            for (i, ((bkt_ms, dim, val), acc)) in origin_dims.iter().enumerate() {
                let bkt_iso = format_bucket_iso(*bkt_ms);
                let cap = origin_captured.get(bkt_ms).copied().unwrap_or(u32::MAX);
                let [p50, p95, p99] = percentiles_into(&acc.latencies, [0.50, 0.95, 0.99]);
                let sk = if self.emit_weighted {
                    sketch_weighted(self.cfg, &acc.latencies, &acc.latency_weights)
                } else {
                    let s = sketch(self.cfg, &acc.latencies);
                    (s.0, s.1, Vec::new())
                };
                if let Some(out) = json_out.as_deref_mut() {
                    if i > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(b"{\"bucket_start\":");
                    write_json_str(out, &bkt_iso);
                    out.extend_from_slice(b",\"capture_v1\":");
                    out.extend_from_slice(format_u64_stack(cap as u64, &mut nbuf));
                    out.extend_from_slice(b",\"dimension\":");
                    write_json_str(out, dim);
                    out.extend_from_slice(b",\"value\":");
                    write_json_str(out, val);
                    out.extend_from_slice(b",\"requests\":");
                    out.extend_from_slice(format_u64_stack(acc.requests, &mut nbuf));
                    out.extend_from_slice(b",\"origin_5xx\":");
                    out.extend_from_slice(format_u64_stack(acc.origin_5xx, &mut nbuf));
                    out.extend_from_slice(b",\"origin_bytes\":");
                    out.extend_from_slice(acc.origin_bytes.to_string().as_bytes());
                    out.extend_from_slice(b",\"latency_count\":");
                    out.extend_from_slice(format_u64_stack(acc.latencies.len() as u64, &mut nbuf));
                    out.extend_from_slice(b",\"latency_p50_us\":");
                    write_opt_float(out, p50);
                    out.extend_from_slice(b",\"latency_p95_us\":");
                    write_opt_float(out, p95);
                    out.extend_from_slice(b",\"latency_p99_us\":");
                    write_opt_float(out, p99);
                    out.extend_from_slice(b",\"latency_sk_v\":");
                    write_f64_list(out, &sk.0);
                    out.extend_from_slice(b",\"latency_sk_w\":");
                    write_u64_list(out, &sk.1, &mut nbuf);
                    out.extend_from_slice(b",\"semantic_version\":");
                    out.extend_from_slice(format_u64_stack(origin_sem_ver as u64, &mut nbuf));
                    if self.emit_weighted {
                        out.extend_from_slice(b",\"w_requests\":");
                        write_pydantic_float(out, acc.w_requests);
                        out.extend_from_slice(b",\"w_origin_5xx\":");
                        write_pydantic_float(out, acc.w_origin_5xx);
                        out.extend_from_slice(b",\"w_origin_bytes\":");
                        write_pydantic_float(out, acc.w_origin_bytes);
                        out.extend_from_slice(b",\"w_latency_count\":");
                        write_pydantic_float(out, acc.w_latency_count);
                        out.extend_from_slice(b",\"latency_sk_wf\":");
                        write_f64_list(out, &sk.2);
                    }
                    out.push(b'}');
                }
                if let Some(ref uuid_rb) = uuid_opt {
                    let origin_bytes_u64 =
                        u64::try_from(acc.origin_bytes).map_err(|_| "origin_bytes_overflow")?;
                    write_str(&mut rb, service_id);
                    write_rb_dt_s(&mut rb, *bkt_ms)?;
                    rb.extend_from_slice(&cap.to_le_bytes());
                    write_str(&mut rb, dim);
                    write_str(&mut rb, val);
                    rb.extend_from_slice(&acc.requests.to_le_bytes());
                    rb.extend_from_slice(&acc.origin_5xx.to_le_bytes());
                    rb.extend_from_slice(&origin_bytes_u64.to_le_bytes());
                    rb.extend_from_slice(&(acc.latencies.len() as u64).to_le_bytes());
                    write_rb_opt_f64(&mut rb, p50)?;
                    write_rb_opt_f64(&mut rb, p95)?;
                    write_rb_opt_f64(&mut rb, p99)?;
                    write_rb_arr_f64(&mut rb, &sk.0)?;
                    write_rb_arr_u32(&mut rb, &sk.1)?;
                    rb.push(origin_sem_ver_u8);
                    if self.emit_weighted {
                        write_rb_f64(&mut rb, acc.w_requests)?;
                        write_rb_f64(&mut rb, acc.w_origin_5xx)?;
                        write_rb_f64(&mut rb, acc.w_origin_bytes)?;
                        write_rb_f64(&mut rb, acc.w_latency_count)?;
                        write_rb_arr_f64(&mut rb, &sk.2)?;
                    }
                    rb.extend_from_slice(uuid_rb);
                    rb.push(2u8);

                    if let Some(ref mut d) = dw {
                        d.begin_row();
                        d.str_field("bucket_start", &bkt_iso);
                        d.u64_field("capture_v1", cap as u64);
                        d.str_field("dimension", dim);
                        d.u64_field("latency_count", acc.latencies.len() as u64);
                        d.opt_f64_field("latency_p50_us", p50);
                        d.opt_f64_field("latency_p95_us", p95);
                        d.opt_f64_field("latency_p99_us", p99);
                        d.f64_list_field("latency_sk_v", &sk.0);
                        d.u64_list_field("latency_sk_w", &sk.1);
                        if self.emit_weighted {
                            d.f64_list_field("latency_sk_wf", &sk.2);
                        }
                        d.u64_field("origin_5xx", acc.origin_5xx);
                        d.u64_field("origin_bytes", origin_bytes_u64);
                        d.u64_field("requests", acc.requests);
                        d.u64_field("semantic_version", origin_sem_ver as u64);
                        d.str_field("value", val);
                        if self.emit_weighted {
                            d.f64_field("w_latency_count", acc.w_latency_count);
                            d.f64_field("w_origin_5xx", acc.w_origin_5xx);
                            d.f64_field("w_origin_bytes", acc.w_origin_bytes);
                            d.f64_field("w_requests", acc.w_requests);
                        }
                        d.end_row();
                    }
                    row_count += 1;
                    min_ms = min_ms.min(*bkt_ms);
                    max_ms = max_ms.max(*bkt_ms);
                }
            }
            if let Some(d) = dw {
                if let Some(res) = finalize_derived_output_weighted(
                    "origin_dimensions",
                    d,
                    rb,
                    row_count,
                    min_ms,
                    max_ms,
                    None,
                    zstd_level,
                    self.emit_weighted,
                )? {
                    outputs.push(res);
                }
            }
        }

        // 4. performance.dimension_rows
        if let Some(out) = json_out.as_deref_mut() {
            out.extend_from_slice(b"]},\"performance\":{\"dimension_rows\":[");
        }
        let mut perf_dims: Vec<(PerfDimKey, PerfDimAcc)> = self.perf_dims.into_iter().collect();
        perf_dims.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        {
            let uuid_opt = derived_uuids.get("performance_dimensions").copied();
            let mut rb = Vec::new();
            let mut dw = uuid_opt.map(|_| DigestWriter::new());
            let mut row_count: usize = 0;
            let mut min_ms: i64 = i64::MAX;
            let mut max_ms: i64 = i64::MIN;
            let perf_dims_ver = if self.emit_weighted {
                self.cfg.perf_dims_sem_ver.max(3)
            } else {
                self.cfg.perf_dims_sem_ver
            };
            let perf_dims_ver_u8 =
                u8::try_from(perf_dims_ver).map_err(|_| "semantic_version_overflow")?;
            for (i, ((bkt_ms, dim, val), acc)) in perf_dims.iter().enumerate() {
                let bkt_iso = format_bucket_iso(*bkt_ms);
                let [p50, p95, p99] = percentiles_into(&acc.latencies, [0.50, 0.95, 0.99]);
                let sk = if self.emit_weighted {
                    sketch_weighted(self.cfg, &acc.latencies, &acc.latency_weights)
                } else {
                    let s = sketch(self.cfg, &acc.latencies);
                    (s.0, s.1, Vec::new())
                };
                let (sum_opt, min_opt, max_opt) = if acc.latencies.is_empty() {
                    (None, None, None)
                } else {
                    let mut sum = 0.0;
                    let mut mn = f64::INFINITY;
                    let mut mx = f64::NEG_INFINITY;
                    for &v in &acc.latencies {
                        sum += v;
                        if v < mn {
                            mn = v;
                        }
                        if v > mx {
                            mx = v;
                        }
                    }
                    (Some(sum), Some(mn), Some(mx))
                };
                if let Some(out) = json_out.as_deref_mut() {
                    if i > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(b"{\"bucket_start\":");
                    write_json_str(out, &bkt_iso);
                    out.extend_from_slice(b",\"dimension\":");
                    write_json_str(out, dim);
                    out.extend_from_slice(b",\"value\":");
                    write_json_str(out, val);
                    out.extend_from_slice(b",\"requests\":");
                    out.extend_from_slice(format_u64_stack(acc.requests, &mut nbuf));
                    out.extend_from_slice(b",\"latency_count\":");
                    out.extend_from_slice(format_u64_stack(acc.latencies.len() as u64, &mut nbuf));
                    out.extend_from_slice(b",\"latency_sum_ms\":");
                    write_opt_float(out, sum_opt);
                    out.extend_from_slice(b",\"latency_p50_ms\":");
                    write_opt_float(out, p50);
                    out.extend_from_slice(b",\"latency_p95_ms\":");
                    write_opt_float(out, p95);
                    out.extend_from_slice(b",\"latency_p99_ms\":");
                    write_opt_float(out, p99);
                    out.extend_from_slice(b",\"latency_min_us\":");
                    write_opt_float(out, min_opt);
                    out.extend_from_slice(b",\"latency_max_us\":");
                    write_opt_float(out, max_opt);
                    out.extend_from_slice(b",\"latency_sk_v\":");
                    write_f64_list(out, &sk.0);
                    out.extend_from_slice(b",\"latency_sk_w\":");
                    write_u64_list(out, &sk.1, &mut nbuf);
                    out.extend_from_slice(b",\"semantic_version\":");
                    out.extend_from_slice(format_u64_stack(perf_dims_ver as u64, &mut nbuf));
                    if self.emit_weighted {
                        out.extend_from_slice(b",\"w_requests\":");
                        write_pydantic_float(out, acc.w_requests);
                        out.extend_from_slice(b",\"w_latency_count\":");
                        write_pydantic_float(out, acc.w_latency_count);
                        out.extend_from_slice(b",\"w_latency_sum_ms\":");
                        write_pydantic_float(out, acc.w_latency_sum_ms);
                        out.extend_from_slice(b",\"latency_sk_wf\":");
                        write_f64_list(out, &sk.2);
                    }
                    out.push(b'}');
                }
                if let Some(ref uuid_rb) = uuid_opt {
                    write_str(&mut rb, service_id);
                    write_rb_dt_s(&mut rb, *bkt_ms)?;
                    write_str(&mut rb, dim);
                    write_str(&mut rb, val);
                    rb.extend_from_slice(&acc.requests.to_le_bytes());
                    rb.extend_from_slice(&(acc.latencies.len() as u64).to_le_bytes());
                    write_rb_opt_f64(&mut rb, sum_opt)?;
                    write_rb_opt_f64(&mut rb, p50)?;
                    write_rb_opt_f64(&mut rb, p95)?;
                    write_rb_opt_f64(&mut rb, p99)?;
                    write_rb_opt_f64(&mut rb, min_opt)?;
                    write_rb_opt_f64(&mut rb, max_opt)?;
                    write_rb_arr_f64(&mut rb, &sk.0)?;
                    write_rb_arr_u32(&mut rb, &sk.1)?;
                    rb.push(perf_dims_ver_u8);
                    if self.emit_weighted {
                        write_rb_f64(&mut rb, acc.w_requests)?;
                        write_rb_f64(&mut rb, acc.w_latency_count)?;
                        write_rb_f64(&mut rb, acc.w_latency_sum_ms)?;
                        write_rb_arr_f64(&mut rb, &sk.2)?;
                    }
                    rb.extend_from_slice(uuid_rb);
                    rb.push(2u8);

                    if let Some(ref mut d) = dw {
                        d.begin_row();
                        d.str_field("bucket_start", &bkt_iso);
                        d.str_field("dimension", dim);
                        d.u64_field("latency_count", acc.latencies.len() as u64);
                        d.opt_f64_field("latency_max_us", max_opt);
                        d.opt_f64_field("latency_min_us", min_opt);
                        d.opt_f64_field("latency_p50_ms", p50);
                        d.opt_f64_field("latency_p95_ms", p95);
                        d.opt_f64_field("latency_p99_ms", p99);
                        d.f64_list_field("latency_sk_v", &sk.0);
                        d.u64_list_field("latency_sk_w", &sk.1);
                        if self.emit_weighted {
                            d.f64_list_field("latency_sk_wf", &sk.2);
                        }
                        d.opt_f64_field("latency_sum_ms", sum_opt);
                        d.u64_field("requests", acc.requests);
                        d.u64_field("semantic_version", perf_dims_ver as u64);
                        d.str_field("value", val);
                        if self.emit_weighted {
                            d.f64_field("w_latency_count", acc.w_latency_count);
                            d.f64_field("w_latency_sum_ms", acc.w_latency_sum_ms);
                            d.f64_field("w_requests", acc.w_requests);
                        }
                        d.end_row();
                    }
                    row_count += 1;
                    min_ms = min_ms.min(*bkt_ms);
                    max_ms = max_ms.max(*bkt_ms);
                }
            }
            if let Some(d) = dw {
                if let Some(res) = finalize_derived_output_weighted(
                    "performance_dimensions",
                    d,
                    rb,
                    row_count,
                    min_ms,
                    max_ms,
                    None,
                    zstd_level,
                    self.emit_weighted,
                )? {
                    outputs.push(res);
                }
            }
        }

        // 5. performance.summary_rows
        if let Some(out) = json_out.as_deref_mut() {
            out.extend_from_slice(b"],\"summary_rows\":[");
        }
        let mut perf_sums: Vec<(i64, WaterfallSums)> = self
            .perf_waterfalls
            .into_iter()
            .filter(|(_, s)| {
                s.count > 0 || (s.ttl_lt_60s + s.ttl_1m_1h + s.ttl_1h_1d + s.ttl_gt_1d) > 0
            })
            .collect();
        perf_sums.sort_unstable_by_key(|(bkt, _)| *bkt);
        {
            let uuid_opt = derived_uuids.get("performance_summary").copied();
            let mut rb = Vec::new();
            let mut dw = uuid_opt.map(|_| DigestWriter::new());
            let mut row_count: usize = 0;
            let mut min_ms: i64 = i64::MAX;
            let mut max_ms: i64 = i64::MIN;
            let wf_ver = if self.emit_weighted {
                self.cfg.perf_waterfall_sem_ver.max(4)
            } else {
                self.cfg.perf_waterfall_sem_ver
            };
            let ttl_ver = if self.emit_weighted {
                self.cfg.perf_ttl_sem_ver.max(2)
            } else {
                self.cfg.perf_ttl_sem_ver
            };
            let wf_ver_u8 = u8::try_from(wf_ver).map_err(|_| "semantic_version_overflow")?;
            let ttl_ver_u8 = u8::try_from(ttl_ver).map_err(|_| "semantic_version_overflow")?;
            for (i, (bkt_ms, s)) in perf_sums.iter().enumerate() {
                let bkt_iso = format_bucket_iso(*bkt_ms);
                if let Some(out) = json_out.as_deref_mut() {
                    if i > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(b"{\"bucket_start\":");
                    write_json_str(out, &bkt_iso);
                    out.extend_from_slice(b",\"component_count\":");
                    out.extend_from_slice(format_u64_stack(s.count, &mut nbuf));
                    out.extend_from_slice(b",\"first_byte_count\":");
                    out.extend_from_slice(format_u64_stack(s.first_byte_count, &mut nbuf));
                    out.extend_from_slice(b",\"last_byte_count\":");
                    out.extend_from_slice(format_u64_stack(s.last_byte_count, &mut nbuf));
                    out.extend_from_slice(b",\"semantic_version\":");
                    out.extend_from_slice(format_u64_stack(wf_ver as u64, &mut nbuf));
                    out.extend_from_slice(b",\"edge_processing_sum_ms\":");
                    write_pydantic_float(out, s.edge_processing);
                    out.extend_from_slice(b",\"origin_wait_sum_ms\":");
                    write_pydantic_float(out, s.origin_wait);
                    out.extend_from_slice(b",\"origin_download_sum_ms\":");
                    write_pydantic_float(out, s.origin_download);
                    out.extend_from_slice(b",\"client_download_sum_ms\":");
                    write_pydantic_float(out, s.client_download);
                    out.extend_from_slice(b",\"ttl_lt_60s\":");
                    out.extend_from_slice(format_u64_stack(s.ttl_lt_60s, &mut nbuf));
                    out.extend_from_slice(b",\"ttl_1m_1h\":");
                    out.extend_from_slice(format_u64_stack(s.ttl_1m_1h, &mut nbuf));
                    out.extend_from_slice(b",\"ttl_1h_1d\":");
                    out.extend_from_slice(format_u64_stack(s.ttl_1h_1d, &mut nbuf));
                    out.extend_from_slice(b",\"ttl_gt_1d\":");
                    out.extend_from_slice(format_u64_stack(s.ttl_gt_1d, &mut nbuf));
                    out.extend_from_slice(b",\"ttl_semantic_version\":");
                    out.extend_from_slice(format_u64_stack(ttl_ver as u64, &mut nbuf));
                    if self.emit_weighted {
                        out.extend_from_slice(b",\"w_component_count\":");
                        write_pydantic_float(out, s.w_count);
                        out.extend_from_slice(b",\"w_first_byte_count\":");
                        write_pydantic_float(out, s.w_first_byte_count);
                        out.extend_from_slice(b",\"w_last_byte_count\":");
                        write_pydantic_float(out, s.w_last_byte_count);
                        out.extend_from_slice(b",\"w_edge_processing_sum_ms\":");
                        write_pydantic_float(out, s.w_edge_processing);
                        out.extend_from_slice(b",\"w_origin_wait_sum_ms\":");
                        write_pydantic_float(out, s.w_origin_wait);
                        out.extend_from_slice(b",\"w_origin_download_sum_ms\":");
                        write_pydantic_float(out, s.w_origin_download);
                        out.extend_from_slice(b",\"w_client_download_sum_ms\":");
                        write_pydantic_float(out, s.w_client_download);
                        out.extend_from_slice(b",\"w_ttl_lt_60s\":");
                        write_pydantic_float(out, s.w_ttl_lt_60s);
                        out.extend_from_slice(b",\"w_ttl_1m_1h\":");
                        write_pydantic_float(out, s.w_ttl_1m_1h);
                        out.extend_from_slice(b",\"w_ttl_1h_1d\":");
                        write_pydantic_float(out, s.w_ttl_1h_1d);
                        out.extend_from_slice(b",\"w_ttl_gt_1d\":");
                        write_pydantic_float(out, s.w_ttl_gt_1d);
                    }
                    out.push(b'}');
                }
                if let Some(ref uuid_rb) = uuid_opt {
                    write_str(&mut rb, service_id);
                    write_rb_dt_s(&mut rb, *bkt_ms)?;
                    rb.extend_from_slice(&s.count.to_le_bytes());
                    rb.extend_from_slice(&s.first_byte_count.to_le_bytes());
                    rb.extend_from_slice(&s.last_byte_count.to_le_bytes());
                    rb.push(wf_ver_u8);
                    write_rb_f64(&mut rb, s.edge_processing)?;
                    write_rb_f64(&mut rb, s.origin_wait)?;
                    write_rb_f64(&mut rb, s.origin_download)?;
                    write_rb_f64(&mut rb, s.client_download)?;
                    rb.extend_from_slice(&s.ttl_lt_60s.to_le_bytes());
                    rb.extend_from_slice(&s.ttl_1m_1h.to_le_bytes());
                    rb.extend_from_slice(&s.ttl_1h_1d.to_le_bytes());
                    rb.extend_from_slice(&s.ttl_gt_1d.to_le_bytes());
                    rb.push(ttl_ver_u8);
                    if self.emit_weighted {
                        write_rb_f64(&mut rb, s.w_count)?;
                        write_rb_f64(&mut rb, s.w_first_byte_count)?;
                        write_rb_f64(&mut rb, s.w_last_byte_count)?;
                        write_rb_f64(&mut rb, s.w_edge_processing)?;
                        write_rb_f64(&mut rb, s.w_origin_wait)?;
                        write_rb_f64(&mut rb, s.w_origin_download)?;
                        write_rb_f64(&mut rb, s.w_client_download)?;
                        write_rb_f64(&mut rb, s.w_ttl_lt_60s)?;
                        write_rb_f64(&mut rb, s.w_ttl_1m_1h)?;
                        write_rb_f64(&mut rb, s.w_ttl_1h_1d)?;
                        write_rb_f64(&mut rb, s.w_ttl_gt_1d)?;
                    }
                    rb.extend_from_slice(uuid_rb);
                    rb.push(2u8);

                    if let Some(ref mut d) = dw {
                        d.begin_row();
                        d.str_field("bucket_start", &bkt_iso);
                        d.f64_field("client_download_sum_ms", s.client_download);
                        d.u64_field("component_count", s.count);
                        d.f64_field("edge_processing_sum_ms", s.edge_processing);
                        d.u64_field("first_byte_count", s.first_byte_count);
                        d.u64_field("last_byte_count", s.last_byte_count);
                        d.f64_field("origin_download_sum_ms", s.origin_download);
                        d.f64_field("origin_wait_sum_ms", s.origin_wait);
                        d.u64_field("semantic_version", wf_ver as u64);
                        d.u64_field("ttl_1h_1d", s.ttl_1h_1d);
                        d.u64_field("ttl_1m_1h", s.ttl_1m_1h);
                        d.u64_field("ttl_gt_1d", s.ttl_gt_1d);
                        d.u64_field("ttl_lt_60s", s.ttl_lt_60s);
                        d.u64_field("ttl_semantic_version", ttl_ver as u64);
                        if self.emit_weighted {
                            d.f64_field("w_client_download_sum_ms", s.w_client_download);
                            d.f64_field("w_component_count", s.w_count);
                            d.f64_field("w_edge_processing_sum_ms", s.w_edge_processing);
                            d.f64_field("w_first_byte_count", s.w_first_byte_count);
                            d.f64_field("w_last_byte_count", s.w_last_byte_count);
                            d.f64_field("w_origin_download_sum_ms", s.w_origin_download);
                            d.f64_field("w_origin_wait_sum_ms", s.w_origin_wait);
                            d.f64_field("w_ttl_1h_1d", s.w_ttl_1h_1d);
                            d.f64_field("w_ttl_1m_1h", s.w_ttl_1m_1h);
                            d.f64_field("w_ttl_gt_1d", s.w_ttl_gt_1d);
                            d.f64_field("w_ttl_lt_60s", s.w_ttl_lt_60s);
                        }
                        d.end_row();
                    }
                    row_count += 1;
                    min_ms = min_ms.min(*bkt_ms);
                    max_ms = max_ms.max(*bkt_ms);
                }
            }
            if let Some(d) = dw {
                if let Some(res) = finalize_derived_output_weighted(
                    "performance_summary",
                    d,
                    rb,
                    row_count,
                    min_ms,
                    max_ms,
                    None,
                    zstd_level,
                    self.emit_weighted,
                )? {
                    outputs.push(res);
                }
            }
        }

        // 6. performance.scatter_rows
        if let Some(out) = json_out.as_deref_mut() {
            out.extend_from_slice(b"],\"scatter_rows\":[");
        }
        let scatter = self.perf_scatter.into_sorted_vec();
        {
            let uuid_opt = derived_uuids.get("performance_scatter").copied();
            let mut rb = Vec::new();
            let mut dw = uuid_opt.map(|_| DigestWriter::new());
            let mut row_count: usize = 0;
            let mut min_ms: i64 = i64::MAX;
            let mut max_ms: i64 = i64::MIN;
            let scatter_ver_u8 = u8::try_from(self.cfg.perf_scatter_sem_ver)
                .map_err(|_| "semantic_version_overflow")?;
            for (i, entry) in scatter.iter().enumerate() {
                let bkt_iso = format_bucket_iso(entry.bkt_ms);
                if let Some(out) = json_out.as_deref_mut() {
                    if i > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(b"{\"bucket_start\":");
                    write_json_str(out, &bkt_iso);
                    out.extend_from_slice(b",\"sample_key\":");
                    out.extend_from_slice(format_u64_stack(entry.sample_key, &mut nbuf));
                    out.extend_from_slice(b",\"origin_ms\":");
                    write_pydantic_float(out, entry.origin_ms);
                    out.extend_from_slice(b",\"edge_ms\":");
                    write_pydantic_float(out, entry.edge_ms);
                    out.extend_from_slice(b",\"cache\":");
                    write_json_str(out, &entry.cache);
                    out.extend_from_slice(b",\"semantic_version\":");
                    out.extend_from_slice(format_u64_stack(
                        self.cfg.perf_scatter_sem_ver as u64,
                        &mut nbuf,
                    ));
                    out.push(b'}');
                }
                if let Some(ref uuid_rb) = uuid_opt {
                    write_str(&mut rb, service_id);
                    write_rb_dt_s(&mut rb, entry.bkt_ms)?;
                    rb.extend_from_slice(&entry.sample_key.to_le_bytes());
                    write_rb_f64(&mut rb, entry.origin_ms)?;
                    write_rb_f64(&mut rb, entry.edge_ms)?;
                    write_str(&mut rb, &entry.cache);
                    rb.push(scatter_ver_u8);
                    rb.extend_from_slice(uuid_rb);
                    rb.push(2u8);

                    if let Some(ref mut d) = dw {
                        d.begin_row();
                        d.str_field("bucket_start", &bkt_iso);
                        d.str_field("cache", &entry.cache);
                        d.f64_field("edge_ms", entry.edge_ms);
                        d.f64_field("origin_ms", entry.origin_ms);
                        d.u64_field("sample_key", entry.sample_key);
                        d.u64_field("semantic_version", self.cfg.perf_scatter_sem_ver as u64);
                        d.end_row();
                    }
                    row_count += 1;
                    min_ms = min_ms.min(entry.bkt_ms);
                    max_ms = max_ms.max(entry.bkt_ms);
                }
            }
            if let Some(d) = dw {
                if let Some(res) = finalize_derived_output(
                    "performance_scatter",
                    d,
                    rb,
                    row_count,
                    min_ms,
                    max_ms,
                    None,
                    zstd_level,
                )? {
                    outputs.push(res);
                }
            }
        }

        // 7. security.dimension_rows
        if let Some(out) = json_out.as_deref_mut() {
            out.extend_from_slice(b"]},\"security\":{\"dimension_rows\":[");
        }
        let mut sec_dims: Vec<((i64, String), SecurityAcc)> = self.sec_dims.into_iter().collect();
        sec_dims.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        {
            let uuid_opt = derived_uuids.get("security_dimensions").copied();
            let mut rb = Vec::new();
            let mut dw = uuid_opt.map(|_| DigestWriter::new());
            let mut row_count: usize = 0;
            let mut min_ms: i64 = i64::MAX;
            let mut max_ms: i64 = i64::MIN;
            for (i, ((bkt_ms, bot), acc)) in sec_dims.iter().enumerate() {
                let bkt_iso = format_bucket_iso(*bkt_ms);
                if let Some(out) = json_out.as_deref_mut() {
                    if i > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(b"{\"bucket_start\":");
                    write_json_str(out, &bkt_iso);
                    out.extend_from_slice(b",\"dimension\":\"ngwaf_bot\",\"value\":");
                    write_json_str(out, bot);
                    out.extend_from_slice(b",\"requests\":");
                    out.extend_from_slice(format_u64_stack(acc.requests, &mut nbuf));
                    out.extend_from_slice(b",\"wellknown_bot_name\":");
                    write_json_str(out, &acc.wellknown_bot_name);
                    out.extend_from_slice(b",\"bot_category\":");
                    write_json_str(out, &acc.bot_category);
                    out.extend_from_slice(b",\"verified_count\":");
                    out.extend_from_slice(format_u64_stack(acc.verified_count, &mut nbuf));
                    out.extend_from_slice(b",\"impersonator_count\":");
                    out.extend_from_slice(format_u64_stack(acc.impersonator_count, &mut nbuf));
                    out.extend_from_slice(b",\"unverified_count\":");
                    out.extend_from_slice(format_u64_stack(acc.unverified_count, &mut nbuf));
                    if self.emit_weighted {
                        out.extend_from_slice(b",\"w_requests\":");
                        write_pydantic_float(out, acc.w_requests);
                        out.extend_from_slice(b",\"w_verified_count\":");
                        write_pydantic_float(out, acc.w_verified_count);
                        out.extend_from_slice(b",\"w_impersonator_count\":");
                        write_pydantic_float(out, acc.w_impersonator_count);
                        out.extend_from_slice(b",\"w_unverified_count\":");
                        write_pydantic_float(out, acc.w_unverified_count);
                    }
                    out.push(b'}');
                }
                if let Some(ref uuid_rb) = uuid_opt {
                    write_str(&mut rb, service_id);
                    write_rb_dt_s(&mut rb, *bkt_ms)?;
                    write_str(&mut rb, "ngwaf_bot");
                    write_str(&mut rb, bot);
                    rb.extend_from_slice(&acc.requests.to_le_bytes());
                    write_str(&mut rb, &acc.wellknown_bot_name);
                    write_str(&mut rb, &acc.bot_category);
                    rb.extend_from_slice(&acc.verified_count.to_le_bytes());
                    rb.extend_from_slice(&acc.impersonator_count.to_le_bytes());
                    rb.extend_from_slice(&acc.unverified_count.to_le_bytes());
                    if self.emit_weighted {
                        write_rb_f64(&mut rb, acc.w_requests)?;
                        write_rb_f64(&mut rb, acc.w_verified_count)?;
                        write_rb_f64(&mut rb, acc.w_impersonator_count)?;
                        write_rb_f64(&mut rb, acc.w_unverified_count)?;
                    }
                    rb.extend_from_slice(uuid_rb);
                    rb.push(2u8);

                    if let Some(ref mut d) = dw {
                        d.begin_row();
                        d.str_field("bot_category", &acc.bot_category);
                        d.str_field("bucket_start", &bkt_iso);
                        d.str_field("dimension", "ngwaf_bot");
                        d.u64_field("impersonator_count", acc.impersonator_count);
                        d.u64_field("requests", acc.requests);
                        d.u64_field("unverified_count", acc.unverified_count);
                        d.str_field("value", bot);
                        d.u64_field("verified_count", acc.verified_count);
                        if self.emit_weighted {
                            d.f64_field("w_impersonator_count", acc.w_impersonator_count);
                            d.f64_field("w_requests", acc.w_requests);
                            d.f64_field("w_unverified_count", acc.w_unverified_count);
                            d.f64_field("w_verified_count", acc.w_verified_count);
                        }
                        d.str_field("wellknown_bot_name", &acc.wellknown_bot_name);
                        d.end_row();
                    }
                    row_count += 1;
                    min_ms = min_ms.min(*bkt_ms);
                    max_ms = max_ms.max(*bkt_ms);
                }
            }
            if let Some(d) = dw {
                if let Some(res) = finalize_derived_output_weighted(
                    "security_dimensions",
                    d,
                    rb,
                    row_count,
                    min_ms,
                    max_ms,
                    None,
                    zstd_level,
                    self.emit_weighted,
                )? {
                    outputs.push(res);
                }
            }
        }

        // 8. network.dimension_rows (v7 18-col layout, v8 43-col layout, or v10 weighted 65-col layout)
        if let Some(out) = json_out.as_deref_mut() {
            out.extend_from_slice(b"]},\"network\":{\"dimension_rows\":[");
        }
        let mut net_dims: Vec<(NetDimKey, NetworkAcc)> = self.net_dims.into_iter().collect();
        net_dims.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let net_sem_ver = if self.emit_weighted {
            NETWORK_DIMENSIONS_WEIGHTED_SEMANTIC_VERSION
        } else {
            NETWORK_DIMENSIONS_V2_SEMANTIC_VERSION
        };
        {
            let uuid_opt = derived_uuids.get("network_dimensions").copied();
            let mut rb = Vec::new();
            let mut dw = uuid_opt.map(|_| DigestWriter::new());
            let mut row_count: usize = 0;
            let mut min_ms: i64 = i64::MAX;
            let mut max_ms: i64 = i64::MIN;
            for (i, ((bkt_ms, dim, val, c_speed), acc)) in net_dims.iter().enumerate() {
                let bkt_iso = format_bucket_iso(*bkt_ms);
                let [rtt_p50, rtt_p95, rtt_p99] =
                    percentiles_into(&acc.tcp_rtts, [0.50, 0.95, 0.99]);
                let [ttfb_p50, ttfb_p95] = percentiles_into(&acc.ttfbs, [0.50, 0.95]);
                let rtt_sum_opt = if acc.tcp_rtts.is_empty() {
                    None
                } else {
                    Some(acc.tcp_rtts.iter().sum::<f64>())
                };
                let ploss_sum_opt = (acc.ploss_count > 0).then_some(acc.ploss_sum);
                let (rtt_sk, ttfb_sk, rtt_min_sk, rtt_cong_sk, rtt_var_sk, tp_sk) = if self
                    .network_v2
                {
                    if self.emit_weighted {
                        (
                            sketch_weighted(self.cfg, &acc.tcp_rtts, &acc.tcp_rtt_weights),
                            sketch_weighted(self.cfg, &acc.ttfbs, &acc.ttfb_weights),
                            sketch_weighted(self.cfg, &acc.rtt_mins, &acc.rtt_min_weights),
                            sketch_weighted(self.cfg, &acc.rtt_congs, &acc.rtt_cong_weights),
                            sketch_weighted(self.cfg, &acc.rtt_vars, &acc.rtt_var_weights),
                            sketch_weighted(self.cfg, &acc.throughputs, &acc.throughput_weights),
                        )
                    } else {
                        let r = sketch(self.cfg, &acc.tcp_rtts);
                        let tf = sketch(self.cfg, &acc.ttfbs);
                        let rm = sketch(self.cfg, &acc.rtt_mins);
                        let rc = sketch(self.cfg, &acc.rtt_congs);
                        let rv = sketch(self.cfg, &acc.rtt_vars);
                        let tp = sketch(self.cfg, &acc.throughputs);
                        (
                            (r.0, r.1, Vec::new()),
                            (tf.0, tf.1, Vec::new()),
                            (rm.0, rm.1, Vec::new()),
                            (rc.0, rc.1, Vec::new()),
                            (rv.0, rv.1, Vec::new()),
                            (tp.0, tp.1, Vec::new()),
                        )
                    }
                } else {
                    (
                        (Vec::new(), Vec::new(), Vec::new()),
                        (Vec::new(), Vec::new(), Vec::new()),
                        (Vec::new(), Vec::new(), Vec::new()),
                        (Vec::new(), Vec::new(), Vec::new()),
                        (Vec::new(), Vec::new(), Vec::new()),
                        (Vec::new(), Vec::new(), Vec::new()),
                    )
                };
                if let Some(out) = json_out.as_deref_mut() {
                    if i > 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(b"{\"bucket_start\":");
                    write_json_str(out, &bkt_iso);
                    out.extend_from_slice(b",\"dimension\":");
                    write_json_str(out, dim);
                    out.extend_from_slice(b",\"value\":");
                    write_json_str(out, val);
                    out.extend_from_slice(b",\"c_speed\":");
                    write_json_str(out, c_speed);
                    out.extend_from_slice(b",\"requests\":");
                    out.extend_from_slice(format_u64_stack(acc.requests, &mut nbuf));
                    out.extend_from_slice(b",\"errors\":");
                    out.extend_from_slice(format_u64_stack(acc.errors, &mut nbuf));
                    out.extend_from_slice(b",\"tcp_rtt_count\":");
                    out.extend_from_slice(format_u64_stack(acc.tcp_rtts.len() as u64, &mut nbuf));
                    out.extend_from_slice(b",\"tcp_rtt_sum\":");
                    write_opt_float(out, rtt_sum_opt);
                    out.extend_from_slice(b",\"tcp_rtt_p50_us\":");
                    write_opt_float(out, rtt_p50);
                    out.extend_from_slice(b",\"tcp_rtt_p95_us\":");
                    write_opt_float(out, rtt_p95);
                    out.extend_from_slice(b",\"tcp_rtt_p99_us\":");
                    write_opt_float(out, rtt_p99);
                    out.extend_from_slice(b",\"ploss_sum\":");
                    write_opt_float(out, ploss_sum_opt);
                    out.extend_from_slice(b",\"ploss_count\":");
                    out.extend_from_slice(format_u64_stack(acc.ploss_count, &mut nbuf));
                    out.extend_from_slice(b",\"ttfb_p50_us\":");
                    write_opt_float(out, ttfb_p50);
                    out.extend_from_slice(b",\"ttfb_p95_us\":");
                    write_opt_float(out, ttfb_p95);
                    if self.network_v2 {
                        out.extend_from_slice(b",\"bytes\":");
                        out.extend_from_slice(format_u64_stack(acc.bytes, &mut nbuf));
                        out.extend_from_slice(b",\"cache_hits\":");
                        out.extend_from_slice(format_u64_stack(acc.cache_hits, &mut nbuf));
                        out.extend_from_slice(b",\"cache_cacheable\":");
                        out.extend_from_slice(format_u64_stack(acc.cache_cacheable, &mut nbuf));
                        out.extend_from_slice(b",\"delivery_rate_sum\":");
                        write_pydantic_float(out, acc.delivery_rate_sum);
                        out.extend_from_slice(b",\"delivery_rate_count\":");
                        out.extend_from_slice(format_u64_stack(acc.delivery_rate_count, &mut nbuf));
                        out.extend_from_slice(b",\"non_tq_count\":");
                        out.extend_from_slice(format_u64_stack(acc.non_tq_count, &mut nbuf));
                        out.extend_from_slice(b",\"retrans_pos_count\":");
                        out.extend_from_slice(format_u64_stack(acc.retrans_pos_count, &mut nbuf));
                        out.extend_from_slice(b",\"retrans_unverified_count\":");
                        out.extend_from_slice(format_u64_stack(
                            acc.retrans_unverified_count,
                            &mut nbuf,
                        ));
                        out.extend_from_slice(b",\"tcp_count\":");
                        out.extend_from_slice(format_u64_stack(acc.tcp_count, &mut nbuf));
                        out.extend_from_slice(b",\"lat\":");
                        write_opt_float(out, acc.lat);
                        out.extend_from_slice(b",\"lon\":");
                        write_opt_float(out, acc.lon);
                        out.extend_from_slice(b",\"ttfb_count\":");
                        out.extend_from_slice(format_u64_stack(acc.ttfbs.len() as u64, &mut nbuf));
                        out.extend_from_slice(b",\"tcp_rtt_sk_v\":");
                        write_f64_list(out, &rtt_sk.0);
                        out.extend_from_slice(b",\"tcp_rtt_sk_w\":");
                        write_u64_list(out, &rtt_sk.1, &mut nbuf);
                        out.extend_from_slice(b",\"ttfb_sk_v\":");
                        write_f64_list(out, &ttfb_sk.0);
                        out.extend_from_slice(b",\"ttfb_sk_w\":");
                        write_u64_list(out, &ttfb_sk.1, &mut nbuf);
                        out.extend_from_slice(b",\"rtt_min_sk_v\":");
                        write_f64_list(out, &rtt_min_sk.0);
                        out.extend_from_slice(b",\"rtt_min_sk_w\":");
                        write_u64_list(out, &rtt_min_sk.1, &mut nbuf);
                        out.extend_from_slice(b",\"rtt_cong_sk_v\":");
                        write_f64_list(out, &rtt_cong_sk.0);
                        out.extend_from_slice(b",\"rtt_cong_sk_w\":");
                        write_u64_list(out, &rtt_cong_sk.1, &mut nbuf);
                        out.extend_from_slice(b",\"rtt_var_sk_v\":");
                        write_f64_list(out, &rtt_var_sk.0);
                        out.extend_from_slice(b",\"rtt_var_sk_w\":");
                        write_u64_list(out, &rtt_var_sk.1, &mut nbuf);
                        out.extend_from_slice(b",\"throughput_sk_v\":");
                        write_f64_list(out, &tp_sk.0);
                        out.extend_from_slice(b",\"throughput_sk_w\":");
                        write_u64_list(out, &tp_sk.1, &mut nbuf);
                        out.extend_from_slice(b",\"semantic_version\":");
                        out.extend_from_slice(format_u64_stack(net_sem_ver as u64, &mut nbuf));
                        if self.emit_weighted {
                            out.extend_from_slice(b",\"w_requests\":");
                            write_pydantic_float(out, acc.w_requests);
                            out.extend_from_slice(b",\"w_errors\":");
                            write_pydantic_float(out, acc.w_errors);
                            out.extend_from_slice(b",\"w_tcp_rtt_count\":");
                            write_pydantic_float(out, acc.w_tcp_rtt_count);
                            out.extend_from_slice(b",\"w_ploss_count\":");
                            write_pydantic_float(out, acc.w_ploss_count);
                            out.extend_from_slice(b",\"w_bytes\":");
                            write_pydantic_float(out, acc.w_bytes);
                            out.extend_from_slice(b",\"w_cache_hits\":");
                            write_pydantic_float(out, acc.w_cache_hits);
                            out.extend_from_slice(b",\"w_cache_cacheable\":");
                            write_pydantic_float(out, acc.w_cache_cacheable);
                            out.extend_from_slice(b",\"w_delivery_rate_sum\":");
                            write_pydantic_float(out, acc.w_delivery_rate_sum);
                            out.extend_from_slice(b",\"w_delivery_rate_count\":");
                            write_pydantic_float(out, acc.w_delivery_rate_count);
                            out.extend_from_slice(b",\"w_non_tq_count\":");
                            write_pydantic_float(out, acc.w_non_tq_count);
                            out.extend_from_slice(b",\"w_retrans_pos_count\":");
                            write_pydantic_float(out, acc.w_retrans_pos_count);
                            out.extend_from_slice(b",\"w_retrans_unverified_count\":");
                            write_pydantic_float(out, acc.w_retrans_unverified_count);
                            out.extend_from_slice(b",\"w_tcp_count\":");
                            write_pydantic_float(out, acc.w_tcp_count);
                            out.extend_from_slice(b",\"w_ttfb_count\":");
                            write_pydantic_float(out, acc.w_ttfb_count);
                            out.extend_from_slice(b",\"w_tcp_rtt_sum\":");
                            write_pydantic_float(out, acc.w_tcp_rtt_sum);
                            out.extend_from_slice(b",\"w_ploss_sum\":");
                            write_pydantic_float(out, acc.w_ploss_sum);
                            out.extend_from_slice(b",\"tcp_rtt_sk_wf\":");
                            write_f64_list(out, &rtt_sk.2);
                            out.extend_from_slice(b",\"ttfb_sk_wf\":");
                            write_f64_list(out, &ttfb_sk.2);
                            out.extend_from_slice(b",\"rtt_min_sk_wf\":");
                            write_f64_list(out, &rtt_min_sk.2);
                            out.extend_from_slice(b",\"rtt_cong_sk_wf\":");
                            write_f64_list(out, &rtt_cong_sk.2);
                            out.extend_from_slice(b",\"rtt_var_sk_wf\":");
                            write_f64_list(out, &rtt_var_sk.2);
                            out.extend_from_slice(b",\"throughput_sk_wf\":");
                            write_f64_list(out, &tp_sk.2);
                        }
                    }
                    out.push(b'}');
                }
                if let Some(ref uuid_rb) = uuid_opt {
                    write_str(&mut rb, service_id);
                    write_rb_dt_s(&mut rb, *bkt_ms)?;
                    write_str(&mut rb, dim);
                    write_str(&mut rb, val);
                    write_str(&mut rb, c_speed);
                    rb.extend_from_slice(&acc.requests.to_le_bytes());
                    rb.extend_from_slice(&acc.errors.to_le_bytes());
                    rb.extend_from_slice(&(acc.tcp_rtts.len() as u64).to_le_bytes());
                    write_rb_opt_f64(&mut rb, rtt_sum_opt)?;
                    write_rb_opt_f64(&mut rb, rtt_p50)?;
                    write_rb_opt_f64(&mut rb, rtt_p95)?;
                    write_rb_opt_f64(&mut rb, rtt_p99)?;
                    write_rb_opt_f64(&mut rb, ploss_sum_opt)?;
                    rb.extend_from_slice(&acc.ploss_count.to_le_bytes());
                    write_rb_opt_f64(&mut rb, ttfb_p50)?;
                    write_rb_opt_f64(&mut rb, ttfb_p95)?;
                    if self.network_v2 {
                        rb.extend_from_slice(&acc.bytes.to_le_bytes());
                        rb.extend_from_slice(&acc.cache_hits.to_le_bytes());
                        rb.extend_from_slice(&acc.cache_cacheable.to_le_bytes());
                        write_rb_f64(&mut rb, acc.delivery_rate_sum)?;
                        rb.extend_from_slice(&acc.delivery_rate_count.to_le_bytes());
                        rb.extend_from_slice(&acc.non_tq_count.to_le_bytes());
                        rb.extend_from_slice(&acc.retrans_pos_count.to_le_bytes());
                        rb.extend_from_slice(&acc.retrans_unverified_count.to_le_bytes());
                        rb.extend_from_slice(&acc.tcp_count.to_le_bytes());
                        write_rb_opt_f64(&mut rb, acc.lat)?;
                        write_rb_opt_f64(&mut rb, acc.lon)?;
                        rb.extend_from_slice(&(acc.ttfbs.len() as u64).to_le_bytes());
                        write_rb_arr_f64(&mut rb, &rtt_sk.0)?;
                        write_rb_arr_u32(&mut rb, &rtt_sk.1)?;
                        write_rb_arr_f64(&mut rb, &ttfb_sk.0)?;
                        write_rb_arr_u32(&mut rb, &ttfb_sk.1)?;
                        write_rb_arr_f64(&mut rb, &rtt_min_sk.0)?;
                        write_rb_arr_u32(&mut rb, &rtt_min_sk.1)?;
                        write_rb_arr_f64(&mut rb, &rtt_cong_sk.0)?;
                        write_rb_arr_u32(&mut rb, &rtt_cong_sk.1)?;
                        write_rb_arr_f64(&mut rb, &rtt_var_sk.0)?;
                        write_rb_arr_u32(&mut rb, &rtt_var_sk.1)?;
                        write_rb_arr_f64(&mut rb, &tp_sk.0)?;
                        write_rb_arr_u32(&mut rb, &tp_sk.1)?;
                        rb.push(net_sem_ver);
                        if self.emit_weighted {
                            write_rb_f64(&mut rb, acc.w_requests)?;
                            write_rb_f64(&mut rb, acc.w_errors)?;
                            write_rb_f64(&mut rb, acc.w_tcp_rtt_count)?;
                            write_rb_f64(&mut rb, acc.w_ploss_count)?;
                            write_rb_f64(&mut rb, acc.w_bytes)?;
                            write_rb_f64(&mut rb, acc.w_cache_hits)?;
                            write_rb_f64(&mut rb, acc.w_cache_cacheable)?;
                            write_rb_f64(&mut rb, acc.w_delivery_rate_sum)?;
                            write_rb_f64(&mut rb, acc.w_delivery_rate_count)?;
                            write_rb_f64(&mut rb, acc.w_non_tq_count)?;
                            write_rb_f64(&mut rb, acc.w_retrans_pos_count)?;
                            write_rb_f64(&mut rb, acc.w_retrans_unverified_count)?;
                            write_rb_f64(&mut rb, acc.w_tcp_count)?;
                            write_rb_f64(&mut rb, acc.w_ttfb_count)?;
                            write_rb_f64(&mut rb, acc.w_tcp_rtt_sum)?;
                            write_rb_f64(&mut rb, acc.w_ploss_sum)?;
                            write_rb_arr_f64(&mut rb, &rtt_sk.2)?;
                            write_rb_arr_f64(&mut rb, &ttfb_sk.2)?;
                            write_rb_arr_f64(&mut rb, &rtt_min_sk.2)?;
                            write_rb_arr_f64(&mut rb, &rtt_cong_sk.2)?;
                            write_rb_arr_f64(&mut rb, &rtt_var_sk.2)?;
                            write_rb_arr_f64(&mut rb, &tp_sk.2)?;
                        }
                    }
                    rb.extend_from_slice(uuid_rb);
                    rb.push(2u8);

                    if let Some(ref mut d) = dw {
                        d.begin_row();
                        if self.network_v2 {
                            d.str_field("bucket_start", &bkt_iso);
                            d.u64_field("bytes", acc.bytes);
                            d.str_field("c_speed", c_speed);
                            d.u64_field("cache_cacheable", acc.cache_cacheable);
                            d.u64_field("cache_hits", acc.cache_hits);
                            d.u64_field("delivery_rate_count", acc.delivery_rate_count);
                            d.f64_field("delivery_rate_sum", acc.delivery_rate_sum);
                            d.str_field("dimension", dim);
                            d.u64_field("errors", acc.errors);
                            d.opt_f64_field("lat", acc.lat);
                            d.opt_f64_field("lon", acc.lon);
                            d.u64_field("non_tq_count", acc.non_tq_count);
                            d.u64_field("ploss_count", acc.ploss_count);
                            d.opt_f64_field("ploss_sum", ploss_sum_opt);
                            d.u64_field("requests", acc.requests);
                            d.u64_field("retrans_pos_count", acc.retrans_pos_count);
                            d.u64_field("retrans_unverified_count", acc.retrans_unverified_count);
                            d.f64_list_field("rtt_cong_sk_v", &rtt_cong_sk.0);
                            d.u64_list_field("rtt_cong_sk_w", &rtt_cong_sk.1);
                            if self.emit_weighted {
                                d.f64_list_field("rtt_cong_sk_wf", &rtt_cong_sk.2);
                            }
                            d.f64_list_field("rtt_min_sk_v", &rtt_min_sk.0);
                            d.u64_list_field("rtt_min_sk_w", &rtt_min_sk.1);
                            if self.emit_weighted {
                                d.f64_list_field("rtt_min_sk_wf", &rtt_min_sk.2);
                            }
                            d.f64_list_field("rtt_var_sk_v", &rtt_var_sk.0);
                            d.u64_list_field("rtt_var_sk_w", &rtt_var_sk.1);
                            if self.emit_weighted {
                                d.f64_list_field("rtt_var_sk_wf", &rtt_var_sk.2);
                            }
                            d.u64_field("semantic_version", net_sem_ver as u64);
                            d.u64_field("tcp_count", acc.tcp_count);
                            d.u64_field("tcp_rtt_count", acc.tcp_rtts.len() as u64);
                            d.opt_f64_field("tcp_rtt_p50_us", rtt_p50);
                            d.opt_f64_field("tcp_rtt_p95_us", rtt_p95);
                            d.opt_f64_field("tcp_rtt_p99_us", rtt_p99);
                            d.f64_list_field("tcp_rtt_sk_v", &rtt_sk.0);
                            d.u64_list_field("tcp_rtt_sk_w", &rtt_sk.1);
                            if self.emit_weighted {
                                d.f64_list_field("tcp_rtt_sk_wf", &rtt_sk.2);
                            }
                            d.opt_f64_field("tcp_rtt_sum", rtt_sum_opt);
                            d.f64_list_field("throughput_sk_v", &tp_sk.0);
                            d.u64_list_field("throughput_sk_w", &tp_sk.1);
                            if self.emit_weighted {
                                d.f64_list_field("throughput_sk_wf", &tp_sk.2);
                            }
                            d.u64_field("ttfb_count", acc.ttfbs.len() as u64);
                            d.opt_f64_field("ttfb_p50_us", ttfb_p50);
                            d.opt_f64_field("ttfb_p95_us", ttfb_p95);
                            d.f64_list_field("ttfb_sk_v", &ttfb_sk.0);
                            d.u64_list_field("ttfb_sk_w", &ttfb_sk.1);
                            if self.emit_weighted {
                                d.f64_list_field("ttfb_sk_wf", &ttfb_sk.2);
                            }
                            d.str_field("value", val);
                            if self.emit_weighted {
                                d.f64_field("w_bytes", acc.w_bytes);
                                d.f64_field("w_cache_cacheable", acc.w_cache_cacheable);
                                d.f64_field("w_cache_hits", acc.w_cache_hits);
                                d.f64_field("w_delivery_rate_count", acc.w_delivery_rate_count);
                                d.f64_field("w_delivery_rate_sum", acc.w_delivery_rate_sum);
                                d.f64_field("w_errors", acc.w_errors);
                                d.f64_field("w_non_tq_count", acc.w_non_tq_count);
                                d.f64_field("w_ploss_count", acc.w_ploss_count);
                                d.f64_field("w_ploss_sum", acc.w_ploss_sum);
                                d.f64_field("w_requests", acc.w_requests);
                                d.f64_field("w_retrans_pos_count", acc.w_retrans_pos_count);
                                d.f64_field(
                                    "w_retrans_unverified_count",
                                    acc.w_retrans_unverified_count,
                                );
                                d.f64_field("w_tcp_count", acc.w_tcp_count);
                                d.f64_field("w_tcp_rtt_count", acc.w_tcp_rtt_count);
                                d.f64_field("w_tcp_rtt_sum", acc.w_tcp_rtt_sum);
                                d.f64_field("w_ttfb_count", acc.w_ttfb_count);
                            }
                        } else {
                            d.str_field("bucket_start", &bkt_iso);
                            d.str_field("c_speed", c_speed);
                            d.str_field("dimension", dim);
                            d.u64_field("errors", acc.errors);
                            d.u64_field("ploss_count", acc.ploss_count);
                            d.opt_f64_field("ploss_sum", ploss_sum_opt);
                            d.u64_field("requests", acc.requests);
                            d.u64_field("tcp_rtt_count", acc.tcp_rtts.len() as u64);
                            d.opt_f64_field("tcp_rtt_p50_us", rtt_p50);
                            d.opt_f64_field("tcp_rtt_p95_us", rtt_p95);
                            d.opt_f64_field("tcp_rtt_p99_us", rtt_p99);
                            d.opt_f64_field("tcp_rtt_sum", rtt_sum_opt);
                            d.opt_f64_field("ttfb_p50_us", ttfb_p50);
                            d.opt_f64_field("ttfb_p95_us", ttfb_p95);
                            d.str_field("value", val);
                        }
                        d.end_row();
                    }
                    row_count += 1;
                    min_ms = min_ms.min(*bkt_ms);
                    max_ms = max_ms.max(*bkt_ms);
                }
            }
            if let Some(d) = dw {
                if let Some(res) = finalize_derived_output_weighted(
                    "network_dimensions",
                    d,
                    rb,
                    row_count,
                    min_ms,
                    max_ms,
                    None,
                    zstd_level,
                    self.network_v2 && self.emit_weighted,
                )? {
                    outputs.push(res);
                }
            }
        }

        // 9 & 10. assets
        if let Some(out) = json_out.as_deref_mut() {
            out.extend_from_slice(b"]},\"assets\":{\"dimension_rows\":[");
        }
        if self.emit_assets {
            let assets_ver = if self.emit_weighted {
                self.cfg.assets.semantic_version.max(2)
            } else {
                self.cfg.assets.semantic_version
            };
            let assets_ver_u8 =
                u8::try_from(assets_ver).map_err(|_| "semantic_version_overflow")?;
            let present_buckets: AHashSet<i64> = self.assets_dims.keys().map(|k| k.0).collect();
            for bkt_ms in self.assets_seen_buckets {
                if !present_buckets.contains(&bkt_ms) {
                    self.assets_dims.insert(
                        (bkt_ms, String::new(), String::new(), String::new(), 0, 0),
                        AssetsDimAcc::default(),
                    );
                }
            }
            let mut assets_dims: Vec<(AssetsDimKey, AssetsDimAcc)> =
                self.assets_dims.into_iter().collect();
            assets_dims.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            {
                let uuid_opt = derived_uuids.get("assets_dims").copied();
                let mut rb = Vec::new();
                let mut dw = uuid_opt.map(|_| DigestWriter::new());
                let mut row_count: usize = 0;
                let mut min_ms: i64 = i64::MAX;
                let mut max_ms: i64 = i64::MIN;
                for (
                    i,
                    (
                        (
                            bkt_ms,
                            asset_type,
                            cache_status,
                            enc_norm,
                            is_compressed,
                            is_compressible,
                        ),
                        acc,
                    ),
                ) in assets_dims.iter().enumerate()
                {
                    let bkt_iso = format_bucket_iso(*bkt_ms);
                    if let Some(out) = json_out.as_deref_mut() {
                        if i > 0 {
                            out.push(b',');
                        }
                        out.extend_from_slice(b"{\"bucket_start\":");
                        write_json_str(out, &bkt_iso);
                        out.extend_from_slice(b",\"asset_type\":");
                        write_json_str(out, asset_type);
                        out.extend_from_slice(b",\"cache_status\":");
                        write_json_str(out, cache_status);
                        out.extend_from_slice(b",\"content_encoding_norm\":");
                        write_json_str(out, enc_norm);
                        out.extend_from_slice(b",\"is_compressed\":");
                        out.push(b'0' + *is_compressed);
                        out.extend_from_slice(b",\"is_compressible\":");
                        out.push(b'0' + *is_compressible);
                        out.extend_from_slice(b",\"requests\":");
                        out.extend_from_slice(format_u64_stack(acc.requests, &mut nbuf));
                        out.extend_from_slice(b",\"bytes\":");
                        out.extend_from_slice(format_u64_stack(acc.bytes, &mut nbuf));
                        out.extend_from_slice(b",\"missing_ttl\":");
                        out.extend_from_slice(format_u64_stack(acc.missing_ttl, &mut nbuf));
                        out.extend_from_slice(b",\"missing_encoding\":");
                        out.extend_from_slice(format_u64_stack(acc.missing_encoding, &mut nbuf));
                        out.extend_from_slice(b",\"capture_v1\":");
                        out.extend_from_slice(format_u64_stack(acc.capture_v1 as u64, &mut nbuf));
                        out.extend_from_slice(b",\"semantic_version\":");
                        out.extend_from_slice(format_u64_stack(assets_ver as u64, &mut nbuf));
                        if self.emit_weighted {
                            out.extend_from_slice(b",\"w_requests\":");
                            write_pydantic_float(out, acc.w_requests);
                            out.extend_from_slice(b",\"w_bytes\":");
                            write_pydantic_float(out, acc.w_bytes);
                            out.extend_from_slice(b",\"w_missing_ttl\":");
                            write_pydantic_float(out, acc.w_missing_ttl);
                            out.extend_from_slice(b",\"w_missing_encoding\":");
                            write_pydantic_float(out, acc.w_missing_encoding);
                        }
                        out.push(b'}');
                    }
                    if let Some(ref uuid_rb) = uuid_opt {
                        write_str(&mut rb, service_id);
                        write_rb_dt_s(&mut rb, *bkt_ms)?;
                        write_str(&mut rb, asset_type);
                        write_str(&mut rb, cache_status);
                        write_str(&mut rb, enc_norm);
                        rb.push(*is_compressed);
                        rb.push(*is_compressible);
                        rb.extend_from_slice(&acc.requests.to_le_bytes());
                        rb.extend_from_slice(&acc.bytes.to_le_bytes());
                        rb.extend_from_slice(&acc.missing_ttl.to_le_bytes());
                        rb.extend_from_slice(&acc.missing_encoding.to_le_bytes());
                        rb.extend_from_slice(&acc.capture_v1.to_le_bytes());
                        rb.push(assets_ver_u8);
                        if self.emit_weighted {
                            write_rb_f64(&mut rb, acc.w_requests)?;
                            write_rb_f64(&mut rb, acc.w_bytes)?;
                            write_rb_f64(&mut rb, acc.w_missing_ttl)?;
                            write_rb_f64(&mut rb, acc.w_missing_encoding)?;
                        }
                        rb.extend_from_slice(uuid_rb);
                        rb.push(2u8);

                        if let Some(ref mut d) = dw {
                            d.begin_row();
                            d.str_field("asset_type", asset_type);
                            d.str_field("bucket_start", &bkt_iso);
                            d.u64_field("bytes", acc.bytes);
                            d.str_field("cache_status", cache_status);
                            d.u64_field("capture_v1", acc.capture_v1 as u64);
                            d.str_field("content_encoding_norm", enc_norm);
                            d.u64_field("is_compressed", *is_compressed as u64);
                            d.u64_field("is_compressible", *is_compressible as u64);
                            d.u64_field("missing_encoding", acc.missing_encoding);
                            d.u64_field("missing_ttl", acc.missing_ttl);
                            d.u64_field("requests", acc.requests);
                            d.u64_field("semantic_version", assets_ver as u64);
                            if self.emit_weighted {
                                d.f64_field("w_bytes", acc.w_bytes);
                                d.f64_field("w_missing_encoding", acc.w_missing_encoding);
                                d.f64_field("w_missing_ttl", acc.w_missing_ttl);
                                d.f64_field("w_requests", acc.w_requests);
                            }
                            d.end_row();
                        }
                        row_count += 1;
                        min_ms = min_ms.min(*bkt_ms);
                        max_ms = max_ms.max(*bkt_ms);
                    }
                }
                if let Some(d) = dw {
                    if let Some(res) = finalize_derived_output_weighted(
                        "assets_dims",
                        d,
                        rb,
                        row_count,
                        min_ms,
                        max_ms,
                        None,
                        zstd_level,
                        self.emit_weighted,
                    )? {
                        outputs.push(res);
                    }
                }
            }
            if let Some(out) = json_out.as_deref_mut() {
                out.extend_from_slice(b"],\"hotspot_rows\":[");
            }
            let mut hotspots: Vec<(AssetsHotspotKey, AssetsHotspotAcc)> =
                self.assets_hotspots.into_iter().collect();
            hotspots.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            {
                let uuid_opt = derived_uuids.get("assets_hotspots").copied();
                let mut rb = Vec::new();
                let mut dw = uuid_opt.map(|_| DigestWriter::new());
                let mut row_count: usize = 0;
                let mut min_ms: i64 = i64::MAX;
                let mut max_ms: i64 = i64::MIN;
                for (i, ((bkt_ms, kind, url, status, asset_type), acc)) in
                    hotspots.iter().enumerate()
                {
                    let bkt_iso = format_bucket_iso(*bkt_ms);
                    if let Some(out) = json_out.as_deref_mut() {
                        if i > 0 {
                            out.push(b',');
                        }
                        out.extend_from_slice(b"{\"bucket_start\":");
                        write_json_str(out, &bkt_iso);
                        out.extend_from_slice(b",\"kind\":");
                        write_json_str(out, kind);
                        out.extend_from_slice(b",\"url\":");
                        write_json_str(out, url);
                        out.extend_from_slice(b",\"status\":");
                        out.extend_from_slice(format_i64_stack(*status as i64, &mut nbuf));
                        out.extend_from_slice(b",\"asset_type\":");
                        write_json_str(out, asset_type);
                        out.extend_from_slice(b",\"requests\":");
                        out.extend_from_slice(format_u64_stack(acc.requests, &mut nbuf));
                        out.extend_from_slice(b",\"bytes\":");
                        out.extend_from_slice(format_u64_stack(acc.bytes, &mut nbuf));
                        out.extend_from_slice(b",\"ttl_sum\":");
                        write_pydantic_float(out, acc.ttl_sum);
                        out.extend_from_slice(b",\"ttl_count\":");
                        out.extend_from_slice(format_u64_stack(acc.ttl_count, &mut nbuf));
                        out.extend_from_slice(b",\"semantic_version\":");
                        out.extend_from_slice(format_u64_stack(assets_ver as u64, &mut nbuf));
                        if self.emit_weighted {
                            out.extend_from_slice(b",\"w_requests\":");
                            write_pydantic_float(out, acc.w_requests);
                            out.extend_from_slice(b",\"w_bytes\":");
                            write_pydantic_float(out, acc.w_bytes);
                            out.extend_from_slice(b",\"w_ttl_sum\":");
                            write_pydantic_float(out, acc.w_ttl_sum);
                            out.extend_from_slice(b",\"w_ttl_count\":");
                            write_pydantic_float(out, acc.w_ttl_count);
                        }
                        out.push(b'}');
                    }
                    if let Some(ref uuid_rb) = uuid_opt {
                        let kind_code: u8 = match *kind {
                            "large" => 1u8,
                            "low_ttl" => 2u8,
                            _ => return Err("bad_asset_kind"),
                        };
                        write_str(&mut rb, service_id);
                        write_rb_dt_s(&mut rb, *bkt_ms)?;
                        rb.push(kind_code);
                        write_str(&mut rb, url);
                        rb.extend_from_slice(&status.to_le_bytes());
                        write_str(&mut rb, asset_type);
                        rb.extend_from_slice(&acc.requests.to_le_bytes());
                        rb.extend_from_slice(&acc.bytes.to_le_bytes());
                        write_rb_f64(&mut rb, acc.ttl_sum)?;
                        rb.extend_from_slice(&acc.ttl_count.to_le_bytes());
                        rb.push(assets_ver_u8);
                        if self.emit_weighted {
                            write_rb_f64(&mut rb, acc.w_requests)?;
                            write_rb_f64(&mut rb, acc.w_bytes)?;
                            write_rb_f64(&mut rb, acc.w_ttl_sum)?;
                            write_rb_f64(&mut rb, acc.w_ttl_count)?;
                        }
                        rb.extend_from_slice(uuid_rb);
                        rb.push(2u8);

                        if let Some(ref mut d) = dw {
                            d.begin_row();
                            d.str_field("asset_type", asset_type);
                            d.str_field("bucket_start", &bkt_iso);
                            d.u64_field("bytes", acc.bytes);
                            d.str_field("kind", kind);
                            d.u64_field("requests", acc.requests);
                            d.u64_field("semantic_version", assets_ver as u64);
                            d.i64_field("status", *status as i64);
                            d.u64_field("ttl_count", acc.ttl_count);
                            d.f64_field("ttl_sum", acc.ttl_sum);
                            d.str_field("url", url);
                            if self.emit_weighted {
                                d.f64_field("w_bytes", acc.w_bytes);
                                d.f64_field("w_requests", acc.w_requests);
                                d.f64_field("w_ttl_count", acc.w_ttl_count);
                                d.f64_field("w_ttl_sum", acc.w_ttl_sum);
                            }
                            d.end_row();
                        }
                        row_count += 1;
                        min_ms = min_ms.min(*bkt_ms);
                        max_ms = max_ms.max(*bkt_ms);
                    }
                }
                if let Some(d) = dw {
                    if let Some(res) = finalize_derived_output_weighted(
                        "assets_hotspots",
                        d,
                        rb,
                        row_count,
                        min_ms,
                        max_ms,
                        None,
                        zstd_level,
                        self.emit_weighted,
                    )? {
                        outputs.push(res);
                    }
                }
            }
            if let Some(out) = json_out.as_deref_mut() {
                out.extend_from_slice(b"]}}");
            }
        } else if let Some(out) = json_out {
            out.extend_from_slice(b"],\"hotspot_rows\":[]}}");
        }
        Ok(outputs)
    }
}

#[inline]
fn write_dim_count_row(
    out: &mut Vec<u8>,
    dim: &str,
    val: &str,
    bkt_iso: &str,
    count: u64,
    w_count: Option<f64>,
    nbuf: &mut [u8; 20],
) {
    out.extend_from_slice(b"{\"dimension\":");
    write_json_str(out, dim);
    out.extend_from_slice(b",\"value\":");
    write_json_str(out, val);
    out.extend_from_slice(b",\"bucket_start\":");
    write_json_str(out, bkt_iso);
    out.extend_from_slice(b",\"count\":");
    out.extend_from_slice(format_u64_stack(count, nbuf));
    if let Some(wc) = w_count {
        out.extend_from_slice(b",\"w_count\":");
        write_pydantic_float(out, wc);
    }
    out.push(b'}');
}

#[inline]
fn write_opt_float(out: &mut Vec<u8>, val: Option<f64>) {
    match val {
        Some(f) => write_pydantic_float(out, f),
        None => out.extend_from_slice(b"null"),
    }
}

#[inline]
fn write_f64_list(out: &mut Vec<u8>, vals: &[f64]) {
    out.push(b'[');
    for (i, &f) in vals.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        write_pydantic_float(out, f);
    }
    out.push(b']');
}

#[inline]
fn write_u64_list(out: &mut Vec<u8>, vals: &[u64], nbuf: &mut [u8; 20]) {
    out.push(b'[');
    for (i, &u) in vals.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        out.extend_from_slice(format_u64_stack(u, nbuf));
    }
    out.push(b']');
}
