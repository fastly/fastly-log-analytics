//! Minute rollup encoder for `value_minute_summary` matching `backend/high_scale/performance.py:value_summary`.

use crate::derived_rb::{
    finalize_derived_output_weighted, log_hist_slot_u16, write_rb_dt_s, write_rb_f64,
    write_rb_map_u16_f64, write_rb_map_u16_u64, DerivedRbOutput, DigestWriter,
};
use crate::phase_b::{json_scalar_to_py_str, JsonValue, PreparedRow};
use crate::projections::{
    finite_float, format_bucket_iso, py_strip, request_sample_weight, CacheOutcome,
    ProjectionConfig,
};
use crate::write_str;
use ahash::AHashMap;

pub(crate) const VALUE_SUMMARY_SEMANTIC_VERSION: u8 = 1;
const VALUE_SUMMARY_WEIGHTED_SEMANTIC_VERSION: u8 = 2;

const INFO_WAF_EXACT: &[&str] = &[
    "bot-analysis",
    "datacenter",
    "site-flagged-ip",
    "tor-exit",
    "corporate-proxy",
    "residential-proxy",
    "public-proxy",
    "vpn",
    "verified-bot",
    "suspected-bot",
    "suspected-bad-bot",
];

#[inline]
fn is_info_waf_sig_token(tok: &str) -> bool {
    if INFO_WAF_EXACT.contains(&tok) {
        return true;
    }
    let tail = tok
        .strip_prefix("verified-bot.")
        .or_else(|| tok.strip_prefix("suspected-bot."))
        .or_else(|| tok.strip_prefix("suspected-bad-bot."))
        .or_else(|| tok.strip_prefix("site."));
    matches!(
        tail,
        Some(rest)
            if !rest.is_empty()
                && rest
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-'))
    )
}

#[inline]
fn has_attack_waf_sig(waf_sig: &str) -> bool {
    waf_sig.split(',').any(|raw| {
        let trimmed =
            raw.trim_matches(|c: char| matches!(c, ' ' | '\t' | '\n' | '\x0b' | '\x0c' | '\r'));
        if trimmed.is_empty() {
            return false;
        }
        let low = trimmed.to_lowercase();
        !is_info_waf_sig_token(&low)
    })
}

#[inline]
fn non_empty_str(val: Option<&JsonValue>) -> Option<&str> {
    match val {
        Some(JsonValue::Str(s)) if !s.is_empty() => Some(s.as_str()),
        _ => None,
    }
}

#[inline]
fn coalesce_text(row: &PreparedRow, first: &str, second: &str) -> String {
    if let Some(s) = non_empty_str(row.event.get(first)) {
        return s.to_owned();
    }
    match row.event.get(first) {
        None | Some(JsonValue::Null) => {}
        Some(JsonValue::Str(_)) => {}
        Some(other) => {
            if let Ok(s) = json_scalar_to_py_str(other) {
                if !s.is_empty() {
                    return s;
                }
            }
        }
    }
    match row.event.get(second) {
        Some(JsonValue::Str(s)) => s.clone(),
        Some(JsonValue::Null) | None => String::new(),
        Some(other) => json_scalar_to_py_str(other).unwrap_or_default(),
    }
}

#[inline]
fn flag_str_lower(val: Option<&JsonValue>) -> String {
    match val {
        None | Some(JsonValue::Null) => String::new(),
        Some(JsonValue::Bool(true)) => "true".to_owned(),
        Some(JsonValue::Bool(false)) => "false".to_owned(),
        Some(JsonValue::Str(s)) => s.to_ascii_lowercase(),
        Some(JsonValue::Int(1)) | Some(JsonValue::Uint(1)) => "1".to_owned(),
        Some(JsonValue::Int(0)) | Some(JsonValue::Uint(0)) => "0".to_owned(),
        Some(other) => json_scalar_to_py_str(other)
            .unwrap_or_default()
            .to_ascii_lowercase(),
    }
}

#[inline]
fn is_true_token(s: &str) -> bool {
    matches!(s, "1" | "true")
}

#[inline]
fn is_false_token(s: &str) -> bool {
    matches!(s, "0" | "false")
}

#[inline]
fn row_bytes_i64(row: &PreparedRow) -> i64 {
    let pick = |k: &str| -> Option<&JsonValue> {
        match row.event.get(k) {
            None | Some(JsonValue::Null) => None,
            Some(JsonValue::Str(s)) if s.is_empty() => None,
            Some(v) => Some(v),
        }
    };
    let Some(val) = pick("resp_bytes").or_else(|| pick("bytes")) else {
        return 0;
    };
    match val {
        JsonValue::Int(i) => *i,
        JsonValue::Uint(u) => i64::try_from(*u).unwrap_or(0),
        JsonValue::Float(f) if f.is_finite() && f.fract() == 0.0 => {
            if *f >= i64::MIN as f64 && *f < 9_223_372_036_854_775_808.0 {
                *f as i64
            } else {
                0
            }
        }
        JsonValue::Str(s) => s.parse::<i64>().unwrap_or(0),
        _ => 0,
    }
}

#[inline]
fn waf_resp_eq(val: Option<&JsonValue>, target: i64, target_str: &str) -> bool {
    match val {
        Some(JsonValue::Int(i)) => *i == target,
        Some(JsonValue::Uint(u)) => *u == target as u64,
        Some(JsonValue::Float(f)) => f.is_finite() && *f == target as f64,
        Some(JsonValue::Str(s)) => s == target_str,
        _ => false,
    }
}

#[derive(Default)]
struct ValueMinuteAcc {
    requests: u64,
    hit_cnt: u64,
    miss_cnt: u64,
    pass_cnt: u64,
    synth_cnt: u64,
    origin_cnt: u64,
    shield_hit: u64,
    shield_cacheable: u64,
    bandwidth_saved: i64,
    total_bytes: i64,
    sum_hit_elapsed: f64,
    cnt_hit_elapsed: u64,
    sum_miss_elapsed: f64,
    cnt_miss_elapsed: u64,
    elapsed_hist: AHashMap<u16, u64>,
    waf_sample_cnt: u64,
    waf_inspected: u64,
    waf_blocked: u64,
    waf_logged: u64,
    waf_passed: u64,
    waf_sig_cnt: u64,
    proto_sample_cnt: u64,
    http3_cnt: u64,
    h2_cnt: u64,
    h11_cnt: u64,
    tls_sample_cnt: u64,
    tls_cnt: u64,
    ipv6_sample_cnt: u64,
    ipv6_cnt: u64,
    bot_requests: u64,
    verified_bots: u64,
    ua_cnt: u64,
    w_requests: f64,
    w_hit_cnt: f64,
    w_miss_cnt: f64,
    w_pass_cnt: f64,
    w_synth_cnt: f64,
    w_origin_cnt: f64,
    w_shield_hit: f64,
    w_shield_cacheable: f64,
    w_bandwidth_saved: f64,
    w_total_bytes: f64,
    w_sum_hit_elapsed: f64,
    w_cnt_hit_elapsed: f64,
    w_sum_miss_elapsed: f64,
    w_cnt_miss_elapsed: f64,
    w_elapsed_hist: AHashMap<u16, f64>,
    w_waf_sample_cnt: f64,
    w_waf_inspected: f64,
    w_waf_blocked: f64,
    w_waf_logged: f64,
    w_waf_passed: f64,
    w_waf_sig_cnt: f64,
    w_proto_sample_cnt: f64,
    w_http3_cnt: f64,
    w_h2_cnt: f64,
    w_h11_cnt: f64,
    w_tls_sample_cnt: f64,
    w_tls_cnt: f64,
    w_ipv6_sample_cnt: f64,
    w_ipv6_cnt: f64,
    w_bot_requests: f64,
    w_verified_bots: f64,
    w_ua_cnt: f64,
}

pub(crate) struct ValueRollupAccumulator<'a> {
    cfg: &'a ProjectionConfig,
    buckets: AHashMap<i64, ValueMinuteAcc>,
    emit_weighted: bool,
}

impl<'a> ValueRollupAccumulator<'a> {
    pub(crate) fn new(cfg: &'a ProjectionConfig, emit_weighted: bool) -> Self {
        Self {
            cfg,
            buckets: AHashMap::new(),
            emit_weighted,
        }
    }

    pub(crate) fn push_row(&mut self, row: &PreparedRow, event_ms: i64) {
        let bkt_ms = event_ms.div_euclid(60_000) * 60_000;
        let acc = self.buckets.entry(bkt_ms).or_default();
        let w = if self.emit_weighted {
            request_sample_weight(row)
        } else {
            1.0
        };
        acc.requests += 1;

        let cache_raw = match row.event.get("cache") {
            Some(JsonValue::Str(s)) => s.as_str(),
            _ => "",
        };
        let (outcome, _) = self.cfg.classify_cache_state(cache_raw);
        let is_hit = outcome == CacheOutcome::Hit;
        let is_miss = outcome == CacheOutcome::Miss;
        let is_pass = outcome == CacheOutcome::Pass;
        let is_synth = outcome == CacheOutcome::Synthetic;
        let is_err = outcome == CacheOutcome::Error;

        acc.hit_cnt += is_hit as u64;
        acc.miss_cnt += is_miss as u64;
        acc.pass_cnt += is_pass as u64;
        acc.synth_cnt += is_synth as u64;
        acc.origin_cnt += (is_miss || is_pass || is_err) as u64;

        let bytes = row_bytes_i64(row);
        acc.total_bytes = acc.total_bytes.saturating_add(bytes);
        if is_hit {
            acc.bandwidth_saved = acc.bandwidth_saved.saturating_add(bytes);
        }

        let is_shield = is_true_token(&flag_str_lower(row.event.get("is_shield")))
            || is_false_token(&flag_str_lower(row.event.get("edge")));
        if is_shield {
            acc.shield_hit += is_hit as u64;
            acc.shield_cacheable += (is_hit || is_miss) as u64;
        }
        if self.emit_weighted {
            acc.w_requests += w;
            if is_hit {
                acc.w_hit_cnt += w;
                acc.w_bandwidth_saved += w * (bytes as f64);
            }
            if is_miss {
                acc.w_miss_cnt += w;
            }
            if is_pass {
                acc.w_pass_cnt += w;
            }
            if is_synth {
                acc.w_synth_cnt += w;
            }
            if is_miss || is_pass || is_err {
                acc.w_origin_cnt += w;
            }
            acc.w_total_bytes += w * (bytes as f64);
            if is_shield {
                if is_hit {
                    acc.w_shield_hit += w;
                }
                if is_hit || is_miss {
                    acc.w_shield_cacheable += w;
                }
            }
        }

        if let Some(el_us) = finite_float(row.event.get("elapsed")) {
            if is_hit {
                acc.sum_hit_elapsed += el_us;
                acc.cnt_hit_elapsed += 1;
                if self.emit_weighted {
                    acc.w_sum_hit_elapsed += w * el_us;
                    acc.w_cnt_hit_elapsed += w;
                }
            } else if is_miss {
                acc.sum_miss_elapsed += el_us;
                acc.cnt_miss_elapsed += 1;
                if self.emit_weighted {
                    acc.w_sum_miss_elapsed += w * el_us;
                    acc.w_cnt_miss_elapsed += w;
                }
            }
            if let Some(slot) = log_hist_slot_u16(el_us) {
                *acc.elapsed_hist.entry(slot).or_insert(0) += 1;
                if self.emit_weighted {
                    *acc.w_elapsed_hist.entry(slot).or_insert(0.0) += w;
                }
            }
        }

        let waf_low = flag_str_lower(row.event.get("waf"));
        let is_waf = is_true_token(&waf_low);
        if !waf_low.is_empty() && waf_low != "-" {
            acc.waf_sample_cnt += 1;
            if self.emit_weighted {
                acc.w_waf_sample_cnt += w;
            }
        }
        let waf_sig = match row.event.get("waf_sig") {
            Some(JsonValue::Str(s)) => s.as_str(),
            _ => "",
        };
        if !waf_sig.is_empty() {
            acc.waf_sig_cnt += 1;
            if self.emit_weighted {
                acc.w_waf_sig_cnt += w;
            }
            if waf_sig.to_ascii_lowercase().contains("verified-bot.") {
                acc.verified_bots += 1;
                if self.emit_weighted {
                    acc.w_verified_bots += w;
                }
            }
        }
        if is_waf {
            acc.waf_inspected += 1;
            if self.emit_weighted {
                acc.w_waf_inspected += w;
            }
            let waf_resp = row.event.get("waf_resp");
            if waf_resp_eq(waf_resp, 406, "406") {
                acc.waf_blocked += 1;
                if self.emit_weighted {
                    acc.w_waf_blocked += w;
                }
            } else {
                let has_atk = !waf_sig.is_empty() && has_attack_waf_sig(waf_sig);
                if has_atk {
                    acc.waf_logged += 1;
                    if self.emit_weighted {
                        acc.w_waf_logged += w;
                    }
                } else if waf_resp_eq(waf_resp, 200, "200") {
                    acc.waf_passed += 1;
                    if self.emit_weighted {
                        acc.w_waf_passed += w;
                    }
                }
            }
        }

        let proto = py_strip(&coalesce_text(row, "proto", "protocol")).to_ascii_uppercase();
        if !matches!(proto.as_str(), "" | "-" | "NULL") {
            acc.proto_sample_cnt += 1;
            if self.emit_weighted {
                acc.w_proto_sample_cnt += w;
            }
        }
        match proto.as_str() {
            "3.0" | "3" | "HTTP/3" | "HTTP/3.0" | "H3" => {
                acc.http3_cnt += 1;
                if self.emit_weighted {
                    acc.w_http3_cnt += w;
                }
            }
            "2.0" | "2" | "HTTP/2" | "HTTP/2.0" | "H2" => {
                acc.h2_cnt += 1;
                if self.emit_weighted {
                    acc.w_h2_cnt += w;
                }
            }
            "1.1" | "HTTP/1.1" => {
                acc.h11_cnt += 1;
                if self.emit_weighted {
                    acc.w_h11_cnt += w;
                }
            }
            _ => {}
        }

        let ssl = flag_str_lower(row.event.get("is_ssl"));
        let tls = py_strip(&coalesce_text(row, "tls_version", "tls")).to_ascii_lowercase();
        let has_tls_ver = !matches!(tls.as_str(), "" | "-" | "null");
        if is_true_token(&ssl) || is_false_token(&ssl) || has_tls_ver {
            acc.tls_sample_cnt += 1;
            if self.emit_weighted {
                acc.w_tls_sample_cnt += w;
            }
        }
        if is_true_token(&ssl) || (!is_false_token(&ssl) && has_tls_ver) {
            acc.tls_cnt += 1;
            if self.emit_weighted {
                acc.w_tls_cnt += w;
            }
        }

        let ipv6_eff = {
            let primary = flag_str_lower(row.event.get("is_ipv6"));
            if primary.is_empty() {
                flag_str_lower(row.event.get("ipv6"))
            } else {
                primary
            }
        };
        if is_true_token(&ipv6_eff) || is_false_token(&ipv6_eff) {
            acc.ipv6_sample_cnt += 1;
            if self.emit_weighted {
                acc.w_ipv6_sample_cnt += w;
            }
            if is_true_token(&ipv6_eff) {
                acc.ipv6_cnt += 1;
                if self.emit_weighted {
                    acc.w_ipv6_cnt += w;
                }
            }
        }

        if non_empty_str(row.event.get("_bot_name")).is_some() {
            acc.bot_requests += 1;
            if self.emit_weighted {
                acc.w_bot_requests += w;
            }
        }
        if non_empty_str(row.event.get("ua")).is_some() {
            acc.ua_cnt += 1;
            if self.emit_weighted {
                acc.w_ua_cnt += w;
            }
        }
    }

    pub(crate) fn finish(
        self,
        service_id: &str,
        batch_uuid_rb: &[u8; 16],
        zstd_level: i32,
    ) -> Result<Option<DerivedRbOutput>, &'static str> {
        let mut rows: Vec<(i64, ValueMinuteAcc)> = self.buckets.into_iter().collect();
        rows.sort_unstable_by_key(|(bkt, _)| *bkt);
        let mut rb = Vec::with_capacity(rows.len() * 512);
        let mut dw = DigestWriter::new();
        let mut row_count = 0usize;
        let mut min_ms = i64::MAX;
        let mut max_ms = i64::MIN;
        let sem_ver = if self.emit_weighted {
            VALUE_SUMMARY_WEIGHTED_SEMANTIC_VERSION
        } else {
            VALUE_SUMMARY_SEMANTIC_VERSION
        };

        for (bkt_ms, acc) in &rows {
            let bkt_iso = format_bucket_iso(*bkt_ms);
            write_str(&mut rb, service_id);
            write_rb_dt_s(&mut rb, *bkt_ms)?;
            rb.push(sem_ver);
            rb.extend_from_slice(&acc.requests.to_le_bytes());
            rb.extend_from_slice(&acc.hit_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.miss_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.pass_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.synth_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.origin_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.shield_hit.to_le_bytes());
            rb.extend_from_slice(&acc.shield_cacheable.to_le_bytes());
            rb.extend_from_slice(&acc.bandwidth_saved.to_le_bytes());
            rb.extend_from_slice(&acc.total_bytes.to_le_bytes());
            write_rb_f64(&mut rb, acc.sum_hit_elapsed)?;
            rb.extend_from_slice(&acc.cnt_hit_elapsed.to_le_bytes());
            write_rb_f64(&mut rb, acc.sum_miss_elapsed)?;
            rb.extend_from_slice(&acc.cnt_miss_elapsed.to_le_bytes());
            write_rb_map_u16_u64(&mut rb, &acc.elapsed_hist);
            rb.extend_from_slice(&acc.waf_sample_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.waf_inspected.to_le_bytes());
            rb.extend_from_slice(&acc.waf_blocked.to_le_bytes());
            rb.extend_from_slice(&acc.waf_logged.to_le_bytes());
            rb.extend_from_slice(&acc.waf_passed.to_le_bytes());
            rb.extend_from_slice(&acc.waf_sig_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.proto_sample_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.http3_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.h2_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.h11_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.tls_sample_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.tls_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.ipv6_sample_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.ipv6_cnt.to_le_bytes());
            rb.extend_from_slice(&acc.bot_requests.to_le_bytes());
            rb.extend_from_slice(&acc.verified_bots.to_le_bytes());
            rb.extend_from_slice(&acc.ua_cnt.to_le_bytes());
            if self.emit_weighted {
                write_rb_f64(&mut rb, acc.w_requests)?;
                write_rb_f64(&mut rb, acc.w_hit_cnt)?;
                write_rb_f64(&mut rb, acc.w_miss_cnt)?;
                write_rb_f64(&mut rb, acc.w_pass_cnt)?;
                write_rb_f64(&mut rb, acc.w_synth_cnt)?;
                write_rb_f64(&mut rb, acc.w_origin_cnt)?;
                write_rb_f64(&mut rb, acc.w_shield_hit)?;
                write_rb_f64(&mut rb, acc.w_shield_cacheable)?;
                write_rb_f64(&mut rb, acc.w_bandwidth_saved)?;
                write_rb_f64(&mut rb, acc.w_total_bytes)?;
                write_rb_f64(&mut rb, acc.w_sum_hit_elapsed)?;
                write_rb_f64(&mut rb, acc.w_cnt_hit_elapsed)?;
                write_rb_f64(&mut rb, acc.w_sum_miss_elapsed)?;
                write_rb_f64(&mut rb, acc.w_cnt_miss_elapsed)?;
                write_rb_f64(&mut rb, acc.w_waf_sample_cnt)?;
                write_rb_f64(&mut rb, acc.w_waf_inspected)?;
                write_rb_f64(&mut rb, acc.w_waf_blocked)?;
                write_rb_f64(&mut rb, acc.w_waf_logged)?;
                write_rb_f64(&mut rb, acc.w_waf_passed)?;
                write_rb_f64(&mut rb, acc.w_waf_sig_cnt)?;
                write_rb_f64(&mut rb, acc.w_proto_sample_cnt)?;
                write_rb_f64(&mut rb, acc.w_http3_cnt)?;
                write_rb_f64(&mut rb, acc.w_h2_cnt)?;
                write_rb_f64(&mut rb, acc.w_h11_cnt)?;
                write_rb_f64(&mut rb, acc.w_tls_sample_cnt)?;
                write_rb_f64(&mut rb, acc.w_tls_cnt)?;
                write_rb_f64(&mut rb, acc.w_ipv6_sample_cnt)?;
                write_rb_f64(&mut rb, acc.w_ipv6_cnt)?;
                write_rb_f64(&mut rb, acc.w_bot_requests)?;
                write_rb_f64(&mut rb, acc.w_verified_bots)?;
                write_rb_f64(&mut rb, acc.w_ua_cnt)?;
                write_rb_map_u16_f64(&mut rb, &acc.w_elapsed_hist)?;
            }
            rb.extend_from_slice(batch_uuid_rb);
            rb.push(2u8);

            // Alphabetical keys matching HighScaleBatch.digest.
            dw.begin_row();
            dw.i64_field("bandwidth_saved", acc.bandwidth_saved);
            dw.u64_field("bot_requests", acc.bot_requests);
            dw.str_field("bucket_start", &bkt_iso);
            dw.u64_field("cnt_hit_elapsed", acc.cnt_hit_elapsed);
            dw.u64_field("cnt_miss_elapsed", acc.cnt_miss_elapsed);
            dw.map_u16_u64_field("elapsed_hist", &acc.elapsed_hist);
            dw.u64_field("h11_cnt", acc.h11_cnt);
            dw.u64_field("h2_cnt", acc.h2_cnt);
            dw.u64_field("hit_cnt", acc.hit_cnt);
            dw.u64_field("http3_cnt", acc.http3_cnt);
            dw.u64_field("ipv6_cnt", acc.ipv6_cnt);
            dw.u64_field("ipv6_sample_cnt", acc.ipv6_sample_cnt);
            dw.u64_field("miss_cnt", acc.miss_cnt);
            dw.u64_field("origin_cnt", acc.origin_cnt);
            dw.u64_field("pass_cnt", acc.pass_cnt);
            dw.u64_field("proto_sample_cnt", acc.proto_sample_cnt);
            dw.u64_field("requests", acc.requests);
            dw.u64_field("semantic_version", sem_ver as u64);
            dw.u64_field("shield_cacheable", acc.shield_cacheable);
            dw.u64_field("shield_hit", acc.shield_hit);
            dw.f64_field("sum_hit_elapsed", acc.sum_hit_elapsed);
            dw.f64_field("sum_miss_elapsed", acc.sum_miss_elapsed);
            dw.u64_field("synth_cnt", acc.synth_cnt);
            dw.u64_field("tls_cnt", acc.tls_cnt);
            dw.u64_field("tls_sample_cnt", acc.tls_sample_cnt);
            dw.i64_field("total_bytes", acc.total_bytes);
            dw.u64_field("ua_cnt", acc.ua_cnt);
            dw.u64_field("verified_bots", acc.verified_bots);
            if self.emit_weighted {
                dw.f64_field("w_bandwidth_saved", acc.w_bandwidth_saved);
                dw.f64_field("w_bot_requests", acc.w_bot_requests);
                dw.f64_field("w_cnt_hit_elapsed", acc.w_cnt_hit_elapsed);
                dw.f64_field("w_cnt_miss_elapsed", acc.w_cnt_miss_elapsed);
                dw.map_u16_f64_field("w_elapsed_hist", &acc.w_elapsed_hist);
                dw.f64_field("w_h11_cnt", acc.w_h11_cnt);
                dw.f64_field("w_h2_cnt", acc.w_h2_cnt);
                dw.f64_field("w_hit_cnt", acc.w_hit_cnt);
                dw.f64_field("w_http3_cnt", acc.w_http3_cnt);
                dw.f64_field("w_ipv6_cnt", acc.w_ipv6_cnt);
                dw.f64_field("w_ipv6_sample_cnt", acc.w_ipv6_sample_cnt);
                dw.f64_field("w_miss_cnt", acc.w_miss_cnt);
                dw.f64_field("w_origin_cnt", acc.w_origin_cnt);
                dw.f64_field("w_pass_cnt", acc.w_pass_cnt);
                dw.f64_field("w_proto_sample_cnt", acc.w_proto_sample_cnt);
                dw.f64_field("w_requests", acc.w_requests);
                dw.f64_field("w_shield_cacheable", acc.w_shield_cacheable);
                dw.f64_field("w_shield_hit", acc.w_shield_hit);
                dw.f64_field("w_sum_hit_elapsed", acc.w_sum_hit_elapsed);
                dw.f64_field("w_sum_miss_elapsed", acc.w_sum_miss_elapsed);
                dw.f64_field("w_synth_cnt", acc.w_synth_cnt);
                dw.f64_field("w_tls_cnt", acc.w_tls_cnt);
                dw.f64_field("w_tls_sample_cnt", acc.w_tls_sample_cnt);
                dw.f64_field("w_total_bytes", acc.w_total_bytes);
                dw.f64_field("w_ua_cnt", acc.w_ua_cnt);
                dw.f64_field("w_verified_bots", acc.w_verified_bots);
                dw.f64_field("w_waf_blocked", acc.w_waf_blocked);
                dw.f64_field("w_waf_inspected", acc.w_waf_inspected);
                dw.f64_field("w_waf_logged", acc.w_waf_logged);
                dw.f64_field("w_waf_passed", acc.w_waf_passed);
                dw.f64_field("w_waf_sample_cnt", acc.w_waf_sample_cnt);
                dw.f64_field("w_waf_sig_cnt", acc.w_waf_sig_cnt);
            }
            dw.u64_field("waf_blocked", acc.waf_blocked);
            dw.u64_field("waf_inspected", acc.waf_inspected);
            dw.u64_field("waf_logged", acc.waf_logged);
            dw.u64_field("waf_passed", acc.waf_passed);
            dw.u64_field("waf_sample_cnt", acc.waf_sample_cnt);
            dw.u64_field("waf_sig_cnt", acc.waf_sig_cnt);
            dw.end_row();

            row_count += 1;
            min_ms = min_ms.min(*bkt_ms);
            max_ms = max_ms.max(*bkt_ms);
        }

        finalize_derived_output_weighted(
            "value_summary",
            dw,
            rb,
            row_count,
            min_ms,
            max_ms,
            None,
            zstd_level,
            self.emit_weighted,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::has_attack_waf_sig;

    #[test]
    fn attack_waf_sig_excludes_informational_tokens() {
        assert!(!has_attack_waf_sig(""));
        assert!(!has_attack_waf_sig("bot-analysis, verified-bot.googlebot"));
        assert!(!has_attack_waf_sig("suspected-bad-bot.foo, site.my-rule_1"));
        assert!(has_attack_waf_sig("bot-analysis, SQLI"));
        assert!(has_attack_waf_sig("site."));
        assert!(has_attack_waf_sig("xss"));
    }
}
