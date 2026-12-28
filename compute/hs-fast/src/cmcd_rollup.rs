//! Minute rollup encoders for `cmcd_minute_summary`, `cmcd_minute_dims`, and `cmcd_session_minute`.

use crate::blake2b::blake2b_64_be;
use crate::derived_rb::{
    finalize_derived_output_weighted, log_hist_slot_u16, parse_cmcd_asn, write_rb_dt_s,
    write_rb_f64, write_rb_map_u16_f64, write_rb_map_u16_u64, write_rb_u16, DerivedRbOutput,
    DigestWriter,
};
use crate::phase_b::{JsonValue, PreparedRow};
use crate::projections::{finite_float, format_bucket_iso, py_strip, request_sample_weight};
use crate::write_str;
use ahash::AHashMap;

pub(crate) const CMCD_ROLLUP_SEMANTIC_VERSION: u8 = 1;
const CMCD_ROLLUP_WEIGHTED_SEMANTIC_VERSION: u8 = 2;

const PRES_BL: u32 = 1 << 0;
const PRES_BR: u32 = 1 << 1;
const PRES_BS: u32 = 1 << 2;
const PRES_MTP: u32 = 1 << 3;
const PRES_OT: u32 = 1 << 4;
const PRES_SF: u32 = 1 << 5;
const PRES_ST: u32 = 1 << 6;
const PRES_SU: u32 = 1 << 7;
const PRES_TB: u32 = 1 << 8;
const PRES_CID: u32 = 1 << 9;
const PRES_COUNTRY: u32 = 1 << 10;
const PRES_ASN: u32 = 1 << 11;
const PRES_MISSING_SID: u32 = 1 << 12;

#[inline]
fn cmcd_str<'a>(cm: &'a AHashMap<String, JsonValue>, key: &str) -> &'a str {
    match cm.get(key) {
        Some(JsonValue::Str(s)) => s.as_str(),
        _ => "",
    }
}

#[inline]
fn cmcd_bool(cm: &AHashMap<String, JsonValue>, key: &str) -> Option<bool> {
    match cm.get(key) {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::Str(s)) if s.is_empty() => None,
        Some(JsonValue::Str(s)) => Some(matches!(s.as_str(), "true" | "1" | "True" | "TRUE")),
        Some(JsonValue::Bool(b)) => Some(*b),
        Some(_) => Some(false),
    }
}

#[inline]
fn ladder_tier(br: f64) -> u16 {
    if br < 1000.0 {
        1
    } else if br < 2500.0 {
        2
    } else if br < 5000.0 {
        3
    } else if br < 10000.0 {
        4
    } else {
        5
    }
}

#[derive(Default)]
struct SummaryAcc {
    events: u64,
    presence_bits: u32,
    bs_true_cnt: u64,
    su_true_cnt: u64,
    br_sum: f64,
    br_cnt: u64,
    bl_sum: f64,
    bl_cnt: u64,
    util_sum: f64,
    util_cnt: u64,
    bl_hist: AHashMap<u16, u64>,
    mtp_hist: AHashMap<u16, u64>,
    w_events: f64,
    w_bs_true_cnt: f64,
    w_su_true_cnt: f64,
    w_br_sum: f64,
    w_br_cnt: f64,
    w_bl_sum: f64,
    w_bl_cnt: f64,
    w_util_sum: f64,
    w_util_cnt: f64,
    w_bl_hist: AHashMap<u16, f64>,
    w_mtp_hist: AHashMap<u16, f64>,
}

#[derive(Default)]
struct DimAcc {
    request_count: u64,
    bs_true_cnt: u64,
    br_sum: f64,
    br_cnt: u64,
    w_request_count: f64,
    w_bs_true_cnt: f64,
    w_br_sum: f64,
    w_br_cnt: f64,
}

type SessionKey = (i64, u64, String, String, u32, String, String);

struct SessionAcc {
    first_ts_ms: i64,
    last_ts_ms: i64,
    events: u64,
    bs_true_cnt: u64,
    ladder_mask: u16,
    br_sum_v: f64,
    br_cnt_v: u64,
    br_sum_all: f64,
    br_cnt_all: u64,
    bl_sum_v: f64,
    bl_cnt_v: u64,
    bl_sum_all: f64,
    bl_cnt_all: u64,
    mtp_hist_v: AHashMap<u16, u64>,
    mtp_hist_all: AHashMap<u16, u64>,
    w_events: f64,
    w_bs_true_cnt: f64,
    w_br_sum_v: f64,
    w_br_cnt_v: f64,
    w_br_sum_all: f64,
    w_br_cnt_all: f64,
    w_bl_sum_v: f64,
    w_bl_cnt_v: f64,
    w_bl_sum_all: f64,
    w_bl_cnt_all: f64,
    w_mtp_hist_v: AHashMap<u16, f64>,
    w_mtp_hist_all: AHashMap<u16, f64>,
}

impl SessionAcc {
    fn new(event_ms: i64) -> Self {
        Self {
            first_ts_ms: event_ms,
            last_ts_ms: event_ms,
            events: 0,
            bs_true_cnt: 0,
            ladder_mask: 0,
            br_sum_v: 0.0,
            br_cnt_v: 0,
            br_sum_all: 0.0,
            br_cnt_all: 0,
            bl_sum_v: 0.0,
            bl_cnt_v: 0,
            bl_sum_all: 0.0,
            bl_cnt_all: 0,
            mtp_hist_v: AHashMap::new(),
            mtp_hist_all: AHashMap::new(),
            w_events: 0.0,
            w_bs_true_cnt: 0.0,
            w_br_sum_v: 0.0,
            w_br_cnt_v: 0.0,
            w_br_sum_all: 0.0,
            w_br_cnt_all: 0.0,
            w_bl_sum_v: 0.0,
            w_bl_cnt_v: 0.0,
            w_bl_sum_all: 0.0,
            w_bl_cnt_all: 0.0,
            w_mtp_hist_v: AHashMap::new(),
            w_mtp_hist_all: AHashMap::new(),
        }
    }
}

pub(crate) struct CmcdRollupAccumulator {
    summaries: AHashMap<(i64, String), SummaryAcc>,
    dims: AHashMap<(i64, &'static str, String), DimAcc>,
    sessions: AHashMap<SessionKey, SessionAcc>,
    emit_weighted: bool,
}

impl CmcdRollupAccumulator {
    pub(crate) fn new(emit_weighted: bool) -> Self {
        Self {
            summaries: AHashMap::new(),
            dims: AHashMap::new(),
            sessions: AHashMap::new(),
            emit_weighted,
        }
    }

    pub(crate) fn push_row(
        &mut self,
        row: &PreparedRow,
        event_ms: i64,
    ) -> Result<(), &'static str> {
        let Some(JsonValue::Obj(cm)) = row.event.get("cmcd") else {
            return Ok(());
        };
        let sid = {
            let primary = cmcd_str(cm, "sid");
            if !primary.is_empty() {
                primary
            } else {
                cmcd_str(cm, "cmcd_sid")
            }
        };
        // Match cmcd.py _cmcd_scope event predicate.
        let has_event = !sid.is_empty()
            || cm.contains_key("br")
            || cm.contains_key("bl")
            || cm.contains_key("ot");
        if !has_event {
            return Ok(());
        }
        let w = if self.emit_weighted {
            request_sample_weight(row)
        } else {
            1.0
        };
        let bkt_ms = event_ms.div_euclid(60_000) * 60_000;
        let cid = cmcd_str(cm, "cid");
        let ot = cmcd_str(cm, "ot");
        let sf = cmcd_str(cm, "sf");
        let st = cmcd_str(cm, "st");
        let is_video = ot == "v";
        let bl = finite_float(cm.get("bl"));
        let br = finite_float(cm.get("br"));
        let mtp = finite_float(cm.get("mtp"));
        let tb = finite_float(cm.get("tb"));
        let bs = cmcd_bool(cm, "bs");
        let su = cmcd_bool(cm, "su");
        let country = match row.event.get("country") {
            Some(JsonValue::Str(s)) => py_strip(s),
            _ => "",
        };
        let asn = parse_cmcd_asn(row.event.get("asn"))?.unwrap_or(0);

        let mut pres = 0u32;
        if bl.is_some() {
            pres |= PRES_BL;
        }
        if br.is_some() {
            pres |= PRES_BR;
        }
        if bs.is_some() {
            pres |= PRES_BS;
        }
        if mtp.is_some() {
            pres |= PRES_MTP;
        }
        if !ot.is_empty() {
            pres |= PRES_OT;
        }
        if !sf.is_empty() {
            pres |= PRES_SF;
        }
        if !st.is_empty() {
            pres |= PRES_ST;
        }
        if su.is_some() {
            pres |= PRES_SU;
        }
        if tb.is_some() {
            pres |= PRES_TB;
        }
        if !cid.is_empty() {
            pres |= PRES_CID;
        }
        if !country.is_empty() {
            pres |= PRES_COUNTRY;
        }
        if asn > 0 {
            pres |= PRES_ASN;
        }
        if sid.is_empty() {
            pres |= PRES_MISSING_SID;
        }

        let bs_true = (bs == Some(true)) as u64;
        let su_true = (su == Some(true)) as u64;

        let sum_acc = self.summaries.entry((bkt_ms, ot.to_owned())).or_default();
        sum_acc.events += 1;
        sum_acc.presence_bits |= pres;
        sum_acc.bs_true_cnt += bs_true;
        sum_acc.su_true_cnt += su_true;
        if self.emit_weighted {
            sum_acc.w_events += w;
            if bs == Some(true) {
                sum_acc.w_bs_true_cnt += w;
            }
            if su == Some(true) {
                sum_acc.w_su_true_cnt += w;
            }
        }
        if let Some(br_v) = br {
            sum_acc.br_sum += br_v;
            sum_acc.br_cnt += 1;
            if self.emit_weighted {
                sum_acc.w_br_sum += w * br_v;
                sum_acc.w_br_cnt += w;
            }
            if let Some(tb_v) = tb.filter(|&x| x > 0.0) {
                let util = br_v / tb_v;
                sum_acc.util_sum += util;
                sum_acc.util_cnt += 1;
                if self.emit_weighted {
                    sum_acc.w_util_sum += w * util;
                    sum_acc.w_util_cnt += w;
                }
            }
        }
        if let Some(bl_v) = bl {
            sum_acc.bl_sum += bl_v;
            sum_acc.bl_cnt += 1;
            if self.emit_weighted {
                sum_acc.w_bl_sum += w * bl_v;
                sum_acc.w_bl_cnt += w;
            }
            if let Some(slot) = log_hist_slot_u16(bl_v) {
                *sum_acc.bl_hist.entry(slot).or_insert(0) += 1;
                if self.emit_weighted {
                    *sum_acc.w_bl_hist.entry(slot).or_insert(0.0) += w;
                }
            }
        }
        let mtp_slot = mtp.and_then(log_hist_slot_u16);
        if let Some(slot) = mtp_slot {
            *sum_acc.mtp_hist.entry(slot).or_insert(0) += 1;
            if self.emit_weighted {
                *sum_acc.w_mtp_hist.entry(slot).or_insert(0.0) += w;
            }
        }

        if !ot.is_empty() {
            let d = self.dims.entry((bkt_ms, "ot", ot.to_owned())).or_default();
            d.request_count += 1;
            if self.emit_weighted {
                d.w_request_count += w;
            }
        }
        if !sf.is_empty() {
            let d = self.dims.entry((bkt_ms, "sf", sf.to_owned())).or_default();
            d.request_count += 1;
            if self.emit_weighted {
                d.w_request_count += w;
            }
        }
        if !st.is_empty() {
            let d = self.dims.entry((bkt_ms, "st", st.to_owned())).or_default();
            d.request_count += 1;
            if self.emit_weighted {
                d.w_request_count += w;
            }
        }
        let mut ladder_bit = 0u16;
        if let Some(br_v) = br.filter(|&x| x > 0.0) {
            if is_video || ot.is_empty() {
                let tier = ladder_tier(br_v);
                let val = if is_video {
                    ladder_bit = 1u16 << (tier - 1);
                    tier.to_string()
                } else {
                    ladder_bit = 1u16 << (tier + 4);
                    format!("all:{tier}")
                };
                let d_acc = self.dims.entry((bkt_ms, "ladder", val)).or_default();
                d_acc.request_count += 1;
                d_acc.bs_true_cnt += bs_true;
                d_acc.br_sum += br_v;
                d_acc.br_cnt += 1;
                if self.emit_weighted {
                    d_acc.w_request_count += w;
                    if bs == Some(true) {
                        d_acc.w_bs_true_cnt += w;
                    }
                    d_acc.w_br_sum += w * br_v;
                    d_acc.w_br_cnt += w;
                }
            }
        }

        if !sid.is_empty() {
            let sid_h = blake2b_64_be(sid.as_bytes());
            let key = (
                bkt_ms,
                sid_h,
                cid.to_owned(),
                country.to_owned(),
                asn,
                sf.to_owned(),
                st.to_owned(),
            );
            let s_acc = self
                .sessions
                .entry(key)
                .or_insert_with(|| SessionAcc::new(event_ms));
            s_acc.first_ts_ms = s_acc.first_ts_ms.min(event_ms);
            s_acc.last_ts_ms = s_acc.last_ts_ms.max(event_ms);
            s_acc.events += 1;
            s_acc.bs_true_cnt += bs_true;
            s_acc.ladder_mask |= ladder_bit;
            if self.emit_weighted {
                s_acc.w_events += w;
                if bs == Some(true) {
                    s_acc.w_bs_true_cnt += w;
                }
            }
            if let Some(br_v) = br {
                s_acc.br_sum_all += br_v;
                s_acc.br_cnt_all += 1;
                if self.emit_weighted {
                    s_acc.w_br_sum_all += w * br_v;
                    s_acc.w_br_cnt_all += w;
                }
                if is_video {
                    s_acc.br_sum_v += br_v;
                    s_acc.br_cnt_v += 1;
                    if self.emit_weighted {
                        s_acc.w_br_sum_v += w * br_v;
                        s_acc.w_br_cnt_v += w;
                    }
                }
            }
            if let Some(bl_v) = bl {
                s_acc.bl_sum_all += bl_v;
                s_acc.bl_cnt_all += 1;
                if self.emit_weighted {
                    s_acc.w_bl_sum_all += w * bl_v;
                    s_acc.w_bl_cnt_all += w;
                }
                if is_video {
                    s_acc.bl_sum_v += bl_v;
                    s_acc.bl_cnt_v += 1;
                    if self.emit_weighted {
                        s_acc.w_bl_sum_v += w * bl_v;
                        s_acc.w_bl_cnt_v += w;
                    }
                }
            }
            if let Some(slot) = mtp_slot {
                *s_acc.mtp_hist_all.entry(slot).or_insert(0) += 1;
                if self.emit_weighted {
                    *s_acc.w_mtp_hist_all.entry(slot).or_insert(0.0) += w;
                }
                if is_video {
                    *s_acc.mtp_hist_v.entry(slot).or_insert(0) += 1;
                    if self.emit_weighted {
                        *s_acc.w_mtp_hist_v.entry(slot).or_insert(0.0) += w;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish(
        self,
        service_id: &str,
        derived_uuids: &AHashMap<String, [u8; 16]>,
        zstd_level: i32,
        out: &mut Vec<DerivedRbOutput>,
    ) -> Result<(), &'static str> {
        let sem_ver = if self.emit_weighted {
            CMCD_ROLLUP_WEIGHTED_SEMANTIC_VERSION
        } else {
            CMCD_ROLLUP_SEMANTIC_VERSION
        };
        if let Some(uuid_rb) = derived_uuids.get("cmcd_summary").copied() {
            let mut rows: Vec<((i64, String), SummaryAcc)> = self.summaries.into_iter().collect();
            rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            let mut rb = Vec::with_capacity(rows.len() * 256);
            let mut dw = DigestWriter::new();
            let mut min_ms = i64::MAX;
            let mut max_ms = i64::MIN;
            let count = rows.len();
            for ((bkt_ms, ot), acc) in &rows {
                let bkt_iso = format_bucket_iso(*bkt_ms);
                write_str(&mut rb, service_id);
                write_rb_dt_s(&mut rb, *bkt_ms)?;
                write_str(&mut rb, ot);
                rb.push(sem_ver);
                rb.extend_from_slice(&acc.events.to_le_bytes());
                rb.extend_from_slice(&acc.presence_bits.to_le_bytes());
                rb.extend_from_slice(&acc.bs_true_cnt.to_le_bytes());
                rb.extend_from_slice(&acc.su_true_cnt.to_le_bytes());
                write_rb_f64(&mut rb, acc.br_sum)?;
                rb.extend_from_slice(&acc.br_cnt.to_le_bytes());
                write_rb_f64(&mut rb, acc.bl_sum)?;
                rb.extend_from_slice(&acc.bl_cnt.to_le_bytes());
                write_rb_f64(&mut rb, acc.util_sum)?;
                rb.extend_from_slice(&acc.util_cnt.to_le_bytes());
                write_rb_map_u16_u64(&mut rb, &acc.bl_hist);
                write_rb_map_u16_u64(&mut rb, &acc.mtp_hist);
                if self.emit_weighted {
                    write_rb_f64(&mut rb, acc.w_events)?;
                    write_rb_f64(&mut rb, acc.w_bs_true_cnt)?;
                    write_rb_f64(&mut rb, acc.w_su_true_cnt)?;
                    write_rb_f64(&mut rb, acc.w_br_sum)?;
                    write_rb_f64(&mut rb, acc.w_br_cnt)?;
                    write_rb_f64(&mut rb, acc.w_bl_sum)?;
                    write_rb_f64(&mut rb, acc.w_bl_cnt)?;
                    write_rb_f64(&mut rb, acc.w_util_sum)?;
                    write_rb_f64(&mut rb, acc.w_util_cnt)?;
                    write_rb_map_u16_f64(&mut rb, &acc.w_bl_hist)?;
                    write_rb_map_u16_f64(&mut rb, &acc.w_mtp_hist)?;
                }
                rb.extend_from_slice(&uuid_rb);
                rb.push(2u8);

                dw.begin_row();
                dw.u64_field("bl_cnt", acc.bl_cnt);
                dw.map_u16_u64_field("bl_hist", &acc.bl_hist);
                dw.f64_field("bl_sum", acc.bl_sum);
                dw.u64_field("br_cnt", acc.br_cnt);
                dw.f64_field("br_sum", acc.br_sum);
                dw.u64_field("bs_true_cnt", acc.bs_true_cnt);
                dw.str_field("bucket_start", &bkt_iso);
                dw.u64_field("events", acc.events);
                dw.map_u16_u64_field("mtp_hist", &acc.mtp_hist);
                dw.str_field("ot", ot);
                dw.u64_field("presence_bits", acc.presence_bits as u64);
                dw.u64_field("semantic_version", sem_ver as u64);
                dw.u64_field("su_true_cnt", acc.su_true_cnt);
                dw.u64_field("util_cnt", acc.util_cnt);
                dw.f64_field("util_sum", acc.util_sum);
                if self.emit_weighted {
                    dw.f64_field("w_bl_cnt", acc.w_bl_cnt);
                    dw.map_u16_f64_field("w_bl_hist", &acc.w_bl_hist);
                    dw.f64_field("w_bl_sum", acc.w_bl_sum);
                    dw.f64_field("w_br_cnt", acc.w_br_cnt);
                    dw.f64_field("w_br_sum", acc.w_br_sum);
                    dw.f64_field("w_bs_true_cnt", acc.w_bs_true_cnt);
                    dw.f64_field("w_events", acc.w_events);
                    dw.map_u16_f64_field("w_mtp_hist", &acc.w_mtp_hist);
                    dw.f64_field("w_su_true_cnt", acc.w_su_true_cnt);
                    dw.f64_field("w_util_cnt", acc.w_util_cnt);
                    dw.f64_field("w_util_sum", acc.w_util_sum);
                }
                dw.end_row();
                min_ms = min_ms.min(*bkt_ms);
                max_ms = max_ms.max(*bkt_ms);
            }
            if let Some(res) = finalize_derived_output_weighted(
                "cmcd_summary",
                dw,
                rb,
                count,
                min_ms,
                max_ms,
                None,
                zstd_level,
                self.emit_weighted,
            )? {
                out.push(res);
            }
        }

        if let Some(uuid_rb) = derived_uuids.get("cmcd_dims").copied() {
            let mut rows: Vec<((i64, &'static str, String), DimAcc)> =
                self.dims.into_iter().collect();
            rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            let mut rb = Vec::with_capacity(rows.len() * 128);
            let mut dw = DigestWriter::new();
            let mut min_ms = i64::MAX;
            let mut max_ms = i64::MIN;
            let count = rows.len();
            for ((bkt_ms, dim, val), acc) in &rows {
                let bkt_iso = format_bucket_iso(*bkt_ms);
                write_str(&mut rb, service_id);
                write_rb_dt_s(&mut rb, *bkt_ms)?;
                write_str(&mut rb, dim);
                write_str(&mut rb, val);
                rb.push(sem_ver);
                rb.extend_from_slice(&acc.request_count.to_le_bytes());
                rb.extend_from_slice(&acc.bs_true_cnt.to_le_bytes());
                write_rb_f64(&mut rb, acc.br_sum)?;
                rb.extend_from_slice(&acc.br_cnt.to_le_bytes());
                if self.emit_weighted {
                    write_rb_f64(&mut rb, acc.w_request_count)?;
                    write_rb_f64(&mut rb, acc.w_bs_true_cnt)?;
                    write_rb_f64(&mut rb, acc.w_br_sum)?;
                    write_rb_f64(&mut rb, acc.w_br_cnt)?;
                }
                rb.extend_from_slice(&uuid_rb);
                rb.push(2u8);

                dw.begin_row();
                dw.u64_field("br_cnt", acc.br_cnt);
                dw.f64_field("br_sum", acc.br_sum);
                dw.u64_field("bs_true_cnt", acc.bs_true_cnt);
                dw.str_field("bucket_start", &bkt_iso);
                dw.str_field("dimension", dim);
                dw.u64_field("request_count", acc.request_count);
                dw.u64_field("semantic_version", sem_ver as u64);
                dw.str_field("value", val);
                if self.emit_weighted {
                    dw.f64_field("w_br_cnt", acc.w_br_cnt);
                    dw.f64_field("w_br_sum", acc.w_br_sum);
                    dw.f64_field("w_bs_true_cnt", acc.w_bs_true_cnt);
                    dw.f64_field("w_request_count", acc.w_request_count);
                }
                dw.end_row();
                min_ms = min_ms.min(*bkt_ms);
                max_ms = max_ms.max(*bkt_ms);
            }
            if let Some(res) = finalize_derived_output_weighted(
                "cmcd_dims",
                dw,
                rb,
                count,
                min_ms,
                max_ms,
                None,
                zstd_level,
                self.emit_weighted,
            )? {
                out.push(res);
            }
        }

        if let Some(uuid_rb) = derived_uuids.get("cmcd_session_minute").copied() {
            let mut rows: Vec<(SessionKey, SessionAcc)> = self.sessions.into_iter().collect();
            rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            let mut rb = Vec::with_capacity(rows.len() * 288);
            let mut dw = DigestWriter::new();
            let mut min_ms = i64::MAX;
            let mut max_ms = i64::MIN;
            let count = rows.len();
            for ((bkt_ms, sid_h, cid, country, asn, sf, st), acc) in &rows {
                let bkt_iso = format_bucket_iso(*bkt_ms);
                write_str(&mut rb, service_id);
                write_rb_dt_s(&mut rb, *bkt_ms)?;
                rb.extend_from_slice(&sid_h.to_le_bytes());
                write_str(&mut rb, cid);
                write_str(&mut rb, country);
                rb.extend_from_slice(&asn.to_le_bytes());
                write_str(&mut rb, sf);
                write_str(&mut rb, st);
                rb.push(sem_ver);
                rb.extend_from_slice(&acc.first_ts_ms.to_le_bytes());
                rb.extend_from_slice(&acc.last_ts_ms.to_le_bytes());
                rb.extend_from_slice(&acc.events.to_le_bytes());
                rb.extend_from_slice(&acc.bs_true_cnt.to_le_bytes());
                write_rb_u16(&mut rb, acc.ladder_mask);
                write_rb_f64(&mut rb, acc.br_sum_v)?;
                rb.extend_from_slice(&acc.br_cnt_v.to_le_bytes());
                write_rb_f64(&mut rb, acc.br_sum_all)?;
                rb.extend_from_slice(&acc.br_cnt_all.to_le_bytes());
                write_rb_f64(&mut rb, acc.bl_sum_v)?;
                rb.extend_from_slice(&acc.bl_cnt_v.to_le_bytes());
                write_rb_f64(&mut rb, acc.bl_sum_all)?;
                rb.extend_from_slice(&acc.bl_cnt_all.to_le_bytes());
                write_rb_map_u16_u64(&mut rb, &acc.mtp_hist_v);
                write_rb_map_u16_u64(&mut rb, &acc.mtp_hist_all);
                if self.emit_weighted {
                    write_rb_f64(&mut rb, acc.w_events)?;
                    write_rb_f64(&mut rb, acc.w_bs_true_cnt)?;
                    write_rb_f64(&mut rb, acc.w_br_sum_v)?;
                    write_rb_f64(&mut rb, acc.w_br_cnt_v)?;
                    write_rb_f64(&mut rb, acc.w_br_sum_all)?;
                    write_rb_f64(&mut rb, acc.w_br_cnt_all)?;
                    write_rb_f64(&mut rb, acc.w_bl_sum_v)?;
                    write_rb_f64(&mut rb, acc.w_bl_cnt_v)?;
                    write_rb_f64(&mut rb, acc.w_bl_sum_all)?;
                    write_rb_f64(&mut rb, acc.w_bl_cnt_all)?;
                    write_rb_map_u16_f64(&mut rb, &acc.w_mtp_hist_v)?;
                    write_rb_map_u16_f64(&mut rb, &acc.w_mtp_hist_all)?;
                }
                rb.extend_from_slice(&uuid_rb);
                rb.push(2u8);

                dw.begin_row();
                dw.u64_field("asn", *asn as u64);
                dw.u64_field("bl_cnt_all", acc.bl_cnt_all);
                dw.u64_field("bl_cnt_v", acc.bl_cnt_v);
                dw.f64_field("bl_sum_all", acc.bl_sum_all);
                dw.f64_field("bl_sum_v", acc.bl_sum_v);
                dw.u64_field("br_cnt_all", acc.br_cnt_all);
                dw.u64_field("br_cnt_v", acc.br_cnt_v);
                dw.f64_field("br_sum_all", acc.br_sum_all);
                dw.f64_field("br_sum_v", acc.br_sum_v);
                dw.u64_field("bs_true_cnt", acc.bs_true_cnt);
                dw.str_field("bucket_start", &bkt_iso);
                dw.str_field("cid", cid);
                dw.str_field("country", country);
                dw.u64_field("events", acc.events);
                dw.i64_field("first_ts_ms", acc.first_ts_ms);
                dw.u64_field("ladder_mask", acc.ladder_mask as u64);
                dw.i64_field("last_ts_ms", acc.last_ts_ms);
                dw.map_u16_u64_field("mtp_hist_all", &acc.mtp_hist_all);
                dw.map_u16_u64_field("mtp_hist_v", &acc.mtp_hist_v);
                dw.u64_field("semantic_version", sem_ver as u64);
                dw.str_field("sf", sf);
                dw.u64_field("sid_h", *sid_h);
                dw.str_field("st", st);
                if self.emit_weighted {
                    dw.f64_field("w_bl_cnt_all", acc.w_bl_cnt_all);
                    dw.f64_field("w_bl_cnt_v", acc.w_bl_cnt_v);
                    dw.f64_field("w_bl_sum_all", acc.w_bl_sum_all);
                    dw.f64_field("w_bl_sum_v", acc.w_bl_sum_v);
                    dw.f64_field("w_br_cnt_all", acc.w_br_cnt_all);
                    dw.f64_field("w_br_cnt_v", acc.w_br_cnt_v);
                    dw.f64_field("w_br_sum_all", acc.w_br_sum_all);
                    dw.f64_field("w_br_sum_v", acc.w_br_sum_v);
                    dw.f64_field("w_bs_true_cnt", acc.w_bs_true_cnt);
                    dw.f64_field("w_events", acc.w_events);
                    dw.map_u16_f64_field("w_mtp_hist_all", &acc.w_mtp_hist_all);
                    dw.map_u16_f64_field("w_mtp_hist_v", &acc.w_mtp_hist_v);
                }
                dw.end_row();
                min_ms = min_ms.min(*bkt_ms);
                max_ms = max_ms.max(*bkt_ms);
            }
            if let Some(res) = finalize_derived_output_weighted(
                "cmcd_session_minute",
                dw,
                rb,
                count,
                min_ms,
                max_ms,
                None,
                zstd_level,
                self.emit_weighted,
            )? {
                out.push(res);
            }
        }
        Ok(())
    }
}
