//! 30-minute session gap bucket encoder for `session_gap_buckets`.

use crate::derived_rb::{
    finalize_derived_output_weighted, write_rb_dt_s, write_rb_f64, DerivedRbOutput, DigestWriter,
};
use crate::phase_b::parse_ch_ipv6_or_null;
use crate::projections::format_bucket_iso;
use crate::write_str;
use ahash::AHashMap;
use std::net::Ipv6Addr;

const GAP_BUCKET_MS: i64 = 1_800_000;

type GapBucketKey = (i64, u8, [u8; 16], String);

struct GapBucketAcc {
    b_min_ms: i64,
    b_max_ms: i64,
    b_reqs: u64,
    w_b_reqs: f64,
}

impl GapBucketAcc {
    #[inline]
    fn new(event_ms: i64) -> Self {
        Self {
            b_min_ms: event_ms,
            b_max_ms: event_ms,
            b_reqs: 0,
            w_b_reqs: 0.0,
        }
    }
}

pub(crate) struct SessionRollupAccumulator {
    buckets: AHashMap<GapBucketKey, GapBucketAcc>,
    emit_weighted: bool,
}

impl SessionRollupAccumulator {
    pub(crate) fn new(emit_weighted: bool) -> Self {
        Self {
            buckets: AHashMap::new(),
            emit_weighted,
        }
    }

    #[inline]
    pub(crate) fn push_row(&mut self, client_ip: &str, ja4: &str, event_ms: i64, weight: f64) {
        let gap_bucket_ms = event_ms.div_euclid(GAP_BUCKET_MS) * GAP_BUCKET_MS;
        let (has_ip, ip_octets) = match parse_ch_ipv6_or_null(client_ip) {
            Some(octets) => (1u8, octets),
            None => (0u8, [0u8; 16]),
        };
        let key = (gap_bucket_ms, has_ip, ip_octets, ja4.to_owned());
        let acc = self
            .buckets
            .entry(key)
            .or_insert_with(|| GapBucketAcc::new(event_ms));
        acc.b_min_ms = acc.b_min_ms.min(event_ms);
        acc.b_max_ms = acc.b_max_ms.max(event_ms);
        acc.b_reqs += 1;
        if self.emit_weighted {
            acc.w_b_reqs += weight;
        }
    }

    pub(crate) fn finish(
        self,
        service_id: &str,
        uuid_rb: &[u8; 16],
        zstd_level: i32,
    ) -> Result<Option<DerivedRbOutput>, &'static str> {
        let mut rows: Vec<(GapBucketKey, GapBucketAcc)> = self.buckets.into_iter().collect();
        rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut rb = Vec::with_capacity(rows.len() * 112);
        let mut dw = DigestWriter::new();
        let mut min_ms = i64::MAX;
        let mut max_ms = i64::MIN;
        let count = rows.len();
        for ((gap_bucket_ms, has_ip, ip_octets, ja4), acc) in &rows {
            let bkt_iso = format_bucket_iso(*gap_bucket_ms);
            let ip_text = if *has_ip == 0 {
                String::new()
            } else {
                Ipv6Addr::from(*ip_octets).to_string()
            };

            write_str(&mut rb, service_id);
            write_rb_dt_s(&mut rb, *gap_bucket_ms)?;
            rb.push(*has_ip);
            rb.extend_from_slice(ip_octets);
            write_str(&mut rb, ja4);
            rb.extend_from_slice(&acc.b_min_ms.to_le_bytes());
            rb.extend_from_slice(&acc.b_max_ms.to_le_bytes());
            rb.extend_from_slice(&acc.b_reqs.to_le_bytes());
            if self.emit_weighted {
                write_rb_f64(&mut rb, acc.w_b_reqs)?;
            }
            rb.extend_from_slice(uuid_rb);
            rb.push(2u8);

            dw.begin_row();
            dw.i64_field("b_max_ms", acc.b_max_ms);
            dw.i64_field("b_min_ms", acc.b_min_ms);
            dw.u64_field("b_reqs", acc.b_reqs);
            dw.str_field("client_ip", &ip_text);
            dw.str_field("gap_bucket", &bkt_iso);
            dw.u64_field("has_ip", *has_ip as u64);
            dw.str_field("ja4", ja4);
            if self.emit_weighted {
                dw.f64_field("w_b_reqs", acc.w_b_reqs);
            }
            dw.end_row();

            min_ms = min_ms.min(*gap_bucket_ms);
            max_ms = max_ms.max(*gap_bucket_ms);
        }
        finalize_derived_output_weighted(
            "session_gap_buckets",
            dw,
            rb,
            count,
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
    use super::*;

    fn read_varuint(buf: &[u8], pos: &mut usize) -> usize {
        let mut val = 0usize;
        let mut shift = 0u32;
        loop {
            let b = buf[*pos];
            *pos += 1;
            val |= ((b & 0x7f) as usize) << shift;
            if b < 0x80 {
                return val;
            }
            shift += 7;
        }
    }

    fn read_str<'a>(buf: &'a [u8], pos: &mut usize) -> &'a str {
        let n = read_varuint(buf, pos);
        let s = std::str::from_utf8(&buf[*pos..*pos + n]).unwrap();
        *pos += n;
        s
    }

    #[test]
    fn merges_within_30m_bucket_and_separates_missing_ip_from_unspecified_ipv6() {
        let mut acc = SessionRollupAccumulator::new(false);
        let base = 1_797_793_200_000i64; // 2026-12-20T19:00:00Z
        acc.push_row("198.51.100.1", "t13d", base + 5_000, 1.0);
        acc.push_row("198.51.100.1", "t13d", base + 1_799_999, 1.0);
        acc.push_row("198.51.100.1", "t13d", base + 1_800_000, 1.0);
        acc.push_row("", "j-miss", base + 1_000, 1.0);
        acc.push_row("not-an-ip", "j-miss", base + 2_000, 1.0);
        acc.push_row("::", "j-miss", base + 3_000, 1.0);
        acc.push_row("2001:db8::1", "", base + 4_000, 1.0);

        let uuid_rb = [0x11u8; 16];
        let out = acc.finish("svc-1", &uuid_rb, 1).unwrap().unwrap();
        assert_eq!(out.domain, "session_gap_buckets");
        assert_eq!(out.row_count, 5);
        assert!(out.digest.starts_with("sha256:"));

        let raw = zstd::bulk::decompress(&out.zstd_blob, out.uncomp_bytes).unwrap();
        let mut pos = 0usize;
        let mut decoded = Vec::new();
        for _ in 0..out.row_count {
            let svc = read_str(&raw, &mut pos).to_owned();
            let bkt = u32::from_le_bytes(raw[pos..pos + 4].try_into().unwrap());
            pos += 4;
            let has_ip = raw[pos];
            pos += 1;
            let ip: [u8; 16] = raw[pos..pos + 16].try_into().unwrap();
            pos += 16;
            let ja4 = read_str(&raw, &mut pos).to_owned();
            let b_min = i64::from_le_bytes(raw[pos..pos + 8].try_into().unwrap());
            pos += 8;
            let b_max = i64::from_le_bytes(raw[pos..pos + 8].try_into().unwrap());
            pos += 8;
            let b_reqs = u64::from_le_bytes(raw[pos..pos + 8].try_into().unwrap());
            pos += 8;
            let bid: [u8; 16] = raw[pos..pos + 16].try_into().unwrap();
            pos += 16;
            let state = raw[pos];
            pos += 1;
            assert_eq!(svc, "svc-1");
            assert_eq!(bid, uuid_rb);
            assert_eq!(state, 2);
            decoded.push((
                bkt,
                has_ip,
                Ipv6Addr::from(ip).to_string(),
                ja4,
                b_min,
                b_max,
                b_reqs,
            ));
        }
        assert_eq!(pos, raw.len());
        assert_eq!(
            decoded,
            vec![
                (
                    1_797_793_200,
                    0,
                    "::".to_owned(),
                    "j-miss".to_owned(),
                    base + 1_000,
                    base + 2_000,
                    2
                ),
                (
                    1_797_793_200,
                    1,
                    "::".to_owned(),
                    "j-miss".to_owned(),
                    base + 3_000,
                    base + 3_000,
                    1
                ),
                (
                    1_797_793_200,
                    1,
                    "::ffff:198.51.100.1".to_owned(),
                    "t13d".to_owned(),
                    base + 5_000,
                    base + 1_799_999,
                    2
                ),
                (
                    1_797_793_200,
                    1,
                    "2001:db8::1".to_owned(),
                    "".to_owned(),
                    base + 4_000,
                    base + 4_000,
                    1
                ),
                (
                    1_797_795_000,
                    1,
                    "::ffff:198.51.100.1".to_owned(),
                    "t13d".to_owned(),
                    base + 1_800_000,
                    base + 1_800_000,
                    1
                ),
            ]
        );
    }

    #[test]
    fn weighted_mode_accumulates_w_b_reqs_and_sets_weighted_flag() {
        let mut acc = SessionRollupAccumulator::new(true);
        let base = 1_797_793_200_000i64;
        acc.push_row("198.51.100.1", "t13d", base + 1_000, 4.0);
        acc.push_row("198.51.100.1", "t13d", base + 2_000, 2.5);
        let uuid_rb = [0x22u8; 16];
        let out = acc.finish("svc-w", &uuid_rb, 1).unwrap().unwrap();
        assert!(out.weighted);
        let raw = zstd::bulk::decompress(&out.zstd_blob, out.uncomp_bytes).unwrap();
        let mut pos = 0usize;
        assert_eq!(read_str(&raw, &mut pos), "svc-w");
        pos += 4 + 1 + 16;
        assert_eq!(read_str(&raw, &mut pos), "t13d");
        pos += 8 + 8;
        let b_reqs = u64::from_le_bytes(raw[pos..pos + 8].try_into().unwrap());
        pos += 8;
        let w_b_reqs = f64::from_le_bytes(raw[pos..pos + 8].try_into().unwrap());
        pos += 8;
        assert_eq!(b_reqs, 2);
        assert_eq!(w_b_reqs, 6.5);
        assert_eq!(&raw[pos..pos + 16], &uuid_rb);
        assert_eq!(raw[pos + 16], 2);
        assert_eq!(pos + 17, raw.len());
    }
}
