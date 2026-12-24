use super::{
    keys::Unit,
    merge::{
        group_index, merge_cell, Acc, Cell, FieldAcc, FieldVal, GroupAcc, JoinHead, Op, PivotAcc,
        SampleRow, SessionKey, ShieldJoin, EDGE_SEGMENTS, EDGE_SEGMENT_CAP, GROUPS,
        MAX_EDGE_PREFIXES, OV_COLS, PENDING_ROUTES, SESSION_COLS, TS_COLS,
    },
};
use crate::ingest::{
    convert::FastMap,
    hist::Hist,
    summary::{self, Hll},
};
use std::collections::{btree_map::Entry, BTreeMap};

pub(super) const PARTIAL_MAGIC: &[u8; 5] = b"FLPB\x0b";
/// A packed partial: [`PACKED_MAGIC`], the object count (u32 LE) and the raw length (u64 LE),
/// then the first slice of the zstd-compressed [`PARTIAL_MAGIC`] body; the rest follows in
/// [`part_key`] objects, each at most the CDN read limit.
pub(super) const PACKED_MAGIC: &[u8; 5] = b"FLPB\x04";
pub(super) const PACKED_HEAD: usize = PACKED_MAGIC.len() + 4 + 8;
/// A raw partial is a few times its bundle; larger means a corrupt length.
/// `absorb_reader` streams without allocating the raw body, so 256 MiB accommodates
/// multi-level packed nodes while rejecting corrupt length headers on both write and read.
pub(super) const PARTIAL_RAW_MAX: u64 = 256 << 20;
/// Cap packed partial chunk objects at 4 MiB (matches `storage::RETRYABLE_PAYLOAD_LIMIT`, half of
/// `CDN_READ_LIMIT`) so single PUTs stay well within Compute Wasm memory headroom.
pub(super) const PARTIAL_PART_LIMIT: usize = 4 * 1024 * 1024;

pub(super) fn is_partial_unreadable(error: &str) -> bool {
    error == "partial_unreadable" || error.starts_with("partial_unreadable:")
}

pub(super) fn pack_partial_chunks(
    raw_len: usize,
    mut rest: &[u8],
    limit: usize,
) -> Result<Vec<Vec<u8>>, String> {
    if raw_len as u64 > PARTIAL_RAW_MAX {
        return Err("partial_raw_too_large".into());
    }
    if limit <= PACKED_HEAD {
        return Err("partial_encode_failed".into());
    }
    let mut objects = Vec::new();
    let mut head = Vec::with_capacity(limit.min(PACKED_HEAD + rest.len()));
    head.extend_from_slice(PACKED_MAGIC);
    head.extend_from_slice(&[0; 4]);
    head.extend_from_slice(&(raw_len as u64).to_le_bytes());
    let mut object = head;
    loop {
        let take = rest.len().min(limit - object.len());
        object.extend_from_slice(&rest[..take]);
        rest = &rest[take..];
        objects.push(object);
        if rest.is_empty() {
            break;
        }
        object = Vec::with_capacity(limit.min(rest.len()));
    }
    let count = u32::try_from(objects.len()).map_err(|_| "partial_encode_failed")?;
    objects[0][PACKED_MAGIC.len()..PACKED_MAGIC.len() + 4].copy_from_slice(&count.to_le_bytes());
    Ok(objects)
}

pub(super) fn pack_partial_split(
    raw_len: usize,
    packed: Vec<u8>,
    limit: usize,
) -> Result<Vec<Vec<u8>>, String> {
    pack_partial_chunks(raw_len, &packed, limit)
}

/// Compresses an encoded partial and splits it into objects of at most `limit` bytes, head first.
#[cfg(test)]
pub(super) fn pack_partial(raw: &[u8], limit: usize) -> Result<Vec<Vec<u8>>, String> {
    let packed = zstd::bulk::compress(raw, 1).map_err(|_| "partial_encode_failed")?;
    pack_partial_split(raw.len(), packed, limit)
}

/// Compresses an owned encoded partial, dropping `raw` before splitting `packed` across objects.
pub(super) fn pack_partial_owned(raw: Vec<u8>, limit: usize) -> Result<Vec<Vec<u8>>, String> {
    let raw_len = raw.len();
    let packed = zstd::bulk::compress(&raw, 1).map_err(|_| "partial_encode_failed")?;
    drop(raw);
    pack_partial_split(raw_len, packed, limit)
}

pub(super) trait PartialSink {
    fn put(&mut self, bytes: &[u8]) -> Result<(), String>;
}

impl PartialSink for Vec<u8> {
    fn put(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.extend_from_slice(bytes);
        Ok(())
    }
}

pub(super) struct ChunkedSink {
    limit: usize,
    objects: Vec<Vec<u8>>,
    current: Vec<u8>,
}

impl ChunkedSink {
    pub(super) fn new(limit: usize) -> Result<Self, String> {
        if limit <= PACKED_HEAD {
            return Err("partial_encode_failed".into());
        }
        Ok(Self {
            limit,
            objects: Vec::new(),
            current: vec![0u8; PACKED_HEAD],
        })
    }

    pub(super) fn finish(mut self, raw_len: usize) -> Result<Vec<Vec<u8>>, String> {
        if self.objects.is_empty() || !self.current.is_empty() {
            self.objects.push(self.current);
        }
        let count = u32::try_from(self.objects.len()).map_err(|_| "partial_encode_failed")?;
        self.objects[0][..PACKED_MAGIC.len()].copy_from_slice(PACKED_MAGIC);
        self.objects[0][PACKED_MAGIC.len()..PACKED_MAGIC.len() + 4]
            .copy_from_slice(&count.to_le_bytes());
        self.objects[0][PACKED_MAGIC.len() + 4..PACKED_HEAD]
            .copy_from_slice(&(raw_len as u64).to_le_bytes());
        Ok(self.objects)
    }
}

impl std::io::Write for ChunkedSink {
    fn write(&mut self, mut buf: &[u8]) -> std::io::Result<usize> {
        let total = buf.len();
        while !buf.is_empty() {
            if self.current.len() == self.limit {
                let full = std::mem::take(&mut self.current);
                self.objects.push(full);
            }
            let avail = self.limit - self.current.len();
            let take = buf.len().min(avail);
            let need = self.current.len() + take;
            if need > self.current.capacity() {
                let target = need.next_power_of_two().min(self.limit);
                self.current.reserve_exact(target - self.current.len());
            }
            self.current.extend_from_slice(&buf[..take]);
            buf = &buf[take..];
        }
        Ok(total)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(super) struct CountingZstdWriter {
    encoder: std::io::BufWriter<zstd::stream::write::Encoder<'static, ChunkedSink>>,
    raw_len: usize,
}

impl CountingZstdWriter {
    pub(super) fn new(limit: usize) -> Result<Self, String> {
        // Fast level -1 cuts Wasm hash-table memory and CPU during partial streaming.
        let encoder = zstd::stream::write::Encoder::new(ChunkedSink::new(limit)?, -1)
            .map_err(|_| "partial_encode_failed")?;
        Ok(Self {
            encoder: std::io::BufWriter::with_capacity(16 * 1024, encoder),
            raw_len: 0,
        })
    }

    pub(super) fn finish_split(self) -> Result<Vec<Vec<u8>>, String> {
        use std::io::Write;
        if self.raw_len as u64 > PARTIAL_RAW_MAX {
            return Err("partial_raw_too_large".into());
        }
        let mut encoder = self
            .encoder
            .into_inner()
            .map_err(|_| "partial_encode_failed")?;
        encoder.flush().map_err(|_| "partial_encode_failed")?;
        let sink = encoder.finish().map_err(|_| "partial_encode_failed")?;
        sink.finish(self.raw_len)
    }
}

impl PartialSink for CountingZstdWriter {
    fn put(&mut self, bytes: &[u8]) -> Result<(), String> {
        use std::io::Write;
        self.encoder
            .write_all(bytes)
            .map_err(|_| "partial_encode_failed")?;
        self.raw_len = self
            .raw_len
            .checked_add(bytes.len())
            .ok_or("partial_encode_failed")?;
        Ok(())
    }
}

struct ChunkedVecReader {
    chunks: std::collections::VecDeque<Vec<u8>>,
    pos: usize,
}

impl ChunkedVecReader {
    fn new(objects: Vec<Vec<u8>>) -> Self {
        Self {
            chunks: std::collections::VecDeque::from(objects),
            pos: PACKED_HEAD,
        }
    }
}

impl std::io::Read for ChunkedVecReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let Some(front) = self.chunks.front() else {
                return Ok(0);
            };
            if self.pos < front.len() {
                let n = (front.len() - self.pos).min(buf.len());
                buf[..n].copy_from_slice(&front[self.pos..self.pos + n]);
                self.pos += n;
                if self.pos == front.len() {
                    self.chunks.pop_front();
                    self.pos = 0;
                }
                return Ok(n);
            }
            self.chunks.pop_front();
            self.pos = 0;
        }
    }
}

struct SliceChainReader<'a> {
    head: &'a [u8],
    rest: &'a [Vec<u8>],
    idx: usize,
    pos: usize,
}

impl<'a> SliceChainReader<'a> {
    fn new(head: &'a [u8], rest: &'a [Vec<u8>]) -> Self {
        Self {
            head,
            rest,
            idx: 0,
            pos: 0,
        }
    }
}

impl std::io::Read for SliceChainReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let chunk = if self.idx == 0 {
                self.head
            } else if let Some(slice) = self.rest.get(self.idx - 1) {
                slice.as_slice()
            } else {
                return Ok(0);
            };
            if self.pos < chunk.len() {
                let n = (chunk.len() - self.pos).min(buf.len());
                buf[..n].copy_from_slice(&chunk[self.pos..self.pos + n]);
                self.pos += n;
                return Ok(n);
            }
            self.idx += 1;
            self.pos = 0;
        }
    }
}

/// The object count of a packed partial head.
pub(super) fn packed_parts(head: &[u8]) -> Option<usize> {
    if head.len() < PACKED_HEAD || !head.starts_with(PACKED_MAGIC) {
        return None;
    }
    let count = u32::from_le_bytes(head[PACKED_MAGIC.len()..][..4].try_into().ok()?);
    usize::try_from(count).ok().filter(|n| *n > 0)
}

/// The encoded partial from all of a packed partial's objects, head first.
pub(super) fn unpack_partial(objects: &[Vec<u8>]) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let head = objects.first().ok_or("partial_unreadable:missing_head")?;
    if packed_parts(head) != Some(objects.len()) {
        return Err("partial_unreadable:part_count".into());
    }
    let raw_len = u64::from_le_bytes(
        head[PACKED_MAGIC.len() + 4..PACKED_HEAD]
            .try_into()
            .unwrap(),
    );
    if raw_len > PARTIAL_RAW_MAX {
        return Err("partial_unreadable:raw_len_max".into());
    }
    let mut decoder = zstd::stream::read::Decoder::new(SliceChainReader::new(
        &head[PACKED_HEAD..],
        &objects[1..],
    ))
    .map_err(|_| "partial_unreadable:zstd_init".to_string())?;
    let mut raw = Vec::with_capacity((raw_len as usize).min(16 << 20));
    decoder
        .by_ref()
        .take(raw_len + 1)
        .read_to_end(&mut raw)
        .map_err(|_| "partial_unreadable:zstd_read".to_string())?;
    if raw.len() as u64 != raw_len {
        return Err("partial_unreadable:raw_len_mismatch".into());
    }
    if !raw.starts_with(PARTIAL_MAGIC) {
        return Err("partial_unreadable:magic".into());
    }
    Ok(raw)
}

/// Object `i` (from 1) of the packed partial at `head`; [`parse_name`] rejects it.
pub(super) fn part_key(head: &str, i: usize) -> String {
    format!("{}-p{i}.parquet", head.trim_end_matches(".parquet"))
}

/// A partial that can never be read as it is, so a build skips it rather than retrying it.
pub(super) fn unreadable(error: &str) -> bool {
    matches!(error, "cdn_body_too_large" | "get_body_too_large")
}

/// Bump when encoded state or fixed processing semantics change outside [`Fold::layout`].
pub(super) const PARTIAL_VERSION: u32 = 11;

impl ShieldJoin {
    pub(super) fn encode(join: Option<&Self>, out: &mut impl PartialSink) -> Result<(), String> {
        let Some(join) = join else {
            return out.put(&[0]);
        };
        out.put(&[if join.head.is_some() { 3 } else { 2 }])?;
        Acc::put_i64(out, join.settled_before)?;
        Acc::put_u32(out, join.edges.count as u32)?;
        if join.edges.count > 0 {
            for entries in &join.edges.segments {
                out.put(&[entries.len() as u8])?;
                out.put(entries.as_flattened())?;
            }
        }
        Self::encode_legs(&join.windows, out)?;
        if let Some(head) = &join.head {
            Acc::put_i64(out, head.first)?;
            Self::encode_legs(&head.legs, out)?;
        }
        Ok(())
    }

    fn encode_legs(
        windows: &BTreeMap<i64, Vec<u8>>,
        out: &mut impl PartialSink,
    ) -> Result<(), String> {
        Acc::put_u32(out, windows.len() as u32)?;
        for (&ts, data) in windows {
            Acc::put_i64(out, ts)?;
            Acc::put_u32(out, data.len() as u32)?;
            out.put(data)?;
        }
        Ok(())
    }
}

impl Acc {
    pub(super) fn put_u32(out: &mut impl PartialSink, v: u32) -> Result<(), String> {
        out.put(&v.to_le_bytes())
    }
    fn put_u64(out: &mut impl PartialSink, v: u64) -> Result<(), String> {
        out.put(&v.to_le_bytes())
    }
    pub(super) fn put_i64(out: &mut impl PartialSink, v: i64) -> Result<(), String> {
        out.put(&v.to_le_bytes())
    }
    fn put_str(out: &mut impl PartialSink, s: &str) -> Result<(), String> {
        Self::put_u32(out, s.len() as u32)?;
        out.put(s.as_bytes())
    }
    fn put_cells(
        out: &mut impl PartialSink,
        cells: &[Cell],
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, cells.len() as u32)?;
        for c in cells {
            match c {
                Cell::Null => out.put(&[0])?,
                Cell::I(i) => {
                    out.put(&[1])?;
                    Self::put_i64(out, *i)?;
                }
                Cell::F(f) => {
                    out.put(&[2])?;
                    out.put(&f.to_le_bytes())?;
                }
                Cell::S(s) => {
                    out.put(&[3])?;
                    Self::put_str(out, s)?;
                }
                Cell::H(h) => {
                    scratch.clear();
                    if h.encode_into(scratch) {
                        out.put(&[4])?;
                        Self::put_u32(out, scratch.len() as u32)?;
                        out.put(scratch)?;
                    } else {
                        out.put(&[0])?;
                    }
                }
                Cell::PackedHist(bytes) => {
                    out.put(&[4])?;
                    Self::put_u32(out, bytes.len() as u32)?;
                    out.put(bytes)?;
                }
                Cell::Sketch(hll) => {
                    out.put(&[5])?;
                    Self::put_hll(out, hll, scratch)?;
                }
            }
        }
        Ok(())
    }
    fn put_hll(out: &mut impl PartialSink, hll: &Hll, scratch: &mut Vec<u8>) -> Result<(), String> {
        scratch.clear();
        hll.encode_into(scratch);
        Self::put_u32(out, scratch.len() as u32)?;
        out.put(scratch)
    }

    fn write_overview_section(
        out: &mut impl PartialSink,
        overview: &BTreeMap<i64, (Vec<Cell>, Hll, bool)>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, overview.len() as u32)?;
        for (hour, (cells, hll, capped)) in overview {
            Self::put_i64(out, *hour)?;
            Self::put_cells(out, cells, scratch)?;
            Self::put_hll(out, hll, scratch)?;
            out.put(&[u8::from(*capped)])?;
        }
        Ok(())
    }

    fn write_minutes_section(
        out: &mut impl PartialSink,
        minutes: &BTreeMap<i64, Vec<Cell>>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, minutes.len() as u32)?;
        for (minute, cells) in minutes {
            Self::put_i64(out, *minute)?;
            Self::put_cells(out, cells, scratch)?;
        }
        Ok(())
    }

    fn write_fields_section(
        out: &mut impl PartialSink,
        fields: &BTreeMap<String, FieldAcc>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, fields.len() as u32)?;
        for (field, acc) in fields {
            Self::put_str(out, field)?;
            Self::put_i64(out, acc.total)?;
            out.put(&[u8::from(acc.truncated)])?;
            Self::put_u64(out, acc.sources)?;
            Self::put_u32(out, acc.values.len() as u32)?;
            for (val, v) in &acc.values {
                Self::put_str(out, val)?;
                Self::put_i64(out, v.count)?;
                Self::put_i64(out, v.ip_rows)?;
                out.put(&[u8::from(v.capped)])?;
                match &v.sketch {
                    Some(hll) => {
                        out.put(&[1])?;
                        Self::put_hll(out, hll, scratch)?;
                    }
                    None => out.put(&[0])?,
                }
            }
        }
        Ok(())
    }

    fn write_sessions_section(
        out: &mut impl PartialSink,
        sessions: &FastMap<SessionKey, Vec<Cell>>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, sessions.len() as u32)?;
        for ((ip, ja4), cells) in sessions {
            Self::put_str(out, ip)?;
            match ja4 {
                Some(j) => {
                    out.put(&[1])?;
                    Self::put_str(out, j)?;
                }
                None => out.put(&[0])?,
            }
            Self::put_cells(out, cells, scratch)?;
        }
        Ok(())
    }

    fn write_group_section(
        out: &mut impl PartialSink,
        fields: &BTreeMap<String, GroupAcc>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, fields.len() as u32)?;
        for (field, acc) in fields {
            Self::put_str(out, field)?;
            Self::put_i64(out, acc.total)?;
            out.put(&[u8::from(acc.truncated)])?;
            Self::put_u64(out, acc.sources)?;
            Self::put_u32(out, acc.values.len() as u32)?;
            for (val, rows) in &acc.values {
                Self::put_str(out, val)?;
                Self::put_u32(out, rows.len() as u32)?;
                for (bucket, cells) in rows {
                    Self::put_i64(out, *bucket)?;
                    Self::put_cells(out, cells, scratch)?;
                }
            }
        }
        Ok(())
    }

    fn write_sample_section(
        out: &mut impl PartialSink,
        sample: &[SampleRow],
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, sample.len() as u32)?;
        for (key, ts, cells) in sample {
            Self::put_i64(out, *key)?;
            Self::put_i64(out, *ts)?;
            Self::put_cells(out, cells, scratch)?;
        }
        Ok(())
    }

    fn write_pivots_section(
        out: &mut impl PartialSink,
        pivots: &BTreeMap<String, PivotAcc>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, pivots.len() as u32)?;
        for (pivot, acc) in pivots {
            Self::put_str(out, pivot)?;
            Self::put_i64(out, acc.total)?;
            out.put(&[u8::from(acc.truncated)])?;
            Self::put_u64(out, acc.sources)?;
            Self::put_u32(out, acc.values.len() as u32)?;
            for (value, slice) in &acc.values {
                Self::put_str(out, value)?;
                Self::put_i64(out, slice.requests)?;
                Self::put_hll(out, &slice.ips, scratch)?;
                Self::put_u32(out, slice.minutes.len() as u32)?;
                for (minute, cells) in &slice.minutes {
                    Self::put_i64(out, *minute)?;
                    Self::put_cells(out, cells, scratch)?;
                }
                Self::put_u32(out, slice.fields.len() as u32)?;
                for (field, f) in &slice.fields {
                    Self::put_str(out, field)?;
                    Self::put_i64(out, f.total)?;
                    out.put(&[u8::from(f.truncated)])?;
                    Self::put_u32(out, f.values.len() as u32)?;
                    for (v, n) in &f.values {
                        Self::put_str(out, v)?;
                        Self::put_i64(out, *n)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn write_field_ip_sources_section(
        out: &mut impl PartialSink,
        field_ip_sources: &BTreeMap<String, u64>,
    ) -> Result<(), String> {
        Self::put_u32(out, field_ip_sources.len() as u32)?;
        for (field, src_count) in field_ip_sources {
            Self::put_str(out, field)?;
            Self::put_u64(out, *src_count)?;
        }
        Ok(())
    }

    fn encode_partial_ref_to(&self, out: &mut impl PartialSink) -> Result<(), String> {
        let mut scratch = Vec::with_capacity(4 * 1024);
        out.put(PARTIAL_MAGIC)?;
        Self::put_u64(out, self.sources)?;
        Self::put_u64(out, self.empty_sources)?;
        Self::write_overview_section(out, &self.overview, &mut scratch)?;
        Self::write_minutes_section(out, &self.minutes, &mut scratch)?;
        Self::write_fields_section(out, &self.fields, &mut scratch)?;
        Self::write_sessions_section(out, &self.sessions, &mut scratch)?;
        for fields in &self.groups {
            Self::write_group_section(out, fields, &mut scratch)?;
        }
        Self::write_sample_section(out, &self.sample, &mut scratch)?;
        Self::write_pivots_section(out, &self.pivots, &mut scratch)?;
        Self::write_field_ip_sources_section(out, &self.field_ip_sources)?;
        ShieldJoin::encode(self.shield_join.as_ref(), out)?;
        out.put(&[u8::from(self.foreign)])
    }

    fn encode_partial_owned_to(mut self, out: &mut impl PartialSink) -> Result<(), String> {
        let mut scratch = Vec::with_capacity(4 * 1024);
        out.put(PARTIAL_MAGIC)?;
        Self::put_u64(out, self.sources)?;
        Self::put_u64(out, self.empty_sources)?;
        {
            let overview = std::mem::take(&mut self.overview);
            Self::write_overview_section(out, &overview, &mut scratch)?;
        }
        {
            let minutes = std::mem::take(&mut self.minutes);
            Self::write_minutes_section(out, &minutes, &mut scratch)?;
        }
        {
            let fields = std::mem::take(&mut self.fields);
            Self::write_fields_section(out, &fields, &mut scratch)?;
        }
        {
            let sessions = std::mem::take(&mut self.sessions);
            Self::write_sessions_section(out, &sessions, &mut scratch)?;
        }
        for group in &mut self.groups {
            let fields = std::mem::take(group);
            Self::write_group_section(out, &fields, &mut scratch)?;
        }
        {
            let sample = std::mem::take(&mut self.sample);
            Self::write_sample_section(out, &sample, &mut scratch)?;
        }
        {
            let pivots = std::mem::take(&mut self.pivots);
            Self::write_pivots_section(out, &pivots, &mut scratch)?;
        }
        {
            let field_ip_sources = std::mem::take(&mut self.field_ip_sources);
            Self::write_field_ip_sources_section(out, &field_ip_sources)?;
        }
        ShieldJoin::encode(self.shield_join.as_ref(), out)?;
        out.put(&[u8::from(self.foreign)])
    }

    /// Encodes the full intermediate `Acc` state in a compact binary format (`PARTIAL_MAGIC`) so
    /// resuming across ticks takes `< 1 ms` of vCPU instead of a 111-column ZSTD Parquet round-trip.
    pub(super) fn encode_partial(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64 * 1024);
        let _ = self.encode_partial_ref_to(&mut out);
        out
    }

    pub(super) fn encode_packed_ref(&self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
        let mut writer = CountingZstdWriter::new(limit)?;
        self.encode_partial_ref_to(&mut writer)?;
        writer.finish_split()
    }

    pub(super) fn encode_packed_owned(self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
        let mut writer = CountingZstdWriter::new(limit)?;
        self.encode_partial_owned_to(&mut writer)?;
        writer.finish_split()
    }

    pub(super) fn decode_partial(bytes: &[u8], unit: Unit) -> Result<Self, String> {
        let mut acc = Self::new(unit);
        acc.absorb_reader(std::io::Cursor::new(bytes), bytes.len())?;
        Ok(acc)
    }

    pub(super) fn decode_packed_partial(objects: Vec<Vec<u8>>, unit: Unit) -> Result<Self, String> {
        let mut acc = Self::new(unit);
        acc.absorb_packed(objects)?;
        Ok(acc)
    }

    /// Merges a packed partial into this state, as folding its sources here would. The partial's
    /// sources follow this state's. After an error the state is half merged and must be dropped.
    pub(super) fn absorb_packed(&mut self, objects: Vec<Vec<u8>>) -> Result<(), String> {
        let head = objects.first().ok_or("partial_unreadable:missing_head")?;
        if packed_parts(head) != Some(objects.len()) {
            return Err("partial_unreadable:part_count".into());
        }
        let raw_len = u64::from_le_bytes(
            head[PACKED_MAGIC.len() + 4..PACKED_HEAD]
                .try_into()
                .unwrap(),
        );
        if raw_len > PARTIAL_RAW_MAX {
            return Err("partial_unreadable:raw_len_max".into());
        }
        let raw_len = usize::try_from(raw_len)
            .map_err(|_| "partial_unreadable:raw_len_overflow".to_string())?;
        let decoder = zstd::stream::read::Decoder::new(ChunkedVecReader::new(objects))
            .map_err(|_| "partial_unreadable:zstd_init".to_string())?;
        self.absorb_reader(
            std::io::BufReader::with_capacity(16 * 1024, decoder),
            raw_len,
        )
    }

    fn absorb_reader<R: std::io::Read>(&mut self, reader: R, raw_len: usize) -> Result<(), String> {
        struct StreamCur<R> {
            reader: R,
            remaining: usize,
            scratch: Vec<u8>,
        }
        impl<R: std::io::Read> StreamCur<R> {
            fn new(reader: R, remaining: usize) -> Self {
                Self {
                    reader,
                    remaining,
                    scratch: Vec::new(),
                }
            }
            fn read_exact_slice(&mut self, dst: &mut [u8]) -> Result<(), String> {
                if self.remaining < dst.len() {
                    return Err("partial_unreadable:eof".to_string());
                }
                self.reader
                    .read_exact(dst)
                    .map_err(|_| "partial_unreadable:eof".to_string())?;
                self.remaining -= dst.len();
                Ok(())
            }
            fn read_temp(&mut self, n: usize) -> Result<&[u8], String> {
                if n > self.remaining {
                    return Err("partial_unreadable:eof".to_string());
                }
                self.scratch.resize(n, 0);
                self.reader
                    .read_exact(&mut self.scratch[..n])
                    .map_err(|_| "partial_unreadable:eof".to_string())?;
                self.remaining -= n;
                Ok(&self.scratch[..n])
            }
            fn u8(&mut self) -> Result<u8, String> {
                let mut b = [0u8; 1];
                self.read_exact_slice(&mut b)?;
                Ok(b[0])
            }
            fn u32(&mut self) -> Result<u32, String> {
                let mut b = [0u8; 4];
                self.read_exact_slice(&mut b)?;
                Ok(u32::from_le_bytes(b))
            }
            fn u64(&mut self) -> Result<u64, String> {
                let mut b = [0u8; 8];
                self.read_exact_slice(&mut b)?;
                Ok(u64::from_le_bytes(b))
            }
            fn i64(&mut self) -> Result<i64, String> {
                let mut b = [0u8; 8];
                self.read_exact_slice(&mut b)?;
                Ok(i64::from_le_bytes(b))
            }
            fn f64(&mut self) -> Result<f64, String> {
                let mut b = [0u8; 8];
                self.read_exact_slice(&mut b)?;
                Ok(f64::from_le_bytes(b))
            }
            fn str(&mut self) -> Result<String, String> {
                let mut out = String::new();
                self.str_into(&mut out)?;
                Ok(out)
            }
            /// Reads a string into a reused buffer, so a value already held allocates nothing.
            fn str_into(&mut self, out: &mut String) -> Result<(), String> {
                let len = self.u32()? as usize;
                let bytes = self.read_temp(len)?;
                out.clear();
                out.push_str(
                    std::str::from_utf8(bytes)
                        .map_err(|_| "partial_unreadable:utf8".to_string())?,
                );
                Ok(())
            }
            fn cells(&mut self) -> Result<Vec<Cell>, String> {
                let len = self.u32()? as usize;
                if len > self.remaining {
                    return Err("partial_unreadable:cells_len".to_string());
                }
                let mut out = Vec::with_capacity(len.min(64));
                for _ in 0..len {
                    let cell = match self.u8()? {
                        0 => Cell::Null,
                        1 => Cell::I(self.i64()?),
                        2 => Cell::F(self.f64()?),
                        3 => Cell::S(self.str()?),
                        4 => {
                            let len = self.u32()? as usize;
                            let bytes = self.read_temp(len)?;
                            if Hist::can_forward(bytes) {
                                Cell::PackedHist(bytes.into())
                            } else {
                                Cell::H(Box::new(
                                    Hist::from_bytes(bytes)
                                        .ok_or_else(|| "partial_unreadable:hist".to_string())?,
                                ))
                            }
                        }
                        5 => Cell::Sketch(Box::new(self.hll()?)),
                        _ => return Err("partial_unreadable:cell_tag".to_string()),
                    };
                    out.push(cell);
                }
                Ok(out)
            }
            fn hll(&mut self) -> Result<Hll, String> {
                let len = self.u32()? as usize;
                let bytes = self.read_temp(len)?;
                Hll::from_bytes(bytes).ok_or_else(|| "partial_unreadable:hll".to_string())
            }
            fn legs(&mut self) -> Result<BTreeMap<i64, Vec<u8>>, String> {
                let mut windows = BTreeMap::new();
                let mut remaining = summary::SHIELD_JOIN_LIMIT;
                for _ in 0..self.u32()? {
                    let ts = self.i64()?;
                    let n = self.u32()? as usize;
                    if n == 0
                        || n > remaining
                        || !n.is_multiple_of(summary::SHIELD_LEG_BYTES)
                        || windows.contains_key(&ts)
                    {
                        return Err("partial_unreadable:shield_legs".to_string());
                    }
                    let mut bytes = vec![0; n];
                    self.read_exact_slice(&mut bytes)?;
                    windows.insert(ts, bytes);
                    remaining -= n;
                }
                Ok(windows)
            }
        }

        let mut cur = StreamCur::new(reader, raw_len);
        let mut magic = [0u8; PARTIAL_MAGIC.len()];
        cur.read_exact_slice(&mut magic)?;
        if &magic != PARTIAL_MAGIC {
            return Err("partial_unreadable:magic".to_string());
        }
        let sources = cur.u64()?;
        let empty_sources = cur.u64()?;
        if empty_sources > sources {
            return Err("partial_unreadable:sources".to_string());
        }
        let mut val = String::new();

        let ov_len = cur.u32()? as usize;
        if ov_len > cur.remaining / 16 {
            return Err("partial_unreadable:overview".to_string());
        }
        for _ in 0..ov_len {
            let hour = cur.i64()?;
            let mut cells = cur.cells()?;
            if cells.len() > OV_COLS.len() {
                return Err("partial_unreadable:overview".into());
            }
            cells.resize(OV_COLS.len(), Cell::Null);
            let hll = cur.hll()?;
            let capped = cur.u8()? != 0;
            match self.overview.entry(hour) {
                Entry::Vacant(slot) => {
                    slot.insert((cells, hll, capped));
                }
                Entry::Occupied(mut held) => {
                    let held = held.get_mut();
                    merge_cells(&mut held.0, cells, OV_COLS);
                    held.1.merge(&hll);
                    held.2 |= capped;
                }
            }
        }

        let min_len = cur.u32()? as usize;
        if min_len > cur.remaining / 12 {
            return Err("partial_unreadable:minutes".to_string());
        }
        for _ in 0..min_len {
            let minute = cur.i64()?;
            merge_row(&mut self.minutes, minute, cur.cells()?, TS_COLS);
        }

        let fld_len = cur.u32()? as usize;
        if fld_len > cur.remaining / 17 {
            return Err("partial_unreadable:fields".to_string());
        }
        for _ in 0..fld_len {
            let acc = self.fields.entry(cur.str()?).or_default();
            acc.total = acc.total.saturating_add(cur.i64()?);
            acc.truncated |= cur.u8()? != 0;
            acc.sources = acc.sources.saturating_add(cur.u64()?);
            let val_len = cur.u32()? as usize;
            if val_len > cur.remaining / 22 {
                return Err("partial_unreadable:field_values".to_string());
            }
            if acc.values.is_empty() {
                acc.values.reserve(val_len);
            }
            for _ in 0..val_len {
                cur.str_into(&mut val)?;
                let count = cur.i64()?;
                let ip_rows = cur.i64()?;
                let capped = cur.u8()? != 0;
                let sketch = if cur.u8()? != 0 {
                    Some(Box::new(cur.hll()?))
                } else {
                    None
                };
                match acc.values.get_mut(val.as_str()) {
                    Some(held) => {
                        held.count = held.count.saturating_add(count);
                        held.ip_rows = held.ip_rows.saturating_add(ip_rows);
                        held.capped |= capped;
                        match (&mut held.sketch, sketch) {
                            (Some(into), Some(from)) => into.merge(&from),
                            (into @ None, from) => *into = from,
                            (Some(_), None) => {}
                        }
                    }
                    None => {
                        acc.values.insert(
                            val.as_str().to_owned(),
                            FieldVal {
                                count,
                                ip_rows,
                                sketch,
                                capped,
                            },
                        );
                    }
                }
            }
        }

        let ses_len = cur.u32()? as usize;
        if ses_len > cur.remaining / 9 {
            return Err("partial_unreadable:sessions".to_string());
        }
        if self.sessions.is_empty() {
            self.sessions.reserve(ses_len);
        }
        for _ in 0..ses_len {
            let ip = cur.str()?;
            let ja4 = if cur.u8()? != 0 {
                Some(cur.str()?)
            } else {
                None
            };
            let cells = cur.cells()?;
            match self.sessions.entry((ip, ja4)) {
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(cells);
                }
                std::collections::hash_map::Entry::Occupied(mut held) => {
                    merge_cells(held.get_mut(), cells, SESSION_COLS);
                }
            }
        }

        for (group, fields) in GROUPS.iter().zip(&mut self.groups) {
            let f_len = cur.u32()? as usize;
            if f_len > cur.remaining / 5 {
                return Err("partial_unreadable:groups".to_string());
            }
            for _ in 0..f_len {
                let acc = fields.entry(cur.str()?).or_default();
                acc.total = acc.total.saturating_add(cur.i64()?);
                acc.truncated |= cur.u8()? != 0;
                acc.sources = acc.sources.saturating_add(cur.u64()?);
                let v_len = cur.u32()? as usize;
                if v_len > cur.remaining / 8 {
                    return Err("partial_unreadable:group_values".to_string());
                }
                if acc.values.is_empty() {
                    acc.values.reserve(v_len);
                }
                for _ in 0..v_len {
                    cur.str_into(&mut val)?;
                    let r_len = cur.u32()? as usize;
                    if r_len > cur.remaining / 12 {
                        return Err("partial_unreadable:group_rows".to_string());
                    }
                    if !acc.values.contains_key(val.as_str()) {
                        acc.values.insert(val.as_str().to_owned(), BTreeMap::new());
                    }
                    let rows = acc.values.get_mut(val.as_str()).expect("inserted");
                    for _ in 0..r_len {
                        let bucket = cur.i64()?;
                        merge_row(rows, bucket, cur.cells()?, group.cols);
                    }
                }
            }
        }

        let s_len = cur.u32()? as usize;
        if s_len > cur.remaining / 20 {
            return Err("partial_unreadable:sample".to_string());
        }
        for _ in 0..s_len {
            let key = cur.i64()?;
            let ts = cur.i64()?;
            self.sample.push((key, ts, cur.cells()?));
        }

        let p_len = cur.u32()? as usize;
        if p_len > cur.remaining / 17 {
            return Err("partial_unreadable:pivots".to_string());
        }
        for _ in 0..p_len {
            let acc = self.pivots.entry(cur.str()?).or_default();
            acc.total = acc.total.saturating_add(cur.i64()?);
            acc.truncated |= cur.u8()? != 0;
            acc.sources = acc.sources.saturating_add(cur.u64()?);
            let v_len = cur.u32()? as usize;
            if v_len > cur.remaining / 24 {
                return Err("partial_unreadable:pivot_values".to_string());
            }
            if acc.values.is_empty() {
                acc.values.reserve(v_len);
            }
            for _ in 0..v_len {
                let slice = acc.values.entry(cur.str()?).or_default();
                slice.requests = slice.requests.saturating_add(cur.i64()?);
                slice.ips.merge(&cur.hll()?);
                let m_len = cur.u32()? as usize;
                if m_len > cur.remaining / 12 {
                    return Err("partial_unreadable:pivot_minutes".to_string());
                }
                for _ in 0..m_len {
                    let minute = cur.i64()?;
                    merge_row(&mut slice.minutes, minute, cur.cells()?, TS_COLS);
                }
                let f_len = cur.u32()? as usize;
                if f_len > cur.remaining / 5 {
                    return Err("partial_unreadable:pivot_fields".to_string());
                }
                for _ in 0..f_len {
                    let f = slice.fields.entry(cur.str()?).or_default();
                    f.total = f.total.saturating_add(cur.i64()?);
                    f.truncated |= cur.u8()? != 0;
                    let n_len = cur.u32()? as usize;
                    if n_len > cur.remaining / 12 {
                        return Err("partial_unreadable:pivot_field_values".to_string());
                    }
                    if f.values.is_empty() {
                        f.values.reserve(n_len);
                    }
                    for _ in 0..n_len {
                        cur.str_into(&mut val)?;
                        let count = cur.i64()?;
                        match f.values.get_mut(val.as_str()) {
                            Some(held) => *held = held.saturating_add(count),
                            None => {
                                f.values.insert(val.as_str().to_owned(), count);
                            }
                        }
                    }
                }
            }
        }

        let fip_len = cur.u32()? as usize;
        if fip_len > cur.remaining / 13 {
            return Err("partial_unreadable:field_ip_sources".to_string());
        }
        for _ in 0..fip_len {
            let held = self.field_ip_sources.entry(cur.str()?).or_default();
            *held = held.saturating_add(cur.u64()?);
        }

        let join = match cur.u8()? {
            0 => None,
            tag @ (2 | 3) if self.step == summary::SERIES_STEP_MS => {
                let mut join = ShieldJoin {
                    settled_before: cur.i64()?,
                    ..Default::default()
                };
                let count = cur.u32()? as usize;
                if count > MAX_EDGE_PREFIXES {
                    return Err("partial_unreadable:shield_edges_max".to_string());
                }
                if count > cur.remaining / 5 {
                    return Err("partial_unreadable:shield_edges_remaining".to_string());
                }
                if count > 0 {
                    join.edges.segments.resize_with(EDGE_SEGMENTS, Vec::new);
                    for entries in &mut join.edges.segments {
                        let len = usize::from(cur.u8()?);
                        if len > EDGE_SEGMENT_CAP {
                            return Err("partial_unreadable:shield_edges_seg_cap".to_string());
                        }
                        if join.edges.count + len > count {
                            return Err("partial_unreadable:shield_edges_overflow".to_string());
                        }
                        if len == 0 {
                            continue;
                        }
                        entries.reserve_exact(len);
                        entries.resize(len, [0; 5]);
                        cur.read_exact_slice(entries.as_flattened_mut())?;
                        join.edges.count += len;
                    }
                    if join.edges.count != count {
                        return Err("partial_unreadable:shield_edges_mismatch".to_string());
                    }
                }
                join.windows = cur.legs()?;
                if tag == 3 {
                    join.head = Some(JoinHead {
                        first: cur.i64()?,
                        legs: cur.legs()?,
                    });
                }
                Some(join)
            }
            _ => return Err("partial_unreadable:shield_join_tag".to_string()),
        };
        let foreign = cur.u8()? != 0;
        if cur.remaining != 0 {
            return Err("partial_unreadable:remaining".to_string());
        }
        let mut trailing = [0u8; 1];
        match cur.reader.read(&mut trailing) {
            Ok(0) => {}
            _ => return Err("partial_unreadable:trailing".to_string()),
        }

        self.shield_join = if self.sources == 0 {
            join
        } else {
            let pending = self.groups[group_index("shield_routes").expect("shield group")]
                .entry(PENDING_ROUTES.to_owned())
                .or_default();
            self.shield_join
                .take()
                .zip(join)
                .and_then(|(mut held, next)| held.append(next, pending).map(|()| held))
        };
        self.sources = self.sources.saturating_add(sources);
        self.empty_sources = self.empty_sources.saturating_add(empty_sources);
        self.foreign |= foreign;
        Ok(())
    }
}

/// Adds `cells` to the row at `key`.
fn merge_row(
    rows: &mut BTreeMap<i64, Vec<Cell>>,
    key: i64,
    cells: Vec<Cell>,
    cols: &[(summary::C, Op)],
) {
    match rows.entry(key) {
        Entry::Vacant(slot) => {
            slot.insert(cells);
        }
        Entry::Occupied(mut held) => merge_cells(held.get_mut(), cells, cols),
    }
}

fn merge_cells(into: &mut [Cell], from: Vec<Cell>, cols: &[(summary::C, Op)]) {
    for ((held, cell), (_, op)) in into.iter_mut().zip(from).zip(cols) {
        merge_cell(held, cell, *op);
    }
}
