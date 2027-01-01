use super::{
    keys::Unit,
    merge::{
        group_index, merge_cell, Acc, Cell, FieldAcc, FieldVal, GroupAcc, GroupRows, Op, PivotAcc,
        SampleRow, SessionKey, GROUPS, OV_COLS, PENDING_ROUTES, SESSION_COLS, TS_COLS,
    },
    shield_join::{JoinWindow, Legs, ShieldJoin, HELD_LEG_BYTES, MAX_HELD_LEGS},
};
use crate::ingest::{
    convert::FastMap,
    hist::{DecodedHist, Hist},
    summary::{self, Hll},
};
use std::collections::{btree_map::Entry, BTreeMap};

pub(super) const PARTIAL_MAGIC: &[u8; 5] = b"FLPB\x0c";
/// Legacy packed partial head: [`PACKED_LEGACY_MAGIC`], object count (u32 LE), raw length (u64 LE).
/// Still accepted on read with untagged [`part_key`] continuation objects.
pub(super) const PACKED_LEGACY_MAGIC: &[u8; 5] = b"FLPB\x04";
pub(super) const PACKED_LEGACY_HEAD: usize = PACKED_LEGACY_MAGIC.len() + 4 + 8;
/// Legacy SHA-256-tagged packed partial head: [`PACKED_MAGIC`], object count (u32 LE),
/// raw length (u64 LE), and the first 8 bytes (u64 LE) of SHA-256 over length-framed
/// continuation parts. Still accepted on read for rollback and historical partials.
pub(super) const PACKED_MAGIC: &[u8; 5] = b"FLPB\x05";
/// A packed partial: [`PACKED_V6_MAGIC`], the object count (u32 LE), the raw length (u64 LE),
/// and a fast deterministic 64-bit tag (u64 LE) derived from continuation part bytes so each
/// write uses immutable [`packed_part_key`] continuation objects, then the first slice of the
/// zstd-compressed [`PARTIAL_MAGIC`] body.
pub(super) const PACKED_V6_MAGIC: &[u8; 5] = b"FLPB\x06";
pub(super) const PACKED_HEAD: usize = PACKED_V6_MAGIC.len() + 4 + 8 + 8;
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

pub(super) fn zstd_error_token(prefix: &str, err: &std::io::Error) -> String {
    if err.kind() == std::io::ErrorKind::UnexpectedEof {
        return "partial_unreadable:eof".to_string();
    }
    let msg = err.to_string();
    let mut sanitized = String::with_capacity(msg.len());
    let mut prev_underscore = false;
    for b in msg.bytes() {
        let ch = b.to_ascii_lowercase();
        if ch.is_ascii_lowercase() || ch.is_ascii_digit() {
            sanitized.push(ch as char);
            prev_underscore = false;
        } else if !prev_underscore && !sanitized.is_empty() {
            sanitized.push('_');
            prev_underscore = true;
        }
    }
    while sanitized.ends_with('_') {
        sanitized.pop();
    }
    let segment = if sanitized.is_empty() {
        prefix.to_owned()
    } else {
        let max_tail = 40usize.saturating_sub(prefix.len() + 1);
        let trimmed = sanitized[..sanitized.len().min(max_tail)].trim_end_matches('_');
        if trimmed.is_empty() {
            prefix.to_owned()
        } else {
            format!("{prefix}_{trimmed}")
        }
    };
    format!("partial_unreadable:{segment}")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PartsTagAlgo {
    Sha256,
    Fast64,
}

#[inline]
fn mix64(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn compute_parts_tag_v5(parts: &[Vec<u8>]) -> u64 {
    use sha2::{Digest, Sha256};
    if parts.is_empty() {
        return 0;
    }
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    let digest = hasher.finalize();
    u64::from_le_bytes(digest[..8].try_into().expect("8-byte digest prefix"))
}

fn compute_parts_tag_v6(parts: &[Vec<u8>]) -> u64 {
    if parts.is_empty() {
        return 0;
    }
    let mut acc = 0xcbf2_9ce4_8422_2325_u64;
    for part in parts {
        acc = mix64(acc ^ (part.len() as u64));
        let (chunks, rem) = part.as_chunks::<8>();
        for chunk in chunks {
            let word = u64::from_le_bytes(*chunk);
            acc = (acc ^ word).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            acc = acc.rotate_left(27);
        }
        if !rem.is_empty() {
            let mut tail = [0u8; 8];
            tail[..rem.len()].copy_from_slice(rem);
            let word = u64::from_le_bytes(tail);
            acc = (acc ^ word).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            acc = acc.rotate_left(27);
        }
    }
    mix64(acc ^ (parts.len() as u64))
}

fn verify_parts_tag(header: PackedHeader, parts: &[Vec<u8>]) -> Result<(), String> {
    let Some(expected) = header.parts_tag else {
        return Ok(());
    };
    let actual = match header.parts_tag_algo {
        Some(PartsTagAlgo::Fast64) => compute_parts_tag_v6(parts),
        Some(PartsTagAlgo::Sha256) => compute_parts_tag_v5(parts),
        None => return Err("partial_unreadable:parts_tag".into()),
    };
    if actual != expected {
        return Err("partial_unreadable:parts_tag".into());
    }
    Ok(())
}

fn write_packed_header(objects: &mut [Vec<u8>], raw_len: usize) -> Result<(), String> {
    let count = u32::try_from(objects.len()).map_err(|_| "partial_encode_failed")?;
    let tag = compute_parts_tag_v6(&objects[1..]);
    let head = &mut objects[0];
    head[..PACKED_V6_MAGIC.len()].copy_from_slice(PACKED_V6_MAGIC);
    head[PACKED_V6_MAGIC.len()..PACKED_V6_MAGIC.len() + 4].copy_from_slice(&count.to_le_bytes());
    head[PACKED_V6_MAGIC.len() + 4..PACKED_V6_MAGIC.len() + 12]
        .copy_from_slice(&(raw_len as u64).to_le_bytes());
    head[PACKED_V6_MAGIC.len() + 12..PACKED_HEAD].copy_from_slice(&tag.to_le_bytes());
    Ok(())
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
    let mut object = vec![0u8; PACKED_HEAD];
    object.reserve(limit.min(PACKED_HEAD + rest.len()) - PACKED_HEAD);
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
    write_packed_header(&mut objects, raw_len)?;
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
    // Match CountingZstdWriter::new: fast level -1 cuts Wasm hash-table memory and CPU.
    let packed = zstd::bulk::compress(&raw, -1).map_err(|_| "partial_encode_failed")?;
    drop(raw);
    pack_partial_split(raw_len, packed, limit)
}

pub(super) trait PartialSink {
    fn put(&mut self, bytes: &[u8]) -> Result<(), String>;
    #[inline]
    fn put_u8(&mut self, v: u8) -> Result<(), String> {
        self.put(&[v])
    }
    #[inline]
    fn put_u32(&mut self, v: u32) -> Result<(), String> {
        self.put(&v.to_le_bytes())
    }
    #[inline]
    fn put_u64(&mut self, v: u64) -> Result<(), String> {
        self.put(&v.to_le_bytes())
    }
    #[inline]
    fn put_i64(&mut self, v: i64) -> Result<(), String> {
        self.put(&v.to_le_bytes())
    }
    #[inline]
    fn put_f64(&mut self, v: f64) -> Result<(), String> {
        self.put(&v.to_le_bytes())
    }
}

impl PartialSink for Vec<u8> {
    #[inline]
    fn put(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.extend_from_slice(bytes);
        Ok(())
    }
    #[inline]
    fn put_u8(&mut self, v: u8) -> Result<(), String> {
        self.push(v);
        Ok(())
    }
}

const CHUNKED_SINK_INIT_CAP: usize = 64 * 1024;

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
        let mut current = Vec::with_capacity(CHUNKED_SINK_INIT_CAP.min(limit));
        current.resize(PACKED_HEAD, 0);
        Ok(Self {
            limit,
            objects: Vec::new(),
            current,
        })
    }

    pub(super) fn finish(mut self, raw_len: usize) -> Result<Vec<Vec<u8>>, String> {
        if self.objects.is_empty() || !self.current.is_empty() {
            self.objects.push(self.current);
        }
        write_packed_header(&mut self.objects, raw_len)?;
        Ok(self.objects)
    }
}

impl std::io::Write for ChunkedSink {
    fn write(&mut self, mut buf: &[u8]) -> std::io::Result<usize> {
        let total = buf.len();
        while !buf.is_empty() {
            if self.current.len() == self.limit {
                let full = std::mem::replace(
                    &mut self.current,
                    Vec::with_capacity(CHUNKED_SINK_INIT_CAP.min(self.limit)),
                );
                self.objects.push(full);
            }
            let avail = self.limit - self.current.len();
            let take = buf.len().min(avail);
            let needed = self.current.len() + take;
            if needed > self.current.capacity() {
                let next_cap = self
                    .current
                    .capacity()
                    .saturating_mul(2)
                    .max(needed)
                    .min(self.limit);
                self.current.reserve_exact(next_cap - self.current.len());
            }
            debug_assert!(self.current.len() + take <= self.current.capacity());
            debug_assert!(self.current.capacity() <= self.limit);
            self.current.extend_from_slice(&buf[..take]);
            buf = &buf[take..];
        }
        Ok(total)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

const ZSTD_WRITE_BUF_CAP: usize = 128 * 1024;

pub(super) struct CountingZstdWriter {
    encoder: zstd::stream::write::Encoder<'static, ChunkedSink>,
    buf: Vec<u8>,
    raw_len: usize,
}

impl CountingZstdWriter {
    pub(super) fn new(limit: usize) -> Result<Self, String> {
        // Fast level -1 cuts Wasm hash-table memory and CPU during partial streaming.
        let encoder = zstd::stream::write::Encoder::new(ChunkedSink::new(limit)?, -1)
            .map_err(|_| "partial_encode_failed")?;
        Ok(Self {
            encoder,
            buf: Vec::with_capacity(ZSTD_WRITE_BUF_CAP),
            raw_len: 0,
        })
    }

    #[inline(never)]
    fn flush_buf(&mut self) -> Result<(), String> {
        use std::io::Write;
        if self.buf.is_empty() {
            return Ok(());
        }
        self.raw_len = self
            .raw_len
            .checked_add(self.buf.len())
            .ok_or("partial_encode_failed")?;
        self.encoder
            .write_all(&self.buf)
            .map_err(|_| "partial_encode_failed")?;
        self.buf.clear();
        Ok(())
    }

    #[inline]
    fn put_small(&mut self, bytes: &[u8]) -> Result<(), String> {
        if bytes.len() > self.buf.capacity() - self.buf.len() {
            self.flush_buf()?;
        }
        self.buf.extend_from_slice(bytes);
        Ok(())
    }

    pub(super) fn finish_split(mut self) -> Result<Vec<Vec<u8>>, String> {
        use std::io::Write;
        self.flush_buf()?;
        if self.raw_len as u64 > PARTIAL_RAW_MAX {
            return Err("partial_raw_too_large".into());
        }
        self.encoder.flush().map_err(|_| "partial_encode_failed")?;
        let sink = self.encoder.finish().map_err(|_| "partial_encode_failed")?;
        sink.finish(self.raw_len)
    }
}

impl PartialSink for CountingZstdWriter {
    #[inline]
    fn put(&mut self, bytes: &[u8]) -> Result<(), String> {
        if bytes.len() >= self.buf.capacity() {
            use std::io::Write;
            self.flush_buf()?;
            self.raw_len = self
                .raw_len
                .checked_add(bytes.len())
                .ok_or("partial_encode_failed")?;
            self.encoder
                .write_all(bytes)
                .map_err(|_| "partial_encode_failed")?;
            return Ok(());
        }
        self.put_small(bytes)
    }

    #[inline]
    fn put_u8(&mut self, v: u8) -> Result<(), String> {
        if self.buf.len() == self.buf.capacity() {
            self.flush_buf()?;
        }
        self.buf.push(v);
        Ok(())
    }

    #[inline]
    fn put_u32(&mut self, v: u32) -> Result<(), String> {
        self.put_small(&v.to_le_bytes())
    }

    #[inline]
    fn put_u64(&mut self, v: u64) -> Result<(), String> {
        self.put_small(&v.to_le_bytes())
    }

    #[inline]
    fn put_i64(&mut self, v: i64) -> Result<(), String> {
        self.put_small(&v.to_le_bytes())
    }

    #[inline]
    fn put_f64(&mut self, v: f64) -> Result<(), String> {
        self.put_small(&v.to_le_bytes())
    }
}

struct ChunkedVecReader {
    chunks: std::collections::VecDeque<Vec<u8>>,
    pos: usize,
}

impl ChunkedVecReader {
    fn new(objects: Vec<Vec<u8>>, head_len: usize) -> Self {
        Self {
            chunks: std::collections::VecDeque::from(objects),
            pos: head_len,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PackedHeader {
    pub(super) parts: usize,
    pub(super) raw_len: u64,
    pub(super) head_len: usize,
    pub(super) parts_tag: Option<u64>,
    pub(super) parts_tag_algo: Option<PartsTagAlgo>,
}

/// Parses a fast-tagged (`FLPB\x06`), SHA-256-tagged (`FLPB\x05`), or legacy (`FLPB\x04`) packed
/// partial head.
pub(super) fn parse_packed_header(head: &[u8]) -> Option<PackedHeader> {
    let (head_len, tag_algo) = if head.starts_with(PACKED_V6_MAGIC) {
        (PACKED_HEAD, Some(PartsTagAlgo::Fast64))
    } else if head.starts_with(PACKED_MAGIC) {
        (PACKED_HEAD, Some(PartsTagAlgo::Sha256))
    } else if head.starts_with(PACKED_LEGACY_MAGIC) {
        (PACKED_LEGACY_HEAD, None)
    } else {
        return None;
    };
    if head.len() < head_len {
        return None;
    }
    let count = u32::from_le_bytes(head[5..9].try_into().ok()?);
    let parts = usize::try_from(count).ok().filter(|n| *n > 0)?;
    let raw_len = u64::from_le_bytes(head[9..17].try_into().ok()?);
    let (parts_tag, parts_tag_algo) = if let Some(algo) = tag_algo.filter(|_| parts > 1) {
        (
            Some(u64::from_le_bytes(head[17..25].try_into().ok()?)),
            Some(algo),
        )
    } else {
        (None, None)
    };
    Some(PackedHeader {
        parts,
        raw_len,
        head_len,
        parts_tag,
        parts_tag_algo,
    })
}

/// The object count of a packed partial head.
#[cfg(test)]
pub(super) fn packed_parts(head: &[u8]) -> Option<usize> {
    parse_packed_header(head).map(|h| h.parts)
}

/// The encoded partial from all of a packed partial's objects, head first.
pub(super) fn unpack_partial(objects: &[Vec<u8>]) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let head = objects.first().ok_or("partial_unreadable:missing_head")?;
    let Some(header) = parse_packed_header(head).filter(|h| h.parts == objects.len()) else {
        return Err("partial_unreadable:part_count".into());
    };
    if header.raw_len > PARTIAL_RAW_MAX {
        return Err("partial_unreadable:raw_len_max".into());
    }
    verify_parts_tag(header, &objects[1..])?;
    let mut decoder = zstd::stream::read::Decoder::new(SliceChainReader::new(
        &head[header.head_len..],
        &objects[1..],
    ))
    .map_err(|e| zstd_error_token("zstd_init", &e))?;
    let mut raw = Vec::with_capacity((header.raw_len as usize).min(16 << 20));
    decoder
        .by_ref()
        .take(header.raw_len + 1)
        .read_to_end(&mut raw)
        .map_err(|e| zstd_error_token("zstd_read", &e))?;
    if raw.len() as u64 != header.raw_len {
        return Err("partial_unreadable:raw_len_mismatch".into());
    }
    if !raw.starts_with(PARTIAL_MAGIC) {
        return Err("partial_unreadable:magic".into());
    }
    Ok(raw)
}

/// Object `i` (from 1) of the packed partial at `head`; tagged heads use `-t{tag:016x}-p{i}`
/// so continuation objects are immutable across rebuilds. `parse_name` and `parse_sub_name`
/// reject both forms.
pub(super) fn packed_part_key(head: &str, parts_tag: Option<u64>, i: usize) -> String {
    let stem = head.trim_end_matches(".parquet");
    match parts_tag {
        Some(tag) => format!("{stem}-t{tag:016x}-p{i}.parquet"),
        None => format!("{stem}-p{i}.parquet"),
    }
}

/// Legacy untagged object `i` (from 1) of the packed partial at `head`.
#[cfg(test)]
pub(super) fn part_key(head: &str, i: usize) -> String {
    packed_part_key(head, None, i)
}

/// Returns true when `candidate` is either a legacy (`-p{i}`) or tagged (`-t{hex16}-p{i}`)
/// continuation object belonging to `head`.
pub(super) fn is_part_key(head: &str, candidate: &str) -> bool {
    let Some(stem) = head.strip_suffix(".parquet") else {
        return false;
    };
    let Some(rest) = candidate
        .strip_prefix(stem)
        .and_then(|s| s.strip_suffix(".parquet"))
    else {
        return false;
    };
    let rest = match rest.strip_prefix("-t") {
        Some(after_t) => {
            let Some((tag, after_dash)) = after_t.split_once('-') else {
                return false;
            };
            if tag.len() != 16
                || !tag
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return false;
            }
            after_dash
        }
        None => match rest.strip_prefix('-') {
            Some(after_dash) => after_dash,
            None => return false,
        },
    };
    rest.strip_prefix('p')
        .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
}

/// Calls `f` with every possible head key for which [`is_part_key(head, candidate)`] is true.
/// Tagged keys (`-t{hex16}-p{i}`) yield both the untagged base and the literal stem so heads
/// whose own stem ends in `-t{hex16}` stay exact.
pub(super) fn for_each_part_head(candidate: &str, mut f: impl FnMut(&str)) {
    let Some(stem) = candidate.strip_suffix(".parquet") else {
        return;
    };
    let Some((prefix, digits)) = stem.rsplit_once("-p") else {
        return;
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return;
    }
    let mut head = String::with_capacity(prefix.len() + ".parquet".len());
    head.push_str(prefix);
    head.push_str(".parquet");
    f(&head);
    if let Some((before_t, tag)) = prefix.rsplit_once("-t") {
        if tag.len() == 16
            && tag
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            head.clear();
            head.push_str(before_t);
            head.push_str(".parquet");
            f(&head);
        }
    }
}

/// A partial that can never be read as it is, so a build skips it rather than retrying it.
pub(super) fn unreadable(error: &str) -> bool {
    matches!(error, "cdn_body_too_large" | "get_body_too_large")
}

/// Bump when encoded state or fixed processing semantics change outside [`Fold::layout`].
pub(super) const PARTIAL_VERSION: u32 = 14;

/// Legs written or read at a time.
const LEG_CHUNK: usize = 512;

impl ShieldJoin {
    pub(super) fn encode(join: Option<&Self>, out: &mut impl PartialSink) -> Result<(), String> {
        let Some(join) = join else {
            return out.put_u8(0);
        };
        out.put_u8(1 | u8::from(join.follows) << 1 | u8::from(join.lost) << 2)?;
        Self::encode_legs(&join.early, out)?;
        Acc::put_u32(out, join.windows.len() as u32)?;
        for (&start, window) in &join.windows {
            Acc::put_i64(out, start)?;
            Self::encode_legs(&window.edges, out)?;
            Self::encode_legs(&window.shields, out)?;
        }
        Ok(())
    }

    /// By column, which compresses the POPs and times.
    fn encode_legs(legs: &Legs, out: &mut impl PartialSink) -> Result<(), String> {
        Acc::put_u32(out, legs.len() as u32)?;
        let mut bytes = [0; LEG_CHUNK * 8];
        for ids in legs.ids.chunks(LEG_CHUNK) {
            for (to, id) in bytes.chunks_exact_mut(8).zip(ids) {
                to.copy_from_slice(&id.to_le_bytes());
            }
            out.put(&bytes[..ids.len() * 8])?;
        }
        out.put(legs.pops.as_flattened())?;
        for us in legs.us.chunks(LEG_CHUNK) {
            for (to, us) in bytes.chunks_exact_mut(4).zip(us) {
                to.copy_from_slice(&us.to_le_bytes());
            }
            out.put(&bytes[..us.len() * 4])?;
        }
        Ok(())
    }
}

impl Acc {
    #[inline]
    pub(super) fn put_u32(out: &mut impl PartialSink, v: u32) -> Result<(), String> {
        out.put_u32(v)
    }
    #[inline]
    fn put_u64(out: &mut impl PartialSink, v: u64) -> Result<(), String> {
        out.put_u64(v)
    }
    #[inline]
    pub(super) fn put_i64(out: &mut impl PartialSink, v: i64) -> Result<(), String> {
        out.put_i64(v)
    }
    #[inline]
    fn put_f64(out: &mut impl PartialSink, v: f64) -> Result<(), String> {
        out.put_f64(v)
    }
    #[inline]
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
                Cell::Null => out.put_u8(0)?,
                Cell::I(i) => {
                    out.put_u8(1)?;
                    Self::put_i64(out, *i)?;
                }
                Cell::F(f) => {
                    out.put_u8(2)?;
                    Self::put_f64(out, *f)?;
                }
                Cell::S(s) => {
                    out.put_u8(3)?;
                    Self::put_str(out, s)?;
                }
                Cell::H(h) => {
                    scratch.clear();
                    if h.encode_into(scratch) {
                        out.put_u8(4)?;
                        Self::put_u32(out, scratch.len() as u32)?;
                        out.put(scratch)?;
                    } else {
                        out.put_u8(0)?;
                    }
                }
                Cell::PackedHist(bytes) => {
                    out.put_u8(4)?;
                    Self::put_u32(out, bytes.len() as u32)?;
                    out.put(bytes)?;
                }
                Cell::Sketch(hll) => {
                    out.put_u8(5)?;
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
            out.put_u8(u8::from(*capped))?;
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
            Self::put_f64(out, acc.total)?;
            out.put_u8(u8::from(acc.truncated))?;
            Self::put_u64(out, acc.sources)?;
            Self::put_u32(out, acc.values.len() as u32)?;
            for (val, v) in &acc.values {
                Self::put_str(out, val)?;
                Self::put_f64(out, v.count)?;
                Self::put_f64(out, v.ip_rows)?;
                out.put_u8(u8::from(v.capped))?;
                match &v.sketch {
                    Some(hll) => {
                        out.put_u8(1)?;
                        Self::put_hll(out, hll, scratch)?;
                    }
                    None => out.put_u8(0)?,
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
                    out.put_u8(1)?;
                    Self::put_str(out, j)?;
                }
                None => out.put_u8(0)?,
            }
            Self::put_cells(out, cells, scratch)?;
        }
        Ok(())
    }

    fn write_group_section(
        out: &mut impl PartialSink,
        timed: bool,
        fields: &BTreeMap<String, GroupAcc>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, fields.len() as u32)?;
        for (field, acc) in fields {
            debug_assert_eq!(matches!(acc.values, GroupRows::Timed(_)), timed);
            Self::put_str(out, field)?;
            Self::put_f64(out, acc.total)?;
            out.put_u8(u8::from(acc.truncated))?;
            Self::put_u64(out, acc.sources)?;
            match &acc.values {
                GroupRows::Untimed(map) => {
                    Self::put_u32(out, map.len() as u32)?;
                    for (val, cells) in map {
                        Self::put_str(out, val)?;
                        Self::put_cells(out, cells, scratch)?;
                    }
                }
                GroupRows::Timed(map) => {
                    Self::put_u32(out, map.len() as u32)?;
                    for (val, rows) in map {
                        Self::put_str(out, val)?;
                        Self::put_u32(out, rows.len() as u32)?;
                        for (bucket, cells) in rows {
                            Self::put_i64(out, *bucket)?;
                            Self::put_cells(out, cells, scratch)?;
                        }
                    }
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
            Self::put_f64(out, acc.total)?;
            out.put(&[u8::from(acc.truncated)])?;
            Self::put_u64(out, acc.sources)?;
            Self::put_u32(out, acc.values.len() as u32)?;
            for (value, slice) in &acc.values {
                Self::put_str(out, value)?;
                Self::put_f64(out, slice.requests)?;
                Self::put_hll(out, &slice.ips, scratch)?;
                Self::put_u32(out, slice.minutes.len() as u32)?;
                for (minute, cells) in &slice.minutes {
                    Self::put_i64(out, *minute)?;
                    Self::put_cells(out, cells, scratch)?;
                }
                Self::put_u32(out, slice.fields.len() as u32)?;
                for (field, f) in &slice.fields {
                    Self::put_str(out, field)?;
                    Self::put_f64(out, f.total)?;
                    out.put_u8(u8::from(f.truncated))?;
                    Self::put_u32(out, f.values.len() as u32)?;
                    for (v, n) in &f.values {
                        Self::put_str(out, v)?;
                        Self::put_f64(out, *n)?;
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
        for (group, fields) in GROUPS.iter().zip(&self.groups) {
            Self::write_group_section(out, group.timed, fields, &mut scratch)?;
        }
        Self::write_sample_section(out, &self.sample, &mut scratch)?;
        Self::write_pivots_section(out, &self.pivots, &mut scratch)?;
        Self::write_field_ip_sources_section(out, &self.field_ip_sources)?;
        ShieldJoin::encode(self.shield_join.as_ref(), out)?;
        out.put_u8(u8::from(self.foreign))?;
        Self::put_f64(out, self.min_sample_prob)?;
        out.put_u8(u8::from(self.weights_exact))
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
        for (group_def, group) in GROUPS.iter().zip(&mut self.groups) {
            let fields = std::mem::take(group);
            Self::write_group_section(out, group_def.timed, &fields, &mut scratch)?;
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
        out.put_u8(u8::from(self.foreign))?;
        Self::put_f64(out, self.min_sample_prob)?;
        out.put_u8(u8::from(self.weights_exact))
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
        let Some(header) = parse_packed_header(head).filter(|h| h.parts == objects.len()) else {
            return Err("partial_unreadable:part_count".into());
        };
        if header.raw_len > PARTIAL_RAW_MAX {
            return Err("partial_unreadable:raw_len_max".into());
        }
        verify_parts_tag(header, &objects[1..])?;
        let raw_len = usize::try_from(header.raw_len)
            .map_err(|_| "partial_unreadable:raw_len_overflow".to_string())?;
        let decoder =
            zstd::stream::read::Decoder::new(ChunkedVecReader::new(objects, header.head_len))
                .map_err(|e| zstd_error_token("zstd_init", &e))?;
        self.absorb_reader(decoder, raw_len)
    }

    fn absorb_reader<R: std::io::Read>(&mut self, reader: R, raw_len: usize) -> Result<(), String> {
        const STREAM_BUF_CAP: usize = 32 * 1024;

        struct StreamCur<R> {
            reader: R,
            buf: Vec<u8>,
            pos: usize,
            filled: usize,
            remaining: usize,
            scratch: Vec<u8>,
        }
        impl<R: std::io::Read> StreamCur<R> {
            fn new(reader: R, remaining: usize) -> Self {
                Self {
                    reader,
                    buf: vec![0u8; remaining.clamp(1, STREAM_BUF_CAP)],
                    pos: 0,
                    filled: 0,
                    remaining,
                    scratch: Vec::new(),
                }
            }
            fn read_error(err: &std::io::Error) -> String {
                zstd_error_token("zstd_read", err)
            }
            fn refill(&mut self) -> Result<usize, String> {
                self.pos = 0;
                self.filled = 0;
                loop {
                    match self.reader.read(&mut self.buf) {
                        Ok(n) => {
                            self.filled = n;
                            return Ok(n);
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) => return Err(Self::read_error(&e)),
                    }
                }
            }
            fn read_exact_slice(&mut self, mut dst: &mut [u8]) -> Result<(), String> {
                if self.remaining < dst.len() {
                    return Err("partial_unreadable:eof".to_string());
                }
                let need = dst.len();
                while !dst.is_empty() {
                    let avail = self.filled - self.pos;
                    if avail > 0 {
                        let take = avail.min(dst.len());
                        dst[..take].copy_from_slice(&self.buf[self.pos..self.pos + take]);
                        self.pos += take;
                        dst = &mut dst[take..];
                    } else if dst.len() >= self.buf.len() {
                        match self.reader.read(dst) {
                            Ok(0) => return Err("partial_unreadable:eof".to_string()),
                            Ok(n) => dst = &mut dst[n..],
                            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                            Err(e) => return Err(Self::read_error(&e)),
                        }
                    } else if self.refill()? == 0 {
                        return Err("partial_unreadable:eof".to_string());
                    }
                }
                self.remaining -= need;
                Ok(())
            }
            #[inline]
            fn read_array<const N: usize>(&mut self) -> Result<[u8; N], String> {
                if self.remaining < N {
                    return Err("partial_unreadable:eof".to_string());
                }
                if let Some(&bytes) = self.buf[self.pos..self.filled].first_chunk::<N>() {
                    self.pos += N;
                    self.remaining -= N;
                    return Ok(bytes);
                }
                let mut b = [0u8; N];
                self.read_exact_slice(&mut b)?;
                Ok(b)
            }
            fn read_temp(&mut self, n: usize) -> Result<&[u8], String> {
                if n > self.remaining {
                    return Err("partial_unreadable:eof".to_string());
                }
                if self.filled - self.pos >= n {
                    let start = self.pos;
                    self.pos += n;
                    self.remaining -= n;
                    return Ok(&self.buf[start..self.pos]);
                }
                let mut scratch = std::mem::take(&mut self.scratch);
                scratch.resize(n, 0);
                let res = self.read_exact_slice(&mut scratch[..n]);
                self.scratch = scratch;
                res?;
                Ok(&self.scratch[..n])
            }
            #[inline]
            fn u8(&mut self) -> Result<u8, String> {
                Ok(self.read_array::<1>()?[0])
            }
            #[inline]
            fn u32(&mut self) -> Result<u32, String> {
                Ok(u32::from_le_bytes(self.read_array()?))
            }
            #[inline]
            fn u64(&mut self) -> Result<u64, String> {
                Ok(u64::from_le_bytes(self.read_array()?))
            }
            #[inline]
            fn i64(&mut self) -> Result<i64, String> {
                Ok(i64::from_le_bytes(self.read_array()?))
            }
            #[inline]
            fn f64(&mut self) -> Result<f64, String> {
                Ok(f64::from_le_bytes(self.read_array()?))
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
            fn cells_into(&mut self, out: &mut Vec<Cell>) -> Result<(), String> {
                out.clear();
                let len = self.u32()? as usize;
                if len > self.remaining {
                    return Err("partial_unreadable:cells_len".to_string());
                }
                out.reserve(len.min(64));
                for _ in 0..len {
                    let cell = match self.u8()? {
                        0 => Cell::Null,
                        1 => Cell::I(self.i64()?),
                        2 => Cell::F(self.f64()?),
                        3 => Cell::S(self.str()?),
                        4 => {
                            let len = self.u32()? as usize;
                            let bytes = self.read_temp(len)?;
                            match Hist::decode_or_forward(bytes)
                                .ok_or_else(|| "partial_unreadable:hist".to_string())?
                            {
                                DecodedHist::Forward(raw) => Cell::PackedHist(raw.into()),
                                DecodedHist::Decoded(hist) => Cell::H(Box::new(hist)),
                            }
                        }
                        5 => Cell::Sketch(Box::new(self.hll()?)),
                        _ => return Err("partial_unreadable:cell_tag".to_string()),
                    };
                    out.push(cell);
                }
                Ok(())
            }
            fn hll(&mut self) -> Result<Hll, String> {
                let len = self.u32()? as usize;
                let bytes = self.read_temp(len)?;
                Hll::from_bytes(bytes).ok_or_else(|| "partial_unreadable:hll".to_string())
            }
            /// At most `left` legs, which it counts down.
            fn legs(&mut self, left: &mut usize) -> Result<Legs, String> {
                let n = self.u32()? as usize;
                if n > *left || n > self.remaining / HELD_LEG_BYTES {
                    return Err("partial_unreadable:shield_legs".to_string());
                }
                *left -= n;
                let mut legs = Legs {
                    ids: Vec::with_capacity(n),
                    pops: vec![[0; 3]; n],
                    us: Vec::with_capacity(n),
                };
                let mut bytes = [0; LEG_CHUNK * 8];
                while legs.ids.len() < n {
                    let chunk = &mut bytes[..(n - legs.ids.len()).min(LEG_CHUNK) * 8];
                    self.read_exact_slice(chunk)?;
                    let ids = chunk.as_chunks::<8>().0;
                    legs.ids
                        .extend(ids.iter().map(|&id| u64::from_le_bytes(id)));
                }
                self.read_exact_slice(legs.pops.as_flattened_mut())?;
                while legs.us.len() < n {
                    let chunk = &mut bytes[..(n - legs.us.len()).min(LEG_CHUNK) * 4];
                    self.read_exact_slice(chunk)?;
                    let us = chunk.as_chunks::<4>().0;
                    legs.us.extend(us.iter().map(|&us| u32::from_le_bytes(us)));
                }
                Ok(legs)
            }
            fn finish(&mut self) -> Result<(), String> {
                if self.remaining != 0 {
                    return Err("partial_unreadable:remaining".to_string());
                }
                if self.pos < self.filled {
                    return Err("partial_unreadable:trailing".to_string());
                }
                let mut trailing = [0u8; 1];
                loop {
                    match self.reader.read(&mut trailing) {
                        Ok(0) => return Ok(()),
                        Ok(_) => return Err("partial_unreadable:trailing".to_string()),
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                            return Err("partial_unreadable:eof".to_string())
                        }
                        Err(_) => return Err("partial_unreadable:trailing".to_string()),
                    }
                }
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
        let mut row_cells = Vec::new();

        let ov_len = cur.u32()? as usize;
        if ov_len > cur.remaining / 16 {
            return Err("partial_unreadable:overview".to_string());
        }
        for _ in 0..ov_len {
            let hour = cur.i64()?;
            cur.cells_into(&mut row_cells)?;
            if row_cells.len() > OV_COLS.len() {
                return Err("partial_unreadable:overview".into());
            }
            let hll = cur.hll()?;
            let capped = cur.u8()? != 0;
            match self.overview.entry(hour) {
                Entry::Vacant(slot) => {
                    row_cells.resize(OV_COLS.len(), Cell::Null);
                    slot.insert((std::mem::take(&mut row_cells), hll, capped));
                }
                Entry::Occupied(mut held) => {
                    let held = held.get_mut();
                    merge_cells(&mut held.0, &mut row_cells, OV_COLS);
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
            cur.cells_into(&mut row_cells)?;
            merge_row(&mut self.minutes, minute, &mut row_cells, TS_COLS);
        }

        let fld_len = cur.u32()? as usize;
        if fld_len > cur.remaining / 17 {
            return Err("partial_unreadable:fields".to_string());
        }
        for _ in 0..fld_len {
            let acc = self.fields.entry(cur.str()?).or_default();
            acc.total += cur.f64()?;
            acc.truncated |= cur.u8()? != 0;
            acc.sources = acc.sources.saturating_add(cur.u64()?);
            let val_len = cur.u32()? as usize;
            if val_len > cur.remaining / 22 {
                return Err("partial_unreadable:field_values".to_string());
            }
            if val_len > 0 {
                acc.pruned = false;
            }
            if acc.values.is_empty() {
                acc.values.reserve(val_len);
            }
            for _ in 0..val_len {
                cur.str_into(&mut val)?;
                let count = cur.f64()?;
                let ip_rows = cur.f64()?;
                let capped = cur.u8()? != 0;
                let sketch = if cur.u8()? != 0 {
                    acc.sketches_pruned = false;
                    Some(Box::new(cur.hll()?))
                } else {
                    None
                };
                match acc.values.get_mut(val.as_str()) {
                    Some(held) => {
                        held.count += count;
                        held.ip_rows += ip_rows;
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
        if ses_len > 0 {
            self.sessions_pruned = false;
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
            cur.cells_into(&mut row_cells)?;
            match self.sessions.entry((ip, ja4)) {
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(std::mem::take(&mut row_cells));
                }
                std::collections::hash_map::Entry::Occupied(mut held) => {
                    merge_cells(held.get_mut(), &mut row_cells, SESSION_COLS);
                }
            }
        }

        for (group, fields) in GROUPS.iter().zip(&mut self.groups) {
            let f_len = cur.u32()? as usize;
            if f_len > cur.remaining / 5 {
                return Err("partial_unreadable:groups".to_string());
            }
            for _ in 0..f_len {
                let acc = fields
                    .entry(cur.str()?)
                    .or_insert_with(|| GroupAcc::new(group.timed));
                acc.total += cur.f64()?;
                acc.truncated |= cur.u8()? != 0;
                acc.sources = acc.sources.saturating_add(cur.u64()?);
                let v_len = cur.u32()? as usize;
                if v_len > cur.remaining / 8 {
                    return Err("partial_unreadable:group_values".to_string());
                }
                if v_len > 0 {
                    acc.pruned = false;
                }
                match &mut acc.values {
                    GroupRows::Untimed(map) => {
                        if map.is_empty() {
                            map.reserve(v_len);
                        }
                        for _ in 0..v_len {
                            cur.str_into(&mut val)?;
                            cur.cells_into(&mut row_cells)?;
                            match map.get_mut(val.as_str()) {
                                Some(held) => merge_cells(held, &mut row_cells, group.cols),
                                None => {
                                    map.insert(
                                        val.as_str().to_owned(),
                                        std::mem::take(&mut row_cells),
                                    );
                                }
                            }
                        }
                    }
                    GroupRows::Timed(map) => {
                        if map.is_empty() {
                            map.reserve(v_len);
                        }
                        for _ in 0..v_len {
                            cur.str_into(&mut val)?;
                            let r_len = cur.u32()? as usize;
                            if r_len > cur.remaining / 12 {
                                return Err("partial_unreadable:group_rows".to_string());
                            }
                            match map.get_mut(val.as_str()) {
                                Some(rows) => {
                                    for _ in 0..r_len {
                                        let bucket = cur.i64()?;
                                        cur.cells_into(&mut row_cells)?;
                                        merge_row(rows, bucket, &mut row_cells, group.cols);
                                    }
                                }
                                None => {
                                    let mut rows = BTreeMap::new();
                                    for _ in 0..r_len {
                                        let bucket = cur.i64()?;
                                        cur.cells_into(&mut row_cells)?;
                                        merge_row(&mut rows, bucket, &mut row_cells, group.cols);
                                    }
                                    map.insert(val.as_str().to_owned(), rows);
                                }
                            }
                        }
                    }
                }
            }
        }

        let s_len = cur.u32()? as usize;
        if s_len > cur.remaining / 20 {
            return Err("partial_unreadable:sample".to_string());
        }
        if s_len > 0 {
            self.sample_pruned = false;
        }
        for _ in 0..s_len {
            let key = cur.i64()?;
            let ts = cur.i64()?;
            cur.cells_into(&mut row_cells)?;
            self.sample.push((key, ts, std::mem::take(&mut row_cells)));
        }

        let p_len = cur.u32()? as usize;
        if p_len > cur.remaining / 17 {
            return Err("partial_unreadable:pivots".to_string());
        }
        for _ in 0..p_len {
            let acc = self.pivots.entry(cur.str()?).or_default();
            acc.total += cur.f64()?;
            acc.truncated |= cur.u8()? != 0;
            acc.sources = acc.sources.saturating_add(cur.u64()?);
            let v_len = cur.u32()? as usize;
            if v_len > cur.remaining / 24 {
                return Err("partial_unreadable:pivot_values".to_string());
            }
            if v_len > 0 {
                acc.pruned = false;
            }
            if acc.values.is_empty() {
                acc.values.reserve(v_len);
            }
            for _ in 0..v_len {
                let slice = acc.values.entry(cur.str()?).or_default();
                slice.requests += cur.f64()?;
                slice.ips.merge(&cur.hll()?);
                let m_len = cur.u32()? as usize;
                if m_len > cur.remaining / 12 {
                    return Err("partial_unreadable:pivot_minutes".to_string());
                }
                for _ in 0..m_len {
                    let minute = cur.i64()?;
                    cur.cells_into(&mut row_cells)?;
                    merge_row(&mut slice.minutes, minute, &mut row_cells, TS_COLS);
                }
                let f_len = cur.u32()? as usize;
                if f_len > cur.remaining / 5 {
                    return Err("partial_unreadable:pivot_fields".to_string());
                }
                for _ in 0..f_len {
                    let f = slice.fields.entry(cur.str()?).or_default();
                    f.total += cur.f64()?;
                    f.truncated |= cur.u8()? != 0;
                    let n_len = cur.u32()? as usize;
                    if n_len > cur.remaining / 12 {
                        return Err("partial_unreadable:pivot_field_values".to_string());
                    }
                    if n_len > 0 {
                        f.pruned = false;
                    }
                    if f.values.is_empty() {
                        f.values.reserve(n_len);
                    }
                    for _ in 0..n_len {
                        cur.str_into(&mut val)?;
                        let count = cur.f64()?;
                        match f.values.get_mut(val.as_str()) {
                            Some(held) => *held += count,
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
            tag @ 1..=7 if tag & 1 == 1 && self.step == summary::SERIES_STEP_MS => {
                let mut left = MAX_HELD_LEGS;
                let mut join = ShieldJoin {
                    follows: tag & 2 != 0,
                    lost: tag & 4 != 0,
                    early: cur.legs(&mut left)?,
                    ..Default::default()
                };
                for _ in 0..cur.u32()? {
                    let start = cur.i64()?;
                    if join
                        .windows
                        .last_key_value()
                        .is_some_and(|(&s, _)| s >= start)
                    {
                        return Err("partial_unreadable:shield_windows".to_string());
                    }
                    let window = JoinWindow {
                        edges: cur.legs(&mut left)?,
                        shields: cur.legs(&mut left)?,
                    };
                    join.windows.insert(start, window);
                }
                Some(join)
            }
            _ => return Err("partial_unreadable:shield_join_tag".to_string()),
        };
        let foreign = cur.u8()? != 0;
        let min_sample_prob = cur.f64()?;
        let weights_exact = cur.u8()? != 0;
        if !min_sample_prob.is_finite() || min_sample_prob <= 0.0 || min_sample_prob > 1.0 {
            return Err("partial_unreadable:min_sample_prob".to_string());
        }
        cur.finish()?;

        self.shield_join = if self.sources == 0 {
            join
        } else {
            let pending = self.groups[group_index("shield_routes").expect("shield group")]
                .entry(PENDING_ROUTES.to_owned())
                .or_default();
            pending.pruned = false;
            self.shield_join
                .take()
                .zip(join)
                .and_then(|(mut held, next)| held.append(next, pending).map(|()| held))
        };
        self.sources = self.sources.saturating_add(sources);
        self.empty_sources = self.empty_sources.saturating_add(empty_sources);
        self.foreign |= foreign;
        self.min_sample_prob = self.min_sample_prob.min(min_sample_prob);
        self.weights_exact &= weights_exact;
        Ok(())
    }
}

/// Adds `cells` to the row at `key`.
fn merge_row(
    rows: &mut BTreeMap<i64, Vec<Cell>>,
    key: i64,
    cells: &mut Vec<Cell>,
    cols: &[(summary::C, Op)],
) {
    match rows.entry(key) {
        Entry::Vacant(slot) => {
            slot.insert(std::mem::take(cells));
        }
        Entry::Occupied(mut held) => merge_cells(held.get_mut(), cells, cols),
    }
}

fn merge_cells(into: &mut [Cell], from: &mut Vec<Cell>, cols: &[(summary::C, Op)]) {
    for ((held, cell), (_, op)) in into.iter_mut().zip(from.drain(..)).zip(cols) {
        merge_cell(held, cell, *op);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::hist::{Bucket, VERSION, VERSION_V3};
    use std::io::{self, Read};
    use std::time::Instant;

    struct ShortInterruptedReader<'a> {
        data: &'a [u8],
        pos: usize,
        chunk: usize,
        step: usize,
    }

    impl<'a> Read for ShortInterruptedReader<'a> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.step += 1;
            if self.step.is_multiple_of(5) {
                return Err(io::Error::from(io::ErrorKind::Interrupted));
            }
            let rem = self.data.len() - self.pos;
            if rem == 0 {
                return Ok(0);
            }
            let n = rem.min(self.chunk).min(buf.len());
            buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
            self.pos += n;
            Ok(n)
        }
    }

    fn make_hist(seed: i64, buckets: i16) -> Hist {
        let start = 20 + (seed % 100) as i16;
        let mut h = Hist::default();
        h.min = 120 + seed;
        h.max = 250_000 + seed * 10;
        h.under = (seed % 3) as u64;
        h.over = (seed % 2) as u64;
        h.buckets = (0..buckets)
            .map(|i| Bucket::new(start + i * 3, (seed as u64 % 50) + i as u64 + 1))
            .collect();
        h
    }

    fn make_synthetic_acc(session_rows: usize, asn_count: usize, ts_per_asn: usize) -> Acc {
        let start = 1_799_971_200_i64 * 1000;
        let mut acc = Acc::new(Unit::Day);
        acc.sources = 12;
        for h in 0..24_i64 {
            let mut cells = vec![Cell::Null; OV_COLS.len()];
            for (cell, (c, op)) in cells.iter_mut().zip(OV_COLS) {
                *cell = match op {
                    Op::Merge => Cell::H(Box::new(make_hist(h, 24))),
                    Op::Sum if matches!(summary::COLS[*c as usize].1, summary::Ty::F64) => {
                        Cell::F((1000 + h * 13) as f64)
                    }
                    Op::Sum => Cell::I(1000 + h * 13),
                    _ => Cell::Null,
                };
            }
            acc.overview
                .insert(start + h * 3_600_000, (cells, Hll::default(), false));
        }
        for m in 0..1440_i64 {
            let cells: Vec<Cell> = TS_COLS
                .iter()
                .enumerate()
                .map(|(i, _)| Cell::F((m * 7 + i as i64) as f64))
                .collect();
            acc.minutes.insert(start + m * 60_000, cells);
        }
        for s in 0..session_rows {
            let mut cells = vec![Cell::Null; SESSION_COLS.len()];
            for (i, (cell, (c, op))) in cells.iter_mut().zip(SESSION_COLS).enumerate() {
                *cell = match (i, op) {
                    (3, _) => Cell::S("US".to_owned()),
                    (4, _) => Cell::S(format!("AS{}", 64500 + (s % 20))),
                    (12, _) => Cell::S("Mozilla/5.0 synthetic".to_owned()),
                    (_, Op::Min) => Cell::I(start + s as i64),
                    (_, Op::Max) => Cell::I(start + s as i64 + 500),
                    _ if matches!(summary::COLS[*c as usize].1, summary::Ty::F64) => {
                        Cell::F((s * 3 + i) as f64)
                    }
                    _ => Cell::I((s * 3 + i) as i64),
                };
            }
            acc.sessions.insert(
                (
                    format!("198.51.100.{}", s % 256),
                    Some(format!("t13d{:08x}", s)),
                ),
                cells,
            );
        }
        let series = group_index("series5").expect("series5 group");
        let cols = GROUPS[series].cols;
        let group = acc.group_acc(series, "asn");
        group.sources = 12;
        for a in 0..asn_count {
            let rows = group
                .values
                .timed_mut()
                .entry(format!("{}", 64500 + a))
                .or_default();
            for t in 0..ts_per_asn {
                let mut cells = vec![Cell::Null; cols.len()];
                for (i, (cell, (_, op))) in cells.iter_mut().zip(cols).enumerate() {
                    *cell = match (i, op) {
                        (6, _) => Cell::F(0.01 * (t % 10) as f64),
                        (8, _) => Cell::F(37.7749),
                        (9, _) => Cell::F(-122.4194),
                        (11, _) => Cell::S(format!("asn-label-{a}")),
                        (_, Op::Merge) => Cell::H(Box::new(make_hist((a * 31 + t + i) as i64, 24))),
                        _ => Cell::F((a * 100 + t + i) as f64),
                    };
                }
                rows.insert(start + t as i64 * 300_000, cells);
            }
        }
        acc
    }

    fn hist_count(cell: &Cell) -> u64 {
        match cell {
            Cell::H(h) => h.count(),
            Cell::PackedHist(bytes) => Hist::from_bytes(bytes).expect("valid hist").count(),
            _ => 0,
        }
    }

    fn total_series_hist_count(acc: &Acc) -> u64 {
        let series = group_index("series5").expect("series5 group");
        acc.groups[series]["asn"]
            .values
            .timed()
            .values()
            .flat_map(|rows| rows.values())
            .flatten()
            .map(hist_count)
            .sum()
    }

    fn encode_acc_with_cell(hist_blob: &[u8]) -> Vec<u8> {
        let mut raw = Vec::new();
        raw.extend_from_slice(PARTIAL_MAGIC);
        raw.extend_from_slice(&1u64.to_le_bytes()); // sources
        raw.extend_from_slice(&0u64.to_le_bytes()); // empty_sources
        raw.extend_from_slice(&0u32.to_le_bytes()); // overview
        raw.extend_from_slice(&1u32.to_le_bytes()); // minutes len
        raw.extend_from_slice(&1_000i64.to_le_bytes()); // minute key
        raw.extend_from_slice(&1u32.to_le_bytes()); // cells len
        raw.push(4); // hist tag
        raw.extend_from_slice(&(hist_blob.len() as u32).to_le_bytes());
        raw.extend_from_slice(hist_blob);
        raw.extend_from_slice(&0u32.to_le_bytes()); // fields
        raw.extend_from_slice(&0u32.to_le_bytes()); // sessions
        for _ in 0..GROUPS.len() {
            raw.extend_from_slice(&0u32.to_le_bytes());
        }
        raw.extend_from_slice(&0u32.to_le_bytes()); // sample
        raw.extend_from_slice(&0u32.to_le_bytes()); // pivots
        raw.extend_from_slice(&0u32.to_le_bytes()); // field_ip_sources
        raw.push(0); // shield_join = None
        raw.push(0); // foreign = false
        raw.extend_from_slice(&1.0f64.to_le_bytes()); // min_sample_prob = 1.0
        raw.push(1); // weights_exact = true
        raw
    }

    fn encode_raw_with_session_str(s_len: usize) -> Vec<u8> {
        let mut raw = Vec::new();
        raw.extend_from_slice(PARTIAL_MAGIC);
        raw.extend_from_slice(&1u64.to_le_bytes());
        raw.extend_from_slice(&0u64.to_le_bytes());
        raw.extend_from_slice(&0u32.to_le_bytes()); // overview
        raw.extend_from_slice(&0u32.to_le_bytes()); // minutes
        raw.extend_from_slice(&0u32.to_le_bytes()); // fields
        raw.extend_from_slice(&1u32.to_le_bytes()); // sessions len
        raw.extend_from_slice(&(s_len as u32).to_le_bytes());
        raw.resize(raw.len() + s_len, b'a');
        raw.push(0); // ja4 = None
        raw.extend_from_slice(&0u32.to_le_bytes()); // cells len
        for _ in 0..GROUPS.len() {
            raw.extend_from_slice(&0u32.to_le_bytes());
        }
        raw.extend_from_slice(&0u32.to_le_bytes()); // sample
        raw.extend_from_slice(&0u32.to_le_bytes()); // pivots
        raw.extend_from_slice(&0u32.to_le_bytes()); // field_ip_sources
        raw.push(0); // shield_join = None
        raw.push(0); // foreign = false
        raw.extend_from_slice(&1.0f64.to_le_bytes()); // min_sample_prob = 1.0
        raw.push(1); // weights_exact = true
        raw
    }

    #[test]
    fn benchmark_decode_and_absorb_packed_v3_partial() {
        let acc = make_synthetic_acc(2000, 30, 40);
        let raw = acc.encode_partial();
        let packed = acc.encode_packed_ref(PARTIAL_PART_LIMIT).expect("pack");
        let packed_bytes: usize = packed.iter().map(Vec::len).sum();
        let expected_hists = total_series_hist_count(&acc);

        let mut decode_ms = Vec::new();
        for _ in 0..5 {
            let t0 = Instant::now();
            let decoded =
                Acc::decode_packed_partial(packed.clone(), Unit::Day).expect("decode packed");
            decode_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
            assert_eq!(decoded.overview.len(), 24);
            assert_eq!(decoded.minutes.len(), 1440);
            assert_eq!(decoded.sessions.len(), 2000);
            assert_eq!(total_series_hist_count(&decoded), expected_hists);
        }

        let mut absorb_ms = Vec::new();
        for _ in 0..5 {
            let mut target =
                Acc::decode_packed_partial(packed.clone(), Unit::Day).expect("seed target");
            let t0 = Instant::now();
            target
                .absorb_packed(packed.clone())
                .expect("absorb occupied");
            absorb_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
            assert_eq!(total_series_hist_count(&target), expected_hists * 2);
        }
        decode_ms.sort_by(f64::total_cmp);
        absorb_ms.sort_by(f64::total_cmp);
        eprintln!(
            "partial_io bench: raw={}B packed={}B decode_med={:.2}ms (min={:.2}ms) absorb_occupied_med={:.2}ms (min={:.2}ms)",
            raw.len(),
            packed_bytes,
            decode_ms[decode_ms.len() / 2],
            decode_ms[0],
            absorb_ms[absorb_ms.len() / 2],
            absorb_ms[0],
        );
    }

    #[test]
    fn short_reads_and_interrupted_decode_identically() {
        let acc = make_synthetic_acc(16, 4, 8);
        let raw = acc.encode_partial();
        let expected_hists = total_series_hist_count(&acc);
        for chunk in [1, 7, 1024] {
            let reader = ShortInterruptedReader {
                data: &raw,
                pos: 0,
                chunk,
                step: 0,
            };
            let mut decoded = Acc::new(Unit::Day);
            decoded
                .absorb_reader(reader, raw.len())
                .expect("short read decode");
            assert_eq!(decoded.overview.len(), 24);
            assert_eq!(decoded.minutes.len(), 1440);
            assert_eq!(decoded.sessions.len(), 16);
            assert_eq!(total_series_hist_count(&decoded), expected_hists);
        }
    }

    #[test]
    fn rejects_truncated_and_trailing_bytes_across_buffer_boundaries() {
        let base_overhead = encode_raw_with_session_str(0).len();
        for target_len in [base_overhead + 10, 32 * 1024, 32 * 1024 + 17] {
            let raw = encode_raw_with_session_str(target_len - base_overhead);
            assert_eq!(raw.len(), target_len);

            let mut ok = Acc::new(Unit::Day);
            ok.absorb_reader(io::Cursor::new(&raw), raw.len())
                .expect("exact length");

            let mut truncated = Acc::new(Unit::Day);
            let err = truncated
                .absorb_reader(io::Cursor::new(&raw[..raw.len() - 1]), raw.len())
                .unwrap_err();
            assert_eq!(err, "partial_unreadable:eof");

            let mut short_declared = Acc::new(Unit::Day);
            let err = short_declared
                .absorb_reader(io::Cursor::new(&raw), raw.len() - 1)
                .unwrap_err();
            assert!(is_partial_unreadable(&err), "{err}");

            let mut with_trailing = raw.clone();
            with_trailing.push(0x42);
            let mut trailing = Acc::new(Unit::Day);
            let err = trailing
                .absorb_reader(io::Cursor::new(&with_trailing), raw.len())
                .unwrap_err();
            assert_eq!(err, "partial_unreadable:trailing");
        }
    }

    #[test]
    fn handles_noncanonical_legacy_and_corrupt_hist_cells() {
        let canonical = [VERSION_V3, 0, 0, 200, 1, 200, 1, 0, 1];
        let mut noncanonical = canonical[..8].to_vec();
        noncanonical.extend_from_slice(&[0x81, 0x00]); // non-canonical count = 1
        let v2 = [VERSION, 0, 0, 200, 1, 200, 1, 0, 1];

        let mut acc_canon = Acc::new(Unit::Day);
        let raw_canon = encode_acc_with_cell(&canonical);
        acc_canon
            .absorb_reader(io::Cursor::new(&raw_canon), raw_canon.len())
            .expect("canonical v3");
        assert!(matches!(acc_canon.minutes[&1_000][0], Cell::PackedHist(_)));

        let mut acc_noncanon = Acc::new(Unit::Day);
        let raw_noncanon = encode_acc_with_cell(&noncanonical);
        acc_noncanon
            .absorb_reader(io::Cursor::new(&raw_noncanon), raw_noncanon.len())
            .expect("noncanonical v3");
        assert!(matches!(acc_noncanon.minutes[&1_000][0], Cell::H(_)));
        assert_eq!(
            hist_count(&acc_noncanon.minutes[&1_000][0]),
            hist_count(&acc_canon.minutes[&1_000][0])
        );

        let mut acc_v2 = Acc::new(Unit::Day);
        let raw_v2 = encode_acc_with_cell(&v2);
        acc_v2
            .absorb_reader(io::Cursor::new(&raw_v2), raw_v2.len())
            .expect("v2");
        assert!(matches!(acc_v2.minutes[&1_000][0], Cell::H(_)));
        assert_eq!(
            hist_count(&acc_v2.minutes[&1_000][0]),
            hist_count(&acc_canon.minutes[&1_000][0])
        );

        let mut straddle = Vec::new();
        let hist_blob = make_hist(7, 24).to_bytes().expect("encode hist");
        straddle.extend_from_slice(PARTIAL_MAGIC);
        straddle.extend_from_slice(&1u64.to_le_bytes());
        straddle.extend_from_slice(&0u64.to_le_bytes());
        straddle.extend_from_slice(&0u32.to_le_bytes());
        straddle.extend_from_slice(&1u32.to_le_bytes());
        straddle.extend_from_slice(&1_000i64.to_le_bytes());
        straddle.extend_from_slice(&2u32.to_le_bytes());
        straddle.push(3);
        let pad_len = 32 * 1024 - (straddle.len() + 4 + 1 + 4 + 3);
        straddle.extend_from_slice(&(pad_len as u32).to_le_bytes());
        straddle.resize(straddle.len() + pad_len, b'x');
        straddle.push(4);
        straddle.extend_from_slice(&(hist_blob.len() as u32).to_le_bytes());
        straddle.extend_from_slice(&hist_blob);
        straddle.extend_from_slice(&0u32.to_le_bytes());
        straddle.extend_from_slice(&0u32.to_le_bytes());
        for _ in 0..GROUPS.len() {
            straddle.extend_from_slice(&0u32.to_le_bytes());
        }
        straddle.extend_from_slice(&0u32.to_le_bytes());
        straddle.extend_from_slice(&0u32.to_le_bytes());
        straddle.extend_from_slice(&0u32.to_le_bytes());
        straddle.push(0);
        straddle.push(0);
        straddle.extend_from_slice(&1.0f64.to_le_bytes());
        straddle.push(1);
        let mut acc_straddle = Acc::new(Unit::Day);
        acc_straddle
            .absorb_reader(io::Cursor::new(&straddle), straddle.len())
            .expect("hist straddling 32 KiB buffer boundary");
        assert!(matches!(
            acc_straddle.minutes[&1_000][1],
            Cell::PackedHist(_)
        ));
        assert_eq!(
            hist_count(&acc_straddle.minutes[&1_000][1]),
            make_hist(7, 24).count()
        );

        for corrupt in [
            &[][..],
            &[0xff][..],
            &[VERSION_V3, 0, 0, 200, 1][..],
            &[VERSION_V3, 0, 0, 200, 1, 200, 1, 0, 0][..],
        ] {
            let raw_bad = encode_acc_with_cell(corrupt);
            let mut acc_bad = Acc::new(Unit::Day);
            let err = acc_bad
                .absorb_reader(io::Cursor::new(&raw_bad), raw_bad.len())
                .unwrap_err();
            assert_eq!(err, "partial_unreadable:hist");
        }
    }

    struct ErrorAfterPrefixReader<'a> {
        data: &'a [u8],
        pos: usize,
        limit: usize,
        kind: io::ErrorKind,
    }

    impl Read for ErrorAfterPrefixReader<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.pos >= self.limit {
                return Err(io::Error::new(self.kind, "synthetic read failure"));
            }
            let n = (self.limit - self.pos).min(buf.len());
            buf[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
            self.pos += n;
            Ok(n)
        }
    }

    fn fill_pseudo_random_urls(acc: &mut Acc, start: usize, count: usize) {
        let urls_idx = group_index("urls").expect("urls group");
        let url_acc = acc.group_acc(urls_idx, "url");
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for i in start..start + count {
            let mut key = String::with_capacity(140);
            for _ in 0..140 {
                state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
                let mut z = state;
                z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                z ^= z >> 31;
                key.push((b'!' + (z % 94) as u8) as char);
            }
            url_acc
                .values
                .untimed_mut()
                .insert(key, vec![Cell::F(i as f64)]);
        }
    }

    fn make_hour_with_join() -> Acc {
        let mut acc = Acc::new(Unit::Hour);
        acc.sources = 1;
        let mut join = ShieldJoin::following();
        for start in [60_000, 120_000] {
            join.push(
                start,
                &[1; summary::SHIELD_LEG_BYTES],
                &mut GroupAcc::default(),
            )
            .expect("push");
        }
        acc.shield_join = Some(join);
        acc
    }

    #[test]
    fn stream_cur_distinguishes_unexpected_eof_from_other_read_errors() {
        let small = encode_raw_with_session_str(16);
        let large = encode_raw_with_session_str(40 * 1024);
        let header_to_session_str = PARTIAL_MAGIC.len() + 8 + 8 + 4 + 4 + 4 + 4 + 4;
        for (raw, limit, non_eof_expected) in [
            (
                &small,
                10,
                "partial_unreadable:zstd_read_synthetic_read_failure",
            ),
            (
                &large,
                header_to_session_str,
                "partial_unreadable:zstd_read_synthetic_read_failure",
            ),
            (&small, small.len(), "partial_unreadable:trailing"),
        ] {
            for (kind, expected) in [
                (io::ErrorKind::UnexpectedEof, "partial_unreadable:eof"),
                (io::ErrorKind::Other, non_eof_expected),
            ] {
                let mut acc = Acc::new(Unit::Day);
                let reader = ErrorAfterPrefixReader {
                    data: raw,
                    pos: 0,
                    limit,
                    kind,
                };
                assert_eq!(acc.absorb_reader(reader, raw.len()).unwrap_err(), expected);
            }
        }
    }

    #[test]
    fn multipart_v13_roundtrips_and_torn_part_reports_zstd_read() {
        let mut acc = make_hour_with_join();
        fill_pseudo_random_urls(&mut acc, 0, 40_000);
        let packed = acc.encode_packed_ref(PARTIAL_PART_LIMIT).expect("pack");
        assert_eq!(packed.len(), 2);
        let decoded =
            Acc::decode_packed_partial(packed.clone(), Unit::Hour).expect("decode multipart");
        assert_eq!(decoded.shield_join, acc.shield_join);
        assert_eq!(
            decoded.groups[group_index("urls").expect("urls")]["url"]
                .values
                .len(),
            40_000
        );

        fill_pseudo_random_urls(&mut acc, 40_000, 200);
        let rebuilt = acc
            .encode_packed_owned(PARTIAL_PART_LIMIT)
            .expect("repack rebuilt");
        assert_eq!(rebuilt.len(), 2);
        assert_ne!(rebuilt[1], packed[1]);
        let torn = vec![packed[0].clone(), rebuilt[1].clone()];
        let err = match Acc::decode_packed_partial(torn, Unit::Hour) {
            Ok(_) => panic!("expected torn multipart partial to fail"),
            Err(err) => err,
        };
        assert_eq!(err, "partial_unreadable:parts_tag");
        let mut legacy_head = vec![0u8; PACKED_LEGACY_HEAD];
        legacy_head[..PACKED_LEGACY_MAGIC.len()].copy_from_slice(PACKED_LEGACY_MAGIC);
        legacy_head[5..9].copy_from_slice(&(2u32).to_le_bytes());
        let parsed_v5 = parse_packed_header(&packed[0]).expect("parse v5");
        legacy_head[9..17].copy_from_slice(&parsed_v5.raw_len.to_le_bytes());
        legacy_head.extend_from_slice(&packed[0][parsed_v5.head_len..]);
        // Corrupt the zstd frame header magic so decoding deterministically reports zstd_read_*.
        legacy_head[PACKED_LEGACY_HEAD] ^= 0xff;
        let legacy_torn = vec![legacy_head, rebuilt[1].clone()];
        let legacy_err = match Acc::decode_packed_partial(legacy_torn, Unit::Hour) {
            Ok(_) => panic!("expected torn legacy multipart partial to fail"),
            Err(err) => err,
        };
        assert!(
            legacy_err.starts_with("partial_unreadable:zstd_read_"),
            "{legacy_err}"
        );
        assert_eq!(crate::admin::safe_stage_error_code(&legacy_err), legacy_err);
    }

    #[test]
    fn zstd_error_token_sanitizes_caps_and_preserves_eof() {
        let eof = io::Error::new(io::ErrorKind::UnexpectedEof, "truncated");
        assert_eq!(
            zstd_error_token("zstd_read", &eof),
            "partial_unreadable:eof"
        );

        let corrupt = io::Error::new(io::ErrorKind::InvalidData, "Corrupted block detected");
        let corrupt_tok = zstd_error_token("zstd_read", &corrupt);
        assert_eq!(
            corrupt_tok,
            "partial_unreadable:zstd_read_corrupted_block_detected"
        );
        assert!(is_partial_unreadable(&corrupt_tok));
        assert_eq!(
            crate::admin::safe_stage_error_code(&corrupt_tok),
            corrupt_tok
        );

        let alloc = io::Error::other("Allocation error : not enough memory");
        let alloc_tok = zstd_error_token("zstd_read", &alloc);
        assert_eq!(
            alloc_tok,
            "partial_unreadable:zstd_read_allocation_error_not_enough_me"
        );
        assert_eq!(
            alloc_tok.strip_prefix("partial_unreadable:").unwrap().len(),
            40
        );
        assert!(is_partial_unreadable(&alloc_tok));
        assert_eq!(crate::admin::safe_stage_error_code(&alloc_tok), alloc_tok);

        let empty = io::Error::other("   !!!___   ");
        assert_eq!(
            zstd_error_token("zstd_init", &empty),
            "partial_unreadable:zstd_init"
        );
        assert_eq!(
            zstd_error_token("zstd_read", &empty),
            "partial_unreadable:zstd_read"
        );

        let messy = io::Error::other("foo__BAR: baz!");
        assert_eq!(
            zstd_error_token("zstd_read", &messy),
            "partial_unreadable:zstd_read_foo_bar_baz"
        );
    }

    #[test]
    fn tagged_multipart_header_and_legacy_v4_compat() {
        let mut raw = PARTIAL_MAGIC.to_vec();
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for _ in 0..512 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            raw.push((state >> 56) as u8);
        }
        let compressed = zstd::bulk::compress(&raw, 1).expect("compress");
        let limit = PACKED_HEAD + 16;
        let objects = pack_partial_chunks(raw.len(), &compressed, limit).expect("pack");
        assert!(objects.len() >= 3);
        let header = parse_packed_header(&objects[0]).expect("parse v5");
        assert_eq!(header.parts, objects.len());
        assert_eq!(header.raw_len, raw.len() as u64);
        assert_eq!(header.head_len, PACKED_HEAD);
        let tag1 = header.parts_tag.expect("multipart tag");
        assert_eq!(unpack_partial(&objects).expect("unpack v5"), raw);

        // Identical continuation bytes produce the same tag; changed bytes produce a new tag.
        let same = pack_partial_chunks(raw.len(), &compressed, limit).expect("repack");
        assert_eq!(
            parse_packed_header(&same[0]).expect("parse").parts_tag,
            Some(tag1)
        );
        let mut altered = compressed.clone();
        let last = altered.len() - 1;
        altered[last] ^= 0xff;
        let diff = pack_partial_chunks(raw.len(), &altered, limit).expect("pack altered");
        let tag2 = parse_packed_header(&diff[0])
            .expect("parse altered")
            .parts_tag
            .expect("altered tag");
        assert_ne!(tag2, tag1);

        // Legacy FLPB\x04 single- and multi-part heads remain readable without tags.
        let split_at = compressed.len() / 2;
        let mut legacy_head = Vec::with_capacity(PACKED_LEGACY_HEAD + split_at);
        legacy_head.extend_from_slice(PACKED_LEGACY_MAGIC);
        legacy_head.extend_from_slice(&2u32.to_le_bytes());
        legacy_head.extend_from_slice(&(raw.len() as u64).to_le_bytes());
        legacy_head.extend_from_slice(&compressed[..split_at]);
        let legacy_part = compressed[split_at..].to_vec();
        let legacy_hdr = parse_packed_header(&legacy_head).expect("parse v4");
        assert_eq!(legacy_hdr.parts, 2);
        assert_eq!(legacy_hdr.raw_len, raw.len() as u64);
        assert_eq!(legacy_hdr.head_len, PACKED_LEGACY_HEAD);
        assert_eq!(legacy_hdr.parts_tag, None);
        assert_eq!(unpack_partial(&[legacy_head, legacy_part]).unwrap(), raw);

        // Single-object FLPB\x05 omits parts_tag because no continuation objects exist.
        let single = pack_partial_chunks(raw.len(), &compressed, PACKED_HEAD + compressed.len())
            .expect("pack single");
        assert_eq!(single.len(), 1);
        assert_eq!(
            parse_packed_header(&single[0])
                .expect("parse single")
                .parts_tag,
            None
        );

        let head = "p/year=2027/month=01/day=15/partial=c2-n9-h00000000000000ab.parquet";
        let tagged = packed_part_key(head, Some(0x0123_4567_89ab_cdef), 2);
        assert_eq!(
            tagged,
            "p/year=2027/month=01/day=15/partial=c2-n9-h00000000000000ab-t0123456789abcdef-p2.parquet"
        );
        assert!(is_part_key(head, &tagged));
        assert!(is_part_key(head, &part_key(head, 1)));
        assert!(!is_part_key(head, head));
        assert!(!is_part_key(
            head,
            "p/year=2027/month=01/day=15/partial=c2-n9-h00000000000000ab-t0123456789ABCDEF-p2.parquet"
        ));
        assert!(!is_part_key(
            head,
            "p/year=2027/month=01/day=15/partial=c2-n9-h00000000000000ab-tshort-p2.parquet"
        ));
        assert!(!is_part_key(
            head,
            "p/year=2027/month=01/day=15/partial=c2-n9-h00000000000000ab-t0123456789abcdef-p.parquet"
        ));
        assert!(!is_part_key(
            head,
            "p/year=2027/month=01/day=15/partial=c3-n9-h00000000000000ab-t0123456789abcdef-p2.parquet"
        ));
        let heads = |candidate: &str| {
            let mut out = Vec::new();
            for_each_part_head(candidate, |h| out.push(h.to_owned()));
            out
        };
        assert_eq!(heads(&part_key(head, 1)), vec![head.to_owned()]);
        assert_eq!(
            heads(&tagged),
            vec![
                "p/year=2027/month=01/day=15/partial=c2-n9-h00000000000000ab-t0123456789abcdef.parquet"
                    .to_owned(),
                head.to_owned(),
            ]
        );
        assert!(heads(head).is_empty());
        assert!(heads(
            "p/year=2027/month=01/day=15/partial=c2-n9-h00000000000000ab-t0123456789abcdef-p.parquet"
        )
        .is_empty());
    }

    #[test]
    fn packed_v6_roundtrips_and_preserves_v5_and_v4_compat() {
        let acc = make_hour_with_join();
        let mut raw_acc = acc;
        fill_pseudo_random_urls(&mut raw_acc, 0, 200);
        let raw = raw_acc.encode_partial();
        let compressed = zstd::bulk::compress(&raw, 1).expect("compress");
        let limit = PACKED_HEAD + 32;

        // New writes emit FLPB\x06 with Fast64 tag.
        let v6 = pack_partial_chunks(raw.len(), &compressed, limit).expect("pack v6");
        assert!(v6.len() >= 3);
        assert!(v6[0].starts_with(PACKED_V6_MAGIC));
        let v6_hdr = parse_packed_header(&v6[0]).expect("parse v6");
        assert_eq!(v6_hdr.parts_tag_algo, Some(PartsTagAlgo::Fast64));
        assert_eq!(v6_hdr.parts_tag, Some(compute_parts_tag_v6(&v6[1..])));
        assert_eq!(unpack_partial(&v6).expect("unpack v6"), raw);
        let decoded_v6 = Acc::decode_packed_partial(v6.clone(), Unit::Hour).expect("decode v6");
        assert_eq!(decoded_v6.shield_join, raw_acc.shield_join);

        // Tampering with a v6 continuation byte fails verification.
        let mut v6_tampered = v6.clone();
        v6_tampered[1][0] ^= 0x01;
        assert_eq!(
            unpack_partial(&v6_tampered).unwrap_err(),
            "partial_unreadable:parts_tag"
        );
        assert_eq!(
            Acc::decode_packed_partial(v6_tampered, Unit::Hour)
                .err()
                .as_deref(),
            Some("partial_unreadable:parts_tag")
        );

        // A v6 tag is rejected if relabeled as FLPB\x05 (algorithm mismatch).
        let mut v6_as_v5 = v6.clone();
        v6_as_v5[0][..PACKED_MAGIC.len()].copy_from_slice(PACKED_MAGIC);
        assert_eq!(
            unpack_partial(&v6_as_v5).unwrap_err(),
            "partial_unreadable:parts_tag"
        );

        // Legacy FLPB\x05 with SHA-256 tag round-trips and detects tampering.
        let v5_tag = compute_parts_tag_v5(&v6[1..]);
        let mut v5 = v6.clone();
        v5[0][..PACKED_MAGIC.len()].copy_from_slice(PACKED_MAGIC);
        v5[0][17..25].copy_from_slice(&v5_tag.to_le_bytes());
        let v5_hdr = parse_packed_header(&v5[0]).expect("parse v5");
        assert_eq!(v5_hdr.parts_tag_algo, Some(PartsTagAlgo::Sha256));
        assert_eq!(v5_hdr.parts_tag, Some(v5_tag));
        assert_eq!(unpack_partial(&v5).expect("unpack v5"), raw);
        assert_eq!(
            Acc::decode_packed_partial(v5.clone(), Unit::Hour)
                .expect("decode v5")
                .shield_join,
            raw_acc.shield_join
        );
        let mut v5_tampered = v5;
        v5_tampered[2][0] ^= 0x80;
        assert_eq!(
            unpack_partial(&v5_tampered).unwrap_err(),
            "partial_unreadable:parts_tag"
        );
        assert_eq!(
            Acc::decode_packed_partial(v5_tampered, Unit::Hour)
                .err()
                .as_deref(),
            Some("partial_unreadable:parts_tag")
        );

        // Legacy FLPB\x04 remains readable through decode_packed_partial as well as unpack_partial.
        let mut v4_head = Vec::with_capacity(PACKED_LEGACY_HEAD + v6[0].len() - PACKED_HEAD);
        v4_head.extend_from_slice(PACKED_LEGACY_MAGIC);
        v4_head.extend_from_slice(&(v6.len() as u32).to_le_bytes());
        v4_head.extend_from_slice(&(raw.len() as u64).to_le_bytes());
        v4_head.extend_from_slice(&v6[0][PACKED_HEAD..]);
        let mut v4 = vec![v4_head];
        v4.extend_from_slice(&v6[1..]);
        assert_eq!(unpack_partial(&v4).expect("unpack v4"), raw);
        assert_eq!(
            Acc::decode_packed_partial(v4, Unit::Hour)
                .expect("decode v4")
                .shield_join,
            raw_acc.shield_join
        );

        // v6 rejects raw_len above PARTIAL_RAW_MAX.
        let over = PARTIAL_RAW_MAX + 1;
        let mut over_head = Vec::new();
        over_head.extend_from_slice(PACKED_V6_MAGIC);
        over_head.extend_from_slice(&1u32.to_le_bytes());
        over_head.extend_from_slice(&over.to_le_bytes());
        over_head.extend_from_slice(&0u64.to_le_bytes());
        assert_eq!(
            unpack_partial(&[over_head]).unwrap_err(),
            "partial_unreadable:raw_len_max"
        );

        // Fast64 tag respects empty parts, part boundaries, trailing zeros, and part ordering.
        assert_eq!(compute_parts_tag_v6(&[]), 0);
        assert_ne!(
            compute_parts_tag_v6(&[b"ab".to_vec(), b"c".to_vec()]),
            compute_parts_tag_v6(&[b"a".to_vec(), b"bc".to_vec()])
        );
        assert_ne!(
            compute_parts_tag_v6(&[b"a".to_vec()]),
            compute_parts_tag_v6(&[b"a\0".to_vec()])
        );
        assert_ne!(
            compute_parts_tag_v6(&[b"first".to_vec(), b"second".to_vec()]),
            compute_parts_tag_v6(&[b"second".to_vec(), b"first".to_vec()])
        );
        assert_ne!(
            compute_parts_tag_v6(&[Vec::new()]),
            compute_parts_tag_v6(&[Vec::new(), Vec::new()])
        );
    }
}
