//! Transition-matrix loader (FSM1 binary, served from a Fastly KV Store).
//!
//! The matrix is produced by `backend/scoring::build_matrix` (JSON on disk / FOS for
//! Python eval) and pushed to a Fastly **KV Store** (resource-link name
//! `scoring_matrix`, key `matrix`) in a compact binary form — `FSM1` — by the
//! backend's KV writers (`backend/scoring::serialize_kv`). We fetch +
//! decode it lazily on first use and cache it for the Wasm instance lifetime.
//!
//! Why binary (not JSON as before): the matrix is sparse (~38 K nonzero pairs
//! over ~8 K routes) but the JSON is ~1.85 MB, slow to fetch AND slow to parse
//! into nested `HashMap`s on a COLD Wasm instance — and Fastly Compute is
//! instance-per-request, so *every* L2 request is cold. FSM1 is ~5.6× smaller
//! and loads in one zero-allocation pass directly over the fetched byte buffer
//! (retaining only header offsets instead of allocating CSR vectors); route
//! resolution uses binary search in-place on `str_blob` and transition/row
//! lookups scan only the target row's uvarints. Only the fields the scorer
//! reads (version, vocab_size, counts, row_totals) are encoded —
//! `categories`/`anchors` are dropped.
//!
//! Why KV (not `include_bytes!`): the matrix is per-tenant; KV lets the backend
//! push a retrained matrix via the Fastly API with no Rust/Fastly toolchain.
//! There is no embedded fallback any more — a KV miss / parse error degrades to
//! the empty default (vocab_size 0 → L2 disabled), same effect as the old empty
//! `matrix.default.json` placeholder.
//!
//! Wire format (little-endian) — MUST stay byte-for-byte in lockstep with the
//! Python encoder `serialize_kv`. The cross-language fixture
//! (`tests::parse_fsm1_cross_lang_fixture` here ↔ `test_serialize_kv_format_and_compaction`
//! in `tests/scoring/test_scorer_and_matrix.py`) pins the exact bytes.
//!
//! ```text
//!   magic[4]="FSM1" | fmt_ver u8=1 | vocab_size u32 | n_routes u32 |
//!   ver_len u16 + version[ver_len] |
//!   str_off[n_routes+1] u32 (cumulative) | str_blob (routes sorted by bytes) |
//!   row_total[n_routes] uvarint u64 | row_off[n_routes+1] uvarint u32 |
//!   pairs[]: per row, ascending col_id uvarint + count uvarint u64
//! ```

use fastly::kv_store::{KVStore, KVStoreError};
use std::cmp::Ordering;
use std::sync::OnceLock;

/// KV Store resource-link name (linked to the scoring service at provision
/// time) and the key the matrix is stored under. MUST match
/// `MATRIX_RESOURCE_LINK_NAME` / `MATRIX_KEY_NAME` on the Python side.
const MATRIX_STORE: &str = "scoring_matrix";
const MATRIX_KEY: &str = "matrix";
const FSM1_MAGIC: &[u8; 4] = b"FSM1";
#[cfg(any(target_arch = "wasm32", test))]
const MATRIX_CACHE_PREFIX: &str = "fla:scorer:matrix:v1";
#[cfg(target_arch = "wasm32")]
const MATRIX_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(60);
const MAX_MATRIX_BYTES: usize = 25 * 1024 * 1024;

fn read_matrix_bounded(stream: impl std::io::Read) -> Option<Vec<u8>> {
    read_matrix_bounded_with_limit(stream, MAX_MATRIX_BYTES)
}

fn read_matrix_bounded_with_limit(mut stream: impl std::io::Read, limit: usize) -> Option<Vec<u8>> {
    let mut body = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let remaining = limit - body.len();
        let read_limit = buf.len().min(remaining + 1);
        let n = match stream.read(&mut buf[..read_limit]) {
            Ok(0) => return Some(body),
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        };
        if n > remaining {
            return None;
        }
        if body.capacity() - body.len() < n {
            let cap = body
                .capacity()
                .saturating_mul(2)
                .max(body.len() + n)
                .min(limit);
            body.try_reserve_exact(cap - body.len()).ok()?;
        }
        body.extend_from_slice(&buf[..n]);
    }
}

/// Zero-allocation transition matrix view backed directly by the fetched FSM1
/// byte buffer. A route's id is its index in the sorted string table (`route_id`
/// binary-searches `str_blob` in-place), while `row_total` and
/// `transition_count` stream-scan only the target route's uvarints.
#[derive(Default)]
pub struct TransitionMatrix {
    buf: Vec<u8>,
    vocab_size: u32,
    n_routes: usize,
    ver_start: usize,
    ver_end: usize,
    str_off_start: usize,
    str_blob_start: usize,
    row_total_start: usize,
    row_off_start: usize,
    pairs_start: usize,
    total_pairs: usize,
    #[cfg(test)]
    row_total_overrides: std::collections::BTreeMap<u32, u64>,
}

fn skip_uvarints(buf: &[u8], pos: &mut usize, count: usize) -> Option<()> {
    for _ in 0..count {
        let mut terminated = false;
        for _ in 0..10 {
            let b = *buf.get(*pos)?;
            *pos += 1;
            if b & 0x80 == 0 {
                terminated = true;
                break;
            }
        }
        if !terminated {
            return None;
        }
    }
    Some(())
}

impl TransitionMatrix {
    pub fn vocab_size(&self) -> u32 {
        self.vocab_size
    }

    pub fn version(&self) -> &str {
        self.buf
            .get(self.ver_start..self.ver_end)
            .and_then(|s| std::str::from_utf8(s).ok())
            .unwrap_or("")
    }

    fn num_routes(&self) -> usize {
        self.n_routes
    }

    /// True when the matrix has any transition rows (mirrors the old
    /// `!row_totals.is_empty()` gate that drives L2's fail-closed behaviour).
    pub fn has_rows(&self) -> bool {
        self.total_pairs > 0
    }

    fn str_off_at(&self, idx: usize) -> usize {
        // Safe: from_fsm1_bytes validates str_off bounds and monotonicity.
        let at = self.str_off_start + idx * 4;
        let b = &self.buf[at..at + 4];
        u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize
    }

    fn route_bytes(&self, id: usize) -> &[u8] {
        let a = self.str_blob_start + self.str_off_at(id);
        let b = self.str_blob_start + self.str_off_at(id + 1);
        &self.buf[a..b]
    }

    /// Resolve a route path to its id via binary search over the sorted string
    /// table. `None` when the route isn't in the matrix.
    pub fn route_id(&self, path: &str) -> Option<u32> {
        let target = path.as_bytes();
        let (mut lo, mut hi) = (0usize, self.num_routes());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.route_bytes(mid).cmp(target) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => return Some(mid as u32),
            }
        }
        None
    }

    pub fn row_total(&self, route_id: u32) -> u64 {
        #[cfg(test)]
        if let Some(&v) = self.row_total_overrides.get(&route_id) {
            return v;
        }
        let idx = route_id as usize;
        if idx >= self.n_routes {
            return 0;
        }
        let mut pos = self.row_total_start;
        if skip_uvarints(&self.buf, &mut pos, idx).is_none() {
            return 0;
        }
        Reader {
            buf: &self.buf,
            pos,
        }
        .uvarint()
        .unwrap_or(0)
    }

    /// Transition count for `prev_id → cur_id` (0 if the pair was never seen).
    pub fn transition_count(&self, prev_id: u32, cur_id: u32) -> u64 {
        let p = prev_id as usize;
        if p >= self.n_routes {
            return 0;
        }
        let mut off_pos = self.row_off_start;
        if skip_uvarints(&self.buf, &mut off_pos, p).is_none() {
            return 0;
        }
        let mut r = Reader {
            buf: &self.buf,
            pos: off_pos,
        };
        let (Some(start_u64), Some(end_u64)) = (r.uvarint(), r.uvarint()) else {
            return 0;
        };
        if end_u64 <= start_u64 {
            return 0;
        }
        let (Ok(start), Ok(end)) = (usize::try_from(start_u64), usize::try_from(end_u64)) else {
            return 0;
        };
        let Some(skip_count) = start.checked_mul(2) else {
            return 0;
        };
        let mut pair_pos = self.pairs_start;
        if skip_uvarints(&self.buf, &mut pair_pos, skip_count).is_none() {
            return 0;
        }
        let mut pr = Reader {
            buf: &self.buf,
            pos: pair_pos,
        };
        let target = u64::from(cur_id);
        for _ in start..end {
            let (Some(col), Some(cnt)) = (pr.uvarint(), pr.uvarint()) else {
                return 0;
            };
            match col.cmp(&target) {
                Ordering::Equal => return cnt,
                Ordering::Greater => return 0,
                Ordering::Less => {}
            }
        }
        0
    }
}

static MATRIX_CACHE: OnceLock<TransitionMatrix> = OnceLock::new();

/// LEB128 unsigned-varint reader over a byte cursor. All reads are
/// bounds-checked and return `None` on truncation/overflow so a malformed KV
/// value degrades to the empty default rather than panicking the hot path.
struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        let slice = self.buf.get(self.pos..end)?;
        self.pos = end;
        Some(slice)
    }
    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }
    fn u16(&mut self) -> Option<u16> {
        let b = self.take(2)?;
        Some(u16::from_le_bytes([b[0], b[1]]))
    }
    fn u32(&mut self) -> Option<u32> {
        let b = self.take(4)?;
        Some(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn uvarint(&mut self) -> Option<u64> {
        compute_common::varint::get(self.buf, &mut self.pos, false)
    }
}

/// Validate an FSM1 byte buffer and construct a zero-allocation view over it.
/// Returns `None` on any malformed input (bad magic, unknown version, truncation,
/// non-monotonic offsets) — the caller maps that to the empty default so the
/// request path never panics.
fn from_fsm1_bytes(buf: Vec<u8>) -> Option<TransitionMatrix> {
    let (
        vocab_size,
        n_routes,
        ver_start,
        ver_end,
        str_off_start,
        str_blob_start,
        row_total_start,
        row_off_start,
        pairs_start,
        total_pairs,
    ) = {
        let mut r = Reader { buf: &buf, pos: 0 };
        if r.take(4)? != FSM1_MAGIC {
            return None;
        }
        if r.u8()? != 1 {
            return None;
        }
        let vocab_size = r.u32()?;
        let n_routes = r.u32()? as usize;
        let ver_len = r.u16()? as usize;
        let ver_start = r.pos;
        std::str::from_utf8(r.take(ver_len)?).ok()?;
        let ver_end = r.pos;

        let off_count = n_routes.checked_add(1)?;
        if off_count.checked_mul(4)? > r.buf.len() - r.pos {
            return None;
        }
        let str_off_start = r.pos;
        let mut prev_str_off = 0u32;
        for i in 0..off_count {
            let off = r.u32()?;
            if i > 0 && prev_str_off > off {
                return None;
            }
            prev_str_off = off;
        }
        let blob_len = prev_str_off as usize;
        let str_blob_start = r.pos;
        r.take(blob_len)?;

        let row_total_start = r.pos;
        if n_routes > r.buf.len() - r.pos {
            return None;
        }
        skip_uvarints(r.buf, &mut r.pos, n_routes)?;

        let row_off_start = r.pos;
        if off_count > r.buf.len() - r.pos {
            return None;
        }
        let mut prev_row_off = 0u32;
        for i in 0..off_count {
            let off = u32::try_from(r.uvarint()?).ok()?;
            if i > 0 && prev_row_off > off {
                return None;
            }
            prev_row_off = off;
        }
        let total_pairs = prev_row_off as usize;

        let pairs_start = r.pos;
        if total_pairs.checked_mul(2)? > r.buf.len() - pairs_start {
            return None;
        }

        (
            vocab_size,
            n_routes,
            ver_start,
            ver_end,
            str_off_start,
            str_blob_start,
            row_total_start,
            row_off_start,
            pairs_start,
            total_pairs,
        )
    };

    Some(TransitionMatrix {
        buf,
        vocab_size,
        n_routes,
        ver_start,
        ver_end,
        str_off_start,
        str_blob_start,
        row_total_start,
        row_off_start,
        pairs_start,
        total_pairs,
        #[cfg(test)]
        row_total_overrides: std::collections::BTreeMap::new(),
    })
}

#[cfg(test)]
fn parse_fsm1(buf: &[u8]) -> Option<TransitionMatrix> {
    from_fsm1_bytes(buf.to_vec())
}

#[cfg(any(target_arch = "wasm32", test))]
fn format_matrix_cache_key(version: Option<&str>) -> String {
    match version.map(str::trim).filter(|v| !v.is_empty()) {
        Some(ver) => format!("{MATRIX_CACHE_PREFIX}:{ver}"),
        None => MATRIX_CACHE_PREFIX.to_owned(),
    }
}

#[cfg(target_arch = "wasm32")]
fn matrix_cache_key() -> String {
    let version = fastly::ConfigStore::try_open("scoring_config")
        .ok()
        .and_then(|store| store.try_get("matrix_version").ok().flatten());
    format_matrix_cache_key(version.as_deref())
}

/// Fetch the matrix bytes from the KV Store, returning `(bytes, cacheable)`.
/// `ItemNotFound` is cacheable as an empty sentinel so disabled L2 does not
/// hit KV on every request; transient open/lookup errors are not cached.
fn fetch_matrix_from_kv() -> (Vec<u8>, bool) {
    match KVStore::open(MATRIX_STORE) {
        Ok(Some(store)) => match store.lookup(MATRIX_KEY) {
            Ok(mut resp) => {
                return match read_matrix_bounded(resp.take_body()) {
                    Some(body) => (body, true),
                    None => {
                        eprintln!(
                            "[scoring/dbg] [ERROR] Matrix '{}' exceeded {} bytes or failed to read from KVStore",
                            MATRIX_KEY, MAX_MATRIX_BYTES
                        );
                        (Vec::new(), false)
                    }
                };
            }
            Err(KVStoreError::ItemNotFound) => {
                eprintln!(
                    "[scoring/dbg] [ERROR] Matrix item not found in KVStore under key '{}'",
                    MATRIX_KEY
                );
                return (Vec::new(), true);
            }
            Err(e) => {
                eprintln!(
                    "[scoring/dbg] [ERROR] KVStore lookup error for key '{}': {:?}",
                    MATRIX_KEY, e
                );
            }
        },
        Ok(None) => {
            eprintln!(
                "[scoring/dbg] [ERROR] KVStore matrix_store is None (unlinked or unavailable)"
            );
        }
        Err(e) => {
            eprintln!(
                "[scoring/dbg] [ERROR] Failed to open KVStore '{}': {:?}",
                MATRIX_STORE, e
            );
        }
    }
    (Vec::new(), false)
}

#[cfg(target_arch = "wasm32")]
fn fetch_matrix_bytes() -> Vec<u8> {
    use fastly::cache::core::{self, CacheKey, ReplaceStrategy};
    use std::io::Write;

    let cache_key = matrix_cache_key();
    let key = CacheKey::copy_from_slice(cache_key.as_bytes());
    if let Ok(Some(found)) = core::lookup(key.clone()).execute() {
        if let Ok(stream) = found.to_stream() {
            if let Some(body) = read_matrix_bounded(stream) {
                return body;
            }
        }
    }
    let (bytes, cacheable) = fetch_matrix_from_kv();
    if cacheable {
        if let Ok(replace) = core::replace(key)
            .replace_strategy(ReplaceStrategy::Wait)
            .begin()
        {
            if let Ok(mut stream) = replace
                .known_length(bytes.len() as u64)
                .surrogate_keys(["fla-scorer-matrix"])
                .execute(MATRIX_CACHE_TTL)
            {
                if stream.write_all(&bytes).is_ok() {
                    let _ = stream.finish();
                }
            }
        }
    }
    bytes
}

#[cfg(not(target_arch = "wasm32"))]
fn fetch_matrix_bytes() -> Vec<u8> {
    fetch_matrix_from_kv().0
}

/// Lazily fetch + decode the matrix, caching it for the Wasm instance lifetime.
/// Returns `None` when the result is empty (vocab_size 0) — the request handler
/// treats that as "L2 disabled, fall back to L1 only". A parse failure also maps
/// to the empty default (never a panic) so a malformed KV value can't take down
/// scoring for live traffic.
pub fn load_matrix() -> Option<&'static TransitionMatrix> {
    let m = MATRIX_CACHE.get_or_init(|| {
        let bytes = fetch_matrix_bytes();
        let has_bytes = !bytes.is_empty();
        match from_fsm1_bytes(bytes) {
            Some(parsed) => parsed,
            None => {
                if has_bytes {
                    eprintln!("[scoring/dbg] [ERROR] Failed to parse FSM1 matrix bytes");
                }
                TransitionMatrix::default()
            }
        }
    });
    if m.vocab_size == 0 {
        None
    } else {
        Some(m)
    }
}

#[cfg(test)]
mod test_support {
    //! FSM1 encoder used only by tests — mirrors `serialize_kv` in
    //! `backend/scoring/__init__.py` so test matrices round-trip through the real
    //! parser.
    use super::*;
    use std::collections::BTreeMap;

    fn write_uvarint(out: &mut Vec<u8>, mut v: u64) {
        loop {
            let byte = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                out.push(byte | 0x80);
            } else {
                out.push(byte);
                break;
            }
        }
    }

    /// Encode `(prev, &[(curr, count)])` rows into FSM1. `row_total` is the row's
    /// count-sum (override after decode with `set_row_total`).
    pub fn encode(version: &str, vocab_size: u32, rows: &[(&str, &[(&str, u64)])]) -> Vec<u8> {
        let mut routes: BTreeMap<Vec<u8>, ()> = BTreeMap::new();
        for (prev, dests) in rows {
            routes.insert(prev.as_bytes().to_vec(), ());
            for (c, _) in *dests {
                routes.insert(c.as_bytes().to_vec(), ());
            }
        }
        let sorted: Vec<Vec<u8>> = routes.into_keys().collect();
        let rid = |s: &str| {
            sorted
                .iter()
                .position(|r| r.as_slice() == s.as_bytes())
                .unwrap() as u32
        };
        let n = sorted.len();

        let mut out = Vec::new();
        out.extend_from_slice(FSM1_MAGIC);
        out.push(1);
        out.extend_from_slice(&vocab_size.to_le_bytes());
        out.extend_from_slice(&(n as u32).to_le_bytes());
        out.extend_from_slice(&(version.len() as u16).to_le_bytes());
        out.extend_from_slice(version.as_bytes());

        let mut blob = Vec::new();
        let mut offs = vec![0u32];
        for r in &sorted {
            blob.extend_from_slice(r);
            offs.push(blob.len() as u32);
        }
        for o in &offs {
            out.extend_from_slice(&o.to_le_bytes());
        }
        out.extend_from_slice(&blob);

        let mut totals = vec![0u64; n];
        let mut row_pairs: Vec<Vec<(u32, u64)>> = vec![Vec::new(); n];
        for (prev, dests) in rows {
            let pid = rid(prev) as usize;
            let mut sum = 0u64;
            let mut v: Vec<(u32, u64)> = dests.iter().map(|(c, cnt)| (rid(c), *cnt)).collect();
            for (_, cnt) in &v {
                sum += *cnt;
            }
            v.sort();
            totals[pid] = sum;
            row_pairs[pid] = v;
        }
        for t in &totals {
            write_uvarint(&mut out, *t);
        }
        let mut row_off = vec![0u32];
        let mut pairs = Vec::new();
        for v in &row_pairs {
            for (cid, cnt) in v {
                write_uvarint(&mut pairs, u64::from(*cid));
                write_uvarint(&mut pairs, *cnt);
            }
            row_off.push(row_off.last().unwrap() + v.len() as u32);
        }
        for o in &row_off {
            write_uvarint(&mut out, u64::from(*o));
        }
        out.extend_from_slice(&pairs);
        out
    }
}

#[cfg(test)]
impl TransitionMatrix {
    /// Build a matrix from `(prev, &[(curr, count)])` rows by encoding to FSM1
    /// then decoding — exercises the real parser. Used by `scorer.rs` tests.
    pub fn from_counts(version: &str, vocab_size: u32, rows: &[(&str, &[(&str, u64)])]) -> Self {
        let bytes = test_support::encode(version, vocab_size, rows);
        parse_fsm1(&bytes).expect("test fixture must encode+parse")
    }

    /// Override a route's row_total (tests simulate specific probabilities where
    /// row_total ≠ the count-sum, mirroring the old `row_totals.insert`).
    pub fn set_row_total(&mut self, path: &str, val: u64) {
        if let Some(id) = self.route_id(path) {
            self.row_total_overrides.insert(id, val);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VARINT_TABLE: [(u64, &[u8]); 5] = [
        (0, &[0x00]),
        (127, &[0x7f]),
        (128, &[0x80, 0x01]),
        (
            1 << 63,
            &[0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01],
        ),
        (
            u64::MAX,
            &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01],
        ),
    ];

    /// `(bytes, lenient value, canonical value, bytes consumed)`.
    type Malformed = (Vec<u8>, Option<u64>, Option<u64>, usize);

    fn varint_malformed() -> Vec<Malformed> {
        let mut eleven = vec![0x80; 10];
        eleven.push(0x00);
        let mut top = vec![0xff; 9];
        top.push(0x7f);
        vec![
            (vec![], None, None, 0),
            (vec![0x80], None, None, 1),
            (vec![0xff, 0xff], None, None, 2),
            (eleven, None, None, 10),
            (vec![0x80, 0x00], Some(0), None, 2),
            (vec![0xff, 0x00], Some(127), None, 2),
            (top, Some(u64::MAX), None, 10),
        ]
    }

    #[test]
    fn varint_decodes_the_wire_table() {
        for (value, bytes) in VARINT_TABLE {
            let at;
            assert_eq!(
                {
                    let mut r = Reader { buf: bytes, pos: 0 };
                    let v = r.uvarint();
                    at = r.pos;
                    v
                },
                Some(value)
            );
            assert_eq!(at, bytes.len());
        }
        for (bytes, lenient, canonical, consumed) in varint_malformed() {
            let at;
            assert_eq!(
                {
                    let mut r = Reader {
                        buf: &bytes,
                        pos: 0,
                    };
                    let v = r.uvarint();
                    at = r.pos;
                    v
                },
                lenient,
                "{bytes:?}"
            );
            assert_eq!(at, consumed, "{bytes:?}");
            let _ = canonical;
        }
    }

    /// CROSS-LANGUAGE CONTRACT: byte-identical to `SMALL_MATRIX_FSM1_HEX` in
    /// `tests/scoring/test_scorer_and_matrix.py::test_serialize_kv_format_and_compaction`.
    /// If the FSM1 wire format changes, both fixtures must update together.
    const CROSS_LANG_FIXTURE_HEX: &str = "46534d310103000000030000000b00746573742d66736d312d6100000000050000000a000000130000002f636172742f686f6d652f70726f6475637473001402000002030005020f0002";

    #[test]
    fn parse_fsm1_cross_lang_fixture() {
        let bytes = hex::decode(CROSS_LANG_FIXTURE_HEX).unwrap();
        let m = parse_fsm1(&bytes).expect("fixture must parse");
        assert_eq!(m.vocab_size(), 3);
        assert_eq!(m.version(), "test-fsm1-a");

        let cart = m.route_id("/cart").unwrap();
        let home = m.route_id("/home").unwrap();
        let products = m.route_id("/products").unwrap();
        // Routes sort by bytes: /cart=0, /home=1, /products=2.
        assert_eq!((cart, home, products), (0, 1, 2));

        assert_eq!(m.row_total(home), 20);
        assert_eq!(m.row_total(products), 2);
        assert_eq!(m.row_total(cart), 0);

        assert_eq!(m.transition_count(home, products), 15);
        assert_eq!(m.transition_count(home, cart), 5);
        assert_eq!(m.transition_count(products, cart), 2);
        assert_eq!(m.transition_count(home, home), 0);
        assert_eq!(m.route_id("/nope"), None);
        assert!(m.has_rows());
    }

    #[test]
    fn from_counts_round_trips() {
        let mut m = TransitionMatrix::from_counts(
            "test-v1",
            10,
            &[("/home", &[("/products", 15), ("/cart", 5)])],
        );
        let home = m.route_id("/home").unwrap();
        let products = m.route_id("/products").unwrap();
        assert_eq!(m.vocab_size(), 10);
        assert_eq!(m.row_total(home), 20);
        assert_eq!(m.transition_count(home, products), 15);

        m.set_row_total("/home", 9999);
        assert_eq!(m.row_total(home), 9999);
    }

    #[test]
    fn empty_buffer_parses_to_none() {
        // KV miss → empty bytes → parse fails → default (vocab 0) → load None.
        assert!(parse_fsm1(&[]).is_none());
        let def = TransitionMatrix::default();
        assert_eq!(def.vocab_size(), 0);
        assert!(!def.has_rows());
        assert_eq!(def.route_id("/x"), None);
    }

    #[test]
    fn malformed_bytes_never_panic() {
        // Truncated / garbage inputs must return None, not panic.
        assert!(parse_fsm1(b"FSM1").is_none());
        assert!(parse_fsm1(b"FSM1\x01\x00").is_none());
        assert!(parse_fsm1(b"XXXX\x01").is_none());
        let bytes = hex::decode(CROSS_LANG_FIXTURE_HEX).unwrap();
        for cut in 0..bytes.len() {
            // Any prefix-truncation parses to None or a value, never panics.
            let _ = parse_fsm1(&bytes[..cut]);
        }
    }

    #[test]
    fn adversarial_header_counts_return_none_without_oom() {
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::cell::Cell;

        thread_local! {
            static ALLOC_CAP: Cell<usize> = const { Cell::new(usize::MAX) };
        }

        struct CappedAlloc;

        // SAFETY: Delegates directly to `std::alloc::System` with unmodified `layout`/`ptr`
        // arguments when within the thread-local test cap, or returns `null_mut()` per the
        // `GlobalAlloc` contract when a single allocation exceeds the Wasm memory ceiling.
        unsafe impl GlobalAlloc for CappedAlloc {
            unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
                if ALLOC_CAP.with(|cap| layout.size() > cap.get()) {
                    return std::ptr::null_mut();
                }
                // SAFETY: Caller upholds `GlobalAlloc::alloc` preconditions (`layout.size() > 0`).
                unsafe { System.alloc(layout) }
            }
            unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
                if ALLOC_CAP.with(|cap| layout.size() > cap.get()) {
                    return std::ptr::null_mut();
                }
                // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` preconditions.
                unsafe { System.alloc_zeroed(layout) }
            }
            unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
                if ALLOC_CAP.with(|cap| new_size > cap.get()) {
                    return std::ptr::null_mut();
                }
                // SAFETY: Caller upholds `GlobalAlloc::realloc` preconditions.
                unsafe { System.realloc(ptr, layout, new_size) }
            }
            unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
                // SAFETY: Caller upholds `GlobalAlloc::dealloc` preconditions.
                unsafe { System.dealloc(ptr, layout) }
            }
        }

        #[global_allocator]
        static TEST_ALLOC: CappedAlloc = CappedAlloc;

        struct CapGuard;
        impl Drop for CapGuard {
            fn drop(&mut self) {
                ALLOC_CAP.with(|cap| cap.set(usize::MAX));
            }
        }
        ALLOC_CAP.with(|cap| cap.set(64 * 1024 * 1024));
        let _guard = CapGuard;

        // n_routes = u32::MAX (overflows n_routes + 1 on 32-bit wasm32, 16 GiB alloc on 64-bit)
        let n_routes_u32_max = b"FSM1\x01\x01\x00\x00\x00\xff\xff\xff\xff\x00\x00";
        assert!(parse_fsm1(n_routes_u32_max).is_none());

        // n_routes = 0x2000_0000 (> isize::MAX bytes on 32-bit wasm32, 2 GiB alloc on 64-bit)
        let n_routes_half_gib = b"FSM1\x01\x01\x00\x00\x00\x00\x00\x00\x20\x00\x00";
        assert!(parse_fsm1(n_routes_half_gib).is_none());

        // n_routes = 1, str_off = [0, 0], row_total = [1], row_off = [0, u32::MAX]
        // (total_pairs = u32::MAX -> 48 GiB col_ids + counts preallocation without bounds check)
        let mut total_pairs_u32_max = Vec::new();
        total_pairs_u32_max.extend_from_slice(b"FSM1\x01");
        total_pairs_u32_max.extend_from_slice(&1u32.to_le_bytes()); // vocab_size = 1
        total_pairs_u32_max.extend_from_slice(&1u32.to_le_bytes()); // n_routes = 1
        total_pairs_u32_max.extend_from_slice(&0u16.to_le_bytes()); // ver_len = 0
        total_pairs_u32_max.extend_from_slice(&0u32.to_le_bytes()); // str_off[0] = 0
        total_pairs_u32_max.extend_from_slice(&0u32.to_le_bytes()); // str_off[1] = 0
        total_pairs_u32_max.push(1);
        total_pairs_u32_max.push(0); // row_off[0] = 0
        total_pairs_u32_max.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 0x0f]); // row_off[1] = u32::MAX
        assert!(parse_fsm1(&total_pairs_u32_max).is_none());
    }

    #[test]
    fn format_matrix_cache_key_handles_present_empty_and_missing_versions() {
        assert_eq!(format_matrix_cache_key(None), "fla:scorer:matrix:v1");
        assert_eq!(format_matrix_cache_key(Some("")), "fla:scorer:matrix:v1");
        assert_eq!(format_matrix_cache_key(Some("  ")), "fla:scorer:matrix:v1");
        assert_eq!(
            format_matrix_cache_key(Some(" 2026-12-17 ")),
            "fla:scorer:matrix:v1:2026-12-17"
        );
    }

    #[test]
    fn streaming_lookup_handles_multi_row_early_exit_bounds_and_truncation() {
        // Routes sorted: /alpha=0, /beta=1, /dest=2, /omega=3, /zeta=4
        let m = TransitionMatrix::from_counts(
            "stream-v1",
            12,
            &[
                ("/alpha", &[("/beta", 11), ("/zeta", 3)]),
                ("/beta", &[]),
                ("/omega", &[("/alpha", 2), ("/dest", 9), ("/zeta", 4)]),
            ],
        );
        let alpha = m.route_id("/alpha").unwrap();
        let beta = m.route_id("/beta").unwrap();
        let dest = m.route_id("/dest").unwrap();
        let omega = m.route_id("/omega").unwrap();
        let zeta = m.route_id("/zeta").unwrap();
        assert_eq!((alpha, beta, dest, omega, zeta), (0, 1, 2, 3, 4));

        assert_eq!(m.row_total(alpha), 14);
        assert_eq!(m.row_total(beta), 0);
        assert_eq!(m.row_total(dest), 0);
        assert_eq!(m.row_total(omega), 15);
        assert_eq!(m.row_total(zeta), 0);
        assert_eq!(m.row_total(999), 0);

        // First, middle, last rows, missing intermediate targets (early break when col > cur_id).
        assert_eq!(m.transition_count(alpha, beta), 11);
        assert_eq!(m.transition_count(alpha, dest), 0); // breaks at zeta > dest
        assert_eq!(m.transition_count(alpha, zeta), 3);
        assert_eq!(m.transition_count(beta, alpha), 0);
        assert_eq!(m.transition_count(dest, alpha), 0);
        assert_eq!(m.transition_count(omega, alpha), 2);
        assert_eq!(m.transition_count(omega, dest), 9);
        assert_eq!(m.transition_count(omega, zeta), 4);
        assert_eq!(m.transition_count(999, alpha), 0);

        // Truncated pair value in pairs[] degrades gracefully to 0 without panicking.
        let mut raw = test_support::encode(
            "stream-trunc",
            5,
            &[("/a", &[("/b", 128)])], // multi-byte count varint at tail
        );
        raw.pop();
        if let Some(trunc) = from_fsm1_bytes(raw) {
            let a = trunc.route_id("/a").unwrap();
            let b = trunc.route_id("/b").unwrap();
            assert_eq!(trunc.transition_count(a, b), 0);
        }
    }

    #[test]
    fn read_matrix_bounded_rejects_oversized_body_and_caps_capacity() {
        assert_eq!(MAX_MATRIX_BYTES, 25 * 1024 * 1024);
        let limit = 20_000;
        let exact = vec![b'x'; limit];
        let out = read_matrix_bounded_with_limit(&exact[..], limit).unwrap();
        assert_eq!(out.len(), limit);
        assert!(out.capacity() <= limit);

        let over = vec![b'x'; limit + 1];
        assert!(read_matrix_bounded_with_limit(&over[..], limit).is_none());
    }
}
