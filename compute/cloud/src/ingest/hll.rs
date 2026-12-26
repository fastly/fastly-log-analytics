//! Distinct-count sketches for summaries: HyperLogLog++ (`VERSION = 2`) and UltraLogLog
//! (`VERSION_ULL = 3`) at precision 12, sparse below [`SPARSE_MAX`] entries (precision 25,
//! near-exact) and dense above, md5 hash as in fla `backend/utils/hll.py`.
//!
//! A sparse entry is `idx25 << 6 | r`, where `idx25` is the hash's top 25 bits and `r` the rank
//! of its low 39 bits (1..=39). It converts to the exact dense register a direct insert would
//! set, so merging within a version is order-independent.
//!
//! Blob: `[ver, 12, 0, varint n, varint entry deltas...]` (sparse) or `[ver, 12, 1, 4096 registers]`
//! (dense) for `ver` in `{2, 3}`. `frontend/lib/cloud-engine/dashboard/hll.ts` reads and writes the same bytes.

use compute_common::varint;
use md5::{Digest, Md5};

pub const VERSION: u8 = 2;
pub const VERSION_ULL: u8 = 3;
pub const P: u8 = 12;
pub const M: usize = 1 << P;
/// Sparse precision.
pub const SP: u32 = 25;
/// Sparse entries above this convert to dense (4 KiB either way in memory).
pub const SPARSE_MAX: usize = 1024;
const LOW: u32 = 64 - SP;
const KIND_SPARSE: u8 = 0;
const KIND_DENSE: u8 = 1;

pub fn hash(item: &str) -> u64 {
    let digest = Md5::digest(item.as_bytes());
    u64::from_le_bytes(digest[..8].try_into().expect("md5 is 16 bytes"))
}

/// The sparse entry of a hash.
#[inline]
pub fn entry(h: u64) -> u32 {
    let idx = (h >> LOW) as u32;
    let bits = 64 - (h & ((1u64 << LOW) - 1)).leading_zeros();
    let r = if bits <= 1 { LOW } else { LOW + 1 - bits };
    (idx << 6) | r
}

#[inline]
fn idx25(e: u32) -> u32 {
    e >> 6
}

/// Dense `(register, rank)` of a sparse entry, as fla's rank `min(lz + 1, 64 - p)` would give.
#[inline]
fn dense(e: u32) -> (usize, u8) {
    let register = (e >> (6 + SP - u32::from(P))) as usize;
    let w = idx25(e) & ((1 << (SP - u32::from(P))) - 1);
    let rank = if w != 0 {
        (SP - u32::from(P) + 1) - (32 - w.leading_zeros())
    } else {
        (SP - u32::from(P)) + (e & 63)
    };
    (register, rank as u8)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Hll {
    /// Sorted entries, one per `idx25`, keeping its highest rank.
    Sparse(u8, Vec<u32>),
    Dense(u8, Box<[u8; M]>),
}

impl Default for Hll {
    fn default() -> Self {
        Self::Sparse(VERSION, Vec::new())
    }
}

/// Sorts and keeps one entry per `idx25`, the highest.
fn canonical(entries: &mut Vec<u32>) {
    entries.sort_unstable();
    entries.dedup_by(|later, kept| {
        if idx25(*later) == idx25(*kept) {
            *kept = *later;
            true
        } else {
            false
        }
    });
}

fn parse_sparse_into(blob: &[u8], entries: &mut Vec<u32>) -> Option<()> {
    let mut at = 3;
    let n = usize::try_from(varint::get(blob, &mut at, false)?).ok()?;
    if n > SPARSE_MAX {
        return None;
    }
    entries.clear();
    entries.reserve(n);
    let mut prev = 0u64;
    for j in 0..n {
        let delta = varint::get(blob, &mut at, false)?;
        if j > 0 && delta == 0 {
            return None;
        }
        prev = prev.checked_add(delta)?;
        let e = u32::try_from(prev).ok().filter(|&e| idx25(e) < 1 << SP)?;
        if e & 63 == 0 || e & 63 > LOW || entries.last().is_some_and(|&l| idx25(l) == idx25(e)) {
            return None;
        }
        entries.push(e);
    }
    (at == blob.len()).then_some(())
}

impl Hll {
    /// A sketch of `entries` (any order, duplicates allowed).
    pub fn from_entries(mut entries: Vec<u32>) -> Self {
        canonical(&mut entries);
        let mut hll = Self::Sparse(VERSION, entries);
        hll.densify_if_full();
        hll
    }

    pub fn add_hash(&mut self, h: u64) {
        self.add_entry(entry(h));
    }

    pub fn add_entry(&mut self, e: u32) {
        match self {
            Self::Dense(_, regs) => {
                let (r, rank) = dense(e);
                regs[r] = regs[r].max(rank);
            }
            Self::Sparse(_, entries) => {
                match entries.binary_search_by_key(&idx25(e), |x| idx25(*x)) {
                    Ok(at) => entries[at] = entries[at].max(e),
                    Err(at) => entries.insert(at, e),
                }
                self.densify_if_full();
            }
        }
    }

    fn densify_if_full(&mut self) {
        if let Self::Sparse(ver, entries) = self {
            if entries.len() > SPARSE_MAX {
                let mut regs = Box::new([0u8; M]);
                for &e in entries.iter() {
                    let (r, rank) = dense(e);
                    regs[r] = regs[r].max(rank);
                }
                *self = Self::Dense(*ver, regs);
            }
        }
    }

    pub fn is_dense(&self) -> bool {
        matches!(self, Self::Dense(_, _))
    }

    pub fn version(&self) -> u8 {
        match self {
            Self::Sparse(v, _) => *v,
            Self::Dense(v, _) => *v,
        }
    }

    pub fn merge(&mut self, other: &Hll) {
        let otherver = other.version();
        match other {
            Self::Sparse(_, theirs) => self.merge_entries(otherver, theirs),
            Self::Dense(_, theirs) => self.merge_registers(otherver, theirs),
        }
    }

    fn merge_registers(&mut self, otherver: u8, theirs: &[u8; M]) {
        if let Self::Sparse(ver, entries) = self {
            let mut regs = Box::new(*theirs);
            for &e in entries.iter() {
                let (r, rank) = dense(e);
                regs[r] = regs[r].max(rank);
            }
            *self = Self::Dense((*ver).max(otherver), regs);
            return;
        }
        if let Self::Dense(ver, ours) = self {
            for j in 0..M {
                ours[j] = ours[j].max(theirs[j]);
            }
            *ver = (*ver).max(otherver);
        }
    }

    fn merge_entries(&mut self, otherver: u8, theirs: &[u32]) {
        let mut do_densify = false;
        match self {
            Self::Dense(ver, ours) => {
                for &e in theirs {
                    let (r, rank) = dense(e);
                    ours[r] = ours[r].max(rank);
                }
                *ver = (*ver).max(otherver);
            }
            Self::Sparse(ver, mine) => {
                let mut fresh = 0;
                let mut a = 0;
                for &y in theirs {
                    while a < mine.len() && idx25(mine[a]) < idx25(y) {
                        a += 1;
                    }
                    if a == mine.len() || idx25(mine[a]) != idx25(y) {
                        fresh += 1;
                    }
                }
                let b_len = theirs.len();
                mine.resize(mine.len() + fresh, 0);
                let mut a = mine.len() - fresh;
                let mut b = b_len;
                let mut at = mine.len();
                while b > 0 {
                    at -= 1;
                    let y = theirs[b - 1];
                    match a.checked_sub(1).map(|idx| mine[idx]) {
                        Some(x) if idx25(x) > idx25(y) => {
                            mine[at] = x;
                            a -= 1;
                        }
                        Some(x) if idx25(x) == idx25(y) => {
                            mine[at] = x.max(y);
                            a -= 1;
                            b -= 1;
                        }
                        _ => {
                            mine[at] = y;
                            b -= 1;
                        }
                    }
                }
                *ver = (*ver).max(otherver);
                do_densify = true;
            }
        }
        if do_densify {
            self.densify_if_full();
        }
    }

    pub fn merge_bytes(&mut self, blob: &[u8]) -> bool {
        let mut scratch = Vec::new();
        self.merge_bytes_with(blob, &mut scratch)
    }

    /// Like [`Hll::merge_bytes`], reusing `scratch` to avoid allocating per sparse merge.
    pub fn merge_bytes_with(&mut self, blob: &[u8], scratch: &mut Vec<u32>) -> bool {
        let Some(&ver) = blob.first() else {
            return false;
        };
        if ver != VERSION && ver != VERSION_ULL {
            return false;
        }
        if blob.len() < 3 || blob[1] != P {
            return false;
        }
        match blob[2] {
            KIND_DENSE => {
                let Ok(regs) = <&[u8; M]>::try_from(&blob[3..]) else {
                    return false;
                };
                self.merge_registers(ver, regs);
                true
            }
            KIND_SPARSE => {
                if parse_sparse_into(blob, scratch).is_none() {
                    return false;
                }
                self.merge_entries(ver, scratch);
                true
            }
            _ => false,
        }
    }

    /// Appends the wire encoding of this HLL sketch into `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        match self {
            Self::Sparse(ver, entries) => {
                out.reserve(4 + entries.len() * 3);
                out.extend([*ver, P, KIND_SPARSE]);
                varint::put(out, entries.len() as u64);
                let mut prev = 0;
                for &e in entries {
                    varint::put(out, u64::from(e - prev));
                    prev = e;
                }
            }
            Self::Dense(ver, regs) => {
                out.reserve(3 + M);
                out.extend([*ver, P, KIND_DENSE]);
                out.extend_from_slice(&regs[..]);
            }
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = match self {
            Self::Sparse(_, entries) => Vec::with_capacity(4 + entries.len() * 3),
            Self::Dense(_, _) => Vec::with_capacity(3 + M),
        };
        self.encode_into(&mut out);
        out
    }

    pub fn from_bytes(blob: &[u8]) -> Option<Self> {
        let ver = *blob.first()?;
        if ver != VERSION && ver != VERSION_ULL {
            return None;
        }
        let p = *blob.get(1)?;
        if p != P {
            return None;
        }
        let kind = *blob.get(2)?;
        match kind {
            KIND_DENSE if blob.len() == 3 + M => {
                let mut regs = Box::new([0u8; M]);
                regs.copy_from_slice(&blob[3..]);
                Some(Self::Dense(ver, regs))
            }
            KIND_SPARSE => {
                let mut entries = Vec::new();
                parse_sparse_into(blob, &mut entries)?;
                Some(Self::Sparse(ver, entries))
            }
            _ => None,
        }
    }
    pub fn count(&self) -> u64 {
        let estimate = match self {
            Self::Sparse(_, entries) => {
                let m = f64::from(1u32 << SP);
                m * (m / (m - entries.len() as f64)).ln()
            }
            Self::Dense(_, regs) => {
                let m = M as f64;
                let sum: f64 = regs.iter().map(|&r| 2f64.powi(-i32::from(r))).sum();
                let mut estimate = 0.7213 / (1.0 + 1.079 / m) * m * m / sum;
                if estimate <= 2.5 * m {
                    let zeros = regs.iter().filter(|&&r| r == 0).count();
                    if zeros > 0 {
                        estimate = m * (m / zeros as f64).ln();
                    }
                }
                estimate
            }
        };
        compute_common::num::round_ties_even(estimate) as u64
    }
}

/// Collects sparse HLL entries with O(1) pushes and folds them into an [`Hll`] in a single
/// sort/dedup pass, compacting past `2 * SPARSE_MAX` so memory stays bounded while producing
/// bit-identical bytes to [`Hll::add_entry`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HllBuilder {
    Sparse(Vec<u32>),
    Dense(Box<[u8; M]>),
}

impl Default for HllBuilder {
    fn default() -> Self {
        Self::Sparse(Vec::new())
    }
}

impl HllBuilder {
    #[inline]
    pub fn push_entry(&mut self, e: u32) {
        match self {
            Self::Dense(regs) => {
                let (r, rank) = dense(e);
                regs[r] = regs[r].max(rank);
            }
            Self::Sparse(entries) => {
                if entries.last() == Some(&e) {
                    return;
                }
                entries.push(e);
                if entries.len() > SPARSE_MAX * 2 {
                    self.compact();
                }
            }
        }
    }

    #[inline]
    pub fn push_hash(&mut self, h: u64) {
        self.push_entry(entry(h));
    }

    fn compact(&mut self) {
        if let Self::Sparse(entries) = self {
            canonical(entries);
            if entries.len() > SPARSE_MAX {
                let mut regs = Box::new([0u8; M]);
                for &e in entries.iter() {
                    let (r, rank) = dense(e);
                    regs[r] = regs[r].max(rank);
                }
                *self = Self::Dense(regs);
            }
        }
    }

    pub fn into_hll(self) -> Hll {
        match self {
            Self::Sparse(entries) => Hll::from_entries(entries),
            Self::Dense(regs) => Hll::Dense(VERSION, regs),
        }
    }

    pub fn to_bytes(self) -> Vec<u8> {
        self.into_hll().to_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn direct(hashes: &[u64]) -> [u8; M] {
        let mut regs = [0u8; M];
        for &h in hashes {
            let width = 64 - u32::from(P);
            let r = (h >> width) as usize;
            let bits = 64 - (h & ((1u64 << width) - 1)).leading_zeros();
            let rank = if bits <= 1 { width } else { width + 1 - bits } as u8;
            regs[r] = regs[r].max(rank);
        }
        regs
    }

    fn hashes(n: usize, seed: u64) -> Vec<u64> {
        (0..n).map(|i| hash(&format!("{seed}-{i}"))).collect()
    }

    #[test]
    fn sparse_converts_to_the_registers_a_direct_insert_sets() {
        let mut edge = vec![
            0,
            1,
            u64::MAX,
            1u64 << 39,
            (1u64 << 39) - 1,
            0xfff0_0000_0000_0001,
            0x0008_0000_0000_0000,
        ];
        edge.extend(hashes(3000, 1));
        let mut hll = Hll::default();
        for &h in &edge {
            hll.add_hash(h);
        }
        assert_eq!(hll, Hll::Dense(VERSION, Box::new(direct(&edge))));
    }

    #[test]
    fn merge_is_order_independent_across_sparse_and_dense() {
        let parts: Vec<Vec<u64>> = [10, 900, 300, 2000, 1]
            .iter()
            .enumerate()
            .map(|(i, &n)| hashes(n, i as u64))
            .collect();
        let sketch = |hs: &[u64]| {
            let mut h = Hll::default();
            hs.iter().for_each(|&x| h.add_hash(x));
            h
        };
        let all: Vec<u64> = parts.concat();
        let mut want = Hll::default();
        all.iter().for_each(|&x| want.add_hash(x));
        for order in [
            [0, 1, 2, 3, 4],
            [4, 3, 2, 1, 0],
            [3, 0, 4, 2, 1],
            [2, 1, 0, 4, 3],
        ] {
            let mut got = Hll::default();
            for i in order {
                assert!(got.merge_bytes(&sketch(&parts[i]).to_bytes()));
            }
            assert_eq!(got.to_bytes(), want.to_bytes(), "{order:?}");
        }
        // Two sparse halves whose union passes the threshold become dense.
        let mut a = sketch(&parts[1]);
        a.merge(&sketch(&parts[2]));
        assert!(a.is_dense());
        assert_eq!(a, sketch(&[parts[1].clone(), parts[2].clone()].concat()));
    }

    #[test]
    fn small_sets_count_exactly_and_large_ones_within_error() {
        for n in [0, 1, 2, 14, 177, 1000] {
            let mut h = Hll::default();
            hashes(n, 7).into_iter().for_each(|x| h.add_hash(x));
            assert!(!h.is_dense());
            assert_eq!(h.count(), n as u64);
        }
        for n in [2_000, 20_000, 200_000] {
            let mut h = Hll::default();
            hashes(n, 9).into_iter().for_each(|x| h.add_hash(x));
            let err = (h.count() as f64 - n as f64).abs() / n as f64;
            assert!(err < 0.05, "{n}: {}", h.count());
        }
    }

    #[test]
    fn bytes_round_trip_and_reject_foreign_blobs() {
        for n in [0, 5, 1500] {
            let mut h = Hll::default();
            hashes(n, 3).into_iter().for_each(|x| h.add_hash(x));
            let bytes = h.to_bytes();
            assert_eq!(Hll::from_bytes(&bytes), Some(h.clone()));
        }
        let mut h = Hll::default();
        h.add_hash(hash("192.0.2.1"));
        let bytes = h.to_bytes();
        assert!(bytes.len() <= 3 + 1 + 5);
        let mut v1 = vec![1, 8];
        v1.extend([0u8; 256]);
        assert!(Hll::from_bytes(&v1).is_none());
        let mut target = h.clone();
        assert!(!target.merge_bytes(&v1));
        assert_eq!(target, h);
        assert!(Hll::from_bytes(&bytes[..bytes.len() - 1]).is_none());
        assert!(Hll::from_bytes(&[VERSION, P, KIND_DENSE, 0]).is_none());
        let mut wide = vec![VERSION, P, KIND_SPARSE, 1];
        varint::put(&mut wide, u64::from(u32::MAX - 62));
        assert!(Hll::from_bytes(&wide).is_none(), "idx25 past 25 bits");
        assert!(!target.merge_bytes(&wide));
    }

    #[test]
    fn encode_into_matches_to_bytes_for_sparse_and_dense() {
        for n in [0, 7, 1500] {
            let mut h = Hll::default();
            hashes(n, 11).into_iter().for_each(|x| h.add_hash(x));
            let mut scratch = Vec::with_capacity(3 + M);
            scratch.extend_from_slice(b"stale");
            scratch.clear();
            h.encode_into(&mut scratch);
            assert_eq!(scratch, h.to_bytes());
        }
    }

    #[test]
    fn builder_matches_incremental_add_entry_across_sparse_and_dense() {
        for n in [0, 1, 7, SPARSE_MAX, SPARSE_MAX + 1, 3000] {
            let hs = hashes(n, 17);
            let mut want = Hll::default();
            let mut builder = HllBuilder::default();
            for &h in &hs {
                want.add_hash(h);
                builder.push_hash(h);
            }
            let got = builder.into_hll();
            assert_eq!(got.is_dense(), n > SPARSE_MAX, "n={n}");
            assert_eq!(got, want, "n={n}");
            assert_eq!(got.to_bytes(), want.to_bytes(), "n={n}");
        }

        // More than 2 * SPARSE_MAX pushes collapsing to <= SPARSE_MAX distinct entries stays sparse.
        let distinct = hashes(SPARSE_MAX, 19);
        let mut want = Hll::default();
        let mut builder = HllBuilder::default();
        for round in 0..4 {
            for i in 0..distinct.len() {
                let h = distinct[(i * 37 + round * 13) % distinct.len()];
                want.add_hash(h);
                builder.push_hash(h);
            }
        }
        let got = builder.into_hll();
        assert!(!got.is_dense());
        assert_eq!(got.to_bytes(), want.to_bytes());

        // Same idx25 with varying ranks keeps the max rank across compactions.
        let base_idx = 42u32;
        let entries: Vec<u32> = (1..=39)
            .rev()
            .chain(1..=39)
            .map(|r| (base_idx << 6) | r)
            .collect();
        let mut want_rank = Hll::default();
        let mut builder_rank = HllBuilder::default();
        for e in entries {
            want_rank.add_entry(e);
            builder_rank.push_entry(e);
        }
        assert_eq!(builder_rank.into_hll().to_bytes(), want_rank.to_bytes());
    }
}
