//! Pairs an hour's shield requests with the edge requests they served.
//!
//! The two sides of a request are logged by different POPs, so they are in different window
//! summaries, usually of the same window and otherwise of a neighboring one. Sources are folded in
//! window order, so a join holds only the windows that later sources can still pair with. Each
//! window's shield requests are paired once, when every window [within reach](ShieldJoin::reach)
//! is complete, so how the sources were split into runs does not change the result. An hour's
//! routes are certified only when each of its shield requests has exactly one edge request there.

use super::{
    keys::HOUR_S,
    merge::{merge_cell, Cell, GroupAcc, GroupRows, Op},
};
use crate::ingest::{convert::FastMap, hist::Hist, summary};
use std::collections::{BTreeMap, HashSet};

/// Legs within this long of each other may belong to one request.
const NEIGHBOR_MS: i64 = 60_000;
/// Bytes of a held leg.
pub(super) const HELD_LEG_BYTES: usize = 15;
/// Legs a join may hold between two sources. Past it the hour's routes are not certified.
pub(in crate::ingest) const MAX_HELD_LEGS: usize = (8 << 20) / HELD_LEG_BYTES;
/// Largest [`ShieldJoin::last_edges`] worth another object.
const MAX_LAST_EDGES: usize = (4 << 20) / HELD_LEG_BYTES;
const LAST_EDGES_MAGIC: &[u8; 4] = b"SJE1";

/// Requests by column. An ID is the first 64 bits of the request ID's hash: with a few hundred
/// thousand candidates per request, a false match is not a practical concern, and one that has
/// its real match too leaves the hour uncertified.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Legs {
    pub(super) ids: Vec<u64>,
    pub(super) pops: Vec<[u8; 3]>,
    /// Time to first byte (`u32::MAX`: not logged).
    pub(super) us: Vec<u32>,
}

impl Legs {
    pub(super) fn len(&self) -> usize {
        self.ids.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }

    fn push(&mut self, id: u64, pop: [u8; 3], us: u32) {
        self.ids.push(id);
        self.pops.push(pop);
        self.us.push(us);
    }

    fn append(&mut self, mut other: Self) {
        if self.is_empty() {
            *self = other;
            return;
        }
        self.ids.append(&mut other.ids);
        self.pops.append(&mut other.pops);
        self.us.append(&mut other.us);
    }

    fn iter(&self) -> impl Iterator<Item = (u64, [u8; 3], u32)> + '_ {
        let rest = self.pops.iter().zip(&self.us);
        self.ids
            .iter()
            .zip(rest)
            .map(|(&id, (&pop, &us))| (id, pop, us))
    }

    fn retain(&mut self, keep: impl Fn(u64) -> bool) {
        let mut kept = Self::default();
        for (id, pop, us) in self.iter().filter(|&(id, ..)| keep(id)) {
            kept.push(id, pop, us);
        }
        *self = kept;
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct JoinWindow {
    pub(super) edges: Legs,
    /// Shield requests that have not been paired yet.
    pub(super) shields: Legs,
}

/// The join of one run of consecutive sources.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct ShieldJoin {
    /// By start (ms). A window stays when its legs are gone, because its neighbors' reach
    /// depends on it.
    pub(super) windows: BTreeMap<i64, JoinWindow>,
    /// Other sources of the hour come before this run, and may share its first window.
    pub(super) follows: bool,
    /// Shield requests of the hour's first minute whose edge request is not in this hour.
    pub(super) early: Legs,
    /// A request had no pair or two: the hour cannot be certified. Its edge requests are still
    /// held for the next hour's.
    pub(super) lost: bool,
}

/// The edge requests that a set of shield requests looks for.
struct Wanted {
    found: FastMap<u64, Option<([u8; 3], u32)>>,
    /// A bit per possible low part of a wanted ID: most edge requests never reached a shield, and
    /// this rules nearly all of them out without a lookup.
    bits: Vec<u64>,
}

impl Wanted {
    fn new(shields: &Legs) -> Self {
        let mut bits = vec![0; shields.len().next_power_of_two()];
        let words = bits.len();
        for &id in &shields.ids {
            bits[(id >> 6) as usize & (words - 1)] |= 1 << (id % 64);
        }
        Self {
            found: shields.ids.iter().map(|&id| (id, None)).collect(),
            bits,
        }
    }

    /// `None` when a request has a second edge request.
    fn find_in(&mut self, edges: &Legs) -> Option<()> {
        let last_word = self.bits.len() - 1;
        for (i, id) in edges.ids.iter().enumerate() {
            if self.bits[(id >> 6) as usize & last_word] >> (id % 64) & 1 == 0 {
                continue;
            }
            if let Some(found) = self.found.get_mut(id) {
                if found.replace((edges.pops[i], edges.us[i])).is_some() {
                    return None;
                }
            }
        }
        Some(())
    }

    /// Counts the pairs found in `routes` and returns the shield requests without one.
    fn settle(self, shields: Legs, routes: &mut GroupAcc) -> Option<Legs> {
        let mut unpaired = Legs::default();
        let mut found: FastMap<([u8; 3], [u8; 3]), (i64, Hist)> = FastMap::default();
        for (id, pop, us) in shields.iter() {
            let Some((edge_pop, edge_us)) = self.found[&id] else {
                unpaired.push(id, pop, us);
                continue;
            };
            let (count, overhead) = found.entry((edge_pop, pop)).or_default();
            *count += 1;
            if edge_us != u32::MAX && us != u32::MAX {
                overhead.add(i64::from(edge_us) - i64::from(us));
            }
        }
        let GroupRows::Untimed(route_map) = &mut routes.values else {
            return None;
        };
        for ((edge_pop, shield_pop), (count, overhead)) in found {
            let edge_pop = std::str::from_utf8(&edge_pop).ok()?;
            let shield_pop = std::str::from_utf8(&shield_pop).ok()?;
            let key = serde_json::to_string(&(edge_pop, shield_pop)).ok()?;
            let cells = route_map
                .entry(key)
                .or_insert_with(|| vec![Cell::F(0.0), Cell::Null, Cell::F(0.0)]);
            let [Cell::F(held), hist, Cell::F(_)] = cells.as_mut_slice() else {
                return None;
            };
            let w = count as f64;
            *held += w;
            routes.total += w;
            if !overhead.is_empty() {
                merge_cell(hist, Cell::H(Box::new(overhead)), Op::Merge);
            }
        }
        (route_map.len() <= summary::SHIELD_ROUTE_K).then_some(unpaired)
    }
}

impl ShieldJoin {
    /// The join of a run that others of its hour precede.
    pub(super) fn following() -> Self {
        Self {
            follows: true,
            ..Default::default()
        }
    }

    fn first(&self) -> Option<i64> {
        self.windows.first_key_value().map(|(&start, _)| start)
    }

    fn latest(&self) -> Option<i64> {
        self.windows.last_key_value().map(|(&start, _)| start)
    }

    /// The first and last window that may hold the other side of a request in the one at `start`:
    /// the windows next to it, and any that starts within [`NEIGHBOR_MS`].
    fn reach(&self, start: i64) -> (i64, i64) {
        let before = self.windows.range(..start).next_back();
        let after = self.windows.range(start + 1..).next();
        let (near, far) = (start - NEIGHBOR_MS, start + NEIGHBOR_MS);
        (
            before.map_or(near, |(&s, _)| s.min(near)),
            after.map_or(far, |(&s, _)| s.max(far)),
        )
    }

    pub(super) fn held(&self) -> usize {
        let windows = self.windows.values();
        self.early.len()
            + windows
                .map(|w| w.edges.len() + w.shields.len())
                .sum::<usize>()
    }

    /// Adds a window summary's legs. `None` when the run can no longer be joined at all.
    pub(super) fn push(&mut self, bucket: i64, legs: &[u8], routes: &mut GroupAcc) -> Option<()> {
        let latest = self.latest();
        if legs.is_empty()
            || !legs.len().is_multiple_of(summary::SHIELD_LEG_BYTES)
            || latest.is_some_and(|latest| bucket < latest)
        {
            return None;
        }
        let window = self.windows.entry(bucket).or_default();
        for leg in legs.chunks_exact(summary::SHIELD_LEG_BYTES) {
            let side = match leg[19] {
                0 => &mut window.shields,
                1 => &mut window.edges,
                _ => return None,
            };
            side.push(
                u64::from_le_bytes(leg[..8].try_into().ok()?),
                leg[16..19].try_into().ok()?,
                u32::from_le_bytes(leg[20..24].try_into().ok()?),
            );
        }
        if latest != Some(bucket) {
            self.advance(routes);
        }
        (self.held() <= MAX_HELD_LEGS).then_some(())
    }

    /// Continues this run with `next`, the join of the sources right after it, as pushing those
    /// sources here would.
    pub(super) fn append(&mut self, next: Self, routes: &mut GroupAcc) -> Option<()> {
        let ends = self.latest();
        if !next.follows || next.first().is_some_and(|start| Some(start) < ends) {
            return None;
        }
        self.lost |= next.lost;
        for (start, window) in next.windows {
            let held = self.windows.entry(start).or_default();
            held.edges.append(window.edges);
            held.shields.append(window.shields);
        }
        self.advance(routes);
        (self.held() <= MAX_HELD_LEGS).then_some(())
    }

    /// Pairs what the newest window leaves complete and lets go of legs that nothing can pair
    /// with any more.
    fn advance(&mut self, routes: &mut GroupAcc) {
        if !self.lost {
            self.lost = self.pair(self.latest(), routes).is_none();
        }
        self.release();
    }

    /// Pairs the shield requests of each window whose whole reach starts before `latest` (`None`:
    /// of every window).
    fn pair(&mut self, latest: Option<i64>, routes: &mut GroupAcc) -> Option<()> {
        let Some(first) = self.first() else {
            return Some(());
        };
        let left = self.windows.iter().filter(|(_, w)| !w.shields.is_empty());
        let starts: Vec<i64> = left.map(|(&start, _)| start).collect();
        for start in starts {
            let (from, to) = self.reach(start);
            if latest.is_some_and(|latest| to >= latest) {
                break;
            }
            if self.follows && from <= first {
                continue;
            }
            let shields = std::mem::take(&mut self.windows.get_mut(&start)?.shields);
            let mut wanted = Wanted::new(&shields);
            for window in self.windows.range(from..=to).map(|(_, w)| w) {
                wanted.find_in(&window.edges)?;
            }
            let unpaired = wanted.settle(shields, routes)?;
            if !unpaired.is_empty() {
                if start.rem_euclid(HOUR_S * 1000) >= NEIGHBOR_MS {
                    return None;
                }
                self.early.append(unpaired);
            }
        }
        Some(())
    }

    /// Keeps the edge requests that sources still to come may look for, those in reach of the
    /// newest window or of a preceding run, and those that a shield request here does.
    fn release(&mut self) {
        let (Some(first), Some(latest)) = (self.first(), self.latest()) else {
            return;
        };
        if self.lost {
            self.early = Legs::default();
            for window in self.windows.values_mut() {
                window.shields = Legs::default();
            }
        }
        let tail = self.reach(latest).0;
        let head = if self.follows && !self.lost {
            self.reach(first).1
        } else {
            i64::MIN
        };
        let settled = |start: i64| start < tail && start > head;
        if !self
            .windows
            .iter()
            .any(|(&start, w)| settled(start) && !w.edges.is_empty())
        {
            return;
        }
        let wanted: HashSet<u64, ahash::RandomState> = self
            .windows
            .range(..latest)
            .flat_map(|(_, w)| w.shields.ids.iter().copied())
            .collect();
        for (&start, window) in &mut self.windows {
            if settled(start) && !window.edges.is_empty() {
                window.edges.retain(|id| wanted.contains(&id));
            }
        }
    }

    /// Pairs everything left once the hour's last source is in, which may leave some of the
    /// hour's first requests in [`Self::early`]. `None` when another has no pair, or one has two.
    pub(super) fn finish(&mut self, routes: &mut GroupAcc) -> Option<()> {
        if self.follows || self.lost {
            return None;
        }
        let paired = self.pair(None, routes);
        self.lost = paired.is_none();
        paired
    }

    /// The edge requests that the next hour's first minute may look for, as
    /// [`Self::join_previous`] reads them. The hour ends at `end` (ms).
    pub(super) fn last_edges(&self, end: i64) -> Option<Vec<u8>> {
        let from = self.latest()?.min(end - NEIGHBOR_MS);
        let windows = || self.windows.range(from..).map(|(_, w)| &w.edges);
        let count: usize = windows().map(Legs::len).sum();
        if count > MAX_LAST_EDGES {
            return None;
        }
        let mut out = Vec::with_capacity(LAST_EDGES_MAGIC.len() + count * HELD_LEG_BYTES);
        out.extend_from_slice(LAST_EDGES_MAGIC);
        for (id, pop, us) in windows().flat_map(Legs::iter) {
            out.extend_from_slice(&id.to_le_bytes());
            out.extend_from_slice(&pop);
            out.extend_from_slice(&us.to_le_bytes());
        }
        Some(out)
    }

    /// Pairs [`Self::early`] with the previous hour's [`Self::last_edges`].
    pub(super) fn join_previous(&mut self, edges: &[u8], routes: &mut GroupAcc) {
        self.lost |= self.pair_early(edges, routes).is_none();
    }

    fn pair_early(&mut self, edges: &[u8], routes: &mut GroupAcc) -> Option<()> {
        let legs = edges.strip_prefix(LAST_EDGES_MAGIC)?;
        if !legs.len().is_multiple_of(HELD_LEG_BYTES) {
            return None;
        }
        let mut held = Legs::default();
        for leg in legs.chunks_exact(HELD_LEG_BYTES) {
            held.push(
                u64::from_le_bytes(leg[..8].try_into().ok()?),
                leg[8..11].try_into().ok()?,
                u32::from_le_bytes(leg[11..].try_into().ok()?),
            );
        }
        let mut wanted = Wanted::new(&self.early);
        wanted.find_in(&held)?;
        self.early = wanted.settle(std::mem::take(&mut self.early), routes)?;
        Some(())
    }
}

/// A histogram holds overheads of zero and below as one value, which is a wrong percentile when
/// half of a route's are.
pub(super) fn overheads_are_ambiguous(routes: &GroupAcc) -> bool {
    let GroupRows::Untimed(route_map) = &routes.values else {
        return true;
    };
    let ambiguous = |h: &Hist| h.min < 0 && h.under.saturating_mul(2) >= h.count();
    route_map.values().any(|cells| match &cells[1] {
        Cell::Null => false,
        Cell::H(hist) => ambiguous(hist),
        Cell::PackedHist(bytes) => Hist::from_bytes(bytes).is_none_or(|h| ambiguous(&h)),
        _ => true,
    })
}
