//! Row accessors, per-window accumulators, and [`SpaceSaving`] sketch for summary Parquet.

use super::schema::{
    filtered_rollup_cap, opt_s, push_hist_bufs, virtual_csv_source, Out, RowBuf, C, DIM_HISTS,
    FILTERED_ROLLUP_FIELDS, HIST_COLS, PIVOT_FIELDS, PIVOT_K, SLOW_URL_RESERVE, V,
};
use crate::ingest::arrow::col;
use crate::ingest::cache_state::{self, CacheState, Outcome};
use crate::ingest::convert::FastMap;
use crate::ingest::hist::{self, AccumHist, Hist, DENSE_PROMOTE_AT, DENSE_PROMOTE_MIN_COUNT};
use crate::ingest::hll::{hash as hll_hash, Hll, HllBuilder};
use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMillisecondArray,
};
use std::{borrow::Cow, cell::Cell, collections::BTreeMap};

pub(super) const NO_IP: u32 = u32::MAX;

/// Window-wide dictionary of distinct IP strings and hashes (`u64`) mapped to dense `u32` IDs:
/// `hash_id` indexes `entries` (HLL sparse entries, deduplicated by 64-bit MD5 hash), while
/// `exact_id` indexes `ip_strs` (exact byte-equivalent `&'a str` values, collision-free).
#[derive(Default)]
pub(super) struct IpTable<'a> {
    pub(super) by_str: FastMap<&'a str, (u32, u32)>,
    pub(super) by_hash: FastMap<u64, u32>,
    pub(super) entries: Vec<u32>,
    pub(super) ip_strs: Vec<&'a str>,
}

impl<'a> IpTable<'a> {
    pub(super) fn with_capacity(capacity: usize) -> Self {
        Self {
            by_str: FastMap::with_capacity_and_hasher(capacity, Default::default()),
            by_hash: FastMap::with_capacity_and_hasher(capacity, Default::default()),
            entries: Vec::with_capacity(capacity),
            ip_strs: Vec::with_capacity(capacity),
        }
    }

    pub(super) fn intern_both(&mut self, ip: &'a str) -> (u32, u32) {
        if let Some(&ids) = self.by_str.get(ip) {
            return ids;
        }
        let h = hll_hash(ip);
        let hash_id = *self.by_hash.entry(h).or_insert_with(|| {
            let next = self.entries.len() as u32;
            self.entries.push(crate::ingest::hll::entry(h));
            next
        });
        let exact_id = self.ip_strs.len() as u32;
        self.ip_strs.push(ip);
        self.by_str.insert(ip, (hash_id, exact_id));
        (hash_id, exact_id)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn intern(&mut self, ip: &'a str) -> u32 {
        self.intern_both(ip).0
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn exact_id(&self, ip: &str) -> Option<u32> {
        self.by_str.get(ip).map(|&(_, exact_id)| exact_id)
    }

    pub(super) fn into_entries_and_strs(self) -> (Vec<u32>, Vec<&'a str>) {
        (self.entries, self.ip_strs)
    }
}

/// The columns one batch contributes to the summary.
pub(super) struct Rows<'a> {
    pub(super) ts: &'a TimestampMillisecondArray,
    pub(super) live_rows: Vec<usize>,
    pub(super) sample_prob: Option<&'a Float64Array>,
    pub(super) ip: Option<&'a StringArray>,
    pub(super) ip_id: Vec<u32>,
    ip_exact_ids: Vec<u32>,
    pub(super) cache: Option<&'a StringArray>,
    cache_states: Vec<CacheState>,
    net_cache_states: Vec<CacheState>,
    pub(super) status: Option<&'a Int64Array>,
    pub(super) resp_bytes: Option<&'a Int64Array>,
    pub(super) ttfb: Option<&'a Float64Array>,
    pub(super) elapsed: Option<&'a Int64Array>,
    pub(super) ottfb: Option<&'a Int64Array>,
    pub(super) ottlb: Option<&'a Int64Array>,
    pub(super) waf: Option<&'a BooleanArray>,
    pub(super) waf_resp: Option<&'a Int64Array>,
    pub(super) ja4: Option<&'a StringArray>,
    pub(super) country: Option<&'a StringArray>,
    pub(super) asn: Option<&'a Int64Array>,
    pub(super) tcp_rtt: Option<&'a Int64Array>,
    pub(super) edge: Option<&'a BooleanArray>,
    pub(super) ua: Option<&'a StringArray>,
    pub(super) ost: Option<&'a Int64Array>,
    pub(super) net: NetCols<'a>,
    pub(super) batch: &'a RecordBatch,
}

impl<'a> Rows<'a> {
    pub(super) fn new(batch: &'a RecordBatch, ip_table: &mut IpTable<'a>) -> Option<Self> {
        let ts: &TimestampMillisecondArray = col(batch, "timestamp")?;
        let live_rows: Vec<usize> = (0..ts.len()).filter(|&i| ts.is_valid(i)).collect();
        let ip: Option<&StringArray> = col(batch, "ip");
        let mut ip_id = vec![NO_IP; batch.num_rows()];
        let mut ip_exact_ids = Vec::new();
        if let Some(ip_arr) = ip {
            for &i in &live_rows {
                if ip_arr.is_valid(i) {
                    let (hash_id, exact_id) = ip_table.intern_both(ip_arr.value(i));
                    ip_id[i] = hash_id;
                    if !ip_exact_ids.is_empty() {
                        ip_exact_ids[i] = exact_id;
                    } else if hash_id != exact_id {
                        ip_exact_ids = ip_id.clone();
                        ip_exact_ids[i] = exact_id;
                    }
                }
            }
        }
        let cache: Option<&StringArray> = col(batch, "cache");
        let unknown = cache_state::classify(None);
        let cache_states = match cache {
            Some(arr) if arr.null_count() < arr.len() => {
                let mut states = vec![unknown; batch.num_rows()];
                for &i in &live_rows {
                    if arr.is_valid(i) {
                        states[i] = cache_state::classify(Some(arr.value(i)));
                    }
                }
                states
            }
            _ => Vec::new(),
        };
        let net = NetCols::new(batch);
        let net_cache_states = match net.cache_status {
            Some(arr) => {
                let mut states = vec![unknown; batch.num_rows()];
                for &i in &live_rows {
                    if arr.is_valid(i) && !arr.value(i).is_empty() {
                        states[i] = cache_state::classify(Some(arr.value(i)));
                    }
                }
                states
            }
            None => Vec::new(),
        };
        Some(Self {
            ts,
            live_rows,
            sample_prob: col(batch, "sample_prob"),
            ip,
            ip_id,
            ip_exact_ids,
            cache,
            cache_states,
            net_cache_states,
            status: col(batch, "status"),
            resp_bytes: col(batch, "resp_bytes"),
            ttfb: col(batch, "ttfb"),
            elapsed: col(batch, "elapsed"),
            ottfb: col(batch, "ottfb"),
            ottlb: col(batch, "ottlb"),
            waf: col(batch, "waf"),
            waf_resp: col(batch, "waf_resp"),
            ja4: col(batch, "ja4"),
            country: col(batch, "country"),
            asn: col(batch, "asn"),
            tcp_rtt: col(batch, "tcp_rtt"),
            edge: col(batch, "edge"),
            ua: col(batch, "ua"),
            ost: col(batch, "ost"),
            net,
            batch,
        })
    }

    #[inline]
    pub(super) fn ip_exact_id(&self, i: usize) -> u32 {
        if self.ip_exact_ids.is_empty() {
            self.ip_id[i]
        } else {
            self.ip_exact_ids[i]
        }
    }

    #[inline]
    pub(super) fn cache_state(&self, i: usize) -> CacheState {
        self.cache_states
            .get(i)
            .copied()
            .unwrap_or_else(|| cache_state::classify(None))
    }

    /// Returns `COALESCE(cache_status, cache)` (skipping empty strings when `skip_empty`) along
    /// with its precomputed [`CacheState`].
    #[inline]
    pub(super) fn net_cache_state(
        &self,
        i: usize,
        skip_empty: bool,
    ) -> (Option<&'a str>, CacheState) {
        if let Some(cs) = self.net.cache_status {
            if cs.is_valid(i) {
                let s = cs.value(i);
                if !(skip_empty && s.is_empty()) {
                    let state = if s.is_empty() {
                        cache_state::classify(None)
                    } else {
                        self.net_cache_states[i]
                    };
                    return (Some(s), state);
                }
            }
        }
        let raw = self
            .cache
            .filter(|a| a.is_valid(i))
            .map(|a| a.value(i))
            .filter(|s| !(skip_empty && s.is_empty()));
        let state = if raw.is_some() {
            self.cache_state(i)
        } else {
            cache_state::classify(None)
        };
        (raw, state)
    }

    #[inline]
    pub(super) fn row_weight(&self, i: usize) -> f64 {
        let Some(sample_prob) = self.sample_prob else {
            return 1.0;
        };
        if !sample_prob.is_valid(i) {
            return 1.0;
        }
        canonical_sample_weight(sample_prob.value(i))
    }

    pub(super) fn min_sample_prob(&self) -> f64 {
        let Some(sample_prob) = self.sample_prob else {
            return 1.0;
        };
        let mut min_prob = 1.0_f64;
        for &i in &self.live_rows {
            if sample_prob.is_valid(i) {
                let p = canonical_sample_prob(sample_prob.value(i));
                if p < min_prob {
                    min_prob = p;
                }
            }
        }
        min_prob
    }
}

pub(super) const MAX_SAMPLE_WEIGHT: f64 = 9_007_199_254_740_991.0;

#[inline]
pub(super) fn canonical_sample_prob(prob: f64) -> f64 {
    if prob.is_finite() && prob > 0.0 && prob <= 1.0 {
        let w = 1.0 / prob;
        if w.is_finite() && w <= MAX_SAMPLE_WEIGHT {
            return prob;
        }
    }
    1.0
}

#[inline]
pub(super) fn canonical_sample_weight(prob: f64) -> f64 {
    let p = canonical_sample_prob(prob);
    if p == 1.0 {
        1.0
    } else {
        1.0 / p
    }
}

#[inline]
pub(super) fn cmp_f64_desc(a: f64, b: f64) -> std::cmp::Ordering {
    let a = if a == 0.0 { 0.0 } else { a };
    let b = if b == 0.0 { 0.0 } else { b };
    b.total_cmp(&a)
}

/// A grouped value. Strings borrow from the batch; numbers and booleans render at write time.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Key<'a> {
    S(&'a str),
    I(i64),
    B(bool),
    /// `f64` bits, with -0.0 stored as 0.0.
    F(u64),
}

impl<'a> Key<'a> {
    pub(super) fn render(&self) -> Cow<'a, str> {
        match self {
            Key::S(s) => Cow::Borrowed(s),
            Key::I(i) => Cow::Owned(i.to_string()),
            Key::B(b) => Cow::Owned(b.to_string()),
            Key::F(bits) => Cow::Owned(f64::from_bits(*bits).to_string()),
        }
    }
}

/// Sorts `items` by `order` and keeps the first `keep`, sorting only those.
pub(super) fn rank<T>(
    items: &mut Vec<T>,
    order: impl Fn(&T, &T) -> std::cmp::Ordering,
    keep: usize,
) {
    if keep == 0 {
        items.clear();
        return;
    }
    if items.len() > keep {
        items.select_nth_unstable_by(keep - 1, &order);
        items.truncate(keep);
    }
    items.sort_unstable_by(order);
}

/// One column resolved and downcast once per batch outside the row loop. All-null columns resolve
/// to `None` so callers skip scanning the batch entirely.
#[derive(Clone, Copy)]
pub(super) enum FieldCol<'a> {
    CsvSplit(&'a StringArray),
    S(&'a StringArray),
    I(&'a Int64Array),
    B(&'a BooleanArray),
    F(&'a Float64Array),
}

impl<'a> FieldCol<'a> {
    pub(super) fn resolve(batch: &'a RecordBatch, field: &str) -> Option<Self> {
        if let Some(source) = virtual_csv_source(field) {
            let a = col::<StringArray>(batch, source)?;
            return (a.null_count() < a.len()).then_some(Self::CsvSplit(a));
        }
        let array = batch.column_by_name(field)?;
        if array.null_count() >= array.len() {
            return None;
        }
        let any = array.as_any();
        if let Some(a) = any.downcast_ref::<StringArray>() {
            Some(Self::S(a))
        } else if let Some(a) = any.downcast_ref::<Int64Array>() {
            Some(Self::I(a))
        } else if let Some(a) = any.downcast_ref::<BooleanArray>() {
            Some(Self::B(a))
        } else {
            any.downcast_ref::<Float64Array>().map(Self::F)
        }
    }

    /// Emits each key of row `i` as the dashboard counts them: NULL is skipped, '' is kept unless
    /// `skip_empty` (fla's dims), and floats keep their exact value (`f64` Display, which
    /// round-trips). `waf_sig_ind` is `waf_sig` split on ',' and trimmed, without empty tokens.
    #[inline]
    pub(super) fn for_each_key(&self, i: usize, skip_empty: bool, mut on_key: impl FnMut(Key<'a>)) {
        match self {
            Self::CsvSplit(a) => {
                if a.is_valid(i) {
                    for s in a
                        .value(i)
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        on_key(Key::S(s));
                    }
                }
            }
            Self::S(a) => {
                if a.is_valid(i) {
                    let s = a.value(i);
                    if !(skip_empty && s.is_empty()) {
                        on_key(Key::S(s));
                    }
                }
            }
            Self::I(a) => {
                if a.is_valid(i) {
                    on_key(Key::I(a.value(i)));
                }
            }
            Self::B(a) => {
                if a.is_valid(i) {
                    on_key(Key::B(a.value(i)));
                }
            }
            Self::F(a) => {
                if a.is_valid(i) {
                    let v = a.value(i);
                    if v.is_finite() {
                        on_key(Key::F(if v == 0.0 { 0.0f64 } else { v }.to_bits()));
                    }
                }
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Minute {
    pub(super) requests: f64,
    pub(super) s4: f64,
    pub(super) s5: f64,
    pub(super) hits: f64,
    pub(super) misses: f64,
    pub(super) cache_total: f64,
    pub(super) resp_bytes: f64,
    pub(super) ttfb_sum: f64,
    pub(super) ttfb_count: f64,
}

impl Minute {
    #[inline]
    pub(super) fn add(
        &mut self,
        status: Option<i64>,
        cache: Option<(&str, CacheState)>,
        bytes: Option<i64>,
        ttfb: Option<f64>,
        w: f64,
    ) {
        self.requests += w;
        let s5 = status.is_some_and(|s| (500..=599).contains(&s));
        if !s5 && status.is_some_and(|s| s >= 400) {
            self.s4 += w;
        }
        if s5 {
            self.s5 += w;
        }
        if cache.is_some_and(|(_, state)| state.is_hit()) {
            self.hits += w;
        }
        if cache.is_some_and(|(_, state)| state.outcome == Outcome::Miss) {
            self.misses += w;
        }
        if cache.is_some() {
            self.cache_total += w;
        }
        self.resp_bytes += bytes.unwrap_or(0) as f64 * w;
        if let Some(t) = ttfb {
            self.ttfb_sum += t * w;
            self.ttfb_count += w;
        }
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bundle: &str,
        minute: i64,
        pivot: Option<(&str, &str)>,
    ) {
        let mut row: RowBuf<'_, 16> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S(bundle)),
            (C::Bucket, V::I(minute * 60_000)),
            (C::Requests, V::F(self.requests)),
            (C::CacheStateV2Requests, V::F(self.requests)),
            (C::Status4xx, V::F(self.s4)),
            (C::Status5xx, V::F(self.s5)),
            (C::Hits, V::F(self.hits)),
            (C::MissRequests, V::F(self.misses)),
            (C::CacheTotal, V::F(self.cache_total)),
            (C::RespBytesSum, V::F(self.resp_bytes)),
            (C::TtfbSum, V::F(self.ttfb_sum)),
            (C::TtfbCount, V::F(self.ttfb_count)),
        ]);
        if let Some((field, value)) = pivot {
            row.push(C::Pivot, V::S(field));
            row.push(C::PivotValue, V::S(value));
        }
        out.push(row.as_slice());
    }
}

/// No slice: the row's pivot value is null or was cut.
pub(super) const NO_SLICE: u16 = u16::MAX;

/// One [`PIVOT_FIELDS`] entry of a window: its kept values and, per batch row, the slice the row
/// falls in.
pub(super) struct Pivot<'a> {
    pub(super) field: &'static str,
    /// Rows with a non-null value, cut ones included.
    pub(super) total: f64,
    pub(super) truncated: bool,
    pub(super) values: Vec<Cow<'a, str>>,
    /// Per batch, per row: an index into `values`, or [`NO_SLICE`].
    pub(super) slot: Vec<Vec<u16>>,
    pub(super) minutes: Vec<BTreeMap<i64, Minute>>,
    pub(super) ips: Vec<Vec<u32>>,
}

impl<'a> Pivot<'a> {
    pub(super) fn from_cols(
        field: &'static str,
        rows: &[Rows<'a>],
        cols: &[Option<FieldCol<'a>>],
        cap: usize,
    ) -> Self {
        let mut counted: FastMap<Key<'a>, f64> = FastMap::default();
        for (r, col) in rows.iter().zip(cols) {
            let Some(col) = col else { continue };
            for &i in &r.live_rows {
                let w = r.row_weight(i);
                col.for_each_key(i, false, |key| *counted.entry(key).or_default() += w);
            }
        }
        let total = counted.values().sum();
        let truncated = counted.len() > cap;
        let mut ranked: Vec<(Key<'a>, Cow<'a, str>, f64)> = counted
            .into_iter()
            .map(|(k, n)| (k, k.render(), n))
            .collect();
        rank(
            &mut ranked,
            |a, b| cmp_f64_desc(a.2, b.2).then_with(|| a.1.cmp(&b.1)),
            cap,
        );
        let index: FastMap<Key<'a>, u16> = ranked
            .iter()
            .enumerate()
            .map(|(n, (k, _, _))| (*k, n as u16))
            .collect();
        let slot = rows
            .iter()
            .zip(cols)
            .map(|(r, col)| {
                let mut slot = vec![NO_SLICE; r.batch.num_rows()];
                if let Some(col) = col {
                    for &i in &r.live_rows {
                        col.for_each_key(i, false, |key| {
                            if let Some(&n) = index.get(&key) {
                                slot[i] = n;
                            }
                        });
                    }
                }
                slot
            })
            .collect();
        let n = ranked.len();
        Self {
            field,
            total,
            truncated,
            values: ranked.into_iter().map(|(_, v, _)| v).collect(),
            slot,
            minutes: (0..n).map(|_| BTreeMap::new()).collect(),
            ips: vec![Vec::new(); n],
        }
    }
}

/// Unified slice state across all [`FILTERED_ROLLUP_FIELDS`], resolving each column once
/// and sharing the extracted `PIVOT_FIELDS` slices for backward compatibility.
pub(super) struct FilterSlices<'a> {
    pub(super) cols: Vec<[Option<FieldCol<'a>>; FILTERED_ROLLUP_FIELDS.len()]>,
    pub(super) pivots: Vec<Pivot<'a>>,
}

impl<'a> FilterSlices<'a> {
    pub(super) fn new(rows: &[Rows<'a>]) -> Self {
        let cols: Vec<[Option<FieldCol<'a>>; FILTERED_ROLLUP_FIELDS.len()]> = rows
            .iter()
            .map(|r| {
                FILTERED_ROLLUP_FIELDS.map(|f| {
                    if f == "content_type" {
                        None
                    } else {
                        FieldCol::resolve(r.batch, f)
                    }
                })
            })
            .collect();
        let pivots = PIVOT_FIELDS
            .iter()
            .map(|&field| {
                let field_idx = FILTERED_ROLLUP_FIELDS
                    .iter()
                    .position(|&f| f == field)
                    .expect("PIVOT_FIELDS entry must be in FILTERED_ROLLUP_FIELDS");
                let per_batch: Vec<Option<FieldCol<'a>>> =
                    cols.iter().map(|c| c[field_idx]).collect();
                Pivot::from_cols(
                    field,
                    rows,
                    &per_batch,
                    filtered_rollup_cap(field).min(PIVOT_K),
                )
            })
            .collect();
        Self { cols, pivots }
    }
}

#[derive(Default)]
pub(super) struct Overview {
    pub(super) requests: f64,
    pub(super) hit: f64,
    pub(super) miss: f64,
    pub(super) pass: f64,
    pub(super) synth: f64,
    pub(super) origin: f64,
    pub(super) saved: f64,
    pub(super) total_bytes: f64,
    pub(super) threats: f64,
    pub(super) hit_elapsed: (f64, f64),
    pub(super) miss_elapsed: (f64, f64),
    pub(super) hit_ttfb: (f64, f64),
    pub(super) miss_ttfb: (f64, f64),
    pub(super) waterfall: f64,
    pub(super) waterfall_first_byte: f64,
    pub(super) waterfall_last_byte: f64,
    pub(super) edge_processing: f64,
    pub(super) origin_wait: f64,
    pub(super) origin_download: f64,
    pub(super) client_download: f64,
}

#[derive(Default)]
pub(super) struct Session<'a> {
    pub(super) first: i64,
    pub(super) last: i64,
    pub(super) reqs: f64,
    pub(super) country: Option<&'a str>,
    pub(super) asn: Option<i64>,
    pub(super) r4: f64,
    pub(super) r5: f64,
    pub(super) bytes: f64,
    pub(super) rtt: (f64, f64),
    pub(super) edge: f64,
    pub(super) shield: f64,
    pub(super) ua: Option<&'a str>,
}

pub(super) fn min_opt<T: PartialOrd + Copy>(a: Option<T>, b: Option<T>) -> Option<T> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if y < x { y } else { x }),
        (x, None) => x,
        (None, y) => y,
    }
}

/// A numeric column of any type (a string parses like DuckDB's `TRY_CAST`), scaled.
#[derive(Clone, Copy)]
pub(super) enum AnyNum<'a> {
    I(&'a Int64Array),
    F(&'a Float64Array),
    S(&'a StringArray),
}

/// `COALESCE` over numeric columns, each resolved once per batch; absent and all-null columns
/// drop out.
pub(super) struct Num<'a>(pub(super) Vec<(AnyNum<'a>, f64)>);

impl<'a> Num<'a> {
    pub(super) fn new(batch: &'a RecordBatch, names: &[(&str, f64)]) -> Self {
        Self(
            names
                .iter()
                .filter_map(|&(name, scale)| {
                    let a = batch.column_by_name(name)?;
                    if a.null_count() >= a.len() {
                        return None;
                    }
                    let any = a.as_any();
                    let col = if let Some(x) = any.downcast_ref::<Int64Array>() {
                        AnyNum::I(x)
                    } else if let Some(x) = any.downcast_ref::<Float64Array>() {
                        AnyNum::F(x)
                    } else {
                        AnyNum::S(any.downcast_ref::<StringArray>()?)
                    };
                    Some((col, scale))
                })
                .collect(),
        )
    }

    #[inline]
    pub(super) fn get(&self, i: usize) -> Option<f64> {
        self.0.iter().find_map(|&(col, scale)| {
            let v = match col {
                AnyNum::I(a) => a.is_valid(i).then(|| a.value(i) as f64),
                AnyNum::F(a) => a.is_valid(i).then(|| a.value(i)),
                AnyNum::S(a) => a
                    .is_valid(i)
                    .then(|| a.value(i).trim().parse::<f64>().ok())
                    .flatten(),
            }?;
            v.is_finite().then_some(v * scale)
        })
    }

    pub(super) fn counter(&self, i: usize) -> Option<f64> {
        self.0.iter().find_map(|&(col, scale)| {
            let value = match col {
                AnyNum::I(a) => a.is_valid(i).then(|| a.value(i) as f64),
                // Legacy floats may already have rounded a fractional token to an integer.
                AnyNum::F(_) => None,
                AnyNum::S(a) => {
                    if a.is_null(i) {
                        return None;
                    }
                    let text = a.value(i).trim_matches(' ');
                    let (whole, fraction) = text
                        .split_once('.')
                        .map_or((text, None), |(whole, frac)| (whole, Some(frac)));
                    if whole.is_empty()
                        || !whole.bytes().all(|byte| byte.is_ascii_digit())
                        || fraction.is_some_and(|frac| {
                            frac.is_empty() || !frac.bytes().all(|byte| byte == b'0')
                        })
                    {
                        return None;
                    }
                    whole.parse::<i64>().ok().map(|value| value as f64)
                }
            }? * scale;
            (value.is_finite() && value >= 0.0 && value.fract() == 0.0).then_some(value)
        })
    }
}

/// `COALESCE` over string columns; with `skip_empty`, `NULLIF(col, '')` each.
pub(super) struct Str<'a>(pub(super) Vec<&'a StringArray>);

impl<'a> Str<'a> {
    pub(super) fn new(batch: &'a RecordBatch, names: &[&str]) -> Self {
        Self(
            names
                .iter()
                .filter_map(|name| col::<StringArray>(batch, name))
                .filter(|a| a.null_count() < a.len())
                .collect(),
        )
    }

    #[inline]
    pub(super) fn get(&self, i: usize, skip_empty: bool) -> Option<&'a str> {
        self.0.iter().find_map(|a| {
            let v = a.is_valid(i).then(|| a.value(i))?;
            (!(skip_empty && v.is_empty())).then_some(v)
        })
    }
}

/// The batch columns behind the v3 rows, with the dashboard's aliases: the /network,
/// /performance, /security and /assets queries' `COALESCE`s.
pub(super) struct NetCols<'a> {
    pub(super) country: Str<'a>,
    pub(super) city: Str<'a>,
    pub(super) proto: Str<'a>,
    pub(super) as_name: Str<'a>,
    pub(super) asn: Num<'a>,
    pub(super) rtt: Num<'a>,
    pub(super) ploss: Num<'a>,
    pub(super) cwnd: Num<'a>,
    pub(super) rttvar: Num<'a>,
    pub(super) retrans: Num<'a>,
    pub(super) captured_retrans: Num<'a>,
    pub(super) lat: Num<'a>,
    pub(super) lon: Num<'a>,
    pub(super) metro: Num<'a>,
    pub(super) header: Num<'a>,
    pub(super) waf_sig: Option<&'a StringArray>,
    pub(super) asset_type: Str<'a>,
    pub(super) content_type: Str<'a>,
    pub(super) url: Str<'a>,
    pub(super) cache_status: Option<&'a StringArray>,
    pub(super) encoding: Str<'a>,
    pub(super) body: Num<'a>,
    pub(super) ttl: Num<'a>,
    pub(super) ttfb_ms: Num<'a>,
    pub(super) origin_ms: Num<'a>,
    pub(super) req_id: Str<'a>,
    pub(super) rid: Str<'a>,
    pub(super) prid: Str<'a>,
    /// /network transport's `COALESCE(proto, protocol, 'Unknown')`, RTT and delivery rate.
    pub(super) transport_proto: Str<'a>,
    pub(super) transport_rtt: Num<'a>,
    pub(super) delivery: Num<'a>,
    pub(super) obytes: Num<'a>,
    /// /network quality's `COALESCE(geo_region, region)`, client-only loss and RTT variance, and
    /// throughput elapsed `COALESCE(time_elapsed_usec, elapsed)`.
    pub(super) region: Str<'a>,
    pub(super) client_ploss: Num<'a>,
    pub(super) client_rttvar: Num<'a>,
    pub(super) tp_elapsed: Num<'a>,
    /// /security proxies' `COALESCE(rtt_min, tcpi_min_rtt)` and `COALESCE(tcp_rtt, tcpi_rtt)`,
    /// and the plain columns its rows and threat intel read.
    pub(super) rtt_min: Num<'a>,
    pub(super) proxy_rtt: Num<'a>,
    pub(super) pop: Str<'a>,
    pub(super) server_region: Str<'a>,
    pub(super) oconnect_ms: Num<'a>,
    pub(super) plain_city: Str<'a>,
    pub(super) plain_region: Str<'a>,
    pub(super) plain_url: Str<'a>,
    pub(super) referer: Str<'a>,
    pub(super) ja3: Str<'a>,
    pub(super) p_type: Str<'a>,
    /// /fastly-value's bot name and Image Optimizer columns.
    pub(super) bot_name: Str<'a>,
    pub(super) in_format: Str<'a>,
    pub(super) out_format: Str<'a>,
    pub(super) io_in: Num<'a>,
    pub(super) io_out: Num<'a>,
    pub(super) c_type: Str<'a>,
    pub(super) c_speed: Str<'a>,
    pub(super) conn_requests: Num<'a>,
    pub(super) edge_sid: Str<'a>,
}

impl<'a> NetCols<'a> {
    pub(super) fn new(batch: &'a RecordBatch) -> Self {
        Self {
            country: Str::new(batch, &["geo_country", "country"]),
            city: Str::new(batch, &["geo_city", "city"]),
            proto: Str::new(batch, &["protocol", "proto"]),
            as_name: Str::new(batch, &["as_name"]),
            asn: Num::new(batch, &[("client_asn", 1.0), ("asn", 1.0)]),
            rtt: Num::new(
                batch,
                &[
                    ("client_rtt_us", 1.0),
                    ("client_tcpi_rtt", 1.0),
                    ("tcp_rtt", 1.0),
                    ("tcpi_rtt", 1.0),
                ],
            ),
            ploss: Num::new(batch, &[("client_ploss", 1.0), ("ploss", 1.0)]),
            cwnd: Num::new(batch, &[("client_cwnd", 1.0)]),
            rttvar: Num::new(
                batch,
                &[
                    ("client_tcpi_rttvar", 1.0),
                    ("rtt_var", 1.0),
                    ("tcpi_rtt_var", 1.0),
                ],
            ),
            retrans: Num::new(
                batch,
                &[("client_tcpi_delta_retrans", 1.0), ("retrans", 1.0)],
            ),
            captured_retrans: Num::new(batch, &[("retrans", 1.0)]),
            lat: Num::new(batch, &[("lat", 1.0)]),
            lon: Num::new(batch, &[("lon", 1.0)]),
            metro: Num::new(batch, &[("metro", 1.0)]),
            header: Num::new(batch, &[("req_header_bytes", 1.0)]),
            waf_sig: col(batch, "waf_sig"),
            asset_type: Str::new(batch, &["asset_type"]),
            content_type: Str::new(batch, &["content_type"]),
            url: Str::new(batch, &["url", "path"]),
            cache_status: col::<StringArray>(batch, "cache_status")
                .filter(|a| a.null_count() < a.len()),
            encoding: Str::new(batch, &["content_encoding", "resp_header_content_encoding"]),
            body: Num::new(batch, &[("resp_body_size", 1.0), ("resp_bytes", 1.0)]),
            ttl: Num::new(batch, &[("ttl", 1.0)]),
            ttfb_ms: Num::new(
                batch,
                &[
                    ("ttfb_ms", 1.0),
                    ("ttfb", 1000.0),
                    ("time_to_first_byte_ns", 1e-6),
                    ("time_elapsed_usec", 1e-3),
                    ("elapsed", 1e-3),
                ],
            ),
            origin_ms: Num::new(batch, &[("origin_Whole_ms", 1.0), ("origin_time_ms", 1.0)]),
            req_id: Str::new(batch, &["fastly_req_id", "rid"]),
            rid: Str::new(batch, &["rid"]),
            prid: Str::new(batch, &["prid"]),
            transport_proto: Str::new(batch, &["proto", "protocol"]),
            transport_rtt: Num::new(
                batch,
                &[
                    ("tcp_rtt", 1.0),
                    ("client_rtt_us", 1.0),
                    ("client_tcpi_rtt", 1.0),
                    ("tcpi_rtt", 1.0),
                ],
            ),
            delivery: Num::new(
                batch,
                &[("delivery_rate", 1.0), ("tcpi_delivery_rate", 1.0)],
            ),
            obytes: Num::new(batch, &[("obytes", 1.0)]),
            region: Str::new(batch, &["geo_region", "region"]),
            client_ploss: Num::new(batch, &[("client_ploss", 1.0)]),
            client_rttvar: Num::new(batch, &[("client_tcpi_rttvar", 1.0)]),
            tp_elapsed: Num::new(batch, &[("time_elapsed_usec", 1.0), ("elapsed", 1.0)]),
            rtt_min: Num::new(batch, &[("rtt_min", 1.0), ("tcpi_min_rtt", 1.0)]),
            proxy_rtt: Num::new(batch, &[("tcp_rtt", 1.0), ("tcpi_rtt", 1.0)]),
            pop: Str::new(batch, &["pop"]),
            server_region: Str::new(batch, &["server_region"]),
            oconnect_ms: Num::new(batch, &[("oconnect_ms", 1.0)]),
            plain_city: Str::new(batch, &["city"]),
            plain_region: Str::new(batch, &["region"]),
            plain_url: Str::new(batch, &["url"]),
            referer: Str::new(batch, &["referer"]),
            ja3: Str::new(batch, &["ja3"]),
            p_type: Str::new(batch, &["p_type"]),
            bot_name: Str::new(batch, &["_bot_name"]),
            in_format: Str::new(batch, &["io_input_format"]),
            out_format: Str::new(batch, &["io_output_format"]),
            io_in: Num::new(batch, &[("io_input_bytes", 1.0)]),
            io_out: Num::new(batch, &[("io_output_bytes", 1.0)]),
            c_type: Str::new(batch, &["c_type"]),
            c_speed: Str::new(batch, &["c_speed"]),
            conn_requests: Num::new(batch, &[("conn_requests", 1.0)]),
            edge_sid: Str::new(batch, &["edge_sid"]),
        }
    }
}

/// Latencies in µs, in [`HIST_COLS`] order: TTFB, elapsed, RTT, origin TTFB, origin TTLB, each
/// with its [`hist::slot`].
pub(super) type Lat = [Option<(i64, i16)>; 5];

/// One row's values for the v3 rows, computed once and shared by every group it lands in.
pub(super) struct Net<'a> {
    pub(super) status: Option<i64>,
    pub(super) s5: bool,
    pub(super) cache: CacheState,
    pub(super) bytes: i64,
    pub(super) lat_us: Option<f64>,
    pub(super) ost: Option<i64>,
    pub(super) rtt: Option<i64>,
    pub(super) ploss: Option<f64>,
    pub(super) cwnd: Option<f64>,
    pub(super) rttvar: Option<f64>,
    pub(super) retrans: bool,
    pub(super) geo: Option<(f64, f64)>,
    pub(super) metro: Option<i64>,
    pub(super) as_name: Option<&'a str>,
    pub(super) country: &'a str,
    pub(super) city: &'a str,
    pub(super) proto: &'a str,
    pub(super) asn: i64,
    pub(super) lat: Lat,
}

/// TTFB seconds as whole µs, the histograms' unit.
pub(super) fn ttfb_us(ttfb: Option<f64>) -> Option<i64> {
    ttfb.map(|t| (t * 1e6).round() as i64)
}

pub(super) fn lat(v: Option<i64>) -> Option<(i64, i16)> {
    v.map(|v| (v, hist::slot(v)))
}

const MAX_DENSE_HISTS: usize = 1024;

thread_local! {
    static DENSE_BUDGET_LEFT: Cell<usize> = const { Cell::new(MAX_DENSE_HISTS) };
}

#[derive(Default)]
pub(super) struct BudgetedHist(AccumHist);

impl BudgetedHist {
    #[cfg(test)]
    #[inline]
    pub(super) fn add(&mut self, v: i64) {
        self.add_slot(v, hist::slot(v));
    }

    #[inline]
    pub(super) fn add_weight(&mut self, v: i64, w: f64) {
        self.add_slot_weight(v, hist::slot(v), w);
    }

    #[inline]
    pub(super) fn add_slot(&mut self, v: i64, s: i16) {
        let try_promote = match &mut self.0 {
            AccumHist::Dense(d) => {
                d.add_slot(v, s);
                return;
            }
            AccumHist::SparseCapped(h) => {
                h.add_slot(v, s);
                return;
            }
            AccumHist::Weighted(h) => {
                h.add_slot_weight(v, s, 1.0);
                return;
            }
            AccumHist::Sparse { hist, obs } => {
                // `AccumHist::add_slot_budget` only promotes on in-range slots, so skip TLS on
                // out-of-range (`UNDER`, `OVER`, negative, `>= BUCKETS`) observations.
                if (0..hist::BUCKETS as i16).contains(&s)
                    && obs.saturating_add(1) >= DENSE_PROMOTE_MIN_COUNT
                    && hist.buckets_len() >= DENSE_PROMOTE_AT
                {
                    true
                } else {
                    *obs = obs.saturating_add(1);
                    hist.add_slot(v, s);
                    return;
                }
            }
        };
        if try_promote {
            DENSE_BUDGET_LEFT.with(|b| {
                let mut left = b.get();
                self.0.add_slot_budget(v, s, &mut left);
                b.set(left);
            });
        }
    }

    #[inline]
    pub(super) fn add_slot_weight(&mut self, v: i64, s: i16, w: f64) {
        if w == 1.0 {
            self.add_slot(v, s);
            return;
        }
        let was_dense = matches!(self.0, AccumHist::Dense(_));
        if matches!(self.0, AccumHist::Weighted(_)) {
            if let AccumHist::Weighted(h) = &mut self.0 {
                h.add_slot_weight(v, s, w);
            }
            return;
        }
        DENSE_BUDGET_LEFT.with(|b| {
            let mut left = b.get();
            self.0.add_slot_weight_budget(v, s, w, &mut left);
            if was_dense && !matches!(self.0, AccumHist::Dense(_)) {
                left = left.saturating_add(1).min(MAX_DENSE_HISTS);
            }
            b.set(left);
        });
    }

    #[inline]
    pub(super) fn merge(&mut self, other: &BudgetedHist) {
        let was_dense = matches!(self.0, AccumHist::Dense(_));
        self.0.merge(&other.0);
        if was_dense && !matches!(self.0, AccumHist::Dense(_)) {
            DENSE_BUDGET_LEFT.with(|b| {
                b.set(b.get().saturating_add(1).min(MAX_DENSE_HISTS));
            });
        }
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    #[inline]
    pub(super) fn max(&self) -> i64 {
        self.0.max()
    }

    #[inline]
    pub(super) fn count_f64(&self) -> f64 {
        self.0.count_f64()
    }

    #[inline]
    pub(super) fn encode_into(&self, out: &mut Vec<u8>) -> bool {
        self.0.encode_into(out)
    }

    #[inline]
    pub(super) fn to_bytes(&self) -> Option<Vec<u8>> {
        self.0.to_bytes()
    }
}

impl Drop for BudgetedHist {
    fn drop(&mut self) {
        if matches!(self.0, AccumHist::Dense(_)) {
            DENSE_BUDGET_LEFT.with(|b| {
                b.set(b.get().saturating_add(1).min(MAX_DENSE_HISTS));
            });
        }
    }
}

fn add_lat_budgeted(hists: &mut [BudgetedHist], lat: &Lat, which: &[usize], w: f64) {
    for (h, &k) in hists.iter_mut().zip(which) {
        if let Some((v, slot)) = lat[k] {
            h.add_slot_weight(v, slot, w);
        }
    }
}

#[inline]
fn fmt_i64_ascii(v: i64, buf: &mut [u8; 24]) -> &str {
    let mut pos = buf.len();
    let mut mag = v.unsigned_abs();
    if mag == 0 {
        pos -= 1;
        buf[pos] = b'0';
    } else {
        while mag > 0 {
            pos -= 1;
            buf[pos] = b'0' + (mag % 10) as u8;
            mag /= 10;
        }
    }
    if v < 0 {
        pos -= 1;
        buf[pos] = b'-';
    }
    std::str::from_utf8(&buf[pos..]).expect("ascii integer")
}

#[derive(Default)]
pub(super) struct Dim<'a> {
    pub(super) requests: f64,
    pub(super) errors: f64,
    pub(super) hits: f64,
    pub(super) misses: f64,
    pub(super) bytes: f64,
    pub(super) lat: (f64, f64),
    pub(super) ost5: f64,
    pub(super) ost: f64,
    pub(super) rtt: (f64, f64),
    pub(super) ploss: (f64, f64),
    pub(super) s5: f64,
    pub(super) cwnd: (f64, f64),
    pub(super) rttvar: (f64, f64),
    pub(super) retrans: f64,
    pub(super) geo: Option<(f64, f64, f64)>,
    pub(super) label: Option<&'a str>,
    pub(super) hists: [BudgetedHist; 4],
}

impl<'a> Dim<'a> {
    pub(super) fn add(&mut self, n: &Net<'a>, geo: bool, label: bool, w: f64) {
        self.requests += w;
        if n.status.is_some_and(|s| s >= 400 || s == 0) {
            self.errors += w;
        }
        if n.cache.is_hit() {
            self.hits += w;
        }
        if n.cache.outcome == Outcome::Miss {
            self.misses += w;
        }
        self.bytes += n.bytes as f64 * w;
        if let Some(l) = n.lat_us {
            self.lat.0 += l * w;
            self.lat.1 += w;
        }
        if let Some(ost) = n.ost {
            self.ost += w;
            if (500..600).contains(&ost) {
                self.ost5 += w;
            }
        }
        if let Some(r) = n.rtt {
            self.rtt.0 += r as f64 * w;
            self.rtt.1 += w;
        }
        if let Some(p) = n.ploss {
            self.ploss.0 += p * w;
            self.ploss.1 += w;
        }
        if n.s5 {
            self.s5 += w;
        }
        if let Some(c) = n.cwnd {
            self.cwnd.0 += c * w;
            self.cwnd.1 += w;
        }
        if let Some(v) = n.rttvar {
            self.rttvar.0 += v * w;
            self.rttvar.1 += w;
        }
        if n.retrans {
            self.retrans += w;
        }
        if geo {
            let g = self.geo.get_or_insert((0.0, 0.0, 0.0));
            if let Some((la, lo)) = n.geo {
                g.0 += la * w;
                g.1 += lo * w;
                g.2 += w;
            }
        }
        if label {
            self.label = min_opt(self.label, n.as_name);
        }
        add_lat_budgeted(&mut self.hists, &n.lat, &DIM_HISTS, w);
    }
}

#[derive(Default)]
pub(super) struct FilteredAgg {
    pub(super) requests: f64,
    pub(super) errors: f64,
    pub(super) s5: f64,
    pub(super) cache_hits: f64,
    pub(super) hit_requests: f64,
    pub(super) miss_requests: f64,
    pub(super) pass_requests: f64,
    pub(super) error_requests: f64,
    pub(super) bytes: f64,
    pub(super) lat: (f64, f64),
    pub(super) ost5: f64,
    pub(super) ost: f64,
    pub(super) rtt: (f64, f64),
    pub(super) ploss: (f64, f64),
    pub(super) cwnd: (f64, f64),
    pub(super) rttvar: (f64, f64),
    pub(super) retrans: f64,
    pub(super) elapsed: (f64, f64),
    pub(super) delivery: (f64, f64),
    hists: [BudgetedHist; 5],
}

impl FilteredAgg {
    pub(super) fn add(&mut self, n: &Net, elapsed: Option<i64>, delivery: Option<f64>, w: f64) {
        self.requests += w;
        if n.status.is_some_and(|s| s >= 400 || s == 0) {
            self.errors += w;
        }
        if n.s5 {
            self.s5 += w;
        }
        if n.cache.is_hit() {
            self.cache_hits += w;
            self.hit_requests += w;
        }
        if n.cache.outcome == Outcome::Miss {
            self.miss_requests += w;
        }
        if n.cache.outcome == Outcome::Pass {
            self.pass_requests += w;
        }
        if n.cache.outcome == Outcome::Error {
            self.error_requests += w;
        }
        self.bytes += n.bytes as f64 * w;
        if let Some(l) = n.lat_us {
            self.lat.0 += l * w;
            self.lat.1 += w;
        }
        if let Some(ost) = n.ost {
            self.ost += w;
            if (500..600).contains(&ost) {
                self.ost5 += w;
            }
        }
        if let Some(r) = n.rtt {
            self.rtt.0 += r as f64 * w;
            self.rtt.1 += w;
        }
        if let Some(p) = n.ploss {
            self.ploss.0 += p * w;
            self.ploss.1 += w;
        }
        if let Some(c) = n.cwnd {
            self.cwnd.0 += c * w;
            self.cwnd.1 += w;
        }
        if let Some(v) = n.rttvar {
            self.rttvar.0 += v * w;
            self.rttvar.1 += w;
        }
        if n.retrans {
            self.retrans += w;
        }
        if let Some(e) = elapsed {
            self.elapsed.0 += e as f64 * w;
            self.elapsed.1 += w;
        }
        if let Some(d) = delivery {
            self.delivery.0 += d * w;
            self.delivery.1 += w;
        }
        add_lat_budgeted(&mut self.hists, &n.lat, &[0, 1, 2, 3, 4], w);
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        hist_bufs: &mut [Vec<u8>; 5],
    ) {
        for (h, buf) in self.hists.iter().zip(hist_bufs.iter_mut()) {
            buf.clear();
            h.encode_into(buf);
        }
        let mut row: RowBuf<'_, 40> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S("filtered_rollups")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::CacheStateV2Requests, V::F(self.requests)),
            (C::Count, V::F(self.requests)),
            (C::Errors, V::F(self.errors)),
            (C::Status5xx, V::F(self.s5)),
            (C::CacheHits, V::F(self.cache_hits)),
            (C::HitRequests, V::F(self.hit_requests)),
            (C::MissRequests, V::F(self.miss_requests)),
            (C::PassRequests, V::F(self.pass_requests)),
            (C::ErrorRequests, V::F(self.error_requests)),
            (C::RespBytesSum, V::F(self.bytes)),
            (C::LatUsSum, V::F(self.lat.0)),
            (C::LatUsCount, V::F(self.lat.1)),
            (C::Ost5xxCount, V::F(self.ost5)),
            (C::OstTotalCount, V::F(self.ost)),
            (C::RttSum, V::F(self.rtt.0)),
            (C::RttCount, V::F(self.rtt.1)),
            (C::PlossSum, V::F(self.ploss.0)),
            (C::PlossCount, V::F(self.ploss.1)),
            (C::CwndSum, V::F(self.cwnd.0)),
            (C::CwndCount, V::F(self.cwnd.1)),
            (C::RttvarSum, V::F(self.rttvar.0)),
            (C::RttvarCount, V::F(self.rttvar.1)),
            (C::RetransCount, V::F(self.retrans)),
            (C::ElapsedSum, V::F(self.elapsed.0)),
            (C::ElapsedCount, V::F(self.elapsed.1)),
            (C::DeliveryRateSum, V::F(self.delivery.0)),
            (C::DeliveryRateCount, V::F(self.delivery.1)),
        ]);
        push_hist_bufs(&mut row, &HIST_COLS, hist_bufs.as_slice());
        out.push(row.as_slice());
    }
}

#[derive(Default)]
pub(super) struct Series<'a> {
    pub(super) requests: f64,
    pub(super) s5: f64,
    pub(super) bytes: f64,
    pub(super) rtt: (f64, f64),
    pub(super) ploss: (f64, f64),
    pub(super) label: Option<&'a str>,
    pub(super) hists: [BudgetedHist; 5],
}

impl<'a> Series<'a> {
    pub(super) fn add(&mut self, n: &Net<'a>, label: bool, w: f64) {
        self.requests += w;
        if n.s5 {
            self.s5 += w;
        }
        self.bytes += n.bytes as f64 * w;
        if let Some(r) = n.rtt {
            self.rtt.0 += r as f64 * w;
            self.rtt.1 += w;
        }
        if let Some(p) = n.ploss {
            self.ploss.0 += p * w;
            self.ploss.1 += w;
        }
        if label {
            self.label = min_opt(self.label, n.as_name);
        }
        add_lat_budgeted(&mut self.hists, &n.lat, &[0, 1, 2, 3, 4], w);
    }
}

#[derive(Default)]
pub(super) struct Asset {
    pub(super) requests: f64,
    pub(super) bytes: f64,
    pub(super) ttfb_ms: f64,
    pub(super) origin_ms: f64,
    pub(super) origin_requests: f64,
}

#[derive(Default)]
pub(super) struct AssetUrl {
    pub(super) large_requests: f64,
    pub(super) large_bytes: f64,
    pub(super) large_status: Option<i64>,
    pub(super) low_requests: f64,
    pub(super) low_ttl: f64,
}

/// A `transport` connection row: counts and retransmission counters without an RTT histogram.
#[derive(Default)]
pub(super) struct TransportBase {
    pub(super) requests: f64,
    pub(super) bytes: f64,
    pub(super) ploss: (f64, f64),
    pub(super) delivery: (f64, f64),
    pub(super) retrans: f64,
    pub(super) retrans_samples: f64,
}

impl TransportBase {
    pub(super) fn add_retrans(&mut self, retrans: Option<f64>, w: f64) {
        self.requests += w;
        if retrans.is_some_and(|v| v > 0.0) {
            self.retrans += w;
        }
        if retrans.is_some() {
            self.retrans_samples += w;
        }
    }

    fn add_full(
        &mut self,
        bytes: i64,
        ploss: Option<f64>,
        rate: Option<f64>,
        retrans: Option<f64>,
        w: f64,
    ) {
        self.bytes += bytes as f64 * w;
        if let Some(p) = ploss {
            self.ploss.0 += p * w;
            self.ploss.1 += w;
        }
        if let Some(r) = rate {
            self.delivery.0 += r * w;
            self.delivery.1 += w;
        }
        self.add_retrans(retrans, w);
    }

    pub(super) fn push(&self, out: &mut Out, bucket: i64, field: &str, value: &str) {
        let mut row: RowBuf<'_, 16> = RowBuf::new();
        self.push_header(&mut row, bucket, field, value);
        out.push(row.as_slice());
    }

    fn push_header<'b>(
        &self,
        row: &mut RowBuf<'b, 16>,
        bucket: i64,
        field: &'b str,
        value: &'b str,
    ) {
        row.extend_from_slice(&[
            (C::Bundle, V::S("transport")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::RespBytesSum, V::F(self.bytes)),
            (C::PlossSum, V::F(self.ploss.0)),
            (C::PlossCount, V::F(self.ploss.1)),
            (C::DeliveryRateSum, V::F(self.delivery.0)),
            (C::DeliveryRateCount, V::F(self.delivery.1)),
            (C::RetransCount, V::F(self.retrans)),
            (C::Count, V::F(self.retrans_samples)),
        ]);
    }
}

/// A `transport` row: /network transport's sums and RTT histogram over every row.
#[derive(Default)]
pub(super) struct Transport {
    pub(super) base: TransportBase,
    pub(super) rtt: BudgetedHist,
}

impl Transport {
    pub(super) fn add(
        &mut self,
        bytes: i64,
        rtt: Option<(i64, i16)>,
        ploss: Option<f64>,
        rate: Option<f64>,
        retrans: Option<f64>,
        w: f64,
    ) {
        self.base.add_full(bytes, ploss, rate, retrans, w);
        if let Some((v, slot)) = rtt {
            self.rtt.add_slot_weight(v, slot, w);
        }
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        rtt_buf: &mut Vec<u8>,
    ) {
        rtt_buf.clear();
        let has_rtt = self.rtt.encode_into(rtt_buf);
        let mut row: RowBuf<'_, 16> = RowBuf::new();
        self.base.push_header(&mut row, bucket, field, value);
        if has_rtt {
            row.push(C::RttHist, V::Bin(rtt_buf.as_slice()));
        }
        out.push(row.as_slice());
    }
}

/// A `series5` `city` cell: the /network map's requests, 5xx, loss, coordinates, CBSA code
/// and RTT per bucket and `[COALESCE(geo_country, country), COALESCE(geo_city, city)]`.
#[derive(Default)]
pub(super) struct MapCell {
    pub(super) requests: f64,
    pub(super) s5: f64,
    pub(super) ploss: (f64, f64),
    pub(super) geo: (f64, f64, f64),
    pub(super) metro: Option<i64>,
    pub(super) rtt: BudgetedHist,
}

impl MapCell {
    pub(super) fn add(&mut self, n: &Net<'_>, w: f64) {
        self.requests += w;
        if n.s5 {
            self.s5 += w;
        }
        if let Some(p) = n.ploss {
            self.ploss.0 += p * w;
            self.ploss.1 += w;
        }
        if let Some((la, lo)) = n.geo {
            self.geo.0 += la * w;
            self.geo.1 += lo * w;
            self.geo.2 += w;
        }
        self.metro = min_opt(self.metro, n.metro);
        if let Some((v, slot)) = n.lat[2] {
            self.rtt.add_slot_weight(v, slot, w);
        }
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        rtt_buf: &mut Vec<u8>,
    ) {
        rtt_buf.clear();
        let has_rtt = self.rtt.encode_into(rtt_buf);
        let mut metro_buf = [0u8; 24];
        let metro = match self.metro {
            Some(m) => V::S(fmt_i64_ascii(m, &mut metro_buf)),
            None => V::Null,
        };
        let mut row: RowBuf<'_, 16> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S("series5")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::CacheStateV2Requests, V::F(self.requests)),
            (C::Status5xx, V::F(self.s5)),
            (C::PlossSum, V::F(self.ploss.0)),
            (C::PlossCount, V::F(self.ploss.1)),
            (C::LatSum, V::F(self.geo.0)),
            (C::LonSum, V::F(self.geo.1)),
            (C::GeoCount, V::F(self.geo.2)),
            (C::Label, metro),
        ]);
        if has_rtt {
            row.push(C::RttHist, V::Bin(rtt_buf.as_slice()));
        }
        out.push(row.as_slice());
    }
}

/// A `quality` row: /network quality's sums the other rows lack. `overall` counts every row and
/// its throughput; `region` requests and RTT per `[country, region]`; `asn` the client-only loss
/// and RTT variance, over rows that carry either.
#[derive(Default)]
pub(super) struct Quality {
    pub(super) requests: f64,
    pub(super) rtt: (f64, f64),
    pub(super) rttvar: (f64, f64),
    pub(super) ploss: (f64, f64),
    pub(super) throughput: (f64, f64),
}

impl Quality {
    pub(super) fn push(&self, out: &mut Out, bucket: i64, field: &str, value: &str) {
        out.push(&[
            (C::Bundle, V::S("quality")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::RttSum, V::F(self.rtt.0)),
            (C::RttCount, V::F(self.rtt.1)),
            (C::RttvarSum, V::F(self.rttvar.0)),
            (C::RttvarCount, V::F(self.rttvar.1)),
            (C::PlossSum, V::F(self.ploss.0)),
            (C::PlossCount, V::F(self.ploss.1)),
            (C::ThroughputSum, V::F(self.throughput.0)),
            (C::ThroughputCount, V::F(self.throughput.1)),
        ]);
    }
}

/// One row's /origin values, over rows with an origin latency (`COALESCE(ottfb, ttfb * 1e6)`).
pub(super) struct OriginRow {
    pub(super) lat: (i64, i16),
    pub(super) miss: bool,
    pub(super) pass: bool,
    pub(super) ost: Option<i64>,
    pub(super) ottlb: Option<i64>,
    pub(super) overhead: Option<i64>,
    pub(super) obytes: Option<i64>,
}

/// A slim `origin` row: requests and latency per path leg (`edge`) or POP (`pop`).
#[derive(Default)]
pub(super) struct OriginSlim {
    pub(super) requests: f64,
    pub(super) lat: BudgetedHist,
}

impl OriginSlim {
    pub(super) fn add(&mut self, o: &OriginRow, w: f64) {
        self.requests += w;
        self.lat.add_slot_weight(o.lat.0, o.lat.1, w);
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        lat_buf: &mut Vec<u8>,
    ) {
        self.push_for_bundle(out, "origin", bucket, field, value, lat_buf);
    }

    pub(super) fn push_for_bundle(
        &self,
        out: &mut Out,
        bundle: &str,
        bucket: i64,
        field: &str,
        value: &str,
        lat_buf: &mut Vec<u8>,
    ) {
        lat_buf.clear();
        let has_lat = self.lat.encode_into(lat_buf);
        let mut row: RowBuf<'_, 16> = RowBuf::new();
        self.push_header(&mut row, bundle, bucket, field, value);
        if has_lat {
            row.push(C::TtfbHist, V::Bin(lat_buf.as_slice()));
        }
        out.push(row.as_slice());
    }

    fn push_header<'b>(
        &self,
        row: &mut RowBuf<'b, 16>,
        bundle: &'b str,
        bucket: i64,
        field: &'b str,
        value: &'b str,
    ) {
        row.extend_from_slice(&[
            (C::Bundle, V::S(bundle)),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::CacheStateV2Requests, V::F(self.requests)),
        ]);
    }
}

/// A full `origin` row: the /origin summary's counts and histograms (`overall`).
#[derive(Default)]
pub(super) struct Origin {
    pub(super) base: OriginSlim,
    pub(super) miss: f64,
    pub(super) pass: f64,
    pub(super) ost5: f64,
    pub(super) ost: f64,
    pub(super) ottlb: BudgetedHist,
    pub(super) overhead: BudgetedHist,
    pub(super) obytes: BudgetedHist,
}

impl Origin {
    #[cfg(test)]
    pub(super) fn add(&mut self, o: &OriginRow) {
        self.add_with_ottlb_slot(o, None, 1.0);
    }

    pub(super) fn add_with_ottlb_slot(&mut self, o: &OriginRow, ottlb_slot: Option<i16>, w: f64) {
        self.base.add(o, w);
        if o.miss {
            self.miss += w;
        }
        if o.pass {
            self.pass += w;
        }
        if let Some(s) = o.ost {
            self.ost += w;
            if (500..600).contains(&s) {
                self.ost5 += w;
            }
        }
        if let Some(v) = o.ottlb {
            if let Some(s) = ottlb_slot {
                self.ottlb.add_slot_weight(v, s, w);
            } else {
                self.ottlb.add_weight(v, w);
            }
        }
        for (h, v) in [
            (&mut self.overhead, o.overhead),
            (&mut self.obytes, o.obytes),
        ] {
            if let Some(v) = v {
                h.add_weight(v, w);
            }
        }
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        hist_bufs: &mut [Vec<u8>; 4],
    ) {
        self.push_for_bundle(out, "origin", bucket, field, value, hist_bufs);
    }

    pub(super) fn push_for_bundle(
        &self,
        out: &mut Out,
        bundle: &str,
        bucket: i64,
        field: &str,
        value: &str,
        hist_bufs: &mut [Vec<u8>; 4],
    ) {
        for (h, buf) in [&self.base.lat, &self.ottlb, &self.overhead, &self.obytes]
            .into_iter()
            .zip(hist_bufs.iter_mut())
        {
            buf.clear();
            h.encode_into(buf);
        }
        let mut row: RowBuf<'_, 16> = RowBuf::new();
        self.base
            .push_header(&mut row, bundle, bucket, field, value);
        row.extend_from_slice(&[
            (C::MissRequests, V::F(self.miss)),
            (C::PassRequests, V::F(self.pass)),
            (C::Ost5xxCount, V::F(self.ost5)),
            (C::OstTotalCount, V::F(self.ost)),
        ]);
        push_hist_bufs(
            &mut row,
            &[C::TtfbHist, C::OttlbHist, C::OverheadHist, C::ObytesHist],
            hist_bufs.as_slice(),
        );
        out.push(row.as_slice());
    }
}

/// A `filtered_origin` `status:oip` row: pre-filtered to `oip != "" && oip != "-" && ost.is_some()`.
#[derive(Default)]
pub(super) struct FilteredOriginIp {
    pub(super) requests: f64,
    pub(super) ost5: f64,
    pub(super) ost: f64,
    lat: BudgetedHist,
}

impl FilteredOriginIp {
    pub(super) fn add(&mut self, ost: i64, origin_lat: Option<(i64, i16)>, w: f64) {
        self.requests += w;
        self.ost += w;
        if (500..600).contains(&ost) {
            self.ost5 += w;
        }
        if let Some((v, slot)) = origin_lat {
            self.lat.add_slot_weight(v, slot, w);
        }
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        lat_buf: &mut Vec<u8>,
    ) {
        lat_buf.clear();
        let has_lat = self.lat.encode_into(lat_buf);
        let mut row: RowBuf<'_, 12> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S("filtered_origin")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::CacheStateV2Requests, V::F(self.requests)),
            (C::Ost5xxCount, V::F(self.ost5)),
            (C::OstTotalCount, V::F(self.ost)),
        ]);
        if has_lat {
            row.push(C::TtfbHist, V::Bin(lat_buf.as_slice()));
        }
        out.push(row.as_slice());
    }
}

/// A `filtered_origin_series` `status:overall` row.
#[derive(Default)]
pub(super) struct FilteredOriginSeriesAgg {
    pub(super) requests: f64,
    pub(super) miss: f64,
    lat: BudgetedHist,
}

impl FilteredOriginSeriesAgg {
    pub(super) fn add(&mut self, origin_lat: (i64, i16), miss: bool, w: f64) {
        self.requests += w;
        if miss {
            self.miss += w;
        }
        self.lat.add_slot_weight(origin_lat.0, origin_lat.1, w);
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        lat_buf: &mut Vec<u8>,
    ) {
        lat_buf.clear();
        let has_lat = self.lat.encode_into(lat_buf);
        let mut row: RowBuf<'_, 12> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S("filtered_origin_series")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::CacheStateV2Requests, V::F(self.requests)),
            (C::MissRequests, V::F(self.miss)),
        ]);
        if has_lat {
            row.push(C::TtfbHist, V::Bin(lat_buf.as_slice()));
        }
        out.push(row.as_slice());
    }
}

/// A `urls` row without origin latency: per ASN, tracking elapsed time for /performance's
/// rankings.
#[derive(Default)]
pub(super) struct ElapsedAgg {
    pub(super) requests: f64,
    pub(super) elapsed: BudgetedHist,
    pub(super) elapsed_sum: f64,
}

impl ElapsedAgg {
    pub(super) fn add(&mut self, elapsed: Option<(i64, i16)>, w: f64) {
        self.requests += w;
        if let Some((v, slot)) = elapsed {
            self.elapsed.add_slot_weight(v, slot, w);
            self.elapsed_sum += v as f64 * w;
        }
    }

    pub(super) fn merge(&mut self, other: &ElapsedAgg) {
        self.requests += other.requests;
        self.elapsed.merge(&other.elapsed);
        self.elapsed_sum += other.elapsed_sum;
    }

    fn metrics(&self, t_max: i64) -> (f64, i64, i64, i64) {
        let e_max = if self.elapsed.is_empty() {
            0
        } else {
            self.elapsed.max()
        };
        let e_cnt = self.elapsed.count_f64();
        let e_avg = if e_cnt == 0.0 {
            0
        } else {
            (self.elapsed_sum / e_cnt) as i64
        };
        (self.requests, e_max, e_avg, t_max)
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        elapsed_buf: &mut Vec<u8>,
    ) {
        self.push_for_bundle(out, "urls", bucket, field, value, elapsed_buf);
    }

    pub(super) fn push_for_bundle(
        &self,
        out: &mut Out,
        bundle: &str,
        bucket: i64,
        field: &str,
        value: &str,
        elapsed_buf: &mut Vec<u8>,
    ) {
        elapsed_buf.clear();
        let has_elapsed = self.elapsed.encode_into(elapsed_buf);
        let mut row: RowBuf<'_, 12> = RowBuf::new();
        self.push_header_for_bundle(&mut row, bundle, bucket, field, value);
        if has_elapsed {
            row.push(C::ElapsedHist, V::Bin(elapsed_buf.as_slice()));
        }
        out.push(row.as_slice());
    }

    fn push_header<'b>(
        &self,
        row: &mut RowBuf<'b, 12>,
        bucket: i64,
        field: &'b str,
        value: &'b str,
    ) {
        self.push_header_for_bundle(row, "urls", bucket, field, value);
    }

    fn push_header_for_bundle<'b>(
        &self,
        row: &mut RowBuf<'b, 12>,
        bundle: &'b str,
        bucket: i64,
        field: &'b str,
        value: &'b str,
    ) {
        row.extend_from_slice(&[
            (C::Bundle, V::S(bundle)),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::CacheStateV2Requests, V::F(self.requests)),
            (C::ElapsedSum, V::F(self.elapsed_sum)),
            (C::ElapsedCount, V::F(self.elapsed.count_f64())),
        ]);
    }
}

/// A `filtered_perf` or `filtered_perf_series` `status:waterfall` row.
#[derive(Default)]
pub(super) struct FilteredPerfWaterfall {
    pub(super) count: f64,
    pub(super) first_byte: f64,
    pub(super) last_byte: f64,
    pub(super) edge_processing: f64,
    pub(super) origin_wait: f64,
    pub(super) origin_download: f64,
    pub(super) client_download: f64,
}

impl FilteredPerfWaterfall {
    pub(super) fn add(
        &mut self,
        ttfb_s: f64,
        elapsed_us: i64,
        ottfb_us: Option<i64>,
        ottlb_us: Option<i64>,
        no_origin: bool,
        w: f64,
    ) {
        let ottfb_ms = ottfb_us
            .filter(|&v| v >= 0)
            .map(|v| v as f64 / 1000.0)
            .or(if no_origin { Some(0.0) } else { None });
        let ottlb_ms = if no_origin && ottfb_us.is_none() {
            Some(0.0)
        } else {
            ottfb_ms.and_then(|_| ottlb_us.filter(|&v| v >= 0).map(|v| v as f64 / 1000.0))
        };
        let ttfb_ms = ttfb_s * 1000.0;
        self.count += w;
        if let Some(first) = ottfb_ms {
            self.first_byte += w;
            self.edge_processing += (ttfb_ms - first).max(0.0) * w;
            self.origin_wait += first * w;
            if let Some(last) = ottlb_ms {
                self.last_byte += w;
                self.origin_download += (last - first).max(0.0) * w;
                self.client_download +=
                    (elapsed_us as f64 / 1000.0 - last.max(ttfb_ms)).max(0.0) * w;
            }
        }
    }

    pub(super) fn push(&self, out: &mut Out, bundle: &str, bucket: i64, field: &str, value: &str) {
        out.push(&[
            (C::Bundle, V::S(bundle)),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.count)),
            (C::CacheStateV2Requests, V::F(self.count)),
            (C::WaterfallCount, V::F(self.count)),
            (C::WaterfallFirstByteCount, V::F(self.first_byte)),
            (C::WaterfallLastByteCount, V::F(self.last_byte)),
            (C::EdgeProcessingSum, V::F(self.edge_processing)),
            (C::OriginWaitSum, V::F(self.origin_wait)),
            (C::OriginDownloadSum, V::F(self.origin_download)),
            (C::ClientDownloadSum, V::F(self.client_download)),
        ]);
    }
}

/// A `urls` row: per URL, tracking origin latency for /origin's slow URLs and elapsed time for
/// /performance's rankings.
#[derive(Default)]
pub(super) struct UrlAgg {
    pub(super) base: ElapsedAgg,
    pub(super) lat: BudgetedHist,
}

impl UrlAgg {
    pub(super) fn add(&mut self, lat: Option<(i64, i16)>, elapsed: Option<(i64, i16)>, w: f64) {
        if let Some((v, slot)) = lat {
            self.lat.add_slot_weight(v, slot, w);
        }
        self.base.add(elapsed, w);
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        hist_bufs: &mut [Vec<u8>; 2],
    ) {
        for (h, buf) in [&self.lat, &self.base.elapsed]
            .into_iter()
            .zip(hist_bufs.iter_mut())
        {
            buf.clear();
            h.encode_into(buf);
        }
        let mut row: RowBuf<'_, 12> = RowBuf::new();
        self.base.push_header(&mut row, bucket, field, value);
        push_hist_bufs(
            &mut row,
            &[C::TtfbHist, C::ElapsedHist],
            hist_bufs.as_slice(),
        );
        out.push(row.as_slice());
    }
}

/// A `series5` or `series1` `origin` row per path leg: origin latency and OTTLB for /origin's
/// series.
#[derive(Default)]
pub(super) struct OriginSeries {
    pub(super) requests: f64,
    pub(super) miss: f64,
    pub(super) lat: BudgetedHist,
    pub(super) ottlb: BudgetedHist,
}

/// `requests` per value of one untimed field, cut to the `keep` with the most: `(total,
/// truncated)` and the kept values in order.
pub(super) fn top_untimed<'a, T>(
    map: FastMap<Cow<'a, str>, T>,
    requests: impl Fn(&T) -> f64,
    keep: usize,
) -> (Vec<(Cow<'a, str>, T)>, f64, bool) {
    let total = map.values().map(&requests).sum();
    let truncated = map.len() > keep;
    let mut ranked: Vec<(Cow<'a, str>, T)> = map.into_iter().collect();
    rank(
        &mut ranked,
        |a, b| cmp_f64_desc(requests(&a.1), requests(&b.1)).then_with(|| a.0.cmp(&b.0)),
        keep,
    );
    (ranked, total, truncated)
}

fn top_urls_by<'a, T>(
    map: FastMap<Cow<'a, str>, T>,
    keep: usize,
    min_requests: f64,
    requests_of: impl Fn(&T) -> f64,
    metrics_of: impl Fn(&T) -> (f64, i64, i64, i64),
) -> (Vec<(Cow<'a, str>, T)>, f64, bool) {
    let total = map.values().map(&requests_of).sum();
    let truncated = map.len() > keep;
    let mut items: Vec<(Cow<'a, str>, T)> = map.into_iter().collect();
    if items.len() <= keep {
        items.sort_by(|a, b| {
            cmp_f64_desc(requests_of(&a.1), requests_of(&b.1)).then_with(|| a.0.cmp(&b.0))
        });
        return (items, total, false);
    }
    let metrics: Vec<(f64, i64, i64, i64)> = items.iter().map(|(_, u)| metrics_of(u)).collect();
    let mut selected = vec![false; items.len()];
    let mut order: Vec<usize> = (0..items.len()).collect();
    let reserve = SLOW_URL_RESERVE.min(keep);
    let eligible_reserve = reserve / 2;
    let unconditional_reserve = reserve - eligible_reserve;
    for cmp_kind in 0..3 {
        for (eligible_only, limit) in [(true, eligible_reserve), (false, unconditional_reserve)] {
            let cmp = |&i: &usize, &j: &usize| -> std::cmp::Ordering {
                let a = metrics[i];
                let b = metrics[j];
                let a_elig = if eligible_only {
                    a.0 > min_requests
                } else if cmp_kind < 2 {
                    a.1 > 0
                } else {
                    a.3 > 0
                };
                let b_elig = if eligible_only {
                    b.0 > min_requests
                } else if cmp_kind < 2 {
                    b.1 > 0
                } else {
                    b.3 > 0
                };
                let ord = match cmp_kind {
                    0 => b.1.cmp(&a.1).then_with(|| b.2.cmp(&a.2)),
                    1 => b.2.cmp(&a.2).then_with(|| b.1.cmp(&a.1)),
                    _ => b.3.cmp(&a.3).then_with(|| b.1.cmp(&a.1)),
                };
                b_elig
                    .cmp(&a_elig)
                    .then(ord)
                    .then_with(|| cmp_f64_desc(a.0, b.0))
                    .then_with(|| items[i].0.cmp(&items[j].0))
            };
            if limit > 0 && limit < order.len() {
                order.select_nth_unstable_by(limit - 1, cmp);
            }
            for &idx in order.iter().take(limit) {
                selected[idx] = true;
            }
        }
    }
    let already_selected = selected.iter().filter(|&&s| s).count();
    let remaining_quota = keep.saturating_sub(already_selected);
    if remaining_quota > 0 {
        let mut unselected: Vec<usize> = (0..items.len()).filter(|&i| !selected[i]).collect();
        let cmp = |&i: &usize, &j: &usize| {
            let a = metrics[i];
            let b = metrics[j];
            cmp_f64_desc(a.0, b.0)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| b.3.cmp(&a.3))
                .then_with(|| items[i].0.cmp(&items[j].0))
        };
        if remaining_quota < unselected.len() {
            unselected.select_nth_unstable_by(remaining_quota - 1, cmp);
        }
        for &idx in unselected.iter().take(remaining_quota) {
            selected[idx] = true;
        }
    }
    let mut kept: Vec<(Cow<'a, str>, T)> = items
        .into_iter()
        .zip(selected)
        .filter_map(|(item, keep)| keep.then_some(item))
        .collect();
    kept.sort_by(|a, b| {
        cmp_f64_desc(requests_of(&a.1), requests_of(&b.1)).then_with(|| a.0.cmp(&b.0))
    });
    (kept, total, truncated)
}

/// Retains `urls/url` entries across the union of slowest (`elapsed` max, `elapsed` avg, `ttfb`
/// max) reserves and highest-request entries so high-latency long-tail URLs are not evicted. Slow
/// reserves prioritize entries meeting `requests > min_requests` so low-volume spikes do not crowd
/// out entries eligible for Slowest URLs.
pub(super) fn top_urls<'a>(
    map: FastMap<Cow<'a, str>, UrlAgg>,
    keep: usize,
    min_requests: f64,
) -> (Vec<(Cow<'a, str>, UrlAgg)>, f64, bool) {
    top_urls_by(
        map,
        keep,
        min_requests,
        |u| u.base.requests,
        |u| {
            let t_max = if u.lat.is_empty() { 0 } else { u.lat.max() };
            u.base.metrics(t_max)
        },
    )
}

/// Retains `urls/asn` entries with the same reserve and sort logic as [`top_urls`] without a TTFB
/// histogram.
pub(super) fn top_elapsed<'a>(
    map: FastMap<Cow<'a, str>, ElapsedAgg>,
    keep: usize,
    min_requests: f64,
) -> (Vec<(Cow<'a, str>, ElapsedAgg)>, f64, bool) {
    top_urls_by(map, keep, min_requests, |u| u.requests, |u| u.metrics(0))
}

/// `true`, `false` or '' (null): the /origin path leg.
pub(super) fn leg(edge: Option<bool>) -> &'static str {
    match edge {
        Some(true) => "true",
        Some(false) => "false",
        None => "",
    }
}

/// A `dims` key: a card-style value, or a `city` within its country.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum DimKey<'a> {
    K(Key<'a>),
    City(&'a str, &'a str),
}

impl<'a> DimKey<'a> {
    pub(super) fn render(&self) -> Cow<'a, str> {
        match self {
            Self::K(k) => k.render(),
            Self::City(country, city) => {
                Cow::Owned(serde_json::to_string(&[country, city]).expect("strings serialize"))
            }
        }
    }
}

pub(super) fn ends_with_ci(s: &str, suffix: &str) -> bool {
    s.len() >= suffix.len()
        && s.as_bytes()[s.len() - suffix.len()..].eq_ignore_ascii_case(suffix.as_bytes())
}

pub(super) fn contains_ci(s: &str, needle: &str) -> bool {
    s.as_bytes()
        .windows(needle.len())
        .any(|w| w.eq_ignore_ascii_case(needle.as_bytes()))
}

pub(super) fn starts_with_ci(s: &str, prefix: &str) -> bool {
    s.len() >= prefix.len() && s.as_bytes()[..prefix.len()].eq_ignore_ascii_case(prefix.as_bytes())
}

/// `assets.ts` `DERIVED_ASSET_CTE`'s `derived_asset_type`.
pub(super) fn asset_type<'a>(
    declared: Option<&'a str>,
    content_type: Option<&str>,
    url: Option<&str>,
) -> &'a str {
    if let Some(t) = declared {
        return t;
    }
    let ct = content_type.unwrap_or("");
    let url = url.unwrap_or("");
    if ct == "js" || contains_ci(ct, "javascript") || ends_with_ci(url, ".js") {
        "JavaScript"
    } else if ct == "css" || contains_ci(ct, "text/css") || ends_with_ci(url, ".css") {
        "CSS"
    } else if ct == "image" || starts_with_ci(ct, "image/") {
        "Image"
    } else if ct == "font" || starts_with_ci(ct, "font/") || contains_ci(url, ".woff") {
        "Font"
    } else if ct == "video"
        || ct == "audio"
        || starts_with_ci(ct, "video/")
        || starts_with_ci(ct, "audio/")
    {
        "Media"
    } else if ct == "json" || contains_ci(ct, "application/json") {
        "JSON"
    } else if ct == "html" || contains_ci(ct, "text/html") {
        "HTML"
    } else {
        "Other"
    }
}

const SLICE_DENSE_THRESHOLD: usize = 8;
const MAX_DENSE_SLICES: usize = 64;

const _: () = assert!(PIVOT_FIELDS.len() == 1);
const _: () = assert!(PIVOT_K <= MAX_DENSE_SLICES);
// `Vec` is 24 bytes with no multi-variant niche on 64-bit rustc, so `Slices` stays 32 bytes
// with `One` added while keeping `Sparse(Vec<_>)` and `Dense(Vec<_>)` intact.
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<Slices>() == 32);
#[cfg(target_pointer_width = "32")]
const _: () = assert!(std::mem::size_of::<Slices>() <= 24);

pub(super) enum Slices {
    One(u16, f64),
    Sparse(Vec<(u16, f64)>),
    Dense(Vec<f64>),
}

impl Default for Slices {
    fn default() -> Self {
        Self::Sparse(Vec::new())
    }
}

pub(super) enum SlicesDrain<'a> {
    One(Option<(u16, f64)>),
    Sparse(std::vec::Drain<'a, (u16, f64)>),
    Dense(std::iter::Enumerate<std::vec::Drain<'a, f64>>),
}

impl Iterator for SlicesDrain<'_> {
    type Item = (u32, f64);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::One(pair) => pair.take().map(|(s, n)| (slice_id(0, s), n)),
            Self::Sparse(iter) => iter.next().map(|(s, n)| (slice_id(0, s), n)),
            Self::Dense(iter) => {
                for (s, n) in iter.by_ref() {
                    if n != 0.0 {
                        return Some((slice_id(0, s as u16), n));
                    }
                }
                None
            }
        }
    }
}

impl Slices {
    #[inline]
    pub(super) fn inc(&mut self, slot: u16, w: f64) {
        match self {
            Self::One(s0, n0) => {
                if *s0 == slot {
                    *n0 += w;
                } else {
                    *self = Self::Sparse(vec![(*s0, *n0), (slot, w)]);
                }
            }
            Self::Sparse(entries) => {
                if entries.is_empty() {
                    *self = Self::One(slot, w);
                    return;
                }
                if let Some((_, n)) = entries.iter_mut().find(|(s, _)| *s == slot) {
                    *n += w;
                    return;
                }
                let idx = usize::from(slot);
                if entries.len() >= SLICE_DENSE_THRESHOLD
                    && idx < MAX_DENSE_SLICES
                    && entries
                        .iter()
                        .all(|&(s, _)| usize::from(s) < MAX_DENSE_SLICES)
                {
                    let max_idx = entries
                        .iter()
                        .map(|&(s, _)| usize::from(s))
                        .fold(idx, usize::max);
                    let len = (max_idx + 1).next_power_of_two().min(MAX_DENSE_SLICES);
                    let mut counts = vec![0.0; len];
                    for &(s, n) in entries.iter() {
                        counts[usize::from(s)] = n;
                    }
                    counts[idx] = w;
                    *self = Self::Dense(counts);
                } else {
                    entries.push((slot, w));
                }
            }
            Self::Dense(counts) => {
                let idx = usize::from(slot);
                if idx >= MAX_DENSE_SLICES {
                    let mut sparse: Vec<(u16, f64)> = counts
                        .iter()
                        .enumerate()
                        .filter_map(|(i, &n)| (n != 0.0).then_some((i as u16, n)))
                        .collect();
                    sparse.push((slot, w));
                    *self = Self::Sparse(sparse);
                    return;
                }
                if idx >= counts.len() {
                    let len = (idx + 1).next_power_of_two().min(MAX_DENSE_SLICES);
                    counts.resize(len, 0.0);
                }
                counts[idx] += w;
            }
        }
    }

    #[inline]
    pub(super) fn drain(&mut self, _: std::ops::RangeFull) -> SlicesDrain<'_> {
        match self {
            Self::One(s, n) => {
                let pair = (*s, *n);
                *self = Self::default();
                SlicesDrain::One(Some(pair))
            }
            Self::Sparse(entries) => SlicesDrain::Sparse(entries.drain(..)),
            Self::Dense(counts) => SlicesDrain::Dense(counts.drain(..).enumerate()),
        }
    }
}

#[derive(Default)]
pub(super) struct FieldAgg {
    pub(super) count: f64,
    pub(super) ip_rows: f64,
    pub(super) ips: Vec<u32>,
    /// Counts per pivot slice, keyed by [`slice_id`]: one hash lookup counts a key for the field
    /// and for its slices.
    pub(super) slices: Slices,
}

pub(super) fn slice_id(pivot: usize, slot: u16) -> u32 {
    ((pivot as u32) << 16) | u32::from(slot)
}

#[cfg(test)]
pub(super) type RowSlots = [u16; PIVOT_FIELDS.len()];

#[cfg(test)]
#[inline]
pub(super) fn count_key<'a>(
    aggs: &mut FastMap<Key<'a>, FieldAgg>,
    key: Key<'a>,
    ip_id: u32,
    slots: &RowSlots,
) {
    let agg = aggs.entry(key).or_default();
    agg.count += 1.0;
    let slot = slots[0];
    if slot != NO_SLICE {
        agg.slices.inc(slot, 1.0);
    }
    if ip_id != NO_IP {
        agg.ip_rows += 1.0;
        if agg.ips.last() != Some(&ip_id) {
            agg.ips.push(ip_id);
        }
    }
}

pub(super) fn sketch_ids(ids: &mut Vec<u32>, entries: &[u32]) -> (Hll, u64) {
    ids.sort_unstable();
    ids.dedup();
    let hll = Hll::from_entries(ids.iter().map(|&id| entries[id as usize]).collect());
    (hll, ids.len() as u64)
}

/// A `bot_ua` or `tls_fp` value: requests, response bytes and the requests with an IP (`bot_ua`)
/// or a proxy type (`tls_fp`).
#[derive(Default)]
pub(super) struct Tally {
    pub(super) requests: f64,
    pub(super) bytes: f64,
    pub(super) count: f64,
}

/// A `value` row: one value of a /fastly-value field on one UTC day.
#[derive(Default)]
pub(super) struct ValueAgg {
    pub(super) requests: f64,
    pub(super) bytes: (f64, f64),
    pub(super) elapsed: (f64, f64),
    pub(super) io: (f64, f64),
    pub(super) ratio: (f64, f64),
}

impl ValueAgg {
    pub(super) fn add_body(&mut self, body: Option<f64>, w: f64) {
        self.requests += w;
        if let Some(b) = body {
            self.bytes.0 += b * w;
            self.bytes.1 += w;
        }
    }

    pub(super) fn push(&self, out: &mut Out, day: i64, field: &str, value: &str) {
        let mut row: RowBuf<'_, 12> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S("value")),
            (C::Bucket, V::I(day)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::CacheStateV2Requests, V::F(self.requests)),
        ]);
        match field {
            "cache" => row.extend_from_slice(&[
                (C::RespBytesSum, V::F(self.bytes.0)),
                (C::Count, V::F(self.bytes.1)),
                (C::ElapsedSum, V::F(self.elapsed.0)),
                (C::ElapsedCount, V::F(self.elapsed.1)),
            ]),
            "io" => row.extend_from_slice(&[
                (C::RespBytesSum, V::F(self.bytes.0)),
                (C::Count, V::F(self.bytes.1)),
            ]),
            "io_both" => row.extend_from_slice(&[
                (C::IoInSum, V::F(self.io.0)),
                (C::IoOutSum, V::F(self.io.1)),
            ]),
            "io_pair" => row.extend_from_slice(&[
                (C::RatioSum, V::F(self.ratio.0)),
                (C::RatioCount, V::F(self.ratio.1)),
            ]),
            _ => {}
        }
        out.push(row.as_slice());
    }

    pub(super) fn push_filtered_value(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        with_metrics: bool,
    ) {
        let mut row: RowBuf<'_, 12> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S("filtered_value")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::CacheStateV2Requests, V::F(self.requests)),
        ]);
        if with_metrics {
            row.extend_from_slice(&[
                (C::RespBytesSum, V::F(self.bytes.0)),
                (C::Count, V::F(self.bytes.1)),
                (C::ElapsedSum, V::F(self.elapsed.0)),
                (C::ElapsedCount, V::F(self.elapsed.1)),
            ]);
        }
        out.push(row.as_slice());
    }
}

#[derive(Default)]
pub(super) struct FilteredNetBase<'a> {
    pub(super) requests: f64,
    pub(super) count: f64,
    pub(super) s5: f64,
    pub(super) hits: f64,
    pub(super) misses: f64,
    pub(super) bytes: f64,
    pub(super) rtt: (f64, f64),
    pub(super) ploss: (f64, f64),
    pub(super) cwnd: (f64, f64),
    pub(super) rttvar: (f64, f64),
    pub(super) retrans: f64,
    pub(super) delivery: (f64, f64),
    pub(super) throughput: (f64, f64),
    pub(super) label: Option<&'a str>,
}

impl<'a> FilteredNetBase<'a> {
    fn add_dim_base(&mut self, n: &Net<'a>, with_label: bool, w: f64) {
        self.requests += w;
        if n.s5 {
            self.s5 += w;
        }
        if n.cache.is_hit() {
            self.hits += w;
        }
        if n.cache.outcome == Outcome::Miss {
            self.misses += w;
        }
        self.bytes += n.bytes as f64 * w;
        if let Some(r) = n.rtt {
            self.rtt.0 += r as f64 * w;
            self.rtt.1 += w;
        }
        if let Some(p) = n.ploss {
            self.ploss.0 += p * w;
            self.ploss.1 += w;
        }
        if let Some(c) = n.cwnd {
            self.cwnd.0 += c * w;
            self.cwnd.1 += w;
        }
        if let Some(v) = n.rttvar {
            self.rttvar.0 += v * w;
            self.rttvar.1 += w;
        }
        if n.retrans {
            self.retrans += w;
        }
        if with_label {
            self.label = min_opt(self.label, n.as_name);
        }
    }

    pub(super) fn add_q_overall(&mut self, tp_elapsed: Option<f64>, body: Option<f64>, w: f64) {
        self.requests += w;
        if let Some(e) = tp_elapsed.filter(|e| *e > 0.0) {
            self.throughput.0 += (body.unwrap_or(0.0) * 8.0 / e) * w;
            self.throughput.1 += w;
        }
    }

    pub(super) fn add_q_region(&mut self, rtt: Option<i64>, w: f64) {
        self.requests += w;
        if let Some(r) = rtt {
            self.rtt.0 += r as f64 * w;
            self.rtt.1 += w;
        }
    }

    pub(super) fn add_q_asn(
        &mut self,
        client_ploss: Option<f64>,
        client_rttvar: Option<f64>,
        as_name: Option<&'a str>,
        w: f64,
    ) {
        self.requests += w;
        if let Some(p) = client_ploss {
            self.ploss.0 += p * w;
            self.ploss.1 += w;
        }
        if let Some(v) = client_rttvar {
            self.rttvar.0 += v * w;
            self.rttvar.1 += w;
        }
        self.label = min_opt(self.label, as_name);
    }

    fn add_transport_base(
        &mut self,
        bytes: i64,
        ploss: Option<f64>,
        rate: Option<f64>,
        retrans: Option<f64>,
        w: f64,
    ) {
        self.requests += w;
        self.bytes += bytes as f64 * w;
        if let Some(p) = ploss {
            self.ploss.0 += p * w;
            self.ploss.1 += w;
        }
        if let Some(r) = rate {
            self.delivery.0 += r * w;
            self.delivery.1 += w;
        }
        if retrans.is_some_and(|v| v > 0.0) {
            self.retrans += w;
        }
        if retrans.is_some() {
            self.count += w;
        }
    }

    pub(super) fn add_t_connection(&mut self, retrans: Option<f64>, w: f64) {
        self.add_transport_base(0, None, None, retrans, w);
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        hist_bufs: &mut [Vec<u8>; 2],
    ) {
        self.push_with_hists(out, bucket, field, value, [None, None], hist_bufs);
    }

    fn push_with_hists(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        hists: [Option<&BudgetedHist>; 2],
        hist_bufs: &mut [Vec<u8>; 2],
    ) {
        let [rtt_hist, ttfb_hist] = hists;
        let mut row: RowBuf<'_, 24> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S("filtered_net")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::CacheStateV2Requests, V::F(self.requests)),
        ]);
        match field {
            "status:country" | "status:asn" | "status:pop" | "status:proto" => {
                let has_rtt = if let Some(rtt) = rtt_hist {
                    hist_bufs[0].clear();
                    rtt.encode_into(&mut hist_bufs[0])
                } else {
                    false
                };
                let has_ttfb = if field == "status:pop" {
                    if let Some(ttfb) = ttfb_hist {
                        hist_bufs[1].clear();
                        ttfb.encode_into(&mut hist_bufs[1])
                    } else {
                        false
                    }
                } else {
                    false
                };
                row.extend_from_slice(&[
                    (C::Status5xx, V::F(self.s5)),
                    (C::CacheHits, V::F(self.hits)),
                    (C::MissRequests, V::F(self.misses)),
                    (C::RespBytesSum, V::F(self.bytes)),
                    (C::RttSum, V::F(self.rtt.0)),
                    (C::RttCount, V::F(self.rtt.1)),
                    (C::PlossSum, V::F(self.ploss.0)),
                    (C::PlossCount, V::F(self.ploss.1)),
                    (C::CwndSum, V::F(self.cwnd.0)),
                    (C::CwndCount, V::F(self.cwnd.1)),
                    (C::RttvarSum, V::F(self.rttvar.0)),
                    (C::RttvarCount, V::F(self.rttvar.1)),
                    (C::RetransCount, V::F(self.retrans)),
                ]);
                if field == "status:asn" {
                    row.push(C::Label, opt_s(self.label));
                }
                if has_rtt {
                    row.push(C::RttHist, V::Bin(hist_bufs[0].as_slice()));
                }
                if has_ttfb {
                    row.push(C::TtfbHist, V::Bin(hist_bufs[1].as_slice()));
                }
                out.push(row.as_slice());
                return;
            }
            "status:q_overall" => {
                row.extend_from_slice(&[
                    (C::ThroughputSum, V::F(self.throughput.0)),
                    (C::ThroughputCount, V::F(self.throughput.1)),
                ]);
            }
            "status:q_region" => {
                row.extend_from_slice(&[
                    (C::RttSum, V::F(self.rtt.0)),
                    (C::RttCount, V::F(self.rtt.1)),
                ]);
            }
            "status:q_asn" => {
                row.extend_from_slice(&[
                    (C::RttvarSum, V::F(self.rttvar.0)),
                    (C::RttvarCount, V::F(self.rttvar.1)),
                    (C::PlossSum, V::F(self.ploss.0)),
                    (C::PlossCount, V::F(self.ploss.1)),
                    (C::Label, opt_s(self.label)),
                ]);
            }
            "status:t_overall" | "status:t_proto" => {
                let has_rtt = if let Some(rtt) = rtt_hist {
                    hist_bufs[0].clear();
                    rtt.encode_into(&mut hist_bufs[0])
                } else {
                    false
                };
                row.extend_from_slice(&[
                    (C::RespBytesSum, V::F(self.bytes)),
                    (C::PlossSum, V::F(self.ploss.0)),
                    (C::PlossCount, V::F(self.ploss.1)),
                    (C::DeliveryRateSum, V::F(self.delivery.0)),
                    (C::DeliveryRateCount, V::F(self.delivery.1)),
                    (C::RetransCount, V::F(self.retrans)),
                    (C::Count, V::F(self.count)),
                ]);
                if has_rtt {
                    row.push(C::RttHist, V::Bin(hist_bufs[0].as_slice()));
                }
                out.push(row.as_slice());
                return;
            }
            "status:t_connection" => {
                row.extend_from_slice(&[
                    (C::RetransCount, V::F(self.retrans)),
                    (C::Count, V::F(self.count)),
                ]);
            }
            _ => {}
        }
        out.push(row.as_slice());
    }
}

#[derive(Default)]
pub(super) struct FilteredNetRtt<'a> {
    pub(super) base: FilteredNetBase<'a>,
    rtt_hist: BudgetedHist,
}

impl<'a> FilteredNetRtt<'a> {
    pub(super) fn add_dim(&mut self, n: &Net<'a>, with_label: bool, w: f64) {
        self.base.add_dim_base(n, with_label, w);
        if let Some((v, slot)) = n.lat[2] {
            self.rtt_hist.add_slot_weight(v, slot, w);
        }
    }

    pub(super) fn add_transport(
        &mut self,
        bytes: i64,
        rtt: Option<(i64, i16)>,
        ploss: Option<f64>,
        rate: Option<f64>,
        retrans: Option<f64>,
        w: f64,
    ) {
        self.base.add_transport_base(bytes, ploss, rate, retrans, w);
        if let Some((v, slot)) = rtt {
            self.rtt_hist.add_slot_weight(v, slot, w);
        }
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        hist_bufs: &mut [Vec<u8>; 2],
    ) {
        self.base.push_with_hists(
            out,
            bucket,
            field,
            value,
            [Some(&self.rtt_hist), None],
            hist_bufs,
        );
    }
}

#[derive(Default)]
pub(super) struct FilteredNetFull<'a> {
    pub(super) rtt: FilteredNetRtt<'a>,
    ttfb_hist: BudgetedHist,
}

impl<'a> FilteredNetFull<'a> {
    pub(super) fn add_dim(&mut self, n: &Net<'a>, w: f64) {
        self.rtt.add_dim(n, false, w);
        if let Some((v, slot)) = n.lat[0] {
            self.ttfb_hist.add_slot_weight(v, slot, w);
        }
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        hist_bufs: &mut [Vec<u8>; 2],
    ) {
        self.rtt.base.push_with_hists(
            out,
            bucket,
            field,
            value,
            [Some(&self.rtt.rtt_hist), Some(&self.ttfb_hist)],
            hist_bufs,
        );
    }
}

#[derive(Default)]
pub(super) struct FilteredNetSeriesAgg<'a> {
    pub(super) requests: f64,
    pub(super) s5: f64,
    pub(super) rtt: (f64, f64),
    pub(super) ploss: (f64, f64),
    pub(super) geo: Option<(f64, f64, f64)>,
    pub(super) label: Option<&'a str>,
    pub(super) metro: Option<i64>,
    rtt_hist: BudgetedHist,
}

impl<'a> FilteredNetSeriesAgg<'a> {
    pub(super) fn add_series(&mut self, n: &Net<'a>, with_label: bool, w: f64) {
        self.requests += w;
        if n.s5 {
            self.s5 += w;
        }
        if let Some(r) = n.rtt {
            self.rtt.0 += r as f64 * w;
            self.rtt.1 += w;
        }
        if let Some(p) = n.ploss {
            self.ploss.0 += p * w;
            self.ploss.1 += w;
        }
        if with_label {
            self.label = min_opt(self.label, n.as_name);
        }
        if let Some((v, slot)) = n.lat[2] {
            self.rtt_hist.add_slot_weight(v, slot, w);
        }
    }

    pub(super) fn add_map(&mut self, n: &Net<'a>, w: f64) {
        self.requests += w;
        if n.s5 {
            self.s5 += w;
        }
        if let Some(r) = n.rtt {
            self.rtt.0 += r as f64 * w;
            self.rtt.1 += w;
        }
        if let Some(p) = n.ploss {
            self.ploss.0 += p * w;
            self.ploss.1 += w;
        }
        let g = self.geo.get_or_insert((0.0, 0.0, 0.0));
        if let Some((la, lo)) = n.geo {
            g.0 += la * w;
            g.1 += lo * w;
            g.2 += w;
        }
        self.metro = min_opt(self.metro, n.metro);
        if let Some((v, slot)) = n.lat[2] {
            self.rtt_hist.add_slot_weight(v, slot, w);
        }
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        rtt_buf: &mut Vec<u8>,
    ) {
        rtt_buf.clear();
        let has_rtt = self.rtt_hist.encode_into(rtt_buf);
        let mut metro_buf = [0u8; 24];
        let mut row: RowBuf<'_, 20> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S("filtered_net_series")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::CacheStateV2Requests, V::F(self.requests)),
            (C::Status5xx, V::F(self.s5)),
            (C::RttSum, V::F(self.rtt.0)),
            (C::RttCount, V::F(self.rtt.1)),
            (C::PlossSum, V::F(self.ploss.0)),
            (C::PlossCount, V::F(self.ploss.1)),
        ]);
        match field {
            "status:asn" => row.push(C::Label, opt_s(self.label)),
            "status:city" | "status:metro_city" => {
                let (la, lo, n) = self.geo.unwrap_or((0.0, 0.0, 0.0));
                let metro = match self.metro {
                    Some(m) => V::S(fmt_i64_ascii(m, &mut metro_buf)),
                    None => V::Null,
                };
                row.extend_from_slice(&[
                    (C::LatSum, V::F(la)),
                    (C::LonSum, V::F(lo)),
                    (C::GeoCount, V::F(n)),
                    (C::Label, metro),
                ]);
            }
            _ => {}
        }
        if has_rtt {
            row.push(C::RttHist, V::Bin(rtt_buf.as_slice()));
        }
        out.push(row.as_slice());
    }
}

#[derive(Default)]
pub(super) struct InsUrlPcrAgg {
    pub(super) requests: f64,
    pub(super) uncompressed: f64,
}

#[derive(Default)]
pub(super) struct InsIpRsaAgg {
    pub(super) requests: f64,
    pub(super) count: f64,
    pub(super) sum: f64,
}

#[derive(Default)]
pub(super) struct InsUrlAgg {
    pub(super) requests: f64,
    pub(super) errors: f64,
    pub(super) s5: f64,
    pub(super) hit: f64,
    pub(super) miss: f64,
    pub(super) pass: f64,
}

#[derive(Default)]
pub(super) struct InsIpAgg {
    pub(super) denied: f64,
    pub(super) c404: f64,
}

#[derive(Default)]
pub(super) struct InsIpWinAgg {
    pub(super) denied: f64,
    pub(super) auth_attempts: f64,
    pub(super) c404: f64,
    pub(super) total_reqs: f64,
    pub(super) auth_paths: Option<HllBuilder>,
    pub(super) not_found_paths: Option<HllBuilder>,
}

#[derive(Default)]
pub(super) struct InsSketchAgg {
    pub(super) requests: f64,
    pub(super) sketch_a: Option<HllBuilder>,
    pub(super) sketch_b: Option<HllBuilder>,
}

#[derive(Default)]
pub(super) struct InsIpHistAgg {
    pub(super) requests: f64,
    pub(super) sum: f64,
    pub(super) sketch: Option<HllBuilder>,
    pub(super) hist: Hist,
}

#[derive(Default)]
pub(super) struct InsLatAgg {
    pub(super) requests: f64,
    pub(super) elapsed: BudgetedHist,
}

impl InsLatAgg {
    pub(super) fn add(&mut self, elapsed: Option<(i64, i16)>, w: f64) {
        self.requests += w;
        if let Some((v, slot)) = elapsed {
            self.elapsed.add_slot_weight(v, slot, w);
        }
    }

    pub(super) fn push(
        &self,
        out: &mut Out,
        bucket: i64,
        field: &str,
        value: &str,
        elapsed_buf: &mut Vec<u8>,
    ) {
        elapsed_buf.clear();
        let has_elapsed = self.elapsed.encode_into(elapsed_buf);
        let mut row: RowBuf<'_, 8> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S("ins_lat")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value)),
            (C::Requests, V::F(self.requests)),
            (C::ElapsedCount, V::F(self.elapsed.count_f64())),
        ]);
        if has_elapsed {
            row.push(C::ElapsedHist, V::Bin(elapsed_buf.as_slice()));
        }
        out.push(row.as_slice());
    }
}

#[derive(Default)]
pub(super) struct InsAsnAgg {
    pub(super) requests: f64,
    pub(super) hosting: f64,
}

#[derive(Default)]
pub(super) struct InsAsnHealthAgg {
    pub(super) requests: f64,
    pub(super) ploss: (f64, f64),
    pub(super) rttvar: (f64, f64),
    pub(super) retrans: (f64, f64),
}

#[derive(Default)]
pub(super) struct ShieldRouteAgg {
    pub(super) requests: f64,
    pub(super) overhead: Hist,
    pub(super) errors: f64,
}

#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct SpaceSaving {
    pub counters: Vec<(u64, u64, String)>,
}

impl SpaceSaving {
    pub fn new() -> Self {
        Self {
            counters: Vec::new(),
        }
    }

    pub fn add(&mut self, item: String, count: u64) {
        if let Some(pos) = self.counters.iter().position(|c| c.2 == item) {
            self.counters[pos].0 += count;
            return;
        }
        if self.counters.len() < 4096 {
            self.counters.push((count, 0, item));
        } else {
            let mut min_idx = 0;
            let mut min_val = u64::MAX;
            for (i, c) in self.counters.iter().enumerate() {
                if c.0 < min_val {
                    min_val = c.0;
                    min_idx = i;
                }
            }
            let smallest = &mut self.counters[min_idx];
            smallest.0 += count;
            smallest.1 += count;
            smallest.2 = item;
        }
    }

    fn sort(&mut self) {
        self.counters.sort_unstable_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| a.2.cmp(&b.2))
                .then_with(|| b.1.cmp(&a.1))
        });
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut sorted = self.clone();
        sorted.sort();
        let mut out = Vec::new();
        out.push(4);
        compute_common::varint::put(&mut out, sorted.counters.len() as u64);
        for (c, e, s) in &sorted.counters {
            compute_common::varint::put(&mut out, *c);
            compute_common::varint::put(&mut out, *e);
            compute_common::varint::put(&mut out, s.len() as u64);
            out.extend_from_slice(s.as_bytes());
        }
        out
    }

    pub fn from_bytes(blob: &[u8]) -> Option<Self> {
        let mut at = 0;
        if *blob.get(at)? != 4 {
            return None;
        }
        at += 1;
        let n = compute_common::varint::get(blob, &mut at, false)? as usize;
        if n > 4096 {
            return None;
        }
        let mut counters = Vec::with_capacity(n);
        for _ in 0..n {
            let c = compute_common::varint::get(blob, &mut at, false)?;
            let e = compute_common::varint::get(blob, &mut at, false)?;
            let l = compute_common::varint::get(blob, &mut at, false)? as usize;
            if at + l > blob.len() {
                return None;
            }
            let s = String::from_utf8(blob[at..at + l].to_vec()).ok()?;
            at += l;
            counters.push((c, e, s));
        }
        Some(Self { counters })
    }

    pub fn merge(&mut self, other: &Self) {
        let mut merged: std::collections::BTreeMap<&str, (u64, u64, bool)> =
            std::collections::BTreeMap::new();
        let min_self = if self.counters.len() < 4096 {
            0
        } else {
            self.counters.iter().map(|c| c.0).min().unwrap_or(0)
        };
        let min_other = if other.counters.len() < 4096 {
            0
        } else {
            other.counters.iter().map(|c| c.0).min().unwrap_or(0)
        };
        for (c, e, s) in &self.counters {
            merged.insert(s.as_str(), (*c, *e, false));
        }
        for (c_o, e_o, s) in &other.counters {
            if let Some(entry) = merged.get_mut(s.as_str()) {
                entry.0 += *c_o;
                entry.1 += *e_o;
                entry.2 = true;
            } else {
                merged.insert(s.as_str(), (min_self + *c_o, min_self + *e_o, true));
            }
        }
        let mut next_counters: Vec<(u64, u64, String)> = merged
            .into_iter()
            .map(|(s, (c, e, seen_other))| {
                if seen_other {
                    (c, e, s.to_owned())
                } else {
                    (c + min_other, e + min_other, s.to_owned())
                }
            })
            .collect();
        next_counters.sort_unstable_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| a.2.cmp(&b.2))
                .then_with(|| b.1.cmp(&a.1))
        });
        next_counters.truncate(4096);
        self.counters = next_counters;
    }

    pub fn merge_bytes(&mut self, blob: &[u8]) -> bool {
        if let Some(other) = Self::from_bytes(blob) {
            self.merge(&other);
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_net(lat: Lat) -> Net<'static> {
        Net {
            status: Some(200),
            s5: false,
            cache: cache_state::classify(Some("HIT")),
            bytes: 128,
            lat_us: Some(1_000.0),
            ost: None,
            rtt: None,
            ploss: None,
            cwnd: None,
            rttvar: None,
            retrans: false,
            geo: None,
            metro: None,
            as_name: None,
            country: "US",
            city: "NYC",
            proto: "h2",
            asn: 12345,
            lat,
        }
    }

    #[test]
    fn asset_type_accepts_canonical_labels_and_legacy_mime_prefixes() {
        for (ct, expected) in [
            ("js", "JavaScript"),
            ("application/javascript", "JavaScript"),
            ("css", "CSS"),
            ("text/css; charset=utf-8", "CSS"),
            ("image", "Image"),
            ("image/webp", "Image"),
            ("font", "Font"),
            ("font/woff2", "Font"),
            ("video", "Media"),
            ("audio", "Media"),
            ("video/mp4", "Media"),
            ("audio/mpeg", "Media"),
            ("json", "JSON"),
            ("application/json", "JSON"),
            ("html", "HTML"),
            ("text/html; charset=utf-8", "HTML"),
            ("other", "Other"),
            ("form", "Other"),
        ] {
            assert_eq!(asset_type(None, Some(ct), Some("/path")), expected, "{ct}");
        }
        assert_eq!(
            asset_type(Some("Custom"), Some("js"), Some("/a.js")),
            "Custom"
        );
    }

    #[test]
    fn slices_promote_sparse_to_dense_and_preserve_drain_parity() {
        let mut aggs: FastMap<Key<'_>, FieldAgg> = FastMap::default();
        let mut expected: BTreeMap<u32, f64> = BTreeMap::new();
        let key = Key::S("ok");
        let first_eight = [0u16, 3, 7, 12, 19, 31, 45, 63];
        for &slot in &first_eight {
            count_key(&mut aggs, key, NO_IP, &[slot]);
            *expected.entry(slice_id(0, slot)).or_default() += 1.0;
        }
        count_key(&mut aggs, key, NO_IP, &[3]);
        *expected.entry(slice_id(0, 3)).or_default() += 1.0;
        count_key(&mut aggs, key, NO_IP, &[NO_SLICE]);
        assert!(matches!(
            aggs[&key].slices,
            Slices::Sparse(ref v) if v.len() == SLICE_DENSE_THRESHOLD
        ));

        for &slot in &[5u16, 5, 22, 63] {
            count_key(&mut aggs, key, NO_IP, &[slot]);
            *expected.entry(slice_id(0, slot)).or_default() += 1.0;
        }
        assert!(matches!(
            aggs[&key].slices,
            Slices::Dense(ref v) if v.len() <= MAX_DENSE_SLICES
        ));

        let drained: BTreeMap<u32, f64> = aggs.get_mut(&key).unwrap().slices.drain(..).collect();
        assert_eq!(drained, expected);
        assert!(drained.values().all(|&n| n != 0.0));

        count_key(&mut aggs, key, NO_IP, &[2]);
        let reused: Vec<(u32, f64)> = aggs.get_mut(&key).unwrap().slices.drain(..).collect();
        assert_eq!(reused, vec![(slice_id(0, 2), 1.0)]);

        let mut pre_oor = Slices::default();
        let mut pre_expected: BTreeMap<u32, f64> = BTreeMap::new();
        for slot in [0u16, 1, 2, 3, 4, 5, 6, 7, 64] {
            pre_oor.inc(slot, 1.0);
            *pre_expected.entry(slice_id(0, slot)).or_default() += 1.0;
        }
        assert!(matches!(pre_oor, Slices::Sparse(ref v) if v.len() == 9));
        let pre_drained: BTreeMap<u32, f64> = pre_oor.drain(..).collect();
        assert_eq!(pre_drained, pre_expected);

        let mut mid_oor = Slices::default();
        let mut mid_expected: BTreeMap<u32, f64> = BTreeMap::new();
        for slot in [0u16, 1, 2, 3, 4, 5, 6, 64, 7] {
            mid_oor.inc(slot, 1.0);
            *mid_expected.entry(slice_id(0, slot)).or_default() += 1.0;
        }
        assert!(matches!(mid_oor, Slices::Sparse(ref v) if v.len() == 9));
        let mid_drained: BTreeMap<u32, f64> = mid_oor.drain(..).collect();
        assert_eq!(mid_drained, mid_expected);

        let mut post_oor = Slices::default();
        let mut post_expected: BTreeMap<u32, f64> = BTreeMap::new();
        for slot in 0u16..9 {
            post_oor.inc(slot, 1.0);
            *post_expected.entry(slice_id(0, slot)).or_default() += 1.0;
        }
        assert!(matches!(post_oor, Slices::Dense(_)));
        post_oor.inc(64, 1.0);
        *post_expected.entry(slice_id(0, 64)).or_default() += 1.0;
        assert!(matches!(post_oor, Slices::Sparse(_)));
        let post_drained: BTreeMap<u32, f64> = post_oor.drain(..).collect();
        assert_eq!(post_drained, post_expected);
    }

    #[test]
    fn filtered_aggs_budgeted_hist_promotes_matches_hist_and_releases_budget() {
        let start_budget = DENSE_BUDGET_LEFT.with(Cell::get);
        assert_eq!(start_budget, MAX_DENSE_HISTS);

        let mut samples: Vec<i64> = (0..20).map(|i| hist::BOUNDS[i * 25]).collect();
        samples.extend([0, 50, 80_000_000, hist::BOUNDS[0], hist::BOUNDS[25]]);
        let mut full_samples = samples.clone();
        while full_samples.len() < DENSE_PROMOTE_MIN_COUNT as usize {
            full_samples.push(hist::BOUNDS[0]);
        }

        {
            let mut filtered = FilteredAgg::default();
            let mut net_dim = FilteredNetFull::default();
            let mut net_tx = FilteredNetRtt::default();
            let mut series = FilteredNetSeriesAgg::default();
            let mut map_agg = FilteredNetSeriesAgg::default();
            let mut plain = Hist::default();

            for &v in &samples {
                let p = lat(Some(v));
                plain.add_slot(v, p.unwrap().1);
                let n = test_net([p, p, p, p, p]);
                filtered.add(&n, None, None, 1.0);
                net_dim.add_dim(&n, 1.0);
                net_tx.add_transport(128, p, None, None, None, 1.0);
                series.add_series(&n, false, 1.0);
                map_agg.add_map(&n, 1.0);
            }

            for h in &filtered.hists {
                assert!(matches!(h.0, AccumHist::Sparse { .. }));
            }
            assert!(matches!(net_dim.rtt.rtt_hist.0, AccumHist::Sparse { .. }));
            assert_eq!(DENSE_BUDGET_LEFT.with(Cell::get), start_budget);

            for &v in &full_samples[samples.len()..] {
                let p = lat(Some(v));
                plain.add_slot(v, p.unwrap().1);
                let n = test_net([p, p, p, p, p]);
                filtered.add(&n, None, None, 1.0);
                net_dim.add_dim(&n, 1.0);
                net_tx.add_transport(128, p, None, None, None, 1.0);
                series.add_series(&n, false, 1.0);
                map_agg.add_map(&n, 1.0);
            }

            let expected = plain.to_bytes();
            for h in &filtered.hists {
                assert!(matches!(h.0, AccumHist::Dense(_)));
                assert_eq!(h.to_bytes(), expected);
            }
            assert!(matches!(net_dim.rtt.rtt_hist.0, AccumHist::Dense(_)));
            assert!(matches!(net_dim.ttfb_hist.0, AccumHist::Dense(_)));
            assert!(matches!(net_tx.rtt_hist.0, AccumHist::Dense(_)));
            assert!(matches!(series.rtt_hist.0, AccumHist::Dense(_)));
            assert!(matches!(map_agg.rtt_hist.0, AccumHist::Dense(_)));
            assert_eq!(net_dim.rtt.rtt_hist.to_bytes(), expected);
            assert_eq!(net_dim.ttfb_hist.to_bytes(), expected);
            assert_eq!(net_tx.rtt_hist.to_bytes(), expected);
            assert_eq!(series.rtt_hist.to_bytes(), expected);
            assert_eq!(map_agg.rtt_hist.to_bytes(), expected);
            assert_eq!(DENSE_BUDGET_LEFT.with(Cell::get), start_budget - 10);
        }
        assert_eq!(DENSE_BUDGET_LEFT.with(Cell::get), start_budget);

        {
            let mut aggs: Vec<FilteredNetSeriesAgg<'_>> = (0..MAX_DENSE_HISTS)
                .map(|_| {
                    let mut s = FilteredNetSeriesAgg::default();
                    for &v in &full_samples {
                        let p = lat(Some(v));
                        s.add_series(&test_net([p, p, p, p, p]), false, 1.0);
                    }
                    assert!(matches!(s.rtt_hist.0, AccumHist::Dense(_)));
                    s
                })
                .collect();
            assert_eq!(DENSE_BUDGET_LEFT.with(Cell::get), 0);

            let mut overflow = FilteredNetSeriesAgg::default();
            let mut plain = Hist::default();
            for &v in &full_samples {
                let p = lat(Some(v));
                plain.add_slot(v, p.unwrap().1);
                overflow.add_series(&test_net([p, p, p, p, p]), false, 1.0);
            }
            assert!(matches!(overflow.rtt_hist.0, AccumHist::SparseCapped(_)));
            assert_eq!(overflow.rtt_hist.to_bytes(), plain.to_bytes());
            aggs.push(overflow);
        }
        assert_eq!(DENSE_BUDGET_LEFT.with(Cell::get), start_budget);
    }

    #[test]
    fn origin_add_with_ottlb_slot_matches_add() {
        let mut a = Origin::default();
        let mut b = Origin::default();
        let mut slim = OriginSlim::default();
        let mut slim_ref = Origin::default();
        let cases = [
            Some(0),
            Some(50),
            Some(hist::BOUNDS[40]),
            Some(80_000_000),
            None,
        ];
        for ottlb in cases {
            let ottlb_slot = lat(ottlb).map(|(_, s)| s);
            let o = OriginRow {
                lat: lat(Some(hist::BOUNDS[5])).unwrap(),
                miss: true,
                pass: false,
                ost: Some(502),
                ottlb,
                overhead: ottlb.map(|v| v + 100),
                obytes: Some(2048),
            };
            a.add(&o);
            b.add_with_ottlb_slot(&o, ottlb_slot, 1.0);
        }
        let slim_o = OriginRow {
            lat: lat(Some(hist::BOUNDS[5])).unwrap(),
            miss: true,
            pass: false,
            ost: Some(502),
            ottlb: Some(hist::BOUNDS[10]),
            overhead: Some(hist::BOUNDS[10] + 100),
            obytes: Some(2048),
        };
        slim.add(&slim_o, 1.0);
        slim_ref.add(&slim_o);
        assert_eq!(a.base.requests, b.base.requests);
        assert_eq!(a.miss, b.miss);
        assert_eq!(a.pass, b.pass);
        assert_eq!(a.ost, b.ost);
        assert_eq!(a.ost5, b.ost5);
        assert_eq!(a.base.lat.to_bytes(), b.base.lat.to_bytes());
        assert_eq!(a.ottlb.to_bytes(), b.ottlb.to_bytes());
        assert_eq!(a.overhead.to_bytes(), b.overhead.to_bytes());
        assert_eq!(a.obytes.to_bytes(), b.obytes.to_bytes());
        assert_eq!(a.ottlb.count_f64(), 4.0);
        assert_eq!(slim.requests, slim_ref.base.requests);
        assert_eq!(slim.lat.to_bytes(), slim_ref.base.lat.to_bytes());
    }

    #[test]
    fn slices_one_to_sparse_to_dense_and_drain_semantics() {
        assert_eq!(std::mem::size_of::<Slices>(), 32);

        let mut s = Slices::default();
        assert!(s.drain(..).next().is_none());

        s.inc(7, 1.0);
        assert!(matches!(s, Slices::One(7, n) if n == 1.0));
        s.inc(7, 1.0);
        assert!(matches!(s, Slices::One(7, n) if n == 2.0));

        let drained: Vec<(u32, f64)> = s.drain(..).collect();
        assert_eq!(drained, vec![(slice_id(0, 7), 2.0)]);
        assert!(matches!(s, Slices::Sparse(ref v) if v.is_empty()));

        s.inc(9, 1.0);
        assert!(matches!(s, Slices::One(9, n) if n == 1.0));
        drop(s.drain(..));
        assert!(s.drain(..).next().is_none());

        s.inc(7, 1.0);
        s.inc(7, 1.0);
        s.inc(3, 1.0);
        assert!(matches!(s, Slices::Sparse(ref v) if v == &[(7, 2.0), (3, 1.0)]));
        s.inc(7, 1.0);
        let mut expected: BTreeMap<u32, f64> =
            [(slice_id(0, 7), 3.0), (slice_id(0, 3), 1.0)].into();
        for slot in [0u16, 1, 2, 4, 5, 6] {
            s.inc(slot, 1.0);
            *expected.entry(slice_id(0, slot)).or_default() += 1.0;
        }
        assert!(matches!(s, Slices::Sparse(ref v) if v.len() == SLICE_DENSE_THRESHOLD));
        s.inc(8, 1.0);
        *expected.entry(slice_id(0, 8)).or_default() += 1.0;
        assert!(matches!(s, Slices::Dense(_)));
        let actual: BTreeMap<u32, f64> = s.drain(..).collect();
        assert_eq!(actual, expected);

        let mut oor = Slices::default();
        oor.inc(64, 1.0);
        assert!(matches!(oor, Slices::One(64, n) if n == 1.0));
        assert_eq!(
            oor.drain(..).collect::<Vec<_>>(),
            vec![(slice_id(0, 64), 1.0)]
        );

        oor.inc(64, 1.0);
        let mut oor_expected: BTreeMap<u32, f64> = [(slice_id(0, 64), 1.0)].into();
        for slot in 0u16..8 {
            oor.inc(slot, 1.0);
            *oor_expected.entry(slice_id(0, slot)).or_default() += 1.0;
        }
        assert!(matches!(oor, Slices::Sparse(ref v) if v.len() == 9));
        assert_eq!(oor.drain(..).collect::<BTreeMap<_, _>>(), oor_expected);

        let mut single_sparse = Slices::Sparse(vec![(5, 2.0)]);
        single_sparse.inc(5, 1.0);
        single_sparse.inc(9, 1.0);
        assert!(matches!(
            single_sparse,
            Slices::Sparse(ref v) if v == &[(5, 3.0), (9, 1.0)]
        ));
        assert_eq!(
            single_sparse.drain(..).collect::<Vec<_>>(),
            vec![(slice_id(0, 5), 3.0), (slice_id(0, 9), 1.0)]
        );
    }

    #[test]
    fn ip_table_keeps_exact_ids_collision_free_and_preserves_hash_ids() {
        use arrow_array::ArrayRef;
        use std::sync::Arc;

        let t0 = 1_800_000_000_000i64;
        let batch = |ts: Vec<Option<i64>>, ips: Vec<Option<&str>>| {
            RecordBatch::try_from_iter(vec![
                (
                    "timestamp",
                    Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")) as ArrayRef,
                ),
                ("ip", Arc::new(StringArray::from(ips)) as ArrayRef),
            ])
            .unwrap()
        };

        let b0 = batch(vec![Some(t0)], vec![Some("1.0.0.1")]);
        let b1 = batch(
            vec![
                Some(t0),
                None,
                Some(t0 + 1),
                Some(t0 + 2),
                Some(t0 + 3),
                Some(t0 + 4),
            ],
            vec![
                Some("1.0.0.1"),
                Some("8.8.8.8"),
                Some("2.0.0.2"),
                Some("3.0.0.3"),
                None,
                Some("1.0.0.1"),
            ],
        );
        let b2 = batch(
            vec![Some(t0), Some(t0 + 1), Some(t0 + 2), Some(t0 + 3)],
            vec![Some("1.0.0.1"), Some("2.0.0.2"), None, Some("1.0.0.1")],
        );
        let b3 = batch(
            vec![Some(t0), Some(t0 + 1)],
            vec![Some("1.0.0.1"), Some("1.0.0.1")],
        );

        let mut table = IpTable::default();
        let r0 = Rows::new(&b0, &mut table).unwrap();
        assert_eq!(r0.ip_id, vec![0]);
        assert!(r0.ip_exact_ids.is_empty());
        assert_eq!(r0.ip_exact_id(0), 0);

        // Simulate a 64-bit MD5 collision between "2.0.0.2" and "1.0.0.1" (hash_id 0).
        table.by_hash.insert(hll_hash("2.0.0.2"), 0);

        let r1 = Rows::new(&b1, &mut table).unwrap();
        assert_eq!(r1.ip_id, vec![0, NO_IP, 0, 1, NO_IP, 0]);
        let r1_exact: Vec<u32> = (0..6).map(|i| r1.ip_exact_id(i)).collect();
        assert_eq!(r1_exact, vec![0, NO_IP, 1, 2, NO_IP, 0]);

        let r2 = Rows::new(&b2, &mut table).unwrap();
        assert_eq!(r2.ip_id, vec![0, 0, NO_IP, 0]);
        let r2_exact: Vec<u32> = (0..4).map(|i| r2.ip_exact_id(i)).collect();
        assert_eq!(r2_exact, vec![0, 1, NO_IP, 0]);

        let r3 = Rows::new(&b3, &mut table).unwrap();
        assert_eq!(r3.ip_id, vec![0, 0]);
        assert!(r3.ip_exact_ids.is_empty());
        assert_eq!(r3.ip_exact_id(0), 0);
        assert_eq!(r3.ip_exact_id(1), 0);

        assert_eq!(table.intern("2.0.0.2"), 0);
        assert_eq!(table.intern_both("2.0.0.2"), (0, 1));
        assert_eq!(table.exact_id("1.0.0.1"), Some(0));
        assert_eq!(table.exact_id("2.0.0.2"), Some(1));
        assert_eq!(table.exact_id("3.0.0.3"), Some(2));
        assert_eq!(table.exact_id("8.8.8.8"), None);

        let (entries, ip_strs) = table.into_entries_and_strs();
        assert_eq!(entries.len(), 2);
        assert_eq!(ip_strs, vec!["1.0.0.1", "2.0.0.2", "3.0.0.3"]);
    }

    #[test]
    fn budgeted_hist_add_slot_skips_promotion_on_out_of_range_slots() {
        struct RestoreBudget(usize);
        impl Drop for RestoreBudget {
            fn drop(&mut self) {
                DENSE_BUDGET_LEFT.with(|b| b.set(self.0));
            }
        }

        let start_budget = DENSE_BUDGET_LEFT.with(Cell::get);
        let _restore = RestoreBudget(start_budget);
        let seed_hist = || {
            let mut h = BudgetedHist::default();
            let mut plain = Hist::default();
            for i in 0..DENSE_PROMOTE_AT {
                let v = hist::BOUNDS[i * 10];
                let s = hist::slot(v);
                h.add_slot(v, s);
                plain.add_slot(v, s);
            }
            for _ in DENSE_PROMOTE_AT..(DENSE_PROMOTE_MIN_COUNT as usize - 1) {
                let v = hist::BOUNDS[0];
                h.add_slot(v, 0);
                plain.add_slot(v, 0);
            }
            (h, plain)
        };

        let oor = [
            (0i64, hist::slot(0)),
            (50i64, hist::slot(50)),
            (80_000_000i64, hist::slot(80_000_000)),
            (80_000_000i64, i16::MAX),
        ];

        {
            let (mut h, mut plain) = seed_hist();
            assert!(matches!(
                h.0,
                AccumHist::Sparse { obs, .. } if obs == DENSE_PROMOTE_MIN_COUNT - 1
            ));
            for &(v, s) in &oor {
                h.add_slot(v, s);
                plain.add_slot(v, s);
            }
            assert!(matches!(
                h.0,
                AccumHist::Sparse { obs, .. } if obs == DENSE_PROMOTE_MIN_COUNT - 1 + oor.len() as u32
            ));
            assert_eq!(DENSE_BUDGET_LEFT.with(Cell::get), start_budget);
            assert_eq!(h.to_bytes(), plain.to_bytes());

            let v = hist::BOUNDS[0];
            h.add_slot(v, 0);
            plain.add_slot(v, 0);
            assert!(matches!(h.0, AccumHist::Dense(_)));
            assert_eq!(DENSE_BUDGET_LEFT.with(Cell::get), start_budget - 1);
            assert_eq!(h.to_bytes(), plain.to_bytes());
        }
        assert_eq!(DENSE_BUDGET_LEFT.with(Cell::get), start_budget);

        let (mut capped, mut plain) = seed_hist();
        DENSE_BUDGET_LEFT.with(|b| b.set(0));
        for &(v, s) in &oor {
            capped.add_slot(v, s);
            plain.add_slot(v, s);
        }
        assert!(matches!(capped.0, AccumHist::Sparse { .. }));
        let v = hist::BOUNDS[0];
        capped.add_slot(v, 0);
        plain.add_slot(v, 0);
        assert!(matches!(capped.0, AccumHist::SparseCapped(_)));
        assert_eq!(capped.to_bytes(), plain.to_bytes());
    }

    #[test]
    fn fmt_i64_ascii_matches_to_string() {
        let mut buf = [0u8; 24];
        for v in [0i64, 1, -1, 501, -501, i64::MAX, i64::MIN] {
            assert_eq!(fmt_i64_ascii(v, &mut buf), v.to_string());
        }
    }
}
