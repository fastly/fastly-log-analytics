//! Summary Parquet writers and classification/normalization helpers.

use super::accumulators::{
    asset_type, cmp_f64_desc, contains_ci, lat, leg, min_opt, rank, sketch_ids, starts_with_ci,
    top_elapsed, top_untimed, top_urls, ttfb_us, AnyNum, Asset, AssetUrl, BudgetedHist, Dim,
    DimKey, ElapsedAgg, FieldAgg, FieldCol, FilterSlices, FilteredAgg, FilteredNetBase,
    FilteredNetFull, FilteredNetRtt, FilteredNetSeriesAgg, FilteredOriginIp,
    FilteredOriginSeriesAgg, FilteredPerfWaterfall, InsAsnAgg, InsAsnHealthAgg, InsIpAgg,
    InsIpHistAgg, InsIpRsaAgg, InsIpWinAgg, InsLatAgg, InsSketchAgg, InsUrlAgg, InsUrlPcrAgg,
    IpTable, Key, MapCell, Minute, Net, Num, Origin, OriginRow, OriginSeries, OriginSlim, Overview,
    Pivot, Quality, Rows, Series, Session, ShieldRouteAgg, Slices, Tally, Transport, TransportBase,
    UrlAgg, ValueAgg, NO_IP, NO_SLICE,
};
use super::schema::{
    fields, filtered_net_cap, filtered_net_series_cap, filtered_origin_cap,
    filtered_origin_series_cap, filtered_perf_cap, filtered_perf_series_cap, filtered_rollup_cap,
    filtered_sec_cap, filtered_value_cap, ip_sketch_fields, opt_s, push_hist_bufs,
    push_hist_slices, schema, value_keep, Out, OutSink, RowBuf, ASSET_RULE_VERSION, ASSET_STATUS_K,
    ASSET_URL_K, C, CONTENT_TYPE_ROLLUP_IDX, DAY_MS, DIMS, DIM_HISTS, DIM_K,
    FILTERED_NET_GROUP_FIELDS, FILTERED_NET_SERIES_FIELDS, FILTERED_NET_STATUS_K,
    FILTERED_ORIGIN_FIELDS, FILTERED_ORIGIN_SERIES_FIELDS, FILTERED_PERF_FIELDS,
    FILTERED_PERF_SERIES_FIELDS, FILTERED_ROLLUP_FIELDS, FILTERED_SEC_FIELDS,
    FILTERED_SEC_HEADER_IP_PER_STATUS, FILTERED_VALUE_FIELDS, FILTERED_VALUE_METRICS, HEADER_IP_K,
    HIST_COLS, INS_ASN_K, INS_IP_K, INS_URL_K, IP_SAMPLE_CAP, IP_TOP_K, METRO_CITY, MINUTE_MS,
    PIVOT_FIELDS, REF_STEM, SAMPLE_K, SERIES_ASN_K, SERIES_CITY_K, SERIES_STEP_MS, SESSION_K,
    SHIELD_JOIN, SHIELD_JOIN_LIMIT, SHIELD_LEG_BYTES, SHIELD_ROUTE_K, SLOW_URL_RESERVE,
    SOURCE_CAPTURE_PROOF, SUMMARY_VERSION, TLS_FP_K, TOP_K, URL_K, V, VALUE_FIELDS,
    WINDOW_SUMMARY_RG_ROWS,
};
use crate::ingest::arrow::{cell, col};
use crate::ingest::cache_state::{self, CacheState, Outcome};
use crate::ingest::convert::{self, FastMap};
use crate::ingest::hll::{entry as hll_entry, hash as hll_hash, Hll, HllBuilder};
use crate::ingest::request_plan;
use arrow_array::{Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::file::metadata::KeyValue;
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    collections::{hash_map::Entry, BTreeMap, BTreeSet},
    sync::Arc,
};

const HEADER_BINS: [&str; 6] = [
    "0-256B", "256B-1KB", "1KB-4KB", "4KB-8KB", "8KB-32KB", ">32KB",
];
const CONN_REUSE_BINS: [&str; 5] = ["1 (New)", "2-5", "6-20", "21-100", ">100"];
const ORIGIN_LEGS: [&str; 3] = ["", "false", "true"];
const TTL_BUCKET_ORDER: [(usize, &str); 4] =
    [(2, "1h - 1d"), (1, "1m - 1h"), (0, "< 60s"), (3, "> 1d")];
const CONNECTION_ORDER: [(usize, &str); 3] = [(2, "Unknown"), (1, "quic"), (0, "tcp")];
const CANONICAL_CONTENT_TYPES: [&str; 14] = [
    "", "html", "json", "js", "css", "image", "video", "audio", "font", "xml", "text", "binary",
    "form", "other",
];

/// `security.ts` `buildReqHeaderBucketCaseSql`.
#[inline]
fn header_bin_idx(bytes: f64) -> usize {
    match bytes {
        b if b <= 256.0 => 0,
        b if b <= 1024.0 => 1,
        b if b <= 4096.0 => 2,
        b if b <= 8192.0 => 3,
        b if b <= 32768.0 => 4,
        _ => 5,
    }
}

/// `security.ts` `SECURITY_CONN_REUSE_BUCKETS`.
#[inline]
fn conn_reuse_bin_idx(requests: f64) -> usize {
    match requests {
        n if n <= 1.0 => 0,
        n if n <= 5.0 => 1,
        n if n <= 20.0 => 2,
        n if n <= 100.0 => 3,
        _ => 4,
    }
}

#[inline]
fn origin_leg_idx(edge: Option<bool>) -> usize {
    match edge {
        None => 0,
        Some(false) => 1,
        Some(true) => 2,
    }
}

#[inline]
fn content_type_idx(ct: &str) -> Option<usize> {
    match ct {
        "html" => Some(1),
        "json" => Some(2),
        "js" => Some(3),
        "css" => Some(4),
        "image" => Some(5),
        "video" => Some(6),
        "audio" => Some(7),
        "font" => Some(8),
        "xml" => Some(9),
        "text" => Some(10),
        "binary" => Some(11),
        "form" => Some(12),
        "other" => Some(13),
        _ => None,
    }
}

/// `assets.ts` classifies the path only, not extensions in a query or fragment.
pub(super) fn asset_path(url: &str) -> &str {
    url.split(['?', '#']).next().unwrap_or_default()
}

#[inline]
fn classify_url_ext(path: &str) -> (&'static str, bool) {
    let Some((_, ext)) = path.rsplit_once('.') else {
        return ("API/Dynamic", false);
    };
    let len = ext.len();
    if !(2..=5).contains(&len) {
        return ("API/Dynamic", false);
    }
    let b = ext.as_bytes();
    match len {
        2 => {
            if b.eq_ignore_ascii_case(b"js") {
                ("JavaScript/CSS", true)
            } else if b.eq_ignore_ascii_case(b"gz") || b.eq_ignore_ascii_case(b"7z") {
                ("Documents", false)
            } else if b.eq_ignore_ascii_case(b"ts") {
                ("Video", false)
            } else {
                ("API/Dynamic", false)
            }
        }
        3 => {
            if b.eq_ignore_ascii_case(b"png")
                || b.eq_ignore_ascii_case(b"jpg")
                || b.eq_ignore_ascii_case(b"gif")
                || b.eq_ignore_ascii_case(b"ico")
            {
                ("Images", false)
            } else if b.eq_ignore_ascii_case(b"svg") {
                ("Images", true)
            } else if b.eq_ignore_ascii_case(b"mjs") || b.eq_ignore_ascii_case(b"css") {
                ("JavaScript/CSS", true)
            } else if b.eq_ignore_ascii_case(b"pdf")
                || b.eq_ignore_ascii_case(b"doc")
                || b.eq_ignore_ascii_case(b"xls")
                || b.eq_ignore_ascii_case(b"ppt")
                || b.eq_ignore_ascii_case(b"txt")
                || b.eq_ignore_ascii_case(b"csv")
                || b.eq_ignore_ascii_case(b"zip")
                || b.eq_ignore_ascii_case(b"tar")
                || b.eq_ignore_ascii_case(b"tgz")
                || b.eq_ignore_ascii_case(b"rar")
            {
                ("Documents", false)
            } else if b.eq_ignore_ascii_case(b"ttf")
                || b.eq_ignore_ascii_case(b"otf")
                || b.eq_ignore_ascii_case(b"eot")
            {
                ("Fonts", false)
            } else if b.eq_ignore_ascii_case(b"mp4") || b.eq_ignore_ascii_case(b"m4s") {
                ("Video", false)
            } else {
                ("API/Dynamic", false)
            }
        }
        4 => {
            if b.eq_ignore_ascii_case(b"jpeg") || b.eq_ignore_ascii_case(b"webp") {
                ("Images", false)
            } else if b.eq_ignore_ascii_case(b"html") || b.eq_ignore_ascii_case(b"json") {
                ("API/Dynamic", true)
            } else if b.eq_ignore_ascii_case(b"docx")
                || b.eq_ignore_ascii_case(b"xlsx")
                || b.eq_ignore_ascii_case(b"pptx")
            {
                ("Documents", false)
            } else if b.eq_ignore_ascii_case(b"woff") {
                ("Fonts", false)
            } else if b.eq_ignore_ascii_case(b"m3u8") || b.eq_ignore_ascii_case(b"webm") {
                ("Video", false)
            } else {
                ("API/Dynamic", false)
            }
        }
        5 => {
            if b.eq_ignore_ascii_case(b"woff2") {
                ("Fonts", false)
            } else {
                ("API/Dynamic", false)
            }
        }
        _ => unreachable!(),
    }
}

#[cfg(test)]
pub(super) fn url_asset_type(path: &str) -> &'static str {
    classify_url_ext(path).0
}

#[cfg(test)]
pub(super) fn url_compressible(path: &str) -> bool {
    classify_url_ext(path).1
}

#[inline]
fn classify_encoding(encoding: Option<&str>) -> (&str, bool) {
    let e = encoding.unwrap_or("");
    if e.is_empty() {
        return ("uncompressed", false);
    }
    match e.len() {
        2 if e.eq_ignore_ascii_case("br") => return ("br", true),
        4 if e.eq_ignore_ascii_case("gzip") => return ("gzip", true),
        4 if e.eq_ignore_ascii_case("zstd") => return ("zstd", true),
        7 if e.eq_ignore_ascii_case("deflate") => return (e, true),
        _ => {}
    }
    let b = e.as_bytes();
    let mut has_gzip = false;
    let mut has_zstd = false;
    for i in 0..b.len() {
        let c = b[i].to_ascii_lowercase();
        if c == b'b' && b.len() - i >= 2 && b[i + 1].eq_ignore_ascii_case(&b'r') {
            return ("br", false);
        }
        if !has_gzip && c == b'g' && b.len() - i >= 4 && b[i..i + 4].eq_ignore_ascii_case(b"gzip") {
            has_gzip = true;
        } else if !has_zstd
            && c == b'z'
            && b.len() - i >= 4
            && b[i..i + 4].eq_ignore_ascii_case(b"zstd")
        {
            has_zstd = true;
        }
    }
    if has_gzip {
        ("gzip", false)
    } else if has_zstd {
        ("zstd", false)
    } else {
        (e, false)
    }
}

#[cfg(test)]
pub(super) fn encoding_norm(encoding: Option<&str>) -> &str {
    classify_encoding(encoding).0
}

#[cfg(test)]
pub(super) fn encoding_compressed(encoding: Option<&str>) -> bool {
    classify_encoding(encoding).1
}

#[inline]
fn for_each_verified_bot<'a>(sig: &'a str, mut on_bot: impl FnMut(&'a str)) {
    const PREFIX: &str = "VERIFIED-BOT.";
    for tag in sig.split(',') {
        let tag = tag.trim();
        if let Some((prefix, name)) = tag.split_at_checked(PREFIX.len()) {
            if prefix.eq_ignore_ascii_case(PREFIX) && !name.is_empty() {
                on_bot(name);
            }
        }
    }
}

/// Verified bots as /security counts them: each comma-delimited `VERIFIED-BOT.*`
/// tag, matched case-insensitively and named without its prefix.
#[cfg(test)]
pub(super) fn verified_bots(sig: &str) -> Vec<&str> {
    let mut out = Vec::new();
    for_each_verified_bot(sig, |name| out.push(name));
    out
}

/// `s` lowercased like DuckDB's `lower`, borrowed when it already is.
fn lower(s: &str) -> Cow<'_, str> {
    if s.is_ascii() {
        ascii_case(s, false)
    } else {
        Cow::Owned(s.to_lowercase())
    }
}

/// /security bot efficiency's user agents that never count as human referrals.
const NOT_HUMAN: [&str; 9] = [
    "bot",
    "crawler",
    "spider",
    "slurp",
    "archiver",
    "scraper",
    "externalagent",
    "extended",
    "headless",
];

fn is_crawler_ua(ua: &str) -> bool {
    const TOKENS: [&str; 19] = [
        "bot",
        "crawler",
        "spider",
        "slurp",
        "archiver",
        "scraper",
        "externalagent",
        "extended",
        "other",
        "preview",
        "headless",
        "go-http-client",
        "curl",
        "wget",
        "scrapy",
        "aiohttp",
        "httpx",
        "okhttp",
        "axios",
    ];
    if TOKENS.iter().any(|t| contains_ci(ua, t)) {
        return true;
    }
    let ua_l = lower(ua);
    let mut rest = ua_l.as_bytes();
    while let Some(pos) = rest.windows(7).position(|w| w == b"python-") {
        if rest.get(pos + 7).is_some_and(|&c| {
            c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'_' | b'.' | b'-')
        }) {
            return true;
        }
        rest = &rest[pos + 7..];
    }
    false
}

/// `regexp_extract(ua_l, '([a-z0-9]+)-(?:user|externalfetcher)', 1)`: the first run of
/// `[a-z0-9]` followed by `-user` or `-externalfetcher`, else ''.
fn agent_stem(ua_l: &str) -> &str {
    let b = ua_l.as_bytes();
    let word = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    let mut i = 0;
    while i < b.len() {
        if !word(b[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < b.len() && word(b[i]) {
            i += 1;
        }
        if b[i..].starts_with(b"-user") || b[i..].starts_with(b"-externalfetcher") {
            return &ua_l[start..i];
        }
    }
    ""
}

/// `regexp_extract(ref_l, 'https?://(?:www\.)?([^/.:;\s]+)', 1)` (RE2, leftmost first): the host's
/// first label after the first `http://` or `https://` that has one, `www.` skipped when a label
/// follows it, else ''.
fn referer_stem(ref_l: &str) -> &str {
    let b = ref_l.as_bytes();
    let label = |from: usize| {
        let end = b[from..]
            .iter()
            .position(|c| {
                matches!(
                    c,
                    b'/' | b'.' | b':' | b';' | b' ' | b'\t' | b'\n' | 0x0c | b'\r'
                )
            })
            .map_or(b.len(), |n| from + n);
        &ref_l[from..end]
    };
    for p in 0..b.len() {
        let after = if b[p..].starts_with(b"https://") {
            p + 8
        } else if b[p..].starts_with(b"http://") {
            p + 7
        } else {
            continue;
        };
        if b[after..].starts_with(b"www.") {
            let stem = label(after + 4);
            if !stem.is_empty() {
                return stem;
            }
        }
        let stem = label(after);
        if !stem.is_empty() {
            return stem;
        }
    }
    ""
}

/// /security bot efficiency's referral stem of one row (`buildSecurityBotEfficiencySql`
/// `ref_extracted`), or `None` when the row is left out: no IP, no referral (a referer other than
/// '' and '-', or an agent naming `-user` or `-externalfetcher`), a non-human agent, or no stem.
pub fn ref_stem(ip: Option<&str>, ua: Option<&str>, referer: Option<&str>) -> Option<String> {
    if ip.unwrap_or("").is_empty() {
        return None;
    }
    let ua_l = lower(ua.unwrap_or(""));
    let referer = referer.unwrap_or("");
    let fetcher = ua_l.contains("-user") || ua_l.contains("-externalfetcher");
    if (!fetcher && matches!(referer, "" | "-")) || NOT_HUMAN.iter().any(|w| ua_l.contains(w)) {
        return None;
    }
    let stem = Some(agent_stem(&ua_l))
        .filter(|s| fetcher && !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| referer_stem(&lower(referer)).to_owned());
    (!stem.is_empty()).then_some(stem)
}

fn lower_into<'s, 'b>(s: &'s str, scratch: &'b mut String) -> &'b str
where
    's: 'b,
{
    if s.is_ascii() {
        if !s.bytes().any(|b| b.is_ascii_uppercase()) {
            return s;
        }
        scratch.clear();
        scratch.push_str(s);
        scratch.make_ascii_lowercase();
        scratch.as_str()
    } else {
        scratch.clear();
        scratch.push_str(&s.to_lowercase());
        scratch.as_str()
    }
}

fn for_each_ref_stem(
    r: &Rows,
    ua_scratch: &mut String,
    ref_scratch: &mut String,
    mut on_stem: impl FnMut(usize, &str),
) {
    let referer = &r.net.referer;
    if r.ip.is_none() || (referer.0.is_empty() && r.ua.is_none()) {
        return;
    }
    let has_referer = !referer.0.is_empty();
    let ip_arr = r.ip.expect("checked non-none");
    let ip_no_nulls = ip_arr.null_count() == 0;
    let ua_arr = r.ua;
    let ua_no_nulls = ua_arr.is_some_and(|a| a.null_count() == 0);
    for &i in &r.live_rows {
        if !ip_no_nulls && !ip_arr.is_valid(i) {
            continue;
        }
        if ip_arr.value(i).is_empty() {
            continue;
        }
        let ua = match ua_arr {
            Some(a) if ua_no_nulls || a.is_valid(i) => a.value(i),
            _ => "",
        };
        let ref_val = if has_referer {
            referer.get(i, false).unwrap_or("")
        } else {
            ""
        };
        let ref_empty = matches!(ref_val, "" | "-");
        if ref_empty && ua.is_ascii() && !ua.as_bytes().contains(&b'-') {
            continue;
        }
        let ua_l = lower_into(ua, ua_scratch);
        let fetcher = ua_l.contains("-user") || ua_l.contains("-externalfetcher");
        if (!fetcher && ref_empty) || NOT_HUMAN.iter().any(|w| ua_l.contains(w)) {
            continue;
        }
        let agent = if fetcher { agent_stem(ua_l) } else { "" };
        if !agent.is_empty() {
            on_stem(i, agent);
        } else if !ref_empty {
            let ref_l = lower_into(ref_val, ref_scratch);
            let stem = referer_stem(ref_l);
            if !stem.is_empty() {
                on_stem(i, stem);
            }
        }
    }
}

const CACHE_CLASSES: [&str; 7] = ["", "HIT", "MISS", "PASS", "SYNTH", "ERROR", "OTHER"];
const _: () = assert!(CACHE_CLASSES.len() == 7);
const _: () = assert!(PIVOT_FIELDS.len() == 1);
const EDGE_ROLLUP_IDX: usize = {
    let target = b"edge";
    let mut i = 0;
    let mut found = usize::MAX;
    while i < FILTERED_ROLLUP_FIELDS.len() {
        let cand = FILTERED_ROLLUP_FIELDS[i].as_bytes();
        if cand.len() == target.len() {
            let mut j = 0;
            let mut eq = true;
            while j < cand.len() {
                if cand[j] != target[j] {
                    eq = false;
                    break;
                }
                j += 1;
            }
            if eq {
                found = i;
                break;
            }
        }
        i += 1;
    }
    assert!(found != usize::MAX, "FILTERED_ROLLUP_FIELDS missing edge");
    found
};
const NET_CONNECTIONS: [&str; 3] = ["tcp", "quic", "Unknown"];
const KEY_CACHE_LEN: usize = 16;
const KEY_CACHE_MASK: usize = KEY_CACHE_LEN - 1;
const KEY_CACHE_MAX_ENTRIES: usize = 256;
const NO_ENTRY: u32 = u32::MAX;
const _: () = assert!(
    CONTENT_TYPE_ROLLUP_IDX != 0 && CONTENT_TYPE_ROLLUP_IDX != EDGE_ROLLUP_IDX,
    "content_type rollup index must be distinct from status and edge"
);
const _: () = assert!(ORIGIN_LEGS.len() <= DIM_K);
const _: () = assert!(HEADER_BINS.len() <= DIM_K);
const _: () = assert!(CONN_REUSE_BINS.len() <= DIM_K);

#[inline]
fn key_slot(key: &Key<'_>) -> usize {
    let h = match key {
        Key::S(s) => {
            let b = s.as_bytes();
            let len = b.len();
            if len == 0 {
                0
            } else {
                len.wrapping_mul(31)
                    .wrapping_add(usize::from(b[0]))
                    .wrapping_add(usize::from(b[len - 1]).wrapping_mul(7))
                    .wrapping_add(usize::from(b[len >> 1]).wrapping_mul(13))
            }
        }
        Key::I(v) => (*v as u64 ^ ((*v as u64) >> 17)) as usize,
        Key::B(b) => usize::from(*b),
        Key::F(bits) => (*bits ^ (*bits >> 17)) as usize,
    };
    h & KEY_CACHE_MASK
}

#[inline]
fn dim_key_slot(key: &DimKey<'_>) -> usize {
    match key {
        DimKey::K(k) => key_slot(k),
        DimKey::City(country, city) => {
            (key_slot(&Key::S(country)).wrapping_mul(5) ^ key_slot(&Key::S(city))) & KEY_CACHE_MASK
        }
    }
}

#[inline]
fn update_field_agg_slot(agg: &mut FieldAgg, ip_id: u32, slot: u16, w: f64) {
    agg.count += w;
    if slot != NO_SLICE {
        agg.slices.inc(slot, w);
    }
    if ip_id != NO_IP {
        agg.ip_rows += w;
        if agg.ips.last() != Some(&ip_id) {
            agg.ips.push(ip_id);
        }
    }
}

#[inline]
fn add_ref_stem_agg(
    aggs: &mut FastMap<String, FieldAgg>,
    stem: &str,
    ip_id: u32,
    slot: u16,
    w: f64,
) {
    if let Some(agg) = aggs.get_mut(stem) {
        update_field_agg_slot(agg, ip_id, slot, w);
    } else {
        let mut agg = FieldAgg::default();
        update_field_agg_slot(&mut agg, ip_id, slot, w);
        aggs.insert(stem.to_owned(), agg);
    }
}

struct KeyTable<'a> {
    entries: Vec<(Key<'a>, FieldAgg)>,
    index: FastMap<Key<'a>, u32>,
    cache: [(Key<'a>, u32); KEY_CACHE_LEN],
    prev: (Key<'a>, u32),
    bypass_cache: bool,
}

impl<'a> Default for KeyTable<'a> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            index: FastMap::default(),
            cache: [(Key::B(false), NO_ENTRY); KEY_CACHE_LEN],
            prev: (Key::B(false), NO_ENTRY),
            bypass_cache: false,
        }
    }
}

impl<'a> KeyTable<'a> {
    #[inline]
    fn set_bypass_cache(&mut self, bypass: bool) {
        self.bypass_cache = bypass;
    }

    #[inline]
    fn record(&mut self, key: Key<'a>, ip_id: u32, slot: u16, w: f64) {
        let idx = if self.prev.1 != NO_ENTRY && self.prev.0 == key {
            self.prev.1
        } else {
            let use_cache = !self.bypass_cache && self.entries.len() <= KEY_CACHE_MAX_ENTRIES;
            let cslot = if use_cache { key_slot(&key) } else { 0 };
            let idx = if use_cache && self.cache[cslot].1 != NO_ENTRY && self.cache[cslot].0 == key
            {
                self.cache[cslot].1
            } else {
                let idx = match self.index.entry(key) {
                    Entry::Occupied(e) => *e.get(),
                    Entry::Vacant(e) => {
                        let idx = self.entries.len() as u32;
                        debug_assert!(self.entries.len() < NO_ENTRY as usize);
                        self.entries.push((key, FieldAgg::default()));
                        e.insert(idx);
                        idx
                    }
                };
                if use_cache {
                    self.cache[cslot] = (key, idx);
                }
                idx
            };
            self.prev = (key, idx);
            idx
        };
        update_field_agg_slot(&mut self.entries[idx as usize].1, ip_id, slot, w);
    }

    fn clear(&mut self) {
        self.entries.clear();
        if !self.index.is_empty() || self.prev.1 != NO_ENTRY {
            self.index.clear();
            self.cache = [(Key::B(false), NO_ENTRY); KEY_CACHE_LEN];
            self.prev = (Key::B(false), NO_ENTRY);
        }
        self.bypass_cache = false;
    }
}

struct DimTable<'a> {
    entries: Vec<(DimKey<'a>, Dim<'a>)>,
    index: FastMap<DimKey<'a>, u32>,
    cache: [(DimKey<'a>, u32); KEY_CACHE_LEN],
    prev: (DimKey<'a>, u32),
}

impl<'a> Default for DimTable<'a> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            index: FastMap::default(),
            cache: [(DimKey::K(Key::B(false)), NO_ENTRY); KEY_CACHE_LEN],
            prev: (DimKey::K(Key::B(false)), NO_ENTRY),
        }
    }
}

impl<'a> DimTable<'a> {
    #[inline]
    fn get_or_insert_mut(&mut self, key: DimKey<'a>) -> &mut Dim<'a> {
        let idx = if self.prev.1 != NO_ENTRY && self.prev.0 == key {
            self.prev.1
        } else {
            let use_cache = self.entries.len() <= KEY_CACHE_MAX_ENTRIES;
            let cslot = if use_cache { dim_key_slot(&key) } else { 0 };
            let idx = if use_cache && self.cache[cslot].1 != NO_ENTRY && self.cache[cslot].0 == key
            {
                self.cache[cslot].1
            } else {
                let idx = match self.index.entry(key) {
                    Entry::Occupied(e) => *e.get(),
                    Entry::Vacant(e) => {
                        let idx = self.entries.len() as u32;
                        debug_assert!(self.entries.len() < NO_ENTRY as usize);
                        self.entries.push((key, Dim::default()));
                        e.insert(idx);
                        idx
                    }
                };
                if use_cache {
                    self.cache[cslot] = (key, idx);
                }
                idx
            };
            self.prev = (key, idx);
            idx
        };
        &mut self.entries[idx as usize].1
    }
}

fn scan_col_into_table<'a>(
    col: FieldCol<'a>,
    r: &Rows<'a>,
    sketched: bool,
    status_slots: Option<&[u16]>,
    table: &mut KeyTable<'a>,
) {
    let mut emit = |i: usize, key: Key<'a>, w: f64| {
        let ip_id = if sketched { r.ip_id[i] } else { NO_IP };
        let slot = status_slots.map_or(NO_SLICE, |s| s[i]);
        table.record(key, ip_id, slot, w);
    };
    match col {
        FieldCol::S(a) => {
            if a.null_count() == 0 {
                for &i in &r.live_rows {
                    emit(i, Key::S(a.value(i)), r.row_weight(i));
                }
            } else {
                for &i in &r.live_rows {
                    if a.is_valid(i) {
                        emit(i, Key::S(a.value(i)), r.row_weight(i));
                    }
                }
            }
        }
        FieldCol::CsvSplit(a) => {
            if a.null_count() == 0 {
                for &i in &r.live_rows {
                    let w = r.row_weight(i);
                    for s in a
                        .value(i)
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        emit(i, Key::S(s), w);
                    }
                }
            } else {
                for &i in &r.live_rows {
                    if a.is_valid(i) {
                        let w = r.row_weight(i);
                        for s in a
                            .value(i)
                            .split(',')
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            emit(i, Key::S(s), w);
                        }
                    }
                }
            }
        }
        FieldCol::I(a) => {
            if a.null_count() == 0 {
                for &i in &r.live_rows {
                    emit(i, Key::I(a.value(i)), r.row_weight(i));
                }
            } else {
                for &i in &r.live_rows {
                    if a.is_valid(i) {
                        emit(i, Key::I(a.value(i)), r.row_weight(i));
                    }
                }
            }
        }
        FieldCol::B(a) => {
            if a.null_count() == 0 {
                for &i in &r.live_rows {
                    emit(i, Key::B(a.value(i)), r.row_weight(i));
                }
            } else {
                for &i in &r.live_rows {
                    if a.is_valid(i) {
                        emit(i, Key::B(a.value(i)), r.row_weight(i));
                    }
                }
            }
        }
        FieldCol::F(a) => {
            if a.null_count() == 0 {
                for &i in &r.live_rows {
                    let v = a.value(i);
                    if v.is_finite() {
                        emit(
                            i,
                            Key::F(if v == 0.0 { 0.0f64 } else { v }.to_bits()),
                            r.row_weight(i),
                        );
                    }
                }
            } else {
                for &i in &r.live_rows {
                    if a.is_valid(i) {
                        let v = a.value(i);
                        if v.is_finite() {
                            emit(
                                i,
                                Key::F(if v == 0.0 { 0.0f64 } else { v }.to_bits()),
                                r.row_weight(i),
                            );
                        }
                    }
                }
            }
        }
    }
}

const PROTO_BUCKETS: [&str; 5] = ["", "HTTP/3", "HTTP/2", "HTTP/1.1", "Other"];
const BOOL_STATES: [&str; 2] = ["false", "true"];

/// /fastly-value's cache class index into [`CACHE_CLASSES`] of
/// `COALESCE(NULLIF(cache_status, ''), cache, '')` using a precomputed [`CacheState`].
#[inline]
fn cache_class_idx(raw: Option<&str>, state: CacheState) -> u8 {
    match raw {
        Some(s) if !cache_state::trim(s).is_empty() => match state.outcome {
            Outcome::Hit => 1,
            Outcome::Miss => 2,
            Outcome::Pass => 3,
            Outcome::Synthetic => 4,
            Outcome::Error => 5,
            Outcome::Other => 6,
        },
        _ => 0,
    }
}

#[inline]
fn cache_class_of(raw: Option<&str>, state: CacheState) -> &'static str {
    CACHE_CLASSES[cache_class_idx(raw, state) as usize]
}

#[inline]
fn fmt_u64_ascii(mut v: u64, buf: &mut [u8; 24]) -> &[u8] {
    let mut pos = buf.len();
    if v == 0 {
        pos -= 1;
        buf[pos] = b'0';
    } else {
        while v > 0 {
            pos -= 1;
            buf[pos] = b'0' + (v % 10) as u8;
            v /= 10;
        }
    }
    &buf[pos..]
}

#[inline]
fn fmt_i64_ascii(v: i64, buf: &mut [u8; 24]) -> &[u8] {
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
    &buf[pos..]
}

/// The sample order: FNV-1a 64 of the request id (or of the row's timestamp, URL, IP and
/// position), halved to fit an `i64`.
pub(super) fn sample_key(
    req_id: Option<&str>,
    ts: i64,
    url: Option<&str>,
    ip: Option<&str>,
    at: usize,
) -> i64 {
    let h = match req_id {
        Some(id) => compute_common::crypto::fnv1a64(id.bytes()),
        None => {
            let mut h = 0xcbf2_9ce4_8422_2325_u64;
            let mut feed = |bytes: &[u8]| {
                for &b in bytes {
                    h = (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3);
                }
            };
            let mut ts_buf = [0u8; 24];
            feed(fmt_i64_ascii(ts, &mut ts_buf));
            feed(b"|");
            feed(url.unwrap_or("").as_bytes());
            feed(b"|");
            feed(ip.unwrap_or("").as_bytes());
            feed(b"|");
            let mut at_buf = [0u8; 24];
            feed(fmt_u64_ascii(at as u64, &mut at_buf));
            h
        }
    };
    (h >> 1) as i64
}

/// The `keep` keys of `totals` with the most requests, ties by rendered value ascending.
fn top_keys<K: Copy>(
    totals: impl Iterator<Item = (K, f64, String)>,
    keep: usize,
) -> Vec<(K, String)> {
    let mut ranked: Vec<(K, f64, String)> = totals.collect();
    rank(
        &mut ranked,
        |a, b| cmp_f64_desc(a.1, b.1).then_with(|| a.2.cmp(&b.2)),
        keep,
    );
    ranked.into_iter().map(|(k, _, s)| (k, s)).collect()
}

fn top_asset_keys<K>(
    map: &FastMap<K, Asset>,
    keep: usize,
    serialize: impl Fn(&K) -> String,
) -> Vec<(&K, String)> {
    if keep == 0 || map.is_empty() {
        return Vec::new();
    }
    if map.len() <= keep {
        return top_keys(map.iter().map(|(k, a)| (k, a.requests, serialize(k))), keep);
    }
    let mut counts: Vec<f64> = map.values().map(|a| a.requests).collect();
    let (_, &mut cutoff, _) = counts.select_nth_unstable_by(keep - 1, |a, b| cmp_f64_desc(*a, *b));
    // Only serialize entries that can win top-K (strictly above cutoff, or tied at cutoff).
    top_keys(
        map.iter()
            .filter(|(_, a)| a.requests >= cutoff)
            .map(|(k, a)| (k, a.requests, serialize(k))),
        keep,
    )
}

/// The service's custom card fields: batch columns outside the catalog, minus system-managed
/// CMCD, RUM, edge, load-test (`lt_`) and request-id columns, which never get a dashboard card
/// (fla v3).
fn custom_fields<'a>(batches: &[&'a RecordBatch]) -> Vec<&'a str> {
    let mut names: Vec<&'a str> = Vec::new();
    for b in batches {
        for f in b.schema_ref().fields() {
            let name = f.name().as_str();
            if !convert::columns().iter().any(|c| c.id == name)
                && !fields().contains(&name)
                && !crate::catalog::is_cloud_system_column(name)
                && !name.starts_with('_')
                && !names.contains(&name)
            {
                names.push(name);
            }
        }
    }
    names.sort_unstable();
    names
}

/// `s` in ASCII upper (or lower) case, borrowed when it already is.
fn ascii_case(s: &str, upper: bool) -> Cow<'_, str> {
    let wrong = |b: &u8| {
        if upper {
            b.is_ascii_lowercase()
        } else {
            b.is_ascii_uppercase()
        }
    };
    if !s.bytes().any(|b| wrong(&b)) {
        Cow::Borrowed(s)
    } else if upper {
        Cow::Owned(s.to_ascii_uppercase())
    } else {
        Cow::Owned(s.to_ascii_lowercase())
    }
}

/// One `dim_totals` row: every request a field of `group` counted, and whether rows were cut.
fn push_total(out: &mut Out, bucket: i64, group: &str, field: &str, total: f64, truncated: bool) {
    out.push(&[
        (C::Bundle, V::S("dim_totals")),
        (C::Bucket, V::I(bucket)),
        (C::FieldName, V::S(field)),
        (C::Value, V::S(group)),
        (C::Requests, V::F(total)),
        (C::Truncated, V::B(truncated)),
    ]);
}

/// `(bucket, value, row)` triples of one field.
type TimedRows<'a, T> = Vec<(i64, Cow<'a, str>, T)>;

/// Timed rows of one field kept to its `keep` values with the most requests over the window.
fn top_timed<'a, T>(
    rows: FastMap<(i64, Cow<'a, str>), T>,
    requests: impl Fn(&T) -> f64,
    keep: usize,
) -> (TimedRows<'a, T>, f64, bool) {
    let mut totals: FastMap<Cow<'a, str>, f64> = FastMap::default();
    for ((_, v), t) in &rows {
        *totals.entry(v.clone()).or_default() += requests(t);
    }
    let total = totals.values().sum();
    let truncated = totals.len() > keep;
    let kept = top_keys(
        totals.into_iter().map(|(v, n)| ((), n, v.into_owned())),
        keep,
    );
    let order: FastMap<&str, usize> = kept
        .iter()
        .enumerate()
        .map(|(at, (_, v))| (v.as_str(), at))
        .collect();
    let mut out: Vec<(usize, i64, Cow<'a, str>, T)> = rows
        .into_iter()
        .filter_map(|((b, v), t)| Some((*order.get(v.as_ref())?, b, v, t)))
        .collect();
    out.sort_unstable_by_key(|r| (r.0, r.1));
    (
        out.into_iter().map(|(_, b, v, t)| (b, v, t)).collect(),
        total,
        truncated,
    )
}

#[inline]
fn json_str_is_plain(s: &str) -> bool {
    !s.bytes().any(|b| b == b'"' || b == b'\\' || b < 0x20)
}

fn append_json_pair(out: &mut String, a: &str, b: &str) {
    if json_str_is_plain(a) && json_str_is_plain(b) {
        out.reserve(a.len() + b.len() + 7);
        out.push_str("[\"");
        out.push_str(a);
        out.push_str("\",\"");
        out.push_str(b);
        out.push_str("\"]");
    } else {
        out.push_str(&serde_json::to_string(&(a, b)).expect("strings serialize"));
    }
}

fn append_json_pair_i64(out: &mut String, a: &str, b: i64) {
    let mut num = [0u8; 24];
    let b_str = std::str::from_utf8(fmt_i64_ascii(b, &mut num)).expect("ASCII digits");
    append_json_pair(out, a, b_str);
}

fn append_json_triple_opt(out: &mut String, a: &str, b: Option<&str>, c: &str) {
    if json_str_is_plain(a) && b.is_none_or(json_str_is_plain) && json_str_is_plain(c) {
        let b_len = b.map_or(4, |s| s.len() + 2);
        out.reserve(a.len() + b_len + c.len() + 8);
        out.push_str("[\"");
        out.push_str(a);
        match b {
            Some(bs) => {
                out.push_str("\",\"");
                out.push_str(bs);
                out.push_str("\",\"");
            }
            None => out.push_str("\",null,\""),
        }
        out.push_str(c);
        out.push_str("\"]");
    } else {
        out.push_str(&serde_json::to_string(&(a, b, c)).expect("strings serialize"));
    }
}

fn extract_ranked<K, T, L>(
    mut rows: Vec<(K, T)>,
    mut order: Vec<(usize, f64, L)>,
    keep: usize,
    cmp_label: impl Fn(&L, &L) -> std::cmp::Ordering,
) -> Vec<(L, T)> {
    rank(
        &mut order,
        |a, b| cmp_f64_desc(a.1, b.1).then_with(|| cmp_label(&a.2, &b.2)),
        keep,
    );
    let mut extract: Vec<(usize, usize)> = order
        .iter()
        .enumerate()
        .map(|(rank_idx, &(row_idx, _, _))| (row_idx, rank_idx))
        .collect();
    extract.sort_unstable_by_key(|b| std::cmp::Reverse(b.0));
    let mut vals: Vec<Option<T>> = (0..order.len()).map(|_| None).collect();
    for (row_idx, rank_idx) in extract {
        vals[rank_idx] = Some(rows.swap_remove(row_idx).1);
    }
    order
        .into_iter()
        .zip(vals)
        .map(|((_, _, label), v)| (label, v.expect("selected row extracted")))
        .collect()
}

fn top_rendered_items<K, T>(
    items: impl IntoIterator<Item = (K, T)>,
    requests: impl Fn(&T) -> f64,
    keep: usize,
    mut format_key: impl FnMut(&K) -> String,
) -> (Vec<(String, T)>, f64, bool) {
    let rows: Vec<(K, T)> = items.into_iter().collect();
    let total: f64 = rows.iter().map(|(_, v)| requests(v)).sum();
    let truncated = rows.len() > keep;
    if keep == 0 || rows.is_empty() {
        return (Vec::new(), total, truncated);
    }
    let order: Vec<(usize, f64, String)> = if rows.len() <= keep {
        rows.iter()
            .enumerate()
            .map(|(idx, (k, v))| (idx, requests(v), format_key(k)))
            .collect()
    } else {
        let mut counts: Vec<f64> = rows.iter().map(|(_, v)| requests(v)).collect();
        let (_, &mut cutoff, _) =
            counts.select_nth_unstable_by(keep - 1, |a, b| cmp_f64_desc(*a, *b));
        rows.iter()
            .enumerate()
            .filter_map(|(idx, (k, v))| {
                let n = requests(v);
                (n >= cutoff).then(|| (idx, n, format_key(k)))
            })
            .collect()
    };
    let kept = extract_ranked(rows, order, keep, Ord::cmp);
    (kept, total, truncated)
}

type RankedArenaRows<K, T> = (Vec<(K, T)>, Vec<(usize, usize, usize)>, f64, bool);

fn top_rendered_items_into<K, T>(
    items: impl IntoIterator<Item = (K, T)>,
    requests: impl Fn(&T) -> f64,
    keep: usize,
    arena: &mut String,
    mut format_key: impl FnMut(&K, &mut String),
) -> RankedArenaRows<K, T> {
    arena.clear();
    let rows: Vec<(K, T)> = items.into_iter().collect();
    let total: f64 = rows.iter().map(|(_, v)| requests(v)).sum();
    let truncated = rows.len() > keep;
    if keep == 0 || rows.is_empty() {
        return (rows, Vec::new(), total, truncated);
    }
    let mut order: Vec<(usize, f64, usize, usize)> = if rows.len() <= keep {
        let mut out = Vec::with_capacity(rows.len());
        for (idx, (k, v)) in rows.iter().enumerate() {
            let start = arena.len();
            format_key(k, arena);
            out.push((idx, requests(v), start, arena.len()));
        }
        out
    } else {
        let mut counts: Vec<f64> = rows.iter().map(|(_, v)| requests(v)).collect();
        let (_, &mut cutoff, _) =
            counts.select_nth_unstable_by(keep - 1, |a, b| cmp_f64_desc(*a, *b));
        let mut out = Vec::new();
        for (idx, (k, v)) in rows.iter().enumerate() {
            let n = requests(v);
            if n >= cutoff {
                let start = arena.len();
                format_key(k, arena);
                out.push((idx, n, start, arena.len()));
            }
        }
        out
    };
    rank(
        &mut order,
        |a, b| cmp_f64_desc(a.1, b.1).then_with(|| arena[a.2..a.3].cmp(&arena[b.2..b.3])),
        keep,
    );
    let kept = order
        .into_iter()
        .map(|(row_idx, _, start, end)| (row_idx, start, end))
        .collect();
    (rows, kept, total, truncated)
}

type DeferredTimedRows<T> = (Vec<String>, Vec<(usize, i64, T)>, f64, bool);
type DeferredTimedArena = (Vec<(usize, usize)>, Vec<(usize, i64, usize)>, f64, bool);
type CityCellKey<'a> = (Option<&'a str>, &'a str);
type PairedCityCells<'a> = FastMap<(i64, Option<&'a str>, &'a str), (MapCell, Option<MapCell>)>;
type CityCellRows<'a> = Vec<((i64, CityCellKey<'a>), MapCell)>;

fn rank_timed_deferred_slice<R, K, A>(
    rows: &[R],
    extract: impl Fn(&R) -> Option<(i64, K, &A)>,
    requests: impl Fn(&A) -> f64,
    keep: usize,
    arena: &mut String,
    mut format_key: impl FnMut(&K, &mut String),
) -> DeferredTimedArena
where
    K: Copy + Eq + std::hash::Hash,
{
    arena.clear();
    let mut totals: FastMap<K, f64> = FastMap::default();
    for r in rows {
        if let Some((_, k, v)) = extract(r) {
            *totals.entry(k).or_default() += requests(v);
        }
    }
    let total: f64 = totals.values().sum();
    let truncated = totals.len() > keep;
    if keep == 0 || totals.is_empty() {
        return (Vec::new(), Vec::new(), total, truncated);
    }
    let mut kept_keys: Vec<(K, f64, usize, usize)> = if totals.len() <= keep {
        let mut out = Vec::with_capacity(totals.len());
        for (k, n) in totals {
            let start = arena.len();
            format_key(&k, arena);
            out.push((k, n, start, arena.len()));
        }
        out
    } else {
        let mut counts: Vec<f64> = totals.values().copied().collect();
        let (_, &mut cutoff, _) =
            counts.select_nth_unstable_by(keep - 1, |a, b| cmp_f64_desc(*a, *b));
        let mut out = Vec::new();
        for (k, n) in totals {
            if n >= cutoff {
                let start = arena.len();
                format_key(&k, arena);
                out.push((k, n, start, arena.len()));
            }
        }
        out
    };
    rank(
        &mut kept_keys,
        |a, b| cmp_f64_desc(a.1, b.1).then_with(|| arena[a.2..a.3].cmp(&arena[b.2..b.3])),
        keep,
    );
    let order: FastMap<K, usize> = kept_keys
        .iter()
        .enumerate()
        .map(|(at, &(k, _, _, _))| (k, at))
        .collect();
    let mut kept_rows: Vec<(usize, i64, usize)> = rows
        .iter()
        .enumerate()
        .filter_map(|(row_idx, r)| {
            let (step, k, _) = extract(r)?;
            Some((*order.get(&k)?, step, row_idx))
        })
        .collect();
    kept_rows.sort_unstable_by_key(|r| (r.0, r.1));
    let labels = kept_keys
        .into_iter()
        .map(|(_, _, start, end)| (start, end))
        .collect();
    (labels, kept_rows, total, truncated)
}

fn top_timed_deferred<K: Copy + Eq + std::hash::Hash, T>(
    items: impl IntoIterator<Item = ((i64, K), T)>,
    requests: impl Fn(&T) -> f64,
    keep: usize,
    mut format_key: impl FnMut(&K) -> String,
) -> DeferredTimedRows<T> {
    let mut rows: Vec<((i64, K), T)> = items.into_iter().collect();
    let mut totals: FastMap<K, f64> = FastMap::default();
    for ((_, k), v) in &rows {
        *totals.entry(*k).or_default() += requests(v);
    }
    let total: f64 = totals.values().sum();
    let truncated = totals.len() > keep;
    if keep == 0 || totals.is_empty() {
        return (Vec::new(), Vec::new(), total, truncated);
    }
    let kept_keys: Vec<(K, String)> = if totals.len() <= keep {
        top_keys(
            totals.into_iter().map(|(k, n)| (k, n, format_key(&k))),
            keep,
        )
    } else {
        let mut counts: Vec<f64> = totals.values().copied().collect();
        let (_, &mut cutoff, _) =
            counts.select_nth_unstable_by(keep - 1, |a, b| cmp_f64_desc(*a, *b));
        top_keys(
            totals
                .into_iter()
                .filter(|&(_, n)| n >= cutoff)
                .map(|(k, n)| (k, n, format_key(&k))),
            keep,
        )
    };
    let order: FastMap<K, usize> = kept_keys
        .iter()
        .enumerate()
        .map(|(at, (k, _))| (*k, at))
        .collect();
    let mut row_order: Vec<(usize, i64, usize)> = rows
        .iter()
        .enumerate()
        .filter_map(|(row_idx, ((step, k), _))| Some((*order.get(k)?, *step, row_idx)))
        .collect();
    row_order.sort_unstable_by_key(|r| (r.0, r.1));
    let mut extract: Vec<(usize, usize)> = row_order
        .iter()
        .enumerate()
        .map(|(out_idx, &(_, _, row_idx))| (row_idx, out_idx))
        .collect();
    extract.sort_unstable_by_key(|b| std::cmp::Reverse(b.0));
    let mut vals: Vec<Option<T>> = (0..row_order.len()).map(|_| None).collect();
    for (row_idx, out_idx) in extract {
        vals[out_idx] = Some(rows.swap_remove(row_idx).1);
    }
    let kept: Vec<(usize, i64, T)> = row_order
        .into_iter()
        .zip(vals)
        .map(|((rank_idx, step, _), v)| (rank_idx, step, v.expect("selected row extracted")))
        .collect();
    let labels = kept_keys.into_iter().map(|(_, s)| s).collect();
    (labels, kept, total, truncated)
}

#[inline]
fn cmp_i64_decimal(a: i64, b: i64) -> std::cmp::Ordering {
    if a == b {
        return std::cmp::Ordering::Equal;
    }
    let mut ab = [0u8; 24];
    let mut bb = [0u8; 24];
    fmt_i64_ascii(a, &mut ab).cmp(fmt_i64_ascii(b, &mut bb))
}

fn top_urls_i64(
    map: FastMap<i64, ElapsedAgg>,
    keep: usize,
    min_requests: f64,
) -> (Vec<(String, ElapsedAgg)>, f64, bool) {
    let total = map.values().map(|u| u.requests).sum();
    let truncated = map.len() > keep;
    let mut items: Vec<(i64, ElapsedAgg)> = map.into_iter().collect();
    if items.len() <= keep {
        items.sort_by(|a, b| {
            cmp_f64_desc(a.1.requests, b.1.requests).then_with(|| cmp_i64_decimal(a.0, b.0))
        });
        return (
            items.into_iter().map(|(k, u)| (k.to_string(), u)).collect(),
            total,
            false,
        );
    }
    let metrics: Vec<(f64, i64, i64, i64)> = items
        .iter()
        .map(|(_, u)| {
            let e_max = if u.elapsed.is_empty() {
                0
            } else {
                u.elapsed.max()
            };
            let e_cnt = u.elapsed.count_f64();
            let e_avg = if e_cnt == 0.0 {
                0
            } else {
                (u.elapsed_sum / e_cnt) as i64
            };
            (u.requests, e_max, e_avg, 0)
        })
        .collect();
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
                    .then_with(|| cmp_i64_decimal(items[i].0, items[j].0))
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
                .then_with(|| cmp_i64_decimal(items[i].0, items[j].0))
        };
        if remaining_quota < unselected.len() {
            unselected.select_nth_unstable_by(remaining_quota - 1, cmp);
        }
        for &idx in unselected.iter().take(remaining_quota) {
            selected[idx] = true;
        }
    }
    let mut kept: Vec<(i64, ElapsedAgg)> = items
        .into_iter()
        .zip(selected)
        .filter_map(|(item, keep)| keep.then_some(item))
        .collect();
    kept.sort_by(|a, b| {
        cmp_f64_desc(a.1.requests, b.1.requests).then_with(|| cmp_i64_decimal(a.0, b.0))
    });
    (
        kept.into_iter().map(|(k, u)| (k.to_string(), u)).collect(),
        total,
        truncated,
    )
}

#[inline]
fn step_bin_slot<'a, const N: usize>(
    bins: &'a mut Vec<(i64, [f64; N])>,
    last: &mut Option<(i64, usize)>,
    step: i64,
) -> &'a mut [f64; N] {
    if let Some((prev_step, idx)) = *last {
        if prev_step == step {
            return &mut bins[idx].1;
        }
    }
    let idx = if let Some(pos) = bins.iter().position(|(s, _)| *s == step) {
        pos
    } else {
        let pos = bins.len();
        bins.push((step, [0.0; N]));
        pos
    };
    *last = Some((step, idx));
    &mut bins[idx].1
}

fn emit_fixed_bins<const N: usize>(
    out: &mut Out,
    bucket: i64,
    field: &str,
    labels: &[&str; N],
    mut bins: Vec<(i64, [f64; N])>,
) {
    let mut totals = [0.0f64; N];
    for (_, counts) in &bins {
        for (i, &c) in counts.iter().enumerate() {
            totals[i] += c;
        }
    }
    let total: f64 = totals.iter().sum();
    let mut order: Vec<usize> = (0..N).filter(|&i| totals[i] > 0.0).collect();
    order.sort_unstable_by(|&a, &b| {
        cmp_f64_desc(totals[a], totals[b]).then_with(|| labels[a].cmp(labels[b]))
    });
    bins.sort_unstable_by_key(|(step, _)| *step);
    push_total(out, bucket, "bins", field, total, false);
    for i in order {
        let value = labels[i];
        for (step, counts) in &bins {
            let n = counts[i];
            if n == 0.0 {
                continue;
            }
            out.push(&[
                (C::Bundle, V::S("bins")),
                (C::Bucket, V::I(*step)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(value)),
                (C::Requests, V::F(n)),
            ]);
        }
    }
}

fn series_row<'b>(
    out: &mut Out,
    bucket: i64,
    field: &str,
    value: &str,
    s: &Series<'b>,
    hist_bufs: &mut [Vec<u8>; 5],
) {
    for (h, buf) in s.hists.iter().zip(hist_bufs.iter_mut()) {
        buf.clear();
        h.encode_into(buf);
    }
    let mut row: RowBuf<'_, 20> = RowBuf::new();
    row.extend_from_slice(&[
        (C::Bundle, V::S("series5")),
        (C::Bucket, V::I(bucket)),
        (C::FieldName, V::S(field)),
        (C::Value, V::S(value)),
        (C::Requests, V::F(s.requests)),
        (C::CacheStateV2Requests, V::F(s.requests)),
        (C::Status5xx, V::F(s.s5)),
        (C::RespBytesSum, V::F(s.bytes)),
        (C::RttSum, V::F(s.rtt.0)),
        (C::RttCount, V::F(s.rtt.1)),
        (C::PlossSum, V::F(s.ploss.0)),
        (C::PlossCount, V::F(s.ploss.1)),
        (C::Label, opt_s(s.label)),
    ]);
    push_hist_bufs(&mut row, &HIST_COLS, hist_bufs.as_slice());
    out.push(row.as_slice());
}

/// `(sample_key, timestamp, batch, row)` of a `sample` row.
type SampleAt = (i64, i64, usize, usize);

#[derive(Default)]
struct CacheValueAgg {
    requests: f64,
    bytes: (f64, f64),
    elapsed: (f64, f64),
}

impl CacheValueAgg {
    #[inline]
    fn add(&mut self, body: Option<f64>, elapsed: Option<f64>, w: f64) {
        self.requests += w;
        if let Some(b) = body {
            self.bytes.0 += b * w;
            self.bytes.1 += w;
        }
        if let Some(e) = elapsed {
            self.elapsed.0 += e * w;
            self.elapsed.1 += w;
        }
    }
}

#[derive(Default)]
struct FilteredDayValue {
    cache: [CacheValueAgg; 7],
    cache_present: u8,
    shield: [f64; 7],
    tls: [f64; 2],
    ipv6: [f64; 2],
}

struct FilteredEntry {
    agg: FilteredAgg,
    days: Vec<(i64, FilteredDayValue)>,
    steps: Vec<(i64, [f64; 5])>,
    recent_days: [u16; 2],
    recent_steps: [u16; 4],
}

impl Default for FilteredEntry {
    fn default() -> Self {
        Self {
            agg: FilteredAgg::default(),
            days: Vec::new(),
            steps: Vec::new(),
            recent_days: [u16::MAX; 2],
            recent_steps: [u16::MAX; 4],
        }
    }
}

#[inline]
fn cached_bucket_idx<V, const N: usize>(
    entries: &[(i64, V)],
    recent: &mut [u16; N],
    key: i64,
) -> Option<usize> {
    for slot in 0..N {
        let idx = recent[slot];
        if idx == u16::MAX {
            break;
        }
        let u = idx as usize;
        if u < entries.len() && entries[u].0 == key {
            if slot > 0 {
                recent[..=slot].rotate_right(1);
            }
            return Some(u);
        }
    }
    let idx = entries.iter().position(|(b, _)| *b == key)?;
    if idx < u16::MAX as usize {
        recent.rotate_right(1);
        recent[0] = idx as u16;
    }
    Some(idx)
}

#[inline]
fn record_recent_bucket<const N: usize>(recent: &mut [u16; N], idx: usize) {
    if idx < u16::MAX as usize {
        recent.rotate_right(1);
        recent[0] = idx as u16;
    }
}

#[derive(Default)]
struct FvMeta {
    counts: FastMap<i64, usize>,
    overflow: bool,
    overflow_reqs: f64,
}

impl FvMeta {
    #[inline]
    fn admit(&mut self, bucket: i64, cap: usize, w: f64) -> bool {
        let count = self.counts.entry(bucket).or_default();
        if *count >= cap {
            self.overflow = true;
            self.overflow_reqs += w;
            return false;
        }
        *count += 1;
        true
    }
}

struct FilteredState<'a> {
    entries: [FastMap<Key<'a>, FilteredEntry>; FILTERED_ROLLUP_FIELDS.len()],
    status_entries: Vec<(Cow<'a, str>, FilteredEntry)>,
    content_type_entries: [Option<FilteredEntry>; CANONICAL_CONTENT_TYPES.len()],
    edge_entries: [Option<FilteredEntry>; 2],
    fv_meta: [[FvMeta; FILTERED_VALUE_METRICS.len()]; FILTERED_ROLLUP_FIELDS.len()],
}

impl<'a> Default for FilteredState<'a> {
    fn default() -> Self {
        Self {
            entries: Default::default(),
            status_entries: Vec::new(),
            content_type_entries: std::array::from_fn(|_| None),
            edge_entries: [None, None],
            fv_meta: std::array::from_fn(|_| std::array::from_fn(|_| FvMeta::default())),
        }
    }
}

impl FilteredEntry {
    #[allow(clippy::too_many_arguments)]
    #[inline]
    fn add_fv(
        &mut self,
        day: i64,
        step: i64,
        cache_idx: u8,
        is_shield: bool,
        proto_idx: u8,
        tls_idx: Option<u8>,
        ipv6_idx: Option<u8>,
        body_opt: Option<f64>,
        tp_elapsed: Option<f64>,
        caps: &[usize; FILTERED_VALUE_METRICS.len()],
        meta: &mut [FvMeta; FILTERED_VALUE_METRICS.len()],
        w: f64,
    ) {
        let day_idx = cached_bucket_idx(&self.days, &mut self.recent_days, day);
        if let Some(idx) = day_idx {
            let dv = &mut self.days[idx].1;
            let bit = 1u8 << cache_idx;
            if dv.cache_present & bit != 0 {
                dv.cache[cache_idx as usize].add(body_opt, tp_elapsed, w);
            } else if meta[0].admit(day, caps[0], w) {
                dv.cache_present |= bit;
                dv.cache[cache_idx as usize].add(body_opt, tp_elapsed, w);
            }
            if is_shield {
                let c = &mut dv.shield[cache_idx as usize];
                if *c > 0.0 || meta[1].admit(day, caps[1], w) {
                    *c += w;
                }
            }
            if let Some(ti) = tls_idx {
                let c = &mut dv.tls[ti as usize];
                if *c > 0.0 || meta[3].admit(day, caps[3], w) {
                    *c += w;
                }
            }
            if let Some(ii) = ipv6_idx {
                let c = &mut dv.ipv6[ii as usize];
                if *c > 0.0 || meta[4].admit(day, caps[4], w) {
                    *c += w;
                }
            }
        } else {
            let mut dv = FilteredDayValue::default();
            let mut any = false;
            if meta[0].admit(day, caps[0], w) {
                dv.cache_present = 1u8 << cache_idx;
                dv.cache[cache_idx as usize].add(body_opt, tp_elapsed, w);
                any = true;
            }
            if is_shield && meta[1].admit(day, caps[1], w) {
                dv.shield[cache_idx as usize] = w;
                any = true;
            }
            if let Some(ti) = tls_idx {
                if meta[3].admit(day, caps[3], w) {
                    dv.tls[ti as usize] = w;
                    any = true;
                }
            }
            if let Some(ii) = ipv6_idx {
                if meta[4].admit(day, caps[4], w) {
                    dv.ipv6[ii as usize] = w;
                    any = true;
                }
            }
            if any {
                self.days.push((day, dv));
                record_recent_bucket(&mut self.recent_days, self.days.len() - 1);
            }
        }
        let step_idx = cached_bucket_idx(&self.steps, &mut self.recent_steps, step);
        if let Some(idx) = step_idx {
            let c = &mut self.steps[idx].1[proto_idx as usize];
            if *c > 0.0 || meta[2].admit(step, caps[2], w) {
                *c += w;
            }
        } else if meta[2].admit(step, caps[2], w) {
            let mut counts = [0.0f64; 5];
            counts[proto_idx as usize] = w;
            self.steps.push((step, counts));
            record_recent_bucket(&mut self.recent_steps, self.steps.len() - 1);
        }
    }
}

type NetSeriesCityKey<'a> = (i64, (u8, Option<&'a str>, &'a str));

struct FilteredNetMaps<'a> {
    statuses: Vec<String>,
    country: FastMap<(u8, &'a str), FilteredNetRtt<'a>>,
    asn: FastMap<(u8, i64), FilteredNetRtt<'a>>,
    pop: FastMap<(u8, Cow<'a, str>), FilteredNetFull<'a>>,
    proto: FastMap<(u8, &'a str), FilteredNetRtt<'a>>,
    q_overall: [Option<FilteredNetBase<'a>>; FILTERED_NET_STATUS_K],
    q_region: FastMap<(u8, &'a str, &'a str), FilteredNetBase<'a>>,
    q_asn: FastMap<(u8, i64), FilteredNetBase<'a>>,
    t_overall: [Option<FilteredNetRtt<'a>>; FILTERED_NET_STATUS_K],
    t_proto: FastMap<(u8, &'a str), FilteredNetRtt<'a>>,
    t_connection: [[Option<FilteredNetBase<'a>>; 3]; FILTERED_NET_STATUS_K],
    s_overall_steps: Vec<i64>,
    s_overall: Vec<[Option<FilteredNetSeriesAgg<'a>>; FILTERED_NET_STATUS_K]>,
    s_asn: FastMap<(i64, (u8, i64)), FilteredNetSeriesAgg<'a>>,
    s_city:
        FastMap<NetSeriesCityKey<'a>, (FilteredNetSeriesAgg<'a>, Option<FilteredNetSeriesAgg<'a>>)>,
    net_overflow: [bool; FILTERED_NET_GROUP_FIELDS.len()],
    net_overflow_reqs: [f64; FILTERED_NET_GROUP_FIELDS.len()],
    series_overflow: [bool; FILTERED_NET_SERIES_FIELDS.len()],
    series_overflow_reqs: [f64; FILTERED_NET_SERIES_FIELDS.len()],
}

impl<'a> FilteredNetMaps<'a> {
    fn with_capacity(cap: usize) -> Self {
        Self {
            statuses: Vec::with_capacity(FILTERED_NET_STATUS_K),
            country: FastMap::with_capacity_and_hasher(cap.min(64), Default::default()),
            asn: FastMap::with_capacity_and_hasher(cap, Default::default()),
            pop: FastMap::with_capacity_and_hasher(cap.min(64), Default::default()),
            proto: FastMap::with_capacity_and_hasher(cap.min(8), Default::default()),
            q_overall: std::array::from_fn(|_| None),
            q_region: FastMap::with_capacity_and_hasher(cap.min(64), Default::default()),
            q_asn: FastMap::with_capacity_and_hasher(cap, Default::default()),
            t_overall: std::array::from_fn(|_| None),
            t_proto: FastMap::with_capacity_and_hasher(cap.min(8), Default::default()),
            t_connection: std::array::from_fn(|_| std::array::from_fn(|_| None)),
            s_overall_steps: Vec::with_capacity(cap.min(128)),
            s_overall: Vec::with_capacity(cap.min(128)),
            s_asn: FastMap::with_capacity_and_hasher(cap, Default::default()),
            s_city: FastMap::with_capacity_and_hasher(cap, Default::default()),
            net_overflow: [false; FILTERED_NET_GROUP_FIELDS.len()],
            net_overflow_reqs: [0.0; FILTERED_NET_GROUP_FIELDS.len()],
            series_overflow: [false; FILTERED_NET_SERIES_FIELDS.len()],
            series_overflow_reqs: [0.0; FILTERED_NET_SERIES_FIELDS.len()],
        }
    }
}

impl<'a> Default for FilteredNetMaps<'a> {
    fn default() -> Self {
        Self {
            statuses: Vec::new(),
            country: FastMap::default(),
            asn: FastMap::default(),
            pop: FastMap::default(),
            proto: FastMap::default(),
            q_overall: std::array::from_fn(|_| None),
            q_region: FastMap::default(),
            q_asn: FastMap::default(),
            t_overall: std::array::from_fn(|_| None),
            t_proto: FastMap::default(),
            t_connection: std::array::from_fn(|_| std::array::from_fn(|_| None)),
            s_overall_steps: Vec::new(),
            s_overall: Vec::new(),
            s_asn: FastMap::default(),
            s_city: FastMap::default(),
            net_overflow: [false; FILTERED_NET_GROUP_FIELDS.len()],
            net_overflow_reqs: [0.0; FILTERED_NET_GROUP_FIELDS.len()],
            series_overflow: [false; FILTERED_NET_SERIES_FIELDS.len()],
            series_overflow_reqs: [0.0; FILTERED_NET_SERIES_FIELDS.len()],
        }
    }
}

impl<'a> FilteredNetMaps<'a> {
    #[inline]
    fn s_overall_slot(&mut self, step: i64) -> usize {
        if let Some(&last) = self.s_overall_steps.last() {
            if last == step {
                return self.s_overall_steps.len() - 1;
            }
        }
        if let Some(pos) = self.s_overall_steps.iter().position(|&s| s == step) {
            pos
        } else {
            let pos = self.s_overall_steps.len();
            self.s_overall_steps.push(step);
            self.s_overall.push(std::array::from_fn(|_| None));
            pos
        }
    }

    fn mark_net_overflow(&mut self, idx: usize, w: f64) {
        self.net_overflow[idx] = true;
        self.net_overflow_reqs[idx] += w;
    }

    fn mark_series_overflow(&mut self, idx: usize, w: f64) {
        self.series_overflow[idx] = true;
        self.series_overflow_reqs[idx] += w;
    }
}

struct FilteredOriginMaps<'a> {
    statuses: Vec<String>,
    overall: [Option<Origin>; FILTERED_NET_STATUS_K],
    edge: [[Option<OriginSlim>; ORIGIN_LEGS.len()]; FILTERED_NET_STATUS_K],
    pop: FastMap<(u8, Cow<'a, str>), OriginSlim>,
    oip: FastMap<(u8, Cow<'a, str>), FilteredOriginIp>,
    url: FastMap<(u8, Cow<'a, str>), OriginSlim>,
    ost: FastMap<(u8, i64), f64>,
    s_overall_steps: Vec<i64>,
    s_overall: Vec<[Option<FilteredOriginSeriesAgg>; FILTERED_NET_STATUS_K]>,
    origin_overflow: [bool; FILTERED_ORIGIN_FIELDS.len()],
    origin_overflow_reqs: [f64; FILTERED_ORIGIN_FIELDS.len()],
    series_overflow: [bool; FILTERED_ORIGIN_SERIES_FIELDS.len()],
    series_overflow_reqs: [f64; FILTERED_ORIGIN_SERIES_FIELDS.len()],
}

impl<'a> FilteredOriginMaps<'a> {
    fn with_capacity(cap: usize) -> Self {
        Self {
            statuses: Vec::with_capacity(FILTERED_NET_STATUS_K),
            overall: std::array::from_fn(|_| None),
            edge: std::array::from_fn(|_| std::array::from_fn(|_| None)),
            pop: FastMap::with_capacity_and_hasher(cap.min(64), Default::default()),
            oip: FastMap::with_capacity_and_hasher(cap.min(64), Default::default()),
            url: FastMap::with_capacity_and_hasher(cap, Default::default()),
            ost: FastMap::with_capacity_and_hasher(cap.min(64), Default::default()),
            s_overall_steps: Vec::with_capacity(cap.min(128)),
            s_overall: Vec::with_capacity(cap.min(128)),
            origin_overflow: [false; FILTERED_ORIGIN_FIELDS.len()],
            origin_overflow_reqs: [0.0; FILTERED_ORIGIN_FIELDS.len()],
            series_overflow: [false; FILTERED_ORIGIN_SERIES_FIELDS.len()],
            series_overflow_reqs: [0.0; FILTERED_ORIGIN_SERIES_FIELDS.len()],
        }
    }

    #[inline]
    fn s_overall_slot(&mut self, step: i64) -> usize {
        if let Some(&last) = self.s_overall_steps.last() {
            if last == step {
                return self.s_overall_steps.len() - 1;
            }
        }
        if let Some(pos) = self.s_overall_steps.iter().position(|&s| s == step) {
            pos
        } else {
            let pos = self.s_overall_steps.len();
            self.s_overall_steps.push(step);
            self.s_overall.push(std::array::from_fn(|_| None));
            pos
        }
    }

    fn mark_origin_overflow(&mut self, idx: usize, w: f64) {
        self.origin_overflow[idx] = true;
        self.origin_overflow_reqs[idx] += w;
    }

    fn mark_series_overflow(&mut self, idx: usize, w: f64) {
        self.series_overflow[idx] = true;
        self.series_overflow_reqs[idx] += w;
    }
}

impl<'a> Default for FilteredOriginMaps<'a> {
    fn default() -> Self {
        Self::with_capacity(0)
    }
}

struct FilteredPerfMaps<'a> {
    statuses: Vec<String>,
    url: FastMap<(u8, Cow<'a, str>), ElapsedAgg>,
    asn_i: FastMap<(u8, i64), ElapsedAgg>,
    asn: FastMap<(u8, Cow<'a, str>), ElapsedAgg>,
    ttl_buckets: [[f64; 4]; FILTERED_NET_STATUS_K],
    waterfall: [Option<FilteredPerfWaterfall>; FILTERED_NET_STATUS_K],
    s_waterfall_steps: Vec<i64>,
    s_waterfall: Vec<[Option<FilteredPerfWaterfall>; FILTERED_NET_STATUS_K]>,
    perf_overflow: [bool; FILTERED_PERF_FIELDS.len()],
    perf_overflow_reqs: [f64; FILTERED_PERF_FIELDS.len()],
    series_overflow: [bool; FILTERED_PERF_SERIES_FIELDS.len()],
    series_overflow_reqs: [f64; FILTERED_PERF_SERIES_FIELDS.len()],
}

impl<'a> FilteredPerfMaps<'a> {
    fn with_capacity(cap: usize) -> Self {
        Self {
            statuses: Vec::with_capacity(FILTERED_NET_STATUS_K),
            url: FastMap::with_capacity_and_hasher(cap, Default::default()),
            asn_i: FastMap::with_capacity_and_hasher(cap.min(64), Default::default()),
            asn: FastMap::default(),
            ttl_buckets: [[0.0; 4]; FILTERED_NET_STATUS_K],
            waterfall: std::array::from_fn(|_| None),
            s_waterfall_steps: Vec::with_capacity(cap.min(128)),
            s_waterfall: Vec::with_capacity(cap.min(128)),
            perf_overflow: [false; FILTERED_PERF_FIELDS.len()],
            perf_overflow_reqs: [0.0; FILTERED_PERF_FIELDS.len()],
            series_overflow: [false; FILTERED_PERF_SERIES_FIELDS.len()],
            series_overflow_reqs: [0.0; FILTERED_PERF_SERIES_FIELDS.len()],
        }
    }

    #[inline]
    fn s_waterfall_slot(&mut self, step: i64) -> usize {
        if let Some(&last) = self.s_waterfall_steps.last() {
            if last == step {
                return self.s_waterfall_steps.len() - 1;
            }
        }
        if let Some(pos) = self.s_waterfall_steps.iter().position(|&s| s == step) {
            pos
        } else {
            let pos = self.s_waterfall_steps.len();
            self.s_waterfall_steps.push(step);
            self.s_waterfall.push(std::array::from_fn(|_| None));
            pos
        }
    }

    fn mark_perf_overflow(&mut self, idx: usize, w: f64) {
        self.perf_overflow[idx] = true;
        self.perf_overflow_reqs[idx] += w;
    }

    fn mark_series_overflow(&mut self, idx: usize, w: f64) {
        self.series_overflow[idx] = true;
        self.series_overflow_reqs[idx] += w;
    }
}

impl<'a> Default for FilteredPerfMaps<'a> {
    fn default() -> Self {
        Self::with_capacity(0)
    }
}

fn filtered_proto_bucket_idx(raw: Option<&str>) -> u8 {
    let trimmed = raw.unwrap_or("").trim();
    if trimmed.is_empty() || trimmed == "-" || trimmed.eq_ignore_ascii_case("null") {
        return 0;
    }
    if starts_with_ci(trimmed, "HTTP/3")
        || trimmed.eq_ignore_ascii_case("H3")
        || matches!(trimmed, "3" | "3.0")
    {
        1
    } else if trimmed.eq_ignore_ascii_case("HTTP/2")
        || trimmed.eq_ignore_ascii_case("HTTP/2.0")
        || trimmed.eq_ignore_ascii_case("H2")
        || matches!(trimmed, "2" | "2.0")
    {
        2
    } else if trimmed.eq_ignore_ascii_case("HTTP/1.1") || trimmed == "1.1" {
        3
    } else {
        4
    }
}

fn filtered_tls_state_idx(col: Option<FieldCol<'_>>, i: usize) -> Option<u8> {
    match col? {
        FieldCol::S(a) => {
            if !a.is_valid(i) {
                return None;
            }
            let raw = a.value(i);
            if raw.is_empty() {
                return Some(0);
            }
            let trimmed = raw.trim();
            if trimmed.is_empty() || trimmed == "-" || trimmed.eq_ignore_ascii_case("null") {
                None
            } else {
                Some(1)
            }
        }
        FieldCol::B(a) => a.is_valid(i).then(|| u8::from(a.value(i))),
        _ => None,
    }
}

fn filtered_bool_state_idx(col: Option<FieldCol<'_>>, i: usize) -> Option<u8> {
    match col? {
        FieldCol::B(a) => a.is_valid(i).then(|| u8::from(a.value(i))),
        FieldCol::S(a) => {
            if !a.is_valid(i) {
                return None;
            }
            let trimmed = a.value(i).trim();
            if trimmed.eq_ignore_ascii_case("true") {
                Some(1)
            } else if trimmed.eq_ignore_ascii_case("false") {
                Some(0)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// The v3 rows (`dims`, `series5`, `series1`, `bins`, `assets`, `asset_urls`, `transport`,
/// `origin`, `urls`, `quality`, `filtered_rollups`, `filtered_value`, `filtered_net`,
/// `filtered_net_series`, `filtered_origin`, `filtered_origin_series`, `filtered_perf`,
/// `filtered_perf_series`, and their `dim_totals`) in
/// one pass over the rows, returning `sample` rows in order for [`write_sample`].
fn write_v3<'a>(
    rows: &[Rows<'a>],
    bucket: i64,
    out: &mut Out,
    filter_cols: &[[Option<FieldCol<'a>>; FILTERED_ROLLUP_FIELDS.len()]],
    status_pivot: Option<&Pivot<'a>>,
) -> (
    Vec<SampleAt>,
    FilteredState<'a>,
    FilteredNetMaps<'a>,
    FilteredOriginMaps<'a>,
    FilteredPerfMaps<'a>,
) {
    const FIELD_DIMS: [&str; 5] = ["pop", "oip", "edge", "backend", "region"];
    debug_assert_eq!(FIELD_DIMS[0], "pop");
    debug_assert_eq!(FIELD_DIMS[2], "edge");
    let mut dims: Vec<DimTable<'a>> = DIMS.iter().map(|_| DimTable::default()).collect();
    let mut edge_dims: [Option<Dim<'a>>; 2] = [None, None];
    let dim_at = |name: &str| DIMS.iter().position(|d| *d == name).expect("a dim");
    let (country_at, asn_at, city_at, proto_at, edge_at) = (
        dim_at("country"),
        dim_at("asn"),
        dim_at("city"),
        dim_at("proto"),
        dim_at("edge"),
    );
    let field_at = FIELD_DIMS.map(dim_at);
    let mut by_proto: FastMap<(i64, Cow<str>), Series> = FastMap::default();
    let mut by_asn: FastMap<(i64, i64), Series> = FastMap::default();
    let mut header_bins: Vec<(i64, [f64; HEADER_BINS.len()])> = Vec::new();
    let mut last_header_step: Option<(i64, usize)> = None;
    let mut bot_bins: FastMap<(i64, Cow<str>), f64> = FastMap::default();
    let mut conn_reuse_bins: Vec<(i64, [f64; CONN_REUSE_BINS.len()])> = Vec::new();
    let mut last_conn_reuse_step: Option<(i64, usize)> = None;
    // `[status, asset_type, cache, encoding_norm, compressed, compressible, rule_version]`.
    type AssetStatusKey<'k> = (Option<i64>, &'k str, Cow<'k, str>, &'k str, bool, bool);
    let mut assets_by_status: FastMap<AssetStatusKey<'_>, Asset> = FastMap::default();
    // Max-heap of the smallest distinct sample keys: (key, ts, batch, row).
    let mut sample: std::collections::BinaryHeap<SampleAt> =
        std::collections::BinaryHeap::with_capacity(SAMPLE_K + 1);
    let mut sample_seen: FastMap<i64, ()> = FastMap::default();
    let mut by_transport: FastMap<Cow<str>, Transport> = FastMap::default();
    let mut by_connection: [Option<TransportBase>; 3] = [None, None, None];
    let mut origin_all = Origin::default();
    let mut origin_legs: [Option<OriginSlim>; ORIGIN_LEGS.len()] = [None, None, None];
    let mut origin_pops: FastMap<Cow<str>, OriginSlim> = FastMap::default();
    let mut origin_series: Vec<(i64, [OriginSeries; ORIGIN_LEGS.len()])> = Vec::new();
    let mut last_origin_minute: Option<(i64, usize)> = None;
    let mut by_url: FastMap<Cow<str>, UrlAgg> = FastMap::default();
    let mut by_raw_asn_i: FastMap<i64, ElapsedAgg> = FastMap::default();
    let mut by_raw_asn: FastMap<Key<'a>, ElapsedAgg> = FastMap::default();
    let mut ttl_buckets: [f64; 4] = [0.0; 4];
    let mut city_cells: PairedCityCells<'_> = FastMap::default();
    let mut quality = Quality::default();
    let mut quality_regions: FastMap<(&str, &str), Quality> = FastMap::default();
    let mut quality_asns: FastMap<i64, Quality> = FastMap::default();
    let mut filtered_state = FilteredState::default();
    let mut status_entries: Vec<Option<FilteredEntry>> = status_pivot
        .map(|p| (0..p.values.len()).map(|_| None).collect())
        .unwrap_or_default();
    let mut net_maps = if status_pivot.is_some() {
        let total_rows = rows.iter().map(|r| r.live_rows.len()).sum::<usize>();
        FilteredNetMaps::with_capacity(total_rows.min(512))
    } else {
        FilteredNetMaps::default()
    };
    let mut origin_maps = if status_pivot.is_some() {
        let total_rows = rows.iter().map(|r| r.live_rows.len()).sum::<usize>();
        FilteredOriginMaps::with_capacity(total_rows.min(512))
    } else {
        FilteredOriginMaps::default()
    };
    let mut perf_maps = if status_pivot.is_some() {
        let total_rows = rows.iter().map(|r| r.live_rows.len()).sum::<usize>();
        FilteredPerfMaps::with_capacity(total_rows.min(512))
    } else {
        FilteredPerfMaps::default()
    };
    let mut proto_bucket_cache: [(&'a str, u8); KEY_CACHE_LEN] = [("", 0); KEY_CACHE_LEN];
    let mut ct_cache: [(&'a str, Option<u8>); KEY_CACHE_LEN] = [("", None); KEY_CACHE_LEN];
    let mut pop_keys: Vec<Key<'a>> = Vec::new();
    let mut pivot_to_net: Vec<Option<u8>> = Vec::new();
    if let Some(pivot) = status_pivot {
        pivot_to_net.reserve(pivot.values.len());
        for value in &pivot.values {
            if !value.is_empty() && net_maps.statuses.len() < FILTERED_NET_STATUS_K {
                pivot_to_net.push(Some(net_maps.statuses.len() as u8));
                let owned = value.as_ref().to_owned();
                origin_maps.statuses.push(owned.clone());
                perf_maps.statuses.push(owned.clone());
                net_maps.statuses.push(owned);
            } else {
                pivot_to_net.push(None);
            }
        }
    }
    debug_assert_eq!(FILTERED_ROLLUP_FIELDS[0], "status");
    let fv_caps: [[usize; FILTERED_VALUE_METRICS.len()]; FILTERED_ROLLUP_FIELDS.len()] =
        std::array::from_fn(|k| {
            std::array::from_fn(|m| {
                filtered_value_cap(FILTERED_VALUE_FIELDS[k * FILTERED_VALUE_METRICS.len() + m])
            })
        });

    for (at, r) in rows.iter().enumerate() {
        let c = &r.net;
        let connection: Option<&StringArray> = col(r.batch, "transport");
        let source: Option<&StringArray> = col(r.batch, "_fla_source_fields_v1");
        let mut previous_source = None;
        let mut retrans_captured = false;
        let field_cols = FIELD_DIMS.map(|d| FieldCol::resolve(r.batch, d));
        let filter_cols = &filter_cols[at];
        let pop_col = field_cols[0];
        let pop_str_col: Option<(&StringArray, bool)> = match pop_col {
            Some(FieldCol::S(a)) => Some((a, a.null_count() == 0)),
            _ => None,
        };
        let oip_str_col: Option<(&StringArray, bool)> = match field_cols[1] {
            Some(FieldCol::S(a)) => Some((a, a.null_count() == 0)),
            _ => None,
        };
        let pop_filter_same = matches!(
            (pop_str_col, filter_cols[2]),
            (Some((a, _)), Some(FieldCol::S(b))) if std::ptr::eq(a, b)
        );
        let edge_bool_is_redge = matches!(
            field_cols[2],
            Some(FieldCol::B(b)) if r.edge.is_some_and(|a| std::ptr::eq(a, b))
        );
        let edge_filter_is_redge = matches!(
            filter_cols[EDGE_ROLLUP_IDX],
            Some(FieldCol::B(b)) if r.edge.is_some_and(|a| std::ptr::eq(a, b))
        );
        let status_filter_is_rstatus = matches!(
            filter_cols[0],
            Some(FieldCol::I(b)) if r.status.is_some_and(|a| std::ptr::eq(a, b))
        );
        let country_is_plain = matches!(
            (c.country.0.as_slice(), filter_cols[3]),
            ([a], Some(FieldCol::S(b))) if std::ptr::eq(*a, b)
        );
        let proto_is_filter_col = matches!(
            (c.proto.0.as_slice(), filter_cols[4]),
            ([a], Some(FieldCol::S(b))) if std::ptr::eq(*a, b)
        );
        let edge_filter_no_nulls =
            matches!(filter_cols[EDGE_ROLLUP_IDX], Some(FieldCol::B(a)) if a.null_count() == 0);
        let (url_col, asn_col, tls_col, ipv6_col) = (
            FieldCol::resolve(r.batch, "url"),
            FieldCol::resolve(r.batch, "asn"),
            FieldCol::resolve(r.batch, "tls"),
            FieldCol::resolve(r.batch, "is_ipv6"),
        );
        let url_is_plain = matches!(
            (c.url.0.as_slice(), url_col),
            ([a], Some(FieldCol::S(b))) if std::ptr::eq(*a, b)
        );
        let asn_is_plain = matches!(
            (c.asn.0.as_slice(), asn_col),
            ([(AnyNum::I(a), scale)], Some(FieldCol::I(b)))
                if *scale == 1.0
                    && r.asn.is_some_and(|ra| std::ptr::eq(ra, b))
                    && std::ptr::eq(*a, b)
        );
        for &i in &r.live_rows {
            let w = r.row_weight(i);
            let marker = cell(source, i);
            if marker != previous_source {
                previous_source = marker;
                retrans_captured = marker
                    .is_some_and(|value| crate::catalog::source_marker_has_field(value, "retrans"));
            }
            let ts = r.ts.value(i);
            let step = ts.div_euclid(SERIES_STEP_MS) * SERIES_STEP_MS;
            let status = cell(r.status, i);
            let edge = cell(r.edge, i);
            let ttfb = cell(r.ttfb, i);
            let elapsed = cell(r.elapsed, i);
            let ottfb = cell(r.ottfb, i);
            let rtt = c.rtt.get(i).map(|v| v.round() as i64);
            let as_name = c.as_name.get(i, false);
            let (country, city) = (c.country.get(i, false), c.city.get(i, false));
            let region = country.map(|_| c.region.get(i, false).unwrap_or("Unknown"));
            let proto_raw = c.proto.get(i, false);
            let raw_retrans = c.retrans.get(i);
            let body_opt = c.body.get(i);
            let body = body_opt.map_or(0, |v| v as i64);
            let tp_elapsed = c.tp_elapsed.get(i);
            let raw_asn = if asn_is_plain { cell(r.asn, i) } else { None };
            let asn_val = if asn_is_plain {
                raw_asn.unwrap_or(0)
            } else {
                c.asn.get(i).map_or(0, |v| v as i64)
            };
            let pop_single: Option<&str> = pop_str_col.and_then(|(a, no_nulls)| {
                if no_nulls || a.is_valid(i) {
                    let s = a.value(i);
                    (!s.is_empty()).then_some(s)
                } else {
                    None
                }
            });
            pop_keys.clear();
            if pop_str_col.is_none() {
                if let Some(col) = &pop_col {
                    col.for_each_key(i, true, |key| pop_keys.push(key));
                }
            }
            let n = Net {
                status,
                s5: status.is_some_and(|s| (500..=599).contains(&s)),
                cache: r.cache_state(i),
                bytes: cell(r.resp_bytes, i).unwrap_or(0),
                lat_us: ottfb.map(|v| v as f64).or_else(|| ttfb.map(|t| t * 1e6)),
                ost: cell(r.ost, i),
                rtt,
                ploss: c.ploss.get(i),
                cwnd: c.cwnd.get(i),
                rttvar: c.rttvar.get(i),
                retrans: raw_retrans.is_some_and(|v| v > 0.0),
                geo: c.lat.get(i).zip(c.lon.get(i)),
                metro: c.metro.get(i).and_then(|v| {
                    let n = v.trunc();
                    (n > 0.0 && n == v && n <= i64::MAX as f64).then_some(n as i64)
                }),
                as_name,
                country: country.unwrap_or("Unknown"),
                city: city.unwrap_or("Unknown"),
                proto: proto_raw.unwrap_or("Other"),
                asn: asn_val,
                lat: [
                    lat(ttfb_us(ttfb)),
                    lat(elapsed),
                    lat(rtt),
                    lat(ottfb),
                    lat(cell(r.ottlb, i)),
                ],
            };

            for (fi, (k, col)) in field_at.iter().zip(&field_cols).enumerate() {
                if fi == 0 && pop_str_col.is_some() {
                    if let Some(p) = pop_single {
                        dims[*k]
                            .get_or_insert_mut(DimKey::K(Key::S(p)))
                            .add(&n, false, false, w);
                    }
                } else if fi == 0 {
                    for &key in &pop_keys {
                        dims[*k]
                            .get_or_insert_mut(DimKey::K(key))
                            .add(&n, false, false, w);
                    }
                } else if fi == 2 && edge_bool_is_redge {
                    if let Some(b) = edge {
                        edge_dims[usize::from(b)]
                            .get_or_insert_with(Dim::default)
                            .add(&n, false, false, w);
                    }
                } else if let Some(col) = col {
                    col.for_each_key(i, true, |key| {
                        if fi == 2 {
                            if let Key::B(b) = key {
                                edge_dims[usize::from(b)]
                                    .get_or_insert_with(Dim::default)
                                    .add(&n, false, false, w);
                                return;
                            }
                        }
                        dims[*k]
                            .get_or_insert_mut(DimKey::K(key))
                            .add(&n, false, false, w);
                    });
                }
            }
            dims[country_at]
                .get_or_insert_mut(DimKey::K(Key::S(n.country)))
                .add(&n, false, false, w);
            dims[asn_at]
                .get_or_insert_mut(DimKey::K(Key::I(n.asn)))
                .add(&n, false, true, w);
            dims[city_at]
                .get_or_insert_mut(DimKey::City(n.country, n.city))
                .add(&n, true, false, w);
            dims[proto_at]
                .get_or_insert_mut(DimKey::K(Key::S(n.proto)))
                .add(&n, false, false, w);

            by_proto
                .entry((step, Cow::Borrowed(n.proto)))
                .or_default()
                .add(&n, false, w);
            by_asn.entry((step, n.asn)).or_default().add(&n, true, w);
            if let Some(city) = city {
                let (all, metro) = city_cells.entry((step, country, city)).or_default();
                all.add(&n, w);
                if n.metro.is_some() {
                    metro.get_or_insert_with(MapCell::default).add(&n, w);
                }
            }

            quality.requests += w;
            if let Some(e) = tp_elapsed.filter(|e| *e > 0.0) {
                quality.throughput.0 += (body_opt.unwrap_or(0.0) * 8.0 / e) * w;
                quality.throughput.1 += w;
            }
            if let (Some(country), Some(region)) = (country, region) {
                let q = quality_regions.entry((country, region)).or_default();
                q.requests += w;
                if let Some(r) = n.rtt {
                    q.rtt.0 += r as f64 * w;
                    q.rtt.1 += w;
                }
            }
            let (client_ploss, client_rttvar) = (c.client_ploss.get(i), c.client_rttvar.get(i));
            if client_ploss.is_some() || client_rttvar.is_some() {
                let q = quality_asns.entry(n.asn).or_default();
                q.requests += w;
                if let Some(p) = client_ploss {
                    q.ploss.0 += p * w;
                    q.ploss.1 += w;
                }
                if let Some(v) = client_rttvar {
                    q.rttvar.0 += v * w;
                    q.rttvar.1 += w;
                }
            }

            if let Some(h) = c.header.get(i) {
                step_bin_slot(&mut header_bins, &mut last_header_step, step)[header_bin_idx(h)] +=
                    w;
            }
            if let Some(cr) = c.conn_requests.get(i).filter(|&v| v.is_finite() && v > 0.0) {
                step_bin_slot(&mut conn_reuse_bins, &mut last_conn_reuse_step, step)
                    [conn_reuse_bin_idx(cr)] += w;
            }
            if let Some(sig) = cell(c.waf_sig, i) {
                for_each_verified_bot(sig, |bot| {
                    *bot_bins.entry((step, Cow::Borrowed(bot))).or_default() += w;
                });
            }

            let url = c.url.get(i, false);
            let path = asset_path(url.unwrap_or(""));
            let encoding = c.encoding.get(i, true);
            let (asset_type, is_cmpr) = classify_url_ext(path);
            let (cache_raw, cache_state_net) = r.net_cache_state(i, true);
            let cache_key = match cache_raw {
                None => Cow::Borrowed("UNKNOWN"),
                Some(s) if s.eq_ignore_ascii_case("HIT") => Cow::Borrowed("HIT"),
                Some(s) if s.eq_ignore_ascii_case("MISS") => Cow::Borrowed("MISS"),
                Some(s) if s.eq_ignore_ascii_case("PASS") => Cow::Borrowed("PASS"),
                Some(s) if s.eq_ignore_ascii_case("SYNTH") => Cow::Borrowed("SYNTH"),
                Some(s) if s.eq_ignore_ascii_case("ERROR") => Cow::Borrowed("ERROR"),
                Some(s) if s.eq_ignore_ascii_case("UNKNOWN") => Cow::Borrowed("UNKNOWN"),
                Some(s) => ascii_case(s, true),
            };
            let (enc_norm, is_comp) = classify_encoding(encoding);
            let ttfb_ms = c.ttfb_ms.get(i).unwrap_or(0.0);
            let origin = c.origin_ms.get(i).unwrap_or(0.0);
            let origin_req = if origin > 0.0 { w } else { 0.0 };
            let s = assets_by_status
                .entry((status, asset_type, cache_key, enc_norm, is_comp, is_cmpr))
                .or_default();
            s.requests += w;
            s.bytes += body as f64 * w;
            s.ttfb_ms += ttfb_ms * w;
            s.origin_ms += origin * w;
            s.origin_requests += origin_req;

            let ottlb = cell(r.ottlb, i);
            let origin_lat = if ottfb.is_none() && n.cache.no_origin() {
                None
            } else {
                lat(n.lat_us.map(|v| v.round() as i64))
            };
            let elapsed_lat = n.lat[1];
            let (t_rtt, rate) = (
                lat(c.transport_rtt.get(i).map(|v| v.round() as i64)),
                c.delivery.get(i),
            );
            let transport_proto = c.transport_proto.get(i, false).unwrap_or("Unknown");
            by_transport
                .entry(Cow::Borrowed(transport_proto))
                .or_default()
                .add(body, t_rtt, n.ploss, rate, raw_retrans, w);
            let conn_idx = match cell(connection, i) {
                Some("tcp") => 0usize,
                Some("quic") => 1usize,
                _ => 2usize,
            };
            let retrans = (conn_idx == 0 && retrans_captured)
                .then(|| c.captured_retrans.counter(i))
                .flatten();
            by_connection[conn_idx]
                .get_or_insert_with(TransportBase::default)
                .add_retrans(retrans, w);
            let day = ts.div_euclid(DAY_MS) * DAY_MS;
            let cache_cls_idx = cache_class_idx(cache_raw, cache_state_net);
            let (net_status, net_status_overflow) = match status_pivot {
                Some(pivot) if filter_cols[0].is_some() => {
                    let slot = pivot.slot[at][i];
                    if slot != NO_SLICE {
                        let idx = usize::from(slot);
                        if let Some(sid) = pivot_to_net[idx] {
                            (Some(sid), false)
                        } else if pivot.values[idx].is_empty() {
                            (None, false)
                        } else {
                            (None, true)
                        }
                    } else if pivot.truncated {
                        let has_non_empty = if status_filter_is_rstatus {
                            status.is_some()
                        } else {
                            let mut found = false;
                            if let Some(col) = filter_cols[0] {
                                col.for_each_key(i, true, |_| found = true);
                            }
                            found
                        };
                        (None, has_non_empty)
                    } else {
                        (None, false)
                    }
                }
                _ => (None, false),
            };
            if let Some(sid) = net_status {
                let sid_idx = usize::from(sid);
                net_maps
                    .country
                    .entry((sid, n.country))
                    .or_default()
                    .add_dim(&n, false, w);
                net_maps
                    .asn
                    .entry((sid, n.asn))
                    .or_default()
                    .add_dim(&n, true, w);
                if pop_str_col.is_some() {
                    if let Some(p) = pop_single {
                        net_maps
                            .pop
                            .entry((sid, Cow::Borrowed(p)))
                            .or_default()
                            .add_dim(&n, w);
                    }
                } else {
                    for key in &pop_keys {
                        net_maps
                            .pop
                            .entry((sid, key.render()))
                            .or_default()
                            .add_dim(&n, w);
                    }
                }
                net_maps
                    .proto
                    .entry((sid, n.proto))
                    .or_default()
                    .add_dim(&n, false, w);
                net_maps.q_overall[sid_idx]
                    .get_or_insert_with(FilteredNetBase::default)
                    .add_q_overall(tp_elapsed, body_opt, w);
                if let (Some(country), Some(region)) = (country, region) {
                    net_maps
                        .q_region
                        .entry((sid, country, region))
                        .or_default()
                        .add_q_region(n.rtt, w);
                }
                if client_ploss.is_some() || client_rttvar.is_some() {
                    net_maps.q_asn.entry((sid, n.asn)).or_default().add_q_asn(
                        client_ploss,
                        client_rttvar,
                        n.as_name,
                        w,
                    );
                }
                net_maps.t_overall[sid_idx]
                    .get_or_insert_with(FilteredNetRtt::default)
                    .add_transport(body, t_rtt, n.ploss, rate, raw_retrans, w);
                net_maps
                    .t_proto
                    .entry((sid, transport_proto))
                    .or_default()
                    .add_transport(body, t_rtt, n.ploss, rate, raw_retrans, w);
                net_maps.t_connection[sid_idx][conn_idx]
                    .get_or_insert_with(FilteredNetBase::default)
                    .add_t_connection(retrans, w);
                let step_idx = net_maps.s_overall_slot(step);
                net_maps.s_overall[step_idx][sid_idx]
                    .get_or_insert_with(FilteredNetSeriesAgg::default)
                    .add_series(&n, false, w);
                net_maps
                    .s_asn
                    .entry((step, (sid, n.asn)))
                    .or_default()
                    .add_series(&n, true, w);
                if let Some(city) = city {
                    let (all, metro) = net_maps
                        .s_city
                        .entry((step, (sid, country, city)))
                        .or_default();
                    all.add_map(&n, w);
                    if n.metro.is_some() {
                        metro
                            .get_or_insert_with(FilteredNetSeriesAgg::default)
                            .add_map(&n, w);
                    }
                }
            } else if net_status_overflow {
                net_maps.mark_net_overflow(0, w);
                net_maps.mark_net_overflow(1, w);
                if pop_str_col.is_some() {
                    if pop_single.is_some() {
                        net_maps.mark_net_overflow(2, w);
                    }
                } else {
                    for _ in &pop_keys {
                        net_maps.mark_net_overflow(2, w);
                    }
                }
                net_maps.mark_net_overflow(3, w);
                net_maps.mark_net_overflow(4, w);
                if country.is_some() {
                    net_maps.mark_net_overflow(5, w);
                }
                if client_ploss.is_some() || client_rttvar.is_some() {
                    net_maps.mark_net_overflow(6, w);
                }
                net_maps.mark_net_overflow(7, w);
                net_maps.mark_net_overflow(8, w);
                net_maps.mark_net_overflow(9, w);
                net_maps.mark_series_overflow(0, w);
                net_maps.mark_series_overflow(1, w);
                if city.is_some() {
                    net_maps.mark_series_overflow(2, w);
                    if n.metro.is_some() {
                        net_maps.mark_series_overflow(3, w);
                    }
                }
            }
            let is_shield = edge == Some(false);
            let proto_non_empty = match proto_raw {
                Some("") if c.proto.0.len() > 1 => c.proto.get(i, true),
                Some("") => None,
                other => other,
            };
            let proto_idx = match proto_non_empty {
                Some(raw) => {
                    let slot = &mut proto_bucket_cache[key_slot(&Key::S(raw))];
                    if slot.0 == raw {
                        slot.1
                    } else {
                        let idx = filtered_proto_bucket_idx(Some(raw));
                        *slot = (raw, idx);
                        idx
                    }
                }
                None => 0,
            };
            let tls_idx = filtered_tls_state_idx(tls_col, i);
            let ipv6_idx = filtered_bool_state_idx(ipv6_col, i);
            if let Some(pivot) = status_pivot {
                if let Some(col) = filter_cols[0] {
                    let slot = pivot.slot[at][i];
                    if slot != NO_SLICE {
                        let idx = usize::from(slot);
                        if !pivot.values[idx].is_empty() {
                            let entry =
                                status_entries[idx].get_or_insert_with(FilteredEntry::default);
                            entry.agg.add(&n, elapsed, rate, w);
                            entry.add_fv(
                                day,
                                step,
                                cache_cls_idx,
                                is_shield,
                                proto_idx,
                                tls_idx,
                                ipv6_idx,
                                body_opt,
                                tp_elapsed,
                                &fv_caps[0],
                                &mut filtered_state.fv_meta[0],
                                w,
                            );
                        }
                    } else if pivot.truncated {
                        if status_filter_is_rstatus {
                            if let Some(s) = status {
                                let entry = filtered_state.entries[0].entry(Key::I(s)).or_default();
                                entry.agg.add(&n, elapsed, rate, w);
                                entry.add_fv(
                                    day,
                                    step,
                                    cache_cls_idx,
                                    is_shield,
                                    proto_idx,
                                    tls_idx,
                                    ipv6_idx,
                                    body_opt,
                                    tp_elapsed,
                                    &fv_caps[0],
                                    &mut filtered_state.fv_meta[0],
                                    w,
                                );
                            }
                        } else {
                            col.for_each_key(i, true, |key| {
                                let entry = filtered_state.entries[0].entry(key).or_default();
                                entry.agg.add(&n, elapsed, rate, w);
                                entry.add_fv(
                                    day,
                                    step,
                                    cache_cls_idx,
                                    is_shield,
                                    proto_idx,
                                    tls_idx,
                                    ipv6_idx,
                                    body_opt,
                                    tp_elapsed,
                                    &fv_caps[0],
                                    &mut filtered_state.fv_meta[0],
                                    w,
                                );
                            });
                        }
                    }
                }
            } else if status_filter_is_rstatus {
                if let Some(s) = status {
                    let entry = filtered_state.entries[0].entry(Key::I(s)).or_default();
                    entry.agg.add(&n, elapsed, rate, w);
                    entry.add_fv(
                        day,
                        step,
                        cache_cls_idx,
                        is_shield,
                        proto_idx,
                        tls_idx,
                        ipv6_idx,
                        body_opt,
                        tp_elapsed,
                        &fv_caps[0],
                        &mut filtered_state.fv_meta[0],
                        w,
                    );
                }
            } else if let Some(col) = filter_cols[0] {
                col.for_each_key(i, true, |key| {
                    let entry = filtered_state.entries[0].entry(key).or_default();
                    entry.agg.add(&n, elapsed, rate, w);
                    entry.add_fv(
                        day,
                        step,
                        cache_cls_idx,
                        is_shield,
                        proto_idx,
                        tls_idx,
                        ipv6_idx,
                        body_opt,
                        tp_elapsed,
                        &fv_caps[0],
                        &mut filtered_state.fv_meta[0],
                        w,
                    );
                });
            }
            for k in 1..FILTERED_ROLLUP_FIELDS.len() {
                if k == EDGE_ROLLUP_IDX || k == CONTENT_TYPE_ROLLUP_IDX {
                    continue;
                }
                if k == 2 && pop_filter_same {
                    if let Some(p) = pop_single {
                        let entry = filtered_state.entries[2].entry(Key::S(p)).or_default();
                        entry.agg.add(&n, elapsed, rate, w);
                        entry.add_fv(
                            day,
                            step,
                            cache_cls_idx,
                            is_shield,
                            proto_idx,
                            tls_idx,
                            ipv6_idx,
                            body_opt,
                            tp_elapsed,
                            &fv_caps[2],
                            &mut filtered_state.fv_meta[2],
                            w,
                        );
                    }
                    continue;
                }
                if k == 3 && country_is_plain {
                    if let Some(cv) = country.filter(|s| !s.is_empty()) {
                        let entry = filtered_state.entries[3].entry(Key::S(cv)).or_default();
                        entry.agg.add(&n, elapsed, rate, w);
                        entry.add_fv(
                            day,
                            step,
                            cache_cls_idx,
                            is_shield,
                            proto_idx,
                            tls_idx,
                            ipv6_idx,
                            body_opt,
                            tp_elapsed,
                            &fv_caps[3],
                            &mut filtered_state.fv_meta[3],
                            w,
                        );
                    }
                    continue;
                }
                if k == 4 && proto_is_filter_col {
                    if let Some(pv) = proto_non_empty {
                        let entry = filtered_state.entries[4].entry(Key::S(pv)).or_default();
                        entry.agg.add(&n, elapsed, rate, w);
                        entry.add_fv(
                            day,
                            step,
                            cache_cls_idx,
                            is_shield,
                            proto_idx,
                            tls_idx,
                            ipv6_idx,
                            body_opt,
                            tp_elapsed,
                            &fv_caps[4],
                            &mut filtered_state.fv_meta[4],
                            w,
                        );
                    }
                    continue;
                }
                if let Some(col) = filter_cols[k] {
                    col.for_each_key(i, true, |key| {
                        let entry = filtered_state.entries[k].entry(key).or_default();
                        entry.agg.add(&n, elapsed, rate, w);
                        entry.add_fv(
                            day,
                            step,
                            cache_cls_idx,
                            is_shield,
                            proto_idx,
                            tls_idx,
                            ipv6_idx,
                            body_opt,
                            tp_elapsed,
                            &fv_caps[k],
                            &mut filtered_state.fv_meta[k],
                            w,
                        );
                    });
                }
            }
            if edge_filter_is_redge {
                if let Some(b) = edge {
                    let entry = filtered_state.edge_entries[usize::from(b)]
                        .get_or_insert_with(FilteredEntry::default);
                    entry.agg.add(&n, elapsed, rate, w);
                    entry.add_fv(
                        day,
                        step,
                        cache_cls_idx,
                        is_shield,
                        proto_idx,
                        tls_idx,
                        ipv6_idx,
                        body_opt,
                        tp_elapsed,
                        &fv_caps[EDGE_ROLLUP_IDX],
                        &mut filtered_state.fv_meta[EDGE_ROLLUP_IDX],
                        w,
                    );
                }
            } else if let Some(col) = filter_cols[EDGE_ROLLUP_IDX] {
                if let FieldCol::B(a) = col {
                    if edge_filter_no_nulls || a.is_valid(i) {
                        let entry = filtered_state.edge_entries[usize::from(a.value(i))]
                            .get_or_insert_with(FilteredEntry::default);
                        entry.agg.add(&n, elapsed, rate, w);
                        entry.add_fv(
                            day,
                            step,
                            cache_cls_idx,
                            is_shield,
                            proto_idx,
                            tls_idx,
                            ipv6_idx,
                            body_opt,
                            tp_elapsed,
                            &fv_caps[EDGE_ROLLUP_IDX],
                            &mut filtered_state.fv_meta[EDGE_ROLLUP_IDX],
                            w,
                        );
                    }
                } else {
                    col.for_each_key(i, true, |key| {
                        let entry = if let Key::B(b) = key {
                            filtered_state.edge_entries[usize::from(b)]
                                .get_or_insert_with(FilteredEntry::default)
                        } else {
                            filtered_state.entries[EDGE_ROLLUP_IDX]
                                .entry(key)
                                .or_default()
                        };
                        entry.agg.add(&n, elapsed, rate, w);
                        entry.add_fv(
                            day,
                            step,
                            cache_cls_idx,
                            is_shield,
                            proto_idx,
                            tls_idx,
                            ipv6_idx,
                            body_opt,
                            tp_elapsed,
                            &fv_caps[EDGE_ROLLUP_IDX],
                            &mut filtered_state.fv_meta[EDGE_ROLLUP_IDX],
                            w,
                        );
                    });
                }
            }
            if let Some(raw_ct) = c.content_type.get(i, true) {
                let slot = &mut ct_cache[key_slot(&Key::S(raw_ct))];
                let ct_idx = if slot.0 == raw_ct {
                    slot.1
                } else {
                    let norm = compute_common::str::normalize_content_type(raw_ct);
                    let val = content_type_idx(norm).map(|v| v as u8);
                    debug_assert!(
                        norm.is_empty() || val.is_some(),
                        "unmapped content_type {norm:?}"
                    );
                    *slot = (raw_ct, val);
                    val
                };
                if let Some(idx) = ct_idx {
                    let entry = filtered_state.content_type_entries[usize::from(idx)]
                        .get_or_insert_with(FilteredEntry::default);
                    entry.agg.add(&n, elapsed, rate, w);
                    entry.add_fv(
                        day,
                        step,
                        cache_cls_idx,
                        is_shield,
                        proto_idx,
                        tls_idx,
                        ipv6_idx,
                        body_opt,
                        tp_elapsed,
                        &fv_caps[CONTENT_TYPE_ROLLUP_IDX],
                        &mut filtered_state.fv_meta[CONTENT_TYPE_ROLLUP_IDX],
                        w,
                    );
                }
            }
            let leg_idx = origin_leg_idx(edge);
            if let Some(latency) = origin_lat {
                let ottlb_slot = n.lat[4].map(|(_, s)| s);
                let o = OriginRow {
                    lat: latency,
                    miss: n.cache.outcome == Outcome::Miss,
                    pass: n.cache.outcome == Outcome::Pass,
                    ost: n.ost,
                    ottlb,
                    overhead: elapsed.zip(ottlb).map(|(e, l)| e - l),
                    obytes: c.obytes.get(i).map(|v| v.round() as i64),
                };
                origin_all.add_with_ottlb_slot(&o, ottlb_slot, w);
                origin_legs[leg_idx]
                    .get_or_insert_with(OriginSlim::default)
                    .add(&o, w);
                if pop_str_col.is_some() {
                    if let Some(p) = pop_single {
                        origin_pops.entry(Cow::Borrowed(p)).or_default().add(&o, w);
                    }
                } else {
                    for key in &pop_keys {
                        origin_pops.entry(key.render()).or_default().add(&o, w);
                    }
                }
                if let Some(sid) = net_status {
                    let sid_idx = usize::from(sid);
                    origin_maps.overall[sid_idx]
                        .get_or_insert_with(Origin::default)
                        .add_with_ottlb_slot(&o, ottlb_slot, w);
                    origin_maps.edge[sid_idx][leg_idx]
                        .get_or_insert_with(OriginSlim::default)
                        .add(&o, w);
                    if pop_str_col.is_some() {
                        if let Some(p) = pop_single {
                            origin_maps
                                .pop
                                .entry((sid, Cow::Borrowed(p)))
                                .or_default()
                                .add(&o, w);
                        }
                    } else {
                        for key in &pop_keys {
                            origin_maps
                                .pop
                                .entry((sid, key.render()))
                                .or_default()
                                .add(&o, w);
                        }
                    }
                    if url_is_plain {
                        if let Some(trimmed) = url.map(str::trim).filter(|s| !s.is_empty()) {
                            origin_maps
                                .url
                                .entry((sid, Cow::Borrowed(trimmed)))
                                .or_default()
                                .add(&o, w);
                        }
                    } else if let Some(col) = &url_col {
                        col.for_each_key(i, false, |key| {
                            let rendered = key.render();
                            let trimmed = rendered.trim();
                            if !trimmed.is_empty() {
                                let url_key = if trimmed.len() == rendered.len() {
                                    rendered
                                } else {
                                    Cow::Owned(trimmed.to_owned())
                                };
                                origin_maps
                                    .url
                                    .entry((sid, url_key))
                                    .or_default()
                                    .add(&o, w);
                            }
                        });
                    }
                    let step_idx = origin_maps.s_overall_slot(step);
                    origin_maps.s_overall[step_idx][sid_idx]
                        .get_or_insert_with(FilteredOriginSeriesAgg::default)
                        .add(latency, o.miss, w);
                } else if net_status_overflow {
                    origin_maps.mark_origin_overflow(0, w);
                    origin_maps.mark_origin_overflow(1, w);
                    if pop_str_col.is_some() {
                        if pop_single.is_some() {
                            origin_maps.mark_origin_overflow(2, w);
                        }
                    } else {
                        for _ in &pop_keys {
                            origin_maps.mark_origin_overflow(2, w);
                        }
                    }
                    if url_is_plain {
                        if url.is_some_and(|u| !u.trim().is_empty()) {
                            origin_maps.mark_origin_overflow(4, w);
                        }
                    } else if let Some(col) = &url_col {
                        col.for_each_key(i, false, |key| {
                            if !key.render().trim().is_empty() {
                                origin_maps.mark_origin_overflow(4, w);
                            }
                        });
                    }
                    origin_maps.mark_series_overflow(0, w);
                }
            }
            if let Some(ost) = n.ost {
                if let Some(sid) = net_status {
                    let ost_bucket = if (100..=599).contains(&ost) { ost } else { -1 };
                    *origin_maps.ost.entry((sid, ost_bucket)).or_default() += w;
                    if let Some((a, no_nulls)) = oip_str_col {
                        if no_nulls || a.is_valid(i) {
                            let s = a.value(i);
                            if !s.is_empty() && s != "-" {
                                origin_maps
                                    .oip
                                    .entry((sid, Cow::Borrowed(s)))
                                    .or_default()
                                    .add(ost, origin_lat, w);
                            }
                        }
                    } else if let Some(col) = &field_cols[1] {
                        col.for_each_key(i, true, |key| {
                            let rendered = key.render();
                            if !rendered.is_empty() && rendered != "-" {
                                origin_maps
                                    .oip
                                    .entry((sid, rendered))
                                    .or_default()
                                    .add(ost, origin_lat, w);
                            }
                        });
                    }
                } else if net_status_overflow {
                    origin_maps.mark_origin_overflow(5, w);
                    if let Some((a, no_nulls)) = oip_str_col {
                        if no_nulls || a.is_valid(i) {
                            let s = a.value(i);
                            if !s.is_empty() && s != "-" {
                                origin_maps.mark_origin_overflow(3, w);
                            }
                        }
                    } else if let Some(col) = &field_cols[1] {
                        col.for_each_key(i, true, |key| {
                            let rendered = key.render();
                            if !rendered.is_empty() && rendered != "-" {
                                origin_maps.mark_origin_overflow(3, w);
                            }
                        });
                    }
                }
            }
            let minute = ts.div_euclid(MINUTE_MS) * MINUTE_MS;
            let os_idx = match last_origin_minute {
                Some((prev_min, idx)) if prev_min == minute => idx,
                _ => {
                    let idx =
                        if let Some(pos) = origin_series.iter().position(|(m, _)| *m == minute) {
                            pos
                        } else {
                            let pos = origin_series.len();
                            origin_series.push((minute, Default::default()));
                            pos
                        };
                    last_origin_minute = Some((minute, idx));
                    idx
                }
            };
            let s = &mut origin_series[os_idx].1[leg_idx];
            s.requests += w;
            if let Some((v, slot)) = origin_lat {
                s.lat.add_slot_weight(v, slot, w);
                if n.cache.outcome == Outcome::Miss {
                    s.miss += w;
                }
            }
            if let Some((v, slot)) = n.lat[4] {
                s.ottlb.add_slot_weight(v, slot, w);
            }
            if url_is_plain {
                if let Some(u) = url {
                    let trimmed = u.trim();
                    let url_key = if trimmed.len() == u.len() {
                        Cow::Borrowed(u)
                    } else {
                        Cow::Owned(trimmed.to_owned())
                    };
                    by_url
                        .entry(url_key)
                        .or_default()
                        .add(origin_lat, elapsed_lat, w);
                }
            } else if let Some(col) = &url_col {
                col.for_each_key(i, false, |key| {
                    let rendered = key.render();
                    let trimmed = rendered.trim();
                    let url_key = if trimmed.len() == rendered.len() {
                        rendered
                    } else {
                        Cow::Owned(trimmed.to_owned())
                    };
                    by_url
                        .entry(url_key)
                        .or_default()
                        .add(origin_lat, elapsed_lat, w);
                });
            }
            if asn_is_plain {
                if let Some(a) = raw_asn {
                    by_raw_asn_i.entry(a).or_default().add(elapsed_lat, w);
                }
            } else if let Some(col) = &asn_col {
                col.for_each_key(i, false, |key| {
                    by_raw_asn.entry(key).or_default().add(elapsed_lat, w);
                });
            }
            if let Some(ttl) = c.ttl.get(i) {
                ttl_buckets[ttl_bucket_idx(ttl)] += w;
            }
            if let Some(sid) = net_status {
                let sid_idx = usize::from(sid);
                if elapsed_lat.is_some() {
                    if url_is_plain {
                        if let Some(trimmed) = url.map(str::trim).filter(|s| !s.is_empty()) {
                            perf_maps
                                .url
                                .entry((sid, Cow::Borrowed(trimmed)))
                                .or_default()
                                .add(elapsed_lat, w);
                        }
                    } else if let Some(col) = &url_col {
                        col.for_each_key(i, false, |key| {
                            let rendered = key.render();
                            let trimmed = rendered.trim();
                            if !trimmed.is_empty() {
                                let url_key = if trimmed.len() == rendered.len() {
                                    rendered
                                } else {
                                    Cow::Owned(trimmed.to_owned())
                                };
                                perf_maps
                                    .url
                                    .entry((sid, url_key))
                                    .or_default()
                                    .add(elapsed_lat, w);
                            }
                        });
                    }
                    if asn_is_plain {
                        if let Some(a) = raw_asn {
                            perf_maps
                                .asn_i
                                .entry((sid, a))
                                .or_default()
                                .add(elapsed_lat, w);
                        }
                    } else if let Some(col) = &asn_col {
                        col.for_each_key(i, false, |key| {
                            let rendered = key.render();
                            if !rendered.is_empty() {
                                perf_maps
                                    .asn
                                    .entry((sid, rendered))
                                    .or_default()
                                    .add(elapsed_lat, w);
                            }
                        });
                    }
                }
                if let Some(ttl) = c.ttl.get(i) {
                    perf_maps.ttl_buckets[sid_idx][ttl_bucket_idx(ttl)] += w;
                }
                if let (Some(t), Some(e)) = (ttfb, elapsed) {
                    let no_origin = n.cache.no_origin();
                    perf_maps.waterfall[sid_idx]
                        .get_or_insert_with(FilteredPerfWaterfall::default)
                        .add(t, e, ottfb, ottlb, no_origin, w);
                    let step_idx = perf_maps.s_waterfall_slot(step);
                    perf_maps.s_waterfall[step_idx][sid_idx]
                        .get_or_insert_with(FilteredPerfWaterfall::default)
                        .add(t, e, ottfb, ottlb, no_origin, w);
                }
            } else if net_status_overflow {
                if elapsed_lat.is_some() {
                    if url_is_plain {
                        if url.is_some_and(|u| !u.trim().is_empty()) {
                            perf_maps.mark_perf_overflow(0, w);
                        }
                    } else if let Some(col) = &url_col {
                        col.for_each_key(i, false, |key| {
                            if !key.render().trim().is_empty() {
                                perf_maps.mark_perf_overflow(0, w);
                            }
                        });
                    }
                    if asn_is_plain {
                        if raw_asn.is_some() {
                            perf_maps.mark_perf_overflow(1, w);
                        }
                    } else if let Some(col) = &asn_col {
                        col.for_each_key(i, false, |key| {
                            if !key.render().is_empty() {
                                perf_maps.mark_perf_overflow(1, w);
                            }
                        });
                    }
                }
                if c.ttl.get(i).is_some() {
                    perf_maps.mark_perf_overflow(2, w);
                }
                if ttfb.is_some() && elapsed.is_some() {
                    perf_maps.mark_perf_overflow(3, w);
                    perf_maps.mark_series_overflow(0, w);
                }
            }

            if ttfb.is_some() {
                let key = sample_key(c.req_id.get(i, false), ts, url, cell(r.ip, i), i);
                if !sample_seen.contains_key(&key) {
                    let entry = (key, ts, at, i);
                    if sample.len() < SAMPLE_K {
                        sample_seen.insert(key, ());
                        sample.push(entry);
                    } else if sample.peek().is_some_and(|top| entry < *top) {
                        if let Some(evicted) = sample.pop() {
                            sample_seen.remove(&evicted.0);
                        }
                        sample_seen.insert(key, ());
                        sample.push(entry);
                    }
                }
            }
        }
    }

    if let Some(pivot) = status_pivot {
        filtered_state.status_entries = status_entries
            .into_iter()
            .enumerate()
            .filter_map(|(slot, entry)| Some((pivot.values[slot].clone(), entry?)))
            .collect();
    }

    let mut hist_bufs: [Vec<u8>; 5] = Default::default();
    let dim_cols = DIM_HISTS.map(|h| HIST_COLS[h]);
    for (k, dim) in DIMS.iter().enumerate() {
        let mut values: Vec<(DimKey<'a>, Dim<'a>)> = std::mem::take(&mut dims[k].entries);
        drop(std::mem::take(&mut dims[k].index));
        if k == edge_at {
            for (idx, d) in edge_dims.iter_mut().enumerate() {
                if let Some(d) = d.take() {
                    values.push((DimKey::K(Key::B(idx == 1)), d));
                }
            }
        }
        let total: f64 = values.iter().map(|(_, d)| d.requests).sum();
        let truncated = values.len() > DIM_K;
        let kept: Vec<(Cow<'a, str>, Dim<'a>)> = if values.len() <= DIM_K {
            let mut ranked: Vec<(Cow<'a, str>, Dim<'a>)> = values
                .into_iter()
                .map(|(key, d)| (key.render(), d))
                .collect();
            rank(
                &mut ranked,
                |a, b| cmp_f64_desc(a.1.requests, b.1.requests).then_with(|| a.0.cmp(&b.0)),
                DIM_K,
            );
            ranked
        } else {
            let mut counts: Vec<f64> = values.iter().map(|(_, d)| d.requests).collect();
            let (_, &mut cutoff, _) =
                counts.select_nth_unstable_by(DIM_K - 1, |a, b| cmp_f64_desc(*a, *b));
            let mut ranked: Vec<(Cow<'a, str>, Dim<'a>)> = values
                .into_iter()
                .filter(|(_, d)| d.requests >= cutoff)
                .map(|(key, d)| (key.render(), d))
                .collect();
            rank(
                &mut ranked,
                |a, b| cmp_f64_desc(a.1.requests, b.1.requests).then_with(|| a.0.cmp(&b.0)),
                DIM_K,
            );
            ranked
        };
        push_total(out, bucket, "dims", dim, total, truncated);
        for (value, d) in &kept {
            for (h, buf) in d.hists.iter().zip(&mut hist_bufs) {
                buf.clear();
                h.encode_into(buf);
            }
            let mut row: RowBuf<'_, 36> = RowBuf::new();
            row.extend_from_slice(&[
                (C::Bundle, V::S("dims")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(dim)),
                (C::Value, V::S(value)),
                (C::Requests, V::F(d.requests)),
                (C::CacheStateV2Requests, V::F(d.requests)),
                (C::Errors, V::F(d.errors)),
                (C::CacheHits, V::F(d.hits)),
                (C::MissRequests, V::F(d.misses)),
                (C::RespBytesSum, V::F(d.bytes)),
                (C::LatUsSum, V::F(d.lat.0)),
                (C::LatUsCount, V::F(d.lat.1)),
                (C::Ost5xxCount, V::F(d.ost5)),
                (C::OstTotalCount, V::F(d.ost)),
                (C::RttSum, V::F(d.rtt.0)),
                (C::RttCount, V::F(d.rtt.1)),
                (C::PlossSum, V::F(d.ploss.0)),
                (C::PlossCount, V::F(d.ploss.1)),
                (C::Status5xx, V::F(d.s5)),
                (C::CwndSum, V::F(d.cwnd.0)),
                (C::CwndCount, V::F(d.cwnd.1)),
                (C::RttvarSum, V::F(d.rttvar.0)),
                (C::RttvarCount, V::F(d.rttvar.1)),
                (C::RetransCount, V::F(d.retrans)),
                (C::Label, opt_s(d.label)),
            ]);
            if let Some((la, lo, n)) = d.geo {
                row.extend_from_slice(&[
                    (C::LatSum, V::F(la)),
                    (C::LonSum, V::F(lo)),
                    (C::GeoCount, V::F(n)),
                ]);
            }
            push_hist_bufs(&mut row, &dim_cols, &hist_bufs[..4]);
            out.push(row.as_slice());
        }
    }
    drop(dims);

    let mut overall: BTreeMap<i64, Series> = BTreeMap::new();
    let mut proto_refs: Vec<_> = by_proto.iter().collect();
    proto_refs.sort_unstable_by(|((sa, pa), _), ((sb, pb), _)| {
        sa.cmp(sb).then_with(|| pa.as_ref().cmp(pb.as_ref()))
    });
    for ((step, _), s) in proto_refs {
        let dst = overall.entry(*step).or_default();
        dst.requests += s.requests;
        dst.s5 += s.s5;
        dst.bytes += s.bytes;
        dst.rtt.0 += s.rtt.0;
        dst.rtt.1 += s.rtt.1;
        dst.ploss.0 += s.ploss.0;
        dst.ploss.1 += s.ploss.1;
        for (dh, sh) in dst.hists.iter_mut().zip(&s.hists) {
            dh.merge(sh);
        }
    }
    let total: f64 = overall.values().map(|s| s.requests).sum();
    push_total(out, bucket, "series5", "overall", total, false);
    for (step, s) in &overall {
        series_row(out, *step, "overall", "", s, &mut hist_bufs);
    }
    drop(overall);
    let (proto, total, truncated) = top_timed(by_proto, |s| s.requests, DIM_K);
    push_total(out, bucket, "series5", "proto", total, truncated);
    for (step, value, s) in &proto {
        series_row(out, *step, "proto", value, s, &mut hist_bufs);
    }
    drop(proto);
    let (labels, asn, total, truncated) =
        top_timed_deferred(by_asn, |s| s.requests, SERIES_ASN_K, |a| a.to_string());
    push_total(out, bucket, "series5", "asn", total, truncated);
    for (rank_idx, step, s) in &asn {
        series_row(out, *step, "asn", &labels[*rank_idx], s, &mut hist_bufs);
    }
    drop(asn);
    let mut map_cells: CityCellRows<'_> = Vec::with_capacity(city_cells.len());
    let mut metro_cells: CityCellRows<'_> = Vec::new();
    for ((step, country, city), (all, metro)) in city_cells {
        map_cells.push(((step, (country, city)), all));
        if let Some(m) = metro {
            metro_cells.push(((step, (country, city)), m));
        }
    }
    for (field, cells) in [("city", map_cells), (METRO_CITY, metro_cells)] {
        let (labels, cities, total, truncated) = top_timed_deferred(
            cells,
            |c| c.requests,
            SERIES_CITY_K,
            |k| serde_json::to_string(k).expect("strings serialize"),
        );
        push_total(out, bucket, "series5", field, total, truncated);
        for (rank_idx, step, cell) in &cities {
            cell.push(out, *step, field, &labels[*rank_idx], &mut hist_bufs[0]);
        }
    }
    // Accumulated per minute; the five-minute rows merge them.
    let mut origin_series5: Vec<(i64, [OriginSeries; ORIGIN_LEGS.len()])> = Vec::new();
    let mut last_step5: Option<(i64, usize)> = None;
    for (minute, by_leg) in &origin_series {
        let step = minute.div_euclid(SERIES_STEP_MS) * SERIES_STEP_MS;
        let dst = match last_step5 {
            Some((prev_step, idx)) if prev_step == step => &mut origin_series5[idx].1,
            _ => {
                let idx = if let Some(pos) = origin_series5.iter().position(|(s, _)| *s == step) {
                    pos
                } else {
                    let pos = origin_series5.len();
                    origin_series5.push((step, Default::default()));
                    pos
                };
                last_step5 = Some((step, idx));
                &mut origin_series5[idx].1
            }
        };
        for (li, s) in by_leg.iter().enumerate() {
            if s.requests > 0.0 {
                let into = &mut dst[li];
                into.requests += s.requests;
                into.miss += s.miss;
                into.lat.merge(&s.lat);
                into.ottlb.merge(&s.ottlb);
            }
        }
    }
    for (name, mut series) in [("series5", origin_series5), ("series1", origin_series)] {
        let mut leg_totals = [0.0f64; ORIGIN_LEGS.len()];
        for (_, by_leg) in &series {
            for (li, s) in by_leg.iter().enumerate() {
                leg_totals[li] += s.requests;
            }
        }
        let total: f64 = leg_totals.iter().sum();
        let mut leg_order: Vec<usize> = (0..ORIGIN_LEGS.len())
            .filter(|&li| leg_totals[li] > 0.0)
            .collect();
        leg_order.sort_unstable_by(|&a, &b| {
            cmp_f64_desc(leg_totals[a], leg_totals[b])
                .then_with(|| ORIGIN_LEGS[a].cmp(ORIGIN_LEGS[b]))
        });
        series.sort_unstable_by_key(|(step, _)| *step);
        push_total(out, bucket, name, "origin", total, false);
        for li in leg_order {
            let value = ORIGIN_LEGS[li];
            for (step, by_leg) in &series {
                let s = &by_leg[li];
                if s.requests == 0.0 {
                    continue;
                }
                for (h, buf) in [&s.lat, &s.ottlb].into_iter().zip(&mut hist_bufs) {
                    buf.clear();
                    h.encode_into(buf);
                }
                let mut row: RowBuf<'_, 12> = RowBuf::new();
                row.extend_from_slice(&[
                    (C::Bundle, V::S(name)),
                    (C::Bucket, V::I(*step)),
                    (C::FieldName, V::S("origin")),
                    (C::Value, V::S(value)),
                    (C::Requests, V::F(s.requests)),
                    (C::CacheStateV2Requests, V::F(s.requests)),
                    (C::MissRequests, V::F(s.miss)),
                ]);
                push_hist_bufs(&mut row, &[C::TtfbHist, C::OttlbHist], &hist_bufs[..2]);
                out.push(row.as_slice());
            }
        }
    }

    emit_fixed_bins(out, bucket, "req_header_size", &HEADER_BINS, header_bins);
    let (kept, total, truncated) = top_timed(bot_bins, |n| *n, DIM_K);
    push_total(out, bucket, "bins", "verified_bot", total, truncated);
    for (step, value, n) in &kept {
        out.push(&[
            (C::Bundle, V::S("bins")),
            (C::Bucket, V::I(*step)),
            (C::FieldName, V::S("verified_bot")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(*n)),
        ]);
    }
    emit_fixed_bins(out, bucket, "conn_reuse", &CONN_REUSE_BINS, conn_reuse_bins);

    let mut status_refs: Vec<_> = assets_by_status.iter().collect();
    status_refs.sort_unstable_by_key(|(k, _)| k.0);
    let mut assets: FastMap<(&str, &str, &str, bool, bool), Asset> = FastMap::default();
    for ((_, asset_type, cache_key, enc_norm, is_comp, is_cmpr), s) in status_refs {
        let a = assets
            .entry((
                *asset_type,
                cache_key.as_ref(),
                *enc_norm,
                *is_comp,
                *is_cmpr,
            ))
            .or_default();
        a.requests += s.requests;
        a.bytes += s.bytes;
        a.ttfb_ms += s.ttfb_ms;
        a.origin_ms += s.origin_ms;
        a.origin_requests += s.origin_requests;
    }
    let total: f64 = assets.values().map(|a| a.requests).sum();
    let truncated = assets.len() > DIM_K;
    let kept = top_asset_keys(&assets, DIM_K, |k| {
        serde_json::to_string(&(
            k.0,
            k.1,
            k.2,
            u8::from(k.3),
            u8::from(k.4),
            ASSET_RULE_VERSION,
        ))
        .expect("strings serialize")
    });
    push_total(out, bucket, "assets", "asset", total, truncated);
    for (key, value) in &kept {
        let a = &assets[*key];
        out.push(&[
            (C::Bundle, V::S("assets")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("asset")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(a.requests)),
            (C::RespBytesSum, V::F(a.bytes)),
            (C::TtfbSum, V::F(a.ttfb_ms)),
            (C::OriginWaitSum, V::F(a.origin_ms)),
            (C::OriginRequests, V::F(a.origin_requests)),
        ]);
    }
    drop(kept);
    drop(assets);

    let status_total: f64 = assets_by_status.values().map(|a| a.requests).sum();
    let status_truncated = assets_by_status.len() > ASSET_STATUS_K;
    let status_kept = top_asset_keys(&assets_by_status, ASSET_STATUS_K, |k| {
        serde_json::to_string(&(
            k.0,
            k.1,
            k.2.as_ref(),
            k.3,
            u8::from(k.4),
            u8::from(k.5),
            ASSET_RULE_VERSION,
        ))
        .expect("strings serialize")
    });
    push_total(
        out,
        bucket,
        "assets",
        "asset_status",
        status_total,
        status_truncated,
    );
    for (key, value) in &status_kept {
        let a = &assets_by_status[*key];
        out.push(&[
            (C::Bundle, V::S("assets")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("asset_status")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(a.requests)),
            (C::RespBytesSum, V::F(a.bytes)),
            (C::TtfbSum, V::F(a.ttfb_ms)),
            (C::OriginWaitSum, V::F(a.origin_ms)),
            (C::OriginRequests, V::F(a.origin_requests)),
        ]);
    }
    drop(status_kept);
    drop(assets_by_status);

    let mut transport = Transport::default();
    let mut transport_entries: Vec<_> = by_transport.iter().collect();
    transport_entries.sort_unstable_by(|(a, _), (b, _)| a.as_ref().cmp(b.as_ref()));
    for (_, t) in transport_entries {
        transport.base.requests += t.base.requests;
        transport.base.bytes += t.base.bytes;
        transport.rtt.merge(&t.rtt);
        transport.base.ploss.0 += t.base.ploss.0;
        transport.base.ploss.1 += t.base.ploss.1;
        transport.base.delivery.0 += t.base.delivery.0;
        transport.base.delivery.1 += t.base.delivery.1;
        transport.base.retrans += t.base.retrans;
        transport.base.retrans_samples += t.base.retrans_samples;
    }
    push_total(
        out,
        bucket,
        "transport",
        "overall",
        transport.base.requests,
        false,
    );
    transport.push(out, bucket, "overall", "", &mut hist_bufs[0]);
    let (kept, total, truncated) = top_untimed(by_transport, |t| t.base.requests, DIM_K);
    push_total(out, bucket, "transport", "proto", total, truncated);
    for (value, t) in &kept {
        t.push(out, bucket, "proto", value, &mut hist_bufs[0]);
    }
    drop(kept);

    push_total(
        out,
        bucket,
        "transport",
        "connection",
        transport.base.requests,
        false,
    );
    for (idx, connection) in CONNECTION_ORDER {
        if let Some(values) = &by_connection[idx] {
            values.push(out, bucket, "connection", connection);
        }
    }

    let mut origin_bufs: [Vec<u8>; 4] = Default::default();
    push_total(
        out,
        bucket,
        "origin",
        "overall",
        origin_all.base.requests,
        false,
    );
    origin_all.push(out, bucket, "overall", "", &mut origin_bufs);
    let origin_total: f64 = origin_legs.iter().flatten().map(|o| o.requests).sum();
    let mut origin_kept: Vec<(&'static str, &OriginSlim)> = ORIGIN_LEGS
        .iter()
        .zip(&origin_legs)
        .filter_map(|(&name, o)| Some((name, o.as_ref()?)))
        .collect();
    rank(
        &mut origin_kept,
        |a, b| cmp_f64_desc(a.1.requests, b.1.requests).then_with(|| a.0.cmp(b.0)),
        DIM_K,
    );
    push_total(out, bucket, "origin", "edge", origin_total, false);
    for (value, o) in origin_kept {
        o.push(out, bucket, "edge", value, &mut origin_bufs[0]);
    }
    let (kept, total, truncated) = top_untimed(origin_pops, |o| o.requests, DIM_K);
    push_total(out, bucket, "origin", "pop", total, truncated);
    for (value, o) in &kept {
        o.push(out, bucket, "pop", value, &mut origin_bufs[0]);
    }

    let mut url_bufs: [Vec<u8>; 2] = Default::default();
    let (kept_urls, url_total, url_truncated) = top_urls(by_url, URL_K, 5.0);
    push_total(out, bucket, "urls", "url", url_total, url_truncated);
    for (value, u) in &kept_urls {
        u.push(out, bucket, "url", value, &mut url_bufs);
    }
    if by_raw_asn.is_empty() {
        let (kept_asns, asn_total, asn_truncated) = top_urls_i64(by_raw_asn_i, DIM_K, 10.0);
        push_total(out, bucket, "urls", "asn", asn_total, asn_truncated);
        for (value, u) in &kept_asns {
            u.push(out, bucket, "asn", value, &mut url_bufs[1]);
        }
    } else {
        let mut by_raw_asn_str: FastMap<Cow<'a, str>, ElapsedAgg> =
            FastMap::with_capacity_and_hasher(
                by_raw_asn.len() + by_raw_asn_i.len(),
                Default::default(),
            );
        let mut merge_into = |k: Cow<'a, str>, v: ElapsedAgg| match by_raw_asn_str.entry(k) {
            Entry::Vacant(e) => {
                e.insert(v);
            }
            Entry::Occupied(mut e) => {
                e.get_mut().merge(&v);
            }
        };
        for (a, v) in by_raw_asn_i {
            merge_into(Cow::Owned(a.to_string()), v);
        }
        for (k, v) in by_raw_asn {
            merge_into(k.render(), v);
        }
        let (kept_asns, asn_total, asn_truncated) = top_elapsed(by_raw_asn_str, DIM_K, 10.0);
        push_total(out, bucket, "urls", "asn", asn_total, asn_truncated);
        for (value, u) in &kept_asns {
            u.push(out, bucket, "asn", value, &mut url_bufs[1]);
        }
    }
    let ttl_total: f64 = ttl_buckets.iter().sum();
    push_total(out, bucket, "urls", "ttl_bucket", ttl_total, false);
    for (idx, value) in TTL_BUCKET_ORDER {
        let n = ttl_buckets[idx];
        if n == 0.0 {
            continue;
        }
        out.push(&[
            (C::Bundle, V::S("urls")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ttl_bucket")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(n)),
            (C::CacheStateV2Requests, V::F(n)),
        ]);
    }

    push_total(out, bucket, "quality", "overall", quality.requests, false);
    quality.push(out, bucket, "overall", "");
    let (kept_asns, total, truncated) =
        top_rendered_items(quality_asns, |q| q.requests, DIM_K, |asn| asn.to_string());
    push_total(out, bucket, "quality", "asn", total, truncated);
    for (value, q) in &kept_asns {
        q.push(out, bucket, "asn", value);
    }
    let (kept_regions, total, truncated) = top_rendered_items(
        quality_regions,
        |q| q.requests,
        DIM_K,
        |key| serde_json::to_string(key).expect("strings serialize"),
    );
    push_total(out, bucket, "quality", "region", total, truncated);
    for (value, q) in &kept_regions {
        q.push(out, bucket, "region", value);
    }

    (
        sample.into_sorted_vec(),
        filtered_state,
        net_maps,
        origin_maps,
        perf_maps,
    )
}

#[inline]
fn ttl_bucket_idx(ttl: f64) -> usize {
    if ttl < 60.0 {
        0
    } else if ttl < 3600.0 {
        1
    } else if ttl < 86400.0 {
        2
    } else {
        3
    }
}

fn write_filtered_rollups(filtered_state: &FilteredState<'_>, bucket: i64, out: &mut Out) {
    let mut hist_bufs: [Vec<u8>; 5] = Default::default();
    for (k, &field) in FILTERED_ROLLUP_FIELDS.iter().enumerate() {
        let map = &filtered_state.entries[k];
        let mut total: f64 = map.values().map(|e| e.agg.requests).sum();
        let mut count = map.len();
        let mut ranked_items: Vec<(Cow<'_, str>, &FilteredAgg)> =
            map.iter().map(|(&key, e)| (key.render(), &e.agg)).collect();
        if k == 0 {
            for (val, e) in &filtered_state.status_entries {
                total += e.agg.requests;
                count += 1;
                ranked_items.push((Cow::Borrowed(val.as_ref()), &e.agg));
            }
        } else if k == CONTENT_TYPE_ROLLUP_IDX {
            debug_assert!(map.is_empty());
            for (idx, entry) in filtered_state.content_type_entries.iter().enumerate() {
                if let Some(e) = entry {
                    total += e.agg.requests;
                    count += 1;
                    ranked_items.push((Cow::Borrowed(CANONICAL_CONTENT_TYPES[idx]), &e.agg));
                }
            }
        } else if k == EDGE_ROLLUP_IDX {
            for (idx, entry) in filtered_state.edge_entries.iter().enumerate() {
                if let Some(e) = entry {
                    total += e.agg.requests;
                    count += 1;
                    ranked_items.push((Cow::Borrowed(BOOL_STATES[idx]), &e.agg));
                }
            }
        }
        let cap = filtered_rollup_cap(field);
        let truncated = count > cap;
        rank(
            &mut ranked_items,
            |a, b| cmp_f64_desc(a.1.requests, b.1.requests).then_with(|| a.0.cmp(&b.0)),
            cap,
        );
        push_total(out, bucket, "filtered_rollups", field, total, truncated);
        for (value, agg) in &ranked_items {
            agg.push(out, bucket, field, value, &mut hist_bufs);
        }
    }
}

fn write_filtered_value(mut filtered_state: FilteredState<'_>, bucket: i64, out: &mut Out) {
    for k in 0..FILTERED_ROLLUP_FIELDS.len() {
        let mut rendered: Vec<(Cow<'_, str>, FilteredEntry)> = filtered_state.entries[k]
            .drain()
            .map(|(key, entry)| (key.render(), entry))
            .collect();
        if k == 0 {
            rendered.append(&mut filtered_state.status_entries);
        } else if k == CONTENT_TYPE_ROLLUP_IDX {
            debug_assert!(rendered.is_empty());
            for (idx, entry) in filtered_state.content_type_entries.iter_mut().enumerate() {
                if let Some(entry) = entry.take() {
                    rendered.push((Cow::Borrowed(CANONICAL_CONTENT_TYPES[idx]), entry));
                }
            }
        } else if k == EDGE_ROLLUP_IDX {
            for (idx, entry) in filtered_state.edge_entries.iter_mut().enumerate() {
                if let Some(entry) = entry.take() {
                    rendered.push((Cow::Borrowed(BOOL_STATES[idx]), entry));
                }
            }
        }
        for (m, &metric) in FILTERED_VALUE_METRICS.iter().enumerate() {
            let field = FILTERED_VALUE_FIELDS[k * FILTERED_VALUE_METRICS.len() + m];
            let meta = &filtered_state.fv_meta[k][m];
            let classes: &[&str] = match m {
                0 | 1 => &CACHE_CLASSES,
                2 => &PROTO_BUCKETS,
                3 | 4 => &BOOL_STATES,
                _ => unreachable!(),
            };
            let mut flat: FastMap<(i64, (&str, u8)), ValueAgg> = FastMap::default();
            for (filter_val, entry) in &rendered {
                let fv = filter_val.as_ref();
                match m {
                    0 => {
                        for (bkt, dv) in &entry.days {
                            for ci in 0..CACHE_CLASSES.len() {
                                if dv.cache_present & (1u8 << ci) == 0 {
                                    continue;
                                }
                                let agg = &dv.cache[ci];
                                let dst = flat.entry((*bkt, (fv, ci as u8))).or_default();
                                dst.requests += agg.requests;
                                dst.bytes.0 += agg.bytes.0;
                                dst.bytes.1 += agg.bytes.1;
                                dst.elapsed.0 += agg.elapsed.0;
                                dst.elapsed.1 += agg.elapsed.1;
                            }
                        }
                    }
                    1 => {
                        for (bkt, dv) in &entry.days {
                            for (ci, &reqs) in dv.shield.iter().enumerate() {
                                if reqs > 0.0 {
                                    flat.entry((*bkt, (fv, ci as u8))).or_default().requests +=
                                        reqs;
                                }
                            }
                        }
                    }
                    2 => {
                        for (bkt, counts) in &entry.steps {
                            for (pi, &reqs) in counts.iter().enumerate() {
                                if reqs > 0.0 {
                                    flat.entry((*bkt, (fv, pi as u8))).or_default().requests +=
                                        reqs;
                                }
                            }
                        }
                    }
                    3 => {
                        for (bkt, dv) in &entry.days {
                            for (ti, &reqs) in dv.tls.iter().enumerate() {
                                if reqs > 0.0 {
                                    flat.entry((*bkt, (fv, ti as u8))).or_default().requests +=
                                        reqs;
                                }
                            }
                        }
                    }
                    4 => {
                        for (bkt, dv) in &entry.days {
                            for (ii, &reqs) in dv.ipv6.iter().enumerate() {
                                if reqs > 0.0 {
                                    flat.entry((*bkt, (fv, ii as u8))).or_default().requests +=
                                        reqs;
                                }
                            }
                        }
                    }
                    _ => unreachable!(),
                }
            }
            let cap = filtered_value_cap(field);
            let (labels, kept, total, truncated) = top_timed_deferred(
                flat,
                |v| v.requests,
                cap,
                |&(fv, ci)| {
                    serde_json::to_string(&(fv, classes[usize::from(ci)]))
                        .expect("strings serialize")
                },
            );
            push_total(
                out,
                bucket,
                "filtered_value",
                field,
                total + meta.overflow_reqs,
                truncated || meta.overflow,
            );
            let with_metrics = metric == "cache";
            for (rank_idx, bkt, v) in &kept {
                v.push_filtered_value(out, *bkt, field, &labels[*rank_idx], with_metrics);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_filtered_net_field<K, T>(
    out: &mut Out,
    bucket: i64,
    field: &str,
    items: impl IntoIterator<Item = (K, T)>,
    overflow: bool,
    overflow_reqs: f64,
    hist_bufs: &mut [Vec<u8>; 2],
    arena: &mut String,
    requests: impl Fn(&T) -> f64,
    push: impl Fn(&T, &mut Out, i64, &str, &str, &mut [Vec<u8>; 2]),
    format_key: impl Fn(&K, &mut String),
) {
    let (rows, kept, total, truncated) =
        top_rendered_items_into(items, requests, filtered_net_cap(field), arena, format_key);
    push_total(
        out,
        bucket,
        "filtered_net",
        field,
        total + overflow_reqs,
        truncated || overflow,
    );
    for (row_idx, start, end) in kept {
        push(
            &rows[row_idx].1,
            out,
            bucket,
            field,
            &arena[start..end],
            hist_bufs,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_filtered_net_series_field<'a, R, K: Copy + Eq + std::hash::Hash>(
    out: &mut Out,
    bucket: i64,
    field: &str,
    rows: &[R],
    extract: impl Fn(&R) -> Option<(i64, K, &FilteredNetSeriesAgg<'a>)>,
    overflow: bool,
    overflow_reqs: f64,
    rtt_buf: &mut Vec<u8>,
    arena: &mut String,
    format_key: impl Fn(&K, &mut String),
) {
    let (labels, kept, total, truncated) = rank_timed_deferred_slice(
        rows,
        &extract,
        |a| a.requests,
        filtered_net_series_cap(field),
        arena,
        format_key,
    );
    push_total(
        out,
        bucket,
        "filtered_net_series",
        field,
        total + overflow_reqs,
        truncated || overflow,
    );
    for (rank_idx, step, row_idx) in kept {
        let (_, _, agg) = extract(&rows[row_idx]).expect("ranked row present");
        let (start, end) = labels[rank_idx];
        agg.push(out, step, field, &arena[start..end], rtt_buf);
    }
}

fn write_filtered_net(net_maps: FilteredNetMaps<'_>, bucket: i64, out: &mut Out) {
    let FilteredNetMaps {
        statuses,
        country,
        asn,
        pop,
        proto,
        q_overall,
        q_region,
        q_asn,
        t_overall,
        t_proto,
        t_connection,
        s_overall_steps,
        s_overall,
        s_asn,
        s_city,
        net_overflow,
        net_overflow_reqs,
        series_overflow,
        series_overflow_reqs,
    } = net_maps;
    let q_overall = q_overall
        .into_iter()
        .enumerate()
        .filter_map(|(sid, agg)| Some((sid as u8, agg?)));
    let t_overall = t_overall
        .into_iter()
        .enumerate()
        .filter_map(|(sid, agg)| Some((sid as u8, agg?)));
    let t_connection = t_connection
        .into_iter()
        .enumerate()
        .flat_map(|(sid, by_conn)| {
            by_conn
                .into_iter()
                .enumerate()
                .filter_map(move |(ci, agg)| Some(((sid as u8, NET_CONNECTIONS[ci]), agg?)))
        });
    let s_overall_rows: Vec<_> = s_overall_steps
        .into_iter()
        .zip(s_overall)
        .flat_map(|(step, by_sid)| {
            by_sid
                .into_iter()
                .enumerate()
                .filter_map(move |(sid, agg)| Some(((step, sid as u8), agg?)))
        })
        .collect();
    let s_asn_rows: Vec<_> = s_asn.into_iter().collect();
    let s_city_rows: Vec<_> = s_city.into_iter().collect();
    let mut hist_bufs: [Vec<u8>; 2] = Default::default();
    let mut key_arena = String::new();
    let s = |sid: u8| statuses[sid as usize].as_str();
    emit_filtered_net_field(
        out,
        bucket,
        "status:country",
        country,
        net_overflow[0],
        net_overflow_reqs[0],
        &mut hist_bufs,
        &mut key_arena,
        |a| a.base.requests,
        FilteredNetRtt::push,
        |&(sid, v), buf| append_json_pair(buf, s(sid), v),
    );
    emit_filtered_net_field(
        out,
        bucket,
        "status:asn",
        asn,
        net_overflow[1],
        net_overflow_reqs[1],
        &mut hist_bufs,
        &mut key_arena,
        |a| a.base.requests,
        FilteredNetRtt::push,
        |&(sid, v), buf| append_json_pair_i64(buf, s(sid), v),
    );
    emit_filtered_net_field(
        out,
        bucket,
        "status:pop",
        pop,
        net_overflow[2],
        net_overflow_reqs[2],
        &mut hist_bufs,
        &mut key_arena,
        |a| a.rtt.base.requests,
        FilteredNetFull::push,
        |(sid, v), buf| append_json_pair(buf, s(*sid), v.as_ref()),
    );
    emit_filtered_net_field(
        out,
        bucket,
        "status:proto",
        proto,
        net_overflow[3],
        net_overflow_reqs[3],
        &mut hist_bufs,
        &mut key_arena,
        |a| a.base.requests,
        FilteredNetRtt::push,
        |&(sid, v), buf| append_json_pair(buf, s(sid), v),
    );
    emit_filtered_net_field(
        out,
        bucket,
        "status:q_overall",
        q_overall,
        net_overflow[4],
        net_overflow_reqs[4],
        &mut hist_bufs,
        &mut key_arena,
        |a| a.requests,
        FilteredNetBase::push,
        |&sid, buf| append_json_pair(buf, s(sid), ""),
    );
    emit_filtered_net_field(
        out,
        bucket,
        "status:q_region",
        q_region,
        net_overflow[5],
        net_overflow_reqs[5],
        &mut hist_bufs,
        &mut key_arena,
        |a| a.requests,
        FilteredNetBase::push,
        |&(sid, c, r), buf| append_json_triple_opt(buf, s(sid), Some(c), r),
    );
    emit_filtered_net_field(
        out,
        bucket,
        "status:q_asn",
        q_asn,
        net_overflow[6],
        net_overflow_reqs[6],
        &mut hist_bufs,
        &mut key_arena,
        |a| a.requests,
        FilteredNetBase::push,
        |&(sid, v), buf| append_json_pair_i64(buf, s(sid), v),
    );
    emit_filtered_net_field(
        out,
        bucket,
        "status:t_overall",
        t_overall,
        net_overflow[7],
        net_overflow_reqs[7],
        &mut hist_bufs,
        &mut key_arena,
        |a| a.base.requests,
        FilteredNetRtt::push,
        |&sid, buf| append_json_pair(buf, s(sid), ""),
    );
    emit_filtered_net_field(
        out,
        bucket,
        "status:t_proto",
        t_proto,
        net_overflow[8],
        net_overflow_reqs[8],
        &mut hist_bufs,
        &mut key_arena,
        |a| a.base.requests,
        FilteredNetRtt::push,
        |&(sid, v), buf| append_json_pair(buf, s(sid), v),
    );
    emit_filtered_net_field(
        out,
        bucket,
        "status:t_connection",
        t_connection,
        net_overflow[9],
        net_overflow_reqs[9],
        &mut hist_bufs,
        &mut key_arena,
        |a| a.requests,
        FilteredNetBase::push,
        |&(sid, v), buf| append_json_pair(buf, s(sid), v),
    );
    emit_filtered_net_series_field(
        out,
        bucket,
        "status:overall",
        &s_overall_rows,
        |((step, sid), a)| Some((*step, *sid, a)),
        series_overflow[0],
        series_overflow_reqs[0],
        &mut hist_bufs[0],
        &mut key_arena,
        |&sid, buf| append_json_pair(buf, s(sid), ""),
    );
    emit_filtered_net_series_field(
        out,
        bucket,
        "status:asn",
        &s_asn_rows,
        |((step, k), a)| Some((*step, *k, a)),
        series_overflow[1],
        series_overflow_reqs[1],
        &mut hist_bufs[0],
        &mut key_arena,
        |&(sid, v), buf| append_json_pair_i64(buf, s(sid), v),
    );
    emit_filtered_net_series_field(
        out,
        bucket,
        "status:city",
        &s_city_rows,
        |((step, k), (all, _))| Some((*step, *k, all)),
        series_overflow[2],
        series_overflow_reqs[2],
        &mut hist_bufs[0],
        &mut key_arena,
        |&(sid, c, city), buf| append_json_triple_opt(buf, s(sid), c, city),
    );
    emit_filtered_net_series_field(
        out,
        bucket,
        "status:metro_city",
        &s_city_rows,
        |((step, k), (_, metro))| metro.as_ref().map(|m| (*step, *k, m)),
        series_overflow[3],
        series_overflow_reqs[3],
        &mut hist_bufs[0],
        &mut key_arena,
        |&(sid, c, city), buf| append_json_triple_opt(buf, s(sid), c, city),
    );
}

#[allow(clippy::too_many_arguments)]
fn emit_filtered_origin_field<K, T>(
    out: &mut Out,
    bucket: i64,
    field: &str,
    items: impl IntoIterator<Item = (K, T)>,
    overflow: bool,
    overflow_reqs: f64,
    arena: &mut String,
    requests: impl Fn(&T) -> f64,
    mut push: impl FnMut(&T, &mut Out, i64, &str, &str),
    format_key: impl Fn(&K, &mut String),
) {
    let (rows, kept, total, truncated) = top_rendered_items_into(
        items,
        requests,
        filtered_origin_cap(field),
        arena,
        format_key,
    );
    push_total(
        out,
        bucket,
        "filtered_origin",
        field,
        total + overflow_reqs,
        truncated || overflow,
    );
    for (row_idx, start, end) in kept {
        push(&rows[row_idx].1, out, bucket, field, &arena[start..end]);
    }
}

fn emit_filtered_origin_urls<'a>(
    out: &mut Out,
    bucket: i64,
    url_map: FastMap<(u8, Cow<'a, str>), OriginSlim>,
    statuses: &[String],
    overflow: (bool, f64),
    lat_buf: &mut Vec<u8>,
    arena: &mut String,
) {
    const MIN_REQUESTS: f64 = 5.0;
    let keep = filtered_origin_cap("status:url");
    let total: f64 = url_map.values().map(|u| u.requests).sum();
    let truncated = url_map.len() > keep;
    arena.clear();
    let mut items: Vec<(OriginSlim, usize, usize)> = Vec::with_capacity(url_map.len());
    for (k, u) in url_map {
        let start = arena.len();
        append_json_pair(arena, statuses[k.0 as usize].as_str(), k.1.as_ref());
        items.push((u, start, arena.len()));
    }
    let kept_indices: Vec<usize> = if items.len() <= keep {
        let mut order: Vec<usize> = (0..items.len()).collect();
        order.sort_unstable_by(|&i, &j| {
            cmp_f64_desc(items[i].0.requests, items[j].0.requests)
                .then_with(|| arena[items[i].1..items[i].2].cmp(&arena[items[j].1..items[j].2]))
        });
        order
    } else {
        let metrics: Vec<(f64, i64)> = items
            .iter()
            .map(|(u, _, _)| {
                let t_max = if u.lat.is_empty() { 0 } else { u.lat.max() };
                (u.requests, t_max)
            })
            .collect();
        let mut selected = vec![false; items.len()];
        let mut order: Vec<usize> = (0..items.len()).collect();
        let reserve = SLOW_URL_RESERVE.min(keep);
        let eligible_reserve = reserve / 2;
        let unconditional_reserve = reserve - eligible_reserve;
        for (eligible_only, limit) in [(true, eligible_reserve), (false, unconditional_reserve)] {
            let cmp = |&i: &usize, &j: &usize| -> std::cmp::Ordering {
                let a = metrics[i];
                let b = metrics[j];
                let a_elig = if eligible_only {
                    a.0 > MIN_REQUESTS
                } else {
                    a.1 > 0
                };
                let b_elig = if eligible_only {
                    b.0 > MIN_REQUESTS
                } else {
                    b.1 > 0
                };
                b_elig
                    .cmp(&a_elig)
                    .then_with(|| b.1.cmp(&a.1))
                    .then_with(|| cmp_f64_desc(a.0, b.0))
                    .then_with(|| arena[items[i].1..items[i].2].cmp(&arena[items[j].1..items[j].2]))
            };
            if limit > 0 && limit < order.len() {
                order.select_nth_unstable_by(limit - 1, cmp);
            }
            for &idx in order.iter().take(limit) {
                selected[idx] = true;
            }
        }
        let remaining_quota = keep.saturating_sub(selected.iter().filter(|&&s| s).count());
        if remaining_quota > 0 {
            let mut unselected: Vec<usize> = (0..items.len()).filter(|&i| !selected[i]).collect();
            let cmp = |&i: &usize, &j: &usize| {
                let a = metrics[i];
                let b = metrics[j];
                cmp_f64_desc(a.0, b.0)
                    .then_with(|| b.1.cmp(&a.1))
                    .then_with(|| arena[items[i].1..items[i].2].cmp(&arena[items[j].1..items[j].2]))
            };
            if remaining_quota < unselected.len() {
                unselected.select_nth_unstable_by(remaining_quota - 1, cmp);
            }
            for &idx in unselected.iter().take(remaining_quota) {
                selected[idx] = true;
            }
        }
        let mut kept: Vec<usize> = (0..items.len()).filter(|&i| selected[i]).collect();
        kept.sort_unstable_by(|&i, &j| {
            cmp_f64_desc(items[i].0.requests, items[j].0.requests)
                .then_with(|| arena[items[i].1..items[i].2].cmp(&arena[items[j].1..items[j].2]))
        });
        kept
    };
    push_total(
        out,
        bucket,
        "filtered_origin",
        "status:url",
        total + overflow.1,
        truncated || overflow.0,
    );
    for idx in kept_indices {
        let (agg, start, end) = &items[idx];
        agg.push_for_bundle(
            out,
            "filtered_origin",
            bucket,
            "status:url",
            &arena[*start..*end],
            lat_buf,
        );
    }
}

fn write_filtered_origin(origin_maps: FilteredOriginMaps<'_>, bucket: i64, out: &mut Out) {
    let FilteredOriginMaps {
        statuses,
        overall,
        edge,
        pop,
        oip,
        url,
        ost,
        s_overall_steps,
        s_overall,
        origin_overflow,
        origin_overflow_reqs,
        series_overflow,
        series_overflow_reqs,
    } = origin_maps;
    let overall = overall
        .into_iter()
        .enumerate()
        .filter_map(|(sid, agg)| Some((sid as u8, agg?)));
    let edge = edge.into_iter().enumerate().flat_map(|(sid, by_leg)| {
        by_leg
            .into_iter()
            .enumerate()
            .filter_map(move |(li, agg)| Some(((sid as u8, ORIGIN_LEGS[li]), agg?)))
    });
    let s_overall_rows: Vec<_> = s_overall_steps
        .into_iter()
        .zip(s_overall)
        .flat_map(|(step, by_sid)| {
            by_sid
                .into_iter()
                .enumerate()
                .filter_map(move |(sid, agg)| Some(((step, sid as u8), agg?)))
        })
        .collect();
    let mut origin_bufs: [Vec<u8>; 4] = Default::default();
    let mut key_arena = String::new();
    let s = |sid: u8| statuses[sid as usize].as_str();
    emit_filtered_origin_field(
        out,
        bucket,
        "status:overall",
        overall,
        origin_overflow[0],
        origin_overflow_reqs[0],
        &mut key_arena,
        |a| a.base.requests,
        |a, out, bkt, field, val| {
            a.push_for_bundle(out, "filtered_origin", bkt, field, val, &mut origin_bufs);
        },
        |&sid, buf| append_json_pair(buf, s(sid), ""),
    );
    emit_filtered_origin_field(
        out,
        bucket,
        "status:edge",
        edge,
        origin_overflow[1],
        origin_overflow_reqs[1],
        &mut key_arena,
        |a| a.requests,
        |a, out, bkt, field, val| {
            a.push_for_bundle(out, "filtered_origin", bkt, field, val, &mut origin_bufs[0]);
        },
        |&(sid, leg), buf| append_json_pair(buf, s(sid), leg),
    );
    emit_filtered_origin_field(
        out,
        bucket,
        "status:pop",
        pop,
        origin_overflow[2],
        origin_overflow_reqs[2],
        &mut key_arena,
        |a| a.requests,
        |a, out, bkt, field, val| {
            a.push_for_bundle(out, "filtered_origin", bkt, field, val, &mut origin_bufs[0]);
        },
        |(sid, v), buf| append_json_pair(buf, s(*sid), v.as_ref()),
    );
    emit_filtered_origin_field(
        out,
        bucket,
        "status:oip",
        oip,
        origin_overflow[3],
        origin_overflow_reqs[3],
        &mut key_arena,
        |a| a.requests,
        |a, out, bkt, field, val| {
            a.push(out, bkt, field, val, &mut origin_bufs[0]);
        },
        |(sid, v), buf| append_json_pair(buf, s(*sid), v.as_ref()),
    );
    emit_filtered_origin_urls(
        out,
        bucket,
        url,
        &statuses,
        (origin_overflow[4], origin_overflow_reqs[4]),
        &mut origin_bufs[0],
        &mut key_arena,
    );
    emit_filtered_origin_field(
        out,
        bucket,
        "status:ost",
        ost,
        origin_overflow[5],
        origin_overflow_reqs[5],
        &mut key_arena,
        |&n| n,
        |&n, out, bkt, field, val| {
            out.push(&[
                (C::Bundle, V::S("filtered_origin")),
                (C::Bucket, V::I(bkt)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(val)),
                (C::Requests, V::F(n)),
                (C::Count, V::F(n)),
            ]);
        },
        |&(sid, code), buf| append_json_pair_i64(buf, s(sid), code),
    );
    let (labels, kept, total, truncated) = rank_timed_deferred_slice(
        &s_overall_rows,
        |((step, sid), a)| Some((*step, *sid, a)),
        |a| a.requests,
        filtered_origin_series_cap("status:overall"),
        &mut key_arena,
        |&sid, buf| append_json_pair(buf, s(sid), ""),
    );
    push_total(
        out,
        bucket,
        "filtered_origin_series",
        "status:overall",
        total + series_overflow_reqs[0],
        truncated || series_overflow[0],
    );
    for (rank_idx, step, row_idx) in kept {
        let (_, agg) = &s_overall_rows[row_idx];
        let (start, end) = labels[rank_idx];
        agg.push(
            out,
            step,
            "status:overall",
            &key_arena[start..end],
            &mut origin_bufs[0],
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_filtered_perf_elapsed<K>(
    out: &mut Out,
    bucket: i64,
    field: &str,
    items_iter: impl IntoIterator<Item = (K, ElapsedAgg)>,
    min_requests: f64,
    overflow: (bool, f64),
    elapsed_buf: &mut Vec<u8>,
    arena: &mut String,
    format_key: impl Fn(&K, &mut String),
) {
    let keep = filtered_perf_cap(field);
    arena.clear();
    let mut items: Vec<(ElapsedAgg, usize, usize)> = Vec::new();
    let mut total: f64 = 0.0;
    for (k, u) in items_iter {
        total += u.requests;
        let start = arena.len();
        format_key(&k, arena);
        items.push((u, start, arena.len()));
    }
    let truncated = items.len() > keep;
    let kept_indices: Vec<usize> = if items.len() <= keep {
        let mut order: Vec<usize> = (0..items.len()).collect();
        order.sort_unstable_by(|&i, &j| {
            cmp_f64_desc(items[i].0.requests, items[j].0.requests)
                .then_with(|| arena[items[i].1..items[i].2].cmp(&arena[items[j].1..items[j].2]))
        });
        order
    } else {
        let metrics: Vec<(f64, i64, i64)> = items
            .iter()
            .map(|(u, _, _)| {
                let e_max = if u.elapsed.is_empty() {
                    0
                } else {
                    u.elapsed.max()
                };
                let e_cnt = u.elapsed.count_f64();
                let e_avg = if e_cnt == 0.0 {
                    0
                } else {
                    (u.elapsed_sum / e_cnt) as i64
                };
                (u.requests, e_max, e_avg)
            })
            .collect();
        let mut selected = vec![false; items.len()];
        let mut order: Vec<usize> = (0..items.len()).collect();
        let reserve = SLOW_URL_RESERVE.min(keep);
        let eligible_reserve = reserve / 2;
        let unconditional_reserve = reserve - eligible_reserve;
        for cmp_kind in 0..2 {
            for (eligible_only, limit) in [(true, eligible_reserve), (false, unconditional_reserve)]
            {
                let cmp = |&i: &usize, &j: &usize| -> std::cmp::Ordering {
                    let a = metrics[i];
                    let b = metrics[j];
                    let a_elig = if eligible_only {
                        a.0 > min_requests
                    } else {
                        a.1 > 0
                    };
                    let b_elig = if eligible_only {
                        b.0 > min_requests
                    } else {
                        b.1 > 0
                    };
                    let ord = if cmp_kind == 0 {
                        b.1.cmp(&a.1).then_with(|| b.2.cmp(&a.2))
                    } else {
                        b.2.cmp(&a.2).then_with(|| b.1.cmp(&a.1))
                    };
                    b_elig
                        .cmp(&a_elig)
                        .then(ord)
                        .then_with(|| cmp_f64_desc(a.0, b.0))
                        .then_with(|| {
                            arena[items[i].1..items[i].2].cmp(&arena[items[j].1..items[j].2])
                        })
                };
                if limit > 0 && limit < order.len() {
                    order.select_nth_unstable_by(limit - 1, cmp);
                }
                for &idx in order.iter().take(limit) {
                    selected[idx] = true;
                }
            }
        }
        let remaining_quota = keep.saturating_sub(selected.iter().filter(|&&s| s).count());
        if remaining_quota > 0 {
            let mut unselected: Vec<usize> = (0..items.len()).filter(|&i| !selected[i]).collect();
            let cmp = |&i: &usize, &j: &usize| {
                let a = metrics[i];
                let b = metrics[j];
                cmp_f64_desc(a.0, b.0)
                    .then_with(|| b.1.cmp(&a.1))
                    .then_with(|| arena[items[i].1..items[i].2].cmp(&arena[items[j].1..items[j].2]))
            };
            if remaining_quota < unselected.len() {
                unselected.select_nth_unstable_by(remaining_quota - 1, cmp);
            }
            for &idx in unselected.iter().take(remaining_quota) {
                selected[idx] = true;
            }
        }
        let mut kept: Vec<usize> = (0..items.len()).filter(|&i| selected[i]).collect();
        kept.sort_unstable_by(|&i, &j| {
            cmp_f64_desc(items[i].0.requests, items[j].0.requests)
                .then_with(|| arena[items[i].1..items[i].2].cmp(&arena[items[j].1..items[j].2]))
        });
        kept
    };
    push_total(
        out,
        bucket,
        "filtered_perf",
        field,
        total + overflow.1,
        truncated || overflow.0,
    );
    for idx in kept_indices {
        let (agg, start, end) = &items[idx];
        agg.push_for_bundle(
            out,
            "filtered_perf",
            bucket,
            field,
            &arena[*start..*end],
            elapsed_buf,
        );
    }
}

fn write_filtered_perf(perf_maps: FilteredPerfMaps<'_>, bucket: i64, out: &mut Out) {
    let FilteredPerfMaps {
        statuses,
        url,
        asn_i,
        asn,
        ttl_buckets,
        waterfall,
        s_waterfall_steps,
        s_waterfall,
        perf_overflow,
        perf_overflow_reqs,
        series_overflow,
        series_overflow_reqs,
    } = perf_maps;
    let mut elapsed_buf = Vec::new();
    let mut key_arena = String::new();
    let s = |sid: u8| statuses[sid as usize].as_str();
    emit_filtered_perf_elapsed(
        out,
        bucket,
        "status:url",
        url,
        5.0,
        (perf_overflow[0], perf_overflow_reqs[0]),
        &mut elapsed_buf,
        &mut key_arena,
        |(sid, v), buf| append_json_pair(buf, s(*sid), v.as_ref()),
    );
    if asn.is_empty() {
        emit_filtered_perf_elapsed(
            out,
            bucket,
            "status:asn",
            asn_i,
            10.0,
            (perf_overflow[1], perf_overflow_reqs[1]),
            &mut elapsed_buf,
            &mut key_arena,
            |&(sid, a), buf| append_json_pair_i64(buf, s(sid), a),
        );
    } else {
        let mut merged: FastMap<(u8, Cow<'_, str>), ElapsedAgg> =
            FastMap::with_capacity_and_hasher(asn.len() + asn_i.len(), Default::default());
        for ((sid, a), v) in asn_i {
            match merged.entry((sid, Cow::Owned(a.to_string()))) {
                Entry::Vacant(e) => {
                    e.insert(v);
                }
                Entry::Occupied(mut e) => {
                    e.get_mut().merge(&v);
                }
            }
        }
        for (k, v) in asn {
            match merged.entry(k) {
                Entry::Vacant(e) => {
                    e.insert(v);
                }
                Entry::Occupied(mut e) => {
                    e.get_mut().merge(&v);
                }
            }
        }
        emit_filtered_perf_elapsed(
            out,
            bucket,
            "status:asn",
            merged,
            10.0,
            (perf_overflow[1], perf_overflow_reqs[1]),
            &mut elapsed_buf,
            &mut key_arena,
            |(sid, v), buf| append_json_pair(buf, s(*sid), v.as_ref()),
        );
    }
    let ttl_rows: Vec<(u8, &'static str, f64)> = ttl_buckets
        .into_iter()
        .enumerate()
        .take(statuses.len())
        .flat_map(|(sid, counts)| {
            TTL_BUCKET_ORDER
                .into_iter()
                .filter_map(move |(idx, label)| {
                    let n = counts[idx];
                    (n > 0.0).then_some((sid as u8, label, n))
                })
        })
        .collect();
    let ttl_total: f64 = ttl_rows.iter().map(|&(_, _, n)| n).sum();
    let (ttl_rows, ttl_kept, _, ttl_truncated) = top_rendered_items_into(
        ttl_rows
            .into_iter()
            .map(|(sid, label, n)| ((sid, label), n)),
        |&n| n,
        filtered_perf_cap("status:ttl_bucket"),
        &mut key_arena,
        |&(sid, label), buf| append_json_pair(buf, s(sid), label),
    );
    push_total(
        out,
        bucket,
        "filtered_perf",
        "status:ttl_bucket",
        ttl_total + perf_overflow_reqs[2],
        ttl_truncated || perf_overflow[2],
    );
    for (row_idx, start, end) in ttl_kept {
        let n = ttl_rows[row_idx].1;
        out.push(&[
            (C::Bundle, V::S("filtered_perf")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("status:ttl_bucket")),
            (C::Value, V::S(&key_arena[start..end])),
            (C::Requests, V::F(n)),
            (C::CacheStateV2Requests, V::F(n)),
        ]);
    }
    let wf_iter = waterfall
        .into_iter()
        .enumerate()
        .filter_map(|(sid, agg)| Some((sid as u8, agg?)));
    let (wf_rows, wf_kept, wf_total, wf_truncated) = top_rendered_items_into(
        wf_iter,
        |a| a.count,
        filtered_perf_cap("status:waterfall"),
        &mut key_arena,
        |&sid, buf| append_json_pair(buf, s(sid), ""),
    );
    push_total(
        out,
        bucket,
        "filtered_perf",
        "status:waterfall",
        wf_total + perf_overflow_reqs[3],
        wf_truncated || perf_overflow[3],
    );
    for (row_idx, start, end) in wf_kept {
        wf_rows[row_idx].1.push(
            out,
            "filtered_perf",
            bucket,
            "status:waterfall",
            &key_arena[start..end],
        );
    }
    let s_wf_rows: Vec<_> = s_waterfall_steps
        .into_iter()
        .zip(s_waterfall)
        .flat_map(|(step, by_sid)| {
            by_sid
                .into_iter()
                .enumerate()
                .filter_map(move |(sid, agg)| Some(((step, sid as u8), agg?)))
        })
        .collect();
    let (labels, kept, total, truncated) = rank_timed_deferred_slice(
        &s_wf_rows,
        |((step, sid), a)| Some((*step, *sid, a)),
        |a| a.count,
        filtered_perf_series_cap("status:waterfall"),
        &mut key_arena,
        |&sid, buf| append_json_pair(buf, s(sid), ""),
    );
    push_total(
        out,
        bucket,
        "filtered_perf_series",
        "status:waterfall",
        total + series_overflow_reqs[0],
        truncated || series_overflow[0],
    );
    for (rank_idx, step, row_idx) in kept {
        let (_, agg) = &s_wf_rows[row_idx];
        let (start, end) = labels[rank_idx];
        agg.push(
            out,
            "filtered_perf_series",
            step,
            "status:waterfall",
            &key_arena[start..end],
        );
    }
}

#[derive(Default)]
struct SecIpAgg {
    ip_rows: f64,
    ips: Vec<u32>,
}

impl SecIpAgg {
    #[inline]
    fn record(&mut self, ip_id: u32, w: f64) {
        self.ip_rows += w;
        if ip_id != NO_IP && self.ips.last() != Some(&ip_id) {
            self.ips.push(ip_id);
        }
    }
}

struct SecIpCtx<'a> {
    out: &'a mut Out,
    bucket: i64,
    ip_entries: &'a [u32],
    key_arena: &'a mut String,
    hll_buf: &'a mut Vec<u8>,
}

fn emit_filtered_sec_ip<K>(
    ctx: &mut SecIpCtx<'_>,
    field: &str,
    map: FastMap<K, SecIpAgg>,
    overflow: (bool, f64),
    format_key: impl FnMut(&K, &mut String),
) {
    let (mut rows, kept, total, truncated) = top_rendered_items_into(
        map,
        |agg| agg.ip_rows,
        filtered_sec_cap(field),
        ctx.key_arena,
        format_key,
    );
    push_total(
        ctx.out,
        ctx.bucket,
        "filtered_sec",
        field,
        total + overflow.1,
        truncated || overflow.0,
    );
    for (row_idx, start, end) in kept {
        let agg = &mut rows[row_idx].1;
        let (hll, _) = sketch_ids(&mut agg.ips, ctx.ip_entries);
        ctx.hll_buf.clear();
        hll.encode_into(ctx.hll_buf);
        ctx.out.push(&[
            (C::Bundle, V::S("filtered_sec")),
            (C::Bucket, V::I(ctx.bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(&ctx.key_arena[start..end])),
            (C::Requests, V::F(agg.ip_rows)),
            (C::Count, V::F(agg.ip_rows)),
            (C::IpSketch, V::Bin(ctx.hll_buf.as_slice())),
        ]);
    }
}

fn write_filtered_sec<'a>(
    rows: &[Rows<'a>],
    ip_entries: &[u32],
    filter_cols: &[[Option<FieldCol<'a>>; FILTERED_ROLLUP_FIELDS.len()]],
    status_pivot: Option<&Pivot<'a>>,
    bucket: i64,
    out: &mut Out,
) {
    let Some(pivot) = status_pivot else {
        for field in FILTERED_SEC_FIELDS {
            push_total(out, bucket, "filtered_sec", field, 0.0, false);
        }
        return;
    };
    let mut statuses: Vec<String> = Vec::with_capacity(FILTERED_NET_STATUS_K);
    let mut pivot_to_sec: Vec<Option<u8>> = Vec::with_capacity(pivot.values.len());
    for value in &pivot.values {
        if !value.is_empty() && statuses.len() < FILTERED_NET_STATUS_K {
            pivot_to_sec.push(Some(statuses.len() as u8));
            statuses.push(value.as_ref().to_owned());
        } else {
            pivot_to_sec.push(None);
        }
    }
    if statuses.is_empty() && !pivot.truncated {
        for field in FILTERED_SEC_FIELDS {
            push_total(out, bucket, "filtered_sec", field, 0.0, false);
        }
        return;
    }

    let mut overview = [(0.0f64, 0.0f64); FILTERED_NET_STATUS_K];
    let mut header_bins = [[0.0f64; HEADER_BINS.len()]; FILTERED_NET_STATUS_K];
    let mut conn_reuse_bins = [[0.0f64; CONN_REUSE_BINS.len()]; FILTERED_NET_STATUS_K];
    let mut header_ips: FastMap<(u8, Cow<'a, str>), i64> = FastMap::default();
    let mut header_rows = 0.0f64;
    let mut uas: FastMap<(u8, Cow<'a, str>), Tally> = FastMap::default();
    let mut tls_sha_ips: FastMap<(u8, Cow<'a, str>), SecIpAgg> = FastMap::default();
    let mut tls_cipher_ips: FastMap<(u8, Cow<'a, str>), SecIpAgg> = FastMap::default();
    let mut ref_stem_ips: FastMap<(u8, String), SecIpAgg> = FastMap::default();
    let mut overflow = [false; FILTERED_SEC_FIELDS.len()];
    let mut overflow_reqs = [0.0f64; FILTERED_SEC_FIELDS.len()];
    let mut mark_overflow = |idx: usize, w: f64| {
        overflow[idx] = true;
        overflow_reqs[idx] += w;
    };
    let mut ua_scratch = String::new();
    let mut ref_scratch = String::new();

    for (at, r) in rows.iter().enumerate() {
        let c = &r.net;
        let status_col = filter_cols[at][0];
        let status_filter_is_rstatus = matches!(
            status_col,
            Some(FieldCol::I(a)) if r.status.is_some_and(|s| std::ptr::eq(a, s))
        );
        let tls_sha_col = FieldCol::resolve(r.batch, "tls_ciphers_sha");
        let tls_cipher_col = FieldCol::resolve(r.batch, "tls_cipher");
        let classify = |i: usize| -> (Option<u8>, bool) {
            if status_col.is_none() {
                return (None, false);
            }
            let slot = pivot.slot[at][i];
            if slot != NO_SLICE {
                let idx = usize::from(slot);
                if let Some(sid) = pivot_to_sec[idx] {
                    (Some(sid), false)
                } else if pivot.values[idx].is_empty() {
                    (None, false)
                } else {
                    (None, true)
                }
            } else if pivot.truncated {
                let has_non_empty = if status_filter_is_rstatus {
                    cell(r.status, i).is_some()
                } else {
                    let mut found = false;
                    if let Some(col) = status_col {
                        col.for_each_key(i, true, |_| found = true);
                    }
                    found
                };
                (None, has_non_empty)
            } else {
                (None, false)
            }
        };

        for &i in &r.live_rows {
            let w = r.row_weight(i);
            let (sec_status, sec_overflow) = classify(i);
            let ip = cell(r.ip, i).filter(|s| !s.is_empty());
            if let Some(sid) = sec_status {
                let sid_idx = usize::from(sid);
                let resp_bytes = cell(r.resp_bytes, i).unwrap_or(0) as f64;
                overview[sid_idx].0 += w;
                overview[sid_idx].1 += resp_bytes * w;
                if let Some(h) = c.header.get(i) {
                    header_bins[sid_idx][header_bin_idx(h)] += w;
                    if let Some(ip) = ip {
                        header_rows += w;
                        let h = h as i64;
                        header_ips
                            .entry((sid, Cow::Borrowed(ip)))
                            .and_modify(|m| *m = (*m).max(h))
                            .or_insert(h);
                    }
                }
                if let Some(cr) = c.conn_requests.get(i).filter(|&v| v.is_finite() && v > 0.0) {
                    conn_reuse_bins[sid_idx][conn_reuse_bin_idx(cr)] += w;
                }
                if let Some(ua) = cell(r.ua, i).filter(|s| !s.is_empty()) {
                    let t = uas.entry((sid, Cow::Borrowed(ua))).or_default();
                    t.requests += w;
                    t.bytes += resp_bytes * w;
                    t.count += if ip.is_some() { w } else { 0.0 };
                }
                if ip.is_some() {
                    let ip_id = r.ip_id[i];
                    for (col, map) in [
                        (tls_sha_col, &mut tls_sha_ips),
                        (tls_cipher_col, &mut tls_cipher_ips),
                    ] {
                        if let Some(col) = col {
                            col.for_each_key(i, true, |key| {
                                let rendered = key.render();
                                if !rendered.is_empty() {
                                    map.entry((sid, rendered)).or_default().record(ip_id, w);
                                }
                            });
                        }
                    }
                }
            } else if sec_overflow {
                mark_overflow(0, w);
                if c.header.get(i).is_some() {
                    mark_overflow(1, w);
                    if ip.is_some() {
                        mark_overflow(3, w);
                    }
                }
                if c.conn_requests
                    .get(i)
                    .is_some_and(|v| v.is_finite() && v > 0.0)
                {
                    mark_overflow(2, w);
                }
                if cell(r.ua, i).is_some_and(|s| !s.is_empty()) {
                    mark_overflow(4, w);
                }
                if ip.is_some() {
                    if let Some(col) = tls_sha_col {
                        let mut any = false;
                        col.for_each_key(i, true, |key| {
                            if !key.render().is_empty() {
                                any = true;
                            }
                        });
                        if any {
                            mark_overflow(5, w);
                        }
                    }
                    if let Some(col) = tls_cipher_col {
                        let mut any = false;
                        col.for_each_key(i, true, |key| {
                            if !key.render().is_empty() {
                                any = true;
                            }
                        });
                        if any {
                            mark_overflow(6, w);
                        }
                    }
                }
            }
        }

        for_each_ref_stem(r, &mut ua_scratch, &mut ref_scratch, |i, stem| {
            let w = r.row_weight(i);
            let (sec_status, sec_overflow) = classify(i);
            if let Some(sid) = sec_status {
                if let Some(agg) = ref_stem_ips.get_mut(&(sid, stem.to_owned())) {
                    agg.record(r.ip_id[i], w);
                } else {
                    let mut agg = SecIpAgg::default();
                    agg.record(r.ip_id[i], w);
                    ref_stem_ips.insert((sid, stem.to_owned()), agg);
                }
            } else if sec_overflow {
                mark_overflow(7, w);
            }
        });
    }

    let mut key_arena = String::new();
    let mut hll_buf = Vec::new();
    let s = |sid: u8| statuses[sid as usize].as_str();

    let ov_iter = overview
        .into_iter()
        .enumerate()
        .take(statuses.len())
        .filter_map(|(sid, (reqs, bw))| (reqs > 0.0).then_some((sid as u8, (reqs, bw))));
    let (ov_rows, ov_kept, ov_total, ov_trunc) = top_rendered_items_into(
        ov_iter,
        |&(reqs, _)| reqs,
        filtered_sec_cap("status:overview_bw"),
        &mut key_arena,
        |&sid, buf| append_json_pair(buf, s(sid), ""),
    );
    push_total(
        out,
        bucket,
        "filtered_sec",
        "status:overview_bw",
        ov_total + overflow_reqs[0],
        ov_trunc || overflow[0],
    );
    for (row_idx, start, end) in ov_kept {
        let (reqs, bw) = ov_rows[row_idx].1;
        out.push(&[
            (C::Bundle, V::S("filtered_sec")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("status:overview_bw")),
            (C::Value, V::S(&key_arena[start..end])),
            (C::Requests, V::F(reqs)),
            (C::TotalBandwidth, V::F(bw)),
        ]);
    }

    let hdr_iter = header_bins
        .into_iter()
        .enumerate()
        .take(statuses.len())
        .flat_map(|(sid, counts)| {
            HEADER_BINS
                .into_iter()
                .enumerate()
                .filter_map(move |(idx, label)| {
                    let n = counts[idx];
                    (n > 0.0).then_some(((sid as u8, label), n))
                })
        });
    let (hdr_rows, hdr_kept, hdr_total, hdr_trunc) = top_rendered_items_into(
        hdr_iter,
        |&n| n,
        filtered_sec_cap("status:req_header_size"),
        &mut key_arena,
        |&(sid, label), buf| append_json_pair(buf, s(sid), label),
    );
    push_total(
        out,
        bucket,
        "filtered_sec",
        "status:req_header_size",
        hdr_total + overflow_reqs[1],
        hdr_trunc || overflow[1],
    );
    for (row_idx, start, end) in hdr_kept {
        let n = hdr_rows[row_idx].1;
        out.push(&[
            (C::Bundle, V::S("filtered_sec")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("status:req_header_size")),
            (C::Value, V::S(&key_arena[start..end])),
            (C::Requests, V::F(n)),
        ]);
    }

    let cr_iter = conn_reuse_bins
        .into_iter()
        .enumerate()
        .take(statuses.len())
        .flat_map(|(sid, counts)| {
            CONN_REUSE_BINS
                .into_iter()
                .enumerate()
                .filter_map(move |(idx, label)| {
                    let n = counts[idx];
                    (n > 0.0).then_some(((sid as u8, label), n))
                })
        });
    let (cr_rows, cr_kept, cr_total, cr_trunc) = top_rendered_items_into(
        cr_iter,
        |&n| n,
        filtered_sec_cap("status:conn_reuse"),
        &mut key_arena,
        |&(sid, label), buf| append_json_pair(buf, s(sid), label),
    );
    push_total(
        out,
        bucket,
        "filtered_sec",
        "status:conn_reuse",
        cr_total + overflow_reqs[2],
        cr_trunc || overflow[2],
    );
    for (row_idx, start, end) in cr_kept {
        let n = cr_rows[row_idx].1;
        out.push(&[
            (C::Bundle, V::S("filtered_sec")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("status:conn_reuse")),
            (C::Value, V::S(&key_arena[start..end])),
            (C::Requests, V::F(n)),
        ]);
    }

    // Keep top FILTERED_SEC_HEADER_IP_PER_STATUS per status so each kept status's top 10 stay exact
    // across max-merges; sort kept rows globally by (value_max desc, rendered key asc) to match merge.rs.
    key_arena.clear();
    let mut by_sid: [Vec<(i64, usize, usize)>; FILTERED_NET_STATUS_K] = Default::default();
    for ((sid, ip), max_h) in header_ips {
        let start = key_arena.len();
        append_json_pair(&mut key_arena, s(sid), ip.as_ref());
        by_sid[usize::from(sid)].push((max_h, start, key_arena.len()));
    }
    let mut hip_trunc = overflow[3];
    let mut hip_kept: Vec<(i64, usize, usize)> = Vec::new();
    for list in &mut by_sid[..statuses.len()] {
        if list.len() > FILTERED_SEC_HEADER_IP_PER_STATUS {
            hip_trunc = true;
        }
        rank(
            list,
            |a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| key_arena[a.1..a.2].cmp(&key_arena[b.1..b.2]))
            },
            FILTERED_SEC_HEADER_IP_PER_STATUS,
        );
        hip_kept.extend(list.iter().copied());
    }
    hip_kept.sort_unstable_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| key_arena[a.1..a.2].cmp(&key_arena[b.1..b.2]))
    });
    push_total(
        out,
        bucket,
        "filtered_sec",
        "status:header_ip",
        header_rows + overflow_reqs[3],
        hip_trunc,
    );
    for (max_h, start, end) in hip_kept {
        out.push(&[
            (C::Bundle, V::S("filtered_sec")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("status:header_ip")),
            (C::Value, V::S(&key_arena[start..end])),
            (C::ValueMax, V::I(max_h)),
        ]);
    }

    let ua_total: f64 = uas.values().map(|t| t.requests).sum();
    let (ua_rows, ua_kept, _, ua_trunc) = top_rendered_items_into(
        uas,
        |t| t.bytes,
        filtered_sec_cap("status:bot_ua"),
        &mut key_arena,
        |(sid, ua), buf| append_json_pair(buf, s(*sid), ua.as_ref()),
    );
    push_total(
        out,
        bucket,
        "filtered_sec",
        "status:bot_ua",
        ua_total + overflow_reqs[4],
        ua_trunc || overflow[4],
    );
    for (row_idx, start, end) in ua_kept {
        let t = &ua_rows[row_idx].1;
        out.push(&[
            (C::Bundle, V::S("filtered_sec")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("status:bot_ua")),
            (C::Value, V::S(&key_arena[start..end])),
            (C::RespBytesSum, V::F(t.bytes)),
            (C::Requests, V::F(t.requests)),
            (C::Count, V::F(t.count)),
        ]);
    }

    let mut ip_ctx = SecIpCtx {
        out,
        bucket,
        ip_entries,
        key_arena: &mut key_arena,
        hll_buf: &mut hll_buf,
    };
    emit_filtered_sec_ip(
        &mut ip_ctx,
        "status:tls_ciphers_sha_ip",
        tls_sha_ips,
        (overflow[5], overflow_reqs[5]),
        |(sid, v), buf| append_json_pair(buf, s(*sid), v.as_ref()),
    );
    emit_filtered_sec_ip(
        &mut ip_ctx,
        "status:tls_cipher_ip",
        tls_cipher_ips,
        (overflow[6], overflow_reqs[6]),
        |(sid, v), buf| append_json_pair(buf, s(*sid), v.as_ref()),
    );
    emit_filtered_sec_ip(
        &mut ip_ctx,
        "status:ref_stem_ip",
        ref_stem_ips,
        (overflow[7], overflow_reqs[7]),
        |(sid, v), buf| append_json_pair(buf, s(*sid), v.as_str()),
    );
}

fn write_asset_urls(rows: &[Rows], bucket: i64, out: &mut Out) {
    type AssetUrlKey<'a> = (&'a str, &'a str, Cow<'a, str>);
    let mut large: FastMap<AssetUrlKey<'_>, AssetUrl> = FastMap::default();
    let mut low: FastMap<AssetUrlKey<'_>, AssetUrl> = FastMap::default();
    for r in rows {
        let c = &r.net;
        for &i in &r.live_rows {
            let w = r.row_weight(i);
            let url = c.url.get(i, false).unwrap_or("/");
            let raw_enc = c.encoding.get(i, true).unwrap_or("unknown");
            let match_enc = if raw_enc.eq_ignore_ascii_case("none") {
                Some("none")
            } else if raw_enc.eq_ignore_ascii_case("identity") {
                Some("identity")
            } else {
                None
            };
            let mut kind: Option<&str> = None;
            if let Some(enc) = match_enc {
                let k = *kind.get_or_insert_with(|| {
                    asset_type(
                        c.asset_type.get(i, true),
                        c.content_type.get(i, false),
                        Some(url),
                    )
                });
                if matches!(k, "JavaScript" | "CSS" | "HTML" | "JSON") {
                    let entry = large.entry((url, k, Cow::Borrowed(enc))).or_default();
                    entry.large_requests += w;
                    entry.large_bytes += c.body.get(i).unwrap_or(0.0) * w;
                    if let Some(status) = cell(r.status, i) {
                        entry.large_status =
                            Some(entry.large_status.map_or(status, |min| min.min(status)));
                    }
                }
            }
            if let Some(ttl) = c.ttl.get(i).filter(|ttl| *ttl < 3600.0) {
                let (raw_cache, cache_state) = r.net_cache_state(i, false);
                if !cache_state.is_hit() {
                    let k = *kind.get_or_insert_with(|| {
                        asset_type(
                            c.asset_type.get(i, true),
                            c.content_type.get(i, false),
                            Some(url),
                        )
                    });
                    let normalized_cache = ascii_case(raw_cache.unwrap_or("OTHER"), true);
                    let entry = low.entry((url, k, normalized_cache)).or_default();
                    entry.low_requests += w;
                    entry.low_ttl += ttl * w;
                }
            }
        }
    }
    for (field, map) in [("large", large), ("low_ttl", low)] {
        let total: f64 = map
            .values()
            .map(|a| {
                if field == "large" {
                    a.large_requests
                } else {
                    a.low_requests
                }
            })
            .sum();
        let mut ranked: Vec<_> = map.into_iter().collect();
        let truncated = ranked.len() > ASSET_URL_K;
        rank(
            &mut ranked,
            |a, b| {
                let ar = if field == "large" {
                    a.1.large_requests
                } else {
                    a.1.low_requests
                };
                let br = if field == "large" {
                    b.1.large_requests
                } else {
                    b.1.low_requests
                };
                cmp_f64_desc(ar, br).then_with(|| a.0.cmp(&b.0))
            },
            ASSET_URL_K,
        );
        push_total(out, bucket, "asset_urls", field, total, truncated);
        for ((url, kind, value), a) in ranked {
            let key =
                serde_json::to_string(&[url, kind, value.as_ref()]).expect("strings serialize");
            let requests = if field == "large" {
                a.large_requests
            } else {
                a.low_requests
            };
            let mut row: RowBuf<'_, 10> = RowBuf::new();
            row.extend_from_slice(&[
                (C::Bundle, V::S("asset_urls")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(&key)),
                (C::Requests, V::F(requests)),
                (C::CacheStateV2Requests, V::F(requests)),
            ]);
            if field == "large" {
                row.extend_from_slice(&[
                    (C::RespBytesSum, V::F(a.large_bytes)),
                    (C::StatusMin, a.large_status.map_or(V::Null, V::I)),
                ]);
            } else {
                row.push(C::TtlSum, V::F(a.low_ttl));
            }
            out.push(row.as_slice());
        }
    }
}

fn write_sample(rows: &[Rows], sample: Vec<SampleAt>, out: &mut Out) {
    for (key, ts, at, i) in sample {
        let r = &rows[at];
        out.push(&[
            (C::Bundle, V::S("sample")),
            (C::Bucket, V::I(ts)),
            (C::Value, opt_s(cell(r.cache, i))),
            (C::TtfbSum, cell(r.ttfb, i).map_or(V::Null, V::F)),
            (C::ElapsedUs, cell(r.elapsed, i).map_or(V::Null, V::I)),
            (C::OttfbUs, cell(r.ottfb, i).map_or(V::Null, V::I)),
            (
                C::RttSum,
                r.net.rtt.get(i).map_or(V::Null, |v| V::I(v.round() as i64)),
            ),
            (C::SampleKey, V::I(key)),
        ]);
    }
}

/// The /security and /fastly-value rows in one pass over the rows, each with its `dim_totals`:
/// - `header_ip` `ip`: the largest request header (`value_max`) per non-empty IP, top
///   [`HEADER_IP_K`] (/security top IPs by header size);
/// - `bot_ua` `ua`: response bytes, requests and requests with a non-empty IP per non-empty user
///   agent, top [`DIM_K`] by bytes (/security bot efficiency and well-known bots);
/// - `tls_fp` `fp`: requests and proxied requests per `COALESCE(NULLIF(ja3, ''), NULLIF(ja4, ''))`,
///   and `fp_country` the requests per JSON `[fp, country]`, each top [`TLS_FP_K`] (/security
///   threat intel);
/// - `value`: per UTC day, [`VALUE_FIELDS`] (/fastly-value caching, performance, security, bots
///   and Image Optimizer);
/// - `proxy` `sample`: the [`SAMPLE_K`] rows with an RTT minimum and the smallest `sample_key`
///   (the zero-padded value), with /security proxies' columns.
fn write_ext(rows: &[Rows], bucket: i64, out: &mut Out) {
    let mut header_ips: FastMap<Cow<str>, i64> = FastMap::default();
    let mut header_rows = 0.0f64;
    let mut uas: FastMap<Cow<str>, Tally> = FastMap::default();
    let mut fps: FastMap<Cow<str>, Tally> = FastMap::default();
    let mut fp_countries: FastMap<(&str, &str), Tally> = FastMap::default();
    let mut values: [FastMap<(i64, Cow<str>), ValueAgg>; 7] = Default::default();
    let mut pairs: FastMap<(i64, &str, &str), ValueAgg> = FastMap::default();
    let mut proxy: std::collections::BinaryHeap<(i64, usize, usize)> =
        std::collections::BinaryHeap::with_capacity(SAMPLE_K + 1);
    let mut proxy_rows = 0.0f64;
    for (at, r) in rows.iter().enumerate() {
        let c = &r.net;
        for &i in &r.live_rows {
            let w = r.row_weight(i);
            let day = r.ts.value(i).div_euclid(DAY_MS) * DAY_MS;
            let ip = cell(r.ip, i).filter(|s| !s.is_empty());
            if let (Some(ip), Some(h)) = (ip, c.header.get(i)) {
                header_rows += w;
                let h = h as i64;
                header_ips
                    .entry(Cow::Borrowed(ip))
                    .and_modify(|m| *m = (*m).max(h))
                    .or_insert(h);
            }
            if let Some(ua) = cell(r.ua, i).filter(|s| !s.is_empty()) {
                let t = uas.entry(Cow::Borrowed(ua)).or_default();
                t.requests += w;
                t.bytes += cell(r.resp_bytes, i).unwrap_or(0) as f64 * w;
                t.count += if ip.is_some() { w } else { 0.0 };
            }
            let fp = c
                .ja3
                .get(i, true)
                .or_else(|| cell(r.ja4, i).filter(|s| !s.is_empty()));
            if let Some(fp) = fp {
                let t = fps.entry(Cow::Borrowed(fp)).or_default();
                t.requests += w;
                t.count += if c.p_type.get(i, true).is_some() {
                    w
                } else {
                    0.0
                };
                if let Some(country) = cell(r.country, i) {
                    fp_countries.entry((fp, country)).or_default().requests += w;
                }
            }

            let (cache_raw, cache_state_net) = r.net_cache_state(i, true);
            let class = cache_class_of(cache_raw, cache_state_net);
            let body = c.body.get(i);
            let edge = cell(r.edge, i);
            let v = values[0].entry((day, Cow::Borrowed(class))).or_default();
            v.add_body(body, w);
            if let Some(e) = c.tp_elapsed.get(i) {
                v.elapsed.0 += e * w;
                v.elapsed.1 += w;
            }
            if edge == Some(false) {
                values[1]
                    .entry((day, Cow::Borrowed(class)))
                    .or_default()
                    .requests += w;
            }
            let out_format = c.out_format.get(i, true);
            if out_format.is_some() {
                values[2]
                    .entry((day, Cow::Borrowed(leg(edge))))
                    .or_default()
                    .add_body(body, w);
            }
            let io = c.io_in.get(i).zip(c.io_out.get(i));
            if let Some((io_in, io_out)) = io {
                let v = values[3].entry((day, Cow::Borrowed(""))).or_default();
                v.requests += w;
                v.io.0 += io_in * w;
                v.io.1 += io_out * w;
            }
            if let Some(name) = c.bot_name.get(i, true) {
                values[4]
                    .entry((day, Cow::Borrowed(name)))
                    .or_default()
                    .requests += w;
            }
            if let Some(sig) = cell(c.waf_sig, i) {
                for signal in sig.split(',').filter(|s| !s.is_empty()) {
                    values[5]
                        .entry((day, Cow::Borrowed(signal)))
                        .or_default()
                        .requests += w;
                }
            }
            if let (Some(input), Some(output)) = (c.in_format.get(i, true), out_format) {
                let v = pairs.entry((day, input, output)).or_default();
                v.requests += w;
                if let Some((io_in, io_out)) = io.filter(|(_, o)| *o != 0.0) {
                    v.ratio.0 += (io_in / io_out) * w;
                    v.ratio.1 += w;
                }
            }

            if c.rtt_min.get(i).is_some() {
                proxy_rows += w;
                let key = sample_key(
                    c.req_id.get(i, false),
                    r.ts.value(i),
                    c.url.get(i, false),
                    cell(r.ip, i),
                    i,
                );
                let entry = (key, at, i);
                if proxy.len() < SAMPLE_K {
                    proxy.push(entry);
                } else if proxy.peek().is_some_and(|top| entry < *top) {
                    proxy.pop();
                    proxy.push(entry);
                }
            }
        }
    }

    let (kept, _, truncated) = top_untimed(header_ips, |m| *m as f64, HEADER_IP_K);
    push_total(out, bucket, "header_ip", "ip", header_rows, truncated);
    for (ip, max) in &kept {
        out.push(&[
            (C::Bundle, V::S("header_ip")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ip")),
            (C::Value, V::S(ip)),
            (C::ValueMax, V::I(*max)),
        ]);
    }
    drop(kept);

    let crawler_uas: FastMap<Cow<str>, (f64, f64)> = uas
        .iter()
        .filter(|(ua, _)| is_crawler_ua(ua))
        .map(|(ua, t)| (ua.clone(), (t.requests, t.bytes)))
        .collect();
    let (kept_crawlers, total_crawlers, truncated_crawlers) =
        top_untimed(crawler_uas, |&(reqs, _)| reqs, DIM_K);
    push_total(
        out,
        bucket,
        "crawler_ua",
        "ua",
        total_crawlers,
        truncated_crawlers,
    );
    for (ua, (requests, bytes)) in &kept_crawlers {
        out.push(&[
            (C::Bundle, V::S("crawler_ua")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ua")),
            (C::Value, V::S(ua)),
            (C::Requests, V::F(*requests)),
            (C::RespBytesSum, V::F(*bytes)),
        ]);
    }
    drop(kept_crawlers);

    let total = uas.values().map(|t| t.requests).sum();
    let (kept, _, truncated) = top_untimed(uas, |t| t.bytes, DIM_K);
    push_total(out, bucket, "bot_ua", "ua", total, truncated);
    for (ua, t) in &kept {
        out.push(&[
            (C::Bundle, V::S("bot_ua")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ua")),
            (C::Value, V::S(ua)),
            (C::RespBytesSum, V::F(t.bytes)),
            (C::Requests, V::F(t.requests)),
            (C::Count, V::F(t.count)),
        ]);
    }
    drop(kept);

    let countries: FastMap<Cow<str>, Tally> = fp_countries
        .into_iter()
        .map(|(key, t)| {
            let key = serde_json::to_string(&key).expect("strings serialize");
            (Cow::Owned(key), t)
        })
        .collect();
    for (field, map) in [("fp", fps), ("fp_country", countries)] {
        let (kept, total, truncated) = top_untimed(map, |t| t.requests, TLS_FP_K);
        push_total(out, bucket, "tls_fp", field, total, truncated);
        for (value, t) in &kept {
            let count = if field == "fp" {
                V::F(t.count)
            } else {
                V::Null
            };
            out.push(&[
                (C::Bundle, V::S("tls_fp")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(value)),
                (C::Requests, V::F(t.requests)),
                (C::Count, count),
            ]);
        }
    }

    values[6] = pairs
        .into_iter()
        .map(|((day, input, output), v)| {
            let key = serde_json::to_string(&(input, output)).expect("strings serialize");
            ((day, Cow::Owned(key)), v)
        })
        .collect();
    for (field, map) in VALUE_FIELDS.iter().zip(values) {
        let (kept, total, truncated) = top_timed(map, |v| v.requests, value_keep(field));
        push_total(out, bucket, "value", field, total, truncated);
        for (day, value, v) in &kept {
            v.push(out, *day, field, value);
        }
    }

    push_total(
        out,
        bucket,
        "proxy",
        "sample",
        proxy_rows,
        proxy_rows > SAMPLE_K as f64,
    );
    let mut last = None;
    for (key, at, i) in proxy.into_sorted_vec() {
        // Rows sharing a key (a repeated request id) are one row, as a bundle merges them.
        if last.replace(key) == Some(key) {
            continue;
        }
        let (r, c) = (&rows[at], &rows[at].net);
        let num = |v: Option<f64>| v.map_or(V::Null, V::F);
        out.push(&[
            (C::Bundle, V::S("proxy")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("sample")),
            (C::Value, V::S(&format!("{key:019}"))),
            (C::Requests, V::F(1.0)),
            (C::Ip, opt_s(cell(r.ip, i))),
            (C::Asn, cell(r.asn, i).map_or(V::Null, V::I)),
            (C::RttMin, num(c.rtt_min.get(i))),
            (C::TcpRtt, num(c.proxy_rtt.get(i))),
            (C::LatSum, num(c.lat.get(i))),
            (C::LonSum, num(c.lon.get(i))),
            (C::Pop, opt_s(c.pop.get(i, false))),
            (C::Country, opt_s(cell(r.country, i))),
            (C::Label, opt_s(c.plain_city.get(i, false))),
        ]);
    }
}

const AUTH_TOKENS: [&str; 21] = [
    "login",
    "signin",
    "sign-in",
    "log-in",
    "auth",
    "oauth",
    "openid",
    "token",
    "sso",
    "saml",
    "session",
    "account",
    "password",
    "passwd",
    "passwrd",
    "credential",
    "xmlrpc",
    "mfa",
    "otp",
    "2fa",
    "verify",
];

const NEW_PROBE_TOKENS: [&str; 20] = [
    "admin",
    ".env",
    ".git",
    "wp-",
    "phpmyadmin",
    "config",
    "backup",
    "shell",
    "passwd",
    "xmlrpc",
    "actuator",
    "console",
    "cgi-bin",
    ".php",
    ".asp",
    "../../",
    "swagger",
    "api-docs",
    "graphql",
    "debug",
];

const URL_FLAG_AUTH: u8 = 1;
const URL_FLAG_PROBE: u8 = 2;

const FIRST_BYTE_MASK: [u8; 256] = {
    let mut table = [0u8; 256];
    let mut i = 0;
    while i < AUTH_TOKENS.len() {
        table[AUTH_TOKENS[i].as_bytes()[0] as usize] |= URL_FLAG_AUTH;
        i += 1;
    }
    let mut i = 0;
    while i < NEW_PROBE_TOKENS.len() {
        table[NEW_PROBE_TOKENS[i].as_bytes()[0] as usize] |= URL_FLAG_PROBE;
        i += 1;
    }
    table
};

/// Bit 0 = matches `AUTH_TOKENS`, bit 1 = matches `NEW_PROBE_TOKENS` (ASCII case-insensitive,
/// non-ASCII bytes untouched).
pub(super) fn url_token_flags(url: &str, scratch: &mut Vec<u8>) -> u8 {
    let raw = url.as_bytes();
    if raw.len() < 3 {
        return 0;
    }
    let bytes = if raw.iter().any(u8::is_ascii_uppercase) {
        scratch.clear();
        scratch.extend(raw.iter().map(u8::to_ascii_lowercase));
        scratch.as_slice()
    } else {
        raw
    };
    let mut flags = 0u8;
    let limit = bytes.len() - 2;
    for i in 0..limit {
        let mask = FIRST_BYTE_MASK[bytes[i] as usize];
        if mask & !flags == 0 {
            continue;
        }
        let rest = &bytes[i..];
        let matched = match bytes[i] {
            b'.' => {
                u8::from(
                    rest.starts_with(b".env")
                        || rest.starts_with(b".git")
                        || rest.starts_with(b".php")
                        || rest.starts_with(b".asp")
                        || rest.starts_with(b"../../"),
                ) * URL_FLAG_PROBE
            }
            b'2' => u8::from(rest.starts_with(b"2fa")) * URL_FLAG_AUTH,
            b'a' => {
                let mut m = 0;
                if flags & URL_FLAG_AUTH == 0
                    && (rest.starts_with(b"auth") || rest.starts_with(b"account"))
                {
                    m |= URL_FLAG_AUTH;
                }
                if flags & URL_FLAG_PROBE == 0
                    && (rest.starts_with(b"admin")
                        || rest.starts_with(b"actuator")
                        || rest.starts_with(b"api-docs"))
                {
                    m |= URL_FLAG_PROBE;
                }
                m
            }
            b'b' => u8::from(rest.starts_with(b"backup")) * URL_FLAG_PROBE,
            b'c' => {
                let mut m = 0;
                if flags & URL_FLAG_AUTH == 0 && rest.starts_with(b"credential") {
                    m |= URL_FLAG_AUTH;
                }
                if flags & URL_FLAG_PROBE == 0
                    && (rest.starts_with(b"config")
                        || rest.starts_with(b"console")
                        || rest.starts_with(b"cgi-bin"))
                {
                    m |= URL_FLAG_PROBE;
                }
                m
            }
            b'd' => u8::from(rest.starts_with(b"debug")) * URL_FLAG_PROBE,
            b'g' => u8::from(rest.starts_with(b"graphql")) * URL_FLAG_PROBE,
            b'l' => {
                u8::from(rest.starts_with(b"login") || rest.starts_with(b"log-in")) * URL_FLAG_AUTH
            }
            b'm' => u8::from(rest.starts_with(b"mfa")) * URL_FLAG_AUTH,
            b'o' => {
                u8::from(
                    rest.starts_with(b"oauth")
                        || rest.starts_with(b"openid")
                        || rest.starts_with(b"otp"),
                ) * URL_FLAG_AUTH
            }
            b'p' => {
                if rest.starts_with(b"passwd") {
                    URL_FLAG_AUTH | URL_FLAG_PROBE
                } else {
                    let mut m = 0;
                    if flags & URL_FLAG_AUTH == 0
                        && (rest.starts_with(b"password") || rest.starts_with(b"passwrd"))
                    {
                        m |= URL_FLAG_AUTH;
                    }
                    if flags & URL_FLAG_PROBE == 0 && rest.starts_with(b"phpmyadmin") {
                        m |= URL_FLAG_PROBE;
                    }
                    m
                }
            }
            b's' => {
                let mut m = 0;
                if flags & URL_FLAG_AUTH == 0
                    && (rest.starts_with(b"signin")
                        || rest.starts_with(b"sign-in")
                        || rest.starts_with(b"sso")
                        || rest.starts_with(b"saml")
                        || rest.starts_with(b"session"))
                {
                    m |= URL_FLAG_AUTH;
                }
                if flags & URL_FLAG_PROBE == 0
                    && (rest.starts_with(b"shell") || rest.starts_with(b"swagger"))
                {
                    m |= URL_FLAG_PROBE;
                }
                m
            }
            b't' => u8::from(rest.starts_with(b"token")) * URL_FLAG_AUTH,
            b'v' => u8::from(rest.starts_with(b"verify")) * URL_FLAG_AUTH,
            b'w' => u8::from(rest.starts_with(b"wp-")) * URL_FLAG_PROBE,
            b'x' if rest.starts_with(b"xmlrpc") => URL_FLAG_AUTH | URL_FLAG_PROBE,
            _ => 0,
        };
        flags |= matched;
        if flags == URL_FLAG_AUTH | URL_FLAG_PROBE {
            return flags;
        }
    }
    flags
}

fn is_deep_url(url: &str) -> bool {
    url.starts_with('/') && url.bytes().filter(|&b| b == b'/').count() >= 3 && !url.contains('.')
}

fn stale_chrome_major(ua: &str) -> Option<&str> {
    let idx = ua.find("Chrome/")?;
    let rest = &ua[idx + "Chrome/".len()..];
    let dot = rest.find('.')?;
    let digits = &rest[..dot];
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let major: u32 = digits.parse().ok()?;
    if major >= 131 {
        return None;
    }
    if contains_ci(ua, "bot") || contains_ci(ua, "crawler") || contains_ci(ua, "spider") {
        return None;
    }
    Some(digits)
}

fn insight_source_coverage_common(rows: &[Rows]) -> Option<Option<BTreeSet<String>>> {
    let fields = crate::catalog::data()["fields"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let mut common: Option<BTreeSet<String>> = None;
    let mut previous = None;
    for row in rows {
        if row.live_rows.is_empty() {
            continue;
        }
        let values: &StringArray = col(row.batch, "_fla_source_fields_v1")?;
        for &i in &row.live_rows {
            if values.is_null(i) {
                return None;
            }
            let marker = values.value(i);
            if previous == Some(marker) {
                continue;
            }
            previous = Some(marker);
            let (_, custom) = marker.split_once(':')?;
            let bits = crate::catalog::source_marker_bytes(marker)?;
            if common.as_ref().is_some_and(BTreeSet::is_empty) {
                continue;
            }
            let mut available = BTreeSet::new();
            for field in fields {
                let (Some(id), Some(slot)) = (field["id"].as_str(), field["wire_slot"].as_u64())
                else {
                    continue;
                };
                if bits
                    .get(slot as usize / 8)
                    .is_some_and(|byte| byte & (1 << (slot % 8)) != 0)
                {
                    available.insert(id.to_owned());
                }
            }
            for entry in custom.split(',').filter(|_| !custom.is_empty()) {
                if !entry.starts_with('!')
                    && !fields.iter().any(|field| {
                        field["id"].as_str() == Some(entry) && field["wire_slot"].as_u64().is_some()
                    })
                {
                    available.insert(entry.to_owned());
                }
            }
            match &mut common {
                Some(existing) => {
                    existing.retain(|name| available.contains(name));
                }
                None => common = Some(available),
            }
        }
    }
    Some(common.filter(|fields| !fields.is_empty()))
}

fn write_insight_source_coverage(
    coverage: Option<&Option<BTreeSet<String>>>,
    bucket: i64,
    out: &mut Out,
) {
    let Some(common) = coverage else {
        return;
    };
    push_total(
        out,
        bucket,
        "ins_source",
        "!source_coverage:complete_v1",
        0.0,
        false,
    );
    let Some(common) = common else {
        return;
    };
    push_total(out, bucket, "ins_source", SOURCE_CAPTURE_PROOF, 0.0, false);
    for field in common {
        push_total(out, bucket, "ins_source", field, 0.0, false);
    }
}

fn insight_sampling_unsampled(rows: &[Rows]) -> bool {
    rows.iter().all(|row| {
        if row.live_rows.is_empty() {
            return true;
        }
        let Some(markers): Option<&StringArray> = col(row.batch, "_fla_source_fields_v1") else {
            return false;
        };
        if row.sample_prob.is_none() && row.batch.schema().field_with_name("sample_prob").is_ok() {
            return false;
        }
        let mut previous = None;
        let mut enabled = None;
        row.live_rows.iter().all(|&i| {
            if markers.is_null(i) {
                return false;
            }
            let marker = markers.value(i);
            if previous != Some(marker) {
                enabled = crate::catalog::source_marker_complete_probability_v2(marker);
                previous = Some(marker);
            }
            let Some(enabled) = enabled else {
                return false;
            };
            let prob = row
                .sample_prob
                .filter(|prob| prob.is_valid(i))
                .map(|prob| prob.value(i));
            if enabled {
                prob == Some(1.0)
            } else {
                prob.is_none()
            }
        })
    })
}

fn write_insight_sampling_coverage(unsampled: bool, bucket: i64, out: &mut Out) {
    if unsampled {
        push_total(
            out,
            bucket,
            "ins_source",
            "!sampling:unsampled_v2",
            0.0,
            false,
        );
    }
}

fn write_insight_status_coverage(rows: &[Rows], bucket: i64, out: &mut Out) {
    if rows.iter().all(|row| {
        row.live_rows
            .iter()
            .all(|&i| cell(row.status, i).is_some_and(|status| status > 0))
    }) {
        push_total(out, bucket, "ins_source", "!status:positive_v1", 0.0, false);
    }
}

fn write_insight_shield_leg_coverage(rows: &[Rows], bucket: i64, out: &mut Out) {
    if rows.iter().all(|row| {
        row.live_rows
            .iter()
            .all(|&i| cell(row.edge, i) != Some(false) || row.net.prid.get(i, true).is_none())
    }) {
        push_total(out, bucket, "ins_source", "!prid:none_v1", 0.0, false);
    }
}

const NO_URL_ENTRY: u32 = u32::MAX;

#[inline]
fn is_uncompressed_pcr_encoding(encoding: Option<&str>) -> bool {
    let (norm, comp) = classify_encoding(encoding);
    if comp {
        return false;
    }
    if norm == "uncompressed" {
        return true;
    }
    if matches!(norm, "br" | "gzip" | "zstd") {
        return false;
    }
    !contains_ci(norm, "deflate")
}

#[inline]
fn has_pcr_ext(s: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    while i + 3 <= b.len() {
        if b[i] == b'.' {
            let rest = &b[i + 1..];
            if rest.len() >= 2 && rest[..2].eq_ignore_ascii_case(b"js") {
                return true;
            }
            if rest.len() >= 3
                && (rest[..3].eq_ignore_ascii_case(b"css")
                    || rest[..3].eq_ignore_ascii_case(b"svg")
                    || rest[..3].eq_ignore_ascii_case(b"xml")
                    || rest[..3].eq_ignore_ascii_case(b"txt"))
            {
                return true;
            }
            if rest.len() >= 4
                && (rest[..4].eq_ignore_ascii_case(b"html")
                    || rest[..4].eq_ignore_ascii_case(b"json"))
            {
                return true;
            }
        }
        i += 1;
    }
    false
}

fn top_untimed_ip<'a, T>(
    map: FastMap<u32, T>,
    ip_strs: &[&'a str],
    requests: impl Fn(&T) -> f64,
    keep: usize,
) -> (Vec<(&'a str, T)>, f64, bool) {
    let total = map.values().map(&requests).sum();
    let truncated = map.len() > keep;
    let mut ranked: Vec<(&'a str, T)> = map
        .into_iter()
        .map(|(id, v)| (ip_strs[id as usize], v))
        .collect();
    rank(
        &mut ranked,
        |a, b| cmp_f64_desc(requests(&a.1), requests(&b.1)).then_with(|| a.0.cmp(b.0)),
        keep,
    );
    (ranked, total, truncated)
}

fn emit_ins_sketch<S: AsRef<str>>(
    out: &mut Out,
    bucket: i64,
    field: &str,
    kept: Vec<(S, InsSketchAgg)>,
    total: f64,
    truncated: bool,
) {
    push_total(out, bucket, "ins_ip", field, total, truncated);
    for (value, x) in kept {
        let blob_a = x.sketch_a.map(HllBuilder::to_bytes);
        let blob_b = x.sketch_b.map(HllBuilder::to_bytes);
        let mut row: RowBuf<'_, 8> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S("ins_ip")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Value, V::S(value.as_ref())),
            (C::Requests, V::F(x.requests)),
        ]);
        if let Some(b) = blob_a.as_deref() {
            row.push(C::AuthPathSketch, V::Bin(b));
        }
        if let Some(b) = blob_b.as_deref() {
            row.push(C::NotFoundPathSketch, V::Bin(b));
        }
        out.push(row.as_slice());
    }
}

/// The /insights and /shielding URL/IP/route rows (`ins_url`, `ins_ip`, and `shield_routes`), in [`GROUPS`] order.
fn write_insights(rows: &[Rows], ip_entries: &[u32], ip_strs: &[&str], bucket: i64, out: &mut Out) {
    let mut ins_urls: FastMap<Cow<str>, InsUrlAgg> = FastMap::default();
    let mut ins_url_pcr: FastMap<Cow<str>, InsUrlPcrAgg> = FastMap::default();
    let mut ins_ips: FastMap<u32, InsIpAgg> = FastMap::default();
    let mut ins_ip_win: FastMap<u32, InsIpWinAgg> = FastMap::default();
    let mut ins_ip_rsa: FastMap<u32, InsIpRsaAgg> = FastMap::default();
    let mut fp_cov_ja4: f64 = 0.0;
    let mut fp_cov_ja3: f64 = 0.0;
    let mut stale_browsers: FastMap<&str, InsSketchAgg> = FastMap::default();
    let mut ip_ls: FastMap<u32, InsIpHistAgg> = FastMap::default();
    let mut ip_odc: FastMap<u32, InsSketchAgg> = FastMap::default();
    let mut ip_ca: FastMap<u32, InsIpHistAgg> = FastMap::default();
    let mut ip_sh: FastMap<u32, InsSketchAgg> = FastMap::default();
    let mut rfd_ja4: FastMap<Cow<str>, InsSketchAgg> = FastMap::default();
    let mut rfd_ja3: FastMap<Cow<str>, InsSketchAgg> = FastMap::default();
    let mut asn_entries: FastMap<i64, u32> = FastMap::default();
    let mut url_scratch: Vec<u8> = Vec::new();
    let mut url_flags: FastMap<&str, (u8, u32)> = FastMap::default();
    let mut last_url: Option<(&str, u8, u32)> = None;
    for r in rows {
        let url_col = FieldCol::resolve(r.batch, "url");
        for &i in &r.live_rows {
            let w = r.row_weight(i);
            let status = cell(r.status, i);
            if let Some(col) = &url_col {
                let err = if status.is_some_and(|s| s >= 400) {
                    w
                } else {
                    0.0
                };
                let s5 = if status.is_some_and(|s| s >= 500) {
                    w
                } else {
                    0.0
                };
                let state = r.cache_state(i);
                let hit = if state.is_hit() { w } else { 0.0 };
                let miss = if state.outcome == Outcome::Miss {
                    w
                } else {
                    0.0
                };
                let pass = if state.outcome == Outcome::Pass {
                    w
                } else {
                    0.0
                };
                let has_pcr_encoding = !r.net.encoding.0.is_empty()
                    && status == Some(200)
                    && cell(r.resp_bytes, i).is_some_and(|b| b >= 1024);
                let uncompressed =
                    has_pcr_encoding && is_uncompressed_pcr_encoding(r.net.encoding.get(i, true));
                col.for_each_key(i, false, |key| {
                    let rendered = key.render();
                    if has_pcr_encoding && has_pcr_ext(&rendered) {
                        if let Some(pcr) = ins_url_pcr.get_mut(rendered.as_ref()) {
                            pcr.requests += w;
                            if uncompressed {
                                pcr.uncompressed += w;
                            }
                        } else {
                            ins_url_pcr.insert(
                                rendered.clone(),
                                InsUrlPcrAgg {
                                    requests: w,
                                    uncompressed: if uncompressed { w } else { 0.0 },
                                },
                            );
                        }
                    }
                    let u = ins_urls.entry(rendered).or_default();
                    u.requests += w;
                    u.errors += err;
                    u.s5 += s5;
                    u.hit += hit;
                    u.miss += miss;
                    u.pass += pass;
                });
            }
            let ip = cell(r.ip, i).filter(|s| !s.is_empty());
            let (ip_entry, ip_exact) = match ip {
                Some(ip_s) => {
                    let hash_id = r.ip_id[i];
                    let exact_id = r.ip_exact_id(i);
                    debug_assert_ne!(hash_id, NO_IP);
                    debug_assert_ne!(exact_id, NO_IP);
                    debug_assert_eq!(ip_strs[exact_id as usize], ip_s);
                    (Some(ip_entries[hash_id as usize]), Some(exact_id))
                }
                None => (None, None),
            };
            if let Some(ip_id) = ip_exact {
                if !r.net.header.0.is_empty() {
                    let rsa = ins_ip_rsa.entry(ip_id).or_default();
                    rsa.requests += w;
                    if let Some(bytes) = r.net.header.get(i) {
                        rsa.count += w;
                        rsa.sum += bytes * w;
                    }
                }
            }
            let ja4 = cell(r.ja4, i).filter(|s| !s.is_empty());
            let ja3 = r.net.ja3.get(i, true);
            if ja4.is_some() {
                fp_cov_ja4 += w;
            }
            if ja3.is_some() {
                fp_cov_ja3 += w;
            }
            if let Some(ua) = cell(r.ua, i).filter(|s| !s.is_empty()) {
                if let Some(major) = stale_chrome_major(ua) {
                    let sb = stale_browsers.entry(major).or_default();
                    sb.requests += w;
                    if let Some(entry) = ip_entry {
                        sb.sketch_a
                            .get_or_insert_with(HllBuilder::default)
                            .push_entry(entry);
                    }
                }
            }
            if (ja4.is_some() || ja3.is_some()) && r.net.p_type.get(i, true) != Some("hosting") {
                let asn_entry = r.net.asn.get(i).map(|v| {
                    let asn = v as i64;
                    *asn_entries
                        .entry(asn)
                        .or_insert_with(|| hll_entry(hll_hash(&asn.to_string())))
                });
                if let Some(fp) = ja4 {
                    let agg = rfd_ja4.entry(Cow::Borrowed(fp)).or_default();
                    agg.requests += w;
                    if let Some(entry) = ip_entry {
                        agg.sketch_a
                            .get_or_insert_with(HllBuilder::default)
                            .push_entry(entry);
                    }
                    if let Some(entry) = asn_entry {
                        agg.sketch_b
                            .get_or_insert_with(HllBuilder::default)
                            .push_entry(entry);
                    }
                }
                if let Some(fp) = ja3 {
                    let agg = rfd_ja3.entry(Cow::Borrowed(fp)).or_default();
                    agg.requests += w;
                    if let Some(entry) = ip_entry {
                        agg.sketch_a
                            .get_or_insert_with(HllBuilder::default)
                            .push_entry(entry);
                    }
                    if let Some(entry) = asn_entry {
                        agg.sketch_b
                            .get_or_insert_with(HllBuilder::default)
                            .push_entry(entry);
                    }
                }
            }
            let Some(ip_id) = ip_exact else {
                continue;
            };
            let win = ins_ip_win.entry(ip_id).or_default();
            win.total_reqs += w;
            let raw_url = r.net.plain_url.get(i, true);
            let (url_tok_flags, mut url_e) = match raw_url {
                Some(url) if !url.is_empty() => match last_url {
                    Some((prev, f, e)) if prev == url => (f, e),
                    _ => {
                        let (f, e) = *url_flags.entry(url).or_insert_with(|| {
                            let f = if url.len() >= 3 {
                                url_token_flags(url, &mut url_scratch)
                            } else {
                                0
                            };
                            (f, NO_URL_ENTRY)
                        });
                        last_url = Some((url, f, e));
                        (f, e)
                    }
                },
                _ => (0, NO_URL_ENTRY),
            };
            let url_key = raw_url.unwrap_or("");
            let mut url_entry = || {
                if url_e == NO_URL_ENTRY {
                    let e = hll_entry(hll_hash(url_key));
                    debug_assert_ne!(e, NO_URL_ENTRY);
                    url_e = e;
                    if let Some(slot) = url_flags.get_mut(url_key) {
                        slot.1 = e;
                    }
                    last_url = Some((url_key, url_tok_flags, e));
                }
                url_e
            };
            // ASCII case fold differs from RE2's Unicode `i` only for U+212A and U+017F.
            if url_tok_flags & URL_FLAG_AUTH != 0 {
                win.auth_attempts += w;
                if raw_url.is_some_and(|u| !u.is_empty()) {
                    win.auth_paths
                        .get_or_insert_with(HllBuilder::default)
                        .push_entry(url_entry());
                }
                if matches!(status, Some(401 | 403)) {
                    win.denied += w;
                    ins_ips.entry(ip_id).or_default().denied += w;
                }
            }
            if status == Some(404) {
                win.c404 += w;
                ins_ips.entry(ip_id).or_default().c404 += w;
                if raw_url.is_some_and(|u| !u.is_empty()) {
                    win.not_found_paths
                        .get_or_insert_with(HllBuilder::default)
                        .push_entry(url_entry());
                }
            }
            if url_tok_flags & URL_FLAG_PROBE != 0 && raw_url.is_some() {
                let ls = ip_ls.entry(ip_id).or_default();
                ls.requests += w;
                ls.sketch
                    .get_or_insert_with(HllBuilder::default)
                    .push_entry(url_entry());
                ls.hist.add_weight(r.ts.value(i).div_euclid(1000), w);
            }
            if raw_url.is_some_and(is_deep_url) {
                let no_ref = r
                    .net
                    .referer
                    .get(i, false)
                    .is_none_or(|rf| rf.is_empty() || rf == "-");
                if no_ref {
                    let odc = ip_odc.entry(ip_id).or_default();
                    odc.requests += w;
                    odc.sketch_a
                        .get_or_insert_with(HllBuilder::default)
                        .push_entry(url_entry());
                }
            }
            if let Some(cr) = r.net.conn_requests.get(i).filter(|&v| v > 0.0) {
                let ca = ip_ca.entry(ip_id).or_default();
                ca.requests += w;
                ca.sum += cr * w;
                ca.hist.add_weight(cr.round() as i64, w);
            }
            if let Some(sid) = r.net.edge_sid.get(i, true) {
                let sh = ip_sh.entry(ip_id).or_default();
                sh.requests += w;
                sh.sketch_a
                    .get_or_insert_with(HllBuilder::default)
                    .push_hash(hll_hash(sid));
            }
        }
    }

    drop(url_flags);
    let (kept, total, truncated) = top_untimed(ins_urls, |u| u.requests, INS_URL_K);
    push_total(out, bucket, "ins_url", "url", total, truncated);
    push_total(
        out,
        bucket,
        "ins_source",
        "!probe_url:errors_v1",
        0.0,
        false,
    );
    for (value, u) in &kept {
        out.push(&[
            (C::Bundle, V::S("ins_url")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("url")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(u.requests)),
            (C::CacheStateV2Requests, V::F(u.requests)),
            (C::Errors, V::F(u.errors)),
            (C::Status5xx, V::F(u.s5)),
            (C::HitRequests, V::F(u.hit)),
            (C::MissRequests, V::F(u.miss)),
            (C::PassRequests, V::F(u.pass)),
        ]);
    }

    let (kept_pcr, total_pcr, truncated_pcr) = top_untimed(ins_url_pcr, |u| u.requests, INS_URL_K);
    push_total(out, bucket, "ins_url", "pcr", total_pcr, truncated_pcr);
    for (value, u) in &kept_pcr {
        out.push(&[
            (C::Bundle, V::S("ins_url")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("pcr")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(u.requests)),
            (C::CacheStateV2Requests, V::F(u.requests)),
            (C::Count, V::F(u.uncompressed)),
        ]);
    }

    let (kept, total, truncated) =
        top_untimed_ip(ins_ips, ip_strs, |x| x.denied + x.c404, INS_IP_K);
    push_total(out, bucket, "ins_ip", "ip", total, truncated);
    for (value, x) in kept {
        out.push(&[
            (C::Bundle, V::S("ins_ip")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ip")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(x.denied + x.c404)),
            (C::Errors, V::F(x.denied)),
            (C::Count, V::F(x.c404)),
        ]);
    }

    // Keep only IPs with credential-denial or 404 activity in `ins_ip/ip_win` so benign IPs never
    // fill `INS_IP_K` (500) and mark `ip_win` truncated. Kept IPs retain their full-window
    // `total_reqs`, `auth_attempts`, `auth_paths`, and `not_found_paths`. Multi-window consumers
    // should take `max(all_fields/ip, ip_win.ip_total_reqs)` for cross-window `w_total` when an
    // IP had only benign windows earlier in the range.
    ins_ip_win.retain(|_, x| x.denied > 0.0 || x.c404 > 0.0);
    let total_win: f64 = ins_ip_win.values().map(|x| x.total_reqs).sum();
    let truncated_win = ins_ip_win.len() > INS_IP_K;
    let mut ranked_win: Vec<(&str, InsIpWinAgg)> = ins_ip_win
        .into_iter()
        .map(|(id, agg)| (ip_strs[id as usize], agg))
        .collect();
    rank(
        &mut ranked_win,
        |a, b| {
            cmp_f64_desc(a.1.denied + a.1.c404, b.1.denied + b.1.c404)
                .then_with(|| cmp_f64_desc(a.1.total_reqs, b.1.total_reqs))
                .then_with(|| a.0.cmp(b.0))
        },
        INS_IP_K,
    );
    push_total(out, bucket, "ins_ip", "ip_win", total_win, truncated_win);
    for (value, x) in ranked_win {
        let auth_blob = x.auth_paths.map(HllBuilder::to_bytes);
        let nf_blob = x.not_found_paths.map(HllBuilder::to_bytes);
        let mut row: RowBuf<'_, 12> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S("ins_ip")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ip_win")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(x.denied + x.c404)),
            (C::Errors, V::F(x.denied)),
            (C::Count, V::F(x.c404)),
            (C::AuthAttempts, V::F(x.auth_attempts)),
            (C::IpTotalReqs, V::F(x.total_reqs)),
        ]);
        if let Some(b) = auth_blob.as_deref() {
            row.push(C::AuthPathSketch, V::Bin(b));
        }
        if let Some(b) = nf_blob.as_deref() {
            row.push(C::NotFoundPathSketch, V::Bin(b));
        }
        out.push(row.as_slice());
    }

    let stale_map: FastMap<Cow<str>, InsSketchAgg> = stale_browsers
        .into_iter()
        .map(|(major, agg)| (Cow::Owned(format!("Chrome {major}")), agg))
        .collect();
    push_total(
        out,
        bucket,
        "ins_source",
        "!stale_browser:exact_v1",
        0.0,
        false,
    );

    let (kept, total, truncated) = top_untimed(stale_map, |x| x.requests, INS_IP_K);
    emit_ins_sketch(out, bucket, "stale_browser", kept, total, truncated);
    let (kept, total, truncated) = top_untimed_ip(ip_odc, ip_strs, |x| x.requests, INS_IP_K);
    emit_ins_sketch(out, bucket, "ip_odc", kept, total, truncated);
    let (kept, total, truncated) = top_untimed_ip(ip_sh, ip_strs, |x| x.requests, INS_IP_K);
    emit_ins_sketch(out, bucket, "ip_sh", kept, total, truncated);
    let (kept, total, truncated) = top_untimed(rfd_ja4, |x| x.requests, INS_IP_K);
    emit_ins_sketch(out, bucket, "rfd_ja4", kept, total, truncated);
    let (kept, total, truncated) = top_untimed(rfd_ja3, |x| x.requests, INS_IP_K);
    emit_ins_sketch(out, bucket, "rfd_ja3", kept, total, truncated);

    let mut hist_buf = Vec::new();
    for (field, map) in [("ip_ls", ip_ls), ("ip_ca", ip_ca)] {
        let (kept, total, truncated) = top_untimed_ip(map, ip_strs, |x| x.requests, INS_IP_K);
        push_total(out, bucket, "ins_ip", field, total, truncated);
        for (value, x) in kept {
            let blob = x.sketch.map(HllBuilder::to_bytes);
            hist_buf.clear();
            let has_hist = x.hist.encode_into(&mut hist_buf);
            let mut row: RowBuf<'_, 10> = RowBuf::new();
            row.extend_from_slice(&[
                (C::Bundle, V::S("ins_ip")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(value)),
                (C::Requests, V::F(x.requests)),
            ]);
            if field == "ip_ca" {
                row.push(C::ElapsedSum, V::F(x.sum));
            }
            if let Some(b) = blob.as_deref() {
                row.push(C::AuthPathSketch, V::Bin(b));
            }
            if has_hist {
                row.push(C::ElapsedHist, V::Bin(hist_buf.as_slice()));
            }
            out.push(row.as_slice());
        }
    }

    let (kept_rsa, total_rsa, truncated_rsa) =
        top_untimed_ip(ins_ip_rsa, ip_strs, |x| x.sum, INS_IP_K);
    push_total(out, bucket, "ins_ip", "ip_rsa", total_rsa, truncated_rsa);
    for (value, x) in kept_rsa {
        out.push(&[
            (C::Bundle, V::S("ins_ip")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("ip_rsa")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(x.requests)),
            (C::Count, V::F(x.count)),
            (C::ElapsedSum, V::F(x.sum)),
        ]);
    }

    push_total(
        out,
        bucket,
        "ins_ip",
        "fp_cov",
        fp_cov_ja4 + fp_cov_ja3,
        false,
    );
    for (field_name, count) in [("ja4", fp_cov_ja4), ("ja3", fp_cov_ja3)] {
        if count > 0.0 {
            out.push(&[
                (C::Bundle, V::S("ins_ip")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S("fp_cov")),
                (C::Value, V::S(field_name)),
                (C::Requests, V::F(count)),
            ]);
        }
    }
}

/// The /insights latency, delivery, ASN hosting, and content-type rows (`ins_lat` over `city`,
/// `pop`, `metro_dr`, `asn_metro` and `ins_asn` over `asn`, `health`, `c_type_mix`), in [`GROUPS`] order.
fn write_insights_lat_asn(rows: &[Rows], bucket: i64, out: &mut Out) {
    let mut cities: FastMap<(&str, Option<&str>, Option<&str>), InsLatAgg> = FastMap::default();
    let mut pops: FastMap<Cow<str>, InsLatAgg> = FastMap::default();
    let mut server_regions: FastMap<Cow<str>, InsLatAgg> = FastMap::default();
    let mut ottfb_all = InsLatAgg::default();
    let mut ts_connect = InsLatAgg::default();
    let mut ts_read = InsLatAgg::default();
    let mut metro_dr: FastMap<i64, InsLatAgg> = FastMap::default();
    let mut asn_metro: FastMap<(i64, i64), InsLatAgg> = FastMap::default();
    let mut asns: FastMap<Cow<str>, InsAsnAgg> = FastMap::default();
    let mut asn_health: FastMap<Cow<str>, InsAsnHealthAgg> = FastMap::default();
    let mut c_type_mix: FastMap<(&str, Option<&str>), f64> = FastMap::default();
    for r in rows {
        let asn_col = FieldCol::resolve(r.batch, "asn");
        // Insight source markers certify only the wire fields, not custom /network aliases.
        let ploss_col = Num::new(r.batch, &[("ploss", 1.0)]);
        let rttvar_col = Num::new(r.batch, &[("rtt_var", 1.0)]);
        for &i in &r.live_rows {
            let w = r.row_weight(i);
            let elapsed_lat = lat(cell(r.elapsed, i));
            if let Some(city) = r.net.plain_city.get(i, true) {
                let region = r.net.plain_region.get(i, false);
                let country = cell(r.country, i);
                cities
                    .entry((city, region, country))
                    .or_default()
                    .add(elapsed_lat, w);
            }
            if let Some(pop) = r.net.pop.get(i, true) {
                pops.entry(Cow::Borrowed(pop))
                    .or_default()
                    .add(elapsed_lat, w);
            }
            if let Some(server_region) = r.net.server_region.get(i, true) {
                server_regions
                    .entry(Cow::Borrowed(server_region))
                    .or_default()
                    .add(elapsed_lat, w);
            }
            let ottfb_us = cell(r.ottfb, i);
            if let Some(us) = ottfb_us {
                ottfb_all.add(lat(Some(us)), w);
            }
            if let Some(oconnect_ms) = r.net.oconnect_ms.get(i).filter(|v| v.is_finite()) {
                let connect_us = (oconnect_ms * 1000.0).round() as i64;
                ts_connect.add(lat(Some(connect_us)), w);
                if let Some(us) = ottfb_us {
                    let read_us = (us as f64 - oconnect_ms * 1000.0).max(0.0).round() as i64;
                    ts_read.add(lat(Some(read_us)), w);
                }
            }
            let metro = r.net.metro.get(i).and_then(|v| {
                let n = v.trunc();
                (n > 0.0 && n == v && n <= i64::MAX as f64).then_some(n as i64)
            });
            if let Some(m) = metro {
                if let Some(dr) = r.net.delivery.get(i).filter(|&v| v > 0.0) {
                    let dr_i = dr.round() as i64;
                    if dr_i > 0 {
                        metro_dr.entry(m).or_default().add(lat(Some(dr_i)), w);
                    }
                }
                if cell(r.country, i) == Some("US") {
                    if let (Some(asn_v), Some(rtt)) = (
                        cell(r.asn, i).or_else(|| r.net.asn.get(i).map(|v| v as i64)),
                        cell(r.tcp_rtt, i).filter(|&v| v > 0),
                    ) {
                        asn_metro
                            .entry((asn_v, m))
                            .or_default()
                            .add(lat(Some(rtt)), w);
                    }
                }
            }
            if let Some(col) = &asn_col {
                let p_type = r.net.p_type.get(i, true);
                let ploss = ploss_col.get(i);
                let rttvar = rttvar_col.get(i);
                let retrans = r.net.captured_retrans.get(i);
                col.for_each_key(i, false, |key| {
                    let key_s = key.render();
                    if let Some(pt) = p_type {
                        let a = asns.entry(key_s.clone()).or_default();
                        a.requests += w;
                        a.hosting += if pt == "hosting" { w } else { 0.0 };
                    }
                    let h = asn_health.entry(key_s).or_default();
                    h.requests += w;
                    if let Some(v) = ploss {
                        h.ploss.0 += v * w;
                        h.ploss.1 += w;
                    }
                    if let Some(v) = rttvar {
                        h.rttvar.0 += v * w;
                        h.rttvar.1 += w;
                    }
                    if let Some(v) = retrans {
                        h.retrans.0 += v * w;
                        h.retrans.1 += w;
                    }
                });
            }
            if let Some(c_type) = r.net.c_type.get(i, true) {
                let c_speed = r.net.c_speed.get(i, false);
                *c_type_mix.entry((c_type, c_speed)).or_default() += w;
            }
        }
    }

    let mut elapsed_buf = Vec::new();
    let (kept_cities, total, truncated) = top_rendered_items(
        cities,
        |x| x.requests,
        SERIES_CITY_K,
        |k| serde_json::to_string(k).expect("strings serialize"),
    );
    push_total(out, bucket, "ins_lat", "city", total, truncated);
    for (value, x) in &kept_cities {
        x.push(out, bucket, "city", value, &mut elapsed_buf);
    }

    let (kept_pops, total, truncated) = top_untimed(pops, |x| x.requests, DIM_K);
    push_total(out, bucket, "ins_lat", "pop", total, truncated);
    for (value, x) in &kept_pops {
        x.push(out, bucket, "pop", value, &mut elapsed_buf);
    }

    let (kept_regions, total, truncated) = top_untimed(server_regions, |x| x.requests, DIM_K);
    push_total(out, bucket, "ins_lat", "server_region", total, truncated);
    for (value, x) in &kept_regions {
        x.push(out, bucket, "server_region", value, &mut elapsed_buf);
    }

    let mut ottfb_map: FastMap<Cow<str>, InsLatAgg> = FastMap::default();
    if ottfb_all.requests > 0.0 {
        ottfb_map.insert(Cow::Borrowed("all"), ottfb_all);
    }
    let (kept_ottfb, total, truncated) = top_untimed(ottfb_map, |x| x.requests, DIM_K);
    push_total(out, bucket, "ins_lat", "ottfb", total, truncated);
    for (value, x) in &kept_ottfb {
        x.push(out, bucket, "ottfb", value, &mut elapsed_buf);
    }

    let mut timeout_map: FastMap<Cow<str>, InsLatAgg> = FastMap::default();
    if ts_connect.requests > 0.0 {
        timeout_map.insert(Cow::Borrowed("connect"), ts_connect);
    }
    if ts_read.requests > 0.0 {
        timeout_map.insert(Cow::Borrowed("read"), ts_read);
    }
    let (kept_ts, total, truncated) = top_untimed(timeout_map, |x| x.requests, DIM_K);
    push_total(out, bucket, "ins_lat", "timeout_split", total, truncated);
    for (value, x) in &kept_ts {
        x.push(out, bucket, "timeout_split", value, &mut elapsed_buf);
    }

    let (kept_metros, total, truncated) =
        top_rendered_items(metro_dr, |x| x.requests, DIM_K, |m| m.to_string());
    push_total(out, bucket, "ins_lat", "metro_dr", total, truncated);
    for (value, x) in &kept_metros {
        x.push(out, bucket, "metro_dr", value, &mut elapsed_buf);
    }

    let (kept_asn_metro, total, truncated) = top_rendered_items(
        asn_metro,
        |x| x.requests,
        DIM_K,
        |k| serde_json::to_string(k).expect("ints serialize"),
    );
    push_total(out, bucket, "ins_lat", "asn_metro", total, truncated);
    for (value, x) in &kept_asn_metro {
        x.push(out, bucket, "asn_metro", value, &mut elapsed_buf);
    }

    let (kept_asns, total, truncated) = top_untimed(asns, |x| x.requests, INS_ASN_K);
    push_total(out, bucket, "ins_asn", "asn", total, truncated);
    for (value, x) in &kept_asns {
        out.push(&[
            (C::Bundle, V::S("ins_asn")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("asn")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(x.requests)),
            (C::Count, V::F(x.hosting)),
        ]);
    }

    let (kept_health, total, truncated) = top_untimed(asn_health, |x| x.requests, INS_ASN_K);
    push_total(out, bucket, "ins_asn", "health", total, truncated);
    for (value, x) in &kept_health {
        out.push(&[
            (C::Bundle, V::S("ins_asn")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("health")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(x.requests)),
            (C::PlossSum, V::F(x.ploss.0)),
            (C::PlossCount, V::F(x.ploss.1)),
            (C::RttvarSum, V::F(x.rttvar.0)),
            (C::RttvarCount, V::F(x.rttvar.1)),
            (C::RetransSum, V::F(x.retrans.0)),
            (C::RetransCount, V::F(x.retrans.1)),
        ]);
    }

    let (kept_ct, total, truncated) = top_rendered_items(
        c_type_mix,
        |n| *n,
        DIM_K,
        |k| serde_json::to_string(k).expect("strings serialize"),
    );
    push_total(out, bucket, "ins_asn", "c_type_mix", total, truncated);
    if rows.iter().all(|r| {
        r.live_rows.is_empty()
            || (col::<StringArray>(r.batch, "c_type").is_some()
                && col::<StringArray>(r.batch, "c_speed").is_some())
    }) {
        push_total(
            out,
            bucket,
            "ins_source",
            "!c_type_mix:exact_v1",
            0.0,
            false,
        );
    }
    for (value, n) in &kept_ct {
        out.push(&[
            (C::Bundle, V::S("ins_asn")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("c_type_mix")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(*n)),
        ]);
    }
}

fn shield_legs(rows: &[Rows]) -> Option<Vec<u8>> {
    let count = rows.iter().map(|r| r.live_rows.len()).sum::<usize>();
    if count == 0 || count > SHIELD_JOIN_LIMIT / SHIELD_LEG_BYTES {
        return None;
    }
    let mut legs = Vec::with_capacity(count * SHIELD_LEG_BYTES);
    for r in rows {
        for &i in &r.live_rows {
            let edge = cell(r.edge, i)?;
            let id = (if edge { &r.net.rid } else { &r.net.prid }).get(i, true)?;
            let pop = r.net.pop.get(i, true)?;
            if pop.len() != 3 || !pop.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return None;
            }
            let us = cell(r.ottfb, i).or_else(|| ttfb_us(cell(r.ttfb, i)));
            let time = match us {
                None => u32::MAX,
                Some(v) if (0..i64::from(u32::MAX)).contains(&v) => v as u32,
                _ => return None,
            };
            legs.extend_from_slice(&Sha256::digest(id.as_bytes())[..16]);
            legs.extend(pop.bytes().map(|b| b.to_ascii_uppercase()));
            legs.push(u8::from(edge));
            legs.extend_from_slice(&time.to_le_bytes());
        }
    }
    Some(legs)
}

fn write_shield_routes(rows: &[Rows], bucket: i64, out: &mut Out) {
    let mut shields: FastMap<&str, Vec<(&str, Option<i64>)>> = FastMap::default();
    for r in rows {
        for &i in &r.live_rows {
            if leg(cell(r.edge, i)) != "false" {
                continue;
            }
            let Some(prid) = r.net.prid.get(i, true) else {
                continue;
            };
            let pop = r.net.pop.get(i, false).unwrap_or("");
            let us = cell(r.ottfb, i).or_else(|| ttfb_us(cell(r.ttfb, i)));
            shields.entry(prid).or_default().push((pop, us));
        }
    }

    let mut routes: FastMap<(&str, &str), ShieldRouteAgg> = FastMap::default();
    for r in rows {
        for &i in &r.live_rows {
            if leg(cell(r.edge, i)) != "true" {
                continue;
            }
            let Some(rid) = r.net.rid.get(i, true) else {
                continue;
            };
            let Some(matched) = shields.get(rid) else {
                continue;
            };
            let w = r.row_weight(i);
            let e_pop = r.net.pop.get(i, false).unwrap_or("");
            let e_us = cell(r.ottfb, i).or_else(|| ttfb_us(cell(r.ttfb, i)));
            for &(s_pop, s_us) in matched {
                let agg = routes.entry((e_pop, s_pop)).or_default();
                agg.requests += w;
                if let (Some(e), Some(s)) = (e_us, s_us) {
                    let delta = e - s;
                    agg.overhead.add_weight(delta, w);
                    if delta < 0 {
                        agg.errors += w;
                    }
                }
            }
        }
    }

    let routes: FastMap<Cow<str>, ShieldRouteAgg> = routes
        .into_iter()
        .map(|(k, v)| {
            (
                Cow::Owned(serde_json::to_string(&k).expect("strings serialize")),
                v,
            )
        })
        .collect();
    let (kept, total, truncated) = top_untimed(routes, |x| x.requests, SHIELD_ROUTE_K);
    push_total(out, bucket, "shield_routes", "route", total, truncated);
    let mut overhead_buf = Vec::new();
    for (value, x) in &kept {
        overhead_buf.clear();
        let has_overhead = x.overhead.encode_into(&mut overhead_buf);
        let mut row: RowBuf<'_, 8> = RowBuf::new();
        row.extend_from_slice(&[
            (C::Bundle, V::S("shield_routes")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S("route")),
            (C::Value, V::S(value)),
            (C::Requests, V::F(x.requests)),
            (C::Errors, V::F(x.errors)),
        ]);
        if has_overhead {
            row.push(C::OverheadHist, V::Bin(overhead_buf.as_slice()));
        }
        out.push(row.as_slice());
    }
}

/// Builds the summary for the rows of one window `[start, end)` (seconds). Deterministic: the
/// same batches in the same order give the same bytes. Heap: one field's value map at a time
/// (about rows x 48 bytes plus 4 bytes per IP row), plus at most `IP_TOP_K` sketches per field
/// (4 bytes per distinct IP while sparse, 4 KiB once dense past 1,024) and `TOP_K` rows per field
/// in the output builders.
pub fn write_summary(batches: &[&RecordBatch], start: i64) -> Result<Vec<u8>, String> {
    let bucket = start * 1000;
    let total_rows = batches.iter().map(|b| b.num_rows()).sum::<usize>();
    let mut ip_table = IpTable::with_capacity(total_rows.min(4096));
    let rows: Vec<Rows> = batches
        .iter()
        .filter_map(|b| Rows::new(b, &mut ip_table))
        .collect();
    let (ip_entries, ip_strs) = ip_table.into_entries_and_strs();
    let common_fields = insight_source_coverage_common(&rows);
    let shield_fields = common_fields
        .as_ref()
        .and_then(Option::as_ref)
        .is_some_and(|common| {
            ["edge", "pop", "prid", "rid"]
                .iter()
                .all(|f| common.contains(*f))
                && (common.contains("ottfb") || common.contains("ttfb"))
        });
    let unsampled = insight_sampling_unsampled(&rows);
    let sink_legs = if shield_fields && unsampled {
        shield_legs(&rows)
    } else {
        None
    };
    let out_schema = if sink_legs.is_some() {
        let mut fields = schema().fields().to_vec();
        fields.push(Arc::new(Field::new(SHIELD_JOIN, DataType::Binary, true)));
        Arc::new(Schema::new(fields))
    } else {
        schema()
    };
    let min_sample_prob = rows
        .iter()
        .map(Rows::min_sample_prob)
        .fold(1.0_f64, f64::min);
    let mut kv_meta = vec![
        KeyValue::new("flp_summary".into(), SUMMARY_VERSION.to_string()),
        KeyValue::new(
            "flp_request_catalog_plan".into(),
            request_plan::current_request_catalog_plan_id().to_owned(),
        ),
        KeyValue::new("flp_summary_weights_exact".into(), "1".to_string()),
    ];
    if min_sample_prob < 1.0 {
        kv_meta.push(KeyValue::new(
            "flp_summary_min_sample_prob".into(),
            min_sample_prob.to_string(),
        ));
    }
    // Fast Zstd level -1 cuts summary CPU while staying fully decoder-compatible; data windows
    // and bundles keep level 1.
    let pq_writer =
        convert::SummaryBatchWriter::try_new_with_zstd_level(out_schema, kv_meta, true, -1)?;
    let mut out = Out::with_sink(OutSink::new(pq_writer, WINDOW_SUMMARY_RG_ROWS, sink_legs));

    let mut ov = Overview::default();
    let mut ov_hists: [BudgetedHist; 5] = Default::default();
    let mut minutes: BTreeMap<i64, Minute> = BTreeMap::new();
    let mut slices = FilterSlices::new(&rows);
    let pivots = &mut slices.pivots;
    for (b, r) in rows.iter().enumerate() {
        for &i in &r.live_rows {
            let w = r.row_weight(i);
            let status = cell(r.status, i);
            let cache = cell(r.cache, i);
            let bytes = cell(r.resp_bytes, i);
            let ttfb = cell(r.ttfb, i);
            let elapsed = cell(r.elapsed, i);
            let ottfb = cell(r.ottfb, i);
            let ottlb = cell(r.ottlb, i);
            let rtt = r.net.rtt.get(i).map(|v| v.round() as i64);
            for (h, v) in ov_hists
                .iter_mut()
                .zip([ttfb_us(ttfb), elapsed, rtt, ottfb, ottlb])
            {
                if let Some(v) = v {
                    h.add_weight(v, w);
                }
            }
            let state = r.cache_state(i);
            let minute_cache = cache.map(|c| (c, state));
            let minute = r.ts.value(i).div_euclid(60_000);
            minutes
                .entry(minute)
                .or_default()
                .add(status, minute_cache, bytes, ttfb, w);
            for p in pivots.iter_mut() {
                let s = p.slot[b][i];
                if s != NO_SLICE {
                    let s = usize::from(s);
                    p.minutes[s].entry(minute).or_default().add(
                        status,
                        minute_cache,
                        bytes,
                        ttfb,
                        w,
                    );
                    if r.ip_id[i] != NO_IP {
                        p.ips[s].push(r.ip_id[i]);
                    }
                }
            }

            ov.requests += w;
            let is_hit = state.is_hit();
            let is_miss = state.outcome == Outcome::Miss;
            if is_hit {
                ov.hit += w;
            }
            if is_miss {
                ov.miss += w;
            }
            if state.outcome == Outcome::Pass {
                ov.pass += w;
            }
            if state.outcome == Outcome::Synthetic {
                ov.synth += w;
            }
            if matches!(
                state.outcome,
                Outcome::Miss | Outcome::Pass | Outcome::Error
            ) {
                ov.origin += w;
            }
            let bytes_w = bytes.unwrap_or(0) as f64 * w;
            if is_hit {
                ov.saved += bytes_w;
            }
            ov.total_bytes += bytes_w;
            if cell(r.waf, i) == Some(true) && cell(r.waf_resp, i) == Some(406) {
                ov.threats += w;
            }
            if let Some(e) = elapsed {
                if is_hit {
                    ov.hit_elapsed.0 += e as f64 * w;
                    ov.hit_elapsed.1 += w;
                } else if is_miss {
                    ov.miss_elapsed.0 += e as f64 * w;
                    ov.miss_elapsed.1 += w;
                }
            }
            if let Some(t) = ttfb {
                if is_hit {
                    ov.hit_ttfb.0 += t * w;
                    ov.hit_ttfb.1 += w;
                } else if is_miss {
                    ov.miss_ttfb.0 += t * w;
                    ov.miss_ttfb.1 += w;
                }
            }
            if let (Some(t), Some(e)) = (ttfb, elapsed) {
                let no_origin = state.no_origin();
                let ottfb_ms = ottfb
                    .filter(|&v| v >= 0)
                    .map(|v| v as f64 / 1000.0)
                    .or(if no_origin { Some(0.0) } else { None });
                let ottlb_ms = if no_origin && ottfb.is_none() {
                    Some(0.0)
                } else {
                    ottfb_ms.and_then(|_| ottlb.filter(|&v| v >= 0).map(|v| v as f64 / 1000.0))
                };
                let ttfb_ms = t * 1000.0;
                ov.waterfall += w;
                if let Some(first) = ottfb_ms {
                    ov.waterfall_first_byte += w;
                    ov.edge_processing += (ttfb_ms - first).max(0.0) * w;
                    ov.origin_wait += first * w;
                    if let Some(last) = ottlb_ms {
                        ov.waterfall_last_byte += w;
                        ov.origin_download += (last - first).max(0.0) * w;
                        ov.client_download += (e as f64 / 1000.0 - last.max(ttfb_ms)).max(0.0) * w;
                    }
                }
            }
        }
    }
    let ip_distinct = ip_entries.len() as u64;
    let ip_hll = Hll::from_entries(ip_entries.clone());
    let ip_blob = ip_hll.to_bytes();
    let mut row: RowBuf<'_, 40> = RowBuf::new();
    row.extend_from_slice(&[
        (C::Bundle, V::S("overview")),
        (C::Bucket, V::I(bucket)),
        (C::Requests, V::F(ov.requests)),
        (C::CacheStateV2Requests, V::F(ov.requests)),
        (C::HitRequests, V::F(ov.hit)),
        (C::MissRequests, V::F(ov.miss)),
        (C::PassRequests, V::F(ov.pass)),
        (C::SynthRequests, V::F(ov.synth)),
        (C::OriginRequests, V::F(ov.origin)),
        (C::BandwidthSaved, V::F(ov.saved)),
        (C::TotalBandwidth, V::F(ov.total_bytes)),
        (C::ShieldHits, V::F(0.0)),
        (C::ShieldTotal, V::F(0.0)),
        (C::ThreatsBlocked, V::F(ov.threats)),
        (C::HitElapsedSum, V::F(ov.hit_elapsed.0)),
        (C::HitElapsedCount, V::F(ov.hit_elapsed.1)),
        (C::MissElapsedSum, V::F(ov.miss_elapsed.0)),
        (C::MissElapsedCount, V::F(ov.miss_elapsed.1)),
        (C::HitTtfbSum, V::F(ov.hit_ttfb.0)),
        (C::HitTtfbCount, V::F(ov.hit_ttfb.1)),
        (C::MissTtfbSum, V::F(ov.miss_ttfb.0)),
        (C::MissTtfbCount, V::F(ov.miss_ttfb.1)),
        (C::WaterfallCount, V::F(ov.waterfall)),
        (C::WaterfallFirstByteCount, V::F(ov.waterfall_first_byte)),
        (C::WaterfallLastByteCount, V::F(ov.waterfall_last_byte)),
        (C::EdgeProcessingSum, V::F(ov.edge_processing)),
        (C::OriginWaitSum, V::F(ov.origin_wait)),
        (C::OriginDownloadSum, V::F(ov.origin_download)),
        (C::ClientDownloadSum, V::F(ov.client_download)),
        (C::IpSketch, V::Bin(&ip_blob)),
        (C::IpCountObserved, V::I(ip_distinct as i64)),
        (C::SampleCapped, V::B(ip_distinct >= IP_SAMPLE_CAP)),
    ]);
    let blobs = ov_hists.each_ref().map(BudgetedHist::to_bytes);
    push_hist_slices(&mut row, &HIST_COLS, &blobs);
    out.push(row.as_slice());
    drop(ov_hists);
    for (minute, m) in &minutes {
        m.push(&mut out, "time_series", *minute, None);
    }
    drop(minutes);
    let mut hll_buf: Vec<u8> = Vec::new();
    for p in pivots.iter_mut() {
        out.push(&[
            (C::Bundle, V::S("pivot_totals")),
            (C::Bucket, V::I(bucket)),
            (C::Pivot, V::S(p.field)),
            (C::Count, V::F(p.total)),
            (C::Truncated, V::B(p.truncated)),
        ]);
        for (s, value) in p.values.iter().enumerate() {
            let at = Some((p.field, value.as_ref()));
            let requests: f64 = p.minutes[s].values().map(|m| m.requests).sum();
            let (hll, _) = sketch_ids(&mut p.ips[s], &ip_entries);
            hll_buf.clear();
            hll.encode_into(&mut hll_buf);
            out.push(&[
                (C::Bundle, V::S("slice_overview")),
                (C::Bucket, V::I(bucket)),
                (C::Pivot, V::S(p.field)),
                (C::PivotValue, V::S(value)),
                (C::Requests, V::F(requests)),
                (C::IpSketch, V::Bin(hll_buf.as_slice())),
            ]);
            for (minute, m) in &p.minutes[s] {
                m.push(&mut out, "slice_ts", *minute, at);
            }
            p.minutes[s] = BTreeMap::new();
            p.ips[s] = Vec::new();
        }
    }

    let mut extra: Vec<&str> = custom_fields(batches);
    extra.push(REF_STEM);
    extra.sort_unstable();
    let has_pivots = pivots.iter().any(|p| !p.values.is_empty());
    let ip_sketch = ip_sketch_fields();
    fn emit_slice_ranked(
        out: &mut Out,
        bucket: i64,
        pivot_field: &str,
        pivot_value: &str,
        field: &str,
        mut ranked: Vec<(Cow<'_, str>, f64)>,
    ) {
        let total: f64 = ranked.iter().map(|(_, n)| *n).sum();
        if total == 0.0 {
            return;
        }
        let truncated = ranked.len() > TOP_K;
        rank(
            &mut ranked,
            |a, b| cmp_f64_desc(a.1, b.1).then_with(|| a.0.cmp(&b.0)),
            TOP_K,
        );
        out.push(&[
            (C::Bundle, V::S("slice_totals")),
            (C::Bucket, V::I(bucket)),
            (C::Pivot, V::S(pivot_field)),
            (C::PivotValue, V::S(pivot_value)),
            (C::FieldName, V::S(field)),
            (C::Count, V::F(total)),
            (C::Truncated, V::B(truncated)),
        ]);
        for (v, n) in &ranked {
            out.push(&[
                (C::Bundle, V::S("slice_fields")),
                (C::Bucket, V::I(bucket)),
                (C::Pivot, V::S(pivot_field)),
                (C::PivotValue, V::S(pivot_value)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(v)),
                (C::Count, V::F(*n)),
            ]);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_ranked_field(
        out: &mut Out,
        bucket: i64,
        field: &str,
        sketched: bool,
        ip_entries: &[u32],
        total: f64,
        truncated: bool,
        mut ranked: Vec<(Cow<'_, str>, FieldAgg)>,
        hll_buf: &mut Vec<u8>,
    ) {
        rank(
            &mut ranked,
            |a, b| cmp_f64_desc(a.1.count, b.1.count).then_with(|| a.0.cmp(&b.0)),
            TOP_K,
        );
        out.push(&[
            (C::Bundle, V::S("field_totals")),
            (C::Bucket, V::I(bucket)),
            (C::FieldName, V::S(field)),
            (C::Count, V::F(total)),
            (C::Truncated, V::B(truncated)),
        ]);
        for (value, agg) in &ranked {
            out.push(&[
                (C::Bundle, V::S("all_fields")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(value)),
                (C::Count, V::F(agg.count)),
            ]);
        }
        if sketched {
            let ip_total: f64 = ranked
                .iter()
                .take(IP_TOP_K)
                .map(|(_, agg)| agg.ip_rows)
                .sum();
            out.push(&[
                (C::Bundle, V::S("field_ip_totals")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Count, V::F(ip_total)),
                (C::Truncated, V::B(ranked.len() > IP_TOP_K)),
            ]);
        }
        for (value, agg) in ranked.iter_mut().take(IP_TOP_K) {
            if agg.ip_rows == 0.0 {
                continue;
            }
            let (hll, observed) = sketch_ids(&mut agg.ips, ip_entries);
            hll_buf.clear();
            hll.encode_into(hll_buf);
            out.push(&[
                (C::Bundle, V::S("all_fields_ip")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(field)),
                (C::Value, V::S(value)),
                (C::Count, V::F(agg.ip_rows)),
                (C::IpSketch, V::Bin(hll_buf.as_slice())),
                (C::IpCountObserved, V::I(observed as i64)),
                (C::SampleCapped, V::B(observed >= IP_SAMPLE_CAP)),
            ]);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_ip_field<'a>(
        out: &mut Out,
        pivots: &[Pivot<'_>],
        has_pivots: bool,
        bucket: i64,
        field: &str,
        sketched: bool,
        ip_entries: &[u32],
        ip_strs: &[&'a str],
        ip_aggs: &mut [FieldAgg],
        hll_buf: &mut Vec<u8>,
    ) {
        if has_pivots {
            type SliceCounts<'b> = Vec<(Cow<'b, str>, f64)>;
            let mut sliced: Vec<Vec<SliceCounts<'a>>> = pivots
                .iter()
                .map(|p| vec![Vec::new(); p.values.len()])
                .collect();
            for (id, agg) in ip_aggs.iter_mut().enumerate() {
                if agg.count == 0.0 {
                    continue;
                }
                let s = ip_strs[id];
                for (slice_key, n) in agg.slices.drain(..) {
                    sliced[(slice_key >> 16) as usize][(slice_key & 0xffff) as usize]
                        .push((Cow::Borrowed(s), n));
                }
            }
            for (p, sliced) in pivots.iter().zip(sliced) {
                for (value, counts) in p.values.iter().zip(sliced) {
                    emit_slice_ranked(out, bucket, p.field, value, field, counts);
                }
            }
        }
        let mut total = 0.0f64;
        let mut present = 0usize;
        for agg in ip_aggs.iter() {
            if agg.count > 0.0 {
                total += agg.count;
                present += 1;
            }
        }
        let truncated = present > TOP_K;
        let ranked: Vec<(Cow<'a, str>, FieldAgg)> = if present <= TOP_K {
            ip_aggs
                .iter_mut()
                .enumerate()
                .filter_map(|(id, agg)| {
                    (agg.count > 0.0).then(|| (Cow::Borrowed(ip_strs[id]), std::mem::take(agg)))
                })
                .collect()
        } else {
            let mut counts: Vec<f64> = ip_aggs
                .iter()
                .filter_map(|a| (a.count > 0.0).then_some(a.count))
                .collect();
            let (_, &mut cutoff, _) =
                counts.select_nth_unstable_by(TOP_K - 1, |a, b| cmp_f64_desc(*a, *b));
            ip_aggs
                .iter_mut()
                .enumerate()
                .filter_map(|(id, agg)| {
                    (agg.count >= cutoff).then(|| (Cow::Borrowed(ip_strs[id]), std::mem::take(agg)))
                })
                .collect()
        };
        emit_ranked_field(
            out, bucket, field, sketched, ip_entries, total, truncated, ranked, hll_buf,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_field(
        out: &mut Out,
        pivots: &[Pivot<'_>],
        has_pivots: bool,
        bucket: i64,
        field: &str,
        sketched: bool,
        ip_entries: &[u32],
        entries: &mut Vec<(Key<'_>, FieldAgg)>,
        hll_buf: &mut Vec<u8>,
    ) {
        if has_pivots {
            let mut sliced: Vec<Vec<Vec<(Key, f64)>>> = pivots
                .iter()
                .map(|p| vec![Vec::new(); p.values.len()])
                .collect();
            for (key, agg) in entries.iter_mut() {
                for (id, n) in agg.slices.drain(..) {
                    sliced[(id >> 16) as usize][(id & 0xffff) as usize].push((*key, n));
                }
            }
            for (p, sliced) in pivots.iter().zip(sliced) {
                for (value, counts) in p.values.iter().zip(sliced) {
                    let rendered: Vec<(Cow<'_, str>, f64)> =
                        counts.into_iter().map(|(k, n)| (k.render(), n)).collect();
                    emit_slice_ranked(out, bucket, p.field, value, field, rendered);
                }
            }
        }
        let total: f64 = entries.iter().map(|(_, a)| a.count).sum();
        let truncated = entries.len() > TOP_K;
        let ranked: Vec<(Cow<'_, str>, FieldAgg)> = if entries.len() <= TOP_K {
            entries.drain(..).map(|(k, v)| (k.render(), v)).collect()
        } else {
            let mut counts: Vec<f64> = entries.iter().map(|(_, a)| a.count).collect();
            let (_, &mut cutoff, _) =
                counts.select_nth_unstable_by(TOP_K - 1, |a, b| cmp_f64_desc(*a, *b));
            entries
                .drain(..)
                .filter(|(_, a)| a.count >= cutoff)
                .map(|(k, v)| (k.render(), v))
                .collect()
        };
        emit_ranked_field(
            out, bucket, field, sketched, ip_entries, total, truncated, ranked, hll_buf,
        );
    }
    const SMALL_INT_CAP: usize = 1024;
    let mut key_table: KeyTable = KeyTable::default();
    let mut small_counts: Vec<f64> = Vec::new();
    let mut small_touched: Vec<u16> = Vec::new();
    let mut small_slices: Vec<Vec<(u16, f64)>> = Vec::new();
    for field in fields().iter().copied().chain(extra) {
        let sketched = ip_sketch.contains(&field);
        if field == REF_STEM {
            let mut ref_by_stem: FastMap<String, FieldAgg> = FastMap::default();
            let mut ua_scratch = String::new();
            let mut ref_scratch = String::new();
            for (b, r) in rows.iter().enumerate() {
                let status_slots: Option<&[u16]> = has_pivots.then(|| pivots[0].slot[b].as_slice());
                for_each_ref_stem(r, &mut ua_scratch, &mut ref_scratch, |i, stem| {
                    let ip_id = if sketched { r.ip_id[i] } else { NO_IP };
                    let slot = status_slots.map_or(NO_SLICE, |s| s[i]);
                    add_ref_stem_agg(&mut ref_by_stem, stem, ip_id, slot, r.row_weight(i));
                });
            }
            let mut stem_keys: Vec<String> = Vec::with_capacity(ref_by_stem.len());
            let mut stem_vals: Vec<FieldAgg> = Vec::with_capacity(ref_by_stem.len());
            for (k, v) in ref_by_stem {
                stem_keys.push(k);
                stem_vals.push(v);
            }
            let mut ref_entries: Vec<(Key<'_>, FieldAgg)> = stem_keys
                .iter()
                .zip(stem_vals)
                .map(|(k, v)| (Key::S(k.as_str()), v))
                .collect();
            emit_field(
                &mut out,
                pivots,
                has_pivots,
                bucket,
                field,
                sketched,
                &ip_entries,
                &mut ref_entries,
                &mut hll_buf,
            );
            continue;
        }
        let resolved: Vec<(usize, FieldCol<'_>)> = rows
            .iter()
            .enumerate()
            .filter_map(|(b, r)| Some((b, FieldCol::resolve(r.batch, field)?)))
            .collect();
        if resolved.is_empty() {
            emit_field(
                &mut out,
                pivots,
                has_pivots,
                bucket,
                field,
                sketched,
                &ip_entries,
                &mut key_table.entries,
                &mut hll_buf,
            );
            continue;
        }
        let all_ip_str = field == "ip" && resolved.iter().all(|(_, c)| matches!(c, FieldCol::S(_)));
        if all_ip_str {
            let mut ip_aggs: Vec<FieldAgg> = Vec::new();
            ip_aggs.resize_with(ip_strs.len(), FieldAgg::default);
            for (b, col) in resolved {
                let FieldCol::S(a) = col else { unreachable!() };
                let r = &rows[b];
                let no_nulls = a.null_count() == 0;
                let status_slots: Option<&[u16]> = has_pivots.then(|| pivots[0].slot[b].as_slice());
                for &i in &r.live_rows {
                    if no_nulls || a.is_valid(i) {
                        let exact_id = r.ip_exact_id(i);
                        debug_assert_ne!(exact_id, NO_IP);
                        let ip_id = if sketched { r.ip_id[i] } else { NO_IP };
                        let slot = status_slots.map_or(NO_SLICE, |s| s[i]);
                        update_field_agg_slot(
                            &mut ip_aggs[exact_id as usize],
                            ip_id,
                            slot,
                            r.row_weight(i),
                        );
                    }
                }
            }
            emit_ip_field(
                &mut out,
                pivots,
                has_pivots,
                bucket,
                field,
                sketched,
                &ip_entries,
                &ip_strs,
                &mut ip_aggs,
                &mut hll_buf,
            );
            continue;
        }
        let all_bool = !sketched && resolved.iter().all(|(_, c)| matches!(c, FieldCol::B(_)));
        let all_int = !sketched && resolved.iter().all(|(_, c)| matches!(c, FieldCol::I(_)));
        if all_bool {
            let mut counts = [0.0f64; 2];
            let mut slice_counts: Vec<[f64; 2]> = if has_pivots {
                vec![[0.0f64; 2]; pivots[0].values.len()]
            } else {
                Vec::new()
            };
            for (b, col) in resolved {
                let FieldCol::B(a) = col else { unreachable!() };
                let r = &rows[b];
                let no_nulls = a.null_count() == 0;
                let status_slots: Option<&[u16]> = has_pivots.then(|| pivots[0].slot[b].as_slice());
                for &i in &r.live_rows {
                    if no_nulls || a.is_valid(i) {
                        let w = r.row_weight(i);
                        let idx = usize::from(a.value(i));
                        counts[idx] += w;
                        if let Some(s) = status_slots {
                            let slot = s[i];
                            if slot != NO_SLICE {
                                slice_counts[usize::from(slot)][idx] += w;
                            }
                        }
                    }
                }
            }
            for (idx, &count) in counts.iter().enumerate() {
                if count > 0.0 {
                    let slices = if has_pivots {
                        Slices::Sparse(
                            slice_counts
                                .iter()
                                .enumerate()
                                .filter_map(|(slot, sc)| {
                                    (sc[idx] > 0.0).then_some((slot as u16, sc[idx]))
                                })
                                .collect(),
                        )
                    } else {
                        Slices::default()
                    };
                    key_table.entries.push((
                        Key::B(idx == 1),
                        FieldAgg {
                            count,
                            ip_rows: 0.0,
                            ips: Vec::new(),
                            slices,
                        },
                    ));
                }
            }
        } else if all_int {
            if small_counts.is_empty() {
                small_counts.resize(SMALL_INT_CAP, 0.0);
            }
            if has_pivots && small_slices.is_empty() {
                small_slices.resize_with(SMALL_INT_CAP, Vec::new);
            }
            for (b, col) in resolved {
                let FieldCol::I(a) = col else { unreachable!() };
                let r = &rows[b];
                let no_nulls = a.null_count() == 0;
                let status_slots: Option<&[u16]> = has_pivots.then(|| pivots[0].slot[b].as_slice());
                for &i in &r.live_rows {
                    if no_nulls || a.is_valid(i) {
                        let w = r.row_weight(i);
                        let v = a.value(i);
                        if (0..SMALL_INT_CAP as i64).contains(&v) {
                            let idx = v as usize;
                            if small_counts[idx] == 0.0 {
                                small_touched.push(idx as u16);
                            }
                            small_counts[idx] += w;
                            if let Some(s) = status_slots {
                                let slot = s[i];
                                if slot != NO_SLICE {
                                    let sl = &mut small_slices[idx];
                                    match sl.iter_mut().find(|(sc, _)| *sc == slot) {
                                        Some((_, n)) => *n += w,
                                        None => sl.push((slot, w)),
                                    }
                                }
                            }
                        } else {
                            let slot = status_slots.map_or(NO_SLICE, |s| s[i]);
                            key_table.record(Key::I(v), NO_IP, slot, w);
                        }
                    }
                }
            }
            for idx in small_touched.drain(..) {
                let u = idx as usize;
                let count = std::mem::take(&mut small_counts[u]);
                let slices = if has_pivots {
                    Slices::Sparse(small_slices[u].drain(..).collect())
                } else {
                    Slices::default()
                };
                key_table.entries.push((
                    Key::I(i64::from(idx)),
                    FieldAgg {
                        count,
                        ip_rows: 0.0,
                        ips: Vec::new(),
                        slices,
                    },
                ));
            }
        } else {
            key_table.set_bypass_cache(
                sketched || matches!(field, "ip" | "url" | "ua" | "digest" | "referer"),
            );
            for (b, col) in resolved {
                let r = &rows[b];
                let status_slots: Option<&[u16]> = has_pivots.then(|| pivots[0].slot[b].as_slice());
                scan_col_into_table(col, r, sketched, status_slots, &mut key_table);
            }
        }
        emit_field(
            &mut out,
            pivots,
            has_pivots,
            bucket,
            field,
            sketched,
            &ip_entries,
            &mut key_table.entries,
            &mut hll_buf,
        );
        key_table.clear();
    }

    drop(key_table);
    let mut sessions: FastMap<(&str, Option<&str>), Session> = FastMap::default();
    for r in &rows {
        for &i in &r.live_rows {
            let Some(ip) = cell(r.ip, i) else { continue };
            let w = r.row_weight(i);
            let ts = r.ts.value(i);
            let s = sessions
                .entry((ip, cell(r.ja4, i)))
                .or_insert_with(|| Session {
                    first: ts,
                    last: ts,
                    ..Default::default()
                });
            s.first = s.first.min(ts);
            s.last = s.last.max(ts);
            s.reqs += w;
            s.country = min_opt(s.country, cell(r.country, i));
            s.asn = min_opt(s.asn, cell(r.asn, i));
            let status = cell(r.status, i);
            if status.is_some_and(|x| (400..=499).contains(&x)) {
                s.r4 += w;
            }
            if status.is_some_and(|x| x >= 500) {
                s.r5 += w;
            }
            s.bytes += cell(r.resp_bytes, i).unwrap_or(0) as f64 * w;
            if let Some(rtt) = cell(r.tcp_rtt, i) {
                s.rtt.0 += rtt as f64 * w;
                s.rtt.1 += w;
            }
            match cell(r.edge, i) {
                Some(true) => s.edge += w,
                Some(false) => s.shield += w,
                None => {}
            }
            s.ua = min_opt(s.ua, cell(r.ua, i));
        }
    }
    let mut sessions: Vec<_> = sessions.into_iter().collect();
    rank(
        &mut sessions,
        |a, b| cmp_f64_desc(a.1.reqs, b.1.reqs).then_with(|| a.0.cmp(&b.0)),
        SESSION_K,
    );
    for ((ip, ja4), s) in &sessions {
        out.push(&[
            (C::Bundle, V::S("sessions")),
            (C::Bucket, V::I(bucket)),
            (C::Ip, V::S(ip)),
            (C::Ja4, ja4.map_or(V::Null, V::S)),
            (C::FirstTs, V::I(s.first)),
            (C::LastTs, V::I(s.last)),
            (C::ReqCount, V::F(s.reqs)),
            (C::Country, s.country.map_or(V::Null, V::S)),
            (C::Asn, s.asn.map_or(V::Null, V::I)),
            (C::Reqs4xx, V::F(s.r4)),
            (C::Reqs5xx, V::F(s.r5)),
            (C::TotalBytes, V::F(s.bytes)),
            (C::RttSum, V::F(s.rtt.0)),
            (C::RttCount, V::F(s.rtt.1)),
            (C::EdgeCount, V::F(s.edge)),
            (C::ShieldCount, V::F(s.shield)),
            (C::UaMin, s.ua.map_or(V::Null, V::S)),
            (C::EdgeSidMax, V::Null),
            (C::CmcdCount, V::F(0.0)),
        ]);
    }
    drop(sessions);

    let status_pivot = slices.pivots.iter().find(|p| p.field == "status");
    let (sample, filtered_state, filtered_net, filtered_origin, filtered_perf) =
        write_v3(&rows, bucket, &mut out, &slices.cols, status_pivot);
    write_ext(&rows, bucket, &mut out);
    write_insights(&rows, &ip_entries, &ip_strs, bucket, &mut out);
    write_filtered_sec(
        &rows,
        &ip_entries,
        &slices.cols,
        status_pivot,
        bucket,
        &mut out,
    );
    drop(ip_entries);
    drop(ip_strs);
    write_asset_urls(&rows, bucket, &mut out);
    write_insights_lat_asn(&rows, bucket, &mut out);
    write_shield_routes(&rows, bucket, &mut out);
    write_filtered_rollups(&filtered_state, bucket, &mut out);
    write_filtered_value(filtered_state, bucket, &mut out);
    write_filtered_net(filtered_net, bucket, &mut out);
    write_filtered_origin(filtered_origin, bucket, &mut out);
    write_filtered_perf(filtered_perf, bucket, &mut out);
    write_sample(&rows, sample, &mut out);
    write_insight_source_coverage(common_fields.as_ref(), bucket, &mut out);
    write_insight_sampling_coverage(unsampled, bucket, &mut out);
    write_insight_status_coverage(&rows, bucket, &mut out);
    write_insight_shield_leg_coverage(&rows, bucket, &mut out);

    out.finish_writer()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_url_ext_covers_all_types_and_compressibility() {
        let cases = [
            ("", "API/Dynamic", false),
            ("/", "API/Dynamic", false),
            ("/noext", "API/Dynamic", false),
            ("/trailing.", "API/Dynamic", false),
            ("/a.js/", "API/Dynamic", false),
            ("/a.woff22", "API/Dynamic", false),
            (".js", "JavaScript/CSS", true),
            ("/a.b.MJS", "JavaScript/CSS", true),
            ("/s.css", "JavaScript/CSS", true),
            ("/i.PNG", "Images", false),
            ("/i.jpg", "Images", false),
            ("/i.JPEG", "Images", false),
            ("/i.gif", "Images", false),
            ("/i.SVG", "Images", true),
            ("/i.webp", "Images", false),
            ("/i.ico", "Images", false),
            ("/d.pdf", "Documents", false),
            ("/d.doc", "Documents", false),
            ("/d.docx", "Documents", false),
            ("/d.xls", "Documents", false),
            ("/d.xlsx", "Documents", false),
            ("/d.ppt", "Documents", false),
            ("/d.pptx", "Documents", false),
            ("/d.txt", "Documents", false),
            ("/d.csv", "Documents", false),
            ("/d.zip", "Documents", false),
            ("/d.tar", "Documents", false),
            ("/d.gz", "Documents", false),
            ("/d.tgz", "Documents", false),
            ("/d.rar", "Documents", false),
            ("/d.7z", "Documents", false),
            ("/f.woff", "Fonts", false),
            ("/f.WOFF2", "Fonts", false),
            ("/f.ttf", "Fonts", false),
            ("/f.otf", "Fonts", false),
            ("/f.eot", "Fonts", false),
            ("/v.m3u8", "Video", false),
            ("/v.ts", "Video", false),
            ("/v.mp4", "Video", false),
            ("/v.m4s", "Video", false),
            ("/v.webm", "Video", false),
            ("/p.html", "API/Dynamic", true),
            ("/p.JSON", "API/Dynamic", true),
        ];
        for (path, want_type, want_cmpr) in cases {
            assert_eq!(classify_url_ext(path), (want_type, want_cmpr), "{path}");
        }
    }

    #[test]
    fn classify_encoding_preserves_priority_and_compression_flag() {
        let cases = [
            (None, "uncompressed", false),
            (Some(""), "uncompressed", false),
            (Some("br"), "br", true),
            (Some("BR"), "br", true),
            (Some("gzip"), "gzip", true),
            (Some("GZIP"), "gzip", true),
            (Some("zstd"), "zstd", true),
            (Some("ZSTD"), "zstd", true),
            (Some("Deflate"), "Deflate", true),
            (Some("gzip, br"), "br", false),
            (Some("gzip, zstd"), "gzip", false),
            (Some("brgzip"), "br", false),
            (Some("zstd, br"), "br", false),
            (Some("identity"), "identity", false),
            (Some("b"), "b", false),
        ];
        for (enc, want_norm, want_comp) in cases {
            assert_eq!(classify_encoding(enc), (want_norm, want_comp), "{enc:?}");
        }
    }

    #[test]
    fn sample_key_matches_formatted_fnv1a64() {
        for ts in [i64::MIN, -1, 0, 1_700_000_000_000, i64::MAX] {
            for url in [None, Some(""), Some("/foo/bar?a=1&b=2")] {
                for ip in [None, Some(""), Some("198.51.100.7")] {
                    for at in [0usize, 42, usize::MAX] {
                        let expected = (compute_common::crypto::fnv1a64(
                            format!("{ts}|{}|{}|{at}", url.unwrap_or(""), ip.unwrap_or(""))
                                .into_bytes(),
                        ) >> 1) as i64;
                        assert_eq!(sample_key(None, ts, url, ip, at), expected);
                    }
                }
            }
        }
    }

    #[test]
    fn content_type_idx_and_fixed_orders_match_contract() {
        assert_eq!(content_type_idx(""), None);
        for (idx, &label) in CANONICAL_CONTENT_TYPES.iter().enumerate().skip(1) {
            assert_eq!(compute_common::str::normalize_content_type(label), label);
            assert_eq!(content_type_idx(label), Some(idx), "{label}");
        }
        assert!(CONNECTION_ORDER.windows(2).all(|w| w[0].1 < w[1].1));
        assert_eq!(CONNECTION_ORDER.len(), NET_CONNECTIONS.len());
        for (idx, label) in CONNECTION_ORDER {
            assert_eq!(NET_CONNECTIONS[idx], label);
        }
        assert!(TTL_BUCKET_ORDER.windows(2).all(|w| w[0].1 < w[1].1));
        assert_eq!(
            [
                ttl_bucket_idx(59.9),
                ttl_bucket_idx(60.0),
                ttl_bucket_idx(3600.0),
                ttl_bucket_idx(86400.0),
            ],
            [0, 1, 2, 3]
        );
    }

    #[test]
    fn top_rendered_items_and_top_timed_deferred_only_format_cutoff_eligible_keys() {
        let mut formatted = Vec::new();
        let items = vec![(1i64, 10.0f64), (2, 5.0), (10, 5.0), (3, 5.0), (4, 1.0)];
        let (kept, total, truncated) = top_rendered_items(
            items,
            |n| *n,
            2,
            |k| {
                formatted.push(*k);
                k.to_string()
            },
        );
        assert_eq!(total, 26.0);
        assert!(truncated);
        assert_eq!(kept, vec![("1".to_owned(), 10.0), ("10".to_owned(), 5.0)]);
        assert!(!formatted.contains(&4));

        let mut timed_formatted = Vec::new();
        let timed = vec![
            ((300_000i64, 1i64), 6.0f64),
            ((0, 1), 4.0),
            ((0, 2), 5.0),
            ((0, 10), 5.0),
            ((0, 3), 5.0),
            ((0, 4), 1.0),
        ];
        let (labels, rows, total, truncated) = top_timed_deferred(
            timed,
            |n| *n,
            2,
            |k| {
                timed_formatted.push(*k);
                k.to_string()
            },
        );
        assert_eq!(total, 26.0);
        assert!(truncated);
        assert_eq!(labels, vec!["1".to_owned(), "10".to_owned()]);
        assert_eq!(rows, vec![(0, 0, 4.0), (0, 300_000, 6.0), (1, 0, 5.0)]);
        assert!(!timed_formatted.contains(&4));
    }

    #[test]
    fn key_table_and_dim_table_handle_high_cardinality_and_bypass() {
        for bypass in [false, true] {
            let mut kt = KeyTable::default();
            kt.set_bypass_cache(bypass);
            let mut expected: FastMap<i64, f64> = FastMap::default();
            for n in 0..400i64 {
                kt.record(Key::I(n), NO_IP, NO_SLICE, 1.0);
                *expected.entry(n).or_default() += 1.0;
                if n % 3 == 0 {
                    kt.record(Key::I(n), NO_IP, NO_SLICE, 1.0);
                    *expected.entry(n).or_default() += 1.0;
                }
            }
            kt.record(Key::I(10), NO_IP, NO_SLICE, 1.0);
            kt.record(Key::I(10), NO_IP, NO_SLICE, 1.0);
            *expected.entry(10).or_default() += 2.0;
            assert_eq!(kt.entries.len(), expected.len());
            for (k, agg) in &kt.entries {
                let Key::I(v) = *k else { unreachable!() };
                assert_eq!(agg.count, expected[&v]);
            }
            kt.clear();
            assert!(kt.entries.is_empty());
            assert!(kt.index.is_empty());
        }

        let mut dt = DimTable::default();
        for n in 0..320i64 {
            dt.get_or_insert_mut(DimKey::K(Key::I(n))).requests += 1.0;
            if n < 50 {
                dt.get_or_insert_mut(DimKey::K(Key::I(n))).requests += 2.0;
            }
        }
        assert_eq!(dt.entries.len(), 320);
        assert_eq!(
            dt.entries
                .iter()
                .find(|(k, _)| *k == DimKey::K(Key::I(49)))
                .unwrap()
                .1
                .requests,
            3.0
        );
        assert_eq!(
            dt.entries
                .iter()
                .find(|(k, _)| *k == DimKey::K(Key::I(50)))
                .unwrap()
                .1
                .requests,
            1.0
        );
    }

    #[test]
    fn json_key_buffer_helpers_match_serde_json() {
        let strs = [
            "",
            "200",
            "US",
            "IAD",
            "a/b:c,d.e f",
            "quote\"here",
            "back\\slash",
            "both\"\\mix",
            "nul\0byte",
            "bs\x08tab\tnl\nff\x0ccr\rus\x1f",
            "del\x7fc1\u{0080}",
            "café",
            "日本語🚀",
            "line\u{2028}para\u{2029}",
        ];
        let ints = [
            i64::MIN,
            -1_234_567_890_123_456_789,
            -1,
            0,
            1,
            200,
            i64::MAX,
        ];
        let mut buf = String::new();
        for &a in &strs {
            for &b in &strs {
                buf.clear();
                append_json_pair(&mut buf, a, b);
                assert_eq!(buf, serde_json::to_string(&(a, b)).unwrap(), "{a:?},{b:?}");
            }
            for &n in &ints {
                buf.clear();
                append_json_pair_i64(&mut buf, a, n);
                assert_eq!(
                    buf,
                    serde_json::to_string(&(a, n.to_string())).unwrap(),
                    "{a:?},{n}"
                );
            }
        }
        for &a in &["200", "q\"u", "b\\s", "ctrl\n"] {
            for &b in &[
                None,
                Some(""),
                Some("US"),
                Some("a\"b"),
                Some("c\\d"),
                Some("日本語"),
            ] {
                for &c in &["", "London", "x\x08y", "z\"w", "café", "a\\b"] {
                    buf.clear();
                    append_json_triple_opt(&mut buf, a, b, c);
                    assert_eq!(
                        buf,
                        serde_json::to_string(&(a, b, c)).unwrap(),
                        "{a:?},{b:?},{c:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn arena_ranking_matches_owned_helpers_and_skips_none_rows() {
        let items = vec![(1i64, 10.0f64), (2, 5.0), (10, 5.0), (3, 5.0), (4, 1.0)];
        let (want_kept, want_total, want_trunc) =
            top_rendered_items(items.clone(), |n| *n, 2, |k| k.to_string());
        let mut arena = String::new();
        let (rows, kept, got_total, got_trunc) = top_rendered_items_into(
            items,
            |n| *n,
            2,
            &mut arena,
            |k, buf| {
                let mut num = [0u8; 24];
                buf.push_str(std::str::from_utf8(fmt_i64_ascii(*k, &mut num)).unwrap());
            },
        );
        let got_kept: Vec<(String, f64)> = kept
            .into_iter()
            .map(|(ri, s, e)| (arena[s..e].to_owned(), rows[ri].1))
            .collect();
        assert_eq!(
            (got_kept, got_total, got_trunc),
            (want_kept, want_total, want_trunc)
        );

        let timed = vec![
            ((300_000i64, 1i64), (6.0f64, Some(6.0f64))),
            ((0, 1), (4.0, None)),
            ((0, 2), (5.0, Some(5.0))),
            ((0, 10), (5.0, Some(5.0))),
            ((0, 3), (5.0, None)),
            ((0, 4), (1.0, Some(1.0))),
        ];
        let (labels, rows_idx, total, trunc) = rank_timed_deferred_slice(
            &timed,
            |((step, k), (_, metro))| metro.as_ref().map(|m| (*step, *k, m)),
            |m| *m,
            2,
            &mut arena,
            |k, buf| {
                let mut num = [0u8; 24];
                buf.push_str(std::str::from_utf8(fmt_i64_ascii(*k, &mut num)).unwrap());
            },
        );
        let got_labels: Vec<String> = labels
            .into_iter()
            .map(|(s, e)| arena[s..e].to_owned())
            .collect();
        let got_rows: Vec<(usize, i64, f64)> = rows_idx
            .into_iter()
            .map(|(rank_idx, step, ri)| (rank_idx, step, timed[ri].1 .1.unwrap()))
            .collect();
        assert_eq!(total, 17.0);
        assert!(trunc);
        assert_eq!(got_labels, vec!["1".to_owned(), "10".to_owned()]);
        assert_eq!(got_rows, vec![(0, 300_000, 6.0), (1, 0, 5.0)]);
    }

    #[test]
    fn filtered_entry_recent_bucket_cache_handles_alternating_buckets() {
        let mut entry = FilteredEntry::default();
        let caps = [100; FILTERED_VALUE_METRICS.len()];
        let mut meta: [FvMeta; FILTERED_VALUE_METRICS.len()] = Default::default();
        let days = [0i64, DAY_MS, 2 * DAY_MS];
        let steps = [0i64, 300_000, 600_000, 900_000, 1_200_000, 1_500_000];
        for rep in 0..3 {
            for (di, &day) in days.iter().enumerate() {
                for (si, &step) in steps.iter().enumerate() {
                    let proto = ((rep + di + si) % 5) as u8;
                    entry.add_fv(
                        day, step, 1, false, proto, None, None, None, None, &caps, &mut meta, 1.0,
                    );
                }
            }
        }
        assert_eq!(entry.days.len(), days.len());
        assert_eq!(entry.steps.len(), steps.len());
        for (_, dv) in &entry.days {
            assert_eq!(dv.cache[1].requests, 18.0);
        }
        for (_, counts) in &entry.steps {
            assert_eq!(counts.iter().sum::<f64>(), 9.0);
        }
    }

    #[test]
    fn stale_chrome_major_and_pcr_helpers_match_contract() {
        assert_eq!(stale_chrome_major("Chrome/130.0.0.0"), Some("130"));
        assert_eq!(stale_chrome_major("Mozilla Chrome/120.1"), Some("120"));
        assert_eq!(stale_chrome_major("Chrome/131.0.0.0"), None);
        assert_eq!(stale_chrome_major("chrome/120.0.0.0"), None);
        assert_eq!(stale_chrome_major("Chrome/120.0 bot"), None);
        assert_eq!(stale_chrome_major("Chrome/120.0 Crawler"), None);
        assert_eq!(stale_chrome_major("Chrome/120.0 SPIDER"), None);
        assert_eq!(stale_chrome_major("Chrome/abc.0"), None);
        assert_eq!(stale_chrome_major("Chrome/.0"), None);
        assert_eq!(stale_chrome_major("Chrome/120"), None);

        for enc in [
            None,
            Some(""),
            Some("uncompressed"),
            Some("identity"),
            Some("br"),
            Some("BR"),
            Some("gzip"),
            Some("zstd"),
            Some("DEFLATE"),
            Some("gzip, br"),
            Some("gzip, zstd"),
            Some("identity, deflate"),
            Some("x-deflate"),
            Some("brgzip"),
            Some("foo"),
        ] {
            let e = enc.unwrap_or("");
            let want = !contains_ci(e, "gzip")
                && !contains_ci(e, "br")
                && !contains_ci(e, "zstd")
                && !contains_ci(e, "deflate");
            assert_eq!(is_uncompressed_pcr_encoding(enc), want, "{enc:?}");
        }

        let exts = [".js", ".css", ".html", ".json", ".svg", ".xml", ".txt"];
        for url in [
            "",
            "/a.",
            "/api/v1/items",
            "/app.JS",
            "/a.json?v=1",
            "/s.css",
            "/p.HTML",
            "/i.svg",
            "/f.Xml",
            "/n.TXT",
            "/i.png",
        ] {
            let want = exts.iter().any(|ext| contains_ci(url, ext));
            assert_eq!(has_pcr_ext(url), want, "{url}");
        }
    }
}
