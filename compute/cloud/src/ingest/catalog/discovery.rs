use super::{
    admitted, already_sent,
    bundles::{self, COVERAGE_LIMIT},
    day_compact_row_group_spans_ms, day_start, decode_object, file_bounds, file_hour, head,
    is_day_compact, validate_day, Block, Day, Head, Prefetched, Reference, MANIFEST_LIMIT, VERSION,
};
use crate::{
    ingest::{
        api::FILES_PAGE,
        rfc3339,
        storage::{Retry, Store, WALL_STOP},
        worker::Output,
        WATERMARK_KEY,
    },
    shell::Runtime,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

const STATE_LIMIT: usize = 4 * 1024 * 1024;
const IDENTITY_LIMIT: usize = 16_384;
pub const SNAPSHOT_SECONDS: u64 = 600;
const INLINE_CURSOR_MAX_BYTES: usize = 4_096;
const CURSOR_INLINE_PREFIX: &str = "z1:";
const CURSOR_CACHE_RESERVE: u32 = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CursorMode {
    Fos,
    Ephemeral,
}

fn decode_zstd_limited(compressed: &[u8], limit: usize) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let decoder = zstd::stream::read::Decoder::new(compressed)
        .map_err(|_| "catalog_cursor_invalid".to_owned())?;
    let mut out = Vec::new();
    decoder
        .take(limit as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|_| "catalog_cursor_invalid".to_owned())?;
    if out.len() > limit {
        return Err("catalog_cursor_invalid".into());
    }
    Ok(out)
}

fn cursor_cache_key(service_id: &str, digest: &str) -> String {
    format!("fla-cat-cur:{service_id}:{digest}")
}

fn fos_cursor_digest(key: &str) -> Option<&str> {
    let name = key.rsplit('/').next()?.strip_suffix(".json")?;
    let digest = name
        .strip_prefix("cursor-")
        .or_else(|| name.strip_prefix("forks-"))
        .or_else(|| name.strip_prefix("delta-"))?;
    (digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit())).then_some(digest)
}

fn catalog_coverage_digest(key: &str) -> Option<&str> {
    let digest = key.rsplit('/').next()?.strip_suffix(".json")?;
    (digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit())).then_some(digest)
}

fn catalog_object_cache_key(
    namespace: &str,
    service: &crate::admin::Service,
    digest: &str,
) -> String {
    format!(
        "{namespace}:{}:{}:{digest}",
        service.service_id, service.fos_bucket
    )
}

fn load_cached_catalog_bytes<R: Runtime>(
    store: &Store<'_, R>,
    namespace: &str,
    key: &str,
    limit: usize,
) -> Option<Vec<u8>> {
    let digest = catalog_coverage_digest(key)?;
    if crate::shell::cache_ops_remaining(store.runtime) <= CURSOR_CACHE_RESERVE {
        return None;
    }
    let cache_key = catalog_object_cache_key(namespace, store.service, digest);
    let (body, _) = store.runtime.core_cache_lookup(&cache_key).ok()??;
    (body.len() <= limit).then_some(body)
}

fn store_cached_catalog_bytes<R: Runtime>(
    store: &Store<'_, R>,
    namespace: &str,
    key: &str,
    limit: usize,
    bytes: &[u8],
) {
    let Some(digest) = catalog_coverage_digest(key) else {
        return;
    };
    if bytes.len() > limit
        || crate::shell::cache_ops_remaining(store.runtime) <= CURSOR_CACHE_RESERVE
    {
        return;
    }
    let cache_key = catalog_object_cache_key(namespace, store.service, digest);
    let surrogate = format!("{namespace}-{}", store.service.service_id);
    let _ = store.runtime.core_cache_put(
        &cache_key,
        &[surrogate.as_str()],
        std::time::Duration::from_secs(SNAPSHOT_SECONDS),
        bytes.to_vec(),
        Vec::new(),
    );
}

pub(crate) fn load_cached_coverage<R: Runtime>(store: &Store<'_, R>, key: &str) -> Option<Vec<u8>> {
    load_cached_catalog_bytes(store, "fla-cat-cov", key, COVERAGE_LIMIT)
}

fn store_cached_coverage<R: Runtime>(store: &Store<'_, R>, key: &str, bytes: &[u8]) {
    store_cached_catalog_bytes(store, "fla-cat-cov", key, COVERAGE_LIMIT, bytes);
}

fn load_cached_object<R: Runtime>(store: &Store<'_, R>, key: &str) -> Option<Vec<u8>> {
    load_cached_catalog_bytes(store, "fla-cat-obj", key, MANIFEST_LIMIT)
}

fn store_cached_object<R: Runtime>(store: &Store<'_, R>, key: &str, bytes: &[u8]) {
    store_cached_catalog_bytes(store, "fla-cat-obj", key, MANIFEST_LIMIT, bytes);
}

fn valid_block(
    manifest: &Block,
    service_id: &str,
    expected_generation: u64,
    head_generation: u64,
    hour: i64,
) -> bool {
    manifest.version == VERSION
        && manifest.service_id == service_id
        && manifest.generation == expected_generation
        && expected_generation <= head_generation
        && manifest.hour == hour
}

pub(super) fn save_ephemeral_cursor<R: Runtime>(
    store: &Store<'_, R>,
    key_prefix: &str,
    body: Vec<u8>,
) -> Result<String, String> {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    let compressed = zstd::stream::encode_all(body.as_slice(), 1).map_err(|e| e.to_string())?;
    if compressed.len() <= INLINE_CURSOR_MAX_BYTES {
        return Ok(format!(
            "{CURSOR_INLINE_PREFIX}{}",
            URL_SAFE_NO_PAD.encode(&compressed)
        ));
    }
    // Larger cursors write through to FOS so cross-site POP cache misses never trigger 409s,
    // while Core Cache serves the common same-node read without a FOS GET.
    let digest = compute_common::crypto::sha256_hex(&body);
    let key = format!(
        "{}processed/_catalog/{key_prefix}{digest}.json",
        crate::ingest::scope(store.service)
    );
    put_cursor_verified(store, &key, body)?;
    if crate::shell::cache_ops_remaining(store.runtime) > CURSOR_CACHE_RESERVE {
        let cache_key = cursor_cache_key(&store.service.service_id, &digest);
        let surrogate = format!("fla-cat-cur-{}", store.service.service_id);
        let _ = store.runtime.core_cache_put(
            &cache_key,
            &[surrogate.as_str()],
            std::time::Duration::from_secs(SNAPSHOT_SECONDS),
            compressed,
            Vec::new(),
        );
    }
    Ok(key)
}

pub(super) fn load_cursor_bytes<R: Runtime>(
    store: &Store<'_, R>,
    key: &str,
    fos_prefix: &str,
    limit: usize,
    expired_err: &'static str,
) -> Result<Vec<u8>, String> {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    if let Some(encoded) = key.strip_prefix(CURSOR_INLINE_PREFIX) {
        let compressed = URL_SAFE_NO_PAD
            .decode(encoded)
            .map_err(|_| "catalog_cursor_invalid".to_owned())?;
        if compressed.len() > INLINE_CURSOR_MAX_BYTES {
            return Err("catalog_cursor_invalid".into());
        }
        return decode_zstd_limited(&compressed, limit);
    }
    if !key.starts_with(fos_prefix) {
        return Err("catalog_cursor_invalid".into());
    }
    if let Some(digest) = fos_cursor_digest(key) {
        if crate::shell::cache_ops_remaining(store.runtime) > CURSOR_CACHE_RESERVE {
            let cache_key = cursor_cache_key(&store.service.service_id, digest);
            if let Ok(Some((compressed, _))) = store.runtime.core_cache_lookup(&cache_key) {
                if let Ok(body) = decode_zstd_limited(&compressed, limit) {
                    return Ok(body);
                }
            }
        }
    }
    store
        .get_direct(key, limit)?
        .ok_or_else(|| expired_err.into())
}

#[derive(Default, Clone, Serialize, Deserialize)]
struct State {
    version: u32,
    service: String,
    from: i64,
    to: i64,
    summary: bool,
    generation: u64,
    created: u64,
    days: Vec<(i64, String)>,
    day: usize,
    hours: Vec<(i64, Reference)>,
    hour: usize,
    current: Option<Reference>,
    offset: usize,
    summary_offset: usize,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    retired: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    seen: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    summaries_seen: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    visited_blocks: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    hour_bundles: BTreeMap<i64, Reference>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    open_bundles: BTreeMap<i64, Reference>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    sub_bundles: BTreeMap<i64, Reference>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    day_bundles: BTreeMap<i64, Reference>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    day_hours: BTreeMap<i64, Reference>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    day_hour_counts: BTreeMap<i64, u64>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    covered_windows: BTreeSet<String>,
    #[serde(default)]
    summary_ready: bool,
    #[serde(default)]
    sub_done: u8,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    summary_counts: BTreeMap<i64, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    day_bundle: Option<Reference>,
    #[serde(default)]
    day_bundle_ready: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    summary_bounds: Option<(i64, i64)>,
    /// A fork after the first of its day, whose day bundle an earlier fork lists.
    #[serde(default)]
    day_bundle_listed: bool,
    /// Closed hours already verified clean at this head generation (skipped on entry).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    skip_hours: BTreeMap<i64, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    current_day: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    day_compacts: Vec<Output>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    day_compact_committed_at: BTreeMap<String, String>,
    #[serde(default)]
    day_compact_offset: usize,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    empty_raw_hours: BTreeSet<i64>,
}

fn trim_compact_metadata(file: &mut Output) {
    if !is_day_compact(&file.key) {
        file.metadata = None;
        return;
    }
    if let Some(meta) = file.metadata.as_mut() {
        for group in &mut meta.row_groups {
            group
                .columns
                .retain(|c| matches!(c.name.as_str(), "ts_ms" | "timestamp"));
        }
        meta.row_groups.retain(|g| !g.columns.is_empty());
        if meta.row_groups.is_empty() {
            file.metadata = None;
        }
    }
}

fn compact_state_for_cursor(state: &mut State) {
    if state.day_compact_offset > 0 {
        let drain = state.day_compact_offset.min(state.day_compacts.len());
        state.day_compacts.drain(..drain);
        state.day_compact_offset = 0;
    }
    for file in &mut state.day_compacts {
        trim_compact_metadata(file);
    }
    if !state.day_compact_committed_at.is_empty() {
        state
            .day_compact_committed_at
            .retain(|k, _| state.day_compacts.iter().any(|f| &f.key == k));
    }
    if state.day > 0 {
        let drain = state.day.min(state.days.len());
        state.days.drain(..drain);
        state.day = 0;
    }
    if state.hour > 0 {
        let drain = state.hour.min(state.hours.len());
        state.hours.drain(..drain);
        state.hour = 0;
    }
    if state.hours.is_empty() && !state.day_bundle_due() {
        state.day_hours.clear();
        state.day_hour_counts.clear();
        state.summary_counts.clear();
        state.empty_raw_hours.clear();
    } else if let Some((cur_h, _)) = state.hours.first() {
        let cur_h = *cur_h;
        state.summary_counts.retain(|h, _| *h >= cur_h);
        state.empty_raw_hours.retain(|h| *h >= cur_h);
        state.day_hour_counts.retain(|h, _| *h >= cur_h);
    }
    let keep_from = match (state.hours.first(), state.days.first()) {
        (Some((h, _)), Some((d, _))) => Some((*h).min(*d)),
        (Some((h, _)), None) => Some(*h),
        (None, Some((d, _))) => Some(*d),
        (None, None) => None,
    };
    if let Some(from) = keep_from {
        let keep_day = day_start(from);
        state.hour_bundles.retain(|h, _| *h >= from);
        state.open_bundles.retain(|h, _| *h >= from);
        state.sub_bundles.retain(|q, _| *q >= from);
        state.day_bundles.retain(|d, _| *d >= keep_day);
        state.skip_hours.retain(|h, _| *h >= from);
    } else {
        state.hour_bundles.clear();
        state.open_bundles.clear();
        state.sub_bundles.clear();
        state.day_bundles.clear();
        state.skip_hours.clear();
    }
}

impl State {
    fn day_bundle_due(&self) -> bool {
        self.day_bundle.is_some() && !self.day_bundle_ready
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StopReason {
    #[default]
    Done,
    Page,
    Budget,
    Vcpu,
}

impl StopReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Page => "page",
            Self::Budget => "budget",
            Self::Vcpu => "vcpu",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalkStats {
    pub fast_skipped: u32,
    pub day_bundle_gets: u32,
    pub bundle_gets: u32,
    pub block_gets: u32,
    pub stop: StopReason,
    pub forks: u32,
    pub files: u32,
}

impl WalkStats {
    pub fn format_server_timing(self) -> String {
        format!(
            "cat_fs;desc={}, cat_db;desc={}, cat_hb;desc={}, cat_blk;desc={}, cat_stop;desc={}, cat_fk;desc={}, cat_n;desc={}",
            self.fast_skipped,
            self.day_bundle_gets,
            self.bundle_gets,
            self.block_gets,
            self.stop.as_str(),
            self.forks,
            self.files,
        )
    }
}

pub struct Page {
    pub files: Vec<Value>,
    pub summaries: Vec<Value>,
    pub next: Option<String>,
    pub generation: u64,
    pub open_hour: Option<i64>,
    pub open_day: Option<i64>,
    pub completed_hours: BTreeMap<i64, u64>,
    pub clean_days: BTreeMap<i64, String>,
    pub day_keys: BTreeMap<i64, String>,
    pub stats: WalkStats,
}

fn bounds(file: &Output) -> Option<(i64, i64)> {
    file_bounds(&file.key)
}

fn is_always_single_part_key(key: &str) -> bool {
    crate::ingest::bundle::parse_name(key).is_some()
        || key
            .rsplit('/')
            .next()
            .is_some_and(|name| name.starts_with("summary="))
}

fn strong_file_etag(file: &Output) -> Option<String> {
    let raw = file.md5.trim();
    if raw.starts_with("W/") || raw.starts_with("w/") {
        return None;
    }
    let tag = raw
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(raw)
        .to_ascii_lowercase();
    let (hex_part, is_multipart) = match tag.split_once('-') {
        Some((h, n))
            if !n.is_empty()
                && !n.starts_with('0')
                && n.len() <= 5
                && n.bytes().all(|b| b.is_ascii_digit())
                && n.parse::<u32>().is_ok_and(|c| (1..=10_000).contains(&c)) =>
        {
            (h, true)
        }
        Some(_) => return None,
        None => (tag.as_str(), false),
    };
    if hex_part.len() != 32 || !hex_part.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    // worker::put_parts records whole-body MD5 for multipart uploads (> PART_BYTES),
    // which does not match S3's `<md5>-<parts>` ETag on /api/file and /fos/.
    if !is_multipart
        && file.bytes > crate::ingest::compaction::PART_BYTES as u64
        && !is_always_single_part_key(&file.key)
    {
        return None;
    }
    Some(format!("\"{tag}\""))
}

pub fn entry(file: &Output, generation: u64) -> Value {
    entry_with_summary_index(file, generation, None)
}

pub fn entry_with_summary_index(
    file: &Output,
    generation: u64,
    summary_index: Option<&bundles::SummaryIndex>,
) -> Value {
    let (start, end) = bounds(file).unwrap_or((i64::MIN / 1000, i64::MAX / 1000));
    let mut value = json!({
        "key": file.key, "start": rfc3339(start), "end": rfc3339(end),
        "size": file.bytes, "rows": file.rows,
        "identity": if file.md5.is_empty() {file.key.clone()} else {file.md5.clone()},
        "catalog_generation": generation,
    });
    if let Some(etag) = strong_file_etag(file) {
        value["etag"] = etag.into();
    }
    if let Some(name) = crate::telemetry::compact::parse_compact_name(&file.key) {
        value["sources"] = name.sources.into();
        value["span"] = json!([rfc3339(name.a as i64), rfc3339(name.b as i64)]);
    }
    if let Some(spans) = day_compact_row_group_spans_ms(file) {
        value["row_group_spans"] = json!(spans);
    }
    if file
        .key
        .rsplit('/')
        .next()
        .is_some_and(|name| name.starts_with("summary="))
    {
        value["kind"] = "window".into();
        value["sources"] = 1.into();
    }
    if let Some(name) = crate::ingest::bundle::parse_name(&file.key) {
        value["kind"] = match name.kind {
            crate::ingest::bundle::NameKind::Hour
            | crate::ingest::bundle::NameKind::Open
            | crate::ingest::bundle::NameKind::Sub => "hour",
            crate::ingest::bundle::NameKind::Day => "day",
            crate::ingest::bundle::NameKind::Partial => return value,
        }
        .into();
        value["sources"] = name.count.into();
        value["span"] = json!([rfc3339(start), rfc3339(end)]);
    }
    if let Some(index) = summary_index.filter(|idx| idx.is_valid_for(file.bytes)) {
        value["summary_index"] = json!(index);
    } else if let Some(footer_len) = file
        .footer_len
        .filter(|&len| len > 0 && len.checked_add(12).is_some_and(|n| n <= file.bytes))
    {
        value["footer_len"] = footer_len.into();
    }
    value
}

fn included(file: &Output, hour: i64, from: i64, to: i64) -> bool {
    file_hour(&file.key) == Some(hour) && bounds(file).is_none_or(|(a, b)| a < to && b > from)
}

pub fn page<R: Runtime>(
    store: &Store<'_, R>,
    from: i64,
    to: i64,
    summary: bool,
    include_summaries: bool,
    checkpoint: Option<&str>,
) -> Result<Page, String> {
    pinned_page(
        store,
        from,
        to,
        summary,
        include_summaries,
        checkpoint,
        None,
    )
}

/// Like [`page`], stopping catalog reads while at least `reserve` backend calls remain so callers
/// (such as request compaction) always keep budget for their own writes and state persistence.
/// Days matching `skip_days` and hours matching `skip_hours` (by head generation) are skipped
/// without fetching their catalog objects.
#[allow(clippy::too_many_arguments)]
pub fn page_reserving<R: Runtime>(
    store: &Store<'_, R>,
    from: i64,
    to: i64,
    summary: bool,
    include_summaries: bool,
    checkpoint: Option<&str>,
    reserve: u32,
    skip_days: &BTreeMap<i64, String>,
    skip_hours: &BTreeMap<i64, u64>,
) -> Result<Page, String> {
    page_reserving_with_watermark(
        store,
        from,
        to,
        summary,
        include_summaries,
        checkpoint,
        reserve,
        skip_days,
        skip_hours,
        None,
    )
}

/// Like [`page_reserving`], optionally reusing an already-fetched `WATERMARK_KEY` snapshot
/// (`Some(record_opt)`) when starting a fresh discovery walk.
#[allow(clippy::too_many_arguments)]
pub fn page_reserving_with_watermark<R: Runtime>(
    store: &Store<'_, R>,
    from: i64,
    to: i64,
    summary: bool,
    include_summaries: bool,
    checkpoint: Option<&str>,
    reserve: u32,
    skip_days: &BTreeMap<i64, String>,
    skip_hours: &BTreeMap<i64, u64>,
    watermark: Option<Option<&crate::admin::Record>>,
) -> Result<Page, String> {
    let state = if let Some(token) = checkpoint {
        load(store, token, from, to, summary, (from, to))?
    } else {
        let mut state =
            fresh_with_watermark(store, None, from, to, summary, (from, to), watermark)?;
        if !skip_days.is_empty() {
            state
                .days
                .retain(|(day, key)| skip_days.get(day) != Some(key));
        }
        state.skip_hours = skip_hours.clone();
        state
    };
    walk(
        store,
        state,
        include_summaries,
        (from, to),
        &mut Prefetched::new(),
        reserve,
        CursorMode::Fos,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn pinned_page<R: Runtime>(
    store: &Store<'_, R>,
    from: i64,
    to: i64,
    summary: bool,
    include_summaries: bool,
    checkpoint: Option<&str>,
    root: Option<Head>,
) -> Result<Page, String> {
    pinned_page_precise_with_mode(
        store,
        from,
        to,
        summary,
        include_summaries,
        checkpoint,
        root,
        (from, to),
        CursorMode::Fos,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn pinned_page_with_mode<R: Runtime>(
    store: &Store<'_, R>,
    from: i64,
    to: i64,
    summary: bool,
    include_summaries: bool,
    checkpoint: Option<&str>,
    root: Option<Head>,
    mode: CursorMode,
) -> Result<Page, String> {
    pinned_page_precise_with_mode(
        store,
        from,
        to,
        summary,
        include_summaries,
        checkpoint,
        root,
        (from, to),
        mode,
    )
}

/// Most catalog objects one discovery round sends concurrently.
const PREFETCH_LIMIT: usize = 16;

/// Reads `key` with the walk's upcoming reads alongside it; see [`super::fetch_batched_reserving`].
fn fetch<R: Runtime>(
    store: &Store<'_, R>,
    prefetched: &mut Prefetched,
    key: &str,
    limit: usize,
    reserve: u32,
    upcoming: impl FnOnce() -> Vec<(String, usize)>,
) -> Result<Vec<u8>, String> {
    super::fetch_batched_reserving(
        store,
        prefetched,
        key,
        limit,
        PREFETCH_LIMIT,
        reserve,
        upcoming,
    )?
    .ok_or_else(|| "catalog_object_not_visible".into())
}

fn can_fast_skip_with_coverage(
    state: &State,
    include_summaries: bool,
    day_hours: &BTreeMap<i64, Reference>,
    day_hour_counts: &BTreeMap<i64, u64>,
    hour: i64,
) -> bool {
    day_hours.contains_key(&hour)
        && (state.summary || (include_summaries && state.empty_raw_hours.contains(&hour)))
        && day_hour_counts
            .get(&hour)
            .copied()
            .is_some_and(|cnt| cnt > 0 && state.summary_counts.get(&hour).copied() == Some(cnt))
}

fn can_fast_skip_day_hour(state: &State, include_summaries: bool, hour: i64) -> bool {
    can_fast_skip_with_coverage(
        state,
        include_summaries,
        &state.day_hours,
        &state.day_hour_counts,
        hour,
    )
}

fn day_bundle_non_fast_skip_hours(
    day: &State,
    include_summaries: bool,
    coverage: &bundles::Coverage,
) -> usize {
    day.hours
        .iter()
        .filter(|(hour, _)| {
            !can_fast_skip_with_coverage(
                day,
                include_summaries,
                &coverage.hours,
                &coverage.hour_window_counts,
                *hour,
            )
        })
        .count()
}

fn prefetch_day_bundle_fast_skip<R: Runtime>(
    store: &Store<'_, R>,
    days: &[State],
    include_summaries: bool,
    prefetched: &mut Prefetched,
) -> Vec<usize> {
    let mut non_fast_skip_hours: Vec<usize> = days.iter().map(|day| day.hours.len()).collect();
    let mut parsed_keys = BTreeSet::new();
    let mut failed_keys = BTreeSet::new();
    let mut missing: Vec<(usize, String)> = Vec::new();
    for (idx, day) in days.iter().enumerate() {
        let Some(reference) = &day.day_bundle else {
            continue;
        };
        if parsed_keys.contains(&reference.key) {
            if let Some(Ok(Some(bytes))) = prefetched.get(&reference.key) {
                if let Ok(coverage) = bundles::parse(bytes) {
                    non_fast_skip_hours[idx] =
                        day_bundle_non_fast_skip_hours(day, include_summaries, &coverage);
                    continue;
                }
            }
        }
        if let Some(bytes) = load_cached_coverage(store, &reference.key) {
            if let Ok(coverage) = bundles::parse(&bytes) {
                non_fast_skip_hours[idx] =
                    day_bundle_non_fast_skip_hours(day, include_summaries, &coverage);
                parsed_keys.insert(reference.key.clone());
                prefetched.insert(reference.key.clone(), Ok(Some(bytes)));
                continue;
            }
        }
        missing.push((idx, reference.key.clone()));
    }
    let missing_reqs: Vec<(String, usize)> = {
        let mut seen = BTreeSet::new();
        missing
            .iter()
            .filter(|(_, key)| seen.insert(key.as_str()))
            .map(|(_, key)| (key.clone(), COVERAGE_LIMIT))
            .collect()
    };
    let mut next_req = 0usize;
    for (idx, key) in missing {
        if failed_keys.contains(&key) {
            continue;
        }
        if parsed_keys.contains(&key) {
            if let Some(Ok(Some(bytes))) = prefetched.get(&key) {
                if let Ok(coverage) = bundles::parse(bytes) {
                    non_fast_skip_hours[idx] =
                        day_bundle_non_fast_skip_hours(&days[idx], include_summaries, &coverage);
                }
            }
            continue;
        }
        if !admitted(store)
            || !(already_sent(store, prefetched, &key) || store.runtime.admin_remaining_calls() > 3)
        {
            break;
        }
        while next_req < missing_reqs.len() && missing_reqs[next_req].0 != key {
            next_req += 1;
        }
        let tail = (next_req + 1).min(missing_reqs.len());
        let bytes = match fetch(store, prefetched, &key, COVERAGE_LIMIT, 3, || {
            missing_reqs[tail..].to_vec()
        }) {
            Ok(bytes) => bytes,
            Err(err) if err == "backend_budget_exhausted" => break,
            Err(_) => {
                failed_keys.insert(key);
                continue;
            }
        };
        match bundles::parse(&bytes) {
            Ok(coverage) => {
                store_cached_coverage(store, &key, &bytes);
                non_fast_skip_hours[idx] =
                    day_bundle_non_fast_skip_hours(&days[idx], include_summaries, &coverage);
                parsed_keys.insert(key.clone());
                prefetched.insert(key, Ok(Some(bytes)));
            }
            Err(_) => {
                failed_keys.insert(key);
            }
        }
    }
    non_fast_skip_hours
}

/// The bundle and head-block reads the walk makes from the current hour on, in walk order,
/// stopping once the page would plausibly be full, then the next day's index.
fn upcoming(
    state: &State,
    include_summaries: bool,
    summary_bounds: (i64, i64),
) -> Vec<(String, usize)> {
    let mut keys = Vec::new();
    if !state.day_bundle_ready {
        if let Some(reference) = &state.day_bundle {
            keys.push((reference.key.clone(), COVERAGE_LIMIT));
        }
        if !state.hours.is_empty() {
            return keys;
        }
    }
    let mut estimate = 0;
    for (index, (hour, head)) in state.hours.iter().enumerate().skip(state.hour) {
        let current = index == state.hour;
        let fast_skip = can_fast_skip_day_hour(state, include_summaries, *hour);
        let selected = if (state.summary || include_summaries) && !fast_skip {
            state.day_hours.get(hour).or_else(|| {
                if summary_bounds.0 <= *hour && summary_bounds.1 >= hour.saturating_add(3600) {
                    state.hour_bundles.get(hour)
                } else {
                    None
                }
                .or_else(|| {
                    (summary_bounds.0 <= *hour)
                        .then(|| state.open_bundles.get(hour))
                        .flatten()
                })
            })
        } else {
            None
        };
        if let Some(reference) = selected.filter(|_| !(current && state.summary_ready)) {
            keys.push((reference.key.clone(), COVERAGE_LIMIT));
        } else if (state.summary || include_summaries)
            && !fast_skip
            && !(current && state.summary_ready)
        {
            for q_idx in 0..4u8 {
                if current && (state.sub_done & (1 << q_idx)) != 0 {
                    continue;
                }
                let q = hour.saturating_add(i64::from(q_idx) * crate::ingest::bundle::QUARTER_S);
                if q >= summary_bounds.0
                    && q.saturating_add(crate::ingest::bundle::QUARTER_S) <= summary_bounds.1
                {
                    if let Some(reference) = state.sub_bundles.get(&q) {
                        keys.push((reference.key.clone(), COVERAGE_LIMIT));
                    }
                }
            }
        }
        let skips_blocks = fast_skip
            || (selected.is_some()
                && (state.summary || (include_summaries && state.empty_raw_hours.contains(hour))));
        if !skips_blocks {
            if let Some(block) = if current {
                state.current.as_ref()
            } else {
                Some(head)
            } {
                keys.push((block.key.clone(), MANIFEST_LIMIT));
            }
        }
        let windows = state.summary_counts.get(hour).copied().unwrap_or(0) as usize;
        estimate += if skips_blocks { 1 } else { windows.max(1) };
        if estimate >= FILES_PAGE {
            return keys;
        }
    }
    if let Some((_, key)) = state.days.get(state.day) {
        keys.push((key.clone(), MANIFEST_LIMIT));
    }
    if state.summary && estimate < FILES_PAGE {
        push_future_day_bundles(state, summary_bounds, &mut estimate, &mut keys);
    }
    keys
}

/// Appends known bundle coverages for upcoming days without an in-bounds `day_bundle` so
/// multi-day `view=summary` walks batch them in one round trip instead of stalling per day.
fn push_future_day_bundles(
    state: &State,
    summary_bounds: (i64, i64),
    estimate: &mut usize,
    keys: &mut Vec<(String, usize)>,
) {
    for (day, _) in state.days.iter().skip(state.day) {
        if *estimate >= FILES_PAGE {
            return;
        }
        let day_end = day.saturating_add(86_400);
        if *day >= day_end {
            continue;
        }
        let has_day_bundle = state.day_bundles.contains_key(day)
            && summary_bounds.0 <= *day
            && summary_bounds.1 >= day_end;
        if has_day_bundle {
            continue;
        }
        let mut hours = BTreeSet::new();
        for (&hour, _) in state.hour_bundles.range(*day..day_end) {
            hours.insert(hour);
        }
        for (&hour, _) in state.open_bundles.range(*day..day_end) {
            hours.insert(hour);
        }
        for (&quarter, _) in state.sub_bundles.range(*day..day_end) {
            hours.insert(quarter.saturating_sub(quarter.rem_euclid(3600)));
        }
        for hour in hours {
            if !(hour < state.to && hour.saturating_add(3600) > state.from.saturating_sub(3600))
                || state.skip_hours.contains_key(&hour)
            {
                continue;
            }
            let selected =
                if summary_bounds.0 <= hour && summary_bounds.1 >= hour.saturating_add(3600) {
                    state.hour_bundles.get(&hour)
                } else {
                    None
                }
                .or_else(|| {
                    (summary_bounds.0 <= hour)
                        .then(|| state.open_bundles.get(&hour))
                        .flatten()
                });
            if let Some(reference) = selected {
                keys.push((reference.key.clone(), COVERAGE_LIMIT));
                *estimate += 1;
            } else {
                for q_idx in 0..4u8 {
                    let q =
                        hour.saturating_add(i64::from(q_idx) * crate::ingest::bundle::QUARTER_S);
                    let q_end = q.saturating_add(crate::ingest::bundle::QUARTER_S);
                    if q >= summary_bounds.0
                        && q_end <= summary_bounds.1
                        && q >= state.from
                        && q_end <= state.to
                    {
                        if let Some(reference) = state.sub_bundles.get(&q) {
                            keys.push((reference.key.clone(), COVERAGE_LIMIT));
                            *estimate += 1;
                        }
                    }
                }
            }
            if *estimate >= FILES_PAGE {
                return;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub fn pinned_page_precise<R: Runtime>(
    store: &Store<'_, R>,
    from: i64,
    to: i64,
    summary: bool,
    include_summaries: bool,
    checkpoint: Option<&str>,
    root: Option<Head>,
    summary_bounds: (i64, i64),
) -> Result<Page, String> {
    pinned_page_precise_with_mode(
        store,
        from,
        to,
        summary,
        include_summaries,
        checkpoint,
        root,
        summary_bounds,
        CursorMode::Fos,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn pinned_page_precise_ephemeral<R: Runtime>(
    store: &Store<'_, R>,
    from: i64,
    to: i64,
    summary: bool,
    include_summaries: bool,
    checkpoint: Option<&str>,
    root: Option<Head>,
    summary_bounds: (i64, i64),
) -> Result<Page, String> {
    pinned_page_precise_with_mode(
        store,
        from,
        to,
        summary,
        include_summaries,
        checkpoint,
        root,
        summary_bounds,
        CursorMode::Ephemeral,
    )
}

#[allow(clippy::too_many_arguments)]
fn pinned_page_precise_with_mode<R: Runtime>(
    store: &Store<'_, R>,
    from: i64,
    to: i64,
    summary: bool,
    include_summaries: bool,
    checkpoint: Option<&str>,
    root: Option<Head>,
    summary_bounds: (i64, i64),
    mode: CursorMode,
) -> Result<Page, String> {
    pinned_page_precise_prefetched_with_mode(
        store,
        from,
        to,
        summary,
        include_summaries,
        checkpoint,
        root,
        summary_bounds,
        &mut Prefetched::new(),
        mode,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn pinned_page_precise_prefetched_with_mode<R: Runtime>(
    store: &Store<'_, R>,
    from: i64,
    to: i64,
    summary: bool,
    include_summaries: bool,
    checkpoint: Option<&str>,
    root: Option<Head>,
    summary_bounds: (i64, i64),
    prefetched: &mut Prefetched,
    mode: CursorMode,
) -> Result<Page, String> {
    let state = if let Some(token) = checkpoint {
        load(store, token, from, to, summary, summary_bounds)?
    } else {
        fresh(store, root, from, to, summary, summary_bounds)?
    };
    walk(
        store,
        state,
        include_summaries,
        summary_bounds,
        prefetched,
        3,
        mode,
    )
}

/// The walk state a cursor token names: a checkpoint key, an inline/cached ephemeral token, or
/// `{key}#{i}` for fork `i` of a forked listing's setup.
fn load<R: Runtime>(
    store: &Store<'_, R>,
    token: &str,
    from: i64,
    to: i64,
    summary: bool,
    summary_bounds: (i64, i64),
) -> Result<State, String> {
    let (key, fork) = match token.rsplit_once('#') {
        Some((key, index)) => (
            key,
            Some(
                index
                    .parse::<usize>()
                    .map_err(|_| "catalog_cursor_invalid")?,
            ),
        ),
        None => (token, None),
    };
    let fos_prefix = format!("{}processed/_catalog/", crate::ingest::scope(store.service));
    let body = load_cursor_bytes(
        store,
        key,
        &fos_prefix,
        STATE_LIMIT,
        "catalog_cursor_expired",
    )?;
    let state = match fork {
        None => serde_json::from_slice::<State>(&body).ok(),
        Some(index) => serde_json::from_slice::<Vec<State>>(&body)
            .ok()
            .and_then(|forks| forks.into_iter().nth(index)),
    }
    .ok_or("catalog_cursor_invalid")?;
    if state.version != VERSION
        || state.service != store.service.service_id
        || state.from != from
        || state.to != to
        || state.summary != summary
        || state.summary_bounds.unwrap_or((state.from, state.to)) != summary_bounds
    {
        return Err("catalog_cursor_invalid".into());
    }
    if state.created.saturating_add(SNAPSHOT_SECONDS) <= store.runtime.now() {
        return Err("catalog_cursor_expired".into());
    }
    Ok(state)
}

fn fresh<R: Runtime>(
    store: &Store<'_, R>,
    root: Option<Head>,
    from: i64,
    to: i64,
    summary: bool,
    summary_bounds: (i64, i64),
) -> Result<State, String> {
    fresh_with_watermark(store, root, from, to, summary, summary_bounds, None)
}

fn fresh_with_watermark<R: Runtime>(
    store: &Store<'_, R>,
    root: Option<Head>,
    from: i64,
    to: i64,
    summary: bool,
    summary_bounds: (i64, i64),
    watermark: Option<Option<&crate::admin::Record>>,
) -> Result<State, String> {
    let root = if let Some(root) = root {
        root
    } else if let Some(record) = watermark {
        head(record.map(|r| &r.value).unwrap_or(&Value::Null))?
    } else {
        let record = store.runtime.admin_get(WATERMARK_KEY)?;
        head(record.as_ref().map(|r| &r.value).unwrap_or(&Value::Null))?
    };
    let mut state = initial(
        root,
        store.service.service_id.clone(),
        from,
        to,
        summary,
        store.runtime.now(),
    );
    state.summary_bounds = Some(summary_bounds);
    Ok(state)
}

/// Starts walking `state` at its next day: the hours of `index` inside the range.
fn enter_day(
    state: &mut State,
    day: i64,
    index: Day,
    include_summaries: bool,
    summary_bounds: (i64, i64),
) {
    let (from, to) = (state.from, state.to);
    state.current_day = Some(day);
    state.day_hours.clear();
    state.day_hour_counts.clear();
    state.day_bundle = if (state.summary || include_summaries)
        && summary_bounds.0 <= day
        && summary_bounds.1 >= day.saturating_add(86_400)
    {
        state.day_bundles.get(&day).cloned()
    } else {
        None
    };
    state.day_bundle_ready = false;
    state.day_bundle_listed = false;
    let from_ms = from.saturating_mul(1000);
    let to_ms = to.saturating_mul(1000);
    let fully_compacted = index.is_fully_compacted();
    let mut empty_raw_hours = index.empty_raw_hours;
    if fully_compacted {
        empty_raw_hours.extend(index.hours.keys());
    }
    state.day_compacts = if !state.summary {
        index
            .day_compacts
            .into_iter()
            .filter(|file| {
                bounds(file).is_none_or(|(a, b)| a < to && b > from)
                    && day_compact_row_group_spans_ms(file).is_none_or(|spans| {
                        spans.iter().any(|&(lo, hi)| hi >= from_ms && lo < to_ms)
                    })
            })
            .map(|mut file| {
                trim_compact_metadata(&mut file);
                file
            })
            .collect()
    } else {
        Vec::new()
    };
    state.day_compact_committed_at = if !state.summary {
        index.day_compact_committed_at
    } else {
        BTreeMap::new()
    };
    state.day_compact_offset = 0;
    state.summary_counts = index.summary_counts;
    state.hours = index
        .hours
        .into_iter()
        .filter(|(hour, reference)| {
            *hour < to
                && hour.saturating_add(3600) > from.saturating_sub(3600)
                && state.skip_hours.get(hour) != Some(&reference.generation)
                && (state.summary
                    || !empty_raw_hours.contains(hour)
                    || (include_summaries
                        && state.day_bundle.is_none()
                        && state.summary_counts.get(hour).copied().unwrap_or(0) > 0))
        })
        .collect();
    state.empty_raw_hours = empty_raw_hours;
    state.hour = 0;
    state.current = state.hours.first().map(|(_, r)| r.clone());
    state.offset = 0;
    state.summary_offset = 0;
    state.retired.clear();
    state.seen.clear();
    state.summaries_seen.clear();
    state.visited_blocks.clear();
    state.summary_ready = false;
    state.covered_windows.clear();
}

struct WalkPrefetch<'a> {
    entries: &'a mut Prefetched,
    cached_days: &'a BTreeSet<String>,
}

fn walk<R: Runtime>(
    store: &Store<'_, R>,
    state: State,
    include_summaries: bool,
    summary_bounds: (i64, i64),
    prefetched: &mut Prefetched,
    reserve: u32,
    mode: CursorMode,
) -> Result<Page, String> {
    let cached_days = BTreeSet::new();
    walk_with_cached_days(
        store,
        state,
        include_summaries,
        summary_bounds,
        WalkPrefetch {
            entries: prefetched,
            cached_days: &cached_days,
        },
        reserve,
        mode,
    )
}

fn walk_with_cached_days<R: Runtime>(
    store: &Store<'_, R>,
    mut state: State,
    include_summaries: bool,
    summary_bounds: (i64, i64),
    prefetch: WalkPrefetch<'_>,
    reserve: u32,
    mode: CursorMode,
) -> Result<Page, String> {
    let WalkPrefetch {
        entries: prefetched,
        cached_days,
    } = prefetch;
    let (from, to, summary) = (state.from, state.to, state.summary);
    let mut files = Vec::new();
    let mut summaries = Vec::new();
    let mut completed_hours = BTreeMap::new();
    let mut clean_days = BTreeMap::new();
    let mut day_keys = BTreeMap::new();
    let mut stats = WalkStats::default();
    let mut stop_reason = StopReason::Done;
    let stop_for_admission = || {
        if store.vcpu_ms() >= super::VCPU_STOP_MS {
            StopReason::Vcpu
        } else {
            StopReason::Budget
        }
    };
    let affordable = |prefetched: &Prefetched, key: &str| {
        (already_sent(store, prefetched, key) || store.runtime.admin_remaining_calls() > reserve)
            && admitted(store)
    };
    while files.len() < FILES_PAGE && summaries.len() < FILES_PAGE {
        if !admitted(store) {
            stop_reason = stop_for_admission();
            break;
        }
        if state.day_compact_offset >= state.day_compacts.len()
            && !state.day_bundle_due()
            && state.hour >= state.hours.len()
        {
            let Some((day, key)) = state.days.get(state.day).cloned() else {
                break;
            };
            let (index, to_cache) = match prefetched.remove(&key) {
                Some(result) => {
                    let bytes = result?.ok_or_else(|| "catalog_object_not_visible".to_owned())?;
                    let index: Day = decode_object(store, &key, &bytes)?;
                    (index, (!cached_days.contains(&key)).then_some(bytes))
                }
                None => match load_cached_object(store, &key).and_then(|bytes| {
                    let index: Day = serde_json::from_slice(&bytes).ok()?;
                    validate_day(&index, &store.service.service_id).ok()?;
                    Some(index)
                }) {
                    Some(index) => (index, None),
                    None => {
                        if !affordable(prefetched, &key) {
                            stop_reason = if !admitted(store) {
                                stop_for_admission()
                            } else {
                                StopReason::Budget
                            };
                            break;
                        }
                        let bytes =
                            fetch(store, prefetched, &key, MANIFEST_LIMIT, reserve, || {
                                state.days[state.day + 1..]
                                    .iter()
                                    .map(|(_, k)| (k.clone(), MANIFEST_LIMIT))
                                    .collect()
                            })?;
                        let index: Day = decode_object(store, &key, &bytes)?;
                        (index, Some(bytes))
                    }
                },
            };
            validate_day(&index, &store.service.service_id)?;
            if let Some(bytes) = to_cache {
                store_cached_object(store, &key, &bytes);
            }
            enter_day(&mut state, day, index, include_summaries, summary_bounds);
            day_keys.insert(day, key.clone());
            state.day += 1;
            if state.hours.is_empty() && state.day_compacts.is_empty() {
                state.day_bundle = None;
                clean_days.insert(day, key);
                continue;
            }
        }
        while state.day_compact_offset < state.day_compacts.len() && files.len() < FILES_PAGE {
            let file = &state.day_compacts[state.day_compact_offset];
            state.day_compact_offset += 1;
            if state.seen.insert(file.key.clone()) {
                let mut value = entry(file, state.generation);
                value["committed_at"] = state
                    .day_compact_committed_at
                    .get(&file.key)
                    .cloned()
                    .into();
                files.push(value);
            }
        }
        if files.len() >= FILES_PAGE {
            break;
        }
        if !state.day_bundle_ready {
            if let Some(reference) = &state.day_bundle {
                let (bytes, from_cache) = match prefetched.remove(&reference.key) {
                    Some(result) => (
                        result?.ok_or_else(|| "catalog_object_not_visible".to_owned())?,
                        true,
                    ),
                    None => match load_cached_coverage(store, &reference.key) {
                        Some(cached) => (cached, true),
                        None => {
                            if !affordable(prefetched, &reference.key) {
                                stop_reason = if !admitted(store) {
                                    stop_for_admission()
                                } else {
                                    StopReason::Budget
                                };
                                break;
                            }
                            {
                                let bytes = fetch(
                                    store,
                                    prefetched,
                                    &reference.key,
                                    COVERAGE_LIMIT,
                                    reserve,
                                    || upcoming(&state, include_summaries, summary_bounds),
                                )?;
                                stats.day_bundle_gets = stats.day_bundle_gets.saturating_add(1);
                                (bytes, false)
                            }
                        }
                    },
                };
                let coverage = bundles::parse(&bytes)?;
                if !from_cache {
                    store_cached_coverage(store, &reference.key, &bytes);
                }
                state.day_hours = coverage.hours;
                state.day_hour_counts = coverage.hour_window_counts;
                if !state.day_bundle_listed {
                    let value = entry_with_summary_index(
                        &coverage.file,
                        state.generation,
                        coverage.summary_index.as_ref(),
                    );
                    if summary {
                        files.push(value);
                    } else {
                        summaries.push(value);
                    }
                }
            }
            state.day_bundle_ready = true;
        }
        if state.hour >= state.hours.len() {
            continue;
        }
        if files.len() >= FILES_PAGE || summaries.len() >= FILES_PAGE {
            break;
        }
        let hour = state.hours[state.hour].0;
        if (summary || include_summaries) && !state.summary_ready {
            state.covered_windows.clear();
            if can_fast_skip_day_hour(&state, include_summaries, hour) {
                state.summary_ready = true;
                state.current = None;
                stats.fast_skipped = stats.fast_skipped.saturating_add(1);
            } else {
                let day_covered = state.day_hours.contains_key(&hour);
                let mut is_open = false;
                let selected = state.day_hours.get(&hour).or_else(|| {
                    if summary_bounds.0 <= hour && summary_bounds.1 >= hour.saturating_add(3600) {
                        state.hour_bundles.get(&hour)
                    } else {
                        None
                    }
                    .or_else(|| {
                        if summary_bounds.0 <= hour {
                            is_open = true;
                            state.open_bundles.get(&hour)
                        } else {
                            None
                        }
                    })
                });
                let mut covered_by_hour_or_open = false;
                if let Some(reference) = selected {
                    let coverage = match prefetched.remove(&reference.key) {
                        Some(result) => {
                            let bytes =
                                result?.ok_or_else(|| "catalog_object_not_visible".to_owned())?;
                            stats.bundle_gets = stats.bundle_gets.saturating_add(1);
                            let coverage = bundles::parse(&bytes)?;
                            store_cached_coverage(store, &reference.key, &bytes);
                            coverage
                        }
                        None => match load_cached_coverage(store, &reference.key)
                            .and_then(|bytes| bundles::parse(&bytes).ok())
                        {
                            Some(coverage) => coverage,
                            None => {
                                if !affordable(prefetched, &reference.key) {
                                    stop_reason = if !admitted(store) {
                                        stop_for_admission()
                                    } else {
                                        StopReason::Budget
                                    };
                                    break;
                                }
                                let bytes = fetch(
                                    store,
                                    prefetched,
                                    &reference.key,
                                    COVERAGE_LIMIT,
                                    reserve,
                                    || upcoming(&state, include_summaries, summary_bounds),
                                )?;
                                stats.bundle_gets = stats.bundle_gets.saturating_add(1);
                                let coverage = bundles::parse(&bytes)?;
                                store_cached_coverage(store, &reference.key, &bytes);
                                coverage
                            }
                        },
                    };
                    let open_fits = !is_open
                        || if coverage.windows.is_empty() {
                            file_bounds(&coverage.file.key)
                                .is_some_and(|(_, end)| summary_bounds.1 >= end)
                        } else {
                            coverage
                                .windows
                                .iter()
                                .all(|k| file_bounds(k).is_some_and(|(_, end)| end <= to))
                        };
                    if open_fits {
                        covered_by_hour_or_open = true;
                        state.covered_windows = coverage.windows;
                        if !day_covered {
                            let value = entry_with_summary_index(
                                &coverage.file,
                                state.generation,
                                coverage.summary_index.as_ref(),
                            );
                            if summary {
                                files.push(value);
                            } else {
                                summaries.push(value);
                            }
                        }
                    }
                }
                let mut sub_stopped = false;
                if !day_covered && !covered_by_hour_or_open {
                    for q_idx in 0..4u8 {
                        if (state.sub_done & (1 << q_idx)) != 0 {
                            continue;
                        }
                        let q = hour
                            .saturating_add(i64::from(q_idx) * crate::ingest::bundle::QUARTER_S);
                        let q_end = q.saturating_add(crate::ingest::bundle::QUARTER_S);
                        let fits_range = q >= summary_bounds.0
                            && q_end <= summary_bounds.1
                            && q >= from
                            && q_end <= to;
                        let Some(reference) = fits_range
                            .then(|| state.sub_bundles.get(&q).cloned())
                            .flatten()
                        else {
                            state.sub_done |= 1 << q_idx;
                            continue;
                        };
                        if files.len() >= FILES_PAGE || summaries.len() >= FILES_PAGE {
                            sub_stopped = true;
                            break;
                        }
                        let coverage = match prefetched.remove(&reference.key) {
                            Some(result) => {
                                let bytes = result?
                                    .ok_or_else(|| "catalog_object_not_visible".to_owned())?;
                                stats.bundle_gets = stats.bundle_gets.saturating_add(1);
                                let coverage = bundles::parse(&bytes)?;
                                store_cached_coverage(store, &reference.key, &bytes);
                                coverage
                            }
                            None => match load_cached_coverage(store, &reference.key)
                                .and_then(|bytes| bundles::parse(&bytes).ok())
                            {
                                Some(coverage) => coverage,
                                None => {
                                    if !affordable(prefetched, &reference.key) {
                                        stop_reason = if !admitted(store) {
                                            stop_for_admission()
                                        } else {
                                            StopReason::Budget
                                        };
                                        sub_stopped = true;
                                        break;
                                    }
                                    let bytes = fetch(
                                        store,
                                        prefetched,
                                        &reference.key,
                                        COVERAGE_LIMIT,
                                        reserve,
                                        || upcoming(&state, include_summaries, summary_bounds),
                                    )?;
                                    stats.bundle_gets = stats.bundle_gets.saturating_add(1);
                                    let coverage = bundles::parse(&bytes)?;
                                    store_cached_coverage(store, &reference.key, &bytes);
                                    coverage
                                }
                            },
                        };
                        let sub_fits = !coverage.windows.is_empty()
                            && coverage
                                .windows
                                .iter()
                                .all(|k| file_bounds(k).is_some_and(|(a, b)| a >= q && b <= q_end));
                        if sub_fits {
                            state.covered_windows.extend(coverage.windows);
                            let value = entry_with_summary_index(
                                &coverage.file,
                                state.generation,
                                coverage.summary_index.as_ref(),
                            );
                            if summary {
                                files.push(value);
                            } else {
                                summaries.push(value);
                            }
                        }
                        state.sub_done |= 1 << q_idx;
                    }
                }
                if sub_stopped {
                    break;
                }
                state.summary_ready = true;
                if (summary || (include_summaries && state.empty_raw_hours.contains(&hour)))
                    && !state.covered_windows.is_empty()
                    && state.summary_counts.get(&hour).copied()
                        == Some(state.covered_windows.len() as u64)
                {
                    state.current = None;
                }
            }
            if files.len() >= FILES_PAGE || summaries.len() >= FILES_PAGE {
                break;
            }
        }
        let Some(reference) = state.current.clone() else {
            state.hour += 1;
            state.current = state.hours.get(state.hour).map(|(_, r)| r.clone());
            state.offset = 0;
            state.summary_offset = 0;
            state.retired.clear();
            state.seen.clear();
            state.summaries_seen.clear();
            state.visited_blocks.clear();
            state.summary_ready = false;
            state.sub_done = 0;
            state.covered_windows.clear();
            continue;
        };
        let (manifest, to_cache) = match prefetched.remove(&reference.key) {
            Some(result) => {
                let bytes = result?.ok_or_else(|| "catalog_object_not_visible".to_owned())?;
                stats.block_gets = stats.block_gets.saturating_add(1);
                let manifest: Block = decode_object(store, &reference.key, &bytes)?;
                (manifest, Some(bytes))
            }
            None => match load_cached_object(store, &reference.key).and_then(|bytes| {
                let manifest: Block = serde_json::from_slice(&bytes).ok()?;
                valid_block(
                    &manifest,
                    &state.service,
                    reference.generation,
                    state.generation,
                    hour,
                )
                .then_some(manifest)
            }) {
                Some(manifest) => (manifest, None),
                None => {
                    if !affordable(prefetched, &reference.key) {
                        stop_reason = if !admitted(store) {
                            stop_for_admission()
                        } else {
                            StopReason::Budget
                        };
                        break;
                    }
                    let bytes = fetch(
                        store,
                        prefetched,
                        &reference.key,
                        MANIFEST_LIMIT,
                        reserve,
                        || upcoming(&state, include_summaries, summary_bounds),
                    )?;
                    stats.block_gets = stats.block_gets.saturating_add(1);
                    let manifest: Block = decode_object(store, &reference.key, &bytes)?;
                    (manifest, Some(bytes))
                }
            },
        };
        if !valid_block(
            &manifest,
            &state.service,
            reference.generation,
            state.generation,
            hour,
        ) {
            return Err("catalog_manifest_invalid".into());
        }
        if let Some(bytes) = to_cache {
            store_cached_object(store, &reference.key, &bytes);
        }
        if !summary {
            state.retired.extend(manifest.replaces.iter().cloned());
        }
        let outputs = if summary {
            &manifest.summaries
        } else {
            &manifest.files
        };
        while state.offset < outputs.len() && files.len() < FILES_PAGE {
            let file = &outputs[state.offset];
            state.offset += 1;
            if included(file, hour, from, to)
                && (!summary || !state.covered_windows.contains(&file.key))
                && !state.retired.contains(&file.key)
                && state.seen.insert(file.key.clone())
            {
                let mut value = entry(file, state.generation);
                value["committed_at"] = manifest.committed_at.get(&file.key).cloned().into();
                files.push(value);
            }
        }
        if include_summaries && !summary {
            while state.summary_offset < manifest.summaries.len() && summaries.len() < FILES_PAGE {
                let file = &manifest.summaries[state.summary_offset];
                state.summary_offset += 1;
                if included(file, hour, from, to)
                    && !state.covered_windows.contains(&file.key)
                    && state.summaries_seen.insert(file.key.clone())
                {
                    let mut value = entry(file, state.generation);
                    value["committed_at"] = manifest.committed_at.get(&file.key).cloned().into();
                    summaries.push(value);
                }
            }
        } else {
            state.summary_offset = manifest.summaries.len();
        }
        if state.offset == outputs.len() && state.summary_offset == manifest.summaries.len() {
            state.visited_blocks.insert(reference.key.clone());
            state.current = manifest.previous;
            if state.current.is_none() {
                if let Some((done_hour, head_ref)) = state.hours.get(state.hour) {
                    completed_hours.insert(*done_hour, head_ref.generation);
                }
            }
            if state.current.as_ref().is_some_and(|parent| {
                parent.generation > reference.generation
                    || parent.key == reference.key
                    || state.visited_blocks.contains(&parent.key)
            }) {
                return Err("catalog_parent_invalid".into());
            }
            state.offset = 0;
            state.summary_offset = 0;
        }
        if state.seen.len()
            + state.retired.len()
            + state.summaries_seen.len()
            + state.visited_blocks.len()
            > IDENTITY_LIMIT
        {
            return Err("catalog_identity_admission".into());
        }
    }
    let complete = state.day >= state.days.len()
        && state.day_compact_offset >= state.day_compacts.len()
        && !state.day_bundle_due()
        && (state.hour >= state.hours.len()
            || (state.current.is_none() && state.hour + 1 >= state.hours.len()));
    let next = if complete {
        None
    } else {
        compact_state_for_cursor(&mut state);
        let body = serde_json::to_vec(&state).map_err(|e| e.to_string())?;
        if body.len() > STATE_LIMIT {
            return Err("catalog_cursor_admission".into());
        }
        let token = match mode {
            CursorMode::Ephemeral => save_ephemeral_cursor(store, "cursor-", body)?,
            CursorMode::Fos => {
                let digest = compute_common::crypto::sha256_hex(&body);
                let key = format!(
                    "{}processed/_catalog/cursor-{digest}.json",
                    crate::ingest::scope(store.service)
                );
                put_cursor_verified(store, &key, body)?;
                key
            }
        };
        Some(token)
    };
    let open_hour = state
        .current
        .as_ref()
        .and_then(|_| state.hours.get(state.hour).map(|(hour, _)| *hour));
    let open_day = if next.is_some()
        && (state.day_compact_offset < state.day_compacts.len()
            || state.day_bundle_due()
            || state.hour < state.hours.len()
            || state.current.is_some())
    {
        state.current_day
    } else {
        None
    };
    stats.stop = if complete {
        StopReason::Done
    } else if files.len() >= FILES_PAGE || summaries.len() >= FILES_PAGE {
        StopReason::Page
    } else {
        stop_reason
    };
    stats.files = files.len() as u32;
    Ok(Page {
        files,
        summaries,
        next,
        generation: state.generation,
        open_hour,
        open_day,
        completed_hours,
        clean_days,
        day_keys,
        stats,
    })
}

/// Most concurrent chains one forked listing splits into (day-level splitting).
pub const MAX_FORKS: usize = 16;
/// Most concurrent chains one hour-level forked listing splits into, keeping
/// typical 24h–7d cold listings within browser per-origin concurrency.
const MAX_HOUR_FORKS: usize = 8;
/// Fewest hours assigned to one hour-level fork. Ranges at or below this floor walk inline
/// instead of paying fork setup and parallel round-trip overhead.
// Cover a 24h window plus its two boundary-straddle hours inline before forking.
const MIN_HOURS_PER_FORK: usize = 26;
/// Fewest hours per fork for multi-hour unbundled/uncompacted `!summary` ranges whose known
/// summary count exceeds [`RAW_FORK_SUMMARY_FLOOR`], so multi-page block walks fan out across
/// [`MAX_HOUR_FORKS`].
const MIN_RAW_HOURS_PER_FORK: usize = 2;
/// Known summary count across multi-hour `!summary` raw-block walks above which we lower the
/// fork floor from [`MIN_HOURS_PER_FORK`] to [`MIN_RAW_HOURS_PER_FORK`]. Stays above 1-file/hour
/// 24h–48h ranges while forking multi-window gaps that exceed one 32-call Compute budget.
const RAW_FORK_SUMMARY_FLOOR: u64 = 128;
/// Fewest hours per fork for `view=summary`, where bundled hours take one coverage read each
/// and a 24h range fits comfortably in one `FILES_PAGE`.
const SUMMARY_MIN_HOURS_PER_FORK: usize = 48;
/// Most estimated FOS subrequests packed into one day-bundled summary shard. Compute enforces a
/// 32-call `BackendBudget` and `walk()` reserves 3 calls (29 usable, or 28 after an uncached
/// cursor GET); 26 keeps a full 24h day-bundled day (1 day_bundle + 24 hour_bundle coverages = 25)
/// in one shard while leaving headroom for a cursor read or late-window block check.
const MAX_BUNDLED_SHARD_CALLS: usize = 26;
/// Most day indexes a fork setup reads to split the range by hour; a longer range splits by day.
const FORK_DAY_INDEXES: usize = 12;
/// Ranges this short list in one page, so forking would only add a round trip.
const FORK_MIN_SECONDS: i64 = 2 * 3600;

/// The first page of a listing that may fork.
pub enum Start {
    Page(Page),
    /// Cursor tokens of independent chains that together list the range exactly once.
    Forks {
        tokens: Vec<String>,
        generation: u64,
    },
}

fn put_cursor_verified<R: Runtime>(
    store: &Store<'_, R>,
    key: &str,
    body: Vec<u8>,
) -> Result<String, String> {
    let spare = if store.within_wall() {
        store
            .runtime
            .admin_remaining_calls()
            .saturating_sub(1)
            .min(2)
    } else {
        0
    };
    let retry = Retry::new(spare, WALL_STOP);
    store.put_verified_retrying(key, body, Some(&retry))
}

/// Splits the walk of `[from, to)` into chains that never share an hour, so a client can page
/// them concurrently. Each chain is a whole-day or within-day run of hours of one pinned head;
/// every per-hour and per-day walk state starts fresh at an hour or day, so walking the chains
/// lists what one walk would. A range with one chain is walked here.
pub fn forked_page<R: Runtime>(
    store: &Store<'_, R>,
    from: i64,
    to: i64,
    summary: bool,
    include_summaries: bool,
    summary_bounds: (i64, i64),
) -> Result<Start, String> {
    forked_page_with_mode(
        store,
        from,
        to,
        summary,
        include_summaries,
        summary_bounds,
        CursorMode::Fos,
    )
}

pub fn forked_page_ephemeral<R: Runtime>(
    store: &Store<'_, R>,
    from: i64,
    to: i64,
    summary: bool,
    include_summaries: bool,
    summary_bounds: (i64, i64),
) -> Result<Start, String> {
    forked_page_with_mode(
        store,
        from,
        to,
        summary,
        include_summaries,
        summary_bounds,
        CursorMode::Ephemeral,
    )
}

struct RawLoad {
    raw_hours: usize,
    raw_summaries: u64,
    unbundled_hours: usize,
    unbundled_summaries: u64,
    oob_bundled_hours: usize,
    oob_bundled_summaries: u64,
    oob_bundled_reads: usize,
    bundled_non_empty_hours: usize,
    bundled_empty_no_day_bundle: usize,
}

fn hour_has_in_bounds_bundle(day: &State, summary_bounds: (i64, i64), hour: i64) -> bool {
    day.day_bundle.is_some()
        || (summary_bounds.0 <= hour
            && ((summary_bounds.1 >= hour.saturating_add(3600)
                && day.hour_bundles.contains_key(&hour))
                || day.open_bundles.contains_key(&hour)))
}

fn is_oob_bundled_empty_hour(
    day: &State,
    from: i64,
    to: i64,
    summary_bounds: (i64, i64),
    hour: i64,
) -> bool {
    if hour_has_in_bounds_bundle(day, summary_bounds, hour)
        || !day.hour_bundles.contains_key(&hour)
        || !day.empty_raw_hours.contains(&hour)
    {
        return false;
    }
    let on_leading_edge = (0..=1).contains(&summary_bounds.0.saturating_sub(from))
        && hour < summary_bounds.0
        && hour.saturating_add(3600) > from.saturating_sub(3600)
        && hour >= from.saturating_sub(2 * 3600);
    let on_trailing_edge = (0..=1).contains(&to.saturating_sub(summary_bounds.1))
        && hour < to
        && hour.saturating_add(3600) > summary_bounds.1;
    on_leading_edge || on_trailing_edge
}

/// Summarizes raw block-walk load in `!summary` day shards without fetching blocks.
fn raw_block_load(days: &[State], from: i64, to: i64, summary_bounds: (i64, i64)) -> RawLoad {
    let mut load = RawLoad {
        raw_hours: 0,
        raw_summaries: 0,
        unbundled_hours: 0,
        unbundled_summaries: 0,
        oob_bundled_hours: 0,
        oob_bundled_summaries: 0,
        oob_bundled_reads: 0,
        bundled_non_empty_hours: 0,
        bundled_empty_no_day_bundle: 0,
    };
    for day in days {
        let has_day_bundle = day.day_bundle.is_some();
        for (hour, _) in &day.hours {
            let has_bundle = hour_has_in_bounds_bundle(day, summary_bounds, *hour);
            if day.empty_raw_hours.contains(hour) && has_bundle {
                if !has_day_bundle {
                    load.bundled_empty_no_day_bundle += 1;
                }
                continue;
            }
            let count = day.summary_counts.get(hour).copied().unwrap_or(1).max(1);
            load.raw_hours += 1;
            load.raw_summaries = load.raw_summaries.saturating_add(count);
            if has_bundle {
                load.bundled_non_empty_hours += 1;
            } else if is_oob_bundled_empty_hour(day, from, to, summary_bounds, *hour) {
                load.oob_bundled_hours += 1;
                load.oob_bundled_summaries = load.oob_bundled_summaries.saturating_add(count);
                let mut reads = 1usize;
                for q_idx in 0..4u8 {
                    let q =
                        hour.saturating_add(i64::from(q_idx) * crate::ingest::bundle::QUARTER_S);
                    let q_end = q.saturating_add(crate::ingest::bundle::QUARTER_S);
                    if q >= summary_bounds.0
                        && q_end <= summary_bounds.1
                        && q >= from
                        && q_end <= to
                        && day.sub_bundles.contains_key(&q)
                    {
                        reads += 1;
                    }
                }
                load.oob_bundled_reads = load.oob_bundled_reads.saturating_add(reads);
            } else {
                load.unbundled_hours += 1;
                load.unbundled_summaries = load.unbundled_summaries.saturating_add(count);
            }
        }
    }
    load
}

fn cache_prefetched_blocks<R: Runtime>(
    store: &Store<'_, R>,
    heads: &[(i64, Reference)],
    head_generation: u64,
    prefetched: &mut Prefetched,
) {
    for (hour, head) in heads {
        if let Some(Ok(Some(bytes))) = prefetched.remove(&head.key) {
            if let Ok(manifest) = decode_object::<Block, R>(store, &head.key, &bytes) {
                if valid_block(
                    &manifest,
                    &store.service.service_id,
                    head.generation,
                    head_generation,
                    *hour,
                ) {
                    store_cached_object(store, &head.key, &bytes);
                }
            }
        }
    }
}

/// Probes head blocks so compacted single-block hours stay inline (zero wasted reads) while
/// multi-block chains fork proportionally.
fn probe_head_blocks<R: Runtime>(
    store: &Store<'_, R>,
    heads: &[(i64, Reference)],
    head_generation: u64,
    total: usize,
    prefetched: &mut Prefetched,
) -> Result<usize, String> {
    let mut loaded: Vec<(String, Vec<u8>, bool)> = Vec::with_capacity(heads.len());
    let mut multi_block_hours = 0usize;
    let mut exhausted = false;
    let mut stopped_at = heads.len();
    for (idx, (hour, head)) in heads.iter().enumerate() {
        let (bytes, from_cache) = match prefetched.remove(&head.key) {
            Some(result) => (
                result?.ok_or_else(|| "catalog_object_not_visible".to_owned())?,
                false,
            ),
            None => match load_cached_object(store, &head.key).and_then(|bytes| {
                let manifest: Block = serde_json::from_slice(&bytes).ok()?;
                valid_block(
                    &manifest,
                    &store.service.service_id,
                    head.generation,
                    head_generation,
                    *hour,
                )
                .then_some(bytes)
            }) {
                Some(bytes) => (bytes, true),
                None => {
                    if !admitted(store)
                        || !(already_sent(store, prefetched, &head.key)
                            || store.runtime.admin_remaining_calls() > 3)
                    {
                        exhausted = true;
                        stopped_at = idx;
                        break;
                    }
                    let bytes = fetch(store, prefetched, &head.key, MANIFEST_LIMIT, 3, || {
                        heads[idx + 1..]
                            .iter()
                            .map(|(_, r)| (r.key.clone(), MANIFEST_LIMIT))
                            .collect()
                    })?;
                    (bytes, false)
                }
            },
        };
        let manifest: Block = decode_object(store, &head.key, &bytes)?;
        if !valid_block(
            &manifest,
            &store.service.service_id,
            head.generation,
            head_generation,
            *hour,
        ) {
            return Err("catalog_manifest_invalid".into());
        }
        if manifest.previous.is_some() {
            multi_block_hours += 1;
        }
        loaded.push((head.key.clone(), bytes, from_cache));
        if multi_block_hours >= MAX_HOUR_FORKS {
            stopped_at = idx + 1;
            break;
        }
    }
    if exhausted || multi_block_hours >= 2 {
        for (key, bytes, from_cache) in loaded {
            if !from_cache {
                store_cached_object(store, &key, &bytes);
            }
        }
        cache_prefetched_blocks(store, &heads[stopped_at..], head_generation, prefetched);
        let min_hours = if exhausted {
            MIN_RAW_HOURS_PER_FORK
        } else {
            let want_forks = multi_block_hours.clamp(2, MAX_HOUR_FORKS);
            total.div_ceil(want_forks).max(MIN_RAW_HOURS_PER_FORK)
        };
        return Ok(min_hours);
    }
    for (key, bytes, from_cache) in loaded {
        if !from_cache {
            prefetched.insert(key, Ok(Some(bytes)));
        }
    }
    Ok(MIN_HOURS_PER_FORK)
}

/// Probes head blocks for `!summary && !include_summaries` ranges.
fn probe_raw_head_blocks<R: Runtime>(
    store: &Store<'_, R>,
    days: &[State],
    head_generation: u64,
    total: usize,
    prefetched: &mut Prefetched,
) -> Result<usize, String> {
    let heads: Vec<(i64, Reference)> = days
        .iter()
        .flat_map(|day| day.hours.iter().cloned())
        .collect();
    probe_head_blocks(store, &heads, head_generation, total, prefetched)
}

fn forked_page_with_mode<R: Runtime>(
    store: &Store<'_, R>,
    from: i64,
    to: i64,
    summary: bool,
    include_summaries: bool,
    summary_bounds: (i64, i64),
    mode: CursorMode,
) -> Result<Start, String> {
    let mut base = fresh(store, None, from, to, summary, summary_bounds)?;
    if to.saturating_sub(from) <= FORK_MIN_SECONDS {
        return walk(
            store,
            base,
            include_summaries,
            summary_bounds,
            &mut Prefetched::new(),
            3,
            mode,
        )
        .map(Start::Page);
    }
    let keep_from = day_start(from.saturating_sub(3600));
    let keep_to = to.saturating_add(86_400);
    base.hour_bundles
        .retain(|hour, _| *hour >= keep_from && *hour < keep_to);
    base.open_bundles
        .retain(|hour, _| *hour >= keep_from && *hour < keep_to);
    base.sub_bundles
        .retain(|quarter, _| *quarter >= keep_from && *quarter < keep_to);
    base.day_bundles
        .retain(|day, _| *day >= keep_from && *day < keep_to);
    let mut prefetched = Prefetched::new();
    let mut oob_heads = Vec::new();
    let mut shards = Vec::new();
    if base.days.len() > FORK_DAY_INDEXES {
        let size = base.days.len().div_ceil(MAX_FORKS);
        for days in base.days.chunks(size) {
            let (first, last) = (days[0].0, days[days.len() - 1].0.saturating_add(86_400));
            let mut shard = base.clone();
            shard.days = days.to_vec();
            shard
                .hour_bundles
                .retain(|hour, _| (first..last).contains(hour));
            shard
                .open_bundles
                .retain(|hour, _| (first..last).contains(hour));
            shard
                .sub_bundles
                .retain(|quarter, _| (first..last).contains(quarter));
            shard
                .day_bundles
                .retain(|day, _| (first..last).contains(day));
            shards.push(shard);
        }
    } else {
        let keys: Vec<(String, usize)> = base
            .days
            .iter()
            .map(|(_, key)| (key.clone(), MANIFEST_LIMIT))
            .collect();
        let mut days = Vec::new();
        let mut non_empty_days = Vec::new();
        let mut day_bytes = Vec::new();
        for (n, (day, key)) in base.days.iter().enumerate() {
            if !admitted(store) {
                return Err("backend_budget_exhausted".into());
            }
            let (bytes, index, from_cache) = match prefetched.remove(key) {
                Some(result) => {
                    let bytes = result?.ok_or_else(|| "catalog_object_not_visible".to_owned())?;
                    let index: Day = decode_object(store, key, &bytes)?;
                    (bytes, index, false)
                }
                None => match load_cached_object(store, key).and_then(|bytes| {
                    let index: Day = serde_json::from_slice(&bytes).ok()?;
                    validate_day(&index, &store.service.service_id).ok()?;
                    Some((bytes, index))
                }) {
                    Some((bytes, index)) => (bytes, index, true),
                    None => {
                        if !(already_sent(store, &prefetched, key)
                            || store.runtime.admin_remaining_calls() > 3)
                        {
                            return Err("backend_budget_exhausted".into());
                        }
                        let bytes = fetch(store, &mut prefetched, key, MANIFEST_LIMIT, 3, || {
                            keys[n + 1..].to_vec()
                        })?;
                        let index: Day = decode_object(store, key, &bytes)?;
                        (bytes, index, false)
                    }
                },
            };
            validate_day(&index, &store.service.service_id)?;
            if !from_cache {
                store_cached_object(store, key, &bytes);
            }
            let mut state = base.clone();
            state.days = Vec::new();
            state.day = 0;
            enter_day(&mut state, *day, index, include_summaries, summary_bounds);
            if !state.hours.is_empty() || !state.day_compacts.is_empty() {
                non_empty_days.push((*day, key.clone()));
                day_bytes.push((key.clone(), bytes));
                days.push(state);
            }
        }
        let total: usize = days.iter().map(|day| day.hours.len()).sum();
        let min_hours = if summary {
            SUMMARY_MIN_HOURS_PER_FORK
        } else {
            let load = raw_block_load(&days, from, to, summary_bounds);
            if !include_summaries {
                if load.raw_hours >= 2 && load.raw_summaries > RAW_FORK_SUMMARY_FLOOR {
                    if total <= MIN_HOURS_PER_FORK {
                        probe_raw_head_blocks(
                            store,
                            &days,
                            base.generation,
                            total,
                            &mut prefetched,
                        )?
                    } else {
                        MIN_RAW_HOURS_PER_FORK
                    }
                } else {
                    MIN_HOURS_PER_FORK
                }
            } else if load.unbundled_hours >= 2 && load.unbundled_summaries > FILES_PAGE as u64 {
                MIN_RAW_HOURS_PER_FORK
            } else if total <= MIN_HOURS_PER_FORK {
                let est_reads = load
                    .bundled_non_empty_hours
                    .saturating_mul(2)
                    .saturating_add(load.unbundled_hours)
                    .saturating_add(load.bundled_empty_no_day_bundle)
                    .saturating_add(load.oob_bundled_reads);
                let est_min = if est_reads > MAX_BUNDLED_SHARD_CALLS {
                    let want_forks = est_reads
                        .div_ceil(MAX_BUNDLED_SHARD_CALLS)
                        .clamp(2, MAX_HOUR_FORKS);
                    total.div_ceil(want_forks).max(MIN_RAW_HOURS_PER_FORK)
                } else {
                    MIN_HOURS_PER_FORK
                };
                let probe_unbundled =
                    load.unbundled_hours >= 2 && load.unbundled_summaries > RAW_FORK_SUMMARY_FLOOR;
                let probe_oob = load.oob_bundled_hours > 0
                    && load
                        .unbundled_summaries
                        .saturating_add(load.oob_bundled_summaries)
                        > RAW_FORK_SUMMARY_FLOOR;
                let probe_min = if probe_unbundled || probe_oob {
                    let heads: Vec<(i64, Reference)> = days
                        .iter()
                        .flat_map(|day| {
                            day.hours
                                .iter()
                                .filter(|(hour, _)| {
                                    let is_oob = is_oob_bundled_empty_hour(
                                        day,
                                        from,
                                        to,
                                        summary_bounds,
                                        *hour,
                                    );
                                    (probe_oob && is_oob)
                                        || (probe_unbundled
                                            && !is_oob
                                            && !hour_has_in_bounds_bundle(
                                                day,
                                                summary_bounds,
                                                *hour,
                                            ))
                                })
                                .cloned()
                        })
                        .collect();
                    let min =
                        probe_head_blocks(store, &heads, base.generation, total, &mut prefetched)?;
                    oob_heads = heads;
                    min
                } else {
                    MIN_HOURS_PER_FORK
                };
                est_min.min(probe_min)
            } else if load.unbundled_hours >= 2 && load.unbundled_summaries > RAW_FORK_SUMMARY_FLOOR
            {
                MIN_RAW_HOURS_PER_FORK
            } else {
                MIN_HOURS_PER_FORK
            }
        };
        if total <= min_hours {
            if days.len() <= 1 {
                let state = days.pop().unwrap_or(State {
                    days: Vec::new(),
                    ..base
                });
                return walk(
                    store,
                    state,
                    include_summaries,
                    summary_bounds,
                    &mut prefetched,
                    3,
                    mode,
                )
                .map(Start::Page);
            }
            let mut cached_days = BTreeSet::new();
            for (key, bytes) in day_bytes {
                cached_days.insert(key.clone());
                prefetched.insert(key, Ok(Some(bytes)));
            }
            let mut state = base;
            state.days = non_empty_days;
            return walk_with_cached_days(
                store,
                state,
                include_summaries,
                summary_bounds,
                WalkPrefetch {
                    entries: &mut prefetched,
                    cached_days: &cached_days,
                },
                3,
                mode,
            )
            .map(Start::Page);
        }
        let mut day_bytes_kept = Some(day_bytes);
        if summary {
            let non_fast_skip_hours =
                prefetch_day_bundle_fast_skip(store, &days, include_summaries, &mut prefetched);
            let mut bundled_shards = Vec::new();
            let mut current_bundled: Option<(State, BTreeSet<i64>, usize)> = None;
            let flush_bundled = |current: &mut Option<(State, BTreeSet<i64>, usize)>,
                                 out: &mut Vec<State>| {
                if let Some((mut shard, kept_days, _)) = current.take() {
                    shard.day_bundles.retain(|day, _| kept_days.contains(day));
                    shard
                        .hour_bundles
                        .retain(|hour, _| kept_days.contains(&day_start(*hour)));
                    shard
                        .open_bundles
                        .retain(|hour, _| kept_days.contains(&day_start(*hour)));
                    shard
                        .sub_bundles
                        .retain(|quarter, _| kept_days.contains(&day_start(*quarter)));
                    out.push(shard);
                }
            };
            let mut unbundled = base.clone();
            unbundled.days = Vec::new();
            unbundled.day = 0;
            unbundled.day_bundle = None;
            unbundled.day_bundle_ready = true;
            unbundled.day_bundle_listed = false;
            unbundled.day_bundles.clear();
            unbundled.day_hours.clear();
            unbundled.day_hour_counts.clear();
            unbundled.hour_bundles.clear();
            unbundled.open_bundles.clear();
            unbundled.sub_bundles.clear();
            unbundled.summary_counts.clear();
            unbundled.empty_raw_hours.clear();
            unbundled.skip_hours.clear();
            unbundled.hours.clear();
            for ((day_ts, day_key), (day, hour_reads)) in non_empty_days
                .into_iter()
                .zip(days.into_iter().zip(non_fast_skip_hours))
            {
                if day.day_bundle.is_some() {
                    let next_cost = 2 + hour_reads;
                    if let Some((shard, kept_days, cost)) = current_bundled.as_mut() {
                        if *cost + next_cost <= MAX_BUNDLED_SHARD_CALLS {
                            shard.days.push((day_ts, day_key));
                            kept_days.insert(day_ts);
                            *cost += next_cost;
                            continue;
                        }
                    }
                    flush_bundled(&mut current_bundled, &mut bundled_shards);
                    let first_cost = 1 + hour_reads;
                    current_bundled = Some((day, BTreeSet::from([day_ts]), first_cost));
                } else {
                    flush_bundled(&mut current_bundled, &mut bundled_shards);
                    unbundled.hours.extend(day.hours);
                    unbundled.hour_bundles.extend(day.hour_bundles);
                    unbundled.open_bundles.extend(day.open_bundles);
                    unbundled.sub_bundles.extend(day.sub_bundles);
                    unbundled.summary_counts.extend(day.summary_counts);
                    unbundled.empty_raw_hours.extend(day.empty_raw_hours);
                    unbundled.skip_hours.extend(day.skip_hours);
                }
            }
            flush_bundled(&mut current_bundled, &mut bundled_shards);
            let unbundled_hours = std::mem::take(&mut unbundled.hours);
            if !unbundled_hours.is_empty() {
                let max_forks = MAX_HOUR_FORKS.max(bundled_shards.len() + 1);
                let remaining_forks = max_forks.saturating_sub(bundled_shards.len()).max(1);
                let size = unbundled_hours
                    .len()
                    .div_ceil(remaining_forks)
                    .max(min_hours);
                let parts = unbundled_hours.len().div_ceil(size);
                let chunk = unbundled_hours.len().div_ceil(parts);
                for hours in unbundled_hours.chunks(chunk) {
                    let mut shard = unbundled.clone();
                    shard.hours = hours.to_vec();
                    shard.current = hours.first().map(|(_, r)| r.clone());
                    shard.current_day = hours.first().map(|(h, _)| day_start(*h));
                    let held: BTreeSet<i64> = hours.iter().map(|(h, _)| *h).collect();
                    shard.hour_bundles.retain(|hour, _| held.contains(hour));
                    shard.open_bundles.retain(|hour, _| held.contains(hour));
                    shard
                        .sub_bundles
                        .retain(|quarter, _| held.contains(&(quarter - quarter.rem_euclid(3600))));
                    shard.summary_counts.retain(|hour, _| held.contains(hour));
                    shard.empty_raw_hours.retain(|hour| held.contains(hour));
                    shard.skip_hours.retain(|hour, _| held.contains(hour));
                    shards.push(shard);
                }
            }
            shards.extend(bundled_shards);
            shards.sort_by_key(|shard| {
                shard
                    .hours
                    .first()
                    .map(|(h, _)| *h)
                    .or(shard.current_day)
                    .unwrap_or(i64::MAX)
            });
        } else {
            day_bytes_kept = None;
            let max_forks = MAX_HOUR_FORKS.max(days.len());
            let mut size = total.div_ceil(max_forks).max(min_hours);
            while days
                .iter()
                .map(|day| {
                    day.hours
                        .len()
                        .div_ceil(size)
                        .max(usize::from(!day.day_compacts.is_empty()))
                })
                .sum::<usize>()
                > max_forks
            {
                size += 1;
            }
            for mut day in days {
                let day_hours = std::mem::take(&mut day.hours);
                if day_hours.is_empty() {
                    day.current = None;
                    day.day_bundles.clear();
                    day.empty_raw_hours.clear();
                    shards.push(day);
                    continue;
                }
                let parts = day_hours.len().div_ceil(size);
                let chunk = day_hours.len().div_ceil(parts);
                for (n, hours) in day_hours.chunks(chunk).enumerate() {
                    let mut shard = day.clone();
                    shard.hours = hours.to_vec();
                    shard.current = hours.first().map(|(_, r)| r.clone());
                    shard.day_bundle_listed = n > 0;
                    if n > 0 {
                        shard.day_compacts.clear();
                        shard.day_compact_committed_at.clear();
                    }
                    let held = |hour: &i64| hours.iter().any(|(h, _)| h == hour);
                    shard.hour_bundles.retain(|hour, _| held(hour));
                    shard.open_bundles.retain(|hour, _| held(hour));
                    shard
                        .sub_bundles
                        .retain(|quarter, _| held(&(quarter - quarter.rem_euclid(3600))));
                    shard.summary_counts.retain(|hour, _| held(hour));
                    shard.empty_raw_hours.retain(|hour| held(hour));
                    shard.day_bundles.clear();
                    shards.push(shard);
                }
            }
        }
        if shards.len() <= 1 {
            let state = match shards.pop() {
                Some(state) => state,
                None => State {
                    days: Vec::new(),
                    ..base
                },
            };
            let mut cached_days = BTreeSet::new();
            if let Some(day_bytes) = day_bytes_kept {
                let needed_days: BTreeSet<&str> =
                    state.days.iter().map(|(_, k)| k.as_str()).collect();
                for (key, bytes) in day_bytes {
                    if needed_days.contains(key.as_str()) {
                        cached_days.insert(key.clone());
                        prefetched.insert(key, Ok(Some(bytes)));
                    }
                }
            }
            return walk_with_cached_days(
                store,
                state,
                include_summaries,
                summary_bounds,
                WalkPrefetch {
                    entries: &mut prefetched,
                    cached_days: &cached_days,
                },
                3,
                mode,
            )
            .map(Start::Page);
        }
        drop(day_bytes_kept);
    }
    if shards.len() <= 1 {
        let state = match shards.pop() {
            Some(state) => state,
            None => State {
                days: Vec::new(),
                ..base
            },
        };
        return walk(
            store,
            state,
            include_summaries,
            summary_bounds,
            &mut prefetched,
            3,
            mode,
        )
        .map(Start::Page);
    }
    cache_prefetched_blocks(store, &oob_heads, base.generation, &mut prefetched);
    let generation = base.generation;
    let tokens = match mode {
        CursorMode::Ephemeral => {
            let mut out = Vec::with_capacity(shards.len());
            for mut shard in shards {
                compact_state_for_cursor(&mut shard);
                let body = serde_json::to_vec(&shard).map_err(|e| e.to_string())?;
                if body.len() > STATE_LIMIT {
                    return Err("catalog_cursor_admission".into());
                }
                out.push(save_ephemeral_cursor(store, "cursor-", body)?);
            }
            out
        }
        CursorMode::Fos => {
            for shard in &mut shards {
                compact_state_for_cursor(shard);
            }
            let body = serde_json::to_vec(&shards).map_err(|e| e.to_string())?;
            if body.len() > STATE_LIMIT {
                return Err("catalog_cursor_admission".into());
            }
            let digest = compute_common::crypto::sha256_hex(&body);
            let key = format!(
                "{}processed/_catalog/forks-{digest}.json",
                crate::ingest::scope(store.service)
            );
            put_cursor_verified(store, &key, body)?;
            (0..shards.len()).map(|i| format!("{key}#{i}")).collect()
        }
    };
    Ok(Start::Forks { tokens, generation })
}

fn initial(root: Head, service: String, from: i64, to: i64, summary: bool, now: u64) -> State {
    let days = if root.version == VERSION {
        root.days
            .into_iter()
            .filter(|(day, _)| {
                *day >= day_start(from.saturating_sub(3600)) && *day <= day_start(to - 1)
            })
            .collect()
    } else {
        Vec::new()
    };
    State {
        version: VERSION,
        service,
        from,
        to,
        summary,
        generation: root.generation,
        created: now,
        days,
        hour_bundles: root.hour_bundles,
        open_bundles: root.open_bundles,
        sub_bundles: root.sub_bundles,
        day_bundles: root.day_bundles,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        admin::{FosRequest, FosResponse, Record, Service},
        ingest::bundle::open_bundle_key,
        setup::SetupStores,
    };
    use std::{cell::RefCell, time::Instant};

    const BASE: i64 = 1_800_000_000; // 2027-01-15T08:00:00Z

    struct MockRt {
        now: u64,
        kv: RefCell<BTreeMap<String, Value>>,
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
    }

    impl SetupStores for MockRt {
        fn config_present(&self, _: &str) -> Result<bool, String> {
            Ok(true)
        }
        fn secret_present(&self, _: &str) -> Result<bool, String> {
            Ok(true)
        }
        fn state_linked(&self) -> Result<bool, String> {
            Ok(true)
        }
    }

    impl Runtime for MockRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(Some("tok".into()))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            self.now
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn versions(&self) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn compute_service_id(&self) -> Option<String> {
            None
        }
        fn compute_service_version(&self) -> Option<String> {
            None
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            Ok(self.kv.borrow().get(key).map(|v| Record {
                generation: "1".into(),
                value: v.clone(),
            }))
        }
        fn admin_get_fresh(&self, key: &str, _: &str) -> Result<Option<Record>, String> {
            self.admin_get(key)
        }
        fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
            Ok(true)
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            let key = request.key.trim_start_matches('/');
            match request.method {
                "GET" => match self.objects.borrow().get(key) {
                    Some(body) => Ok(FosResponse {
                        status: 200,
                        body: body.clone(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                    None => Ok(FosResponse {
                        status: 404,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                },
                "PUT" => {
                    self.objects
                        .borrow_mut()
                        .insert(key.to_owned(), request.body.to_vec());
                    Ok(FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    })
                }
                other => Err(format!("unexpected fos method: {other}")),
            }
        }
        fn admin_fos_etag(
            &self,
            request: FosRequest<'_>,
        ) -> Result<(FosResponse, Option<String>), String> {
            use md5::{Digest, Md5};
            let etag = (request.method == "PUT").then(|| hex::encode(Md5::digest(&request.body)));
            let resp = self.admin_fos(request)?;
            Ok((resp, etag))
        }
    }

    fn test_service() -> Service {
        serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null
        }))
        .unwrap()
    }

    /// Seeds one open hour (BASE..BASE+3600) with 28 two-minute summary windows (08:00..08:56)
    /// and a matching `open_bundle=` covering all 28 windows.
    fn seed_open_hour() -> (MockRt, Service, String, Vec<String>) {
        let rt = MockRt {
            now: (BASE + 55 * 60 + 6) as u64,
            kv: RefCell::new(BTreeMap::new()),
            objects: RefCell::new(BTreeMap::new()),
        };
        let svc = test_service();
        let mut windows = Vec::new();
        let mut summaries = Vec::new();
        for i in 0..28 {
            let start = BASE + i * 120;
            let end = start + 120;
            let key = format!(
                "processed/summary/request/year=2027/month=01/day=15/hour=08/summary={start}-{end}-0.parquet"
            );
            summaries.push(Output {
                key: key.clone(),
                bytes: 100,
                rows: 10,
                md5: format!("m{i}"),
                metadata: None,
                footer_len: None,
            });
            windows.push(key);
        }
        let end_ms = (BASE + 28 * 120) * 1000;
        let open_key = open_bundle_key("processed/summary_bundle/request/", BASE, end_ms, &windows);
        let coverage_key = "processed/_catalog/open-coverage.json".to_owned();
        let coverage = bundles::Coverage {
            file: Output {
                key: open_key.clone(),
                bytes: 2800,
                rows: 280,
                md5: "openmd5".into(),
                metadata: None,
                footer_len: None,
            },
            start: BASE,
            end: BASE + 28 * 120,
            windows: windows.iter().cloned().collect(),
            hours: BTreeMap::new(),
            hour_window_counts: BTreeMap::new(),
            built_generation: 1,
            summary_index: None,
        };
        let block_key = "processed/_catalog/block-1.json".to_owned();
        let block = Block {
            version: VERSION,
            service_id: svc.service_id.clone(),
            generation: 1,
            hour: BASE,
            previous: None,
            files: Vec::new(),
            summaries,
            replaces: Vec::new(),
            committed_at: BTreeMap::new(),
        };
        let day = day_start(BASE);
        let day_key = "processed/_catalog/day-1.json".to_owned();
        let day_index = Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            hours: BTreeMap::from([(
                BASE,
                Reference {
                    key: block_key.clone(),
                    generation: 1,
                },
            )]),
            summary_counts: BTreeMap::from([(BASE, windows.len() as u64)]),
            ..Default::default()
        };
        let head = Head {
            version: VERSION,
            generation: 1,
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, day_key.clone())]),
            open_bundles: BTreeMap::from([(
                BASE,
                Reference {
                    key: coverage_key.clone(),
                    generation: 1,
                },
            )]),
            ..Default::default()
        };
        rt.objects
            .borrow_mut()
            .insert(coverage_key, serde_json::to_vec(&coverage).unwrap());
        rt.objects
            .borrow_mut()
            .insert(block_key, serde_json::to_vec(&block).unwrap());
        rt.objects
            .borrow_mut()
            .insert(day_key, serde_json::to_vec(&day_index).unwrap());
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), json!({ "catalog": head }));
        (rt, svc, open_key, windows)
    }

    #[test]
    fn open_bundle_fits_when_to_is_inside_latest_window() {
        let (rt, svc, open_key, _) = seed_open_hour();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        // Live query at 08:55:06Z, inside the last 2-minute window [08:54:00, 08:56:00).
        // `open_bundle` covers [08:00:00, 08:56:00), which extends past `to`, so it is rejected
        // in favor of windows (matching api.rs `open_end <= to`).
        let from = BASE;
        let to = BASE + 55 * 60 + 6;
        let page =
            pinned_page_precise(&store, from, to, true, false, None, None, (from, to)).unwrap();
        let keys: Vec<&str> = page
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(keys.len(), 28);
        assert!(keys.iter().all(|k| !k.contains("open_bundle=")));
        assert!(page.next.is_none());

        // Once `to` reaches the end of the last folded window (08:56:00Z), `open_bundle` fits.
        let to_end = BASE + 56 * 60;
        let page = pinned_page_precise(
            &store,
            from,
            to_end,
            true,
            false,
            None,
            None,
            (from, to_end),
        )
        .unwrap();
        let keys: Vec<&str> = page
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(keys, vec![open_key.as_str()]);
        assert!(page.next.is_none());
    }

    #[test]
    fn open_bundle_matches_included_for_fractional_to() {
        let (rt, svc, open_key, windows) = seed_open_hour();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        // Fractional `to` = 08:54:00.500Z: api.rs sets summary_bounds.1 = 08:54:00, to = 08:54:01.
        // Because window [08:54:00, 08:56:00) ends past `to`, `open_bundle` is rejected so the
        // straddling window is not over-included.
        let last_start = BASE + 54 * 60;
        let page = pinned_page_precise(
            &store,
            BASE,
            last_start + 1,
            true,
            false,
            None,
            None,
            (BASE, last_start),
        )
        .unwrap();
        let keys: Vec<&str> = page
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(keys.len(), 28);
        assert!(keys.iter().all(|k| !k.contains("open_bundle=")));

        // When `to` covers the full end (08:56:00Z), `open_bundle` is accepted.
        let last_end = last_start + 120;
        let page = pinned_page_precise(
            &store,
            BASE,
            last_end,
            true,
            false,
            None,
            None,
            (BASE, last_end),
        )
        .unwrap();
        let keys: Vec<&str> = page
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(keys, vec![open_key.as_str()]);

        // Fractional `to` = 08:53:59.500Z: api.rs sets summary_bounds.1 = 08:53:59, to = 08:54:00.
        // `included()` excludes [08:54:00, 08:56:00), so open_bundle must be rejected.
        let page = pinned_page_precise(
            &store,
            BASE,
            last_start,
            true,
            false,
            None,
            None,
            (BASE, last_start - 1),
        )
        .unwrap();
        let keys: Vec<&str> = page
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(keys.len(), 27);
        assert!(keys.iter().all(|k| !k.contains("open_bundle=")));
        assert!(!keys.contains(&windows[27].as_str()));
    }

    #[test]
    fn open_bundle_rejected_for_historical_sub_hour_range() {
        let (rt, svc, _, windows) = seed_open_hour();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        // Sub-hour historical query ending at 08:30:00Z (15 windows before 08:30).
        let from = BASE;
        let to = BASE + 30 * 60;
        let page =
            pinned_page_precise(&store, from, to, true, false, None, None, (from, to)).unwrap();
        let keys: Vec<&str> = page
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(keys.len(), 15);
        assert!(keys.iter().all(|k| !k.contains("open_bundle=")));
        assert!(keys
            .iter()
            .all(|k| file_bounds(k).is_some_and(|(s, _)| s < to)));

        // Exact boundary at last_window.start (08:54:00Z): excludes window 27.
        let to_boundary = BASE + 54 * 60;
        let page = pinned_page_precise(
            &store,
            from,
            to_boundary,
            true,
            false,
            None,
            None,
            (from, to_boundary),
        )
        .unwrap();
        let keys: Vec<&str> = page
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(keys.len(), 27);
        assert!(keys.iter().all(|k| !k.contains("open_bundle=")));
        assert!(!keys.contains(&windows[27].as_str()));
    }

    #[test]
    fn rt_e1a_open_and_hour_bundle_not_duplicated_at_files_page_boundary() {
        use crate::ingest::bundle::hour_bundle_key;

        // Case 1 & 2: Hour 0 has FILES_PAGE - 1 (499) unbundled summary files; Hour 1 has 10
        // windows covered by an `open_bundle`. Test both with `summary_counts` matching 10 (fast
        // skip) and without `summary_counts` fast-skip (forces Page 2 to resume Hour 1!).
        for with_fast_skip in [false, true] {
            let hour0 = BASE;
            let hour1 = BASE + 3600;
            let rt = MockRt {
                now: (hour1 + 25 * 60) as u64,
                kv: RefCell::new(BTreeMap::new()),
                objects: RefCell::new(BTreeMap::new()),
            };
            let svc = test_service();

            let mut h0_summaries = Vec::with_capacity(FILES_PAGE - 1);
            for i in 0..(FILES_PAGE - 1) {
                let start = hour0 + (i as i64) * 2;
                let end = start + 2;
                let key = format!(
                    "processed/summary/request/year=2027/month=01/day=15/hour=08/summary={start}-{end}-{i}.parquet"
                );
                h0_summaries.push(Output {
                    key,
                    bytes: 100,
                    rows: 1,
                    md5: format!("h0m{i}"),
                    metadata: None,
                    footer_len: None,
                });
            }
            let h0_block_key = "processed/_catalog/block-h0.json".to_owned();
            let h0_block = Block {
                version: VERSION,
                service_id: svc.service_id.clone(),
                generation: 1,
                hour: hour0,
                previous: None,
                files: Vec::new(),
                summaries: h0_summaries,
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            };

            let mut h1_windows = Vec::new();
            let mut h1_summaries = Vec::new();
            for i in 0..10 {
                let start = hour1 + i * 120;
                let end = start + 120;
                let key = format!(
                    "processed/summary/request/year=2027/month=01/day=15/hour=09/summary={start}-{end}-0.parquet"
                );
                h1_summaries.push(Output {
                    key: key.clone(),
                    bytes: 100,
                    rows: 10,
                    md5: format!("h1m{i}"),
                    metadata: None,
                    footer_len: None,
                });
                h1_windows.push(key);
            }
            let end_ms = (hour1 + 10 * 120) * 1000;
            let open_key = open_bundle_key(
                "processed/summary_bundle/request/",
                hour1,
                end_ms,
                &h1_windows,
            );
            let coverage_key = "processed/_catalog/open-coverage-h1.json".to_owned();
            let coverage = bundles::Coverage {
                file: Output {
                    key: open_key.clone(),
                    bytes: 1000,
                    rows: 100,
                    md5: "openmd5h1".into(),
                    metadata: None,
                    footer_len: None,
                },
                start: hour1,
                end: hour1 + 10 * 120,
                windows: h1_windows.iter().cloned().collect(),
                hours: BTreeMap::new(),
                hour_window_counts: BTreeMap::new(),
                built_generation: 1,
                summary_index: None,
            };
            let h1_block_key = "processed/_catalog/block-h1.json".to_owned();
            let h1_block = Block {
                version: VERSION,
                service_id: svc.service_id.clone(),
                generation: 1,
                hour: hour1,
                previous: None,
                files: Vec::new(),
                summaries: h1_summaries,
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            };

            let day = day_start(hour0);
            let day_key = "processed/_catalog/day-e1a.json".to_owned();
            let mut summary_counts = BTreeMap::from([(hour0, (FILES_PAGE - 1) as u64)]);
            if with_fast_skip {
                summary_counts.insert(hour1, 10);
            }
            let day_index = Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours: BTreeMap::from([
                    (
                        hour0,
                        Reference {
                            key: h0_block_key.clone(),
                            generation: 1,
                        },
                    ),
                    (
                        hour1,
                        Reference {
                            key: h1_block_key.clone(),
                            generation: 1,
                        },
                    ),
                ]),
                summary_counts,
                ..Default::default()
            };
            let head = Head {
                version: VERSION,
                generation: 1,
                recent: vec![super::super::Event {
                    cursor: "1".into(),
                    generation: 1,
                    committed_at: None,
                    manifest: None,
                }],
                days: BTreeMap::from([(day, day_key.clone())]),
                open_bundles: BTreeMap::from([(
                    hour1,
                    Reference {
                        key: coverage_key.clone(),
                        generation: 1,
                    },
                )]),
                ..Default::default()
            };
            rt.objects
                .borrow_mut()
                .insert(coverage_key, serde_json::to_vec(&coverage).unwrap());
            rt.objects
                .borrow_mut()
                .insert(h0_block_key, serde_json::to_vec(&h0_block).unwrap());
            rt.objects
                .borrow_mut()
                .insert(h1_block_key, serde_json::to_vec(&h1_block).unwrap());
            rt.objects
                .borrow_mut()
                .insert(day_key, serde_json::to_vec(&day_index).unwrap());
            rt.kv
                .borrow_mut()
                .insert(WATERMARK_KEY.into(), json!({ "catalog": head }));

            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let from = hour0;
            let to = hour1 + 25 * 60;
            let mut checkpoint: Option<String> = None;
            let mut pages = 0usize;
            let mut all_keys = Vec::new();
            loop {
                let page = pinned_page_precise(
                    &store,
                    from,
                    to,
                    true,
                    false,
                    checkpoint.as_deref(),
                    None,
                    (from, to),
                )
                .unwrap();
                pages += 1;
                all_keys.extend(
                    page.files
                        .iter()
                        .map(|f| f["key"].as_str().unwrap().to_owned()),
                );
                checkpoint = page.next;
                if checkpoint.is_none() {
                    break;
                }
                assert!(pages < 10, "pagination loop did not terminate");
            }
            let open_occurrences = all_keys.iter().filter(|k| *k == &open_key).count();
            assert_eq!(
                open_occurrences, 1,
                "(with_fast_skip={with_fast_skip}): open_bundle emitted {open_occurrences} times (expected 1)"
            );
            assert_eq!(
                all_keys.len(),
                FILES_PAGE,
                "(with_fast_skip={with_fast_skip}): expected exactly {FILES_PAGE} files, got {}",
                all_keys.len()
            );
            if !with_fast_skip {
                assert_eq!(
                    pages, 2,
                    "(no fast-skip): expected 2 pages to exercise checkpoint resume"
                );
            } else {
                assert_eq!(
                    pages, 1,
                    "(fast-skip): covered last hour should complete on page 1 without redundant cursor"
                );
            }
        }

        {
            let hour0 = BASE;
            let hour1 = BASE + 3600;
            let hour2 = BASE + 7200;
            let rt = MockRt {
                now: (hour2 + 600) as u64,
                kv: RefCell::new(BTreeMap::new()),
                objects: RefCell::new(BTreeMap::new()),
            };
            let svc = test_service();
            let h0_summaries: Vec<Output> = (0..(FILES_PAGE - 1))
                .map(|i| {
                    let start = hour0 + (i as i64) * 2;
                    let end = start + 2;
                    Output {
                        key: format!(
                            "processed/summary/request/year=2027/month=01/day=15/hour=08/summary={start}-{end}-{i}.parquet"
                        ),
                        bytes: 100,
                        rows: 1,
                        md5: format!("hb0m{i}"),
                        metadata: None,
                        footer_len: None,
                    }
                })
                .collect();
            let h1_windows: Vec<String> = (0..10)
                .map(|i| {
                    let start = hour1 + i * 120;
                    let end = start + 120;
                    format!(
                        "processed/summary/request/year=2027/month=01/day=15/hour=09/summary={start}-{end}-0.parquet"
                    )
                })
                .collect();
            let h1_summaries: Vec<Output> = h1_windows
                .iter()
                .enumerate()
                .map(|(i, k)| Output {
                    key: k.clone(),
                    bytes: 100,
                    rows: 10,
                    md5: format!("hb1m{i}"),
                    metadata: None,
                    footer_len: None,
                })
                .collect();
            let h2_key = format!(
                "processed/summary/request/year=2027/month=01/day=15/hour=10/summary={hour2}-{}-0.parquet",
                hour2 + 120
            );
            let h2_block = Block {
                version: VERSION,
                service_id: svc.service_id.clone(),
                generation: 1,
                hour: hour2,
                previous: None,
                files: Vec::new(),
                summaries: vec![Output {
                    key: h2_key.clone(),
                    bytes: 100,
                    rows: 10,
                    md5: "hb2m0".into(),
                    metadata: None,
                    footer_len: None,
                }],
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            };
            let hour_bundle =
                hour_bundle_key("processed/summary_bundle/request/", hour1, &h1_windows);
            let coverage_key = "processed/_catalog/hour-coverage-h1.json".to_owned();
            let coverage = bundles::Coverage {
                file: Output {
                    key: hour_bundle.clone(),
                    bytes: 1000,
                    rows: 100,
                    md5: "hourmd5h1".into(),
                    metadata: None,
                    footer_len: None,
                },
                start: hour1,
                end: hour1 + 3600,
                windows: h1_windows.iter().cloned().collect(),
                hours: BTreeMap::new(),
                hour_window_counts: BTreeMap::new(),
                built_generation: 1,
                summary_index: None,
            };
            let day = day_start(hour0);
            let day_key = "processed/_catalog/day-e1a-hb.json".to_owned();
            let day_index = Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours: BTreeMap::from([
                    (
                        hour0,
                        Reference {
                            key: "processed/_catalog/hb-block-h0.json".into(),
                            generation: 1,
                        },
                    ),
                    (
                        hour1,
                        Reference {
                            key: "processed/_catalog/hb-block-h1.json".into(),
                            generation: 1,
                        },
                    ),
                    (
                        hour2,
                        Reference {
                            key: "processed/_catalog/hb-block-h2.json".into(),
                            generation: 1,
                        },
                    ),
                ]),
                summary_counts: BTreeMap::from([
                    (hour0, (FILES_PAGE - 1) as u64),
                    (hour1, 10),
                    (hour2, 1),
                ]),
                ..Default::default()
            };
            let head = Head {
                version: VERSION,
                generation: 1,
                recent: vec![super::super::Event {
                    cursor: "1".into(),
                    generation: 1,
                    committed_at: None,
                    manifest: None,
                }],
                days: BTreeMap::from([(day, day_key.clone())]),
                hour_bundles: BTreeMap::from([(
                    hour1,
                    Reference {
                        key: coverage_key.clone(),
                        generation: 1,
                    },
                )]),
                ..Default::default()
            };
            rt.objects
                .borrow_mut()
                .insert(coverage_key, serde_json::to_vec(&coverage).unwrap());
            rt.objects.borrow_mut().insert(
                "processed/_catalog/hb-block-h0.json".into(),
                serde_json::to_vec(&Block {
                    version: VERSION,
                    service_id: svc.service_id.clone(),
                    generation: 1,
                    hour: hour0,
                    previous: None,
                    files: Vec::new(),
                    summaries: h0_summaries,
                    replaces: Vec::new(),
                    committed_at: BTreeMap::new(),
                })
                .unwrap(),
            );
            rt.objects.borrow_mut().insert(
                "processed/_catalog/hb-block-h1.json".into(),
                serde_json::to_vec(&Block {
                    version: VERSION,
                    service_id: svc.service_id.clone(),
                    generation: 1,
                    hour: hour1,
                    previous: None,
                    files: Vec::new(),
                    summaries: h1_summaries,
                    replaces: Vec::new(),
                    committed_at: BTreeMap::new(),
                })
                .unwrap(),
            );
            rt.objects.borrow_mut().insert(
                "processed/_catalog/hb-block-h2.json".into(),
                serde_json::to_vec(&h2_block).unwrap(),
            );
            rt.objects
                .borrow_mut()
                .insert(day_key, serde_json::to_vec(&day_index).unwrap());
            rt.kv
                .borrow_mut()
                .insert(WATERMARK_KEY.into(), json!({ "catalog": head }));

            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let from = hour0;
            let to = hour2 + 600;
            let mut checkpoint: Option<String> = None;
            let mut pages = 0usize;
            let mut all_keys = Vec::new();
            loop {
                let page = pinned_page_precise(
                    &store,
                    from,
                    to,
                    true,
                    false,
                    checkpoint.as_deref(),
                    None,
                    (from, to),
                )
                .unwrap();
                pages += 1;
                all_keys.extend(
                    page.files
                        .iter()
                        .map(|f| f["key"].as_str().unwrap().to_owned()),
                );
                checkpoint = page.next;
                if checkpoint.is_none() {
                    break;
                }
                assert!(pages < 10);
            }
            let hb_occurrences = all_keys.iter().filter(|k| *k == &hour_bundle).count();
            assert_eq!(
                hb_occurrences, 1,
                "(hour_bundle): emitted {hb_occurrences} times (expected 1)"
            );
            assert_eq!(pages, 2);
            assert_eq!(all_keys.len(), FILES_PAGE + 1);
            assert!(all_keys.contains(&h2_key));
        }
    }

    #[test]
    fn two_node_equal_gen_block_cycle_terminates_with_error() {
        use std::cell::Cell;

        struct BoundedRt {
            inner: MockRt,
            remaining: Cell<u32>,
            gets: Cell<u32>,
        }
        impl SetupStores for BoundedRt {
            fn config_present(&self, n: &str) -> Result<bool, String> {
                self.inner.config_present(n)
            }
            fn secret_present(&self, n: &str) -> Result<bool, String> {
                self.inner.secret_present(n)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for BoundedRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.inner.config(k)
            }
            fn secret(&self, k: &str) -> Result<Option<String>, String> {
                self.inner.secret(k)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, l: bool) -> Result<Value, String> {
                self.inner.checks(l)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_get_fresh(&self, key: &str, token: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get_fresh(key, token)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.inner.admin_cas(k, g, v)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                if request.method == "GET" {
                    self.gets.set(self.gets.get() + 1);
                }
                self.inner.admin_fos(request)
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                self.inner.admin_fos_etag(request)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
        }

        let svc = test_service();
        let hour = BASE;
        let day = day_start(hour);
        let key_a = "processed/_catalog/block-cycle-a.json".to_owned();
        let key_b = "processed/_catalog/block-cycle-b.json".to_owned();
        let day_key = "processed/_catalog/day-cycle.json".to_owned();

        // 2-node equal-generation cycle: A (gen 5) -> B (gen 5) -> A (gen 5)
        let block_a = Block {
            version: VERSION,
            service_id: svc.service_id.clone(),
            generation: 5,
            hour,
            previous: Some(Reference {
                key: key_b.clone(),
                generation: 5,
            }),
            files: vec![],
            summaries: vec![],
            replaces: vec![],
            committed_at: BTreeMap::new(),
        };
        let block_b = Block {
            version: VERSION,
            service_id: svc.service_id.clone(),
            generation: 5,
            hour,
            previous: Some(Reference {
                key: key_a.clone(),
                generation: 5,
            }),
            files: vec![],
            summaries: vec![],
            replaces: vec![],
            committed_at: BTreeMap::new(),
        };
        let day_index = Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            hours: BTreeMap::from([(
                hour,
                Reference {
                    key: key_a.clone(),
                    generation: 5,
                },
            )]),
            ..Default::default()
        };
        let head = Head {
            version: VERSION,
            generation: 5,
            recent: vec![super::super::Event {
                cursor: "5".into(),
                generation: 5,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, day_key.clone())]),
            ..Default::default()
        };

        let inner = MockRt {
            now: (BASE + 3600) as u64,
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                json!({ "catalog": head }),
            )])),
            objects: RefCell::new(BTreeMap::from([
                (day_key, serde_json::to_vec(&day_index).unwrap()),
                (key_a, serde_json::to_vec(&block_a).unwrap()),
                (key_b, serde_json::to_vec(&block_b).unwrap()),
            ])),
        };
        let rt = BoundedRt {
            inner,
            remaining: Cell::new(24),
            gets: Cell::new(0),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };

        let res = page(&store, hour, hour + 3600, false, false, None);
        assert_eq!(
            res.err().as_deref(),
            Some("catalog_parent_invalid"),
            "m2: 2-node equal-generation Block cycle A <-> B must terminate cleanly with catalog_parent_invalid (gets={})",
            rt.gets.get()
        );
        assert!(
            rt.gets.get() <= 4,
            "m2: cycle must terminate immediately after visiting A and B, not burn budget (gets={})",
            rt.gets.get()
        );
    }

    #[test]
    fn discovery_near_i64_max_hour_and_day_do_not_overflow() {
        let svc = test_service();
        let near_max_hour = i64::MAX - 100;
        let near_max_day = i64::MAX - 10_000;

        // 1. enter_day with day near i64::MAX must not panic on `day + 86_400`
        let mut st = State {
            from: 0,
            to: i64::MAX,
            summary: true,
            day_bundles: BTreeMap::from([(
                near_max_day,
                Reference {
                    key: "processed/_catalog/day-bundle.json".into(),
                    generation: 1,
                },
            )]),
            ..State::default()
        };
        let idx = Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            hours: BTreeMap::from([(
                near_max_hour,
                Reference {
                    key: "processed/_catalog/blk-max.json".into(),
                    generation: 1,
                },
            )]),
            ..Default::default()
        };
        enter_day(&mut st, near_max_day, idx, true, (0, i64::MAX));
        assert!(st.day_bundle.is_some());

        // 2. upcoming with hour near i64::MAX must not panic on `hour + 3600`
        st.day_bundle_ready = true;
        st.hour_bundles.insert(
            near_max_hour,
            Reference {
                key: "processed/_catalog/hb-max.json".into(),
                generation: 1,
            },
        );
        let keys = upcoming(&st, true, (0, i64::MAX));
        assert!(keys
            .iter()
            .any(|(k, _)| k == "processed/_catalog/hb-max.json"));

        let aligned_max_day = i64::MAX - i64::MAX.rem_euclid(86_400);
        let mut days_map = BTreeMap::new();
        for i in 0..14i64 {
            let d = aligned_max_day - (13 - i) * 86_400;
            days_map.insert(d, format!("processed/_catalog/d-{i}.json"));
        }
        let head = Head {
            version: VERSION,
            generation: 1,
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            days: days_map,
            ..Default::default()
        };
        let rt = MockRt {
            now: (BASE + 3600) as u64,
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                json!({ "catalog": head }),
            )])),
            objects: RefCell::new(BTreeMap::new()),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let start = forked_page(&store, 0, i64::MAX, true, false, (0, i64::MAX)).unwrap();
        assert!(matches!(start, Start::Forks { .. }));
    }

    #[test]
    fn discovery_walk_and_forked_page_validate_day_version_and_service_id() {
        let svc = test_service();
        let hour = BASE;
        let day = day_start(hour);
        let day_key = "processed/_catalog/day-schema-disc.json".to_owned();
        let head = Head {
            version: VERSION,
            generation: 5,
            recent: vec![super::super::Event {
                cursor: "5".into(),
                generation: 5,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, day_key.clone())]),
            ..Default::default()
        };

        let cases: Vec<(&str, Day, Option<&str>)> = vec![
            (
                "foreign_service_id",
                Day {
                    version: VERSION,
                    service_id: Some("foreign-svc".into()),
                    ..Default::default()
                },
                Some("catalog_manifest_invalid"),
            ),
            (
                "unsupported_version",
                Day {
                    version: VERSION + 1,
                    service_id: Some(svc.service_id.clone()),
                    ..Default::default()
                },
                Some("catalog_version_unsupported"),
            ),
            (
                "legacy_service_id_none",
                Day {
                    version: VERSION,
                    service_id: None,
                    ..Default::default()
                },
                None,
            ),
        ];

        for (label, day_obj, expected_err) in cases {
            let rt = MockRt {
                now: (BASE + 3600) as u64,
                kv: RefCell::new(BTreeMap::from([(
                    WATERMARK_KEY.into(),
                    json!({ "catalog": head }),
                )])),
                objects: RefCell::new(BTreeMap::from([(
                    day_key.clone(),
                    serde_json::to_vec(&day_obj).unwrap(),
                )])),
            };
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };

            let walk_res = page(&store, hour, hour + 3600, false, false, None);
            assert_eq!(
                walk_res.err().as_deref(),
                expected_err,
                "({label}): discovery::walk Day validation mismatch"
            );

            let fork_res = forked_page(
                &store,
                hour,
                hour + 4 * 3600,
                false,
                false,
                (hour, hour + 4 * 3600),
            );
            assert_eq!(
                fork_res.err().as_deref(),
                expected_err,
                "({label}): discovery::forked_page Day validation mismatch"
            );
        }
    }

    #[test]
    fn forked_page_retries_transient_put_503_and_trims_shard_state() {
        use std::cell::Cell;

        struct TransientPutRt {
            inner: MockRt,
            remaining: Cell<u32>,
            fork_puts: Cell<u32>,
        }
        impl SetupStores for TransientPutRt {
            fn config_present(&self, n: &str) -> Result<bool, String> {
                self.inner.config_present(n)
            }
            fn secret_present(&self, n: &str) -> Result<bool, String> {
                self.inner.secret_present(n)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for TransientPutRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.inner.config(k)
            }
            fn secret(&self, k: &str) -> Result<Option<String>, String> {
                self.inner.secret(k)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, l: bool) -> Result<Value, String> {
                self.inner.checks(l)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.inner.admin_cas(k, g, v)
            }
            fn admin_wait(&self, _: u64) {}
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                if request.method == "PUT" && request.key.contains("processed/_catalog/forks-") {
                    let n = self.fork_puts.get() + 1;
                    self.fork_puts.set(n);
                    if n == 1 {
                        return Ok(FosResponse {
                            status: 503,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        });
                    }
                }
                self.inner.admin_fos(request)
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                use md5::{Digest as _, Md5};
                let etag =
                    (request.method == "PUT").then(|| hex::encode(Md5::digest(&request.body)));
                self.admin_fos(request).map(|resp| (resp, etag))
            }
        }

        let svc = test_service();
        let day = day_start(BASE);
        let day1 = day + 86_400;
        let stale_day = day - 5 * 86_400;
        let day_key = "processed/_catalog/day-test.json".to_owned();
        let day_key1 = "processed/_catalog/day-test-1.json".to_owned();
        let mut hours = BTreeMap::new();
        let mut summary_counts = BTreeMap::new();
        let mut hour_bundles = BTreeMap::new();
        for h in 0..24i64 {
            let hour = day + h * 3600;
            hours.insert(
                hour,
                Reference {
                    key: format!("processed/_catalog/blk-{h}.json"),
                    generation: 1,
                },
            );
            summary_counts.insert(hour, 10 + h as u64);
            hour_bundles.insert(
                hour,
                Reference {
                    key: format!("processed/_catalog/hb-{h}.json"),
                    generation: 1,
                },
            );
        }
        let mut hours1 = BTreeMap::new();
        for h in 0..3i64 {
            let hour = day1 + h * 3600;
            hours1.insert(
                hour,
                Reference {
                    key: format!("processed/_catalog/blk1-{h}.json"),
                    generation: 1,
                },
            );
            summary_counts.insert(hour, 40 + h as u64);
            hour_bundles.insert(
                hour,
                Reference {
                    key: format!("processed/_catalog/hb1-{h}.json"),
                    generation: 1,
                },
            );
        }
        // Out-of-range bundles must be trimmed before cloning shards.
        hour_bundles.insert(
            stale_day,
            Reference {
                key: "processed/_catalog/hb-stale.json".into(),
                generation: 1,
            },
        );
        let open_bundles = BTreeMap::from([
            (
                stale_day,
                Reference {
                    key: "processed/_catalog/ob-stale.json".into(),
                    generation: 1,
                },
            ),
            (
                day,
                Reference {
                    key: "processed/_catalog/ob-inrange.json".into(),
                    generation: 1,
                },
            ),
        ]);
        let day_bundles = BTreeMap::from([(
            stale_day,
            Reference {
                key: "processed/_catalog/db-stale.json".into(),
                generation: 1,
            },
        )]);
        let day_index = Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            hours,
            summary_counts,
            ..Default::default()
        };
        let day_index1 = Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            hours: hours1,
            ..Default::default()
        };
        let head = Head {
            version: VERSION,
            generation: 1,
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, day_key.clone()), (day1, day_key1.clone())]),
            hour_bundles,
            open_bundles,
            day_bundles,
            ..Default::default()
        };
        let rt = TransientPutRt {
            inner: MockRt {
                now: (day1 + 4 * 3600) as u64,
                kv: RefCell::new(BTreeMap::from([(
                    WATERMARK_KEY.into(),
                    json!({ "catalog": head }),
                )])),
                objects: RefCell::new(BTreeMap::from([
                    (day_key, serde_json::to_vec(&day_index).unwrap()),
                    (day_key1, serde_json::to_vec(&day_index1).unwrap()),
                ])),
            },
            remaining: Cell::new(32),
            fork_puts: Cell::new(0),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let start = forked_page(
            &store,
            day,
            day1 + 3 * 3600,
            false,
            false,
            (day, day1 + 3 * 3600),
        )
        .expect("forked_page must retry transient 503 on forks PUT and succeed");
        assert_eq!(rt.fork_puts.get(), 2);
        let Start::Forks { tokens, .. } = start else {
            panic!("expected Start::Forks for 27-hour range");
        };
        assert!(tokens.len() > 1);
        let forks_key = tokens[0].split('#').next().unwrap();
        let forks_bytes = rt.inner.objects.borrow().get(forks_key).unwrap().clone();
        let shards: Vec<State> = serde_json::from_slice(&forks_bytes).unwrap();
        for shard in &shards {
            let held: BTreeSet<i64> = shard.hours.iter().map(|(h, _)| *h).collect();
            assert!(
                shard.summary_counts.keys().all(|h| held.contains(h)),
                "shard summary_counts must only retain held hours"
            );
            assert!(shard.hour_bundles.keys().all(|h| held.contains(h)));
            assert!(shard.open_bundles.keys().all(|h| held.contains(h)));
            assert!(!shard.hour_bundles.contains_key(&stale_day));
            assert!(!shard.open_bundles.contains_key(&stale_day));
            assert!(shard.day_bundles.is_empty());
        }
    }

    #[test]
    fn thirty_day_discovery_lists_daily_compacts_with_stragglers_in_one_page() {
        let svc = test_service();
        let day0 = day_start(BASE);
        let mut objects = BTreeMap::new();
        let mut days = BTreeMap::new();
        let mut expected_keys = BTreeSet::new();
        for d in 0..30i64 {
            let day = day0 + d * 86_400;
            let mut hours = BTreeMap::new();
            let mut empty_raw_hours = BTreeSet::new();
            for h in 0..24i64 {
                let hour = day + h * 3600;
                if d == 15 && h == 10 {
                    // One straggler hour on day 15 stays non-empty and must be visited.
                    let blk_key = format!("processed/_catalog/blk-straggler-{d}-{h}.json");
                    let straggler_key = format!(
                        "processed/request/{}window={}-{}-r1-n5.parquet",
                        crate::ingest::hour_dir(hour),
                        hour,
                        hour + 60
                    );
                    let blk = Block {
                        version: VERSION,
                        service_id: svc.service_id.clone(),
                        generation: 1,
                        hour,
                        previous: None,
                        files: vec![Output {
                            key: straggler_key.clone(),
                            rows: 5,
                            bytes: 512,
                            ..Default::default()
                        }],
                        summaries: Vec::new(),
                        replaces: Vec::new(),
                        committed_at: BTreeMap::new(),
                    };
                    objects.insert(blk_key.clone(), serde_json::to_vec(&blk).unwrap());
                    hours.insert(
                        hour,
                        Reference {
                            key: blk_key,
                            generation: 1,
                        },
                    );
                    expected_keys.insert(straggler_key);
                } else {
                    // Empty hours still point to non-existent block keys to prove discovery skips them.
                    hours.insert(
                        hour,
                        Reference {
                            key: format!("processed/_catalog/blk-unfetched-{d}-{h}.json"),
                            generation: 1,
                        },
                    );
                    empty_raw_hours.insert(hour);
                }
            }
            let day_compact_key = format!(
                "processed/request/{}compact={}-{}-c24-n240-{:016x}.parquet",
                crate::ingest::day_dir(day),
                day,
                day + 86_400,
                d + 1
            );
            expected_keys.insert(day_compact_key.clone());
            let day_index = Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours,
                day_compacts: vec![Output {
                    key: day_compact_key,
                    rows: 240,
                    bytes: 1024,
                    ..Default::default()
                }],
                empty_raw_hours,
                ..Default::default()
            };
            let day_key = format!("processed/_catalog/day-{d}.json");
            objects.insert(day_key.clone(), serde_json::to_vec(&day_index).unwrap());
            days.insert(day, day_key);
        }
        let head = Head {
            version: VERSION,
            generation: 1,
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            days,
            ..Default::default()
        };
        let rt = MockRt {
            now: (day0 + 31 * 86_400) as u64,
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                json!({ "catalog": head }),
            )])),
            objects: RefCell::new(objects),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let p = page(&store, day0, day0 + 30 * 86_400, false, false, None).unwrap();
        assert!(
            p.next.is_none(),
            "30 daily compacts + 1 straggler fit in one page"
        );
        let got: BTreeSet<String> = p
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(got, expected_keys);

        // <= FORK_DAY_INDEXES path (10 days) must also list day_compacts when hours are empty.
        let Start::Page(fork_p) = forked_page(
            &store,
            day0,
            day0 + 10 * 86_400,
            false,
            false,
            (day0, day0 + 10 * 86_400),
        )
        .unwrap() else {
            panic!("10 day-compacted days have 0 active hours, so forked_page returns inline Page");
        };
        assert_eq!(fork_p.files.len(), 10);
    }

    fn store<'a>(runtime: &'a MockRt, service: &'a Service) -> Store<'a, MockRt> {
        Store {
            runtime,
            service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        }
    }

    fn listed(values: &[Value]) -> BTreeSet<String> {
        values
            .iter()
            .map(|file| file["key"].as_str().unwrap().to_owned())
            .collect()
    }

    fn day_compact(day: i64, rows: u64, n: usize) -> Output {
        Output {
            key: format!(
                "processed/request/{}compact={day}-{}-c1-n{rows}-{n:016x}.parquet",
                crate::ingest::day_dir(day),
                day + 86_400
            ),
            rows,
            bytes: 1024,
            ..Default::default()
        }
    }

    /// A busy service's day after daily compaction: `compacts` hold its rows, and each hour's
    /// record is a chain of blocks, so no commit marked the hour empty. The chains name no
    /// object, so a walk that reads one fails.
    fn compacted_day(day: i64, compacts: Vec<Output>) -> Day {
        let hours = (0..24).map(|h| day + h * 3600);
        Day {
            version: VERSION,
            service_id: Some(test_service().service_id),
            hours: hours
                .clone()
                .map(|hour| {
                    let key = format!("processed/_catalog/unread-{hour}.json");
                    (hour, Reference { key, generation: 1 })
                })
                .collect(),
            statistics: super::super::Statistics {
                rows: compacts.iter().map(|file| file.rows).sum(),
                ..Default::default()
            },
            summary_counts: hours.map(|hour| (hour, 60)).collect(),
            day_compacts: compacts,
            ..Default::default()
        }
    }

    /// Serves `days`, each with a day bundle, and returns the bundles' keys.
    fn bundled_catalog(
        days: Vec<(i64, Day)>,
        mut objects: BTreeMap<String, Vec<u8>>,
    ) -> (MockRt, BTreeSet<String>) {
        let mut head = Head {
            version: VERSION,
            generation: 1,
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            ..Default::default()
        };
        let mut keys = BTreeSet::new();
        let mut end = 0;
        for (day, index) in days {
            let file = Output {
                key: format!(
                    "processed/summary_bundle/request/{}day_bundle=c1440-n240-h0000000000000000.parquet",
                    crate::ingest::day_dir(day)
                ),
                ..Default::default()
            };
            keys.insert(file.key.clone());
            let coverage = bundles::Coverage {
                file,
                start: day,
                end: day + 86_400,
                windows: BTreeSet::new(),
                hours: index.hours.clone(),
                hour_window_counts: BTreeMap::new(),
                built_generation: 1,
                summary_index: None,
            };
            let (day_key, coverage_key) = (
                format!("processed/_catalog/day-{day}.json"),
                format!("processed/_catalog/coverage-{day}.json"),
            );
            objects.insert(day_key.clone(), serde_json::to_vec(&index).unwrap());
            objects.insert(coverage_key.clone(), serde_json::to_vec(&coverage).unwrap());
            head.days.insert(day, day_key);
            head.day_bundles.insert(
                day,
                Reference {
                    key: coverage_key,
                    generation: 1,
                },
            );
            end = day + 86_400;
        }
        let rt = MockRt {
            now: end as u64 + 86_400,
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                json!({ "catalog": head }),
            )])),
            objects: RefCell::new(objects),
        };
        (rt, keys)
    }

    #[test]
    fn compacted_days_list_from_their_index_and_day_bundle_alone() {
        let svc = test_service();
        let day0 = day_start(BASE);
        let days: Vec<_> = (0..30)
            .map(|d| day0 + d * 86_400)
            .map(|day| (day, compacted_day(day, vec![day_compact(day, 240, 1)])))
            .collect();
        let compacts: BTreeSet<String> = days
            .iter()
            .flat_map(|(_, index)| index.day_compacts.iter().map(|file| file.key.clone()))
            .collect();
        let (rt, bundle_keys) = bundled_catalog(days, BTreeMap::new());
        let store = store(&rt, &svc);
        let end = day0 + 30 * 86_400;

        let month = page(&store, day0, end, false, true, None).unwrap();
        assert!(month.next.is_none());
        assert_eq!(listed(&month.files), compacts);
        assert_eq!(listed(&month.summaries), bundle_keys);

        let raw = page(&store, day0, end, false, false, None).unwrap();
        assert_eq!(listed(&raw.files), compacts);

        let week = day0 + 7 * 86_400;
        let Start::Page(week) = forked_page(&store, day0, week, false, true, (day0, week)).unwrap()
        else {
            panic!("a week with no live hours lists in one page");
        };
        assert_eq!((week.files.len(), week.summaries.len()), (7, 7));
        assert!(week.next.is_none());
    }

    #[test]
    fn a_page_that_fills_before_a_day_bundle_leaves_it_to_the_next_page() {
        let svc = test_service();
        let day = day_start(BASE);
        let compacts = (0..FILES_PAGE).map(|n| day_compact(day, 1, n)).collect();
        let (rt, bundle_keys) =
            bundled_catalog(vec![(day, compacted_day(day, compacts))], BTreeMap::new());
        let store = store(&rt, &svc);

        let first = page(&store, day, day + 86_400, false, true, None).unwrap();
        assert_eq!((first.files.len(), first.summaries.len()), (FILES_PAGE, 0));
        let next = first.next.expect("the day bundle is still to be listed");
        let second = page(&store, day, day + 86_400, false, true, Some(&next)).unwrap();
        assert_eq!(listed(&second.summaries), bundle_keys);
        assert!(second.files.is_empty() && second.next.is_none());
    }

    #[test]
    fn live_hourly_files_are_listed_unless_daily_files_hold_every_row() {
        let svc = test_service();
        let day = day_start(BASE);
        let file = |hour: i64, rows: u64| Output {
            key: format!(
                "processed/request/{}window={hour}-{}-r1s0-n{rows}.parquet",
                crate::ingest::hour_dir(hour),
                hour + 60
            ),
            rows,
            bytes: 512,
            ..Default::default()
        };
        // A late file adds to the day's rows. Retention instead rebuilds them from the hours it
        // keeps, while a daily file that began earlier still counts its expired rows, so the two
        // totals can agree by chance.
        for (case, first_hour, live_rows, day_rows) in
            [("late file", 0, 5, 245), ("retention", 6, 100, 240)]
        {
            let (moved, live) = (day + first_hour * 3600, day + (first_hour + 1) * 3600);
            let block = |hour, files, replaces, previous: Option<&str>| Block {
                version: VERSION,
                service_id: svc.service_id.clone(),
                generation: 1,
                hour,
                previous: previous.map(|key| Reference {
                    key: key.into(),
                    generation: 1,
                }),
                files,
                summaries: Vec::new(),
                replaces,
                committed_at: BTreeMap::new(),
            };
            let objects = BTreeMap::from(
                [
                    (
                        "old",
                        block(moved, vec![file(moved, 240)], Vec::new(), None),
                    ),
                    (
                        "moved",
                        block(moved, Vec::new(), vec![file(moved, 240).key], Some("old")),
                    ),
                    (
                        "live",
                        block(live, vec![file(live, live_rows)], Vec::new(), None),
                    ),
                ]
                .map(|(key, block)| (key.to_owned(), serde_json::to_vec(&block).unwrap())),
            );
            let mut index = compacted_day(day, vec![day_compact(day, 240, 1)]);
            index.statistics.rows = day_rows;
            index.hours = [(moved, "moved"), (live, "live")]
                .map(|(hour, key)| {
                    (
                        hour,
                        Reference {
                            key: key.into(),
                            generation: 1,
                        },
                    )
                })
                .into();
            let (rt, _) = bundled_catalog(vec![(day, index)], objects);
            let p = page(&store(&rt, &svc), day, day + 86_400, false, false, None).unwrap();
            assert_eq!(
                listed(&p.files),
                BTreeSet::from([day_compact(day, 240, 1).key, file(live, live_rows).key]),
                "{case}"
            );
        }
    }

    #[test]
    fn include_summaries_skips_empty_raw_hour_blocks_when_hour_bundle_covers_summaries() {
        let svc = test_service();
        let day = day_start(BASE);
        let mut objects = BTreeMap::new();
        let mut hours = BTreeMap::new();
        let mut summary_counts = BTreeMap::new();
        let mut empty_raw_hours = BTreeSet::new();
        let mut hour_bundles = BTreeMap::new();
        let mut expected_bundles = BTreeSet::new();

        for h in 0..12i64 {
            let hour = day + h * 3600;
            hours.insert(
                hour,
                Reference {
                    key: format!("processed/_catalog/blk-unfetched-{h}.json"),
                    generation: 1,
                },
            );
            empty_raw_hours.insert(hour);
            summary_counts.insert(hour, 10);

            let bundle_key = format!(
                "processed/summary_bundle/request/{}hour_bundle={:02}-c10-n100-h0000000000000000.parquet",
                crate::ingest::day_dir(day),
                h
            );
            let windows: BTreeSet<String> = (0..10)
                .map(|w| {
                    format!(
                        "processed/summary/request/{}summary={}-{}-p1s0-n10.parquet",
                        crate::ingest::hour_dir(hour),
                        hour + w * 60,
                        hour + (w + 1) * 60
                    )
                })
                .collect();
            let cov = bundles::Coverage {
                file: Output {
                    key: bundle_key.clone(),
                    rows: 100,
                    bytes: 4096,
                    ..Default::default()
                },
                start: hour,
                end: hour + 3600,
                windows,
                hours: BTreeMap::new(),
                hour_window_counts: BTreeMap::new(),
                built_generation: 1,
                summary_index: None,
            };
            let cov_key = format!("processed/_catalog/cov-{h}.json");
            objects.insert(cov_key.clone(), serde_json::to_vec(&cov).unwrap());
            hour_bundles.insert(
                hour,
                Reference {
                    key: cov_key,
                    generation: 1,
                },
            );
            expected_bundles.insert(bundle_key);
        }

        // Hour 12 stays active with 1 raw window + 1 summary window.
        let open_hour = day + 12 * 3600;
        let open_raw_key = format!(
            "processed/request/{}window={}-{}-r1s0-n12.parquet",
            crate::ingest::hour_dir(open_hour),
            open_hour,
            open_hour + 60
        );
        let open_sum_key = format!(
            "processed/summary/request/{}summary={}-{}-r1s0-n12.parquet",
            crate::ingest::hour_dir(open_hour),
            open_hour,
            open_hour + 60
        );
        let open_blk_key = "processed/_catalog/blk-open-12.json".to_owned();
        let open_blk = Block {
            version: VERSION,
            service_id: svc.service_id.clone(),
            generation: 1,
            hour: open_hour,
            previous: None,
            files: vec![Output {
                key: open_raw_key.clone(),
                rows: 12,
                bytes: 512,
                ..Default::default()
            }],
            summaries: vec![Output {
                key: open_sum_key.clone(),
                rows: 12,
                bytes: 256,
                ..Default::default()
            }],
            replaces: Vec::new(),
            committed_at: BTreeMap::new(),
        };
        objects.insert(open_blk_key.clone(), serde_json::to_vec(&open_blk).unwrap());
        hours.insert(
            open_hour,
            Reference {
                key: open_blk_key,
                generation: 1,
            },
        );
        summary_counts.insert(open_hour, 1);

        let day_compact_key = format!(
            "processed/request/{}compact={}-{}-c12-n1200-0000000000000001.parquet",
            crate::ingest::day_dir(day),
            day,
            day + 12 * 3600
        );
        let day_index = Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            hours,
            summary_counts,
            day_compacts: vec![Output {
                key: day_compact_key.clone(),
                rows: 1200,
                bytes: 8192,
                ..Default::default()
            }],
            empty_raw_hours,
            ..Default::default()
        };
        let day_key = "processed/_catalog/day-empty-hours.json".to_owned();
        objects.insert(day_key.clone(), serde_json::to_vec(&day_index).unwrap());

        let head = Head {
            version: VERSION,
            generation: 1,
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, day_key)]),
            hour_bundles,
            ..Default::default()
        };
        let rt = MockRt {
            now: (open_hour + 120) as u64,
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                json!({ "catalog": head }),
            )])),
            objects: RefCell::new(objects),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let p = page(&store, day, open_hour + 3600, false, true, None).unwrap();
        assert!(
            p.next.is_none(),
            "empty raw hours covered by hour bundles must finish in one page without walking blocks"
        );
        let raw_keys: BTreeSet<String> = p
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(raw_keys, BTreeSet::from([day_compact_key, open_raw_key]));
        let mut want_summaries = expected_bundles;
        want_summaries.insert(open_sum_key);
        let got_summaries: BTreeSet<String> = p
            .summaries
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(got_summaries, want_summaries);
    }

    #[test]
    fn enter_day_and_entry_prune_bridging_day_compact_via_ts_ms_row_group_spans() {
        use crate::ingest::file_metadata::{Column, Metadata, RowGroup};

        let svc = test_service();
        let day = day_start(BASE);
        let h6 = day + 6 * 3600;
        let h14 = day + 14 * 3600;
        let mut objects = BTreeMap::new();
        let mut hours = BTreeMap::new();
        let mut summary_counts = BTreeMap::new();
        let mut empty_raw_hours = BTreeSet::new();
        let mut hour_bundles = BTreeMap::new();

        for h in [6i64, 14] {
            let hour = day + h * 3600;
            let hb_key = format!(
                "processed/summary_bundle/request/{}hour_bundle={h:02}-c1-n10-h{:016x}.parquet",
                crate::ingest::day_dir(day),
                h + 1
            );
            let cov = bundles::Coverage {
                file: Output {
                    key: hb_key.clone(),
                    rows: 10,
                    bytes: 1024,
                    ..Default::default()
                },
                start: hour,
                end: hour + 3600,
                windows: BTreeSet::new(),
                hours: BTreeMap::new(),
                hour_window_counts: BTreeMap::new(),
                built_generation: 1,
                summary_index: None,
            };
            let cov_key = format!("processed/_catalog/hb-{h:02}.json");
            objects.insert(cov_key.clone(), serde_json::to_vec(&cov).unwrap());
            hour_bundles.insert(
                hour,
                Reference {
                    key: cov_key,
                    generation: 1,
                },
            );
            let blk_key = format!("processed/_catalog/blk-skip-{h:02}.json");
            let blk = Block {
                version: VERSION,
                service_id: svc.service_id.clone(),
                generation: 1,
                hour,
                previous: None,
                files: Vec::new(),
                summaries: Vec::new(),
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            };
            objects.insert(blk_key.clone(), serde_json::to_vec(&blk).unwrap());
            hours.insert(
                hour,
                Reference {
                    key: blk_key,
                    generation: 1,
                },
            );
            summary_counts.insert(hour, 1);
            empty_raw_hours.insert(hour);
        }

        let encode_ms = |ms: i64| hex::encode(ms.to_le_bytes());
        let rg0_lo = (h6 + 36 * 60) * 1000;
        let rg0_hi = (h6 + 59 * 60) * 1000;
        let rg1_lo = h14 * 1000;
        let rg1_hi = (h14 + 39 * 60) * 1000;
        let compact_key = format!(
            "processed/request/{}compact={}-{}-c2-n20-0000000000000002.parquet",
            crate::ingest::day_dir(day),
            h6 + 36 * 60,
            h14 + 40 * 60,
        );
        let day_compact = Output {
            key: compact_key.clone(),
            rows: 20,
            bytes: 4096,
            metadata: Some(Metadata {
                columns_complete: false,
                row_groups: vec![
                    RowGroup {
                        rows: 10,
                        columns: vec![Column {
                            name: "ts_ms".into(),
                            offset: 4,
                            length: 100,
                            nulls: Some(0),
                            min: Some(encode_ms(rg0_lo)),
                            max: Some(encode_ms(rg0_hi)),
                            physical_type: "INT64".into(),
                        }],
                    },
                    RowGroup {
                        rows: 10,
                        columns: vec![
                            Column {
                                name: "ts_ms".into(),
                                offset: 200,
                                length: 100,
                                nulls: Some(10),
                                min: None,
                                max: None,
                                physical_type: "INT64".into(),
                            },
                            Column {
                                name: "timestamp".into(),
                                offset: 300,
                                length: 100,
                                nulls: Some(0),
                                min: Some(encode_ms(rg1_lo)),
                                max: Some(encode_ms(rg1_hi)),
                                physical_type: "INT64".into(),
                            },
                        ],
                    },
                ],
            }),
            ..Default::default()
        };
        let day_index = Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            hours,
            summary_counts,
            day_compacts: vec![day_compact],
            empty_raw_hours,
            ..Default::default()
        };
        let day_key = "processed/_catalog/day-bridging-compact.json".to_owned();
        objects.insert(day_key.clone(), serde_json::to_vec(&day_index).unwrap());
        let head = Head {
            version: VERSION,
            generation: 1,
            days: BTreeMap::from([(day, day_key)]),
            hour_bundles,
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            ..Default::default()
        };
        let rt = MockRt {
            now: (day + 16 * 3600) as u64,
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                json!({ "catalog": head }),
            )])),
            objects: RefCell::new(objects),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };

        // Empty-gap query [07:00Z, 14:00Z) must skip the bridging day compact completely.
        let gap = page(&store, day + 7 * 3600, day + 14 * 3600, false, true, None).unwrap();
        assert!(
            gap.files.is_empty(),
            "expected gap to skip bridging compact, got {:?}",
            gap.files
        );

        // Overlapping query [07:00Z, 15:00Z) keeps the compact and exposes row_group_spans.
        let hit = page(&store, day + 7 * 3600, day + 15 * 3600, false, true, None).unwrap();
        assert_eq!(hit.files.len(), 1);
        assert_eq!(hit.files[0]["key"], json!(compact_key));
        assert_eq!(
            hit.files[0]["row_group_spans"],
            json!([[rg0_lo, rg0_hi], [rg1_lo, rg1_hi + 999]])
        );
    }

    #[test]
    fn fresh_with_watermark_skips_watermark_read_when_supplied() {
        use std::cell::Cell;

        struct CountingRt {
            inner: MockRt,
            watermark_gets: Cell<u32>,
        }
        impl SetupStores for CountingRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for CountingRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.inner.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                if key == WATERMARK_KEY {
                    self.watermark_gets.set(self.watermark_gets.get() + 1);
                }
                self.inner.admin_get(key)
            }
            fn admin_get_fresh(&self, key: &str, token: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get_fresh(key, token)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.inner.admin_cas(k, g, v)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                self.inner.admin_fos(request)
            }
        }

        let svc = test_service();
        let record = Record {
            generation: "3".into(),
            value: json!({
                "catalog": {
                    "version": VERSION,
                    "generation": 7,
                    "recent": [{
                        "cursor": "svc:1",
                        "generation": 7,
                        "committed_at": null,
                        "manifest": "processed/_catalog/m.json",
                    }],
                }
            }),
        };
        let rt = CountingRt {
            inner: MockRt {
                now: BASE as u64,
                kv: RefCell::new(BTreeMap::from([(
                    WATERMARK_KEY.into(),
                    record.value.clone(),
                )])),
                objects: RefCell::new(BTreeMap::new()),
            },
            watermark_gets: Cell::new(0),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };

        let reused = fresh_with_watermark(
            &store,
            None,
            0,
            i64::MAX,
            false,
            (0, i64::MAX),
            Some(Some(&record)),
        )
        .unwrap();
        assert_eq!(reused.generation, 7);
        assert_eq!(rt.watermark_gets.get(), 0);

        let absent =
            fresh_with_watermark(&store, None, 0, i64::MAX, false, (0, i64::MAX), Some(None))
                .unwrap();
        assert_eq!(absent.generation, 0);
        assert_eq!(rt.watermark_gets.get(), 0);

        let fetched =
            fresh_with_watermark(&store, None, 0, i64::MAX, false, (0, i64::MAX), None).unwrap();
        assert_eq!(fetched.generation, 7);
        assert_eq!(rt.watermark_gets.get(), 1);
    }

    #[test]
    fn ephemeral_cursor_inlines_small_and_caches_large_with_fos_fallback() {
        use crate::{
            admin::{FosRequest, FosResponse, Record},
            setup::SetupStores,
            shell::{CoreCacheEntry, CoreCacheError, Runtime},
        };
        use std::{
            cell::{Cell, RefCell},
            collections::BTreeMap,
            time::Instant,
        };

        struct CacheRt {
            cache: RefCell<BTreeMap<String, Vec<u8>>>,
            fos_puts: Cell<u32>,
            fos_gets: Cell<u32>,
            kv: RefCell<BTreeMap<String, Value>>,
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
        }
        impl SetupStores for CacheRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for CacheRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([1; 32])
            }
            fn now(&self) -> u64 {
                1_800_000_000
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_remaining_calls(&self) -> u32 {
                32
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                Ok(self.kv.borrow().get(key).map(|v| Record {
                    generation: "1".into(),
                    value: v.clone(),
                }))
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                if request.method == "PUT" {
                    self.fos_puts.set(self.fos_puts.get() + 1);
                    self.objects
                        .borrow_mut()
                        .insert(request.key.to_owned(), request.body);
                    return Ok(FosResponse {
                        status: 200,
                        body: Vec::new(),
                        retry_after: None,
                        cdn_cache: None,
                    });
                }
                if request.method == "GET" {
                    self.fos_gets.set(self.fos_gets.get() + 1);
                    if let Some(body) = self.objects.borrow().get(request.key) {
                        return Ok(FosResponse {
                            status: 200,
                            body: body.clone(),
                            retry_after: None,
                            cdn_cache: None,
                        });
                    }
                    return Ok(FosResponse {
                        status: 404,
                        body: Vec::new(),
                        retry_after: None,
                        cdn_cache: None,
                    });
                }
                Err("unexpected_method".into())
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                use md5::{Digest, Md5};
                let etag = hex::encode(Md5::digest(&request.body));
                let response = self.admin_fos(request)?;
                Ok((response, Some(etag)))
            }
            fn core_cache_put(
                &self,
                key: &str,
                _surrogate_keys: &[&str],
                _ttl: std::time::Duration,
                body: Vec<u8>,
                _meta: Vec<u8>,
            ) -> Result<(), CoreCacheError> {
                self.cache.borrow_mut().insert(key.to_owned(), body);
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                Ok(self
                    .cache
                    .borrow()
                    .get(key)
                    .map(|b| (b.clone(), Vec::new())))
            }
        }

        let svc = crate::ingest::worker::worker_service("svc-e", "us-east-1", "logs", "").unwrap();
        let rt = CacheRt {
            cache: RefCell::new(BTreeMap::new()),
            fos_puts: Cell::new(0),
            fos_gets: Cell::new(0),
            kv: RefCell::new(BTreeMap::new()),
            objects: RefCell::new(BTreeMap::new()),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };

        // Small cursor inlines with z1: prefix (0 FOS PUTs, 0 FOS GETs, 0 cache entries).
        let small = br#"{"hello":"world"}"#.to_vec();
        let tok = save_ephemeral_cursor(&store, "cursor-", small.clone()).unwrap();
        assert!(tok.starts_with(CURSOR_INLINE_PREFIX), "{tok}");
        assert_eq!((rt.fos_puts.get(), rt.fos_gets.get()), (0, 0));
        assert!(rt.cache.borrow().is_empty());
        assert_eq!(
            load_cursor_bytes(
                &store,
                &tok,
                "processed/_catalog/",
                STATE_LIMIT,
                "catalog_cursor_expired"
            )
            .unwrap(),
            small
        );
        assert_eq!(
            load_cursor_bytes(
                &store,
                "z1:!!!not-base64!!!",
                "processed/_catalog/",
                STATE_LIMIT,
                "catalog_cursor_expired"
            )
            .unwrap_err(),
            "catalog_cursor_invalid"
        );

        // Large payload > INLINE_CURSOR_MAX_BYTES writes through to FOS and warms Core Cache.
        let large: Vec<u8> = (0..16_384u32)
            .map(|i| {
                let mut x = i.wrapping_mul(0x9e37_79b1);
                x ^= x >> 16;
                x = x.wrapping_mul(0x85eb_ca6b);
                x ^= x >> 13;
                (x & 0xff) as u8
            })
            .collect();
        let fos_key = save_ephemeral_cursor(&store, "cursor-", large.clone()).unwrap();
        assert!(
            fos_key.starts_with("processed/_catalog/cursor-"),
            "{fos_key}"
        );
        assert_eq!(rt.fos_puts.get(), 1);
        assert_eq!(rt.cache.borrow().len(), 1);
        // Same-node read hits Core Cache with 0 FOS GETs.
        assert_eq!(
            load_cursor_bytes(
                &store,
                &fos_key,
                "processed/_catalog/",
                STATE_LIMIT,
                "catalog_cursor_expired"
            )
            .unwrap(),
            large
        );
        assert_eq!(rt.fos_gets.get(), 0);
        // Cross-site Core Cache miss falls back cleanly to FOS instead of returning 409.
        rt.cache.borrow_mut().clear();
        assert_eq!(
            load_cursor_bytes(
                &store,
                &fos_key,
                "processed/_catalog/",
                STATE_LIMIT,
                "catalog_cursor_expired"
            )
            .unwrap(),
            large
        );
        assert_eq!(rt.fos_gets.get(), 1);

        // forked_page_ephemeral returns per-shard inline tokens with 0 FOS PUTs.
        rt.fos_puts.set(0);
        let day = 1_799_971_200i64;
        let mut days = BTreeMap::new();
        for (d, hour_count) in [(0i64, 24i64), (1, 24), (2, 2)] {
            let d_start = day + d * 86_400;
            let hours = (0..hour_count)
                .map(|h| {
                    (
                        d_start + h * 3600,
                        Reference {
                            key: format!("processed/_catalog/d{d}h{h}.json"),
                            generation: 1,
                        },
                    )
                })
                .collect();
            let day_key = format!("processed/_catalog/day-eph-{d}.json");
            let day_index = Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours,
                ..Default::default()
            };
            rt.objects
                .borrow_mut()
                .insert(day_key.clone(), serde_json::to_vec(&day_index).unwrap());
            days.insert(d_start, day_key);
        }
        let head = Head {
            version: VERSION,
            generation: 1,
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            days,
            ..Default::default()
        };
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), json!({ "catalog": head }));
        let end = day + 2 * 86_400 + 2 * 3600;
        let Start::Forks { tokens, .. } =
            forked_page_ephemeral(&store, day, end, true, false, (day, end)).unwrap()
        else {
            panic!("expected forks for 50-hour summary range");
        };
        assert_eq!(tokens.len(), 2);
        assert!(tokens.iter().all(|t| t.starts_with(CURSOR_INLINE_PREFIX)));
        assert_eq!(rt.fos_puts.get(), 0);
    }

    #[test]
    fn compact_state_for_cursor_strips_unused_metadata_and_prunes_passed_work() {
        use crate::ingest::file_metadata::{Column, Metadata, RowGroup};
        let day0 = 1_799_971_200i64;
        let day1 = day0 + 86_400;
        let h0 = day0;
        let h1 = day0 + 3600;
        let mut columns = vec![Column {
            name: "ts_ms".into(),
            physical_type: "INT64".into(),
            offset: 0,
            length: 1,
            nulls: Some(0),
            min: Some(hex::encode((h1 * 1000).to_le_bytes())),
            max: Some(hex::encode(((h1 + 60) * 1000).to_le_bytes())),
        }];
        for i in 0..50 {
            columns.push(Column {
                name: format!("extra_col_{i}"),
                physical_type: "BYTE_ARRAY".into(),
                offset: 0,
                length: 1,
                nulls: Some(0),
                min: Some("aa".repeat(40)),
                max: Some("bb".repeat(40)),
            });
        }
        let mk_compact = |key: &str| Output {
            key: key.to_owned(),
            rows: 10,
            bytes: 100,
            md5: "md5".into(),
            footer_len: None,
            metadata: Some(Metadata {
                columns_complete: true,
                row_groups: vec![RowGroup {
                    rows: 10,
                    columns: columns.clone(),
                }],
            }),
        };
        let emitted_key =
            "processed/request/year=2027/month=01/day=15/compact=1-2-c1-n10-h.parquet";
        let kept_key = "processed/request/year=2027/month=01/day=15/compact=3-4-c1-n10-h.parquet";
        let mut state = State {
            version: VERSION,
            service: "svc".into(),
            from: h0,
            to: day1 + 3600,
            days: vec![(day0, "d0".into()), (day1, "d1".into())],
            day: 1,
            hours: vec![
                (
                    h0,
                    Reference {
                        key: "k0".into(),
                        generation: 1,
                    },
                ),
                (
                    h1,
                    Reference {
                        key: "k1".into(),
                        generation: 1,
                    },
                ),
            ],
            hour: 1,
            hour_bundles: BTreeMap::from([
                (
                    h0,
                    Reference {
                        key: "hb0".into(),
                        generation: 1,
                    },
                ),
                (
                    h1,
                    Reference {
                        key: "hb1".into(),
                        generation: 1,
                    },
                ),
            ]),
            open_bundles: BTreeMap::from([
                (
                    h0,
                    Reference {
                        key: "ob0".into(),
                        generation: 1,
                    },
                ),
                (
                    h1,
                    Reference {
                        key: "ob1".into(),
                        generation: 1,
                    },
                ),
            ]),
            day_bundles: BTreeMap::from([
                (
                    day0,
                    Reference {
                        key: "db0".into(),
                        generation: 1,
                    },
                ),
                (
                    day1,
                    Reference {
                        key: "db1".into(),
                        generation: 1,
                    },
                ),
            ]),
            summary_counts: BTreeMap::from([(h0, 1), (h1, 2)]),
            skip_hours: BTreeMap::from([(h0, 1), (h1, 1)]),
            empty_raw_hours: BTreeSet::from([h0, h1]),
            day_compacts: vec![mk_compact(emitted_key), mk_compact(kept_key)],
            day_compact_committed_at: BTreeMap::from([
                (emitted_key.into(), "t0".into()),
                (kept_key.into(), "t1".into()),
            ]),
            day_compact_offset: 1,
            ..Default::default()
        };
        let before = serde_json::to_vec(&state).unwrap().len();
        let spans_before = day_compact_row_group_spans_ms(&state.day_compacts[1]);
        compact_state_for_cursor(&mut state);
        let after = serde_json::to_vec(&state).unwrap().len();
        assert!(
            after * 5 < before,
            "expected >80% shrink: {before} -> {after}"
        );
        assert_eq!(state.day_compacts.len(), 1);
        assert_eq!(state.day_compact_offset, 0);
        assert_eq!(
            day_compact_row_group_spans_ms(&state.day_compacts[0]),
            spans_before
        );
        assert_eq!(state.day_compact_committed_at.len(), 1);
        assert!(state.day_compact_committed_at.contains_key(kept_key));
        assert_eq!(state.days, vec![(day1, "d1".into())]);
        assert_eq!(state.day, 0);
        assert_eq!(state.hours.len(), 1);
        assert_eq!(state.hours[0].0, h1);
        assert_eq!(state.hour, 0);
        assert!(!state.hour_bundles.contains_key(&h0) && state.hour_bundles.contains_key(&h1));
        assert!(!state.open_bundles.contains_key(&h0) && state.open_bundles.contains_key(&h1));
        assert!(state.day_bundles.contains_key(&day0) && state.day_bundles.contains_key(&day1));
        assert!(!state.summary_counts.contains_key(&h0) && state.summary_counts.contains_key(&h1));
        assert!(!state.skip_hours.contains_key(&h0) && state.skip_hours.contains_key(&h1));
        assert!(!state.empty_raw_hours.contains(&h0) && state.empty_raw_hours.contains(&h1));
    }

    #[test]
    fn summary_fork_packs_unbundled_days_and_keeps_day_bundles_unsplit() {
        let svc = test_service();
        let day0 = day_start(BASE);
        let day1 = day0 + 86_400;
        let day2 = day0 + 2 * 86_400;

        let make_day = |day: i64, hrs: std::ops::Range<i64>| {
            let mut hours = BTreeMap::new();
            let mut summary_counts = BTreeMap::new();
            let mut hour_bundles = BTreeMap::new();
            let mut objects = BTreeMap::new();
            for h in hrs {
                let hour = day + h * 3600;
                let win_key = format!(
                    "processed/summary/request/{}summary={}-{}-p1s0-n10.parquet",
                    crate::ingest::hour_dir(hour),
                    hour,
                    hour + 60
                );
                let hb_key = format!(
                    "processed/summary_bundle/request/{}hour_bundle={h:02}-c1-n10-h{:016x}.parquet",
                    crate::ingest::day_dir(day),
                    hour
                );
                let cov = bundles::Coverage {
                    file: Output {
                        key: hb_key,
                        rows: 10,
                        bytes: 512,
                        ..Default::default()
                    },
                    start: hour,
                    end: hour + 3600,
                    windows: BTreeSet::from([win_key]),
                    hours: BTreeMap::new(),
                    hour_window_counts: BTreeMap::new(),
                    built_generation: 1,
                    summary_index: None,
                };
                let cov_key = format!("processed/_catalog/hb-{day}-{h:02}.json");
                objects.insert(cov_key.clone(), serde_json::to_vec(&cov).unwrap());
                hours.insert(
                    hour,
                    Reference {
                        key: format!("processed/_catalog/blk-{day}-{h:02}.json"),
                        generation: 1,
                    },
                );
                summary_counts.insert(hour, 1);
                hour_bundles.insert(
                    hour,
                    Reference {
                        key: cov_key,
                        generation: 1,
                    },
                );
            }
            let day_index = Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours,
                summary_counts,
                ..Default::default()
            };
            let day_key = format!("processed/_catalog/day-{day}.json");
            objects.insert(day_key.clone(), serde_json::to_vec(&day_index).unwrap());
            (day_key, hour_bundles, objects)
        };

        // 1) Cross-day 24h window (1h + 23h) stays inline without forking.
        let (k0, hb0, o0) = make_day(day0, 23..24);
        let (k1, hb1, o1) = make_day(day1, 0..23);
        let mut objects = o0;
        objects.extend(o1);
        let mut hour_bundles = hb0;
        hour_bundles.extend(hb1);
        let head = Head {
            version: VERSION,
            generation: 1,
            days: BTreeMap::from([(day0, k0.clone()), (day1, k1.clone())]),
            hour_bundles,
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            ..Default::default()
        };
        let rt = MockRt {
            now: (day2 + 3600) as u64,
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                json!({ "catalog": head }),
            )])),
            objects: RefCell::new(objects),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Page(inline_page) = forked_page(
            &store,
            day0 + 23 * 3600,
            day1 + 23 * 3600,
            true,
            false,
            (day0 + 23 * 3600, day1 + 23 * 3600),
        )
        .unwrap() else {
            panic!("expected inline Start::Page for 24h unbundled summary window");
        };
        assert_eq!(inline_page.files.len(), 24);
        assert!(inline_page.next.is_none());

        // 1b) Cross-day 50h window (1h + 24h + 24h + 1h) without day bundles packs into 2 balanced 25h shards.
        let day3 = day0 + 3 * 86_400;
        let (wk0, whb0, wo0) = make_day(day0, 23..24);
        let (wk1, whb1, wo1) = make_day(day1, 0..24);
        let (wk2, whb2, wo2) = make_day(day2, 0..24);
        let (wk3, whb3, wo3) = make_day(day3, 0..1);
        let mut wide_objects = wo0;
        wide_objects.extend(wo1);
        wide_objects.extend(wo2);
        wide_objects.extend(wo3);
        let mut wide_hb = whb0;
        wide_hb.extend(whb1);
        wide_hb.extend(whb2);
        wide_hb.extend(whb3);
        let wide_head = Head {
            version: VERSION,
            generation: 1,
            days: BTreeMap::from([(day0, wk0), (day1, wk1), (day2, wk2), (day3, wk3)]),
            hour_bundles: wide_hb,
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            ..Default::default()
        };
        let rt_wide = MockRt {
            now: (day3 + 3600) as u64,
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                json!({ "catalog": wide_head }),
            )])),
            objects: RefCell::new(wide_objects),
        };
        let store_wide = Store {
            runtime: &rt_wide,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Forks { tokens, .. } = forked_page(
            &store_wide,
            day0 + 23 * 3600,
            day3 + 3600,
            true,
            false,
            (day0 + 23 * 3600, day3 + 3600),
        )
        .unwrap() else {
            panic!("expected Start::Forks for 50h unbundled summary window");
        };
        assert_eq!(tokens.len(), 2);
        let forks_key = tokens[0].split('#').next().unwrap();
        let shards: Vec<State> =
            serde_json::from_slice(&rt_wide.objects.borrow()[forks_key]).unwrap();
        assert_eq!(shards[0].hours.len(), 25);
        assert_eq!(shards[1].hours.len(), 25);
        assert_eq!(shards[0].hours[0].0, day0 + 23 * 3600);
        assert_eq!(shards[1].hours[24].0, day3);
        for shard in &shards {
            let held: BTreeSet<i64> = shard.hours.iter().map(|(h, _)| *h).collect();
            assert!(shard.hour_bundles.keys().all(|h| held.contains(h)));
            assert!(shard.summary_counts.keys().all(|h| held.contains(h)));
            assert!(shard.day_bundle.is_none());
        }

        // 2) Day-bundled + unbundled days keep each day-bundled day as one unsplit shard
        //    and pack the unbundled hours into balanced shards.
        let mut day_bundles = BTreeMap::new();
        let mut bundled_days_map = BTreeMap::new();
        let mut bundled_objects = BTreeMap::new();
        for day in [day0, day1] {
            let (dk, hb, mut objs) = make_day(day, 0..24);
            let db_hours: BTreeMap<i64, Reference> = (0..24i64)
                .map(|h| (day + h * 3600, hb[&(day + h * 3600)].clone()))
                .collect();
            let db_key = format!("processed/_catalog/db-{day}.json");
            let db_cov = bundles::Coverage {
                file: Output {
                    key: format!(
                        "processed/summary_bundle/request/{}day_bundle={}-c24-n240-h{:016x}.parquet",
                        crate::ingest::day_dir(day),
                        day,
                        day
                    ),
                    rows: 240,
                    bytes: 4096,
                    ..Default::default()
                },
                start: day,
                end: day + 86_400,
                windows: BTreeSet::new(),
                hours: db_hours,
                hour_window_counts: BTreeMap::new(),
                built_generation: 1,
                summary_index: None,
            };
            objs.insert(db_key.clone(), serde_json::to_vec(&db_cov).unwrap());
            bundled_objects.extend(objs);
            bundled_days_map.insert(day, dk);
            day_bundles.insert(
                day,
                Reference {
                    key: db_key,
                    generation: 1,
                },
            );
        }
        let (k2, hb2, o2) = make_day(day2, 0..23);
        let mut mixed_objects = bundled_objects;
        mixed_objects.extend(o2);
        let mut mixed_days = bundled_days_map;
        mixed_days.insert(day2, k2);
        let mixed_head = Head {
            version: VERSION,
            generation: 1,
            days: mixed_days,
            day_bundles,
            hour_bundles: hb2,
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            ..Default::default()
        };
        let rt_mixed = MockRt {
            now: (day2 + 24 * 3600) as u64,
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                json!({ "catalog": mixed_head }),
            )])),
            objects: RefCell::new(mixed_objects),
        };
        let store_mixed = Store {
            runtime: &rt_mixed,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Forks {
            tokens: mixed_tokens,
            ..
        } = forked_page(
            &store_mixed,
            day0,
            day2 + 23 * 3600,
            true,
            false,
            (day0, day2 + 23 * 3600),
        )
        .unwrap()
        else {
            panic!("expected Start::Forks for mixed bundled + unbundled days");
        };
        assert_eq!(mixed_tokens.len(), 3);
        let mixed_key = mixed_tokens[0].split('#').next().unwrap();
        let mixed_shards: Vec<State> =
            serde_json::from_slice(&rt_mixed.objects.borrow()[mixed_key]).unwrap();
        assert!(mixed_shards[0].day_bundle.is_some());
        assert!(!mixed_shards[0].day_bundle_listed);
        assert!(mixed_shards[1].day_bundle.is_some());
        assert!(!mixed_shards[1].day_bundle_listed);
        assert_eq!(mixed_shards[2].hours.len(), 23);
        assert!(mixed_shards[2].day_bundle.is_none());
    }

    #[test]
    fn summary_fork_packs_consecutive_bundled_days_within_call_budget() {
        use std::cell::Cell;

        struct BudgetedMockRt {
            inner: MockRt,
            remaining: Cell<u32>,
            gets: Cell<u32>,
        }
        impl SetupStores for BudgetedMockRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for BudgetedMockRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.inner.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_get_fresh(&self, key: &str, token: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get_fresh(key, token)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.inner.admin_cas(k, g, v)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                if request.method == "GET" {
                    self.gets.set(self.gets.get() + 1);
                }
                self.inner.admin_fos(request)
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                if request.method == "GET" {
                    self.gets.set(self.gets.get() + 1);
                }
                self.inner.admin_fos_etag(request)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
        }

        let svc = test_service();
        let day0 = day_start(BASE);
        let build_day = |day: i64, hour_count: i64, bundled: bool, generation: u64| {
            let mut hours = BTreeMap::new();
            let mut summary_counts = BTreeMap::new();
            let mut hour_bundles = BTreeMap::new();
            let mut objects = BTreeMap::new();
            let mut expected_hb_keys = BTreeSet::new();
            for h in 0..hour_count {
                let hour = day + h * 3600;
                let win_key = format!(
                    "processed/summary/request/{}summary={}-{}-p1s0-n10.parquet",
                    crate::ingest::hour_dir(hour),
                    hour,
                    hour + 60
                );
                let hb_key = format!(
                    "processed/summary_bundle/request/{}hour_bundle={h:02}-c1-n10-h{:016x}.parquet",
                    crate::ingest::day_dir(day),
                    hour
                );
                let cov = bundles::Coverage {
                    file: Output {
                        key: hb_key.clone(),
                        rows: 10,
                        bytes: 512,
                        ..Default::default()
                    },
                    start: hour,
                    end: hour + 3600,
                    windows: BTreeSet::from([win_key]),
                    hours: BTreeMap::new(),
                    hour_window_counts: BTreeMap::new(),
                    built_generation: generation,
                    summary_index: None,
                };
                let cov_key = format!("processed/_catalog/hb-{day}-{h:02}.json");
                objects.insert(cov_key.clone(), serde_json::to_vec(&cov).unwrap());
                hours.insert(
                    hour,
                    Reference {
                        key: format!("processed/_catalog/blk-{day}-{h:02}.json"),
                        generation,
                    },
                );
                summary_counts.insert(hour, 1);
                hour_bundles.insert(
                    hour,
                    Reference {
                        key: cov_key,
                        generation,
                    },
                );
                expected_hb_keys.insert(hb_key);
            }
            let day_index = Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours,
                summary_counts,
                ..Default::default()
            };
            let day_key = format!("processed/_catalog/day-{day}.json");
            objects.insert(day_key.clone(), serde_json::to_vec(&day_index).unwrap());
            let day_bundle = bundled.then(|| {
                let db_key = format!("processed/_catalog/db-{day}.json");
                let db_file_key = format!(
                    "processed/summary_bundle/request/{}day_bundle={}-c{hour_count}-n{}-h{:016x}.parquet",
                    crate::ingest::day_dir(day),
                    day,
                    hour_count * 10,
                    day
                );
                let db_cov = bundles::Coverage {
                    file: Output {
                        key: db_file_key.clone(),
                        rows: (hour_count * 10) as u64,
                        bytes: 4096,
                        ..Default::default()
                    },
                    start: day,
                    end: day + 86_400,
                    windows: BTreeSet::new(),
                    hours: hour_bundles.clone(),
                    hour_window_counts: BTreeMap::new(),
                    built_generation: generation,
                    summary_index: None,
                };
                objects.insert(db_key.clone(), serde_json::to_vec(&db_cov).unwrap());
                (
                    Reference {
                        key: db_key,
                        generation,
                    },
                    db_file_key,
                )
            });
            (day_key, hour_bundles, day_bundle, objects, expected_hb_keys)
        };

        let make_rt = |days_spec: &[(i64, bool)], generation: u64| {
            let mut objects = BTreeMap::new();
            let mut days = BTreeMap::new();
            let mut hour_bundles = BTreeMap::new();
            let mut day_bundles = BTreeMap::new();
            let mut expected = BTreeSet::new();
            for (idx, &(hour_count, bundled)) in days_spec.iter().enumerate() {
                let day = day0 + (idx as i64) * 86_400;
                let (dk, hb, db, objs, hb_keys) = build_day(day, hour_count, bundled, generation);
                objects.extend(objs);
                days.insert(day, dk);
                hour_bundles.extend(hb);
                if let Some((db_ref, db_file_key)) = db {
                    day_bundles.insert(day, db_ref);
                    expected.insert(db_file_key);
                } else {
                    expected.extend(hb_keys);
                }
            }
            let end = day0 + (days_spec.len() as i64) * 86_400;
            let head = Head {
                version: VERSION,
                generation,
                days,
                day_bundles,
                hour_bundles,
                recent: vec![super::super::Event {
                    cursor: generation.to_string(),
                    generation,
                    committed_at: None,
                    manifest: None,
                }],
                ..Default::default()
            };
            let rt = BudgetedMockRt {
                inner: MockRt {
                    now: (end + 3600) as u64,
                    kv: RefCell::new(BTreeMap::from([(
                        WATERMARK_KEY.into(),
                        json!({ "catalog": head }),
                    )])),
                    objects: RefCell::new(objects),
                },
                remaining: Cell::new(32),
                gets: Cell::new(0),
            };
            (rt, end, expected)
        };

        // 1) Nine consecutive 6h bundled days (54h total): each 3-day shard costs
        //    (1 + 6) + (2 + 6) + (2 + 6) = 23 <= MAX_BUNDLED_SHARD_CALLS (26).
        let (rt, end, expected) = make_rt(&[(6, true); 9], 7);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Forks { tokens, generation } =
            forked_page(&store, day0, end, true, false, (day0, end)).unwrap()
        else {
            panic!("expected Start::Forks for 9x6h bundled days");
        };
        assert_eq!(generation, 7);
        assert_eq!(tokens.len(), 3);
        let forks_key = tokens[0].split('#').next().unwrap();
        let shards: Vec<State> =
            serde_json::from_slice(&rt.inner.objects.borrow()[forks_key]).unwrap();
        for (i, shard) in shards.iter().enumerate() {
            let d_start = day0 + (i as i64) * 3 * 86_400;
            let kept: BTreeSet<i64> = (0..3).map(|k| d_start + k * 86_400).collect();
            assert_eq!(shard.generation, 7);
            assert!(shard.day_bundle.is_some());
            assert!(!shard.day_bundle_listed);
            assert_eq!(shard.days.len(), 2);
            assert_eq!(
                shard.day_bundles.keys().copied().collect::<BTreeSet<_>>(),
                kept
            );
            assert!(shard
                .hour_bundles
                .keys()
                .all(|h| kept.contains(&day_start(*h))));
        }
        let mut seen = BTreeSet::new();
        for token in &tokens {
            rt.remaining.set(32);
            rt.gets.set(0);
            let page = pinned_page_precise(
                &store,
                day0,
                end,
                true,
                false,
                Some(token),
                None,
                (day0, end),
            )
            .unwrap();
            assert!(page.next.is_none(), "packed shard must finish in one page");
            assert_eq!(page.generation, 7);
            // 1 GET to load forks JSON + 23 walk GETs = 24 total under the 32-call cap.
            assert_eq!(rt.gets.get(), 24);
            for file in page.files {
                assert_eq!(file["catalog_generation"], 7);
                assert!(seen.insert(file["key"].as_str().unwrap().to_owned()));
            }
        }
        assert_eq!(seen, expected);

        // 2) An unbundled day splits consecutive bundled runs without mixing day metadata.
        let (rt_split, end_split, expected_split) = make_rt(
            &[
                (6, true),
                (6, true),
                (24, false),
                (6, true),
                (6, true),
                (6, true),
            ],
            9,
        );
        let store_split = Store {
            runtime: &rt_split,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Forks {
            tokens: split_tokens,
            ..
        } = forked_page(
            &store_split,
            day0,
            end_split,
            true,
            false,
            (day0, end_split),
        )
        .unwrap()
        else {
            panic!("expected Start::Forks for bundled/unbundled/bundled runs");
        };
        assert_eq!(split_tokens.len(), 3);
        let split_key = split_tokens[0].split('#').next().unwrap();
        let split_shards: Vec<State> =
            serde_json::from_slice(&rt_split.inner.objects.borrow()[split_key]).unwrap();
        assert_eq!(split_shards[0].days.len(), 1);
        assert!(!split_shards[0]
            .day_bundles
            .contains_key(&(day0 + 2 * 86_400)));
        assert!(split_shards[1].day_bundle.is_none());
        assert_eq!(split_shards[1].hours.len(), 24);
        assert_eq!(split_shards[2].days.len(), 2);
        assert!(!split_shards[2]
            .day_bundles
            .contains_key(&(day0 + 2 * 86_400)));
        let mut seen_split = BTreeSet::new();
        for token in &split_tokens {
            rt_split.remaining.set(32);
            let page = pinned_page_precise(
                &store_split,
                day0,
                end_split,
                true,
                false,
                Some(token),
                None,
                (day0, end_split),
            )
            .unwrap();
            assert!(page.next.is_none());
            for file in page.files {
                assert!(seen_split.insert(file["key"].as_str().unwrap().to_owned()));
            }
        }
        assert_eq!(seen_split, expected_split);

        // 3) Exact cost boundary: 1h+22h packs to 26; adding 1h (29), 1h+24h (28), 24h+1h (28) split.
        let (rt_edge, end_edge, _) = make_rt(
            &[(1, true), (22, true), (1, true), (24, true), (1, true)],
            11,
        );
        let store_edge = Store {
            runtime: &rt_edge,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Forks {
            tokens: edge_tokens,
            ..
        } = forked_page(&store_edge, day0, end_edge, true, false, (day0, end_edge)).unwrap()
        else {
            panic!("expected Start::Forks at MAX_BUNDLED_SHARD_CALLS boundary");
        };
        assert_eq!(edge_tokens.len(), 4);
        let edge_key = edge_tokens[0].split('#').next().unwrap();
        let edge_shards: Vec<State> =
            serde_json::from_slice(&rt_edge.inner.objects.borrow()[edge_key]).unwrap();
        assert_eq!(edge_shards[0].days.len(), 1);
        assert_eq!(edge_shards[1].days.len(), 0);
        assert_eq!(edge_shards[2].days.len(), 0);
        assert_eq!(edge_shards[2].hours.len(), 24);
        assert_eq!(edge_shards[3].days.len(), 0);
        for (i, token) in edge_tokens.iter().enumerate() {
            rt_edge.remaining.set(32);
            rt_edge.gets.set(0);
            let page = pinned_page_precise(
                &store_edge,
                day0,
                end_edge,
                true,
                false,
                Some(token),
                None,
                (day0, end_edge),
            )
            .unwrap();
            assert!(
                page.next.is_none(),
                "edge shard {i} must finish in one page"
            );
            assert!(
                rt_edge.gets.get() <= MAX_BUNDLED_SHARD_CALLS as u32 + 1,
                "edge shard {i} used {} GETs",
                rt_edge.gets.get()
            );
        }
    }

    #[test]
    fn day_bundle_hour_window_counts_fast_skips_and_fallbacks() {
        struct RecordingMockRt {
            inner: MockRt,
            gets: RefCell<Vec<String>>,
        }
        impl SetupStores for RecordingMockRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for RecordingMockRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, r: bool) -> Result<Value, String> {
                self.inner.checks(r)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_get_fresh(&self, key: &str, token: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get_fresh(key, token)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.inner.admin_cas(k, g, v)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                if request.method == "GET" {
                    self.gets
                        .borrow_mut()
                        .push(request.key.trim_start_matches('/').to_owned());
                }
                self.inner.admin_fos(request)
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                if request.method == "GET" {
                    self.gets
                        .borrow_mut()
                        .push(request.key.trim_start_matches('/').to_owned());
                }
                self.inner.admin_fos_etag(request)
            }
        }

        let svc = test_service();
        let day = day_start(BASE);
        let setup_day = |hour_count: i64,
                         db_counts: BTreeMap<i64, u64>,
                         summary_count_for: &dyn Fn(i64) -> u64,
                         empty_raw: bool| {
            let mut objects = BTreeMap::new();
            let mut hours = BTreeMap::new();
            let mut summary_counts = BTreeMap::new();
            let mut hour_bundles = BTreeMap::new();
            let mut empty_raw_hours = BTreeSet::new();
            let mut hb_keys = Vec::new();
            let mut block_keys = Vec::new();
            let mut raw_keys = BTreeSet::new();
            for h in 0..hour_count {
                let hour = day + h * 3600;
                let win_key = format!(
                    "processed/summary/request/{}summary={}-{}-p1s0-n10.parquet",
                    crate::ingest::hour_dir(hour),
                    hour,
                    hour + 60
                );
                let hb_key = format!(
                    "processed/summary_bundle/request/{}hour_bundle={h:02}-c1-n10-h{:016x}.parquet",
                    crate::ingest::day_dir(day),
                    hour
                );
                let cov = bundles::Coverage {
                    file: Output {
                        key: hb_key,
                        rows: 10,
                        bytes: 512,
                        ..Default::default()
                    },
                    start: hour,
                    end: hour + 3600,
                    windows: BTreeSet::from([win_key.clone()]),
                    hours: BTreeMap::new(),
                    hour_window_counts: BTreeMap::new(),
                    built_generation: 1,
                    summary_index: None,
                };
                let cov_key = format!("processed/_catalog/hb-{h:02}.json");
                objects.insert(cov_key.clone(), serde_json::to_vec(&cov).unwrap());
                hb_keys.push(cov_key.clone());
                let blk_key = format!("processed/_catalog/blk-{h:02}.json");
                let raw_key = format!(
                    "processed/request/{}window={}-{}-r1s0-n10.parquet",
                    crate::ingest::hour_dir(hour),
                    hour,
                    hour + 60
                );
                let blk = Block {
                    version: VERSION,
                    service_id: svc.service_id.clone(),
                    generation: 1,
                    hour,
                    previous: None,
                    files: if empty_raw {
                        Vec::new()
                    } else {
                        raw_keys.insert(raw_key.clone());
                        vec![Output {
                            key: raw_key,
                            rows: 10,
                            bytes: 256,
                            ..Default::default()
                        }]
                    },
                    summaries: vec![Output {
                        key: win_key,
                        rows: 10,
                        bytes: 128,
                        ..Default::default()
                    }],
                    replaces: Vec::new(),
                    committed_at: BTreeMap::new(),
                };
                objects.insert(blk_key.clone(), serde_json::to_vec(&blk).unwrap());
                block_keys.push(blk_key.clone());
                hours.insert(
                    hour,
                    Reference {
                        key: blk_key,
                        generation: 1,
                    },
                );
                summary_counts.insert(hour, summary_count_for(h));
                hour_bundles.insert(
                    hour,
                    Reference {
                        key: cov_key,
                        generation: 1,
                    },
                );
                if empty_raw {
                    empty_raw_hours.insert(hour);
                }
            }
            let db_file_key = format!(
                "processed/summary_bundle/request/{}day_bundle={}-c{hour_count}-n{}-h{:016x}.parquet",
                crate::ingest::day_dir(day),
                day,
                hour_count * 10,
                day
            );
            let db_cov = bundles::Coverage {
                file: Output {
                    key: db_file_key.clone(),
                    rows: (hour_count * 10) as u64,
                    bytes: 4096,
                    ..Default::default()
                },
                start: day,
                end: day + 86_400,
                windows: BTreeSet::new(),
                hours: hour_bundles.clone(),
                hour_window_counts: db_counts,
                built_generation: 1,
                summary_index: None,
            };
            let db_key = "processed/_catalog/db.json".to_owned();
            objects.insert(db_key.clone(), serde_json::to_vec(&db_cov).unwrap());
            let day_index = Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours,
                summary_counts,
                empty_raw_hours,
                ..Default::default()
            };
            let head = Head {
                version: VERSION,
                generation: 1,
                day_bundles: BTreeMap::from([(
                    day,
                    Reference {
                        key: db_key.clone(),
                        generation: 1,
                    },
                )]),
                hour_bundles,
                ..Default::default()
            };
            let rt = RecordingMockRt {
                inner: MockRt {
                    now: (day + 90_000) as u64,
                    kv: RefCell::new(BTreeMap::from([(
                        WATERMARK_KEY.into(),
                        json!({ "catalog": head }),
                    )])),
                    objects: RefCell::new(objects),
                },
                gets: RefCell::new(Vec::new()),
            };
            let mut state = initial(
                head,
                svc.service_id.clone(),
                day,
                day + 86_400,
                true,
                rt.now(),
            );
            state.days.clear();
            state.summary_bounds = Some((day, day + 86_400));
            enter_day(&mut state, day, day_index, false, (day, day + 86_400));
            (
                rt,
                state,
                db_key,
                db_file_key,
                hb_keys,
                block_keys,
                raw_keys,
            )
        };

        // (a) Full 24h day with matching hour_window_counts skips all 24 hour_bundle GETs (25 -> 1).
        let counts_24: BTreeMap<i64, u64> = (0..24i64).map(|h| (day + h * 3600, 1)).collect();
        let (rt, state, db_key, db_file_key, _, _, _) = setup_day(24, counts_24, &|_| 1, true);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let p = walk(
            &store,
            state,
            false,
            (day, day + 86_400),
            &mut Prefetched::new(),
            3,
            CursorMode::Fos,
        )
        .unwrap();
        assert!(p.next.is_none());
        assert_eq!(rt.gets.borrow().as_slice(), std::slice::from_ref(&db_key));
        assert_eq!(p.files.len(), 1);
        assert_eq!(p.files[0]["key"].as_str(), Some(db_file_key.as_str()));

        // (b1) Legacy day_bundle (empty hour_window_counts) falls back to hour_bundle Coverage GET.
        let (rt_leg, state_leg, db_key, _, hb_leg, _, _) =
            setup_day(1, BTreeMap::new(), &|_| 1, true);
        let store_leg = Store {
            runtime: &rt_leg,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let p_leg = walk(
            &store_leg,
            state_leg,
            false,
            (day, day + 86_400),
            &mut Prefetched::new(),
            3,
            CursorMode::Fos,
        )
        .unwrap();
        assert!(p_leg.next.is_none());
        assert_eq!(
            *rt_leg.gets.borrow(),
            vec![db_key.clone(), hb_leg[0].clone()]
        );

        // (b2) Late-arriving summary (summary_counts != cnt) falls back to hour_bundle Coverage GET.
        let (rt_late, state_late, db_key, _, hb_late, blk_late, _) =
            setup_day(1, BTreeMap::from([(day, 1)]), &|_| 2, true);
        let store_late = Store {
            runtime: &rt_late,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let p_late = walk(
            &store_late,
            state_late,
            false,
            (day, day + 86_400),
            &mut Prefetched::new(),
            3,
            CursorMode::Fos,
        )
        .unwrap();
        assert!(p_late.next.is_none());
        assert_eq!(
            *rt_late.gets.borrow(),
            vec![db_key.clone(), hb_late[0].clone(), blk_late[0].clone()]
        );

        // (b3) Zero count (cnt == 0) falls back to hour_bundle Coverage GET.
        let (rt_zero, state_zero, db_key, _, hb_zero, _, _) =
            setup_day(1, BTreeMap::from([(day, 0)]), &|_| 1, true);
        let store_zero = Store {
            runtime: &rt_zero,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let p_zero = walk(
            &store_zero,
            state_zero,
            false,
            (day, day + 86_400),
            &mut Prefetched::new(),
            3,
            CursorMode::Fos,
        )
        .unwrap();
        assert!(p_zero.next.is_none());
        assert_eq!(
            *rt_zero.gets.borrow(),
            vec![db_key.clone(), hb_zero[0].clone()]
        );

        // (b4) Non-empty raw hour with !summary && include_summaries falls back to hour_bundle GET.
        let (rt_raw, mut state_raw, db_key, db_file_key, hb_raw, blk_raw, raw_keys) =
            setup_day(1, BTreeMap::from([(day, 1)]), &|_| 1, false);
        state_raw.summary = false;
        let store_raw = Store {
            runtime: &rt_raw,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let p_raw = walk(
            &store_raw,
            state_raw,
            true,
            (day, day + 86_400),
            &mut Prefetched::new(),
            3,
            CursorMode::Fos,
        )
        .unwrap();
        assert!(p_raw.next.is_none());
        assert_eq!(
            *rt_raw.gets.borrow(),
            vec![db_key.clone(), hb_raw[0].clone(), blk_raw[0].clone()]
        );
        let got_raw: BTreeSet<String> = p_raw
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(got_raw, raw_keys);
        assert_eq!(p_raw.summaries.len(), 1);
        assert_eq!(
            p_raw.summaries[0]["key"].as_str(),
            Some(db_file_key.as_str())
        );

        // (c) upcoming() skips fast-skippable hours while prefetching slow-path hours.
        let (_, mut up_state, _, _, hb_up, _, _) = setup_day(
            4,
            BTreeMap::from([
                (day, 1),
                (day + 3600, 1),
                (day + 2 * 3600, 1),
                (day + 3 * 3600, 1),
            ]),
            &|h| if h == 0 || h == 3 { 2 } else { 1 },
            true,
        );
        up_state.day_bundle_ready = true;
        up_state.day_hours = up_state.hour_bundles.clone();
        up_state.day_hour_counts = BTreeMap::from([
            (day, 1),
            (day + 3600, 1),
            (day + 2 * 3600, 1),
            (day + 3 * 3600, 1),
        ]);
        let upcoming_keys: Vec<String> = upcoming(&up_state, false, (day, day + 86_400))
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(upcoming_keys, vec![hb_up[0].clone(), hb_up[3].clone()]);

        // (d) compact_state_for_cursor retains >= cur_h and clears when empty; enter_day clears.
        up_state.hours.remove(0);
        compact_state_for_cursor(&mut up_state);
        assert!(!up_state.day_hour_counts.contains_key(&day));
        assert!(up_state.day_hour_counts.contains_key(&(day + 3600)));
        assert!(up_state.day_hour_counts.contains_key(&(day + 3 * 3600)));

        let empty_day = Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            ..Default::default()
        };
        enter_day(
            &mut up_state,
            day + 86_400,
            empty_day,
            false,
            (day, day + 86_400),
        );
        assert!(up_state.day_hour_counts.is_empty());

        up_state.day_hour_counts.insert(day + 2 * 86_400, 4);
        up_state.day_bundle = None;
        up_state.day_bundle_ready = true;
        up_state.hours.clear();
        compact_state_for_cursor(&mut up_state);
        assert!(up_state.day_hour_counts.is_empty());
    }

    #[test]
    fn summary_fork_packs_fast_skippable_day_bundles() {
        use crate::shell::{CoreCacheEntry, CoreCacheError};
        use std::cell::Cell;

        struct CachedBudgetMockRt {
            inner: MockRt,
            remaining: Cell<u32>,
            gets: RefCell<Vec<String>>,
            cache: RefCell<BTreeMap<String, Vec<u8>>>,
            cache_puts: Cell<u32>,
        }
        impl SetupStores for CachedBudgetMockRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for CachedBudgetMockRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, r: bool) -> Result<Value, String> {
                self.inner.checks(r)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_get_fresh(&self, key: &str, token: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get_fresh(key, token)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.inner.admin_cas(k, g, v)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                if request.method == "GET" {
                    self.gets
                        .borrow_mut()
                        .push(request.key.trim_start_matches('/').to_owned());
                }
                self.inner.admin_fos(request)
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                if request.method == "GET" {
                    self.gets
                        .borrow_mut()
                        .push(request.key.trim_start_matches('/').to_owned());
                }
                self.inner.admin_fos_etag(request)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn core_cache_put(
                &self,
                key: &str,
                _surrogate_keys: &[&str],
                _ttl: std::time::Duration,
                body: Vec<u8>,
                _meta: Vec<u8>,
            ) -> Result<(), CoreCacheError> {
                self.cache_puts.set(self.cache_puts.get() + 1);
                self.cache.borrow_mut().insert(key.to_owned(), body);
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                Ok(self
                    .cache
                    .borrow()
                    .get(key)
                    .map(|b| (b.clone(), Vec::new())))
            }
        }

        #[derive(Clone, Copy)]
        enum DayMode {
            FastSkip,
            Legacy,
            StaleLastHour,
            Unbundled(i64),
        }

        let svc = test_service();
        let day0 = day_start(BASE);
        let build_fixture = |spec: &[DayMode], generation: u64| {
            let mut objects = BTreeMap::new();
            let mut days = BTreeMap::new();
            let mut day_bundles = BTreeMap::new();
            let mut hour_bundles = BTreeMap::new();
            let mut expected = BTreeSet::new();
            for (idx, mode) in spec.iter().enumerate() {
                let day = day0 + (idx as i64) * 86_400;
                let (hour_count, bundled) = match *mode {
                    DayMode::Unbundled(h) => (h, false),
                    _ => (24, true),
                };
                let mut hours = BTreeMap::new();
                let mut summary_counts = BTreeMap::new();
                let mut day_hb = BTreeMap::new();
                let mut db_counts = BTreeMap::new();
                for h in 0..hour_count {
                    let hour = day + h * 3600;
                    let win_key = format!(
                        "processed/summary/request/{}summary={}-{}-p1s0-n10.parquet",
                        crate::ingest::hour_dir(hour),
                        hour,
                        hour + 60
                    );
                    let hb_key = format!(
                        "processed/summary_bundle/request/{}hour_bundle={h:02}-c1-n10-h{:016x}.parquet",
                        crate::ingest::day_dir(day),
                        hour
                    );
                    let cov = bundles::Coverage {
                        file: Output {
                            key: hb_key.clone(),
                            rows: 10,
                            bytes: 512,
                            ..Default::default()
                        },
                        start: hour,
                        end: hour + 3600,
                        windows: BTreeSet::from([win_key.clone()]),
                        hours: BTreeMap::new(),
                        hour_window_counts: BTreeMap::new(),
                        built_generation: generation,
                        summary_index: None,
                    };
                    let cov_bytes = serde_json::to_vec(&cov).unwrap();
                    let cov_key = format!(
                        "processed/_catalog/{}.json",
                        compute_common::crypto::sha256_hex(&cov_bytes)
                    );
                    objects.insert(cov_key.clone(), cov_bytes);
                    hours.insert(
                        hour,
                        Reference {
                            key: format!("processed/_catalog/blk-{day}-{h:02}.json"),
                            generation,
                        },
                    );
                    let sc = if matches!(*mode, DayMode::StaleLastHour) && h == hour_count - 1 {
                        let late_key = format!(
                            "processed/summary/request/{}summary={}-{}-p1s0-n10.parquet",
                            crate::ingest::hour_dir(hour),
                            hour + 60,
                            hour + 120
                        );
                        let blk = Block {
                            version: VERSION,
                            service_id: svc.service_id.clone(),
                            generation,
                            hour,
                            previous: None,
                            files: Vec::new(),
                            summaries: vec![
                                Output {
                                    key: win_key.clone(),
                                    rows: 10,
                                    bytes: 128,
                                    ..Default::default()
                                },
                                Output {
                                    key: late_key.clone(),
                                    rows: 10,
                                    bytes: 128,
                                    ..Default::default()
                                },
                            ],
                            replaces: Vec::new(),
                            committed_at: BTreeMap::new(),
                        };
                        objects.insert(
                            format!("processed/_catalog/blk-{day}-{h:02}.json"),
                            serde_json::to_vec(&blk).unwrap(),
                        );
                        expected.insert(late_key);
                        2
                    } else {
                        1
                    };
                    summary_counts.insert(hour, sc);
                    if !matches!(*mode, DayMode::Legacy) {
                        db_counts.insert(hour, 1);
                    }
                    let hb_ref = Reference {
                        key: cov_key,
                        generation,
                    };
                    day_hb.insert(hour, hb_ref.clone());
                    hour_bundles.insert(hour, hb_ref);
                    if !bundled {
                        expected.insert(hb_key);
                    }
                }
                let day_index = Day {
                    version: VERSION,
                    service_id: Some(svc.service_id.clone()),
                    hours,
                    summary_counts,
                    ..Default::default()
                };
                let day_bytes = serde_json::to_vec(&day_index).unwrap();
                let day_key = format!(
                    "processed/_catalog/{}.json",
                    compute_common::crypto::sha256_hex(&day_bytes)
                );
                objects.insert(day_key.clone(), day_bytes);
                days.insert(day, day_key);
                if bundled {
                    let db_file_key = format!(
                        "processed/summary_bundle/request/{}day_bundle={}-c{hour_count}-n{}-h{:016x}.parquet",
                        crate::ingest::day_dir(day),
                        day,
                        hour_count * 10,
                        day
                    );
                    let db_cov = bundles::Coverage {
                        file: Output {
                            key: db_file_key.clone(),
                            rows: (hour_count * 10) as u64,
                            bytes: 4096,
                            ..Default::default()
                        },
                        start: day,
                        end: day + 86_400,
                        windows: BTreeSet::new(),
                        hours: day_hb,
                        hour_window_counts: db_counts,
                        built_generation: generation,
                        summary_index: None,
                    };
                    let db_bytes = serde_json::to_vec(&db_cov).unwrap();
                    let db_key = format!(
                        "processed/_catalog/{}.json",
                        compute_common::crypto::sha256_hex(&db_bytes)
                    );
                    objects.insert(db_key.clone(), db_bytes);
                    day_bundles.insert(
                        day,
                        Reference {
                            key: db_key,
                            generation,
                        },
                    );
                    expected.insert(db_file_key);
                }
            }
            let end = day0 + (spec.len() as i64) * 86_400;
            let head = Head {
                version: VERSION,
                generation,
                days,
                day_bundles,
                hour_bundles,
                recent: vec![super::super::Event {
                    cursor: generation.to_string(),
                    generation,
                    committed_at: None,
                    manifest: None,
                }],
                ..Default::default()
            };
            let rt = CachedBudgetMockRt {
                inner: MockRt {
                    now: (end + 3600) as u64,
                    kv: RefCell::new(BTreeMap::from([(
                        WATERMARK_KEY.into(),
                        json!({ "catalog": head }),
                    )])),
                    objects: RefCell::new(objects),
                },
                remaining: Cell::new(32),
                gets: RefCell::new(Vec::new()),
                cache: RefCell::new(BTreeMap::new()),
                cache_puts: Cell::new(0),
            };
            (rt, end, expected)
        };

        // 1) Five fast-skippable 24h bundled days pack into 1 shard walked inline (Start::Page),
        //    reusing prefetched day indexes and day_bundle coverages (10 GETs cold: 5 day indexes
        //    + 5 day_bundles, 0 GETs warm from Core Cache).
        let (rt, end, expected) = build_fixture(&[DayMode::FastSkip; 5], 13);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Page(page) = forked_page(&store, day0, end, true, false, (day0, end)).unwrap()
        else {
            panic!("expected 5 fast-skippable bundled days to pack into 1 Start::Page");
        };
        assert!(page.next.is_none());
        assert_eq!(page.generation, 13);
        let got: BTreeSet<String> = page
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(got, expected);
        assert_eq!(rt.gets.borrow().len(), 10);
        assert_eq!(rt.cache_puts.get(), 10);
        assert_eq!(
            page.stats,
            WalkStats {
                fast_skipped: 120,
                day_bundle_gets: 0,
                bundle_gets: 0,
                block_gets: 0,
                stop: StopReason::Done,
                forks: 0,
                files: 5,
            }
        );

        rt.remaining.set(32);
        rt.gets.borrow_mut().clear();
        let Start::Page(warm_page) =
            forked_page(&store, day0, end, true, false, (day0, end)).unwrap()
        else {
            panic!("expected warm 5 fast-skippable bundled days to return Start::Page");
        };
        assert!(warm_page.next.is_none());
        assert_eq!(rt.gets.borrow().len(), 0);
        assert_eq!(rt.cache_puts.get(), 10);

        // Corrupting the last cached day index falls back cleanly to FOS during fork setup.
        let last_day_ck = rt
            .cache
            .borrow()
            .keys()
            .rfind(|k| k.starts_with("fla-cat-obj:"))
            .cloned()
            .expect("cached day key");
        let last_day_bytes = rt
            .cache
            .borrow_mut()
            .insert(last_day_ck.clone(), b"{not json".to_vec())
            .unwrap();
        rt.remaining.set(32);
        rt.gets.borrow_mut().clear();
        let Start::Page(repaired_page) =
            forked_page(&store, day0, end, true, false, (day0, end)).unwrap()
        else {
            panic!("expected repaired 5 fast-skippable bundled days to return Start::Page");
        };
        assert!(repaired_page.next.is_none());
        let last_day_digest = last_day_ck.rsplit(':').next().unwrap();
        let last_day_fos_key = format!("processed/_catalog/{last_day_digest}.json");
        assert!(rt.gets.borrow().contains(&last_day_fos_key));
        assert_eq!(rt.cache.borrow()[&last_day_ck], last_day_bytes);

        // 2) Five fast-skippable bundled days + 1 unbundled 12h day emit 2 forks (not 6).
        //    Walking the bundled shard hits Core Cache (5 GETs) and also fits cold (10 GETs).
        let (rt_mix, end_mix, expected_mix) = build_fixture(
            &[
                DayMode::FastSkip,
                DayMode::FastSkip,
                DayMode::FastSkip,
                DayMode::FastSkip,
                DayMode::FastSkip,
                DayMode::Unbundled(12),
            ],
            15,
        );
        let store_mix = Store {
            runtime: &rt_mix,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Forks {
            tokens: mix_tokens, ..
        } = forked_page(&store_mix, day0, end_mix, true, false, (day0, end_mix)).unwrap()
        else {
            panic!("expected Start::Forks for 5 fast-skippable bundled days + unbundled day");
        };
        assert_eq!(mix_tokens.len(), 2);
        let mix_key = mix_tokens[0].split('#').next().unwrap();
        let mix_shards: Vec<State> =
            serde_json::from_slice(&rt_mix.inner.objects.borrow()[mix_key]).unwrap();
        assert_eq!(mix_shards[0].days.len(), 4);
        assert!(mix_shards[0].day_bundle.is_some());
        assert_eq!(mix_shards[1].hours.len(), 12);
        assert!(mix_shards[1].day_bundle.is_none());

        rt_mix.remaining.set(32);
        rt_mix.gets.borrow_mut().clear();
        let p0_warm = pinned_page_precise(
            &store_mix,
            day0,
            end_mix,
            true,
            false,
            Some(&mix_tokens[0]),
            None,
            (day0, end_mix),
        )
        .unwrap();
        assert!(p0_warm.next.is_none());
        // 1 forks JSON GET only; all 4 day indexes and 5 day_bundles served from Core Cache.
        assert_eq!(rt_mix.gets.borrow().len(), 1);
        assert_eq!(p0_warm.stats.day_bundle_gets, 0);

        rt_mix.cache.borrow_mut().clear();
        rt_mix.remaining.set(32);
        rt_mix.gets.borrow_mut().clear();
        let p0_cold = pinned_page_precise(
            &store_mix,
            day0,
            end_mix,
            true,
            false,
            Some(&mix_tokens[0]),
            None,
            (day0, end_mix),
        )
        .unwrap();
        assert!(p0_cold.next.is_none());
        // 1 forks JSON GET + 4 day index GETs + 5 day_bundle GETs; 0 hour_bundle GETs.
        assert_eq!(rt_mix.gets.borrow().len(), 10);
        assert_eq!(p0_cold.stats.day_bundle_gets, 5);
        let mut mix_seen: BTreeSet<String> = p0_cold
            .files
            .into_iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        rt_mix.remaining.set(32);
        let p1 = pinned_page_precise(
            &store_mix,
            day0,
            end_mix,
            true,
            false,
            Some(&mix_tokens[1]),
            None,
            (day0, end_mix),
        )
        .unwrap();
        assert!(p1.next.is_none());
        mix_seen.extend(
            p1.files
                .into_iter()
                .map(|f| f["key"].as_str().unwrap().to_owned()),
        );
        assert_eq!(mix_seen, expected_mix);

        // 3) Five legacy 24h day_bundles without hour_window_counts still split into 5 forks.
        let (rt_leg, end_leg, _) = build_fixture(&[DayMode::Legacy; 5], 17);
        let store_leg = Store {
            runtime: &rt_leg,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Forks {
            tokens: leg_tokens, ..
        } = forked_page(&store_leg, day0, end_leg, true, false, (day0, end_leg)).unwrap()
        else {
            panic!("expected 5 legacy day_bundles to emit Start::Forks");
        };
        assert_eq!(leg_tokens.len(), 5);

        // 4) Stale hour_window_counts (late summary on 1 hour) charges only the 1
        //    non-fast-skip hour instead of all 24: 3 days pack into 1 Start::Page
        //    (cost 2 + 3 + 3 = 8 <= 26), deduplicating the covered summary while caching
        //    the immutable hour bundle coverage for warm walks.
        let (rt_stale, end_stale, expected_stale) = build_fixture(&[DayMode::StaleLastHour; 3], 19);
        let store_stale = Store {
            runtime: &rt_stale,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Page(stale_page) = forked_page(
            &store_stale,
            day0,
            end_stale,
            true,
            false,
            (day0, end_stale),
        )
        .unwrap() else {
            panic!("expected 3 stale-last-hour day_bundles to pack into 1 Start::Page");
        };
        assert!(stale_page.next.is_none());
        let stale_got: BTreeSet<String> = stale_page
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(stale_got, expected_stale);
        // 3 day indexes + 3 day_bundles + 3 stale hour_bundles + 3 stale head blocks.
        assert_eq!(rt_stale.gets.borrow().len(), 12);
        // 3 day indexes + 3 day_bundles + 3 stale hour_bundles cached.
        assert_eq!(rt_stale.cache_puts.get(), 9);
        assert_eq!(
            stale_page.stats,
            WalkStats {
                fast_skipped: 69,
                day_bundle_gets: 0,
                bundle_gets: 3,
                block_gets: 3,
                stop: StopReason::Done,
                forks: 0,
                files: 6,
            }
        );

        rt_stale.remaining.set(32);
        rt_stale.gets.borrow_mut().clear();
        let Start::Page(stale_warm) = forked_page(
            &store_stale,
            day0,
            end_stale,
            true,
            false,
            (day0, end_stale),
        )
        .unwrap() else {
            panic!("expected warm stale-last-hour day_bundles to return Start::Page");
        };
        let stale_warm_got: BTreeSet<String> = stale_warm
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(stale_warm_got, expected_stale);
        // Warm walk: 3 non-content-addressed stale head blocks only; 0 day/bundle GETs.
        assert_eq!(rt_stale.gets.borrow().len(), 3);
        assert_eq!(rt_stale.cache_puts.get(), 9);
        assert_eq!(
            stale_warm.stats,
            WalkStats {
                fast_skipped: 69,
                day_bundle_gets: 0,
                bundle_gets: 0,
                block_gets: 3,
                stop: StopReason::Done,
                forks: 0,
                files: 6,
            }
        );

        // Ten stale-last-hour days (cost: 2 + 8*3 = 26, then 2) pack into 2 forks, not 10.
        let (rt_stale10, end_stale10, _) = build_fixture(&[DayMode::StaleLastHour; 10], 20);
        let store_stale10 = Store {
            runtime: &rt_stale10,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Forks {
            tokens: stale10_tokens,
            ..
        } = forked_page(
            &store_stale10,
            day0,
            end_stale10,
            true,
            false,
            (day0, end_stale10),
        )
        .unwrap()
        else {
            panic!("expected 10 stale-last-hour days to pack into 2 Start::Forks");
        };
        assert_eq!(stale10_tokens.len(), 2);

        // 5) Tight budget stops coverage prefetch and falls back to conservative splitting
        //    without failing forked_page.
        let (rt_tight, end_tight, _) = build_fixture(&[DayMode::FastSkip; 5], 21);
        // 5 day indexes + 1 forks PUT + reserve(3) = 9 calls; leave 0 room for coverage prefetch.
        rt_tight.remaining.set(8);
        let store_tight = Store {
            runtime: &rt_tight,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Forks {
            tokens: tight_tokens,
            ..
        } = forked_page(
            &store_tight,
            day0,
            end_tight,
            true,
            false,
            (day0, end_tight),
        )
        .unwrap()
        else {
            panic!("expected budget-limited prefetch to fall back to conservative Start::Forks");
        };
        assert_eq!(tight_tokens.len(), 5);

        // 6) Budget exhaustion records StopReason::Budget in WalkStats.
        let (rt_stop, end_stop, _) = build_fixture(&[DayMode::FastSkip; 2], 22);
        rt_stop.remaining.set(3);
        let store_stop = Store {
            runtime: &rt_stop,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let stopped = pinned_page_precise(
            &store_stop,
            day0,
            end_stop,
            true,
            false,
            None,
            None,
            (day0, end_stop),
        )
        .unwrap();
        assert!(stopped.next.is_some());
        assert_eq!(stopped.stats.stop, StopReason::Budget);
        assert_eq!(
            stopped.stats.format_server_timing(),
            "cat_fs;desc=0, cat_db;desc=0, cat_hb;desc=0, cat_blk;desc=0, cat_stop;desc=budget, cat_fk;desc=0, cat_n;desc=0"
        );
    }

    #[test]
    fn hour_and_open_bundle_coverage_cached_by_content_digest() {
        use crate::shell::{CoreCacheEntry, CoreCacheError};
        use std::cell::Cell;

        struct CacheRecordingRt {
            inner: MockRt,
            gets: RefCell<Vec<String>>,
            cache: RefCell<BTreeMap<String, Vec<u8>>>,
            cache_puts: Cell<u32>,
        }
        impl SetupStores for CacheRecordingRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for CacheRecordingRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, r: bool) -> Result<Value, String> {
                self.inner.checks(r)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_get_fresh(&self, key: &str, token: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get_fresh(key, token)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.inner.admin_cas(k, g, v)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                if request.method == "GET" {
                    self.gets
                        .borrow_mut()
                        .push(request.key.trim_start_matches('/').to_owned());
                }
                self.inner.admin_fos(request)
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                if request.method == "GET" {
                    self.gets
                        .borrow_mut()
                        .push(request.key.trim_start_matches('/').to_owned());
                }
                self.inner.admin_fos_etag(request)
            }
            fn core_cache_put(
                &self,
                key: &str,
                _surrogate_keys: &[&str],
                _ttl: std::time::Duration,
                body: Vec<u8>,
                _meta: Vec<u8>,
            ) -> Result<(), CoreCacheError> {
                self.cache_puts.set(self.cache_puts.get() + 1);
                self.cache.borrow_mut().insert(key.to_owned(), body);
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                Ok(self
                    .cache
                    .borrow()
                    .get(key)
                    .map(|b| (b.clone(), Vec::new())))
            }
        }

        let svc = test_service();
        let day = day_start(BASE);
        let h0 = day;
        let h1 = day + 3600;
        let mut objects = BTreeMap::new();

        // Immutable content-addressed hour bundle on h0 (with one late unbundled summary to
        // verify covered_windows deduplication on warm cache hits).
        let h0_win0 = format!(
            "processed/summary/request/{}summary={}-{}-p1s0-n10.parquet",
            crate::ingest::hour_dir(h0),
            h0,
            h0 + 60
        );
        let h0_win_late = format!(
            "processed/summary/request/{}summary={}-{}-p1s0-n10.parquet",
            crate::ingest::hour_dir(h0),
            h0 + 60,
            h0 + 120
        );
        let h0_bundle_file = format!(
            "processed/summary_bundle/request/{}hour_bundle=00-c1-n10-h{:016x}.parquet",
            crate::ingest::day_dir(day),
            h0
        );
        let h0_cov = bundles::Coverage {
            file: Output {
                key: h0_bundle_file.clone(),
                rows: 10,
                bytes: 512,
                ..Default::default()
            },
            start: h0,
            end: h0 + 3600,
            windows: BTreeSet::from([h0_win0.clone()]),
            hours: BTreeMap::new(),
            hour_window_counts: BTreeMap::new(),
            built_generation: 1,
            summary_index: None,
        };
        let h0_cov_bytes = serde_json::to_vec(&h0_cov).unwrap();
        let h0_cov_key = format!(
            "processed/_catalog/{}.json",
            compute_common::crypto::sha256_hex(&h0_cov_bytes)
        );
        objects.insert(h0_cov_key.clone(), h0_cov_bytes);
        let h0_blk_key = "processed/_catalog/blk-h0.json".to_owned();
        objects.insert(
            h0_blk_key.clone(),
            serde_json::to_vec(&Block {
                version: VERSION,
                service_id: svc.service_id.clone(),
                generation: 1,
                hour: h0,
                previous: None,
                files: Vec::new(),
                summaries: vec![
                    Output {
                        key: h0_win0.clone(),
                        rows: 10,
                        bytes: 128,
                        ..Default::default()
                    },
                    Output {
                        key: h0_win_late.clone(),
                        rows: 10,
                        bytes: 128,
                        ..Default::default()
                    },
                ],
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            })
            .unwrap(),
        );

        // Content-addressed open bundle on h1 (v1 with 1 window).
        let h1_win0 = format!(
            "processed/summary/request/{}summary={}-{}-p1s0-n10.parquet",
            crate::ingest::hour_dir(h1),
            h1,
            h1 + 60
        );
        let h1_open_v1_file = format!(
            "processed/summary_bundle/request/{}open_bundle=01-c1-n10-h{:016x}.parquet",
            crate::ingest::day_dir(day),
            h1
        );
        let h1_cov_v1 = bundles::Coverage {
            file: Output {
                key: h1_open_v1_file.clone(),
                rows: 10,
                bytes: 512,
                ..Default::default()
            },
            start: h1,
            end: h1 + 3600,
            windows: BTreeSet::from([h1_win0.clone()]),
            hours: BTreeMap::new(),
            hour_window_counts: BTreeMap::new(),
            built_generation: 1,
            summary_index: None,
        };
        let h1_cov_v1_bytes = serde_json::to_vec(&h1_cov_v1).unwrap();
        let h1_cov_v1_key = format!(
            "processed/_catalog/{}.json",
            compute_common::crypto::sha256_hex(&h1_cov_v1_bytes)
        );
        objects.insert(h1_cov_v1_key.clone(), h1_cov_v1_bytes);
        let h1_blk_key = "processed/_catalog/blk-h1.json".to_owned();
        objects.insert(
            h1_blk_key.clone(),
            serde_json::to_vec(&Block {
                version: VERSION,
                service_id: svc.service_id.clone(),
                generation: 1,
                hour: h1,
                previous: None,
                files: Vec::new(),
                summaries: vec![Output {
                    key: h1_win0.clone(),
                    rows: 10,
                    bytes: 128,
                    ..Default::default()
                }],
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            })
            .unwrap(),
        );

        let day_key = "processed/_catalog/day-cache.json".to_owned();
        objects.insert(
            day_key.clone(),
            serde_json::to_vec(&Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours: BTreeMap::from([
                    (
                        h0,
                        Reference {
                            key: h0_blk_key.clone(),
                            generation: 1,
                        },
                    ),
                    (
                        h1,
                        Reference {
                            key: h1_blk_key,
                            generation: 1,
                        },
                    ),
                ]),
                summary_counts: BTreeMap::from([(h0, 2), (h1, 1)]),
                ..Default::default()
            })
            .unwrap(),
        );
        let head_v1 = Head {
            version: VERSION,
            generation: 1,
            days: BTreeMap::from([(day, day_key.clone())]),
            hour_bundles: BTreeMap::from([(
                h0,
                Reference {
                    key: h0_cov_key.clone(),
                    generation: 1,
                },
            )]),
            open_bundles: BTreeMap::from([(
                h1,
                Reference {
                    key: h1_cov_v1_key.clone(),
                    generation: 1,
                },
            )]),
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            ..Default::default()
        };
        let rt = CacheRecordingRt {
            inner: MockRt {
                now: (h1 + 3600) as u64,
                kv: RefCell::new(BTreeMap::from([(
                    WATERMARK_KEY.into(),
                    json!({ "catalog": head_v1 }),
                )])),
                objects: RefCell::new(objects),
            },
            gets: RefCell::new(Vec::new()),
            cache: RefCell::new(BTreeMap::new()),
            cache_puts: Cell::new(0),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let to = h1 + 3600;
        let expected_v1: BTreeSet<String> =
            BTreeSet::from([h0_bundle_file.clone(), h0_win_late.clone(), h1_open_v1_file]);

        // Walk 1 (cold): prefetched h1 open bundle and fetched h0 hour bundle are both cached.
        let p1 = pinned_page_precise(&store, h0, to, true, false, None, None, (h0, to)).unwrap();
        let got_v1: BTreeSet<String> = p1
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(got_v1, expected_v1);
        assert_eq!(p1.files.len(), expected_v1.len());
        assert!(rt.gets.borrow().contains(&h0_cov_key));
        assert!(rt.gets.borrow().contains(&h1_cov_v1_key));
        assert_eq!(rt.cache_puts.get(), 2);

        // Walk 2 (warm): neither immutable coverage key hits FOS, and h0_win0 stays deduplicated.
        rt.gets.borrow_mut().clear();
        let p2 = pinned_page_precise(&store, h0, to, true, false, None, None, (h0, to)).unwrap();
        let got_v2: BTreeSet<String> = p2
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(got_v2, expected_v1);
        assert_eq!(p2.files.len(), expected_v1.len());
        assert!(!rt.gets.borrow().contains(&h0_cov_key));
        assert!(!rt.gets.borrow().contains(&h1_cov_v1_key));
        assert_eq!(rt.cache_puts.get(), 2);

        // Publish updated open bundle v2 under a new SHA-256 key: walk 3 fetches v2 (never reuses
        // stale v1) and keeps h0 warm.
        let h1_win1 = format!(
            "processed/summary/request/{}summary={}-{}-p1s0-n10.parquet",
            crate::ingest::hour_dir(h1),
            h1 + 60,
            h1 + 120
        );
        let h1_open_v2_file = format!(
            "processed/summary_bundle/request/{}open_bundle=01-c2-n20-h{:016x}.parquet",
            crate::ingest::day_dir(day),
            h1
        );
        let h1_cov_v2 = bundles::Coverage {
            file: Output {
                key: h1_open_v2_file.clone(),
                rows: 20,
                bytes: 1024,
                ..Default::default()
            },
            start: h1,
            end: h1 + 3600,
            windows: BTreeSet::from([h1_win0.clone(), h1_win1.clone()]),
            hours: BTreeMap::new(),
            hour_window_counts: BTreeMap::new(),
            built_generation: 2,
            summary_index: None,
        };
        let h1_cov_v2_bytes = serde_json::to_vec(&h1_cov_v2).unwrap();
        let h1_cov_v2_key = format!(
            "processed/_catalog/{}.json",
            compute_common::crypto::sha256_hex(&h1_cov_v2_bytes)
        );
        assert_ne!(h1_cov_v1_key, h1_cov_v2_key);
        rt.inner
            .objects
            .borrow_mut()
            .insert(h1_cov_v2_key.clone(), h1_cov_v2_bytes);
        let h1_blk_v2_key = "processed/_catalog/blk-h1-v2.json".to_owned();
        rt.inner.objects.borrow_mut().insert(
            h1_blk_v2_key.clone(),
            serde_json::to_vec(&Block {
                version: VERSION,
                service_id: svc.service_id.clone(),
                generation: 2,
                hour: h1,
                previous: None,
                files: Vec::new(),
                summaries: vec![
                    Output {
                        key: h1_win0.clone(),
                        rows: 10,
                        bytes: 128,
                        ..Default::default()
                    },
                    Output {
                        key: h1_win1,
                        rows: 10,
                        bytes: 128,
                        ..Default::default()
                    },
                ],
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            })
            .unwrap(),
        );
        let day_v2_key = "processed/_catalog/day-cache-v2.json".to_owned();
        rt.inner.objects.borrow_mut().insert(
            day_v2_key.clone(),
            serde_json::to_vec(&Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours: BTreeMap::from([
                    (
                        h0,
                        Reference {
                            key: h0_blk_key,
                            generation: 1,
                        },
                    ),
                    (
                        h1,
                        Reference {
                            key: h1_blk_v2_key,
                            generation: 2,
                        },
                    ),
                ]),
                summary_counts: BTreeMap::from([(h0, 2), (h1, 2)]),
                ..Default::default()
            })
            .unwrap(),
        );
        let mut head_v2 = head_v1;
        head_v2.generation = 2;
        head_v2.days.insert(day, day_v2_key);
        head_v2.open_bundles.insert(
            h1,
            Reference {
                key: h1_cov_v2_key.clone(),
                generation: 2,
            },
        );
        head_v2.recent.push(super::super::Event {
            cursor: "2".into(),
            generation: 2,
            committed_at: None,
            manifest: None,
        });
        rt.inner
            .kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), json!({ "catalog": head_v2 }));

        rt.gets.borrow_mut().clear();
        let p3 = pinned_page_precise(&store, h0, to, true, false, None, None, (h0, to)).unwrap();
        let got_v3: BTreeSet<String> = p3
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            got_v3,
            BTreeSet::from([h0_bundle_file.clone(), h0_win_late.clone(), h1_open_v2_file])
        );
        assert!(!rt.gets.borrow().contains(&h0_cov_key));
        assert!(rt.gets.borrow().contains(&h1_cov_v2_key));
        assert_eq!(rt.cache_puts.get(), 3);

        // Sub-hour range ending at h1 + 60 reuses cached v2 open coverage bytes and still rejects
        // open_bundle because h1_win1 starts at h1 + 60, emitting only in-range h1_win0.
        rt.gets.borrow_mut().clear();
        let p_partial =
            pinned_page_precise(&store, h0, h1 + 60, true, false, None, None, (h0, h1 + 60))
                .unwrap();
        let got_partial: Vec<String> = p_partial
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert!(got_partial.iter().all(|k| !k.contains("open_bundle=")));
        assert_eq!(
            got_partial.into_iter().collect::<BTreeSet<_>>(),
            BTreeSet::from([h0_bundle_file, h0_win_late, h1_win0])
        );
        assert!(!rt.gets.borrow().contains(&h0_cov_key));
        assert!(!rt.gets.borrow().contains(&h1_cov_v2_key));

        // Non-content-addressed open/hour bundle keys must never be cached.
        let (open_rt, open_svc, open_key, _) = seed_open_hour();
        let non_digest_rt = CacheRecordingRt {
            inner: open_rt,
            gets: RefCell::new(Vec::new()),
            cache: RefCell::new(BTreeMap::new()),
            cache_puts: Cell::new(0),
        };
        let open_store = Store {
            runtime: &non_digest_rt,
            service: &open_svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let open_page = pinned_page_precise(
            &open_store,
            BASE,
            BASE + 3600,
            true,
            false,
            None,
            None,
            (BASE, BASE + 3600),
        )
        .unwrap();
        assert_eq!(open_page.files[0]["key"].as_str(), Some(open_key.as_str()));
        assert_eq!(non_digest_rt.cache_puts.get(), 0);
    }

    #[test]
    fn day_and_block_objects_cached_by_content_digest_with_corrupt_fallback() {
        use crate::shell::{CoreCacheEntry, CoreCacheError};
        use std::cell::Cell;

        struct ObjCacheRt {
            inner: MockRt,
            remaining: Cell<u32>,
            gets: RefCell<Vec<String>>,
            cache: RefCell<BTreeMap<String, Vec<u8>>>,
            surrogates: RefCell<Vec<Vec<String>>>,
            cache_puts: Cell<u32>,
        }
        impl SetupStores for ObjCacheRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for ObjCacheRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, r: bool) -> Result<Value, String> {
                self.inner.checks(r)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_get_fresh(&self, key: &str, token: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get_fresh(key, token)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.inner.admin_cas(k, g, v)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                if request.method == "GET" {
                    self.gets
                        .borrow_mut()
                        .push(request.key.trim_start_matches('/').to_owned());
                }
                self.inner.admin_fos(request)
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                if request.method == "GET" {
                    self.gets
                        .borrow_mut()
                        .push(request.key.trim_start_matches('/').to_owned());
                }
                self.inner.admin_fos_etag(request)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn core_cache_put(
                &self,
                key: &str,
                surrogate_keys: &[&str],
                _ttl: std::time::Duration,
                body: Vec<u8>,
                _meta: Vec<u8>,
            ) -> Result<(), CoreCacheError> {
                self.cache_puts.set(self.cache_puts.get() + 1);
                self.surrogates
                    .borrow_mut()
                    .push(surrogate_keys.iter().map(|s| (*s).to_owned()).collect());
                self.cache.borrow_mut().insert(key.to_owned(), body);
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                Ok(self
                    .cache
                    .borrow()
                    .get(key)
                    .map(|b| (b.clone(), Vec::new())))
            }
        }

        let svc = test_service();
        let day = day_start(BASE);
        let h0 = day;
        let h1 = day + 3600;
        let f0 = format!(
            "processed/request/{}window={}-{}-r1s0-n10.parquet",
            crate::ingest::hour_dir(h0),
            h0,
            h0 + 60
        );
        let f1 = format!(
            "processed/request/{}window={}-{}-r1s0-n10.parquet",
            crate::ingest::hour_dir(h1),
            h1,
            h1 + 60
        );
        let make_block = |hour: i64, file_key: &str, service_id: &str| {
            let bytes = serde_json::to_vec(&Block {
                version: VERSION,
                service_id: service_id.to_owned(),
                generation: 1,
                hour,
                previous: None,
                files: vec![Output {
                    key: file_key.to_owned(),
                    rows: 10,
                    bytes: 128,
                    ..Default::default()
                }],
                summaries: Vec::new(),
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            })
            .unwrap();
            let digest = compute_common::crypto::sha256_hex(&bytes);
            let key = format!("processed/_catalog/{digest}.json");
            (key, digest, bytes)
        };
        let (h0_key, h0_digest, h0_bytes) = make_block(h0, &f0, &svc.service_id);
        let (h1_key, h1_digest, h1_bytes) = make_block(h1, &f1, &svc.service_id);
        let day_bytes = serde_json::to_vec(&Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            hours: BTreeMap::from([
                (
                    h0,
                    Reference {
                        key: h0_key.clone(),
                        generation: 1,
                    },
                ),
                (
                    h1,
                    Reference {
                        key: h1_key.clone(),
                        generation: 1,
                    },
                ),
            ]),
            ..Default::default()
        })
        .unwrap();
        let day_digest = compute_common::crypto::sha256_hex(&day_bytes);
        let day_key = format!("processed/_catalog/{day_digest}.json");
        let head = Head {
            version: VERSION,
            generation: 1,
            days: BTreeMap::from([(day, day_key.clone())]),
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            ..Default::default()
        };
        let rt = ObjCacheRt {
            inner: MockRt {
                now: (h1 + 3600) as u64,
                kv: RefCell::new(BTreeMap::from([(
                    WATERMARK_KEY.into(),
                    json!({ "catalog": head }),
                )])),
                objects: RefCell::new(BTreeMap::from([
                    (day_key.clone(), day_bytes.clone()),
                    (h0_key.clone(), h0_bytes.clone()),
                    (h1_key.clone(), h1_bytes.clone()),
                ])),
            },
            remaining: Cell::new(32),
            gets: RefCell::new(Vec::new()),
            cache: RefCell::new(BTreeMap::new()),
            surrogates: RefCell::new(Vec::new()),
            cache_puts: Cell::new(0),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let expected = BTreeSet::from([f0, f1]);
        let day_ck = format!(
            "fla-cat-obj:{}:{}:{day_digest}",
            svc.service_id, svc.fos_bucket
        );
        let h0_ck = format!(
            "fla-cat-obj:{}:{}:{h0_digest}",
            svc.service_id, svc.fos_bucket
        );
        let h1_ck = format!(
            "fla-cat-obj:{}:{}:{h1_digest}",
            svc.service_id, svc.fos_bucket
        );
        let expected_surrogate = vec![format!("fla-cat-obj-{}", svc.service_id)];

        // Cold walk: caches Day + both Blocks.
        let cold = pinned_page_precise(
            &store,
            h0,
            h1 + 3600,
            false,
            false,
            None,
            None,
            (h0, h1 + 3600),
        )
        .unwrap();
        let got: BTreeSet<String> = cold
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(got, expected);
        assert_eq!(rt.gets.borrow().len(), 3);
        assert_eq!(rt.cache_puts.get(), 3);
        assert_eq!(cold.stats.block_gets, 2);
        assert_eq!(cold.stats.day_bundle_gets, 0);
        assert!(rt.cache.borrow().contains_key(&day_ck));
        assert!(rt.cache.borrow().contains_key(&h0_ck));
        assert!(rt.cache.borrow().contains_key(&h1_ck));
        assert!(rt
            .surrogates
            .borrow()
            .iter()
            .all(|s| s == &expected_surrogate));

        // Warm walk with budget at reserve: 0 FOS GETs and block_gets stays 0.
        rt.gets.borrow_mut().clear();
        rt.remaining.set(3);
        let warm = pinned_page_precise(
            &store,
            h0,
            h1 + 3600,
            false,
            false,
            None,
            None,
            (h0, h1 + 3600),
        )
        .unwrap();
        assert_eq!(
            warm.files
                .iter()
                .map(|f| f["key"].as_str().unwrap().to_owned())
                .collect::<BTreeSet<_>>(),
            expected
        );
        assert_eq!(rt.gets.borrow().len(), 0);
        assert_eq!(rt.cache_puts.get(), 3);
        assert_eq!(warm.stats.block_gets, 0);
        assert_eq!(warm.stats.day_bundle_gets, 0);

        // Corrupted JSON and invalid schema in cached Day/Block entries fall back cleanly to FOS.
        let wrong_version_day = serde_json::to_vec(&Day {
            version: VERSION + 1,
            service_id: Some(svc.service_id.clone()),
            ..Default::default()
        })
        .unwrap();
        let wrong_hour_block = serde_json::to_vec(&Block {
            version: VERSION,
            service_id: svc.service_id.clone(),
            generation: 1,
            hour: h1,
            previous: None,
            files: Vec::new(),
            summaries: Vec::new(),
            replaces: Vec::new(),
            committed_at: BTreeMap::new(),
        })
        .unwrap();
        for (ck, bad_bytes, expected_key, expected_block_gets, expected_bytes) in [
            (&day_ck, b"{not json".to_vec(), &day_key, 0, &day_bytes),
            (&day_ck, wrong_version_day, &day_key, 0, &day_bytes),
            (&h0_ck, b"{not json".to_vec(), &h0_key, 1, &h0_bytes),
            (&h0_ck, wrong_hour_block, &h0_key, 1, &h0_bytes),
            (&h1_ck, b"{not json".to_vec(), &h1_key, 1, &h1_bytes),
        ] {
            rt.cache.borrow_mut().insert(ck.clone(), bad_bytes);
            rt.gets.borrow_mut().clear();
            rt.remaining.set(32);
            let recovered = pinned_page_precise(
                &store,
                h0,
                h1 + 3600,
                false,
                false,
                None,
                None,
                (h0, h1 + 3600),
            )
            .unwrap();
            assert_eq!(
                recovered
                    .files
                    .iter()
                    .map(|f| f["key"].as_str().unwrap().to_owned())
                    .collect::<BTreeSet<_>>(),
                expected
            );
            assert!(rt.gets.borrow().contains(expected_key));
            assert_eq!(recovered.stats.block_gets, expected_block_gets);
            let repaired = rt.cache.borrow().get(ck).cloned().unwrap();
            assert_eq!(&repaired, expected_bytes);
        }

        // Prefixed catalog keys are never accepted as content-addressed object keys.
        for rejected in [
            format!("processed/_catalog/manifest-s-svc-{day_digest}.json"),
            format!("processed/_catalog/cursor-{day_digest}.json"),
            format!("processed/_catalog/forks-{day_digest}.json"),
            format!("processed/_catalog/delta-{day_digest}.json"),
        ] {
            assert_eq!(catalog_coverage_digest(&rejected), None);
        }
    }

    #[test]
    fn raw_fork_splits_multi_hour_unbundled_gaps_and_preserves_light_inline() {
        let svc = test_service();
        let day0 = day_start(BASE);
        let day1 = day0 + 86_400;
        let from = day0 + 23 * 3600;
        let to = day1 + 24 * 3600;

        let build_unbundled_day = |day: i64, hrs: std::ops::Range<i64>, per_hour: i64| {
            let mut hours = BTreeMap::new();
            let mut summary_counts = BTreeMap::new();
            let mut objects = BTreeMap::new();
            for h in hrs {
                let hour = day + h * 3600;
                let mut prev = None;
                let split = (per_hour / 2).max(1);
                let mut block_idx = 0usize;
                let mut start_i = 0i64;
                while start_i < per_hour {
                    let end_i = (start_i + split).min(per_hour);
                    let mut files = Vec::new();
                    let mut summaries = Vec::new();
                    for i in start_i..end_i {
                        let a = hour + i * 60;
                        let b = a + 60;
                        files.push(Output {
                            key: format!(
                                "processed/request/{}window={a}-{b}-r{i}-n1.parquet",
                                crate::ingest::hour_dir(hour)
                            ),
                            rows: 1,
                            bytes: 256,
                            ..Default::default()
                        });
                        summaries.push(Output {
                            key: format!(
                                "processed/summary/request/{}summary={a}-{b}-p1s{i}-n1.parquet",
                                crate::ingest::hour_dir(hour)
                            ),
                            rows: 1,
                            bytes: 128,
                            ..Default::default()
                        });
                    }
                    let blk_key =
                        format!("processed/_catalog/raw-blk-{day}-{h:02}-{block_idx}.json");
                    let blk = Block {
                        version: VERSION,
                        service_id: svc.service_id.clone(),
                        generation: 1,
                        hour,
                        previous: prev,
                        files,
                        summaries,
                        replaces: Vec::new(),
                        committed_at: BTreeMap::new(),
                    };
                    objects.insert(blk_key.clone(), serde_json::to_vec(&blk).unwrap());
                    prev = Some(Reference {
                        key: blk_key,
                        generation: 1,
                    });
                    block_idx += 1;
                    start_i = end_i;
                }
                hours.insert(hour, prev.unwrap());
                summary_counts.insert(hour, per_hour as u64);
            }
            let day_index = Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours,
                summary_counts,
                ..Default::default()
            };
            let day_key = format!("processed/_catalog/raw-day-{day}-{per_hour}.json");
            objects.insert(day_key.clone(), serde_json::to_vec(&day_index).unwrap());
            (day_key, objects)
        };

        fn collect_all(
            store: &Store<'_, MockRt>,
            f: i64,
            t: i64,
            mut cursor: Option<String>,
        ) -> (Vec<String>, Vec<String>) {
            let mut files = Vec::new();
            let mut summaries = Vec::new();
            loop {
                let p =
                    pinned_page_precise(store, f, t, false, true, cursor.as_deref(), None, (f, t))
                        .unwrap();
                files.extend(
                    p.files
                        .iter()
                        .map(|v| v["key"].as_str().unwrap().to_owned()),
                );
                summaries.extend(
                    p.summaries
                        .iter()
                        .map(|v| v["key"].as_str().unwrap().to_owned()),
                );
                match p.next {
                    Some(next) => cursor = Some(next),
                    None => break,
                }
            }
            (files, summaries)
        }

        // 1) 25h unbundled gap (1h + 24h, 10 windows/hour across 2 blocks each) forks into
        //    7 balanced shards (1h + 6x4h) and matches sequential file/summary order exactly.
        let (dk0, mut objs) = build_unbundled_day(day0, 23..24, 10);
        let (dk1, objs1) = build_unbundled_day(day1, 0..24, 10);
        objs.extend(objs1);
        let head = Head {
            version: VERSION,
            generation: 1,
            days: BTreeMap::from([(day0, dk0), (day1, dk1)]),
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            ..Default::default()
        };
        let rt = MockRt {
            now: (to + 3600) as u64,
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                json!({ "catalog": head }),
            )])),
            objects: RefCell::new(objs),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let (want_files, want_summaries) = collect_all(&store, from, to, None);
        assert_eq!(want_files.len(), 250);
        assert_eq!(want_summaries.len(), 250);

        let Start::Forks { tokens, generation } =
            forked_page(&store, from, to, false, true, (from, to)).unwrap()
        else {
            panic!("expected Start::Forks for 25h unbundled raw gap");
        };
        assert_eq!(generation, 1);
        assert_eq!(tokens.len(), 7);
        assert!(tokens.len() <= MAX_HOUR_FORKS);
        let forks_key = tokens[0].split('#').next().unwrap();
        let shards: Vec<State> = serde_json::from_slice(&rt.objects.borrow()[forks_key]).unwrap();
        assert_eq!(shards[0].hours.len(), 1);
        assert!(shards[1..].iter().all(|s| s.hours.len() == 4));

        let mut got_files = Vec::new();
        let mut got_summaries = Vec::new();
        for token in tokens {
            let (f, s) = collect_all(&store, from, to, Some(token));
            got_files.extend(f);
            got_summaries.extend(s);
        }
        assert_eq!(got_files, want_files);
        assert_eq!(got_summaries, want_summaries);
        assert_eq!(
            got_files.iter().collect::<BTreeSet<_>>().len(),
            want_files.len()
        );
        assert_eq!(
            got_summaries.iter().collect::<BTreeSet<_>>().len(),
            want_summaries.len()
        );

        // 2) Light 25h range (1 summary/hour = 25 <= RAW_FORK_SUMMARY_FLOOR) stays inline.
        let (lk0, mut lobjs) = build_unbundled_day(day0, 23..24, 1);
        let (lk1, lobjs1) = build_unbundled_day(day1, 0..24, 1);
        lobjs.extend(lobjs1);
        let lhead = Head {
            version: VERSION,
            generation: 2,
            days: BTreeMap::from([(day0, lk0), (day1, lk1)]),
            recent: vec![super::super::Event {
                cursor: "2".into(),
                generation: 2,
                committed_at: None,
                manifest: None,
            }],
            ..Default::default()
        };
        let lrt = MockRt {
            now: (to + 3600) as u64,
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                json!({ "catalog": lhead }),
            )])),
            objects: RefCell::new(lobjs),
        };
        let lstore = Store {
            runtime: &lrt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Page(inline_page) =
            forked_page(&lstore, from, to, false, true, (from, to)).unwrap()
        else {
            panic!("expected inline Start::Page for light 25h range");
        };
        assert!(inline_page.next.is_none());
        assert_eq!(inline_page.files.len(), 25);
        assert_eq!(inline_page.summaries.len(), 25);

        // 3) 23 bundled empty-raw hours + 1 heavy live hour stays inline (cannot split 1 hour),
        //    while summary_bounds excluding those bundles counts them as raw-block hours and forks.
        let mut m_hours = BTreeMap::new();
        let mut m_counts = BTreeMap::new();
        let mut m_empty = BTreeSet::new();
        let mut m_hb = BTreeMap::new();
        let mut m_objs = BTreeMap::new();
        for h in 0..24i64 {
            let hour = day1 + h * 3600;
            if h < 23 {
                let windows: BTreeSet<String> = (0..20i64)
                    .map(|i| {
                        format!(
                            "processed/summary/request/{}summary={}-{}-p1s{i}-n1.parquet",
                            crate::ingest::hour_dir(hour),
                            hour + i * 60,
                            hour + (i + 1) * 60
                        )
                    })
                    .collect();
                let cov_key = format!("processed/_catalog/mix-hb-{h:02}.json");
                let cov = bundles::Coverage {
                    file: Output {
                        key: format!(
                            "processed/summary_bundle/request/{}hour_bundle={h:02}-c20-n20-h{:016x}.parquet",
                            crate::ingest::day_dir(day1),
                            hour
                        ),
                        rows: 20,
                        bytes: 512,
                        ..Default::default()
                    },
                    start: hour,
                    end: hour + 3600,
                    windows,
                    hours: BTreeMap::new(),
                    hour_window_counts: BTreeMap::new(),
                    built_generation: 3,
                    summary_index: None,
                };
                m_objs.insert(cov_key.clone(), serde_json::to_vec(&cov).unwrap());
                m_hb.insert(
                    hour,
                    Reference {
                        key: cov_key,
                        generation: 3,
                    },
                );
                m_empty.insert(hour);
                m_counts.insert(hour, 20);
                m_hours.insert(
                    hour,
                    Reference {
                        key: format!("processed/_catalog/mix-unread-{h:02}.json"),
                        generation: 3,
                    },
                );
            } else {
                let blk_key = format!("processed/_catalog/mix-live-{h:02}.json");
                let blk = Block {
                    version: VERSION,
                    service_id: svc.service_id.clone(),
                    generation: 3,
                    hour,
                    previous: None,
                    files: vec![Output {
                        key: format!(
                            "processed/request/{}window={hour}-{}-r0-n1.parquet",
                            crate::ingest::hour_dir(hour),
                            hour + 60
                        ),
                        rows: 1,
                        bytes: 256,
                        ..Default::default()
                    }],
                    summaries: Vec::new(),
                    replaces: Vec::new(),
                    committed_at: BTreeMap::new(),
                };
                m_objs.insert(blk_key.clone(), serde_json::to_vec(&blk).unwrap());
                m_counts.insert(hour, 120);
                m_hours.insert(
                    hour,
                    Reference {
                        key: blk_key,
                        generation: 3,
                    },
                );
            }
        }
        let m_day_key = "processed/_catalog/mix-day.json".to_owned();
        let m_day = Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            hours: m_hours,
            summary_counts: m_counts,
            empty_raw_hours: m_empty,
            ..Default::default()
        };
        m_objs.insert(m_day_key.clone(), serde_json::to_vec(&m_day).unwrap());
        let m_head = Head {
            version: VERSION,
            generation: 3,
            days: BTreeMap::from([(day1, m_day_key)]),
            hour_bundles: m_hb,
            recent: vec![super::super::Event {
                cursor: "3".into(),
                generation: 3,
                committed_at: None,
                manifest: None,
            }],
            ..Default::default()
        };
        let m_rt = MockRt {
            now: (to + 3600) as u64,
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                json!({ "catalog": m_head }),
            )])),
            objects: RefCell::new(m_objs),
        };
        let m_store = Store {
            runtime: &m_rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let Start::Page(_) = forked_page(&m_store, day1, to, false, true, (day1, to)).unwrap()
        else {
            panic!("expected inline Start::Page when only 1 hour requires raw block walk");
        };
        let Start::Forks {
            tokens: b_tokens, ..
        } = forked_page(&m_store, day1, to, false, true, (to, to)).unwrap()
        else {
            panic!("expected Start::Forks when summary_bounds disqualifies hour bundles");
        };
        assert_eq!(b_tokens.len(), 8);
    }

    #[test]
    fn raw_fork_keeps_compacted_raw_only_range_inline_and_forks_multi_block_chains() {
        use crate::shell::{CoreCacheEntry, CoreCacheError};
        use std::cell::Cell;

        struct CountingRt {
            now: u64,
            kv: RefCell<BTreeMap<String, Value>>,
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            remaining: Cell<u32>,
            gets: RefCell<Vec<String>>,
            cache: RefCell<BTreeMap<String, Vec<u8>>>,
            cache_puts: Cell<usize>,
        }
        impl SetupStores for CountingRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for CountingRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                self.now
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                Ok(self.kv.borrow().get(key).map(|v| Record {
                    generation: "1".into(),
                    value: v.clone(),
                }))
            }
            fn admin_get_fresh(&self, key: &str, _: &str) -> Result<Option<Record>, String> {
                self.admin_get(key)
            }
            fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
                Ok(true)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                let key = request.key.trim_start_matches('/');
                match request.method {
                    "GET" => {
                        self.gets.borrow_mut().push(key.to_owned());
                        match self.objects.borrow().get(key) {
                            Some(body) => Ok(FosResponse {
                                status: 200,
                                body: body.clone(),
                                cdn_cache: None,
                                retry_after: None,
                            }),
                            None => Ok(FosResponse {
                                status: 404,
                                body: Vec::new(),
                                cdn_cache: None,
                                retry_after: None,
                            }),
                        }
                    }
                    "PUT" => {
                        self.objects
                            .borrow_mut()
                            .insert(key.to_owned(), request.body.to_vec());
                        Ok(FosResponse {
                            status: 200,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        })
                    }
                    other => Err(format!("unexpected fos method: {other}")),
                }
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                use md5::{Digest, Md5};
                let etag =
                    (request.method == "PUT").then(|| hex::encode(Md5::digest(&request.body)));
                let resp = self.admin_fos(request)?;
                Ok((resp, etag))
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn core_cache_put(
                &self,
                key: &str,
                _surrogate_keys: &[&str],
                _ttl: std::time::Duration,
                body: Vec<u8>,
                _meta: Vec<u8>,
            ) -> Result<(), CoreCacheError> {
                self.cache_puts.set(self.cache_puts.get() + 1);
                self.cache.borrow_mut().insert(key.to_owned(), body);
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                Ok(self
                    .cache
                    .borrow()
                    .get(key)
                    .map(|b| (b.clone(), Vec::new())))
            }
        }

        let svc = test_service();
        let day0 = day_start(BASE);
        let hashed_key = |label: &str| {
            format!(
                "processed/_catalog/{}.json",
                compute_common::crypto::sha256_hex(label.as_bytes())
            )
        };
        let build_fixture =
            |total_hours: i64, multi_block_set: &[i64], budget: u32, corrupt_hour: Option<i64>| {
                let mut hours = BTreeMap::new();
                let mut summary_counts = BTreeMap::new();
                let mut objects = BTreeMap::new();
                let mut want_files = BTreeSet::new();
                for h in 0..total_hours {
                    let hour = day0 + h * 3600;
                    let mut prev = None;
                    let blocks = if multi_block_set.contains(&h) { 2 } else { 1 };
                    for b in 0..blocks {
                        let file_key = format!(
                            "processed/request/{}window={}-{}-r{b}-n1.parquet",
                            crate::ingest::hour_dir(hour),
                            hour,
                            hour + 60
                        );
                        want_files.insert(file_key.clone());
                        let blk_key = hashed_key(&format!("blk-{total_hours}-{h}-{b}"));
                        let blk = Block {
                            version: VERSION,
                            service_id: if corrupt_hour == Some(h) && b == blocks - 1 {
                                "other-svc".into()
                            } else {
                                svc.service_id.clone()
                            },
                            generation: 1,
                            hour,
                            previous: prev,
                            files: vec![Output {
                                key: file_key,
                                rows: 10,
                                bytes: 1024,
                                ..Default::default()
                            }],
                            summaries: Vec::new(),
                            replaces: Vec::new(),
                            committed_at: BTreeMap::new(),
                        };
                        objects.insert(blk_key.clone(), serde_json::to_vec(&blk).unwrap());
                        prev = Some(Reference {
                            key: blk_key,
                            generation: 1,
                        });
                    }
                    hours.insert(hour, prev.unwrap());
                    // Historical summary_counts exceed RAW_FORK_SUMMARY_FLOOR even when compacted to 1 block.
                    summary_counts.insert(hour, 20);
                }
                let day_key = hashed_key(&format!("day-{total_hours}-{multi_block_set:?}"));
                let day = Day {
                    version: VERSION,
                    service_id: Some(svc.service_id.clone()),
                    hours,
                    summary_counts,
                    ..Default::default()
                };
                objects.insert(day_key.clone(), serde_json::to_vec(&day).unwrap());
                let head = Head {
                    version: VERSION,
                    generation: 1,
                    days: BTreeMap::from([(day0, day_key)]),
                    recent: vec![super::super::Event {
                        cursor: "1".into(),
                        generation: 1,
                        committed_at: None,
                        manifest: None,
                    }],
                    ..Default::default()
                };
                let rt = CountingRt {
                    now: (day0 + (total_hours + 1) * 3600) as u64,
                    kv: RefCell::new(BTreeMap::from([(
                        WATERMARK_KEY.into(),
                        json!({ "catalog": head }),
                    )])),
                    objects: RefCell::new(objects),
                    remaining: Cell::new(budget),
                    gets: RefCell::new(Vec::new()),
                    cache: RefCell::new(BTreeMap::new()),
                    cache_puts: Cell::new(0),
                };
                (rt, want_files)
            };
        fn make_store<'a>(rt: &'a CountingRt, svc: &'a Service) -> Store<'a, CountingRt> {
            Store {
                runtime: rt,
                service: svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            }
        }
        let drain_forks = |rt: &CountingRt, from: i64, to: i64, tokens: Vec<String>| {
            let mut got = BTreeSet::new();
            for token in tokens {
                rt.remaining.set(32);
                let mut cur = Some(token);
                while let Some(c) = cur {
                    let s = make_store(rt, &svc);
                    let page =
                        pinned_page_precise(&s, from, to, false, false, Some(&c), None, (from, to))
                            .unwrap();
                    for v in page.files {
                        assert!(got.insert(v["key"].as_str().unwrap().to_owned()));
                    }
                    cur = page.next;
                }
            }
            got
        };

        // (a) 18 compacted single-block hours with summary_counts = 360 > 128 stay inline with 0 duplicate GETs.
        let (rt_a, want_a) = build_fixture(18, &[], 32, None);
        let to_18 = day0 + 18 * 3600;
        let Start::Page(page_a) = forked_page(
            &make_store(&rt_a, &svc),
            day0,
            to_18,
            false,
            false,
            (day0, to_18),
        )
        .unwrap() else {
            panic!("expected inline Start::Page for 18 compacted single-block raw-only hours");
        };
        assert!(page_a.next.is_none());
        let got_a: BTreeSet<String> = page_a
            .files
            .into_iter()
            .map(|v| v["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(got_a, want_a);
        let gets_a = rt_a.gets.borrow();
        let obj_gets_a: Vec<&str> = gets_a
            .iter()
            .map(String::as_str)
            .filter(|k| !k.contains("/forks-"))
            .collect();
        assert_eq!(
            obj_gets_a.len(),
            obj_gets_a.iter().collect::<BTreeSet<_>>().len()
        );
        assert_eq!(rt_a.cache_puts.get(), 19); // 1 day + 18 blocks, cached once each

        // (b) 17 compacted hours + 1 multi-block open hour stays inline (cannot split 1 hour).
        let (rt_b, want_b) = build_fixture(18, &[17], 32, None);
        let Start::Page(page_b) = forked_page(
            &make_store(&rt_b, &svc),
            day0,
            to_18,
            false,
            false,
            (day0, to_18),
        )
        .unwrap() else {
            panic!("expected inline Start::Page when only 1 raw-only hour has multiple blocks");
        };
        assert!(page_b.next.is_none());
        assert_eq!(page_b.files.len(), want_b.len());

        // (c) 16 compacted hours + 2 multi-block hours forks into exactly 2 balanced shards, not 8.
        let (rt_c, want_c) = build_fixture(18, &[3, 14], 32, None);
        let Start::Forks { tokens: tok_c, .. } = forked_page(
            &make_store(&rt_c, &svc),
            day0,
            to_18,
            false,
            false,
            (day0, to_18),
        )
        .unwrap() else {
            panic!("expected Start::Forks when 2 raw-only hours have multiple blocks");
        };
        assert_eq!(tok_c.len(), 2);
        assert_eq!(drain_forks(&rt_c, day0, to_18, tok_c), want_c);

        // (d) 24 multi-block hours forks into 8 shards and stops probing after batch 1 (<= 16 blocks).
        let all_24: Vec<i64> = (0..24).collect();
        let (rt_d, want_d) = build_fixture(24, &all_24, 32, None);
        let to_24 = day0 + 24 * 3600;
        let Start::Forks { tokens: tok_d, .. } = forked_page(
            &make_store(&rt_d, &svc),
            day0,
            to_24,
            false,
            false,
            (day0, to_24),
        )
        .unwrap() else {
            panic!("expected Start::Forks for 24 multi-block raw-only hours");
        };
        assert_eq!(tok_d.len(), MAX_HOUR_FORKS);
        assert!(
            rt_d.gets.borrow().len() <= 1 + PREFETCH_LIMIT,
            "expected setup to read 1 day + <= {PREFETCH_LIMIT} head blocks, got {}",
            rt_d.gets.borrow().len()
        );
        assert_eq!(drain_forks(&rt_d, day0, to_24, tok_d), want_d);

        // (e) Corrupt block during probe fails loudly instead of being swallowed.
        let (rt_e, _) = build_fixture(18, &[], 32, Some(5));
        let err = forked_page(
            &make_store(&rt_e, &svc),
            day0,
            to_18,
            false,
            false,
            (day0, to_18),
        )
        .err()
        .expect("corrupt block must return error");
        assert_eq!(err, "catalog_manifest_invalid");

        // (f) Budget exhaustion mid-probe falls back cleanly to Start::Forks instead of failing.
        let (rt_f, want_f) = build_fixture(18, &[], 6, None);
        let Start::Forks { tokens: tok_f, .. } = forked_page_ephemeral(
            &make_store(&rt_f, &svc),
            day0,
            to_18,
            false,
            false,
            (day0, to_18),
        )
        .unwrap() else {
            panic!("expected Start::Forks fallback when budget exhausts mid-probe");
        };
        assert_eq!(tok_f.len(), 6);
        assert_eq!(drain_forks(&rt_f, day0, to_18, tok_f), want_f);
    }

    #[test]
    fn raw_fork_sizes_bundled_non_empty_dashboard_ranges_without_over_forking() {
        let svc = test_service();
        let day0 = day_start(BASE);
        let day1 = day0 + 86_400;

        let build_bundled = |day_specs: &[(i64, std::ops::Range<i64>, usize)],
                             unbundled_per_hour: u64| {
            let mut objs = BTreeMap::new();
            let mut head_days = BTreeMap::new();
            let mut head_hb = BTreeMap::new();
            let mut want_files = BTreeSet::new();
            let mut want_summaries = BTreeSet::new();
            for &(day, ref hrs, bundled_count) in day_specs {
                let mut hours = BTreeMap::new();
                let mut summary_counts = BTreeMap::new();
                for (idx, h) in hrs.clone().enumerate() {
                    let hour = day + h * 3600;
                    let is_bundled = idx < bundled_count;
                    let file_key = format!(
                        "processed/request/{}window={}-{}-r0-n1.parquet",
                        crate::ingest::hour_dir(hour),
                        hour,
                        hour + 60
                    );
                    want_files.insert(file_key.clone());
                    let blk_key = format!("processed/_catalog/bd-blk-{day}-{h:02}.json");
                    let blk = Block {
                        version: VERSION,
                        service_id: svc.service_id.clone(),
                        generation: 1,
                        hour,
                        previous: None,
                        files: vec![Output {
                            key: file_key,
                            rows: 10,
                            bytes: 1024,
                            ..Default::default()
                        }],
                        summaries: Vec::new(),
                        replaces: Vec::new(),
                        committed_at: BTreeMap::new(),
                    };
                    objs.insert(blk_key.clone(), serde_json::to_vec(&blk).unwrap());
                    hours.insert(
                        hour,
                        Reference {
                            key: blk_key,
                            generation: 1,
                        },
                    );
                    if is_bundled {
                        let hb_file = format!(
                                "processed/summary_bundle/request/{}hour_bundle={h:02}-c20-n20-h{hour:016x}.parquet",
                                crate::ingest::day_dir(day)
                            );
                        want_summaries.insert(hb_file.clone());
                        let cov_key = format!("processed/_catalog/bd-hb-{day}-{h:02}.json");
                        let cov = bundles::Coverage {
                            file: Output {
                                key: hb_file,
                                rows: 20,
                                bytes: 512,
                                ..Default::default()
                            },
                            start: hour,
                            end: hour + 3600,
                            windows: BTreeSet::new(),
                            hours: BTreeMap::new(),
                            hour_window_counts: BTreeMap::new(),
                            built_generation: 1,
                            summary_index: None,
                        };
                        objs.insert(cov_key.clone(), serde_json::to_vec(&cov).unwrap());
                        head_hb.insert(
                            hour,
                            Reference {
                                key: cov_key,
                                generation: 1,
                            },
                        );
                        summary_counts.insert(hour, 20);
                    } else {
                        summary_counts.insert(hour, unbundled_per_hour);
                    }
                }
                let dk = format!("processed/_catalog/bd-day-{day}.json");
                let d = Day {
                    version: VERSION,
                    service_id: Some(svc.service_id.clone()),
                    hours,
                    summary_counts,
                    ..Default::default()
                };
                objs.insert(dk.clone(), serde_json::to_vec(&d).unwrap());
                head_days.insert(day, dk);
            }
            let head = Head {
                version: VERSION,
                generation: 1,
                days: head_days,
                hour_bundles: head_hb,
                recent: vec![super::super::Event {
                    cursor: "1".into(),
                    generation: 1,
                    committed_at: None,
                    manifest: None,
                }],
                ..Default::default()
            };
            let rt = MockRt {
                now: (day1 + 25 * 3600) as u64,
                kv: RefCell::new(BTreeMap::from([(
                    WATERMARK_KEY.into(),
                    json!({ "catalog": head }),
                )])),
                objects: RefCell::new(objs),
            };
            (rt, want_files, want_summaries)
        };
        fn make_store<'a>(rt: &'a MockRt, svc: &'a Service) -> Store<'a, MockRt> {
            Store {
                runtime: rt,
                service: svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            }
        }

        // (a) 10 bundled non-empty hours + 1 unbundled open hour (220 summaries > 128) stays inline.
        let (rt_a, want_files_a, want_sums_a) = build_bundled(&[(day0, 0..11, 10)], 20);
        let to_a = day0 + 11 * 3600;
        let Start::Page(page_a) = forked_page(
            &make_store(&rt_a, &svc),
            day0,
            to_a,
            false,
            true,
            (day0, to_a),
        )
        .unwrap() else {
            panic!("expected inline Start::Page for 10 bundled non-empty + 1 unbundled hour");
        };
        assert!(page_a.next.is_none());
        assert_eq!(page_a.files.len(), want_files_a.len());
        assert_eq!(page_a.summaries.len(), want_sums_a.len());

        // (b) 24 bundled non-empty hours (12 + 12 across 2 days, 480 summaries) splits into 2 forks, not 8.
        let (rt_b, want_files_b, want_sums_b) =
            build_bundled(&[(day0, 12..24, 12), (day1, 0..12, 12)], 20);
        let from_b = day0 + 12 * 3600;
        let to_b = day1 + 12 * 3600;
        let Start::Forks { tokens: tok_b, .. } = forked_page(
            &make_store(&rt_b, &svc),
            from_b,
            to_b,
            false,
            true,
            (from_b, to_b),
        )
        .unwrap() else {
            panic!("expected Start::Forks for 24 bundled non-empty hours (48 estimated reads)");
        };
        assert_eq!(tok_b.len(), 2);
        let (mut got_f, mut got_s) = (BTreeSet::new(), BTreeSet::new());
        for tok in tok_b {
            let p = pinned_page_precise(
                &make_store(&rt_b, &svc),
                from_b,
                to_b,
                false,
                true,
                Some(&tok),
                None,
                (from_b, to_b),
            )
            .unwrap();
            assert!(p.next.is_none());
            for v in p.files {
                assert!(got_f.insert(v["key"].as_str().unwrap().to_owned()));
            }
            for v in p.summaries {
                assert!(got_s.insert(v["key"].as_str().unwrap().to_owned()));
            }
        }
        assert_eq!(got_f, want_files_b);
        assert_eq!(got_s, want_sums_b);

        // (c) 22 bundled non-empty hours + 2 single-block unbundled hours (140 summaries <= FILES_PAGE)
        // probe to 2 forks matching est_reads instead of over-forking to MAX_HOUR_FORKS.
        let (rt_c, _, _) = build_bundled(&[(day0, 12..24, 12), (day1, 0..12, 10)], 70);
        let Start::Forks { tokens: tok_c, .. } = forked_page(
            &make_store(&rt_c, &svc),
            from_b,
            to_b,
            false,
            true,
            (from_b, to_b),
        )
        .unwrap() else {
            panic!("expected Start::Forks for 22 bundled + 2 unbundled hours");
        };
        assert_eq!(tok_c.len(), 2);
    }

    #[test]
    fn raw_fork_does_not_over_fork_oob_bundled_empty_straddle_hours() {
        use crate::shell::{CoreCacheEntry, CoreCacheError};
        use std::cell::Cell;

        struct CachingRt {
            now: u64,
            kv: RefCell<BTreeMap<String, Value>>,
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            remaining: Cell<u32>,
            gets: RefCell<Vec<String>>,
            cache: RefCell<BTreeMap<String, Vec<u8>>>,
        }
        impl SetupStores for CachingRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for CachingRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                self.now
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                Ok(self.kv.borrow().get(key).map(|v| Record {
                    generation: "1".into(),
                    value: v.clone(),
                }))
            }
            fn admin_get_fresh(&self, key: &str, _: &str) -> Result<Option<Record>, String> {
                self.admin_get(key)
            }
            fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
                Ok(true)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                let key = request.key.trim_start_matches('/');
                match request.method {
                    "GET" => {
                        self.gets.borrow_mut().push(key.to_owned());
                        match self.objects.borrow().get(key) {
                            Some(body) => Ok(FosResponse {
                                status: 200,
                                body: body.clone(),
                                cdn_cache: None,
                                retry_after: None,
                            }),
                            None => Ok(FosResponse {
                                status: 404,
                                body: Vec::new(),
                                cdn_cache: None,
                                retry_after: None,
                            }),
                        }
                    }
                    "PUT" => {
                        self.objects
                            .borrow_mut()
                            .insert(key.to_owned(), request.body.to_vec());
                        Ok(FosResponse {
                            status: 200,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        })
                    }
                    other => Err(format!("unexpected fos method: {other}")),
                }
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                use md5::{Digest, Md5};
                let etag =
                    (request.method == "PUT").then(|| hex::encode(Md5::digest(&request.body)));
                let resp = self.admin_fos(request)?;
                Ok((resp, etag))
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn core_cache_put(
                &self,
                key: &str,
                _surrogate_keys: &[&str],
                _ttl: std::time::Duration,
                body: Vec<u8>,
                _meta: Vec<u8>,
            ) -> Result<(), CoreCacheError> {
                self.cache.borrow_mut().insert(key.to_owned(), body);
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                Ok(self
                    .cache
                    .borrow()
                    .get(key)
                    .map(|b| (b.clone(), Vec::new())))
            }
        }

        let svc = test_service();
        let day0 = day_start(BASE);
        let day1 = day0 + 86_400;
        let from = day0 + 13 * 3600 + 1800; // 13:30 -> straddle 12:00 + leading 13:00 (12h on day0)
        let to = day1 + 11 * 3600 + 1800; // 21 full bundled hours: 14:00..10:00 next day (11h on day1)
        let hashed_key = |label: &str| {
            format!(
                "processed/_catalog/{}.json",
                compute_common::crypto::sha256_hex(label.as_bytes())
            )
        };
        let build = |oob_empty: bool,
                     oob_multi_block: bool,
                     bundled_empty: bool,
                     unbundled_tail: bool| {
            let mut objs = BTreeMap::new();
            let mut head_days = BTreeMap::new();
            let mut head_hb = BTreeMap::new();
            let mut want_files = BTreeSet::new();
            let mut want_summaries = BTreeSet::new();
            let day_specs: &[(i64, std::ops::Range<i64>)] = &[(day0, 12..24), (day1, 0..11)];
            for &(day, ref hrs) in day_specs {
                let mut hours = BTreeMap::new();
                let mut summary_counts = BTreeMap::new();
                let mut empty_raw_hours = BTreeSet::new();
                for h in hrs.clone() {
                    let hour = day + h * 3600;
                    let is_oob = hour < from;
                    let is_unbundled_tail = unbundled_tail && day == day1 && h >= 9;
                    let blocks = if is_oob && oob_multi_block { 2 } else { 1 };
                    let mut prev = None;
                    for b in 0..blocks {
                        let sum_key = format!(
                            "processed/request/{}summary={}-{}-r{b}-n1.parquet",
                            crate::ingest::hour_dir(hour),
                            hour + 1800 + b * 60,
                            hour + 1860 + b * 60
                        );
                        let raw_key = format!(
                            "processed/request/{}window={}-{}-r{b}-n1.parquet",
                            crate::ingest::hour_dir(hour),
                            hour + 1800 + b * 60,
                            hour + 1860 + b * 60
                        );
                        let files = if (is_oob && oob_empty)
                            || (!is_oob && bundled_empty && !is_unbundled_tail)
                        {
                            Vec::new()
                        } else {
                            want_files.insert(raw_key.clone());
                            vec![Output {
                                key: raw_key,
                                rows: 10,
                                bytes: 1024,
                                ..Default::default()
                            }]
                        };
                        let summaries = if is_oob || is_unbundled_tail {
                            if hour + 1860 + b * 60 > from && hour + 1800 + b * 60 < to {
                                want_summaries.insert(sum_key.clone());
                            }
                            vec![Output {
                                key: sum_key,
                                rows: 10,
                                bytes: 512,
                                ..Default::default()
                            }]
                        } else {
                            Vec::new()
                        };
                        let blk_key = hashed_key(&format!(
                            "oob-{oob_empty}-{oob_multi_block}-{bundled_empty}-{unbundled_tail}-{day}-{h}-{b}"
                        ));
                        let blk = Block {
                            version: VERSION,
                            service_id: svc.service_id.clone(),
                            generation: 1,
                            hour,
                            previous: prev,
                            files,
                            summaries,
                            replaces: Vec::new(),
                            committed_at: BTreeMap::new(),
                        };
                        objs.insert(blk_key.clone(), serde_json::to_vec(&blk).unwrap());
                        prev = Some(Reference {
                            key: blk_key,
                            generation: 1,
                        });
                    }
                    hours.insert(hour, prev.unwrap());
                    if (is_oob && oob_empty) || (!is_oob && bundled_empty && !is_unbundled_tail) {
                        empty_raw_hours.insert(hour);
                    }
                    if !is_unbundled_tail {
                        let hb_file = format!(
                            "processed/summary_bundle/request/{}hour_bundle={h:02}-c100-n100-h{hour:016x}.parquet",
                            crate::ingest::day_dir(day)
                        );
                        if hour >= from && hour + 3600 <= to {
                            want_summaries.insert(hb_file.clone());
                        }
                        let cov_key = hashed_key(&format!(
                            "oob-hb-{oob_empty}-{oob_multi_block}-{bundled_empty}-{unbundled_tail}-{day}-{h}"
                        ));
                        let cov_windows: BTreeSet<String> = (0..20)
                            .map(|i| {
                                format!(
                                    "processed/request/{}summary={}-{}-r{i}-n1.parquet",
                                    crate::ingest::hour_dir(hour),
                                    hour + i * 60,
                                    hour + (i + 1) * 60
                                )
                            })
                            .collect();
                        let cov = bundles::Coverage {
                            file: Output {
                                key: hb_file,
                                rows: 100,
                                bytes: 512,
                                ..Default::default()
                            },
                            start: hour,
                            end: hour + 3600,
                            windows: cov_windows,
                            hours: BTreeMap::new(),
                            hour_window_counts: BTreeMap::new(),
                            built_generation: 1,
                            summary_index: None,
                        };
                        objs.insert(cov_key.clone(), serde_json::to_vec(&cov).unwrap());
                        head_hb.insert(
                            hour,
                            Reference {
                                key: cov_key,
                                generation: 1,
                            },
                        );
                    }
                    summary_counts.insert(hour, if is_oob || is_unbundled_tail { 100 } else { 20 });
                }
                let dk = hashed_key(&format!(
                    "oob-day-{oob_empty}-{oob_multi_block}-{bundled_empty}-{unbundled_tail}-{day}"
                ));
                let d = Day {
                    version: VERSION,
                    service_id: Some(svc.service_id.clone()),
                    hours,
                    summary_counts,
                    empty_raw_hours,
                    ..Default::default()
                };
                objs.insert(dk.clone(), serde_json::to_vec(&d).unwrap());
                head_days.insert(day, dk);
            }
            let head = Head {
                version: VERSION,
                generation: 1,
                days: head_days,
                hour_bundles: head_hb,
                recent: vec![super::super::Event {
                    cursor: "1".into(),
                    generation: 1,
                    committed_at: None,
                    manifest: None,
                }],
                ..Default::default()
            };
            let rt = CachingRt {
                now: (day1 + 25 * 3600) as u64,
                kv: RefCell::new(BTreeMap::from([(
                    WATERMARK_KEY.into(),
                    json!({ "catalog": head }),
                )])),
                objects: RefCell::new(objs),
                remaining: Cell::new(32),
                gets: RefCell::new(Vec::new()),
                cache: RefCell::new(BTreeMap::new()),
            };
            (rt, want_files, want_summaries)
        };
        fn make_store<'a>(rt: &'a CachingRt, svc: &'a Service) -> Store<'a, CachingRt> {
            Store {
                runtime: rt,
                service: svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            }
        }
        let drain_forks = |rt: &CachingRt, tokens: Vec<String>| {
            let (mut got_f, mut got_s) = (BTreeSet::new(), BTreeSet::new());
            for tok in tokens {
                rt.remaining.set(32);
                let mut cur = Some(tok);
                while let Some(c) = cur {
                    let p = pinned_page_precise(
                        &make_store(rt, &svc),
                        from,
                        to,
                        false,
                        true,
                        Some(&c),
                        None,
                        (from, to),
                    )
                    .unwrap();
                    for v in p.files {
                        assert!(got_f.insert(v["key"].as_str().unwrap().to_owned()));
                    }
                    for v in p.summaries {
                        assert!(got_s.insert(v["key"].as_str().unwrap().to_owned()));
                    }
                    cur = p.next;
                }
            }
            (got_f, got_s)
        };

        // (a) 21 bundled non-empty hours + 2 oob straddle/leading hours (hour_bundle + empty_raw,
        // single-block, summary_counts = 200 > 128) yields 2 forks (matching est_reads), not 8,
        // and caches probed head blocks so forks never re-GET them.
        let (rt_a, want_f_a, want_s_a) = build(true, false, false, false);
        let Start::Forks { tokens: tok_a, .. } =
            forked_page(&make_store(&rt_a, &svc), from, to, false, true, (from, to)).unwrap()
        else {
            panic!("expected Start::Forks for 21 bundled non-empty + 2 oob bundled empty hours");
        };
        assert_eq!(tok_a.len(), 2);
        let (got_f_a, got_s_a) = drain_forks(&rt_a, tok_a);
        assert_eq!((got_f_a, got_s_a), (want_f_a, want_s_a));
        let gets_a = rt_a.gets.borrow();
        let obj_gets_a: Vec<&str> = gets_a
            .iter()
            .map(String::as_str)
            .filter(|k| !k.contains("/forks-"))
            .collect();
        assert_eq!(
            obj_gets_a.len(),
            obj_gets_a.iter().collect::<BTreeSet<_>>().len()
        );

        // (b) Multi-block oob straddle/leading hours still fork proportionally (2, not 8).
        let (rt_b, want_f_b, want_s_b) = build(true, true, false, false);
        let Start::Forks { tokens: tok_b, .. } =
            forked_page(&make_store(&rt_b, &svc), from, to, false, true, (from, to)).unwrap()
        else {
            panic!("expected Start::Forks for 2 multi-block oob bundled empty hours");
        };
        assert_eq!(tok_b.len(), 2);
        assert_eq!(drain_forks(&rt_b, tok_b), (want_f_b, want_s_b));

        // (c) 21 bundled empty-raw hours + 2 oob bundled empty single-block hours stays inline
        // (est_reads = 23 <= MAX_BUNDLED_SHARD_CALLS) with 0 duplicate GETs.
        let (rt_c, want_f_c, want_s_c) = build(true, false, true, false);
        let Start::Page(page_c) =
            forked_page(&make_store(&rt_c, &svc), from, to, false, true, (from, to)).unwrap()
        else {
            panic!(
                "expected inline Start::Page for 21 bundled empty + 2 oob empty single-block hours"
            );
        };
        assert!(page_c.next.is_none());
        let got_f_c: BTreeSet<_> = page_c
            .files
            .into_iter()
            .map(|v| v["key"].as_str().unwrap().to_owned())
            .collect();
        let got_s_c: BTreeSet<_> = page_c
            .summaries
            .into_iter()
            .map(|v| v["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!((got_f_c, got_s_c), (want_f_c, want_s_c));
        let gets_c = rt_c.gets.borrow();
        assert_eq!(gets_c.len(), gets_c.iter().collect::<BTreeSet<_>>().len());

        // (d) 2 genuinely unbundled single-block hours (200 summaries <= FILES_PAGE) probe to 2 forks
        // matching est_reads instead of over-forking to MAX_HOUR_FORKS.
        let (rt_d, _, _) = build(true, false, false, true);
        let Start::Forks { tokens: tok_d, .. } =
            forked_page(&make_store(&rt_d, &svc), from, to, false, true, (from, to)).unwrap()
        else {
            panic!("expected Start::Forks for 2 genuinely unbundled heavy hours");
        };
        assert_eq!(tok_d.len(), 2);
    }

    #[test]
    fn raw_fork_keeps_single_block_unbundled_dashboard_24h_inline_and_forks_large() {
        use crate::shell::{CoreCacheEntry, CoreCacheError};
        use std::cell::Cell;

        struct CountingCacheRt {
            now: u64,
            kv: RefCell<BTreeMap<String, Value>>,
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            remaining: Cell<u32>,
            gets: RefCell<Vec<String>>,
            cache: RefCell<BTreeMap<String, Vec<u8>>>,
        }
        impl SetupStores for CountingCacheRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                Ok(true)
            }
            fn state_linked(&self) -> Result<bool, String> {
                Ok(true)
            }
        }
        impl Runtime for CountingCacheRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn now(&self) -> u64 {
                self.now
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                Ok(self.kv.borrow().get(key).map(|v| Record {
                    generation: "1".into(),
                    value: v.clone(),
                }))
            }
            fn admin_get_fresh(&self, key: &str, _: &str) -> Result<Option<Record>, String> {
                self.admin_get(key)
            }
            fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
                Ok(true)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                let key = request.key.trim_start_matches('/');
                match request.method {
                    "GET" => {
                        self.gets.borrow_mut().push(key.to_owned());
                        match self.objects.borrow().get(key) {
                            Some(body) => Ok(FosResponse {
                                status: 200,
                                body: body.clone(),
                                cdn_cache: None,
                                retry_after: None,
                            }),
                            None => Ok(FosResponse {
                                status: 404,
                                body: Vec::new(),
                                cdn_cache: None,
                                retry_after: None,
                            }),
                        }
                    }
                    "PUT" => {
                        self.objects
                            .borrow_mut()
                            .insert(key.to_owned(), request.body.to_vec());
                        Ok(FosResponse {
                            status: 200,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        })
                    }
                    other => Err(format!("unexpected fos method: {other}")),
                }
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                use md5::{Digest, Md5};
                let etag =
                    (request.method == "PUT").then(|| hex::encode(Md5::digest(&request.body)));
                let resp = self.admin_fos(request)?;
                Ok((resp, etag))
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn core_cache_put(
                &self,
                key: &str,
                _surrogate_keys: &[&str],
                _ttl: std::time::Duration,
                body: Vec<u8>,
                _meta: Vec<u8>,
            ) -> Result<(), CoreCacheError> {
                self.cache.borrow_mut().insert(key.to_owned(), body);
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                Ok(self
                    .cache
                    .borrow()
                    .get(key)
                    .map(|b| (b.clone(), Vec::new())))
            }
        }

        let svc = test_service();
        let day0 = day_start(BASE);
        let day1 = day0 + 86_400;
        let from = day0 + 23 * 3600;
        let to = day1 + 24 * 3600;
        let hashed_key = |seed: &str| {
            format!(
                "processed/_catalog/{}.json",
                compute_common::crypto::sha256_hex(seed.as_bytes())
            )
        };
        let build = |summaries_per_hour: usize, multi_block_hours: &[i64]| {
            let mut objs = BTreeMap::new();
            let mut head_days = BTreeMap::new();
            let mut want_files = BTreeSet::new();
            let mut want_summaries = BTreeSet::new();
            for (day, hrs) in [(day0, 23..24i64), (day1, 0..24i64)] {
                let mut hours = BTreeMap::new();
                let mut summary_counts = BTreeMap::new();
                for h in hrs {
                    let hour = day + h * 3600;
                    let idx_hr = (hour - from) / 3600;
                    let is_multi = multi_block_hours.contains(&idx_hr);
                    let f0 = format!(
                        "processed/request/{}window={hour}-{}-r0-n1.parquet",
                        crate::ingest::hour_dir(hour),
                        hour + 1800
                    );
                    let f1 = format!(
                        "processed/request/{}window={}-{}-r1-n1.parquet",
                        crate::ingest::hour_dir(hour),
                        hour + 1800,
                        hour + 3600
                    );
                    want_files.insert(f0.clone());
                    want_files.insert(f1.clone());
                    let sums: Vec<Output> = (0..summaries_per_hour)
                        .map(|i| {
                            let a = hour + (i as i64) * 60;
                            let k = format!(
                                "processed/summary/request/{}summary={a}-{}-p1s{i}-n1.parquet",
                                crate::ingest::hour_dir(hour),
                                a + 60
                            );
                            want_summaries.insert(k.clone());
                            Output {
                                key: k,
                                rows: 1,
                                bytes: 128,
                                ..Default::default()
                            }
                        })
                        .collect();
                    let head_ref = if is_multi {
                        let prev_key = hashed_key(&format!("u24-p-{summaries_per_hour}-{idx_hr}"));
                        let prev_blk = Block {
                            version: VERSION,
                            service_id: svc.service_id.clone(),
                            generation: 1,
                            hour,
                            previous: None,
                            files: vec![Output {
                                key: f0,
                                rows: 10,
                                bytes: 1024,
                                ..Default::default()
                            }],
                            summaries: sums[..summaries_per_hour / 2].to_vec(),
                            replaces: Vec::new(),
                            committed_at: BTreeMap::new(),
                        };
                        objs.insert(prev_key.clone(), serde_json::to_vec(&prev_blk).unwrap());
                        let head_key = hashed_key(&format!("u24-h-{summaries_per_hour}-{idx_hr}"));
                        let head_blk = Block {
                            version: VERSION,
                            service_id: svc.service_id.clone(),
                            generation: 1,
                            hour,
                            previous: Some(Reference {
                                key: prev_key,
                                generation: 1,
                            }),
                            files: vec![Output {
                                key: f1,
                                rows: 10,
                                bytes: 1024,
                                ..Default::default()
                            }],
                            summaries: sums[summaries_per_hour / 2..].to_vec(),
                            replaces: Vec::new(),
                            committed_at: BTreeMap::new(),
                        };
                        objs.insert(head_key.clone(), serde_json::to_vec(&head_blk).unwrap());
                        Reference {
                            key: head_key,
                            generation: 1,
                        }
                    } else {
                        let head_key = hashed_key(&format!("u24-s-{summaries_per_hour}-{idx_hr}"));
                        let head_blk = Block {
                            version: VERSION,
                            service_id: svc.service_id.clone(),
                            generation: 1,
                            hour,
                            previous: None,
                            files: vec![
                                Output {
                                    key: f0,
                                    rows: 10,
                                    bytes: 1024,
                                    ..Default::default()
                                },
                                Output {
                                    key: f1,
                                    rows: 10,
                                    bytes: 1024,
                                    ..Default::default()
                                },
                            ],
                            summaries: sums,
                            replaces: Vec::new(),
                            committed_at: BTreeMap::new(),
                        };
                        objs.insert(head_key.clone(), serde_json::to_vec(&head_blk).unwrap());
                        Reference {
                            key: head_key,
                            generation: 1,
                        }
                    };
                    hours.insert(hour, head_ref);
                    summary_counts.insert(hour, summaries_per_hour as u64);
                }
                let dk = hashed_key(&format!(
                    "u24-d-{summaries_per_hour}-{multi_block_hours:?}-{day}"
                ));
                let d = Day {
                    version: VERSION,
                    service_id: Some(svc.service_id.clone()),
                    hours,
                    summary_counts,
                    ..Default::default()
                };
                objs.insert(dk.clone(), serde_json::to_vec(&d).unwrap());
                head_days.insert(day, dk);
            }
            let head = Head {
                version: VERSION,
                generation: 1,
                days: head_days,
                recent: vec![super::super::Event {
                    cursor: "1".into(),
                    generation: 1,
                    committed_at: None,
                    manifest: None,
                }],
                ..Default::default()
            };
            let rt = CountingCacheRt {
                now: (to + 3600) as u64,
                kv: RefCell::new(BTreeMap::from([(
                    WATERMARK_KEY.into(),
                    json!({ "catalog": head }),
                )])),
                objects: RefCell::new(objs),
                remaining: Cell::new(32),
                gets: RefCell::new(Vec::new()),
                cache: RefCell::new(BTreeMap::new()),
            };
            (rt, want_files, want_summaries)
        };
        fn make_store<'a>(rt: &'a CountingCacheRt, svc: &'a Service) -> Store<'a, CountingCacheRt> {
            Store {
                runtime: rt,
                service: svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            }
        }

        // 1) 25 single-block unbundled hours (50 raw files, 300 summaries <= FILES_PAGE) stay inline.
        let (rt_inline, want_f, want_s) = build(12, &[]);
        let Start::Page(page) = forked_page(
            &make_store(&rt_inline, &svc),
            from,
            to,
            false,
            true,
            (from, to),
        )
        .unwrap() else {
            panic!(
                "expected inline Start::Page for 25 single-block unbundled hours (300 summaries)"
            );
        };
        assert!(page.next.is_none());
        let got_f: BTreeSet<_> = page
            .files
            .iter()
            .map(|v| v["key"].as_str().unwrap().to_owned())
            .collect();
        let got_s: BTreeSet<_> = page
            .summaries
            .iter()
            .map(|v| v["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(got_f, want_f);
        assert_eq!(got_s, want_s);
        let gets = rt_inline.gets.borrow();
        assert_eq!(gets.len(), 2 + 25);
        assert_eq!(gets.len(), gets.iter().collect::<BTreeSet<_>>().len());

        // 2) Same 300 summaries with 2 multi-block hours forks into 3 shards (1h day0 + 2x day1), not 7.
        let (rt_multi, _, _) = build(12, &[4, 19]);
        let Start::Forks {
            tokens: tok_multi, ..
        } = forked_page(
            &make_store(&rt_multi, &svc),
            from,
            to,
            false,
            true,
            (from, to),
        )
        .unwrap()
        else {
            panic!("expected Start::Forks for 2 multi-block unbundled hours");
        };
        assert_eq!(tok_multi.len(), 3);

        // 3) Single-block hours exceeding FILES_PAGE (25 * 25 = 625 > 500) still fork without probing.
        let (rt_big, _, _) = build(25, &[]);
        let Start::Forks {
            tokens: tok_big, ..
        } = forked_page(
            &make_store(&rt_big, &svc),
            from,
            to,
            false,
            true,
            (from, to),
        )
        .unwrap()
        else {
            panic!("expected Start::Forks when unbundled summaries exceed FILES_PAGE");
        };
        assert_eq!(tok_big.len(), 7);
        assert_eq!(rt_big.gets.borrow().len(), 2); // 2 day indexes only; no head-block probing
    }

    #[test]
    fn partial_hours_emit_wholly_inside_sub_bundles_plus_edge_windows() {
        use crate::ingest::bundle::quarter_bundle_key;
        let day = BASE - BASE.rem_euclid(86_400);
        let h07 = day + 7 * 3600;
        let h13 = day + 13 * 3600;
        let svc = test_service();
        let rt = MockRt {
            now: day as u64 + 86_400,
            kv: RefCell::new(BTreeMap::new()),
            objects: RefCell::new(BTreeMap::new()),
        };

        let mut day_index = Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            ..Default::default()
        };
        let mut sub_bundles = BTreeMap::new();
        for hour in [h07, h13] {
            let mut summaries = Vec::new();
            let mut q_lists: [Vec<String>; 4] = Default::default();
            for m in 0..60i64 {
                let a = hour + m * 60;
                let key = format!(
                    "processed/summary/request/{}hour={:02}/summary={a}-{}-0.parquet",
                    crate::ingest::bundle::day_dir(hour),
                    hour.rem_euclid(86_400) / 3600,
                    a + 60
                );
                let q = (m / 15) as usize;
                q_lists[q].push(key.clone());
                summaries.push(Output {
                    key,
                    rows: 10,
                    bytes: 100,
                    ..Default::default()
                });
            }
            // Add a window straddling quarter 0/1 boundary in h07 (07:14-07:16).
            let straddler = format!(
                "processed/summary/request/{}hour=07/summary={}-{}-s.parquet",
                crate::ingest::bundle::day_dir(h07),
                h07 + 14 * 60,
                h07 + 16 * 60
            );
            if hour == h07 {
                summaries.push(Output {
                    key: straddler,
                    rows: 5,
                    bytes: 50,
                    ..Default::default()
                });
            }
            let block = Block {
                version: VERSION,
                service_id: svc.service_id.clone(),
                generation: 1,
                hour,
                previous: None,
                files: Vec::new(),
                summaries,
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            };
            let b_bytes = serde_json::to_vec(&block).unwrap();
            let b_key = format!(
                "processed/_catalog/{}.json",
                compute_common::crypto::sha256_hex(&b_bytes)
            );
            rt.objects.borrow_mut().insert(b_key.clone(), b_bytes);
            day_index.hours.insert(
                hour,
                Reference {
                    key: b_key,
                    generation: 1,
                },
            );
            day_index
                .summary_counts
                .insert(hour, if hour == h07 { 61 } else { 60 });
            for (q_idx, q_wins) in q_lists.iter().enumerate() {
                let q_start = hour + (q_idx as i64) * 900;
                let file_key =
                    quarter_bundle_key("processed/summary_bundle/request/", q_start, q_wins);
                let cov = bundles::Coverage {
                    file: Output {
                        key: file_key,
                        rows: (q_wins.len() * 10) as u64,
                        bytes: 500,
                        ..Default::default()
                    },
                    start: q_start,
                    end: q_start + 900,
                    windows: q_wins.iter().cloned().collect(),
                    hours: BTreeMap::new(),
                    hour_window_counts: BTreeMap::new(),
                    built_generation: 1,
                    summary_index: None,
                };
                let c_bytes = serde_json::to_vec(&cov).unwrap();
                let c_key = format!(
                    "processed/_catalog/{}.json",
                    compute_common::crypto::sha256_hex(&c_bytes)
                );
                rt.objects.borrow_mut().insert(c_key.clone(), c_bytes);
                sub_bundles.insert(
                    q_start,
                    Reference {
                        key: c_key,
                        generation: 1,
                    },
                );
            }
        }
        let d_bytes = serde_json::to_vec(&day_index).unwrap();
        let d_key = format!(
            "processed/_catalog/{}.json",
            compute_common::crypto::sha256_hex(&d_bytes)
        );
        rt.objects.borrow_mut().insert(d_key.clone(), d_bytes);
        let head = Head {
            version: VERSION,
            generation: 2,
            recent: vec![crate::ingest::catalog::Event {
                cursor: String::new(),
                generation: 2,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, d_key)]),
            sub_bundles,
            ..Default::default()
        };
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), json!({ "catalog": head }));
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        // Left edge: 07:02-08:00 -> sub_bundles 07-15, 07-30, 07-45 + 13 edge windows (07:02-07:15) + straddler.
        let left_from = h07 + 2 * 60;
        let left_to = h07 + 3600;
        let left_page = pinned_page_precise(
            &store,
            left_from,
            left_to,
            true,
            false,
            None,
            None,
            (left_from, left_to),
        )
        .unwrap();
        let left_subs: Vec<&str> = left_page
            .files
            .iter()
            .filter(|f| f["key"].as_str().unwrap().contains("sub_bundle="))
            .map(|f| {
                assert_eq!(f["kind"], "hour");
                f["key"].as_str().unwrap()
            })
            .collect();
        assert_eq!(left_subs.len(), 3);
        assert!(left_subs.iter().any(|k| k.contains("sub_bundle=07-15-")));
        assert!(left_subs.iter().any(|k| k.contains("sub_bundle=07-30-")));
        assert!(left_subs.iter().any(|k| k.contains("sub_bundle=07-45-")));
        assert!(left_subs.iter().all(|k| !k.contains("sub_bundle=07-00-")));
        let left_wins: Vec<&str> = left_page
            .files
            .iter()
            .filter(|f| f["kind"] == "window")
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(left_wins.len(), 14);
        assert!(left_wins.iter().any(|k| k.ends_with("-s.parquet")));

        // Right edge: 13:00-13:45 -> sub_bundles 13-00, 13-15, 13-30, zero loose windows.
        let right_to = h13 + 45 * 60;
        let right_page = pinned_page_precise(
            &store,
            h13,
            right_to,
            true,
            false,
            None,
            None,
            (h13, right_to),
        )
        .unwrap();
        assert_eq!(right_page.files.len(), 3);
        assert!(right_page
            .files
            .iter()
            .all(|f| f["kind"] == "hour" && f["key"].as_str().unwrap().contains("sub_bundle=")));
        assert!(right_page
            .files
            .iter()
            .all(|f| !f["key"].as_str().unwrap().contains("sub_bundle=13-45-")));
    }

    #[test]
    fn entry_emits_strong_etag_only_for_verified_md5_and_skips_ambiguous_large_raw() {
        let md5 = "0123456789abcdef0123456789abcdef";
        let upper_md5 = "0123456789ABCDEF0123456789ABCDEF";
        let part_bytes = crate::ingest::compaction::PART_BYTES as u64;
        let raw_key = "processed/request/year=2026/month=12/day=29/hour=06/window=1798524000-1798524060-a1-n10.parquet";
        let bundle_key = "processed/summary_bundle/request/year=2026/month=12/day=29/hour_bundle=06-c60-n600-h0123456789abcdef.parquet";
        let summary_key = "processed/summary/request/year=2026/month=12/day=29/hour=06/summary=1798524000-1798524060-a1-n10.parquet";

        let single = entry(
            &Output {
                key: raw_key.into(),
                bytes: part_bytes,
                rows: 10,
                md5: md5.into(),
                metadata: None,
                footer_len: None,
            },
            7,
        );
        assert_eq!(single["etag"], format!("\"{md5}\""));
        assert_eq!(single["identity"], md5);

        let upper = entry(
            &Output {
                key: raw_key.into(),
                bytes: 128,
                rows: 10,
                md5: upper_md5.into(),
                metadata: None,
                footer_len: None,
            },
            7,
        );
        assert_eq!(upper["etag"], format!("\"{md5}\""));

        let quoted = entry(
            &Output {
                key: raw_key.into(),
                bytes: 128,
                rows: 10,
                md5: format!("\"{md5}\""),
                metadata: None,
                footer_len: None,
            },
            7,
        );
        assert_eq!(quoted["etag"], format!("\"{md5}\""));

        let multipart = entry(
            &Output {
                key: raw_key.into(),
                bytes: part_bytes + 1,
                rows: 10,
                md5: format!("{md5}-2"),
                metadata: None,
                footer_len: None,
            },
            7,
        );
        assert_eq!(multipart["etag"], format!("\"{md5}-2\""));

        // Large raw file with bare 32-hex MD5 could be worker::put_parts whole-body MD5.
        let ambiguous_large_raw = entry(
            &Output {
                key: raw_key.into(),
                bytes: part_bytes + 1,
                rows: 10,
                md5: md5.into(),
                metadata: None,
                footer_len: None,
            },
            7,
        );
        assert!(ambiguous_large_raw.get("etag").is_none());

        // Bundles and window summaries only use single-part put_verified*.
        for always_single in [bundle_key, summary_key] {
            let val = entry(
                &Output {
                    key: always_single.into(),
                    bytes: part_bytes + 1,
                    rows: 10,
                    md5: md5.into(),
                    metadata: None,
                    footer_len: None,
                },
                7,
            );
            assert_eq!(val["etag"], format!("\"{md5}\""));
        }

        let empty = entry(
            &Output {
                key: raw_key.into(),
                bytes: 128,
                rows: 10,
                md5: String::new(),
                metadata: None,
                footer_len: None,
            },
            7,
        );
        assert!(empty.get("etag").is_none());
        assert_eq!(empty["identity"], raw_key);

        for invalid in [
            format!("W/\"{md5}\""),
            format!("w/\"{md5}\""),
            "md5".into(),
            "m0".into(),
            raw_key.into(),
            format!("\"{md5}"),
            format!("{md5}-0"),
            format!("{md5}-10001"),
            format!("{md5}-abc"),
            format!("{md5}-02"),
            format!("{md5}-2-3"),
        ] {
            let val = entry(
                &Output {
                    key: raw_key.into(),
                    bytes: 128,
                    rows: 10,
                    md5: invalid.clone(),
                    metadata: None,
                    footer_len: None,
                },
                7,
            );
            assert!(val.get("etag").is_none(), "expected no etag for {invalid}");
        }
    }

    #[test]
    fn entry_with_summary_index_emits_only_valid_indices() {
        let key = format!(
            "processed/summary_bundle/request/sha256={}/year=2027/month=01/day=15/hour_bundle=08-c1-n1-h11.parquet",
            "a".repeat(64)
        );
        let file = Output {
            key: key.clone(),
            bytes: 500,
            rows: 10,
            md5: "0123456789abcdef0123456789abcdef".into(),
            metadata: None,
            footer_len: None,
        };
        let valid = bundles::SummaryIndex {
            footer_len: 100,
            rg: vec![vec!["overview".into()]],
            rg_bytes: vec![(4, 392)],
            ins_source: Some(vec!["!sampling:unsampled_v2".into()]),
            cols: None,
            rg_cols: None,
        };
        let emitted = entry_with_summary_index(&file, 7, Some(&valid));
        assert_eq!(emitted["summary_index"], json!(valid));

        let stale = bundles::SummaryIndex {
            footer_len: 100,
            rg: vec![vec!["overview".into()]],
            rg_bytes: vec![(4, 400)],
            ins_source: None,
            cols: None,
            rg_cols: None,
        };
        assert!(entry_with_summary_index(&file, 7, Some(&stale))
            .get("summary_index")
            .is_none());

        let partial = Output {
            key: "processed/summary_bundle/request/year=2027/month=01/day=15/hour=08/partial=c1-n1-h0000000000000001.parquet".into(),
            footer_len: Some(100),
            ..file.clone()
        };
        assert!(entry_with_summary_index(&partial, 7, Some(&valid))
            .get("summary_index")
            .is_none());
        assert!(entry_with_summary_index(&partial, 7, None)
            .get("footer_len")
            .is_none());

        let with_footer = Output {
            key: "processed/request/year=2027/month=01/day=15/compact=1-2-c1-n10-h.parquet".into(),
            footer_len: Some(128),
            ..file.clone()
        };
        assert_eq!(
            entry_with_summary_index(&with_footer, 7, None)["footer_len"],
            json!(128)
        );
        assert!(entry_with_summary_index(&file, 7, None)
            .get("footer_len")
            .is_none());
        assert!(entry_with_summary_index(
            &Output {
                footer_len: Some(100),
                ..file.clone()
            },
            7,
            Some(&valid),
        )
        .get("footer_len")
        .is_none());
        for bad_len in [0u64, file.bytes - 11, file.bytes, u64::MAX] {
            let bad = Output {
                footer_len: Some(bad_len),
                ..with_footer.clone()
            };
            assert!(
                entry_with_summary_index(&bad, 7, None)
                    .get("footer_len")
                    .is_none(),
                "bad footer_len={bad_len} must be omitted"
            );
        }
    }

    #[test]
    fn straddling_hour_with_hour_bundle_emits_wholly_inside_sub_bundles_only() {
        use crate::ingest::bundle::{hour_bundle_key, quarter_bundle_key};
        let day = BASE - BASE.rem_euclid(86_400);
        let h06 = day + 6 * 3600;
        let h07 = day + 7 * 3600;
        let h12 = day + 12 * 3600;
        let h13 = day + 13 * 3600;
        let svc = test_service();
        let rt = MockRt {
            now: day as u64 + 86_400,
            kv: RefCell::new(BTreeMap::new()),
            objects: RefCell::new(BTreeMap::new()),
        };

        let mut day_index = Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            ..Default::default()
        };
        let mut hour_bundles = BTreeMap::new();
        let mut sub_bundles = BTreeMap::new();
        for hour in [h06, h07, h12, h13] {
            let mut summaries = Vec::new();
            let mut raw_files = Vec::new();
            let mut q_lists: [Vec<String>; 4] = Default::default();
            let mut all_wins = Vec::new();
            for m in 0..60i64 {
                let a = hour + m * 60;
                let h_num = hour.rem_euclid(86_400) / 3600;
                let key = format!(
                    "processed/summary/request/{}hour={h_num:02}/summary={a}-{}-0.parquet",
                    crate::ingest::bundle::day_dir(hour),
                    a + 60
                );
                q_lists[(m / 15) as usize].push(key.clone());
                all_wins.push(key.clone());
                summaries.push(Output {
                    key,
                    rows: 10,
                    bytes: 100,
                    md5: "0123456789abcdef0123456789abcdef".into(),
                    ..Default::default()
                });
                raw_files.push(Output {
                    key: format!(
                        "processed/request/{}hour={h_num:02}/window={a}-{}-0.parquet",
                        crate::ingest::bundle::day_dir(hour),
                        a + 60
                    ),
                    rows: 10,
                    bytes: 100,
                    md5: "fedcba9876543210fedcba9876543210".into(),
                    ..Default::default()
                });
            }
            let block = Block {
                version: VERSION,
                service_id: svc.service_id.clone(),
                generation: 1,
                hour,
                previous: None,
                files: raw_files,
                summaries,
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            };
            let b_bytes = serde_json::to_vec(&block).unwrap();
            let b_key = format!(
                "processed/_catalog/{}.json",
                compute_common::crypto::sha256_hex(&b_bytes)
            );
            rt.objects.borrow_mut().insert(b_key.clone(), b_bytes);
            day_index.hours.insert(
                hour,
                Reference {
                    key: b_key,
                    generation: 1,
                },
            );
            day_index.summary_counts.insert(hour, 60);

            let hb_key = hour_bundle_key("processed/summary_bundle/request/", hour, &all_wins);
            let hcov = bundles::Coverage {
                file: Output {
                    key: hb_key,
                    rows: 600,
                    bytes: 2000,
                    md5: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                    ..Default::default()
                },
                start: hour,
                end: hour + 3600,
                windows: all_wins.into_iter().collect(),
                hours: BTreeMap::new(),
                hour_window_counts: BTreeMap::new(),
                built_generation: 1,
                summary_index: None,
            };
            let hc_bytes = serde_json::to_vec(&hcov).unwrap();
            let hc_key = format!(
                "processed/_catalog/{}.json",
                compute_common::crypto::sha256_hex(&hc_bytes)
            );
            rt.objects.borrow_mut().insert(hc_key.clone(), hc_bytes);
            hour_bundles.insert(
                hour,
                Reference {
                    key: hc_key,
                    generation: 1,
                },
            );

            for (q_idx, q_wins) in q_lists.iter().enumerate() {
                let q_start = hour + (q_idx as i64) * 900;
                let file_key =
                    quarter_bundle_key("processed/summary_bundle/request/", q_start, q_wins);
                let cov = bundles::Coverage {
                    file: Output {
                        key: file_key,
                        rows: 150,
                        bytes: 500,
                        md5: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into(),
                        ..Default::default()
                    },
                    start: q_start,
                    end: q_start + 900,
                    windows: q_wins.iter().cloned().collect(),
                    hours: BTreeMap::new(),
                    hour_window_counts: BTreeMap::new(),
                    built_generation: 1,
                    summary_index: None,
                };
                let c_bytes = serde_json::to_vec(&cov).unwrap();
                let c_key = format!(
                    "processed/_catalog/{}.json",
                    compute_common::crypto::sha256_hex(&c_bytes)
                );
                rt.objects.borrow_mut().insert(c_key.clone(), c_bytes);
                sub_bundles.insert(
                    q_start,
                    Reference {
                        key: c_key,
                        generation: 1,
                    },
                );
            }
        }
        let d_bytes = serde_json::to_vec(&day_index).unwrap();
        let d_key = format!(
            "processed/_catalog/{}.json",
            compute_common::crypto::sha256_hex(&d_bytes)
        );
        rt.objects.borrow_mut().insert(d_key.clone(), d_bytes);
        let head = Head {
            version: VERSION,
            generation: 2,
            recent: vec![crate::ingest::catalog::Event {
                cursor: String::new(),
                generation: 2,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, d_key)]),
            hour_bundles,
            sub_bundles,
            ..Default::default()
        };
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), json!({ "catalog": head }));
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };

        // Left straddle [06:15, 08:00): h06 emits sub_bundles 06-15, 06-30, 06-45 (not hour_bundle,
        // not 06-00, zero loose windows); enclosed h07 emits only hour_bundle=07 (zero sub_bundles).
        for include_inline in [false, true] {
            let from = h06 + 15 * 60;
            let to = h07 + 3600;
            let p = pinned_page_precise(
                &store,
                from,
                to,
                !include_inline,
                include_inline,
                None,
                None,
                (from, to),
            )
            .unwrap();
            let items = if include_inline {
                &p.summaries
            } else {
                &p.files
            };
            let keys: Vec<&str> = items.iter().map(|f| f["key"].as_str().unwrap()).collect();
            assert_eq!(keys.len(), 4, "keys={keys:?}");
            assert!(keys.iter().any(|k| k.contains("sub_bundle=06-15-")));
            assert!(keys.iter().any(|k| k.contains("sub_bundle=06-30-")));
            assert!(keys.iter().any(|k| k.contains("sub_bundle=06-45-")));
            assert!(keys.iter().any(|k| k.contains("hour_bundle=07-")));
            assert!(keys.iter().all(|k| !k.contains("hour_bundle=06-")));
            assert!(keys.iter().all(|k| !k.contains("sub_bundle=06-00-")));
            assert!(keys.iter().all(|k| !k.contains("sub_bundle=07-")));
        }

        // Right straddle [12:00, 13:45): enclosed h12 emits only hour_bundle=12;
        // straddling h13 emits sub_bundles 13-00, 13-15, 13-30 (zero loose windows).
        let r_from = h12;
        let r_to = h13 + 45 * 60;
        let r_page = pinned_page_precise(
            &store,
            r_from,
            r_to,
            true,
            false,
            None,
            None,
            (r_from, r_to),
        )
        .unwrap();
        let r_keys: Vec<&str> = r_page
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(r_keys.len(), 4, "r_keys={r_keys:?}");
        assert!(r_keys.iter().any(|k| k.contains("hour_bundle=12-")));
        assert!(r_keys.iter().any(|k| k.contains("sub_bundle=13-00-")));
        assert!(r_keys.iter().any(|k| k.contains("sub_bundle=13-15-")));
        assert!(r_keys.iter().any(|k| k.contains("sub_bundle=13-30-")));
        assert!(r_keys.iter().all(|k| !k.contains("hour_bundle=13-")));
        assert!(r_keys.iter().all(|k| !k.contains("sub_bundle=13-45-")));

        // Sub-quarter tail straddle [06:46, 08:00): no 15-min sub_bundle fits [06:46, 07:00),
        // so h06 emits only the 14 loose windows and h07 emits only hour_bundle=07.
        let t_from = h06 + 46 * 60;
        let t_to = h07 + 3600;
        let t_page = pinned_page_precise(
            &store,
            t_from,
            t_to,
            true,
            false,
            None,
            None,
            (t_from, t_to),
        )
        .unwrap();
        let t_keys: Vec<&str> = t_page
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(t_keys.len(), 15, "t_keys={t_keys:?}");
        assert!(t_keys.iter().all(|k| !k.contains("hour_bundle=06-")));
        assert!(t_keys.iter().all(|k| !k.contains("sub_bundle=")));
        assert_eq!(
            t_keys.iter().filter(|k| k.contains("/summary=")).count(),
            14
        );
        assert_eq!(
            t_keys
                .iter()
                .filter(|k| k.contains("hour_bundle=07-"))
                .count(),
            1
        );
    }

    #[test]
    fn unbundled_multi_day_summary_walk_prefetches_hour_bundles_in_one_batch() {
        use crate::shell::{CoreCacheEntry, CoreCacheError};
        use std::cell::Cell;

        struct ConcurrentCovRt {
            inner: MockRt,
            remaining: Cell<u32>,
            batches: RefCell<Vec<Vec<String>>>,
            cache: RefCell<BTreeMap<String, Vec<u8>>>,
            cache_puts: Cell<u32>,
        }
        impl SetupStores for ConcurrentCovRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.inner.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.inner.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for ConcurrentCovRt {
            fn config(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.config(name)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.inner.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.inner.random()
            }
            fn now(&self) -> u64 {
                self.inner.now()
            }
            fn checks(&self, r: bool) -> Result<Value, String> {
                self.inner.checks(r)
            }
            fn versions(&self) -> Result<Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_get_fresh(&self, key: &str, token: &str) -> Result<Option<Record>, String> {
                self.inner.admin_get_fresh(key, token)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.inner.admin_cas(k, g, v)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_fos_concurrent(&self) -> bool {
                true
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(48)
            }
            fn linear_memory_high_water_bytes(&self) -> Option<u64> {
                Some(64 * 1024 * 1024)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                self.remaining.set(self.remaining.get().saturating_sub(1));
                self.inner.admin_fos(request)
            }
            fn admin_fos_many(
                &self,
                requests: Vec<FosRequest<'_>>,
            ) -> Vec<Result<FosResponse, String>> {
                self.batches.borrow_mut().push(
                    requests
                        .iter()
                        .map(|r| r.key.trim_start_matches('/').to_owned())
                        .collect(),
                );
                requests.into_iter().map(|r| self.admin_fos(r)).collect()
            }
            fn core_cache_put(
                &self,
                key: &str,
                _surrogate_keys: &[&str],
                _ttl: std::time::Duration,
                body: Vec<u8>,
                _meta: Vec<u8>,
            ) -> Result<(), CoreCacheError> {
                self.cache_puts.set(self.cache_puts.get() + 1);
                self.cache.borrow_mut().insert(key.to_owned(), body);
                Ok(())
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                Ok(self
                    .cache
                    .borrow()
                    .get(key)
                    .map(|b| (b.clone(), Vec::new())))
            }
        }

        let svc = test_service();
        let day0 = day_start(BASE);
        let mut objects = BTreeMap::new();
        let mut days = BTreeMap::new();
        let mut hour_bundles = BTreeMap::new();
        let mut hb_keys = Vec::new();
        let mut expected_files = BTreeSet::new();

        for d_idx in 0..5i64 {
            let day = day0 + d_idx * 86_400;
            let mut hours = BTreeMap::new();
            let mut summary_counts = BTreeMap::new();
            for h_idx in 0..3i64 {
                let hour = day + h_idx * 3600;
                let win_key = format!(
                    "processed/summary/request/{}summary={}-{}-p1s0-n10.parquet",
                    crate::ingest::hour_dir(hour),
                    hour,
                    hour + 60
                );
                let hb_file = format!(
                    "processed/summary_bundle/request/{}hour_bundle={:02}-c1-n10-h{:016x}.parquet",
                    crate::ingest::day_dir(day),
                    h_idx,
                    hour
                );
                let cov = bundles::Coverage {
                    file: Output {
                        key: hb_file.clone(),
                        rows: 10,
                        bytes: 512,
                        ..Default::default()
                    },
                    start: hour,
                    end: hour + 3600,
                    windows: BTreeSet::from([win_key.clone()]),
                    hours: BTreeMap::new(),
                    hour_window_counts: BTreeMap::new(),
                    built_generation: 1,
                    summary_index: None,
                };
                let cov_bytes = serde_json::to_vec(&cov).unwrap();
                let cov_key = format!(
                    "processed/_catalog/{}.json",
                    compute_common::crypto::sha256_hex(&cov_bytes)
                );
                objects.insert(cov_key.clone(), cov_bytes);
                hour_bundles.insert(
                    hour,
                    Reference {
                        key: cov_key.clone(),
                        generation: 1,
                    },
                );
                hb_keys.push(cov_key);
                expected_files.insert(hb_file);

                let block = Block {
                    version: VERSION,
                    service_id: svc.service_id.clone(),
                    generation: 1,
                    hour,
                    previous: None,
                    files: Vec::new(),
                    summaries: vec![Output {
                        key: win_key,
                        rows: 10,
                        bytes: 128,
                        ..Default::default()
                    }],
                    replaces: Vec::new(),
                    committed_at: BTreeMap::new(),
                };
                let block_bytes = serde_json::to_vec(&block).unwrap();
                let block_key = format!(
                    "processed/_catalog/{}.json",
                    compute_common::crypto::sha256_hex(&block_bytes)
                );
                objects.insert(block_key.clone(), block_bytes);
                hours.insert(
                    hour,
                    Reference {
                        key: block_key,
                        generation: 1,
                    },
                );
                summary_counts.insert(hour, 1);
            }
            let day_index = Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours,
                summary_counts,
                ..Default::default()
            };
            let day_bytes = serde_json::to_vec(&day_index).unwrap();
            let day_key = format!(
                "processed/_catalog/{}.json",
                compute_common::crypto::sha256_hex(&day_bytes)
            );
            objects.insert(day_key.clone(), day_bytes);
            days.insert(day, day_key);
        }

        // Add a 6th day with an in-bounds day_bundle whose hour_bundle must NOT be prefetched.
        let day5 = day0 + 5 * 86_400;
        let db_skip_hb = "processed/_catalog/skip-day-bundle-hb.json".to_owned();
        let mut head_day_bundles = BTreeMap::new();
        let mut head_hour_bundles = hour_bundles.clone();
        head_hour_bundles.insert(
            day5,
            Reference {
                key: db_skip_hb.clone(),
                generation: 1,
            },
        );
        head_day_bundles.insert(
            day5,
            Reference {
                key: "processed/_catalog/day5-db.json".to_owned(),
                generation: 1,
            },
        );
        let mut upcoming_state = initial(
            Head {
                version: VERSION,
                generation: 1,
                days: days.clone(),
                hour_bundles: head_hour_bundles,
                day_bundles: head_day_bundles,
                ..Default::default()
            },
            svc.service_id.clone(),
            day0,
            day5 + 86_400,
            true,
            BASE as u64,
        );
        upcoming_state
            .days
            .push((day5, "processed/_catalog/day5.json".into()));
        upcoming_state.summary_bounds = Some((day0, day5 + 86_400));
        upcoming_state.day_bundle_ready = true;
        upcoming_state.day = 0;
        let upcoming_keys: Vec<String> = upcoming(&upcoming_state, false, (day0, day5 + 86_400))
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert!(!upcoming_keys.contains(&db_skip_hb));
        for hb_key in &hb_keys {
            assert!(
                upcoming_keys.contains(hb_key),
                "missing {hb_key} in {upcoming_keys:?}"
            );
        }

        // Non-summary upcoming() must not emit future days' hour bundles.
        upcoming_state.summary = false;
        let raw_upcoming_keys: Vec<String> = upcoming(&upcoming_state, true, (day0, day5 + 86_400))
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert!(!raw_upcoming_keys.contains(&hb_keys[0]));

        // skip_hours excludes matching future-day hours conservatively.
        upcoming_state.summary = true;
        upcoming_state.skip_hours.insert(day0, 1);
        let skipped_upcoming_keys: Vec<String> =
            upcoming(&upcoming_state, false, (day0, day5 + 86_400))
                .into_iter()
                .map(|(k, _)| k)
                .collect();
        assert!(!skipped_upcoming_keys.contains(&hb_keys[0]));
        assert!(skipped_upcoming_keys.contains(&hb_keys[1]));

        let head = Head {
            version: VERSION,
            generation: 1,
            days,
            hour_bundles,
            recent: vec![super::super::Event {
                cursor: "1".into(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            ..Default::default()
        };
        let end = day0 + 5 * 86_400;
        let rt = ConcurrentCovRt {
            inner: MockRt {
                now: end as u64,
                kv: RefCell::new(BTreeMap::from([(
                    WATERMARK_KEY.into(),
                    json!({ "catalog": head }),
                )])),
                objects: RefCell::new(objects),
            },
            remaining: Cell::new(32),
            batches: RefCell::new(Vec::new()),
            cache: RefCell::new(BTreeMap::new()),
            cache_puts: Cell::new(0),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };

        let cold =
            pinned_page_precise(&store, day0, end, true, false, None, None, (day0, end)).unwrap();
        assert!(cold.next.is_none());
        let got: BTreeSet<String> = cold
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(got, expected_files);
        assert_eq!(
            cold.stats,
            WalkStats {
                fast_skipped: 0,
                day_bundle_gets: 0,
                bundle_gets: 15,
                block_gets: 0,
                stop: StopReason::Done,
                forks: 0,
                files: 15,
            }
        );
        // 1 batch for the 5 day indexes + 1 single parallel batch for all 15 hour bundles.
        let batches = rt.batches.borrow().clone();
        assert_eq!(
            batches.len(),
            2,
            "expected 2 parallel batches (5 days, then 15 hour bundles), got {}: {batches:?}",
            batches.len()
        );
        let hb_batch: BTreeSet<&str> = batches[1].iter().map(String::as_str).collect();
        let want_hb: BTreeSet<&str> = hb_keys.iter().map(String::as_str).collect();
        assert_eq!(hb_batch, want_hb);
        assert_eq!(rt.remaining.get(), 12);
        assert_eq!(rt.cache_puts.get(), 20);

        // Warm walk hits Core Cache for all 5 day indexes and all 15 hour-bundle coverages.
        rt.remaining.set(32);
        rt.batches.borrow_mut().clear();
        let warm =
            pinned_page_precise(&store, day0, end, true, false, None, None, (day0, end)).unwrap();
        assert!(warm.next.is_none());
        let warm_got: BTreeSet<String> = warm
            .files
            .iter()
            .map(|f| f["key"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(warm_got, expected_files);
        assert!(rt.batches.borrow().is_empty());
        assert_eq!(warm.stats.bundle_gets, 0);
        assert_eq!(rt.remaining.get(), 32);
    }
}
