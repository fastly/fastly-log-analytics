use super::{day_start, rfc3339, scope, storage::Store, worker::Output, WATERMARK_KEY};
use crate::{admin::Service, shell::Runtime};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub mod bundles;
pub mod delta;
pub mod discovery;

pub const VERSION: u32 = 2;
pub const REPLAY_COMMITS: usize = 32;
pub const MANIFEST_LIMIT: usize = 512 * 1024;
pub(crate) const INGEST_MANIFEST_LIMIT: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Event {
    pub cursor: String,
    pub generation: u64,
    pub committed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest: Option<String>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Head {
    pub version: u32,
    pub generation: u64,
    pub manifest: Option<String>,
    #[serde(default)]
    pub recent: Vec<Event>,
    #[serde(default)]
    pub days: BTreeMap<i64, String>,
    #[serde(default)]
    pub compaction_due: bool,
    #[serde(default)]
    pub next_compaction_check: u64,
    #[serde(default)]
    pub retirement_grace_until: u64,
    #[serde(default)]
    pub statistics: BTreeMap<i64, Statistics>,
    #[serde(default)]
    pub last_compaction: Option<CompactionCommit>,
    #[serde(default)]
    pub hour_bundles: BTreeMap<i64, Reference>,
    #[serde(default)]
    pub open_bundles: BTreeMap<i64, Reference>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub sub_bundles: BTreeMap<i64, Reference>,
    #[serde(default)]
    pub day_bundles: BTreeMap<i64, Reference>,
    #[serde(default)]
    pub bundle_retired: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompactionCommit {
    pub at: u64,
    pub files: Vec<Output>,
    pub replaces: BTreeSet<String>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Reference {
    pub key: String,
    pub generation: u64,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Day {
    pub version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_id: Option<String>,
    pub hours: BTreeMap<i64, Reference>,
    #[serde(default)]
    pub statistics: Statistics,
    #[serde(default)]
    pub summary_counts: BTreeMap<i64, u64>,
    #[serde(default)]
    pub hour_statistics: BTreeMap<i64, Statistics>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub day_compacts: Vec<Output>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub day_compact_committed_at: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub empty_raw_hours: BTreeSet<i64>,
}

impl Day {
    /// Whether `day_compacts` hold every live row, so no hour has a raw file left. A commit cannot
    /// mark a busy hour in `empty_raw_hours`, because the hour's record is a chain of blocks.
    /// A daily file that began before the first hour still counts rows that retention took out of
    /// `statistics`, so the two totals prove nothing for that day.
    fn is_fully_compacted(&self) -> bool {
        self.hours.keys().next().is_some_and(|first| {
            let first_ms = first.saturating_mul(1000);
            self.day_compacts.iter().all(|file| {
                file_bounds(&file.key).is_some_and(|(start, _)| start >= *first)
                    || day_compact_row_group_spans_ms(file)
                        .is_some_and(|spans| spans.iter().all(|&(lo, _)| lo >= first_ms))
            })
        }) && !self.day_compacts.is_empty()
            && self.day_compacts.iter().map(|file| file.rows).sum::<u64>() == self.statistics.rows
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Statistics {
    pub earliest: Option<i64>,
    pub latest: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub earliest_log: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_log: Option<i64>,
    pub rows: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Block {
    pub version: u32,
    pub service_id: String,
    pub generation: u64,
    pub hour: i64,
    pub previous: Option<Reference>,
    pub files: Vec<Output>,
    pub summaries: Vec<Output>,
    pub replaces: Vec<String>,
    pub committed_at: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub version: u32,
    pub service_id: String,
    pub generation: u64,
    pub batch: String,
    pub schema: String,
    pub committed_at: String,
    pub previous: Option<String>,
    pub files: Vec<Output>,
    pub summaries: Vec<Output>,
    pub sources: Vec<String>,
    pub replaces: Vec<String>,
    pub bytes: u64,
    pub rows: u64,
    #[serde(default)]
    pub parents: BTreeMap<i64, Reference>,
}

pub(super) fn column_ms_bounds(
    group: &super::file_metadata::RowGroup,
    name: &str,
) -> Option<(i64, i64)> {
    let col = group.columns.iter().find(|c| c.name == name)?;
    if col.physical_type != "INT64" || col.nulls == Some(group.rows) {
        return None;
    }
    let lo = col.min.as_deref().and_then(decode_i64_le_hex)?;
    let hi = col.max.as_deref().and_then(decode_i64_le_hex)?;
    (lo <= hi).then_some((lo, hi))
}

pub(super) fn day_compact_row_group_spans_ms(file: &Output) -> Option<Vec<(i64, i64)>> {
    if !is_day_compact(&file.key) {
        return None;
    }
    let meta = file.metadata.as_ref()?;
    if meta.row_groups.is_empty() {
        return None;
    }
    let mut spans = Vec::with_capacity(meta.row_groups.len());
    for group in &meta.row_groups {
        if group.rows == 0 {
            continue;
        }
        let span = column_ms_bounds(group, "ts_ms").or_else(|| {
            column_ms_bounds(group, "timestamp").map(|(lo, hi)| (lo, hi.saturating_add(999)))
        })?;
        spans.push(span);
    }
    (!spans.is_empty()).then_some(spans)
}

pub fn head(watermark: &Value) -> Result<Head, String> {
    if watermark["catalog"].is_null() {
        return Ok(Head::default());
    }
    let head: Head = Deserialize::deserialize(&watermark["catalog"])
        .map_err(|_| "catalog_head_invalid".to_owned())?;
    if head.version != VERSION && head.version != 1 {
        return Err("catalog_version_unsupported".into());
    }
    if head.generation > 9_007_199_254_740_991
        || head.recent.len() > REPLAY_COMMITS
        || (head.generation > 0
            && head.recent.last().map(|event| event.generation) != Some(head.generation))
        || head
            .recent
            .windows(2)
            .any(|events| events[0].generation >= events[1].generation)
    {
        return Err("catalog_head_invalid".into());
    }
    Ok(head)
}

pub fn is_day_compact(key: &str) -> bool {
    crate::telemetry::compact::parse_compact_name(key).is_some()
        && !key.split('/').any(|part| part.starts_with("hour="))
}

pub fn file_hour(key: &str) -> Option<i64> {
    let start = file_bounds(key)?.0;
    Some(start - start.rem_euclid(3600))
}

pub fn file_bounds(key: &str) -> Option<(i64, i64)> {
    if let Some(name) = super::bundle::parse_name(key) {
        let field = |prefix: &str| key.split('/').find_map(|part| part.strip_prefix(prefix));
        let date = time::Date::from_calendar_date(
            field("year=")?.parse().ok()?,
            time::Month::try_from(field("month=")?.parse::<u8>().ok()?).ok()?,
            field("day=")?.parse().ok()?,
        )
        .ok()?
        .midnight()
        .assume_utc()
        .unix_timestamp();
        return match name.kind {
            super::bundle::NameKind::Hour => {
                let start = date + i64::from(name.unit) * 3600;
                Some((start, start + 3600))
            }
            super::bundle::NameKind::Open => {
                let start = date + i64::from(name.unit) * 3600;
                let end = name
                    .end_ms
                    .map_or(start + 3600, |ms| (ms + 999).div_euclid(1000).max(start));
                Some((start, end))
            }
            super::bundle::NameKind::Sub => {
                let start = date + i64::from(name.unit) * 3600 + i64::from(name.minute?) * 60;
                Some((start, start + super::bundle::QUARTER_S))
            }
            super::bundle::NameKind::Day => Some((date, date + 86_400)),
            super::bundle::NameKind::Partial => None,
        };
    }
    if let Some(name) = super::parse_processed(key) {
        return Some((name.start, name.end));
    }
    if let Some(name) = crate::telemetry::compact::parse_compact_name(key) {
        return Some((i64::try_from(name.a).ok()?, i64::try_from(name.b).ok()?));
    }
    let name = key
        .rsplit('/')
        .next()?
        .strip_prefix("summary=")?
        .strip_suffix(".parquet")?;
    let mut parts = name.split('-');
    Some((parts.next()?.parse().ok()?, parts.next()?.parse().ok()?))
}

pub(super) fn decode_i64_le_hex(hex_str: &str) -> Option<i64> {
    let bytes: [u8; 8] = hex::decode(hex_str).ok()?.try_into().ok()?;
    Some(i64::from_le_bytes(bytes))
}

fn file_log_bounds(file: &Output, start: i64, end: i64, now_s: i64) -> (i64, i64) {
    if let Some(meta) = &file.metadata {
        let mut min_ms: Option<i64> = None;
        let mut max_ms: Option<i64> = None;
        for group in &meta.row_groups {
            for col in &group.columns {
                if col.name == "ts_ms" {
                    if let Some(m) = col.min.as_deref().and_then(decode_i64_le_hex) {
                        min_ms = Some(min_ms.map_or(m, |old| old.min(m)));
                    }
                    if let Some(m) = col.max.as_deref().and_then(decode_i64_le_hex) {
                        max_ms = Some(max_ms.map_or(m, |old| old.max(m)));
                    }
                }
            }
        }
        if let (Some(a), Some(b)) = (min_ms, max_ms) {
            return (a.div_euclid(1000), b.div_euclid(1000));
        }
    }
    let clamped_end = if start <= now_s {
        end.min(now_s).max(start)
    } else {
        end
    };
    (start, clamped_end)
}

pub(crate) fn decode_object<T: serde::de::DeserializeOwned, R: Runtime>(
    store: &Store<'_, R>,
    key: &str,
    bytes: &[u8],
) -> Result<T, String> {
    serde_json::from_slice(bytes).map_err(|err| {
        store.runtime.admin_event(serde_json::json!({
            "event": "catalog.decode_error",
            "key": key,
            "bytes": bytes.len(),
            "is_gzip": bytes.starts_with(&[0x1f, 0x8b]),
            "error": err.to_string(),
        }));
        "catalog_object_invalid".into()
    })
}

pub(super) fn read_reserving<T: serde::de::DeserializeOwned, R: Runtime>(
    store: &Store<'_, R>,
    key: &str,
    reserve: u32,
) -> Result<T, String> {
    let bytes = store
        .get_direct_with_reserve(key, MANIFEST_LIMIT, reserve)?
        .ok_or("catalog_object_not_visible")?;
    decode_object(store, key, &bytes)
}

pub(crate) fn validate_day(day: &Day, service_id: &str) -> Result<(), &'static str> {
    if day.version != VERSION {
        return Err("catalog_version_unsupported");
    }
    if day
        .service_id
        .as_deref()
        .is_some_and(|sid| sid != service_id)
    {
        return Err("catalog_manifest_invalid");
    }
    Ok(())
}

pub(crate) fn read_day_reserving<R: Runtime>(
    store: &Store<'_, R>,
    key: &str,
    reserve: u32,
) -> Result<Day, String> {
    let day: Day = read_reserving(store, key, reserve)?;
    validate_day(&day, &store.service.service_id)?;
    Ok(day)
}

/// Results of catalog reads sent ahead of need, by key.
pub type Prefetched = BTreeMap<String, Result<Option<Vec<u8>>, String>>;

/// Most bytes speculative reads may reserve at once: held answer buffers at allocated capacity
/// plus sent-but-unread requests at their full response limits. The reserve is also held below
/// the heap's headroom under the 96 MiB admission, so with one required read of at most 4 MiB
/// and the decode of one object at a time, the 128 MiB heap keeps a margin.
const PREFETCH_BYTES: usize = 32 * 1024 * 1024;

/// Whether reading `key` needs no new backend call: its answer is held, or it was sent and
/// charged already.
pub fn already_sent<R: Runtime>(store: &Store<'_, R>, prefetched: &Prefetched, key: &str) -> bool {
    prefetched.contains_key(key)
        || store
            .runtime
            .admin_unread(&store.service.service_id)
            .contains_key(key)
}

/// Reads `key` as [`Store::get_direct`] would, sending up to `max_batch - 1` of the not-yet-sent
/// `upcoming` objects alongside it so the walk's later reads share its round trip. Each
/// speculative answer, including a 404 or an error, is kept and returned when its key is read;
/// one left unread is resumed then, without another call. Callers check admission first.
pub fn fetch_batched<R: Runtime>(
    store: &Store<'_, R>,
    prefetched: &mut Prefetched,
    key: &str,
    limit: usize,
    max_batch: usize,
    upcoming: impl FnOnce() -> Vec<(String, usize)>,
) -> Result<Option<Vec<u8>>, String> {
    fetch_batched_reserving(store, prefetched, key, limit, max_batch, 3, upcoming)
}

/// Like [`fetch_batched`], keeping at least `reserve` backend calls free for the caller's tail.
pub fn fetch_batched_reserving<R: Runtime>(
    store: &Store<'_, R>,
    prefetched: &mut Prefetched,
    key: &str,
    limit: usize,
    max_batch: usize,
    reserve: u32,
    upcoming: impl FnOnce() -> Vec<(String, usize)>,
) -> Result<Option<Vec<u8>>, String> {
    if let Some(result) = prefetched.remove(key) {
        return result;
    }
    let unread = store.runtime.admin_unread(&store.service.service_id);
    let room = (store.runtime.admin_remaining_calls() as usize)
        .saturating_sub(reserve as usize + 1)
        .clamp(1, max_batch);
    let held: usize = prefetched
        .values()
        .map(|result| {
            result
                .as_ref()
                .map_or(0, |body| body.as_ref().map_or(0, Vec::capacity))
        })
        .sum();
    // This read consumes its own reservation, if it has one.
    let reserved: usize = unread
        .iter()
        .filter(|(item, _)| *item != key)
        .map(|(_, limit)| limit)
        .sum();
    let heap_room = store.runtime.heap_mib().map_or(0, |heap| {
        (96usize.saturating_sub(heap as usize) << 20).min(PREFETCH_BYTES)
    });
    let mut host_room = heap_room.saturating_sub(held + reserved);
    let linear_room = store
        .runtime
        .linear_memory_high_water_bytes()
        .map_or(usize::MAX, |bytes| {
            (104usize << 20).saturating_sub(usize::try_from(bytes).unwrap_or(usize::MAX))
        })
        .saturating_sub(held);
    let mut batch = vec![(key.to_owned(), limit)];
    for (item, item_limit) in upcoming() {
        if batch.len() >= room {
            break;
        }
        if prefetched.contains_key(&item)
            || unread.contains_key(&item)
            || batch.iter().any(|(k, _)| *k == item)
        {
            continue;
        }
        if item_limit > host_room || item_limit > linear_room {
            break;
        }
        host_room -= item_limit;
        batch.push((item, item_limit));
    }
    let can_retry_needed = store.within_wall()
        && store.runtime.admin_remaining_calls() > reserve + batch.len() as u32
        && batch
            .iter()
            .all(|(_, item_limit)| *item_limit <= super::storage::RETRYABLE_PAYLOAD_LIMIT);
    let batch_ceiling = if can_retry_needed {
        super::storage::RETRYABLE_ATTEMPT_TIMEOUT
    } else {
        crate::admin::transport::FOS_TIMEOUT
    };
    let mut results = store
        .get_direct_many_with_timeout(&batch, batch_ceiling)
        .into_iter();
    let mut needed = results
        .next()
        .unwrap_or_else(|| Err("catalog_object_not_visible".into()));
    for ((key, _), result) in batch.iter().skip(1).zip(results) {
        if !matches!(
            &result,
            Err(error)
                if error == crate::shell::PREFETCH_UNREAD
                    || super::storage::transient_error(error)
        ) {
            prefetched.insert(key.clone(), result);
        }
    }
    if let Err(ref error) = needed {
        if super::storage::transient_error(error)
            && store.within_wall()
            && store.runtime.admin_remaining_calls() > reserve
        {
            needed = store.get_direct(key, limit);
        }
    }
    needed
}

pub(crate) fn put<T: Serialize, R: Runtime>(
    store: &Store<'_, R>,
    value: &T,
) -> Result<String, String> {
    put_limit(store, value, MANIFEST_LIMIT)
}

fn encode_catalog_object<T: Serialize>(
    scope_prefix: &str,
    prefix_tag: &str,
    value: &T,
    limit: usize,
) -> Result<(String, Vec<u8>), String> {
    let body = serde_json::to_vec(value).map_err(|e| e.to_string())?;
    if body.len() > limit {
        return Err("catalog_manifest_too_large".into());
    }
    let digest = compute_common::crypto::sha256_hex(&body);
    let key = format!("{scope_prefix}processed/_catalog/{prefix_tag}{digest}.json");
    Ok((key, body))
}

type HeadDaySnapshot<'a> = (&'a BTreeMap<i64, String>, &'a BTreeMap<i64, Statistics>);

pub(crate) fn put_manifest<R: Runtime>(
    store: &Store<'_, R>,
    manifest: &Manifest,
    watermark: &Value,
    reset_generation: Option<u64>,
    reset_at: Option<i64>,
    head_snapshot: Option<HeadDaySnapshot<'_>>,
    limit: usize,
) -> Result<String, String> {
    let mut val = serde_json::to_value(manifest).map_err(|e| e.to_string())?;
    if let Some(obj) = val.as_object_mut() {
        // A DR scan can outrun the best-effort mirror. Publish the exact receipt roots
        // alongside the catalog snapshot, including maintenance-only generations.
        if !store.service.delete_after && !watermark["raw_sources"].is_null() {
            obj.insert(
                "request_watermark".into(),
                serde_json::json!({"key": watermark["key"], "raw_sources": watermark["raw_sources"]}),
            );
        }
        if let Some(rg) = reset_generation {
            obj.insert("reset_generation".into(), Value::from(rg));
        }
        if let Some(ra) = reset_at {
            obj.insert("reset_at".into(), Value::from(ra));
        }
        if let Some((h_days, h_stats)) = head_snapshot {
            obj.insert(
                "head_days".into(),
                serde_json::to_value(h_days).map_err(|e| e.to_string())?,
            );
            obj.insert(
                "head_statistics".into(),
                serde_json::to_value(h_stats).map_err(|e| e.to_string())?,
            );
        }
    }
    let prefix_tag = format!(
        "manifest-s-{}-rev-{:020}-",
        manifest.service_id,
        u64::MAX - manifest.generation
    );
    let (key, body) = encode_catalog_object(&scope(store.service), &prefix_tag, &val, limit)?;
    store.put_verified(&key, body)?;
    Ok(key)
}

fn put_limit<T: Serialize, R: Runtime>(
    store: &Store<'_, R>,
    value: &T,
    limit: usize,
) -> Result<String, String> {
    let (key, body) = encode_catalog_object(&scope(store.service), "", value, limit)?;
    store.put_verified(&key, body)?;
    Ok(key)
}

/// vCPU the catalog may spend in one execution, counted from the ingest step's start. A tick
/// reaches the commit with 40-50 ms already spent on plan parsing and the source index; a gate
/// below that re-plans the same files every tick and never commits.
pub const VCPU_STOP_MS: u64 = 150;

const PREPARING: &str = "ingest:catalog_preparing";
const REPLACEMENT_PREPARING: &str = "ingest:catalog_replacement_preparing";

#[derive(Serialize, Deserialize)]
struct Preparing {
    generation: u64,
    identity: String,
    at: String,
    touched: u64,
    days: BTreeMap<i64, Day>,
    published: BTreeMap<i64, String>,
    #[serde(default)]
    published_statistics: BTreeMap<i64, Statistics>,
    manifest: Option<String>,
    #[serde(default)]
    proofs: BTreeMap<i64, Proof>,
    #[serde(default)]
    blocks: BTreeMap<i64, Reference>,
    #[serde(default)]
    offsets: BTreeMap<i64, usize>,
    #[serde(default)]
    day_proofs_done: bool,
    #[serde(default)]
    day_replaced_rows: BTreeMap<i64, u64>,
    #[serde(default)]
    empty_raw_hours: BTreeMap<i64, bool>,
    #[serde(default)]
    summary_totals: BTreeMap<i64, u64>,
    #[serde(default)]
    summary_added: BTreeMap<i64, u64>,
}

const PROOF_SIZE_LIMIT: usize = MANIFEST_LIMIT - 64 * 1024;
const MAX_PROOF_BLOCKS: usize = 16_384;
const MAX_BLOCK_ENTRIES: usize = 256;
const MAX_BLOCK_SUMMARIES: usize = 512;

#[derive(Serialize, Deserialize)]
struct Proof {
    remaining: BTreeSet<String>,
    current: Option<Reference>,
    #[serde(default)]
    rows: u64,
    #[serde(default)]
    visited_blocks: BTreeSet<String>,
    #[serde(default)]
    prove_empty: bool,
    #[serde(default)]
    retired_seen: BTreeSet<String>,
    #[serde(default)]
    has_live_raw: bool,
    #[serde(default)]
    summary_keys: Option<BTreeSet<String>>,
    #[serde(default)]
    chain_complete: bool,
}

/// The returned watermark and ingestion watermark are committed by the same CAS.
#[allow(clippy::too_many_arguments)]
pub fn prepare<R: Runtime>(
    store: &Store<'_, R>,
    watermark: &Value,
    batch: &str,
    schema: &str,
    files: &[Output],
    summaries: &[Output],
    sources: &[String],
    replaces: &[String],
) -> Result<Value, String> {
    prepare_reserving(
        store, watermark, batch, schema, files, summaries, sources, replaces, 0,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn prepare_reserving<R: Runtime>(
    store: &Store<'_, R>,
    watermark: &Value,
    batch: &str,
    schema: &str,
    files: &[Output],
    summaries: &[Output],
    sources: &[String],
    replaces: &[String],
    reserve: u32,
) -> Result<Value, String> {
    prepare_reserving_with_attempt(
        store, watermark, batch, schema, files, summaries, sources, replaces, reserve, false,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn prepare_reserving_with_attempt<R: Runtime>(
    store: &Store<'_, R>,
    watermark: &Value,
    batch: &str,
    schema: &str,
    files: &[Output],
    summaries: &[Output],
    sources: &[String],
    replaces: &[String],
    reserve: u32,
    first_attempt: bool,
) -> Result<Value, String> {
    if store.runtime.admin_remaining_calls() <= reserve + 2 {
        return Err("catalog_prepare_pending".into());
    }
    let mut head = head(watermark)?;
    let pass_vcpu_start = store.runtime.vcpu_ms();
    // Version one was only a journal. The approved reset does not import its objects.
    if head.version != VERSION {
        head.days.clear();
        head.statistics.clear();
    }
    let generation = head
        .generation
        .checked_add(1)
        .filter(|generation| *generation <= 9_007_199_254_740_991)
        .ok_or("catalog_generation_exhausted")?;
    let hours: BTreeSet<i64> = files
        .iter()
        .filter(|file| !is_day_compact(&file.key))
        .chain(summaries)
        .map(|file| &file.key)
        .chain(replaces.iter().filter(|key| !is_day_compact(key)))
        .map(|key| file_hour(key).ok_or_else(|| "catalog_file_partition_invalid".to_owned()))
        .collect::<Result<_, _>>()?;
    let mut days: BTreeSet<i64> = hours.iter().copied().map(day_start).collect();
    for key in files
        .iter()
        .filter(|file| is_day_compact(&file.key))
        .map(|file| file.key.as_str())
        .chain(
            replaces
                .iter()
                .filter(|key| is_day_compact(key))
                .map(String::as_str),
        )
    {
        let (start, _) =
            file_bounds(key).ok_or_else(|| "catalog_file_partition_invalid".to_owned())?;
        days.insert(day_start(start));
    }
    let identity = compute_common::crypto::sha256_hex(
        &serde_json::to_vec(&(batch, schema, files, summaries, sources, replaces))
            .map_err(|e| e.to_string())?,
    );
    let runtime = store.runtime;
    // Independent checkpoints keep a paused maintenance publication from leasing out ingestion.
    // The watermark CAS still arbitrates every committed generation.
    let preparing_key = if replaces.is_empty() {
        PREPARING
    } else {
        REPLACEMENT_PREPARING
    };
    let skip_preparing_read = first_attempt && replaces.is_empty();
    let pending_read_extra = u32::from(skip_preparing_read);
    let (record, saved) = if skip_preparing_read {
        (None, None)
    } else {
        let record = runtime.admin_get(preparing_key)?;
        let saved: Option<Preparing> = record
            .as_ref()
            .map(|r| Deserialize::deserialize(&r.value))
            .transpose()
            .map_err(|_| "catalog_preparation_invalid")?;
        if saved.as_ref().is_some_and(|p| {
            p.generation == generation
                && p.identity != identity
                && p.touched.saturating_add(70) > runtime.now()
        }) {
            return Err("catalog_prepare_pending".into());
        }
        (Some(record), saved)
    };
    let mut work = saved
        .filter(|p| p.generation == generation && p.identity == identity)
        .unwrap_or_else(|| Preparing {
            generation,
            identity,
            at: rfc3339(runtime.now() as i64),
            touched: runtime.now(),
            days: BTreeMap::new(),
            published: BTreeMap::new(),
            published_statistics: BTreeMap::new(),
            manifest: None,
            proofs: BTreeMap::new(),
            blocks: BTreeMap::new(),
            offsets: BTreeMap::new(),
            day_proofs_done: false,
            day_replaced_rows: BTreeMap::new(),
            empty_raw_hours: BTreeMap::new(),
            summary_totals: BTreeMap::new(),
            summary_added: BTreeMap::new(),
        });
    let pending = |work: &mut Preparing| -> Result<Value, String> {
        work.touched = runtime.now();
        let value = serde_json::to_value(work).map_err(|e| e.to_string())?;
        if serde_json::to_vec(&value).map_err(|e| e.to_string())?.len() > MANIFEST_LIMIT {
            return Err("catalog_preparation_too_large".into());
        }
        let existing_gen = match &record {
            Some(existing) => existing.as_ref().map(|r| r.generation.clone()),
            None => runtime.admin_get(preparing_key)?.map(|r| r.generation),
        };
        runtime.admin_cas(preparing_key, existing_gen.as_deref(), &value)?;
        Err("catalog_prepare_pending".into())
    };
    for day in &days {
        if work.days.contains_key(day) {
            continue;
        }
        if runtime.admin_remaining_calls() <= reserve + 1 + pending_read_extra
            || !pass_admitted(store, pass_vcpu_start)
        {
            return pending(&mut work);
        }
        let index = head
            .days
            .get(day)
            .map(|key| read_day_reserving(store, key, reserve + 1 + pending_read_extra))
            .transpose()?
            .unwrap_or_else(|| Day {
                version: VERSION,
                service_id: Some(store.service.service_id.clone()),
                ..Default::default()
            });
        work.days.insert(*day, index);
    }
    if !work.day_proofs_done {
        for key in replaces.iter().filter(|key| is_day_compact(key)) {
            let (start, _) =
                file_bounds(key).ok_or_else(|| "catalog_file_partition_invalid".to_owned())?;
            let day = day_start(start);
            let existing = work
                .days
                .get(&day)
                .and_then(|index| index.day_compacts.iter().find(|file| &file.key == key))
                .ok_or("catalog_replacement_not_active")?;
            let rows = work
                .day_replaced_rows
                .get(&day)
                .copied()
                .unwrap_or(0)
                .checked_add(existing.rows)
                .ok_or("catalog_rows_overflow")?;
            work.day_replaced_rows.insert(day, rows);
        }
        work.day_proofs_done = true;
    }
    let committed_at = work.at.clone();
    for hour in &hours {
        let wanted = replaces
            .iter()
            .filter(|key| !is_day_compact(key) && file_hour(key) == Some(*hour))
            .cloned()
            .collect::<BTreeSet<_>>();
        if wanted.is_empty() {
            continue;
        }
        let has_hourly_files = files
            .iter()
            .any(|file| !is_day_compact(&file.key) && file_hour(&file.key) == Some(*hour));
        let prove_empty = batch == "compaction" && !has_hourly_files;
        let retired_seen = if prove_empty {
            wanted.clone()
        } else {
            BTreeSet::new()
        };
        let summary_keys = (batch == "compaction").then(BTreeSet::new);
        work.proofs.entry(*hour).or_insert_with(|| Proof {
            remaining: wanted,
            current: work.days[&day_start(*hour)].hours.get(hour).cloned(),
            rows: 0,
            visited_blocks: BTreeSet::new(),
            prove_empty,
            retired_seen,
            has_live_raw: false,
            summary_keys,
            chain_complete: false,
        });
        let track_sizes = work
            .proofs
            .get(hour)
            .is_some_and(|p| p.prove_empty || p.summary_keys.is_some());
        let mut work_bytes = if track_sizes {
            serde_json::to_vec(&work).map_err(|e| e.to_string())?.len()
        } else {
            0
        };
        while !work.proofs[hour].remaining.is_empty()
            || (work.proofs[hour].prove_empty
                && !work.proofs[hour].has_live_raw
                && work.proofs[hour].current.is_some())
        {
            if runtime.admin_remaining_calls() <= reserve + 1 + pending_read_extra
                || !pass_admitted(store, pass_vcpu_start)
            {
                return pending(&mut work);
            }
            let proof = work
                .proofs
                .get_mut(hour)
                .ok_or("catalog_preparation_invalid")?;
            let current = proof
                .current
                .as_ref()
                .ok_or("catalog_replacement_not_active")?
                .clone();
            if proof.visited_blocks.contains(&current.key) {
                return Err("catalog_parent_invalid".into());
            }
            let parent: Block =
                read_reserving(store, &current.key, reserve + 1 + pending_read_extra)?;
            if parent.version != VERSION
                || parent.service_id != store.service.service_id
                || parent.hour != *hour
                || parent.generation != current.generation
                || current.generation > head.generation
            {
                return Err("catalog_manifest_invalid".into());
            }
            if proof.visited_blocks.insert(current.key.clone()) && track_sizes {
                work_bytes = work_bytes.saturating_add(bundles::json_str_len(&current.key) + 1);
            }
            if proof.visited_blocks.len() > MAX_PROOF_BLOCKS {
                return Err("catalog_identity_admission".into());
            }
            if parent.previous.as_ref().is_some_and(|prev| {
                prev.generation > current.generation
                    || prev.key == current.key
                    || proof.visited_blocks.contains(&prev.key)
            }) {
                return Err("catalog_parent_invalid".into());
            }
            if parent
                .replaces
                .iter()
                .any(|key| proof.remaining.contains(key))
            {
                return Err("catalog_replacement_not_active".into());
            }
            for file in &parent.files {
                if proof.remaining.remove(&file.key) {
                    proof.rows = proof
                        .rows
                        .checked_add(file.rows)
                        .ok_or("catalog_rows_overflow")?;
                }
                if proof.prove_empty
                    && !proof.has_live_raw
                    && !proof.retired_seen.contains(&file.key)
                {
                    let freed: usize = proof
                        .retired_seen
                        .iter()
                        .map(|key| bundles::json_str_len(key) + 1)
                        .sum();
                    proof.has_live_raw = true;
                    proof.retired_seen.clear();
                    work_bytes = work_bytes.saturating_sub(freed);
                }
            }
            if proof.prove_empty && !proof.has_live_raw {
                let mut added_bytes = 0usize;
                for key in &parent.replaces {
                    if !proof.retired_seen.contains(key) {
                        added_bytes = added_bytes.saturating_add(bundles::json_str_len(key) + 1);
                    }
                }
                if work_bytes.saturating_add(added_bytes) > PROOF_SIZE_LIMIT {
                    let freed: usize = proof
                        .retired_seen
                        .iter()
                        .map(|key| bundles::json_str_len(key) + 1)
                        .sum();
                    proof.prove_empty = false;
                    proof.retired_seen.clear();
                    work_bytes = work_bytes.saturating_sub(freed);
                } else {
                    for key in parent.replaces {
                        if proof.retired_seen.insert(key.clone()) {
                            work_bytes = work_bytes.saturating_add(bundles::json_str_len(&key) + 1);
                        }
                    }
                }
            }
            if let Some(summary_keys) = proof.summary_keys.as_mut() {
                let mut added_bytes = 0usize;
                for file in &parent.summaries {
                    if !summary_keys.contains(&file.key) {
                        added_bytes =
                            added_bytes.saturating_add(bundles::json_str_len(&file.key) + 1);
                    }
                }
                if work_bytes.saturating_add(added_bytes) > PROOF_SIZE_LIMIT {
                    proof.summary_keys = None;
                } else {
                    for file in parent.summaries {
                        if summary_keys.insert(file.key.clone()) {
                            work_bytes =
                                work_bytes.saturating_add(bundles::json_str_len(&file.key) + 1);
                        }
                    }
                }
            }
            proof.current = parent.previous;
            if proof.current.is_none() {
                proof.chain_complete = true;
            }
        }
    }
    for hour in &hours {
        let mut seen_summary_keys = BTreeSet::new();
        let entries = files
            .iter()
            .filter(|file| !is_day_compact(&file.key) && file_hour(&file.key) == Some(*hour))
            .map(|file| (false, file))
            .chain(
                summaries
                    .iter()
                    .filter(|file| {
                        file_hour(&file.key) == Some(*hour)
                            && seen_summary_keys.insert(file.key.as_str())
                    })
                    .map(|file| (true, file)),
            )
            .collect::<Vec<_>>();
        let mut offset = work.offsets.get(hour).copied().unwrap_or(0);
        while offset < entries.len().max(1) {
            if runtime.admin_remaining_calls() <= reserve + 3 + pending_read_extra
                || !pass_admitted(store, pass_vcpu_start)
            {
                return pending(&mut work);
            }
            let end = (offset + 64).min(entries.len());
            let chunk = entries.get(offset..end).unwrap_or_default();
            let previous = work
                .blocks
                .get(hour)
                .cloned()
                .or_else(|| work.days[&day_start(*hour)].hours.get(hour).cloned());
            let mut block = Block {
                version: VERSION,
                service_id: store.service.service_id.clone(),
                generation,
                hour: *hour,
                previous: previous.clone(),
                files: chunk
                    .iter()
                    .filter(|(summary, _)| !summary)
                    .map(|(_, file)| (*file).clone())
                    .collect(),
                summaries: chunk
                    .iter()
                    .filter(|(summary, _)| *summary)
                    .map(|(_, file)| (*file).clone())
                    .collect(),
                replaces: if offset == 0 {
                    replaces
                        .iter()
                        .filter(|key| !is_day_compact(key) && file_hour(key) == Some(*hour))
                        .cloned()
                        .collect()
                } else {
                    Vec::new()
                },
                committed_at: chunk
                    .iter()
                    .map(|(_, file)| (file.key.clone(), committed_at.clone()))
                    .collect(),
            };
            let mut added_not_in_parent = 0u64;
            if let Some(reference) = previous {
                let max_parent_gen = if work.blocks.contains_key(hour) {
                    generation
                } else {
                    head.generation
                };
                let parent: Block =
                    read_reserving(store, &reference.key, reserve + 1 + pending_read_extra)?;
                if parent.version != VERSION
                    || parent.service_id != store.service.service_id
                    || parent.hour != *hour
                    || parent.generation != reference.generation
                    || parent.generation > max_parent_gen
                {
                    return Err("catalog_manifest_invalid".into());
                }
                if parent.previous.as_ref().is_some_and(|prev| {
                    prev.generation > parent.generation || prev.key == reference.key
                }) {
                    return Err("catalog_parent_invalid".into());
                }
                added_not_in_parent = {
                    let parent_summary_keys: BTreeSet<&str> = parent
                        .summaries
                        .iter()
                        .map(|file| file.key.as_str())
                        .collect();
                    block
                        .summaries
                        .iter()
                        .filter(|file| !parent_summary_keys.contains(file.key.as_str()))
                        .count() as u64
                };
                let mut merged = block.clone();
                merged.previous = parent.previous;
                let old_keys = parent
                    .files
                    .iter()
                    .map(|file| file.key.as_str())
                    .collect::<BTreeSet<_>>();
                merged
                    .replaces
                    .retain(|key| !old_keys.contains(key.as_str()));
                merged.replaces.extend(parent.replaces);
                let new_keys = block
                    .files
                    .iter()
                    .chain(&block.summaries)
                    .map(|file| file.key.clone())
                    .chain(block.replaces.iter().cloned())
                    .collect::<BTreeSet<_>>();
                merged.files.extend(
                    parent
                        .files
                        .into_iter()
                        .filter(|file| !new_keys.contains(&file.key)),
                );
                merged.summaries.extend(
                    parent
                        .summaries
                        .into_iter()
                        .filter(|file| !new_keys.contains(&file.key)),
                );
                merged.committed_at.extend(
                    parent
                        .committed_at
                        .into_iter()
                        .filter(|(key, _)| !new_keys.contains(key)),
                );
                if merged.files.len() + merged.replaces.len() <= MAX_BLOCK_ENTRIES
                    && merged.summaries.len() <= MAX_BLOCK_SUMMARIES
                    && serde_json::to_vec(&merged)
                        .map_err(|e| e.to_string())?
                        .len()
                        <= MANIFEST_LIMIT
                {
                    block = merged;
                }
            }
            block.files.sort_by(|a, b| a.key.cmp(&b.key));
            block.summaries.sort_by(|a, b| a.key.cmp(&b.key));
            block.summaries.dedup_by(|a, b| a.key == b.key);
            let chunk_summary_keys: Vec<&str> = chunk
                .iter()
                .filter(|(summary, _)| *summary)
                .map(|(_, file)| file.key.as_str())
                .collect();
            let key = put(store, &block)?;
            work.blocks.insert(*hour, Reference { key, generation });
            if block.previous.is_none() {
                work.summary_totals
                    .insert(*hour, block.summaries.len() as u64);
                work.summary_added.remove(hour);
            } else if work
                .proofs
                .get(hour)
                .is_some_and(|p| p.chain_complete && p.summary_keys.is_some())
            {
                let needs_insert = work.proofs[hour]
                    .summary_keys
                    .as_ref()
                    .is_some_and(|keys| chunk_summary_keys.iter().any(|k| !keys.contains(*k)));
                let fits = if needs_insert {
                    let base = serde_json::to_vec(&work).map_err(|e| e.to_string())?.len();
                    let extra: usize = work.proofs[hour].summary_keys.as_ref().map_or(0, |keys| {
                        let mut unseen = BTreeSet::new();
                        chunk_summary_keys
                            .iter()
                            .filter(|k| !keys.contains(**k) && unseen.insert(**k))
                            .map(|k| bundles::json_str_len(k) + 1)
                            .sum()
                    });
                    base.saturating_add(extra) <= PROOF_SIZE_LIMIT
                } else {
                    true
                };
                if fits {
                    let total = {
                        let proof = work
                            .proofs
                            .get_mut(hour)
                            .ok_or("catalog_preparation_invalid")?;
                        let keys = proof
                            .summary_keys
                            .as_mut()
                            .ok_or("catalog_preparation_invalid")?;
                        for k in chunk_summary_keys {
                            keys.insert(k.to_owned());
                        }
                        keys.len() as u64
                    };
                    work.summary_totals.insert(*hour, total);
                    work.summary_added.remove(hour);
                } else {
                    if let Some(proof) = work.proofs.get_mut(hour) {
                        proof.summary_keys = None;
                        proof.chain_complete = false;
                    }
                    work.summary_totals.remove(hour);
                    let added = work.summary_added.entry(*hour).or_insert(0);
                    *added = added
                        .checked_add(added_not_in_parent)
                        .ok_or("catalog_rows_overflow")?;
                }
            } else if let Some(total) = work.summary_totals.get_mut(hour) {
                *total = total
                    .checked_add(added_not_in_parent)
                    .ok_or("catalog_rows_overflow")?;
            } else {
                let added = work.summary_added.entry(*hour).or_insert(0);
                *added = added
                    .checked_add(added_not_in_parent)
                    .ok_or("catalog_rows_overflow")?;
            }
            offset = end.max(1);
            work.offsets.insert(*hour, offset);
            let has_hourly_files = entries.iter().any(|(summary, _)| !*summary);
            let proof_proved_empty = work.proofs.get(hour).is_some_and(|p| {
                p.prove_empty && !p.has_live_raw && p.chain_complete && p.remaining.is_empty()
            });
            let was_empty = work.days[&day_start(*hour)].empty_raw_hours.contains(hour);
            work.empty_raw_hours.insert(
                *hour,
                !has_hourly_files
                    && block.files.is_empty()
                    && (block.previous.is_none() || proof_proved_empty || was_empty),
            );
        }
    }
    let parents = hours
        .iter()
        .filter_map(|hour| {
            work.days
                .get(&day_start(*hour))?
                .hours
                .get(hour)
                .cloned()
                .map(|r| (*hour, r))
        })
        .collect();
    let manifest = Manifest {
        version: VERSION,
        service_id: store.service.service_id.clone(),
        generation,
        batch: batch.to_owned(),
        schema: schema.to_owned(),
        committed_at: committed_at.clone(),
        previous: head.manifest.clone(),
        files: files.to_vec(),
        summaries: summaries.to_vec(),
        sources: sources.to_vec(),
        replaces: replaces.to_vec(),
        bytes: files.iter().map(|f| f.bytes).sum(),
        rows: files.iter().map(|f| f.rows).sum(),
        parents,
    };
    let scope_prefix = scope(store.service);
    let now_s =
        time::OffsetDateTime::parse(&work.at, &time::format_description::well_known::Rfc3339)
            .ok()
            .map(|dt| dt.unix_timestamp())
            .unwrap_or_else(|| runtime.now() as i64);
    let mut computed_days: BTreeMap<i64, (Day, String, Vec<u8>)> = BTreeMap::new();
    let mut preview_days = head.days.clone();
    let mut preview_stats = head.statistics.clone();
    let has_day_compact = files.iter().any(|file| is_day_compact(&file.key));
    for day in &days {
        let mut index = work.days[day].clone();
        if !work.published.contains_key(day) {
            let removed = work
                .proofs
                .iter()
                .filter(|(hour, _)| day_start(**hour) == *day)
                .try_fold(0u64, |sum, (_, proof)| sum.checked_add(proof.rows))
                .ok_or("catalog_rows_overflow")?
                .checked_add(work.day_replaced_rows.get(day).copied().unwrap_or(0))
                .ok_or("catalog_rows_overflow")?;
            index.statistics.rows = index
                .statistics
                .rows
                .checked_sub(removed)
                .ok_or("catalog_rows_invalid")?;
            for file in files
                .iter()
                .filter(|file| file_hour(&file.key).map(day_start) == Some(*day))
            {
                let (start, end) =
                    file_bounds(&file.key).ok_or("catalog_file_partition_invalid")?;
                let (log_start, log_end) = file_log_bounds(file, start, end, now_s);
                index.statistics.earliest = Some(
                    index
                        .statistics
                        .earliest
                        .map_or(start, |old| old.min(start)),
                );
                index.statistics.latest =
                    Some(index.statistics.latest.map_or(end, |old| old.max(end)));
                index.statistics.earliest_log = Some(
                    index
                        .statistics
                        .earliest_log
                        .or(index.statistics.earliest)
                        .map_or(log_start, |old| old.min(log_start)),
                );
                index.statistics.latest_log = Some(
                    index
                        .statistics
                        .latest_log
                        .map_or(log_end, |old| old.max(log_end)),
                );
                index.statistics.rows = index
                    .statistics
                    .rows
                    .checked_add(file.rows)
                    .ok_or("catalog_rows_overflow")?;
            }
            let replaced_set: BTreeSet<&str> = replaces.iter().map(String::as_str).collect();
            index
                .day_compacts
                .retain(|file| !replaced_set.contains(file.key.as_str()));
            for file in files.iter().filter(|file| {
                is_day_compact(&file.key)
                    && file_bounds(&file.key).map(|(a, _)| day_start(a)) == Some(*day)
            }) {
                if !index.day_compacts.iter().any(|f| f.key == file.key) {
                    index.day_compacts.push(file.clone());
                }
                index
                    .day_compact_committed_at
                    .insert(file.key.clone(), committed_at.clone());
            }
            index.day_compacts.sort_by(|a, b| a.key.cmp(&b.key));
            index
                .day_compact_committed_at
                .retain(|key, _| index.day_compacts.iter().any(|f| &f.key == key));
            for hour in hours.iter().filter(|hour| day_start(**hour) == *day) {
                if !has_day_compact
                    && (index.hour_statistics.contains_key(hour) || !index.hours.contains_key(hour))
                {
                    let statistics = index.hour_statistics.entry(*hour).or_default();
                    statistics.rows = statistics
                        .rows
                        .checked_sub(work.proofs.get(hour).map_or(0, |p| p.rows))
                        .ok_or("catalog_rows_invalid")?;
                    for file in files.iter().filter(|file| {
                        !is_day_compact(&file.key) && file_hour(&file.key) == Some(*hour)
                    }) {
                        let (a, b) =
                            file_bounds(&file.key).ok_or("catalog_file_partition_invalid")?;
                        let (log_a, log_b) = file_log_bounds(file, a, b, now_s);
                        statistics.earliest = Some(statistics.earliest.map_or(a, |old| old.min(a)));
                        statistics.latest = Some(statistics.latest.map_or(b, |old| old.max(b)));
                        statistics.earliest_log = Some(
                            statistics
                                .earliest_log
                                .or(statistics.earliest)
                                .map_or(log_a, |old| old.min(log_a)),
                        );
                        statistics.latest_log =
                            Some(statistics.latest_log.map_or(log_b, |old| old.max(log_b)));
                        statistics.rows = statistics
                            .rows
                            .checked_add(file.rows)
                            .ok_or("catalog_rows_overflow")?;
                    }
                }
                if let Some(total) = work.summary_totals.get(hour).copied() {
                    index.summary_counts.insert(*hour, total);
                } else if let Some(count) = index.summary_counts.get_mut(hour) {
                    let added = match work.summary_added.get(hour).copied() {
                        Some(added) => added,
                        None => summaries
                            .iter()
                            .filter(|file| file_hour(&file.key) == Some(*hour))
                            .map(|file| file.key.as_str())
                            .collect::<BTreeSet<_>>()
                            .len() as u64,
                    };
                    *count = count.checked_add(added).ok_or("catalog_rows_overflow")?;
                } else if !index.hours.contains_key(hour) {
                    index
                        .summary_counts
                        .insert(*hour, work.summary_added.get(hour).copied().unwrap_or(0));
                }
                if work.empty_raw_hours.get(hour) == Some(&true) {
                    index.empty_raw_hours.insert(*hour);
                } else {
                    index.empty_raw_hours.remove(hour);
                }
                index.hours.insert(*hour, work.blocks[hour].clone());
            }
            index.service_id = Some(store.service.service_id.clone());
            let (day_key, day_body) =
                encode_catalog_object(&scope_prefix, "", &index, MANIFEST_LIMIT)?;
            preview_days.insert(*day, day_key.clone());
            preview_stats.insert(*day, index.statistics.clone());
            computed_days.insert(*day, (index, day_key, day_body));
        } else {
            preview_days.insert(*day, work.published[day].clone());
            let stats = work
                .published_statistics
                .get(day)
                .cloned()
                .unwrap_or_else(|| index.statistics.clone());
            preview_stats.insert(*day, stats);
        }
    }
    for day in &days {
        if work.published.contains_key(day) {
            continue;
        }
        if runtime.admin_remaining_calls() <= reserve + 1 + pending_read_extra
            || !pass_admitted(store, pass_vcpu_start)
        {
            return pending(&mut work);
        }
        let (index, day_key, day_body) = computed_days
            .remove(day)
            .ok_or("catalog_preparation_invalid")?;
        store.put_verified(&day_key, day_body)?;
        work.published.insert(*day, day_key);
        work.published_statistics.insert(*day, index.statistics);
    }
    if work.manifest.is_none() {
        if runtime.admin_remaining_calls() <= reserve + 1 + pending_read_extra
            || !pass_admitted(store, pass_vcpu_start)
        {
            return pending(&mut work);
        }
        work.manifest = Some(put_manifest(
            store,
            &manifest,
            watermark,
            head.reset_generation,
            head.reset_at,
            Some((&preview_days, &preview_stats)),
            INGEST_MANIFEST_LIMIT,
        )?);
    }
    let key = work.manifest.clone().ok_or("catalog_preparation_invalid")?;
    for day in &days {
        if let Some(stats) = preview_stats.get(day) {
            head.statistics.insert(*day, stats.clone());
        }
    }
    head.days.extend(work.published);
    head.version = VERSION;
    head.generation = generation;
    head.manifest = Some(key.clone());
    prune_retired_tombstones(&mut head, runtime.now());
    if batch != "compaction" && !files.is_empty() {
        head.compaction_due = true;
        head.next_compaction_check = runtime
            .now()
            .saturating_add(super::compaction::REQUEST_MIN_AGE_S);
    }
    if batch == "compaction" {
        head.last_compaction = Some(CompactionCommit {
            at: runtime.now(),
            files: files
                .iter()
                .map(|file| Output {
                    metadata: None,
                    ..file.clone()
                })
                .collect(),
            replaces: replaces.iter().cloned().collect(),
        });
    }
    head.recent.push(Event {
        cursor: format!("{}:{generation}", store.service.service_id),
        generation,
        committed_at: Some(committed_at),
        manifest: Some(key),
    });
    if head.recent.len() > REPLAY_COMMITS {
        head.recent.drain(..head.recent.len() - REPLAY_COMMITS);
    }
    let mut value = watermark.clone();
    value["catalog"] = serde_json::to_value(head).map_err(|e| e.to_string())?;
    Ok(value)
}

/// Whether `key` appears in any committed block of its hour in `watermark`'s active catalog.
pub(super) fn is_file_published<R: Runtime>(
    store: &Store<'_, R>,
    watermark: &Value,
    key: &str,
    reserve: u32,
) -> Result<bool, String> {
    let head = head(watermark)?;
    if head.version != VERSION {
        return Ok(false);
    }
    let hour = file_hour(key).ok_or("catalog_file_partition_invalid")?;
    let Some(day_key) = head.days.get(&day_start(hour)) else {
        return Ok(false);
    };
    if store.runtime.admin_remaining_calls() <= reserve + 1 || !admitted(store) {
        return Err("catalog_prepare_pending".into());
    }
    let day = read_day_reserving(store, day_key, reserve)?;
    if is_day_compact(key) && day.day_compacts.iter().any(|file| file.key == key) {
        return Ok(true);
    }
    let mut current = day.hours.get(&hour).cloned();
    let mut visited = BTreeSet::new();
    while let Some(reference) = current {
        if !visited.insert(reference.key.clone()) || visited.len() > MAX_PROOF_BLOCKS {
            return Err("catalog_parent_invalid".into());
        }
        if store.runtime.admin_remaining_calls() <= reserve + 1 || !admitted(store) {
            return Err("catalog_prepare_pending".into());
        }
        let block: Block = read_reserving(store, &reference.key, reserve)?;
        if block.version != VERSION
            || block.service_id != store.service.service_id
            || block.hour != hour
            || block.generation != reference.generation
            || reference.generation > head.generation
        {
            return Err("catalog_manifest_invalid".into());
        }
        if block.files.iter().any(|file| file.key == key)
            || block.replaces.iter().any(|replaced| replaced == key)
        {
            return Ok(true);
        }
        current = block.previous;
    }
    Ok(false)
}

pub(crate) fn prune_retired_tombstones(head: &mut Head, now: u64) {
    let cutoff = (now as i64).saturating_sub((2 * super::compaction::DELETE_GRACE_S) as i64);
    head.bundle_retired.retain(|key, at| {
        if *at > 0 {
            return true;
        }
        let Some((start, end)) = file_bounds(key) else {
            return false;
        };
        let is_open =
            super::bundle::parse_name(key).is_some_and(|n| n.kind == super::bundle::NameKind::Open);
        if is_open && head.hour_bundles.contains_key(&start) {
            return false;
        }
        end > cutoff
    });
}

pub(crate) fn memory_admitted<R: Runtime>(runtime: &R) -> bool {
    runtime.heap_mib().is_none_or(|heap| heap < 96)
        && runtime
            .linear_memory_high_water_bytes()
            .is_none_or(|bytes| bytes < 108 * 1024 * 1024)
}

pub fn admitted<R: Runtime>(store: &Store<'_, R>) -> bool {
    store.within_wall() && store.vcpu_ms() < VCPU_STOP_MS && memory_admitted(store.runtime)
}

fn pass_admitted<R: Runtime>(store: &Store<'_, R>, pass_vcpu_start: u64) -> bool {
    store.within_wall()
        && store.runtime.vcpu_ms().saturating_sub(pass_vcpu_start) < VCPU_STOP_MS
        && store.vcpu_ms() < super::coordinator::VCPU_STOP_MS
        && memory_admitted(store.runtime)
}

pub fn retire<R: Runtime>(store: &Store<'_, R>) -> Result<u64, String> {
    retire_reserving(store, 0)
}

pub fn retire_reserving<R: Runtime>(store: &Store<'_, R>, reserve: u32) -> Result<u64, String> {
    let runtime = store.runtime;
    let Some(record) = runtime.admin_get(WATERMARK_KEY)? else {
        return Ok(0);
    };
    let mut catalog = head(&record.value)?;
    let pass_vcpu_start = runtime.vcpu_ms();
    if catalog.version != VERSION || store.service.log_retention_days == 0 {
        return Ok(0);
    }
    let cutoff = (runtime.now() as i64 - i64::from(store.service.log_retention_days) * 86_400)
        .div_euclid(3600)
        * 3600;
    let cutoff_day = day_start(cutoff);
    let mut partial = None;
    if let Some(key) = catalog.days.get(&cutoff_day) {
        if runtime.admin_remaining_calls() <= reserve + 1 || !pass_admitted(store, pass_vcpu_start)
        {
            return Err("catalog_prepare_pending".into());
        }
        let mut day = read_day_reserving(store, key, reserve)?;
        if day.hours.keys().any(|hour| *hour < cutoff) {
            day.hours.retain(|hour, _| *hour >= cutoff);
            day.summary_counts.retain(|hour, _| *hour >= cutoff);
            day.hour_statistics.retain(|hour, _| *hour >= cutoff);
            day.empty_raw_hours.retain(|hour| *hour >= cutoff);
            day.day_compacts
                .retain(|file| file_bounds(&file.key).is_some_and(|(_, end)| end > cutoff));
            day.day_compact_committed_at
                .retain(|k, _| day.day_compacts.iter().any(|file| &file.key == k));
            if day
                .hours
                .keys()
                .any(|hour| !day.hour_statistics.contains_key(hour))
            {
                return Err("catalog_retirement_statistics_unavailable".into());
            }
            day.statistics = Statistics::default();
            for statistics in day.hour_statistics.values() {
                day.statistics.rows = day
                    .statistics
                    .rows
                    .checked_add(statistics.rows)
                    .ok_or("catalog_rows_overflow")?;
                if let Some(a) = statistics.earliest {
                    day.statistics.earliest =
                        Some(day.statistics.earliest.map_or(a, |old| old.min(a)));
                }
                if let Some(b) = statistics.latest {
                    day.statistics.latest = Some(day.statistics.latest.map_or(b, |old| old.max(b)));
                }
                if let Some(a) = statistics.earliest_log.or(statistics.earliest) {
                    day.statistics.earliest_log =
                        Some(day.statistics.earliest_log.map_or(a, |old| old.min(a)));
                }
                if let Some(b) = statistics.latest_log.or(statistics.latest) {
                    day.statistics.latest_log =
                        Some(day.statistics.latest_log.map_or(b, |old| old.max(b)));
                }
            }
            day.service_id = Some(store.service.service_id.clone());
            partial = Some(day);
        }
    }
    if catalog.days.keys().all(|day| *day >= cutoff_day) && partial.is_none() {
        return Ok(catalog.retirement_grace_until);
    }
    if runtime.admin_remaining_calls()
        < reserve + 3 + u32::from(partial.as_ref().is_some_and(|day| !day.hours.is_empty()))
        || !pass_admitted(store, pass_vcpu_start)
    {
        return Err("catalog_prepare_pending".into());
    }
    let generation = catalog
        .generation
        .checked_add(1)
        .filter(|value| *value <= 9_007_199_254_740_991)
        .ok_or("catalog_generation_exhausted")?;
    let committed_at = rfc3339(runtime.now() as i64);
    let manifest = Manifest {
        version: VERSION,
        service_id: store.service.service_id.clone(),
        generation,
        batch: "retention".into(),
        schema: String::new(),
        committed_at: committed_at.clone(),
        previous: catalog.manifest.clone(),
        files: Vec::new(),
        summaries: Vec::new(),
        sources: Vec::new(),
        replaces: Vec::new(),
        bytes: 0,
        rows: 0,
        parents: BTreeMap::new(),
    };
    let mut next_days = catalog.days.clone();
    let mut next_stats = catalog.statistics.clone();
    next_days.retain(|day, _| *day >= cutoff_day);
    next_stats.retain(|day, _| *day >= cutoff_day);
    let encoded_partial = match partial {
        Some(day) if day.hours.is_empty() => {
            next_days.remove(&cutoff_day);
            next_stats.remove(&cutoff_day);
            None
        }
        Some(day) => {
            let (day_key, day_body) =
                encode_catalog_object(&scope(store.service), "", &day, MANIFEST_LIMIT)?;
            next_stats.insert(cutoff_day, day.statistics.clone());
            next_days.insert(cutoff_day, day_key.clone());
            Some((day_key, day_body))
        }
        None => None,
    };
    if let Some((day_key, day_body)) = encoded_partial {
        store.put_verified(&day_key, day_body)?;
    }
    let key = put_manifest(
        store,
        &manifest,
        &record.value,
        catalog.reset_generation,
        catalog.reset_at,
        Some((&next_days, &next_stats)),
        INGEST_MANIFEST_LIMIT,
    )?;
    catalog.days = next_days;
    catalog.statistics = next_stats;
    catalog.hour_bundles.retain(|hour, _| *hour >= cutoff);
    catalog.open_bundles.retain(|hour, _| *hour >= cutoff);
    catalog.sub_bundles.retain(|quarter, _| *quarter >= cutoff);
    catalog.day_bundles.retain(|day, _| *day >= cutoff);
    catalog
        .bundle_retired
        .retain(|key, _| file_bounds(key).is_some_and(|(_, end)| end > cutoff));
    prune_retired_tombstones(&mut catalog, runtime.now());
    catalog.generation = generation;
    catalog.manifest = Some(key.clone());
    catalog.retirement_grace_until = runtime
        .now()
        .saturating_add(super::compaction::DELETE_GRACE_S);
    catalog.recent.push(Event {
        cursor: format!("{}:{generation}", store.service.service_id),
        generation,
        committed_at: Some(committed_at),
        manifest: Some(key),
    });
    if catalog.recent.len() > REPLAY_COMMITS {
        catalog
            .recent
            .drain(..catalog.recent.len() - REPLAY_COMMITS);
    }
    let grace = catalog.retirement_grace_until;
    let mut value = record.value;
    value["catalog"] = serde_json::to_value(catalog).map_err(|e| e.to_string())?;
    if !runtime.admin_cas(WATERMARK_KEY, Some(&record.generation), &value)? {
        return Err("catalog_retirement_conflict".into());
    }
    Ok(grace)
}

/// A Delete Data reset of `prev`: the next generation, with an empty catalog and a `"reset"`
/// manifest that names no previous commit, so delta walks and SSE cursors from before it resync.
/// The caller stores the manifest and sets its key on the head and its one event.
pub fn reset_head(prev: &Head, now: u64, service_id: &str) -> (Head, Manifest) {
    let generation = prev.generation + 1;
    let committed_at = rfc3339(now as i64);
    let manifest = Manifest {
        version: VERSION,
        service_id: service_id.to_owned(),
        generation,
        batch: "reset".into(),
        schema: String::new(),
        committed_at: committed_at.clone(),
        previous: None,
        files: Vec::new(),
        summaries: Vec::new(),
        sources: Vec::new(),
        replaces: Vec::new(),
        bytes: 0,
        rows: 0,
        parents: BTreeMap::new(),
    };
    let head = Head {
        version: VERSION,
        generation,
        manifest: None,
        recent: vec![Event {
            cursor: format!("{service_id}:{generation}"),
            generation,
            committed_at: Some(committed_at),
            manifest: None,
        }],
        retirement_grace_until: now.saturating_add(super::compaction::DELETE_GRACE_S),
        reset_generation: Some(generation),
        reset_at: Some(now as i64),
        ..Head::default()
    };
    (head, manifest)
}

pub fn retry_ms(period_s: u32) -> u64 {
    (u64::from(period_s) * 500).clamp(1000, 30_000)
}

fn split_rum_cursor(cursor: &str) -> (&str, Option<u64>) {
    if let Some((base, rum_part)) = cursor.rsplit_once(":r") {
        if let Ok(at) = rum_part.parse::<u64>() {
            return (base, Some(at));
        }
    }
    (cursor, None)
}

pub fn events<R: Runtime>(runtime: &R, service: &Service, query: &str) -> Result<String, String> {
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("api:ingest_events");
    }
    let (record, rum_record) = if service.rum.enabled {
        let rum_key = super::watermark_key(super::rum::STREAM);
        let mut results = runtime
            .admin_get_many(&[WATERMARK_KEY, &rum_key])
            .into_iter();
        let record = results
            .next()
            .unwrap_or_else(|| Err("admin_state_lookup_failed".into()))?;
        let rum_record = results
            .next()
            .unwrap_or_else(|| Err("admin_state_lookup_failed".into()))?;
        (record, Some(rum_record))
    } else {
        (runtime.admin_get(WATERMARK_KEY)?, None)
    };
    let watermark = record.as_ref().map(|r| &r.value).unwrap_or(&Value::Null);
    let head = head(watermark)?;
    let current = head.recent.last().cloned().unwrap_or(Event {
        cursor: format!("{}:0", service.service_id),
        generation: 0,
        committed_at: None,
        manifest: None,
    });
    let rum_at = rum_record
        .flatten()
        .and_then(|r| r.value[super::RUM_STATS_FIELD]["at"].as_u64())
        .filter(|&at| at > 0);
    let period_s = if service.rum.enabled {
        service.log_period.min(service.rum.log_period)
    } else {
        service.log_period
    };
    let event_id = match rum_at {
        Some(at) => format!("{}:r{at}", current.cursor),
        None => current.cursor.clone(),
    };
    let cursor = crate::http::query_value(query, "cursor");
    let kind = match cursor.as_deref() {
        None | Some("") => "ready",
        Some(cursor) if cursor == event_id => {
            return Ok(format!("retry: {}\n\n: current\n\n", retry_ms(period_s)));
        }
        Some(raw) => {
            let (req_cursor, _) = split_rum_cursor(raw);
            if req_cursor == current.cursor {
                "rum"
            } else if req_cursor
                .strip_prefix(&format!("{}:", service.service_id))
                .and_then(|v| v.parse::<u64>().ok())
                .is_some_and(|generation| generation > head.generation)
            {
                return Ok(format!(
                    "retry: {}\n\n: catalog head behind cursor\n\n",
                    retry_ms(period_s)
                ));
            } else if head.recent.iter().any(|e| e.cursor == req_cursor)
                || (head.generation <= REPLAY_COMMITS as u64
                    && req_cursor == format!("{}:0", service.service_id))
            {
                "commit"
            } else {
                "resync"
            }
        }
    };
    let data = serde_json::to_string(&current).map_err(|e| e.to_string())?;
    Ok(format!(
        "retry: {}\nid: {event_id}\nevent: {kind}\ndata: {data}\n\n",
        retry_ms(period_s),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn day_start_rounds_down_to_the_day() {
        let values: [i64; 11] = [
            -86_401,
            -3_601,
            -1,
            0,
            1,
            3_599,
            3_600,
            86_399,
            86_400,
            1_800_000_123,
            i64::MAX,
        ];
        let got: Vec<i64> = values.iter().map(|&v| day_start(v)).collect();
        assert_eq!(
            got,
            [
                -172_800,
                -86_400,
                -86_400,
                0,
                0,
                0,
                0,
                0,
                86_400,
                1_799_971_200,
                i64::MAX - i64::MAX.rem_euclid(86_400)
            ]
        );
    }
    use crate::{
        admin::{FosRequest, FosResponse, Record, Service},
        setup::SetupStores,
    };
    use serde_json::json;
    use std::{
        cell::{Cell, RefCell},
        time::Instant,
    };

    struct MockRt {
        kv: RefCell<BTreeMap<String, Value>>,
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
        remaining: Cell<u32>,
        gets: Cell<u32>,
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
            1_800_003_600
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
        fn admin_cas(&self, key: &str, _: Option<&str>, v: &Value) -> Result<bool, String> {
            self.kv.borrow_mut().insert(key.to_owned(), v.clone());
            Ok(true)
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            let key = request.key.trim_start_matches('/');
            if request.method == "PUT" {
                self.objects
                    .borrow_mut()
                    .insert(key.to_owned(), request.body);
                return Ok(FosResponse {
                    status: 200,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            if request.method == "GET" {
                self.gets.set(self.gets.get() + 1);
            }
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
        fn admin_fos_etag(
            &self,
            request: FosRequest<'_>,
        ) -> Result<(FosResponse, Option<String>), String> {
            use md5::{Digest as _, Md5};
            let etag = if request.method == "PUT" {
                Some(hex::encode(Md5::digest(&request.body)))
            } else {
                None
            };
            self.admin_fos(request).map(|resp| (resp, etag))
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining.get()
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

    #[test]
    fn delta_reads_large_ingest_journals_including_the_base() {
        let service = test_service();
        let rt = MockRt {
            kv: Default::default(),
            objects: Default::default(),
            remaining: Cell::new(32),
            gets: Cell::new(0),
        };
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: String::new(),
            secret_key: String::new(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let sources = (0..600)
            .map(|i| format!("raw/request/{i:04}{}.zst", "a".repeat(900)))
            .collect::<Vec<_>>();
        let mut wm = json!({});
        for batch in ["first", "second"] {
            wm = prepare_reserving(&store, &wm, batch, "v2", &[], &[], &sources, &[], 0).unwrap();
            let key = wm["catalog"]["manifest"].as_str().unwrap();
            assert!(rt.objects.borrow()[key].len() > MANIFEST_LIMIT);
        }
        rt.kv.borrow_mut().insert(WATERMARK_KEY.into(), wm);
        let page = delta::page(&store, 0, 60, 0, 60, 1, false, (0, 60), (0, 60), None).unwrap();
        assert_eq!(page["complete"], true);
        assert_eq!(page["changes"][0]["generation"], 2);
    }

    #[test]
    fn scanned_catalog_generation_carries_matching_retained_raw_coverage() {
        let mut service = test_service();
        service.delete_after = false;
        let rt = MockRt {
            kv: Default::default(),
            objects: Default::default(),
            remaining: Cell::new(32),
            gets: Cell::new(0),
        };
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: String::new(),
            secret_key: String::new(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut wm = json!({});
        for name in ["a", "b"] {
            let raw = format!("raw/request/year=2027/month=01/day=15/hour=08/minute=00/{name}.zst");
            wm["key"] = json!(raw);
            wm["raw_sources"] = json!({"1800000000":format!("processed/_sources/{name}.json")});
            wm = prepare_reserving(&store, &wm, name, "v2", &[], &[], &[raw], &[], 0).unwrap();
        }
        let key = wm["catalog"]["manifest"].as_str().unwrap();
        let scanned: Value = serde_json::from_slice(&rt.objects.borrow()[key]).unwrap();
        assert_eq!(scanned["generation"], 2);
        assert_eq!(scanned["request_watermark"]["key"], wm["key"]);
        assert_eq!(
            scanned["request_watermark"]["raw_sources"],
            wm["raw_sources"]
        );
    }

    #[test]
    fn catalog_prepare_proof_rejects_cycle_and_mismatched_block_metadata() {
        let svc = test_service();
        let hour = 1_800_000_000i64; // 2027-01-15T08:00:00Z
        let day = day_start(hour);
        let day_key = "processed/_catalog/day-proof.json".to_owned();
        let key_a = "processed/_catalog/proof-block-a.json".to_owned();
        let key_b = "processed/_catalog/proof-block-b.json".to_owned();
        let target_file =
            "processed/request/year=2027/month=01/day=15/hour=08/window=1800000000-1800000120-0.parquet"
                .to_owned();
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
            recent: vec![Event {
                cursor: "5".into(),
                generation: 5,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, day_key.clone())]),
            ..Default::default()
        };
        let wm = json!({ "catalog": head });

        // 1. 2-node equal-gen cycle A (gen 5) -> B (gen 5) -> A (gen 5) during replacement proof
        let blk_a = Block {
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
        let blk_b = Block {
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
        let rt = MockRt {
            kv: RefCell::new(BTreeMap::new()),
            objects: RefCell::new(BTreeMap::from([
                (day_key.clone(), serde_json::to_vec(&day_index).unwrap()),
                (key_a.clone(), serde_json::to_vec(&blk_a).unwrap()),
                (key_b.clone(), serde_json::to_vec(&blk_b).unwrap()),
            ])),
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
        let res = prepare_reserving(
            &store,
            &wm,
            "compaction",
            "v2",
            &[],
            &[],
            &[],
            std::slice::from_ref(&target_file),
            0,
        );
        assert_eq!(res.err().as_deref(), Some("catalog_parent_invalid"));
        assert!(
            rt.gets.get() <= 4,
            "cycle in proof must terminate immediately, gets={}",
            rt.gets.get()
        );

        // 2. Foreign service_id / wrong version / wrong hour / wrong generation on proof block -> catalog_manifest_invalid!
        for (label, bad_blk) in [
            (
                "foreign_sid",
                Block {
                    service_id: "foreignService".into(),
                    previous: None,
                    ..blk_a.clone()
                },
            ),
            (
                "wrong_version",
                Block {
                    version: VERSION + 1,
                    previous: None,
                    ..blk_a.clone()
                },
            ),
            (
                "wrong_hour",
                Block {
                    hour: hour + 3600,
                    previous: None,
                    ..blk_a.clone()
                },
            ),
            (
                "wrong_gen",
                Block {
                    generation: 4,
                    previous: None,
                    ..blk_a.clone()
                },
            ),
        ] {
            rt.kv.borrow_mut().clear();
            rt.objects
                .borrow_mut()
                .insert(key_a.clone(), serde_json::to_vec(&bad_blk).unwrap());
            rt.remaining.set(24);
            let err = prepare_reserving(
                &store,
                &wm,
                "compaction",
                "v2",
                &[],
                &[],
                &[],
                std::slice::from_ref(&target_file),
                0,
            )
            .err();
            assert_eq!(
                err.as_deref(),
                Some("catalog_manifest_invalid"),
                "({label}): proof block metadata mismatch must be rejected!"
            );
        }
    }

    #[test]
    fn prepare_reserving_validates_proof_head_gen_and_parent_block_merge() {
        let svc = test_service();
        let hour = 1_800_000_000i64; // 2027-01-15T08:00:00Z
        let day = day_start(hour);
        let day_key = "processed/_catalog/day-head-gen.json".to_owned();
        let key_a = "processed/_catalog/block-merge-a.json".to_owned();
        let key_b = "processed/_catalog/block-merge-b.json".to_owned();
        let target_file =
            "processed/request/year=2027/month=01/day=15/hour=08/window=1800000000-1800000120-0.parquet"
                .to_owned();
        let new_file = Output {
            key: "processed/request/year=2027/month=01/day=15/hour=08/window=1800000120-1800000240-0.parquet"
                .to_owned(),
            bytes: 128,
            rows: 10,
            ..Default::default()
        };
        let head = Head {
            version: VERSION,
            generation: 5,
            recent: vec![Event {
                cursor: "5".into(),
                generation: 5,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, day_key.clone())]),
            ..Default::default()
        };
        let wm = json!({ "catalog": serde_json::to_value(&head).unwrap() });

        let rt = MockRt {
            kv: RefCell::new(BTreeMap::new()),
            objects: RefCell::new(BTreeMap::new()),
            remaining: Cell::new(32),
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

        {
            let day_gt = Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours: BTreeMap::from([(
                    hour,
                    Reference {
                        key: key_a.clone(),
                        generation: 6,
                    },
                )]),
                ..Default::default()
            };
            let blk_gt = Block {
                version: VERSION,
                service_id: svc.service_id.clone(),
                generation: 6,
                hour,
                previous: None,
                files: vec![Output {
                    key: target_file.clone(),
                    ..new_file.clone()
                }],
                summaries: vec![],
                replaces: vec![],
                committed_at: BTreeMap::new(),
            };
            rt.kv.borrow_mut().clear();
            rt.objects.borrow_mut().clear();
            rt.objects
                .borrow_mut()
                .insert(day_key.clone(), serde_json::to_vec(&day_gt).unwrap());
            rt.objects
                .borrow_mut()
                .insert(key_a.clone(), serde_json::to_vec(&blk_gt).unwrap());
            rt.remaining.set(32);
            let err = prepare_reserving(
                &store,
                &wm,
                "compaction",
                "v2",
                std::slice::from_ref(&new_file),
                &[],
                &[],
                std::slice::from_ref(&target_file),
                0,
            )
            .err();
            assert_eq!(
                err.as_deref(),
                Some("catalog_manifest_invalid"),
                "proof loop must reject current.generation > head.generation!"
            );
        }

        // 2. Parent block merge (no `replaces`, so proof loop is skipped):
        //    validate version, service_id, hour, generation mismatch, generation > head.generation,
        //    self-loop previous, and non-monotonic previous.generation > parent.generation.
        let base_blk = Block {
            version: VERSION,
            service_id: svc.service_id.clone(),
            generation: 5,
            hour,
            previous: None,
            files: vec![],
            summaries: vec![],
            replaces: vec![],
            committed_at: BTreeMap::new(),
        };
        let cases: Vec<(&str, u64, Block, &str)> = vec![
            (
                "foreign_sid",
                5,
                Block {
                    service_id: "foreignService".into(),
                    ..base_blk.clone()
                },
                "catalog_manifest_invalid",
            ),
            (
                "wrong_version",
                5,
                Block {
                    version: VERSION + 1,
                    ..base_blk.clone()
                },
                "catalog_manifest_invalid",
            ),
            (
                "wrong_hour",
                5,
                Block {
                    hour: hour + 3600,
                    ..base_blk.clone()
                },
                "catalog_manifest_invalid",
            ),
            (
                "gen_mismatch",
                5,
                Block {
                    generation: 4,
                    ..base_blk.clone()
                },
                "catalog_manifest_invalid",
            ),
            (
                "gen_exceeds_head",
                6,
                Block {
                    generation: 6,
                    ..base_blk.clone()
                },
                "catalog_manifest_invalid",
            ),
            (
                "self_loop_previous",
                5,
                Block {
                    previous: Some(Reference {
                        key: key_a.clone(),
                        generation: 5,
                    }),
                    ..base_blk.clone()
                },
                "catalog_parent_invalid",
            ),
            (
                "monotonic_violation_previous",
                5,
                Block {
                    previous: Some(Reference {
                        key: key_b.clone(),
                        generation: 6,
                    }),
                    ..base_blk.clone()
                },
                "catalog_parent_invalid",
            ),
        ];
        for (label, ref_gen, bad_parent, expected_err) in cases {
            let day_index = Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours: BTreeMap::from([(
                    hour,
                    Reference {
                        key: key_a.clone(),
                        generation: ref_gen,
                    },
                )]),
                ..Default::default()
            };
            rt.kv.borrow_mut().clear();
            rt.objects.borrow_mut().clear();
            rt.objects
                .borrow_mut()
                .insert(day_key.clone(), serde_json::to_vec(&day_index).unwrap());
            rt.objects
                .borrow_mut()
                .insert(key_a.clone(), serde_json::to_vec(&bad_parent).unwrap());
            rt.remaining.set(32);
            let err = prepare_reserving(
                &store,
                &wm,
                "ingest",
                "v2",
                std::slice::from_ref(&new_file),
                &[],
                &[],
                &[],
                0,
            )
            .err();
            assert_eq!(
                err.as_deref(),
                Some(expected_err),
                "({label}): parent block merge must reject invalid parent!"
            );
        }
    }

    #[test]
    fn catalog_prepare_and_retire_validate_day_version_and_service_id() {
        let mut svc = test_service();
        svc.log_retention_days = 1;
        let hour = 1_800_000_000i64; // 2027-01-15T08:00:00Z
        let day = day_start(hour);
        let day_key = "processed/_catalog/day-schema.json".to_owned();
        let new_file = Output {
            key: "processed/request/year=2027/month=01/day=15/hour=08/window=1800000120-1800000240-0.parquet"
                .into(),
            rows: 5,
            bytes: 128,
            md5: String::new(),
            metadata: None,
            footer_len: None,
        };
        let wm = json!({
            "catalog": Head {
                version: VERSION,
                generation: 5,
                recent: vec![Event {
                    cursor: "svc:5".into(),
                    generation: 5,
                    committed_at: None,
                    manifest: None,
                }],
                days: BTreeMap::from([(day, day_key.clone())]),
                ..Default::default()
            }
        });
        let rt = MockRt {
            kv: RefCell::new(BTreeMap::new()),
            objects: RefCell::new(BTreeMap::new()),
            remaining: Cell::new(32),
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

        // 1. prepare_reserving: reject foreign service_id and unsupported version; accept legacy None.
        let prepare_reject_cases = [
            (
                "foreign_service_id",
                Day {
                    version: VERSION,
                    service_id: Some("foreign-svc".into()),
                    ..Default::default()
                },
                "catalog_manifest_invalid",
            ),
            (
                "unsupported_version",
                Day {
                    version: VERSION + 1,
                    service_id: Some(svc.service_id.clone()),
                    ..Default::default()
                },
                "catalog_version_unsupported",
            ),
        ];
        for (label, bad_day, expected_err) in prepare_reject_cases {
            rt.kv.borrow_mut().clear();
            rt.objects.borrow_mut().clear();
            rt.objects
                .borrow_mut()
                .insert(day_key.clone(), serde_json::to_vec(&bad_day).unwrap());
            rt.remaining.set(32);
            let err = prepare_reserving(
                &store,
                &wm,
                "ingest",
                "v2",
                std::slice::from_ref(&new_file),
                &[],
                &[],
                &[],
                0,
            )
            .err();
            assert_eq!(
                err.as_deref(),
                Some(expected_err),
                "({label}): prepare_reserving must reject invalid Day without laundering"
            );
            assert_eq!(
                rt.objects.borrow().len(),
                1,
                "({label}): prepare_reserving must not write laundered Day/Block objects"
            );
        }

        // Legacy v2 Day with service_id: None must remain accepted by prepare_reserving.
        let legacy_day = Day {
            version: VERSION,
            service_id: None,
            ..Default::default()
        };
        rt.kv.borrow_mut().clear();
        rt.objects.borrow_mut().clear();
        rt.objects
            .borrow_mut()
            .insert(day_key.clone(), serde_json::to_vec(&legacy_day).unwrap());
        rt.remaining.set(32);
        let prepared = prepare_reserving(
            &store,
            &wm,
            "ingest",
            "v2",
            std::slice::from_ref(&new_file),
            &[],
            &[],
            &[],
            0,
        );
        assert!(
            prepared.is_ok(),
            "prepare_reserving must accept legacy v2 Day with service_id: None, got {:?}",
            prepared.err()
        );

        // 2. retire_reserving: reject foreign service_id and unsupported version; accept legacy None.
        let cutoff =
            (rt.now() as i64 - i64::from(svc.log_retention_days) * 86_400).div_euclid(3600) * 3600;
        let cutoff_day = day_start(cutoff);
        let retire_day_key = "processed/_catalog/day-retire-schema.json".to_owned();
        let retire_wm = json!({
            "catalog": Head {
                version: VERSION,
                generation: 5,
                recent: vec![Event {
                    cursor: "svc:5".into(),
                    generation: 5,
                    committed_at: None,
                    manifest: None,
                }],
                days: BTreeMap::from([(cutoff_day, retire_day_key.clone())]),
                ..Default::default()
            }
        });
        let retire_reject_cases = [
            (
                "foreign_service_id",
                Day {
                    version: VERSION,
                    service_id: Some("foreign-svc".into()),
                    hours: BTreeMap::from([(
                        cutoff - 3600,
                        Reference {
                            key: "processed/_catalog/old-blk.json".into(),
                            generation: 1,
                        },
                    )]),
                    ..Default::default()
                },
                "catalog_manifest_invalid",
            ),
            (
                "unsupported_version",
                Day {
                    version: VERSION + 1,
                    service_id: Some(svc.service_id.clone()),
                    hours: BTreeMap::from([(
                        cutoff - 3600,
                        Reference {
                            key: "processed/_catalog/old-blk.json".into(),
                            generation: 1,
                        },
                    )]),
                    ..Default::default()
                },
                "catalog_version_unsupported",
            ),
        ];
        for (label, bad_day, expected_err) in retire_reject_cases {
            rt.kv.borrow_mut().clear();
            rt.kv
                .borrow_mut()
                .insert(WATERMARK_KEY.into(), retire_wm.clone());
            rt.objects.borrow_mut().clear();
            rt.objects.borrow_mut().insert(
                retire_day_key.clone(),
                serde_json::to_vec(&bad_day).unwrap(),
            );
            rt.remaining.set(32);
            let err = retire_reserving(&store, 0).err();
            assert_eq!(
                err.as_deref(),
                Some(expected_err),
                "({label}): retire_reserving must reject invalid Day without laundering"
            );
            assert_eq!(
                rt.objects.borrow().len(),
                1,
                "({label}): retire_reserving must not write laundered Day objects"
            );
        }

        // Legacy v2 Day with service_id: None must remain accepted by retire_reserving.
        let legacy_retire_day = Day {
            version: VERSION,
            service_id: None,
            hours: BTreeMap::from([(
                cutoff,
                Reference {
                    key: "processed/_catalog/kept-blk.json".into(),
                    generation: 2,
                },
            )]),
            ..Default::default()
        };
        rt.kv.borrow_mut().clear();
        rt.kv.borrow_mut().insert(WATERMARK_KEY.into(), retire_wm);
        rt.objects.borrow_mut().clear();
        rt.objects.borrow_mut().insert(
            retire_day_key,
            serde_json::to_vec(&legacy_retire_day).unwrap(),
        );
        rt.remaining.set(32);
        let retired = retire_reserving(&store, 0);
        assert!(
            retired.is_ok(),
            "retire_reserving must accept legacy v2 Day with service_id: None, got {:?}",
            retired.err()
        );
    }

    #[test]
    fn fetch_batched_reserving_skips_caching_transient_prefetch_and_retries_primary() {
        struct RetryPrefetchRt {
            inner: MockRt,
            attempts: RefCell<BTreeMap<String, u32>>,
        }
        impl SetupStores for RetryPrefetchRt {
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
        impl Runtime for RetryPrefetchRt {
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
                self.inner.admin_remaining_calls()
            }
            fn admin_fos_concurrent(&self) -> bool {
                true
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(16)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let key = request.key.trim_start_matches('/').to_owned();
                let count = {
                    let mut map = self.attempts.borrow_mut();
                    let next = map.get(&key).copied().unwrap_or(0) + 1;
                    map.insert(key, next);
                    next
                };
                if count == 1 {
                    return Ok(FosResponse {
                        status: 503,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                self.inner.admin_fos(request)
            }
        }

        let svc = test_service();
        let k1 = "processed/_catalog/day-1.json".to_owned();
        let k2 = "processed/_catalog/day-2.json".to_owned();
        let rt = RetryPrefetchRt {
            inner: MockRt {
                kv: RefCell::new(BTreeMap::new()),
                objects: RefCell::new(BTreeMap::from([
                    (k1.clone(), b"{\"day\":1}".to_vec()),
                    (k2.clone(), b"{\"day\":2}".to_vec()),
                ])),
                remaining: Cell::new(32),
                gets: Cell::new(0),
            },
            attempts: RefCell::new(BTreeMap::new()),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut prefetched = Prefetched::new();
        let first =
            fetch_batched_reserving(&store, &mut prefetched, &k1, MANIFEST_LIMIT, 8, 3, || {
                vec![(k2.clone(), MANIFEST_LIMIT)]
            })
            .expect("primary transient 503 must recover on direct retry");
        assert_eq!(first.as_deref(), Some(b"{\"day\":1}".as_slice()));
        assert!(
            !prefetched.contains_key(&k2),
            "transient 503 from speculative prefetch must not be cached"
        );
        let second =
            fetch_batched_reserving(&store, &mut prefetched, &k2, MANIFEST_LIMIT, 8, 3, Vec::new)
                .expect("prefetched transient 503 must recover when requested");
        assert_eq!(second.as_deref(), Some(b"{\"day\":2}".as_slice()));
    }

    #[test]
    fn fetch_batched_reserving_halts_prefetch_under_high_linear_memory() {
        struct HighMemRt {
            inner: MockRt,
            heap_mib: u32,
            linear_bytes: u64,
        }
        impl SetupStores for HighMemRt {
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
        impl Runtime for HighMemRt {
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
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_fos_concurrent(&self) -> bool {
                true
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(self.heap_mib)
            }
            fn linear_memory_high_water_bytes(&self) -> Option<u64> {
                Some(self.linear_bytes)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                self.inner.admin_fos(request)
            }
        }

        let svc = test_service();
        let k1 = "processed/_catalog/day-1.json".to_owned();
        let k2 = "processed/_catalog/day-2.json".to_owned();
        let rt = HighMemRt {
            inner: MockRt {
                kv: RefCell::new(BTreeMap::new()),
                objects: RefCell::new(BTreeMap::from([
                    (k1.clone(), b"{\"day\":1}".to_vec()),
                    (k2.clone(), b"{\"day\":2}".to_vec()),
                ])),
                remaining: Cell::new(32),
                gets: Cell::new(0),
            },
            heap_mib: 48,
            linear_bytes: 105 * 1024 * 1024,
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut prefetched = Prefetched::new();
        let first =
            fetch_batched_reserving(&store, &mut prefetched, &k1, MANIFEST_LIMIT, 8, 3, || {
                vec![(k2.clone(), MANIFEST_LIMIT)]
            })
            .unwrap();
        assert_eq!(first.as_deref(), Some(b"{\"day\":1}".as_slice()));
        assert_eq!(
            rt.inner.gets.get(),
            1,
            "must not speculatively prefetch extra objects when linear memory exceeds 104 MiB"
        );
        assert!(prefetched.is_empty());
    }

    #[test]
    fn fetch_batched_reserving_keeps_unread_cdn_prefetch_under_static_data_baseline() {
        struct UnreadHostRt {
            inner: MockRt,
            heap_mib: u32,
            linear_bytes: u64,
            unread: BTreeMap<String, usize>,
        }
        impl SetupStores for UnreadHostRt {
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
        impl Runtime for UnreadHostRt {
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
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_fos_concurrent(&self) -> bool {
                true
            }
            fn admin_unread(&self, _service_id: &str) -> BTreeMap<String, usize> {
                self.unread.clone()
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(self.heap_mib)
            }
            fn linear_memory_high_water_bytes(&self) -> Option<u64> {
                Some(self.linear_bytes)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                self.inner.admin_fos(request)
            }
        }

        let svc = test_service();
        let k1 = "processed/_catalog/day-1.json".to_owned();
        let k2 = "processed/_catalog/day-2.json".to_owned();
        let unread: BTreeMap<String, usize> = (0..12)
            .map(|i| (format!("processed/_catalog/prev-{i}.json"), MANIFEST_LIMIT))
            .collect();
        let rt = UnreadHostRt {
            inner: MockRt {
                kv: RefCell::new(BTreeMap::new()),
                objects: RefCell::new(BTreeMap::from([
                    (k1.clone(), b"{\"day\":1}".to_vec()),
                    (k2.clone(), b"{\"day\":2}".to_vec()),
                ])),
                remaining: Cell::new(32),
                gets: Cell::new(0),
            },
            heap_mib: 60,
            linear_bytes: 64 * 1024 * 1024,
            unread,
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut prefetched = Prefetched::new();
        let first =
            fetch_batched_reserving(&store, &mut prefetched, &k1, MANIFEST_LIMIT, 8, 3, || {
                vec![(k2.clone(), MANIFEST_LIMIT)]
            })
            .unwrap();
        assert_eq!(first.as_deref(), Some(b"{\"day\":1}".as_slice()));
        assert_eq!(rt.inner.gets.get(), 2);
        assert!(prefetched.contains_key(&k2));
    }

    #[test]
    fn fetch_batched_reserving_skips_already_sent_items_before_memory_limit() {
        struct TightMemUnreadRt {
            inner: MockRt,
            heap_mib: u32,
            unread: BTreeMap<String, usize>,
        }
        impl SetupStores for TightMemUnreadRt {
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
        impl Runtime for TightMemUnreadRt {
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
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_fos_concurrent(&self) -> bool {
                true
            }
            fn admin_unread(&self, _service_id: &str) -> BTreeMap<String, usize> {
                self.unread.clone()
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(self.heap_mib)
            }
            fn linear_memory_high_water_bytes(&self) -> Option<u64> {
                Some(64 * 1024 * 1024)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                self.inner.admin_fos(request)
            }
        }

        let svc = test_service();
        let k1 = "processed/_catalog/hb-1.json".to_owned();
        let k_unread = "processed/_catalog/hb-unread.json".to_owned();
        let k_small = "processed/_catalog/day-2.json".to_owned();
        let k_big = "processed/_catalog/hb-big.json".to_owned();
        let rt = TightMemUnreadRt {
            inner: MockRt {
                kv: RefCell::new(BTreeMap::new()),
                objects: RefCell::new(BTreeMap::from([
                    (k1.clone(), b"{\"hb\":1}".to_vec()),
                    (k_small.clone(), b"{\"day\":2}".to_vec()),
                    (k_big.clone(), b"{\"hb\":3}".to_vec()),
                ])),
                remaining: Cell::new(32),
                gets: Cell::new(0),
            },
            // heap_room = 1 MiB (< 2 MiB COVERAGE_LIMIT, >= 512 KiB MANIFEST_LIMIT)
            heap_mib: 95,
            unread: BTreeMap::from([(k_unread.clone(), 0)]),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut prefetched = Prefetched::new();
        let first = fetch_batched_reserving(
            &store,
            &mut prefetched,
            &k1,
            bundles::COVERAGE_LIMIT,
            8,
            3,
            || {
                vec![
                    (k1.clone(), bundles::COVERAGE_LIMIT),
                    (k_unread.clone(), bundles::COVERAGE_LIMIT),
                    (k_small.clone(), MANIFEST_LIMIT),
                    (k_big.clone(), bundles::COVERAGE_LIMIT),
                ]
            },
        )
        .unwrap();
        assert_eq!(first.as_deref(), Some(b"{\"hb\":1}".as_slice()));
        assert_eq!(rt.inner.gets.get(), 2);
        assert!(prefetched.contains_key(&k_small));
        assert!(!prefetched.contains_key(&k_big));
    }

    #[test]
    fn retryable_attempt_timeout_fails_over_fast_with_zero_wait_on_backend_deadline() {
        use std::time::Duration;

        struct TimeoutRetryRt {
            inner: MockRt,
            timeouts: RefCell<Vec<(String, Duration)>>,
            waits: RefCell<Vec<u64>>,
            fail_gets_remaining: Cell<u8>,
            fail_first_put: Cell<bool>,
        }
        impl SetupStores for TimeoutRetryRt {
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
        impl Runtime for TimeoutRetryRt {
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
            fn admin_wait(&self, millis: u64) {
                self.waits.borrow_mut().push(millis);
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_fos_concurrent(&self) -> bool {
                true
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                self.timeouts.borrow_mut().push((
                    format!("{} {}", request.method, request.key),
                    request.timeout,
                ));
                let rem_gets = self.fail_gets_remaining.get();
                if request.method == "GET" && rem_gets > 0 {
                    self.fail_gets_remaining.set(rem_gets - 1);
                    return Err("backend_deadline".into());
                }
                if request.method == "PUT" && self.fail_first_put.replace(false) {
                    return Err("backend_deadline".into());
                }
                self.inner.admin_fos(request)
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                use md5::{Digest as _, Md5};
                let etag = if request.method == "PUT" {
                    Some(hex::encode(Md5::digest(&request.body)))
                } else {
                    None
                };
                self.admin_fos(request).map(|resp| (resp, etag))
            }
        }

        let svc = test_service();
        let k1 = "processed/_catalog/day-timeout.json".to_owned();
        let rt = TimeoutRetryRt {
            inner: MockRt {
                kv: RefCell::new(BTreeMap::new()),
                objects: RefCell::new(BTreeMap::from([(k1.clone(), b"{\"day\":1}".to_vec())])),
                remaining: Cell::new(32),
                gets: Cell::new(0),
            },
            timeouts: RefCell::new(Vec::new()),
            waits: RefCell::new(Vec::new()),
            fail_gets_remaining: Cell::new(2),
            fail_first_put: Cell::new(true),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        assert_eq!(
            super::super::storage::RETRYABLE_ATTEMPT_TIMEOUT,
            Duration::from_millis(1_000)
        );
        let mut prefetched = Prefetched::new();
        let got = fetch_batched_reserving(
            &store,
            &mut prefetched,
            &k1,
            super::super::storage::RETRYABLE_PAYLOAD_LIMIT,
            8,
            3,
            Vec::new,
        )
        .unwrap();
        assert_eq!(got.as_deref(), Some(b"{\"day\":1}".as_slice()));

        let retry = super::super::storage::Retry::new(1, super::super::storage::WALL_STOP);
        let md5 = store
            .put_verified_retrying(
                "processed/_catalog/forks-test.json",
                b"[{\"day\":1}]".to_vec(),
                Some(&retry),
            )
            .unwrap();
        assert!(!md5.is_empty());

        let recorded = rt.timeouts.borrow();
        assert_eq!(recorded.len(), 5);
        assert_eq!(
            recorded[0].1,
            super::super::storage::RETRYABLE_ATTEMPT_TIMEOUT
        );
        assert_eq!(
            recorded[1].1,
            super::super::storage::RETRYABLE_ATTEMPT_TIMEOUT
        );
        assert!(recorded[2].1 > Duration::from_secs(30));
        assert_eq!(
            recorded[3].1,
            super::super::storage::RETRYABLE_ATTEMPT_TIMEOUT
        );
        assert!(recorded[4].1 > Duration::from_secs(30));
        assert!(
            rt.waits.borrow().is_empty(),
            "backend_deadline retries should not sleep RETRY_DELAY"
        );
        drop(recorded);

        // Payloads larger than RETRYABLE_PAYLOAD_LIMIT keep the full FOS_TIMEOUT ceiling.
        let mut large_prefetched = Prefetched::new();
        let _ = fetch_batched_reserving(
            &store,
            &mut large_prefetched,
            &k1,
            super::super::storage::RETRYABLE_PAYLOAD_LIMIT + 1,
            8,
            3,
            Vec::new,
        )
        .unwrap();
        assert!(rt.timeouts.borrow().last().unwrap().1 > Duration::from_secs(30));
    }

    #[test]
    fn prepare_reserving_measures_vcpu_budget_from_pass_start_not_stage_start() {
        struct VcpuRt {
            inner: MockRt,
            vcpu_ms: Cell<u64>,
            vcpu_per_get: u64,
        }
        impl SetupStores for VcpuRt {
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
        impl Runtime for VcpuRt {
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
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn vcpu_ms(&self) -> u64 {
                self.vcpu_ms.get()
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                if request.method == "GET" {
                    self.vcpu_ms.set(self.vcpu_ms.get() + self.vcpu_per_get);
                }
                self.inner.admin_fos(request)
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                self.inner.admin_fos_etag(request)
            }
        }

        let svc = test_service();
        let hour = 1_800_000_000i64;
        let day = day_start(hour);
        let day_key = "processed/_catalog/day-vcpu.json".to_owned();
        let day_index = Day {
            version: VERSION,
            service_id: Some(svc.service_id.clone()),
            ..Default::default()
        };
        let head = Head {
            version: VERSION,
            generation: 5,
            recent: vec![Event {
                cursor: "5".into(),
                generation: 5,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, day_key.clone())]),
            ..Default::default()
        };
        let wm = json!({ "catalog": serde_json::to_value(&head).unwrap() });
        let new_file = Output {
            key: "processed/request/year=2027/month=01/day=15/hour=08/window=1800000000-1800000120-0.parquet"
                .to_owned(),
            bytes: 128,
            rows: 10,
            ..Default::default()
        };

        // 1. Pre-catalog stage work already spent 220ms (> catalog::VCPU_STOP_MS = 150, < coordinator::VCPU_STOP_MS = 800):
        //    prepare_reserving must still run and commit when this pass spends < 150ms.
        let rt = VcpuRt {
            inner: MockRt {
                kv: RefCell::new(BTreeMap::new()),
                objects: RefCell::new(BTreeMap::from([(
                    day_key.clone(),
                    serde_json::to_vec(&day_index).unwrap(),
                )])),
                remaining: Cell::new(32),
                gets: Cell::new(0),
            },
            vcpu_ms: Cell::new(220),
            vcpu_per_get: 10,
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let next = prepare_reserving(
            &store,
            &wm,
            "batch-1",
            "v2",
            std::slice::from_ref(&new_file),
            &[],
            &[],
            &[],
            0,
        )
        .expect("pass starting at 220ms must still commit within its 150ms budget");
        assert_eq!(next["catalog"]["generation"], 6);

        // 2. When the pass itself exceeds VCPU_STOP_MS (150ms) during a day read, it defers with catalog_prepare_pending.
        let rt_pass_cap = VcpuRt {
            inner: MockRt {
                kv: RefCell::new(BTreeMap::new()),
                objects: RefCell::new(BTreeMap::from([(
                    day_key.clone(),
                    serde_json::to_vec(&day_index).unwrap(),
                )])),
                remaining: Cell::new(32),
                gets: Cell::new(0),
            },
            vcpu_ms: Cell::new(370),
            vcpu_per_get: VCPU_STOP_MS,
        };
        let store_cap = Store {
            runtime: &rt_pass_cap,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 220,
        };
        assert_eq!(
            prepare_reserving(
                &store_cap,
                &wm,
                "batch-2",
                "v2",
                std::slice::from_ref(&new_file),
                &[],
                &[],
                &[],
                0,
            )
            .err()
            .as_deref(),
            Some("catalog_prepare_pending")
        );

        // 3. When cumulative stage vCPU reaches coordinator::VCPU_STOP_MS (800ms), it defers even with 0 pass vCPU.
        let rt_stage_cap = VcpuRt {
            inner: MockRt {
                kv: RefCell::new(BTreeMap::new()),
                objects: RefCell::new(BTreeMap::from([(
                    day_key,
                    serde_json::to_vec(&day_index).unwrap(),
                )])),
                remaining: Cell::new(32),
                gets: Cell::new(0),
            },
            vcpu_ms: Cell::new(super::super::coordinator::VCPU_STOP_MS),
            vcpu_per_get: 0,
        };
        let store_stage = Store {
            runtime: &rt_stage_cap,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        assert_eq!(
            prepare_reserving(
                &store_stage,
                &wm,
                "batch-3",
                "v2",
                std::slice::from_ref(&new_file),
                &[],
                &[],
                &[],
                0,
            )
            .err()
            .as_deref(),
            Some("catalog_prepare_pending")
        );
    }

    #[test]
    fn prune_retired_tombstones_drops_closed_hour_and_expired_zero_entries_only() {
        let hour_closed = 1_800_000_000i64;
        let hour_open = hour_closed + 3600;
        let grace = super::super::compaction::DELETE_GRACE_S as i64;
        let now = (hour_open + 3600) as u64;
        let expired_end_ms = ((now as i64 - 2 * grace) * 1000) as u64;
        let recent_end_ms = ((now as i64 - 60) * 1000) as u64;

        let closed_open = format!(
            "processed/summary_bundle/request/year=2027/month=01/day=15/open_bundle=08-{expired_end_ms}-c1-n1-h11.parquet"
        );
        let closed_open_recent = format!(
            "processed/summary_bundle/request/year=2027/month=01/day=15/open_bundle=08-{recent_end_ms}-c2-n2-h22.parquet"
        );
        let open_hour_recent_zero = format!(
            "processed/summary_bundle/request/year=2027/month=01/day=15/open_bundle=09-{recent_end_ms}-c3-n3-h33.parquet"
        );
        let expired_hour_bundle =
            "processed/summary_bundle/request/year=2027/month=01/day=15/hour_bundle=08-c1-n1-h44.parquet"
                .to_owned();
        let unparseable_zero = "processed/summary_bundle/request/not-a-bundle.parquet".to_owned();
        let due_pending = format!(
            "processed/summary_bundle/request/year=2027/month=01/day=15/open_bundle=08-{expired_end_ms}-c4-n4-h55.parquet"
        );

        let mut head = Head {
            version: VERSION,
            hour_bundles: BTreeMap::from([(
                hour_closed,
                Reference {
                    key: "processed/_catalog/h08.json".into(),
                    generation: 1,
                },
            )]),
            bundle_retired: BTreeMap::from([
                (closed_open, 0),
                (closed_open_recent, 0),
                (open_hour_recent_zero.clone(), 0),
                (expired_hour_bundle, 0),
                (unparseable_zero, 0),
                (due_pending.clone(), now + 300),
            ]),
            ..Default::default()
        };

        prune_retired_tombstones(&mut head, now);
        assert_eq!(
            head.bundle_retired,
            BTreeMap::from([(open_hour_recent_zero, 0), (due_pending, now + 300),])
        );
    }

    #[test]
    fn prepare_reserving_with_attempt_skips_preparing_read_until_pause() {
        struct TrackedRt {
            inner: MockRt,
            get_keys: RefCell<Vec<String>>,
            cas_calls: RefCell<Vec<(String, Option<String>)>>,
            vcpu_ms: Cell<u64>,
        }
        impl SetupStores for TrackedRt {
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
        impl Runtime for TrackedRt {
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
                self.get_keys.borrow_mut().push(key.to_owned());
                Ok(self.inner.kv.borrow().get(key).map(|v| Record {
                    generation: "7".into(),
                    value: v.clone(),
                }))
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.cas_calls
                    .borrow_mut()
                    .push((k.to_owned(), g.map(str::to_owned)));
                self.inner.admin_cas(k, g, v)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn vcpu_ms(&self) -> u64 {
                self.vcpu_ms.get()
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                self.inner.admin_fos(request)
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                self.inner.admin_fos_etag(request)
            }
        }

        let svc = test_service();
        let file = Output {
            key: "processed/request/year=2027/month=01/day=15/hour=08/window=1800000000-1800000120-0.parquet"
                .to_owned(),
            bytes: 128,
            rows: 10,
            ..Default::default()
        };
        let make_rt = |vcpu_ms: u64, kv: BTreeMap<String, Value>| TrackedRt {
            inner: MockRt {
                kv: RefCell::new(kv),
                objects: RefCell::new(BTreeMap::new()),
                remaining: Cell::new(32),
                gets: Cell::new(0),
            },
            get_keys: RefCell::new(Vec::new()),
            cas_calls: RefCell::new(Vec::new()),
            vcpu_ms: Cell::new(vcpu_ms),
        };
        fn make_store<'a>(
            rt: &'a TrackedRt,
            svc: &'a crate::admin::Service,
        ) -> Store<'a, TrackedRt> {
            Store {
                runtime: rt,
                service: svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            }
        }

        // 1. First attempt, single-pass commit: zero PREPARING reads and zero writes.
        let rt_commit = make_rt(0, BTreeMap::new());
        let wm = json!({});
        let prepared = prepare_reserving_with_attempt(
            &make_store(&rt_commit, &svc),
            &wm,
            "batch-1",
            "v2",
            std::slice::from_ref(&file),
            &[],
            &[],
            &[],
            0,
            true,
        )
        .unwrap();
        assert_eq!(prepared["catalog"]["generation"], 1);
        assert!(rt_commit.get_keys.borrow().is_empty());
        assert!(rt_commit.cas_calls.borrow().is_empty());

        // 2. First attempt, must pause: lazily reads PREPARING once and CASes with its generation.
        let existing = json!({
            "generation": 1,
            "identity": "old-plan",
            "at": "2027-01-15T08:00:00Z",
            "touched": 1_800_003_590,
            "days": {},
            "published": {},
            "manifest": null,
        });
        let rt_pause = make_rt(
            super::super::coordinator::VCPU_STOP_MS,
            BTreeMap::from([(PREPARING.to_owned(), existing.clone())]),
        );
        assert_eq!(
            prepare_reserving_with_attempt(
                &make_store(&rt_pause, &svc),
                &wm,
                "batch-2",
                "v2",
                std::slice::from_ref(&file),
                &[],
                &[],
                &[],
                0,
                true,
            )
            .err()
            .as_deref(),
            Some("catalog_prepare_pending")
        );
        assert_eq!(*rt_pause.get_keys.borrow(), vec![PREPARING.to_owned()]);
        assert_eq!(
            *rt_pause.cas_calls.borrow(),
            vec![(PREPARING.to_owned(), Some("7".to_owned()))]
        );

        // 3. Subsequent attempt still reads PREPARING up front and honors the 70s soft pause.
        let rt_retry = make_rt(0, BTreeMap::from([(PREPARING.to_owned(), existing)]));
        assert_eq!(
            prepare_reserving(
                &make_store(&rt_retry, &svc),
                &wm,
                "batch-3",
                "v2",
                std::slice::from_ref(&file),
                &[],
                &[],
                &[],
                0,
            )
            .err()
            .as_deref(),
            Some("catalog_prepare_pending")
        );
        assert_eq!(*rt_retry.get_keys.borrow(), vec![PREPARING.to_owned()]);
        assert!(rt_retry.cas_calls.borrow().is_empty());

        // 4. Non-empty replaces still reads REPLACEMENT_PREPARING even when first_attempt is true.
        let rep = json!({
            "generation": 1,
            "identity": "other-compaction",
            "at": "2027-01-15T08:00:00Z",
            "touched": 1_800_003_590,
            "days": {},
            "published": {},
            "manifest": null,
        });
        let rt_replace = make_rt(0, BTreeMap::from([(REPLACEMENT_PREPARING.to_owned(), rep)]));
        assert_eq!(
            prepare_reserving_with_attempt(
                &make_store(&rt_replace, &svc),
                &wm,
                "compaction",
                "v2",
                std::slice::from_ref(&file),
                &[],
                &[],
                std::slice::from_ref(&file.key),
                0,
                true,
            )
            .err()
            .as_deref(),
            Some("catalog_prepare_pending")
        );
        assert_eq!(
            *rt_replace.get_keys.borrow(),
            vec![REPLACEMENT_PREPARING.to_owned()]
        );
        assert!(rt_replace.cas_calls.borrow().is_empty());
    }

    #[test]
    fn prepare_reserving_coalesces_blocks_up_to_caps_and_splits_above_limits() {
        let svc = test_service();
        let hour = 1_800_000_000i64;
        let day = day_start(hour);
        let rt = MockRt {
            kv: RefCell::new(BTreeMap::new()),
            objects: RefCell::new(BTreeMap::new()),
            remaining: Cell::new(200),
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
        let mk_sum = |i: i64| {
            Output {
            key: format!(
                "processed/summary/request/year=2027/month=01/day=15/hour=08/summary={}-{}-s{i}-n1.parquet",
                hour + i,
                hour + i + 1
            ),
            rows: 1,
            bytes: 100,
            md5: "0123456789abcdef0123456789abcdef".into(),
            metadata: None,
            footer_len: None,
        }
        };
        let mk_file = |i: i64| Output {
            key: format!(
                "processed/request/year=2027/month=01/day=15/hour=08/window={}-{}-{i}.parquet",
                hour + i,
                hour + i + 1
            ),
            rows: 1,
            bytes: 100,
            md5: "0123456789abcdef0123456789abcdef".into(),
            metadata: None,
            footer_len: None,
        };
        let read_block = |wm: &Value| -> Block {
            let day_key = wm["catalog"]["days"][day.to_string()].as_str().unwrap();
            let day_obj: Day = serde_json::from_slice(&rt.objects.borrow()[day_key]).unwrap();
            let blk_key = &day_obj.hours[&hour].key;
            serde_json::from_slice(&rt.objects.borrow()[blk_key]).unwrap()
        };

        // 1. 246 summaries + 200 raw files coalesce into a single Block when <= MANIFEST_LIMIT.
        let mut wm = json!({});
        let sums_a: Vec<Output> = (0..180).map(mk_sum).collect();
        wm = prepare_reserving(&store, &wm, "s-a", "v2", &[], &sums_a, &[], &[], 0).unwrap();
        let sums_b: Vec<Output> = (180..246).map(mk_sum).collect();
        wm = prepare_reserving(&store, &wm, "s-b", "v2", &[], &sums_b, &[], &[], 0).unwrap();
        let files_a: Vec<Output> = (0..200).map(mk_file).collect();
        wm = prepare_reserving(&store, &wm, "f-a", "v2", &files_a, &[], &[], &[], 0).unwrap();
        let blk = read_block(&wm);
        assert_eq!(blk.summaries.len(), 246);
        assert_eq!(blk.files.len(), 200);
        assert!(blk.previous.is_none());

        // 2. Summaries coalesce through MAX_BLOCK_SUMMARIES (512) and split on 513.
        rt.remaining.set(200);
        let sums_512: Vec<Output> = (0..MAX_BLOCK_SUMMARIES as i64).map(mk_sum).collect();
        let mut wm_s = json!({});
        wm_s =
            prepare_reserving(&store, &wm_s, "s-512", "v2", &[], &sums_512, &[], &[], 0).unwrap();
        let blk_512 = read_block(&wm_s);
        assert_eq!(blk_512.summaries.len(), MAX_BLOCK_SUMMARIES);
        assert!(blk_512.previous.is_none());
        let sum_extra = mk_sum(MAX_BLOCK_SUMMARIES as i64);
        wm_s = prepare_reserving(
            &store,
            &wm_s,
            "s-513",
            "v2",
            &[],
            std::slice::from_ref(&sum_extra),
            &[],
            &[],
            0,
        )
        .unwrap();
        let blk_513 = read_block(&wm_s);
        assert_eq!(blk_513.summaries.len(), 1);
        assert!(blk_513.previous.is_some());

        // 3. Files coalesce through MAX_BLOCK_ENTRIES (256) and split on 257.
        rt.remaining.set(200);
        let files_256: Vec<Output> = (0..MAX_BLOCK_ENTRIES as i64).map(mk_file).collect();
        let mut wm_f = json!({});
        wm_f =
            prepare_reserving(&store, &wm_f, "f-256", "v2", &files_256, &[], &[], &[], 0).unwrap();
        let blk_256 = read_block(&wm_f);
        assert_eq!(blk_256.files.len(), MAX_BLOCK_ENTRIES);
        assert!(blk_256.previous.is_none());
        let file_extra = mk_file(MAX_BLOCK_ENTRIES as i64);
        wm_f = prepare_reserving(
            &store,
            &wm_f,
            "f-257",
            "v2",
            std::slice::from_ref(&file_extra),
            &[],
            &[],
            &[],
            0,
        )
        .unwrap();
        let blk_257 = read_block(&wm_f);
        assert_eq!(blk_257.files.len(), 1);
        assert!(blk_257.previous.is_some());

        // 4. Byte-size limit strictly splits above MANIFEST_LIMIT even with only 2 entries.
        rt.remaining.set(200);
        let big_a = Output {
            md5: "a".repeat(300_000),
            ..mk_file(0)
        };
        let big_b = Output {
            md5: "b".repeat(300_000),
            ..mk_file(1)
        };
        let mut wm_b = json!({});
        wm_b = prepare_reserving(
            &store,
            &wm_b,
            "big-a",
            "v2",
            std::slice::from_ref(&big_a),
            &[],
            &[],
            &[],
            0,
        )
        .unwrap();
        let blk_big_a = read_block(&wm_b);
        assert_eq!(blk_big_a.files.len(), 1);
        assert!(blk_big_a.previous.is_none());
        wm_b = prepare_reserving(
            &store,
            &wm_b,
            "big-b",
            "v2",
            std::slice::from_ref(&big_b),
            &[],
            &[],
            &[],
            0,
        )
        .unwrap();
        let blk_big_b = read_block(&wm_b);
        assert_eq!(blk_big_b.files.len(), 1);
        assert!(blk_big_b.previous.is_some());
    }

    #[test]
    fn summary_counts_deduplicate_and_backfill_without_drift() {
        let svc = test_service();
        let hour = 1_800_000_000i64;
        let day = day_start(hour);
        let rt = MockRt {
            kv: RefCell::new(BTreeMap::new()),
            objects: RefCell::new(BTreeMap::new()),
            remaining: Cell::new(200),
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
        let mk_sum = |i: i64| {
            Output {
            key: format!(
                "processed/summary/request/year=2027/month=01/day=15/hour=08/summary={}-{}-s{i}-n1.parquet",
                hour + i,
                hour + i + 1
            ),
            rows: 1,
            bytes: 100,
            md5: "0123456789abcdef0123456789abcdef".into(),
            metadata: None,
            footer_len: None,
        }
        };
        let read_day = |wm: &Value| -> Day {
            let day_key = wm["catalog"]["days"][day.to_string()].as_str().unwrap();
            serde_json::from_slice(&rt.objects.borrow()[day_key]).unwrap()
        };
        let rewrite_day = |wm: &mut Value, mutate: &dyn Fn(&mut Day)| {
            let mut day_obj = read_day(wm);
            mutate(&mut day_obj);
            let body = serde_json::to_vec(&day_obj).unwrap();
            let digest = compute_common::crypto::sha256_hex(&body);
            let key = format!("{}processed/_catalog/{digest}.json", scope(&svc));
            rt.objects.borrow_mut().insert(key.clone(), body);
            wm["catalog"]["days"][day.to_string()] = json!(key);
        };

        let s0 = mk_sum(0);
        let s1 = mk_sum(1);
        let mut wm = json!({});

        // Duplicate summary within a single commit counts once.
        wm = prepare_reserving(
            &store,
            &wm,
            "dup-in-commit",
            "v2",
            &[],
            &[s0.clone(), s0.clone()],
            &[],
            &[],
            0,
        )
        .unwrap();
        let day_obj = read_day(&wm);
        assert_eq!(day_obj.summary_counts.get(&hour).copied(), Some(1));
        let blk: Block =
            serde_json::from_slice(&rt.objects.borrow()[&day_obj.hours[&hour].key]).unwrap();
        assert_eq!(blk.summaries.len(), 1);

        // Re-committing an existing summary does not drift summary_counts.
        let gets_before = rt.gets.get();
        wm = prepare_reserving(
            &store,
            &wm,
            "recommit",
            "v2",
            &[],
            std::slice::from_ref(&s0),
            &[],
            &[],
            0,
        )
        .unwrap();
        assert_eq!(read_day(&wm).summary_counts.get(&hour).copied(), Some(1));
        // Only Day + parent Block reads, no extra chain walk.
        assert_eq!(rt.gets.get() - gets_before, 2);

        // Overlapping commit adds only the new summary key.
        wm = prepare_reserving(
            &store,
            &wm,
            "overlap",
            "v2",
            &[],
            &[s0.clone(), s1.clone()],
            &[],
            &[],
            0,
        )
        .unwrap();
        assert_eq!(read_day(&wm).summary_counts.get(&hour).copied(), Some(2));

        // Pre-existing single-block hour missing summary_counts is backfilled.
        rewrite_day(&mut wm, &|d| {
            d.summary_counts.remove(&hour);
        });
        wm = prepare_reserving(
            &store,
            &wm,
            "backfill",
            "v2",
            &[],
            std::slice::from_ref(&s0),
            &[],
            &[],
            0,
        )
        .unwrap();
        assert_eq!(read_day(&wm).summary_counts.get(&hour).copied(), Some(2));

        // Pre-existing single-block hour with drifted count self-heals.
        rewrite_day(&mut wm, &|d| {
            d.summary_counts.insert(hour, 99);
        });
        wm = prepare_reserving(
            &store,
            &wm,
            "heal",
            "v2",
            &[],
            std::slice::from_ref(&s0),
            &[],
            &[],
            0,
        )
        .unwrap();
        assert_eq!(read_day(&wm).summary_counts.get(&hour).copied(), Some(2));

        // Split multi-block hour deduplicates against parent.summaries without extra GETs.
        let mut wm_split = json!({});
        let sums_512: Vec<Output> = (0..MAX_BLOCK_SUMMARIES as i64).map(mk_sum).collect();
        wm_split = prepare_reserving(
            &store,
            &wm_split,
            "s-512",
            "v2",
            &[],
            &sums_512,
            &[],
            &[],
            0,
        )
        .unwrap();
        let s512 = mk_sum(MAX_BLOCK_SUMMARIES as i64);
        let gets_before = rt.gets.get();
        wm_split = prepare_reserving(
            &store,
            &wm_split,
            "s-overlap-split",
            "v2",
            &[],
            &[s0.clone(), s512],
            &[],
            &[],
            0,
        )
        .unwrap();
        assert_eq!(rt.gets.get() - gets_before, 2);
        assert_eq!(
            read_day(&wm_split).summary_counts.get(&hour).copied(),
            Some(MAX_BLOCK_SUMMARIES as u64 + 1)
        );
        wm_split = prepare_reserving(
            &store,
            &wm_split,
            "s-dup-after-split",
            "v2",
            &[],
            std::slice::from_ref(&s0),
            &[],
            &[],
            0,
        )
        .unwrap();
        assert_eq!(
            read_day(&wm_split).summary_counts.get(&hour).copied(),
            Some(MAX_BLOCK_SUMMARIES as u64 + 1)
        );

        // Missing summary_counts on a multi-block hour stays absent rather than writing a partial count.
        rewrite_day(&mut wm_split, &|d| {
            d.summary_counts.remove(&hour);
        });
        wm_split = prepare_reserving(
            &store,
            &wm_split,
            "s-no-partial-backfill",
            "v2",
            &[],
            std::slice::from_ref(&s0),
            &[],
            &[],
            0,
        )
        .unwrap();
        assert!(!read_day(&wm_split).summary_counts.contains_key(&hour));
    }

    #[test]
    fn read_reserving_skips_retry_below_reserve_floor() {
        use crate::admin::{FosRequest, FosResponse};
        use crate::setup::SetupStores;
        use std::cell::Cell;
        use std::time::Instant;

        struct ReserveRt {
            remaining: Cell<u32>,
            calls: Cell<u32>,
            body: Vec<u8>,
        }
        impl SetupStores for ReserveRt {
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
        impl Runtime for ReserveRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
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
                self.remaining.get()
            }
            fn admin_wait(&self, _: u64) {}
            fn admin_fos(&self, _: FosRequest<'_>) -> Result<FosResponse, String> {
                let left = self.remaining.get().checked_sub(1).expect("call budget");
                self.remaining.set(left);
                let n = self.calls.get() + 1;
                self.calls.set(n);
                Ok(if n == 1 {
                    FosResponse {
                        status: 503,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    }
                } else {
                    FosResponse {
                        status: 200,
                        body: self.body.clone(),
                        cdn_cache: None,
                        retry_after: None,
                    }
                })
            }
        }

        let service = test_service();
        let body = serde_json::to_vec(&Day {
            version: VERSION,
            service_id: Some(service.service_id.clone()),
            ..Default::default()
        })
        .unwrap();
        let rt_low = ReserveRt {
            remaining: Cell::new(5),
            calls: Cell::new(0),
            body: body.clone(),
        };
        let store_low = Store {
            runtime: &rt_low,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        assert_eq!(
            read_reserving::<Day, _>(&store_low, "processed/_catalog/day.json", 4)
                .err()
                .as_deref(),
            Some("get_http_503")
        );
        assert_eq!(rt_low.calls.get(), 1);
        assert_eq!(rt_low.remaining.get(), 4);

        let rt_ok = ReserveRt {
            remaining: Cell::new(6),
            calls: Cell::new(0),
            body,
        };
        let store_ok = Store {
            runtime: &rt_ok,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let day = read_reserving::<Day, _>(&store_ok, "processed/_catalog/day.json", 4)
            .expect("retry should succeed when reserve + 2 calls remain");
        assert_eq!(day.version, VERSION);
        assert_eq!(rt_ok.calls.get(), 2);
        assert_eq!(rt_ok.remaining.get(), 4);
    }

    #[test]
    fn day_compaction_multi_block_empty_raw_hours_and_summary_counts_self_heal() {
        let svc = test_service();
        let hour = 1_800_000_000i64;
        let day = day_start(hour);
        let mk_raw = |i: i64| Output {
            key: format!(
                "processed/request/year=2027/month=01/day=15/hour=08/window={}-{}-{i}.parquet",
                hour + i,
                hour + i + 1
            ),
            rows: 10,
            bytes: 100,
            md5: "0123456789abcdef0123456789abcdef".into(),
            metadata: None,
            footer_len: None,
        };
        let mk_sum = |i: i64| {
            Output {
            key: format!(
                "processed/summary/request/year=2027/month=01/day=15/hour=08/summary={}-{}-s{i}-n1.parquet",
                hour + i,
                hour + i + 1
            ),
            rows: 1,
            bytes: 50,
            md5: "0123456789abcdef0123456789abcdef".into(),
            metadata: None,
            footer_len: None,
        }
        };
        let mk_day_compact = |rows: u64, sources: &[&str]| {
            let owned: Vec<String> = sources.iter().map(|s| (*s).to_owned()).collect();
            let key = crate::telemetry::compact::compact_key(
                "processed/request/year=2027/month=01/day=15/",
                day as u64,
                (day + 86_400) as u64,
                &owned,
                rows,
            );
            Output {
                key,
                rows,
                bytes: 200,
                md5: "0123456789abcdef0123456789abcdef".into(),
                metadata: None,
                footer_len: None,
            }
        };
        fn put_obj<T: Serialize>(rt: &MockRt, svc: &Service, val: &T) -> String {
            let body = serde_json::to_vec(val).unwrap();
            let digest = compute_common::crypto::sha256_hex(&body);
            let key = format!("{}processed/_catalog/{digest}.json", scope(svc));
            rt.objects.borrow_mut().insert(key.clone(), body);
            key
        }
        let read_day = |rt: &MockRt, wm: &Value| -> Day {
            let day_key = wm["catalog"]["days"][day.to_string()].as_str().unwrap();
            serde_json::from_slice(&rt.objects.borrow()[day_key]).unwrap()
        };
        let setup_chain = |blocks: Vec<(Vec<Output>, Vec<Output>, Vec<String>)>,
                           total_rows: u64,
                           drifted_summary_count: u64| {
            let rt = MockRt {
                kv: RefCell::new(BTreeMap::new()),
                objects: RefCell::new(BTreeMap::new()),
                remaining: Cell::new(200),
                gets: Cell::new(0),
            };
            let mut prev: Option<Reference> = None;
            for (idx, (files, summaries, replaces)) in blocks.into_iter().enumerate() {
                let gen = (idx + 1) as u64;
                let blk = Block {
                    version: VERSION,
                    service_id: svc.service_id.clone(),
                    generation: gen,
                    hour,
                    previous: prev,
                    files,
                    summaries,
                    replaces,
                    committed_at: BTreeMap::new(),
                };
                let key = put_obj(&rt, &svc, &blk);
                prev = Some(Reference {
                    key,
                    generation: gen,
                });
            }
            let head_gen = prev.as_ref().unwrap().generation;
            let day_obj = Day {
                version: VERSION,
                service_id: Some(svc.service_id.clone()),
                hours: BTreeMap::from([(hour, prev.unwrap())]),
                statistics: Statistics {
                    earliest: Some(hour),
                    latest: Some(hour + 3600),
                    earliest_log: Some(hour),
                    latest_log: Some(hour + 3600),
                    rows: total_rows,
                },
                summary_counts: BTreeMap::from([(hour, drifted_summary_count)]),
                ..Default::default()
            };
            let day_key = put_obj(&rt, &svc, &day_obj);
            let wm = json!({
                "catalog": Head {
                    version: VERSION,
                    generation: head_gen,
                    recent: vec![Event {
                        cursor: String::new(),
                        generation: head_gen,
                        committed_at: None,
                        manifest: None,
                    }],
                    days: BTreeMap::from([(day, day_key)]),
                    statistics: BTreeMap::from([(day, day_obj.statistics.clone())]),
                    ..Default::default()
                }
            });
            (rt, wm)
        };

        let f1 = mk_raw(1);
        let f2 = mk_raw(2);
        let f3 = mk_raw(3);
        let f_live = mk_raw(4);
        let s0 = mk_sum(0);
        let s1 = mk_sum(1);
        let s2 = mk_sum(2);

        // (b1) Multi-block chain where every raw file is retired by the chain + day compaction
        // marks the hour empty and self-heals drifted summary_counts (deduplicating s0 across blocks).
        let (rt, wm) = setup_chain(
            vec![
                (vec![f1.clone()], vec![s0.clone()], vec![]),
                (vec![f2.clone()], vec![s1.clone()], vec![f1.key.clone()]),
                (vec![f3.clone()], vec![s0.clone()], vec![f2.key.clone()]),
            ],
            10,
            99,
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let dc = mk_day_compact(10, &[&f3.key]);
        let wm = prepare_reserving(
            &store,
            &wm,
            "compaction",
            "v2",
            std::slice::from_ref(&dc),
            &[],
            &[],
            std::slice::from_ref(&f3.key),
            0,
        )
        .unwrap();
        let after_dc = read_day(&rt, &wm);
        assert!(after_dc.empty_raw_hours.contains(&hour));
        assert_eq!(after_dc.summary_counts.get(&hour).copied(), Some(2));

        // (b2) Late summary-only commit on a multi-block empty hour preserves empty_raw_hours.
        let mut sums_512: Vec<Output> = (0..MAX_BLOCK_SUMMARIES as i64).map(mk_sum).collect();
        sums_512.push(s2.clone());
        let (rt_sum, wm_sum) = setup_chain(
            vec![
                (vec![f1.clone()], vec![s0.clone()], vec![]),
                (
                    vec![f2.clone()],
                    sums_512[..MAX_BLOCK_SUMMARIES].to_vec(),
                    vec![f1.key.clone()],
                ),
            ],
            10,
            99,
        );
        let store_sum = Store {
            runtime: &rt_sum,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let dc2 = mk_day_compact(10, &[&f2.key]);
        let wm_sum = prepare_reserving(
            &store_sum,
            &wm_sum,
            "compaction",
            "v2",
            std::slice::from_ref(&dc2),
            &[],
            &[],
            std::slice::from_ref(&f2.key),
            0,
        )
        .unwrap();
        assert!(read_day(&rt_sum, &wm_sum).empty_raw_hours.contains(&hour));
        let wm_late = prepare_reserving(
            &store_sum,
            &wm_sum,
            "summary",
            "v2",
            &[],
            std::slice::from_ref(&mk_sum(MAX_BLOCK_SUMMARIES as i64 + 1)),
            &[],
            &[],
            0,
        )
        .unwrap();
        let after_late = read_day(&rt_sum, &wm_late);
        assert!(after_late.empty_raw_hours.contains(&hour));

        // (b3) Unretired live raw file in root block keeps empty_raw_hours false while still
        // proving the full chain; a live raw file in a middle block stops before root so
        // drifted summary_counts is NOT overwritten.
        let (rt_live, wm_live) = setup_chain(
            vec![
                (vec![f_live.clone()], vec![s0.clone()], vec![]),
                (vec![f1.clone()], vec![s1.clone()], vec![]),
                (vec![f2.clone()], vec![s2.clone()], vec![f1.key.clone()]),
            ],
            20,
            99,
        );
        let store_live = Store {
            runtime: &rt_live,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let dc_live = mk_day_compact(10, &[&f2.key]);
        let wm_live = prepare_reserving(
            &store_live,
            &wm_live,
            "compaction",
            "v2",
            std::slice::from_ref(&dc_live),
            &[],
            &[],
            std::slice::from_ref(&f2.key),
            0,
        )
        .unwrap();
        let after_live = read_day(&rt_live, &wm_live);
        assert!(!after_live.empty_raw_hours.contains(&hour));
        assert_eq!(after_live.summary_counts.get(&hour).copied(), Some(3));

        let (rt_partial, wm_partial) = setup_chain(
            vec![
                (vec![f1.clone()], vec![s0.clone()], vec![]),
                (vec![f_live], vec![s1.clone()], vec![]),
                (vec![f2.clone()], vec![s2.clone()], vec![f1.key.clone()]),
            ],
            30,
            99,
        );
        let store_partial = Store {
            runtime: &rt_partial,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let dc_partial = mk_day_compact(10, &[&f2.key]);
        let wm_partial = prepare_reserving(
            &store_partial,
            &wm_partial,
            "compaction",
            "v2",
            std::slice::from_ref(&dc_partial),
            &[],
            &[],
            std::slice::from_ref(&f2.key),
            0,
        )
        .unwrap();
        let after_partial = read_day(&rt_partial, &wm_partial);
        assert!(!after_partial.empty_raw_hours.contains(&hour));
        assert_eq!(after_partial.summary_counts.get(&hour).copied(), Some(99));

        // (b4) retired_seen exceeding the Preparing size guard aborts proving emptiness cleanly
        // without failing compaction with catalog_preparation_too_large.
        let pad = "p".repeat(230);
        let big_replaces_1: Vec<String> = (0..1_000)
            .map(|i| format!("processed/request/old-1-{i:04}-{pad}.parquet"))
            .collect();
        let big_replaces_2: Vec<String> = (0..1_000)
            .map(|i| format!("processed/request/old-2-{i:04}-{pad}.parquet"))
            .collect();
        let (rt_big, wm_big) = setup_chain(
            vec![
                (vec![f1.clone()], vec![s0.clone()], big_replaces_1),
                (vec![f2.clone()], vec![s1.clone()], big_replaces_2),
                (vec![f3.clone()], vec![s2.clone()], vec![f2.key.clone()]),
            ],
            10,
            99,
        );
        let store_big = Store {
            runtime: &rt_big,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let dc_big = mk_day_compact(10, &[&f3.key]);
        let wm_big = prepare_reserving(
            &store_big,
            &wm_big,
            "compaction",
            "v2",
            std::slice::from_ref(&dc_big),
            &[],
            &[],
            std::slice::from_ref(&f3.key),
            0,
        )
        .unwrap();
        let after_big = read_day(&rt_big, &wm_big);
        assert!(!after_big.empty_raw_hours.contains(&hour));

        // (c) Hour compaction stopping before root keeps drifted summary_counts unchanged.
        let (rt_hc, wm_hc) = setup_chain(
            vec![
                (vec![f1.clone()], vec![s0.clone()], vec![]),
                (vec![f2.clone()], vec![s1.clone()], vec![]),
            ],
            20,
            99,
        );
        let store_hc = Store {
            runtime: &rt_hc,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let f_new = mk_raw(9);
        let wm_hc = prepare_reserving(
            &store_hc,
            &wm_hc,
            "compaction",
            "v2",
            std::slice::from_ref(&f_new),
            &[],
            &[],
            std::slice::from_ref(&f2.key),
            0,
        )
        .unwrap();
        let after_hc = read_day(&rt_hc, &wm_hc);
        assert_eq!(after_hc.summary_counts.get(&hour).copied(), Some(99));
    }

    #[test]
    fn day_is_fully_compacted_handles_retention_straddling_row_groups() {
        use crate::ingest::file_metadata::{Column, Metadata, RowGroup};
        let day = 1_800_000_000 - 1_800_000_000 % 86_400;
        let first_live_hour = day + 6 * 3600;
        let make_compact = |lo_ms: i64, hi_ms: i64| Output {
            key: format!(
                "processed/request/{}compact={}-{}-c2-n100-0000000000000001.parquet",
                crate::ingest::bundle::day_dir(day),
                day,
                day + 86_400
            ),
            rows: 100,
            bytes: 1000,
            metadata: Some(Metadata {
                columns_complete: true,
                row_groups: vec![RowGroup {
                    rows: 100,
                    columns: vec![Column {
                        name: "ts_ms".into(),
                        offset: 0,
                        length: 0,
                        physical_type: "INT64".into(),
                        nulls: Some(0),
                        min: Some(hex::encode(lo_ms.to_le_bytes())),
                        max: Some(hex::encode(hi_ms.to_le_bytes())),
                    }],
                }],
            }),
            ..Default::default()
        };
        let mut d = Day {
            version: VERSION,
            hours: BTreeMap::from([(first_live_hour, Reference::default())]),
            statistics: Statistics {
                rows: 100,
                ..Default::default()
            },
            day_compacts: vec![make_compact(
                first_live_hour * 1000,
                (first_live_hour + 60) * 1000,
            )],
            ..Default::default()
        };
        assert!(d.is_fully_compacted());
        d.day_compacts = vec![make_compact(
            (first_live_hour - 1) * 1000,
            (first_live_hour + 60) * 1000,
        )];
        assert!(!d.is_fully_compacted());
    }

    struct EventsRt {
        kv: RefCell<BTreeMap<String, Result<Option<Record>, String>>>,
        get_calls: RefCell<Vec<String>>,
        get_many_calls: RefCell<Vec<Vec<String>>>,
    }

    impl SetupStores for EventsRt {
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

    impl Runtime for EventsRt {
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
            1_800_003_600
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
            self.get_calls.borrow_mut().push(key.to_owned());
            self.kv.borrow().get(key).cloned().unwrap_or(Ok(None))
        }
        fn admin_get_many(&self, keys: &[&str]) -> Vec<Result<Option<Record>, String>> {
            self.get_many_calls
                .borrow_mut()
                .push(keys.iter().map(|k| (*k).to_owned()).collect());
            keys.iter()
                .map(|key| self.kv.borrow().get(*key).cloned().unwrap_or(Ok(None)))
                .collect()
        }
        fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
            Ok(true)
        }
    }

    #[test]
    fn events_fetches_request_and_rum_watermarks_via_admin_get_many() {
        let mut service = test_service();
        service.rum.enabled = true;
        service.rum.log_period = 60;
        let rum_key = super::super::watermark_key(super::super::rum::STREAM);
        let rt = EventsRt {
            kv: RefCell::new(BTreeMap::from([
                (
                    WATERMARK_KEY.into(),
                    Ok(Some(Record {
                        generation: "1".into(),
                        value: json!({
                            "catalog": {
                                "version": VERSION,
                                "generation": 4,
                                "recent": [{"cursor": "svc:4", "generation": 4, "committed_at": "2027-01-01T00:00:00Z"}]
                            }
                        }),
                    })),
                ),
                (
                    rum_key.clone(),
                    Ok(Some(Record {
                        generation: "2".into(),
                        value: json!({ super::super::RUM_STATS_FIELD: { "at": 1_800_003_555 } }),
                    })),
                ),
            ])),
            get_calls: Default::default(),
            get_many_calls: Default::default(),
        };
        let body = events(&rt, &service, "cursor=svc:4").unwrap();
        assert!(body.contains("retry: 30000\n"), "{body}");
        assert!(body.contains("id: svc:4:r1800003555\n"), "{body}");
        assert!(body.contains("event: rum\n"), "{body}");
        assert!(rt.get_calls.borrow().is_empty());
        assert_eq!(
            *rt.get_many_calls.borrow(),
            vec![vec![WATERMARK_KEY.to_owned(), rum_key.clone()]]
        );

        rt.kv
            .borrow_mut()
            .insert(rum_key.clone(), Err("rum_kv_down".into()));
        assert_eq!(events(&rt, &service, "").unwrap_err(), "rum_kv_down");

        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), Err("req_kv_down".into()));
        assert_eq!(events(&rt, &service, "").unwrap_err(), "req_kv_down");
    }

    #[test]
    fn events_reads_only_request_watermark_when_rum_disabled() {
        let mut service = test_service();
        service.rum.enabled = false;
        let rt = EventsRt {
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.into(),
                Ok(Some(Record {
                    generation: "1".into(),
                    value: json!({}),
                })),
            )])),
            get_calls: Default::default(),
            get_many_calls: Default::default(),
        };
        let body = events(&rt, &service, "").unwrap();
        assert!(body.contains("id: svc:0\n"), "{body}");
        assert_eq!(*rt.get_calls.borrow(), vec![WATERMARK_KEY.to_owned()]);
        assert!(rt.get_many_calls.borrow().is_empty());
    }
}
