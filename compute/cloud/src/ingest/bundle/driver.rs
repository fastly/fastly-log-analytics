use super::{
    keys::{
        bundle_list_surrogate, bundle_prefix, day_bundle_key, day_dir, file_name, hour_bundle_key,
        hour_end_key, name_rows, open_bundle_key, parse_name, parse_sub_name, partial_fp,
        quarter_bundle_key, sub_bundle_key, NameKind, SubName, Unit, CLOSE_SLACK_S,
        CMCD_OPEN_BUNDLE_MIN, CMCD_STATE_KEY, CMCD_TABLE, DAY_PARTIAL_DROP_VCPU_MS, DAY_S,
        DAY_VCPU_STOP_MS, DAY_WRITE_VCPU_STOP_MS, FINAL_FOLD_VCPU_STOP_MS,
        FINAL_LINEAR_MEMORY_STOP_BYTES, FINAL_WRITE_VCPU_STOP_MS, HEAL_INTERVAL_S, HEAP_STOP_MIB,
        HOUR_S, LINEAR_MEMORY_STOP_BYTES, LOOKBACK_DAYS, MAX_SOURCES, MERGE_VCPU_STOP_MS,
        NODE_VCPU_STOP_MS, OPEN_BATCH_SOURCES, OPEN_BUNDLE_MAX_NEW, OPEN_BUNDLE_MIN,
        OPEN_COMBINED_WRITE_VCPU_STOP_MS, OPEN_SUB_SWITCH_PARTIAL_BYTES, OPEN_WRITE_VCPU_STOP_MS,
        PAIRING_VCPU_STOP_MS, PARTIAL_CAP_DROP_VCPU_MS, QUARTER_S, RETIRE_GRACE_S,
        REVISIT_INTERVAL_S, REVISIT_S, RUM_OPEN_BUNDLE_MIN, RUM_STATE_KEY, RUM_TABLE,
        SMALL_MAX_SOURCES, SMALL_OPEN_BUNDLE_MAX_NEW, STAGE_CALL_RESERVE, STAGE_VCPU_RESERVE_MS,
        STATE_KEY, SUB_MIN_WINDOWS, TABLE, TREE_ENCODE_HARD_VCPU_STOP_MS, TREE_FINISH_VCPU_STOP_MS,
        TREE_FOLD_SWITCH_PARTIAL_BYTES, VCPU_STOP_MS, WALL_STOP, WORKER_CALL_RESERVE,
        WRITE_VCPU_STOP_MS,
    },
    merge::{Acc, Fold},
    partial_io::{
        is_part_key, is_partial_unreadable, packed_part_key, parse_packed_header, unreadable,
        PARTIAL_MAGIC, PARTIAL_PART_LIMIT,
    },
};
use crate::ingest::{
    cmcd_summary, hour_dir, raw_key_minute, raw_prefix, rum_summary, scope,
    storage::{ListRequest, Object, Store, CDN_READ_LIMIT},
    summary, WATERMARK_KEY,
};
use crate::shell::Runtime;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap};

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct BundleReport {
    /// Hour and day bundles written.
    pub hours: u32,
    pub days: u32,
    /// Partials written by builds that will resume next execution.
    pub partials: u32,
    /// Sources (and partials) read and merged.
    pub sources: u64,
    pub rows: u64,
    pub bytes_written: u64,
    /// Replaced bundles and finished partials deleted.
    pub deleted: u64,
    /// Partials that could not be decoded, deleted so their build starts over.
    pub discarded: u32,
    /// Catalog blocks walked while building window inventories.
    pub inventory_blocks: u32,
    pub more_pending: bool,
    /// `wall_time` or `vcpu` when a time limit ended the run early.
    pub stopped: Option<&'static str>,
    /// Compact diagnostic context recorded when `stopped` is set inside `build` or `day`.
    pub stop_detail: Option<String>,
    pub unit: Option<&'static str>,
    pub fold_ms: u64,
    pub write_ms: u64,
    pub backend_calls: u32,
    pub cas_conflicts: u64,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenCheck {
    pub marker: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_settle_at: Option<i64>,
}

const OPEN_CHECK_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(7200);
const OPEN_CHECK_CACHE_RESERVE: u32 = 4;
const HEAL_RETRY_COOLDOWN_S: i64 = 300;
const CLEANUP_CALL_HEADROOM: u32 = 10;
const CLEANUP_MAX_DEFER_S: u64 = 3600;
const CLEANUP_RETIRED_HIGH_WATER: usize = 128;
const MAX_DAY_BACKFILL_CHECKS_PER_PASS: usize = 2;

fn canonical_matches_logical(bundles: &str, canonical: &str, logical: &str) -> bool {
    let Some(relative) = logical.strip_prefix(bundles) else {
        return false;
    };
    let Some(rest) = canonical
        .strip_prefix(bundles)
        .and_then(|s| s.strip_prefix("sha256="))
    else {
        return false;
    };
    let Some((hash, tail)) = rest.split_once('/') else {
        return false;
    };
    hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()) && tail == relative
}

fn is_active_day_file(
    bundles: &str,
    state: &State,
    catalog: Option<&crate::ingest::catalog::Head>,
    publication: &crate::ingest::catalog::bundles::Coverage,
    check_any_listed_file: bool,
) -> bool {
    if publication.end - publication.start != DAY_S {
        return false;
    }
    if state.days.get(&publication.start).is_some_and(|saved| {
        saved == &publication.file.key
            || canonical_matches_logical(bundles, &publication.file.key, saved)
    }) {
        return true;
    }
    if catalog
        .and_then(|head| head.day_bundles.get(&publication.start))
        .and_then(|reference| state.files.get(&reference.key))
        .is_some_and(|file| file == &publication.file.key)
    {
        return true;
    }
    check_any_listed_file
        && state
            .files
            .values()
            .any(|file| file == &publication.file.key)
}

enum DayCountsLookup {
    Ready {
        sources: Vec<String>,
        counts: BTreeMap<i64, u64>,
    },
    Pending,
    Missing,
}

fn cleanup_urgent(record: Option<&crate::admin::Record>, now: u64) -> bool {
    let Some(record) = record else {
        return false;
    };
    let Ok(root) = crate::ingest::catalog::head(&record.value) else {
        return false;
    };
    root.bundle_retired.len() >= CLEANUP_RETIRED_HIGH_WATER
        || root
            .bundle_retired
            .values()
            .any(|&at| at > 0 && at <= now && now.saturating_sub(at) >= CLEANUP_MAX_DEFER_S)
}

fn open_check_cache_key(service: &crate::admin::Service, dataset: &str, hour: i64) -> String {
    let digest = Sha256::digest(
        format!(
            "{}\n{}\n{}\n{}\n{dataset}\n{hour}",
            service.service_id, service.fos_region, service.fos_bucket, service.fos_prefix
        )
        .as_bytes(),
    );
    format!("fla-open-check:v2:{}", hex::encode(&digest[..16]))
}

fn load_open_check_cache(
    runtime: &impl Runtime,
    service: &crate::admin::Service,
    dataset: &str,
    hour: i64,
) -> Option<OpenCheck> {
    if crate::shell::cache_ops_remaining(runtime) <= OPEN_CHECK_CACHE_RESERVE {
        return None;
    }
    let key = open_check_cache_key(service, dataset, hour);
    let (body, _) = runtime.core_cache_lookup(&key).ok()??;
    serde_json::from_slice(&body).ok()
}

fn store_open_check_cache(
    runtime: &impl Runtime,
    service: &crate::admin::Service,
    dataset: &str,
    hour: i64,
    entry: &OpenCheck,
) {
    if crate::shell::cache_ops_remaining(runtime) <= OPEN_CHECK_CACHE_RESERVE {
        return;
    }
    let Ok(body) = serde_json::to_vec(entry) else {
        return;
    };
    let key = open_check_cache_key(service, dataset, hour);
    let surrogate = format!("fla-open-check-{}-{dataset}", service.service_id);
    let _ = runtime.core_cache_put(
        &key,
        &[surrogate.as_str()],
        OPEN_CHECK_CACHE_TTL,
        body,
        Vec::new(),
    );
}

struct OpenCheckCtx<'a> {
    dataset: &'static str,
    checks: &'a mut BTreeMap<i64, OpenCheck>,
    marker: Option<String>,
    rum_watermark_loaded: bool,
    pending_cache: Vec<(i64, OpenCheck)>,
}

fn request_marker(watermark: Option<&crate::admin::Record>) -> Option<String> {
    watermark?.value["run_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn rum_marker(watermark: Option<&crate::admin::Record>) -> Option<String> {
    let value = &watermark?.value;
    if let Some(seqs) = value
        .get(crate::ingest::compaction::RUM_TABLE_SEQS_FIELD)
        .and_then(serde_json::Value::as_object)
    {
        let canonical: BTreeMap<&str, &serde_json::Value> =
            seqs.iter().map(|(k, v)| (k.as_str(), v)).collect();
        if !canonical.is_empty() {
            if let Ok(encoded) = serde_json::to_string(&canonical) {
                return Some(format!("seqs:{encoded}"));
            }
        }
    }
    value["run_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(|id| format!("run:{id}"))
}

fn open_bundle_covered(state: &State, hour: i64, window_count: usize) -> usize {
    state
        .open_bundles
        .get(&hour)
        .and_then(|key| parse_name(key))
        .filter(|name| name.kind == NameKind::Open && name.count <= window_count)
        .map_or(0, |name| name.count)
}

fn next_open_settle_at(
    sorted_windows: &[&str],
    open_covered: usize,
    open_min: usize,
) -> Option<i64> {
    if sorted_windows.len().saturating_sub(open_covered) < open_min {
        return None;
    }
    let end_idx = open_covered + open_min - 1;
    let mut max_end = i64::MIN;
    for key in &sorted_windows[..=end_idx] {
        let (_, end) = crate::ingest::catalog::file_bounds(key)?;
        max_end = max_end.max(end);
    }
    Some(max_end)
}

fn next_sub_settle_at(sorted_windows: &[&str], hour: i64, settled: i64) -> Option<i64> {
    (0..4i64)
        .filter_map(|q_idx| {
            let q_start = hour + q_idx * QUARTER_S;
            let q_end = q_start + QUARTER_S;
            if q_end <= settled {
                return None;
            }
            let count = sorted_windows
                .iter()
                .filter(|k| {
                    crate::ingest::catalog::file_bounds(k)
                        .is_some_and(|(a, b)| a >= q_start && b <= q_end)
                })
                .count();
            (count >= SUB_MIN_WINDOWS).then_some(q_end)
        })
        .next()
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Eq, Debug)]
pub(super) struct PartialStall {
    pub(super) key: String,
    pub(super) count: u8,
    pub(super) at: i64,
}

pub(super) struct StallState<'a> {
    pub(super) partial_stalls: &'a mut BTreeMap<String, PartialStall>,
    pub(super) tree_forced: &'a mut BTreeMap<String, i64>,
    pub(super) day_capped: Option<&'a mut BTreeMap<i64, String>>,
}

fn day_cap_key(final_key: &str, layout: &str) -> String {
    let layout_hash = compute_common::crypto::fnv1a64(layout.bytes());
    format!("{final_key}#l{layout_hash:016x}")
}

fn record_partial_stall(
    map: &mut BTreeMap<String, PartialStall>,
    folder: &str,
    key: &str,
    now: i64,
) -> u8 {
    match map.get_mut(folder) {
        Some(existing) if existing.key == key => {
            existing.count = existing.count.saturating_add(1);
            existing.at = now;
            existing.count
        }
        _ => {
            map.insert(
                folder.to_owned(),
                PartialStall {
                    key: key.to_owned(),
                    count: 1,
                    at: now,
                },
            );
            1
        }
    }
}

#[derive(Serialize, Deserialize, Default, Clone, PartialEq, Debug)]
pub(super) struct State {
    /// First hour (start, seconds) the forward pass has not bundled yet.
    pub(super) next_hour: Option<i64>,
    /// Current hour bundle per hour, while its day may still be (re)built or revisited.
    pub(super) hours: BTreeMap<i64, String>,
    /// Current open-hour partial bundle per open hour.
    #[serde(default)]
    pub(super) open_bundles: BTreeMap<i64, String>,
    /// Current reader-facing 15-minute quarter-hour bundle per quarter start (seconds).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) sub_bundles: BTreeMap<i64, String>,
    /// Recent closed small-dataset hours already checked for missing quarter `sub_bundle=` files.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(super) sub_checked_hours: BTreeSet<i64>,
    /// Current day bundle per day, while it may be revisited.
    pub(super) days: BTreeMap<i64, String>,
    /// Days to (re)build once the forward pass is past them.
    pub(super) dirty: BTreeSet<i64>,
    /// Next hour of an unfinished revisit pass.
    pub(super) revisit: Option<i64>,
    pub(super) revisited_at: i64,
    /// Replaced bundles and when they may be deleted.
    pub(super) retire: BTreeMap<String, i64>,
    /// Byte sizes of retired bundles so cross-execution deletes credit exact `bytes_deleted`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) retire_sizes: BTreeMap<String, u64>,
    #[serde(default)]
    pub(super) inventory: Option<crate::ingest::catalog::bundles::Inventory>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) open_inventories: BTreeMap<i64, crate::ingest::catalog::bundles::Inventory>,
    #[serde(default)]
    pub(super) publication: Option<crate::ingest::catalog::bundles::Coverage>,
    #[serde(default)]
    pub(super) catalog_hours: BTreeMap<i64, (crate::ingest::catalog::Reference, String)>,
    /// Content-addressed catalog day index key last checked for late closed-hour windows.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) catalog_days: BTreeMap<i64, String>,
    /// When this dataset last led a [`bundle_datasets`] execution and had work.
    #[serde(default)]
    pub(super) led: i64,
    /// The bundle file each listed catalog coverage names (both content-addressed, so a mapping
    /// never goes stale).
    #[serde(default)]
    pub(super) files: BTreeMap<String, String>,
    /// Hours and days last re-queued because the catalog lost their bundle, so one the catalog
    /// keeps refusing is retried only every [`REVISIT_INTERVAL_S`].
    #[serde(default)]
    pub(super) requeued: BTreeMap<i64, i64>,
    /// When [`Ctx::heal`] last checked every catalog bundle's file.
    #[serde(default)]
    pub(super) healed: i64,
    /// Earliest time (seconds) to retry an incomplete [`Ctx::drop_missing`] scan.
    #[serde(default)]
    pub(super) heal_retry_at: i64,
    /// The catalog generation of this bundler's last commit. A KV read can lag it by seconds, and
    /// a catalog from before it says nothing about what is listed now.
    #[serde(default)]
    pub(super) committed: u64,
    /// Consecutive unreadable failures per tree-fold partial key, used to break deterministic
    /// delete/rebuild loops instead of rewriting the same node forever.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) failed_partials: BTreeMap<String, u8>,
    /// Open-hour linear partial key that exhausted a fresh pass's vCPU on decode alone, so it is
    /// skipped until the hour closes (when tree-fold runs) or a different partial replaces it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) open_capped: BTreeMap<i64, String>,
    /// Consecutive fresh-worker zero-progress vCPU stops per folder's linear partial key,
    /// separate from `failed_partials` so `state_health()` does not report corrupt partials.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) partial_stalls: BTreeMap<String, PartialStall>,
    /// Closed unit folders whose unresumable linear partial was dropped below `sub_bundle_min()`,
    /// forcing `build_tree` on the next pass.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) tree_forced: BTreeMap<String, i64>,
    /// Closed days whose tree-fold partial nodes exhausted fresh-worker heap before pairing;
    /// readers keep reading exact hour bundles until the day's sources or layout change.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) day_capped: BTreeMap<i64, String>,
    /// Coverage keys for `catalog.day_bundles` already verified to carry current
    /// `hour_window_counts`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) day_counts_checked: BTreeMap<i64, String>,
}

/// Summary of the bundler's cursor lag and loop-breaker state derived from one KV GET.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BundleHealth {
    pub status: String,
    pub next_hour: Option<i64>,
    pub behind_hours: u64,
    pub stuck_partials: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failing_stages: Vec<String>,
}

/// Computes bundler lag and stuck-partial counts from stored `summary:bundle_state` JSON.
pub fn state_health(value: Option<&serde_json::Value>, now: i64, grace_s: i64) -> BundleHealth {
    #[derive(Deserialize, Default)]
    struct StateHealthView {
        #[serde(default)]
        next_hour: Option<i64>,
        #[serde(default)]
        failed_partials: BTreeMap<String, u8>,
    }
    let state: StateHealthView = value
        .cloned()
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default();
    let cutoff = now.saturating_sub(grace_s).div_euclid(HOUR_S) * HOUR_S;
    let behind_hours = match state.next_hour {
        Some(nh) if nh < cutoff => (cutoff.saturating_sub(nh) as u64).div_ceil(HOUR_S as u64),
        _ => 0,
    };
    let stuck_partials = state
        .failed_partials
        .values()
        .filter(|&&count| count >= 2)
        .count() as u32;
    let status = if stuck_partials > 0 {
        "error"
    } else if behind_hours > 0 {
        "delayed"
    } else {
        "ok"
    }
    .to_owned();
    BundleHealth {
        status,
        next_hour: state.next_hour,
        behind_hours,
        stuck_partials,
        ..Default::default()
    }
}

pub(super) enum Step {
    Done,
    Pending,
}

const PRESENT_LIST_BATCH: usize = 8;
const REVISIT_LIST_BATCH: usize = 4;

type ListKey = (String, Option<&'static str>);
type PrefetchedLists = HashMap<ListKey, Result<Vec<Object>, String>>;
type ListResults = Vec<Option<Result<Vec<Object>, String>>>;

pub(super) struct Ctx<'s, 'a, R: Runtime> {
    pub(super) store: &'s Store<'a, R>,
    pub(super) cdn_key: &'s str,
    pub(super) reserve: u32,
    pub(super) windows: String,
    pub(super) bundles: String,
    /// File-name prefix of the dataset's window sources (`summary=` or `window=`).
    pub(super) marker: &'static str,
    pub(super) now: i64,
    /// Hours with a window folder, per day listed this execution.
    pub(super) present: HashMap<i64, BTreeSet<i64>>,
    /// Prefetched full prefix listings from `list_all_many`, keyed by `(prefix, delimiter)`.
    pub(super) prefetched_lists: PrefetchedLists,
    pub(super) report: BundleReport,
    pub(super) catalog: crate::ingest::catalog::Head,
    /// Decoded catalog day indexes fetched this execution, keyed by immutable day key.
    pub(super) catalog_day_cache: HashMap<String, crate::ingest::catalog::Day>,
    pub(super) publication: Option<crate::ingest::catalog::bundles::Coverage>,
    /// Every bundle file the catalog lists, once [`Ctx::heal`] has mapped them this execution.
    pub(super) referenced: Option<BTreeSet<String>>,
    /// The vCPU [`Ctx::stop`] last read.
    pub(super) vcpu_seen: u64,
    /// Real runtime vCPU already spent before this dataset's `Ctx` started.
    pub(super) entry_vcpu_ms: u64,
}

/// What was read of a partial, `Err` when it cannot be read, `None` when out of calls.
type Resume<T> = Option<Result<T, String>>;

/// Cached partial object metadata carried across chained passes of one `bundle_stage` call.
/// Serializes as `"key"` when `size` is absent (for legacy callers) and `["key", size]` otherwise.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedPartial {
    pub key: String,
    pub size: Option<u64>,
}

impl CachedPartial {
    pub(super) fn new(key: String, size: u64) -> Self {
        Self {
            key,
            size: Some(size),
        }
    }
}

impl Serialize for CachedPartial {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.size {
            Some(size) => {
                use serde::ser::SerializeTuple;
                let mut tup = serializer.serialize_tuple(2)?;
                tup.serialize_element(&self.key)?;
                tup.serialize_element(&size)?;
                tup.end()
            }
            None => serializer.serialize_str(&self.key),
        }
    }
}

impl<'de> Deserialize<'de> for CachedPartial {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct CachedPartialVisitor;

        impl<'de> serde::de::Visitor<'de> for CachedPartialVisitor {
            type Value = CachedPartial;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a partial key string or [key, size] tuple")
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(CachedPartial {
                    key: v.to_owned(),
                    size: None,
                })
            }

            fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(CachedPartial { key: v, size: None })
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let key: String = seq
                    .next_element()?
                    .ok_or_else(|| serde::de::Error::invalid_length(0, &self))?;
                let size: u64 = seq
                    .next_element()?
                    .ok_or_else(|| serde::de::Error::invalid_length(1, &self))?;
                if seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                    return Err(serde::de::Error::invalid_length(3, &self));
                }
                Ok(CachedPartial {
                    key,
                    size: Some(size),
                })
            }
        }

        deserializer.deserialize_any(CachedPartialVisitor)
    }
}

/// An open hour's build: its state, how many windows its current snapshot covers and the end
/// (seconds) up to which its windows are settled.
pub(super) struct Open<'s> {
    pub(super) state: &'s mut State,
    pub(super) covered: usize,
    pub(super) settled: i64,
    pub(super) cached_partials: bool,
}

pub(super) struct Job<'j> {
    pub(super) sources: Vec<String>,
    pub(super) partials: Vec<String>,
    pub(super) final_key: Option<&'j str>,
    pub(super) folder: String,
    pub(super) start: i64,
    pub(super) unit: Unit,
    pub(super) coverage: Option<crate::ingest::catalog::bundles::Coverage>,
}

/// The most store calls [`Ctx::join_hours`] makes.
fn seam_calls<A: Fold>(unit: Unit, whole: bool) -> u32 {
    if A::JOINS_HOURS && unit == Unit::Hour {
        1 + u32::from(whole)
    } else {
        0
    }
}

fn linear_partial_bytes(best_key: &str, partial_sizes: &BTreeMap<String, u64>) -> u64 {
    partial_sizes
        .iter()
        .filter(|(k, _)| k.as_str() == best_key || is_part_key(best_key, k))
        .map(|(_, size)| *size)
        .sum()
}

fn has_multipart_partial(best_key: &str, partials: &[String]) -> bool {
    partials.iter().any(|k| is_part_key(best_key, k))
}

fn retained_sub_heads(partials: &[String]) -> Vec<&str> {
    partials
        .iter()
        .filter(|p| parse_sub_name(p).is_some())
        .map(String::as_str)
        .collect()
}

fn is_retained_sub_key(key: &str, heads: &[&str]) -> bool {
    parse_sub_name(key).is_some() || heads.iter().any(|head| is_part_key(head, key))
}

fn match_existing_sub(
    existing: &BTreeMap<(u8, usize), (SubName, String)>,
    nodes: &[(usize, usize, u64, String)],
    level: u8,
    idx: usize,
) -> Option<(SubName, String, usize)> {
    let start = nodes[idx].0;
    let (sub, key) = existing.get(&(level, start))?;
    let mut end = idx;
    let mut acc_count = 0usize;
    let mut acc_rows = 0u64;
    while end < nodes.len() && acc_count < sub.count {
        acc_count += nodes[end].1;
        acc_rows = acc_rows.saturating_add(nodes[end].2);
        end += 1;
    }
    (acc_count == sub.count && acc_rows == sub.rows).then(|| (*sub, key.clone(), end))
}

struct RetainQuarter<'a> {
    hour: i64,
    hour_folder: String,
    q_offset: usize,
    q_len: usize,
    open_partials: Option<&'a mut BTreeMap<i64, Vec<CachedPartial>>>,
}

struct SubRetain<'a> {
    open_partials: Option<&'a mut BTreeMap<i64, Vec<CachedPartial>>>,
    hour_retained_partials: &'a [String],
}

fn record_retained_partials(
    open_partials: Option<&mut BTreeMap<i64, Vec<CachedPartial>>>,
    hour: i64,
    written: Vec<(String, u64)>,
) {
    if let Some(entries) = open_partials.and_then(|map| map.get_mut(&hour)) {
        for (key, size) in written {
            if !entries.iter().any(|e| e.key == key) {
                entries.push(CachedPartial::new(key, size));
            }
        }
    }
}

fn matching_linear_partial_count(layout: &str, names: &[&str], key: &str) -> Option<usize> {
    let name = parse_name(key)?;
    (name.kind == NameKind::Partial
        && name.count > 0
        && name.count <= names.len()
        && partial_fp(layout, names[..name.count].iter().copied()) == name.fp)
        .then_some(name.count)
}

fn best_linear_partial<'a>(
    layout: &str,
    names: &[&str],
    partials: &'a [String],
) -> Option<(usize, &'a str)> {
    partials
        .iter()
        .filter_map(|key| {
            Some((
                matching_linear_partial_count(layout, names, key)?,
                key.as_str(),
            ))
        })
        .max()
}

fn should_switch_to_tree(
    unit: Unit,
    sources_len: usize,
    covered: usize,
    best_partial_key: Option<&str>,
    partials: &[String],
    partial_sizes: &BTreeMap<String, u64>,
) -> bool {
    let sub_bundle_min = unit.sub_bundle_min();
    let sub_chunk = unit.sub_chunk();
    let Some(best_key) = best_partial_key else {
        return sources_len >= sub_bundle_min;
    };
    let uncovered = sources_len.saturating_sub(covered);
    let partial_bytes = linear_partial_bytes(best_key, partial_sizes);
    // Avoid repeatedly re-encoding a multi-part linear partial (>= PARTIAL_PART_LIMIT) even when
    // few sources remain or the unit has fewer than sub_bundle_min sources.
    if uncovered >= 2
        && (partial_bytes >= PARTIAL_PART_LIMIT as u64 || has_multipart_partial(best_key, partials))
    {
        return true;
    }
    if sources_len < sub_bundle_min {
        return false;
    }
    (uncovered > sub_chunk && partial_bytes >= TREE_FOLD_SWITCH_PARTIAL_BYTES)
        || (uncovered >= sub_bundle_min && covered * 2 < sources_len)
}

struct HourListing {
    windows: Vec<String>,
    source_sizes: BTreeMap<String, u64>,
    partials: Vec<String>,
    partial_sizes: BTreeMap<String, u64>,
    sub_partials: BTreeMap<String, Vec<(String, u64)>>,
}

enum SourceFold {
    Folded,
    Deferred,
    Vanished { mutated: bool },
}

impl<R: Runtime> Ctx<'_, '_, R> {
    fn is_small_dataset(&self) -> bool {
        self.bundles.ends_with(&format!("/{RUM_TABLE}/"))
            || self.bundles.ends_with(&format!("/{CMCD_TABLE}/"))
    }

    fn open_bundle_min(&self) -> usize {
        if self.bundles.ends_with(&format!("/{RUM_TABLE}/")) {
            RUM_OPEN_BUNDLE_MIN
        } else if self.bundles.ends_with(&format!("/{CMCD_TABLE}/")) {
            CMCD_OPEN_BUNDLE_MIN
        } else {
            OPEN_BUNDLE_MIN
        }
    }

    fn open_bundle_max_new(&self) -> usize {
        if self.is_small_dataset() {
            SMALL_OPEN_BUNDLE_MAX_NEW
        } else {
            OPEN_BUNDLE_MAX_NEW
        }
    }

    fn max_sources(&self, open_hour: bool) -> usize {
        if open_hour && self.is_small_dataset() {
            SMALL_MAX_SOURCES
        } else {
            MAX_SOURCES
        }
    }

    fn has_non_inventory_work(&self) -> bool {
        self.report.bytes_written > 0
            || self.report.sources > 0
            || self.report.hours + self.report.days + self.report.partials > 0
            || self.report.deleted > 0
    }

    fn has_prior_work(&self) -> bool {
        self.has_non_inventory_work() || self.report.inventory_blocks > 0
    }

    fn memory_detail(&self) -> String {
        let runtime = self.store.runtime;
        let heap = runtime
            .heap_mib()
            .map_or_else(|| "none".to_owned(), |m| m.to_string());
        let mem = runtime
            .linear_memory_high_water_bytes()
            .map_or_else(|| "none".to_owned(), |b| b.to_string());
        format!("heap={heap}:mem={mem}")
    }

    fn read_day_cached(
        &mut self,
        key: &str,
    ) -> Result<Option<&crate::ingest::catalog::Day>, String> {
        if !self.catalog_day_cache.contains_key(key) {
            if !self.room(3) {
                return Ok(None);
            }
            let day = crate::ingest::catalog::read_day_reserving(self.store, key, self.reserve)?;
            self.catalog_day_cache.insert(key.to_owned(), day);
        }
        Ok(self.catalog_day_cache.get(key))
    }

    fn day_hour_head(
        &mut self,
        hour: i64,
    ) -> Result<Option<Option<crate::ingest::catalog::Reference>>, String> {
        let Some(key) = self
            .catalog
            .days
            .get(&(hour - hour.rem_euclid(DAY_S)))
            .cloned()
        else {
            return Ok(Some(None));
        };
        let Some(day) = self.read_day_cached(&key)? else {
            return Ok(None);
        };
        Ok(Some(day.hours.get(&hour).cloned()))
    }

    /// `closed` asks for every window of a closed hour, so an open-hour snapshot is retaken.
    pub(super) fn catalog_windows(
        &mut self,
        state: &mut State,
        hour: i64,
        closed: bool,
    ) -> Result<Option<Vec<String>>, String> {
        let inventory = if closed {
            if state.inventory.as_ref().is_none_or(|inventory| {
                inventory.hour != hour
                    || inventory.reset_generation != self.catalog.reset_generation
            }) {
                state.inventory = state.open_inventories.remove(&hour).filter(|inventory| {
                    inventory.reset_generation == self.catalog.reset_generation
                });
            }
            let needs_init = state.inventory.is_none();
            let needs_refresh = state
                .inventory
                .as_ref()
                .is_some_and(|inventory| !inventory.closed);
            if needs_init || needs_refresh {
                let Some(head) = self.day_hour_head(hour)? else {
                    return Ok(None);
                };
                if needs_init {
                    state.inventory = Some(crate::ingest::catalog::bundles::Inventory::new(
                        hour,
                        self.catalog.reset_generation,
                        self.catalog.generation,
                        head,
                        true,
                    ));
                } else if let Some(inventory) = state.inventory.as_mut() {
                    inventory.refresh(self.catalog.generation, head, true);
                }
            }
            state
                .inventory
                .as_mut()
                .ok_or("catalog_preparation_invalid")?
        } else {
            let needs_init = state.open_inventories.get(&hour).is_none_or(|inventory| {
                inventory.reset_generation != self.catalog.reset_generation
            });
            let needs_refresh = state.open_inventories.get(&hour).is_some_and(|inventory| {
                inventory.current.is_none() && inventory.generation < self.catalog.generation
            });
            if needs_init || needs_refresh {
                let Some(head) = self.day_hour_head(hour)? else {
                    return Ok(None);
                };
                if needs_init {
                    state.open_inventories.insert(
                        hour,
                        crate::ingest::catalog::bundles::Inventory::new(
                            hour,
                            self.catalog.reset_generation,
                            self.catalog.generation,
                            head,
                            false,
                        ),
                    );
                } else if let Some(inventory) = state.open_inventories.get_mut(&hour) {
                    inventory.refresh(self.catalog.generation, head, false);
                }
            }
            state
                .open_inventories
                .get_mut(&hour)
                .ok_or("catalog_preparation_invalid")?
        };
        let (complete, read_count) = crate::ingest::catalog::bundles::collect_counting(
            self.store,
            inventory,
            self.reserve + 2,
        )?;
        self.report.inventory_blocks += read_count;
        if !complete {
            return Ok(None);
        }
        Ok(Some(inventory.windows.iter().cloned().collect()))
    }

    fn room(&self, need: u32) -> bool {
        self.store.runtime.admin_remaining_calls() >= self.reserve + need
    }

    fn vcpu_with_reserve(&self, raw_vcpu_ms: u64) -> u64 {
        let kept = if self.reserve >= STAGE_CALL_RESERVE {
            STAGE_VCPU_RESERVE_MS
        } else {
            0
        };
        raw_vcpu_ms + kept
    }

    /// vCPU spent, with what the execution still needs after this pass.
    fn vcpu(&self) -> u64 {
        self.vcpu_with_reserve(self.store.runtime.vcpu_ms())
    }

    /// True only when a pass started with a worker's full vCPU budget and spent enough of it
    /// itself to prove a resumed linear partial cannot make progress.
    fn may_cap_or_drop_partial(&self, unit: Unit) -> bool {
        let min_spent = if unit == Unit::Day {
            DAY_PARTIAL_DROP_VCPU_MS
        } else {
            PARTIAL_CAP_DROP_VCPU_MS
        };
        self.reserve < STAGE_CALL_RESERVE
            && self.vcpu().saturating_sub(self.entry_vcpu_ms) >= min_spent
    }

    fn stop_with_raw_vcpu(&mut self, raw_vcpu_ms: u64) -> bool {
        let runtime = self.store.runtime;
        self.vcpu_seen = self.vcpu_with_reserve(raw_vcpu_ms);
        let reason = if runtime.admin_elapsed(self.store.started) >= WALL_STOP {
            Some("wall_time")
        } else if self.vcpu_seen >= VCPU_STOP_MS {
            Some("vcpu")
        } else {
            None
        };
        if reason.is_some() {
            self.report.stopped = reason;
        }
        reason.is_some()
    }

    fn stop(&mut self) -> bool {
        let raw_vcpu_ms = self.store.runtime.vcpu_ms();
        self.stop_with_raw_vcpu(raw_vcpu_ms)
    }

    fn node_vcpu_limit(unit: Unit, level: u8) -> u64 {
        match unit {
            Unit::Day => DAY_VCPU_STOP_MS,
            Unit::Hour if level == 0 => NODE_VCPU_STOP_MS,
            Unit::Hour => MERGE_VCPU_STOP_MS,
        }
    }

    /// [`Ctx::stop`] for a tree-fold node about to spend `fold_ms` more.
    fn node_stop(&mut self, unit: Unit, level: u8, fold_ms: u64) -> bool {
        let runtime = self.store.runtime;
        self.vcpu_seen = self.vcpu();
        let limit = Self::node_vcpu_limit(unit, level);
        let reason = if runtime.admin_elapsed(self.store.started) >= WALL_STOP {
            Some("wall_time")
        } else if self.vcpu_seen + fold_ms >= limit {
            Some("vcpu")
        } else if self.memory_stop() {
            Some("heap")
        } else {
            None
        };
        if reason.is_some() {
            self.report.stopped = reason;
        }
        reason.is_some()
    }

    fn write_stop(&self) -> bool {
        let runtime = self.store.runtime;
        runtime.admin_elapsed(self.store.started) >= WALL_STOP
            || self.vcpu() >= OPEN_WRITE_VCPU_STOP_MS
    }

    fn open_combined_write_stop(&self) -> bool {
        let runtime = self.store.runtime;
        runtime.admin_elapsed(self.store.started) >= WALL_STOP
            || self.vcpu() >= OPEN_COMBINED_WRITE_VCPU_STOP_MS
    }

    fn memory_stop(&self) -> bool {
        let runtime = self.store.runtime;
        runtime.heap_mib().is_some_and(|m| m >= HEAP_STOP_MIB)
            || runtime
                .linear_memory_high_water_bytes()
                .is_some_and(|b| b >= LINEAR_MEMORY_STOP_BYTES)
    }

    fn final_memory_stop(&self) -> bool {
        self.memory_stop()
            || self
                .store
                .runtime
                .linear_memory_high_water_bytes()
                .is_some_and(|b| b >= FINAL_LINEAR_MEMORY_STOP_BYTES)
    }

    fn memory_approaching(&self) -> bool {
        let runtime = self.store.runtime;
        runtime
            .heap_mib()
            .is_some_and(|m| m >= HEAP_STOP_MIB.saturating_sub(16))
            || runtime.linear_memory_high_water_bytes().is_some_and(|b| {
                b >= FINAL_LINEAR_MEMORY_STOP_BYTES.saturating_sub(16 * 1024 * 1024)
            })
    }

    fn list_all(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
    ) -> Result<Option<Vec<Object>>, String> {
        let (mut out, mut token) = (Vec::new(), None::<String>);
        loop {
            if !self.room(1) {
                return Ok(None);
            }
            let page = self
                .store
                .list(prefix, None, token.as_deref(), 1000, delimiter)?;
            out.extend(page.objects);
            out.extend(page.prefixes.into_iter().map(|key| Object {
                key,
                size: 0,
                last_modified: None,
            }));
            match page.next_token {
                Some(next) => token = Some(next),
                None => return Ok(Some(out)),
            }
        }
    }

    fn list_all_many(&self, requests: &[(&str, Option<&'static str>)]) -> ListResults {
        if requests.is_empty() {
            return Vec::new();
        }
        if requests.len() == 1 {
            let (prefix, delimiter) = requests[0];
            return vec![match self.list_all(prefix, delimiter) {
                Ok(Some(objects)) => Some(Ok(objects)),
                Ok(None) => None,
                Err(err) => Some(Err(err)),
            }];
        }
        let mut out: ListResults = vec![None; requests.len()];
        let mut accum: Vec<(Vec<Object>, Option<String>)> =
            (0..requests.len()).map(|_| (Vec::new(), None)).collect();
        let mut pending: Vec<usize> = (0..requests.len()).collect();
        while !pending.is_empty() {
            if !self.room(pending.len() as u32) {
                break;
            }
            let round = std::mem::take(&mut pending);
            let reqs: Vec<ListRequest<'_>> = round
                .iter()
                .map(|&idx| {
                    let (prefix, delimiter) = requests[idx];
                    ListRequest {
                        prefix,
                        start_after: None,
                        token: accum[idx].1.as_deref(),
                        max_keys: 1000,
                        delimiter,
                    }
                })
                .collect();
            let pages = self.store.list_many(&reqs);
            for (idx, page) in round.into_iter().zip(pages) {
                match page {
                    Ok(page) => {
                        let (objects, token) = &mut accum[idx];
                        objects.extend(page.objects);
                        objects.extend(page.prefixes.into_iter().map(|key| Object {
                            key,
                            size: 0,
                            last_modified: None,
                        }));
                        match page.next_token {
                            Some(next) => {
                                *token = Some(next);
                                pending.push(idx);
                            }
                            None => {
                                out[idx] = Some(Ok(std::mem::take(objects)));
                            }
                        }
                    }
                    Err(err) => {
                        out[idx] = Some(Err(err));
                    }
                }
            }
        }
        out
    }

    fn prefetch_lists(&mut self, requests: &[(&str, Option<&'static str>)]) {
        if !self.store.runtime.admin_fos_concurrent() {
            return;
        }
        let mut unique: Vec<(&str, Option<&'static str>)> = Vec::new();
        for &(prefix, delimiter) in requests {
            if !self
                .prefetched_lists
                .contains_key(&(prefix.to_owned(), delimiter))
                && !unique.contains(&(prefix, delimiter))
            {
                unique.push((prefix, delimiter));
            }
        }
        if unique.len() < 2 {
            return;
        }
        let results = self.list_all_many(&unique);
        for ((prefix, delimiter), result) in unique.into_iter().zip(results) {
            if let Some(res) = result {
                self.prefetched_lists
                    .insert((prefix.to_owned(), delimiter), res);
            }
        }
    }

    fn prefetch_present_days(&mut self, from_hour: i64, end_inclusive: i64) {
        if !self.store.runtime.admin_fos_concurrent() {
            return;
        }
        let mut days: Vec<String> = Vec::new();
        let mut h = from_hour;
        while h <= end_inclusive && days.len() < PRESENT_LIST_BATCH {
            let day = h.div_euclid(DAY_S) * DAY_S;
            if !self.present.contains_key(&day) {
                let prefix = format!("{}{}", self.windows, day_dir(day));
                if !days.contains(&prefix) {
                    days.push(prefix);
                }
            }
            h += HOUR_S;
        }
        if days.len() >= 2 && self.room(days.len() as u32 + 2) {
            let reqs: Vec<(&str, Option<&'static str>)> =
                days.iter().map(|p| (p.as_str(), Some("/"))).collect();
            self.prefetch_lists(&reqs);
        }
    }

    fn take_or_list_all(
        &mut self,
        prefix: &str,
        delimiter: Option<&'static str>,
    ) -> Result<Option<Vec<Object>>, String> {
        if let Some(result) = self
            .prefetched_lists
            .remove(&(prefix.to_owned(), delimiter))
        {
            return result.map(Some);
        }
        self.list_all(prefix, delimiter)
    }

    /// Hours of `day` that have a window folder; `None` when out of calls.
    pub(super) fn present(&mut self, day: i64) -> Result<Option<&BTreeSet<i64>>, String> {
        if !self.present.contains_key(&day) {
            if self.catalog.version == crate::ingest::catalog::VERSION {
                let hours = if let Some(key) = self.catalog.days.get(&day).cloned() {
                    let Some(index) = self.read_day_cached(&key)? else {
                        return Ok(None);
                    };
                    index.hours.keys().copied().collect()
                } else {
                    if !self.room(3) {
                        return Ok(None);
                    }
                    BTreeSet::new()
                };
                self.present.insert(day, hours);
                return Ok(self.present.get(&day));
            }
            let day_rel = day_dir(day);
            let prefix = format!("{}{day_rel}", self.windows);
            let Some(listed) = self.take_or_list_all(&prefix, Some("/"))? else {
                return Ok(None);
            };
            let hours: BTreeSet<i64> = listed
                .iter()
                .filter_map(|o| {
                    o.key
                        .strip_prefix(&prefix)?
                        .strip_prefix("hour=")?
                        .trim_end_matches('/')
                        .parse::<i64>()
                        .ok()
                })
                .filter(|h| (0..24).contains(h))
                .map(|h| day + h * HOUR_S)
                .collect();
            let empty = hours.is_empty();
            self.present.insert(day, hours);
            if empty {
                let month_rel = &day_rel[..day_rel.len() - "day=00/".len()];
                let month_prefix = format!("{}{month_rel}", self.windows);
                if let Some(month_listed) = self.list_all(&month_prefix, Some("/"))? {
                    let present_days: BTreeSet<&str> = month_listed
                        .iter()
                        .filter_map(|o| o.key.strip_prefix(&self.windows))
                        .collect();
                    for offset in -31..=31 {
                        let other = day + offset * DAY_S;
                        let other_rel = day_dir(other);
                        if other_rel.starts_with(month_rel)
                            && !present_days.contains(other_rel.as_str())
                        {
                            self.present.entry(other).or_default();
                        }
                    }
                }
            }
        }
        Ok(self.present.get(&day))
    }

    /// Balanced tree-fold for closed request hours and days at or above `unit.sub_bundle_min()`:
    /// each pass folds up to `unit.sub_chunk()` contiguous sources, or the nodes a level below,
    /// into one `partial=sub-L{level}-...` node, stopping early on vCPU, memory or calls. A node
    /// is a packed partial, so it holds every candidate and a merge loses no more than one fold
    /// would.
    fn fold_level0_source<A: Fold>(
        &mut self,
        acc: &mut A,
        key: &str,
        source_sizes: &BTreeMap<String, u64>,
        write_reserve: u32,
        measure_fold_ms: bool,
    ) -> Result<SourceFold, String> {
        let source = file_name(key);
        let known_size = source_sizes
            .get(key)
            .copied()
            .filter(|&size| size > CDN_READ_LIMIT as u64);
        let too_large_err = if known_size.is_some() {
            "cdn_body_too_large".to_owned()
        } else {
            match self.store.get(self.cdn_key, key, CDN_READ_LIMIT) {
                Ok(Some(bytes)) => {
                    let fold_started_raw = measure_fold_ms.then(|| self.store.runtime.vcpu_ms());
                    acc.fold_source(bytes)
                        .map_err(|e| format!("{e}:{source}"))?;
                    if let Some(started) = fold_started_raw {
                        self.report.fold_ms += self.store.runtime.vcpu_ms().saturating_sub(started);
                    }
                    return Ok(SourceFold::Folded);
                }
                Ok(None) => return Ok(SourceFold::Vanished { mutated: false }),
                Err(error) if unreadable(&error) => error,
                Err(error) => return Err(format!("{error}:{source}")),
            }
        };
        let size = match known_size {
            Some(size) => size,
            None => {
                if !self.room(write_reserve + 2) {
                    return Ok(SourceFold::Deferred);
                }
                match self
                    .store
                    .object_size(key)
                    .map_err(|e| format!("{e}:{source}"))?
                {
                    Some(size) => size,
                    None => return Ok(SourceFold::Vanished { mutated: false }),
                }
            }
        };
        let max_fresh_calls = 32u32.saturating_sub(WORKER_CALL_RESERVE + write_reserve);
        let fold_started_raw = measure_fold_ms.then(|| self.store.runtime.vcpu_ms());
        let reserve = self.reserve;
        let result = acc.fold_source_ranged(
            size,
            &mut |start, length| self.store.range(self.cdn_key, key, start, length),
            &|need| self.store.runtime.admin_remaining_calls() >= reserve + write_reserve + need,
            max_fresh_calls,
        );
        if let Some(started) = fold_started_raw {
            self.report.fold_ms += self.store.runtime.vcpu_ms().saturating_sub(started);
        }
        match result {
            Ok(super::range_read::Ranged::Ok(())) => Ok(SourceFold::Folded),
            Ok(super::range_read::Ranged::Deferred) => Ok(SourceFold::Deferred),
            Ok(super::range_read::Ranged::Vanished { mutated }) => {
                Ok(SourceFold::Vanished { mutated })
            }
            Err(error) if error == "cdn_range_unavailable" => {
                Err(format!("{too_large_err}:{source}"))
            }
            Err(error) => Err(format!("{error}:{source}")),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_tree<A: Fold>(
        &mut self,
        unit: Unit,
        final_key: &str,
        folder: &str,
        start_s: i64,
        partials: Vec<String>,
        partial_sizes: &BTreeMap<String, u64>,
        source_sizes: &BTreeMap<String, u64>,
        coverage: Option<crate::ingest::catalog::bundles::Coverage>,
        sources: &[String],
        names: &[&str],
        layout: &str,
        mut cached_partials: Option<&mut BTreeMap<i64, Vec<CachedPartial>>>,
        cached_partials_hit: bool,
        mut failed_partials: Option<&mut BTreeMap<String, u8>>,
        mut partial_stalls: Option<&mut BTreeMap<String, PartialStall>>,
        mut day_capped: Option<&mut BTreeMap<i64, String>>,
        rebuilding: bool,
        edge_changed: Option<&mut bool>,
        mut retain: Option<&mut RetainQuarter<'_>>,
    ) -> Result<Step, String> {
        let cache_partials =
            unit == Unit::Day && self.catalog.version == crate::ingest::catalog::VERSION;
        let mut partials_vanished = false;
        let sub_chunk = unit.sub_chunk();
        let write_vcpu_stop = match unit {
            Unit::Hour => WRITE_VCPU_STOP_MS,
            Unit::Day => DAY_WRITE_VCPU_STOP_MS,
        };
        let finish_vcpu_stop = match unit {
            Unit::Hour => TREE_FINISH_VCPU_STOP_MS,
            Unit::Day => DAY_WRITE_VCPU_STOP_MS,
        };
        let mut existing: BTreeMap<(u8, usize), (SubName, String)> = BTreeMap::new();
        let mut all_sub_keys: BTreeSet<String> = partials.iter().cloned().collect();
        let mut sub_sizes: BTreeMap<String, u64> = partial_sizes.clone();
        let mut all_sub_part_counts: BTreeMap<String, u32> = BTreeMap::new();
        for key in &all_sub_keys {
            super::partial_io::for_each_part_head(key, |head| {
                *all_sub_part_counts.entry(head.to_owned()).or_insert(0) += 1;
            });
        }
        let mut sub_size_part_heads: BTreeSet<String> = BTreeSet::new();
        for key in sub_sizes.keys() {
            super::partial_io::for_each_part_head(key, |head| {
                sub_size_part_heads.insert(head.to_owned());
            });
        }
        for key in &partials {
            let Some(sub) = parse_sub_name(key) else {
                continue;
            };
            if sub.start + sub.count > names.len() {
                continue;
            }
            let expected = partial_fp(
                layout,
                names[sub.start..sub.start + sub.count].iter().copied(),
            );
            if sub.fp != expected {
                continue;
            }
            match existing.entry((sub.level, sub.start)) {
                std::collections::btree_map::Entry::Vacant(v) => {
                    v.insert((sub, key.clone()));
                }
                std::collections::btree_map::Entry::Occupied(mut o) => {
                    if sub.count > o.get().0.count {
                        o.insert((sub, key.clone()));
                    }
                }
            }
        }
        // Seed a valid single-object linear partial at (0, 0) when switching to tree-fold so
        // already-folded prefix windows are absorbed at level 1 instead of re-fetched.
        for key in &partials {
            let Some(name) = parse_name(key) else {
                continue;
            };
            if name.kind != NameKind::Partial
                || name.count == 0
                || name.count > names.len()
                || has_multipart_partial(key, &partials)
                || linear_partial_bytes(key, partial_sizes) >= PARTIAL_PART_LIMIT as u64
                || failed_partials
                    .as_deref()
                    .is_some_and(|failures| failures.get(key).copied().unwrap_or(0) >= 1)
            {
                continue;
            }
            let expected = partial_fp(layout, names[..name.count].iter().copied());
            if name.fp != expected {
                continue;
            }
            let sub = SubName {
                level: 0,
                start: 0,
                count: name.count,
                rows: name.rows,
                fp: name.fp,
            };
            match existing.entry((0, 0)) {
                std::collections::btree_map::Entry::Vacant(v) => {
                    v.insert((sub, key.clone()));
                }
                std::collections::btree_map::Entry::Occupied(mut o) => {
                    if sub.count > o.get().0.count {
                        o.insert((sub, key.clone()));
                    }
                }
            }
        }
        let mut level: u8 = 0;
        let mut nodes: Vec<(usize, usize, u64, String)> = sources
            .iter()
            .enumerate()
            .map(|(i, k)| (i, 1, name_rows(k), k.clone()))
            .collect();
        let entered_with_prior_work = self.has_non_inventory_work();
        let mut wrote_any = false;
        loop {
            let mut covered_nodes: Vec<(usize, usize, u64, String)> = Vec::new();
            let mut pos = 0usize;
            let mut all_covered = true;
            while pos < nodes.len() {
                let start = nodes[pos].0;
                if let Some((sub, key, end)) = match_existing_sub(&existing, &nodes, level, pos) {
                    covered_nodes.push((start, sub.count, sub.rows, key));
                    pos = end;
                    continue;
                }
                all_covered = false;
                break;
            }
            if all_covered {
                nodes = covered_nodes;
                level = level.saturating_add(1);
                continue;
            }
            let tail = &nodes[pos..];
            let start = tail[0].0;
            let can_finish = pos == 0 && tail.len() <= sub_chunk;
            let node_starts_after = start > 0 || retain.as_deref().is_some_and(|r| r.q_offset > 0);
            let mut acc = if node_starts_after {
                A::fresh_after(unit)
            } else {
                A::fresh(unit)
            };
            let mut folded_nodes = 0usize;
            let mut folded_count = 0usize;
            let mut folded_rows = 0u64;
            let mut fold_ms = 0u64;
            let mut fold_from = None;
            // The writes: a bundle and its cleanup, or a node, which above level 0 may be two
            // objects; and as many reads for one more node.
            let write_reserve = if can_finish {
                3 + seam_calls::<A>(unit, true)
            } else if level > 0 {
                3
            } else {
                2
            };
            let prior_spent =
                wrote_any || entered_with_prior_work || self.reserve >= STAGE_CALL_RESERVE;
            while folded_nodes < tail.len() && folded_nodes < sub_chunk {
                if level == 0
                    && folded_nodes > 0
                    && match_existing_sub(&existing, &nodes, level, pos + folded_nodes).is_some()
                {
                    break;
                }
                let (_, c, rows, ref key) = tail[folded_nodes];
                let node_calls = if level > 0 {
                    let extra_parts = all_sub_part_counts.get(key).copied().unwrap_or(0);
                    if extra_parts > 0 {
                        1 + extra_parts
                    } else if sub_sizes
                        .get(key)
                        .is_some_and(|&size| size > 0 && size < PARTIAL_PART_LIMIT as u64)
                        && !sub_size_part_heads.contains(key)
                    {
                        1
                    } else {
                        2
                    }
                } else {
                    1
                };
                if folded_nodes > 0 {
                    self.vcpu_seen = self.vcpu();
                    if let Some(from) = fold_from {
                        fold_ms = self.vcpu_seen.saturating_sub(from);
                    }
                    // Above level 0 one node alone is only copied up a level, forever, so a merge
                    // that has started always takes a second; on non-fresh turns, stay under
                    // WRITE_VCPU_STOP_MS so inline passes yield cleanly to a fresh worker.
                    let pairing = level > 0
                        && folded_nodes == 1
                        && (!prior_spent || self.vcpu_seen + fold_ms < WRITE_VCPU_STOP_MS);
                    if (!pairing && self.node_stop(unit, level, fold_ms))
                        || !self.room(write_reserve + node_calls)
                    {
                        break;
                    }
                } else if (wrote_any
                    && (self.stop()
                        || self.vcpu_seen >= write_vcpu_stop
                        || !self.room(write_reserve + 4)))
                    // A merge holds up to a whole hour's state: leave it a fresh execution.
                    || ((wrote_any || level > 0) && self.memory_stop())
                    || !self.room(write_reserve + node_calls)
                {
                    if self.report.stopped.is_none() {
                        if (wrote_any || level > 0) && self.memory_stop() {
                            self.report.stopped = Some("heap");
                        } else if wrote_any && self.vcpu_seen >= write_vcpu_stop {
                            self.report.stopped = Some("vcpu");
                        } else if !self.room(write_reserve + node_calls)
                            || (wrote_any && !self.room(write_reserve + 4))
                        {
                            self.report.stopped = Some("call_budget");
                        }
                    }
                    if self.report.stopped.is_some() {
                        let vcpu = self.vcpu();
                        let is_heap = self.report.stopped == Some("heap");
                        let mem = self.memory_detail();
                        self.report.stop_detail.get_or_insert_with(|| {
                            if is_heap {
                                format!(
                                    "{}:tree_pre:L{level}:s{start}:wrote={}:vcpu={vcpu}:prior={}:{mem}",
                                    unit.label(),
                                    u8::from(wrote_any),
                                    u8::from(prior_spent)
                                )
                            } else {
                                format!(
                                    "{}:tree_pre:L{level}:s{start}:wrote={}:vcpu={vcpu}:prior={}",
                                    unit.label(),
                                    u8::from(wrote_any),
                                    u8::from(prior_spent)
                                )
                            }
                        });
                    }
                    self.report.more_pending = true;
                    return Ok(Step::Pending);
                }
                fold_from = Some(self.vcpu());
                let source = file_name(key);
                self.report.unit = Some(unit.label());
                if unit == Unit::Day {
                    let pressure = self.memory_approaching();
                    acc.set_hist_repack_mode(!pressure, pressure);
                }
                if level == 0 {
                    match self.fold_level0_source(
                        &mut acc,
                        key,
                        source_sizes,
                        write_reserve,
                        true,
                    )? {
                        SourceFold::Folded => {}
                        SourceFold::Deferred => {
                            self.report.stopped.get_or_insert("call_budget");
                            if folded_nodes > 0 {
                                break;
                            }
                            self.report.more_pending = true;
                            return Ok(Step::Pending);
                        }
                        SourceFold::Vanished { .. } => {
                            self.report
                                .errors
                                .push(format!("summary_vanished:{source}"));
                            self.report.more_pending = true;
                            return Ok(Step::Pending);
                        }
                    }
                } else {
                    let has_existing_work = folded_nodes > 0 || self.has_non_inventory_work();
                    let Some(objects) = self.partial_objects(key, has_existing_work)? else {
                        let vcpu = self.vcpu();
                        let is_heap = self.report.stopped == Some("heap");
                        let mem = self.memory_detail();
                        self.report.stop_detail.get_or_insert_with(|| {
                            if is_heap {
                                format!(
                                    "{}:tree_partial:L{level}:s{start}:folded={folded_nodes}:vcpu={vcpu}:prior={}:{mem}",
                                    unit.label(),
                                    u8::from(prior_spent)
                                )
                            } else {
                                format!(
                                    "{}:tree_partial:L{level}:s{start}:folded={folded_nodes}:vcpu={vcpu}:prior={}",
                                    unit.label(),
                                    u8::from(prior_spent)
                                )
                            }
                        });
                        // A seeded linear partial that exhausts heap before pairing can never be
                        // absorbed alongside the next node; drop it on the second fresh-worker
                        // heap stall so the next pass rebuilds that range as smaller sub-L0 nodes.
                        if level > 0
                            && folded_nodes == 1
                            && !prior_spent
                            && self.report.stopped == Some("heap")
                        {
                            let head_key = tail[0].3.clone();
                            if parse_name(&head_key).is_some_and(|n| n.kind == NameKind::Partial) {
                                let should_drop = partial_stalls
                                    .as_deref_mut()
                                    .map(|m| record_partial_stall(m, folder, &head_key, self.now))
                                    .unwrap_or(0)
                                    >= 2;
                                if should_drop {
                                    let gone: Vec<String> = all_sub_keys
                                        .iter()
                                        .filter(|k| *k == &head_key || is_part_key(&head_key, k))
                                        .cloned()
                                        .collect();
                                    if !gone.is_empty() && self.room(1) {
                                        let deleted = self.delete_stale(&gone);
                                        if !deleted.is_empty() {
                                            self.report.discarded += 1;
                                            if let Some(m) = partial_stalls.as_deref_mut() {
                                                m.remove(folder);
                                            }
                                            self.report.stop_detail = Some(format!(
                                                "{}:tree_partial:L{level}:s{start}:folded={folded_nodes}:vcpu={vcpu}:prior=0:dropped=1",
                                                unit.label()
                                            ));
                                            if cache_partials && !partials_vanished {
                                                if let Some(cached) = cached_partials
                                                    .as_deref_mut()
                                                    .and_then(|map| map.get_mut(&start_s))
                                                {
                                                    cached.retain(|entry| {
                                                        !deleted.contains(&entry.key)
                                                    });
                                                }
                                            }
                                        }
                                    }
                                }
                            } else if unit == Unit::Day && parse_sub_name(&head_key).is_some() {
                                let should_cap = day_capped.is_some()
                                    && partial_stalls
                                        .as_deref_mut()
                                        .map(|m| {
                                            record_partial_stall(m, folder, &head_key, self.now)
                                        })
                                        .unwrap_or(0)
                                        >= 2;
                                if should_cap {
                                    let gone: Vec<String> = all_sub_keys
                                        .iter()
                                        .filter(|k| file_name(k).starts_with("partial="))
                                        .cloned()
                                        .collect();
                                    let (can_cap, deleted) = if gone.is_empty() {
                                        (true, Vec::new())
                                    } else if self.room(1) {
                                        let errs_before = self.report.errors.len();
                                        let deleted = self.delete_stale(&gone);
                                        (
                                            !deleted.is_empty()
                                                || self.report.errors.len() == errs_before,
                                            deleted,
                                        )
                                    } else {
                                        (false, Vec::new())
                                    };
                                    if can_cap {
                                        if let Some(m) = partial_stalls.as_deref_mut() {
                                            m.remove(folder);
                                        }
                                        if let Some(capped) = day_capped.as_deref_mut() {
                                            capped.insert(start_s, day_cap_key(final_key, layout));
                                        }
                                        if cache_partials && !partials_vanished {
                                            if let Some(map) = cached_partials.as_deref_mut() {
                                                if deleted.len() == gone.len() {
                                                    map.remove(&start_s);
                                                } else if let Some(cached) = map.get_mut(&start_s) {
                                                    cached.retain(|entry| {
                                                        !deleted.contains(&entry.key)
                                                    });
                                                }
                                            }
                                        }
                                        self.report.stop_detail = Some(format!(
                                            "{}:tree_partial:L{level}:s{start}:folded={folded_nodes}:vcpu={vcpu}:prior=0:{mem}:capped=1",
                                            unit.label()
                                        ));
                                        return Ok(Step::Done);
                                    }
                                }
                            }
                        }
                        self.report.more_pending = true;
                        return Ok(Step::Pending);
                    };
                    let fold_started_raw = self.store.runtime.vcpu_ms();
                    let absorbed = objects.and_then(|objects| acc.absorb_packed(objects));
                    self.report.fold_ms += self
                        .store
                        .runtime
                        .vcpu_ms()
                        .saturating_sub(fold_started_raw);
                    if let Err(error) = absorbed {
                        let vanished = error == "partial_vanished";
                        // A node that fails once may be a transient corrupt upload: delete it so
                        // the next pass rebuilds. Repeating on the same key means a deterministic
                        // failure, so stop instead of churning writes forever.
                        if is_partial_unreadable(&error) {
                            if let Some(failures) = failed_partials.as_deref_mut() {
                                let count = failures.entry(key.clone()).or_insert(0);
                                *count = count.saturating_add(1);
                                if *count >= 2 {
                                    let reason = error
                                        .strip_prefix("partial_unreadable:")
                                        .unwrap_or("unknown");
                                    return Err(format!(
                                        "partial_unreadable_loop:{reason}:{source}"
                                    ));
                                }
                            }
                        }
                        if cache_partials && vanished {
                            partials_vanished = true;
                            if let Some(map) = cached_partials.as_deref_mut() {
                                map.remove(&start_s);
                            }
                            if cached_partials_hit {
                                self.store.runtime.admin_event(serde_json::json!({
                                    "event": "bundle.day_partials_stale",
                                    "bundles": self.bundles,
                                    "day": start_s,
                                    "key": source,
                                }));
                            } else {
                                self.report.errors.push(format!("{error}:{source}"));
                                self.report.discarded += 1;
                            }
                        } else {
                            self.report.errors.push(format!("{error}:{source}"));
                            self.report.discarded += 1;
                        }
                        self.report.more_pending = true;
                        let gone: Vec<String> = all_sub_keys
                            .into_iter()
                            .filter(|k| k == key || is_part_key(key, k))
                            .collect();
                        let deleted = if self.room(1) {
                            self.delete_stale(&gone)
                        } else {
                            Vec::new()
                        };
                        if cache_partials && !partials_vanished && !deleted.is_empty() {
                            if let Some(cached) = cached_partials
                                .as_deref_mut()
                                .and_then(|map| map.get_mut(&start_s))
                            {
                                cached.retain(|entry| !deleted.contains(&entry.key));
                            }
                        }
                        return Ok(Step::Pending);
                    }
                }
                if unit == Unit::Day {
                    let pressure = self.memory_approaching();
                    acc.set_hist_repack_mode(!pressure, pressure);
                }
                let prune_started_raw = self.store.runtime.vcpu_ms();
                acc.prune_state();
                self.report.fold_ms += self
                    .store
                    .runtime
                    .vcpu_ms()
                    .saturating_sub(prune_started_raw);
                folded_nodes += 1;
                folded_count += c;
                folded_rows = folded_rows.saturating_add(rows);
                self.report.sources += 1;
            }
            // Out of calls before a second node: a fresh execution has room for the pair.
            if level > 0 && folded_nodes == 1 && tail.len() >= 2 {
                self.report.stopped.get_or_insert("call_budget");
                let vcpu = self.vcpu();
                self.report.stop_detail.get_or_insert_with(|| {
                    format!(
                        "{}:tree:L{level}:s{start}:folded={folded_nodes}:tail={}:vcpu={vcpu}:prior={}",
                        unit.label(),
                        tail.len(),
                        u8::from(prior_spent)
                    )
                });
                self.report.more_pending = true;
                return Ok(Step::Pending);
            }
            // The Parquet write costs several nodes' worth of vCPU and memory. Without room for
            // it, one node covering the hour is saved and the next execution only writes that.
            let whole = can_finish && folded_nodes == tail.len();
            let room = self.vcpu() < finish_vcpu_stop && !self.final_memory_stop();
            if whole && folded_nodes == 1 && !room && prior_spent {
                self.report.more_pending = true;
                self.report
                    .stopped
                    .get_or_insert(if self.final_memory_stop() {
                        "heap"
                    } else {
                        "vcpu"
                    });
                let vcpu = self.vcpu();
                self.report.stop_detail.get_or_insert_with(|| {
                    format!(
                        "{}:tree_finish:L{level}:s{start}:vcpu={vcpu}:prior=1",
                        unit.label()
                    )
                });
                return Ok(Step::Pending);
            }
            if whole && (folded_nodes == 1 || room) {
                let mut acc = Some(acc);
                if let Some(retain_ctx) = retain.as_deref_mut() {
                    if !self.retain_quarter_partial(
                        &mut acc,
                        retain_ctx,
                        layout,
                        names,
                        folded_rows,
                        !all_sub_keys.is_empty(),
                        failed_partials.as_deref(),
                    )? {
                        return Ok(Step::Pending);
                    }
                }
                let mut acc = acc.ok_or("bundle_acc_missing")?;
                let is_sub_final = parse_name(final_key).is_some_and(|n| n.kind == NameKind::Sub);
                if !is_sub_final {
                    let changed = self.join_hours(&mut acc, start_s, unit, true, rebuilding)?;
                    if let Some(flag) = edge_changed {
                        *flag |= changed;
                    }
                }
                let write_started_raw = self.store.runtime.vcpu_ms();
                let body = acc.finish(start_s, unit)?;
                self.report.write_ms += self
                    .store
                    .runtime
                    .vcpu_ms()
                    .saturating_sub(write_started_raw);
                self.report.bytes_written += body.len() as u64;
                if let Some(mut coverage) = coverage {
                    let summary_index = super::merge::extract_summary_index(&body);
                    let footer_len = crate::ingest::file_metadata::parquet_footer_len(&body);
                    let hash = compute_common::crypto::sha256_hex(&body);
                    let relative = final_key
                        .strip_prefix(&self.bundles)
                        .ok_or("catalog_bundle_key_invalid")?;
                    let canonical = format!("{}sha256={hash}/{relative}", self.bundles);
                    let bytes = body.len() as u64;
                    let md5 = self.store.put_verified(&canonical, body)?;
                    coverage.file = crate::ingest::worker::Output {
                        key: canonical,
                        rows: folded_rows,
                        bytes,
                        md5,
                        metadata: None,
                        footer_len,
                    };
                    coverage.summary_index = summary_index;
                    self.publication = Some(coverage);
                } else {
                    self.store.put(final_key, body)?;
                }
                let stale: Vec<String> = all_sub_keys.into_iter().collect();
                if !stale.is_empty() && self.room(1) {
                    self.delete_stale(&stale);
                }
                if cache_partials {
                    if let Some(map) = cached_partials.as_deref_mut() {
                        map.remove(&start_s);
                    }
                }
                if let Some(failures) = failed_partials.as_deref_mut() {
                    failures.retain(|k, _| !k.starts_with(folder));
                }
                self.report.rows += folded_rows;
                return Ok(Step::Done);
            }
            let fp = partial_fp(layout, names[start..start + folded_count].iter().copied());
            let key = sub_bundle_key(folder, level, start, folded_count, folded_rows, fp);
            if failed_partials
                .as_deref()
                .and_then(|failures| failures.get(&key))
                .is_some_and(|&count| count >= 2)
            {
                return Err(format!(
                    "partial_unreadable_loop:write_blocked:{}",
                    file_name(&key)
                ));
            }
            if prior_spent && self.vcpu() >= TREE_ENCODE_HARD_VCPU_STOP_MS {
                self.report.stopped.get_or_insert("vcpu");
                let vcpu = self.vcpu();
                self.report.stop_detail.get_or_insert_with(|| {
                    format!(
                        "{}:tree_encode:L{level}:s{start}:folded={folded_nodes}:vcpu={vcpu}",
                        unit.label()
                    )
                });
                self.report.more_pending = true;
                return Ok(Step::Pending);
            }
            if !self.room(1) {
                self.report.stopped.get_or_insert("call_budget");
                self.report.more_pending = true;
                return Ok(Step::Pending);
            }
            let write_started_raw = self.store.runtime.vcpu_ms();
            let mut objects = acc.encode_packed_owned(PARTIAL_PART_LIMIT)?;
            self.report.write_ms += self
                .store
                .runtime
                .vcpu_ms()
                .saturating_sub(write_started_raw);
            if !self.room(objects.len() as u32) {
                self.report.more_pending = true;
                return Ok(Step::Pending);
            }
            self.report.bytes_written += objects.iter().map(|o| o.len() as u64).sum::<u64>();
            let written_part_sizes: Vec<u64> =
                objects.iter().skip(1).map(|o| o.len() as u64).collect();
            let part_keys = self.put_parts(&key, &mut objects)?;
            let body = objects.pop().ok_or("bundle_body_missing")?;
            let head_size = body.len() as u64;
            self.store.put_verified(&key, body)?;
            for (part_key, size) in part_keys.into_iter().zip(written_part_sizes) {
                if sub_sizes.insert(part_key.clone(), size).is_none() {
                    super::partial_io::for_each_part_head(&part_key, |head| {
                        sub_size_part_heads.insert(head.to_owned());
                    });
                }
                if all_sub_keys.insert(part_key.clone()) {
                    super::partial_io::for_each_part_head(&part_key, |head| {
                        *all_sub_part_counts.entry(head.to_owned()).or_insert(0) += 1;
                    });
                }
            }
            if sub_sizes.insert(key.clone(), head_size).is_none() {
                super::partial_io::for_each_part_head(&key, |head| {
                    sub_size_part_heads.insert(head.to_owned());
                });
            }
            if all_sub_keys.insert(key.clone()) {
                super::partial_io::for_each_part_head(&key, |head| {
                    *all_sub_part_counts.entry(head.to_owned()).or_insert(0) += 1;
                });
            }
            if cache_partials && !partials_vanished {
                if let Some(map) = cached_partials.as_deref_mut() {
                    map.insert(
                        start_s,
                        all_sub_keys
                            .iter()
                            .map(|k| CachedPartial {
                                key: k.clone(),
                                size: sub_sizes.get(k).copied(),
                            })
                            .collect(),
                    );
                }
            }
            self.report.partials += 1;
            if let Some(m) = partial_stalls.as_deref_mut() {
                m.remove(folder);
            }
            wrote_any = true;
            existing.insert(
                (level, start),
                (
                    SubName {
                        level,
                        start,
                        count: folded_count,
                        rows: folded_rows,
                        fp,
                    },
                    key,
                ),
            );
            let next_node_stop = write_vcpu_stop.min(Self::node_vcpu_limit(unit, level));
            if self.stop() || self.memory_stop() || self.vcpu_seen + fold_ms >= next_node_stop {
                self.report.more_pending = true;
                return Ok(Step::Pending);
            }
        }
    }

    /// Folds what the job's best partial and its remaining sources allow this execution, then
    /// writes the bundle or a partial to resume from. An open hour folds only its settled
    /// windows into the partial and, once [`OPEN_BUNDLE_MIN`] more have settled, writes an
    /// `open_bundle=` Parquet snapshot of the same prefix in the same turn.
    #[cfg(test)]
    pub(super) fn build<A: Fold>(
        &mut self,
        job: Job<'_>,
        open: Option<Open<'_>>,
    ) -> Result<Step, String> {
        self.build_with_sizes::<A>(job, open, &BTreeMap::new())
    }

    #[cfg(test)]
    pub(super) fn build_with_sizes<A: Fold>(
        &mut self,
        job: Job<'_>,
        open: Option<Open<'_>>,
        partial_sizes: &BTreeMap<String, u64>,
    ) -> Result<Step, String> {
        let empty = BTreeMap::new();
        self.build_with_sizes_inner::<A>(
            job,
            open,
            partial_sizes,
            &empty,
            None,
            false,
            None,
            None,
            false,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn build_with_sizes_and_failures<A: Fold>(
        &mut self,
        job: Job<'_>,
        open: Option<Open<'_>>,
        partial_sizes: &BTreeMap<String, u64>,
        source_sizes: &BTreeMap<String, u64>,
        failed_partials: &mut BTreeMap<String, u8>,
        stall_state: Option<StallState<'_>>,
        rebuilding: bool,
        edge_changed: Option<&mut bool>,
    ) -> Result<Step, String> {
        self.build_with_sizes_inner::<A>(
            job,
            open,
            partial_sizes,
            source_sizes,
            None,
            false,
            Some(failed_partials),
            stall_state,
            rebuilding,
            edge_changed,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_with_sizes_inner<A: Fold>(
        &mut self,
        job: Job<'_>,
        mut open: Option<Open<'_>>,
        partial_sizes: &BTreeMap<String, u64>,
        source_sizes: &BTreeMap<String, u64>,
        mut cached_partials: Option<&mut BTreeMap<i64, Vec<CachedPartial>>>,
        cached_partials_hit: bool,
        failed_partials: Option<&mut BTreeMap<String, u8>>,
        mut stall_state: Option<StallState<'_>>,
        rebuilding: bool,
        mut edge_changed: Option<&mut bool>,
        mut retain: Option<&mut RetainQuarter<'_>>,
    ) -> Result<Step, String> {
        let mut sources = job.sources;
        sources.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let layout = A::layout();
        // Open-hour partials cover only the name-order prefix of settled windows, so the windows
        // late runs still write never land inside one and force a rebuild from scratch.
        let foldable = open.as_ref().map_or(sources.len(), |o| {
            sources
                .iter()
                .take_while(|k| {
                    crate::ingest::catalog::file_bounds(k).is_some_and(|(_, end)| end <= o.settled)
                })
                .count()
        });
        let mut candidates: Vec<(usize, String)> = job
            .partials
            .iter()
            .filter_map(|key| {
                Some((
                    matching_linear_partial_count(&layout, &names, key)?,
                    key.clone(),
                ))
            })
            .collect();
        candidates.sort_unstable_by(|a, b| b.cmp(a));
        let covered = candidates.first().map_or(0, |(count, _)| *count);
        let best_partial_key = candidates.first().map(|(_, key)| key.as_str());
        // Switch closed request hours and days into tree-fold when forced after repeated linear
        // partial stalls, when valid tree-fold nodes already exist, when no linear partial exists,
        // when a linear partial is heavily behind, or when it has grown past
        // `TREE_FOLD_SWITCH_PARTIAL_BYTES`.
        let force_tree = job.final_key.is_some()
            && sources.len() >= 2
            && (stall_state
                .as_ref()
                .is_some_and(|s| s.tree_forced.contains_key(&job.folder))
                || job.partials.iter().any(|k| {
                    parse_sub_name(k).is_some_and(|sub| {
                        sub.start + sub.count <= names.len()
                            && partial_fp(
                                &layout,
                                names[sub.start..sub.start + sub.count].iter().copied(),
                            ) == sub.fp
                    })
                }));
        if A::supports_tree_fold()
            && (force_tree
                || should_switch_to_tree(
                    job.unit,
                    sources.len(),
                    covered,
                    best_partial_key,
                    &job.partials,
                    partial_sizes,
                ))
        {
            if let Some(final_key) = job.final_key {
                let day_partials = if job.unit == Unit::Day {
                    cached_partials
                } else {
                    None
                };
                let (partial_stalls, day_capped) = match stall_state.as_mut() {
                    Some(s) => (Some(&mut *s.partial_stalls), s.day_capped.as_deref_mut()),
                    None => (None, None),
                };
                let step = self.build_tree::<A>(
                    job.unit,
                    final_key,
                    &job.folder,
                    job.start,
                    job.partials,
                    partial_sizes,
                    source_sizes,
                    job.coverage,
                    &sources,
                    &names,
                    &layout,
                    day_partials,
                    cached_partials_hit,
                    failed_partials,
                    partial_stalls,
                    day_capped,
                    rebuilding,
                    edge_changed.as_deref_mut(),
                    retain.as_deref_mut(),
                )?;
                if matches!(step, Step::Done) {
                    if let Some(s) = stall_state.as_mut() {
                        s.partial_stalls.remove(&job.folder);
                        s.tree_forced.remove(&job.folder);
                    }
                }
                return Ok(step);
            }
        }
        // Stop growing a linear open-hour partial once it reaches OPEN_SUB_SWITCH_PARTIAL_BYTES,
        // splits across multiple objects (>= PARTIAL_PART_LIMIT), or already exhausted vCPU on
        // decode; open_hour_with_check switches to quarter-hour sub_bundles, and closing the hour
        // switches to tree-fold.
        if A::supports_tree_fold() && job.final_key.is_none() {
            if let (Some(key), Some(Open { state, .. })) = (best_partial_key, open.as_mut()) {
                let size_capped = has_multipart_partial(key, &job.partials)
                    || linear_partial_bytes(key, partial_sizes) >= OPEN_SUB_SWITCH_PARTIAL_BYTES;
                let state_capped = state
                    .open_capped
                    .get(&job.start)
                    .is_some_and(|capped| capped == key);
                if size_capped || state_capped {
                    if size_capped && !state_capped {
                        state.open_capped.insert(job.start, key.to_owned());
                    }
                    return Ok(Step::Done);
                }
            }
        }
        // An open hour grows incrementally: the partial and the snapshot both cover the settled
        // prefix, so each turn folds only the windows settled since, and a window still being
        // written is never folded (readers fetch those as windows).
        let open_from = open
            .as_ref()
            .filter(|_| job.final_key.is_none())
            .map(|o| o.covered);
        let open_min = self.open_bundle_min();
        let open_max_new = self.open_bundle_max_new();
        // While whole batches are waiting, spend the turn on folds rather than a snapshot
        // per partial, but refresh at least every `open_max_new` windows during steady arrivals.
        let snapshot_due = |done: usize| {
            open_from.is_some_and(|published| {
                let new = done.saturating_sub(published);
                new >= open_min && (foldable.saturating_sub(done) < open_min || new >= open_max_new)
            })
        };
        if let Some(open_covered) = open_from {
            if foldable.max(covered).saturating_sub(open_covered) < open_min {
                return Ok(Step::Done);
            }
            // The folds stop on their own when calls run out; the writes need only a few.
            let need = if snapshot_due(covered) {
                4
            } else {
                foldable.saturating_sub(covered).min(OPEN_BATCH_SOURCES) as u32 + 4
            } + seam_calls::<A>(job.unit, false);
            if !self.room(need) {
                return Ok(Step::Pending);
            }
        }
        let prior_work = self.has_prior_work();
        let pre_fold_defer_on_memory = prior_work || self.memory_stop();
        if job.unit == Unit::Day && self.vcpu() >= DAY_VCPU_STOP_MS {
            let vcpu = self.vcpu();
            if self.report.stopped.is_none() {
                self.report.stopped = Some("vcpu");
            }
            self.report.stop_detail.get_or_insert_with(|| {
                format!("day:pre_decode:vcpu={vcpu}:sources={}", sources.len())
            });
            self.report.more_pending = true;
            return Ok(Step::Pending);
        }
        let mut acc = if retain.as_deref().is_some_and(|r| r.q_offset > 0) {
            A::fresh_after(job.unit)
        } else {
            A::fresh(job.unit)
        };
        let mut done = 0;
        let mut extra = 0;
        let mut resumed_key: Option<String> = None;
        let mut decode_ms = 0u64;
        let mut decode_started_raw = 0u64;
        let mut partials = job.partials;
        let cache_partials = (open_from.is_some() || job.unit == Unit::Day)
            && self.catalog.version == crate::ingest::catalog::VERSION;
        let mut partials_vanished = false;
        // Only a pass that reaches the last source joins the hour before.
        let seam = |done: usize| {
            if open_from.is_some() || done == sources.len() {
                seam_calls::<A>(job.unit, job.final_key.is_some())
            } else {
                0
            }
        };
        for (count, key) in candidates {
            let key = key.as_str();
            if !self.room(3 + seam(count)) {
                return Ok(Step::Pending);
            }
            let started_raw = self.store.runtime.vcpu_ms();
            let decode_started = self.vcpu_with_reserve(started_raw);
            match self.read_partial::<A>(key, job.unit, prior_work)? {
                Some(Ok((state, parts))) => {
                    acc = state;
                    done = count;
                    extra = parts - 1;
                    resumed_key = Some(key.to_owned());
                    decode_started_raw = started_raw;
                    decode_ms = self.vcpu().saturating_sub(decode_started);
                    self.report.sources += 1;
                    break;
                }
                // Bytes that do not decode never will: delete them now, or every execution
                // would reread them until this build writes, and fold on without them.
                Some(Err(error)) if is_partial_unreadable(&error) => {
                    let (gone, kept): (Vec<String>, Vec<String>) = partials
                        .into_iter()
                        .partition(|p| p == key || is_part_key(key, p));
                    partials = kept;
                    self.report.discarded += 1;
                    let deleted = if self.room(1) {
                        self.delete_stale(&gone)
                    } else {
                        Vec::new()
                    };
                    partials.extend(gone.into_iter().filter(|k| !deleted.contains(k)));
                    if cache_partials && !partials_vanished && !deleted.is_empty() {
                        if let Some(cached) = cached_partials
                            .as_deref_mut()
                            .and_then(|map| map.get_mut(&job.start))
                        {
                            cached.retain(|entry| !deleted.contains(&entry.key));
                        }
                    }
                }
                // A partial that cannot be read is skipped for the next one, or a fresh build,
                // and deleted with the other stale partials once this build writes.
                Some(Err(error)) => {
                    let mut stale_cached_partial = false;
                    if cache_partials && error == "partial_vanished" {
                        partials_vanished = true;
                        stale_cached_partial =
                            cached_partials_hit || open.as_ref().is_some_and(|o| o.cached_partials);
                        if let Some(map) = cached_partials.as_deref_mut() {
                            map.remove(&job.start);
                        }
                    }
                    if stale_cached_partial {
                        if job.unit == Unit::Day {
                            self.store.runtime.admin_event(serde_json::json!({
                                "event": "bundle.day_partials_stale",
                                "bundles": self.bundles,
                                "day": job.start,
                                "key": file_name(key),
                            }));
                        } else {
                            self.store.runtime.admin_event(serde_json::json!({
                                "event": "bundle.open_partials_stale",
                                "bundles": self.bundles,
                                "hour": job.start,
                                "key": file_name(key),
                            }));
                        }
                    } else {
                        self.report
                            .errors
                            .push(format!("{error}:{}", file_name(key)));
                    }
                }
                None => {
                    let stop_label = if job.unit == Unit::Day {
                        "day"
                    } else if job.final_key.is_none() {
                        "open_hour"
                    } else {
                        "hour"
                    };
                    let vcpu = self.vcpu();
                    let bytes = linear_partial_bytes(key, partial_sizes);
                    let prior = u8::from(prior_work);
                    let is_heap = self.report.stopped == Some("heap");
                    let mem = self.memory_detail();
                    let reason = *self.report.stopped.get_or_insert("call_budget");
                    self.report.stop_detail.get_or_insert_with(|| {
                        if is_heap {
                            format!(
                                "{stop_label}:read_partial:resumed={count}/{}:bytes={bytes}:vcpu={vcpu}:prior={prior}:{mem}",
                                sources.len()
                            )
                        } else {
                            format!(
                                "{stop_label}:read_partial:{reason}:resumed={count}/{}:bytes={bytes}:vcpu={vcpu}:prior={prior}",
                                sources.len()
                            )
                        }
                    });
                    if A::supports_tree_fold()
                        && !self.has_non_inventory_work()
                        && self.reserve < STAGE_CALL_RESERVE
                        && is_heap
                    {
                        if let Some(Open { state, .. }) = open.as_mut() {
                            if record_partial_stall(
                                &mut state.partial_stalls,
                                &job.folder,
                                key,
                                self.now,
                            ) >= 2
                            {
                                state.partial_stalls.remove(&job.folder);
                                state.open_capped.insert(job.start, key.to_owned());
                                self.report.stop_detail = Some(format!(
                                    "{stop_label}:read_partial:resumed={count}/{}:bytes={bytes}:vcpu={vcpu}:prior={prior}:{mem}:capped=1",
                                    sources.len()
                                ));
                                return Ok(Step::Done);
                            }
                        } else if job.final_key.is_some() {
                            let above_min = sources.len() >= job.unit.sub_bundle_min();
                            let can_force_below_min = sources.len() >= 2 && count >= 2;
                            if (above_min || can_force_below_min)
                                && stall_state
                                    .as_mut()
                                    .map(|s| {
                                        record_partial_stall(
                                            s.partial_stalls,
                                            &job.folder,
                                            key,
                                            self.now,
                                        )
                                    })
                                    .unwrap_or(0)
                                    >= 2
                            {
                                let gone: Vec<String> = partials
                                    .into_iter()
                                    .filter(|p| p == key || is_part_key(key, p))
                                    .collect();
                                if !gone.is_empty() && self.room(1) {
                                    let deleted = self.delete_stale(&gone);
                                    if !deleted.is_empty() {
                                        self.report.discarded += 1;
                                        if let Some(s) = stall_state.as_mut() {
                                            s.partial_stalls.remove(&job.folder);
                                            if !above_min {
                                                s.tree_forced.insert(job.folder.clone(), job.start);
                                            }
                                        }
                                        self.report.stop_detail = Some(format!(
                                            "{stop_label}:read_partial:resumed={count}/{}:bytes={bytes}:vcpu={vcpu}:prior={prior}:{mem}:dropped=1{}",
                                            sources.len(),
                                            if !above_min { ":tree_forced=1" } else { "" }
                                        ));
                                        if cache_partials && !partials_vanished {
                                            if let Some(cached) = cached_partials
                                                .as_deref_mut()
                                                .and_then(|map| map.get_mut(&job.start))
                                            {
                                                cached
                                                    .retain(|entry| !deleted.contains(&entry.key));
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    self.report.more_pending = true;
                    return Ok(Step::Pending);
                }
            }
        }
        let resumed = done;
        let tail =
            if partials.is_empty() { 3 } else { 4 } + extra as u32 + u32::from(open_from.is_some());
        let limit = if open_from.is_some() {
            foldable
        } else {
            sources.len()
        };
        let max_sources = self.max_sources(open_from.is_some());
        let may_seed_from_decode = resumed > 0
            && decode_ms > 0
            && (prior_work
                || decode_started_raw > self.entry_vcpu_ms
                || job.final_key.is_none()
                || (A::supports_tree_fold() && sources.len() >= job.unit.sub_bundle_min()));
        let mut fold_ms = if may_seed_from_decode { decode_ms } else { 0 };
        let mut fold_from = None;
        while done < limit {
            if done - resumed >= max_sources {
                break;
            }
            let stopped = self.stop();
            if let Some(from) = fold_from.take() {
                fold_ms = self.vcpu_seen.saturating_sub(from);
                self.report.fold_ms += fold_ms;
            }
            if stopped {
                break;
            }
            if (done > resumed || ((resumed > 0 || prior_work) && pre_fold_defer_on_memory))
                && self.memory_stop()
            {
                self.report.stopped = Some("heap");
                break;
            }
            // Decoding a day partial can consume the headroom for even the first hour fold.
            let fold_stop = if job.unit == Unit::Day {
                DAY_VCPU_STOP_MS
            } else if done + 1 < limit {
                WRITE_VCPU_STOP_MS
            } else {
                FINAL_FOLD_VCPU_STOP_MS
            };
            if self.vcpu_seen + fold_ms >= fold_stop {
                self.report.stopped = Some("vcpu");
                break;
            }
            // A partial costs about two folds. Publish a deferred snapshot before folding
            // newer arrivals, otherwise a sustained backlog can indefinitely delay it.
            if snapshot_due(done)
                && (done == resumed || self.vcpu_seen + 3 * fold_ms >= OPEN_WRITE_VCPU_STOP_MS)
            {
                break;
            }
            fold_from = Some(self.vcpu_seen);
            if !self.room(tail + seam(done + 1)) {
                fold_from = None;
                break;
            }
            let source = file_name(&sources[done]);
            let write_reserve = tail.saturating_sub(1) + seam(done + 1);
            self.report.unit = Some(job.unit.label());
            if job.unit == Unit::Day {
                let pressure = self.memory_approaching();
                acc.set_hist_repack_mode(!pressure, pressure);
            }
            match self.fold_level0_source(
                &mut acc,
                &sources[done],
                source_sizes,
                write_reserve,
                false,
            )? {
                SourceFold::Folded => {}
                SourceFold::Deferred => {
                    fold_from = None;
                    self.report.stopped.get_or_insert("call_budget");
                    break;
                }
                SourceFold::Vanished { mutated } => {
                    fold_from = None;
                    // Removed since the LIST (an abandoned plan): relist next execution.
                    self.report
                        .errors
                        .push(format!("summary_vanished:{source}"));
                    if mutated {
                        self.report.more_pending = true;
                        return Ok(Step::Pending);
                    }
                    break;
                }
            }
            if job.unit == Unit::Day {
                let pressure = self.memory_approaching();
                acc.set_hist_repack_mode(!pressure, pressure);
            }
            acc.prune_state();
            done += 1;
            self.report.sources += 1;
        }
        let rows: u64 = sources[..done].iter().map(|k| name_rows(k)).sum();
        let heap_defer = (done > resumed || prior_work) && self.final_memory_stop();
        let wall_stop = self.store.runtime.admin_elapsed(self.store.started) >= WALL_STOP;
        let check_final_write = job.final_key.is_some() && done == sources.len();
        let post_loop_vcpu = if fold_from.is_some() || check_final_write {
            Some(self.vcpu())
        } else {
            None
        };
        if let (Some(from), Some(now_vcpu)) = (fold_from.take(), post_loop_vcpu) {
            self.report.fold_ms += now_vcpu.saturating_sub(from);
        }
        let day_write_stop =
            job.unit == Unit::Day && post_loop_vcpu.is_some_and(|v| v >= DAY_WRITE_VCPU_STOP_MS);
        let write_stop = wall_stop || post_loop_vcpu.is_some_and(|v| v >= FINAL_WRITE_VCPU_STOP_MS);
        let defer_final =
            check_final_write && retain.is_none() && (write_stop || day_write_stop || heap_defer);
        if defer_final && self.report.stopped.is_none() {
            self.report.stopped = Some(if heap_defer {
                "heap"
            } else if wall_stop {
                "wall_time"
            } else {
                "vcpu"
            });
        }
        let open_due = snapshot_due(done);
        let open_defer = (done > resumed || prior_work) && self.final_memory_stop();
        let stop_label = if job.unit == Unit::Day {
            "day"
        } else if job.final_key.is_none() {
            "open_hour"
        } else {
            "hour"
        };
        let resumed_bytes = resumed_key
            .as_deref()
            .map_or(0, |k| linear_partial_bytes(k, partial_sizes));
        let mut acc = Some(acc);
        let mut wrote_partial = false;
        let (key, mut objects, is_final) = match job
            .final_key
            .filter(|_| done == sources.len() && !defer_final)
        {
            Some(final_key) => {
                if let Some(retain_ctx) = retain {
                    if !self.retain_quarter_partial(
                        &mut acc,
                        retain_ctx,
                        &layout,
                        &names,
                        rows,
                        !partials.is_empty(),
                        failed_partials.as_deref(),
                    )? {
                        return Ok(Step::Pending);
                    }
                }
                let mut acc = acc.take().ok_or("bundle_acc_missing")?;
                let is_sub_final = parse_name(final_key).is_some_and(|n| n.kind == NameKind::Sub);
                if !is_sub_final {
                    let changed =
                        self.join_hours(&mut acc, job.start, job.unit, true, rebuilding)?;
                    if let Some(flag) = edge_changed {
                        *flag |= changed;
                    }
                }
                self.report.unit = Some(job.unit.label());
                let write_started_raw = self.store.runtime.vcpu_ms();
                let body = acc.finish(job.start, job.unit)?;
                self.report.write_ms += self
                    .store
                    .runtime
                    .vcpu_ms()
                    .saturating_sub(write_started_raw);
                (Some(final_key.to_owned()), vec![body], true)
            }
            None if done > resumed => {
                let heap = self.memory_stop();
                if prior_work && (heap || self.vcpu() >= PAIRING_VCPU_STOP_MS) {
                    drop(acc);
                    if self.report.stopped.is_none() {
                        self.report.stopped = Some(if heap { "heap" } else { "vcpu" });
                    }
                    let vcpu = self.vcpu();
                    self.report.stop_detail.get_or_insert_with(|| {
                        format!(
                            "{stop_label}:defer_encode:resumed={resumed}/{}:done={done}:decode_ms={decode_ms}:vcpu={vcpu}",
                            sources.len()
                        )
                    });
                    return Ok(Step::Pending);
                }
                let min_open_room = if partials.is_empty() { 3 } else { 4 };
                let keep_for_open = open_due
                    && self.room(min_open_room)
                    && !self.open_combined_write_stop()
                    && !open_defer
                    && !heap
                    && !self.final_memory_stop();
                self.report.unit = Some(job.unit.label());
                let write_started_raw = self.store.runtime.vcpu_ms();
                let objects = if keep_for_open {
                    acc.as_ref()
                        .ok_or("bundle_acc_missing")?
                        .encode_packed_ref(PARTIAL_PART_LIMIT)?
                } else {
                    acc.take()
                        .ok_or("bundle_acc_missing")?
                        .encode_packed_owned(PARTIAL_PART_LIMIT)?
                };
                self.report.write_ms += self
                    .store
                    .runtime
                    .vcpu_ms()
                    .saturating_sub(write_started_raw);
                if !self.room(objects.len() as u32) {
                    let is_heap = self.report.stopped == Some("heap");
                    let reason = *self.report.stopped.get_or_insert("call_budget");
                    let vcpu = self.vcpu();
                    let mem = self.memory_detail();
                    self.report.stop_detail.get_or_insert_with(|| {
                        if is_heap {
                            format!(
                                "{stop_label}:put_room:parts={}:resumed={resumed}/{}:done={done}:vcpu={vcpu}:{mem}",
                                objects.len(),
                                sources.len()
                            )
                        } else {
                            format!(
                                "{stop_label}:put_room:{reason}:parts={}:resumed={resumed}/{}:done={done}:vcpu={vcpu}",
                                objects.len(),
                                sources.len()
                            )
                        }
                    });
                    return Ok(Step::Pending);
                }
                let key = format!(
                    "{}partial=c{done}-n{rows}-h{:016x}.parquet",
                    job.folder,
                    partial_fp(&layout, names[..done].iter().copied())
                );
                wrote_partial = true;
                (Some(key), objects, false)
            }
            None if job.final_key.is_none() => (None, Vec::new(), false),
            None => {
                if self.report.stopped.is_some() {
                    self.report.stop_detail.get_or_insert_with(|| {
                        format!(
                            "{stop_label}:resumed={resumed}/{}:done={done}:decode_ms={decode_ms}:bytes={resumed_bytes}",
                            sources.len()
                        )
                    });
                }
                // Drop an unresumable closed-unit linear partial so the next fresh pass enters
                // `build_tree` instead of livelocking. Below `sub_bundle_min()`, require a second
                // consecutive worker stall and record `tree_forced` so it does not rebuild the
                // same linear partial. Complete partials that only deferred on a pre-spent final
                // write check keep their work until a fresher execution finishes them.
                let is_vcpu_stop = self.report.stopped == Some("vcpu");
                let final_write_limit = if job.unit == Unit::Day {
                    DAY_WRITE_VCPU_STOP_MS
                } else {
                    FINAL_WRITE_VCPU_STOP_MS
                };
                let complete_prespent_defer = done == sources.len()
                    && is_vcpu_stop
                    && self.vcpu().saturating_sub(self.entry_vcpu_ms) < final_write_limit;
                if A::supports_tree_fold()
                    && !prior_work
                    && self.reserve < STAGE_CALL_RESERVE
                    && resumed > 0
                    && done == resumed
                    && matches!(self.report.stopped, Some("vcpu" | "heap"))
                    && !complete_prespent_defer
                {
                    if let Some(bad_key) = resumed_key.as_deref() {
                        let over_budget = is_vcpu_stop && self.may_cap_or_drop_partial(job.unit);
                        let above_min = sources.len() >= job.unit.sub_bundle_min();
                        let can_force_below_min = sources.len() >= 2 && resumed >= 2;
                        let should_drop = if above_min && over_budget {
                            true
                        } else if above_min || can_force_below_min {
                            stall_state
                                .as_mut()
                                .map(|s| {
                                    record_partial_stall(
                                        s.partial_stalls,
                                        &job.folder,
                                        bad_key,
                                        self.now,
                                    )
                                })
                                .unwrap_or(0)
                                >= 2
                        } else {
                            false
                        };
                        if should_drop {
                            let gone: Vec<String> = partials
                                .into_iter()
                                .filter(|p| p == bad_key || is_part_key(bad_key, p))
                                .collect();
                            if !gone.is_empty() && self.room(1) {
                                let deleted = self.delete_stale(&gone);
                                if !deleted.is_empty() {
                                    self.report.discarded += 1;
                                    if let Some(s) = stall_state.as_mut() {
                                        s.partial_stalls.remove(&job.folder);
                                        if !above_min {
                                            s.tree_forced.insert(job.folder.clone(), job.start);
                                        }
                                    }
                                    self.report.stop_detail = Some(format!(
                                        "{stop_label}:resumed={resumed}/{}:done={done}:decode_ms={decode_ms}:bytes={resumed_bytes}:dropped=1{}",
                                        sources.len(),
                                        if !above_min { ":tree_forced=1" } else { "" }
                                    ));
                                    if cache_partials && !partials_vanished {
                                        if let Some(cached) = cached_partials
                                            .as_deref_mut()
                                            .and_then(|map| map.get_mut(&job.start))
                                        {
                                            cached.retain(|entry| !deleted.contains(&entry.key));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                return Ok(Step::Pending);
            }
        };
        if let Some(key) = key {
            self.report.bytes_written += objects.iter().map(|o| o.len() as u64).sum::<u64>();
            let written_part_sizes: Vec<u64> = if is_final {
                Vec::new()
            } else {
                objects.iter().skip(1).map(|o| o.len() as u64).collect()
            };
            let part_keys = self.put_parts(&key, &mut objects)?;
            let body = objects.pop().ok_or("bundle_body_missing")?;
            let head_size = body.len() as u64;
            if is_final {
                if let Some(mut coverage) = job.coverage {
                    let summary_index = super::merge::extract_summary_index(&body);
                    let footer_len = crate::ingest::file_metadata::parquet_footer_len(&body);
                    let hash = compute_common::crypto::sha256_hex(&body);
                    let relative = key
                        .strip_prefix(&self.bundles)
                        .ok_or("catalog_bundle_key_invalid")?;
                    let canonical = format!("{}sha256={hash}/{relative}", self.bundles);
                    let bytes = body.len() as u64;
                    let md5 = self.store.put_verified(&canonical, body)?;
                    coverage.file = crate::ingest::worker::Output {
                        key: canonical,
                        rows,
                        bytes,
                        md5,
                        metadata: None,
                        footer_len,
                    };
                    coverage.summary_index = summary_index;
                    self.publication = Some(coverage);
                } else {
                    self.store.put(&key, body)?;
                }
            } else {
                self.store.put_verified(&key, body)?;
            }
            let retained_heads: Vec<String> = if open_from.is_some() {
                retained_sub_heads(&partials)
                    .into_iter()
                    .map(str::to_owned)
                    .collect()
            } else {
                Vec::new()
            };
            let retained_head_refs: Vec<&str> = retained_heads.iter().map(String::as_str).collect();
            let mut kept_sub: Vec<String> = Vec::new();
            let mut stale: Vec<String> = Vec::new();
            for p in partials {
                if p == key || part_keys.contains(&p) {
                    continue;
                }
                if open_from.is_some() && is_retained_sub_key(&p, &retained_head_refs) {
                    kept_sub.push(p);
                } else {
                    stale.push(p);
                }
            }
            let deleted = if !stale.is_empty() && self.room(1) {
                self.delete_stale(&stale)
            } else {
                Vec::new()
            };
            if wrote_partial && cache_partials && !partials_vanished {
                if let Some(map) = cached_partials {
                    let mut next_partials = Vec::with_capacity(
                        part_keys.len()
                            + 1
                            + kept_sub.len()
                            + stale.len().saturating_sub(deleted.len()),
                    );
                    for (part_key, size) in part_keys.into_iter().zip(written_part_sizes) {
                        next_partials.push(CachedPartial::new(part_key, size));
                    }
                    next_partials.push(CachedPartial::new(key, head_size));
                    for k in kept_sub
                        .into_iter()
                        .chain(stale.into_iter().filter(|k| !deleted.contains(k)))
                    {
                        let size = partial_sizes.get(&k).copied();
                        next_partials.push(CachedPartial { key: k, size });
                    }
                    map.insert(job.start, next_partials);
                }
            }
        }
        if is_final {
            if let Some(s) = stall_state.as_mut() {
                s.partial_stalls.remove(&job.folder);
                s.tree_forced.remove(&job.folder);
            }
            self.report.rows += rows;
            return Ok(Step::Done);
        }
        if wrote_partial {
            self.report.partials += 1;
            if let Some(Open { state, .. }) = open.as_mut() {
                state.partial_stalls.remove(&job.folder);
            } else if let Some(s) = stall_state.as_mut() {
                s.partial_stalls.remove(&job.folder);
            }
        }
        if let Some(Open { state, .. }) = open.as_mut() {
            let open_memory_defer = open_defer
                || ((done > resumed || prior_work || self.report.stopped == Some("heap"))
                    && self.final_memory_stop());
            let open_vcpu_stop = if wrote_partial {
                self.open_combined_write_stop()
            } else {
                self.write_stop()
            };
            let write = open_due
                && acc.is_some()
                && !open_vcpu_stop
                && !open_memory_defer
                // The PUT, then the state write.
                && self.room(2 + seam(done));
            if open_due && !write && self.report.stopped.is_none() {
                self.report.stopped = Some(if open_memory_defer {
                    "heap"
                } else if self.store.runtime.admin_elapsed(self.store.started) >= WALL_STOP {
                    "wall_time"
                } else if open_vcpu_stop {
                    "vcpu"
                } else {
                    "call_budget"
                });
            }
            if self.report.stopped.is_some() {
                self.report.stop_detail.get_or_insert_with(|| {
                    format!(
                        "{stop_label}:resumed={resumed}/{}:done={done}:decode_ms={decode_ms}:bytes={resumed_bytes}",
                        sources.len()
                    )
                });
            }
            if A::supports_tree_fold()
                && !prior_work
                && self.reserve < STAGE_CALL_RESERVE
                && !wrote_partial
                && resumed > 0
                && done == resumed
                && matches!(self.report.stopped, Some("vcpu" | "heap"))
            {
                if let Some(bad_key) = resumed_key {
                    let over_budget = self.report.stopped == Some("vcpu")
                        && self.may_cap_or_drop_partial(job.unit);
                    let should_cap = if over_budget {
                        true
                    } else {
                        record_partial_stall(
                            &mut state.partial_stalls,
                            &job.folder,
                            &bad_key,
                            self.now,
                        ) >= 2
                    };
                    if should_cap {
                        state.partial_stalls.remove(&job.folder);
                        state.open_capped.insert(job.start, bad_key);
                        self.report.stop_detail = Some(format!(
                            "{stop_label}:resumed={resumed}/{}:done={done}:decode_ms={decode_ms}:bytes={resumed_bytes}:capped=1",
                            sources.len()
                        ));
                        return Ok(Step::Done);
                    }
                }
            }
            if write {
                let end_ms = sources[..done]
                    .iter()
                    .filter_map(|k| crate::ingest::catalog::file_bounds(k))
                    .map(|(_, end)| end * 1000)
                    .max()
                    .unwrap_or(job.start * 1000);
                let open_key = open_bundle_key(&self.bundles, job.start, end_ms, &sources[..done]);
                let mut acc = acc.take().ok_or("bundle_acc_missing")?;
                let _ = self.join_hours(&mut acc, job.start, Unit::Hour, false, false)?;
                self.report.unit = Some(Unit::Hour.label());
                let write_started_raw = self.store.runtime.vcpu_ms();
                let body = acc.finish(job.start, Unit::Hour)?;
                self.report.write_ms += self
                    .store
                    .runtime
                    .vcpu_ms()
                    .saturating_sub(write_started_raw);
                self.report.bytes_written += body.len() as u64;
                if self.catalog.version == crate::ingest::catalog::VERSION {
                    let summary_index = super::merge::extract_summary_index(&body);
                    let footer_len = crate::ingest::file_metadata::parquet_footer_len(&body);
                    let hash = compute_common::crypto::sha256_hex(&body);
                    let relative = open_key
                        .strip_prefix(&self.bundles)
                        .ok_or("catalog_bundle_key_invalid")?;
                    let canonical = format!("{}sha256={hash}/{relative}", self.bundles);
                    let bytes = body.len() as u64;
                    let md5 = self.store.put_verified(&canonical, body)?;
                    let old = state.open_bundles.insert(job.start, canonical.clone());
                    self.retire(state, old, Some(&canonical));
                    self.publication = Some(crate::ingest::catalog::bundles::Coverage {
                        file: crate::ingest::worker::Output {
                            key: canonical,
                            rows,
                            bytes,
                            md5,
                            metadata: None,
                            footer_len,
                        },
                        start: job.start,
                        end: job.start + HOUR_S,
                        windows: sources[..done].iter().cloned().collect(),
                        hours: BTreeMap::new(),
                        hour_window_counts: BTreeMap::new(),
                        built_generation: self.catalog.generation,
                        summary_index,
                    });
                } else {
                    let bytes = body.len() as u64;
                    self.store.put(&open_key, body)?;
                    state.retire_sizes.insert(open_key.clone(), bytes);
                    let old = state.open_bundles.insert(job.start, open_key.clone());
                    self.retire(state, old, Some(&open_key));
                }
            }
            // The publication lands next execution; folds or a snapshot left over wait for it.
            if self.publication.is_some() || done < foldable || (open_due && !write) {
                Ok(Step::Pending)
            } else {
                Ok(Step::Done)
            }
        } else {
            Ok(Step::Pending)
        }
    }

    /// The state saved in the partial at `key` and how many objects hold it; `Some(Err)` when it
    /// can never be read as stored, `None` when out of calls or deferred on memory pressure.
    pub(super) fn read_partial<A: Fold>(
        &mut self,
        key: &str,
        unit: Unit,
        prior_work: bool,
    ) -> Result<Resume<(A, usize)>, String> {
        let Some(objects) = self.partial_objects(key, prior_work)? else {
            return Ok(None);
        };
        Ok(Some(objects.and_then(|objects| {
            let parts = objects.len();
            if objects[0].starts_with(PARTIAL_MAGIC) {
                A::decode(&objects[0], unit).map(|acc| (acc, parts))
            } else {
                A::decode_packed(objects, unit).map(|acc| (acc, parts))
            }
        })))
    }

    /// The objects of the partial at `key`, head first, with [`Ctx::read_partial`]'s outcomes.
    fn partial_objects(
        &mut self,
        key: &str,
        prior_work: bool,
    ) -> Result<Resume<Vec<Vec<u8>>>, String> {
        let get = |key: &str| match self.store.get(self.cdn_key, key, CDN_READ_LIMIT) {
            Ok(Some(bytes)) => Ok(Ok(bytes)),
            Ok(None) => Ok(Err("partial_vanished".to_owned())),
            Err(error) if unreadable(&error) => Ok(Err(error)),
            Err(error) => Err(error),
        };
        let head = match get(key)? {
            Ok(head) => head,
            Err(error) => return Ok(Some(Err(error))),
        };
        let (parts, parts_tag) = if head.starts_with(PARTIAL_MAGIC) {
            (1, None)
        } else if let Some(header) = parse_packed_header(&head) {
            (header.parts, header.parts_tag)
        } else {
            return Ok(Some(Err("partial_unreadable:head_magic".into())));
        };
        let mut objects = vec![head];
        for i in 1..parts {
            if prior_work && self.memory_stop() {
                drop(objects);
                if self.report.stopped.is_none() {
                    self.report.stopped = Some("heap");
                }
                return Ok(None);
            }
            if !self.room(3) {
                self.report.stopped.get_or_insert("call_budget");
                return Ok(None);
            }
            match get(&packed_part_key(key, parts_tag, i))? {
                Ok(part) => objects.push(part),
                Err(error) => return Ok(Some(Err(error))),
            }
        }
        if prior_work && self.memory_stop() {
            drop(objects);
            if self.report.stopped.is_none() {
                self.report.stopped = Some("heap");
            }
            return Ok(None);
        }
        Ok(Some(Ok(objects)))
    }

    /// Joins `acc`, about to be written as `hour`'s bundle, to the end of the hour before. A
    /// `whole` hour first saves its own end for the next one, whose bundle is built after it;
    /// when `rebuilding` is true it deletes a stale `last.bin` if `hour_end` returns `None` and
    /// reports whether the saved boundary bytes changed.
    fn join_hours<A: Fold>(
        &mut self,
        acc: &mut A,
        hour: i64,
        unit: Unit,
        whole: bool,
        rebuilding: bool,
    ) -> Result<bool, String> {
        if seam_calls::<A>(unit, whole) == 0 {
            return Ok(false);
        }
        if acc.needs_previous_hour() {
            let key = hour_end_key(&self.windows, hour - HOUR_S);
            match self.store.get(self.cdn_key, &key, CDN_READ_LIMIT) {
                Ok(Some(end)) => acc.join_previous_hour(&end),
                Ok(None) => {}
                Err(error) if unreadable(&error) => {}
                Err(error) => return Err(format!("{error}:{}", file_name(&key))),
            }
        }
        if !whole {
            return Ok(false);
        }
        let edge_key = hour_end_key(&self.windows, hour);
        let prev_edge = if rebuilding && self.room(1) {
            match self.store.get(self.cdn_key, &edge_key, CDN_READ_LIMIT) {
                Ok(bytes) => bytes,
                Err(error) if unreadable(&error) => None,
                Err(error) => return Err(format!("{error}:{}", file_name(&edge_key))),
            }
        } else {
            None
        };
        if let Some(end) = acc.hour_end(hour + HOUR_S) {
            let changed = rebuilding && prev_edge.as_deref() != Some(end.as_slice());
            self.report.bytes_written += end.len() as u64;
            self.store.put(&edge_key, end)?;
            Ok(changed)
        } else if rebuilding && prev_edge.is_some() && self.room(1) {
            self.delete_stale(&[edge_key]);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn invalidate_next_hour_shield(&self, state: &mut State, hour: i64) {
        let next_h = hour + HOUR_S;
        let has_next = state.hours.contains_key(&next_h)
            || (self.catalog.version == crate::ingest::catalog::VERSION
                && self.catalog.hour_bundles.contains_key(&next_h));
        if has_next {
            state.hours.remove(&next_h);
            state.catalog_hours.remove(&next_h);
            state.dirty.insert(next_h.div_euclid(DAY_S) * DAY_S);
            state.requeued.insert(next_h, self.now);
        }
    }

    fn clear_empty_hour_edge<A: Fold>(&mut self, state: &mut State, hour: i64) {
        if !A::JOINS_HOURS {
            return;
        }
        if self.room(1) {
            let edge_key = hour_end_key(&self.windows, hour);
            self.delete_stale(&[edge_key]);
        }
        self.invalidate_next_hour_shield(state, hour);
    }

    fn put_retained_partial(
        &mut self,
        retained_key: &str,
        objects: &mut Vec<Vec<u8>>,
    ) -> Result<Vec<(String, u64)>, String> {
        self.report.bytes_written += objects.iter().map(|o| o.len() as u64).sum::<u64>();
        let written_part_sizes: Vec<u64> = objects.iter().skip(1).map(|o| o.len() as u64).collect();
        let part_keys = self.put_parts(retained_key, objects)?;
        let body = objects.pop().ok_or("bundle_body_missing")?;
        let head_size = body.len() as u64;
        self.store.put_verified(retained_key, body)?;
        let mut written: Vec<(String, u64)> =
            part_keys.into_iter().zip(written_part_sizes).collect();
        written.push((retained_key.to_owned(), head_size));
        Ok(written)
    }

    #[allow(clippy::too_many_arguments)]
    fn retain_quarter_partial<A: Fold>(
        &mut self,
        acc: &mut Option<A>,
        retain: &mut RetainQuarter<'_>,
        layout: &str,
        names: &[&str],
        rows: u64,
        has_stale: bool,
        failed_partials: Option<&BTreeMap<String, u8>>,
    ) -> Result<bool, String> {
        let starts_after = retain.q_offset > 0;
        if !acc
            .as_ref()
            .ok_or("bundle_acc_missing")?
            .starts_after_matches(starts_after)
        {
            return Ok(true);
        }
        let fp = partial_fp(layout, names.iter().copied());
        let retained_key = sub_bundle_key(
            &retain.hour_folder,
            0,
            retain.q_offset,
            retain.q_len,
            rows,
            fp,
        );
        if failed_partials
            .and_then(|failures| failures.get(&retained_key))
            .is_some_and(|&count| count >= 2)
        {
            return Ok(true);
        }
        let min_combined_room = if has_stale { 4 } else { 3 };
        let can_combine = !self.open_combined_write_stop()
            && !self.final_memory_stop()
            && self.room(min_combined_room);
        let record_stop = |ctx: &mut Self| {
            if ctx.report.stopped.is_none() {
                ctx.report.stopped = Some(if ctx.final_memory_stop() {
                    "heap"
                } else if ctx.store.runtime.admin_elapsed(ctx.store.started) >= WALL_STOP {
                    "wall_time"
                } else if ctx.open_combined_write_stop() {
                    "vcpu"
                } else {
                    "call_budget"
                });
            }
            ctx.report.more_pending = true;
        };
        if !can_combine {
            if !self.room(1) {
                self.report.stopped.get_or_insert("call_budget");
                self.report.more_pending = true;
                return Ok(false);
            }
            if self.has_prior_work() && (self.memory_stop() || self.vcpu() >= PAIRING_VCPU_STOP_MS)
            {
                acc.take();
                record_stop(self);
                return Ok(false);
            }
            let write_started_raw = self.store.runtime.vcpu_ms();
            let mut objects = acc
                .take()
                .ok_or("bundle_acc_missing")?
                .encode_packed_owned(PARTIAL_PART_LIMIT)?;
            self.report.write_ms += self
                .store
                .runtime
                .vcpu_ms()
                .saturating_sub(write_started_raw);
            if !self.room(objects.len() as u32) {
                self.report.stopped.get_or_insert("call_budget");
                self.report.more_pending = true;
                return Ok(false);
            }
            let written = self.put_retained_partial(&retained_key, &mut objects)?;
            record_retained_partials(retain.open_partials.as_deref_mut(), retain.hour, written);
            self.report.partials += 1;
            record_stop(self);
            return Ok(false);
        }
        let write_started_raw = self.store.runtime.vcpu_ms();
        let mut objects = acc
            .as_ref()
            .ok_or("bundle_acc_missing")?
            .encode_packed_ref(PARTIAL_PART_LIMIT)?;
        self.report.write_ms += self
            .store
            .runtime
            .vcpu_ms()
            .saturating_sub(write_started_raw);
        if !self.room(objects.len() as u32) {
            self.report.stopped.get_or_insert("call_budget");
            self.report.more_pending = true;
            return Ok(false);
        }
        let written = self.put_retained_partial(&retained_key, &mut objects)?;
        record_retained_partials(retain.open_partials.as_deref_mut(), retain.hour, written);
        self.report.partials += 1;
        if self.open_combined_write_stop() || self.final_memory_stop() || !self.room(1) {
            record_stop(self);
            return Ok(false);
        }
        Ok(true)
    }

    /// Best-effort build of one missing or stale 15-minute reader-facing `sub_bundle=` for `hour`.
    /// Leaves `last.bin` untouched and stages catalog publication in `self.publication`.
    #[allow(clippy::too_many_arguments)]
    fn maybe_build_sub_bundle<A: Fold>(
        &mut self,
        state: &mut State,
        hour: i64,
        folder: &str,
        windows: &[String],
        source_sizes: &BTreeMap<String, u64>,
        settled_limit: Option<i64>,
        prefetched_sub_partials: Option<&BTreeMap<String, Vec<(String, u64)>>>,
        mut retain: Option<SubRetain<'_>>,
    ) -> Result<Step, String> {
        if (!A::supports_tree_fold() && !self.is_small_dataset()) || self.publication.is_some() {
            return Ok(Step::Done);
        }
        let mut sorted_windows: Vec<&str> = windows.iter().map(String::as_str).collect();
        sorted_windows.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
        let layout = A::layout();
        for q_idx in 0..4i64 {
            let q_start = hour + q_idx * QUARTER_S;
            let q_end = q_start + QUARTER_S;
            if settled_limit.is_some_and(|settled| q_end > settled) {
                continue;
            }
            let q_windows: Vec<String> = sorted_windows
                .iter()
                .filter(|k| {
                    crate::ingest::catalog::file_bounds(k)
                        .is_some_and(|(a, b)| a >= q_start && b <= q_end)
                })
                .map(|&k| k.to_owned())
                .collect();
            if q_windows.len() < SUB_MIN_WINDOWS {
                continue;
            }
            let sub_key = quarter_bundle_key(&self.bundles, q_start, &q_windows);
            if state.sub_bundles.get(&q_start).is_some_and(|cur| {
                cur == &sub_key || canonical_matches_logical(&self.bundles, cur, &sub_key)
            }) {
                continue;
            }
            if self.stop() || self.memory_stop() || !self.room(6) {
                return Ok(Step::Pending);
            }
            let q_offset = if retain.is_some() && A::supports_tree_fold() {
                sorted_windows
                    .iter()
                    .position(|&k| k == q_windows[0].as_str())
                    .filter(|&offset| {
                        offset + q_windows.len() <= sorted_windows.len()
                            && sorted_windows[offset..offset + q_windows.len()]
                                .iter()
                                .zip(&q_windows)
                                .all(|(&a, b)| a == b.as_str())
                    })
            } else {
                None
            };
            let sub_folder = format!("{folder}subq-{q_idx}/");
            let (partials, partial_sizes) = if let Some(map) = prefetched_sub_partials {
                let mut ps = Vec::new();
                let mut sizes = BTreeMap::new();
                if let Some(entries) = map.get(&sub_folder) {
                    for (key, size) in entries {
                        sizes.insert(key.clone(), *size);
                        ps.push(key.clone());
                    }
                }
                (ps, sizes)
            } else if (q_windows.len() > MAX_SOURCES
                || (self.catalog.version == crate::ingest::catalog::VERSION
                    && !self.is_small_dataset()))
                && self.room(1)
            {
                match self.list_all(&format!("{sub_folder}partial="), None)? {
                    Some(listed) => {
                        let mut ps = Vec::new();
                        let mut sizes = BTreeMap::new();
                        for o in listed {
                            if file_name(&o.key).starts_with("partial=") {
                                sizes.insert(o.key.clone(), o.size);
                                ps.push(o.key);
                            }
                        }
                        (ps, sizes)
                    }
                    None => return Ok(Step::Pending),
                }
            } else {
                (Vec::new(), BTreeMap::new())
            };
            let coverage = (self.catalog.version == crate::ingest::catalog::VERSION).then(|| {
                crate::ingest::catalog::bundles::Coverage {
                    file: Default::default(),
                    start: q_start,
                    end: q_end,
                    windows: q_windows.iter().cloned().collect(),
                    hours: BTreeMap::new(),
                    hour_window_counts: BTreeMap::new(),
                    built_generation: self.catalog.generation,
                    summary_index: None,
                }
            });
            let mut finished_from_retained = false;
            if let (Some(offset), Some(retain_ref)) = (q_offset, retain.as_mut()) {
                let q_rows: u64 = q_windows.iter().map(|k| name_rows(k)).sum();
                let q_fp = partial_fp(&layout, q_windows.iter().map(|k| file_name(k)));
                let retained_key = sub_bundle_key(folder, 0, offset, q_windows.len(), q_rows, q_fp);
                if retain_ref
                    .hour_retained_partials
                    .iter()
                    .any(|k| k == &retained_key)
                {
                    match self.read_partial::<A>(
                        &retained_key,
                        Unit::Hour,
                        self.has_prior_work(),
                    )? {
                        None => {
                            self.report.more_pending = true;
                            return Ok(Step::Pending);
                        }
                        Some(Ok((acc, _))) => {
                            self.report.sources += 1;
                            if (self.has_prior_work()
                                && (self.vcpu() >= TREE_FINISH_VCPU_STOP_MS
                                    || self.final_memory_stop()))
                                || !self.room(1)
                            {
                                if self.report.stopped.is_none() {
                                    self.report.stopped = Some(if !self.room(1) {
                                        "call_budget"
                                    } else if self.final_memory_stop() {
                                        "heap"
                                    } else {
                                        "vcpu"
                                    });
                                }
                                self.report.more_pending = true;
                                return Ok(Step::Pending);
                            }
                            self.report.unit = Some(Unit::Hour.label());
                            let write_started_raw = self.store.runtime.vcpu_ms();
                            let body = acc.finish(q_start, Unit::Hour)?;
                            self.report.write_ms += self
                                .store
                                .runtime
                                .vcpu_ms()
                                .saturating_sub(write_started_raw);
                            self.report.bytes_written += body.len() as u64;
                            if let Some(mut coverage) = coverage.clone() {
                                let summary_index = super::merge::extract_summary_index(&body);
                                let footer_len =
                                    crate::ingest::file_metadata::parquet_footer_len(&body);
                                let hash = compute_common::crypto::sha256_hex(&body);
                                let relative = sub_key
                                    .strip_prefix(&self.bundles)
                                    .ok_or("catalog_bundle_key_invalid")?;
                                let canonical = format!("{}sha256={hash}/{relative}", self.bundles);
                                let bytes = body.len() as u64;
                                let md5 = self.store.put_verified(&canonical, body)?;
                                coverage.file = crate::ingest::worker::Output {
                                    key: canonical,
                                    rows: q_rows,
                                    bytes,
                                    md5,
                                    metadata: None,
                                    footer_len,
                                };
                                coverage.summary_index = summary_index;
                                self.publication = Some(coverage);
                            } else {
                                self.store.put(&sub_key, body)?;
                            }
                            if !partials.is_empty() && self.room(1) {
                                self.delete_stale(&partials);
                            }
                            finished_from_retained = true;
                        }
                        Some(Err(error)) => {
                            if is_partial_unreadable(&error) {
                                let gone: Vec<String> = retain_ref
                                    .hour_retained_partials
                                    .iter()
                                    .filter(|k| {
                                        *k == &retained_key || is_part_key(&retained_key, k)
                                    })
                                    .cloned()
                                    .collect();
                                let deleted = if !gone.is_empty() && self.room(1) {
                                    self.delete_stale(&gone)
                                } else {
                                    Vec::new()
                                };
                                if let Some(entries) = retain_ref
                                    .open_partials
                                    .as_deref_mut()
                                    .and_then(|map| map.get_mut(&hour))
                                {
                                    entries.retain(|entry| !deleted.contains(&entry.key));
                                }
                                let count = state
                                    .failed_partials
                                    .entry(retained_key.clone())
                                    .or_insert(0);
                                *count = count.saturating_add(1);
                                self.report.discarded += 1;
                            } else if error == "partial_vanished" {
                                if let Some(entries) = retain_ref
                                    .open_partials
                                    .as_deref_mut()
                                    .and_then(|map| map.get_mut(&hour))
                                {
                                    entries.retain(|entry| {
                                        entry.key != retained_key
                                            && !is_part_key(&retained_key, &entry.key)
                                    });
                                }
                            } else {
                                self.report
                                    .errors
                                    .push(format!("{error}:{}", file_name(&retained_key)));
                            }
                        }
                    }
                }
            }
            let step = if finished_from_retained {
                Step::Done
            } else {
                let mut retain_ctx =
                    q_offset
                        .zip(retain.as_mut())
                        .map(|(offset, retain_ref)| RetainQuarter {
                            hour,
                            hour_folder: folder.to_owned(),
                            q_offset: offset,
                            q_len: q_windows.len(),
                            open_partials: retain_ref.open_partials.as_deref_mut(),
                        });
                self.build_with_sizes_inner::<A>(
                    Job {
                        sources: q_windows,
                        partials,
                        final_key: Some(&sub_key),
                        folder: sub_folder,
                        start: q_start,
                        unit: Unit::Hour,
                        coverage,
                    },
                    None,
                    &partial_sizes,
                    source_sizes,
                    None,
                    false,
                    Some(&mut state.failed_partials),
                    Some(StallState {
                        partial_stalls: &mut state.partial_stalls,
                        tree_forced: &mut state.tree_forced,
                        day_capped: None,
                    }),
                    false,
                    None,
                    retain_ctx.as_mut(),
                )?
            };
            if let Step::Done = step {
                if let Some(pub_cov) = self.publication.as_ref() {
                    let old = state.sub_bundles.insert(q_start, pub_cov.file.key.clone());
                    self.retire(state, old, Some(&pub_cov.file.key));
                    return Ok(Step::Pending);
                }
                let old = state.sub_bundles.insert(q_start, sub_key.clone());
                self.retire(state, old, Some(&sub_key));
                self.report.hours += 1;
                continue;
            }
            return Ok(Step::Pending);
        }
        Ok(Step::Done)
    }

    fn delete_stale(&mut self, keys: &[String]) -> Vec<String> {
        match self.store.delete_objects(keys) {
            Ok(result) => {
                self.report.deleted += result.deleted.len() as u64;
                result.deleted
            }
            Err(error) => {
                self.report.errors.push(error);
                Vec::new()
            }
        }
    }

    /// Writes a packed partial's continuation objects under their head's immutable tagged keys,
    /// before the head so that never names a part that was not written, and returns their keys.
    fn put_parts(&mut self, key: &str, objects: &mut Vec<Vec<u8>>) -> Result<Vec<String>, String> {
        if objects.len() <= 1 {
            return Ok(Vec::new());
        }
        let header = parse_packed_header(&objects[0]).ok_or("partial_encode_failed")?;
        if header.parts != objects.len() {
            return Err("partial_encode_failed".into());
        }
        let parts_tag = header.parts_tag.ok_or("partial_encode_failed")?;
        let mut keys = Vec::with_capacity(objects.len() - 1);
        for (i, part) in objects.drain(1..).enumerate() {
            let part_key = packed_part_key(key, Some(parts_tag), i + 1);
            self.store.put_verified(&part_key, part)?;
            keys.push(part_key);
        }
        Ok(keys)
    }

    fn retire(&self, state: &mut State, old: Option<String>, new: Option<&str>) {
        if let Some(old) = old.filter(|old| Some(old.as_str()) != new) {
            // A catalog bundle may still be listed until its replacement's publication lands;
            // the catalog retires it in that same commit and deletes it after its grace.
            if self.cataloged(&old) {
                return;
            }
            if let Some(size) = self
                .store
                .runtime
                .usage_agg()
                .and_then(|usage| usage.size_of(&old))
            {
                state.retire_sizes.insert(old.clone(), size);
            }
            state.retire.insert(old, self.now + RETIRE_GRACE_S);
        }
    }

    /// A content-addressed bundle that catalog commits list and retire.
    fn cataloged(&self, key: &str) -> bool {
        self.catalog.version == crate::ingest::catalog::VERSION
            && key
                .strip_prefix(&self.bundles)
                .is_some_and(|relative| relative.starts_with("sha256="))
    }

    /// Drops catalog bundles whose file is gone in one catalog commit, at most every
    /// [`HEAL_INTERVAL_S`], and maps every listed bundle to its file for
    /// [`Ctx::delete_retired`]. [`Ctx::requeue_lost`] then rebuilds what the catalog lost.
    /// Runs after the execution's bundling, so it only spends what bundling left over.
    fn heal(&mut self, state: &mut State) -> Result<(), String> {
        if self.now - state.healed >= HEAL_INTERVAL_S && self.now >= state.heal_retry_at {
            if self.drop_missing(state)? {
                state.healed = self.now;
                state.heal_retry_at = 0;
            } else {
                state.heal_retry_at = self.now + HEAL_RETRY_COOLDOWN_S;
            }
        }
        Ok(())
    }

    /// The missing-file half of [`Ctx::heal`]; `false` when out of budget before it finished.
    fn drop_missing(&mut self, state: &mut State) -> Result<bool, String> {
        let head = &self.catalog;
        let listed: Vec<crate::ingest::catalog::Reference> = [
            &head.open_bundles,
            &head.sub_bundles,
            &head.hour_bundles,
            &head.day_bundles,
        ]
        .into_iter()
        .flat_map(|map| map.values().cloned())
        .collect();
        state
            .files
            .retain(|coverage, _| listed.iter().any(|r| &r.key == coverage));
        for reference in &listed {
            if state.files.contains_key(&reference.key) {
                continue;
            }
            if !self.room(3) || !crate::ingest::catalog::bundles::admitted(self.store) {
                return Ok(false);
            }
            let file = match crate::ingest::catalog::bundles::load_reserving(
                self.store,
                reference,
                self.reserve,
            ) {
                Ok(coverage) => coverage.file.key,
                // No coverage, no file: an empty name is never listed.
                Err(error) if error == "catalog_object_not_visible" => String::new(),
                // Publication reports an unproven reference; healing leaves it to that.
                Err(_) => return Ok(true),
            };
            state.files.insert(reference.key.clone(), file);
        }
        // Catalog bundles live at `sha256=<hash>/year=...`, so listing day prefixes under
        // `self.bundles` would miss every valid object; scan `self.bundles` once instead.
        let Some(objects) = self.list_all(&self.bundles, None)? else {
            return Ok(false);
        };
        let present: BTreeSet<String> = objects.into_iter().map(|o| o.key).collect();
        let missing: Vec<(crate::ingest::catalog::Reference, String)> = listed
            .iter()
            .map(|r| (r.clone(), state.files[&r.key].clone()))
            .filter(|(_, file)| !present.contains(file))
            .collect();
        self.referenced = Some(state.files.values().cloned().collect());
        if !missing.is_empty() {
            let Some(head) = crate::ingest::catalog::bundles::drop_missing(
                self.store,
                &missing,
                self.reserve + 1,
            )?
            else {
                return Ok(false);
            };
            for (reference, file) in &missing {
                state.files.remove(&reference.key);
                state.open_bundles.retain(|_, key| key != file);
                state.sub_bundles.retain(|_, key| key != file);
                self.store.runtime.admin_event(serde_json::json!({
                    "event": "catalog.bundle_missing_dropped",
                    "file": file,
                }));
            }
            self.catalog = head;
        }
        Ok(true)
    }

    /// Re-queues the bundled hours and days of `[from, next)` the catalog lists no bundle for (a
    /// publication superseded, rejected or lost to a crash, or a bundle dropped as missing).
    fn requeue_lost(&self, state: &mut State, from: i64, next: i64) {
        let cutoff = match i64::from(self.store.service.log_retention_days) {
            0 => i64::MIN,
            days => (self.now - days * DAY_S).div_euclid(HOUR_S) * HOUR_S,
        };
        let due = |state: &State, start: i64| {
            start >= from
                && start >= cutoff
                && state
                    .requeued
                    .get(&start)
                    .is_none_or(|at| self.now - at >= REVISIT_INTERVAL_S)
        };
        let lost_hours: Vec<i64> = state
            .hours
            .keys()
            .copied()
            .filter(|hour| *hour < next && !self.catalog.hour_bundles.contains_key(hour))
            .filter(|hour| due(state, *hour))
            .collect();
        for hour in lost_hours {
            state.hours.remove(&hour);
            state.catalog_hours.remove(&hour);
            state.dirty.insert(hour.div_euclid(DAY_S) * DAY_S);
            state.requeued.insert(hour, self.now);
        }
        let lost_days: Vec<i64> = state
            .days
            .keys()
            .copied()
            .filter(|day| !self.catalog.day_bundles.contains_key(day) && due(state, *day))
            .collect();
        for day in lost_days {
            state.days.remove(&day);
            state.dirty.insert(day);
            state.requeued.insert(day, self.now);
        }
        if state.publication.is_none() {
            state.sub_bundles.retain(|q, _| {
                *q >= next || *q < from || *q < cutoff || self.catalog.sub_bundles.contains_key(q)
            });
        }
        state
            .requeued
            .retain(|_, at| self.now - *at < REVISIT_INTERVAL_S);
    }

    fn split_hour_listing(
        &self,
        folder: &str,
        listed: Vec<crate::ingest::storage::Object>,
    ) -> HourListing {
        let (mut windows, mut source_sizes, mut partials, mut partial_sizes) =
            (Vec::new(), BTreeMap::new(), Vec::new(), BTreeMap::new());
        let mut sub_partials: BTreeMap<String, Vec<(String, u64)>> = BTreeMap::new();
        for o in listed {
            let Some(rel) = o.key.strip_prefix(folder) else {
                continue;
            };
            if !rel.contains('/') {
                if rel.starts_with(self.marker) {
                    source_sizes.insert(o.key.clone(), o.size);
                    windows.push(o.key);
                } else if rel.starts_with("partial=") {
                    partial_sizes.insert(o.key.clone(), o.size);
                    partials.push(o.key);
                }
            } else if let Some((sub, rest)) = rel.split_once('/') {
                if sub.starts_with("subq-") && rest.starts_with("partial=") && !rest.contains('/') {
                    sub_partials
                        .entry(format!("{folder}{sub}/"))
                        .or_default()
                        .push((o.key, o.size));
                }
            }
        }
        HourListing {
            windows,
            source_sizes,
            partials,
            partial_sizes,
            sub_partials,
        }
    }

    /// Backfills missing quarter `sub_bundle=` files for one recent closed non-catalog
    /// small-dataset hour without touching or retiring its `hour_bundle=`.
    fn backfill_hour_sub_bundles<A: Fold>(
        &mut self,
        state: &mut State,
        hour: i64,
    ) -> Result<Step, String> {
        if !self.is_small_dataset() || self.catalog.version == crate::ingest::catalog::VERSION {
            return Ok(Step::Done);
        }
        let folder = format!("{}{}", self.windows, hour_dir(hour));
        let Some(listed) = self.take_or_list_all(&folder, None)? else {
            return Ok(Step::Pending);
        };
        let listing = self.split_hour_listing(&folder, listed);
        if listing.windows.is_empty() {
            state.sub_checked_hours.insert(hour);
            return Ok(Step::Done);
        }
        let step = self.maybe_build_sub_bundle::<A>(
            state,
            hour,
            &folder,
            &listing.windows,
            &listing.source_sizes,
            None,
            Some(&listing.sub_partials),
            None,
        )?;
        if matches!(step, Step::Done) {
            state.sub_checked_hours.insert(hour);
        }
        Ok(step)
    }

    /// Brings hour `hour`'s bundle up to date with its windows.
    fn hour<A: Fold>(
        &mut self,
        state: &mut State,
        hour: i64,
        mut open_partials: Option<&mut BTreeMap<i64, Vec<CachedPartial>>>,
    ) -> Result<Step, String> {
        let day = hour.div_euclid(DAY_S) * DAY_S;
        let had = state.hours.get(&hour).cloned();
        let present = match self.present(day)? {
            Some(hours) => hours.contains(&hour),
            None => return Ok(Step::Pending),
        };
        if !present && had.is_none() {
            return Ok(Step::Done);
        }
        let folder = format!("{}{}", self.windows, hour_dir(hour));
        let mut listed_empty_partials = false;
        let (windows, source_sizes, partials, partial_sizes, prefetched_sub_partials) =
            if self.catalog.version == crate::ingest::catalog::VERSION {
                let Some(committed) = self.catalog_windows(state, hour, true)? else {
                    return Ok(Step::Pending);
                };
                if committed.is_empty() {
                    if had.is_some() {
                        self.retire(state, had, None);
                        state.hours.remove(&hour);
                        state.dirty.insert(day);
                        self.clear_empty_hour_edge::<A>(state, hour);
                    }
                    state.inventory = None;
                    state.open_inventories.remove(&hour);
                    state.open_capped.remove(&hour);
                    if let Some(map) = open_partials.as_deref_mut() {
                        map.remove(&hour);
                    }
                    return Ok(Step::Done);
                }
                let key = hour_bundle_key(&self.bundles, hour, &committed);
                if had.as_deref() == Some(key.as_str()) {
                    state.inventory = None;
                    state.open_inventories.remove(&hour);
                    state.open_capped.remove(&hour);
                    if let Some(map) = open_partials.as_deref_mut() {
                        map.remove(&hour);
                    }
                    return Ok(Step::Done);
                }
                // Reuse an empty partial list observed earlier in this same bundle_stage pass;
                // a fresh invocation (including after any crash) has no entry and always lists.
                let cached_empty = open_partials
                    .as_deref()
                    .and_then(|map| map.get(&hour))
                    .is_some_and(Vec::is_empty);
                let (partials, partial_sizes) = if cached_empty {
                    if !self.room(3) {
                        self.report.stopped.get_or_insert("call_budget");
                        self.report.more_pending = true;
                        return Ok(Step::Pending);
                    }
                    (Vec::new(), BTreeMap::new())
                } else {
                    // LIST (1) plus at least 3 calls for build_tree/build_with_sizes.
                    if !self.room(4) {
                        self.report.stopped.get_or_insert("call_budget");
                        self.report.more_pending = true;
                        return Ok(Step::Pending);
                    }
                    let Some(listed) = self.list_all(&format!("{folder}partial="), None)? else {
                        return Ok(Step::Pending);
                    };
                    let (mut partials, mut partial_sizes) = (Vec::new(), BTreeMap::new());
                    for o in listed {
                        if file_name(&o.key).starts_with("partial=") {
                            partial_sizes.insert(o.key.clone(), o.size);
                            partials.push(o.key);
                        }
                    }
                    listed_empty_partials = partials.is_empty();
                    (partials, partial_sizes)
                };
                (committed, BTreeMap::new(), partials, partial_sizes, None)
            } else {
                let Some(listed) = self.take_or_list_all(&folder, None)? else {
                    return Ok(Step::Pending);
                };
                let listing = self.split_hour_listing(&folder, listed);
                (
                    listing.windows,
                    listing.source_sizes,
                    listing.partials,
                    listing.partial_sizes,
                    Some(listing.sub_partials),
                )
            };
        if windows.is_empty() {
            if had.is_some() {
                self.retire(state, had, None);
                state.hours.remove(&hour);
                state.dirty.insert(day);
                self.clear_empty_hour_edge::<A>(state, hour);
            }
            state.inventory = None;
            state.open_inventories.remove(&hour);
            state.open_capped.remove(&hour);
            state.partial_stalls.remove(&folder);
            state.tree_forced.remove(&folder);
            if let Some(map) = open_partials.as_deref_mut() {
                map.remove(&hour);
            }
            return Ok(Step::Done);
        }
        let backfill_subs = self.is_small_dataset()
            && self.catalog.version != crate::ingest::catalog::VERSION
            && hour >= self.now - REVISIT_S;
        let key = hour_bundle_key(&self.bundles, hour, &windows);
        if had.as_deref() == Some(key.as_str()) {
            state.inventory = None;
            state.open_inventories.remove(&hour);
            state.open_capped.remove(&hour);
            state.partial_stalls.remove(&folder);
            state.tree_forced.remove(&folder);
            if let Some(map) = open_partials.as_deref_mut() {
                map.remove(&hour);
            }
            if backfill_subs {
                let sub_step = self.maybe_build_sub_bundle::<A>(
                    state,
                    hour,
                    &folder,
                    &windows,
                    &source_sizes,
                    None,
                    prefetched_sub_partials.as_ref(),
                    None,
                )?;
                if matches!(sub_step, Step::Done) {
                    state.sub_checked_hours.insert(hour);
                }
                return Ok(sub_step);
            }
            return Ok(Step::Done);
        }
        let sub_windows = backfill_subs.then(|| windows.clone());
        let coverage = (self.catalog.version == crate::ingest::catalog::VERSION).then(|| {
            crate::ingest::catalog::bundles::Coverage {
                file: Default::default(),
                start: hour,
                end: hour + HOUR_S,
                windows: windows.iter().cloned().collect(),
                hours: BTreeMap::new(),
                hour_window_counts: BTreeMap::new(),
                built_generation: self.catalog.generation,
                summary_index: None,
            }
        });
        let bytes_before = self.report.bytes_written;
        let rebuilding = had.is_some();
        let mut edge_changed = false;
        let step = match self.build_with_sizes_and_failures::<A>(
            Job {
                sources: windows,
                partials,
                final_key: Some(&key),
                folder: folder.clone(),
                start: hour,
                unit: Unit::Hour,
                coverage,
            },
            None,
            &partial_sizes,
            &source_sizes,
            &mut state.failed_partials,
            Some(StallState {
                partial_stalls: &mut state.partial_stalls,
                tree_forced: &mut state.tree_forced,
                day_capped: None,
            }),
            rebuilding,
            Some(&mut edge_changed),
        ) {
            Ok(step) => step,
            Err(err) => {
                if let Some(map) = open_partials.as_deref_mut() {
                    map.remove(&hour);
                }
                return Err(err);
            }
        };
        if let Step::Done = step {
            if let Some(map) = open_partials.as_deref_mut() {
                map.remove(&hour);
            }
            state.failed_partials.retain(|k, _| !k.starts_with(&folder));
            self.retire(state, had, Some(&key));
            let prev_open = state.open_bundles.remove(&hour);
            self.retire(state, prev_open, Some(&key));
            state.hours.insert(hour, key);
            state.dirty.insert(day);
            if edge_changed {
                self.invalidate_next_hour_shield(state, hour);
            }
            self.report.hours += 1;
            if self.publication.is_some() {
                return Ok(Step::Pending);
            }
            state.inventory = None;
            state.open_inventories.remove(&hour);
            state.open_capped.remove(&hour);
            if let Some(all_windows) = sub_windows {
                let sub_step = self.maybe_build_sub_bundle::<A>(
                    state,
                    hour,
                    &folder,
                    &all_windows,
                    &source_sizes,
                    None,
                    prefetched_sub_partials.as_ref(),
                    None,
                )?;
                if matches!(sub_step, Step::Done) {
                    state.sub_checked_hours.insert(hour);
                }
                return Ok(sub_step);
            }
        } else if let Some(map) = open_partials {
            if self.report.bytes_written > bytes_before {
                map.remove(&hour);
            } else if listed_empty_partials {
                map.insert(hour, Vec::new());
            }
        }
        Ok(step)
    }

    /// Pre-folds full batches of an open hour's windows into a resumable `partial=` without
    /// writing `hour_bundle=`, so closing the hour only has the final tail left to fold.
    fn open_hour_with_check<A: Fold>(
        &mut self,
        state: &mut State,
        hour: i64,
        settled: i64,
        mut check: Option<&mut OpenCheckCtx<'_>>,
        mut open_partials: Option<&mut BTreeMap<i64, Vec<CachedPartial>>>,
    ) -> Result<Step, String> {
        let day = hour.div_euclid(DAY_S) * DAY_S;
        if let Some(hours) = self.present.get(&day) {
            if !hours.contains(&hour) {
                return Ok(Step::Done);
            }
        }
        let folder = format!("{}{}", self.windows, hour_dir(hour));
        let (
            windows,
            source_sizes,
            partials,
            partial_sizes,
            cached_partials,
            prefetched_sub_partials,
        ) = if self.catalog.version == crate::ingest::catalog::VERSION {
            let needs_init = state.open_inventories.get(&hour).is_none_or(|inventory| {
                inventory.reset_generation != self.catalog.reset_generation
            });
            if needs_init {
                state.open_capped.remove(&hour);
                if let Some(map) = open_partials.as_deref_mut() {
                    map.remove(&hour);
                }
            }
            let Some(committed) = self.catalog_windows(state, hour, false)? else {
                return Ok(Step::Pending);
            };
            let open_covered = open_bundle_covered(state, hour, committed.len());
            let mut sorted: Vec<&str> = committed.iter().map(|k| k.as_str()).collect();
            sorted.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
            let foldable = sorted
                .iter()
                .take_while(|k| {
                    crate::ingest::catalog::file_bounds(k).is_some_and(|(_, end)| end <= settled)
                })
                .count();
            if foldable.saturating_sub(open_covered) < self.open_bundle_min()
                && !state.open_capped.contains_key(&hour)
            {
                return Ok(Step::Done);
            }
            let (partials, partial_sizes, cached_partials) = if let Some(cached) = open_partials
                .as_deref()
                .and_then(|map| map.get(&hour))
                .filter(|entries| entries.iter().all(|entry| entry.size.is_some()))
            {
                let mut keys = Vec::with_capacity(cached.len());
                let mut sizes = BTreeMap::new();
                for entry in cached {
                    if let Some(size) = entry.size {
                        sizes.insert(entry.key.clone(), size);
                    }
                    keys.push(entry.key.clone());
                }
                (keys, sizes, true)
            } else {
                // LIST (1) plus build_with_sizes' minimum open-hour budget (4).
                if !self.room(5) {
                    self.report.stopped.get_or_insert("call_budget");
                    self.report.more_pending = true;
                    return Ok(Step::Pending);
                }
                let Some(listed) = self.list_all(&format!("{folder}partial="), None)? else {
                    return Ok(Step::Pending);
                };
                let mut keys = Vec::new();
                let mut sizes = BTreeMap::new();
                let mut entries = Vec::new();
                for o in listed {
                    if file_name(&o.key).starts_with("partial=") {
                        sizes.insert(o.key.clone(), o.size);
                        entries.push(CachedPartial::new(o.key.clone(), o.size));
                        keys.push(o.key);
                    }
                }
                if let Some(map) = open_partials.as_deref_mut() {
                    map.insert(hour, entries);
                }
                (keys, sizes, false)
            };
            (
                committed,
                BTreeMap::new(),
                partials,
                partial_sizes,
                cached_partials,
                None,
            )
        } else {
            if let Some(check) = check.as_deref_mut() {
                if !check.rum_watermark_loaded && check.dataset == RUM_TABLE {
                    if !self.room(1) {
                        return Ok(Step::Pending);
                    }
                    check.rum_watermark_loaded = true;
                    let wm = self
                        .store
                        .runtime
                        .admin_get(&crate::ingest::watermark_key(crate::ingest::rum::STREAM))?;
                    check.marker = rum_marker(wm.as_ref());
                }
                if let Some(marker) = check.marker.as_deref() {
                    if let Some(prev) = check.checks.get(&hour) {
                        if prev.marker == marker && prev.next_settle_at.is_none_or(|t| settled < t)
                        {
                            return Ok(Step::Done);
                        }
                    } else if self.store.service.data_reset.is_none() {
                        if let Some(cached) = load_open_check_cache(
                            self.store.runtime,
                            self.store.service,
                            check.dataset,
                            hour,
                        ) {
                            if cached.marker == marker
                                && cached.next_settle_at.is_none_or(|t| settled < t)
                            {
                                check.checks.insert(hour, cached);
                                return Ok(Step::Done);
                            }
                        }
                    }
                }
                // Drop any prior entry once we commit to re-listing so Pending/Err cannot leave it stale.
                check.checks.remove(&hour);
            }
            let Some(listed) = self.list_all(&folder, None)? else {
                return Ok(Step::Pending);
            };
            let listing = self.split_hour_listing(&folder, listed);
            (
                listing.windows,
                listing.source_sizes,
                listing.partials,
                listing.partial_sizes,
                false,
                Some(listing.sub_partials),
            )
        };
        let window_keys = check
            .as_ref()
            .is_some_and(|c| c.marker.is_some())
            .then(|| windows.clone());
        // Progress, not proof: a late window sorting inside the snapshot's coverage must not
        // send the snapshot back to zero, since readers check its exact coverage themselves.
        let open_covered = open_bundle_covered(state, hour, windows.len());
        let is_small = self.is_small_dataset();
        let is_sub_eligible = A::supports_tree_fold() || is_small;
        let sub_windows_snapshot = is_sub_eligible.then(|| windows.clone());
        let sub_folder_base = folder.clone();
        let open_best_partial_key = if A::supports_tree_fold() {
            let mut names: Vec<&str> = windows.iter().map(|k| file_name(k)).collect();
            names.sort_unstable();
            best_linear_partial(&A::layout(), &names, &partials).map(|(_, key)| key.to_owned())
        } else {
            None
        };
        let open_capped = open_best_partial_key.as_deref().is_some_and(|key| {
            has_multipart_partial(key, &partials)
                || linear_partial_bytes(key, &partial_sizes) >= OPEN_SUB_SWITCH_PARTIAL_BYTES
                || state
                    .open_capped
                    .get(&hour)
                    .is_some_and(|capped| capped == key)
        });
        let hour_retained_partials: Vec<String> = if A::supports_tree_fold() {
            let heads = retained_sub_heads(&partials);
            partials
                .iter()
                .filter(|k| is_retained_sub_key(k, &heads))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        let step = self.build_with_sizes_inner::<A>(
            Job {
                sources: windows,
                partials,
                final_key: None,
                folder,
                start: hour,
                unit: Unit::Hour,
                coverage: None,
            },
            Some(Open {
                state,
                covered: open_covered,
                settled,
                cached_partials,
            }),
            &partial_sizes,
            &source_sizes,
            open_partials.as_deref_mut(),
            cached_partials,
            None,
            None,
            false,
            None,
            None,
        )?;
        let build_pending = matches!(step, Step::Pending);
        let open_capped_after = open_capped
            || open_best_partial_key.as_deref().is_some_and(|key| {
                state
                    .open_capped
                    .get(&hour)
                    .is_some_and(|capped| capped == key)
            });
        let can_build_sub = (is_small || open_capped_after)
            && (!build_pending
                || (self.report.stopped.is_none()
                    && !self.stop()
                    && !self.memory_stop()
                    && self.publication.is_none()
                    && self.room(6)));
        let step = if can_build_sub {
            if let Some(all_windows) = sub_windows_snapshot {
                let retain = A::supports_tree_fold().then_some(SubRetain {
                    open_partials,
                    hour_retained_partials: &hour_retained_partials,
                });
                let sub_step = self.maybe_build_sub_bundle::<A>(
                    state,
                    hour,
                    &sub_folder_base,
                    &all_windows,
                    &source_sizes,
                    Some(settled),
                    prefetched_sub_partials.as_ref(),
                    retain,
                )?;
                if build_pending {
                    Step::Pending
                } else {
                    sub_step
                }
            } else {
                step
            }
        } else {
            step
        };
        if let (Step::Done, Some(check), Some(keys)) = (&step, check, window_keys) {
            if let Some(marker) = check.marker.clone() {
                let open_covered_after = open_bundle_covered(state, hour, keys.len());
                let mut sorted: Vec<&str> = keys.iter().map(String::as_str).collect();
                sorted.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
                let open_settle_at =
                    next_open_settle_at(&sorted, open_covered_after, self.open_bundle_min());
                let sub_settle_at = is_small
                    .then(|| next_sub_settle_at(&sorted, hour, settled))
                    .flatten();
                let next_settle_at = match (open_settle_at, sub_settle_at) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
                let entry = OpenCheck {
                    marker,
                    next_settle_at,
                };
                check.checks.insert(hour, entry.clone());
                check.pending_cache.push((hour, entry));
            }
        }
        Ok(step)
    }

    /// Brings day `day`'s bundle up to date with its hour bundles.
    fn day<A: Fold>(
        &mut self,
        state: &mut State,
        day: i64,
        mut day_partials: Option<&mut BTreeMap<i64, Vec<CachedPartial>>>,
    ) -> Result<Step, String> {
        let mut sources: Vec<String> = state
            .hours
            .range(day..day + DAY_S)
            .map(|(_, key)| key.clone())
            .collect();
        let mut committed_hours = BTreeMap::new();
        let mut hour_window_counts = BTreeMap::new();
        let mut source_sizes = BTreeMap::new();
        if self.catalog.version == crate::ingest::catalog::VERSION {
            sources.clear();
            for (hour, reference) in self.catalog.hour_bundles.range(day..day + DAY_S) {
                if state
                    .catalog_hours
                    .get(hour)
                    .is_none_or(|(saved, _)| saved != reference)
                {
                    let file_key = if let Some(cached) =
                        state.files.get(&reference.key).filter(|k| !k.is_empty())
                    {
                        cached.clone()
                    } else {
                        if !self.room(3) || !crate::ingest::catalog::bundles::admitted(self.store) {
                            return Ok(Step::Pending);
                        }
                        let coverage = crate::ingest::catalog::bundles::load_reserving(
                            self.store,
                            reference,
                            self.reserve,
                        )?;
                        source_sizes.insert(coverage.file.key.clone(), coverage.file.bytes);
                        state
                            .files
                            .insert(reference.key.clone(), coverage.file.key.clone());
                        coverage.file.key
                    };
                    state
                        .catalog_hours
                        .insert(*hour, (reference.clone(), file_key));
                }
                let file_key = &state.catalog_hours[hour].1;
                if let Some(parsed) =
                    parse_name(file_key).filter(|n| n.kind == NameKind::Hour && n.count > 0)
                {
                    hour_window_counts.insert(*hour, parsed.count as u64);
                }
                sources.push(file_key.clone());
                committed_hours.insert(*hour, reference.clone());
            }
        }
        let had = state.days.get(&day).cloned();
        if sources.is_empty() {
            self.retire(state, had, None);
            state.days.remove(&day);
            state.day_capped.remove(&day);
            if let Some(map) = day_partials.as_deref_mut() {
                map.remove(&day);
            }
            return Ok(Step::Done);
        }
        let key = day_bundle_key(&self.bundles, day, &sources);
        if had.as_deref() == Some(key.as_str()) {
            state.day_capped.remove(&day);
            if self.catalog.version == crate::ingest::catalog::VERSION
                && !hour_window_counts.is_empty()
            {
                if let Some(reference) = self.catalog.day_bundles.get(&day).cloned() {
                    if state.day_counts_checked.get(&day).map(String::as_str)
                        != Some(reference.key.as_str())
                    {
                        if self.vcpu() >= DAY_VCPU_STOP_MS
                            || !self.room(3)
                            || !crate::ingest::catalog::bundles::admitted(self.store)
                        {
                            return Ok(Step::Pending);
                        }
                        let existing = self.load_coverage_cached(&reference)?;
                        let same_file = existing.file.key == key
                            || canonical_matches_logical(&self.bundles, &existing.file.key, &key);
                        if same_file && existing.start == day && existing.end == day + DAY_S {
                            if existing.hour_window_counts != hour_window_counts {
                                self.publication =
                                    Some(crate::ingest::catalog::bundles::Coverage {
                                        file: existing.file,
                                        start: day,
                                        end: day + DAY_S,
                                        windows: BTreeSet::new(),
                                        hours: committed_hours,
                                        hour_window_counts,
                                        built_generation: self.catalog.generation,
                                        summary_index: existing.summary_index,
                                    });
                                if let Some(map) = day_partials.as_deref_mut() {
                                    map.remove(&day);
                                }
                                return Ok(Step::Pending);
                            }
                            state.day_counts_checked.insert(day, reference.key);
                        }
                    }
                }
            }
            if let Some(map) = day_partials.as_deref_mut() {
                map.remove(&day);
            }
            return Ok(Step::Done);
        }
        let folder = format!("{}{}", self.bundles, day_dir(day));
        let cap_key = day_cap_key(&key, &A::layout());
        if state.day_capped.get(&day).map(String::as_str) == Some(cap_key.as_str()) {
            state.partial_stalls.remove(&folder);
            state.tree_forced.remove(&folder);
            if let Some(map) = day_partials.as_deref_mut() {
                map.remove(&day);
            }
            return Ok(Step::Done);
        }
        if self.vcpu() >= DAY_VCPU_STOP_MS {
            let vcpu = self.vcpu();
            self.report.stopped.get_or_insert("vcpu");
            self.report.stop_detail.get_or_insert_with(|| {
                format!("day:pre_list:vcpu={vcpu}:sources={}", sources.len())
            });
            self.report.more_pending = true;
            return Ok(Step::Pending);
        }
        let (partials, partial_sizes, cached_partials_hit) =
            if self.catalog.version == crate::ingest::catalog::VERSION {
                if let Some(cached) = day_partials
                    .as_deref()
                    .and_then(|map| map.get(&day))
                    .filter(|entries| entries.iter().all(|entry| entry.size.is_some()))
                {
                    if !self.room(3) {
                        self.report.stopped.get_or_insert("call_budget");
                        self.report.more_pending = true;
                        return Ok(Step::Pending);
                    }
                    let mut keys = Vec::with_capacity(cached.len());
                    let mut sizes = BTreeMap::new();
                    for entry in cached {
                        if let Some(size) = entry.size {
                            sizes.insert(entry.key.clone(), size);
                        }
                        keys.push(entry.key.clone());
                    }
                    (keys, sizes, true)
                } else {
                    // LIST (1) plus build_with_sizes' minimum read/fold budget (3).
                    if !self.room(4) {
                        self.report.stopped.get_or_insert("call_budget");
                        self.report.more_pending = true;
                        return Ok(Step::Pending);
                    }
                    let Some(listed) = self.list_all(&format!("{folder}partial="), None)? else {
                        return Ok(Step::Pending);
                    };
                    let mut partials = Vec::new();
                    let mut partial_sizes = BTreeMap::new();
                    let mut entries = Vec::new();
                    for o in listed {
                        if file_name(&o.key).starts_with("partial=") {
                            partial_sizes.insert(o.key.clone(), o.size);
                            entries.push(CachedPartial::new(o.key.clone(), o.size));
                            partials.push(o.key);
                        }
                    }
                    if let Some(map) = day_partials.as_deref_mut() {
                        map.insert(day, entries);
                    }
                    (partials, partial_sizes, false)
                }
            } else {
                // LIST (1) plus build_with_sizes' minimum read/fold budget (3).
                if !self.room(4) {
                    self.report.stopped.get_or_insert("call_budget");
                    self.report.more_pending = true;
                    return Ok(Step::Pending);
                }
                let Some(listed) = self.list_all(&format!("{folder}partial="), None)? else {
                    return Ok(Step::Pending);
                };
                let (mut partials, mut partial_sizes) = (Vec::new(), BTreeMap::new());
                for o in listed {
                    if file_name(&o.key).starts_with("partial=") {
                        partial_sizes.insert(o.key.clone(), o.size);
                        partials.push(o.key);
                    }
                }
                (partials, partial_sizes, false)
            };
        let step = match self.build_with_sizes_inner::<A>(
            Job {
                sources,
                partials,
                final_key: Some(&key),
                folder: folder.clone(),
                start: day,
                unit: Unit::Day,
                coverage: (self.catalog.version == crate::ingest::catalog::VERSION).then(|| {
                    crate::ingest::catalog::bundles::Coverage {
                        file: Default::default(),
                        start: day,
                        end: day + DAY_S,
                        windows: BTreeSet::new(),
                        hours: committed_hours,
                        hour_window_counts,
                        built_generation: self.catalog.generation,
                        summary_index: None,
                    }
                }),
            },
            None,
            &partial_sizes,
            &source_sizes,
            day_partials.as_deref_mut(),
            cached_partials_hit,
            None,
            Some(StallState {
                partial_stalls: &mut state.partial_stalls,
                tree_forced: &mut state.tree_forced,
                day_capped: Some(&mut state.day_capped),
            }),
            false,
            None,
            None,
        ) {
            Ok(step) => step,
            Err(err) => {
                if let Some(map) = day_partials.as_deref_mut() {
                    map.remove(&day);
                }
                return Err(err);
            }
        };
        if let Step::Done = step {
            if let Some(map) = day_partials {
                map.remove(&day);
            }
            if state.day_capped.get(&day).map(String::as_str) == Some(cap_key.as_str()) {
                state.partial_stalls.remove(&folder);
                state.tree_forced.remove(&folder);
                return Ok(Step::Done);
            }
            state.day_capped.remove(&day);
            self.retire(state, had, Some(&key));
            state.days.insert(day, key);
            self.report.days += 1;
            if self.publication.is_some() {
                return Ok(Step::Pending);
            }
        }
        Ok(step)
    }

    fn load_coverage_cached(
        &self,
        reference: &crate::ingest::catalog::Reference,
    ) -> Result<crate::ingest::catalog::bundles::Coverage, String> {
        if let Some(bytes) =
            crate::ingest::catalog::discovery::load_cached_coverage(self.store, &reference.key)
        {
            if let Ok(coverage) = crate::ingest::catalog::bundles::parse(&bytes) {
                return Ok(coverage);
            }
        }
        crate::ingest::catalog::bundles::load_reserving(self.store, reference, self.reserve)
    }

    fn day_counts_from_hours(
        &self,
        state: &mut State,
        hours: &BTreeMap<i64, crate::ingest::catalog::Reference>,
    ) -> Result<DayCountsLookup, String> {
        let mut sources = Vec::with_capacity(hours.len());
        let mut counts = BTreeMap::new();
        for (hour, hour_ref) in hours {
            let file_key = if let Some((_, cached)) = state
                .catalog_hours
                .get(hour)
                .filter(|(saved, k)| saved == hour_ref && !k.is_empty())
            {
                cached.clone()
            } else if let Some(cached) = state.files.get(&hour_ref.key).filter(|k| !k.is_empty()) {
                cached.clone()
            } else {
                if self.vcpu() >= DAY_VCPU_STOP_MS
                    || !self.room(3)
                    || !crate::ingest::catalog::bundles::admitted(self.store)
                {
                    return Ok(DayCountsLookup::Pending);
                }
                match self.load_coverage_cached(hour_ref) {
                    Ok(coverage) => {
                        state
                            .files
                            .insert(hour_ref.key.clone(), coverage.file.key.clone());
                        coverage.file.key
                    }
                    Err(error) if error == "catalog_object_not_visible" => {
                        return Ok(DayCountsLookup::Missing);
                    }
                    Err(error) => return Err(error),
                }
            };
            if let Some(parsed) =
                parse_name(&file_key).filter(|n| n.kind == NameKind::Hour && n.count > 0)
            {
                counts.insert(*hour, parsed.count as u64);
            }
            sources.push(file_key);
        }
        Ok(DayCountsLookup::Ready { sources, counts })
    }

    fn has_unchecked_day_bundle(&self, state: &State, day_cutoff: i64) -> bool {
        self.catalog.day_bundles.iter().any(|(day, reference)| {
            *day >= day_cutoff
                && state.day_counts_checked.get(day).map(String::as_str)
                    != Some(reference.key.as_str())
        })
    }

    fn backfill_day_counts(&mut self, state: &mut State, day_cutoff: i64) -> Result<Step, String> {
        let candidates: Vec<(i64, crate::ingest::catalog::Reference)> = self
            .catalog
            .day_bundles
            .iter()
            .rev()
            .filter(|(day, reference)| {
                **day >= day_cutoff
                    && state.day_counts_checked.get(*day).map(String::as_str)
                        != Some(reference.key.as_str())
            })
            .take(MAX_DAY_BACKFILL_CHECKS_PER_PASS)
            .map(|(day, reference)| (*day, reference.clone()))
            .collect();
        for (day, reference) in candidates {
            if self.vcpu() >= DAY_VCPU_STOP_MS
                || !self.room(3)
                || !crate::ingest::catalog::bundles::admitted(self.store)
            {
                return Ok(Step::Pending);
            }
            let existing = match self.load_coverage_cached(&reference) {
                Ok(coverage) => coverage,
                Err(error) if error == "catalog_object_not_visible" => {
                    state.day_counts_checked.insert(day, reference.key);
                    continue;
                }
                Err(error) => return Err(error),
            };
            if existing.start != day
                || existing.end != day + DAY_S
                || existing.hours.is_empty()
                || existing.hours.keys().any(|hour| *hour < day_cutoff)
            {
                state.day_counts_checked.insert(day, reference.key);
                continue;
            }
            let (sources, hour_window_counts) =
                match self.day_counts_from_hours(state, &existing.hours)? {
                    DayCountsLookup::Ready { sources, counts } => (sources, counts),
                    DayCountsLookup::Pending => return Ok(Step::Pending),
                    DayCountsLookup::Missing => {
                        state.day_counts_checked.insert(day, reference.key);
                        continue;
                    }
                };
            let key = day_bundle_key(&self.bundles, day, &sources);
            let same_file = existing.file.key == key
                || canonical_matches_logical(&self.bundles, &existing.file.key, &key);
            if same_file
                && !hour_window_counts.is_empty()
                && existing.hour_window_counts != hour_window_counts
            {
                self.publication = Some(crate::ingest::catalog::bundles::Coverage {
                    file: existing.file,
                    start: day,
                    end: day + DAY_S,
                    windows: BTreeSet::new(),
                    hours: existing.hours,
                    hour_window_counts,
                    built_generation: self.catalog.generation,
                    summary_index: existing.summary_index,
                });
                return Ok(Step::Pending);
            }
            state.day_counts_checked.insert(day, reference.key);
        }
        Ok(Step::Done)
    }

    /// Deletes replaced bundles whose grace has passed.
    fn delete_retired(&mut self, state: &mut State) {
        let mut due: Vec<String> = state
            .retire
            .iter()
            .filter(|(key, at)| **at <= self.now && key.starts_with(&self.bundles))
            .map(|(key, _)| key.clone())
            .collect();
        // A catalog bundle goes only once this execution proved the catalog no longer lists it;
        // one the catalog retired itself is the catalog's to delete after its grace.
        let catalog = &self.catalog;
        let referenced = self.referenced.as_ref();
        due.retain(|key| {
            if !self.cataloged(key) {
                return true;
            }
            if catalog.bundle_retired.contains_key(key)
                || referenced.is_some_and(|r| r.contains(key))
            {
                state.retire.remove(key);
                state.retire_sizes.remove(key);
            }
            referenced.is_some_and(|r| !r.contains(key))
                && !catalog.bundle_retired.contains_key(key)
        });
        if due.is_empty() {
            return;
        }
        // The delete, then the state write that records it.
        if !self.room(2) {
            self.report.more_pending = true;
            return;
        }
        if let Some(usage) = self.store.runtime.usage_agg() {
            usage.note_sizes(due.iter().filter_map(|key| {
                state
                    .retire_sizes
                    .get(key)
                    .copied()
                    .map(|sz| (key.as_str(), sz))
            }));
        }
        match self.store.delete_objects(&due) {
            Ok(result) => {
                self.report.deleted += result.deleted.len() as u64;
                for key in result.deleted {
                    state.retire.remove(&key);
                    state.retire_sizes.remove(&key);
                }
            }
            Err(error) => self.report.errors.push(error),
        }
    }
}

/// Bundles closed hours (forward from the last one done), then closed days, then every
/// `REVISIT_INTERVAL_S` re-lists the last `REVISIT_S` of bundled hours and rebuilds any with late
/// or removed windows (and their days), and finally deletes replaced bundles past their grace.
/// `reserve` calls stay free for the caller; it must be at least 1, which the state write uses.
pub fn summary_bundle<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
) -> Result<BundleReport, String> {
    let mut watermark = None;
    request_bundle(
        store,
        cdn_key,
        reserve,
        None,
        false,
        &mut watermark,
        DatasetPass::default(),
    )
}

fn request_bundle<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    record: Option<Option<crate::admin::Record>>,
    lead: bool,
    watermark: &mut Option<Option<crate::admin::Record>>,
    pass: DatasetPass<'_>,
) -> Result<BundleReport, String> {
    let scope = scope(store.service);
    run::<R, Acc>(
        store,
        cdn_key,
        reserve,
        record,
        lead,
        watermark,
        Spec {
            dataset: TABLE,
            windows: summary::summary_prefix(&scope, TABLE),
            bundles: bundle_prefix(&scope, TABLE),
            marker: "summary=",
            state_key: STATE_KEY,
            catalog: true,
            caller: "cron:summary_bundle",
            pass,
        },
    )
}

/// [`summary_bundle`] for the CMCD window summaries ([`cmcd_summary`]): hour, open-hour and day
/// bundles under `summary_bundle/cmcd_summary/`, built from the `window=` files of
/// `{table}/cmcd_summary/` by the same schedule, limits and name-based coverage proofs. CMCD
/// files are outside the catalog, so readers prove coverage from LIST alone.
pub fn cmcd_summary_bundle<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
) -> Result<BundleReport, String> {
    let mut watermark = None;
    cmcd_bundle(
        store,
        cdn_key,
        reserve,
        None,
        false,
        &mut watermark,
        DatasetPass::default(),
    )
}

fn cmcd_bundle<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    record: Option<Option<crate::admin::Record>>,
    lead: bool,
    watermark: &mut Option<Option<crate::admin::Record>>,
    pass: DatasetPass<'_>,
) -> Result<BundleReport, String> {
    // Its windows are listed from the bucket rather than a reset catalog head, so a bundle written
    // before Delete Data cleanup finishes could fold pre-reset windows and outlive the reset.
    if store.service.data_reset.is_some() {
        return Ok(BundleReport::default());
    }
    let scope = scope(store.service);
    run::<R, cmcd_summary::BundleAcc>(
        store,
        cdn_key,
        reserve,
        record,
        lead,
        watermark,
        Spec {
            dataset: CMCD_TABLE,
            windows: cmcd_summary::cmcd_summary_prefix(&scope, TABLE),
            bundles: bundle_prefix(&scope, CMCD_TABLE),
            marker: "window=",
            state_key: CMCD_STATE_KEY,
            catalog: false,
            caller: "cron:summary_bundle",
            pass,
        },
    )
}

/// [`summary_bundle`] for the RUM window summaries ([`rum_summary`]): hour, open-hour and day
/// bundles under `summary_bundle/rum/`, built from the `summary=` files of `processed/rum/summary/`
/// by the same schedule, limits and name-based coverage proofs. RUM files are outside the catalog,
/// so readers prove coverage from LIST alone.
pub fn rum_summary_bundle<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
) -> Result<BundleReport, String> {
    let mut watermark = None;
    rum_bundle(
        store,
        cdn_key,
        reserve,
        None,
        false,
        &mut watermark,
        DatasetPass::default(),
    )
}

fn rum_bundle<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    record: Option<Option<crate::admin::Record>>,
    lead: bool,
    watermark: &mut Option<Option<crate::admin::Record>>,
    pass: DatasetPass<'_>,
) -> Result<BundleReport, String> {
    if store.service.data_reset.is_some() {
        return Ok(BundleReport::default());
    }
    let scope = scope(store.service);
    run::<R, rum_summary::BundleAcc>(
        store,
        cdn_key,
        reserve,
        record,
        lead,
        watermark,
        Spec {
            dataset: RUM_TABLE,
            windows: rum_summary::prefix(&scope),
            bundles: bundle_prefix(&scope, RUM_TABLE),
            marker: "summary=",
            state_key: RUM_STATE_KEY,
            catalog: false,
            caller: "cron:summary_bundle",
            pass,
        },
    )
}

/// One execution's request, CMCD and RUM bundling, each `Err` on failure and `None` when it did
/// not get a turn.
#[derive(Debug, Default)]
pub struct DatasetReports {
    pub request: Option<Result<BundleReport, String>>,
    pub cmcd: Option<Result<BundleReport, String>>,
    pub rum: Option<Result<BundleReport, String>>,
    pub cmcd_first: bool,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct WorkerBundleReport {
    pub hours: u32,
    pub days: u32,
    pub partials: u32,
    pub sources: u64,
    pub rows: u64,
    pub bytes_written: u64,
    pub deleted: u64,
    pub discarded: u32,
    #[serde(default)]
    pub inventory_blocks: u32,
    pub more_pending: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default)]
    pub fold_ms: u64,
    #[serde(default)]
    pub write_ms: u64,
    pub backend_calls: u32,
    #[serde(default)]
    pub cas_conflicts: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,
}

impl From<BundleReport> for WorkerBundleReport {
    fn from(r: BundleReport) -> Self {
        Self {
            hours: r.hours,
            days: r.days,
            partials: r.partials,
            sources: r.sources,
            rows: r.rows,
            bytes_written: r.bytes_written,
            deleted: r.deleted,
            discarded: r.discarded,
            inventory_blocks: r.inventory_blocks,
            more_pending: r.more_pending,
            stopped: r.stopped.map(str::to_owned),
            stop_detail: r.stop_detail,
            unit: r.unit.map(str::to_owned),
            fold_ms: r.fold_ms,
            write_ms: r.write_ms,
            backend_calls: r.backend_calls,
            cas_conflicts: r.cas_conflicts,
            errors: r.errors,
        }
    }
}

/// In-memory caches carried across chained passes of a single `bundle_stage` invocation without
/// triggering `STATE_KEY` writes.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PassCache {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub open_checks: BTreeMap<String, BTreeMap<i64, OpenCheck>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub open_partials: BTreeMap<String, BTreeMap<i64, Vec<CachedPartial>>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub day_partials: BTreeMap<String, BTreeMap<i64, Vec<CachedPartial>>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub closed_present: BTreeMap<String, BTreeMap<i64, BTreeSet<i64>>>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub idle_datasets: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub attempted_datasets: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub last_led: BTreeMap<String, i64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub last_pending: BTreeMap<String, bool>,
}

impl PassCache {
    pub fn record_idle(&mut self, reports: &DatasetReports) {
        if matches!(
            reports.request.as_ref(),
            Some(Ok(r)) if !r.more_pending && r.stopped.is_none() && r.errors.is_empty()
        ) {
            self.idle_datasets.insert(TABLE.to_owned());
        }
        if matches!(
            reports.cmcd.as_ref(),
            Some(Ok(r)) if !r.more_pending && r.stopped.is_none() && r.errors.is_empty()
        ) {
            self.idle_datasets.insert(CMCD_TABLE.to_owned());
        }
        if matches!(
            reports.rum.as_ref(),
            Some(Ok(r)) if !r.more_pending && r.stopped.is_none() && r.errors.is_empty()
        ) {
            self.idle_datasets.insert(RUM_TABLE.to_owned());
        }
    }

    pub fn record_worker_idle(&mut self, reports: &WorkerDatasetReports) {
        if matches!(
            reports.request.as_ref(),
            Some(Ok(r)) if !r.more_pending && r.stopped.is_none() && r.errors.is_empty()
        ) {
            self.idle_datasets.insert(TABLE.to_owned());
        }
        if matches!(
            reports.cmcd.as_ref(),
            Some(Ok(r)) if !r.more_pending && r.stopped.is_none() && r.errors.is_empty()
        ) {
            self.idle_datasets.insert(CMCD_TABLE.to_owned());
        }
        if matches!(
            reports.rum.as_ref(),
            Some(Ok(r)) if !r.more_pending && r.stopped.is_none() && r.errors.is_empty()
        ) {
            self.idle_datasets.insert(RUM_TABLE.to_owned());
        }
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct WorkerDatasetReports {
    pub request: Option<Result<WorkerBundleReport, String>>,
    pub cmcd: Option<Result<WorkerBundleReport, String>>,
    pub rum: Option<Result<WorkerBundleReport, String>>,
    pub cmcd_first: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub open_checks: BTreeMap<String, BTreeMap<i64, OpenCheck>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub open_partials: BTreeMap<String, BTreeMap<i64, Vec<CachedPartial>>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub day_partials: BTreeMap<String, BTreeMap<i64, Vec<CachedPartial>>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub closed_present: BTreeMap<String, BTreeMap<i64, BTreeSet<i64>>>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub attempted_datasets: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub last_led: BTreeMap<String, i64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub last_pending: BTreeMap<String, bool>,
}

impl From<DatasetReports> for WorkerDatasetReports {
    fn from(r: DatasetReports) -> Self {
        Self {
            request: r.request.map(|res| res.map(WorkerBundleReport::from)),
            cmcd: r.cmcd.map(|res| res.map(WorkerBundleReport::from)),
            rum: r.rum.map(|res| res.map(WorkerBundleReport::from)),
            cmcd_first: r.cmcd_first,
            open_checks: BTreeMap::new(),
            open_partials: BTreeMap::new(),
            day_partials: BTreeMap::new(),
            closed_present: BTreeMap::new(),
            attempted_datasets: BTreeSet::new(),
            last_led: BTreeMap::new(),
            last_pending: BTreeMap::new(),
        }
    }
}

pub(in crate::ingest) fn handle_authorized_worker<R: Runtime>(
    runtime: &R,
    request: &crate::http::Request,
    started: std::time::Instant,
) -> crate::http::Response {
    let calls_at_start = runtime.admin_remaining_calls();
    let response = |mut value: serde_json::Value| {
        value["calls"] = calls_at_start
            .saturating_sub(runtime.admin_remaining_calls())
            .into();
        value["duration_ms"] = (started.elapsed().as_millis() as u64).into();
        value["heap_mib"] = runtime.heap_mib().into();
        if let Some(usage) = runtime.usage_agg() {
            value["usage"] = usage
                .drain_rows(&crate::auth::settings::UsageLogging::default())
                .into();
        }
        let metrics = crate::telemetry::execution::ExecutionMetrics::snapshot(runtime, started);
        value["vcpu_ms"] = metrics.vcpu_ms.into();
        value["execution_metrics"] = serde_json::json!(metrics);
        crate::http::Response::json(200, &value)
    };
    let body: serde_json::Value = match request.json() {
        Ok(body) => body,
        Err(_) => return crate::http::Response::new(400, "Invalid request").private(),
    };
    let service: crate::admin::Service = match Deserialize::deserialize(&body["service"]) {
        Ok(service) => service,
        Err(_) => return crate::http::Response::new(400, "Invalid service").private(),
    };
    if !crate::ingest::retention::safe_scope(&crate::ingest::scope(&service))
        || !crate::admin::valid_bucket(&service.fos_bucket)
        || !crate::catalog::is_valid_fos_region(service.fos_region.as_str())
    {
        return crate::http::Response::new(400, "Invalid service").private();
    }
    let Some((access_key, secret_key)) = crate::admin::fos_credentials(runtime, &service) else {
        return response(serde_json::json!({"status":"error","error":"credentials_unavailable"}));
    };
    let cdn_key = match runtime.secret("cdn_key") {
        Ok(Some(key)) if !key.is_empty() => key,
        _ => return response(serde_json::json!({"status":"error","error":"cdn_key_unavailable"})),
    };
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("worker:summary_bundle");
    }
    let pass_started = body["wall_ms"].as_u64().map_or(started, |ms| {
        let wall = std::time::Duration::from_millis(ms).min(WALL_STOP);
        started.checked_sub(WALL_STOP - wall).unwrap_or(started)
    });
    let mut pass_cache = PassCache {
        open_checks: match body.get("open_checks") {
            Some(v) if !v.is_null() => match Deserialize::deserialize(v) {
                Ok(checks) => checks,
                Err(_) => return crate::http::Response::new(400, "Invalid open_checks").private(),
            },
            _ => BTreeMap::new(),
        },
        open_partials: match body.get("open_partials") {
            Some(v) if !v.is_null() => match Deserialize::deserialize(v) {
                Ok(partials) => partials,
                Err(_) => {
                    return crate::http::Response::new(400, "Invalid open_partials").private()
                }
            },
            _ => BTreeMap::new(),
        },
        day_partials: match body.get("day_partials") {
            Some(v) if !v.is_null() => match Deserialize::deserialize(v) {
                Ok(partials) => partials,
                Err(_) => return crate::http::Response::new(400, "Invalid day_partials").private(),
            },
            _ => BTreeMap::new(),
        },
        closed_present: match body.get("closed_present") {
            Some(v) if !v.is_null() => match Deserialize::deserialize(v) {
                Ok(closed) => closed,
                Err(_) => {
                    return crate::http::Response::new(400, "Invalid closed_present").private()
                }
            },
            _ => BTreeMap::new(),
        },
        idle_datasets: match body.get("idle_datasets") {
            Some(v) if !v.is_null() => match Deserialize::deserialize(v) {
                Ok(idle) => idle,
                Err(_) => {
                    return crate::http::Response::new(400, "Invalid idle_datasets").private()
                }
            },
            _ => BTreeSet::new(),
        },
        attempted_datasets: match body.get("attempted_datasets") {
            Some(v) if !v.is_null() => match Deserialize::deserialize(v) {
                Ok(attempted) => attempted,
                Err(_) => {
                    return crate::http::Response::new(400, "Invalid attempted_datasets").private()
                }
            },
            _ => BTreeSet::new(),
        },
        last_led: match body.get("last_led") {
            Some(v) if !v.is_null() => match Deserialize::deserialize(v) {
                Ok(led) => led,
                Err(_) => return crate::http::Response::new(400, "Invalid last_led").private(),
            },
            _ => BTreeMap::new(),
        },
        last_pending: match body.get("last_pending") {
            Some(v) if !v.is_null() => match Deserialize::deserialize(v) {
                Ok(pending) => pending,
                Err(_) => return crate::http::Response::new(400, "Invalid last_pending").private(),
            },
            _ => BTreeMap::new(),
        },
    };
    let store = Store {
        runtime,
        service: &service,
        access_key,
        secret_key,
        started: pass_started,
        vcpu_start: 0,
    };
    match bundle_datasets_with_pass_cache(&store, &cdn_key, WORKER_CALL_RESERVE, 6, &mut pass_cache)
    {
        Ok(reports) => {
            let mut worker_reports = WorkerDatasetReports::from(reports);
            worker_reports.open_checks = pass_cache.open_checks;
            worker_reports.open_partials = pass_cache.open_partials;
            worker_reports.day_partials = pass_cache.day_partials;
            worker_reports.closed_present = pass_cache.closed_present;
            worker_reports.attempted_datasets = pass_cache.attempted_datasets;
            worker_reports.last_led = pass_cache.last_led;
            worker_reports.last_pending = pass_cache.last_pending;
            response(serde_json::json!({
                "status": "ok",
                "reports": worker_reports,
            }))
        }
        Err(error) => response(serde_json::json!({"status":"error","error":error})),
    }
}

fn report_active(report: &Result<BundleReport, String>) -> bool {
    report
        .as_ref()
        .is_ok_and(|r| r.more_pending || r.hours + r.days + r.partials > 0 || r.deleted > 0)
}

struct Sha256Writer(Sha256);

impl std::io::Write for Sha256Writer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.update(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(super) fn state_sha256(state: &State) -> Result<[u8; 32], String> {
    let mut hasher = Sha256Writer(Sha256::new());
    serde_json::to_writer(&mut hasher, state).map_err(|_| "bundle_state_encode".to_string())?;
    Ok(hasher.0.finalize().into())
}

fn bump_led<R: Runtime>(
    runtime: &R,
    key: &str,
    gen_id: Option<&str>,
    mut state: State,
    now: i64,
) -> Result<bool, String> {
    let Some(gen_id) = gen_id else {
        return Ok(true);
    };
    if state.led == now {
        return Ok(true);
    }
    state.led = now;
    let value = serde_json::to_value(&state).map_err(|_| "bundle_state_encode")?;
    runtime.admin_cas(key, Some(gen_id), &value)
}

/// Bundles all datasets in one execution. The one that led less recently goes first with the
/// whole vCPU and call allowance; the others follow only while the prior stopped short of the
/// limits and `min_calls` remain. A backlog in any dataset therefore alternates with the others
/// instead of holding them back until it clears.
pub fn bundle_datasets<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    min_calls: u32,
) -> Result<DatasetReports, String> {
    bundle_datasets_inner(store, cdn_key, reserve, min_calls, None)
}

/// [`bundle_datasets`] with in-memory non-catalog open-hour check state carried across passes.
pub fn bundle_datasets_with_checks<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    min_calls: u32,
    open_checks: &mut BTreeMap<String, BTreeMap<i64, OpenCheck>>,
) -> Result<DatasetReports, String> {
    let mut cache = PassCache {
        open_checks: std::mem::take(open_checks),
        ..PassCache::default()
    };
    let res = bundle_datasets_inner(store, cdn_key, reserve, min_calls, Some(&mut cache));
    *open_checks = cache.open_checks;
    res
}

/// [`bundle_datasets`] with in-memory caches carried across chained passes of one `bundle_stage`.
pub fn bundle_datasets_with_pass_cache<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    min_calls: u32,
    pass_cache: &mut PassCache,
) -> Result<DatasetReports, String> {
    bundle_datasets_inner(store, cdn_key, reserve, min_calls, Some(pass_cache))
}

fn bundle_datasets_inner<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    min_calls: u32,
    mut pass_cache: Option<&mut PassCache>,
) -> Result<DatasetReports, String> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Kind {
        Request,
        Cmcd,
        Rum,
    }
    let runtime = store.runtime;
    // A reset service skips non-catalog bundling (see `cmcd_bundle` / `rum_bundle`), and
    // disabled optional datasets are never read.
    let reset = store.service.data_reset.is_some();
    let cmcd_configured = !reset && store.service.cmcd_active();
    let rum_configured = !reset && store.service.rum.enabled;
    if let Some(cache) = pass_cache.as_deref_mut() {
        if !cmcd_configured {
            cache.open_checks.remove(CMCD_TABLE);
            cache.open_partials.remove(CMCD_TABLE);
            cache.day_partials.remove(CMCD_TABLE);
            cache.closed_present.remove(CMCD_TABLE);
            cache.idle_datasets.remove(CMCD_TABLE);
            cache.attempted_datasets.remove(CMCD_TABLE);
            cache.last_led.remove(CMCD_TABLE);
            cache.last_pending.remove(CMCD_TABLE);
        }
        if !rum_configured {
            cache.open_checks.remove(RUM_TABLE);
            cache.open_partials.remove(RUM_TABLE);
            cache.day_partials.remove(RUM_TABLE);
            cache.closed_present.remove(RUM_TABLE);
            cache.idle_datasets.remove(RUM_TABLE);
            cache.attempted_datasets.remove(RUM_TABLE);
            cache.last_led.remove(RUM_TABLE);
            cache.last_pending.remove(RUM_TABLE);
        }
    }
    let request_enabled = !pass_cache
        .as_deref()
        .is_some_and(|c| c.idle_datasets.contains(TABLE));
    let cmcd_enabled = cmcd_configured
        && !pass_cache
            .as_deref()
            .is_some_and(|c| c.idle_datasets.contains(CMCD_TABLE));
    let rum_enabled = rum_configured
        && !pass_cache
            .as_deref()
            .is_some_and(|c| c.idle_datasets.contains(RUM_TABLE));
    if !request_enabled && !cmcd_enabled && !rum_enabled {
        return Ok(DatasetReports::default());
    }
    // Without an ingest watermark there are no closed or settled windows to bundle (and catalog
    // publication requires an active watermark), so skip state reads on fresh/idle installs.
    let skip_watermark = !request_enabled
        && !cmcd_enabled
        && pass_cache
            .as_deref()
            .is_some_and(|c| c.last_led.contains_key(RUM_TABLE));
    let mut watermark: Option<Option<crate::admin::Record>> = if skip_watermark {
        None
    } else {
        let initial_watermark = runtime.admin_get(WATERMARK_KEY)?;
        if initial_watermark.is_none() {
            return Ok(DatasetReports::default());
        }
        Some(initial_watermark)
    };
    let has_cached_state = |cache: Option<&PassCache>, name: &str| {
        cache.is_some_and(|c| c.last_led.contains_key(name) && c.last_pending.contains_key(name))
    };
    let mut request_record = if request_enabled && !has_cached_state(pass_cache.as_deref(), TABLE) {
        Some(runtime.admin_get(STATE_KEY)?)
    } else {
        None
    };
    let mut cmcd_record = if cmcd_enabled && !has_cached_state(pass_cache.as_deref(), CMCD_TABLE) {
        Some(runtime.admin_get(CMCD_STATE_KEY)?)
    } else {
        None
    };
    let mut rum_record = if rum_enabled && !has_cached_state(pass_cache.as_deref(), RUM_TABLE) {
        Some(runtime.admin_get(RUM_STATE_KEY)?)
    } else {
        None
    };
    let led = |record: Option<&crate::admin::Record>| {
        record.and_then(|r| r.value["led"].as_i64()).unwrap_or(0)
    };
    if let Some(cache) = pass_cache.as_deref_mut() {
        let enabled_names: Vec<&str> = [
            request_enabled.then_some(TABLE),
            cmcd_enabled.then_some(CMCD_TABLE),
            rum_enabled.then_some(RUM_TABLE),
        ]
        .into_iter()
        .flatten()
        .collect();
        if !enabled_names.is_empty()
            && enabled_names
                .iter()
                .all(|name| cache.attempted_datasets.contains(*name))
        {
            cache.attempted_datasets.clear();
        }
    }
    let order_led = |name: &str, slot: &Option<Option<crate::admin::Record>>| match slot.as_ref() {
        Some(rec) => led(rec.as_ref()),
        None => pass_cache
            .as_deref()
            .and_then(|c| c.last_led.get(name).copied())
            .unwrap_or(0),
    };
    let attempted = |name: &str| {
        pass_cache
            .as_deref()
            .is_some_and(|c| c.attempted_datasets.contains(name))
    };
    let mut order: Vec<(bool, i64, usize, Kind)> = Vec::new();
    if request_enabled {
        order.push((
            attempted(TABLE),
            order_led(TABLE, &request_record),
            0,
            Kind::Request,
        ));
    }
    if cmcd_enabled {
        order.push((
            attempted(CMCD_TABLE),
            order_led(CMCD_TABLE, &cmcd_record),
            1,
            Kind::Cmcd,
        ));
    }
    if rum_enabled {
        order.push((
            attempted(RUM_TABLE),
            order_led(RUM_TABLE, &rum_record),
            2,
            Kind::Rum,
        ));
    }
    order.sort_by_key(|&(att, ts, idx, _)| (att, ts, idx));
    let cmcd_first = order.first().is_some_and(|&(_, _, _, k)| k == Kind::Cmcd);
    let mut out = DatasetReports {
        cmcd_first,
        ..DatasetReports::default()
    };
    let memory_exceeded = || {
        runtime.heap_mib().is_some_and(|m| m >= HEAP_STOP_MIB)
            || runtime
                .linear_memory_high_water_bytes()
                .is_some_and(|b| b >= FINAL_LINEAR_MEMORY_STOP_BYTES)
    };
    let follows = |prev: &Result<BundleReport, String>| {
        prev.as_ref()
            .is_ok_and(|r| r.stopped.is_none() && r.cas_conflicts == 0)
            && runtime.admin_remaining_calls() >= reserve + min_calls
            && runtime.vcpu_ms() < VCPU_STOP_MS / 2
            && !memory_exceeded()
    };
    let mut led_taken = false;
    let mut stopped_with_unvisited = false;
    let mut idle_before_active: Vec<(&'static str, Option<String>, State)> = Vec::new();
    let now_s = runtime.now() as i64;
    let today_s = now_s.div_euclid(DAY_S) * DAY_S;
    let floor_for = |retention_days: i64| {
        let lookback = if retention_days == 0 {
            LOOKBACK_DAYS
        } else {
            retention_days.min(LOOKBACK_DAYS)
        };
        today_s - lookback * DAY_S
    };
    let cmcd_floor = floor_for(i64::from(store.service.log_retention_days));
    let rum_floor = floor_for(i64::from(store.service.rum_retention_days));
    let has_pending_state = |kind: Kind,
                             req: &Option<Option<crate::admin::Record>>,
                             cmcd: &Option<Option<crate::admin::Record>>,
                             rum: &Option<Option<crate::admin::Record>>,
                             cache: Option<&PassCache>|
     -> bool {
        let (enabled, name, slot) = match kind {
            Kind::Request => (request_enabled, TABLE, req),
            Kind::Cmcd => (cmcd_enabled, CMCD_TABLE, cmcd),
            Kind::Rum => (rum_enabled, RUM_TABLE, rum),
        };
        if !enabled {
            return false;
        }
        let Some(maybe_rec) = slot.as_ref() else {
            return cache
                .and_then(|c| c.last_pending.get(name).copied())
                .unwrap_or(true);
        };
        let Some(rec) = maybe_rec.as_ref() else {
            return true;
        };
        let v = &rec.value;
        v.get("next_hour").and_then(|x| x.as_i64()).is_none()
            || v.get("revisited_at")
                .and_then(|x| x.as_i64())
                .is_some_and(|t| now_s - t >= REVISIT_INTERVAL_S)
            || v.get("inventory")
                .and_then(|x| x.get("current"))
                .is_some_and(|x| !x.is_null())
            || v.get("open_inventories")
                .and_then(|x| x.as_object())
                .is_some_and(|m| {
                    m.values()
                        .any(|inv| inv.get("current").is_some_and(|c| !c.is_null()))
                })
            || v.get("publication").is_some_and(|x| !x.is_null())
            || v.get("revisit").is_some_and(|x| !x.is_null())
            || v.get("retire")
                .and_then(|x| x.as_object())
                .is_some_and(|m| m.values().any(|at| at.as_i64().is_some_and(|t| t <= now_s)))
            || v.get("next_hour")
                .and_then(|x| x.as_i64())
                .is_some_and(|h| h + HOUR_S + CLOSE_SLACK_S <= now_s)
            || {
                let nh = v.get("next_hour").and_then(|x| x.as_i64()).unwrap_or(0);
                v.get("dirty")
                    .and_then(|x| x.as_array())
                    .is_some_and(|days| {
                        days.iter()
                            .filter_map(|d| d.as_i64())
                            .any(|d| d + DAY_S <= nh)
                    })
            }
            || (matches!(kind, Kind::Cmcd | Kind::Rum) && {
                let floor = if matches!(kind, Kind::Rum) {
                    rum_floor
                } else {
                    cmcd_floor
                };
                let nh = v
                    .get("next_hour")
                    .and_then(|x| x.as_i64())
                    .unwrap_or(floor)
                    .max(floor);
                let sub_from = (nh - REVISIT_S).max(floor).max(now_s - REVISIT_S);
                let checked: BTreeSet<i64> = v
                    .get("sub_checked_hours")
                    .and_then(|x| x.as_array())
                    .map(|arr| arr.iter().filter_map(|h| h.as_i64()).collect())
                    .unwrap_or_default();
                v.get("hours")
                    .and_then(|x| x.as_object())
                    .is_some_and(|hours| {
                        hours
                            .keys()
                            .filter_map(|k| k.parse::<i64>().ok())
                            .any(|h| h >= sub_from && h < nh && !checked.contains(&h))
                    })
            })
    };
    let mut pending_flags: Vec<bool> = order
        .iter()
        .map(|&(_, _, _, k)| {
            has_pending_state(
                k,
                &request_record,
                &cmcd_record,
                &rum_record,
                pass_cache.as_deref(),
            )
        })
        .collect();
    if let Some(cache) = pass_cache.as_deref_mut() {
        for (idx, &(_, _, _, k)) in order.iter().enumerate() {
            let (name, slot) = match k {
                Kind::Request => (TABLE, &request_record),
                Kind::Cmcd => (CMCD_TABLE, &cmcd_record),
                Kind::Rum => (RUM_TABLE, &rum_record),
            };
            if let Some(rec) = slot.as_ref() {
                cache.last_led.insert(name.to_owned(), led(rec.as_ref()));
                cache
                    .last_pending
                    .insert(name.to_owned(), pending_flags[idx]);
            }
        }
    }
    for (idx, &(_, _, _, kind)) in order.iter().enumerate() {
        let lead = !led_taken;
        let sibling_pending = pending_flags
            .iter()
            .enumerate()
            .any(|(j, &pending)| j != idx && pending);
        let mut idle_state: Option<(Option<String>, State)> = None;
        let mut led_out: Option<i64> = None;
        let (state_key, mut report) = match kind {
            Kind::Request => {
                let rec = request_record.take();
                let mut partials = pass_cache
                    .as_deref_mut()
                    .map(|c| c.open_partials.remove(TABLE).unwrap_or_default());
                let mut day_partials = pass_cache
                    .as_deref_mut()
                    .map(|c| c.day_partials.remove(TABLE).unwrap_or_default());
                let mut closed_present = pass_cache
                    .as_deref_mut()
                    .map(|c| c.closed_present.remove(TABLE).unwrap_or_default());
                let rep = request_bundle(
                    store,
                    cdn_key,
                    reserve,
                    rec,
                    lead,
                    &mut watermark,
                    DatasetPass {
                        idle_out: Some(&mut idle_state),
                        led_out: Some(&mut led_out),
                        open_checks: None,
                        open_partials: partials.as_mut(),
                        day_partials: day_partials.as_mut(),
                        closed_present: closed_present.as_mut(),
                        sibling_pending,
                    },
                );
                if let Some(c) = pass_cache.as_deref_mut() {
                    if let Some(partials) = partials.filter(|m| !m.is_empty()) {
                        c.open_partials.insert(TABLE.to_owned(), partials);
                    }
                    if let Some(day_partials) = day_partials.filter(|m| !m.is_empty()) {
                        c.day_partials.insert(TABLE.to_owned(), day_partials);
                    }
                    if let Some(closed_present) = closed_present.filter(|m| !m.is_empty()) {
                        c.closed_present.insert(TABLE.to_owned(), closed_present);
                    }
                }
                (STATE_KEY, rep)
            }
            Kind::Cmcd => {
                let rec = cmcd_record.take();
                let mut checks = pass_cache
                    .as_deref_mut()
                    .map(|c| c.open_checks.remove(CMCD_TABLE).unwrap_or_default());
                let mut day_partials = pass_cache
                    .as_deref_mut()
                    .map(|c| c.day_partials.remove(CMCD_TABLE).unwrap_or_default());
                let mut closed_present = pass_cache
                    .as_deref_mut()
                    .map(|c| c.closed_present.remove(CMCD_TABLE).unwrap_or_default());
                let rep = cmcd_bundle(
                    store,
                    cdn_key,
                    reserve,
                    rec,
                    lead,
                    &mut watermark,
                    DatasetPass {
                        idle_out: Some(&mut idle_state),
                        led_out: Some(&mut led_out),
                        open_checks: checks.as_mut(),
                        open_partials: None,
                        day_partials: day_partials.as_mut(),
                        closed_present: closed_present.as_mut(),
                        sibling_pending,
                    },
                );
                if let Some(c) = pass_cache.as_deref_mut() {
                    if let Some(checks) = checks.filter(|m| !m.is_empty()) {
                        c.open_checks.insert(CMCD_TABLE.to_owned(), checks);
                    }
                    if let Some(day_partials) = day_partials.filter(|m| !m.is_empty()) {
                        c.day_partials.insert(CMCD_TABLE.to_owned(), day_partials);
                    }
                    if let Some(closed_present) = closed_present.filter(|m| !m.is_empty()) {
                        c.closed_present
                            .insert(CMCD_TABLE.to_owned(), closed_present);
                    }
                }
                (CMCD_STATE_KEY, rep)
            }
            Kind::Rum => {
                let rec = rum_record.take();
                let mut checks = pass_cache
                    .as_deref_mut()
                    .map(|c| c.open_checks.remove(RUM_TABLE).unwrap_or_default());
                let mut day_partials = pass_cache
                    .as_deref_mut()
                    .map(|c| c.day_partials.remove(RUM_TABLE).unwrap_or_default());
                let mut closed_present = pass_cache
                    .as_deref_mut()
                    .map(|c| c.closed_present.remove(RUM_TABLE).unwrap_or_default());
                let rep = rum_bundle(
                    store,
                    cdn_key,
                    reserve,
                    rec,
                    lead,
                    &mut watermark,
                    DatasetPass {
                        idle_out: Some(&mut idle_state),
                        led_out: Some(&mut led_out),
                        open_checks: checks.as_mut(),
                        open_partials: None,
                        day_partials: day_partials.as_mut(),
                        closed_present: closed_present.as_mut(),
                        sibling_pending,
                    },
                );
                if let Some(c) = pass_cache.as_deref_mut() {
                    if let Some(checks) = checks.filter(|m| !m.is_empty()) {
                        c.open_checks.insert(RUM_TABLE.to_owned(), checks);
                    }
                    if let Some(day_partials) = day_partials.filter(|m| !m.is_empty()) {
                        c.day_partials.insert(RUM_TABLE.to_owned(), day_partials);
                    }
                    if let Some(closed_present) = closed_present.filter(|m| !m.is_empty()) {
                        c.closed_present
                            .insert(RUM_TABLE.to_owned(), closed_present);
                    }
                }
                (RUM_STATE_KEY, rep)
            }
        };
        let dataset_name = match kind {
            Kind::Request => TABLE,
            Kind::Cmcd => CMCD_TABLE,
            Kind::Rum => RUM_TABLE,
        };
        if let Some(c) = pass_cache.as_deref_mut() {
            if let Some(led_val) = led_out {
                c.last_led.insert(dataset_name.to_owned(), led_val);
            }
            c.last_pending.insert(
                dataset_name.to_owned(),
                report.as_ref().is_ok_and(|r| r.more_pending),
            );
            match &report {
                Ok(r) if r.cas_conflicts > 0 || (r.more_pending && r.stopped.is_some()) => {
                    c.attempted_datasets.insert(dataset_name.to_owned());
                }
                Ok(_) => {
                    c.attempted_datasets.remove(dataset_name);
                }
                Err(_) => {
                    c.attempted_datasets.insert(dataset_name.to_owned());
                }
            }
        }
        let active = report_active(&report);
        pending_flags[idx] = active;
        if active {
            led_taken = true;
        } else if !led_taken && report.is_ok() {
            if let Some((gen_id, state)) = idle_state {
                idle_before_active.push((state_key, gen_id, state));
            }
        }
        let mut keep_going = follows(&report);
        if idx + 1 < order.len() && !keep_going {
            let mem = memory_exceeded();
            let unvisited_work = pending_flags[idx + 1..].iter().any(|&pending| pending);
            if mem || unvisited_work {
                let stop_reason = if mem {
                    Some("heap")
                } else if runtime.vcpu_ms() >= VCPU_STOP_MS / 2 {
                    Some("vcpu")
                } else if runtime.admin_remaining_calls() < reserve + min_calls {
                    Some("call_budget")
                } else {
                    None
                };
                if let Ok(ref mut r) = report {
                    r.more_pending = true;
                    if let Some(reason) = stop_reason {
                        if r.stopped.is_none() {
                            r.stopped = Some(reason);
                            let vcpu = runtime.vcpu_ms();
                            r.stop_detail.get_or_insert_with(|| {
                                if reason == "heap" {
                                    let heap = runtime
                                        .heap_mib()
                                        .map_or_else(|| "none".to_owned(), |m| m.to_string());
                                    let mem_bytes = runtime
                                        .linear_memory_high_water_bytes()
                                        .map_or_else(|| "none".to_owned(), |b| b.to_string());
                                    format!(
                                        "{dataset_name}:between_datasets:heap:vcpu={vcpu}:heap={heap}:mem={mem_bytes}"
                                    )
                                } else {
                                    format!("{dataset_name}:between_datasets:{reason}:vcpu={vcpu}")
                                }
                            });
                        }
                    }
                }
                if unvisited_work {
                    stopped_with_unvisited = true;
                }
            }
            keep_going = false;
        }
        match kind {
            Kind::Request => out.request = Some(report),
            Kind::Cmcd => out.cmcd = Some(report),
            Kind::Rum => out.rum = Some(report),
        }
        if !keep_going {
            break;
        }
    }
    // Rotate idle leaders only when the pass stopped with unvisited pending work; an idle
    // leader preceding an active dataset that ran to completion causes no starvation next pass.
    if stopped_with_unvisited {
        let now = runtime.now() as i64;
        for (state_key, gen_id, state) in idle_before_active {
            if runtime.admin_remaining_calls() <= reserve {
                break;
            }
            let dataset = match state_key {
                STATE_KEY => Some(TABLE),
                CMCD_STATE_KEY => Some(CMCD_TABLE),
                RUM_STATE_KEY => Some(RUM_TABLE),
                _ => None,
            };
            match bump_led(runtime, state_key, gen_id.as_deref(), state, now) {
                Ok(true) => {
                    if let (Some(dataset), Some(cache)) = (dataset, pass_cache.as_deref_mut()) {
                        cache.last_led.insert(dataset.to_owned(), now);
                    }
                }
                Ok(false) => {
                    let slot = match state_key {
                        STATE_KEY => out.request.as_mut(),
                        CMCD_STATE_KEY => out.cmcd.as_mut(),
                        RUM_STATE_KEY => out.rum.as_mut(),
                        _ => None,
                    };
                    if let Some(Ok(report)) = slot {
                        report.cas_conflicts = report.cas_conflicts.saturating_add(1);
                    }
                    if let (Some(dataset), Some(cache)) = (dataset, pass_cache.as_deref_mut()) {
                        cache.attempted_datasets.insert(dataset.to_owned());
                    }
                }
                Err(_) => {}
            }
        }
    }
    Ok(out)
}

#[derive(Default)]
pub(super) struct DatasetPass<'a> {
    pub(super) idle_out: Option<&'a mut Option<(Option<String>, State)>>,
    pub(super) led_out: Option<&'a mut Option<i64>>,
    pub(super) open_checks: Option<&'a mut BTreeMap<i64, OpenCheck>>,
    pub(super) open_partials: Option<&'a mut BTreeMap<i64, Vec<CachedPartial>>>,
    pub(super) day_partials: Option<&'a mut BTreeMap<i64, Vec<CachedPartial>>>,
    pub(super) closed_present: Option<&'a mut BTreeMap<i64, BTreeSet<i64>>>,
    pub(super) sibling_pending: bool,
}

/// One dataset's bundling: where its windows and bundles live, how window files are named, its
/// state key, and whether its windows are committed through the catalog.
pub(super) struct Spec<'a> {
    pub(super) dataset: &'static str,
    pub(super) windows: String,
    pub(super) bundles: String,
    pub(super) marker: &'static str,
    pub(super) state_key: &'static str,
    pub(super) catalog: bool,
    pub(super) caller: &'static str,
    pub(super) pass: DatasetPass<'a>,
}

fn merge_failed_partials(
    merged: &mut State,
    orig: &BTreeMap<String, u8>,
    candidate: &BTreeMap<String, u8>,
) -> bool {
    let mut updated = false;
    for (key, &count) in candidate {
        if orig.get(key).copied().unwrap_or(0) < count {
            let entry = merged.failed_partials.entry(key.clone()).or_insert(0);
            if *entry < count {
                *entry = count;
                updated = true;
            }
        }
    }
    updated
}

fn changed_bundle_days(
    orig: [&BTreeMap<i64, String>; 4],
    current: [&BTreeMap<i64, String>; 4],
) -> BTreeSet<i64> {
    let mut days = BTreeSet::new();
    for (before, after) in orig.into_iter().zip(current) {
        for (ts, val) in before {
            if after.get(ts) != Some(val) {
                days.insert(ts.div_euclid(DAY_S) * DAY_S);
            }
        }
        for (ts, val) in after {
            if before.get(ts) != Some(val) {
                days.insert(ts.div_euclid(DAY_S) * DAY_S);
            }
        }
    }
    days
}

fn record_published_file(
    state: &mut State,
    committed: &crate::ingest::catalog::Head,
    is_open_pub: bool,
    is_sub_pub: bool,
    publication: &crate::ingest::catalog::bundles::Coverage,
) {
    let published_ref = if is_open_pub {
        committed.open_bundles.get(&publication.start)
    } else if is_sub_pub {
        committed.sub_bundles.get(&publication.start)
    } else if publication.end - publication.start == DAY_S {
        committed.day_bundles.get(&publication.start)
    } else {
        committed.hour_bundles.get(&publication.start)
    };
    if let Some(reference) = published_ref {
        state
            .files
            .insert(reference.key.clone(), publication.file.key.clone());
        if !is_open_pub && !is_sub_pub && publication.end - publication.start == DAY_S {
            state
                .day_counts_checked
                .insert(publication.start, reference.key.clone());
        }
    }
    let total_listed = committed.open_bundles.len()
        + committed.sub_bundles.len()
        + committed.hour_bundles.len()
        + committed.day_bundles.len();
    if state.files.len() > total_listed {
        let listed: BTreeSet<&str> = committed
            .open_bundles
            .values()
            .chain(committed.sub_bundles.values())
            .chain(committed.hour_bundles.values())
            .chain(committed.day_bundles.values())
            .map(|r| r.key.as_str())
            .collect();
        state
            .files
            .retain(|coverage, _| listed.contains(coverage.as_str()));
    }
}

/// `record` is the dataset's state when the caller already read it; a `lead` run that had work
/// stamps `led`, so the other dataset leads next.
pub(super) fn run<R: Runtime, A: Fold>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    record: Option<Option<crate::admin::Record>>,
    lead: bool,
    watermark_cache: &mut Option<Option<crate::admin::Record>>,
    spec: Spec<'_>,
) -> Result<BundleReport, String> {
    let idle_out = spec.pass.idle_out;
    let led_out = spec.pass.led_out;
    let open_checks = spec.pass.open_checks;
    let mut open_partials = spec.pass.open_partials;
    let mut day_partials = spec.pass.day_partials;
    let closed_present = spec.pass.closed_present;
    let sibling_pending = spec.pass.sibling_pending;
    let runtime = store.runtime;
    let started_with = runtime.admin_remaining_calls();
    let state_key = spec.state_key;
    let entry_vcpu_ms = runtime.vcpu_ms();
    let mut ctx = Ctx {
        store,
        cdn_key,
        reserve,
        windows: spec.windows,
        bundles: spec.bundles,
        marker: spec.marker,
        now: runtime.now() as i64,
        present: HashMap::new(),
        prefetched_lists: HashMap::new(),
        report: BundleReport::default(),
        catalog: crate::ingest::catalog::Head::default(),
        catalog_day_cache: HashMap::new(),
        publication: None,
        referenced: None,
        vcpu_seen: 0,
        entry_vcpu_ms,
    };
    if ctx.stop_with_raw_vcpu(entry_vcpu_ms) || !ctx.room(2) {
        ctx.report.more_pending = true;
        return Ok(ctx.report);
    }
    if let Some(usage) = runtime.usage_agg() {
        if !usage.caller().starts_with("worker:") {
            usage.set_caller(spec.caller);
        }
    }
    let record = match record {
        Some(record) => record,
        None => runtime.admin_get(state_key)?,
    };
    let record_gen = record.as_ref().map(|r| r.generation.clone());
    let mut state: State = record
        .and_then(|r| serde_json::from_value(r.value).ok())
        .unwrap_or_default();
    let orig_digest = state_sha256(&state)?;
    let orig_failed_partials = state.failed_partials.clone();
    let orig_bundles = (
        state.open_bundles.clone(),
        state.sub_bundles.clone(),
        state.hours.clone(),
        state.days.clone(),
    );
    let now = ctx.now;
    // A bundle built last execution is published first, then the run goes on with the watermark
    // read after that commit. Publishing is idempotent, so a run that ends before saving the
    // state publishes the same coverage again next time.
    let mut published_catalog: Option<crate::ingest::catalog::Head> = None;
    let mut ran_publish_cas = false;
    let mut prev_wm_after_cas: Option<crate::admin::Record> = None;
    let had_publication = state.publication.is_some();
    if let Some(publication) = state.publication.clone() {
        let publication = &publication;
        let pub_kind = parse_name(&publication.file.key).map(|name| name.kind);
        let is_open_pub = pub_kind == Some(NameKind::Open);
        let is_sub_pub = pub_kind == Some(NameKind::Sub);
        let clear_closed_inventory =
            |state: &mut State,
             open_partials: &mut Option<&mut BTreeMap<i64, Vec<CachedPartial>>>,
             day_partials: &mut Option<&mut BTreeMap<i64, Vec<CachedPartial>>>| {
                if !is_open_pub && !is_sub_pub {
                    state.inventory = None;
                    if publication.end - publication.start == HOUR_S {
                        state.open_inventories.remove(&publication.start);
                        state.open_capped.remove(&publication.start);
                        if let Some(map) = open_partials {
                            map.remove(&publication.start);
                        }
                    } else if publication.end - publication.start == DAY_S {
                        if let Some(map) = day_partials {
                            map.remove(&publication.start);
                        }
                    }
                }
            };
        let passed_wm = watermark_cache.as_ref().and_then(|w| w.clone());
        match crate::ingest::catalog::bundles::publish_with_watermark(
            store,
            publication,
            reserve + 1,
            passed_wm.as_ref(),
            Some(&state.files),
        ) {
            Ok((
                crate::ingest::catalog::bundles::PublishOutcome::Published(committed),
                fresh_wm,
            )) => {
                state.committed = committed.generation;
                record_published_file(&mut state, &committed, is_open_pub, is_sub_pub, publication);
                published_catalog = Some(committed);
                if let Some(rec) = fresh_wm {
                    *watermark_cache = Some(Some(rec));
                } else {
                    prev_wm_after_cas = passed_wm;
                    *watermark_cache = None;
                    ran_publish_cas = true;
                }
                if publication.end - publication.start == DAY_S {
                    ctx.report.days += 1;
                } else {
                    ctx.report.hours += 1;
                }
                state.publication = None;
                clear_closed_inventory(&mut state, &mut open_partials, &mut day_partials);
            }
            Ok((
                crate::ingest::catalog::bundles::PublishOutcome::Superseded {
                    head: committed,
                    reason,
                },
                fresh_wm,
            )) => {
                published_catalog = Some(committed);
                if let Some(rec) = fresh_wm {
                    *watermark_cache = Some(Some(rec));
                }
                runtime.admin_event(serde_json::json!({
                    "event": "catalog.bundle_publication_superseded",
                    "reason": reason,
                    "start": publication.start,
                    "publication_file": publication.file.key,
                }));
                // Never listed, so it goes once the catalog is proven not to list it either.
                if !is_active_day_file(
                    &ctx.bundles,
                    &state,
                    published_catalog.as_ref(),
                    publication,
                    false,
                ) {
                    state
                        .retire
                        .insert(publication.file.key.clone(), now + RETIRE_GRACE_S);
                }
                state.publication = None;
                clear_closed_inventory(&mut state, &mut open_partials, &mut day_partials);
            }
            Ok((crate::ingest::catalog::bundles::PublishOutcome::Deferred, fresh_wm)) => {
                if fresh_wm.is_none() {
                    *watermark_cache = None;
                }
                ctx.report.more_pending = true;
                return Ok(ctx.report);
            }
            Err(error) if error == "catalog_bundle_not_active" => {
                ctx.report.errors.push(error);
                if !is_active_day_file(&ctx.bundles, &state, None, publication, true) {
                    state
                        .retire
                        .insert(publication.file.key.clone(), now + RETIRE_GRACE_S);
                }
                state.publication = None;
                clear_closed_inventory(&mut state, &mut open_partials, &mut day_partials);
            }
            Err(error) => return Err(error),
        }
    }
    if !ctx.room(2) {
        // Out of calls right after publishing: save that and resume next execution.
        if state_sha256(&state)? != orig_digest
            && !runtime.admin_cas(
                state_key,
                record_gen.as_deref(),
                &serde_json::to_value(&state).map_err(|_| "bundle_state_encode")?,
            )?
        {
            ctx.report.cas_conflicts = ctx.report.cas_conflicts.saturating_add(1);
        }
        ctx.report.more_pending = true;
        ctx.report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
        return Ok(ctx.report);
    }
    let is_rum = spec.dataset == RUM_TABLE;
    let watermark = if is_rum {
        None
    } else if let Some(prev) = prev_wm_after_cas {
        Some(prev)
    } else if watermark_cache.is_none() {
        let fresh = runtime.admin_get(WATERMARK_KEY)?;
        *watermark_cache = Some(fresh.clone());
        fresh
    } else {
        watermark_cache.clone().flatten()
    };
    let rum_watermark = if is_rum {
        runtime.admin_get(&crate::ingest::watermark_key(crate::ingest::rum::STREAM))?
    } else {
        None
    };
    let stream_watermark = if is_rum {
        rum_watermark.as_ref()
    } else {
        watermark.as_ref()
    };
    let mut local_open_checks = BTreeMap::new();
    let mut open_check_ctx = if !spec.catalog && matches!(spec.dataset, CMCD_TABLE | RUM_TABLE) {
        let checks = open_checks.unwrap_or(&mut local_open_checks);
        Some(OpenCheckCtx {
            dataset: spec.dataset,
            checks,
            marker: match spec.dataset {
                CMCD_TABLE => request_marker(watermark.as_ref()),
                RUM_TABLE => rum_marker(rum_watermark.as_ref()),
                _ => None,
            },
            rum_watermark_loaded: true,
            pending_cache: Vec::new(),
        })
    } else {
        None
    };
    let stale_watermark;
    ctx.catalog = if spec.catalog {
        if ran_publish_cas {
            stale_watermark = true;
            published_catalog
                .take()
                .ok_or("catalog_bundle_not_active")?
        } else {
            let fetched_catalog = crate::ingest::catalog::head(
                watermark
                    .as_ref()
                    .map(|r| &r.value)
                    .unwrap_or(&serde_json::Value::Null),
            )?;
            // Fastly KV reads immediately after `bundles::publish` can still serve the pre-commit
            // watermark; keep the just-committed catalog head so any bundle built in this execution
            // carries the new generation instead of failing `catalog_bundle_not_active` on the next tick.
            stale_watermark = published_catalog
                .as_ref()
                .is_some_and(|published| fetched_catalog.generation < published.generation);
            if stale_watermark {
                published_catalog.take().unwrap_or(fetched_catalog)
            } else {
                fetched_catalog
            }
        }
    } else {
        stale_watermark = false;
        crate::ingest::catalog::Head::default()
    };
    if spec.catalog
        && !stale_watermark
        && ((!had_publication
            && runtime.admin_remaining_calls() >= reserve + CLEANUP_CALL_HEADROOM)
            || cleanup_urgent(watermark.as_ref(), ctx.now.max(0) as u64))
    {
        ctx.report.deleted +=
            crate::ingest::catalog::bundles::cleanup(store, watermark.as_ref(), reserve + 1)?;
    }
    let (stream_raw_prefix, stream_log_period, stream_retention) = if is_rum {
        (
            format!("{}raw/rum/", scope(store.service)),
            store.service.rum.log_period,
            i64::from(store.service.rum_retention_days),
        )
    } else {
        (
            raw_prefix(store.service),
            store.service.log_period,
            i64::from(store.service.log_retention_days),
        )
    };
    let swept_at = stream_watermark
        .filter(|r| r.value["sweep"]["after"].as_str() == Some(""))
        .and_then(|r| r.value["sweep"]["at"].as_i64())
        .unwrap_or(0);
    let listed_to = stream_watermark
        .and_then(|r| r.value["key"].as_str())
        .and_then(|key| raw_key_minute(key, &stream_raw_prefix))
        .map(|minute| (minute + 60).max(swept_at).min(now));
    let closed = listed_to.map(|to| to - i64::from(stream_log_period) - CLOSE_SLACK_S);
    // Raw objects not yet listed only reach windows ending after this.
    let settled = listed_to.map(|to| to - crate::ingest::settle_s(stream_log_period) as i64);
    let today = now.div_euclid(DAY_S) * DAY_S;
    let retention = stream_retention;
    let day_cutoff = match i64::from(store.service.log_retention_days) {
        0 => i64::MIN,
        days => (now - days * DAY_S).div_euclid(HOUR_S) * HOUR_S,
    };
    let lookback = if retention == 0 {
        LOOKBACK_DAYS
    } else {
        retention.min(LOOKBACK_DAYS)
    };
    let floor = today - lookback * DAY_S;
    if state.next_hour.is_none() {
        state.revisited_at = now;
    }
    let mut next = state.next_hour.unwrap_or(floor).max(floor);
    state.next_hour = Some(next);
    if let Some(saved) = closed_present.as_deref() {
        for (&day, hours) in saved {
            if day + DAY_S <= next
                && (!spec.catalog || ctx.catalog.days.get(&day) == state.catalog_days.get(&day))
            {
                ctx.present.insert(day, hours.clone());
            }
        }
    }
    let healing = spec.catalog
        && ctx.catalog.version == crate::ingest::catalog::VERSION
        && ctx.catalog.generation >= state.committed;
    if healing {
        ctx.requeue_lost(&mut state, (next - REVISIT_S).max(floor), next);
    }

    let stop_or_memory = |ctx: &mut Ctx<'_, '_, R>, phase: &'static str| -> bool {
        if ctx.report.stopped.is_some() {
            return true;
        }
        if ctx.report.bytes_written > 0 {
            if ctx.stop() {
                if ctx.report.stop_detail.is_none() {
                    let reason = ctx.report.stopped.unwrap_or("stop");
                    let vcpu = ctx.vcpu();
                    ctx.report.stop_detail = Some(format!("{phase}:{reason}:vcpu={vcpu}"));
                }
                return true;
            }
            if ctx.memory_stop() {
                ctx.report.stopped = Some("heap");
                let vcpu = ctx.vcpu();
                let mem = ctx.memory_detail();
                ctx.report
                    .stop_detail
                    .get_or_insert_with(|| format!("{phase}:heap:vcpu={vcpu}:{mem}"));
                return true;
            }
        }
        false
    };
    enum PubOrigin {
        ForwardHour(i64),
        LostHour,
        OpenHour(i64),
        ChangedDayHour,
        RevisitHour(i64),
        DirtyDay(i64),
        BackfillDay,
    }
    let mut held = false;
    let mut pub_origin: Option<PubOrigin> = None;
    let result = (|| -> Result<(), String> {
        let ctx = &mut ctx;
        let state = &mut state;
        if let Some(closed) = closed {
            if !spec.catalog {
                ctx.prefetch_present_days(next, closed.saturating_sub(HOUR_S));
            }
            while next + HOUR_S <= closed {
                if stop_or_memory(ctx, "forward_hour") {
                    ctx.report.more_pending = true;
                    return Ok(());
                }
                match ctx.hour::<A>(state, next, open_partials.as_deref_mut()) {
                    Ok(Step::Done) => {}
                    Ok(Step::Pending) => {
                        if ctx.publication.is_some() {
                            pub_origin = Some(PubOrigin::ForwardHour(next));
                        }
                        ctx.report.more_pending = true;
                        return Ok(());
                    }
                    // The cursor cannot pass an hour it could not bundle, but bundled hours and
                    // their days still get revisited and built.
                    Err(error) => {
                        ctx.report.errors.push(error);
                        ctx.report.more_pending = true;
                        held = true;
                        break;
                    }
                }
                next += HOUR_S;
                state.next_hour = Some(next);
                if next.rem_euclid(DAY_S) == 0 {
                    state.dirty.insert(next - DAY_S);
                }
            }
        }
        let revisit_from = (next - REVISIT_S).max(floor);
        let lost_hours: Vec<i64> = state
            .requeued
            .keys()
            .copied()
            .filter(|hour| *hour >= revisit_from && *hour < next && !state.hours.contains_key(hour))
            .collect();
        for hour in lost_hours {
            if stop_or_memory(ctx, "lost_hour") {
                ctx.report.more_pending = true;
                return Ok(());
            }
            match ctx.hour::<A>(state, hour, open_partials.as_deref_mut()) {
                Ok(Step::Done) => {}
                Ok(Step::Pending) => {
                    if ctx.publication.is_some() {
                        pub_origin = Some(PubOrigin::LostHour);
                    }
                    ctx.report.more_pending = true;
                    return Ok(());
                }
                Err(error) => {
                    ctx.report.errors.push(error);
                    ctx.report.more_pending = true;
                }
            }
        }
        let mut open_pending = false;
        if let (Some(settled), false) = (settled, held) {
            let mut open = next;
            while open <= now {
                let open_stop = stop_or_memory(ctx, "open_loop")
                    || (ctx.report.stopped.is_none() && ctx.memory_stop());
                if open_stop {
                    if ctx.report.stopped.is_none() && ctx.memory_stop() {
                        ctx.report.stopped = Some("heap");
                        let vcpu = ctx.vcpu();
                        let mem = ctx.memory_detail();
                        ctx.report.stop_detail.get_or_insert_with(|| {
                            format!("open_loop:pre:h{open}:vcpu={vcpu}:{mem}")
                        });
                    }
                    ctx.report.more_pending = true;
                    return Ok(());
                }
                match ctx.open_hour_with_check::<A>(
                    state,
                    open,
                    settled,
                    open_check_ctx.as_mut(),
                    open_partials.as_deref_mut(),
                ) {
                    Ok(Step::Done) => {}
                    Ok(Step::Pending) => {
                        if ctx.publication.is_some() {
                            pub_origin = Some(PubOrigin::OpenHour(open));
                            ctx.report.more_pending = true;
                            return Ok(());
                        }
                        ctx.report.more_pending = true;
                        if ctx.report.stopped.is_none() && ctx.memory_stop() {
                            ctx.report.stopped = Some("heap");
                            let vcpu = ctx.vcpu();
                            let mem = ctx.memory_detail();
                            ctx.report.stop_detail.get_or_insert_with(|| {
                                format!("open_loop:pending:h{open}:vcpu={vcpu}:{mem}")
                            });
                        }
                        if spec.catalog
                            || !ctx.is_small_dataset()
                            || stop_or_memory(ctx, "open_loop")
                            || ctx.stop()
                            || ctx.memory_stop()
                            || !ctx.room(6)
                        {
                            return Ok(());
                        }
                        open_pending = true;
                        break;
                    }
                    Err(error) => {
                        ctx.report.errors.push(error);
                        ctx.report.more_pending = true;
                    }
                }
                open += HOUR_S;
            }
        }
        if spec.catalog && ctx.catalog.version == crate::ingest::catalog::VERSION {
            let changed_days: Vec<(i64, String)> = ctx
                .catalog
                .days
                .iter()
                .rev()
                .filter(|(&day, day_key)| {
                    day + DAY_S > revisit_from
                        && day < next
                        && state.catalog_days.get(&day).map(String::as_str)
                            != Some(day_key.as_str())
                })
                .map(|(&day, day_key)| (day, day_key.clone()))
                .collect();
            for (day, day_key) in changed_days {
                if stop_or_memory(ctx, "changed_day") {
                    ctx.report.more_pending = true;
                    return Ok(());
                }
                let Some(index) = ctx.read_day_cached(&day_key)? else {
                    ctx.report.more_pending = true;
                    return Ok(());
                };
                let all_hours: BTreeSet<i64> = index.hours.keys().copied().collect();
                let hours: Vec<(i64, u64)> = index
                    .hours
                    .keys()
                    .copied()
                    .filter(|&hour| hour >= revisit_from && hour < next)
                    .filter_map(|hour| index.summary_counts.get(&hour).map(|&c| (hour, c)))
                    .collect();
                ctx.present.entry(day).or_insert(all_hours);
                let mut day_complete = true;
                for (hour, committed) in hours {
                    let bundled = state
                        .hours
                        .get(&hour)
                        .and_then(|k| parse_name(k))
                        .map(|n| n.count as u64)
                        .unwrap_or(0);
                    if committed == bundled {
                        continue;
                    }
                    if stop_or_memory(ctx, "changed_day_hour") {
                        ctx.report.more_pending = true;
                        return Ok(());
                    }
                    if !spec.catalog && ctx.store.runtime.admin_fos_concurrent() {
                        let mut folders: Vec<String> = Vec::new();
                        let mut h = hour;
                        while h < next && folders.len() < REVISIT_LIST_BATCH {
                            let day = h.div_euclid(DAY_S) * DAY_S;
                            let Some(hours) = ctx.present.get(&day) else {
                                break;
                            };
                            if hours.contains(&h) {
                                let folder = format!("{}{}", ctx.windows, hour_dir(h));
                                if ctx.prefetched_lists.contains_key(&(folder.clone(), None)) {
                                    break;
                                }
                                folders.push(folder);
                            }
                            h += HOUR_S;
                        }
                        if folders.len() >= 2 && ctx.room(folders.len() as u32 + 4) {
                            let reqs: Vec<(&str, Option<&'static str>)> =
                                folders.iter().map(|p| (p.as_str(), None)).collect();
                            ctx.prefetch_lists(&reqs);
                        }
                    }
                    match ctx.hour::<A>(state, hour, open_partials.as_deref_mut()) {
                        Ok(Step::Done) => {}
                        Ok(Step::Pending) => {
                            if ctx.publication.is_some() {
                                pub_origin = Some(PubOrigin::ChangedDayHour);
                            }
                            ctx.report.more_pending = true;
                            return Ok(());
                        }
                        Err(error) => {
                            ctx.report.errors.push(error);
                            ctx.report.more_pending = true;
                            day_complete = false;
                        }
                    }
                }
                if day_complete {
                    state.catalog_days.insert(day, day_key);
                }
            }
        }
        if !spec.catalog
            && ctx.is_small_dataset()
            && (open_pending
                || (state.revisit.is_none() && now - state.revisited_at < REVISIT_INTERVAL_S))
        {
            let sub_from = revisit_from.max(now - REVISIT_S);
            if sub_from < next {
                // Seal the active 24h window oldest-first so H-24 completes before older history.
                let active_from = (now.div_euclid(HOUR_S) * HOUR_S - DAY_S).clamp(sub_from, next);
                let mut unchecked: Vec<i64> = state
                    .hours
                    .range(active_from..next)
                    .map(|(&h, _)| h)
                    .filter(|h| !state.sub_checked_hours.contains(h))
                    .collect();
                unchecked.extend(
                    state
                        .hours
                        .range(sub_from..active_from)
                        .map(|(&h, _)| h)
                        .filter(|h| !state.sub_checked_hours.contains(h))
                        .rev(),
                );
                for hour in unchecked {
                    if stop_or_memory(ctx, "sub_bundle")
                        || ctx.stop()
                        || ctx.memory_stop()
                        || !ctx.room(6)
                    {
                        ctx.report.more_pending = true;
                        return Ok(());
                    }
                    match ctx.backfill_hour_sub_bundles::<A>(state, hour) {
                        Ok(Step::Done) => {}
                        Ok(Step::Pending) => {
                            ctx.report.more_pending = true;
                            return Ok(());
                        }
                        Err(error) => {
                            ctx.report.errors.push(error);
                            ctx.report.more_pending = true;
                        }
                    }
                }
            }
        }
        if open_pending {
            return Ok(());
        }
        if state.revisit.is_some() || now - state.revisited_at >= REVISIT_INTERVAL_S {
            let mut hour = state.revisit.unwrap_or(revisit_from).max(revisit_from);
            if !spec.catalog && hour < next {
                ctx.prefetch_present_days(hour, next - 1);
            }
            while hour < next {
                if stop_or_memory(ctx, "revisit") {
                    state.revisit = Some(hour);
                    ctx.report.more_pending = true;
                    return Ok(());
                }
                if spec.catalog && ctx.catalog.version == crate::ingest::catalog::VERSION {
                    let day = hour.div_euclid(DAY_S) * DAY_S;
                    if state.catalog_days.get(&day) == ctx.catalog.days.get(&day) {
                        if state.hours.contains_key(&hour)
                            && ctx.catalog.hour_bundles.contains_key(&hour)
                        {
                            hour += HOUR_S;
                            continue;
                        }
                        if !state.hours.contains_key(&hour) {
                            if !ctx.catalog.days.contains_key(&day) {
                                hour += HOUR_S;
                                continue;
                            }
                            match ctx.present(day)? {
                                Some(hours) if !hours.contains(&hour) => {
                                    hour += HOUR_S;
                                    continue;
                                }
                                Some(_) => {}
                                None => {
                                    state.revisit = Some(hour);
                                    ctx.report.more_pending = true;
                                    return Ok(());
                                }
                            }
                        }
                    }
                }
                if !spec.catalog && ctx.store.runtime.admin_fos_concurrent() {
                    let mut folders: Vec<String> = Vec::new();
                    let mut h = hour;
                    while h < next && folders.len() < REVISIT_LIST_BATCH {
                        let day = h.div_euclid(DAY_S) * DAY_S;
                        let Some(hours) = ctx.present.get(&day) else {
                            break;
                        };
                        if hours.contains(&h) {
                            let folder = format!("{}{}", ctx.windows, hour_dir(h));
                            if ctx.prefetched_lists.contains_key(&(folder.clone(), None)) {
                                break;
                            }
                            folders.push(folder);
                        }
                        h += HOUR_S;
                    }
                    if folders.len() >= 2 && ctx.room(folders.len() as u32 + 4) {
                        let reqs: Vec<(&str, Option<&'static str>)> =
                            folders.iter().map(|p| (p.as_str(), None)).collect();
                        ctx.prefetch_lists(&reqs);
                    }
                }
                match ctx.hour::<A>(state, hour, open_partials.as_deref_mut()) {
                    Ok(Step::Done) => {}
                    Ok(Step::Pending) => {
                        if ctx.publication.is_some() {
                            pub_origin = Some(PubOrigin::RevisitHour(hour));
                        }
                        state.revisit = Some(hour);
                        ctx.report.more_pending = true;
                        return Ok(());
                    }
                    Err(error) => {
                        ctx.report.errors.push(error);
                        ctx.report.more_pending = true;
                    }
                }
                hour += HOUR_S;
            }
            state.revisit = None;
            state.revisited_at = now;
        }
        for day in state.dirty.iter().copied().rev().collect::<Vec<_>>() {
            if day + DAY_S > next {
                continue;
            }
            if stop_or_memory(ctx, "dirty_day") {
                ctx.report.more_pending = true;
                return Ok(());
            }
            match ctx.day::<A>(state, day, day_partials.as_deref_mut()) {
                Ok(Step::Done) => {
                    state.dirty.remove(&day);
                }
                Ok(Step::Pending) => {
                    if ctx.publication.is_some() {
                        pub_origin = Some(PubOrigin::DirtyDay(day));
                    }
                    ctx.report.more_pending = true;
                    return Ok(());
                }
                // The day stays dirty for the next execution; later days go on.
                Err(error) => {
                    ctx.report.errors.push(error);
                    ctx.report.more_pending = true;
                }
            }
        }
        if spec.catalog && ctx.catalog.version == crate::ingest::catalog::VERSION {
            match ctx.backfill_day_counts(state, day_cutoff) {
                Ok(Step::Done) => {
                    if ctx.has_unchecked_day_bundle(state, day_cutoff) {
                        ctx.report.more_pending = true;
                    }
                }
                Ok(Step::Pending) => {
                    if ctx.publication.is_some() {
                        pub_origin = Some(PubOrigin::BackfillDay);
                    }
                    ctx.report.more_pending = true;
                    return Ok(());
                }
                Err(error) => {
                    ctx.report.errors.push(error);
                    ctx.report.more_pending = true;
                }
            }
        }
        Ok(())
    })();
    if let Err(error) = result {
        ctx.report.errors.push(error);
        ctx.report.more_pending = true;
    }
    if let Some(publication) = ctx.publication.take() {
        let pub_kind = parse_name(&publication.file.key).map(|name| name.kind);
        let is_open_pub = pub_kind == Some(NameKind::Open);
        let is_sub_pub = pub_kind == Some(NameKind::Sub);
        let clear_closed_inventory =
            |state: &mut State,
             open_partials: &mut Option<&mut BTreeMap<i64, Vec<CachedPartial>>>,
             day_partials: &mut Option<&mut BTreeMap<i64, Vec<CachedPartial>>>| {
                if !is_open_pub && !is_sub_pub {
                    state.inventory = None;
                    if publication.end - publication.start == HOUR_S {
                        state.open_inventories.remove(&publication.start);
                        state.open_capped.remove(&publication.start);
                        if let Some(map) = open_partials {
                            map.remove(&publication.start);
                        }
                    } else if publication.end - publication.start == DAY_S {
                        if let Some(map) = day_partials {
                            map.remove(&publication.start);
                        }
                    }
                }
            };
        let passed_wm = watermark_cache.as_ref().and_then(|w| w.clone());
        // publish_with_watermark (reserve + 1) needs up to 5 bereq with a cached watermark
        // (2 put_verified + 2 uncached load_reserving + 1 WM CAS conflict REST confirm), plus 1
        // for direct-REST admin_cas(state_key); uncached watermark keeps bundles.rs's 6 floor.
        let inline_publish_calls = if passed_wm.is_some() { 6 } else { 7 };
        if ctx.report.errors.is_empty()
            && runtime.admin_remaining_calls() >= reserve + inline_publish_calls
            && crate::ingest::catalog::bundles::admitted(store)
        {
            match crate::ingest::catalog::bundles::publish_with_watermark(
                store,
                &publication,
                reserve + 1,
                passed_wm.as_ref(),
                Some(&state.files),
            ) {
                Ok((
                    crate::ingest::catalog::bundles::PublishOutcome::Published(committed),
                    fresh_wm,
                )) => {
                    state.committed = committed.generation;
                    record_published_file(
                        &mut state,
                        &committed,
                        is_open_pub,
                        is_sub_pub,
                        &publication,
                    );
                    ctx.catalog = committed;
                    if let Some(rec) = fresh_wm {
                        *watermark_cache = Some(Some(rec));
                    } else {
                        *watermark_cache = None;
                    }
                    if is_open_pub || is_sub_pub {
                        ctx.report.hours += 1;
                    }
                    state.publication = None;
                    clear_closed_inventory(&mut state, &mut open_partials, &mut day_partials);
                    let mut open_left = false;
                    match pub_origin {
                        _ if is_sub_pub => {
                            open_left = true;
                        }
                        Some(PubOrigin::ForwardHour(h)) => {
                            next = h + HOUR_S;
                            state.next_hour = Some(next);
                            if next.rem_euclid(DAY_S) == 0 {
                                state.dirty.insert(next - DAY_S);
                            }
                        }
                        Some(PubOrigin::RevisitHour(h)) => {
                            if h + HOUR_S < next {
                                state.revisit = Some(h + HOUR_S);
                            } else {
                                state.revisit = None;
                                state.revisited_at = now;
                            }
                        }
                        Some(PubOrigin::DirtyDay(d)) => {
                            state.dirty.remove(&d);
                        }
                        Some(PubOrigin::OpenHour(open_h)) => {
                            let remaining_foldable = settled
                                .and_then(|settled_at| {
                                    let inv = state.open_inventories.get(&open_h)?;
                                    if inv.current.is_some() {
                                        return None;
                                    }
                                    let mut sorted: Vec<&str> =
                                        inv.windows.iter().map(String::as_str).collect();
                                    sorted.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
                                    Some(
                                        sorted
                                            .iter()
                                            .take_while(|k| {
                                                crate::ingest::catalog::file_bounds(k)
                                                    .is_some_and(|(_, end)| end <= settled_at)
                                            })
                                            .count(),
                                    )
                                })
                                .unwrap_or(usize::MAX);
                            open_left = open_h + HOUR_S <= now
                                || publication.windows.len() < remaining_foldable;
                        }
                        Some(PubOrigin::LostHour)
                        | Some(PubOrigin::ChangedDayHour)
                        | Some(PubOrigin::BackfillDay)
                        | None => {}
                    }
                    let revisit_floor = (next - REVISIT_S).max(floor);
                    let has_more_closed = closed.is_some_and(|c| next + HOUR_S <= c);
                    let has_more_lost = state
                        .requeued
                        .keys()
                        .any(|h| *h >= revisit_floor && *h < next && !state.hours.contains_key(h));
                    let has_more_changed = spec.catalog
                        && ctx.catalog.version == crate::ingest::catalog::VERSION
                        && ctx.catalog.days.iter().any(|(&day, day_key)| {
                            day + DAY_S > revisit_floor
                                && day < next
                                && state.catalog_days.get(&day).map(String::as_str)
                                    != Some(day_key.as_str())
                        });
                    let has_more_revisit =
                        state.revisit.is_some() || now - state.revisited_at >= REVISIT_INTERVAL_S;
                    let has_more_dirty = state.dirty.iter().any(|d| *d + DAY_S <= next);
                    let has_more_backfill = spec.catalog
                        && ctx.catalog.version == crate::ingest::catalog::VERSION
                        && ctx.has_unchecked_day_bundle(&state, day_cutoff);
                    if !held
                        && ctx.report.stopped.is_none()
                        && ctx.report.errors.is_empty()
                        && !open_left
                        && !has_more_closed
                        && !has_more_lost
                        && !has_more_changed
                        && !has_more_revisit
                        && !has_more_dirty
                        && !has_more_backfill
                    {
                        ctx.report.more_pending = false;
                    }
                }
                Ok((
                    crate::ingest::catalog::bundles::PublishOutcome::Superseded {
                        head: committed,
                        reason,
                    },
                    fresh_wm,
                )) => {
                    ctx.catalog = committed;
                    if let Some(rec) = fresh_wm {
                        *watermark_cache = Some(Some(rec));
                    }
                    runtime.admin_event(serde_json::json!({
                        "event": "catalog.bundle_publication_superseded",
                        "reason": reason,
                        "start": publication.start,
                        "publication_file": publication.file.key,
                    }));
                    if !is_active_day_file(
                        &ctx.bundles,
                        &state,
                        Some(&ctx.catalog),
                        &publication,
                        false,
                    ) {
                        state
                            .retire
                            .insert(publication.file.key.clone(), now + RETIRE_GRACE_S);
                    }
                    state.publication = None;
                    clear_closed_inventory(&mut state, &mut open_partials, &mut day_partials);
                }
                Ok((crate::ingest::catalog::bundles::PublishOutcome::Deferred, fresh_wm)) => {
                    if fresh_wm.is_none() {
                        *watermark_cache = None;
                    }
                    state.publication = Some(publication);
                    ctx.report.more_pending = true;
                }
                Err(error) if error == "catalog_bundle_not_active" => {
                    ctx.report.errors.push(error);
                    if !is_active_day_file(
                        &ctx.bundles,
                        &state,
                        Some(&ctx.catalog),
                        &publication,
                        false,
                    ) {
                        state
                            .retire
                            .insert(publication.file.key.clone(), now + RETIRE_GRACE_S);
                    }
                    state.publication = None;
                    clear_closed_inventory(&mut state, &mut open_partials, &mut day_partials);
                }
                Err(error) => {
                    ctx.report.errors.push(error);
                    state.publication = Some(publication);
                    ctx.report.more_pending = true;
                }
            }
        } else {
            state.publication = Some(publication);
        }
    }
    let has_due_cataloged_retire = state.retire.iter().any(|(key, at)| {
        *at <= ctx.now
            && key.starts_with(&ctx.bundles)
            && ctx.cataloged(key)
            && !ctx.catalog.bundle_retired.contains_key(key)
    });
    if healing
        && ctx.report.stopped.is_none()
        && (!ctx.report.more_pending || has_due_cataloged_retire)
    {
        if let Err(error) = ctx.heal(&mut state) {
            ctx.report.errors.push(error);
        }
    }
    if ctx.report.stopped != Some("wall_time") {
        ctx.delete_retired(&mut state);
    }
    let keep_from = (next - REVISIT_S).max(floor).div_euclid(DAY_S) * DAY_S - DAY_S;
    let dirty = state.dirty.clone();
    state
        .hours
        .retain(|h, _| *h >= keep_from || dirty.contains(&(h.div_euclid(DAY_S) * DAY_S)));
    state
        .open_bundles
        .retain(|h, _| *h >= keep_from || dirty.contains(&(h.div_euclid(DAY_S) * DAY_S)));
    state
        .sub_bundles
        .retain(|q, _| *q >= keep_from || dirty.contains(&(q.div_euclid(DAY_S) * DAY_S)));
    state.sub_checked_hours.retain(|h| *h >= keep_from);
    state
        .open_inventories
        .retain(|h, _| *h >= next && *h <= now + HOUR_S);
    state
        .open_capped
        .retain(|h, _| *h >= next && *h <= now + HOUR_S);
    state
        .partial_stalls
        .retain(|_, stall| stall.at >= keep_from);
    state.tree_forced.retain(|_, start| {
        *start >= keep_from || dirty.contains(&(start.div_euclid(DAY_S) * DAY_S))
    });
    if let Some(map) = open_partials {
        map.retain(|h, _| *h >= next && *h <= now + HOUR_S);
    }
    if let Some(check) = open_check_ctx.as_mut() {
        check.checks.retain(|h, _| *h >= next && *h <= now + HOUR_S);
    }
    if let Some(saved) = closed_present {
        saved.retain(|&day, _| day + DAY_S <= next && day >= keep_from);
        for (&day, hours) in &ctx.present {
            if day + DAY_S <= next && day >= keep_from {
                saved.insert(day, hours.clone());
            }
        }
        if spec.catalog {
            saved.retain(|&day, _| ctx.catalog.days.get(&day) == state.catalog_days.get(&day));
        }
    }
    state
        .days
        .retain(|d, _| *d >= keep_from || dirty.contains(d));
    state
        .day_capped
        .retain(|d, _| *d >= keep_from || dirty.contains(d));
    if let Some(map) = day_partials {
        map.retain(|d, _| *d >= keep_from || dirty.contains(d));
    }
    state
        .catalog_days
        .retain(|d, _| *d >= keep_from || dirty.contains(d));
    state
        .catalog_hours
        .retain(|h, _| *h >= keep_from || dirty.contains(&(h.div_euclid(DAY_S) * DAY_S)));
    if spec.catalog && ctx.catalog.version == crate::ingest::catalog::VERSION {
        state
            .day_counts_checked
            .retain(|d, _| ctx.catalog.day_bundles.contains_key(d));
    }
    let report = &ctx.report;
    let mut changed = state_sha256(&state)? != orig_digest;
    if lead
        && (changed
            || (report.more_pending && sibling_pending)
            || report.hours + report.days + report.partials > 0
            || report.deleted > 0)
        && state.led != now
    {
        state.led = now;
        changed = true;
    }
    let (orig_open, orig_subs, orig_hours, orig_days) = orig_bundles;
    for day in changed_bundle_days(
        [&orig_open, &orig_subs, &orig_hours, &orig_days],
        [
            &state.open_bundles,
            &state.sub_bundles,
            &state.hours,
            &state.days,
        ],
    ) {
        let _ = runtime.core_cache_purge(&bundle_list_surrogate(
            &store.service.service_id,
            spec.dataset,
            day,
        ));
    }
    let mut state_persisted = true;
    let mut wrote_state = false;
    if changed {
        let value = serde_json::to_value(&state).map_err(|_| "bundle_state_encode")?;
        if !runtime.admin_cas(state_key, record_gen.as_deref(), &value)? {
            ctx.report.cas_conflicts = ctx.report.cas_conflicts.saturating_add(1);
            if state.failed_partials != orig_failed_partials && runtime.admin_remaining_calls() >= 2
            {
                if let Ok(Some(fresh)) = runtime.admin_get(state_key) {
                    let mut merged: State = serde_json::from_value(fresh.value).unwrap_or_default();
                    if merge_failed_partials(
                        &mut merged,
                        &orig_failed_partials,
                        &state.failed_partials,
                    ) {
                        let merged_value =
                            serde_json::to_value(&merged).map_err(|_| "bundle_state_encode")?;
                        if !runtime.admin_cas(state_key, Some(&fresh.generation), &merged_value)? {
                            ctx.report.cas_conflicts = ctx.report.cas_conflicts.saturating_add(1);
                        }
                    }
                }
            }
            ctx.report.more_pending = true;
            state_persisted = false;
        }
        wrote_state = true;
    }
    if state_persisted {
        if let Some(slot) = led_out {
            *slot = Some(state.led);
        }
    }
    if state_persisted && store.service.data_reset.is_none() {
        if let Some(check) = open_check_ctx.as_mut() {
            for (hour, entry) in check.pending_cache.drain(..) {
                if hour >= next && hour <= now + HOUR_S {
                    store_open_check_cache(runtime, store.service, check.dataset, hour, &entry);
                }
            }
        }
    }
    if !wrote_state {
        if let Some(slot) = idle_out {
            *slot = Some((record_gen, state));
        }
    }
    ctx.report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
    Ok(ctx.report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::{FosRequest, FosResponse, Service};
    use crate::ingest::catalog::{Block, Day, Head, Reference, VERSION};
    use crate::ingest::worker::Output;
    use crate::setup::SetupStores;
    use std::cell::{Cell, RefCell};
    use std::time::Instant;

    const HOUR: i64 = 1_800_000_000;
    const DAY: i64 = HOUR - HOUR.rem_euclid(DAY_S);
    const WINDOWS: &str = "processed/summary/request/";
    const BUNDLES: &str = "processed/summary_bundle/request/";

    struct FakeFold {
        count: usize,
    }

    impl Fold for FakeFold {
        fn fresh(_: Unit) -> Self {
            Self { count: 0 }
        }
        fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
            self.count += 1;
            Ok(())
        }
        fn prune_state(&mut self) {}
        fn encode(&self) -> Result<Vec<u8>, String> {
            let mut out = Vec::with_capacity(PARTIAL_MAGIC.len() + 8);
            out.extend_from_slice(PARTIAL_MAGIC);
            out.extend_from_slice(&(self.count as u64).to_le_bytes());
            Ok(out)
        }
        fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
            let rest = raw
                .strip_prefix(PARTIAL_MAGIC)
                .ok_or("partial_unreadable")?;
            let bytes: [u8; 8] = rest.try_into().map_err(|_| "partial_unreadable")?;
            Ok(Self {
                count: u64::from_le_bytes(bytes) as usize,
            })
        }
        fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
            Ok(format!("bundle:{}", self.count).into_bytes())
        }
        fn layout() -> String {
            "fake".into()
        }
    }

    fn percent_decode(input: &str) -> String {
        let bytes = input.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' && i + 2 < bytes.len() {
                if let (Some(hi), Some(lo)) = (
                    (bytes[i + 1] as char).to_digit(16),
                    (bytes[i + 2] as char).to_digit(16),
                ) {
                    out.push((hi * 16 + lo) as u8);
                    i += 3;
                    continue;
                }
            }
            out.push(bytes[i]);
            i += 1;
        }
        String::from_utf8(out).expect("valid utf8 query prefix")
    }

    fn query_param(query: &str, name: &str) -> Option<String> {
        query
            .split('&')
            .find_map(|pair| pair.strip_prefix(&format!("{name}=")))
            .map(percent_decode)
    }

    struct GateRt {
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
        kv: RefCell<BTreeMap<String, crate::admin::Record>>,
        kv_reads: RefCell<Vec<String>>,
        folder_lists: Cell<u32>,
        partial_lists: Cell<u32>,
        listed_prefixes: RefCell<Vec<String>>,
        remaining: Cell<u32>,
        vcpu: Cell<u64>,
    }

    impl GateRt {
        fn new(remaining: u32) -> Self {
            Self {
                objects: RefCell::new(BTreeMap::new()),
                kv: RefCell::new(BTreeMap::new()),
                kv_reads: RefCell::new(Vec::new()),
                folder_lists: Cell::new(0),
                partial_lists: Cell::new(0),
                listed_prefixes: RefCell::new(Vec::new()),
                remaining: Cell::new(remaining),
                vcpu: Cell::new(0),
            }
        }

        fn spend(&self) -> Result<(), String> {
            let left = self
                .remaining
                .get()
                .checked_sub(1)
                .ok_or("backend_budget_exhausted")?;
            self.remaining.set(left);
            Ok(())
        }
    }

    impl SetupStores for GateRt {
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

    impl Runtime for GateRt {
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
            (HOUR + HOUR_S) as u64
        }
        fn checks(&self, _: bool) -> Result<serde_json::Value, String> {
            Ok(serde_json::Value::Null)
        }
        fn versions(&self) -> Result<serde_json::Value, String> {
            Ok(serde_json::Value::Null)
        }
        fn compute_service_id(&self) -> Option<String> {
            None
        }
        fn compute_service_version(&self) -> Option<String> {
            None
        }
        fn vcpu_ms(&self) -> u64 {
            self.vcpu.get()
        }
        fn heap_mib(&self) -> Option<u32> {
            Some(32)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining.get()
        }
        fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
            self.spend()?;
            self.kv_reads.borrow_mut().push(key.to_owned());
            Ok(self.kv.borrow().get(key).cloned())
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            self.spend()?;
            if request.method == "GET" && request.query.contains("list-type=2") {
                let prefix = query_param(request.query, "prefix").unwrap_or_default();
                self.listed_prefixes.borrow_mut().push(prefix.clone());
                if prefix.contains("partial=") {
                    self.partial_lists.set(self.partial_lists.get() + 1);
                } else {
                    self.folder_lists.set(self.folder_lists.get() + 1);
                }
                let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                for (key, body) in self.objects.borrow().iter() {
                    if key.starts_with(&prefix) {
                        xml.push_str(&format!(
                            "<Contents><Key>{key}</Key><Size>{}</Size></Contents>",
                            body.len()
                        ));
                    }
                }
                xml.push_str("</ListBucketResult>");
                return Ok(FosResponse {
                    status: 200,
                    body: xml.into_bytes(),
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            let key = request.key.trim_start_matches('/').to_owned();
            if request.method == "GET" {
                return match self.objects.borrow().get(&key).cloned() {
                    Some(body) => Ok(FosResponse {
                        status: 200,
                        body,
                        cdn_cache: None,
                        retry_after: None,
                    }),
                    None => Ok(FosResponse {
                        status: 404,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                };
            }
            if request.method == "PUT" {
                self.objects.borrow_mut().insert(key, request.body);
                return Ok(FosResponse {
                    status: 200,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            if request.method == "POST" && request.query.contains("delete") {
                let body = String::from_utf8_lossy(&request.body).into_owned();
                let mut out = String::from("<DeleteResult>");
                let mut objs = self.objects.borrow_mut();
                for part in body.split("<Key>").skip(1) {
                    if let Some((k, _)) = part.split_once("</Key>") {
                        objs.remove(k);
                        out.push_str(&format!("<Deleted><Key>{k}</Key></Deleted>"));
                    }
                }
                out.push_str("</DeleteResult>");
                return Ok(FosResponse {
                    status: 200,
                    body: out.into_bytes(),
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            Err(format!(
                "unexpected_fos:{}:{}",
                request.method, request.query
            ))
        }
        fn admin_fos_etag(
            &self,
            request: FosRequest<'_>,
        ) -> Result<(FosResponse, Option<String>), String> {
            use md5::{Digest, Md5};
            let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
            let response = self.admin_fos(request)?;
            Ok((response, Some(etag)))
        }
        fn admin_cdn_get(
            &self,
            _: &str,
            key: &str,
            _: &str,
            _: usize,
            _: std::time::Duration,
        ) -> Result<FosResponse, String> {
            self.spend()?;
            let key = key.trim_start_matches('/');
            Ok(match self.objects.borrow().get(key).cloned() {
                Some(body) => FosResponse {
                    status: 200,
                    body,
                    cdn_cache: None,
                    retry_after: None,
                },
                None => FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                },
            })
        }
    }

    fn test_service() -> Service {
        serde_json::from_value(serde_json::json!({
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

    fn make_ctx<'s, 'a, R: Runtime>(
        store: &'s Store<'a, R>,
        reserve: u32,
        catalog: Head,
    ) -> Ctx<'s, 'a, R> {
        Ctx {
            store,
            cdn_key: "cdn",
            reserve,
            windows: WINDOWS.into(),
            bundles: BUNDLES.into(),
            marker: "summary=",
            now: HOUR + HOUR_S,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog,
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        }
    }

    fn win_key(i: i64) -> String {
        format!(
            "{WINDOWS}{}summary={}-{}-p1s0-n1.parquet",
            hour_dir(HOUR),
            HOUR + i * 60,
            HOUR + (i + 1) * 60
        )
    }

    fn output(key: &str) -> Output {
        Output {
            key: key.to_owned(),
            rows: 1,
            bytes: 1,
            md5: "md5".into(),
            metadata: None,
            footer_len: None,
        }
    }

    fn put_block(
        rt: &GateRt,
        key: &str,
        generation: u64,
        previous: Option<Reference>,
        keys: &[String],
    ) {
        let block = Block {
            version: VERSION,
            service_id: "svc".into(),
            generation,
            hour: HOUR,
            previous,
            files: Vec::new(),
            summaries: keys.iter().map(|k| output(k)).collect(),
            replaces: Vec::new(),
            committed_at: BTreeMap::new(),
        };
        rt.objects
            .borrow_mut()
            .insert(key.to_owned(), serde_json::to_vec(&block).unwrap());
    }

    fn put_day(rt: &GateRt, key: &str, block_ref: Reference) {
        let day = Day {
            version: VERSION,
            service_id: Some("svc".into()),
            hours: BTreeMap::from([(HOUR, block_ref)]),
            ..Default::default()
        };
        rt.objects
            .borrow_mut()
            .insert(key.to_owned(), serde_json::to_vec(&day).unwrap());
    }

    fn completed_inventory(
        windows: BTreeSet<String>,
        closed: bool,
    ) -> crate::ingest::catalog::bundles::Inventory {
        let mut inv = crate::ingest::catalog::bundles::Inventory::new(HOUR, None, 5, None, closed);
        inv.windows = windows;
        inv
    }

    #[test]
    fn open_hour_pre_gate_skips_partial_list_without_call_budget() {
        let svc = test_service();
        let reserve = 1;
        let rt = GateRt::new(reserve + 4);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let catalog = Head {
            version: VERSION,
            generation: 5,
            ..Default::default()
        };
        let mut ctx = make_ctx(&store, reserve, catalog);
        let windows: BTreeSet<String> = (0..OPEN_BUNDLE_MIN as i64).map(win_key).collect();
        let mut state = State {
            open_inventories: BTreeMap::from([(HOUR, completed_inventory(windows, false))]),
            ..Default::default()
        };
        let mut open_partials = BTreeMap::new();
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + HOUR_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(ctx.report.stopped, Some("call_budget"));
        assert!(ctx.report.more_pending);
        assert_eq!(rt.partial_lists.get(), 0);
        assert!(open_partials.is_empty());
        assert!(serde_json::to_value(&state)
            .unwrap()
            .get("open_partials")
            .is_none());
    }

    #[test]
    fn day_pre_gates_skip_partial_list_on_vcpu_and_call_budget() {
        let svc = test_service();
        let reserve = 1;
        let block_ref = Reference {
            key: "processed/_catalog/hour-bundle.json".into(),
            generation: 5,
        };
        let catalog = Head {
            version: VERSION,
            generation: 5,
            hour_bundles: BTreeMap::from([(HOUR, block_ref.clone())]),
            ..Default::default()
        };
        let make_state = || State {
            catalog_hours: BTreeMap::from([(
                HOUR,
                (block_ref.clone(), "hour_bundle=08.parquet".into()),
            )]),
            ..Default::default()
        };

        let rt_vcpu = GateRt::new(32);
        rt_vcpu.vcpu.set(DAY_VCPU_STOP_MS);
        let store_vcpu = Store {
            runtime: &rt_vcpu,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_vcpu = make_ctx(&store_vcpu, reserve, catalog.clone());
        let mut state_vcpu = make_state();
        let step = ctx_vcpu
            .day::<FakeFold>(&mut state_vcpu, DAY, None)
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(ctx_vcpu.report.stopped, Some("vcpu"));
        assert!(ctx_vcpu.report.more_pending);
        assert_eq!(rt_vcpu.partial_lists.get(), 0);

        let rt_calls = GateRt::new(reserve + 3);
        let store_calls = Store {
            runtime: &rt_calls,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_calls = make_ctx(&store_calls, reserve, catalog);
        let mut state_calls = make_state();
        let step = ctx_calls
            .day::<FakeFold>(&mut state_calls, DAY, None)
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(ctx_calls.report.stopped, Some("call_budget"));
        assert!(ctx_calls.report.more_pending);
        assert_eq!(rt_calls.partial_lists.get(), 0);
    }

    #[test]
    fn day_bundle_coverage_records_valid_hour_window_counts_only() {
        let svc = test_service();
        let reserve = 1;
        let folder = format!("{BUNDLES}{}", day_dir(DAY));
        let h0 = DAY;
        let h1 = DAY + HOUR_S;
        let h2 = DAY + 2 * HOUR_S;
        let h3 = DAY + 3 * HOUR_S;
        let k0 = format!("{folder}hour_bundle=00-c3-n30-h0000000000000001.parquet");
        let k1 = format!("{folder}hour_bundle=01-c0-n0-h0000000000000002.parquet");
        let k2 = format!("{folder}not-a-bundle.parquet");
        let k3 = format!("{folder}open_bundle=03-1800000000000-c5-n50-h0000000000000003.parquet");
        let r0 = Reference {
            key: "processed/_catalog/hb-00.json".into(),
            generation: 5,
        };
        let r1 = Reference {
            key: "processed/_catalog/hb-01.json".into(),
            generation: 5,
        };
        let r2 = Reference {
            key: "processed/_catalog/hb-02.json".into(),
            generation: 5,
        };
        let r3 = Reference {
            key: "processed/_catalog/hb-03.json".into(),
            generation: 5,
        };
        let catalog = Head {
            version: VERSION,
            generation: 5,
            hour_bundles: BTreeMap::from([
                (h0, r0.clone()),
                (h1, r1.clone()),
                (h2, r2.clone()),
                (h3, r3.clone()),
            ]),
            ..Default::default()
        };
        let rt = GateRt::new(32);
        for key in [&k0, &k1, &k2, &k3] {
            rt.objects.borrow_mut().insert(key.clone(), b"ok".to_vec());
        }
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = make_ctx(&store, reserve, catalog);
        let mut state = State {
            catalog_hours: BTreeMap::from([
                (h0, (r0, k0)),
                (h1, (r1, k1)),
                (h2, (r2, k2)),
                (h3, (r3, k3)),
            ]),
            ..Default::default()
        };
        let step = ctx.day::<FakeFold>(&mut state, DAY, None).unwrap();
        assert!(matches!(step, Step::Pending));
        let pub_cov = ctx.publication.expect("day bundle publication");
        assert_eq!(pub_cov.hours.len(), 4);
        assert_eq!(pub_cov.hour_window_counts, BTreeMap::from([(h0, 3)]));
        let json = serde_json::to_value(&pub_cov).unwrap();
        assert_eq!(
            json["hour_window_counts"],
            serde_json::Value::Object(serde_json::Map::from_iter([(
                h0.to_string(),
                serde_json::json!(3)
            )]))
        );
    }

    #[test]
    fn hour_pre_gate_skips_partial_list_without_call_budget() {
        let svc = test_service();
        let reserve = 1;
        let rt = GateRt::new(reserve + 3);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let catalog = Head {
            version: VERSION,
            generation: 5,
            ..Default::default()
        };
        let mut ctx = make_ctx(&store, reserve, catalog);
        ctx.present.insert(DAY, BTreeSet::from([HOUR]));
        let windows = BTreeSet::from([win_key(0)]);
        let mut state = State {
            inventory: Some(completed_inventory(windows, true)),
            ..Default::default()
        };
        let step = ctx.hour::<FakeFold>(&mut state, HOUR, None).unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(ctx.report.stopped, Some("call_budget"));
        assert!(ctx.report.more_pending);
        assert_eq!(rt.partial_lists.get(), 0);
    }

    #[test]
    fn open_hour_caches_open_partials_clears_on_vanished_and_hour_close_relists() {
        let svc = test_service();
        let rt = GateRt::new(64);
        let batch1: Vec<String> = (0..24).map(win_key).collect();
        for key in &batch1 {
            rt.objects.borrow_mut().insert(key.clone(), b"w".to_vec());
        }
        let blk1_key = "processed/_catalog/blk-1.json".to_owned();
        let day_key = "processed/_catalog/day-1.json".to_owned();
        put_block(&rt, &blk1_key, 5, None, &batch1);
        put_day(
            &rt,
            &day_key,
            Reference {
                key: blk1_key.clone(),
                generation: 5,
            },
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let catalog = Head {
            version: VERSION,
            generation: 5,
            days: BTreeMap::from([(DAY, day_key.clone())]),
            ..Default::default()
        };
        let mut ctx = make_ctx(&store, 1, catalog);
        let mut state = State::default();
        let mut open_partials = BTreeMap::new();
        assert!(serde_json::to_value(&state)
            .unwrap()
            .get("open_partials")
            .is_none());

        // Turn 1: cache miss lists once and stores partial=c16 in pass-local cache.
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + HOUR_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 1);
        let cached_after_1 = open_partials.get(&HOUR).cloned().unwrap();
        assert_eq!(cached_after_1.len(), 1);
        assert!(cached_after_1[0].key.contains("partial=c16-"));
        assert_eq!(
            cached_after_1[0].size,
            Some(rt.objects.borrow()[&cached_after_1[0].key].len() as u64)
        );
        assert!(serde_json::to_value(&state)
            .unwrap()
            .get("open_partials")
            .is_none());

        // Turn 2: reuses cached partial=c16 with zero partial= LISTs and updates cache to c24.
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        ctx.publication = None;
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + HOUR_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 1);
        let cached_after_2 = open_partials.get(&HOUR).cloned().unwrap();
        assert_eq!(cached_after_2.len(), 1);
        assert!(cached_after_2[0].key.contains("partial=c24-"));
        assert_eq!(
            cached_after_2[0].size,
            Some(rt.objects.borrow()[&cached_after_2[0].key].len() as u64)
        );

        // Turn 3: partial_vanished clears open_partials[&HOUR] without re-listing in this turn.
        rt.objects.borrow_mut().remove(&cached_after_2[0].key);
        let batch2: Vec<String> = (24..30).map(win_key).collect();
        for key in &batch2 {
            rt.objects.borrow_mut().insert(key.clone(), b"w".to_vec());
        }
        let blk2_key = "processed/_catalog/blk-2.json".to_owned();
        let day2_key = "processed/_catalog/day-2.json".to_owned();
        put_block(
            &rt,
            &blk2_key,
            6,
            Some(Reference {
                key: blk1_key,
                generation: 5,
            }),
            &batch2,
        );
        put_day(
            &rt,
            &day2_key,
            Reference {
                key: blk2_key,
                generation: 6,
            },
        );
        ctx.catalog.generation = 6;
        ctx.catalog.days.insert(DAY, day2_key);
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        ctx.publication = None;
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + HOUR_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 1);
        assert!(ctx.report.errors.is_empty(), "{:?}", ctx.report.errors);
        assert!(!open_partials.contains_key(&HOUR));

        // Turn 4: cleared entry forces a fresh partial= LIST and repopulates open_partials.
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        ctx.publication = None;
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + HOUR_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 2);
        assert!(open_partials.contains_key(&HOUR));

        // Hour close always runs partial= LIST and reclaims orphans.
        let orphan = format!(
            "{WINDOWS}{}partial=c1-n1-h0000000000000000.parquet",
            hour_dir(HOUR)
        );
        rt.objects
            .borrow_mut()
            .insert(orphan.clone(), b"orphan".to_vec());
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        ctx.publication = None;
        let step = ctx.hour::<FakeFold>(&mut state, HOUR, None).unwrap();
        assert!(matches!(step, Step::Pending));
        assert!(ctx.publication.is_some());
        assert_eq!(ctx.report.hours, 1);
        assert_eq!(rt.partial_lists.get(), 3);
        assert!(!rt.objects.borrow().contains_key(&orphan));
    }

    #[test]
    fn open_hour_partial_unreadable_prunes_cached_key() {
        let svc = test_service();
        let rt = GateRt::new(64);
        let windows: Vec<String> = (0..6).map(win_key).collect();
        for key in &windows {
            rt.objects.borrow_mut().insert(key.clone(), b"w".to_vec());
        }
        let names: Vec<&str> = windows.iter().map(|k| file_name(k)).collect();
        let layout = FakeFold::layout();
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let bad_fp = partial_fp(&layout, names[..5].iter().copied());
        let bad_key = format!("{folder}partial=c5-n5-h{bad_fp:016x}.parquet");
        let good_fp = partial_fp(&layout, names[..4].iter().copied());
        let good_key = format!("{folder}partial=c4-n4-h{good_fp:016x}.parquet");
        let good_body = FakeFold { count: 4 }.encode().unwrap();
        let good_size = good_body.len() as u64;
        rt.objects
            .borrow_mut()
            .insert(bad_key.clone(), b"corrupt".to_vec());
        rt.objects.borrow_mut().insert(good_key.clone(), good_body);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let catalog = Head {
            version: VERSION,
            generation: 5,
            ..Default::default()
        };
        let mut ctx = make_ctx(&store, 1, catalog);
        let mut state = State {
            open_inventories: BTreeMap::from([(
                HOUR,
                completed_inventory(windows.into_iter().collect(), false),
            )]),
            ..Default::default()
        };
        let mut open_partials = BTreeMap::from([(
            HOUR,
            vec![
                CachedPartial::new(bad_key.clone(), b"corrupt".len() as u64),
                CachedPartial::new(good_key, good_size),
            ],
        )]);
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + HOUR_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 0);
        assert_eq!(ctx.report.discarded, 1);
        assert!(!rt.objects.borrow().contains_key(&bad_key));
        let cached = open_partials.get(&HOUR).unwrap();
        assert_eq!(cached.len(), 1);
        assert!(cached[0].key.contains("partial=c6-"));
        assert_eq!(
            cached[0].size,
            Some(rt.objects.borrow()[&cached[0].key].len() as u64)
        );
    }

    #[test]
    fn non_catalog_open_hour_skips_on_same_marker_and_relists_on_change_or_settle() {
        let svc = test_service();
        let rt = GateRt::new(64);
        for i in 0..OPEN_BUNDLE_MIN as i64 {
            rt.objects.borrow_mut().insert(win_key(i), b"w".to_vec());
        }
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = make_ctx(&store, 1, Head::default());
        let mut state = State::default();
        let mut checks = BTreeMap::new();
        let mut check_ctx = OpenCheckCtx {
            dataset: CMCD_TABLE,
            checks: &mut checks,
            marker: Some("run-1".into()),
            rum_watermark_loaded: true,
            pending_cache: Vec::new(),
        };

        // 6 windows ending at HOUR+60..=HOUR+360; index 0 + OPEN_BUNDLE_MIN - 1 = 5 ends at HOUR+360.
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 300,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 1);
        assert_eq!(
            check_ctx.checks.get(&HOUR),
            Some(&OpenCheck {
                marker: "run-1".into(),
                next_settle_at: Some(HOUR + 360),
            })
        );

        // Same marker and settled < next_settle_at skips LIST completely.
        rt.remaining.set(64);
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 359,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 1);

        // Same marker and settled == next_settle_at re-lists and builds open_bundle=c6.
        rt.remaining.set(64);
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 360,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 2);
        assert_eq!(open_bundle_covered(&state, HOUR, OPEN_BUNDLE_MIN), 6);
        assert_eq!(
            check_ctx.checks.get(&HOUR),
            Some(&OpenCheck {
                marker: "run-1".into(),
                next_settle_at: None,
            })
        );

        // Same marker and next_settle_at == None skips even when settled advances.
        rt.remaining.set(64);
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 720,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 2);

        // Marker change re-lists; with open_covered=6 and 12 windows, index 6 + 6 - 1 = 11 ends at HOUR+720.
        for i in OPEN_BUNDLE_MIN as i64..(2 * OPEN_BUNDLE_MIN) as i64 {
            rt.objects.borrow_mut().insert(win_key(i), b"w".to_vec());
        }
        check_ctx.marker = Some("run-2".into());
        rt.remaining.set(64);
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 719,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 3);
        assert_eq!(
            check_ctx.checks.get(&HOUR),
            Some(&OpenCheck {
                marker: "run-2".into(),
                next_settle_at: Some(HOUR + 720),
            })
        );

        // Same marker below HOUR+720 skips, then settled == HOUR+720 re-lists and advances to c12.
        rt.remaining.set(64);
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 719,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 3);

        rt.remaining.set(64);
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 720,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 4);
        assert_eq!(open_bundle_covered(&state, HOUR, 2 * OPEN_BUNDLE_MIN), 12);
        assert!(rt.kv_reads.borrow().is_empty());

        // Closing the hour unconditionally lists regardless of cached OpenCheck.
        ctx.present.insert(DAY, BTreeSet::from([HOUR]));
        rt.remaining.set(64);
        let step = ctx.hour::<FakeFold>(&mut state, HOUR, None).unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 5);
    }

    #[test]
    fn non_catalog_open_hour_rum_marker_pending_and_missing_watermark() {
        let rum_wm_key = crate::ingest::watermark_key(crate::ingest::rum::STREAM);
        let mut seqs_a = serde_json::Map::new();
        seqs_a.insert("client_vitals".into(), serde_json::json!(2));
        seqs_a.insert("client_errors".into(), serde_json::json!(5));
        let mut seqs_b = serde_json::Map::new();
        seqs_b.insert("client_errors".into(), serde_json::json!(5));
        seqs_b.insert("client_vitals".into(), serde_json::json!(2));
        let rec_a = crate::admin::Record {
            generation: "1".into(),
            value: serde_json::json!({
                crate::ingest::compaction::RUM_TABLE_SEQS_FIELD: seqs_a,
                "run_id": "r1",
            }),
        };
        let rec_b = crate::admin::Record {
            generation: "2".into(),
            value: serde_json::json!({
                crate::ingest::compaction::RUM_TABLE_SEQS_FIELD: seqs_b,
                "run_id": "r2",
            }),
        };
        assert_eq!(rum_marker(Some(&rec_a)), rum_marker(Some(&rec_b)));
        let rec_legacy = crate::admin::Record {
            generation: "3".into(),
            value: serde_json::json!({ "run_id": "legacy-1" }),
        };
        assert_eq!(
            rum_marker(Some(&rec_legacy)).as_deref(),
            Some("run:legacy-1")
        );
        assert_eq!(
            request_marker(Some(&rec_legacy)).as_deref(),
            Some("legacy-1")
        );
        assert_eq!(
            request_marker(Some(&crate::admin::Record {
                generation: "4".into(),
                value: serde_json::json!({ "run_id": "" }),
            })),
            None
        );

        let svc = test_service();
        let rt = GateRt::new(64);
        rt.objects.borrow_mut().insert(win_key(0), b"w".to_vec());
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = make_ctx(&store, 1, Head::default());
        let mut state = State::default();

        // Missing ingest:rum:watermark reads KV once per pass, never skips, and never inserts.
        let mut checks = BTreeMap::new();
        let mut check_ctx = OpenCheckCtx {
            dataset: RUM_TABLE,
            checks: &mut checks,
            marker: None,
            rum_watermark_loaded: false,
            pending_cache: Vec::new(),
        };
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 60,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(
            rt.kv_reads.borrow().as_slice(),
            std::slice::from_ref(&rum_wm_key)
        );
        assert_eq!(rt.folder_lists.get(), 1);
        assert!(check_ctx.checks.is_empty());

        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 60,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.kv_reads.borrow().len(), 1);
        assert_eq!(rt.folder_lists.get(), 2);
        assert!(check_ctx.checks.is_empty());

        // Present rum_table_seqs caches on matching marker and re-lists on seq change.
        rt.kv.borrow_mut().insert(rum_wm_key.clone(), rec_a);
        let mut check_ctx = OpenCheckCtx {
            dataset: RUM_TABLE,
            checks: &mut checks,
            marker: None,
            rum_watermark_loaded: false,
            pending_cache: Vec::new(),
        };
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 60,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 3);
        assert!(check_ctx.checks.contains_key(&HOUR));

        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 60,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 3);

        rt.kv.borrow_mut().insert(
            rum_wm_key,
            crate::admin::Record {
                generation: "5".into(),
                value: serde_json::json!({
                    crate::ingest::compaction::RUM_TABLE_SEQS_FIELD: {
                        "client_errors": 5,
                        "client_vitals": 3,
                    }
                }),
            },
        );
        let mut check_ctx = OpenCheckCtx {
            dataset: RUM_TABLE,
            checks: &mut checks,
            marker: None,
            rum_watermark_loaded: false,
            pending_cache: Vec::new(),
        };
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 60,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 4);

        // Step::Pending clears any stale entry and does not record a new OpenCheck.
        for i in 1..OPEN_BUNDLE_MIN as i64 {
            rt.objects.borrow_mut().insert(win_key(i), b"w".to_vec());
        }
        checks.insert(
            HOUR,
            OpenCheck {
                marker: "stale".into(),
                next_settle_at: None,
            },
        );
        rt.remaining.set(ctx.reserve + 3);
        let mut check_ctx = OpenCheckCtx {
            dataset: CMCD_TABLE,
            checks: &mut checks,
            marker: Some("run-pending".into()),
            rum_watermark_loaded: true,
            pending_cache: Vec::new(),
        };
        let step = ctx
            .open_hour_with_check::<FakeFold>(
                &mut state,
                HOUR,
                HOUR + 360,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert!(check_ctx.checks.is_empty());
    }

    struct RunRt {
        kv: RefCell<BTreeMap<String, (u64, serde_json::Value)>>,
        kv_reads: RefCell<Vec<String>>,
        cas_keys: RefCell<Vec<String>>,
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
        folder_lists: Cell<u32>,
        partial_lists: Cell<u32>,
        listed_prefixes: RefCell<Vec<String>>,
        remaining: Cell<u32>,
        vcpu: Cell<u64>,
        vcpu_on_put: Cell<Option<u64>>,
        purged_tags: RefCell<Vec<String>>,
        now_s: u64,
    }

    impl RunRt {
        fn new(now_s: u64, remaining: u32) -> Self {
            Self {
                kv: RefCell::new(BTreeMap::new()),
                kv_reads: RefCell::new(Vec::new()),
                cas_keys: RefCell::new(Vec::new()),
                objects: RefCell::new(BTreeMap::new()),
                folder_lists: Cell::new(0),
                partial_lists: Cell::new(0),
                listed_prefixes: RefCell::new(Vec::new()),
                remaining: Cell::new(remaining),
                vcpu: Cell::new(0),
                vcpu_on_put: Cell::new(None),
                purged_tags: RefCell::new(Vec::new()),
                now_s,
            }
        }

        fn spend(&self) -> Result<(), String> {
            let left = self
                .remaining
                .get()
                .checked_sub(1)
                .ok_or("backend_budget_exhausted")?;
            self.remaining.set(left);
            Ok(())
        }
    }

    impl SetupStores for RunRt {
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

    impl Runtime for RunRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, name: &str) -> Result<Option<String>, String> {
            Ok(match name {
                "cdn_key" => Some("cdn".into()),
                "ak" => Some("access".into()),
                "sk" => Some("secret".into()),
                _ => None,
            })
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            self.now_s
        }
        fn checks(&self, _: bool) -> Result<serde_json::Value, String> {
            Ok(serde_json::json!({}))
        }
        fn versions(&self) -> Result<serde_json::Value, String> {
            Ok(serde_json::json!({}))
        }
        fn compute_service_id(&self) -> Option<String> {
            None
        }
        fn compute_service_version(&self) -> Option<String> {
            None
        }
        fn vcpu_ms(&self) -> u64 {
            self.vcpu.get()
        }
        fn heap_mib(&self) -> Option<u32> {
            Some(32)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining.get()
        }
        fn core_cache_purge(&self, surrogate: &str) -> Result<(), crate::shell::CoreCacheError> {
            self.purged_tags.borrow_mut().push(surrogate.to_owned());
            Ok(())
        }
        fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
            self.spend()?;
            self.kv_reads.borrow_mut().push(key.to_owned());
            Ok(self
                .kv
                .borrow()
                .get(key)
                .map(|(g, v)| crate::admin::Record {
                    generation: g.to_string(),
                    value: v.clone(),
                }))
        }
        fn admin_cas(
            &self,
            key: &str,
            expected: Option<&str>,
            value: &serde_json::Value,
        ) -> Result<bool, String> {
            self.spend()?;
            let mut kv = self.kv.borrow_mut();
            let current = kv.get(key).map(|(g, _)| g.to_string());
            if current.as_deref() != expected {
                return Ok(false);
            }
            let next_gen = kv.get(key).map_or(1, |(g, _)| g + 1);
            kv.insert(key.to_owned(), (next_gen, value.clone()));
            self.cas_keys.borrow_mut().push(key.to_owned());
            Ok(true)
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            self.spend()?;
            if request.method == "GET" && request.query.contains("list-type=2") {
                let prefix = query_param(request.query, "prefix").unwrap_or_default();
                self.listed_prefixes.borrow_mut().push(prefix.clone());
                if prefix.contains("partial=") {
                    self.partial_lists.set(self.partial_lists.get() + 1);
                } else {
                    self.folder_lists.set(self.folder_lists.get() + 1);
                }
                let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                for (key, body) in self.objects.borrow().iter() {
                    if key.starts_with(&prefix) {
                        xml.push_str(&format!(
                            "<Contents><Key>{key}</Key><Size>{}</Size></Contents>",
                            body.len()
                        ));
                    }
                }
                xml.push_str("</ListBucketResult>");
                return Ok(FosResponse {
                    status: 200,
                    body: xml.into_bytes(),
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            let key = request.key.trim_start_matches('/').to_owned();
            if request.method == "GET" {
                return match self.objects.borrow().get(&key).cloned() {
                    Some(body) => Ok(FosResponse {
                        status: 200,
                        body,
                        cdn_cache: None,
                        retry_after: None,
                    }),
                    None => Ok(FosResponse {
                        status: 404,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                };
            }
            if request.method == "PUT" {
                if let Some(v) = self.vcpu_on_put.get() {
                    self.vcpu.set(v);
                }
                self.objects.borrow_mut().insert(key, request.body);
                return Ok(FosResponse {
                    status: 200,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            if request.method == "POST" && request.query.contains("delete") {
                let body = String::from_utf8_lossy(&request.body).into_owned();
                let mut out = String::from("<DeleteResult>");
                let mut objs = self.objects.borrow_mut();
                for part in body.split("<Key>").skip(1) {
                    if let Some((k, _)) = part.split_once("</Key>") {
                        objs.remove(k);
                        out.push_str(&format!("<Deleted><Key>{k}</Key></Deleted>"));
                    }
                }
                out.push_str("</DeleteResult>");
                return Ok(FosResponse {
                    status: 200,
                    body: out.into_bytes(),
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            Err(format!(
                "unexpected_fos:{}:{}",
                request.method, request.query
            ))
        }
        fn admin_fos_etag(
            &self,
            request: FosRequest<'_>,
        ) -> Result<(FosResponse, Option<String>), String> {
            use md5::{Digest, Md5};
            let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
            let response = self.admin_fos(request)?;
            Ok((response, Some(etag)))
        }
        fn admin_cdn_get(
            &self,
            _: &str,
            key: &str,
            _: &str,
            _: usize,
            _: std::time::Duration,
        ) -> Result<FosResponse, String> {
            self.spend()?;
            let key = key.trim_start_matches('/');
            Ok(match self.objects.borrow().get(key).cloned() {
                Some(body) => FosResponse {
                    status: 200,
                    body,
                    cdn_cache: None,
                    retry_after: None,
                },
                None => FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                },
            })
        }
    }

    fn seed_closed_hour_run(rt: &RunRt, now_s: i64, hour: i64) -> crate::admin::Record {
        let day = hour.div_euclid(DAY_S) * DAY_S;
        let wkey = format!(
            "{WINDOWS}{}summary={}-{}-p1s0-n1.parquet",
            hour_dir(hour),
            hour,
            hour + 60
        );
        rt.objects.borrow_mut().insert(wkey.clone(), b"w".to_vec());
        let blk_key = "processed/_catalog/blk-1.json".to_owned();
        let day_key = "processed/_catalog/day-1.json".to_owned();
        let block = Block {
            version: VERSION,
            service_id: "svc".into(),
            generation: 1,
            hour,
            previous: None,
            files: Vec::new(),
            summaries: vec![output(&wkey)],
            replaces: Vec::new(),
            committed_at: BTreeMap::new(),
        };
        let day_idx = Day {
            version: VERSION,
            service_id: Some("svc".into()),
            hours: BTreeMap::from([(
                hour,
                Reference {
                    key: blk_key.clone(),
                    generation: 1,
                },
            )]),
            summary_counts: BTreeMap::from([(hour, 1)]),
            ..Default::default()
        };
        rt.objects
            .borrow_mut()
            .insert(blk_key, serde_json::to_vec(&block).unwrap());
        rt.objects
            .borrow_mut()
            .insert(day_key.clone(), serde_json::to_vec(&day_idx).unwrap());
        let head = Head {
            version: VERSION,
            generation: 1,
            recent: vec![crate::ingest::catalog::Event {
                cursor: String::new(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, day_key.clone())]),
            ..Default::default()
        };
        let dt = time::OffsetDateTime::from_unix_timestamp(now_s).unwrap();
        let raw_key = format!(
            "raw/request/year={:04}/month={:02}/day={:02}/hour={:02}/minute={:02}/a.gz",
            dt.year(),
            u8::from(dt.month()),
            dt.day(),
            dt.hour(),
            dt.minute(),
        );
        let wm_val = serde_json::json!({
            "key": raw_key,
            "catalog": head,
        });
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.to_owned(), (1, wm_val.clone()));
        rt.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    next_hour: Some(hour),
                    revisited_at: now_s,
                    catalog_days: BTreeMap::from([(day, day_key)]),
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        crate::admin::Record {
            generation: "1".into(),
            value: wm_val,
        }
    }

    fn run_request_fake(
        store: &Store<'_, RunRt>,
        lead: bool,
        watermark: &mut Option<Option<crate::admin::Record>>,
        pass: DatasetPass<'_>,
    ) -> BundleReport {
        let scope = scope(store.service);
        run::<RunRt, FakeFold>(
            store,
            "cdn",
            1,
            None,
            lead,
            watermark,
            Spec {
                dataset: TABLE,
                windows: summary::summary_prefix(&scope, TABLE),
                bundles: bundle_prefix(&scope, TABLE),
                marker: "summary=",
                state_key: STATE_KEY,
                catalog: true,
                caller: "cron:summary_bundle",
                pass,
            },
        )
        .unwrap()
    }

    #[test]
    fn inline_publish_commits_before_state_cas_and_defers_when_unadmitted() {
        let svc = test_service();
        let now_s = HOUR + HOUR_S + 1200;

        // Case A: inline publish commits WATERMARK_KEY, clears publication and more_pending,
        // advances next_hour, clears open_partials for the closed hour, and skips re-reading WM.
        let rt = RunRt::new(now_s as u64, 64);
        let wm_rec = seed_closed_hour_run(&rt, now_s, HOUR);
        let mut wm_cache = Some(Some(wm_rec));
        let mut open_partials = BTreeMap::from([(
            HOUR,
            vec![CachedPartial::new("stale-partial".to_owned(), 1)],
        )]);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let report = run_request_fake(
            &store,
            false,
            &mut wm_cache,
            DatasetPass {
                open_partials: Some(&mut open_partials),
                ..DatasetPass::default()
            },
        );
        assert_eq!(report.hours, 1);
        assert!(!report.more_pending);
        assert!(wm_cache.is_none());
        assert!(!open_partials.contains_key(&HOUR));
        assert!(rt
            .kv_reads
            .borrow()
            .iter()
            .all(|k| k.as_str() != WATERMARK_KEY));
        let saved_state: State =
            serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert!(saved_state.publication.is_none());
        assert_eq!(saved_state.next_hour, Some(HOUR + HOUR_S));
        assert!(saved_state.hours.contains_key(&HOUR));
        let head = crate::ingest::catalog::head(&rt.kv.borrow()[WATERMARK_KEY].1).unwrap();
        assert!(head.hour_bundles.contains_key(&HOUR));

        // Case B: vcpu hitting VCPU_STOP_MS during build defers publication into state.publication.
        let rt2 = RunRt::new(now_s as u64, 64);
        let wm_rec2 = seed_closed_hour_run(&rt2, now_s, HOUR);
        rt2.vcpu_on_put.set(Some(VCPU_STOP_MS));
        let mut wm_cache2 = Some(Some(wm_rec2));
        let store2 = Store {
            runtime: &rt2,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let rep2 = run_request_fake(&store2, false, &mut wm_cache2, DatasetPass::default());
        assert!(rep2.more_pending);
        let deferred_state: State =
            serde_json::from_value(rt2.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert!(deferred_state.publication.is_some());

        // Case C: retrying deferred publication with watermark_cache skips both WATERMARK_KEY
        // reads and skips cleanup after CAS (due retired entry remains untouched).
        let due_retired = format!("{BUNDLES}{}open_bundle=08-due.parquet", day_dir(DAY));
        {
            let mut kv = rt2.kv.borrow_mut();
            let entry = kv.get_mut(WATERMARK_KEY).unwrap();
            let mut h = crate::ingest::catalog::head(&entry.1).unwrap();
            h.bundle_retired.insert(due_retired.clone(), 1);
            entry.1["catalog"] = serde_json::to_value(h).unwrap();
        }
        rt2.objects
            .borrow_mut()
            .insert(due_retired.clone(), b"old".to_vec());
        rt2.vcpu.set(0);
        rt2.vcpu_on_put.set(None);
        rt2.kv_reads.borrow_mut().clear();
        let fresh_wm2 = crate::admin::Record {
            generation: rt2.kv.borrow()[WATERMARK_KEY].0.to_string(),
            value: rt2.kv.borrow()[WATERMARK_KEY].1.clone(),
        };
        let mut wm_cache3 = Some(Some(fresh_wm2));
        let mut open_partials3 = BTreeMap::from([(
            HOUR,
            vec![CachedPartial::new("stale-partial".to_owned(), 1)],
        )]);
        let rep3 = run_request_fake(
            &store2,
            false,
            &mut wm_cache3,
            DatasetPass {
                open_partials: Some(&mut open_partials3),
                ..DatasetPass::default()
            },
        );
        assert!(rep3.errors.is_empty(), "{:?}", rep3.errors);
        assert!(rt2
            .kv_reads
            .borrow()
            .iter()
            .all(|k| k.as_str() != WATERMARK_KEY));
        assert!(rt2.objects.borrow().contains_key(&due_retired));
        assert!(!open_partials3.contains_key(&HOUR));
        let after_retry: State =
            serde_json::from_value(rt2.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert!(after_retry.publication.is_none());
        let head_after = crate::ingest::catalog::head(&rt2.kv.borrow()[WATERMARK_KEY].1).unwrap();
        assert!(head_after.hour_bundles.contains_key(&HOUR));
    }

    #[test]
    fn open_partials_alone_writes_no_state_and_led_gates_on_sibling_pending() {
        let svc = test_service();
        let now_s = HOUR + 1200;
        let setup = |rt: &RunRt| -> crate::admin::Record {
            let windows: BTreeSet<String> = (0..OPEN_BUNDLE_MIN as i64).map(win_key).collect();
            let head = Head {
                version: VERSION,
                generation: 1,
                recent: vec![crate::ingest::catalog::Event {
                    cursor: String::new(),
                    generation: 1,
                    committed_at: None,
                    manifest: None,
                }],
                ..Default::default()
            };
            let dt = time::OffsetDateTime::from_unix_timestamp(now_s).unwrap();
            let raw_key = format!(
                "raw/request/year={:04}/month={:02}/day={:02}/hour={:02}/minute={:02}/a.gz",
                dt.year(),
                u8::from(dt.month()),
                dt.day(),
                dt.hour(),
                dt.minute(),
            );
            let wm_val = serde_json::json!({ "key": raw_key, "catalog": head });
            rt.kv
                .borrow_mut()
                .insert(WATERMARK_KEY.to_owned(), (1, wm_val.clone()));
            rt.kv.borrow_mut().insert(
                STATE_KEY.to_owned(),
                (
                    1,
                    serde_json::to_value(State {
                        next_hour: Some(HOUR),
                        revisited_at: now_s,
                        healed: now_s,
                        open_inventories: BTreeMap::from([(
                            HOUR,
                            completed_inventory(windows, false),
                        )]),
                        ..State::default()
                    })
                    .unwrap(),
                ),
            );
            crate::admin::Record {
                generation: "1".into(),
                value: wm_val,
            }
        };

        // Start with 8 calls: 1 STATE_KEY GET (7 left), 1 partial= LIST (6 left), then
        // build_with_sizes_inner defers at room(10) -> !changed && more_pending.
        // sibling_pending == false: open_partials populated, no STATE_KEY CAS.
        let rt = RunRt::new(now_s as u64, 8);
        let wm_rec = setup(&rt);
        let mut wm_cache = Some(Some(wm_rec));
        let mut open_partials = BTreeMap::new();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let rep = run_request_fake(
            &store,
            true,
            &mut wm_cache,
            DatasetPass {
                open_partials: Some(&mut open_partials),
                sibling_pending: false,
                ..DatasetPass::default()
            },
        );
        assert!(rep.more_pending);
        assert!(open_partials.contains_key(&HOUR));
        assert!(rt.cas_keys.borrow().is_empty());

        // sibling_pending == true with same !changed && more_pending stamps led = now.
        let rt2 = RunRt::new(now_s as u64, 8);
        let wm_rec2 = setup(&rt2);
        let mut wm_cache2 = Some(Some(wm_rec2));
        let mut open_partials2 = BTreeMap::new();
        let store2 = Store {
            runtime: &rt2,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let rep2 = run_request_fake(
            &store2,
            true,
            &mut wm_cache2,
            DatasetPass {
                open_partials: Some(&mut open_partials2),
                sibling_pending: true,
                ..DatasetPass::default()
            },
        );
        assert!(rep2.more_pending);
        assert_eq!(*rt2.cas_keys.borrow(), vec![STATE_KEY.to_owned()]);
        assert_eq!(
            rt2.kv.borrow()[STATE_KEY].1["led"],
            serde_json::json!(now_s)
        );
    }

    #[test]
    fn revisit_skips_unchanged_catalog_days_and_checks_missing_hour_bundle() {
        let svc = test_service();
        let now_s = HOUR + HOUR_S + 300;
        let run_case = |with_day: bool, with_hour: bool, with_catalog_hour: bool| -> (u32, i64) {
            let rt = RunRt::new(now_s as u64, 32);
            let mut days = BTreeMap::new();
            let mut catalog_days = BTreeMap::new();
            if with_day {
                let day_key = "processed/_catalog/day-1.json".to_owned();
                rt.objects.borrow_mut().insert(
                    day_key.clone(),
                    serde_json::to_vec(&Day {
                        version: VERSION,
                        service_id: Some("svc".into()),
                        hours: BTreeMap::from([(
                            HOUR,
                            Reference {
                                key: "processed/_catalog/blk-1.json".into(),
                                generation: 1,
                            },
                        )]),
                        summary_counts: BTreeMap::from([(HOUR, 1)]),
                        ..Default::default()
                    })
                    .unwrap(),
                );
                days.insert(DAY, day_key.clone());
                catalog_days.insert(DAY, day_key);
            }
            let mut hour_bundles = BTreeMap::new();
            if with_catalog_hour {
                hour_bundles.insert(
                    HOUR,
                    Reference {
                        key: "processed/_catalog/h1.json".into(),
                        generation: 1,
                    },
                );
            }
            let mut hours = BTreeMap::new();
            if with_hour {
                hours.insert(
                    HOUR,
                    format!("{BUNDLES}{}hour_bundle=08-c1-n1-h1.parquet", day_dir(DAY)),
                );
            }
            let head = Head {
                version: VERSION,
                generation: 1,
                recent: vec![crate::ingest::catalog::Event {
                    cursor: String::new(),
                    generation: 1,
                    committed_at: None,
                    manifest: None,
                }],
                days,
                hour_bundles,
                ..Default::default()
            };
            let wm_val = serde_json::json!({ "key": "", "catalog": head });
            rt.kv
                .borrow_mut()
                .insert(WATERMARK_KEY.to_owned(), (1, wm_val.clone()));
            rt.kv.borrow_mut().insert(
                STATE_KEY.to_owned(),
                (
                    1,
                    serde_json::to_value(State {
                        next_hour: Some(HOUR + HOUR_S),
                        revisited_at: 0,
                        healed: now_s,
                        hours,
                        catalog_days,
                        ..State::default()
                    })
                    .unwrap(),
                ),
            );
            let mut wm_cache = Some(Some(crate::admin::Record {
                generation: "1".into(),
                value: wm_val,
            }));
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let _ = run_request_fake(&store, false, &mut wm_cache, DatasetPass::default());
            let revisited_at = rt.kv.borrow()[STATE_KEY].1["revisited_at"]
                .as_i64()
                .unwrap();
            (rt.partial_lists.get(), revisited_at)
        };

        // Bundled + listed in unchanged catalog day -> skip.
        assert_eq!(run_case(true, true, true), (0, now_s));
        // Empty unchanged catalog day with no bundle -> skip.
        assert_eq!(run_case(false, false, false), (0, now_s));
        // Bundled locally but missing from catalog.hour_bundles -> must still check hour.
        let rt = RunRt::new(now_s as u64, 32);
        let wkey = win_key(0);
        rt.objects.borrow_mut().insert(wkey.clone(), b"w".to_vec());
        let blk_key = "processed/_catalog/blk-1.json".to_owned();
        let day_key = "processed/_catalog/day-1.json".to_owned();
        rt.objects.borrow_mut().insert(
            blk_key.clone(),
            serde_json::to_vec(&Block {
                version: VERSION,
                service_id: "svc".into(),
                generation: 1,
                hour: HOUR,
                previous: None,
                files: Vec::new(),
                summaries: vec![output(&wkey)],
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            })
            .unwrap(),
        );
        rt.objects.borrow_mut().insert(
            day_key.clone(),
            serde_json::to_vec(&Day {
                version: VERSION,
                service_id: Some("svc".into()),
                hours: BTreeMap::from([(
                    HOUR,
                    Reference {
                        key: blk_key,
                        generation: 1,
                    },
                )]),
                summary_counts: BTreeMap::from([(HOUR, 1)]),
                ..Default::default()
            })
            .unwrap(),
        );
        let wm_val = serde_json::json!({
            "key": "",
            "catalog": Head {
                version: VERSION,
                generation: 1,
                recent: vec![crate::ingest::catalog::Event {
                    cursor: String::new(),
                    generation: 1,
                    committed_at: None,
                    manifest: None,
                }],
                days: BTreeMap::from([(DAY, day_key.clone())]),
                ..Default::default()
            },
        });
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.to_owned(), (1, wm_val.clone()));
        rt.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    next_hour: Some(HOUR + HOUR_S),
                    revisited_at: 0,
                    healed: now_s,
                    hours: BTreeMap::from([(
                        HOUR,
                        format!("{BUNDLES}{}hour_bundle=08-c1-n1-h1.parquet", day_dir(DAY)),
                    )]),
                    catalog_days: BTreeMap::from([(DAY, day_key)]),
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let mut wm_cache = Some(Some(crate::admin::Record {
            generation: "1".into(),
            value: wm_val,
        }));
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let _ = run_request_fake(&store, false, &mut wm_cache, DatasetPass::default());
        assert_eq!(rt.partial_lists.get(), 1);
    }

    #[test]
    fn pass_cache_skips_idle_datasets_and_keeps_only_closed_present_days() {
        let mut svc = test_service();
        svc.cmcd.enabled = true;
        svc.rum.enabled = false;
        let now_s = DAY + 2 * HOUR_S;
        let closed_day = DAY - DAY_S;
        let rt = RunRt::new(now_s as u64, 32);
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": "" })),
        );
        rt.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    next_hour: Some(DAY + HOUR_S),
                    revisited_at: now_s,
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        rt.kv.borrow_mut().insert(
            CMCD_STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    next_hour: Some(DAY + HOUR_S),
                    revisited_at: now_s,
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let mut cache = PassCache {
            idle_datasets: BTreeSet::from([CMCD_TABLE.to_owned()]),
            closed_present: BTreeMap::from([(
                TABLE.to_owned(),
                BTreeMap::from([
                    (closed_day, BTreeSet::from([closed_day])),
                    (DAY, BTreeSet::from([DAY])),
                ]),
            )]),
            ..PassCache::default()
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let reports = bundle_datasets_with_pass_cache(&store, "cdn", 1, 4, &mut cache).unwrap();
        assert!(reports.cmcd.is_none());
        assert!(reports.request.is_some());
        assert!(rt
            .kv_reads
            .borrow()
            .iter()
            .all(|k| k.as_str() != CMCD_STATE_KEY));
        let kept = cache.closed_present.get(TABLE).unwrap();
        assert!(kept.contains_key(&closed_day));
        assert!(!kept.contains_key(&DAY));

        // record_idle excludes None, Err, more_pending, stopped, and errors.
        let mut idle = PassCache::default();
        idle.record_idle(&DatasetReports {
            request: Some(Ok(BundleReport::default())),
            cmcd: None,
            rum: Some(Ok(BundleReport {
                more_pending: true,
                ..BundleReport::default()
            })),
            cmcd_first: false,
        });
        assert_eq!(idle.idle_datasets, BTreeSet::from([TABLE.to_owned()]));
        idle.record_worker_idle(&WorkerDatasetReports {
            request: None,
            cmcd: Some(Err("boom".into())),
            rum: Some(Ok(WorkerBundleReport {
                stopped: Some("vcpu".into()),
                ..WorkerBundleReport::default()
            })),
            ..WorkerDatasetReports::default()
        });
        assert_eq!(idle.idle_datasets, BTreeSet::from([TABLE.to_owned()]));
    }

    #[test]
    fn worker_validates_and_round_trips_pass_cache_fields() {
        let svc = test_service();
        let rt = RunRt::new((DAY + 2 * HOUR_S) as u64, 32);
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": "" })),
        );
        let make_req = |body: serde_json::Value| crate::http::Request {
            method: "POST".into(),
            path: crate::ingest::worker::PATH.into(),
            body: serde_json::to_vec(&body).unwrap(),
            ..Default::default()
        };
        for field in [
            "open_partials",
            "day_partials",
            "closed_present",
            "idle_datasets",
            "attempted_datasets",
            "last_led",
            "last_pending",
        ] {
            let mut body = serde_json::json!({ "service": svc });
            body[field] = serde_json::json!(123);
            let resp = handle_authorized_worker(&rt, &make_req(body), Instant::now());
            assert_eq!(resp.status, 400, "field={field}");
        }
        let body = serde_json::json!({
            "service": svc,
            "open_partials": { TABLE: { HOUR.to_string(): ["p1"] } },
            "day_partials": { TABLE: { DAY.to_string(): ["dp1"] } },
            "closed_present": { TABLE: { (DAY - DAY_S).to_string(): [DAY - DAY_S] } },
            "idle_datasets": [TABLE],
            "attempted_datasets": [TABLE],
            "last_led": { TABLE: 42 },
            "last_pending": { TABLE: true },
        });
        let resp = handle_authorized_worker(&rt, &make_req(body), Instant::now());
        assert_eq!(resp.status, 200);
        let parsed: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(parsed["status"], "ok");
        assert!(parsed["reports"]["request"].is_null());
        assert_eq!(
            parsed["reports"]["open_partials"][TABLE][HOUR.to_string()],
            serde_json::json!(["p1"])
        );
        assert_eq!(
            parsed["reports"]["day_partials"][TABLE][DAY.to_string()],
            serde_json::json!(["dp1"])
        );
        assert_eq!(
            parsed["reports"]["closed_present"][TABLE][(DAY - DAY_S).to_string()],
            serde_json::json!([DAY - DAY_S])
        );
        assert_eq!(
            parsed["reports"]["attempted_datasets"],
            serde_json::json!([TABLE])
        );
        assert_eq!(
            parsed["reports"]["last_led"],
            serde_json::json!({ TABLE: 42 })
        );
        assert_eq!(
            parsed["reports"]["last_pending"],
            serde_json::json!({ TABLE: true })
        );
    }

    #[test]
    fn open_check_core_cache_reuses_across_passes_and_guards_failed_cas() {
        assert_eq!(HEAL_INTERVAL_S, 21_600);
        struct CachingRunRt {
            inner: RunRt,
            cache: RefCell<BTreeMap<String, crate::shell::CoreCacheEntry>>,
            cache_ops: Cell<u32>,
            fail_next_cas: Cell<bool>,
        }
        impl SetupStores for CachingRunRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.inner.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.inner.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for CachingRunRt {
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
            fn checks(&self, b: bool) -> Result<serde_json::Value, String> {
                self.inner.checks(b)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn vcpu_ms(&self) -> u64 {
                self.inner.vcpu_ms()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.inner.heap_mib()
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<bool, String> {
                if self.fail_next_cas.replace(false) {
                    return Ok(false);
                }
                self.inner.admin_cas(key, expected, value)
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
            fn cache_ops(&self) -> u32 {
                self.cache_ops.get()
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<crate::shell::CoreCacheEntry>, crate::shell::CoreCacheError>
            {
                self.cache_ops.set(self.cache_ops.get() + 1);
                Ok(self.cache.borrow().get(key).cloned())
            }
            fn core_cache_replace(
                &self,
                key: &str,
                _: &[&str],
                _: std::time::Duration,
                update: &dyn Fn(
                    Option<crate::shell::CoreCacheEntry>,
                ) -> crate::shell::CoreCacheEntry,
            ) -> Result<(), crate::shell::CoreCacheError> {
                self.cache_ops.set(self.cache_ops.get() + 1);
                let prev = self.cache.borrow().get(key).cloned();
                self.cache.borrow_mut().insert(key.to_owned(), update(prev));
                Ok(())
            }
        }

        let mut svc = test_service();
        svc.log_period = 60;
        svc.log_retention_days = 1;
        let now = HOUR + 600;
        let rt = CachingRunRt {
            inner: RunRt::new(now as u64, 64),
            cache: RefCell::new(BTreeMap::new()),
            cache_ops: Cell::new(0),
            fail_next_cas: Cell::new(true),
        };
        let raw_key = format!("{}{}minute=05/r.json.gz", raw_prefix(&svc), hour_dir(HOUR));
        rt.inner.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": raw_key, "run_id": "r1" })),
        );
        let seeded = State {
            next_hour: Some(HOUR),
            revisited_at: now,
            hours: BTreeMap::from([(0, "expired".into())]),
            ..State::default()
        };
        rt.inner.kv.borrow_mut().insert(
            CMCD_STATE_KEY.to_owned(),
            (1, serde_json::to_value(&seeded).unwrap()),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let spec = || Spec {
            dataset: CMCD_TABLE,
            windows: cmcd_summary::cmcd_summary_prefix(&scope(&svc), TABLE),
            bundles: bundle_prefix(&scope(&svc), CMCD_TABLE),
            marker: "window=",
            state_key: CMCD_STATE_KEY,
            catalog: false,
            caller: "cron:cmcd_bundle",
            pass: DatasetPass::default(),
        };
        let mut wm = None;
        // Failed state CAS must not flush pending_cache into Core Cache.
        let _ = run::<_, FakeFold>(&store, "ck", 2, None, false, &mut wm, spec()).unwrap();
        assert_eq!(rt.inner.folder_lists.get(), 1);
        assert!(rt.cache.borrow().is_empty());

        // Succeeding run populates Core Cache (not KV state).
        rt.inner.remaining.set(64);
        let mut wm = None;
        let _ = run::<_, FakeFold>(&store, "ck", 2, None, false, &mut wm, spec()).unwrap();
        assert_eq!(rt.inner.folder_lists.get(), 2);
        assert_eq!(rt.cache.borrow().len(), 1);
        assert!(rt.inner.kv.borrow()[CMCD_STATE_KEY]
            .1
            .get("open_checks")
            .is_none());

        // Fresh execution with empty PassCache reuses Core Cache with 0 FOS LISTs and 0 KV writes.
        rt.inner.remaining.set(64);
        rt.inner.cas_keys.borrow_mut().clear();
        let mut wm = None;
        let _ = run::<_, FakeFold>(&store, "ck", 2, None, false, &mut wm, spec()).unwrap();
        assert_eq!(rt.inner.folder_lists.get(), 2);
        assert!(rt.inner.cas_keys.borrow().is_empty());

        // Marker bump invalidates cached OpenCheck and re-lists once.
        rt.inner.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (2, serde_json::json!({ "key": raw_key, "run_id": "r2" })),
        );
        rt.inner.remaining.set(64);
        let mut wm = None;
        let _ = run::<_, FakeFold>(&store, "ck", 2, None, false, &mut wm, spec()).unwrap();
        assert_eq!(rt.inner.folder_lists.get(), 3);
    }

    #[test]
    fn state_health_reports_lag_and_stuck_partials() {
        let now = 1_766_533_200; // 2025-12-23T23:40:00Z (hour_floor = 23:00Z; grace cutoff = 21:00Z)
        let cutoff = (now - 7200) / HOUR_S * HOUR_S;
        assert_eq!(
            state_health(None, now, 7200),
            BundleHealth {
                status: "ok".into(),
                ..Default::default()
            }
        );
        let caught_up = serde_json::json!({
            "next_hour": cutoff,
            "failed_partials": { "p1": 1 }
        });
        let health = state_health(Some(&caught_up), now, 7200);
        assert_eq!(health.status, "ok");
        assert_eq!(health.behind_hours, 0);
        assert_eq!(health.stuck_partials, 0);

        let lagging = serde_json::json!({
            "next_hour": cutoff - 4 * HOUR_S,
            "failed_partials": { "p1": 1 }
        });
        let health = state_health(Some(&lagging), now, 7200);
        assert_eq!(health.status, "delayed");
        assert_eq!(health.behind_hours, 4);
        assert_eq!(health.stuck_partials, 0);

        let stuck = serde_json::json!({
            "next_hour": cutoff,
            "failed_partials": { "p1": 2, "p2": 3, "p3": 1 }
        });
        let health = state_health(Some(&stuck), now, 7200);
        assert_eq!(health.status, "error");
        assert_eq!(health.stuck_partials, 2);
    }

    #[test]
    fn day_collects_partial_sizes_and_keeps_unresumable_linear_partial() {
        struct DayTreeFold(usize);
        impl Fold for DayTreeFold {
            fn supports_tree_fold() -> bool {
                true
            }
            fn fresh(_: Unit) -> Self {
                Self(0)
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                self.0 += 1;
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                let mut out = Vec::with_capacity(PARTIAL_MAGIC.len() + 8);
                out.extend_from_slice(PARTIAL_MAGIC);
                out.extend_from_slice(&(self.0 as u64).to_le_bytes());
                Ok(out)
            }
            fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
                let rest = raw
                    .strip_prefix(PARTIAL_MAGIC)
                    .ok_or("partial_unreadable")?;
                let bytes: [u8; 8] = rest.try_into().map_err(|_| "partial_unreadable")?;
                Ok(Self(u64::from_le_bytes(bytes) as usize))
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(format!("day:{}", self.0).into_bytes())
            }
            fn layout() -> String {
                "day-tree-fake".into()
            }
        }

        struct DayRt(RunRt);
        impl SetupStores for DayRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.0.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.0.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.0.state_linked()
            }
        }
        impl Runtime for DayRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.0.config(k)
            }
            fn secret(&self, k: &str) -> Result<Option<String>, String> {
                self.0.secret(k)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.0.random()
            }
            fn now(&self) -> u64 {
                self.0.now()
            }
            fn checks(&self, r: bool) -> Result<serde_json::Value, String> {
                self.0.checks(r)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                self.0.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.0.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.0.compute_service_version()
            }
            fn vcpu_ms(&self) -> u64 {
                self.0.vcpu_ms()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.0.heap_mib()
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.0.admin_remaining_calls()
            }
            fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
                self.0.admin_fos(req)
            }
            fn admin_fos_etag(
                &self,
                req: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                self.0.admin_fos_etag(req)
            }
            fn admin_cdn_get(
                &self,
                cdn: &str,
                key: &str,
                prefix: &str,
                limit: usize,
                timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                let res = self.0.admin_cdn_get(cdn, key, prefix, limit, timeout)?;
                self.0.vcpu.set(DAY_VCPU_STOP_MS);
                Ok(res)
            }
        }

        let mut state = State::default();
        let mut sources = Vec::new();
        let day_folder = format!("{BUNDLES}{}", day_dir(DAY));
        for i in 0..(super::super::keys::DAY_SUB_BUNDLE_MIN - 1) as i64 {
            let h = DAY + i * 60;
            let key = format!("{day_folder}hour_bundle=00-c1-n1-h{i:016x}.parquet");
            state.hours.insert(h, key.clone());
            sources.push(key);
        }
        sources.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
        let names: Vec<&str> = sources[..2].iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&DayTreeFold::layout(), names);
        let partial_key = format!("{day_folder}partial=c2-n2-h{fp:016x}.parquet");
        let body = DayTreeFold(2).encode().unwrap();
        let body_len = body.len();

        let rt = DayRt(RunRt::new((DAY + DAY_S + 3600) as u64, 32));
        rt.0.objects.borrow_mut().insert(partial_key.clone(), body);
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "ck",
            reserve: 2,
            windows: WINDOWS.into(),
            bundles: BUNDLES.into(),
            marker: "summary=",
            now: DAY + DAY_S + 3600,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };

        let step = ctx.day::<DayTreeFold>(&mut state, DAY, None).unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(ctx.report.stopped, Some("vcpu"));
        assert_eq!(ctx.report.discarded, 0);
        assert!(rt.0.objects.borrow().contains_key(&partial_key));
        let detail = ctx.report.stop_detail.as_deref().expect("stop_detail");
        assert!(
            detail.starts_with(&format!(
                "day:resumed=2/{}:done=2:",
                super::super::keys::DAY_SUB_BUNDLE_MIN - 1
            )),
            "unexpected stop_detail: {detail}"
        );
        assert!(
            detail.ends_with(&format!(":bytes={body_len}")),
            "expected real resumed_bytes={body_len} in stop_detail: {detail}"
        );
    }

    #[test]
    fn bundle_datasets_rotates_past_leader_when_unvisited_rum_is_uninitialized_or_revisit_due() {
        let now_s = DAY + 2 * HOUR_S;
        let mut svc = test_service();
        svc.cmcd.enabled = false;
        svc.rum.enabled = true;

        let run_case = |rum_record: Option<serde_json::Value>| -> (BundleReport, Vec<String>, i64) {
            let rt = RunRt::new(now_s as u64, 9);
            rt.kv.borrow_mut().insert(
                WATERMARK_KEY.to_owned(),
                (1, serde_json::json!({ "key": "" })),
            );
            rt.kv.borrow_mut().insert(
                STATE_KEY.to_owned(),
                (
                    1,
                    serde_json::to_value(State {
                        led: 0,
                        next_hour: Some(now_s),
                        revisited_at: now_s,
                        healed: now_s,
                        ..State::default()
                    })
                    .unwrap(),
                ),
            );
            if let Some(value) = rum_record {
                rt.kv
                    .borrow_mut()
                    .insert(RUM_STATE_KEY.to_owned(), (1, value));
            }
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let reports = bundle_datasets(&store, "cdn", 1, 6).unwrap();
            assert!(reports.rum.is_none());
            let req = reports.request.unwrap().unwrap();
            let cas_keys = rt.cas_keys.borrow().clone();
            let req_led = rt.kv.borrow()[STATE_KEY].1["led"].as_i64().unwrap_or(0);
            (req, cas_keys, req_led)
        };

        for (label, rum_record) in [
            ("missing_record", None),
            ("missing_next_hour", Some(serde_json::json!({ "led": 100 }))),
            (
                "null_next_hour",
                Some(serde_json::json!({ "led": 100, "next_hour": null })),
            ),
            (
                "revisit_due",
                Some(
                    serde_json::to_value(State {
                        led: 100,
                        next_hour: Some(now_s),
                        revisited_at: now_s - REVISIT_INTERVAL_S,
                        ..State::default()
                    })
                    .unwrap(),
                ),
            ),
        ] {
            let (req, cas_keys, req_led) = run_case(rum_record);
            assert!(req.more_pending, "{label}: expected more_pending");
            assert_eq!(req.stopped, Some("call_budget"), "{label}");
            assert_eq!(cas_keys, vec![STATE_KEY.to_owned()], "{label}");
            assert_eq!(req_led, now_s, "{label}");
        }

        let (idle_req, idle_cas, idle_led) = run_case(Some(
            serde_json::to_value(State {
                led: 100,
                next_hour: Some(now_s),
                revisited_at: now_s,
                ..State::default()
            })
            .unwrap(),
        ));
        assert!(!idle_req.more_pending);
        assert_eq!(idle_req.stopped, None);
        assert!(idle_cas.is_empty());
        assert_eq!(idle_led, 0);
    }

    #[test]
    fn should_switch_to_tree_uses_day_thresholds() {
        use super::super::keys::{DAY_SUB_BUNDLE_MIN, DAY_SUB_CHUNK};
        let empty = BTreeMap::new();
        assert!(!should_switch_to_tree(
            Unit::Day,
            DAY_SUB_BUNDLE_MIN - 1,
            0,
            None,
            &[],
            &empty,
        ));
        assert!(should_switch_to_tree(
            Unit::Day,
            DAY_SUB_BUNDLE_MIN,
            0,
            None,
            &[],
            &empty,
        ));
        assert!(!should_switch_to_tree(
            Unit::Hour,
            DAY_SUB_BUNDLE_MIN,
            0,
            None,
            &[],
            &empty,
        ));
        let partial = "processed/summary_bundle/request/partial=c4-n4-h0000000000000000.parquet";
        assert!(!should_switch_to_tree(
            Unit::Day,
            DAY_SUB_BUNDLE_MIN + 2,
            6,
            Some(partial),
            &[partial.to_owned()],
            &empty,
        ));
        assert!(should_switch_to_tree(
            Unit::Day,
            DAY_SUB_BUNDLE_MIN + 2,
            2,
            Some(partial),
            &[partial.to_owned()],
            &empty,
        ));
        let large = BTreeMap::from([(partial.to_owned(), TREE_FOLD_SWITCH_PARTIAL_BYTES)]);
        assert!(!should_switch_to_tree(
            Unit::Day,
            DAY_SUB_BUNDLE_MIN,
            DAY_SUB_BUNDLE_MIN - DAY_SUB_CHUNK,
            Some(partial),
            &[partial.to_owned()],
            &large,
        ));
        assert!(should_switch_to_tree(
            Unit::Day,
            DAY_SUB_BUNDLE_MIN + 1,
            DAY_SUB_BUNDLE_MIN - DAY_SUB_CHUNK,
            Some(partial),
            &[partial.to_owned()],
            &large,
        ));
    }

    #[test]
    fn day_tree_fold_passes_day_unit_and_finishes_bundle() {
        use super::super::keys::DAY_SUB_CHUNK;
        thread_local! {
            static UNITS: std::cell::RefCell<Vec<(&'static str, Unit)>> = const {
                std::cell::RefCell::new(Vec::new())
            };
        }
        struct RecordingDayFold {
            unit: Unit,
            count: usize,
        }
        impl Fold for RecordingDayFold {
            fn supports_tree_fold() -> bool {
                true
            }
            fn fresh(unit: Unit) -> Self {
                UNITS.with(|u| u.borrow_mut().push(("fresh", unit)));
                Self { unit, count: 0 }
            }
            fn fresh_after(unit: Unit) -> Self {
                UNITS.with(|u| u.borrow_mut().push(("fresh_after", unit)));
                Self { unit, count: 0 }
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                self.count += 1;
                Ok(())
            }
            fn absorb_packed(&mut self, objects: Vec<Vec<u8>>) -> Result<(), String> {
                let other = Self::decode_packed(objects, self.unit)?;
                self.count += other.count;
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                let mut out = Vec::with_capacity(PARTIAL_MAGIC.len() + 8);
                out.extend_from_slice(PARTIAL_MAGIC);
                out.extend_from_slice(&(self.count as u64).to_le_bytes());
                Ok(out)
            }
            fn decode(raw: &[u8], unit: Unit) -> Result<Self, String> {
                let rest = raw
                    .strip_prefix(PARTIAL_MAGIC)
                    .ok_or("partial_unreadable")?;
                let bytes: [u8; 8] = rest.try_into().map_err(|_| "partial_unreadable")?;
                Ok(Self {
                    unit,
                    count: u64::from_le_bytes(bytes) as usize,
                })
            }
            fn finish(self, _: i64, unit: Unit) -> Result<Vec<u8>, String> {
                UNITS.with(|u| u.borrow_mut().push(("finish", unit)));
                Ok(format!("day:{}", self.count).into_bytes())
            }
            fn layout() -> String {
                "day-tree-recording".into()
            }
        }

        UNITS.with(|u| u.borrow_mut().clear());
        let mut state = State::default();
        let mut sources = Vec::new();
        let day_folder = format!("{BUNDLES}{}", day_dir(DAY));
        let rt1 = RunRt::new((DAY + DAY_S + 3600) as u64, 10);
        for i in 0..10i64 {
            let h = DAY + i * HOUR_S;
            let key = format!("{day_folder}hour_bundle={i:02}-c1-n1-h{i:016x}.parquet");
            state.hours.insert(h, key.clone());
            rt1.objects.borrow_mut().insert(key.clone(), Vec::new());
            sources.push(key);
        }
        let svc = test_service();
        fn make_ctx<'s, 'a>(store: &'s Store<'a, RunRt>) -> Ctx<'s, 'a, RunRt> {
            Ctx {
                store,
                cdn_key: "ck",
                reserve: 2,
                windows: WINDOWS.into(),
                bundles: BUNDLES.into(),
                marker: "summary=",
                now: DAY + DAY_S + 3600,
                present: HashMap::new(),
                prefetched_lists: HashMap::new(),
                report: BundleReport::default(),
                catalog: Head::default(),
                catalog_day_cache: HashMap::new(),
                publication: None,
                referenced: None,
                vcpu_seen: 0,
                entry_vcpu_ms: 0,
            }
        }

        let store1 = Store {
            runtime: &rt1,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx1 = make_ctx(&store1);
        let step1 = ctx1.day::<RecordingDayFold>(&mut state, DAY, None).unwrap();
        assert!(matches!(step1, Step::Pending));
        let l0_keys: Vec<String> = rt1
            .objects
            .borrow()
            .keys()
            .filter(|k| k.contains("partial=sub-L0-"))
            .cloned()
            .collect();
        assert_eq!(l0_keys.len(), 1, "{l0_keys:?}");
        let sub = parse_sub_name(&l0_keys[0]).expect("sub name");
        assert_eq!(sub.count, DAY_SUB_CHUNK);

        let rt2 = RunRt::new((DAY + DAY_S + 3600) as u64, 32);
        *rt2.objects.borrow_mut() = rt1.objects.borrow().clone();
        let store2 = Store {
            runtime: &rt2,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx2 = make_ctx(&store2);
        let step2 = ctx2.day::<RecordingDayFold>(&mut state, DAY, None).unwrap();
        assert!(matches!(step2, Step::Done));
        assert_eq!(ctx2.report.days, 1);
        let final_key = day_bundle_key(BUNDLES, DAY, &sources);
        assert_eq!(state.days.get(&DAY), Some(&final_key));
        assert_eq!(
            rt2.objects.borrow().get(&final_key),
            Some(&b"day:10".to_vec())
        );
        assert!(rt2.objects.borrow().keys().all(|k| !k.contains("partial=")));

        let units = UNITS.with(|u| u.borrow().clone());
        assert!(
            units.iter().all(|(_, unit)| *unit == Unit::Day),
            "{units:?}"
        );
        assert!(units.contains(&("fresh", Unit::Day)), "{units:?}");
        assert!(units.contains(&("fresh_after", Unit::Day)), "{units:?}");
        assert!(units.contains(&("finish", Unit::Day)), "{units:?}");
    }

    #[test]
    fn day_drops_unresumable_linear_partial_at_or_above_day_sub_bundle_min() {
        struct DayLinearFold(usize);
        impl Fold for DayLinearFold {
            fn supports_tree_fold() -> bool {
                true
            }
            fn fresh(_: Unit) -> Self {
                Self(0)
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                self.0 += 1;
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                let mut out = Vec::with_capacity(PARTIAL_MAGIC.len() + 8);
                out.extend_from_slice(PARTIAL_MAGIC);
                out.extend_from_slice(&(self.0 as u64).to_le_bytes());
                Ok(out)
            }
            fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
                let rest = raw
                    .strip_prefix(PARTIAL_MAGIC)
                    .ok_or("partial_unreadable")?;
                let bytes: [u8; 8] = rest.try_into().map_err(|_| "partial_unreadable")?;
                Ok(Self(u64::from_le_bytes(bytes) as usize))
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(format!("day:{}", self.0).into_bytes())
            }
            fn layout() -> String {
                "day-drop-fake".into()
            }
        }

        struct SlowDecodeRt(RunRt);
        impl SetupStores for SlowDecodeRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.0.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.0.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.0.state_linked()
            }
        }
        impl Runtime for SlowDecodeRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.0.config(k)
            }
            fn secret(&self, k: &str) -> Result<Option<String>, String> {
                self.0.secret(k)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.0.random()
            }
            fn now(&self) -> u64 {
                self.0.now()
            }
            fn checks(&self, r: bool) -> Result<serde_json::Value, String> {
                self.0.checks(r)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                self.0.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.0.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.0.compute_service_version()
            }
            fn vcpu_ms(&self) -> u64 {
                self.0.vcpu_ms()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.0.heap_mib()
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.0.admin_remaining_calls()
            }
            fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
                self.0.admin_fos(req)
            }
            fn admin_fos_etag(
                &self,
                req: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                self.0.admin_fos_etag(req)
            }
            fn admin_cdn_get(
                &self,
                cdn: &str,
                key: &str,
                prefix: &str,
                limit: usize,
                timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                let res = self.0.admin_cdn_get(cdn, key, prefix, limit, timeout)?;
                self.0.vcpu.set(DAY_VCPU_STOP_MS);
                Ok(res)
            }
        }

        let mut state = State::default();
        let mut sources = Vec::new();
        let day_folder = format!("{BUNDLES}{}", day_dir(DAY));
        for i in 0..12i64 {
            let h = DAY + i * HOUR_S;
            let key = format!("{day_folder}hour_bundle={i:02}-c1-n1-h{i:016x}.parquet");
            state.hours.insert(h, key.clone());
            sources.push(key);
        }
        sources.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
        let names: Vec<&str> = sources[..8].iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&DayLinearFold::layout(), names);
        let partial_key = format!("{day_folder}partial=c8-n8-h{fp:016x}.parquet");
        let body = DayLinearFold(8).encode().unwrap();

        let rt = SlowDecodeRt(RunRt::new((DAY + DAY_S + 3600) as u64, 32));
        rt.0.objects.borrow_mut().insert(partial_key.clone(), body);
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "ck",
            reserve: 2,
            windows: WINDOWS.into(),
            bundles: BUNDLES.into(),
            marker: "summary=",
            now: DAY + DAY_S + 3600,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };

        let step = ctx.day::<DayLinearFold>(&mut state, DAY, None).unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(ctx.report.stopped, Some("vcpu"));
        assert_eq!(ctx.report.discarded, 1);
        assert!(!rt.0.objects.borrow().contains_key(&partial_key));
        let detail = ctx.report.stop_detail.as_deref().expect("stop_detail");
        assert!(
            detail.ends_with(":dropped=1"),
            "unexpected stop_detail: {detail}"
        );
    }

    #[test]
    fn failed_head_put_leaves_previous_multipart_partial_intact_and_cleans_orphans() {
        use super::super::partial_io::{pack_partial_chunks, unpack_partial, PACKED_HEAD};

        thread_local! {
            static WRITE_GEN: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
        }
        struct MultiPartFold {
            count: usize,
            gen: u8,
        }
        impl Fold for MultiPartFold {
            fn fresh(_: Unit) -> Self {
                Self { count: 0, gen: 0 }
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                self.count += 1;
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                let mut raw = PARTIAL_MAGIC.to_vec();
                raw.extend_from_slice(&(self.count as u64).to_le_bytes());
                raw.push(self.gen);
                let mut state = u64::from(self.gen).wrapping_add(0x9e37_79b9_7f4a_7c15);
                for _ in 0..512 {
                    state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                    raw.push((state >> 56) as u8);
                }
                Ok(raw)
            }
            fn encode_packed_owned(self, _: usize) -> Result<Vec<Vec<u8>>, String> {
                let gen = WRITE_GEN.with(|g| {
                    let next = g.get() + 1;
                    g.set(next);
                    next
                });
                let raw = MultiPartFold {
                    count: self.count,
                    gen,
                }
                .encode()?;
                let compressed = zstd::bulk::compress(&raw, 1).map_err(|_| "encode")?;
                pack_partial_chunks(raw.len(), &compressed, PACKED_HEAD + compressed.len() / 2)
            }
            fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
                let rest = raw
                    .strip_prefix(PARTIAL_MAGIC)
                    .ok_or("partial_unreadable:magic")?;
                if rest.len() < 9 {
                    return Err("partial_unreadable:eof".into());
                }
                let count = u64::from_le_bytes(rest[..8].try_into().unwrap()) as usize;
                Ok(Self {
                    count,
                    gen: rest[8],
                })
            }
            fn decode_packed(objects: Vec<Vec<u8>>, unit: Unit) -> Result<Self, String> {
                let raw = unpack_partial(&objects)?;
                Self::decode(&raw, unit)
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(format!("final:{}", self.count).into_bytes())
            }
            fn layout() -> String {
                "multipart-torn-test".into()
            }
        }

        struct FailHeadPutRt {
            inner: RunRt,
            fail_head_key: RefCell<Option<String>>,
            bad_etag_part: std::cell::Cell<bool>,
        }
        impl SetupStores for FailHeadPutRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.inner.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.inner.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for FailHeadPutRt {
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
            fn checks(&self, r: bool) -> Result<serde_json::Value, String> {
                self.inner.checks(r)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn vcpu_ms(&self) -> u64 {
                self.inner.vcpu_ms()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.inner.heap_mib()
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
                self.inner.admin_fos(req)
            }
            fn admin_fos_etag(
                &self,
                req: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                let key = req.key.trim_start_matches('/').to_owned();
                if self.fail_head_key.borrow().as_deref() == Some(key.as_str()) {
                    return Ok((
                        FosResponse {
                            status: 500,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        },
                        None,
                    ));
                }
                if self.bad_etag_part.get() && key.contains("-p") {
                    let resp = self.inner.admin_fos(req)?;
                    return Ok((resp, Some("\"00000000000000000000000000000000\"".into())));
                }
                self.inner.admin_fos_etag(req)
            }
            fn admin_cdn_get(
                &self,
                cdn: &str,
                key: &str,
                prefix: &str,
                limit: usize,
                timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                self.inner.admin_cdn_get(cdn, key, prefix, limit, timeout)
            }
        }

        WRITE_GEN.with(|g| g.set(0));
        let rt = FailHeadPutRt {
            inner: RunRt::new((HOUR + HOUR_S) as u64, 32),
            fail_head_key: RefCell::new(None),
            bad_etag_part: std::cell::Cell::new(false),
        };
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..4).map(win_key).collect();
        for key in &sources {
            rt.inner
                .objects
                .borrow_mut()
                .insert(key.clone(), b"w".to_vec());
        }
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let fp2 = partial_fp(&MultiPartFold::layout(), names[..2].iter().copied());
        let head_key = format!("{folder}partial=c2-n2-h{fp2:016x}.parquet");
        let legacy_orphan = packed_part_key(&head_key, None, 1);

        let mut ctx = Ctx {
            store: &store,
            cdn_key: "ck",
            reserve: 2,
            windows: WINDOWS.into(),
            bundles: BUNDLES.into(),
            marker: "summary=",
            now: HOUR + HOUR_S,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };

        // Write generation 1 multi-part partial (head + tagged continuation part).
        let step1 = ctx
            .build_with_sizes::<MultiPartFold>(
                Job {
                    sources: sources[..2].to_vec(),
                    partials: Vec::new(),
                    final_key: None,
                    folder: folder.clone(),
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
                &BTreeMap::new(),
            )
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        let head1 = rt.inner.objects.borrow()[&head_key].clone();
        let tag1 = parse_packed_header(&head1)
            .expect("v5 header")
            .parts_tag
            .expect("gen1 tag");
        let part1 = packed_part_key(&head_key, Some(tag1), 1);
        assert!(rt.inner.objects.borrow().contains_key(&part1));
        assert!(parse_name(&part1).is_none());
        assert!(parse_sub_name(&part1).is_none());

        // Rebuild the exact same head_key with a new incompatible part stream, but fail put(head).
        *rt.fail_head_key.borrow_mut() = Some(head_key.clone());
        let err = match ctx.build_with_sizes::<MultiPartFold>(
            Job {
                sources: sources[..2].to_vec(),
                partials: Vec::new(),
                final_key: None,
                folder: folder.clone(),
                start: HOUR,
                unit: Unit::Hour,
                coverage: None,
            },
            None,
            &BTreeMap::new(),
        ) {
            Ok(_) => panic!("expected put(head) failure"),
            Err(err) => err,
        };
        assert_eq!(err, "put_http_500");

        let tag2_parts: Vec<String> = rt
            .inner
            .objects
            .borrow()
            .keys()
            .filter(|k| {
                k.starts_with(head_key.trim_end_matches(".parquet"))
                    && *k != &head_key
                    && *k != &part1
            })
            .cloned()
            .collect();
        assert_eq!(tag2_parts.len(), 1, "{tag2_parts:?}");
        let part2 = tag2_parts[0].clone();
        assert!(is_part_key(&head_key, &part2));
        assert_ne!(part2, part1);

        // Previous multi-part partial remains 100% readable (gen == 1, count == 2).
        rt.inner.remaining.set(32);
        let (decoded, parts_read) = ctx
            .read_partial::<MultiPartFold>(&head_key, Unit::Hour, false)
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(parts_read, 2);
        assert_eq!(decoded.count, 2);
        assert_eq!(decoded.gen, 1);

        // ETag mismatch on continuation part aborts before touching head.
        *rt.fail_head_key.borrow_mut() = None;
        rt.bad_etag_part.set(true);
        let etag_err = match ctx.build_with_sizes::<MultiPartFold>(
            Job {
                sources: sources[..2].to_vec(),
                partials: Vec::new(),
                final_key: None,
                folder: folder.clone(),
                start: HOUR,
                unit: Unit::Hour,
                coverage: None,
            },
            None,
            &BTreeMap::new(),
        ) {
            Ok(_) => panic!("expected continuation part etag mismatch"),
            Err(err) => err,
        };
        assert_eq!(etag_err, "etag_mismatch");
        assert_eq!(rt.inner.objects.borrow()[&head_key], head1);

        // A later successful write deletes gen1 part, orphaned gen2 part, and legacy -p1.
        rt.bad_etag_part.set(false);
        rt.inner
            .objects
            .borrow_mut()
            .insert(legacy_orphan.clone(), b"legacy".to_vec());
        let all_partials: Vec<String> = rt
            .inner
            .objects
            .borrow()
            .keys()
            .filter(|k| k.contains("partial="))
            .cloned()
            .collect();
        let step3 = ctx
            .build_with_sizes::<MultiPartFold>(
                Job {
                    sources: sources[..3].to_vec(),
                    partials: all_partials,
                    final_key: None,
                    folder,
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
                &BTreeMap::new(),
            )
            .unwrap();
        assert!(matches!(step3, Step::Pending));
        let objs = rt.inner.objects.borrow();
        assert!(!objs.contains_key(&head_key));
        assert!(!objs.contains_key(&part1));
        assert!(!objs.contains_key(&part2));
        assert!(!objs.contains_key(&legacy_orphan));
        assert!(objs.keys().any(|k| k.contains("partial=c3-")));
    }

    #[test]
    fn multipart_helpers_and_unreadable_cleanup_match_tagged_parts() {
        use super::super::keys::{SUB_BUNDLE_MIN, SUB_CHUNK};
        let head = format!(
            "{WINDOWS}{}partial=c20-n20-h0123456789abcdef.parquet",
            hour_dir(HOUR)
        );
        let tagged = packed_part_key(&head, Some(0xdead_beef_cafe_babe), 1);
        let sizes = BTreeMap::from([(head.clone(), 100), (tagged.clone(), 200)]);
        assert_eq!(linear_partial_bytes(&head, &sizes), 300);
        assert!(has_multipart_partial(&head, std::slice::from_ref(&tagged)));
        assert!(!has_multipart_partial(&head, std::slice::from_ref(&head)));

        // Unreadable tagged sub-node deletes head and its tagged continuation parts together.
        struct RejectFold;
        impl Fold for RejectFold {
            fn supports_tree_fold() -> bool {
                true
            }
            fn fresh(_: Unit) -> Self {
                Self
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                Ok(PARTIAL_MAGIC.to_vec())
            }
            fn decode(_: &[u8], _: Unit) -> Result<Self, String> {
                Err("partial_unreadable:magic".into())
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(b"ok".to_vec())
            }
            fn layout() -> String {
                "reject-tagged".into()
            }
        }

        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..SUB_BUNDLE_MIN as i64).map(win_key).collect();
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let fp0 = partial_fp(&RejectFold::layout(), names[..SUB_CHUNK].iter().copied());
        let fp1 = partial_fp(
            &RejectFold::layout(),
            names[SUB_CHUNK..SUB_BUNDLE_MIN].iter().copied(),
        );
        let sub_head = sub_bundle_key(&folder, 0, 0, SUB_CHUNK, SUB_CHUNK as u64, fp0);
        let sub_part = packed_part_key(&sub_head, Some(0x1122_3344_5566_7788), 1);
        let sub_head_16 = sub_bundle_key(&folder, 0, SUB_CHUNK, SUB_CHUNK, SUB_CHUNK as u64, fp1);
        let unrelated = format!("{folder}partial=c1-n1-h0000000000000001.parquet");

        let rt = RunRt::new((HOUR + HOUR_S) as u64, 32);
        {
            let mut objs = rt.objects.borrow_mut();
            objs.insert(sub_head.clone(), b"corrupt".to_vec());
            objs.insert(sub_part.clone(), b"part".to_vec());
            objs.insert(sub_head_16.clone(), PARTIAL_MAGIC.to_vec());
            objs.insert(unrelated.clone(), b"keep".to_vec());
        }
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "ck",
            reserve: 2,
            windows: WINDOWS.into(),
            bundles: BUNDLES.into(),
            marker: "summary=",
            now: HOUR + HOUR_S,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let mut failed = BTreeMap::new();
        let step = ctx
            .build_with_sizes_and_failures::<RejectFold>(
                Job {
                    sources,
                    partials: vec![
                        sub_head.clone(),
                        sub_part.clone(),
                        sub_head_16.clone(),
                        unrelated.clone(),
                    ],
                    final_key: Some("processed/summary_bundle/request/out.parquet"),
                    folder,
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &mut failed,
                None,
                false,
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(ctx.report.discarded, 1);
        let objs = rt.objects.borrow();
        assert!(!objs.contains_key(&sub_head));
        assert!(!objs.contains_key(&sub_part));
        assert!(objs.contains_key(&sub_head_16));
        assert!(objs.contains_key(&unrelated));
    }

    #[test]
    fn merge_failed_partials_keeps_new_increments_without_resurrecting_cleared_keys() {
        let mut orig = BTreeMap::new();
        orig.insert("cleared".to_owned(), 1);
        orig.insert("bumped".to_owned(), 1);

        let mut candidate = BTreeMap::new();
        candidate.insert("cleared".to_owned(), 1);
        candidate.insert("bumped".to_owned(), 2);
        candidate.insert("new_fail".to_owned(), 1);

        let mut fresh = State::default();
        fresh.failed_partials.insert("other".to_owned(), 1);
        fresh.failed_partials.insert("bumped".to_owned(), 1);

        assert!(merge_failed_partials(&mut fresh, &orig, &candidate));
        assert!(!fresh.failed_partials.contains_key("cleared"));
        assert_eq!(fresh.failed_partials.get("bumped"), Some(&2));
        assert_eq!(fresh.failed_partials.get("new_fail"), Some(&1));
        assert_eq!(fresh.failed_partials.get("other"), Some(&1));
        assert!(!merge_failed_partials(&mut fresh, &orig, &candidate));
    }

    #[test]
    fn run_preserves_worker_caller_and_sets_cron_caller() {
        struct UsageRunRt {
            inner: RunRt,
            usage: crate::telemetry::usage::UsageAgg,
        }
        impl SetupStores for UsageRunRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.inner.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.inner.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for UsageRunRt {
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
            fn checks(&self, b: bool) -> Result<serde_json::Value, String> {
                self.inner.checks(b)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn vcpu_ms(&self) -> u64 {
                self.inner.vcpu_ms()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.inner.heap_mib()
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<bool, String> {
                self.inner.admin_cas(key, expected, value)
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
            fn admin_cdn_get(
                &self,
                service_id: &str,
                key: &str,
                cdn_key: &str,
                max_bytes: usize,
                timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                self.inner
                    .admin_cdn_get(service_id, key, cdn_key, max_bytes, timeout)
            }
            fn usage_agg(&self) -> Option<&crate::telemetry::usage::UsageAgg> {
                Some(&self.usage)
            }
        }

        let mut svc = test_service();
        svc.cmcd.enabled = false;
        svc.rum.enabled = false;
        let now_s = HOUR + 600;
        let rt = UsageRunRt {
            inner: RunRt::new(now_s as u64, 64),
            usage: crate::telemetry::usage::UsageAgg::default(),
        };
        rt.inner.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": "" })),
        );
        rt.inner.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    next_hour: Some(HOUR),
                    revisited_at: now_s,
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let req = crate::http::Request {
            method: "POST".into(),
            path: crate::ingest::worker::PATH.into(),
            body: serde_json::to_vec(&serde_json::json!({ "service": svc })).unwrap(),
            ..Default::default()
        };
        let resp = handle_authorized_worker(&rt, &req, Instant::now());
        assert_eq!(resp.status, 200);
        let parsed: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(parsed["status"], "ok");
        assert!(parsed["reports"]["request"]["Ok"].is_object());
        assert!(rt.inner.kv_reads.borrow().iter().any(|k| k == STATE_KEY));
        assert_eq!(rt.usage.caller(), "worker:summary_bundle");

        rt.inner.remaining.set(64);
        rt.usage.set_caller("unattributed");
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut cache = PassCache::default();
        let _ = bundle_datasets_with_pass_cache(&store, "cdn", 6, 6, &mut cache).unwrap();
        assert_eq!(rt.usage.caller(), "cron:summary_bundle");
    }

    #[test]
    fn run_counts_cas_conflicts_and_round_trips_worker_report() {
        struct ConflictRunRt {
            inner: RunRt,
            fail_cas: Cell<bool>,
        }
        impl SetupStores for ConflictRunRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.inner.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.inner.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for ConflictRunRt {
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
            fn checks(&self, b: bool) -> Result<serde_json::Value, String> {
                self.inner.checks(b)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn vcpu_ms(&self) -> u64 {
                self.inner.vcpu_ms()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.inner.heap_mib()
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<bool, String> {
                if self.fail_cas.get() {
                    return Ok(false);
                }
                self.inner.admin_cas(key, expected, value)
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
            fn admin_cdn_get(
                &self,
                service_id: &str,
                key: &str,
                cdn_key: &str,
                max_bytes: usize,
                timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                self.inner
                    .admin_cdn_get(service_id, key, cdn_key, max_bytes, timeout)
            }
        }

        let mut svc = test_service();
        svc.log_period = 60;
        svc.log_retention_days = 1;
        let now = HOUR + 600;
        let rt = ConflictRunRt {
            inner: RunRt::new(now as u64, 64),
            fail_cas: Cell::new(true),
        };
        let raw_key = format!("{}{}minute=05/r.json.gz", raw_prefix(&svc), hour_dir(HOUR));
        rt.inner.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": raw_key, "run_id": "r1" })),
        );
        rt.inner.kv.borrow_mut().insert(
            CMCD_STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    next_hour: Some(HOUR),
                    revisited_at: now,
                    hours: BTreeMap::from([(0, "expired".into())]),
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut wm = None;
        let report = run::<_, FakeFold>(
            &store,
            "ck",
            2,
            None,
            false,
            &mut wm,
            Spec {
                dataset: CMCD_TABLE,
                windows: cmcd_summary::cmcd_summary_prefix(&scope(&svc), TABLE),
                bundles: bundle_prefix(&scope(&svc), CMCD_TABLE),
                marker: "window=",
                state_key: CMCD_STATE_KEY,
                catalog: false,
                caller: "cron:summary_bundle",
                pass: DatasetPass::default(),
            },
        )
        .unwrap();
        assert_eq!(report.cas_conflicts, 1);
        assert!(report.more_pending);

        let worker_report = WorkerBundleReport::from(BundleReport {
            unit: Some("day"),
            fold_ms: 120,
            write_ms: 45,
            cas_conflicts: 2,
            ..BundleReport::default()
        });
        assert_eq!(worker_report.unit.as_deref(), Some("day"));
        assert_eq!(worker_report.fold_ms, 120);
        assert_eq!(worker_report.write_ms, 45);
        assert_eq!(worker_report.cas_conflicts, 2);
        let roundtrip: WorkerBundleReport =
            serde_json::from_value(serde_json::to_value(&worker_report).unwrap()).unwrap();
        assert_eq!(roundtrip.unit.as_deref(), Some("day"));
        assert_eq!(roundtrip.fold_ms, 120);
        assert_eq!(roundtrip.write_ms, 45);
        let legacy: WorkerBundleReport = serde_json::from_value(serde_json::json!({
            "hours": 0, "days": 0, "partials": 0, "sources": 0,
            "rows": 0, "bytes_written": 0, "deleted": 0, "discarded": 0,
            "more_pending": false, "backend_calls": 0,
        }))
        .unwrap();
        assert_eq!(legacy.unit, None);
        assert_eq!(legacy.fold_ms, 0);
        assert_eq!(legacy.write_ms, 0);
        assert_eq!(legacy.cas_conflicts, 0);
    }

    #[test]
    fn heal_gated_on_more_pending_unless_due_cataloged_retire_and_backs_off_incomplete() {
        let svc = test_service();
        let now_s = HOUR + HOUR_S + 1200;
        let run_case = |more_pending: bool,
                        retire: BTreeMap<String, i64>,
                        remaining: u32,
                        heal_retry_at: i64| {
            let rt = RunRt::new(now_s as u64, remaining);
            let head = Head {
                version: VERSION,
                generation: 1,
                recent: vec![crate::ingest::catalog::Event {
                    cursor: String::new(),
                    generation: 1,
                    committed_at: None,
                    manifest: None,
                }],
                days: BTreeMap::from([(DAY, "processed/_catalog/day-1.json".into())]),
                hour_bundles: BTreeMap::from([(
                    HOUR,
                    Reference {
                        key: "processed/_catalog/cov-1.json".into(),
                        generation: 1,
                    },
                )]),
                ..Default::default()
            };
            let bundle_key = format!(
                "{BUNDLES}sha256=abc/{}hour_bundle=08-c1-n1-h1.parquet",
                day_dir(DAY)
            );
            rt.objects
                .borrow_mut()
                .insert(bundle_key.clone(), b"b".to_vec());
            let mut state = State {
                next_hour: Some(HOUR + HOUR_S),
                revisited_at: now_s,
                healed: 0,
                heal_retry_at,
                retire,
                files: BTreeMap::from([("processed/_catalog/cov-1.json".into(), bundle_key)]),
                ..State::default()
            };
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let mut ctx = Ctx {
                store: &store,
                cdn_key: "ck",
                reserve: 2,
                windows: WINDOWS.into(),
                bundles: BUNDLES.into(),
                marker: "summary=",
                now: now_s,
                present: HashMap::new(),
                prefetched_lists: HashMap::new(),
                report: BundleReport {
                    more_pending,
                    ..BundleReport::default()
                },
                catalog: head,
                catalog_day_cache: HashMap::new(),
                publication: None,
                referenced: None,
                vcpu_seen: 0,
                entry_vcpu_ms: 0,
            };
            let has_due_cataloged_retire = state.retire.iter().any(|(key, at)| {
                *at <= ctx.now
                    && key.starts_with(&ctx.bundles)
                    && ctx.cataloged(key)
                    && !ctx.catalog.bundle_retired.contains_key(key)
            });
            if !ctx.report.more_pending || has_due_cataloged_retire {
                ctx.heal(&mut state).unwrap();
            }
            (rt.folder_lists.get(), state.healed, state.heal_retry_at)
        };

        let due_cat = format!(
            "{BUNDLES}sha256=old/{}hour_bundle=07-c1-n1-h1.parquet",
            day_dir(DAY)
        );
        // Pending pass without due cataloged retire skips heal via run() too.
        let run_pending = |retire: BTreeMap<String, i64>| -> u32 {
            let open_now_s = HOUR + 1200;
            let rt = RunRt::new(open_now_s as u64, 8);
            let windows: BTreeSet<String> = (0..OPEN_BUNDLE_MIN as i64).map(win_key).collect();
            let head = Head {
                version: VERSION,
                generation: 1,
                recent: vec![crate::ingest::catalog::Event {
                    cursor: String::new(),
                    generation: 1,
                    committed_at: None,
                    manifest: None,
                }],
                days: BTreeMap::from([(DAY, "processed/_catalog/day-1.json".into())]),
                ..Default::default()
            };
            let dt = time::OffsetDateTime::from_unix_timestamp(open_now_s).unwrap();
            let raw_key = format!(
                "raw/request/year={:04}/month={:02}/day={:02}/hour={:02}/minute={:02}/a.gz",
                dt.year(),
                u8::from(dt.month()),
                dt.day(),
                dt.hour(),
                dt.minute(),
            );
            let wm_val = serde_json::json!({ "key": raw_key, "catalog": head });
            rt.kv
                .borrow_mut()
                .insert(WATERMARK_KEY.to_owned(), (1, wm_val.clone()));
            rt.kv.borrow_mut().insert(
                STATE_KEY.to_owned(),
                (
                    1,
                    serde_json::to_value(State {
                        next_hour: Some(HOUR),
                        revisited_at: open_now_s,
                        healed: 0,
                        retire,
                        open_inventories: BTreeMap::from([(
                            HOUR,
                            completed_inventory(windows, false),
                        )]),
                        ..State::default()
                    })
                    .unwrap(),
                ),
            );
            let mut wm_cache = Some(Some(crate::admin::Record {
                generation: "1".into(),
                value: wm_val,
            }));
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let rep = run_request_fake(&store, false, &mut wm_cache, DatasetPass::default());
            assert!(rep.more_pending);
            assert_eq!(rep.stopped, None);
            rt.folder_lists.get()
        };
        assert_eq!(run_pending(BTreeMap::new()), 0);
        assert_eq!(
            run_pending(BTreeMap::from([(due_cat.clone(), HOUR + 1200)])),
            1
        );

        // Pending pass without due cataloged retire skips heal; with due retire it runs.
        assert_eq!(run_case(true, BTreeMap::new(), 32, 0), (0, 0, 0));
        let (lists, healed, retry_at) = run_case(true, BTreeMap::from([(due_cat, now_s)]), 32, 0);
        assert_eq!(lists, 1);
        assert_eq!(healed, now_s);
        assert_eq!(retry_at, 0);
        // Incomplete drop_missing (no budget for list_all) persists cooldown.
        let (lists_low, healed_low, retry_low) = run_case(false, BTreeMap::new(), 2, 0);
        assert_eq!(lists_low, 0);
        assert_eq!(healed_low, 0);
        assert_eq!(retry_low, now_s + HEAL_RETRY_COOLDOWN_S);
        // Retry before cooldown expiry is skipped.
        assert_eq!(
            run_case(false, BTreeMap::new(), 32, now_s + 1),
            (0, 0, now_s + 1)
        );
        // Retry at cooldown expiry succeeds and clears heal_retry_at.
        let (lists_ok, healed_ok, retry_ok) = run_case(false, BTreeMap::new(), 32, now_s);
        assert_eq!(lists_ok, 1);
        assert_eq!(healed_ok, now_s);
        assert_eq!(retry_ok, 0);
    }

    #[test]
    fn publish_caches_coverage_file_and_prunes_stale_entries() {
        let svc = test_service();
        let now_s = HOUR + HOUR_S + 1200;
        let rt = RunRt::new(now_s as u64, 64);
        let wm_rec = seed_closed_hour_run(&rt, now_s, HOUR);
        {
            let mut kv = rt.kv.borrow_mut();
            let entry = kv.get_mut(STATE_KEY).unwrap();
            let mut seeded: State = serde_json::from_value(entry.1.clone()).unwrap();
            seeded
                .files
                .insert("processed/_catalog/stale-cov.json".into(), "stale".into());
            entry.1 = serde_json::to_value(seeded).unwrap();
        }
        let mut wm_cache = Some(Some(wm_rec));
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let report = run_request_fake(&store, false, &mut wm_cache, DatasetPass::default());
        assert_eq!(report.hours, 1);
        assert!(!report.more_pending);
        let saved: State = serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        let head = crate::ingest::catalog::head(&rt.kv.borrow()[WATERMARK_KEY].1).unwrap();
        let hour_ref = &head.hour_bundles[&HOUR];
        let cov: crate::ingest::catalog::bundles::Coverage =
            serde_json::from_slice(&rt.objects.borrow()[&hour_ref.key]).unwrap();
        assert_eq!(saved.files.get(&hour_ref.key), Some(&cov.file.key));
        assert!(cov.file.key.contains("sha256="));
        assert!(!saved
            .files
            .contains_key("processed/_catalog/stale-cov.json"));
        assert_eq!(saved.healed, now_s);
    }

    #[test]
    fn follows_stops_on_more_pending_or_error_and_rotates_after_cas_conflict() {
        struct SelectiveRt {
            inner: RunRt,
            fail_cas_key: RefCell<Option<String>>,
        }
        impl SetupStores for SelectiveRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.inner.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.inner.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for SelectiveRt {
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
            fn checks(&self, b: bool) -> Result<serde_json::Value, String> {
                self.inner.checks(b)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn vcpu_ms(&self) -> u64 {
                self.inner.vcpu_ms()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.inner.heap_mib()
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<bool, String> {
                if self.fail_cas_key.borrow().as_deref() == Some(key) {
                    self.inner.spend()?;
                    return Ok(false);
                }
                self.inner.admin_cas(key, expected, value)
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
            fn admin_cdn_get(
                &self,
                service_id: &str,
                key: &str,
                cdn_key: &str,
                max_bytes: usize,
                timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                self.inner
                    .admin_cdn_get(service_id, key, cdn_key, max_bytes, timeout)
            }
        }

        let mut svc = test_service();
        svc.log_period = 60;
        svc.log_retention_days = 1;
        svc.cmcd.enabled = true;
        svc.rum.enabled = false;
        let now_s = HOUR + 600;
        let raw_key = format!("{}{}minute=05/r.json.gz", raw_prefix(&svc), hour_dir(HOUR));
        let rt = SelectiveRt {
            inner: RunRt::new(now_s as u64, 64),
            fail_cas_key: RefCell::new(Some(STATE_KEY.to_owned())),
        };
        rt.inner.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": raw_key, "run_id": "r1" })),
        );
        rt.inner.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    led: 0,
                    next_hour: Some(HOUR),
                    revisited_at: now_s,
                    healed: now_s,
                    hours: BTreeMap::from([(0, "expired".into())]),
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        rt.inner.kv.borrow_mut().insert(
            CMCD_STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    led: 100,
                    next_hour: Some(HOUR),
                    revisited_at: now_s,
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut cache = PassCache::default();
        // Pass 1: request CAS fails -> more_pending == true, stopped == None -> cmcd is NOT run,
        // and request is recorded in attempted_datasets.
        let r1 = bundle_datasets_with_pass_cache(&store, "ck", 2, 4, &mut cache).unwrap();
        assert!(!r1.cmcd_first);
        let req1 = r1.request.unwrap().unwrap();
        assert!(req1.more_pending);
        assert_eq!(req1.cas_conflicts, 1);
        assert_eq!(req1.stopped, None);
        assert!(r1.cmcd.is_none());
        assert!(cache.attempted_datasets.contains(TABLE));

        // Pass 2: same PassCache rotates to cmcd first despite request.led == 0.
        rt.inner.remaining.set(64);
        let r2 = bundle_datasets_with_pass_cache(&store, "ck", 2, 4, &mut cache).unwrap();
        assert!(r2.cmcd_first);
        assert!(r2.cmcd.unwrap().is_ok());

        // Leader returning Err must not run sibling datasets.
        let rt_err = SelectiveRt {
            inner: RunRt::new(now_s as u64, 64),
            fail_cas_key: RefCell::new(None),
        };
        rt_err.inner.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (
                1,
                serde_json::json!({ "key": raw_key, "run_id": "r1", "catalog": { "version": 99, "generation": 1 } }),
            ),
        );
        rt_err.inner.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    led: 0,
                    next_hour: Some(HOUR),
                    revisited_at: now_s,
                    healed: now_s,
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        rt_err.inner.kv.borrow_mut().insert(
            CMCD_STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    led: 100,
                    next_hour: Some(HOUR),
                    revisited_at: now_s,
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let store_err = Store {
            runtime: &rt_err,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut cache_err = PassCache::default();
        let r_err =
            bundle_datasets_with_pass_cache(&store_err, "ck", 2, 4, &mut cache_err).unwrap();
        assert!(!r_err.cmcd_first);
        assert!(r_err.request.unwrap().is_err());
        assert!(r_err.cmcd.is_none());
    }

    #[test]
    fn request_bundle_purges_bundle_list_surrogate_when_bundle_maps_change() {
        let mut svc = test_service();
        svc.log_period = 60;
        svc.log_retention_days = 1;
        svc.cmcd.enabled = false;
        svc.rum.enabled = false;
        let now_s = HOUR + 600;
        let raw_key = format!("{}{}minute=05/r.json.gz", raw_prefix(&svc), hour_dir(HOUR));
        let rt = RunRt::new(now_s as u64, 64);
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": raw_key, "run_id": "r1" })),
        );
        rt.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    led: 0,
                    next_hour: Some(HOUR),
                    revisited_at: now_s,
                    healed: now_s,
                    hours: BTreeMap::from([(0, "expired".into())]),
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut cache = PassCache::default();
        let first = bundle_datasets_with_pass_cache(&store, "ck", 2, 4, &mut cache).unwrap();
        assert!(first.request.unwrap().is_ok());
        assert_eq!(
            rt.purged_tags.borrow().as_slice(),
            &[bundle_list_surrogate(&svc.service_id, TABLE, 0)]
        );

        rt.purged_tags.borrow_mut().clear();
        rt.remaining.set(64);
        let second = bundle_datasets_with_pass_cache(&store, "ck", 2, 4, &mut cache).unwrap();
        assert!(second.request.unwrap().is_ok());
        assert!(rt.purged_tags.borrow().is_empty());
    }

    #[test]
    fn list_all_many_batches_paginates_isolates_errors_and_respects_budget() {
        type ListRounds = Vec<Vec<(String, Option<String>)>>;
        struct BatchListRt {
            remaining: Cell<u32>,
            rounds: RefCell<ListRounds>,
        }
        impl SetupStores for BatchListRt {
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
        impl Runtime for BatchListRt {
            fn now(&self) -> u64 {
                0
            }
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn checks(&self, _: bool) -> Result<serde_json::Value, String> {
                Ok(serde_json::json!({}))
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                Ok(serde_json::json!({}))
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
            fn admin_fos_concurrent(&self) -> bool {
                true
            }
            fn admin_fos_many(
                &self,
                requests: Vec<crate::admin::FosRequest<'_>>,
            ) -> Vec<Result<crate::admin::FosResponse, String>> {
                let mut round = Vec::new();
                let mut out = Vec::new();
                for req in requests {
                    let mut prefix = String::new();
                    let mut token = None;
                    for (k, v) in url::form_urlencoded::parse(req.query.as_bytes()) {
                        if k == "prefix" {
                            prefix = v.into_owned();
                        } else if k == "continuation-token" {
                            token = Some(v.into_owned());
                        }
                    }
                    self.remaining.set(self.remaining.get().saturating_sub(1));
                    let resp = match (prefix.as_str(), token.as_deref()) {
                        ("p1/", None) => Ok(crate::admin::FosResponse {
                            status: 200,
                            body: br#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>p1/a</Key><Size>10</Size></Contents></ListBucketResult>"#.to_vec(),
                            cdn_cache: None,
                            retry_after: None,
                        }),
                        ("p2/", None) => Ok(crate::admin::FosResponse {
                            status: 200,
                            body: br#"<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t2</NextContinuationToken><Contents><Key>p2/a</Key><Size>1</Size></Contents></ListBucketResult>"#.to_vec(),
                            cdn_cache: None,
                            retry_after: None,
                        }),
                        ("p2/", Some("t2")) => Ok(crate::admin::FosResponse {
                            status: 200,
                            body: br#"<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>p2/b</Key><Size>2</Size></Contents></ListBucketResult>"#.to_vec(),
                            cdn_cache: None,
                            retry_after: None,
                        }),
                        ("p3/", None) => Ok(crate::admin::FosResponse {
                            status: 503,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        }),
                        _ => Ok(crate::admin::FosResponse {
                            status: 200,
                            body: br#"<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t4</NextContinuationToken><Contents><Key>p4/a</Key><Size>1</Size></Contents></ListBucketResult>"#.to_vec(),
                            cdn_cache: None,
                            retry_after: None,
                        }),
                    };
                    round.push((prefix, token));
                    out.push(resp);
                }
                self.rounds.borrow_mut().push(round);
                out
            }
        }

        let svc = test_service();
        let rt = BatchListRt {
            remaining: Cell::new(10),
            rounds: RefCell::new(Vec::new()),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let ctx = Ctx {
            store: &store,
            cdn_key: "ck",
            reserve: 2,
            windows: WINDOWS.into(),
            bundles: BUNDLES.into(),
            marker: "summary=",
            now: HOUR + HOUR_S,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let res = ctx.list_all_many(&[("p1/", None), ("p2/", None), ("p3/", None)]);
        assert_eq!(
            *rt.rounds.borrow(),
            vec![
                vec![
                    ("p1/".into(), None),
                    ("p2/".into(), None),
                    ("p3/".into(), None),
                ],
                vec![("p2/".into(), Some("t2".into()))],
            ]
        );
        assert_eq!(res[0].as_ref().unwrap().as_ref().unwrap()[0].key, "p1/a");
        let p2_keys: Vec<&str> = res[1]
            .as_ref()
            .unwrap()
            .as_ref()
            .unwrap()
            .iter()
            .map(|o| o.key.as_str())
            .collect();
        assert_eq!(p2_keys, vec!["p2/a", "p2/b"]);
        assert_eq!(
            res[2].as_ref().unwrap().as_ref().unwrap_err(),
            "list_http_503"
        );

        rt.rounds.borrow_mut().clear();
        rt.remaining.set(4);
        let cut = ctx.list_all_many(&[("p1/", None), ("p4/", None)]);
        assert_eq!(rt.rounds.borrow().len(), 1);
        assert!(cut[0].as_ref().unwrap().is_ok());
        assert!(cut[1].is_none());
    }

    #[test]
    fn revisit_prefetches_multiple_non_catalog_hours_in_one_list_many_round() {
        struct RevisitBatchRt {
            kv: RefCell<BTreeMap<String, (u64, serde_json::Value)>>,
            remaining: Cell<u32>,
            rounds: RefCell<Vec<Vec<String>>>,
            hours: Vec<i64>,
            windows: String,
            now_s: u64,
        }
        impl SetupStores for RevisitBatchRt {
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
        impl Runtime for RevisitBatchRt {
            fn now(&self) -> u64 {
                self.now_s
            }
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                Ok(match name {
                    "cdn_key" => Some("cdn".into()),
                    "ak" => Some("ak".into()),
                    "sk" => Some("sk".into()),
                    _ => None,
                })
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([0; 32])
            }
            fn checks(&self, _: bool) -> Result<serde_json::Value, String> {
                Ok(serde_json::json!({}))
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                Ok(serde_json::json!({}))
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(32)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                self.remaining.set(self.remaining.get().saturating_sub(1));
                Ok(self
                    .kv
                    .borrow()
                    .get(key)
                    .map(|(g, v)| crate::admin::Record {
                        generation: g.to_string(),
                        value: v.clone(),
                    }))
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<bool, String> {
                self.remaining.set(self.remaining.get().saturating_sub(1));
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|(g, _)| g.to_string()).as_deref() != expected {
                    return Ok(false);
                }
                let next_gen = kv.get(key).map_or(1, |(g, _)| g + 1);
                kv.insert(key.to_owned(), (next_gen, value.clone()));
                Ok(true)
            }
            fn admin_fos_concurrent(&self) -> bool {
                true
            }
            fn admin_fos(
                &self,
                req: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                self.admin_fos_many(vec![req]).pop().unwrap()
            }
            fn admin_fos_many(
                &self,
                requests: Vec<crate::admin::FosRequest<'_>>,
            ) -> Vec<Result<crate::admin::FosResponse, String>> {
                let mut prefixes = Vec::new();
                let mut out = Vec::new();
                for req in requests {
                    self.remaining.set(self.remaining.get().saturating_sub(1));
                    let mut prefix = String::new();
                    let mut delimiter = None;
                    for (k, v) in url::form_urlencoded::parse(req.query.as_bytes()) {
                        if k == "prefix" {
                            prefix = v.into_owned();
                        } else if k == "delimiter" {
                            delimiter = Some(v.into_owned());
                        }
                    }
                    let mut body =
                        String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                    if delimiter.as_deref() == Some("/") {
                        let mut seen = BTreeSet::new();
                        for &h in &self.hours {
                            let hdir = format!("{}{}", self.windows, hour_dir(h));
                            if let Some(rest) = hdir.strip_prefix(&prefix) {
                                if let Some(slash) = rest.find('/') {
                                    let common = format!("{prefix}{}", &rest[..=slash]);
                                    if seen.insert(common.clone()) {
                                        body.push_str(&format!(
                                            "<CommonPrefixes><Prefix>{common}</Prefix></CommonPrefixes>"
                                        ));
                                    }
                                }
                            }
                        }
                    } else if prefix == format!("{}{}", self.windows, hour_dir(self.hours[3])) {
                        out.push(Ok(crate::admin::FosResponse {
                            status: 503,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        }));
                        prefixes.push(prefix);
                        continue;
                    }
                    body.push_str("</ListBucketResult>");
                    prefixes.push(prefix);
                    out.push(Ok(crate::admin::FosResponse {
                        status: 200,
                        body: body.into_bytes(),
                        cdn_cache: None,
                        retry_after: None,
                    }));
                }
                self.rounds.borrow_mut().push(prefixes);
                out
            }
        }

        let mut svc = test_service();
        svc.log_period = 60;
        svc.log_retention_days = 1;
        let base_day = 1_700_006_400i64;
        let hours: Vec<i64> = (0..5).map(|i| base_day + i * HOUR_S).collect();
        let next = base_day + 5 * HOUR_S;
        let now_s = (next + 120) as u64;
        let svc_scope = scope(&svc);
        let windows = format!("{svc_scope}processed/{CMCD_TABLE}/");
        let bundles = bundle_prefix(&svc_scope, CMCD_TABLE);
        let rt = RevisitBatchRt {
            kv: RefCell::new(BTreeMap::from([(
                CMCD_STATE_KEY.to_owned(),
                (
                    1,
                    serde_json::to_value(State {
                        next_hour: Some(next),
                        revisited_at: 0,
                        healed: now_s as i64,
                        ..State::default()
                    })
                    .unwrap(),
                ),
            )])),
            remaining: Cell::new(32),
            rounds: RefCell::new(Vec::new()),
            hours: hours.clone(),
            windows: windows.clone(),
            now_s,
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut wm_cache = None;
        let report = run::<_, FakeFold>(
            &store,
            "ck",
            2,
            None,
            true,
            &mut wm_cache,
            Spec {
                dataset: CMCD_TABLE,
                state_key: CMCD_STATE_KEY,
                windows,
                bundles,
                marker: "summary=",
                caller: "test",
                catalog: false,
                pass: DatasetPass::default(),
            },
        )
        .unwrap();
        let expected_hour_batch: Vec<String> = hours[1..5]
            .iter()
            .map(|&h| format!("{}{}", rt.windows, hour_dir(h)))
            .collect();
        assert!(
            rt.rounds.borrow().contains(&expected_hour_batch),
            "expected batched revisit hour list_many round {expected_hour_batch:?}, got {:?}",
            *rt.rounds.borrow()
        );
        assert_eq!(report.errors, vec!["list_http_503".to_owned()]);
    }

    #[test]
    fn open_hour_mutation_purges_only_touched_utc_day_surrogate() {
        let day0 = DAY;
        let day1 = DAY + DAY_S;
        assert_eq!(
            changed_bundle_days(
                [
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                    &BTreeMap::from([(day0, "h0".into()), (day1, "h1".into())]),
                    &BTreeMap::from([(day0, "d0".into())]),
                ],
                [
                    &BTreeMap::from([(day1 + HOUR_S, "o1".into())]),
                    &BTreeMap::new(),
                    &BTreeMap::from([(day0, "h0".into()), (day1, "h1-new".into())]),
                    &BTreeMap::from([(day0, "d0".into())]),
                ],
            ),
            BTreeSet::from([day1])
        );
        assert_eq!(
            changed_bundle_days(
                [
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                    &BTreeMap::from([(day0, "h0".into())]),
                    &BTreeMap::new(),
                ],
                [
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                    &BTreeMap::from([(day0, "h0".into()), (day1, "h1".into())]),
                    &BTreeMap::new(),
                ],
            ),
            BTreeSet::from([day1])
        );

        let mut svc = test_service();
        svc.log_period = 60;
        svc.log_retention_days = 7;
        let scope_prefix = scope(&svc);
        let windows = cmcd_summary::cmcd_summary_prefix(&scope_prefix, TABLE);
        let bundles = bundle_prefix(&scope_prefix, CMCD_TABLE);
        let now_s = day1 + 1800;
        let raw_key = format!("{}{}minute=25/r.json.gz", raw_prefix(&svc), hour_dir(day1));
        let rt = RunRt::new(now_s as u64, 64);
        for i in 0..OPEN_BUNDLE_MIN as i64 {
            let a = day1 + i * 60;
            rt.objects.borrow_mut().insert(
                format!(
                    "{windows}{}window={a}-{}-r1-n1.parquet",
                    hour_dir(day1),
                    a + 60
                ),
                b"w".to_vec(),
            );
        }
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": raw_key, "run_id": "r1" })),
        );
        rt.kv.borrow_mut().insert(
            CMCD_STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    next_hour: Some(day1),
                    revisited_at: now_s,
                    healed: now_s,
                    hours: BTreeMap::from([(day0, "day0-hour".into())]),
                    days: BTreeMap::from([(day0, "day0-day".into())]),
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut wm_cache = None;
        let report = run::<_, FakeFold>(
            &store,
            "ck",
            2,
            None,
            true,
            &mut wm_cache,
            Spec {
                dataset: CMCD_TABLE,
                state_key: CMCD_STATE_KEY,
                windows,
                bundles,
                marker: "window=",
                caller: "test",
                catalog: false,
                pass: DatasetPass::default(),
            },
        )
        .unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert_eq!(
            rt.purged_tags.borrow().as_slice(),
            &[bundle_list_surrogate(&svc.service_id, CMCD_TABLE, day1)],
            "open-hour mutation on day 1 must not purge closed day 0"
        );
    }

    #[test]
    fn catalog_hour_reuses_empty_open_partials_and_lists_when_absent() {
        let svc = test_service();
        let reserve = 1;
        let rt = GateRt::new(64);
        let orphan = format!(
            "{WINDOWS}{}partial=c1-n1-h0000000000000000.parquet",
            hour_dir(HOUR)
        );
        rt.objects.borrow_mut().insert(win_key(0), b"w".to_vec());
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let catalog = Head {
            version: VERSION,
            generation: 5,
            ..Default::default()
        };
        let mut ctx = make_ctx(&store, reserve, catalog);
        ctx.present.insert(DAY, BTreeSet::from([HOUR]));
        let windows = BTreeSet::from([win_key(0)]);

        // Same-pass empty partial cache skips the partial= LIST and clears on completion.
        let mut state = State {
            inventory: Some(completed_inventory(windows.clone(), true)),
            ..Default::default()
        };
        let mut open_partials = BTreeMap::from([(HOUR, Vec::new())]);
        let step = ctx
            .hour::<FakeFold>(&mut state, HOUR, Some(&mut open_partials))
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert!(ctx.publication.is_some());
        assert_eq!(rt.partial_lists.get(), 0);
        assert!(!open_partials.contains_key(&HOUR));

        // Empty Step::Pending with zero bytes written caches [] so a retry skips re-listing.
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        ctx.publication = None;
        rt.vcpu.set(VCPU_STOP_MS);
        let mut state_retry = State {
            inventory: Some(completed_inventory(windows.clone(), true)),
            ..Default::default()
        };
        let mut retry_partials = BTreeMap::new();
        let step = ctx
            .hour::<FakeFold>(&mut state_retry, HOUR, Some(&mut retry_partials))
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 1);
        assert_eq!(retry_partials.get(&HOUR), Some(&Vec::new()));

        rt.vcpu.set(0);
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        let step = ctx
            .hour::<FakeFold>(&mut state_retry, HOUR, Some(&mut retry_partials))
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert!(ctx.publication.is_some());
        assert_eq!(rt.partial_lists.get(), 1);
        assert!(!retry_partials.contains_key(&HOUR));

        // Fresh invocation (no open_partials entry, e.g. after crash) always lists and reclaims orphans.
        rt.objects
            .borrow_mut()
            .insert(orphan.clone(), b"orphan".to_vec());
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        ctx.publication = None;
        let mut state_fresh = State {
            inventory: Some(completed_inventory(windows, true)),
            ..Default::default()
        };
        let step = ctx.hour::<FakeFold>(&mut state_fresh, HOUR, None).unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 2);
        assert!(!rt.objects.borrow().contains_key(&orphan));
    }

    #[test]
    fn drop_missing_keeps_sha256_bundles_via_bundle_prefix_scan() {
        let svc = test_service();
        let rt = GateRt::new(64);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let ref_key = format!("{}processed/_catalog/bundle-h0.json", scope(&svc));
        let file_key = format!(
            "{BUNDLES}sha256={}/{}hour_bundle=00-c1-n1-h0000000000000000.parquet",
            "a".repeat(64),
            day_dir(DAY)
        );
        rt.objects
            .borrow_mut()
            .insert(file_key.clone(), b"parquet".to_vec());
        let catalog = Head {
            version: VERSION,
            generation: 5,
            hour_bundles: BTreeMap::from([(
                DAY,
                Reference {
                    key: ref_key.clone(),
                    generation: 5,
                },
            )]),
            ..Default::default()
        };
        let mut ctx = make_ctx(&store, 1, catalog);
        let mut state = State {
            files: BTreeMap::from([(ref_key, file_key.clone())]),
            ..Default::default()
        };
        assert!(ctx.drop_missing(&mut state).unwrap());
        assert_eq!(rt.folder_lists.get(), 1);
        assert_eq!(ctx.referenced, Some(BTreeSet::from([file_key])));
    }

    #[test]
    fn cmcd_open_bundle_refreshes_after_two_settled_windows() {
        let svc = test_service();
        let rt = GateRt::new(64);
        let cmcd_windows = format!("{}processed/cmcd_summary/", scope(&svc));
        let cmcd_bundles = format!("{}processed/summary_bundle/{CMCD_TABLE}/", scope(&svc));
        for i in 0..2i64 {
            let key = format!(
                "{cmcd_windows}{}window={}-{}-p1s0-n1.parquet",
                hour_dir(HOUR),
                HOUR + i * 60,
                HOUR + (i + 1) * 60
            );
            rt.objects.borrow_mut().insert(key, b"w".to_vec());
        }
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = make_ctx(&store, 1, Head::default());
        ctx.windows = cmcd_windows;
        ctx.bundles = cmcd_bundles.clone();
        ctx.marker = "window=";
        let mut state = State::default();
        let step = ctx
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + HOUR_S, None, None)
            .unwrap();
        assert!(matches!(step, Step::Done));
        let opens: Vec<String> = rt
            .objects
            .borrow()
            .keys()
            .filter(|k| k.starts_with(&cmcd_bundles) && k.contains("open_bundle="))
            .cloned()
            .collect();
        assert_eq!(
            opens.len(),
            1,
            "expected CMCD open_bundle after 2 windows: {opens:?}"
        );
        assert_eq!(parse_name(&opens[0]).unwrap().count, 2);

        // Request hours still require OPEN_BUNDLE_MIN (6) settled windows.
        let req_rt = GateRt::new(64);
        for i in 0..2i64 {
            req_rt
                .objects
                .borrow_mut()
                .insert(win_key(i), b"w".to_vec());
        }
        let req_store = Store {
            runtime: &req_rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut req_ctx = make_ctx(&req_store, 1, Head::default());
        let mut req_state = State::default();
        let step = req_ctx
            .open_hour_with_check::<FakeFold>(&mut req_state, HOUR, HOUR + HOUR_S, None, None)
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert!(req_rt
            .objects
            .borrow()
            .keys()
            .all(|k| !k.contains("open_bundle=")));
    }

    #[test]
    fn open_bundle_snapshot_due_caps_small_datasets_and_preserves_request_budget() {
        let svc = test_service();
        // Request hours stay at 3 * MAX_SOURCES (48) to preserve live-ingest PUT/latency headroom.
        let req_rt = GateRt::new(64);
        let req_windows: Vec<String> = (0..40).map(win_key).collect();
        for key in &req_windows {
            req_rt
                .objects
                .borrow_mut()
                .insert(key.clone(), b"w".to_vec());
        }
        let req_store = Store {
            runtime: &req_rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut req_ctx = make_ctx(&req_store, 1, Head::default());
        let mut req_state = State::default();
        for _ in 0..2 {
            req_rt.remaining.set(64);
            let step = req_ctx
                .open_hour_with_check::<FakeFold>(&mut req_state, HOUR, HOUR + HOUR_S, None, None)
                .unwrap();
            assert!(matches!(step, Step::Pending));
            assert!(req_rt
                .objects
                .borrow()
                .keys()
                .all(|k| !k.contains("open_bundle=")));
        }

        // CMCD/RUM hours refresh after the first batch once >= SMALL_OPEN_BUNDLE_MAX_NEW (8) fold.
        for (table, marker) in [(CMCD_TABLE, "window="), (RUM_TABLE, "summary=")] {
            let rt = GateRt::new(64);
            let windows_prefix = format!("{}processed/{table}/", scope(&svc));
            let bundles_prefix = format!("{}processed/summary_bundle/{table}/", scope(&svc));
            for i in 0..60i64 {
                let key = format!(
                    "{windows_prefix}{}{marker}{}-{}-p1s0-n1.parquet",
                    hour_dir(HOUR),
                    HOUR + i * 60,
                    HOUR + (i + 1) * 60
                );
                rt.objects.borrow_mut().insert(key, b"w".to_vec());
            }
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let mut ctx = make_ctx(&store, 1, Head::default());
            ctx.windows = windows_prefix;
            ctx.bundles = bundles_prefix.clone();
            ctx.marker = marker;
            let mut state = State::default();
            let step = ctx
                .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + HOUR_S, None, None)
                .unwrap();
            assert!(matches!(step, Step::Pending));
            let opens: Vec<String> = rt
                .objects
                .borrow()
                .keys()
                .filter(|k| k.starts_with(&bundles_prefix) && k.contains("open_bundle="))
                .cloned()
                .collect();
            assert_eq!(
                opens.len(),
                1,
                "expected {table} open_bundle refresh after first {SMALL_MAX_SOURCES}-window batch with windows still waiting"
            );
            assert_eq!(parse_name(&opens[0]).unwrap().count, SMALL_MAX_SOURCES);
        }
    }

    #[test]
    fn small_open_hour_folds_past_max_sources_within_call_cap_and_keeps_request_at_max_sources() {
        let svc = test_service();
        for (table, marker) in [(CMCD_TABLE, "window="), (RUM_TABLE, "summary=")] {
            let rt = GateRt::new(64);
            let windows_prefix = format!("{}processed/{table}/", scope(&svc));
            let bundles_prefix = format!("{}processed/summary_bundle/{table}/", scope(&svc));
            for i in 0..60i64 {
                let key = format!(
                    "{windows_prefix}{}{marker}{}-{}-p1s0-n1.parquet",
                    hour_dir(HOUR),
                    HOUR + i * 60,
                    HOUR + (i + 1) * 60
                );
                rt.objects.borrow_mut().insert(key, b"w".to_vec());
            }
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let mut ctx = make_ctx(&store, 1, Head::default());
            ctx.windows = windows_prefix;
            ctx.bundles = bundles_prefix.clone();
            ctx.marker = marker;
            let mut state = State::default();
            let step = ctx
                .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + HOUR_S, None, None)
                .unwrap();
            assert!(matches!(step, Step::Pending));
            let opens: Vec<String> = rt
                .objects
                .borrow()
                .keys()
                .filter(|k| k.starts_with(&bundles_prefix) && k.contains("open_bundle="))
                .cloned()
                .collect();
            assert_eq!(opens.len(), 1, "expected 1 open_bundle for {table}");
            assert_eq!(
                parse_name(&opens[0]).unwrap().count,
                SMALL_MAX_SOURCES,
                "expected {table} open_hour to fold up to SMALL_MAX_SOURCES ({SMALL_MAX_SOURCES})"
            );
        }

        // Fastly's 32-backend-call cap and WORKER_CALL_RESERVE must still stop folding cleanly.
        let rt32 = GateRt::new(32);
        let cmcd_windows = format!("{}processed/{CMCD_TABLE}/", scope(&svc));
        let cmcd_bundles = format!("{}processed/summary_bundle/{CMCD_TABLE}/", scope(&svc));
        for i in 0..60i64 {
            let key = format!(
                "{cmcd_windows}{}window={}-{}-p1s0-n1.parquet",
                hour_dir(HOUR),
                HOUR + i * 60,
                HOUR + (i + 1) * 60
            );
            rt32.objects.borrow_mut().insert(key, b"w".to_vec());
        }
        let store32 = Store {
            runtime: &rt32,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx32 = make_ctx(&store32, WORKER_CALL_RESERVE, Head::default());
        ctx32.windows = cmcd_windows;
        ctx32.bundles = cmcd_bundles.clone();
        ctx32.marker = "window=";
        let mut state32 = State::default();
        let step32 = ctx32
            .open_hour_with_check::<FakeFold>(&mut state32, HOUR, HOUR + HOUR_S, None, None)
            .unwrap();
        assert!(matches!(step32, Step::Pending));
        assert!(
            rt32.remaining.get() > WORKER_CALL_RESERVE,
            "32-call cap left {} calls (need reserve {} + state CAS)",
            rt32.remaining.get(),
            WORKER_CALL_RESERVE
        );
        let opens32: Vec<String> = rt32
            .objects
            .borrow()
            .keys()
            .filter(|k| k.starts_with(&cmcd_bundles) && k.contains("open_bundle="))
            .cloned()
            .collect();
        assert_eq!(opens32.len(), 1);
        assert!(
            parse_name(&opens32[0]).unwrap().count > MAX_SOURCES,
            "expected cmcd_summary under 32-call cap to fold more than MAX_SOURCES ({MAX_SOURCES}), got {}",
            parse_name(&opens32[0]).unwrap().count
        );

        // Request hours remain capped at MAX_SOURCES (16).
        let req_rt = GateRt::new(64);
        for i in 0..60i64 {
            req_rt
                .objects
                .borrow_mut()
                .insert(win_key(i), b"w".to_vec());
        }
        let req_store = Store {
            runtime: &req_rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut req_ctx = make_ctx(&req_store, 1, Head::default());
        let mut req_state = State::default();
        let req_step = req_ctx
            .open_hour_with_check::<FakeFold>(&mut req_state, HOUR, HOUR + HOUR_S, None, None)
            .unwrap();
        assert!(matches!(req_step, Step::Pending));
        assert_eq!(req_ctx.report.sources, MAX_SOURCES as u64);
    }

    #[test]
    fn cmcd_and_rum_continue_across_open_hours_after_writes_while_request_stops() {
        let mut svc = test_service();
        svc.log_period = 60;
        svc.log_retention_days = 7;
        svc.rum.log_period = 60;
        svc.rum_retention_days = 7;
        let scope_prefix = scope(&svc);
        let h0 = DAY;
        let h1 = DAY + HOUR_S;
        let now_s = h1 + 540;
        let cases = [
            (
                CMCD_TABLE,
                CMCD_STATE_KEY,
                cmcd_summary::cmcd_summary_prefix(&scope_prefix, TABLE),
                bundle_prefix(&scope_prefix, CMCD_TABLE),
                "window=",
                WATERMARK_KEY.to_owned(),
                format!("{}{}minute=08/r.json.gz", raw_prefix(&svc), hour_dir(h1)),
                2i64,
                true,
            ),
            (
                RUM_TABLE,
                RUM_STATE_KEY,
                rum_summary::prefix(&scope_prefix),
                bundle_prefix(&scope_prefix, RUM_TABLE),
                "summary=",
                crate::ingest::watermark_key(crate::ingest::rum::STREAM),
                format!("{scope_prefix}raw/rum/{}minute=08/r.json.gz", hour_dir(h1)),
                2i64,
                true,
            ),
            (
                TABLE,
                STATE_KEY,
                format!("{scope_prefix}processed/summary/request/"),
                bundle_prefix(&scope_prefix, TABLE),
                "summary=",
                WATERMARK_KEY.to_owned(),
                format!("{}{}minute=08/r.json.gz", raw_prefix(&svc), hour_dir(h1)),
                6i64,
                false,
            ),
        ];
        for (dataset, state_key, windows, bundles, marker, wm_key, raw_key, count, expect_both) in
            cases
        {
            let rt = RunRt::new(now_s as u64, 64);
            for hour in [h0, h1] {
                for i in 0..count {
                    let a = hour + i * 60;
                    rt.objects.borrow_mut().insert(
                        format!(
                            "{windows}{}{marker}{a}-{}-r1-n1.parquet",
                            hour_dir(hour),
                            a + 60
                        ),
                        b"w".to_vec(),
                    );
                }
            }
            rt.kv.borrow_mut().insert(
                wm_key,
                (1, serde_json::json!({ "key": raw_key, "run_id": "r1" })),
            );
            rt.kv.borrow_mut().insert(
                state_key.to_owned(),
                (
                    1,
                    serde_json::to_value(State {
                        next_hour: Some(h0),
                        revisited_at: now_s,
                        healed: now_s,
                        ..State::default()
                    })
                    .unwrap(),
                ),
            );
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let mut wm_cache = None;
            let report = run::<_, FakeFold>(
                &store,
                "ck",
                WORKER_CALL_RESERVE,
                None,
                true,
                &mut wm_cache,
                Spec {
                    dataset,
                    state_key,
                    windows,
                    bundles: bundles.clone(),
                    marker,
                    caller: "test",
                    catalog: false,
                    pass: DatasetPass::default(),
                },
            )
            .unwrap();
            assert!(report.errors.is_empty(), "{dataset}: {:?}", report.errors);
            let opens: Vec<String> = rt
                .objects
                .borrow()
                .keys()
                .filter(|k| k.starts_with(&bundles) && k.contains("open_bundle="))
                .cloned()
                .collect();
            if expect_both || dataset == TABLE {
                assert!(
                    !report.more_pending,
                    "{dataset} should finish both open hours in one pass"
                );
                assert_eq!(opens.len(), 2, "{dataset} open_bundles: {opens:?}");
                assert!(opens.iter().any(|k| k.contains("open_bundle=00-")));
                assert!(opens.iter().any(|k| k.contains("open_bundle=01-")));
            } else {
                assert!(
                    report.more_pending,
                    "{dataset} should stop after first open hour writes bytes"
                );
                assert_eq!(opens.len(), 1, "{dataset} open_bundles: {opens:?}");
                assert!(opens[0].contains("open_bundle=00-"));
            }
        }
    }

    #[test]
    fn pass_cache_skips_upfront_reads_rotates_and_clears_disabled() {
        struct BumpRt {
            inner: RunRt,
            fail_cas_key: RefCell<Option<String>>,
        }
        impl SetupStores for BumpRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.inner.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.inner.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for BumpRt {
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
            fn checks(&self, b: bool) -> Result<serde_json::Value, String> {
                self.inner.checks(b)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn vcpu_ms(&self) -> u64 {
                self.inner.vcpu_ms()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.inner.heap_mib()
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<bool, String> {
                if self.fail_cas_key.borrow().as_deref() == Some(key) {
                    self.inner.spend()?;
                    return Ok(false);
                }
                self.inner.admin_cas(key, expected, value)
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
            fn admin_cdn_get(
                &self,
                service_id: &str,
                key: &str,
                cdn_key: &str,
                max_bytes: usize,
                timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                self.inner
                    .admin_cdn_get(service_id, key, cdn_key, max_bytes, timeout)
            }
        }

        let mut svc = test_service();
        svc.log_period = 60;
        svc.log_retention_days = 1;
        svc.cmcd.enabled = true;
        svc.rum.enabled = false;
        let now_s = HOUR + HOUR_S + 1200;
        let raw_key = format!("{}{}minute=05/r.json.gz", raw_prefix(&svc), hour_dir(now_s));
        let rt = BumpRt {
            inner: RunRt::new(now_s as u64, 64),
            fail_cas_key: RefCell::new(None),
        };
        rt.inner.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": raw_key, "run_id": "r1" })),
        );
        rt.inner.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    led: 100,
                    next_hour: Some(HOUR),
                    revisited_at: now_s,
                    healed: now_s,
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        rt.inner.kv.borrow_mut().insert(
            CMCD_STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    led: 0,
                    next_hour: Some(now_s + HOUR_S),
                    revisited_at: now_s,
                    healed: now_s,
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut cache = PassCache::default();
        // Pass 1 stops after idle CMCD so request stays unvisited, seeding last_led/last_pending.
        rt.inner.vcpu.set(VCPU_STOP_MS / 2);
        let r1 = bundle_datasets_with_pass_cache(&store, "ck", 2, 4, &mut cache).unwrap();
        assert!(r1.cmcd_first);
        let cmcd1 = r1.cmcd.unwrap().unwrap();
        assert!(cmcd1.more_pending);
        assert_eq!(cmcd1.stopped, Some("vcpu"));
        assert!(r1.request.is_none());
        assert_eq!(cache.last_led.get(TABLE), Some(&100));
        assert_eq!(cache.last_pending.get(TABLE), Some(&true));
        assert_eq!(cache.last_led.get(CMCD_TABLE), Some(&now_s));
        assert_eq!(cache.last_pending.get(CMCD_TABLE), Some(&false));

        // Pass 2 skips upfront STATE_KEY read (request never runs) and rotates CMCD -> request.
        rt.inner.kv_reads.borrow_mut().clear();
        rt.inner.remaining.set(64);
        rt.inner.vcpu.set(VCPU_STOP_MS / 2);
        rt.inner.kv.borrow_mut().insert(
            CMCD_STATE_KEY.to_owned(),
            (
                2,
                serde_json::to_value(State {
                    led: 0,
                    next_hour: Some(now_s + HOUR_S),
                    revisited_at: now_s,
                    healed: now_s,
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        cache.last_led.insert(CMCD_TABLE.to_owned(), 0);
        *rt.fail_cas_key.borrow_mut() = Some(CMCD_STATE_KEY.to_owned());
        let r2 = bundle_datasets_with_pass_cache(&store, "ck", 2, 4, &mut cache).unwrap();
        assert!(r2.cmcd_first);
        assert!(r2.request.is_none());
        assert!(rt
            .inner
            .kv_reads
            .borrow()
            .iter()
            .all(|k| k.as_str() != STATE_KEY));
        let cmcd2 = r2.cmcd.unwrap().unwrap();
        assert!(cmcd2.more_pending);
        assert_eq!(cmcd2.cas_conflicts, 1);
        assert_eq!(cache.last_led.get(CMCD_TABLE), Some(&0));
        assert!(cache.attempted_datasets.contains(CMCD_TABLE));

        // Pass 3: disabled CMCD/RUM entries are scrubbed from last_led and last_pending.
        let mut disabled_svc = svc.clone();
        disabled_svc.cmcd.enabled = false;
        disabled_svc.rum.enabled = false;
        cache.last_led.insert(RUM_TABLE.to_owned(), 7);
        cache.last_pending.insert(RUM_TABLE.to_owned(), true);
        let disabled_store = Store {
            runtime: &rt,
            service: &disabled_svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut rum_cache = cache.clone();
        rum_cache.idle_datasets.insert(TABLE.to_owned());
        let _ =
            bundle_datasets_with_pass_cache(&disabled_store, "ck", 2, 4, &mut rum_cache).unwrap();
        assert!(!rum_cache.last_led.contains_key(CMCD_TABLE));
        assert!(!rum_cache.last_pending.contains_key(CMCD_TABLE));
        assert!(!rum_cache.last_led.contains_key(RUM_TABLE));
        assert!(!rum_cache.last_pending.contains_key(RUM_TABLE));

        // Pass 4: RUM-only pass with cached last_led[RUM_TABLE] skips WATERMARK_KEY read.
        let mut rum_svc = test_service();
        rum_svc.cmcd.enabled = false;
        rum_svc.rum.enabled = true;
        let rum_rt = RunRt::new(now_s as u64, 64);
        let rum_store = Store {
            runtime: &rum_rt,
            service: &rum_svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut only_rum = PassCache {
            idle_datasets: BTreeSet::from([TABLE.to_owned()]),
            last_led: BTreeMap::from([(RUM_TABLE.to_owned(), 10)]),
            last_pending: BTreeMap::from([(RUM_TABLE.to_owned(), false)]),
            ..PassCache::default()
        };
        let r_rum = bundle_datasets_with_pass_cache(&rum_store, "ck", 2, 4, &mut only_rum).unwrap();
        assert!(r_rum.rum.is_some());
        assert!(rum_rt
            .kv_reads
            .borrow()
            .iter()
            .all(|k| k.as_str() != WATERMARK_KEY));

        // Pass 5: state CAS failure leaves cached last_led at prior value.
        let mut fail_svc = test_service();
        fail_svc.cmcd.enabled = false;
        fail_svc.rum.enabled = false;
        let fail_rt = BumpRt {
            inner: RunRt::new(now_s as u64, 64),
            fail_cas_key: RefCell::new(Some(STATE_KEY.to_owned())),
        };
        fail_rt.inner.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": raw_key, "run_id": "r1" })),
        );
        fail_rt.inner.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    led: 55,
                    next_hour: Some(HOUR),
                    revisited_at: now_s,
                    healed: now_s,
                    hours: BTreeMap::from([(0, "expired".into())]),
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let fail_store = Store {
            runtime: &fail_rt,
            service: &fail_svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut fail_cache = PassCache::default();
        let r_fail =
            bundle_datasets_with_pass_cache(&fail_store, "ck", 2, 4, &mut fail_cache).unwrap();
        assert_eq!(r_fail.request.unwrap().unwrap().cas_conflicts, 1);
        assert_eq!(fail_cache.last_led.get(TABLE), Some(&55));
    }

    #[test]
    fn cleanup_defers_under_pressure_and_runs_when_urgent() {
        struct FreshWmRt {
            inner: RunRt,
        }
        impl SetupStores for FreshWmRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.inner.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.inner.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for FreshWmRt {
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
            fn checks(&self, b: bool) -> Result<serde_json::Value, String> {
                self.inner.checks(b)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn vcpu_ms(&self) -> u64 {
                self.inner.vcpu_ms()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.inner.heap_mib()
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                self.inner.admin_get(key)
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<bool, String> {
                self.inner.admin_cas(key, expected, value)
            }
            fn admin_cas_gen(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<(bool, Option<String>), String> {
                let ok = self.inner.admin_cas(key, expected, value)?;
                let next_gen = ok
                    .then(|| self.inner.kv.borrow().get(key).map(|(g, _)| g.to_string()))
                    .flatten();
                Ok((ok, next_gen))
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
            fn admin_cdn_get(
                &self,
                service_id: &str,
                key: &str,
                cdn_key: &str,
                max_bytes: usize,
                timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                self.inner
                    .admin_cdn_get(service_id, key, cdn_key, max_bytes, timeout)
            }
        }

        let svc = test_service();
        let now_s = HOUR + HOUR_S + 1200;
        let run_cleanup_case =
            |remaining: u32, with_pub: bool, retired_at: u64, extra_tombstones: usize| -> bool {
                let rt = FreshWmRt {
                    inner: RunRt::new(now_s as u64, 64),
                };
                let wm_rec = seed_closed_hour_run(&rt.inner, now_s, HOUR);
                let due_retired = format!("{BUNDLES}{}open_bundle=08-due.parquet", day_dir(DAY));
                let mut wm_cache = Some(Some(wm_rec));
                if with_pub {
                    // Capture a deferred publication using a separate build pass first.
                    rt.inner.vcpu_on_put.set(Some(VCPU_STOP_MS));
                    let prep_store = Store {
                        runtime: &rt.inner,
                        service: &svc,
                        access_key: "ak".into(),
                        secret_key: "sk".into(),
                        started: Instant::now(),
                        vcpu_start: 0,
                    };
                    let _ =
                        run_request_fake(&prep_store, false, &mut wm_cache, DatasetPass::default());
                    rt.inner.vcpu.set(0);
                    rt.inner.vcpu_on_put.set(None);
                }
                {
                    let mut kv = rt.inner.kv.borrow_mut();
                    let entry = kv.get_mut(WATERMARK_KEY).unwrap();
                    let mut h = crate::ingest::catalog::head(&entry.1).unwrap();
                    h.bundle_retired.insert(due_retired.clone(), retired_at);
                    for i in 0..extra_tombstones {
                        h.bundle_retired
                            .insert(format!("pending-{i}"), now_s as u64 + 60);
                    }
                    entry.1["catalog"] = serde_json::to_value(h).unwrap();
                }
                rt.inner
                    .objects
                    .borrow_mut()
                    .insert(due_retired.clone(), b"old".to_vec());
                wm_cache = Some(Some(crate::admin::Record {
                    generation: rt.inner.kv.borrow()[WATERMARK_KEY].0.to_string(),
                    value: rt.inner.kv.borrow()[WATERMARK_KEY].1.clone(),
                }));
                rt.inner.remaining.set(remaining);
                let reserve = 2u32;
                let store = Store {
                    runtime: &rt,
                    service: &svc,
                    access_key: "ak".into(),
                    secret_key: "sk".into(),
                    started: Instant::now(),
                    vcpu_start: 0,
                };
                let scope_dir = scope(&svc);
                let _ = run::<FreshWmRt, FakeFold>(
                    &store,
                    "cdn",
                    reserve,
                    None,
                    false,
                    &mut wm_cache,
                    Spec {
                        dataset: TABLE,
                        windows: summary::summary_prefix(&scope_dir, TABLE),
                        bundles: bundle_prefix(&scope_dir, TABLE),
                        marker: "summary=",
                        state_key: STATE_KEY,
                        catalog: true,
                        caller: "cron:summary_bundle",
                        pass: DatasetPass::default(),
                    },
                )
                .unwrap();
                let deleted = !rt.inner.objects.borrow().contains_key(&due_retired);
                deleted
            };

        let reserve = 2u32;
        let fresh_at = now_s as u64 - 60;
        let aged_at = now_s as u64 - CLEANUP_MAX_DEFER_S;
        // Without publication: deferred below reserve + CLEANUP_CALL_HEADROOM, runs at headroom.
        // State read costs 1 call before the cleanup check.
        assert!(!run_cleanup_case(
            reserve + CLEANUP_CALL_HEADROOM,
            false,
            fresh_at,
            0
        ));
        assert!(run_cleanup_case(
            reserve + CLEANUP_CALL_HEADROOM + 1,
            false,
            fresh_at,
            0
        ));
        // Urgent aged entry runs even below CLEANUP_CALL_HEADROOM (while above bundles::cleanup floor).
        assert!(run_cleanup_case(reserve + 6, false, aged_at, 0));
        // With fresh watermark after deferred publication: non-urgent skips, aged or >=128 runs.
        assert!(!run_cleanup_case(64, true, fresh_at, 0));
        assert!(run_cleanup_case(64, true, aged_at, 0));
        assert!(run_cleanup_case(
            64,
            true,
            fresh_at,
            CLEANUP_RETIRED_HIGH_WATER - 1
        ));
    }

    #[test]
    fn inline_publish_commits_at_reserve_plus_6_with_cached_watermark() {
        let svc = test_service();
        let now_s = HOUR + HOUR_S + 1200;
        let run_with_budget = |budget: u32| {
            let rt = RunRt::new(now_s as u64, budget);
            let wm_rec = seed_closed_hour_run(&rt, now_s, HOUR);
            {
                let mut kv = rt.kv.borrow_mut();
                let entry = kv.get_mut(STATE_KEY).unwrap();
                let mut seeded: State = serde_json::from_value(entry.1.clone()).unwrap();
                seeded.healed = now_s;
                entry.1 = serde_json::to_value(seeded).unwrap();
            }
            let mut wm_cache = Some(Some(wm_rec));
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let report = run_request_fake(&store, false, &mut wm_cache, DatasetPass::default());
            let saved: State = serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
            let head = crate::ingest::catalog::head(&rt.kv.borrow()[WATERMARK_KEY].1).unwrap();
            (report, saved, head)
        };

        // 6 calls occur before the inline publish gate (STATE GET, day GET, block GET,
        // partial= LIST, window GET, bundle PUT). Starting at 12 leaves 6 == reserve + 5
        // (below reserve + 6) so publish defers; starting at 13 leaves 7 == reserve + 6
        // so publish commits inline instead of waiting for reserve + 7.
        let (rep_defer, state_defer, head_defer) = run_with_budget(12);
        assert!(rep_defer.more_pending);
        assert!(state_defer.publication.is_some());
        assert!(!head_defer.hour_bundles.contains_key(&HOUR));

        let (rep_ok, state_ok, head_ok) = run_with_budget(13);
        assert!(rep_ok.errors.is_empty(), "{:?}", rep_ok.errors);
        assert!(state_ok.publication.is_none());
        assert!(head_ok.hour_bundles.contains_key(&HOUR));
    }

    #[test]
    fn partial_objects_checks_memory_stop_before_each_continuation_part() {
        struct MemPartRt {
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            cdn_gets: RefCell<Vec<String>>,
            heap: Cell<u32>,
            trigger_after_head: bool,
            remaining: Cell<u32>,
        }
        impl SetupStores for MemPartRt {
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
        impl Runtime for MemPartRt {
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
                (DAY + DAY_S) as u64
            }
            fn checks(&self, _: bool) -> Result<serde_json::Value, String> {
                Ok(serde_json::Value::Null)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                Ok(serde_json::Value::Null)
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(self.heap.get())
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_cdn_get(
                &self,
                _: &str,
                key: &str,
                _: &str,
                _: usize,
                _: std::time::Duration,
            ) -> Result<FosResponse, String> {
                let key = key.trim_start_matches('/').to_owned();
                self.cdn_gets.borrow_mut().push(key.clone());
                if self.trigger_after_head && self.cdn_gets.borrow().len() == 1 {
                    self.heap.set(HEAP_STOP_MIB);
                }
                Ok(match self.objects.borrow().get(&key).cloned() {
                    Some(body) => FosResponse {
                        status: 200,
                        body,
                        cdn_cache: None,
                        retry_after: None,
                    },
                    None => FosResponse {
                        status: 404,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                })
            }
        }

        struct BigPartFold;
        impl Fold for BigPartFold {
            fn fresh(_: Unit) -> Self {
                Self
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                let mut raw = Vec::with_capacity(PARTIAL_MAGIC.len() + 256);
                raw.extend_from_slice(PARTIAL_MAGIC);
                for i in 0..=255u8 {
                    raw.push(i.wrapping_mul(37).wrapping_add(i >> 2));
                }
                Ok(raw)
            }
            fn decode(_: &[u8], _: Unit) -> Result<Self, String> {
                Ok(Self)
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(b"ok".to_vec())
            }
            fn layout() -> String {
                "big-part".into()
            }
        }

        let head_key = format!(
            "{BUNDLES}{}partial=c2-n2-h0000000000000001.parquet",
            day_dir(DAY)
        );
        let packed = BigPartFold
            .encode_packed_owned(super::super::partial_io::PACKED_HEAD + 4)
            .unwrap();
        assert!(packed.len() >= 2, "expected multipart partial");
        let parts_tag = parse_packed_header(&packed[0]).unwrap().parts_tag;
        let part1_key = packed_part_key(&head_key, parts_tag, 1);
        let mut objects = BTreeMap::new();
        objects.insert(head_key.clone(), packed[0].clone());
        for (idx, part) in packed[1..].iter().enumerate() {
            objects.insert(packed_part_key(&head_key, parts_tag, idx + 1), part.clone());
        }
        let svc = test_service();

        // prior_work = true aborts before downloading continuation part 1.
        let rt_prior = MemPartRt {
            objects: RefCell::new(objects.clone()),
            cdn_gets: RefCell::new(Vec::new()),
            heap: Cell::new(32),
            trigger_after_head: true,
            remaining: Cell::new(20),
        };
        let store_prior = Store {
            runtime: &rt_prior,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_prior = Ctx {
            store: &store_prior,
            cdn_key: "ck",
            reserve: 1,
            windows: WINDOWS.into(),
            bundles: BUNDLES.into(),
            marker: "summary=",
            now: DAY + DAY_S,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let res = ctx_prior.partial_objects(&head_key, true).unwrap();
        assert!(res.is_none());
        assert_eq!(ctx_prior.report.stopped, Some("heap"));
        assert_eq!(*rt_prior.cdn_gets.borrow(), vec![head_key.clone()]);
        assert!(!rt_prior.cdn_gets.borrow().contains(&part1_key));

        // prior_work = false still fetches continuation parts on a fresh execution.
        let rt_fresh = MemPartRt {
            objects: RefCell::new(objects),
            cdn_gets: RefCell::new(Vec::new()),
            heap: Cell::new(32),
            trigger_after_head: true,
            remaining: Cell::new(20),
        };
        let store_fresh = Store {
            runtime: &rt_fresh,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_fresh = Ctx {
            store: &store_fresh,
            cdn_key: "ck",
            reserve: 1,
            windows: WINDOWS.into(),
            bundles: BUNDLES.into(),
            marker: "summary=",
            now: DAY + DAY_S,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let got = ctx_fresh
            .partial_objects(&head_key, false)
            .unwrap()
            .expect("should finish loading fresh partial")
            .unwrap();
        assert_eq!(got.len(), packed.len());
        assert!(rt_fresh.cdn_gets.borrow().contains(&part1_key));
    }

    #[test]
    fn build_tree_level_1_single_object_node_calls_and_memory_guard() {
        struct TreeNodeRt {
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            cdn_gets: RefCell<Vec<String>>,
            heap: Cell<u32>,
            heap_after_get_n: Option<(usize, u32)>,
            remaining: Cell<u32>,
        }
        impl SetupStores for TreeNodeRt {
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
        impl Runtime for TreeNodeRt {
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
                (DAY + DAY_S) as u64
            }
            fn checks(&self, _: bool) -> Result<serde_json::Value, String> {
                Ok(serde_json::Value::Null)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                Ok(serde_json::Value::Null)
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(self.heap.get())
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let left = self
                    .remaining
                    .get()
                    .checked_sub(1)
                    .ok_or("backend_budget_exhausted")?;
                self.remaining.set(left);
                let key = request.key.trim_start_matches('/').to_owned();
                if request.method == "PUT" {
                    self.objects.borrow_mut().insert(key, request.body);
                    return Ok(FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                if request.method == "POST" && request.query.contains("delete") {
                    let body = String::from_utf8_lossy(&request.body).into_owned();
                    let mut out = String::from("<DeleteResult>");
                    let mut objs = self.objects.borrow_mut();
                    for part in body.split("<Key>").skip(1) {
                        if let Some((k, _)) = part.split_once("</Key>") {
                            objs.remove(k);
                            out.push_str(&format!("<Deleted><Key>{k}</Key></Deleted>"));
                        }
                    }
                    out.push_str("</DeleteResult>");
                    return Ok(FosResponse {
                        status: 200,
                        body: out.into_bytes(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                Err(format!(
                    "unexpected_fos:{}:{}",
                    request.method, request.query
                ))
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                use md5::{Digest, Md5};
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
                let resp = self.admin_fos(request)?;
                Ok((resp, Some(etag)))
            }
            fn admin_cdn_get(
                &self,
                _: &str,
                key: &str,
                _: &str,
                _: usize,
                _: std::time::Duration,
            ) -> Result<FosResponse, String> {
                let left = self
                    .remaining
                    .get()
                    .checked_sub(1)
                    .ok_or("backend_budget_exhausted")?;
                self.remaining.set(left);
                let key = key.trim_start_matches('/').to_owned();
                self.cdn_gets.borrow_mut().push(key.clone());
                if let Some((n, mib)) = self.heap_after_get_n {
                    if self.cdn_gets.borrow().len() == n {
                        self.heap.set(mib);
                    }
                }
                Ok(match self.objects.borrow().get(&key).cloned() {
                    Some(body) => FosResponse {
                        status: 200,
                        body,
                        cdn_cache: None,
                        retry_after: None,
                    },
                    None => FosResponse {
                        status: 404,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                })
            }
        }

        struct TreeFold(usize);
        impl Fold for TreeFold {
            fn supports_tree_fold() -> bool {
                true
            }
            fn fresh(_: Unit) -> Self {
                Self(0)
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                self.0 += 1;
                Ok(())
            }
            fn absorb_packed(&mut self, objects: Vec<Vec<u8>>) -> Result<(), String> {
                let other = Self::decode_packed(objects, Unit::Day)?;
                self.0 += other.0;
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                let mut out = Vec::with_capacity(PARTIAL_MAGIC.len() + 8);
                out.extend_from_slice(PARTIAL_MAGIC);
                out.extend_from_slice(&(self.0 as u64).to_le_bytes());
                Ok(out)
            }
            fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
                let rest = raw
                    .strip_prefix(PARTIAL_MAGIC)
                    .ok_or("partial_unreadable")?;
                let bytes: [u8; 8] = rest.try_into().map_err(|_| "partial_unreadable")?;
                Ok(Self(u64::from_le_bytes(bytes) as usize))
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(format!("day:{}", self.0).into_bytes())
            }
            fn layout() -> String {
                "tree-node-test".into()
            }
        }

        let svc = test_service();
        let day_folder = format!("{BUNDLES}{}", day_dir(DAY));
        let sources: Vec<String> = (0..8i64)
            .map(|i| format!("{day_folder}hour_bundle={i:02}-c1-n1-h{i:016x}.parquet"))
            .collect();
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let final_key = day_bundle_key(BUNDLES, DAY, &sources);
        let fp0 = partial_fp(&TreeFold::layout(), names[..4].iter().copied());
        let fp1 = partial_fp(&TreeFold::layout(), names[4..8].iter().copied());
        let n0 = sub_bundle_key(&day_folder, 0, 0, 4, 4, fp0);
        let n1 = sub_bundle_key(&day_folder, 0, 4, 4, 4, fp1);
        let b0 = TreeFold(4).encode_packed_owned(PARTIAL_PART_LIMIT).unwrap()[0].clone();
        let b1 = TreeFold(4).encode_packed_owned(PARTIAL_PART_LIMIT).unwrap()[0].clone();
        let base_objects = BTreeMap::from([(n0.clone(), b0.clone()), (n1.clone(), b1.clone())]);

        let run_case = |partials: Vec<String>,
                        sizes: BTreeMap<String, u64>,
                        extra_objects: BTreeMap<String, Vec<u8>>,
                        budget: u32,
                        heap_after_get_n: Option<(usize, u32)>| {
            let mut objs = base_objects.clone();
            objs.extend(extra_objects);
            let rt = TreeNodeRt {
                objects: RefCell::new(objs),
                cdn_gets: RefCell::new(Vec::new()),
                heap: Cell::new(32),
                heap_after_get_n,
                remaining: Cell::new(budget),
            };
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let mut ctx = Ctx {
                store: &store,
                cdn_key: "ck",
                reserve: 1,
                windows: WINDOWS.into(),
                bundles: BUNDLES.into(),
                marker: "summary=",
                now: DAY + DAY_S,
                present: HashMap::new(),
                prefetched_lists: HashMap::new(),
                report: BundleReport::default(),
                catalog: Head::default(),
                catalog_day_cache: HashMap::new(),
                publication: None,
                referenced: None,
                vcpu_seen: 0,
                entry_vcpu_ms: 0,
            };
            let step = ctx
                .build_tree::<TreeFold>(
                    Unit::Day,
                    &final_key,
                    &day_folder,
                    DAY,
                    partials,
                    &sizes,
                    &BTreeMap::new(),
                    None,
                    &sources,
                    &names,
                    &TreeFold::layout(),
                    None,
                    false,
                    None,
                    None,
                    None,
                    false,
                    None,
                    None,
                )
                .unwrap();
            let cdn_gets = rt.cdn_gets.borrow().clone();
            let finished = rt.objects.borrow().contains_key(&final_key);
            (step, ctx.report.stopped, cdn_gets, finished)
        };

        // Single-object nodes (0 < size < PARTIAL_PART_LIMIT, no sibling) use node_calls = 1
        // and complete level-1 pairing at remaining == reserve + 5 (4 left after node 0).
        let single_sizes =
            BTreeMap::from([(n0.clone(), b0.len() as u64), (n1.clone(), b1.len() as u64)]);
        let (step, _, _, finished) = run_case(
            vec![n0.clone(), n1.clone()],
            single_sizes,
            BTreeMap::new(),
            6,
            None,
        );
        assert!(matches!(step, Step::Done));
        assert!(finished);

        // Tagged continuation sibling (-t{hex16}-p1) forces node_calls = 2 and defers at 5
        // (after node 0 leaves 4 < write_reserve(3) + node_calls(2)).
        let tagged_sib = packed_part_key(&n1, Some(0x0123_4567_89ab_cdef), 1);
        let tagged_sizes = BTreeMap::from([
            (n0.clone(), b0.len() as u64),
            (n1.clone(), b1.len() as u64),
            (tagged_sib.clone(), 16),
        ]);
        let (step, stopped, _, finished) = run_case(
            vec![n0.clone(), n1.clone(), tagged_sib],
            tagged_sizes,
            BTreeMap::new(),
            6,
            None,
        );
        assert!(matches!(step, Step::Pending));
        assert_eq!(stopped, Some("call_budget"));
        assert!(!finished);

        // Legacy sibling (-p1), oversized (>= PARTIAL_PART_LIMIT), or absent size all force 2.
        let legacy_sib = packed_part_key(&n1, None, 1);
        let legacy_sizes = BTreeMap::from([
            (n0.clone(), b0.len() as u64),
            (n1.clone(), b1.len() as u64),
            (legacy_sib.clone(), 16),
        ]);
        let (step, stopped, _, _) = run_case(
            vec![n0.clone(), n1.clone(), legacy_sib],
            legacy_sizes,
            BTreeMap::new(),
            6,
            None,
        );
        assert!(matches!(step, Step::Pending));
        assert_eq!(stopped, Some("call_budget"));

        let big_sizes = BTreeMap::from([
            (n0.clone(), b0.len() as u64),
            (n1.clone(), PARTIAL_PART_LIMIT as u64),
        ]);
        let (step, stopped, _, _) = run_case(
            vec![n0.clone(), n1.clone()],
            big_sizes,
            BTreeMap::new(),
            6,
            None,
        );
        assert!(matches!(step, Step::Pending));
        assert_eq!(stopped, Some("call_budget"));

        let (step, stopped, _, _) = run_case(
            vec![n0.clone(), n1.clone()],
            BTreeMap::new(),
            BTreeMap::new(),
            6,
            None,
        );
        assert!(matches!(step, Step::Pending));
        assert_eq!(stopped, Some("call_budget"));

        // Level > 0 folded_nodes == 1 guards partial_objects even when initial prior_work was
        // false: memory_stop triggered after node 1's head aborts before fetching part 1.
        let mut raw_big = Vec::with_capacity(PARTIAL_MAGIC.len() + 256);
        raw_big.extend_from_slice(PARTIAL_MAGIC);
        for i in 0..=255u8 {
            raw_big.push(i.wrapping_mul(37).wrapping_add(i >> 2));
        }
        let n1_parts = super::super::partial_io::pack_partial_chunks(
            raw_big.len(),
            &raw_big,
            super::super::partial_io::PACKED_HEAD + 4,
        )
        .unwrap();
        let n1_tag = parse_packed_header(&n1_parts[0]).unwrap().parts_tag;
        let n1_part1 = packed_part_key(&n1, n1_tag, 1);
        let mut mp_objects = BTreeMap::from([(n1.clone(), n1_parts[0].clone())]);
        for (idx, part) in n1_parts[1..].iter().enumerate() {
            mp_objects.insert(packed_part_key(&n1, n1_tag, idx + 1), part.clone());
        }
        let (step, stopped, cdn_gets, finished) = run_case(
            vec![n0.clone(), n1.clone(), n1_part1.clone()],
            BTreeMap::from([(n0, b0.len() as u64)]),
            mp_objects,
            20,
            Some((2, HEAP_STOP_MIB)),
        );
        assert!(matches!(step, Step::Pending));
        assert_eq!(stopped, Some("heap"));
        assert!(!finished);
        assert!(!cdn_gets.contains(&n1_part1), "{cdn_gets:?}");
    }

    #[test]
    fn day_reuses_state_files_and_caches_day_partials_across_put_delete_vanished_and_done() {
        struct DayRt {
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            fos_gets: RefCell<Vec<String>>,
            partial_lists: Cell<u32>,
            remaining: Cell<u32>,
            vcpu: Cell<u64>,
            events: RefCell<Vec<serde_json::Value>>,
        }
        impl SetupStores for DayRt {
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
        impl Runtime for DayRt {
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
                (DAY + DAY_S + 3600) as u64
            }
            fn checks(&self, _: bool) -> Result<serde_json::Value, String> {
                Ok(serde_json::Value::Null)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                Ok(serde_json::Value::Null)
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn vcpu_ms(&self) -> u64 {
                self.vcpu.get()
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(32)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_event(&self, event: serde_json::Value) {
                self.events.borrow_mut().push(event);
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let left = self
                    .remaining
                    .get()
                    .checked_sub(1)
                    .ok_or("backend_budget_exhausted")?;
                self.remaining.set(left);
                if request.method == "GET" && request.query.contains("list-type=2") {
                    let prefix = query_param(request.query, "prefix").unwrap_or_default();
                    if prefix.contains("partial=") {
                        self.partial_lists.set(self.partial_lists.get() + 1);
                    }
                    let mut xml =
                        String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                    for (key, body) in self.objects.borrow().iter() {
                        if key.starts_with(&prefix) {
                            xml.push_str(&format!(
                                "<Contents><Key>{key}</Key><Size>{}</Size></Contents>",
                                body.len()
                            ));
                        }
                    }
                    xml.push_str("</ListBucketResult>");
                    return Ok(FosResponse {
                        status: 200,
                        body: xml.into_bytes(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                let key = request.key.trim_start_matches('/').to_owned();
                if request.method == "GET" {
                    self.fos_gets.borrow_mut().push(key.clone());
                    return Ok(match self.objects.borrow().get(&key).cloned() {
                        Some(body) => FosResponse {
                            status: 200,
                            body,
                            cdn_cache: None,
                            retry_after: None,
                        },
                        None => FosResponse {
                            status: 404,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        },
                    });
                }
                if request.method == "PUT" {
                    self.objects.borrow_mut().insert(key, request.body);
                    return Ok(FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                if request.method == "POST" && request.query.contains("delete") {
                    let body = String::from_utf8_lossy(&request.body).into_owned();
                    let mut out = String::from("<DeleteResult>");
                    let mut objs = self.objects.borrow_mut();
                    for part in body.split("<Key>").skip(1) {
                        if let Some((k, _)) = part.split_once("</Key>") {
                            objs.remove(k);
                            out.push_str(&format!("<Deleted><Key>{k}</Key></Deleted>"));
                        }
                    }
                    out.push_str("</DeleteResult>");
                    return Ok(FosResponse {
                        status: 200,
                        body: out.into_bytes(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                Err(format!(
                    "unexpected_fos:{}:{}",
                    request.method, request.query
                ))
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                use md5::{Digest, Md5};
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
                let resp = self.admin_fos(request)?;
                Ok((resp, Some(etag)))
            }
            fn admin_cdn_get(
                &self,
                _: &str,
                key: &str,
                _: &str,
                _: usize,
                _: std::time::Duration,
            ) -> Result<FosResponse, String> {
                let left = self
                    .remaining
                    .get()
                    .checked_sub(1)
                    .ok_or("backend_budget_exhausted")?;
                self.remaining.set(left);
                let key = key.trim_start_matches('/').to_owned();
                Ok(match self.objects.borrow().get(&key).cloned() {
                    Some(body) => FosResponse {
                        status: 200,
                        body,
                        cdn_cache: None,
                        retry_after: None,
                    },
                    None => FosResponse {
                        status: 404,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                })
            }
        }

        struct DayTreeCacheFold(usize);
        impl Fold for DayTreeCacheFold {
            fn supports_tree_fold() -> bool {
                true
            }
            fn fresh(_: Unit) -> Self {
                Self(0)
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                self.0 += 1;
                Ok(())
            }
            fn absorb_packed(&mut self, objects: Vec<Vec<u8>>) -> Result<(), String> {
                let other = Self::decode_packed(objects, Unit::Day)?;
                self.0 += other.0;
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                let mut out = Vec::with_capacity(PARTIAL_MAGIC.len() + 8);
                out.extend_from_slice(PARTIAL_MAGIC);
                out.extend_from_slice(&(self.0 as u64).to_le_bytes());
                Ok(out)
            }
            fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
                let rest = raw
                    .strip_prefix(PARTIAL_MAGIC)
                    .ok_or("partial_unreadable")?;
                let bytes: [u8; 8] = rest.try_into().map_err(|_| "partial_unreadable")?;
                Ok(Self(u64::from_le_bytes(bytes) as usize))
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(format!("day:{}", self.0).into_bytes())
            }
            fn layout() -> String {
                "day-cache-fold".into()
            }
        }

        let svc = test_service();
        let day_folder = format!("{BUNDLES}{}", day_dir(DAY));
        let mut hour_bundles = BTreeMap::new();
        let mut sources = Vec::new();
        let rt = DayRt {
            objects: RefCell::new(BTreeMap::new()),
            fos_gets: RefCell::new(Vec::new()),
            partial_lists: Cell::new(0),
            remaining: Cell::new(64),
            vcpu: Cell::new(0),
            events: RefCell::new(Vec::new()),
        };
        let mut state = State::default();
        for i in 0..8i64 {
            let h = DAY + i * HOUR_S;
            let file_key = format!("{day_folder}hour_bundle={i:02}-c1-n1-h{i:016x}.parquet");
            let ref_key = format!("processed/_catalog/hb-{i:02}.json");
            let reference = Reference {
                key: ref_key.clone(),
                generation: 5,
            };
            rt.objects
                .borrow_mut()
                .insert(file_key.clone(), b"hb".to_vec());
            if i == 0 {
                // Seed hit in state.files: must skip load_reserving GET.
                state.files.insert(ref_key, file_key.clone());
            } else if i == 1 {
                // Empty string in state.files must miss and fall back to load_reserving.
                state.files.insert(ref_key.clone(), String::new());
                let cov = crate::ingest::catalog::bundles::Coverage {
                    file: output(&file_key),
                    start: h,
                    end: h + HOUR_S,
                    windows: BTreeSet::new(),
                    hours: BTreeMap::new(),
                    hour_window_counts: BTreeMap::new(),
                    built_generation: 5,
                    summary_index: None,
                };
                rt.objects
                    .borrow_mut()
                    .insert(ref_key, serde_json::to_vec(&cov).unwrap());
            } else {
                let cov = crate::ingest::catalog::bundles::Coverage {
                    file: output(&file_key),
                    start: h,
                    end: h + HOUR_S,
                    windows: BTreeSet::new(),
                    hours: BTreeMap::new(),
                    hour_window_counts: BTreeMap::new(),
                    built_generation: 5,
                    summary_index: None,
                };
                rt.objects
                    .borrow_mut()
                    .insert(ref_key, serde_json::to_vec(&cov).unwrap());
            }
            hour_bundles.insert(h, reference);
            sources.push(file_key);
        }
        let catalog = Head {
            version: VERSION,
            generation: 5,
            hour_bundles,
            ..Default::default()
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "ck",
            reserve: 1,
            windows: WINDOWS.into(),
            bundles: BUNDLES.into(),
            marker: "summary=",
            now: DAY + DAY_S + 3600,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog,
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let mut day_partials = BTreeMap::new();

        // Turn 1: budget allows LIST + 4 L0 sources + 1 sub-bundle PUT (not second chunk).
        // state.files hit for hb-00 skips its GET; empty hb-01 and missing hb-02..07 fetch and cache.
        rt.remaining.set(15);
        let step1 = ctx
            .day::<DayTreeCacheFold>(&mut state, DAY, Some(&mut day_partials))
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 1);
        assert!(!rt
            .fos_gets
            .borrow()
            .contains(&"processed/_catalog/hb-00.json".to_owned()));
        assert!(rt
            .fos_gets
            .borrow()
            .contains(&"processed/_catalog/hb-01.json".to_owned()));
        assert_eq!(
            state.files.get("processed/_catalog/hb-01.json"),
            Some(&sources[1])
        );
        let cached_1 = day_partials.get(&DAY).cloned().unwrap();
        assert_eq!(cached_1.len(), 1);
        assert!(cached_1[0].key.contains("partial=sub-L0-s0-c4-"));
        assert_eq!(
            cached_1[0].size,
            Some(rt.objects.borrow()[&cached_1[0].key].len() as u64)
        );

        // Turn 2: corrupt the cached L0 node -> cache hit avoids LIST, deletes unreadable node,
        // and prunes it from day_partials.
        rt.objects
            .borrow_mut()
            .insert(cached_1[0].key.clone(), b"corrupt".to_vec());
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let fp1 = partial_fp(&DayTreeCacheFold::layout(), names[4..8].iter().copied());
        let valid_n1 = sub_bundle_key(&day_folder, 0, 4, 4, 4, fp1);
        let valid_n1_body = DayTreeCacheFold(4)
            .encode_packed_owned(PARTIAL_PART_LIMIT)
            .unwrap()[0]
            .clone();
        let valid_n1_size = valid_n1_body.len() as u64;
        let valid_n1_entry = CachedPartial::new(valid_n1.clone(), valid_n1_size);
        rt.objects
            .borrow_mut()
            .insert(valid_n1.clone(), valid_n1_body);
        day_partials
            .get_mut(&DAY)
            .unwrap()
            .push(valid_n1_entry.clone());
        let step2 = ctx
            .day::<DayTreeCacheFold>(&mut state, DAY, Some(&mut day_partials))
            .unwrap();
        assert!(matches!(step2, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 1);
        let cached_2 = day_partials.get(&DAY).cloned().unwrap();
        assert_eq!(cached_2, vec![valid_n1_entry.clone()]);

        // Turn 3: partial_vanished on cached node clears day_partials[&DAY] without error.
        let fp0 = partial_fp(&DayTreeCacheFold::layout(), names[..4].iter().copied());
        let valid_n0 = sub_bundle_key(&day_folder, 0, 0, 4, 4, fp0);
        let valid_n0_body = DayTreeCacheFold(4)
            .encode_packed_owned(PARTIAL_PART_LIMIT)
            .unwrap()[0]
            .clone();
        let valid_n0_size = valid_n0_body.len() as u64;
        rt.objects
            .borrow_mut()
            .insert(valid_n0.clone(), valid_n0_body);
        rt.objects.borrow_mut().remove(&valid_n1);
        day_partials.insert(
            DAY,
            vec![CachedPartial::new(valid_n0, valid_n0_size), valid_n1_entry],
        );
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        let step3 = ctx
            .day::<DayTreeCacheFold>(&mut state, DAY, Some(&mut day_partials))
            .unwrap();
        assert!(matches!(step3, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 1);
        assert!(ctx.report.errors.is_empty(), "{:?}", ctx.report.errors);
        assert!(!day_partials.contains_key(&DAY));
        assert!(rt
            .events
            .borrow()
            .iter()
            .any(|e| e["event"] == "bundle.day_partials_stale"));

        // Turn 4: cleared entry re-LISTs once, finishes the day bundle, and clears day_partials.
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        ctx.publication = None;
        let step4 = ctx
            .day::<DayTreeCacheFold>(&mut state, DAY, Some(&mut day_partials))
            .unwrap();
        assert!(matches!(step4, Step::Pending));
        assert!(ctx.publication.is_some());
        assert_eq!(rt.partial_lists.get(), 2);
        assert!(!day_partials.contains_key(&DAY));
    }

    #[test]
    fn cached_partial_serde_supports_legacy_strings_and_sized_tuples() {
        for (input, expected) in [
            (
                serde_json::json!("p1"),
                CachedPartial {
                    key: "p1".into(),
                    size: None,
                },
            ),
            (
                serde_json::json!(["p2", 4096]),
                CachedPartial::new("p2".into(), 4096),
            ),
        ] {
            let owned: CachedPartial = serde_json::from_value(input.clone()).unwrap();
            let borrowed = CachedPartial::deserialize(&input).unwrap();
            assert_eq!(owned, expected);
            assert_eq!(borrowed, expected);
            assert_eq!(serde_json::to_value(&owned).unwrap(), input);
        }
        for bad in [
            serde_json::json!(123),
            serde_json::json!(["p1"]),
            serde_json::json!(["p1", 4096, 1]),
            serde_json::json!(["p1", "not-a-size"]),
            serde_json::json!({"key": "p1"}),
        ] {
            assert!(serde_json::from_value::<CachedPartial>(bad.clone()).is_err());
            assert!(CachedPartial::deserialize(&bad).is_err());
        }
        let reports_json = serde_json::json!({
            "request": null,
            "cmcd": null,
            "rum": null,
            "cmcd_first": false,
            "open_partials": {
                TABLE: {
                    HOUR.to_string(): ["legacy", ["sized", 4096]]
                }
            },
            "day_partials": {
                TABLE: {
                    DAY.to_string(): ["legacy", ["sized", 4096]]
                }
            }
        });
        let reports = WorkerDatasetReports::deserialize(&reports_json).unwrap();
        let expected = vec![
            CachedPartial {
                key: "legacy".into(),
                size: None,
            },
            CachedPartial::new("sized".into(), 4096),
        ];
        assert_eq!(reports.open_partials[TABLE][&HOUR], expected);
        assert_eq!(reports.day_partials[TABLE][&DAY], expected);
        let serialized = serde_json::to_value(&reports).unwrap();
        assert_eq!(serialized["open_partials"], reports_json["open_partials"]);
        assert_eq!(serialized["day_partials"], reports_json["day_partials"]);
    }

    #[test]
    fn rebuilding_hour_deletes_stale_edge_and_invalidates_next_hour_across_midnight() {
        struct EdgeFold {
            emit_edge: Option<Vec<u8>>,
        }
        impl Fold for EdgeFold {
            const JOINS_HOURS: bool = true;
            fn fresh(_: Unit) -> Self {
                Self {
                    emit_edge: Some(b"new-edge".to_vec()),
                }
            }
            fn fold_source(&mut self, bytes: Vec<u8>) -> Result<(), String> {
                if bytes == b"empty-edge" {
                    self.emit_edge = None;
                } else {
                    self.emit_edge = Some(bytes);
                }
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                Ok(Vec::new())
            }
            fn decode(_: &[u8], _: Unit) -> Result<Self, String> {
                Ok(Self::fresh(Unit::Hour))
            }
            fn hour_end(&self, _: i64) -> Option<Vec<u8>> {
                self.emit_edge.clone()
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(b"bundle".to_vec())
            }
            fn layout() -> String {
                "edge-fold".into()
            }
        }
        let h23 = DAY + 23 * HOUR_S;
        let h00_next = h23 + HOUR_S;
        let svc = test_service();
        let rt = RunRt::new((h00_next + 3600) as u64, 64);
        let windows = "processed/summary/request/";
        let bundles = "processed/summary_bundle/request/";
        let w_key = format!(
            "{windows}{}summary={h23}-{}-r1-n1.parquet",
            hour_dir(h23),
            h23 + 60
        );
        let edge_key = hour_end_key(windows, h23);
        rt.objects
            .borrow_mut()
            .insert(w_key, b"empty-edge".to_vec());
        rt.objects
            .borrow_mut()
            .insert(edge_key.clone(), b"old-edge".to_vec());
        let mut state = State {
            hours: BTreeMap::from([
                (
                    h23,
                    format!(
                        "{bundles}{}hour_bundle=23-c1-n1-h0000000000000000.parquet",
                        day_dir(h23)
                    ),
                ),
                (
                    h00_next,
                    format!(
                        "{bundles}{}hour_bundle=00-c1-n1-h0000000000000000.parquet",
                        day_dir(h00_next)
                    ),
                ),
            ]),
            ..State::default()
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "ck",
            reserve: 2,
            windows: windows.into(),
            bundles: bundles.into(),
            marker: "summary=",
            now: h00_next + 3600,
            present: HashMap::from([(DAY, BTreeSet::from([h23]))]),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: crate::ingest::catalog::Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let step = ctx.hour::<EdgeFold>(&mut state, h23, None).unwrap();
        assert!(matches!(step, Step::Done));
        assert!(!rt.objects.borrow().contains_key(&edge_key));
        assert!(!state.hours.contains_key(&h00_next));
        assert!(state.requeued.contains_key(&h00_next));
        assert!(state.dirty.contains(&(DAY + DAY_S)));
    }

    #[test]
    fn open_hour_cached_partials_retain_sizes_and_stop_at_partial_part_limit() {
        use super::super::partial_io::{pack_partial_chunks, unpack_partial, PACKED_HEAD};

        struct LargeOpenFold {
            count: usize,
        }

        impl Fold for LargeOpenFold {
            fn supports_tree_fold() -> bool {
                true
            }
            fn fresh(_: Unit) -> Self {
                Self { count: 0 }
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                self.count += 1;
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                let mut raw = vec![0u8; PARTIAL_PART_LIMIT];
                raw[..PARTIAL_MAGIC.len()].copy_from_slice(PARTIAL_MAGIC);
                raw[PARTIAL_MAGIC.len()..PARTIAL_MAGIC.len() + 8]
                    .copy_from_slice(&(self.count as u64).to_le_bytes());
                Ok(raw)
            }
            fn encode_packed_ref(&self, _: usize) -> Result<Vec<Vec<u8>>, String> {
                Ok(vec![self.encode()?])
            }
            fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
                let rest = raw
                    .strip_prefix(PARTIAL_MAGIC)
                    .ok_or("partial_unreadable:magic")?;
                let bytes: [u8; 8] = rest
                    .get(..8)
                    .and_then(|s| s.try_into().ok())
                    .ok_or("partial_unreadable:eof")?;
                Ok(Self {
                    count: u64::from_le_bytes(bytes) as usize,
                })
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(format!("bundle:{}", self.count).into_bytes())
            }
            fn layout() -> String {
                "sized-tree-open".into()
            }
        }

        struct MultiOpenFold {
            count: usize,
        }

        impl Fold for MultiOpenFold {
            fn fresh(_: Unit) -> Self {
                Self { count: 0 }
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                self.count += 1;
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                let mut raw = PARTIAL_MAGIC.to_vec();
                raw.extend_from_slice(&(self.count as u64).to_le_bytes());
                let mut prng = 0x9e37_79b9_7f4a_7c15u64;
                for _ in 0..512 {
                    prng = prng.wrapping_mul(6364136223846793005).wrapping_add(1);
                    raw.push((prng >> 56) as u8);
                }
                Ok(raw)
            }
            fn encode_packed_ref(&self, _: usize) -> Result<Vec<Vec<u8>>, String> {
                let raw = self.encode()?;
                let compressed = zstd::bulk::compress(&raw, 1).map_err(|_| "encode")?;
                pack_partial_chunks(raw.len(), &compressed, PACKED_HEAD + compressed.len() / 2)
            }
            fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
                let rest = raw
                    .strip_prefix(PARTIAL_MAGIC)
                    .ok_or("partial_unreadable:magic")?;
                let bytes: [u8; 8] = rest
                    .get(..8)
                    .and_then(|s| s.try_into().ok())
                    .ok_or("partial_unreadable:eof")?;
                Ok(Self {
                    count: u64::from_le_bytes(bytes) as usize,
                })
            }
            fn decode_packed(objects: Vec<Vec<u8>>, unit: Unit) -> Result<Self, String> {
                let raw = unpack_partial(&objects)?;
                Self::decode(&raw, unit)
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(format!("bundle:{}", self.count).into_bytes())
            }
            fn layout() -> String {
                "multipart-open-size".into()
            }
        }

        let svc = test_service();
        let rt = GateRt::new(64);
        let batch1: Vec<String> = (0..6).map(win_key).collect();
        for key in &batch1 {
            rt.objects.borrow_mut().insert(key.clone(), b"w".to_vec());
        }
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let catalog = Head {
            version: VERSION,
            generation: 5,
            ..Default::default()
        };
        let mut ctx = make_ctx(&store, 1, catalog.clone());
        let mut state = State {
            open_inventories: BTreeMap::from([(
                HOUR,
                completed_inventory(batch1.iter().cloned().collect(), false),
            )]),
            ..Default::default()
        };
        let mut open_partials = BTreeMap::new();

        // Turn 1: writes a single-object PARTIAL_PART_LIMIT partial and records its exact size.
        let step = ctx
            .open_hour_with_check::<LargeOpenFold>(
                &mut state,
                HOUR,
                HOUR + HOUR_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 1);
        let cached = open_partials.get(&HOUR).cloned().unwrap();
        assert_eq!(cached.len(), 1);
        assert!(cached[0].key.contains("partial=c6-"));
        assert_eq!(cached[0].size, Some(PARTIAL_PART_LIMIT as u64));

        let hour_partial_prefix = format!("{WINDOWS}{}partial=", hour_dir(HOUR));
        let subq_partial_prefix = format!("{WINDOWS}{}subq-0/partial=", hour_dir(HOUR));
        let count_prefix = |prefixes: &RefCell<Vec<String>>, target: &str| {
            prefixes.borrow().iter().filter(|p| *p == target).count()
        };

        // Turn 2: cached size hits linear_partial_bytes >= OPEN_SUB_SWITCH_PARTIAL_BYTES without
        // re-LISTing hour-level partials, decoding, or re-encoding.
        let batch2: Vec<String> = (0..12).map(win_key).collect();
        for key in &batch2[6..] {
            rt.objects.borrow_mut().insert(key.clone(), b"w".to_vec());
        }
        state.open_inventories.insert(
            HOUR,
            completed_inventory(batch2.iter().cloned().collect(), false),
        );
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        ctx.publication = None;
        // Turn 2: linear partial at PARTIAL_PART_LIMIT is NOT fetched/decoded, and instead of
        // freezing the open hour forever, a settled quarter-hour `sub_bundle=` makes progress
        // (listing `subq-0/partial=` once to resume any interrupted quarter partial).
        let step = ctx
            .open_hour_with_check::<LargeOpenFold>(
                &mut state,
                HOUR,
                HOUR + HOUR_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(count_prefix(&rt.listed_prefixes, &hour_partial_prefix), 1);
        assert_eq!(count_prefix(&rt.listed_prefixes, &subq_partial_prefix), 1);
        assert!(ctx
            .publication
            .as_ref()
            .is_some_and(|p| p.file.key.contains("sub_bundle=08-00-")));
        assert_eq!(ctx.report.partials, 1);
        assert!(open_partials
            .get(&HOUR)
            .unwrap()
            .iter()
            .any(|entry| entry.key.contains("partial=sub-L0-s0-c12-")));
        assert!(!rt
            .objects
            .borrow()
            .keys()
            .any(|k| k.contains("partial=c12-")));

        // Turn 3: legacy sizeless cached entry triggers a single hour-level re-LIST to recover
        // sizes and avoids re-encoding the oversized linear partial while keeping `sub_bundle=`
        // progress.
        let legacy: Vec<CachedPartial> =
            serde_json::from_value(serde_json::json!([cached[0].key.clone()])).unwrap();
        open_partials.insert(HOUR, legacy);
        state.sub_bundles.clear();
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        ctx.publication = None;
        let step = ctx
            .open_hour_with_check::<LargeOpenFold>(
                &mut state,
                HOUR,
                HOUR + HOUR_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(count_prefix(&rt.listed_prefixes, &hour_partial_prefix), 2);
        assert_eq!(count_prefix(&rt.listed_prefixes, &subq_partial_prefix), 2);
        assert!(ctx
            .publication
            .as_ref()
            .is_some_and(|p| p.file.key.contains("sub_bundle=08-00-")));
        assert_eq!(
            open_partials.get(&HOUR).unwrap()[0].size,
            Some(PARTIAL_PART_LIMIT as u64)
        );

        // Sub-limit cached partial hitting vcpu stop reports its real byte size instead of bytes=0.
        let rt_sub = GateRt::new(64);
        let sub_windows: Vec<String> = (0..12).map(win_key).collect();
        for key in &sub_windows {
            rt_sub
                .objects
                .borrow_mut()
                .insert(key.clone(), b"w".to_vec());
        }
        let sub_names: Vec<&str> = sub_windows.iter().map(|k| file_name(k)).collect();
        let sub_fp = partial_fp(&LargeOpenFold::layout(), sub_names[..6].iter().copied());
        let sub_key = format!(
            "{WINDOWS}{}partial=c6-n6-h{sub_fp:016x}.parquet",
            hour_dir(HOUR)
        );
        let mut sub_body = vec![0u8; 1024];
        sub_body[..PARTIAL_MAGIC.len()].copy_from_slice(PARTIAL_MAGIC);
        sub_body[PARTIAL_MAGIC.len()..PARTIAL_MAGIC.len() + 8].copy_from_slice(&6u64.to_le_bytes());
        rt_sub
            .objects
            .borrow_mut()
            .insert(sub_key.clone(), sub_body);
        rt_sub.vcpu.set(VCPU_STOP_MS);
        let store_sub = Store {
            runtime: &rt_sub,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_sub = make_ctx(&store_sub, 1, catalog.clone());
        let mut state_sub = State {
            open_inventories: BTreeMap::from([(
                HOUR,
                completed_inventory(sub_windows.into_iter().collect(), false),
            )]),
            ..Default::default()
        };
        let mut sub_partials = BTreeMap::from([(HOUR, vec![CachedPartial::new(sub_key, 1024)])]);
        let step = ctx_sub
            .open_hour_with_check::<LargeOpenFold>(
                &mut state_sub,
                HOUR,
                HOUR + HOUR_S,
                None,
                Some(&mut sub_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt_sub.partial_lists.get(), 0);
        let detail = ctx_sub.report.stop_detail.as_deref().unwrap();
        assert!(detail.contains("bytes=1024"), "{detail}");
        assert!(!detail.contains("bytes=0"), "{detail}");

        // Multi-part partial write records exact sizes for both continuation part and head.
        let rt_multi = GateRt::new(64);
        let multi_windows: Vec<String> = (0..6).map(win_key).collect();
        for key in &multi_windows {
            rt_multi
                .objects
                .borrow_mut()
                .insert(key.clone(), b"w".to_vec());
        }
        let store_multi = Store {
            runtime: &rt_multi,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_multi = make_ctx(&store_multi, 1, catalog);
        let mut state_multi = State {
            open_inventories: BTreeMap::from([(
                HOUR,
                completed_inventory(multi_windows.into_iter().collect(), false),
            )]),
            ..Default::default()
        };
        let mut multi_partials = BTreeMap::new();
        let step = ctx_multi
            .open_hour_with_check::<MultiOpenFold>(
                &mut state_multi,
                HOUR,
                HOUR + HOUR_S,
                None,
                Some(&mut multi_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        let entries = multi_partials.get(&HOUR).unwrap();
        assert_eq!(entries.len(), 2);
        assert!(is_part_key(&entries[1].key, &entries[0].key));
        for entry in entries {
            let expected_len = rt_multi.objects.borrow()[&entry.key].len() as u64;
            assert_eq!(entry.size, Some(expected_len), "key={}", entry.key);
        }
    }

    #[test]
    fn day_cached_partials_retain_sizes_relist_legacy_and_enable_size_checks() {
        use super::super::partial_io::{pack_partial_chunks, unpack_partial, PACKED_HEAD};

        struct DayRt {
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            cdn_gets: RefCell<Vec<String>>,
            partial_lists: Cell<u32>,
            remaining: Cell<u32>,
        }
        impl DayRt {
            fn new(remaining: u32) -> Self {
                Self {
                    objects: RefCell::new(BTreeMap::new()),
                    cdn_gets: RefCell::new(Vec::new()),
                    partial_lists: Cell::new(0),
                    remaining: Cell::new(remaining),
                }
            }
        }
        fn make_day_ctx<'s, 'a>(store: &'s Store<'a, DayRt>, catalog: Head) -> Ctx<'s, 'a, DayRt> {
            Ctx {
                store,
                cdn_key: "ck",
                reserve: 1,
                windows: WINDOWS.into(),
                bundles: BUNDLES.into(),
                marker: "summary=",
                now: DAY + DAY_S + 3600,
                present: HashMap::new(),
                prefetched_lists: HashMap::new(),
                report: BundleReport::default(),
                catalog,
                catalog_day_cache: HashMap::new(),
                publication: None,
                referenced: None,
                vcpu_seen: 0,
                entry_vcpu_ms: 0,
            }
        }
        impl SetupStores for DayRt {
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
        impl Runtime for DayRt {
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
                (DAY + DAY_S + 3600) as u64
            }
            fn checks(&self, _: bool) -> Result<serde_json::Value, String> {
                Ok(serde_json::Value::Null)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                Ok(serde_json::Value::Null)
            }
            fn compute_service_id(&self) -> Option<String> {
                None
            }
            fn compute_service_version(&self) -> Option<String> {
                None
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(32)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let left = self
                    .remaining
                    .get()
                    .checked_sub(1)
                    .ok_or("backend_budget_exhausted")?;
                self.remaining.set(left);
                if request.method == "GET" && request.query.contains("list-type=2") {
                    let prefix = query_param(request.query, "prefix").unwrap_or_default();
                    if prefix.contains("partial=") {
                        self.partial_lists.set(self.partial_lists.get() + 1);
                    }
                    let mut xml =
                        String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                    for (key, body) in self.objects.borrow().iter() {
                        if key.starts_with(&prefix) {
                            xml.push_str(&format!(
                                "<Contents><Key>{key}</Key><Size>{}</Size></Contents>",
                                body.len()
                            ));
                        }
                    }
                    xml.push_str("</ListBucketResult>");
                    return Ok(FosResponse {
                        status: 200,
                        body: xml.into_bytes(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                let key = request.key.trim_start_matches('/').to_owned();
                if request.method == "PUT" {
                    self.objects.borrow_mut().insert(key, request.body);
                    return Ok(FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                if request.method == "POST" && request.query.contains("delete") {
                    let body = String::from_utf8_lossy(&request.body).into_owned();
                    let mut out = String::from("<DeleteResult>");
                    let mut objs = self.objects.borrow_mut();
                    for part in body.split("<Key>").skip(1) {
                        if let Some((k, _)) = part.split_once("</Key>") {
                            objs.remove(k);
                            out.push_str(&format!("<Deleted><Key>{k}</Key></Deleted>"));
                        }
                    }
                    out.push_str("</DeleteResult>");
                    return Ok(FosResponse {
                        status: 200,
                        body: out.into_bytes(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                Err(format!(
                    "unexpected_fos:{}:{}",
                    request.method, request.query
                ))
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                use md5::{Digest, Md5};
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
                let resp = self.admin_fos(request)?;
                Ok((resp, Some(etag)))
            }
            fn admin_cdn_get(
                &self,
                _: &str,
                key: &str,
                _: &str,
                _: usize,
                _: std::time::Duration,
            ) -> Result<FosResponse, String> {
                let left = self
                    .remaining
                    .get()
                    .checked_sub(1)
                    .ok_or("backend_budget_exhausted")?;
                self.remaining.set(left);
                let key = key.trim_start_matches('/').to_owned();
                self.cdn_gets.borrow_mut().push(key.clone());
                Ok(match self.objects.borrow().get(&key).cloned() {
                    Some(body) => FosResponse {
                        status: 200,
                        body,
                        cdn_cache: None,
                        retry_after: None,
                    },
                    None => FosResponse {
                        status: 404,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    },
                })
            }
        }

        struct MultiDayFold(usize);
        impl Fold for MultiDayFold {
            fn supports_tree_fold() -> bool {
                true
            }
            fn fresh(_: Unit) -> Self {
                Self(0)
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                self.0 += 1;
                Ok(())
            }
            fn absorb_packed(&mut self, objects: Vec<Vec<u8>>) -> Result<(), String> {
                let other = Self::decode_packed(objects, Unit::Day)?;
                self.0 += other.0;
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                let mut raw = PARTIAL_MAGIC.to_vec();
                raw.extend_from_slice(&(self.0 as u64).to_le_bytes());
                let mut prng = 0x9e37_79b9_7f4a_7c15u64;
                for _ in 0..512 {
                    prng = prng.wrapping_mul(6364136223846793005).wrapping_add(1);
                    raw.push((prng >> 56) as u8);
                }
                Ok(raw)
            }
            fn encode_packed_ref(&self, _: usize) -> Result<Vec<Vec<u8>>, String> {
                let raw = self.encode()?;
                let compressed = zstd::bulk::compress(&raw, 1).map_err(|_| "encode")?;
                pack_partial_chunks(raw.len(), &compressed, PACKED_HEAD + compressed.len() / 2)
            }
            fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
                let rest = raw
                    .strip_prefix(PARTIAL_MAGIC)
                    .ok_or("partial_unreadable:magic")?;
                let bytes: [u8; 8] = rest
                    .get(..8)
                    .and_then(|s| s.try_into().ok())
                    .ok_or("partial_unreadable:eof")?;
                Ok(Self(u64::from_le_bytes(bytes) as usize))
            }
            fn decode_packed(objects: Vec<Vec<u8>>, unit: Unit) -> Result<Self, String> {
                let raw = unpack_partial(&objects)?;
                Self::decode(&raw, unit)
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(format!("day:{}", self.0).into_bytes())
            }
            fn layout() -> String {
                "multipart-day-size".into()
            }
        }

        struct DaySizeFold(usize);
        impl Fold for DaySizeFold {
            fn supports_tree_fold() -> bool {
                true
            }
            fn fresh(_: Unit) -> Self {
                Self(0)
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                self.0 += 1;
                Ok(())
            }
            fn absorb_packed(&mut self, objects: Vec<Vec<u8>>) -> Result<(), String> {
                let other = Self::decode_packed(objects, Unit::Day)?;
                self.0 += other.0;
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                let mut out = Vec::with_capacity(PARTIAL_MAGIC.len() + 8);
                out.extend_from_slice(PARTIAL_MAGIC);
                out.extend_from_slice(&(self.0 as u64).to_le_bytes());
                Ok(out)
            }
            fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
                let rest = raw
                    .strip_prefix(PARTIAL_MAGIC)
                    .ok_or("partial_unreadable:magic")?;
                let bytes: [u8; 8] = rest.try_into().map_err(|_| "partial_unreadable:eof")?;
                Ok(Self(u64::from_le_bytes(bytes) as usize))
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(format!("day:{}", self.0).into_bytes())
            }
            fn layout() -> String {
                "day-size-checks".into()
            }
        }

        let svc = test_service();
        let day_folder = format!("{BUNDLES}{}", day_dir(DAY));
        let seed_day = |count: i64, rt: &DayRt| {
            let mut state = State::default();
            let mut hour_bundles = BTreeMap::new();
            let mut sources = Vec::new();
            for i in 0..count {
                let h = DAY + i * HOUR_S;
                let file_key = format!("{day_folder}hour_bundle={i:02}-c1-n1-h{i:016x}.parquet");
                let ref_key = format!("processed/_catalog/hb-{i:02}.json");
                rt.objects
                    .borrow_mut()
                    .insert(file_key.clone(), b"hb".to_vec());
                state.files.insert(ref_key.clone(), file_key.clone());
                hour_bundles.insert(
                    h,
                    Reference {
                        key: ref_key,
                        generation: 5,
                    },
                );
                sources.push(file_key);
            }
            let catalog = Head {
                version: VERSION,
                generation: 5,
                hour_bundles,
                ..Default::default()
            };
            (state, catalog, sources)
        };

        // 1. Multi-part tree write retains exact sizes for head, continuation part, and pre-existing node.
        let rt_multi = DayRt::new(10);
        let (mut state_multi, catalog_multi, sources_multi) = seed_day(8, &rt_multi);
        let names_multi: Vec<&str> = sources_multi.iter().map(|k| file_name(k)).collect();
        let m_fp0 = partial_fp(&MultiDayFold::layout(), names_multi[..4].iter().copied());
        let m_fp1 = partial_fp(&MultiDayFold::layout(), names_multi[4..8].iter().copied());
        let m_n0 = sub_bundle_key(&day_folder, 0, 0, 4, 4, m_fp0);
        let m_n1 = sub_bundle_key(&day_folder, 0, 4, 4, 4, m_fp1);
        let m_n0_body = DaySizeFold(4).encode().unwrap();
        let m_n0_len = m_n0_body.len() as u64;
        rt_multi
            .objects
            .borrow_mut()
            .insert(m_n0.clone(), m_n0_body);
        let store_multi = Store {
            runtime: &rt_multi,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_multi = make_day_ctx(&store_multi, catalog_multi);
        let mut multi_day_partials =
            BTreeMap::from([(DAY, vec![CachedPartial::new(m_n0.clone(), m_n0_len)])]);
        let step = ctx_multi
            .day::<MultiDayFold>(&mut state_multi, DAY, Some(&mut multi_day_partials))
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt_multi.partial_lists.get(), 0);
        let entries = multi_day_partials.get(&DAY).unwrap();
        assert_eq!(entries.len(), 3);
        assert!(entries
            .iter()
            .any(|e| e.key == m_n0 && e.size == Some(m_n0_len)));
        assert!(entries.iter().any(|e| e.key == m_n1));
        assert!(entries.iter().any(|e| is_part_key(&m_n1, &e.key)));
        for entry in entries {
            let expected_len = rt_multi.objects.borrow()[&entry.key].len() as u64;
            assert!(expected_len > 0, "key={}", entry.key);
            assert_eq!(entry.size, Some(expected_len), "key={}", entry.key);
        }

        // 2. Cache hit populates partial_sizes so single_object uses node_calls=1 (budget 5 fetches n0);
        //    oversized cached size disables single_object (budget 5 fetches nothing).
        let rt_single = DayRt::new(5);
        let (mut state_single, catalog_single, sources_single) = seed_day(8, &rt_single);
        let names_single: Vec<&str> = sources_single.iter().map(|k| file_name(k)).collect();
        let s_fp0 = partial_fp(&DaySizeFold::layout(), names_single[..4].iter().copied());
        let s_fp1 = partial_fp(&DaySizeFold::layout(), names_single[4..8].iter().copied());
        let s_n0 = sub_bundle_key(&day_folder, 0, 0, 4, 4, s_fp0);
        let s_n1 = sub_bundle_key(&day_folder, 0, 4, 4, 4, s_fp1);
        let s_n0_body = DaySizeFold(4)
            .encode_packed_owned(PARTIAL_PART_LIMIT)
            .unwrap()[0]
            .clone();
        let s_n1_body = DaySizeFold(4)
            .encode_packed_owned(PARTIAL_PART_LIMIT)
            .unwrap()[0]
            .clone();
        let s_n0_len = s_n0_body.len() as u64;
        let s_n1_len = s_n1_body.len() as u64;
        rt_single
            .objects
            .borrow_mut()
            .insert(s_n0.clone(), s_n0_body.clone());
        rt_single
            .objects
            .borrow_mut()
            .insert(s_n1.clone(), s_n1_body.clone());
        let store_single = Store {
            runtime: &rt_single,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_single = make_day_ctx(&store_single, catalog_single);
        let mut single_day_partials = BTreeMap::from([(
            DAY,
            vec![
                CachedPartial::new(s_n0.clone(), s_n0_len),
                CachedPartial::new(s_n1.clone(), s_n1_len),
            ],
        )]);
        let step = ctx_single
            .day::<DaySizeFold>(&mut state_single, DAY, Some(&mut single_day_partials))
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt_single.partial_lists.get(), 0);
        assert_eq!(
            rt_single.cdn_gets.borrow().as_slice(),
            [s_n0.clone()].as_slice()
        );

        rt_single.cdn_gets.borrow_mut().clear();
        rt_single.remaining.set(5);
        ctx_single.report = BundleReport::default();
        let mut oversized_day_partials = BTreeMap::from([(
            DAY,
            vec![
                CachedPartial::new(s_n0.clone(), PARTIAL_PART_LIMIT as u64),
                CachedPartial::new(s_n1.clone(), s_n1_len),
            ],
        )]);
        let step = ctx_single
            .day::<DaySizeFold>(&mut state_single, DAY, Some(&mut oversized_day_partials))
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt_single.partial_lists.get(), 0);
        assert!(rt_single.cdn_gets.borrow().is_empty());

        // 3. Legacy sizeless day_partials entry triggers one re-LIST to recover real sizes and
        //    re-enables single_object on the same turn.
        let rt_legacy = DayRt::new(6);
        let (mut state_legacy, catalog_legacy, _) = seed_day(8, &rt_legacy);
        rt_legacy
            .objects
            .borrow_mut()
            .insert(s_n0.clone(), s_n0_body);
        rt_legacy
            .objects
            .borrow_mut()
            .insert(s_n1.clone(), s_n1_body);
        let store_legacy = Store {
            runtime: &rt_legacy,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_legacy = make_day_ctx(&store_legacy, catalog_legacy);
        let legacy: Vec<CachedPartial> =
            serde_json::from_value(serde_json::json!([s_n0.clone(), s_n1.clone()])).unwrap();
        let mut legacy_day_partials = BTreeMap::from([(DAY, legacy)]);
        let step = ctx_legacy
            .day::<DaySizeFold>(&mut state_legacy, DAY, Some(&mut legacy_day_partials))
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt_legacy.partial_lists.get(), 1);
        assert_eq!(
            rt_legacy.cdn_gets.borrow().as_slice(),
            [s_n0.clone()].as_slice()
        );
        assert_eq!(
            legacy_day_partials.get(&DAY).unwrap(),
            &vec![
                CachedPartial::new(s_n0, s_n0_len),
                CachedPartial::new(s_n1, s_n1_len),
            ]
        );

        // 4. Cached linear partial size >= PARTIAL_PART_LIMIT fires linear_partial_bytes checks
        //    on cache hit: switches a 3-source day to tree-fold, skips seeding the oversized linear
        //    partial, and preserves its real cached size when writing the new sub-bundle.
        let rt_lin = DayRt::new(5);
        let (mut state_lin, catalog_lin, sources_lin) = seed_day(3, &rt_lin);
        let names_lin: Vec<&str> = sources_lin.iter().map(|k| file_name(k)).collect();
        let lin_fp = partial_fp(&DaySizeFold::layout(), names_lin[..1].iter().copied());
        let lin_key = format!("{day_folder}partial=c1-n1-h{lin_fp:016x}.parquet");
        rt_lin
            .objects
            .borrow_mut()
            .insert(lin_key.clone(), b"oversized-stub".to_vec());
        let store_lin = Store {
            runtime: &rt_lin,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_lin = make_day_ctx(&store_lin, catalog_lin);
        let mut lin_day_partials = BTreeMap::from([(
            DAY,
            vec![CachedPartial::new(
                lin_key.clone(),
                PARTIAL_PART_LIMIT as u64,
            )],
        )]);
        let step = ctx_lin
            .day::<DaySizeFold>(&mut state_lin, DAY, Some(&mut lin_day_partials))
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt_lin.partial_lists.get(), 0);
        assert_eq!(
            rt_lin.cdn_gets.borrow().as_slice(),
            [sources_lin[0].clone()].as_slice()
        );
        let lin_entries = lin_day_partials.get(&DAY).unwrap();
        assert_eq!(lin_entries.len(), 2);
        assert!(lin_entries
            .iter()
            .any(|e| e.key == lin_key && e.size == Some(PARTIAL_PART_LIMIT as u64)));
        let new_sub = lin_entries
            .iter()
            .find(|e| e.key.contains("partial=sub-L0-s0-c1-"))
            .unwrap();
        assert_eq!(
            new_sub.size,
            Some(rt_lin.objects.borrow()[&new_sub.key].len() as u64)
        );
    }

    #[test]
    fn pre_r70_day_bundle_backfills_once_without_retiring_or_looping() {
        let mut svc = test_service();
        svc.log_period = 60;
        svc.log_retention_days = 7;
        let now_s = DAY + DAY_S + 3600;
        let h0 = DAY;
        let hour_file = format!(
            "{BUNDLES}sha256={}/{}hour_bundle=00-c3-n30-h0000000000000001.parquet",
            "b".repeat(64),
            day_dir(DAY)
        );
        let hour_cov = crate::ingest::catalog::bundles::Coverage {
            file: Output {
                key: hour_file.clone(),
                rows: 30,
                bytes: 50,
                md5: "md5h".into(),
                metadata: None,
                footer_len: None,
            },
            start: h0,
            end: h0 + HOUR_S,
            windows: BTreeSet::from(["w0".into(), "w1".into(), "w2".into()]),
            hours: BTreeMap::new(),
            hour_window_counts: BTreeMap::new(),
            built_generation: 1,
            summary_index: None,
        };
        let hour_cov_body = serde_json::to_vec(&hour_cov).unwrap();
        let hour_cov_key = format!(
            "processed/_catalog/{}.json",
            compute_common::crypto::sha256_hex(&hour_cov_body)
        );
        let hour_ref = Reference {
            key: hour_cov_key.clone(),
            generation: 1,
        };
        let logical_day_key = day_bundle_key(BUNDLES, DAY, std::slice::from_ref(&hour_file));
        let rel_day = logical_day_key.strip_prefix(BUNDLES).unwrap();
        let canonical_day_key = format!("{BUNDLES}sha256={}/{rel_day}", "a".repeat(64));
        let day_output = Output {
            key: canonical_day_key.clone(),
            rows: 30,
            bytes: 100,
            md5: "md5d".into(),
            metadata: None,
            footer_len: None,
        };
        let legacy_day_cov = crate::ingest::catalog::bundles::Coverage {
            file: day_output.clone(),
            start: DAY,
            end: DAY + DAY_S,
            windows: BTreeSet::new(),
            hours: BTreeMap::from([(h0, hour_ref.clone())]),
            hour_window_counts: BTreeMap::new(),
            built_generation: 2,
            summary_index: None,
        };
        let legacy_day_body = serde_json::to_vec(&legacy_day_cov).unwrap();
        let legacy_day_cov_key = format!(
            "processed/_catalog/{}.json",
            compute_common::crypto::sha256_hex(&legacy_day_body)
        );
        let legacy_day_ref = Reference {
            key: legacy_day_cov_key.clone(),
            generation: 2,
        };
        let head = Head {
            version: VERSION,
            generation: 2,
            recent: vec![crate::ingest::catalog::Event {
                cursor: String::new(),
                generation: 2,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(DAY, "processed/_catalog/day-1.json".into())]),
            hour_bundles: BTreeMap::from([(h0, hour_ref.clone())]),
            day_bundles: BTreeMap::from([(DAY, legacy_day_ref.clone())]),
            ..Default::default()
        };
        let raw_key = format!(
            "{}{}minute=05/r.json.gz",
            raw_prefix(&svc),
            hour_dir(DAY + DAY_S)
        );
        let rt = RunRt::new(now_s as u64, 64);
        rt.objects
            .borrow_mut()
            .insert(hour_cov_key.clone(), hour_cov_body);
        rt.objects
            .borrow_mut()
            .insert(legacy_day_cov_key.clone(), legacy_day_body);
        rt.objects
            .borrow_mut()
            .insert(canonical_day_key.clone(), b"day-parquet".to_vec());
        rt.objects
            .borrow_mut()
            .insert(hour_file.clone(), b"hour-parquet".to_vec());
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (
                1,
                serde_json::json!({ "key": raw_key, "run_id": "r1", "catalog": head }),
            ),
        );
        let clean_state = State {
            next_hour: Some(DAY + DAY_S),
            revisited_at: now_s,
            healed: now_s,
            committed: 2,
            hours: BTreeMap::from([(h0, hour_file.clone())]),
            days: BTreeMap::from([(DAY, logical_day_key.clone())]),
            catalog_hours: BTreeMap::from([(h0, (hour_ref.clone(), hour_file.clone()))]),
            catalog_days: BTreeMap::from([(DAY, "processed/_catalog/day-1.json".into())]),
            files: BTreeMap::from([
                (hour_cov_key.clone(), hour_file.clone()),
                (legacy_day_cov_key.clone(), canonical_day_key.clone()),
            ]),
            ..State::default()
        };
        rt.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (1, serde_json::to_value(&clean_state).unwrap()),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let spec = || Spec {
            dataset: TABLE,
            windows: WINDOWS.to_owned(),
            bundles: BUNDLES.to_owned(),
            marker: "summary=",
            state_key: STATE_KEY,
            catalog: true,
            caller: "cron:summary_bundle",
            pass: DatasetPass::default(),
        };

        // Pass 1: clean pre-R70 day bundle not in state.dirty is discovered and backfilled.
        let mut wm = None;
        let report1 = run::<_, FakeFold>(&store, "ck", 2, None, false, &mut wm, spec()).unwrap();
        assert!(report1.errors.is_empty(), "errors: {:?}", report1.errors);
        let wm_val = rt.kv.borrow()[WATERMARK_KEY].1.clone();
        let after1 = crate::ingest::catalog::head(&wm_val).unwrap();
        let new_day_ref = after1.day_bundles[&DAY].clone();
        assert_ne!(new_day_ref.key, legacy_day_cov_key);
        assert!(!after1.bundle_retired.contains_key(&canonical_day_key));
        let stored_cov = crate::ingest::catalog::bundles::load(&store, &new_day_ref).unwrap();
        assert_eq!(stored_cov.hour_window_counts, BTreeMap::from([(h0, 3)]));
        let state_after1: State =
            serde_json::from_value(rt.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert!(!state_after1.retire.contains_key(&canonical_day_key));

        // Pass 2: open_inventories refreshes its generation once after pass 1's publish (2 KV GETs
        // + 1 KV CAS, 0 FOS calls); pass 3 is fully idle with 0 FOS calls and 0 CAS writes.
        rt.remaining.set(64);
        rt.kv_reads.borrow_mut().clear();
        rt.cas_keys.borrow_mut().clear();
        let mut wm = None;
        let report2 = run::<_, FakeFold>(&store, "ck", 2, None, false, &mut wm, spec()).unwrap();
        assert!(report2.errors.is_empty(), "errors: {:?}", report2.errors);
        assert!(!report2.more_pending);
        assert_eq!(
            rt.kv_reads.borrow().as_slice(),
            [STATE_KEY.to_owned(), WATERMARK_KEY.to_owned()].as_slice()
        );
        assert_eq!(
            rt.cas_keys.borrow().as_slice(),
            [STATE_KEY.to_owned()].as_slice()
        );
        assert_eq!(rt.remaining.get(), 61);

        rt.remaining.set(64);
        rt.kv_reads.borrow_mut().clear();
        rt.cas_keys.borrow_mut().clear();
        let mut wm = None;
        let report3 = run::<_, FakeFold>(&store, "ck", 2, None, false, &mut wm, spec()).unwrap();
        assert!(report3.errors.is_empty(), "errors: {:?}", report3.errors);
        assert!(!report3.more_pending);
        assert_eq!(
            rt.kv_reads.borrow().as_slice(),
            [STATE_KEY.to_owned(), WATERMARK_KEY.to_owned()].as_slice()
        );
        assert!(rt.cas_keys.borrow().is_empty());
        assert_eq!(rt.remaining.get(), 62);

        // Dirty day() path also emits a metadata-only backfill when logical key matches canonical.
        let mut dirty_ctx = Ctx {
            store: &store,
            cdn_key: "ck",
            reserve: 2,
            windows: WINDOWS.to_owned(),
            bundles: BUNDLES.to_owned(),
            marker: "summary=",
            now: now_s,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head {
                version: VERSION,
                generation: 2,
                hour_bundles: BTreeMap::from([(h0, hour_ref.clone())]),
                day_bundles: BTreeMap::from([(DAY, legacy_day_ref.clone())]),
                ..Default::default()
            },
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let mut dirty_state = clean_state.clone();
        let step = dirty_ctx
            .day::<FakeFold>(&mut dirty_state, DAY, None)
            .unwrap();
        assert!(matches!(step, Step::Pending));
        let pub_cov = dirty_ctx.publication.expect("metadata-only backfill");
        assert_eq!(pub_cov.file.key, canonical_day_key);
        assert_eq!(pub_cov.hour_window_counts, BTreeMap::from([(h0, 3)]));

        // Superseded publication for an active day bundle (logical key in state.days) never retires it.
        let rt_sup = RunRt::new(now_s as u64, 64);
        rt_sup.objects.borrow_mut().insert(
            legacy_day_cov_key.clone(),
            serde_json::to_vec(&legacy_day_cov).unwrap(),
        );
        let newer_head = Head {
            version: VERSION,
            generation: 5,
            recent: vec![crate::ingest::catalog::Event {
                cursor: String::new(),
                generation: 5,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(DAY, "processed/_catalog/day-1.json".into())]),
            day_bundles: BTreeMap::from([(
                DAY,
                Reference {
                    key: legacy_day_cov_key.clone(),
                    generation: 5,
                },
            )]),
            ..Default::default()
        };
        rt_sup.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (
                1,
                serde_json::json!({ "key": raw_key, "run_id": "r1", "catalog": newer_head }),
            ),
        );
        let mut sup_state = clean_state.clone();
        sup_state.publication = Some(crate::ingest::catalog::bundles::Coverage {
            built_generation: 2,
            hour_window_counts: BTreeMap::from([(h0, 3)]),
            ..legacy_day_cov.clone()
        });
        rt_sup.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (1, serde_json::to_value(&sup_state).unwrap()),
        );
        let store_sup = Store {
            runtime: &rt_sup,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut wm = None;
        let _ = run::<_, FakeFold>(&store_sup, "ck", 2, None, false, &mut wm, spec()).unwrap();
        let sup_after: State =
            serde_json::from_value(rt_sup.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert!(!sup_after.retire.contains_key(&canonical_day_key));

        // catalog_bundle_not_active on a pruned day present in state.files also never retires it.
        let rt_inact = RunRt::new(now_s as u64, 64);
        let bad_head = Head {
            version: VERSION,
            generation: 5,
            recent: vec![crate::ingest::catalog::Event {
                cursor: String::new(),
                generation: 5,
                committed_at: None,
                manifest: None,
            }],
            ..Default::default()
        };
        rt_inact.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (
                1,
                serde_json::json!({ "key": raw_key, "run_id": "r1", "catalog": bad_head }),
            ),
        );
        let mut inact_state = clean_state;
        inact_state.days.clear();
        inact_state.publication = Some(crate::ingest::catalog::bundles::Coverage {
            built_generation: 2,
            hour_window_counts: BTreeMap::from([(h0, 3)]),
            ..legacy_day_cov
        });
        rt_inact.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (1, serde_json::to_value(&inact_state).unwrap()),
        );
        let store_inact = Store {
            runtime: &rt_inact,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut wm = None;
        let report_inact =
            run::<_, FakeFold>(&store_inact, "ck", 2, None, false, &mut wm, spec()).unwrap();
        assert_eq!(report_inact.errors, vec!["catalog_bundle_not_active"]);
        let inact_after: State =
            serde_json::from_value(rt_inact.kv.borrow()[STATE_KEY].1.clone()).unwrap();
        assert!(!inact_after.retire.contains_key(&canonical_day_key));
    }

    #[test]
    fn catalog_cmcd_open_hour_uses_dataset_open_bundle_min() {
        struct TinyFold;
        impl Fold for TinyFold {
            fn fresh(_: Unit) -> Self {
                Self
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                Ok(b"p".to_vec())
            }
            fn decode(_: &[u8], _: Unit) -> Result<Self, String> {
                Ok(Self)
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(b"b".to_vec())
            }
            fn layout() -> String {
                "tiny-cmcd".into()
            }
        }
        let svc = test_service();
        let rt = RunRt::new((HOUR + 600) as u64, 64);
        let windows = "processed/request/cmcd_summary/";
        let bundles = "processed/summary_bundle/cmcd_summary/";
        let w0 = format!(
            "{windows}{}window={HOUR}-{}-r1-n1.parquet",
            hour_dir(HOUR),
            HOUR + 60
        );
        let w1 = format!(
            "{windows}{}window={}-{}-r1-n1.parquet",
            hour_dir(HOUR),
            HOUR + 60,
            HOUR + 120
        );
        rt.objects.borrow_mut().insert(w0.clone(), b"w".to_vec());
        rt.objects.borrow_mut().insert(w1.clone(), b"w".to_vec());
        let mut state = State {
            open_inventories: BTreeMap::from([(
                HOUR,
                crate::ingest::catalog::bundles::Inventory {
                    hour: HOUR,
                    reset_generation: None,
                    generation: 1,
                    current: None,
                    windows: BTreeSet::from([w0, w1]),
                    closed: false,
                    visited_blocks: BTreeSet::new(),
                    pending_windows: BTreeSet::new(),
                    walk_head: None,
                    prior_visited: BTreeSet::new(),
                    prior_current: None,
                    synced_head: None,
                    synced_blocks: BTreeSet::new(),
                },
            )]),
            ..State::default()
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "ck",
            reserve: 2,
            windows: windows.into(),
            bundles: bundles.into(),
            marker: "window=",
            now: HOUR + 600,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: crate::ingest::catalog::Head {
                version: crate::ingest::catalog::VERSION,
                generation: 1,
                ..Default::default()
            },
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        // Only 2 settled windows exist: CMCD_OPEN_BUNDLE_MIN (2) must publish instead of waiting for OPEN_BUNDLE_MIN (6).
        let step = ctx
            .open_hour_with_check::<TinyFold>(&mut state, HOUR, HOUR + 600, None, None)
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert!(ctx
            .publication
            .as_ref()
            .is_some_and(|p| p.file.key.contains("open_bundle=")));
    }

    struct SmallSubFold {
        folded: usize,
    }

    impl SmallSubFold {
        fn encode_raw(&self) -> Vec<u8> {
            let mut raw = PARTIAL_MAGIC.to_vec();
            raw.extend_from_slice(&(self.folded as u64).to_le_bytes());
            raw
        }
    }

    impl Fold for SmallSubFold {
        fn fresh(_: Unit) -> Self {
            Self { folded: 0 }
        }
        fn supports_tree_fold() -> bool {
            true
        }
        fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
            self.folded += 1;
            Ok(())
        }
        fn absorb_packed(&mut self, objects: Vec<Vec<u8>>) -> Result<(), String> {
            let other = Self::decode_packed(objects, Unit::Hour)?;
            self.folded += other.folded;
            Ok(())
        }
        fn prune_state(&mut self) {}
        fn encode(&self) -> Result<Vec<u8>, String> {
            Ok(self.encode_raw())
        }
        fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
            let body = raw
                .strip_prefix(PARTIAL_MAGIC.as_slice())
                .ok_or("partial_unreadable")?;
            let bytes: [u8; 8] = body.try_into().map_err(|_| "partial_unreadable")?;
            Ok(Self {
                folded: u64::from_le_bytes(bytes) as usize,
            })
        }
        fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
            Ok(format!("folded:{}", self.folded).into_bytes())
        }
        fn layout() -> String {
            "small-sub-cmcd".into()
        }
    }

    struct RumSubFold;

    impl Fold for RumSubFold {
        fn fresh(_: Unit) -> Self {
            Self
        }
        fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
            Ok(())
        }
        fn prune_state(&mut self) {}
        fn encode(&self) -> Result<Vec<u8>, String> {
            Ok(PARTIAL_MAGIC.to_vec())
        }
        fn decode(_: &[u8], _: Unit) -> Result<Self, String> {
            Ok(Self)
        }
        fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
            Ok(b"rum-sub".to_vec())
        }
        fn layout() -> String {
            "small-sub-rum".into()
        }
    }

    fn make_non_catalog_ctx<'a, R: Runtime>(
        store: &'a Store<'a, R>,
        windows: &str,
        bundles: &str,
        marker: &'static str,
        now: i64,
    ) -> Ctx<'a, 'a, R> {
        Ctx {
            store,
            cdn_key: "ck",
            reserve: 2,
            windows: windows.into(),
            bundles: bundles.into(),
            marker,
            now,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: crate::ingest::catalog::Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        }
    }

    #[test]
    fn small_datasets_build_sub_bundle_without_open_capped() {
        let svc = test_service();
        let make_win = |windows: &str, marker: &str, idx: i64| {
            format!(
                "{windows}{}{marker}{}-{}-r1-n1.parquet",
                hour_dir(HOUR),
                HOUR + idx * 60,
                HOUR + (idx + 1) * 60
            )
        };

        // CMCD (`supports_tree_fold() == true`, non-catalog): builds `sub_bundle=08-00-` once
        // quarter 0 settles, leaves unsettled quarter 1 alone, and skips redundant rebuilds.
        let cmcd_windows = "processed/request/cmcd_summary/";
        let cmcd_bundles = "processed/summary_bundle/cmcd_summary/";
        let rt_cmcd = RunRt::new((HOUR + 1200) as u64, 64);
        let q0_cmcd: Vec<String> = (0..15)
            .map(|i| make_win(cmcd_windows, "window=", i))
            .collect();
        for key in q0_cmcd
            .iter()
            .cloned()
            .chain((15..17).map(|i| make_win(cmcd_windows, "window=", i)))
        {
            rt_cmcd.objects.borrow_mut().insert(key, b"w".to_vec());
        }
        let store_cmcd = Store {
            runtime: &rt_cmcd,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state_cmcd = State::default();
        let mut ctx_cmcd = make_non_catalog_ctx(
            &store_cmcd,
            cmcd_windows,
            cmcd_bundles,
            "window=",
            HOUR + 1200,
        );
        let step = ctx_cmcd
            .open_hour_with_check::<SmallSubFold>(&mut state_cmcd, HOUR, HOUR + 900, None, None)
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert!(state_cmcd.open_capped.is_empty());
        let expected_cmcd_sub = quarter_bundle_key(cmcd_bundles, HOUR, &q0_cmcd);
        assert_eq!(
            state_cmcd.sub_bundles.get(&HOUR).map(String::as_str),
            Some(expected_cmcd_sub.as_str())
        );
        assert!(!state_cmcd.sub_bundles.contains_key(&(HOUR + QUARTER_S)));
        assert!(rt_cmcd.objects.borrow().contains_key(&expected_cmcd_sub));

        // Second tick with unchanged windows does not rewrite `sub_bundle=08-00-` or `open_bundle=`.
        let writes_before = ctx_cmcd.report.bytes_written;
        let obj_count_before = rt_cmcd.objects.borrow().len();
        rt_cmcd.remaining.set(64);
        let step2 = ctx_cmcd
            .open_hour_with_check::<SmallSubFold>(&mut state_cmcd, HOUR, HOUR + 900, None, None)
            .unwrap();
        assert!(matches!(step2, Step::Done));
        assert_eq!(ctx_cmcd.report.bytes_written, writes_before);
        assert_eq!(rt_cmcd.objects.borrow().len(), obj_count_before);

        // RUM (`supports_tree_fold() == false`, non-catalog): also builds `sub_bundle=08-00-`.
        let rum_windows = "processed/rum/summary/";
        let rum_bundles = "processed/summary_bundle/rum/";
        let rt_rum = RunRt::new((HOUR + 1200) as u64, 64);
        let q0_rum: Vec<String> = (0..15)
            .map(|i| make_win(rum_windows, "summary=", i))
            .collect();
        for key in q0_rum
            .iter()
            .cloned()
            .chain((15..17).map(|i| make_win(rum_windows, "summary=", i)))
        {
            rt_rum.objects.borrow_mut().insert(key, b"w".to_vec());
        }
        let store_rum = Store {
            runtime: &rt_rum,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state_rum = State::default();
        let mut ctx_rum = make_non_catalog_ctx(
            &store_rum,
            rum_windows,
            rum_bundles,
            "summary=",
            HOUR + 1200,
        );
        let step = ctx_rum
            .open_hour_with_check::<RumSubFold>(&mut state_rum, HOUR, HOUR + 900, None, None)
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert!(state_rum.open_capped.is_empty());
        let expected_rum_sub = quarter_bundle_key(rum_bundles, HOUR, &q0_rum);
        assert_eq!(
            state_rum.sub_bundles.get(&HOUR).map(String::as_str),
            Some(expected_rum_sub.as_str())
        );
        assert!(!state_rum.sub_bundles.contains_key(&(HOUR + QUARTER_S)));
        assert!(rt_rum.objects.borrow().contains_key(&expected_rum_sub));

        // Request (large dataset, non-capped): must NOT build `sub_bundle=`.
        let req_windows = "processed/summary/request/";
        let req_bundles = "processed/summary_bundle/request/";
        let rt_req = RunRt::new((HOUR + 1200) as u64, 64);
        for i in 0..15 {
            rt_req
                .objects
                .borrow_mut()
                .insert(make_win(req_windows, "summary=", i), b"w".to_vec());
        }
        let store_req = Store {
            runtime: &rt_req,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state_req = State::default();
        let mut ctx_req = make_non_catalog_ctx(
            &store_req,
            req_windows,
            req_bundles,
            "summary=",
            HOUR + 1200,
        );
        let step = ctx_req
            .open_hour_with_check::<SmallSubFold>(&mut state_req, HOUR, HOUR + 900, None, None)
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert!(state_req.sub_bundles.is_empty());
        assert!(!rt_req
            .objects
            .borrow()
            .keys()
            .any(|k| k.contains("sub_bundle=")));
    }

    #[test]
    fn request_open_hour_switches_to_sub_bundles_at_open_sub_limit_and_resumes_quarter_partial() {
        let svc = test_service();
        let catalog = Head {
            version: VERSION,
            generation: 5,
            ..Default::default()
        };
        let q0: Vec<String> = (0..15).map(win_key).collect();
        let rt = GateRt::new(64);
        for key in &q0 {
            rt.objects.borrow_mut().insert(key.clone(), b"w".to_vec());
        }
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State {
            open_inventories: BTreeMap::from([(
                HOUR,
                completed_inventory(q0.iter().cloned().collect(), false),
            )]),
            ..Default::default()
        };
        let mut ctx = make_ctx(&store, 1, catalog.clone());

        // Partial at OPEN_SUB_SWITCH_PARTIAL_BYTES (512 KiB, below PARTIAL_PART_LIMIT) stops
        // linear growth and publishes `sub_bundle=08-00-` without decoding the linear partial.
        let p_names: Vec<&str> = q0[..6].iter().map(|k| file_name(k)).collect();
        let p_fp = partial_fp(&SmallSubFold::layout(), p_names);
        let p_key = format!(
            "{WINDOWS}{}partial=c6-n6-h{p_fp:016x}.parquet",
            hour_dir(HOUR)
        );
        rt.objects.borrow_mut().insert(
            p_key.clone(),
            vec![0u8; OPEN_SUB_SWITCH_PARTIAL_BYTES as usize],
        );
        let mut open_partials = BTreeMap::from([(
            HOUR,
            vec![CachedPartial::new(
                p_key.clone(),
                OPEN_SUB_SWITCH_PARTIAL_BYTES,
            )],
        )]);

        let step = ctx
            .open_hour_with_check::<SmallSubFold>(
                &mut state,
                HOUR,
                HOUR + QUARTER_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        let pub_q0 = ctx.publication.take().expect("q0 sub_bundle publication");
        assert!(pub_q0.file.key.contains("sub_bundle=08-00-"));
        assert_eq!(pub_q0.start, HOUR);
        assert_eq!(pub_q0.end, HOUR + QUARTER_S);
        assert_eq!(pub_q0.windows, q0.iter().cloned().collect::<BTreeSet<_>>());
        assert_eq!(state.open_capped.get(&HOUR), Some(&p_key));
        assert_eq!(
            state.sub_bundles.get(&HOUR).map(String::as_str),
            Some(pub_q0.file.key.as_str())
        );
        assert!(state.open_bundles.is_empty());

        // Repeat tick with q0 covered and q1 unsettled performs no S3 calls or writes.
        let lists_before = rt.partial_lists.get();
        let writes_before = ctx.report.bytes_written;
        rt.remaining.set(64);
        let step2 = ctx
            .open_hour_with_check::<SmallSubFold>(
                &mut state,
                HOUR,
                HOUR + QUARTER_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step2, Step::Done));
        assert!(ctx.publication.is_none());
        assert_eq!(rt.partial_lists.get(), lists_before);
        assert_eq!(ctx.report.bytes_written, writes_before);

        // Insufficient call budget for a due quarter returns Pending, not Done.
        let q1: Vec<String> = (15..20).map(win_key).collect();
        for key in &q1 {
            rt.objects.borrow_mut().insert(key.clone(), b"w".to_vec());
        }
        let mut all_ws = q0;
        all_ws.extend(q1.iter().cloned());
        state.open_inventories.insert(
            HOUR,
            completed_inventory(all_ws.into_iter().collect(), false),
        );
        rt.remaining.set(6);
        let step_budget = ctx
            .open_hour_with_check::<SmallSubFold>(
                &mut state,
                HOUR,
                HOUR + 2 * QUARTER_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step_budget, Step::Pending));
        assert!(ctx.publication.is_none());

        // Settled quarter with <= MAX_SOURCES windows resumes an existing `subq-1/partial=`.
        let q1_names: Vec<&str> = q1[..3].iter().map(|k| file_name(k)).collect();
        let q1_fp = partial_fp(&SmallSubFold::layout(), q1_names);
        let q1_partial = format!(
            "{WINDOWS}{}subq-1/partial=c3-n3-h{q1_fp:016x}.parquet",
            hour_dir(HOUR)
        );
        let mut q1_acc = SmallSubFold::fresh(Unit::Hour);
        for _ in 0..3 {
            q1_acc.fold_source(b"w".to_vec()).unwrap();
        }
        rt.objects
            .borrow_mut()
            .insert(q1_partial.clone(), q1_acc.encode().unwrap());
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        let step_q1 = ctx
            .open_hour_with_check::<SmallSubFold>(
                &mut state,
                HOUR,
                HOUR + 2 * QUARTER_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step_q1, Step::Pending));
        let pub_q1 = ctx.publication.take().expect("q1 sub_bundle publication");
        assert!(pub_q1.file.key.contains("sub_bundle=08-15-c5-"));
        assert_eq!(pub_q1.windows, q1.iter().cloned().collect::<BTreeSet<_>>());
        // 1 resumed partial + 2 remaining windows.
        assert_eq!(ctx.report.sources, 3);
        assert!(!rt.objects.borrow().contains_key(&q1_partial));
    }

    #[test]
    fn stale_oversized_partial_does_not_trigger_sub_bundles_while_folding_linearly() {
        let svc = test_service();
        let catalog = Head {
            version: VERSION,
            generation: 5,
            ..Default::default()
        };
        let q0: Vec<String> = (0..15).map(win_key).collect();
        let rt = GateRt::new(64);
        for key in &q0 {
            rt.objects.borrow_mut().insert(key.clone(), b"w".to_vec());
        }
        let stale_fp = format!(
            "{WINDOWS}{}partial=c6-n6-hdeadbeefdeadbeef.parquet",
            hour_dir(HOUR)
        );
        let stale_overflow = format!(
            "{WINDOWS}{}partial=c99-n99-h0000000000000000.parquet",
            hour_dir(HOUR)
        );
        rt.objects.borrow_mut().insert(
            stale_fp.clone(),
            vec![0u8; OPEN_SUB_SWITCH_PARTIAL_BYTES as usize],
        );
        rt.objects.borrow_mut().insert(
            stale_overflow.clone(),
            vec![0u8; OPEN_SUB_SWITCH_PARTIAL_BYTES as usize],
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State {
            open_inventories: BTreeMap::from([(
                HOUR,
                completed_inventory(q0.iter().cloned().collect(), false),
            )]),
            ..Default::default()
        };
        let mut open_partials = BTreeMap::from([(
            HOUR,
            vec![
                CachedPartial::new(stale_fp, OPEN_SUB_SWITCH_PARTIAL_BYTES),
                CachedPartial::new(stale_overflow, OPEN_SUB_SWITCH_PARTIAL_BYTES),
            ],
        )]);
        let mut ctx = make_ctx(&store, 1, catalog);

        let step = ctx
            .open_hour_with_check::<SmallSubFold>(
                &mut state,
                HOUR,
                HOUR + QUARTER_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert!(state.open_capped.is_empty());
        assert!(state.sub_bundles.is_empty());
        let pub_open = ctx.publication.take().expect("open_bundle publication");
        assert!(
            pub_open.file.key.contains("open_bundle="),
            "expected linear open_bundle, got {}",
            pub_open.file.key
        );
    }

    #[test]
    fn small_dataset_sub_bundle_partial_resumes_without_open_bundle_interference() {
        let svc = test_service();
        let windows = "processed/request/cmcd_summary/";
        let bundles = "processed/summary_bundle/cmcd_summary/";
        let folder = format!("{windows}{}", hour_dir(HOUR));
        let q0: Vec<String> = (0..15)
            .map(|i| {
                format!(
                    "{folder}window={}-{}-r1-n1.parquet",
                    HOUR + i * 60,
                    HOUR + (i + 1) * 60
                )
            })
            .collect();
        let q0_names: Vec<&str> = q0.iter().map(|k| file_name(k)).collect();
        let partial_fp = partial_fp(&SmallSubFold::layout(), q0_names[..4].iter().copied());
        let sub_partial_key = format!("{folder}subq-0/partial=c4-n4-h{partial_fp:016x}.parquet");
        let sub_partial_bytes = super::super::partial_io::pack_partial_owned(
            SmallSubFold { folded: 4 }.encode_raw(),
            PARTIAL_PART_LIMIT,
        )
        .unwrap()
        .pop()
        .unwrap();

        let rt = RunRt::new((HOUR + 1200) as u64, 64);
        for key in &q0 {
            rt.objects.borrow_mut().insert(key.clone(), b"w".to_vec());
        }
        rt.objects
            .borrow_mut()
            .insert(sub_partial_key.clone(), sub_partial_bytes);
        let open_key = open_bundle_key(bundles, HOUR, (HOUR + 900) * 1000, &q0);
        rt.objects
            .borrow_mut()
            .insert(open_key.clone(), b"open".to_vec());

        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State {
            open_bundles: BTreeMap::from([(HOUR, open_key)]),
            ..State::default()
        };
        let mut ctx = make_non_catalog_ctx(&store, windows, bundles, "window=", HOUR + 1200);
        let step = ctx
            .open_hour_with_check::<SmallSubFold>(&mut state, HOUR, HOUR + 900, None, None)
            .unwrap();
        assert!(matches!(step, Step::Done));
        let expected_sub = quarter_bundle_key(bundles, HOUR, &q0);
        assert_eq!(
            state.sub_bundles.get(&HOUR).map(String::as_str),
            Some(expected_sub.as_str())
        );
        // Must resume from c4 (1 partial read + 11 folds = 12 sources, not 15).
        assert_eq!(ctx.report.sources, 12);
        assert_eq!(
            rt.objects.borrow().get(&expected_sub).map(Vec::as_slice),
            Some(b"folded:15".as_slice())
        );
        assert!(!rt.objects.borrow().contains_key(&sub_partial_key));
    }

    #[test]
    fn small_dataset_sub_bundle_budget_stop_does_not_cache_open_check() {
        let svc = test_service();
        let windows = "processed/request/cmcd_summary/";
        let bundles = "processed/summary_bundle/cmcd_summary/";
        let folder = format!("{windows}{}", hour_dir(HOUR));
        let q0: Vec<String> = (0..15)
            .map(|i| {
                format!(
                    "{folder}window={}-{}-r1-n1.parquet",
                    HOUR + i * 60,
                    HOUR + (i + 1) * 60
                )
            })
            .collect();
        let open_key = open_bundle_key(bundles, HOUR, (HOUR + 900) * 1000, &q0);

        // 1 LIST consumes 1 of 8 calls, leaving 7 < reserve (2) + 6 (8) for sub_bundle.
        let rt = RunRt::new((HOUR + 1200) as u64, 8);
        for key in &q0 {
            rt.objects.borrow_mut().insert(key.clone(), b"w".to_vec());
        }
        rt.objects
            .borrow_mut()
            .insert(open_key.clone(), b"open".to_vec());

        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State {
            open_bundles: BTreeMap::from([(HOUR, open_key)]),
            ..State::default()
        };
        let mut checks = BTreeMap::new();
        let mut check_ctx = OpenCheckCtx {
            dataset: CMCD_TABLE,
            checks: &mut checks,
            marker: Some("m1".into()),
            rum_watermark_loaded: true,
            pending_cache: Vec::new(),
        };
        let mut ctx = make_non_catalog_ctx(&store, windows, bundles, "window=", HOUR + 1200);
        let step = ctx
            .open_hour_with_check::<SmallSubFold>(
                &mut state,
                HOUR,
                HOUR + 900,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert!(check_ctx.checks.is_empty());
        assert!(check_ctx.pending_cache.is_empty());
    }

    #[test]
    fn closed_small_dataset_hour_backfills_sub_bundles_skips_rebuilt_and_survives_retire() {
        let svc = test_service();
        let make_hour_windows = |windows: &str, marker: &str, hour: i64| -> Vec<String> {
            (0..60i64)
                .map(|i| {
                    format!(
                        "{windows}{}{marker}{}-{}-r1-n1.parquet",
                        hour_dir(hour),
                        hour + i * 60,
                        hour + (i + 1) * 60
                    )
                })
                .collect()
        };

        for (windows, bundles, marker, is_rum) in [
            (
                "processed/request/cmcd_summary/",
                "processed/summary_bundle/cmcd_summary/",
                "window=",
                false,
            ),
            (
                "processed/rum/summary/",
                "processed/summary_bundle/rum/",
                "summary=",
                true,
            ),
        ] {
            let now = HOUR + 2 * HOUR_S;
            let ws = make_hour_windows(windows, marker, HOUR);
            let h_key = hour_bundle_key(bundles, HOUR, &ws);
            let rt = RunRt::new(now as u64, 256);
            for k in &ws {
                rt.objects.borrow_mut().insert(k.clone(), b"w".to_vec());
            }
            rt.objects
                .borrow_mut()
                .insert(h_key.clone(), b"hour".to_vec());
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let mut state = State {
                hours: BTreeMap::from([(HOUR, h_key.clone())]),
                ..State::default()
            };
            let mut ctx = make_non_catalog_ctx(&store, windows, bundles, marker, now);
            let step = if is_rum {
                ctx.hour::<RumSubFold>(&mut state, HOUR, None).unwrap()
            } else {
                ctx.hour::<SmallSubFold>(&mut state, HOUR, None).unwrap()
            };
            assert!(matches!(step, Step::Done));
            // Existing hour_bundle= must remain untouched.
            assert_eq!(
                state.hours.get(&HOUR).map(String::as_str),
                Some(h_key.as_str())
            );
            assert_eq!(
                rt.objects.borrow().get(&h_key).map(Vec::as_slice),
                Some(b"hour".as_slice())
            );
            let mut expected_subs = Vec::new();
            for q_idx in 0..4i64 {
                let q_start = HOUR + q_idx * QUARTER_S;
                let q_ws = &ws[(q_idx * 15) as usize..((q_idx + 1) * 15) as usize];
                let sub_key = quarter_bundle_key(bundles, q_start, q_ws);
                assert_eq!(
                    state.sub_bundles.get(&q_start).map(String::as_str),
                    Some(sub_key.as_str()),
                    "missing sub_bundle for q{q_idx} ({bundles})"
                );
                assert!(rt.objects.borrow().contains_key(&sub_key));
                expected_subs.push(sub_key);
            }
            let lists_after_first = rt.partial_lists.get();
            assert_eq!(lists_after_first, 0);

            // Second pass with all 4 quarters already backfilled performs 0 writes.
            let writes_before = ctx.report.bytes_written;
            let objects_before = rt.objects.borrow().len();
            let step2 = if is_rum {
                ctx.hour::<RumSubFold>(&mut state, HOUR, None).unwrap()
            } else {
                ctx.hour::<SmallSubFold>(&mut state, HOUR, None).unwrap()
            };
            assert!(matches!(step2, Step::Done));
            assert_eq!(ctx.report.bytes_written, writes_before);
            assert_eq!(rt.objects.borrow().len(), objects_before);

            // Cleanup (`delete_retired`) past RETIRE_GRACE_S must not delete active sub_bundles.
            ctx.now = now + RETIRE_GRACE_S + 60;
            ctx.delete_retired(&mut state);
            for sub_key in &expected_subs {
                assert!(
                    rt.objects.borrow().contains_key(sub_key),
                    "delete_retired deleted {sub_key}"
                );
            }
        }

        // Closed hour older than REVISIT_S does not build sub_bundles.
        let cmcd_windows = "processed/request/cmcd_summary/";
        let cmcd_bundles = "processed/summary_bundle/cmcd_summary/";
        let old_ws = make_hour_windows(cmcd_windows, "window=", HOUR);
        let old_h_key = hour_bundle_key(cmcd_bundles, HOUR, &old_ws);
        let old_now = HOUR + REVISIT_S + HOUR_S;
        let rt_old = RunRt::new(old_now as u64, 64);
        for k in &old_ws {
            rt_old.objects.borrow_mut().insert(k.clone(), b"w".to_vec());
        }
        rt_old
            .objects
            .borrow_mut()
            .insert(old_h_key.clone(), b"hour".to_vec());
        let store_old = Store {
            runtime: &rt_old,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state_old = State {
            hours: BTreeMap::from([(HOUR, old_h_key)]),
            ..State::default()
        };
        let mut ctx_old =
            make_non_catalog_ctx(&store_old, cmcd_windows, cmcd_bundles, "window=", old_now);
        let step_old = ctx_old
            .hour::<SmallSubFold>(&mut state_old, HOUR, None)
            .unwrap();
        assert!(matches!(step_old, Step::Done));
        assert!(state_old.sub_bundles.is_empty());
        assert!(!rt_old
            .objects
            .borrow()
            .keys()
            .any(|k| k.contains("sub_bundle=")));

        // Non-small dataset (`request`) must not build sub_bundles in closed hour().
        let req_windows = "processed/summary/request/";
        let req_bundles = "processed/summary_bundle/request/";
        let req_ws = make_hour_windows(req_windows, "summary=", HOUR);
        let req_h_key = hour_bundle_key(req_bundles, HOUR, &req_ws);
        let rt_req = RunRt::new((HOUR + 2 * HOUR_S) as u64, 64);
        for k in &req_ws {
            rt_req.objects.borrow_mut().insert(k.clone(), b"w".to_vec());
        }
        rt_req
            .objects
            .borrow_mut()
            .insert(req_h_key.clone(), b"hour".to_vec());
        let store_req = Store {
            runtime: &rt_req,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state_req = State {
            hours: BTreeMap::from([(HOUR, req_h_key)]),
            ..State::default()
        };
        let mut ctx_req = make_non_catalog_ctx(
            &store_req,
            req_windows,
            req_bundles,
            "summary=",
            HOUR + 2 * HOUR_S,
        );
        let step_req = ctx_req
            .hour::<SmallSubFold>(&mut state_req, HOUR, None)
            .unwrap();
        assert!(matches!(step_req, Step::Done));
        assert!(state_req.sub_bundles.is_empty());
    }

    #[test]
    fn run_backfills_unchecked_closed_small_hours_without_waiting_for_revisit_and_idles_after() {
        let mut svc = test_service();
        svc.log_period = 60;
        svc.log_retention_days = 7;
        let scope_prefix = scope(&svc);
        let windows = cmcd_summary::cmcd_summary_prefix(&scope_prefix, TABLE);
        let bundles = bundle_prefix(&scope_prefix, CMCD_TABLE);
        let h0 = HOUR;
        let h1 = HOUR + HOUR_S;
        let now_s = h1 + HOUR_S + 1200;
        let raw_key = format!(
            "{}{}minute=20/r.json.gz",
            raw_prefix(&svc),
            hour_dir(h1 + HOUR_S)
        );
        let h0_ws: Vec<String> = (0..2i64)
            .map(|i| {
                format!(
                    "{windows}{}window={}-{}-r1-n1.parquet",
                    hour_dir(h0),
                    h0 + i * 60,
                    h0 + (i + 1) * 60
                )
            })
            .collect();
        let h1_ws: Vec<String> = (0..60i64)
            .map(|i| {
                format!(
                    "{windows}{}window={}-{}-r1-n1.parquet",
                    hour_dir(h1),
                    h1 + i * 60,
                    h1 + (i + 1) * 60
                )
            })
            .collect();
        let h0_key = hour_bundle_key(&bundles, h0, &h0_ws);
        let h1_key = hour_bundle_key(&bundles, h1, &h1_ws);
        let rt = RunRt::new(now_s as u64, 256);
        for k in h0_ws.iter().chain(h1_ws.iter()) {
            rt.objects.borrow_mut().insert(k.clone(), b"w".to_vec());
        }
        rt.objects
            .borrow_mut()
            .insert(h0_key.clone(), b"h0".to_vec());
        rt.objects
            .borrow_mut()
            .insert(h1_key.clone(), b"h1".to_vec());
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": raw_key, "run_id": "r1" })),
        );
        rt.kv.borrow_mut().insert(
            CMCD_STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    next_hour: Some(h1 + HOUR_S),
                    revisited_at: now_s,
                    hours: BTreeMap::from([(h0, h0_key.clone()), (h1, h1_key.clone())]),
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let spec = || Spec {
            dataset: CMCD_TABLE,
            state_key: CMCD_STATE_KEY,
            windows: windows.clone(),
            bundles: bundles.clone(),
            marker: "window=",
            caller: "test",
            catalog: false,
            pass: DatasetPass::default(),
        };
        let mut wm_cache = None;
        let report =
            run::<_, SmallSubFold>(&store, "ck", 2, None, true, &mut wm_cache, spec()).unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        let saved: State =
            serde_json::from_value(rt.kv.borrow().get(CMCD_STATE_KEY).unwrap().1.clone()).unwrap();
        // h1 gets all 4 quarter sub_bundles; quiet h0 (< SUB_MIN_WINDOWS) gets none; hour_bundles stay intact.
        for q_idx in 0..4i64 {
            let q_start = h1 + q_idx * QUARTER_S;
            let q_ws = &h1_ws[(q_idx * 15) as usize..((q_idx + 1) * 15) as usize];
            let sub_key = quarter_bundle_key(&bundles, q_start, q_ws);
            assert_eq!(
                saved.sub_bundles.get(&q_start).map(String::as_str),
                Some(sub_key.as_str())
            );
            assert!(rt.objects.borrow().contains_key(&sub_key));
        }
        assert!(!saved.sub_bundles.contains_key(&h0));
        assert_eq!(
            rt.objects.borrow().get(&h0_key).map(Vec::as_slice),
            Some(b"h0".as_slice())
        );
        assert_eq!(
            rt.objects.borrow().get(&h1_key).map(Vec::as_slice),
            Some(b"h1".as_slice())
        );

        assert_eq!(saved.sub_checked_hours, BTreeSet::from([h0, h1]));

        // Next tick with revisit still not due skips both closed hours (only the uncached open hour lists).
        rt.folder_lists.set(0);
        rt.cas_keys.borrow_mut().clear();
        let report2 =
            run::<_, SmallSubFold>(&store, "ck", 2, None, true, &mut wm_cache, spec()).unwrap();
        assert!(report2.errors.is_empty(), "{:?}", report2.errors);
        assert_eq!(report2.bytes_written, 0);
        assert_eq!(report2.hours, 0);
        assert_eq!(rt.folder_lists.get(), 1);
        assert!(rt.cas_keys.borrow().is_empty());
    }

    #[test]
    fn revisit_backfills_closed_small_dataset_hour_missing_sub_bundles() {
        let mut svc = test_service();
        svc.log_period = 60;
        svc.log_retention_days = 7;
        let scope_prefix = scope(&svc);
        let windows = cmcd_summary::cmcd_summary_prefix(&scope_prefix, TABLE);
        let bundles = bundle_prefix(&scope_prefix, CMCD_TABLE);
        let h = HOUR;
        let now_s = h + HOUR_S + 1200;
        let raw_key = format!(
            "{}{}minute=20/r.json.gz",
            raw_prefix(&svc),
            hour_dir(h + HOUR_S)
        );
        let ws: Vec<String> = (0..60i64)
            .map(|i| {
                format!(
                    "{windows}{}window={}-{}-r1-n1.parquet",
                    hour_dir(h),
                    h + i * 60,
                    h + (i + 1) * 60
                )
            })
            .collect();
        let h_key = hour_bundle_key(&bundles, h, &ws);
        let rt = RunRt::new(now_s as u64, 256);
        for k in &ws {
            rt.objects.borrow_mut().insert(k.clone(), b"w".to_vec());
        }
        rt.objects
            .borrow_mut()
            .insert(h_key.clone(), b"hour".to_vec());
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": raw_key, "run_id": "r1" })),
        );
        rt.kv.borrow_mut().insert(
            CMCD_STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    next_hour: Some(h + HOUR_S),
                    revisited_at: now_s - REVISIT_INTERVAL_S,
                    hours: BTreeMap::from([(h, h_key.clone())]),
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut wm_cache = None;
        let report = run::<_, SmallSubFold>(
            &store,
            "ck",
            2,
            None,
            true,
            &mut wm_cache,
            Spec {
                dataset: CMCD_TABLE,
                state_key: CMCD_STATE_KEY,
                windows,
                bundles: bundles.clone(),
                marker: "window=",
                caller: "test",
                catalog: false,
                pass: DatasetPass::default(),
            },
        )
        .unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        let saved: State =
            serde_json::from_value(rt.kv.borrow().get(CMCD_STATE_KEY).unwrap().1.clone()).unwrap();
        assert_eq!(saved.sub_bundles.len(), 4);
        assert_eq!(
            rt.objects.borrow().get(&h_key).map(Vec::as_slice),
            Some(b"hour".as_slice())
        );
        for q_idx in 0..4i64 {
            let q_start = h + q_idx * QUARTER_S;
            let q_ws = &ws[(q_idx * 15) as usize..((q_idx + 1) * 15) as usize];
            let sub_key = quarter_bundle_key(&bundles, q_start, q_ws);
            assert_eq!(
                saved.sub_bundles.get(&q_start).map(String::as_str),
                Some(sub_key.as_str())
            );
            assert!(rt.objects.borrow().contains_key(&sub_key));
        }
    }

    #[test]
    fn open_hour_builds_sub_bundle_when_pending_without_budget_stop() {
        let svc = test_service();
        let windows = "processed/request/cmcd_summary/";
        let bundles = "processed/summary_bundle/cmcd_summary/";
        let ws: Vec<String> = (0..50i64)
            .map(|i| {
                format!(
                    "{windows}{}window={}-{}-r1-n1.parquet",
                    hour_dir(HOUR),
                    HOUR + i * 60,
                    HOUR + (i + 1) * 60
                )
            })
            .collect();
        // 50 settled windows > SMALL_MAX_SOURCES (48), so build_with_sizes_inner returns
        // Step::Pending with report.stopped == None and plenty of budget left.
        let rt = RunRt::new((HOUR + 3200) as u64, 256);
        for k in &ws {
            rt.objects.borrow_mut().insert(k.clone(), b"w".to_vec());
        }
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();
        let mut checks = BTreeMap::new();
        let mut check_ctx = OpenCheckCtx {
            dataset: CMCD_TABLE,
            checks: &mut checks,
            marker: Some("m1".into()),
            rum_watermark_loaded: true,
            pending_cache: Vec::new(),
        };
        let mut ctx = make_non_catalog_ctx(&store, windows, bundles, "window=", HOUR + 3200);
        let step = ctx
            .open_hour_with_check::<SmallSubFold>(
                &mut state,
                HOUR,
                HOUR + 3000,
                Some(&mut check_ctx),
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert!(ctx.report.stopped.is_none());
        assert!(check_ctx.checks.is_empty());
        assert!(check_ctx.pending_cache.is_empty());
        for q_idx in 0..3i64 {
            let q_start = HOUR + q_idx * QUARTER_S;
            let q_ws = &ws[(q_idx * 15) as usize..((q_idx + 1) * 15) as usize];
            let sub_key = quarter_bundle_key(bundles, q_start, q_ws);
            assert_eq!(
                state.sub_bundles.get(&q_start).map(String::as_str),
                Some(sub_key.as_str()),
                "expected q{q_idx} sub_bundle built while open_bundle is Pending"
            );
        }

        // When stop() fired during open_bundle, maybe_build_sub_bundle must NOT run.
        let rt_stop = RunRt::new((HOUR + 3200) as u64, 256);
        rt_stop.vcpu_on_put.set(Some(VCPU_STOP_MS + 10));
        for k in &ws {
            rt_stop
                .objects
                .borrow_mut()
                .insert(k.clone(), b"w".to_vec());
        }
        let store_stop = Store {
            runtime: &rt_stop,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state_stop = State::default();
        let mut ctx_stop =
            make_non_catalog_ctx(&store_stop, windows, bundles, "window=", HOUR + 3200);
        let step_stop = ctx_stop
            .open_hour_with_check::<SmallSubFold>(&mut state_stop, HOUR, HOUR + 3000, None, None)
            .unwrap();
        assert!(matches!(step_stop, Step::Pending));
        assert!(state_stop.sub_bundles.is_empty());
    }

    #[test]
    fn open_check_cache_key_invalidates_pre_sub_settle_v1_entries() {
        let svc = test_service();
        let key = open_check_cache_key(&svc, CMCD_TABLE, HOUR);
        assert!(
            key.starts_with("fla-open-check:v2:"),
            "expected v2 key prefix, got {key}"
        );
    }

    #[test]
    fn run_backfills_sub_bundles_oldest_in_24h_first_when_open_hour_is_pending_without_stop() {
        let mut svc = test_service();
        svc.log_period = 60;
        svc.log_retention_days = 7;
        let scope_prefix = scope(&svc);
        let windows = cmcd_summary::cmcd_summary_prefix(&scope_prefix, TABLE);
        let bundles = bundle_prefix(&scope_prefix, CMCD_TABLE);
        let base = DAY + 2 * DAY_S;
        let h_old = base + 10 * HOUR_S;
        let h_left = base + 12 * HOUR_S;
        let h_recent = base + 35 * HOUR_S;
        let h_open = base + 36 * HOUR_S;
        let now_s = h_open + 3300;
        let raw_key = format!(
            "{}{}minute=59/r.json.gz",
            raw_prefix(&svc),
            hour_dir(h_open)
        );
        let make_ws = |h: i64, count: i64| -> Vec<String> {
            (0..count)
                .map(|i| {
                    format!(
                        "{windows}{}window={}-{}-r1-n1.parquet",
                        hour_dir(h),
                        h + i * 60,
                        h + (i + 1) * 60
                    )
                })
                .collect()
        };
        let old_ws = make_ws(h_old, 15);
        let left_ws = make_ws(h_left, 15);
        let recent_ws = make_ws(h_recent, 15);
        let open_ws = make_ws(h_open, 50);
        let old_key = hour_bundle_key(&bundles, h_old, &old_ws);
        let left_key = hour_bundle_key(&bundles, h_left, &left_ws);
        let recent_key = hour_bundle_key(&bundles, h_recent, &recent_ws);
        let make_rt = |vcpu_on_put: Option<u64>, remaining: u32| {
            let rt = RunRt::new(now_s as u64, remaining);
            rt.vcpu_on_put.set(vcpu_on_put);
            for k in old_ws
                .iter()
                .chain(left_ws.iter())
                .chain(recent_ws.iter())
                .chain(open_ws.iter())
            {
                rt.objects.borrow_mut().insert(k.clone(), b"w".to_vec());
            }
            for (k, v) in [
                (&old_key, b"old".as_slice()),
                (&left_key, b"left".as_slice()),
                (&recent_key, b"recent".as_slice()),
            ] {
                rt.objects.borrow_mut().insert(k.clone(), v.to_vec());
            }
            rt.kv.borrow_mut().insert(
                WATERMARK_KEY.to_owned(),
                (1, serde_json::json!({ "key": raw_key, "run_id": "r1" })),
            );
            rt.kv.borrow_mut().insert(
                CMCD_STATE_KEY.to_owned(),
                (
                    1,
                    serde_json::to_value(State {
                        next_hour: Some(h_open),
                        revisited_at: now_s,
                        hours: BTreeMap::from([
                            (h_old, old_key.clone()),
                            (h_left, left_key.clone()),
                            (h_recent, recent_key.clone()),
                        ]),
                        ..State::default()
                    })
                    .unwrap(),
                ),
            );
            rt
        };
        let spec = || Spec {
            dataset: CMCD_TABLE,
            state_key: CMCD_STATE_KEY,
            windows: windows.clone(),
            bundles: bundles.clone(),
            marker: "window=",
            caller: "test",
            catalog: false,
            pass: DatasetPass::default(),
        };

        // Open hour has 50 settled windows (> SMALL_MAX_SOURCES), returning non-stop Pending;
        // backfill must still run, checking H-24 (h_left) first, then h_recent, then h_old.
        let rt = make_rt(None, 256);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut wm_cache = None;
        let report =
            run::<_, SmallSubFold>(&store, "ck", 2, None, true, &mut wm_cache, spec()).unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        assert!(report.more_pending);
        let saved: State =
            serde_json::from_value(rt.kv.borrow().get(CMCD_STATE_KEY).unwrap().1.clone()).unwrap();
        assert_eq!(
            saved.sub_checked_hours,
            BTreeSet::from([h_old, h_left, h_recent])
        );
        for (h, ws) in [(h_left, &left_ws), (h_recent, &recent_ws), (h_old, &old_ws)] {
            let sub_key = quarter_bundle_key(&bundles, h, ws);
            assert_eq!(
                saved.sub_bundles.get(&h).map(String::as_str),
                Some(sub_key.as_str())
            );
        }
        let closed_order: Vec<String> = rt
            .listed_prefixes
            .borrow()
            .iter()
            .filter(|p| {
                p.ends_with(&hour_dir(h_left))
                    || p.ends_with(&hour_dir(h_recent))
                    || p.ends_with(&hour_dir(h_old))
            })
            .cloned()
            .collect();
        assert_eq!(
            closed_order,
            vec![
                format!("{windows}{}", hour_dir(h_left)),
                format!("{windows}{}", hour_dir(h_recent)),
                format!("{windows}{}", hour_dir(h_old)),
            ]
        );

        // When stop() fires during open_hour_with_check, backfill must NOT run.
        let rt_stop = make_rt(Some(VCPU_STOP_MS + 10), 256);
        let store_stop = Store {
            runtime: &rt_stop,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut wm_cache_stop = None;
        let report_stop =
            run::<_, SmallSubFold>(&store_stop, "ck", 2, None, true, &mut wm_cache_stop, spec())
                .unwrap();
        assert!(report_stop.more_pending);
        let saved_stop: State =
            serde_json::from_value(rt_stop.kv.borrow().get(CMCD_STATE_KEY).unwrap().1.clone())
                .unwrap();
        assert!(saved_stop.sub_checked_hours.is_empty());
        assert!(!saved_stop.sub_bundles.contains_key(&h_left));
        assert!(!saved_stop.sub_bundles.contains_key(&h_recent));
        assert!(!saved_stop.sub_bundles.contains_key(&h_old));
    }

    #[test]
    fn bundle_datasets_keeps_pending_and_rotates_for_unchecked_small_sub_checked_hours() {
        let now_s = DAY + 3 * DAY_S;
        let recent_h = now_s - HOUR_S;
        let expired_h = now_s - REVISIT_S - HOUR_S;
        let mut svc = test_service();
        svc.log_retention_days = 7;
        svc.rum_retention_days = 7;
        svc.cmcd.enabled = false;
        svc.rum.enabled = true;

        let run_rum_case = |rum_state: State| -> (BundleReport, Vec<String>, i64) {
            let rt = RunRt::new(now_s as u64, 9);
            rt.kv.borrow_mut().insert(
                WATERMARK_KEY.to_owned(),
                (1, serde_json::json!({ "key": "" })),
            );
            rt.kv.borrow_mut().insert(
                STATE_KEY.to_owned(),
                (
                    1,
                    serde_json::to_value(State {
                        led: 0,
                        next_hour: Some(now_s),
                        revisited_at: now_s,
                        healed: now_s,
                        ..State::default()
                    })
                    .unwrap(),
                ),
            );
            rt.kv.borrow_mut().insert(
                RUM_STATE_KEY.to_owned(),
                (1, serde_json::to_value(rum_state).unwrap()),
            );
            let store = Store {
                runtime: &rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let reports = bundle_datasets(&store, "cdn", 1, 6).unwrap();
            assert!(reports.rum.is_none());
            let req = reports.request.unwrap().unwrap();
            let cas_keys = rt.cas_keys.borrow().clone();
            let req_led = rt.kv.borrow()[STATE_KEY].1["led"].as_i64().unwrap_or(0);
            (req, cas_keys, req_led)
        };

        let mut svc_cmcd = test_service();
        svc_cmcd.log_retention_days = 7;
        svc_cmcd.cmcd.enabled = true;
        svc_cmcd.rum.enabled = false;
        let run_cmcd_case = |cmcd_state: State| -> (BundleReport, Vec<String>, i64) {
            let rt = RunRt::new(now_s as u64, 9);
            rt.kv.borrow_mut().insert(
                WATERMARK_KEY.to_owned(),
                (1, serde_json::json!({ "key": "" })),
            );
            rt.kv.borrow_mut().insert(
                STATE_KEY.to_owned(),
                (
                    1,
                    serde_json::to_value(State {
                        led: 0,
                        next_hour: Some(now_s),
                        revisited_at: now_s,
                        healed: now_s,
                        ..State::default()
                    })
                    .unwrap(),
                ),
            );
            rt.kv.borrow_mut().insert(
                CMCD_STATE_KEY.to_owned(),
                (1, serde_json::to_value(cmcd_state).unwrap()),
            );
            let store = Store {
                runtime: &rt,
                service: &svc_cmcd,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let reports = bundle_datasets(&store, "cdn", 1, 6).unwrap();
            assert!(reports.cmcd.is_none());
            let req = reports.request.unwrap().unwrap();
            let cas_keys = rt.cas_keys.borrow().clone();
            let req_led = rt.kv.borrow()[STATE_KEY].1["led"].as_i64().unwrap_or(0);
            (req, cas_keys, req_led)
        };

        let unchecked_state = State {
            led: 100,
            next_hour: Some(now_s),
            revisited_at: now_s,
            hours: BTreeMap::from([(recent_h, "h".to_owned())]),
            ..State::default()
        };
        let checked_state = State {
            sub_checked_hours: BTreeSet::from([recent_h]),
            ..unchecked_state.clone()
        };
        let expired_state = State {
            led: 100,
            next_hour: Some(now_s),
            revisited_at: now_s,
            hours: BTreeMap::from([(expired_h, "h".to_owned())]),
            ..State::default()
        };

        let (rum_req, rum_cas, rum_led) = run_rum_case(unchecked_state.clone());
        assert!(rum_req.more_pending);
        assert_eq!(rum_req.stopped, Some("call_budget"));
        assert_eq!(rum_cas, vec![STATE_KEY.to_owned()]);
        assert_eq!(rum_led, now_s);

        let (rum_done, rum_done_cas, rum_done_led) = run_rum_case(checked_state.clone());
        assert!(!rum_done.more_pending);
        assert_eq!(rum_done.stopped, None);
        assert!(rum_done_cas.is_empty());
        assert_eq!(rum_done_led, 0);

        let (rum_old, rum_old_cas, _) = run_rum_case(expired_state.clone());
        assert!(!rum_old.more_pending);
        assert!(rum_old_cas.is_empty());

        let (cmcd_req, cmcd_cas, cmcd_led) = run_cmcd_case(unchecked_state);
        assert!(cmcd_req.more_pending);
        assert_eq!(cmcd_req.stopped, Some("call_budget"));
        assert_eq!(cmcd_cas, vec![STATE_KEY.to_owned()]);
        assert_eq!(cmcd_led, now_s);

        let (cmcd_done, cmcd_done_cas, _) = run_cmcd_case(checked_state);
        assert!(!cmcd_done.more_pending);
        assert!(cmcd_done_cas.is_empty());

        // Catalog dataset (request) with unchecked hours must NOT trigger small-dataset pending.
        let mut svc_req = test_service();
        svc_req.cmcd.enabled = true;
        svc_req.rum.enabled = false;
        let rt_req = RunRt::new(now_s as u64, 9);
        rt_req.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, serde_json::json!({ "key": "" })),
        );
        rt_req.kv.borrow_mut().insert(
            CMCD_STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    led: 0,
                    next_hour: Some(now_s),
                    revisited_at: now_s,
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        rt_req.kv.borrow_mut().insert(
            STATE_KEY.to_owned(),
            (
                1,
                serde_json::to_value(State {
                    led: 100,
                    next_hour: Some(now_s),
                    revisited_at: now_s,
                    healed: now_s,
                    hours: BTreeMap::from([(recent_h, "h".to_owned())]),
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let store_req = Store {
            runtime: &rt_req,
            service: &svc_req,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let reports_req = bundle_datasets(&store_req, "cdn", 1, 6).unwrap();
        let cmcd_lead = reports_req.cmcd.unwrap().unwrap();
        assert!(!cmcd_lead.more_pending);
        assert!(rt_req.cas_keys.borrow().is_empty());
    }

    #[test]
    fn fold_level0_source_skips_full_get_when_known_size_exceeds_cdn_limit() {
        use crate::ingest::bundle::range_read::Ranged;
        use serde_json::Value;
        use std::time::Duration;
        struct RangeOnlyRt {
            bytes: Vec<u8>,
            full_gets: Cell<u32>,
            ranges: RefCell<Vec<(u64, usize)>>,
            remaining: Cell<u32>,
        }
        impl crate::setup::SetupStores for RangeOnlyRt {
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
        impl Runtime for RangeOnlyRt {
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
                HOUR as u64
            }
            fn checks(&self, _: bool) -> Result<Value, String> {
                Ok(Value::Null)
            }
            fn versions(&self) -> Result<Value, String> {
                Ok(Value::Null)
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
            fn admin_cdn_get(
                &self,
                _: &str,
                _: &str,
                _: &str,
                _: usize,
                _: Duration,
            ) -> Result<FosResponse, String> {
                self.full_gets.set(self.full_gets.get() + 1);
                Err("full_get_should_be_skipped".into())
            }
            fn admin_cdn_read(
                &self,
                _: &str,
                _: &str,
                _: &str,
                _: usize,
                _: Duration,
                range: Option<(u64, u64)>,
            ) -> Result<FosResponse, String> {
                let Some((start, end)) = range else {
                    self.full_gets.set(self.full_gets.get() + 1);
                    return Err("full_get_should_be_skipped".into());
                };
                self.remaining.set(self.remaining.get().saturating_sub(1));
                let len = (end - start + 1) as usize;
                self.ranges.borrow_mut().push((start, len));
                Ok(FosResponse {
                    status: 206,
                    body: self.bytes[start as usize..=end as usize].to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
        }
        struct RangeCaptureFold(bool);
        impl Fold for RangeCaptureFold {
            fn fresh(_: Unit) -> Self {
                Self(false)
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                Err("unexpected_whole_fold".into())
            }
            fn fold_source_ranged(
                &mut self,
                size: u64,
                fetch: &mut dyn FnMut(u64, usize) -> Result<Vec<u8>, String>,
                can_fetch: &dyn Fn(u32) -> bool,
                _: u32,
            ) -> Result<Ranged<()>, String> {
                assert!(can_fetch(1));
                let tail = fetch(size - 8, 8)?;
                assert_eq!(&tail, b"PAR1TAIL");
                self.0 = true;
                Ok(Ranged::Ok(()))
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                Ok(Vec::new())
            }
            fn decode(_: &[u8], _: Unit) -> Result<Self, String> {
                Ok(Self(false))
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(Vec::new())
            }
            fn layout() -> String {
                "range-capture".into()
            }
        }

        let size = CDN_READ_LIMIT + 1024;
        let mut bytes = vec![0u8; size];
        bytes[size - 8..].copy_from_slice(b"PAR1TAIL");
        let rt = RangeOnlyRt {
            bytes,
            full_gets: Cell::new(0),
            ranges: RefCell::new(Vec::new()),
            remaining: Cell::new(32),
        };
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "ck",
            reserve: 2,
            windows: "w/".into(),
            bundles: "b/".into(),
            marker: "summary=",
            now: HOUR,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: crate::ingest::catalog::Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let key = "b/year=2027/month=01/day=15/hour_bundle=08-c1-n1-h0000000000000001.parquet";
        let source_sizes = BTreeMap::from([(key.to_owned(), size as u64)]);
        let mut acc = RangeCaptureFold(false);
        assert!(matches!(
            ctx.fold_level0_source(&mut acc, key, &source_sizes, 3, false)
                .unwrap(),
            SourceFold::Folded
        ));
        assert!(acc.0);
        assert_eq!(rt.full_gets.get(), 0);
        assert_eq!(*rt.ranges.borrow(), vec![(size as u64 - 8, 8)]);
    }

    struct LivelockTreeFold {
        count: usize,
        gen: u8,
    }

    impl Fold for LivelockTreeFold {
        fn supports_tree_fold() -> bool {
            true
        }
        fn fresh(_: Unit) -> Self {
            Self { count: 0, gen: 0 }
        }
        fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
            self.count += 1;
            Ok(())
        }
        fn absorb_packed(&mut self, objects: Vec<Vec<u8>>) -> Result<(), String> {
            let other = Self::decode_packed(objects, Unit::Hour)?;
            self.count += other.count;
            Ok(())
        }
        fn prune_state(&mut self) {}
        fn encode(&self) -> Result<Vec<u8>, String> {
            let mut raw = PARTIAL_MAGIC.to_vec();
            raw.extend_from_slice(&(self.count as u64).to_le_bytes());
            raw.push(self.gen);
            Ok(raw)
        }
        fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
            let rest = raw
                .strip_prefix(PARTIAL_MAGIC)
                .ok_or("partial_unreadable:magic")?;
            let bytes: [u8; 8] = rest
                .get(..8)
                .and_then(|s| s.try_into().ok())
                .ok_or("partial_unreadable:eof")?;
            Ok(Self {
                count: u64::from_le_bytes(bytes) as usize,
                gen: rest.get(8).copied().unwrap_or(0),
            })
        }
        fn finish(self, _: i64, unit: Unit) -> Result<Vec<u8>, String> {
            Ok(format!("{}:{}", unit.label(), self.count).into_bytes())
        }
        fn layout() -> String {
            "livelock-tree-fold".into()
        }
    }

    struct TimedDecodeRt {
        inner: RunRt,
        decode_ms: Cell<u64>,
        heap_mib: Cell<Option<u32>>,
        heap_on_partial: Cell<Option<u32>>,
        node_stop_on_cdn_get: Cell<Option<u64>>,
    }

    impl TimedDecodeRt {
        fn new(now: u64, calls: u32) -> Self {
            Self {
                inner: RunRt::new(now, calls),
                decode_ms: Cell::new(0),
                heap_mib: Cell::new(None),
                heap_on_partial: Cell::new(None),
                node_stop_on_cdn_get: Cell::new(None),
            }
        }
    }

    impl SetupStores for TimedDecodeRt {
        fn config_present(&self, k: &str) -> Result<bool, String> {
            self.inner.config_present(k)
        }
        fn secret_present(&self, k: &str) -> Result<bool, String> {
            self.inner.secret_present(k)
        }
        fn state_linked(&self) -> Result<bool, String> {
            self.inner.state_linked()
        }
    }

    impl Runtime for TimedDecodeRt {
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
        fn checks(&self, r: bool) -> Result<serde_json::Value, String> {
            self.inner.checks(r)
        }
        fn versions(&self) -> Result<serde_json::Value, String> {
            self.inner.versions()
        }
        fn compute_service_id(&self) -> Option<String> {
            self.inner.compute_service_id()
        }
        fn compute_service_version(&self) -> Option<String> {
            self.inner.compute_service_version()
        }
        fn vcpu_ms(&self) -> u64 {
            self.inner.vcpu_ms()
        }
        fn heap_mib(&self) -> Option<u32> {
            self.heap_mib.get().or_else(|| self.inner.heap_mib())
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn admin_fos_etag(
            &self,
            req: FosRequest<'_>,
        ) -> Result<(FosResponse, Option<String>), String> {
            self.inner.admin_fos_etag(req)
        }
        fn admin_cdn_get(
            &self,
            cdn: &str,
            key: &str,
            prefix: &str,
            limit: usize,
            timeout: std::time::Duration,
        ) -> Result<FosResponse, String> {
            let res = self.inner.admin_cdn_get(cdn, key, prefix, limit, timeout)?;
            if let Some(target) = self.node_stop_on_cdn_get.get() {
                self.inner.vcpu.set(target);
            } else if file_name(key).starts_with("partial=") {
                self.inner
                    .vcpu
                    .set(self.inner.vcpu.get().saturating_add(self.decode_ms.get()));
                if let Some(heap) = self.heap_on_partial.get() {
                    self.heap_mib.set(Some(heap));
                }
            }
            Ok(res)
        }
    }

    fn livelock_ctx<'s, 'a, R: Runtime>(
        store: &'s Store<'a, R>,
        reserve: u32,
        now: i64,
        entry_vcpu_ms: u64,
    ) -> Ctx<'s, 'a, R> {
        Ctx {
            store,
            cdn_key: "ck",
            reserve,
            windows: WINDOWS.into(),
            bundles: BUNDLES.into(),
            marker: "summary=",
            now,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms,
        }
    }

    #[test]
    fn open_hour_decode_seed_dead_zone_caps_instead_of_livelocking() {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..24i64)
            .map(|i| {
                format!(
                    "{folder}summary={}-{}-r1-n1.parquet",
                    HOUR + i * 60,
                    HOUR + (i + 1) * 60
                )
            })
            .collect();
        let names: Vec<&str> = sources[..12].iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&LivelockTreeFold::layout(), names);
        let linear = format!("{folder}partial=c12-n12-h{fp:016x}.parquet");
        let rt = TimedDecodeRt::new((HOUR + 24 * 60) as u64, 32);
        rt.inner.objects.borrow_mut().insert(
            linear.clone(),
            LivelockTreeFold { count: 12, gen: 0 }.encode().unwrap(),
        );
        // Simulate 20 ms pre-decode + 200 ms decode: vcpu=220 (< PARTIAL_CAP_DROP_VCPU_MS=380),
        // while vcpu + decode_ms = 420 (>= WRITE_VCPU_STOP_MS=420).
        rt.decode_ms.set(200);
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();

        // Strike 1 preserves the partial in case the decode slowdown was transient.
        rt.inner.vcpu.set(20);
        rt.inner.remaining.set(32);
        let mut ctx1 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + 24 * 60, 0);
        let step1 = ctx1
            .build_with_sizes::<LivelockTreeFold>(
                Job {
                    sources: sources.clone(),
                    partials: vec![linear.clone()],
                    final_key: None,
                    folder: folder.clone(),
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state: &mut state,
                    covered: 0,
                    settled: HOUR + 24 * 60,
                    cached_partials: true,
                }),
                &BTreeMap::new(),
            )
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        assert_eq!(ctx1.report.stopped, Some("vcpu"));
        assert!(!state.open_capped.contains_key(&HOUR));

        // Strike 2 caps the repeatedly stalling open-hour partial so sub_bundle= can run.
        rt.inner.vcpu.set(20);
        rt.inner.remaining.set(32);
        let mut ctx2 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + 24 * 60, 0);
        let step2 = ctx2
            .build_with_sizes::<LivelockTreeFold>(
                Job {
                    sources,
                    partials: vec![linear.clone()],
                    final_key: None,
                    folder,
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state: &mut state,
                    covered: 0,
                    settled: HOUR + 24 * 60,
                    cached_partials: true,
                }),
                &BTreeMap::new(),
            )
            .unwrap();
        assert!(matches!(step2, Step::Done));
        assert_eq!(state.open_capped.get(&HOUR), Some(&linear));
        assert!(
            ctx2.report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.ends_with(":capped=1")),
            "unexpected stop_detail: {:?}",
            ctx2.report.stop_detail
        );
    }

    #[test]
    fn closed_hour_decode_seed_dead_zone_drops_and_enters_tree_fold() {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..super::super::keys::SUB_BUNDLE_MIN as i64)
            .map(|i| {
                format!(
                    "{folder}summary={}-{}-r1-n1.parquet",
                    HOUR + i * 60,
                    HOUR + (i + 1) * 60
                )
            })
            .collect();
        let names: Vec<&str> = sources[..20].iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&LivelockTreeFold::layout(), names);
        let linear = format!("{folder}partial=c20-n20-h{fp:016x}.parquet");
        let final_key = hour_bundle_key(BUNDLES, HOUR, &sources);
        let rt = TimedDecodeRt::new((HOUR + HOUR_S + 1200) as u64, 32);
        for key in &sources {
            rt.inner
                .objects
                .borrow_mut()
                .insert(key.clone(), b"w".to_vec());
        }
        rt.inner.objects.borrow_mut().insert(
            linear.clone(),
            LivelockTreeFold { count: 20, gen: 0 }.encode().unwrap(),
        );
        rt.decode_ms.set(200);
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();

        // Strike 1 preserves the partial (matches partial_drop_keeps_its_own_threshold).
        rt.inner.vcpu.set(20);
        rt.inner.remaining.set(32);
        let mut ctx1 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        let step1 = ctx1
            .build_with_sizes_and_failures::<LivelockTreeFold>(
                Job {
                    sources: sources.clone(),
                    partials: vec![linear.clone()],
                    final_key: Some(&final_key),
                    folder: folder.clone(),
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &mut state.failed_partials,
                Some(StallState {
                    partial_stalls: &mut state.partial_stalls,
                    tree_forced: &mut state.tree_forced,
                    day_capped: None,
                }),
                false,
                None,
            )
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        assert_eq!(ctx1.report.discarded, 0);
        assert!(rt.inner.objects.borrow().contains_key(&linear));

        // Strike 2 drops the repeatedly stalling partial.
        rt.inner.vcpu.set(20);
        rt.inner.remaining.set(32);
        let mut ctx2 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        let step2 = ctx2
            .build_with_sizes_and_failures::<LivelockTreeFold>(
                Job {
                    sources: sources.clone(),
                    partials: vec![linear.clone()],
                    final_key: Some(&final_key),
                    folder: folder.clone(),
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &mut state.failed_partials,
                Some(StallState {
                    partial_stalls: &mut state.partial_stalls,
                    tree_forced: &mut state.tree_forced,
                    day_capped: None,
                }),
                false,
                None,
            )
            .unwrap();
        assert!(matches!(step2, Step::Pending));
        assert_eq!(ctx2.report.discarded, 1);
        assert!(!rt.inner.objects.borrow().contains_key(&linear));
        assert!(
            ctx2.report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.ends_with(":dropped=1")),
            "unexpected stop_detail: {:?}",
            ctx2.report.stop_detail
        );

        rt.inner.vcpu.set(0);
        rt.decode_ms.set(0);
        rt.inner.remaining.set(32);
        let mut ctx3 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        let _ = ctx3
            .build_with_sizes::<LivelockTreeFold>(
                Job {
                    sources,
                    partials: Vec::new(),
                    final_key: Some(&final_key),
                    folder,
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
                &BTreeMap::new(),
            )
            .unwrap();
        assert!(rt
            .inner
            .objects
            .borrow()
            .keys()
            .any(|k| k.contains("partial=sub-L0-")));
    }

    #[test]
    fn closed_hour_below_sub_bundle_min_breaks_repeated_vcpu_stall_via_tree_fold() {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        // 30 windows matches a full hour at log_period=120s (< SUB_BUNDLE_MIN=32).
        let sources: Vec<String> = (0..30i64)
            .map(|i| format!("{folder}summary={}-n1.parquet", HOUR + i * 120))
            .collect();
        let names: Vec<&str> = sources[..20].iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&LivelockTreeFold::layout(), names);
        let linear = format!("{folder}partial=c20-n20-h{fp:016x}.parquet");
        let rt = TimedDecodeRt::new((HOUR + HOUR_S + 1200) as u64, 32);
        for key in &sources {
            rt.inner
                .objects
                .borrow_mut()
                .insert(key.clone(), b"w".to_vec());
        }
        rt.inner.objects.borrow_mut().insert(
            linear.clone(),
            LivelockTreeFold { count: 20, gen: 0 }.encode().unwrap(),
        );
        rt.decode_ms.set(VCPU_STOP_MS);
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();

        // Strike 1: preserves the partial while recording the stall.
        rt.inner.vcpu.set(0);
        rt.inner.remaining.set(32);
        let mut ctx1 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        ctx1.present.insert(DAY, BTreeSet::from([HOUR]));
        let step1 = ctx1
            .hour::<LivelockTreeFold>(&mut state, HOUR, None)
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        assert_eq!(ctx1.report.discarded, 0);
        assert!(rt.inner.objects.borrow().contains_key(&linear));

        // Strike 2: drops the stalling linear partial and switches this hour to tree-fold.
        rt.inner.vcpu.set(0);
        rt.inner.remaining.set(32);
        let mut ctx2 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        ctx2.present.insert(DAY, BTreeSet::from([HOUR]));
        let step2 = ctx2
            .hour::<LivelockTreeFold>(&mut state, HOUR, None)
            .unwrap();
        assert!(matches!(step2, Step::Pending));
        assert_eq!(ctx2.report.discarded, 1);
        assert!(!rt.inner.objects.borrow().contains_key(&linear));
        assert!(
            ctx2.report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.ends_with(":dropped=1:tree_forced=1")),
            "unexpected stop_detail: {:?}",
            ctx2.report.stop_detail
        );

        // Fresh passes enter build_tree even though 30 < SUB_BUNDLE_MIN=32 and complete the hour.
        rt.decode_ms.set(0);
        let mut saw_sub = false;
        let mut done = false;
        for _ in 0..8 {
            rt.inner.vcpu.set(0);
            rt.inner.remaining.set(32);
            let mut ctx = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
            ctx.present.insert(DAY, BTreeSet::from([HOUR]));
            let step = ctx
                .hour::<LivelockTreeFold>(&mut state, HOUR, None)
                .unwrap();
            if rt
                .inner
                .objects
                .borrow()
                .keys()
                .any(|k| k.contains("partial=sub-L0-"))
            {
                saw_sub = true;
            }
            if matches!(step, Step::Done) {
                done = true;
                break;
            }
        }
        assert!(
            saw_sub,
            "expected build_tree sub-L0 partial for 30-window hour"
        );
        assert!(done, "expected hour bundle to complete");
        let hour_key = state.hours.get(&HOUR).expect("hour bundle saved");
        assert_eq!(
            rt.inner.objects.borrow().get(hour_key).map(Vec::as_slice),
            Some(b"hour:30".as_slice())
        );
    }

    #[test]
    fn open_hour_repeated_prespent_vcpu_stall_caps_on_second_strike() {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..24i64)
            .map(|i| {
                format!(
                    "{folder}summary={}-{}-r1-n1.parquet",
                    HOUR + i * 60,
                    HOUR + (i + 1) * 60
                )
            })
            .collect();
        let names: Vec<&str> = sources[..12].iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&LivelockTreeFold::layout(), names);
        let linear = format!("{folder}partial=c12-n12-h{fp:016x}.parquet");
        let rt = TimedDecodeRt::new((HOUR + 24 * 60) as u64, 32);
        rt.inner.objects.borrow_mut().insert(
            linear.clone(),
            LivelockTreeFold { count: 12, gen: 0 }.encode().unwrap(),
        );
        let prespent = VCPU_STOP_MS / 2 - 1;
        rt.decode_ms.set(VCPU_STOP_MS - prespent);
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();

        // Strike 1 does not cap a pre-spent worker pass.
        rt.inner.vcpu.set(prespent);
        rt.inner.remaining.set(32);
        let mut ctx1 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + 24 * 60, prespent);
        let step1 = ctx1
            .build_with_sizes::<LivelockTreeFold>(
                Job {
                    sources: sources.clone(),
                    partials: vec![linear.clone()],
                    final_key: None,
                    folder: folder.clone(),
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state: &mut state,
                    covered: 0,
                    settled: HOUR + 24 * 60,
                    cached_partials: true,
                }),
                &BTreeMap::new(),
            )
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        assert!(!state.open_capped.contains_key(&HOUR));

        // Strike 2 caps the repeatedly stalling open-hour partial.
        rt.inner.vcpu.set(prespent);
        rt.inner.remaining.set(32);
        let mut ctx2 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + 24 * 60, prespent);
        let step2 = ctx2
            .build_with_sizes::<LivelockTreeFold>(
                Job {
                    sources,
                    partials: vec![linear.clone()],
                    final_key: None,
                    folder,
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state: &mut state,
                    covered: 0,
                    settled: HOUR + 24 * 60,
                    cached_partials: true,
                }),
                &BTreeMap::new(),
            )
            .unwrap();
        assert!(matches!(step2, Step::Done));
        assert_eq!(state.open_capped.get(&HOUR), Some(&linear));
        assert!(
            ctx2.report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.ends_with(":capped=1")),
            "unexpected stop_detail: {:?}",
            ctx2.report.stop_detail
        );
    }

    #[test]
    fn day_below_sub_bundle_min_breaks_repeated_vcpu_stall_via_tree_fold() {
        let day_folder = format!("{BUNDLES}{}", day_dir(DAY));
        let mut state = State::default();
        let mut sources = Vec::new();
        let count = (super::super::keys::DAY_SUB_BUNDLE_MIN - 1) as i64;
        for i in 0..count {
            let h = DAY + i * HOUR_S;
            let key = format!("{day_folder}hour_bundle={i:02}-c1-n1-h{i:016x}.parquet");
            state.hours.insert(h, key.clone());
            sources.push(key);
        }
        sources.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
        let names: Vec<&str> = sources[..2].iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&LivelockTreeFold::layout(), names);
        let linear = format!("{day_folder}partial=c2-n2-h{fp:016x}.parquet");
        let rt = TimedDecodeRt::new((DAY + DAY_S + 3600) as u64, 32);
        for key in &sources {
            rt.inner
                .objects
                .borrow_mut()
                .insert(key.clone(), b"h".to_vec());
        }
        rt.inner.objects.borrow_mut().insert(
            linear.clone(),
            LivelockTreeFold { count: 2, gen: 0 }.encode().unwrap(),
        );
        rt.decode_ms.set(DAY_VCPU_STOP_MS);
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };

        // Strike 1 keeps the partial intact.
        rt.inner.vcpu.set(0);
        rt.inner.remaining.set(32);
        let mut ctx1 = livelock_ctx(&store, WORKER_CALL_RESERVE, DAY + DAY_S + 3600, 0);
        let step1 = ctx1.day::<LivelockTreeFold>(&mut state, DAY, None).unwrap();
        assert!(matches!(step1, Step::Pending));
        assert_eq!(ctx1.report.discarded, 0);
        assert!(rt.inner.objects.borrow().contains_key(&linear));

        // Strike 2 drops the partial and forces tree-fold.
        rt.inner.vcpu.set(0);
        rt.inner.remaining.set(32);
        let mut ctx2 = livelock_ctx(&store, WORKER_CALL_RESERVE, DAY + DAY_S + 3600, 0);
        let step2 = ctx2.day::<LivelockTreeFold>(&mut state, DAY, None).unwrap();
        assert!(matches!(step2, Step::Pending));
        assert_eq!(ctx2.report.discarded, 1);
        assert!(!rt.inner.objects.borrow().contains_key(&linear));

        // Fresh passes complete the day bundle via build_tree.
        rt.decode_ms.set(0);
        let mut saw_sub = false;
        let mut done = false;
        for _ in 0..8 {
            rt.inner.vcpu.set(0);
            rt.inner.remaining.set(32);
            let mut ctx = livelock_ctx(&store, WORKER_CALL_RESERVE, DAY + DAY_S + 3600, 0);
            let step = ctx.day::<LivelockTreeFold>(&mut state, DAY, None).unwrap();
            if ctx.report.partials > 0
                || rt
                    .inner
                    .objects
                    .borrow()
                    .keys()
                    .any(|k| k.contains("partial=sub-L0-"))
            {
                saw_sub = true;
            }
            if matches!(step, Step::Done) {
                done = true;
                break;
            }
        }
        assert!(saw_sub, "expected build_tree sub-L0 partial for 7-hour day");
        assert!(done, "expected day bundle to complete");
        let day_key = state.days.get(&DAY).expect("day bundle saved");
        assert_eq!(
            rt.inner.objects.borrow().get(day_key).map(Vec::as_slice),
            Some(format!("day:{count}").as_bytes())
        );
    }

    #[test]
    fn build_tree_pairing_does_not_poison_stopped_and_records_stop_detail() {
        let day_folder = format!("{BUNDLES}{}", day_dir(DAY));
        let sources: Vec<String> = (0..8i64)
            .map(|i| format!("{day_folder}hour_bundle={i:02}-c1-n1-h{i:016x}.parquet"))
            .collect();
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let layout = LivelockTreeFold::layout();
        let fp0 = partial_fp(&layout, names[..4].iter().copied());
        let fp1 = partial_fp(&layout, names[4..8].iter().copied());
        let n0 = sub_bundle_key(&day_folder, 0, 0, 4, 4, fp0);
        let n1 = sub_bundle_key(&day_folder, 0, 4, 4, 4, fp1);
        let final_key = day_bundle_key(BUNDLES, DAY, &sources);
        let body0 = LivelockTreeFold { count: 4, gen: 0 }
            .encode_packed_owned(PARTIAL_PART_LIMIT)
            .unwrap()
            .pop()
            .unwrap();
        let body1 = LivelockTreeFold { count: 4, gen: 0 }
            .encode_packed_owned(PARTIAL_PART_LIMIT)
            .unwrap()
            .pop()
            .unwrap();
        let svc = test_service();

        // When pairing bypasses node_stop on a fresh worker turn, report.stopped must stay None.
        let rt_pair = TimedDecodeRt::new((DAY + DAY_S) as u64, 32);
        rt_pair
            .inner
            .objects
            .borrow_mut()
            .insert(n0.clone(), body0.clone());
        rt_pair
            .inner
            .objects
            .borrow_mut()
            .insert(n1.clone(), body1.clone());
        rt_pair.node_stop_on_cdn_get.set(Some(DAY_VCPU_STOP_MS));
        let store_pair = Store {
            runtime: &rt_pair,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_pair = livelock_ctx(&store_pair, 1, DAY + DAY_S, 0);
        let step_pair = ctx_pair
            .build_tree::<LivelockTreeFold>(
                Unit::Day,
                &final_key,
                &day_folder,
                DAY,
                vec![n0.clone(), n1.clone()],
                &BTreeMap::from([
                    (n0.clone(), body0.len() as u64),
                    (n1.clone(), body1.len() as u64),
                ]),
                &BTreeMap::new(),
                None,
                &sources,
                &names,
                &layout,
                None,
                false,
                None,
                None,
                None,
                false,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(step_pair, Step::Pending));
        assert_eq!(ctx_pair.report.stopped, None);

        // When prior_spent stops pairing at PAIRING_VCPU_STOP_MS, stop_detail is populated.
        let rt_stop = TimedDecodeRt::new((DAY + DAY_S) as u64, 32);
        rt_stop
            .inner
            .objects
            .borrow_mut()
            .insert(n0.clone(), body0.clone());
        rt_stop
            .inner
            .objects
            .borrow_mut()
            .insert(n1.clone(), body1.clone());
        rt_stop.node_stop_on_cdn_get.set(Some(PAIRING_VCPU_STOP_MS));
        let store_stop = Store {
            runtime: &rt_stop,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_stop = livelock_ctx(&store_stop, STAGE_CALL_RESERVE, DAY + DAY_S, 0);
        let step_stop = ctx_stop
            .build_tree::<LivelockTreeFold>(
                Unit::Day,
                &final_key,
                &day_folder,
                DAY,
                vec![n0.clone(), n1.clone()],
                &BTreeMap::from([
                    (n0.clone(), body0.len() as u64),
                    (n1.clone(), body1.len() as u64),
                ]),
                &BTreeMap::new(),
                None,
                &sources,
                &names,
                &layout,
                None,
                false,
                None,
                None,
                None,
                false,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(step_stop, Step::Pending));
        assert_eq!(ctx_stop.report.stopped, Some("vcpu"));
        assert!(
            ctx_stop
                .report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.starts_with("day:tree:L1:s0:")),
            "unexpected stop_detail: {:?}",
            ctx_stop.report.stop_detail
        );

        // A 3-part node (head + 2 continuation parts) requires node_calls=3 so pairing does not
        // start with only write_reserve(3) + 2 calls remaining.
        let p1 = super::super::partial_io::packed_part_key(&n1, None, 1);
        let p2 = super::super::partial_io::packed_part_key(&n1, None, 2);
        let rt_parts = TimedDecodeRt::new((DAY + DAY_S) as u64, 1 + 3 + 2);
        rt_parts
            .inner
            .objects
            .borrow_mut()
            .insert(n0.clone(), body0.clone());
        rt_parts
            .inner
            .objects
            .borrow_mut()
            .insert(n1.clone(), body1.clone());
        let store_parts = Store {
            runtime: &rt_parts,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_parts = livelock_ctx(&store_parts, 1, DAY + DAY_S, 0);
        let step_parts = ctx_parts
            .build_tree::<LivelockTreeFold>(
                Unit::Day,
                &final_key,
                &day_folder,
                DAY,
                vec![n0.clone(), n1.clone(), p1.clone(), p2.clone()],
                &BTreeMap::from([
                    (n0.clone(), body0.len() as u64),
                    (n1.clone(), body1.len() as u64),
                    (p1, 16),
                    (p2, 16),
                ]),
                &BTreeMap::new(),
                None,
                &sources,
                &names,
                &layout,
                None,
                false,
                None,
                None,
                None,
                false,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(step_parts, Step::Pending));
        assert_eq!(ctx_parts.report.stopped, Some("call_budget"));
        assert!(
            ctx_parts
                .report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.starts_with("day:tree:L1:s0:")),
            "unexpected stop_detail: {:?}",
            ctx_parts.report.stop_detail
        );

        // Inline STAGE_CALL_RESERVE pass (STAGE_VCPU_RESERVE_MS = 200) with 180ms/node:
        // after node 0, vcpu_seen (380) + fold_ms (180) = 560 >= WRITE_VCPU_STOP_MS (420),
        // so inline pairing yields cleanly before wasting a second node decode.
        let rt_pair_inline = TimedDecodeRt::new((DAY + DAY_S) as u64, 32);
        rt_pair_inline
            .inner
            .objects
            .borrow_mut()
            .insert(n0.clone(), body0.clone());
        rt_pair_inline
            .inner
            .objects
            .borrow_mut()
            .insert(n1.clone(), body1.clone());
        rt_pair_inline.decode_ms.set(180);
        let store_pair_inline = Store {
            runtime: &rt_pair_inline,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_pair_inline =
            livelock_ctx(&store_pair_inline, STAGE_CALL_RESERVE, DAY + DAY_S, 0);
        let step_pair_inline = ctx_pair_inline
            .build_tree::<LivelockTreeFold>(
                Unit::Day,
                &final_key,
                &day_folder,
                DAY,
                vec![n0.clone(), n1.clone()],
                &BTreeMap::from([
                    (n0.clone(), body0.len() as u64),
                    (n1.clone(), body1.len() as u64),
                ]),
                &BTreeMap::new(),
                None,
                &sources,
                &names,
                &layout,
                None,
                false,
                None,
                None,
                None,
                false,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(step_pair_inline, Step::Pending));
        assert_eq!(ctx_pair_inline.report.sources, 1);
        assert!(
            ctx_pair_inline
                .report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.contains(":tree:L")),
            "expected inline pairing yield stop_detail, got {:?}",
            ctx_pair_inline.report.stop_detail
        );
        assert!(
            !rt_pair_inline
                .inner
                .objects
                .borrow()
                .keys()
                .any(|k| k != &n0 && k != &n1 && file_name(k).starts_with("partial=")),
            "inline yield must not write a single-node partial"
        );
    }

    #[test]
    fn open_hour_repeated_heap_stall_caps_on_second_strike() {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..24i64)
            .map(|i| {
                format!(
                    "{folder}summary={}-{}-r1-n1.parquet",
                    HOUR + i * 60,
                    HOUR + (i + 1) * 60
                )
            })
            .collect();
        let names: Vec<&str> = sources[..12].iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&LivelockTreeFold::layout(), names);
        let linear = format!("{folder}partial=c12-n12-h{fp:016x}.parquet");
        let rt = TimedDecodeRt::new((HOUR + 24 * 60) as u64, 32);
        rt.inner.objects.borrow_mut().insert(
            linear.clone(),
            LivelockTreeFold { count: 12, gen: 0 }.encode().unwrap(),
        );
        rt.heap_on_partial.set(Some(HEAP_STOP_MIB));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();

        // Strike 1 records the heap stall without writing open_bundle= or capping yet.
        rt.inner.vcpu.set(0);
        rt.heap_mib.set(Some(HEAP_STOP_MIB));
        rt.inner.remaining.set(32);
        let mut ctx1 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + 24 * 60, 0);
        let step1 = ctx1
            .build_with_sizes::<LivelockTreeFold>(
                Job {
                    sources: sources.clone(),
                    partials: vec![linear.clone()],
                    final_key: None,
                    folder: folder.clone(),
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state: &mut state,
                    covered: 0,
                    settled: HOUR + 24 * 60,
                    cached_partials: true,
                }),
                &BTreeMap::new(),
            )
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        assert_eq!(ctx1.report.stopped, Some("heap"));
        assert_eq!(ctx1.report.bytes_written, 0);
        assert!(!state.open_capped.contains_key(&HOUR));
        assert_eq!(state.partial_stalls.get(&folder).map(|s| s.count), Some(1));

        // Strike 2 caps the repeatedly heap-stalling open-hour partial without writing.
        rt.inner.vcpu.set(0);
        rt.heap_mib.set(Some(HEAP_STOP_MIB));
        rt.inner.remaining.set(32);
        let mut ctx2 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + 24 * 60, 0);
        let step2 = ctx2
            .build_with_sizes::<LivelockTreeFold>(
                Job {
                    sources,
                    partials: vec![linear.clone()],
                    final_key: None,
                    folder: folder.clone(),
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state: &mut state,
                    covered: 0,
                    settled: HOUR + 24 * 60,
                    cached_partials: true,
                }),
                &BTreeMap::new(),
            )
            .unwrap();
        assert!(matches!(step2, Step::Done));
        assert_eq!(ctx2.report.bytes_written, 0);
        assert_eq!(state.open_capped.get(&HOUR), Some(&linear));
        assert!(!state.partial_stalls.contains_key(&folder));
        assert!(
            ctx2.report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.ends_with(":capped=1")),
            "unexpected stop_detail: {:?}",
            ctx2.report.stop_detail
        );
    }

    #[test]
    fn closed_hour_repeated_heap_stall_drops_and_enters_tree_fold() {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..30i64)
            .map(|i| format!("{folder}summary={}-n1.parquet", HOUR + i * 120))
            .collect();
        let names: Vec<&str> = sources[..20].iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&LivelockTreeFold::layout(), names);
        let linear = format!("{folder}partial=c20-n20-h{fp:016x}.parquet");
        let rt = TimedDecodeRt::new((HOUR + HOUR_S + 1200) as u64, 32);
        for key in &sources {
            rt.inner
                .objects
                .borrow_mut()
                .insert(key.clone(), b"w".to_vec());
        }
        rt.inner.objects.borrow_mut().insert(
            linear.clone(),
            LivelockTreeFold { count: 20, gen: 0 }.encode().unwrap(),
        );
        rt.heap_on_partial.set(Some(HEAP_STOP_MIB));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();

        // Strike 1 preserves the partial while recording the heap stall.
        rt.inner.vcpu.set(0);
        rt.heap_mib.set(Some(HEAP_STOP_MIB));
        rt.inner.remaining.set(32);
        let mut ctx1 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        ctx1.present.insert(DAY, BTreeSet::from([HOUR]));
        let step1 = ctx1
            .hour::<LivelockTreeFold>(&mut state, HOUR, None)
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        assert_eq!(ctx1.report.stopped, Some("heap"));
        assert_eq!(ctx1.report.discarded, 0);
        assert!(rt.inner.objects.borrow().contains_key(&linear));

        // Strike 2 drops the partial and forces tree-fold for this closed hour.
        rt.inner.vcpu.set(0);
        rt.heap_mib.set(Some(HEAP_STOP_MIB));
        rt.inner.remaining.set(32);
        let mut ctx2 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        ctx2.present.insert(DAY, BTreeSet::from([HOUR]));
        let step2 = ctx2
            .hour::<LivelockTreeFold>(&mut state, HOUR, None)
            .unwrap();
        assert!(matches!(step2, Step::Pending));
        assert_eq!(ctx2.report.discarded, 1);
        assert!(!rt.inner.objects.borrow().contains_key(&linear));
        assert!(
            ctx2.report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.ends_with(":dropped=1:tree_forced=1")),
            "unexpected stop_detail: {:?}",
            ctx2.report.stop_detail
        );

        rt.heap_on_partial.set(None);
        rt.heap_mib.set(Some(32));
        let mut saw_sub = false;
        let mut done = false;
        for _ in 0..8 {
            rt.inner.vcpu.set(0);
            rt.inner.remaining.set(32);
            let mut ctx = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
            ctx.present.insert(DAY, BTreeSet::from([HOUR]));
            let step = ctx
                .hour::<LivelockTreeFold>(&mut state, HOUR, None)
                .unwrap();
            if rt
                .inner
                .objects
                .borrow()
                .keys()
                .any(|k| k.contains("partial=sub-L0-"))
            {
                saw_sub = true;
            }
            if matches!(step, Step::Done) {
                done = true;
                break;
            }
        }
        assert!(
            saw_sub,
            "expected build_tree sub-L0 partial after heap drop"
        );
        assert!(done, "expected hour bundle to complete");
    }

    #[test]
    fn closed_hour_complete_partial_prespent_vcpu_defer_is_not_dropped() {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..super::super::keys::SUB_BUNDLE_MIN as i64)
            .map(|i| format!("{folder}summary={}-n1.parquet", HOUR + i * 60))
            .collect();
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&LivelockTreeFold::layout(), names);
        let linear = format!(
            "{folder}partial=c{}-n{}-h{fp:016x}.parquet",
            sources.len(),
            sources.len()
        );
        let rt = TimedDecodeRt::new((HOUR + HOUR_S + 1200) as u64, 32);
        for key in &sources {
            rt.inner
                .objects
                .borrow_mut()
                .insert(key.clone(), b"w".to_vec());
        }
        rt.inner.objects.borrow_mut().insert(
            linear.clone(),
            LivelockTreeFold {
                count: sources.len(),
                gen: 0,
            }
            .encode()
            .unwrap(),
        );
        rt.decode_ms.set(93);
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();

        for prespent in [170u64, 230u64] {
            rt.inner.vcpu.set(prespent);
            rt.inner.remaining.set(32);
            let mut ctx = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, prespent);
            ctx.present.insert(DAY, BTreeSet::from([HOUR]));
            let step = ctx
                .hour::<LivelockTreeFold>(&mut state, HOUR, None)
                .unwrap();
            assert!(matches!(step, Step::Pending));
            assert_eq!(ctx.report.stopped, Some("vcpu"));
            assert_eq!(ctx.report.discarded, 0);
            assert!(rt.inner.objects.borrow().contains_key(&linear));
            assert!(state.partial_stalls.is_empty());
        }

        rt.inner.vcpu.set(60);
        rt.inner.remaining.set(32);
        let mut ctx_finish = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 60);
        ctx_finish.present.insert(DAY, BTreeSet::from([HOUR]));
        let step_finish = ctx_finish
            .hour::<LivelockTreeFold>(&mut state, HOUR, None)
            .unwrap();
        assert!(matches!(step_finish, Step::Done));
        assert!(state.hours.contains_key(&HOUR));
    }

    #[test]
    fn build_tree_seeded_linear_partial_heap_stall_drops_on_second_strike() {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..8i64)
            .map(|i| format!("{folder}summary={}-n1.parquet", HOUR + i * 60))
            .collect();
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let layout = LivelockTreeFold::layout();
        let fp0 = partial_fp(&layout, names[..4].iter().copied());
        let fp1 = partial_fp(&layout, names[4..8].iter().copied());
        let linear = format!("{folder}partial=c4-n4-h{fp0:016x}.parquet");
        let n1 = sub_bundle_key(&folder, 0, 4, 4, 4, fp1);
        let final_key = hour_bundle_key(BUNDLES, HOUR, &sources);
        let body0 = LivelockTreeFold { count: 4, gen: 0 }
            .encode_packed_owned(PARTIAL_PART_LIMIT)
            .unwrap()
            .pop()
            .unwrap();
        let body1 = LivelockTreeFold { count: 4, gen: 0 }
            .encode_packed_owned(PARTIAL_PART_LIMIT)
            .unwrap()
            .pop()
            .unwrap();
        let rt = TimedDecodeRt::new((HOUR + HOUR_S + 1200) as u64, 32);
        rt.inner.objects.borrow_mut().insert(linear.clone(), body0);
        rt.inner
            .objects
            .borrow_mut()
            .insert(n1.clone(), body1.clone());
        rt.heap_on_partial.set(Some(HEAP_STOP_MIB));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut partial_stalls = BTreeMap::new();
        let sizes = BTreeMap::from([
            (
                linear.clone(),
                rt.inner.objects.borrow()[&linear].len() as u64,
            ),
            (n1.clone(), body1.len() as u64),
        ]);

        // Strike 1 preserves the seeded linear partial and reports tree_partial stop_detail.
        rt.heap_mib.set(Some(32));
        rt.inner.remaining.set(32);
        let mut ctx1 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        let step1 = ctx1
            .build_tree::<LivelockTreeFold>(
                Unit::Hour,
                &final_key,
                &folder,
                HOUR,
                vec![linear.clone(), n1.clone()],
                &sizes,
                &BTreeMap::new(),
                None,
                &sources,
                &names,
                &layout,
                None,
                false,
                None,
                Some(&mut partial_stalls),
                None,
                false,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        assert_eq!(ctx1.report.stopped, Some("heap"));
        assert_eq!(ctx1.report.discarded, 0);
        assert!(rt.inner.objects.borrow().contains_key(&linear));
        assert!(
            ctx1.report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.starts_with("hour:tree_partial:L1:s0:")),
            "unexpected stop_detail: {:?}",
            ctx1.report.stop_detail
        );

        // Strike 2 drops the seeded linear partial so the next pass rebuilds smaller sub-L0 nodes.
        rt.heap_mib.set(Some(32));
        rt.inner.remaining.set(32);
        let mut ctx2 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        let step2 = ctx2
            .build_tree::<LivelockTreeFold>(
                Unit::Hour,
                &final_key,
                &folder,
                HOUR,
                vec![linear.clone(), n1],
                &sizes,
                &BTreeMap::new(),
                None,
                &sources,
                &names,
                &layout,
                None,
                false,
                None,
                Some(&mut partial_stalls),
                None,
                false,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(step2, Step::Pending));
        assert_eq!(ctx2.report.discarded, 1);
        assert!(!rt.inner.objects.borrow().contains_key(&linear));
        assert!(partial_stalls.is_empty());
        assert!(
            ctx2.report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.ends_with(":dropped=1")),
            "unexpected stop_detail: {:?}",
            ctx2.report.stop_detail
        );
    }

    #[test]
    fn read_partial_heap_stop_with_inventory_only_prior_work_records_detail_and_drops_on_strike_two(
    ) {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..12i64)
            .map(|i| format!("{folder}summary={}-n1.parquet", HOUR + i * 60))
            .collect();
        let names: Vec<&str> = sources[..6].iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&LivelockTreeFold::layout(), names);
        let linear = format!("{folder}partial=c6-n6-h{fp:016x}.parquet");
        let rt = TimedDecodeRt::new((HOUR + HOUR_S + 1200) as u64, 32);
        for key in &sources {
            rt.inner
                .objects
                .borrow_mut()
                .insert(key.clone(), b"w".to_vec());
        }
        let body = LivelockTreeFold { count: 6, gen: 0 }.encode().unwrap();
        let body_len = body.len() as u64;
        rt.inner.objects.borrow_mut().insert(linear.clone(), body);
        rt.heap_on_partial.set(Some(HEAP_STOP_MIB));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();

        // Strike 1: inventory_blocks-only prior work records stop_detail and keeps the partial.
        rt.heap_mib.set(Some(32));
        rt.inner.remaining.set(32);
        let mut ctx1 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        ctx1.report.inventory_blocks = 1;
        let step1 = ctx1
            .build_with_sizes_and_failures::<LivelockTreeFold>(
                Job {
                    sources: sources.clone(),
                    partials: vec![linear.clone()],
                    final_key: Some("processed/summary_bundle/request/h.parquet"),
                    folder: folder.clone(),
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
                &BTreeMap::from([(linear.clone(), body_len)]),
                &BTreeMap::new(),
                &mut state.failed_partials,
                Some(StallState {
                    partial_stalls: &mut state.partial_stalls,
                    tree_forced: &mut state.tree_forced,
                    day_capped: None,
                }),
                false,
                None,
            )
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        assert_eq!(ctx1.report.stopped, Some("heap"));
        assert_eq!(ctx1.report.discarded, 0);
        assert!(rt.inner.objects.borrow().contains_key(&linear));
        assert!(
            ctx1.report.stop_detail.as_deref().is_some_and(|d| {
                d.starts_with("hour:read_partial:resumed=6/12:")
                    && d.contains(&format!(":bytes={body_len}:"))
                    && d.contains(":prior=1:")
                    && d.contains(":heap=88:mem=")
            }),
            "unexpected stop_detail: {:?}",
            ctx1.report.stop_detail
        );
        assert_eq!(state.partial_stalls.get(&folder).map(|s| s.count), Some(1));

        // Strike 2: drops the stuck partial and forces tree-fold so no rows are lost.
        rt.heap_mib.set(Some(32));
        rt.inner.remaining.set(32);
        let mut ctx2 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        ctx2.report.inventory_blocks = 1;
        let step2 = ctx2
            .build_with_sizes_and_failures::<LivelockTreeFold>(
                Job {
                    sources: sources.clone(),
                    partials: vec![linear.clone()],
                    final_key: Some("processed/summary_bundle/request/h.parquet"),
                    folder: folder.clone(),
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
                &BTreeMap::from([(linear.clone(), body_len)]),
                &BTreeMap::new(),
                &mut state.failed_partials,
                Some(StallState {
                    partial_stalls: &mut state.partial_stalls,
                    tree_forced: &mut state.tree_forced,
                    day_capped: None,
                }),
                false,
                None,
            )
            .unwrap();
        assert!(matches!(step2, Step::Pending));
        assert_eq!(ctx2.report.discarded, 1);
        assert!(!rt.inner.objects.borrow().contains_key(&linear));
        assert_eq!(state.tree_forced.get(&folder), Some(&HOUR));
        assert!(
            ctx2.report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.ends_with(":dropped=1:tree_forced=1")),
            "unexpected stop_detail: {:?}",
            ctx2.report.stop_detail
        );

        // Next pass rebuilds cleanly via tree-fold without losing sources.
        rt.heap_on_partial.set(None);
        rt.heap_mib.set(Some(32));
        rt.inner.remaining.set(32);
        let mut ctx3 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        ctx3.present.insert(DAY, BTreeSet::from([HOUR]));
        let step3 = ctx3
            .hour::<LivelockTreeFold>(&mut state, HOUR, None)
            .unwrap();
        assert!(matches!(step3, Step::Done));
        assert!(state.hours.contains_key(&HOUR));
    }

    #[test]
    fn read_partial_heap_stop_open_hour_with_inventory_only_prior_work_caps_on_strike_two() {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..24i64)
            .map(|i| {
                format!(
                    "{folder}summary={}-{}-r1-n1.parquet",
                    HOUR + i * 60,
                    HOUR + (i + 1) * 60
                )
            })
            .collect();
        let names: Vec<&str> = sources[..12].iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&LivelockTreeFold::layout(), names);
        let linear = format!("{folder}partial=c12-n12-h{fp:016x}.parquet");
        let rt = TimedDecodeRt::new((HOUR + 24 * 60) as u64, 32);
        rt.inner.objects.borrow_mut().insert(
            linear.clone(),
            LivelockTreeFold { count: 12, gen: 0 }.encode().unwrap(),
        );
        rt.heap_on_partial.set(Some(HEAP_STOP_MIB));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();

        rt.heap_mib.set(Some(32));
        rt.inner.remaining.set(32);
        let mut ctx1 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + 24 * 60, 0);
        ctx1.report.inventory_blocks = 1;
        let step1 = ctx1
            .build_with_sizes::<LivelockTreeFold>(
                Job {
                    sources: sources.clone(),
                    partials: vec![linear.clone()],
                    final_key: None,
                    folder: folder.clone(),
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state: &mut state,
                    covered: 0,
                    settled: HOUR + 24 * 60,
                    cached_partials: true,
                }),
                &BTreeMap::new(),
            )
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        assert_eq!(ctx1.report.stopped, Some("heap"));
        assert!(!state.open_capped.contains_key(&HOUR));
        assert!(
            ctx1.report.stop_detail.as_deref().is_some_and(|d| {
                d.starts_with("open_hour:read_partial:resumed=12/24:")
                    && d.contains(":heap=88:mem=")
            }),
            "unexpected stop_detail: {:?}",
            ctx1.report.stop_detail
        );

        rt.heap_mib.set(Some(32));
        rt.inner.remaining.set(32);
        let mut ctx2 = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + 24 * 60, 0);
        ctx2.report.inventory_blocks = 1;
        let step2 = ctx2
            .build_with_sizes::<LivelockTreeFold>(
                Job {
                    sources,
                    partials: vec![linear.clone()],
                    final_key: None,
                    folder: folder.clone(),
                    start: HOUR,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state: &mut state,
                    covered: 0,
                    settled: HOUR + 24 * 60,
                    cached_partials: true,
                }),
                &BTreeMap::new(),
            )
            .unwrap();
        assert!(matches!(step2, Step::Done));
        assert_eq!(state.open_capped.get(&HOUR), Some(&linear));
        assert!(
            ctx2.report
                .stop_detail
                .as_deref()
                .is_some_and(|d| d.ends_with(":capped=1")),
            "unexpected stop_detail: {:?}",
            ctx2.report.stop_detail
        );
    }

    #[test]
    fn read_partial_heap_stop_with_real_prior_work_does_not_drop() {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..12i64)
            .map(|i| format!("{folder}summary={}-n1.parquet", HOUR + i * 60))
            .collect();
        let names: Vec<&str> = sources[..6].iter().map(|k| file_name(k)).collect();
        let fp = partial_fp(&LivelockTreeFold::layout(), names);
        let linear = format!("{folder}partial=c6-n6-h{fp:016x}.parquet");
        let rt = TimedDecodeRt::new((HOUR + HOUR_S + 1200) as u64, 32);
        rt.inner.objects.borrow_mut().insert(
            linear.clone(),
            LivelockTreeFold { count: 6, gen: 0 }.encode().unwrap(),
        );
        rt.heap_on_partial.set(Some(HEAP_STOP_MIB));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();

        for _ in 0..2 {
            rt.heap_mib.set(Some(32));
            rt.inner.remaining.set(32);
            let mut ctx = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
            ctx.report.bytes_written = 100;
            let step = ctx
                .build_with_sizes_and_failures::<LivelockTreeFold>(
                    Job {
                        sources: sources.clone(),
                        partials: vec![linear.clone()],
                        final_key: Some("processed/summary_bundle/request/h.parquet"),
                        folder: folder.clone(),
                        start: HOUR,
                        unit: Unit::Hour,
                        coverage: None,
                    },
                    None,
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                    &mut state.failed_partials,
                    Some(StallState {
                        partial_stalls: &mut state.partial_stalls,
                        tree_forced: &mut state.tree_forced,
                        day_capped: None,
                    }),
                    false,
                    None,
                )
                .unwrap();
            assert!(matches!(step, Step::Pending));
            assert_eq!(ctx.report.stopped, Some("heap"));
            assert_eq!(ctx.report.discarded, 0);
            assert!(state.partial_stalls.is_empty());
            assert!(rt.inner.objects.borrow().contains_key(&linear));
            assert!(
                ctx.report.stop_detail.as_deref().is_some_and(|d| {
                    d.starts_with("hour:read_partial:resumed=6/12:")
                        && d.contains(":prior=1:")
                        && d.contains(":heap=88:mem=")
                }),
                "unexpected stop_detail: {:?}",
                ctx.report.stop_detail
            );
        }
    }

    #[test]
    fn build_tree_pre_check_memory_stop_sets_stopped_and_stop_detail() {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..8i64)
            .map(|i| format!("{folder}summary={}-n1.parquet", HOUR + i * 60))
            .collect();
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let layout = LivelockTreeFold::layout();
        let fp0 = partial_fp(&layout, names[..4].iter().copied());
        let fp1 = partial_fp(&layout, names[4..8].iter().copied());
        let n0 = sub_bundle_key(&folder, 0, 0, 4, 4, fp0);
        let n1 = sub_bundle_key(&folder, 0, 4, 4, 4, fp1);
        let final_key = hour_bundle_key(BUNDLES, HOUR, &sources);
        let rt = TimedDecodeRt::new((HOUR + HOUR_S + 1200) as u64, 32);
        rt.heap_mib.set(Some(HEAP_STOP_MIB));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
        let step = ctx
            .build_tree::<LivelockTreeFold>(
                Unit::Hour,
                &final_key,
                &folder,
                HOUR,
                vec![n0, n1],
                &BTreeMap::new(),
                &BTreeMap::new(),
                None,
                &sources,
                &names,
                &layout,
                None,
                false,
                None,
                None,
                None,
                false,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(ctx.report.stopped, Some("heap"));
        assert!(
            ctx.report.stop_detail.as_deref().is_some_and(|d| {
                d.starts_with("hour:tree_pre:L1:s0:") && d.contains(":heap=88:mem=")
            }),
            "unexpected stop_detail: {:?}",
            ctx.report.stop_detail
        );
    }

    #[test]
    fn open_hour_loop_heap_stop_sets_stop_detail() {
        struct OpenLoopRt(TimedDecodeRt);
        impl SetupStores for OpenLoopRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.0.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.0.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.0.state_linked()
            }
        }
        impl Runtime for OpenLoopRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.0.config(k)
            }
            fn secret(&self, k: &str) -> Result<Option<String>, String> {
                self.0.secret(k)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.0.random()
            }
            fn now(&self) -> u64 {
                self.0.now()
            }
            fn checks(&self, r: bool) -> Result<serde_json::Value, String> {
                self.0.checks(r)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                self.0.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.0.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.0.compute_service_version()
            }
            fn vcpu_ms(&self) -> u64 {
                self.0.vcpu_ms()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.0.heap_mib()
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.0.admin_remaining_calls()
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                Ok(self
                    .0
                    .inner
                    .kv
                    .borrow()
                    .get(key)
                    .map(|(g, value)| crate::admin::Record {
                        value: value.clone(),
                        generation: g.to_string(),
                    }))
            }
            fn admin_cas(
                &self,
                key: &str,
                _: Option<&str>,
                value: &serde_json::Value,
            ) -> Result<bool, String> {
                self.0
                    .inner
                    .kv
                    .borrow_mut()
                    .insert(key.to_owned(), (2, value.clone()));
                Ok(true)
            }
            fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
                self.0.admin_fos(req)
            }
        }

        let now = HOUR + 1200;
        let rt = OpenLoopRt(TimedDecodeRt::new(now as u64, 32));
        rt.0.heap_mib.set(Some(HEAP_STOP_MIB));
        let svc = test_service();
        let dt = time::OffsetDateTime::from_unix_timestamp(HOUR + 600).unwrap();
        let raw_key = format!(
            "{}year={:04}/month={:02}/day={:02}/hour={:02}/minute={:02}/a.gz",
            raw_prefix(&svc),
            dt.year(),
            u8::from(dt.month()),
            dt.day(),
            dt.hour(),
            dt.minute(),
        );
        rt.0.inner.kv.borrow_mut().insert(
            WATERMARK_KEY.into(),
            (1, serde_json::json!({ "key": raw_key, "run_id": "r1" })),
        );
        rt.0.inner.kv.borrow_mut().insert(
            STATE_KEY.into(),
            (
                1,
                serde_json::to_value(State {
                    next_hour: Some(HOUR),
                    revisited_at: now,
                    healed: now,
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut watermark = None;
        let report = run::<_, LivelockTreeFold>(
            &store,
            "ck",
            WORKER_CALL_RESERVE,
            None,
            false,
            &mut watermark,
            Spec {
                dataset: TABLE,
                windows: WINDOWS.to_string(),
                bundles: BUNDLES.to_string(),
                marker: "summary=",
                state_key: STATE_KEY,
                catalog: false,
                caller: "test",
                pass: DatasetPass {
                    idle_out: None,
                    led_out: None,
                    open_checks: None,
                    open_partials: None,
                    day_partials: None,
                    closed_present: None,
                    sibling_pending: false,
                },
            },
        )
        .unwrap();
        assert_eq!(report.stopped, Some("heap"));
        assert!(report.more_pending);
        assert!(
            report.stop_detail.as_deref().is_some_and(|d| {
                d.starts_with(&format!("open_loop:pre:h{HOUR}:")) && d.contains(":heap=88:mem=")
            }),
            "unexpected stop_detail: {:?}",
            report.stop_detail
        );
    }

    #[test]
    fn day_tree_partial_l5_heap_stall_caps_on_second_strike_and_uncaps_on_change() {
        let day_folder = format!("{BUNDLES}{}", day_dir(DAY));
        let sources: Vec<String> = (0..24i64)
            .map(|h| {
                let hour = DAY + h * HOUR_S;
                let w = format!("{WINDOWS}{}summary={hour}-n1.parquet", hour_dir(hour));
                hour_bundle_key(BUNDLES, hour, &[w])
            })
            .collect();
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let layout = LivelockTreeFold::layout();
        let make_node = |level: u8, start: usize, count: usize| {
            let fp = partial_fp(&layout, names[start..start + count].iter().copied());
            let key = sub_bundle_key(&day_folder, level, start, count, count as u64, fp);
            let body = LivelockTreeFold { count, gen: 0 }
                .encode_packed_owned(PARTIAL_PART_LIMIT)
                .unwrap()
                .pop()
                .unwrap();
            (key, body)
        };
        let mut nodes = Vec::new();
        for i in 0..24 {
            nodes.push(make_node(0, i, 1));
        }
        for i in 0..12 {
            nodes.push(make_node(1, i * 2, 2));
        }
        for i in 0..6 {
            nodes.push(make_node(2, i * 4, 4));
        }
        for i in 0..3 {
            nodes.push(make_node(3, i * 8, 8));
        }
        nodes.push(make_node(4, 0, 16));
        nodes.push(make_node(4, 16, 8));

        let rt = TimedDecodeRt::new((DAY + DAY_S + 1200) as u64, 32);
        for h in &sources {
            rt.inner
                .objects
                .borrow_mut()
                .insert(h.clone(), b"h".to_vec());
        }
        for (k, b) in &nodes {
            rt.inner.objects.borrow_mut().insert(k.clone(), b.clone());
        }
        rt.heap_on_partial.set(Some(90));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();
        for (i, k) in sources.iter().enumerate() {
            state.hours.insert(DAY + i as i64 * HOUR_S, k.clone());
        }
        let expected_key = day_bundle_key(BUNDLES, DAY, &sources);
        let expected_cap = day_cap_key(&expected_key, &layout);
        let mut day_partials: BTreeMap<i64, Vec<CachedPartial>> = BTreeMap::from([(
            DAY,
            nodes
                .iter()
                .map(|(k, b)| CachedPartial::new(k.clone(), b.len() as u64))
                .collect(),
        )]);

        // Strike 1: persists partial_stalls for the L4 head node and keeps all partials.
        rt.heap_mib.set(Some(32));
        rt.inner.remaining.set(32);
        let mut ctx1 = livelock_ctx(&store, WORKER_CALL_RESERVE, DAY + DAY_S + 1200, 0);
        let step1 = ctx1
            .day::<LivelockTreeFold>(&mut state, DAY, Some(&mut day_partials))
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        assert_eq!(ctx1.report.stopped, Some("heap"));
        assert!(ctx1.report.more_pending);
        assert_eq!(ctx1.report.deleted, 0);
        assert_eq!(ctx1.report.days, 0);
        assert!(state.days.is_empty());
        assert!(state.day_capped.is_empty());
        assert_eq!(
            state.partial_stalls.get(&day_folder).map(|s| s.count),
            Some(1)
        );
        assert!(
            ctx1.report.stop_detail.as_deref().is_some_and(|d| {
                d.starts_with("day:tree_partial:L5:s0:folded=1:")
                    && d.contains(":prior=0:heap=90:mem=")
            }),
            "unexpected strike1 stop_detail: {:?}",
            ctx1.report.stop_detail
        );

        // Strike 2: deletes stale partial= objects, records day_capped, leaves state.days empty,
        // and preserves every hour_bundle= file.
        rt.heap_mib.set(Some(32));
        rt.inner.remaining.set(32);
        let mut ctx2 = livelock_ctx(&store, WORKER_CALL_RESERVE, DAY + DAY_S + 1200, 0);
        let step2 = ctx2
            .day::<LivelockTreeFold>(&mut state, DAY, Some(&mut day_partials))
            .unwrap();
        assert!(matches!(step2, Step::Done));
        assert_eq!(ctx2.report.stopped, Some("heap"));
        assert!(!ctx2.report.more_pending);
        assert_eq!(ctx2.report.days, 0);
        assert_eq!(ctx2.report.deleted, nodes.len() as u64);
        assert!(state.days.is_empty());
        assert!(state.partial_stalls.is_empty());
        assert_eq!(state.day_capped.get(&DAY), Some(&expected_cap));
        assert!(!day_partials.contains_key(&DAY));
        assert!(
            ctx2.report.stop_detail.as_deref().is_some_and(|d| {
                d.starts_with("day:tree_partial:L5:s0:folded=1:") && d.ends_with(":capped=1")
            }),
            "unexpected strike2 stop_detail: {:?}",
            ctx2.report.stop_detail
        );
        for (k, _) in &nodes {
            assert!(!rt.inner.objects.borrow().contains_key(k));
        }
        for h in &sources {
            assert!(rt.inner.objects.borrow().contains_key(h));
        }

        // Run 3: capped day skips cleanly with zero backend calls even when retried.
        rt.heap_mib.set(Some(32));
        rt.inner.remaining.set(32);
        let mut ctx3 = livelock_ctx(&store, WORKER_CALL_RESERVE, DAY + DAY_S + 1200, 0);
        let step3 = ctx3
            .day::<LivelockTreeFold>(&mut state, DAY, Some(&mut day_partials))
            .unwrap();
        assert!(matches!(step3, Step::Done));
        assert_eq!(rt.inner.remaining.get(), 32);
        assert_eq!(ctx3.report.bytes_written, 0);
        assert_eq!(ctx3.report.deleted, 0);

        // Changing the layout hash un-caps the day.
        let different_cap = day_cap_key(&expected_key, "other-layout");
        assert_ne!(different_cap, expected_cap);
        state.day_capped.insert(DAY, different_cap);
        rt.heap_on_partial.set(None);
        rt.heap_mib.set(Some(32));
        rt.inner.remaining.set(32);
        let mut ctx4 = livelock_ctx(&store, WORKER_CALL_RESERVE, DAY + DAY_S + 1200, 0);
        let step4 = ctx4
            .day::<LivelockTreeFold>(&mut state, DAY, Some(&mut day_partials))
            .unwrap();
        assert!(matches!(step4, Step::Pending));
        assert!(rt.inner.remaining.get() < 32);
    }

    #[test]
    fn day_tree_partial_l5_delete_error_does_not_cap_prematurely() {
        struct FailDeleteRt {
            inner: TimedDecodeRt,
        }
        impl SetupStores for FailDeleteRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.inner.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.inner.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.inner.state_linked()
            }
        }
        impl Runtime for FailDeleteRt {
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
            fn checks(&self, r: bool) -> Result<serde_json::Value, String> {
                self.inner.checks(r)
            }
            fn versions(&self) -> Result<serde_json::Value, String> {
                self.inner.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.inner.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.inner.compute_service_version()
            }
            fn vcpu_ms(&self) -> u64 {
                self.inner.vcpu_ms()
            }
            fn heap_mib(&self) -> Option<u32> {
                self.inner.heap_mib()
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
                if req.method == "POST" && req.query == "delete" {
                    return Err("delete_timeout".into());
                }
                self.inner.admin_fos(req)
            }
            fn admin_fos_etag(
                &self,
                req: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                self.inner.admin_fos_etag(req)
            }
            fn admin_cdn_get(
                &self,
                cdn: &str,
                key: &str,
                prefix: &str,
                limit: usize,
                timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                self.inner.admin_cdn_get(cdn, key, prefix, limit, timeout)
            }
        }

        let day_folder = format!("{BUNDLES}{}", day_dir(DAY));
        let sources: Vec<String> = (0..8i64)
            .map(|h| {
                let hour = DAY + h * HOUR_S;
                let w = format!("{WINDOWS}{}summary={hour}-n1.parquet", hour_dir(hour));
                hour_bundle_key(BUNDLES, hour, &[w])
            })
            .collect();
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let layout = LivelockTreeFold::layout();
        let fp0 = partial_fp(&layout, names[..4].iter().copied());
        let fp1 = partial_fp(&layout, names[4..8].iter().copied());
        let n0 = sub_bundle_key(&day_folder, 0, 0, 4, 4, fp0);
        let n1 = sub_bundle_key(&day_folder, 0, 4, 4, 4, fp1);
        let body = LivelockTreeFold { count: 4, gen: 0 }
            .encode_packed_owned(PARTIAL_PART_LIMIT)
            .unwrap()
            .pop()
            .unwrap();
        let rt = FailDeleteRt {
            inner: TimedDecodeRt::new((DAY + DAY_S + 1200) as u64, 32),
        };
        rt.inner
            .inner
            .objects
            .borrow_mut()
            .insert(n0.clone(), body.clone());
        rt.inner.inner.objects.borrow_mut().insert(n1.clone(), body);
        rt.inner.heap_on_partial.set(Some(90));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State::default();
        state.partial_stalls.insert(
            day_folder.clone(),
            PartialStall {
                key: n0.clone(),
                count: 1,
                at: DAY + DAY_S,
            },
        );
        for (i, k) in sources.iter().enumerate() {
            state.hours.insert(DAY + i as i64 * HOUR_S, k.clone());
        }
        let mut ctx = livelock_ctx(&store, WORKER_CALL_RESERVE, DAY + DAY_S + 1200, 0);
        let step = ctx.day::<LivelockTreeFold>(&mut state, DAY, None).unwrap();
        assert!(matches!(step, Step::Pending));
        assert!(ctx.report.more_pending);
        assert!(state.day_capped.is_empty());
        assert_eq!(
            state.partial_stalls.get(&day_folder).map(|s| s.count),
            Some(2)
        );
        assert!(rt.inner.inner.objects.borrow().contains_key(&n0));
        assert!(rt.inner.inner.objects.borrow().contains_key(&n1));
    }

    #[test]
    fn hour_tree_partial_sub_node_heap_stall_is_not_capped() {
        let folder = format!("{WINDOWS}{}", hour_dir(HOUR));
        let sources: Vec<String> = (0..8i64)
            .map(|i| format!("{folder}summary={}-n1.parquet", HOUR + i * 60))
            .collect();
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let layout = LivelockTreeFold::layout();
        let fp0 = partial_fp(&layout, names[..4].iter().copied());
        let fp1 = partial_fp(&layout, names[4..8].iter().copied());
        let n0 = sub_bundle_key(&folder, 0, 0, 4, 4, fp0);
        let n1 = sub_bundle_key(&folder, 0, 4, 4, 4, fp1);
        let final_key = hour_bundle_key(BUNDLES, HOUR, &sources);
        let body = LivelockTreeFold { count: 4, gen: 0 }
            .encode_packed_owned(PARTIAL_PART_LIMIT)
            .unwrap()
            .pop()
            .unwrap();
        let rt = TimedDecodeRt::new((HOUR + HOUR_S + 1200) as u64, 32);
        rt.inner
            .objects
            .borrow_mut()
            .insert(n0.clone(), body.clone());
        rt.inner.objects.borrow_mut().insert(n1.clone(), body);
        rt.heap_on_partial.set(Some(90));
        let svc = test_service();
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut partial_stalls = BTreeMap::new();
        let mut day_capped = BTreeMap::new();
        for _ in 0..2 {
            rt.heap_mib.set(Some(32));
            rt.inner.remaining.set(32);
            let mut ctx = livelock_ctx(&store, WORKER_CALL_RESERVE, HOUR + HOUR_S + 1200, 0);
            let step = ctx
                .build_tree::<LivelockTreeFold>(
                    Unit::Hour,
                    &final_key,
                    &folder,
                    HOUR,
                    vec![n0.clone(), n1.clone()],
                    &BTreeMap::new(),
                    &BTreeMap::new(),
                    None,
                    &sources,
                    &names,
                    &layout,
                    None,
                    false,
                    None,
                    Some(&mut partial_stalls),
                    Some(&mut day_capped),
                    false,
                    None,
                    None,
                )
                .unwrap();
            assert!(matches!(step, Step::Pending));
            assert!(ctx.report.more_pending);
        }
        assert!(day_capped.is_empty());
        assert!(rt.inner.objects.borrow().contains_key(&n0));
        assert!(rt.inner.objects.borrow().contains_key(&n1));
    }

    struct OptionARt {
        inner: GateRt,
        cdn_gets: RefCell<Vec<String>>,
        linear_high_water: Cell<Option<u64>>,
        drop_remaining_to_on_get: Cell<Option<(usize, u32)>>,
        now_s: u64,
    }

    impl OptionARt {
        fn new(now_s: u64, remaining: u32) -> Self {
            Self {
                inner: GateRt::new(remaining),
                cdn_gets: RefCell::new(Vec::new()),
                linear_high_water: Cell::new(None),
                drop_remaining_to_on_get: Cell::new(None),
                now_s,
            }
        }
    }

    impl SetupStores for OptionARt {
        fn config_present(&self, k: &str) -> Result<bool, String> {
            self.inner.config_present(k)
        }
        fn secret_present(&self, k: &str) -> Result<bool, String> {
            self.inner.secret_present(k)
        }
        fn state_linked(&self) -> Result<bool, String> {
            self.inner.state_linked()
        }
    }

    impl Runtime for OptionARt {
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
            self.now_s
        }
        fn checks(&self, live: bool) -> Result<serde_json::Value, String> {
            self.inner.checks(live)
        }
        fn versions(&self) -> Result<serde_json::Value, String> {
            self.inner.versions()
        }
        fn compute_service_id(&self) -> Option<String> {
            None
        }
        fn compute_service_version(&self) -> Option<String> {
            None
        }
        fn vcpu_ms(&self) -> u64 {
            self.inner.vcpu_ms()
        }
        fn heap_mib(&self) -> Option<u32> {
            Some(32)
        }
        fn linear_memory_high_water_bytes(&self) -> Option<u64> {
            self.linear_high_water.get()
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
            self.inner.admin_get(key)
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
        fn admin_cdn_get(
            &self,
            bucket: &str,
            key: &str,
            range: &str,
            limit: usize,
            timeout: std::time::Duration,
        ) -> Result<FosResponse, String> {
            let trimmed = key.trim_start_matches('/').to_owned();
            self.cdn_gets.borrow_mut().push(trimmed);
            let get_idx = self.cdn_gets.borrow().len();
            let resp = self
                .inner
                .admin_cdn_get(bucket, key, range, limit, timeout)?;
            if let Some((target_idx, new_rem)) = self.drop_remaining_to_on_get.get() {
                if get_idx == target_idx {
                    self.inner.remaining.set(new_rem);
                }
            }
            Ok(resp)
        }
    }

    fn opt_a_win_key(folder: &str, start: i64, end: i64, tag: &str) -> String {
        format!("{folder}summary={start}-{end}-{tag}-n1.parquet")
    }

    fn opt_a_one_shot(objects: &BTreeMap<String, Vec<u8>>, keys: &[String], hour: i64) -> Vec<u8> {
        let mut sorted = keys.to_vec();
        sorted.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
        let mut acc = Acc::fresh(Unit::Hour);
        for key in &sorted {
            acc.fold_source(objects[key].clone()).unwrap();
            acc.prune_state();
        }
        acc.finish(hour, Unit::Hour).unwrap()
    }

    #[test]
    fn option_a_retained_quarters_preserve_shield_proof_and_skip_raw_gets_on_hour_close() {
        let svc = test_service();
        let hour = 1_800_000_000i64;
        let folder = format!("{WINDOWS}{}", hour_dir(hour));
        let catalog = Head {
            version: VERSION,
            generation: 5,
            ..Default::default()
        };
        let rt = OptionARt::new((hour + HOUR_S + 600) as u64, 256);
        let mut windows = Vec::new();
        // 4 quarters x 4 windows each, with shield pairs across every quarter boundary plus
        // intra-quarter pairs (9 pairs total).
        type Leg<'a> = (bool, &'a str, &'a str, i64);
        for q in 0..4i64 {
            let q_base = q * 900;
            let specs: [(i64, Vec<Leg<'_>>); 4] = match q {
                0 => [
                    (q_base, vec![(true, "CHI", "q0_in", 100_000)]),
                    (
                        q_base + 60,
                        vec![
                            (false, "IAD", "q0_in", 70_000),
                            (false, "IAD", "q0_in2", 65_000),
                        ],
                    ),
                    (q_base + 120, vec![(true, "CHI", "q0_in2", 100_000)]),
                    (q_base + 840, vec![(true, "DFW", "q0_q1", 110_000)]),
                ],
                1 => [
                    (q_base, vec![(false, "EWR", "q0_q1", 80_000)]),
                    (q_base + 60, vec![(true, "CHI", "q1_in", 105_000)]),
                    (q_base + 120, vec![(false, "IAD", "q1_in", 75_000)]),
                    (q_base + 840, vec![(true, "SJC", "q1_q2", 115_000)]),
                ],
                2 => [
                    (q_base, vec![(false, "LAX", "q1_q2", 85_000)]),
                    (q_base + 60, vec![(true, "CHI", "q2_in", 102_000)]),
                    (q_base + 120, vec![(false, "IAD", "q2_in", 72_000)]),
                    (q_base + 840, vec![(true, "ORD", "q2_q3", 120_000)]),
                ],
                _ => [
                    (q_base, vec![(false, "BOS", "q2_q3", 90_000)]),
                    (q_base + 60, vec![(true, "CHI", "q3_in", 108_000)]),
                    (
                        q_base + 120,
                        vec![
                            (false, "IAD", "q3_in", 78_000),
                            (true, "CHI", "q3_in2", 101_000),
                        ],
                    ),
                    (q_base + 180, vec![(false, "IAD", "q3_in2", 71_000)]),
                ],
            };
            for (i, (off, legs)) in specs.into_iter().enumerate() {
                let body = super::super::tests::shield_window(off, &legs, false);
                let key = opt_a_win_key(&folder, hour + off, hour + off + 60, &format!("w{q}_{i}"));
                rt.inner.objects.borrow_mut().insert(key.clone(), body);
                windows.push(key);
            }
        }
        windows.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
        let cap_names: Vec<&str> = windows[..3].iter().map(|k| file_name(k)).collect();
        let cap_fp = partial_fp(&Acc::layout(), cap_names);
        let cap_linear = format!("{folder}partial=c3-n3-h{cap_fp:016x}.parquet");
        rt.inner.objects.borrow_mut().insert(
            cap_linear.clone(),
            vec![0u8; OPEN_SUB_SWITCH_PARTIAL_BYTES as usize],
        );

        let expected = opt_a_one_shot(&rt.inner.objects.borrow(), &windows, hour);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State {
            open_inventories: BTreeMap::from([(
                hour,
                completed_inventory(windows.iter().cloned().collect(), false),
            )]),
            ..Default::default()
        };
        let mut open_partials = BTreeMap::from([(
            hour,
            vec![CachedPartial::new(
                cap_linear.clone(),
                OPEN_SUB_SWITCH_PARTIAL_BYTES,
            )],
        )]);
        for q in 0..4 {
            rt.inner.remaining.set(256);
            let mut ctx = make_ctx(&store, 1, catalog.clone());
            let step = ctx
                .open_hour_with_check::<Acc>(
                    &mut state,
                    hour,
                    hour + HOUR_S,
                    None,
                    Some(&mut open_partials),
                )
                .unwrap();
            assert!(matches!(step, Step::Pending));
            assert!(
                ctx.publication
                    .as_ref()
                    .is_some_and(|p| p.file.key.contains(&format!("sub_bundle={:02}-", 8))),
                "quarter {q} publication: {:?}",
                ctx.publication.as_ref().map(|p| &p.file.key)
            );
        }
        let retained_keys: Vec<String> = rt
            .inner
            .objects
            .borrow()
            .keys()
            .filter(|k| k.contains("partial=sub-L0-"))
            .cloned()
            .collect();
        assert_eq!(retained_keys.len(), 4, "{retained_keys:?}");
        for expected_prefix in [
            "partial=sub-L0-s0-c4-",
            "partial=sub-L0-s4-c4-",
            "partial=sub-L0-s8-c4-",
            "partial=sub-L0-s12-c4-",
        ] {
            assert!(
                retained_keys.iter().any(|k| k.contains(expected_prefix)),
                "missing {expected_prefix} in {retained_keys:?}"
            );
            assert!(
                open_partials[&hour]
                    .iter()
                    .any(|e| e.key.contains(expected_prefix)),
                "open_partials missing {expected_prefix}: {:?}",
                open_partials[&hour]
            );
        }

        // Closing the hour reuses all 4 retained sub-L0 nodes with zero raw window GETs.
        rt.cdn_gets.borrow_mut().clear();
        rt.inner.remaining.set(256);
        let day = hour.div_euclid(DAY_S) * DAY_S;
        state.inventory = Some(completed_inventory(windows.iter().cloned().collect(), true));
        let mut ctx_close = make_ctx(&store, 1, catalog);
        ctx_close.present.insert(day, BTreeSet::from([hour]));
        let step_close = ctx_close
            .hour::<Acc>(&mut state, hour, Some(&mut open_partials))
            .unwrap();
        assert!(matches!(step_close, Step::Pending));
        let pub_hour = ctx_close.publication.expect("hour_bundle publication");
        let raw_gets: Vec<String> = rt
            .cdn_gets
            .borrow()
            .iter()
            .filter(|k| k.contains("/summary="))
            .cloned()
            .collect();
        assert!(
            raw_gets.is_empty(),
            "unexpected raw window GETs: {raw_gets:?}"
        );
        let actual = rt.inner.objects.borrow()[&pub_hour.file.key].clone();
        assert_eq!(
            actual, expected,
            "hour_bundle bytes must match one-shot fold"
        );
        let mut decoded = super::super::merge::Acc::new(Unit::Day);
        decoded.fold(actual, 1).unwrap();
        let routes = &decoded.groups[super::super::merge::group_index("shield_routes").unwrap()];
        assert_eq!(routes["route"].total, 9.0);
        assert!(routes.contains_key(super::super::SHIELD_ROUTE_PROOF));
        assert!(
            !rt.inner
                .objects
                .borrow()
                .keys()
                .any(|k| k.contains("partial=sub-L0-") || k == &cap_linear),
            "retained sub-L0 and capped linear partial must be deleted on hour completion"
        );
    }

    #[test]
    fn option_a_non_contiguous_straddler_skips_retention_and_build_tree_stops_before_next_node() {
        let svc = test_service();
        let hour = 1_800_000_000i64;
        let folder = format!("{WINDOWS}{}", hour_dir(hour));
        let catalog = Head {
            version: VERSION,
            generation: 5,
            ..Default::default()
        };
        let rt = OptionARt::new((hour + HOUR_S + 600) as u64, 256);
        let mut windows = Vec::new();
        // Q0 has 4 in-quarter windows plus a straddler [840, 960) sorting BEFORE [870, 900).
        let q0_specs = [
            (0, 60, "q0_0"),
            (60, 120, "q0_1"),
            (120, 180, "q0_2"),
            (840, 960, "straddler"),
            (870, 900, "q0_3"),
        ];
        for (a, b, tag) in q0_specs {
            let key = opt_a_win_key(&folder, hour + a, hour + b, tag);
            rt.inner
                .objects
                .borrow_mut()
                .insert(key.clone(), super::super::tests::window(a, false));
            windows.push(key);
        }
        for q in 1..4i64 {
            for i in 0..4i64 {
                let a = q * 900 + i * 60;
                let key = opt_a_win_key(&folder, hour + a, hour + a + 60, &format!("q{q}_{i}"));
                rt.inner
                    .objects
                    .borrow_mut()
                    .insert(key.clone(), super::super::tests::window(a, false));
                windows.push(key);
            }
        }
        windows.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
        let cap_names: Vec<&str> = windows[..3].iter().map(|k| file_name(k)).collect();
        let cap_fp = partial_fp(&Acc::layout(), cap_names);
        let cap_linear = format!("{folder}partial=c3-n3-h{cap_fp:016x}.parquet");
        rt.inner.objects.borrow_mut().insert(
            cap_linear.clone(),
            vec![0u8; OPEN_SUB_SWITCH_PARTIAL_BYTES as usize],
        );

        let expected = opt_a_one_shot(&rt.inner.objects.borrow(), &windows, hour);
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State {
            open_inventories: BTreeMap::from([(
                hour,
                completed_inventory(windows.iter().cloned().collect(), false),
            )]),
            ..Default::default()
        };
        let mut open_partials = BTreeMap::from([(
            hour,
            vec![CachedPartial::new(
                cap_linear.clone(),
                OPEN_SUB_SWITCH_PARTIAL_BYTES,
            )],
        )]);
        for _ in 0..4 {
            rt.inner.remaining.set(256);
            let mut ctx = make_ctx(&store, 1, catalog.clone());
            let step = ctx
                .open_hour_with_check::<Acc>(
                    &mut state,
                    hour,
                    hour + HOUR_S,
                    None,
                    Some(&mut open_partials),
                )
                .unwrap();
            assert!(matches!(step, Step::Pending));
        }
        let retained_keys: Vec<String> = rt
            .inner
            .objects
            .borrow()
            .keys()
            .filter(|k| k.contains("partial=sub-L0-"))
            .cloned()
            .collect();
        assert!(
            !retained_keys
                .iter()
                .any(|k| k.contains("partial=sub-L0-s0-")),
            "non-contiguous Q0 must skip retention: {retained_keys:?}"
        );
        for expected_prefix in [
            "partial=sub-L0-s5-c4-",
            "partial=sub-L0-s9-c4-",
            "partial=sub-L0-s13-c4-",
        ] {
            assert!(
                retained_keys.iter().any(|k| k.contains(expected_prefix)),
                "missing {expected_prefix} in {retained_keys:?}"
            );
        }

        // Closing the hour folds Q0 + straddler (indices 0..5), stops before s5, and skips all
        // raw GETs for Q1..Q3 (indices 5..17).
        rt.inner.objects.borrow_mut().remove(&cap_linear);
        rt.cdn_gets.borrow_mut().clear();
        rt.inner.remaining.set(256);
        let day = hour.div_euclid(DAY_S) * DAY_S;
        state.inventory = Some(completed_inventory(windows.iter().cloned().collect(), true));
        let mut ctx_close = make_ctx(&store, 1, catalog);
        ctx_close.present.insert(day, BTreeSet::from([hour]));
        let step_close = ctx_close
            .hour::<Acc>(&mut state, hour, Some(&mut open_partials))
            .unwrap();
        assert!(matches!(step_close, Step::Pending));
        let pub_hour = ctx_close.publication.unwrap_or_else(|| {
            panic!(
                "hour_bundle publication missing; report={:?}",
                ctx_close.report
            )
        });
        let raw_gets: BTreeSet<String> = rt
            .cdn_gets
            .borrow()
            .iter()
            .filter(|k| k.contains("/summary="))
            .cloned()
            .collect();
        let expected_raw: BTreeSet<String> = windows[..5].iter().cloned().collect();
        assert_eq!(raw_gets, expected_raw);
        assert_eq!(rt.inner.objects.borrow()[&pub_hour.file.key], expected);
    }

    #[test]
    fn option_a_late_window_in_q0_invalidates_fp_and_deletes_stale_retained_nodes() {
        let svc = test_service();
        let hour = 1_800_000_000i64;
        let folder = format!("{WINDOWS}{}", hour_dir(hour));
        let catalog = Head {
            version: VERSION,
            generation: 5,
            ..Default::default()
        };
        let rt = OptionARt::new((hour + HOUR_S + 600) as u64, 256);
        let mut windows = Vec::new();
        for q in 0..4i64 {
            for i in 0..4i64 {
                let a = q * 900 + i * 60;
                let key = opt_a_win_key(&folder, hour + a, hour + a + 60, &format!("q{q}_{i}"));
                rt.inner
                    .objects
                    .borrow_mut()
                    .insert(key.clone(), super::super::tests::window(a, false));
                windows.push(key);
            }
        }
        windows.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
        let cap_names: Vec<&str> = windows[..3].iter().map(|k| file_name(k)).collect();
        let cap_fp = partial_fp(&Acc::layout(), cap_names);
        let cap_linear = format!("{folder}partial=c3-n3-h{cap_fp:016x}.parquet");
        rt.inner.objects.borrow_mut().insert(
            cap_linear.clone(),
            vec![0u8; OPEN_SUB_SWITCH_PARTIAL_BYTES as usize],
        );
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State {
            open_inventories: BTreeMap::from([(
                hour,
                completed_inventory(windows.iter().cloned().collect(), false),
            )]),
            ..Default::default()
        };
        let mut open_partials = BTreeMap::from([(
            hour,
            vec![CachedPartial::new(
                cap_linear,
                OPEN_SUB_SWITCH_PARTIAL_BYTES,
            )],
        )]);
        for _ in 0..4 {
            rt.inner.remaining.set(256);
            let mut ctx = make_ctx(&store, 1, catalog.clone());
            let _ = ctx
                .open_hour_with_check::<Acc>(
                    &mut state,
                    hour,
                    hour + HOUR_S,
                    None,
                    Some(&mut open_partials),
                )
                .unwrap();
        }
        assert_eq!(
            rt.inner
                .objects
                .borrow()
                .keys()
                .filter(|k| k.contains("partial=sub-L0-"))
                .count(),
            4
        );

        // Late window inside Q0 shifts indices and invalidates retained sub-L0 fingerprints.
        let late = opt_a_win_key(&folder, hour + 30, hour + 90, "late");
        rt.inner
            .objects
            .borrow_mut()
            .insert(late.clone(), super::super::tests::window(30, false));
        windows.push(late);
        windows.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
        let expected = opt_a_one_shot(&rt.inner.objects.borrow(), &windows, hour);

        let day = hour.div_euclid(DAY_S) * DAY_S;
        state.inventory = Some(completed_inventory(windows.iter().cloned().collect(), true));
        // 17 windows > MAX_SOURCES (16) and invalidated sub-L0 nodes fall back to linear fold:
        // pass 1 folds 16 windows and deletes all 4 stale sub-L0 nodes; pass 2 finishes hour_bundle=.
        let mut pub_hour = None;
        for turn in 0..2 {
            rt.inner.remaining.set(256);
            let mut ctx_close = make_ctx(&store, 1, catalog.clone());
            ctx_close.present.insert(day, BTreeSet::from([hour]));
            let step_close = ctx_close
                .hour::<Acc>(&mut state, hour, Some(&mut open_partials))
                .unwrap();
            assert!(matches!(step_close, Step::Pending), "turn {turn}");
            assert!(
                !rt.inner
                    .objects
                    .borrow()
                    .keys()
                    .any(|k| k.contains("partial=sub-L0-")),
                "stale retained sub-L0 nodes must be deleted on turn {turn}"
            );
            if let Some(p) = ctx_close.publication {
                pub_hour = Some(p);
                break;
            }
        }
        let pub_hour = pub_hour.expect("hour_bundle publication");
        assert_eq!(rt.inner.objects.borrow()[&pub_hour.file.key], expected);
    }

    #[test]
    fn open_hour_linear_write_preserves_retained_sub_and_continuation_parts() {
        let svc = test_service();
        let hour = 1_800_000_000i64;
        let folder = format!("{WINDOWS}{}", hour_dir(hour));
        let catalog = Head {
            version: VERSION,
            generation: 5,
            ..Default::default()
        };
        let rt = OptionARt::new((hour + HOUR_S) as u64, 256);
        let windows: Vec<String> = (0..6i64)
            .map(|i| {
                let key = opt_a_win_key(
                    &folder,
                    hour + i * 60,
                    hour + (i + 1) * 60,
                    &format!("w{i}"),
                );
                rt.inner
                    .objects
                    .borrow_mut()
                    .insert(key.clone(), b"w".to_vec());
                key
            })
            .collect();
        let old_fp = partial_fp(
            &SmallSubFold::layout(),
            windows[..2].iter().map(|k| file_name(k)),
        );
        let old_linear = format!("{folder}partial=c2-n2-h{old_fp:016x}.parquet");
        let sub_fp = partial_fp(
            &SmallSubFold::layout(),
            windows[..3].iter().map(|k| file_name(k)),
        );
        let sub_head = sub_bundle_key(&folder, 0, 0, 3, 3, sub_fp);
        let sub_part = packed_part_key(&sub_head, Some(0xabcd_ef01_2345_6789), 1);
        let mut old_acc = SmallSubFold::fresh(Unit::Hour);
        old_acc.fold_source(b"w".to_vec()).unwrap();
        old_acc.fold_source(b"w".to_vec()).unwrap();
        rt.inner
            .objects
            .borrow_mut()
            .insert(old_linear.clone(), old_acc.encode().unwrap());
        rt.inner
            .objects
            .borrow_mut()
            .insert(sub_head.clone(), b"retained-head".to_vec());
        rt.inner
            .objects
            .borrow_mut()
            .insert(sub_part.clone(), b"retained-part".to_vec());

        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state = State {
            open_inventories: BTreeMap::from([(
                hour,
                completed_inventory(windows.into_iter().collect(), false),
            )]),
            ..Default::default()
        };
        let mut open_partials = BTreeMap::from([(
            hour,
            vec![
                CachedPartial::new(old_linear.clone(), 16),
                CachedPartial::new(sub_head.clone(), 13),
                CachedPartial::new(sub_part.clone(), 13),
            ],
        )]);
        let mut ctx = make_ctx(&store, 1, catalog);
        let step = ctx
            .open_hour_with_check::<SmallSubFold>(
                &mut state,
                hour,
                hour + HOUR_S,
                None,
                Some(&mut open_partials),
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert!(!rt.inner.objects.borrow().contains_key(&old_linear));
        assert!(rt.inner.objects.borrow().contains_key(&sub_head));
        assert!(rt.inner.objects.borrow().contains_key(&sub_part));
        let cached_keys: BTreeSet<String> =
            open_partials[&hour].iter().map(|e| e.key.clone()).collect();
        assert!(cached_keys.contains(&sub_head), "{cached_keys:?}");
        assert!(cached_keys.contains(&sub_part), "{cached_keys:?}");
        assert!(
            cached_keys.iter().any(|k| k.contains("partial=c6-")),
            "{cached_keys:?}"
        );
    }

    #[test]
    fn option_a_encode_defers_to_owned_on_combined_stops_and_build_tree_checks_room_before_encode()
    {
        thread_local! {
            static REF_ENCODES: Cell<u32> = const { Cell::new(0) };
            static OWNED_ENCODES: Cell<u32> = const { Cell::new(0) };
        }
        struct CountingRetainFold(usize);
        impl Fold for CountingRetainFold {
            fn fresh(_: Unit) -> Self {
                Self(0)
            }
            fn supports_tree_fold() -> bool {
                true
            }
            fn fold_source(&mut self, _: Vec<u8>) -> Result<(), String> {
                self.0 += 1;
                Ok(())
            }
            fn absorb_packed(&mut self, objects: Vec<Vec<u8>>) -> Result<(), String> {
                let other = Self::decode_packed(objects, Unit::Hour)?;
                self.0 += other.0;
                Ok(())
            }
            fn prune_state(&mut self) {}
            fn encode(&self) -> Result<Vec<u8>, String> {
                let mut raw = PARTIAL_MAGIC.to_vec();
                raw.extend_from_slice(&(self.0 as u64).to_le_bytes());
                Ok(raw)
            }
            fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
                let body = raw
                    .strip_prefix(PARTIAL_MAGIC.as_slice())
                    .ok_or("partial_unreadable")?;
                let bytes: [u8; 8] = body.try_into().map_err(|_| "partial_unreadable")?;
                Ok(Self(u64::from_le_bytes(bytes) as usize))
            }
            fn encode_packed_ref(&self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
                REF_ENCODES.with(|c| c.set(c.get() + 1));
                super::super::partial_io::pack_partial_owned(self.encode()?, limit)
            }
            fn encode_packed_owned(self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
                OWNED_ENCODES.with(|c| c.set(c.get() + 1));
                super::super::partial_io::pack_partial_owned(self.encode()?, limit)
            }
            fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
                Ok(format!("done:{}", self.0).into_bytes())
            }
            fn layout() -> String {
                "counting-retain".into()
            }
        }

        let svc = test_service();
        let hour = 1_800_000_000i64;
        let folder = format!("{WINDOWS}{}", hour_dir(hour));
        let catalog = Head {
            version: VERSION,
            generation: 5,
            ..Default::default()
        };
        let setup_quarter = |rt: &OptionARt| -> (Vec<String>, String) {
            let ws: Vec<String> = (0..3i64)
                .map(|i| {
                    let key = opt_a_win_key(
                        &folder,
                        hour + i * 60,
                        hour + (i + 1) * 60,
                        &format!("c{i}"),
                    );
                    rt.inner
                        .objects
                        .borrow_mut()
                        .insert(key.clone(), b"w".to_vec());
                    key
                })
                .collect();
            let cap_fp = partial_fp(
                &CountingRetainFold::layout(),
                ws[..3].iter().map(|k| file_name(k)),
            );
            let cap = format!("{folder}partial=c3-n3-h{cap_fp:016x}.parquet");
            rt.inner.objects.borrow_mut().insert(
                cap.clone(),
                vec![0u8; OPEN_SUB_SWITCH_PARTIAL_BYTES as usize],
            );
            (ws, cap)
        };

        // Case A: open_combined_write_stop() chooses encode_packed_owned and defers sub_bundle=.
        REF_ENCODES.with(|c| c.set(0));
        OWNED_ENCODES.with(|c| c.set(0));
        let rt_vcpu = OptionARt::new((hour + HOUR_S) as u64, 64);
        let (ws, cap) = setup_quarter(&rt_vcpu);
        rt_vcpu.inner.vcpu.set(OPEN_COMBINED_WRITE_VCPU_STOP_MS);
        let store_vcpu = Store {
            runtime: &rt_vcpu,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state_vcpu = State {
            open_inventories: BTreeMap::from([(
                hour,
                completed_inventory(ws.iter().cloned().collect(), false),
            )]),
            open_capped: BTreeMap::from([(hour, cap.clone())]),
            ..Default::default()
        };
        let mut open_partials_vcpu = BTreeMap::from([(
            hour,
            vec![CachedPartial::new(cap, OPEN_SUB_SWITCH_PARTIAL_BYTES)],
        )]);
        let mut ctx_vcpu = make_ctx(&store_vcpu, 1, catalog.clone());
        let step_vcpu = ctx_vcpu
            .open_hour_with_check::<CountingRetainFold>(
                &mut state_vcpu,
                hour,
                hour + QUARTER_S,
                None,
                Some(&mut open_partials_vcpu),
            )
            .unwrap();
        assert!(matches!(step_vcpu, Step::Pending));
        assert!(ctx_vcpu.publication.is_none());
        assert_eq!(OWNED_ENCODES.with(Cell::get), 1);
        assert_eq!(REF_ENCODES.with(Cell::get), 0);
        assert!(open_partials_vcpu[&hour]
            .iter()
            .any(|e| e.key.contains("partial=sub-L0-s0-c3-")));

        // Next turn finishes sub_bundle= by reading retained sub-L0 with zero raw window GETs.
        rt_vcpu.inner.vcpu.set(0);
        rt_vcpu.inner.remaining.set(64);
        rt_vcpu.cdn_gets.borrow_mut().clear();
        let mut ctx_vcpu2 = make_ctx(&store_vcpu, 1, catalog.clone());
        let step_vcpu2 = ctx_vcpu2
            .open_hour_with_check::<CountingRetainFold>(
                &mut state_vcpu,
                hour,
                hour + QUARTER_S,
                None,
                Some(&mut open_partials_vcpu),
            )
            .unwrap();
        assert!(matches!(step_vcpu2, Step::Pending));
        assert!(ctx_vcpu2
            .publication
            .as_ref()
            .is_some_and(|p| p.file.key.contains("sub_bundle=08-00-")));
        assert!(!rt_vcpu
            .cdn_gets
            .borrow()
            .iter()
            .any(|k| k.contains("/summary=")));
        assert_eq!(OWNED_ENCODES.with(Cell::get), 1);
        assert_eq!(REF_ENCODES.with(Cell::get), 0);

        // Case B: final_memory_stop() chooses encode_packed_owned and defers sub_bundle=.
        REF_ENCODES.with(|c| c.set(0));
        OWNED_ENCODES.with(|c| c.set(0));
        let rt_mem = OptionARt::new((hour + HOUR_S) as u64, 64);
        let (ws_mem, cap_mem) = setup_quarter(&rt_mem);
        rt_mem
            .linear_high_water
            .set(Some(FINAL_LINEAR_MEMORY_STOP_BYTES));
        let store_mem = Store {
            runtime: &rt_mem,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut state_mem = State {
            open_inventories: BTreeMap::from([(
                hour,
                completed_inventory(ws_mem.into_iter().collect(), false),
            )]),
            open_capped: BTreeMap::from([(hour, cap_mem.clone())]),
            ..Default::default()
        };
        let mut open_partials_mem = BTreeMap::from([(
            hour,
            vec![CachedPartial::new(cap_mem, OPEN_SUB_SWITCH_PARTIAL_BYTES)],
        )]);
        let mut ctx_mem = make_ctx(&store_mem, 1, catalog);
        let step_mem = ctx_mem
            .open_hour_with_check::<CountingRetainFold>(
                &mut state_mem,
                hour,
                hour + QUARTER_S,
                None,
                Some(&mut open_partials_mem),
            )
            .unwrap();
        assert!(matches!(step_mem, Step::Pending));
        assert!(ctx_mem.publication.is_none());
        assert_eq!(OWNED_ENCODES.with(Cell::get), 1);
        assert_eq!(REF_ENCODES.with(Cell::get), 0);
        assert!(open_partials_mem[&hour]
            .iter()
            .any(|e| e.key.contains("partial=sub-L0-s0-c3-")));

        // Case C: build_tree checks room(1) before encode_packed_owned to avoid wasted compression.
        REF_ENCODES.with(|c| c.set(0));
        OWNED_ENCODES.with(|c| c.set(0));
        let rt_budget = OptionARt::new((hour + HOUR_S) as u64, 16);
        let tree_ws: Vec<String> = (0..32i64)
            .map(|i| {
                let key = opt_a_win_key(
                    &folder,
                    hour + i * 60,
                    hour + (i + 1) * 60,
                    &format!("t{i:02}"),
                );
                rt_budget
                    .inner
                    .objects
                    .borrow_mut()
                    .insert(key.clone(), b"w".to_vec());
                key
            })
            .collect();
        let tree_names: Vec<&str> = tree_ws.iter().map(|k| file_name(k)).collect();
        let tree_final = hour_bundle_key(BUNDLES, hour, &tree_ws);
        rt_budget.drop_remaining_to_on_get.set(Some((1, 1)));
        let store_budget = Store {
            runtime: &rt_budget,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx_budget = make_ctx(&store_budget, 1, Head::default());
        let step_budget = ctx_budget
            .build_tree::<CountingRetainFold>(
                Unit::Hour,
                &tree_final,
                &folder,
                hour,
                Vec::new(),
                &BTreeMap::new(),
                &BTreeMap::new(),
                None,
                &tree_ws,
                &tree_names,
                &CountingRetainFold::layout(),
                None,
                false,
                None,
                None,
                None,
                false,
                None,
                None,
            )
            .unwrap();
        assert!(matches!(step_budget, Step::Pending));
        assert_eq!(ctx_budget.report.stopped, Some("call_budget"));
        assert_eq!(OWNED_ENCODES.with(Cell::get), 0);
        assert_eq!(REF_ENCODES.with(Cell::get), 0);
        assert!(!rt_budget
            .inner
            .objects
            .borrow()
            .keys()
            .any(|k| k.contains("partial=sub-L0-")));
    }

    #[test]
    fn build_tree_tree_finish_livelock() {
        let hour_folder = format!("{BUNDLES}{}", hour_dir(DAY));
        let sources: Vec<String> = (0..8i64)
            .map(|i| format!("{hour_folder}minute_bundle={i:02}-c1-n1-h{i:016x}.parquet"))
            .collect();
        let names: Vec<&str> = sources.iter().map(|k| file_name(k)).collect();
        let layout = LivelockTreeFold::layout();
        let fp0 = partial_fp(&layout, names.iter().copied());
        // A single L7 partial covering all 8 sources.
        let n0 = sub_bundle_key(&hour_folder, 0, 0, 8, 8, fp0);
        let final_key = hour_bundle_key(BUNDLES, DAY, &sources);
        let body0 = LivelockTreeFold { count: 8, gen: 0 }
            .encode_packed_owned(PARTIAL_PART_LIMIT)
            .unwrap()
            .pop()
            .unwrap();
        let svc = test_service();

        // 1. Standalone worker run (reserve < STAGE_CALL_RESERVE) with inventory_blocks > 0
        let rt = TimedDecodeRt::new((DAY + DAY_S) as u64, 32);
        rt.inner
            .objects
            .borrow_mut()
            .insert(n0.clone(), body0.clone());
        // Set decode time so high that we bypass TREE_FINISH_VCPU_STOP_MS (250) but under the hard stop
        rt.decode_ms.set(500);

        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };

        let mut ctx = livelock_ctx(&store, 1, DAY + DAY_S, 0); // reserve 1 < 11
        ctx.report.inventory_blocks = 1; // Prior work!

        let step = ctx
            .build_tree::<LivelockTreeFold>(
                Unit::Hour,
                &final_key,
                &hour_folder,
                DAY,
                vec![n0.clone()],
                &BTreeMap::from([(n0.clone(), body0.len() as u64)]),
                &BTreeMap::new(),
                None,
                &sources,
                &names,
                &layout,
                None,
                false,
                None,
                None,
                None,
                false,
                None,
                None,
            )
            .unwrap();

        // Should NOT be pending (livelock). Should proceed and write, returning Done.
        assert!(
            !matches!(step, Step::Pending),
            "Livelock reproduced: tree_finish deferred on fresh worker with inventory blocks"
        );

        // 2. Inline run (reserve >= STAGE_CALL_RESERVE) with NO inventory blocks
        let mut ctx_inline = livelock_ctx(&store, STAGE_CALL_RESERVE, DAY + DAY_S, 0);
        let step_inline = ctx_inline
            .build_tree::<LivelockTreeFold>(
                Unit::Hour,
                &final_key,
                &hour_folder,
                DAY,
                vec![n0.clone()],
                &BTreeMap::from([(n0.clone(), body0.len() as u64)]),
                &BTreeMap::new(),
                None,
                &sources,
                &names,
                &layout,
                None,
                false,
                None,
                None,
                None,
                false,
                None,
                None,
            )
            .unwrap();
        // Inline passes SHOULD defer because they are chained and shouldn't bust vCPU.
        assert!(matches!(step_inline, Step::Pending));
    }
}
