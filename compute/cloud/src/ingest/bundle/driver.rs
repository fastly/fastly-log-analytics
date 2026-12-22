use super::{
    keys::{
        bundle_prefix, day_bundle_key, day_dir, file_name, hour_bundle_key, name_rows,
        open_bundle_key, parse_name, parse_sub_name, partial_fp, sub_bundle_key, NameKind, SubName,
        Unit, CLOSE_SLACK_S, CMCD_STATE_KEY, CMCD_TABLE, DAY_S, DAY_VCPU_STOP_MS,
        DAY_WRITE_VCPU_STOP_MS, FINAL_FOLD_VCPU_STOP_MS, FINAL_LINEAR_MEMORY_STOP_BYTES,
        FINAL_WRITE_VCPU_STOP_MS, HEAL_INTERVAL_S, HEAP_STOP_MIB, HOUR_S, LINEAR_MEMORY_STOP_BYTES,
        LOOKBACK_DAYS, MAX_SOURCES, MERGE_VCPU_STOP_MS, NODE_VCPU_STOP_MS, OPEN_BATCH_SOURCES,
        OPEN_BUNDLE_MIN, RETIRE_GRACE_S, REVISIT_INTERVAL_S, REVISIT_S, RUM_STATE_KEY, RUM_TABLE,
        STAGE_CALL_RESERVE, STAGE_VCPU_RESERVE_MS, STATE_KEY, SUB_BUNDLE_MIN, SUB_CHUNK, TABLE,
        TREE_FINISH_VCPU_STOP_MS, TREE_FOLD_SWITCH_PARTIAL_BYTES, VCPU_STOP_MS, WALL_STOP,
        WORKER_CALL_RESERVE, WRITE_VCPU_STOP_MS,
    },
    merge::{Acc, Fold},
    partial_io::{packed_parts, part_key, unreadable, PARTIAL_MAGIC, PARTIAL_PART_LIMIT},
};
use crate::ingest::{
    cmcd_summary, hour_dir, raw_key_minute, raw_prefix, rum_summary, scope,
    storage::{Object, Store, CDN_READ_LIMIT},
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
    pub backend_calls: u32,
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenCheck {
    pub marker: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_settle_at: Option<i64>,
}

struct OpenCheckCtx<'a> {
    dataset: &'static str,
    checks: &'a mut BTreeMap<i64, OpenCheck>,
    marker: Option<String>,
    rum_watermark_loaded: bool,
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

fn next_open_settle_at(sorted_windows: &[&str], open_covered: usize) -> Option<i64> {
    if sorted_windows.len().saturating_sub(open_covered) < OPEN_BUNDLE_MIN {
        return None;
    }
    let end_idx = open_covered + OPEN_BUNDLE_MIN - 1;
    let mut max_end = i64::MIN;
    for key in &sorted_windows[..=end_idx] {
        let (_, end) = crate::ingest::catalog::file_bounds(key)?;
        max_end = max_end.max(end);
    }
    Some(max_end)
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
    /// Cached `partial=` keys per open hour on the catalog path so subsequent batches skip
    /// re-listing the hour folder until the hour closes or a cached partial vanishes.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) open_partials: BTreeMap<i64, Vec<String>>,
    /// Current day bundle per day, while it may be revisited.
    pub(super) days: BTreeMap<i64, String>,
    /// Days to (re)build once the forward pass is past them.
    pub(super) dirty: BTreeSet<i64>,
    /// Next hour of an unfinished revisit pass.
    pub(super) revisit: Option<i64>,
    pub(super) revisited_at: i64,
    /// Replaced bundles and when they may be deleted.
    pub(super) retire: BTreeMap<String, i64>,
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
    /// The catalog generation of this bundler's last commit. A KV read can lag it by seconds, and
    /// a catalog from before it says nothing about what is listed now.
    #[serde(default)]
    pub(super) committed: u64,
}

pub(super) enum Step {
    Done,
    Pending,
}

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
    pub(super) report: BundleReport,
    pub(super) catalog: crate::ingest::catalog::Head,
    /// Decoded catalog day indexes fetched this execution, keyed by immutable day key.
    pub(super) catalog_day_cache: HashMap<String, crate::ingest::catalog::Day>,
    pub(super) publication: Option<crate::ingest::catalog::bundles::Coverage>,
    /// Every bundle file the catalog lists, once [`Ctx::heal`] has mapped them this execution.
    pub(super) referenced: Option<BTreeSet<String>>,
    /// The vCPU [`Ctx::stop`] last read.
    pub(super) vcpu_seen: u64,
}

/// What was read of a partial, `Err` when it cannot be read, `None` when out of calls.
type Resume<T> = Option<Result<T, String>>;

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

fn linear_partial_bytes(best_key: &str, partial_sizes: &BTreeMap<String, u64>) -> u64 {
    let Some(stem) = best_key.strip_suffix(".parquet") else {
        return partial_sizes.get(best_key).copied().unwrap_or(0);
    };
    let part_prefix = format!("{stem}-p");
    partial_sizes
        .iter()
        .filter(|(k, _)| k.as_str() == best_key || k.starts_with(&part_prefix))
        .map(|(_, size)| *size)
        .sum()
}

fn should_switch_to_tree(
    sources_len: usize,
    covered: usize,
    best_partial_key: Option<&str>,
    partial_sizes: &BTreeMap<String, u64>,
) -> bool {
    if sources_len < SUB_BUNDLE_MIN {
        return false;
    }
    let Some(best_key) = best_partial_key else {
        return true;
    };
    let uncovered = sources_len.saturating_sub(covered);
    (uncovered > SUB_CHUNK
        && linear_partial_bytes(best_key, partial_sizes) >= TREE_FOLD_SWITCH_PARTIAL_BYTES)
        || (uncovered >= SUB_BUNDLE_MIN && covered * 2 < sources_len)
}

impl<R: Runtime> Ctx<'_, '_, R> {
    fn has_prior_work(&self) -> bool {
        self.report.bytes_written > 0
            || self.report.sources > 0
            || self.report.hours + self.report.days + self.report.partials > 0
            || self.report.deleted > 0
            || self.report.inventory_blocks > 0
    }

    fn read_day_cached(
        &mut self,
        key: &str,
    ) -> Result<Option<&crate::ingest::catalog::Day>, String> {
        if !self.catalog_day_cache.contains_key(key) {
            if !self.room(3) {
                return Ok(None);
            }
            let day = crate::ingest::catalog::read_day(self.store, key)?;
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
                    state.open_partials.remove(&hour);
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

    /// vCPU spent, with what the execution still needs after this pass.
    fn vcpu(&self) -> u64 {
        let kept = if self.reserve >= STAGE_CALL_RESERVE {
            STAGE_VCPU_RESERVE_MS
        } else {
            0
        };
        self.store.runtime.vcpu_ms() + kept
    }

    fn stop(&mut self) -> bool {
        let runtime = self.store.runtime;
        self.vcpu_seen = self.vcpu();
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

    /// [`Ctx::stop`] for a tree-fold node about to spend `fold_ms` more.
    fn node_stop(&mut self, level: u8, fold_ms: u64) -> bool {
        let runtime = self.store.runtime;
        self.vcpu_seen = self.vcpu();
        let limit = if level == 0 {
            NODE_VCPU_STOP_MS
        } else {
            MERGE_VCPU_STOP_MS
        };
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
            || self.vcpu() >= FINAL_WRITE_VCPU_STOP_MS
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
            let Some(listed) = self.list_all(&prefix, Some("/"))? else {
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

    /// Balanced tree-fold for closed request hours with `>= SUB_BUNDLE_MIN` windows: each pass
    /// folds up to `SUB_CHUNK` contiguous windows, or the nodes a level below, into one
    /// `partial=sub-L{level}-...` node, stopping early on vCPU, memory or calls. A node is a
    /// packed partial, so it holds every candidate and a merge loses no more than one fold would.
    #[allow(clippy::too_many_arguments)]
    fn build_tree<A: Fold>(
        &mut self,
        final_key: &str,
        folder: &str,
        start_s: i64,
        partials: Vec<String>,
        coverage: Option<crate::ingest::catalog::bundles::Coverage>,
        sources: &[String],
        names: &[&str],
        layout: &str,
    ) -> Result<Step, String> {
        let mut existing: BTreeMap<(u8, usize), (SubName, String)> = BTreeMap::new();
        let mut all_sub_keys: BTreeSet<String> = partials.iter().cloned().collect();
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
        let mut level: u8 = 0;
        let mut nodes: Vec<(usize, usize, u64, String)> = sources
            .iter()
            .enumerate()
            .map(|(i, k)| (i, 1, name_rows(k), k.clone()))
            .collect();
        let mut wrote_any = false;
        loop {
            let mut covered_nodes: Vec<(usize, usize, u64, String)> = Vec::new();
            let mut pos = 0usize;
            let mut all_covered = true;
            while pos < nodes.len() {
                let start = nodes[pos].0;
                if let Some((sub, key)) = existing.get(&(level, start)) {
                    let mut end = pos;
                    let mut acc_count = 0usize;
                    let mut acc_rows = 0u64;
                    while end < nodes.len() && acc_count < sub.count {
                        acc_count += nodes[end].1;
                        acc_rows = acc_rows.saturating_add(nodes[end].2);
                        end += 1;
                    }
                    if acc_count == sub.count && acc_rows == sub.rows {
                        covered_nodes.push((start, sub.count, sub.rows, key.clone()));
                        pos = end;
                        continue;
                    }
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
            let can_finish = pos == 0 && tail.len() <= SUB_CHUNK;
            let mut acc = if start == 0 {
                A::fresh(Unit::Hour)
            } else {
                A::fresh_after(Unit::Hour)
            };
            let mut folded_nodes = 0usize;
            let mut folded_count = 0usize;
            let mut folded_rows = 0u64;
            let mut fold_ms = 0u64;
            let mut fold_from = None;
            // The writes: a bundle and its cleanup, or a node, which above level 0 may be two
            // objects; and as many reads for one more node.
            let write_reserve = if can_finish || level > 0 { 3 } else { 2 };
            let node_calls = if level > 0 { 2 } else { 1 };
            while folded_nodes < tail.len() && folded_nodes < SUB_CHUNK {
                if folded_nodes > 0 {
                    self.vcpu_seen = self.vcpu();
                    if let Some(from) = fold_from {
                        fold_ms = self.vcpu_seen.saturating_sub(from);
                    }
                    // Above level 0 one node alone is only copied up a level, forever, so a merge
                    // that has started always takes a second.
                    let pairing = level > 0 && folded_nodes == 1;
                    if (self.node_stop(level, fold_ms) && !pairing)
                        || !self.room(write_reserve + node_calls)
                    {
                        break;
                    }
                } else if (wrote_any
                    && (self.stop()
                        || self.vcpu_seen >= WRITE_VCPU_STOP_MS
                        || !self.room(write_reserve + 4)))
                    // A merge holds up to a whole hour's state: leave it a fresh execution.
                    || ((wrote_any || level > 0) && self.memory_stop())
                    || !self.room(write_reserve + node_calls)
                {
                    self.report.more_pending = true;
                    return Ok(Step::Pending);
                }
                fold_from = Some(self.vcpu_seen);
                let (_, c, rows, ref key) = tail[folded_nodes];
                let source = file_name(key);
                if level == 0 {
                    let Some(bytes) = self
                        .store
                        .get(self.cdn_key, key, CDN_READ_LIMIT)
                        .map_err(|e| format!("{e}:{source}"))?
                    else {
                        self.report
                            .errors
                            .push(format!("summary_vanished:{source}"));
                        self.report.more_pending = true;
                        return Ok(Step::Pending);
                    };
                    acc.fold_source(bytes)
                        .map_err(|e| format!("{e}:{source}"))?;
                } else {
                    let Some(objects) = self.partial_objects(key, false)? else {
                        self.report.more_pending = true;
                        return Ok(Step::Pending);
                    };
                    if let Err(error) = objects.and_then(|objects| acc.absorb_packed(objects)) {
                        // A node that cannot be read never will be: delete it, so the next pass
                        // folds its sources again.
                        self.report.errors.push(format!("{error}:{source}"));
                        self.report.discarded += 1;
                        self.report.more_pending = true;
                        let parts = format!("{}-p", key.trim_end_matches(".parquet"));
                        let gone: Vec<String> = all_sub_keys
                            .into_iter()
                            .filter(|k| k == key || k.starts_with(&parts))
                            .collect();
                        if self.room(1) {
                            self.delete_stale(&gone);
                        }
                        return Ok(Step::Pending);
                    }
                }
                acc.prune_state();
                folded_nodes += 1;
                folded_count += c;
                folded_rows = folded_rows.saturating_add(rows);
                self.report.sources += 1;
            }
            // Out of calls before a second node: a fresh execution has room for the pair.
            if level > 0 && folded_nodes == 1 && tail.len() >= 2 {
                self.report.stopped.get_or_insert("call_budget");
                self.report.more_pending = true;
                return Ok(Step::Pending);
            }
            // The Parquet write costs several nodes' worth of vCPU and memory. Without room for
            // it, one node covering the hour is saved and the next execution only writes that.
            let whole = can_finish && folded_nodes == tail.len();
            let room = self.vcpu() < TREE_FINISH_VCPU_STOP_MS && !self.final_memory_stop();
            if whole && (folded_nodes == 1 || room) {
                let body = acc.finish(start_s, Unit::Hour)?;
                self.report.bytes_written += body.len() as u64;
                if let Some(mut coverage) = coverage {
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
                    };
                    self.publication = Some(coverage);
                } else {
                    self.store.put(final_key, body)?;
                }
                let stale: Vec<String> = all_sub_keys.into_iter().collect();
                if !stale.is_empty() && self.room(1) {
                    self.delete_stale(&stale);
                }
                self.report.rows += folded_rows;
                return Ok(Step::Done);
            }
            let mut objects = acc.encode_packed_owned(PARTIAL_PART_LIMIT)?;
            if !self.room(objects.len() as u32) {
                self.report.more_pending = true;
                return Ok(Step::Pending);
            }
            let fp = partial_fp(layout, names[start..start + folded_count].iter().copied());
            let key = sub_bundle_key(folder, level, start, folded_count, folded_rows, fp);
            self.report.bytes_written += objects.iter().map(|o| o.len() as u64).sum::<u64>();
            all_sub_keys.extend(self.put_parts(&key, &mut objects)?);
            self.store
                .put(&key, objects.pop().ok_or("bundle_body_missing")?)?;
            all_sub_keys.insert(key.clone());
            self.report.partials += 1;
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
            if self.stop() || self.memory_stop() || self.vcpu_seen + fold_ms >= WRITE_VCPU_STOP_MS {
                self.report.more_pending = true;
                return Ok(Step::Pending);
            }
        }
    }

    /// Folds what the job's best partial and its remaining sources allow this execution, then
    /// writes the bundle or a partial to resume from. An open hour folds only its settled
    /// windows into the partial and, once [`OPEN_BUNDLE_MIN`] more have settled, writes an
    /// `open_bundle=` Parquet snapshot of the same prefix in the same turn.
    pub(super) fn build<A: Fold>(
        &mut self,
        job: Job<'_>,
        open: Option<Open<'_>>,
    ) -> Result<Step, String> {
        self.build_with_sizes::<A>(job, open, &BTreeMap::new())
    }

    pub(super) fn build_with_sizes<A: Fold>(
        &mut self,
        job: Job<'_>,
        mut open: Option<Open<'_>>,
        partial_sizes: &BTreeMap<String, u64>,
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
                let name = parse_name(key)?;
                (name.kind == NameKind::Partial
                    && name.count > 0
                    && name.count <= names.len()
                    && partial_fp(&layout, names[..name.count].iter().copied()) == name.fp)
                    .then(|| (name.count, key.clone()))
            })
            .collect();
        candidates.sort_unstable_by(|a, b| b.cmp(a));
        let covered = candidates.first().map_or(0, |(count, _)| *count);
        let best_partial_key = candidates.first().map(|(_, key)| key.as_str());
        // Switch closed request hours into tree-fold when no linear partial exists, when a linear
        // partial is heavily behind, or when it has grown past `TREE_FOLD_SWITCH_PARTIAL_BYTES`.
        if A::supports_tree_fold()
            && matches!(job.unit, Unit::Hour)
            && should_switch_to_tree(sources.len(), covered, best_partial_key, partial_sizes)
        {
            if let Some(final_key) = job.final_key {
                return self.build_tree::<A>(
                    final_key,
                    &job.folder,
                    job.start,
                    job.partials,
                    job.coverage,
                    &sources,
                    &names,
                    &layout,
                );
            }
        }
        // An open hour grows incrementally: the partial and the snapshot both cover the settled
        // prefix, so each turn folds only the windows settled since, and a window still being
        // written is never folded (readers fetch those as windows).
        let open_from = open
            .as_ref()
            .filter(|_| job.final_key.is_none())
            .map(|o| o.covered);
        // While whole batches are waiting, spend the turn on folds rather than a snapshot
        // per partial. Still refresh after three batches even if arrivals never slow down.
        let snapshot_due = |done: usize| {
            open_from.is_some_and(|published| {
                let new = done.saturating_sub(published);
                new >= OPEN_BUNDLE_MIN
                    && (foldable.saturating_sub(done) < OPEN_BUNDLE_MIN || new >= 3 * MAX_SOURCES)
            })
        };
        if let Some(open_covered) = open_from {
            if foldable.max(covered).saturating_sub(open_covered) < OPEN_BUNDLE_MIN {
                return Ok(Step::Done);
            }
            // The folds stop on their own when calls run out; the writes need only a few.
            let need = if snapshot_due(covered) {
                4
            } else {
                foldable.saturating_sub(covered).min(OPEN_BATCH_SOURCES) as u32 + 4
            };
            if !self.room(need) {
                return Ok(Step::Pending);
            }
        }
        let prior_work = self.has_prior_work();
        let pre_fold_defer_on_memory = prior_work || self.memory_stop();
        if job.unit == Unit::Day && self.vcpu() >= DAY_VCPU_STOP_MS {
            if self.report.stopped.is_none() {
                self.report.stopped = Some("vcpu");
            }
            self.report.more_pending = true;
            return Ok(Step::Pending);
        }
        let mut acc = A::fresh(job.unit);
        let mut done = 0;
        let mut extra = 0;
        let mut partials = job.partials;
        let cache_open_partials =
            open_from.is_some() && self.catalog.version == crate::ingest::catalog::VERSION;
        let mut open_partials_vanished = false;
        for (count, key) in candidates {
            let key = key.as_str();
            if !self.room(3) {
                return Ok(Step::Pending);
            }
            match self.read_partial::<A>(key, job.unit, prior_work)? {
                Some(Ok((state, parts))) => {
                    acc = state;
                    done = count;
                    extra = parts - 1;
                    self.report.sources += 1;
                    break;
                }
                // Bytes that do not decode never will: delete them now, or every execution
                // would reread them until this build writes, and fold on without them.
                Some(Err(error)) if error == "partial_unreadable" => {
                    let parts = format!("{}-p", key.trim_end_matches(".parquet"));
                    let (gone, kept): (Vec<String>, Vec<String>) = partials
                        .into_iter()
                        .partition(|p| p == key || p.starts_with(&parts));
                    partials = kept;
                    self.report.discarded += 1;
                    let deleted = if self.room(1) {
                        self.delete_stale(&gone)
                    } else {
                        Vec::new()
                    };
                    partials.extend(gone.into_iter().filter(|k| !deleted.contains(k)));
                    if cache_open_partials && !open_partials_vanished && !deleted.is_empty() {
                        if let Some(Open { state, .. }) = open.as_mut() {
                            if let Some(cached) = state.open_partials.get_mut(&job.start) {
                                cached.retain(|k| !deleted.contains(k));
                            }
                        }
                    }
                }
                // A partial that cannot be read is skipped for the next one, or a fresh build,
                // and deleted with the other stale partials once this build writes.
                Some(Err(error)) => {
                    let mut stale_cached_partial = false;
                    if cache_open_partials && error == "partial_vanished" {
                        open_partials_vanished = true;
                        if let Some(Open {
                            state,
                            cached_partials,
                            ..
                        }) = open.as_mut()
                        {
                            stale_cached_partial = *cached_partials;
                            state.open_partials.remove(&job.start);
                        }
                    }
                    if stale_cached_partial {
                        self.store.runtime.admin_event(serde_json::json!({
                            "event": "bundle.open_partials_stale",
                            "bundles": self.bundles,
                            "hour": job.start,
                            "key": file_name(key),
                        }));
                    } else {
                        self.report
                            .errors
                            .push(format!("{error}:{}", file_name(key)));
                    }
                }
                None => return Ok(Step::Pending),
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
        let mut fold_ms = 0;
        let mut fold_from = None;
        while done < limit {
            if done - resumed >= MAX_SOURCES || self.stop() {
                break;
            }
            if (done > resumed || ((resumed > 0 || prior_work) && pre_fold_defer_on_memory))
                && self.memory_stop()
            {
                self.report.stopped = Some("heap");
                break;
            }
            if let Some(from) = fold_from {
                fold_ms = self.vcpu_seen.saturating_sub(from);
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
                && (done == resumed || self.vcpu_seen + 3 * fold_ms >= FINAL_WRITE_VCPU_STOP_MS)
            {
                break;
            }
            fold_from = Some(self.vcpu_seen);
            if !self.room(tail) {
                break;
            }
            let source = file_name(&sources[done]);
            let Some(bytes) = self
                .store
                .get(self.cdn_key, &sources[done], CDN_READ_LIMIT)
                .map_err(|e| format!("{e}:{source}"))?
            else {
                // Removed since the LIST (an abandoned plan): relist next execution.
                self.report
                    .errors
                    .push(format!("summary_vanished:{source}"));
                break;
            };
            acc.fold_source(bytes)
                .map_err(|e| format!("{e}:{source}"))?;
            acc.prune_state();
            done += 1;
            self.report.sources += 1;
        }
        let rows: u64 = sources[..done].iter().map(|k| name_rows(k)).sum();
        let heap_defer = (done > resumed || prior_work) && self.final_memory_stop();
        let wall_stop = self.store.runtime.admin_elapsed(self.store.started) >= WALL_STOP;
        let day_write_stop = job.unit == Unit::Day && self.vcpu() >= DAY_WRITE_VCPU_STOP_MS;
        let defer_final = job.final_key.is_some()
            && done == sources.len()
            && (self.write_stop() || day_write_stop || heap_defer);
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
        let mut acc = Some(acc);
        let mut wrote_partial = false;
        let (key, mut objects, is_final) = match job
            .final_key
            .filter(|_| done == sources.len() && !defer_final)
        {
            Some(final_key) => {
                let body = acc
                    .take()
                    .ok_or("bundle_acc_missing")?
                    .finish(job.start, job.unit)?;
                (Some(final_key.to_owned()), vec![body], true)
            }
            None if done > resumed => {
                if prior_work && self.memory_stop() {
                    drop(acc);
                    if self.report.stopped.is_none() {
                        self.report.stopped = Some("heap");
                    }
                    return Ok(Step::Pending);
                }
                let keep_for_open = open_due
                    && !self.write_stop()
                    && !open_defer
                    && !self.memory_stop()
                    && !self.final_memory_stop();
                let objects = if keep_for_open {
                    acc.as_ref()
                        .ok_or("bundle_acc_missing")?
                        .encode_packed_ref(PARTIAL_PART_LIMIT)?
                } else {
                    acc.take()
                        .ok_or("bundle_acc_missing")?
                        .encode_packed_owned(PARTIAL_PART_LIMIT)?
                };
                if !self.room(objects.len() as u32) {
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
            None => return Ok(Step::Pending),
        };
        if let Some(key) = key {
            self.report.bytes_written += objects.iter().map(|o| o.len() as u64).sum::<u64>();
            let part_keys = self.put_parts(&key, &mut objects)?;
            let body = objects.pop().ok_or("bundle_body_missing")?;
            if is_final {
                if let Some(mut coverage) = job.coverage {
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
                    };
                    self.publication = Some(coverage);
                } else {
                    self.store.put(&key, body)?;
                }
            } else {
                self.store.put(&key, body)?;
            }
            let parts = format!("{}-p", key.trim_end_matches(".parquet"));
            let stale: Vec<String> = partials
                .into_iter()
                .filter(|p| *p != key && !p.starts_with(&parts))
                .collect();
            let deleted = if !stale.is_empty() && self.room(1) {
                self.delete_stale(&stale)
            } else {
                Vec::new()
            };
            if wrote_partial && cache_open_partials && !open_partials_vanished {
                let mut next_partials = part_keys;
                next_partials.push(key);
                next_partials.extend(stale.into_iter().filter(|k| !deleted.contains(k)));
                if let Some(Open { state, .. }) = open.as_mut() {
                    state.open_partials.insert(job.start, next_partials);
                }
            }
        }
        if is_final {
            self.report.rows += rows;
            return Ok(Step::Done);
        }
        if wrote_partial {
            self.report.partials += 1;
        }
        if let Some(Open { state, .. }) = open.as_mut() {
            let open_memory_defer =
                open_defer || ((done > resumed || prior_work) && self.final_memory_stop());
            let write = open_due
                && acc.is_some()
                && !self.write_stop()
                && !open_memory_defer
                // The PUT, then the state write.
                && self.room(2);
            if open_due && !write && self.report.stopped.is_none() {
                self.report.stopped = Some(if open_memory_defer {
                    "heap"
                } else if self.store.runtime.admin_elapsed(self.store.started) >= WALL_STOP {
                    "wall_time"
                } else if self.write_stop() {
                    "vcpu"
                } else {
                    "call_budget"
                });
            }
            if write {
                let end_ms = sources[..done]
                    .iter()
                    .filter_map(|k| crate::ingest::catalog::file_bounds(k))
                    .map(|(_, end)| end * 1000)
                    .max()
                    .unwrap_or(job.start * 1000);
                let open_key = open_bundle_key(&self.bundles, job.start, end_ms, &sources[..done]);
                let body = acc
                    .take()
                    .ok_or("bundle_acc_missing")?
                    .finish(job.start, Unit::Hour)?;
                self.report.bytes_written += body.len() as u64;
                if self.catalog.version == crate::ingest::catalog::VERSION {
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
                        },
                        start: job.start,
                        end: job.start + HOUR_S,
                        windows: sources[..done].iter().cloned().collect(),
                        hours: BTreeMap::new(),
                        built_generation: self.catalog.generation,
                    });
                } else {
                    self.store.put(&open_key, body)?;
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
        let parts = if head.starts_with(PARTIAL_MAGIC) {
            1
        } else if let Some(parts) = packed_parts(&head) {
            parts
        } else {
            return Ok(Some(Err("partial_unreadable".into())));
        };
        let mut objects = vec![head];
        for i in 1..parts {
            if !self.room(3) {
                return Ok(None);
            }
            match get(&part_key(key, i))? {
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

    /// Writes a packed partial's continuation objects, before its head so that never names a part
    /// that was not written, and returns their keys.
    fn put_parts(&mut self, key: &str, objects: &mut Vec<Vec<u8>>) -> Result<Vec<String>, String> {
        let mut keys = Vec::new();
        for (i, part) in objects.drain(1..).enumerate() {
            let key = part_key(key, i + 1);
            self.store.put(&key, part)?;
            keys.push(key);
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
        if self.now - state.healed >= HEAL_INTERVAL_S && self.drop_missing(state)? {
            state.healed = self.now;
        }
        Ok(())
    }

    /// The missing-file half of [`Ctx::heal`]; `false` when out of budget before it finished.
    fn drop_missing(&mut self, state: &mut State) -> Result<bool, String> {
        let head = &self.catalog;
        let listed: Vec<crate::ingest::catalog::Reference> =
            [&head.open_bundles, &head.hour_bundles, &head.day_bundles]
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
            let file = match crate::ingest::catalog::bundles::load(self.store, reference) {
                Ok(coverage) => coverage.file.key,
                // No coverage, no file: an empty name is never listed.
                Err(error) if error == "catalog_object_not_visible" => String::new(),
                // Publication reports an unproven reference; healing leaves it to that.
                Err(_) => return Ok(true),
            };
            state.files.insert(reference.key.clone(), file);
        }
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
        state
            .requeued
            .retain(|_, at| self.now - *at < REVISIT_INTERVAL_S);
    }

    /// Brings hour `hour`'s bundle up to date with its windows.
    fn hour<A: Fold>(&mut self, state: &mut State, hour: i64) -> Result<Step, String> {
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
        let (windows, partials, partial_sizes) =
            if self.catalog.version == crate::ingest::catalog::VERSION {
                let Some(committed) = self.catalog_windows(state, hour, true)? else {
                    return Ok(Step::Pending);
                };
                if committed.is_empty() {
                    if had.is_some() {
                        self.retire(state, had, None);
                        state.hours.remove(&hour);
                        state.dirty.insert(day);
                    }
                    state.inventory = None;
                    state.open_inventories.remove(&hour);
                    state.open_partials.remove(&hour);
                    return Ok(Step::Done);
                }
                let key = hour_bundle_key(&self.bundles, hour, &committed);
                if had.as_deref() == Some(key.as_str()) {
                    state.inventory = None;
                    state.open_inventories.remove(&hour);
                    state.open_partials.remove(&hour);
                    return Ok(Step::Done);
                }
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
                (committed, partials, partial_sizes)
            } else {
                let Some(listed) = self.list_all(&folder, None)? else {
                    return Ok(Step::Pending);
                };
                let (mut windows, mut partials, mut partial_sizes) =
                    (Vec::new(), Vec::new(), BTreeMap::new());
                for o in listed {
                    let name = file_name(&o.key);
                    if name.starts_with(self.marker) {
                        windows.push(o.key);
                    } else if name.starts_with("partial=") {
                        partial_sizes.insert(o.key.clone(), o.size);
                        partials.push(o.key);
                    }
                }
                (windows, partials, partial_sizes)
            };
        if windows.is_empty() {
            if had.is_some() {
                self.retire(state, had, None);
                state.hours.remove(&hour);
                state.dirty.insert(day);
            }
            state.inventory = None;
            state.open_inventories.remove(&hour);
            state.open_partials.remove(&hour);
            return Ok(Step::Done);
        }
        let key = hour_bundle_key(&self.bundles, hour, &windows);
        if had.as_deref() == Some(key.as_str()) {
            state.inventory = None;
            state.open_inventories.remove(&hour);
            state.open_partials.remove(&hour);
            return Ok(Step::Done);
        }
        let coverage = (self.catalog.version == crate::ingest::catalog::VERSION).then(|| {
            crate::ingest::catalog::bundles::Coverage {
                file: Default::default(),
                start: hour,
                end: hour + HOUR_S,
                windows: windows.iter().cloned().collect(),
                hours: BTreeMap::new(),
                built_generation: self.catalog.generation,
            }
        });
        let step = self.build_with_sizes::<A>(
            Job {
                sources: windows,
                partials,
                final_key: Some(&key),
                folder,
                start: hour,
                unit: Unit::Hour,
                coverage,
            },
            None,
            &partial_sizes,
        )?;
        if let Step::Done = step {
            self.retire(state, had, Some(&key));
            let prev_open = state.open_bundles.remove(&hour);
            state.open_partials.remove(&hour);
            self.retire(state, prev_open, Some(&key));
            state.hours.insert(hour, key);
            state.dirty.insert(day);
            self.report.hours += 1;
            if self.publication.is_some() {
                return Ok(Step::Pending);
            }
            state.inventory = None;
            state.open_inventories.remove(&hour);
        }
        Ok(step)
    }

    /// Pre-folds full batches of an open hour's windows into a resumable `partial=` without
    /// writing `hour_bundle=`, so closing the hour only has the final tail left to fold.
    #[cfg_attr(not(test), allow(dead_code))]
    fn open_hour<A: Fold>(
        &mut self,
        state: &mut State,
        hour: i64,
        settled: i64,
    ) -> Result<Step, String> {
        self.open_hour_with_check::<A>(state, hour, settled, None)
    }

    fn open_hour_with_check<A: Fold>(
        &mut self,
        state: &mut State,
        hour: i64,
        settled: i64,
        mut check: Option<&mut OpenCheckCtx<'_>>,
    ) -> Result<Step, String> {
        let day = hour.div_euclid(DAY_S) * DAY_S;
        if let Some(hours) = self.present.get(&day) {
            if !hours.contains(&hour) {
                return Ok(Step::Done);
            }
        }
        let folder = format!("{}{}", self.windows, hour_dir(hour));
        let (windows, partials, cached_partials) = if self.catalog.version
            == crate::ingest::catalog::VERSION
        {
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
            if foldable.saturating_sub(open_covered) < OPEN_BUNDLE_MIN {
                return Ok(Step::Done);
            }
            let (partials, cached_partials) = if let Some(cached) = state.open_partials.get(&hour) {
                (cached.clone(), true)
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
                let keys: Vec<String> = listed
                    .into_iter()
                    .map(|o| o.key)
                    .filter(|k| file_name(k).starts_with("partial="))
                    .collect();
                state.open_partials.insert(hour, keys.clone());
                (keys, false)
            };
            (committed, partials, cached_partials)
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
                    if check.checks.get(&hour).is_some_and(|prev| {
                        prev.marker == marker && prev.next_settle_at.is_none_or(|t| settled < t)
                    }) {
                        return Ok(Step::Done);
                    }
                }
                // Drop any prior entry once we commit to re-listing so Pending/Err cannot leave it stale.
                check.checks.remove(&hour);
            }
            let Some(listed) = self.list_all(&folder, None)? else {
                return Ok(Step::Pending);
            };
            let (mut windows, mut partials) = (Vec::new(), Vec::new());
            for o in listed {
                let name = file_name(&o.key);
                if name.starts_with(self.marker) {
                    windows.push(o.key);
                } else if name.starts_with("partial=") {
                    partials.push(o.key);
                }
            }
            (windows, partials, false)
        };
        let window_keys = check
            .as_ref()
            .is_some_and(|c| c.marker.is_some())
            .then(|| windows.clone());
        // Progress, not proof: a late window sorting inside the snapshot's coverage must not
        // send the snapshot back to zero, since readers check its exact coverage themselves.
        let open_covered = open_bundle_covered(state, hour, windows.len());
        let step = self.build::<A>(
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
        )?;
        if let (Step::Done, Some(check), Some(keys)) = (&step, check, window_keys) {
            if let Some(marker) = check.marker.clone() {
                let open_covered_after = open_bundle_covered(state, hour, keys.len());
                let mut sorted: Vec<&str> = keys.iter().map(String::as_str).collect();
                sorted.sort_unstable_by(|a, b| file_name(a).cmp(file_name(b)));
                let next_settle_at = next_open_settle_at(&sorted, open_covered_after);
                check.checks.insert(
                    hour,
                    OpenCheck {
                        marker,
                        next_settle_at,
                    },
                );
            }
        }
        Ok(step)
    }

    /// Brings day `day`'s bundle up to date with its hour bundles.
    fn day<A: Fold>(&mut self, state: &mut State, day: i64) -> Result<Step, String> {
        let mut sources: Vec<String> = state
            .hours
            .range(day..day + DAY_S)
            .map(|(_, key)| key.clone())
            .collect();
        let mut committed_hours = BTreeMap::new();
        if self.catalog.version == crate::ingest::catalog::VERSION {
            sources.clear();
            for (hour, reference) in self.catalog.hour_bundles.range(day..day + DAY_S) {
                if state
                    .catalog_hours
                    .get(hour)
                    .is_none_or(|(saved, _)| saved != reference)
                {
                    if !self.room(3) || !crate::ingest::catalog::bundles::admitted(self.store) {
                        return Ok(Step::Pending);
                    }
                    let coverage = crate::ingest::catalog::bundles::load(self.store, reference)?;
                    state
                        .catalog_hours
                        .insert(*hour, (reference.clone(), coverage.file.key));
                }
                sources.push(state.catalog_hours[hour].1.clone());
                committed_hours.insert(*hour, reference.clone());
            }
        }
        let had = state.days.get(&day).cloned();
        if sources.is_empty() {
            self.retire(state, had, None);
            state.days.remove(&day);
            return Ok(Step::Done);
        }
        let key = day_bundle_key(&self.bundles, day, &sources);
        if had.as_deref() == Some(key.as_str()) {
            return Ok(Step::Done);
        }
        let folder = format!("{}{}", self.bundles, day_dir(day));
        if self.vcpu() >= DAY_VCPU_STOP_MS {
            self.report.stopped.get_or_insert("vcpu");
            self.report.more_pending = true;
            return Ok(Step::Pending);
        }
        // LIST (1) plus build_with_sizes' minimum read/fold budget (3).
        if !self.room(4) {
            self.report.stopped.get_or_insert("call_budget");
            self.report.more_pending = true;
            return Ok(Step::Pending);
        }
        let Some(listed) = self.list_all(&format!("{folder}partial="), None)? else {
            return Ok(Step::Pending);
        };
        let partials = listed
            .into_iter()
            .map(|o| o.key)
            .filter(|k| file_name(k).starts_with("partial="))
            .collect();
        let step = self.build::<A>(
            Job {
                sources,
                partials,
                final_key: Some(&key),
                folder,
                start: day,
                unit: Unit::Day,
                coverage: (self.catalog.version == crate::ingest::catalog::VERSION).then(|| {
                    crate::ingest::catalog::bundles::Coverage {
                        file: Default::default(),
                        start: day,
                        end: day + DAY_S,
                        windows: BTreeSet::new(),
                        hours: committed_hours,
                        built_generation: self.catalog.generation,
                    }
                }),
            },
            None,
        )?;
        if let Step::Done = step {
            self.retire(state, had, Some(&key));
            state.days.insert(day, key);
            self.report.days += 1;
            if self.publication.is_some() {
                return Ok(Step::Pending);
            }
        }
        Ok(step)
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
        match self.store.delete_objects(&due) {
            Ok(result) => {
                self.report.deleted += result.deleted.len() as u64;
                for key in result.deleted {
                    state.retire.remove(&key);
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
    request_bundle(store, cdn_key, reserve, None, false, &mut watermark, None)
}

fn request_bundle<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    record: Option<Option<crate::admin::Record>>,
    lead: bool,
    watermark: &mut Option<Option<crate::admin::Record>>,
    idle_out: Option<&mut Option<(Option<String>, State)>>,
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
            idle_out,
            open_checks: None,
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
        None,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn cmcd_bundle<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    record: Option<Option<crate::admin::Record>>,
    lead: bool,
    watermark: &mut Option<Option<crate::admin::Record>>,
    idle_out: Option<&mut Option<(Option<String>, State)>>,
    open_checks: Option<&mut BTreeMap<i64, OpenCheck>>,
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
            idle_out,
            open_checks,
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
        None,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn rum_bundle<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    record: Option<Option<crate::admin::Record>>,
    lead: bool,
    watermark: &mut Option<Option<crate::admin::Record>>,
    idle_out: Option<&mut Option<(Option<String>, State)>>,
    open_checks: Option<&mut BTreeMap<i64, OpenCheck>>,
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
            idle_out,
            open_checks,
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
    pub backend_calls: u32,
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
            backend_calls: r.backend_calls,
            errors: r.errors,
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
}

impl From<DatasetReports> for WorkerDatasetReports {
    fn from(r: DatasetReports) -> Self {
        Self {
            request: r.request.map(|res| res.map(WorkerBundleReport::from)),
            cmcd: r.cmcd.map(|res| res.map(WorkerBundleReport::from)),
            rum: r.rum.map(|res| res.map(WorkerBundleReport::from)),
            cmcd_first: r.cmcd_first,
            open_checks: BTreeMap::new(),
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
    let mut open_checks: BTreeMap<String, BTreeMap<i64, OpenCheck>> = match body.get("open_checks")
    {
        Some(v) if !v.is_null() => match Deserialize::deserialize(v) {
            Ok(checks) => checks,
            Err(_) => return crate::http::Response::new(400, "Invalid open_checks").private(),
        },
        _ => BTreeMap::new(),
    };
    let store = Store {
        runtime,
        service: &service,
        access_key,
        secret_key,
        started: pass_started,
        vcpu_start: 0,
    };
    match bundle_datasets_with_checks(&store, &cdn_key, WORKER_CALL_RESERVE, 6, &mut open_checks) {
        Ok(reports) => {
            let mut worker_reports = WorkerDatasetReports::from(reports);
            worker_reports.open_checks = open_checks;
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
) -> Result<(), String> {
    let Some(gen_id) = gen_id else {
        return Ok(());
    };
    if state.led == now {
        return Ok(());
    }
    state.led = now;
    let value = serde_json::to_value(&state).map_err(|_| "bundle_state_encode")?;
    let _ = runtime.admin_cas(key, Some(gen_id), &value)?;
    Ok(())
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
    bundle_datasets_inner(store, cdn_key, reserve, min_calls, Some(open_checks))
}

fn bundle_datasets_inner<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    min_calls: u32,
    mut open_checks: Option<&mut BTreeMap<String, BTreeMap<i64, OpenCheck>>>,
) -> Result<DatasetReports, String> {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Kind {
        Request,
        Cmcd,
        Rum,
    }
    let runtime = store.runtime;
    // Without an ingest watermark there are no closed or settled windows to bundle (and catalog
    // publication requires an active watermark), so skip state reads on fresh/idle installs.
    let initial_watermark = runtime.admin_get(WATERMARK_KEY)?;
    if initial_watermark.is_none() {
        return Ok(DatasetReports::default());
    }
    let mut watermark: Option<Option<crate::admin::Record>> = Some(initial_watermark);
    let mut request_record = Some(runtime.admin_get(STATE_KEY)?);
    // A reset service skips non-catalog bundling (see `cmcd_bundle` / `rum_bundle`), and
    // disabled optional datasets are never read.
    let reset = store.service.data_reset.is_some();
    let cmcd_enabled = !reset && store.service.cmcd_active();
    let rum_enabled = !reset && store.service.rum.enabled;
    if let Some(map) = open_checks.as_deref_mut() {
        if !cmcd_enabled {
            map.remove(CMCD_TABLE);
        }
        if !rum_enabled {
            map.remove(RUM_TABLE);
        }
    }
    let mut cmcd_record = if cmcd_enabled {
        Some(runtime.admin_get(CMCD_STATE_KEY)?)
    } else {
        None
    };
    let mut rum_record = if rum_enabled {
        Some(runtime.admin_get(RUM_STATE_KEY)?)
    } else {
        None
    };
    let led = |record: Option<&crate::admin::Record>| {
        record.and_then(|r| r.value["led"].as_i64()).unwrap_or(0)
    };
    let mut order: Vec<(i64, usize, Kind)> = vec![(
        led(request_record.as_ref().and_then(|r| r.as_ref())),
        0,
        Kind::Request,
    )];
    if cmcd_enabled {
        order.push((
            led(cmcd_record.as_ref().and_then(|r| r.as_ref())),
            1,
            Kind::Cmcd,
        ));
    }
    if rum_enabled {
        order.push((
            led(rum_record.as_ref().and_then(|r| r.as_ref())),
            2,
            Kind::Rum,
        ));
    }
    order.sort_by_key(|&(ts, idx, _)| (ts, idx));
    let cmcd_first = order.first().is_some_and(|&(_, _, k)| k == Kind::Cmcd);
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
        prev.as_ref().map_or(true, |r| r.stopped.is_none())
            && runtime.admin_remaining_calls() >= reserve + min_calls
            && runtime.vcpu_ms() < VCPU_STOP_MS / 2
            && !memory_exceeded()
    };
    let mut led_taken = false;
    let mut stopped_with_unvisited = false;
    let mut idle_before_active: Vec<(&'static str, Option<String>, State)> = Vec::new();
    let now_s = runtime.now() as i64;
    let has_pending_state = |kind: Kind,
                             req: &Option<Option<crate::admin::Record>>,
                             cmcd: &Option<Option<crate::admin::Record>>,
                             rum: &Option<Option<crate::admin::Record>>|
     -> bool {
        let rec = match kind {
            Kind::Request => req.as_ref().and_then(|r| r.as_ref()),
            Kind::Cmcd => cmcd.as_ref().and_then(|r| r.as_ref()),
            Kind::Rum => rum.as_ref().and_then(|r| r.as_ref()),
        };
        let Some(rec) = rec else {
            return false;
        };
        let v = &rec.value;
        v.get("inventory")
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
    };
    for (idx, &(_, _, kind)) in order.iter().enumerate() {
        let lead = !led_taken;
        let mut idle_state: Option<(Option<String>, State)> = None;
        let (state_key, mut report) = match kind {
            Kind::Request => {
                let rec = request_record.take();
                let rep = request_bundle(
                    store,
                    cdn_key,
                    reserve,
                    rec,
                    lead,
                    &mut watermark,
                    Some(&mut idle_state),
                );
                (STATE_KEY, rep)
            }
            Kind::Cmcd => {
                let rec = cmcd_record.take();
                let mut checks = open_checks
                    .as_deref_mut()
                    .map(|map| map.remove(CMCD_TABLE).unwrap_or_default());
                let rep = cmcd_bundle(
                    store,
                    cdn_key,
                    reserve,
                    rec,
                    lead,
                    &mut watermark,
                    Some(&mut idle_state),
                    checks.as_mut(),
                );
                if let (Some(map), Some(checks)) = (open_checks.as_deref_mut(), checks) {
                    if !checks.is_empty() {
                        map.insert(CMCD_TABLE.to_owned(), checks);
                    }
                }
                (CMCD_STATE_KEY, rep)
            }
            Kind::Rum => {
                let rec = rum_record.take();
                let mut checks = open_checks
                    .as_deref_mut()
                    .map(|map| map.remove(RUM_TABLE).unwrap_or_default());
                let rep = rum_bundle(
                    store,
                    cdn_key,
                    reserve,
                    rec,
                    lead,
                    &mut watermark,
                    Some(&mut idle_state),
                    checks.as_mut(),
                );
                if let (Some(map), Some(checks)) = (open_checks.as_deref_mut(), checks) {
                    if !checks.is_empty() {
                        map.insert(RUM_TABLE.to_owned(), checks);
                    }
                }
                (RUM_STATE_KEY, rep)
            }
        };
        let active = report_active(&report);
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
            let unvisited_work = order[idx + 1..].iter().any(|&(_, _, next_kind)| {
                has_pending_state(next_kind, &request_record, &cmcd_record, &rum_record)
            });
            if mem || unvisited_work {
                let stop_reason = if mem {
                    "heap"
                } else if runtime.vcpu_ms() >= VCPU_STOP_MS / 2 {
                    "vcpu"
                } else {
                    "call_budget"
                };
                if let Ok(ref mut r) = report {
                    r.more_pending = true;
                    r.stopped.get_or_insert(stop_reason);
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
            let _ = bump_led(runtime, state_key, gen_id.as_deref(), state, now);
        }
    }
    Ok(out)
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
    pub(super) idle_out: Option<&'a mut Option<(Option<String>, State)>>,
    pub(super) open_checks: Option<&'a mut BTreeMap<i64, OpenCheck>>,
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
    let idle_out = spec.idle_out;
    let open_checks = spec.open_checks;
    let runtime = store.runtime;
    let started_with = runtime.admin_remaining_calls();
    let state_key = spec.state_key;
    let mut ctx = Ctx {
        store,
        cdn_key,
        reserve,
        windows: spec.windows,
        bundles: spec.bundles,
        marker: spec.marker,
        now: runtime.now() as i64,
        present: HashMap::new(),
        report: BundleReport::default(),
        catalog: crate::ingest::catalog::Head::default(),
        catalog_day_cache: HashMap::new(),
        publication: None,
        referenced: None,
        vcpu_seen: 0,
    };
    if ctx.stop() || !ctx.room(2) {
        ctx.report.more_pending = true;
        return Ok(ctx.report);
    }
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller(spec.caller);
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
    let now = ctx.now;
    // A bundle built last execution is published first, then the run goes on with the watermark
    // read after that commit. Publishing is idempotent, so a run that ends before saving the
    // state publishes the same coverage again next time.
    let mut published_catalog: Option<crate::ingest::catalog::Head> = None;
    if let Some(publication) = state.publication.clone() {
        let publication = &publication;
        let is_open_pub =
            parse_name(&publication.file.key).is_some_and(|name| name.kind == NameKind::Open);
        let clear_closed_inventory = |state: &mut State| {
            if !is_open_pub {
                state.inventory = None;
                if publication.end - publication.start == HOUR_S {
                    state.open_inventories.remove(&publication.start);
                    state.open_partials.remove(&publication.start);
                }
            }
        };
        match crate::ingest::catalog::bundles::publish(store, publication, reserve + 1) {
            Ok(crate::ingest::catalog::bundles::PublishOutcome::Published(committed)) => {
                state.committed = committed.generation;
                published_catalog = Some(committed);
                if publication.end - publication.start == DAY_S {
                    ctx.report.days += 1;
                } else {
                    ctx.report.hours += 1;
                }
                state.publication = None;
                clear_closed_inventory(&mut state);
            }
            Ok(crate::ingest::catalog::bundles::PublishOutcome::Superseded {
                head: committed,
                reason,
            }) => {
                published_catalog = Some(committed);
                runtime.admin_event(serde_json::json!({
                    "event": "catalog.bundle_publication_superseded",
                    "reason": reason,
                    "start": publication.start,
                    "publication_file": publication.file.key,
                }));
                // Never listed, so it goes once the catalog is proven not to list it either.
                state
                    .retire
                    .insert(publication.file.key.clone(), now + RETIRE_GRACE_S);
                state.publication = None;
                clear_closed_inventory(&mut state);
            }
            Ok(crate::ingest::catalog::bundles::PublishOutcome::Deferred) => {
                ctx.report.more_pending = true;
                return Ok(ctx.report);
            }
            Err(error) if error == "catalog_bundle_not_active" => {
                ctx.report.errors.push(error);
                state
                    .retire
                    .insert(publication.file.key.clone(), now + RETIRE_GRACE_S);
                state.publication = None;
                clear_closed_inventory(&mut state);
            }
            Err(error) => return Err(error),
        }
    }
    if !ctx.room(2) {
        // Out of calls right after publishing: save that and resume next execution.
        if state_sha256(&state)? != orig_digest {
            let _ = runtime.admin_cas(
                state_key,
                record_gen.as_deref(),
                &serde_json::to_value(&state).map_err(|_| "bundle_state_encode")?,
            )?;
        }
        ctx.report.more_pending = true;
        ctx.report.backend_calls = started_with.saturating_sub(runtime.admin_remaining_calls());
        return Ok(ctx.report);
    }
    let watermark = if published_catalog.is_some() || watermark_cache.is_none() {
        let fresh = runtime.admin_get(WATERMARK_KEY)?;
        *watermark_cache = Some(fresh.clone());
        fresh
    } else {
        watermark_cache.clone().flatten()
    };
    let mut open_check_ctx = match (spec.catalog, open_checks) {
        (false, Some(checks)) if spec.dataset == CMCD_TABLE => Some(OpenCheckCtx {
            dataset: spec.dataset,
            checks,
            marker: request_marker(watermark.as_ref()),
            rum_watermark_loaded: true,
        }),
        (false, Some(checks)) if spec.dataset == RUM_TABLE => Some(OpenCheckCtx {
            dataset: spec.dataset,
            checks,
            marker: None,
            rum_watermark_loaded: false,
        }),
        _ => None,
    };
    let fetched_catalog = if spec.catalog {
        crate::ingest::catalog::head(
            watermark
                .as_ref()
                .map(|r| &r.value)
                .unwrap_or(&serde_json::Value::Null),
        )?
    } else {
        crate::ingest::catalog::Head::default()
    };
    // Fastly KV reads immediately after `bundles::publish` can still serve the pre-commit
    // watermark; keep the just-committed catalog head so any bundle built in this execution
    // carries the new generation instead of failing `catalog_bundle_not_active` on the next tick.
    let stale_watermark = published_catalog
        .as_ref()
        .is_some_and(|published| fetched_catalog.generation < published.generation);
    ctx.catalog = if stale_watermark {
        published_catalog.take().unwrap_or(fetched_catalog)
    } else {
        fetched_catalog
    };
    if spec.catalog && !stale_watermark {
        ctx.report.deleted +=
            crate::ingest::catalog::bundles::cleanup(store, watermark.as_ref(), reserve + 1)?;
    }
    let swept_at = watermark
        .as_ref()
        .filter(|r| r.value["sweep"]["after"].as_str() == Some(""))
        .and_then(|r| r.value["sweep"]["at"].as_i64())
        .unwrap_or(0);
    let listed_to = watermark
        .as_ref()
        .and_then(|r| r.value["key"].as_str())
        .and_then(|key| raw_key_minute(key, &raw_prefix(store.service)))
        .map(|minute| (minute + 60).max(swept_at).min(now));
    let closed = listed_to.map(|to| to - i64::from(store.service.log_period) - CLOSE_SLACK_S);
    // Raw objects not yet listed only reach windows ending after this.
    let settled = listed_to.map(|to| to - crate::ingest::settle_s(store.service.log_period) as i64);
    let today = now.div_euclid(DAY_S) * DAY_S;
    let retention = i64::from(store.service.log_retention_days);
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
    let healing = spec.catalog
        && ctx.catalog.version == crate::ingest::catalog::VERSION
        && ctx.catalog.generation >= state.committed;
    if healing {
        ctx.requeue_lost(&mut state, (next - REVISIT_S).max(floor), next);
    }

    let stop_or_memory = |ctx: &mut Ctx<'_, '_, R>| -> bool {
        if ctx.report.stopped.is_some() {
            return true;
        }
        if ctx.report.bytes_written > 0 {
            if ctx.stop() {
                return true;
            }
            if ctx.memory_stop() {
                ctx.report.stopped = Some("heap");
                return true;
            }
        }
        false
    };
    let result = (|| -> Result<(), String> {
        let ctx = &mut ctx;
        let state = &mut state;
        let mut held = false;
        if let Some(closed) = closed {
            while next + HOUR_S <= closed {
                if stop_or_memory(ctx) {
                    ctx.report.more_pending = true;
                    return Ok(());
                }
                match ctx.hour::<A>(state, next) {
                    Ok(Step::Done) => {}
                    Ok(Step::Pending) => {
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
            if stop_or_memory(ctx) {
                ctx.report.more_pending = true;
                return Ok(());
            }
            match ctx.hour::<A>(state, hour) {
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
        if let (Some(settled), false) = (settled, held) {
            let mut open = next;
            while open <= now {
                if ctx.report.stopped.is_some() || ctx.report.bytes_written > 0 || ctx.memory_stop()
                {
                    if ctx.memory_stop() && ctx.report.stopped.is_none() {
                        ctx.report.stopped = Some("heap");
                    }
                    ctx.report.more_pending = true;
                    return Ok(());
                }
                match ctx.open_hour_with_check::<A>(state, open, settled, open_check_ctx.as_mut()) {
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
                if stop_or_memory(ctx) {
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
                    if stop_or_memory(ctx) {
                        ctx.report.more_pending = true;
                        return Ok(());
                    }
                    match ctx.hour::<A>(state, hour) {
                        Ok(Step::Done) => {}
                        Ok(Step::Pending) => {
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
        if state.revisit.is_some() || now - state.revisited_at >= REVISIT_INTERVAL_S {
            let mut hour = state.revisit.unwrap_or(revisit_from).max(revisit_from);
            while hour < next {
                if stop_or_memory(ctx) {
                    state.revisit = Some(hour);
                    ctx.report.more_pending = true;
                    return Ok(());
                }
                match ctx.hour::<A>(state, hour) {
                    Ok(Step::Done) => {}
                    Ok(Step::Pending) => {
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
            if stop_or_memory(ctx) {
                ctx.report.more_pending = true;
                return Ok(());
            }
            match ctx.day::<A>(state, day) {
                Ok(Step::Done) => {
                    state.dirty.remove(&day);
                }
                Ok(Step::Pending) => {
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
        Ok(())
    })();
    if let Err(error) = result {
        ctx.report.errors.push(error);
        ctx.report.more_pending = true;
    }
    if let Some(publication) = ctx.publication.take() {
        state.publication = Some(publication);
    }
    if healing && ctx.report.stopped.is_none() {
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
        .open_inventories
        .retain(|h, _| *h >= next && *h <= now + HOUR_S);
    state
        .open_partials
        .retain(|h, _| *h >= next && *h <= now + HOUR_S);
    if let Some(check) = open_check_ctx.as_mut() {
        check.checks.retain(|h, _| *h >= next && *h <= now + HOUR_S);
    }
    state
        .days
        .retain(|d, _| *d >= keep_from || dirty.contains(d));
    state
        .catalog_days
        .retain(|d, _| *d >= keep_from || dirty.contains(d));
    state
        .catalog_hours
        .retain(|h, _| *h >= keep_from || dirty.contains(&(h.div_euclid(DAY_S) * DAY_S)));
    let report = &ctx.report;
    let changed = state_sha256(&state)? != orig_digest;
    if lead
        && (changed
            || report.more_pending
            || report.hours + report.days + report.partials > 0
            || report.deleted > 0)
    {
        state.led = now;
    }
    let mut wrote_state = false;
    if state_sha256(&state)? != orig_digest {
        let value = serde_json::to_value(&state).map_err(|_| "bundle_state_encode")?;
        if !runtime.admin_cas(state_key, record_gen.as_deref(), &value)? {
            ctx.report.more_pending = true;
        }
        wrote_state = true;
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

    fn make_ctx<'s, 'a>(
        store: &'s Store<'a, GateRt>,
        reserve: u32,
        catalog: Head,
    ) -> Ctx<'s, 'a, GateRt> {
        Ctx {
            store,
            cdn_key: "cdn",
            reserve,
            windows: WINDOWS.into(),
            bundles: BUNDLES.into(),
            marker: "summary=",
            now: HOUR + HOUR_S,
            present: HashMap::new(),
            report: BundleReport::default(),
            catalog,
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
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
        let step = ctx
            .open_hour::<FakeFold>(&mut state, HOUR, HOUR + HOUR_S)
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(ctx.report.stopped, Some("call_budget"));
        assert!(ctx.report.more_pending);
        assert_eq!(rt.partial_lists.get(), 0);
        assert!(state.open_partials.is_empty());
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
        let step = ctx_vcpu.day::<FakeFold>(&mut state_vcpu, DAY).unwrap();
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
        let step = ctx_calls.day::<FakeFold>(&mut state_calls, DAY).unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(ctx_calls.report.stopped, Some("call_budget"));
        assert!(ctx_calls.report.more_pending);
        assert_eq!(rt_calls.partial_lists.get(), 0);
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
        let step = ctx.hour::<FakeFold>(&mut state, HOUR).unwrap();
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
        assert!(serde_json::to_value(&state)
            .unwrap()
            .get("open_partials")
            .is_none());

        // Turn 1: cache miss lists once and stores partial=c16.
        let step = ctx
            .open_hour::<FakeFold>(&mut state, HOUR, HOUR + HOUR_S)
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 1);
        let cached_after_1 = state.open_partials.get(&HOUR).cloned().unwrap();
        assert_eq!(cached_after_1.len(), 1);
        assert!(cached_after_1[0].contains("partial=c16-"));

        // Turn 2: reuses cached partial=c16 with zero partial= LISTs and updates cache to c24.
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        ctx.publication = None;
        let step = ctx
            .open_hour::<FakeFold>(&mut state, HOUR, HOUR + HOUR_S)
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 1);
        let cached_after_2 = state.open_partials.get(&HOUR).cloned().unwrap();
        assert_eq!(cached_after_2.len(), 1);
        assert!(cached_after_2[0].contains("partial=c24-"));

        // Turn 3: partial_vanished clears open_partials[&HOUR] without re-listing in this turn.
        rt.objects.borrow_mut().remove(&cached_after_2[0]);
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
            .open_hour::<FakeFold>(&mut state, HOUR, HOUR + HOUR_S)
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 1);
        assert!(ctx.report.errors.is_empty(), "{:?}", ctx.report.errors);
        assert!(!state.open_partials.contains_key(&HOUR));

        // Turn 4: cleared entry forces a fresh partial= LIST and repopulates open_partials.
        rt.remaining.set(64);
        ctx.report = BundleReport::default();
        ctx.publication = None;
        let step = ctx
            .open_hour::<FakeFold>(&mut state, HOUR, HOUR + HOUR_S)
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 2);
        assert!(state.open_partials.contains_key(&HOUR));

        // Hour close always runs partial= LIST, reclaims orphans, and removes open_partials[&HOUR].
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
        let step = ctx.hour::<FakeFold>(&mut state, HOUR).unwrap();
        assert!(matches!(step, Step::Pending));
        assert!(ctx.publication.is_some());
        assert_eq!(ctx.report.hours, 1);
        assert_eq!(rt.partial_lists.get(), 3);
        assert!(!rt.objects.borrow().contains_key(&orphan));
        assert!(!state.open_partials.contains_key(&HOUR));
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
            open_partials: BTreeMap::from([(HOUR, vec![bad_key.clone(), good_key])]),
            ..Default::default()
        };
        let step = ctx
            .open_hour::<FakeFold>(&mut state, HOUR, HOUR + HOUR_S)
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(rt.partial_lists.get(), 0);
        assert_eq!(ctx.report.discarded, 1);
        assert!(!rt.objects.borrow().contains_key(&bad_key));
        let cached = state.open_partials.get(&HOUR).unwrap();
        assert_eq!(cached.len(), 1);
        assert!(cached[0].contains("partial=c6-"));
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
        };

        // 6 windows ending at HOUR+60..=HOUR+360; index 0 + OPEN_BUNDLE_MIN - 1 = 5 ends at HOUR+360.
        let step = ctx
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 300, Some(&mut check_ctx))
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
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 359, Some(&mut check_ctx))
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 1);

        // Same marker and settled == next_settle_at re-lists and builds open_bundle=c6.
        rt.remaining.set(64);
        let step = ctx
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 360, Some(&mut check_ctx))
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
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 720, Some(&mut check_ctx))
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
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 719, Some(&mut check_ctx))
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
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 719, Some(&mut check_ctx))
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 3);

        rt.remaining.set(64);
        let step = ctx
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 720, Some(&mut check_ctx))
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 4);
        assert_eq!(open_bundle_covered(&state, HOUR, 2 * OPEN_BUNDLE_MIN), 12);
        assert!(rt.kv_reads.borrow().is_empty());

        // Closing the hour unconditionally lists regardless of cached OpenCheck.
        ctx.present.insert(DAY, BTreeSet::from([HOUR]));
        rt.remaining.set(64);
        let step = ctx.hour::<FakeFold>(&mut state, HOUR).unwrap();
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
        };
        let step = ctx
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 60, Some(&mut check_ctx))
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(
            rt.kv_reads.borrow().as_slice(),
            std::slice::from_ref(&rum_wm_key)
        );
        assert_eq!(rt.folder_lists.get(), 1);
        assert!(check_ctx.checks.is_empty());

        let step = ctx
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 60, Some(&mut check_ctx))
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
        };
        let step = ctx
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 60, Some(&mut check_ctx))
            .unwrap();
        assert!(matches!(step, Step::Done));
        assert_eq!(rt.folder_lists.get(), 3);
        assert!(check_ctx.checks.contains_key(&HOUR));

        let step = ctx
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 60, Some(&mut check_ctx))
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
        };
        let step = ctx
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 60, Some(&mut check_ctx))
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
        };
        let step = ctx
            .open_hour_with_check::<FakeFold>(&mut state, HOUR, HOUR + 360, Some(&mut check_ctx))
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert!(check_ctx.checks.is_empty());
    }
}
