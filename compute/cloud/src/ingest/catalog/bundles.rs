use super::*;

pub const COVERAGE_LIMIT: usize = 2 * 1024 * 1024;
pub const SUMMARY_INDEX_MAX_BYTES: usize = 4096;
const MAX_SOURCES: usize = 16_384;

/// Compact Parquet footer length, per-row-group layout/byte offsets, and optional large-column
/// byte spans stored on `Coverage` so readers can fetch only needed row groups/columns and the
/// exact footer concurrently in 1 RTT.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SummaryIndex {
    pub footer_len: u64,
    pub rg: Vec<Vec<String>>,
    pub rg_bytes: Vec<(u64, u64)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ins_source: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cols: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rg_cols: Option<Vec<Vec<(usize, u64, u64)>>>,
}

impl SummaryIndex {
    pub fn is_valid_for(&self, file_size: u64) -> bool {
        if self.footer_len == 0
            || self
                .footer_len
                .checked_add(12)
                .is_none_or(|n| n > file_size)
            || self.rg.is_empty()
            || self.rg.len() != self.rg_bytes.len()
        {
            return false;
        }
        let data_end = file_size - self.footer_len - 8;
        if !self
            .rg
            .iter()
            .all(|groups| groups.iter().all(|g| !g.is_empty()))
        {
            return false;
        }
        if !self
            .rg_bytes
            .iter()
            .all(|&(start, end)| start >= 4 && start < end && end <= data_end)
        {
            return false;
        }
        if self
            .ins_source
            .as_ref()
            .is_some_and(|fields| fields.iter().any(String::is_empty))
        {
            return false;
        }
        match (&self.cols, &self.rg_cols) {
            (None, None) => {}
            (Some(cols), Some(rg_cols)) => {
                if cols.is_empty()
                    || cols.iter().any(String::is_empty)
                    || rg_cols.len() != self.rg.len()
                {
                    return false;
                }
                for (entries, &(rg_start, rg_end)) in rg_cols.iter().zip(&self.rg_bytes) {
                    let mut prev_end = rg_start;
                    for &(col_idx, start, end) in entries {
                        if col_idx >= cols.len() || start < prev_end || start >= end || end > rg_end
                        {
                            return false;
                        }
                        prev_end = end;
                    }
                }
            }
            _ => return false,
        }
        serde_json::to_vec(self).is_ok_and(|bytes| bytes.len() <= SUMMARY_INDEX_MAX_BYTES)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Coverage {
    pub file: Output,
    pub start: i64,
    pub end: i64,
    pub windows: BTreeSet<String>,
    pub hours: BTreeMap<i64, Reference>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub hour_window_counts: BTreeMap<i64, u64>,
    pub built_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_index: Option<SummaryIndex>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Inventory {
    pub hour: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_generation: Option<u64>,
    pub generation: u64,
    pub current: Option<Reference>,
    pub windows: BTreeSet<String>,
    /// Snapshotted after the hour closed, so it may build the hour's final bundle.
    #[serde(default)]
    pub closed: bool,
    #[serde(default)]
    pub visited_blocks: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub pending_windows: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub walk_head: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub prior_visited: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior_current: Option<Reference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synced_head: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub synced_blocks: BTreeSet<String>,
}

impl Inventory {
    pub fn new(
        hour: i64,
        reset_generation: Option<u64>,
        generation: u64,
        head: Option<Reference>,
        closed: bool,
    ) -> Self {
        let walk_head = head.as_ref().map(|r| r.key.clone());
        Self {
            hour,
            reset_generation,
            generation,
            current: head,
            windows: BTreeSet::new(),
            closed,
            visited_blocks: BTreeSet::new(),
            pending_windows: BTreeSet::new(),
            walk_head,
            prior_visited: BTreeSet::new(),
            prior_current: None,
            synced_head: None,
            synced_blocks: BTreeSet::new(),
        }
    }

    /// Starts an incremental walk from `head` down to any already-synced block, preserving an
    /// unfinished walk's immutable content-addressed blocks so they are not re-read.
    pub fn refresh(&mut self, generation: u64, head: Option<Reference>, closed: bool) {
        let head_key = head.as_ref().map(|r| r.key.clone());
        let already_synced = (!self.synced_blocks.is_empty() && head_key == self.synced_head)
            || (head.is_none() && self.synced_head.is_none() && self.synced_blocks.is_empty());
        if already_synced {
            self.pending_windows.clear();
            self.visited_blocks.clear();
            self.prior_visited.clear();
            self.prior_current = None;
            self.generation = generation;
            self.closed = closed;
            self.walk_head = None;
            self.current = None;
            return;
        }
        if self.current.is_some() && head.is_some() && head_key == self.walk_head {
            self.generation = self.generation.max(generation);
            self.closed = closed;
            return;
        }
        let head_in_synced = head_key
            .as_deref()
            .is_some_and(|key| self.synced_blocks.contains(key));
        let can_preserve = self.current.is_some()
            && head.is_some()
            && !head_in_synced
            && generation >= self.generation;
        if can_preserve {
            // Keep the larger already-read segment as a continuation when a newer head arrives
            // before the prior walk finishes; block keys are SHA-256 content-addressed and
            // immutable, so reaching any key in `prior_visited` safely skips to `prior_current`.
            if !self.visited_blocks.is_empty()
                && self.visited_blocks.len() >= self.prior_visited.len()
            {
                self.prior_visited = std::mem::take(&mut self.visited_blocks);
                self.prior_current = self.current.take();
            } else {
                self.visited_blocks.clear();
            }
        } else {
            self.pending_windows.clear();
            self.visited_blocks.clear();
            self.prior_visited.clear();
            self.prior_current = None;
        }
        self.generation = generation;
        self.closed = closed;
        self.walk_head = head_key;
        self.current = head;
    }
}

/// Catalog reads and commits made by the `summary_bundle` stage. They stop at the stage's own
/// fold stop ([`crate::ingest::bundle::VCPU_STOP_MS`]), which leaves room for an encode, rather
/// than the ingest commit's [`super::VCPU_STOP_MS`]: stage executions often reach bundling past
/// that, and a gate there left them doing nothing.
pub fn admitted<R: Runtime>(store: &Store<'_, R>) -> bool {
    store.within_wall()
        && store.vcpu_ms() < crate::ingest::bundle::VCPU_STOP_MS
        && super::memory_admitted(store.runtime)
}

pub fn collect<R: Runtime>(
    store: &Store<'_, R>,
    inventory: &mut Inventory,
    reserve: u32,
) -> Result<bool, String> {
    collect_counting(store, inventory, reserve).map(|(done, _)| done)
}

#[inline]
pub(super) fn json_str_len(s: &str) -> usize {
    if s.bytes().all(|b| b >= 0x20 && b != b'"' && b != b'\\') {
        s.len() + 2
    } else {
        crate::ingest::coordinator::json_len_bytes(s)
    }
}

/// Walks pending catalog blocks into `inventory` until `current` hits `None` or an already-synced
/// block, returning `(complete, blocks_read)`.
pub fn collect_counting<R: Runtime>(
    store: &Store<'_, R>,
    inventory: &mut Inventory,
    reserve: u32,
) -> Result<(bool, u32), String> {
    let mut read_count = 0u32;
    let mut size_bound: Option<(usize, usize)> = None;
    while let Some(reference) = inventory.current.clone() {
        if inventory.synced_blocks.contains(&reference.key) {
            inventory.current = None;
            break;
        }
        if inventory.prior_visited.contains(&reference.key) {
            inventory
                .visited_blocks
                .append(&mut inventory.prior_visited);
            inventory.current = inventory.prior_current.take();
            size_bound = None;
            continue;
        }
        if store.runtime.admin_remaining_calls() <= reserve + 1 || !admitted(store) {
            return Ok((false, read_count));
        }
        if inventory.visited_blocks.contains(&reference.key) {
            return Err("catalog_parent_invalid".into());
        }
        let block: Block = read_reserving(store, &reference.key, reserve)?;
        if block.version != VERSION
            || block.service_id != store.service.service_id
            || block.hour != inventory.hour
            || block.generation != reference.generation
            || block.generation > inventory.generation
        {
            return Err("catalog_manifest_invalid".into());
        }
        let (mut upper_bytes, prev_current_len) = match size_bound {
            Some(state) => state,
            None => (
                crate::ingest::coordinator::json_len_bytes(inventory),
                crate::ingest::coordinator::json_len_bytes(&inventory.current),
            ),
        };
        if inventory.visited_blocks.insert(reference.key.clone()) {
            upper_bytes = upper_bytes.saturating_add(json_str_len(&reference.key) + 1);
        }
        if inventory.visited_blocks.len()
            + inventory.prior_visited.len()
            + inventory.synced_blocks.len()
            > MAX_SOURCES
        {
            return Err("catalog_identity_admission".into());
        }
        if block.previous.as_ref().is_some_and(|parent| {
            parent.generation > reference.generation
                || parent.key == reference.key
                || inventory.visited_blocks.contains(&parent.key)
        }) {
            return Err("catalog_parent_invalid".into());
        }
        let was_empty = inventory.pending_windows.is_empty();
        for file in block.summaries {
            let key_len = json_str_len(&file.key);
            if inventory.pending_windows.insert(file.key) {
                upper_bytes = upper_bytes.saturating_add(key_len + 1);
            }
        }
        if was_empty && !inventory.pending_windows.is_empty() {
            // Account for the newly emitted `,"pending_windows":[]` wrapper.
            upper_bytes = upper_bytes.saturating_add(21);
        }
        if inventory.windows.len() + inventory.pending_windows.len() > MAX_SOURCES {
            return Err("catalog_bundle_admission".into());
        }
        if upper_bytes > COVERAGE_LIMIT {
            upper_bytes = crate::ingest::coordinator::json_len_bytes(inventory);
            if upper_bytes > COVERAGE_LIMIT {
                return Err("catalog_bundle_admission".into());
            }
        }
        let next_current_len = crate::ingest::coordinator::json_len_bytes(&block.previous);
        upper_bytes = upper_bytes.saturating_add(next_current_len.saturating_sub(prev_current_len));
        size_bound = Some((upper_bytes, next_current_len));
        read_count += 1;
        inventory.current = block.previous;
    }
    inventory.prior_visited.clear();
    inventory.prior_current = None;
    inventory.windows.append(&mut inventory.pending_windows);
    inventory
        .synced_blocks
        .append(&mut inventory.visited_blocks);
    if let Some(head) = inventory.walk_head.take() {
        inventory.synced_head = Some(head);
    }
    if inventory.windows.len() > MAX_SOURCES
        || crate::ingest::coordinator::json_len_bytes(inventory) > COVERAGE_LIMIT
    {
        return Err("catalog_bundle_admission".into());
    }
    Ok((true, read_count))
}

pub fn load<R: Runtime>(store: &Store<'_, R>, reference: &Reference) -> Result<Coverage, String> {
    load_reserving(store, reference, 0)
}

pub fn load_reserving<R: Runtime>(
    store: &Store<'_, R>,
    reference: &Reference,
    reserve: u32,
) -> Result<Coverage, String> {
    let bytes = store
        .get_direct_with_reserve(&reference.key, COVERAGE_LIMIT, reserve)?
        .ok_or("catalog_object_not_visible")?;
    parse(&bytes)
}

pub fn parse(bytes: &[u8]) -> Result<Coverage, String> {
    let coverage: Coverage = serde_json::from_slice(bytes).map_err(|_| "catalog_object_invalid")?;
    if coverage.windows.len() > MAX_SOURCES
        || coverage.hours.len() > 24
        || coverage.hour_window_counts.len() > 24
    {
        return Err("catalog_bundle_admission".into());
    }
    Ok(coverage)
}

pub enum PublishOutcome {
    /// Deferred due to call/vCPU/heap budget or CAS conflict; retry next execution.
    Deferred,
    /// Committed (or already committed idempotently); carries the active catalog head.
    Published(Head),
    /// Pending publication was superseded by a newer generation, closed hour bundle,
    /// retirement, or retention cutoff. Carries the active catalog head for the rest of the tick.
    Superseded { head: Head, reason: &'static str },
}

pub fn publish<R: Runtime>(
    store: &Store<'_, R>,
    coverage: &Coverage,
    reserve: u32,
) -> Result<PublishOutcome, String> {
    publish_with_watermark(store, coverage, reserve, None, None).map(|(outcome, _)| outcome)
}

/// Like [`publish`], reusing `watermark` when the caller already fetched [`WATERMARK_KEY`].
/// `coverage_files` maps immutable coverage reference keys to their `file.key` so retiring
/// replaced or superseded open bundles skips redundant GETs; the `is_open` closed-hour race check
/// still loads the closed coverage to verify `built_generation` and bounds.
/// Returns `(outcome, Some(record))` when [`WATERMARK_KEY`] was not mutated by a CAS or when
/// `admin_cas_gen` returned the committed generation, or `(outcome, None)` when a CAS conflicted
/// or omitted the new generation.
pub fn publish_with_watermark<R: Runtime>(
    store: &Store<'_, R>,
    coverage: &Coverage,
    reserve: u32,
    watermark: Option<&crate::admin::Record>,
    coverage_files: Option<&BTreeMap<String, String>>,
) -> Result<(PublishOutcome, Option<crate::admin::Record>), String> {
    let runtime = store.runtime;
    let min_calls = if watermark.is_some() { 5 } else { 6 };
    if runtime.admin_remaining_calls() < reserve + min_calls || !admitted(store) {
        return Ok((PublishOutcome::Deferred, watermark.cloned()));
    }
    let record = match watermark {
        Some(rec) => rec.clone(),
        None => runtime
            .admin_get(WATERMARK_KEY)?
            .ok_or("catalog_bundle_not_active")?,
    };
    let mut root = head(&record.value)?;
    if root.version != VERSION || !root.days.contains_key(&day_start(coverage.start)) {
        return Err("catalog_bundle_not_active".into());
    }
    if store.service.log_retention_days > 0 {
        let cutoff = (runtime.now() as i64 - i64::from(store.service.log_retention_days) * 86_400)
            .div_euclid(3600)
            * 3600;
        if (coverage.hours.is_empty() && coverage.start < cutoff)
            || coverage.hours.keys().any(|hour| *hour < cutoff)
        {
            return Ok((
                PublishOutcome::Superseded {
                    head: root,
                    reason: "retention_cutoff",
                },
                Some(record),
            ));
        }
    }
    let body = serde_json::to_vec(coverage).map_err(|e| e.to_string())?;
    if body.len() > COVERAGE_LIMIT {
        return Err("catalog_bundle_admission".into());
    }
    let digest = compute_common::crypto::sha256_hex(&body);
    let key = format!("{}processed/_catalog/{digest}.json", scope(store.service));
    let parsed_kind = super::super::bundle::parse_name(&coverage.file.key).map(|n| n.kind);
    let is_open = parsed_kind == Some(super::super::bundle::NameKind::Open);
    let is_sub = parsed_kind == Some(super::super::bundle::NameKind::Sub);
    let is_day = !is_open && !is_sub && coverage.end - coverage.start == 86_400;
    if is_open {
        if let Some(reference) = root.hour_bundles.get(&coverage.start) {
            let expected_end = coverage.start + 3600;
            if reference.generation <= coverage.built_generation
                || reference.generation > root.generation
            {
                return Err("catalog_bundle_not_active".into());
            }
            let closed = load_reserving(store, reference, reserve)
                .map_err(|_| "catalog_bundle_not_active".to_owned())?;
            let name = super::super::bundle::parse_name(&closed.file.key);
            if closed.built_generation >= reference.generation
                || closed.start != coverage.start
                || closed.end != expected_end
                || !name.is_some_and(|name| name.kind == super::super::bundle::NameKind::Hour)
                || super::file_bounds(&closed.file.key) != Some((coverage.start, expected_end))
            {
                return Err("catalog_bundle_not_active".into());
            }
            return Ok((
                PublishOutcome::Superseded {
                    head: root,
                    reason: "hour_bundle_closed",
                },
                Some(record),
            ));
        }
    }
    let previous = if is_day {
        &root.day_bundles
    } else if is_open {
        &root.open_bundles
    } else if is_sub {
        &root.sub_bundles
    } else {
        &root.hour_bundles
    };
    if previous.get(&coverage.start).is_some_and(|r| r.key == key) {
        return Ok((PublishOutcome::Published(root), Some(record)));
    }
    if root.bundle_retired.contains_key(&coverage.file.key) {
        return Ok((
            PublishOutcome::Superseded {
                head: root,
                reason: "bundle_retired",
            },
            Some(record),
        ));
    }
    if previous
        .get(&coverage.start)
        .is_some_and(|r| r.generation > coverage.built_generation)
    {
        return Ok((
            PublishOutcome::Superseded {
                head: root,
                reason: "newer_generation",
            },
            Some(record),
        ));
    }
    let lookup_file = |reference: &Reference| -> Option<&str> {
        coverage_files
            .and_then(|files| files.get(&reference.key))
            .map(String::as_str)
            .filter(|file| !file.is_empty())
    };
    let mut existing_coverage = None;
    let replaced_file = match previous.get(&coverage.start) {
        Some(reference) => Some(match lookup_file(reference) {
            Some(file) => file.to_owned(),
            None => {
                let loaded = load_reserving(store, reference, reserve)?;
                let file = loaded.file.key.clone();
                existing_coverage = Some(loaded);
                file
            }
        }),
        None => None,
    };
    if replaced_file.as_deref() == Some(coverage.file.key.as_str()) {
        let needs_day_backfill = match (is_day, previous.get(&coverage.start)) {
            (true, Some(reference)) => {
                let existing = match existing_coverage {
                    Some(loaded) => loaded,
                    None => load_reserving(store, reference, reserve)?,
                };
                existing.hour_window_counts != coverage.hour_window_counts
            }
            _ => false,
        };
        if !needs_day_backfill {
            return Ok((PublishOutcome::Published(root), Some(record)));
        }
    }
    let generation = root
        .generation
        .checked_add(1)
        .filter(|n| *n <= 9_007_199_254_740_991)
        .ok_or("catalog_generation_exhausted")?;
    store.put_verified(&key, body)?;
    let at = rfc3339(runtime.now() as i64);
    let manifest = Manifest {
        version: VERSION,
        service_id: store.service.service_id.clone(),
        generation,
        batch: "summary_bundle".into(),
        schema: String::new(),
        committed_at: at.clone(),
        previous: root.manifest.clone(),
        files: Vec::new(),
        summaries: vec![coverage.file.clone()],
        sources: Vec::new(),
        replaces: Vec::new(),
        bytes: 0,
        rows: 0,
        parents: BTreeMap::new(),
    };
    let manifest_key = put_manifest(
        store,
        &manifest,
        &record.value,
        root.reset_generation,
        root.reset_at,
        Some((&root.days, &root.statistics)),
        super::INGEST_MANIFEST_LIMIT,
    )?;
    let reference = Reference { key, generation };
    let grace = if is_open || is_sub {
        super::super::bundle::RETIRE_GRACE_S as u64
    } else {
        super::super::compaction::DELETE_GRACE_S
    };
    if let Some(old_file) = replaced_file.filter(|f| f != &coverage.file.key) {
        root.bundle_retired
            .insert(old_file, runtime.now().saturating_add(grace));
    }
    if is_day {
        root.day_bundles.insert(coverage.start, reference);
    } else if is_open {
        root.open_bundles.insert(coverage.start, reference);
    } else if is_sub {
        root.sub_bundles.insert(coverage.start, reference);
    } else {
        if let Some(open_ref) = root.open_bundles.remove(&coverage.start) {
            let open_file = match lookup_file(&open_ref) {
                Some(file) => Some(file.to_owned()),
                // An open bundle whose coverage is gone has nothing left to retire.
                None => match load_reserving(store, &open_ref, reserve) {
                    Ok(open_cov) => Some(open_cov.file.key),
                    Err(error) if error == "catalog_object_not_visible" => None,
                    Err(error) => return Err(error),
                },
            };
            if let Some(file) = open_file {
                root.bundle_retired.insert(
                    file,
                    runtime
                        .now()
                        .saturating_add(super::super::bundle::RETIRE_GRACE_S as u64),
                );
            }
        }
        root.hour_bundles.insert(coverage.start, reference);
    }
    root.generation = generation;
    root.manifest = Some(manifest_key.clone());
    root.recent.push(Event {
        cursor: format!("{}:{generation}", store.service.service_id),
        generation,
        committed_at: Some(at),
        manifest: Some(manifest_key),
    });
    if root.recent.len() > REPLAY_COMMITS {
        root.recent.drain(..root.recent.len() - REPLAY_COMMITS);
    }
    super::prune_retired_tombstones(&mut root, runtime.now());
    let mut value = record.value;
    value["catalog"] = serde_json::to_value(&root).map_err(|e| e.to_string())?;
    let (committed, new_gen) =
        runtime.admin_cas_gen(WATERMARK_KEY, Some(&record.generation), &value)?;
    if committed {
        let updated = new_gen.map(|generation| crate::admin::Record { generation, value });
        Ok((PublishOutcome::Published(root), updated))
    } else {
        Ok((PublishOutcome::Deferred, None))
    }
}

/// Removes the listed open, hour or day bundle `references` whose objects are gone, in one
/// catalog commit naming their files so delta readers refresh those days. `Ok(None)` when out of
/// budget or the watermark moved; `Ok(Some(head))` is the committed (or already clean) head.
pub fn drop_missing<R: Runtime>(
    store: &Store<'_, R>,
    references: &[(Reference, String)],
    reserve: u32,
) -> Result<Option<Head>, String> {
    let runtime = store.runtime;
    if runtime.admin_remaining_calls() < reserve + 3 || !admitted(store) {
        return Ok(None);
    }
    let record = runtime
        .admin_get(WATERMARK_KEY)?
        .ok_or("catalog_bundle_not_active")?;
    let mut root = head(&record.value)?;
    let mut dropped = Vec::new();
    for map in [
        &mut root.open_bundles,
        &mut root.sub_bundles,
        &mut root.hour_bundles,
        &mut root.day_bundles,
    ] {
        map.retain(|_, reference| {
            let Some((_, file)) = references.iter().find(|(r, _)| r == reference) else {
                return true;
            };
            dropped.push(Output {
                key: file.clone(),
                ..Output::default()
            });
            false
        });
    }
    if dropped.is_empty() {
        return Ok(Some(root));
    }
    let generation = root
        .generation
        .checked_add(1)
        .filter(|n| *n <= 9_007_199_254_740_991)
        .ok_or("catalog_generation_exhausted")?;
    let at = rfc3339(runtime.now() as i64);
    let manifest = Manifest {
        version: VERSION,
        service_id: store.service.service_id.clone(),
        generation,
        batch: "summary_bundle_repair".into(),
        schema: String::new(),
        committed_at: at.clone(),
        previous: root.manifest.clone(),
        files: Vec::new(),
        summaries: dropped,
        sources: Vec::new(),
        replaces: Vec::new(),
        bytes: 0,
        rows: 0,
        parents: BTreeMap::new(),
    };
    let manifest_key = put_manifest(
        store,
        &manifest,
        &record.value,
        root.reset_generation,
        root.reset_at,
        Some((&root.days, &root.statistics)),
        super::INGEST_MANIFEST_LIMIT,
    )?;
    root.generation = generation;
    root.manifest = Some(manifest_key.clone());
    root.recent.push(Event {
        cursor: format!("{}:{generation}", store.service.service_id),
        generation,
        committed_at: Some(at),
        manifest: Some(manifest_key),
    });
    if root.recent.len() > REPLAY_COMMITS {
        root.recent.drain(..root.recent.len() - REPLAY_COMMITS);
    }
    super::prune_retired_tombstones(&mut root, runtime.now());
    let mut value = record.value;
    value["catalog"] = serde_json::to_value(&root).map_err(|e| e.to_string())?;
    if runtime.admin_cas(WATERMARK_KEY, Some(&record.generation), &value)? {
        Ok(Some(root))
    } else {
        Ok(None)
    }
}

pub fn cleanup<R: Runtime>(
    store: &Store<'_, R>,
    record: Option<&crate::admin::Record>,
    reserve: u32,
) -> Result<u64, String> {
    let Some(record) = record else {
        return Ok(0);
    };
    let mut root = head(&record.value)?;
    let now = store.runtime.now();
    let keys = root
        .bundle_retired
        .iter()
        .filter(|(_, at)| **at > 0 && **at <= now)
        .take(1000)
        .map(|(key, _)| key.clone())
        .collect::<Vec<_>>();
    if keys.is_empty() {
        let before_len = root.bundle_retired.len();
        if before_len < 128 {
            return Ok(0);
        }
        super::prune_retired_tombstones(&mut root, now);
        if root.bundle_retired.len() < before_len
            && store.runtime.admin_remaining_calls() > reserve
            && admitted(store)
        {
            let mut value = record.value.clone();
            value["catalog"] = serde_json::to_value(root).map_err(|e| e.to_string())?;
            if !store
                .runtime
                .admin_cas(WATERMARK_KEY, Some(&record.generation), &value)?
            {
                store
                    .runtime
                    .admin_event(serde_json::json!({"event":"catalog.bundle_cleanup_conflict"}));
            }
        }
        return Ok(0);
    }
    if store.runtime.admin_remaining_calls() < reserve + 2 || !admitted(store) {
        return Ok(0);
    }
    // Keys that failed stay due and are retried; a missing object counts as deleted.
    let deleted = store.delete_objects(&keys)?;
    if deleted.deleted.is_empty() {
        return if deleted.failed.is_empty() {
            Ok(0)
        } else {
            Err("catalog_bundle_delete_partial".into())
        };
    }
    for key in &deleted.deleted {
        root.bundle_retired.insert(key.clone(), 0);
    }
    super::prune_retired_tombstones(&mut root, now);
    let mut value = record.value.clone();
    value["catalog"] = serde_json::to_value(root).map_err(|e| e.to_string())?;
    if !store
        .runtime
        .admin_cas(WATERMARK_KEY, Some(&record.generation), &value)?
    {
        store
            .runtime
            .admin_event(serde_json::json!({"event":"catalog.bundle_cleanup_conflict"}));
    }
    Ok(deleted.deleted.len() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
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
        fn admin_get(&self, _: &str) -> Result<Option<Record>, String> {
            Ok(None)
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
            if request.method == "GET" {
                self.gets.set(self.gets.get() + 1);
            }
            let key = request.key.trim_start_matches('/');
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
    fn bundles_collect_rejects_equal_gen_cycle_self_loop_and_upward_parent() {
        let svc = test_service();
        let hour = 1_800_000_000i64;
        let key_a = "processed/_catalog/block-a.json".to_owned();
        let key_b = "processed/_catalog/block-b.json".to_owned();

        // 1. 2-node equal-gen cycle A (gen 5) -> B (gen 5) -> A (gen 5)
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
            objects: RefCell::new(BTreeMap::from([
                (key_a.clone(), serde_json::to_vec(&blk_a).unwrap()),
                (key_b.clone(), serde_json::to_vec(&blk_b).unwrap()),
            ])),
            remaining: Cell::new(20),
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
        let mut inv: Inventory = serde_json::from_value(json!({
            "hour": hour,
            "generation": 5,
            "current": { "key": key_a, "generation": 5 },
            "windows": [],
            "closed": false
        }))
        .unwrap();
        let res = collect(&store, &mut inv, 0);
        assert_eq!(res.err().as_deref(), Some("catalog_parent_invalid"));
        assert!(
            rt.gets.get() <= 2,
            "must terminate immediately after visiting A and B"
        );

        // 2. Cross-tick budget pause (visit A -> Ok(false), resume on B -> Err("catalog_parent_invalid"))
        rt.remaining.set(2);
        rt.gets.set(0);
        let mut inv_pause: Inventory = serde_json::from_value(json!({
            "hour": hour,
            "generation": 5,
            "current": { "key": key_a, "generation": 5 },
            "windows": [],
            "closed": false
        }))
        .unwrap();
        assert_eq!(collect(&store, &mut inv_pause, 0), Ok(false));
        let roundtripped: Inventory =
            serde_json::from_slice(&serde_json::to_vec(&inv_pause).unwrap()).unwrap();
        let mut inv_resumed = roundtripped;
        rt.remaining.set(10);
        assert_eq!(
            collect(&store, &mut inv_resumed, 0).err().as_deref(),
            Some("catalog_parent_invalid")
        );

        let blk_up = Block {
            version: VERSION,
            service_id: svc.service_id.clone(),
            generation: 5,
            hour,
            previous: Some(Reference {
                key: key_b.clone(),
                generation: 6,
            }),
            files: vec![],
            summaries: vec![],
            replaces: vec![],
            committed_at: BTreeMap::new(),
        };
        rt.objects
            .borrow_mut()
            .insert(key_a.clone(), serde_json::to_vec(&blk_up).unwrap());
        rt.remaining.set(10);
        let mut inv_up: Inventory = serde_json::from_value(json!({
            "hour": hour,
            "generation": 6,
            "current": { "key": key_a, "generation": 5 },
            "windows": [],
            "closed": false
        }))
        .unwrap();
        assert_eq!(
            collect(&store, &mut inv_up, 0).err().as_deref(),
            Some("catalog_parent_invalid")
        );
    }

    #[test]
    fn incremental_inventory_reads_only_new_blocks_and_coalesced_heads() {
        let svc = test_service();
        let hour = 1_800_000_000i64;
        let mk_sum = |i: i64| Output {
            key: format!(
                "processed/summary/request/{}summary={}-{}-s{i}-n1.parquet",
                crate::ingest::hour_dir(hour),
                hour + i * 60,
                hour + (i + 1) * 60
            ),
            rows: 1,
            bytes: 100,
            ..Default::default()
        };
        let mk_block = |gen: u64, prev: Option<Reference>, sum_ids: &[i64]| Block {
            version: VERSION,
            service_id: svc.service_id.clone(),
            generation: gen,
            hour,
            previous: prev,
            files: Vec::new(),
            summaries: sum_ids.iter().copied().map(mk_sum).collect(),
            replaces: Vec::new(),
            committed_at: BTreeMap::new(),
        };
        let mut objects = BTreeMap::new();
        let mut prev = None;
        for i in 0..4i64 {
            let key = format!("processed/_catalog/blk-{i}.json");
            let gen = (i + 1) as u64;
            objects.insert(
                key.clone(),
                serde_json::to_vec(&mk_block(gen, prev, &[i])).unwrap(),
            );
            prev = Some(Reference {
                key,
                generation: gen,
            });
        }
        let head_b3 = prev.unwrap();
        let rt = MockRt {
            objects: RefCell::new(objects),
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

        // 1. Initial walk reads all 4 blocks.
        let mut inv = Inventory::new(hour, None, 4, Some(head_b3.clone()), false);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((true, 4)));
        assert_eq!(rt.gets.get(), 4);
        assert_eq!(inv.windows.len(), 4);

        // 2. Refreshing at unchanged generation/head reads 0 blocks.
        rt.gets.set(0);
        inv.refresh(5, Some(head_b3.clone()), false);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((true, 0)));
        assert_eq!(rt.gets.get(), 0);

        // 3. Prepending B4 -> B3 reads only B4.
        let key_b4 = "processed/_catalog/blk-4.json".to_owned();
        rt.objects.borrow_mut().insert(
            key_b4.clone(),
            serde_json::to_vec(&mk_block(5, Some(head_b3.clone()), &[4])).unwrap(),
        );
        let head_b4 = Reference {
            key: key_b4,
            generation: 5,
        };
        rt.gets.set(0);
        inv.refresh(5, Some(head_b4), false);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((true, 1)));
        assert_eq!(rt.gets.get(), 1);
        assert_eq!(inv.windows.len(), 5);

        // 4. Coalesced head B5 -> B3 (skipping B4, carrying sums 4 & 5) stops at B3 in synced_blocks.
        let key_b5 = "processed/_catalog/blk-5-merged.json".to_owned();
        rt.objects.borrow_mut().insert(
            key_b5.clone(),
            serde_json::to_vec(&mk_block(6, Some(head_b3), &[4, 5])).unwrap(),
        );
        rt.gets.set(0);
        inv.refresh(
            6,
            Some(Reference {
                key: key_b5,
                generation: 6,
            }),
            true,
        );
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((true, 1)));
        assert_eq!(rt.gets.get(), 1);
        assert_eq!(inv.windows.len(), 6);
        assert!(inv.closed);

        // 5. Equal-generation cycle above synced_blocks is still rejected.
        let cyc_a = "processed/_catalog/blk-cyc-a.json".to_owned();
        let cyc_b = "processed/_catalog/blk-cyc-b.json".to_owned();
        rt.objects.borrow_mut().insert(
            cyc_a.clone(),
            serde_json::to_vec(&mk_block(
                7,
                Some(Reference {
                    key: cyc_b.clone(),
                    generation: 7,
                }),
                &[],
            ))
            .unwrap(),
        );
        rt.objects.borrow_mut().insert(
            cyc_b.clone(),
            serde_json::to_vec(&mk_block(
                7,
                Some(Reference {
                    key: cyc_a.clone(),
                    generation: 7,
                }),
                &[],
            ))
            .unwrap(),
        );
        inv.refresh(
            7,
            Some(Reference {
                key: cyc_a,
                generation: 7,
            }),
            true,
        );
        assert_eq!(
            collect_counting(&store, &mut inv, 0).err().as_deref(),
            Some("catalog_parent_invalid")
        );
    }

    #[test]
    fn refresh_preserves_in_progress_walk_across_close_advance_and_resets() {
        let svc = test_service();
        let hour = 1_800_000_000i64;
        let mk_sum = |i: i64| Output {
            key: format!(
                "processed/summary/request/{}summary={}-{}-s{i}-n1.parquet",
                crate::ingest::hour_dir(hour),
                hour + i * 60,
                hour + (i + 1) * 60
            ),
            rows: 1,
            bytes: 100,
            ..Default::default()
        };
        let mk_block = |gen: u64, prev: Option<Reference>, sum_ids: &[i64]| Block {
            version: VERSION,
            service_id: svc.service_id.clone(),
            generation: gen,
            hour,
            previous: prev,
            files: Vec::new(),
            summaries: sum_ids.iter().copied().map(mk_sum).collect(),
            replaces: Vec::new(),
            committed_at: BTreeMap::new(),
        };
        let make_chain = |count: usize| {
            let mut objects = BTreeMap::new();
            let mut refs = Vec::new();
            let mut prev = None;
            for i in 0..count {
                let key = format!("processed/_catalog/blk-{i}.json");
                let gen = (i + 1) as u64;
                objects.insert(
                    key.clone(),
                    serde_json::to_vec(&mk_block(gen, prev, &[i as i64])).unwrap(),
                );
                let r = Reference {
                    key,
                    generation: gen,
                };
                refs.push(r.clone());
                prev = Some(r);
            }
            (objects, refs)
        };
        fn make_store<'a>(rt: &'a MockRt, svc: &'a crate::admin::Service) -> Store<'a, MockRt> {
            Store {
                runtime: rt,
                service: svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            }
        }

        // 1. Open hour closes at unchanged head mid-walk: keeps visited blocks and cursor.
        let (objects, refs) = make_chain(8);
        let rt = MockRt {
            objects: RefCell::new(objects),
            remaining: Cell::new(2),
            gets: Cell::new(0),
        };
        let store = make_store(&rt, &svc);
        let mut inv = Inventory::new(hour, None, 4, Some(refs[3].clone()), false);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((false, 1)));
        assert_eq!(inv.visited_blocks, BTreeSet::from([refs[3].key.clone()]));
        assert_eq!(inv.current, Some(refs[2].clone()));
        inv.refresh(4, Some(refs[3].clone()), true);
        assert!(inv.closed);
        assert_eq!(inv.visited_blocks, BTreeSet::from([refs[3].key.clone()]));
        assert_eq!(inv.current, Some(refs[2].clone()));
        rt.remaining.set(10);
        rt.gets.set(0);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((true, 3)));
        assert_eq!(rt.gets.get(), 3);
        assert_eq!(inv.windows.len(), 4);
        assert_eq!(inv.synced_blocks.len(), 4);
        assert_eq!(inv.synced_head.as_deref(), Some(refs[3].key.as_str()));
        assert!(inv.prior_visited.is_empty());
        assert!(inv.prior_current.is_none());

        // 2. Head advances mid-walk with duplicate summary: skips prior_visited across roundtrip.
        let b4_dup_key = "processed/_catalog/blk-4-dup.json".to_owned();
        rt.objects.borrow_mut().insert(
            b4_dup_key.clone(),
            serde_json::to_vec(&mk_block(5, Some(refs[3].clone()), &[3, 4])).unwrap(),
        );
        let b4_dup = Reference {
            key: b4_dup_key,
            generation: 5,
        };
        let mut inv = Inventory::new(hour, None, 4, Some(refs[3].clone()), false);
        rt.remaining.set(3);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((false, 2)));
        inv.refresh(5, Some(b4_dup.clone()), true);
        let mut inv: Inventory =
            serde_json::from_slice(&serde_json::to_vec(&inv).unwrap()).unwrap();
        assert_eq!(
            inv.prior_visited,
            BTreeSet::from([refs[3].key.clone(), refs[2].key.clone()])
        );
        assert_eq!(inv.prior_current, Some(refs[1].clone()));
        assert!(inv.visited_blocks.is_empty());
        rt.remaining.set(10);
        rt.gets.set(0);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((true, 3)));
        assert_eq!(rt.gets.get(), 3);
        assert_eq!(inv.windows.len(), 5);
        assert_eq!(inv.synced_blocks.len(), 5);
        assert_eq!(inv.synced_head.as_deref(), Some(b4_dup.key.as_str()));
        assert!(inv.prior_visited.is_empty());
        assert!(inv.prior_current.is_none());

        // 3. Repeated refresh before hitting prior_visited retains the larger read segment.
        let mut inv = Inventory::new(hour, None, 5, Some(refs[4].clone()), false);
        rt.remaining.set(4);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((false, 3)));
        inv.refresh(7, Some(refs[6].clone()), false);
        rt.remaining.set(2);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((false, 1)));
        inv.refresh(8, Some(refs[7].clone()), true);
        assert_eq!(
            inv.prior_visited,
            BTreeSet::from([
                refs[4].key.clone(),
                refs[3].key.clone(),
                refs[2].key.clone(),
            ])
        );
        assert_eq!(inv.prior_current, Some(refs[1].clone()));
        rt.remaining.set(20);
        rt.gets.set(0);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((true, 5)));
        assert_eq!(rt.gets.get(), 5);
        assert_eq!(inv.windows.len(), 8);
        assert_eq!(inv.synced_blocks.len(), 8);
        assert_eq!(inv.synced_head.as_deref(), Some(refs[7].key.as_str()));

        // 4. Coalesced head skipping prior_visited finishes without adding skipped blocks to synced.
        let skip_key = "processed/_catalog/blk-skip.json".to_owned();
        rt.objects.borrow_mut().insert(
            skip_key.clone(),
            serde_json::to_vec(&mk_block(6, Some(refs[1].clone()), &[2, 3, 4, 5])).unwrap(),
        );
        let skip_ref = Reference {
            key: skip_key.clone(),
            generation: 6,
        };
        let mut inv = Inventory::new(hour, None, 4, Some(refs[3].clone()), false);
        rt.remaining.set(3);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((false, 2)));
        inv.refresh(6, Some(skip_ref), true);
        rt.remaining.set(10);
        rt.gets.set(0);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((true, 3)));
        assert_eq!(rt.gets.get(), 3);
        assert_eq!(
            inv.synced_blocks,
            BTreeSet::from([skip_key.clone(), refs[1].key.clone(), refs[0].key.clone()])
        );
        assert_eq!(inv.windows.len(), 6);
        assert_eq!(inv.synced_head.as_deref(), Some(skip_key.as_str()));

        // 5a. Generation rollback clears unfinished walk state.
        let mut inv = Inventory::new(hour, None, 4, Some(refs[3].clone()), false);
        rt.remaining.set(2);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((false, 1)));
        inv.refresh(2, Some(refs[1].clone()), false);
        assert!(inv.pending_windows.is_empty());
        assert!(inv.visited_blocks.is_empty());
        assert!(inv.prior_visited.is_empty());
        assert!(inv.prior_current.is_none());
        assert_eq!(inv.current, Some(refs[1].clone()));

        // 5b. Missing block after skipping prior_visited fails without advancing synced_head.
        rt.objects.borrow_mut().remove(&refs[2].key);
        let mut inv = Inventory::new(hour, None, 4, Some(refs[3].clone()), false);
        rt.remaining.set(2);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((false, 1)));
        inv.refresh(5, Some(b4_dup), true);
        rt.remaining.set(10);
        assert_eq!(
            collect_counting(&store, &mut inv, 0).err().as_deref(),
            Some("catalog_object_not_visible")
        );
        assert!(inv.synced_head.is_none());
        assert!(inv.synced_blocks.is_empty());
        assert!(inv.windows.is_empty());

        // 5c. Cross-segment equal-generation cycle is still rejected.
        let c1 = "processed/_catalog/cyc-1.json".to_owned();
        let c2 = "processed/_catalog/cyc-2.json".to_owned();
        let c3 = "processed/_catalog/cyc-3.json".to_owned();
        rt.objects.borrow_mut().insert(
            c1.clone(),
            serde_json::to_vec(&mk_block(
                5,
                Some(Reference {
                    key: c2.clone(),
                    generation: 5,
                }),
                &[],
            ))
            .unwrap(),
        );
        rt.objects.borrow_mut().insert(
            c2.clone(),
            serde_json::to_vec(&mk_block(
                5,
                Some(Reference {
                    key: c3.clone(),
                    generation: 5,
                }),
                &[],
            ))
            .unwrap(),
        );
        rt.objects.borrow_mut().insert(
            c3.clone(),
            serde_json::to_vec(&mk_block(
                5,
                Some(Reference {
                    key: c1.clone(),
                    generation: 5,
                }),
                &[],
            ))
            .unwrap(),
        );
        let mut inv = Inventory::new(
            hour,
            None,
            5,
            Some(Reference {
                key: c1,
                generation: 5,
            }),
            false,
        );
        rt.remaining.set(2);
        assert_eq!(collect_counting(&store, &mut inv, 0), Ok((false, 1)));
        inv.refresh(
            5,
            Some(Reference {
                key: c3,
                generation: 5,
            }),
            false,
        );
        rt.remaining.set(10);
        assert_eq!(
            collect_counting(&store, &mut inv, 0).err().as_deref(),
            Some("catalog_parent_invalid")
        );
    }

    #[test]
    fn cleanup_prunes_stale_zero_tombstones_both_with_and_without_due_deletes() {
        struct CleanupRt {
            kv: RefCell<BTreeMap<String, (u64, Value)>>,
            objects: RefCell<BTreeSet<String>>,
            remaining: Cell<u32>,
        }
        impl SetupStores for CleanupRt {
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
        impl Runtime for CleanupRt {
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
                1_800_010_800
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
                Ok(self.kv.borrow().get(key).map(|(g, v)| Record {
                    generation: g.to_string(),
                    value: v.clone(),
                }))
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                let mut kv = self.kv.borrow_mut();
                let current_gen = kv.get(key).map(|(g, _)| g.to_string());
                if current_gen.as_deref() != expected {
                    return Ok(false);
                }
                let next_gen = kv.get(key).map_or(1, |(g, _)| g + 1);
                kv.insert(key.to_owned(), (next_gen, value.clone()));
                Ok(true)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                if request.method == "POST" && request.query == "delete" {
                    let text = std::str::from_utf8(&request.body).unwrap_or("");
                    let mut out = String::from("<DeleteResult>");
                    let mut rest = text;
                    while let Some(s) = rest.find("<Key>") {
                        let after = &rest[s + 5..];
                        let Some(e) = after.find("</Key>") else {
                            break;
                        };
                        let key = &after[..e];
                        self.objects.borrow_mut().remove(key);
                        out.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
                        rest = &after[e + 6..];
                    }
                    out.push_str("</DeleteResult>");
                    return Ok(FosResponse {
                        status: 200,
                        body: out.into_bytes(),
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                Ok(FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
        }

        let svc = test_service();
        let now = 1_800_010_800u64;
        let closed_hour = 1_800_000_000i64;
        let stale_zero = format!(
            "processed/summary_bundle/request/year=2027/month=01/day=15/open_bundle=08-{}-c1-n1-h11.parquet",
            closed_hour * 1000
        );
        let due_key = format!(
            "processed/summary_bundle/request/year=2027/month=01/day=15/open_bundle=08-{}-c2-n2-h22.parquet",
            (closed_hour + 60) * 1000
        );
        let recent_zero = format!(
            "processed/summary_bundle/request/year=2027/month=01/day=15/open_bundle=10-{}-c3-n3-h33.parquet",
            (now as i64 - 60) * 1000
        );
        let make_head = |entries: BTreeMap<String, u64>| Head {
            version: VERSION,
            hour_bundles: BTreeMap::from([(
                closed_hour,
                Reference {
                    key: "processed/_catalog/h08.json".into(),
                    generation: 1,
                },
            )]),
            bundle_retired: entries,
            ..Default::default()
        };

        // Case 1a: Fewer than 128 retired entries skips standalone prune CAS when no delete is due.
        let rt = CleanupRt {
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.to_owned(),
                (
                    1,
                    json!({ "catalog": make_head(BTreeMap::from([
                        (stale_zero.clone(), 0),
                        (recent_zero.clone(), 0),
                    ])) }),
                ),
            )])),
            objects: RefCell::new(BTreeSet::new()),
            remaining: Cell::new(16),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let rec = rt.admin_get(WATERMARK_KEY).unwrap().unwrap();
        assert_eq!(cleanup(&store, Some(&rec), 2).unwrap(), 0);
        assert_eq!(rt.kv.borrow()[WATERMARK_KEY].0, 1);
        let after_head = head(&rt.kv.borrow()[WATERMARK_KEY].1).unwrap();
        assert_eq!(
            after_head.bundle_retired,
            BTreeMap::from([(stale_zero.clone(), 0), (recent_zero.clone(), 0)])
        );

        // Case 1b: At >= 128 retired entries, stale 0-tombstones still prune via standalone CAS.
        let mut many_entries = BTreeMap::from([(stale_zero.clone(), 0), (recent_zero.clone(), 0)]);
        for i in 0..126u64 {
            many_entries.insert(
                format!(
                    "processed/summary_bundle/request/year=2027/month=01/day=15/open_bundle=10-{}-c{i}-n1-h{i:02x}.parquet",
                    (now as i64 - 60) * 1000
                ),
                0,
            );
        }
        let rt1b = CleanupRt {
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.to_owned(),
                (1, json!({ "catalog": make_head(many_entries) })),
            )])),
            objects: RefCell::new(BTreeSet::new()),
            remaining: Cell::new(16),
        };
        let store1b = Store {
            runtime: &rt1b,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let rec1b = rt1b.admin_get(WATERMARK_KEY).unwrap().unwrap();
        assert_eq!(cleanup(&store1b, Some(&rec1b), 2).unwrap(), 0);
        assert_eq!(rt1b.kv.borrow()[WATERMARK_KEY].0, 2);
        let after_head1b = head(&rt1b.kv.borrow()[WATERMARK_KEY].1).unwrap();
        assert!(!after_head1b.bundle_retired.contains_key(&stale_zero));
        assert!(after_head1b.bundle_retired.contains_key(&recent_zero));
        assert_eq!(after_head1b.bundle_retired.len(), 127);

        // Case 2: Due at > 0 delete in a closed hour is deleted AND pruned cleanly alongside stale 0-tombstones.
        let rt2 = CleanupRt {
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.to_owned(),
                (
                    1,
                    json!({ "catalog": make_head(BTreeMap::from([
                        (stale_zero, 0),
                        (due_key.clone(), now - 1),
                        (recent_zero.clone(), 0),
                    ])) }),
                ),
            )])),
            objects: RefCell::new(BTreeSet::from([due_key.clone()])),
            remaining: Cell::new(16),
        };
        let store2 = Store {
            runtime: &rt2,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let rec2 = rt2.admin_get(WATERMARK_KEY).unwrap().unwrap();
        assert_eq!(cleanup(&store2, Some(&rec2), 2).unwrap(), 1);
        assert!(!rt2.objects.borrow().contains(&due_key));
        let after_head2 = head(&rt2.kv.borrow()[WATERMARK_KEY].1).unwrap();
        assert_eq!(
            after_head2.bundle_retired,
            BTreeMap::from([(recent_zero, 0)])
        );
    }

    #[test]
    fn publish_with_watermark_reuses_record_and_returns_none_after_cas() {
        struct PubRt {
            kv: RefCell<BTreeMap<String, (u64, Value)>>,
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            gets: Cell<u32>,
            cas_calls: Cell<u32>,
            conflict: Cell<bool>,
            return_cas_gen: Cell<bool>,
            remaining: Cell<u32>,
        }
        impl SetupStores for PubRt {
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
        impl Runtime for PubRt {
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
                self.gets.set(self.gets.get() + 1);
                Ok(self.kv.borrow().get(key).map(|(g, v)| Record {
                    generation: g.to_string(),
                    value: v.clone(),
                }))
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                self.cas_calls.set(self.cas_calls.get() + 1);
                if self.conflict.get() {
                    return Ok(false);
                }
                let mut kv = self.kv.borrow_mut();
                let current_gen = kv.get(key).map(|(g, _)| g.to_string());
                if current_gen.as_deref() != expected {
                    return Ok(false);
                }
                let next_gen = kv.get(key).map_or(1, |(g, _)| g + 1);
                kv.insert(key.to_owned(), (next_gen, value.clone()));
                Ok(true)
            }
            fn admin_cas_gen(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &Value,
            ) -> Result<(bool, Option<String>), String> {
                if !self.return_cas_gen.get() {
                    return self.admin_cas(key, expected, value).map(|ok| (ok, None));
                }
                let ok = self.admin_cas(key, expected, value)?;
                let gen = ok
                    .then(|| self.kv.borrow().get(key).map(|(g, _)| g.to_string()))
                    .flatten();
                Ok((ok, gen))
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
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
                match self.objects.borrow().get(&key) {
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
                use md5::{Digest, Md5};
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
                let response = self.admin_fos(request)?;
                Ok((response, Some(etag)))
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
        }

        let svc = test_service();
        let hour = 1_800_000_000i64;
        let day = day_start(hour);
        let initial_head = Head {
            version: VERSION,
            generation: 1,
            recent: vec![crate::ingest::catalog::Event {
                cursor: String::new(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, "processed/_catalog/day-1.json".into())]),
            ..Default::default()
        };
        let rt = PubRt {
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.to_owned(),
                (1, json!({ "catalog": initial_head })),
            )])),
            objects: RefCell::new(BTreeMap::new()),
            gets: Cell::new(0),
            cas_calls: Cell::new(0),
            conflict: Cell::new(false),
            return_cas_gen: Cell::new(false),
            remaining: Cell::new(20),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let cov = Coverage {
            file: Output {
                key: format!(
                    "processed/summary_bundle/request/sha256={}/year=2027/month=01/day=15/hour_bundle=08-c1-n1-h11.parquet",
                    "a".repeat(64)
                ),
                rows: 1,
                bytes: 10,
                md5: "md5".into(),
                metadata: None,
                footer_len: None,
            },
            start: hour,
            end: hour + 3600,
            windows: BTreeSet::new(),
            hours: BTreeMap::new(),
            hour_window_counts: BTreeMap::new(),
            built_generation: 1,
            summary_index: None,
        };

        let supplied = rt.admin_get(WATERMARK_KEY).unwrap().unwrap();
        rt.gets.set(0);
        // Budget gate with supplied watermark defers at reserve + 4 and preserves record.
        rt.remaining.set(4);
        let (outcome, returned) =
            publish_with_watermark(&store, &cov, 0, Some(&supplied), None).unwrap();
        assert!(matches!(outcome, PublishOutcome::Deferred));
        assert_eq!(returned.as_ref().map(|r| r.generation.as_str()), Some("1"));
        assert_eq!(rt.gets.get(), 0);

        // CAS conflict returns None so caller drops stale generation.
        rt.remaining.set(20);
        rt.conflict.set(true);
        let (outcome, returned) =
            publish_with_watermark(&store, &cov, 0, Some(&supplied), None).unwrap();
        assert!(matches!(outcome, PublishOutcome::Deferred));
        assert!(returned.is_none());
        assert_eq!(rt.gets.get(), 0);

        // Successful CAS skips admin_get(WATERMARK_KEY) and returns None.
        rt.conflict.set(false);
        rt.remaining.set(20);
        let (outcome, returned) =
            publish_with_watermark(&store, &cov, 0, Some(&supplied), None).unwrap();
        let committed = match outcome {
            PublishOutcome::Published(h) => h,
            _ => panic!("expected Published"),
        };
        assert_eq!(committed.generation, 2);
        assert!(returned.is_none());
        assert_eq!(rt.gets.get(), 0);

        // Idempotent retry against updated watermark skips CAS and returns Some(record).
        let updated = rt.admin_get(WATERMARK_KEY).unwrap().unwrap();
        rt.gets.set(0);
        let cas_before = rt.cas_calls.get();
        let (outcome, returned) =
            publish_with_watermark(&store, &cov, 0, Some(&updated), None).unwrap();
        assert!(matches!(outcome, PublishOutcome::Published(_)));
        assert_eq!(returned.as_ref().map(|r| r.generation.as_str()), Some("2"));
        assert_eq!(rt.gets.get(), 0);
        assert_eq!(rt.cas_calls.get(), cas_before);

        // Successful CAS with admin_cas_gen returning a generation returns Some(updated record).
        rt.return_cas_gen.set(true);
        rt.conflict.set(false);
        rt.remaining.set(20);
        let mut cov_gen = cov.clone();
        cov_gen.start += 3600;
        cov_gen.end += 3600;
        cov_gen.file.key = format!(
            "processed/summary_bundle/request/sha256={}/year=2027/month=01/day=15/hour_bundle=09-c1-n1-h12.parquet",
            "b".repeat(64)
        );
        let (outcome, returned) =
            publish_with_watermark(&store, &cov_gen, 0, Some(&updated), None).unwrap();
        let committed = match outcome {
            PublishOutcome::Published(h) => h,
            _ => panic!("expected Published"),
        };
        assert_eq!(committed.generation, 3);
        assert_eq!(returned.as_ref().map(|r| r.generation.as_str()), Some("3"));
        assert_eq!(rt.gets.get(), 0);
    }

    #[test]
    fn publish_reuses_coverage_files_for_retire_but_keeps_is_open_race_check() {
        struct FilesRt {
            kv: RefCell<BTreeMap<String, (u64, Value)>>,
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            fos_gets: RefCell<Vec<String>>,
            remaining: Cell<u32>,
        }
        impl SetupStores for FilesRt {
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
        impl Runtime for FilesRt {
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
                Ok(self.kv.borrow().get(key).map(|(g, v)| Record {
                    generation: g.to_string(),
                    value: v.clone(),
                }))
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|(g, _)| g.to_string()).as_deref() != expected {
                    return Ok(false);
                }
                let next = kv.get(key).map_or(1, |(g, _)| g + 1);
                kv.insert(key.to_owned(), (next, value.clone()));
                Ok(true)
            }
            fn admin_cas_gen(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &Value,
            ) -> Result<(bool, Option<String>), String> {
                let ok = self.admin_cas(key, expected, value)?;
                let gen_id = ok.then(|| self.kv.borrow()[key].0.to_string());
                Ok((ok, gen_id))
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                use md5::Digest;
                let key = request.key.trim_start_matches('/').to_owned();
                match request.method {
                    "GET" => {
                        self.fos_gets.borrow_mut().push(key.clone());
                        Ok(match self.objects.borrow().get(&key) {
                            Some(body) => FosResponse {
                                status: 200,
                                body: body.clone(),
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
                    "PUT" => {
                        let etag = format!("\"{}\"", hex::encode(md5::Md5::digest(&request.body)));
                        self.objects.borrow_mut().insert(key, request.body);
                        Ok(FosResponse {
                            status: 200,
                            body: Vec::new(),
                            cdn_cache: Some(etag),
                            retry_after: None,
                        })
                    }
                    other => Err(format!("unexpected method {other}")),
                }
            }
            fn admin_fos_etag(
                &self,
                request: FosRequest<'_>,
            ) -> Result<(FosResponse, Option<String>), String> {
                let resp = self.admin_fos(request)?;
                let etag = resp.cdn_cache.clone();
                Ok((resp, etag))
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
        }

        let svc = test_service();
        let day = day_start(1_800_000_000);
        let hour = day + 8 * 3600;
        let old_hour_ref = Reference {
            key: "processed/_catalog/old-hour.json".into(),
            generation: 1,
        };
        let old_open_ref = Reference {
            key: "processed/_catalog/old-open.json".into(),
            generation: 1,
        };
        let old_hour_file = format!(
            "processed/summary_bundle/request/sha256={}/year=2027/month=01/day=15/hour_bundle=08-c1-n1-h01.parquet",
            "1".repeat(64)
        );
        let old_open_file = format!(
            "processed/summary_bundle/request/sha256={}/year=2027/month=01/day=15/open_bundle=08-1800000000000-c1-n1-h01.parquet",
            "2".repeat(64)
        );
        let make_cov = |file_key: String, built_generation: u64| Coverage {
            file: Output {
                key: file_key,
                rows: 1,
                bytes: 10,
                md5: "md5".into(),
                metadata: None,
                footer_len: None,
            },
            start: hour,
            end: hour + 3600,
            windows: BTreeSet::new(),
            hours: BTreeMap::new(),
            hour_window_counts: BTreeMap::new(),
            built_generation,
            summary_index: None,
        };
        let initial_head = Head {
            version: VERSION,
            generation: 2,
            recent: vec![Event {
                cursor: String::new(),
                generation: 2,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, "processed/_catalog/day-1.json".into())]),
            hour_bundles: BTreeMap::from([(hour, old_hour_ref.clone())]),
            open_bundles: BTreeMap::from([(hour, old_open_ref.clone())]),
            ..Default::default()
        };
        let rt = FilesRt {
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.to_owned(),
                (1, json!({ "catalog": initial_head })),
            )])),
            objects: RefCell::new(BTreeMap::new()),
            fos_gets: RefCell::new(Vec::new()),
            remaining: Cell::new(20),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let wm = rt.admin_get(WATERMARK_KEY).unwrap().unwrap();
        let new_hour_cov = make_cov(
            format!(
                "processed/summary_bundle/request/sha256={}/year=2027/month=01/day=15/hour_bundle=08-c2-n2-h02.parquet",
                "3".repeat(64)
            ),
            2,
        );

        // Cache hit skips both replaced and open_bundles GETs and retires the cached files.
        let coverage_files = BTreeMap::from([
            (old_hour_ref.key.clone(), old_hour_file.clone()),
            (old_open_ref.key.clone(), old_open_file.clone()),
        ]);
        let (outcome, _) =
            publish_with_watermark(&store, &new_hour_cov, 0, Some(&wm), Some(&coverage_files))
                .unwrap();
        let committed = match outcome {
            PublishOutcome::Published(h) => h,
            _ => panic!("expected Published"),
        };
        assert!(
            rt.fos_gets.borrow().is_empty(),
            "{:?}",
            rt.fos_gets.borrow()
        );
        assert!(committed.bundle_retired.contains_key(&old_hour_file));
        assert!(committed.bundle_retired.contains_key(&old_open_file));

        // Cache miss and empty entry both fall back to load_reserving.
        let fallback_files = BTreeMap::from([(old_open_ref.key.clone(), String::new())]);
        rt.objects.borrow_mut().insert(
            old_hour_ref.key.clone(),
            serde_json::to_vec(&make_cov(old_hour_file.clone(), 1)).unwrap(),
        );
        rt.objects.borrow_mut().insert(
            old_open_ref.key.clone(),
            serde_json::to_vec(&make_cov(old_open_file.clone(), 1)).unwrap(),
        );
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, json!({ "catalog": initial_head })),
        );
        rt.fos_gets.borrow_mut().clear();
        let (outcome, _) =
            publish_with_watermark(&store, &new_hour_cov, 0, Some(&wm), Some(&fallback_files))
                .unwrap();
        assert!(matches!(outcome, PublishOutcome::Published(_)));
        assert_eq!(
            *rt.fos_gets.borrow(),
            vec![old_hour_ref.key.clone(), old_open_ref.key.clone()]
        );

        // is_open closed-hour race check still fetches and validates closed coverage even on hit.
        let open_cov = make_cov(
            format!(
                "processed/summary_bundle/request/sha256={}/year=2027/month=01/day=15/open_bundle=08-1800000000000-c2-n2-h02.parquet",
                "4".repeat(64)
            ),
            0,
        );
        let race_head = Head {
            version: VERSION,
            generation: 2,
            recent: vec![Event {
                cursor: String::new(),
                generation: 2,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, "processed/_catalog/day-1.json".into())]),
            hour_bundles: BTreeMap::from([(
                hour,
                Reference {
                    key: old_hour_ref.key.clone(),
                    generation: 2,
                },
            )]),
            ..Default::default()
        };
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.to_owned(),
            (1, json!({ "catalog": race_head })),
        );
        // Invalid closed coverage (built_generation >= reference.generation) must still be caught.
        rt.objects.borrow_mut().insert(
            old_hour_ref.key.clone(),
            serde_json::to_vec(&make_cov(old_hour_file.clone(), 2)).unwrap(),
        );
        let race_wm = rt.admin_get(WATERMARK_KEY).unwrap().unwrap();
        rt.fos_gets.borrow_mut().clear();
        let err = match publish_with_watermark(
            &store,
            &open_cov,
            0,
            Some(&race_wm),
            Some(&coverage_files),
        ) {
            Ok(_) => panic!("expected invalid closed coverage error"),
            Err(err) => err,
        };
        assert_eq!(err, "catalog_bundle_not_active");
        assert_eq!(*rt.fos_gets.borrow(), vec![old_hour_ref.key]);
    }

    #[test]
    fn load_reserving_skips_retry_below_reserve_floor() {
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
        let coverage = Coverage {
            file: Output {
                key: format!(
                    "processed/summary_bundle/request/sha256={}/year=2027/month=01/day=15/hour_bundle=08-c1-n1-h11.parquet",
                    "a".repeat(64)
                ),
                rows: 1,
                bytes: 10,
                md5: "md5".into(),
                metadata: None,
                footer_len: None,
            },
            start: 1_800_000_000,
            end: 1_800_003_600,
            windows: BTreeSet::new(),
            hours: BTreeMap::new(),
            hour_window_counts: BTreeMap::new(),
            built_generation: 1,
            summary_index: None,
        };
        let body = serde_json::to_vec(&coverage).unwrap();
        let reference = Reference {
            key: "processed/_catalog/bundle.json".into(),
            generation: 1,
        };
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
            load_reserving(&store_low, &reference, 4).err().as_deref(),
            Some("get_http_503")
        );
        assert_eq!(rt_low.calls.get(), 1);
        assert_eq!(rt_low.remaining.get(), 4);

        let rt_ok = ReserveRt {
            remaining: Cell::new(6),
            calls: Cell::new(0),
            body: body.clone(),
        };
        let store_ok = Store {
            runtime: &rt_ok,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        assert_eq!(load_reserving(&store_ok, &reference, 4).unwrap(), coverage);
        assert_eq!(rt_ok.calls.get(), 2);
        assert_eq!(rt_ok.remaining.get(), 4);

        let rt_default = ReserveRt {
            remaining: Cell::new(2),
            calls: Cell::new(0),
            body,
        };
        let store_default = Store {
            runtime: &rt_default,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        assert_eq!(load(&store_default, &reference).unwrap(), coverage);
        assert_eq!(rt_default.calls.get(), 2);
        assert_eq!(rt_default.remaining.get(), 0);
    }

    #[test]
    fn coverage_hour_window_counts_omits_empty_and_enforces_limit() {
        let mut cov = Coverage {
            file: Output {
                key: format!(
                    "processed/summary_bundle/request/sha256={}/year=2027/month=01/day=15/hour_bundle=08-c1-n1-h11.parquet",
                    "a".repeat(64)
                ),
                rows: 1,
                bytes: 10,
                md5: "md5".into(),
                metadata: None,
                footer_len: None,
            },
            start: 1_800_000_000,
            end: 1_800_003_600,
            windows: BTreeSet::from(["w1.parquet".into()]),
            hours: BTreeMap::new(),
            hour_window_counts: BTreeMap::new(),
            built_generation: 1,
            summary_index: None,
        };
        let hour_json = serde_json::to_string(&cov).unwrap();
        assert!(!hour_json.contains("hour_window_counts"));
        let parsed_legacy = parse(hour_json.as_bytes()).unwrap();
        assert!(parsed_legacy.hour_window_counts.is_empty());

        cov.file.key = format!(
            "processed/summary_bundle/request/sha256={}/year=2027/month=01/day=15/open_bundle=08-1800000120000-c1-n1-h11.parquet",
            "b".repeat(64)
        );
        let open_json = serde_json::to_string(&cov).unwrap();
        assert!(!open_json.contains("hour_window_counts"));

        cov.hour_window_counts = (0..24i64)
            .map(|h| (1_800_000_000 + h * 3600, (h + 1) as u64))
            .collect();
        let day_json = serde_json::to_vec(&cov).unwrap();
        let parsed_ok = parse(&day_json).unwrap();
        assert_eq!(parsed_ok.hour_window_counts.len(), 24);
        assert_eq!(parsed_ok.hour_window_counts[&1_800_000_000], 1);

        cov.hour_window_counts.insert(1_800_000_000 + 24 * 3600, 1);
        let too_many = serde_json::to_vec(&cov).unwrap();
        assert_eq!(
            parse(&too_many).err().as_deref(),
            Some("catalog_bundle_admission")
        );
    }

    #[test]
    fn day_bundle_backfills_hour_window_counts_without_self_retiring() {
        struct BackfillRt {
            kv: RefCell<BTreeMap<String, (u64, Value)>>,
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            cas_calls: Cell<u32>,
            remaining: Cell<u32>,
        }
        impl SetupStores for BackfillRt {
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
        impl Runtime for BackfillRt {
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
                1_800_100_000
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
                Ok(self.kv.borrow().get(key).map(|(g, v)| Record {
                    generation: g.to_string(),
                    value: v.clone(),
                }))
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                self.cas_calls.set(self.cas_calls.get() + 1);
                let mut kv = self.kv.borrow_mut();
                let current_gen = kv.get(key).map(|(g, _)| g.to_string());
                if current_gen.as_deref() != expected {
                    return Ok(false);
                }
                let next_gen = kv.get(key).map_or(1, |(g, _)| g + 1);
                kv.insert(key.to_owned(), (next_gen, value.clone()));
                Ok(true)
            }
            fn admin_cas_gen(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &Value,
            ) -> Result<(bool, Option<String>), String> {
                let ok = self.admin_cas(key, expected, value)?;
                let gen = ok
                    .then(|| self.kv.borrow().get(key).map(|(g, _)| g.to_string()))
                    .flatten();
                Ok((ok, gen))
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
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
                match self.objects.borrow().get(&key) {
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
                use md5::{Digest, Md5};
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
                let response = self.admin_fos(request)?;
                Ok((response, Some(etag)))
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
        }

        let svc = test_service();
        let day = day_start(1_800_000_000);
        let h0 = day;
        let initial_head = Head {
            version: VERSION,
            generation: 1,
            recent: vec![crate::ingest::catalog::Event {
                cursor: String::new(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, "processed/_catalog/day-1.json".into())]),
            ..Default::default()
        };
        let rt = BackfillRt {
            kv: RefCell::new(BTreeMap::from([(
                WATERMARK_KEY.to_owned(),
                (1, json!({ "catalog": initial_head })),
            )])),
            objects: RefCell::new(BTreeMap::new()),
            cas_calls: Cell::new(0),
            remaining: Cell::new(40),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let day_file = Output {
            key: format!(
                "processed/summary_bundle/request/sha256={}/year=2027/month=01/day=15/day_bundle=00-23-c1-n10-h0000000000000001.parquet",
                "a".repeat(64)
            ),
            rows: 10,
            bytes: 100,
            md5: "md5".into(),
            metadata: None,
            footer_len: None,
        };
        let hour_ref = Reference {
            key: "processed/_catalog/hb-00.json".into(),
            generation: 1,
        };
        let legacy = Coverage {
            file: day_file.clone(),
            start: day,
            end: day + 86_400,
            windows: BTreeSet::new(),
            hours: BTreeMap::from([(h0, hour_ref.clone())]),
            hour_window_counts: BTreeMap::new(),
            built_generation: 1,
            summary_index: None,
        };
        let (outcome, wm_after_legacy) =
            publish_with_watermark(&store, &legacy, 0, None, None).unwrap();
        let after_legacy = match outcome {
            PublishOutcome::Published(h) => h,
            _ => panic!("expected Published for legacy day bundle"),
        };
        let legacy_ref = after_legacy.day_bundles[&day].clone();

        // Backfill with cached coverage_files map (lookup_file hit) and exact min_calls = 5.
        let mut backfilled = legacy.clone();
        backfilled.hour_window_counts = BTreeMap::from([(h0, 3)]);
        backfilled.built_generation = after_legacy.generation;
        let files = BTreeMap::from([(legacy_ref.key.clone(), day_file.key.clone())]);
        let wm_rec = wm_after_legacy.unwrap();
        rt.remaining.set(5);
        let cas_before = rt.cas_calls.get();
        let (outcome, wm_after_backfill) =
            publish_with_watermark(&store, &backfilled, 0, Some(&wm_rec), Some(&files)).unwrap();
        let committed = match outcome {
            PublishOutcome::Published(h) => h,
            _ => panic!("expected Published for backfilled day bundle"),
        };
        assert_eq!(committed.generation, after_legacy.generation + 1);
        assert_ne!(committed.day_bundles[&day].key, legacy_ref.key);
        assert!(!committed.bundle_retired.contains_key(&day_file.key));
        assert_eq!(rt.cas_calls.get(), cas_before + 1);
        rt.remaining.set(10);
        let stored = load(&store, &committed.day_bundles[&day]).unwrap();
        assert_eq!(stored.hour_window_counts, BTreeMap::from([(h0, 3)]));

        // Re-publishing the exact same backfilled coverage is a no-op with no extra CAS.
        let cas_before = rt.cas_calls.get();
        let (outcome, _) = publish_with_watermark(
            &store,
            &backfilled,
            0,
            wm_after_backfill.as_ref(),
            Some(&BTreeMap::from([(
                committed.day_bundles[&day].key.clone(),
                day_file.key.clone(),
            )])),
        )
        .unwrap();
        assert!(matches!(outcome, PublishOutcome::Published(_)));
        assert_eq!(rt.cas_calls.get(), cas_before);

        // Uncached lookup_file path also updates counts without self-retiring.
        let mut backfilled2 = backfilled.clone();
        backfilled2.hour_window_counts = BTreeMap::from([(h0, 4)]);
        backfilled2.built_generation = committed.generation;
        let wm_rec2 = rt.admin_get(WATERMARK_KEY).unwrap().unwrap();
        let (outcome, _) =
            publish_with_watermark(&store, &backfilled2, 0, Some(&wm_rec2), None).unwrap();
        let committed2 = match outcome {
            PublishOutcome::Published(h) => h,
            _ => panic!("expected Published for uncached day bundle backfill"),
        };
        assert_eq!(committed2.generation, committed.generation + 1);
        assert!(!committed2.bundle_retired.contains_key(&day_file.key));
    }

    #[test]
    fn sub_bundle_publish_and_drop_missing_use_sub_bundles_map() {
        struct SubRt {
            now: u64,
            kv: RefCell<BTreeMap<String, (u64, Value)>>,
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            remaining: Cell<u32>,
        }
        impl SetupStores for SubRt {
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
        impl Runtime for SubRt {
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
                Ok(self.kv.borrow().get(key).map(|(g, v)| Record {
                    generation: g.to_string(),
                    value: v.clone(),
                }))
            }
            fn admin_cas(
                &self,
                key: &str,
                expected: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                let mut kv = self.kv.borrow_mut();
                let cur = kv.get(key).map(|(g, _)| g.to_string());
                if cur.as_deref() != expected {
                    return Ok(false);
                }
                let next = kv.get(key).map_or(1, |(g, _)| g + 1);
                kv.insert(key.to_owned(), (next, value.clone()));
                Ok(true)
            }
            fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
                self.remaining.set(self.remaining.get().saturating_sub(1));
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
                use md5::{Digest, Md5};
                let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
                let response = self.admin_fos(request)?;
                Ok((response, Some(etag)))
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
        }
        let day = 1_800_000_000 - 1_800_000_000 % 86_400;
        let q0 = day + 7 * 3600;
        let rt = SubRt {
            now: day as u64 + 86_400,
            kv: RefCell::new(BTreeMap::new()),
            objects: RefCell::new(BTreeMap::new()),
            remaining: Cell::new(40),
        };
        let svc = test_service();
        let initial = Head {
            version: VERSION,
            generation: 1,
            recent: vec![crate::ingest::catalog::Event {
                cursor: String::new(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, "processed/_catalog/day.json".into())]),
            ..Default::default()
        };
        rt.kv
            .borrow_mut()
            .insert(WATERMARK_KEY.into(), (1, json!({ "catalog": initial })));
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let sub_file = Output {
            key: format!(
                "processed/summary_bundle/request/sha256={}/{}sub_bundle=07-00-c3-n30-h0000000000000001.parquet",
                "a".repeat(64),
                crate::ingest::bundle::day_dir(q0)
            ),
            rows: 30,
            bytes: 300,
            ..Default::default()
        };
        let cov = Coverage {
            file: sub_file.clone(),
            start: q0,
            end: q0 + 900,
            windows: BTreeSet::new(),
            hours: BTreeMap::new(),
            hour_window_counts: BTreeMap::new(),
            built_generation: 1,
            summary_index: None,
        };
        let PublishOutcome::Published(after) = publish(&store, &cov, 0).unwrap() else {
            panic!("expected Published for sub_bundle");
        };
        let sub_ref = after
            .sub_bundles
            .get(&q0)
            .expect("stored in sub_bundles")
            .clone();
        assert!(after.open_bundles.is_empty());
        assert!(after.hour_bundles.is_empty());
        assert!(after.day_bundles.is_empty());

        let after_drop = drop_missing(&store, &[(sub_ref, sub_file.key)], 0)
            .unwrap()
            .expect("drop_missing committed");
        assert!(after_drop.sub_bundles.is_empty());
    }

    #[test]
    fn summary_index_validates_bounds_and_size_cap() {
        let valid = SummaryIndex {
            footer_len: 100,
            rg: vec![vec!["overview".into()], vec!["urls".into()]],
            rg_bytes: vec![(4, 200), (200, 392)],
            ins_source: Some(vec!["!sampling:unsampled_v2".into()]),
            cols: Some(vec!["ttfb_hist".into()]),
            rg_cols: Some(vec![vec![], vec![(0, 210, 350)]]),
        };
        assert!(valid.is_valid_for(500));
        assert!(!valid.is_valid_for(499));
        assert!(!valid.is_valid_for(111));
        assert!(!SummaryIndex {
            footer_len: 0,
            ..valid.clone()
        }
        .is_valid_for(500));
        assert!(!SummaryIndex {
            rg: vec![vec!["overview".into()]],
            ..valid.clone()
        }
        .is_valid_for(500));
        assert!(!SummaryIndex {
            rg_bytes: vec![(3, 200), (200, 392)],
            ..valid.clone()
        }
        .is_valid_for(500));
        assert!(!SummaryIndex {
            rg_bytes: vec![(200, 200), (200, 392)],
            ..valid.clone()
        }
        .is_valid_for(500));
        assert!(!SummaryIndex {
            ins_source: Some(vec!["".into()]),
            ..valid.clone()
        }
        .is_valid_for(500));
        assert!(!SummaryIndex {
            cols: Some(vec!["ttfb_hist".into()]),
            rg_cols: None,
            ..valid.clone()
        }
        .is_valid_for(500));
        assert!(!SummaryIndex {
            cols: Some(vec!["".into()]),
            rg_cols: Some(vec![vec![], vec![(0, 210, 350)]]),
            ..valid.clone()
        }
        .is_valid_for(500));
        assert!(!SummaryIndex {
            rg_cols: Some(vec![vec![], vec![(1, 210, 350)]]),
            ..valid.clone()
        }
        .is_valid_for(500));
        assert!(!SummaryIndex {
            rg_cols: Some(vec![vec![], vec![(0, 199, 350)]]),
            ..valid.clone()
        }
        .is_valid_for(500));
        assert!(!SummaryIndex {
            rg_cols: Some(vec![vec![], vec![(0, 210, 300), (0, 250, 350)]]),
            ..valid.clone()
        }
        .is_valid_for(500));
        let legacy: SummaryIndex = serde_json::from_str(
            r#"{"footer_len":100,"rg":[["overview"],["urls"]],"rg_bytes":[[4,200],[200,392]]}"#,
        )
        .unwrap();
        assert!(legacy.is_valid_for(500));
        assert_eq!(legacy.cols, None);
        assert_eq!(legacy.rg_cols, None);
        assert!(!serde_json::to_string(&legacy).unwrap().contains("rg_cols"));
        assert!(!SummaryIndex {
            ins_source: Some(vec!["x".repeat(SUMMARY_INDEX_MAX_BYTES)]),
            ..valid
        }
        .is_valid_for(500));
    }
}
