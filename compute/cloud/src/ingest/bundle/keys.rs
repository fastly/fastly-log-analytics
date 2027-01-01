use super::merge::{Acc, Fold};
use crate::ingest::storage::Object;
use std::{cmp::Ordering, collections::BTreeMap};

/// Values kept per field in an hour bundle (fla `TOP_K`).
pub const HOUR_TOP_K: usize = 500;
/// Values kept per field in a day bundle (fla `DAY_BUNDLE_TOP_K`).
pub const DAY_TOP_K: usize = 500;
/// URLs written in a day bundle for `urls/url` (/performance and /origin Slowest URLs).
pub const DAY_URL_K: usize = 1000;
/// ASNs a day bundle writes per `series5` bucket set: the 30 a page shows by default.
pub const SERIES_ASN_TOP_K: usize = 30;
/// Cities a day bundle writes in `series5` (the /network map).
pub const SERIES_CITY_TOP_K: usize = 50;
/// Sources folded per execution, which bounds heap and time per build step.
pub const MAX_SOURCES: usize = 16;
/// Sources folded per open-hour execution for small datasets (`cmcd_summary` and `rum`), so
/// backlogs drain up to Fastly's backend-call, vCPU, and heap caps instead of stopping at
/// `MAX_SOURCES`.
pub(super) const SMALL_MAX_SOURCES: usize = 48;
/// Backend calls kept in reserve by `admin::logs::bundle_stage` so each Compute execution
/// stays <= 22 of Compute's 32-call limit (stopping work at <= 20 calls, plus state CAS and
/// stage tail) and bounds per-execution fold vCPU well under 1,000 ms while still leaving
/// enough headroom for `bundle_stage` to run after earlier stages in a shared tick.
pub const STAGE_CALL_RESERVE: u32 = 11;
/// Backend calls kept in reserve by a chained `summary_bundle` worker execution (which starts
/// with its own fresh 32-call budget and no sibling maintenance stages).
pub const WORKER_CALL_RESERVE: u32 = 6;
/// vCPU a `bundle_stage` execution, which keeps [`STAGE_CALL_RESERVE`] calls, also keeps for its own
/// work around the inline pass: finding the stage, reading worker replies, writing its rows.
pub(super) const STAGE_VCPU_RESERVE_MS: u64 = 200;
/// Folds an open-hour turn reserves backend calls for before it starts; it folds on while
/// calls and vCPU allow.
pub(super) const OPEN_BATCH_SOURCES: usize = 8;
/// Minimum new closed windows in an open hour before writing an `open_bundle=` Parquet snapshot.
pub(super) const OPEN_BUNDLE_MIN: usize = 6;
/// CMCD window summaries average ~20.5 KiB each, so refresh `open_bundle=` every 2 settled windows.
pub(super) const CMCD_OPEN_BUNDLE_MIN: usize = 2;
/// RUM window summaries are only a few KiB each, so refresh `open_bundle=` every 2 settled windows.
pub(super) const RUM_OPEN_BUNDLE_MIN: usize = 2;
/// Refresh `open_bundle=` after at most this many new settled windows even during steady arrivals.
/// Request hours stay at `3 * MAX_SOURCES` (48) to preserve high-rate live-ingest headroom, while
/// CMCD and RUM window summaries are small enough to refresh every 8 windows.
pub(super) const OPEN_BUNDLE_MAX_NEW: usize = 3 * MAX_SOURCES;
pub(super) const SMALL_OPEN_BUNDLE_MAX_NEW: usize = 8;
/// Closed request hours at or above this many windows fold as a balanced tree of nodes, each over
/// up to `SUB_CHUNK` windows or nodes, so hours never re-encode a multi-MiB partial every 1–2 files.
pub(super) const SUB_BUNDLE_MIN: usize = 32;
/// Switch a closed hour out of an existing linear `partial=` into tree-fold once the partial
/// reaches this compressed size (and more than `SUB_CHUNK` windows remain), so passes stop
/// re-encoding a large accumulator per 1–2 files.
pub(super) const TREE_FOLD_SWITCH_PARTIAL_BYTES: u64 = 512 * 1024;
/// Stop growing an open tree-foldable hour's linear `partial=` and switch to quarter-hour
/// `sub_bundle=` slices once the partial reaches this compressed size (or splits across multiple
/// `PARTIAL_PART_LIMIT` objects).
pub(super) const OPEN_SUB_SWITCH_PARTIAL_BYTES: u64 = 512 * 1024;
pub(super) const SUB_CHUNK: usize = 16;
/// Closed request days at or above this many hour bundles fold as a balanced tree of nodes,
/// each over up to `DAY_SUB_CHUNK` hour bundles or nodes (a day has at most 24 hour bundles).
pub(super) const DAY_SUB_BUNDLE_MIN: usize = 8;
pub(super) const DAY_SUB_CHUNK: usize = 4;
/// An hour is closed once ingest has listed raw objects this long past its end plus the log
/// period, so its windows are all written (late ones are caught by the revisit).
pub const CLOSE_SLACK_S: i64 = 600;
/// A fresh state starts this many days back (or the request retention, if shorter).
pub const LOOKBACK_DAYS: i64 = 7;
/// Bundled hours this far behind the forward cursor are re-listed for late windows ...
pub const REVISIT_S: i64 = 48 * 3600;
/// ... this often.
pub const REVISIT_INTERVAL_S: i64 = 6 * 3600;
/// A replaced bundle is deleted this long after its replacement is written, so a reader that
/// listed it can still read it.
pub const RETIRE_GRACE_S: i64 = 600;
/// Catalog bundles are checked for a missing file at most this often (one listing).
pub const HEAL_INTERVAL_S: i64 = 21_600;
/// Closed hours may lag this far behind wall-clock before `bundle_health` reports delayed.
pub const BUNDLE_HEALTH_GRACE_S: i64 = 7200;
pub const STATE_KEY: &str = "summary:bundle_state";
/// The CMCD bundler's state.
pub const CMCD_STATE_KEY: &str = "summary:cmcd_bundle_state";
/// The RUM bundler's state.
pub const RUM_STATE_KEY: &str = "summary:rum_bundle_state";
pub(super) const TABLE: &str = "request";
pub(super) const CMCD_TABLE: &str = "cmcd_summary";
pub(super) const RUM_TABLE: &str = "rum";
pub(super) const HOUR_S: i64 = 3600;
pub const QUARTER_S: i64 = 900;
/// Minimum windows in a 15-minute quarter-hour slice before writing a reader-facing `sub_bundle=`.
pub(super) const SUB_MIN_WINDOWS: usize = 3;
pub(super) const DAY_S: i64 = 86_400;
/// Stop starting work this far into the execution; the Compute limit is 60 s.
pub(super) const WALL_STOP: std::time::Duration = std::time::Duration::from_secs(40);
/// Stop folding once this much vCPU is spent; leaves wide headroom for parquet/zstd write under 1,000 ms.
pub const VCPU_STOP_MS: u64 = 400;
/// Stop folding windows into a tree node once this much vCPU is spent, reserving 120 ms below
/// 500 ms for the packed partial write so `write_ms` does not push an execution past 1,000 ms.
pub(super) const NODE_VCPU_STOP_MS: u64 = 380;
/// The same for a node that merges others, which costs two to four times as much to write.
pub(super) const MERGE_VCPU_STOP_MS: u64 = 320;
/// Hard vCPU ceiling for bypassing [`MERGE_VCPU_STOP_MS`] to pair a second merge node, and for
/// starting another partial encode, on a turn that already spent prior work or stage reserve.
pub(super) const PAIRING_VCPU_STOP_MS: u64 = 550;
/// Hard ceiling for persisting an already-folded tree pair on a non-fresh turn (`750 ms` chain
/// limit minus `120 ms` encode headroom) instead of discarding completed fold work.
pub(super) const TREE_ENCODE_HARD_VCPU_STOP_MS: u64 = 630;
/// The last merge of a tree writes the bundle itself unless it spent this much. Saving the merged
/// node for another execution to read back avoids stacking a ~350-450 ms Parquet write on top of
/// a heavy fold and hitting `BUNDLE_CHAIN_VCPU_STOP_MS` (750 ms).
pub(super) const TREE_FINISH_VCPU_STOP_MS: u64 = 250;
/// Upper bound for predicted fold cost before writing a partial.
pub const WRITE_VCPU_STOP_MS: u64 = 420;
/// Reserve headroom for a ~350-450 ms final Parquet finish plus the state and response tail under
/// `BUNDLE_CHAIN_VCPU_STOP_MS` (750 ms).
pub(super) const FINAL_WRITE_VCPU_STOP_MS: u64 = 250;
/// Snapshot gate for zero-fold rolling `open_bundle=` re-decode turns so a partial decode plus
/// startup work does not starve open-hour refreshes.
pub(super) const OPEN_WRITE_VCPU_STOP_MS: u64 = 380;
/// Combined gate when an open-hour turn would stack `encode_packed_ref()` and `acc.finish()` in
/// the same execution; defer `acc.finish()` onto a zero-fold turn past this point to stay under
/// ~800 ms.
pub(super) const OPEN_COMBINED_WRITE_VCPU_STOP_MS: u64 = 250;
/// Even on the final source (`done + 1 == limit`), never start a large fold past this threshold.
pub(super) const FINAL_FOLD_VCPU_STOP_MS: u64 = 450;
/// Day bundles fold `hour_bundle=` files (~300-350ms each in Wasm) and serialize 24h 111-column
/// Parquet (~420-450ms); stop day folding and defer final day writes earlier under 750ms/1,000ms.
pub const DAY_VCPU_STOP_MS: u64 = 350;
pub const DAY_WRITE_VCPU_STOP_MS: u64 = 220;
/// Self-spent vCPU required before proving a linear partial cannot resume and capping/dropping it.
pub(super) const PARTIAL_CAP_DROP_VCPU_MS: u64 = 380;
pub(super) const DAY_PARTIAL_DROP_VCPU_MS: u64 = 320;
/// Stop folding and defer final serialization once Wasm heap reaches this threshold (of 128 MiB).
pub(super) const HEAP_STOP_MIB: u32 = 88;
/// Stop folding and defer final serialization once Wasm linear memory high-water reaches this threshold (of 128 MiB).
pub const LINEAR_MEMORY_STOP_BYTES: u64 = 96 * 1024 * 1024;
/// Defer final serialization after folding sources when Wasm linear memory high-water leaves headroom tight.
pub const FINAL_LINEAR_MEMORY_STOP_BYTES: u64 = 88 * 1024 * 1024;

/// The fingerprint a `partial=` name carries: its windows, state layout and catalog plan, so a
/// partial written by a build with another plan is never a candidate. Its decode reads
/// fields by position and can misread such a partial, or fail on it every execution.
pub(super) fn partial_fp<'a>(layout: &str, names: impl IntoIterator<Item = &'a str>) -> u64 {
    compute_common::crypto::fnv1a64(
        layout.bytes().chain(*b"\n").chain(
            names
                .into_iter()
                .flat_map(|name| name.bytes().chain(*b"\n")),
        ),
    )
}

/// [`partial_fp`] of a request summary partial.
pub fn partial_fingerprint<'a>(names: impl IntoIterator<Item = &'a str>) -> u64 {
    partial_fp(&Acc::layout(), names)
}

/// `{scope}processed/summary_bundle/{table}/`, holding hour and day bundles.
pub fn bundle_prefix(scope: &str, table: &str) -> String {
    format!("{scope}processed/summary_bundle/{table}/")
}

/// Core Cache surrogate tag for a dataset's cached `summary_bundle` listing for one UTC day.
pub fn bundle_list_surrogate(service_id: &str, dataset: &str, day: i64) -> String {
    let day_start = day.div_euclid(DAY_S) * DAY_S;
    format!("fla-bundle-{service_id}-{dataset}-{day_start}")
}

/// FNV-1a 64 over each file name followed by `\n`, in the order given (callers sort).
pub fn fingerprint<'a>(names: impl IntoIterator<Item = &'a str>) -> u64 {
    compute_common::crypto::fnv1a64(
        names
            .into_iter()
            .flat_map(|name| name.bytes().chain(*b"\n")),
    )
}

pub(super) fn file_name(key: &str) -> &str {
    crate::ingest::file_name(key)
}

/// `year=Y/month=M/day=D/` of `ts`.
pub fn day_dir(ts: i64) -> String {
    crate::ingest::day_dir(ts)
}

/// Rows from a source name's `-n{rows}` suffix; 0 when absent.
pub(super) fn name_rows(key: &str) -> u64 {
    crate::ingest::parse_name_rows(key).unwrap_or(0)
}

pub(super) fn names(keys: &[String]) -> Vec<&str> {
    let mut names: Vec<&str> = keys.iter().map(|k| file_name(k)).collect();
    names.sort_unstable();
    names
}

fn covering(names: &[&str], rows: u64) -> String {
    format!(
        "c{}-n{rows}-h{:016x}.parquet",
        names.len(),
        fingerprint(names.iter().copied())
    )
}

/// The hour bundle covering the window summaries `windows` of the hour at `hour_start`.
pub fn hour_bundle_key(hour_prefix: &str, hour_start: i64, windows: &[String]) -> String {
    let rows = windows.iter().map(|k| name_rows(k)).sum();
    format!(
        "{hour_prefix}{}hour_bundle={:02}-{}",
        day_dir(hour_start),
        hour_start.rem_euclid(DAY_S) / HOUR_S,
        covering(&names(windows), rows)
    )
}

/// The last requests of the hour from `hour_start`, for the next hour's shield join. The
/// `partial=` folder keeps this mutable object out of the CDN cache; its file name keeps it out
/// of the hour's partials.
pub(super) fn hour_end_key(window_prefix: &str, hour_start: i64) -> String {
    format!(
        "{window_prefix}{}partial=edges/last.bin",
        crate::ingest::hour_dir(hour_start)
    )
}

/// The open-hour partial bundle covering `windows` up to `end_ms` (milliseconds).
pub fn open_bundle_key(
    hour_prefix: &str,
    hour_start: i64,
    end_ms: i64,
    windows: &[String],
) -> String {
    let rows = windows.iter().map(|k| name_rows(k)).sum();
    format!(
        "{hour_prefix}{}open_bundle={:02}-{end_ms}-{}",
        day_dir(hour_start),
        hour_start.rem_euclid(DAY_S) / HOUR_S,
        covering(&names(windows), rows)
    )
}

/// The reader-facing 15-minute quarter-hour bundle covering `windows` strictly inside
/// `[quarter_start, quarter_start + 900)`.
pub fn quarter_bundle_key(prefix: &str, quarter_start: i64, windows: &[String]) -> String {
    let rows = windows.iter().map(|k| name_rows(k)).sum();
    let secs = quarter_start.rem_euclid(DAY_S);
    let hh = secs / HOUR_S;
    let mm = (secs % HOUR_S) / 60;
    format!(
        "{prefix}{}sub_bundle={hh:02}-{mm:02}-{}",
        day_dir(quarter_start),
        covering(&names(windows), rows)
    )
}

/// The day bundle covering the hour bundles `hours` of the day at `day_start`.
pub fn day_bundle_key(day_prefix: &str, day_start: i64, hours: &[String]) -> String {
    let rows = hours.iter().map(|k| name_rows(k)).sum();
    format!(
        "{day_prefix}{}day_bundle={}",
        day_dir(day_start),
        covering(&names(hours), rows)
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NameKind {
    Hour,
    Open,
    Sub,
    Day,
    Partial,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BundleName {
    /// The kind of bundle or partial key.
    pub kind: NameKind,
    /// The hour (`HH`) of an hour/open/sub bundle, the day of month of a day bundle, 0 for a partial.
    pub unit: u32,
    /// End timestamp in milliseconds for `NameKind::Open`.
    pub end_ms: Option<i64>,
    /// Quarter-hour start minute (`0`, `15`, `30`, or `45`) for `NameKind::Sub`.
    pub minute: Option<u8>,
    pub count: usize,
    pub rows: u64,
    pub fp: u64,
}

/// Parses an hour bundle, open bundle, quarter-hour sub bundle, day bundle or partial key.
pub fn parse_name(key: &str) -> Option<BundleName> {
    let name = file_name(key).strip_suffix(".parquet")?;
    let (kind, unit, end_ms, minute, rest) = if let Some(rest) = name.strip_prefix("hour_bundle=") {
        let (hh, rest) = rest.split_once('-')?;
        (NameKind::Hour, hh.parse().ok()?, None, None, rest)
    } else if let Some(rest) = name.strip_prefix("open_bundle=") {
        let (hh, rest) = rest.split_once('-')?;
        let (end_ms_str, rest) = rest.split_once('-')?;
        let end_ms: i64 = end_ms_str.parse().ok()?;
        (NameKind::Open, hh.parse().ok()?, Some(end_ms), None, rest)
    } else if let Some(rest) = name.strip_prefix("sub_bundle=") {
        let (hh, rest) = rest.split_once('-')?;
        let (mm, rest) = rest.split_once('-')?;
        let minute: u8 = mm.parse().ok()?;
        if !matches!(minute, 0 | 15 | 30 | 45) {
            return None;
        }
        (NameKind::Sub, hh.parse().ok()?, None, Some(minute), rest)
    } else if let Some(rest) = name.strip_prefix("day_bundle=") {
        let day = key.rsplit('/').nth(1)?.strip_prefix("day=")?.parse().ok()?;
        (NameKind::Day, day, None, None, rest)
    } else {
        (
            NameKind::Partial,
            0,
            None,
            None,
            name.strip_prefix("partial=")?,
        )
    };
    let mut parts = rest.split('-');
    let count = parts.next()?.strip_prefix('c')?.parse().ok()?;
    let rows = parts.next()?.strip_prefix('n')?.parse().ok()?;
    let fp = u64::from_str_radix(parts.next()?.strip_prefix('h')?, 16).ok()?;
    if parts.next().is_some()
        || (matches!(kind, NameKind::Hour | NameKind::Open | NameKind::Sub) && unit > 23)
    {
        return None;
    }
    Some(BundleName {
        kind,
        unit,
        end_ms,
        minute,
        count,
        rows,
        fp,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SubName {
    pub(super) level: u8,
    pub(super) start: usize,
    pub(super) count: usize,
    pub(super) rows: u64,
    pub(super) fp: u64,
}

pub(super) fn sub_bundle_key(
    folder: &str,
    level: u8,
    start: usize,
    count: usize,
    rows: u64,
    fp: u64,
) -> String {
    format!("{folder}partial=sub-L{level}-s{start}-c{count}-n{rows}-h{fp:016x}.parquet")
}

pub(super) fn parse_sub_name(key: &str) -> Option<SubName> {
    let rest = file_name(key)
        .strip_suffix(".parquet")?
        .strip_prefix("partial=sub-L")?;
    let mut parts = rest.split('-');
    let level = parts.next()?.parse().ok()?;
    let start = parts.next()?.strip_prefix('s')?.parse().ok()?;
    let count = parts.next()?.strip_prefix('c')?.parse().ok()?;
    let rows = parts.next()?.strip_prefix('n')?.parse().ok()?;
    let fp = u64::from_str_radix(parts.next()?.strip_prefix('h')?, 16).ok()?;
    if parts.next().is_some() || count == 0 {
        return None;
    }
    Some(SubName {
        level,
        start,
        count,
        rows,
        fp,
    })
}

/// What a reader reads for one closed hour.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HourView {
    /// The hour bundle that covers the listed windows it was built from.
    pub bundle: Option<String>,
    /// Window summaries to read as well: every window without a valid bundle, else the late
    /// windows written after it.
    pub windows: Vec<String>,
}

fn newest_first(a: &Object, b: &Object) -> Ordering {
    b.last_modified
        .cmp(&a.last_modified)
        .then_with(|| b.key.cmp(&a.key))
}

/// Resolves hour `hour` from a LIST of its window folder (`windows`) and a LIST of its day's
/// `summary_bundle` folder (`bundles`). A bundle is valid when the windows listed no later than
/// its `LastModified` are exactly its sources (`c` and `fp`); later windows are read on top. With
/// no valid bundle every window is read.
pub fn hour_view(hour: u32, windows: &[Object], bundles: &[Object]) -> HourView {
    hour_view_marked("summary=", hour, windows, bundles)
}

/// [`hour_view`] over window files whose names start with `marker` (`window=` for CMCD).
pub fn hour_view_marked(
    marker: &str,
    hour: u32,
    windows: &[Object],
    bundles: &[Object],
) -> HourView {
    let windows: Vec<&Object> = windows
        .iter()
        .filter(|o| file_name(&o.key).starts_with(marker))
        .collect();
    let mut candidates: Vec<&Object> = bundles
        .iter()
        .filter(|o| parse_name(&o.key).is_some_and(|n| n.kind == NameKind::Hour && n.unit == hour))
        .collect();
    candidates.sort_by(|a, b| newest_first(a, b));
    for bundle in candidates {
        let name = parse_name(&bundle.key).expect("filtered");
        let (covered, late): (Vec<&Object>, Vec<&Object>) =
            windows
                .iter()
                .partition(|w| match (&w.last_modified, &bundle.last_modified) {
                    (Some(w), Some(b)) => w <= b,
                    _ => true,
                });
        let mut covered: Vec<&str> = covered.iter().map(|o| file_name(&o.key)).collect();
        covered.sort_unstable();
        if covered.len() == name.count && fingerprint(covered.iter().copied()) == name.fp {
            return HourView {
                bundle: Some(bundle.key.clone()),
                windows: late.iter().map(|o| o.key.clone()).collect(),
            };
        }
    }
    HourView {
        bundle: None,
        windows: windows.iter().map(|o| o.key.clone()).collect(),
    }
}

/// Resolves an hour without a valid hour bundle from its `open_bundle=` snapshots: an open
/// bundle covers the name-order prefix of the hour's windows it was built from, so it is valid
/// when the first `c` listed window names match its fingerprint; the windows after that prefix
/// are read on top. The valid snapshot covering the most windows wins.
pub fn open_view_marked(
    marker: &str,
    hour: u32,
    windows: &[Object],
    bundles: &[Object],
) -> Option<HourView> {
    let mut marked: Vec<&Object> = windows
        .iter()
        .filter(|o| file_name(&o.key).starts_with(marker))
        .collect();
    marked.sort_unstable_by(|a, b| file_name(&a.key).cmp(file_name(&b.key)));
    let all_have_lm = marked.iter().all(|o| o.last_modified.is_some());
    let mut candidates: Vec<(usize, &Object, std::collections::BTreeSet<&str>)> = Vec::new();
    for bundle in bundles {
        let Some(name) = parse_name(&bundle.key)
            .filter(|n| n.kind == NameKind::Open && n.unit == hour && n.count <= marked.len())
        else {
            continue;
        };
        if fingerprint(marked[..name.count].iter().map(|o| file_name(&o.key))) == name.fp {
            let rest = marked[name.count..]
                .iter()
                .map(|o| o.key.as_str())
                .collect();
            candidates.push((name.count, bundle, rest));
            continue;
        }
        // Mirror `hour_view_marked` when a late window sorts inside the snapshot's prefix.
        let Some(b_lm) = bundle.last_modified.as_deref().filter(|_| all_have_lm) else {
            continue;
        };
        let (covered, late): (Vec<&Object>, Vec<&Object>) = marked
            .iter()
            .copied()
            .partition(|w| w.last_modified.as_deref().is_some_and(|w_lm| w_lm <= b_lm));
        if covered.len() >= name.count
            && fingerprint(covered[..name.count].iter().map(|o| file_name(&o.key))) == name.fp
        {
            let rest = covered[name.count..]
                .iter()
                .chain(late.iter())
                .map(|o| o.key.as_str())
                .collect();
            candidates.push((name.count, bundle, rest));
        }
    }
    candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| newest_first(a.1, b.1)));
    let (_, bundle, rest) = candidates.into_iter().next()?;
    Some(HourView {
        bundle: Some(bundle.key.clone()),
        windows: windows
            .iter()
            .filter(|o| rest.contains(o.key.as_str()))
            .map(|o| o.key.clone())
            .collect(),
    })
}

/// What a reader reads for a partial hour covered by quarter-hour `sub_bundle=` files.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubView {
    /// `(quarter_start_s, key)` for valid quarter-hour bundles wholly inside `[from, to)`.
    pub bundles: Vec<(i64, String)>,
    /// Window summaries not covered by any selected `sub_bundle=`.
    pub windows: Vec<String>,
}

/// Resolves wholly-inside 15-minute `sub_bundle=` files for hour `hour` within `[from, to)`.
/// Only windows strictly inside `[quarter_start, quarter_start + QUARTER_S]` participate in a
/// quarter's fingerprint; late windows written after the sub-bundle and straddling windows stay
/// in `windows`.
pub fn sub_views_marked(
    marker: &str,
    hour: u32,
    windows: &[Object],
    bundles: &[Object],
    day_start_s: i64,
    from: i64,
    to: i64,
) -> SubView {
    let hour_start = day_start_s + i64::from(hour) * HOUR_S;
    let marked: Vec<&Object> = windows
        .iter()
        .filter(|o| file_name(&o.key).starts_with(marker))
        .collect();
    let mut covered_keys: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
    let mut selected = Vec::new();
    for minute in [0u8, 15, 30, 45] {
        let q_start = hour_start + i64::from(minute) * 60;
        let q_end = q_start + QUARTER_S;
        if q_start < from || q_end > to {
            continue;
        }
        let q_windows: Vec<&Object> = marked
            .iter()
            .copied()
            .filter(|o| {
                crate::ingest::catalog::file_bounds(&o.key)
                    .is_some_and(|(a, b)| a >= q_start && b <= q_end)
            })
            .collect();
        if q_windows.is_empty() {
            continue;
        }
        let mut candidates: Vec<&Object> = bundles
            .iter()
            .filter(|o| {
                parse_name(&o.key).is_some_and(|n| {
                    n.kind == NameKind::Sub && n.unit == hour && n.minute == Some(minute)
                })
            })
            .collect();
        candidates.sort_by(|a, b| newest_first(a, b));
        for bundle in candidates {
            let name = parse_name(&bundle.key).expect("filtered");
            let covered: Vec<&Object> = q_windows
                .iter()
                .copied()
                .filter(|w| match (&w.last_modified, &bundle.last_modified) {
                    (Some(w), Some(b)) => w <= b,
                    _ => true,
                })
                .collect();
            let mut sorted: Vec<&str> = covered.iter().map(|o| file_name(&o.key)).collect();
            sorted.sort_unstable();
            if sorted.len() == name.count && fingerprint(sorted.iter().copied()) == name.fp {
                for w in covered {
                    covered_keys.insert(w.key.as_str());
                }
                selected.push((q_start, bundle.key.clone()));
                break;
            }
        }
    }
    SubView {
        bundles: selected,
        windows: marked
            .into_iter()
            .filter(|o| !covered_keys.contains(o.key.as_str()))
            .map(|o| o.key.clone())
            .collect(),
    }
}

/// The current hour bundle per hour of a `summary_bundle` day folder listing: the newest by
/// `LastModified` (a replaced bundle lingers for [`RETIRE_GRACE_S`]).
pub fn current_hours(listing: &[Object]) -> BTreeMap<u32, Object> {
    let mut out: BTreeMap<u32, Object> = BTreeMap::new();
    for o in listing {
        let Some(name) = parse_name(&o.key).filter(|n| n.kind == NameKind::Hour) else {
            continue;
        };
        match out.get(&name.unit) {
            Some(cur) if newest_first(o, cur) != Ordering::Less => {}
            _ => {
                out.insert(name.unit, o.clone());
            }
        }
    }
    out
}

/// The day bundle that covers exactly the current hour bundles of its day, if any, from a LIST
/// of the day's `summary_bundle` folder.
pub fn day_view(listing: &[Object]) -> Option<String> {
    let current = current_hours(listing);
    let mut names: Vec<&str> = current.values().map(|o| file_name(&o.key)).collect();
    names.sort_unstable();
    let fp = fingerprint(names.iter().copied());
    let mut days: Vec<&Object> = listing
        .iter()
        .filter(|o| parse_name(&o.key).is_some_and(|n| n.kind == NameKind::Day))
        .collect();
    days.sort_by(|a, b| newest_first(a, b));
    days.into_iter()
        .find(|o| parse_name(&o.key).is_some_and(|n| n.count == names.len() && n.fp == fp))
        .map(|o| o.key.clone())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unit {
    Hour,
    Day,
}

impl Unit {
    pub(super) fn top_k(self) -> usize {
        match self {
            Unit::Hour => HOUR_TOP_K,
            Unit::Day => DAY_TOP_K,
        }
    }

    pub(super) fn label(self) -> &'static str {
        match self {
            Unit::Hour => "hour",
            Unit::Day => "day",
        }
    }

    pub(super) fn sub_bundle_min(self) -> usize {
        match self {
            Unit::Hour => SUB_BUNDLE_MIN,
            Unit::Day => DAY_SUB_BUNDLE_MIN,
        }
    }

    pub(super) fn sub_chunk(self) -> usize {
        match self {
            Unit::Hour => SUB_CHUNK,
            Unit::Day => DAY_SUB_CHUNK,
        }
    }
}
