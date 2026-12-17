//! Hour and day summary bundles: the `summary_bundle` maintenance stage merges a
//! closed hour's per-window summaries ([`super::summary`]) into one hour bundle, then a closed
//! day's hour bundles into one day bundle, like fla v3's `hour_bundled`/`day_bundled` rollups.
//! The open hour gets a rolling `open_bundle=` snapshot whose catalog coverage lists its exact
//! windows; the browser merges it with the windows it does not cover.
//!
//! Layout, under `{scope}processed/`:
//! - windows: `summary/{table}/year=Y/month=M/day=D/hour=HH/summary={a}-{b}-{plan}s{shard}-n{rows}.parquet`
//! - hour: `summary_bundle/{table}/year=Y/month=M/day=D/hour_bundle=HH-c{n}-n{rows}-h{fp}.parquet`
//! - day: `summary_bundle/{table}/year=Y/month=M/day=D/day_bundle=c{n}-n{rows}-h{fp}.parquet`
//! - resumable partials (never read by readers): `partial=c{k}-n{rows}-h{fp}.parquet` in the
//!   hour's window folder (hour builds) or the day's `summary_bundle` folder (day builds). The
//!   state is zstd-compressed and split so no object passes `CDN_READ_LIMIT`: the head holds the
//!   first slice, `partial=c{k}-n{rows}-h{fp}-p{i}.parquet` the rest. A partial's `fp` also
//!   covers the fold's state layout ([`partial_fp`]), so one from another layout is never
//!   resumed; it goes with the other stale partials at the next write. One whose bytes do not
//!   decode is deleted at once; one that cannot be read is reported and skipped.
//!
//! A day's hour and day bundles share one folder, so one LIST resolves a closed day and one
//! retention dataset covers both.
//!
//! `c` counts the sources, `n` sums their `-n` rows, and `fp` is [`fingerprint`] over the sorted
//! source file names, so a name says exactly which sources it covers and the same sources always
//! give the same key and bytes. Hour sources are window summaries; day sources are hour bundles.
//!
//! Merge: sums add, min/max keep min/max, HLL sketches max-merge, `sessions` merge by
//! `(ip, ja4)`, `time_series` sums per minute and `overview` keeps one row per hour. Sources fold
//! one at a time in name order and the state is cut after each fold to `summary::TOP_K` values per
//! field (sketches for the top `summary::IP_TOP_K`, only for `summary::IP_SKETCH_FIELDS`; older
//! sources' other sketches are dropped), `SESSION_K` sessions and `DIM_K` values per
//! dim, so a build resumed from a partial gives the same bytes as one that never stopped. The
//! bundle keeps the top [`HOUR_TOP_K`]/[`DAY_TOP_K`] values per field by `(count desc, value
//! asc)`; `field_totals.truncated` marks any field that lost values.
//!
//! v3 groups (`dims`, `series5`, `series1`, `bins`, `assets`, `asset_urls`, `transport`, `origin`,
//! `urls`, `quality`, `ins_url`, `ins_ip`, `ins_lat`, `ins_asn`, `shield_routes`,
//! `filtered_rollups`) sum per value, histograms add bucket-wise,
//! and `series5`/`bins` buckets floor to 5 minutes (hour) or an hour (day). `series1` (/origin's
//! per-minute series) keeps minutes in an hour bundle and is left out of a day bundle. Folding keeps 4x
//! candidates (`DIM_K`, `summary::SERIES_ASN_K`, `summary::SERIES_CITY_K`) by summed requests.
//! An hour bundle writes all of them, because day bundles fold hour bundles; a day bundle writes
//! its top [`DAY_TOP_K`] ([`SERIES_ASN_TOP_K`] for `series5` ASNs, [`SERIES_CITY_TOP_K`] for
//! `series5` cities). `dim_totals.truncated` marks a group field that
//! lost values, whose counts are then lower bounds. Groups added after version 3 shipped
//! (including /security, /fastly-value, /insights, /shielding, `asset_urls`, and
//! `filtered_rollups`) are written only when every source
//! carried their `dim_totals` presence mark, so a bundle over older windows lacks them and readers
//! fall back to raw, as with `_ref_stem`. `sample` keeps the
//! `summary::SAMPLE_K` rows with the smallest `sample_key`. A source of another summary version
//! makes the bundle `mixed`, which readers treat as unknown.

use super::{
    cmcd_summary,
    convert::FastMap,
    hist::Hist,
    hour_dir, raw_key_minute, raw_prefix,
    request_plan::current_request_catalog_plan_id,
    rum_summary, scope,
    storage::{Object, Store, CDN_READ_LIMIT},
    summary::{self, Hll, Out, Ty, C, COLS, DIMS, V},
    WATERMARK_KEY,
};
use crate::shell::Runtime;
use arrow_array::{
    Array, BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMillisecondArray,
};
use parquet::{
    arrow::{
        arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder},
        ProjectionMask,
    },
    file::metadata::KeyValue,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashMap},
};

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
/// Backend calls kept in reserve by `admin::logs::bundle_stage` so each Compute execution
/// stays <= 22 of Compute's 32-call limit (stopping work at <= 20 calls, plus state CAS and
/// stage tail) and bounds per-execution fold vCPU well under 1,000 ms while still leaving
/// enough headroom for `bundle_stage` to run after earlier stages in a shared tick.
pub const STAGE_CALL_RESERVE: u32 = 11;
/// Backend calls kept in reserve by a chained `summary_bundle` worker execution (which starts
/// with its own fresh 32-call budget and no sibling maintenance stages).
pub const WORKER_CALL_RESERVE: u32 = 6;
/// Folds an open-hour turn reserves backend calls for before it starts; it folds on while
/// calls and vCPU allow.
const OPEN_BATCH_SOURCES: usize = 8;
/// Minimum new closed windows in an open hour before writing an `open_bundle=` Parquet snapshot.
const OPEN_BUNDLE_MIN: usize = 6;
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
pub const HEAL_INTERVAL_S: i64 = 300;
pub const STATE_KEY: &str = "summary:bundle_state";
/// The CMCD bundler's state.
pub const CMCD_STATE_KEY: &str = "summary:cmcd_bundle_state";
/// The RUM bundler's state.
pub const RUM_STATE_KEY: &str = "summary:rum_bundle_state";
const TABLE: &str = "request";
const CMCD_TABLE: &str = "cmcd_summary";
const RUM_TABLE: &str = "rum";
const HOUR_S: i64 = 3600;
const DAY_S: i64 = 86_400;
/// Stop starting work this far into the execution; the Compute limit is 60 s.
const WALL_STOP: std::time::Duration = std::time::Duration::from_secs(40);
/// Stop folding once this much vCPU is spent; leaves wide headroom for parquet/zstd write under 1,000 ms.
pub const VCPU_STOP_MS: u64 = 500;
/// Upper bound for predicted fold cost before writing a partial.
pub const WRITE_VCPU_STOP_MS: u64 = 530;
/// Reserve 250 ms for the Parquet finish and 15 ms for the state and response tail.
const FINAL_WRITE_VCPU_STOP_MS: u64 = 435;
/// Even on the final source (`done + 1 == limit`), never start a large fold past this threshold.
const FINAL_FOLD_VCPU_STOP_MS: u64 = 600;
/// Day bundles fold `hour_bundle=` files (~300-350ms each in Wasm) and serialize 24h 106-column
/// Parquet (~420-450ms); stop day folding and defer final day writes earlier under 1,000ms.
pub const DAY_VCPU_STOP_MS: u64 = 350;
pub const DAY_WRITE_VCPU_STOP_MS: u64 = 320;
/// Stop folding and defer final serialization once Wasm heap reaches this threshold (of 128 MiB).
const HEAP_STOP_MIB: u32 = 56;
/// Stop folding and defer final serialization once Wasm linear memory high-water reaches this threshold (of 128 MiB).
pub const LINEAR_MEMORY_STOP_BYTES: u64 = 80 * 1024 * 1024;
/// Defer final serialization after folding sources when Wasm linear memory high-water leaves headroom tight.
pub const FINAL_LINEAR_MEMORY_STOP_BYTES: u64 = 64 * 1024 * 1024;
/// Cap summary Parquet row groups strictly below ArrowWriter's 65,536 auto-split threshold so
/// 106-column null-padding stays small on Wasm heap and `flp_summary_layout` matches 1:1.
const MAX_SUMMARY_RG_ROWS: usize = 4_096;
const PARTIAL_MAGIC: &[u8; 5] = b"FLPB\x0a";
/// A packed partial: [`PACKED_MAGIC`], the object count (u32 LE) and the raw length (u64 LE),
/// then the first slice of the zstd-compressed [`PARTIAL_MAGIC`] body; the rest follows in
/// [`part_key`] objects, each at most the CDN read limit.
const PACKED_MAGIC: &[u8; 5] = b"FLPB\x04";
const PACKED_HEAD: usize = PACKED_MAGIC.len() + 4 + 8;
/// A raw partial is a few times its bundle; larger means a corrupt length.
const PARTIAL_RAW_MAX: u64 = 64 << 20;
/// Cap packed partial chunk objects at 4 MiB (matches `storage::RETRYABLE_PAYLOAD_LIMIT`, half of
/// `CDN_READ_LIMIT`) so single PUTs stay well within Compute Wasm memory headroom.
const PARTIAL_PART_LIMIT: usize = 4 * 1024 * 1024;

fn pack_partial_chunks(
    raw_len: usize,
    mut rest: &[u8],
    limit: usize,
) -> Result<Vec<Vec<u8>>, String> {
    if limit <= PACKED_HEAD {
        return Err("partial_encode_failed".into());
    }
    let mut objects = Vec::new();
    let mut head = Vec::with_capacity(limit.min(PACKED_HEAD + rest.len()));
    head.extend_from_slice(PACKED_MAGIC);
    head.extend_from_slice(&[0; 4]);
    head.extend_from_slice(&(raw_len as u64).to_le_bytes());
    let mut object = head;
    loop {
        let take = rest.len().min(limit - object.len());
        object.extend_from_slice(&rest[..take]);
        rest = &rest[take..];
        objects.push(object);
        if rest.is_empty() {
            break;
        }
        object = Vec::with_capacity(limit.min(rest.len()));
    }
    let count = u32::try_from(objects.len()).map_err(|_| "partial_encode_failed")?;
    objects[0][PACKED_MAGIC.len()..PACKED_MAGIC.len() + 4].copy_from_slice(&count.to_le_bytes());
    Ok(objects)
}

fn pack_partial_split(
    raw_len: usize,
    packed: Vec<u8>,
    limit: usize,
) -> Result<Vec<Vec<u8>>, String> {
    pack_partial_chunks(raw_len, &packed, limit)
}

/// Compresses an encoded partial and splits it into objects of at most `limit` bytes, head first.
#[cfg(test)]
fn pack_partial(raw: &[u8], limit: usize) -> Result<Vec<Vec<u8>>, String> {
    let packed = zstd::bulk::compress(raw, 1).map_err(|_| "partial_encode_failed")?;
    pack_partial_split(raw.len(), packed, limit)
}

/// Compresses an owned encoded partial, dropping `raw` before splitting `packed` across objects.
fn pack_partial_owned(raw: Vec<u8>, limit: usize) -> Result<Vec<Vec<u8>>, String> {
    let raw_len = raw.len();
    let packed = zstd::bulk::compress(&raw, 1).map_err(|_| "partial_encode_failed")?;
    drop(raw);
    pack_partial_split(raw_len, packed, limit)
}

trait PartialSink {
    fn put(&mut self, bytes: &[u8]) -> Result<(), String>;
}

impl PartialSink for Vec<u8> {
    fn put(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.extend_from_slice(bytes);
        Ok(())
    }
}

struct ChunkedSink {
    limit: usize,
    objects: Vec<Vec<u8>>,
    current: Vec<u8>,
}

impl ChunkedSink {
    fn new(limit: usize) -> Result<Self, String> {
        if limit <= PACKED_HEAD {
            return Err("partial_encode_failed".into());
        }
        Ok(Self {
            limit,
            objects: Vec::new(),
            current: vec![0u8; PACKED_HEAD],
        })
    }

    fn finish(mut self, raw_len: usize) -> Result<Vec<Vec<u8>>, String> {
        if self.objects.is_empty() || !self.current.is_empty() {
            self.objects.push(self.current);
        }
        let count = u32::try_from(self.objects.len()).map_err(|_| "partial_encode_failed")?;
        self.objects[0][..PACKED_MAGIC.len()].copy_from_slice(PACKED_MAGIC);
        self.objects[0][PACKED_MAGIC.len()..PACKED_MAGIC.len() + 4]
            .copy_from_slice(&count.to_le_bytes());
        self.objects[0][PACKED_MAGIC.len() + 4..PACKED_HEAD]
            .copy_from_slice(&(raw_len as u64).to_le_bytes());
        Ok(self.objects)
    }
}

impl std::io::Write for ChunkedSink {
    fn write(&mut self, mut buf: &[u8]) -> std::io::Result<usize> {
        let total = buf.len();
        while !buf.is_empty() {
            if self.current.len() == self.limit {
                let full = std::mem::take(&mut self.current);
                self.objects.push(full);
            }
            let avail = self.limit - self.current.len();
            let take = buf.len().min(avail);
            let need = self.current.len() + take;
            if need > self.current.capacity() {
                let target = need.next_power_of_two().min(self.limit);
                self.current.reserve_exact(target - self.current.len());
            }
            self.current.extend_from_slice(&buf[..take]);
            buf = &buf[take..];
        }
        Ok(total)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct CountingZstdWriter {
    encoder: std::io::BufWriter<zstd::stream::write::Encoder<'static, ChunkedSink>>,
    raw_len: usize,
}

impl CountingZstdWriter {
    fn new(limit: usize) -> Result<Self, String> {
        // Fast level -1 cuts Wasm hash-table memory and CPU during partial streaming.
        let encoder = zstd::stream::write::Encoder::new(ChunkedSink::new(limit)?, -1)
            .map_err(|_| "partial_encode_failed")?;
        Ok(Self {
            encoder: std::io::BufWriter::with_capacity(16 * 1024, encoder),
            raw_len: 0,
        })
    }

    fn finish_split(self) -> Result<Vec<Vec<u8>>, String> {
        use std::io::Write;
        let mut encoder = self
            .encoder
            .into_inner()
            .map_err(|_| "partial_encode_failed")?;
        encoder.flush().map_err(|_| "partial_encode_failed")?;
        let sink = encoder.finish().map_err(|_| "partial_encode_failed")?;
        sink.finish(self.raw_len)
    }
}

impl PartialSink for CountingZstdWriter {
    fn put(&mut self, bytes: &[u8]) -> Result<(), String> {
        use std::io::Write;
        self.encoder
            .write_all(bytes)
            .map_err(|_| "partial_encode_failed")?;
        self.raw_len = self
            .raw_len
            .checked_add(bytes.len())
            .ok_or("partial_encode_failed")?;
        Ok(())
    }
}

struct ChunkedVecReader {
    chunks: std::collections::VecDeque<Vec<u8>>,
    pos: usize,
}

impl ChunkedVecReader {
    fn new(objects: Vec<Vec<u8>>) -> Self {
        Self {
            chunks: std::collections::VecDeque::from(objects),
            pos: PACKED_HEAD,
        }
    }
}

impl std::io::Read for ChunkedVecReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let Some(front) = self.chunks.front() else {
                return Ok(0);
            };
            if self.pos < front.len() {
                let n = (front.len() - self.pos).min(buf.len());
                buf[..n].copy_from_slice(&front[self.pos..self.pos + n]);
                self.pos += n;
                if self.pos == front.len() {
                    self.chunks.pop_front();
                    self.pos = 0;
                }
                return Ok(n);
            }
            self.chunks.pop_front();
            self.pos = 0;
        }
    }
}

struct SliceChainReader<'a> {
    head: &'a [u8],
    rest: &'a [Vec<u8>],
    idx: usize,
    pos: usize,
}

impl<'a> SliceChainReader<'a> {
    fn new(head: &'a [u8], rest: &'a [Vec<u8>]) -> Self {
        Self {
            head,
            rest,
            idx: 0,
            pos: 0,
        }
    }
}

impl std::io::Read for SliceChainReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let chunk = if self.idx == 0 {
                self.head
            } else if let Some(slice) = self.rest.get(self.idx - 1) {
                slice.as_slice()
            } else {
                return Ok(0);
            };
            if self.pos < chunk.len() {
                let n = (chunk.len() - self.pos).min(buf.len());
                buf[..n].copy_from_slice(&chunk[self.pos..self.pos + n]);
                self.pos += n;
                return Ok(n);
            }
            self.idx += 1;
            self.pos = 0;
        }
    }
}

/// The object count of a packed partial head.
fn packed_parts(head: &[u8]) -> Option<usize> {
    if head.len() < PACKED_HEAD || !head.starts_with(PACKED_MAGIC) {
        return None;
    }
    let count = u32::from_le_bytes(head[PACKED_MAGIC.len()..][..4].try_into().ok()?);
    usize::try_from(count).ok().filter(|n| *n > 0)
}

/// The encoded partial from all of a packed partial's objects, head first.
fn unpack_partial(objects: &[Vec<u8>]) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let head = objects.first().ok_or("partial_unreadable")?;
    if packed_parts(head) != Some(objects.len()) {
        return Err("partial_unreadable".into());
    }
    let raw_len = u64::from_le_bytes(
        head[PACKED_MAGIC.len() + 4..PACKED_HEAD]
            .try_into()
            .unwrap(),
    );
    if raw_len > PARTIAL_RAW_MAX {
        return Err("partial_unreadable".into());
    }
    let mut decoder = zstd::stream::read::Decoder::new(SliceChainReader::new(
        &head[PACKED_HEAD..],
        &objects[1..],
    ))
    .map_err(|_| "partial_unreadable".to_string())?;
    let mut raw = Vec::with_capacity((raw_len as usize).min(16 << 20));
    decoder
        .by_ref()
        .take(raw_len + 1)
        .read_to_end(&mut raw)
        .map_err(|_| "partial_unreadable".to_string())?;
    if raw.len() as u64 != raw_len || !raw.starts_with(PARTIAL_MAGIC) {
        return Err("partial_unreadable".into());
    }
    Ok(raw)
}

/// Object `i` (from 1) of the packed partial at `head`; [`parse_name`] rejects it.
fn part_key(head: &str, i: usize) -> String {
    format!("{}-p{i}.parquet", head.trim_end_matches(".parquet"))
}

/// A partial that can never be read as it is, so a build skips it rather than retrying it.
fn unreadable(error: &str) -> bool {
    matches!(error, "cdn_body_too_large" | "get_body_too_large")
}

/// Bump when encoded state or fixed processing semantics change outside [`Fold::layout`].
const PARTIAL_VERSION: u32 = 7;

/// The fingerprint a `partial=` name carries: its windows, state layout and catalog plan, so a
/// partial written by a build with another plan is never a candidate. Its decode reads
/// fields by position and can misread such a partial, or fail on it every execution.
fn partial_fp<'a>(layout: &str, names: impl IntoIterator<Item = &'a str>) -> u64 {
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

/// FNV-1a 64 over each file name followed by `\n`, in the order given (callers sort).
pub fn fingerprint<'a>(names: impl IntoIterator<Item = &'a str>) -> u64 {
    compute_common::crypto::fnv1a64(
        names
            .into_iter()
            .flat_map(|name| name.bytes().chain(*b"\n")),
    )
}

fn file_name(key: &str) -> &str {
    super::file_name(key)
}

/// `year=Y/month=M/day=D/` of `ts`.
pub fn day_dir(ts: i64) -> String {
    super::day_dir(ts)
}

/// Rows from a source name's `-n{rows}` suffix; 0 when absent.
fn name_rows(key: &str) -> u64 {
    super::parse_name_rows(key).unwrap_or(0)
}

fn names(keys: &[String]) -> Vec<&str> {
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
    Day,
    Partial,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BundleName {
    pub kind: NameKind,
    /// The hour (`HH`) of an hour/open bundle, the day of month of a day bundle, 0 for a partial.
    pub unit: u32,
    /// End timestamp in milliseconds for `NameKind::Open`.
    pub end_ms: Option<i64>,
    pub count: usize,
    pub rows: u64,
    pub fp: u64,
}

/// Parses an hour bundle, open bundle, day bundle or partial key.
pub fn parse_name(key: &str) -> Option<BundleName> {
    let name = file_name(key).strip_suffix(".parquet")?;
    let (kind, unit, end_ms, rest) = if let Some(rest) = name.strip_prefix("hour_bundle=") {
        let (hh, rest) = rest.split_once('-')?;
        (NameKind::Hour, hh.parse().ok()?, None, rest)
    } else if let Some(rest) = name.strip_prefix("open_bundle=") {
        let (hh, rest) = rest.split_once('-')?;
        let (end_ms_str, rest) = rest.split_once('-')?;
        let end_ms: i64 = end_ms_str.parse().ok()?;
        (NameKind::Open, hh.parse().ok()?, Some(end_ms), rest)
    } else if let Some(rest) = name.strip_prefix("day_bundle=") {
        let day = key.rsplit('/').nth(1)?.strip_prefix("day=")?.parse().ok()?;
        (NameKind::Day, day, None, rest)
    } else {
        (NameKind::Partial, 0, None, name.strip_prefix("partial=")?)
    };
    let mut parts = rest.split('-');
    let count = parts.next()?.strip_prefix('c')?.parse().ok()?;
    let rows = parts.next()?.strip_prefix('n')?.parse().ok()?;
    let fp = u64::from_str_radix(parts.next()?.strip_prefix('h')?, 16).ok()?;
    if parts.next().is_some() || (matches!(kind, NameKind::Hour | NameKind::Open) && unit > 23) {
        return None;
    }
    Some(BundleName {
        kind,
        unit,
        end_ms,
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
    let mut names: Vec<&str> = windows
        .iter()
        .map(|o| file_name(&o.key))
        .filter(|n| n.starts_with(marker))
        .collect();
    names.sort_unstable();
    let mut candidates: Vec<(usize, &Object)> = bundles
        .iter()
        .filter_map(|o| {
            parse_name(&o.key)
                .filter(|n| n.kind == NameKind::Open && n.unit == hour && n.count <= names.len())
                .filter(|n| fingerprint(names[..n.count].iter().copied()) == n.fp)
                .map(|n| (n.count, o))
        })
        .collect();
    candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| newest_first(a.1, b.1)));
    let (count, bundle) = candidates.into_iter().next()?;
    let rest = &names[count..];
    Some(HourView {
        bundle: Some(bundle.key.clone()),
        windows: windows
            .iter()
            .filter(|o| rest.binary_search(&file_name(&o.key)).is_ok())
            .map(|o| o.key.clone())
            .collect(),
    })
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
    fn top_k(self) -> usize {
        match self {
            Unit::Hour => HOUR_TOP_K,
            Unit::Day => DAY_TOP_K,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Unit::Hour => "hour",
            Unit::Day => "day",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Cell {
    Null,
    I(i64),
    F(f64),
    S(String),
    /// A non-empty latency histogram.
    H(Box<Hist>),
    /// Prior time buckets rarely overlap the next fold. Keep their validated bytes compact.
    PackedHist(Box<[u8]>),
    /// An HLL++ distinct-item sketch.
    Sketch(Box<Hll>),
}

#[derive(Clone, Copy)]
enum Op {
    Sum,
    Min,
    Max,
    /// Histograms add bucket by bucket.
    Merge,
    /// HLL++ sketches union register-by-register.
    MergeHll,
}

use Op::{Max, Merge, MergeHll, Min, Sum};

const TS_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::Status4xx, Sum),
    (C::Status5xx, Sum),
    (C::Hits, Sum),
    (C::MissRequests, Sum),
    (C::CacheTotal, Sum),
    (C::RespBytesSum, Sum),
    (C::TtfbSum, Sum),
    (C::TtfbCount, Sum),
];

const OV_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::HitRequests, Sum),
    (C::MissRequests, Sum),
    (C::PassRequests, Sum),
    (C::SynthRequests, Sum),
    (C::OriginRequests, Sum),
    (C::BandwidthSaved, Sum),
    (C::TotalBandwidth, Sum),
    (C::ShieldHits, Sum),
    (C::ShieldTotal, Sum),
    (C::ThreatsBlocked, Sum),
    (C::HitElapsedSum, Sum),
    (C::HitElapsedCount, Sum),
    (C::MissElapsedSum, Sum),
    (C::MissElapsedCount, Sum),
    (C::HitTtfbSum, Sum),
    (C::HitTtfbCount, Sum),
    (C::MissTtfbSum, Sum),
    (C::MissTtfbCount, Sum),
    (C::WaterfallCount, Sum),
    (C::EdgeProcessingSum, Sum),
    (C::OriginWaitSum, Sum),
    (C::OriginDownloadSum, Sum),
    (C::ClientDownloadSum, Sum),
    (C::TtfbHist, Merge),
    (C::ElapsedHist, Merge),
    (C::RttHist, Merge),
    (C::OttfbHist, Merge),
    (C::OttlbHist, Merge),
    (C::WaterfallFirstByteCount, Sum),
    (C::WaterfallLastByteCount, Sum),
];

const SESSION_COLS: &[(C, Op)] = &[
    (C::FirstTs, Min),
    (C::LastTs, Max),
    (C::ReqCount, Sum),
    (C::Country, Min),
    (C::Asn, Min),
    (C::Reqs4xx, Sum),
    (C::Reqs5xx, Sum),
    (C::TotalBytes, Sum),
    (C::RttSum, Sum),
    (C::RttCount, Sum),
    (C::EdgeCount, Sum),
    (C::ShieldCount, Sum),
    (C::UaMin, Min),
    (C::EdgeSidMax, Max),
    (C::CmcdCount, Sum),
];
/// Index of `req_count` in `SESSION_COLS`.
const SESSION_REQS: usize = 2;

const DIM_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::Errors, Sum),
    (C::CacheHits, Sum),
    (C::MissRequests, Sum),
    (C::RespBytesSum, Sum),
    (C::LatUsSum, Sum),
    (C::LatUsCount, Sum),
    (C::Ost5xxCount, Sum),
    (C::OstTotalCount, Sum),
    (C::RttSum, Sum),
    (C::RttCount, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::Status5xx, Sum),
    (C::CwndSum, Sum),
    (C::CwndCount, Sum),
    (C::RttvarSum, Sum),
    (C::RttvarCount, Sum),
    (C::RetransCount, Sum),
    (C::LatSum, Sum),
    (C::LonSum, Sum),
    (C::GeoCount, Sum),
    (C::Label, Min),
    (C::TtfbHist, Merge),
    (C::RttHist, Merge),
    (C::OttfbHist, Merge),
    (C::OttlbHist, Merge),
];

const SERIES_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::Status5xx, Sum),
    (C::RespBytesSum, Sum),
    (C::RttSum, Sum),
    (C::RttCount, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::LatSum, Sum),
    (C::LonSum, Sum),
    (C::GeoCount, Sum),
    (C::Label, Min),
    (C::TtfbHist, Merge),
    (C::ElapsedHist, Merge),
    (C::RttHist, Merge),
    (C::OttfbHist, Merge),
    (C::OttlbHist, Merge),
];

const BIN_COLS: &[(C, Op)] = &[(C::Requests, Sum)];

const TRANSPORT_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::Count, Sum),
    (C::RespBytesSum, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::DeliveryRateSum, Sum),
    (C::DeliveryRateCount, Sum),
    (C::RetransCount, Sum),
    (C::RttHist, Merge),
];

const ORIGIN_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::MissRequests, Sum),
    (C::PassRequests, Sum),
    (C::Ost5xxCount, Sum),
    (C::OstTotalCount, Sum),
    (C::TtfbHist, Merge),
    (C::OttlbHist, Merge),
    (C::OverheadHist, Merge),
    (C::ObytesHist, Merge),
];

const URL_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::ElapsedSum, Sum),
    (C::ElapsedCount, Sum),
    (C::TtfbHist, Merge),
    (C::ElapsedHist, Merge),
];

const QUALITY_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::RttSum, Sum),
    (C::RttCount, Sum),
    (C::RttvarSum, Sum),
    (C::RttvarCount, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::ThroughputSum, Sum),
    (C::ThroughputCount, Sum),
];

const ASSET_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::RespBytesSum, Sum),
    (C::TtfbSum, Sum),
    (C::OriginWaitSum, Sum),
    (C::OriginRequests, Sum),
];
const ASSET_URL_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::RespBytesSum, Sum),
    (C::StatusMin, Min),
    (C::TtlSum, Sum),
];

const HEADER_IP_COLS: &[(C, Op)] = &[(C::ValueMax, Max)];

const BOT_UA_COLS: &[(C, Op)] = &[(C::RespBytesSum, Sum), (C::Requests, Sum), (C::Count, Sum)];

const CRAWLER_UA_COLS: &[(C, Op)] = &[(C::Requests, Sum), (C::RespBytesSum, Sum)];

const TLS_FP_COLS: &[(C, Op)] = &[(C::Requests, Sum), (C::Count, Sum)];

const VALUE_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::RespBytesSum, Sum),
    (C::Count, Sum),
    (C::ElapsedSum, Sum),
    (C::ElapsedCount, Sum),
    (C::IoInSum, Sum),
    (C::IoOutSum, Sum),
    (C::RatioSum, Sum),
    (C::RatioCount, Sum),
];

/// One row per sample key (`value`); `requests` is always 1, so ranking keeps the smallest keys.
/// Floats have no `Min`, so they keep the first source's value, like the strings' `Min` keeps
/// one of equal rows.
const PROXY_COLS: &[(C, Op)] = &[
    (C::Requests, Min),
    (C::Ip, Min),
    (C::Asn, Min),
    (C::RttMin, Min),
    (C::TcpRtt, Min),
    (C::LatSum, Min),
    (C::LonSum, Min),
    (C::Pop, Min),
    (C::Country, Min),
    (C::Label, Min),
];

const SAMPLE_COLS: &[(C, Op)] = &[
    (C::Value, Min),
    (C::TtfbSum, Sum),
    (C::ElapsedUs, Sum),
    (C::OttfbUs, Sum),
    (C::RttSum, Sum),
];

/// `ins_url` (`url` field): `Status5xx` is `status >= 500`; `HitRequests`/`MissRequests`/
/// `PassRequests` count the classified cache outcome of the raw `cache` column.
const INS_URL_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::Errors, Sum),
    (C::Status5xx, Sum),
    (C::HitRequests, Sum),
    (C::MissRequests, Sum),
    (C::PassRequests, Sum),
    (C::Count, Sum),
];

/// `ins_ip` (`ip` baseline, `ip_win` window-side auth/404/request counts + HLL path sketches,
/// plus `stale_browser`, `ip_ls`, `ip_odc`, `ip_ca`, `ip_sh`, `rfd_ja4`, `rfd_ja3`).
const INS_IP_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::Errors, Sum),
    (C::Count, Sum),
    (C::AuthAttempts, Sum),
    (C::IpTotalReqs, Sum),
    (C::ElapsedSum, Sum),
    (C::AuthPathSketch, MergeHll),
    (C::NotFoundPathSketch, MergeHll),
    (C::ElapsedHist, Merge),
];

/// `ins_lat` (`city`, `pop`, `metro_dr`, and `asn_metro` fields): /insights latency and delivery baselines (`ElapsedHist` in µs).
const INS_LAT_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::ElapsedCount, Sum),
    (C::ElapsedHist, Merge),
];

/// `ins_asn` (`asn`, `health`, and `c_type_mix` fields): ASN hosting share, network health, and content-type mix baselines for /insights.
const INS_ASN_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::Count, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::RttvarSum, Sum),
    (C::RttvarCount, Sum),
    (C::RetransSum, Sum),
    (C::RetransCount, Sum),
];

/// `shield_routes` (`route` field): edge `rid` to shield `prid`;
/// `OverheadHist` holds `(edge_ottfb_us - shield_ottfb_us)` and `Errors` counts negative deltas.
const SHIELD_ROUTES_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::OverheadHist, Merge),
    (C::Errors, Sum),
];

const FILTERED_ROLLUPS_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::Count, Sum),
    (C::Errors, Sum),
    (C::Status5xx, Sum),
    (C::CacheHits, Sum),
    (C::HitRequests, Sum),
    (C::MissRequests, Sum),
    (C::PassRequests, Sum),
    (C::ErrorRequests, Sum),
    (C::RespBytesSum, Sum),
    (C::LatUsSum, Sum),
    (C::LatUsCount, Sum),
    (C::Ost5xxCount, Sum),
    (C::OstTotalCount, Sum),
    (C::RttSum, Sum),
    (C::RttCount, Sum),
    (C::PlossSum, Sum),
    (C::PlossCount, Sum),
    (C::CwndSum, Sum),
    (C::CwndCount, Sum),
    (C::RttvarSum, Sum),
    (C::RttvarCount, Sum),
    (C::RetransCount, Sum),
    (C::ElapsedSum, Sum),
    (C::ElapsedCount, Sum),
    (C::DeliveryRateSum, Sum),
    (C::DeliveryRateCount, Sum),
    (C::TtfbHist, Merge),
    (C::ElapsedHist, Merge),
    (C::RttHist, Merge),
    (C::OttfbHist, Merge),
    (C::OttlbHist, Merge),
];

/// A bundle of `(field, value)` rows that sum per value (and, when `timed`, per bucket), cut to
/// the values with the most requests (`cols[0]`) and counted in `dim_totals`.
struct Group {
    name: &'static str,
    cols: &'static [(C, Op)],
    timed: bool,
    /// Field write order; others follow by name.
    fields: &'static [&'static str],
    /// Fields newer than some version-3 summaries: written only when every source has them
    /// (a `dim_totals` row), so a mix with older sources reads as absent, not as a partial sum.
    gated: &'static [&'static str],
}

/// The group of per-minute /origin rows: kept at minutes in hour bundles and dropped from day
/// bundles, which no sub-five-minute series reads.
const MINUTE_GROUP: &str = "series1";

const ORIGIN_SERIES_COLS: &[(C, Op)] = &[
    (C::Requests, Sum),
    (C::CacheStateV2Requests, Sum),
    (C::TtfbHist, Merge),
    (C::OttlbHist, Merge),
];

const GROUPS: [Group; 23] = [
    Group {
        name: "dims",
        cols: DIM_COLS,
        timed: false,
        fields: DIMS,
        gated: &[],
    },
    Group {
        name: "series5",
        cols: SERIES_COLS,
        timed: true,
        fields: &[
            "overall",
            "proto",
            "asn",
            "city",
            summary::METRO_CITY,
            "origin",
        ],
        gated: &["origin", "city", summary::METRO_CITY],
    },
    Group {
        name: MINUTE_GROUP,
        cols: ORIGIN_SERIES_COLS,
        timed: true,
        fields: &["origin"],
        gated: &["origin"],
    },
    Group {
        name: "bins",
        cols: BIN_COLS,
        timed: true,
        fields: &["req_header_size", "verified_bot"],
        gated: &[],
    },
    Group {
        name: "assets",
        cols: ASSET_COLS,
        timed: false,
        fields: &["asset"],
        gated: &[],
    },
    Group {
        name: "transport",
        cols: TRANSPORT_COLS,
        timed: false,
        fields: &["overall", "proto", "connection"],
        gated: &["overall", "proto", "connection"],
    },
    Group {
        name: "origin",
        cols: ORIGIN_COLS,
        timed: false,
        fields: &["overall", "edge", "pop"],
        gated: &["overall", "edge", "pop"],
    },
    Group {
        name: "urls",
        cols: URL_COLS,
        timed: false,
        fields: &["url", "asn", "ttl_bucket"],
        gated: &["url", "asn", "ttl_bucket"],
    },
    Group {
        name: "quality",
        cols: QUALITY_COLS,
        timed: false,
        fields: &["overall", "asn", "region"],
        gated: &["overall", "asn", "region"],
    },
    Group {
        name: "header_ip",
        cols: HEADER_IP_COLS,
        timed: false,
        fields: &["ip"],
        gated: &["ip"],
    },
    Group {
        name: "crawler_ua",
        cols: CRAWLER_UA_COLS,
        timed: false,
        fields: &["ua"],
        gated: &["ua"],
    },
    Group {
        name: "bot_ua",
        cols: BOT_UA_COLS,
        timed: false,
        fields: &["ua"],
        gated: &["ua"],
    },
    Group {
        name: "tls_fp",
        cols: TLS_FP_COLS,
        timed: false,
        fields: &["fp", "fp_country"],
        gated: &["fp", "fp_country"],
    },
    Group {
        name: "value",
        cols: VALUE_COLS,
        timed: true,
        fields: &summary::VALUE_FIELDS,
        gated: &summary::VALUE_FIELDS,
    },
    Group {
        name: "proxy",
        cols: PROXY_COLS,
        timed: false,
        fields: &["sample"],
        gated: &["sample"],
    },
    Group {
        name: "ins_url",
        cols: INS_URL_COLS,
        timed: false,
        fields: &["url", "pcr"],
        gated: &["url", "pcr"],
    },
    Group {
        name: "ins_ip",
        cols: INS_IP_COLS,
        timed: false,
        fields: &[
            "ip",
            "ip_win",
            "stale_browser",
            "ip_odc",
            "ip_sh",
            "rfd_ja4",
            "rfd_ja3",
            "ip_ls",
            "ip_ca",
            "ip_rsa",
            "fp_cov",
        ],
        gated: &[
            "ip",
            "ip_win",
            "stale_browser",
            "ip_odc",
            "ip_sh",
            "rfd_ja4",
            "rfd_ja3",
            "ip_ls",
            "ip_ca",
            "ip_rsa",
            "fp_cov",
        ],
    },
    Group {
        name: "asset_urls",
        cols: ASSET_URL_COLS,
        timed: false,
        fields: &["large", "low_ttl"],
        gated: &["large", "low_ttl"],
    },
    Group {
        name: "ins_lat",
        cols: INS_LAT_COLS,
        timed: false,
        fields: &[
            "city",
            "pop",
            "server_region",
            "ottfb",
            "timeout_split",
            "metro_dr",
            "asn_metro",
        ],
        gated: &[
            "city",
            "pop",
            "server_region",
            "ottfb",
            "timeout_split",
            "metro_dr",
            "asn_metro",
        ],
    },
    Group {
        name: "ins_asn",
        cols: INS_ASN_COLS,
        timed: false,
        fields: &["asn", "health", "c_type_mix"],
        gated: &["asn", "health", "c_type_mix"],
    },
    Group {
        name: "shield_routes",
        cols: SHIELD_ROUTES_COLS,
        timed: false,
        fields: &["route", SHIELD_ROUTE_PROOF],
        gated: &["route", SHIELD_ROUTE_PROOF],
    },
    Group {
        name: "filtered_rollups",
        cols: FILTERED_ROLLUPS_COLS,
        timed: false,
        fields: &summary::FILTERED_ROLLUP_FIELDS,
        gated: &summary::FILTERED_ROLLUP_FIELDS,
    },
    Group {
        name: "ins_source",
        cols: &[],
        timed: false,
        fields: &[],
        gated: &[],
    },
];

#[inline]
fn group_index(name: &str) -> Option<usize> {
    match name {
        "dims" => Some(0),
        "series5" => Some(1),
        MINUTE_GROUP => Some(2),
        "bins" => Some(3),
        "assets" => Some(4),
        "transport" => Some(5),
        "origin" => Some(6),
        "urls" => Some(7),
        "quality" => Some(8),
        "header_ip" => Some(9),
        "crawler_ua" => Some(10),
        "bot_ua" => Some(11),
        "tls_fp" => Some(12),
        "value" => Some(13),
        "proxy" => Some(14),
        "ins_url" => Some(15),
        "ins_ip" => Some(16),
        "asset_urls" => Some(17),
        "ins_lat" => Some(18),
        "ins_asn" => Some(19),
        "shield_routes" => Some(20),
        "filtered_rollups" => Some(21),
        "ins_source" => Some(22),
        _ => None,
    }
}

impl Group {
    /// Candidate values kept per field while folding: 4x what a final bundle writes.
    fn keep(&self, field: &str) -> usize {
        match (self.name, field) {
            ("series5", "asn") => summary::SERIES_ASN_K,
            ("series5", "city" | summary::METRO_CITY) => summary::SERIES_CITY_K,
            ("urls", "url") => summary::URL_K,
            ("header_ip", _) => summary::HEADER_IP_K,
            ("tls_fp", _) => summary::TLS_FP_K,
            ("value", field) => summary::value_keep(field),
            ("asset_urls", _) => summary::ASSET_URL_K,
            ("proxy", _) => summary::SAMPLE_K,
            ("ins_url", _) => summary::INS_URL_K,
            ("ins_ip", _) => summary::INS_IP_K,
            ("ins_lat", "city") => summary::SERIES_CITY_K,
            ("ins_asn", _) => summary::INS_ASN_K,
            ("shield_routes", _) => summary::SHIELD_ROUTE_K,
            ("filtered_rollups", field) => summary::filtered_rollup_cap(field),
            _ => summary::DIM_K,
        }
    }

    /// Values a final bundle writes per field: an hour keeps the folding candidates, since day
    /// bundles fold hour bundles; a day writes the planned K.
    fn written(&self, field: &str, unit: Unit) -> usize {
        match unit {
            Unit::Hour => self.keep(field),
            Unit::Day if self.name == "series5" && field == "asn" => SERIES_ASN_TOP_K,
            Unit::Day
                if self.name == "series5" && matches!(field, "city" | summary::METRO_CITY) =>
            {
                SERIES_CITY_TOP_K
            }
            Unit::Day if self.name == "urls" && (field == "url" || field == "asn") => DAY_URL_K,
            Unit::Day if self.name == "proxy" => summary::SAMPLE_K,
            Unit::Day if self.name == "ins_lat" => self.keep(field),
            Unit::Day => self.keep(field).min(DAY_TOP_K),
        }
    }
}

fn merge_cell(into: &mut Cell, from: Cell, op: Op) {
    match (into, from, op) {
        (_, Cell::Null, _) => {}
        (into @ Cell::Null, from, _) => *into = from,
        (Cell::I(a), Cell::I(b), Sum) => *a = a.saturating_add(b),
        (Cell::F(a), Cell::F(b), Sum) => *a += b,
        (Cell::I(a), Cell::I(b), Min) => *a = (*a).min(b),
        (Cell::I(a), Cell::I(b), Max) => *a = (*a).max(b),
        (Cell::S(a), Cell::S(b), Min) if b < *a => *a = b,
        (Cell::S(a), Cell::S(b), Max) if b > *a => *a = b,
        (Cell::H(a), Cell::H(b), Merge) => a.merge(&b),
        (cell @ Cell::PackedHist(_), Cell::PackedHist(other), Merge) => {
            if let Cell::PackedHist(bytes) = cell {
                if let Some(mut hist) = Hist::from_bytes(bytes) {
                    hist.merge_bytes(&other);
                    match hist.to_bytes() {
                        Some(encoded) => *bytes = encoded.into_boxed_slice(),
                        None => *cell = Cell::Null,
                    }
                }
            }
        }
        (cell @ Cell::PackedHist(_), Cell::H(b), Merge) => {
            if let Cell::PackedHist(bytes) = cell {
                if let Some(mut hist) = Hist::from_bytes(bytes) {
                    hist.merge(&b);
                    match hist.to_bytes() {
                        Some(encoded) => *bytes = encoded.into_boxed_slice(),
                        None => *cell = Cell::Null,
                    }
                }
            }
        }
        (Cell::H(a), Cell::PackedHist(other), Merge) => {
            a.merge_bytes(&other);
        }
        (Cell::Sketch(a), Cell::Sketch(b), MergeHll) => a.merge(&b),
        _ => {}
    }
}

fn int(cell: &Cell) -> i64 {
    match cell {
        Cell::I(i) => *i,
        _ => 0,
    }
}

#[derive(Clone, Copy)]
enum TypedCol<'a> {
    None,
    Utf8(&'a StringArray),
    I64(&'a Int64Array),
    Ts(&'a TimestampMillisecondArray),
    F64(&'a Float64Array),
    Bool(&'a BooleanArray),
    Bin(&'a BinaryArray),
}

/// A source's columns, pre-downcast once per `RecordBatch` by `C` index.
struct Cols<'a>([TypedCol<'a>; COLS.len()]);

impl<'a> Cols<'a> {
    fn new(batch: &'a RecordBatch) -> Self {
        let mut cols = [TypedCol::None; COLS.len()];
        for (idx, (name, _)) in COLS.iter().enumerate() {
            let Some(arr) = batch.column_by_name(name) else {
                continue;
            };
            let any = arr.as_any();
            cols[idx] = if let Some(a) = any.downcast_ref::<StringArray>() {
                TypedCol::Utf8(a)
            } else if let Some(a) = any.downcast_ref::<Int64Array>() {
                TypedCol::I64(a)
            } else if let Some(a) = any.downcast_ref::<TimestampMillisecondArray>() {
                TypedCol::Ts(a)
            } else if let Some(a) = any.downcast_ref::<Float64Array>() {
                TypedCol::F64(a)
            } else if let Some(a) = any.downcast_ref::<BooleanArray>() {
                TypedCol::Bool(a)
            } else if let Some(a) = any.downcast_ref::<BinaryArray>() {
                TypedCol::Bin(a)
            } else {
                TypedCol::None
            };
        }
        Self(cols)
    }

    #[inline]
    fn s(&self, c: C, i: usize) -> Option<&'a str> {
        match self.0[c as usize] {
            TypedCol::Utf8(a) if a.is_valid(i) => Some(a.value(i)),
            _ => None,
        }
    }

    #[inline]
    fn i(&self, c: C, i: usize) -> Option<i64> {
        match self.0[c as usize] {
            TypedCol::I64(a) if a.is_valid(i) => Some(a.value(i)),
            TypedCol::Ts(a) if a.is_valid(i) => Some(a.value(i)),
            _ => None,
        }
    }

    #[inline]
    fn f(&self, c: C, i: usize) -> Option<f64> {
        match self.0[c as usize] {
            TypedCol::F64(a) if a.is_valid(i) => Some(a.value(i)),
            _ => None,
        }
    }

    #[inline]
    fn b(&self, c: C, i: usize) -> bool {
        match self.0[c as usize] {
            TypedCol::Bool(a) if a.is_valid(i) => a.value(i),
            _ => false,
        }
    }

    #[inline]
    fn bin(&self, c: C, i: usize) -> Option<&'a [u8]> {
        match self.0[c as usize] {
            TypedCol::Bin(a) if a.is_valid(i) => Some(a.value(i)),
            _ => None,
        }
    }

    #[inline]
    fn cell(&self, c: C, op: Op, i: usize) -> Cell {
        match (COLS[c as usize].1, op) {
            (Ty::Utf8, _) => self.s(c, i).map_or(Cell::Null, |s| Cell::S(s.to_owned())),
            (Ty::I64 | Ty::Ts, _) => self.i(c, i).map_or(Cell::Null, Cell::I),
            (Ty::F64, _) => self.f(c, i).map_or(Cell::Null, Cell::F),
            (Ty::Bin, MergeHll) => self
                .bin(c, i)
                .and_then(Hll::from_bytes)
                .map_or(Cell::Null, |h| Cell::Sketch(Box::new(h))),
            (Ty::Bin, _) => match self.bin(c, i) {
                Some(blob) if Hist::can_forward(blob) => Cell::PackedHist(blob.into()),
                _ => self.hist(c, i).map_or(Cell::Null, |h| Cell::H(Box::new(h))),
            },
            (Ty::Bool, _) => Cell::Null,
        }
    }

    /// A histogram cell; an empty or unreadable one is null.
    fn hist(&self, c: C, i: usize) -> Option<Hist> {
        self.bin(c, i)
            .and_then(Hist::from_bytes)
            .filter(|h| !h.is_empty())
    }

    fn cells(&self, cols: &[(C, Op)], i: usize) -> Vec<Cell> {
        cols.iter().map(|(c, op)| self.cell(*c, *op, i)).collect()
    }

    fn merge_into(&self, into: &mut [Cell], cols: &[(C, Op)], i: usize, repack_merged: bool) {
        for (cell, (c, op)) in into.iter_mut().zip(cols) {
            match COLS[*c as usize].1 {
                Ty::I64 | Ty::Ts => {
                    if let Some(b) = self.i(*c, i) {
                        merge_cell(cell, Cell::I(b), *op);
                    }
                }
                Ty::F64 => {
                    if let Some(b) = self.f(*c, i) {
                        merge_cell(cell, Cell::F(b), *op);
                    }
                }
                Ty::Utf8 => {
                    if let Some(b) = self.s(*c, i) {
                        match (cell, *op) {
                            (cell @ Cell::Null, _) => *cell = Cell::S(b.to_owned()),
                            (Cell::S(a), Min) if b < a.as_str() => {
                                a.clear();
                                a.push_str(b);
                            }
                            (Cell::S(a), Max) if b > a.as_str() => {
                                a.clear();
                                a.push_str(b);
                            }
                            _ => {}
                        }
                    }
                }
                Ty::Bin => match (&mut *cell, *op) {
                    (Cell::PackedHist(bytes), Merge) => {
                        let Some(blob) = self.bin(*c, i) else {
                            continue;
                        };
                        if let Some(mut hist) = Hist::from_bytes(bytes) {
                            hist.merge_bytes(blob);
                            *cell = if repack_merged {
                                hist.to_bytes()
                                    .map_or(Cell::Null, |encoded| Cell::PackedHist(encoded.into()))
                            } else {
                                Cell::H(Box::new(hist))
                            };
                        }
                    }
                    (Cell::H(a), Merge) => {
                        if let Some(blob) = self.bin(*c, i) {
                            a.merge_bytes(blob);
                            if repack_merged {
                                *cell = a
                                    .to_bytes()
                                    .map_or(Cell::Null, |encoded| Cell::PackedHist(encoded.into()));
                            }
                        }
                    }
                    (Cell::H(a), _) => {
                        if let Some(blob) = self.bin(*c, i) {
                            a.merge_bytes(blob);
                        }
                    }
                    (Cell::Sketch(a), MergeHll) => {
                        if let Some(blob) = self.bin(*c, i) {
                            a.merge_bytes(blob);
                        }
                    }
                    (cell, MergeHll) => {
                        if let Some(h) = self.bin(*c, i).and_then(Hll::from_bytes) {
                            *cell = Cell::Sketch(Box::new(h));
                        }
                    }
                    (cell, _) => match self.bin(*c, i) {
                        Some(blob) if Hist::can_forward(blob) => {
                            *cell = Cell::PackedHist(blob.into());
                        }
                        _ => {
                            if let Some(h) = self.hist(*c, i) {
                                *cell = Cell::H(Box::new(h));
                            }
                        }
                    },
                },
                Ty::Bool => {}
            }
        }
    }
}

#[derive(Default)]
struct FieldVal {
    count: i64,
    ip_rows: i64,
    sketch: Option<Box<Hll>>,
    capped: bool,
}

#[derive(Default)]
struct FieldAcc {
    total: i64,
    truncated: bool,
    values: HashMap<String, FieldVal>,
    /// Folded sources (weighted like `Acc::sources`) that summarized this field.
    sources: u64,
}

type SessionKey = (String, Option<String>);

/// One field of a [`Group`]: per value, per bucket (0 when untimed), the summed cells.
#[derive(Default)]
struct GroupAcc {
    /// Requests of every value, including cut ones.
    total: i64,
    truncated: bool,
    values: HashMap<String, BTreeMap<i64, Vec<Cell>>>,
    /// Folded sources (weighted like `Acc::sources`) with this field's `dim_totals` row.
    sources: u64,
}

impl GroupAcc {
    fn requests(rows: &BTreeMap<i64, Vec<Cell>>) -> i64 {
        rows.values().map(|c| int(&c[0])).sum()
    }

    fn ip_win_score(rows: &BTreeMap<i64, Vec<Cell>>) -> (i64, i64) {
        let mut suspicious = 0i64;
        let mut total = 0i64;
        for c in rows.values() {
            suspicious = suspicious.saturating_add(int(c.first().unwrap_or(&Cell::Null)));
            total = total.saturating_add(int(c.get(4).unwrap_or(&Cell::Null)));
        }
        (suspicious, total)
    }

    fn ip_rsa_score(rows: &BTreeMap<i64, Vec<Cell>>) -> i64 {
        rows.values()
            .map(|c| match c.get(5) {
                Some(Cell::F(v)) if v.is_finite() => *v as i64,
                Some(Cell::I(v)) => *v,
                _ => 0,
            })
            .sum()
    }

    /// `(requests, elapsed_max_us, elapsed_avg_us, ttfb_max_us)` for a `urls/url` entry (`URL_COLS`).
    fn url_metrics(rows: &BTreeMap<i64, Vec<Cell>>) -> (i64, i64, i64, i64) {
        let mut reqs: i64 = 0;
        let mut elapsed_sum = 0.0f64;
        let mut elapsed_cnt: i64 = 0;
        let mut elapsed_max: i64 = 0;
        let mut ttfb_max: i64 = 0;
        let cell_max = |cell: Option<&Cell>| match cell {
            Some(Cell::H(h)) if !h.is_empty() => Some(h.max),
            Some(Cell::PackedHist(bytes)) => Hist::packed_max(bytes),
            _ => None,
        };
        for c in rows.values() {
            reqs = reqs.saturating_add(int(c.first().unwrap_or(&Cell::Null)));
            if let Some(Cell::F(s)) = c.get(2) {
                elapsed_sum += *s;
            }
            if let Some(Cell::I(cnt)) = c.get(3) {
                elapsed_cnt = elapsed_cnt.saturating_add(*cnt);
            }
            if let Some(max) = cell_max(c.get(4)) {
                ttfb_max = ttfb_max.max(max);
            }
            if let Some(max) = cell_max(c.get(5)) {
                elapsed_max = elapsed_max.max(max);
            }
        }
        let elapsed_avg = if elapsed_cnt > 0 {
            (elapsed_sum / elapsed_cnt as f64) as i64
        } else {
            0
        };
        (reqs, elapsed_max, elapsed_avg, ttfb_max)
    }

    fn url_selection_flags(
        entries: &[(&String, &BTreeMap<i64, Vec<Cell>>)],
        cut: usize,
        min_requests: i64,
    ) -> Vec<bool> {
        let n = entries.len();
        if n <= cut {
            return vec![true; n];
        }
        let metrics: Vec<(i64, i64, i64, i64)> = entries
            .iter()
            .map(|(_, rows)| Self::url_metrics(rows))
            .collect();
        let mut selected = vec![false; n];
        let mut order: Vec<usize> = (0..n).collect();
        let reserve = summary::SLOW_URL_RESERVE.min(cut);
        let eligible_reserve = reserve / 2;
        let unconditional_reserve = reserve - eligible_reserve;
        for cmp_kind in 0..3 {
            for (eligible_only, limit) in [(true, eligible_reserve), (false, unconditional_reserve)]
            {
                let cmp = |&i: &usize, &j: &usize| -> Ordering {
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
                        .then_with(|| b.0.cmp(&a.0))
                        .then_with(|| entries[i].0.cmp(entries[j].0))
                };
                if limit > 0 && limit < order.len() {
                    order.select_nth_unstable_by(limit - 1, cmp);
                }
                for &idx in order.iter().take(limit) {
                    selected[idx] = true;
                }
            }
        }
        let quota = cut.saturating_sub(selected.iter().filter(|&&s| s).count());
        if quota > 0 {
            let mut rest: Vec<usize> = (0..n).filter(|&i| !selected[i]).collect();
            let cmp = |&i: &usize, &j: &usize| {
                let a = metrics[i];
                let b = metrics[j];
                b.0.cmp(&a.0)
                    .then_with(|| b.1.cmp(&a.1))
                    .then_with(|| b.3.cmp(&a.3))
                    .then_with(|| entries[i].0.cmp(entries[j].0))
            };
            if quota < rest.len() {
                rest.select_nth_unstable_by(quota - 1, cmp);
            }
            for &idx in rest.iter().take(quota) {
                selected[idx] = true;
            }
        }
        selected
    }

    fn retain_urls(&mut self, keep: usize, min_requests: i64) -> bool {
        if self.values.len() <= keep {
            return false;
        }
        if keep == 0 {
            self.values.clear();
            return true;
        }
        let entries: Vec<(&String, &BTreeMap<i64, Vec<Cell>>)> = self.values.iter().collect();
        let selected = Self::url_selection_flags(&entries, keep, min_requests);
        let drop_keys: std::collections::HashSet<String> = entries
            .into_iter()
            .zip(selected)
            .filter(|&((_, _), keep_flag)| !keep_flag)
            .map(|((k, _), _)| k.clone())
            .collect();
        self.values.retain(|k, _| !drop_keys.contains(k));
        true
    }

    fn ranked_urls(
        &self,
        cut: usize,
        min_requests: i64,
    ) -> Vec<(&String, &BTreeMap<i64, Vec<Cell>>)> {
        let entries: Vec<(&String, &BTreeMap<i64, Vec<Cell>>)> = self.values.iter().collect();
        let selected = Self::url_selection_flags(&entries, cut, min_requests);
        let mut kept: Vec<_> = entries
            .into_iter()
            .zip(selected)
            .filter(|&(_, keep_flag)| keep_flag)
            .map(|(entry, _)| (Self::requests(entry.1), entry.0, entry.1))
            .collect();
        kept.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(b.1)));
        kept.into_iter().map(|(_, v, rows)| (v, rows)).collect()
    }

    /// Values by `score desc, value asc`.
    fn ranked_by<R: Ord>(
        &self,
        score: impl Fn(&BTreeMap<i64, Vec<Cell>>) -> R,
    ) -> Vec<(&String, &BTreeMap<i64, Vec<Cell>>)> {
        let mut ranked: Vec<_> = self
            .values
            .iter()
            .map(|(v, rows)| (score(rows), v, rows))
            .collect();
        ranked.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(b.1)));
        ranked.into_iter().map(|(_, v, rows)| (v, rows)).collect()
    }

    /// Values by `(requests desc, value asc)`.
    fn ranked(&self) -> Vec<(&String, &BTreeMap<i64, Vec<Cell>>)> {
        self.ranked_by(Self::requests)
    }
}

/// `(sample_key, timestamp ms, cells)`.
type SampleRow = (i64, i64, Vec<Cell>);

/// A `slice_totals` field of one slice and its `slice_fields` counts.
#[derive(Default)]
struct SliceField {
    total: i64,
    truncated: bool,
    values: FastMap<String, i64>,
}

/// The dashboard rollups of the rows with one pivot value (see [`summary::PIVOT_FIELDS`]).
#[derive(Default)]
struct SliceAcc {
    requests: i64,
    ips: Hll,
    minutes: BTreeMap<i64, Vec<Cell>>,
    fields: BTreeMap<String, SliceField>,
}

/// One pivot field's slices.
#[derive(Default)]
struct PivotAcc {
    /// Rows with a non-null value, cut values included.
    total: i64,
    truncated: bool,
    values: FastMap<String, SliceAcc>,
    /// Folded sources (weighted like `Acc::sources`) with this pivot's `pivot_totals` row.
    sources: u64,
}

/// Slice groups, written together in one row group that the unfiltered dashboard skips.
const SLICE_GROUPS: &[&str] = &[
    "pivot_totals",
    "slice_overview",
    "slice_ts",
    "slice_totals",
    "slice_fields",
];

pub(super) const SHIELD_ROUTE_PROOF: &str = "!complete_v2";
pub(super) const EDGE_SEGMENTS: usize = 1 << 14;
pub(super) const EDGE_SEGMENT_CAP: usize = 64;
pub(super) const MAX_EDGE_PREFIXES: usize = (2 << 20) / 5;

// An evicted edge can still invalidate a later match, and vice versa. Store
// 14 bits in the segment index and 38 bits plus two flags in five bytes.
// Collisions can only withhold proof; the join itself uses all 128 ID bits.
#[derive(Default)]
struct EdgeIndex {
    segments: Vec<Vec<[u8; 5]>>,
    count: usize,
}

impl EdgeIndex {
    fn observe(&mut self, leg: &[u8], matched: bool) -> Option<()> {
        const MATCHED: u8 = 0x80;
        const DUPLICATE: u8 = 0x40;
        if self.segments.is_empty() {
            self.segments.resize_with(EDGE_SEGMENTS, Vec::new);
        }
        let segment = usize::from(u16::from_le_bytes([leg[0], leg[1]])) % EDGE_SEGMENTS;
        let entries = &mut self.segments[segment];
        let mut key: [u8; 5] = leg[2..7].try_into().ok()?;
        key[4] &= !(MATCHED | DUPLICATE);
        if let Some(entry) = entries
            .iter_mut()
            .find(|v| v[..4] == key[..4] && v[4] & !(MATCHED | DUPLICATE) == key[4])
        {
            entry[4] |= if matched { MATCHED } else { DUPLICATE };
            return (entry[4] & (MATCHED | DUPLICATE) != (MATCHED | DUPLICATE)).then_some(());
        }
        if matched || entries.len() >= EDGE_SEGMENT_CAP || self.count >= MAX_EDGE_PREFIXES {
            return None;
        }
        entries.push(key);
        self.count += 1;
        Some(())
    }
}

// The source list is ordered by window, not POP. Keep a bounded neighborhood
// across partials, settling each shield once after adjacent files have arrived.
#[derive(Default)]
struct ShieldJoin {
    windows: BTreeMap<i64, Vec<u8>>,
    settled_before: i64,
    edges: EdgeIndex,
}

impl ShieldJoin {
    fn push(&mut self, bucket: i64, legs: &[u8], routes: &mut GroupAcc) -> Option<()> {
        const NEIGHBOR_MS: i64 = 60_000;
        if bucket < self.settled_before
            || legs.is_empty()
            || !legs.len().is_multiple_of(summary::SHIELD_LEG_BYTES)
        {
            return None;
        }
        let cutoff = bucket.saturating_sub(NEIGHBOR_MS);
        if self
            .windows
            .range(self.settled_before..cutoff.max(self.settled_before))
            .next()
            .is_some()
        {
            self.settle(cutoff, routes)?;
            self.windows
                .retain(|&ts, _| ts >= cutoff.saturating_sub(NEIGHBOR_MS));
        }
        let size: usize = self.windows.values().map(Vec::len).sum();
        if size + legs.len() > summary::SHIELD_JOIN_LIMIT {
            return None;
        }
        for leg in legs.chunks_exact(summary::SHIELD_LEG_BYTES) {
            if leg[19] == 1 {
                self.edges.observe(leg, false)?;
            }
        }
        self.windows
            .entry(bucket)
            .or_default()
            .extend_from_slice(legs);
        Some(())
    }

    fn settle(&mut self, cutoff: i64, routes: &mut GroupAcc) -> Option<()> {
        let mut edges = FastMap::default();
        for leg in self
            .windows
            .values()
            .flat_map(|b| b.chunks_exact(summary::SHIELD_LEG_BYTES))
        {
            match leg[19] {
                0 => {}
                1 => {
                    edges.insert(&leg[..16], leg);
                }
                _ => return None,
            }
        }
        let latency = |leg: &[u8]| u32::from_le_bytes(leg[20..24].try_into().expect("fixed leg"));
        for bytes in self
            .windows
            .range(self.settled_before..cutoff)
            .map(|(_, b)| b)
        {
            for shield in bytes
                .chunks_exact(summary::SHIELD_LEG_BYTES)
                .filter(|leg| leg[19] == 0)
            {
                let edge = *edges.get(&shield[..16])?;
                self.edges.observe(edge, true)?;
                let edge_pop = std::str::from_utf8(&edge[16..19]).ok()?;
                let shield_pop = std::str::from_utf8(&shield[16..19]).ok()?;
                let key = serde_json::to_string(&(edge_pop, shield_pop)).ok()?;
                let cells = routes
                    .values
                    .entry(key)
                    .or_default()
                    .entry(0)
                    .or_insert_with(|| vec![Cell::I(0), Cell::Null, Cell::I(0)]);
                let [Cell::I(count), hist, Cell::I(_)] = cells.as_mut_slice() else {
                    return None;
                };
                *count += 1;
                routes.total += 1;
                let (e, s) = (latency(edge), latency(shield));
                if e != u32::MAX && s != u32::MAX {
                    // Negative values collapse into the same histogram slot as zero.
                    let delta = e.checked_sub(s)?;
                    match hist {
                        Cell::Null => *hist = Cell::H(Box::default()),
                        Cell::PackedHist(bytes) => {
                            let decoded = Hist::from_bytes(bytes)?;
                            *hist = Cell::H(Box::new(decoded));
                        }
                        Cell::H(_) => {}
                        _ => return None,
                    }
                    let Cell::H(h) = hist else { return None };
                    h.add(i64::from(delta));
                }
                if routes.values.len() > summary::SHIELD_ROUTE_K {
                    return None;
                }
            }
        }
        self.settled_before = cutoff;
        Some(())
    }

    fn encode(join: Option<&Self>, out: &mut impl PartialSink) -> Result<(), String> {
        let Some(join) = join else {
            return out.put(&[0]);
        };
        out.put(&[2])?;
        Acc::put_i64(out, join.settled_before)?;
        Acc::put_u32(out, join.edges.count as u32)?;
        if join.edges.count > 0 {
            for entries in &join.edges.segments {
                out.put(&[entries.len() as u8])?;
                out.put(entries.as_flattened())?;
            }
        }
        Acc::put_u32(out, join.windows.len() as u32)?;
        for (&ts, data) in &join.windows {
            Acc::put_i64(out, ts)?;
            Acc::put_u32(out, data.len() as u32)?;
            out.put(data)?;
        }
        Ok(())
    }
}

/// The merge state of a bundle under construction.
struct Acc {
    shield_join: Option<ShieldJoin>,
    /// Per hour bucket (ms): sums, IP sketch, `sample_capped` of any source.
    overview: BTreeMap<i64, (Vec<Cell>, Hll, bool)>,
    minutes: BTreeMap<i64, Vec<Cell>>,
    fields: BTreeMap<String, FieldAcc>,
    /// Sources with explicit uncut IP coverage. Pruning resets the count so later folds cannot
    /// certify sketches that have already lost contributions.
    field_ip_sources: BTreeMap<String, u64>,
    sessions: HashMap<SessionKey, Vec<Cell>>,
    /// Per [`GROUPS`] entry, per field.
    groups: [BTreeMap<String, GroupAcc>; GROUPS.len()],
    /// The lowest [`summary::SAMPLE_K`] sample rows, by `(key, timestamp)`.
    sample: Vec<SampleRow>,
    /// Per [`summary::PIVOT_FIELDS`] entry.
    pivots: BTreeMap<String, PivotAcc>,
    /// A source of another summary version was folded in: the bundle is written as `mixed`,
    /// which readers skip.
    foreign: bool,
    /// Bucket width (ms) of timed group rows: five minutes in an hour bundle, an hour in a day
    /// bundle.
    step: i64,
    /// Window summaries folded in, counting a resumed partial as the sources it covers.
    sources: u64,
    /// Sources that prove they contain no requests, and therefore require no field coverage.
    empty_sources: u64,
}

impl Default for Acc {
    fn default() -> Self {
        Self::new(Unit::Hour)
    }
}

/// Keeps the `k` entries of `map` with the highest `count`, ties to the lowest key, in place:
/// it finds the k-th entry and retains everything ordered at or before it, so nothing is
/// moved or rehashed. True if any were cut.
fn retain_top_by<K: Ord + Clone + std::hash::Hash, V, S: std::hash::BuildHasher, R: Ord>(
    map: &mut HashMap<K, V, S>,
    k: usize,
    score: impl Fn(&V) -> R,
) -> bool {
    if map.len() <= k {
        return false;
    }
    if k == 0 {
        map.clear();
        return true;
    }
    let mut ranked: Vec<(R, &K)> = map.iter().map(|(key, v)| (score(v), key)).collect();
    let (_, &mut (_, threshold_key), _) =
        ranked.select_nth_unstable_by(k - 1, |a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(b.1)));
    let key = threshold_key.clone();
    let keep = score(map.get(&key).expect("threshold key present"));
    drop(ranked);
    map.retain(|k, v| {
        let c = score(v);
        c > keep || (c == keep && *k <= key)
    });
    true
}

fn retain_top<K: Ord + Clone + std::hash::Hash, V, S: std::hash::BuildHasher>(
    map: &mut HashMap<K, V, S>,
    k: usize,
    count: impl Fn(&V) -> i64,
) -> bool {
    retain_top_by(map, k, count)
}

impl Acc {
    fn new(unit: Unit) -> Self {
        Self {
            shield_join: matches!(unit, Unit::Hour).then(ShieldJoin::default),
            overview: BTreeMap::new(),
            minutes: BTreeMap::new(),
            fields: BTreeMap::new(),
            field_ip_sources: BTreeMap::new(),
            sessions: HashMap::new(),
            groups: Default::default(),
            sample: Vec::new(),
            pivots: BTreeMap::new(),
            foreign: false,
            step: match unit {
                Unit::Hour => summary::SERIES_STEP_MS,
                Unit::Day => HOUR_S * 1000,
            },
            sources: 0,
            empty_sources: 0,
        }
    }

    fn group_acc(&mut self, group: usize, field: &str) -> &mut GroupAcc {
        let fields = &mut self.groups[group];
        if !fields.contains_key(field) {
            fields.insert(field.to_owned(), GroupAcc::default());
        }
        fields.get_mut(field).expect("inserted")
    }

    /// Folds one source that stands for `weight` window summaries (a resumed partial covers
    /// several; a day bundle's hour bundle counts as one).
    fn fold(&mut self, bytes: Vec<u8>, weight: u64) -> Result<(), String> {
        let pq_bytes = bytes::Bytes::from(bytes);
        let metadata = ArrowReaderMetadata::load(&pq_bytes, Default::default())
            .map_err(|_| "summary_unreadable".to_string())?;
        let version = metadata
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .and_then(|kv| kv.iter().find(|kv| kv.key == "flp_summary"))
            .and_then(|kv| kv.value.as_deref());
        self.foreign |= version != Some(summary::SUMMARY_VERSION);
        let pq_schema = metadata.parquet_schema();
        let flat_schema = pq_schema.num_columns() == metadata.schema().fields().len();
        let mut seen = BTreeSet::new();
        let mut seen_field_ips = BTreeMap::new();
        let mut seen_groups = BTreeSet::new();
        let mut seen_pivots = BTreeSet::new();
        let mut saw_overview = false;
        let mut empty_overview = true;
        for rg_idx in 0..metadata.metadata().num_row_groups() {
            let rg_meta = metadata.metadata().row_group(rg_idx);
            let num_rows = rg_meta.num_rows();
            if num_rows <= 0 {
                continue;
            }
            let mut builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
                pq_bytes.clone(),
                metadata.clone(),
            )
            .with_row_groups(vec![rg_idx])
            .with_batch_size(1024);
            if flat_schema && rg_meta.num_columns() == pq_schema.num_columns() {
                let root_indices: Vec<usize> = (0..pq_schema.num_columns())
                    .filter(|&col_idx| {
                        rg_meta
                            .column(col_idx)
                            .statistics()
                            .and_then(|s| s.null_count_opt())
                            .is_none_or(|nc| (nc as i64) < num_rows)
                    })
                    .collect();
                if root_indices.is_empty() {
                    continue;
                }
                builder = builder.with_projection(ProjectionMask::roots(pq_schema, root_indices));
            }
            let reader = builder
                .build()
                .map_err(|_| "summary_unreadable".to_string())?;
            for batch in reader {
                let batch = batch.map_err(|_| "summary_unreadable".to_string())?;
                let cols = Cols::new(&batch);
                for i in 0..batch.num_rows() {
                    let Some(bundle) = cols.s(C::Bundle, i) else {
                        continue;
                    };
                    match bundle {
                        "overview" => {
                            self.shield_join = self.shield_join.take().and_then(|mut join| {
                                let index =
                                    super::arrow::col::<BinaryArray>(&batch, summary::SHIELD_JOIN);
                                let data = super::arrow::cell(index, i)?;
                                if saw_overview
                                    || cols.i(C::Requests, i)?
                                        != (data.len() / summary::SHIELD_LEG_BYTES) as i64
                                {
                                    return None;
                                }
                                let g = group_index("shield_routes")?;
                                join.push(
                                    cols.i(C::Bucket, i)?,
                                    data,
                                    self.group_acc(g, "!pending"),
                                )?;
                                Some(join)
                            });
                            saw_overview = true;
                            empty_overview &= cols.i(C::Requests, i) == Some(0);
                        }
                        "field_totals" => {
                            let f = cols.s(C::FieldName, i).unwrap_or_default();
                            if !seen.contains(f) {
                                seen.insert(f.to_owned());
                            }
                        }
                        "field_ip_totals" => {
                            let f = cols.s(C::FieldName, i).unwrap_or_default();
                            let complete = matches!(
                                cols.0[C::Truncated as usize],
                                TypedCol::Bool(a) if a.is_valid(i) && !a.value(i)
                            );
                            seen_field_ips
                                .entry(f.to_owned())
                                .and_modify(|held| *held &= complete)
                                .or_insert(complete);
                        }
                        "pivot_totals" => {
                            if let Some(p) = cols.s(C::Pivot, i) {
                                if !seen_pivots.contains(p) {
                                    seen_pivots.insert(p.to_owned());
                                }
                            }
                        }
                        "dim_totals" => {
                            let g = cols.s(C::Value, i).unwrap_or_default();
                            if let Some(g) = group_index(g).filter(|&idx| self.holds(&GROUPS[idx]))
                            {
                                seen_groups.insert((
                                    g,
                                    cols.s(C::FieldName, i).unwrap_or_default().to_owned(),
                                ));
                            }
                        }
                        _ => {}
                    }
                    self.fold_row(&cols, i, bundle);
                }
            }
        }
        for field in seen {
            let acc = self.fields.entry(field).or_default();
            acc.sources = acc.sources.saturating_add(weight);
        }
        for (field, complete) in seen_field_ips {
            let entry = self.field_ip_sources.entry(field).or_insert(0);
            if complete {
                *entry = entry.saturating_add(weight);
            }
        }
        for (g, field) in seen_groups {
            let acc = self.group_acc(g, &field);
            acc.sources = acc.sources.saturating_add(weight);
        }
        for pivot in seen_pivots {
            let acc = self.pivots.entry(pivot).or_default();
            acc.sources = acc.sources.saturating_add(weight);
        }
        self.sources = self.sources.saturating_add(weight);
        if !saw_overview {
            self.shield_join = None;
        }
        if saw_overview && empty_overview {
            self.empty_sources = self.empty_sources.saturating_add(weight);
        }
        Ok(())
    }

    /// A gated field (see [`Group::gated`]) that some source lacks is left out.
    /// False for [`MINUTE_GROUP`] in a day bundle.
    fn holds(&self, group: &Group) -> bool {
        group.name != MINUTE_GROUP || self.step == summary::SERIES_STEP_MS
    }

    fn covered(&self, field: &str, acc: &FieldAcc) -> bool {
        // A captured field can predate its counter. Require an explicit total, including zero.
        acc.sources >= self.sources
            && (!summary::declared_rollup(field) || summary::fields().contains(&field))
    }

    fn slice_acc(&mut self, cols: &Cols<'_>, i: usize) -> Option<&mut SliceAcc> {
        let pivot = cols.s(C::Pivot, i)?;
        let value = cols.s(C::PivotValue, i)?;
        if !self.pivots.contains_key(pivot) {
            self.pivots.insert(pivot.to_owned(), PivotAcc::default());
        }
        let acc = self.pivots.get_mut(pivot).expect("inserted");
        if !acc.values.contains_key(value) {
            acc.values.insert(value.to_owned(), SliceAcc::default());
        }
        acc.values.get_mut(value)
    }

    fn field_acc(&mut self, field: &str) -> &mut FieldAcc {
        if !self.fields.contains_key(field) {
            self.fields.insert(field.to_owned(), FieldAcc::default());
        }
        self.fields.get_mut(field).expect("inserted")
    }

    fn fold_row(&mut self, cols: &Cols<'_>, i: usize, bundle: &str) {
        let repack_merged = self.step == HOUR_S * 1000;
        let f_str = cols.s(C::FieldName, i).unwrap_or_default();
        let v_str = cols.s(C::Value, i).unwrap_or_default();
        match bundle {
            "overview" => {
                let hour = cols
                    .i(C::Bucket, i)
                    .unwrap_or_default()
                    .div_euclid(HOUR_S * 1000)
                    * HOUR_S
                    * 1000;
                let entry = self
                    .overview
                    .entry(hour)
                    .or_insert_with(|| (vec![Cell::Null; OV_COLS.len()], Hll::default(), false));
                cols.merge_into(&mut entry.0, OV_COLS, i, repack_merged);
                if let Some(blob) = cols.bin(C::IpSketch, i) {
                    entry.1.merge_bytes(blob);
                }
                entry.2 |= cols.b(C::SampleCapped, i);
            }
            "time_series" => {
                let minute = cols.i(C::Bucket, i).unwrap_or_default();
                let entry = self
                    .minutes
                    .entry(minute)
                    .or_insert_with(|| vec![Cell::Null; TS_COLS.len()]);
                cols.merge_into(entry, TS_COLS, i, repack_merged);
            }
            "field_totals" => {
                let acc = self.field_acc(f_str);
                acc.total = acc
                    .total
                    .saturating_add(cols.i(C::Count, i).unwrap_or_default());
                acc.truncated |= cols.b(C::Truncated, i);
            }
            "all_fields" => {
                let acc = self.field_acc(f_str);
                let count = cols.i(C::Count, i).unwrap_or_default();
                if let Some(v) = acc.values.get_mut(v_str) {
                    v.count = v.count.saturating_add(count);
                } else {
                    acc.values.insert(
                        v_str.to_owned(),
                        FieldVal {
                            count,
                            ..FieldVal::default()
                        },
                    );
                }
            }
            "all_fields_ip" => {
                if !summary::ip_sketch_fields().contains(&f_str) {
                    return;
                }
                let acc = self.field_acc(f_str);
                let v = if let Some(v) = acc.values.get_mut(v_str) {
                    v
                } else {
                    acc.values.entry(v_str.to_owned()).or_default()
                };
                v.ip_rows = v
                    .ip_rows
                    .saturating_add(cols.i(C::Count, i).unwrap_or_default());
                let sketch = v.sketch.get_or_insert_with(Box::default);
                if let Some(blob) = cols.bin(C::IpSketch, i) {
                    sketch.merge_bytes(blob);
                }
                v.capped |= cols.b(C::SampleCapped, i);
            }
            "sessions" => {
                let Some(ip) = cols.s(C::Ip, i) else { return };
                let key = (ip.to_owned(), cols.s(C::Ja4, i).map(str::to_owned));
                match self.sessions.get_mut(&key) {
                    Some(cells) => cols.merge_into(cells, SESSION_COLS, i, repack_merged),
                    None => {
                        self.sessions.insert(key, cols.cells(SESSION_COLS, i));
                    }
                }
            }
            "dim_totals" => {
                let Some(g) = group_index(v_str).filter(|&idx| self.holds(&GROUPS[idx])) else {
                    return;
                };
                let acc = self.group_acc(g, f_str);
                acc.total = acc
                    .total
                    .saturating_add(cols.i(C::Requests, i).unwrap_or_default());
                acc.truncated |= cols.b(C::Truncated, i);
            }
            "pivot_totals" => {
                let Some(pivot) = cols.s(C::Pivot, i) else {
                    return;
                };
                if !self.pivots.contains_key(pivot) {
                    self.pivots.insert(pivot.to_owned(), PivotAcc::default());
                }
                let acc = self.pivots.get_mut(pivot).expect("inserted");
                acc.total = acc
                    .total
                    .saturating_add(cols.i(C::Count, i).unwrap_or_default());
                acc.truncated |= cols.b(C::Truncated, i);
            }
            "slice_overview" => {
                let Some(slice) = self.slice_acc(cols, i) else {
                    return;
                };
                slice.requests = slice
                    .requests
                    .saturating_add(cols.i(C::Requests, i).unwrap_or_default());
                if let Some(blob) = cols.bin(C::IpSketch, i) {
                    slice.ips.merge_bytes(blob);
                }
            }
            "slice_ts" => {
                let minute = cols.i(C::Bucket, i).unwrap_or_default();
                let Some(slice) = self.slice_acc(cols, i) else {
                    return;
                };
                match slice.minutes.get_mut(&minute) {
                    Some(cells) => cols.merge_into(cells, TS_COLS, i, repack_merged),
                    None => {
                        slice.minutes.insert(minute, cols.cells(TS_COLS, i));
                    }
                }
            }
            "slice_totals" => {
                let Some(slice) = self.slice_acc(cols, i) else {
                    return;
                };
                if !slice.fields.contains_key(f_str) {
                    slice.fields.insert(f_str.to_owned(), SliceField::default());
                }
                let acc = slice.fields.get_mut(f_str).expect("inserted");
                acc.total = acc
                    .total
                    .saturating_add(cols.i(C::Count, i).unwrap_or_default());
                acc.truncated |= cols.b(C::Truncated, i);
            }
            "slice_fields" => {
                let Some(slice) = self.slice_acc(cols, i) else {
                    return;
                };
                if !slice.fields.contains_key(f_str) {
                    slice.fields.insert(f_str.to_owned(), SliceField::default());
                }
                let acc = slice.fields.get_mut(f_str).expect("inserted");
                let count = cols.i(C::Count, i).unwrap_or_default();
                match acc.values.get_mut(v_str) {
                    Some(n) => *n = n.saturating_add(count),
                    None => {
                        acc.values.insert(v_str.to_owned(), count);
                    }
                }
            }
            "sample" => {
                self.sample.push((
                    cols.i(C::SampleKey, i).unwrap_or_default(),
                    cols.i(C::Bucket, i).unwrap_or_default(),
                    cols.cells(SAMPLE_COLS, i),
                ));
            }
            name => {
                let Some(g) = group_index(name).filter(|&idx| self.holds(&GROUPS[idx])) else {
                    return;
                };
                let group = &GROUPS[g];
                let bucket = if group.timed {
                    let step = if group.name == MINUTE_GROUP {
                        summary::MINUTE_MS
                    } else {
                        self.step
                    };
                    cols.i(C::Bucket, i).unwrap_or_default().div_euclid(step) * step
                } else {
                    0
                };
                let acc = self.group_acc(g, f_str);
                let rows = match acc.values.get_mut(v_str) {
                    Some(rows) => rows,
                    None => acc.values.entry(v_str.to_owned()).or_default(),
                };
                match rows.get_mut(&bucket) {
                    Some(cells) => cols.merge_into(cells, group.cols, i, repack_merged),
                    None => {
                        rows.insert(bucket, cols.cells(group.cols, i));
                    }
                }
            }
        }
    }

    /// The cut applied after every fold, so the state depends only on the sources and their
    /// order, never on where an execution stopped.
    fn prune(&mut self) {
        for (field, acc) in &mut self.fields {
            if retain_top(&mut acc.values, summary::TOP_K, |v| v.count) {
                acc.truncated = true;
                if let Some(sources) = self.field_ip_sources.get_mut(field) {
                    *sources = 0;
                }
            }
            if acc.values.len() > summary::IP_TOP_K {
                let mut sketched: Vec<(&String, &mut FieldVal)> = acc
                    .values
                    .iter_mut()
                    .filter(|(_, v)| v.sketch.is_some())
                    .collect();
                if sketched.len() > summary::IP_TOP_K {
                    if let Some(sources) = self.field_ip_sources.get_mut(field) {
                        *sources = 0;
                    }
                    sketched.select_nth_unstable_by(summary::IP_TOP_K - 1, |a, b| {
                        b.1.count.cmp(&a.1.count).then_with(|| a.0.cmp(b.0))
                    });
                    for (_, v) in &mut sketched[summary::IP_TOP_K..] {
                        v.ip_rows = 0;
                        v.sketch = None;
                        v.capped = false;
                    }
                }
            }
        }
        retain_top(&mut self.sessions, summary::SESSION_K, |v| {
            int(&v[SESSION_REQS])
        });
        for (group, fields) in GROUPS.iter().zip(&mut self.groups) {
            for (field, acc) in fields.iter_mut() {
                let cut = group.keep(field);
                let cut_any = if group.name == "urls" && field == "url" {
                    acc.retain_urls(cut, 5)
                } else if group.name == "urls" && field == "asn" {
                    acc.retain_urls(cut, 10)
                } else if group.name == "ins_ip" && field == "ip_win" {
                    retain_top_by(&mut acc.values, cut, GroupAcc::ip_win_score)
                } else if group.name == "ins_ip" && field == "ip_rsa" {
                    retain_top_by(&mut acc.values, cut, GroupAcc::ip_rsa_score)
                } else {
                    retain_top(&mut acc.values, cut, GroupAcc::requests)
                };
                if cut_any {
                    acc.truncated = true;
                }
            }
        }
        if self.sample.len() > summary::SAMPLE_K {
            self.sample.sort_by_key(|r| (r.0, r.1));
            self.sample.truncate(summary::SAMPLE_K);
        }
        for pivot in self.pivots.values_mut() {
            if retain_top(&mut pivot.values, summary::PIVOT_K, |s| s.requests) {
                pivot.truncated = true;
            }
            for slice in pivot.values.values_mut() {
                for acc in slice.fields.values_mut() {
                    if retain_top(&mut acc.values, summary::TOP_K, |n| *n) {
                        acc.truncated = true;
                    }
                }
            }
        }
    }

    fn put_u32(out: &mut impl PartialSink, v: u32) -> Result<(), String> {
        out.put(&v.to_le_bytes())
    }
    fn put_u64(out: &mut impl PartialSink, v: u64) -> Result<(), String> {
        out.put(&v.to_le_bytes())
    }
    fn put_i64(out: &mut impl PartialSink, v: i64) -> Result<(), String> {
        out.put(&v.to_le_bytes())
    }
    fn put_str(out: &mut impl PartialSink, s: &str) -> Result<(), String> {
        Self::put_u32(out, s.len() as u32)?;
        out.put(s.as_bytes())
    }
    fn put_cells(
        out: &mut impl PartialSink,
        cells: &[Cell],
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, cells.len() as u32)?;
        for c in cells {
            match c {
                Cell::Null => out.put(&[0])?,
                Cell::I(i) => {
                    out.put(&[1])?;
                    Self::put_i64(out, *i)?;
                }
                Cell::F(f) => {
                    out.put(&[2])?;
                    out.put(&f.to_le_bytes())?;
                }
                Cell::S(s) => {
                    out.put(&[3])?;
                    Self::put_str(out, s)?;
                }
                Cell::H(h) => {
                    scratch.clear();
                    if h.encode_into(scratch) {
                        out.put(&[4])?;
                        Self::put_u32(out, scratch.len() as u32)?;
                        out.put(scratch)?;
                    } else {
                        out.put(&[0])?;
                    }
                }
                Cell::PackedHist(bytes) => {
                    out.put(&[4])?;
                    Self::put_u32(out, bytes.len() as u32)?;
                    out.put(bytes)?;
                }
                Cell::Sketch(hll) => {
                    out.put(&[5])?;
                    Self::put_hll(out, hll, scratch)?;
                }
            }
        }
        Ok(())
    }
    fn put_hll(out: &mut impl PartialSink, hll: &Hll, scratch: &mut Vec<u8>) -> Result<(), String> {
        scratch.clear();
        hll.encode_into(scratch);
        Self::put_u32(out, scratch.len() as u32)?;
        out.put(scratch)
    }

    fn write_overview_section(
        out: &mut impl PartialSink,
        overview: &BTreeMap<i64, (Vec<Cell>, Hll, bool)>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, overview.len() as u32)?;
        for (hour, (cells, hll, capped)) in overview {
            Self::put_i64(out, *hour)?;
            Self::put_cells(out, cells, scratch)?;
            Self::put_hll(out, hll, scratch)?;
            out.put(&[u8::from(*capped)])?;
        }
        Ok(())
    }

    fn write_minutes_section(
        out: &mut impl PartialSink,
        minutes: &BTreeMap<i64, Vec<Cell>>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, minutes.len() as u32)?;
        for (minute, cells) in minutes {
            Self::put_i64(out, *minute)?;
            Self::put_cells(out, cells, scratch)?;
        }
        Ok(())
    }

    fn write_fields_section(
        out: &mut impl PartialSink,
        fields: &BTreeMap<String, FieldAcc>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, fields.len() as u32)?;
        for (field, acc) in fields {
            Self::put_str(out, field)?;
            Self::put_i64(out, acc.total)?;
            out.put(&[u8::from(acc.truncated)])?;
            Self::put_u64(out, acc.sources)?;
            Self::put_u32(out, acc.values.len() as u32)?;
            for (val, v) in &acc.values {
                Self::put_str(out, val)?;
                Self::put_i64(out, v.count)?;
                Self::put_i64(out, v.ip_rows)?;
                out.put(&[u8::from(v.capped)])?;
                match &v.sketch {
                    Some(hll) => {
                        out.put(&[1])?;
                        Self::put_hll(out, hll, scratch)?;
                    }
                    None => out.put(&[0])?,
                }
            }
        }
        Ok(())
    }

    fn write_sessions_section(
        out: &mut impl PartialSink,
        sessions: &HashMap<SessionKey, Vec<Cell>>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, sessions.len() as u32)?;
        for ((ip, ja4), cells) in sessions {
            Self::put_str(out, ip)?;
            match ja4 {
                Some(j) => {
                    out.put(&[1])?;
                    Self::put_str(out, j)?;
                }
                None => out.put(&[0])?,
            }
            Self::put_cells(out, cells, scratch)?;
        }
        Ok(())
    }

    fn write_group_section(
        out: &mut impl PartialSink,
        fields: &BTreeMap<String, GroupAcc>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, fields.len() as u32)?;
        for (field, acc) in fields {
            Self::put_str(out, field)?;
            Self::put_i64(out, acc.total)?;
            out.put(&[u8::from(acc.truncated)])?;
            Self::put_u64(out, acc.sources)?;
            Self::put_u32(out, acc.values.len() as u32)?;
            for (val, rows) in &acc.values {
                Self::put_str(out, val)?;
                Self::put_u32(out, rows.len() as u32)?;
                for (bucket, cells) in rows {
                    Self::put_i64(out, *bucket)?;
                    Self::put_cells(out, cells, scratch)?;
                }
            }
        }
        Ok(())
    }

    fn write_sample_section(
        out: &mut impl PartialSink,
        sample: &[SampleRow],
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, sample.len() as u32)?;
        for (key, ts, cells) in sample {
            Self::put_i64(out, *key)?;
            Self::put_i64(out, *ts)?;
            Self::put_cells(out, cells, scratch)?;
        }
        Ok(())
    }

    fn write_pivots_section(
        out: &mut impl PartialSink,
        pivots: &BTreeMap<String, PivotAcc>,
        scratch: &mut Vec<u8>,
    ) -> Result<(), String> {
        Self::put_u32(out, pivots.len() as u32)?;
        for (pivot, acc) in pivots {
            Self::put_str(out, pivot)?;
            Self::put_i64(out, acc.total)?;
            out.put(&[u8::from(acc.truncated)])?;
            Self::put_u64(out, acc.sources)?;
            Self::put_u32(out, acc.values.len() as u32)?;
            for (value, slice) in &acc.values {
                Self::put_str(out, value)?;
                Self::put_i64(out, slice.requests)?;
                Self::put_hll(out, &slice.ips, scratch)?;
                Self::put_u32(out, slice.minutes.len() as u32)?;
                for (minute, cells) in &slice.minutes {
                    Self::put_i64(out, *minute)?;
                    Self::put_cells(out, cells, scratch)?;
                }
                Self::put_u32(out, slice.fields.len() as u32)?;
                for (field, f) in &slice.fields {
                    Self::put_str(out, field)?;
                    Self::put_i64(out, f.total)?;
                    out.put(&[u8::from(f.truncated)])?;
                    Self::put_u32(out, f.values.len() as u32)?;
                    for (v, n) in &f.values {
                        Self::put_str(out, v)?;
                        Self::put_i64(out, *n)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn write_field_ip_sources_section(
        out: &mut impl PartialSink,
        field_ip_sources: &BTreeMap<String, u64>,
    ) -> Result<(), String> {
        Self::put_u32(out, field_ip_sources.len() as u32)?;
        for (field, src_count) in field_ip_sources {
            Self::put_str(out, field)?;
            Self::put_u64(out, *src_count)?;
        }
        Ok(())
    }

    fn encode_partial_ref_to(&self, out: &mut impl PartialSink) -> Result<(), String> {
        let mut scratch = Vec::with_capacity(4 * 1024);
        out.put(PARTIAL_MAGIC)?;
        Self::put_u64(out, self.sources)?;
        Self::put_u64(out, self.empty_sources)?;
        Self::write_overview_section(out, &self.overview, &mut scratch)?;
        Self::write_minutes_section(out, &self.minutes, &mut scratch)?;
        Self::write_fields_section(out, &self.fields, &mut scratch)?;
        Self::write_sessions_section(out, &self.sessions, &mut scratch)?;
        for fields in &self.groups {
            Self::write_group_section(out, fields, &mut scratch)?;
        }
        Self::write_sample_section(out, &self.sample, &mut scratch)?;
        Self::write_pivots_section(out, &self.pivots, &mut scratch)?;
        Self::write_field_ip_sources_section(out, &self.field_ip_sources)?;
        ShieldJoin::encode(self.shield_join.as_ref(), out)?;
        out.put(&[u8::from(self.foreign)])
    }

    fn encode_partial_owned_to(mut self, out: &mut impl PartialSink) -> Result<(), String> {
        let mut scratch = Vec::with_capacity(4 * 1024);
        out.put(PARTIAL_MAGIC)?;
        Self::put_u64(out, self.sources)?;
        Self::put_u64(out, self.empty_sources)?;
        {
            let overview = std::mem::take(&mut self.overview);
            Self::write_overview_section(out, &overview, &mut scratch)?;
        }
        {
            let minutes = std::mem::take(&mut self.minutes);
            Self::write_minutes_section(out, &minutes, &mut scratch)?;
        }
        {
            let fields = std::mem::take(&mut self.fields);
            Self::write_fields_section(out, &fields, &mut scratch)?;
        }
        {
            let sessions = std::mem::take(&mut self.sessions);
            Self::write_sessions_section(out, &sessions, &mut scratch)?;
        }
        for group in &mut self.groups {
            let fields = std::mem::take(group);
            Self::write_group_section(out, &fields, &mut scratch)?;
        }
        {
            let sample = std::mem::take(&mut self.sample);
            Self::write_sample_section(out, &sample, &mut scratch)?;
        }
        {
            let pivots = std::mem::take(&mut self.pivots);
            Self::write_pivots_section(out, &pivots, &mut scratch)?;
        }
        {
            let field_ip_sources = std::mem::take(&mut self.field_ip_sources);
            Self::write_field_ip_sources_section(out, &field_ip_sources)?;
        }
        ShieldJoin::encode(self.shield_join.as_ref(), out)?;
        out.put(&[u8::from(self.foreign)])
    }

    /// Encodes the full intermediate `Acc` state in a compact binary format (`PARTIAL_MAGIC`) so
    /// resuming across ticks takes `< 1 ms` of vCPU instead of a 106-column ZSTD Parquet round-trip.
    fn encode_partial(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64 * 1024);
        let _ = self.encode_partial_ref_to(&mut out);
        out
    }

    fn encode_packed_ref(&self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
        let mut writer = CountingZstdWriter::new(limit)?;
        self.encode_partial_ref_to(&mut writer)?;
        writer.finish_split()
    }

    fn encode_packed_owned(self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
        let mut writer = CountingZstdWriter::new(limit)?;
        self.encode_partial_owned_to(&mut writer)?;
        writer.finish_split()
    }

    fn decode_partial(bytes: &[u8], unit: Unit) -> Result<Self, String> {
        Self::decode_partial_reader(std::io::Cursor::new(bytes), bytes.len(), unit)
    }

    fn decode_packed_partial(objects: Vec<Vec<u8>>, unit: Unit) -> Result<Self, String> {
        let head = objects.first().ok_or("partial_unreadable")?;
        if packed_parts(head) != Some(objects.len()) {
            return Err("partial_unreadable".into());
        }
        let raw_len = u64::from_le_bytes(
            head[PACKED_MAGIC.len() + 4..PACKED_HEAD]
                .try_into()
                .unwrap(),
        );
        if raw_len > PARTIAL_RAW_MAX {
            return Err("partial_unreadable".into());
        }
        let raw_len = usize::try_from(raw_len).map_err(|_| "partial_unreadable".to_string())?;
        let decoder = zstd::stream::read::Decoder::new(ChunkedVecReader::new(objects))
            .map_err(|_| "partial_unreadable".to_string())?;
        Self::decode_partial_reader(
            std::io::BufReader::with_capacity(16 * 1024, decoder),
            raw_len,
            unit,
        )
    }

    fn decode_partial_reader<R: std::io::Read>(
        reader: R,
        raw_len: usize,
        unit: Unit,
    ) -> Result<Self, String> {
        struct StreamCur<R> {
            reader: R,
            remaining: usize,
            scratch: Vec<u8>,
        }
        impl<R: std::io::Read> StreamCur<R> {
            fn new(reader: R, remaining: usize) -> Self {
                Self {
                    reader,
                    remaining,
                    scratch: Vec::new(),
                }
            }
            fn read_exact_slice(&mut self, dst: &mut [u8]) -> Result<(), String> {
                if self.remaining < dst.len() {
                    return Err("partial_unreadable".to_string());
                }
                self.reader
                    .read_exact(dst)
                    .map_err(|_| "partial_unreadable".to_string())?;
                self.remaining -= dst.len();
                Ok(())
            }
            fn read_temp(&mut self, n: usize) -> Result<&[u8], String> {
                if n > self.remaining {
                    return Err("partial_unreadable".to_string());
                }
                self.scratch.resize(n, 0);
                self.reader
                    .read_exact(&mut self.scratch[..n])
                    .map_err(|_| "partial_unreadable".to_string())?;
                self.remaining -= n;
                Ok(&self.scratch[..n])
            }
            fn u8(&mut self) -> Result<u8, String> {
                let mut b = [0u8; 1];
                self.read_exact_slice(&mut b)?;
                Ok(b[0])
            }
            fn u32(&mut self) -> Result<u32, String> {
                let mut b = [0u8; 4];
                self.read_exact_slice(&mut b)?;
                Ok(u32::from_le_bytes(b))
            }
            fn u64(&mut self) -> Result<u64, String> {
                let mut b = [0u8; 8];
                self.read_exact_slice(&mut b)?;
                Ok(u64::from_le_bytes(b))
            }
            fn i64(&mut self) -> Result<i64, String> {
                let mut b = [0u8; 8];
                self.read_exact_slice(&mut b)?;
                Ok(i64::from_le_bytes(b))
            }
            fn f64(&mut self) -> Result<f64, String> {
                let mut b = [0u8; 8];
                self.read_exact_slice(&mut b)?;
                Ok(f64::from_le_bytes(b))
            }
            fn str(&mut self) -> Result<String, String> {
                let len = self.u32()? as usize;
                let bytes = self.read_temp(len)?;
                std::str::from_utf8(bytes)
                    .map(str::to_owned)
                    .map_err(|_| "partial_unreadable".to_string())
            }
            fn cells(&mut self) -> Result<Vec<Cell>, String> {
                self.read_cells(true)
            }
            fn read_cells(&mut self, keep_packed: bool) -> Result<Vec<Cell>, String> {
                let len = self.u32()? as usize;
                if len > self.remaining {
                    return Err("partial_unreadable".to_string());
                }
                let mut out = Vec::with_capacity(len.min(64));
                for _ in 0..len {
                    let cell = match self.u8()? {
                        0 => Cell::Null,
                        1 => Cell::I(self.i64()?),
                        2 => Cell::F(self.f64()?),
                        3 => Cell::S(self.str()?),
                        4 => {
                            let len = self.u32()? as usize;
                            let bytes = self.read_temp(len)?;
                            if keep_packed && Hist::can_forward(bytes) {
                                Cell::PackedHist(bytes.into())
                            } else {
                                Cell::H(Box::new(
                                    Hist::from_bytes(bytes)
                                        .ok_or_else(|| "partial_unreadable".to_string())?,
                                ))
                            }
                        }
                        5 => Cell::Sketch(Box::new(self.hll()?)),
                        _ => return Err("partial_unreadable".to_string()),
                    };
                    out.push(cell);
                }
                Ok(out)
            }
            fn hll(&mut self) -> Result<Hll, String> {
                let len = self.u32()? as usize;
                let bytes = self.read_temp(len)?;
                Hll::from_bytes(bytes).ok_or_else(|| "partial_unreadable".to_string())
            }
        }

        let mut cur = StreamCur::new(reader, raw_len);
        let mut magic = [0u8; PARTIAL_MAGIC.len()];
        cur.read_exact_slice(&mut magic)?;
        if &magic != PARTIAL_MAGIC {
            return Err("partial_unreadable".to_string());
        }
        let sources = cur.u64()?;
        let empty_sources = cur.u64()?;
        if empty_sources > sources {
            return Err("partial_unreadable".to_string());
        }

        let ov_len = cur.u32()? as usize;
        if ov_len > cur.remaining / 16 {
            return Err("partial_unreadable".to_string());
        }
        let mut overview = BTreeMap::new();
        for _ in 0..ov_len {
            let hour = cur.i64()?;
            let mut cells = cur.cells()?;
            if cells.len() > OV_COLS.len() {
                return Err("partial_unreadable".into());
            }
            cells.resize(OV_COLS.len(), Cell::Null);
            let hll = cur.hll()?;
            let capped = cur.u8()? != 0;
            overview.insert(hour, (cells, hll, capped));
        }

        let min_len = cur.u32()? as usize;
        if min_len > cur.remaining / 12 {
            return Err("partial_unreadable".to_string());
        }
        let mut minutes = BTreeMap::new();
        for _ in 0..min_len {
            let minute = cur.i64()?;
            let cells = cur.cells()?;
            minutes.insert(minute, cells);
        }

        let fld_len = cur.u32()? as usize;
        if fld_len > cur.remaining / 17 {
            return Err("partial_unreadable".to_string());
        }
        let mut fields = BTreeMap::new();
        for _ in 0..fld_len {
            let field = cur.str()?;
            let total = cur.i64()?;
            let truncated = cur.u8()? != 0;
            let f_sources = cur.u64()?;
            let val_len = cur.u32()? as usize;
            if val_len > cur.remaining / 22 {
                return Err("partial_unreadable".to_string());
            }
            let mut values = HashMap::with_capacity(val_len);
            for _ in 0..val_len {
                let val = cur.str()?;
                let count = cur.i64()?;
                let ip_rows = cur.i64()?;
                let capped = cur.u8()? != 0;
                let sketch = if cur.u8()? != 0 {
                    Some(Box::new(cur.hll()?))
                } else {
                    None
                };
                values.insert(
                    val,
                    FieldVal {
                        count,
                        ip_rows,
                        sketch,
                        capped,
                    },
                );
            }
            fields.insert(
                field,
                FieldAcc {
                    total,
                    truncated,
                    values,
                    sources: f_sources,
                },
            );
        }

        let ses_len = cur.u32()? as usize;
        if ses_len > cur.remaining / 9 {
            return Err("partial_unreadable".to_string());
        }
        let mut sessions = HashMap::with_capacity(ses_len);
        for _ in 0..ses_len {
            let ip = cur.str()?;
            let ja4 = if cur.u8()? != 0 {
                Some(cur.str()?)
            } else {
                None
            };
            let cells = cur.cells()?;
            sessions.insert((ip, ja4), cells);
        }

        let mut acc = Self::new(unit);
        for (_group, fields) in GROUPS.iter().zip(&mut acc.groups) {
            let f_len = cur.u32()? as usize;
            if f_len > cur.remaining / 5 {
                return Err("partial_unreadable".to_string());
            }
            for _ in 0..f_len {
                let field = cur.str()?;
                let total = cur.i64()?;
                let truncated = cur.u8()? != 0;
                let sources = cur.u64()?;
                let v_len = cur.u32()? as usize;
                if v_len > cur.remaining / 8 {
                    return Err("partial_unreadable".to_string());
                }
                let mut values = HashMap::with_capacity(v_len);
                for _ in 0..v_len {
                    let val = cur.str()?;
                    let r_len = cur.u32()? as usize;
                    if r_len > cur.remaining / 12 {
                        return Err("partial_unreadable".to_string());
                    }
                    let mut rows = BTreeMap::new();
                    for _ in 0..r_len {
                        let bucket = cur.i64()?;
                        rows.insert(bucket, cur.read_cells(true)?);
                    }
                    values.insert(val, rows);
                }
                fields.insert(
                    field,
                    GroupAcc {
                        total,
                        truncated,
                        values,
                        sources,
                    },
                );
            }
        }

        let s_len = cur.u32()? as usize;
        if s_len > cur.remaining / 20 {
            return Err("partial_unreadable".to_string());
        }
        for _ in 0..s_len {
            let key = cur.i64()?;
            let ts = cur.i64()?;
            acc.sample.push((key, ts, cur.cells()?));
        }
        let p_len = cur.u32()? as usize;
        if p_len > cur.remaining / 17 {
            return Err("partial_unreadable".to_string());
        }
        for _ in 0..p_len {
            let pivot = cur.str()?;
            let total = cur.i64()?;
            let truncated = cur.u8()? != 0;
            let sources = cur.u64()?;
            let v_len = cur.u32()? as usize;
            if v_len > cur.remaining / 24 {
                return Err("partial_unreadable".to_string());
            }
            let mut values = FastMap::with_capacity_and_hasher(v_len, Default::default());
            for _ in 0..v_len {
                let value = cur.str()?;
                let requests = cur.i64()?;
                let ips = cur.hll()?;
                let m_len = cur.u32()? as usize;
                if m_len > cur.remaining / 12 {
                    return Err("partial_unreadable".to_string());
                }
                let mut minutes = BTreeMap::new();
                for _ in 0..m_len {
                    let minute = cur.i64()?;
                    minutes.insert(minute, cur.cells()?);
                }
                let f_len = cur.u32()? as usize;
                if f_len > cur.remaining / 5 {
                    return Err("partial_unreadable".to_string());
                }
                let mut fields = BTreeMap::new();
                for _ in 0..f_len {
                    let field = cur.str()?;
                    let total = cur.i64()?;
                    let truncated = cur.u8()? != 0;
                    let n_len = cur.u32()? as usize;
                    if n_len > cur.remaining / 12 {
                        return Err("partial_unreadable".to_string());
                    }
                    let mut counts = FastMap::with_capacity_and_hasher(n_len, Default::default());
                    for _ in 0..n_len {
                        let v = cur.str()?;
                        counts.insert(v, cur.i64()?);
                    }
                    fields.insert(
                        field,
                        SliceField {
                            total,
                            truncated,
                            values: counts,
                        },
                    );
                }
                values.insert(
                    value,
                    SliceAcc {
                        requests,
                        ips,
                        minutes,
                        fields,
                    },
                );
            }
            acc.pivots.insert(
                pivot,
                PivotAcc {
                    total,
                    truncated,
                    values,
                    sources,
                },
            );
        }
        let fip_len = cur.u32()? as usize;
        if fip_len > cur.remaining / 13 {
            return Err("partial_unreadable".to_string());
        }
        for _ in 0..fip_len {
            let field = cur.str()?;
            let src_count = cur.u64()?;
            acc.field_ip_sources.insert(field, src_count);
        }
        acc.shield_join = match cur.u8()? {
            0 => None,
            2 if matches!(unit, Unit::Hour) => {
                let mut join = ShieldJoin {
                    settled_before: cur.i64()?,
                    ..Default::default()
                };
                let count = cur.u32()? as usize;
                if count > MAX_EDGE_PREFIXES || count > cur.remaining / 5 {
                    return Err("partial_unreadable".to_string());
                }
                if count > 0 {
                    join.edges.segments.resize_with(EDGE_SEGMENTS, Vec::new);
                    for entries in &mut join.edges.segments {
                        let len = usize::from(cur.u8()?);
                        if len > EDGE_SEGMENT_CAP || join.edges.count + len > count {
                            return Err("partial_unreadable".to_string());
                        }
                        if len == 0 {
                            continue;
                        }
                        entries.reserve_exact(len.next_power_of_two());
                        entries.resize(len, [0; 5]);
                        cur.read_exact_slice(entries.as_flattened_mut())?;
                        join.edges.count += len;
                    }
                    if join.edges.count != count {
                        return Err("partial_unreadable".to_string());
                    }
                }
                let mut remaining = summary::SHIELD_JOIN_LIMIT;
                for _ in 0..cur.u32()? {
                    let ts = cur.i64()?;
                    let n = cur.u32()? as usize;
                    if n == 0
                        || n > remaining
                        || !n.is_multiple_of(summary::SHIELD_LEG_BYTES)
                        || join.windows.contains_key(&ts)
                    {
                        return Err("partial_unreadable".to_string());
                    }
                    let mut bytes = vec![0; n];
                    cur.read_exact_slice(&mut bytes)?;
                    join.windows.insert(ts, bytes);
                    remaining -= n;
                }
                Some(join)
            }
            _ => return Err("partial_unreadable".to_string()),
        };
        acc.foreign = cur.u8()? != 0;
        if cur.remaining != 0 {
            return Err("partial_unreadable".to_string());
        }
        let mut trailing = [0u8; 1];
        match cur.reader.read(&mut trailing) {
            Ok(0) => {}
            _ => return Err("partial_unreadable".to_string()),
        }

        Ok(Self {
            overview,
            minutes,
            fields,
            sessions,
            sources,
            empty_sources,
            ..acc
        })
    }

    /// A final bundle of `unit` or a partial (`None`: the whole state, flags as folded).
    /// Consumes `self` and streams each row group into Parquet so prior sections drop from the
    /// heap before subsequent Arrow arrays or ZSTD compression buffers are allocated.
    fn write(mut self, start: i64, unit: Option<Unit>, label: &str) -> Result<Vec<u8>, String> {
        const FIELD_GROUPS: &[&str] = &[
            "field_totals",
            "field_ip_totals",
            "all_fields",
            "all_fields_ip",
        ];
        const PROXY_GROUPS: &[&str] = &[
            "quality",
            "header_ip",
            "crawler_ua",
            "bot_ua",
            "tls_fp",
            "value",
            "proxy",
        ];
        const TAIL_GROUPS: &[&str] = &[
            "ins_url",
            "ins_ip",
            "asset_urls",
            "ins_lat",
            "ins_asn",
            "shield_routes",
            "filtered_rollups",
            "ins_source",
            "sample",
        ];
        let bucket = start * 1000;
        let fin = unit.is_some();
        let top_k = unit.map(Unit::top_k);
        let sources = self.sources;
        let foreign = self.foreign;
        let routes = &mut self.groups[group_index("shield_routes").expect("shield group")];
        routes.remove("!complete_v1");
        let mut joined = routes.remove("!pending").unwrap_or_default();
        if let Some(mut join) = self.shield_join.take() {
            if sources > 0
                && !foreign
                && !joined.truncated
                && join.settle(i64::MAX, &mut joined).is_some()
            {
                joined.sources = sources;
                routes.insert("route".into(), joined);
                routes.insert(
                    SHIELD_ROUTE_PROOF.into(),
                    GroupAcc {
                        sources,
                        ..Default::default()
                    },
                );
            }
        }
        if !routes.get("route").is_some_and(|r| {
            r.sources == sources && !r.truncated && r.values.len() <= summary::SHIELD_ROUTE_K
        }) {
            routes.remove(SHIELD_ROUTE_PROOF);
        }
        let mut writer = super::convert::SummaryBatchWriter::try_new(
            summary::schema(),
            vec![
                KeyValue::new(
                    "flp_summary".into(),
                    if foreign {
                        "mixed".to_owned()
                    } else {
                        summary::SUMMARY_VERSION.to_string()
                    },
                ),
                KeyValue::new(
                    "flp_bundle".into(),
                    if fin {
                        label.to_owned()
                    } else {
                        format!("{label}_partial")
                    },
                ),
            ],
        )?;
        let mut out = Out::new();
        let mut layout_rg: Vec<&'static [&'static str]> = Vec::new();
        let flush_group = |out: &mut Out,
                           groups: &'static [&'static str],
                           writer: &mut super::convert::SummaryBatchWriter,
                           layout_rg: &mut Vec<&'static [&'static str]>|
         -> Result<(), String> {
            if !out.is_empty() {
                let batch = std::mem::replace(out, Out::new()).finish()?;
                writer.write_row_group(&batch)?;
                layout_rg.push(groups);
            }
            Ok(())
        };
        let flush_if_full = |out: &mut Out,
                             groups: &'static [&'static str],
                             writer: &mut super::convert::SummaryBatchWriter,
                             layout_rg: &mut Vec<&'static [&'static str]>|
         -> Result<(), String> {
            if out.len() >= MAX_SUMMARY_RG_ROWS {
                flush_group(out, groups, writer, layout_rg)?;
            }
            Ok(())
        };
        let row = |out: &mut Out, head: &[(C, V<'_>)], cols: &[(C, Op)], cells: &[Cell]| {
            if cells.len() <= 32 && head.len() + cols.len() <= 40 {
                const NONE_BLOB: Option<Vec<u8>> = None;
                let mut blobs = [NONE_BLOB; 32];
                for (slot, cell) in blobs.iter_mut().zip(cells) {
                    match cell {
                        Cell::H(h) => *slot = h.to_bytes(),
                        Cell::Sketch(s) => *slot = Some(s.to_bytes()),
                        _ => {}
                    }
                }
                let mut values = [(C::Bundle, V::Null); 40];
                let mut n = head.len();
                values[..n].copy_from_slice(head);
                for (((c, _), cell), blob) in cols.iter().zip(cells).zip(&blobs) {
                    values[n] = (
                        *c,
                        match cell {
                            Cell::Null => V::Null,
                            Cell::I(i) => V::I(*i),
                            Cell::F(f) => V::F(*f),
                            Cell::S(s) => V::S(s),
                            Cell::PackedHist(bytes) => V::Bin(bytes),
                            Cell::H(_) | Cell::Sketch(_) => blob.as_deref().map_or(V::Null, V::Bin),
                        },
                    );
                    n += 1;
                }
                out.push(&values[..n]);
                return;
            }
            let blobs: Vec<Option<Vec<u8>>> = cells
                .iter()
                .map(|cell| match cell {
                    Cell::H(h) => h.to_bytes(),
                    Cell::Sketch(s) => Some(s.to_bytes()),
                    _ => None,
                })
                .collect();
            let mut values: Vec<(C, V<'_>)> = Vec::with_capacity(head.len() + cols.len());
            values.extend_from_slice(head);
            values.extend(
                cols.iter()
                    .zip(cells)
                    .zip(&blobs)
                    .map(|(((c, _), cell), blob)| {
                        (
                            *c,
                            match cell {
                                Cell::Null => V::Null,
                                Cell::I(i) => V::I(*i),
                                Cell::F(f) => V::F(*f),
                                Cell::S(s) => V::S(s),
                                Cell::PackedHist(bytes) => V::Bin(bytes),
                                Cell::H(_) | Cell::Sketch(_) => {
                                    blob.as_deref().map_or(V::Null, V::Bin)
                                }
                            },
                        )
                    }),
            );
            out.push(&values);
        };
        for (hour, (cells, hll, capped)) in std::mem::take(&mut self.overview) {
            let observed = fin.then(|| hll.count());
            let blob = hll.to_bytes();
            row(
                &mut out,
                &[
                    (C::Bundle, V::S("overview")),
                    (C::Bucket, V::I(hour)),
                    (C::IpSketch, V::Bin(&blob)),
                    (
                        C::IpCountObserved,
                        observed.map_or(V::Null, |o| V::I(o as i64)),
                    ),
                    (
                        C::SampleCapped,
                        V::B(capped || observed.is_some_and(|o| o >= summary::IP_SAMPLE_CAP)),
                    ),
                ],
                OV_COLS,
                &cells,
            );
            flush_if_full(
                &mut out,
                &["overview", "time_series"],
                &mut writer,
                &mut layout_rg,
            )?;
        }
        for (minute, cells) in std::mem::take(&mut self.minutes) {
            row(
                &mut out,
                &[(C::Bundle, V::S("time_series")), (C::Bucket, V::I(minute))],
                TS_COLS,
                &cells,
            );
            flush_if_full(
                &mut out,
                &["overview", "time_series"],
                &mut writer,
                &mut layout_rg,
            )?;
        }
        flush_group(
            &mut out,
            &["overview", "time_series"],
            &mut writer,
            &mut layout_rg,
        )?;
        let ordered = |names: Vec<String>, known: &[&str]| -> Vec<String> {
            let mut out: Vec<String> = known
                .iter()
                .filter(|k| names.iter().any(|n| n == *k))
                .map(|k| (*k).to_owned())
                .collect();
            let mut rest: Vec<String> = names
                .into_iter()
                .filter(|n| !known.contains(&n.as_str()))
                .collect();
            rest.sort_unstable();
            out.extend(rest);
            out
        };
        let summary_fields = summary::fields();
        let ip_sketch_fields = summary::ip_sketch_fields();
        let mut fields_map = std::mem::take(&mut self.fields);
        let covered_fields: BTreeSet<String> = fields_map
            .iter()
            .filter(|(field, acc)| self.covered(field, acc))
            .map(|(field, _)| field.clone())
            .collect();
        let field_keys: Vec<String> = fields_map.keys().cloned().collect();
        let field_ip_sources = std::mem::take(&mut self.field_ip_sources);
        for field in ordered(field_keys, summary_fields) {
            let Some(acc) = fields_map.remove(&field) else {
                continue;
            };
            if !covered_fields.contains(&field) {
                continue;
            }
            let mut ranked: Vec<(String, FieldVal)> = acc.values.into_iter().collect();
            ranked.sort_unstable_by(|a, b| b.1.count.cmp(&a.1.count).then_with(|| a.0.cmp(&b.0)));
            let cut = top_k.unwrap_or(ranked.len());
            let truncated = acc.truncated || ranked.len() > cut;
            ranked.truncate(cut);
            out.push(&[
                (C::Bundle, V::S("field_totals")),
                (C::Bucket, V::I(bucket)),
                (C::FieldName, V::S(&field)),
                (C::Count, V::I(acc.total)),
                (C::Truncated, V::B(truncated)),
            ]);
            flush_if_full(&mut out, FIELD_GROUPS, &mut writer, &mut layout_rg)?;
            for (value, v) in &ranked {
                out.push(&[
                    (C::Bundle, V::S("all_fields")),
                    (C::Bucket, V::I(bucket)),
                    (C::FieldName, V::S(&field)),
                    (C::Value, V::S(value)),
                    (C::Count, V::I(v.count)),
                ]);
                flush_if_full(&mut out, FIELD_GROUPS, &mut writer, &mut layout_rg)?;
            }
            let field_sources = acc.sources;
            let ip_covered = field_ip_sources
                .get(&field)
                .is_some_and(|&s| s >= field_sources && field_sources > 0);
            let emit_ip_sketches = ip_sketch_fields.contains(&field.as_str())
                && (matches!(field.as_str(), "tls_ciphers_sha" | summary::REF_STEM) || ip_covered);
            if !emit_ip_sketches {
                continue;
            }
            let sketched = if fin { summary::IP_TOP_K } else { ranked.len() };
            if ip_covered {
                let ip_total: i64 = ranked.iter().take(sketched).map(|(_, v)| v.ip_rows).sum();
                out.push(&[
                    (C::Bundle, V::S("field_ip_totals")),
                    (C::Bucket, V::I(bucket)),
                    (C::FieldName, V::S(&field)),
                    (C::Count, V::I(ip_total)),
                    (C::Truncated, V::B(truncated || ranked.len() > sketched)),
                ]);
                flush_if_full(&mut out, FIELD_GROUPS, &mut writer, &mut layout_rg)?;
            }
            for (value, v) in ranked.iter().take(sketched) {
                let Some(hll) = &v.sketch else { continue };
                let observed = fin.then(|| hll.count());
                out.push(&[
                    (C::Bundle, V::S("all_fields_ip")),
                    (C::Bucket, V::I(bucket)),
                    (C::FieldName, V::S(&field)),
                    (C::Value, V::S(value)),
                    (C::Count, V::I(v.ip_rows)),
                    (C::IpSketch, V::Bin(&hll.to_bytes())),
                    (
                        C::IpCountObserved,
                        observed.map_or(V::Null, |o| V::I(o as i64)),
                    ),
                    (
                        C::SampleCapped,
                        V::B(v.capped || observed.is_some_and(|o| o >= summary::IP_SAMPLE_CAP)),
                    ),
                ]);
                flush_if_full(&mut out, FIELD_GROUPS, &mut writer, &mut layout_rg)?;
            }
        }
        drop(fields_map);
        flush_group(&mut out, FIELD_GROUPS, &mut writer, &mut layout_rg)?;
        for (pivot, acc) in std::mem::take(&mut self.pivots) {
            if acc.sources < sources {
                continue;
            }
            out.push(&[
                (C::Bundle, V::S("pivot_totals")),
                (C::Bucket, V::I(bucket)),
                (C::Pivot, V::S(&pivot)),
                (C::Count, V::I(acc.total)),
                (C::Truncated, V::B(acc.truncated)),
            ]);
            flush_if_full(&mut out, SLICE_GROUPS, &mut writer, &mut layout_rg)?;
            let mut values: Vec<(String, SliceAcc)> = acc.values.into_iter().collect();
            values.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            for (value, slice) in values {
                let head = [(C::Pivot, V::S(&pivot)), (C::PivotValue, V::S(&value))];
                let blob = slice.ips.to_bytes();
                out.push(&[
                    (C::Bundle, V::S("slice_overview")),
                    (C::Bucket, V::I(bucket)),
                    head[0],
                    head[1],
                    (C::Requests, V::I(slice.requests)),
                    (C::IpSketch, V::Bin(&blob)),
                ]);
                flush_if_full(&mut out, SLICE_GROUPS, &mut writer, &mut layout_rg)?;
                for (minute, cells) in slice.minutes {
                    row(
                        &mut out,
                        &[
                            (C::Bundle, V::S("slice_ts")),
                            (C::Bucket, V::I(minute)),
                            head[0],
                            head[1],
                        ],
                        TS_COLS,
                        &cells,
                    );
                    flush_if_full(&mut out, SLICE_GROUPS, &mut writer, &mut layout_rg)?;
                }
                for (field, f) in slice.fields {
                    if !covered_fields.contains(&field) {
                        continue;
                    }
                    let mut ranked: Vec<(String, i64)> = f.values.into_iter().collect();
                    ranked.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
                    let cut = top_k.unwrap_or(ranked.len());
                    let truncated = f.truncated || ranked.len() > cut;
                    ranked.truncate(cut);
                    out.push(&[
                        (C::Bundle, V::S("slice_totals")),
                        (C::Bucket, V::I(bucket)),
                        head[0],
                        head[1],
                        (C::FieldName, V::S(&field)),
                        (C::Count, V::I(f.total)),
                        (C::Truncated, V::B(truncated)),
                    ]);
                    flush_if_full(&mut out, SLICE_GROUPS, &mut writer, &mut layout_rg)?;
                    for (v, n) in ranked {
                        out.push(&[
                            (C::Bundle, V::S("slice_fields")),
                            (C::Bucket, V::I(bucket)),
                            head[0],
                            head[1],
                            (C::FieldName, V::S(&field)),
                            (C::Value, V::S(&v)),
                            (C::Count, V::I(n)),
                        ]);
                        flush_if_full(&mut out, SLICE_GROUPS, &mut writer, &mut layout_rg)?;
                    }
                }
            }
        }
        drop(covered_fields);
        flush_group(&mut out, SLICE_GROUPS, &mut writer, &mut layout_rg)?;
        let mut sessions: Vec<(SessionKey, Vec<Cell>)> =
            std::mem::take(&mut self.sessions).into_iter().collect();
        sessions.sort_unstable_by(|a, b| {
            int(&b.1[SESSION_REQS])
                .cmp(&int(&a.1[SESSION_REQS]))
                .then_with(|| a.0.cmp(&b.0))
        });
        sessions.truncate(summary::SESSION_K);
        for ((ip, ja4), cells) in sessions {
            row(
                &mut out,
                &[
                    (C::Bundle, V::S("sessions")),
                    (C::Bucket, V::I(bucket)),
                    (C::Ip, V::S(&ip)),
                    (C::Ja4, ja4.as_deref().map_or(V::Null, V::S)),
                ],
                SESSION_COLS,
                &cells,
            );
            flush_if_full(&mut out, &["sessions"], &mut writer, &mut layout_rg)?;
        }
        flush_group(&mut out, &["sessions"], &mut writer, &mut layout_rg)?;
        let mut groups_arr = std::mem::take(&mut self.groups);
        for (group, fields_slot) in GROUPS.iter().zip(groups_arr.iter_mut()) {
            let section_groups: &'static [&'static str] = match group.name {
                "dims" => &["dims"],
                "series5" => &["series5"],
                MINUTE_GROUP => &[MINUTE_GROUP],
                "bins" | "assets" | "transport" | "origin" => {
                    &["bins", "assets", "transport", "origin"]
                }
                "urls" => &["urls"],
                "quality" | "header_ip" | "crawler_ua" | "bot_ua" | "tls_fp" | "value"
                | "proxy" => PROXY_GROUPS,
                _ => TAIL_GROUPS,
            };
            let mut fields = std::mem::take(fields_slot);
            let required_sources = if group.name == "ins_source" {
                sources.saturating_sub(self.empty_sources)
            } else {
                sources
            };
            // Old v3 summaries and partials lost the original bitmap length. Only
            // field claims depend on that validation, not the independent `!` proofs.
            // `!sampling:unsampled_v2` also verifies a 32-byte bounded bitmap on every source.
            let has_bounded_capture = fields
                .get(summary::SOURCE_CAPTURE_PROOF)
                .is_some_and(|proof| proof.sources >= required_sources)
                || fields
                    .get("!sampling:unsampled_v2")
                    .is_some_and(|proof| proof.sources >= sources);
            if group.name == "ins_source" && !has_bounded_capture {
                fields.retain(|field, _| field.starts_with('!'));
            }
            let field_keys: Vec<String> = fields.keys().cloned().collect();
            for field in ordered(field_keys, group.fields) {
                let Some(acc) = fields.remove(&field) else {
                    continue;
                };
                if (group.name == "ins_source" || group.gated.contains(&field.as_str()))
                    && acc.sources < required_sources
                {
                    continue;
                }
                let cut = unit.map_or(acc.values.len(), |u| group.written(&field, u));
                let mut ranked = if group.name == "urls" && field == "url" {
                    acc.ranked_urls(cut, 5)
                } else if group.name == "urls" && field == "asn" {
                    acc.ranked_urls(cut, 10)
                } else if group.name == "ins_ip" && field == "ip_win" {
                    acc.ranked_by(GroupAcc::ip_win_score)
                } else if group.name == "ins_ip" && field == "ip_rsa" {
                    acc.ranked_by(GroupAcc::ip_rsa_score)
                } else {
                    acc.ranked()
                };
                let truncated = acc.truncated || ranked.len() > cut;
                ranked.truncate(cut);
                out.push(&[
                    (C::Bundle, V::S("dim_totals")),
                    (C::Bucket, V::I(bucket)),
                    (C::FieldName, V::S(&field)),
                    (C::Value, V::S(group.name)),
                    (C::Requests, V::I(acc.total)),
                    (C::Truncated, V::B(truncated)),
                ]);
                flush_if_full(&mut out, section_groups, &mut writer, &mut layout_rg)?;
                for (value, rows) in ranked {
                    for (b, cells) in rows {
                        row(
                            &mut out,
                            &[
                                (C::Bundle, V::S(group.name)),
                                (C::Bucket, V::I(if group.timed { *b } else { bucket })),
                                (C::FieldName, V::S(&field)),
                                (C::Value, V::S(value)),
                            ],
                            group.cols,
                            cells,
                        );
                        flush_if_full(&mut out, section_groups, &mut writer, &mut layout_rg)?;
                    }
                }
            }
            drop(fields);
            match group.name {
                "dims" => flush_group(&mut out, &["dims"], &mut writer, &mut layout_rg)?,
                "series5" => flush_group(&mut out, &["series5"], &mut writer, &mut layout_rg)?,
                MINUTE_GROUP => {
                    flush_group(&mut out, &[MINUTE_GROUP], &mut writer, &mut layout_rg)?
                }
                "origin" => flush_group(
                    &mut out,
                    &["bins", "assets", "transport", "origin"],
                    &mut writer,
                    &mut layout_rg,
                )?,
                "urls" => flush_group(&mut out, &["urls"], &mut writer, &mut layout_rg)?,
                "proxy" => flush_group(&mut out, PROXY_GROUPS, &mut writer, &mut layout_rg)?,
                _ => {}
            }
        }
        drop(groups_arr);
        let mut sample = std::mem::take(&mut self.sample);
        sample.sort_by_key(|r| (r.0, r.1));
        for (key, ts, cells) in sample.into_iter().take(summary::SAMPLE_K) {
            row(
                &mut out,
                &[
                    (C::Bundle, V::S("sample")),
                    (C::Bucket, V::I(ts)),
                    (C::SampleKey, V::I(key)),
                ],
                SAMPLE_COLS,
                &cells,
            );
            flush_if_full(&mut out, TAIL_GROUPS, &mut writer, &mut layout_rg)?;
        }
        flush_group(&mut out, TAIL_GROUPS, &mut writer, &mut layout_rg)?;
        let layout_json = serde_json::json!({ "v": 1, "rg": layout_rg }).to_string();
        writer.append_metadata(KeyValue::new("flp_summary_layout".into(), layout_json));
        writer.finish()
    }
}

/// Merges `sources` (window summaries for an hour, hour bundles for a day), in the order given,
/// into the bundle starting at `start` (seconds). The stage folds sources in file-name order.
pub fn merge(sources: &[&[u8]], start: i64, unit: Unit) -> Result<Vec<u8>, String> {
    let mut acc = Acc::new(unit);
    for source in sources {
        acc.fold(source.to_vec(), 1)?;
        acc.prune();
    }
    acc.write(start, Some(unit), unit.label())
}

/// What a bundle build folds sources into: request summaries ([`Acc`]), CMCD summaries
/// ([`cmcd_summary::BundleAcc`]), or RUM summaries ([`rum_summary::BundleAcc`]). Folding a source
/// then pruning must give the same state whether or not the build was resumed from a partial.
trait Fold: Sized {
    fn fresh(unit: Unit) -> Self;
    fn fold_source(&mut self, bytes: Vec<u8>) -> Result<(), String>;
    fn prune_state(&mut self);
    /// A raw partial, starting with [`PARTIAL_MAGIC`].
    fn encode(&self) -> Result<Vec<u8>, String>;
    fn decode(raw: &[u8], unit: Unit) -> Result<Self, String>;
    fn encode_packed_ref(&self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
        pack_partial_owned(self.encode()?, limit)
    }
    fn encode_packed_owned(self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
        self.encode_packed_ref(limit)
    }
    fn decode_packed(objects: Vec<Vec<u8>>, unit: Unit) -> Result<Self, String> {
        Self::decode(&unpack_partial(&objects)?, unit)
    }
    fn finish(self, start: i64, unit: Unit) -> Result<Vec<u8>, String>;
    /// What a partial's bytes mean; it names the partial (see [`partial_fp`]).
    fn layout() -> String;
}

impl Fold for Acc {
    fn fresh(unit: Unit) -> Self {
        Acc::new(unit)
    }
    fn fold_source(&mut self, bytes: Vec<u8>) -> Result<(), String> {
        self.fold(bytes, 1)
    }
    fn prune_state(&mut self) {
        self.prune()
    }
    fn encode(&self) -> Result<Vec<u8>, String> {
        Ok(self.encode_partial())
    }
    fn decode(raw: &[u8], unit: Unit) -> Result<Self, String> {
        Acc::decode_partial(raw, unit)
    }
    fn encode_packed_ref(&self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
        Acc::encode_packed_ref(self, limit)
    }
    fn encode_packed_owned(self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
        Acc::encode_packed_owned(self, limit)
    }
    fn decode_packed(objects: Vec<Vec<u8>>, unit: Unit) -> Result<Self, String> {
        Acc::decode_packed_partial(objects, unit)
    }
    fn finish(self, start: i64, unit: Unit) -> Result<Vec<u8>, String> {
        self.write(start, Some(unit), unit.label())
    }
    fn layout() -> String {
        let mut layout = format!("request:v{PARTIAL_VERSION}");
        layout.push_str("|catalog_plan:");
        layout.push_str(current_request_catalog_plan_id());
        for group in &GROUPS {
            layout.push_str(&format!("|{}:{}", group.name, u8::from(group.timed)));
            for (c, _) in group.cols {
                layout.push(',');
                layout.push_str(summary::COLS[*c as usize].0);
            }
        }
        layout
    }
}

/// A CMCD partial is [`PARTIAL_MAGIC`] then the bundle Parquet of its state, which folds back
/// to the same state.
impl Fold for cmcd_summary::BundleAcc {
    fn fresh(_: Unit) -> Self {
        Self::default()
    }
    fn fold_source(&mut self, bytes: Vec<u8>) -> Result<(), String> {
        self.fold(bytes)
    }
    fn prune_state(&mut self) {
        self.prune()
    }
    fn encode(&self) -> Result<Vec<u8>, String> {
        let mut raw = PARTIAL_MAGIC.to_vec();
        raw.extend(self.write()?);
        Ok(raw)
    }
    fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
        let body = raw
            .strip_prefix(PARTIAL_MAGIC.as_slice())
            .ok_or("partial_unreadable")?;
        let mut acc = Self::default();
        acc.fold(body.to_vec())?;
        Ok(acc)
    }
    fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
        self.write()
    }
    /// The partial is bundle Parquet that folds by column name.
    fn layout() -> String {
        "cmcd:v1".into()
    }
}

/// A RUM partial is [`PARTIAL_MAGIC`] then the bundle Parquet of its state, which folds back
/// to the same state.
impl Fold for rum_summary::BundleAcc {
    fn fresh(_: Unit) -> Self {
        Self::default()
    }
    fn fold_source(&mut self, bytes: Vec<u8>) -> Result<(), String> {
        self.fold(bytes)
    }
    fn prune_state(&mut self) {
        self.prune()
    }
    fn encode(&self) -> Result<Vec<u8>, String> {
        let mut raw = PARTIAL_MAGIC.to_vec();
        raw.extend(self.write()?);
        Ok(raw)
    }
    fn decode(raw: &[u8], _: Unit) -> Result<Self, String> {
        let body = raw
            .strip_prefix(PARTIAL_MAGIC.as_slice())
            .ok_or("partial_unreadable")?;
        let mut acc = Self::default();
        acc.fold(body.to_vec())?;
        Ok(acc)
    }
    fn finish(self, _: i64, _: Unit) -> Result<Vec<u8>, String> {
        self.write()
    }
    /// The partial is bundle Parquet that folds by column name.
    fn layout() -> String {
        "rum:v1".into()
    }
}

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

#[derive(Serialize, Deserialize, Default, Clone, PartialEq, Debug)]
struct State {
    /// First hour (start, seconds) the forward pass has not bundled yet.
    next_hour: Option<i64>,
    /// Current hour bundle per hour, while its day may still be (re)built or revisited.
    hours: BTreeMap<i64, String>,
    /// Current open-hour partial bundle per open hour.
    #[serde(default)]
    open_bundles: BTreeMap<i64, String>,
    /// Current day bundle per day, while it may be revisited.
    days: BTreeMap<i64, String>,
    /// Days to (re)build once the forward pass is past them.
    dirty: BTreeSet<i64>,
    /// Next hour of an unfinished revisit pass.
    revisit: Option<i64>,
    revisited_at: i64,
    /// Replaced bundles and when they may be deleted.
    retire: BTreeMap<String, i64>,
    #[serde(default)]
    inventory: Option<super::catalog::bundles::Inventory>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    open_inventories: BTreeMap<i64, super::catalog::bundles::Inventory>,
    #[serde(default)]
    publication: Option<super::catalog::bundles::Coverage>,
    #[serde(default)]
    catalog_hours: BTreeMap<i64, (super::catalog::Reference, String)>,
    /// Content-addressed catalog day index key last checked for late closed-hour windows.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    catalog_days: BTreeMap<i64, String>,
    /// When this dataset last led a [`bundle_datasets`] execution and had work.
    #[serde(default)]
    led: i64,
    /// The bundle file each listed catalog coverage names (both content-addressed, so a mapping
    /// never goes stale).
    #[serde(default)]
    files: BTreeMap<String, String>,
    /// Hours and days last re-queued because the catalog lost their bundle, so one the catalog
    /// keeps refusing is retried only every [`REVISIT_INTERVAL_S`].
    #[serde(default)]
    requeued: BTreeMap<i64, i64>,
    /// When [`Ctx::heal`] last checked every catalog bundle's file.
    #[serde(default)]
    healed: i64,
}

enum Step {
    Done,
    Pending,
}

struct Ctx<'s, 'a, R: Runtime> {
    store: &'s Store<'a, R>,
    cdn_key: &'s str,
    reserve: u32,
    windows: String,
    bundles: String,
    /// File-name prefix of the dataset's window sources (`summary=` or `window=`).
    marker: &'static str,
    now: i64,
    /// Hours with a window folder, per day listed this execution.
    present: HashMap<i64, BTreeSet<i64>>,
    report: BundleReport,
    catalog: super::catalog::Head,
    publication: Option<super::catalog::bundles::Coverage>,
    /// Every bundle file the catalog lists, once [`Ctx::heal`] has mapped them this execution.
    referenced: Option<BTreeSet<String>>,
    /// The vCPU [`Ctx::stop`] last read.
    vcpu_seen: u64,
}

/// A partial's state and object count, `Err` when it cannot be read, `None` when out of calls.
type Resume<A> = Option<Result<(A, usize), String>>;

/// An open hour's build: its state, how many windows its current snapshot covers and the end
/// (seconds) up to which its windows are settled.
struct Open<'s> {
    state: &'s mut State,
    covered: usize,
    settled: i64,
}

struct Job<'j> {
    sources: Vec<String>,
    partials: Vec<String>,
    final_key: Option<&'j str>,
    folder: String,
    start: i64,
    unit: Unit,
    coverage: Option<super::catalog::bundles::Coverage>,
}

impl<R: Runtime> Ctx<'_, '_, R> {
    fn has_prior_work(&self) -> bool {
        self.report.bytes_written > 0
            || self.report.sources > 0
            || self.report.hours + self.report.days + self.report.partials > 0
            || self.report.deleted > 0
            || self.report.inventory_blocks > 0
    }

    fn day_hour_head(
        &self,
        hour: i64,
    ) -> Result<Option<Option<super::catalog::Reference>>, String> {
        let Some(key) = self.catalog.days.get(&(hour - hour.rem_euclid(DAY_S))) else {
            return Ok(Some(None));
        };
        if !self.room(3) {
            return Ok(None);
        }
        let day = super::catalog::read_day(self.store, key)?;
        Ok(Some(day.hours.get(&hour).cloned()))
    }

    /// `closed` asks for every window of a closed hour, so an open-hour snapshot is retaken.
    fn catalog_windows(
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
                    state.inventory = Some(super::catalog::bundles::Inventory::new(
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
                        super::catalog::bundles::Inventory::new(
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
        let (complete, read_count) =
            super::catalog::bundles::collect_counting(self.store, inventory, self.reserve + 2)?;
        self.report.inventory_blocks += read_count;
        if !complete {
            return Ok(None);
        }
        Ok(Some(inventory.windows.iter().cloned().collect()))
    }

    fn room(&self, need: u32) -> bool {
        self.store.runtime.admin_remaining_calls() >= self.reserve + need
    }

    fn stop(&mut self) -> bool {
        let runtime = self.store.runtime;
        self.vcpu_seen = runtime.vcpu_ms();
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

    fn write_stop(&self) -> bool {
        let runtime = self.store.runtime;
        runtime.admin_elapsed(self.store.started) >= WALL_STOP
            || runtime.vcpu_ms() >= FINAL_WRITE_VCPU_STOP_MS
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
    fn present(&mut self, day: i64) -> Result<Option<&BTreeSet<i64>>, String> {
        if !self.present.contains_key(&day) {
            if self.catalog.version == super::catalog::VERSION {
                if !self.room(3) {
                    return Ok(None);
                }
                let hours = if let Some(key) = self.catalog.days.get(&day) {
                    let index = super::catalog::read_day(self.store, key)?;
                    index.hours.keys().copied().collect()
                } else {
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

    /// Folds what the job's best partial and its remaining sources allow this execution, then
    /// writes the bundle or a partial to resume from. An open hour folds only its settled
    /// windows into the partial and, once [`OPEN_BUNDLE_MIN`] more have settled, writes an
    /// `open_bundle=` Parquet snapshot of the same prefix in the same turn.
    fn build<A: Fold>(&mut self, job: Job<'_>, mut open: Option<Open<'_>>) -> Result<Step, String> {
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
                    super::catalog::file_bounds(k).is_some_and(|(_, end)| end <= o.settled)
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
        if job.unit == Unit::Day && self.store.runtime.vcpu_ms() >= DAY_VCPU_STOP_MS {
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
                    if self.room(1) {
                        match self.store.delete_objects(&gone) {
                            Ok(result) => self.report.deleted += result.deleted.len() as u64,
                            Err(error) => self.report.errors.push(error),
                        }
                    } else {
                        partials.extend(gone);
                    }
                }
                // A partial that cannot be read is skipped for the next one, or a fresh build,
                // and deleted with the other stale partials once this build writes.
                Some(Err(error)) => self
                    .report
                    .errors
                    .push(format!("{error}:{}", file_name(key))),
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
        let day_write_stop =
            job.unit == Unit::Day && self.store.runtime.vcpu_ms() >= DAY_WRITE_VCPU_STOP_MS;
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
            // Continuation objects go first, so a head never names a part that was not written.
            for (i, part) in objects.drain(1..).enumerate() {
                self.store.put(&part_key(&key, i + 1), part)?;
            }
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
                    coverage.file = super::worker::Output {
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
            if !stale.is_empty() && self.room(1) {
                match self.store.delete_objects(&stale) {
                    Ok(result) => self.report.deleted += result.deleted.len() as u64,
                    Err(error) => self.report.errors.push(error),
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
                    .filter_map(|k| super::catalog::file_bounds(k))
                    .map(|(_, end)| end * 1000)
                    .max()
                    .unwrap_or(job.start * 1000);
                let open_key = open_bundle_key(&self.bundles, job.start, end_ms, &sources[..done]);
                let body = acc
                    .take()
                    .ok_or("bundle_acc_missing")?
                    .finish(job.start, Unit::Hour)?;
                self.report.bytes_written += body.len() as u64;
                if self.catalog.version == super::catalog::VERSION {
                    let hash = compute_common::crypto::sha256_hex(&body);
                    let relative = open_key
                        .strip_prefix(&self.bundles)
                        .ok_or("catalog_bundle_key_invalid")?;
                    let canonical = format!("{}sha256={hash}/{relative}", self.bundles);
                    let bytes = body.len() as u64;
                    let md5 = self.store.put_verified(&canonical, body)?;
                    let old = state.open_bundles.insert(job.start, canonical.clone());
                    self.retire(state, old, Some(&canonical));
                    self.publication = Some(super::catalog::bundles::Coverage {
                        file: super::worker::Output {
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
    fn read_partial<A: Fold>(
        &mut self,
        key: &str,
        unit: Unit,
        prior_work: bool,
    ) -> Result<Resume<A>, String> {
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
        let parts = packed_parts(&head).unwrap_or(1);
        let objects = if head.starts_with(PARTIAL_MAGIC) {
            if prior_work && self.memory_stop() {
                drop(head);
                if self.report.stopped.is_none() {
                    self.report.stopped = Some("heap");
                }
                return Ok(None);
            }
            return Ok(Some(A::decode(&head, unit).map(|acc| (acc, 1))));
        } else if packed_parts(&head).is_some() {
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
            objects
        } else {
            return Ok(Some(Err("partial_unreadable".into())));
        };
        Ok(Some(
            A::decode_packed(objects, unit).map(|acc| (acc, parts)),
        ))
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
        self.catalog.version == super::catalog::VERSION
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
        let listed: Vec<super::catalog::Reference> =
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
            if !self.room(3) || !super::catalog::bundles::admitted(self.store) {
                return Ok(false);
            }
            let file = match super::catalog::bundles::load(self.store, reference) {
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
        let missing: Vec<(super::catalog::Reference, String)> = listed
            .iter()
            .map(|r| (r.clone(), state.files[&r.key].clone()))
            .filter(|(_, file)| !present.contains(file))
            .collect();
        self.referenced = Some(state.files.values().cloned().collect());
        if !missing.is_empty() {
            let Some(head) =
                super::catalog::bundles::drop_missing(self.store, &missing, self.reserve + 1)?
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
        let listing_prefix = if self.catalog.version == super::catalog::VERSION {
            format!("{folder}partial=")
        } else {
            folder.clone()
        };
        let Some(listed) = self.list_all(&listing_prefix, None)? else {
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
        if self.catalog.version == super::catalog::VERSION {
            let Some(committed) = self.catalog_windows(state, hour, true)? else {
                return Ok(Step::Pending);
            };
            windows = committed;
        }
        if windows.is_empty() {
            if had.is_some() {
                self.retire(state, had, None);
                state.hours.remove(&hour);
                state.dirty.insert(day);
            }
            state.inventory = None;
            state.open_inventories.remove(&hour);
            return Ok(Step::Done);
        }
        let key = hour_bundle_key(&self.bundles, hour, &windows);
        if had.as_deref() == Some(key.as_str()) {
            state.inventory = None;
            state.open_inventories.remove(&hour);
            return Ok(Step::Done);
        }
        let coverage = (self.catalog.version == super::catalog::VERSION).then(|| {
            super::catalog::bundles::Coverage {
                file: Default::default(),
                start: hour,
                end: hour + HOUR_S,
                windows: windows.iter().cloned().collect(),
                hours: BTreeMap::new(),
                built_generation: self.catalog.generation,
            }
        });
        let step = self.build::<A>(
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
        )?;
        if let Step::Done = step {
            self.retire(state, had, Some(&key));
            let prev_open = state.open_bundles.remove(&hour);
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
    fn open_hour<A: Fold>(
        &mut self,
        state: &mut State,
        hour: i64,
        settled: i64,
    ) -> Result<Step, String> {
        let day = hour.div_euclid(DAY_S) * DAY_S;
        if let Some(hours) = self.present.get(&day) {
            if !hours.contains(&hour) {
                return Ok(Step::Done);
            }
        }
        let folder = format!("{}{}", self.windows, hour_dir(hour));
        let listing_prefix = if self.catalog.version == super::catalog::VERSION {
            format!("{folder}partial=")
        } else {
            folder.clone()
        };
        let Some(listed) = self.list_all(&listing_prefix, None)? else {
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
        if self.catalog.version == super::catalog::VERSION {
            let Some(committed) = self.catalog_windows(state, hour, false)? else {
                return Ok(Step::Pending);
            };
            windows = committed;
        }
        // Progress, not proof: a late window sorting inside the snapshot's coverage must not
        // send the snapshot back to zero, since readers check its exact coverage themselves.
        let open_covered = state
            .open_bundles
            .get(&hour)
            .and_then(|key| parse_name(key))
            .filter(|name| name.kind == NameKind::Open && name.count <= windows.len())
            .map_or(0, |name| name.count);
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
            }),
        )?;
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
        if self.catalog.version == super::catalog::VERSION {
            sources.clear();
            for (hour, reference) in self.catalog.hour_bundles.range(day..day + DAY_S) {
                if state
                    .catalog_hours
                    .get(hour)
                    .is_none_or(|(saved, _)| saved != reference)
                {
                    if !self.room(3) || !super::catalog::bundles::admitted(self.store) {
                        return Ok(Step::Pending);
                    }
                    let coverage = super::catalog::bundles::load(self.store, reference)?;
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
        let Some(listed) = self.list_all(&folder, None)? else {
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
                coverage: (self.catalog.version == super::catalog::VERSION).then(|| {
                    super::catalog::bundles::Coverage {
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
            windows: summary::summary_prefix(&scope, TABLE),
            bundles: bundle_prefix(&scope, TABLE),
            marker: "summary=",
            state_key: STATE_KEY,
            catalog: true,
            caller: "cron:summary_bundle",
            idle_out,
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
    cmcd_bundle(store, cdn_key, reserve, None, false, &mut watermark, None)
}

fn cmcd_bundle<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    record: Option<Option<crate::admin::Record>>,
    lead: bool,
    watermark: &mut Option<Option<crate::admin::Record>>,
    idle_out: Option<&mut Option<(Option<String>, State)>>,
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
            windows: cmcd_summary::cmcd_summary_prefix(&scope, TABLE),
            bundles: bundle_prefix(&scope, CMCD_TABLE),
            marker: "window=",
            state_key: CMCD_STATE_KEY,
            catalog: false,
            caller: "cron:summary_bundle",
            idle_out,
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
    rum_bundle(store, cdn_key, reserve, None, false, &mut watermark, None)
}

fn rum_bundle<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    record: Option<Option<crate::admin::Record>>,
    lead: bool,
    watermark: &mut Option<Option<crate::admin::Record>>,
    idle_out: Option<&mut Option<(Option<String>, State)>>,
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
            windows: rum_summary::prefix(&scope),
            bundles: bundle_prefix(&scope, RUM_TABLE),
            marker: "summary=",
            state_key: RUM_STATE_KEY,
            catalog: false,
            caller: "cron:summary_bundle",
            idle_out,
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
}

impl From<DatasetReports> for WorkerDatasetReports {
    fn from(r: DatasetReports) -> Self {
        Self {
            request: r.request.map(|res| res.map(WorkerBundleReport::from)),
            cmcd: r.cmcd.map(|res| res.map(WorkerBundleReport::from)),
            rum: r.rum.map(|res| res.map(WorkerBundleReport::from)),
            cmcd_first: r.cmcd_first,
        }
    }
}

pub(super) fn handle_authorized_worker<R: Runtime>(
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
    if !super::retention::safe_scope(&super::scope(&service))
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
    let store = Store {
        runtime,
        service: &service,
        access_key,
        secret_key,
        started: pass_started,
        vcpu_start: 0,
    };
    match bundle_datasets(&store, &cdn_key, WORKER_CALL_RESERVE, 6) {
        Ok(reports) => response(serde_json::json!({
            "status": "ok",
            "reports": WorkerDatasetReports::from(reports),
        })),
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

fn state_sha256(state: &State) -> Result<[u8; 32], String> {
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
                let rep = cmcd_bundle(
                    store,
                    cdn_key,
                    reserve,
                    rec,
                    lead,
                    &mut watermark,
                    Some(&mut idle_state),
                );
                (CMCD_STATE_KEY, rep)
            }
            Kind::Rum => {
                let rec = rum_record.take();
                let rep = rum_bundle(
                    store,
                    cdn_key,
                    reserve,
                    rec,
                    lead,
                    &mut watermark,
                    Some(&mut idle_state),
                );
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
    // An idle dataset that led before an active or unvisited one rotates behind it so it does not
    // lead every subsequent execution and starve the remaining datasets of calls.
    if led_taken || stopped_with_unvisited {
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
struct Spec<'a> {
    windows: String,
    bundles: String,
    marker: &'static str,
    state_key: &'static str,
    catalog: bool,
    caller: &'static str,
    idle_out: Option<&'a mut Option<(Option<String>, State)>>,
}

/// `record` is the dataset's state when the caller already read it; a `lead` run that had work
/// stamps `led`, so the other dataset leads next.
fn run<R: Runtime, A: Fold>(
    store: &Store<'_, R>,
    cdn_key: &str,
    reserve: u32,
    record: Option<Option<crate::admin::Record>>,
    lead: bool,
    watermark_cache: &mut Option<Option<crate::admin::Record>>,
    spec: Spec<'_>,
) -> Result<BundleReport, String> {
    let idle_out = spec.idle_out;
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
        catalog: super::catalog::Head::default(),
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
    let mut published_catalog: Option<super::catalog::Head> = None;
    if let Some(publication) = state.publication.clone() {
        let publication = &publication;
        let is_open_pub =
            parse_name(&publication.file.key).is_some_and(|name| name.kind == NameKind::Open);
        let clear_closed_inventory = |state: &mut State| {
            if !is_open_pub {
                state.inventory = None;
                if publication.end - publication.start == HOUR_S {
                    state.open_inventories.remove(&publication.start);
                }
            }
        };
        match super::catalog::bundles::publish(store, publication, reserve + 1) {
            Ok(super::catalog::bundles::PublishOutcome::Published(committed)) => {
                published_catalog = Some(committed);
                if publication.end - publication.start == DAY_S {
                    ctx.report.days += 1;
                } else {
                    ctx.report.hours += 1;
                }
                state.publication = None;
                clear_closed_inventory(&mut state);
            }
            Ok(super::catalog::bundles::PublishOutcome::Superseded {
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
            Ok(super::catalog::bundles::PublishOutcome::Deferred) => {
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
    let fetched_catalog = if spec.catalog {
        super::catalog::head(
            watermark
                .as_ref()
                .map(|r| &r.value)
                .unwrap_or(&serde_json::Value::Null),
        )?
    } else {
        super::catalog::Head::default()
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
            super::catalog::bundles::cleanup(store, watermark.as_ref(), reserve + 1)?;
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
    let settled = listed_to.map(|to| to - super::settle_s(store.service.log_period) as i64);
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
    let healing = spec.catalog && ctx.catalog.version == super::catalog::VERSION;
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
                match ctx.open_hour::<A>(state, open, settled) {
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
        if spec.catalog && ctx.catalog.version == super::catalog::VERSION {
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
                if stop_or_memory(ctx) || !ctx.room(3) {
                    ctx.report.more_pending = true;
                    return Ok(());
                }
                let index = super::catalog::read_day(ctx.store, &day_key)?;
                ctx.present
                    .entry(day)
                    .or_insert_with(|| index.hours.keys().copied().collect());
                let mut day_complete = true;
                for hour in index
                    .hours
                    .keys()
                    .copied()
                    .filter(|&hour| hour >= revisit_from && hour < next)
                {
                    let Some(&committed) = index.summary_counts.get(&hour) else {
                        continue;
                    };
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
    use crate::ingest::convert;
    use crate::ingest::request_plan::request_catalog_plan_id;

    fn window(offset: i64, custom: bool) -> Vec<u8> {
        let base = 1_800_000_000 + offset;
        let mut plain = Vec::new();
        for i in 0..3 {
            plain.extend_from_slice(
                serde_json::json!({"timestamp": time::OffsetDateTime::from_unix_timestamp(base + i).unwrap().format(&time::format_description::well_known::Rfc3339).unwrap(), "tenant": "acme"})
                    .to_string()
                    .as_bytes(),
            );
            plain.push(b'\n');
        }
        let gz = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
        let schema = convert::RequestSchema::new(if custom {
            vec![convert::CustomColumn {
                name: "tenant".into(),
                kind: convert::Kind::Utf8,
                slot_only: false,
                legacy_slot: None,
            }]
        } else {
            Vec::new()
        });
        let rows = convert::convert_object_capped(&gz, 300, base, u64::MAX, &schema).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        summary::write_summary(&[&batch], base).unwrap()
    }

    fn tenant_total(bytes: Vec<u8>) -> Option<i64> {
        let mut acc = Acc::default();
        acc.fold(bytes, 1).unwrap();
        acc.fields
            .get("tenant")
            .filter(|f| acc.covered("tenant", f))
            .map(|f| f.total)
    }

    fn shield_window(offset: i64, legs: &[(bool, &str, &str, i64)], sampled: bool) -> Vec<u8> {
        let start = 1_800_000_000 + offset;
        let mut bits = [0_u8; 32];
        bits[31] = 128;
        for field in crate::catalog::data()["fields"].as_array().unwrap() {
            if matches!(
                field["id"].as_str(),
                Some("edge" | "pop" | "rid" | "prid" | "ottfb" | "sample_prob")
            ) {
                let slot = field["wire_slot"].as_u64().unwrap() as usize;
                bits[slot / 8] |= 1 << (slot % 8);
            }
        }
        let mut input = Vec::new();
        for &(edge, pop, id, us) in legs {
            let row = serde_json::json!({
                "timestamp": time::OffsetDateTime::from_unix_timestamp(start).unwrap().format(&time::format_description::well_known::Rfc3339).unwrap(),
                "edge": edge, "pop": pop, "ottfb": us, "rid": if edge { id } else { "child" },
                "prid": if edge { "" } else { id }, "sample_prob": if sampled { 0.5 } else { 1.0 },
                "_fla_source_fields_v1": format!("{}:", hex::encode(bits)),
            });
            serde_json::to_writer(&mut input, &row).unwrap();
            input.push(b'\n');
        }
        let compressed = zstd::stream::encode_all(input.as_slice(), 1).unwrap();
        let rows = convert::convert_object(&compressed, 60, start).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        summary::write_summary(&[&batch], start).unwrap()
    }

    #[test]
    fn shield_routes_join_separate_pop_shards_through_partial_hour_and_day() {
        let start = 1_800_000_000;
        let edge = shield_window(0, &[(true, "CHI", "a", 120_000)], false);
        let shield = shield_window(
            60,
            &[(false, "IAD", "a", 95_000), (false, "IAD", "a", 85_000)],
            false,
        );
        let local = shield_window(
            300,
            &[(true, "CHI", "b", 130_000), (false, "IAD", "b", 90_000)],
            false,
        );
        let mut acc = Acc::default();
        acc.fold(edge.clone(), 1).unwrap();
        let mut resumed = Acc::decode_partial(&acc.encode_partial(), Unit::Hour).unwrap();
        resumed.fold(shield.clone(), 1).unwrap();
        resumed.fold(local.clone(), 1).unwrap();
        let mut resumed = Acc::decode_partial(&resumed.encode_partial(), Unit::Hour).unwrap();
        resumed.prune();
        let hour = resumed.finish(start, Unit::Hour).unwrap();
        assert_eq!(
            hour,
            merge(&[&edge, &shield, &local], start, Unit::Hour).unwrap()
        );
        let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
        for file in [hour, day] {
            let mut decoded = Acc::new(Unit::Day);
            decoded.fold(file, 1).unwrap();
            let routes = &decoded.groups[group_index("shield_routes").unwrap()];
            let cells = &routes["route"].values[r#"["CHI","IAD"]"#][&0];
            assert_eq!(int(&cells[0]), 3);
            let h = match &cells[1] {
                Cell::H(h) => h.as_ref().clone(),
                Cell::PackedHist(bytes) => Hist::from_bytes(bytes).unwrap(),
                _ => panic!("missing overhead distribution"),
            };
            assert_eq!((h.count(), h.min, h.max), (3, 25_000, 40_000));
            assert!(routes.contains_key("!complete_v2"));
        }
    }

    #[test]
    fn shield_routes_never_certify_unresolved_sampled_or_legacy_inputs() {
        let start = 1_800_000_000;
        let edge = shield_window(0, &[(true, "CHI", "a", 120_000)], false);
        let shield = shield_window(0, &[(false, "IAD", "a", 95_000)], false);
        let good = merge(&[&shield, &edge], start, Unit::Hour).unwrap();
        let certified = |file| {
            let mut decoded = Acc::new(Unit::Day);
            decoded.fold(file, 1).unwrap();
            decoded.groups[group_index("shield_routes").unwrap()].contains_key("!complete_v2")
        };
        assert!(certified(good.clone()));
        for bad in [
            shield_window(60, &[(false, "IAD", "unmatched", 1)], false),
            shield_window(60, &[(false, "IAD", "a", 1)], true),
            window(60, false),
        ] {
            let hour = merge(&[&shield, &edge, &bad], start, Unit::Hour).unwrap();
            assert!(!certified(hour.clone()));
            assert!(!certified(
                merge(&[&good, &hour], start, Unit::Day).unwrap()
            ));
        }
    }

    #[test]
    fn shield_routes_reject_duplicate_edges_after_eviction_and_negative_overhead() {
        let start = 1_800_000_000;
        let first = shield_window(
            0,
            &[(true, "CHI", "a", 120_000), (false, "IAD", "a", 95_000)],
            false,
        );
        let later = shield_window(300, &[(true, "SEA", "later", 100_000)], false);
        let mut acc = Acc::new(Unit::Hour);
        acc.fold(first, 1).unwrap();
        acc.fold(later, 1).unwrap();
        let partial = acc.encode_partial();
        let mut proofs = Vec::new();
        for legs in [
            vec![(true, "LAX", "a", 100_000)],
            vec![(true, "LAX", "later", 10_000), (false, "IAD", "later", 1)],
            vec![(true, "LAX", "later", 10_000)],
            vec![(true, "LAX", "b", 1), (false, "IAD", "b", 10_000)],
            vec![(true, "LAX", "b", 10_000), (false, "IAD", "b", 1)],
        ] {
            let mut resumed = Acc::decode_partial(&partial, Unit::Hour).unwrap();
            resumed.fold(shield_window(600, &legs, false), 1).unwrap();
            let hour = resumed.finish(start, Unit::Hour).unwrap();
            let mut result = Acc::new(Unit::Day);
            result.fold(hour, 1).unwrap();
            let routes = &result.groups[group_index("shield_routes").unwrap()];
            proofs.push((
                routes.contains_key("!complete_v1"),
                routes.contains_key("!complete_v2"),
            ));
        }
        assert_eq!(
            proofs,
            [
                (false, false),
                (false, false),
                (false, true),
                (false, false),
                (false, true)
            ]
        );
    }

    #[test]
    fn shield_partial_supports_a_full_hour_at_100_rps_within_retry_limit() {
        let mut join = ShieldJoin::default();
        let mut routes = GroupAcc::default();
        let mut legs = Vec::new();
        for minute in 0..60_i64 {
            legs.clear();
            for i in 0..6_000_i64 {
                let edge = i != 5_999;
                let id = minute * 6_000 + i.min(5_998);
                legs.extend_from_slice(&Sha256::digest(id.to_le_bytes())[..16]);
                legs.extend_from_slice(if edge { b"CHI" } else { b"IAD" });
                legs.push(u8::from(edge));
                legs.extend_from_slice(&u32::from(edge).to_le_bytes());
            }
            join.push(minute * 60_000, &legs, &mut routes)
                .unwrap_or_else(|| panic!("lost join at minute {minute}"));
        }
        // Measure the guard alongside pruned, high-cardinality summary groups.
        let mut acc = Acc::new(Unit::Hour);
        for i in 0..12 {
            acc.fold(live_window(i * 300, 400), 1).unwrap();
            acc.prune();
        }
        acc.shield_join = Some(join);
        let group = group_index("shield_routes").unwrap();
        acc.groups[group].insert("!pending".into(), routes);
        let packed = acc.encode_packed_ref(CDN_READ_LIMIT).unwrap();
        let size: usize = packed.iter().map(Vec::len).sum();
        assert!(
            size < super::super::storage::RETRYABLE_PAYLOAD_LIMIT,
            "{size}"
        );
        let mut resumed = Acc::decode_packed_partial(packed, Unit::Hour).unwrap();
        let mut routes = resumed.groups[group].remove("!pending").unwrap();
        resumed
            .shield_join
            .as_mut()
            .unwrap()
            .settle(i64::MAX, &mut routes)
            .unwrap();
        assert_eq!(routes.total, 60);
    }

    #[test]
    fn resumed_shield_edge_index_overflow_only_drops_proof() {
        let mut acc = Acc::new(Unit::Hour);
        let mut legs = Vec::new();
        let digest = Sha256::digest(b"b");
        for n in 1..=64_u8 {
            let mut leg = [0; summary::SHIELD_LEG_BYTES];
            leg[..16].copy_from_slice(&digest[..16]);
            leg[2] ^= n;
            leg[19] = 1;
            legs.extend_from_slice(&leg);
        }
        acc.shield_join
            .as_mut()
            .unwrap()
            .push(0, &legs, &mut GroupAcc::default())
            .unwrap();
        let mut resumed = Acc::decode_partial(&acc.encode_partial(), Unit::Hour).unwrap();
        resumed
            .fold(shield_window(60, &[(true, "SEA", "b", 1)], false), 1)
            .unwrap();
        assert!(resumed.shield_join.is_none());
        let hour = resumed.finish(1_800_000_000, Unit::Hour).unwrap();
        let mut result = Acc::new(Unit::Day);
        result.fold(hour, 1).unwrap();
        assert_eq!(result.fields["pop"].total, 1);
        assert!(!result.groups[group_index("shield_routes").unwrap()].contains_key("!complete_v2"));
    }

    #[test]
    fn resumed_partials_keep_custom_field_coverage() {
        for (sources, want) in [
            ([true, true, true], Some(9)),
            ([true, true, false], None),
            ([false, true, true], None),
            ([true, false, true], None),
        ] {
            let windows: Vec<Vec<u8>> = sources
                .iter()
                .enumerate()
                .map(|(i, custom)| window(i as i64 * 300, *custom))
                .collect();
            let mut first = Acc::default();
            for w in &windows[..2] {
                first.fold(w.clone(), 1).unwrap();
            }
            let partial = first.write(1_800_000_000, None, "hour").unwrap();
            let mut resumed = Acc::default();
            resumed.fold(partial, 2).unwrap();
            resumed.fold(windows[2].clone(), 1).unwrap();
            let fin = resumed
                .write(1_800_000_000, Some(Unit::Hour), "hour")
                .unwrap();
            let refs: Vec<&[u8]> = windows.iter().map(Vec::as_slice).collect();
            let one_shot = merge(&refs, 1_800_000_000, Unit::Hour).unwrap();
            assert_eq!(tenant_total(fin.clone()), want, "{sources:?}");
            assert_eq!(fin, one_shot, "{sources:?}");
        }
    }

    /// A window summary over rows with the v3 columns; ASNs past `SERIES_ASN_K` force cuts.
    fn rich_window(offset: i64) -> Vec<u8> {
        let base = 1_800_000_000 + offset;
        let fmt = &time::format_description::well_known::Rfc3339;
        let mut plain = Vec::new();
        for i in 0..400_i64 {
            let ts = time::OffsetDateTime::from_unix_timestamp(base + i % 300).unwrap();
            let row = serde_json::json!({
                "timestamp": ts.format(fmt).unwrap(),
                "status": ([200, 503, 404][(i % 3) as usize]),
                "cache": (["HIT", "MISS"][(i % 2) as usize]),
                "ttfb": 0.001 * (i % 40) as f64,
                "elapsed": 1_000 + i * 37,
                "ottfb": 500 + i,
                "tcp_rtt": 2_000 + i % 90,
                "ploss": 0.01,
                "asn": i % 150 + offset,
                "proto": (["HTTP/2", "HTTP/3"][(i % 2) as usize]),
                "country": (["US", "DE"][(i % 2) as usize]),
                // 60 cities per window, 240 over an hour's four: past `SERIES_CITY_K`.
                "city": format!("c{}", i % 60 + offset / 5),
                "lat": 1.5,
                "lon": -2.5,
                "waf_sig": (["VERIFIED-BOT.googlebot", "x"][(i % 2) as usize]),
                "req_header_bytes": 100 * (i % 50),
                "url": (["/a.js", "/b.css", "/c"][(i % 3) as usize]),
                "rid": format!("r{offset}-{i}"),
            });
            plain.extend_from_slice(row.to_string().as_bytes());
            plain.push(b'\n');
        }
        let zst = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
        let rows = convert::convert_object(&zst, 300, base).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        summary::write_summary(&[&batch], base).unwrap()
    }

    fn flp_summary(bytes: &[u8]) -> Option<String> {
        footer_value(bytes, "flp_summary")
    }

    fn footer_value(bytes: &[u8], key: &str) -> Option<String> {
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .metadata()
            .file_metadata()
            .key_value_metadata()?
            .iter()
            .find(|kv| kv.key == key)?
            .value
            .clone()
    }

    #[test]
    fn connection_mix_preserves_empty_speed_through_partial_and_day_bundle() {
        let line = concat!(
            "{\"timestamp\":\"2027-01-15T08:00:00Z\",\"c_type\":\"cellular\",\"c_speed\":null}\n",
            "{\"timestamp\":\"2027-01-15T08:00:00Z\",\"c_type\":\"cellular\",\"c_speed\":\"\"}\n",
        );
        let compressed = zstd::stream::encode_all(line.as_bytes(), 1).unwrap();
        let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        let source = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
        let mix_group = group_index("ins_asn").unwrap();
        let source_group = group_index("ins_source").unwrap();
        let marker = "!c_type_mix:exact_v1";

        let mut first = Acc::new(Unit::Hour);
        first.fold(source.clone(), 1).unwrap();
        let mix = &first.groups[mix_group]["c_type_mix"];
        assert_eq!(GroupAcc::requests(&mix.values["[\"cellular\",null]"]), 1);
        assert_eq!(GroupAcc::requests(&mix.values["[\"cellular\",\"\"]"]), 1);
        assert!(first.groups[source_group].contains_key(marker));
        assert!(!first.groups[source_group].contains_key("!sampling:unsampled_v2"));

        let mut resumed = Acc::decode_partial(&first.encode_partial(), Unit::Hour).unwrap();
        resumed.fold(source, 1).unwrap();
        let hour = resumed
            .write(1_800_000_000, Some(Unit::Hour), "hour")
            .unwrap();
        let mut day = Acc::new(Unit::Day);
        day.fold(hour, 1).unwrap();
        let mix = &day.groups[mix_group]["c_type_mix"];
        assert_eq!(GroupAcc::requests(&mix.values["[\"cellular\",null]"]), 2);
        assert_eq!(GroupAcc::requests(&mix.values["[\"cellular\",\"\"]"]), 2);
        assert!(day.groups[source_group].contains_key(marker));
        let bundle = day.write(1_800_000_000, Some(Unit::Day), "day").unwrap();
        let mut result = Acc::new(Unit::Day);
        result.fold(bundle, 1).unwrap();
        assert!(result.groups[source_group].contains_key(marker));
    }

    #[test]
    fn connection_mix_proof_is_lost_when_a_legacy_source_is_resumed() {
        let line =
            b"{\"timestamp\":\"2027-01-15T08:00:00Z\",\"c_type\":\"cellular\",\"c_speed\":\"\"}\n";
        let compressed = zstd::stream::encode_all(line.as_slice(), 1).unwrap();
        let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        let corrected = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
        let group = group_index("ins_source").unwrap();
        let marker = "!c_type_mix:exact_v1";
        let mut legacy_acc = Acc::new(Unit::Hour);
        legacy_acc.fold(corrected.clone(), 1).unwrap();
        assert!(legacy_acc.groups[group].remove(marker).is_some());
        let legacy = legacy_acc
            .write(1_800_000_000, Some(Unit::Hour), "hour")
            .unwrap();
        let mut first = Acc::new(Unit::Hour);
        first.fold(corrected, 1).unwrap();
        let mut resumed = Acc::decode_partial(&first.encode_partial(), Unit::Hour).unwrap();
        resumed.fold(legacy, 1).unwrap();
        let hour = resumed
            .write(1_800_000_000, Some(Unit::Hour), "hour")
            .unwrap();
        let mut day = Acc::new(Unit::Day);
        day.fold(hour, 1).unwrap();
        assert!(!day.groups[group].contains_key(marker));
    }

    #[test]
    fn connection_mix_proof_rejects_non_string_speed_column() {
        let line =
            b"{\"timestamp\":\"2027-01-15T08:00:00Z\",\"c_type\":\"cellular\",\"c_speed\":\"\"}\n";
        let compressed = zstd::stream::encode_all(line.as_slice(), 1).unwrap();
        let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        let schema = batch.schema();
        let index = schema.index_of("c_speed").unwrap();
        let mut fields = schema.fields().to_vec();
        fields[index] = std::sync::Arc::new(arrow_schema::Field::new(
            "c_speed",
            arrow_schema::DataType::Int64,
            true,
        ));
        let mut columns = batch.columns().to_vec();
        columns[index] = std::sync::Arc::new(arrow_array::Int64Array::from(vec![Some(1)]));
        let bad = arrow_array::RecordBatch::try_new(
            std::sync::Arc::new(arrow_schema::Schema::new(fields)),
            columns,
        )
        .unwrap();
        let source = summary::write_summary(&[&bad], 1_800_000_000).unwrap();
        let mut result = Acc::new(Unit::Hour);
        result.fold(source, 1).unwrap();
        assert!(
            !result.groups[group_index("ins_source").unwrap()].contains_key("!c_type_mix:exact_v1")
        );
    }

    #[test]
    fn connection_mix_truncation_survives_partial_and_day_bundle() {
        let mut lines = String::new();
        for i in 0..=summary::DIM_K {
            lines.push_str(&format!(
                "{{\"timestamp\":\"2027-01-15T08:00:00Z\",\"c_type\":\"cellular\",\"c_speed\":\"speed-{i}\"}}\n"
            ));
        }
        let compressed = zstd::stream::encode_all(lines.as_bytes(), 1).unwrap();
        let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        let source = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
        let group = group_index("ins_asn").unwrap();
        let mut first = Acc::new(Unit::Hour);
        first.fold(source.clone(), 1).unwrap();
        assert!(first.groups[group]["c_type_mix"].truncated);
        let mut resumed = Acc::decode_partial(&first.encode_partial(), Unit::Hour).unwrap();
        resumed.fold(source, 1).unwrap();
        let hour = resumed
            .write(1_800_000_000, Some(Unit::Hour), "hour")
            .unwrap();
        let mut day = Acc::new(Unit::Day);
        day.fold(hour, 1).unwrap();
        assert!(day.groups[group]["c_type_mix"].truncated);
        let day_bundle = day.write(1_800_000_000, Some(Unit::Day), "day").unwrap();
        let mut result = Acc::new(Unit::Day);
        result.fold(day_bundle, 1).unwrap();
        assert!(result.groups[group]["c_type_mix"].truncated);
    }

    #[test]
    fn historical_source_claims_need_proof_through_partial_hour_and_day() {
        let start = 1_800_000_000;
        let group = group_index("ins_source").unwrap();
        let independent = "!c_type_mix:exact_v1";
        // Older v3 writers emitted identical claims for captured nulls and oversized bitmaps.
        let mut old = Out::new();
        old.push(&[
            (C::Bundle, V::S("overview")),
            (C::Bucket, V::I(start * 1000)),
            (C::Requests, V::I(1)),
        ]);
        for field in ["method", independent] {
            old.push(&[
                (C::Bundle, V::S("dim_totals")),
                (C::FieldName, V::S(field)),
                (C::Value, V::S("ins_source")),
                (C::Requests, V::I(0)),
            ]);
        }
        let legacy = convert::write_with_metadata(
            summary::schema(),
            &[&old.finish().unwrap()],
            vec![KeyValue::new("flp_summary".into(), "3".to_owned())],
        )
        .unwrap();
        let make = |bytes| {
            let row = serde_json::json!({
                "timestamp": "2027-01-15T08:00:00Z",
                "method": null,
                "_fla_source_fields_v1": format!("{}:", "ff".repeat(bytes)),
            });
            let input = zstd::stream::encode_all(row.to_string().as_bytes(), 1).unwrap();
            let rows = convert::convert_object(&input, 60, start).unwrap();
            let batch = rows.windows.into_values().next().unwrap();
            summary::write_summary(&[&batch], start).unwrap()
        };
        let fresh = make(32);
        let invalid = make(33);
        let captured = |bytes| {
            let mut acc = Acc::new(Unit::Day);
            acc.fold(bytes, 1).unwrap();
            assert!(acc.groups[group].contains_key(independent));
            acc.groups[group].contains_key("method")
        };
        assert!(captured(fresh.clone()));
        assert!(!captured(invalid.clone()));
        assert!(captured(legacy.clone()));
        assert!(!captured(merge(&[&legacy], start, Unit::Hour).unwrap()));
        assert!(!captured(merge(&[&legacy], start, Unit::Day).unwrap()));

        for (source, expected) in [(legacy, false), (invalid, false), (fresh.clone(), true)] {
            let mut partial = Acc::new(Unit::Hour);
            partial.fold(source, 1).unwrap();
            let mut resumed = Acc::decode_partial(&partial.encode_partial(), Unit::Hour).unwrap();
            resumed.fold(fresh.clone(), 1).unwrap();
            let hour = resumed.write(start, Some(Unit::Hour), "hour").unwrap();
            let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
            assert_eq!(captured(hour), expected);
            assert_eq!(captured(day), expected);
        }
    }

    #[test]
    fn unsampled_v2_summaries_preserve_field_claims_without_explicit_capture_proof() {
        let start = 1_800_000_000;
        let group = group_index("ins_source").unwrap();
        let line = format!(
            "{{\"timestamp\":\"2027-01-15T08:00:00Z\",\"method\":\"GET\",\"_fla_source_fields_v1\":\"{}80:\"}}\n",
            "00".repeat(31),
        );
        let input = zstd::stream::encode_all(line.as_bytes(), 1).unwrap();
        let rows = convert::convert_object(&input, 60, start).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        let certified = summary::write_summary(&[&batch], start).unwrap();

        let mut pre_capture_acc = Acc::new(Unit::Hour);
        pre_capture_acc.fold(certified, 1).unwrap();
        pre_capture_acc.groups[group].remove(summary::SOURCE_CAPTURE_PROOF);
        pre_capture_acc.group_acc(group, "method").sources = 1;
        let pre_capture = pre_capture_acc
            .write(start, Some(Unit::Hour), "hour")
            .unwrap();

        let hour = merge(&[&pre_capture], start, Unit::Hour).unwrap();
        let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
        for bundled in [hour, day] {
            let mut acc = Acc::new(Unit::Day);
            acc.fold(bundled, 1).unwrap();
            assert!(acc.groups[group].contains_key("!sampling:unsampled_v2"));
            assert!(acc.groups[group].contains_key("method"));
        }
    }

    #[test]
    fn sampling_coverage_survives_partial_resume_and_intersects_legacy_sources() {
        let line = format!(
            "{{\"timestamp\":\"2027-01-15T08:00:00Z\",\"status\":200,\"_fla_source_fields_v1\":\"{}80:\"}}\n",
            "00".repeat(31),
        );
        let compressed = zstd::stream::encode_all(line.as_bytes(), 1).unwrap();
        let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        let certified = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
        let marker = "!sampling:unsampled_v2";
        let status_marker = "!status:positive_v1";
        let group = group_index("ins_source").unwrap();
        let mut legacy_acc = Acc::new(Unit::Hour);
        legacy_acc.fold(certified.clone(), 1).unwrap();
        legacy_acc.groups[group].remove(marker);
        legacy_acc.groups[group].remove(status_marker);
        let legacy = legacy_acc
            .write(1_800_000_000, Some(Unit::Hour), "hour")
            .unwrap();
        let line = b"{\"timestamp\":\"2027-01-15T08:00:00Z\",\"sample_prob\":0.005}\n";
        let compressed = zstd::stream::encode_all(line.as_slice(), 1).unwrap();
        let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        let sampled = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
        for (other, expected) in [(&certified, true), (&legacy, false), (&sampled, false)] {
            let mut first = Acc::new(Unit::Hour);
            first.fold(certified.clone(), 1).unwrap();
            let mut resumed = Acc::decode_partial(&first.encode_partial(), Unit::Hour).unwrap();
            resumed.fold(other.clone(), 1).unwrap();
            let output = resumed
                .write(1_800_000_000, Some(Unit::Hour), "hour")
                .unwrap();
            let mut result = Acc::new(Unit::Day);
            result.fold(output, 1).unwrap();
            assert_eq!(result.groups[group].contains_key(marker), expected);
            assert_eq!(result.groups[group].contains_key(status_marker), expected);
        }
    }

    #[test]
    fn waterfall_validity_survives_partial_resume_with_legacy_source() {
        let legacy = include_bytes!(
            "../../tests/fixtures/summaries/legacy-summary-before-cache-state-v2.parquet"
        );
        let line = b"{\"timestamp\":\"2027-01-15T08:00:00Z\",\"cache\":\"MISS\",\"ttfb\":0.075,\"elapsed\":100000,\"ottfb\":0,\"ottlb\":60000}\n";
        let compressed = zstd::stream::encode_all(line.as_slice(), 1).unwrap();
        let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        let corrected = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
        let mut partial = Acc::new(Unit::Hour);
        partial.fold(legacy.to_vec(), 1).unwrap();
        let mut resumed = Acc::decode_partial(&partial.encode_partial(), Unit::Hour).unwrap();
        resumed.fold(corrected.clone(), 1).unwrap();
        let hour = resumed
            .write(1_800_000_000, Some(Unit::Hour), "hour")
            .unwrap();
        let expected = merge(&[legacy.as_slice(), &corrected], 1_800_000_000, Unit::Hour).unwrap();
        assert_eq!(hour, expected);
    }

    #[test]
    fn status_and_waterfall_coverage_survive_partial_resume_together() {
        let make_window = |status: serde_json::Value, timing: bool| {
            let line = serde_json::json!({
                "timestamp": "2027-01-15T08:00:00Z",
                "status": status,
                "cache": "MISS",
                "ttfb": 0.075,
                "elapsed": 100000,
                "ottfb": timing.then_some(0),
                "ottlb": timing.then_some(60000),
            })
            .to_string();
            let compressed = zstd::stream::encode_all(line.as_bytes(), 1).unwrap();
            let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
            let batch = rows.windows.into_values().next().unwrap();
            summary::write_summary(&[&batch], 1_800_000_000).unwrap()
        };
        let fresh = make_window(serde_json::json!(200), true);
        let incomplete = make_window(serde_json::Value::Null, false);
        let legacy = include_bytes!(
            "../../tests/fixtures/summaries/legacy-summary-before-cache-state-v2.parquet"
        );
        let group = group_index("ins_source").unwrap();
        let index = |column: C| {
            OV_COLS
                .iter()
                .position(|(candidate, _)| *candidate as usize == column as usize)
                .unwrap()
        };
        for (other, has_status, valid_count, expected_count) in [
            (fresh.as_slice(), true, 2, Some(2)),
            (incomplete.as_slice(), false, 1, Some(2)),
            (legacy.as_slice(), false, 1, None),
        ] {
            let mut first = Acc::new(Unit::Hour);
            first.fold(fresh.clone(), 1).unwrap();
            let mut resumed = Acc::decode_partial(&first.encode_partial(), Unit::Hour).unwrap();
            resumed.fold(other.to_vec(), 1).unwrap();
            let hour = resumed
                .write(1_800_000_000, Some(Unit::Hour), "hour")
                .unwrap();
            assert_eq!(
                hour,
                merge(&[&fresh, other], 1_800_000_000, Unit::Hour).unwrap()
            );
            let mut day = Acc::new(Unit::Day);
            day.fold(hour, 1).unwrap();
            let day = day.write(1_800_000_000, Some(Unit::Day), "day").unwrap();
            let mut result = Acc::new(Unit::Day);
            result.fold(day, 1).unwrap();
            assert_eq!(
                result.groups[group].contains_key("!status:positive_v1"),
                has_status
            );
            let count = |column| {
                result
                    .overview
                    .values()
                    .map(|(cells, _, _)| int(&cells[index(column)]))
                    .sum::<i64>()
            };
            let total = count(C::WaterfallCount);
            if let Some(expected) = expected_count {
                assert_eq!(total, expected);
            } else {
                assert!(total > valid_count);
            }
            assert_eq!(count(C::WaterfallFirstByteCount), valid_count);
            assert_eq!(count(C::WaterfallLastByteCount), valid_count);
        }
    }

    #[test]
    fn binary_partials_resume_v3_state_to_the_same_bytes() {
        let windows: Vec<Vec<u8>> = (0..4).map(|i| rich_window(i * 300)).collect();
        let refs: Vec<&[u8]> = windows.iter().map(Vec::as_slice).collect();
        for unit in [Unit::Hour, Unit::Day] {
            let mut first = Acc::new(unit);
            for w in &windows[..2] {
                first.fold(w.clone(), 1).unwrap();
                first.prune();
            }
            let partial = first.encode_partial();
            let mut resumed = Acc::decode_partial(&partial, unit).unwrap();
            assert_eq!(resumed.encode_partial().len(), partial.len());
            for w in &windows[2..] {
                resumed.fold(w.clone(), 1).unwrap();
                resumed.prune();
            }
            let fin = resumed
                .write(1_800_000_000, Some(unit), unit.label())
                .unwrap();
            assert_eq!(fin, merge(&refs, 1_800_000_000, unit).unwrap());
            assert_eq!(flp_summary(&fin).as_deref(), Some("3"));
        }
        let mut acc = Acc::new(Unit::Hour);
        for w in &windows {
            acc.fold(w.clone(), 1).unwrap();
            acc.prune();
        }
        let asn = &acc.groups[1]["asn"];
        assert_eq!(asn.values.len(), summary::SERIES_ASN_K);
        assert!(asn.truncated);
        assert_eq!(asn.total, 1600);
        assert_eq!(acc.sample.len(), summary::SAMPLE_K);
        assert!(acc
            .sample
            .windows(2)
            .all(|w| (w[0].0, w[0].1) <= (w[1].0, w[1].1)));
        assert!(Acc::decode_partial(&acc.encode_partial()[..40], Unit::Hour).is_err());
    }

    #[test]
    fn packed_partials_split_into_objects_under_the_limit_and_resume_to_the_same_bytes() {
        let windows: Vec<Vec<u8>> = (0..4).map(|i| rich_window(i * 300)).collect();
        let refs: Vec<&[u8]> = windows.iter().map(Vec::as_slice).collect();
        let mut first = Acc::new(Unit::Day);
        for w in &windows[..2] {
            first.fold(w.clone(), 1).unwrap();
            first.prune();
        }
        let raw = first.encode_partial();
        let objects = pack_partial(&raw, 4096).unwrap();
        assert!(objects.len() > 2, "{} objects", objects.len());
        assert!(objects.iter().all(|o| o.len() <= 4096));
        assert!(objects.iter().map(Vec::len).sum::<usize>() < raw.len());
        assert_eq!(packed_parts(&objects[0]), Some(objects.len()));
        assert_eq!(packed_parts(&raw), None);
        assert_eq!(unpack_partial(&objects).unwrap(), raw);
        assert!(unpack_partial(&objects[..objects.len() - 1]).is_err());

        let mut resumed =
            Acc::decode_partial(&unpack_partial(&objects).unwrap(), Unit::Day).unwrap();
        for w in &windows[2..] {
            resumed.fold(w.clone(), 1).unwrap();
            resumed.prune();
        }
        let fin = resumed
            .write(1_800_000_000, Some(Unit::Day), Unit::Day.label())
            .unwrap();
        assert_eq!(fin, merge(&refs, 1_800_000_000, Unit::Day).unwrap());

        let head = "p/year=2027/month=01/day=15/partial=c2-n9-h00000000000000ab.parquet";
        let part = part_key(head, 1);
        assert_eq!(
            part,
            "p/year=2027/month=01/day=15/partial=c2-n9-h00000000000000ab-p1.parquet"
        );
        assert_eq!(parse_name(&part), None);
    }

    #[test]
    fn counting_zstd_writer_and_chunked_vec_reader_roundtrip_multi_chunk() {
        let windows: Vec<Vec<u8>> = (0..4).map(|i| rich_window(i * 300)).collect();
        let mut acc = Acc::new(Unit::Day);
        for w in &windows {
            acc.fold(w.clone(), 1).unwrap();
            acc.prune();
        }
        let expected = acc.encode_partial();
        let small_limit = PACKED_HEAD + 64;
        let objects = acc.encode_packed_ref(small_limit).unwrap();
        assert!(
            objects.len() >= 3,
            "expected >=3 chunks, got {}",
            objects.len()
        );
        assert!(objects.iter().all(|o| o.len() <= small_limit));
        assert_eq!(packed_parts(&objects[0]), Some(objects.len()));
        assert_eq!(unpack_partial(&objects).unwrap(), expected);

        let decoded = Acc::decode_packed_partial(objects, Unit::Day).unwrap();
        assert_eq!(
            decoded
                .write(1_800_000_000, Some(Unit::Day), Unit::Day.label())
                .unwrap(),
            acc.write(1_800_000_000, Some(Unit::Day), Unit::Day.label())
                .unwrap()
        );
    }

    #[test]
    fn binary_partials_keep_gated_field_coverage() {
        let windows: Vec<Vec<u8>> = (0..2).map(|i| rich_window(i * 300)).collect();
        let has = |bytes: Vec<u8>| {
            let mut acc = Acc::default();
            acc.fold(bytes, 1).unwrap();
            let series = GROUPS.iter().position(|x| x.name == "series5").unwrap();
            ["transport", "origin", "urls", "quality", "city"].map(|g| match g {
                "city" => acc.groups[series].contains_key("city"),
                _ => {
                    let at = GROUPS.iter().position(|x| x.name == g).unwrap();
                    !acc.groups[at].is_empty()
                }
            })
        };
        let mut first = Acc::default();
        first.fold(windows[0].clone(), 1).unwrap();
        // A source from before the transport, origin, urls, quality and city rows.
        first.sources += 1;
        let mut resumed = Acc::decode_partial(&first.encode_partial(), Unit::Hour).unwrap();
        resumed.fold(windows[1].clone(), 1).unwrap();
        let fin = resumed
            .write(1_800_000_000, Some(Unit::Hour), "hour")
            .unwrap();
        assert_eq!(has(fin), [false; 5]);
        let refs: Vec<&[u8]> = windows.iter().map(Vec::as_slice).collect();
        assert_eq!(
            has(merge(&refs, 1_800_000_000, Unit::Hour).unwrap()),
            [true; 5]
        );
    }

    #[test]
    fn hours_keep_the_candidate_margin_and_days_write_the_planned_k() {
        use arrow_array::{Array, BooleanArray, StringArray};
        // `series5` values of `want` and whether the bundle flags that group field as cut.
        let read = |bundle: &[u8], want: &str| {
            let mut asns = BTreeSet::new();
            let mut flagged = None;
            for batch in
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bundle.to_vec()))
                    .unwrap()
                    .build()
                    .unwrap()
            {
                let batch = batch.unwrap();
                let col = |name: &str| batch.column_by_name(name).unwrap().clone();
                let (kind, field, value, cut) =
                    (col("bundle"), col("field"), col("value"), col("truncated"));
                let kind = kind.as_any().downcast_ref::<StringArray>().unwrap();
                let field = field.as_any().downcast_ref::<StringArray>().unwrap();
                let value = value.as_any().downcast_ref::<StringArray>().unwrap();
                let cut = cut.as_any().downcast_ref::<BooleanArray>().unwrap();
                for i in 0..batch.num_rows() {
                    if field.is_null(i) || field.value(i) != want {
                        continue;
                    }
                    match kind.value(i) {
                        "series5" => {
                            asns.insert(value.value(i).to_owned());
                        }
                        "dim_totals" if value.value(i) == "series5" => flagged = Some(cut.value(i)),
                        _ => {}
                    }
                }
            }
            (asns.len(), flagged)
        };
        let windows: Vec<Vec<u8>> = (0..4).map(|i| rich_window(i * 300)).collect();
        let refs: Vec<&[u8]> = windows.iter().map(Vec::as_slice).collect();
        // A day folds hour bundles, so an hour must keep the 4x margin for the day's ranking.
        let hour = merge(&refs, 1_800_000_000, Unit::Hour).unwrap();
        assert_eq!(read(&hour, "asn"), (summary::SERIES_ASN_K, Some(true)));
        assert_eq!(read(&hour, "city"), (summary::SERIES_CITY_K, Some(true)));
        let day = merge(&[&hour], 1_800_000_000, Unit::Day).unwrap();
        assert_eq!(read(&day, "asn"), (SERIES_ASN_TOP_K, Some(true)));
        assert_eq!(read(&day, "city"), (SERIES_CITY_TOP_K, Some(true)));
    }

    /// Every resumed execution decodes the partial first and encodes it last, on top of the
    /// folds: print that cost with an hour's worth of state (ASN dims past `DIM_K`).
    #[test]
    #[ignore = "measurement; run with --release --ignored --nocapture"]
    fn partial_round_trip_cost() {
        let mut acc = Acc::new(Unit::Hour);
        for i in 0..60 {
            acc.fold(rich_window(i * 60), 1).unwrap();
            acc.prune();
        }
        assert_eq!(acc.groups[0]["asn"].values.len(), summary::DIM_K);
        let t = std::time::Instant::now();
        let partial = acc.encode_partial();
        let encode = t.elapsed();
        let t = std::time::Instant::now();
        let back = Acc::decode_partial(&partial, Unit::Hour).unwrap();
        let decode = t.elapsed();
        assert_eq!(back.encode_partial().len(), partial.len());
        println!(
            "partial {} B: encode {:.1} ms, decode {:.1} ms",
            partial.len(),
            encode.as_secs_f64() * 1000.0,
            decode.as_secs_f64() * 1000.0
        );
    }

    /// A window summary shaped like a live one (~200 KB): `rows` rows over one minute with
    /// high-cardinality IPs, URLs, UAs, ASNs and cities and a spread of statuses.
    fn live_window(offset: i64, rows: i64) -> Vec<u8> {
        let base = 1_800_000_000 + offset;
        let fmt = &time::format_description::well_known::Rfc3339;
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64 ^ offset as u64;
        let mut next = |n: u64| {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % n
        };
        let statuses = [
            200, 200, 200, 200, 206, 304, 301, 302, 404, 403, 500, 503, 429,
        ];
        let mut plain = Vec::new();
        for i in 0..rows {
            let ts = time::OffsetDateTime::from_unix_timestamp(base + i % 60).unwrap();
            let row = serde_json::json!({
                "timestamp": ts.format(fmt).unwrap(),
                "ip": format!("10.{}.{}.{}", next(4), next(16), next(64)),
                "status": statuses[next(statuses.len() as u64) as usize],
                "cache": (["HIT", "MISS", "PASS"][next(3) as usize]),
                "ttfb": 0.001 * next(400) as f64,
                "elapsed": 1_000 + next(90_000),
                "resp_bytes": next(2_000_000),
                "host": format!("h{}.example", next(6)),
                "url": format!("/p/{}/{}", next(40), next(60)),
                "method": (["GET", "GET", "POST", "HEAD"][next(4) as usize]),
                "proto": (["HTTP/2", "HTTP/3", "HTTP/1.1"][next(3) as usize]),
                "ua": format!("Mozilla/5.0 agent{}", next(150)),
                "referer": format!("https://r{}.example/", next(80)),
                "pop": format!("P{:02}", next(60)),
                "country": format!("C{}", next(40)),
                "city": format!("city{}", next(300)),
                "lat": 1.5,
                "lon": -2.5,
                "asn": 1000 + next(400),
                "tcp_rtt": 2_000 + next(90_000),
                "ottfb": 500 + next(5_000),
                "ost": statuses[next(statuses.len() as u64) as usize],
                "backend": format!("b{}", next(4)),
                "ja4": format!("t13d{}", next(120)),
                "waf_sig": (["VERIFIED-BOT.googlebot", "x", ""][next(3) as usize]),
                "req_header_bytes": 100 * next(50),
                "content_type": (["text/html", "image/png", "application/json"][next(3) as usize]),
                "rid": format!("r{offset}-{i}"),
            });
            plain.extend_from_slice(row.to_string().as_bytes());
            plain.push(b'\n');
        }
        let zst = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
        let rows = convert::convert_object(&zst, 300, base).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        summary::write_summary(&[&batch], base).unwrap()
    }

    /// Folding and pruning live-shaped windows past every cut (IPs, URLs, sessions, small-K
    /// dims) keeps writing the same bundle bytes, directly and through a partial round trip, so
    /// a cheaper fold or prune changes no result.
    #[test]
    fn a_pruned_hour_writes_the_same_bundle() {
        let mut acc = Acc::new(Unit::Hour);
        for i in 0..24 {
            acc.fold(live_window(i * 24, 400), 1).unwrap();
            acc.prune();
        }
        assert!(acc.sessions.len() == summary::SESSION_K && acc.fields["url"].truncated);
        assert!(acc.groups[group_index("ins_source").unwrap()].contains_key("!c_type_mix:exact_v1"));
        assert!(acc.groups[group_index("ins_source").unwrap()].contains_key("!probe_url:errors_v1"));
        let partial = acc.encode_partial();
        let bundle = acc.write(1_800_000_000, Some(Unit::Hour), "hour").unwrap();
        let source_group = group_index("ins_source").unwrap();
        let mut day = Acc::new(Unit::Day);
        day.fold(bundle.clone(), 1).unwrap();
        assert!(day.groups[source_group].contains_key("!c_type_mix:exact_v1"));
        assert!(day.groups[source_group].contains_key("!probe_url:errors_v1"));
        let day_bundle = day.write(1_800_000_000, Some(Unit::Day), "day").unwrap();
        let mut compacted = Acc::new(Unit::Day);
        compacted.fold(day_bundle, 1).unwrap();
        assert!(compacted.groups[source_group].contains_key("!c_type_mix:exact_v1"));
        assert!(compacted.groups[source_group].contains_key("!probe_url:errors_v1"));
        assert_eq!(
            hex::encode(Sha256::digest(&bundle)),
            "23d78169e3a418035c3271cec465e53950b750131ee56d085072065762b0d0a9"
        );
        let resumed = Acc::decode_partial(&partial, Unit::Hour).unwrap();
        assert!(resumed.groups[source_group].contains_key("!probe_url:errors_v1"));
        assert_eq!(
            resumed
                .write(1_800_000_000, Some(Unit::Hour), "hour")
                .unwrap(),
            bundle
        );
    }

    /// The CPU of one open-hour bundling turn on a live-sized hour: resume the partial, fold the
    /// new windows, then encode the partial or write the `open_bundle=` snapshot.
    #[test]
    #[ignore = "measurement; run with --release --ignored --nocapture"]
    fn open_hour_turn_cost() {
        let windows: Vec<Vec<u8>> = (0..150).map(|i| live_window(i * 24, 1000)).collect();
        let ms = |t: std::time::Instant| t.elapsed().as_secs_f64() * 1000.0;
        let mut acc = Acc::new(Unit::Hour);
        let t = std::time::Instant::now();
        for w in &windows[..142] {
            acc.fold(w.clone(), 1).unwrap();
            acc.prune();
        }
        let fold_each = ms(t) / 142.0;
        let t = std::time::Instant::now();
        let partial = acc.encode_partial();
        let encode = ms(t);
        let t = std::time::Instant::now();
        let packed = pack_partial(&partial, CDN_READ_LIMIT).unwrap();
        let pack = ms(t);
        let t = std::time::Instant::now();
        let unpacked = unpack_partial(&packed).unwrap();
        let unpack = ms(t);
        let t = std::time::Instant::now();
        let mut acc = Acc::decode_partial(&unpacked, Unit::Hour).unwrap();
        let decode = ms(t);
        let t = std::time::Instant::now();
        for w in &windows[142..] {
            acc.fold(w.clone(), 1).unwrap();
            acc.prune();
        }
        let tail = ms(t);
        let t = std::time::Instant::now();
        let snapshot = acc.write(1_800_000_000, Some(Unit::Hour), "hour").unwrap();
        let finish = ms(t);
        println!(
            "window {} B, partial {} B ({} packed), snapshot {} B: fold {fold_each:.1} \
             ms/window, decode {decode:.1} ms (+{unpack:.1} unpack), encode {encode:.1} ms \
             (+{pack:.1} pack), 8-window tail {tail:.1} ms, finish {finish:.1} ms",
            windows[0].len(),
            partial.len(),
            packed.iter().map(Vec::len).sum::<usize>(),
            snapshot.len(),
        );
    }

    #[test]
    fn a_source_of_another_version_marks_the_bundle_mixed() {
        let v3 = rich_window(0);
        let batch = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(v3.clone()))
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let v2 = convert::write_with_metadata(
            summary::schema(),
            &[&batch],
            vec![KeyValue::new("flp_summary".into(), "2".to_owned())],
        )
        .unwrap();
        let start = 1_800_000_000;
        let clean = merge(&[&v3, &v3], start, Unit::Hour).unwrap();
        assert_eq!(flp_summary(&clean).as_deref(), Some("3"));
        let mixed = merge(&[&v3, &v2], start, Unit::Hour).unwrap();
        assert_eq!(flp_summary(&mixed).as_deref(), Some("mixed"));
        let day = merge(&[&clean, &mixed], start, Unit::Day).unwrap();
        assert_eq!(flp_summary(&day).as_deref(), Some("mixed"));

        let mut acc = Acc::new(Unit::Hour);
        acc.fold(v2, 1).unwrap();
        let resumed = Acc::decode_partial(&acc.encode_partial(), Unit::Hour).unwrap();
        assert!(resumed.foreign);
        let partial = acc.write(start, None, "hour").unwrap();
        assert_eq!(flp_summary(&partial).as_deref(), Some("mixed"));
    }

    #[test]
    fn names_round_trip_and_fingerprints_follow_the_sorted_sources() {
        let windows = vec![
            "p/year=2027/month=01/day=15/hour=08/summary=1800000060-1800000120-p1s0-n3.parquet"
                .to_owned(),
            "p/year=2027/month=01/day=15/hour=08/summary=1800000000-1800000060-p1s0-n2.parquet"
                .to_owned(),
        ];
        let key = hour_bundle_key("h/", 1_800_000_000, &windows);
        let name = parse_name(&key).unwrap();
        assert_eq!(
            (name.kind, name.unit, name.count, name.rows),
            (NameKind::Hour, 8, 2, 5)
        );
        let mut reversed = windows.clone();
        reversed.reverse();
        assert_eq!(hour_bundle_key("h/", 1_800_000_000, &reversed), key);
        let day = day_bundle_key("d/", 1_799_971_200, std::slice::from_ref(&key));
        assert!(day.starts_with("d/year=2027/month=01/day=15/day_bundle=c1-n5-h"));
        let name = parse_name(&day).unwrap();
        assert_eq!((name.kind, name.unit, name.count), (NameKind::Day, 15, 1));
        assert_eq!(
            parse_name("x/partial=c1-n5-h00000000000000ff.parquet")
                .unwrap()
                .fp,
            255
        );
        assert!(parse_name("x/summary=1-2-p1s0-n1.parquet").is_none());
    }

    use std::alloc::{GlobalAlloc, Layout, System};

    thread_local! {
        static ALLOC_CAP: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
    }

    #[test]
    fn dense_day_partial_resume_preserves_worker_headroom() {
        use super::super::hist::Bucket;
        let start = 1_799_971_200;
        let mut day = Acc::new(Unit::Day);
        day.sources = 23;
        let series = group_index("series5").unwrap();
        let group = day.group_acc(series, "asn");
        group.sources = 23;
        let rows = group.values.entry("64500".into()).or_default();
        for i in 0..23 {
            let mut cells = vec![Cell::Null; SERIES_COLS.len()];
            cells[0] = Cell::I(2800);
            for (cell, (_, op)) in cells.iter_mut().zip(SERIES_COLS) {
                if matches!(op, Merge) {
                    *cell = Cell::H(Box::new(Hist {
                        min: 730,
                        max: 180_000,
                        buckets: (100..380).map(|slot| Bucket::new(slot, 10)).collect(),
                        ..Hist::default()
                    }));
                }
            }
            rows.insert((start + i * HOUR_S) * 1000, cells);
        }
        let packed = day.encode_packed_ref(CDN_READ_LIMIT).unwrap();
        let resumed = Acc::decode_packed_partial(packed, Unit::Day).unwrap();
        let bytes: usize = resumed.groups[series]["asn"].values["64500"]
            .values()
            .flatten()
            .map(|cell| match cell {
                Cell::H(h) => h.buckets.capacity() * size_of::<Bucket>(),
                Cell::PackedHist(bytes) => bytes.len(),
                _ => 0,
            })
            .sum();
        // Leave room for the other groups, the next hour and the compressed checkpoint.
        assert!(bytes * (summary::SERIES_ASN_K + summary::SERIES_CITY_K) < 40 * 1024 * 1024);
        assert_eq!(
            resumed.write(start, Some(Unit::Day), "day").unwrap(),
            day.write(start, Some(Unit::Day), "day").unwrap()
        );
    }

    struct CappedAlloc;

    // SAFETY: Delegates directly to `std::alloc::System` with unmodified `layout`/`ptr`
    // arguments when within the thread-local test cap, or returns `null_mut()` per the
    // `GlobalAlloc` contract when a single allocation exceeds the Wasm memory ceiling.
    unsafe impl GlobalAlloc for CappedAlloc {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            if ALLOC_CAP.with(|cap| layout.size() > cap.get()) {
                return std::ptr::null_mut();
            }
            // SAFETY: Caller upholds `GlobalAlloc::alloc` preconditions (`layout.size() > 0`).
            unsafe { System.alloc(layout) }
        }
        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            if ALLOC_CAP.with(|cap| layout.size() > cap.get()) {
                return std::ptr::null_mut();
            }
            // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` preconditions.
            unsafe { System.alloc_zeroed(layout) }
        }
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            if ALLOC_CAP.with(|cap| new_size > cap.get()) {
                return std::ptr::null_mut();
            }
            // SAFETY: Caller upholds `GlobalAlloc::realloc` preconditions.
            unsafe { System.realloc(ptr, layout, new_size) }
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            // SAFETY: Caller upholds `GlobalAlloc::dealloc` preconditions.
            unsafe { System.dealloc(ptr, layout) }
        }
    }

    #[global_allocator]
    static TEST_ALLOC: CappedAlloc = CappedAlloc;

    struct CapGuard;
    impl Drop for CapGuard {
        fn drop(&mut self) {
            ALLOC_CAP.with(|cap| cap.set(usize::MAX));
        }
    }

    #[test]
    fn decode_partial_rejects_oversized_element_counts_without_oom_and_preserves_valid_roundtrip() {
        ALLOC_CAP.with(|cap| cap.set(64 * 1024 * 1024));
        let _guard = CapGuard;

        let mut invalid_empty_sources = PARTIAL_MAGIC.to_vec();
        invalid_empty_sources.extend_from_slice(&1u64.to_le_bytes());
        invalid_empty_sources.extend_from_slice(&2u64.to_le_bytes());
        assert_eq!(
            Acc::decode_partial(&invalid_empty_sources, Unit::Hour)
                .err()
                .as_deref(),
            Some("partial_unreadable")
        );

        for count in [0x4000_0000u32, u32::MAX] {
            let mut raw_cells = PARTIAL_MAGIC.to_vec();
            raw_cells.extend_from_slice(&1u64.to_le_bytes()); // sources
            raw_cells.extend_from_slice(&0u64.to_le_bytes()); // empty_sources
            raw_cells.extend_from_slice(&1u32.to_le_bytes()); // ov_len = 1
            raw_cells.extend_from_slice(&0i64.to_le_bytes()); // hour = 0
            raw_cells.extend_from_slice(&count.to_le_bytes()); // cells len
            assert_eq!(
                Acc::decode_partial(&raw_cells, Unit::Hour).err().as_deref(),
                Some("partial_unreadable")
            );

            let mut raw_val = PARTIAL_MAGIC.to_vec();
            raw_val.extend_from_slice(&1u64.to_le_bytes()); // sources
            raw_val.extend_from_slice(&0u64.to_le_bytes()); // empty_sources
            raw_val.extend_from_slice(&0u32.to_le_bytes()); // ov_len = 0
            raw_val.extend_from_slice(&0u32.to_le_bytes()); // min_len = 0
            raw_val.extend_from_slice(&1u32.to_le_bytes()); // fld_len = 1
            raw_val.extend_from_slice(&1u32.to_le_bytes()); // field str len = 1
            raw_val.push(b'f');
            raw_val.extend_from_slice(&1i64.to_le_bytes()); // total
            raw_val.push(0); // truncated
            raw_val.extend_from_slice(&1u64.to_le_bytes()); // f_sources
            raw_val.extend_from_slice(&count.to_le_bytes()); // val_len
            assert_eq!(
                Acc::decode_partial(&raw_val, Unit::Hour).err().as_deref(),
                Some("partial_unreadable")
            );

            let mut raw_ses = PARTIAL_MAGIC.to_vec();
            raw_ses.extend_from_slice(&1u64.to_le_bytes()); // sources
            raw_ses.extend_from_slice(&0u64.to_le_bytes()); // empty_sources
            raw_ses.extend_from_slice(&0u32.to_le_bytes()); // ov_len = 0
            raw_ses.extend_from_slice(&0u32.to_le_bytes()); // min_len = 0
            raw_ses.extend_from_slice(&0u32.to_le_bytes()); // fld_len = 0
            raw_ses.extend_from_slice(&count.to_le_bytes()); // ses_len
            assert_eq!(
                Acc::decode_partial(&raw_ses, Unit::Hour).err().as_deref(),
                Some("partial_unreadable")
            );

            let mut raw_grp = PARTIAL_MAGIC.to_vec();
            raw_grp.extend_from_slice(&1u64.to_le_bytes()); // sources
            raw_grp.extend_from_slice(&0u64.to_le_bytes()); // empty_sources
            raw_grp.extend_from_slice(&0u32.to_le_bytes()); // ov_len = 0
            raw_grp.extend_from_slice(&0u32.to_le_bytes()); // min_len = 0
            raw_grp.extend_from_slice(&0u32.to_le_bytes()); // fld_len = 0
            raw_grp.extend_from_slice(&0u32.to_le_bytes()); // ses_len = 0
            raw_grp.extend_from_slice(&1u32.to_le_bytes()); // groups[0] f_len = 1
            raw_grp.extend_from_slice(&1u32.to_le_bytes()); // field str len = 1
            raw_grp.push(b'g');
            raw_grp.extend_from_slice(&1i64.to_le_bytes()); // total
            raw_grp.push(0); // truncated
            raw_grp.extend_from_slice(&1u64.to_le_bytes()); // sources
            raw_grp.extend_from_slice(&count.to_le_bytes()); // v_len
            assert_eq!(
                Acc::decode_partial(&raw_grp, Unit::Hour).err().as_deref(),
                Some("partial_unreadable")
            );
        }

        // Valid empty & populated partial round-trips remain intact
        let empty_acc = Acc::new(Unit::Hour);
        let empty_encoded = empty_acc.encode_partial();
        let empty_decoded = Acc::decode_partial(&empty_encoded, Unit::Hour).unwrap();
        assert_eq!(empty_decoded.encode_partial(), empty_encoded);

        let mut populated = Acc::new(Unit::Hour);
        populated.fold(rich_window(0), 1).unwrap();
        let pop_encoded = populated.encode_partial();
        let pop_decoded = Acc::decode_partial(&pop_encoded, Unit::Hour).unwrap();
        assert_eq!(pop_decoded.encode_partial().len(), pop_encoded.len());
    }

    #[test]
    fn ttl_bucket_survives_high_cardinality_across_window_hour_and_day_bundles() {
        let fmt = &time::format_description::well_known::Rfc3339;
        let make_window = |hour_offset: i64, start_ttl: i64| -> Vec<u8> {
            let base = 1_800_000_000 + hour_offset * HOUR_S;
            let mut plain = Vec::new();
            // 360 distinct TTLs per window (720 across 2 windows > DAY_TOP_K = 500):
            // 60 in "< 60s", 100 in "1m - 1h", 100 in "1h - 1d", 100 in "> 1d", plus 5 nulls.
            let mut ttls: Vec<Option<f64>> = Vec::new();
            for j in 0..60 {
                ttls.push(Some((j as f64) + (hour_offset as f64) * 0.5));
            }
            for j in 0..100 {
                ttls.push(Some(60.0 + (start_ttl + j) as f64));
            }
            for j in 0..100 {
                ttls.push(Some(3600.0 + (start_ttl + j) as f64));
            }
            for j in 0..100 {
                ttls.push(Some(86400.0 + (start_ttl + j) as f64));
            }
            for _ in 0..5 {
                ttls.push(None);
            }
            for (i, ttl) in ttls.into_iter().enumerate() {
                let ts =
                    time::OffsetDateTime::from_unix_timestamp(base + (i as i64) % 300).unwrap();
                let mut obj = serde_json::json!({
                    "timestamp": ts.format(fmt).unwrap(),
                    "status": 200,
                    "cache": "HIT",
                    "url": "/ttl-test",
                });
                if let Some(v) = ttl {
                    obj["ttl"] = serde_json::json!(v);
                }
                plain.extend_from_slice(obj.to_string().as_bytes());
                plain.push(b'\n');
            }
            let zst = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
            let rows = convert::convert_object(&zst, 300, base).unwrap();
            let batch = rows.windows.into_values().next().unwrap();
            summary::write_summary(&[&batch], base).unwrap()
        };

        let w0 = make_window(0, 0);
        let w1 = make_window(1, 200);

        let mut h0 = Acc::new(Unit::Hour);
        h0.fold(w0, 1).unwrap();
        let h0_bytes = h0.finish(1_800_000_000, Unit::Hour).unwrap();

        let mut h1 = Acc::new(Unit::Hour);
        h1.fold(w1, 1).unwrap();
        let h1_bytes = h1.finish(1_800_000_000 + HOUR_S, Unit::Hour).unwrap();

        let mut day = Acc::new(Unit::Day);
        day.fold(h0_bytes, 1).unwrap();
        day.fold(h1_bytes, 1).unwrap();
        let day_bytes = day.finish(1_800_000_000, Unit::Day).unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(day_bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut buckets: HashMap<String, i64> = HashMap::new();
        let mut ttl_bucket_total: Option<(i64, bool)> = None;
        let mut all_fields_ttl_truncated = false;
        for batch in reader {
            let batch = batch.unwrap();
            let bundle = batch
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let field = batch
                .column_by_name("field")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let value = batch
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let requests = batch
                .column_by_name("requests")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let truncated = batch
                .column_by_name("truncated")
                .unwrap()
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                match (bundle.value(i), field.value(i)) {
                    ("urls", "ttl_bucket") => {
                        *buckets.entry(value.value(i).to_owned()).or_default() += requests.value(i);
                    }
                    ("dim_totals", "ttl_bucket") if value.value(i) == "urls" => {
                        ttl_bucket_total = Some((requests.value(i), truncated.value(i)));
                    }
                    ("field_totals", "ttl") => {
                        all_fields_ttl_truncated = truncated.value(i);
                    }
                    _ => {}
                }
            }
        }

        assert!(
            all_fields_ttl_truncated,
            "all_fields/ttl should be top-K truncated past DAY_TOP_K"
        );
        assert_eq!(ttl_bucket_total, Some((720, false)));
        assert_eq!(buckets.get("< 60s"), Some(&120));
        assert_eq!(buckets.get("1m - 1h"), Some(&200));
        assert_eq!(buckets.get("1h - 1d"), Some(&200));
        assert_eq!(buckets.get("> 1d"), Some(&200));
        assert_eq!(buckets.len(), 4);
    }

    #[test]
    fn bundle_ctx_catalog_windows_and_present_validate_day_version_and_service_id() {
        use crate::{
            admin::{FosRequest, FosResponse, Record, Service},
            ingest::catalog::{Day, Head, Reference, VERSION},
            setup::SetupStores,
            shell::Runtime,
        };
        use serde_json::{json, Value};
        use std::{
            cell::{Cell, RefCell},
            time::Instant,
        };

        struct MockRt {
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            remaining: Cell<u32>,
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

        let svc: Service = serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null
        }))
        .unwrap();

        let hour = 1_800_000_000i64;
        let day = hour - hour.rem_euclid(DAY_S);
        let day_key = "processed/_catalog/day-schema-bundle.json".to_owned();
        let catalog = Head {
            version: VERSION,
            generation: 5,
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
                    hours: BTreeMap::from([(
                        hour + HOUR_S,
                        Reference {
                            key: "processed/_catalog/blk-other-hour.json".into(),
                            generation: 5,
                        },
                    )]),
                    ..Default::default()
                },
                None,
            ),
        ];

        for (label, day_obj, expected_err) in cases {
            let rt = MockRt {
                objects: RefCell::new(BTreeMap::from([(
                    day_key.clone(),
                    serde_json::to_vec(&day_obj).unwrap(),
                )])),
                remaining: Cell::new(32),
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
                cdn_key: "cdn",
                reserve: 0,
                windows: "processed/summary/".into(),
                bundles: "processed/summary_bundles/".into(),
                marker: "summary=",
                now: 1_800_003_600,
                present: HashMap::new(),
                report: BundleReport::default(),
                catalog: catalog.clone(),
                publication: None,
                referenced: None,
                vcpu_seen: 0,
            };

            let mut state = State::default();
            let cw_res = ctx.catalog_windows(&mut state, hour, true);
            assert_eq!(
                cw_res.err().as_deref(),
                expected_err,
                "({label}): Ctx::catalog_windows Day validation mismatch"
            );

            let present_res = ctx.present(day);
            match expected_err {
                Some(expected) => assert_eq!(
                    present_res.err().as_deref(),
                    Some(expected),
                    "({label}): Ctx::present Day validation mismatch"
                ),
                None => {
                    let hours = present_res
                        .expect("Ctx::present must accept legacy v2 Day with service_id: None")
                        .expect("Ctx::present must have budget");
                    assert!(hours.contains(&(hour + HOUR_S)));
                }
            }
        }
    }

    #[test]
    fn hour_and_day_bundles_retain_slow_urls_across_partial_and_prune() {
        let mut acc = Acc::new(Unit::Hour);
        let urls_idx = GROUPS.iter().position(|g| g.name == "urls").unwrap();
        let insert_url = |acc: &mut Acc, url: &str, ttfb_us: Option<i64>, elapsed_us: i64| {
            let mut lat = Hist::default();
            if let Some(t) = ttfb_us {
                lat.add(t);
            }
            let mut elapsed = Hist::default();
            elapsed.add(elapsed_us);
            let group_acc = acc.group_acc(urls_idx, "url");
            group_acc.total += 1;
            group_acc.values.insert(
                url.to_owned(),
                BTreeMap::from([(
                    0,
                    vec![
                        Cell::I(1),
                        Cell::I(1),
                        Cell::F(elapsed_us as f64),
                        Cell::I(1),
                        if lat.is_empty() {
                            Cell::Null
                        } else {
                            Cell::H(Box::new(lat))
                        },
                        Cell::H(Box::new(elapsed)),
                    ],
                )]),
            );
        };
        for i in 0..(summary::URL_K + 600) {
            insert_url(&mut acc, &format!("/a_fast_{i:05}"), None, 1_000);
        }
        insert_url(&mut acc, "/z_slow_elapsed", None, 10_111_570);
        insert_url(&mut acc, "/z_slow_ttfb", Some(7_500_000), 2_000);

        acc.prune();
        let encoded = acc.encode_partial();
        let mut resumed = Acc::decode_partial(&encoded, Unit::Hour).unwrap();
        resumed.prune();

        let kept_urls = &resumed.groups[urls_idx]["url"];
        assert!(kept_urls.values.contains_key("/z_slow_elapsed"));
        assert!(kept_urls.values.contains_key("/z_slow_ttfb"));

        let ranked_day = kept_urls.ranked_urls(DAY_URL_K, 5);
        let day_names: std::collections::HashSet<&str> =
            ranked_day.iter().map(|(u, _)| u.as_str()).collect();
        assert!(day_names.contains("/z_slow_elapsed"));
        assert!(day_names.contains("/z_slow_ttfb"));
    }

    #[test]
    fn write_summary_and_bundle_prune_retains_single_hit_multi_hour_slow_urls() {
        let base = 1_800_000_000;
        let ts = time::OffsetDateTime::from_unix_timestamp(base + 1)
            .unwrap()
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        let mut plain = Vec::new();
        // More than SLOW_URL_RESERVE (256) fast URLs meeting `requests > 5` inside one window
        for i in 0..300 {
            let line = format!(
                "{{\"timestamp\":\"{ts}\",\"url\":\"/b_fast_hi_{i:04}\",\"elapsed\":2000,\"ttfb\":0.01}}\n"
            );
            for _ in 0..7 {
                plain.extend_from_slice(line.as_bytes());
            }
        }
        for i in 0..summary::URL_K {
            let line = format!("{{\"timestamp\":\"{ts}\",\"url\":\"/a_fast_{i:05}\",\"elapsed\":1000,\"ttfb\":0.01}}\n");
            plain.extend_from_slice(line.as_bytes());
            plain.extend_from_slice(line.as_bytes());
        }
        // Only 1 request in this hour/window, like /messagebroker/http (14 reqs over 24h)
        plain.extend_from_slice(
            format!("{{\"timestamp\":\"{ts}\",\"url\":\"/messagebroker/http\",\"elapsed\":10303000,\"ttfb\":0.01}}\n")
                .as_bytes(),
        );
        let gz = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
        let schema = convert::RequestSchema::new(Vec::new());
        let rows = convert::convert_object_capped(&gz, 300, base, u64::MAX, &schema).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        let win_bytes = summary::write_summary(&[&batch], base).unwrap();

        let mut acc = Acc::new(Unit::Hour);
        acc.fold(win_bytes, 1).unwrap();
        acc.prune();
        let urls_idx = GROUPS.iter().position(|g| g.name == "urls").unwrap();
        let kept = &acc.groups[urls_idx]["url"];
        assert!(
            kept.values.contains_key("/messagebroker/http"),
            "1-hit slow URL within busy window must survive window & hour pruning"
        );
        let ranked_day = kept.ranked_urls(DAY_URL_K, 5);
        assert!(
            ranked_day
                .iter()
                .any(|(u, _)| u.as_str() == "/messagebroker/http"),
            "1-hit slow URL must survive DAY_URL_K pruning too"
        );
    }

    #[test]
    fn streaming_write_emits_valid_layout_metadata_and_packs_owned_partials() {
        let win = rich_window(0);
        let start = 1_800_000_000;
        for unit in [Some(Unit::Hour), None] {
            let mut acc = Acc::new(Unit::Hour);
            acc.fold(win.clone(), 1).unwrap();
            acc.prune();
            let raw = acc.encode_partial();
            let packed = pack_partial_owned(raw.clone(), 4096).unwrap();
            assert_eq!(unpack_partial(&packed).unwrap(), raw);
            let bytes = acc.write(start, unit, "hour").unwrap();
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
            let meta = reader
                .metadata()
                .file_metadata()
                .key_value_metadata()
                .unwrap();
            let layout = meta
                .iter()
                .find(|kv| kv.key == "flp_summary_layout")
                .and_then(|kv| kv.value.as_deref())
                .unwrap();
            let parsed: serde_json::Value = serde_json::from_str(layout).unwrap();
            let rg = parsed["rg"].as_array().unwrap();
            assert_eq!(rg.len(), reader.metadata().num_row_groups());
            if unit == Some(Unit::Hour) {
                let urls_rg = rg
                    .iter()
                    .find(|entry| entry.as_array().unwrap().iter().any(|g| g == "urls"))
                    .expect("urls row group present");
                assert_eq!(
                    urls_rg.as_array().unwrap(),
                    &vec![serde_json::json!("urls")]
                );
                let proxy_rg = rg
                    .iter()
                    .find(|entry| entry.as_array().unwrap().iter().any(|g| g == "proxy"))
                    .expect("proxy row group present");
                assert!(!proxy_rg.as_array().unwrap().iter().any(|g| g == "sample"));
            }
        }
    }

    #[test]
    fn streaming_partial_roundtrips_and_matches_legacy_pack() {
        let win = rich_window(0);
        let start = 1_800_000_000;
        let mut acc = Acc::new(Unit::Hour);
        acc.fold(win, 1).unwrap();
        acc.prune();

        let expected_sha = hex::encode(Sha256::digest(
            Acc::decode_partial(&acc.encode_partial(), Unit::Hour)
                .unwrap()
                .write(start, Some(Unit::Hour), "hour")
                .unwrap(),
        ));

        let packed_ref = acc.encode_packed_ref(4096).unwrap();
        assert!(packed_ref.len() > 1);
        let legacy_packed = pack_partial(&acc.encode_partial(), 4096).unwrap();
        assert_eq!(
            hex::encode(Sha256::digest(
                Acc::decode_packed_partial(packed_ref.clone(), Unit::Hour)
                    .unwrap()
                    .write(start, Some(Unit::Hour), "hour")
                    .unwrap()
            )),
            expected_sha
        );
        assert_eq!(
            hex::encode(Sha256::digest(
                Acc::decode_packed_partial(legacy_packed, Unit::Hour)
                    .unwrap()
                    .write(start, Some(Unit::Hour), "hour")
                    .unwrap()
            )),
            expected_sha
        );

        let packed_owned = acc.encode_packed_owned(4096).unwrap();
        assert_eq!(packed_owned, packed_ref);

        let mut truncated = packed_ref.clone();
        truncated.last_mut().unwrap().truncate(1);
        assert_eq!(
            Acc::decode_packed_partial(truncated, Unit::Hour)
                .err()
                .as_deref(),
            Some("partial_unreadable")
        );

        let mut with_trailing = packed_ref;
        with_trailing
            .last_mut()
            .unwrap()
            .extend_from_slice(b"corrupt-trailing-frame");
        assert_eq!(
            Acc::decode_packed_partial(with_trailing, Unit::Hour)
                .err()
                .as_deref(),
            Some("partial_unreadable")
        );
    }

    #[test]
    fn streaming_partial_avoids_large_contiguous_raw_buffer_under_alloc_cap() {
        let mut acc = Acc::new(Unit::Hour);
        let urls_idx = GROUPS.iter().position(|g| g.name == "urls").unwrap();
        let entry = acc.group_acc(urls_idx, "url");
        for i in 0..25_000 {
            entry.values.insert(
                format!("/synthetic/path/with/some/length/item/{i:05}"),
                BTreeMap::from([(0, vec![Cell::I(1), Cell::I(2), Cell::I(3), Cell::I(4)])]),
            );
        }
        acc.sources = 1;
        let raw_len = acc.encode_partial().len();
        assert!(raw_len > 2 * 1024 * 1024);

        ALLOC_CAP.with(|cap| cap.set(raw_len - 1));
        let _guard = CapGuard;

        let packed = acc.encode_packed_owned(256 * 1024).unwrap();
        let decoded = Acc::decode_packed_partial(packed, Unit::Hour).unwrap();
        assert_eq!(decoded.groups[urls_idx]["url"].values.len(), 25_000);
    }

    #[test]
    fn large_slice_fields_split_into_bounded_row_groups_with_valid_layout() {
        let start = 1_800_000_000i64;
        let mut acc = Acc::new(Unit::Hour);
        acc.sources = 1;
        acc.fields.insert(
            "url".into(),
            FieldAcc {
                total: 70_000,
                truncated: false,
                values: Default::default(),
                sources: 1,
            },
        );
        let mut status_slices = FastMap::default();
        for s_idx in 0..145usize {
            let mut field_values = FastMap::default();
            for u_idx in 0..500usize {
                field_values.insert(format!("/path/{u_idx:03}"), (500 - u_idx) as i64);
            }
            let mut fields = BTreeMap::new();
            fields.insert(
                "url".into(),
                SliceField {
                    total: 500,
                    truncated: false,
                    values: field_values,
                },
            );
            status_slices.insert(
                format!("{:03}", 200 + s_idx),
                SliceAcc {
                    requests: 500,
                    ips: Hll::default(),
                    minutes: BTreeMap::new(),
                    fields,
                },
            );
        }
        acc.pivots.insert(
            "status".into(),
            PivotAcc {
                total: 72_500,
                truncated: false,
                values: status_slices,
                sources: 1,
            },
        );

        let bytes = acc.write(start, Some(Unit::Hour), "hour").unwrap();
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone())).unwrap();
        let meta = reader.metadata();
        let kv = meta.file_metadata().key_value_metadata().unwrap();
        let layout_str = kv
            .iter()
            .find(|kv| kv.key == "flp_summary_layout")
            .and_then(|kv| kv.value.as_deref())
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_str(layout_str).unwrap();
        let rgs = parsed["rg"].as_array().unwrap();
        assert_eq!(
            rgs.len(),
            meta.num_row_groups(),
            "flp_summary_layout row-group count must equal actual Parquet row groups"
        );
        assert!(
            meta.num_row_groups() >= 5,
            "expected large slice_fields section to split across multiple bounded row groups, got {}",
            meta.num_row_groups()
        );
        for rg_idx in 0..meta.num_row_groups() {
            assert!(
                meta.row_group(rg_idx).num_rows() <= MAX_SUMMARY_RG_ROWS as i64,
                "row group {rg_idx} exceeded {MAX_SUMMARY_RG_ROWS} rows: {}",
                meta.row_group(rg_idx).num_rows()
            );
        }

        let mut folded = Acc::new(Unit::Day);
        folded.fold(bytes, 1).unwrap();
        assert_eq!(folded.pivots["status"].values.len(), 145);
        assert_eq!(folded.pivots["status"].total, 72_500);
    }

    #[test]
    fn counting_zstd_writer_single_and_multi_part_match_unpack() {
        let mut payload = PARTIAL_MAGIC.to_vec();
        payload.reserve(64 * 1024);
        for i in 0..2048u32 {
            payload.extend_from_slice(format!("row-{i:04}-payload-data;").as_bytes());
        }

        let mut single_writer = CountingZstdWriter::new(1_000_000).unwrap();
        single_writer.put(&payload).unwrap();
        let single_objs = single_writer.finish_split().unwrap();
        assert_eq!(single_objs.len(), 1);
        assert_eq!(unpack_partial(&single_objs).unwrap(), payload);

        let mut multi_writer = CountingZstdWriter::new(128).unwrap();
        multi_writer.put(&payload).unwrap();
        let multi_objs = multi_writer.finish_split().unwrap();
        assert!(multi_objs.len() > 1);
        assert!(multi_objs.iter().all(|o| o.len() <= 128));
        assert_eq!(unpack_partial(&multi_objs).unwrap(), payload);
    }

    #[test]
    fn group_index_matches_groups_and_packed_partial_roundtrips() {
        for (idx, g) in GROUPS.iter().enumerate() {
            assert_eq!(group_index(g.name), Some(idx));
        }
        assert_eq!(group_index("nonexistent"), None);

        let start = 1_800_000_000;
        let win = rich_window(0);
        let expected = merge(&[&win], start, Unit::Hour).unwrap();

        let make_acc = || {
            let mut acc = Acc::new(Unit::Hour);
            acc.fold(win.clone(), 1).unwrap();
            acc.prune();
            acc
        };

        let single = make_acc().encode_packed_owned(1_000_000).unwrap();
        assert_eq!(single.len(), 1);
        assert_eq!(
            Acc::decode_packed_partial(single.clone(), Unit::Hour)
                .unwrap()
                .write(start, Some(Unit::Hour), "hour")
                .unwrap(),
            expected
        );

        let multi = make_acc().encode_packed_owned(128).unwrap();
        assert!(multi.len() > 1);
        assert!(multi.iter().all(|obj| obj.len() <= 128));
        assert_eq!(
            Acc::decode_packed_partial(multi, Unit::Hour)
                .unwrap()
                .write(start, Some(Unit::Hour), "hour")
                .unwrap(),
            expected
        );

        let mut bad_len = single.clone();
        bad_len[0][PACKED_MAGIC.len() + 4..PACKED_HEAD].copy_from_slice(&0u64.to_le_bytes());
        assert_eq!(
            Acc::decode_packed_partial(bad_len, Unit::Hour)
                .err()
                .as_deref(),
            Some("partial_unreadable")
        );

        let mut trailing = single;
        trailing[0].extend_from_slice(b"trailing");
        assert_eq!(
            Acc::decode_packed_partial(trailing, Unit::Hour)
                .err()
                .as_deref(),
            Some("partial_unreadable")
        );
    }

    fn window_catalog_provenance(bytes: &[u8]) -> Option<String> {
        footer_value(bytes, "flp_request_catalog_plan")
    }

    #[test]
    fn window_catalog_provenance_does_not_claim_capture_or_custom_plan_coverage() {
        let captured = window(0, true);
        let uncaptured = window(0, false);
        let plan = window_catalog_provenance(&captured)
            .expect("request window lost its emitting catalog-plan provenance");
        assert_eq!(plan, current_request_catalog_plan_id());
        assert_eq!(
            window_catalog_provenance(&uncaptured).as_deref(),
            Some(plan.as_str())
        );
        assert_eq!(tenant_total(captured), Some(3));
        assert_eq!(tenant_total(uncaptured), None);
    }

    #[test]
    fn window_catalog_provenance_preserves_genuine_zero_and_unknown_capture() {
        let slot = crate::catalog::data()["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|field| field["id"] == "method")
            .unwrap()["wire_slot"]
            .as_u64()
            .unwrap() as usize;
        let mut bits = vec![0; slot / 8 + 1];
        bits[slot / 8] |= 1 << (slot % 8);
        let marker = format!("{}:", hex::encode(bits));
        let mut plans = Vec::new();
        for captured in [true, false] {
            let mut input = serde_json::json!({"timestamp": "2027-01-15T08:00:00Z"});
            if captured {
                input["method"] = serde_json::Value::Null;
                input["_fla_source_fields_v1"] = serde_json::Value::String(marker.clone());
            }
            let line = serde_json::to_vec(&input).unwrap();
            let compressed = zstd::stream::encode_all(line.as_slice(), 1).unwrap();
            let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
            let batch = rows.windows.into_values().next().unwrap();
            let window = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
            plans.push(window_catalog_provenance(&window).unwrap());
            let mut acc = Acc::new(Unit::Hour);
            acc.fold(window, 1).unwrap();
            assert_eq!(acc.fields["method"].total, 0);
            assert_eq!(
                acc.groups[group_index("ins_source").unwrap()].contains_key("method"),
                captured
            );
        }
        assert_eq!(plans[0], plans[1]);
    }

    #[test]
    fn window_catalog_provenance_is_not_promoted_through_legacy_or_resumed_bundles() {
        let current = window(0, true);
        assert!(window_catalog_provenance(&current).is_some());
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(current.clone())).unwrap();
        let metadata = reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .iter()
            .filter(|kv| kv.key != "flp_request_catalog_plan")
            .cloned()
            .collect();
        let batches: Vec<_> = reader.build().unwrap().map(Result::unwrap).collect();
        assert_eq!(batches.len(), 1);
        let legacy =
            convert::encode_record_batch(summary::schema(), &batches[0], metadata).unwrap();
        assert_eq!(window_catalog_provenance(&legacy), None);

        for inputs in [
            vec![current.as_slice()],
            vec![current.as_slice(), legacy.as_slice()],
        ] {
            let hour = merge(&inputs, 1_800_000_000, Unit::Hour).unwrap();
            assert_eq!(window_catalog_provenance(&hour), None);
            assert_eq!(tenant_total(hour.clone()), Some(3 * inputs.len() as i64));
            let day = merge(&[&hour], 1_800_000_000, Unit::Day).unwrap();
            assert_eq!(window_catalog_provenance(&day), None);
            assert_eq!(tenant_total(day), Some(3 * inputs.len() as i64));
        }

        let mut partial = Acc::new(Unit::Hour);
        partial.fold(current, 1).unwrap();
        let mut resumed = Acc::decode_partial(&partial.encode_partial(), Unit::Hour).unwrap();
        resumed.fold(legacy, 1).unwrap();
        let hour = resumed
            .write(1_800_000_000, Some(Unit::Hour), "hour")
            .unwrap();
        assert_eq!(window_catalog_provenance(&hour), None);
        assert_eq!(tenant_total(hour), Some(6));
    }

    #[test]
    fn categorical_counts_require_totals_from_every_source_even_after_resume() {
        let start = 1_800_000_000;
        let mut old = Acc::new(Unit::Hour);
        old.fold(window(0, false), 1).unwrap();
        old.fields.remove("method").unwrap();
        old.fields.remove("status").unwrap();
        let legacy = old.write(start, Some(Unit::Hour), "hour").unwrap();
        let mut partial = Acc::new(Unit::Day);
        partial.fold(legacy, 1).unwrap();
        let mut resumed = Acc::decode_partial(&partial.encode_partial(), Unit::Day).unwrap();
        resumed.fold(window(3600, false), 1).unwrap();
        let day = resumed.write(start, Some(Unit::Day), "day").unwrap();
        let mut output = Acc::default();
        output.fold(day, 1).unwrap();
        assert!(!output.fields.contains_key("method"));
        assert!(!output.fields.contains_key("status"));
        assert_eq!(output.fields["resp_header_content_encoding"].total, 0);
    }

    #[test]
    fn catalog_plan_binds_recipe_semantics_even_with_identical_fields() {
        let mut catalog = crate::catalog::data().clone();
        catalog["categorical_rollups"]["method"]["nulls"] = "count".into();
        assert_ne!(
            request_catalog_plan_id(
                convert::schema_hash(),
                summary::fields(),
                summary::ip_sketch_fields(),
                &catalog,
            ),
            current_request_catalog_plan_id()
        );
    }

    #[test]
    fn catalog_plan_changes_invalidate_durable_partial_identity() {
        let schema = super::super::convert::schema_hash();
        let catalog = crate::catalog::data();
        let fields = summary::fields();
        let ips = summary::ip_sketch_fields();
        let current = current_request_catalog_plan_id();
        let mut fewer_fields = fields.to_vec();
        fewer_fields.pop();
        let mut reversed_fields = fields.to_vec();
        reversed_fields.reverse();
        let mut fewer_ips = ips.to_vec();
        fewer_ips.pop();
        let mut changed_enum = catalog.clone();
        changed_enum["enum_encodings"]["CONN_SPEED_ENCODE"]["broadband"] = serde_json::json!("Z");
        let changed = [
            request_catalog_plan_id(schema, &fewer_fields, ips, catalog),
            request_catalog_plan_id(schema, &reversed_fields, ips, catalog),
            request_catalog_plan_id(schema, fields, &fewer_ips, catalog),
            request_catalog_plan_id("other-schema", fields, ips, catalog),
            request_catalog_plan_id(schema, fields, ips, &changed_enum),
        ];
        let names = ["summary=1800000000-1800000300-p1s0-n1.parquet"];
        for plan in changed {
            assert_ne!(plan, current);
            let other_layout = Acc::layout().replace(current, &plan);
            assert_ne!(partial_fp(&other_layout, names), partial_fingerprint(names));
        }
    }

    #[test]
    fn url_error_counts_invalidate_partial_state_without_that_column() {
        let layout = Acc::layout();
        let (prefix, url) = layout.split_once("|ins_url:").unwrap();
        let (cols, rest) = url.split_once('|').unwrap();
        let previous = format!("{prefix}|ins_url:{}|{rest}", cols.replace(",errors", ""));
        let names = ["summary=1800000000-1800000300-p1s0-n1.parquet"];
        assert_ne!(partial_fp(&previous, names), partial_fingerprint(names));
    }

    #[test]
    fn catalog_plan_tracks_effective_virtual_csv_sources() {
        let schema = super::super::convert::schema_hash();
        let fields = summary::fields();
        let ips = summary::ip_sketch_fields();
        let mut catalog = crate::catalog::data().clone();
        catalog["virtual_csv_columns"]["waf_sig_ind"] = serde_json::json!("edge_score_reason");
        assert_eq!(
            summary::effective_virtual_csv_columns(&catalog)["waf_sig_ind"],
            "edge_score_reason"
        );
        assert_ne!(
            request_catalog_plan_id(schema, fields, ips, &catalog),
            current_request_catalog_plan_id(),
            "a virtual categorical counter must not resume a different source column"
        );
        catalog["virtual_csv_columns"] = serde_json::Value::Null;
        assert_eq!(
            request_catalog_plan_id(schema, fields, ips, &catalog),
            current_request_catalog_plan_id(),
            "explicit built-in mappings and their fallback have identical semantics"
        );
        catalog["virtual_csv_columns"] = serde_json::json!({"waf_sig_ind": false});
        assert_eq!(
            summary::effective_virtual_csv_columns(&catalog)["waf_sig_ind"],
            "waf_sig"
        );
        assert_eq!(
            request_catalog_plan_id(schema, fields, ips, &catalog),
            current_request_catalog_plan_id(),
            "non-string mappings use the same production fallback"
        );
    }

    #[test]
    fn catalog_plan_tracks_effective_legacy_enum_tables() {
        let mut catalog = crate::catalog::data().clone();
        catalog["enum_encodings"] = serde_json::Value::Null;
        catalog["enum_field_tables"] = serde_json::Value::Null;
        let identity = |catalog: &serde_json::Value| {
            request_catalog_plan_id(
                super::super::convert::schema_hash(),
                summary::fields(),
                summary::ip_sketch_fields(),
                catalog,
            )
        };
        let before = identity(&catalog);
        assert_eq!(
            super::super::convert::effective_enum_decode_maps(&catalog)["c_speed"]["B"],
            "broadband"
        );
        assert_eq!(
            before,
            current_request_catalog_plan_id(),
            "explicit and legacy fallback tables decode the same values"
        );
        catalog["CONN_SPEED_ENCODE"]["broadband"] = serde_json::json!("Z");
        assert_eq!(
            super::super::convert::effective_enum_decode_maps(&catalog)["c_speed"]["Z"],
            "broadband"
        );
        assert_ne!(
            identity(&catalog),
            before,
            "the production decoder also supports legacy top-level enum tables"
        );
    }

    #[test]
    fn catalog_plan_tracks_marker_slots_outside_the_logged_wire_layout() {
        let mut catalog = crate::catalog::data().clone();
        let field = catalog["fields"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|field| field["id"] == "waf_sig_ind")
            .unwrap();
        assert!(crate::catalog::logged_vcl(field).is_none());
        field["wire_slot"] = serde_json::json!(254);
        assert_ne!(
            request_catalog_plan_id(
                super::super::convert::schema_hash(),
                summary::fields(),
                summary::ip_sketch_fields(),
                &catalog,
            ),
            current_request_catalog_plan_id(),
            "capture-marker interpretation is not limited to logged wire columns"
        );
    }

    #[test]
    fn catalog_plan_identity_ignores_presentation_metadata() {
        let mut catalog = crate::catalog::data().clone();
        catalog["fields"][0]["label"] = serde_json::json!("A different display label");
        catalog["fields"][0]["description"] = serde_json::json!("Different help text");
        catalog["CONN_SPEED_ENCODE"]["broadband"] = serde_json::json!("Z");
        assert_eq!(
            request_catalog_plan_id(
                super::super::convert::schema_hash(),
                summary::fields(),
                summary::ip_sketch_fields(),
                &catalog,
            ),
            current_request_catalog_plan_id()
        );
    }

    #[test]
    fn legacy_field_ip_source_counts_do_not_match_the_current_partial_fingerprint() {
        let names = ["summary=1800000000-1800000300-p1s0-n1.parquet"];
        let legacy_layout =
            Acc::layout().replacen(&format!("request:v{PARTIAL_VERSION}"), "request:v4", 1);
        assert_ne!(
            partial_fp(&legacy_layout, names),
            partial_fingerprint(names)
        );
    }

    #[test]
    fn field_ip_coverage_survives_sketch_caps_and_partial_resume() {
        let start = 1_800_000_000;
        let window = |offset: usize, n: usize| {
            let plain: String = (offset..offset + n)
                .map(|i| {
                    format!(
                        "{{\"timestamp\":\"2027-01-15T08:00:01Z\",\"ip\":\"192.0.2.1\",\"tls_ciphers_sha\":\"{i:064x}\"}}\n"
                    )
                })
                .collect();
            let compressed = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
            let rows = convert::convert_object(&compressed, 300, start).unwrap();
            let batch = rows.windows.into_values().next().unwrap();
            summary::write_summary(&[&batch], start).unwrap()
        };
        let coverage = |bytes: Vec<u8>| {
            let mut found = None;
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
                .unwrap()
                .build()
                .unwrap();
            for batch in reader {
                let batch = batch.unwrap();
                let cols = Cols::new(&batch);
                for i in 0..batch.num_rows() {
                    if cols.s(C::Bundle, i) == Some("field_ip_totals")
                        && cols.s(C::FieldName, i) == Some("tls_ciphers_sha")
                    {
                        found = match cols.0[C::Truncated as usize] {
                            TypedCol::Bool(a) if a.is_valid(i) => Some(a.value(i)),
                            _ => None,
                        };
                    }
                }
            }
            found
        };
        assert_eq!(coverage(window(0, summary::IP_TOP_K + 1)), Some(true));
        let first = window(0, 300);
        assert_eq!(coverage(first.clone()), Some(false));
        let mut hour = Acc::new(Unit::Hour);
        hour.fold(first, 1).unwrap();
        hour.prune();
        hour.fold(window(300, 300), 1).unwrap();
        hour.prune();
        let packed = hour.encode_packed_owned(1_000_000).unwrap();
        let resumed = Acc::decode_packed_partial(packed, Unit::Hour).unwrap();
        let hour = resumed.write(start, Some(Unit::Hour), "hour").unwrap();
        assert_ne!(coverage(hour.clone()), Some(false));
        let mut day = Acc::new(Unit::Day);
        day.fold(hour, 1).unwrap();
        let day = day.write(start, Some(Unit::Day), "day").unwrap();
        assert_ne!(coverage(day), Some(false));
    }

    #[test]
    fn ins_ip_win_and_field_ip_totals_roundtrip_partial_and_gate_older_sources() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "ip": "1.1.1.1",
                "url": "/login",
                "status": 401,
                "ja4": "fp1",
                "ja3": "j1",
                "tls_ciphers_sha": "c1"
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "ip": "2.2.2.2",
                "url": "/missing",
                "status": 404,
                "ja4": "fp1",
                "ja3": "j1",
                "tls_ciphers_sha": "c1"
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let new_win = summary::write_summary(&[&batch], start).unwrap();

        // Simulate a legacy v3 summary that lacks ins_ip/ip_win and field_ip_totals.
        let legacy_win = {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(new_win.clone()))
                    .unwrap()
                    .build()
                    .unwrap();
            let mut filtered_batches = Vec::new();
            for rb in reader {
                let rb = rb.unwrap();
                let b_col = rb
                    .column_by_name("bundle")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let f_col = rb
                    .column_by_name("field")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let mut cols_vec = rb.columns().to_vec();
                let new_bundles: StringArray = (0..rb.num_rows())
                    .map(|i| {
                        let bundle = b_col.value(i);
                        let field = f_col.value(i);
                        let drop_row = bundle == "field_ip_totals"
                            || (bundle == "ins_ip" && field == "ip_win")
                            || (bundle == "dim_totals" && field == "ip_win")
                            || (bundle == "all_fields_ip" && matches!(field, "ja4" | "ja3"));
                        Some(if drop_row { "legacy_ignored" } else { bundle })
                    })
                    .collect();
                let b_idx = rb.schema().index_of("bundle").unwrap();
                cols_vec[b_idx] = std::sync::Arc::new(new_bundles);
                filtered_batches.push(RecordBatch::try_new(rb.schema(), cols_vec).unwrap());
            }
            let refs: Vec<&RecordBatch> = filtered_batches.iter().collect();
            convert::write_with_metadata(
                summary::schema(),
                &refs,
                vec![KeyValue::new(
                    "flp_summary".into(),
                    summary::SUMMARY_VERSION.to_string(),
                )],
            )
            .unwrap()
        };

        // 1. Clean packed-partial round-trip preserves ip_win & field_ip_totals.
        let mut clean_acc = Acc::new(Unit::Hour);
        clean_acc.fold(new_win.clone(), 1).unwrap();
        clean_acc.prune();
        let packed = clean_acc.encode_packed_owned(1_000_000).unwrap();
        let clean_bundle = Acc::decode_packed_partial(packed, Unit::Hour)
            .unwrap()
            .write(start, Some(Unit::Hour), "hour")
            .unwrap();
        let has_row = |bytes: &[u8], want_bundle: &str, want_field: &str| {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
                    .unwrap()
                    .build()
                    .unwrap();
            reader.into_iter().any(|rb| {
                let rb = rb.unwrap();
                let b = rb
                    .column_by_name("bundle")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let f = rb
                    .column_by_name("field")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..rb.num_rows()).any(|i| b.value(i) == want_bundle && f.value(i) == want_field)
            })
        };
        assert!(has_row(&clean_bundle, "ins_ip", "ip_win"));
        assert!(has_row(&clean_bundle, "field_ip_totals", "ja4"));
        assert!(has_row(&clean_bundle, "all_fields_ip", "ja4"));

        // 2. Mixing with a legacy v3 summary gates ip_win and ja4/ja3 IP sketches out,
        // while retaining ins_ip/ip and tls_ciphers_sha.
        let mixed_bundle = merge(
            &[new_win.as_slice(), legacy_win.as_slice()],
            start,
            Unit::Hour,
        )
        .unwrap();
        assert!(has_row(&mixed_bundle, "ins_ip", "ip"));
        assert!(!has_row(&mixed_bundle, "ins_ip", "ip_win"));
        assert!(!has_row(&mixed_bundle, "field_ip_totals", "ja4"));
        assert!(!has_row(&mixed_bundle, "all_fields_ip", "ja4"));
        assert!(has_row(&mixed_bundle, "all_fields_ip", "tls_ciphers_sha"));
    }

    #[test]
    fn partial_raw_max_is_64_mib_and_unpack_rejects_larger() {
        assert_eq!(PARTIAL_RAW_MAX, 64 << 20);
        let mut head = Vec::new();
        head.extend_from_slice(PACKED_MAGIC);
        head.extend_from_slice(&1u32.to_le_bytes());
        head.extend_from_slice(&((64u64 << 20) + 1).to_le_bytes());
        assert_eq!(unpack_partial(&[head]).unwrap_err(), "partial_unreadable");
    }

    #[test]
    fn crawler_ua_roundtrips_and_gates_legacy_sources() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "ua": "GPTBot/1.0",
                "resp_bytes": 4096
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "ua": "Mozilla/5.0 Chrome/120.0",
                "resp_bytes": 1024
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let new_win = summary::write_summary(&[&batch], start).unwrap();

        let legacy_win = {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(new_win.clone()))
                    .unwrap()
                    .build()
                    .unwrap();
            let mut filtered_batches = Vec::new();
            for rb in reader {
                let rb = rb.unwrap();
                let b_col = rb
                    .column_by_name("bundle")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let v_col = rb
                    .column_by_name("value")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let mut cols_vec = rb.columns().to_vec();
                let new_bundles: StringArray = (0..rb.num_rows())
                    .map(|i| {
                        let bundle = b_col.value(i);
                        let drop_row = bundle == "crawler_ua"
                            || (bundle == "dim_totals"
                                && !v_col.is_null(i)
                                && v_col.value(i) == "crawler_ua");
                        Some(if drop_row { "legacy_ignored" } else { bundle })
                    })
                    .collect();
                let b_idx = rb.schema().index_of("bundle").unwrap();
                cols_vec[b_idx] = std::sync::Arc::new(new_bundles);
                filtered_batches.push(RecordBatch::try_new(rb.schema(), cols_vec).unwrap());
            }
            let refs: Vec<&RecordBatch> = filtered_batches.iter().collect();
            convert::write_with_metadata(
                summary::schema(),
                &refs,
                vec![KeyValue::new(
                    "flp_summary".into(),
                    summary::SUMMARY_VERSION.to_string(),
                )],
            )
            .unwrap()
        };

        let mut clean_acc = Acc::new(Unit::Hour);
        clean_acc.fold(new_win.clone(), 1).unwrap();
        clean_acc.fold(new_win.clone(), 1).unwrap();
        clean_acc.prune();
        let packed = clean_acc.encode_packed_owned(1_000_000).unwrap();
        let clean_bundle = Acc::decode_packed_partial(packed, Unit::Hour)
            .unwrap()
            .write(start, Some(Unit::Hour), "hour")
            .unwrap();

        let read_crawler_ua = |bytes: &[u8]| -> (Option<i64>, Option<(i64, i64)>) {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
                    .unwrap()
                    .build()
                    .unwrap();
            let mut dim_total = None;
            let mut gpt_row = None;
            for rb in reader {
                let rb = rb.unwrap();
                let b = rb
                    .column_by_name("bundle")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let f = rb
                    .column_by_name("field")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let v = rb
                    .column_by_name("value")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let reqs = rb
                    .column_by_name("requests")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let rbytes = rb
                    .column_by_name("resp_bytes_sum")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for i in 0..rb.num_rows() {
                    if b.value(i) == "dim_totals"
                        && f.value(i) == "ua"
                        && v.value(i) == "crawler_ua"
                    {
                        dim_total = Some(reqs.value(i));
                    } else if b.value(i) == "crawler_ua"
                        && f.value(i) == "ua"
                        && v.value(i) == "GPTBot/1.0"
                    {
                        gpt_row = Some((reqs.value(i), rbytes.value(i)));
                    }
                }
            }
            (dim_total, gpt_row)
        };

        assert_eq!(read_crawler_ua(&clean_bundle), (Some(2), Some((2, 8192))));

        let mixed_bundle = merge(
            &[new_win.as_slice(), legacy_win.as_slice()],
            start,
            Unit::Hour,
        )
        .unwrap();
        assert_eq!(read_crawler_ua(&mixed_bundle), (None, None));
    }

    #[test]
    fn stale_browser_exact_marker_roundtrips_and_gates_legacy_sources() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "ip": "1.1.1.1",
                "ua": "Mozilla/5.0 Chrome/01.0"
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "ip": "2.2.2.2",
                "ua": "Mozilla/5.0 Chrome/1.0"
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let new_win = summary::write_summary(&[&batch], start).unwrap();

        let legacy_win = {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(new_win.clone()))
                    .unwrap()
                    .build()
                    .unwrap();
            let mut filtered_batches = Vec::new();
            for rb in reader {
                let rb = rb.unwrap();
                let b_col = rb
                    .column_by_name("bundle")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let f_col = rb
                    .column_by_name("field")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let mut cols_vec = rb.columns().to_vec();
                let new_bundles: StringArray = (0..rb.num_rows())
                    .map(|i| {
                        let bundle = b_col.value(i);
                        let field = f_col.value(i);
                        let drop_row = bundle == "dim_totals" && field == "!stale_browser:exact_v1";
                        Some(if drop_row { "legacy_ignored" } else { bundle })
                    })
                    .collect();
                let b_idx = rb.schema().index_of("bundle").unwrap();
                cols_vec[b_idx] = std::sync::Arc::new(new_bundles);
                filtered_batches.push(RecordBatch::try_new(rb.schema(), cols_vec).unwrap());
            }
            let refs: Vec<&RecordBatch> = filtered_batches.iter().collect();
            convert::write_with_metadata(
                summary::schema(),
                &refs,
                vec![KeyValue::new(
                    "flp_summary".into(),
                    summary::SUMMARY_VERSION.to_string(),
                )],
            )
            .unwrap()
        };

        let has_exact = |bytes: &[u8]| {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
                    .unwrap()
                    .build()
                    .unwrap();
            reader.into_iter().any(|rb| {
                let rb = rb.unwrap();
                let b = rb
                    .column_by_name("bundle")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let f = rb
                    .column_by_name("field")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let v = rb
                    .column_by_name("value")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..rb.num_rows()).any(|i| {
                    b.value(i) == "dim_totals"
                        && f.value(i) == "!stale_browser:exact_v1"
                        && v.value(i) == "ins_source"
                })
            })
        };

        let clean = merge(&[new_win.as_slice()], start, Unit::Hour).unwrap();
        assert!(has_exact(&clean));

        let mixed = merge(
            &[new_win.as_slice(), legacy_win.as_slice()],
            start,
            Unit::Hour,
        )
        .unwrap();
        assert!(!has_exact(&mixed));
    }

    #[test]
    fn ins_lat_server_region_folds_and_drops_on_mixed_legacy_v3() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "pop": "ORD",
                "server_region": "US-Central",
                "elapsed": 250_000
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "pop": "ORD",
                "server_region": "US-Central",
                "elapsed": 350_000
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let new_win = summary::write_summary(&[&batch], start).unwrap();

        let legacy_win = {
            let mut filtered_batches = Vec::new();
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&new_win))
                    .unwrap()
                    .build()
                    .unwrap();
            for rb in reader {
                let rb = rb.unwrap();
                let b_col = rb
                    .column_by_name("bundle")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let f_col = rb
                    .column_by_name("field")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let v_col = rb
                    .column_by_name("value")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let mut cols_vec = rb.columns().to_vec();
                let new_bundles: StringArray = (0..rb.num_rows())
                    .map(|i| {
                        let bundle = b_col.value(i);
                        let field = f_col.value(i);
                        let value = v_col.value(i);
                        let drop_row = (bundle == "ins_lat" && field == "server_region")
                            || (bundle == "dim_totals"
                                && field == "server_region"
                                && value == "ins_lat");
                        Some(if drop_row { "legacy_ignored" } else { bundle })
                    })
                    .collect();
                let b_idx = rb.schema().index_of("bundle").unwrap();
                cols_vec[b_idx] = std::sync::Arc::new(new_bundles);
                filtered_batches.push(RecordBatch::try_new(rb.schema(), cols_vec).unwrap());
            }
            let refs: Vec<&RecordBatch> = filtered_batches.iter().collect();
            convert::write_with_metadata(
                summary::schema(),
                &refs,
                vec![KeyValue::new(
                    "flp_summary".into(),
                    summary::SUMMARY_VERSION.to_string(),
                )],
            )
            .unwrap()
        };

        let has_region = |bytes: &[u8], field: &str| {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
                    .unwrap()
                    .build()
                    .unwrap();
            reader.into_iter().any(|rb| {
                let rb = rb.unwrap();
                let b = rb
                    .column_by_name("bundle")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let f = rb
                    .column_by_name("field")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let v = rb
                    .column_by_name("value")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..rb.num_rows()).any(|i| {
                    (b.value(i) == "ins_lat" && f.value(i) == field)
                        || (b.value(i) == "dim_totals"
                            && f.value(i) == field
                            && v.value(i) == "ins_lat")
                })
            })
        };

        let clean = merge(&[new_win.as_slice(), new_win.as_slice()], start, Unit::Hour).unwrap();
        assert!(has_region(&clean, "server_region"));
        assert!(has_region(&clean, "pop"));

        let mixed = merge(
            &[new_win.as_slice(), legacy_win.as_slice()],
            start,
            Unit::Hour,
        )
        .unwrap();
        assert!(!has_region(&mixed, "server_region"));
        assert!(has_region(&mixed, "pop"));
    }

    #[test]
    fn ins_lat_ottfb_and_timeout_split_fold_and_drop_on_mixed_legacy_v3() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "pop": "ORD",
                "elapsed": 250_000,
                "ottfb": 120_000,
                "oconnect_ms": 20
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "pop": "ORD",
                "elapsed": 350_000,
                "ottfb": 200_000,
                "oconnect_ms": 30
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let new_win = summary::write_summary(&[&batch], start).unwrap();

        let legacy_win = {
            let mut filtered_batches = Vec::new();
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&new_win))
                    .unwrap()
                    .build()
                    .unwrap();
            for rb in reader {
                let rb = rb.unwrap();
                let b_col = rb
                    .column_by_name("bundle")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let f_col = rb
                    .column_by_name("field")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let v_col = rb
                    .column_by_name("value")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let mut cols_vec = rb.columns().to_vec();
                let new_bundles: StringArray = (0..rb.num_rows())
                    .map(|i| {
                        let bundle = b_col.value(i);
                        let field = f_col.value(i);
                        let value = v_col.value(i);
                        let drop_row = (bundle == "ins_lat"
                            && matches!(field, "ottfb" | "timeout_split"))
                            || (bundle == "dim_totals"
                                && matches!(field, "ottfb" | "timeout_split")
                                && value == "ins_lat");
                        Some(if drop_row { "legacy_ignored" } else { bundle })
                    })
                    .collect();
                let b_idx = rb.schema().index_of("bundle").unwrap();
                cols_vec[b_idx] = std::sync::Arc::new(new_bundles);
                filtered_batches.push(RecordBatch::try_new(rb.schema(), cols_vec).unwrap());
            }
            let refs: Vec<&RecordBatch> = filtered_batches.iter().collect();
            convert::write_with_metadata(
                summary::schema(),
                &refs,
                vec![KeyValue::new(
                    "flp_summary".into(),
                    summary::SUMMARY_VERSION.to_string(),
                )],
            )
            .unwrap()
        };

        let has_field = |bytes: &[u8], field: &str| {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
                    .unwrap()
                    .build()
                    .unwrap();
            reader.into_iter().any(|rb| {
                let rb = rb.unwrap();
                let b = rb
                    .column_by_name("bundle")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let f = rb
                    .column_by_name("field")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let v = rb
                    .column_by_name("value")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..rb.num_rows()).any(|i| {
                    (b.value(i) == "ins_lat" && f.value(i) == field)
                        || (b.value(i) == "dim_totals"
                            && f.value(i) == field
                            && v.value(i) == "ins_lat")
                })
            })
        };

        let clean = merge(&[new_win.as_slice(), new_win.as_slice()], start, Unit::Hour).unwrap();
        assert!(has_field(&clean, "ottfb"));
        assert!(has_field(&clean, "timeout_split"));
        assert!(has_field(&clean, "pop"));

        let mixed = merge(
            &[new_win.as_slice(), legacy_win.as_slice()],
            start,
            Unit::Hour,
        )
        .unwrap();
        assert!(!has_field(&mixed, "ottfb"));
        assert!(!has_field(&mixed, "timeout_split"));
        assert!(has_field(&mixed, "pop"));
    }

    #[test]
    fn ins_asn_health_folds_and_drops_on_mixed_legacy_v3() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "asn": 15169,
                "p_type": "hosting",
                "ploss": 0.1,
                "rtt_var": 40,
                "retrans": 3
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "asn": 15169,
                "p_type": "hosting",
                "ploss": 0.2,
                "rtt_var": 60,
                "retrans": 1
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let new_win = summary::write_summary(&[&batch], start).unwrap();

        let legacy_win = {
            let mut filtered_batches = Vec::new();
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&new_win))
                    .unwrap()
                    .build()
                    .unwrap();
            for rb in reader {
                let rb = rb.unwrap();
                let b_col = rb
                    .column_by_name("bundle")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let f_col = rb
                    .column_by_name("field")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let v_col = rb
                    .column_by_name("value")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let mut cols_vec = rb.columns().to_vec();
                let new_bundles: StringArray = (0..rb.num_rows())
                    .map(|i| {
                        let bundle = b_col.value(i);
                        let field = f_col.value(i);
                        let value = v_col.value(i);
                        let drop_row = (bundle == "ins_asn" && field == "health")
                            || (bundle == "dim_totals" && field == "health" && value == "ins_asn");
                        Some(if drop_row { "legacy_ignored" } else { bundle })
                    })
                    .collect();
                let b_idx = rb.schema().index_of("bundle").unwrap();
                cols_vec[b_idx] = std::sync::Arc::new(new_bundles);
                filtered_batches.push(RecordBatch::try_new(rb.schema(), cols_vec).unwrap());
            }
            let refs: Vec<&RecordBatch> = filtered_batches.iter().collect();
            convert::write_with_metadata(
                summary::schema(),
                &refs,
                vec![KeyValue::new(
                    "flp_summary".into(),
                    summary::SUMMARY_VERSION.to_string(),
                )],
            )
            .unwrap()
        };

        let has_asn_field = |bytes: &[u8], field: &str| {
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
                    .unwrap()
                    .build()
                    .unwrap();
            reader.into_iter().any(|rb| {
                let rb = rb.unwrap();
                let b = rb
                    .column_by_name("bundle")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let f = rb
                    .column_by_name("field")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let v = rb
                    .column_by_name("value")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..rb.num_rows()).any(|i| {
                    (b.value(i) == "ins_asn" && f.value(i) == field)
                        || (b.value(i) == "dim_totals"
                            && f.value(i) == field
                            && v.value(i) == "ins_asn")
                })
            })
        };

        let clean = merge(&[new_win.as_slice(), new_win.as_slice()], start, Unit::Hour).unwrap();
        assert!(has_asn_field(&clean, "health"));
        assert!(has_asn_field(&clean, "asn"));

        let mixed = merge(
            &[new_win.as_slice(), legacy_win.as_slice()],
            start,
            Unit::Hour,
        )
        .unwrap();
        assert!(!has_asn_field(&mixed, "health"));
        assert!(has_asn_field(&mixed, "asn"));
    }

    #[test]
    fn resumed_partial_defers_before_folding_on_memory_stop() {
        use crate::{
            admin::{FosRequest, FosResponse, Record, Service},
            ingest::catalog::Head,
            setup::SetupStores,
            shell::Runtime,
        };
        use serde_json::{json, Value};
        use std::{
            cell::{Cell, RefCell},
            time::Instant,
        };

        assert_eq!(HEAP_STOP_MIB, 56);

        struct MockRt {
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            fetched: RefCell<Vec<String>>,
            remaining: Cell<u32>,
            heap_mib: Cell<Option<u32>>,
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
                let key = request.key.trim_start_matches('/').to_owned();
                self.fetched.borrow_mut().push(key.clone());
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
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_cdn_get(
                &self,
                _service_id: &str,
                key: &str,
                _cdn_key: &str,
                _max_bytes: usize,
                _timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                let key = key.trim_start_matches('/').to_owned();
                self.fetched.borrow_mut().push(key.clone());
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
            fn heap_mib(&self) -> Option<u32> {
                self.heap_mib.get()
            }
        }

        let svc: Service = serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null
        }))
        .unwrap();

        let w0 = window(0, false);
        let w1 = window(300, false);
        let folder = "processed/summary_bundles/hour=1800000000/";
        let s0 = format!("{folder}summary=w0-n3.parquet");
        let s1 = format!("{folder}summary=w1-n3.parquet");
        let final_key = format!("{folder}hour_bundle=c2-n6.parquet");

        let mut acc = Acc::fresh(Unit::Hour);
        acc.fold_source(w0.clone()).unwrap();
        let mut partial_objs = acc.encode_packed_owned(CDN_READ_LIMIT).unwrap();
        assert_eq!(partial_objs.len(), 1);
        let fp = partial_fp(&Acc::layout(), ["summary=w0-n3.parquet"]);
        let partial_key = format!("{folder}partial=c1-n3-h{fp:016x}.parquet");

        let rt = MockRt {
            objects: RefCell::new(BTreeMap::from([
                (partial_key.clone(), partial_objs.pop().unwrap()),
                (s0.clone(), w0),
                (s1.clone(), w1),
            ])),
            fetched: RefCell::new(Vec::new()),
            remaining: Cell::new(32),
            heap_mib: Cell::new(Some(HEAP_STOP_MIB)),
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
            cdn_key: "cdn",
            reserve: 0,
            windows: "processed/summary/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_003_600,
            present: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
        };
        let job = Job {
            sources: vec![s0, s1.clone()],
            partials: vec![partial_key.clone()],
            final_key: Some(&final_key),
            folder: folder.to_owned(),
            start: 1_800_000_000,
            unit: Unit::Hour,
            coverage: None,
        };

        let step = ctx.build::<Acc>(job, None).unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(ctx.report.stopped, Some("heap"));
        assert_eq!(ctx.report.partials, 0);
        assert_eq!(rt.fetched.borrow().as_slice(), &[partial_key]);
        assert!(!rt.fetched.borrow().contains(&s1));
    }

    #[test]
    fn read_partial_memory_stop_makes_progress_without_livelock() {
        use crate::{
            admin::{FosRequest, FosResponse, Record, Service},
            ingest::catalog::Head,
            setup::SetupStores,
            shell::Runtime,
        };
        use serde_json::{json, Value};
        use std::{
            cell::{Cell, RefCell},
            time::Instant,
        };

        struct MockRt {
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            remaining: Cell<u32>,
            heap_mib: Cell<Option<u32>>,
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
                let key = request.key.trim_start_matches('/').to_owned();
                match request.method {
                    "PUT" => {
                        self.objects.borrow_mut().insert(key, request.body.to_vec());
                        Ok(FosResponse {
                            status: 200,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        })
                    }
                    "POST" => Ok(FosResponse {
                        status: 200,
                        body: b"<DeleteResult/>".to_vec(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                    _ => match self.objects.borrow().get(&key) {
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
                }
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_cdn_get(
                &self,
                _service_id: &str,
                key: &str,
                _cdn_key: &str,
                _max_bytes: usize,
                _timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                let key = key.trim_start_matches('/').to_owned();
                if key.contains("partial=") {
                    self.heap_mib.set(Some(HEAP_STOP_MIB));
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
            fn heap_mib(&self) -> Option<u32> {
                self.heap_mib.get()
            }
        }

        let svc: Service = serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null
        }))
        .unwrap();

        let w0 = window(0, false);
        let w1 = window(300, false);
        let w2 = window(600, false);
        let expected = merge(
            &[w0.as_slice(), w1.as_slice(), w2.as_slice()],
            1_800_000_000,
            Unit::Hour,
        )
        .unwrap();
        let folder = "processed/summary_bundles/hour=1800000000/";
        let s0 = format!("{folder}summary=w0-n3.parquet");
        let s1 = format!("{folder}summary=w1-n3.parquet");
        let s2 = format!("{folder}summary=w2-n3.parquet");
        let final_key = format!("{folder}hour_bundle=c3-n9.parquet");

        let mut acc = Acc::fresh(Unit::Hour);
        acc.fold_source(w0.clone()).unwrap();
        let mut partial_objs = acc.encode_packed_owned(CDN_READ_LIMIT).unwrap();
        assert_eq!(partial_objs.len(), 1);
        let fp = partial_fp(&Acc::layout(), ["summary=w0-n3.parquet"]);
        let partial_key = format!("{folder}partial=c1-n3-h{fp:016x}.parquet");

        let rt = MockRt {
            objects: RefCell::new(BTreeMap::from([
                (partial_key, partial_objs.pop().unwrap()),
                (s0.clone(), w0),
                (s1.clone(), w1),
                (s2.clone(), w2),
            ])),
            remaining: Cell::new(64),
            heap_mib: Cell::new(Some(40)),
        };

        let run_turn = |rt: &MockRt| {
            rt.heap_mib.set(Some(40));
            let store = Store {
                runtime: rt,
                service: &svc,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let mut ctx = Ctx {
                store: &store,
                cdn_key: "cdn",
                reserve: 0,
                windows: "processed/summary/".into(),
                bundles: "processed/summary_bundles/".into(),
                marker: "summary=",
                now: 1_800_003_600,
                present: HashMap::new(),
                report: BundleReport::default(),
                catalog: Head::default(),
                publication: None,
                referenced: None,
                vcpu_seen: 0,
            };
            let partials: Vec<String> = rt
                .objects
                .borrow()
                .keys()
                .filter(|k| k.contains("partial="))
                .cloned()
                .collect();
            let job = Job {
                sources: vec![s0.clone(), s1.clone(), s2.clone()],
                partials,
                final_key: Some(&final_key),
                folder: folder.to_owned(),
                start: 1_800_000_000,
                unit: Unit::Hour,
                coverage: None,
            };
            let step = ctx.build::<Acc>(job, None).unwrap();
            (step, ctx.report)
        };

        // Turn 1: `read_partial` itself pushes heap to `HEAP_STOP_MIB`, yet it folds `s1` and
        // writes a c2 partial instead of livelocking.
        let (step1, rep1) = run_turn(&rt);
        assert!(matches!(step1, Step::Pending));
        assert_eq!(rep1.stopped, Some("heap"));
        assert_eq!(rep1.partials, 1);
        assert!(rt
            .objects
            .borrow()
            .keys()
            .any(|k| k.contains("partial=c2-n6-h")));

        // Turn 2: resumes c2 partial (pushing heap to `HEAP_STOP_MIB`), folds `s2`, and defers
        // final write via c3 partial.
        let (step2, rep2) = run_turn(&rt);
        assert!(matches!(step2, Step::Pending));
        assert_eq!(rep2.stopped, Some("heap"));
        assert_eq!(rep2.partials, 1);
        assert!(rt
            .objects
            .borrow()
            .keys()
            .any(|k| k.contains("partial=c3-n9-h")));

        // Turn 3: resumes c3 partial with no remaining sources to fold and writes `final_key`.
        let (step3, rep3) = run_turn(&rt);
        assert!(matches!(step3, Step::Done));
        assert_eq!(rep3.stopped, None);
        assert_eq!(rt.objects.borrow().get(&final_key), Some(&expected));
    }

    #[test]
    fn summary_bundle_memory_guards_prevent_oom_without_livelock() {
        use crate::{
            admin::{FosRequest, FosResponse, Record, Service},
            ingest::catalog::Head,
            setup::SetupStores,
            shell::Runtime,
        };
        use serde_json::{json, Value};
        use std::{
            cell::{Cell, RefCell},
            time::Instant,
        };

        struct MockRt {
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            remaining: Cell<u32>,
            linear_high_water: Cell<Option<u64>>,
            set_linear_on_put_partial: Cell<Option<u64>>,
            set_linear_on_cdn_get: Cell<Option<u64>>,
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
                let key = request.key.trim_start_matches('/').to_owned();
                match request.method {
                    "PUT" => {
                        if key.contains("partial=") {
                            if let Some(bytes) = self.set_linear_on_put_partial.get() {
                                self.linear_high_water.set(Some(bytes));
                            }
                        }
                        self.objects.borrow_mut().insert(key, request.body.to_vec());
                        Ok(FosResponse {
                            status: 200,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        })
                    }
                    "POST" => Ok(FosResponse {
                        status: 200,
                        body: b"<DeleteResult/>".to_vec(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                    _ => match self.objects.borrow().get(&key) {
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
                }
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_cdn_get(
                &self,
                _service_id: &str,
                key: &str,
                _cdn_key: &str,
                _max_bytes: usize,
                _timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                let key = key.trim_start_matches('/').to_owned();
                if !key.contains("partial=") {
                    if let Some(bytes) = self.set_linear_on_cdn_get.get() {
                        self.linear_high_water.set(Some(bytes));
                    }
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
            fn linear_memory_high_water_bytes(&self) -> Option<u64> {
                self.linear_high_water.get()
            }
        }

        let svc: Service = serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null
        }))
        .unwrap();

        let folder = "processed/summary_bundles/hour=1800000000/";
        fn make_ctx<'a, 'b>(store: &'a Store<'b, MockRt>) -> Ctx<'a, 'b, MockRt> {
            Ctx {
                store,
                cdn_key: "cdn",
                reserve: 0,
                windows: "processed/summary/".into(),
                bundles: "processed/summary_bundles/".into(),
                marker: "summary=",
                now: 1_800_003_600,
                present: HashMap::new(),
                report: BundleReport::default(),
                catalog: Head::default(),
                publication: None,
                referenced: None,
                vcpu_seen: 0,
            }
        }

        // 1. Resumed full partial with prior work in the same execution defers `acc.finish` on
        //    `FINAL_LINEAR_MEMORY_STOP_BYTES`, while a fresh execution without prior work finishes.
        let w0 = window(0, false);
        let w1 = window(300, false);
        let s0 = format!("{folder}summary=w0-n3.parquet");
        let s1 = format!("{folder}summary=w1-n3.parquet");
        let final_key = format!("{folder}hour_bundle=c2-n6.parquet");
        let mut acc = Acc::fresh(Unit::Hour);
        acc.fold_source(w0.clone()).unwrap();
        acc.fold_source(w1.clone()).unwrap();
        let mut partial_objs = acc.encode_packed_owned(CDN_READ_LIMIT).unwrap();
        let fp = partial_fp(
            &Acc::layout(),
            ["summary=w0-n3.parquet", "summary=w1-n3.parquet"],
        );
        let partial_key = format!("{folder}partial=c2-n6-h{fp:016x}.parquet");

        let rt1 = MockRt {
            objects: RefCell::new(BTreeMap::from([
                (partial_key.clone(), partial_objs.pop().unwrap()),
                (s0.clone(), w0.clone()),
                (s1.clone(), w1.clone()),
            ])),
            remaining: Cell::new(32),
            linear_high_water: Cell::new(Some(FINAL_LINEAR_MEMORY_STOP_BYTES)),
            set_linear_on_put_partial: Cell::new(None),
            set_linear_on_cdn_get: Cell::new(None),
        };
        let store1 = Store {
            runtime: &rt1,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx1 = make_ctx(&store1);
        ctx1.report.sources = 1;
        let step = ctx1
            .build::<Acc>(
                Job {
                    sources: vec![s0.clone(), s1.clone()],
                    partials: vec![partial_key.clone()],
                    final_key: Some(&final_key),
                    folder: folder.to_owned(),
                    start: 1_800_000_000,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
            )
            .unwrap();
        assert!(matches!(step, Step::Pending));
        assert_eq!(ctx1.report.stopped, Some("heap"));
        assert!(!rt1.objects.borrow().contains_key(&final_key));

        let mut ctx1_fresh = make_ctx(&store1);
        let step_fresh = ctx1_fresh
            .build::<Acc>(
                Job {
                    sources: vec![s0.clone(), s1.clone()],
                    partials: vec![partial_key],
                    final_key: Some(&final_key),
                    folder: folder.to_owned(),
                    start: 1_800_000_000,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
            )
            .unwrap();
        assert!(matches!(step_fresh, Step::Done));
        assert!(rt1.objects.borrow().contains_key(&final_key));

        // 2. Prior work + `memory_stop()` triggered during folding drops `acc` and defers
        //    without encoding a partial on top of an already-high heap.
        let rt2 = MockRt {
            objects: RefCell::new(BTreeMap::from([(s0.clone(), w0), (s1.clone(), w1)])),
            remaining: Cell::new(32),
            linear_high_water: Cell::new(None),
            set_linear_on_put_partial: Cell::new(None),
            set_linear_on_cdn_get: Cell::new(Some(LINEAR_MEMORY_STOP_BYTES)),
        };
        let store2 = Store {
            runtime: &rt2,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx2 = make_ctx(&store2);
        ctx2.report.bytes_written = 1024;
        let step2 = ctx2
            .build::<Acc>(
                Job {
                    sources: vec![s0, s1],
                    partials: Vec::new(),
                    final_key: Some(&final_key),
                    folder: folder.to_owned(),
                    start: 1_800_000_000,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
            )
            .unwrap();
        assert!(matches!(step2, Step::Pending));
        assert_eq!(ctx2.report.stopped, Some("heap"));
        assert_eq!(ctx2.report.partials, 0);
        assert!(!rt2.objects.borrow().keys().any(|k| k.contains("partial=")));

        // 3. `open_due` re-checks `final_memory_stop()` after `encode_packed_ref` and partial PUT
        //    so it does not call `acc.finish` on top of high linear memory.
        let mut open_sources = Vec::new();
        let mut open_objects = BTreeMap::new();
        for i in 0..OPEN_BUNDLE_MIN {
            let offset = (i as i64) * 60;
            let start = 1_800_000_000 + offset;
            let key = format!("{folder}summary={start}-{}-s{i}-n3.parquet", start + 60);
            open_objects.insert(key.clone(), window(offset, false));
            open_sources.push(key);
        }
        let rt3 = MockRt {
            objects: RefCell::new(open_objects),
            remaining: Cell::new(64),
            linear_high_water: Cell::new(None),
            set_linear_on_put_partial: Cell::new(Some(FINAL_LINEAR_MEMORY_STOP_BYTES)),
            set_linear_on_cdn_get: Cell::new(None),
        };
        let store3 = Store {
            runtime: &rt3,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx3 = make_ctx(&store3);
        let mut state = State::default();
        let step3 = ctx3
            .build::<Acc>(
                Job {
                    sources: open_sources,
                    partials: Vec::new(),
                    final_key: None,
                    folder: folder.to_owned(),
                    start: 1_800_000_000,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state: &mut state,
                    covered: 0,
                    settled: 1_800_003_600,
                }),
            )
            .unwrap();
        assert!(matches!(step3, Step::Pending));
        assert_eq!(ctx3.report.stopped, Some("heap"));
        assert_eq!(ctx3.report.partials, 1);
        assert!(!rt3
            .objects
            .borrow()
            .keys()
            .any(|k| k.contains("open_bundle=")));
    }

    #[test]
    fn open_due_memory_stop_uses_owned_encode_and_prior_work_read_partial_defers_before_decode() {
        use crate::{
            admin::{FosRequest, FosResponse, Record, Service},
            ingest::catalog::Head,
            setup::SetupStores,
            shell::Runtime,
        };
        use serde_json::{json, Value};
        use std::{
            cell::{Cell, RefCell},
            sync::atomic::{AtomicBool, Ordering},
            time::Instant,
        };

        static ENCODE_REF_CALLED: AtomicBool = AtomicBool::new(false);
        static ENCODE_OWNED_CALLED: AtomicBool = AtomicBool::new(false);
        static DECODE_PACKED_CALLED: AtomicBool = AtomicBool::new(false);

        struct TrackFold(Acc);
        impl Fold for TrackFold {
            fn fresh(unit: Unit) -> Self {
                Self(Acc::fresh(unit))
            }
            fn fold_source(&mut self, bytes: Vec<u8>) -> Result<(), String> {
                self.0.fold_source(bytes)
            }
            fn prune_state(&mut self) {
                self.0.prune_state()
            }
            fn encode(&self) -> Result<Vec<u8>, String> {
                self.0.encode()
            }
            fn decode(raw: &[u8], unit: Unit) -> Result<Self, String> {
                Acc::decode(raw, unit).map(Self)
            }
            fn encode_packed_ref(&self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
                ENCODE_REF_CALLED.store(true, Ordering::SeqCst);
                self.0.encode_packed_ref(limit)
            }
            fn encode_packed_owned(self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
                ENCODE_OWNED_CALLED.store(true, Ordering::SeqCst);
                self.0.encode_packed_owned(limit)
            }
            fn decode_packed(objects: Vec<Vec<u8>>, unit: Unit) -> Result<Self, String> {
                DECODE_PACKED_CALLED.store(true, Ordering::SeqCst);
                Acc::decode_packed(objects, unit).map(Self)
            }
            fn finish(self, start: i64, unit: Unit) -> Result<Vec<u8>, String> {
                self.0.finish(start, unit)
            }
            fn layout() -> String {
                Acc::layout()
            }
        }

        struct MockRt {
            objects: RefCell<BTreeMap<String, Vec<u8>>>,
            remaining: Cell<u32>,
            heap_mib: Cell<Option<u32>>,
            trigger_heap_on_source_n: Cell<Option<usize>>,
            source_gets: Cell<usize>,
            trigger_heap_on_partial_get: Cell<bool>,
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
                let key = request.key.trim_start_matches('/').to_owned();
                match request.method {
                    "PUT" => {
                        self.objects.borrow_mut().insert(key, request.body.to_vec());
                        Ok(FosResponse {
                            status: 200,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        })
                    }
                    "POST" => Ok(FosResponse {
                        status: 200,
                        body: b"<DeleteResult/>".to_vec(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                    _ => match self.objects.borrow().get(&key) {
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
                }
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_cdn_get(
                &self,
                _service_id: &str,
                key: &str,
                _cdn_key: &str,
                _max_bytes: usize,
                _timeout: std::time::Duration,
            ) -> Result<FosResponse, String> {
                let rem = self.remaining.get();
                if rem == 0 {
                    return Err("backend_budget_exhausted".into());
                }
                self.remaining.set(rem - 1);
                let key = key.trim_start_matches('/').to_owned();
                if key.contains("partial=") {
                    if self.trigger_heap_on_partial_get.get() {
                        self.heap_mib.set(Some(HEAP_STOP_MIB));
                    }
                } else {
                    let n = self.source_gets.get() + 1;
                    self.source_gets.set(n);
                    if self.trigger_heap_on_source_n.get() == Some(n) {
                        self.heap_mib.set(Some(HEAP_STOP_MIB));
                    }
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
            fn heap_mib(&self) -> Option<u32> {
                self.heap_mib.get()
            }
        }

        let svc: Service = serde_json::from_value(json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null
        }))
        .unwrap();

        let folder = "processed/summary_bundles/hour=1800000000/";
        let mut open_sources = Vec::new();
        let mut open_objects = BTreeMap::new();
        for i in 0..OPEN_BUNDLE_MIN {
            let offset = (i as i64) * 60;
            let start = 1_800_000_000 + offset;
            let key = format!("{folder}summary={start}-{}-s{i}-n3.parquet", start + 60);
            open_objects.insert(key.clone(), window(offset, false));
            open_sources.push(key);
        }

        // 1. `!prior_work` + `open_due` + `memory_stop()` on the last fold forces `keep_for_open = false`
        //    so `encode_packed_owned` runs instead of holding `acc` live via `encode_packed_ref`.
        ENCODE_REF_CALLED.store(false, Ordering::SeqCst);
        ENCODE_OWNED_CALLED.store(false, Ordering::SeqCst);
        DECODE_PACKED_CALLED.store(false, Ordering::SeqCst);
        let rt1 = MockRt {
            objects: RefCell::new(open_objects.clone()),
            remaining: Cell::new(64),
            heap_mib: Cell::new(Some(40)),
            trigger_heap_on_source_n: Cell::new(Some(OPEN_BUNDLE_MIN)),
            source_gets: Cell::new(0),
            trigger_heap_on_partial_get: Cell::new(false),
        };
        let store1 = Store {
            runtime: &rt1,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx1 = Ctx {
            store: &store1,
            cdn_key: "cdn",
            reserve: 0,
            windows: "processed/summary/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_003_600,
            present: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
        };
        let mut state = State::default();
        let step1 = ctx1
            .build::<TrackFold>(
                Job {
                    sources: open_sources.clone(),
                    partials: Vec::new(),
                    final_key: None,
                    folder: folder.to_owned(),
                    start: 1_800_000_000,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state: &mut state,
                    covered: 0,
                    settled: 1_800_003_600,
                }),
            )
            .unwrap();
        assert!(matches!(step1, Step::Pending));
        assert_eq!(ctx1.report.stopped, Some("heap"));
        assert_eq!(ctx1.report.partials, 1);
        assert!(ENCODE_OWNED_CALLED.load(Ordering::SeqCst));
        assert!(!ENCODE_REF_CALLED.load(Ordering::SeqCst));
        assert!(!rt1
            .objects
            .borrow()
            .keys()
            .any(|k| k.contains("open_bundle=")));

        // 2. `prior_work` + `memory_stop()` triggered during `read_partial` defers before
        //    `A::decode_packed` so the partial is not decoded on top of high memory.
        DECODE_PACKED_CALLED.store(false, Ordering::SeqCst);
        let partial_key = rt1
            .objects
            .borrow()
            .keys()
            .find(|k| k.contains("partial="))
            .cloned()
            .unwrap();
        let rt2 = MockRt {
            objects: RefCell::new(rt1.objects.borrow().clone()),
            remaining: Cell::new(64),
            heap_mib: Cell::new(Some(40)),
            trigger_heap_on_source_n: Cell::new(None),
            source_gets: Cell::new(0),
            trigger_heap_on_partial_get: Cell::new(true),
        };
        let store2 = Store {
            runtime: &rt2,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx2 = Ctx {
            store: &store2,
            cdn_key: "cdn",
            reserve: 0,
            windows: "processed/summary/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_003_600,
            present: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
        };
        ctx2.report.sources = 1;
        let step2 = ctx2
            .build::<TrackFold>(
                Job {
                    sources: open_sources.clone(),
                    partials: vec![partial_key.clone()],
                    final_key: None,
                    folder: folder.to_owned(),
                    start: 1_800_000_000,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
            )
            .unwrap();
        assert!(matches!(step2, Step::Pending));
        assert_eq!(ctx2.report.stopped, Some("heap"));
        assert!(!DECODE_PACKED_CALLED.load(Ordering::SeqCst));

        // 3. `inventory_blocks > 0` counts as `prior_work` so multi-block catalog inventory walks
        //    also defer on `memory_stop()` before decoding a partial on top of high memory.
        DECODE_PACKED_CALLED.store(false, Ordering::SeqCst);
        let rt3 = MockRt {
            objects: RefCell::new(rt1.objects.borrow().clone()),
            remaining: Cell::new(64),
            heap_mib: Cell::new(Some(40)),
            trigger_heap_on_source_n: Cell::new(None),
            source_gets: Cell::new(0),
            trigger_heap_on_partial_get: Cell::new(true),
        };
        let store3 = Store {
            runtime: &rt3,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx3 = Ctx {
            store: &store3,
            cdn_key: "cdn",
            reserve: 0,
            windows: "processed/summary/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_003_600,
            present: HashMap::new(),
            report: BundleReport {
                inventory_blocks: 1,
                ..BundleReport::default()
            },
            catalog: Head::default(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
        };
        let step3 = ctx3
            .build::<TrackFold>(
                Job {
                    sources: open_sources,
                    partials: vec![partial_key],
                    final_key: None,
                    folder: folder.to_owned(),
                    start: 1_800_000_000,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
            )
            .unwrap();
        assert!(matches!(step3, Step::Pending));
        assert_eq!(ctx3.report.stopped, Some("heap"));
        assert!(!DECODE_PACKED_CALLED.load(Ordering::SeqCst));
    }

    #[test]
    fn acc_fold_projects_non_null_columns_per_row_group_with_exact_parity() {
        let start = 1_800_000_000i64;
        let mut src = Acc::new(Unit::Hour);
        src.fold(rich_window(0), 1).unwrap();
        src.prune();
        let hour_bundle = src.write(start, Some(Unit::Hour), "hour").unwrap();

        let meta =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&hour_bundle))
                .unwrap()
                .metadata()
                .clone();
        assert!(meta.num_row_groups() > 1, "expected multiple row groups");
        let saw_all_null_col = (0..meta.num_row_groups()).any(|rg| {
            let rg_meta = meta.row_group(rg);
            let rows = rg_meta.num_rows();
            rows > 0
                && (0..rg_meta.num_columns()).any(|col| {
                    rg_meta
                        .column(col)
                        .statistics()
                        .and_then(|s| s.null_count_opt())
                        .is_some_and(|nc| (nc as i64) >= rows)
                })
        });
        assert!(
            saw_all_null_col,
            "expected sparse row groups with all-null columns"
        );

        let mut projected = Acc::new(Unit::Day);
        projected.fold(hour_bundle.clone(), 1).unwrap();

        // Compare against unprojected read across all columns of the same file.
        let unprojected_builder =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&hour_bundle))
                .unwrap();
        let reader = unprojected_builder.with_batch_size(1024).build().unwrap();
        let mut unprojected = Acc::new(Unit::Day);
        let mut seen = BTreeSet::new();
        let mut seen_field_ips = BTreeMap::new();
        let mut seen_groups = BTreeSet::new();
        let mut seen_pivots = BTreeSet::new();
        let mut saw_overview = false;
        let mut empty_overview = true;
        for batch in reader {
            let batch = batch.unwrap();
            let cols = Cols::new(&batch);
            for i in 0..batch.num_rows() {
                let Some(bundle) = cols.s(C::Bundle, i) else {
                    continue;
                };
                match bundle {
                    "overview" => {
                        saw_overview = true;
                        empty_overview &= cols.i(C::Requests, i) == Some(0);
                    }
                    "field_totals" => {
                        seen.insert(cols.s(C::FieldName, i).unwrap_or_default().to_owned());
                    }
                    "field_ip_totals" => {
                        let f = cols.s(C::FieldName, i).unwrap_or_default();
                        let complete = matches!(
                            cols.0[C::Truncated as usize],
                            TypedCol::Bool(a) if a.is_valid(i) && !a.value(i)
                        );
                        seen_field_ips
                            .entry(f.to_owned())
                            .and_modify(|held| *held &= complete)
                            .or_insert(complete);
                    }
                    "pivot_totals" => {
                        if let Some(p) = cols.s(C::Pivot, i) {
                            seen_pivots.insert(p.to_owned());
                        }
                    }
                    "dim_totals" => {
                        let g = cols.s(C::Value, i).unwrap_or_default();
                        if let Some(g) =
                            group_index(g).filter(|&idx| unprojected.holds(&GROUPS[idx]))
                        {
                            seen_groups.insert((
                                g,
                                cols.s(C::FieldName, i).unwrap_or_default().to_owned(),
                            ));
                        }
                    }
                    _ => {}
                }
                unprojected.fold_row(&cols, i, bundle);
            }
        }
        for field in seen {
            unprojected.fields.entry(field).or_default().sources += 1;
        }
        for (field, complete) in seen_field_ips {
            let entry = unprojected.field_ip_sources.entry(field).or_insert(0);
            if complete {
                *entry += 1;
            }
        }
        for (g, field) in seen_groups {
            unprojected.group_acc(g, &field).sources += 1;
        }
        for pivot in seen_pivots {
            unprojected.pivots.entry(pivot).or_default().sources += 1;
        }
        unprojected.sources += 1;
        if saw_overview && empty_overview {
            unprojected.empty_sources += 1;
        }

        assert_eq!(projected.sources, unprojected.sources);
        assert_eq!(projected.empty_sources, unprojected.empty_sources);
        assert_eq!(projected.fields.len(), unprojected.fields.len());
        assert_eq!(
            projected.write(start, Some(Unit::Day), "day").unwrap(),
            unprojected.write(start, Some(Unit::Day), "day").unwrap(),
        );
    }

    #[test]
    fn day_partial_keeps_nontimed_histograms_packed_and_matches_direct_day_bundle() {
        let base = 1_800_000_000;
        let h0 = merge(&[&rich_window(base)], base, Unit::Hour).unwrap();
        let h1 = merge(&[&rich_window(base + HOUR_S)], base + HOUR_S, Unit::Hour).unwrap();

        let mut day = Acc::new(Unit::Day);
        day.fold(h0.clone(), 1).unwrap();
        day.prune();
        let packed = day.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();

        let mut resumed = Acc::decode_packed_partial(packed, Unit::Day).unwrap();
        let dims_idx = group_index("dims").unwrap();
        assert!(resumed.groups[dims_idx]
            .values()
            .flat_map(|g| g.values.values())
            .flat_map(|rows| rows.values())
            .flatten()
            .any(|cell| matches!(cell, Cell::PackedHist(_))));

        resumed.fold(h1.clone(), 1).unwrap();
        resumed.prune();
        assert!(resumed.groups[dims_idx]
            .values()
            .flat_map(|g| g.values.values())
            .flat_map(|rows| rows.values())
            .flatten()
            .any(|cell| matches!(cell, Cell::PackedHist(_))));

        let day_start = base - base.rem_euclid(DAY_S);
        assert_eq!(
            resumed.write(day_start, Some(Unit::Day), "day").unwrap(),
            merge(&[&h0, &h1], day_start, Unit::Day).unwrap()
        );
    }

    #[test]
    fn url_metrics_reads_packed_and_unpacked_histograms_identically() {
        let mut ttfb = Hist::default();
        ttfb.add(7_500_000);
        let mut elapsed = Hist::default();
        elapsed.add(10_111_570);
        let ttfb_bytes = ttfb.to_bytes().unwrap().into_boxed_slice();
        let elapsed_bytes = elapsed.to_bytes().unwrap().into_boxed_slice();

        let unpacked = BTreeMap::from([(
            0,
            vec![
                Cell::I(12),
                Cell::I(12),
                Cell::F(240_000.0),
                Cell::I(12),
                Cell::H(Box::new(ttfb)),
                Cell::H(Box::new(elapsed)),
            ],
        )]);
        let packed = BTreeMap::from([(
            0,
            vec![
                Cell::I(12),
                Cell::I(12),
                Cell::F(240_000.0),
                Cell::I(12),
                Cell::PackedHist(ttfb_bytes),
                Cell::PackedHist(elapsed_bytes),
            ],
        )]);
        assert_eq!(
            GroupAcc::url_metrics(&packed),
            GroupAcc::url_metrics(&unpacked)
        );
        assert_eq!(
            GroupAcc::url_metrics(&packed),
            (12, 10_111_570, 20_000, 7_500_000)
        );
    }

    #[test]
    fn chunked_sink_caps_chunk_len_and_capacity_at_limit() {
        use std::io::Write;
        let limit = 4096;
        let mut sink = ChunkedSink::new(limit).unwrap();
        let payload = vec![0x5a_u8; limit * 3 + 123];
        sink.write_all(&payload).unwrap();
        let objects = sink.finish(payload.len()).unwrap();
        assert_eq!(objects.len(), 4);
        for (idx, chunk) in objects.iter().enumerate() {
            assert!(chunk.len() <= limit, "chunk {idx} len {}", chunk.len());
            assert!(
                chunk.capacity() <= limit,
                "chunk {idx} capacity {}",
                chunk.capacity()
            );
        }
        assert_eq!(objects[0].len(), limit);
        assert_eq!(objects[1].len(), limit);
        assert_eq!(objects[2].len(), limit);
        assert_eq!(objects[3].len(), 123 + PACKED_HEAD);
    }
}
