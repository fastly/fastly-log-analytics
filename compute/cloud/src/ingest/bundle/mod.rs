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
//!   covers the fold's state layout ([`keys::partial_fp`]), so one from another layout is never
//!   resumed; it goes with the other stale partials at the next write. One whose bytes do not
//!   decode is deleted at once; one that cannot be read is reported and skipped.
//! - tree nodes, for a closed request hour of [`keys::SUB_BUNDLE_MIN`] windows or more:
//!   `partial=sub-L{level}-s{first}-c{n}-n{rows}-h{fp}.parquet` in the hour's window folder. Each
//!   is such a partial over a run of `n` windows. Level 0 folds windows, a level above merges the
//!   nodes of the one below, and the last merge writes the hour bundle and deletes the nodes.
//! - hour boundary, for a closed request hour with shield traffic: `partial=edges/last.bin` in the
//!   hour's window folder ([`keys::hour_end_key`]), the edge requests of its last minute. The next
//!   hour pairs its first shield requests with them.
//!
//! A day's hour and day bundles share one folder, so one LIST resolves a closed day and one
//! retention dataset covers both.
//!
//! `c` counts the sources, `n` sums their `-n` rows, and `fp` is [`fingerprint`] over the sorted
//! source file names, so a name says exactly which sources it covers and the same sources always
//! give the same key. They give the same bytes too, except that `shield_routes` also depends on the
//! previous hour's boundary. Hour sources are window summaries; day sources are hour bundles.
//!
//! Merge: sums add, min/max keep min/max, HLL sketches max-merge, `sessions` merge by
//! `(ip, ja4)`, `time_series` sums per minute and `overview` keeps one row per hour. Sources fold
//! one at a time in name order and the state is cut after each fold to `summary::TOP_K` values per
//! field (sketches for the top `summary::IP_TOP_K`, only for `summary::IP_SKETCH_FIELDS`; older
//! sources' other sketches are dropped), `SESSION_K` sessions and `DIM_K` values per
//! dim, so a build resumed from a partial gives the same bytes as one that never stopped. A tree
//! node keeps the same candidates and cuts them at each merge. Past those limits its counts can
//! differ from one long fold's, and lose less: a value is cut a few times, not once per window.
//! The bundle keeps the top [`HOUR_TOP_K`]/[`DAY_TOP_K`] values per field by `(count desc, value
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
//! `series5` cities). `shield_routes` pairs each shield request with its edge request across windows
//! ([`shield_join`]) and carries its proof only when every one of them paired. `dim_totals.truncated` marks a group field that
//! lost values, whose counts are then lower bounds. Groups added after version 3 shipped
//! (including /security, /fastly-value, /insights, /shielding, `asset_urls`, and
//! `filtered_rollups`) are written only when every source
//! carried their `dim_totals` presence mark, so a bundle over older windows lacks them and readers
//! fall back to raw, as with `_ref_stem`. `sample` keeps the
//! `summary::SAMPLE_K` rows with the smallest `sample_key`. A source of another summary version
//! makes the bundle `mixed`, which readers treat as unknown.

mod driver;
mod keys;
mod merge;
mod partial_io;
mod range_read;
mod shield_join;
#[cfg(test)]
mod tests;

pub(super) use driver::handle_authorized_worker;
pub use driver::{
    bundle_datasets, bundle_datasets_with_checks, bundle_datasets_with_pass_cache,
    cmcd_summary_bundle, rum_summary_bundle, state_health, summary_bundle, BundleHealth,
    BundleReport, DatasetReports, OpenCheck, PassCache, WorkerBundleReport, WorkerDatasetReports,
};
pub use keys::QUARTER_S;
pub use keys::{
    bundle_list_surrogate, bundle_prefix, current_hours, day_bundle_key, day_dir, day_view,
    fingerprint, hour_bundle_key, hour_view, hour_view_marked, open_bundle_key, open_view_marked,
    parse_name, partial_fingerprint, quarter_bundle_key, sub_views_marked, BundleName, HourView,
    NameKind, SubView, Unit, BUNDLE_HEALTH_GRACE_S, CLOSE_SLACK_S, CMCD_STATE_KEY, DAY_TOP_K,
    DAY_URL_K, DAY_VCPU_STOP_MS, DAY_WRITE_VCPU_STOP_MS, FINAL_LINEAR_MEMORY_STOP_BYTES,
    HEAL_INTERVAL_S, HOUR_TOP_K, LINEAR_MEMORY_STOP_BYTES, LOOKBACK_DAYS, MAX_SOURCES,
    RETIRE_GRACE_S, REVISIT_INTERVAL_S, REVISIT_S, RUM_STATE_KEY, SERIES_ASN_TOP_K,
    SERIES_CITY_TOP_K, STAGE_CALL_RESERVE, STATE_KEY, VCPU_STOP_MS, WORKER_CALL_RESERVE,
    WRITE_VCPU_STOP_MS,
};
pub use merge::merge;
pub(super) use merge::SHIELD_ROUTE_PROOF;
pub(super) use shield_join::MAX_HELD_LEGS;
