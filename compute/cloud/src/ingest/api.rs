use super::{
    day_dir, day_start, parse_processed, processed_prefix, raw_key_minute, raw_prefix, rfc3339,
    scope,
    storage::{Object, Store, CDN_READ_LIMIT},
};
use crate::{
    admin::Service,
    shell::{cache_ops_remaining, Runtime},
    telemetry::{self, write_log, LogBuffer, LogKind, WritableLogKind},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

pub const FILES_PAGE: usize = 500;
pub const MAX_RANGE_S: i64 = 62 * 24 * 3600;
const MAX_LIST_CALLS: u32 = 20;
/// The S3 object-key maximum; a 32-source request compact name is about 700 bytes.
pub const MAX_KEY_BYTES: usize = 1024;
/// Cursor `view` of an ops listing that walks the kind's folder across days.
const SPAN_VIEW: &str = "span";

pub type Failure = (u16, &'static str);
pub type Api = Result<Value, Failure>;

#[derive(Serialize, Deserialize)]
struct Cursor {
    from: i64,
    to: i64,
    day: usize,
    token: Option<String>,
    #[serde(default = "default_dataset")]
    dataset: String,
    /// `summary` for `view=summary` pages, whose `token` is a LIST `start-after` key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    view: Option<String>,
    /// LIST `start-after` key an hour-listed dataset (`hour_files`) resumes from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after: Option<String>,
    /// The table folder (one of `RUM_TABLES`) a `rum` listing is reading.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    table: Option<String>,
}

/// RUM writes one folder per table under `processed/rum/`; a `rum` listing reads them in order.
const RUM_TABLES: [&str; 2] = [super::rum::ERRORS, super::rum::VITALS];

fn default_dataset() -> String {
    "request".into()
}

/// Folder holding one dataset's Parquet files: `request`, `cmcd_summary`, `rum` or `ops:{kind}`.
pub fn dataset_root(service: &Service, dataset: &str) -> Option<String> {
    let scope = scope(service);
    match dataset {
        "request" => Some(processed_prefix(service)),
        "cmcd_summary" => Some(format!("{}cmcd_summary/", processed_prefix(service))),
        "session_segments" => Some(super::session_segments::prefix(&scope)),
        "rum" => Some(format!("{scope}processed/rum/")),
        _ => {
            let name = dataset.strip_prefix("ops:")?;
            let name = if name == telemetry::billing_rollup::DATASET
                || name == telemetry::fos_billing_rollup::DATASET
            {
                name
            } else {
                LogKind::parse(name)?.as_str()
            };
            Some(format!("{scope}processed/ops/{name}/"))
        }
    }
}

pub fn is_ops_key(service: &Service, key: &str) -> bool {
    key.starts_with(&format!("{}processed/ops/", scope(service)))
}

/// A browser URL under `/fos/pq/` may have a real `pq/` scope or a legacy alias.
/// Resolve it identically for the role check and the upstream file request.
pub(crate) fn file_key(service: &Service, query: &str) -> Option<String> {
    let mut key = crate::http::query_value(query, "key")?;
    if key.starts_with("pq/")
        && crate::http::query_value(query, "pq_alias").as_deref() == Some("1")
        && !key.starts_with(&format!("{}processed/", scope(service)))
    {
        key.drain(..3);
    }
    Some(key)
}

#[derive(Serialize, Deserialize)]
struct TokenCursor {
    kind: String,
    prefix: String,
    token: String,
}

pub struct Access<'a, R: Runtime> {
    pub store: Store<'a, R>,
}

pub fn open<'a, R: Runtime>(
    runtime: &'a R,
    service: &'a Service,
    started: Instant,
) -> Result<Store<'a, R>, Failure> {
    let (access_key, secret_key) =
        crate::admin::fos_credentials(runtime, service).ok_or_else(|| {
            let lookup = runtime
                .secret(&service.fos_access_key_ref)
                .and_then(|_| runtime.secret(&service.fos_secret_key_ref));
            match lookup {
                Err(reason) if reason == "secret_read_budget_exhausted" => {
                    (503, "Secret read budget exhausted")
                }
                Err(_) => (503, "Secret lookup failed"),
                Ok(_) => (503, "Object storage credentials are not available"),
            }
        })?;
    Ok(Store {
        runtime,
        service,
        access_key,
        secret_key,
        started,
        vcpu_start: 0,
    })
}

fn parse_instant(value: &str) -> Option<i64> {
    let value = value.trim();
    if let Ok(parsed) =
        time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
    {
        return Some(parsed.unix_timestamp());
    }
    let date = time::Date::parse(
        value,
        &time::format_description::parse_borrowed::<2>("[year]-[month]-[day]").ok()?,
    )
    .ok()?;
    Some(date.midnight().assume_utc().unix_timestamp())
}

fn fractional(value: &str) -> i64 {
    i64::from(
        time::OffsetDateTime::parse(value.trim(), &time::format_description::well_known::Rfc3339)
            .is_ok_and(|at| at.nanosecond() != 0),
    )
}

fn encode_cursor(secret: &[u8], cursor: &Cursor) -> Result<String, Failure> {
    compute_common::crypto::seal_json(secret, cursor).map_err(|_| (500, "Cursor"))
}

fn decode_cursor(secret: &[u8], value: &str) -> Result<Cursor, Failure> {
    compute_common::crypto::unseal_json(secret, value).map_err(|_| (400, "Invalid cursor"))
}

fn failure(error: String) -> Failure {
    match error.as_str() {
        "backend_budget_exhausted" => (503, "Backend call budget exhausted; retry"),
        _ => (502, "Object storage request failed"),
    }
}

fn rum_publication(
    store: &Store<'_, impl Runtime>,
    dataset: &str,
) -> Result<Option<super::RumPublication>, Failure> {
    if dataset != super::rum::STREAM {
        return Ok(None);
    }
    super::RumPublication::read(store)
        .map(Some)
        .map_err(|error| match error.as_str() {
            "backend_budget_exhausted" => failure(error),
            "secret_read_budget_exhausted" => (503, "Secret read budget exhausted"),
            _ => (503, "RUM publication unavailable; retry"),
        })
}

fn verify_rum_publication(
    store: &Store<'_, impl Runtime>,
    before: Option<super::RumPublication>,
) -> Result<(), Failure> {
    // A failed plan may have been replaced during LIST, leaving neither endpoint's
    // active token sufficient to filter the captured page. Watermark-only ticks
    // (empty sweeps, passed-key advances, raw-scan pagination) bump
    // watermark_generation without changing committed RUM outputs.
    if let Some(before) = before {
        let after = rum_publication(store, super::rum::STREAM)?;
        let same = after.as_ref().is_some_and(|after| {
            before.plan_generation == after.plan_generation
                && before.plan_id == after.plan_id
                && before.committed == after.committed
                && before.manifest_gen == after.manifest_gen
        });
        if !same {
            return Err((503, "RUM publication changed; retry"));
        }
    }
    Ok(())
}

/// Datasets whose closed days `log_compact` merges into day-level `compact=` files.
fn compacted(dataset: &str) -> bool {
    dataset.starts_with("ops:")
}

/// Day folders whose compacts may sit on an earlier page than `objects`. A page starting inside a
/// day folder (`resumed`) may have passed that day's compacts, which sort before its `hour=`
/// folders; a day that starts later on the page is listed from its beginning.
fn days_to_relist(objects: &[Object], resumed: bool) -> Vec<String> {
    let Some(first) = objects.first().filter(|_| resumed) else {
        return Vec::new();
    };
    let prefix = telemetry::compact::day_compact_prefix(&first.key);
    let first_day_has_window = objects.iter().any(|o| {
        telemetry::compact::day_compact_prefix(&o.key) == prefix
            && parse_processed(&o.key).is_some()
    });
    if first_day_has_window {
        vec![prefix]
    } else {
        Vec::new()
    }
}

/// Keys of `objects` a reader returns: valid compacts and windows no valid compact covers.
/// Each `relist` prefix costs one LIST of that day's compacts.
fn visible_keys<R: Runtime>(
    store: &Store<'_, R>,
    objects: &[Object],
    relist: &[String],
    uncommitted: Option<&str>,
) -> Result<std::collections::BTreeSet<String>, Failure> {
    let mut context = Vec::new();
    for prefix in relist {
        let page = store
            .list(prefix, None, None, 1000, None)
            .map_err(failure)?;
        context.extend(page.objects.into_iter().map(|o| o.key));
    }
    let listed: Vec<String> = objects
        .iter()
        .filter(|o| !super::uncommitted_rum_output(&o.key, uncommitted))
        .map(|o| o.key.clone())
        .collect();
    Ok(telemetry::compact::visible(&listed, &context))
}

/// End of the rows a compact can hold: ops windows only hold rows of the hour they are filed
/// under, so the last source window ends with the hour that `b` starts in.
fn compact_end(b_seconds: i64) -> i64 {
    b_seconds.div_euclid(3600) * 3600 + 3600
}

/// `GET /api/files?from&to&cursor`: one page of window files overlapping `[from, to)`.
pub fn files<R: Runtime>(runtime: &R, service: &Service, query: &str, started: Instant) -> Api {
    files_with_stats(runtime, service, query, started).0
}

pub fn files_with_stats<R: Runtime>(
    runtime: &R,
    service: &Service,
    query: &str,
    started: Instant,
) -> (Api, Option<super::catalog::discovery::WalkStats>) {
    let mut walk_stats = None;
    let result = files_inner(runtime, service, query, started, &mut walk_stats);
    (result, walk_stats)
}

fn files_inner<R: Runtime>(
    runtime: &R,
    service: &Service,
    query: &str,
    started: Instant,
    walk_stats: &mut Option<super::catalog::discovery::WalkStats>,
) -> Api {
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("api:files");
    }
    let params: Vec<(String, String)> = url::form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect();
    let param = |name: &str| {
        params
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
            .filter(|v| !v.is_empty())
    };
    let from = param("from")
        .and_then(parse_instant)
        .ok_or((400, "from must be an ISO 8601 time"))?;
    let to = param("to")
        .and_then(parse_instant)
        .ok_or((400, "to must be an ISO 8601 time"))?;
    if to <= from || to - from > MAX_RANGE_S {
        return Err((400, "to must be after from and within 62 days"));
    }
    let summary_bounds = (from + fractional(param("from").unwrap_or_default()), to);
    let to = to + fractional(param("to").unwrap_or_default());
    let secret = runtime
        .secret("session_key")
        .ok()
        .flatten()
        .filter(|s| !s.is_empty())
        .ok_or((503, "Signing key unavailable"))?;
    let dataset = param("dataset").unwrap_or("request");
    let root = dataset_root(service, dataset).ok_or((400, "Unknown dataset"))?;
    if dataset == "session_segments" {
        return session_segments_files(
            runtime,
            service,
            (from, to),
            &secret,
            param("cursor"),
            started,
        );
    }
    if dataset == "request" {
        let summary = match param("view") {
            None | Some("raw") => false,
            Some("summary") => true,
            _ => return Err((400, "view must be raw or summary")),
        };
        let since = param("since_generation")
            .map(|value| {
                value
                    .parse::<u64>()
                    .ok()
                    .filter(|n| *n <= 9_007_199_254_740_991)
                    .ok_or((400, "since_generation must be a nonnegative safe integer"))
            })
            .transpose()?;
        if since.is_some() && summary {
            return Err((400, "Delta discovery requires raw view"));
        }
        let marker = if since.is_some() {
            "catalog_delta"
        } else if summary {
            "catalog_summary"
        } else {
            "catalog_raw"
        };
        let cursor = param("cursor")
            .map(|value| decode_cursor(secret.as_bytes(), value))
            .transpose()?;
        if cursor.as_ref().is_some_and(|cursor| {
            cursor.from != from
                || cursor.to != to
                || cursor.dataset != dataset
                || cursor.view.as_deref() != Some(marker)
        }) {
            return Err((400, "Invalid cursor"));
        }
        let store = open(runtime, service, started)?;
        if let Some(base) = since {
            let previous_from = param("previous_from")
                .and_then(parse_instant)
                .ok_or((400, "previous_from must be an ISO 8601 time"))?;
            let previous_to = param("previous_to")
                .and_then(parse_instant)
                .ok_or((400, "previous_to must be an ISO 8601 time"))?;
            if previous_to <= previous_from || previous_to - previous_from > MAX_RANGE_S {
                return Err((400, "previous range must be ordered and within 62 days"));
            }
            let previous_summary_bounds = (
                previous_from + fractional(param("previous_from").unwrap_or_default()),
                previous_to,
            );
            let previous_to = previous_to + fractional(param("previous_to").unwrap_or_default());
            let mut page = super::catalog::delta::page_ephemeral(
                &store,
                from,
                to,
                previous_from,
                previous_to,
                base,
                param("summaries") == Some("1"),
                summary_bounds,
                previous_summary_bounds,
                cursor.as_ref().and_then(|c| c.token.as_deref()),
            )
            .map_err(|error| match error.as_str() {
                "catalog_resync_required" | "catalog_cursor_expired" => {
                    (409, "catalog_resync_required")
                }
                "catalog_cursor_invalid" => (400, "Invalid cursor"),
                "catalog_head_behind" => (503, "catalog_head_behind"),
                _ => {
                    runtime.admin_event(json!({"event":"catalog.delta_error","error":error}));
                    (503, "Catalog discovery unavailable; retry")
                }
            })?;
            if let Some(token) = page["next_cursor"].as_str() {
                page["next_cursor"] = encode_cursor(
                    secret.as_bytes(),
                    &Cursor {
                        from,
                        to,
                        day: 0,
                        token: Some(token.to_owned()),
                        dataset: dataset.to_owned(),
                        view: Some(marker.to_owned()),
                        after: None,
                        table: None,
                    },
                )?
                .into();
            }
            return Ok(page);
        }
        let cursor_token = cursor.as_ref().and_then(|cursor| cursor.token.as_deref());
        let discovery_error = |error: String| match error.as_str() {
            "catalog_cursor_expired" => (409, "Catalog snapshot expired; restart discovery"),
            "catalog_cursor_invalid" => (400, "Invalid cursor"),
            _ => {
                runtime.admin_event(json!({"event":"catalog.discovery_error","error":error}));
                (503, "Catalog discovery unavailable; retry")
            }
        };
        let seal = |token: String| {
            encode_cursor(
                secret.as_bytes(),
                &Cursor {
                    from,
                    to,
                    day: 0,
                    token: Some(token),
                    dataset: dataset.to_owned(),
                    view: Some(marker.to_owned()),
                    after: None,
                    table: None,
                },
            )
        };
        let approximate = if summary {
            summary_semantics()
        } else {
            Value::Null
        };
        let page = if cursor_token.is_none() && param("fork") == Some("1") {
            match super::catalog::discovery::forked_page_ephemeral(
                &store,
                from,
                to,
                summary,
                param("summaries") == Some("1"),
                summary_bounds,
            )
            .map_err(discovery_error)?
            {
                super::catalog::discovery::Start::Page(page) => page,
                super::catalog::discovery::Start::Forks { tokens, generation } => {
                    let forks = tokens
                        .into_iter()
                        .map(seal)
                        .collect::<Result<Vec<_>, _>>()?;
                    *walk_stats = Some(super::catalog::discovery::WalkStats {
                        forks: forks.len() as u32,
                        ..Default::default()
                    });
                    // Incomplete without a cursor, so a client that ignores forks fails closed.
                    return Ok(json!({
                        "files":[], "summary_files":[], "next_cursor":null, "complete":false,
                        "forks":forks, "catalog_generation":generation, "approximate":approximate,
                    }));
                }
            }
        } else {
            super::catalog::discovery::pinned_page_precise_ephemeral(
                &store,
                from,
                to,
                summary,
                param("summaries") == Some("1"),
                cursor_token,
                None,
                summary_bounds,
            )
            .map_err(discovery_error)?
        };
        *walk_stats = Some(page.stats);
        let complete = page.next.is_none();
        let next = page.next.map(seal).transpose()?;
        return Ok(json!({
            "files":page.files, "summary_files":page.summaries,
            "next_cursor":next, "complete":complete, "catalog_generation":page.generation,
            "approximate":approximate,
        }));
    }
    match param("view") {
        None | Some("raw") => {}
        Some("summary") => {
            let kind = match dataset {
                "request" => REQUEST_SUMMARIES,
                "cmcd_summary" => CMCD_SUMMARIES,
                "rum" => RUM_SUMMARIES,
                _ => {
                    return Err((
                        400,
                        "Summaries exist only for the request, cmcd_summary and rum datasets",
                    ))
                }
            };
            let allow_day = param("allow_day") != Some("0");
            return summary_files(
                runtime,
                service,
                (from, to),
                &secret,
                param("cursor"),
                started,
                (kind, allow_day),
            );
        }
        Some(_) => return Err((400, "view must be raw or summary")),
    }
    let (mut day, mut token, mut after) = (0usize, None, None);
    let mut table = (dataset == "rum").then_some(RUM_TABLES[0]);
    if let Some(value) = param("cursor") {
        let cursor = decode_cursor(secret.as_bytes(), value)?;
        let cursor_table = match (&cursor.table, dataset == "rum") {
            (None, false) => None,
            (Some(name), true) => Some(
                *RUM_TABLES
                    .iter()
                    .find(|t| **t == name.as_str())
                    .ok_or((400, "Invalid cursor"))?,
            ),
            _ => return Err((400, "Invalid cursor")),
        };
        if cursor.from != from
            || cursor.to != to
            || cursor.dataset != dataset
            || cursor.view.as_deref() != compacted(dataset).then_some(SPAN_VIEW)
            || (compacted(dataset) && cursor.after.is_some())
            || (!compacted(dataset) && cursor.token.is_some())
        {
            return Err((400, "Invalid cursor"));
        }
        day = cursor.day;
        token = cursor.token;
        after = cursor.after;
        table = cursor_table;
    }
    let include_summaries =
        dataset == "request" && param("summaries") == Some("1") && param("cursor").is_none();
    let store = open(runtime, service, started)?;
    if !compacted(dataset) {
        let publication = rum_publication(&store, dataset)?;
        let uncommitted = publication
            .as_ref()
            .and_then(super::RumPublication::uncommitted);
        let mut remaining_calls = runtime
            .admin_remaining_calls()
            .saturating_sub(2)
            .min(MAX_LIST_CALLS);
        if publication.is_some() && remaining_calls == 0 {
            return Err((503, "Backend call budget exhausted; retry"));
        }
        if dataset == "rum" {
            let (page, pending_cache) = rum_raw_files(
                &store,
                &root,
                (from, to),
                (table.unwrap_or(RUM_TABLES[0]), day, after.take()),
                secret.as_bytes(),
                remaining_calls,
                publication.as_ref(),
                uncommitted.as_deref(),
            )?;
            verify_rum_publication(&store, publication)?;
            flush_hour_cache(runtime, pending_cache);
            return Ok(page);
        }
        let mut combined = Vec::new();
        let page = loop {
            let table_root = match table {
                Some(table) => format!("{root}{table}/"),
                None => root.clone(),
            };
            let room = FILES_PAGE.saturating_sub(combined.len());
            let (mut page, used) = hour_files(
                &store,
                (&table_root, dataset, table, uncommitted.as_deref()),
                (from, to),
                (day, after.take()),
                secret.as_bytes(),
                include_summaries,
                (room, remaining_calls),
                publication.as_ref(),
            )?;
            remaining_calls = remaining_calls.saturating_sub(used);
            if let Some(files) = page["files"].as_array_mut() {
                combined.append(files);
            }
            let next_table = table.and_then(|table| {
                let at = RUM_TABLES.iter().position(|t| *t == table)?;
                RUM_TABLES.get(at + 1).copied()
            });
            let Some(next) = next_table.filter(|_| page["complete"] == true) else {
                page["files"] = Value::Array(combined);
                break page;
            };
            // Continue into the next table on the same page whenever we still have
            // room under FILES_PAGE and list budget remaining (or when nothing was collected yet).
            if combined.is_empty() || (combined.len() < FILES_PAGE && remaining_calls > 0) {
                (table, day) = (Some(next), 0);
                continue;
            }
            page["files"] = Value::Array(combined);
            page["complete"] = false.into();
            page["next_cursor"] = encode_cursor(
                secret.as_bytes(),
                &Cursor {
                    from,
                    to,
                    day: 0,
                    token: None,
                    dataset: dataset.to_owned(),
                    view: None,
                    after: None,
                    table: Some(next.to_owned()),
                },
            )?
            .into();
            break page;
        };
        verify_rum_publication(&store, publication)?;
        return Ok(page);
    }
    let prefix = root;
    // Operational file names carry minutes.
    let unit = 60;
    let ops_cache_key =
        (dataset.starts_with("ops:") && token.is_none() && service.data_reset.is_none())
            .then(|| ops_list_cache_key(service, dataset, from, to));
    if let Some(c_key) = ops_cache_key.as_deref() {
        if cache_ops_remaining(runtime) > CACHE_OPS_RESERVE {
            if let Ok(Some((body, _))) = runtime.core_cache_lookup(c_key) {
                if let Ok(cached) = serde_json::from_slice::<Value>(&body) {
                    return Ok(cached);
                }
            }
        }
    }
    let is_fos_billing =
        dataset.strip_prefix("ops:") == Some(telemetry::fos_billing_rollup::DATASET);
    // A window can start in the hour before `from` and still overlap it. One LIST walks the
    // kind's folder across day boundaries from the first day, so a sparse month costs one
    // call rather than one per day. Calendar-month `ops:fos_billing` parts live under the
    // newest day they cover, so skip `start_after` and `past` early-stop for them.
    let start_after = (!is_fos_billing).then(|| {
        format!("{prefix}{}", day_dir(day_start(from - 3600)))
            .trim_end_matches('/')
            .to_owned()
    });
    let last_folder = format!("{prefix}{}", super::hour_dir(to - 1));
    let calls = runtime
        .admin_remaining_calls()
        .saturating_sub(2)
        .min(MAX_LIST_CALLS);
    let mut used = 0;
    let mut files = Vec::new();
    let mut complete = false;
    while !complete && files.len() < FILES_PAGE && used < calls {
        // A page resumed inside a day folder may need that day's compacts listed again.
        let resumed = token.is_some();
        if used + 1 + u32::from(resumed) > calls {
            break;
        }
        let page = store
            .list(
                &prefix,
                start_after.as_deref(),
                token.as_deref(),
                FILES_PAGE - files.len(),
                None,
            )
            .map_err(failure)?;
        used += 1;
        let relist = days_to_relist(&page.objects, resumed);
        used += relist.len() as u32;
        let visible = visible_keys(&store, &page.objects, &relist, None)?;
        let past = !is_fos_billing
            && page
                .objects
                .iter()
                .any(|o| o.key > last_folder && !o.key.starts_with(&last_folder));
        for object in page.objects {
            if !visible.contains(&object.key) {
                continue;
            }
            let entry = if let Some(name) = parse_processed(&object.key) {
                let (start, end) = (name.start * unit, name.end * unit + unit);
                (start < to && end > from).then(|| {
                    json!({
                        "key": object.key,
                        "start": rfc3339(start),
                        "end": rfc3339(end),
                        "size": object.size,
                        "rows": name.rows,
                    })
                })
            } else if let Some(name) = telemetry::compact::parse_compact_name(&object.key) {
                let (a, b) = (name.a as i64 * unit, name.b as i64 * unit);
                let end = compact_end(b);
                (a < to && end > from).then(|| {
                    json!({
                        "key": object.key,
                        "start": rfc3339(a),
                        "end": rfc3339(end),
                        "size": object.size,
                        "rows": name.rows,
                        "span": [rfc3339(a), rfc3339(b)],
                        "sources": name.sources,
                    })
                })
            } else {
                None
            };
            files.extend(entry);
        }
        match page.next_token.filter(|_| !past) {
            Some(next) => token = Some(next),
            None => {
                complete = true;
                token = None;
            }
        }
    }
    let next_cursor = if complete {
        Value::Null
    } else {
        json!(encode_cursor(
            secret.as_bytes(),
            &Cursor {
                from,
                to,
                day: 0,
                token,
                dataset: dataset.to_owned(),
                view: Some(SPAN_VIEW.to_owned()),
                after: None,
                table: None,
            }
        )?)
    };
    let result = json!({"files": files, "next_cursor": next_cursor, "complete": complete});
    if complete {
        if let Some(c_key) = ops_cache_key.as_deref() {
            if cache_ops_remaining(runtime) > CACHE_OPS_RESERVE {
                if let Ok(body) = serde_json::to_vec(&result) {
                    let kind = dataset.strip_prefix("ops:").unwrap_or("ops");
                    let surrogate = format!("fla-fos-ops-{kind}");
                    let _ = runtime.core_cache_put(
                        c_key,
                        &[surrogate.as_str()],
                        OPS_LIST_CACHE_TTL,
                        body,
                        Vec::new(),
                    );
                }
            }
        }
    }
    Ok(result)
}

const OPS_LIST_CACHE_TTL: Duration = Duration::from_secs(60);

fn session_segments_files<R: Runtime>(
    runtime: &R,
    service: &Service,
    (from, to): (i64, i64),
    secret: &str,
    cursor_param: Option<&str>,
    started: Instant,
) -> Api {
    let start_hour = if let Some(value) = cursor_param {
        let cursor = decode_cursor(secret.as_bytes(), value)?;
        if cursor.from != from
            || cursor.to != to
            || cursor.dataset != "session_segments"
            || cursor.view.as_deref() != Some("session_segments")
        {
            return Err((400, "Invalid cursor"));
        }
        cursor.after.as_deref().and_then(|s| s.parse::<i64>().ok())
    } else {
        None
    };
    let store = open(runtime, service, started)?;
    let max_calls = runtime
        .admin_remaining_calls()
        .saturating_sub(2)
        .min(MAX_LIST_CALLS);
    if max_calls == 0 {
        return Err((503, "Backend call budget exhausted; retry"));
    }
    let (files, next_hour) =
        super::session_segments::list_hour_files(&store, from, to, start_hour, max_calls)
            .map_err(failure)?;
    let complete = next_hour.is_none();
    let next_cursor = match next_hour {
        None => Value::Null,
        Some(hour) => json!(encode_cursor(
            secret.as_bytes(),
            &Cursor {
                from,
                to,
                day: 0,
                token: None,
                dataset: "session_segments".to_owned(),
                view: Some("session_segments".to_owned()),
                after: Some(hour.to_string()),
                table: None,
            }
        )?),
    };
    Ok(json!({ "files": files, "next_cursor": next_cursor, "complete": complete }))
}

fn ops_list_cache_key(service: &Service, dataset: &str, from: i64, to: i64) -> String {
    let raw = format!(
        "{}\n{}\n{}\n{}\n{dataset}\n{from}\n{to}",
        service.service_id, service.fos_region, service.fos_bucket, service.fos_prefix
    );
    let digest = compute_common::crypto::sha256_hex(raw.as_bytes());
    format!("fla:ops-list:v1:{}", &digest[..32])
}

/// Strictly below `bundle::RETIRE_GRACE_S` (600 s) so a cached day list never outlives a retired
/// bundle object.
const BUNDLE_LIST_CACHE_TTL: Duration = Duration::from_secs(480);
/// Strictly below `compaction::DELETE_GRACE_S` (660 s) so a cached closed RUM hour list never
/// outlives a source file replaced by RUM compaction (which does not bump `ingest:rum:watermark`).
const RUM_RAW_LIST_CACHE_TTL: Duration = Duration::from_secs(540);
/// Matches `listing::RETENTION_MARGIN_S` so batched closed-hour caches share its safety margin.
const HOUR_LIST_RETENTION_MARGIN_S: i64 = 2 * 86_400;
/// Matches `listing::TTL` for closed-hour summary listings in `summary_files`.
const HOUR_LIST_CACHE_TTL: Duration = Duration::from_secs(3600);
const CACHE_OPS_RESERVE: u32 = 4;
const _: () = assert!(BUNDLE_LIST_CACHE_TTL.as_secs() < super::bundle::RETIRE_GRACE_S as u64);
const _: () = assert!(RUM_RAW_LIST_CACHE_TTL.as_secs() < super::compaction::DELETE_GRACE_S);

struct PendingHourCache {
    key: String,
    surrogate: String,
    ttl: Duration,
    body: Vec<u8>,
}

struct HourListCache {
    root: String,
    generation: u64,
    in_flight: bool,
    /// Hours in `[from, before)` may be read from and written to Core Cache.
    from: i64,
    before: i64,
    namespace: String,
    surrogate: String,
    ttl: Duration,
}

impl HourListCache {
    #[allow(clippy::too_many_arguments)]
    fn new<R: Runtime>(
        runtime: &R,
        service: &Service,
        root: &str,
        (first_hour, last_hour): (i64, i64),
        (log_period, retention_days): (u32, u32),
        publication: Option<&super::RumPublication>,
        surrogate: String,
        ttl: Duration,
    ) -> Option<Self> {
        let state = publication?;
        let now = i64::try_from(runtime.now()).unwrap_or(i64::MAX);
        let settle = i64::try_from(super::settle_s(log_period)).unwrap_or(i64::MAX);
        let before = super::hour_floor(
            now.saturating_sub(settle)
                .saturating_sub(super::listing::CLOSE_MARGIN_S),
        );
        let oldest = now - i64::from(retention_days) * 86_400 + HOUR_LIST_RETENTION_MARGIN_S;
        let from = super::hour_floor(oldest + 3599);
        if !(first_hour < before
            && last_hour >= from
            && cache_ops_remaining(runtime) > CACHE_OPS_RESERVE)
        {
            return None;
        }
        let digest = Sha256::digest(format!("{}\n{root}", service.fos_bucket).as_bytes());
        Some(Self {
            root: root.to_owned(),
            generation: state.manifest_gen,
            in_flight: state.uncommitted().is_some(),
            from,
            before,
            namespace: hex::encode(&digest[..8]),
            surrogate,
            ttl,
        })
    }

    fn cache_key(&self, hour: i64) -> Option<String> {
        (hour >= self.from && hour < self.before).then(|| {
            format!(
                "fla-manifest:{}:g{}:{hour}",
                self.namespace, self.generation
            )
        })
    }

    fn lookup<R: Runtime>(&self, runtime: &R, hour: i64, reserved_ops: u32) -> Option<Vec<Object>> {
        let key = self.cache_key(hour)?;
        if cache_ops_remaining(runtime) <= CACHE_OPS_RESERVE + reserved_ops {
            return None;
        }
        let (body, _) = runtime.core_cache_lookup(&key).ok()??;
        let entries: Vec<(String, u64, Option<String>)> = serde_json::from_slice(&body).ok()?;
        Some(
            entries
                .into_iter()
                .map(|(name, size, last_modified)| Object {
                    key: format!("{}{name}", self.root),
                    size,
                    last_modified,
                })
                .collect(),
        )
    }

    fn pending_entry(&self, hour: i64, objects: &[Object]) -> Option<PendingHourCache> {
        if self.in_flight {
            return None;
        }
        let key = self.cache_key(hour)?;
        let entries: Option<Vec<(&str, u64, Option<&str>)>> = objects
            .iter()
            .map(|o| {
                Some((
                    o.key.strip_prefix(&self.root)?,
                    o.size,
                    o.last_modified.as_deref(),
                ))
            })
            .collect();
        let body = serde_json::to_vec(&entries?).ok()?;
        Some(PendingHourCache {
            key,
            surrogate: self.surrogate.clone(),
            ttl: self.ttl,
            body,
        })
    }
}

fn flush_hour_cache<R: Runtime>(runtime: &R, pending: Vec<PendingHourCache>) {
    for entry in pending {
        if cache_ops_remaining(runtime) <= CACHE_OPS_RESERVE {
            break;
        }
        let _ = runtime.core_cache_put(
            &entry.key,
            &[entry.surrogate.as_str()],
            entry.ttl,
            entry.body,
            Vec::new(),
        );
    }
}

fn key_hour_under(root: &str, key: &str) -> Option<i64> {
    let mut parts = key.strip_prefix(root)?.split('/');
    let mut number = |name: &str| -> Option<u32> { parts.next()?.strip_prefix(name)?.parse().ok() };
    let (year, month, day) = (number("year=")?, number("month=")?, number("day=")?);
    let date = time::Date::from_calendar_date(
        i32::try_from(year).ok()?,
        time::Month::try_from(u8::try_from(month).ok()?).ok()?,
        u8::try_from(day).ok()?,
    )
    .ok()?;
    let start = date.midnight().assume_utc().unix_timestamp();
    let hour: i64 = parts.next()?.strip_prefix("hour=")?.parse().ok()?;
    (0..24).contains(&hour).then_some(start + hour * 3600)
}

struct HourRun {
    start_hour: i64,
    end_hour: i64,
    pos: String,
    at_start: bool,
}

fn plan_day_prefix<R: Runtime>(
    runtime: &R,
    root: &str,
    (start_hour, end_hour): (i64, i64),
    start_after: Option<String>,
    cache: Option<&HourListCache>,
    reserved_ops: u32,
) -> (Vec<Object>, Option<HourRun>) {
    let mut cached = Vec::new();
    let mut hour = start_hour;
    if let Some(pos) = start_after {
        if !pos.ends_with('/') {
            return (
                cached,
                Some(HourRun {
                    start_hour,
                    end_hour,
                    pos,
                    at_start: false,
                }),
            );
        }
    }
    while hour <= end_hour {
        if let Some(cache) = cache {
            if let Some(objects) = cache.lookup(runtime, hour, reserved_ops) {
                cached.extend(objects);
                hour += 3600;
                continue;
            }
        }
        return (
            cached,
            Some(HourRun {
                start_hour: hour,
                end_hour,
                pos: format!("{root}{}", super::hour_dir(hour)),
                at_start: true,
            }),
        );
    }
    (cached, None)
}

fn run_list_target<'a>(root: &str, day_at: i64, run: &'a HourRun) -> (String, Option<&'a str>) {
    if run.start_hour == run.end_hour {
        (
            format!("{root}{}", super::hour_dir(run.start_hour)),
            (!run.at_start).then_some(run.pos.as_str()),
        )
    } else {
        (format!("{root}{}", day_dir(day_at)), Some(run.pos.as_str()))
    }
}

fn process_run_page(
    root: &str,
    run: &HourRun,
    page: super::storage::Page,
    cache: Option<&HourListCache>,
    pending_cache: &mut Vec<PendingHourCache>,
) -> Result<(Vec<Object>, Option<String>), String> {
    let mut objects = page.objects;
    let last_folder = format!("{root}{}", super::hour_dir(run.end_hour));
    let past = objects
        .iter()
        .position(|o| o.key > last_folder && !o.key.starts_with(&last_folder));
    let done = page.next_token.is_none() || past.is_some();
    objects.truncate(past.unwrap_or(objects.len()));
    if !done && objects.is_empty() {
        return Err("list_truncated_empty".into());
    }
    let hours: Vec<Option<i64>> = objects
        .iter()
        .map(|o| key_hour_under(root, &o.key))
        .collect();
    let (next, known_to) = if done {
        (None, Some(run.end_hour + 3600))
    } else {
        match hours.last().copied().flatten() {
            Some(last) => match hours.iter().position(|h| *h == Some(last)) {
                Some(cut) if cut > 0 => {
                    objects.truncate(cut);
                    (Some(format!("{root}{}", super::hour_dir(last))), Some(last))
                }
                _ => (objects.last().map(|o| o.key.clone()), Some(last)),
            },
            None => (objects.last().map(|o| o.key.clone()), None),
        }
    };
    let known_from = Some(if run.at_start {
        run.start_hour
    } else {
        run.start_hour + 3600
    });
    let hours = &hours[..objects.len()];
    if let (Some(cache), Some(mut hour), Some(to), true) = (
        cache,
        known_from,
        known_to,
        hours.iter().all(Option::is_some),
    ) {
        let mut index = hours.iter().take_while(|h| **h < Some(hour)).count();
        while hour < to {
            let begin = index;
            while index < objects.len() && hours[index] == Some(hour) {
                index += 1;
            }
            if let Some(entry) = cache.pending_entry(hour, &objects[begin..index]) {
                pending_cache.push(entry);
            }
            hour += 3600;
        }
    }
    Ok((objects, next))
}

fn advance_run(root: &str, run: &mut HourRun, next_pos: String) {
    run.at_start = next_pos.ends_with('/');
    run.start_hour = key_hour_under(root, &next_pos).unwrap_or(run.start_hour);
    run.pos = next_pos;
}

struct RumRawUnit {
    table_idx: usize,
    day: usize,
    day_at: i64,
    start_after: Option<String>,
    cached: Vec<Object>,
    pending: Option<HourRun>,
    fetched: Option<Result<super::storage::Page, String>>,
}

impl RumRawUnit {
    fn cursor_after(&self) -> Option<String> {
        if !self.cached.is_empty() {
            self.start_after.clone()
        } else {
            self.pending.as_ref().map(|r| r.pos.clone())
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn append_raw_objects<R: Runtime>(
    store: &Store<'_, R>,
    table_root: &str,
    pos: &str,
    objects: &[Object],
    (from, to): (i64, i64),
    uncommitted: Option<&str>,
    files: &mut Vec<Value>,
    used: &mut u32,
) -> Result<(bool, Option<String>), Failure> {
    let relist: Vec<String> = match pos.rsplit_once('/') {
        Some((folder, name))
            if !name.is_empty() && objects.iter().any(|o| parse_processed(&o.key).is_some()) =>
        {
            vec![format!("{folder}/compact=")]
        }
        _ => Vec::new(),
    };
    *used += relist.len() as u32;
    let visible = visible_keys(store, objects, &relist, uncommitted)?;
    // Where the hour being read began in `files`, if the page holds it from its start.
    let mut hour_mark = (!pos.ends_with('/'))
        .then(|| parse_hour(pos))
        .flatten()
        .map(|h| (h, None));
    for (i, object) in objects.iter().enumerate() {
        let hour = parse_hour(&object.key);
        if hour_mark.is_none_or(|(h, _)| Some(h) != hour) {
            hour_mark = hour.map(|h| (h, Some(files.len())));
        }
        if files.len() == FILES_PAGE {
            let rewind = match hour_mark {
                Some((h, Some(mark))) if mark > 0 => {
                    files.truncate(mark);
                    format!("{table_root}{}", super::hour_dir(h))
                }
                _ => i
                    .checked_sub(1)
                    .map(|idx| objects[idx].key.clone())
                    .unwrap_or_else(|| pos.to_owned()),
            };
            return Ok((true, Some(rewind)));
        }
        if !visible.contains(&object.key) {
            continue;
        }
        if let Some(name) = parse_processed(&object.key) {
            if name.start < to && name.end > from {
                files.push(json!({
                    "key": object.key,
                    "start": rfc3339(name.start),
                    "end": rfc3339(name.end),
                    "size": object.size,
                    "rows": name.rows,
                }));
            }
        } else if let Some(name) = telemetry::compact::parse_compact_name(&object.key) {
            let (a, b) = (name.a as i64, name.b as i64);
            if a < to && b > from {
                files.push(json!({
                    "key": object.key,
                    "start": rfc3339(a),
                    "end": rfc3339(b),
                    "size": object.size,
                    "rows": name.rows,
                    "span": [rfc3339(a), rfc3339(b)],
                    "sources": name.sources,
                }));
            }
        }
    }
    Ok((files.len() == FILES_PAGE, None))
}

#[allow(clippy::too_many_arguments)]
fn rum_raw_files<R: Runtime>(
    store: &Store<'_, R>,
    root: &str,
    (from, to): (i64, i64),
    (start_table, start_day, mut start_after): (&str, usize, Option<String>),
    secret: &[u8],
    calls: u32,
    publication: Option<&super::RumPublication>,
    uncommitted: Option<&str>,
) -> Result<(Value, Vec<PendingHourCache>), Failure> {
    let runtime = store.runtime;
    let first_day = day_start(from - 3600);
    let first_hour = (from - 3600) - (from - 3600).rem_euclid(3600);
    let last_hour = (to - 1) - (to - 1).rem_euclid(3600);
    let day_count = usize::try_from((day_start(to - 1) - first_day) / 86_400 + 1).unwrap_or(0);
    let start_table_idx = RUM_TABLES
        .iter()
        .position(|t| *t == start_table)
        .unwrap_or(0);
    let table_roots: Vec<String> = RUM_TABLES.iter().map(|t| format!("{root}{t}/")).collect();
    let caches: Vec<Option<HourListCache>> = RUM_TABLES
        .iter()
        .zip(&table_roots)
        .map(|(table, table_root)| {
            HourListCache::new(
                runtime,
                store.service,
                table_root,
                (first_hour, last_hour),
                (
                    store.service.rum.log_period,
                    store.service.rum_retention_days,
                ),
                publication,
                super::compaction::rum_raw_list_surrogate(&store.service.service_id, table),
                RUM_RAW_LIST_CACHE_TTL,
            )
        })
        .collect();
    let mut next_plan = (start_table_idx < RUM_TABLES.len() && day_count > 0).then(|| {
        if start_day < day_count {
            (start_table_idx, start_day)
        } else {
            (start_table_idx + 1, 0)
        }
    });
    if next_plan.is_some_and(|(t, _)| t >= RUM_TABLES.len()) {
        next_plan = None;
    }
    let advance_plan = |cursor: &mut Option<(usize, usize)>| {
        if let Some((t, d)) = cursor.as_mut() {
            if *d + 1 < day_count {
                *d += 1;
            } else if *t + 1 < RUM_TABLES.len() {
                *t += 1;
                *d = 0;
            } else {
                *cursor = None;
            }
        }
    };
    let mut units: std::collections::VecDeque<RumRawUnit> = Default::default();
    let mut files = Vec::new();
    let mut pending_cache = Vec::new();
    let mut used = 0u32;
    let mut stop_cursor: Option<(usize, usize, Option<String>)> = None;

    loop {
        while let Some(front) = units.front_mut() {
            let table_root = &table_roots[front.table_idx];
            if !front.cached.is_empty() {
                let cached = std::mem::take(&mut front.cached);
                let pos = if front.day == 0 {
                    format!("{table_root}{}", super::hour_dir(first_hour))
                } else {
                    format!("{table_root}{}", day_dir(front.day_at))
                };
                let (full, rewind) = append_raw_objects(
                    store,
                    table_root,
                    &pos,
                    &cached,
                    (from, to),
                    uncommitted,
                    &mut files,
                    &mut used,
                )?;
                if full {
                    let after = rewind.or_else(|| front.cursor_after());
                    if after.is_some() {
                        stop_cursor = Some((front.table_idx, front.day, after));
                    } else {
                        units.pop_front();
                    }
                    break;
                }
                if front.pending.is_none() {
                    units.pop_front();
                    continue;
                }
            }
            if front.fetched.is_some() {
                let page = front.fetched.take().expect("checked").map_err(failure)?;
                let run = front.pending.as_ref().expect("fetched has pending");
                let pos = run.pos.clone();
                let (objects, next) = process_run_page(
                    table_root,
                    run,
                    page,
                    caches[front.table_idx].as_ref(),
                    &mut pending_cache,
                )
                .map_err(failure)?;
                let (full, rewind) = append_raw_objects(
                    store,
                    table_root,
                    &pos,
                    &objects,
                    (from, to),
                    uncommitted,
                    &mut files,
                    &mut used,
                )?;
                if full {
                    let after = rewind.or(next);
                    if after.is_some() {
                        stop_cursor = Some((front.table_idx, front.day, after));
                    } else {
                        units.pop_front();
                    }
                    break;
                }
                match next {
                    Some(next_pos) => {
                        advance_run(
                            table_root,
                            front.pending.as_mut().expect("pending"),
                            next_pos,
                        );
                        break;
                    }
                    None => {
                        units.pop_front();
                        continue;
                    }
                }
            }
            if front.pending.is_none() {
                units.pop_front();
                continue;
            }
            break;
        }
        if stop_cursor.is_some() || files.len() == FILES_PAGE {
            break;
        }
        let avail = calls.saturating_sub(used) as usize;
        if avail == 0 {
            break;
        }
        let mid_hour_front = units
            .front()
            .and_then(|u| u.pending.as_ref())
            .is_some_and(|r| !r.at_start);
        // Reserve one call for a possible mid-hour compact relist when more than one call remains.
        let round_cap = if mid_hour_front && avail > 1 {
            avail - 1
        } else {
            avail
        };
        let mut unfetched = units
            .iter()
            .filter(|u| u.pending.is_some() && u.fetched.is_none())
            .count();
        while unfetched < round_cap {
            let Some((table_idx, day)) = next_plan else {
                break;
            };
            advance_plan(&mut next_plan);
            let day_at = first_day + day as i64 * 86_400;
            let day_first_hour = if day == 0 { first_hour } else { day_at };
            let day_last_hour = last_hour.min(day_at + 86_400 - 3600);
            let after = start_after.take();
            let start_hour = after
                .as_deref()
                .and_then(|p| key_hour_under(&table_roots[table_idx], p))
                .unwrap_or(day_first_hour)
                .clamp(day_first_hour, day_last_hour);
            let (cached, pending) = plan_day_prefix(
                runtime,
                &table_roots[table_idx],
                (start_hour, day_last_hour),
                after.clone(),
                caches[table_idx].as_ref(),
                pending_cache.len() as u32,
            );
            if pending.is_some() {
                unfetched += 1;
            }
            units.push_back(RumRawUnit {
                table_idx,
                day,
                day_at,
                start_after: after,
                cached,
                pending,
                fetched: None,
            });
        }
        let batch_indices: Vec<usize> = units
            .iter()
            .enumerate()
            .filter(|(_, u)| u.pending.is_some() && u.fetched.is_none())
            .take(round_cap)
            .map(|(i, _)| i)
            .collect();
        if batch_indices.is_empty() {
            if units.is_empty() && next_plan.is_none() {
                break;
            }
            continue;
        }
        let targets: Vec<(String, Option<&str>)> = batch_indices
            .iter()
            .map(|&idx| {
                let unit = &units[idx];
                run_list_target(
                    &table_roots[unit.table_idx],
                    unit.day_at,
                    unit.pending.as_ref().expect("pending"),
                )
            })
            .collect();
        let reqs: Vec<super::storage::ListRequest<'_>> = targets
            .iter()
            .map(|(prefix, start_after)| super::storage::ListRequest {
                prefix: prefix.as_str(),
                start_after: *start_after,
                token: None,
                max_keys: 1000,
                delimiter: None,
            })
            .collect();
        let pages = store.list_many(&reqs);
        used += reqs.len() as u32;
        for (idx, page) in batch_indices.into_iter().zip(pages) {
            units[idx].fetched = Some(page);
        }
    }

    let next_target = stop_cursor.or_else(|| {
        if let Some(front) = units.front() {
            Some((front.table_idx, front.day, front.cursor_after()))
        } else {
            next_plan.map(|(t, d)| (t, d, None))
        }
    });
    let complete = next_target.is_none();
    let next_cursor = match next_target {
        None => Value::Null,
        Some((table_idx, day, after)) => json!(encode_cursor(
            secret,
            &Cursor {
                from,
                to,
                day,
                token: None,
                dataset: "rum".to_owned(),
                view: None,
                after,
                table: Some(RUM_TABLES[table_idx].to_owned()),
            }
        )?),
    };
    Ok((
        json!({"files": files, "next_cursor": next_cursor, "complete": complete}),
        pending_cache,
    ))
}

fn open_lister<'a, 's, R: Runtime>(
    store: &'s Store<'a, R>,
    dataset: &str,
    root: &str,
    cached: bool,
    bounds: (i64, i64),
    calls: &mut u32,
    publication: Option<&super::RumPublication>,
) -> super::listing::Lister<'a, 's, R> {
    if dataset == super::rum::STREAM {
        let watermark = super::watermark_key(super::rum::STREAM);
        let plan = super::plan_key(super::rum::STREAM);
        let prefetched = publication.map(|p| super::listing::StreamState {
            manifest_gen: p.manifest_gen,
            run_id: p.committed.as_deref(),
            plan_id: p.plan_id.as_deref(),
        });
        super::listing::Lister::for_stream_with_state(
            store,
            store.service,
            root,
            cached,
            bounds,
            calls,
            (
                &watermark,
                &plan,
                store.service.rum.log_period,
                store.service.rum_retention_days,
            ),
            prefetched,
        )
    } else {
        super::listing::Lister::new(store, store.service, root, cached, bounds, calls)
    }
}

/// `files` for hour-partitioned datasets (`request` without a v2 catalog and `rum`), listed hour by
/// hour resolving hour-level `compact=` files so closed hours of the request dataset come from Core
/// Cache. Pages end at an hour boundary unless one hour alone overflows a page; `cache` tells
/// browsers which hours they may keep, and under which generation.
#[allow(clippy::too_many_arguments)]
fn hour_files<R: Runtime>(
    store: &Store<'_, R>,
    (root, dataset, table, uncommitted): (&str, &str, Option<&str>, Option<&str>),
    (from, to): (i64, i64),
    (mut day, mut after): (usize, Option<String>),
    secret: &[u8],
    include_summaries: bool,
    (limit, max_calls): (usize, u32),
    publication: Option<&super::RumPublication>,
) -> Result<(Value, u32), Failure> {
    let runtime = store.runtime;
    // A window can start in the hour before `from` and still overlap it.
    let first_day = day_start(from - 3600);
    let last_hour = (to - 1) - (to - 1).rem_euclid(3600);
    let day_count = usize::try_from((day_start(to - 1) - first_day) / 86_400 + 1).unwrap_or(0);
    let mut calls = runtime
        .admin_remaining_calls()
        .saturating_sub(2)
        .min(max_calls);
    let first_hour = (from - 3600) - (from - 3600).rem_euclid(3600);
    let mut lister = open_lister(
        store,
        dataset,
        root,
        matches!(dataset, "request" | "rum"),
        (first_hour, last_hour),
        &mut calls,
        publication,
    );
    if dataset == "rum" {
        lister = lister.with_ttl(RUM_RAW_LIST_CACHE_TTL).with_surrogate(
            super::compaction::rum_raw_list_surrogate(
                &store.service.service_id,
                table.unwrap_or_default(),
            ),
        );
    }
    let (mut used, mut full) = (0, false);
    let mut files = Vec::new();
    let mut raw_objects = Vec::new();
    while !full && day < day_count && used < calls {
        let at = first_day + day as i64 * 86_400;
        let pos = after.take().unwrap_or_else(|| {
            if day == 0 {
                lister.start(first_hour)
            } else {
                lister.day_start(at)
            }
        });
        let block = lister
            .next_block(at, &pos, last_hour, &mut used)
            .map_err(failure)?;
        if include_summaries && dataset == "request" {
            raw_objects.extend(block.objects.iter().cloned());
        }
        let mut next = block.next;
        // A page resumed inside an hour has passed that hour's compacts, which sort first.
        let relist: Vec<String> = match pos.rsplit_once('/') {
            Some((folder, name))
                if matches!(dataset, "request" | "rum")
                    && !name.is_empty()
                    && block
                        .objects
                        .iter()
                        .any(|o| parse_processed(&o.key).is_some()) =>
            {
                vec![format!("{folder}/compact=")]
            }
            _ => Vec::new(),
        };
        used += relist.len() as u32;
        let visible = visible_keys(store, &block.objects, &relist, uncommitted)?;
        // Where the hour being read began in `files`, if the page holds it from its start.
        let mut hour_mark = (!pos.ends_with('/'))
            .then(|| parse_hour(&pos))
            .flatten()
            .map(|h| (h, None));
        for (i, object) in block.objects.iter().enumerate() {
            let hour = parse_hour(&object.key);
            if hour_mark.is_none_or(|(h, _)| Some(h) != hour) {
                hour_mark = hour.map(|h| (h, Some(files.len())));
            }
            if files.len() == limit {
                full = true;
                next = Some(match hour_mark {
                    Some((h, Some(mark))) if mark > 0 => {
                        files.truncate(mark);
                        lister.start(h)
                    }
                    _ => block.objects[i - 1].key.clone(),
                });
                break;
            }
            if !visible.contains(&object.key) {
                continue;
            }
            if let Some(name) = parse_processed(&object.key) {
                if name.start < to && name.end > from {
                    files.push(json!({
                        "key": object.key,
                        "start": rfc3339(name.start),
                        "end": rfc3339(name.end),
                        "size": object.size,
                        "rows": name.rows,
                    }));
                }
            } else if let Some(name) = telemetry::compact::parse_compact_name(&object.key) {
                // A request or RUM compact spans its first source's start to its last source's end.
                let (a, b) = (name.a as i64, name.b as i64);
                if a < to && b > from {
                    files.push(json!({
                        "key": object.key,
                        "start": rfc3339(a),
                        "end": rfc3339(b),
                        "size": object.size,
                        "rows": name.rows,
                        "span": [rfc3339(a), rfc3339(b)],
                        "sources": name.sources,
                    }));
                }
            }
        }
        full |= files.len() == limit;
        match next {
            Some(next) => after = Some(next),
            None => day += 1,
        }
    }
    let (cache, stream_state) = lister.finish_with_state(dataset == "request");
    let complete = day >= day_count;
    let next_cursor = if complete {
        Value::Null
    } else {
        json!(encode_cursor(
            secret,
            &Cursor {
                from,
                to,
                day,
                token: None,
                dataset: dataset.to_owned(),
                view: None,
                after,
                table: table.map(str::to_owned),
            }
        )?)
    };
    let mut page = json!({"files": files, "next_cursor": next_cursor, "complete": complete});
    if !cache.is_null() {
        page["cache"] = cache;
    }
    if include_summaries && complete {
        if let Some(summary_files) =
            inline_summary_files(store, (from, to), &raw_objects, stream_state.as_ref())
        {
            page["summary_files"] = Value::Array(summary_files);
            page["summary_semantics"] = summary_semantics();
        }
    }
    Ok((page, used))
}

fn bundle_list_ns(service: &Service, dataset: &str, bundles_root: &str) -> Option<String> {
    (service.data_reset.is_none() && matches!(dataset, "request" | "cmcd_summary" | "rum")).then(
        || {
            let digest =
                Sha256::digest(format!("{}\n{bundles_root}", service.fos_bucket).as_bytes());
            hex::encode(&digest[..8])
        },
    )
}

fn bundle_list_cache_key(ns: &str, at: i64) -> String {
    format!("fla-bundle-list:{ns}:{at}")
}

fn lookup_cached_bundle_list<R: Runtime>(runtime: &R, key: &str) -> Option<Vec<Object>> {
    if cache_ops_remaining(runtime) <= CACHE_OPS_RESERVE {
        return None;
    }
    let (body, _) = runtime.core_cache_lookup(key).ok()??;
    serde_json::from_slice::<Vec<Object>>(&body).ok()
}

fn store_cached_bundle_list<R: Runtime>(
    runtime: &R,
    service: &Service,
    dataset: &str,
    day: i64,
    key: &str,
    bundles: &[Object],
) {
    if cache_ops_remaining(runtime) <= CACHE_OPS_RESERVE {
        return;
    }
    if let Ok(body) = serde_json::to_vec(bundles) {
        let surrogate = super::bundle::bundle_list_surrogate(&service.service_id, dataset, day);
        let _ = runtime.core_cache_put(
            key,
            &[surrogate.as_str()],
            BUNDLE_LIST_CACHE_TTL,
            body,
            Vec::new(),
        );
    }
}

/// Fetches uncached day-bundle listings in parallel rounds using [`Store::list_many`], staying
/// within `calls - *used` backend calls and populating Core Cache only for completed days.
fn fetch_bundle_days<R: Runtime>(
    store: &Store<'_, R>,
    dataset: &str,
    bundles_root: &str,
    bundle_ns: Option<&str>,
    days: &[(usize, i64)],
    used: &mut u32,
    calls: u32,
) -> std::collections::BTreeMap<usize, Result<(Vec<Object>, bool), String>> {
    let mut results: std::collections::BTreeMap<usize, Result<(Vec<Object>, bool), String>> =
        Default::default();
    let mut accum: std::collections::BTreeMap<usize, (i64, Vec<Object>, Option<String>)> =
        Default::default();
    let mut prefixes: std::collections::BTreeMap<usize, String> = Default::default();
    for &(day, at) in days {
        prefixes.insert(day, format!("{bundles_root}{}", day_dir(at)));
        accum.insert(day, (at, Vec::new(), None));
    }
    let mut pending: Vec<usize> = days.iter().map(|&(day, _)| day).collect();
    while !pending.is_empty() {
        let avail = calls.saturating_sub(*used) as usize;
        if avail == 0 {
            for day in pending.drain(..) {
                let (_, objects, _) = accum.remove(&day).expect("accumulated");
                results.insert(day, Ok((objects, false)));
            }
            break;
        }
        let round: Vec<usize> = pending.drain(..pending.len().min(avail)).collect();
        let reqs: Vec<super::storage::ListRequest<'_>> = round
            .iter()
            .map(|day| super::storage::ListRequest {
                prefix: prefixes[day].as_str(),
                start_after: None,
                token: accum[day].2.as_deref(),
                max_keys: 1000,
                delimiter: None,
            })
            .collect();
        let pages = store.list_many(&reqs);
        *used += reqs.len() as u32;
        for (day, page) in round.into_iter().zip(pages) {
            match page {
                Ok(page) => {
                    let entry = accum.get_mut(&day).expect("accumulated");
                    entry.1.extend(page.objects);
                    match page.next_token {
                        Some(next) => {
                            entry.2 = Some(next);
                            pending.push(day);
                        }
                        None => {
                            let (at, objects, _) = accum.remove(&day).expect("accumulated");
                            if let Some(ns) = bundle_ns {
                                store_cached_bundle_list(
                                    store.runtime,
                                    store.service,
                                    dataset,
                                    at,
                                    &bundle_list_cache_key(ns, at),
                                    &objects,
                                );
                            }
                            results.insert(day, Ok((objects, true)));
                        }
                    }
                }
                Err(err) => {
                    accum.remove(&day);
                    results.insert(day, Err(err));
                }
            }
        }
    }
    results
}

fn inline_summary_files<R: Runtime>(
    store: &Store<'_, R>,
    (from, to): (i64, i64),
    raw_objects: &[Object],
    stream_state: Option<&super::listing::OwnedStreamState>,
) -> Option<Vec<Value>> {
    use super::{bundle, summary};
    let runtime = store.runtime;
    let service = store.service;
    let scope = scope(service);
    let windows_root = summary::summary_prefix(&scope, "request");
    let bundles_root = bundle::bundle_prefix(&scope, "request");
    let first_day = day_start(from - 3600);
    let last_day = day_start(to - 1);
    let day_count = usize::try_from((last_day - first_day) / 86_400 + 1).unwrap_or(0);
    let mut calls = runtime
        .admin_remaining_calls()
        .saturating_sub(2)
        .min(MAX_LIST_CALLS);
    if calls < 1 {
        return None;
    }
    let first_hour = (from - 3600) - (from - 3600).rem_euclid(3600);
    let last_hour = (to - 1) - (to - 1).rem_euclid(3600);
    let mut lister = super::listing::Lister::for_stream_with_state(
        store,
        service,
        &windows_root,
        true,
        (first_hour, last_hour),
        &mut calls,
        (
            super::WATERMARK_KEY,
            super::PLAN_KEY,
            service.log_period,
            service.log_retention_days,
        ),
        stream_state.map(super::listing::OwnedStreamState::as_borrowed),
    );
    let bundle_ns = bundle_list_ns(service, "request", &bundles_root);
    let mut bundles_by_day: std::collections::BTreeMap<usize, Vec<Object>> = Default::default();
    let mut misses = Vec::new();
    for day in 0..day_count {
        let at = first_day + day as i64 * 86_400;
        let cached = bundle_ns
            .as_deref()
            .and_then(|ns| lookup_cached_bundle_list(runtime, &bundle_list_cache_key(ns, at)));
        match cached {
            Some(bundles) => {
                bundles_by_day.insert(day, bundles);
            }
            None => misses.push((day, at)),
        }
    }
    let mut used = 0;
    if misses.len() > calls.saturating_sub(used) as usize {
        return None;
    }
    if !misses.is_empty() {
        let fetched = fetch_bundle_days(
            store,
            "request",
            &bundles_root,
            bundle_ns.as_deref(),
            &misses,
            &mut used,
            calls,
        );
        for (day, result) in fetched {
            let (bundles, done) = result.ok()?;
            if !done {
                return None;
            }
            bundles_by_day.insert(day, bundles);
        }
    }
    let mut files = Vec::new();
    for day in 0..day_count {
        if files.len() >= FILES_PAGE {
            return None;
        }
        let at = first_day + day as i64 * 86_400;
        let bundles = bundles_by_day.remove(&day)?;
        let day_first_hour = ((first_hour.max(at) - at) / 3600) as u32;
        let day_last_hour = ((last_hour.min(at + 86_400 - 3600) - at) / 3600) as u32;
        let mut raw_hours: std::collections::BTreeMap<u32, Vec<Object>> = Default::default();
        let mut day_has_compact = false;
        for o in raw_objects {
            let Some(h_ts) = parse_hour(&o.key) else {
                continue;
            };
            if day_start(h_ts) != at {
                continue;
            }
            if telemetry::compact::parse_compact_name(&o.key).is_some() {
                day_has_compact = true;
                break;
            }
            if let Some(suffix) = o
                .key
                .rsplit('/')
                .next()
                .and_then(|n| n.strip_prefix("window="))
            {
                let h = ((h_ts - at) / 3600) as u32;
                let key = format!("{windows_root}{}summary={suffix}", super::hour_dir(h_ts));
                if summary_window(&key).is_some() {
                    raw_hours.entry(h).or_default().push(Object {
                        key,
                        size: 0,
                        last_modified: None,
                    });
                }
            }
        }
        let hour_resolved = |h: u32| -> Option<Vec<Object>> {
            if day_has_compact || raw_hours.is_empty() {
                return None;
            }
            let start = at + i64::from(h) * 3600;
            let ws = raw_hours.get(&h).cloned().unwrap_or_default();
            if !ws.is_empty() {
                let inside = (start >= from && start + 3600 <= to)
                    || ws.iter().all(|o| {
                        summary_window(&o.key).is_some_and(|(a, b, _)| a >= from && b <= to)
                    });
                if inside {
                    let view = bundle::hour_view(h, &ws, &bundles);
                    if view.bundle.is_some() && view.windows.is_empty() {
                        return Some(ws);
                    }
                } else if start + 3600 <= from
                    && ws.iter().all(|o| {
                        summary_window(&o.key).is_some_and(|(a, b, _)| !(a < to && b > from))
                    })
                {
                    return Some(ws);
                }
            } else if !bundles.iter().any(|o| {
                bundle::parse_name(&o.key)
                    .is_some_and(|n| n.kind == bundle::NameKind::Hour && n.unit == h)
            }) {
                return Some(Vec::new());
            }
            None
        };
        let mut hours: std::collections::BTreeMap<u32, Vec<Object>> = Default::default();
        let mut resume_from_hour = day_first_hour;
        while resume_from_hour <= day_last_hour {
            if let Some(ws) = hour_resolved(resume_from_hour) {
                if !ws.is_empty() {
                    hours.insert(resume_from_hour, ws);
                }
                resume_from_hour += 1;
            } else {
                break;
            }
        }
        let mut resume_to_hour = day_last_hour;
        while resume_to_hour > resume_from_hour {
            if let Some(ws) = hour_resolved(resume_to_hour) {
                if !ws.is_empty() {
                    hours.insert(resume_to_hour, ws);
                }
                resume_to_hour -= 1;
            } else {
                break;
            }
        }
        if resume_from_hour <= resume_to_hour {
            let mut pos = if resume_from_hour == 0 && day > 0 {
                lister.day_start(at)
            } else {
                lister.start(at + i64::from(resume_from_hour) * 3600)
            };
            let day_end = at + i64::from(resume_to_hour) * 3600;
            let mut windows = Vec::new();
            let mut windows_done = false;
            while used < calls {
                let block = lister.next_block(at, &pos, day_end, &mut used).ok()?;
                windows.extend(block.objects);
                match block.next {
                    Some(next) => pos = next,
                    None => {
                        windows_done = true;
                        break;
                    }
                }
            }
            if !windows_done {
                return None;
            }
            windows.retain(|o| summary_window(&o.key).is_some());
            for object in windows {
                let (start, _, _) = summary_window(&object.key).expect("retained");
                let hour = (start.rem_euclid(86_400) / 3600) as u32;
                hours.entry(hour).or_default().push(object);
            }
        }
        push_day_summary_files(
            &mut files,
            at,
            (from, to),
            true,
            &hours,
            &bundles,
            "summary=",
        );
        if files.len() >= FILES_PAGE {
            return None;
        }
    }
    lister.finish(false);
    Some(files)
}

/// Start of the hour folder a processed key is filed under.
fn parse_hour(key: &str) -> Option<i64> {
    let at = key.find("year=")?;
    let mut parts = key[at..].split('/');
    let mut number = |name: &str| -> Option<i64> { parts.next()?.strip_prefix(name)?.parse().ok() };
    let (year, month, day, hour) = (
        number("year=")?,
        number("month=")?,
        number("day=")?,
        number("hour=")?,
    );
    let date = time::Date::from_calendar_date(
        i32::try_from(year).ok()?,
        time::Month::try_from(u8::try_from(month).ok()?).ok()?,
        u8::try_from(day).ok()?,
    )
    .ok()?;
    Some(date.midnight().assume_utc().unix_timestamp() + hour * 3600)
}

/// What a `view=summary` reader must treat as approximate. Counts and sums are exact; the
/// files' own `field_totals.truncated` and `sample_capped` flags say where these apply.
fn summary_semantics() -> Value {
    use super::{bundle, summary};
    json!({
        "summary_version": summary::SUMMARY_VERSION,
        "top_k": {
            "window": summary::TOP_K,
            "hour": bundle::HOUR_TOP_K,
            "day": bundle::DAY_TOP_K,
        },
        "ip_top_k": summary::IP_TOP_K,
        "other": "__other__ = field_totals.count - sum of kept all_fields counts; set when field_totals.truncated",
        "truncated_flag": "field_totals.truncated: values beyond top_k were dropped, so per-value counts and distinct counts are lower bounds",
        "distinct": {"method": "hll++ sparse", "precision": summary::HLL_P},
        "ip_sample_cap": summary::IP_SAMPLE_CAP,
        "sample_capped_flag": "sample_capped: ip_count_observed reached ip_sample_cap",
    })
}

/// `(start, end, rows)` of a `summary={start}-{end}-{run}-n{rows}.parquet` key.
fn summary_window(key: &str) -> Option<(i64, i64, u64)> {
    summary_window_marked("summary=", key)
}

/// [`summary_window`] for window files named `{marker}{start}-{end}-{run}-n{rows}.parquet`.
fn summary_window_marked(marker: &str, key: &str) -> Option<(i64, i64, u64)> {
    let name = key.rsplit('/').next()?.strip_prefix(marker)?;
    let name = name.strip_suffix(".parquet")?;
    let (head, rows) = name.rsplit_once("-n")?;
    let mut parts = head.splitn(3, '-');
    let start = parts.next()?.parse().ok()?;
    let end = parts.next()?.parse().ok()?;
    parts.next()?;
    Some((start, end, rows.parse().ok()?))
}

fn open_bundle_end(start: i64, name: &super::bundle::BundleName) -> i64 {
    name.end_ms.map_or(start + 3600, |ms| {
        (ms + 999).div_euclid(1000).min(start + 3600)
    })
}

/// Pushes the summary files that answer `[from, to)` for the UTC day starting at `at`: the day
/// bundle when `allow_day` and it covers exactly the day's windows, else per hour its valid hour
/// bundle plus later windows, and every other overlapping window summary.
fn push_day_summary_files(
    files: &mut Vec<Value>,
    at: i64,
    (from, to): (i64, i64),
    allow_day: bool,
    hours: &std::collections::BTreeMap<u32, Vec<Object>>,
    bundles: &[Object],
    marker: &str,
) {
    use super::bundle;
    let current = bundle::current_hours(bundles);
    let day_bundle = (allow_day && at >= from && at + 86_400 <= to)
        .then(|| bundle::day_view(bundles))
        .flatten()
        .filter(|_| {
            hours.keys().eq(current.keys())
                && hours.iter().all(|(hour, ws)| {
                    let view = bundle::hour_view_marked(marker, *hour, ws, bundles);
                    view.windows.is_empty()
                        && view.bundle == current.get(hour).map(|o| o.key.clone())
                })
        });
    if let Some(key) = day_bundle {
        let object = bundles.iter().find(|o| o.key == key).expect("listed");
        let name = bundle::parse_name(&key).expect("a day bundle");
        files.push(summary_entry(
            "day",
            object,
            at,
            at + 86_400,
            name.rows,
            name.count,
        ));
    } else {
        for (hour, ws) in hours {
            let start = at + i64::from(*hour) * 3600;
            let inside = (start >= from && start + 3600 <= to)
                || (!ws.is_empty()
                    && ws.iter().all(|o| {
                        summary_window_marked(marker, &o.key)
                            .is_some_and(|(a, b, _)| a >= from && b <= to)
                    }));
            let view = if inside {
                let view = bundle::hour_view_marked(marker, *hour, ws, bundles);
                match view.bundle {
                    Some(_) => view,
                    None => bundle::open_view_marked(marker, *hour, ws, bundles).unwrap_or(view),
                }
            } else if start >= from {
                // Live ingest can append a window past `to` into the open hour; exclude only
                // snapshots extending past `to` so an older in-window snapshot can still serve.
                let has_oob_open = bundles.iter().any(|o| {
                    bundle::parse_name(&o.key).is_some_and(|name| {
                        name.kind == bundle::NameKind::Open
                            && name.unit == *hour
                            && open_bundle_end(start, &name) > to
                    })
                });
                let open_view = if has_oob_open {
                    let eligible: Vec<Object> = bundles
                        .iter()
                        .filter(|o| {
                            !bundle::parse_name(&o.key).is_some_and(|name| {
                                name.kind == bundle::NameKind::Open
                                    && name.unit == *hour
                                    && open_bundle_end(start, &name) > to
                            })
                        })
                        .cloned()
                        .collect();
                    bundle::open_view_marked(marker, *hour, ws, &eligible)
                } else {
                    bundle::open_view_marked(marker, *hour, ws, bundles)
                };
                open_view.unwrap_or_else(|| bundle::HourView {
                    bundle: None,
                    windows: ws.iter().map(|o| o.key.clone()).collect(),
                })
            } else {
                bundle::HourView {
                    bundle: None,
                    windows: ws.iter().map(|o| o.key.clone()).collect(),
                }
            };
            if let Some(key) = &view.bundle {
                let object = bundles.iter().find(|o| &o.key == key).expect("listed");
                let name = bundle::parse_name(key).expect("an hour bundle");
                // An open bundle ends with the last window it covers.
                let end = open_bundle_end(start, &name);
                if name.kind == bundle::NameKind::Open {
                    let uncovered: std::collections::BTreeSet<&str> =
                        view.windows.iter().map(String::as_str).collect();
                    let remaining_ws: Vec<Object> = ws
                        .iter()
                        .filter(|o| uncovered.contains(o.key.as_str()))
                        .cloned()
                        .collect();
                    // Guard disjointness against both the encoded end and every covered window.
                    let covered_max_end = ws
                        .iter()
                        .filter(|o| !uncovered.contains(o.key.as_str()))
                        .map(|o| summary_window_marked(marker, &o.key).expect("retained").1)
                        .max()
                        .unwrap_or(start);
                    let open_sub_from = from.max(end).max(covered_max_end);
                    let mut open_entries = vec![summary_entry(
                        "hour", object, start, end, name.rows, name.count,
                    )];
                    let open_sub = bundle::sub_views_marked(
                        marker,
                        *hour,
                        &remaining_ws,
                        bundles,
                        at,
                        open_sub_from,
                        to,
                    );
                    push_sub_view_entries(
                        &mut open_entries,
                        &open_sub,
                        &remaining_ws,
                        bundles,
                        marker,
                        from,
                        to,
                    );
                    let sub_only =
                        bundle::sub_views_marked(marker, *hour, ws, bundles, at, from, to);
                    let mut sub_entries = Vec::new();
                    push_sub_view_entries(
                        &mut sub_entries,
                        &sub_only,
                        ws,
                        bundles,
                        marker,
                        from,
                        to,
                    );
                    if sub_entries.len() < open_entries.len() {
                        files.extend(sub_entries);
                    } else {
                        files.extend(open_entries);
                    }
                } else {
                    files.push(summary_entry(
                        "hour", object, start, end, name.rows, name.count,
                    ));
                    let uncovered: std::collections::BTreeSet<&str> =
                        view.windows.iter().map(String::as_str).collect();
                    for object in ws.iter().filter(|o| uncovered.contains(o.key.as_str())) {
                        let (a, b, rows) =
                            summary_window_marked(marker, &object.key).expect("retained");
                        if a < to && b > from {
                            files.push(summary_entry("window", object, a, b, rows, 1));
                        }
                    }
                }
            } else {
                let sub_view = bundle::sub_views_marked(marker, *hour, ws, bundles, at, from, to);
                push_sub_view_entries(files, &sub_view, ws, bundles, marker, from, to);
            }
        }
    }
}

fn push_sub_view_entries(
    files: &mut Vec<Value>,
    sub_view: &super::bundle::SubView,
    ws: &[Object],
    bundles: &[Object],
    marker: &str,
    from: i64,
    to: i64,
) {
    use super::bundle;
    for (q_start, key) in &sub_view.bundles {
        let object = bundles.iter().find(|o| &o.key == key).expect("listed");
        let name = bundle::parse_name(key).expect("a sub bundle");
        files.push(summary_entry(
            "hour",
            object,
            *q_start,
            *q_start + bundle::QUARTER_S,
            name.rows,
            name.count,
        ));
    }
    let uncovered: std::collections::BTreeSet<&str> =
        sub_view.windows.iter().map(String::as_str).collect();
    for object in ws.iter().filter(|o| uncovered.contains(o.key.as_str())) {
        let (a, b, rows) = summary_window_marked(marker, &object.key).expect("retained");
        if a < to && b > from {
            files.push(summary_entry("window", object, a, b, rows, 1));
        }
    }
}

fn summary_entry(
    kind: &str,
    object: &Object,
    start: i64,
    end: i64,
    rows: u64,
    sources: usize,
) -> Value {
    json!({
        "key": object.key,
        "kind": kind,
        "start": rfc3339(start),
        "end": rfc3339(end),
        "size": object.size,
        "rows": rows,
        "sources": sources,
    })
}

/// A dataset with window summaries and `summary_bundle` hour and day bundles.
#[derive(Clone, Copy)]
struct SummaryKind {
    dataset: &'static str,
    /// File-name prefix of its window summaries.
    marker: &'static str,
    windows: fn(&str) -> String,
    /// Whether closed hours of its window listing come from Core Cache.
    cached: bool,
}

const REQUEST_SUMMARIES: SummaryKind = SummaryKind {
    dataset: "request",
    marker: "summary=",
    windows: |scope| super::summary::summary_prefix(scope, "request"),
    cached: true,
};

/// CMCD window summaries are merged losslessly, so their bundles carry no approximation.
const CMCD_SUMMARIES: SummaryKind = SummaryKind {
    dataset: "cmcd_summary",
    marker: "window=",
    windows: |scope| super::cmcd_summary::cmcd_summary_prefix(scope, "request"),
    cached: true,
};

/// RUM window summaries (`processed/rum/summary/`) and their hour/day bundles.
const RUM_SUMMARIES: SummaryKind = SummaryKind {
    dataset: "rum",
    marker: "summary=",
    windows: super::rum_summary::prefix,
    cached: true,
};

/// `GET /api/files?view=summary&from&to&cursor`: the fewest summary files that answer
/// `[from, to)` exactly. Per UTC day it lists the day's `summary_bundle` folder and its window
/// summaries, then returns the day bundle for a whole day inside the range when it covers
/// exactly that day's windows, else per hour inside the range its valid hour bundle plus the
/// windows written after it (or, without one, its valid open bundle plus the windows after its
/// prefix), and every other overlapping window summary. Pages end at hour
/// boundaries; `token` in the cursor is the `start-after` key of the next hour to list.
fn summary_files<R: Runtime>(
    runtime: &R,
    service: &Service,
    (from, to): (i64, i64),
    secret: &str,
    cursor: Option<&str>,
    started: Instant,
    (kind, allow_day): (SummaryKind, bool),
) -> Api {
    use super::bundle;
    let marker = kind.marker;
    let (mut day, mut token) = (0usize, None::<String>);
    if let Some(value) = cursor {
        let cursor = decode_cursor(secret.as_bytes(), value)?;
        if cursor.from != from
            || cursor.to != to
            || cursor.dataset != kind.dataset
            || cursor.view.as_deref() != Some("summary")
        {
            return Err((400, "Invalid cursor"));
        }
        day = cursor.day;
        token = cursor.token;
    }
    let (start_day, start_token) = (day, token.clone());
    let store = open(runtime, service, started)?;
    let scope = scope(service);
    let windows_root = (kind.windows)(&scope);
    let bundles_root = bundle::bundle_prefix(&scope, kind.dataset);
    let publication = rum_publication(&store, kind.dataset)?;
    let uncommitted = publication
        .as_ref()
        .and_then(super::RumPublication::uncommitted);
    if kind.dataset == super::rum::STREAM {
        let batch = rum_summary_files(
            &store,
            (&windows_root, &bundles_root, marker),
            (from, to),
            secret,
            (day, token),
            allow_day,
            publication.as_ref(),
            uncommitted.as_deref(),
        )?;
        verify_rum_publication(&store, publication)?;
        flush_hour_cache(runtime, batch.pending_hours);
        if let Some(ns) = bundle_list_ns(service, kind.dataset, &bundles_root) {
            for (at, bundles) in batch.pending_bundles {
                store_cached_bundle_list(
                    runtime,
                    service,
                    kind.dataset,
                    at,
                    &bundle_list_cache_key(&ns, at),
                    &bundles,
                );
            }
        }
        return Ok(batch.body);
    }
    let first_day = day_start(from - 3600);
    let last_day = day_start(to - 1);
    let day_count = usize::try_from((last_day - first_day) / 86_400 + 1).unwrap_or(0);
    let mut calls = runtime
        .admin_remaining_calls()
        .saturating_sub(2)
        .min(MAX_LIST_CALLS);
    let first_hour = (from - 3600) - (from - 3600).rem_euclid(3600);
    let last_hour = (to - 1) - (to - 1).rem_euclid(3600);
    let mut lister = open_lister(
        &store,
        kind.dataset,
        &windows_root,
        kind.cached,
        (first_hour, last_hour),
        &mut calls,
        publication.as_ref(),
    );
    let bundle_ns = bundle_list_ns(service, kind.dataset, &bundles_root);
    let mut used = 0;
    let mut files = Vec::new();
    let mut prefetched: std::collections::BTreeMap<usize, Result<(Vec<Object>, bool), String>> =
        Default::default();
    while day < day_count && files.len() < FILES_PAGE {
        if !prefetched.contains_key(&day) {
            if used + 2 > calls {
                break;
            }
            let max_prefetch = (calls.saturating_sub(used) / 2) as usize;
            let mut misses = Vec::new();
            for d in day..day_count.min(day + max_prefetch) {
                if prefetched.contains_key(&d) {
                    continue;
                }
                let at = first_day + d as i64 * 86_400;
                let cached = bundle_ns.as_deref().and_then(|ns| {
                    lookup_cached_bundle_list(runtime, &bundle_list_cache_key(ns, at))
                });
                match cached {
                    Some(bundles) => {
                        prefetched.insert(d, Ok((bundles, true)));
                    }
                    None => misses.push((d, at)),
                }
            }
            if !misses.is_empty() {
                prefetched.extend(fetch_bundle_days(
                    &store,
                    kind.dataset,
                    &bundles_root,
                    bundle_ns.as_deref(),
                    &misses,
                    &mut used,
                    calls,
                ));
            }
        } else if used + 1 > calls {
            break;
        }
        let at = first_day + day as i64 * 86_400;
        let (bundles, bundles_done) = prefetched
            .remove(&day)
            .expect("prefetched")
            .map_err(failure)?;
        if !bundles_done {
            break;
        }
        let whole_day = token.is_none();
        let mut pos = token.clone().unwrap_or_else(|| {
            if day == 0 {
                lister.start(first_hour)
            } else {
                lister.day_start(at)
            }
        });
        let (mut windows, mut windows_done) = (Vec::new(), false);
        while used < calls {
            let block = lister
                .next_block(at, &pos, last_hour, &mut used)
                .map_err(failure)?;
            windows.extend(block.objects);
            match block.next {
                Some(next) => pos = next,
                None => {
                    windows_done = true;
                    break;
                }
            }
        }
        windows.retain(|o| {
            summary_window_marked(marker, &o.key).is_some()
                && !super::uncommitted_rum_output(&o.key, uncommitted.as_deref())
        });
        // Blocks end at hour boundaries unless one hour fills a LIST page.
        let at_boundary = !windows_done && pos.ends_with('/') && Some(&pos) != token.as_ref();
        // An unfinished listing resolves only the hours before its last listed hour.
        let resume_hour = (!windows_done && !at_boundary)
            .then(|| {
                windows
                    .last()
                    .and_then(|o| summary_window_marked(marker, &o.key))
            })
            .flatten()
            .map(|(start, _, _)| start - start.rem_euclid(3600));
        if at_boundary {
            token = Some(pos);
        } else if !windows_done {
            let Some(hour) = resume_hour.filter(|h| {
                windows.first().is_some_and(|o| {
                    summary_window_marked(marker, &o.key)
                        .is_some_and(|(s, _, _)| s - s.rem_euclid(3600) < *h)
                })
            }) else {
                break;
            };
            windows.retain(|o| {
                summary_window_marked(marker, &o.key).is_some_and(|(s, _, _)| s < hour)
            });
            token = Some(format!("{windows_root}{}", super::hour_dir(hour)));
        }
        let mut hours: std::collections::BTreeMap<u32, Vec<Object>> = Default::default();
        for object in windows {
            let (start, _, _) = summary_window_marked(marker, &object.key).expect("retained");
            let hour = (start.rem_euclid(86_400) / 3600) as u32;
            hours.entry(hour).or_default().push(object);
        }
        push_day_summary_files(
            &mut files,
            at,
            (from, to),
            whole_day && windows_done && allow_day,
            &hours,
            &bundles,
            marker,
        );
        if windows_done {
            day += 1;
            token = None;
        }
    }
    if (day, &token) == (start_day, &start_token) {
        return Err((503, "Backend call budget exhausted; retry"));
    }
    let complete = day >= day_count;
    let next_cursor = if complete {
        Value::Null
    } else {
        json!(encode_cursor(
            secret.as_bytes(),
            &Cursor {
                from,
                to,
                day,
                token,
                dataset: kind.dataset.to_owned(),
                view: Some("summary".to_owned()),
                after: None,
                table: None,
            }
        )?)
    };
    verify_rum_publication(&store, publication)?;
    lister.finish(false);
    Ok(json!({
        "files": files,
        "next_cursor": next_cursor,
        "complete": complete,
        "approximate": if kind.dataset == "request" { summary_semantics() } else { Value::Null },
    }))
}

struct RumSummaryDay {
    day: usize,
    at: i64,
    whole_day: bool,
    bundle_prefix: String,
    bundle_objects: Vec<Object>,
    bundle_token: Option<String>,
    bundle_done: bool,
    bundle_err: Option<String>,
    windows_objects: Vec<Object>,
    windows_run: Option<HourRun>,
    windows_done: bool,
    windows_err: Option<String>,
}

struct RumSummaryBatch {
    body: Value,
    pending_hours: Vec<PendingHourCache>,
    pending_bundles: Vec<(i64, Vec<Object>)>,
}

#[allow(clippy::too_many_arguments)]
fn rum_summary_files<R: Runtime>(
    store: &Store<'_, R>,
    (windows_root, bundles_root, marker): (&str, &str, &str),
    (from, to): (i64, i64),
    secret: &str,
    (start_day, start_token): (usize, Option<String>),
    allow_day: bool,
    publication: Option<&super::RumPublication>,
    uncommitted: Option<&str>,
) -> Result<RumSummaryBatch, Failure> {
    let runtime = store.runtime;
    let first_day = day_start(from - 3600);
    let last_day = day_start(to - 1);
    let day_count = usize::try_from((last_day - first_day) / 86_400 + 1).unwrap_or(0);
    let calls = runtime
        .admin_remaining_calls()
        .saturating_sub(2)
        .min(MAX_LIST_CALLS);
    let first_hour = (from - 3600) - (from - 3600).rem_euclid(3600);
    let last_hour = (to - 1) - (to - 1).rem_euclid(3600);
    let window_cache = HourListCache::new(
        runtime,
        store.service,
        windows_root,
        (first_hour, last_hour),
        (
            store.service.rum.log_period,
            store.service.rum_retention_days,
        ),
        publication,
        format!("fla-manifest-{}", store.service.service_id),
        HOUR_LIST_CACHE_TTL,
    );
    let bundle_ns = bundle_list_ns(store.service, super::rum::STREAM, bundles_root);
    let mut days: std::collections::VecDeque<RumSummaryDay> = Default::default();
    let mut next_day = start_day;
    let (mut day, mut token) = (start_day, start_token.clone());
    let mut used = 0u32;
    let mut files = Vec::new();
    let mut pending_cache = Vec::new();
    let mut pending_bundles = Vec::new();

    let emit_day = |files: &mut Vec<Value>,
                    at: i64,
                    whole_day: bool,
                    mut windows: Vec<Object>,
                    bundles: &[Object]| {
        windows.retain(|o| {
            summary_window_marked(marker, &o.key).is_some()
                && !super::uncommitted_rum_output(&o.key, uncommitted)
        });
        let mut hours: std::collections::BTreeMap<u32, Vec<Object>> = Default::default();
        for object in windows {
            let (start, _, _) = summary_window_marked(marker, &object.key).expect("retained");
            let hour = (start.rem_euclid(86_400) / 3600) as u32;
            hours.entry(hour).or_default().push(object);
        }
        push_day_summary_files(files, at, (from, to), whole_day, &hours, bundles, marker);
    };

    while files.len() < FILES_PAGE {
        while let Some(front) = days.front() {
            if let Some(err) = front.bundle_err.clone() {
                return Err(failure(err));
            }
            if let Some(err) = front.windows_err.clone() {
                return Err(failure(err));
            }
            if !(front.bundle_done && front.windows_done) {
                break;
            }
            let front = days.pop_front().expect("checked");
            emit_day(
                &mut files,
                front.at,
                front.whole_day && allow_day,
                front.windows_objects,
                &front.bundle_objects,
            );
            day = front.day + 1;
            token = None;
            if files.len() >= FILES_PAGE {
                break;
            }
        }
        if files.len() >= FILES_PAGE {
            break;
        }
        let avail = calls.saturating_sub(used) as usize;
        let mut needed: usize = days
            .iter()
            .map(|d| usize::from(!d.bundle_done) + usize::from(!d.windows_done))
            .sum();
        while next_day < day_count {
            let at = first_day + next_day as i64 * 86_400;
            let cached_bundles = bundle_ns
                .as_deref()
                .and_then(|ns| lookup_cached_bundle_list(runtime, &bundle_list_cache_key(ns, at)));
            let bundle_cost = usize::from(cached_bundles.is_none());
            // Stop before probing window hours if even the uncached bundle day won't fit alongside
            // already-queued work.
            if needed + bundle_cost > avail && (!days.is_empty() || needed > 0) {
                break;
            }
            if bundle_cost > avail && needed == 0 && days.is_empty() {
                break;
            }
            let day_first_hour = if next_day == 0 { first_hour } else { at };
            let day_last_hour = last_hour.min(at + 86_400 - 3600);
            let day_token = (next_day == start_day)
                .then(|| start_token.clone())
                .flatten();
            let whole_day = day_token.is_none();
            let start_hour = day_token
                .as_deref()
                .and_then(|p| key_hour_under(windows_root, p))
                .unwrap_or(day_first_hour)
                .clamp(day_first_hour, day_last_hour);
            let (cached_windows, windows_run) = plan_day_prefix(
                runtime,
                windows_root,
                (start_hour, day_last_hour),
                day_token,
                window_cache.as_ref(),
                pending_cache.len() as u32,
            );
            let window_cost = usize::from(windows_run.is_some());
            if needed + bundle_cost + window_cost > avail && !days.is_empty() {
                // Avoid partially prefetching a later day that cannot finish in this round;
                // keep the earlier days complete and leave this day for the next cursor.
                break;
            }
            if bundle_cost + window_cost > avail && days.is_empty() {
                break;
            }
            let (bundle_objects, bundle_done) = match cached_bundles {
                Some(objs) => (objs, true),
                None => (Vec::new(), false),
            };
            let windows_done = windows_run.is_none();
            needed += bundle_cost + window_cost;
            days.push_back(RumSummaryDay {
                day: next_day,
                at,
                whole_day,
                bundle_prefix: format!("{bundles_root}{}", day_dir(at)),
                bundle_objects,
                bundle_token: None,
                bundle_done,
                bundle_err: None,
                windows_objects: cached_windows,
                windows_run,
                windows_done,
                windows_err: None,
            });
            next_day += 1;
            if bundle_cost + window_cost == 0 && days.len() == 1 {
                break;
            }
        }
        if days
            .front()
            .is_some_and(|d| d.bundle_done && d.windows_done)
        {
            continue;
        }
        if days.is_empty() && next_day >= day_count {
            break;
        }
        let avail = calls.saturating_sub(used) as usize;
        if avail == 0 {
            break;
        }
        let mut jobs: Vec<(usize, bool)> = Vec::new();
        for (idx, d) in days.iter().enumerate() {
            if !d.bundle_done && d.bundle_err.is_none() && jobs.len() < avail {
                jobs.push((idx, true));
            }
            if !d.windows_done && d.windows_err.is_none() && jobs.len() < avail {
                jobs.push((idx, false));
            }
        }
        if jobs.is_empty() {
            break;
        }
        let targets: Vec<(String, Option<&str>)> = jobs
            .iter()
            .map(|&(idx, is_bundle)| {
                let d = &days[idx];
                if is_bundle {
                    (d.bundle_prefix.clone(), None)
                } else {
                    run_list_target(
                        windows_root,
                        d.at,
                        d.windows_run.as_ref().expect("windows_run"),
                    )
                }
            })
            .collect();
        let reqs: Vec<super::storage::ListRequest<'_>> = targets
            .iter()
            .zip(&jobs)
            .map(
                |((prefix, start_after), &(idx, is_bundle))| super::storage::ListRequest {
                    prefix: prefix.as_str(),
                    start_after: *start_after,
                    token: is_bundle
                        .then(|| days[idx].bundle_token.as_deref())
                        .flatten(),
                    max_keys: 1000,
                    delimiter: None,
                },
            )
            .collect();
        let pages = store.list_many(&reqs);
        used += reqs.len() as u32;
        for ((idx, is_bundle), page) in jobs.into_iter().zip(pages) {
            let d = &mut days[idx];
            if is_bundle {
                match page {
                    Ok(page) => {
                        d.bundle_objects.extend(page.objects);
                        match page.next_token {
                            Some(next) => d.bundle_token = Some(next),
                            None => {
                                d.bundle_done = true;
                                pending_bundles.push((d.at, d.bundle_objects.clone()));
                            }
                        }
                    }
                    Err(err) => d.bundle_err = Some(err),
                }
            } else {
                match page {
                    Ok(page) => {
                        let run = d.windows_run.as_ref().expect("windows_run");
                        match process_run_page(
                            windows_root,
                            run,
                            page,
                            window_cache.as_ref(),
                            &mut pending_cache,
                        ) {
                            Ok((objects, next)) => {
                                d.windows_objects.extend(objects);
                                match next {
                                    Some(next_pos) => advance_run(
                                        windows_root,
                                        d.windows_run.as_mut().expect("windows_run"),
                                        next_pos,
                                    ),
                                    None => {
                                        d.windows_run = None;
                                        d.windows_done = true;
                                    }
                                }
                            }
                            Err(err) => d.windows_err = Some(err),
                        }
                    }
                    Err(err) => d.windows_err = Some(err),
                }
            }
        }
    }

    if files.len() < FILES_PAGE {
        if let Some(front) = days.pop_front() {
            if let Some(err) = front.bundle_err {
                return Err(failure(err));
            }
            if let Some(err) = front.windows_err {
                return Err(failure(err));
            }
            if front.bundle_done && !front.windows_done {
                let mut windows = front.windows_objects;
                windows.retain(|o| {
                    summary_window_marked(marker, &o.key).is_some()
                        && !super::uncommitted_rum_output(&o.key, uncommitted)
                });
                let pos = front
                    .windows_run
                    .as_ref()
                    .expect("unfinished windows_run")
                    .pos
                    .clone();
                let at_boundary = pos.ends_with('/') && Some(&pos) != token.as_ref();
                let resume_hour = (!at_boundary)
                    .then(|| {
                        windows
                            .last()
                            .and_then(|o| summary_window_marked(marker, &o.key))
                    })
                    .flatten()
                    .map(|(start, _, _)| start - start.rem_euclid(3600));
                if at_boundary {
                    token = Some(pos);
                    emit_day(&mut files, front.at, false, windows, &front.bundle_objects);
                } else if let Some(hour) = resume_hour.filter(|h| {
                    windows.first().is_some_and(|o| {
                        summary_window_marked(marker, &o.key)
                            .is_some_and(|(s, _, _)| s - s.rem_euclid(3600) < *h)
                    })
                }) {
                    windows.retain(|o| {
                        summary_window_marked(marker, &o.key).is_some_and(|(s, _, _)| s < hour)
                    });
                    token = Some(format!("{windows_root}{}", super::hour_dir(hour)));
                    emit_day(&mut files, front.at, false, windows, &front.bundle_objects);
                }
            }
        }
    }

    if (day, &token) == (start_day, &start_token) {
        return Err((503, "Backend call budget exhausted; retry"));
    }
    let complete = day >= day_count;
    let next_cursor = if complete {
        Value::Null
    } else {
        json!(encode_cursor(
            secret.as_bytes(),
            &Cursor {
                from,
                to,
                day,
                token,
                dataset: super::rum::STREAM.to_owned(),
                view: Some("summary".to_owned()),
                after: None,
                table: None,
            }
        )?)
    };
    Ok(RumSummaryBatch {
        body: json!({
            "files": files,
            "next_cursor": next_cursor,
            "complete": complete,
            "approximate": Value::Null,
        }),
        pending_hours: pending_cache,
        pending_bundles,
    })
}

fn token_from_cursor(
    secret: &[u8],
    query: &str,
    kind: &str,
    prefix: &str,
) -> Result<Option<String>, Failure> {
    let cursor = url::form_urlencoded::parse(query.as_bytes())
        .find(|(k, v)| k == "cursor" && !v.is_empty())
        .map(|(_, v)| v.into_owned());
    let Some(value) = cursor else {
        return Ok(None);
    };
    let cursor: TokenCursor =
        compute_common::crypto::unseal_json(secret, &value).map_err(|_| (400, "Invalid cursor"))?;
    if cursor.kind != kind || cursor.prefix != prefix {
        return Err((400, "Invalid cursor"));
    }
    Ok(Some(cursor.token))
}

fn next_token_cursor(
    secret: &[u8],
    kind: &str,
    prefix: &str,
    token: Option<String>,
) -> Result<Value, Failure> {
    let Some(token) = token else {
        return Ok(Value::Null);
    };
    let sealed = compute_common::crypto::seal_json(
        secret,
        &TokenCursor {
            kind: kind.into(),
            prefix: prefix.into(),
            token,
        },
    )
    .map_err(|_| (500, "Cursor"))?;
    Ok(json!(sealed))
}

fn signing_key(runtime: &impl Runtime) -> Result<String, Failure> {
    runtime
        .secret("session_key")
        .ok()
        .flatten()
        .filter(|s| !s.is_empty())
        .ok_or((503, "Signing key unavailable"))
}

const INGEST_FILES_PER_PAGE: usize = 10;
const INGEST_FILES_BYTE_BUDGET: usize = 128 * 1024;
const INGEST_FILES_ROW_BUDGET: usize = 5_000;
const INGEST_FILES_VCPU_BUDGET_MS: u64 = 80;
const OUTBOX_PAGES: usize = 5;

fn ingest_row_rank(row: &Value) -> (i64, i64, &str) {
    (
        row["state_version"].as_i64().unwrap_or(0),
        row["timestamp"].as_i64().unwrap_or(0),
        row["event_id"].as_str().unwrap_or_default(),
    )
}

fn fold_ingest_rows(
    decoded: Vec<Value>,
    known: &mut HashMap<String, [Value; 2]>,
    latest: &mut std::collections::BTreeMap<String, Value>,
) {
    for row in decoded {
        let Some(key) = row["raw_key"].as_str() else {
            continue;
        };
        let entry = known
            .entry(key.to_owned())
            .or_insert([Value::Null, Value::Null]);
        for (slot, source) in entry.iter_mut().zip(["rows", "raw_size"]) {
            if slot.is_null() && !row[source].is_null() {
                *slot = row[source].clone();
            }
        }
        let replace = match latest.get(key) {
            Some(current) => ingest_row_rank(&row) > ingest_row_rank(current),
            None => true,
        };
        if replace {
            latest.insert(key.to_owned(), row);
        }
    }
}

fn ingest_file_json(service: &Service, row: &Value) -> Option<Value> {
    let key = row["raw_key"].as_str()?;
    let start = raw_key_minute(key, &raw_prefix(service))?;
    let at = row["timestamp"]
        .as_i64()
        .map(|ms| rfc3339(ms.div_euclid(1000)));
    Some(json!({
        "key": key,
        "start": rfc3339(start),
        "end": rfc3339(start + 60),
        "size": row["raw_size"],
        "rows": row["rows"],
        "last_modified": at,
        "status": row["status"],
        "raw_deleted": row["raw_deleted"].as_bool().unwrap_or(false),
        "raw_deleted_at": row["raw_deleted_at"].as_i64().map(|ms| rfc3339(ms.div_euclid(1000))),
        "dataset": row["dataset"],
    }))
}

/// `GET /api/admin/ingested-files?cursor`: raw files with their latest `ingest_files` state.
/// Each page decodes archived `ingest_files` Parquet files in key (time) order within a bounded
/// byte/row/vCPU budget; the final page also folds in the unarchived outbox rows, which are the
/// newest. A raw key can recur on a later page with a newer state, so clients keep the last
/// occurrence. `complete` is true only on the last page.
pub fn ingested_files<R: Runtime>(
    runtime: &R,
    service: &Service,
    query: &str,
    started: Instant,
) -> Api {
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("api:ingested_files");
    }
    let secret = signing_key(runtime)?;
    let after = token_from_cursor(secret.as_bytes(), query, "ingested", "")?;
    let store = open(runtime, service, started)?;
    let root = dataset_root(service, "ops:ingest_files").ok_or((500, "Dataset"))?;
    let page = store
        .list(&root, after.as_deref(), None, INGEST_FILES_PER_PAGE, None)
        .map_err(failure)?;
    let cdn_key = runtime
        .secret("cdn_key")
        .ok()
        .flatten()
        .filter(|k| !k.is_empty())
        .ok_or((503, "CDN key unavailable"))?;
    let reader = Store {
        runtime,
        service,
        access_key: String::new(),
        secret_key: String::new(),
        started,
        vcpu_start: 0,
    };
    let mut known: HashMap<String, [Value; 2]> = HashMap::new();
    let mut latest: std::collections::BTreeMap<String, Value> = std::collections::BTreeMap::new();
    let mut skipped = 0u64;
    let mut decoded_objects = 0usize;
    let mut decoded_bytes = 0usize;
    let vcpu_start = runtime.vcpu_ms();
    let mut last_processed_key: Option<String> = None;
    let mut stopped_early = false;
    let relist = days_to_relist(&page.objects, after.is_some());
    let visible = visible_keys(&store, &page.objects, &relist, None)?;
    for object in page.objects {
        let compact = telemetry::compact::parse_compact_name(&object.key).is_some();
        if parse_processed(&object.key).is_none() && !compact {
            skipped += 1;
            last_processed_key = Some(object.key);
            continue;
        }
        if !visible.contains(&object.key) {
            last_processed_key = Some(object.key);
            continue;
        }
        if decoded_objects > 0
            && (decoded_bytes >= INGEST_FILES_BYTE_BUDGET
                || latest.len() >= INGEST_FILES_ROW_BUDGET
                || runtime.vcpu_ms().saturating_sub(vcpu_start) >= INGEST_FILES_VCPU_BUDGET_MS)
        {
            stopped_early = true;
            break;
        }
        let body = reader
            .get(&cdn_key, &object.key, CDN_READ_LIMIT)
            .map_err(failure)?;
        match body.and_then(|bytes| {
            let len = bytes.len();
            telemetry::schema::from_parquet(LogKind::IngestFiles, bytes)
                .ok()
                .map(|rows| (len, rows))
        }) {
            Some((len, decoded)) => {
                decoded_objects += 1;
                decoded_bytes += len;
                fold_ingest_rows(decoded, &mut known, &mut latest);
            }
            None => skipped += 1,
        }
        last_processed_key = Some(object.key);
    }
    let complete = !stopped_early && page.next_token.is_none();
    if complete {
        let mut cursor: Option<String> = None;
        for _ in 0..OUTBOX_PAGES {
            let live = telemetry::read_live(
                runtime,
                &service.service_id,
                LogKind::IngestFiles,
                None,
                Some(telemetry::MAX_PAGE),
                cursor.as_deref(),
            )
            .map_err(|_| (502, "Live log read failed"))?;
            fold_ingest_rows(live.rows, &mut known, &mut latest);
            cursor = live.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
    }
    let files: Vec<Value> = latest
        .values()
        .filter_map(|row| {
            let mut file = ingest_file_json(service, row)?;
            let inherited = row["raw_key"].as_str().and_then(|key| known.get(key));
            for (field, index) in [("rows", 0), ("size", 1)] {
                if file[field].is_null() {
                    file[field] = inherited.map_or(Value::Null, |values| values[index].clone());
                }
            }
            Some(file)
        })
        .collect();
    let next_after = if complete { None } else { last_processed_key };
    Ok(json!({
        "files": files,
        "skipped_objects": skipped,
        "next_cursor": next_token_cursor(secret.as_bytes(), "ingested", "", next_after)?,
        "complete": complete,
    }))
}

const TREE_PAGE: usize = 1000;
const MAX_TREE_PREFIX: usize = 256;

fn valid_tree_prefix(prefix: &str) -> bool {
    prefix.len() <= MAX_TREE_PREFIX
        && (prefix.is_empty() || prefix.ends_with('/'))
        && !prefix.starts_with('/')
        && !prefix.contains("..")
        && !prefix.contains("//")
        && prefix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'=' | b'/'))
}

/// `GET /api/admin/raw-tree` and `/api/admin/storage-tree?prefix&cursor`: one delimiter LIST of a
/// folder under the raw or Parquet root. `prefix` is relative to that root. Folders carry no size
/// because a delimiter LIST cannot know it.
pub fn tree<R: Runtime>(
    runtime: &R,
    service: &Service,
    query: &str,
    started: Instant,
    raw: bool,
) -> Api {
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller(if raw {
            "api:raw_tree"
        } else {
            "api:storage_tree"
        });
    }
    let kind = if raw { "raw-tree" } else { "storage-tree" };
    let pairs: Vec<(String, String)> = url::form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect();
    let find = |name: &str| {
        pairs
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    };
    let root = match (raw, find("dataset").as_deref()) {
        (true, None) => format!("{}raw/", scope(service)),
        (false, None) => format!("{}processed/", scope(service)),
        (false, Some("request")) => processed_prefix(service),
        (false, Some("rum")) => format!("{}processed/rum/", scope(service)),
        (false, Some("ops")) => format!("{}processed/ops/", scope(service)),
        _ => return Err((400, "Unknown dataset")),
    };
    let relative = find("prefix").unwrap_or_default();
    if !valid_tree_prefix(&relative) {
        return Err((400, "Invalid prefix"));
    }
    let secret = signing_key(runtime)?;
    let token = token_from_cursor(secret.as_bytes(), query, kind, &relative)?;
    let store = open(runtime, service, started)?;
    let full = format!("{root}{relative}");
    let page = store
        .list(&full, None, token.as_deref(), TREE_PAGE, Some("/"))
        .map_err(failure)?;
    let mut nodes = Vec::new();
    for dir in &page.prefixes {
        let Some(name) = dir.strip_prefix(&full).map(|n| n.trim_end_matches('/')) else {
            continue;
        };
        if relative.is_empty() && (name == "_inflight" || name == "_catalog") {
            continue;
        }
        nodes.push(json!({
            "name": name,
            "type": "directory",
            "prefix": format!("{relative}{name}/"),
        }));
    }
    for object in page.objects {
        let Some(name) = object.key.strip_prefix(&full) else {
            continue;
        };
        nodes.push(json!({
            "name": name,
            "type": "file",
            "key": object.key,
            "size": object.size,
            "mtime": object.last_modified,
            "rows": parse_processed(&object.key).and_then(|n| n.rows),
        }));
    }
    let complete = page.next_token.is_none();
    Ok(json!({
        "root": root,
        "prefix": relative,
        "nodes": nodes,
        "next_cursor": next_token_cursor(secret.as_bytes(), kind, &relative, page.next_token)?,
        "complete": complete,
    }))
}

pub fn valid_processed_key(service: &Service, key: &str) -> bool {
    let under_data = ["request", "rum", "ops", "summary", "summary_bundle"]
        .iter()
        .any(|root| key.starts_with(&format!("{}processed/{root}/", scope(service))))
        && key.ends_with(".parquet");
    let under_bloom =
        key.starts_with(&format!("{}processed/bloom/", scope(service))) && key.ends_with(".bf");
    key.len() <= MAX_KEY_BYTES
        && (under_data || under_bloom)
        && !key.contains("..")
        && !key.contains("//")
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'=' | b'/'))
}

/// `GET /api/file?key=`: where to stream one window, compact, summary or summary bundle file
/// from. The body isn't read here: it streams from the CDN path as the response is sent, with
/// the client's `range`, so no size cap applies.
pub fn file<R: Runtime>(
    runtime: &R,
    service: &Service,
    query: &str,
    range: Option<&str>,
) -> Result<crate::http::Upstream, Failure> {
    let key = file_key(service, query).ok_or((400, "key is required"))?;
    if !valid_processed_key(service, &key) {
        return Err((400, "key is outside this service's processed files"));
    }
    let cdn_key = runtime
        .secret("cdn_key")
        .ok()
        .flatten()
        .filter(|k| !k.is_empty())
        .ok_or((503, "CDN key unavailable"))?;
    Ok(crate::http::Upstream {
        service_id: service.service_id.clone(),
        key,
        cdn_key,
        range: range.map(str::to_owned),
        head_only: false,
    })
}

/// Extents and row totals belong to the same committed epoch as file discovery.
pub fn extents<R: Runtime>(runtime: &R, service: &Service, started: Instant) -> Api {
    extents_with_fresh(runtime, service, started, false)
}

/// Like [`extents`], but skips Core Cache lookup when `fresh` is true while still refreshing it.
pub fn extents_with_fresh<R: Runtime>(
    runtime: &R,
    service: &Service,
    _started: Instant,
    fresh: bool,
) -> Api {
    let cache_key = crate::admin::status_cache_key("log-extents", &service.service_id);
    if !fresh && cache_ops_remaining(runtime) > 2 {
        if let Ok(Some((body, _))) = runtime.core_cache_lookup(&cache_key) {
            if let Ok(cached) = serde_json::from_slice::<Value>(&body) {
                return Ok(cached);
            }
        }
    }
    let watermark = runtime.admin_get(super::WATERMARK_KEY).map_err(failure)?;
    let catalog =
        super::catalog::head(watermark.as_ref().map(|r| &r.value).unwrap_or(&Value::Null))
            .map_err(failure)?;
    let now_s = runtime.now() as i64;
    let statistics = catalog.statistics.values().collect::<Vec<_>>();
    let earliest_ts = statistics.iter().filter_map(|s| s.earliest).min();
    let latest_ts = statistics.iter().filter_map(|s| s.latest).max();
    let earliest_log_ts = statistics
        .iter()
        .filter_map(|s| s.earliest_log.or(s.earliest))
        .min();
    let latest_log_ts = statistics
        .iter()
        .filter_map(|s| {
            s.latest_log.or_else(|| {
                let end = s.latest?;
                let start = s.earliest.unwrap_or(end);
                Some(if start <= now_s {
                    end.min(now_s).max(start)
                } else {
                    end
                })
            })
        })
        .max();
    let total_rows = statistics.iter().map(|s| s.rows).sum::<u64>();
    let earliest = earliest_ts.map(rfc3339);
    let latest = latest_ts.map(rfc3339);
    let earliest_log_at = earliest_log_ts.map(rfc3339);
    let latest_log_at = latest_log_ts.map(rfc3339);
    let rows = earliest_ts.is_some().then_some(total_rows);
    let payload = json!({
        "configured": true,
        "earliest": earliest,
        "latest": latest,
        "earliest_log_at": earliest_log_at,
        "latest_log_at": latest_log_at,
        "total_rows": rows,
        "total_rows_partial": false,
        "catalog_generation": catalog.generation,
    });
    if cache_ops_remaining(runtime) > 2 {
        if let Ok(bytes) = serde_json::to_vec(&payload) {
            let surrogate = crate::admin::status_surrogate(&service.service_id);
            let _ = runtime.core_cache_put(
                &cache_key,
                &[surrogate.as_str()],
                crate::admin::STATUS_CACHE_TTL,
                bytes,
                Vec::new(),
            );
        }
    }
    Ok(payload)
}

const QUARANTINE_PAGE: u32 = 1000;
const QUARANTINE_GET_LIMIT: usize = 10;
const PURGE_LIST: u32 = 1000;
const PURGE_RECORDS: u32 = 8;
const PURGE_KEYS: usize = super::storage::DELETE_BATCH;
/// Calls kept free for the request's telemetry flush and the audit write.
pub const PURGE_RESERVE: u32 = 4;
const CONFIRM_TTL_S: u64 = 600;
const MAX_RECORD_ID: usize = 128;

fn state_failure(error: String) -> Failure {
    match error.as_str() {
        "backend_budget_exhausted" => (503, "Backend call budget exhausted; retry"),
        _ => (502, "State store request failed"),
    }
}

fn seal(secret: &[u8], value: &Value) -> Result<String, Failure> {
    compute_common::crypto::seal_json(secret, value).map_err(|_| (500, "Token"))
}

fn unseal(secret: &[u8], value: &str, invalid: Failure) -> Result<Value, Failure> {
    compute_common::crypto::unseal_json(secret, value).map_err(|_| invalid)
}

/// The committed watermark key: only raw objects at or below it can be purged, since anything
/// above it may still be listed and converted.
fn watermark_key<R: Runtime>(runtime: &R) -> Result<Option<String>, Failure> {
    Ok(runtime
        .admin_get(super::WATERMARK_KEY)
        .map_err(state_failure)?
        .and_then(|r| r.value["key"].as_str().map(str::to_owned)))
}

fn purgeable(service: &Service, key: &str, watermark: Option<&str>) -> bool {
    key.starts_with(&raw_prefix(service))
        && super::retention::safe_key(key, &scope(service))
        && watermark.is_some_and(|mark| key <= mark)
}

fn record_objects(record: &Value) -> Vec<Value> {
    record["objects"].as_array().cloned().unwrap_or_default()
}

fn quarantine_item(service: &Service, record: &Value, object: &Value, mark: Option<&str>) -> Value {
    let key = object["key"].as_str().unwrap_or_default();
    let first_seen = record["first_seen"]
        .as_i64()
        .filter(|s| *s > 0)
        .map(rfc3339);
    json!({
        "key": key,
        "record": record["run_id"],
        "status": object["status"],
        "reason": object["reason"],
        "size": object["size"],
        "attempts": object["attempts"],
        "first_seen": first_seen,
        "quarantined_at": record["at"].as_i64().map(rfc3339),
        "purgeable": purgeable(service, key, mark),
    })
}

/// `GET /api/admin/quarantine?cursor`: failed and quarantined raw objects of committed plans, one
/// bounded page of up to [`QUARANTINE_GET_LIMIT`] `ingest:quarantine:*` records at a time.
pub fn quarantine<R: Runtime>(runtime: &R, service: &Service, query: &str) -> Api {
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("api:quarantine");
    }
    let secret = signing_key(runtime)?;
    let raw_cursor = url::form_urlencoded::parse(query.as_bytes())
        .find(|(k, v)| k == "cursor" && !v.is_empty())
        .map(|(_, v)| v.into_owned());
    let (token, after) = match raw_cursor.as_deref() {
        Some(value) => {
            let claims = unseal(secret.as_bytes(), value, (400, "Invalid cursor"))?;
            if claims["kind"] != "quarantine"
                || !claims
                    .get("prefix")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .is_empty()
            {
                return Err((400, "Invalid cursor"));
            }
            (
                claims["token"]
                    .as_str()
                    .filter(|t| !t.is_empty())
                    .map(str::to_owned),
                claims["after"].as_str().map(str::to_owned),
            )
        }
        None => (None, None),
    };
    let page = runtime
        .kv_list(super::QUARANTINE_PREFIX, token.as_deref(), QUARANTINE_PAGE)
        .map_err(state_failure)?;
    let pending: Vec<&String> = page
        .keys
        .iter()
        .filter(|k| after.as_deref().is_none_or(|a| k.as_str() > a))
        .collect();
    let mark = watermark_key(runtime)?;
    let mut items = Vec::new();
    let mut stop: Option<String> = None;
    for (index, key) in pending.iter().enumerate() {
        if index >= QUARANTINE_GET_LIMIT {
            stop = index.checked_sub(1).map(|i| pending[i].to_string());
            break;
        }
        let Some(record) = runtime.admin_get(key).map_err(state_failure)? else {
            continue;
        };
        for object in record_objects(&record.value) {
            items.push(quarantine_item(
                service,
                &record.value,
                &object,
                mark.as_deref(),
            ));
        }
    }
    let next = match stop {
        Some(last_key) => Some(json!({"kind": "quarantine", "token": token, "after": last_key})),
        None => page
            .next_cursor
            .map(|t| json!({"kind": "quarantine", "token": t})),
    };
    let complete = next.is_none();
    Ok(json!({
        "items": items,
        "next_cursor": next.map(|c| seal(secret.as_bytes(), &c)).transpose()?,
        "complete": complete,
    }))
}

#[derive(Deserialize)]
struct PurgeRequest {
    target: String,
    #[serde(default)]
    record: Option<String>,
    #[serde(default)]
    confirm: Option<String>,
    #[serde(default)]
    cursor: Option<String>,
}

pub struct Purge {
    pub body: Value,
    /// Audit target text for a confirmed step.
    pub audit: Option<String>,
}

fn confirm_token(
    secret: &[u8],
    actor: &str,
    request: &PurgeRequest,
    exp: u64,
) -> Result<String, Failure> {
    seal(
        secret,
        &json!({"kind": "quarantine-purge", "actor": actor, "target": request.target,
            "record": request.record, "exp": exp}),
    )
}

/// `POST /api/admin/quarantine/purge {target: "all" | raw key, record?, confirm?, cursor?}`.
///
/// Without `confirm` it only issues a confirm token bound to the actor and target. With one, it
/// runs one bounded step: at most `PURGE_RECORDS` quarantine records and one `DeleteObjects`,
/// keeping [`PURGE_RESERVE`] calls free. It deletes only keys a quarantine record names, under
/// the raw prefix and at or below the watermark, so a purged object is never listed or ledgered
/// again. The raw delete comes before the record update, so a step cut short repeats safely.
pub fn quarantine_purge<R: Runtime>(
    runtime: &R,
    service: &Service,
    actor: &str,
    body: &[u8],
    buffer: &LogBuffer,
    started: Instant,
) -> Result<Purge, Failure> {
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller("api:quarantine_purge");
    }
    if crate::admin::reset::fencing(service) {
        return Err((409, "data_reset_in_progress"));
    }
    let request: PurgeRequest =
        serde_json::from_slice(body).map_err(|_| (400, "Invalid purge request"))?;
    let all = request.target == "all";
    let record_id = request.record.as_deref().unwrap_or_default();
    if !all
        && (record_id.is_empty()
            || record_id.len() > MAX_RECORD_ID
            || !record_id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
            || request.target.len() > 1024)
    {
        return Err((400, "Invalid purge request"));
    }
    let secret = signing_key(runtime)?;
    let now = runtime.now();
    let Some(confirm) = request.confirm.as_deref() else {
        let exp = now + CONFIRM_TTL_S;
        return Ok(Purge {
            body: json!({
                "status": "confirm_required",
                "confirm_token": confirm_token(secret.as_bytes(), actor, &request, exp)?,
                "expires_at": rfc3339(exp as i64),
            }),
            audit: None,
        });
    };
    let invalid = (400, "Invalid or expired confirmation");
    let claims = unseal(secret.as_bytes(), confirm, invalid)?;
    if claims["kind"] != "quarantine-purge"
        || claims["actor"] != actor
        || claims["target"] != request.target.as_str()
        || claims["record"] != json!(request.record)
        || claims["exp"].as_u64().is_none_or(|exp| exp < now)
    {
        return Err(invalid);
    }
    let resume = match request.cursor.as_deref().filter(|c| !c.is_empty()) {
        Some(cursor) => {
            let value = unseal(secret.as_bytes(), cursor, (400, "Invalid cursor"))?;
            if value["kind"] != "quarantine-purge" || value["target"] != request.target.as_str() {
                return Err((400, "Invalid cursor"));
            }
            Some(value)
        }
        None => None,
    };
    let store = open(runtime, service, started)?;
    let mark = watermark_key(runtime)?;
    let room = |need: u32| runtime.admin_remaining_calls() >= PURGE_RESERVE + need;
    let kv_room = |need: u32| crate::shell::kv_ops_remaining(runtime) >= PURGE_RESERVE + need;

    // (record key, generation, record value, keys chosen for deletion)
    let mut chosen: Vec<(String, String, Value, Vec<Value>)> = Vec::new();
    let mut skipped = 0u64;
    let mut next: Option<Value> = None;
    if all {
        let token = resume
            .as_ref()
            .and_then(|c| c["token"].as_str().map(str::to_owned));
        let after = resume
            .as_ref()
            .and_then(|c| c["after"].as_str().map(str::to_owned));
        if !kv_room(3) || !room(1) {
            return Err((503, "Backend call budget exhausted; retry"));
        }
        let page = runtime
            .kv_list(super::QUARANTINE_PREFIX, token.as_deref(), PURGE_LIST)
            .map_err(state_failure)?;
        let pending: Vec<&String> = page
            .keys
            .iter()
            .filter(|k| after.as_deref().is_none_or(|a| k.as_str() > a))
            .collect();
        // Set when the step stops inside the page: the last record fully handled.
        let mut stop: Option<Option<String>> = None;
        let mut keys = 0usize;
        for (index, key) in pending.iter().enumerate() {
            let previous = || {
                index
                    .checked_sub(1)
                    .map(|i| pending[i].to_string())
                    .or_else(|| after.clone())
            };
            // A get and an update per record in KV, plus the one DeleteObjects call.
            let next_records = chosen.len() as u32 + 1;
            if next_records > PURGE_RECORDS
                || index >= QUARANTINE_GET_LIMIT
                || !kv_room(2 * next_records)
                || !room(1)
                || keys >= PURGE_KEYS
            {
                stop = Some(previous());
                break;
            }
            let Some(record) = runtime.admin_get(key).map_err(state_failure)? else {
                continue;
            };
            let objects = record_objects(&record.value);
            let eligible: Vec<Value> = objects
                .iter()
                .filter(|o| {
                    purgeable(
                        service,
                        o["key"].as_str().unwrap_or_default(),
                        mark.as_deref(),
                    )
                })
                .cloned()
                .collect();
            skipped += (objects.len() - eligible.len()) as u64;
            let room_left = PURGE_KEYS - keys;
            let truncated = eligible.len() > room_left;
            let take: Vec<Value> = eligible.into_iter().take(room_left).collect();
            keys += take.len();
            chosen.push((key.to_string(), record.generation, record.value, take));
            if truncated {
                stop = Some(previous());
                break;
            }
        }
        next = match stop {
            Some(after) => Some(json!({"kind": "quarantine-purge", "target": "all",
                "token": token, "after": after})),
            None => page
                .next_cursor
                .map(|t| json!({"kind": "quarantine-purge", "target": "all", "token": t})),
        };
    } else {
        if !room(3) {
            return Err((503, "Backend call budget exhausted; retry"));
        }
        let key = format!("{}{record_id}", super::QUARANTINE_PREFIX);
        let record = runtime
            .admin_get(&key)
            .map_err(state_failure)?
            .ok_or((404, "Quarantined object not found"))?;
        let object = record_objects(&record.value)
            .into_iter()
            .find(|o| o["key"] == request.target.as_str())
            .ok_or((404, "Quarantined object not found"))?;
        if !purgeable(service, &request.target, mark.as_deref()) {
            return Err((409, "Object is not purgeable"));
        }
        chosen.push((key, record.generation, record.value, vec![object]));
    }

    let keys: Vec<String> = chosen
        .iter()
        .flat_map(|(_, _, _, take)| {
            take.iter()
                .filter_map(|o| o["key"].as_str().map(str::to_owned))
        })
        .collect();
    let outcome = if keys.is_empty() {
        Default::default()
    } else {
        store.delete_objects(&keys).map_err(failure)?
    };
    let deleted: std::collections::BTreeSet<&String> = outcome.deleted.iter().collect();
    let now_ms = now as i64 * 1000;
    let (mut purged, mut bytes) = (0u64, 0u64);
    for (key, generation, record, take) in &chosen {
        let mut gone = 0;
        for object in take {
            let raw = object["key"].as_str().unwrap_or_default();
            if !deleted.contains(&raw.to_owned()) {
                continue;
            }
            gone += 1;
            purged += 1;
            bytes += object["size"].as_u64().unwrap_or(0);
            write_log(
                runtime,
                buffer,
                WritableLogKind::IngestFiles,
                json!({
                    "run_id": record["run_id"], "dataset": "request", "raw_key": raw,
                    "raw_size": object["size"], "status": object["status"],
                    "reason": object["reason"], "state_version": 2, "raw_deleted": true,
                    "raw_deleted_at": now_ms,
                }),
            );
        }
        if gone == 0 {
            continue;
        }
        let remaining: Vec<Value> = record_objects(record)
            .into_iter()
            .filter(|o| !deleted.contains(&o["key"].as_str().unwrap_or_default().to_owned()))
            .collect();
        if remaining.is_empty() {
            runtime.kv_delete(key).map_err(state_failure)?;
        } else {
            let mut value = record.clone();
            value["objects"] = json!(remaining);
            runtime
                .admin_cas(key, Some(generation), &value)
                .map_err(state_failure)?;
        }
    }
    let failed = (keys.len() as u64).saturating_sub(purged);
    let complete = next.is_none();
    let target = if all { "all" } else { request.target.as_str() };
    Ok(Purge {
        body: json!({
            "status": if complete { "complete" } else { "partial" },
            "purged": purged,
            "bytes": bytes,
            "failed": failed,
            "skipped": skipped,
            "next_cursor": next.map(|c| seal(secret.as_bytes(), &c)).transpose()?,
            "confirm_token": if complete { None } else {
                Some(confirm_token(secret.as_bytes(), actor, &request, now + CONFIRM_TTL_S)?)
            },
            "complete": complete,
        }),
        audit: Some(format!("{target}: {purged} purged, {failed} failed")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::{
        ApiRequest, ApiResponse, DataReset, FosRequest, FosResponse, Record, ResetPhase,
    };
    use crate::ingest::{bump_manifest_gen, hour_dir, hour_floor, WATERMARK_KEY};
    use crate::setup::SetupStores;
    use crate::shell::{CoreCacheEntry, CoreCacheError, CACHE_OP_BUDGET};
    use std::cell::{Cell, RefCell};
    use std::collections::{BTreeMap, BTreeSet};

    struct MockRt {
        now: Cell<u64>,
        remaining_calls: Cell<u32>,
        kv: RefCell<BTreeMap<String, (u64, Value)>>,
        keys: RefCell<BTreeSet<String>>,
        truncated_prefix: RefCell<Option<String>>,
        page_cap: Cell<Option<usize>>,
        fail_prefix: RefCell<Option<String>>,
        cache: RefCell<BTreeMap<String, CoreCacheEntry>>,
        cache_tags: RefCell<BTreeMap<String, Vec<String>>>,
        cache_ttls: RefCell<BTreeMap<String, Duration>>,
        cache_ops: Cell<u32>,
        cache_lookups: Cell<u32>,
        cache_puts: Cell<u32>,
        list_prefixes: RefCell<Vec<String>>,
        fos_many_batches: RefCell<Vec<Vec<String>>>,
        kv_gets: RefCell<Vec<String>>,
        fresh_gets: RefCell<Vec<String>>,
        kv_list_limits: RefCell<Vec<u32>>,
        flip_rum_wm_on_fresh_get: Cell<u32>,
    }

    impl MockRt {
        fn new(now: u64) -> Self {
            Self {
                now: Cell::new(now),
                remaining_calls: Cell::new(100),
                kv: RefCell::new(BTreeMap::new()),
                keys: RefCell::new(BTreeSet::new()),
                truncated_prefix: RefCell::new(None),
                page_cap: Cell::new(None),
                fail_prefix: RefCell::new(None),
                cache: RefCell::new(BTreeMap::new()),
                cache_tags: RefCell::new(BTreeMap::new()),
                cache_ttls: RefCell::new(BTreeMap::new()),
                cache_ops: Cell::new(0),
                cache_lookups: Cell::new(0),
                cache_puts: Cell::new(0),
                list_prefixes: RefCell::new(Vec::new()),
                fos_many_batches: RefCell::new(Vec::new()),
                kv_gets: RefCell::new(Vec::new()),
                fresh_gets: RefCell::new(Vec::new()),
                kv_list_limits: RefCell::new(Vec::new()),
                flip_rum_wm_on_fresh_get: Cell::new(0),
            }
        }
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
            Ok(Some("secret-value-0123456789abcdef0123".into()))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            self.now.get()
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
            self.remaining_calls.get()
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            self.kv_gets.borrow_mut().push(key.to_owned());
            Ok(self.kv.borrow().get(key).map(|(g, v)| Record {
                generation: g.to_string(),
                value: v.clone(),
            }))
        }
        fn admin_get_fresh(&self, key: &str, _token: &str) -> Result<Option<Record>, String> {
            self.fresh_gets.borrow_mut().push(key.to_owned());
            let left = self.flip_rum_wm_on_fresh_get.get();
            if left > 0 && key == super::super::watermark_key(super::super::rum::STREAM) {
                if left == 1 {
                    self.kv.borrow_mut().insert(
                        key.to_owned(),
                        (2, json!({"manifest_gen": 4, "run_id": "rum-2"})),
                    );
                }
                self.flip_rum_wm_on_fresh_get.set(left - 1);
            }
            Ok(self.kv.borrow().get(key).map(|(g, v)| Record {
                generation: g.to_string(),
                value: v.clone(),
            }))
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<crate::shell::KvPage, String> {
            self.kv_list_limits.borrow_mut().push(limit);
            let mut matching: Vec<String> = self
                .kv
                .borrow()
                .keys()
                .filter(|k| k.starts_with(prefix))
                .cloned()
                .collect();
            if let Some(after) = cursor {
                matching.retain(|k| k.as_str() > after);
            }
            let next_cursor = if matching.len() > limit as usize {
                let last = matching[limit as usize - 1].clone();
                matching.truncate(limit as usize);
                Some(last)
            } else {
                None
            };
            Ok(crate::shell::KvPage {
                keys: matching,
                next_cursor,
            })
        }
        fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
            Ok(true)
        }
        fn admin_api(&self, _: ApiRequest<'_>) -> Result<ApiResponse, String> {
            Err("unused".into())
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            let params: BTreeMap<String, String> =
                url::form_urlencoded::parse(req.query.as_bytes())
                    .into_owned()
                    .collect();
            let prefix = params.get("prefix").cloned().unwrap_or_default();
            let token = params.get("continuation-token").map(String::as_str);
            let after = token.or_else(|| params.get("start-after").map(String::as_str));
            self.list_prefixes.borrow_mut().push(prefix.clone());
            if self
                .fail_prefix
                .borrow()
                .as_deref()
                .is_some_and(|p| prefix.starts_with(p))
            {
                return Err("list_http_500".into());
            }
            let mut matched: Vec<String> = self
                .keys
                .borrow()
                .iter()
                .filter(|key| key.starts_with(&prefix) && after.is_none_or(|a| key.as_str() > a))
                .cloned()
                .collect();
            let forced_truncated = self
                .truncated_prefix
                .borrow()
                .as_deref()
                .is_some_and(|p| prefix.starts_with(p));
            let next_token = if let Some(cap) = self.page_cap.get() {
                if matched.len() > cap {
                    matched.truncate(cap);
                    matched.last().cloned()
                } else if forced_truncated {
                    Some("next".to_owned())
                } else {
                    None
                }
            } else if forced_truncated {
                Some("next".to_owned())
            } else {
                None
            };
            let mut body = match next_token {
                Some(tok) => format!(
                    "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>{tok}</NextContinuationToken>"
                ),
                None => String::from("<ListBucketResult><IsTruncated>false</IsTruncated>"),
            };
            for key in matched {
                body.push_str(&format!(
                    "<Contents><Key>{key}</Key><Size>10</Size></Contents>"
                ));
            }
            body.push_str("</ListBucketResult>");
            Ok(FosResponse {
                status: 200,
                body: body.into_bytes(),
                cdn_cache: None,
                retry_after: None,
            })
        }
        fn admin_fos_etag(
            &self,
            req: FosRequest<'_>,
        ) -> Result<(FosResponse, Option<String>), String> {
            Ok((self.admin_fos(req)?, None))
        }
        fn admin_fos_many(
            &self,
            requests: Vec<FosRequest<'_>>,
        ) -> Vec<Result<FosResponse, String>> {
            let prefixes: Vec<String> = requests
                .iter()
                .map(|req| {
                    url::form_urlencoded::parse(req.query.as_bytes())
                        .find(|(k, _)| k == "prefix")
                        .map(|(_, v)| v.into_owned())
                        .unwrap_or_default()
                })
                .collect();
            self.fos_many_batches.borrow_mut().push(prefixes);
            requests
                .into_iter()
                .map(|req| self.admin_fos(req))
                .collect()
        }
        fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
            let doomed: Vec<String> = self
                .cache_tags
                .borrow()
                .iter()
                .filter(|(_, tags)| tags.iter().any(|t| t == surrogate))
                .map(|(k, _)| k.clone())
                .collect();
            for key in doomed {
                self.cache.borrow_mut().remove(&key);
                self.cache_tags.borrow_mut().remove(&key);
                self.cache_ttls.borrow_mut().remove(&key);
            }
            Ok(())
        }
        fn cache_ops(&self) -> u32 {
            self.cache_ops.get()
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.cache_ops.set(self.cache_ops.get() + 1);
            self.cache_lookups.set(self.cache_lookups.get() + 1);
            Ok(self.cache.borrow().get(key).cloned())
        }
        fn core_cache_replace(
            &self,
            key: &str,
            surrogate_keys: &[&str],
            ttl: Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.cache_ops.set(self.cache_ops.get() + 1);
            self.cache_puts.set(self.cache_puts.get() + 1);
            let prev = self.cache.borrow().get(key).cloned();
            self.cache.borrow_mut().insert(key.to_owned(), update(prev));
            self.cache_tags.borrow_mut().insert(
                key.to_owned(),
                surrogate_keys.iter().map(|s| (*s).to_owned()).collect(),
            );
            self.cache_ttls.borrow_mut().insert(key.to_owned(), ttl);
            Ok(())
        }
    }

    fn test_service() -> Service {
        serde_json::from_value(json!({
            "service_id": "svc-1",
            "name": "demo",
            "status": "active",
            "created_at": 1,
            "updated_at": 1,
            "config_version": 1,
            "logging_enabled": true,
            "logging_endpoint_name": "ep",
            "log_period": 60,
            "sample_rate": 100,
            "edge_only": false,
            "custom_condition": "",
            "fos_bucket": "bucket",
            "fos_prefix": "logs/",
            "fos_region": "us-east-1",
            "fos_endpoint": "us-east.object.fastlystorage.app",
            "log_fields": {},
            "field_limits": {},
            "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak",
            "fos_secret_key_ref": "sk",
            "owner": "owner",
            "bucket_adopted": true,
            "bucket_checked": true,
            "log_retention_days": 30,
            "rum_retention_days": 30,
            "rum": { "enabled": true, "log_period": 60 }
        }))
        .expect("service")
    }

    fn encode_query(from: i64, to: i64, dataset: &str) -> String {
        url::form_urlencoded::Serializer::new(String::new())
            .append_pair("dataset", dataset)
            .append_pair("view", "summary")
            .append_pair("from", &rfc3339(from))
            .append_pair("to", &rfc3339(to))
            .finish()
    }

    #[test]
    fn closed_cmcd_summary_hour_hits_cache_and_manifest_gen_bump_refreshes_it() {
        let now = 1_800_000_000u64;
        let hour = hour_floor(now as i64 - 3 * 3600);
        let rt = MockRt::new(now);
        let svc = test_service();
        let prefix = scope(&svc);
        let w1 = format!(
            "{prefix}processed/request/cmcd_summary/{}window={hour}-{}-r1-n5.parquet",
            hour_dir(hour),
            hour + 60
        );
        rt.keys.borrow_mut().insert(w1.clone());
        let query = encode_query(hour, hour + 3600, "cmcd_summary");

        let first = files(&rt, &svc, &query, Instant::now()).expect("first");
        assert_eq!(first["files"].as_array().unwrap().len(), 1);
        assert_eq!(first["files"][0]["key"], w1);

        rt.list_prefixes.borrow_mut().clear();
        let second = files(&rt, &svc, &query, Instant::now()).expect("second");
        assert_eq!(second["files"], first["files"]);
        assert!(rt.list_prefixes.borrow().is_empty());

        let w2 = format!(
            "{prefix}processed/request/cmcd_summary/{}window={}-{}-r2-n3.parquet",
            hour_dir(hour),
            hour + 60,
            hour + 120
        );
        rt.keys.borrow_mut().insert(w2.clone());
        let bumped = bump_manifest_gen(None, json!({"run_id": "late"}));
        rt.kv.borrow_mut().insert(WATERMARK_KEY.into(), (2, bumped));

        let third = files(&rt, &svc, &query, Instant::now()).expect("third");
        let keys: Vec<&str> = third["files"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|f| f["key"].as_str())
            .collect();
        assert_eq!(keys, vec![w1.as_str(), w2.as_str()]);
    }

    #[test]
    fn summary_bundle_day_list_caches_and_guards_corrupt_incomplete_reset_and_budget() {
        let now = 1_800_000_000u64;
        let hour = hour_floor(now as i64 - 3 * 3600);
        let day = day_start(hour);
        let svc = test_service();
        let prefix = scope(&svc);
        let bundles_root = super::super::bundle::bundle_prefix(&prefix, "cmcd_summary");
        let digest = Sha256::digest(format!("bucket\n{bundles_root}").as_bytes());
        let bundle_key = format!("fla-bundle-list:{}:{day}", hex::encode(&digest[..8]));
        let query = encode_query(hour, hour + 3600, "cmcd_summary");
        let w = format!(
            "{prefix}processed/request/cmcd_summary/{}window={hour}-{}-r1-n5.parquet",
            hour_dir(hour),
            hour + 60
        );

        let rt = MockRt::new(now);
        rt.keys.borrow_mut().insert(w.clone());
        let _ = files(&rt, &svc, &query, Instant::now()).expect("miss");
        assert!(rt.cache.borrow().contains_key(&bundle_key));
        assert_eq!(
            rt.cache_tags.borrow().get(&bundle_key).map(Vec::as_slice),
            Some(&[format!("fla-bundle-svc-1-cmcd_summary-{day}")][..])
        );
        assert_eq!(
            rt.cache_ttls.borrow().get(&bundle_key).copied(),
            Some(Duration::from_secs(480))
        );

        rt.list_prefixes.borrow_mut().clear();
        let _ = files(&rt, &svc, &query, Instant::now()).expect("hit");
        assert!(
            !rt.list_prefixes
                .borrow()
                .iter()
                .any(|p| p.starts_with(&bundles_root)),
            "expected bundle day list cache hit"
        );

        rt.cache
            .borrow_mut()
            .insert(bundle_key.clone(), (b"{corrupt".to_vec(), Vec::new()));
        rt.list_prefixes.borrow_mut().clear();
        let _ = files(&rt, &svc, &query, Instant::now()).expect("corrupt fallback");
        assert!(rt
            .list_prefixes
            .borrow()
            .iter()
            .any(|p| p.starts_with(&bundles_root)));

        let truncated = MockRt::new(now);
        truncated.keys.borrow_mut().insert(w.clone());
        truncated.remaining_calls.set(4);
        *truncated.truncated_prefix.borrow_mut() = Some(bundles_root.clone());
        assert!(matches!(
            files(&truncated, &svc, &query, Instant::now()),
            Err((503, _))
        ));
        assert!(!truncated.cache.borrow().contains_key(&bundle_key));

        let reset_rt = MockRt::new(now);
        reset_rt.keys.borrow_mut().insert(w.clone());
        let mut reset_svc = test_service();
        reset_svc.data_reset = Some(DataReset {
            job_id: "job-1".into(),
            reset_at: now,
            phase: ResetPhase::Fencing,
            started_at: now,
            actor: "tester".into(),
            rum_held: false,
        });
        let _ = files(&reset_rt, &reset_svc, &query, Instant::now()).expect("reset");
        assert!(!reset_rt.cache.borrow().contains_key(&bundle_key));
        reset_rt.list_prefixes.borrow_mut().clear();
        let _ = files(&reset_rt, &reset_svc, &query, Instant::now()).expect("reset repeat");
        assert!(reset_rt
            .list_prefixes
            .borrow()
            .iter()
            .any(|p| p.starts_with(&bundles_root)));

        let low_budget = MockRt::new(now);
        low_budget.keys.borrow_mut().insert(w);
        low_budget.cache_ops.set(CACHE_OP_BUDGET - 4);
        let _ = files(&low_budget, &svc, &query, Instant::now()).expect("low budget");
        assert_eq!(low_budget.cache_lookups.get(), 0);
        assert_eq!(low_budget.cache_puts.get(), 0);
        assert!(!low_budget.cache.borrow().contains_key(&bundle_key));
    }

    #[test]
    fn rum_summary_files_reuses_publication_and_verifies_before_caching() {
        let now = 1_800_000_000u64;
        let hour = hour_floor(now as i64 - 3 * 3600);
        let svc = test_service();
        let prefix = scope(&svc);
        let wm_rum = super::super::watermark_key(super::super::rum::STREAM);
        let pl_rum = super::super::plan_key(super::super::rum::STREAM);
        let w = format!(
            "{prefix}processed/rum/summary/{}summary={hour}-{}-r1-n5.parquet",
            hour_dir(hour),
            hour + 60
        );
        let query = encode_query(hour, hour + 3600, "rum");

        let rt = MockRt::new(now);
        rt.keys.borrow_mut().insert(w.clone());
        rt.kv.borrow_mut().insert(
            wm_rum.clone(),
            (1, json!({"manifest_gen": 3, "run_id": "rum-1"})),
        );
        let res = files(&rt, &svc, &query, Instant::now()).expect("rum summary");
        assert_eq!(res["files"].as_array().unwrap().len(), 1);
        assert!(rt.kv_gets.borrow().is_empty());
        assert_eq!(
            rt.fresh_gets.borrow().as_slice(),
            &[
                pl_rum.clone(),
                wm_rum.clone(),
                pl_rum.clone(),
                wm_rum.clone()
            ]
        );
        assert!(!rt.cache.borrow().is_empty());

        // Mid-LIST publication change returns 503 and does not populate Core Cache.
        let changed = MockRt::new(now);
        changed.keys.borrow_mut().insert(w);
        changed
            .kv
            .borrow_mut()
            .insert(wm_rum, (1, json!({"manifest_gen": 3, "run_id": "rum-1"})));
        changed.flip_rum_wm_on_fresh_get.set(2);
        let err = files(&changed, &svc, &query, Instant::now()).unwrap_err();
        assert_eq!(err.0, 503);
        assert!(changed
            .cache
            .borrow()
            .keys()
            .all(|k| !k.starts_with("fla-manifest:")));
    }

    #[test]
    fn rum_raw_closed_hours_hit_core_cache_with_short_ttl_and_no_browser_hint() {
        let now = 1_800_000_000u64;
        let hour = hour_floor(now as i64 - 3 * 3600);
        let svc = test_service();
        let prefix = scope(&svc);
        let wm_rum = super::super::watermark_key(super::super::rum::STREAM);
        let err_key = format!(
            "{prefix}processed/rum/client_errors/{}window={hour}-{}-r1-n2.parquet",
            hour_dir(hour),
            hour + 60
        );
        let vit_key = format!(
            "{prefix}processed/rum/client_vitals/{}window={hour}-{}-r1-n3.parquet",
            hour_dir(hour),
            hour + 60
        );
        let query = format!(
            "dataset=rum&view=raw&from={}&to={}",
            url::form_urlencoded::byte_serialize(rfc3339(hour).as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(rfc3339(hour + 3600).as_bytes())
                .collect::<String>(),
        );

        let rt = MockRt::new(now);
        rt.keys.borrow_mut().insert(err_key.clone());
        rt.keys.borrow_mut().insert(vit_key.clone());
        rt.kv
            .borrow_mut()
            .insert(wm_rum, (1, json!({"manifest_gen": 3, "run_id": "rum-1"})));
        let first = files(&rt, &svc, &query, Instant::now()).expect("first rum raw");
        assert_eq!(first["files"].as_array().unwrap().len(), 2);
        assert!(first.get("cache").is_none());
        let manifest_keys: Vec<String> = rt
            .cache
            .borrow()
            .keys()
            .filter(|k| k.starts_with("fla-manifest:"))
            .cloned()
            .collect();
        assert_eq!(manifest_keys.len(), 4, "{manifest_keys:?}");
        for key in &manifest_keys {
            assert_eq!(
                rt.cache_ttls.borrow().get(key).copied(),
                Some(Duration::from_secs(540))
            );
            let tags = rt.cache_tags.borrow().get(key).cloned().unwrap_or_default();
            assert!(
                tags == vec!["fla-rum-raw-svc-1-client_errors".to_owned()]
                    || tags == vec!["fla-rum-raw-svc-1-client_vitals".to_owned()],
                "unexpected tags for {key}: {tags:?}"
            );
        }

        rt.list_prefixes.borrow_mut().clear();
        let second = files(&rt, &svc, &query, Instant::now()).expect("cached rum raw");
        assert_eq!(second["files"].as_array().unwrap().len(), 2);
        assert!(second.get("cache").is_none());
        assert!(
            rt.list_prefixes.borrow().is_empty(),
            "expected zero FOS LISTs on cached closed RUM hours, got {:?}",
            rt.list_prefixes.borrow()
        );
    }

    #[test]
    fn rum_raw_batches_uncached_tables_and_days_and_caches_only_closed_hours() {
        let now = 1_800_000_000u64;
        let cur_hour = hour_floor(now as i64);
        let next_day = day_start(cur_hour);
        let closed_day = next_day - 86_400;
        let closed_h = closed_day + 22 * 3600;
        let next_h = next_day + 3600;
        let open_h = cur_hour;
        let unsettled_h = open_h - 3600;
        let from = closed_h + 3600;
        let to = open_h + 3600;
        let svc = test_service();
        let prefix = scope(&svc);
        let wm_rum = super::super::watermark_key(super::super::rum::STREAM);
        let err_root = format!("{prefix}processed/rum/{}/", super::super::rum::ERRORS);
        let vit_root = format!("{prefix}processed/rum/{}/", super::super::rum::VITALS);

        let err_closed = format!(
            "{err_root}{}window={next_h}-{}-r1-n2.parquet",
            hour_dir(next_h),
            next_h + 60
        );
        let err_open = format!(
            "{err_root}{}window={open_h}-{}-r2-n3.parquet",
            hour_dir(open_h),
            open_h + 60
        );
        let vit_closed = format!(
            "{vit_root}{}window={next_h}-{}-r1-n4.parquet",
            hour_dir(next_h),
            next_h + 60
        );
        let vit_open = format!(
            "{vit_root}{}window={open_h}-{}-r2-n5.parquet",
            hour_dir(open_h),
            open_h + 60
        );

        let rt = MockRt::new(now);
        rt.kv
            .borrow_mut()
            .insert(wm_rum, (1, json!({"manifest_gen": 9, "run_id": "rum-1"})));
        for k in [&err_closed, &err_open, &vit_closed, &vit_open] {
            rt.keys.borrow_mut().insert(k.clone());
        }

        let query = format!(
            "dataset=rum&view=raw&from={}&to={}",
            url::form_urlencoded::byte_serialize(rfc3339(from).as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(rfc3339(to).as_bytes()).collect::<String>(),
        );
        let first = files(&rt, &svc, &query, Instant::now()).expect("first batched raw");
        assert_eq!(first["complete"], true);
        assert!(first.get("cache").is_none());
        let first_keys: Vec<&str> = first["files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(
            first_keys,
            vec![
                err_closed.as_str(),
                err_open.as_str(),
                vit_closed.as_str(),
                vit_open.as_str()
            ]
        );
        let batches = rt.fos_many_batches.borrow().clone();
        assert_eq!(batches.len(), 1, "expected one parallel round: {batches:?}");
        assert_eq!(
            batches[0],
            vec![
                format!("{err_root}{}", day_dir(closed_day)),
                format!("{err_root}{}", day_dir(next_day)),
                format!("{vit_root}{}", day_dir(closed_day)),
                format!("{vit_root}{}", day_dir(next_day)),
            ]
        );
        assert!(
            rt.cache
                .borrow()
                .keys()
                .filter(|k| k.starts_with("fla-manifest:"))
                .all(|k| !k.ends_with(&format!(":{open_h}"))
                    && !k.ends_with(&format!(":{unsettled_h}"))),
            "open and unsettled hours must never be cached"
        );
        assert!(
            rt.cache
                .borrow()
                .keys()
                .any(|k| k.starts_with("fla-manifest:") && k.ends_with(&format!(":{next_h}"))),
            "closed hour must be cached"
        );
        for (key, ttl) in rt.cache_ttls.borrow().iter() {
            if key.starts_with("fla-manifest:") {
                assert_eq!(*ttl, Duration::from_secs(540));
            }
        }

        // Fresh request against strictly closed hours hits Core Cache with zero FOS LISTs.
        rt.cache_ops.set(0);
        rt.fos_many_batches.borrow_mut().clear();
        rt.list_prefixes.borrow_mut().clear();
        let closed_query = format!(
            "dataset=rum&view=raw&from={}&to={}",
            url::form_urlencoded::byte_serialize(rfc3339(next_h).as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(rfc3339(next_h + 3600).as_bytes())
                .collect::<String>(),
        );
        let cached_res = files(&rt, &svc, &closed_query, Instant::now()).expect("cached closed");
        assert_eq!(cached_res["complete"], true);
        assert_eq!(
            cached_res["files"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| f["key"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec![err_closed.as_str(), vit_closed.as_str()]
        );
        assert!(rt.fos_many_batches.borrow().is_empty());
        assert!(rt.list_prefixes.borrow().is_empty());

        // New files appearing in the unsettled hour are visible immediately, and once that hour
        // closes, a live query batches only the single open hour across both tables.
        let err_prev = format!(
            "{err_root}{}window={unsettled_h}-{}-r1-n1.parquet",
            hour_dir(unsettled_h),
            unsettled_h + 60
        );
        let vit_prev = format!(
            "{vit_root}{}window={unsettled_h}-{}-r1-n1.parquet",
            hour_dir(unsettled_h),
            unsettled_h + 60
        );
        rt.keys.borrow_mut().insert(err_prev.clone());
        rt.keys.borrow_mut().insert(vit_prev.clone());
        let live_query = format!(
            "dataset=rum&view=raw&from={}&to={}",
            url::form_urlencoded::byte_serialize(rfc3339(unsettled_h).as_bytes())
                .collect::<String>(),
            url::form_urlencoded::byte_serialize(rfc3339(to).as_bytes()).collect::<String>(),
        );
        rt.cache_ops.set(0);
        rt.fos_many_batches.borrow_mut().clear();
        let second = files(&rt, &svc, &live_query, Instant::now()).expect("unsettled+open live");
        assert_eq!(second["complete"], true);
        assert_eq!(
            second["files"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| f["key"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec![
                err_prev.as_str(),
                err_open.as_str(),
                vit_prev.as_str(),
                vit_open.as_str()
            ]
        );
        assert_eq!(
            *rt.fos_many_batches.borrow(),
            vec![vec![
                format!("{err_root}{}", day_dir(next_day)),
                format!("{vit_root}{}", day_dir(next_day)),
            ]]
        );

        // Advance clock 30 min so unsettled_h is now closed and cache it, then verify the next
        // request batches only open_h with exact single-hour prefixes.
        rt.now.set(now + 1800);
        rt.cache_ops.set(0);
        let _ = files(&rt, &svc, &live_query, Instant::now()).expect("cache newly closed hour");
        rt.cache_ops.set(0);
        rt.fos_many_batches.borrow_mut().clear();
        let third = files(&rt, &svc, &live_query, Instant::now()).expect("warm single open hour");
        assert_eq!(third["complete"], true);
        assert_eq!(third["files"], second["files"]);
        assert_eq!(
            *rt.fos_many_batches.borrow(),
            vec![vec![
                format!("{err_root}{}", hour_dir(open_h)),
                format!("{vit_root}{}", hour_dir(open_h)),
            ]]
        );
    }

    #[test]
    fn rum_raw_preserves_pagination_truncation_uncommitted_errors_and_publication_guard() {
        let now = 1_800_000_000u64;
        let h0 = hour_floor(now as i64 - 5 * 3600);
        let h1 = h0 + 3600;
        let svc = test_service();
        let prefix = scope(&svc);
        let wm_rum = super::super::watermark_key(super::super::rum::STREAM);
        let pl_rum = super::super::plan_key(super::super::rum::STREAM);
        let err_root = format!("{prefix}processed/rum/{}/", super::super::rum::ERRORS);
        let vit_root = format!("{prefix}processed/rum/{}/", super::super::rum::VITALS);
        let query = format!(
            "dataset=rum&view=raw&from={}&to={}",
            url::form_urlencoded::byte_serialize(rfc3339(h0).as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(rfc3339(h1 + 3600).as_bytes()).collect::<String>(),
        );

        // FILES_PAGE overflow (300 in h0 + 250 in h1 for errors, plus 5 in vitals) and S3 page
        // truncation (page_cap = 200) must return every file in exact order with no duplicates.
        let rt = MockRt::new(now);
        rt.page_cap.set(Some(200));
        rt.kv.borrow_mut().insert(
            wm_rum.clone(),
            (1, json!({"manifest_gen": 4, "run_id": "rum-1"})),
        );
        let mut expected = Vec::new();
        for i in 0..300 {
            let s = h0 + i;
            let k = format!(
                "{err_root}{}window={s}-{}-r1-n1.parquet",
                hour_dir(h0),
                s + 1
            );
            rt.keys.borrow_mut().insert(k.clone());
            expected.push(k);
        }
        for i in 0..250 {
            let s = h1 + i;
            let k = format!(
                "{err_root}{}window={s}-{}-r1-n1.parquet",
                hour_dir(h1),
                s + 1
            );
            rt.keys.borrow_mut().insert(k.clone());
            expected.push(k);
        }
        for i in 0..5 {
            let s = h0 + i;
            let k = format!(
                "{vit_root}{}window={s}-{}-r1-n1.parquet",
                hour_dir(h0),
                s + 1
            );
            rt.keys.borrow_mut().insert(k.clone());
            expected.push(k);
        }
        let mut got = Vec::new();
        let mut cursor = None::<String>;
        for _ in 0..10 {
            let q = match &cursor {
                Some(c) => format!(
                    "{query}&cursor={}",
                    url::form_urlencoded::byte_serialize(c.as_bytes()).collect::<String>()
                ),
                None => query.clone(),
            };
            let res = files(&rt, &svc, &q, Instant::now()).expect("raw page");
            got.extend(
                res["files"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|f| f["key"].as_str().unwrap().to_owned()),
            );
            if res["complete"] == true {
                cursor = None;
                break;
            }
            cursor = res["next_cursor"].as_str().map(str::to_owned);
        }
        assert!(cursor.is_none(), "expected pagination to finish");
        assert_eq!(got, expected);

        // Error on vitals returns 502 and writes zero cache entries.
        let failing = MockRt::new(now);
        failing.kv.borrow_mut().insert(
            wm_rum.clone(),
            (1, json!({"manifest_gen": 4, "run_id": "rum-1"})),
        );
        failing.keys.borrow_mut().insert(format!(
            "{err_root}{}window={h0}-{}-r1-n1.parquet",
            hour_dir(h0),
            h0 + 60
        ));
        *failing.fail_prefix.borrow_mut() = Some(vit_root.clone());
        assert_eq!(
            files(&failing, &svc, &query, Instant::now()).unwrap_err().0,
            502
        );
        assert!(failing.cache.borrow().is_empty());

        // Mid-LIST publication change returns 503 and writes zero cache entries.
        let changed = MockRt::new(now);
        changed.kv.borrow_mut().insert(
            wm_rum.clone(),
            (1, json!({"manifest_gen": 4, "run_id": "rum-1"})),
        );
        changed.keys.borrow_mut().insert(format!(
            "{err_root}{}window={h0}-{}-r1-n1.parquet",
            hour_dir(h0),
            h0 + 60
        ));
        changed.flip_rum_wm_on_fresh_get.set(2);
        assert_eq!(
            files(&changed, &svc, &query, Instant::now()).unwrap_err().0,
            503
        );
        assert!(changed.cache.borrow().is_empty());

        // Uncommitted plan outputs are filtered out and nothing is written to Core Cache.
        let in_flight = MockRt::new(now);
        in_flight
            .kv
            .borrow_mut()
            .insert(wm_rum, (1, json!({"manifest_gen": 4, "run_id": "rum-1"})));
        in_flight
            .kv
            .borrow_mut()
            .insert(pl_rum, (1, json!({"plan_id": "planx"})));
        let committed_k = format!(
            "{err_root}{}window={h0}-{}-rum1s1-n1.parquet",
            hour_dir(h0),
            h0 + 60
        );
        let uncommitted_k = format!(
            "{err_root}{}window={h0}-{}-planxs1-n1.parquet",
            hour_dir(h0),
            h0 + 60
        );
        in_flight.keys.borrow_mut().insert(committed_k.clone());
        in_flight.keys.borrow_mut().insert(uncommitted_k);
        let res = files(&in_flight, &svc, &query, Instant::now()).expect("in-flight raw");
        assert_eq!(
            res["files"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| f["key"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec![committed_k.as_str()]
        );
        assert!(in_flight.cache.borrow().is_empty());
    }

    #[test]
    fn rum_summary_batches_uncached_bundle_days_and_window_hours_in_one_round() {
        let now = 1_800_000_000u64;
        let d0 = day_start(now as i64 - 5 * 86_400);
        let d1 = d0 + 86_400;
        let from = d0 + 3600;
        let to = d1 + 7200;
        let svc = test_service();
        let prefix = scope(&svc);
        let wm_rum = super::super::watermark_key(super::super::rum::STREAM);
        let windows_root = super::super::rum_summary::prefix(&prefix);
        let bundles_root = super::super::bundle::bundle_prefix(&prefix, "rum");
        let w0 = format!(
            "{windows_root}{}summary={from}-{}-r1-n5.parquet",
            hour_dir(from),
            from + 60
        );
        let w1 = format!(
            "{windows_root}{}summary={}-{}-r1-n7.parquet",
            hour_dir(d1 + 3600),
            d1 + 3600,
            d1 + 3660
        );
        let rt = MockRt::new(now);
        rt.kv
            .borrow_mut()
            .insert(wm_rum, (1, json!({"manifest_gen": 6, "run_id": "rum-1"})));
        rt.keys.borrow_mut().insert(w0.clone());
        rt.keys.borrow_mut().insert(w1.clone());

        let query = encode_query(from, to, "rum");
        let first = files(&rt, &svc, &query, Instant::now()).expect("rum summary batched");
        assert_eq!(first["complete"], true);
        let got: Vec<&str> = first["files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(got, vec![w0.as_str(), w1.as_str()]);

        let batches = rt.fos_many_batches.borrow().clone();
        assert_eq!(batches.len(), 1, "expected one combined round: {batches:?}");
        assert_eq!(
            batches[0],
            vec![
                format!("{bundles_root}{}", day_dir(d0)),
                format!("{windows_root}{}", day_dir(d0)),
                format!("{bundles_root}{}", day_dir(d1)),
                format!("{windows_root}{}", day_dir(d1)),
            ]
        );
        for (key, ttl) in rt.cache_ttls.borrow().iter() {
            if key.starts_with("fla-bundle-list:") {
                assert_eq!(*ttl, Duration::from_secs(480));
            } else if key.starts_with("fla-manifest:") {
                assert_eq!(*ttl, Duration::from_secs(3600));
            }
        }

        // Second call hits both bundle day cache and closed-hour window cache with 0 FOS LISTs.
        rt.fos_many_batches.borrow_mut().clear();
        rt.list_prefixes.borrow_mut().clear();
        let second = files(&rt, &svc, &query, Instant::now()).expect("rum summary cached");
        assert_eq!(second["files"], first["files"]);
        assert!(rt.fos_many_batches.borrow().is_empty());
        assert!(rt.list_prefixes.borrow().is_empty());
    }

    #[test]
    fn rum_summary_preserves_pagination_truncation_errors_and_publication_guard() {
        let now = 1_800_000_000u64;
        let d0 = day_start(now as i64 - 4 * 86_400);
        let h0 = d0 + 3600;
        let h1 = h0 + 3600;
        let h2 = h1 + 3600;
        let svc = test_service();
        let prefix = scope(&svc);
        let wm_rum = super::super::watermark_key(super::super::rum::STREAM);
        let windows_root = super::super::rum_summary::prefix(&prefix);
        let bundles_root = super::super::bundle::bundle_prefix(&prefix, "rum");
        let query = encode_query(h0, h2 + 3600, "rum");

        // Tight budget with truncated window page emits only completed hours before the boundary
        // and sets cursor to the hour boundary.
        let rt = MockRt::new(now);
        rt.page_cap.set(Some(2));
        rt.remaining_calls.set(4); // calls = 2 (1 bundle + 1 window page)
        rt.kv.borrow_mut().insert(
            wm_rum.clone(),
            (1, json!({"manifest_gen": 2, "run_id": "rum-1"})),
        );
        let k0 = format!(
            "{windows_root}{}summary={h0}-{}-r1-n1.parquet",
            hour_dir(h0),
            h0 + 60
        );
        let k1 = format!(
            "{windows_root}{}summary={h1}-{}-r1-n1.parquet",
            hour_dir(h1),
            h1 + 60
        );
        let k2 = format!(
            "{windows_root}{}summary={h2}-{}-r1-n1.parquet",
            hour_dir(h2),
            h2 + 60
        );
        for k in [&k0, &k1, &k2] {
            rt.keys.borrow_mut().insert(k.clone());
        }
        let page1 = files(&rt, &svc, &query, Instant::now()).expect("partial summary page");
        assert_eq!(page1["complete"], false);
        assert_eq!(
            page1["files"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| f["key"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec![k0.as_str()]
        );
        let c1 = page1["next_cursor"].as_str().expect("next_cursor");
        let page2_q = format!(
            "{query}&cursor={}",
            url::form_urlencoded::byte_serialize(c1.as_bytes()).collect::<String>()
        );
        rt.remaining_calls.set(10);
        let page2 = files(&rt, &svc, &page2_q, Instant::now()).expect("page 2");
        assert_eq!(page2["complete"], true);
        assert_eq!(
            page2["files"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| f["key"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec![k1.as_str(), k2.as_str()]
        );

        // Truncated bundle day with insufficient budget returns 503 and does not cache bundle day.
        let trunc = MockRt::new(now);
        trunc.kv.borrow_mut().insert(
            wm_rum.clone(),
            (1, json!({"manifest_gen": 2, "run_id": "rum-1"})),
        );
        trunc.keys.borrow_mut().insert(k0.clone());
        trunc.remaining_calls.set(4);
        *trunc.truncated_prefix.borrow_mut() = Some(bundles_root);
        assert_eq!(
            files(&trunc, &svc, &query, Instant::now()).unwrap_err().0,
            503
        );
        assert!(trunc.cache.borrow().is_empty());

        // Window LIST failure returns 502 and writes zero cache entries.
        let fail = MockRt::new(now);
        fail.kv.borrow_mut().insert(
            wm_rum.clone(),
            (1, json!({"manifest_gen": 2, "run_id": "rum-1"})),
        );
        fail.keys.borrow_mut().insert(k0.clone());
        *fail.fail_prefix.borrow_mut() = Some(windows_root.clone());
        assert_eq!(
            files(&fail, &svc, &query, Instant::now()).unwrap_err().0,
            502
        );
        assert!(fail.cache.borrow().is_empty());

        // Mid-LIST publication change returns 503 and writes zero cache entries (including bundles).
        let changed = MockRt::new(now);
        changed.kv.borrow_mut().insert(
            wm_rum.clone(),
            (1, json!({"manifest_gen": 2, "run_id": "rum-1"})),
        );
        changed.keys.borrow_mut().insert(k0);
        changed.flip_rum_wm_on_fresh_get.set(2);
        assert_eq!(
            files(&changed, &svc, &query, Instant::now()).unwrap_err().0,
            503
        );
        assert!(changed.cache.borrow().is_empty());

        // Uncommitted plan outputs are filtered out and nothing is cached while in flight.
        let in_flight = MockRt::new(now);
        in_flight
            .kv
            .borrow_mut()
            .insert(wm_rum, (1, json!({"manifest_gen": 2, "run_id": "rum-1"})));
        in_flight.kv.borrow_mut().insert(
            super::super::plan_key(super::super::rum::STREAM),
            (1, json!({"plan_id": "planx"})),
        );
        let committed_s = format!(
            "{windows_root}{}summary={h0}-{}-rum1s1-n1.parquet",
            hour_dir(h0),
            h0 + 60
        );
        let uncommitted_s = format!(
            "{windows_root}{}summary={h0}-{}-planxs1-n1.parquet",
            hour_dir(h0),
            h0 + 60
        );
        in_flight.keys.borrow_mut().insert(committed_s.clone());
        in_flight.keys.borrow_mut().insert(uncommitted_s);
        let res = files(&in_flight, &svc, &query, Instant::now()).expect("in-flight summary");
        assert_eq!(
            res["files"]
                .as_array()
                .unwrap()
                .iter()
                .map(|f| f["key"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec![committed_s.as_str()]
        );
        assert!(in_flight
            .cache
            .borrow()
            .keys()
            .all(|k| !k.starts_with("fla-manifest:")));

        // Exhausted backend budget returns 503.
        let low = MockRt::new(now);
        low.remaining_calls.set(2);
        assert_eq!(
            files(&low, &svc, &query, Instant::now()).unwrap_err().0,
            503
        );
    }

    #[test]
    fn quarantine_lists_with_limit_1000_caps_gets_at_10_and_paginates_cleanly() {
        let now = 1_800_000_000u64;
        let rt = MockRt::new(now);
        let svc = test_service();
        for i in 0..25 {
            let key = format!("{}{i:02}", super::super::QUARANTINE_PREFIX);
            rt.kv.borrow_mut().insert(
                key,
                (
                    1,
                    json!({
                        "run_id": format!("r{i:02}"),
                        "at": now as i64,
                        "objects": [{"key": format!("raw/r{i:02}.gz"), "status": "quarantined", "reason": "bad", "size": 1, "attempts": 1}]
                    }),
                ),
            );
        }

        let mut all_records = Vec::new();
        let mut cursor: Option<String> = None;
        let mut page_sizes = Vec::new();
        loop {
            let query = cursor
                .as_deref()
                .map(|c| {
                    url::form_urlencoded::Serializer::new(String::new())
                        .append_pair("cursor", c)
                        .finish()
                })
                .unwrap_or_default();
            rt.kv_gets.borrow_mut().clear();
            let page = quarantine(&rt, &svc, &query).expect("quarantine page");
            let q_gets = rt
                .kv_gets
                .borrow()
                .iter()
                .filter(|k| k.starts_with(super::super::QUARANTINE_PREFIX))
                .count();
            assert!(
                q_gets <= QUARANTINE_GET_LIMIT,
                "got {q_gets} admin_get calls"
            );
            let items = page["items"].as_array().unwrap();
            page_sizes.push(items.len());
            for item in items {
                all_records.push(item["record"].as_str().unwrap().to_owned());
            }
            if page["complete"] == true {
                assert!(page["next_cursor"].is_null());
                break;
            }
            cursor = page["next_cursor"].as_str().map(str::to_owned);
        }
        assert_eq!(page_sizes, vec![10, 10, 5]);
        let expected: Vec<String> = (0..25).map(|i| format!("r{i:02}")).collect();
        assert_eq!(all_records, expected);
        assert!(rt.kv_list_limits.borrow().iter().all(|&l| l == 1000));

        // Legacy TokenCursor format stays accepted.
        let legacy = seal(
            b"secret-value-0123456789abcdef0123",
            &json!({"kind": "quarantine", "prefix": "", "token": format!("{}{}", super::super::QUARANTINE_PREFIX, "23")}),
        )
        .unwrap();
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("cursor", &legacy)
            .finish();
        let tail = quarantine(&rt, &svc, &query).expect("legacy cursor");
        assert_eq!(tail["complete"], true);
        assert_eq!(tail["items"].as_array().unwrap().len(), 1);
        assert_eq!(tail["items"][0]["record"], "r24");
    }

    #[test]
    fn quarantine_purge_requests_limit_1000_and_caps_missing_record_gets_at_10() {
        struct MissingPurgeRt {
            inner: MockRt,
        }
        impl SetupStores for MissingPurgeRt {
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
        impl Runtime for MissingPurgeRt {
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
            fn checks(&self, b: bool) -> Result<Value, String> {
                self.inner.checks(b)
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
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
                if key.starts_with(super::super::QUARANTINE_PREFIX) {
                    self.inner.kv_gets.borrow_mut().push(key.to_owned());
                    return Ok(None);
                }
                self.inner.admin_get(key)
            }
            fn kv_list(
                &self,
                prefix: &str,
                cursor: Option<&str>,
                limit: u32,
            ) -> Result<crate::shell::KvPage, String> {
                self.inner.kv_list(prefix, cursor, limit)
            }
        }

        let now = 1_800_000_000u64;
        let inner = MockRt::new(now);
        for i in 0..25 {
            inner.kv.borrow_mut().insert(
                format!("{}{i:02}", super::super::QUARANTINE_PREFIX),
                (1, json!({})),
            );
        }
        let rt = MissingPurgeRt { inner };
        let svc = test_service();
        let issued = quarantine_purge(
            &rt,
            &svc,
            "admin",
            br#"{"target":"all"}"#,
            &LogBuffer::new("svc-1", "req-1"),
            Instant::now(),
        )
        .unwrap();
        let confirm = issued.body["confirm_token"].as_str().unwrap().to_owned();
        let body = serde_json::to_vec(&json!({"target": "all", "confirm": confirm})).unwrap();
        let first = quarantine_purge(
            &rt,
            &svc,
            "admin",
            &body,
            &LogBuffer::new("svc-1", "req-1"),
            Instant::now(),
        )
        .unwrap();
        assert_eq!(*rt.inner.kv_list_limits.borrow(), vec![1000]);
        let q_gets = rt
            .inner
            .kv_gets
            .borrow()
            .iter()
            .filter(|k| k.starts_with(super::super::QUARANTINE_PREFIX))
            .count();
        assert_eq!(q_gets, QUARANTINE_GET_LIMIT);
        assert_eq!(first.body["complete"], false);
        let next_cursor = first.body["next_cursor"].as_str().unwrap().to_owned();
        let next_confirm = first.body["confirm_token"].as_str().unwrap().to_owned();
        rt.inner.kv_gets.borrow_mut().clear();
        let body2 = serde_json::to_vec(
            &json!({"target": "all", "confirm": next_confirm, "cursor": next_cursor}),
        )
        .unwrap();
        let second = quarantine_purge(
            &rt,
            &svc,
            "admin",
            &body2,
            &LogBuffer::new("svc-1", "req-1"),
            Instant::now(),
        )
        .unwrap();
        let q_keys: Vec<String> = rt
            .inner
            .kv_gets
            .borrow()
            .iter()
            .filter(|k| k.starts_with(super::super::QUARANTINE_PREFIX))
            .cloned()
            .collect();
        assert_eq!(q_keys.len(), QUARANTINE_GET_LIMIT);
        assert_eq!(q_keys[0], format!("{}10", super::super::QUARANTINE_PREFIX));
        assert_eq!(second.body["complete"], false);
    }

    #[test]
    fn ops_list_caches_first_page_with_purge_tag_and_bypasses_reset() {
        let now = 1_800_000_000u64;
        let from = (now as i64) - 3600;
        let to = now as i64;
        let day = day_dir(day_start(from));
        let hour = super::super::hour_dir(from);
        let start_min = from / 60;
        let end_min = start_min + 1;
        let svc = test_service();
        let key = format!(
            "{}processed/ops/api_telemetry/{day}{}window={start_min}-{end_min}-abc123-n2.parquet",
            super::super::scope(&svc),
            hour.strip_prefix(&day).unwrap_or(&hour)
        );
        let rt = MockRt::new(now);
        rt.keys.borrow_mut().insert(key.clone());
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("dataset", "ops:api_telemetry")
            .append_pair("from", &rfc3339(from))
            .append_pair("to", &rfc3339(to))
            .finish();

        let first = files(&rt, &svc, &query, Instant::now()).expect("first ops list");
        assert_eq!(first["files"].as_array().unwrap().len(), 1);
        assert_eq!(rt.list_prefixes.borrow().len(), 1);
        assert_eq!(rt.cache_puts.get(), 1);
        let cache_key = ops_list_cache_key(&svc, "ops:api_telemetry", from, to);
        assert_eq!(
            rt.cache_tags.borrow().get(&cache_key),
            Some(&vec!["fla-fos-ops-api_telemetry".to_owned()])
        );
        assert_eq!(
            rt.cache_ttls.borrow().get(&cache_key).copied(),
            Some(OPS_LIST_CACHE_TTL)
        );

        let second = files(&rt, &svc, &query, Instant::now()).expect("cached ops list");
        assert_eq!(second, first);
        assert_eq!(rt.list_prefixes.borrow().len(), 1);

        let mut reset_svc = svc;
        reset_svc.data_reset = Some(crate::admin::DataReset {
            job_id: "j1".into(),
            reset_at: now,
            phase: crate::admin::ResetPhase::Fencing,
            started_at: now,
            actor: "admin".into(),
            rum_held: false,
        });
        let third = files(&rt, &reset_svc, &query, Instant::now()).expect("reset ops list");
        assert_eq!(third["files"].as_array().unwrap().len(), 1);
        assert_eq!(rt.list_prefixes.borrow().len(), 2);
    }

    #[test]
    fn extents_caches_behind_status_surrogate_and_skips_errors() {
        let svc = test_service();
        let rt = MockRt::new(1_700_003_600);
        rt.kv.borrow_mut().insert(
            super::super::WATERMARK_KEY.into(),
            (
                1,
                json!({
                    "catalog": {
                        "version": super::super::catalog::VERSION,
                        "generation": 7,
                        "recent": [{"cursor": "svc1:7", "generation": 7}],
                        "statistics": {
                            "1700000000": {
                                "earliest": 1_700_000_000,
                                "latest": 1_700_000_120,
                                "rows": 42
                            }
                        }
                    }
                }),
            ),
        );

        let first = extents(&rt, &svc, Instant::now()).expect("first extents");
        assert_eq!(first["total_rows"], 42);
        assert_eq!(first["catalog_generation"], 7);
        assert_eq!(rt.kv_gets.borrow().len(), 1);
        assert_eq!(rt.cache_puts.get(), 1);

        let cache_key = crate::admin::status_cache_key("log-extents", &svc.service_id);
        let surrogate = crate::admin::status_surrogate(&svc.service_id);
        assert_eq!(
            rt.cache_tags.borrow().get(&cache_key),
            Some(&vec![surrogate])
        );
        assert_eq!(
            rt.cache_ttls.borrow().get(&cache_key).copied(),
            Some(crate::admin::STATUS_CACHE_TTL)
        );

        let second = extents(&rt, &svc, Instant::now()).expect("cached extents");
        assert_eq!(second, first);
        assert_eq!(rt.kv_gets.borrow().len(), 1);

        rt.cache.borrow_mut().remove(&cache_key);
        let third = extents(&rt, &svc, Instant::now()).expect("refreshed extents");
        assert_eq!(third, first);
        assert_eq!(rt.kv_gets.borrow().len(), 2);

        let err_rt = MockRt::new(1_700_003_600);
        err_rt.kv.borrow_mut().insert(
            super::super::WATERMARK_KEY.into(),
            (1, json!({"catalog": {"version": 999}})),
        );
        assert!(extents(&err_rt, &svc, Instant::now()).is_err());
        assert_eq!(err_rt.cache_puts.get(), 0);
    }

    #[test]
    fn summary_files_allow_day_zero_returns_hour_bundles_instead_of_day_bundle() {
        let now = 1_800_000_000u64;
        let day = day_start(now as i64 - 3 * 86_400);
        let svc = test_service();
        let prefix = scope(&svc);
        let windows_root = super::super::cmcd_summary::cmcd_summary_prefix(&prefix, "request");
        let bundles_root = super::super::bundle::bundle_prefix(&prefix, "cmcd_summary");
        let h0 = day;
        let h1 = day + 3600;
        let w0 = format!(
            "{windows_root}{}window={h0}-{}-r1-n5.parquet",
            hour_dir(h0),
            h0 + 60
        );
        let w1 = format!(
            "{windows_root}{}window={h1}-{}-r1-n3.parquet",
            hour_dir(h1),
            h1 + 60
        );
        let hb0 =
            super::super::bundle::hour_bundle_key(&bundles_root, h0, std::slice::from_ref(&w0));
        let hb1 =
            super::super::bundle::hour_bundle_key(&bundles_root, h1, std::slice::from_ref(&w1));
        let db =
            super::super::bundle::day_bundle_key(&bundles_root, day, &[hb0.clone(), hb1.clone()]);

        let rt = MockRt::new(now);
        for key in [w0, w1, hb0.clone(), hb1.clone(), db.clone()] {
            rt.keys.borrow_mut().insert(key);
        }

        let default_query = encode_query(day, day + 86_400, "cmcd_summary");
        let default_res = files(&rt, &svc, &default_query, Instant::now()).expect("default");
        let default_files = default_res["files"].as_array().unwrap();
        assert_eq!(default_files.len(), 1);
        assert_eq!(default_files[0]["kind"], "day");
        assert_eq!(default_files[0]["key"], db);

        let no_day_query = format!("{default_query}&allow_day=0");
        let no_day_res = files(&rt, &svc, &no_day_query, Instant::now()).expect("allow_day=0");
        let no_day_keys: Vec<&str> = no_day_res["files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(no_day_keys, vec![hb0.as_str(), hb1.as_str()]);
        assert!(no_day_keys.iter().all(|k| k.contains("hour_bundle=")));
        assert!(no_day_keys.iter().all(|k| !k.contains("day_bundle=")));

        let explicit_day_query = format!("{default_query}&allow_day=1");
        let explicit_day_res =
            files(&rt, &svc, &explicit_day_query, Instant::now()).expect("allow_day=1");
        let explicit_day_files = explicit_day_res["files"].as_array().unwrap();
        assert_eq!(explicit_day_files.len(), 1);
        assert_eq!(explicit_day_files[0]["key"], db);
    }

    #[test]
    fn request_summary_bundle_list_hits_core_cache_and_invalidates_on_purge() {
        let now = 1_800_000_000u64;
        let hour = hour_floor(now as i64 - 3 * 3600);
        let day = day_start(hour);
        let svc = test_service();
        let prefix = scope(&svc);
        let windows_root = super::super::summary::summary_prefix(&prefix, "request");
        let bundles_root = super::super::bundle::bundle_prefix(&prefix, "request");
        let digest = Sha256::digest(format!("bucket\n{bundles_root}").as_bytes());
        let bundle_key = format!("fla-bundle-list:{}:{day}", hex::encode(&digest[..8]));
        let raw_key = format!(
            "{}processed/request/{}window={hour}-{}-r1-n5.parquet",
            prefix,
            hour_dir(hour),
            hour + 60
        );
        let w = format!(
            "{windows_root}{}summary={hour}-{}-r1-n5.parquet",
            hour_dir(hour),
            hour + 60
        );
        let secret = "secret-value-0123456789abcdef0123";

        let rt = MockRt::new(now);
        rt.keys.borrow_mut().insert(w.clone());
        let first = summary_files(
            &rt,
            &svc,
            (hour, hour + 3600),
            secret,
            None,
            Instant::now(),
            (REQUEST_SUMMARIES, true),
        )
        .expect("first request summary");
        assert_eq!(first["files"].as_array().unwrap().len(), 1);
        assert!(rt.cache.borrow().contains_key(&bundle_key));
        let surrogate =
            super::super::bundle::bundle_list_surrogate(&svc.service_id, "request", day);
        assert_eq!(
            rt.cache_tags.borrow().get(&bundle_key).map(Vec::as_slice),
            Some(&[surrogate.clone()][..])
        );

        rt.list_prefixes.borrow_mut().clear();
        let second = summary_files(
            &rt,
            &svc,
            (hour, hour + 3600),
            secret,
            None,
            Instant::now(),
            (REQUEST_SUMMARIES, true),
        )
        .expect("cached request summary");
        assert_eq!(second["files"], first["files"]);
        assert!(
            !rt.list_prefixes
                .borrow()
                .iter()
                .any(|p| p.starts_with(&bundles_root)),
            "expected request bundle day list cache hit"
        );

        // Inline summaries reuse the exact same cached day-bundle listing.
        rt.list_prefixes.borrow_mut().clear();
        let store = open(&rt, &svc, Instant::now()).expect("store");
        let inline_res = inline_summary_files(
            &store,
            (hour, hour + 3600),
            &[Object {
                key: raw_key,
                size: 10,
                last_modified: None,
            }],
            None,
        )
        .expect("inline hit");
        assert_eq!(Value::Array(inline_res), first["files"]);
        assert!(!rt
            .list_prefixes
            .borrow()
            .iter()
            .any(|p| p.starts_with(&bundles_root)));

        // Purging the request bundle surrogate invalidates Core Cache and forces a fresh LIST.
        rt.core_cache_purge(&surrogate).expect("purge");
        assert!(!rt.cache.borrow().contains_key(&bundle_key));
        rt.list_prefixes.borrow_mut().clear();
        let third = summary_files(
            &rt,
            &svc,
            (hour, hour + 3600),
            secret,
            None,
            Instant::now(),
            (REQUEST_SUMMARIES, true),
        )
        .expect("after purge");
        assert_eq!(third["files"], first["files"]);
        assert!(rt
            .list_prefixes
            .borrow()
            .iter()
            .any(|p| p.starts_with(&bundles_root)));
    }

    #[test]
    fn summary_files_and_inline_list_uncached_bundle_days_in_one_parallel_round() {
        let now = 1_800_000_000u64;
        let d0 = day_start(now as i64 - 5 * 86_400);
        let d1 = d0 + 86_400;
        let d2 = d1 + 86_400;
        let from = d0 + 3600;
        let to = d2 + 86_400;
        let svc = test_service();
        let prefix = scope(&svc);
        let windows_root = super::super::summary::summary_prefix(&prefix, "request");
        let cmcd_windows_root = super::super::cmcd_summary::cmcd_summary_prefix(&prefix, "request");
        let bundles_root = super::super::bundle::bundle_prefix(&prefix, "request");
        let cmcd_bundles_root = super::super::bundle::bundle_prefix(&prefix, "cmcd_summary");
        let mut expected_prefixes = Vec::new();
        let mut expected_cmcd_prefixes = Vec::new();
        let mut expected_keys = Vec::new();
        let rt_summary = MockRt::new(now);
        let rt_inline = MockRt::new(now);
        let rt_cmcd = MockRt::new(now);
        let mut raw_objects = Vec::new();
        for day in [d0, d1, d2] {
            expected_prefixes.push(format!("{bundles_root}{}", day_dir(day)));
            expected_cmcd_prefixes.push(format!("{cmcd_bundles_root}{}", day_dir(day)));
            let h = day + 3600;
            let w = format!(
                "{windows_root}{}summary={h}-{}-r1-n5.parquet",
                hour_dir(h),
                h + 60
            );
            let cw = format!(
                "{cmcd_windows_root}{}window={h}-{}-r1-n5.parquet",
                hour_dir(h),
                h + 60
            );
            let raw = format!(
                "{prefix}processed/request/{}window={h}-{}-r1-n5.parquet",
                hour_dir(h),
                h + 60
            );
            rt_summary.keys.borrow_mut().insert(w.clone());
            rt_inline.keys.borrow_mut().insert(w.clone());
            rt_cmcd.keys.borrow_mut().insert(cw);
            raw_objects.push(Object {
                key: raw,
                size: 10,
                last_modified: None,
            });
            expected_keys.push(w);
        }

        let secret = "secret-value-0123456789abcdef0123";
        let summary_res = summary_files(
            &rt_summary,
            &svc,
            (from, to),
            secret,
            None,
            Instant::now(),
            (REQUEST_SUMMARIES, true),
        )
        .expect("summary");
        let summary_keys: Vec<&str> = summary_res["files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(
            summary_keys,
            expected_keys.iter().map(String::as_str).collect::<Vec<_>>()
        );
        assert_eq!(
            *rt_summary.fos_many_batches.borrow(),
            vec![expected_prefixes.clone()]
        );

        let cmcd_query = encode_query(from, to, "cmcd_summary");
        let cmcd_res = files(&rt_cmcd, &svc, &cmcd_query, Instant::now()).expect("cmcd");
        assert_eq!(cmcd_res["files"].as_array().unwrap().len(), 3);
        assert_eq!(
            *rt_cmcd.fos_many_batches.borrow(),
            vec![expected_cmcd_prefixes]
        );

        let store_inline = open(&rt_inline, &svc, Instant::now()).expect("store");
        let inline_res =
            inline_summary_files(&store_inline, (from, to), &raw_objects, None).expect("inline");
        let inline_keys: Vec<&str> = inline_res
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(inline_keys, summary_keys);
        assert_eq!(
            *rt_inline.fos_many_batches.borrow(),
            vec![expected_prefixes]
        );

        // Tight budget (remaining=8 -> calls=6 -> Lister reserves 2 -> calls=4) with 4 uncached
        // days prefetches at most calls / 2 = 2 days so day 0's window listing is never starved
        // into a 503.
        let d3 = d2 + 86_400;
        let rt_tight = MockRt::new(now);
        rt_tight.remaining_calls.set(8);
        for day in [d0, d1, d2, d3] {
            let h = day + 3600;
            let w = format!(
                "{windows_root}{}summary={h}-{}-r1-n5.parquet",
                hour_dir(h),
                h + 60
            );
            rt_tight.keys.borrow_mut().insert(w);
        }
        let tight_res = summary_files(
            &rt_tight,
            &svc,
            (from, d3 + 86_400),
            secret,
            None,
            Instant::now(),
            (REQUEST_SUMMARIES, true),
        )
        .expect("tight page 1");
        assert_eq!(tight_res["complete"], false);
        assert!(tight_res["next_cursor"].is_string());
        assert_eq!(
            rt_tight.fos_many_batches.borrow().len(),
            1,
            "expected one bounded parallel prefetch round"
        );
        assert_eq!(rt_tight.fos_many_batches.borrow()[0].len(), 2);
    }

    #[test]
    fn hour_files_inline_summaries_reuses_stream_state_and_tags_bundle_days_individually() {
        let now = 1_800_000_000u64;
        let d1 = day_start(now as i64 - 2 * 86_400);
        let d0 = d1 - 86_400;
        let from = d0 + 3600;
        let to = d1 + 7200;
        let svc = test_service();
        let prefix = scope(&svc);
        let raw_root = processed_prefix(&svc);
        let windows_root = super::super::summary::summary_prefix(&prefix, "request");
        let bundles_root = super::super::bundle::bundle_prefix(&prefix, "request");
        let digest = Sha256::digest(format!("bucket\n{bundles_root}").as_bytes());
        let ns = hex::encode(&digest[..8]);

        let rt = MockRt::new(now);
        rt.kv.borrow_mut().insert(
            WATERMARK_KEY.into(),
            (1, json!({"manifest_gen": 3, "run_id": "r-ok"})),
        );
        rt.kv.borrow_mut().insert(
            super::super::PLAN_KEY.into(),
            (1, json!({"plan_id": "r-ok"})),
        );
        for day in [d0, d1] {
            let h = day + 3600;
            rt.keys.borrow_mut().insert(format!(
                "{raw_root}{}window={h}-{}-r1-n5.parquet",
                hour_dir(h),
                h + 60
            ));
            rt.keys.borrow_mut().insert(format!(
                "{windows_root}{}summary={h}-{}-r1-n5.parquet",
                hour_dir(h),
                h + 60
            ));
        }

        let store = open(&rt, &svc, Instant::now()).expect("store");
        let (page, _) = hour_files(
            &store,
            (&raw_root, "request", None, None),
            (from, to),
            (0, None),
            b"secret-value-0123456789abcdef0123",
            true,
            (FILES_PAGE, MAX_LIST_CALLS),
            None,
        )
        .expect("hour_files with inline summaries");
        assert_eq!(page["complete"], true);
        assert_eq!(page["summary_files"].as_array().unwrap().len(), 2);

        let wm_reads = rt
            .kv_gets
            .borrow()
            .iter()
            .filter(|k| k.as_str() == WATERMARK_KEY)
            .count();
        let plan_reads = rt
            .kv_gets
            .borrow()
            .iter()
            .filter(|k| k.as_str() == super::super::PLAN_KEY)
            .count();
        assert_eq!(wm_reads, 1, "inline_summary_files must reuse WATERMARK_KEY");
        assert_eq!(plan_reads, 1, "inline_summary_files must reuse PLAN_KEY");

        let key_d0 = bundle_list_cache_key(&ns, d0);
        let key_d1 = bundle_list_cache_key(&ns, d1);
        let tag_d0 = super::super::bundle::bundle_list_surrogate(&svc.service_id, "request", d0);
        let tag_d1 = super::super::bundle::bundle_list_surrogate(&svc.service_id, "request", d1);
        assert_ne!(tag_d0, tag_d1);
        assert_eq!(
            rt.cache_tags.borrow().get(&key_d0).map(Vec::as_slice),
            Some(&[tag_d0.clone()][..])
        );
        assert_eq!(
            rt.cache_tags.borrow().get(&key_d1).map(Vec::as_slice),
            Some(&[tag_d1.clone()][..])
        );

        rt.core_cache_purge(&tag_d1).expect("purge day 1");
        assert!(
            rt.cache.borrow().contains_key(&key_d0),
            "closed day 0 cache must survive purging day 1"
        );
        assert!(!rt.cache.borrow().contains_key(&key_d1));
    }

    #[test]
    fn fos_billing_dataset_root_and_mid_month_listing_skip_start_after_and_past() {
        let svc = test_service();
        assert_eq!(
            dataset_root(&svc, "ops:fos_billing").as_deref(),
            Some("logs/processed/ops/fos_billing/")
        );

        let d_start = time::Date::from_calendar_date(2026, time::Month::October, 1)
            .unwrap()
            .with_hms(0, 0, 0)
            .unwrap()
            .assume_utc()
            .unix_timestamp();
        let d_end = time::Date::from_calendar_date(2026, time::Month::October, 31)
            .unwrap()
            .with_hms(0, 0, 0)
            .unwrap()
            .assume_utc()
            .unix_timestamp();
        let sep_start = time::Date::from_calendar_date(2026, time::Month::September, 1)
            .unwrap()
            .with_hms(0, 0, 0)
            .unwrap()
            .assume_utc()
            .unix_timestamp();
        let sep_end = time::Date::from_calendar_date(2026, time::Month::September, 30)
            .unwrap()
            .with_hms(0, 0, 0)
            .unwrap()
            .assume_utc()
            .unix_timestamp();
        let nov_start = time::Date::from_calendar_date(2026, time::Month::November, 1)
            .unwrap()
            .with_hms(0, 0, 0)
            .unwrap()
            .assume_utc()
            .unix_timestamp();
        let nov_end = time::Date::from_calendar_date(2026, time::Month::November, 30)
            .unwrap()
            .with_hms(0, 0, 0)
            .unwrap()
            .assume_utc()
            .unix_timestamp();

        let oct_key = format!(
            "logs/processed/ops/fos_billing/year=2026/month=10/day=31/hour=23/window={}-{}-billing0123456789abcdef-n10.parquet",
            d_start / 60,
            (d_end + 86_400) / 60 - 1
        );
        let sep_key = format!(
            "logs/processed/ops/fos_billing/year=2026/month=09/day=30/hour=23/window={}-{}-billing0123456789abcdef-n5.parquet",
            sep_start / 60,
            (sep_end + 86_400) / 60 - 1
        );
        let nov_key = format!(
            "logs/processed/ops/fos_billing/year=2026/month=11/day=30/hour=23/window={}-{}-billing0123456789abcdef-n7.parquet",
            nov_start / 60,
            (nov_end + 86_400) / 60 - 1
        );
        let rt = MockRt::new((nov_end + 86_400) as u64);
        rt.keys.borrow_mut().insert(sep_key);
        rt.keys.borrow_mut().insert(oct_key.clone());
        rt.keys.borrow_mut().insert(nov_key);

        let mid_from = d_start + 10 * 86_400;
        let mid_to = d_start + 15 * 86_400;
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("dataset", "ops:fos_billing")
            .append_pair("from", &rfc3339(mid_from))
            .append_pair("to", &rfc3339(mid_to))
            .finish();
        let res = files(&rt, &svc, &query, Instant::now()).expect("ops:fos_billing files");
        assert_eq!(res["complete"], true);
        let got: Vec<&str> = res["files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["key"].as_str().unwrap())
            .collect();
        assert_eq!(got, vec![oct_key.as_str()]);
    }

    #[test]
    fn push_day_summary_files_boundary_hours_use_wholly_inside_sub_bundles_and_eligible_open_bundle(
    ) {
        use super::super::bundle;

        let day = day_start(1_800_000_000);
        let h0 = day + 10 * 3600;
        let h1 = h0 + 3600;
        let from = h0 + 20 * 60;
        let to = h1 + 35 * 60;
        let svc = test_service();
        let prefix = scope(&svc);

        for (dataset, marker, windows_root) in [
            (
                "cmcd_summary",
                "window=",
                super::super::cmcd_summary::cmcd_summary_prefix(&prefix, "request"),
            ),
            (
                "rum",
                "summary=",
                super::super::rum_summary::prefix(&prefix),
            ),
        ] {
            let bundles_root = bundle::bundle_prefix(&prefix, dataset);
            let make_win = |h: i64, start: i64, end: i64| Object {
                key: format!(
                    "{windows_root}{}{marker}{start}-{end}-r1-n1.parquet",
                    hour_dir(h)
                ),
                size: 100,
                last_modified: Some("2027-01-15T12:00:00Z".into()),
            };
            let h0_wins: Vec<Object> = (0..60)
                .map(|m| make_win(h0, h0 + m * 60, h0 + (m + 1) * 60))
                .collect();
            let h1_wins: Vec<Object> = (0..38)
                .map(|m| make_win(h1, h1 + m * 60, h1 + (m + 1) * 60))
                .collect();

            let mut bundles = Vec::new();
            let h0_keys: Vec<String> = h0_wins.iter().map(|o| o.key.clone()).collect();
            bundles.push(Object {
                key: bundle::hour_bundle_key(&bundles_root, h0, &h0_keys),
                size: 500,
                last_modified: Some("2027-01-15T12:00:00Z".into()),
            });
            for q in 0..4i64 {
                let q_start = h0 + q * bundle::QUARTER_S;
                let q_keys: Vec<String> = h0_wins[(q * 15) as usize..((q + 1) * 15) as usize]
                    .iter()
                    .map(|o| o.key.clone())
                    .collect();
                bundles.push(Object {
                    key: bundle::quarter_bundle_key(&bundles_root, q_start, &q_keys),
                    size: 200,
                    last_modified: Some("2027-01-15T12:00:00Z".into()),
                });
            }
            for q in 0..2i64 {
                let q_start = h1 + q * bundle::QUARTER_S;
                let q_keys: Vec<String> = h1_wins[(q * 15) as usize..((q + 1) * 15) as usize]
                    .iter()
                    .map(|o| o.key.clone())
                    .collect();
                bundles.push(Object {
                    key: bundle::quarter_bundle_key(&bundles_root, q_start, &q_keys),
                    size: 200,
                    last_modified: Some("2027-01-15T12:00:00Z".into()),
                });
            }
            // Add a straddling window inside h0 across the 10:30 quarter boundary to verify it stays raw.
            let straddle = make_win(h0, h0 + 29 * 60 + 30, h0 + 30 * 60 + 30);
            let mut h0_with_straddle = h0_wins.clone();
            h0_with_straddle.push(straddle.clone());

            let h1_all_keys: Vec<String> = h1_wins.iter().map(|o| o.key.clone()).collect();
            let future_open = Object {
                key: bundle::open_bundle_key(
                    &bundles_root,
                    h1,
                    (h1 + 38 * 60) * 1000,
                    &h1_all_keys,
                ),
                size: 300,
                last_modified: Some("2027-01-15T12:00:00Z".into()),
            };
            bundles.push(future_open.clone());

            let mut hours = std::collections::BTreeMap::new();
            hours.insert(10, h0_with_straddle.clone());
            hours.insert(11, h1_wins.clone());

            // Case 1: leading partial hour + trailing open hour whose only open_bundle extends past `to`.
            let mut out = Vec::new();
            push_day_summary_files(&mut out, day, (from, to), false, &hours, &bundles, marker);
            let keys: Vec<&str> = out.iter().map(|f| f["key"].as_str().unwrap()).collect();
            assert!(
                keys.iter().any(|k| k.contains("sub_bundle=10-30-")),
                "{dataset}: {keys:?}"
            );
            assert!(
                keys.iter().any(|k| k.contains("sub_bundle=10-45-")),
                "{dataset}: {keys:?}"
            );
            assert!(
                keys.iter().any(|k| k.contains("sub_bundle=11-00-")),
                "{dataset}: {keys:?}"
            );
            assert!(
                keys.iter().any(|k| k.contains("sub_bundle=11-15-")),
                "{dataset}: {keys:?}"
            );
            assert!(keys.iter().all(|k| !k.contains("hour_bundle=")));
            assert!(keys.iter().all(|k| !k.contains("open_bundle=")));
            assert!(keys.iter().all(|k| !k.contains("sub_bundle=10-00-")));
            assert!(keys.iter().all(|k| !k.contains("sub_bundle=10-15-")));
            assert!(keys.contains(&straddle.key.as_str()));
            // 4 sub_bundles + 10 leading raw windows + 1 straddler + 5 trailing raw windows = 20.
            assert_eq!(out.len(), 20, "{dataset}: {keys:?}");
            let mut covered_minutes = std::collections::BTreeMap::<i64, usize>::new();
            for entry in &out {
                let s = time::OffsetDateTime::parse(
                    entry["start"].as_str().unwrap(),
                    &time::format_description::well_known::Rfc3339,
                )
                .unwrap()
                .unix_timestamp();
                let e = time::OffsetDateTime::parse(
                    entry["end"].as_str().unwrap(),
                    &time::format_description::well_known::Rfc3339,
                )
                .unwrap()
                .unix_timestamp();
                let key = entry["key"].as_str().unwrap();
                if key == straddle.key {
                    assert!(s < to && e > from);
                    continue;
                }
                assert!(
                    s >= from && e <= to,
                    "{dataset}: out of window {key} [{s}, {e})"
                );
                let mut t = s;
                while t < e {
                    *covered_minutes.entry(t).or_default() += 1;
                    t += 60;
                }
            }
            let expected_minutes = ((to - from) / 60) as usize;
            assert_eq!(covered_minutes.len(), expected_minutes, "{dataset}");
            assert!(covered_minutes.values().all(|&c| c == 1), "{dataset}");

            // Case 2: an older open_bundle ending at or before `to` coexists with `future_open`.
            let h1_34_keys: Vec<String> = h1_wins[..34].iter().map(|o| o.key.clone()).collect();
            let valid_open = Object {
                key: bundle::open_bundle_key(&bundles_root, h1, (h1 + 34 * 60) * 1000, &h1_34_keys),
                size: 280,
                last_modified: Some("2027-01-15T11:55:00Z".into()),
            };
            bundles.push(valid_open.clone());
            let mut out2 = Vec::new();
            push_day_summary_files(&mut out2, day, (from, to), false, &hours, &bundles, marker);
            let keys2: Vec<&str> = out2.iter().map(|f| f["key"].as_str().unwrap()).collect();
            assert!(
                keys2.contains(&valid_open.key.as_str()),
                "{dataset}: expected older valid open_bundle to win over future_open, got {keys2:?}"
            );
            assert!(!keys2.contains(&future_open.key.as_str()));
            assert!(keys2.contains(&h1_wins[34].key.as_str()));
            assert!(keys2.iter().all(|k| !k.contains("sub_bundle=11-")));
        }
    }

    #[test]
    fn push_day_summary_files_combines_open_bundle_with_disjoint_sub_bundles_and_raw_windows() {
        use super::super::bundle;

        let day = day_start(1_800_000_000);
        let h = day + 10 * 3600;
        let from = h;
        let to = h + 50 * 60;
        let svc = test_service();
        let prefix = scope(&svc);

        let assert_exact_minute_coverage = |out: &[Value], straddler: Option<&str>, label: &str| {
            let mut covered = std::collections::BTreeMap::<i64, usize>::new();
            for entry in out {
                let s = time::OffsetDateTime::parse(
                    entry["start"].as_str().unwrap(),
                    &time::format_description::well_known::Rfc3339,
                )
                .unwrap()
                .unix_timestamp();
                let e = time::OffsetDateTime::parse(
                    entry["end"].as_str().unwrap(),
                    &time::format_description::well_known::Rfc3339,
                )
                .unwrap()
                .unix_timestamp();
                let key = entry["key"].as_str().unwrap();
                if straddler == Some(key) {
                    assert!(s < to && e > from, "{label}: straddler out of range");
                    continue;
                }
                assert!(
                    s >= from && e <= to,
                    "{label}: out of window {key} [{s}, {e})"
                );
                let mut t = s;
                while t < e {
                    *covered.entry(t).or_default() += 1;
                    t += 60;
                }
            }
            let expected_minutes = ((to - from) / 60) as usize;
            assert_eq!(covered.len(), expected_minutes, "{label}");
            assert!(
                covered.values().all(|&c| c == 1),
                "{label}: double-count or gap: {covered:?}"
            );
        };

        for (dataset, marker, windows_root) in [
            (
                "cmcd_summary",
                "window=",
                super::super::cmcd_summary::cmcd_summary_prefix(&prefix, "request"),
            ),
            (
                "rum",
                "summary=",
                super::super::rum_summary::prefix(&prefix),
            ),
        ] {
            let bundles_root = bundle::bundle_prefix(&prefix, dataset);
            let make_win = |start: i64, end: i64, lm: &str| Object {
                key: format!(
                    "{windows_root}{}{marker}{start}-{end}-r1-n1.parquet",
                    hour_dir(h)
                ),
                size: 100,
                last_modified: Some(lm.into()),
            };
            let wins: Vec<Object> = (0..50)
                .map(|m| make_win(h + m * 60, h + (m + 1) * 60, "2027-01-15T10:55:00Z"))
                .collect();
            let sub_key = |q: i64| {
                let q_start = h + q * bundle::QUARTER_S;
                let q_keys: Vec<String> = wins[(q * 15) as usize..((q + 1) * 15) as usize]
                    .iter()
                    .map(|o| o.key.clone())
                    .collect();
                Object {
                    key: bundle::quarter_bundle_key(&bundles_root, q_start, &q_keys),
                    size: 200,
                    last_modified: Some("2027-01-15T10:56:00Z".into()),
                }
            };
            let sub0 = sub_key(0);
            let sub1 = sub_key(1);
            let sub2 = sub_key(2);

            // Case A: open_bundle covers [10:00, 10:15) + sub_bundle=10-15 + sub_bundle=10-30 +
            // raw [10:45, 10:50), plus a late window inside [10:00, 10:15) and a straddler across 10:30.
            let open_15_keys: Vec<String> = wins[..15].iter().map(|o| o.key.clone()).collect();
            let open_15 = Object {
                key: bundle::open_bundle_key(&bundles_root, h, (h + 15 * 60) * 1000, &open_15_keys),
                size: 220,
                last_modified: Some("2027-01-15T10:55:30Z".into()),
            };
            let late = Object {
                key: format!(
                    "{windows_root}{}{marker}{}-{}-r2-n1.parquet",
                    hour_dir(h),
                    h + 5 * 60,
                    h + 6 * 60
                ),
                size: 100,
                last_modified: Some("2027-01-15T10:57:00Z".into()),
            };
            let straddle = make_win(h + 29 * 60 + 30, h + 30 * 60 + 30, "2027-01-15T10:55:00Z");
            let mut ws_a = wins.clone();
            ws_a.push(late.clone());
            ws_a.push(straddle.clone());
            let bundles_a = vec![open_15.clone(), sub0.clone(), sub1.clone(), sub2.clone()];
            let mut hours_a = std::collections::BTreeMap::new();
            hours_a.insert(10, ws_a);

            let mut out_a = Vec::new();
            push_day_summary_files(
                &mut out_a,
                day,
                (from, to),
                false,
                &hours_a,
                &bundles_a,
                marker,
            );
            let keys_a: Vec<&str> = out_a.iter().map(|f| f["key"].as_str().unwrap()).collect();
            assert!(
                keys_a.contains(&open_15.key.as_str()),
                "{dataset} case A: {keys_a:?}"
            );
            assert!(
                keys_a.contains(&sub1.key.as_str()),
                "{dataset} case A: missing sub_bundle=10-15: {keys_a:?}"
            );
            assert!(
                keys_a.contains(&sub2.key.as_str()),
                "{dataset} case A: missing sub_bundle=10-30: {keys_a:?}"
            );
            assert!(
                !keys_a.contains(&sub0.key.as_str()),
                "{dataset} case A: overlapping sub_bundle=10-00 emitted: {keys_a:?}"
            );
            assert!(keys_a.contains(&late.key.as_str()), "{dataset} case A");
            assert!(keys_a.contains(&straddle.key.as_str()), "{dataset} case A");
            assert!(keys_a.contains(&wins[45].key.as_str()), "{dataset} case A");
            assert_eq!(out_a.len(), 10, "{dataset} case A: {keys_a:?}");
            // Confirm late window is emitted separately without double-counting regular minutes.
            let regular_a: Vec<Value> = out_a
                .iter()
                .filter(|e| e["key"].as_str() != Some(late.key.as_str()))
                .cloned()
                .collect();
            assert_exact_minute_coverage(&regular_a, Some(&straddle.key), &format!("{dataset}:A"));

            // Case B: tiny open_bundle [10:00, 10:02) loses to sub_only (8 files vs 21 files).
            let open_2_keys: Vec<String> = wins[..2].iter().map(|o| o.key.clone()).collect();
            let open_2 = Object {
                key: bundle::open_bundle_key(&bundles_root, h, (h + 2 * 60) * 1000, &open_2_keys),
                size: 120,
                last_modified: Some("2027-01-15T10:55:30Z".into()),
            };
            let bundles_b = vec![open_2.clone(), sub0.clone(), sub1.clone(), sub2.clone()];
            let mut hours_b = std::collections::BTreeMap::new();
            hours_b.insert(10, wins.clone());
            let mut out_b = Vec::new();
            push_day_summary_files(
                &mut out_b,
                day,
                (from, to),
                false,
                &hours_b,
                &bundles_b,
                marker,
            );
            let keys_b: Vec<&str> = out_b.iter().map(|f| f["key"].as_str().unwrap()).collect();
            assert!(
                !keys_b.contains(&open_2.key.as_str()),
                "{dataset} case B: expected sub_only to beat tiny open_bundle: {keys_b:?}"
            );
            assert!(keys_b.contains(&sub0.key.as_str()), "{dataset} case B");
            assert!(keys_b.contains(&sub1.key.as_str()), "{dataset} case B");
            assert!(keys_b.contains(&sub2.key.as_str()), "{dataset} case B");
            assert_eq!(out_b.len(), 8, "{dataset} case B: {keys_b:?}");
            assert_exact_minute_coverage(&out_b, None, &format!("{dataset}:B"));

            // Case C: open_bundle covers [10:00, 10:16), so sub_bundle=10-15 must be skipped while
            // sub_bundle=10-30 is emitted and [10:16, 10:30) stays raw.
            let open_16_keys: Vec<String> = wins[..16].iter().map(|o| o.key.clone()).collect();
            let open_16 = Object {
                key: bundle::open_bundle_key(&bundles_root, h, (h + 16 * 60) * 1000, &open_16_keys),
                size: 225,
                last_modified: Some("2027-01-15T10:55:30Z".into()),
            };
            let bundles_c = vec![open_16.clone(), sub1.clone(), sub2.clone()];
            let mut out_c = Vec::new();
            push_day_summary_files(
                &mut out_c,
                day,
                (from, to),
                false,
                &hours_b,
                &bundles_c,
                marker,
            );
            let keys_c: Vec<&str> = out_c.iter().map(|f| f["key"].as_str().unwrap()).collect();
            assert!(keys_c.contains(&open_16.key.as_str()), "{dataset} case C");
            assert!(
                !keys_c.contains(&sub1.key.as_str()),
                "{dataset} case C: overlapping sub_bundle=10-15 emitted: {keys_c:?}"
            );
            assert!(
                keys_c.contains(&sub2.key.as_str()),
                "{dataset} case C: missing disjoint sub_bundle=10-30: {keys_c:?}"
            );
            assert!(keys_c.contains(&wins[16].key.as_str()), "{dataset} case C");
            assert_eq!(out_c.len(), 21, "{dataset} case C: {keys_c:?}");
            assert_exact_minute_coverage(&out_c, None, &format!("{dataset}:C"));
        }
    }

    #[test]
    fn verify_rum_publication_allows_pure_watermark_generation_bump() {
        let svc = test_service();
        let wm_rum = super::super::watermark_key(super::super::rum::STREAM);
        let pl_rum = super::super::plan_key(super::super::rum::STREAM);

        let rt = MockRt::new(1_800_000_000);
        rt.kv
            .borrow_mut()
            .insert(pl_rum, (1, json!({"plan_id": "plan-1"})));
        rt.kv.borrow_mut().insert(
            wm_rum.clone(),
            (
                2,
                json!({
                    "run_id": "rum-1",
                    "manifest_gen": 3,
                    "key": "raw/rum/year=2027/month=01/day=15/hour=10/minute=05/a.gz",
                    "raw_scan": "raw/rum/year=2027/month=01/day=15/hour=10/minute=04/a.gz",
                    "sweep": {"after": "raw/rum/year=2027/month=01/day=15/hour=09/minute=00/"},
                }),
            ),
        );
        let store = open(&rt, &svc, Instant::now()).unwrap();
        let before = super::super::RumPublication {
            plan_generation: Some("1".into()),
            watermark_generation: Some("1".into()),
            plan_id: Some("plan-1".into()),
            committed: Some("rum-1".into()),
            manifest_gen: 3,
        };
        assert_eq!(verify_rum_publication(&store, Some(before)), Ok(()));

        // Transitioning from absent watermark to a cursor-only record with no commit or
        // manifest_gen change is also accepted.
        let empty = MockRt::new(1_800_000_000);
        empty.kv.borrow_mut().insert(
            wm_rum,
            (1, json!({"key": "raw/rum/year=2027/month=01/day=15/"})),
        );
        let empty_store = open(&empty, &svc, Instant::now()).unwrap();
        let absent = super::super::RumPublication {
            plan_generation: None,
            watermark_generation: None,
            plan_id: None,
            committed: None,
            manifest_gen: 0,
        };
        assert_eq!(verify_rum_publication(&empty_store, Some(absent)), Ok(()));
    }

    #[test]
    fn verify_rum_publication_rejects_changes_to_publication_fields() {
        let svc = test_service();
        let wm_rum = super::super::watermark_key(super::super::rum::STREAM);
        let pl_rum = super::super::plan_key(super::super::rum::STREAM);
        let base = |plan: Option<(u64, Value)>, wm: Option<(u64, Value)>| {
            let rt = MockRt::new(1_800_000_000);
            if let Some(p) = plan {
                rt.kv.borrow_mut().insert(pl_rum.clone(), p);
            }
            if let Some(w) = wm {
                rt.kv.borrow_mut().insert(wm_rum.clone(), w);
            }
            let store = open(&rt, &svc, Instant::now()).unwrap();
            let before = super::super::RumPublication {
                plan_generation: Some("1".into()),
                watermark_generation: Some("1".into()),
                plan_id: Some("plan-1".into()),
                committed: Some("rum-1".into()),
                manifest_gen: 3,
            };
            verify_rum_publication(&store, Some(before))
        };

        let cases = [
            (
                "plan_generation",
                Some((2, json!({"plan_id": "plan-1"}))),
                Some((1, json!({"run_id": "rum-1", "manifest_gen": 3}))),
            ),
            (
                "plan_id",
                Some((1, json!({"plan_id": "plan-2"}))),
                Some((1, json!({"run_id": "rum-1", "manifest_gen": 3}))),
            ),
            (
                "plan_removed",
                None,
                Some((1, json!({"run_id": "rum-1", "manifest_gen": 3}))),
            ),
            (
                "committed",
                Some((1, json!({"plan_id": "plan-1"}))),
                Some((1, json!({"run_id": "rum-2", "manifest_gen": 3}))),
            ),
            (
                "committed_cleared",
                Some((1, json!({"plan_id": "plan-1"}))),
                Some((1, json!({"manifest_gen": 3}))),
            ),
            (
                "manifest_gen",
                Some((1, json!({"plan_id": "plan-1"}))),
                Some((1, json!({"run_id": "rum-1", "manifest_gen": 4}))),
            ),
            (
                "watermark_removed",
                Some((1, json!({"plan_id": "plan-1"}))),
                None,
            ),
        ];
        for (name, plan, wm) in cases {
            assert_eq!(
                base(plan, wm),
                Err((503, "RUM publication changed; retry")),
                "case {name} must fail closed with 503"
            );
        }
    }
}
