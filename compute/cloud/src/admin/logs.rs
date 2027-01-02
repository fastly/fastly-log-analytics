//! Operational-log admin endpoints and the maintenance stages a clock tick dispatches to the
//! worker service (`/_internal/stage`).

use super::{
    admit_stage, fos_credentials, load_installed_service, reset, transport, StageRow, VcpuSpan,
};
use crate::{
    admin::{ApiRequest, Service},
    http::{Request, Response},
    ingest::{
        bundle, compaction, hour_floor, ngwaf_bots,
        retention::{self, SWEEP_INTERVAL_S},
        scope,
        storage::Store,
    },
    shell::Runtime,
    telemetry::{
        self, billing_rollup, compact,
        flush::{self as log_flush, ClearError, FlushStatus, FlushTarget},
        fos_billing_rollup, write_log, LogBuffer, LogKind, OperationalLogSettings, Tier,
        WritableLogKind,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

const JOB_KEY: &str = "logs:delete_history";
const MAX_HISTORY_DAYS: u64 = 3650;
/// CDN key read, state read and write, and the smallest useful chunk.
const MIN_COMPACT_CALLS: u32 = 6;
/// CDN key read, state and watermark reads, a LIST, a GET and the state write.
const MIN_BUNDLE_CALLS: u32 = 6;
/// Scheduled request read and CAS, cursor read, LIST, inventory outbox and cursor CAS.
const RECONCILE_CALLS: u32 = 6;

pub struct Outcome {
    pub response: Response,
    /// `(action, target)` the shell records in the auth audit after a successful action.
    pub audit: Option<(String, String)>,
}

fn reply(status: u16, body: Value) -> Response {
    Response::json(status, &body)
}

fn fail(status: u16, detail: &str) -> Outcome {
    Outcome {
        response: reply(status, json!({"detail": detail, "error": detail})),
        audit: None,
    }
}

fn done(body: Value, audit: Option<(&str, String)>) -> Outcome {
    Outcome {
        response: reply(200, body),
        audit: audit.map(|(action, target)| (action.to_owned(), target)),
    }
}

#[derive(Serialize, Deserialize, Clone)]
struct HistoryJob {
    kind: String,
    older_than_days: Option<u64>,
    cutoff_ts: i64,
    /// `deleting`, `purging` or `complete`.
    status: String,
    actor: String,
    started_at: u64,
    updated_at: u64,
    deleted: u64,
    error: Option<String>,
}

fn body_of(request: &Request) -> Result<Value, Box<Outcome>> {
    if request.body.is_empty() {
        return Ok(Value::Null);
    }
    if request.body.len() > 65_536 {
        return Err(Box::new(fail(413, "body_too_large")));
    }
    request
        .json()
        .map_err(|_| Box::new(fail(400, "invalid_input")))
}

struct Installed {
    service: Service,
    access_key: String,
    secret_key: String,
}

impl Installed {
    fn load(runtime: &impl Runtime) -> Result<Self, Box<Outcome>> {
        let service = load_installed_service(runtime)
            .map_err(|e| Box::new(fail(503, &e)))?
            .1
            .ok_or_else(|| Box::new(fail(409, "service_not_configured")))?;
        let (access_key, secret_key) = fos_credentials(runtime, &service)
            .ok_or_else(|| Box::new(fail(503, "fos_credentials_unavailable")))?;
        Ok(Self {
            service,
            access_key,
            secret_key,
        })
    }

    fn store<'a, R: Runtime>(&'a self, runtime: &'a R, started: Instant) -> Store<'a, R> {
        Store {
            runtime,
            service: &self.service,
            access_key: self.access_key.clone(),
            secret_key: self.secret_key.clone(),
            started,
            vcpu_start: 0,
        }
    }
}

pub fn handle(runtime: &impl Runtime, actor: &str, request: &Request) -> Outcome {
    if let Some(("/api/admin/usage/compute-billing", query)) = request.path.split_once('?') {
        if request.method == "GET" {
            return compute_billing(runtime, query);
        }
    }
    if request.method == "GET" && request.path == "/api/admin/usage/logged-traffic" {
        return logged_traffic(runtime);
    }
    if let Some(("/api/admin/usage/service-stats", query)) = request.path.split_once('?') {
        if request.method == "GET" {
            return service_stats(runtime, query);
        }
    }
    let route = (request.method.as_str(), request.path.as_str());
    match route {
        ("GET", "/api/admin/operational-logging") => done(
            json!({
                "settings": telemetry::api::operational_settings(runtime),
                "defaults": OperationalLogSettings::default(),
                "dev_telemetry_available": telemetry::dev_telemetry_available(runtime),
            }),
            None,
        ),
        ("PATCH", "/api/admin/operational-logging") => patch_settings(runtime, request),
        ("GET", "/api/admin/logs/status") => status(runtime),
        ("POST", "/api/admin/logs/flush") => flush(runtime),
        ("POST", "/api/admin/logs/clear-cache") => clear_cache(runtime, request),
        ("POST", "/api/admin/logs/delete-history") => delete_history(runtime, actor, request),
        ("POST", "/api/admin/logs/sweep") => sweep(runtime),
        ("POST", "/api/admin/logs/backfill") => backfill(runtime, actor, request),
        ("POST", "/api/admin/usage/reconcile-storage") => reconcile(runtime, actor),
        _ => fail(404, "not_found"),
    }
}

fn patch_settings(runtime: &impl Runtime, request: &Request) -> Outcome {
    let patch = match body_of(request) {
        Ok(patch) => patch,
        Err(outcome) => return *outcome,
    };
    match telemetry::api::patch_operational_settings(runtime, &patch) {
        Ok((settings, changed)) => {
            let audit =
                (!changed.is_empty()).then(|| ("operational_logging_updated", changed.join(",")));
            done(
                json!({
                    "settings": settings,
                    "changed": changed,
                    "dev_telemetry_available": telemetry::dev_telemetry_available(runtime),
                }),
                audit,
            )
        }
        Err(error @ telemetry::api::OperationalSettingsError::Conflict) => {
            fail(409, &error.to_string())
        }
        Err(error @ telemetry::api::OperationalSettingsError::Other(_)) => {
            fail(400, &error.to_string())
        }
    }
}

fn status(runtime: &impl Runtime) -> Outcome {
    let get = |key: &str| runtime.admin_get(key).ok().flatten().map(|r| r.value);
    // Only a running reconcile; completed records stay in KV for the 6-hour schedule.
    let reconcile = get("storage:reconcile")
        .filter(|state| state["completed_at"].is_null())
        .map(|state| json!({"requested_at": state["requested_at"], "actor": state["actor"]}));
    done(
        json!({
            "delete_history": get(JOB_KEY),
            "storage_reconcile": reconcile,
            "last_sweep": get(retention::STATE_KEY)
                .as_ref()
                .and_then(retention::last_sweep_of),
            "catalog_gc": get(crate::ingest::catalog_gc::GC_KEY)
                .as_ref()
                .map(crate::ingest::catalog_gc::status_summary),
            "backfill": get(crate::ingest::BACKFILL_KEY),
        }),
        None,
    )
}

fn flush_status(status: FlushStatus) -> &'static str {
    match status {
        FlushStatus::Unprovisioned => "unprovisioned",
        FlushStatus::NotDue => "not_due",
        FlushStatus::Busy => "busy",
        FlushStatus::Deferred => "deferred",
        FlushStatus::Stopped => "stopped",
        FlushStatus::GcPending => "gc_pending",
        FlushStatus::Committed => "committed",
    }
}

fn flush(runtime: &impl Runtime) -> Outcome {
    let installed = match Installed::load(runtime) {
        Ok(installed) => installed,
        Err(outcome) => return *outcome,
    };
    let service = &installed.service;
    let ops_prefix = format!("{}processed/ops/", scope(service));
    let target = FlushTarget {
        region: &service.fos_region,
        bucket: &service.fos_bucket,
        access_key: &installed.access_key,
        secret_key: &installed.secret_key,
        ops_prefix: &ops_prefix,
    };
    let settings = telemetry::api::operational_settings(runtime);
    match log_flush::log_flush_reserving(
        runtime,
        &service.service_id,
        Some(&target),
        &settings,
        true,
        Instant::now(),
        TAIL + 2,
    ) {
        Ok(report) => {
            let _ = crate::admin::purge_status_cache(runtime, &service.service_id);
            done(
                json!({
                    "status": flush_status(report.status), "rows": report.rows,
                    "files": report.files, "purged": report.purged,
                    "outbox_depth": report.outbox_depth,
                }),
                Some(("log_flush_requested", "flush".into())),
            )
        }
        Err(error) => fail(502, &error),
    }
}

fn clear_cache(runtime: &impl Runtime, request: &Request) -> Outcome {
    let body = match body_of(request) {
        Ok(body) => body,
        Err(outcome) => return *outcome,
    };
    let kind = match body["kind"].as_str() {
        Some("all") => None,
        Some(name) => match LogKind::parse(name)
            .filter(|k| k.tier() == Tier::Cache && *k != LogKind::CronTicks)
        {
            Some(kind) => Some(kind),
            None => return fail(400, "kind_not_clearable"),
        },
        None => return fail(400, "invalid_input"),
    };
    let service = match load_installed_service(runtime) {
        Ok((_, Some(service), _)) => service,
        Ok(_) => return fail(409, "service_not_configured"),
        Err(error) => return fail(503, &error),
    };
    match log_flush::clear_cache(runtime, &service.service_id, kind) {
        Ok(()) => done(
            json!({"cleared": kind.map_or("all", LogKind::as_str)}),
            Some((
                "log_cache_cleared",
                kind.map_or("all", LogKind::as_str).into(),
            )),
        ),
        Err(ClearError::Busy) => fail(409, "flush_in_progress"),
        Err(ClearError::ScanBehind) => fail(409, "scan_behind"),
        Err(ClearError::Failed(error)) => fail(502, &error),
    }
}

fn delete_history(runtime: &impl Runtime, actor: &str, request: &Request) -> Outcome {
    let body = match body_of(request) {
        Ok(body) => body,
        Err(outcome) => return *outcome,
    };
    let Some(kind) = body["kind"].as_str().and_then(LogKind::parse) else {
        return fail(400, "invalid_input");
    };
    let days = match &body["older_than_days"] {
        Value::Null => None,
        value => match value
            .as_u64()
            .filter(|d| (1..=MAX_HISTORY_DAYS).contains(d))
        {
            Some(days) => Some(days),
            None => return fail(400, "invalid_input"),
        },
    };
    let installed = match Installed::load(runtime) {
        Ok(installed) => installed,
        Err(outcome) => return *outcome,
    };
    let existing = match runtime.admin_get(JOB_KEY) {
        Ok(record) => record,
        Err(error) => return fail(503, &error),
    };
    let generation = existing.as_ref().map(|r| r.generation.clone());
    if existing
        .as_ref()
        .and_then(|r| HistoryJob::deserialize(&r.value).ok())
        .is_some_and(|job| job.status != "complete")
    {
        return fail(409, "history_job_in_progress");
    }
    let now = runtime.now();
    let cutoff_ts = match days {
        Some(days) => hour_floor(now as i64 - days as i64 * 86_400),
        None => hour_floor(now as i64) + 2 * 3600,
    };
    let mut job = HistoryJob {
        kind: kind.as_str().into(),
        older_than_days: days,
        cutoff_ts,
        status: "deleting".into(),
        actor: actor.into(),
        started_at: now,
        updated_at: now,
        deleted: 0,
        error: None,
    };
    if let Err(error) = mark_history_active(runtime, now) {
        return fail(503, &error);
    }
    let value = serde_json::to_value(&job).unwrap_or(Value::Null);
    let generation = match runtime.admin_cas_gen(JOB_KEY, generation.as_deref(), &value) {
        Ok((true, Some(new_gen))) => Some(new_gen),
        Ok((true, None)) => runtime
            .admin_get(JOB_KEY)
            .ok()
            .flatten()
            .map(|r| r.generation),
        Ok((false, _)) => return fail(409, "history_job_in_progress"),
        Err(error) => return fail(503, &error),
    };
    let settings = telemetry::api::operational_settings(runtime);
    let store = installed.store(runtime, Instant::now());
    if let Err(error) = step_history(runtime, &store, &settings, &mut job, generation, 0) {
        job.error = Some(error);
    }
    let target = match days {
        Some(days) => format!("{}:older_than_days={days}", kind.as_str()),
        None => format!("{}:all", kind.as_str()),
    };
    done(
        json!({"job": job}),
        Some(("log_history_delete_started", target)),
    )
}

/// Advances a delete-history job as far as the budget allows and persists it. A job whose
/// sweep finished goes on to its one front-service purge in the same step when calls remain.
fn step_history<R: Runtime>(
    runtime: &R,
    store: &Store<'_, R>,
    settings: &OperationalLogSettings,
    job: &mut HistoryJob,
    generation: Option<String>,
    reserve: u32,
) -> Result<(), String> {
    let room = |need: u32| runtime.admin_remaining_calls() >= reserve + need;
    let kind = LogKind::parse(&job.kind).ok_or("history_job_invalid")?;
    let before = (job.status.clone(), job.deleted, job.error.clone());
    if job.status == "deleting" && room(3) {
        let report = retention::history_sweep(store, kind, job.cutoff_ts, settings, reserve)?;
        job.deleted += report.deleted;
        if !report.more_pending {
            runtime.kv_delete(&format!("history:{}", job.kind))?;
            job.status = "purging".into();
        }
    }
    if job.status == "purging" && room(if job.kind == "fos_usage" { 4 } else { 3 }) {
        let front = runtime
            .config("front_service_id")?
            .filter(|id| !id.is_empty())
            .ok_or("front_service_id_missing")?;
        let token = runtime
            .secret(&store.service.fastly_token_ref)?
            .ok_or("fastly_token_missing")?;
        let encoded_front = transport::encode(&front);
        let mut tags = vec![format!("fla-fos-ops-{}", job.kind)];
        if job.kind == "fos_usage" {
            tags.push(format!("fla-fos-ops-{}", fos_billing_rollup::DATASET));
        }
        let mut purge_error = None;
        for tag in tags {
            let path = format!("/service/{encoded_front}/purge/{tag}");
            let response = runtime.admin_api(ApiRequest {
                method: "POST",
                path: &path,
                query: "",
                token: &token,
                body: None,
                timeout: transport::request_timeout(
                    transport::FASTLY_API_TIMEOUT,
                    runtime.admin_elapsed(store.started),
                ),
            })?;
            if !(200..300).contains(&response.status) {
                purge_error = Some(format!("purge_status_{}", response.status));
                break;
            }
        }
        match purge_error {
            None => {
                job.status = "complete".into();
                job.error = None;
            }
            Some(err) => job.error = Some(err),
        }
    }
    if (job.status.clone(), job.deleted, job.error.clone()) != before {
        job.updated_at = runtime.now();
        let value = serde_json::to_value(&*job).map_err(|_| "state_encoding_failed")?;
        runtime.admin_cas(JOB_KEY, generation.as_deref(), &value)?;
    }
    Ok(())
}

fn sweep(runtime: &impl Runtime) -> Outcome {
    let installed = match Installed::load(runtime) {
        Ok(installed) => installed,
        Err(outcome) => return *outcome,
    };
    if reset::fencing(&installed.service) {
        return fail(409, "data_reset_in_progress");
    }
    caller(runtime, "cron:retention");
    let settings = telemetry::api::operational_settings(runtime);
    let state_record = match runtime.admin_get(retention::STATE_KEY) {
        Ok(record) => record,
        Err(error) => return fail(503, &error),
    };
    let resume_from = state_record
        .as_ref()
        .and_then(|record| retention::last_sweep_of(&record.value))
        .filter(|last| !last.complete)
        .map_or(0, |last| last.next);
    let store = installed.store(runtime, Instant::now());
    let reserve = retention::STAGE_CALL_RESERVE.max(AUDIT_TAIL);
    let report = match retention::retention_sweep_from_state(
        &store,
        &settings,
        reserve,
        None,
        resume_from,
        Some(state_record),
        true,
    ) {
        Ok(report) => report,
        Err(error) => return fail(502, &error),
    };
    if !report.deleted_keys.is_empty() && runtime.admin_remaining_calls() >= AUDIT_TAIL + 4 {
        let buffer = LogBuffer::new(&installed.service.service_id, "manual-retention");
        write_parquet_deleted_logs(
            runtime,
            &buffer,
            "manual-retention",
            "retention",
            &report.deleted_keys,
        );
        telemetry::flush_request_buffer(runtime, &buffer);
    }
    done(
        json!({
            "deleted": report.deleted, "failed": report.failed, "bytes": report.bytes,
            "more_pending": report.more_pending, "datasets": report.datasets,
            "backend_calls": report.backend_calls,
        }),
        Some(("log_retention_sweep_requested", "retention".into())),
    )
}

/// Most hours one billing read may cover: 31 days of hourly buckets per field.
const BILLING_MAX_SPAN_S: u64 = 31 * 86_400;

/// Fastly's billed Compute usage for `from`..`to` (epoch ms), to reconcile the logged counts.
const COMPUTE_BILLING_CLOSED_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(3600);
const COMPUTE_BILLING_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(120);
const COMPUTE_BILLING_PARTIAL_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(30);

fn is_billing_partial(billing: &Value) -> bool {
    billing["empty"].as_bool() == Some(true)
        || billing.get("scorer_unavailable").is_some()
        || billing["roles"].as_object().is_some_and(|roles| {
            roles.values().any(|role| {
                role["available"].as_bool() == Some(false)
                    && role["reason"].as_str() != Some("not_configured")
            })
        })
}

fn billing_cache_ttl(billing: &Value, granularity: &str, to: u64, now: u64) -> std::time::Duration {
    if is_billing_partial(billing) {
        return COMPUTE_BILLING_PARTIAL_CACHE_TTL;
    }
    let bucket_s = if granularity == "daily" {
        86_400
    } else {
        3_600
    };
    let current_bucket = now - (now % bucket_s);
    if to > current_bucket {
        COMPUTE_BILLING_PARTIAL_CACHE_TTL
    } else if to > current_bucket.saturating_sub(bucket_s) {
        COMPUTE_BILLING_CACHE_TTL
    } else {
        COMPUTE_BILLING_CLOSED_CACHE_TTL
    }
}

fn apply_billing_cache_headers(response: Response, billing: &Value, max_age_s: u64) -> Response {
    if billing["available"].as_bool() == Some(false)
        || billing["status"].as_str() == Some("unavailable")
    {
        return response.header("cache-control", "private, no-store");
    }
    response
        .header("cache-control", format!("private, max-age={max_age_s}"))
        .header("surrogate-control", format!("max-age={max_age_s}"))
        .header("surrogate-key", "fla-compute-billing")
}

fn with_static_fos_usage(runtime: &impl Runtime, mut payload: Value) -> Value {
    payload["static_fos_usage"] = telemetry::usage::read_static_fos_usage(runtime)
        .and_then(|usage| serde_json::to_value(usage).ok())
        .unwrap_or(Value::Null);
    payload
}

fn compute_billing(runtime: &impl Runtime, query: &str) -> Outcome {
    let param = |name: &str| {
        crate::http::query_value(query, name).and_then(|value| value.parse::<u64>().ok())
    };
    let (Some(from), Some(to)) = (param("from"), param("to")) else {
        return fail(400, "invalid_range");
    };
    let (from, to) = (from / 1000, to.div_ceil(1000));
    let Ok((granularity, _)) = crate::telemetry::usage::billing_granularity(from, to) else {
        return fail(400, "invalid_range");
    };
    let by = if granularity == "daily" {
        "day"
    } else {
        "hour"
    };
    let now = runtime.now();
    let scope = runtime.compute_service_id().unwrap_or_default();
    let cache_key = format!("billing-v1:{scope}:{granularity}:{}:{}", from / 60, to / 60);
    if crate::shell::cache_ops_remaining(runtime) > 2 {
        if let Ok(Some((body, meta))) = runtime.core_cache_lookup(&cache_key) {
            if let Ok(billing) = serde_json::from_slice::<Value>(&body) {
                let current_ttl = billing_cache_ttl(&billing, granularity, to, now).as_secs();
                let stored_ttl = std::str::from_utf8(&meta)
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .filter(|&s| {
                        s == COMPUTE_BILLING_PARTIAL_CACHE_TTL.as_secs()
                            || s == COMPUTE_BILLING_CACHE_TTL.as_secs()
                            || s == COMPUTE_BILLING_CLOSED_CACHE_TTL.as_secs()
                    })
                    .unwrap_or(COMPUTE_BILLING_CACHE_TTL.as_secs());
                let payload = with_static_fos_usage(runtime, billing.clone());
                let mut outcome = done(payload, None);
                outcome.response = apply_billing_cache_headers(
                    outcome.response,
                    &billing,
                    stored_ttl.min(current_ttl),
                );
                return outcome;
            }
        }
    }
    match runtime.compute_billing(from, to) {
        Ok(billing) => {
            let ttl = billing_cache_ttl(&billing, granularity, to, now);
            if crate::shell::cache_ops_remaining(runtime) > 2 {
                if let Ok(bytes) = serde_json::to_vec(&billing) {
                    let meta = ttl.as_secs().to_string().into_bytes();
                    let _ = runtime.core_cache_put(
                        &cache_key,
                        &["fla-compute-billing"],
                        ttl,
                        bytes,
                        meta,
                    );
                }
            }
            let payload = with_static_fos_usage(runtime, billing.clone());
            let mut outcome = done(payload, None);
            outcome.response =
                apply_billing_cache_headers(outcome.response, &billing, ttl.as_secs());
            outcome
        }
        Err(error) if error == "platform_metrics_empty" => {
            let payload = with_static_fos_usage(
                runtime,
                json!({
                    "status": "ok",
                    "available": true,
                    "empty": true,
                    "reason": "platform_metrics_empty",
                    "from": from,
                    "to": to,
                    "by": by,
                    "services": [],
                    "roles": {},
                }),
            );
            let mut outcome = done(payload.clone(), None);
            outcome.response = apply_billing_cache_headers(
                outcome.response,
                &payload,
                COMPUTE_BILLING_PARTIAL_CACHE_TTL.as_secs(),
            );
            outcome
        }
        Err(error) => {
            let payload = with_static_fos_usage(
                runtime,
                json!({
                    "status": "unavailable",
                    "available": false,
                    "reason": error,
                    "from": from,
                    "to": to,
                    "by": by,
                    "services": [],
                    "roles": {},
                }),
            );
            let mut outcome = done(payload.clone(), None);
            outcome.response = apply_billing_cache_headers(outcome.response, &payload, 0);
            outcome
        }
    }
}

/// Stats fields matching what the logs count: every node's requests, delivered bytes (body plus
/// headers, as `resp.bytes_written`) and cache hits, or the edge-only fields when only edges log.
const SERVICE_STATS_FIELDS: [[&str; 4]; 2] = [
    ["requests", "resp_body_bytes", "resp_header_bytes", "hits"],
    [
        "edge_requests",
        "edge_resp_body_bytes",
        "edge_resp_header_bytes",
        "edge_hit_requests",
    ],
];

/// Pending edits and unrelated saves are not changes to the logging policy at the edge.
fn accounting_policy(service: &Service, record: &super::Record) -> (u64, bool, u64) {
    let deployed = service.deployed_snapshot.as_ref().unwrap_or(&Value::Null);
    let rate = deployed["sample_rate"]
        .as_u64()
        .unwrap_or(u64::from(service.sample_rate))
        .clamp(1, 100);
    let edge_only = deployed["edge_only"].as_bool().unwrap_or(service.edge_only);
    let mut since = service.created_at;
    for entry in record.value["_service_history"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let details = &entry["details"];
        if entry["event"] == "provision"
            || (entry["event"] == "logging_settings_update"
                && (details.get("sample_rate").is_some() || details.get("edge_only").is_some()))
        {
            if let Some(at) = entry["at"].as_u64() {
                since = since.max(at);
            }
        }
    }
    (rate, edge_only, since)
}

/// The logged service's Fastly-reported requests, bytes and hits per whole UTC hour inside
/// `from`..`to` (epoch ms), with the sampling settings that relate them to the logged rows.
fn service_stats(runtime: &impl Runtime, query: &str) -> Outcome {
    let param = |name: &str| {
        crate::http::query_value(query, name).and_then(|value| value.parse::<u64>().ok())
    };
    let (Some(from), Some(to)) = (param("from"), param("to")) else {
        return fail(400, "invalid_range");
    };
    let (from, to) = (from.div_ceil(1000), to / 1000);
    if from >= to || to - from > BILLING_MAX_SPAN_S {
        return fail(400, "invalid_range");
    }
    let (record, service) = match load_installed_service(runtime) {
        Ok((Some(record), Some(service), _)) => (record, service),
        Ok(_) => return fail(409, "service_not_configured"),
        Err(error) => return fail(503, &error),
    };
    let (sample_rate, edge_only, since) = accounting_policy(&service, &record);
    let to = to / 3600 * 3600;
    let from = from.max(since).min(to).div_ceil(3600) * 3600;
    let [requests, body, header, hits] = SERVICE_STATS_FIELDS[usize::from(edge_only)];
    let rows = if from < to {
        match runtime.service_stats(
            &service.service_id,
            from,
            to,
            &[requests, body, header, hits],
        ) {
            Ok(rows) => rows,
            Err(error) => {
                return done(
                    json!({
                        "service_id": service.service_id,
                        "from": from,
                        "to": to,
                        "sample_rate": sample_rate,
                        "edge_only": edge_only,
                        "hours": [],
                        "available": false,
                        "reason": error,
                    }),
                    None,
                );
            }
        }
    } else {
        json!([])
    };
    let num = |row: &Value, field: &str| row[field].as_f64().unwrap_or(0.0).round() as u64;
    let hours: Vec<Value> = rows
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let start = row["start_time"]
                .as_u64()
                .filter(|s| (from..to).contains(s))?;
            Some(json!({
                "start_time": start,
                "requests": num(row, requests),
                "bandwidth_bytes": num(row, body) + num(row, header),
                "hits": num(row, hits),
            }))
        })
        .collect();
    let current_hour = runtime.now() / 3600 * 3600;
    let max_age = if to > current_hour { 60 } else { 300 };
    let mut outcome = done(
        json!({
            "service_id": service.service_id, "from": from, "to": to,
            "sample_rate": sample_rate, "edge_only": edge_only,
            "hours": hours,
        }),
        None,
    );
    outcome.response = outcome
        .response
        .header("cache-control", format!("private, max-age={max_age}"))
        .header("surrogate-control", format!("max-age={max_age}"))
        .header("surrogate-key", traffic_rows_surrogate(&service.service_id));
    outcome
}

/// Complete UTC days of logged-service traffic the cost estimate averages, as in v3's prefill.
const TRAFFIC_DAYS: u64 = 3;
const TRAFFIC_ROWS_TODAY_TTL: Duration = Duration::from_secs(60);
const TRAFFIC_ROWS_YESTERDAY_TTL: Duration = Duration::from_secs(300);
const TRAFFIC_ROWS_CLOSED_TTL: Duration = Duration::from_secs(3_600);
const TRAFFIC_ROWS_CACHE_RESERVE: u32 = 8;

pub(super) fn traffic_rows_surrogate(service_id: &str) -> String {
    format!("fla-traffic-rows-{service_id}")
}

fn traffic_rows_cache_key(service: &Service, day_dir: &str) -> String {
    format!(
        "fla-traffic-rows:v1:{}:{}:{}:{}:{day_dir}",
        transport::encode(&service.service_id),
        transport::encode(&service.fos_region),
        transport::encode(&service.fos_bucket),
        transport::encode(&service.fos_prefix),
    )
}

fn traffic_rows_cache_ttl(today: u64, day_ts: u64) -> Duration {
    if day_ts >= today {
        TRAFFIC_ROWS_TODAY_TTL
    } else if today.saturating_sub(day_ts) <= 86_400 {
        TRAFFIC_ROWS_YESTERDAY_TTL
    } else {
        TRAFFIC_ROWS_CLOSED_TTL
    }
}

/// The logged service's daily Fastly-reported requests over the last complete UTC days, with the
/// logging settings that turn them into raw files and per-day ingested Parquet row accounting.
fn logged_traffic(runtime: &impl Runtime) -> Outcome {
    let (record, service) = match load_installed_service(runtime) {
        Ok((Some(record), Some(service), _)) => (record, service),
        Ok(_) => return fail(409, "service_not_configured"),
        Err(error) => return fail(503, &error),
    };
    let (sample_rate, edge_only, since) = accounting_policy(&service, &record);
    let today = runtime.now() / 86_400 * 86_400;
    let from = today - TRAFFIC_DAYS * 86_400;
    let logging = json!({
        "log_period": service.log_period, "sample_rate": sample_rate,
        "edge_only": edge_only, "delete_after": service.delete_after,
        "log_retention_days": service.log_retention_days,
        "fos_region": service.fos_region,
        "rum_enabled": service.rum.enabled, "rum_log_period": service.rum.log_period,
        "rum_sample_rate": service.rum.sample_rate,
        "rum_retention_days": service.rum_retention_days,
        "compaction": service.compaction,
        "ingest_relay": crate::ingest::coordinator::relay_shards(runtime),
    });
    match runtime.logged_traffic(&service.service_id, from, today) {
        Ok(mut traffic) => {
            let store = fos_credentials(runtime, &service).map(|(access_key, secret_key)| Store {
                runtime,
                service: &service,
                access_key,
                secret_key,
                started: Instant::now(),
                vcpu_start: 0,
            });
            let catalog_stats = (store.is_some() && service.data_reset.is_none())
                .then(|| match runtime.admin_get(crate::ingest::WATERMARK_KEY) {
                    Ok(Some(rec)) => match crate::ingest::catalog::head(&rec.value) {
                        Ok(head) if head.version == crate::ingest::catalog::VERSION => {
                            Some(head.statistics)
                        }
                        Ok(head) => {
                            runtime.admin_event(json!({
                                "event": "logged_traffic.catalog_fallback",
                                "reason": "catalog_version_mismatch",
                                "version": head.version,
                            }));
                            None
                        }
                        Err(reason) => {
                            runtime.admin_event(json!({
                                "event": "logged_traffic.catalog_fallback",
                                "reason": reason,
                            }));
                            None
                        }
                    },
                    Ok(None) => None,
                    Err(_) => {
                        runtime.admin_event(json!({
                            "event": "logged_traffic.catalog_fallback",
                            "reason": "watermark_read_failed",
                        }));
                        None
                    }
                })
                .flatten();
            let sample = sample_rate as f64 / 100.0;
            let field = if edge_only {
                "edge_requests"
            } else {
                "requests"
            };
            if let Some(days) = traffic["days"].as_array_mut() {
                for day in days {
                    let Some(day_ts) = day["day"].as_u64() else {
                        continue;
                    };
                    if let Some(base) = day[field].as_f64().filter(|_| day_ts >= since) {
                        day["expected_rows"] = json!((base * sample).round() as u64);
                    }
                    if let Some(stats) = catalog_stats.as_ref() {
                        let rows = i64::try_from(day_ts)
                            .ok()
                            .and_then(|d| stats.get(&d))
                            .map_or(0, |s| s.rows);
                        day["ingested_rows"] = json!(rows);
                        continue;
                    }
                    if let Some(store) = store.as_ref() {
                        let min_dir = crate::ingest::minute_dir(day_ts as i64);
                        let day_dir = min_dir.split("/hour=").next().unwrap_or(&min_dir);
                        let use_cache = service.data_reset.is_none();
                        let cache_key = traffic_rows_cache_key(&service, day_dir);
                        if use_cache
                            && crate::shell::cache_ops_remaining(runtime)
                                > TRAFFIC_ROWS_CACHE_RESERVE
                        {
                            if let Ok(Some((body, _))) = runtime.core_cache_lookup(&cache_key) {
                                if let Ok(rows) = serde_json::from_slice::<u64>(&body) {
                                    day["ingested_rows"] = json!(rows);
                                    continue;
                                }
                            }
                        }
                        let prefix = format!("{}processed/request/{day_dir}/", scope(&service));
                        if runtime.admin_remaining_calls() > 2 {
                            if let Ok(page) = store.list(&prefix, None, None, 1000, None) {
                                let mut keys: Vec<String> =
                                    page.objects.into_iter().map(|o| o.key).collect();
                                let mut cacheable = true;
                                if let Some(token) = page.next_token {
                                    if runtime.admin_remaining_calls() > 2 {
                                        match store.list(&prefix, None, Some(&token), 1000, None) {
                                            Ok(page2) => {
                                                keys.extend(
                                                    page2.objects.into_iter().map(|o| o.key),
                                                );
                                                if page2.next_token.is_some() {
                                                    cacheable = false;
                                                }
                                            }
                                            Err(_) => cacheable = false,
                                        }
                                    } else {
                                        cacheable = false;
                                    }
                                }
                                let rows: u64 = crate::ingest::processed_spans(&keys)
                                    .iter()
                                    .map(|(_, _, rows)| rows)
                                    .sum();
                                day["ingested_rows"] = json!(rows);
                                if use_cache
                                    && cacheable
                                    && crate::shell::cache_ops_remaining(runtime)
                                        > TRAFFIC_ROWS_CACHE_RESERVE
                                {
                                    let surrogate = traffic_rows_surrogate(&service.service_id);
                                    let _ = runtime.core_cache_put(
                                        &cache_key,
                                        &[surrogate.as_str()],
                                        traffic_rows_cache_ttl(today, day_ts),
                                        rows.to_string().into_bytes(),
                                        Vec::new(),
                                    );
                                }
                            }
                        }
                    }
                }
            }
            traffic["logging"] = logging;
            let unavailable = traffic["available"].as_bool() == Some(false);
            let mut outcome = done(traffic, None);
            if !unavailable {
                outcome.response = outcome
                    .response
                    .header("cache-control", "private, max-age=60")
                    .header("surrogate-control", "max-age=60, stale-while-revalidate=60")
                    .header("surrogate-key", traffic_rows_surrogate(&service.service_id));
            }
            outcome
        }
        Err(error) => done(
            json!({
                "service_id": service.service_id,
                "from": from,
                "to": today,
                "days": [],
                "logging": logging,
                "available": false,
                "reason": error,
            }),
            None,
        ),
    }
}

fn opt_ts(body: &Value, key: &str) -> Result<Option<u64>, Box<Outcome>> {
    match &body[key] {
        Value::Null => Ok(None),
        value => value
            .as_u64()
            .map(Some)
            .ok_or_else(|| Box::new(fail(400, "invalid_input"))),
    }
}

fn backfill(runtime: &impl Runtime, actor: &str, request: &Request) -> Outcome {
    let body = match body_of(request) {
        Ok(body) => body,
        Err(outcome) => return *outcome,
    };
    let from_ts = match opt_ts(&body, "from_ts") {
        Ok(ts) => ts,
        Err(outcome) => return *outcome,
    };
    let to_ts = match opt_ts(&body, "to_ts") {
        Ok(ts) => ts,
        Err(outcome) => return *outcome,
    };
    if let (Some(from), Some(to)) = (from_ts, to_ts) {
        if from > to {
            return fail(400, "invalid_input");
        }
    }
    let service = match load_installed_service(runtime) {
        Ok((_, Some(service), _)) => service,
        Ok(_) => return fail(409, "service_not_configured"),
        Err(error) => return fail(503, &error),
    };
    if reset::fencing(&service) {
        return fail(409, "data_reset_in_progress");
    }
    let existing = match runtime.admin_get(crate::ingest::BACKFILL_KEY) {
        Ok(record) => record,
        Err(error) => return fail(503, &error),
    };
    let generation = existing.as_ref().map(|r| r.generation.clone());
    let restart = body["restart"].as_bool().unwrap_or(false);
    if !restart
        && existing
            .as_ref()
            .and_then(|r| crate::ingest::BackfillJob::deserialize(&r.value).ok())
            .is_some_and(|job| job.status == "running")
    {
        return fail(409, "backfill_in_progress");
    }
    let raw_prefix = format!("{}raw/request/", scope(&service));
    let after_key = from_ts
        .map(|from| {
            let min = from - (from % 60);
            format!("{raw_prefix}{}/", crate::ingest::minute_dir(min as i64))
        })
        .unwrap_or_default();
    let to_key = to_ts
        .map(|to| {
            let next_min = (to - (to % 60)) + 60;
            format!(
                "{raw_prefix}{}/",
                crate::ingest::minute_dir(next_min as i64)
            )
        })
        .unwrap_or_default();
    let now = runtime.now();
    let job = crate::ingest::BackfillJob {
        status: "running".into(),
        actor: actor.into(),
        started_at: now,
        updated_at: now,
        from_ts,
        to_ts,
        after_key,
        to_key,
        scanned: 0,
        planned: 0,
    };
    if let Err(error) = mark_backfill_active(runtime, now) {
        return fail(503, &error);
    }
    let value = serde_json::to_value(&job).unwrap_or(Value::Null);
    match runtime.admin_cas(crate::ingest::BACKFILL_KEY, generation.as_deref(), &value) {
        Ok(true) => {}
        Ok(false) => return fail(409, "backfill_in_progress"),
        Err(error) => return fail(503, &error),
    }
    let target = match (from_ts, to_ts) {
        (None, None) => "full".to_owned(),
        (from, to) => format!("{}:{}", from.unwrap_or(0), to.unwrap_or(0)),
    };
    done(
        json!({"backfill": job}),
        Some(("log_backfill_requested", target)),
    )
}

fn mark_history_active(runtime: &impl Runtime, now: u64) -> Result<(), String> {
    let hold_until = now.saturating_add(super::HISTORY_HOLD_S);
    for _ in 0..3 {
        let record = runtime.admin_get("cron:state")?;
        let (generation, mut state) = match record {
            Some(record) => (
                Some(record.generation),
                if record.value.is_object() {
                    record.value
                } else {
                    serde_json::to_value(super::model::CronState::default())
                        .unwrap_or_else(|_| json!({}))
                },
            ),
            None => (
                None,
                serde_json::to_value(super::model::CronState::default())
                    .unwrap_or_else(|_| json!({})),
            ),
        };
        state["delete_history_active"] = Value::Bool(true);
        state["delete_history_hold_until"] = Value::from(hold_until);
        if runtime.admin_cas("cron:state", generation.as_deref(), &state)? {
            return Ok(());
        }
    }
    Err("cron_state_conflict".into())
}

fn mark_backfill_active(runtime: &impl Runtime, now: u64) -> Result<(), String> {
    let hold_until = now.saturating_add(super::BACKFILL_HOLD_S);
    for _ in 0..3 {
        let record = runtime.admin_get("cron:state")?;
        let (generation, mut state) = match record {
            Some(record) => (
                Some(record.generation),
                if record.value.is_object() {
                    record.value
                } else {
                    serde_json::to_value(super::model::CronState::default())
                        .unwrap_or_else(|_| json!({}))
                },
            ),
            None => (
                None,
                serde_json::to_value(super::model::CronState::default())
                    .unwrap_or_else(|_| json!({})),
            ),
        };
        state["backfill_active"] = Value::Bool(true);
        state["backfill_hold_until"] = Value::from(hold_until);
        if !state["jobs"].is_object() {
            state["jobs"] = json!({});
        }
        if !state["jobs"]["ingest"].is_object() {
            state["jobs"]["ingest"] = json!({});
        }
        state["jobs"]["ingest"]["more_pending"] = Value::Bool(true);
        state["jobs"]["ingest"]["retry_after"] = Value::from(0);
        state["jobs"]["ingest"]["idle_streak"] = Value::from(0);
        if runtime.admin_cas("cron:state", generation.as_deref(), &state)? {
            return Ok(());
        }
    }
    Err("cron_state_conflict".into())
}

/// Makes maintenance read `storage:reconcile` now instead of at the next scheduled time.
pub(super) fn mark_reconcile_requested(runtime: &impl Runtime, now: u64) -> Result<(), String> {
    let hold_until = now.saturating_add(super::RECONCILE_HOLD_S);
    for _ in 0..3 {
        let record = runtime.admin_get("cron:state")?;
        let (generation, mut state) = match record {
            Some(record) => (
                Some(record.generation),
                if record.value.is_object() {
                    record.value
                } else {
                    serde_json::to_value(super::model::CronState::default())
                        .unwrap_or_else(|_| json!({}))
                },
            ),
            None => (
                None,
                serde_json::to_value(super::model::CronState::default())
                    .unwrap_or_else(|_| json!({})),
            ),
        };
        state["reconcile_next_at"] = Value::from(0);
        state["reconcile_hold_until"] = Value::from(hold_until);
        if runtime.admin_cas("cron:state", generation.as_deref(), &state)? {
            return Ok(());
        }
    }
    Err("cron_state_conflict".into())
}

fn reconcile(runtime: &impl Runtime, actor: &str) -> Outcome {
    if let Err(error) = mark_reconcile_requested(runtime, runtime.now()) {
        return fail(503, &error);
    }
    match retention::request_storage_reconcile(runtime, actor) {
        Ok(started) => done(
            json!({"started": started}),
            started.then(|| ("storage_reconcile_requested", "storage".into())),
        ),
        Err(error) => fail(503, &error),
    }
}

pub struct TickContext<'a> {
    pub service: &'a Service,
    pub access_key: &'a str,
    pub secret_key: &'a str,
    pub run_id: &'a str,
    pub tick_id: &'a str,
    pub trigger: &'a str,
    pub actor: &'a str,
    pub bucket: u64,
    pub started: Instant,
}

/// Maintenance stages in `cron:state.maint_next` round-robin order. Each clock tick dispatches
/// one stage execution, which runs the first of these, from `maint_next` on, that has work.
/// `request_compact` is listed for its cron row and schedule entry but runs on its own job
/// ([`compact_execution`]), not in the rotation.
pub const MAINT_STAGES: [&str; 8] = [
    "retention_sweep",
    "log_compact",
    "delete_history",
    "storage_reconcile",
    "summary_bundle",
    "request_compact",
    "delete_data",
    "ngwaf_bots",
];

/// Calls kept back for the cron_runs outbox write and the sweep marker after a stage.
const TAIL: u32 = 3;
/// Calls kept back on synchronous HTTP admin routes for `ProjectedStore`
/// `record_admin_action` (6 KV calls: 2 snapshot reads + 1 root CAS + 2 audit projection calls
/// + 1 projection marker) and request buffer flush (1). (`last_sweep` folds into `retention:state`.)
const AUDIT_TAIL: u32 = 8;

pub(super) struct MaintOutcome {
    /// Index into `MAINT_STAGES` of the stage that did work, if any.
    pub(super) ran: Option<usize>,
    /// Where the next tick's stage execution starts.
    pub(super) next: usize,
    pub(super) rows: Vec<StageRow>,
    pub(super) worker_executions_metrics: Vec<telemetry::execution::WorkerExecutionMetrics>,
    /// Delete Data stopped only for this execution's budget, with more to delete now.
    pub(super) delete_pending: bool,
    /// `summary_bundle`'s turn came and it left work (`Some(true)`) or none (`Some(false)`);
    /// `None` when the rotation did not reach it.
    pub(super) bundle_pending: Option<bool>,
    /// Whether `delete_history` saw an unfinished job (`Some(true)`), none (`Some(false)`), or
    /// was skipped/unobserved (`None`).
    pub(super) delete_history_active: Option<bool>,
    /// Earliest Unix second at which `storage_reconcile` should next read `storage:reconcile`.
    pub(super) reconcile_next_at: Option<u64>,
    /// True only when all maintenance stages were actually checked without hitting budget stops.
    pub(super) idle: bool,
    /// Sub-worker `fos_usage` rows forwarded back to the tick in the stage response envelope.
    pub(super) usage_rows: Vec<Value>,
}

pub(super) struct CompactOutcome {
    /// The request then the RUM compaction row, for those that ran.
    pub(super) rows: Vec<StageRow>,
    pub(super) worker_executions_metrics: Vec<telemetry::execution::WorkerExecutionMetrics>,
    /// At least one request or RUM dataset can use a catch-up pass.
    pub(super) compact_pending: bool,
    pub(super) idle: super::schedule::CompactIdle,
    /// Future compaction check timestamp when idle, capped by the dispatcher.
    pub(super) next_check_at: Option<u64>,
    /// Sub-worker `fos_usage` rows forwarded back to the tick in the stage response envelope.
    pub(super) usage_rows: Vec<Value>,
}

/// A maintenance execution runs no rotating stage once the Delete Data step left it past this.
const ROTATING_VCPU_MS: u64 = 300;

/// Runs the first maintenance stage at or after `start` (cyclically) that has work, and writes
/// its cron_runs row (a sweep that ran but found nothing to delete writes none, as before).
/// Stages with nothing to do cost one or two reads and pass the turn on in the same execution.
/// `next` is the stage after the one that ran, or `start` when none did. The rotation skips
/// request compaction, which has its own job and execution.
pub(super) fn maintenance_stage(
    runtime: &impl Runtime,
    tick: &TickContext<'_>,
    settings: &OperationalLogSettings,
    start: usize,
    allow_history: bool,
    allow_reconcile: bool,
    defer_bundle: bool,
) -> MaintOutcome {
    let buffer = LogBuffer::new(&tick.service.service_id, &format!("{}-maint", tick.run_id));
    let store = Store {
        runtime,
        service: tick.service,
        access_key: tick.access_key.to_owned(),
        secret_key: tick.secret_key.to_owned(),
        started: tick.started,
        vcpu_start: 0,
    };
    let start = start % MAINT_STAGES.len();
    let mut outcome = MaintOutcome {
        ran: None,
        next: start,
        rows: Vec::new(),
        worker_executions_metrics: Vec::new(),
        delete_pending: false,
        bundle_pending: None,
        delete_history_active: None,
        reconcile_next_at: None,
        idle: false,
        usage_rows: Vec::new(),
    };
    let fencing = reset::fencing(tick.service);
    if store.within_wall() {
        outcome.rows.extend(reset::reset_stage(&store));
    }
    // A rotating stage checks the execution's vCPU only between units of work, so none follows
    // a reset step that already spent much of the allowance.
    let spent = runtime.vcpu_ms() > ROTATING_VCPU_MS;
    let reset_ran = !outcome.rows.is_empty();
    for offset in 0..MAINT_STAGES.len() {
        let index = (start + offset) % MAINT_STAGES.len();
        if spent || !store.within_wall() {
            break;
        }
        if index == 5 || (index == 6 && reset_ran) || (fencing && matches!(index, 0 | 3 | 4 | 7)) {
            if index == 4 {
                outcome.bundle_pending = Some(false);
            }
            continue;
        }
        let row = match index {
            0 => sweep_stage(&store, &buffer, tick.run_id, settings)
                .or_else(|| catalog_gc_stage(&store, settings)),
            1 => compact_stage(
                &store,
                &buffer,
                tick.run_id,
                settings,
                &mut outcome.worker_executions_metrics,
                &mut outcome.usage_rows,
            ),
            2 => {
                if !allow_history {
                    None
                } else {
                    let (row, active) = history_stage(&store, settings);
                    outcome.delete_history_active = active;
                    row
                }
            }
            3 => {
                if !allow_reconcile {
                    None
                } else {
                    let (row, next_at) = reconcile_stage(&store);
                    outcome.reconcile_next_at = next_at;
                    row
                }
            }
            4 => bundle_stage(
                &store,
                &mut outcome.worker_executions_metrics,
                &mut outcome.usage_rows,
                defer_bundle,
            ),
            6 => reset::reset_stage(&store),
            7 => ngwaf_bots_stage(&store),
            _ => unreachable!("MAINT_STAGES has eight entries; request_compact has its own job"),
        };
        if index == 4 {
            outcome.bundle_pending = Some(
                row.as_ref()
                    .is_some_and(|row| row.more_pending && row.outcome != "error"),
            );
        }
        if let Some(row) = row {
            outcome.rows.push(row);
            outcome.ran = Some(index);
            outcome.next = (index + 1) % MAINT_STAGES.len();
            break;
        }
    }
    outcome.delete_pending = outcome
        .rows
        .iter()
        .any(|row| row.kind == "delete_data" && row.more_pending);
    outcome.idle = outcome.ran.is_none()
        && !outcome.delete_pending
        && outcome.bundle_pending != Some(true)
        && !spent
        && store.within_wall()
        && runtime.admin_remaining_calls()
            >= bundle::STAGE_CALL_RESERVE.max(TAIL + 1) + MIN_BUNDLE_CALLS;
    for row in outcome.rows.iter().filter(|row| row.outcome != "idle") {
        write_log(
            runtime,
            &buffer,
            WritableLogKind::CronRuns,
            row.json(
                tick.run_id,
                tick.tick_id,
                tick.trigger,
                tick.actor,
                tick.bucket,
            ),
        );
    }
    if let Some(error) = telemetry::flush_request_buffer(runtime, &buffer).outbox_error {
        runtime.admin_event(json!({"event": "log.outbox_error", "error": error}));
    }
    outcome
}

/// The compaction execution: its own job, dispatched beside the ingest fan-out on its own
/// cadence, with the whole stage wall time for chained worker passes. Request compaction runs
/// first, holding back [`RUM_COMPACT_RESERVE`] when a RUM table is due, then RUM compaction.
/// Writes a cron_runs row for each that did anything.
pub(super) fn compact_execution(runtime: &impl Runtime, tick: &TickContext<'_>) -> CompactOutcome {
    let buffer = LogBuffer::new(
        &tick.service.service_id,
        &format!("{}-compact", tick.run_id),
    );
    let store = Store {
        runtime,
        service: tick.service,
        access_key: tick.access_key.to_owned(),
        secret_key: tick.secret_key.to_owned(),
        started: tick.started,
        vcpu_start: 0,
    };
    let mut outcome = CompactOutcome {
        rows: Vec::new(),
        worker_executions_metrics: Vec::new(),
        compact_pending: false,
        idle: Default::default(),
        next_check_at: None,
        usage_rows: Vec::new(),
    };
    if reset::fencing(tick.service) || !store.within_wall() {
        return outcome;
    }
    let rum_enabled = tick.service.rum.enabled
        && tick.service.compaction.target_bytes().is_some()
        && tick.service.data_reset.is_none();
    let rum_cache_key = rum_enabled.then(|| rum_compact_check_cache_key(tick.service));
    let rum_deferred = rum_cache_key
        .as_deref()
        .is_some_and(|key| rum_compact_check_deferred(runtime, key, runtime.now()));
    let (mut rum_due, mut rum_verified, mut rum_next_check) = if rum_deferred {
        (Vec::new(), false, None)
    } else {
        rum_compact_due(&store)
    };
    let reserve = if rum_due.is_empty() {
        Duration::ZERO
    } else {
        RUM_COMPACT_RESERVE
    };
    let mut req_next_check = None;
    let row = request_compact_stage(
        &store,
        &buffer,
        tick.run_id,
        &mut outcome,
        &mut req_next_check,
        reserve,
    );
    let req_backlog = row
        .as_ref()
        .is_some_and(|r| r.backlog && r.outcome != "error");
    if rum_deferred && !req_backlog {
        (rum_due, rum_verified, rum_next_check) = rum_compact_due(&store);
    }
    outcome.idle.rum_compact = rum_due.is_empty();
    let rum_row = (!rum_due.is_empty() && store.within_wall())
        .then(|| rum_compact_stage(&store, &buffer, tick.run_id, &mut outcome, &rum_due))
        .flatten();
    outcome.idle.rum_compact &= rum_verified;
    if let Some(key) = rum_cache_key.as_deref() {
        if !rum_deferred && req_backlog && rum_due.is_empty() && rum_verified {
            let now = runtime.now();
            let until = rum_next_check
                .unwrap_or_else(|| now.saturating_add(super::schedule::COMPACT_INTERVAL_S))
                .min(now.saturating_add(super::schedule::COMPACT_INTERVAL_S));
            if until > now {
                store_rum_compact_check_defer(runtime, key, until, now);
            }
        } else if rum_deferred && !req_backlog {
            store_rum_compact_check_defer(runtime, key, 0, runtime.now());
        }
    }
    for row in row.iter().chain(&rum_row) {
        outcome.compact_pending |= row.backlog && row.outcome != "error";
        if row.outcome != "idle" {
            write_log(
                runtime,
                &buffer,
                WritableLogKind::CronRuns,
                row.json(
                    tick.run_id,
                    tick.tick_id,
                    tick.trigger,
                    tick.actor,
                    tick.bucket,
                ),
            );
        }
    }
    outcome.rows.extend(row.into_iter().chain(rum_row));
    let rum_all_clear = !tick.service.rum.enabled || outcome.idle.rum_compact;
    if outcome.idle.request_compact && rum_all_clear && !outcome.compact_pending {
        let now = runtime.now();
        outcome.next_check_at = [
            req_next_check,
            if tick.service.rum.enabled {
                rum_next_check
            } else {
                None
            },
        ]
        .into_iter()
        .flatten()
        .filter(|at| *at > now)
        .min()
        .map(|at| at.min(now.saturating_add(compaction::REQUEST_IDLE_CHECK_S)));
    }
    if let Some(error) = telemetry::flush_request_buffer(runtime, &buffer).outbox_error {
        runtime.admin_event(json!({"event": "log.outbox_error", "error": error}));
    }
    outcome
}

fn enough(runtime: &impl Runtime, needed: u32) -> bool {
    admit_stage(runtime.admin_remaining_calls(), TAIL + needed)
}

pub(super) fn caller(runtime: &impl Runtime, name: &'static str) {
    if let Some(usage) = runtime.usage_agg() {
        usage.set_caller(name);
    }
}

/// Records deleted Parquet keys in `ingest_files` in bounded batches so each row stays well
/// below `telemetry::MAX_ROW_BYTES`.
fn write_parquet_deleted_logs(
    runtime: &impl Runtime,
    buffer: &LogBuffer,
    run_id: &str,
    dataset: &str,
    keys: &[String],
) {
    const MAX_JSON_BYTES: usize = 2400;
    let mut batch: Vec<&str> = Vec::new();
    let mut batch_bytes = 2; // "[]"
    for key in keys {
        let encoded_len = serde_json::to_string(key).map_or(key.len() + 2, |s| s.len());
        let sep = usize::from(!batch.is_empty());
        if !batch.is_empty() && batch_bytes + sep + encoded_len > MAX_JSON_BYTES {
            write_log(
                runtime,
                buffer,
                WritableLogKind::IngestFiles,
                json!({
                    "run_id": run_id,
                    "dataset": dataset,
                    "status": "parquet_deleted",
                    "output_keys_json": json!(batch).to_string(),
                }),
            );
            batch.clear();
            batch_bytes = 2;
        }
        batch_bytes += usize::from(!batch.is_empty()) + encoded_len;
        batch.push(key.as_str());
    }
    if !batch.is_empty() {
        write_log(
            runtime,
            buffer,
            WritableLogKind::IngestFiles,
            json!({
                "run_id": run_id,
                "dataset": dataset,
                "status": "parquet_deleted",
                "output_keys_json": json!(batch).to_string(),
            }),
        );
    }
}

fn write_parquet_deleted_entries(
    runtime: &impl Runtime,
    buffer: &LogBuffer,
    run_id: &str,
    dataset: &str,
    files: &[compact::DeletedOpsFile],
) {
    const MAX_JSON_BYTES: usize = 2400;
    let mut batch: Vec<Value> = Vec::new();
    let mut batch_bytes = 2; // "[]"
    for file in files {
        let entry = json!({
            "key": file.key,
            "bytes": file.bytes,
            "created_at": file.created_at.saturating_mul(1000),
        });
        let encoded_len = serde_json::to_string(&entry).map_or(file.key.len() + 48, |s| s.len());
        let sep = usize::from(!batch.is_empty());
        if !batch.is_empty() && batch_bytes + sep + encoded_len > MAX_JSON_BYTES {
            write_log(
                runtime,
                buffer,
                WritableLogKind::IngestFiles,
                json!({
                    "run_id": run_id,
                    "dataset": dataset,
                    "status": "parquet_deleted",
                    "output_keys_json": json!(batch).to_string(),
                }),
            );
            batch.clear();
            batch_bytes = 2;
        }
        batch_bytes += usize::from(!batch.is_empty()) + encoded_len;
        batch.push(entry);
    }
    if !batch.is_empty() {
        write_log(
            runtime,
            buffer,
            WritableLogKind::IngestFiles,
            json!({
                "run_id": run_id,
                "dataset": dataset,
                "status": "parquet_deleted",
                "output_keys_json": json!(batch).to_string(),
            }),
        );
    }
}

/// The retention sweep, every `SWEEP_INTERVAL_S` or until a started sweep completes.
fn sweep_stage<R: Runtime>(
    store: &Store<'_, R>,
    buffer: &LogBuffer,
    run_id: &str,
    settings: &OperationalLogSettings,
) -> Option<StageRow> {
    let runtime = store.runtime;
    caller(runtime, "cron:retention");
    let reserve = retention::STAGE_CALL_RESERVE.max(TAIL + 1);
    if !admit_stage(runtime.admin_remaining_calls(), reserve + 3) {
        return None;
    }
    let state_record = runtime.admin_get(retention::STATE_KEY).ok()?;
    let last = state_record
        .as_ref()
        .and_then(|record| retention::last_sweep_of(&record.value));
    let resume_from = last
        .as_ref()
        .filter(|last| !last.complete)
        .map_or(0, |last| last.next);
    let due = last.as_ref().is_none_or(|last| {
        !last.complete || runtime.now().saturating_sub(last.at) >= SWEEP_INTERVAL_S
    });
    if !due {
        return None;
    }
    let mut row = StageRow::new("retention_sweep", runtime.now());
    let span = VcpuSpan::start(runtime);
    let began = Instant::now();
    let before = runtime.admin_remaining_calls();
    match retention::retention_sweep_from_state(
        store,
        settings,
        reserve,
        None,
        resume_from,
        Some(state_record),
        true,
    ) {
        Ok(report) => {
            if !report.deleted_keys.is_empty() {
                write_parquet_deleted_logs(
                    runtime,
                    buffer,
                    run_id,
                    "retention",
                    &report.deleted_keys,
                );
            }
            row.deleted = report.deleted;
            row.bytes = report.bytes;
            row.more_pending = report.more_pending;
            row.details = Some(json!({"datasets": report.datasets, "failed": report.failed}));
            // Logged even when nothing expired, so the six-hourly cadence shows in cron_runs.
            row.outcome = if report.more_pending {
                "partial"
            } else {
                "done"
            };
        }
        Err(error) => {
            row.outcome = "error";
            row.error = Some(error);
        }
    }
    finish_row(runtime, &mut row, before, began, &span);
    Some(row)
}

/// Daily mark-and-sweep GC for superseded immutable `processed/_catalog/` and `processed/_sources/`.
/// Runs only when `sweep_stage` is idle so it never competes with primary retention.
fn catalog_gc_stage<R: Runtime>(
    store: &Store<'_, R>,
    settings: &OperationalLogSettings,
) -> Option<StageRow> {
    let runtime = store.runtime;
    caller(runtime, "cron:retention");
    let reserve = retention::STAGE_CALL_RESERVE.max(TAIL + 1);
    if !admit_stage(runtime.admin_remaining_calls(), reserve + 3) {
        return None;
    }
    let mut row = StageRow::new("catalog_gc", runtime.now());
    let span = VcpuSpan::start(runtime);
    let began = Instant::now();
    let before = runtime.admin_remaining_calls();
    match crate::ingest::catalog_gc::step(store, settings, reserve) {
        Ok(None) => return None,
        Ok(Some(report)) => {
            row.deleted = report.deleted;
            row.bytes = report.bytes;
            row.more_pending = report.more_pending;
            row.details = Some(json!({"phase": report.phase, "failed": report.failed}));
            row.outcome = if let Some(err) = report.error {
                row.error = Some(err);
                "error"
            } else if report.more_pending {
                "partial"
            } else {
                "done"
            };
        }
        Err(error) => {
            row.outcome = "error";
            row.error = Some(error);
        }
    }
    finish_row(runtime, &mut row, before, began, &span);
    Some(row)
}

fn compact_stage<R: Runtime>(
    store: &Store<'_, R>,
    buffer: &LogBuffer,
    run_id: &str,
    settings: &OperationalLogSettings,
    worker_metrics: &mut Vec<telemetry::execution::WorkerExecutionMetrics>,
    usage_rows: &mut Vec<Value>,
) -> Option<StageRow> {
    let runtime = store.runtime;
    if !settings.compaction_enabled || !enough(runtime, MIN_COMPACT_CALLS) {
        return None;
    }
    let cdn_key = runtime
        .secret("cdn_key")
        .ok()
        .flatten()
        .filter(|key| !key.is_empty())?;
    caller(runtime, "cron:log_compact");
    let mut row = StageRow::new("log_compact", runtime.now());
    let span = VcpuSpan::start(runtime);
    let began = Instant::now();
    let before = runtime.admin_remaining_calls();
    // `TAIL + 2` leaves `TAIL + 1` (4) calls after `log_compact`'s trailing state CAS, keeping
    // `backend_requests_used <= 28` out of 32.
    let (compacted_through, fos_compacted_through) =
        match compact::log_compact(store, &cdn_key, settings, TAIL + 2) {
            Ok(report) => {
                if !report.deleted_files.is_empty() {
                    write_parquet_deleted_entries(
                        runtime,
                        buffer,
                        run_id,
                        "ops",
                        &report.deleted_files,
                    );
                }
                row.listed = report.sources;
                row.files = u64::from(report.chunks);
                row.rows = report.rows;
                row.bytes = report.bytes_written;
                row.deleted = report.deleted;
                row.more_pending = report.more_pending;
                row.error = report.errors.first().cloned();
                if report.chunks > 0 || report.deleted > 0 || report.failed > 0 {
                    row.outcome = if report.more_pending {
                        "partial"
                    } else {
                        "done"
                    };
                } else if row.error.is_some() {
                    row.outcome = "error";
                } else if report.more_pending {
                    row.outcome = "partial";
                }
                (report.compacted_through, report.fos_compacted_through)
            }
            Err(error) => {
                row.outcome = "error";
                row.error = Some(error);
                (None, None)
            }
        };
    // A kind that cannot compact stays pending for weeks, so only a clean backlog defers it.
    if !row.more_pending || row.error.is_some() {
        if store.service.delete_after {
            if let BillingChain::Inline(prepared) = chain_billing_rollup(
                store,
                settings,
                compacted_through,
                worker_metrics,
                usage_rows,
                &mut row,
            ) {
                if runtime.vcpu_ms() < billing_rollup::START_VCPU_MS {
                    roll_up_billing(store, &cdn_key, prepared, &mut row);
                }
            }
        }
        if telemetry::effective_dev_telemetry(runtime) {
            if let FosBillingChain::Inline(prepared) = chain_fos_billing_rollup(
                store,
                settings,
                fos_compacted_through,
                worker_metrics,
                usage_rows,
                &mut row,
            ) {
                if runtime.vcpu_ms() < fos_billing_rollup::START_VCPU_MS {
                    roll_up_fos_billing(store, &cdn_key, prepared, &mut row);
                }
            }
        }
    }
    if row.outcome == "idle" {
        return None;
    }
    finish_row(runtime, &mut row, before, began, &span);
    Some(row)
}

enum BillingChain {
    Handled,
    NotReady,
    Inline(billing_rollup::Prepared),
}

fn roll_up_billing<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    prepared: billing_rollup::Prepared,
    row: &mut StageRow,
) {
    match billing_rollup::billing_rollup_with_state(store, cdn_key, TAIL + 2, prepared) {
        Ok(report) => record_billing(row, report, None),
        Err(error) => {
            row.outcome = "error";
            row.error = Some(error);
        }
    }
}

fn collect_usage_rows(reply: &Value, out: &mut Vec<Value>) {
    if let Some(rows) = reply["usage"].as_array() {
        out.extend(rows.iter().filter(|value| value.is_object()).cloned());
    }
}

/// Hands a billing backlog to chained worker passes, or returns the loaded state for inline
/// execution when there is no backlog or a worker cannot be dispatched.
fn chain_billing_rollup<R: Runtime>(
    store: &Store<'_, R>,
    settings: &OperationalLogSettings,
    compacted_through: Option<i64>,
    worker_metrics: &mut Vec<telemetry::execution::WorkerExecutionMetrics>,
    usage_rows: &mut Vec<Value>,
    row: &mut StageRow,
) -> BillingChain {
    let runtime = store.runtime;
    let prepared = match billing_rollup::check_backlog(runtime, settings, compacted_through) {
        Ok(Some(prepared)) if prepared.backlogged => prepared,
        Ok(Some(prepared)) => return BillingChain::Inline(prepared),
        Ok(None) => return BillingChain::NotReady,
        Err(error) => {
            row.outcome = "error";
            row.error = Some(error);
            return BillingChain::Handled;
        }
    };
    let mut total = billing_rollup::BillingReport::default();
    let mut passes = 0u32;
    let mut worker_vcpu = 0u64;
    while passes < MAX_COMPACT_PASSES && enough(runtime, 1) {
        let left =
            crate::ingest::storage::WALL_STOP.saturating_sub(runtime.admin_elapsed(store.started));
        if left < MIN_COMPACT_PASS_WALL {
            break;
        }
        let body = json!({
            "maintenance": "billing_rollup",
            "service": store.service,
            "settings": settings,
            "wall_ms": left.as_millis() as u64,
            "compacted_through": compacted_through,
        });
        let requests = [(crate::ingest::worker::PATH.to_owned(), body)];
        let reply = runtime
            .worker_dispatch(&requests, left + COMPACT_REPLY_MARGIN)
            .into_iter()
            .next()
            .unwrap_or_else(|| Err("billing_worker_reply_missing".into()));
        if matches!(&reply, Err(err) if crate::shell::is_worker_dispatch_forbidden(err)) {
            break;
        }
        passes += 1;
        worker_metrics.push(telemetry::execution::WorkerExecutionMetrics::from_reply(
            "billing_rollup",
            None,
            reply.as_ref().ok(),
        ));
        let report = reply.and_then(|reply| {
            worker_vcpu += reply["vcpu_ms"].as_u64().unwrap_or(0);
            collect_usage_rows(&reply, usage_rows);
            if reply["status"] != "ok" {
                return Err(reply["error"]
                    .as_str()
                    .unwrap_or("billing_worker_failed")
                    .to_owned());
            }
            billing_rollup::BillingReport::deserialize(&reply["report"]).map_err(|e| e.to_string())
        });
        let next = match report {
            Ok(next) => next,
            Err(error) => {
                total.errors.push(error);
                total.more_pending = true;
                break;
            }
        };
        let progressed = next.parts > 0 || next.deleted > 0;
        total.parts += next.parts;
        total.sources += next.sources;
        total.bytes += next.bytes;
        total.deleted += next.deleted;
        total.more_pending = next.more_pending;
        total.errors.extend(next.errors);
        if !progressed || next.conflict || !total.more_pending || !total.errors.is_empty() {
            break;
        }
    }
    if passes == 0 {
        return BillingChain::Inline(prepared);
    }
    record_billing(row, total, Some((passes, worker_vcpu)));
    BillingChain::Handled
}

/// Adds a rollup to the compaction row. `workers` holds the dispatched passes and their vCPU,
/// which the usage page bills beside the row's own.
fn record_billing(
    row: &mut StageRow,
    report: billing_rollup::BillingReport,
    workers: Option<(u32, u64)>,
) {
    let progressed = report.parts > 0 || report.deleted > 0;
    if progressed || workers.is_some() {
        row.more_pending |= report.more_pending;
        if row.outcome != "error" {
            row.outcome = if !progressed && !report.errors.is_empty() {
                "error"
            } else if row.more_pending {
                "partial"
            } else {
                "done"
            };
        }
        let summary = json!({
            "parts": report.parts, "sources": report.sources,
            "bytes": report.bytes, "deleted": report.deleted,
        });
        merge_stage_details(row, "billing_rollup", summary, workers);
    }
    if let Some(error) = report.errors.into_iter().next() {
        if !progressed && row.outcome == "idle" {
            row.outcome = "error";
        }
        row.error.get_or_insert(error);
    }
}

enum FosBillingChain {
    Handled,
    NotReady,
    Inline(fos_billing_rollup::Prepared),
}

fn roll_up_fos_billing<R: Runtime>(
    store: &Store<'_, R>,
    cdn_key: &str,
    prepared: fos_billing_rollup::Prepared,
    row: &mut StageRow,
) {
    match fos_billing_rollup::fos_billing_rollup_with_state(store, cdn_key, TAIL + 2, prepared) {
        Ok(report) => record_fos_billing(row, report, None),
        Err(error) => {
            row.outcome = "error";
            row.error = Some(error);
        }
    }
}

fn chain_fos_billing_rollup<R: Runtime>(
    store: &Store<'_, R>,
    settings: &OperationalLogSettings,
    compacted_through: Option<i64>,
    worker_metrics: &mut Vec<telemetry::execution::WorkerExecutionMetrics>,
    usage_rows: &mut Vec<Value>,
    row: &mut StageRow,
) -> FosBillingChain {
    let runtime = store.runtime;
    let prepared = match fos_billing_rollup::check_backlog(runtime, settings, compacted_through) {
        Ok(Some(prepared)) if prepared.backlogged => prepared,
        Ok(Some(prepared)) => return FosBillingChain::Inline(prepared),
        Ok(None) => return FosBillingChain::NotReady,
        Err(error) => {
            row.outcome = "error";
            row.error = Some(error);
            return FosBillingChain::Handled;
        }
    };
    let mut total = fos_billing_rollup::FosBillingReport::default();
    let mut passes = 0u32;
    let mut worker_vcpu = 0u64;
    while passes < MAX_COMPACT_PASSES && enough(runtime, 1) {
        let left =
            crate::ingest::storage::WALL_STOP.saturating_sub(runtime.admin_elapsed(store.started));
        if left < MIN_COMPACT_PASS_WALL {
            break;
        }
        let body = json!({
            "maintenance": "fos_billing_rollup",
            "service": store.service,
            "settings": settings,
            "wall_ms": left.as_millis() as u64,
            "compacted_through": compacted_through,
        });
        let requests = [(crate::ingest::worker::PATH.to_owned(), body)];
        let reply = runtime
            .worker_dispatch(&requests, left + COMPACT_REPLY_MARGIN)
            .into_iter()
            .next()
            .unwrap_or_else(|| Err("fos_billing_worker_reply_missing".into()));
        if matches!(&reply, Err(err) if crate::shell::is_worker_dispatch_forbidden(err)) {
            break;
        }
        passes += 1;
        worker_metrics.push(telemetry::execution::WorkerExecutionMetrics::from_reply(
            "fos_billing_rollup",
            None,
            reply.as_ref().ok(),
        ));
        let report = reply.and_then(|reply| {
            worker_vcpu += reply["vcpu_ms"].as_u64().unwrap_or(0);
            collect_usage_rows(&reply, usage_rows);
            if reply["status"] != "ok" {
                return Err(reply["error"]
                    .as_str()
                    .unwrap_or("fos_billing_worker_failed")
                    .to_owned());
            }
            fos_billing_rollup::FosBillingReport::deserialize(&reply["report"])
                .map_err(|e| e.to_string())
        });
        let next = match report {
            Ok(next) => next,
            Err(error) => {
                total.errors.push(error);
                total.more_pending = true;
                break;
            }
        };
        let progressed = next.parts > 0 || next.deleted > 0;
        total.parts += next.parts;
        total.sources += next.sources;
        total.bytes += next.bytes;
        total.deleted += next.deleted;
        total.more_pending = next.more_pending;
        total.errors.extend(next.errors);
        if !progressed || next.conflict || !total.more_pending || !total.errors.is_empty() {
            break;
        }
    }
    if passes == 0 {
        return FosBillingChain::Inline(prepared);
    }
    record_fos_billing(row, total, Some((passes, worker_vcpu)));
    FosBillingChain::Handled
}

fn record_fos_billing(
    row: &mut StageRow,
    report: fos_billing_rollup::FosBillingReport,
    workers: Option<(u32, u64)>,
) {
    let progressed = report.parts > 0 || report.deleted > 0;
    if progressed || workers.is_some() {
        row.more_pending |= report.more_pending;
        if row.outcome != "error" {
            row.outcome = if !progressed && !report.errors.is_empty() {
                "error"
            } else if row.more_pending {
                "partial"
            } else {
                "done"
            };
        }
        let summary = json!({
            "parts": report.parts, "sources": report.sources,
            "bytes": report.bytes, "deleted": report.deleted,
        });
        merge_stage_details(row, "fos_billing_rollup", summary, workers);
    }
    if let Some(error) = report.errors.into_iter().next() {
        if !progressed && row.outcome == "idle" {
            row.outcome = "error";
        }
        row.error.get_or_insert(error);
    }
}

fn merge_stage_details(row: &mut StageRow, key: &str, value: Value, workers: Option<(u32, u64)>) {
    let mut details = match row.details.take() {
        Some(Value::Object(map)) => map,
        _ => serde_json::Map::new(),
    };
    details.insert(key.to_owned(), value);
    if let Some((passes, vcpu_ms)) = workers {
        let prev_passes = details.get("passes").and_then(Value::as_u64).unwrap_or(0);
        let prev_vcpu = details
            .get("worker_vcpu_ms")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        details.insert("passes".into(), (prev_passes + u64::from(passes)).into());
        details.insert("worker_vcpu_ms".into(), (prev_vcpu + vcpu_ms).into());
    }
    row.details = Some(Value::Object(details));
}

/// Worker passes one maintenance turn may chain, for compaction or a billing backlog. Each is a
/// fresh worker execution with its own 32-call budget (`ingest::worker::WORKER_CALLS`). A
/// 32-source compact uploads in about two and commits in the next, which writes the state once.
const MAX_COMPACT_PASSES: u32 = 8;
/// The wall time request compaction leaves for RUM compaction when a RUM table is due.
const RUM_COMPACT_RESERVE: Duration = Duration::from_secs(5);
/// A further pass starts only with this much of the stage's wall time left.
const MIN_COMPACT_PASS_WALL: Duration = Duration::from_secs(5);
/// How long past a pass's own wall budget the stage waits for its reply (the old 40 s/45 s gap).
const COMPACT_REPLY_MARGIN: Duration = Duration::from_secs(5);

fn pass_is_last(
    runtime: &impl Runtime,
    started: Instant,
    reserve: Duration,
    passes: u32,
    limit: u32,
) -> bool {
    let left = crate::ingest::storage::WALL_STOP
        .saturating_sub(runtime.admin_elapsed(started))
        .saturating_sub(reserve);
    passes >= limit.min(MAX_COMPACT_PASSES) || !enough(runtime, 2) || left < MIN_COMPACT_PASS_WALL
}

/// Merges small request window files when the service's `compaction` setting asks for it,
/// chaining worker passes while the stage has calls and wall time and the last pass progressed.
/// Chains passes until `reserve` is all that is left of the stage's wall time. Each pass is
/// numbered within the turn `turn`, so a pass can hand its lease to the next.
fn request_compact_stage<R: Runtime>(
    store: &Store<'_, R>,
    buffer: &LogBuffer,
    turn: &str,
    outcome: &mut CompactOutcome,
    req_next_check: &mut Option<u64>,
    reserve: Duration,
) -> Option<StageRow> {
    let runtime = store.runtime;
    store.service.compaction.target_bytes()?;
    if !enough(runtime, MIN_COMPACT_CALLS) {
        return None;
    }
    let watermark = runtime.admin_get(crate::ingest::WATERMARK_KEY).ok()?;
    let catalog = crate::ingest::catalog::head(
        watermark
            .as_ref()
            .map(|record| &record.value)
            .unwrap_or(&Value::Null),
    )
    .ok()?;
    if catalog.version != crate::ingest::catalog::VERSION {
        return None;
    }
    if !catalog.compaction_due && catalog.next_compaction_check > runtime.now() {
        outcome.idle.request_compact = true;
        *req_next_check = Some(catalog.next_compaction_check);
        return None;
    }
    caller(runtime, "cron:request_compact");
    let mut chain = PassChain::new(runtime, "request_compact");
    outcome.idle.request_compact = chain.run(
        store,
        buffer,
        &mut outcome.worker_executions_metrics,
        &mut outcome.usage_rows,
        PassTarget {
            reserve,
            limit: MAX_COMPACT_PASSES,
            table: None,
            turn,
        },
    );
    if outcome.idle.request_compact {
        let now = runtime.now();
        *req_next_check = if !catalog.compaction_due {
            chain
                .next_check_at
                .map(|at| at.min(now.saturating_add(compaction::REQUEST_IDLE_CHECK_S)))
                .or_else(|| Some(now.saturating_add(compaction::REQUEST_IDLE_CHECK_S)))
                .filter(|at| *at > now)
        } else {
            Some(now.saturating_add(compaction::REQUEST_MIN_AGE_S))
        };
    }
    chain.finish(runtime)
}

const RUM_COMPACT_CHECK_CACHE_RESERVE: u32 = 4;

fn rum_compact_check_cache_key(service: &Service) -> String {
    format!(
        "fla-rum-compact-check:v1:{}:{}:{}:{}",
        transport::encode(&service.service_id),
        transport::encode(&service.fos_region),
        transport::encode(&service.fos_bucket),
        transport::encode(&service.fos_prefix),
    )
}

fn rum_compact_check_deferred(runtime: &impl Runtime, key: &str, now: u64) -> bool {
    if crate::shell::cache_ops_remaining(runtime) <= RUM_COMPACT_CHECK_CACHE_RESERVE {
        return false;
    }
    let Ok(Some((body, _))) = runtime.core_cache_lookup(key) else {
        return false;
    };
    serde_json::from_slice::<Value>(&body)
        .ok()
        .and_then(|value| value["next_check_at"].as_u64())
        .is_some_and(|until| until > now)
}

fn store_rum_compact_check_defer(runtime: &impl Runtime, key: &str, until: u64, now: u64) {
    if crate::shell::cache_ops_remaining(runtime) <= RUM_COMPACT_CHECK_CACHE_RESERVE {
        return;
    }
    let ttl = Duration::from_secs(until.saturating_sub(now).max(1));
    let _ = runtime.core_cache_put(
        key,
        &[],
        ttl,
        json!({"next_check_at": until}).to_string().into_bytes(),
        Vec::new(),
    );
}

/// The RUM tables whose compaction state asks for a pass, when the service compacts and RUM is
/// on. The second value rules out an idle verdict when any check was skipped or failed; the third
/// holds the earliest `next_check` across verified idle tables.
fn rum_compact_due<R: Runtime>(store: &Store<'_, R>) -> (Vec<&'static str>, bool, Option<u64>) {
    let runtime = store.runtime;
    let service = store.service;
    if service.compaction.target_bytes().is_none()
        || !service.rum.enabled
        || service.data_reset.is_some()
        || !enough(
            runtime,
            MIN_COMPACT_CALLS + compaction::RUM_TABLES.len() as u32 + 1,
        )
    {
        return (Vec::new(), false, None);
    }
    let now = runtime.now();
    let watermark = runtime.admin_get(&crate::ingest::watermark_key(crate::ingest::rum::STREAM));
    let mut verified = watermark.is_ok();
    let rum_watermark = watermark.ok().flatten();
    let mut due = Vec::new();
    let mut min_next_check: Option<u64> = None;
    for table in compaction::RUM_TABLES {
        let key = compaction::Dataset::Rum(table).state_key();
        let Ok(record) = runtime.admin_get(key) else {
            verified = false;
            continue;
        };
        let state = record.as_ref().map(|r| &r.value);
        let marker = compaction::rum_table_marker(table, rum_watermark.as_ref());
        if compaction::rum_due(state, marker.as_deref(), now) {
            due.push(table);
        } else {
            // rum_due schedules work, not lease or pending-state confirmation.
            let next_check = state.and_then(|value| {
                let lease_ok = value["lease_until"].as_u64().unwrap_or(0) <= now;
                value["next_check"]
                    .as_u64()
                    .filter(|at| lease_ok && *at > now)
            });
            verified &= next_check.is_some();
            if let Some(at) = next_check {
                min_next_check = Some(min_next_check.map_or(at, |m| m.min(at)));
            }
        }
    }
    (due, verified, min_next_check)
}

/// Merges small RUM window files of all `due` tables in shared worker executions, chaining
/// passes within the stage's remaining wall time and [`MAX_COMPACT_PASSES`].
fn rum_compact_stage<R: Runtime>(
    store: &Store<'_, R>,
    buffer: &LogBuffer,
    turn: &str,
    outcome: &mut CompactOutcome,
    due: &[&'static str],
) -> Option<StageRow> {
    let runtime = store.runtime;
    let left =
        crate::ingest::storage::WALL_STOP.saturating_sub(runtime.admin_elapsed(store.started));
    if !enough(runtime, MIN_COMPACT_CALLS) || left < MIN_COMPACT_PASS_WALL {
        return None;
    }
    caller(runtime, "cron:rum_compact");
    let mut chain = PassChain::new(runtime, "rum_compact");
    outcome.idle.rum_compact = chain.run_rum_tables(
        store,
        buffer,
        &mut outcome.worker_executions_metrics,
        &mut outcome.usage_rows,
        due,
        turn,
    );
    chain.finish(runtime)
}

/// A compaction row's chain of worker passes and what they reported.
struct PassTarget<'a> {
    reserve: Duration,
    limit: u32,
    table: Option<&'a str>,
    turn: &'a str,
}

const MAX_SESSION_SEG_REASONS: usize = 16;

fn merge_reason_counts(dst: &mut BTreeMap<String, u64>, src: BTreeMap<String, u32>) {
    for (reason, count) in src {
        if count == 0 {
            continue;
        }
        if let Some(entry) = dst.get_mut(&reason) {
            *entry += u64::from(count);
        } else if dst.len() < MAX_SESSION_SEG_REASONS {
            dst.insert(reason, u64::from(count));
        }
    }
}

struct PassChain {
    row: StageRow,
    span: VcpuSpan,
    began: Instant,
    before: u32,
    worker_vcpu: u64,
    worker_calls: u64,
    worker_kv_ops: u64,
    worker_kv_class_a: u64,
    worker_kv_class_b: u64,
    read_backs: u64,
    read_back_retries: u64,
    state_lag_events: u64,
    cas_conflicts: u64,
    bloom_written: u64,
    sources_skipped: u64,
    session_seg_built: u64,
    session_seg_already_built: u64,
    session_seg_skipped: u64,
    session_seg_deferred: u64,
    session_seg_skip_reasons: BTreeMap<String, u64>,
    session_seg_defer_reasons: BTreeMap<String, u64>,
    passes: u32,
    stopped: Option<String>,
    lease_generation: Option<String>,
    errors: Vec<String>,
    failed: u64,
    next_check_at: Option<u64>,
}

impl PassChain {
    fn new(runtime: &impl Runtime, kind: &'static str) -> Self {
        Self {
            row: StageRow::new(kind, runtime.now()),
            span: VcpuSpan::start(runtime),
            began: Instant::now(),
            before: runtime.admin_remaining_calls(),
            worker_vcpu: 0,
            worker_calls: 0,
            worker_kv_ops: 0,
            worker_kv_class_a: 0,
            worker_kv_class_b: 0,
            read_backs: 0,
            read_back_retries: 0,
            state_lag_events: 0,
            cas_conflicts: 0,
            bloom_written: 0,
            sources_skipped: 0,
            session_seg_built: 0,
            session_seg_already_built: 0,
            session_seg_skipped: 0,
            session_seg_deferred: 0,
            session_seg_skip_reasons: BTreeMap::new(),
            session_seg_defer_reasons: BTreeMap::new(),
            passes: 0,
            stopped: None,
            lease_generation: None,
            errors: Vec::new(),
            failed: 0,
            next_check_at: None,
        }
    }

    fn record_worker_meta(
        &mut self,
        usage_rows: &mut Vec<Value>,
        reply: &Value,
    ) -> Result<(), String> {
        self.worker_vcpu += reply["vcpu_ms"].as_u64().unwrap_or(0);
        self.worker_calls += reply["calls"].as_u64().unwrap_or(0);
        self.worker_kv_ops += reply["kv_ops"].as_u64().unwrap_or(0);
        self.worker_kv_class_a += reply["kv_class_a"].as_u64().unwrap_or(0);
        self.worker_kv_class_b += reply["kv_class_b"].as_u64().unwrap_or(0);
        collect_usage_rows(reply, usage_rows);
        if reply["status"] != "ok" {
            return Err(reply["error"]
                .as_str()
                .unwrap_or("compact_worker_failed")
                .to_owned());
        }
        Ok(())
    }

    fn record_report(
        &mut self,
        runtime: &impl Runtime,
        buffer: &LogBuffer,
        dataset: &str,
        turn: &str,
        report: compaction::Report,
    ) -> (bool, bool, bool, bool, bool) {
        let idle = !report.more_pending
            && report.stopped.is_none()
            && report.errors.is_empty()
            && report.failed == 0
            && report.compacts == 0
            && report.deleted == 0
            && report.session_seg_built == 0
            && self.failed == 0
            && self.errors.is_empty();
        if idle {
            self.next_check_at = report.next_check_at;
        }
        for file in &report.created_files {
            write_log(
                runtime,
                buffer,
                WritableLogKind::IngestFiles,
                json!({
                    "run_id": turn,
                    "dataset": dataset,
                    "status": "compacted",
                    "output_keys_json": json!([{"key": file.key, "bytes": file.bytes}]).to_string(),
                    "timestamp": file.at.saturating_mul(1000),
                }),
            );
        }
        if !report.deleted_files.is_empty() {
            write_parquet_deleted_entries(runtime, buffer, turn, dataset, &report.deleted_files);
            let sized: BTreeSet<&str> = report
                .deleted_files
                .iter()
                .map(|f| f.key.as_str())
                .collect();
            let unsized_keys: Vec<String> = report
                .deleted_keys
                .iter()
                .filter(|k| !sized.contains(k.as_str()))
                .cloned()
                .collect();
            if !unsized_keys.is_empty() {
                write_parquet_deleted_logs(runtime, buffer, turn, dataset, &unsized_keys);
            }
        } else if !report.deleted_keys.is_empty() {
            write_parquet_deleted_logs(runtime, buffer, turn, dataset, &report.deleted_keys);
        }
        let row = &mut self.row;
        row.listed += report.sources;
        row.files += u64::from(report.compacts);
        row.rows += report.rows;
        row.bytes += report.bytes_written;
        row.deleted += report.deleted;
        self.failed += report.failed;
        self.read_backs += u64::from(report.read_backs);
        self.read_back_retries += u64::from(report.read_back_retries);
        self.state_lag_events += u64::from(report.state_lag_events);
        self.cas_conflicts += u64::from(report.cas_conflicts);
        self.bloom_written += u64::from(report.bloom_written);
        self.sources_skipped += u64::from(report.sources_skipped);
        self.session_seg_built += u64::from(report.session_seg_built);
        self.session_seg_already_built += u64::from(report.session_seg_already_built);
        self.session_seg_skipped += u64::from(report.session_seg_skipped);
        self.session_seg_deferred += u64::from(report.session_seg_deferred);
        // Call, wall, vCPU and heap stops end only that execution; a fresh pass resets them.
        let blocked = report
            .stop_classification()
            .is_some_and(compaction::StopClassification::blocks_pass_chain);
        let progressed = report.compacts > 0 || report.deleted > 0 || report.session_seg_built > 0;
        let more_pending = report.more_pending;
        let had_error = !report.errors.is_empty();
        self.stopped = report.stopped.or(self.stopped.take());
        self.lease_generation = report.lease_generation.or(self.lease_generation.take());
        self.errors.extend(report.errors);
        merge_reason_counts(
            &mut self.session_seg_skip_reasons,
            report.session_seg_skip_reasons,
        );
        merge_reason_counts(
            &mut self.session_seg_defer_reasons,
            report.session_seg_defer_reasons,
        );
        (idle, more_pending, blocked, progressed, had_error)
    }

    /// Chains passes over the request dataset, or the RUM `table`, until one leaves nothing
    /// pending, is blocked or fails, the stage is down to `reserve` of its wall time, or the
    /// chain has made `limit` passes. A completed, clean empty pass proves idle.
    fn run<R: Runtime>(
        &mut self,
        store: &Store<'_, R>,
        buffer: &LogBuffer,
        worker_metrics: &mut Vec<telemetry::execution::WorkerExecutionMetrics>,
        usage_rows: &mut Vec<Value>,
        target: PassTarget<'_>,
    ) -> bool {
        let PassTarget {
            reserve,
            limit,
            table,
            turn,
        } = target;
        let runtime = store.runtime;
        let maintenance = self.row.kind;
        let mut idle = false;
        let mut pass = 0u32;
        let mut handed_off = false;
        let mut progressed = false;
        let mut catch_up = false;
        loop {
            let left = crate::ingest::storage::WALL_STOP
                .saturating_sub(runtime.admin_elapsed(store.started))
                .saturating_sub(reserve);
            let min_wall = if handed_off {
                Duration::from_secs(3)
            } else {
                MIN_COMPACT_PASS_WALL
            };
            if self.passes >= limit
                || self.passes > 0
                    && (self.passes >= MAX_COMPACT_PASSES || left < min_wall || !enough(runtime, 1))
            {
                break;
            }
            let wall = left.max(min_wall);
            pass += 1;
            self.passes += 1;
            let is_last = pass_is_last(runtime, store.started, reserve, self.passes, limit);
            let mut body = json!({
                "maintenance": maintenance,
                "service": store.service,
                "wall_ms": wall.as_millis() as u64,
                "turn": turn,
                "pass": pass,
                "last": is_last,
            });
            if let Some(table) = table {
                body["table"] = table.into();
            }
            let requests = [(crate::ingest::worker::PATH.to_owned(), body)];
            let reply = runtime
                .worker_dispatch(&requests, wall + COMPACT_REPLY_MARGIN)
                .into_iter()
                .next()
                .unwrap_or_else(|| Err("compact_worker_reply_missing".into()));
            worker_metrics.push(telemetry::execution::WorkerExecutionMetrics::from_reply(
                maintenance,
                None,
                reply.as_ref().ok(),
            ));
            let report = reply.and_then(|reply| {
                self.record_worker_meta(usage_rows, &reply)?;
                compaction::Report::deserialize(&reply["report"]).map_err(|e| e.to_string())
            });
            let report = match report {
                Ok(report) => report,
                Err(error) => {
                    self.errors.push(error);
                    break;
                }
            };
            let dataset = if table.is_some() { "rum" } else { "request" };
            let (pass_idle, more_pending, blocked, pass_progressed, had_error) =
                self.record_report(runtime, buffer, dataset, turn, report);
            idle = pass_idle;
            self.row.more_pending = more_pending;
            // Keep blocked work visible as pending, but don't poll a lease or stale state
            // every two seconds. Only progress on this dataset counts, even within one RUM row.
            progressed |= pass_progressed;
            catch_up = more_pending && (!blocked || progressed);
            if !more_pending || had_error || blocked {
                break;
            }
            handed_off = !is_last;
        }
        self.row.backlog |= catch_up;
        idle
    }

    /// Runs all `due` RUM tables, batching multiple tables into one worker execution and rotating
    /// any deferred tables ahead on subsequent chained passes so none starves.
    fn run_rum_tables<R: Runtime>(
        &mut self,
        store: &Store<'_, R>,
        buffer: &LogBuffer,
        worker_metrics: &mut Vec<telemetry::execution::WorkerExecutionMetrics>,
        usage_rows: &mut Vec<Value>,
        due: &[&'static str],
        turn: &str,
    ) -> bool {
        let runtime = store.runtime;
        let maintenance = self.row.kind;
        let mut active: Vec<&'static str> = due.to_vec();
        let mut idle_tables: BTreeSet<&'static str> = BTreeSet::new();
        let mut progressed_tables: BTreeSet<&'static str> = BTreeSet::new();
        let mut pending_tables: BTreeSet<&'static str> = BTreeSet::new();
        let mut backlog_tables: BTreeSet<&'static str> = BTreeSet::new();
        let mut batch_pass = 0u32;
        let mut handed_off = false;
        while !active.is_empty() {
            let left = crate::ingest::storage::WALL_STOP
                .saturating_sub(runtime.admin_elapsed(store.started));
            let min_wall = if handed_off {
                Duration::from_secs(3)
            } else {
                MIN_COMPACT_PASS_WALL
            };
            if self.passes >= MAX_COMPACT_PASSES
                || (self.passes > 0 && (left < min_wall || !enough(runtime, 1)))
            {
                break;
            }
            let wall = left.max(min_wall);
            batch_pass += 1;
            self.passes += 1;
            let is_last = pass_is_last(
                runtime,
                store.started,
                Duration::ZERO,
                self.passes,
                MAX_COMPACT_PASSES,
            );
            let single = active.len() == 1;
            let body = if single {
                let table = active[0];
                json!({
                    "maintenance": maintenance,
                    "service": store.service,
                    "wall_ms": wall.as_millis() as u64,
                    "turn": format!("{turn}:{table}"),
                    "pass": batch_pass,
                    "last": is_last,
                    "table": table,
                })
            } else {
                json!({
                    "maintenance": maintenance,
                    "service": store.service,
                    "wall_ms": wall.as_millis() as u64,
                    "turn": turn,
                    "pass": batch_pass,
                    "last": is_last,
                    "tables": active,
                })
            };
            let requests = [(crate::ingest::worker::PATH.to_owned(), body)];
            let reply = runtime
                .worker_dispatch(&requests, wall + COMPACT_REPLY_MARGIN)
                .into_iter()
                .next()
                .unwrap_or_else(|| Err("compact_worker_reply_missing".into()));
            worker_metrics.push(telemetry::execution::WorkerExecutionMetrics::from_reply(
                maintenance,
                None,
                reply.as_ref().ok(),
            ));
            let parsed = reply.and_then(|reply| {
                self.record_worker_meta(usage_rows, &reply)?;
                if single {
                    let report = compaction::Report::deserialize(&reply["report"])
                        .map_err(|e| e.to_string())?;
                    Ok(compaction::BatchReport {
                        more_pending: report.more_pending,
                        reports: vec![compaction::TableReport::ok(active[0], report)],
                        ..compaction::BatchReport::default()
                    })
                } else {
                    compaction::BatchReport::deserialize(&reply).map_err(|e| e.to_string())
                }
            });
            let batch = match parsed {
                Ok(batch) => batch,
                Err(error) => {
                    self.errors.push(error);
                    break;
                }
            };
            if batch.stopped.is_some() {
                self.stopped = batch.stopped.or(self.stopped.take());
            }
            let mut seen: BTreeSet<&'static str> = BTreeSet::new();
            let mut retry_after: Vec<&'static str> = Vec::new();
            for entry in batch.reports {
                let Some(table) = compaction::RUM_TABLES
                    .iter()
                    .copied()
                    .find(|t| *t == entry.table)
                else {
                    self.errors.push("compact_table_unknown".into());
                    continue;
                };
                if !seen.insert(table) {
                    continue;
                }
                if entry.status != "ok" {
                    idle_tables.remove(table);
                    pending_tables.remove(table);
                    backlog_tables.remove(table);
                    self.errors.push(
                        entry
                            .error
                            .unwrap_or_else(|| "compact_worker_failed".to_owned()),
                    );
                    continue;
                }
                let Some(report) = entry.report else {
                    idle_tables.remove(table);
                    pending_tables.remove(table);
                    backlog_tables.remove(table);
                    self.errors.push("compact_report_missing".into());
                    continue;
                };
                let table_turn = format!("{turn}:{table}");
                let (table_idle, more_pending, blocked, progressed, had_error) =
                    self.record_report(runtime, buffer, "rum", &table_turn, report);
                if table_idle {
                    idle_tables.insert(table);
                } else {
                    idle_tables.remove(table);
                }
                if progressed {
                    progressed_tables.insert(table);
                }
                if more_pending {
                    pending_tables.insert(table);
                    if !blocked || progressed_tables.contains(table) {
                        backlog_tables.insert(table);
                    } else {
                        backlog_tables.remove(table);
                    }
                    if !blocked && !had_error {
                        retry_after.push(table);
                    }
                } else {
                    pending_tables.remove(table);
                    backlog_tables.remove(table);
                }
            }
            let mut deferred_front: Vec<&'static str> = Vec::new();
            for name in batch.remaining_tables {
                let Some(table) = compaction::RUM_TABLES.iter().copied().find(|t| *t == name)
                else {
                    self.errors.push("compact_table_unknown".into());
                    continue;
                };
                if !seen.insert(table) {
                    continue;
                }
                idle_tables.remove(table);
                pending_tables.insert(table);
                backlog_tables.insert(table);
                deferred_front.push(table);
            }
            for table in &active {
                if !seen.contains(table) {
                    idle_tables.remove(table);
                    self.errors.push("compact_table_report_missing".into());
                }
            }
            // Stop chaining when the worker could not admit even the first table.
            if seen.len() == deferred_front.len() && !deferred_front.is_empty() {
                break;
            }
            handed_off = !is_last && deferred_front.is_empty() && !retry_after.is_empty();
            deferred_front.extend(retry_after);
            active = deferred_front;
        }
        self.row.more_pending = !pending_tables.is_empty();
        self.row.backlog |= !backlog_tables.is_empty();
        due.iter().all(|table| idle_tables.contains(table))
    }

    fn finish(mut self, runtime: &impl Runtime) -> Option<StageRow> {
        let row = &mut self.row;
        row.error = self.errors.first().cloned();
        if self.passes > 0 {
            // Each pass is its own worker execution: its vCPU belongs beside the row, as the
            // ingest rows report it, not inside the admin execution's own `vcpu_ms`.
            let mut details = json!({
                "passes": self.passes,
                "stopped": self.stopped,
                "lease_generation": self.lease_generation,
                "worker_vcpu_ms": self.worker_vcpu,
                "worker_calls": self.worker_calls,
                "worker_kv_ops": self.worker_kv_ops,
                "worker_kv_class_a": self.worker_kv_class_a,
                "worker_kv_class_b": self.worker_kv_class_b,
                "read_backs": self.read_backs,
                "read_back_retries": self.read_back_retries,
                "state_lag_events": self.state_lag_events,
                "cas_conflicts": self.cas_conflicts,
                "bloom_written": self.bloom_written,
                "sources_skipped": self.sources_skipped,
            });
            if let Some(map) = details.as_object_mut() {
                if self.session_seg_built > 0 {
                    map.insert("session_seg_built".into(), self.session_seg_built.into());
                }
                if self.session_seg_already_built > 0 {
                    map.insert(
                        "session_seg_already_built".into(),
                        self.session_seg_already_built.into(),
                    );
                }
                if self.session_seg_skipped > 0 {
                    map.insert(
                        "session_seg_skipped".into(),
                        self.session_seg_skipped.into(),
                    );
                }
                if self.session_seg_deferred > 0 {
                    map.insert(
                        "session_seg_deferred".into(),
                        self.session_seg_deferred.into(),
                    );
                }
                if !self.session_seg_skip_reasons.is_empty() {
                    map.insert(
                        "session_seg_skip_reasons".into(),
                        json!(self.session_seg_skip_reasons),
                    );
                }
                if !self.session_seg_defer_reasons.is_empty() {
                    map.insert(
                        "session_seg_defer_reasons".into(),
                        json!(self.session_seg_defer_reasons),
                    );
                }
            }
            row.details = Some(details);
        }
        if row.files > 0 || row.deleted > 0 || self.failed > 0 || self.session_seg_built > 0 {
            row.outcome = if row.more_pending { "partial" } else { "done" };
        } else if row.error.is_some() {
            row.outcome = "error";
        } else if row.more_pending
            || (self.next_check_at.is_none()
                && self.stopped.as_deref().is_some_and(|s| s != "data_reset"))
        {
            row.outcome = "partial";
        }
        if row.outcome == "idle" {
            return None;
        }
        finish_row(runtime, row, self.before, self.began, &self.span);
        Some(self.row)
    }
}

/// Extra worker passes `bundle_stage` may chain after its inline pass while a backlog remains:
/// bounded by the stage's remaining wall budget (`WALL_STOP - 5s`) and
/// [`BUNDLE_CHAIN_VCPU_STOP_MS`].
const MAX_BUNDLE_WORKER_PASSES: u32 = 16;
/// Stop chaining those passes once the stage's own execution has spent this much vCPU, leaving
/// headroom under 900 ms for the final dispatch, reply decoding, usage rows, and tail.
const BUNDLE_CHAIN_VCPU_STOP_MS: u64 = 750;

fn worker_pass_progressed(report: &bundle::WorkerBundleReport) -> bool {
    report.hours + report.days + report.partials > 0
        || report.deleted > 0
        || report.inventory_blocks > 0
}

/// Merges closed hours' window summaries into hour bundles and closed days into day bundles.
/// When a backlog remains after the inline pass, chains fresh worker executions within the
/// stage's remaining wall budget (like `request_compact_stage`) so multi-hour backlogs drain
/// rapidly without exceeding any single execution's call or vCPU limit.
fn bundle_stage<R: Runtime>(
    store: &Store<'_, R>,
    worker_metrics: &mut Vec<telemetry::execution::WorkerExecutionMetrics>,
    usage_rows: &mut Vec<Value>,
    defer_bundle: bool,
) -> Option<StageRow> {
    let runtime = store.runtime;
    let reserve = bundle::STAGE_CALL_RESERVE.max(TAIL + 1);
    if !admit_stage(runtime.admin_remaining_calls(), reserve + MIN_BUNDLE_CALLS) {
        return None;
    }
    let cdn_key = runtime
        .secret("cdn_key")
        .ok()
        .flatten()
        .filter(|key| !key.is_empty())?;
    caller(runtime, "cron:summary_bundle");
    let mut row = StageRow::new("summary_bundle", runtime.now());
    let span = VcpuSpan::start(runtime);
    let began = Instant::now();
    let before = runtime.admin_remaining_calls();
    // The datasets share the execution's calls and vCPU; `bundle_datasets` alternates which
    // goes first, so a backlog in one cannot hold the others back until it clears.
    let mut pass_cache = bundle::PassCache::default();
    let reports = bundle::bundle_datasets_with_pass_cache(
        store,
        &cdn_key,
        reserve,
        MIN_BUNDLE_CALLS,
        &mut pass_cache,
    );
    if let Ok(ref r) = reports {
        pass_cache.record_idle(r);
    }
    let (request, cmcd, rum, cmcd_first) = match reports {
        Ok(r) => (
            r.request
                .unwrap_or_else(|| Ok(bundle::BundleReport::default())),
            r.cmcd,
            r.rum,
            r.cmcd_first,
        ),
        Err(error) => (Err(error), None, None, false),
    };
    // A leading CMCD or RUM run's work still counts when the request run after it fails.
    let other_ok = matches!(&cmcd, Some(Ok(_))) || matches!(&rum, Some(Ok(_)));
    let request = match (request, other_ok) {
        (Err(error), true) => {
            row.error = Some(error);
            pass_cache.idle_datasets.insert("request".to_owned());
            Ok(bundle::BundleReport {
                more_pending: true,
                ..bundle::BundleReport::default()
            })
        }
        (request, _) => request,
    };
    match request {
        Ok(report) => {
            let mut req_report = bundle::WorkerBundleReport::from(report);
            let mark_report_errors =
                |idle_datasets: &mut BTreeSet<String>,
                 name: &str,
                 report: &bundle::WorkerBundleReport| {
                    if !report.errors.is_empty() {
                        idle_datasets.insert(name.to_owned());
                    }
                };
            mark_report_errors(&mut pass_cache.idle_datasets, "request", &req_report);
            let mut cmcd_report = match cmcd {
                Some(Ok(cmcd)) => {
                    let cmcd = bundle::WorkerBundleReport::from(cmcd);
                    mark_report_errors(&mut pass_cache.idle_datasets, "cmcd_summary", &cmcd);
                    Some(cmcd)
                }
                Some(Err(error)) => {
                    row.error = row.error.take().or(Some(error));
                    pass_cache.idle_datasets.insert("cmcd_summary".to_owned());
                    None
                }
                None => None,
            };
            let mut rum_report = match rum {
                Some(Ok(rum)) => {
                    let rum = bundle::WorkerBundleReport::from(rum);
                    mark_report_errors(&mut pass_cache.idle_datasets, "rum", &rum);
                    Some(rum)
                }
                Some(Err(error)) => {
                    row.error = row.error.take().or(Some(error));
                    pass_cache.idle_datasets.insert("rum".to_owned());
                    None
                }
                None => None,
            };
            let merge_into = |dst: &mut bundle::WorkerBundleReport,
                              src: &bundle::WorkerBundleReport| {
                dst.hours += src.hours;
                dst.days += src.days;
                dst.partials += src.partials;
                dst.sources += src.sources;
                dst.rows += src.rows;
                dst.bytes_written += src.bytes_written;
                dst.deleted += src.deleted;
                dst.discarded += src.discarded;
                dst.inventory_blocks += src.inventory_blocks;
                dst.more_pending = src.more_pending;
                if let Some(stopped) = src.stopped.clone() {
                    let same_reason = dst.stopped.as_deref() == Some(stopped.as_str());
                    dst.stopped = Some(stopped);
                    dst.stop_detail = src
                        .stop_detail
                        .clone()
                        .or_else(|| same_reason.then(|| dst.stop_detail.take()).flatten());
                } else if src.stop_detail.is_some() {
                    dst.stop_detail = src.stop_detail.clone();
                }
                dst.unit = src.unit.clone().or(dst.unit.take());
                dst.fold_ms += src.fold_ms;
                dst.write_ms += src.write_ms;
                dst.backend_calls += src.backend_calls;
                dst.cas_conflicts += src.cas_conflicts;
                dst.errors.extend(src.errors.iter().cloned());
            };
            let any_pending = |req: &bundle::WorkerBundleReport,
                               cmcd: Option<&bundle::WorkerBundleReport>,
                               rum: Option<&bundle::WorkerBundleReport>,
                               idle: &BTreeSet<String>| {
                (req.more_pending && !idle.contains("request"))
                    || cmcd.is_some_and(|c| c.more_pending && !idle.contains("cmcd_summary"))
                    || rum.is_some_and(|r| r.more_pending && !idle.contains("rum"))
            };
            let mut passes = 1u32;
            let mut worker_vcpu = 0u64;
            let first_worker = worker_metrics.len();
            while !defer_bundle
                && passes <= MAX_BUNDLE_WORKER_PASSES
                && any_pending(
                    &req_report,
                    cmcd_report.as_ref(),
                    rum_report.as_ref(),
                    &pass_cache.idle_datasets,
                )
            {
                let left = crate::ingest::storage::WALL_STOP
                    .saturating_sub(runtime.admin_elapsed(store.started));
                if left < MIN_COMPACT_PASS_WALL
                    || !enough(runtime, 4)
                    || runtime.vcpu_ms() >= BUNDLE_CHAIN_VCPU_STOP_MS
                {
                    break;
                }
                let wall = left.max(MIN_COMPACT_PASS_WALL);
                let mut body = json!({
                    "maintenance": "summary_bundle",
                    "service": store.service,
                    "wall_ms": wall.as_millis() as u64,
                });
                if !pass_cache.open_checks.is_empty() {
                    body["open_checks"] = json!(&pass_cache.open_checks);
                }
                if !pass_cache.open_partials.is_empty() {
                    body["open_partials"] = json!(&pass_cache.open_partials);
                }
                if !pass_cache.day_partials.is_empty() {
                    body["day_partials"] = json!(&pass_cache.day_partials);
                }
                if !pass_cache.closed_present.is_empty() {
                    body["closed_present"] = json!(&pass_cache.closed_present);
                }
                if !pass_cache.idle_datasets.is_empty() {
                    body["idle_datasets"] = json!(&pass_cache.idle_datasets);
                }
                if !pass_cache.attempted_datasets.is_empty() {
                    body["attempted_datasets"] = json!(&pass_cache.attempted_datasets);
                }
                if !pass_cache.last_led.is_empty() {
                    body["last_led"] = json!(&pass_cache.last_led);
                }
                if !pass_cache.last_pending.is_empty() {
                    body["last_pending"] = json!(&pass_cache.last_pending);
                }
                let requests = [(crate::ingest::worker::PATH.to_owned(), body)];
                let reply = runtime
                    .worker_dispatch(&requests, wall + COMPACT_REPLY_MARGIN)
                    .into_iter()
                    .next()
                    .unwrap_or_else(|| Err("bundle_worker_reply_missing".into()));
                if matches!(&reply, Err(err) if crate::shell::is_worker_dispatch_forbidden(err)) {
                    break;
                }
                worker_metrics.push(telemetry::execution::WorkerExecutionMetrics::from_reply(
                    "summary_bundle",
                    None,
                    reply.as_ref().ok(),
                ));
                let parsed = reply.and_then(|reply| {
                    worker_vcpu += reply["vcpu_ms"].as_u64().unwrap_or(0);
                    collect_usage_rows(&reply, usage_rows);
                    if reply["status"] != "ok" {
                        return Err(reply["error"]
                            .as_str()
                            .unwrap_or("bundle_worker_failed")
                            .to_owned());
                    }
                    bundle::WorkerDatasetReports::deserialize(&reply["reports"])
                        .map_err(|e| e.to_string())
                });
                let next = match parsed {
                    Ok(next) => next,
                    Err(error) => {
                        row.error = Some(error);
                        break;
                    }
                };
                passes += 1;
                let idle_before = pass_cache.idle_datasets.len();
                pass_cache.record_worker_idle(&next);
                pass_cache.open_checks = next.open_checks;
                pass_cache.open_partials = next.open_partials;
                pass_cache.day_partials = next.day_partials;
                pass_cache.closed_present = next.closed_present;
                pass_cache.attempted_datasets = next.attempted_datasets;
                pass_cache.last_led = next.last_led;
                pass_cache.last_pending = next.last_pending;
                let mut progressed = false;
                if let Some(res) = next.request {
                    match res {
                        Ok(r) => {
                            progressed |= worker_pass_progressed(&r);
                            mark_report_errors(&mut pass_cache.idle_datasets, "request", &r);
                            merge_into(&mut req_report, &r);
                        }
                        Err(e) => {
                            row.error = row.error.take().or(Some(e));
                            pass_cache.idle_datasets.insert("request".to_owned());
                        }
                    }
                }
                if let Some(res) = next.cmcd {
                    match res {
                        Ok(r) => {
                            progressed |= worker_pass_progressed(&r);
                            mark_report_errors(&mut pass_cache.idle_datasets, "cmcd_summary", &r);
                            if let Some(dst) = cmcd_report.as_mut() {
                                merge_into(dst, &r);
                            } else {
                                cmcd_report = Some(r);
                            }
                        }
                        Err(e) => {
                            row.error = row.error.take().or(Some(e));
                            pass_cache.idle_datasets.insert("cmcd_summary".to_owned());
                        }
                    }
                }
                if let Some(res) = next.rum {
                    match res {
                        Ok(r) => {
                            progressed |= worker_pass_progressed(&r);
                            mark_report_errors(&mut pass_cache.idle_datasets, "rum", &r);
                            if let Some(dst) = rum_report.as_mut() {
                                merge_into(dst, &r);
                            } else {
                                rum_report = Some(r);
                            }
                        }
                        Err(e) => {
                            row.error = row.error.take().or(Some(e));
                            pass_cache.idle_datasets.insert("rum".to_owned());
                        }
                    }
                }
                // A worker pass that newly marks a sibling idle unblocks the stalled dataset to
                // run with a fresh budget on the next pass (bounded by the 3 dataset slots).
                if !progressed && pass_cache.idle_datasets.len() == idle_before {
                    break;
                }
            }
            let mut combined = req_report.clone();
            for extra in [cmcd_report.as_ref(), rum_report.as_ref()]
                .into_iter()
                .flatten()
            {
                combined.hours += extra.hours;
                combined.days += extra.days;
                combined.partials += extra.partials;
                combined.sources += extra.sources;
                combined.rows += extra.rows;
                combined.bytes_written += extra.bytes_written;
                combined.deleted += extra.deleted;
                combined.discarded += extra.discarded;
                combined.inventory_blocks += extra.inventory_blocks;
                combined.more_pending |= extra.more_pending;
                combined.backend_calls += extra.backend_calls;
                combined.cas_conflicts += extra.cas_conflicts;
                combined.errors.extend(extra.errors.iter().cloned());
            }
            row.listed = combined.sources;
            row.files = u64::from(combined.hours + combined.days + combined.partials);
            row.rows = combined.rows;
            row.bytes = combined.bytes_written;
            row.deleted = combined.deleted;
            row.more_pending = combined.more_pending;
            row.error = combined.errors.first().cloned().or(row.error.take());
            row.details = Some(json!({
                "passes": passes,
                "worker_vcpu_ms": worker_vcpu,
                // A maintenance-only tick may have no ingest row to carry worker telemetry.
                "bundle_pass_metrics": &worker_metrics[first_worker..],
                "hours": req_report.hours,
                "days": req_report.days,
                "partials": req_report.partials,
                "discarded": combined.discarded,
                "inventory_blocks": combined.inventory_blocks,
                "cas_conflicts": combined.cas_conflicts,
                "stopped": req_report.stopped,
                "stop_detail": req_report.stop_detail,
                "unit": req_report.unit,
                "fold_ms": req_report.fold_ms,
                "write_ms": req_report.write_ms,
                "cmcd_first": cmcd_first,
                "cmcd": cmcd_report.as_ref().map(|c| json!({
                    "hours": c.hours,
                    "days": c.days,
                    "partials": c.partials,
                    "cas_conflicts": c.cas_conflicts,
                    "stopped": c.stopped,
                    "stop_detail": c.stop_detail,
                    "more_pending": c.more_pending,
                })),
                "rum": rum_report.as_ref().map(|r| json!({
                    "hours": r.hours,
                    "days": r.days,
                    "partials": r.partials,
                    "cas_conflicts": r.cas_conflicts,
                    "stopped": r.stopped,
                    "stop_detail": r.stop_detail,
                    "more_pending": r.more_pending,
                })),
            }));
            if row.files > 0 || combined.deleted > 0 {
                row.outcome = if combined.more_pending {
                    "partial"
                } else {
                    "done"
                };
            } else if row.error.is_some() {
                row.outcome = "error";
            } else if combined.more_pending {
                row.outcome = "partial";
            }
        }
        Err(error) => {
            row.outcome = "error";
            row.error = Some(error);
        }
    }
    if row.outcome == "idle" {
        return None;
    }
    finish_row(runtime, &mut row, before, began, &span);
    Some(row)
}

fn history_stage<R: Runtime>(
    store: &Store<'_, R>,
    settings: &OperationalLogSettings,
) -> (Option<StageRow>, Option<bool>) {
    let runtime = store.runtime;
    caller(runtime, "cron:retention");
    if !enough(runtime, 4) {
        return (None, None);
    }
    let record = match runtime.admin_get(JOB_KEY) {
        Ok(Some(record)) => record,
        Ok(None) => return (None, Some(false)),
        Err(_) => return (None, None),
    };
    let mut job = match serde_json::from_value::<HistoryJob>(record.value) {
        Ok(job) => job,
        Err(_) => return (None, Some(false)),
    };
    if job.status == "complete" {
        return (None, Some(false));
    }
    let mut row = StageRow::new("delete_history", runtime.now());
    let span = VcpuSpan::start(runtime);
    let began = Instant::now();
    let before = runtime.admin_remaining_calls();
    let deleted_before = job.deleted;
    match step_history(
        runtime,
        store,
        settings,
        &mut job,
        Some(record.generation),
        TAIL,
    ) {
        Ok(()) => {
            row.deleted = job.deleted - deleted_before;
            row.more_pending = job.status != "complete";
            row.outcome = if row.more_pending { "partial" } else { "done" };
            row.details = Some(json!({"kind": job.kind, "status": job.status}));
            row.error = job.error.clone();
        }
        Err(error) => {
            row.outcome = "error";
            row.error = Some(error);
        }
    }
    let active = job.status != "complete";
    finish_row(runtime, &mut row, before, began, &span);
    (Some(row), Some(active))
}

fn reconcile_stage<R: Runtime>(store: &Store<'_, R>) -> (Option<StageRow>, Option<u64>) {
    let runtime = store.runtime;
    caller(runtime, "cron:storage_reconcile");
    if !enough(runtime, RECONCILE_CALLS) {
        return (None, None);
    }
    let began = Instant::now();
    let span = VcpuSpan::start(runtime);
    let before = runtime.admin_remaining_calls();
    let mut row = StageRow::new("storage_reconcile", runtime.now());
    // Usage needs a recent complete inventory snapshot for live storage; one is taken on its own
    // every `RECONCILE_INTERVAL_S` (the retention sweep's 6 hours).
    // Keep one extra call back so `storage_reconcile` stays within the 28-call cron budget.
    let next_at = match retention::scheduled_storage_reconcile_step_checked(store, TAIL + 1) {
        Ok((Some(report), next_at)) => {
            if let Some(snapshot) = report.snapshot {
                row.outcome = "done";
                row.details = Some(snapshot);
            } else {
                row.outcome = "partial";
                row.more_pending = true;
            }
            next_at
        }
        Ok((None, next_at)) => return (None, next_at),
        Err(retention::StorageReconcileError::Conflict) => {
            row.outcome = "busy";
            row.more_pending = true;
            Some(0)
        }
        Err(error) => {
            row.outcome = "error";
            row.error = Some(error.to_string());
            Some(0)
        }
    };
    finish_row(runtime, &mut row, before, began, &span);
    (Some(row), next_at)
}

fn ngwaf_bots_stage<R: Runtime>(store: &Store<'_, R>) -> Option<StageRow> {
    let runtime = store.runtime;
    caller(runtime, "cron:ngwaf_bots");
    if !enough(runtime, 5) {
        return None;
    }
    let began = Instant::now();
    let span = VcpuSpan::start(runtime);
    let before = runtime.admin_remaining_calls();
    let mut row = StageRow::new("ngwaf_bots", runtime.now());
    match ngwaf_bots::sync_step(store, TAIL) {
        Ok(Some(report)) => {
            row.listed = report.records;
            row.rows = report.added;
            row.files = report.days_written;
            row.more_pending = report.more_pending;
            row.outcome = if report.more_pending {
                "partial"
            } else {
                "done"
            };
            row.details = Some(json!({"pages": report.pages}));
        }
        Ok(None) => return None,
        Err(error) => {
            row.outcome = "error";
            row.error = Some(error);
        }
    }
    finish_row(runtime, &mut row, before, began, &span);
    Some(row)
}

fn finish_row(
    runtime: &impl Runtime,
    row: &mut StageRow,
    calls_before: u32,
    began: Instant,
    span: &VcpuSpan,
) {
    row.calls = calls_before.saturating_sub(runtime.admin_remaining_calls());
    row.duration_ms = began.elapsed().as_millis() as u64;
    row.apply_span(runtime, span);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::Record;
    use crate::shell::KvPage;
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    fn borrowed_matches_owned<T: serde::de::DeserializeOwned + serde::Serialize>(value: &Value) {
        let owned = serde_json::from_value::<T>(value.clone())
            .map(|t| serde_json::to_value(t).unwrap())
            .map_err(|e| e.to_string());
        let borrowed = T::deserialize(value)
            .map(|t| serde_json::to_value(t).unwrap())
            .map_err(|e| e.to_string());
        assert_eq!(borrowed, owned, "{value}");
    }

    #[test]
    fn worker_reports_decode_the_same_from_a_borrowed_reply() {
        let report = json!({
            "compacts": 1, "sources": 2, "rows": 3, "bytes_written": 4, "deleted": 5,
            "failed": 0, "more_pending": false, "errors": ["e"], "stopped": "budget",
        });
        for value in [
            report.clone(),
            json!({"compacts": "1"}),
            json!(null),
            json!([1, 2]),
        ] {
            borrowed_matches_owned::<compaction::Report>(&value);
        }
        for value in [
            json!({"request": {"Err": "x"}, "cmcd": null, "rum": null, "cmcd_first": true}),
            json!({"request": null, "cmcd": null, "rum": null, "cmcd_first": false, "open_checks": {"cmcd_summary": {"1800000000": {"marker": "r1", "next_settle_at": 1800000360}}}}),
            json!({"request": null, "cmcd": null, "rum": null, "cmcd_first": false, "open_partials": {"request": {"1800000000": ["p1"]}}, "day_partials": {"request": {"1799971200": ["dp1"]}}, "closed_present": {"cmcd_summary": {"1799971200": [1799971200]}}}),
            json!({"request": {"Ok": 1, "Err": 2}, "cmcd": null, "rum": null, "cmcd_first": true}),
            json!({"request": "Ok", "cmcd": null, "rum": null, "cmcd_first": true}),
            json!({"request": 7, "cmcd": null, "rum": null, "cmcd_first": true}),
            json!({"cmcd_first": "no"}),
            json!(null),
        ] {
            borrowed_matches_owned::<bundle::WorkerDatasetReports>(&value);
        }
    }

    #[derive(Default)]
    struct TestRt {
        kv: RefCell<BTreeMap<String, Value>>,
        seq: std::cell::Cell<u8>,
        reject_cas: std::cell::Cell<bool>,
        reject_outbox: std::cell::Cell<bool>,
        reject_completion: std::cell::Cell<bool>,
        elapsed: std::cell::Cell<u64>,
        worker: bool,
        deleted: RefCell<Vec<String>>,
        retained: Vec<String>,
        mirror: RefCell<Value>,
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
    }

    impl crate::setup::SetupStores for TestRt {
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

    impl Runtime for TestRt {
        fn config(&self, key: &str) -> Result<Option<String>, String> {
            Ok((self.worker && key == "worker_service_id").then(|| "worker".into()))
        }
        fn secret(&self, name: &str) -> Result<Option<String>, String> {
            Ok((!self.retained.is_empty() || name == "cdn_key").then(|| format!("test-{name}")))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            let next = self.seq.get().wrapping_add(1);
            self.seq.set(next);
            Ok([next; 32])
        }
        fn now(&self) -> u64 {
            1_700_000_000 + self.elapsed.get()
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn versions(&self) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn compute_service_id(&self) -> Option<String> {
            self.worker.then(|| "worker".into())
        }
        fn compute_service_version(&self) -> Option<String> {
            None
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            Ok(self.kv.borrow().get(key).map(|value| Record {
                value: value.clone(),
                generation: "1".into(),
            }))
        }
        fn admin_cas(&self, key: &str, _: Option<&str>, value: &Value) -> Result<bool, String> {
            if self.reject_outbox.get() && key.starts_with("logq_") {
                return Err("outbox_unavailable".into());
            }
            if key == "storage:reconcile"
                && value["completed_at"].is_number()
                && self.reject_completion.replace(false)
            {
                return Ok(false);
            }
            if self.reject_cas.replace(false) {
                return Ok(false);
            }
            self.kv.borrow_mut().insert(key.into(), value.clone());
            Ok(true)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.kv.borrow_mut().remove(key);
            Ok(())
        }
        fn kv_list(&self, prefix: &str, _: Option<&str>, _: u32) -> Result<KvPage, String> {
            let keys = self
                .kv
                .borrow()
                .keys()
                .filter(|k| k.starts_with(prefix))
                .cloned()
                .collect();
            Ok(KvPage {
                keys,
                next_cursor: None,
            })
        }
        fn admin_fos(
            &self,
            request: crate::admin::FosRequest<'_>,
        ) -> Result<crate::admin::FosResponse, String> {
            let body = match request.method {
                "PUT" => {
                    if self.reject_outbox.get()
                        && request.key.starts_with("processed/ops/storage_inventory/")
                    {
                        return Err("outbox_unavailable".into());
                    }
                    if request.key.ends_with("meta/cloud_dr_state.json") {
                        *self.mirror.borrow_mut() = serde_json::from_slice(&request.body).unwrap();
                    }
                    self.objects
                        .borrow_mut()
                        .insert(request.key.into(), request.body);
                    String::new()
                }
                "GET" if !request.key.is_empty() => {
                    let objects = self.objects.borrow();
                    let body = objects.get(request.key);
                    let status = if body.is_some() { 200 } else { 404 };
                    return Ok(crate::admin::FosResponse {
                        status,
                        body: crate::admin::transport::read_fos_body(
                            body.map_or(&[][..], Vec::as_slice),
                            status,
                            request.response_limit,
                            &mut 0,
                        )?,
                        cdn_cache: None,
                        retry_after: None,
                    });
                }
                "GET" if !self.retained.is_empty() => {
                    let prefix = crate::http::query_value(request.query, "prefix").unwrap();
                    let objects = self.retained.iter().filter(|key| key.starts_with(&prefix))
                        .map(|key| format!("<Contents><Key>{key}</Key><Size>17</Size></Contents>"))
                        .collect::<String>();
                    format!("<ListBucketResult>{objects}</ListBucketResult>")
                }
                "GET" => {
                    let prefix = crate::http::query_value(request.query, "prefix").unwrap();
                    let key = "processed/bloom/request/year=2023/month=01/day=01/compact=a.bf";
                    if key.starts_with(&prefix) {
                        format!("<ListBucketResult><Contents><Key>{key}</Key><Size>17</Size></Contents></ListBucketResult>")
                    } else {
                        "<ListBucketResult/>".into()
                    }
                }
                "POST" if self.worker => return Err("bulk_unavailable".into()),
                "POST" if !self.objects.borrow().is_empty() => {
                    let xml = String::from_utf8(request.body).unwrap();
                    let mut removed = String::new();
                    self.objects.borrow_mut().retain(|key, _| {
                        let found = xml.contains(&format!("<Key>{key}</Key>"));
                        if found {
                            removed.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
                        }
                        !found
                    });
                    format!("<DeleteResult>{removed}</DeleteResult>")
                }
                "POST" => "<DeleteResult><Deleted><Key>raw/rum/a.zst</Key></Deleted><Deleted><Key>raw/request/b.zst</Key></Deleted></DeleteResult>".into(),
                "DELETE" => {
                    self.deleted.borrow_mut().push(request.key.into());
                    String::new()
                }
                _ => return Err("unused".into()),
            };
            Ok(crate::admin::FosResponse {
                status: 200,
                body: body.into_bytes(),
                cdn_cache: None,
                retry_after: None,
            })
        }
        fn worker_dispatch(
            &self,
            _: &[(String, Value)],
            _: Duration,
        ) -> Vec<Result<Value, String>> {
            Vec::new()
        }
        fn admin_event(&self, _: Value) {}
    }

    fn test_store<'a>(rt: &'a TestRt, service: &'a crate::admin::Service) -> Store<'a, TestRt> {
        Store {
            runtime: rt,
            service,
            access_key: String::new(),
            secret_key: String::new(),
            started: Instant::now(),
            vcpu_start: 0,
        }
    }

    #[test]
    fn files_hide_uncommitted_rum_siblings_until_the_watermark_commits() {
        use crate::ingest::{api, plan_key, processed_key, rum_summary, watermark_key, worker};
        let id = "0123456789ab";
        let svc = worker::worker_service("svc", "us-east-1", "logs", "").unwrap();
        let windows = |plan| {
            let run = worker::run_token(plan, "0w0");
            let (start, end) = (1_699_999_980, 1_700_000_040);
            [
                processed_key("processed/rum/client_vitals/", start, end, &run, 4),
                rum_summary::key(&rum_summary::prefix(""), start, end, &run, 4),
            ]
        };
        let committed = windows("000000000000");
        let pending = windows(id);
        let rt = TestRt {
            retained: committed.iter().chain(&pending).cloned().collect(),
            ..Default::default()
        };
        rt.kv.borrow_mut().insert(
            plan_key("rum"),
            json!({"version":2, "plan_id":id, "results":{"0w0":{}, "0w1":{"failed":true}}}),
        );
        let list = |view| {
            let query = format!(
                "dataset=rum&view={view}&from=2023-11-14T22:10:00Z&to=2023-11-14T22:20:00Z"
            );
            let page = api::files(&rt, &svc, &query, Instant::now()).unwrap();
            assert_eq!(page["complete"], true);
            page["files"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["key"].clone())
                .collect::<Vec<_>>()
        };
        for (index, view) in ["raw", "summary"].into_iter().enumerate() {
            assert_eq!(list(view), [json!(committed[index])]);
        }
        rt.kv
            .borrow_mut()
            .insert(watermark_key("rum"), json!({"run_id":id}));
        for (index, view) in ["raw", "summary"].into_iter().enumerate() {
            assert_eq!(list(view), [json!(committed[index]), json!(pending[index])]);
        }
    }

    #[test]
    fn failed_window_child_abandons_all_outputs_before_commit() {
        use crate::ingest::{coordinator, plan_key, watermark_key, worker};
        let raw = "raw/rum/year=2023/month=11/day=14/hour=22/minute=13/b.zst";
        let id = "0123456789ab";
        let file = format!("processed/rum/client_vitals/window-{id}s0w0-n4.parquet");
        let manifest = worker::manifest_key("", id, "0w0");
        let rt = TestRt {
            retained: vec![manifest.clone()],
            ..Default::default()
        };
        rt.objects.borrow_mut().insert(file.clone(), vec![1]);
        rt.objects.borrow_mut().insert(
            manifest.clone(),
            serde_json::to_vec(&json!({"keys":[file]})).unwrap(),
        );
        let svc = worker::worker_service("svc", "us-east-1", "logs", "").unwrap();
        let old = json!({"key":raw.replace("b.zst", "a.zst"),"rum_stats":{"rows":7}});
        let mut plan = coordinator::Plan {
            version: coordinator::PLAN_VERSION,
            plan_id: id.into(),
            stream: "rum".into(),
            table: "rum".into(),
            window_s: 60,
            raw_keys: vec![raw.into()],
            sizes: vec![17],
            ..Default::default()
        };
        for (shard, status) in [("0w0", "converted"), ("0w1", "failed")] {
            let outputs = if status == "converted" {
                vec![worker::Output {
                    key: file.clone(),
                    rows: 4,
                    ..Default::default()
                }]
            } else {
                vec![]
            };
            plan.shards.insert(shard.into(), vec![raw.into()]);
            plan.results.insert(
                shard.into(),
                worker::ShardResult {
                    manifest: worker::manifest_key("", id, shard),
                    objects: vec![worker::ObjectResult {
                        key: raw.into(),
                        status: status.into(),
                        outputs: outputs.clone(),
                        ..Default::default()
                    }],
                    outputs,
                    ..Default::default()
                },
            );
        }
        rt.kv.borrow_mut().insert(plan_key("rum"), json!(plan));
        rt.kv.borrow_mut().insert(watermark_key("rum"), old.clone());
        for _ in 0..2 {
            let report = coordinator::coordinate(
                &rt,
                &svc,
                "",
                "",
                Instant::now(),
                &LogBuffer::new("svc", "windows"),
                &coordinator::Options::rum(&rt),
            )
            .unwrap();
            assert!(report.files.is_empty());
            assert_eq!(report.rows, 0);
            assert_eq!(rt.kv.borrow()[&watermark_key("rum")], old);
            assert!(!rt.kv.borrow().contains_key(&format!("ingest:deleteq:{id}")));
        }
        assert!(rt.objects.borrow().is_empty());
    }

    #[test]
    fn committed_streams_survive_stale_kv_mirror_interleavings() {
        use crate::admin::{dr, transport::Context};
        let mut svc =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "").unwrap();
        svc.delete_after = false;
        let request =
            json!({"key":"raw/request/b.zst","raw_sources":{"0":"processed/_sources/b.json"}});
        let rum = json!({"key":"raw/rum/b.zst","recent_done":[["raw/rum/b.zst",42]],"rum_stats":{"rows":5,"at":42}});
        for request_first in [true, false] {
            let rt = TestRt {
                retained: vec!["raw/rum/b.zst".into()],
                ..Default::default()
            };
            for stream in ["request", "rum"] {
                rt.kv.borrow_mut().insert(
                    crate::ingest::watermark_key(stream),
                    json!({"key":format!("raw/{stream}/a.zst")}),
                );
            }
            dr::sync_best_effort(&rt, &svc);
            let store = test_store(&rt, &svc);
            let mut commits = [("request", &request), ("rum", &rum)];
            if !request_first {
                commits.reverse();
            }
            for (stream, wm) in commits {
                dr::sync_committed(&store, stream, wm);
            }
            dr::sync_best_effort(&rt, &svc);
            let snapshot = dr::read_snapshot(&Context::new(&rt), &svc, &Default::default())
                .unwrap()
                .unwrap();
            assert_eq!(snapshot["request_watermark"], request);
            assert_eq!(snapshot["rum_watermark"]["key"], rum["key"]);
            assert_eq!(snapshot["rum_watermark"]["recent_done"], rum["recent_done"]);
            assert_eq!(snapshot["rum_stats"], rum["rum_stats"]);
        }
    }

    #[test]
    fn large_dr_state_retains_all_recent_receipts_on_read() {
        use crate::admin::{dr, fos, transport::Context};
        let rt = TestRt {
            retained: vec!["raw/rum/a.zst".into()],
            ..Default::default()
        };
        let mut svc =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "").unwrap();
        svc.delete_after = false;
        let entries = (0..2048)
            .map(|i| (format!("raw/rum/{i:04}{}.zst", "a".repeat(1008)), rt.now()))
            .collect::<Vec<_>>();
        let wm = json!({"key":entries.last().unwrap().0,"recent_done":entries});
        rt.kv
            .borrow_mut()
            .insert(crate::ingest::watermark_key("rum"), wm.clone());
        dr::sync_best_effort(&rt, &svc);
        let key = dr::state_key(&svc);
        assert!(rt.objects.borrow()[&key].len() > 2 * 1024 * 1024);
        let bytes = fos::get_object(&Context::new(&rt), &svc, &Default::default(), &key)
            .unwrap()
            .unwrap();
        let snapshot = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            Value::Object(dr::restore_raw_watermark(&snapshot, "", "rum").unwrap()),
            wm
        );
    }

    #[test]
    fn rum_evicted_receipts_do_not_replay_after_restore() {
        use crate::ingest::{coordinator, watermark_key};
        let keys = (0..2051)
            .map(|i| format!("raw/rum/year=2023/month=11/day=14/hour=22/minute=13/{i:04}.zst"))
            .collect::<Vec<_>>();
        let mut rt = TestRt {
            retained: vec![keys[0].clone(), keys[2].clone(), keys[3].clone()],
            ..Default::default()
        };
        let mut svc =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "").unwrap();
        svc.delete_after = false;
        let mut wm = json!({"key":keys.last(),"rum_stats":{"rows":2051}});
        crate::ingest::record_rum_recent(&mut wm, &keys, 60, rt.now());
        assert_eq!(wm["recent_done"].as_array().unwrap().len(), 2048);
        rt.kv.borrow_mut().insert(watermark_key("rum"), wm);
        crate::admin::dr::sync_best_effort(&rt, &svc);
        let restored =
            crate::admin::dr::restore_raw_watermark(&rt.mirror.borrow(), "", "rum").unwrap();
        rt.kv
            .borrow_mut()
            .insert(watermark_key("rum"), Value::Object(restored));
        let report = coordinator::coordinate(
            &rt,
            &svc,
            "",
            "",
            Instant::now(),
            &LogBuffer::new("svc", "restore"),
            &coordinator::Options::rum(&rt),
        )
        .unwrap();
        assert_eq!((report.listed, report.shards_dispatched), (0, 0));
        let late = keys[1].replace("0001.zst", "0001-extra.zst");
        rt.retained.insert(1, late.clone());
        let report = coordinator::coordinate(
            &rt,
            &svc,
            "",
            "",
            Instant::now(),
            &LogBuffer::new("svc", "late"),
            &coordinator::Options::rum(&rt),
        )
        .unwrap();
        assert_eq!(report.listed, 1);
        assert_eq!(
            rt.kv.borrow()[&crate::ingest::plan_key("rum")]["raw_keys"],
            json!([late])
        );
    }

    #[test]
    fn mode_b_raw_watermarks_prevent_retained_object_replay() {
        use crate::ingest::{coordinator, watermark_key};
        let request = "raw/request/year=2023/month=11/day=01/hour=22/minute=13/a.zst";
        let rum = "raw/rum/year=2023/month=11/day=14/hour=22/minute=13/b.zst";
        let earlier = rum.replace("b.zst", "a.zst");
        let rt = TestRt {
            retained: vec![request.into(), rum.into(), earlier.clone()],
            ..Default::default()
        };
        let mut svc =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "").unwrap();
        svc.delete_after = false;
        let request_wm =
            json!({"key":request,"raw_sources":{"1698796800":"processed/_sources/index.json"}});
        let rum_wm = json!({"key":rum,"recent_done":[[earlier,rt.now()],[rum,rt.now()]]});
        rt.kv
            .borrow_mut()
            .insert(watermark_key("request"), request_wm.clone());
        rt.kv
            .borrow_mut()
            .insert(watermark_key("rum"), rum_wm.clone());
        crate::admin::dr::sync_best_effort(&rt, &svc);
        rt.kv.borrow_mut().clear();
        let snapshot = rt.mirror.borrow();
        for (stream, expected, options) in [
            ("request", request_wm, coordinator::Options::request(&rt)),
            ("rum", rum_wm, coordinator::Options::rum(&rt)),
        ] {
            let restored = Value::Object(
                crate::admin::dr::restore_raw_watermark(&snapshot, "", stream).unwrap(),
            );
            assert_eq!(restored, expected);
            rt.kv.borrow_mut().insert(watermark_key(stream), restored);
            let report = coordinator::coordinate(
                &rt,
                &svc,
                "",
                "",
                Instant::now(),
                &LogBuffer::new("svc", "restore"),
                &options,
            )
            .unwrap();
            assert_eq!((report.listed, report.shards_dispatched), (0, 0));
        }
    }

    #[test]
    fn pq_prefix_and_legacy_alias_resolve_to_the_services_exact_key() {
        let rt = TestRt::default();
        for (scope, expected) in [
            ("pq/", "pq/processed/request/a.parquet"),
            ("", "processed/request/a.parquet"),
        ] {
            let svc =
                crate::ingest::worker::worker_service("svc", "us-east-1", "logs", scope).unwrap();
            let upstream = crate::ingest::api::file(
                &rt,
                &svc,
                "key=pq%2Fprocessed%2Frequest%2Fa.parquet&pq_alias=1",
                None,
            )
            .unwrap();
            assert_eq!(upstream.key, expected);
        }
    }

    #[test]
    fn inventory_completion_time_survives_a_lost_cursor_cas_and_parquet() {
        let rt = TestRt::default();
        let service =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "").unwrap();
        let store = test_store(&rt, &service);
        let requested = rt.now();
        retention::request_storage_reconcile(&rt, "test").unwrap();
        rt.elapsed.set(13 * 3600);
        let completed = rt.now();
        rt.reject_completion.set(true);
        assert_eq!(
            retention::storage_reconcile_step(&store, 0),
            Err(retention::StorageReconcileError::Conflict)
        );
        let inventory_objects = || {
            rt.objects
                .borrow()
                .iter()
                .filter(|(key, _)| key.starts_with("processed/ops/storage_inventory/"))
                .map(|(key, body)| (key.clone(), body.clone()))
                .collect::<BTreeMap<_, _>>()
        };
        let first = inventory_objects();
        assert!(!first.is_empty());
        assert!(rt.kv.borrow().keys().all(|k| !k.starts_with("logq_")));
        rt.elapsed.set(14 * 3600);
        let report = retention::storage_reconcile_step(&store, 0)
            .unwrap()
            .unwrap();
        assert_eq!(inventory_objects(), first);
        assert_eq!(report.snapshot.unwrap()["completed_at"], completed);
        let kind = telemetry::LogKind::StorageInventory;
        let rows: Vec<Value> = first
            .values()
            .flat_map(|bytes| telemetry::schema::from_parquet(kind, bytes.clone()).unwrap())
            .collect();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row["timestamp"] == requested * 1000));
        let terminal = rows.iter().find(|row| row["complete"] == true).unwrap();
        assert_eq!(terminal["completed_at"], completed * 1000);
        let object = rows.iter().find(|row| row["complete"] == false).unwrap();
        assert!(object["completed_at"].is_null());
    }

    #[test]
    fn inventory_outbox_failure_leaves_the_checkpoint_replayable() {
        let rt = TestRt::default();
        let service =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "").unwrap();
        let store = test_store(&rt, &service);
        retention::request_storage_reconcile(&rt, "test").unwrap();
        let before = rt.kv.borrow()["storage:reconcile"].clone();
        rt.reject_outbox.set(true);
        assert!(retention::storage_reconcile_step(&store, 0).is_err());
        assert_eq!(rt.kv.borrow()["storage:reconcile"], before);
        rt.reject_outbox.set(false);
        let report = retention::storage_reconcile_step(&store, 0)
            .unwrap()
            .unwrap();
        assert_eq!(
            report.snapshot.unwrap()["datasets"]["pq_request"]["bytes"],
            17
        );
        assert!(rt.kv.borrow().keys().all(|k| !k.starts_with("logq_")));
        let kind = telemetry::LogKind::StorageInventory;
        let rows: Vec<Value> = rt
            .objects
            .borrow()
            .iter()
            .filter(|(key, _)| key.starts_with("processed/ops/storage_inventory/"))
            .flat_map(|(_, bytes)| telemetry::schema::from_parquet(kind, bytes.clone()).unwrap())
            .collect();
        assert_eq!(rows.len(), 2);
        assert!(rows
            .iter()
            .any(|row| row["size"] == 17 && row["complete"] == false));
        let terminal = rows.iter().find(|row| row["complete"] == true).unwrap();
        assert_eq!(terminal["expected_objects"], 1);
        assert_eq!(terminal["expected_bytes"], 17);
    }

    #[test]
    fn worker_bulk_failure_deletes_locally_and_requeues_overflow() {
        let rt = TestRt {
            worker: true,
            ..Default::default()
        };
        let service =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "").unwrap();
        let keys = (0..40)
            .map(|i| format!("processed/request/{i}"))
            .collect::<Vec<_>>();
        let settings = OperationalLogSettings {
            worker_delete_fallback: true,
            ..Default::default()
        };
        let result =
            retention::delete_keys(&test_store(&rt, &service), &keys, &settings, &mut vec![])
                .unwrap();
        assert!(!result.deleted.is_empty() && !result.failed.is_empty());
        assert_eq!(result.deleted, *rt.deleted.borrow());
        assert_eq!([result.deleted, result.failed].concat(), keys);
    }

    #[test]
    fn mixed_raw_delete_telemetry_preserves_queue_streams() {
        let rt = TestRt::default();
        let service =
            crate::ingest::worker::worker_service("svc", "us-east-1", "logs", "").unwrap();
        let buffer = LogBuffer::new("svc", "delete");
        let queues = [
            (
                "q1".into(),
                json!({"keys":["raw/rum/a.zst"], "stream":"rum", "run_id":"a"}),
            ),
            (
                "q2".into(),
                json!({"keys":["raw/request/b.zst"], "run_id":"b"}),
            ),
        ];
        retention::raw_delete_with_inline(
            &test_store(&rt, &service),
            &buffer,
            0,
            &OperationalLogSettings::default(),
            &queues,
            false,
        )
        .unwrap();
        assert!(telemetry::flush_request_buffer(&rt, &buffer)
            .outbox_error
            .is_none());
        let rows = telemetry::read_live(
            &rt,
            "svc",
            telemetry::LogKind::IngestFiles,
            None,
            None,
            None,
        )
        .unwrap()
        .rows;
        assert_eq!(rows.len(), 2);
        for (run, stream) in [("a", "rum"), ("b", "request")] {
            assert!(rows.iter().any(|row| row["run_id"] == run
                && row["dataset"] == stream
                && row["raw_deleted"] == true));
        }
    }

    #[test]
    fn operational_settings_patch_preserves_validation_response() {
        let rt = TestRt::default();
        let request = Request {
            method: "PATCH".into(),
            path: "/api/admin/operational-logging".into(),
            headers: Default::default(),
            body: json!({"flush_max_rows": 1}).to_string().into_bytes(),
        };
        let outcome = handle(&rt, "admin", &request);
        assert_eq!(outcome.response.status, 400);
        assert_eq!(
            serde_json::from_slice::<Value>(&outcome.response.body).unwrap(),
            json!({
                "detail": "flush_max_rows must be 50-5000",
                "error": "flush_max_rows must be 50-5000"
            })
        );
    }

    #[test]
    fn operational_settings_patch_preserves_conflict_response() {
        let rt = TestRt::default();
        rt.kv.borrow_mut().insert(
            "settings:operational_logs".into(),
            serde_json::to_value(OperationalLogSettings::default()).unwrap(),
        );
        rt.reject_cas.set(true);
        let request = Request {
            method: "PATCH".into(),
            path: "/api/admin/operational-logging".into(),
            headers: Default::default(),
            body: json!({"flush_max_rows": 750}).to_string().into_bytes(),
        };
        let outcome = handle(&rt, "admin", &request);
        assert_eq!(outcome.response.status, 409);
        assert_eq!(
            serde_json::from_slice::<Value>(&outcome.response.body).unwrap(),
            json!({"detail": "settings_conflict", "error": "settings_conflict"})
        );
    }

    #[test]
    fn write_parquet_deleted_logs_splits_large_batches_under_row_cap() {
        let rt = TestRt::default();
        let buffer = LogBuffer::new("svc1", "run-1");
        let keys: Vec<String> = (0..60)
            .map(|i| format!("processed/request/2026/11/23/00/window=file-{i:04}-abcdef.parquet"))
            .collect();
        write_parquet_deleted_logs(&rt, &buffer, "run-1", "request", &keys);
        let outbox = telemetry::flush_request_buffer(&rt, &buffer);
        assert!(outbox.outbox_error.is_none());
        let rows = telemetry::read_live(
            &rt,
            "svc1",
            telemetry::LogKind::IngestFiles,
            None,
            None,
            None,
        )
        .unwrap()
        .rows;
        assert!(rows.len() > 1);
        let mut recorded = Vec::new();
        for row in rows {
            assert_eq!(row["status"], "parquet_deleted");
            assert_eq!(row["dataset"], "request");
            let parsed: Vec<String> =
                serde_json::from_str(row["output_keys_json"].as_str().unwrap()).unwrap();
            recorded.extend(parsed);
        }
        recorded.sort();
        assert_eq!(recorded, keys);
    }

    #[test]
    fn write_parquet_deleted_entries_splits_batches_and_preserves_size_metadata() {
        let rt = TestRt::default();
        let buffer = LogBuffer::new("svc1", "run-ops");
        let files: Vec<compact::DeletedOpsFile> = (0..30)
            .map(|i| compact::DeletedOpsFile {
                key: format!(
                    "processed/ops/api_telemetry/year=2026/month=11/day=23/window={i:04}-{i:04}-abcdef.parquet"
                ),
                bytes: 1000 + i,
                created_at: 1_795_000_000 + i,
            })
            .collect();
        write_parquet_deleted_entries(&rt, &buffer, "run-ops", "ops", &files);
        let outbox = telemetry::flush_request_buffer(&rt, &buffer);
        assert!(outbox.outbox_error.is_none());
        let rows = telemetry::read_live(
            &rt,
            "svc1",
            telemetry::LogKind::IngestFiles,
            None,
            None,
            None,
        )
        .unwrap()
        .rows;
        assert!(rows.len() > 1);
        let mut recorded: Vec<Value> = Vec::new();
        for row in rows {
            assert_eq!(row["status"], "parquet_deleted");
            assert_eq!(row["dataset"], "ops");
            let parsed: Vec<Value> =
                serde_json::from_str(row["output_keys_json"].as_str().unwrap()).unwrap();
            recorded.extend(parsed);
        }
        recorded.sort_by(|a, b| a["key"].as_str().cmp(&b["key"].as_str()));
        assert_eq!(recorded.len(), files.len());
        for (got, want) in recorded.iter().zip(files.iter()) {
            assert_eq!(got["key"], want.key);
            assert_eq!(got["bytes"], want.bytes);
            assert_eq!(got["created_at"], want.created_at * 1000);
        }
    }

    #[test]
    fn record_report_emits_sized_deleted_files_and_falls_back_for_unsized_keys() {
        let rt = TestRt::default();
        let buffer = LogBuffer::new("svc1", "run-compact");
        let sized_key =
            "processed/request/year=2026/month=12/day=01/hour=07/window=1796108400-1796108460-a.parquet";
        let unsized_key =
            "processed/request/year=2026/month=12/day=01/hour=07/window=1796108500-1796108560-b.parquet";
        let mut chain = PassChain::new(&rt, "compact");
        chain.record_report(
            &rt,
            &buffer,
            "request",
            "run-compact",
            compaction::Report {
                deleted: 2,
                deleted_keys: vec![sized_key.into(), unsized_key.into()],
                deleted_files: vec![compact::DeletedOpsFile {
                    key: sized_key.into(),
                    bytes: 4096,
                    created_at: 1_796_108_400,
                }],
                ..compaction::Report::default()
            },
        );
        let outbox = telemetry::flush_request_buffer(&rt, &buffer);
        assert!(outbox.outbox_error.is_none());
        let rows = telemetry::read_live(
            &rt,
            "svc1",
            telemetry::LogKind::IngestFiles,
            None,
            None,
            None,
        )
        .unwrap()
        .rows;
        assert_eq!(rows.len(), 2);
        let mut sized_seen = Vec::new();
        let mut bare_seen = Vec::new();
        for row in rows {
            assert_eq!(row["status"], "parquet_deleted");
            assert_eq!(row["dataset"], "request");
            let parsed: Vec<Value> =
                serde_json::from_str(row["output_keys_json"].as_str().unwrap()).unwrap();
            for entry in parsed {
                if entry.is_object() {
                    sized_seen.push(entry);
                } else if let Some(s) = entry.as_str() {
                    bare_seen.push(s.to_owned());
                }
            }
        }
        assert_eq!(
            sized_seen,
            vec![json!({
                "key": sized_key,
                "bytes": 4096,
                "created_at": 1_796_108_400_000u64,
            })]
        );
        assert_eq!(bare_seen, vec![unsized_key.to_owned()]);
    }

    #[test]
    fn worker_pass_progressed_counts_catalog_inventory_block_walks() {
        assert!(!worker_pass_progressed(
            &bundle::WorkerBundleReport::default()
        ));
        assert!(worker_pass_progressed(&bundle::WorkerBundleReport {
            inventory_blocks: 18,
            more_pending: true,
            ..Default::default()
        }));
    }

    #[test]
    fn pass_chain_aligns_last_with_min_compact_pass_wall() {
        let rt = TestRt::default();
        let below = Instant::now() - (crate::ingest::storage::WALL_STOP - Duration::from_secs(4));
        assert!(pass_is_last(
            &rt,
            below,
            Duration::ZERO,
            1,
            MAX_COMPACT_PASSES
        ));
        let in_window =
            Instant::now() - (crate::ingest::storage::WALL_STOP - Duration::from_secs(7));
        assert!(!pass_is_last(
            &rt,
            in_window,
            Duration::ZERO,
            1,
            MAX_COMPACT_PASSES
        ));
        let roomy = Instant::now();
        assert!(!pass_is_last(
            &rt,
            roomy,
            Duration::ZERO,
            1,
            MAX_COMPACT_PASSES
        ));
    }

    #[test]
    fn bundle_stage_threads_open_checks_across_chained_worker_passes() {
        struct BundleRt {
            base: TestRt,
            remaining: std::cell::Cell<u32>,
            win_key: String,
            worker_bodies: RefCell<Vec<Value>>,
            replies: RefCell<std::collections::VecDeque<Value>>,
        }
        impl BundleRt {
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
        impl crate::setup::SetupStores for BundleRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.base.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.base.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for BundleRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                1_700_000_000
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(32)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                self.spend()?;
                self.base.admin_get(k)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.spend()?;
                self.base.admin_cas(k, g, v)
            }
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                self.spend()?;
                let prefix = crate::http::query_value(request.query, "prefix").unwrap_or_default();
                let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                if self.win_key.starts_with(&prefix) {
                    xml.push_str(&format!(
                        "<Contents><Key>{}</Key><Size>10</Size></Contents>",
                        self.win_key
                    ));
                }
                xml.push_str("</ListBucketResult>");
                Ok(crate::admin::FosResponse {
                    status: 200,
                    body: xml.into_bytes(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
            fn worker_dispatch(
                &self,
                requests: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                self.worker_bodies.borrow_mut().push(requests[0].1.clone());
                vec![Ok(self.replies.borrow_mut().pop_front().unwrap())]
            }
        }

        let now = 1_700_000_000i64;
        let hour = now - now.rem_euclid(3600);
        let dt = time::OffsetDateTime::from_unix_timestamp(hour + 600).unwrap();
        let raw_key = format!(
            "raw/request/year={:04}/month={:02}/day={:02}/hour={:02}/minute={:02}/a.gz",
            dt.year(),
            u8::from(dt.month()),
            dt.day(),
            dt.hour(),
            dt.minute(),
        );
        let win_key = crate::ingest::cmcd_summary::cmcd_summary_key(
            &crate::ingest::cmcd_summary::cmcd_summary_prefix("", "request"),
            hour,
            hour + 60,
            "r1",
            1,
        );
        let hour_s = hour.to_string();
        let expected_pass1 = json!({
            "cmcd_summary": Value::Object(serde_json::Map::from_iter([(
                hour_s.clone(),
                json!({ "marker": "req-1" }),
            )])),
        });
        let expected_pass2 = json!({
            "cmcd_summary": Value::Object(serde_json::Map::from_iter([(
                hour_s,
                json!({ "marker": "req-2", "next_settle_at": hour + 900 }),
            )])),
        });
        let reserve = bundle::STAGE_CALL_RESERVE.max(TAIL + 1);
        let rt = BundleRt {
            base: TestRt::default(),
            remaining: std::cell::Cell::new(reserve + MIN_BUNDLE_CALLS),
            win_key,
            worker_bodies: RefCell::new(Vec::new()),
            replies: RefCell::new(std::collections::VecDeque::from([
                json!({
                    "status": "ok",
                    "vcpu_ms": 10,
                    "usage": [
                        { "caller": "worker:summary_bundle", "op": "PUT", "op_count": 2 }
                    ],
                    "reports": {
                        "request": null,
                        "cmcd": { "Ok": {
                            "hours": 1, "days": 0, "partials": 0, "sources": 1,
                            "rows": 1, "bytes_written": 10, "deleted": 0, "discarded": 0,
                            "more_pending": true, "backend_calls": 2,
                        }},
                        "rum": null,
                        "cmcd_first": true,
                        "open_checks": expected_pass2.clone(),
                    },
                }),
                json!({
                    "status": "ok",
                    "vcpu_ms": 10,
                    "usage": [
                        { "caller": "worker:summary_bundle", "op": "GET", "op_count": 1 },
                        "ignored_non_object"
                    ],
                    "reports": {
                        "request": null,
                        "cmcd": { "Ok": {
                            "hours": 0, "days": 0, "partials": 0, "sources": 0,
                            "rows": 0, "bytes_written": 0, "deleted": 0, "discarded": 0,
                            "more_pending": false, "backend_calls": 1,
                        }},
                        "rum": null,
                        "cmcd_first": true,
                    },
                }),
            ])),
        };
        rt.base.kv.borrow_mut().insert(
            crate::ingest::WATERMARK_KEY.into(),
            json!({ "key": raw_key, "run_id": "req-1" }),
        );
        rt.base.kv.borrow_mut().insert(
            bundle::CMCD_STATE_KEY.into(),
            json!({
                "led": 0,
                "next_hour": hour,
                "hours": {},
                "days": {},
                "dirty": [],
                "revisit": null,
                "revisited_at": hour,
                "retire": {},
            }),
        );
        rt.base.kv.borrow_mut().insert(
            bundle::STATE_KEY.into(),
            json!({
                "led": 100,
                "next_hour": hour + 3600,
                "hours": {},
                "days": {},
                "dirty": [],
                "revisit": null,
                "revisited_at": hour,
                "retire": { "processed/summary_bundle/request/old.parquet": hour },
            }),
        );
        let service: Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "cmcd": {"enabled": true},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut metrics = Vec::new();
        let mut usage_rows = Vec::new();
        let row = bundle_stage(&store, &mut metrics, &mut usage_rows, false).unwrap();
        assert_eq!(
            row.details.as_ref().unwrap()["passes"],
            3,
            "error={:?} details={:?}",
            row.error,
            row.details
        );
        let bodies = rt.worker_bodies.borrow();
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0]["open_checks"], expected_pass1);
        assert_eq!(bodies[1]["open_checks"], expected_pass2);
        assert_eq!(
            usage_rows,
            vec![
                json!({ "caller": "worker:summary_bundle", "op": "PUT", "op_count": 2 }),
                json!({ "caller": "worker:summary_bundle", "op": "GET", "op_count": 1 }),
            ]
        );
    }

    #[test]
    fn bundle_stage_threads_pass_cache_and_skips_idle_datasets() {
        struct CacheRt {
            base: TestRt,
            remaining: std::cell::Cell<u32>,
            objects: BTreeMap<String, Vec<u8>>,
            worker_bodies: RefCell<Vec<Value>>,
            replies: RefCell<std::collections::VecDeque<Value>>,
        }
        impl CacheRt {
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
        impl crate::setup::SetupStores for CacheRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.base.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.base.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for CacheRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                1_700_000_000
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(32)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                self.spend()?;
                self.base.admin_get(k)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.spend()?;
                self.base.admin_cas(k, g, v)
            }
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                self.spend()?;
                let key = request.key.trim_start_matches('/');
                if request.method == "GET" && !request.query.contains("list-type=2") {
                    return Ok(match self.objects.get(key) {
                        Some(body) => crate::admin::FosResponse {
                            status: 200,
                            body: body.clone(),
                            cdn_cache: None,
                            retry_after: None,
                        },
                        None => crate::admin::FosResponse {
                            status: 404,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        },
                    });
                }
                Ok(crate::admin::FosResponse {
                    status: 200,
                    body: b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                        .to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
            fn worker_dispatch(
                &self,
                requests: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                self.worker_bodies.borrow_mut().push(requests[0].1.clone());
                vec![Ok(self.replies.borrow_mut().pop_front().unwrap())]
            }
        }

        let now = 1_700_000_000i64;
        let hour = now - now.rem_euclid(3600);
        let day = hour - hour.rem_euclid(86_400);
        let prev_day = day - 86_400;
        let dt = time::OffsetDateTime::from_unix_timestamp(hour + 600).unwrap();
        let raw_key = format!(
            "raw/request/year={:04}/month={:02}/day={:02}/hour={:02}/minute={:02}/a.gz",
            dt.year(),
            u8::from(dt.month()),
            dt.day(),
            dt.hour(),
            dt.minute(),
        );
        let mk_blk = |prev: Option<crate::ingest::catalog::Reference>| {
            serde_json::to_vec(&crate::ingest::catalog::Block {
                version: crate::ingest::catalog::VERSION,
                service_id: "svc1".into(),
                generation: 1,
                hour,
                previous: prev,
                files: Vec::new(),
                summaries: Vec::new(),
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            })
            .unwrap()
        };
        let mut objects = BTreeMap::new();
        for i in (1..=4).rev() {
            let prev = (i < 4).then(|| crate::ingest::catalog::Reference {
                key: format!("processed/_catalog/blk-{}.json", i + 1),
                generation: 1,
            });
            objects.insert(format!("processed/_catalog/blk-{i}.json"), mk_blk(prev));
        }
        objects.insert(
            "processed/_catalog/d1.json".into(),
            serde_json::to_vec(&crate::ingest::catalog::Day {
                version: crate::ingest::catalog::VERSION,
                service_id: Some("svc1".into()),
                hours: BTreeMap::from([(
                    hour,
                    crate::ingest::catalog::Reference {
                        key: "processed/_catalog/blk-1.json".into(),
                        generation: 1,
                    },
                )]),
                summary_counts: BTreeMap::from([(hour, 3)]),
                ..Default::default()
            })
            .unwrap(),
        );
        let expected_partials = json!({
            "request": { hour.to_string(): ["partial=c1.parquet"] },
        });
        let expected_day_partials = json!({
            "request": { day.to_string(): ["partial=sub-L0-s0-c4-n4-h0000000000000001.parquet"] },
        });
        let expected_closed = json!({
            "request": { prev_day.to_string(): [prev_day] },
        });
        let rt = CacheRt {
            base: TestRt::default(),
            remaining: std::cell::Cell::new(22),
            objects,
            worker_bodies: RefCell::new(Vec::new()),
            replies: RefCell::new(std::collections::VecDeque::from([
                json!({
                    "status": "ok",
                    "vcpu_ms": 10,
                    "reports": {
                        "request": { "Ok": {
                            "hours": 1, "days": 0, "partials": 0, "sources": 1,
                            "rows": 1, "bytes_written": 10, "deleted": 0, "discarded": 0,
                            "more_pending": true, "backend_calls": 2,
                        }},
                        "cmcd": null,
                        "rum": null,
                        "cmcd_first": true,
                        "open_partials": expected_partials.clone(),
                        "day_partials": expected_day_partials.clone(),
                        "closed_present": expected_closed.clone(),
                        "last_led": {"request": 50, "cmcd_summary": 0},
                        "last_pending": {"request": true, "cmcd_summary": false},
                    },
                }),
                json!({
                    "status": "ok",
                    "vcpu_ms": 10,
                    "reports": {
                        "request": { "Ok": {
                            "hours": 0, "days": 0, "partials": 0, "sources": 0,
                            "rows": 0, "bytes_written": 0, "deleted": 0, "discarded": 0,
                            "more_pending": false, "backend_calls": 1,
                        }},
                        "cmcd": null,
                        "rum": null,
                        "cmcd_first": true,
                    },
                }),
            ])),
        };
        let head = crate::ingest::catalog::Head {
            version: crate::ingest::catalog::VERSION,
            generation: 1,
            recent: vec![crate::ingest::catalog::Event {
                cursor: String::new(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, "processed/_catalog/d1.json".into())]),
            ..Default::default()
        };
        rt.base.kv.borrow_mut().insert(
            crate::ingest::WATERMARK_KEY.into(),
            json!({ "key": raw_key, "catalog": head }),
        );
        rt.base.kv.borrow_mut().insert(
            bundle::CMCD_STATE_KEY.into(),
            json!({
                "led": 0,
                "next_hour": hour + 3600,
                "hours": {},
                "days": {},
                "dirty": [],
                "revisit": null,
                "revisited_at": hour,
                "healed": hour,
                "retire": {},
            }),
        );
        rt.base.kv.borrow_mut().insert(
            bundle::STATE_KEY.into(),
            json!({
                "led": 50,
                "next_hour": hour + 3600,
                "hours": {},
                "days": {},
                "dirty": [],
                "revisit": null,
                "revisited_at": hour,
                "healed": hour,
                "retire": {},
                "inventory": {
                    "hour": hour,
                    "generation": 1,
                    "current": { "key": "processed/_catalog/blk-1.json", "generation": 1 },
                    "windows": [],
                    "closed": true,
                },
            }),
        );
        rt.base.kv.borrow_mut().insert(
            bundle::RUM_STATE_KEY.into(),
            json!({
                "led": 100,
                "next_hour": hour + 3600,
                "hours": {},
                "days": {},
                "dirty": [],
                "revisit": null,
                "revisited_at": hour,
                "healed": hour,
                "retire": {},
            }),
        );
        let service: Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "cmcd": {"enabled": true},
            "rum": {"enabled": true}
        }))
        .unwrap();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut metrics = Vec::new();
        let mut usage_rows = Vec::new();
        let row = bundle_stage(&store, &mut metrics, &mut usage_rows, false).unwrap();
        assert_eq!(row.details.as_ref().unwrap()["passes"], 3);
        let bodies = rt.worker_bodies.borrow();
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0]["idle_datasets"], json!(["cmcd_summary"]));
        assert_eq!(bodies[1]["idle_datasets"], json!(["cmcd_summary"]));
        assert_eq!(bodies[1]["open_partials"], expected_partials);
        assert_eq!(bodies[1]["day_partials"], expected_day_partials);
        assert_eq!(bodies[1]["closed_present"], expected_closed);
        assert_eq!(
            bodies[1]["last_led"],
            json!({"request": 50, "cmcd_summary": 0})
        );
        assert_eq!(
            bodies[1]["last_pending"],
            json!({"request": true, "cmcd_summary": false})
        );
    }

    #[test]
    fn bundle_stage_retries_when_worker_pass_newly_idles_sibling_dataset() {
        struct IdleRetryRt {
            base: TestRt,
            remaining: std::cell::Cell<u32>,
            objects: BTreeMap<String, Vec<u8>>,
            worker_bodies: RefCell<Vec<Value>>,
            replies: RefCell<std::collections::VecDeque<Value>>,
        }
        impl IdleRetryRt {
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
        impl crate::setup::SetupStores for IdleRetryRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.base.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.base.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for IdleRetryRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                1_700_000_000
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(32)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                self.spend()?;
                self.base.admin_get(k)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.spend()?;
                self.base.admin_cas(k, g, v)
            }
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                self.spend()?;
                let key = request.key.trim_start_matches('/');
                if request.method == "GET" && !request.query.contains("list-type=2") {
                    return Ok(match self.objects.get(key) {
                        Some(body) => crate::admin::FosResponse {
                            status: 200,
                            body: body.clone(),
                            cdn_cache: None,
                            retry_after: None,
                        },
                        None => crate::admin::FosResponse {
                            status: 404,
                            body: Vec::new(),
                            cdn_cache: None,
                            retry_after: None,
                        },
                    });
                }
                Ok(crate::admin::FosResponse {
                    status: 200,
                    body: b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                        .to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
            fn worker_dispatch(
                &self,
                requests: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                self.worker_bodies.borrow_mut().push(requests[0].1.clone());
                vec![Ok(self.replies.borrow_mut().pop_front().unwrap())]
            }
        }

        let now = 1_700_000_000i64;
        let hour = now - now.rem_euclid(3600) - 3600;
        let day = hour - hour.rem_euclid(86_400);
        let dt = time::OffsetDateTime::from_unix_timestamp(hour + 4800).unwrap();
        let raw_key = format!(
            "raw/request/year={:04}/month={:02}/day={:02}/hour={:02}/minute={:02}/a.gz",
            dt.year(),
            u8::from(dt.month()),
            dt.day(),
            dt.hour(),
            dt.minute(),
        );
        let mk_blk = |prev: Option<crate::ingest::catalog::Reference>| {
            serde_json::to_vec(&crate::ingest::catalog::Block {
                version: crate::ingest::catalog::VERSION,
                service_id: "svc1".into(),
                generation: 1,
                hour,
                previous: prev,
                files: Vec::new(),
                summaries: Vec::new(),
                replaces: Vec::new(),
                committed_at: BTreeMap::new(),
            })
            .unwrap()
        };
        let mut objects = BTreeMap::new();
        for i in (1..=12).rev() {
            let prev = (i < 12).then(|| crate::ingest::catalog::Reference {
                key: format!("processed/_catalog/blk-{}.json", i + 1),
                generation: 1,
            });
            objects.insert(format!("processed/_catalog/blk-{i}.json"), mk_blk(prev));
        }
        objects.insert(
            "processed/_catalog/d1.json".into(),
            serde_json::to_vec(&crate::ingest::catalog::Day {
                version: crate::ingest::catalog::VERSION,
                service_id: Some("svc1".into()),
                hours: BTreeMap::from([(
                    hour,
                    crate::ingest::catalog::Reference {
                        key: "processed/_catalog/blk-1.json".into(),
                        generation: 1,
                    },
                )]),
                summary_counts: BTreeMap::from([(hour, 3)]),
                ..Default::default()
            })
            .unwrap(),
        );
        let rt = IdleRetryRt {
            base: TestRt::default(),
            remaining: std::cell::Cell::new(22),
            objects,
            worker_bodies: RefCell::new(Vec::new()),
            replies: RefCell::new(std::collections::VecDeque::from([
                json!({
                    "status": "ok",
                    "vcpu_ms": 200,
                    "reports": {
                        "request": { "Ok": {
                            "hours": 0, "days": 0, "partials": 0, "sources": 1,
                            "rows": 0, "bytes_written": 0, "deleted": 0, "discarded": 0,
                            "more_pending": true, "stopped": "vcpu", "backend_calls": 2,
                        }},
                        "cmcd": { "Ok": {
                            "hours": 0, "days": 0, "partials": 0, "sources": 0,
                            "rows": 0, "bytes_written": 0, "deleted": 0, "discarded": 0,
                            "more_pending": false, "backend_calls": 1,
                        }},
                        "rum": null,
                        "cmcd_first": true,
                        "attempted_datasets": ["request"],
                    },
                }),
                json!({
                    "status": "ok",
                    "vcpu_ms": 20,
                    "reports": {
                        "request": { "Ok": {
                            "hours": 1, "days": 0, "partials": 0, "sources": 1,
                            "rows": 1, "bytes_written": 10, "deleted": 0, "discarded": 0,
                            "more_pending": false, "backend_calls": 2,
                        }},
                        "cmcd": null,
                        "rum": null,
                        "cmcd_first": false,
                    },
                }),
            ])),
        };
        let head = crate::ingest::catalog::Head {
            version: crate::ingest::catalog::VERSION,
            generation: 1,
            recent: vec![crate::ingest::catalog::Event {
                cursor: String::new(),
                generation: 1,
                committed_at: None,
                manifest: None,
            }],
            days: BTreeMap::from([(day, "processed/_catalog/d1.json".into())]),
            ..Default::default()
        };
        rt.base.kv.borrow_mut().insert(
            crate::ingest::WATERMARK_KEY.into(),
            json!({ "key": raw_key, "catalog": head }),
        );
        rt.base.kv.borrow_mut().insert(
            bundle::CMCD_STATE_KEY.into(),
            json!({
                "led": 50,
                "next_hour": hour + 7200,
                "hours": {},
                "days": {},
                "dirty": [],
                "revisit": null,
                "revisited_at": hour,
                "healed": hour,
                "retire": {},
            }),
        );
        rt.base.kv.borrow_mut().insert(
            bundle::STATE_KEY.into(),
            json!({
                "led": 0,
                "next_hour": hour,
                "hours": {},
                "days": {},
                "dirty": [],
                "revisit": null,
                "revisited_at": hour,
                "healed": hour,
                "retire": {},
                "inventory": {
                    "hour": hour,
                    "generation": 1,
                    "current": { "key": "processed/_catalog/blk-1.json", "generation": 1 },
                    "windows": [],
                    "closed": true,
                },
            }),
        );
        let service: Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "cmcd": {"enabled": true},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut metrics = Vec::new();
        let mut usage_rows = Vec::new();
        let row = bundle_stage(&store, &mut metrics, &mut usage_rows, false).unwrap();
        assert_eq!(row.details.as_ref().unwrap()["passes"], 3);
        assert_eq!(row.files, 1);
        assert!(!row.more_pending);
    }

    #[test]
    fn bundle_stage_chains_past_request_error_with_request_idle() {
        struct ErrorRt {
            base: TestRt,
            remaining: std::cell::Cell<u32>,
            win_key: String,
            worker_bodies: RefCell<Vec<Value>>,
            replies: RefCell<std::collections::VecDeque<Value>>,
        }
        impl ErrorRt {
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
        impl crate::setup::SetupStores for ErrorRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.base.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.base.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for ErrorRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                1_700_000_000
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(32)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                self.spend()?;
                self.base.admin_get(k)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.spend()?;
                self.base.admin_cas(k, g, v)
            }
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                self.spend()?;
                let prefix = crate::http::query_value(request.query, "prefix").unwrap_or_default();
                let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                if self.win_key.starts_with(&prefix) {
                    xml.push_str(&format!(
                        "<Contents><Key>{}</Key><Size>10</Size></Contents>",
                        self.win_key
                    ));
                }
                xml.push_str("</ListBucketResult>");
                Ok(crate::admin::FosResponse {
                    status: 200,
                    body: xml.into_bytes(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
            fn worker_dispatch(
                &self,
                requests: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                self.worker_bodies.borrow_mut().push(requests[0].1.clone());
                vec![Ok(self.replies.borrow_mut().pop_front().unwrap())]
            }
        }

        let now = 1_700_000_000i64;
        let hour = now - now.rem_euclid(3600);
        let dt = time::OffsetDateTime::from_unix_timestamp(hour + 600).unwrap();
        let raw_key = format!(
            "raw/request/year={:04}/month={:02}/day={:02}/hour={:02}/minute={:02}/a.gz",
            dt.year(),
            u8::from(dt.month()),
            dt.day(),
            dt.hour(),
            dt.minute(),
        );
        let win_key = crate::ingest::cmcd_summary::cmcd_summary_key(
            &crate::ingest::cmcd_summary::cmcd_summary_prefix("", "request"),
            hour,
            hour + 60,
            "r1",
            1,
        );
        let reserve = bundle::STAGE_CALL_RESERVE.max(TAIL + 1);
        let rt = ErrorRt {
            base: TestRt::default(),
            remaining: std::cell::Cell::new(reserve + MIN_BUNDLE_CALLS),
            win_key,
            worker_bodies: RefCell::new(Vec::new()),
            replies: RefCell::new(std::collections::VecDeque::from([
                json!({
                    "status": "ok",
                    "vcpu_ms": 10,
                    "reports": {
                        "request": { "Ok": {
                            "hours": 0, "days": 0, "partials": 0, "sources": 0,
                            "rows": 0, "bytes_written": 0, "deleted": 0, "discarded": 0,
                            "more_pending": true, "backend_calls": 2,
                            "errors": ["partial_unreadable:eof"],
                        }},
                        "cmcd": { "Ok": {
                            "hours": 1, "days": 0, "partials": 0, "sources": 1,
                            "rows": 1, "bytes_written": 10, "deleted": 0, "discarded": 0,
                            "more_pending": true, "backend_calls": 2, "cas_conflicts": 2,
                        }},
                        "rum": null,
                        "cmcd_first": true,
                    },
                }),
                json!({
                    "status": "ok",
                    "vcpu_ms": 10,
                    "reports": {
                        "request": null,
                        "cmcd": { "Ok": {
                            "hours": 1, "days": 0, "partials": 0, "sources": 1,
                            "rows": 1, "bytes_written": 10, "deleted": 0, "discarded": 0,
                            "more_pending": false, "backend_calls": 1, "cas_conflicts": 1,
                        }},
                        "rum": null,
                        "cmcd_first": true,
                    },
                }),
            ])),
        };
        rt.base.kv.borrow_mut().insert(
            crate::ingest::WATERMARK_KEY.into(),
            json!({ "key": raw_key, "run_id": "req-1" }),
        );
        rt.base.kv.borrow_mut().insert(
            bundle::CMCD_STATE_KEY.into(),
            json!({
                "led": 0,
                "next_hour": hour,
                "hours": {},
                "days": {},
                "dirty": [],
                "revisit": null,
                "revisited_at": hour,
                "retire": {},
            }),
        );
        rt.base.kv.borrow_mut().insert(
            bundle::STATE_KEY.into(),
            json!({
                "led": 100,
                "next_hour": hour + 3600,
                "hours": {},
                "days": {},
                "dirty": [],
                "revisit": null,
                "revisited_at": hour,
                "retire": { "processed/summary_bundle/request/old.parquet": hour },
            }),
        );
        let service: Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "cmcd": {"enabled": true},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut metrics = Vec::new();
        let mut usage_rows = Vec::new();
        let row = bundle_stage(&store, &mut metrics, &mut usage_rows, false).unwrap();
        assert_eq!(row.details.as_ref().unwrap()["passes"], 3);
        assert_eq!(row.details.as_ref().unwrap()["cas_conflicts"], 3);
        assert_eq!(row.details.as_ref().unwrap()["cmcd"]["cas_conflicts"], 3);
        assert_eq!(row.error.as_deref(), Some("partial_unreadable:eof"));
        assert!(row.more_pending);
        assert_eq!(row.outcome, "partial");
        let bodies = rt.worker_bodies.borrow();
        assert_eq!(bodies.len(), 2);
        assert!(bodies[0].get("idle_datasets").is_none());
        assert_eq!(bodies[1]["idle_datasets"], json!(["request"]));
    }

    #[test]
    fn bundle_stage_merges_stop_detail_safely_and_exposes_sibling_stop_detail() {
        struct StopDetailRt {
            base: TestRt,
            remaining: std::cell::Cell<u32>,
            replies: RefCell<std::collections::VecDeque<Value>>,
        }
        impl StopDetailRt {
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
        impl crate::setup::SetupStores for StopDetailRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.base.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.base.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for StopDetailRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                1_700_000_000
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn heap_mib(&self) -> Option<u32> {
                Some(32)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.remaining.get()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                self.spend()?;
                self.base.admin_get(k)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.spend()?;
                self.base.admin_cas(k, g, v)
            }
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                self.spend()?;
                let body = if request.method == "POST" {
                    b"<DeleteResult><Deleted><Key>processed/summary_bundle/request/old.parquet</Key></Deleted></DeleteResult>"
                        .to_vec()
                } else {
                    b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                        .to_vec()
                };
                Ok(crate::admin::FosResponse {
                    status: 200,
                    body,
                    cdn_cache: None,
                    retry_after: None,
                })
            }
            fn worker_dispatch(
                &self,
                _: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                vec![Ok(self.replies.borrow_mut().pop_front().unwrap())]
            }
        }

        let now = 1_700_000_000i64;
        let hour = now - now.rem_euclid(3600);
        let dt = time::OffsetDateTime::from_unix_timestamp(hour + 600).unwrap();
        let raw_key = format!(
            "raw/request/year={:04}/month={:02}/day={:02}/hour={:02}/minute={:02}/a.gz",
            dt.year(),
            u8::from(dt.month()),
            dt.day(),
            dt.hour(),
            dt.minute(),
        );
        let reserve = bundle::STAGE_CALL_RESERVE.max(TAIL + 1);
        let rt = StopDetailRt {
            base: TestRt::default(),
            remaining: std::cell::Cell::new(reserve + MIN_BUNDLE_CALLS),
            replies: RefCell::new(std::collections::VecDeque::from([
                json!({
                    "status": "ok",
                    "vcpu_ms": 10,
                    "reports": {
                        "request": { "Ok": {
                            "hours": 0, "days": 0, "partials": 0, "sources": 0,
                            "rows": 0, "bytes_written": 0, "deleted": 0, "discarded": 0,
                            "inventory_blocks": 1, "more_pending": true, "backend_calls": 2,
                            "stopped": "vcpu",
                            "stop_detail": "day:resumed=2/7:done=2:decode_ms=100:bytes=1024",
                        }},
                        "cmcd": { "Ok": {
                            "hours": 0, "days": 0, "partials": 0, "sources": 0,
                            "rows": 0, "bytes_written": 0, "deleted": 0, "discarded": 0,
                            "more_pending": true, "backend_calls": 1,
                            "stopped": "heap",
                            "stop_detail": "open_loop:pre:h1700000000:vcpu=10:heap=88:mem=83230720",
                        }},
                        "rum": null,
                        "cmcd_first": false,
                    },
                }),
                json!({
                    "status": "ok",
                    "vcpu_ms": 10,
                    "reports": {
                        "request": { "Ok": {
                            "hours": 1, "days": 0, "partials": 0, "sources": 1,
                            "rows": 1, "bytes_written": 10, "deleted": 0, "discarded": 0,
                            "more_pending": false, "backend_calls": 1,
                            "stopped": "heap",
                            "stop_detail": null,
                        }},
                        "cmcd": { "Ok": {
                            "hours": 0, "days": 0, "partials": 0, "sources": 0,
                            "rows": 0, "bytes_written": 0, "deleted": 0, "discarded": 0,
                            "more_pending": false, "backend_calls": 1,
                            "stopped": "heap",
                            "stop_detail": null,
                        }},
                        "rum": null,
                        "cmcd_first": false,
                    },
                }),
            ])),
        };
        rt.base.kv.borrow_mut().insert(
            crate::ingest::WATERMARK_KEY.into(),
            json!({ "key": raw_key, "run_id": "req-1" }),
        );
        rt.base.kv.borrow_mut().insert(
            bundle::CMCD_STATE_KEY.into(),
            json!({
                "led": 0,
                "next_hour": hour,
                "hours": {},
                "days": {},
                "dirty": [],
                "revisit": null,
                "revisited_at": hour,
                "retire": {},
            }),
        );
        rt.base.kv.borrow_mut().insert(
            bundle::STATE_KEY.into(),
            json!({
                "led": 100,
                "next_hour": hour + 3600,
                "hours": {},
                "days": {},
                "dirty": [],
                "revisit": null,
                "revisited_at": hour,
                "retire": { "processed/summary_bundle/request/old.parquet": hour },
            }),
        );
        let service: Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "cmcd": {"enabled": true},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut metrics = Vec::new();
        let mut usage_rows = Vec::new();
        let row = bundle_stage(&store, &mut metrics, &mut usage_rows, false).unwrap();
        let details = row.details.as_ref().unwrap();
        assert_eq!(details["passes"], 3);
        assert_eq!(details["stopped"], "heap");
        assert!(
            details["stop_detail"].is_null(),
            "unexpected stop_detail: {details}"
        );
        assert_eq!(
            details["cmcd"]["stop_detail"],
            "open_loop:pre:h1700000000:vcpu=10:heap=88:mem=83230720"
        );
    }

    #[test]
    fn pass_chain_forwards_worker_kv_classes_and_compaction_counters() {
        struct PassRt(TestRt, RefCell<Option<Value>>);
        impl crate::setup::SetupStores for PassRt {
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
        impl Runtime for PassRt {
            fn config(&self, key: &str) -> Result<Option<String>, String> {
                self.0.config(key)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.0.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.0.random()
            }
            fn now(&self) -> u64 {
                self.0.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.0.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.0.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.0.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.0.compute_service_version()
            }
            fn admin_remaining_calls(&self) -> u32 {
                32
            }
            fn worker_dispatch(
                &self,
                _: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                vec![Ok(self.1.borrow().clone().unwrap())]
            }
        }
        let rt = PassRt(
            TestRt::default(),
            RefCell::new(Some(json!({
                "status": "ok",
                "calls": 19,
                "vcpu_ms": 120,
                "kv_ops": 7,
                "kv_class_a": 3,
                "kv_class_b": 4,
                "report": {
                    "compacts": 1,
                    "sources": 2,
                    "rows": 10,
                    "bytes_written": 500,
                    "deleted": 2,
                    "failed": 0,
                    "more_pending": false,
                    "errors": [],
                    "read_backs": 2,
                    "read_back_retries": 1,
                    "state_lag_events": 1,
                    "cas_conflicts": 1,
                    "bloom_written": 1,
                    "sources_skipped": 1,
                }
            }))),
        );
        let service: crate::admin::Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let buffer = LogBuffer::new("svc1", "turn1");
        let mut metrics = Vec::new();
        let mut usage_rows = Vec::new();
        let mut chain = PassChain::new(&rt, "request_compact");
        chain.run(
            &store,
            &buffer,
            &mut metrics,
            &mut usage_rows,
            PassTarget {
                reserve: Duration::ZERO,
                limit: 1,
                table: None,
                turn: "turn1",
            },
        );
        let row = chain.finish(&rt).unwrap();
        let details = row.details.unwrap();
        assert_eq!(details["worker_calls"], 19);
        assert_eq!(details["worker_kv_ops"], 7);
        assert_eq!(details["worker_kv_class_a"], 3);
        assert_eq!(details["worker_kv_class_b"], 4);
        assert_eq!(details["read_backs"], 2);
        assert_eq!(details["read_back_retries"], 1);
        assert_eq!(details["state_lag_events"], 1);
        assert_eq!(details["cas_conflicts"], 1);
        assert_eq!(details["bloom_written"], 1);
        assert_eq!(details["sources_skipped"], 1);
    }

    #[test]
    fn pass_chain_forwards_session_seg_telemetry_and_treats_built_as_progress() {
        use std::collections::VecDeque;
        struct SeqPassRt(TestRt, RefCell<VecDeque<Value>>);
        impl crate::setup::SetupStores for SeqPassRt {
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
        impl Runtime for SeqPassRt {
            fn config(&self, key: &str) -> Result<Option<String>, String> {
                self.0.config(key)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.0.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.0.random()
            }
            fn now(&self) -> u64 {
                self.0.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.0.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.0.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.0.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.0.compute_service_version()
            }
            fn admin_remaining_calls(&self) -> u32 {
                32
            }
            fn worker_dispatch(
                &self,
                _: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                vec![Ok(self.1.borrow_mut().pop_front().unwrap())]
            }
        }
        let service: crate::admin::Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let buffer = LogBuffer::new("svc1", "turn1");
        let mut metrics = Vec::new();
        let mut usage_rows = Vec::new();

        // Multi-pass chain progressing solely via session_seg_built forwards all 6 fields.
        let mut skip_reasons = serde_json::Map::new();
        for idx in 0..20 {
            skip_reasons.insert(format!("r{idx:02}"), json!(1));
        }
        let rt = SeqPassRt(
            TestRt::default(),
            RefCell::new(VecDeque::from([
                json!({
                    "status": "ok",
                    "report": {
                        "compacts": 0, "sources": 0, "rows": 0, "bytes_written": 0,
                        "deleted": 0, "failed": 0, "more_pending": true, "errors": [],
                        "session_seg_built": 1,
                        "session_seg_already_built": 2,
                        "session_seg_skipped": 1,
                        "session_seg_deferred": 3,
                        "session_seg_skip_reasons": {"files": 1},
                        "session_seg_defer_reasons": {"calls": 2, "vcpu": 1},
                    }
                }),
                json!({
                    "status": "ok",
                    "report": {
                        "compacts": 0, "sources": 0, "rows": 0, "bytes_written": 0,
                        "deleted": 0, "failed": 0, "more_pending": false, "errors": [],
                        "session_seg_built": 2,
                        "session_seg_skipped": 20,
                        "session_seg_skip_reasons": skip_reasons,
                        "session_seg_defer_reasons": {"calls": 0},
                    }
                }),
            ])),
        );
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut chain = PassChain::new(&rt, "request_compact");
        let idle = chain.run(
            &store,
            &buffer,
            &mut metrics,
            &mut usage_rows,
            PassTarget {
                reserve: Duration::ZERO,
                limit: 4,
                table: None,
                turn: "turn1",
            },
        );
        assert!(!idle);
        let row = chain.finish(&rt).unwrap();
        assert_eq!(row.outcome, "done");
        assert!(!row.backlog);
        let details = row.details.unwrap();
        assert_eq!(details["passes"], 2);
        assert_eq!(details["session_seg_built"], 3);
        assert_eq!(details["session_seg_already_built"], 2);
        assert_eq!(details["session_seg_skipped"], 21);
        assert_eq!(details["session_seg_deferred"], 3);
        assert_eq!(
            details["session_seg_skip_reasons"]
                .as_object()
                .unwrap()
                .len(),
            MAX_SESSION_SEG_REASONS
        );
        assert_eq!(details["session_seg_skip_reasons"]["files"], 1);
        assert_eq!(
            details["session_seg_defer_reasons"],
            json!({"calls": 2, "vcpu": 1})
        );

        // Blocked pass that built a session segment still marks backlog (progressed = true).
        let rt_blocked = SeqPassRt(
            TestRt::default(),
            RefCell::new(VecDeque::from([json!({
                "status": "ok",
                "report": {
                    "compacts": 0, "sources": 0, "rows": 0, "bytes_written": 0,
                    "deleted": 0, "failed": 0, "more_pending": true,
                    "stopped": "state_lag", "errors": [],
                    "session_seg_built": 1,
                }
            })])),
        );
        let store_blocked = Store {
            runtime: &rt_blocked,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut chain_blocked = PassChain::new(&rt_blocked, "request_compact");
        assert!(!chain_blocked.run(
            &store_blocked,
            &buffer,
            &mut metrics,
            &mut usage_rows,
            PassTarget {
                reserve: Duration::ZERO,
                limit: 4,
                table: None,
                turn: "turn-blocked",
            },
        ));
        let row_blocked = chain_blocked.finish(&rt_blocked).unwrap();
        assert_eq!(row_blocked.outcome, "partial");
        assert!(row_blocked.backlog);

        // Zero-valued session_seg_* fields are omitted from details.
        let rt_empty = SeqPassRt(
            TestRt::default(),
            RefCell::new(VecDeque::from([json!({
                "status": "ok",
                "report": {
                    "compacts": 1, "sources": 2, "rows": 10, "bytes_written": 500,
                    "deleted": 0, "failed": 0, "more_pending": false, "errors": [],
                }
            })])),
        );
        let store_empty = Store {
            runtime: &rt_empty,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut chain_empty = PassChain::new(&rt_empty, "request_compact");
        chain_empty.run(
            &store_empty,
            &buffer,
            &mut metrics,
            &mut usage_rows,
            PassTarget {
                reserve: Duration::ZERO,
                limit: 1,
                table: None,
                turn: "turn2",
            },
        );
        let empty_details = chain_empty.finish(&rt_empty).unwrap().details.unwrap();
        for key in [
            "session_seg_built",
            "session_seg_already_built",
            "session_seg_skipped",
            "session_seg_deferred",
            "session_seg_skip_reasons",
            "session_seg_defer_reasons",
        ] {
            assert!(empty_details.get(key).is_none(), "expected {key} omitted");
        }
    }

    #[test]
    fn pass_chain_reports_idle_when_later_pass_finishes_cleanly() {
        use std::collections::VecDeque;
        struct SeqPassRt(TestRt, RefCell<VecDeque<Value>>);
        impl crate::setup::SetupStores for SeqPassRt {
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
        impl Runtime for SeqPassRt {
            fn config(&self, key: &str) -> Result<Option<String>, String> {
                self.0.config(key)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.0.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.0.random()
            }
            fn now(&self) -> u64 {
                self.0.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.0.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.0.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.0.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.0.compute_service_version()
            }
            fn admin_remaining_calls(&self) -> u32 {
                32
            }
            fn worker_dispatch(
                &self,
                _: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                vec![Ok(self.1.borrow_mut().pop_front().unwrap())]
            }
        }
        let service: crate::admin::Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let buffer = LogBuffer::new("svc1", "turn1");
        let mut metrics = Vec::new();
        let mut usage_rows = Vec::new();

        // Pass 1 stops with call_budget, pass 2 finishes clean empty -> chain reports idle
        // so schedule emits dataset_executions["request_compact"] instead of "missing".
        let next_check = TestRt::default().now() + 900;
        let rt = SeqPassRt(
            TestRt::default(),
            RefCell::new(VecDeque::from([
                json!({
                    "status": "ok",
                    "report": {
                        "compacts": 0, "sources": 0, "rows": 0, "bytes_written": 0,
                        "deleted": 0, "failed": 0, "more_pending": true,
                        "stopped": "call_budget", "errors": [],
                    }
                }),
                json!({
                    "status": "ok",
                    "report": {
                        "compacts": 0, "sources": 0, "rows": 0, "bytes_written": 0,
                        "deleted": 0, "failed": 0, "more_pending": false,
                        "errors": [], "next_check_at": next_check,
                    }
                }),
            ])),
        );
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut chain = PassChain::new(&rt, "request_compact");
        let idle = chain.run(
            &store,
            &buffer,
            &mut metrics,
            &mut usage_rows,
            PassTarget {
                reserve: Duration::ZERO,
                limit: 4,
                table: None,
                turn: "turn1",
            },
        );
        assert!(idle);
        assert_eq!(chain.next_check_at, Some(next_check));
        assert!(chain.finish(&rt).is_none());

        // Pass 1 progresses via session_seg_built, pass 2 finishes clean empty ->
        // chain reports idle (caught up) AND emits a "done" cron_runs row.
        let rt_done = SeqPassRt(
            TestRt::default(),
            RefCell::new(VecDeque::from([
                json!({
                    "status": "ok",
                    "report": {
                        "compacts": 0, "sources": 0, "rows": 0, "bytes_written": 0,
                        "deleted": 0, "failed": 0, "more_pending": true, "errors": [],
                        "session_seg_built": 1,
                    }
                }),
                json!({
                    "status": "ok",
                    "report": {
                        "compacts": 0, "sources": 0, "rows": 0, "bytes_written": 0,
                        "deleted": 0, "failed": 0, "more_pending": false,
                        "errors": [], "next_check_at": next_check,
                    }
                }),
            ])),
        );
        let store_done = Store {
            runtime: &rt_done,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut chain_done = PassChain::new(&rt_done, "request_compact");
        let idle_done = chain_done.run(
            &store_done,
            &buffer,
            &mut metrics,
            &mut usage_rows,
            PassTarget {
                reserve: Duration::ZERO,
                limit: 4,
                table: None,
                turn: "turn2",
            },
        );
        assert!(idle_done);
        assert_eq!(chain_done.next_check_at, Some(next_check));
        let row_done = chain_done.finish(&rt_done).unwrap();
        assert_eq!(row_done.outcome, "done");
        assert_eq!(row_done.details.unwrap()["session_seg_built"], 1);
    }

    #[test]
    fn traffic_rows_cache_key_scopes_storage_and_ttl_distinguishes_day_age() {
        let base_svc: crate::admin::Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket-a", "fos_prefix": "p1", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "rum": {"enabled": false}
        }))
        .unwrap();
        let day_dir = "year=2027/month=01/day=15";
        let key_a = traffic_rows_cache_key(&base_svc, day_dir);

        let mut other_svc = base_svc.clone();
        other_svc.service_id = "svc2".into();
        assert_ne!(key_a, traffic_rows_cache_key(&other_svc, day_dir));

        let mut other_prefix = base_svc.clone();
        other_prefix.fos_prefix = "p2".into();
        assert_ne!(key_a, traffic_rows_cache_key(&other_prefix, day_dir));

        let mut other_bucket = base_svc.clone();
        other_bucket.fos_bucket = "bucket-b".into();
        assert_ne!(key_a, traffic_rows_cache_key(&other_bucket, day_dir));

        let mut other_region = base_svc;
        other_region.fos_region = "eu-central-1".into();
        assert_ne!(key_a, traffic_rows_cache_key(&other_region, day_dir));

        let today = 1_800_000_000 / 86_400 * 86_400;
        assert_eq!(traffic_rows_cache_ttl(today, today), TRAFFIC_ROWS_TODAY_TTL);
        assert_eq!(
            traffic_rows_cache_ttl(today, today + 3_600),
            TRAFFIC_ROWS_TODAY_TTL
        );
        assert_eq!(
            traffic_rows_cache_ttl(today, today - 86_400),
            TRAFFIC_ROWS_YESTERDAY_TTL
        );
        assert_eq!(
            traffic_rows_cache_ttl(today, today - 2 * 86_400),
            TRAFFIC_ROWS_CLOSED_TTL
        );
        assert_eq!(
            traffic_rows_cache_ttl(today, today - 3 * 86_400),
            TRAFFIC_ROWS_CLOSED_TTL
        );
        assert_eq!(traffic_rows_surrogate("svc1"), "fla-traffic-rows-svc1");
    }

    #[test]
    fn logged_traffic_does_not_cache_truncated_second_page() {
        struct TrafficRt {
            base: TestRt,
            truncate_page2: std::cell::Cell<bool>,
            cache_puts: std::cell::Cell<u32>,
        }
        impl crate::setup::SetupStores for TrafficRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.base.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.base.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for TrafficRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                Ok(Some(format!("test-{name}")))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                self.base.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                self.base.admin_get(k)
            }
            fn logged_traffic(&self, _: &str, _: u64, to: u64) -> Result<Value, String> {
                Ok(json!({
                    "days": [{"day": to - 86_400, "requests": 100, "edge_requests": 100}]
                }))
            }
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                let xml = if request.query.contains("continuation-token=tok1") {
                    if self.truncate_page2.get() {
                        "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>tok2</NextContinuationToken></ListBucketResult>"
                    } else {
                        "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                    }
                } else {
                    "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>tok1</NextContinuationToken></ListBucketResult>"
                };
                Ok(crate::admin::FosResponse {
                    status: 200,
                    body: xml.as_bytes().to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
            fn core_cache_lookup(
                &self,
                _: &str,
            ) -> Result<Option<crate::shell::CoreCacheEntry>, crate::shell::CoreCacheError>
            {
                Ok(None)
            }
            fn core_cache_replace(
                &self,
                _: &str,
                _: &[&str],
                _: Duration,
                _: &dyn Fn(Option<crate::shell::CoreCacheEntry>) -> crate::shell::CoreCacheEntry,
            ) -> Result<(), crate::shell::CoreCacheError> {
                self.cache_puts.set(self.cache_puts.get() + 1);
                Ok(())
            }
        }
        let rt = TrafficRt {
            base: TestRt::default(),
            truncate_page2: std::cell::Cell::new(true),
            cache_puts: std::cell::Cell::new(0),
        };
        rt.base.kv.borrow_mut().insert(
            "admin:install".into(),
            json!({"service_id": "svc1", "job_id": null, "fence": 0}),
        );
        rt.base.kv.borrow_mut().insert(
            "svc:svc1".into(),
            json!({
                "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
                "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
                "log_period": 60, "sample_rate": 100, "edge_only": false, "custom_condition": "",
                "fos_bucket": "bucket-a", "fos_prefix": "", "fos_region": "us-east-1",
                "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
                "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
                "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
                "last_reconcile": null, "pending_job_id": null, "rum": {"enabled": false}
            }),
        );
        let truncated = logged_traffic(&rt);
        assert_eq!(truncated.response.status, 200);
        assert_eq!(
            rt.cache_puts.get(),
            0,
            "truncated >2000-key day must not be cached"
        );

        rt.truncate_page2.set(false);
        let complete = logged_traffic(&rt);
        assert_eq!(complete.response.status, 200);
        assert_eq!(
            rt.cache_puts.get(),
            1,
            "complete 2-page day must still be cached"
        );
    }

    #[test]
    fn request_compact_stage_mirrors_idle_backoff_when_compaction_due_is_false() {
        struct CompactRt {
            base: TestRt,
            worker_reply: RefCell<Value>,
        }
        impl crate::setup::SetupStores for CompactRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.base.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.base.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for CompactRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                self.base.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                self.base.admin_get(k)
            }
            fn worker_dispatch(
                &self,
                _: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                vec![Ok(self.worker_reply.borrow().clone())]
            }
        }
        let now = 1_700_000_000u64;
        let idle_reply = |next_check_at: Option<u64>| {
            let mut report = json!({
                "compacts": 0, "sources": 0, "rows": 0, "bytes_written": 0,
                "deleted": 0, "failed": 0, "more_pending": false, "errors": [],
            });
            if let Some(at) = next_check_at {
                report["next_check_at"] = json!(at);
            }
            json!({"status": "ok", "vcpu_ms": 10, "report": report})
        };
        let rt = CompactRt {
            base: TestRt::default(),
            worker_reply: RefCell::new(idle_reply(Some(now + compaction::REQUEST_IDLE_CHECK_S))),
        };
        let service: Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let tick = TickContext {
            service: &service,
            access_key: "ak",
            secret_key: "sk",
            run_id: "r1",
            tick_id: "t1",
            trigger: "clock",
            actor: "system",
            bucket: 0,
            started: Instant::now(),
        };
        let wm_idle = json!({
            "catalog": {
                "version": crate::ingest::catalog::VERSION,
                "generation": 0,
                "compaction_due": false,
                "next_compaction_check": now - 10,
            }
        });
        rt.base
            .kv
            .borrow_mut()
            .insert(crate::ingest::WATERMARK_KEY.into(), wm_idle.clone());
        let outcome = compact_execution(&rt, &tick);
        assert!(outcome.idle.request_compact);
        assert_eq!(
            outcome.next_check_at,
            Some(now + compaction::REQUEST_IDLE_CHECK_S)
        );
        assert_eq!(rt.base.kv.borrow()[crate::ingest::WATERMARK_KEY], wm_idle);

        *rt.worker_reply.borrow_mut() = idle_reply(Some(now + 45));
        assert_eq!(compact_execution(&rt, &tick).next_check_at, Some(now + 45));

        *rt.worker_reply.borrow_mut() = idle_reply(Some(now));
        assert_eq!(compact_execution(&rt, &tick).next_check_at, None);

        *rt.worker_reply.borrow_mut() = idle_reply(None);
        assert_eq!(
            compact_execution(&rt, &tick).next_check_at,
            Some(now + compaction::REQUEST_IDLE_CHECK_S)
        );

        rt.base.kv.borrow_mut().insert(
            crate::ingest::WATERMARK_KEY.into(),
            json!({
                "catalog": {
                    "version": crate::ingest::catalog::VERSION,
                    "generation": 0,
                    "compaction_due": true,
                    "next_compaction_check": 0,
                }
            }),
        );
        *rt.worker_reply.borrow_mut() = idle_reply(Some(now + compaction::REQUEST_IDLE_CHECK_S));
        assert_eq!(
            compact_execution(&rt, &tick).next_check_at,
            Some(now + compaction::REQUEST_MIN_AGE_S)
        );
    }

    #[test]
    fn compact_execution_skips_rum_due_during_active_request_backlog_and_rechecks_after_60s() {
        struct DeferRt {
            base: TestRt,
            kv_reads: RefCell<Vec<String>>,
            cache: RefCell<BTreeMap<String, crate::shell::CoreCacheEntry>>,
            more_pending: std::cell::Cell<bool>,
        }
        impl crate::setup::SetupStores for DeferRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.base.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.base.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for DeferRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                self.base.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                self.kv_reads.borrow_mut().push(k.to_owned());
                self.base.admin_get(k)
            }
            fn core_cache_lookup(
                &self,
                k: &str,
            ) -> Result<Option<crate::shell::CoreCacheEntry>, crate::shell::CoreCacheError>
            {
                Ok(self.cache.borrow().get(k).cloned())
            }
            fn core_cache_replace(
                &self,
                k: &str,
                _: &[&str],
                _: Duration,
                update: &dyn Fn(
                    Option<crate::shell::CoreCacheEntry>,
                ) -> crate::shell::CoreCacheEntry,
            ) -> Result<(), crate::shell::CoreCacheError> {
                let prev = self.cache.borrow().get(k).cloned();
                self.cache.borrow_mut().insert(k.to_owned(), update(prev));
                Ok(())
            }
            fn worker_dispatch(
                &self,
                _: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                vec![Ok(json!({
                    "status": "ok",
                    "vcpu_ms": 10,
                    "report": {
                        "compacts": 1, "sources": 2, "rows": 10, "bytes_written": 100,
                        "deleted": 0, "failed": 0, "more_pending": self.more_pending.get(),
                        "errors": [],
                    }
                }))]
            }
        }
        let now = 1_700_000_000u64;
        let rt = DeferRt {
            base: TestRt::default(),
            kv_reads: RefCell::new(Vec::new()),
            cache: RefCell::new(BTreeMap::new()),
            more_pending: std::cell::Cell::new(true),
        };
        rt.base.kv.borrow_mut().insert(
            crate::ingest::WATERMARK_KEY.into(),
            json!({
                "catalog": {
                    "version": crate::ingest::catalog::VERSION,
                    "generation": 0,
                    "compaction_due": true,
                    "next_compaction_check": 0,
                }
            }),
        );
        for key in compaction::RUM_STATE_KEYS {
            rt.base.kv.borrow_mut().insert(
                key.into(),
                json!({
                    "rum_scanned": true,
                    "next_check": now + 300,
                    "lease_until": 0,
                }),
            );
        }
        let service: Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": true, "endpoint_name": "rum", "log_period": 60}
        }))
        .unwrap();
        let tick = TickContext {
            service: &service,
            access_key: "ak",
            secret_key: "sk",
            run_id: "r1",
            tick_id: "t1",
            trigger: "clock",
            actor: "system",
            bucket: 0,
            started: Instant::now(),
        };
        let rum_reads = |rt: &DeferRt| {
            let rum_wm = crate::ingest::watermark_key(crate::ingest::rum::STREAM);
            rt.kv_reads
                .borrow()
                .iter()
                .filter(|k| {
                    k.as_str() == rum_wm || compaction::RUM_STATE_KEYS.contains(&k.as_str())
                })
                .count()
        };

        let first = compact_execution(&rt, &tick);
        assert!(first.compact_pending);
        assert_eq!(rum_reads(&rt), 3);

        rt.base.elapsed.set(2);
        rt.kv_reads.borrow_mut().clear();
        let second = compact_execution(&rt, &tick);
        assert!(second.compact_pending);
        assert_eq!(rum_reads(&rt), 0);

        rt.base
            .elapsed
            .set(crate::admin::schedule::COMPACT_INTERVAL_S);
        rt.kv_reads.borrow_mut().clear();
        let third = compact_execution(&rt, &tick);
        assert!(third.compact_pending);
        assert_eq!(rum_reads(&rt), 3);

        rt.base
            .elapsed
            .set(crate::admin::schedule::COMPACT_INTERVAL_S + 2);
        rt.more_pending.set(false);
        rt.kv_reads.borrow_mut().clear();
        let fourth = compact_execution(&rt, &tick);
        assert!(!fourth.compact_pending);
        assert!(fourth.idle.rum_compact);
        assert_eq!(rum_reads(&rt), 3);

        rt.kv_reads.borrow_mut().clear();
        let fifth = compact_execution(&rt, &tick);
        assert!(!fifth.compact_pending);
        assert_eq!(
            rum_reads(&rt),
            3,
            "cleared defer must re-enable immediate rum_compact_due checks"
        );
    }

    #[test]
    fn compact_stage_reuses_compact_and_billing_state_reads() {
        struct BillingRt {
            base: TestRt,
            kv_reads: RefCell<Vec<String>>,
            forbid_worker: std::cell::Cell<bool>,
            worker_calls: std::cell::Cell<u32>,
        }
        impl crate::setup::SetupStores for BillingRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.base.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.base.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for BillingRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                self.base.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                self.kv_reads.borrow_mut().push(k.to_owned());
                self.base.admin_get(k)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.base.admin_cas(k, g, v)
            }
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                self.base.admin_fos(request)
            }
            fn worker_dispatch(
                &self,
                _: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                self.worker_calls.set(self.worker_calls.get() + 1);
                if self.forbid_worker.get() {
                    vec![Err(crate::shell::WORKER_DISPATCH_FORBIDDEN.into())]
                } else {
                    Vec::new()
                }
            }
        }

        let day_label = |day: i64| {
            let t = time::OffsetDateTime::from_unix_timestamp(day * 86_400).unwrap();
            format!("{:04}-{:02}-{:02}", t.year(), u8::from(t.month()), t.day())
        };
        let rt = BillingRt {
            base: TestRt::default(),
            kv_reads: RefCell::new(Vec::new()),
            forbid_worker: std::cell::Cell::new(false),
            worker_calls: std::cell::Cell::new(0),
        };
        let now = rt.now() as i64;
        let today = now.div_euclid(86_400);
        let closed_last = (now - 2 * 3600).div_euclid(86_400) - 1;
        let mut done = serde_json::Map::new();
        let mut checked = serde_json::Map::new();
        for kind in LogKind::ALL {
            done.insert(kind.as_str().to_owned(), json!(closed_last));
            for day in (today - 2)..=today {
                checked.insert(format!("{}:{}", kind.as_str(), day_label(day)), json!(now));
            }
        }
        rt.base.kv.borrow_mut().insert(
            "logs:compact_state".into(),
            json!({"done": done, "checked": checked}),
        );
        let mut days = serde_json::Map::new();
        for day in (today - 31)..=closed_last {
            days.insert(day.to_string(), json!({"complete": true, "checked": now}));
        }
        rt.base
            .kv
            .borrow_mut()
            .insert("logs:billing_state".into(), json!({"days": days.clone()}));
        let mut months = serde_json::Map::new();
        for day in (today - 31)..=closed_last {
            let t = time::OffsetDateTime::from_unix_timestamp(day * 86_400).unwrap();
            months.insert(
                format!("{:04}-{:02}", t.year(), u8::from(t.month())),
                json!({"days": {}, "part": null, "complete": true}),
            );
        }
        rt.base
            .kv
            .borrow_mut()
            .insert("logs:fos_billing_state".into(), json!({"months": months}));

        let mut service: Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": false}
        }))
        .unwrap();
        service.delete_after = true;
        let settings = OperationalLogSettings::default();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let count = |key: &str| {
            rt.kv_reads
                .borrow()
                .iter()
                .filter(|k| k.as_str() == key)
                .count()
        };

        let mut metrics = Vec::new();
        let mut usage_rows = Vec::new();
        let buffer = LogBuffer::new(&service.service_id, "r-compact");
        assert!(compact_stage(
            &store,
            &buffer,
            "r-compact",
            &settings,
            &mut metrics,
            &mut usage_rows
        )
        .is_none());
        assert_eq!(count("logs:compact_state"), 1);
        assert_eq!(count("logs:billing_state"), 1);
        assert_eq!(count("logs:fos_billing_state"), 1);
        assert_eq!(rt.worker_calls.get(), 0);

        days.insert(
            closed_last.to_string(),
            json!({"complete": false, "next": 1, "checked": now}),
        );
        rt.base
            .kv
            .borrow_mut()
            .insert("logs:billing_state".into(), json!({"days": days}));
        rt.forbid_worker.set(true);
        rt.kv_reads.borrow_mut().clear();
        assert!(compact_stage(
            &store,
            &buffer,
            "r-compact",
            &settings,
            &mut metrics,
            &mut usage_rows
        )
        .is_none());
        assert_eq!(rt.worker_calls.get(), 1);
        assert_eq!(count("logs:compact_state"), 1);
        assert_eq!(count("logs:billing_state"), 1);
        assert_eq!(
            rt.base.kv.borrow()["logs:billing_state"]["days"][closed_last.to_string()]["complete"],
            true
        );
    }

    #[test]
    fn backfill_activates_cron_state_before_writing_job_and_handles_cas_failures() {
        use std::cell::{Cell, RefCell};

        #[derive(Default)]
        struct BackfillApiRt {
            kv: RefCell<BTreeMap<String, (String, Value)>>,
            writes: RefCell<Vec<String>>,
            cron_conflicts: Cell<u32>,
            next_gen: Cell<u64>,
        }
        impl crate::setup::SetupStores for BackfillApiRt {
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
        impl Runtime for BackfillApiRt {
            fn config(&self, _: &str) -> Result<Option<String>, String> {
                Ok(None)
            }
            fn secret(&self, _: &str) -> Result<Option<String>, String> {
                Ok(Some("tok".into()))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                Ok([5; 32])
            }
            fn now(&self) -> u64 {
                1_700_000_000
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
                Ok(self.kv.borrow().get(key).map(|(generation, value)| Record {
                    generation: generation.clone(),
                    value: value.clone(),
                }))
            }
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                if key == "cron:state" && self.cron_conflicts.get() > 0 {
                    self.cron_conflicts.set(self.cron_conflicts.get() - 1);
                    return Ok(false);
                }
                let mut kv = self.kv.borrow_mut();
                if kv.get(key).map(|(g, _)| g.as_str()) != generation {
                    return Ok(false);
                }
                self.next_gen.set(self.next_gen.get() + 1);
                kv.insert(key.into(), (self.next_gen.get().to_string(), value.clone()));
                self.writes.borrow_mut().push(key.into());
                Ok(true)
            }
            fn admin_fos(
                &self,
                _: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                Err("unused".into())
            }
            fn admin_api(
                &self,
                _: crate::admin::ApiRequest<'_>,
            ) -> Result<crate::admin::ApiResponse, String> {
                Err("unused".into())
            }
            fn admin_api_raw(
                &self,
                _: crate::admin::ApiRawRequest<'_>,
            ) -> Result<crate::admin::ApiResponse, String> {
                Err("unused".into())
            }
        }

        let seed_service = |rt: &BackfillApiRt| {
            let service = json!({
                "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
                "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
                "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
                "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
                "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
                "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
                "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
                "last_reconcile": null, "pending_job_id": null
            });
            rt.kv.borrow_mut().insert(
                "admin:install".into(),
                ("1".into(), json!({"service_id": "svc1", "fence": 0})),
            );
            rt.kv
                .borrow_mut()
                .insert("svc:svc1".into(), ("1".into(), service));
        };
        let req = || Request {
            method: "POST".into(),
            path: "/api/admin/logs/backfill".into(),
            headers: BTreeMap::new(),
            body: b"{}".to_vec(),
        };

        let rt = BackfillApiRt::default();
        seed_service(&rt);
        rt.kv.borrow_mut().insert(
            "cron:state".into(),
            (
                "1".into(),
                json!({
                    "last_tick": 1_699_999_900,
                    "last_bucket": 10,
                    "backfill_active": false,
                    "jobs": {"ingest": {"idle_streak": 5, "retry_after": 99, "more_pending": false, "last_run": 1_699_999_900}}
                }),
            ),
        );
        rt.cron_conflicts.set(1);
        let outcome = backfill(&rt, "alice", &req());
        assert_eq!(outcome.response.status, 200);
        assert_eq!(
            *rt.writes.borrow(),
            vec!["cron:state", crate::ingest::BACKFILL_KEY]
        );
        let cron = rt.kv.borrow()["cron:state"].1.clone();
        assert_eq!(cron["backfill_active"], true);
        assert_eq!(
            cron["backfill_hold_until"],
            1_700_000_000 + super::super::BACKFILL_HOLD_S
        );
        assert_eq!(cron["jobs"]["ingest"]["more_pending"], true);
        assert_eq!(cron["jobs"]["ingest"]["retry_after"], 0);
        assert_eq!(cron["jobs"]["ingest"]["idle_streak"], 0);
        assert_eq!(cron["jobs"]["ingest"]["last_run"], 1_699_999_900);

        let cold = BackfillApiRt::default();
        seed_service(&cold);
        assert_eq!(backfill(&cold, "alice", &req()).response.status, 200);
        assert_eq!(
            *cold.writes.borrow(),
            vec!["cron:state", crate::ingest::BACKFILL_KEY]
        );
        let cron: super::super::model::CronState =
            serde_json::from_value(cold.kv.borrow()["cron:state"].1.clone()).unwrap();
        assert_eq!(cron.backfill_active, Some(true));
        assert_eq!(
            cron.backfill_hold_until,
            1_700_000_000 + super::super::BACKFILL_HOLD_S
        );

        let failed = BackfillApiRt::default();
        seed_service(&failed);
        failed.kv.borrow_mut().insert(
            "cron:state".into(),
            ("1".into(), json!({"backfill_active": false})),
        );
        failed.cron_conflicts.set(3);
        let outcome = backfill(&failed, "alice", &req());
        assert_eq!(outcome.response.status, 503);
        assert!(failed.writes.borrow().is_empty());
        assert!(!failed.kv.borrow().contains_key(crate::ingest::BACKFILL_KEY));
    }

    struct MultiRumRt {
        base: TestRt,
        dispatched: RefCell<Vec<Value>>,
        replies: RefCell<std::collections::VecDeque<Value>>,
    }

    impl crate::setup::SetupStores for MultiRumRt {
        fn config_present(&self, k: &str) -> Result<bool, String> {
            self.base.config_present(k)
        }
        fn secret_present(&self, k: &str) -> Result<bool, String> {
            self.base.secret_present(k)
        }
        fn state_linked(&self) -> Result<bool, String> {
            self.base.state_linked()
        }
    }

    impl Runtime for MultiRumRt {
        fn config(&self, k: &str) -> Result<Option<String>, String> {
            self.base.config(k)
        }
        fn secret(&self, name: &str) -> Result<Option<String>, String> {
            self.base.secret(name)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            self.base.random()
        }
        fn now(&self) -> u64 {
            self.base.now()
        }
        fn checks(&self, live: bool) -> Result<Value, String> {
            self.base.checks(live)
        }
        fn versions(&self) -> Result<Value, String> {
            self.base.versions()
        }
        fn compute_service_id(&self) -> Option<String> {
            self.base.compute_service_id()
        }
        fn compute_service_version(&self) -> Option<String> {
            self.base.compute_service_version()
        }
        fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
            self.base.admin_get(k)
        }
        fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
            self.base.admin_cas(k, g, v)
        }
        fn admin_remaining_calls(&self) -> u32 {
            32
        }
        fn worker_dispatch(
            &self,
            requests: &[(String, Value)],
            _: Duration,
        ) -> Vec<Result<Value, String>> {
            self.dispatched.borrow_mut().push(requests[0].1.clone());
            vec![self
                .replies
                .borrow_mut()
                .pop_front()
                .ok_or_else(|| "missing_reply".into())]
        }
    }

    fn rum_service() -> Service {
        serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": true, "endpoint_name": "rum", "log_period": 60}
        }))
        .unwrap()
    }

    #[test]
    fn rum_compact_stage_batches_due_tables_in_one_worker_dispatch() {
        let rt = MultiRumRt {
            base: TestRt::default(),
            dispatched: RefCell::new(Vec::new()),
            replies: RefCell::new(std::collections::VecDeque::from([json!({
                "status": "ok",
                "vcpu_ms": 95,
                "kv_ops": 5,
                "kv_class_a": 2,
                "kv_class_b": 3,
                "reports": [
                    {
                        "table": "client_errors",
                        "status": "ok",
                        "report": {
                            "compacts": 1, "sources": 2, "rows": 10, "bytes_written": 100,
                            "deleted": 0, "failed": 0, "more_pending": false, "errors": [],
                            "created_files": [{"key": "processed/rum/client_errors/c1.parquet", "bytes": 100, "at": 10}]
                        }
                    },
                    {
                        "table": "client_vitals",
                        "status": "ok",
                        "report": {
                            "compacts": 1, "sources": 3, "rows": 20, "bytes_written": 250,
                            "deleted": 0, "failed": 0, "more_pending": false, "errors": [],
                            "created_files": [{"key": "processed/rum/client_vitals/c2.parquet", "bytes": 250, "at": 20}]
                        }
                    }
                ],
                "more_pending": false
            })])),
        };
        let service = rum_service();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let buffer = LogBuffer::new("svc1", "r1");
        let mut outcome = CompactOutcome {
            rows: Vec::new(),
            worker_executions_metrics: Vec::new(),
            compact_pending: false,
            idle: Default::default(),
            next_check_at: None,
            usage_rows: Vec::new(),
        };
        let row = rum_compact_stage(&store, &buffer, "r1", &mut outcome, &compaction::RUM_TABLES)
            .unwrap();
        let sent = rt.dispatched.borrow();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["tables"], json!(compaction::RUM_TABLES));
        assert_eq!(sent[0]["turn"], "r1");
        assert_eq!(sent[0]["pass"], 1);
        assert_eq!(outcome.worker_executions_metrics.len(), 1);
        assert!(!outcome.idle.rum_compact);
        assert_eq!(row.files, 2);
        assert_eq!(row.listed, 5);
        assert_eq!(row.rows, 30);
        assert_eq!(row.bytes, 350);
        assert!(!row.more_pending);
        assert!(!row.backlog);
        let details = row.details.unwrap();
        assert_eq!(details["passes"], 1);
        assert_eq!(details["worker_vcpu_ms"], 95);
        assert_eq!(details["worker_kv_ops"], 5);
        assert_eq!(details["worker_kv_class_a"], 2);
        assert_eq!(details["worker_kv_class_b"], 3);
        let _ = telemetry::flush_request_buffer(&rt, &buffer);
        let run_ids: Vec<String> = rt
            .base
            .kv
            .borrow()
            .iter()
            .filter(|(k, _)| k.starts_with("logq_"))
            .flat_map(|(_, entry)| {
                entry["ndjson"]
                    .as_str()
                    .unwrap_or("")
                    .lines()
                    .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                    .filter_map(|v| {
                        (v["status"] == "compacted")
                            .then(|| v["run_id"].as_str().map(str::to_owned))
                            .flatten()
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        assert!(run_ids.contains(&"r1:client_errors".to_owned()));
        assert!(run_ids.contains(&"r1:client_vitals".to_owned()));
    }

    #[test]
    fn rum_compact_stage_rotates_remaining_tables_and_isolates_errors() {
        let rt = MultiRumRt {
            base: TestRt::default(),
            dispatched: RefCell::new(Vec::new()),
            replies: RefCell::new(std::collections::VecDeque::from([
                json!({
                    "status": "ok",
                    "vcpu_ms": 300,
                    "reports": [
                        {
                            "table": "client_errors",
                            "status": "ok",
                            "report": {
                                "compacts": 0, "sources": 2, "rows": 0, "bytes_written": 0,
                                "deleted": 0, "failed": 0, "more_pending": true,
                                "stopped": "vcpu_limit", "errors": []
                            }
                        }
                    ],
                    "remaining_tables": ["client_vitals"],
                    "more_pending": true,
                    "stopped": "vcpu_limit"
                }),
                json!({
                    "status": "ok",
                    "vcpu_ms": 80,
                    "reports": [
                        {
                            "table": "client_vitals",
                            "status": "error",
                            "error": "vitals_boom"
                        },
                        {
                            "table": "client_errors",
                            "status": "ok",
                            "report": {
                                "compacts": 1, "sources": 2, "rows": 12, "bytes_written": 150,
                                "deleted": 0, "failed": 0, "more_pending": false, "errors": []
                            }
                        }
                    ],
                    "more_pending": false
                }),
            ])),
        };
        let service = rum_service();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let buffer = LogBuffer::new("svc1", "r1");
        let mut outcome = CompactOutcome {
            rows: Vec::new(),
            worker_executions_metrics: Vec::new(),
            compact_pending: false,
            idle: Default::default(),
            next_check_at: None,
            usage_rows: Vec::new(),
        };
        let row = rum_compact_stage(&store, &buffer, "r1", &mut outcome, &compaction::RUM_TABLES)
            .unwrap();
        let sent = rt.dispatched.borrow();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[1]["tables"], json!(["client_vitals", "client_errors"]));
        assert_eq!(row.files, 1);
        assert_eq!(row.error.as_deref(), Some("vitals_boom"));
        assert!(!row.more_pending);
        assert!(!outcome.idle.rum_compact);
        assert_eq!(row.details.unwrap()["passes"], 2);
    }

    #[test]
    fn rum_compact_stage_chains_single_pending_table_and_preserves_state_lag() {
        let rt = MultiRumRt {
            base: TestRt::default(),
            dispatched: RefCell::new(Vec::new()),
            replies: RefCell::new(std::collections::VecDeque::from([
                json!({
                    "status": "ok",
                    "reports": [
                        {
                            "table": "client_errors",
                            "status": "ok",
                            "report": {
                                "compacts": 0, "sources": 0, "rows": 0, "bytes_written": 0,
                                "deleted": 0, "failed": 0, "more_pending": true,
                                "stopped": "state_lag", "errors": []
                            }
                        },
                        {
                            "table": "client_vitals",
                            "status": "ok",
                            "report": {
                                "compacts": 0, "sources": 2, "rows": 0, "bytes_written": 0,
                                "deleted": 0, "failed": 0, "more_pending": true,
                                "stopped": "vcpu_limit", "errors": []
                            }
                        }
                    ],
                    "more_pending": true
                }),
                json!({
                    "status": "ok",
                    "report": {
                        "compacts": 1, "sources": 2, "rows": 8, "bytes_written": 90,
                        "deleted": 0, "failed": 0, "more_pending": false, "errors": []
                    }
                }),
            ])),
        };
        let service = rum_service();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let buffer = LogBuffer::new("svc1", "r1");
        let mut outcome = CompactOutcome {
            rows: Vec::new(),
            worker_executions_metrics: Vec::new(),
            compact_pending: false,
            idle: Default::default(),
            next_check_at: None,
            usage_rows: Vec::new(),
        };
        let row = rum_compact_stage(&store, &buffer, "r1", &mut outcome, &compaction::RUM_TABLES)
            .unwrap();
        let sent = rt.dispatched.borrow();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[1]["table"], "client_vitals");
        assert!(sent[1].get("tables").is_none());
        assert_eq!(sent[1]["turn"], "r1:client_vitals");
        assert_eq!(sent[1]["pass"], 2);
        assert_eq!(row.files, 1);
        assert!(row.more_pending);
        assert!(!row.backlog);
        assert!(!outcome.idle.rum_compact);
    }

    #[test]
    fn rum_compact_stage_stops_when_worker_admits_zero_tables() {
        let rt = MultiRumRt {
            base: TestRt::default(),
            dispatched: RefCell::new(Vec::new()),
            replies: RefCell::new(std::collections::VecDeque::from([json!({
                "status": "ok",
                "reports": [],
                "remaining_tables": compaction::RUM_TABLES,
                "more_pending": true,
                "stopped": "heap_limit"
            })])),
        };
        let service = rum_service();
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let buffer = LogBuffer::new("svc1", "r1");
        let mut outcome = CompactOutcome {
            rows: Vec::new(),
            worker_executions_metrics: Vec::new(),
            compact_pending: false,
            idle: Default::default(),
            next_check_at: None,
            usage_rows: Vec::new(),
        };
        let row = rum_compact_stage(&store, &buffer, "r1", &mut outcome, &compaction::RUM_TABLES)
            .unwrap();
        assert_eq!(rt.dispatched.borrow().len(), 1);
        assert!(row.more_pending);
        assert!(row.backlog);
        assert_eq!(row.outcome, "partial");
        assert!(!outcome.idle.rum_compact);
    }

    #[test]
    fn logged_traffic_reads_v2_catalog_statistics_and_falls_back_otherwise() {
        use std::cell::Cell;
        struct CatalogTrafficRt {
            base: TestRt,
            today: u64,
            wm_gets: Cell<u32>,
            fos_lists: Cell<u32>,
            cache_lookups: Cell<u32>,
        }
        impl crate::setup::SetupStores for CatalogTrafficRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.base.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.base.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for CatalogTrafficRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                Ok(Some(format!("test-{name}")))
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                self.today + 3_600
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                if k == crate::ingest::WATERMARK_KEY {
                    self.wm_gets.set(self.wm_gets.get() + 1);
                }
                self.base.admin_get(k)
            }
            fn logged_traffic(&self, _: &str, _: u64, to: u64) -> Result<Value, String> {
                Ok(json!({
                    "days": [
                        {"day": to - 2 * 86_400, "requests": 100, "edge_requests": 100},
                        {"day": to - 86_400, "requests": 200, "edge_requests": 200},
                        {"day": to, "requests": 300, "edge_requests": 300}
                    ]
                }))
            }
            fn admin_fos(
                &self,
                _: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                self.fos_lists.set(self.fos_lists.get() + 1);
                Ok(crate::admin::FosResponse {
                    status: 200,
                    body: b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                        .to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                })
            }
            fn core_cache_lookup(
                &self,
                _: &str,
            ) -> Result<Option<crate::shell::CoreCacheEntry>, crate::shell::CoreCacheError>
            {
                self.cache_lookups.set(self.cache_lookups.get() + 1);
                Ok(None)
            }
        }
        let today = 1_700_006_400u64 / 86_400 * 86_400;
        let rt = CatalogTrafficRt {
            base: TestRt::default(),
            today,
            wm_gets: Cell::new(0),
            fos_lists: Cell::new(0),
            cache_lookups: Cell::new(0),
        };
        rt.base.kv.borrow_mut().insert(
            "admin:install".into(),
            json!({"service_id": "svc1", "job_id": null, "fence": 0}),
        );
        let base_svc = json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 100, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket-a", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null, "rum": {"enabled": false}
        });
        rt.base
            .kv
            .borrow_mut()
            .insert("svc:svc1".into(), base_svc.clone());
        let closed_day = today - 2 * 86_400;
        rt.base.kv.borrow_mut().insert(
            crate::ingest::WATERMARK_KEY.into(),
            json!({
                "catalog": {
                    "version": crate::ingest::catalog::VERSION,
                    "generation": 5,
                    "recent": [{"cursor": "svc1:5", "generation": 5}],
                    "statistics": {
                        closed_day.to_string(): {"rows": 1234},
                        today.to_string(): {"rows": 56}
                    }
                }
            }),
        );

        let res = logged_traffic(&rt);
        assert_eq!(res.response.status, 200);
        let body: Value = serde_json::from_slice(&res.response.body).unwrap();
        assert_eq!(body["days"][0]["ingested_rows"], 1234);
        assert_eq!(body["days"][1]["ingested_rows"], 0);
        assert_eq!(body["days"][2]["ingested_rows"], 56);
        assert_eq!(rt.wm_gets.get(), 1);
        assert_eq!(rt.fos_lists.get(), 0);
        assert_eq!(rt.cache_lookups.get(), 0);

        // Legacy v1 catalog falls back to FOS LIST.
        rt.wm_gets.set(0);
        rt.base.kv.borrow_mut().insert(
            crate::ingest::WATERMARK_KEY.into(),
            json!({
                "catalog": {
                    "version": 1,
                    "generation": 1,
                    "recent": [{"cursor": "svc1:1", "generation": 1}]
                }
            }),
        );
        let legacy = logged_traffic(&rt);
        assert_eq!(legacy.response.status, 200);
        assert_eq!(rt.wm_gets.get(), 1);
        assert_eq!(rt.fos_lists.get(), 3);

        // Active data_reset bypasses catalog statistics and falls back to FOS LIST.
        rt.wm_gets.set(0);
        rt.fos_lists.set(0);
        rt.base.kv.borrow_mut().insert(
            crate::ingest::WATERMARK_KEY.into(),
            json!({
                "catalog": {
                    "version": crate::ingest::catalog::VERSION,
                    "generation": 5,
                    "recent": [{"cursor": "svc1:5", "generation": 5}],
                    "statistics": { today.to_string(): {"rows": 56} }
                }
            }),
        );
        let mut reset_svc = base_svc;
        reset_svc["data_reset"] = json!({"reset_at": today, "started_at": today, "job_id": "j1", "phase": "fencing", "actor": "a"});
        rt.base.kv.borrow_mut().insert("svc:svc1".into(), reset_svc);
        let post_reset = logged_traffic(&rt);
        assert_eq!(post_reset.response.status, 200);
        assert_eq!(rt.wm_gets.get(), 0);
        assert_eq!(rt.fos_lists.get(), 3);
    }

    #[test]
    fn compute_billing_splits_cache_ttl_by_partial_and_bucket_state() {
        struct BillingRt {
            base: TestRt,
            now_s: std::cell::Cell<u64>,
            reply: RefCell<Result<Value, String>>,
            calls: std::cell::Cell<u32>,
            cache: RefCell<BTreeMap<String, crate::shell::CoreCacheEntry>>,
            ttls: RefCell<BTreeMap<String, std::time::Duration>>,
        }
        impl BillingRt {
            fn new(now_s: u64, reply: Result<Value, String>) -> Self {
                Self {
                    base: TestRt::default(),
                    now_s: std::cell::Cell::new(now_s),
                    reply: RefCell::new(reply),
                    calls: std::cell::Cell::new(0),
                    cache: RefCell::new(BTreeMap::new()),
                    ttls: RefCell::new(BTreeMap::new()),
                }
            }
        }
        impl crate::setup::SetupStores for BillingRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.base.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.base.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for BillingRt {
            fn config(&self, key: &str) -> Result<Option<String>, String> {
                self.base.config(key)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                self.now_s.get()
            }
            fn checks(&self, front_rl: bool) -> Result<Value, String> {
                self.base.checks(front_rl)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                Some("svc-bill".into())
            }
            fn compute_service_version(&self) -> Option<String> {
                Some("1".into())
            }
            fn compute_billing(&self, _from: u64, _to: u64) -> Result<Value, String> {
                self.calls.set(self.calls.get() + 1);
                self.reply.borrow().clone()
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<crate::shell::CoreCacheEntry>, crate::shell::CoreCacheError>
            {
                Ok(self.cache.borrow().get(key).cloned())
            }
            fn core_cache_replace(
                &self,
                key: &str,
                _surrogate_keys: &[&str],
                ttl: std::time::Duration,
                update: &dyn Fn(
                    Option<crate::shell::CoreCacheEntry>,
                ) -> crate::shell::CoreCacheEntry,
            ) -> Result<(), crate::shell::CoreCacheError> {
                self.ttls.borrow_mut().insert(key.to_owned(), ttl);
                let prev = self.cache.borrow().get(key).cloned();
                self.cache.borrow_mut().insert(key.to_owned(), update(prev));
                Ok(())
            }
        }

        let now = 1_700_000_000u64;
        let current_hour = now - (now % 3_600);
        let current_day = now - (now % 86_400);
        let range = |from_s: u64, to_s: u64| format!("from={}000&to={}000", from_s, to_s);
        let live_query = range(now, now + 3_600);
        let just_closed_hour = range(current_hour - 3_600, current_hour);
        let closed_hour = range(current_hour - 2 * 3_600, current_hour - 3_600);
        let open_day = range(current_day - 45 * 86_400, current_day + 3_600);
        let just_closed_day = range(current_day - 45 * 86_400, current_day);
        let closed_day = range(current_day - 45 * 86_400, current_day - 86_400);

        let full_ok = json!({"available": true, "services": []});
        let partial_ok = json!({"available": true, "scorer_unavailable": true, "services": []});
        let role_partial_ok = json!({
            "available": true,
            "services": [],
            "roles": {"worker": {"available": false, "reason": "platform_metrics_status_502"}}
        });
        let unconfigured_front_ok = json!({
            "available": true,
            "services": [],
            "roles": {"front": {"available": false, "reason": "not_configured"}}
        });

        let assert_cached_ttl = |rt: &BillingRt, q: &str, expected_ttl: std::time::Duration| {
            let expected_hdr = format!("max-age={}", expected_ttl.as_secs());
            let first = compute_billing(rt, q);
            assert_eq!(first.response.status, 200);
            assert_eq!(
                first
                    .response
                    .headers
                    .get("surrogate-control")
                    .map(String::as_str),
                Some(expected_hdr.as_str()),
                "first response for {q}"
            );
            assert_eq!(
                first
                    .response
                    .headers
                    .get("surrogate-key")
                    .map(String::as_str),
                Some("fla-compute-billing")
            );
            let second = compute_billing(rt, q);
            assert_eq!(second.response.status, 200);
            assert_eq!(
                second
                    .response
                    .headers
                    .get("surrogate-control")
                    .map(String::as_str),
                Some(expected_hdr.as_str()),
                "cached response for {q}"
            );
            assert_eq!(rt.calls.get(), 1);
            assert_eq!(
                rt.ttls.borrow().values().copied().collect::<Vec<_>>(),
                vec![expected_ttl],
                "stored ttl for {q}"
            );
        };

        assert_cached_ttl(
            &BillingRt::new(now, Ok(partial_ok.clone())),
            &live_query,
            COMPUTE_BILLING_PARTIAL_CACHE_TTL,
        );
        assert_cached_ttl(
            &BillingRt::new(now, Ok(full_ok.clone())),
            &live_query,
            COMPUTE_BILLING_PARTIAL_CACHE_TTL,
        );
        assert_cached_ttl(
            &BillingRt::new(now, Ok(full_ok.clone())),
            &just_closed_hour,
            COMPUTE_BILLING_CACHE_TTL,
        );
        assert_cached_ttl(
            &BillingRt::new(now, Ok(partial_ok.clone())),
            &just_closed_hour,
            COMPUTE_BILLING_PARTIAL_CACHE_TTL,
        );
        assert_cached_ttl(
            &BillingRt::new(now, Ok(full_ok.clone())),
            &closed_hour,
            COMPUTE_BILLING_CLOSED_CACHE_TTL,
        );
        assert_cached_ttl(
            &BillingRt::new(now, Ok(partial_ok)),
            &closed_hour,
            COMPUTE_BILLING_PARTIAL_CACHE_TTL,
        );
        assert_cached_ttl(
            &BillingRt::new(now, Ok(role_partial_ok)),
            &closed_hour,
            COMPUTE_BILLING_PARTIAL_CACHE_TTL,
        );
        assert_cached_ttl(
            &BillingRt::new(now, Ok(unconfigured_front_ok)),
            &closed_hour,
            COMPUTE_BILLING_CLOSED_CACHE_TTL,
        );
        assert_cached_ttl(
            &BillingRt::new(now, Ok(full_ok.clone())),
            &open_day,
            COMPUTE_BILLING_PARTIAL_CACHE_TTL,
        );
        assert_cached_ttl(
            &BillingRt::new(now, Ok(full_ok.clone())),
            &just_closed_day,
            COMPUTE_BILLING_CACHE_TTL,
        );
        assert_cached_ttl(
            &BillingRt::new(now, Ok(full_ok.clone())),
            &closed_day,
            COMPUTE_BILLING_CLOSED_CACHE_TTL,
        );

        let pre_close_rt = BillingRt::new(current_hour - 10, Ok(full_ok.clone()));
        assert_eq!(
            compute_billing(&pre_close_rt, &just_closed_hour)
                .response
                .headers
                .get("surrogate-control")
                .map(String::as_str),
            Some("max-age=30")
        );
        pre_close_rt.now_s.set(current_hour + 5);
        assert_eq!(
            compute_billing(&pre_close_rt, &just_closed_hour)
                .response
                .headers
                .get("surrogate-control")
                .map(String::as_str),
            Some("max-age=30")
        );
        assert_eq!(pre_close_rt.calls.get(), 1);

        let legacy_rt = BillingRt::new(now, Ok(full_ok));
        let legacy_key = format!(
            "billing-v1:svc-bill:hourly:{}:{}",
            (current_hour - 2 * 3_600) / 60,
            (current_hour - 3_600) / 60
        );
        legacy_rt.cache.borrow_mut().insert(
            legacy_key,
            (
                serde_json::to_vec(&json!({"available": true, "services": []})).unwrap(),
                Vec::new(),
            ),
        );
        assert_eq!(
            compute_billing(&legacy_rt, &closed_hour)
                .response
                .headers
                .get("surrogate-control")
                .map(String::as_str),
            Some("max-age=120")
        );
        assert_eq!(legacy_rt.calls.get(), 0);

        let err_rt = BillingRt::new(now, Err("upstream_down".into()));
        let err_resp = compute_billing(&err_rt, &closed_hour);
        assert_eq!(err_resp.response.status, 200);
        assert_eq!(
            err_resp
                .response
                .headers
                .get("cache-control")
                .map(String::as_str),
            Some("private, no-store")
        );
        assert!(!err_resp.response.headers.contains_key("surrogate-control"));
        assert!(!err_resp.response.headers.contains_key("surrogate-key"));
        let err_body: Value = serde_json::from_slice(&err_resp.response.body).unwrap();
        assert_eq!(err_body["status"], "unavailable");
        assert_eq!(err_body["available"], false);
        assert_eq!(err_body["reason"], "upstream_down");
        assert_eq!(err_body["by"], "hour");
        assert_eq!(err_body["services"], json!([]));
        assert_eq!(err_body["roles"], json!({}));
        assert!(err_rt.cache.borrow().is_empty());

        let empty_rt = BillingRt::new(now, Err("platform_metrics_empty".into()));
        let empty_resp = compute_billing(&empty_rt, &closed_hour);
        assert_eq!(empty_resp.response.status, 200);
        assert_eq!(
            empty_resp
                .response
                .headers
                .get("surrogate-control")
                .map(String::as_str),
            Some("max-age=30")
        );
        let empty_body: Value = serde_json::from_slice(&empty_resp.response.body).unwrap();
        assert_eq!(empty_body["status"], "ok");
        assert_eq!(empty_body["available"], true);
        assert_eq!(empty_body["empty"], true);
        assert_eq!(empty_body["reason"], "platform_metrics_empty");
        assert_eq!(empty_body["by"], "hour");
        assert_eq!(empty_body["services"], json!([]));
        assert_eq!(empty_body["roles"], json!({}));

        let daily_err = compute_billing(&err_rt, &closed_day);
        assert_eq!(daily_err.response.status, 200);
        let daily_body: Value = serde_json::from_slice(&daily_err.response.body).unwrap();
        assert_eq!(daily_body["status"], "unavailable");
        assert_eq!(daily_body["by"], "day");

        let too_long_query = range(now, now + 367 * 86_400);
        assert_eq!(
            compute_billing(&legacy_rt, &too_long_query).response.status,
            400
        );
    }

    #[test]
    fn compute_billing_attaches_live_static_fos_usage_without_caching_or_leaking_secrets() {
        struct StaticBillingRt {
            base: TestRt,
            cache: RefCell<BTreeMap<String, crate::shell::CoreCacheEntry>>,
            config_val: RefCell<Result<Option<String>, String>>,
            calls: std::cell::Cell<u32>,
        }
        impl crate::setup::SetupStores for StaticBillingRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.base.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.base.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for StaticBillingRt {
            fn config(&self, key: &str) -> Result<Option<String>, String> {
                if key == telemetry::usage::STATIC_FOS_USAGE_KEY {
                    return self.config_val.borrow().clone();
                }
                self.base.config(key)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                1_700_000_000
            }
            fn checks(&self, front_rl: bool) -> Result<Value, String> {
                self.base.checks(front_rl)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                Some("svc-bill".into())
            }
            fn compute_service_version(&self) -> Option<String> {
                Some("1".into())
            }
            fn compute_billing(&self, _from: u64, _to: u64) -> Result<Value, String> {
                self.calls.set(self.calls.get() + 1);
                Ok(json!({"status": "ok", "available": true, "services": []}))
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<crate::shell::CoreCacheEntry>, crate::shell::CoreCacheError>
            {
                Ok(self.cache.borrow().get(key).cloned())
            }
            fn core_cache_replace(
                &self,
                key: &str,
                _surrogate_keys: &[&str],
                _ttl: std::time::Duration,
                update: &dyn Fn(
                    Option<crate::shell::CoreCacheEntry>,
                ) -> crate::shell::CoreCacheEntry,
            ) -> Result<(), crate::shell::CoreCacheError> {
                let prev = self.cache.borrow().get(key).cloned();
                self.cache.borrow_mut().insert(key.to_owned(), update(prev));
                Ok(())
            }
        }

        let current_hour = 1_700_000_000u64 - (1_700_000_000u64 % 3_600);
        let query = format!(
            "from={}000&to={}000",
            current_hour - 2 * 3_600,
            current_hour - 3_600
        );
        let sample = |active: u64| {
            json!({
                "schema_version": 1,
                "updated_at": "2027-01-01T12:00:00Z",
                "active_bytes": active,
                "immutable_bytes": active,
                "hashed_bytes": 0,
                "object_count": 654,
                "retired_30d_bytes": 0,
                "billed_floor_bytes": active,
                "last_deploy_class_a_ops": 655,
                "cumulative_class_a_ops": 655,
                "last_deploy_put_ops": 654,
                "last_deploy_head_ops": 0,
                "last_deploy_list_ops": 1,
                "last_deploy_delete_ops": 0,
                "min_billed_days": 30
            })
            .to_string()
        };

        let rt = StaticBillingRt {
            base: TestRt::default(),
            cache: RefCell::new(BTreeMap::new()),
            config_val: RefCell::new(Ok(None)),
            calls: std::cell::Cell::new(0),
        };
        let body: Value =
            serde_json::from_slice(&compute_billing(&rt, &query).response.body).unwrap();
        assert_eq!(body["static_fos_usage"], Value::Null);

        *rt.config_val.borrow_mut() = Ok(Some(sample(80_770_249)));
        let hit: Value =
            serde_json::from_slice(&compute_billing(&rt, &query).response.body).unwrap();
        assert_eq!(rt.calls.get(), 1);
        assert_eq!(hit["static_fos_usage"]["active_bytes"], 80_770_249);
        let cached = rt.cache.borrow().values().next().unwrap().0.clone();
        let cached_json: Value = serde_json::from_slice(&cached).unwrap();
        assert!(cached_json.get("static_fos_usage").is_none());

        *rt.config_val.borrow_mut() = Ok(Some(sample(90_000_000)));
        let updated: Value =
            serde_json::from_slice(&compute_billing(&rt, &query).response.body).unwrap();
        assert_eq!(rt.calls.get(), 1);
        assert_eq!(updated["static_fos_usage"]["active_bytes"], 90_000_000);

        *rt.config_val.borrow_mut() = Ok(Some(
            json!({"schema_version": 1, "secret_token": "SENTINEL_SECRET"}).to_string(),
        ));
        let bad_resp = compute_billing(&rt, &query).response;
        let bad_text = String::from_utf8(bad_resp.body).unwrap();
        assert!(!bad_text.contains("SENTINEL_SECRET"));
        let bad_json: Value = serde_json::from_str(&bad_text).unwrap();
        assert_eq!(bad_json["static_fos_usage"], Value::Null);

        *rt.config_val.borrow_mut() = Err("config_lookup_failed".into());
        let err_json: Value =
            serde_json::from_slice(&compute_billing(&rt, &query).response.body).unwrap();
        assert_eq!(err_json["static_fos_usage"], Value::Null);
    }

    #[test]
    fn service_stats_and_logged_traffic_emit_surrogate_headers_and_no_store_on_error() {
        struct UsageRt {
            base: TestRt,
            now_s: u64,
            stats_reply: RefCell<Result<Value, String>>,
            traffic_reply: RefCell<Result<Value, String>>,
        }
        impl crate::setup::SetupStores for UsageRt {
            fn config_present(&self, name: &str) -> Result<bool, String> {
                self.base.config_present(name)
            }
            fn secret_present(&self, name: &str) -> Result<bool, String> {
                self.base.secret_present(name)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for UsageRt {
            fn config(&self, key: &str) -> Result<Option<String>, String> {
                self.base.config(key)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                self.now_s
            }
            fn checks(&self, front_rl: bool) -> Result<Value, String> {
                self.base.checks(front_rl)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                Some("svc-usage".into())
            }
            fn compute_service_version(&self) -> Option<String> {
                Some("1".into())
            }
            fn admin_get(&self, key: &str) -> Result<Option<crate::admin::Record>, String> {
                self.base.admin_get(key)
            }
            fn service_stats(
                &self,
                _service_id: &str,
                _from: u64,
                _to: u64,
                _fields: &[&str],
            ) -> Result<Value, String> {
                self.stats_reply.borrow().clone()
            }
            fn logged_traffic(
                &self,
                _service_id: &str,
                _from: u64,
                _to: u64,
            ) -> Result<Value, String> {
                self.traffic_reply.borrow().clone()
            }
        }

        let now_s = 1_700_006_400 + 1_200; // 20m into exact UTC hour 1_700_006_400
        let rt = UsageRt {
            base: TestRt::default(),
            now_s,
            stats_reply: RefCell::new(Ok(json!([]))),
            traffic_reply: RefCell::new(Ok(json!({"days": []}))),
        };
        rt.base.kv.borrow_mut().insert(
            "admin:install".into(),
            json!({"service_id": "svc1", "job_id": null, "fence": 0}),
        );
        rt.base.kv.borrow_mut().insert(
            "svc:svc1".into(),
            json!({
                "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
                "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
                "log_period": 60, "sample_rate": 100, "edge_only": false, "custom_condition": "",
                "fos_bucket": "bucket-a", "fos_prefix": "", "fos_region": "us-east-1",
                "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
                "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
                "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
                "last_reconcile": null, "pending_job_id": null, "rum": {"enabled": false}
            }),
        );

        let closed = service_stats(&rt, "from=1700002800000&to=1700006400000");
        assert_eq!(closed.response.status, 200);
        assert_eq!(
            closed
                .response
                .headers
                .get("surrogate-control")
                .map(String::as_str),
            Some("max-age=300")
        );
        assert_eq!(
            closed
                .response
                .headers
                .get("surrogate-key")
                .map(String::as_str),
            Some("fla-traffic-rows-svc1")
        );

        let open = service_stats(&rt, "from=1700006400000&to=1700010000000");
        assert_eq!(open.response.status, 200);
        assert_eq!(
            open.response
                .headers
                .get("surrogate-control")
                .map(String::as_str),
            Some("max-age=60")
        );

        *rt.stats_reply.borrow_mut() = Err("stats_down".into());
        let stats_err = service_stats(&rt, "from=1700002800000&to=1700006400000");
        assert_eq!(stats_err.response.status, 200);
        assert_eq!(
            stats_err
                .response
                .headers
                .get("cache-control")
                .map(String::as_str),
            Some("private, no-store")
        );
        assert!(!stats_err.response.headers.contains_key("surrogate-control"));

        let traffic_ok = logged_traffic(&rt);
        assert_eq!(traffic_ok.response.status, 200);
        assert_eq!(
            traffic_ok
                .response
                .headers
                .get("cache-control")
                .map(String::as_str),
            Some("private, max-age=60")
        );
        assert_eq!(
            traffic_ok
                .response
                .headers
                .get("surrogate-control")
                .map(String::as_str),
            Some("max-age=60, stale-while-revalidate=60")
        );
        assert_eq!(
            traffic_ok
                .response
                .headers
                .get("surrogate-key")
                .map(String::as_str),
            Some("fla-traffic-rows-svc1")
        );

        *rt.traffic_reply.borrow_mut() = Err("traffic_down".into());
        let traffic_err = logged_traffic(&rt);
        assert_eq!(traffic_err.response.status, 200);
        assert_eq!(
            traffic_err
                .response
                .headers
                .get("cache-control")
                .map(String::as_str),
            Some("private, no-store")
        );
        assert!(!traffic_err
            .response
            .headers
            .contains_key("surrogate-control"));
    }

    #[test]
    fn subworker_usage_rows_are_forwarded_off_and_on_log_shield() {
        struct ForwardRt {
            base: TestRt,
            on_shield: bool,
            cache_replaces: std::cell::Cell<u32>,
            replies: RefCell<std::collections::VecDeque<Value>>,
        }
        impl crate::setup::SetupStores for ForwardRt {
            fn config_present(&self, _: &str) -> Result<bool, String> {
                self.base.config_present("")
            }
            fn secret_present(&self, _: &str) -> Result<bool, String> {
                self.base.secret_present("")
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for ForwardRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                self.base.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                self.base.admin_get(k)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.base.admin_cas(k, g, v)
            }
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                self.base.admin_fos(request)
            }
            fn admin_remaining_calls(&self) -> u32 {
                32
            }
            fn on_log_shield(&self) -> bool {
                self.on_shield
            }
            fn core_cache_replace(
                &self,
                _key: &str,
                _surrogate_keys: &[&str],
                _ttl: Duration,
                _update: &dyn Fn(
                    Option<crate::shell::CoreCacheEntry>,
                ) -> crate::shell::CoreCacheEntry,
            ) -> Result<(), crate::shell::CoreCacheError> {
                self.cache_replaces.set(self.cache_replaces.get() + 1);
                Ok(())
            }
            fn worker_dispatch(
                &self,
                _: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                vec![Ok(self.replies.borrow_mut().pop_front().unwrap())]
            }
        }

        let service: Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": true}
        }))
        .unwrap();
        let billing_row = json!({ "caller": "cron:log_compact", "op": "GET", "op_count": 3 });
        let req_compact_row =
            json!({ "caller": "worker:request_compact", "op": "PUT", "op_count": 1 });
        let rum_compact_row =
            json!({ "caller": "worker:rum_compact", "op": "DELETE", "op_count": 2 });
        let settings = OperationalLogSettings::default();

        for on_shield in [false, true] {
            let rt = ForwardRt {
                base: TestRt::default(),
                on_shield,
                cache_replaces: std::cell::Cell::new(0),
                replies: RefCell::new(std::collections::VecDeque::from([
                    json!({
                        "status": "ok",
                        "vcpu_ms": 20,
                        "usage": [billing_row.clone(), "non_object"],
                        "report": {
                            "parts": 1, "sources": 1, "bytes": 100, "deleted": 0,
                            "more_pending": false, "conflict": false, "errors": []
                        }
                    }),
                    json!({
                        "status": "ok",
                        "vcpu_ms": 30,
                        "usage": [req_compact_row.clone()],
                        "report": {
                            "compacts": 1, "sources": 2, "rows": 10, "bytes_written": 500,
                            "deleted": 0, "failed": 0, "more_pending": false, "errors": []
                        }
                    }),
                    json!({
                        "status": "ok",
                        "vcpu_ms": 25,
                        "usage": [rum_compact_row.clone()],
                        "report": {
                            "compacts": 1, "sources": 2, "rows": 8, "bytes_written": 250,
                            "deleted": 0, "failed": 0, "more_pending": false, "errors": []
                        }
                    }),
                ])),
            };
            let now = rt.now() as i64;
            let closed_last = (now - 2 * 3600).div_euclid(86_400) - 1;
            rt.base.kv.borrow_mut().insert(
                "logs:billing_state".into(),
                json!({
                    "days": {
                        closed_last.to_string(): { "complete": false, "next": 1, "checked": now }
                    }
                }),
            );
            let store = Store {
                runtime: &rt,
                service: &service,
                access_key: "ak".into(),
                secret_key: "sk".into(),
                started: Instant::now(),
                vcpu_start: 0,
            };
            let buffer = LogBuffer::new("svc1", "turn1");
            let mut metrics = Vec::new();
            let mut usage_rows = Vec::new();
            let mut billing_stage_row = StageRow::new("log_compact", rt.now());
            assert!(matches!(
                chain_billing_rollup(
                    &store,
                    &settings,
                    Some(closed_last),
                    &mut metrics,
                    &mut usage_rows,
                    &mut billing_stage_row,
                ),
                BillingChain::Handled
            ));
            let mut req_chain = PassChain::new(&rt, "request_compact");
            req_chain.run(
                &store,
                &buffer,
                &mut metrics,
                &mut usage_rows,
                PassTarget {
                    reserve: Duration::ZERO,
                    limit: 1,
                    table: None,
                    turn: "turn1",
                },
            );
            let mut rum_chain = PassChain::new(&rt, "rum_compact");
            rum_chain.run_rum_tables(
                &store,
                &buffer,
                &mut metrics,
                &mut usage_rows,
                &["client_errors"],
                "turn1",
            );
            let _ = telemetry::flush_request_buffer(&rt, &buffer);
            assert_eq!(rt.cache_replaces.get(), 0);
            let expected = vec![
                billing_row.clone(),
                req_compact_row.clone(),
                rum_compact_row.clone(),
            ];
            assert_eq!(usage_rows, expected);
            let envelope = json!({
                "rows": usage_rows
                    .into_iter()
                    .map(|row| json!({ "kind": LogKind::FosUsage.as_str(), "row": row }))
                    .collect::<Vec<_>>()
            });
            let parsed = crate::admin::stage::reply_rows(&envelope);
            assert_eq!(
                parsed,
                expected
                    .into_iter()
                    .map(|row| (WritableLogKind::FosUsage, row))
                    .collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn compact_stage_chains_fos_billing_without_delete_after_and_skips_when_dev_telemetry_off() {
        use std::cell::RefCell;

        struct FosBillingStageRt {
            base: TestRt,
            dev_telemetry: &'static str,
            dispatched: RefCell<Vec<String>>,
        }
        impl crate::setup::SetupStores for FosBillingStageRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.base.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.base.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for FosBillingStageRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                if k == "dev_telemetry" {
                    return Ok(Some(self.dev_telemetry.into()));
                }
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                self.base.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                self.base.admin_get(k)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.base.admin_cas(k, g, v)
            }
            fn admin_fos(
                &self,
                request: crate::admin::FosRequest<'_>,
            ) -> Result<crate::admin::FosResponse, String> {
                self.base.admin_fos(request)
            }
            fn worker_dispatch(
                &self,
                requests: &[(String, Value)],
                _: Duration,
            ) -> Vec<Result<Value, String>> {
                for (_, body) in requests {
                    if let Some(m) = body["maintenance"].as_str() {
                        self.dispatched.borrow_mut().push(m.to_owned());
                    }
                }
                vec![Ok(json!({
                    "status": "ok",
                    "vcpu_ms": 15,
                    "usage": [],
                    "report": {
                        "parts": 1, "sources": 3, "bytes": 120, "deleted": 0,
                        "more_pending": false, "conflict": false, "errors": []
                    }
                }))]
            }
        }

        let day_label = |day: i64| {
            let t = time::OffsetDateTime::from_unix_timestamp(day * 86_400).unwrap();
            format!("{:04}-{:02}-{:02}", t.year(), u8::from(t.month()), t.day())
        };
        let make_rt = |dev_telemetry: &'static str| {
            let rt = FosBillingStageRt {
                base: TestRt::default(),
                dev_telemetry,
                dispatched: RefCell::new(Vec::new()),
            };
            let now = rt.now() as i64;
            let today = now.div_euclid(86_400);
            let closed_last = (now - 2 * 3600).div_euclid(86_400) - 1;
            let mut done = serde_json::Map::new();
            let mut checked = serde_json::Map::new();
            for kind in LogKind::ALL {
                done.insert(kind.as_str().to_owned(), json!(closed_last));
                for day in (today - 2)..=today {
                    checked.insert(format!("{}:{}", kind.as_str(), day_label(day)), json!(now));
                }
            }
            rt.base.kv.borrow_mut().insert(
                "logs:compact_state".into(),
                json!({"done": done, "checked": checked}),
            );
            rt
        };
        let mut service: Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": false}
        }))
        .unwrap();
        service.delete_after = false;
        let settings = OperationalLogSettings::default();

        // Runs when delete_after == false and dev_telemetry == "1".
        let rt_on = make_rt("1");
        let store_on = Store {
            runtime: &rt_on,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut metrics = Vec::new();
        let mut usage_rows = Vec::new();
        let buffer_on = LogBuffer::new(&service.service_id, "r-on");
        let row = compact_stage(
            &store_on,
            &buffer_on,
            "r-on",
            &settings,
            &mut metrics,
            &mut usage_rows,
        )
        .expect("fos_billing_rollup should run when delete_after is false");
        assert_eq!(*rt_on.dispatched.borrow(), vec!["fos_billing_rollup"]);
        assert_eq!(row.outcome, "done");
        assert_eq!(
            row.details.as_ref().unwrap()["fos_billing_rollup"]["parts"],
            1
        );

        // Skipped when effective_dev_telemetry is false.
        let rt_off = make_rt("0");
        let store_off = Store {
            runtime: &rt_off,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let buffer_off = LogBuffer::new(&service.service_id, "r-off");
        assert!(compact_stage(
            &store_off,
            &buffer_off,
            "r-off",
            &settings,
            &mut metrics,
            &mut usage_rows
        )
        .is_none());
        assert!(rt_off.dispatched.borrow().is_empty());
    }

    #[test]
    fn step_history_purges_fos_billing_tag_for_fos_usage() {
        use std::cell::RefCell;

        struct PurgeRt {
            base: TestRt,
            paths: RefCell<Vec<String>>,
            fail_second: bool,
        }
        impl crate::setup::SetupStores for PurgeRt {
            fn config_present(&self, k: &str) -> Result<bool, String> {
                self.base.config_present(k)
            }
            fn secret_present(&self, k: &str) -> Result<bool, String> {
                self.base.secret_present(k)
            }
            fn state_linked(&self) -> Result<bool, String> {
                self.base.state_linked()
            }
        }
        impl Runtime for PurgeRt {
            fn config(&self, k: &str) -> Result<Option<String>, String> {
                if k == "front_service_id" {
                    return Ok(Some("front-1".into()));
                }
                self.base.config(k)
            }
            fn secret(&self, name: &str) -> Result<Option<String>, String> {
                if name == "tok" {
                    return Ok(Some("tok-value".into()));
                }
                self.base.secret(name)
            }
            fn random(&self) -> Result<[u8; 32], String> {
                self.base.random()
            }
            fn now(&self) -> u64 {
                self.base.now()
            }
            fn checks(&self, live: bool) -> Result<Value, String> {
                self.base.checks(live)
            }
            fn versions(&self) -> Result<Value, String> {
                self.base.versions()
            }
            fn compute_service_id(&self) -> Option<String> {
                self.base.compute_service_id()
            }
            fn compute_service_version(&self) -> Option<String> {
                self.base.compute_service_version()
            }
            fn admin_get(&self, k: &str) -> Result<Option<Record>, String> {
                self.base.admin_get(k)
            }
            fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
                self.base.admin_cas(k, g, v)
            }
            fn admin_api(
                &self,
                request: ApiRequest<'_>,
            ) -> Result<crate::admin::ApiResponse, String> {
                self.paths.borrow_mut().push(request.path.to_owned());
                let idx = self.paths.borrow().len();
                let status = if self.fail_second && idx == 2 {
                    500
                } else {
                    200
                };
                Ok(crate::admin::ApiResponse {
                    status,
                    body: Value::Null,
                    retry_after: None,
                })
            }
        }

        let service: Service = serde_json::from_value(json!({
            "service_id": "svc1", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
            "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
            "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
            "fos_bucket": "bucket", "fos_prefix": "", "fos_region": "us-east-1",
            "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "tok",
            "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
            "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
            "last_reconcile": null, "pending_job_id": null,
            "compaction": {"mode": "size_target", "size_target_mb": 64},
            "rum": {"enabled": false}
        }))
        .unwrap();
        let settings = OperationalLogSettings::default();
        let make_job = |kind: &str| HistoryJob {
            kind: kind.into(),
            older_than_days: None,
            cutoff_ts: 0,
            status: "purging".into(),
            actor: "admin".into(),
            deleted: 0,
            error: None,
            started_at: 0,
            updated_at: 0,
        };

        // fos_usage purges both fos_usage and fos_billing tags.
        let rt = PurgeRt {
            base: TestRt::default(),
            paths: RefCell::new(Vec::new()),
            fail_second: false,
        };
        let store = Store {
            runtime: &rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut job = make_job("fos_usage");
        step_history(&rt, &store, &settings, &mut job, None, 0).unwrap();
        assert_eq!(job.status, "complete");
        assert_eq!(job.error, None);
        assert_eq!(
            *rt.paths.borrow(),
            vec![
                "/service/front-1/purge/fla-fos-ops-fos_usage",
                "/service/front-1/purge/fla-fos-ops-fos_billing",
            ]
        );

        // If the second purge fails, job stays purging with error.
        let rt_fail = PurgeRt {
            base: TestRt::default(),
            paths: RefCell::new(Vec::new()),
            fail_second: true,
        };
        let store_fail = Store {
            runtime: &rt_fail,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut job_fail = make_job("fos_usage");
        step_history(&rt_fail, &store_fail, &settings, &mut job_fail, None, 0).unwrap();
        assert_eq!(job_fail.status, "purging");
        assert_eq!(job_fail.error.as_deref(), Some("purge_status_500"));

        // Other kinds purge only their own tag.
        let rt_other = PurgeRt {
            base: TestRt::default(),
            paths: RefCell::new(Vec::new()),
            fail_second: false,
        };
        let store_other = Store {
            runtime: &rt_other,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut job_other = make_job("ingest_files");
        step_history(&rt_other, &store_other, &settings, &mut job_other, None, 0).unwrap();
        assert_eq!(job_other.status, "complete");
        assert_eq!(
            *rt_other.paths.borrow(),
            vec!["/service/front-1/purge/fla-fos-ops-ingest_files"]
        );
    }
}
