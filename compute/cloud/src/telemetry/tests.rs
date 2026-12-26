use super::*;
use crate::{
    admin::Record,
    setup::SetupStores,
    shell::{CoreCacheEntry, CoreCacheError, KvPage, Runtime},
};
use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, StringArray, TimestampMillisecondArray,
};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Value};
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
};

const NOW_S: u64 = 1_700_000_100;
const NOW_MIN: u64 = NOW_S / 60;

#[derive(Default)]
struct Rt {
    cache: RefCell<BTreeMap<String, (CoreCacheEntry, Vec<String>)>>,
    kv: RefCell<BTreeMap<String, (u64, Value)>>,
    shield: bool,
    fail_replace_containing: RefCell<Option<String>>,
    replaces: RefCell<Vec<String>>,
    counter: Cell<u32>,
    gets: Cell<u32>,
    fail_cursor_read: Cell<bool>,
    cursor_reads: Cell<u32>,
    api_log: api::ApiLog,
    /// Updates that lose their CAS to a concurrent writer appending its own line first.
    races: Cell<u32>,
    /// Models a budget whose remaining count does not move as calls are made (a separate
    /// telemetry allowance): `admin_remaining_calls` reports this, and CASes are counted.
    frozen_remaining: Cell<Option<u32>>,
    cas_calls: Cell<u32>,
    settings_cas_conflict: Cell<bool>,
    no_dev_telemetry: bool,
}

impl Rt {
    fn on_shield() -> Self {
        Self {
            shield: true,
            ..Default::default()
        }
    }
    fn bucket_rows(&self, kind: &str, minute: u64, shard: u32) -> Vec<Value> {
        let key = bucket_key(LogKind::parse(kind).unwrap(), "global", minute, shard);
        self.cache
            .borrow()
            .get(&key)
            .map(|((body, _), _)| {
                String::from_utf8_lossy(body)
                    .lines()
                    .map(|l| serde_json::from_str(l).unwrap())
                    .collect()
            })
            .unwrap_or_default()
    }
    fn meta(&self, kind: &str, minute: u64, shard: u32) -> Value {
        let key = bucket_key(LogKind::parse(kind).unwrap(), "global", minute, shard);
        let cache = self.cache.borrow();
        serde_json::from_slice(&cache.get(&key).unwrap().0 .1).unwrap()
    }
    fn put_bucket(&self, kind: LogKind, sid: &str, minute: u64, shard: u32, rows: &[Value]) {
        let body: String = rows.iter().map(|r| format!("{r}\n")).collect();
        self.cache.borrow_mut().insert(
            bucket_key(kind, sid, minute, shard),
            ((body.into_bytes(), b"{}".to_vec()), vec![]),
        );
    }
    fn put_kv(&self, key: &str, value: Value) {
        self.kv.borrow_mut().insert(key.into(), (1, value));
    }
}

impl SetupStores for Rt {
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

impl Runtime for Rt {
    fn config(&self, name: &str) -> Result<Option<String>, String> {
        Ok((name == "dev_telemetry").then(|| if self.no_dev_telemetry { "0" } else { "1" }.into()))
    }
    fn secret(&self, _: &str) -> Result<Option<String>, String> {
        Ok(None)
    }
    fn random(&self) -> Result<[u8; 32], String> {
        let next = self.counter.get() + 1;
        self.counter.set(next);
        let mut bytes = [0; 32];
        bytes[..4].copy_from_slice(&next.to_be_bytes());
        Ok(bytes)
    }
    fn now(&self) -> u64 {
        NOW_S
    }
    fn checks(&self, _: bool) -> Result<Value, String> {
        unreachable!()
    }
    fn versions(&self) -> Result<Value, String> {
        unreachable!()
    }
    fn compute_service_id(&self) -> Option<String> {
        None
    }
    fn compute_service_version(&self) -> Option<String> {
        None
    }
    fn admin_remaining_calls(&self) -> u32 {
        self.frozen_remaining
            .get()
            .unwrap_or_else(|| 32u32.saturating_sub(self.gets.get()))
    }
    fn kv_ops(&self) -> u32 {
        self.gets.get()
    }
    fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
        self.gets.set(self.gets.get() + 1);
        if key.starts_with("logs:cursor:") {
            self.cursor_reads.set(self.cursor_reads.get() + 1);
            if self.fail_cursor_read.get() {
                return Err("cursor_unavailable".into());
            }
        }
        Ok(self.kv.borrow().get(key).map(|(g, v)| Record {
            generation: g.to_string(),
            value: v.clone(),
        }))
    }
    fn admin_cas(
        &self,
        key: &str,
        generation: Option<&str>,
        value: &Value,
    ) -> Result<bool, String> {
        self.cas_calls.set(self.cas_calls.get() + 1);
        if key == "settings:operational_logs" && self.settings_cas_conflict.replace(false) {
            return Ok(false);
        }
        let mut kv = self.kv.borrow_mut();
        if generation.is_some() && self.races.get() > 0 {
            self.races.set(self.races.get() - 1);
            if let Some((g, v)) = kv.get(key).cloned() {
                let mut v = v;
                let line = format!("{}\n{{\"racer\":{g}}}", v["ndjson"].as_str().unwrap_or(""));
                v["ndjson"] = line.into();
                kv.insert(key.into(), (g + 1, v));
                return Ok(false);
            }
        }
        match (kv.get(key), generation) {
            (None, None) => {
                kv.insert(key.into(), (1, value.clone()));
                Ok(true)
            }
            (Some((g, _)), Some(expected)) if g.to_string() == expected => {
                let next = g + 1;
                kv.insert(key.into(), (next, value.clone()));
                Ok(true)
            }
            _ => Ok(false),
        }
    }
    fn core_cache_replace(
        &self,
        key: &str,
        surrogate_keys: &[&str],
        _ttl: std::time::Duration,
        update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
    ) -> Result<(), CoreCacheError> {
        self.replaces.borrow_mut().push(key.into());
        if let Some(part) = &*self.fail_replace_containing.borrow() {
            if key.contains(part.as_str()) {
                return Err(CoreCacheError::ReplaceFailed);
            }
        }
        let mut cache = self.cache.borrow_mut();
        let existing = cache.get(key).map(|(entry, _)| entry.clone());
        let keys = surrogate_keys.iter().map(|k| k.to_string()).collect();
        cache.insert(key.into(), (update(existing), keys));
        Ok(())
    }
    fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
        Ok(self.cache.borrow().get(key).map(|(entry, _)| entry.clone()))
    }
    fn kv_list(&self, prefix: &str, cursor: Option<&str>, limit: u32) -> Result<KvPage, String> {
        if crate::shell::kv_ops_remaining(self) == 0 {
            return Err("kv_op_budget_exhausted".into());
        }
        self.gets.set(self.gets.get() + 1);
        let kv = self.kv.borrow();
        let mut keys: Vec<String> = kv
            .keys()
            .filter(|k| k.starts_with(prefix) && cursor.is_none_or(|c| k.as_str() > c))
            .take(limit as usize + 1)
            .cloned()
            .collect();
        let more = keys.len() > limit as usize;
        keys.truncate(limit as usize);
        let next_cursor = more.then(|| keys.last().cloned()).flatten();
        Ok(KvPage { keys, next_cursor })
    }
    fn on_log_shield(&self) -> bool {
        self.shield
    }
    fn api_log(&self) -> Option<&api::ApiLog> {
        Some(&self.api_log)
    }
    fn pop(&self) -> Option<String> {
        Some("IAD".into())
    }
}

fn outbox_keys(rt: &Rt) -> Vec<String> {
    rt.kv
        .borrow()
        .keys()
        .filter(|k| k.starts_with("logq_global_"))
        .cloned()
        .collect()
}

#[test]
fn fnv1a_matches_reference_vectors() {
    assert_eq!(fnv1a(""), 0x811c_9dc5);
    assert_eq!(fnv1a("a"), 0xe40c_292c);
    assert_eq!(shard_of("a"), 0xe40c_292c % 4);
}

#[test]
fn write_log_routes_by_tier() {
    let rt = Rt::on_shield();
    let buffer = LogBuffer::new("global", "req-1");
    for kind in [
        WritableLogKind::FosUsage,
        WritableLogKind::ApiTelemetry,
        WritableLogKind::PlatformErrors,
        WritableLogKind::IngestFiles,
        WritableLogKind::CronRuns,
    ] {
        write_log(&rt, &buffer, kind, json!({"message": "m"}));
    }
    let outcome = flush_request_buffer(&rt, &buffer);
    assert_eq!(outcome.dropped, 0);
    let shard = shard_of("req-1");
    for kind in ["fos_usage", "api_telemetry", "platform_errors"] {
        assert_eq!(rt.bucket_rows(kind, NOW_MIN, shard).len(), 1, "{kind}");
    }
    for kind in ["ingest_files", "cron_runs", "cron_ticks"] {
        assert!(rt.bucket_rows(kind, NOW_MIN, shard).is_empty());
    }
    assert_eq!(WritableLogKind::parse("cron_ticks"), None, "retired");
    let keys = outbox_keys(&rt);
    assert_eq!(keys.len(), 1);
    let ndjson = rt.kv.borrow()[&keys[0]].1["ndjson"]
        .as_str()
        .unwrap()
        .to_string();
    let kinds: Vec<String> = ndjson
        .lines()
        .map(|l| {
            serde_json::from_str::<Value>(l).unwrap()["kind"]
                .as_str()
                .unwrap()
                .into()
        })
        .collect();
    assert_eq!(kinds, ["ingest_files", "cron_runs"]);
    assert_eq!(LogKind::from(WritableLogKind::CronRuns), LogKind::CronRuns);
    assert_eq!(LogKind::parse("admin_audit"), Some(LogKind::AdminAudit));
}

#[test]
fn flush_replaces_once_per_touched_kind() {
    let rt = Rt::on_shield();
    let buffer = LogBuffer::new("global", "req-1");
    for _ in 0..3 {
        write_log(&rt, &buffer, WritableLogKind::ApiTelemetry, json!({}));
    }
    for _ in 0..2 {
        write_log(&rt, &buffer, WritableLogKind::FosUsage, json!({}));
    }
    flush_request_buffer(&rt, &buffer);
    assert_eq!(rt.replaces.borrow().len(), 2);
    assert_eq!(
        rt.meta("api_telemetry", NOW_MIN, shard_of("req-1"))["count"],
        3
    );
}

#[test]
fn replace_failure_is_counted_and_queued_as_platform_error() {
    let rt = Rt::on_shield();
    *rt.fail_replace_containing.borrow_mut() = Some("fos_usage".into());
    let buffer = LogBuffer::new("global", "req-1");
    write_log(&rt, &buffer, WritableLogKind::ApiTelemetry, json!({}));
    write_log(&rt, &buffer, WritableLogKind::FosUsage, json!({}));
    let outcome = flush_request_buffer(&rt, &buffer);
    assert_eq!(outcome.dropped, 1);
    assert_eq!(
        outcome.header(),
        Some(("x-fla-log-dropped", "1".to_string()))
    );
    let errors = rt.bucket_rows("platform_errors", NOW_MIN, shard_of("req-1"));
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0]["code"], "core_cache_replace_failed");
    assert_eq!(errors[0]["error_domain"], "core_cache");
}

#[test]
fn capacity_telemetry_missing_or_malformed_metrics_are_not_zero_resource_successes() {
    use super::execution::WorkerExecutionMetrics;
    for reply in [
        json!({"status": "ok"}),
        json!({"status": "error", "calls": -1, "vcpu_ms": "0", "heap_mib": u64::MAX}),
        json!({"status": "ok", "calls": 9, "vcpu_ms": 8, "execution_metrics": {}}),
    ] {
        let sample = serde_json::to_value(WorkerExecutionMetrics::from_reply(
            "request_ingest",
            Some("0"),
            Some(&reply),
        ))
        .unwrap();
        assert_eq!(sample["answered"], true);
        for field in [
            "calls",
            "vcpu_ms",
            "duration_ms",
            "heap_mib",
            "summary_vcpu_ms",
        ] {
            assert!(sample[field].is_null(), "{sample}");
        }
    }
}

#[test]
fn capacity_telemetry_cron_details_survive_outbox_and_live_api_without_truncation() {
    let rt = Rt::on_shield();
    let buffer = LogBuffer::new("global", "req-1");
    let samples: Vec<Value> = (0..138)
        .map(|shard| {
            json!({
                "kind": "request_ingest", "shard": shard.to_string(), "answered": true,
                "status": "ok", "calls": 31, "vcpu_ms": shard + 1,
                "summary_vcpu_ms": shard, "duration_ms": 1000, "heap_mib": null,
            })
        })
        .collect();
    let details = json!({"worker_executions_metrics": samples});
    write_log(
        &rt,
        &buffer,
        WritableLogKind::CronRuns,
        json!({
            "cron_kind": "request_ingest", "details_json": details.to_string(),
        }),
    );
    flush_request_buffer(&rt, &buffer);
    let result = read_live(&rt, "global", LogKind::CronRuns, None, None, None).unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(result.rows[0]["details_json"].as_str().unwrap()).unwrap(),
        details
    );
}

#[test]
fn bounds_drop_and_truncate() {
    let rt = Rt::on_shield();
    let buffer = LogBuffer::new("global", "req-1");
    for _ in 0..257 {
        write_log(&rt, &buffer, WritableLogKind::ApiTelemetry, json!({}));
    }
    write_log(
        &rt,
        &buffer,
        WritableLogKind::FosUsage,
        json!({"sample_key": "k".repeat(10_000)}),
    );
    let outcome = flush_request_buffer(&rt, &buffer);
    assert_eq!(outcome.dropped, 1);
    assert_eq!(
        rt.bucket_rows("api_telemetry", NOW_MIN, shard_of("req-1"))
            .len(),
        256
    );
    let errors = rt.bucket_rows("platform_errors", NOW_MIN, shard_of("req-1"));
    assert_eq!(errors[0]["code"], "log_buffer_full");
    let fos = rt.bucket_rows("fos_usage", NOW_MIN, shard_of("req-1"));
    assert!(serde_json::to_string(&fos[0]).unwrap().len() <= MAX_ROW_BYTES);

    let rt = Rt::on_shield();
    let big = vec![json!({"message": "x".repeat(4000)}); 262];
    rt.put_bucket(
        LogKind::ApiTelemetry,
        "global",
        NOW_MIN,
        shard_of("req-2"),
        &big,
    );
    let before = rt
        .bucket_rows("api_telemetry", NOW_MIN, shard_of("req-2"))
        .len();
    let buffer = LogBuffer::new("global", "req-2");
    write_log(
        &rt,
        &buffer,
        WritableLogKind::ApiTelemetry,
        json!({"message": "y".repeat(3000)}),
    );
    let outcome = flush_request_buffer(&rt, &buffer);
    assert_eq!(outcome.dropped, 1);
    assert_eq!(
        rt.bucket_rows("api_telemetry", NOW_MIN, shard_of("req-2"))
            .len(),
        before
    );
    assert_eq!(
        rt.meta("api_telemetry", NOW_MIN, shard_of("req-2"))["dropped"],
        1
    );
}

#[test]
fn off_shield_drops_best_effort_but_keeps_durable() {
    let rt = Rt::default();
    let buffer = LogBuffer::new("global", "req-1");
    write_log(&rt, &buffer, WritableLogKind::ApiTelemetry, json!({}));
    write_log(&rt, &buffer, WritableLogKind::IngestFiles, json!({}));
    let outcome = flush_request_buffer(&rt, &buffer);
    assert_eq!(outcome.dropped, 1);
    assert!(rt.cache.borrow().is_empty());
    assert_eq!(outbox_keys(&rt).len(), 1);
}

#[test]
fn read_live_lists_only_the_services_batches() {
    let rt = Rt::on_shield();
    for n in 0..1001 {
        rt.put_kv(&outbox_key("another", n, None), json!({}));
    }
    let row = json!({"kind":"cron_runs","timestamp":1_700_000_000_000i64,"event_id":"batch","service_id":"global","severity":"info"});
    rt.put_kv(
        &outbox_key("global", 1, None),
        json!({"ndjson": row.to_string()}),
    );
    for cursor in [None, Some("source-v1")] {
        rt.gets.set(0);
        let page = read_live(&rt, "global", LogKind::CronRuns, None, None, cursor).unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0]["event_id"], "batch");
        assert_eq!(rt.gets.get(), 2);
    }
}

#[test]
fn read_live_takes_since_in_seconds_as_well_as_milliseconds() {
    let rt = Rt::on_shield();
    let rows: String = [("old", 1_700_000_000_000i64), ("new", 1_700_000_900_000)]
        .into_iter()
        .map(|(id, timestamp)| {
            format!(
                "{}\n",
                json!({"kind":"cron_runs","timestamp":timestamp,"event_id":id,"service_id":"global"})
            )
        })
        .collect();
    rt.put_kv(&outbox_key("global", 1, None), json!({"ndjson": rows}));
    for since in [1_700_000_600i64, 1_700_000_600_000] {
        let page = read_live(&rt, "global", LogKind::CronRuns, Some(since), None, None).unwrap();
        let ids = page
            .rows
            .iter()
            .map(|row| row["event_id"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["new"], "since={since}");
    }
}

#[test]
fn read_live_source_pages_cover_old_batches_without_timestamp_pruning() {
    let rt = Rt::on_shield();
    let since = (NOW_S * 1000) as i64;
    for n in 0..100 {
        let key = match n % 3 {
            0 => format!("logq_global_{n:010}"),
            1 => format!("logq_global_{n:010}_1"),
            _ => format!("logq_global_{n:010}_x{n:032x}"),
        };
        let rows: String = [since + 100 - n, since - 1, since + n]
            .into_iter()
            .enumerate()
            .map(|(i, timestamp)| {
                format!(
                    "{}\n",
                    json!({"kind":"cron_runs","timestamp":timestamp,"event_id":format!("{n}-{i}")})
                )
            })
            .collect();
        rt.put_kv(&key, json!({"ndjson":rows}));
    }
    rt.put_kv("logq_other_1", json!({"ndjson":"not our service"}));
    for limit in [3, MAX_PAGE] {
        let mut cursor = Some("source-v1".to_string());
        let mut cursors = BTreeSet::new();
        let mut ids = BTreeSet::new();
        let mut pages = 0;
        while let Some(current) = cursor {
            rt.gets.set(0);
            let page = read_live(
                &rt,
                "global",
                LogKind::CronRuns,
                Some(since),
                Some(limit),
                Some(&current),
            )
            .unwrap();
            assert!(!page.truncated);
            assert!(rt.gets.get() <= crate::shell::KV_OP_BUDGET - LIVE_CALL_RESERVE);
            assert!(page.rows.len() <= limit);
            for row in page.rows {
                assert!(ids.insert(row["event_id"].as_str().unwrap().to_string()));
            }
            cursor = page.next_cursor;
            if let Some(next) = &cursor {
                assert!(cursors.insert(next.clone()), "source cursor repeated");
            }
            pages += 1;
            assert!(pages <= 100);
        }
        assert_eq!(ids.len(), 200);
        assert!(pages > 1);
    }
}

#[test]
fn read_live_source_cursor_fits_a_url_with_a_full_page_of_the_longest_keys_pending() {
    let rt = Rt::on_shield();
    let sid = "abcdefghijklmnopqrstuv";
    let since = (NOW_S * 1000) as i64;
    let sources = LIVE_LIST_PAGE as usize + 10;
    for n in 0..sources {
        let suffix = format!(
            "xinventory_{}",
            compute_common::crypto::sha256_hex(&[n as u8])
        );
        rt.put_kv(
            &outbox_key(sid, n as u64, Some(&suffix)),
            json!({"ndjson": format!("{}\n", json!({"kind":"cron_runs","timestamp":since,"event_id":format!("{n}")}))}),
        );
    }
    let mut cursor = LIVE_SOURCE_CURSOR.to_owned();
    let mut ids = BTreeSet::new();
    loop {
        let page = read_live(
            &rt,
            sid,
            LogKind::CronRuns,
            Some(since),
            Some(1),
            Some(&cursor),
        )
        .unwrap();
        ids.extend(page.rows.iter().map(|row| row["event_id"].to_string()));
        let Some(next) = page.next_cursor else { break };
        // Fastly answers 414 past 8 KiB of URL, which also holds the path and `since`.
        assert!(next.len() < 7 * 1024, "{} characters", next.len());
        assert!(next
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b":-_".contains(&b)));
        cursor = next;
    }
    assert_eq!(ids.len(), sources);
}

#[test]
fn read_live_source_page_limit_counts_rows_of_the_asked_kind_not_every_outbox_line() {
    let rt = Rt::on_shield();
    let since = (NOW_S * 1000) as i64;
    // Two sources holding mostly ingest_files rows (one per raw file under load) with a few
    // cron_runs rows each; a cron_runs read must not spend its page on the other kind's lines.
    for n in 0..2 {
        let mut body = String::new();
        for i in 0..(MAX_PAGE + 500) {
            body.push_str(&format!(
                "{}\n",
                json!({"kind":"ingest_files","timestamp":since + i as i64,"event_id":format!("f{n}-{i}")})
            ));
        }
        for i in 0..3 {
            body.push_str(&format!(
                "{}\n",
                json!({"kind":"cron_runs","timestamp":since + i,"event_id":format!("c{n}-{i}")})
            ));
        }
        rt.put_kv(&format!("logq_global_{n:010}"), json!({"ndjson":body}));
    }
    let page = read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        Some(since),
        Some(MAX_PAGE),
        Some("source-v1"),
    )
    .unwrap();
    assert_eq!(page.rows.len(), 6, "{:?}", page.next_cursor);
    assert!(page.next_cursor.is_none());
}

#[test]
fn read_live_source_page_lists_sources_in_batches_so_reads_get_the_call_budget() {
    let rt = Rt::on_shield();
    let since = (NOW_S * 1000) as i64;
    for n in 0..24 {
        rt.put_kv(
            &format!("logq_global_{n:010}"),
            json!({"ndjson": format!("{}\n", json!({"kind":"cron_runs","timestamp":since + n,"event_id":format!("{n}")}))}),
        );
    }
    rt.gets.set(0);
    let page = read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        Some(since),
        Some(MAX_PAGE),
        Some("source-v1"),
    )
    .unwrap();
    assert_eq!(page.rows.len(), 24, "{:?}", page.next_cursor);
    assert!(page.next_cursor.is_none());
    // One list call plus one read per source; listing one key at a time cost 48.
    assert_eq!(rt.gets.get(), 25);
}

#[test]
fn read_live_source_cursor_binds_query_resumes_appended_sources_and_skips_flushed_ones() {
    let rt = Rt::on_shield();
    let key = "logq_global_0000000001";
    let body = format!(
        "{}\n{}\n",
        json!({"kind":"cron_runs","timestamp":3,"event_id":"new"}),
        json!({"kind":"cron_runs","timestamp":1,"event_id":"old"})
    );
    rt.put_kv(key, json!({"ndjson":body}));
    let first = read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        Some(0),
        Some(1),
        Some("source-v1"),
    )
    .unwrap();
    let cursor = first.next_cursor.unwrap();
    assert!(read_live(
        &rt,
        "other",
        LogKind::CronRuns,
        Some(0),
        Some(1),
        Some(&cursor)
    )
    .is_err());
    assert!(read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        Some(1),
        Some(1),
        Some(&cursor)
    )
    .is_err());
    assert!(read_live(
        &rt,
        "global",
        LogKind::IngestFiles,
        Some(0),
        Some(1),
        Some(&cursor)
    )
    .is_err());
    assert!(read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        Some(0),
        Some(1),
        Some("source-v1:invalid")
    )
    .is_err());
    // Outbox records only grow until the flush deletes them; a reader mid-record
    // continues from its offset rather than failing the live view under load.
    rt.put_kv(key, json!({"ndjson":format!("{body}{}\n", json!({"kind":"cron_runs","timestamp":2,"event_id":"append"}))}));
    let second = read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        Some(0),
        Some(1),
        Some(&cursor),
    )
    .unwrap();
    assert_eq!(second.rows[0]["event_id"], "old");
    let third = read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        Some(0),
        Some(1),
        second.next_cursor.as_deref(),
    )
    .unwrap();
    assert_eq!(third.rows[0]["event_id"], "append");
    // A rewritten prefix is a different source.
    rt.put_kv(key, json!({"ndjson":format!("{}\n{body}", json!({"kind":"cron_runs","timestamp":9,"event_id":"rewritten"}))}));
    assert!(read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        Some(0),
        Some(1),
        Some(&cursor)
    )
    .is_err());
    // A flushed source has moved to the durable log: the page skips it.
    rt.kv.borrow_mut().remove(key);
    let after_flush = read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        Some(0),
        Some(1),
        Some(&cursor),
    )
    .unwrap();
    assert!(after_flush.rows.is_empty());
    assert_eq!(after_flush.next_cursor, None);
}

#[test]
fn read_live_source_pages_fail_closed_on_malformed_rows_and_exhausted_budget() {
    let rt = Rt::on_shield();
    for body in [
        "not json".to_string(),
        json!({"kind":"cron_runs","event_id":"missing-time"}).to_string(),
    ] {
        rt.put_kv("logq_global_0000000001", json!({"ndjson":body}));
        assert!(read_live(
            &rt,
            "global",
            LogKind::CronRuns,
            Some(1),
            None,
            Some("source-v1")
        )
        .is_err());
    }
    rt.gets.set(32);
    assert!(read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        None,
        None,
        Some("source-v1")
    )
    .is_err());
    let empty = Rt::on_shield();
    assert_eq!(
        read_live(
            &empty,
            "global",
            LogKind::CronRuns,
            None,
            None,
            Some("source-v1")
        )
        .unwrap(),
        LivePage::default()
    );
}

#[test]
fn read_live_source_row_scan_limit_resumes_after_an_empty_page() {
    let rt = Rt::on_shield();
    let mut body = String::new();
    for n in 0..MAX_PAGE {
        body.push_str(&format!(
            "{}\n",
            json!({"kind":"cron_runs","timestamp":0,"event_id":format!("old-{n}")})
        ));
    }
    body.push_str(&json!({"kind":"cron_runs","timestamp":10,"event_id":"recent"}).to_string());
    rt.put_kv("logq_global_0000000001", json!({"ndjson":body}));
    let first = read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        Some(1),
        None,
        Some("source-v1"),
    )
    .unwrap();
    assert!(first.rows.is_empty());
    assert!(!first.truncated);
    let second = read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        Some(1),
        None,
        first.next_cursor.as_deref(),
    )
    .unwrap();
    assert_eq!(second.rows.len(), 1);
    assert_eq!(second.rows[0]["event_id"], "recent");
    assert!(!second.truncated);
    assert_eq!(second.next_cursor, None);
}

#[test]
fn read_live_outbox_does_not_depend_on_the_flush_cursor() {
    let rt = Rt::on_shield();
    rt.fail_cursor_read.set(true);
    rt.put_kv(
        &outbox_key("global", 1, None),
        json!({"ndjson": json!({"kind":"cron_runs","timestamp":1_700_000_000_000i64,"event_id":"batch"}).to_string()}),
    );
    let page = read_live(&rt, "global", LogKind::CronRuns, None, None, None).unwrap();
    assert_eq!(page.rows[0]["event_id"], "batch");
    assert_eq!(rt.gets.get(), 2);
    assert_eq!(rt.cursor_reads.get(), 0);
    for kind in [LogKind::ApiTelemetry, LogKind::AdminAudit] {
        assert_eq!(
            read_live(&rt, "global", kind, None, None, None).unwrap_err(),
            "cursor_unavailable".into()
        );
    }
    assert_eq!(rt.cursor_reads.get(), 2);
}

#[test]
fn event_identity_is_stable() {
    let rt = Rt::on_shield();
    let buffer = LogBuffer::new("global", "req-1");
    let id = write_log(
        &rt,
        &buffer,
        WritableLogKind::CronRuns,
        json!({"run_id": "r"}),
    );
    flush_request_buffer(&rt, &buffer);
    let first = read_live(&rt, "global", LogKind::CronRuns, None, None, None).unwrap();
    let second = read_live(&rt, "global", LogKind::CronRuns, None, None, None).unwrap();
    assert_eq!(first.rows.len(), 1);
    assert_eq!(first.rows[0]["event_id"], id.as_str());
    assert_eq!(first.rows, second.rows);
    assert_eq!(
        audit_event_id("auth_archive", 7),
        audit_event_id("auth_archive", 7)
    );
    assert_ne!(
        audit_event_id("auth_archive", 7),
        audit_event_id("svc_outbox", 7)
    );
}

#[test]
fn read_live_scans_pending_and_open_minutes_and_paginates() {
    let rt = Rt::on_shield();
    let ts = |n: u64| NOW_S * 1000 + n;
    let row = |n: u64| json!({"timestamp": ts(n), "event_id": format!("e{n}")});
    rt.put_bucket(LogKind::ApiTelemetry, "global", NOW_MIN - 10, 1, &[row(1)]);
    rt.put_bucket(LogKind::ApiTelemetry, "global", NOW_MIN - 20, 1, &[row(9)]);
    rt.put_bucket(
        LogKind::ApiTelemetry,
        "global",
        NOW_MIN - 1,
        2,
        &[row(2), row(3)],
    );
    rt.put_bucket(
        LogKind::ApiTelemetry,
        "global",
        NOW_MIN,
        0,
        &[row(4), row(5)],
    );
    rt.put_kv(
        "logs:cursor:global",
        json!({"scan_min": NOW_MIN - 2, "pending": {"nonempty": [["api_telemetry", NOW_MIN - 10, 1, 1]]}}),
    );
    let mut seen = Vec::new();
    let mut cursor = None;
    loop {
        let page = read_live(
            &rt,
            "global",
            LogKind::ApiTelemetry,
            None,
            Some(2),
            cursor.as_deref(),
        )
        .unwrap();
        seen.extend(
            page.rows
                .iter()
                .map(|r| r["event_id"].as_str().unwrap().to_string()),
        );
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    assert_eq!(seen, ["e5", "e4", "e3", "e2", "e1"]);
    assert_eq!(page_limit(None), 500);
    assert_eq!(page_limit(Some(5000)), 2000);
}

#[test]
fn read_live_caps_the_closed_scan_at_max_scan_min() {
    let rt = Rt::on_shield();
    let row = |n: u64| json!({"timestamp": n, "event_id": format!("e{n}")});
    for (minute, id) in [
        (NOW_MIN - MAX_SCAN_MIN - 2, 1),
        (NOW_MIN - MAX_SCAN_MIN - 1, 2),
        (NOW_MIN - 2, 3),
        (NOW_MIN - 1, 4),
        (NOW_MIN, 5),
    ] {
        rt.put_bucket(LogKind::ApiTelemetry, "global", minute, 0, &[row(id)]);
    }
    rt.put_kv("logs:cursor:global", json!({"scan_min": NOW_MIN - 100}));
    let page = read_live(&rt, "global", LogKind::ApiTelemetry, None, None, None).unwrap();
    let ids: Vec<&str> = page
        .rows
        .iter()
        .map(|r| r["event_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["e5", "e4", "e3", "e2"]);
    assert_eq!(MAX_SCAN_MIN, 30);
}

#[test]
fn read_live_cache_cursor_pages_all_buckets_within_cache_op_budget() {
    struct CacheBudgetRt {
        inner: Rt,
        cache_ops: Cell<u32>,
    }
    impl SetupStores for CacheBudgetRt {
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
    impl Runtime for CacheBudgetRt {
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
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn kv_ops(&self) -> u32 {
            self.inner.kv_ops()
        }
        fn cache_ops(&self) -> u32 {
            self.cache_ops.get()
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            self.inner.admin_get(key)
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            self.inner.admin_cas(key, generation, value)
        }
        fn core_cache_replace(
            &self,
            key: &str,
            surrogate_keys: &[&str],
            ttl: std::time::Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.inner
                .core_cache_replace(key, surrogate_keys, ttl, update)
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            let next = self.cache_ops.get() + 1;
            assert!(
                next <= crate::shell::CACHE_OP_BUDGET,
                "exceeded CACHE_OP_BUDGET"
            );
            self.cache_ops.set(next);
            self.inner.core_cache_lookup(key)
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn on_log_shield(&self) -> bool {
            self.inner.on_log_shield()
        }
        fn api_log(&self) -> Option<&api::ApiLog> {
            self.inner.api_log()
        }
        fn pop(&self) -> Option<String> {
            self.inner.pop()
        }
    }

    let rt = CacheBudgetRt {
        inner: Rt::on_shield(),
        cache_ops: Cell::new(0),
    };
    let oldest_min = NOW_MIN - 1 - MAX_SCAN_MIN;
    let mut expected = BTreeSet::new();
    for minute in oldest_min..=NOW_MIN {
        for shard in 0..LOG_SHARDS {
            let id = format!("m{minute}-s{shard}");
            rt.inner.put_bucket(
                LogKind::FosUsage,
                "global",
                minute,
                shard,
                &[json!({"timestamp": (minute * 60_000) as i64, "event_id": id})],
            );
            expected.insert(id);
        }
    }
    // Without `cache-v1`, 128 buckets exceed CACHE_OP_BUDGET - LIVE_CACHE_RESERVE (58).
    let legacy = read_live(&rt, "global", LogKind::FosUsage, None, None, None).unwrap();
    assert!(legacy.truncated);
    assert!(legacy.next_cursor.is_none());
    assert!(legacy.rows.len() < expected.len());
    assert!(rt.cache_ops.get() <= crate::shell::CACHE_OP_BUDGET - LIVE_CACHE_RESERVE);

    // With `cache-v1`, all 128 buckets are walked across pages with `truncated == false`.
    let mut cursor = Some(LIVE_CACHE_CURSOR.to_owned());
    let mut collected = BTreeSet::new();
    let mut pages = 0;
    while let Some(cur) = cursor.take() {
        rt.cache_ops.set(0);
        rt.inner.cursor_reads.set(0);
        let page = read_live(
            &rt,
            "global",
            LogKind::FosUsage,
            None,
            Some(MAX_PAGE),
            Some(&cur),
        )
        .unwrap();
        assert!(!page.truncated, "page {pages} unexpectedly truncated");
        assert!(rt.cache_ops.get() <= crate::shell::CACHE_OP_BUDGET - LIVE_CACHE_RESERVE);
        if pages > 0 {
            assert_eq!(rt.inner.cursor_reads.get(), 0);
        }
        collected.extend(
            page.rows
                .iter()
                .map(|r| r["event_id"].as_str().unwrap().to_owned()),
        );
        cursor = page.next_cursor;
        pages += 1;
        assert!(pages <= 5);
    }
    assert_eq!(pages, 3);
    assert_eq!(collected, expected);

    // Invalid cursor parameters are rejected.
    assert!(read_live(
        &rt,
        "other",
        LogKind::FosUsage,
        None,
        None,
        Some(&format!(
            "{LIVE_CACHE_CURSOR}:{}",
            hex::encode(
                json!({"sid":"global","kind":"fos_usage","since":null,"pending":[[NOW_MIN,0]]})
                    .to_string()
            )
        )),
    )
    .is_err());
    assert!(read_live(
        &rt,
        "global",
        LogKind::IngestFiles,
        None,
        None,
        Some(LIVE_CACHE_CURSOR),
    )
    .is_err());
    rt.cache_ops
        .set(crate::shell::CACHE_OP_BUDGET - LIVE_CACHE_RESERVE);
    assert!(read_live(
        &rt,
        "global",
        LogKind::FosUsage,
        None,
        None,
        Some(LIVE_CACHE_CURSOR),
    )
    .is_err());
}

#[test]
fn read_live_audit_has_only_unarchived_auth_rows_not_service_outbox() {
    let rt = Rt::on_shield();
    rt.put_kv(
        "logs:cursor:svc1",
        json!({"scan_min": NOW_MIN - 2, "audit_seq": 1, "svc_outbox_archived": 1}),
    );
    rt.put_kv(
        &format!("audit:{:020}", 1),
        json!({"actor":"a","action":"old","target":"t","time":NOW_S,"ip":"1.1.1.1"}),
    );
    rt.put_kv(
        &format!("audit:{:020}", 2),
        json!({"actor":"b","action":"login","target":"t","time":NOW_S,"ip":"2.2.2.2"}),
    );
    rt.put_kv(
        "svc:svc1",
        json!({"_audit_outbox": [
            {"actor":"x","at":NOW_S,"event":"e0"},
            {"actor":"y","at":NOW_S+1,"event":"e1","job_id":"j"}
        ]}),
    );
    let page = read_live(&rt, "svc1", LogKind::AdminAudit, None, None, None).unwrap();
    let mut got: Vec<(String, i64)> = page
        .rows
        .iter()
        .map(|r| {
            (
                r["source"].as_str().unwrap().into(),
                r["source_seq"].as_i64().unwrap(),
            )
        })
        .collect();
    got.sort();
    assert_eq!(got, [("auth_archive".to_string(), 2)]);
    assert!(page.rows.iter().all(|r| r["event_id"].as_str().is_some()));

    let buffer = LogBuffer::new("svc1", "req-1");
    write_log(
        &rt,
        &buffer,
        WritableLogKind::IngestFiles,
        json!({"raw_key": "k"}),
    );
    flush_request_buffer(&rt, &buffer);
    let page = read_live(&rt, "svc1", LogKind::IngestFiles, None, None, None).unwrap();
    assert_eq!(page.rows.len(), 1);
    assert!(page.rows[0].get("kind").is_none());
}

#[test]
fn read_live_reads_the_outbox_and_audit_within_the_kv_budget() {
    let rt = Rt::on_shield();
    let count = crate::shell::KV_OP_BUDGET + 8;
    for i in 0..count {
        let line = json!({"kind": "ingest_files", "timestamp": i, "event_id": format!("e{i:03}")});
        rt.put_kv(
            &outbox_key("svc1", NOW_S / 120 - 2, Some(&format!("{i:03}"))),
            json!({"ndjson": line.to_string()}),
        );
        rt.put_kv(
            &format!("audit:{i:020}"),
            json!({"actor":"a","action":"x","target":"t","time":NOW_S,"ip":"1.1.1.1"}),
        );
    }
    let page = read_live(&rt, "svc1", LogKind::IngestFiles, None, Some(500), None).unwrap();
    assert!(page.truncated);
    assert!(rt.gets.get() > 32);
    assert!(rt.gets.get() <= crate::shell::KV_OP_BUDGET - 2);
    assert_eq!(page.rows[0]["event_id"], format!("e{:03}", count - 1));
    rt.gets.set(0);
    let page = read_live(&rt, "svc1", LogKind::AdminAudit, None, Some(500), None).unwrap();
    assert!(page.truncated);
    assert!(rt.gets.get() > 32);
    assert!(rt.gets.get() <= crate::shell::KV_OP_BUDGET - 2);
    assert!(page.rows.len() < count as usize);
    assert!(page.rows.iter().any(|r| r["source_seq"] == count - 1));
    assert!(page.rows.iter().all(|r| r["source_seq"] != 0));
}

#[test]
fn read_live_degrades_to_truncated_instead_of_failing_when_the_budget_is_spent() {
    let rt = Rt::on_shield();
    rt.put_kv(
        "audit:00000000000000000001",
        json!({"actor":"a","action":"x","target":"t","time":NOW_S,"ip":"1.1.1.1"}),
    );
    rt.put_kv("svc:svc1", json!({"_audit_outbox": []}));
    for spent in [crate::shell::KV_OP_BUDGET - 1, crate::shell::KV_OP_BUDGET] {
        rt.gets.set(spent);
        for kind in [LogKind::AdminAudit, LogKind::IngestFiles] {
            let page = read_live(&rt, "svc1", kind, None, None, None).unwrap();
            assert!(page.truncated, "{spent} {kind:?}");
            assert_eq!(
                page.truncation_reason,
                Some("kv_budget"),
                "{spent} {kind:?}"
            );
        }
    }
}

#[test]
fn read_live_reports_cache_budget_bytes_limit_and_bucket_limit_reasons() {
    struct SpentCacheRt(Rt, Cell<u32>);
    impl SetupStores for SpentCacheRt {
        fn config_present(&self, name: &str) -> Result<bool, String> {
            self.0.config_present(name)
        }
        fn secret_present(&self, name: &str) -> Result<bool, String> {
            self.0.secret_present(name)
        }
        fn state_linked(&self) -> Result<bool, String> {
            self.0.state_linked()
        }
    }
    impl Runtime for SpentCacheRt {
        fn config(&self, name: &str) -> Result<Option<String>, String> {
            self.0.config(name)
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
        fn cache_ops(&self) -> u32 {
            self.1.get()
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            self.0.admin_get(key)
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.0.core_cache_lookup(key)
        }
    }
    let cache_budget = SpentCacheRt(Rt::on_shield(), Cell::new(crate::shell::CACHE_OP_BUDGET));
    let page = read_live(&cache_budget, "svc1", LogKind::FosUsage, None, None, None).unwrap();
    assert!(page.truncated);
    assert_eq!(page.truncation_reason, Some("cache_budget"));

    let big_rt = Rt::on_shield();
    let pad = "x".repeat(LIVE_MAX_BYTES + 1);
    let big_row = json!({"timestamp": NOW_S * 1000, "event_id": "big", "payload": pad});
    big_rt.put_bucket(LogKind::FosUsage, "svc1", NOW_MIN, 0, &[big_row]);
    let page = read_live(&big_rt, "svc1", LogKind::FosUsage, None, None, None).unwrap();
    assert!(page.truncated);
    assert_eq!(page.truncation_reason, Some("bytes_limit"));

    let overflow_rt = Rt::on_shield();
    let nonempty: Vec<Value> = (0..(MAX_LIVE_CACHE_BUCKETS as u64 + 1))
        .map(|minute| json!(["fos_usage", minute, 0]))
        .collect();
    overflow_rt.put_kv(
        "logs:cursor:svc1",
        json!({"pending": {"nonempty": nonempty}}),
    );
    let page = read_live(
        &overflow_rt,
        "svc1",
        LogKind::FosUsage,
        None,
        None,
        Some(LIVE_CACHE_CURSOR),
    )
    .unwrap();
    assert!(page.truncated);
    assert_eq!(page.truncation_reason, Some("bucket_limit"));
}

#[test]
fn read_live_cache_falls_back_on_stale_cursor_confirmation() {
    struct CursorErrRt {
        inner: Rt,
        cache_ops: Cell<u32>,
        cursor_error: Cell<&'static str>,
    }
    impl SetupStores for CursorErrRt {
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
    impl Runtime for CursorErrRt {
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
        fn cache_ops(&self) -> u32 {
            self.cache_ops.get()
        }
        fn kv_ops(&self) -> u32 {
            self.inner.kv_ops()
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            if key.starts_with("logs:cursor:") {
                self.inner
                    .cursor_reads
                    .set(self.inner.cursor_reads.get() + 1);
                return Err(self.cursor_error.get().into());
            }
            self.inner.admin_get(key)
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.cache_ops.set(self.cache_ops.get() + 1);
            self.inner.core_cache_lookup(key)
        }
    }

    let rt = CursorErrRt {
        inner: Rt::on_shield(),
        cache_ops: Cell::new(0),
        cursor_error: Cell::new("admin_state_confirmation_stale"),
    };
    let expected_row = json!({"timestamp": (NOW_MIN * 60_000) as i64, "event_id": "recent-1"});
    let old_row =
        json!({"timestamp": ((NOW_MIN - MAX_SCAN_MIN - 10) * 60_000) as i64, "event_id": "old-1"});
    rt.inner
        .put_bucket(LogKind::FosUsage, "global", NOW_MIN, 0, &[expected_row]);
    rt.inner.put_bucket(
        LogKind::FosUsage,
        "global",
        NOW_MIN - MAX_SCAN_MIN - 10,
        0,
        &[old_row],
    );

    let mut cursor = Some(LIVE_CACHE_CURSOR.to_owned());
    let mut collected = BTreeSet::new();
    let mut pages = 0;
    while let Some(cur) = cursor.take() {
        rt.cache_ops.set(0);
        rt.inner.cursor_reads.set(0);
        let page = read_live(
            &rt,
            "global",
            LogKind::FosUsage,
            None,
            Some(MAX_PAGE),
            Some(&cur),
        )
        .unwrap();
        assert!(page.truncated, "page {pages} must report truncated");
        assert_eq!(
            page.truncation_reason,
            Some("cursor_unavailable"),
            "page {pages} must preserve cursor_unavailable"
        );
        if pages > 0 {
            assert_eq!(rt.inner.cursor_reads.get(), 0);
        }
        collected.extend(
            page.rows
                .iter()
                .map(|r| r["event_id"].as_str().unwrap().to_owned()),
        );
        cursor = page.next_cursor;
        pages += 1;
        assert!(pages <= 5);
    }
    assert!(pages > 1);
    assert_eq!(collected, BTreeSet::from(["recent-1".to_owned()]));

    rt.cache_ops.set(0);
    let legacy = read_live(&rt, "global", LogKind::FosUsage, None, None, None).unwrap();
    assert!(legacy.truncated);
    assert_eq!(legacy.truncation_reason, Some("cache_budget"));
    assert_eq!(legacy.rows[0]["event_id"], "recent-1");

    rt.cursor_error.set("admin_state_lookup_failed");
    assert_eq!(
        read_live(
            &rt,
            "global",
            LogKind::FosUsage,
            None,
            None,
            Some(LIVE_CACHE_CURSOR),
        )
        .unwrap_err(),
        "admin_state_lookup_failed".into()
    );
    assert_eq!(
        read_live(&rt, "global", LogKind::FosUsage, None, None, None).unwrap_err(),
        "admin_state_lookup_failed".into()
    );
}

#[test]
fn read_live_prefers_hard_limits_over_cursor_unavailable() {
    let cursor = LiveCacheCursor {
        sid: "svc1".into(),
        kind: LogKind::FosUsage.as_str().into(),
        since: None,
        pending: Vec::new(),
        overflow: true,
        cursor_unavailable: true,
    };
    assert_eq!(cursor.truncation_reason(), Some("bucket_limit"));

    struct StaleCursorLimitRt {
        inner: Rt,
        cache_ops: Cell<u32>,
    }
    impl SetupStores for StaleCursorLimitRt {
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
    impl Runtime for StaleCursorLimitRt {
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
        fn cache_ops(&self) -> u32 {
            self.cache_ops.get()
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            if key.starts_with("logs:cursor:") {
                return Err("admin_state_confirmation_stale".into());
            }
            self.inner.admin_get(key)
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
    }

    let budget_rt = StaleCursorLimitRt {
        inner: Rt::on_shield(),
        cache_ops: Cell::new(crate::shell::CACHE_OP_BUDGET),
    };
    let budget_page = read_live(&budget_rt, "svc1", LogKind::FosUsage, None, None, None).unwrap();
    assert!(budget_page.truncated);
    assert_eq!(budget_page.truncation_reason, Some("cache_budget"));

    let bytes_rt = StaleCursorLimitRt {
        inner: Rt::on_shield(),
        cache_ops: Cell::new(0),
    };
    let pad = "x".repeat(LIVE_MAX_BYTES + 1);
    let big_row = json!({"timestamp": NOW_S * 1000, "event_id": "big", "payload": pad});
    bytes_rt
        .inner
        .put_bucket(LogKind::FosUsage, "svc1", NOW_MIN, 0, &[big_row]);
    let bytes_page = read_live(&bytes_rt, "svc1", LogKind::FosUsage, None, None, None).unwrap();
    assert!(bytes_page.truncated);
    assert_eq!(bytes_page.truncation_reason, Some("bytes_limit"));
}

#[test]
fn redact_preserves_secstore_reads_counter_but_drops_secret_reads() {
    let cleaned = redact(json!({"kv_ops": 2, "secstore_reads": 3, "secret_reads": 3}));
    assert_eq!(cleaned, json!({"kv_ops": 2, "secstore_reads": 3}));
}

fn sample(column: &crate::ingest::convert::Column) -> Value {
    use crate::ingest::convert::Kind;
    match column.kind {
        Kind::Utf8 => json!(format!("v-{}", column.id)),
        Kind::Int64 | Kind::TimestampMs => json!(1_700_000_000_123_i64),
        Kind::Float64 => json!(1.5),
        Kind::Bool => json!(true),
    }
}

fn parse_back(bytes: Vec<u8>) -> arrow_array::RecordBatch {
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
        .unwrap()
        .build()
        .unwrap();
    reader.next().unwrap().unwrap()
}

#[test]
fn every_kind_round_trips_every_column() {
    use crate::ingest::convert::Kind;
    for kind in LogKind::ALL {
        let columns = schema::columns(kind);
        let row: Value = Value::Object(
            columns
                .iter()
                .map(|c| (c.id.to_string(), sample(c)))
                .chain([("unknown_field".to_string(), json!("ignored"))])
                .collect(),
        );
        let batch = parse_back(schema::to_parquet(kind, &[row]).unwrap());
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), columns.len(), "{kind:?}");
        for (index, column) in columns.iter().enumerate() {
            let array = batch.column(index);
            assert_eq!(batch.schema().field(index).name(), column.id);
            match column.kind {
                Kind::Utf8 => assert_eq!(
                    array
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .value(0),
                    format!("v-{}", column.id)
                ),
                Kind::Int64 => assert_eq!(
                    array
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                    1_700_000_000_123
                ),
                Kind::TimestampMs => assert_eq!(
                    array
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap()
                        .value(0),
                    1_700_000_000_123
                ),
                Kind::Float64 => assert_eq!(
                    array
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap()
                        .value(0),
                    1.5
                ),
                Kind::Bool => assert!(array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .value(0)),
            }
        }
    }
}

#[test]
fn strict_conversion_nulls_mismatches() {
    let batch = parse_back(
        schema::to_parquet(
            LogKind::IngestFiles,
            &[json!({"rows": "12", "bad_lines": 3, "raw_key": 5, "raw_deleted": "true", "state_version": 1.5})],
        )
        .unwrap(),
    );
    let names: Vec<String> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let col = |name: &str| batch.column(names.iter().position(|n| n == name).unwrap());
    assert!(col("rows").is_null(0));
    assert!(col("raw_key").is_null(0));
    assert!(col("raw_deleted").is_null(0));
    assert!(col("state_version").is_null(0));
    assert_eq!(
        col("bad_lines")
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        3
    );
}

#[test]
fn long_output_keys_survive_ingest_telemetry_as_json() {
    let rt = Rt::default();
    let buffer = LogBuffer::new("svc", "conversion");
    let outputs: Vec<_> = (0..24)
        .map(|i| json!({"key": format!("{}/processed/rum/{i}.parquet", "tenant/".repeat(100)), "rows": 3, "bytes": 42}))
        .collect();
    write_log(
        &rt,
        &buffer,
        WritableLogKind::IngestFiles,
        json!({
            "raw_key": "raw/rum/test.zst", "output_keys_json": json!(outputs).to_string()
        }),
    );
    assert!(flush_request_buffer(&rt, &buffer).outbox_error.is_none());
    let page = read_live(&rt, "svc", LogKind::IngestFiles, None, None, None).unwrap();
    let text = page.rows[0]["output_keys_json"].as_str().unwrap();
    assert_eq!(serde_json::from_str::<Vec<Value>>(text).unwrap(), outputs);
}

#[test]
fn latest_ingest_state_prefers_highest_version_then_time() {
    let rows = vec![
        json!({"raw_key":"a","state_version":2,"timestamp":1,"event_id":"x"}),
        json!({"raw_key":"a","state_version":1,"timestamp":9,"event_id":"y"}),
        json!({"raw_key":"b","state_version":1,"timestamp":1,"event_id":"a"}),
        json!({"raw_key":"b","state_version":1,"timestamp":1,"event_id":"b"}),
    ];
    let latest = latest_ingest_state(&rows);
    assert_eq!(latest.len(), 2);
    assert_eq!(latest[0]["event_id"], "x");
    assert_eq!(latest[1]["event_id"], "b");
}

#[test]
fn redaction_drops_every_shared_secret_key() {
    for key in [
        "Authorization",
        "cookie",
        "Set-Cookie",
        "X-Amz-Signature",
        "api_key",
        "x-api-key",
        "access_key",
        "private_key",
        "fastly-key",
        "api_token",
        "client_secret",
        "password",
        "passwd",
        "passcode",
        "credentials",
        "cdn_key",
        "front_key",
        "session_key",
    ] {
        let redacted = redact(json!({"nested": [{key: "SENTINEL_VALUE", "keep": 1}]}));
        assert!(!redacted.to_string().contains("SENTINEL_VALUE"), "{key}");
        assert_eq!(redacted["nested"][0]["keep"], 1, "{key}");
    }
}

#[test]
fn redaction_is_recursive_and_precedes_truncation() {
    let secret = "SUPERSECRET";
    let value = json!({
        "Authorization": "Bearer SUPERSECRET",
        "headers": {"Set-Cookie": "s=SUPERSECRET", "ok": "fine"},
        "a": {"b": {"c": {"api_token": "SUPERSECRET", "list": [{"password": "SUPERSECRET", "keep": 1}]}}},
        "url": "https://x/y?X-Amz-Signature=SUPERSECRET&X-Amz-Credential=SUPERSECRET&a=1",
    });
    let redacted = redact(value);
    let text = redacted.to_string();
    assert!(!text.contains(secret), "{text}");
    assert_eq!(redacted["headers"]["ok"], "fine");
    assert_eq!(redacted["a"]["b"]["c"]["list"][0]["keep"], 1);
    assert!(redacted["url"].as_str().unwrap().contains("a=1"));

    let rt = Rt::on_shield();
    let buffer = LogBuffer::new("global", "req-1");
    let long = format!("{}token=SUPERSECRET{}", "p".repeat(2040), "q".repeat(500));
    write_log(
        &rt,
        &buffer,
        WritableLogKind::PlatformErrors,
        json!({"sample_json": long, "details": {"x": {"y": {"Signature": "SUPERSECRET"}}}}),
    );
    flush_request_buffer(&rt, &buffer);
    let rows = rt.bucket_rows("platform_errors", NOW_MIN, shard_of("req-1"));
    let stored = rows[0]["sample_json"].as_str().unwrap();
    assert!(stored.len() <= MAX_JSON_FIELD_BYTES);
    assert!(!stored.contains("SUPERSECRET") && !stored.contains("token=SUP"));
    assert!(!rows[0].to_string().contains(secret));
}

#[test]
fn settings_validate_ranges() {
    let defaults = OperationalLogSettings::default();
    assert!(defaults.validate().is_ok());
    assert_eq!(defaults.retention_days_by_kind["admin_audit"], 365);
    let bad = [
        OperationalLogSettings {
            flush_min_interval_s: 4000,
            ..Default::default()
        },
        OperationalLogSettings {
            flush_max_rows: 10,
            ..Default::default()
        },
        OperationalLogSettings {
            flush_min_interval_s: 600,
            flush_max_age_s: 300,
            ..Default::default()
        },
        OperationalLogSettings {
            retention_days_by_kind: BTreeMap::from([("fos_usage".to_string(), 5)]),
            ..Default::default()
        },
    ];
    for settings in bad {
        assert!(settings.validate().is_err(), "{settings:?}");
    }
}

#[test]
fn paths_are_normalized_without_query_and_with_ids_collapsed() {
    for (raw, expected) in [
        (
            "/api/admin/users/u-victim?token=abc",
            "/api/admin/users/:id",
        ),
        (
            "/api/admin/users/u-1/passkeys/CRED9/revoke",
            "/api/admin/users/:id/passkeys/:id/revoke",
        ),
        ("/api/admin/jobs/j/step/", "/api/admin/jobs/:id/step"),
        (
            "/api/admin/services/svcName/reconcile",
            "/api/admin/services/:id/reconcile",
        ),
        (
            "/service/AbCdEf0123456789xyz/version/12/backend/my-origin",
            "/service/:id/version/:id/backend/:id",
        ),
        (
            "/service/AbCdEf0123456789xyz/version/12/logging/fos",
            "/service/:id/version/:id/logging/fos",
        ),
        ("/api/Zx9attacker/ABC?x=1", "/api/:unknown/:unknown"),
        ("/api/files/%2e%2e/etc", "/api/files/:unknown/:unknown"),
        ("/api/auth/session", "/api/auth/session"),
        (
            "/api/logs/api_telemetry/live",
            "/api/logs/api_telemetry/live",
        ),
        ("/api/realtime/seed", "/api/realtime/seed"),
        ("/api/realtime/tick?cursor=123", "/api/realtime/tick"),
        (
            "/v1/channel/svc123/ts/h/limit/15",
            "/v1/channel/:id/ts/:id/limit/:id",
        ),
        ("/v1/channel/svc123/ts/1700000000", "/v1/channel/:id/ts/:id"),
    ] {
        assert_eq!(api::normalize_path(raw), expected, "{raw}");
    }
}

#[test]
fn live_reads_and_beacons_do_not_log_themselves_on_success() {
    assert!(api::is_exempt("GET", "/api/logs/platform_errors/live", 200));
    assert!(!api::is_exempt(
        "GET",
        "/api/logs/platform_errors/live",
        500
    ));
    assert!(api::is_exempt("POST", "/api/telemetry/query", 204));
    assert!(!api::is_exempt("POST", "/api/telemetry/query", 401));
    assert!(!api::is_exempt("GET", "/api/files", 200));
}

#[test]
fn only_successful_flagged_file_reads_fold_into_the_beacon() {
    assert!(api::folds_into_beacon("GET", "/api/file", 200, Some("1")));
    assert!(!api::folds_into_beacon("GET", "/api/file", 200, None));
    assert!(!api::folds_into_beacon("GET", "/api/file", 404, Some("1")));
    assert!(!api::folds_into_beacon("GET", "/api/files", 200, Some("1")));
    assert!(!api::folds_into_beacon("POST", "/api/file", 200, Some("1")));
}

#[test]
fn beacons_with_file_requests_become_one_folded_compute_row() {
    let body = json!({"compute_requests": 7, "vcpu_ms": 35.6, "page_load_id": "pl_1"});
    let row = api::folded_file_row(body.to_string().as_bytes(), None, None).unwrap();
    assert_eq!(row["source"], "compute_api");
    assert_eq!(row["method"], "GET");
    assert_eq!(row["path"], "/api/file");
    assert_eq!(row["status_code"], 200);
    assert_eq!(row["files_fetched"], 7);
    assert_eq!(row["vcpu_ms"], 35);
    assert_eq!(
        row["details_json"],
        r#"{"folded":true,"page_load_id":"pl_1"}"#
    );
    for empty in [
        json!({"compute_requests": 0, "vcpu_ms": 5}),
        json!({"files_fetched": 3}),
        json!({"compute_requests": "x"}),
    ] {
        assert!(api::folded_file_row(empty.to_string().as_bytes(), None, None).is_none());
    }
    assert!(api::folded_file_row(b"[1]", None, None).is_none());
}

#[test]
fn folded_compute_row_carries_the_harness_label() {
    let body = json!({"compute_requests": 2, "vcpu_ms": 4, "page_load_id": "pl_1"});
    let row = api::folded_file_row(body.to_string().as_bytes(), None, Some("camp-p10-s1")).unwrap();
    assert_eq!(
        row["details_json"],
        r#"{"folded":true,"harness":"camp-p10-s1","page_load_id":"pl_1"}"#
    );
}

#[test]
fn fos_usage_parquet_keeps_the_harness_label() {
    let row = json!({"op": "GET", "caller": "harness:api:file", "harness": "camp-p10-s1"});
    let rows = schema::from_parquet(
        LogKind::FosUsage,
        schema::to_parquet(LogKind::FosUsage, &[row]).unwrap(),
    )
    .unwrap();
    assert_eq!(rows[0]["harness"], "camp-p10-s1");
}

#[test]
fn fastly_api_calls_become_rows_and_failures_add_redacted_platform_errors() {
    let rt = Rt::on_shield();
    rt.api_log.record(
        "GET",
        "/service/AbCdEf0123456789xyz/version/3",
        Some(200),
        12,
        None,
        "tok-123",
    );
    rt.api_log.record(
        "PUT",
        "/service/AbCdEf0123456789xyz/backend/x?token=qq",
        Some(503),
        40,
        Some(r#"{"error":{"headers":{"Authorization":"Bearer zzz"},"url":"https://h/?X-Amz-Signature=sig1&a=b"}}"#),
        "tok-123",
    );
    rt.api_log.record(
        "POST",
        "/resources/stores/kv",
        None,
        5,
        Some("connect failed using tok-123"),
        "tok-123",
    );
    let buffer = LogBuffer::new("global", "req-1");
    api::drain_runtime_rows(&rt, &buffer);
    flush_request_buffer(&rt, &buffer);
    let shard = shard_of("req-1");
    let api_rows = rt.bucket_rows("api_telemetry", NOW_MIN, shard);
    assert_eq!(api_rows.len(), 3);
    assert!(api_rows.iter().all(|r| r["source"] == "fastly_api"));
    assert_eq!(api_rows[1]["path"], "/service/:id/backend/:id");
    assert_eq!(api_rows[1]["status_code"], 503);
    let errors = rt.bucket_rows("platform_errors", NOW_MIN, shard);
    assert_eq!(errors.len(), 2);
    assert!(errors.iter().all(|r| r["error_domain"] == "fastly_api"));
    let everything = format!("{}{}", Value::Array(api_rows), Value::Array(errors));
    for secret in ["tok-123", "zzz", "sig1", "qq", "Authorization"] {
        assert!(
            !everything.contains(secret),
            "{secret} leaked: {everything}"
        );
    }
}

#[test]
fn beacons_keep_only_allowlisted_clamped_fields() {
    let body = json!({
        "files_listed": 3, "files_fetched": 2.9, "bytes_scanned": 9e18,
        "rows_scanned": -5, "duration_ms": "x", "surface": "explorer",
        "event_id": "evil", "actor": "evil", "service_id": "evil",
        "source": "evil", "timestamp": 1, "extra": {"a": 1},
    });
    let row = api::sanitize_beacon(body.to_string().as_bytes()).unwrap();
    assert_eq!(row["files_listed"], 3);
    assert_eq!(row["files_fetched"], 2);
    assert_eq!(row["rows_scanned"], 0);
    assert_eq!(row["bytes_scanned"], api::BEACON_MAX_NUMBER);
    assert_eq!(row["path"], "/query/explorer");
    let keys: Vec<&str> = row
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    for dropped in [
        "event_id",
        "actor",
        "service_id",
        "timestamp",
        "extra",
        "duration_ms",
    ] {
        assert!(!keys.contains(&dropped), "{dropped} survived");
    }
    assert_eq!(row["source"], "browser_query");
    assert_eq!(
        api::sanitize_beacon(br#"{"surface":"bogus"}"#),
        Err(api::BeaconError::Invalid)
    );
    assert_eq!(api::sanitize_beacon(b"[1]"), Err(api::BeaconError::Invalid));
    let big = format!(
        r#"{{"files_listed":1,"pad":"{}"}}"#,
        "x".repeat(api::BEACON_MAX_BYTES)
    );
    assert_eq!(
        api::sanitize_beacon(big.as_bytes()),
        Err(api::BeaconError::TooLarge)
    );
}

#[test]
fn beacon_rate_limit_is_sixty_per_session_minute() {
    let rt = Rt::on_shield();
    for i in 0..60 {
        assert!(api::beacon_allowed(&rt, "sess-a", NOW_S), "beacon {i}");
    }
    assert!(!api::beacon_allowed(&rt, "sess-a", NOW_S + 5));
    assert!(api::beacon_allowed(&rt, "sess-b", NOW_S));
    assert!(api::beacon_allowed(&rt, "sess-a", NOW_S + 60));
}

fn outbox_lines(rt: &Rt, key: &str) -> Vec<String> {
    rt.kv.borrow()[key].1["ndjson"]
        .as_str()
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

#[test]
fn outbox_appends_batch_into_the_bucket_key_and_merge_after_lost_cas() {
    let rt = Rt::default();
    let key = outbox_key("svc1", outbox_bucket_start(NOW_S), None);
    append_outbox(&rt, "svc1", "e1", "{\"a\":1}").unwrap();
    rt.races.set(2);
    append_outbox(&rt, "svc1", "e2", "{\"a\":2}").unwrap();
    assert_eq!(rt.kv.borrow().len(), 1, "one key per bucket");
    let lines = outbox_lines(&rt, &key);
    assert_eq!(lines.len(), 4, "{lines:?}");
    assert_eq!(lines[0], "{\"a\":1}");
    assert_eq!(lines[3], "{\"a\":2}");
}

#[test]
fn outbox_falls_back_to_an_overflow_key_after_bounded_retries() {
    let rt = Rt::default();
    append_outbox(&rt, "svc1", "e1", "{\"a\":1}").unwrap();
    rt.races.set(OUTBOX_RETRIES + 1);
    let before = rt.gets.get();
    append_outbox(&rt, "svc1", "e2", "{\"a\":2}").unwrap();
    assert!(rt.gets.get() - before <= OUTBOX_RETRIES + 1);
    let overflow = outbox_key("svc1", outbox_bucket_start(NOW_S), Some("xe2"));
    assert_eq!(outbox_lines(&rt, &overflow), ["{\"a\":2}"]);
    let base = outbox_key("svc1", outbox_bucket_start(NOW_S), None);
    assert!(!outbox_lines(&rt, &base).contains(&"{\"a\":2}".to_owned()));
    assert!(rt
        .kv
        .borrow()
        .keys()
        .all(|k| k.starts_with(&outbox_stem("svc1"))));
}

#[test]
fn a_full_outbox_key_rolls_over_and_a_short_budget_costs_one_call() {
    let rt = Rt::default();
    let bucket = outbox_bucket_start(NOW_S);
    rt.put_kv(
        &outbox_key("svc1", bucket, None),
        json!({"ndjson": "x".repeat(OUTBOX_VALUE_CAP - 4)}),
    );
    append_outbox(&rt, "svc1", "e1", "{\"a\":1}").unwrap();
    assert_eq!(
        outbox_lines(&rt, &outbox_key("svc1", bucket, Some("1"))),
        ["{\"a\":1}"]
    );
    rt.gets.set(30);
    append_outbox(&rt, "svc1", "e2", "{\"a\":2}").unwrap();
    assert_eq!(rt.gets.get(), 30, "no read when only one call fits");
    assert_eq!(
        outbox_lines(&rt, &outbox_key("svc1", bucket, Some("xe2"))),
        ["{\"a\":2}"]
    );
}

#[test]
fn a_reserve_keeps_the_outbox_append_to_one_overflow_call() {
    let rt = Rt::default();
    let bucket = outbox_bucket_start(NOW_S);
    rt.gets.set(28);
    append_outbox_reserving(&rt, "svc1", "e3", "{\"a\":3}", 3).unwrap();
    assert_eq!(
        rt.gets.get(),
        28,
        "no read when the reserve leaves one call"
    );
    assert_eq!(rt.cas_calls.get(), 1);
    assert_eq!(
        outbox_lines(&rt, &outbox_key("svc1", bucket, Some("xe3"))),
        ["{\"a\":3}"]
    );
}

#[test]
fn the_outbox_append_counts_its_own_calls_when_remaining_does_not_move() {
    let rt = Rt::default();
    let bucket = outbox_bucket_start(NOW_S);
    rt.put_kv(
        &outbox_key("svc1", bucket, None),
        json!({"ndjson": "x".repeat(OUTBOX_VALUE_CAP - 4)}),
    );
    rt.put_kv(
        &outbox_key("svc1", bucket, Some("1")),
        json!({"ndjson": "y"}),
    );
    rt.frozen_remaining.set(Some(32));
    rt.races.set(3);
    append_outbox(&rt, "svc1", "e4", "{\"a\":4}").unwrap();
    assert!(
        rt.gets.get() + rt.cas_calls.get() <= OUTBOX_APPEND_CALLS + 1,
        "{} calls",
        rt.gets.get() + rt.cas_calls.get()
    );
    assert_eq!(
        outbox_lines(&rt, &outbox_key("svc1", bucket, Some("xe4"))),
        ["{\"a\":4}"]
    );
}

#[test]
fn inventory_replay_writes_content_addressed_parquet_directly_without_kv() {
    #[derive(Default)]
    struct InvRt {
        puts: RefCell<BTreeMap<String, Vec<u8>>>,
        kv_ops: Cell<u32>,
    }
    impl SetupStores for InvRt {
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
    impl Runtime for InvRt {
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
            NOW_S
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
            self.kv_ops.set(self.kv_ops.get() + 1);
            Ok(None)
        }
        fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
            self.kv_ops.set(self.kv_ops.get() + 1);
            Ok(true)
        }
        fn admin_fos(
            &self,
            request: crate::admin::FosRequest<'_>,
        ) -> Result<crate::admin::FosResponse, String> {
            assert_eq!(request.method, "PUT");
            self.puts
                .borrow_mut()
                .insert(request.key.to_owned(), request.body);
            Ok(crate::admin::FosResponse {
                status: 200,
                body: Vec::new(),
                cdn_cache: None,
                retry_after: None,
            })
        }
    }

    let rt = InvRt::default();
    let svc = crate::ingest::worker::worker_service("global", "us-east-1", "logs", "").unwrap();
    let store = crate::ingest::storage::Store {
        runtime: &rt,
        service: &svc,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: std::time::Instant::now(),
        vcpu_start: 0,
    };
    for _ in 0..2 {
        publish_inventory(
            &store,
            "snap",
            NOW_S,
            &[json!({"snapshot_id":"snap","key":"raw/request/a.zst"})],
        )
        .unwrap();
    }
    assert_eq!(rt.kv_ops.get(), 0);
    let puts = rt.puts.borrow();
    assert_eq!(puts.len(), 1);
    let (key, body) = puts.iter().next().unwrap();
    assert!(
        key.starts_with("processed/ops/storage_inventory/"),
        "unexpected key: {key}"
    );
    assert!(
        key.contains("/window=") && key.ends_with("-n1.parquet"),
        "{key}"
    );
    let decoded = schema::from_parquet(LogKind::StorageInventory, body.clone()).unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0]["snapshot_id"], "snap");
    assert_eq!(decoded[0]["key"], "raw/request/a.zst");
    assert_eq!(decoded[0]["timestamp"], NOW_S * 1000);
}

#[test]
fn read_live_storage_inventory_returns_empty_without_kv_ops() {
    let rt = Rt::on_shield();
    let page = read_live(&rt, "svc1", LogKind::StorageInventory, None, None, None).unwrap();
    assert!(page.rows.is_empty());
    assert!(page.next_cursor.is_none());
    assert!(!page.truncated);
    assert_eq!(rt.gets.get(), 0);

    let paged = read_live(
        &rt,
        "svc1",
        LogKind::StorageInventory,
        None,
        None,
        Some(LIVE_SOURCE_CURSOR),
    )
    .unwrap();
    assert!(paged.rows.is_empty());
    assert!(paged.next_cursor.is_none());
    assert_eq!(rt.gets.get(), 0);
}

#[test]
fn overflow_replay_finishes_remaining_chunks_without_overwriting_a_collision() {
    let rt = Rt::default();
    let first = "a".repeat(OUTBOX_VALUE_CAP - 3);
    let payload = format!("{first}\nxé");
    let bucket = outbox_bucket_start(NOW_S);
    let key = outbox_key("svc1", bucket, Some("xinventory"));
    rt.put_kv(&key, json!({"ndjson":first}));
    append_outbox(&rt, "svc1", "inventory", &payload).unwrap();
    assert_eq!(outbox_lines(&rt, &format!("{key}_1")), ["xé"]);
    let changed = payload.replacen('a', "b", 1);
    assert_eq!(
        append_outbox(&rt, "svc1", "inventory", &changed).unwrap_err(),
        "outbox_key_exists"
    );
    assert_eq!(outbox_lines(&rt, &key), [first]);
}

#[test]
fn oversized_outbox_payload_splits_into_bounded_overflow_keys() {
    let rt = Rt::default();
    let bucket = outbox_bucket_start(NOW_S);
    let line = format!("{{\"row\":\"{}\"}}", "a".repeat(250));
    let lines_per_chunk = (OUTBOX_VALUE_CAP + 1) / (line.len() + 1);
    let total_lines = lines_per_chunk * 2 + 5;
    let payload = vec![line.as_str(); total_lines].join("\n");
    assert!(payload.len() > OUTBOX_VALUE_CAP * 2);

    append_outbox(&rt, "global", "big1", &payload).unwrap();

    let keys = outbox_keys(&rt)
        .into_iter()
        .filter(|k| k.starts_with(&outbox_key("global", bucket, Some("xbig1"))))
        .collect::<Vec<_>>();
    assert!(keys.len() >= 3, "expected >=3 chunks, got {keys:?}");
    let mut recovered = Vec::new();
    for key in &keys {
        let joined = outbox_lines(&rt, key).join("\n");
        assert!(
            joined.len() <= OUTBOX_VALUE_CAP,
            "{key} exceeded cap: {}",
            joined.len()
        );
        recovered.extend(outbox_lines(&rt, key));
    }
    assert_eq!(recovered.len(), total_lines);
}

#[test]
fn dev_telemetry_gate_and_toggle_drop_dev_only_streams_while_preserving_audit_and_cron_runs() {
    let prod_rt = Rt {
        no_dev_telemetry: true,
        ..Default::default()
    };
    assert!(!dev_telemetry_available(&prod_rt));
    assert!(!effective_dev_telemetry(&prod_rt));
    let buf = LogBuffer::new("svc1", "req1");
    write_log(
        &prod_rt,
        &buf,
        WritableLogKind::FosUsage,
        json!({"source": "ingest", "op": "GET", "bucket": "raw", "status_code": 200, "bytes": 10, "duration_ms": 1}),
    );
    write_log(
        &prod_rt,
        &buf,
        WritableLogKind::ApiTelemetry,
        json!({"source": "compute_api", "method": "GET", "path": "/api/admin/state", "status_code": 200, "duration_ms": 2}),
    );
    write_log(
        &prod_rt,
        &buf,
        WritableLogKind::IngestFiles,
        json!({"domain": "request", "raw_key": "k", "raw_bytes": 100, "status": "committed", "rows": 1}),
    );
    write_log(
        &prod_rt,
        &buf,
        WritableLogKind::CronRuns,
        json!({"job": "ingest", "status": "ok", "duration_ms": 5, "items_processed": 1}),
    );
    assert!(!buf.inner.borrow().cache.contains_key(&LogKind::FosUsage));
    assert!(!buf
        .inner
        .borrow()
        .cache
        .contains_key(&LogKind::ApiTelemetry));
    let outbox = buf.inner.borrow().outbox.clone();
    assert_eq!(
        outbox.len(),
        2,
        "ingest_files stays on: it backs Ingestion History"
    );
    assert!(outbox[0].contains("\"kind\":\"ingest_files\""));
    assert!(outbox[1].contains("\"kind\":\"cron_runs\""));

    // When dev_telemetry config is available, admin toggle controls dev-only streams.
    let dev_rt = Rt::on_shield();
    assert!(dev_telemetry_available(&dev_rt));
    api::patch_operational_settings(&dev_rt, &json!({"dev_telemetry_enabled": false})).unwrap();
    assert!(!effective_dev_telemetry(&dev_rt));
    let buf2 = LogBuffer::new("svc1", "req2");
    write_log(
        &dev_rt,
        &buf2,
        WritableLogKind::ApiTelemetry,
        json!({"source": "compute_api", "method": "GET", "path": "/api/admin/state", "status_code": 200, "duration_ms": 2}),
    );
    assert!(!buf2
        .inner
        .borrow()
        .cache
        .contains_key(&LogKind::ApiTelemetry));
    api::patch_operational_settings(&dev_rt, &json!({"dev_telemetry_enabled": true})).unwrap();
    assert!(effective_dev_telemetry(&dev_rt));
    write_log(
        &dev_rt,
        &buf2,
        WritableLogKind::ApiTelemetry,
        json!({"source": "compute_api", "method": "GET", "path": "/api/admin/state", "status_code": 200, "duration_ms": 2}),
    );
    assert_eq!(
        buf2.inner
            .borrow()
            .cache
            .get(&LogKind::ApiTelemetry)
            .map(Vec::len),
        Some(1)
    );
}

#[test]
fn operational_settings_conflict_is_typed_without_changing_its_display() {
    let rt = Rt::default();
    api::patch_operational_settings(&rt, &json!({"flush_max_rows": 750})).unwrap();
    rt.settings_cas_conflict.set(true);

    let conflict =
        api::patch_operational_settings(&rt, &json!({"flush_max_rows": 800})).unwrap_err();
    assert_eq!(conflict, api::OperationalSettingsError::Conflict);
    assert_eq!(conflict.to_string(), "settings_conflict");
}

#[test]
fn operational_settings_validation_error_is_typed_without_changing_its_display() {
    let rt = Rt::default();
    let invalid = api::patch_operational_settings(&rt, &json!([])).unwrap_err();
    assert_eq!(
        invalid,
        api::OperationalSettingsError::Other("settings must be an object".into())
    );
    assert_eq!(invalid.to_string(), "settings must be an object");
}

#[test]
fn harness_labels_must_have_the_documented_shape() {
    for good in [
        "c1-p10-s1",
        "dc-11050100-p10-s1",
        "dc-11050100-p10-s12-pg03-cold",
        "camp-p300-s9-pg112-warm",
        "lt-files",
        "lt-fos-get",
    ] {
        assert_eq!(
            api::sanitize_harness_label(Some(good)).as_deref(),
            Some(good),
            "{good}"
        );
    }
    for bad in [
        "camp-s1",
        "c1-p10",
        "c1-p10-s1x",
        "c1-p-s1",
        "-p10-s1",
        "p10-s1",
        "C1-p10-s1",
        "c1--x-p10-s1",
        "c1-p10-s1-pg3-cold",
        "c1-p10-s1-pg03",
        "c1-p10-s1-pg03-Cold",
        "lt-",
        "lt-Files",
        "bad label!",
        "abcdef",
        &format!("{}-p10-s1", "a".repeat(42)),
    ] {
        assert_eq!(api::sanitize_harness_label(Some(bad)), None, "{bad}");
    }
    assert_eq!(
        api::sanitize_harness_label(Some(" c1-p10-s1 ")).as_deref(),
        Some("c1-p10-s1")
    );
}

#[test]
fn live_read_error_preserves_wire_strings() {
    assert_eq!(
        LiveReadError::SourceChanged.to_string(),
        "live_source_changed"
    );
    assert_eq!(
        LiveReadError::from("invalid_live_source_cursor").to_string(),
        "invalid_live_source_cursor"
    );
}

#[test]
fn parse_outbox_kinds_validates_and_canonicalizes() {
    assert_eq!(
        parse_outbox_kinds("ingest_files,cron_runs,cron_runs").unwrap(),
        vec![LogKind::CronRuns, LogKind::IngestFiles]
    );
    assert_eq!(
        parse_outbox_kinds("storage_inventory,cron_runs").unwrap(),
        vec![LogKind::CronRuns, LogKind::StorageInventory]
    );
    assert_eq!(
        parse_outbox_kinds("cron_runs").unwrap(),
        vec![LogKind::CronRuns]
    );
    for bad in [
        "",
        " ",
        "cron_runs,",
        ",cron_runs",
        "cron_runs,,ingest_files",
        "cron_runs,unknown_kind",
        "fos_usage",
        "cron_runs,fos_usage",
        "admin_audit",
        "api_telemetry",
        "platform_errors",
        "cron_ticks",
        "cron_runs,platform_errors",
    ] {
        assert!(
            parse_outbox_kinds(bad).is_err(),
            "expected error for {bad:?}"
        );
    }
}

#[test]
fn read_live_multi_lists_and_gets_mixed_outbox_buckets_once() {
    let rt = Rt::on_shield();
    let since_ms = 1_700_000_750_000i64;
    for n in 0..4u64 {
        let key = outbox_key("global", 1_700_000_700 + n * 300, None);
        let body = format!(
            "{}\n{}\n{}\n",
            json!({"kind":"cron_runs","timestamp":since_ms + n as i64,"event_id":format!("c{n}")}),
            json!({"kind":"ingest_files","timestamp":since_ms + n as i64,"event_id":format!("i{n}")}),
            json!({"kind":"platform_errors","timestamp":since_ms + n as i64,"event_id":format!("p{n}")}),
        );
        rt.put_kv(&key, json!({"ndjson": body}));
    }
    rt.gets.set(0);
    let page = read_live_multi(
        &rt,
        "global",
        &[
            LogKind::IngestFiles,
            LogKind::CronRuns,
            LogKind::StorageInventory,
        ],
        Some(since_ms),
        Some(MAX_PAGE),
        Some(LIVE_SOURCE_CURSOR),
    )
    .unwrap();
    assert!(page.next_cursor.is_none());
    assert!(!page.truncated);
    // 1 kv_list + 4 bucket GETs — shared across all requested outbox kinds.
    assert_eq!(rt.gets.get(), 5);
    assert_eq!(page.rows_by_kind.len(), 3);
    assert_eq!(
        page.rows_by_kind["cron_runs"]
            .iter()
            .map(|r| r["event_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["c0", "c1", "c2", "c3"]
    );
    assert_eq!(
        page.rows_by_kind["ingest_files"]
            .iter()
            .map(|r| r["event_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["i0", "i1", "i2", "i3"]
    );
    assert!(page.rows_by_kind["storage_inventory"].is_empty());

    // storage_inventory-only multi read performs zero KV ops.
    rt.gets.set(0);
    let inv_only = read_live_multi(
        &rt,
        "global",
        &[LogKind::StorageInventory],
        Some(since_ms),
        Some(MAX_PAGE),
        Some(LIVE_SOURCE_CURSOR),
    )
    .unwrap();
    assert_eq!(rt.gets.get(), 0);
    assert!(inv_only.next_cursor.is_none());
    assert!(!inv_only.truncated);
    assert_eq!(inv_only.rows_by_kind.len(), 1);
    assert!(inv_only.rows_by_kind["storage_inventory"].is_empty());
}

#[test]
fn read_live_multi_pages_prunes_expired_binds_cursor_and_detects_rewrite() {
    let rt = Rt::on_shield();
    let since_ms = 1_700_000_750_000i64;
    let expired = outbox_key("global", 1_700_000_100, None);
    let active = outbox_key("global", 1_700_000_700, None);
    rt.put_kv(
        &expired,
        json!({"ndjson": format!("{}\n", json!({"kind":"cron_runs","timestamp":since_ms,"event_id":"exp"}))}),
    );
    let body = format!(
        "{}\n{}\n{}\n",
        json!({"kind":"cron_runs","timestamp":since_ms + 1,"event_id":"c1"}),
        json!({"kind":"ingest_files","timestamp":since_ms + 2,"event_id":"i1"}),
        json!({"kind":"cron_runs","timestamp":since_ms + 3,"event_id":"c2"}),
    );
    rt.put_kv(&active, json!({"ndjson": body}));

    let kinds = [LogKind::CronRuns, LogKind::IngestFiles];
    rt.gets.set(0);
    let p1 = read_live_multi(
        &rt,
        "global",
        &kinds,
        Some(since_ms),
        Some(2),
        Some(LIVE_SOURCE_CURSOR),
    )
    .unwrap();
    // 1 list + 1 active GET; expired bucket skipped.
    assert_eq!(rt.gets.get(), 2);
    assert_eq!(p1.rows_by_kind["cron_runs"].len(), 1);
    assert_eq!(p1.rows_by_kind["ingest_files"].len(), 1);
    let cursor = p1.next_cursor.expect("continuation cursor");
    assert!(cursor.starts_with("source-multi-v1:"));

    // Reject mismatched kinds, sid, since, or wrong cursor prefix.
    assert!(read_live_multi(
        &rt,
        "global",
        &[LogKind::CronRuns],
        Some(since_ms),
        Some(2),
        Some(&cursor)
    )
    .is_err());
    assert!(read_live_multi(&rt, "other", &kinds, Some(since_ms), Some(2), Some(&cursor)).is_err());
    assert!(read_live_multi(
        &rt,
        "global",
        &kinds,
        Some(since_ms + 1),
        Some(2),
        Some(&cursor)
    )
    .is_err());
    assert!(read_live(
        &rt,
        "global",
        LogKind::CronRuns,
        Some(since_ms),
        Some(2),
        Some(&cursor)
    )
    .is_err());

    // Append-only growth continues cleanly.
    rt.put_kv(
        &active,
        json!({"ndjson": format!("{body}{}\n", json!({"kind":"ingest_files","timestamp":since_ms + 4,"event_id":"i2"}))}),
    );
    let p2 = read_live_multi(
        &rt,
        "global",
        &kinds,
        Some(since_ms),
        Some(5),
        Some(&cursor),
    )
    .unwrap();
    assert!(p2.next_cursor.is_none());
    assert_eq!(
        p2.rows_by_kind["cron_runs"]
            .iter()
            .map(|r| r["event_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["c2"]
    );
    assert_eq!(
        p2.rows_by_kind["ingest_files"]
            .iter()
            .map(|r| r["event_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["i2"]
    );

    // Rewriting verified prefix yields SourceChanged.
    rt.put_kv(
        &active,
        json!({"ndjson": format!("{}\n{body}", json!({"kind":"cron_runs","timestamp":since_ms,"event_id":"rewritten"}))}),
    );
    assert_eq!(
        read_live_multi(
            &rt,
            "global",
            &kinds,
            Some(since_ms),
            Some(2),
            Some(&cursor)
        )
        .unwrap_err(),
        LiveReadError::SourceChanged
    );

    // Flushed bucket is skipped cleanly.
    rt.kv.borrow_mut().remove(&active);
    let flushed = read_live_multi(
        &rt,
        "global",
        &kinds,
        Some(since_ms),
        Some(2),
        Some(&cursor),
    )
    .unwrap();
    assert!(flushed.next_cursor.is_none());
    assert!(flushed.rows_by_kind["cron_runs"].is_empty());
    assert!(flushed.rows_by_kind["ingest_files"].is_empty());
}

fn write_raw_parquet(batch: &arrow_array::RecordBatch) -> Vec<u8> {
    let mut out = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut out, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    out
}

#[test]
fn columnar_compact_round_trips_all_kinds_and_preserves_metadata() {
    use crate::ingest::convert::{Kind, SCHEMA_VERSION};
    use arrow_schema::{DataType, TimeUnit};
    use parquet::basic::{Compression, Encoding, ZstdLevel};

    let zstd = Compression::ZSTD(ZstdLevel::try_new(1).unwrap());
    for kind in LogKind::ALL {
        let cols = schema::columns(kind);
        let row0: Value =
            Value::Object(cols.iter().map(|c| (c.id.to_string(), sample(c))).collect());
        let row1: Value = Value::Object(
            cols.iter()
                .map(|c| {
                    let v = match c.kind {
                        Kind::Utf8 => json!(format!("w-{}", c.id)),
                        Kind::Int64 | Kind::TimestampMs => json!(1_700_000_000_999_i64),
                        Kind::Float64 => json!(2.25),
                        Kind::Bool => json!(false),
                    };
                    (c.id.to_string(), v)
                })
                .collect(),
        );
        let input = schema::to_parquet(kind, &[row0, row1]).unwrap();
        let batches = schema::read_batches(kind, input).unwrap();
        assert_eq!(batches.len(), 1, "{kind:?}");
        let order = [(0u32, 1u32), (0u32, 0u32)];
        let merged = schema::write_merged_batches(kind, &batches, &order).unwrap();
        assert_eq!(
            schema::parquet_row_count(kind, merged.clone()).unwrap(),
            order.len() as u64,
            "{kind:?}"
        );

        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(merged)).unwrap();
        let meta = reader.metadata();
        let kv = meta.file_metadata().key_value_metadata().unwrap();
        assert!(
            kv.iter()
                .any(|p| p.key == "flp_schema" && p.value.as_deref() == Some(SCHEMA_VERSION)),
            "{kind:?} missing flp_schema"
        );
        assert!(
            kv.iter()
                .any(|p| p.key == "ARROW:schema"
                    && p.value.as_deref().is_some_and(|v| !v.is_empty())),
            "{kind:?} missing ARROW:schema"
        );
        let rg = meta.row_group(0);
        for (idx, col) in cols.iter().enumerate() {
            let chunk = rg.column(idx);
            assert_eq!(chunk.compression(), zstd, "{kind:?} {}", col.id);
            assert!(
                chunk.statistics().is_some(),
                "{kind:?} {} missing chunk stats",
                col.id
            );
            assert!(
                chunk.offset_index_offset().is_some() && chunk.offset_index_length().is_some(),
                "{kind:?} {} missing offset index",
                col.id
            );
            if col.id == "timestamp" {
                assert!(
                    chunk
                        .encodings()
                        .any(|e| e == Encoding::DELTA_BINARY_PACKED),
                    "{kind:?} timestamp missing DELTA_BINARY_PACKED"
                );
            }
        }

        let read: Vec<arrow_array::RecordBatch> =
            reader.build().unwrap().map(|b| b.unwrap()).collect();
        assert_eq!(read.len(), 1, "{kind:?}");
        let batch = &read[0];
        assert_eq!(batch.num_rows(), 2, "{kind:?}");
        assert_eq!(batch.num_columns(), cols.len(), "{kind:?}");
        for (idx, col) in cols.iter().enumerate() {
            let arr = batch.column(idx);
            assert_eq!(batch.schema().field(idx).name(), col.id);
            match col.kind {
                Kind::Utf8 => {
                    let s = arr.as_any().downcast_ref::<StringArray>().unwrap();
                    assert_eq!(s.value(0), format!("w-{}", col.id));
                    assert_eq!(s.value(1), format!("v-{}", col.id));
                }
                Kind::Int64 => {
                    let i = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                    assert_eq!(i.value(0), 1_700_000_000_999);
                    assert_eq!(i.value(1), 1_700_000_000_123);
                }
                Kind::TimestampMs => {
                    assert_eq!(
                        batch.schema().field(idx).data_type(),
                        &DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                        "{kind:?} {}",
                        col.id
                    );
                    let ts = arr
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap();
                    assert_eq!(ts.value(0), 1_700_000_000_999);
                    assert_eq!(ts.value(1), 1_700_000_000_123);
                }
                Kind::Float64 => {
                    let f = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                    assert_eq!(f.value(0), 2.25);
                    assert_eq!(f.value(1), 1.5);
                }
                Kind::Bool => {
                    let b = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
                    assert!(!b.value(0));
                    assert!(b.value(1));
                }
            }
        }
    }
}

#[test]
fn columnar_compact_handles_schema_evolution_wrong_types_extra_cols_and_empty_match() {
    use arrow_array::RecordBatch;
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use parquet::basic::Compression;
    use std::sync::Arc;

    let ts_field = || {
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            true,
        )
    };

    // FosUsage schema evolution (missing `harness` in batch 0, populated in batch 1) plus unknown extra column.
    let old_fos = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            ts_field(),
            Field::new("event_id", DataType::Utf8, true),
            Field::new("op", DataType::Utf8, true),
            Field::new("op_count", DataType::Int64, true),
            Field::new("est_cost_usd", DataType::Float64, true),
            Field::new("unknown_extra", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![Some(1000)]).with_timezone("UTC")),
            Arc::new(StringArray::from(vec![Some("e0")])),
            Arc::new(StringArray::from(vec![Some("GET")])),
            Arc::new(Int64Array::from(vec![Some(5)])),
            Arc::new(Float64Array::from(vec![Some(f64::NAN)])),
            Arc::new(StringArray::from(vec![Some("drop-me")])),
        ],
    )
    .unwrap();
    let new_fos = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("harness", DataType::Utf8, true),
            Field::new("op", DataType::Int64, true),
            Field::new("op_count", DataType::Utf8, true),
            Field::new("est_cost_usd", DataType::Float64, true),
            Field::new("event_id", DataType::Utf8, true),
            // Omit UTC timezone on input to verify write_merged_batches restores Some("UTC").
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                true,
            ),
        ])),
        vec![
            Arc::new(StringArray::from(vec![Some("c1-p10-s1")])),
            Arc::new(Int64Array::from(vec![Some(99)])),
            Arc::new(StringArray::from(vec![Some("bad")])),
            Arc::new(Float64Array::from(vec![Some(f64::INFINITY)])),
            Arc::new(StringArray::from(vec![Some("e1")])),
            Arc::new(TimestampMillisecondArray::from(vec![Some(2000)])),
        ],
    )
    .unwrap();

    let mut fos_batches =
        schema::read_batches(LogKind::FosUsage, write_raw_parquet(&old_fos)).unwrap();
    assert!(
        fos_batches[0].column_by_name("unknown_extra").is_none(),
        "unknown extra column must be dropped by projection"
    );
    fos_batches
        .extend(schema::read_batches(LogKind::FosUsage, write_raw_parquet(&new_fos)).unwrap());
    let fos_order = [(0u32, 0u32), (1u32, 0u32)];
    let fos_merged =
        schema::write_merged_batches(LogKind::FosUsage, &fos_batches, &fos_order).unwrap();
    assert_eq!(
        schema::parquet_row_count(LogKind::FosUsage, fos_merged.clone()).unwrap(),
        fos_order.len() as u64
    );

    let fos_reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(fos_merged)).unwrap();
    let fos_rg = fos_reader.metadata().row_group(0);
    let fos_cols = schema::columns(LogKind::FosUsage);
    let absent_idx = fos_cols.iter().position(|c| c.id == "caller").unwrap();
    assert_eq!(
        fos_rg.column(absent_idx).compression(),
        Compression::UNCOMPRESSED
    );
    let fos_out = fos_reader.build().unwrap().next().unwrap().unwrap();
    assert_eq!(
        fos_out
            .schema()
            .field_with_name("timestamp")
            .unwrap()
            .data_type(),
        &DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
    );
    let harness = fos_out
        .column_by_name("harness")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert!(harness.is_null(0));
    assert_eq!(harness.value(1), "c1-p10-s1");
    let op = fos_out
        .column_by_name("op")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(op.value(0), "GET");
    assert!(op.is_null(1), "wrong-typed op must be nulled");
    let op_count = fos_out
        .column_by_name("op_count")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(op_count.value(0), 5);
    assert!(op_count.is_null(1), "wrong-typed op_count must be nulled");
    let est_cost = fos_out
        .column_by_name("est_cost_usd")
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    // Raw f64 preserves NaN and +Inf without JSON conversion.
    assert!(est_cost.value(0).is_nan());
    assert!(est_cost.value(1).is_infinite() && est_cost.value(1).is_sign_positive());

    // CronRuns schema evolution (missing `idle_ticks` in batch 0, populated in batch 1).
    let old_cron = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            ts_field(),
            Field::new("event_id", DataType::Utf8, true),
            Field::new("cron_kind", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![Some(1000)]).with_timezone("UTC")),
            Arc::new(StringArray::from(vec![Some("c0")])),
            Arc::new(StringArray::from(vec![Some("request_ingest")])),
        ],
    )
    .unwrap();
    let new_cron = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            ts_field(),
            Field::new("event_id", DataType::Utf8, true),
            Field::new("idle_ticks", DataType::Int64, true),
        ])),
        vec![
            Arc::new(TimestampMillisecondArray::from(vec![Some(2000)]).with_timezone("UTC")),
            Arc::new(StringArray::from(vec![Some("c1")])),
            Arc::new(Int64Array::from(vec![Some(7)])),
        ],
    )
    .unwrap();
    let mut cron_batches =
        schema::read_batches(LogKind::CronRuns, write_raw_parquet(&old_cron)).unwrap();
    cron_batches
        .extend(schema::read_batches(LogKind::CronRuns, write_raw_parquet(&new_cron)).unwrap());
    let cron_order = [(0u32, 0u32), (1u32, 0u32)];
    let cron_merged =
        schema::write_merged_batches(LogKind::CronRuns, &cron_batches, &cron_order).unwrap();
    assert_eq!(
        schema::parquet_row_count(LogKind::CronRuns, cron_merged.clone()).unwrap(),
        cron_order.len() as u64
    );
    let cron_out = parse_back(cron_merged);
    let idle_ticks = cron_out
        .column_by_name("idle_ticks")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert!(idle_ticks.is_null(0));
    assert_eq!(idle_ticks.value(1), 7);

    // Zero-row merge produces a valid canonical Parquet file with row count 0.
    let empty = schema::write_merged_batches(LogKind::FosUsage, &fos_batches, &[]).unwrap();
    assert_eq!(
        schema::parquet_row_count(LogKind::FosUsage, empty).unwrap(),
        0
    );

    // Zero matching canonical columns is rejected, matching parquet_row_count.
    let unmatched = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("foo", DataType::Utf8, true)])),
        vec![Arc::new(StringArray::from(vec![Some("bar")]))],
    )
    .unwrap();
    let unmatched_bytes = write_raw_parquet(&unmatched);
    assert_eq!(
        schema::read_batches(LogKind::FosUsage, unmatched_bytes.clone()).unwrap_err(),
        "parquet_unreadable"
    );
    assert_eq!(
        schema::parquet_row_count(LogKind::FosUsage, unmatched_bytes).unwrap_err(),
        "parquet_unreadable"
    );
}
