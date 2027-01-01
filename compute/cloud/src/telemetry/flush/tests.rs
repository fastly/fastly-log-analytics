use super::*;
use crate::telemetry::outbox_key;
use crate::{
    admin::{FosResponse, Record},
    setup::SetupStores,
    shell::{CoreCacheEntry, CoreCacheError, KvPage, CACHE_OP_BUDGET},
};
use std::cell::{Cell, RefCell};

const NOW_S: u64 = 1_700_000_100;
const NOW_MIN: u64 = NOW_S / 60;
const SID: &str = "svc1";
const PREFIX: &str = "svc1/processed/ops/";

struct Rt {
    now: Cell<u64>,
    cache: RefCell<BTreeMap<String, CoreCacheEntry>>,
    kv: RefCell<BTreeMap<String, (u64, Value)>>,
    objects: RefCell<BTreeMap<String, Vec<u8>>>,
    lookups: Cell<u32>,
    cache_ops: Cell<u32>,
    calls: Cell<u32>,
    budget: Cell<u32>,
    elapsed_s: Cell<u64>,
    fail_put: Cell<bool>,
    fail_delete: Cell<bool>,
    fail_purge: Cell<bool>,
    fail_lookup: Cell<bool>,
    purges: RefCell<Vec<String>>,
    puts: Cell<u32>,
    fos_requests: RefCell<Vec<String>>,
    /// After this many more clock reads, the clock moves to the given time: a run that crosses a
    /// boundary mid-flight.
    jump: Cell<Option<(u32, u64)>>,
}

impl Rt {
    fn new() -> Self {
        Self {
            now: Cell::new(NOW_S),
            cache: Default::default(),
            kv: Default::default(),
            objects: Default::default(),
            lookups: Cell::new(0),
            cache_ops: Cell::new(0),
            calls: Cell::new(0),
            budget: Cell::new(1000),
            elapsed_s: Cell::new(0),
            fail_put: Cell::new(false),
            fail_delete: Cell::new(false),
            fail_purge: Cell::new(false),
            fail_lookup: Cell::new(false),
            purges: Default::default(),
            puts: Cell::new(0),
            fos_requests: Default::default(),
            jump: Cell::new(None),
        }
    }
    fn charge(&self) {
        self.calls.set(self.calls.get() + 1);
    }
    /// Counts a Core Cache operation and refuses it past the per-execution budget, as
    /// `FastlyRuntime` does.
    fn cache_op(&self) -> Result<(), CoreCacheError> {
        let used = self.cache_ops.get();
        assert!(
            used < CACHE_OP_BUDGET,
            "an execution exceeded the cache-op budget"
        );
        self.cache_ops.set(used + 1);
        Ok(())
    }
    fn put_kv(&self, key: &str, value: Value) {
        self.kv.borrow_mut().insert(key.into(), (1, value));
    }
    fn bump(&self, key: &str) {
        if let Some((g, _)) = self.kv.borrow_mut().get_mut(key) {
            *g += 1;
        }
    }
    fn get_kv(&self, key: &str) -> Option<Value> {
        self.kv.borrow().get(key).map(|(_, v)| v.clone())
    }
    fn cursor(&self) -> Cursor {
        serde_json::from_value(self.get_kv("logs:cursor:svc1").unwrap()).unwrap()
    }
    fn bucket(&self, kind: LogKind, sid: &str, minute: u64, shard: u32, rows: &[Value]) {
        let body: String = rows.iter().map(|r| format!("{r}\n")).collect();
        let meta = json!({"count": rows.len()}).to_string().into_bytes();
        self.cache.borrow_mut().insert(
            bucket_key(kind, sid, minute, shard),
            (body.into_bytes(), meta),
        );
    }
    fn set_cursor(&self, scan_min: u64) {
        self.put_kv(
            "logs:cursor:svc1",
            json!({"scan_min": scan_min, "cache_min": scan_min, "global_end": 0}),
        );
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
    fn config(&self, _: &str) -> Result<Option<String>, String> {
        Ok(None)
    }
    fn secret(&self, _: &str) -> Result<Option<String>, String> {
        Ok(None)
    }
    fn random(&self) -> Result<[u8; 32], String> {
        Ok([7; 32])
    }
    fn now(&self) -> u64 {
        match self.jump.get() {
            Some((0, next)) => {
                self.now.set(next);
                self.jump.set(None);
            }
            Some((reads, next)) => self.jump.set(Some((reads - 1, next))),
            None => {}
        }
        self.now.get()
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
    fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
        self.charge();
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
        self.charge();
        let mut kv = self.kv.borrow_mut();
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
    fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
        self.charge();
        self.fos_requests.borrow_mut().push(format!(
            "{} {} {} {} q={:?} ak={} sk={} body={} timeout={:?} limit={} md5={:?}",
            request.method,
            request.region,
            request.bucket,
            request.key,
            request.query,
            request.access_key,
            request.secret_key,
            request.body.len(),
            request.timeout,
            request.response_limit,
            request.content_md5,
        ));
        if request.method == "PUT" {
            self.puts.set(self.puts.get() + 1);
            if self.fail_put.get() {
                return Ok(FosResponse {
                    status: 503,
                    body: vec![],
                    cdn_cache: None,
                    retry_after: None,
                });
            }
            self.objects
                .borrow_mut()
                .insert(request.key.into(), request.body);
        } else if request.method == "HEAD" {
            let status = if self.objects.borrow().contains_key(request.key) {
                200
            } else {
                404
            };
            return Ok(FosResponse {
                status,
                body: vec![],
                cdn_cache: None,
                retry_after: None,
            });
        } else if request.method == "DELETE" {
            self.objects.borrow_mut().remove(request.key);
        } else if request.method == "POST" && request.query == "delete" {
            let body = String::from_utf8_lossy(&request.body);
            let mut objects = self.objects.borrow_mut();
            let mut out = String::from("<DeleteResult>");
            for chunk in body.split("<Key>").skip(1) {
                if let Some((k, _)) = chunk.split_once("</Key>") {
                    objects.remove(k);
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
        Ok(FosResponse {
            status: 200,
            body: vec![],
            cdn_cache: None,
            retry_after: None,
        })
    }
    fn admin_remaining_calls(&self) -> u32 {
        self.budget.get().saturating_sub(self.calls.get())
    }
    fn admin_elapsed(&self, _: Instant) -> Duration {
        Duration::from_secs(self.elapsed_s.get())
    }
    fn cache_ops(&self) -> u32 {
        self.cache_ops.get()
    }
    fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
        self.cache_op()?;
        self.lookups.set(self.lookups.get() + 1);
        if self.fail_lookup.get() {
            return Err(CoreCacheError::PurgeRateLimited);
        }
        Ok(self.cache.borrow().get(key).cloned())
    }
    fn core_cache_replace(
        &self,
        key: &str,
        _: &[&str],
        _: Duration,
        update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
    ) -> Result<(), CoreCacheError> {
        self.cache_op()?;
        let prev = self.cache.borrow().get(key).cloned();
        let next = update(prev);
        self.cache.borrow_mut().insert(key.into(), next);
        Ok(())
    }
    fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
        self.cache_op()?;
        if self.fail_purge.get() {
            return Err(CoreCacheError::PurgeRateLimited);
        }
        self.purges.borrow_mut().push(surrogate.into());
        Ok(())
    }
    fn kv_list(&self, prefix: &str, cursor: Option<&str>, limit: u32) -> Result<KvPage, String> {
        self.charge();
        let kv = self.kv.borrow();
        Ok(KvPage::from_sorted_keys(
            kv.keys().cloned(),
            prefix,
            cursor,
            limit,
        ))
    }
    fn kv_delete(&self, key: &str) -> Result<(), String> {
        self.charge();
        if self.fail_delete.get() && !key.starts_with("logs:") {
            return Err("delete_failed".into());
        }
        self.kv.borrow_mut().remove(key);
        Ok(())
    }
}

fn target() -> FlushTarget<'static> {
    FlushTarget {
        region: "us-east",
        bucket: "b",
        access_key: "ak",
        secret_key: "sk",
        ops_prefix: PREFIX,
    }
}

fn row(ts_s: u64, id: &str) -> Value {
    json!({"timestamp": ts_s * 1000, "event_id": id, "service_id": SID, "severity": "info",
           "method": "GET", "status_code": 200})
}

fn run(rt: &Rt, manual: bool) -> FlushReport {
    rt.cache_ops.set(0);
    log_flush(
        rt,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        manual,
        Instant::now(),
    )
    .unwrap()
}

fn run_err(rt: &Rt) -> String {
    rt.cache_ops.set(0);
    log_flush(
        rt,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
    )
    .unwrap_err()
}

/// An outbox key in a bucket the flush treats as closed.
fn q(id: &str) -> String {
    outbox_key(
        SID,
        outbox_bucket_start(NOW_S) - 2 * OUTBOX_BUCKET_S,
        Some(id),
    )
}

fn seed_api(rt: &Rt, minute: u64, ids: &[&str]) {
    let rows: Vec<Value> = ids.iter().map(|id| row(minute * 60, id)).collect();
    rt.bucket(LogKind::ApiTelemetry, SID, minute, 0, &rows);
}

fn string_rows(rt: &Rt, kind: &str) -> Vec<Value> {
    use arrow_array::{Array, StringArray};
    use bytes::Bytes;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let mut out = Vec::new();
    for (key, body) in rt.objects.borrow().iter() {
        if !key.contains(&format!("/{kind}/")) {
            continue;
        }
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(body.clone()))
            .unwrap()
            .build()
            .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let schema = batch.schema();
            for i in 0..batch.num_rows() {
                let mut map = serde_json::Map::new();
                for (c, field) in schema.fields().iter().enumerate() {
                    if let Some(s) = batch.column(c).as_any().downcast_ref::<StringArray>() {
                        if !s.is_null(i) {
                            map.insert(field.name().clone(), s.value(i).into());
                        }
                    }
                }
                out.push(Value::Object(map));
            }
        }
    }
    out
}

#[test]
fn scan_checks_only_new_closed_minutes_and_checkpoints_once() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    seed_api(&rt, NOW_MIN - 3, &["a", "b"]);
    seed_api(&rt, NOW_MIN - 1, &["open"]);
    seed_api(&rt, NOW_MIN, &["current"]);
    let report = run(&rt, false);
    assert_eq!(report.status, FlushStatus::NotDue);
    assert_eq!(report.lookups, 2 * 12);
    let cursor = rt.cursor();
    assert_eq!(cursor.scan_min, NOW_MIN - 2);
    assert_eq!(cursor.pending.rows, 2);
    assert_eq!(cursor.pending.nonempty.len(), 1);
    assert_eq!(rt.puts.get(), 0);
}

#[test]
fn long_outage_scans_whole_minutes_within_the_cache_op_budget() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 360);
    let report = run(&rt, false);
    assert_eq!(report.lookups, 4 * 12);
    assert_eq!(report.scanned_minutes, 4);
    assert!(rt.cache_ops.get() <= CACHE_OP_BUDGET - FLUSH_CACHE_RESERVE);
    assert_eq!(rt.cursor().scan_min, NOW_MIN - 356);
    assert_eq!(rt.cursor().cache_min, NOW_MIN - 356);
    run(&rt, false);
    assert_eq!(rt.cursor().scan_min, NOW_MIN - 352);
}

#[test]
fn a_due_flush_reserves_cache_reads_only_for_already_pending_buckets() {
    let rt = Rt::new();
    seed_api(&rt, NOW_MIN - 359, &["a"]);
    rt.put_kv(
        "logs:cursor:svc1",
        json!({"scan_min": NOW_MIN - 358, "cache_min": NOW_MIN - 360, "global_end": 0,
               "pending": {"rows": 1, "oldest_min": NOW_MIN - 359,
                           "nonempty": [["api_telemetry", NOW_MIN - 359, 0, 1, SID]]}}),
    );
    let report = run(&rt, false);
    assert_eq!(report.status, FlushStatus::Committed);
    assert_eq!(report.scanned_minutes, 4);
    assert_eq!(string_rows(&rt, "api_telemetry").len(), 1);
}

#[test]
fn a_due_flush_with_many_pending_buckets_stays_within_the_soft_cache_op_budget() {
    let rt = Rt::new();
    let entries: Vec<Value> = (0..80u64)
        .map(|i| {
            let minute = NOW_MIN - 200 + i;
            seed_api(&rt, minute, &[&format!("r{i}")]);
            json!(["api_telemetry", minute, 0, 1, SID])
        })
        .collect();
    rt.put_kv(
        "logs:cursor:svc1",
        json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 200, "global_end": 0,
               "pending": {"rows": 80, "oldest_min": NOW_MIN - 200, "nonempty": entries}}),
    );
    // The `/_flush` probe's schedule claim precedes the flush in the same execution.
    rt.cache_ops.set(1);
    let report = log_flush(
        &rt,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(report.status, FlushStatus::Committed);
    assert!(
        rt.cache_ops.get() <= 56,
        "flush used {} of the 56-op soft budget",
        rt.cache_ops.get()
    );
}

#[test]
fn a_fresh_cursor_looks_back_only_as_far_as_live_reads() {
    let rt = Rt::new();
    seed_api(&rt, NOW_MIN - 2 - MAX_SCAN_MIN, &["old"]);
    seed_api(&rt, NOW_MIN - 1 - MAX_SCAN_MIN, &["kept"]);
    for _ in 0..40 {
        run(&rt, true);
    }
    let ids: Vec<Value> = string_rows(&rt, "api_telemetry")
        .into_iter()
        .map(|row| row["event_id"].clone())
        .collect();
    assert_eq!(ids, vec![json!("kept")]);
}

#[test]
fn scan_stops_at_the_pending_entry_cap() {
    let rt = Rt::new();
    let start = NOW_MIN - 360;
    let entries: Vec<Value> = (0..MAX_PENDING_ENTRIES as u64 - 2)
        .map(|_| json!(["api_telemetry", NOW_MIN - 3, 0, 0, SID]))
        .collect();
    rt.put_kv(
        "logs:cursor:svc1",
        json!({"scan_min": start, "cache_min": start, "global_end": 0, "last_flush_s": NOW_S,
               "pending": {"nonempty": entries}}),
    );
    for shard in 0..4 {
        rt.bucket(LogKind::ApiTelemetry, SID, start + 1, shard, &[row(0, "a")]);
    }
    run(&rt, false);
    let cursor = rt.cursor();
    assert_eq!(cursor.scan_min, start + 1);
    assert_eq!(cursor.pending.nonempty.len(), MAX_PENDING_ENTRIES + 2);
    let lookups = run(&rt, false).lookups;
    assert_eq!(lookups, 0);
    assert_eq!(rt.cursor().scan_min, start + 1);
}

#[test]
fn expired_minutes_are_skipped_and_reported_in_the_next_flush() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 1540);
    let report = run(&rt, false);
    assert_eq!(report.lookups, 4 * 12);
    assert_eq!(rt.cursor().expired, 99);
    assert_eq!(rt.cursor().scan_min, NOW_MIN - 1440 + 3);

    let mut cursor = rt.get_kv("logs:cursor:svc1").unwrap();
    cursor["scan_min"] = (NOW_MIN - 4).into();
    rt.put_kv("logs:cursor:svc1", cursor);
    seed_api(&rt, NOW_MIN - 3, &["x"]);
    run(&rt, true);
    let errors = string_rows(&rt, "platform_errors");
    assert!(errors.iter().any(|r| r["code"] == "log_scan_expired"));
}

#[test]
fn due_rules_gate_flush_without_fos_calls() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    seed_api(&rt, NOW_MIN - 3, &["a"]);
    assert_eq!(run(&rt, false).status, FlushStatus::NotDue);
    assert_eq!(rt.puts.get(), 0);

    let settings = OperationalLogSettings {
        flush_max_rows: 50,
        ..Default::default()
    };
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    let ids: Vec<String> = (0..60).map(|i| format!("e{i:02}")).collect();
    let rows: Vec<Value> = ids.iter().map(|id| row((NOW_MIN - 3) * 60, id)).collect();
    rt.bucket(LogKind::ApiTelemetry, SID, NOW_MIN - 3, 0, &rows);
    let set_last_flush = |ago: u64| {
        let mut cursor = rt.get_kv("logs:cursor:svc1").unwrap();
        cursor["last_flush_s"] = (NOW_S - ago).into();
        rt.put_kv("logs:cursor:svc1", cursor);
    };
    set_last_flush(100);
    let early = log_flush(&rt, SID, Some(&target()), &settings, false, Instant::now()).unwrap();
    assert_eq!(
        early.status,
        FlushStatus::NotDue,
        "the 5-minute floor holds"
    );
    set_last_flush(400);
    let report = log_flush(&rt, SID, Some(&target()), &settings, false, Instant::now()).unwrap();
    assert_eq!(report.status, FlushStatus::Committed);
    assert_eq!(report.rows, 60);
    let keys: Vec<String> = rt.objects.borrow().keys().cloned().collect();
    assert_eq!(keys.len(), 1);
    assert!(keys[0].starts_with("svc1/processed/ops/api_telemetry/year=2023/month=11/day=14/hour="));
    assert!(keys[0].contains("window=") && keys[0].ends_with("-n60.parquet"));

    let rt = Rt::new();
    rt.put_kv(
        "logs:cursor:svc1",
        json!({"scan_min": NOW_MIN - 4, "cache_min": NOW_MIN - 4, "last_flush_s": NOW_S - 10}),
    );
    seed_api(&rt, NOW_MIN - 3, &["a"]);
    assert_eq!(
        run(&rt, true).status,
        FlushStatus::Committed,
        "manual ignores the floor"
    );
}

#[test]
fn manifest_is_deterministic_and_reused_after_a_failed_put() {
    let a = Rt::new();
    let b = Rt::new();
    for rt in [&a, &b] {
        rt.set_cursor(NOW_MIN - 4);
        seed_api(rt, NOW_MIN - 3, &["a", "b"]);
        run(rt, true);
    }
    assert_eq!(*a.objects.borrow(), *b.objects.borrow());
    assert_eq!(a.objects.borrow().len(), 1);

    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    seed_api(&rt, NOW_MIN - 3, &["a", "b"]);
    rt.fail_put.set(true);
    run_err(&rt);
    let cursor = rt.get_kv("logs:cursor:svc1").unwrap();
    let txn = cursor["active_txn"].clone();
    assert!(txn.is_object(), "active_txn embedded in cursor");
    assert_eq!(rt.cursor().txn_id, "", "cursor commit not yet applied");
    assert_eq!(
        rt.cursor().pending.rows,
        2,
        "scan saved alongside active_txn"
    );
    rt.fail_put.set(false);
    assert_eq!(run(&rt, true).status, FlushStatus::Committed);
    let after = rt.get_kv("logs:cursor:svc1").unwrap();
    assert!(after.get("active_txn").is_none());
    assert_eq!(after["lease_expires_at"], 0);
    assert_eq!(rt.cursor().txn_id, txn["txn_id"]);
    assert_eq!(
        rt.objects.borrow().keys().next().unwrap(),
        txn["outputs"][0].as_str().unwrap()
    );
}

#[test]
fn fresh_flush_prepares_groups_once_and_resume_keeps_exact_outputs() {
    let seed = |rt: &Rt| {
        rt.set_cursor(NOW_MIN - 4);
        seed_api(rt, NOW_MIN - 3, &["duplicate", "duplicate", "later"]);
        let earlier_hour = (NOW_MIN / 60 - 1) * 3600;
        let mut rows = vec![
            json!({"kind":"cron_runs","timestamp":earlier_hour * 1000,"event_id":"earlier","service_id":SID}),
            json!({"kind":"cron_runs","timestamp":NOW_S * 1000,"event_id":"later-hour","service_id":SID}),
        ];
        for i in 0..3 {
            rows.push(json!({"kind":"cron_ticks","timestamp":(earlier_hour+i)*1000,
                "event_id":format!("idle-{i}"),"service_id":SID,"outcome":"idle","trigger":"clock","duration_ms":2}));
        }
        let ndjson: String = rows.iter().map(|row| format!("{row}\n")).collect();
        rt.put_kv(&q("mixed"), json!({"ndjson":ndjson}));
    };
    let direct = Rt::new();
    seed(&direct);
    BUILD_FILES_CALLS.with(|calls| calls.set(0));
    assert_eq!(run(&direct, true).status, FlushStatus::Committed);
    assert_eq!(BUILD_FILES_CALLS.with(|calls| calls.get()), 1);
    assert_eq!(string_rows(&direct, "api_telemetry").len(), 2);
    assert_eq!(string_rows(&direct, "cron_runs").len(), 2);
    assert_eq!(string_rows(&direct, "cron_ticks").len(), 1);

    let resumed = Rt::new();
    seed(&resumed);
    resumed.fail_put.set(true);
    BUILD_FILES_CALLS.with(|calls| calls.set(0));
    assert_eq!(run_err(&resumed), "object_put_failed:503");
    assert_eq!(BUILD_FILES_CALLS.with(|calls| calls.get()), 1);
    let txn = resumed.get_kv("logs:cursor:svc1").unwrap()["active_txn"].clone();
    assert!(txn.is_object());
    assert_eq!(resumed.puts.get(), 1);
    resumed.fail_put.set(false);
    assert_eq!(run(&resumed, true).status, FlushStatus::Committed);
    assert_eq!(BUILD_FILES_CALLS.with(|calls| calls.get()), 2);
    assert_eq!(resumed.cursor().txn_id, txn["txn_id"]);
    assert_eq!(*resumed.objects.borrow(), *direct.objects.borrow());
    let keys: Vec<String> = resumed.objects.borrow().keys().cloned().collect();
    let mut outputs: Vec<String> = serde_json::from_value(txn["outputs"].clone()).unwrap();
    outputs.sort();
    assert_eq!(keys, outputs);
}

#[test]
fn held_lease_is_busy_and_stale_commit_is_fenced() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    seed_api(&rt, NOW_MIN - 3, &["a"]);
    rt.put_kv(
        "logs:cursor:svc1",
        json!({
            "scan_min": NOW_MIN - 4,
            "cache_min": NOW_MIN - 4,
            "lease_expires_at": NOW_S + 60,
            "active_txn": {"txn_id": "other"},
        }),
    );
    assert_eq!(run(&rt, true).status, FlushStatus::Busy);
    assert_eq!(rt.puts.get(), 0);

    rt.set_cursor(NOW_MIN - 4);
    rt.fail_put.set(true);
    run_err(&rt);
    let (stale_gen, stale_val) = rt.kv.borrow()["logs:cursor:svc1"].clone();
    let stale_gen_s = stale_gen.to_string();
    let stale_txn: PendingTxn = serde_json::from_value(stale_val["active_txn"].clone()).unwrap();
    rt.fail_put.set(false);
    assert_eq!(run(&rt, true).status, FlushStatus::Committed);

    let committed = rt
        .admin_cas(
            "logs:cursor:svc1",
            Some(&stale_gen_s),
            &to_value(&build_next_cursor(&rt.cursor(), &stale_txn, NOW_S)),
        )
        .unwrap();
    assert!(!committed, "a stale generation can never commit");
    assert!(rt.cursor().active_txn.is_none());
}

#[test]
fn commit_then_crash_before_gc_does_not_duplicate_rows() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    rt.put_kv(
        &q("aa"),
        json!({"ndjson": json!({"kind":"cron_runs","timestamp":1_700_000_000_000i64,"event_id":"r1","service_id":SID,"severity":"info","cron_kind":"request_ingest"}).to_string()}),
    );
    rt.fail_delete.set(true);
    assert!(run_err(&rt).contains("delete_failed"));
    let txn = rt.get_kv("logs:cursor:svc1").unwrap()["active_txn"]["txn_id"].clone();
    assert!(
        rt.get_kv(&q("aa")).is_some(),
        "outbox key still present after failed delete"
    );
    let files = rt.objects.borrow().len();
    rt.fail_delete.set(false);
    let report = run(&rt, true);
    assert_eq!(report.rows, 0);
    assert_eq!(rt.get_kv(&q("aa")), None);
    assert_eq!(rt.objects.borrow().len(), files, "no second file");
    let after = rt.get_kv("logs:cursor:svc1").unwrap();
    assert!(after.get("active_txn").is_none());
    assert_eq!(after["txn_id"], txn, "step 6 committed the txn id");
}

#[test]
fn flush_archives_only_current_service_batches() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    let row = |id: &str| json!({"ndjson": json!({"kind":"cron_runs","timestamp":1_700_000_000_000i64,"event_id":id,"service_id":SID,"severity":"info","cron_kind":"request_ingest"}).to_string()});
    let legacy = format!("logq:{SID}:{:013}-old", (NOW_S - 86_400) * 1000);
    let batch = outbox_key(SID, outbox_bucket_start(NOW_S) - 2 * OUTBOX_BUCKET_S, None);
    rt.put_kv(&batch, row("batch"));
    let other = outbox_key(
        "othersvc",
        outbox_bucket_start(NOW_S) - 2 * OUTBOX_BUCKET_S,
        None,
    );
    rt.put_kv(&legacy, row("legacy"));
    rt.put_kv(&other, row("other"));
    assert_eq!(run(&rt, true).status, FlushStatus::Committed);
    let runs = string_rows(&rt, "cron_runs");
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["event_id"], "batch");
    assert_eq!(rt.get_kv(&batch), None);
    assert!(rt.get_kv(&legacy).is_some());
    assert_eq!(outbox_bucket(&legacy, SID), None);
    assert!(
        rt.get_kv(&other).is_some(),
        "another service's outbox is left alone"
    );
}

#[test]
fn wall_time_stop_leaves_manifest_uncommitted_and_resumes() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    seed_api(&rt, NOW_MIN - 3, &["a"]);
    rt.elapsed_s.set(41);
    assert_eq!(run(&rt, true).status, FlushStatus::Stopped);
    assert_eq!(rt.puts.get(), 0);
    let stopped = rt.get_kv("logs:cursor:svc1").unwrap();
    assert!(stopped["active_txn"].is_object());
    assert_eq!(
        stopped["lease_expires_at"], 0,
        "wall-stop persists active_txn with no held lease so next tick resumes immediately"
    );
    assert!(stopped.get("lease_owner").is_none());
    rt.elapsed_s.set(0);
    assert_eq!(run(&rt, true).status, FlushStatus::Committed);
    assert_eq!(rt.puts.get(), 1);
}

#[test]
fn budget_admission_defers_and_splits_large_backlogs() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    seed_api(&rt, NOW_MIN - 3, &["a"]);
    rt.budget.set(10);
    assert_eq!(run(&rt, true).status, FlushStatus::Deferred);
    assert_eq!(rt.puts.get(), 0);

    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    for i in 0..40u64 {
        let line = json!({"kind":"ingest_files","timestamp":1_700_000_000_000i64 + i as i64,
                          "event_id":format!("f{i}"),"service_id":SID,"severity":"info","raw_key":"k"});
        rt.put_kv(&q(&format!("{i:02}")), json!({"ndjson": line.to_string()}));
    }
    rt.budget.set(rt.calls.get() + 32);
    run(&rt, true);
    let left = rt
        .kv
        .borrow()
        .keys()
        .filter(|k| k.starts_with("logq_"))
        .count();
    assert!(
        left > 0 && left < 40,
        "a bounded transaction drained part: {left}"
    );
    assert!(rt.calls.get() <= 32);
}

#[test]
fn a_flush_crossing_an_hour_mid_run_stays_within_budget() {
    // The flush starts in the last second of an hour and its clock reads the next hour later on.
    // Its warning row must land in the file group it was budgeted for, or the extra PUT takes
    // calls the rest of the transaction was promised.
    let start = 1_700_002_799;
    let next_hour_ms = (start + 1) * 1000;
    let flush = |budget: u32, jump: Option<(u32, u64)>| {
        let rt = Rt::new();
        rt.now.set(start);
        rt.jump.set(jump);
        // The expired minute makes a platform_errors warning row stamped with the flush time.
        rt.put_kv(
            "logs:cursor:svc1",
            json!({"scan_min": start / 60 - 4, "cache_min": start / 60 - 4, "global_end": 0,
                   "expired": 1}),
        );
        for i in 0..24u64 {
            let rows: String = [
                json!({"kind": "platform_errors", "timestamp": next_hour_ms + i,
                       "event_id": format!("e{i}"), "service_id": SID, "severity": "error",
                       "code": "x", "message": "m"}),
                json!({"kind": "ingest_files", "timestamp": next_hour_ms + i,
                       "event_id": format!("f{i}"), "service_id": SID, "severity": "info",
                       "raw_key": "k"}),
            ]
            .iter()
            .map(|row| format!("{row}\n"))
            .collect();
            rt.put_kv(
                &outbox_key(
                    SID,
                    outbox_bucket_start(start) - 2 * OUTBOX_BUCKET_S,
                    Some(&format!("{i:02}")),
                ),
                json!({"ndjson": rows}),
            );
        }
        rt.budget.set(budget);
        let report = run(&rt, true);
        assert!(
            rt.calls.get() <= budget,
            "budget {budget}: {}",
            rt.calls.get()
        );
        (report.status, rt.calls.get(), rt.puts.get())
    };
    for budget in 22..48 {
        let steady = flush(budget, None);
        assert_eq!(steady.0, FlushStatus::Committed, "budget {budget}");
        for reads in 1..6 {
            let jumped = flush(budget, Some((reads, start + 1)));
            if reads <= 2 {
                // Jumping before `scan` reads an extra minute (+12 cache ops), which can keep
                // outbox draining below the burst cap while still keeping the same file groups.
                assert_eq!(
                    (jumped.0, jumped.2),
                    (steady.0, steady.2),
                    "budget {budget}, clock moved after {reads} reads"
                );
                assert!(
                    jumped.1 <= steady.1,
                    "budget {budget}, clock moved after {reads} reads: {} > {}",
                    jumped.1,
                    steady.1
                );
            } else {
                assert_eq!(
                    jumped, steady,
                    "budget {budget}, clock moved after {reads} reads"
                );
            }
        }
    }
}

#[test]
fn file_put_and_delete_send_fixed_fos_requests() {
    let rt = Rt::new();
    let target = FlushTarget {
        region: "us-east",
        bucket: "b",
        access_key: "ak",
        secret_key: "sk",
        ops_prefix: PREFIX,
    };
    put_file(&rt, &target, "k1", vec![1, 2, 3]).unwrap();
    delete_file(&rt, &target, "k1").unwrap();
    assert_eq!(
        *rt.fos_requests.borrow(),
        [
            "PUT us-east b k1 q=\"\" ak=ak sk=sk body=3 timeout=30s limit=2097152 md5=None",
            "DELETE us-east b k1 q=\"\" ak=ak sk=sk body=0 timeout=30s limit=2097152 md5=None",
        ]
    );
}

#[test]
fn build_files_orders_rows_by_time_then_event_id_and_keeps_the_first_duplicate() {
    let at = |ms: i64, id: Option<&str>, n: u64| {
        let mut row = json!({"timestamp": 1_700_000_000_000i64 + ms, "n": n});
        if let Some(id) = id {
            row["event_id"] = json!(id);
        }
        (LogKind::CronRuns, row)
    };
    let files = build_files(
        PREFIX,
        0,
        "t",
        true,
        vec![
            at(2, Some("b"), 0),
            at(1, Some("z"), 1),
            at(2, Some("a"), 2),
            at(0, Some("c"), 3),
            at(2, Some("a"), 4),
            at(1, None, 5),
            at(1, Some(""), 6),
            at(3, Some("z"), 7),
        ],
    );
    assert_eq!(files.len(), 1);
    let order: Vec<u64> = files[0]
        .2
        .iter()
        .map(|row| row["n"].as_u64().unwrap())
        .collect();
    assert_eq!(order, [3, 5, 1, 2, 0]);
}

#[test]
fn idle_ticks_roll_up_into_one_row() {
    let rows: Vec<Value> = (0..5)
        .map(|i| {
            json!({"timestamp": 1_700_000_000_000i64 + i * 1000, "event_id": format!("t{i}"),
                   "outcome": "idle", "trigger": "clock", "duration_ms": 2, "service_id": SID})
        })
        .collect();
    let merged = rollup_idle_ticks(rows.clone());
    assert_eq!(merged.len(), 1);
    assert_eq!(merged[0]["ticks_count"], 5);
    assert_eq!(merged[0]["trigger"], "idle_rollup");
    assert_eq!(merged[0]["duration_ms"], 10);
    let kept = build_files(
        PREFIX,
        0,
        "t",
        true,
        vec![
            (LogKind::CronTicks, rows[0].clone()),
            (LogKind::CronTicks, rows[1].clone()),
        ],
    );
    assert_eq!(kept[0].2.len(), 2, "log_idle_ticks keeps every row");
    let mut mixed = rows;
    mixed.insert(
        2,
        json!({"timestamp": 1_700_000_002_500i64, "event_id": "busy", "outcome": "active"}),
    );
    assert_eq!(rollup_idle_ticks(mixed).len(), 3);
}

#[test]
fn audit_drains_and_outbox_trims_with_stable_indexes() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    let outbox: Vec<Value> = (0..60)
        .map(|i| json!({"actor": "a", "at": 1_700_000_000 + i, "event": "e", "config_version": 1}))
        .collect();
    seed_api(&rt, NOW_MIN - 3, &["a"]);
    rt.put_kv(
        "svc:svc1",
        json!({"service_id": SID, "_audit_outbox": outbox}),
    );
    rt.put_kv(
        "audit:00000000000000000000",
        json!({"time": 1_700_000_000u64, "actor": "u", "action": "login"}),
    );
    assert_eq!(run(&rt, true).status, FlushStatus::Committed);
    assert_eq!(string_rows(&rt, "admin_audit").len(), 61);
    let svc = rt.get_kv("svc:svc1").unwrap();
    assert_eq!(
        svc["_audit_outbox"].as_array().unwrap().len(),
        SVC_OUTBOX_KEEP
    );
    assert_eq!(svc["_audit_outbox_base"], 10);
    let cursor = rt.cursor();
    assert_eq!(cursor.svc_outbox_archived, 60);
    assert_eq!(cursor.audit_seq, Some(0));

    let before = rt.objects.borrow().len();
    run(&rt, true);
    assert_eq!(
        rt.objects.borrow().len(),
        before,
        "nothing re-archived after the trim"
    );
}

#[test]
fn audit_key_gc_requires_archived_old_and_keeps_newest_fifty() {
    let rt = Rt::new();
    for seq in 1..=61u64 {
        rt.put_kv(
            &format!("audit:{seq:020}"),
            json!({"time": NOW_S - 400 * 86_400}),
        );
    }
    assert_eq!(
        audit_key_gc(&rt, Some(5), 365, 0).unwrap(),
        5,
        "only archived keys"
    );
    assert_eq!(audit_key_gc(&rt, None, 365, 0).unwrap(), 0);
    assert_eq!(
        audit_key_gc(&rt, Some(100), 365, 0).unwrap(),
        6,
        "newest 50 stay"
    );
    let left = rt
        .kv
        .borrow()
        .keys()
        .filter(|k| k.starts_with("audit:"))
        .count();
    assert_eq!(left, AUDIT_KEEP);

    let rt = Rt::new();
    for seq in 1..=60u64 {
        rt.put_kv(
            &format!("audit:{seq:020}"),
            json!({"time": NOW_S - 10 * 86_400}),
        );
    }
    assert_eq!(
        audit_key_gc(&rt, Some(100), 365, 0).unwrap(),
        0,
        "younger than retention"
    );
}

#[test]
fn nothing_is_written_before_provisioning() {
    let rt = Rt::new();
    seed_api(&rt, NOW_MIN - 3, &["a"]);
    let report = log_flush(&rt, SID, None, &Default::default(), true, Instant::now()).unwrap();
    assert_eq!(report.status, FlushStatus::Unprovisioned);
    assert_eq!(rt.calls.get(), 0);
    assert!(rt.kv.borrow().is_empty());
}

#[test]
fn first_flush_drains_global_buckets_and_deep_outbox_warns() {
    let rt = Rt::new();
    rt.bucket(
        LogKind::ApiTelemetry,
        "global",
        NOW_MIN - 10,
        1,
        &[row((NOW_MIN - 10) * 60, "g1")],
    );
    for _ in 0..50 {
        run(&rt, true);
    }
    assert_eq!(string_rows(&rt, "api_telemetry").len(), 1);

    let txn = PendingTxn {
        notes: Notes {
            outbox_depth: 10_001,
            ..Default::default()
        },
        start_min: NOW_MIN,
        ..Default::default()
    };
    let rows = note_rows(SID, &txn);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1["code"], "logq_depth_high");
}

#[test]
fn purges_each_flushed_hour_once_after_it_closes_and_retries_on_failure() {
    let rt = Rt::new();
    let hour = NOW_MIN / 60 - 1;
    let hour_start = hour * 60;
    rt.set_cursor(hour_start + 4);
    seed_api(&rt, hour_start + 5, &["a"]);
    rt.bucket(
        LogKind::ApiTelemetry,
        SID,
        hour_start + 6,
        2,
        &[row((hour_start + 6) * 60, "b")],
    );
    rt.fail_purge.set(true);
    assert_eq!(run(&rt, true).status, FlushStatus::Committed);
    assert!(rt.purges.borrow().is_empty());
    let cursor = rt.cursor();
    assert_eq!(cursor.purge_due.len(), 1, "one (kind, hour) after dedup");
    assert_eq!(
        cursor.purged_hour, 0,
        "purged_hour does not advance on failure"
    );

    // Three closed minutes per budgeted scan: the hour closes for purging after 18 runs.
    for _ in 0..20 {
        run(&rt, false);
    }
    assert!(rt.purges.borrow().is_empty());
    assert_eq!(rt.cursor().purge_due.len(), 1);
    rt.fail_purge.set(false);
    for _ in 0..4 {
        run(&rt, false);
    }
    assert_eq!(
        *rt.purges.borrow(),
        vec![format!("fla-log-api_telemetry-svc1-h{hour}")]
    );
    assert!(rt.cursor().purge_due.is_empty());
    assert_eq!(rt.cursor().purged_hour, hour);
}

#[test]
fn current_hour_is_never_purged() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 5);
    seed_api(&rt, NOW_MIN - 3, &["a"]);
    run(&rt, true);
    run(&rt, false);
    assert!(rt.purges.borrow().is_empty());
}

#[test]
fn clear_cache_is_busy_during_a_transaction_and_scan_behind_for_one_kind() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    seed_api(&rt, NOW_MIN - 3, &["a"]);
    rt.fail_put.set(true);
    run_err(&rt);
    assert_eq!(clear_cache(&rt, SID, None), Err(ClearError::Busy));

    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 100);
    assert_eq!(
        clear_cache(&rt, SID, Some(LogKind::ApiTelemetry)),
        Err(ClearError::ScanBehind)
    );

    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 10);
    assert_eq!(
        clear_cache(&rt, SID, Some(LogKind::ApiTelemetry)),
        Err(ClearError::ScanBehind),
        "eight minutes of three kinds exceed one execution's cache-op budget"
    );
    assert_eq!(rt.cursor().scan_min, NOW_MIN - 10);

    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 6);
    seed_api(&rt, NOW_MIN - 5, &["a"]);
    rt.bucket(
        LogKind::FosUsage,
        SID,
        NOW_MIN - 5,
        1,
        &[row((NOW_MIN - 5) * 60, "f")],
    );
    clear_cache(&rt, SID, Some(LogKind::ApiTelemetry)).unwrap();
    let cursor = rt.cursor();
    assert_eq!(cursor.scan_min, NOW_MIN - 2);
    assert_eq!(cursor.pending.nonempty.len(), 1);
    assert_eq!(cursor.pending.nonempty[0].0, "fos_usage");
    assert_eq!(
        *rt.purges.borrow(),
        vec!["fla-log-api_telemetry".to_string()]
    );

    clear_cache(&rt, SID, None).unwrap();
    assert!(rt.cursor().pending.nonempty.is_empty());
    assert_eq!(rt.purges.borrow().last().unwrap(), "fla-logs-all");
}

fn cron_line(id: &str) -> Value {
    json!({"ndjson": json!({"kind":"cron_runs","timestamp":1_700_000_000_000i64,"event_id":id,"service_id":SID,"severity":"info","cron_kind":"request_ingest"}).to_string()})
}

#[test]
fn flush_after_a_gc_resume_uses_the_fresh_cursor_generation() {
    let rt = Rt::new();
    let hour = NOW_MIN / 60 - 1;
    rt.put_kv(
        "logs:cursor:svc1",
        json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN, "purge_due": [["api_telemetry", hour, "svc1"]]}),
    );
    rt.put_kv(&q("aa"), cron_line("r1"));
    rt.fail_delete.set(true);
    run_err(&rt);
    rt.fail_delete.set(false);
    rt.put_kv(&q("bb"), cron_line("r2"));
    run(&rt, true);
    assert_eq!(rt.get_kv(&q("bb")), None);
    assert_eq!(
        string_rows(&rt, "cron_runs").len(),
        2,
        "r2 was archived before its key was deleted"
    );
}

#[test]
fn a_lease_is_held_for_exactly_lease_seconds_and_stealable_at_expiry() {
    let rt = Rt::new();
    rt.put_kv(
        &cursor_key(SID),
        json!({
            "scan_min": NOW_MIN - 4,
            "cache_min": NOW_MIN - 4,
            "lease_owner": "owner-a",
            "lease_expires_at": NOW_S + LEASE_SECONDS,
            "active_txn": {"txn_id": "t1"},
        }),
    );
    assert_eq!(run(&rt, true).status, FlushStatus::Busy);
    rt.now.set(NOW_S + LEASE_SECONDS - 1);
    assert_eq!(run(&rt, true).status, FlushStatus::Busy);
    rt.now.set(NOW_S + LEASE_SECONDS);
    let report = run(&rt, true);
    assert_eq!(
        report.status,
        FlushStatus::Committed,
        "an expired cursor lease is taken over"
    );
    assert!(rt.cursor().active_txn.is_none());
}

#[test]
fn an_intervening_cursor_bump_preserves_embedded_active_txn_and_resumes_safely() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    rt.put_kv(&q("aa"), cron_line("r1"));
    rt.fail_put.set(true);
    run_err(&rt);
    let txn = rt.get_kv("logs:cursor:svc1").unwrap()["active_txn"].clone();
    assert!(txn.is_object());
    rt.bump("logs:cursor:svc1");
    rt.fail_put.set(false);
    assert_eq!(run(&rt, true).status, FlushStatus::Committed);
    assert_eq!(rt.get_kv(&q("aa")), None);
    let after = rt.get_kv("logs:cursor:svc1").unwrap();
    assert!(after.get("active_txn").is_none());
    assert_eq!(after["txn_id"], txn["txn_id"]);
    assert_eq!(string_rows(&rt, "cron_runs").len(), 1);
}

#[test]
fn a_cursor_carrying_the_txn_id_is_a_commit_and_only_gc_remains() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    rt.put_kv(&q("aa"), cron_line("r1"));
    rt.fail_put.set(true);
    run_err(&rt);
    let mut cursor = rt.get_kv("logs:cursor:svc1").unwrap();
    cursor["txn_id"] = cursor["active_txn"]["txn_id"].clone();
    rt.put_kv("logs:cursor:svc1", cursor);
    rt.bump("logs:cursor:svc1");
    rt.fail_put.set(false);
    run(&rt, true);
    assert_eq!(rt.puts.get(), 1, "no new PUT after the commit");
    assert_eq!(rt.get_kv(&q("aa")), None);
    assert!(rt.cursor().active_txn.is_none());
}

#[test]
fn cursor_writers_respect_the_lease() {
    let rt = Rt::new();
    rt.put_kv(
        "logs:cursor:svc1",
        json!({
            "scan_min": NOW_MIN - 100,
            "cache_min": NOW_MIN - 100,
            "lease_owner": "owner-a",
            "lease_expires_at": NOW_S + 60,
        }),
    );
    assert_eq!(run(&rt, false).status, FlushStatus::Busy);
    assert_eq!(
        rt.cursor().scan_min,
        NOW_MIN - 100,
        "not-due path leaves the cursor alone"
    );
    assert_eq!(clear_cache(&rt, SID, None), Err(ClearError::Busy));
}

#[test]
fn note_rows_survive_a_resume_at_a_later_time() {
    let rt = Rt::new();
    rt.put_kv(
        "logs:cursor:svc1",
        json!({"scan_min": NOW_MIN - 4, "cache_min": NOW_MIN - 4, "expired": 3}),
    );
    seed_api(&rt, NOW_MIN - 3, &["a"]);
    rt.fail_put.set(true);
    run_err(&rt);
    let txn = rt.get_kv("logs:cursor:svc1").unwrap()["active_txn"].clone();
    rt.now.set(NOW_S + 3600);
    rt.fail_put.set(false);
    run(&rt, true);
    let keys: Vec<String> = rt.objects.borrow().keys().cloned().collect();
    let outputs: Vec<String> = txn["outputs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|k| k.as_str().unwrap().to_string())
        .collect();
    assert_eq!(keys, outputs);
}

#[test]
fn clear_cache_aborts_when_a_scan_fails() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 10);
    rt.fail_lookup.set(true);
    let result = clear_cache(&rt, SID, Some(LogKind::ApiTelemetry));
    assert!(matches!(result, Err(ClearError::Failed(_))), "{result:?}");
    assert_eq!(rt.cursor().scan_min, NOW_MIN - 10);
    assert!(rt.purges.borrow().is_empty());
}

#[test]
fn collect_caps_rows_per_flush_and_drains_the_rest_next_time() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 6);
    for minute in 0..3u64 {
        let ids: Vec<String> = (0..3000).map(|i| format!("m{minute}-{i}")).collect();
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        seed_api(&rt, NOW_MIN - 5 + minute, &refs);
    }
    assert_eq!(run(&rt, true).status, FlushStatus::Committed);
    assert_eq!(string_rows(&rt, "api_telemetry").len(), 3000);
    run(&rt, true);
    run(&rt, true);
    assert_eq!(string_rows(&rt, "api_telemetry").len(), 9000);
}

#[test]
fn due_flush_commits_on_an_idle_tick_budget_when_run_first() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    seed_api(&rt, NOW_MIN - 3, &["a"]);
    // 32 calls minus cron state, service load and two uncounted secret reads.
    let start = 32 - 5;
    rt.budget.set(rt.calls.get() + start);
    assert_eq!(run(&rt, true).status, FlushStatus::Committed);
    assert!(rt.calls.get() <= start);

    // The same flush below FLUSH_TICK_CALLS never fits.
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    seed_api(&rt, NOW_MIN - 3, &["a"]);
    rt.budget.set(rt.calls.get() + FLUSH_TICK_CALLS - 1);
    assert_eq!(run(&rt, true).status, FlushStatus::Deferred);
}

#[test]
fn every_bucket_busy_for_hours_drains_with_bounded_pending_and_scan_lag() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 2);
    let mut expected = BTreeSet::new();
    let (mut max_pending, mut max_lag) = (0, 0);
    let probes = 6 * 30;
    for probe in 0..probes + 30 {
        let before = rt.now.get();
        rt.now.set(before + 120);
        if probe < probes {
            // All 16 buckets of every minute that just passed get a row: 16 per minute.
            for minute in before / 60..rt.now.get() / 60 {
                for kind in CACHE_KINDS {
                    for shard in 0..LOG_SHARDS {
                        let id = format!("{}-{minute}-{shard}", kind.as_str());
                        rt.bucket(kind, SID, minute, shard, &[row(minute * 60, &id)]);
                        expected.insert((kind.as_str().to_owned(), id));
                    }
                }
            }
        }
        rt.budget.set(rt.calls.get() + 32);
        run(&rt, false);
        if (10..probes).contains(&probe) {
            let cursor = rt.cursor();
            max_pending = max_pending.max(cursor.pending.nonempty.len());
            max_lag = max_lag.max(rt.now.get() / 60 - cursor.scan_min);
        }
    }
    // Pending peaks where flush_max_rows (500) makes it due, then drains; the scan stays well
    // inside the live-read window.
    assert!(max_pending <= 600, "pending grew to {max_pending} buckets");
    assert!(max_lag <= 20, "the scan fell {max_lag} min behind");
    let mut archived = BTreeSet::new();
    for kind in CACHE_KINDS {
        for row in string_rows(&rt, kind.as_str()) {
            assert!(
                archived.insert((
                    kind.as_str().to_owned(),
                    row["event_id"].as_str().unwrap().to_owned()
                )),
                "duplicate {row}"
            );
        }
    }
    assert_eq!(
        archived.len(),
        expected.len(),
        "every row archived exactly once"
    );
}

#[test]
fn a_bucket_backlog_cannot_starve_the_outbox_or_audit_sources() {
    let rt = Rt::new();
    let mut pending = Vec::new();
    for hour in 1..=10u64 {
        for shard in 0..LOG_SHARDS {
            let minute = NOW_MIN - hour * 60;
            rt.bucket(
                LogKind::ApiTelemetry,
                SID,
                minute,
                shard,
                &[row(minute * 60, &format!("h{hour}-{shard}"))],
            );
            pending.push(json!(["api_telemetry", minute, shard, 1, SID]));
        }
    }
    rt.put_kv(
        "logs:cursor:svc1",
        json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 400, "global_end": NOW_MIN - 2,
               "audit_seq": 6,
               "pending": {"rows": pending.len(), "oldest_min": NOW_MIN - 360, "nonempty": pending}}),
    );
    rt.put_kv(&q("aa"), cron_line("r1"));
    rt.put_kv(
        "svc:svc1",
        json!({"service_id": SID, "_audit_outbox": [{"actor": "a", "at": 1_700_000_000u64, "event": "e", "config_version": 1}]}),
    );
    rt.put_kv(
        "audit:00000000000000000007",
        json!({"time": 1_700_000_000u64, "actor": "u", "action": "login"}),
    );
    rt.budget.set(rt.calls.get() + 32);
    assert_eq!(run(&rt, false).status, FlushStatus::Committed);
    assert_eq!(string_rows(&rt, "cron_runs").len(), 1, "outbox read");
    assert_eq!(
        string_rows(&rt, "admin_audit").len(),
        2,
        "audit key and svc outbox read"
    );
    assert!(!string_rows(&rt, "api_telemetry").is_empty());
    assert!(
        rt.cursor().behind,
        "the rest is left for the next flush, past the floor"
    );
}

#[test]
fn an_overflow_backlog_drains_while_new_batches_keep_arriving() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 2);
    let line = |id: &str, ts_s: u64| {
        json!({"ndjson": json!({"kind": "cron_runs", "timestamp": ts_s * 1000, "event_id": id,
                                "service_id": SID, "severity": "info",
                                "cron_kind": "log_flush"}).to_string()})
    };
    let start = NOW_S - 4 * 3600;
    let mut expected = 0;
    for i in 0..200u64 {
        let at = start + i * 72;
        rt.put_kv(
            &outbox_key(SID, outbox_bucket_start(at), Some(&format!("x{i:032x}"))),
            line(&format!("overflow{i}"), at),
        );
        expected += 1;
    }
    let depth = |rt: &Rt| {
        rt.kv
            .borrow()
            .keys()
            .filter(|k| outbox_bucket(k, SID).is_some())
            .count()
    };
    let mut flushes = 0;
    // The two newest buckets are still open, so they stay until a later probe.
    while depth(&rt) > 2 {
        assert!(
            flushes < 80,
            "outbox depth {} after {flushes} flushes",
            depth(&rt)
        );
        let bucket = outbox_bucket_start(rt.now.get());
        rt.put_kv(
            &outbox_key(SID, bucket, None),
            line(&format!("new{flushes}"), rt.now.get()),
        );
        expected += 1;
        rt.now.set(rt.now.get() + OUTBOX_BUCKET_S);
        // `record_flush` spends five calls before the flush and keeps three for its row.
        rt.budget.set(rt.calls.get() + 32 - 5);
        rt.cache_ops.set(0);
        log_flush_reserving(
            &rt,
            SID,
            Some(&target()),
            &OperationalLogSettings::default(),
            false,
            Instant::now(),
            3,
        )
        .unwrap();
        flushes += 1;
    }
    let archived = string_rows(&rt, "cron_runs").len();
    assert_eq!(
        archived + depth(&rt),
        expected,
        "rows archived exactly once"
    );
}

#[test]
fn multi_hour_svc_audit_outbox_drains_across_flushes_without_livelocking_behind() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 2);
    // Seed 12 audit entries across 12 distinct hours (> MAX_GROUPS = 10) plus an outbox row.
    let entries: Vec<Value> = (0..12u64)
        .map(|h| {
            json!({
                "actor": "admin",
                "at": NOW_S - h * 3600,
                "event": format!("evt-{h}"),
                "config_version": h + 1,
            })
        })
        .collect();
    rt.put_kv(
        "svc:svc1",
        json!({"service_id": SID, "_audit_outbox": entries}),
    );
    rt.put_kv(
        &outbox_key(
            SID,
            outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
            Some("aa"),
        ),
        cron_line("r1"),
    );
    rt.budget.set(rt.calls.get() + 32);
    let first = run(&rt, false);
    assert_eq!(first.status, FlushStatus::Committed);
    assert!(
        rt.cursor().svc_outbox_archived > 0 && rt.cursor().svc_outbox_archived < 12,
        "first flush archives up to MAX_GROUPS hours: {}",
        rt.cursor().svc_outbox_archived
    );
    assert!(rt.cursor().behind, "remaining hours stay marked behind");

    rt.budget.set(rt.calls.get() + 32);
    let second = run(&rt, false);
    assert_eq!(second.status, FlushStatus::Committed);
    assert_eq!(
        rt.cursor().svc_outbox_archived,
        12,
        "all 12 entries archived"
    );
    assert!(!rt.cursor().behind, "behind clears once all hours drain");
    assert_eq!(string_rows(&rt, "admin_audit").len(), 12);

    rt.budget.set(rt.calls.get() + 32);
    let third = run(&rt, false);
    assert_eq!(third.status, FlushStatus::NotDue);
}

#[test]
fn closed_outbox_buckets_wait_for_full_batch_or_max_age_after_interval_floor() {
    let settings = OperationalLogSettings::default();
    let now = 1_700_000 * 1_000;
    let bucket = outbox_bucket_start(now) - 3 * OUTBOX_BUCKET_S;
    let key = |offset: u64| {
        format!(
            "{}{:010}",
            crate::telemetry::outbox_stem("svc"),
            bucket - offset * OUTBOX_BUCKET_S
        )
    };
    let cursor = Cursor {
        last_flush_s: now - u64::from(settings.flush_min_interval_s),
        ..Cursor::default()
    };
    let one = vec![key(0)];
    assert!(
        !check_due(&cursor, &one, "svc", now, &settings, false).due,
        "a single fresh closed bucket must wait for OUTBOX_DUE_BATCH or flush_max_age_s"
    );
    let due_batch: Vec<String> = (0..OUTBOX_DUE_BATCH as u64).map(key).collect();
    assert!(
        check_due(&cursor, &due_batch, "svc", now, &settings, false).due,
        "OUTBOX_DUE_BATCH closed buckets are due once the interval floor passes"
    );
    let full: Vec<String> = (0..MAX_OUTBOX_BATCH as u64).map(key).collect();
    assert!(
        check_due(&cursor, &full, "svc", now, &settings, false).due,
        "a full MAX_OUTBOX_BATCH of closed buckets is due once the interval floor passes"
    );
    let aged_bucket = outbox_bucket_start(now - u64::from(settings.flush_max_age_s));
    let aged = vec![format!(
        "{}{aged_bucket:010}",
        crate::telemetry::outbox_stem("svc")
    )];
    assert!(check_due(&cursor, &aged, "svc", now, &settings, false).due);
    let recent = Cursor {
        last_flush_s: now - 1,
        ..Cursor::default()
    };
    assert!(!check_due(&recent, &full, "svc", now, &settings, false).due);
    assert!(!check_due(&cursor, &[], "svc", now, &settings, false).due);
}

#[test]
fn outbox_reanchors_svc_outbox_cursor_after_external_kv_reset() {
    let rt = Rt::new();
    // Simulate a surviving logs:cursor:svc1 with svc_outbox_archived = 57 while svc:svc1 was reset to base = 0:
    rt.put_kv(
        &cursor_key(SID),
        json!({
            "scan_min": NOW_MIN - 2,
            "cache_min": NOW_MIN - 2,
            "svc_outbox_archived": 57,
            "last_flush_s": NOW_S - 600,
        }),
    );
    rt.put_kv(
        "svc:svc1",
        json!({
            "service_id": SID,
            "_audit_outbox": [
                {"actor": "admin", "at": NOW_S - 20, "event": "service.recovered", "config_version": 1},
                {"actor": "admin", "at": NOW_S - 10, "event": "service.updated", "config_version": 2},
            ]
        }),
    );
    rt.put_kv(
        &outbox_key(
            SID,
            outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
            Some("r1"),
        ),
        cron_line("tick1"),
    );

    rt.budget.set(rt.calls.get() + 32);
    let first = run(&rt, false);
    assert_eq!(first.status, FlushStatus::Committed);
    assert_eq!(
        string_rows(&rt, "admin_audit").len(),
        2,
        "post-reset svc outbox entries must not be blackholed when cursor.svc_outbox_archived > base + len"
    );
    assert_eq!(
        rt.cursor().svc_outbox_archived,
        59,
        "cursor.svc_outbox_archived must rebase to 57 + 2 = 59 with zero event_id collision"
    );
    assert_eq!(
        rt.get_kv("svc:svc1").unwrap()["_audit_outbox_base"].as_u64(),
        Some(57),
        "trim_svc_outbox must persist rebased _audit_outbox_base = 57 onto svc:svc1 even when removable == 0"
    );

    // Append one more entry to the rebased svc:svc1 (preserving _audit_outbox_base = 57) and confirm next flush archives ONLY the 1 new entry (total = 60):
    let mut updated_svc = rt.get_kv("svc:svc1").unwrap();
    updated_svc["_audit_outbox"].as_array_mut().unwrap().push(
        json!({"actor": "admin", "at": NOW_S - 5, "event": "service.updated", "config_version": 3}),
    );
    rt.put_kv("svc:svc1", updated_svc);
    rt.put_kv(
        &outbox_key(
            SID,
            outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
            Some("r2"),
        ),
        cron_line("tick2"),
    );
    rt.budget.set(rt.calls.get() + 32);
    let second = run(&rt, true);
    assert_eq!(second.status, FlushStatus::Committed);
    assert_eq!(string_rows(&rt, "admin_audit").len(), 3);
    assert_eq!(rt.cursor().svc_outbox_archived, 60);
}

#[test]
fn outbox_equal_len_reset_and_58_plus_3_unique_event_ids() {
    // 29A-1: Pre-reset 3 entries archived (svc_outbox_archived == 3), then external KV reset of svc:svc1
    // (_audit_outbox_base = 0) with 3 new entries (len == 3 == archived) -> 0 blackholed, archived at indices 3, 4, 5!
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 2);
    rt.put_kv(
        "svc:svc1",
        json!({
            "service_id": SID,
            "_audit_outbox": [
                {"actor": "admin", "at": NOW_S - 30, "event": "job.started", "job_id": "job-pre", "config_version": 1},
                {"actor": "admin", "at": NOW_S - 25, "event": "job.step", "job_id": "job-pre", "config_version": 1},
                {"actor": "admin", "at": NOW_S - 20, "event": "job.completed", "job_id": "job-pre", "config_version": 1},
            ]
        }),
    );
    rt.put_kv(
        &outbox_key(
            SID,
            outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
            Some("pre"),
        ),
        cron_line("pre-tick"),
    );
    rt.budget.set(rt.calls.get() + 32);
    assert_eq!(run(&rt, false).status, FlushStatus::Committed);
    assert_eq!(rt.cursor().svc_outbox_archived, 3);
    assert!(rt
        .get_kv(&cursor_key(SID))
        .unwrap()
        .get("svc_zero_anchor")
        .is_some());

    // External KV reset of svc:svc1 (_audit_outbox_base absent / 0) with 3 post-reset entries (even at same NOW_S):
    rt.put_kv(
        "svc:svc1",
        json!({
            "service_id": SID,
            "_audit_outbox": [
                {"actor": "admin", "at": NOW_S, "event": "job.started", "job_id": "job-post", "config_version": 1},
                {"actor": "admin", "at": NOW_S, "event": "job.step", "job_id": "job-post", "config_version": 1},
                {"actor": "admin", "at": NOW_S, "event": "job.completed", "job_id": "job-post", "config_version": 1},
            ]
        }),
    );
    rt.put_kv(
        &outbox_key(
            SID,
            outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
            Some("post"),
        ),
        cron_line("post-tick"),
    );
    rt.budget.set(rt.calls.get() + 32);
    let post_rep = run(&rt, true);
    assert_eq!(post_rep.status, FlushStatus::Committed);
    let all_rows: Vec<Value> = rt
        .objects
        .borrow()
        .iter()
        .filter(|(k, _)| k.contains("/admin_audit/"))
        .flat_map(|(_, body)| schema::from_parquet(LogKind::AdminAudit, body.clone()).unwrap())
        .collect();
    assert_eq!(
        all_rows.len(),
        6,
        "equal-length post-reset entries (len == 3 == archived) were blackholed!"
    );
    let mut seqs: Vec<i64> = all_rows
        .iter()
        .map(|r| r["source_seq"].as_i64().unwrap())
        .collect();
    seqs.sort();
    assert_eq!(seqs, vec![0, 1, 2, 3, 4, 5]);
    let unique_ids: BTreeSet<String> = all_rows
        .iter()
        .map(|r| r["event_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        unique_ids.len(),
        6,
        "0 event_id collisions allowed across pre/post reset"
    );
    assert_eq!(rt.cursor().svc_outbox_archived, 6);
    assert_eq!(
        rt.get_kv("svc:svc1").unwrap()["_audit_outbox_base"].as_u64(),
        Some(3)
    );

    // 29A-2 (flush unit): Pre-reset 58 rows + post-reset 3 rows -> 61 unique event_ids & _audit_outbox_base rebased to 58:
    let rt2 = Rt::new();
    rt2.set_cursor(NOW_MIN - 2);
    let pre58: Vec<Value> = (0..58u64)
        .map(|i| json!({"actor": "admin", "at": NOW_S - 100 + i, "event": "service.updated", "config_version": i + 1}))
        .collect();
    rt2.put_kv(
        "svc:svc1",
        json!({"service_id": SID, "_audit_outbox": pre58}),
    );
    rt2.put_kv(
        &outbox_key(
            SID,
            outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
            Some("b58"),
        ),
        cron_line("t58"),
    );
    rt2.budget.set(rt2.calls.get() + 64);
    assert_eq!(run(&rt2, false).status, FlushStatus::Committed);
    assert_eq!(rt2.cursor().svc_outbox_archived, 58);
    assert_eq!(
        rt2.get_kv("svc:svc1").unwrap()["_audit_outbox_base"].as_u64(),
        Some(8)
    );

    let post3: Vec<Value> = (0..3u64)
        .map(|i| json!({"actor": "admin", "at": NOW_S + i, "event": "service.recovered", "config_version": i + 1}))
        .collect();
    rt2.put_kv(
        "svc:svc1",
        json!({"service_id": SID, "_audit_outbox": post3}),
    );
    rt2.put_kv(
        &outbox_key(
            SID,
            outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
            Some("b3"),
        ),
        cron_line("t3"),
    );
    rt2.budget.set(rt2.calls.get() + 64);
    assert_eq!(run(&rt2, true).status, FlushStatus::Committed);
    let rows61 = string_rows(&rt2, "admin_audit");
    assert_eq!(rows61.len(), 61);
    let ids61: BTreeSet<String> = rows61
        .iter()
        .map(|r| r["event_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids61.len(), 61, "duplicate event_ids emitted after reset!");
    assert_eq!(rt2.cursor().svc_outbox_archived, 61);
    assert_eq!(
        rt2.get_kv("svc:svc1").unwrap()["_audit_outbox_base"].as_u64(),
        Some(58)
    );
}

#[test]
fn outbox_post_nonzero_base_reset_and_tight_budget_flush_preserve_reset_detection() {
    // 2A-adv-i: Flush svc:svc1 when _audit_outbox_base > 0 (base = 1, len = 2 -> archived = 3),
    // then external KV reset of svc:svc1 to base = 0 with 3 entries at same/earlier second (at <= last_flush_s).
    // Must detect reset (raw_base dropped from 1 -> 0), archive all 3 post-reset rows at seqs 3..6, 0 blackholed!
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 2);
    rt.put_kv(
        "logs:cursor:svc1",
        json!({
            "scan_min": NOW_MIN - 2,
            "cache_min": NOW_MIN - 2,
            "svc_outbox_archived": 1,
            "last_flush_s": NOW_S - 600,
        }),
    );
    rt.put_kv(
        "svc:svc1",
        json!({
            "service_id": SID,
            "_audit_outbox_base": 1,
            "_audit_outbox": [
                {"actor": "admin", "at": NOW_S - 10, "event": "service.updated", "config_version": 2},
                {"actor": "admin", "at": NOW_S - 5, "event": "service.updated", "config_version": 3},
            ]
        }),
    );
    rt.put_kv(
        &outbox_key(
            SID,
            outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
            Some("b-gt0"),
        ),
        cron_line("pre-gt0"),
    );
    rt.budget.set(rt.calls.get() + 32);
    assert_eq!(run(&rt, false).status, FlushStatus::Committed);
    assert_eq!(rt.cursor().svc_outbox_archived, 3);

    // External KV reset to base = 0 with 3 entries at NOW_S - 1 (<= last_flush_s == NOW_S):
    rt.put_kv(
        "svc:svc1",
        json!({
            "service_id": SID,
            "_audit_outbox": [
                {"actor": "admin", "at": NOW_S - 1, "event": "job.started", "job_id": "j-reset", "config_version": 1},
                {"actor": "admin", "at": NOW_S, "event": "job.step", "job_id": "j-reset", "config_version": 1},
                {"actor": "admin", "at": NOW_S, "event": "job.completed", "job_id": "j-reset", "config_version": 1},
            ]
        }),
    );
    rt.put_kv(
        &outbox_key(
            SID,
            outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
            Some("b-rst"),
        ),
        cron_line("post-gt0"),
    );
    let audit_rows = |r: &Rt| -> Vec<Value> {
        r.objects
            .borrow()
            .iter()
            .filter(|(k, _)| k.contains("/admin_audit/"))
            .flat_map(|(_, body)| schema::from_parquet(LogKind::AdminAudit, body.clone()).unwrap())
            .collect()
    };

    rt.budget.set(rt.calls.get() + 32);
    assert_eq!(run(&rt, true).status, FlushStatus::Committed);
    let rows_2a1 = audit_rows(&rt);
    assert_eq!(
        rows_2a1.len(),
        5,
        "post-base>0 reset rows were blackholed! got {}",
        rows_2a1.len()
    );
    let mut seqs_2a1: Vec<i64> = rows_2a1
        .iter()
        .map(|r| r["source_seq"].as_i64().unwrap())
        .collect();
    seqs_2a1.sort();
    assert_eq!(seqs_2a1, vec![1, 2, 3, 4, 5]);
    assert_eq!(rt.cursor().svc_outbox_archived, 6);

    // 2A-adv-ii: Legacy cursor (no svc_last_base / svc_zero_anchor, archived = 3, last_flush_s = NOW_S - 300),
    // svc:svc1 reset at NOW_S - 200 (> NOW_S - 300), then a tight-budget flush at NOW_S - 100 (CALLS = 12 -> spare <= 1,
    // skips reading svc:svc1 while flushing outbox), followed by a full flush at NOW_S!
    // Tight flush must NOT overwrite last_svc_flush_s, so full flush detects first_at > eff_last_svc_s and archives 3/3!
    let rt2 = Rt::new();
    rt2.now.set(NOW_S - 100);
    for aseq in 1..=1001u64 {
        rt2.put_kv(&format!("audit:{aseq:020}"), json!({"seq": aseq}));
    }
    rt2.put_kv(
        "logs:cursor:svc1",
        json!({
            "scan_min": (NOW_S - 100) / 60 - 1,
            "cache_min": (NOW_S - 100) / 60 - 1,
            "audit_seq": 1001,
            "purge_due": [["api_telemetry", 1, SID]],
            "svc_outbox_archived": 3,
            "last_flush_s": NOW_S - 300,
        }),
    );
    rt2.put_kv(
        "svc:svc1",
        json!({
            "service_id": SID,
            "_audit_outbox": [
                {"actor": "admin", "at": NOW_S - 200, "event": "service.recovered", "config_version": 1},
                {"actor": "admin", "at": NOW_S - 199, "event": "service.updated", "config_version": 2},
                {"actor": "admin", "at": NOW_S - 198, "event": "service.updated", "config_version": 3},
            ]
        }),
    );
    rt2.put_kv(
        &outbox_key(
            SID,
            outbox_bucket_start(NOW_S - 100) - 40 * OUTBOX_BUCKET_S,
            Some("tight"),
        ),
        cron_line("tight-tick"),
    );
    // Simulate an audit check taking 2 calls so spare(1, 0, true) == 1 <= 1 skips svc:svc1 at
    // FLUSH_TICK_CALLS while still committing the outbox key.
    struct ExtraAuditCallRt<'a>(&'a Rt);
    impl SetupStores for ExtraAuditCallRt<'_> {
        fn config_present(&self, n: &str) -> Result<bool, String> {
            self.0.config_present(n)
        }
        fn secret_present(&self, n: &str) -> Result<bool, String> {
            self.0.secret_present(n)
        }
        fn state_linked(&self) -> Result<bool, String> {
            self.0.state_linked()
        }
    }
    impl Runtime for ExtraAuditCallRt<'_> {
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
        fn checks(&self, l: bool) -> Result<Value, String> {
            self.0.checks(l)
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
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            if key == "audit:00000000000000001002" {
                self.0.charge();
            }
            self.0.admin_get(key)
        }
        fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
            self.0.admin_cas(k, g, v)
        }
        fn kv_list(&self, p: &str, c: Option<&str>, l: u32) -> Result<KvPage, String> {
            self.0.kv_list(p, c, l)
        }
        fn kv_delete(&self, k: &str) -> Result<(), String> {
            self.0.kv_delete(k)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.0.admin_fos(req)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.0.admin_remaining_calls()
        }
        fn core_cache_lookup(&self, k: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.0.core_cache_lookup(k)
        }
        fn core_cache_replace(
            &self,
            k: &str,
            sk: &[&str],
            ttl: Duration,
            u: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.0.core_cache_replace(k, sk, ttl, u)
        }
        fn core_cache_purge(&self, s: &str) -> Result<(), CoreCacheError> {
            self.0.core_cache_purge(s)
        }
        fn vcpu_ms(&self) -> u64 {
            self.0.vcpu_ms()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.0.admin_elapsed(started)
        }
    }
    rt2.budget.set(rt2.calls.get() + FLUSH_TICK_CALLS);
    let tight_rt = ExtraAuditCallRt(&rt2);
    let tight_rep = log_flush(
        &tight_rt,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
    )
    .unwrap();
    assert!(matches!(
        tight_rep.status,
        FlushStatus::Committed | FlushStatus::GcPending
    ));
    assert_eq!(rt2.cursor().last_flush_s, NOW_S - 100);
    assert_eq!(
        audit_rows(&rt2).len(),
        0,
        "tight budget flush should skip svc:svc1"
    );

    // Full flush at NOW_S must still detect the reset and archive all 3 rows at 3..6!
    rt2.now.set(NOW_S);
    rt2.put_kv(
        &outbox_key(
            SID,
            outbox_bucket_start(NOW_S) - 38 * OUTBOX_BUCKET_S,
            Some("full"),
        ),
        cron_line("full-tick"),
    );
    rt2.budget.set(rt2.calls.get() + 32);
    let full_rep = run(&rt2, true);
    assert_eq!(full_rep.status, FlushStatus::Committed);
    let rows_2a2 = audit_rows(&rt2);
    assert_eq!(
        rows_2a2.len(),
        3,
        "tight-budget outbox flush clobbered reset timestamp baseline!"
    );
    let mut seqs_2a2: Vec<i64> = rows_2a2
        .iter()
        .map(|r| r["source_seq"].as_i64().unwrap())
        .collect();
    seqs_2a2.sort();
    assert_eq!(seqs_2a2, vec![3, 4, 5]);
    assert_eq!(rt2.cursor().svc_outbox_archived, 6);
}

#[test]
fn outbox_trim_observed_base_guards_and_matching_anchor_rollback() {
    let make_entries = |prefix: &str, count: usize, start_at: u64| -> Vec<Value> {
        (0..count)
            .map(|i| {
                json!({
                    "actor": "admin",
                    "at": start_at + i as u64,
                    "event": format!("{prefix}.{i}"),
                    "config_version": (i + 1) as u64,
                })
            })
            .collect()
    };
    let audit_rows = |r: &Rt| -> Vec<Value> {
        r.objects
            .borrow()
            .iter()
            .filter(|(k, _)| k.contains("/admin_audit/"))
            .flat_map(|(_, body)| schema::from_parquet(LogKind::AdminAudit, body.clone()).unwrap())
            .collect()
    };

    // 1. GcPending deferred GC after base = 10 -> 0 reset: 80 new entries preserved, 0 dropped!
    {
        let rt = Rt::new();
        rt.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": 10,
                "svc_last_base": 10,
                "last_flush_s": NOW_S - 600,
                "last_svc_flush_s": NOW_S - 600,
            }),
        );
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 10,
                "_audit_outbox": make_entries("pre10", 80, NOW_S - 200),
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("gc1"),
            ),
            cron_line("gc-tick-1"),
        );
        // Simulate a committed GcPending manifest from Flush 1 (svc_observed_base = Some(10), svc_range = (10, 90))
        // by running Flush 1 with tight budget OR writing the exact manifest state produced when GC pauses before trim.
        // First run Flush 1 with tight budget so it commits cursor and returns GcPending before trim_svc_outbox:
        // Probe call count by running flush with exact budget that allows commit but not trim_svc_outbox!
        let mut gcp_rt = None;
        for cap in 8..=32u32 {
            let probe = Rt::new();
            probe.put_kv(
                &cursor_key(SID),
                json!({
                    "scan_min": NOW_MIN - 2,
                    "cache_min": NOW_MIN - 2,
                    "svc_outbox_archived": 10,
                    "svc_last_base": 10,
                    "last_flush_s": NOW_S - 600,
                    "last_svc_flush_s": NOW_S - 600,
                }),
            );
            probe.put_kv(
                "svc:svc1",
                json!({
                    "service_id": SID,
                    "_audit_outbox_base": 10,
                    "_audit_outbox": make_entries("pre10", 80, NOW_S - 200),
                }),
            );
            probe.put_kv(
                &outbox_key(
                    SID,
                    outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                    Some("gc1"),
                ),
                cron_line("gc-tick-1"),
            );
            probe.put_kv(
                &outbox_key(
                    SID,
                    outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
                    Some("gc2"),
                ),
                cron_line("gc-tick-2"),
            );
            probe.budget.set(probe.calls.get() + cap);
            let rep = run(&probe, true);
            if rep.status == FlushStatus::GcPending
                && probe.cursor().svc_outbox_archived == 90
                && probe.get_kv("svc:svc1").unwrap()["_audit_outbox"]
                    .as_array()
                    .unwrap()
                    .len()
                    == 80
            {
                gcp_rt = Some(probe);
                break;
            }
        }
        // Fallback: if flush's collect() always reserves SVC_TRIM_CALLS when single-group, test deferred GcPending
        // directly by seeding the committed manifest right before trim (as happens after a transient CAS conflict on svc:svc1).
        let rt_gcp = gcp_rt.unwrap_or_else(|| {
            rt.budget.set(rt.calls.get() + 64);
            let committed_txn = PendingTxn {
                txn_id: "txn-gcp-31a".into(),
                start_min: NOW_MIN,
                created_at: NOW_S,
                svc_range: (10, 90),
                svc_observed_base: Some(10),
                ..Default::default()
            };
            rt.put_kv(
                &cursor_key(SID),
                json!({
                    "scan_min": NOW_MIN - 2,
                    "cache_min": NOW_MIN - 2,
                    "svc_outbox_archived": 90,
                    "svc_last_base": 10,
                    "last_flush_s": NOW_S,
                    "last_svc_flush_s": NOW_S,
                    "txn_id": "txn-gcp-31a",
                    "active_txn": committed_txn,
                }),
            );
            rt
        });

        // External KV reset of svc:svc1 from base = 10 -> 0 with 80 brand-new unarchived entries:
        rt_gcp.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 0,
                "_audit_outbox": make_entries("post_reset", 80, NOW_S),
            }),
        );
        rt_gcp.budget.set(rt_gcp.calls.get() + 64);
        // Non-manual resume finishes ONLY the GcPending active_txn (last_flush_s == NOW_S, not due for a new flush):
        let resume_rep = run(&rt_gcp, false);
        assert!(
            matches!(
                resume_rep.status,
                FlushStatus::NotDue | FlushStatus::Committed
            ),
            "unexpected status: {:?}",
            resume_rep.status
        );
        assert!(
            rt_gcp.cursor().active_txn.is_none(),
            "GcPending active_txn must be cleared after safe abort of trim_svc_outbox"
        );
        let after_gcp = rt_gcp.get_kv("svc:svc1").unwrap();
        assert_eq!(
            after_gcp["_audit_outbox_base"].as_u64(),
            Some(0),
            "base=10->0 reset must NOT be overwritten"
        );
        assert_eq!(
            after_gcp["_audit_outbox"].as_array().unwrap().len(),
            80,
            "80 post-reset entries must be preserved (0 dropped)"
        );
        assert_eq!(after_gcp["_audit_outbox"][0]["event"], "post_reset.0");

        // Subsequent manual flush archives ALL 80 post-reset entries at source_seq 90..170 with 0 lost:
        rt_gcp.budget.set(rt_gcp.calls.get() + 64);
        let post_flush_rep = run(&rt_gcp, true);
        assert_eq!(post_flush_rep.status, FlushStatus::Committed);
        let post_rows: Vec<Value> = audit_rows(&rt_gcp)
            .into_iter()
            .filter(|r| {
                r["action"]
                    .as_str()
                    .is_some_and(|a| a.starts_with("post_reset."))
            })
            .collect();
        assert_eq!(
            post_rows.len(),
            80,
            "all 80 post_reset entries must be archived (0 lost)"
        );
        assert_eq!(rt_gcp.cursor().svc_outbox_archived, 170);
    }

    // 2. Same-tick reset race (base = 10 -> 0 happens right after cursor commit, before gc() calls trim_svc_outbox)
    // AND 3. Nonzero-to-smaller-nonzero reset race (base = 100 -> 10):
    for (pre_base, post_base, label) in [
        (10u64, 0u64, "same-tick 10->0"),
        (100u64, 10u64, "nonzero-to-smaller-nonzero 100->10"),
    ] {
        struct RaceRt {
            inner: Rt,
            post_base: u64,
            post_entries: Vec<Value>,
            triggered: Cell<bool>,
        }
        impl SetupStores for RaceRt {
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
        impl Runtime for RaceRt {
            fn config(&self, n: &str) -> Result<Option<String>, String> {
                self.inner.config(n)
            }
            fn secret(&self, n: &str) -> Result<Option<String>, String> {
                self.inner.secret(n)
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
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                let ok = self.inner.admin_cas(key, generation, value)?;
                if ok && key == cursor_key(SID) && !self.triggered.replace(true) {
                    self.inner.put_kv(
                        "svc:svc1",
                        json!({
                            "service_id": SID,
                            "_audit_outbox_base": self.post_base,
                            "_audit_outbox": self.post_entries,
                        }),
                    );
                }
                Ok(ok)
            }
            fn kv_list(
                &self,
                prefix: &str,
                cursor: Option<&str>,
                limit: u32,
            ) -> Result<KvPage, String> {
                self.inner.kv_list(prefix, cursor, limit)
            }
            fn kv_delete(&self, key: &str) -> Result<(), String> {
                self.inner.kv_delete(key)
            }
            fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
                self.inner.admin_fos(req)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                self.inner.core_cache_lookup(key)
            }
            fn core_cache_replace(
                &self,
                key: &str,
                surrogate_keys: &[&str],
                ttl: Duration,
                update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
            ) -> Result<(), CoreCacheError> {
                self.inner
                    .core_cache_replace(key, surrogate_keys, ttl, update)
            }
            fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
                self.inner.core_cache_purge(surrogate)
            }
            fn vcpu_ms(&self) -> u64 {
                self.inner.vcpu_ms()
            }
            fn admin_elapsed(&self, started: Instant) -> Duration {
                self.inner.admin_elapsed(started)
            }
        }

        let inner = Rt::new();
        inner.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": pre_base,
                "svc_last_base": pre_base,
                "last_flush_s": NOW_S - 600,
                "last_svc_flush_s": NOW_S - 600,
            }),
        );
        inner.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": pre_base,
                "_audit_outbox": make_entries("pre_race", 80, NOW_S - 200),
            }),
        );
        inner.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("race"),
            ),
            cron_line("race-tick"),
        );
        inner.budget.set(inner.calls.get() + 64);

        let race_rt = RaceRt {
            inner,
            post_base,
            post_entries: make_entries("race_post", 80, NOW_S),
            triggered: Cell::new(false),
        };
        let rep = log_flush(
            &race_rt,
            SID,
            Some(&target()),
            &OperationalLogSettings::default(),
            true,
            Instant::now(),
        )
        .unwrap();
        assert_eq!(rep.status, FlushStatus::Committed, "{label}");
        assert!(race_rt.triggered.get(), "{label}: race must have fired");
        let after = race_rt.inner.get_kv("svc:svc1").unwrap();
        assert_eq!(
            after["_audit_outbox_base"].as_u64(),
            Some(post_base),
            "_audit_outbox_base was clobbered!"
        );
        assert_eq!(
            after["_audit_outbox"].as_array().unwrap().len(),
            80,
            "post-reset entries were dropped!"
        );
        assert_eq!(after["_audit_outbox"][0]["event"], "race_post.0");
    }

    // 4. virtual_base = 50 vs reset to raw_base = 10 (len = 5 AND len = 80): never overwrite nonzero raw_base with virtual_base!
    for len in [5usize, 80usize] {
        let rt_vb = Rt::new();
        let txn_vb = PendingTxn {
            txn_id: "txn-vb-31a".into(),
            start_min: NOW_MIN,
            created_at: NOW_S,
            svc_range: (50, 55),
            svc_virtual_base: Some(50),
            svc_observed_base: Some(0),
            ..Default::default()
        };
        rt_vb.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": 55,
                "svc_last_base": 0,
                "last_flush_s": NOW_S,
                "last_svc_flush_s": NOW_S,
                "txn_id": "txn-vb-31a",
                "active_txn": txn_vb,
            }),
        );
        rt_vb.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 10,
                "_audit_outbox": make_entries("vb_post", len, NOW_S),
            }),
        );
        rt_vb.budget.set(rt_vb.calls.get() + 64);
        let rep_vb = run(&rt_vb, false);
        assert!(
            matches!(rep_vb.status, FlushStatus::NotDue | FlushStatus::Committed),
            "len={len}: unexpected status {:?}",
            rep_vb.status
        );
        assert!(rt_vb.cursor().active_txn.is_none(), "len={len}");
        let after_vb = rt_vb.get_kv("svc:svc1").unwrap();
        assert_eq!(
            after_vb["_audit_outbox_base"].as_u64(),
            Some(10),
            "must NOT overwrite nonzero raw_base"
        );
        assert_eq!(
            after_vb["_audit_outbox"].as_array().unwrap().len(),
            len,
            "0 entries may be dropped"
        );
        assert_eq!(after_vb["_audit_outbox"][0]["event"], "vb_post.0");
    }

    {
        let rt_rb = Rt::new();
        rt_rb.set_cursor(NOW_MIN - 2);
        let e0 = json!({"actor": "admin", "at": NOW_S - 50, "event": "e0", "config_version": 1});
        let e1 = json!({"actor": "admin", "at": NOW_S - 40, "event": "e1", "config_version": 2});
        let e2 = json!({"actor": "admin", "at": NOW_S - 30, "event": "e2", "config_version": 3});
        let e3 = json!({"actor": "admin", "at": NOW_S - 20, "event": "e3", "config_version": 4});
        let e4 = json!({"actor": "admin", "at": NOW_S - 10, "event": "e4", "config_version": 5});
        rt_rb.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 0,
                "_audit_outbox": [e0.clone(), e1.clone(), e2, e3, e4],
            }),
        );
        rt_rb.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("rb1"),
            ),
            cron_line("rb-tick-1"),
        );
        rt_rb.budget.set(rt_rb.calls.get() + 64);
        assert_eq!(run(&rt_rb, false).status, FlushStatus::Committed);
        assert_eq!(rt_rb.cursor().svc_outbox_archived, 5);
        assert!(rt_rb.cursor().svc_zero_anchor.is_some());

        // Rollback/truncation preserving entries[0] (len = 4 < archived = 5):
        let post2 = json!({"actor": "admin", "at": NOW_S - 5, "event": "post_rollback.2", "config_version": 3});
        let post3 = json!({"actor": "admin", "at": NOW_S - 4, "event": "post_rollback.3", "config_version": 4});
        rt_rb.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 0,
                "_audit_outbox": [e0, e1, post2, post3],
            }),
        );
        rt_rb.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
                Some("rb2"),
            ),
            cron_line("rb-tick-2"),
        );
        rt_rb.budget.set(rt_rb.calls.get() + 64);
        assert_eq!(run(&rt_rb, true).status, FlushStatus::Committed);

        let rows_rb = audit_rows(&rt_rb);
        assert_eq!(
            rows_rb.len(),
            9,
            "rollback preserving entries[0] (archived=5 > 0+4) must detect reset and archive all 4 post-rollback entries, got {}",
            rows_rb.len()
        );
        assert!(
            rows_rb.iter().any(|r| r["action"] == "post_rollback.2")
                && rows_rb.iter().any(|r| r["action"] == "post_rollback.3"),
            "post_rollback.2 and post_rollback.3 were blackholed! rows={rows_rb:?}"
        );
        assert_eq!(rt_rb.cursor().svc_outbox_archived, 9);
        assert_eq!(
            rt_rb.get_kv("svc:svc1").unwrap()["_audit_outbox_base"].as_u64(),
            Some(5)
        );
    }
}

#[test]
fn outbox_epoch_anchor_rebase_and_gc_pending_continuity() {
    let make_entries = |prefix: &str, count: usize, start_ts: u64| -> Vec<Value> {
        (0..count)
            .map(|i| {
                json!({
                    "actor": "admin",
                    "at": start_ts + i as u64,
                    "event": format!("{prefix}.{i}"),
                    "config_version": i + 1,
                })
            })
            .collect()
    };
    let audit_rows = |r: &Rt| -> Vec<Value> {
        r.objects
            .borrow()
            .iter()
            .filter(|(k, _)| k.contains("/admin_audit/"))
            .flat_map(|(_, body)| schema::from_parquet(LogKind::AdminAudit, body.clone()).unwrap())
            .collect()
    };

    {
        let rt = Rt::new();
        rt.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": 105,
                "svc_last_base": 100,
                "last_flush_s": NOW_S - 600,
                "last_svc_flush_s": NOW_S - 600,
            }),
        );
        let mut entries = make_entries("post10", 3, NOW_S - 50);
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 10,
                "_audit_outbox": entries,
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("f1"),
            ),
            cron_line("f1-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);
        assert_eq!(
            rt.get_kv("svc:svc1").unwrap()["_audit_outbox_base"].as_u64(),
            Some(105),
            "PROBE-1A: Flush 1 must rebase _audit_outbox_base from 10 to 105"
        );
        assert_eq!(rt.cursor().svc_outbox_archived, 108);
        assert_eq!(audit_rows(&rt).len(), 3);

        // Append 1 new entry (post10.3) and run Flush 2, then Flush 3 (0 new entries).
        entries.push(
            json!({"actor": "admin", "at": NOW_S - 10, "event": "post10.3", "config_version": 4}),
        );
        let mut svc_val = rt.get_kv("svc:svc1").unwrap();
        svc_val["_audit_outbox"] = Value::Array(entries);
        rt.put_kv("svc:svc1", svc_val);
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
                Some("f2"),
            ),
            cron_line("f2-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);
        assert_eq!(rt.cursor().svc_outbox_archived, 109);
        assert_eq!(audit_rows(&rt).len(), 4);

        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 38 * OUTBOX_BUCKET_S,
                Some("f3"),
            ),
            cron_line("f3-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);
        let rows = audit_rows(&rt);
        let unique_eids: BTreeSet<String> = rows
            .iter()
            .filter_map(|r| r["event_id"].as_str().map(str::to_owned))
            .collect();
        let p0_count = rows.iter().filter(|r| r["action"] == "post10.0").count();
        assert_eq!(
            p0_count, 1,
            "PROBE-1A: post10.0 must be archived exactly once (got {p0_count})"
        );
        assert_eq!(rows.len(), 4, "PROBE-1A: expected exactly 4 audit rows");
        assert_eq!(unique_eids.len(), 4);
        assert_eq!(rt.cursor().svc_outbox_archived, 109);
    }

    for keep_unrebased_after_f1 in [false, true] {
        let rt = Rt::new();
        rt.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": 105,
                "svc_last_base": 100,
                "last_flush_s": NOW_S - 600,
                "last_svc_flush_s": NOW_S - 600,
            }),
        );
        let mut entries = make_entries("loss", 3, NOW_S - 200);
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 10,
                "_audit_outbox": entries,
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("l1"),
            ),
            cron_line("l1-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);

        for i in 3..103usize {
            entries.push(json!({
                "actor": "admin",
                "at": NOW_S - 190 + i as u64,
                "event": format!("loss.{i}"),
                "config_version": i + 1,
            }));
        }
        let mut svc_val = rt.get_kv("svc:svc1").unwrap();
        if keep_unrebased_after_f1 {
            // Simulate Flush 1 trim_svc_outbox losing a CAS conflict while cursor already committed!
            svc_val["_audit_outbox_base"] = json!(10);
        }
        svc_val["_audit_outbox"] = Value::Array(entries);
        rt.put_kv("svc:svc1", svc_val);
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
                Some("l2"),
            ),
            cron_line("l2-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);

        let rows = audit_rows(&rt);
        let archived_actions: BTreeSet<String> = rows
            .iter()
            .filter_map(|r| r["action"].as_str().map(str::to_owned))
            .collect();
        let missing_from_archive: Vec<String> = (0..103)
            .map(|i| format!("loss.{i}"))
            .filter(|a| !archived_actions.contains(a))
            .collect();
        let kv_after = rt.get_kv("svc:svc1").unwrap();
        let kv_actions: BTreeSet<String> = kv_after["_audit_outbox"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|e| e["event"].as_str().map(str::to_owned))
            .collect();
        let permanently_destroyed: Vec<String> = missing_from_archive
            .iter()
            .filter(|a| !kv_actions.contains(*a))
            .cloned()
            .collect();
        assert_eq!(
            missing_from_archive.len(),
            0,
            "PROBE-1B (unrebased={keep_unrebased_after_f1}): missing {} entries from archive",
            missing_from_archive.len()
        );
        assert_eq!(
            permanently_destroyed.len(),
            0,
            "PROBE-1B (unrebased={keep_unrebased_after_f1}): permanently destroyed {} entries",
            permanently_destroyed.len()
        );
        assert_eq!(rows.len(), 103);
        assert_eq!(archived_actions.len(), 103);
        assert_eq!(kv_after["_audit_outbox"].as_array().unwrap().len(), 50);
        assert_eq!(kv_after["_audit_outbox_base"].as_u64(), Some(158));
        assert_eq!(rt.cursor().svc_outbox_archived, 208);
    }

    {
        let rt = Rt::new();
        rt.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": 105,
                "svc_last_base": 100,
                "last_flush_s": NOW_S - 600,
                "last_svc_flush_s": NOW_S - 600,
            }),
        );
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 10,
                "_audit_outbox": make_entries("live", 250, NOW_S - 300),
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("lv"),
            ),
            cron_line("lv-tick"),
        );
        let mut statuses = Vec::new();
        for _ in 0..5 {
            rt.budget.set(rt.calls.get() + 64);
            let rep = run(&rt, false);
            statuses.push((rep.status, rep.behind, rt.cursor().svc_outbox_archived));
        }
        let rows = audit_rows(&rt);
        let archived_actions: BTreeSet<String> = rows
            .iter()
            .filter_map(|r| r["action"].as_str().map(str::to_owned))
            .collect();
        assert_eq!(
            rows.len(),
            250,
            "PROBE-1C: expected exactly 250 archived rows without livelock, got {} (statuses={statuses:?})",
            rows.len()
        );
        assert_eq!(archived_actions.len(), 250);
        assert!(archived_actions.contains("live.200"));
        assert!(archived_actions.contains("live.249"));
        assert_eq!(statuses[0], (FlushStatus::Committed, true, 305));
        assert_eq!(statuses[1], (FlushStatus::Committed, false, 355));
        assert_eq!(statuses[2].0, FlushStatus::NotDue);
    }

    for post_base in [10u64, 20u64] {
        // 1D-i: Legacy GcPending manifest (no entry anchor)
        {
            let rt = Rt::new();
            let txn = PendingTxn {
                txn_id: "txn-pre-dr".into(),
                start_min: NOW_MIN,
                created_at: NOW_S,
                svc_range: (10, 90),
                svc_virtual_base: None,
                svc_observed_base: Some(10),
                ..Default::default()
            };
            rt.put_kv(
                &cursor_key(SID),
                json!({
                    "scan_min": NOW_MIN - 2,
                    "cache_min": NOW_MIN - 2,
                    "svc_outbox_archived": 90,
                    "svc_last_base": 10,
                    "last_flush_s": NOW_S,
                    "last_svc_flush_s": NOW_S,
                    "txn_id": "txn-pre-dr",
                    "active_txn": txn,
                }),
            );
            rt.put_kv(
                "svc:svc1",
                json!({
                    "service_id": SID,
                    "_audit_outbox_base": post_base,
                    "_audit_outbox": make_entries("dr_unarchived", 80, NOW_S),
                }),
            );
            rt.budget.set(rt.calls.get() + 64);
            let _ = run(&rt, false);
            assert!(rt.cursor().active_txn.is_none());
            let after = rt.get_kv("svc:svc1").unwrap();
            assert_eq!(
                after["_audit_outbox"].as_array().unwrap().len(),
                80,
                "PROBE-1D-legacy (post_base={post_base}): must preserve all 80 unarchived DR events"
            );
            assert_eq!(after["_audit_outbox"][0]["event"], "dr_unarchived.0");
            assert_eq!(after["_audit_outbox_base"].as_u64(), Some(post_base));
        }

        // 1D-ii: Real same-tick race where collect() writes anchors and DR replaces svc:svc1 right after cursor commit
        {
            struct SameOrUpBaseRaceRt {
                inner: Rt,
                post_base: u64,
                post_entries: Vec<Value>,
                triggered: Cell<bool>,
            }
            impl SetupStores for SameOrUpBaseRaceRt {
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
            impl Runtime for SameOrUpBaseRaceRt {
                fn config(&self, n: &str) -> Result<Option<String>, String> {
                    self.inner.config(n)
                }
                fn secret(&self, n: &str) -> Result<Option<String>, String> {
                    self.inner.secret(n)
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
                fn admin_cas(
                    &self,
                    key: &str,
                    generation: Option<&str>,
                    value: &Value,
                ) -> Result<bool, String> {
                    let ok = self.inner.admin_cas(key, generation, value)?;
                    if ok && key == cursor_key(SID) && !self.triggered.replace(true) {
                        self.inner.put_kv(
                            "svc:svc1",
                            json!({
                                "service_id": SID,
                                "_audit_outbox_base": self.post_base,
                                "_audit_outbox": self.post_entries,
                            }),
                        );
                    }
                    Ok(ok)
                }
                fn kv_list(
                    &self,
                    prefix: &str,
                    cursor: Option<&str>,
                    limit: u32,
                ) -> Result<KvPage, String> {
                    self.inner.kv_list(prefix, cursor, limit)
                }
                fn kv_delete(&self, key: &str) -> Result<(), String> {
                    self.inner.kv_delete(key)
                }
                fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
                    self.inner.admin_fos(req)
                }
                fn admin_remaining_calls(&self) -> u32 {
                    self.inner.admin_remaining_calls()
                }
                fn core_cache_lookup(
                    &self,
                    key: &str,
                ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                    self.inner.core_cache_lookup(key)
                }
                fn core_cache_replace(
                    &self,
                    key: &str,
                    surrogate_keys: &[&str],
                    ttl: Duration,
                    update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
                ) -> Result<(), CoreCacheError> {
                    self.inner
                        .core_cache_replace(key, surrogate_keys, ttl, update)
                }
                fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
                    self.inner.core_cache_purge(surrogate)
                }
                fn vcpu_ms(&self) -> u64 {
                    self.inner.vcpu_ms()
                }
                fn admin_elapsed(&self, started: Instant) -> Duration {
                    self.inner.admin_elapsed(started)
                }
            }

            let inner = Rt::new();
            inner.put_kv(
                &cursor_key(SID),
                json!({
                    "scan_min": NOW_MIN - 2,
                    "cache_min": NOW_MIN - 2,
                    "svc_outbox_archived": 10,
                    "svc_last_base": 10,
                    "last_flush_s": NOW_S - 600,
                    "last_svc_flush_s": NOW_S - 600,
                }),
            );
            inner.put_kv(
                "svc:svc1",
                json!({
                    "service_id": SID,
                    "_audit_outbox_base": 10,
                    "_audit_outbox": make_entries("pre_dr", 80, NOW_S - 200),
                }),
            );
            inner.put_kv(
                &outbox_key(
                    SID,
                    outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                    Some("r1d"),
                ),
                cron_line("r1d-tick"),
            );
            inner.budget.set(inner.calls.get() + 64);

            let race_rt = SameOrUpBaseRaceRt {
                inner,
                post_base,
                post_entries: make_entries("dr_unarchived", 80, NOW_S - 100),
                triggered: Cell::new(false),
            };
            let rep = log_flush(
                &race_rt,
                SID,
                Some(&target()),
                &OperationalLogSettings::default(),
                true,
                Instant::now(),
            )
            .unwrap();
            assert_eq!(rep.status, FlushStatus::Committed);
            assert!(race_rt.triggered.get());
            let after = race_rt.inner.get_kv("svc:svc1").unwrap();
            assert_eq!(
                after["_audit_outbox"].as_array().unwrap().len(),
                80,
                "PROBE-1D-real-race (post_base={post_base}): must preserve all 80 unarchived DR events"
            );
            assert_eq!(after["_audit_outbox"][0]["event"], "dr_unarchived.0");
            assert_eq!(after["_audit_outbox_base"].as_u64(), Some(post_base));

            // Subsequent flush must detect replacement via anchor mismatch and archive all 80!
            race_rt.inner.put_kv(
                &outbox_key(
                    SID,
                    outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
                    Some("r1d2"),
                ),
                cron_line("r1d2-tick"),
            );
            race_rt.inner.budget.set(race_rt.inner.calls.get() + 64);
            assert_eq!(run(&race_rt.inner, true).status, FlushStatus::Committed);
            let dr_rows: Vec<Value> = audit_rows(&race_rt.inner)
                .into_iter()
                .filter(|r| {
                    r["action"]
                        .as_str()
                        .is_some_and(|a| a.starts_with("dr_unarchived."))
                })
                .collect();
            assert_eq!(
                dr_rows.len(),
                80,
                "PROBE-1D-real-race (post_base={post_base}): next flush must archive all 80 replaced entries"
            );
            assert_eq!(race_rt.inner.cursor().svc_outbox_archived, 170);
        }
    }

    {
        let rt = Rt::new();
        rt.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": 105,
                "svc_last_base": 100,
                "last_flush_s": NOW_S - 600,
                "last_svc_flush_s": NOW_S - 600,
            }),
        );
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 100,
                "_audit_outbox": make_entries("trunc100", 2, NOW_S - 50),
            }),
        );
        for i in 0..3 {
            rt.put_kv(
                &outbox_key(
                    SID,
                    outbox_bucket_start(NOW_S) - (40 - i) * OUTBOX_BUCKET_S,
                    Some(&format!("t{i}")),
                ),
                cron_line(&format!("t{i}-tick")),
            );
            rt.budget.set(rt.calls.get() + 64);
            assert_eq!(run(&rt, true).status, FlushStatus::Committed);
        }
        let rows = audit_rows(&rt);
        let t0_count = rows.iter().filter(|r| r["action"] == "trunc100.0").count();
        assert_eq!(
            t0_count, 1,
            "PROBE-1E: trunc100.0 must be archived exactly once (got {t0_count})"
        );
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rt.get_kv("svc:svc1").unwrap()["_audit_outbox_base"].as_u64(),
            Some(105)
        );
        assert_eq!(rt.cursor().svc_outbox_archived, 107);
    }
}

#[test]
fn rt_f1_f2_f3_cloud_outbox_coordinate_space_slice_anchor_and_stopped_resume() {
    let audit_rows = |r: &Rt| -> Vec<Value> {
        r.objects
            .borrow()
            .iter()
            .filter(|(k, _)| k.contains("/admin_audit/"))
            .flat_map(|(_, body)| schema::from_parquet(LogKind::AdminAudit, body.clone()).unwrap())
            .collect()
    };

    {
        let rt = Rt::new();
        rt.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": 100,
                "svc_last_base": 100,
                "last_flush_s": NOW_S - 600,
                "last_svc_flush_s": NOW_S - 600,
            }),
        );
        // Same-second repeated `service.updated` events so entries[24] == entries[29] after trim!
        let repeated = json!({
            "actor": "admin",
            "at": NOW_S - 50,
            "event": "service.updated",
            "config_version": 2,
        });
        let entries: Vec<Value> = (0..220)
            .map(|i| {
                if i < 200 {
                    repeated.clone()
                } else {
                    json!({
                        "actor": "admin",
                        "at": NOW_S - 40 + (i - 200) as u64,
                        "event": format!("tail.{i}"),
                        "config_version": i + 1,
                    })
                }
            })
            .collect();
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 95,
                "_audit_outbox": entries,
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("f1a1"),
            ),
            cron_line("f1a1-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);
        assert_eq!(rt.cursor().svc_outbox_archived, 300);
        assert_eq!(
            rt.get_kv("svc:svc1").unwrap()["_audit_outbox_base"].as_u64(),
            Some(270),
            "Tick 1 must rebase and trim 95 -> 270"
        );
        assert_eq!(audit_rows(&rt).len(), 200);

        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
                Some("f1a2"),
            ),
            cron_line("f1a2-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);
        let rows = audit_rows(&rt);
        assert_eq!(
            rows.len(),
            220,
            "Tick 2 must archive only the 20 remaining entries (total 220, not 225 duplicate rows), got {}",
            rows.len()
        );
        assert_eq!(rt.cursor().svc_outbox_archived, 320);
    }

    {
        let rt = Rt::new();
        rt.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": 100,
                "svc_last_base": 100,
                "last_flush_s": NOW_S - 600,
                "last_svc_flush_s": NOW_S - 600,
            }),
        );
        let repeated = json!({
            "actor": "admin",
            "at": NOW_S - 50,
            "event": "service.updated",
            "config_version": 2,
        });
        let mut entries: Vec<Value> = vec![repeated; 20];
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 95,
                "_audit_outbox": entries,
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("f1b1"),
            ),
            cron_line("f1b1-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);
        assert_eq!(rt.cursor().svc_outbox_archived, 120);
        assert_eq!(
            rt.get_kv("svc:svc1").unwrap()["_audit_outbox_base"].as_u64(),
            Some(100),
            "Tick 1 must rebase 95 -> 100"
        );

        entries.push(json!({
            "actor": "admin",
            "at": NOW_S - 10,
            "event": "new.20",
            "config_version": 21,
        }));
        let mut svc_val = rt.get_kv("svc:svc1").unwrap();
        svc_val["_audit_outbox"] = Value::Array(entries);
        rt.put_kv("svc:svc1", svc_val);
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
                Some("f1b2"),
            ),
            cron_line("f1b2-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);
        let rows = audit_rows(&rt);
        assert_eq!(
            rows.len(),
            21,
            "Tick 2 must archive only 1 new entry (total 21, not 26), got {}",
            rows.len()
        );
        assert_eq!(rt.cursor().svc_outbox_archived, 121);
    }

    for shifted_base in [5u64, 10u64] {
        let rt = Rt::new();
        rt.set_cursor(NOW_MIN - 2);
        let shared_event = json!({
            "actor": "admin",
            "at": NOW_S - 30,
            "event": "service.updated",
            "config_version": 2,
        });
        let mut orig: Vec<Value> = (0..19)
            .map(|i| {
                json!({
                    "actor": "admin",
                    "at": NOW_S - 100 + i as u64,
                    "event": format!("orig.{i}"),
                    "config_version": i + 1,
                })
            })
            .collect();
        orig.push(shared_event.clone());
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 0,
                "_audit_outbox": orig,
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("f2a1"),
            ),
            cron_line("f2a1-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);
        assert_eq!(rt.cursor().svc_outbox_archived, 20);

        // Replace svc:svc1 with shifted_base (5 or 10) and 20 unarchived entries whose boundary_pos
        // happens to equal `shared_event`!
        let boundary_pos = (20 - 1 - shifted_base) as usize;
        let replaced: Vec<Value> = (0..20)
            .map(|i| {
                if i == boundary_pos {
                    shared_event.clone()
                } else {
                    json!({
                        "actor": "admin",
                        "at": NOW_S - 20 + i as u64,
                        "event": format!("shifted.{i}"),
                        "config_version": i + 1,
                    })
                }
            })
            .collect();
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": shifted_base,
                "_audit_outbox": replaced,
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
                Some("f2a2"),
            ),
            cron_line("f2a2-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);
        let rows = audit_rows(&rt);
        assert_eq!(
            rows.len(),
            40,
            "shifted_base={shifted_base}: shifted-base replacement must archive all 20 replaced entries (total 40), got {}",
            rows.len()
        );
        assert!(
            rows.iter().any(|r| r["action"] == "shifted.0"),
            "shifted_base={shifted_base}: shifted.0 was silently dropped!"
        );
        assert_eq!(rt.cursor().svc_outbox_archived, 40);
    }

    for last_flush_s in [0u64, NOW_S] {
        let rt = Rt::new();
        rt.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": 20,
                "last_flush_s": last_flush_s,
            }),
        );
        let entries: Vec<Value> = (0..20)
            .map(|i| {
                json!({
                    "actor": "admin",
                    "at": NOW_S - 50 + i as u64,
                    "event": format!("legacy_unarchived.{i}"),
                    "config_version": i + 1,
                })
            })
            .collect();
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 0,
                "_audit_outbox": entries,
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("f2b"),
            ),
            cron_line("f2b-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);
        let rows = audit_rows(&rt);
        assert_eq!(
            rows.len(),
            20,
            "last_flush_s={last_flush_s}: legacy anchorless cursor must archive all 20 entries instead of blackholing, got {}",
            rows.len()
        );
        assert_eq!(rt.cursor().svc_outbox_archived, 40);
    }

    {
        let rt = Rt::new();
        rt.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": 100,
                "svc_last_base": 100,
                "last_flush_s": NOW_S - 600,
                "last_svc_flush_s": NOW_S - 600,
            }),
        );
        let orig: Vec<Value> = (0..20)
            .map(|i| {
                json!({
                    "actor": "admin",
                    "at": NOW_S - 100 + i as u64,
                    "event": format!("orig.{i}"),
                    "config_version": i + 1,
                })
            })
            .collect();
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 10,
                "_audit_outbox": orig,
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("f3-1"),
            ),
            cron_line("f3-1-tick"),
        );
        // Tick 1: collect svc_range=(100, 120), save manifest, hit WALL_STOP -> Stopped!
        rt.elapsed_s.set(WALL_STOP.as_secs());
        rt.budget.set(rt.calls.get() + 64);
        let t1 = run(&rt, true);
        assert_eq!(t1.status, FlushStatus::Stopped);
        assert!(rt.cursor().active_txn.is_some());

        // Swap svc:svc1 while Stopped (raw_base=20, 20 new swap.* entries):
        let swap: Vec<Value> = (0..20)
            .map(|i| {
                json!({
                    "actor": "admin",
                    "at": NOW_S - 50 + i as u64,
                    "event": format!("swap.{i}"),
                    "config_version": i + 1,
                })
            })
            .collect();
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 20,
                "_audit_outbox": swap,
            }),
        );

        rt.elapsed_s.set(0);
        rt.budget.set(rt.calls.get() + 64);
        let t2 = run(&rt, true);
        assert!(matches!(
            t2.status,
            FlushStatus::Committed | FlushStatus::NotDue
        ));

        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
                Some("f3-3"),
            ),
            cron_line("f3-3-tick"),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);

        let rows = audit_rows(&rt);
        let swap0_count = rows.iter().filter(|r| r["action"] == "swap.0").count();
        assert_eq!(
            swap0_count,
            1,
            "swap.0 must be archived exactly once (got {swap0_count}, total_rows={})",
            rows.len()
        );
        assert_eq!(
            rows.len(),
            20,
            "expected exactly 20 archived rows (swap.0..19 once), got {}",
            rows.len()
        );
        assert_eq!(rt.cursor().svc_outbox_archived, 120);
    }
}

#[test]
fn pre_lease_stale_manifest_cannot_delete_committed_fos_or_active_manifest() {
    let audit_rows = |r: &Rt| -> Vec<Value> {
        r.objects
            .borrow()
            .iter()
            .filter(|(k, _)| k.contains("/admin_audit/"))
            .flat_map(|(_, body)| schema::from_parquet(LogKind::AdminAudit, body.clone()).unwrap())
            .collect()
    };
    let make_entries = |prefix: &str, count: usize, start_at: u64| -> Vec<Value> {
        (0..count)
            .map(|i| {
                json!({
                    "actor": "admin",
                    "at": start_at + i as u64,
                    "event": format!("{prefix}.{i}"),
                    "config_version": i + 1,
                })
            })
            .collect()
    };

    // Stale pre-lease claim race:
    // 1. T1 is written as uncommitted `active_txn` (Stopped) inside `logs:cursor:svc1`.
    // 2. Worker A reads cursor (with T1) BEFORE issuing its lease-claim CAS on `logs:cursor:svc1`.
    // 3. Right before Worker A's lease-claim CAS:
    //    - Worker B commits T1 (writes 60 FOS Parquet rows, trims svc base 0 -> 10, clears active_txn).
    //    - Worker C commits T2 (advances cursor txn_id to T2 != T1).
    //    - If `with_t3`, Worker D leaves uncommitted `active_txn` T3 (Stopped).
    // 4. Worker A's CAS fails on generation mismatch -> returns Busy, MUST NOT delete T1's 60
    //    committed FOS rows and MUST NOT delete T3's active transaction!
    for with_t3 in [true, false] {
        struct PreLeaseRaceRt {
            inner: Rt,
            with_t3: bool,
            raced: Cell<bool>,
            t3_txn_id: RefCell<Option<String>>,
        }
        impl SetupStores for PreLeaseRaceRt {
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
        impl Runtime for PreLeaseRaceRt {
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
            fn admin_cas(
                &self,
                key: &str,
                generation: Option<&str>,
                value: &Value,
            ) -> Result<bool, String> {
                if key == cursor_key(SID) && !self.raced.replace(true) {
                    // Worker B commits T1:
                    self.inner.elapsed_s.set(0);
                    self.inner.budget.set(self.inner.calls.get() + 64);
                    let rep_b = run(&self.inner, true);
                    assert_eq!(rep_b.status, FlushStatus::Committed);
                    let t1_cursor_txn = self.inner.cursor().txn_id;

                    // Worker C commits T2 (cursor txn_id moves from T1 -> T2):
                    self.inner.put_kv(
                        &outbox_key(
                            SID,
                            outbox_bucket_start(NOW_S) - 39 * OUTBOX_BUCKET_S,
                            Some("c"),
                        ),
                        cron_line("worker-c"),
                    );
                    self.inner.budget.set(self.inner.calls.get() + 64);
                    let rep_c = run(&self.inner, true);
                    assert_eq!(rep_c.status, FlushStatus::Committed);
                    assert_ne!(self.inner.cursor().txn_id, t1_cursor_txn);

                    if self.with_t3 {
                        // Worker D starts T3 and hits WALL_STOP -> leaves active uncommitted T3 txn:
                        self.inner.put_kv(
                            &outbox_key(
                                SID,
                                outbox_bucket_start(NOW_S) - 38 * OUTBOX_BUCKET_S,
                                Some("d"),
                            ),
                            cron_line("worker-d"),
                        );
                        self.inner.elapsed_s.set(WALL_STOP.as_secs());
                        self.inner.budget.set(self.inner.calls.get() + 64);
                        let rep_d = run(&self.inner, true);
                        assert_eq!(rep_d.status, FlushStatus::Stopped);
                        let cur_t3 = self.inner.get_kv(&cursor_key(SID)).unwrap();
                        *self.t3_txn_id.borrow_mut() =
                            Some(cur_t3["active_txn"]["txn_id"].as_str().unwrap().to_owned());
                    }

                    // Restore normal wall-clock and generous budget for Worker A:
                    self.inner.elapsed_s.set(0);
                    self.inner.budget.set(self.inner.calls.get() + 64);
                }
                self.inner.admin_cas(key, generation, value)
            }
            fn kv_list(
                &self,
                prefix: &str,
                cursor: Option<&str>,
                limit: u32,
            ) -> Result<KvPage, String> {
                self.inner.kv_list(prefix, cursor, limit)
            }
            fn kv_delete(&self, key: &str) -> Result<(), String> {
                self.inner.kv_delete(key)
            }
            fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
                self.inner.admin_fos(req)
            }
            fn admin_remaining_calls(&self) -> u32 {
                self.inner.admin_remaining_calls()
            }
            fn core_cache_lookup(
                &self,
                key: &str,
            ) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
                self.inner.core_cache_lookup(key)
            }
            fn core_cache_replace(
                &self,
                key: &str,
                surrogate_keys: &[&str],
                ttl: Duration,
                update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
            ) -> Result<(), CoreCacheError> {
                self.inner
                    .core_cache_replace(key, surrogate_keys, ttl, update)
            }
            fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
                self.inner.core_cache_purge(surrogate)
            }
            fn vcpu_ms(&self) -> u64 {
                self.inner.vcpu_ms()
            }
            fn admin_elapsed(&self, started: Instant) -> Duration {
                self.inner.admin_elapsed(started)
            }
        }

        let inner = Rt::new();
        inner.set_cursor(NOW_MIN - 2);
        inner.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 0,
                "_audit_outbox": make_entries("t1_audit", 60, NOW_S - 200),
            }),
        );
        inner.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("a"),
            ),
            cron_line("worker-a"),
        );
        // Create uncommitted T1 manifest (Stopped at WALL_STOP):
        inner.elapsed_s.set(WALL_STOP.as_secs());
        inner.budget.set(inner.calls.get() + 64);
        assert_eq!(run(&inner, true).status, FlushStatus::Stopped);
        assert!(inner.cursor().active_txn.is_some());

        inner.elapsed_s.set(0);
        inner.budget.set(inner.calls.get() + 64);
        let race_rt = PreLeaseRaceRt {
            inner,
            with_t3,
            raced: Cell::new(false),
            t3_txn_id: RefCell::new(None),
        };
        let rep_a = log_flush(
            &race_rt,
            SID,
            Some(&target()),
            &OperationalLogSettings::default(),
            true,
            Instant::now(),
        )
        .unwrap();
        assert!(race_rt.raced.get());
        assert_eq!(rep_a.status, FlushStatus::Busy);
        let rows_after = audit_rows(&race_rt.inner);
        assert_eq!(
            rows_after.len(),
            60,
            "stale writer (with_t3={with_t3}) deleted T1's 60 committed FOS audit rows! status={:?}, remaining={}",
            rep_a.status,
            rows_after.len()
        );
        if with_t3 {
            let expected_t3 = race_rt.t3_txn_id.borrow().clone().unwrap();
            let cur_t = race_rt
                .inner
                .get_kv(&cursor_key(SID))
                .and_then(|v| v.get("active_txn").cloned());
            assert_eq!(
                cur_t.as_ref().and_then(|v| v["txn_id"].as_str()),
                Some(expected_t3.as_str()),
                "stale writer deleted or clobbered T3's active_txn! got {cur_t:?}"
            );
        }
    }
}

#[test]
fn legacy_svc_zero_anchor_without_prefix_anchor_fails_closed() {
    let audit_rows = |r: &Rt| -> Vec<Value> {
        r.objects
            .borrow()
            .iter()
            .filter(|(k, _)| k.contains("/admin_audit/"))
            .flat_map(|(_, body)| schema::from_parquet(LogKind::AdminAudit, body.clone()).unwrap())
            .collect()
    };

    let head_entry = json!({
        "actor": "admin",
        "at": NOW_S - 100,
        "event": "service.updated",
        "config_version": 1,
    });
    let head_anchor = svc_entry_anchor(&head_entry);

    // Missing prefix anchor handling across both svc_zero_virtual_base == 0 and > 0:
    // Head-only `svc_zero_anchor` cursors lacking full-slice `svc_prefix_anchor` MUST fail closed
    // and re-archive all 50 entries instead of silently dropping 49 forged middle/boundary entries!
    for (label, archived, virtual_base) in [
        ("branch_2b_zero_vb", 50u64, 0u64),
        ("branch_1b_nonzero_vb", 150u64, 100u64),
    ] {
        let rt = Rt::new();
        rt.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": archived,
                "svc_last_base": 0,
                "svc_zero_anchor": head_anchor,
                "svc_zero_virtual_base": virtual_base,
                "last_flush_s": NOW_S,
                "last_svc_flush_s": NOW_S,
            }),
        );
        let mut entries = vec![head_entry.clone()];
        for i in 1..50usize {
            entries.push(json!({
                "actor": "admin",
                "at": NOW_S - 50 + (i as u64).min(40),
                "event": format!("forged_{label}.{i}"),
                "config_version": i + 1,
            }));
        }
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 0,
                "_audit_outbox": entries,
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some(label),
            ),
            cron_line(label),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);

        let rows = audit_rows(&rt);
        assert_eq!(
            rows.len(),
            50,
            "({label}): head-only svc_zero_anchor cursor failed open and dropped entries! archived={}",
            rows.len()
        );
        assert!(
            rows.iter()
                .any(|r| r["action"] == format!("forged_{label}.1")),
            "({label}): forged entry 1 was silently dropped"
        );
        assert!(
            rows.iter()
                .any(|r| r["action"] == format!("forged_{label}.49")),
            "({label}): forged entry 49 was silently dropped"
        );
        assert_eq!(rt.cursor().svc_outbox_archived, archived + 50);
    }
}

#[test]
fn svc_outbox_u64_max_base_overflow_resets_cleanly() {
    let audit_rows = |r: &Rt| -> Vec<Value> {
        r.objects
            .borrow()
            .iter()
            .filter(|(k, _)| k.contains("/admin_audit/"))
            .flat_map(|(_, body)| schema::from_parquet(LogKind::AdminAudit, body.clone()).unwrap())
            .collect()
    };
    let entries5: Vec<Value> = (0..5usize)
        .map(|i| {
            json!({
                "actor": "admin",
                "at": NOW_S - 50 + i as u64,
                "event": format!("u64_ovf.{i}"),
                "config_version": i + 1,
            })
        })
        .collect();

    // Case (a) archived=0 and Case (b) archived=10 with `_audit_outbox_base = u64::MAX - 2` (len=5 -> base+len overflows u64!):
    for (label, archived) in [("ovf_arch0", 0u64), ("ovf_arch10", 10u64)] {
        let rt = Rt::new();
        rt.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": archived,
                "svc_last_base": 0,
                "last_flush_s": NOW_S - 600,
            }),
        );
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": u64::MAX - 2,
                "_audit_outbox": entries5,
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some(label),
            ),
            cron_line(label),
        );
        rt.budget.set(rt.calls.get() + 64);
        assert_eq!(run(&rt, true).status, FlushStatus::Committed);
        let rows = audit_rows(&rt);
        assert_eq!(
            rows.len(),
            5,
            "m1 ({label}): must cleanly reset overflow base and archive all 5 entries, got {}",
            rows.len()
        );
        assert_eq!(rt.cursor().svc_outbox_archived, archived + 5);
        assert_eq!(
            rt.get_kv("svc:svc1").unwrap()["_audit_outbox_base"].as_u64(),
            Some(archived),
            "m1 ({label}): must rebase overflowed _audit_outbox_base cleanly to {archived}"
        );
    }

    // Case (c): archived near u64::MAX (u64::MAX - 1) + raw_base = u64::MAX - 2 + len = 5 -> must NOT panic or wrap!
    {
        let rt = Rt::new();
        rt.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "svc_outbox_archived": u64::MAX - 1,
                "svc_last_base": u64::MAX - 2,
                "svc_kv_archived": u64::MAX - 1,
                "last_flush_s": NOW_S - 600,
            }),
        );
        rt.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": u64::MAX - 2,
                "_audit_outbox": entries5,
            }),
        );
        rt.put_kv(
            &outbox_key(
                SID,
                outbox_bucket_start(NOW_S) - 40 * OUTBOX_BUCKET_S,
                Some("ovf_arch_max"),
            ),
            cron_line("ovf_arch_max"),
        );
        rt.budget.set(rt.calls.get() + 64);
        let rep = run(&rt, true);
        assert_eq!(rep.status, FlushStatus::Committed);
        assert_eq!(rt.cursor().svc_outbox_archived, u64::MAX - 1);
    }
}

#[test]
fn expired_lease_never_deletes_new_owner_lease_or_active_manifest_or_fos() {
    // Subcase A: Worker A claims cursor lease; clock passes expiry; Worker B steals lease;
    // Worker A calls `release_cursor()` -> MUST NOT clear Worker B's active lease!
    {
        let rt = Rt::new();
        let cursor_a = Cursor {
            scan_min: NOW_MIN - 2,
            cache_min: NOW_MIN - 2,
            lease_owner: Some("owner-a".into()),
            lease_expires_at: NOW_S + LEASE_SECONDS,
            ..Default::default()
        };
        rt.put_kv(&cursor_key(SID), to_value(&cursor_a));
        let lease_a = Lease::new(&rt, NOW_S + LEASE_SECONDS, "owner-a".into(), None);

        rt.now.set(NOW_S + LEASE_SECONDS);
        let cursor_b = Cursor {
            scan_min: NOW_MIN - 2,
            cache_min: NOW_MIN - 2,
            lease_owner: Some("owner-b".into()),
            lease_expires_at: NOW_S + 2 * LEASE_SECONDS,
            ..Default::default()
        };
        rt.put_kv(&cursor_key(SID), to_value(&cursor_b));
        rt.bump(&cursor_key(SID));
        let b_record = rt.get_kv(&cursor_key(SID)).unwrap();

        lease_a.release_cursor(SID, &cursor_a);
        assert_eq!(
            rt.get_kv(&cursor_key(SID)),
            Some(b_record),
            "A: expired Worker A lease.release_cursor() cleared Worker B's active lease!"
        );
    }

    // Subcase B: Mid-flight lease expiry during `stale_svc` / `gc`
    // MUST abort without FOS DELETE, without clearing `active_txn`, and without clearing Worker B's stolen lease!
    struct ExpireUnderLeaseRt {
        inner: Rt,
        expired_once: Cell<bool>,
        fos_deletes: Cell<u32>,
    }
    impl SetupStores for ExpireUnderLeaseRt {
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
    impl Runtime for ExpireUnderLeaseRt {
        fn config(&self, k: &str) -> Result<Option<String>, String> {
            self.inner.config(k)
        }
        fn secret(&self, k: &str) -> Result<Option<String>, String> {
            self.inner.secret(k)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([9; 32])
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
            let ok = self.inner.admin_cas(k, g, v)?;
            if ok && k == cursor_key(SID) && !self.expired_once.replace(true) {
                self.inner.now.set(NOW_S + LEASE_SECONDS + 10);
                let mut stolen = v.clone();
                stolen["lease_owner"] = "worker-b-owner".into();
                stolen["lease_expires_at"] = (NOW_S + 2 * LEASE_SECONDS + 10).into();
                self.inner.put_kv(&cursor_key(SID), stolen);
                self.inner.bump(&cursor_key(SID));
            }
            Ok(ok)
        }
        fn kv_list(&self, p: &str, c: Option<&str>, l: u32) -> Result<KvPage, String> {
            self.inner.kv_list(p, c, l)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.inner.kv_delete(key)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            if req.method == "DELETE" {
                self.fos_deletes.set(self.fos_deletes.get() + 1);
            }
            self.inner.admin_fos(req)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_replace(
            &self,
            key: &str,
            sk: &[&str],
            ttl: Duration,
            u: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.inner.core_cache_replace(key, sk, ttl, u)
        }
        fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
            self.inner.core_cache_purge(surrogate)
        }
        fn vcpu_ms(&self) -> u64 {
            self.inner.vcpu_ms()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    // B1: `stale_svc` abort path
    {
        let inner = Rt::new();
        inner.put_kv(
            "svc:svc1",
            json!({
                "service_id": SID,
                "_audit_outbox_base": 0,
                "_audit_outbox": [{"actor": "a", "at": NOW_S - 10, "event": "new"}],
            }),
        );
        let orphan = "svc1/processed/ops/admin_audit/orphan.parquet".to_string();
        inner
            .objects
            .borrow_mut()
            .insert(orphan.clone(), vec![1, 2, 3]);
        inner.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 4,
                "cache_min": NOW_MIN - 4,
                "active_txn": {
                    "txn_id": "stale-b1",
                    "start_min": NOW_MIN - 4,
                    "svc_range": [0, 1],
                    "svc_observed_base": 0,
                    "svc_prefix_anchor": "mismatch",
                    "outputs": ["svc1/processed/ops/admin_audit/missing.parquet"],
                },
            }),
        );
        inner.budget.set(inner.calls.get() + 64);

        let rt = ExpireUnderLeaseRt {
            inner,
            expired_once: Cell::new(false),
            fos_deletes: Cell::new(0),
        };
        let rep = log_flush(
            &rt,
            SID,
            Some(&target()),
            &OperationalLogSettings::default(),
            true,
            Instant::now(),
        )
        .unwrap();
        assert_eq!(
            rep.status,
            FlushStatus::Stopped,
            "B1: must stop after lease expiry"
        );
        assert_eq!(
            rt.fos_deletes.get(),
            0,
            "B1: must NOT call FOS DELETE after lease expiry!"
        );
        assert!(
            rt.inner.cursor().active_txn.is_some(),
            "B1: must NOT clear active_txn after lease expiry!"
        );
        assert_eq!(
            rt.inner
                .get_kv(&cursor_key(SID))
                .and_then(|v| v["lease_owner"].as_str().map(str::to_owned))
                .as_deref(),
            Some("worker-b-owner"),
            "B1: must NOT clear Worker B's stolen lease!"
        );
    }

    // B2: Committed txn awaiting GC (`gc` path)
    {
        let inner = Rt::new();
        inner.set_cursor(NOW_MIN - 4);
        inner.put_kv(&q("aa"), cron_line("r1"));
        inner.fail_put.set(true);
        run_err(&inner);
        let mut cursor_val = inner.get_kv(&cursor_key(SID)).unwrap();
        cursor_val["txn_id"] = cursor_val["active_txn"]["txn_id"].clone();
        inner.put_kv(&cursor_key(SID), cursor_val);
        inner.fail_put.set(false);
        inner.budget.set(inner.calls.get() + 64);

        let rt = ExpireUnderLeaseRt {
            inner,
            expired_once: Cell::new(false),
            fos_deletes: Cell::new(0),
        };
        let rep = log_flush(
            &rt,
            SID,
            Some(&target()),
            &OperationalLogSettings::default(),
            true,
            Instant::now(),
        )
        .unwrap();
        assert_eq!(
            rep.status,
            FlushStatus::GcPending,
            "B2: gc must defer cleanly on expired lease"
        );
        assert!(
            rt.inner.cursor().active_txn.is_some(),
            "B2: gc must NOT clear active_txn after lease expiry!"
        );
        assert!(
            rt.inner.get_kv(&q("aa")).is_some(),
            "B2: gc must NOT delete outbox key after lease expiry!"
        );
        assert_eq!(
            rt.inner
                .get_kv(&cursor_key(SID))
                .and_then(|v| v["lease_owner"].as_str().map(str::to_owned))
                .as_deref(),
            Some("worker-b-owner"),
            "B2: must NOT clear Worker B's stolen lease!"
        );
    }
}

#[test]
fn flush_u64_max_bucket_and_oldest_min_zero_do_not_panic_or_wrap() {
    let max_key = outbox_key(SID, u64::MAX, Some("ovf"));
    assert_eq!(
        closed_bucket(&max_key, SID, NOW_S),
        None,
        "u64::MAX outbox bucket must not overflow or wrap to closed!"
    );
    let zero_key = outbox_key(SID, 0, Some("z"));
    assert_eq!(closed_bucket(&zero_key, SID, 0), None);
    assert_eq!(closed_bucket(&zero_key, SID, OUTBOX_BUCKET_S), None);
    assert_eq!(closed_bucket(&zero_key, SID, OUTBOX_BUCKET_S * 2), Some(0));
    let legacy_key = outbox_key(SID, NOW_S / 120, None);
    assert_eq!(closed_bucket(&legacy_key, SID, NOW_S), Some(NOW_S / 120));
    let cursor = Cursor::default();
    let due = check_due(
        &cursor,
        &[max_key],
        SID,
        NOW_S,
        &OperationalLogSettings::default(),
        false,
    );
    assert!(due.oldest_s.is_some());

    // oldest_min == Some(0) must not underflow in build_next_cursor or clear_cache!
    let mut cur0 = Cursor {
        scan_min: 10,
        cache_min: 0,
        ..Default::default()
    };
    cur0.pending.nonempty = vec![("api_telemetry".into(), 0, 0, 1, SID.into())];
    cur0.pending.recompute();
    assert_eq!(cur0.pending.oldest_min, Some(0));
    let next = build_next_cursor(&cur0, &PendingTxn::default(), NOW_S);
    assert_eq!(next.cache_min, 0);

    let rt = Rt::new();
    rt.put_kv(&cursor_key(SID), to_value(&cur0));
    rt.now.set(180);
    clear_cache(&rt, SID, Some(LogKind::FosUsage)).unwrap();
    assert_eq!(rt.cursor().cache_min, 0);
}

#[test]
fn stale_svc_low_budget_defers_without_orphan_upload_or_lease_leak() {
    let rt = Rt::new();
    rt.put_kv(
        "svc:svc1",
        json!({
            "service_id": SID,
            "_audit_outbox_base": 0,
            "_audit_outbox": [{"actor": "a", "at": NOW_S - 10, "event": "new"}],
        }),
    );
    let stale_txn = PendingTxn {
        txn_id: "stale-svc-txn-1".into(),
        outputs: vec![
            "processed/telemetry/stale-out-1.parquet".into(),
            "processed/telemetry/stale-out-2.parquet".into(),
        ],
        svc_range: (0, 1),
        svc_observed_base: Some(0),
        svc_prefix_anchor: Some("mismatch".into()),
        ..Default::default()
    };
    rt.put_kv(
        &cursor_key(SID),
        to_value(&Cursor {
            scan_min: NOW_MIN - 2,
            cache_min: NOW_MIN - 2,
            txn_id: "other-committed-txn".into(),
            last_flush_s: NOW_S,
            last_svc_flush_s: Some(NOW_S),
            active_txn: Some(stale_txn),
            ..Default::default()
        }),
    );
    // get cursor(1) + cas_gen cursor(1) + HEAD(1, stops on first 404 or checks both=2) + get svc(1) = 5 calls.
    // Give 5 + 2 = 7 calls total so remaining (2) < delete_calls(1) + cur_get_calls(1) + 1 (3),
    // leaving exactly 2 calls to release the cursor lease (get + cas).
    rt.budget.set(rt.calls.get() + 7);
    let rep = log_flush(
        &rt,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(
        rep.status,
        FlushStatus::Deferred,
        "low-budget stale_svc must return Deferred instead of uploading orphan files"
    );
    assert!(
        rt.objects.borrow().is_empty(),
        "low-budget stale_svc must not upload orphan Parquet files!"
    );
    let cur = rt.cursor();
    assert!(
        cur.active_txn.is_some(),
        "deferred stale_svc active_txn must remain intact for a later tick with budget"
    );
    assert_eq!(
        cur.lease_expires_at, 0,
        "cursor lease must be released when stale_svc returns Deferred"
    );
}

#[test]
fn not_due_cursor_write_uses_single_cas_without_separate_lease() {
    struct OpRt {
        inner: Rt,
        class_a: Cell<u32>,
        class_b: Cell<u32>,
    }
    impl SetupStores for OpRt {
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
    impl Runtime for OpRt {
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
            self.class_b.set(self.class_b.get() + 1);
            self.inner.admin_get(key)
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            self.class_a.set(self.class_a.get() + 1);
            self.inner.admin_cas(key, generation, value)
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.class_a.set(self.class_a.get() + 1);
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.class_a.set(self.class_a.get() + 1);
            self.inner.kv_delete(key)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_replace(
            &self,
            key: &str,
            surrogate_keys: &[&str],
            ttl: Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.inner
                .core_cache_replace(key, surrogate_keys, ttl, update)
        }
        fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
            self.inner.core_cache_purge(surrogate)
        }
        fn vcpu_ms(&self) -> u64 {
            self.inner.vcpu_ms()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    let inner = Rt::new();
    inner.budget.set(inner.calls.get() + 64);
    let rt = OpRt {
        inner,
        class_a: Cell::new(0),
        class_b: Cell::new(0),
    };
    let rep = log_flush(
        &rt,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(rep.status, FlushStatus::NotDue);
    // 1 KV B (get cursor) and 2 KV A (list outbox, cas cursor) — no lease or manifest key ops.
    assert_eq!(rt.class_b.get(), 1);
    assert_eq!(rt.class_a.get(), 2);
    assert_eq!(rt.inner.kv.borrow().len(), 1);
    assert!(rt.inner.get_kv(&cursor_key(SID)).is_some());
}

#[test]
fn floor_gate_skips_scan_outbox_list_and_cas_when_caught_up() {
    let rt = Rt::new();
    rt.put_kv(
        &cursor_key(SID),
        json!({
            "scan_min": NOW_MIN - 2,
            "cache_min": NOW_MIN - 2,
            "last_flush_s": NOW_S - 60,
        }),
    );
    seed_api(&rt, NOW_MIN - 3, &["row1"]);
    let before_calls = rt.calls.get();
    let report = run(&rt, false);
    assert_eq!(report.status, FlushStatus::NotDue);
    assert_eq!(report.lookups, 0);
    assert_eq!(rt.cache_ops.get(), 0);
    assert_eq!(report.next_due_at, Some(NOW_S + 180));
    // Only the 1 initial read (`cursor`), no manifest read, no outbox listing, no lease, no CAS.
    assert_eq!(rt.calls.get() - before_calls, 1);
}

#[test]
fn floor_gate_ignores_unclosed_purge_due_hour_and_opens_when_hour_closes() {
    let open_hour = NOW_MIN / 60;
    let rt = Rt::new();
    rt.put_kv(
        &cursor_key(SID),
        json!({
            "scan_min": NOW_MIN - 2,
            "cache_min": NOW_MIN - 2,
            "last_flush_s": NOW_S - 60,
            "purge_due": [["api_telemetry", open_hour, SID]],
        }),
    );
    let before = rt.calls.get();
    let report = run(&rt, false);
    assert_eq!(report.status, FlushStatus::NotDue);
    assert_eq!(report.lookups, 0);
    assert_eq!(rt.cache_ops.get(), 0);
    assert_eq!(rt.calls.get() - before, 1);
    assert_eq!(report.next_due_at, Some(NOW_S + 180));

    let closed_hour = NOW_MIN / 60 - 1;
    let rt2 = Rt::new();
    rt2.put_kv(
        &cursor_key(SID),
        json!({
            "scan_min": NOW_MIN - 2,
            "cache_min": NOW_MIN - 2,
            "last_flush_s": NOW_S - 60,
            "purge_due": [["api_telemetry", closed_hour, SID]],
        }),
    );
    let before2 = rt2.calls.get();
    let report2 = run(&rt2, false);
    assert_eq!(report2.status, FlushStatus::NotDue);
    assert!(rt2.calls.get() - before2 > 2);
    assert_eq!(
        *rt2.purges.borrow(),
        vec![format!("fla-log-api_telemetry-{SID}-h{closed_hour}")]
    );
}

#[test]
fn commit_reuses_collected_audit_keys_without_listing_audit_prefix_twice() {
    struct CountingRt {
        inner: Rt,
        audit_lists: Cell<u32>,
    }
    impl SetupStores for CountingRt {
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
    impl Runtime for CountingRt {
        fn checks(&self, front_rl: bool) -> Result<Value, String> {
            self.inner.checks(front_rl)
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
        fn config(&self, key: &str) -> Result<Option<String>, String> {
            self.inner.config(key)
        }
        fn secret(&self, key: &str) -> Result<Option<String>, String> {
            self.inner.secret(key)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            self.inner.random()
        }
        fn now(&self) -> u64 {
            self.inner.now()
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
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            if prefix.starts_with("audit:") {
                self.audit_lists.set(self.audit_lists.get() + 1);
            }
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.inner.kv_delete(key)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_replace(
            &self,
            key: &str,
            surrogate_keys: &[&str],
            ttl: Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.inner
                .core_cache_replace(key, surrogate_keys, ttl, update)
        }
        fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
            self.inner.core_cache_purge(surrogate)
        }
        fn vcpu_ms(&self) -> u64 {
            self.inner.vcpu_ms()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    let inner = Rt::new();
    inner.set_cursor(NOW_MIN - 4);
    seed_api(&inner, NOW_MIN - 3, &["a"]);
    inner.put_kv(
        "audit:00000000000000000000",
        json!({"time": NOW_S - 60, "event": "login", "actor": "admin"}),
    );
    inner.put_kv(
        "audit:00000000000000000001",
        json!({"time": NOW_S - 59, "event": "login", "actor": "admin"}),
    );
    inner.put_kv(
        "audit:00000000000000000002",
        json!({"time": NOW_S - 58, "event": "login", "actor": "admin"}),
    );
    inner.put_kv(
        "audit:000000000001",
        json!({"time": NOW_S - 60, "event": "login", "actor": "admin"}),
    );
    let rt = CountingRt {
        inner,
        audit_lists: Cell::new(0),
    };
    let report = log_flush(
        &rt,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(report.status, FlushStatus::Committed);
    assert_eq!(rt.audit_lists.get(), 1);
}

#[test]
fn outbox_hint_skips_list_until_adaptive_poll_interval_and_handles_empty_oldest() {
    struct ListCountRt {
        inner: Rt,
        outbox_lists: Cell<u32>,
    }
    impl SetupStores for ListCountRt {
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
    impl Runtime for ListCountRt {
        fn checks(&self, front_rl: bool) -> Result<Value, String> {
            self.inner.checks(front_rl)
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
        fn config(&self, key: &str) -> Result<Option<String>, String> {
            self.inner.config(key)
        }
        fn secret(&self, key: &str) -> Result<Option<String>, String> {
            self.inner.secret(key)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            self.inner.random()
        }
        fn now(&self) -> u64 {
            self.inner.now()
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
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            if prefix == outbox_stem(SID) {
                self.outbox_lists.set(self.outbox_lists.get() + 1);
            }
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.inner.kv_delete(key)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_replace(
            &self,
            key: &str,
            surrogate_keys: &[&str],
            ttl: Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.inner
                .core_cache_replace(key, surrogate_keys, ttl, update)
        }
        fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
            self.inner.core_cache_purge(surrogate)
        }
        fn vcpu_ms(&self) -> u64 {
            self.inner.vcpu_ms()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    let settings = OperationalLogSettings::default();
    let run_it = |rt: &ListCountRt, manual: bool| {
        rt.inner.cache_ops.set(0);
        log_flush(rt, SID, Some(&target()), &settings, manual, Instant::now()).unwrap()
    };

    // depth == 0 -> oldest_s is None, poll interval is 960s.
    let inner = Rt::new();
    inner.put_kv(
        &cursor_key(SID),
        json!({"scan_min": NOW_MIN - 20, "cache_min": NOW_MIN - 20, "last_flush_s": NOW_S - 400}),
    );
    let rt = ListCountRt {
        inner,
        outbox_lists: Cell::new(0),
    };
    assert_eq!(run_it(&rt, false).status, FlushStatus::NotDue);
    assert_eq!(rt.outbox_lists.get(), 1);
    let stored: OutboxHint =
        serde_json::from_slice(&rt.inner.cache.borrow()[&outbox_hint_key(SID)].0).unwrap();
    assert_eq!((stored.depth, stored.oldest_s), (0, None));
    rt.inner.now.set(NOW_S + 959);
    assert_eq!(run_it(&rt, false).status, FlushStatus::NotDue);
    assert_eq!(rt.outbox_lists.get(), 1);
    rt.inner.now.set(NOW_S + 960);
    assert_eq!(run_it(&rt, false).status, FlushStatus::NotDue);
    assert_eq!(rt.outbox_lists.get(), 2);

    // depth == 1 -> poll interval is 180s (depth >= OUTBOX_DUE_BATCH triggers flush directly).
    let inner = Rt::new();
    let base_bucket = outbox_bucket_start(NOW_S) - 2 * OUTBOX_BUCKET_S;
    inner.put_kv(&outbox_key(SID, base_bucket, None), cron_line("r"));
    inner.put_kv(
        &cursor_key(SID),
        json!({"scan_min": NOW_MIN - 20, "cache_min": NOW_MIN - 20, "last_flush_s": NOW_S - 400}),
    );
    let rt = ListCountRt {
        inner,
        outbox_lists: Cell::new(0),
    };
    assert_eq!(run_it(&rt, false).status, FlushStatus::NotDue);
    assert_eq!(rt.outbox_lists.get(), 1);
    rt.inner.now.set(NOW_S + 179);
    assert_eq!(run_it(&rt, false).status, FlushStatus::NotDue);
    assert_eq!(rt.outbox_lists.get(), 1);
    rt.inner.now.set(NOW_S + 180);
    assert_eq!(run_it(&rt, false).status, FlushStatus::NotDue);
    assert_eq!(rt.outbox_lists.get(), 2);

    // manual bypasses the cached hint.
    let inner = Rt::new();
    inner.put_kv(
        &cursor_key(SID),
        json!({"scan_min": NOW_MIN - 20, "cache_min": NOW_MIN - 20, "last_flush_s": NOW_S - 400}),
    );
    let rt = ListCountRt {
        inner,
        outbox_lists: Cell::new(0),
    };
    assert_eq!(run_it(&rt, false).status, FlushStatus::NotDue);
    assert_eq!(rt.outbox_lists.get(), 1);
    rt.inner.now.set(NOW_S + 30);
    let _ = run_it(&rt, true);
    assert!(rt.outbox_lists.get() >= 2);
}

#[test]
fn idle_flush_skips_lease_and_cursor_write_when_scan_finishes_within_lag() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 5);
    let report = run(&rt, false);
    assert_eq!(report.status, FlushStatus::NotDue);
    assert_eq!(
        rt.kv.borrow()["logs:cursor:svc1"].0,
        1,
        "idle scan_min advance within lag must skip cursor CAS"
    );
    assert_eq!(rt.cursor().scan_min, NOW_MIN - 5);

    // Once closed_end - stored.scan_min reaches the lag cap, the idle scan checkpoints cursor.
    let rt2 = Rt::new();
    rt2.set_cursor(NOW_MIN - 12);
    let report2 = run(&rt2, false);
    assert_eq!(report2.status, FlushStatus::NotDue);
    assert!(
        rt2.kv.borrow()["logs:cursor:svc1"].0 > 1,
        "idle scan past lag cap must persist cursor"
    );
    assert!(rt2.cursor().scan_min > NOW_MIN - 12);
}

#[test]
fn normal_due_flush_kv_op_counts_and_audit_probe_and_cursor_lease_race() {
    struct OpCountRt {
        inner: Rt,
        class_a: Cell<u32>,
        class_b: Cell<u32>,
        audit_lists: Cell<u32>,
        audit_gets: RefCell<Vec<String>>,
        race_on_cursor_claim: Cell<bool>,
        return_cas_gen: bool,
    }
    impl SetupStores for OpCountRt {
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
    impl Runtime for OpCountRt {
        fn checks(&self, front_rl: bool) -> Result<Value, String> {
            self.inner.checks(front_rl)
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
        fn config(&self, key: &str) -> Result<Option<String>, String> {
            self.inner.config(key)
        }
        fn secret(&self, key: &str) -> Result<Option<String>, String> {
            self.inner.secret(key)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            self.inner.random()
        }
        fn now(&self) -> u64 {
            self.inner.now()
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            self.class_b.set(self.class_b.get() + 1);
            if key.starts_with("audit:") {
                self.audit_gets.borrow_mut().push(key.into());
            }
            self.inner.admin_get(key)
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            self.class_a.set(self.class_a.get() + 1);
            if key == cursor_key(SID)
                && value.get("active_txn").is_some()
                && self.race_on_cursor_claim.replace(false)
            {
                let mut winner = value.clone();
                winner["active_txn"]["txn_id"] = "winner".into();
                winner["lease_expires_at"] = (NOW_S + LEASE_SECONDS).into();
                self.inner.put_kv(key, winner);
                self.inner.bump(key);
                return Ok(false);
            }
            self.inner.admin_cas(key, generation, value)
        }
        fn admin_cas_gen(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<(bool, Option<String>), String> {
            let committed = self.admin_cas(key, generation, value)?;
            let new_gen = if committed && self.return_cas_gen {
                self.inner.kv.borrow().get(key).map(|(g, _)| g.to_string())
            } else {
                None
            };
            Ok((committed, new_gen))
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.class_a.set(self.class_a.get() + 1);
            if prefix.starts_with("audit:") {
                self.audit_lists.set(self.audit_lists.get() + 1);
            }
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.class_a.set(self.class_a.get() + 1);
            self.inner.kv_delete(key)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_replace(
            &self,
            key: &str,
            surrogate_keys: &[&str],
            ttl: Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.inner
                .core_cache_replace(key, surrogate_keys, ttl, update)
        }
        fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
            self.inner.core_cache_purge(surrogate)
        }
        fn vcpu_ms(&self) -> u64 {
            self.inner.vcpu_ms()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    // 1. Steady-state due flush: 2 closed outbox keys, known `audit_seq`, already-ready `purge_due`,
    //    no new audit events -> 5 Class A (list outbox, cas_gen cursor, 2 del outbox, cas cursor),
    //    5 Class B when `admin_cas_gen` returns `Some(gen)` (6 Class B on fallback `None`),
    //    0 `audit:` list calls, and the ready hour is purged against old `cache_min`.
    for (return_cas_gen, expected_b) in [(true, 5), (false, 6)] {
        let hour = NOW_MIN / 60 - 2;
        let inner = Rt::new();
        inner.put_kv(
            &cursor_key(SID),
            json!({
                "scan_min": NOW_MIN - 2,
                "cache_min": NOW_MIN - 2,
                "audit_seq": 7,
                "purge_due": [["api_telemetry", hour, SID]],
            }),
        );
        inner.put_kv(&q("a"), cron_line("r1"));
        inner.put_kv(&q("b"), cron_line("r2"));
        let rt = OpCountRt {
            inner,
            class_a: Cell::new(0),
            class_b: Cell::new(0),
            audit_lists: Cell::new(0),
            audit_gets: RefCell::default(),
            race_on_cursor_claim: Cell::new(false),
            return_cas_gen,
        };
        let rep = log_flush(
            &rt,
            SID,
            Some(&target()),
            &OperationalLogSettings::default(),
            true,
            Instant::now(),
        )
        .unwrap();
        assert_eq!(rep.status, FlushStatus::Committed);
        assert_eq!(rt.class_a.get(), 5, "return_cas_gen={return_cas_gen}");
        assert_eq!(
            rt.class_b.get(),
            expected_b,
            "return_cas_gen={return_cas_gen}"
        );
        assert_eq!(rt.audit_lists.get(), 0);
        assert_eq!(*rt.audit_gets.borrow(), vec!["audit:00000000000000000008"]);
        assert_eq!(rep.purged, 1);
        assert!(rt.inner.cursor().purge_due.is_empty());
        assert_eq!(rt.inner.kv.borrow().len(), 1);
        assert!(rt.inner.cursor().active_txn.is_none());
    }

    // 2. When 2 new audit events exist (`+1`, `+2`), probing `+1`, `+2`, `+3` stops at `None`
    //    with 0 `audit:` list calls and prefetches both without re-fetching.
    let inner = Rt::new();
    inner.put_kv(
        &cursor_key(SID),
        json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 2, "audit_seq": 7}),
    );
    inner.put_kv(&q("a"), cron_line("r1"));
    inner.put_kv(
        "audit:00000000000000000008",
        json!({"time": NOW_S - 60, "actor": "u", "action": "login"}),
    );
    inner.put_kv(
        "audit:00000000000000000009",
        json!({"time": NOW_S - 50, "actor": "u", "action": "logout"}),
    );
    let rt = OpCountRt {
        inner,
        class_a: Cell::new(0),
        class_b: Cell::new(0),
        audit_lists: Cell::new(0),
        audit_gets: RefCell::default(),
        race_on_cursor_claim: Cell::new(false),
        return_cas_gen: true,
    };
    let rep = log_flush(
        &rt,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(rep.status, FlushStatus::Committed);
    assert_eq!(rt.audit_lists.get(), 0);
    assert_eq!(
        *rt.audit_gets.borrow(),
        vec![
            "audit:00000000000000000008",
            "audit:00000000000000000009",
            "audit:00000000000000000010",
        ]
    );
    assert_eq!(rt.inner.cursor().audit_seq, Some(9));
    assert_eq!(string_rows(&rt.inner, "admin_audit").len(), 2);

    // 3. Losing the cursor claim CAS returns Busy without uploading FOS files.
    let inner = Rt::new();
    inner.set_cursor(NOW_MIN - 4);
    seed_api(&inner, NOW_MIN - 3, &["a"]);
    let rt = OpCountRt {
        inner,
        class_a: Cell::new(0),
        class_b: Cell::new(0),
        audit_lists: Cell::new(0),
        audit_gets: RefCell::default(),
        race_on_cursor_claim: Cell::new(true),
        return_cas_gen: true,
    };
    let rep = log_flush(
        &rt,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(rep.status, FlushStatus::Busy);
    assert_eq!(rt.inner.puts.get(), 0);
}

#[test]
fn audit_probe_handles_0_1_2_3_plus_and_error_fallback() {
    struct AuditProbeRt {
        inner: Rt,
        audit_lists: Cell<u32>,
        audit_gets: RefCell<Vec<String>>,
        fail_probe_key: Option<&'static str>,
        fail_probe_once: Cell<bool>,
    }
    impl SetupStores for AuditProbeRt {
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
    impl Runtime for AuditProbeRt {
        fn checks(&self, front_rl: bool) -> Result<Value, String> {
            self.inner.checks(front_rl)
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
        fn config(&self, key: &str) -> Result<Option<String>, String> {
            self.inner.config(key)
        }
        fn secret(&self, key: &str) -> Result<Option<String>, String> {
            self.inner.secret(key)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            self.inner.random()
        }
        fn now(&self) -> u64 {
            self.inner.now()
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            if key.starts_with("audit:") {
                self.audit_gets.borrow_mut().push(key.into());
                if self.fail_probe_key == Some(key) && self.fail_probe_once.replace(false) {
                    return Err("injected_audit_probe_error".into());
                }
            }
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
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            if prefix.starts_with("audit:") {
                self.audit_lists.set(self.audit_lists.get() + 1);
            }
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.inner.kv_delete(key)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_replace(
            &self,
            key: &str,
            surrogate_keys: &[&str],
            ttl: Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.inner
                .core_cache_replace(key, surrogate_keys, ttl, update)
        }
        fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
            self.inner.core_cache_purge(surrogate)
        }
        fn vcpu_ms(&self) -> u64 {
            self.inner.vcpu_ms()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    for (count, expected_lists, expected_gets) in [
        (0u64, 0u32, vec!["audit:00000000000000000008"]),
        (
            1,
            0,
            vec!["audit:00000000000000000008", "audit:00000000000000000009"],
        ),
        (
            2,
            0,
            vec![
                "audit:00000000000000000008",
                "audit:00000000000000000009",
                "audit:00000000000000000010",
            ],
        ),
        (
            4,
            1,
            vec![
                "audit:00000000000000000008",
                "audit:00000000000000000009",
                "audit:00000000000000000010",
                "audit:00000000000000000011",
            ],
        ),
    ] {
        let inner = Rt::new();
        inner.put_kv(
            &cursor_key(SID),
            json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 2, "audit_seq": 7}),
        );
        inner.put_kv(&q("a"), cron_line("r1"));
        for i in 1..=count {
            inner.put_kv(
                &format!("audit:{:020}", 7 + i),
                json!({"time": NOW_S - 60 + i, "actor": "u", "action": format!("ev{i}")}),
            );
        }
        let rt = AuditProbeRt {
            inner,
            audit_lists: Cell::new(0),
            audit_gets: RefCell::default(),
            fail_probe_key: None,
            fail_probe_once: Cell::new(false),
        };
        let rep = log_flush(
            &rt,
            SID,
            Some(&target()),
            &OperationalLogSettings::default(),
            true,
            Instant::now(),
        )
        .unwrap();
        assert_eq!(rep.status, FlushStatus::Committed, "count={count}");
        assert_eq!(rt.audit_lists.get(), expected_lists, "count={count}");
        assert_eq!(*rt.audit_gets.borrow(), expected_gets, "count={count}");
        assert_eq!(
            rt.inner.cursor().audit_seq,
            Some(7 + count),
            "count={count}"
        );
        assert_eq!(
            string_rows(&rt.inner, "admin_audit").len(),
            count as usize,
            "count={count}"
        );
    }

    // Probe error falls back to `list_keys("audit:", 11)`.
    let inner = Rt::new();
    inner.put_kv(
        &cursor_key(SID),
        json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 2, "audit_seq": 7}),
    );
    inner.put_kv(&q("a"), cron_line("r1"));
    inner.put_kv(
        "audit:00000000000000000008",
        json!({"time": NOW_S - 60, "actor": "u", "action": "err_fallback"}),
    );
    let rt = AuditProbeRt {
        inner,
        audit_lists: Cell::new(0),
        audit_gets: RefCell::default(),
        fail_probe_key: Some("audit:00000000000000000008"),
        fail_probe_once: Cell::new(true),
    };
    let rep = log_flush(
        &rt,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(rep.status, FlushStatus::Committed);
    assert_eq!(rt.audit_lists.get(), 1);
    assert_eq!(rt.inner.cursor().audit_seq, Some(8));
    assert_eq!(string_rows(&rt.inner, "admin_audit").len(), 1);

    // Missing `audit_seq` probes starting at sequence 0.
    for (count, expected_lists, expected_gets) in [
        (0u64, 0u32, vec!["audit:00000000000000000000"]),
        (
            2,
            0,
            vec![
                "audit:00000000000000000000",
                "audit:00000000000000000001",
                "audit:00000000000000000002",
            ],
        ),
        (
            4,
            1,
            vec![
                "audit:00000000000000000000",
                "audit:00000000000000000001",
                "audit:00000000000000000002",
                "audit:00000000000000000003",
            ],
        ),
    ] {
        let inner = Rt::new();
        inner.put_kv(
            &cursor_key(SID),
            json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 2}),
        );
        inner.put_kv(&q("a"), cron_line("r1"));
        for i in 0..count {
            inner.put_kv(
                &format!("audit:{i:020}"),
                json!({"time": NOW_S - 60 + i, "actor": "u", "action": format!("ev{i}")}),
            );
        }
        let rt = AuditProbeRt {
            inner,
            audit_lists: Cell::new(0),
            audit_gets: RefCell::default(),
            fail_probe_key: None,
            fail_probe_once: Cell::new(false),
        };
        let rep = log_flush(
            &rt,
            SID,
            Some(&target()),
            &OperationalLogSettings::default(),
            true,
            Instant::now(),
        )
        .unwrap();
        assert_eq!(rep.status, FlushStatus::Committed, "count={count}");
        assert_eq!(rt.audit_lists.get(), expected_lists, "count={count}");
        assert_eq!(*rt.audit_gets.borrow(), expected_gets, "count={count}");
        assert_eq!(
            rt.inner.cursor().audit_seq,
            count.checked_sub(1),
            "count={count}"
        );
    }
}

#[test]
fn resume_skips_uploaded_outputs_and_repairs_only_missing_ones() {
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    seed_api(&rt, NOW_MIN - 3, &["api-1"]);
    rt.put_kv(&q("aa"), cron_line("cron-1"));
    rt.fail_put.set(true);
    run_err(&rt);
    let txn = rt.get_kv("logs:cursor:svc1").unwrap()["active_txn"].clone();
    let outputs: Vec<String> = serde_json::from_value(txn["outputs"].clone()).unwrap();
    assert_eq!(outputs.len(), 2);
    // Simulate step 4 having uploaded outputs[0] before crashing prior to outputs[1].
    rt.objects
        .borrow_mut()
        .insert(outputs[0].clone(), vec![1, 2, 3]);
    rt.puts.set(0);
    rt.fail_put.set(false);
    assert_eq!(run(&rt, true).status, FlushStatus::Committed);
    assert_eq!(
        rt.puts.get(),
        1,
        "resume should HEAD both outputs and PUT only the missing file"
    );
    assert_eq!(rt.objects.borrow()[&outputs[0]], vec![1, 2, 3]);
    assert_eq!(rt.get_kv(&q("aa")), None);
    assert!(rt.cursor().active_txn.is_none());
}

#[test]
fn log_flush_reserving_defers_on_stale_cursor_confirmation() {
    struct StaleCursorRt<'a> {
        inner: &'a Rt,
        cursor_gets: Cell<u32>,
        fail_on: u32,
        err: &'static str,
    }
    impl<'a> StaleCursorRt<'a> {
        fn new(inner: &'a Rt, fail_on: u32, err: &'static str) -> Self {
            Self {
                inner,
                cursor_gets: Cell::new(0),
                fail_on,
                err,
            }
        }
    }
    impl SetupStores for StaleCursorRt<'_> {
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
    impl Runtime for StaleCursorRt<'_> {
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
            if key == "logs:cursor:svc1" {
                let call = self.cursor_gets.get() + 1;
                self.cursor_gets.set(call);
                if call == self.fail_on {
                    return Err(self.err.into());
                }
            }
            self.inner.admin_get(key)
        }
        fn admin_cas(&self, k: &str, g: Option<&str>, v: &Value) -> Result<bool, String> {
            self.inner.admin_cas(k, g, v)
        }
        fn kv_list(&self, p: &str, c: Option<&str>, l: u32) -> Result<KvPage, String> {
            self.inner.kv_list(p, c, l)
        }
        fn kv_delete(&self, k: &str) -> Result<(), String> {
            self.inner.kv_delete(k)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn core_cache_lookup(&self, k: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.inner.core_cache_lookup(k)
        }
        fn core_cache_replace(
            &self,
            k: &str,
            sk: &[&str],
            ttl: Duration,
            u: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.inner.core_cache_replace(k, sk, ttl, u)
        }
        fn core_cache_purge(&self, s: &str) -> Result<(), CoreCacheError> {
            self.inner.core_cache_purge(s)
        }
        fn vcpu_ms(&self) -> u64 {
            self.inner.vcpu_ms()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    // 1. Initial load_cursor read returns stale confirmation -> Deferred.
    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 4);
    seed_api(&rt, NOW_MIN - 3, &["api-1"]);
    let stale = StaleCursorRt::new(&rt, 1, STALE_CONFIRMATION_ERR);
    let rep = log_flush_reserving(
        &stale,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
        0,
    )
    .unwrap();
    assert_eq!(rep.status, FlushStatus::Deferred);
    assert_eq!(stale.cursor_gets.get(), 1);

    // Non-stale cursor errors still propagate as Err.
    let other_err = StaleCursorRt::new(&rt, 1, "admin_state_lookup_failed");
    assert_eq!(
        log_flush_reserving(
            &other_err,
            SID,
            Some(&target()),
            &OperationalLogSettings::default(),
            true,
            Instant::now(),
            0,
        )
        .unwrap_err(),
        "admin_state_lookup_failed"
    );

    let prepare_resumable = || {
        let rt = Rt::new();
        rt.set_cursor(NOW_MIN - 4);
        seed_api(&rt, NOW_MIN - 3, &["api-1"]);
        rt.fail_put.set(true);
        run_err(&rt);
        let txn = rt.get_kv("logs:cursor:svc1").unwrap()["active_txn"].clone();
        let outputs: Vec<String> = serde_json::from_value(txn["outputs"].clone()).unwrap();
        assert_eq!(outputs.len(), 1);
        for key in outputs {
            rt.objects.borrow_mut().insert(key, vec![1, 2, 3]);
        }
        rt.fail_put.set(false);
        rt.cache_ops.set(0);
        rt
    };

    // 2. commit_cursor_update fallback cursor read (call 2) returns stale -> Deferred,
    // leaving active_txn intact for the next tick.
    let rt2 = prepare_resumable();
    let stale2 = StaleCursorRt::new(&rt2, 2, STALE_CONFIRMATION_ERR);
    let rep2 = log_flush_reserving(
        &stale2,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
        0,
    )
    .unwrap();
    assert_eq!(rep2.status, FlushStatus::Deferred);
    assert_eq!(stale2.cursor_gets.get(), 3);
    assert!(rt2.cursor().active_txn.is_some());

    // 3. Post-resume reload load_cursor (call 3) returns stale -> Deferred,
    // preserving the already-committed cursor state (active_txn cleared).
    let rt3 = prepare_resumable();
    let stale3 = StaleCursorRt::new(&rt3, 3, STALE_CONFIRMATION_ERR);
    let rep3 = log_flush_reserving(
        &stale3,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
        0,
    )
    .unwrap();
    assert_eq!(rep3.status, FlushStatus::Deferred);
    assert_eq!(stale3.cursor_gets.get(), 3);
    assert!(rt3.cursor().active_txn.is_none());
}

#[test]
fn two_closed_outbox_buckets_are_due_once_interval_floor_passes() {
    let settings = OperationalLogSettings::default();
    let now = 1_700_000 * 1_000;
    let bucket = outbox_bucket_start(now) - 3 * OUTBOX_BUCKET_S;
    let key = |offset: u64| {
        format!(
            "{}{:010}",
            crate::telemetry::outbox_stem("svc"),
            bucket - offset * OUTBOX_BUCKET_S
        )
    };
    let cursor = Cursor {
        last_flush_s: now - u64::from(settings.flush_min_interval_s),
        ..Cursor::default()
    };
    assert!(
        !check_due(&cursor, &[key(0)], "svc", now, &settings, false).due,
        "a single fresh closed bucket must wait so a flush's own cron_runs row does not self-trigger"
    );
    let two = vec![key(0), key(1)];
    assert!(
        check_due(&cursor, &two, "svc", now, &settings, false).due,
        "two closed buckets (~10m) must trigger flush promptly instead of waiting 40m for 8"
    );
}

#[test]
fn outbox_hint_polls_single_closed_bucket_promptly() {
    assert_eq!(outbox_poll_s(0), 960);
    assert_eq!(outbox_poll_s(1), 180);

    let rt = Rt::new();
    let base_bucket = outbox_bucket_start(NOW_S) - 2 * OUTBOX_BUCKET_S;
    for i in 0..2u64 {
        rt.put_kv(
            &outbox_key(SID, base_bucket - i * OUTBOX_BUCKET_S, None),
            cron_line(&format!("r{i}")),
        );
    }
    rt.put_kv(
        &cursor_key(SID),
        json!({"scan_min": NOW_MIN - 20, "cache_min": NOW_MIN - 20, "last_flush_s": NOW_S - 400}),
    );
    let report = run(&rt, false);
    assert_eq!(report.status, FlushStatus::Committed);
    assert_eq!(string_rows(&rt, "cron_runs").len(), 2);
}

#[test]
fn due_flush_leaves_kv_coord_put_headroom_and_stale_cursor_sets_retry_due() {
    // 1. A due flush with a full pending backlog must leave strictly more than 8 Core Cache ops
    // free so `sdk.rs`'s `kv_coord_put` guard (`cache_ops + 8 < CACHE_OP_BUDGET`) can persist
    // `dead_generation` on a 412 conflict (and `cron:state` coordination afterward).
    let rt = Rt::new();
    let entries: Vec<Value> = (0..80u64)
        .map(|i| {
            let minute = NOW_MIN - 200 + i;
            seed_api(&rt, minute, &[&format!("r{i}")]);
            json!(["api_telemetry", minute, 0, 1, SID])
        })
        .collect();
    let purge_due: Vec<Value> = (10..26u64)
        .map(|h| json!(["api_telemetry", (NOW_MIN / 60).saturating_sub(h), SID]))
        .collect();
    rt.put_kv(
        "logs:cursor:svc1",
        json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 200, "global_end": 0,
               "purge_due": purge_due,
               "pending": {"rows": 80, "oldest_min": NOW_MIN - 200, "nonempty": entries}}),
    );
    rt.cache_ops.set(1);
    let rep = log_flush(
        &rt,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(rep.status, FlushStatus::Committed);
    assert!(
        rt.cache_ops.get() + 8 < CACHE_OP_BUDGET,
        "flush used {} cache ops, leaving insufficient headroom for sdk.rs kv_coord_put (needs < {})",
        rt.cache_ops.get(),
        CACHE_OP_BUDGET - 8
    );

    // 2. Stale cursor confirmation returns Deferred with a bounded retry timestamp, and commits
    // once the next tick reads the fresh cursor.
    struct FlakyStaleRt<'a> {
        inner: &'a Rt,
        stale_remaining: Cell<u32>,
    }
    impl SetupStores for FlakyStaleRt<'_> {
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
    impl Runtime for FlakyStaleRt<'_> {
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
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            if key == cursor_key(SID) && self.stale_remaining.get() > 0 {
                self.stale_remaining.set(self.stale_remaining.get() - 1);
                return Err(STALE_CONFIRMATION_ERR.into());
            }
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
        fn admin_cas_gen(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<(bool, Option<String>), String> {
            self.inner.admin_cas_gen(key, generation, value)
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.inner.kv_delete(key)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn core_cache_lookup(
            &self,
            key: &str,
        ) -> Result<Option<crate::shell::CoreCacheEntry>, crate::shell::CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_put(
            &self,
            key: &str,
            surrogates: &[&str],
            ttl: Duration,
            body: Vec<u8>,
            meta: Vec<u8>,
        ) -> Result<(), crate::shell::CoreCacheError> {
            self.inner.core_cache_put(key, surrogates, ttl, body, meta)
        }
        fn core_cache_purge(&self, key: &str) -> Result<(), crate::shell::CoreCacheError> {
            self.inner.core_cache_purge(key)
        }
        fn cache_ops(&self) -> u32 {
            self.inner.cache_ops()
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    let rt2 = Rt::new();
    let base_bucket = outbox_bucket_start(NOW_S) - 2 * OUTBOX_BUCKET_S;
    for i in 0..2u64 {
        rt2.put_kv(
            &outbox_key(SID, base_bucket - i * OUTBOX_BUCKET_S, None),
            cron_line(&format!("c{i}")),
        );
    }
    rt2.put_kv(
        &cursor_key(SID),
        json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 2, "last_flush_s": NOW_S - 400}),
    );
    let flaky = FlakyStaleRt {
        inner: &rt2,
        stale_remaining: Cell::new(1),
    };
    let deferred = log_flush_reserving(
        &flaky,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
        0,
    )
    .unwrap();
    assert_eq!(deferred.status, FlushStatus::Deferred);
    assert_eq!(
        deferred.next_due_at,
        Some(NOW_S + crate::admin::schedule::BUSY_RETRY_S)
    );
    let recovered = log_flush_reserving(
        &flaky,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
        0,
    )
    .unwrap();
    assert_eq!(recovered.status, FlushStatus::Committed);
    assert_eq!(string_rows(&rt2, "cron_runs").len(), 2);
}

#[test]
fn outbox_collection_stops_immediately_on_take_rejection() {
    struct CountingRawRt<'a> {
        inner: &'a Rt,
        raw_gets: Cell<u32>,
    }
    impl SetupStores for CountingRawRt<'_> {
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
    impl Runtime for CountingRawRt<'_> {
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
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            self.inner.admin_get(key)
        }
        fn admin_get_raw(&self, key: &str) -> Result<Option<crate::admin::RawRecord>, String> {
            self.raw_gets.set(self.raw_gets.get() + 1);
            let record = self.inner.admin_get(key)?;
            Ok(record.and_then(|r| {
                r.value["ndjson"]
                    .as_str()
                    .map(|body| crate::admin::RawRecord {
                        generation: r.generation,
                        body: body.to_owned(),
                    })
            }))
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            self.inner.admin_cas(key, generation, value)
        }
        fn admin_cas_gen(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<(bool, Option<String>), String> {
            self.inner.admin_cas_gen(key, generation, value)
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.inner.kv_delete(key)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn core_cache_lookup(
            &self,
            key: &str,
        ) -> Result<Option<crate::shell::CoreCacheEntry>, crate::shell::CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_put(
            &self,
            key: &str,
            surrogates: &[&str],
            ttl: Duration,
            body: Vec<u8>,
            meta: Vec<u8>,
        ) -> Result<(), crate::shell::CoreCacheError> {
            self.inner.core_cache_put(key, surrogates, ttl, body, meta)
        }
        fn core_cache_purge(&self, key: &str) -> Result<(), crate::shell::CoreCacheError> {
            self.inner.core_cache_purge(key)
        }
        fn cache_ops(&self) -> u32 {
            self.inner.cache_ops()
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 2);
    let base_bucket = outbox_bucket_start(NOW_S) - 20 * OUTBOX_BUCKET_S;
    let first_lines: String = (0..MAX_GROUPS as i64)
        .map(|h| {
            let ts = (NOW_S as i64 - (h + 1) * 3_600) * 1_000;
            format!(
                "{}\n",
                json!({"kind":"cron_runs","timestamp":ts,"event_id":format!("g{h}"),"service_id":SID,"severity":"info","cron_kind":"request_ingest"})
            )
        })
        .collect();
    rt.put_kv(
        &outbox_key(SID, base_bucket, None),
        json!({"ndjson": first_lines}),
    );
    for i in 1..15u64 {
        let ts = (NOW_S as i64 - (MAX_GROUPS as i64 + i as i64 + 1) * 3_600) * 1_000;
        let line = json!({"kind":"cron_runs","timestamp":ts,"event_id":format!("x{i}"),"service_id":SID,"severity":"info","cron_kind":"request_ingest"}).to_string();
        rt.put_kv(
            &outbox_key(SID, base_bucket + i * OUTBOX_BUCKET_S, None),
            json!({"ndjson": line}),
        );
    }

    let counting = CountingRawRt {
        inner: &rt,
        raw_gets: Cell::new(0),
    };
    let report = log_flush(
        &counting,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(report.status, FlushStatus::Committed);
    assert!(report.behind);
    assert_eq!(
        counting.raw_gets.get(),
        2,
        "must close Outbox class on first !take instead of reading remaining backlog"
    );
    assert_eq!(string_rows(&rt, "cron_runs").len(), MAX_GROUPS);
}

#[test]
fn collect_vcpu_soft_stop_fires_without_multiple_of_eight_included() {
    struct SlowCollectRt<'a> {
        inner: &'a Rt,
        raw_gets: Cell<u32>,
        vcpu: Cell<u64>,
    }
    impl SetupStores for SlowCollectRt<'_> {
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
    impl Runtime for SlowCollectRt<'_> {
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
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            self.inner.admin_get(key)
        }
        fn admin_get_raw(&self, key: &str) -> Result<Option<crate::admin::RawRecord>, String> {
            self.raw_gets.set(self.raw_gets.get() + 1);
            self.vcpu.set(FLUSH_VCPU_SOFT_MS);
            let record = self.inner.admin_get(key)?;
            Ok(record.and_then(|r| {
                r.value["ndjson"]
                    .as_str()
                    .map(|body| crate::admin::RawRecord {
                        generation: r.generation,
                        body: body.to_owned(),
                    })
            }))
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            self.inner.admin_cas(key, generation, value)
        }
        fn admin_cas_gen(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<(bool, Option<String>), String> {
            self.inner.admin_cas_gen(key, generation, value)
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.inner.kv_delete(key)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn core_cache_lookup(
            &self,
            key: &str,
        ) -> Result<Option<crate::shell::CoreCacheEntry>, crate::shell::CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_put(
            &self,
            key: &str,
            surrogates: &[&str],
            ttl: Duration,
            body: Vec<u8>,
            meta: Vec<u8>,
        ) -> Result<(), crate::shell::CoreCacheError> {
            self.inner.core_cache_put(key, surrogates, ttl, body, meta)
        }
        fn core_cache_purge(&self, key: &str) -> Result<(), crate::shell::CoreCacheError> {
            self.inner.core_cache_purge(key)
        }
        fn cache_ops(&self) -> u32 {
            self.inner.cache_ops()
        }
        fn vcpu_ms(&self) -> u64 {
            self.vcpu.get()
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 2);
    let base_bucket = outbox_bucket_start(NOW_S) - 12 * OUTBOX_BUCKET_S;
    for i in 0..8u64 {
        rt.put_kv(
            &outbox_key(SID, base_bucket + i * OUTBOX_BUCKET_S, None),
            cron_line(&format!("s{i}")),
        );
    }
    let slow = SlowCollectRt {
        inner: &rt,
        raw_gets: Cell::new(0),
        vcpu: Cell::new(0),
    };
    let report = log_flush(
        &slow,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(report.status, FlushStatus::Committed);
    assert!(report.behind);
    assert_eq!(
        slow.raw_gets.get(),
        1,
        "must stop after the first included source crosses FLUSH_VCPU_SOFT_MS"
    );
    assert_eq!(string_rows(&rt, "cron_runs").len(), 1);
}

#[test]
fn collect_guards_native_kv_reads_with_kv_ops_remaining() {
    struct KvBudgetRt<'a> {
        inner: &'a Rt,
        kv_ops: Cell<u32>,
        auth_reads: Cell<u32>,
        outbox_reads: Cell<u32>,
    }
    impl SetupStores for KvBudgetRt<'_> {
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
    impl Runtime for KvBudgetRt<'_> {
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
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            self.kv_ops.set(self.kv_ops.get() + 1);
            if key.starts_with("audit:") {
                self.auth_reads.set(self.auth_reads.get() + 1);
            }
            self.inner.admin_get(key)
        }
        fn admin_get_raw(&self, key: &str) -> Result<Option<crate::admin::RawRecord>, String> {
            self.kv_ops.set(self.kv_ops.get() + 1);
            self.outbox_reads.set(self.outbox_reads.get() + 1);
            let record = self.inner.admin_get(key)?;
            Ok(record.and_then(|r| {
                r.value["ndjson"]
                    .as_str()
                    .map(|body| crate::admin::RawRecord {
                        generation: r.generation,
                        body: body.to_owned(),
                    })
            }))
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            self.kv_ops.set(self.kv_ops.get() + 1);
            self.inner.admin_cas(key, generation, value)
        }
        fn admin_cas_gen(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<(bool, Option<String>), String> {
            self.kv_ops.set(self.kv_ops.get() + 1);
            self.inner.admin_cas_gen(key, generation, value)
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.kv_ops.set(self.kv_ops.get() + 1);
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.kv_ops.set(self.kv_ops.get() + 1);
            self.inner.kv_delete(key)
        }
        fn kv_ops(&self) -> u32 {
            self.kv_ops.get()
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn core_cache_lookup(
            &self,
            key: &str,
        ) -> Result<Option<crate::shell::CoreCacheEntry>, crate::shell::CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_put(
            &self,
            key: &str,
            surrogates: &[&str],
            ttl: Duration,
            body: Vec<u8>,
            meta: Vec<u8>,
        ) -> Result<(), crate::shell::CoreCacheError> {
            self.inner.core_cache_put(key, surrogates, ttl, body, meta)
        }
        fn core_cache_purge(&self, key: &str) -> Result<(), crate::shell::CoreCacheError> {
            self.inner.core_cache_purge(key)
        }
        fn cache_ops(&self) -> u32 {
            self.inner.cache_ops()
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    let rt = Rt::new();
    rt.set_cursor(NOW_MIN - 2);
    let base_bucket = outbox_bucket_start(NOW_S) - 8 * OUTBOX_BUCKET_S;
    for i in 0..4u64 {
        rt.put_kv(
            &outbox_key(SID, base_bucket + i * OUTBOX_BUCKET_S, None),
            cron_line(&format!("o{i}")),
        );
    }
    for seq in 0..10u64 {
        rt.put_kv(
            &format!("audit:{seq:020}"),
            json!({"time": NOW_S - 60, "action": "login", "actor": "a@example.com"}),
        );
    }
    let budgeted = KvBudgetRt {
        inner: &rt,
        // Start with 13 KV ops left: load_cursor (1) + outbox list (1) + 3 audit probes (3)
        // + audit list (1) = 6, leaving 7 (`kv_after = 5`, `kv_spare = 2`). Round 0 reads 1
        // outbox key (leaving 6, `kv_after = 6`, `kv_spare = 0`), so remaining outbox and
        // unprefetched Auth keys both stop before exceeding KV_OP_BUDGET.
        kv_ops: Cell::new(crate::shell::KV_OP_BUDGET - 13),
        auth_reads: Cell::new(0),
        outbox_reads: Cell::new(0),
    };
    let report = log_flush(
        &budgeted,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        true,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(report.status, FlushStatus::Committed);
    assert!(report.behind);
    assert_eq!(
        budgeted.outbox_reads.get(),
        1,
        "must stop reading Outbox keys once kv_ops_remaining headroom is low"
    );
    assert_eq!(
        budgeted.auth_reads.get(),
        3,
        "must not issue unprefetched native KV Auth reads once kv_ops_remaining headroom is low"
    );
    assert_eq!(rt.cursor().audit_seq, Some(2));
    assert_eq!(string_rows(&rt, "cron_runs").len(), 1);
    assert!(budgeted.kv_ops.get() <= crate::shell::KV_OP_BUDGET);
}

#[test]
fn claim_412_recovers_via_fresh_cursor_without_looping_busy() {
    struct StalePopRt<'a> {
        inner: &'a Rt,
        token: Option<&'static str>,
        stale_gen: String,
        stale_val: Value,
        serve_stale_local: Cell<bool>,
        fresh_result: RefCell<Option<Result<Option<Record>, String>>>,
        fresh_calls: Cell<u32>,
        cas_attempts: RefCell<Vec<Option<String>>>,
    }
    impl SetupStores for StalePopRt<'_> {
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
    impl Runtime for StalePopRt<'_> {
        fn config(&self, k: &str) -> Result<Option<String>, String> {
            self.inner.config(k)
        }
        fn secret(&self, k: &str) -> Result<Option<String>, String> {
            if k == "fastly_token" {
                return Ok(self.token.map(str::to_owned));
            }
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
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            if key == cursor_key(SID) && self.serve_stale_local.get() {
                return Ok(Some(Record {
                    generation: self.stale_gen.clone(),
                    value: self.stale_val.clone(),
                }));
            }
            self.inner.admin_get(key)
        }
        fn admin_get_fresh(&self, key: &str, _token: &str) -> Result<Option<Record>, String> {
            if key == cursor_key(SID) {
                self.fresh_calls.set(self.fresh_calls.get() + 1);
                if let Some(res) = self.fresh_result.borrow_mut().take() {
                    return res;
                }
            }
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
        fn admin_cas_gen(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<(bool, Option<String>), String> {
            if key == cursor_key(SID) {
                self.cas_attempts
                    .borrow_mut()
                    .push(generation.map(str::to_owned));
            }
            let committed = self.inner.admin_cas(key, generation, value)?;
            let next_gen = committed
                .then(|| self.inner.kv.borrow().get(key).map(|(g, _)| g.to_string()))
                .flatten();
            Ok((committed, next_gen))
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.inner.kv_delete(key)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn core_cache_lookup(
            &self,
            key: &str,
        ) -> Result<Option<crate::shell::CoreCacheEntry>, crate::shell::CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_put(
            &self,
            key: &str,
            surrogates: &[&str],
            ttl: Duration,
            body: Vec<u8>,
            meta: Vec<u8>,
        ) -> Result<(), crate::shell::CoreCacheError> {
            self.inner.core_cache_put(key, surrogates, ttl, body, meta)
        }
        fn core_cache_purge(&self, key: &str) -> Result<(), crate::shell::CoreCacheError> {
            self.inner.core_cache_purge(key)
        }
        fn cache_ops(&self) -> u32 {
            self.inner.cache_ops()
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    // 1. Same logical cursor, newer generation (POP-local stale gen with missing kv_coord):
    // refreshes once and retries CAS directly to commit on the same run.
    let make_outbox_rt = || {
        let rt = Rt::new();
        let stale_val =
            json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 2, "last_flush_s": NOW_S - 400});
        rt.kv
            .borrow_mut()
            .insert(cursor_key(SID), (2, stale_val.clone()));
        let base_bucket = outbox_bucket_start(NOW_S) - 2 * OUTBOX_BUCKET_S;
        for i in 0..2u64 {
            rt.put_kv(
                &outbox_key(SID, base_bucket - i * OUTBOX_BUCKET_S, None),
                cron_line(&format!("f{i}")),
            );
        }
        // Leaves room for cursor read, audit probe, claim/commit, and 2 outbox deletes within 54 ops.
        rt.cache_ops.set(46);
        (rt, stale_val)
    };
    let (rt1, stale_val1) = make_outbox_rt();
    let stale_pop1 = StalePopRt {
        inner: &rt1,
        token: Some("tok"),
        stale_gen: "1".into(),
        stale_val: stale_val1,
        serve_stale_local: Cell::new(true),
        fresh_result: RefCell::new(None),
        fresh_calls: Cell::new(0),
        cas_attempts: RefCell::new(Vec::new()),
    };
    let rep1 = log_flush_reserving(
        &stale_pop1,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
        0,
    )
    .unwrap();
    assert_eq!(rep1.status, FlushStatus::Committed);
    assert_eq!(rep1.busy_reason, None);
    assert_eq!(stale_pop1.fresh_calls.get(), 1);
    assert_eq!(
        stale_pop1.cas_attempts.borrow().as_slice(),
        &[Some("1".into()), Some("2".into())]
    );
    assert_eq!(string_rows(&rt1, "cron_runs").len(), 2);

    // 2. Diverged stale cursor (gen 1 older than unleased gen 2): restarts once with gen 2.
    let (rt2, stale_val2) = make_outbox_rt();
    let fresh_val2 = json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 2, "last_flush_s": NOW_S - 500, "txn_id": "prev"});
    rt2.kv.borrow_mut().insert(cursor_key(SID), (2, fresh_val2));
    let stale_pop2 = StalePopRt {
        inner: &rt2,
        token: Some("tok"),
        stale_gen: "1".into(),
        stale_val: stale_val2,
        serve_stale_local: Cell::new(true),
        fresh_result: RefCell::new(None),
        fresh_calls: Cell::new(0),
        cas_attempts: RefCell::new(Vec::new()),
    };
    let rep2 = log_flush_reserving(
        &stale_pop2,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
        0,
    )
    .unwrap();
    assert_eq!(rep2.status, FlushStatus::Committed);
    assert_eq!(rep2.busy_reason, None);
    assert_eq!(stale_pop2.fresh_calls.get(), 1);
    assert_eq!(
        stale_pop2.cas_attempts.borrow().as_slice(),
        &[Some("1".into()), Some("2".into())]
    );
    assert_eq!(string_rows(&rt2, "cron_runs").len(), 2);

    // 3. Held lease on fresh generation reports Busy("lease_held").
    let (rt3, stale_val3) = make_outbox_rt();
    let leased_val = json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 2, "lease_expires_at": NOW_S + 60, "active_txn": {"txn_id": "other"}});
    let stale_pop3 = StalePopRt {
        inner: &rt3,
        token: Some("tok"),
        stale_gen: "1".into(),
        stale_val: stale_val3,
        serve_stale_local: Cell::new(true),
        fresh_result: RefCell::new(Some(Ok(Some(Record {
            generation: "2".into(),
            value: leased_val,
        })))),
        fresh_calls: Cell::new(0),
        cas_attempts: RefCell::new(Vec::new()),
    };
    let rep3 = log_flush_reserving(
        &stale_pop3,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
        0,
    )
    .unwrap();
    assert_eq!(rep3.status, FlushStatus::Busy);
    assert_eq!(rep3.busy_reason, Some("lease_held"));

    // 4. Without token, 412 reports Busy("cas_conflict").
    let (rt4, stale_val4) = make_outbox_rt();
    let stale_pop4 = StalePopRt {
        inner: &rt4,
        token: None,
        stale_gen: "1".into(),
        stale_val: stale_val4,
        serve_stale_local: Cell::new(true),
        fresh_result: RefCell::new(None),
        fresh_calls: Cell::new(0),
        cas_attempts: RefCell::new(Vec::new()),
    };
    let rep4 = log_flush_reserving(
        &stale_pop4,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
        0,
    )
    .unwrap();
    assert_eq!(rep4.status, FlushStatus::Busy);
    assert_eq!(rep4.busy_reason, Some("cas_conflict"));

    // 5. Stale REST confirmation returns Deferred("stale_confirmation") with retry due timestamp.
    let (rt5, stale_val5) = make_outbox_rt();
    let stale_pop5 = StalePopRt {
        inner: &rt5,
        token: Some("tok"),
        stale_gen: "1".into(),
        stale_val: stale_val5,
        serve_stale_local: Cell::new(true),
        fresh_result: RefCell::new(Some(Err(STALE_CONFIRMATION_ERR.into()))),
        fresh_calls: Cell::new(0),
        cas_attempts: RefCell::new(Vec::new()),
    };
    let rep5 = log_flush_reserving(
        &stale_pop5,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
        0,
    )
    .unwrap();
    assert_eq!(rep5.status, FlushStatus::Deferred);
    assert_eq!(rep5.busy_reason, Some("stale_confirmation"));
    assert_eq!(
        rep5.next_due_at,
        Some(NOW_S + crate::admin::schedule::BUSY_RETRY_S)
    );
}

#[test]
fn parse_cursor_handles_missing_valid_and_malformed_records() {
    assert_eq!(parse_cursor(&None).unwrap(), Cursor::default());

    let valid = Record {
        generation: "7".into(),
        value: json!({
            "scan_min": NOW_MIN - 5,
            "active_txn": {"txn_id": "txn-1", "start_min": NOW_MIN - 5},
            "lease_owner": "owner-a",
            "lease_expires_at": NOW_S + 30
        }),
    };
    let parsed = parse_cursor(&Some(valid)).unwrap();
    assert_eq!(parsed.scan_min, NOW_MIN - 5);
    assert_eq!(
        parsed.active_txn.as_ref().map(|t| t.txn_id.as_str()),
        Some("txn-1")
    );
    assert_eq!(parsed.lease_owner.as_deref(), Some("owner-a"));

    let malformed = Record {
        generation: "8".into(),
        value: json!({"scan_min": "not-a-number"}),
    };
    let err = parse_cursor(&Some(malformed)).unwrap_err();
    assert!(err.starts_with("cursor_deserialize_failed:"), "{err}");
}

#[test]
fn log_flush_defers_invalid_cursor_without_mutating_kv() {
    struct InvalidCursorRt<'a> {
        inner: &'a Rt,
        events: RefCell<Vec<Value>>,
        cas_calls: Cell<u32>,
        fresh_override: RefCell<Option<Record>>,
        force_conflict: Cell<bool>,
    }

    impl SetupStores for InvalidCursorRt<'_> {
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

    impl Runtime for InvalidCursorRt<'_> {
        fn now(&self) -> u64 {
            self.inner.now()
        }
        fn vcpu_ms(&self) -> u64 {
            self.inner.vcpu_ms()
        }
        fn random(&self) -> Result<[u8; 32], String> {
            self.inner.random()
        }
        fn checks(&self, front_rl: bool) -> Result<Value, String> {
            self.inner.checks(front_rl)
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
        fn secret(&self, name: &str) -> Result<Option<String>, String> {
            Ok((name == "fastly_token").then(|| "tok".into()))
        }
        fn config(&self, name: &str) -> Result<Option<String>, String> {
            self.inner.config(name)
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            self.inner.admin_get(key)
        }
        fn admin_get_fresh_with_local(
            &self,
            _key: &str,
            _token: &str,
            _local: Option<Option<Record>>,
        ) -> Result<Option<Record>, String> {
            Ok(self.fresh_override.borrow_mut().take())
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            self.cas_calls.set(self.cas_calls.get() + 1);
            if self.force_conflict.get() && key == cursor_key(SID) {
                return Ok(false);
            }
            self.inner.admin_cas(key, generation, value)
        }
        fn admin_cas_gen(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<(bool, Option<String>), String> {
            self.cas_calls.set(self.cas_calls.get() + 1);
            if self.force_conflict.get() && key == cursor_key(SID) {
                return Ok((false, None));
            }
            self.inner.admin_cas_gen(key, generation, value)
        }
        fn admin_event(&self, event: Value) {
            self.events.borrow_mut().push(event);
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_put(
            &self,
            key: &str,
            surrogates: &[&str],
            ttl: Duration,
            body: Vec<u8>,
            meta: Vec<u8>,
        ) -> Result<(), CoreCacheError> {
            self.inner.core_cache_put(key, surrogates, ttl, body, meta)
        }
        fn core_cache_purge(&self, key: &str) -> Result<(), CoreCacheError> {
            self.inner.core_cache_purge(key)
        }
        fn cache_ops(&self) -> u32 {
            self.inner.cache_ops()
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
    }

    // 1. Malformed cursor on initial load defers without mutating KV.
    let rt1 = Rt::new();
    let bad_val = json!({"scan_min": "corrupt", "active_txn": {"txn_id": "keep-me"}});
    rt1.kv
        .borrow_mut()
        .insert(cursor_key(SID), (9, bad_val.clone()));
    let wrap1 = InvalidCursorRt {
        inner: &rt1,
        events: RefCell::new(Vec::new()),
        cas_calls: Cell::new(0),
        fresh_override: RefCell::new(None),
        force_conflict: Cell::new(false),
    };
    let rep1 = log_flush_reserving(
        &wrap1,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
        0,
    )
    .unwrap();
    assert_eq!(rep1.status, FlushStatus::Deferred);
    assert_eq!(rep1.busy_reason, Some("invalid_cursor"));
    assert_eq!(
        rep1.next_due_at,
        Some(NOW_S + crate::admin::schedule::BUSY_RETRY_S)
    );
    assert_eq!(wrap1.cas_calls.get(), 0);
    assert_eq!(rt1.kv.borrow().get(&cursor_key(SID)), Some(&(9, bad_val)));
    assert!(wrap1
        .events
        .borrow()
        .iter()
        .any(|ev| { ev["event"] == "log_flush.cursor_invalid" && ev["generation"] == "9" }));

    // 2. Malformed cursor returned by conflict refresh defers without overwriting KV.
    let rt2 = Rt::new();
    let base_bucket = outbox_bucket_start(NOW_S) - 2 * OUTBOX_BUCKET_S;
    for i in 0..2u64 {
        rt2.put_kv(
            &outbox_key(SID, base_bucket - i * OUTBOX_BUCKET_S, None),
            cron_line(&format!("c{i}")),
        );
    }
    let valid_val =
        json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 2, "last_flush_s": NOW_S - 400});
    rt2.kv
        .borrow_mut()
        .insert(cursor_key(SID), (1, valid_val.clone()));
    let wrap2 = InvalidCursorRt {
        inner: &rt2,
        events: RefCell::new(Vec::new()),
        cas_calls: Cell::new(0),
        fresh_override: RefCell::new(Some(Record {
            generation: "2".into(),
            value: json!({"active_txn": 42}),
        })),
        force_conflict: Cell::new(true),
    };
    let rep2 = log_flush_reserving(
        &wrap2,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
        0,
    )
    .unwrap();
    assert_eq!(rep2.status, FlushStatus::Deferred);
    assert_eq!(rep2.busy_reason, Some("invalid_cursor"));
    assert_eq!(
        rep2.next_due_at,
        Some(NOW_S + crate::admin::schedule::BUSY_RETRY_S)
    );
    assert_eq!(wrap2.cas_calls.get(), 1);
    assert_eq!(rt2.kv.borrow().get(&cursor_key(SID)), Some(&(1, valid_val)));
    assert!(wrap2
        .events
        .borrow()
        .iter()
        .any(|ev| { ev["event"] == "log_flush.cursor_invalid" && ev["generation"] == "2" }));
}

#[test]
fn auth_prefetch_batches_lazily_defers_errors_and_handles_missing_and_cache_cap() {
    struct AuthBatchRt {
        inner: Rt,
        batches: RefCell<Vec<Vec<String>>>,
        err_key: RefCell<Option<String>>,
        missing_key: RefCell<Option<String>>,
        vcpu: Cell<u64>,
        vcpu_on_batch: Cell<Option<u64>>,
        kv_ops: Cell<u32>,
    }
    impl SetupStores for AuthBatchRt {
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
    impl Runtime for AuthBatchRt {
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
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            self.inner.admin_get(key)
        }
        fn admin_get_many(&self, keys: &[&str]) -> Vec<Result<Option<Record>, String>> {
            self.batches
                .borrow_mut()
                .push(keys.iter().map(|k| (*k).to_owned()).collect());
            if let Some(v) = self.vcpu_on_batch.get() {
                self.vcpu.set(v);
            }
            let err_key = self.err_key.borrow();
            let missing_key = self.missing_key.borrow();
            keys.iter()
                .map(|&key| {
                    if err_key.as_deref() == Some(key) {
                        self.inner.charge();
                        return Err("boom".into());
                    }
                    if missing_key.as_deref() == Some(key) {
                        self.inner.charge();
                        return Ok(None);
                    }
                    self.inner.admin_get(key)
                })
                .collect()
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            self.inner.admin_cas(key, generation, value)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
        fn cache_ops(&self) -> u32 {
            self.inner.cache_ops()
        }
        fn kv_ops(&self) -> u32 {
            self.kv_ops.get()
        }
        fn vcpu_ms(&self) -> u64 {
            self.vcpu.get()
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_replace(
            &self,
            key: &str,
            surrogates: &[&str],
            ttl: Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.inner.core_cache_replace(key, surrogates, ttl, update)
        }
        fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
            self.inner.core_cache_purge(surrogate)
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.inner.kv_delete(key)
        }
    }

    let seed = || {
        let rt = AuthBatchRt {
            inner: Rt::new(),
            batches: RefCell::new(Vec::new()),
            err_key: RefCell::new(None),
            missing_key: RefCell::new(None),
            vcpu: Cell::new(0),
            vcpu_on_batch: Cell::new(None),
            kv_ops: Cell::new(0),
        };
        for seq in 0..12u64 {
            rt.inner.put_kv(
                &format!("audit:{seq:020}"),
                json!({"actor": "a", "at": NOW_S - 60, "event": format!("ev{seq}")}),
            );
        }
        rt
    };
    let cursor = Cursor::default();
    let skip = BTreeSet::new();

    // 1. Probe serves 0..=2; remaining 9 keys batch at AUTH_PREFETCH_BATCH (8) then 1.
    let rt1 = seed();
    let mut kept1 = Kept::default();
    let c1 = collect(
        &rt1,
        SID,
        &cursor,
        &skip,
        0,
        &mut kept1,
        Some(vec![]),
        NOW_S,
    )
    .unwrap();
    assert_eq!(c1.txn.auth_keys.len(), 12);
    assert_eq!(
        c1.rows
            .iter()
            .filter(|(k, _)| *k == LogKind::AdminAudit)
            .count(),
        12
    );
    let b1 = rt1.batches.borrow();
    assert_eq!(b1.len(), 2);
    assert_eq!(b1[0].len(), AUTH_PREFETCH_BATCH);
    assert_eq!(b1[0][0], format!("audit:{:020}", 3));
    assert_eq!(b1[0][7], format!("audit:{:020}", 10));
    assert_eq!(b1[1], vec![format!("audit:{:020}", 11)]);

    // 2. Error at seq 5 is deferred until seq 5 is consumed in ascending order.
    let rt2 = seed();
    *rt2.err_key.borrow_mut() = Some(format!("audit:{:020}", 5));
    rt2.vcpu_on_batch.set(Some(FLUSH_VCPU_SOFT_MS));
    let mut kept2 = Kept::default();
    let c2 = collect(
        &rt2,
        SID,
        &cursor,
        &skip,
        0,
        &mut kept2,
        Some(vec![]),
        NOW_S,
    )
    .unwrap();
    assert_eq!(c2.txn.auth_keys.len(), 4);
    assert!(c2.txn.left);
    rt2.vcpu.set(0);
    rt2.vcpu_on_batch.set(None);
    let mut kept2b = Kept::default();
    let err = collect(
        &rt2,
        SID,
        &cursor,
        &skip,
        0,
        &mut kept2b,
        Some(vec![]),
        NOW_S,
    )
    .err()
    .expect("error must surface once seq 5 is consumed");
    assert_eq!(err, "boom");

    // 3. Ok(None) preserves contiguous auth_keys archiving with 0 rows for the missing seq.
    let rt3 = seed();
    *rt3.missing_key.borrow_mut() = Some(format!("audit:{:020}", 4));
    let mut kept3 = Kept::default();
    let c3 = collect(
        &rt3,
        SID,
        &cursor,
        &skip,
        0,
        &mut kept3,
        Some(vec![]),
        NOW_S,
    )
    .unwrap();
    assert_eq!(c3.txn.auth_keys.len(), 12);
    assert_eq!(c3.txn.auth_keys[4], format!("audit:{:020}", 4));
    assert_eq!(
        c3.rows
            .iter()
            .filter(|(k, _)| *k == LogKind::AdminAudit)
            .count(),
        11
    );

    // 4. Exhausted cache budget defers the audit probe cleanly without reading or batching.
    let rt4 = seed();
    rt4.inner.cache_ops.set(CACHE_OP_BUDGET);
    let mut kept4 = Kept::default();
    let c4 = collect(
        &rt4,
        SID,
        &cursor,
        &skip,
        0,
        &mut kept4,
        Some(vec![]),
        NOW_S,
    )
    .unwrap();
    assert!(c4.txn.auth_keys.is_empty());
    assert!(c4.txn.left);
    assert!(c4.audit_keys.is_none());
    assert!(rt4.batches.borrow().is_empty());

    // 5. kv_cap == 0 stops auth class without issuing admin_get_many.
    let rt5 = seed();
    // Leave kv_spare(0, false) == 1 (KV_OP_BUDGET - kv_ops - kv_after(0, false) == 1).
    rt5.kv_ops
        .set(crate::shell::KV_OP_BUDGET - (POST_COLLECT_CALLS + 2 + 1));
    let mut kept5 = Kept::default();
    let c5 = collect(
        &rt5,
        SID,
        &cursor,
        &skip,
        0,
        &mut kept5,
        Some(vec![]),
        NOW_S,
    )
    .unwrap();
    assert_eq!(c5.txn.auth_keys.len(), 3);
    assert!(c5.txn.left);
    assert!(rt5.batches.borrow().is_empty());
}

#[test]
fn outbox_burst_scales_with_headroom_and_cache_ops_guard() {
    struct GuardRt {
        inner: Rt,
        kv_ops: Cell<u32>,
    }
    impl SetupStores for GuardRt {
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
    impl Runtime for GuardRt {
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
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
        fn cache_ops(&self) -> u32 {
            self.inner.cache_ops()
        }
        fn kv_ops(&self) -> u32 {
            self.kv_ops.get()
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_replace(
            &self,
            key: &str,
            surrogates: &[&str],
            ttl: Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.inner.core_cache_replace(key, surrogates, ttl, update)
        }
        fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
            self.inner.core_cache_purge(surrogate)
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.inner.kv_delete(key)
        }
    }

    let make_outbox = |distinct_hours: bool| -> (GuardRt, Vec<String>) {
        let rt = GuardRt {
            inner: Rt::new(),
            kv_ops: Cell::new(0),
        };
        let base = outbox_bucket_start(NOW_S) - 4 * OUTBOX_BUCKET_S;
        let mut keys = Vec::new();
        for i in 0..18u64 {
            let key = outbox_key(SID, base - i * OUTBOX_BUCKET_S, None);
            let ts_ms = if distinct_hours {
                ((NOW_S - (10 + i) * 3600) * 1000) as i64
            } else {
                ((NOW_S - 60) * 1000) as i64
            };
            let line = json!({
                "kind": "cron_runs",
                "timestamp": ts_ms,
                "stage": format!("t{i}"),
            })
            .to_string();
            rt.inner
                .put_kv(&key, json!({"ndjson": format!("{line}\n")}));
            keys.push(key);
        }
        (rt, keys)
    };
    let cursor = Cursor {
        audit_seq: Some(u64::MAX),
        ..Cursor::default()
    };
    let skip = BTreeSet::new();

    // 1. Full headroom + <= 4 groups bursts to MAX_OUTBOX_BATCH_BURST (16).
    let (rt_burst, keys_burst) = make_outbox(false);
    let mut kept = Kept::default();
    let c_burst = collect(
        &rt_burst,
        SID,
        &cursor,
        &skip,
        0,
        &mut kept,
        Some(keys_burst),
        NOW_S,
    )
    .unwrap();
    assert_eq!(c_burst.txn.outbox_keys.len(), MAX_OUTBOX_BATCH_BURST);
    assert!(c_burst.txn.left);

    // 2. Tight cache_ops (FLUSH_CACHE_RESERVE + 20 remaining) caps at MAX_OUTBOX_BATCH (8),
    // and even tighter headroom (FLUSH_CACHE_RESERVE + 10) defers cleanly at 3 keys.
    let (rt_cache, keys_cache) = make_outbox(false);
    rt_cache
        .inner
        .cache_ops
        .set(CACHE_OP_BUDGET - (FLUSH_CACHE_RESERVE + 20));
    let mut kept = Kept::default();
    let c_cache = collect(
        &rt_cache,
        SID,
        &cursor,
        &skip,
        0,
        &mut kept,
        Some(keys_cache.clone()),
        NOW_S,
    )
    .unwrap();
    assert_eq!(c_cache.txn.outbox_keys.len(), MAX_OUTBOX_BATCH);
    assert!(c_cache.txn.left);

    let (rt_tight, keys_tight) = make_outbox(false);
    rt_tight
        .inner
        .cache_ops
        .set(CACHE_OP_BUDGET - (FLUSH_CACHE_RESERVE + 10));
    let mut kept = Kept::default();
    let c_tight = collect(
        &rt_tight,
        SID,
        &cursor,
        &skip,
        0,
        &mut kept,
        Some(keys_tight),
        NOW_S,
    )
    .unwrap();
    assert_eq!(c_tight.txn.outbox_keys.len(), 3);
    assert!(c_tight.txn.left);

    // 3. Tight kv_spare (< 10 at deletes == 8) caps at MAX_OUTBOX_BATCH (8).
    let (rt_kv, keys_kv) = make_outbox(false);
    // At deletes = 8, kv_after = 3 + 8 + 2 = 13; leave 9 spare -> kv_ops = KV_OP_BUDGET - 22.
    rt_kv
        .kv_ops
        .set(crate::shell::KV_OP_BUDGET - (POST_COLLECT_CALLS + MAX_OUTBOX_BATCH as u32 + 2 + 9));
    let mut kept = Kept::default();
    let c_kv = collect(
        &rt_kv,
        SID,
        &cursor,
        &skip,
        0,
        &mut kept,
        Some(keys_kv),
        NOW_S,
    )
    .unwrap();
    assert_eq!(c_kv.txn.outbox_keys.len(), MAX_OUTBOX_BATCH);
    assert!(c_kv.txn.left);

    // 4. >= 5 groups caps at MAX_OUTBOX_BATCH (8).
    let (rt_grp, keys_grp) = make_outbox(true);
    let mut kept = Kept::default();
    let c_grp = collect(
        &rt_grp,
        SID,
        &cursor,
        &skip,
        0,
        &mut kept,
        Some(keys_grp),
        NOW_S,
    )
    .unwrap();
    assert_eq!(c_grp.txn.outbox_keys.len(), MAX_OUTBOX_BATCH);
    assert!(c_grp.txn.left);
}

#[test]
fn due_flush_stays_under_soft_cache_budget_with_kv_coord_writes() {
    struct CoordRt {
        inner: Rt,
        coord_mem: RefCell<BTreeSet<String>>,
    }
    impl CoordRt {
        fn charge_coord_put(&self) {
            if self.inner.cache_ops.get() + 2 < CACHE_OP_BUDGET {
                self.inner.cache_ops.set(self.inner.cache_ops.get() + 1);
            }
        }
        fn charge_coord_get(&self, key: &str) {
            if !crate::shell::is_cacheable_kv_key(key)
                && self.coord_mem.borrow_mut().insert(key.into())
            {
                self.charge_coord_put();
            }
        }
        fn charge_cache_invalidate(&self, key: &str) {
            if crate::shell::is_cacheable_kv_key(key)
                && self.inner.cache_ops.get() + 8 < CACHE_OP_BUDGET
            {
                self.inner.cache_ops.set(self.inner.cache_ops.get() + 2);
            }
        }
    }
    impl SetupStores for CoordRt {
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
    impl Runtime for CoordRt {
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
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            let res = self.inner.admin_get(key)?;
            self.charge_coord_get(key);
            Ok(res)
        }
        fn admin_get_many(&self, keys: &[&str]) -> Vec<Result<Option<Record>, String>> {
            keys.iter().map(|key| self.admin_get(key)).collect()
        }
        fn admin_get_raw(&self, key: &str) -> Result<Option<crate::admin::RawRecord>, String> {
            self.inner.admin_get_raw(key)
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            self.charge_coord_get(key);
            let ok = self.inner.admin_cas(key, generation, value)?;
            if ok {
                if crate::shell::is_cacheable_kv_key(key) {
                    self.charge_cache_invalidate(key);
                } else {
                    self.charge_coord_put();
                }
            }
            Ok(ok)
        }
        fn admin_cas_gen(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<(bool, Option<String>), String> {
            self.charge_coord_get(key);
            let res = self.inner.admin_cas_gen(key, generation, value)?;
            if res.0 {
                if crate::shell::is_cacheable_kv_key(key) {
                    self.charge_cache_invalidate(key);
                } else {
                    self.charge_coord_put();
                }
            }
            Ok(res)
        }
        fn admin_fos(&self, req: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(req)
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.inner.admin_remaining_calls()
        }
        fn admin_elapsed(&self, started: Instant) -> Duration {
            self.inner.admin_elapsed(started)
        }
        fn cache_ops(&self) -> u32 {
            self.inner.cache_ops()
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            self.inner.core_cache_lookup(key)
        }
        fn core_cache_replace(
            &self,
            key: &str,
            surrogates: &[&str],
            ttl: Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            self.inner.core_cache_replace(key, surrogates, ttl, update)
        }
        fn core_cache_purge(&self, surrogate: &str) -> Result<(), CoreCacheError> {
            self.inner.core_cache_purge(surrogate)
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.inner.kv_list(prefix, cursor, limit)
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.charge_coord_get(key);
            self.inner.kv_delete(key)?;
            self.charge_coord_put();
            Ok(())
        }
    }

    let rt = CoordRt {
        inner: Rt::new(),
        coord_mem: RefCell::new(BTreeSet::new()),
    };
    let closed_bucket_s = outbox_bucket_start(NOW_S).saturating_sub(4 * OUTBOX_BUCKET_S);
    for i in 0..8u64 {
        let key = outbox_key(SID, closed_bucket_s - i * OUTBOX_BUCKET_S, None);
        let line = json!({
            "kind": "cron_runs",
            "timestamp": ((NOW_S - 60) * 1000) as i64,
            "stage": format!("t{i}"),
        })
        .to_string();
        rt.inner
            .put_kv(&key, json!({"ndjson": format!("{line}\n")}));
    }
    for seq in 0..6u64 {
        rt.inner.put_kv(
            &format!("audit:{seq:020}"),
            json!({"actor": "a", "at": NOW_S - 60, "event": format!("ev{seq}")}),
        );
    }
    let entries: Vec<Value> = (0..80u64)
        .map(|i| {
            let minute = NOW_MIN - 200 + i;
            seed_api(&rt.inner, minute, &[&format!("r{i}")]);
            json!(["api_telemetry", minute, 0, 1, SID])
        })
        .collect();
    let purge_due: Vec<Value> = (10..26u64)
        .map(|h| json!(["api_telemetry", (NOW_MIN / 60).saturating_sub(h), SID]))
        .collect();
    rt.inner.put_kv(
        "logs:cursor:svc1",
        json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 200, "global_end": 0,
               "purge_due": purge_due,
               "pending": {"rows": 80, "oldest_min": NOW_MIN - 200, "nonempty": entries}}),
    );
    let rep = log_flush(
        &rt,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(rep.status, FlushStatus::Committed);
    assert!(
        rep.behind,
        "deferred sources must leave behind=true (more_pending)"
    );
    assert!(
        rt.cache_ops() <= CACHE_OP_BUDGET - FLUSH_CACHE_RESERVE,
        "flush with kv_coord reads/writes used {} cache ops (> {})",
        rt.cache_ops(),
        CACHE_OP_BUDGET - FLUSH_CACHE_RESERVE
    );

    // Also verify with ops_before = 4 (caller overhead): stage_cache_ops <= 50 and total <= 54.
    let rt_caller = CoordRt {
        inner: Rt::new(),
        coord_mem: RefCell::new(BTreeSet::new()),
    };
    rt_caller.inner.cache_ops.set(4);
    for i in 0..8u64 {
        let key = outbox_key(SID, closed_bucket_s - i * OUTBOX_BUCKET_S, None);
        let line = json!({
            "kind": "cron_runs",
            "timestamp": ((NOW_S - 60) * 1000) as i64,
            "stage": format!("c{i}"),
        })
        .to_string();
        rt_caller
            .inner
            .put_kv(&key, json!({"ndjson": format!("{line}\n")}));
    }
    for seq in 0..6u64 {
        rt_caller.inner.put_kv(
            &format!("audit:{seq:020}"),
            json!({"actor": "a", "at": NOW_S - 60, "event": format!("ev{seq}")}),
        );
    }
    rt_caller.inner.put_kv(
        &format!("svc:{SID}"),
        json!({"_audit_outbox_base": 0, "_audit_outbox": (0..60).map(|i| json!({"at": NOW_S - 60, "event": format!("s{i}"), "actor": "a"})).collect::<Vec<_>>()}),
    );
    let entries_c: Vec<Value> = (0..80u64)
        .map(|i| {
            let minute = NOW_MIN - 200 + i;
            seed_api(&rt_caller.inner, minute, &[&format!("rc{i}")]);
            json!(["api_telemetry", minute, 0, 1, SID])
        })
        .collect();
    rt_caller.inner.put_kv(
        "logs:cursor:svc1",
        json!({"scan_min": NOW_MIN - 2, "cache_min": NOW_MIN - 200, "global_end": 0,
               "purge_due": purge_due,
               "pending": {"rows": 80, "oldest_min": NOW_MIN - 200, "nonempty": entries_c}}),
    );
    let rep_c = log_flush(
        &rt_caller,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(rep_c.status, FlushStatus::Committed);
    assert!(rep_c.behind);
    assert!(rt_caller.cache_ops() <= CACHE_OP_BUDGET - FLUSH_CACHE_RESERVE);
    assert!(
        rt_caller.cache_ops() - 4 <= 50,
        "stage_cache_ops {} exceeded 50",
        rt_caller.cache_ops() - 4
    );
}

#[test]
fn cache_budget_guards_defer_probe_gc_audit_gc_and_resumed_txn() {
    // 1. audit: burst probe defers when cache_ops_remaining <= FLUSH_CACHE_RESERVE + 2.
    let rt_probe = Rt::new();
    for seq in 0..4u64 {
        rt_probe.put_kv(
            &format!("audit:{seq:020}"),
            json!({"actor": "a", "at": NOW_S - 60, "event": format!("ev{seq}")}),
        );
    }
    rt_probe
        .cache_ops
        .set(CACHE_OP_BUDGET - (FLUSH_CACHE_RESERVE + 2));
    let mut kept = Kept::default();
    let collected = collect(
        &rt_probe,
        SID,
        &Cursor::default(),
        &BTreeSet::new(),
        0,
        &mut kept,
        Some(vec![]),
        NOW_S,
    )
    .unwrap();
    assert!(collected.txn.auth_keys.is_empty());
    assert!(collected.txn.left);
    assert!(collected.audit_keys.is_none());
    assert_eq!(
        rt_probe.cache_ops.get(),
        CACHE_OP_BUDGET - (FLUSH_CACHE_RESERVE + 2)
    );

    // 2. gc() defers remaining outbox deletes when cache_ops_remaining <= FLUSH_CACHE_RESERVE + 2.
    let rt_gc = Rt::new();
    let base_bucket = outbox_bucket_start(NOW_S) - 2 * OUTBOX_BUCKET_S;
    let outbox_keys: Vec<String> = (0..2u64)
        .map(|i| {
            let k = outbox_key(SID, base_bucket - i * OUTBOX_BUCKET_S, None);
            rt_gc.put_kv(&k, cron_line(&format!("g{i}")));
            k
        })
        .collect();
    rt_gc
        .cache_ops
        .set(CACHE_OP_BUDGET - (FLUSH_CACHE_RESERVE + 2));
    let mut base_cursor = Cursor {
        active_txn: Some(PendingTxn {
            outbox_keys: outbox_keys.clone(),
            ..PendingTxn::default()
        }),
        ..Cursor::default()
    };
    let mut gc_txn = base_cursor.active_txn.clone().unwrap();
    let lease = Lease::new(&rt_gc, NOW_S + 60, "own".into(), Some("1".into()));
    let done = gc(
        &rt_gc,
        SID,
        &mut base_cursor,
        &mut gc_txn,
        0,
        &lease,
        Instant::now(),
    )
    .unwrap();
    assert!(!done);
    assert_eq!(gc_txn.gc_next, 0);
    assert!(rt_gc.get_kv(&outbox_keys[0]).is_some());

    // 3. audit_key_gc_leased() stops before reading/deleting when cache_ops_remaining <= FLUSH_CACHE_RESERVE + 1.
    let rt_agc = Rt::new();
    let mut keys = Vec::new();
    for seq in 0..(AUDIT_KEEP as u64 + 3) {
        let k = format!("audit:{seq:020}");
        rt_agc.put_kv(&k, json!({"time": NOW_S - 400 * 86_400}));
        keys.push(k);
    }
    rt_agc
        .cache_ops
        .set(CACHE_OP_BUDGET - (FLUSH_CACHE_RESERVE + 1));
    let deleted = audit_key_gc_leased(
        &rt_agc,
        Some(AUDIT_KEEP as u64 + 2),
        365,
        0,
        None,
        None,
        Some(keys.clone()),
    )
    .unwrap();
    assert_eq!(deleted, 0);
    assert!(rt_agc.get_kv(&keys[0]).is_some());

    // 4. Resumed active_txn defers cleanly when read_txn_rows_with hits cache_ops_remaining <= FLUSH_CACHE_RESERVE + 1.
    let rt_resume = Rt::new();
    seed_api(&rt_resume, NOW_MIN - 10, &["r0"]);
    let missing_out = format!("{PREFIX}api_telemetry/missing.parquet");
    let txn = PendingTxn {
        txn_id: "resumed-1".into(),
        start_min: NOW_MIN - 10,
        buckets: vec![("api_telemetry".into(), NOW_MIN - 10, 0, 1, SID.into())],
        outputs: vec![missing_out],
        ..PendingTxn::default()
    };
    rt_resume.put_kv(
        &cursor_key(SID),
        json!({
            "scan_min": NOW_MIN - 2,
            "cache_min": NOW_MIN - 10,
            "active_txn": txn,
        }),
    );
    rt_resume
        .cache_ops
        .set(CACHE_OP_BUDGET - (FLUSH_CACHE_RESERVE + 1));
    let rep_res = log_flush(
        &rt_resume,
        SID,
        Some(&target()),
        &OperationalLogSettings::default(),
        false,
        Instant::now(),
    )
    .unwrap();
    assert_eq!(rep_res.status, FlushStatus::Deferred);
    assert!(rep_res.next_due_at.is_some());
    assert!(rt_resume.cursor().active_txn.is_some());
    assert!(rt_resume.cache_ops.get() <= CACHE_OP_BUDGET - FLUSH_CACHE_RESERVE);
}
