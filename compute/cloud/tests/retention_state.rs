//! Retention sweep state writes against a KV store whose reads can lag its own writes, as
//! Fastly KV lookups may right after an insert in the same execution.

use fastly_log_analytics::{
    admin::{FosRequest, FosResponse, Record, Service},
    ingest,
    setup::SetupStores,
    shell::{kv_filter_stem_page, kv_list_stem, KvPage, Runtime, KV_OP_BUDGET},
    telemetry::{LogBuffer, LogKind, OperationalLogSettings},
};
use serde_json::{json, Value};
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    time::Instant,
};

const BASE: u64 = 1_800_000_000; // 2027-01-15T08:00:00Z
const SID: &str = "AbCdEfGhIjKlMnOpQrSt12";

#[derive(Default)]
struct LaggingKv {
    kv: RefCell<BTreeMap<String, (u64, Value)>>,
    /// What a read returns for a key written in this execution: the record before the write.
    before_write: RefCell<BTreeMap<String, Option<(u64, Value)>>>,
    bucket: RefCell<BTreeMap<String, usize>>,
    objects: RefCell<BTreeMap<String, Vec<u8>>>,
    calls: Cell<u32>,
    /// LastModified per object key; unset objects were written at `BASE`.
    mtimes: RefCell<BTreeMap<String, u64>>,
    /// Seconds past `BASE`.
    clock: Cell<u64>,
    vcpu: Cell<u64>,
    /// vCPU milliseconds each FOS request costs.
    vcpu_per_fos: Cell<u64>,
    /// The next CAS of this key is rejected and not applied.
    drop_cas: RefCell<Option<String>>,
    admin_gets: RefCell<Vec<String>>,
    admin_cases: RefCell<Vec<String>>,
    kv_ops: Cell<u32>,
    kv_class_a: Cell<u32>,
    kv_lists: RefCell<Vec<(String, Option<String>, u32)>>,
}

impl LaggingKv {
    fn charge(&self) -> Result<(), String> {
        if self.calls.get() >= 32 {
            return Err("backend_budget_exhausted".into());
        }
        self.calls.set(self.calls.get() + 1);
        Ok(())
    }

    fn new_execution(&self) {
        self.calls.set(0);
        self.vcpu.set(0);
        self.before_write.borrow_mut().clear();
        self.admin_gets.borrow_mut().clear();
        self.admin_cases.borrow_mut().clear();
        self.kv_ops.set(0);
        self.kv_class_a.set(0);
        self.kv_lists.borrow_mut().clear();
    }

    fn list(&self, query: &str) -> String {
        let q: BTreeMap<String, String> = url::form_urlencoded::parse(query.as_bytes())
            .into_owned()
            .collect();
        let prefix = q.get("prefix").cloned().unwrap_or_default();
        let max: usize = q
            .get("max-keys")
            .and_then(|m| m.parse().ok())
            .unwrap_or(1000);
        let after = q
            .get("continuation-token")
            .or_else(|| q.get("start-after"))
            .cloned();
        let (mut contents, mut count, mut last, mut truncated) =
            (String::new(), 0, String::new(), false);
        for (key, size) in self.bucket.borrow().iter() {
            if !key.starts_with(&prefix) || after.as_ref().is_some_and(|a| key <= a) {
                continue;
            }
            if count == max {
                truncated = true;
                break;
            }
            count += 1;
            last = key.clone();
            let at = self.mtimes.borrow().get(key).copied().unwrap_or(BASE);
            let at = time::OffsetDateTime::from_unix_timestamp(at as i64)
                .unwrap()
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap();
            contents.push_str(&format!(
                "<Contents><Key>{key}</Key><Size>{size}</Size><LastModified>{at}</LastModified></Contents>"
            ));
        }
        let token = if truncated {
            format!("<NextContinuationToken>{last}</NextContinuationToken>")
        } else {
            String::new()
        };
        format!(
            "<?xml version=\"1.0\"?><ListBucketResult><IsTruncated>{truncated}</IsTruncated>{contents}{token}</ListBucketResult>"
        )
    }
}

impl SetupStores for LaggingKv {
    fn config_present(&self, _name: &str) -> Result<bool, String> {
        Ok(true)
    }
    fn secret_present(&self, _name: &str) -> Result<bool, String> {
        Ok(true)
    }
    fn state_linked(&self) -> Result<bool, String> {
        Ok(true)
    }
}

impl Runtime for LaggingKv {
    fn config(&self, _name: &str) -> Result<Option<String>, String> {
        Ok(None)
    }
    fn secret(&self, _name: &str) -> Result<Option<String>, String> {
        Ok(None)
    }
    fn random(&self) -> Result<[u8; 32], String> {
        Ok([7; 32])
    }
    fn now(&self) -> u64 {
        BASE + self.clock.get()
    }
    fn vcpu_ms(&self) -> u64 {
        self.vcpu.get()
    }
    fn checks(&self, _front_rl: bool) -> Result<Value, String> {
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
        32 - self.calls.get()
    }
    fn kv_ops(&self) -> u32 {
        self.kv_ops.get()
    }
    fn kv_class_a_ops(&self) -> u32 {
        self.kv_class_a.get()
    }
    fn kv_list(&self, prefix: &str, cursor: Option<&str>, limit: u32) -> Result<KvPage, String> {
        self.charge()?;
        self.kv_ops.set(self.kv_ops.get() + 1);
        self.kv_class_a.set(self.kv_class_a.get() + 1);
        self.kv_lists
            .borrow_mut()
            .push((prefix.to_owned(), cursor.map(str::to_owned), limit));
        let stem = kv_list_stem(prefix);
        let page = KvPage::from_sorted_keys(self.kv.borrow().keys().cloned(), stem, cursor, limit);
        Ok(kv_filter_stem_page(prefix, page.keys, page.next_cursor))
    }
    fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
        self.charge()?;
        self.kv_ops.set(self.kv_ops.get() + 1);
        self.admin_gets.borrow_mut().push(key.into());
        let record = match self.before_write.borrow().get(key) {
            Some(stale) => stale.clone(),
            None => self.kv.borrow().get(key).cloned(),
        };
        Ok(record.map(|(generation, value)| Record {
            generation: generation.to_string(),
            value,
        }))
    }
    fn admin_cas(
        &self,
        key: &str,
        generation: Option<&str>,
        value: &Value,
    ) -> Result<bool, String> {
        self.charge()?;
        self.kv_ops.set(self.kv_ops.get() + 1);
        self.kv_class_a.set(self.kv_class_a.get() + 1);
        self.admin_cases.borrow_mut().push(key.into());
        if self.drop_cas.borrow().as_deref() == Some(key) {
            self.drop_cas.borrow_mut().take();
            return Ok(false);
        }
        let mut kv = self.kv.borrow_mut();
        let current = kv.get(key).cloned();
        let matches = match (&current, generation) {
            (None, None) => true,
            (Some((g, _)), Some(expected)) => g.to_string() == expected,
            _ => false,
        };
        if !matches {
            return Ok(false);
        }
        self.before_write
            .borrow_mut()
            .entry(key.into())
            .or_insert(current.clone());
        let next = current.map_or(1, |(g, _)| g + 1);
        kv.insert(key.into(), (next, value.clone()));
        Ok(true)
    }
    fn kv_delete(&self, key: &str) -> Result<(), String> {
        self.charge()?;
        self.kv_ops.set(self.kv_ops.get() + 1);
        self.kv_class_a.set(self.kv_class_a.get() + 1);
        let current = self.kv.borrow_mut().remove(key);
        self.before_write
            .borrow_mut()
            .entry(key.into())
            .or_insert(current);
        Ok(())
    }
    fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
        self.charge()?;
        self.vcpu.set(self.vcpu.get() + self.vcpu_per_fos.get());
        let body = match request.method {
            "GET" if request.query.contains("list-type") => self.list(request.query),
            "PUT" => {
                self.objects
                    .borrow_mut()
                    .insert(request.key.to_owned(), request.body);
                String::new()
            }
            "POST" if request.query == "delete" => {
                let xml = String::from_utf8(request.body).unwrap();
                let mut out = String::from("<DeleteResult>");
                for part in xml.split("<Key>").skip(1) {
                    let key = part.split("</Key>").next().unwrap();
                    self.bucket.borrow_mut().remove(key);
                    out.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
                }
                out.push_str("</DeleteResult>");
                out
            }
            other => panic!("unexpected FOS {other} {}", request.key),
        };
        Ok(FosResponse {
            cdn_cache: None,
            status: 200,
            body: body.into_bytes(),
            retry_after: None,
        })
    }
}

fn service() -> Service {
    serde_json::from_value(json!({
        "service_id": SID, "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
        "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
        "log_period": 60, "sample_rate": 1, "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
        "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
        "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
        "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
        "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap()
}

#[test]
fn a_sweep_that_lists_and_deletes_in_one_execution_survives_a_lagging_read_of_its_own_state() {
    let fake = LaggingKv::default();
    for hour in 0..3 {
        fake.bucket.borrow_mut().insert(
            format!(
                "processed/ops/cron_runs/year=2027/month=01/day=10/hour={hour:02}/part.parquet"
            ),
            100,
        );
    }
    let live = "processed/ops/cron_runs/year=2027/month=01/day=15/hour=07/part.parquet";
    fake.bucket.borrow_mut().insert(live.into(), 100);
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let cutoff = BASE as i64 - 4 * 86_400; // 2027-01-11T08:00Z
    fake.new_execution();
    let report = ingest::retention::history_sweep(
        &store,
        LogKind::CronRuns,
        cutoff,
        &OperationalLogSettings::default(),
        0,
    )
    .expect("the sweep's own earlier write must not make its later write conflict");
    assert_eq!(report.deleted, 3);
    assert!(!report.more_pending);
    assert_eq!(fake.bucket.borrow().keys().collect::<Vec<_>>(), vec![live]);
    let state = &fake.kv.borrow()["history:cron_runs"].1;
    assert_eq!(state["pending"], json!([]), "{state}");
}

#[test]
fn cleanup_is_bounded_and_resumes_across_executions() {
    use fastly_log_analytics::admin::{reset, DataReset, ResetPhase};
    use ingest::minute_dir;
    let fake = LaggingKv::default();
    fake.vcpu_per_fos.set(60);
    let reset_at = BASE - 3600;
    let cas_at = reset_at + 450;
    let floor = format!("raw/request/{}", minute_dir(reset_at as i64));
    let manifest = "processed/_catalog/reset.json".to_owned();
    let mut old = Vec::new();
    for i in 0..10_000u64 {
        let minute = reset_at - 60 * (1 + i % 50);
        old.push(format!(
            "raw/request/{}{i:05}.zst",
            minute_dir(minute as i64)
        ));
    }
    for i in 0..10_000 {
        old.push(format!("processed/request/day=1/old-{i:05}.parquet"));
    }
    for i in 0..5_000 {
        old.push(format!("processed/_catalog/old-{i:05}.json"));
    }
    let mut kept = vec![
        format!("{floor}new.zst"),
        format!("raw/request/{}new.zst", minute_dir(reset_at as i64 + 60)),
        manifest.clone(),
    ];
    for i in 0..5 {
        kept.push(format!("processed/request/day=2/new-{i}.parquet"));
    }
    {
        let (mut bucket, mut mtimes) = (fake.bucket.borrow_mut(), fake.mtimes.borrow_mut());
        for key in old.iter().chain(&kept) {
            bucket.insert(key.clone(), 100);
            let at = if key.contains("/new") {
                cas_at + 100
            } else {
                cas_at - 100
            };
            mtimes.insert(key.clone(), at);
        }
    }
    let mut service = service();
    service.data_reset = Some(DataReset {
        job_id: "j1".into(),
        reset_at,
        phase: ResetPhase::Cleanup,
        started_at: reset_at,
        actor: "admin".into(),
        rum_held: false,
    });
    let put = |key: &str, value: Value| {
        fake.kv.borrow_mut().insert(key.into(), (1, value));
    };
    put(
        &format!("svc:{SID}"),
        serde_json::to_value(&service).unwrap(),
    );
    put(
        "ingest:watermark",
        json!({"floor_key": floor, "at": cas_at, "catalog": {"version": 2, "generation": 5,
            "manifest": manifest, "recent": [{"cursor": format!("{SID}:5"), "generation": 5,
            "committed_at": null, "manifest": manifest}]}}),
    );
    put(
        reset::JOB_KEY,
        json!({"job_id": "j1", "status": "cleanup", "reset_at": reset_at, "started_at": reset_at,
            "reset_cas_at": cas_at, "reset_manifest": manifest,
            "steps_done": ["rum_watermark", "rum_released", "keys", "deleteq", "quarantine"]}),
    );
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let (mut lost, mut vcpu_bound, mut job) = (0, false, Value::Null);
    for execution in 0..100 {
        fake.new_execution();
        let before = fake.bucket.borrow().len();
        if execution == 2 {
            *fake.drop_cas.borrow_mut() = Some(reset::JOB_KEY.into());
        }
        let result = reset::advance(&store).expect("the marker drives the step");
        if execution == 2 {
            assert_eq!(result, Err("data_reset_conflict".into()));
            lost = before - fake.bucket.borrow().len();
            assert!(lost > 0, "the dropped execution deleted objects");
        } else {
            result.unwrap();
        }
        assert!(fake.calls.get() <= 32);
        assert!(fake.vcpu.get() <= 700 + 2 * 60, "{}", fake.vcpu.get());
        // Stopped because one more page (a LIST and its delete) would cross the vCPU bound.
        vcpu_bound |= fake.vcpu.get() + 2 * 60 >= 700 && fake.calls.get() < 28;
        job = fake.kv.borrow()[reset::JOB_KEY].1.clone();
        if job["status"] == "complete" {
            break;
        }
        assert_eq!(job["status"], "cleanup", "{job}");
        fake.clock.set(fake.clock.get() + 60);
    }
    assert_eq!(job["status"], "complete", "{job}");
    assert!(vcpu_bound, "some execution stopped at the vCPU bound");
    let left: Vec<String> = fake.bucket.borrow().keys().cloned().collect();
    kept.sort();
    assert_eq!(left, kept);
    let counted: u64 = job["deleted"]
        .as_object()
        .unwrap()
        .values()
        .map(|n| n.as_u64().unwrap())
        .sum();
    assert_eq!(counted, old.len() as u64 - lost as u64, "{job}");
    assert_eq!(job["bytes"], counted * 100);
    assert!(fake.kv.borrow()[&format!("svc:{SID}")].1["data_reset"].is_null());
}

#[test]
fn a_retention_sweep_after_an_earlier_stage_stops_at_the_execution_vcpu_bound() {
    use fastly_log_analytics::telemetry::LogKind;
    let fake = LaggingKv::default();
    fake.vcpu_per_fos.set(30);
    for kind in LogKind::ALL {
        for day in 1..4 {
            fake.bucket.borrow_mut().insert(
                format!(
                    "processed/ops/{}/year=2026/month=01/day={day:02}/hour=00/part.parquet",
                    kind.as_str()
                ),
                100,
            );
        }
    }
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    fake.new_execution();
    // A Delete Data step earlier in the same execution already spent this much.
    fake.vcpu.set(600);
    let report = ingest::retention::retention_sweep_from(
        &store,
        &OperationalLogSettings::default(),
        1,
        None,
        0,
    )
    .unwrap();
    assert!(report.deleted > 0);
    assert!(report.more_pending, "{report:?}");
    assert!(fake.vcpu.get() <= 700 + 2 * 30, "{}", fake.vcpu.get());
}

#[test]
fn stage_reserve_bounds_backend_calls_and_converges_across_ticks() {
    let fake = LaggingKv::default();
    let mut expired = 0u64;
    for kind in LogKind::ALL {
        for day in 1..3 {
            fake.bucket.borrow_mut().insert(
                format!(
                    "processed/ops/{}/year=2026/month=01/day={day:02}/hour=00/part.parquet",
                    kind.as_str()
                ),
                100,
            );
            expired += 1;
        }
    }
    let live = "processed/ops/cron_runs/year=2027/month=01/day=15/hour=07/part.parquet";
    fake.bucket.borrow_mut().insert(live.into(), 100);
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let mut resume_from = 0usize;
    let mut total_deleted = 0u64;
    let mut peak_calls = 0u32;
    let mut ticks = 0u32;
    let mut converged = false;
    for _ in 0..20 {
        ticks += 1;
        fake.new_execution();
        // Simulate cron startup + STATE_KEY read before sweep_stage invokes retention_sweep_from_state.
        fake.calls.set(3);
        let report = ingest::retention::retention_sweep_from(
            &store,
            &OperationalLogSettings::default(),
            ingest::retention::STAGE_CALL_RESERVE,
            None,
            resume_from,
        )
        .unwrap();
        let sweep_calls = fake.calls.get();
        peak_calls = peak_calls.max(sweep_calls);
        assert!(
            sweep_calls <= 20,
            "tick {ticks} used {sweep_calls} backend calls (expected <= 20)"
        );
        total_deleted += report.deleted;
        resume_from = report.resume_from;
        if !report.more_pending {
            converged = true;
            break;
        }
    }
    assert!(
        converged,
        "retention_sweep failed to converge within 20 ticks"
    );
    assert_eq!(total_deleted, expired);
    assert!(peak_calls <= 20, "peak_calls={peak_calls}");
    assert_eq!(fake.bucket.borrow().keys().collect::<Vec<_>>(), vec![live]);
}

#[test]
fn retention_sweep_uses_single_state_key_read_and_write_across_datasets() {
    let fake = LaggingKv::default();
    for kind in [LogKind::CronRuns, LogKind::ApiTelemetry] {
        fake.bucket.borrow_mut().insert(
            format!(
                "processed/ops/{}/year=2026/month=01/day=01/hour=00/part.parquet",
                kind.as_str()
            ),
            100,
        );
    }
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    fake.new_execution();
    let first = ingest::retention::retention_sweep_from(
        &store,
        &OperationalLogSettings::default(),
        4,
        None,
        0,
    )
    .unwrap();
    assert_eq!(first.deleted, 2);
    assert!(
        !fake
            .admin_gets
            .borrow()
            .iter()
            .any(|k| k == "retention:done_days"
                || (k.starts_with("retention:") && k != ingest::retention::STATE_KEY)),
        "unexpected per-dataset retention GETs: {:?}",
        fake.admin_gets.borrow()
    );
    assert_eq!(
        fake.admin_gets
            .borrow()
            .iter()
            .filter(|k| k.as_str() == ingest::retention::STATE_KEY)
            .count(),
        2
    );
    assert_eq!(
        fake.admin_cases
            .borrow()
            .iter()
            .filter(|k| k.as_str() == ingest::retention::STATE_KEY)
            .count(),
        1
    );
    let saved = &fake.kv.borrow()[ingest::retention::STATE_KEY].1;
    assert!(saved["purge_pending"].is_u64(), "{saved}");
    assert!(first.more_pending, "lagged Add reread must defer cleanly");
    assert!(!fake.kv.borrow().contains_key("retention:purge"));
    assert!(!fake.kv.borrow().contains_key("retention:last_sweep"));
}

#[test]
fn retention_sweep_folds_last_sweep_and_purge_pending_with_admin_cas_gen() {
    use fastly_log_analytics::admin::ApiRequest;

    struct CasGenRt {
        inner: LaggingKv,
        return_gen: Cell<bool>,
        api_calls: Cell<u32>,
        api_status: Cell<u16>,
        force_conflict: Cell<bool>,
    }
    impl CasGenRt {
        fn new() -> Self {
            Self {
                inner: LaggingKv::default(),
                return_gen: Cell::new(true),
                api_calls: Cell::new(0),
                api_status: Cell::new(200),
                force_conflict: Cell::new(false),
            }
        }
        fn reset_exec(&self) {
            self.inner.new_execution();
            self.api_calls.set(0);
        }
    }
    impl SetupStores for CasGenRt {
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
    impl Runtime for CasGenRt {
        fn config(&self, key: &str) -> Result<Option<String>, String> {
            if key == "front_service_id" {
                return Ok(Some("front123".into()));
            }
            self.inner.config(key)
        }
        fn secret(&self, key: &str) -> Result<Option<String>, String> {
            Ok(Some(format!("tok-{key}")))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            self.inner.random()
        }
        fn now(&self) -> u64 {
            self.inner.now()
        }
        fn vcpu_ms(&self) -> u64 {
            self.inner.vcpu_ms()
        }
        fn checks(&self, r: bool) -> Result<Value, String> {
            self.inner.checks(r)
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
        fn kv_class_a_ops(&self) -> u32 {
            self.inner.kv_class_a_ops()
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
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            self.admin_cas_gen(key, generation, value)
                .map(|(committed, _)| committed)
        }
        fn admin_cas_gen(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<(bool, Option<String>), String> {
            if self.force_conflict.get() && key == ingest::retention::STATE_KEY {
                self.inner.charge()?;
                self.inner.kv_ops.set(self.inner.kv_ops.get() + 1);
                self.inner.kv_class_a.set(self.inner.kv_class_a.get() + 1);
                self.inner.admin_cases.borrow_mut().push(key.into());
                return Ok((false, None));
            }
            let committed = self.inner.admin_cas(key, generation, value)?;
            if !committed {
                return Ok((false, None));
            }
            let next_gen = self.inner.kv.borrow().get(key).map(|(g, _)| g.to_string());
            Ok((true, self.return_gen.get().then_some(next_gen).flatten()))
        }
        fn kv_delete(&self, key: &str) -> Result<(), String> {
            self.inner.kv_delete(key)
        }
        fn admin_api(
            &self,
            _request: ApiRequest<'_>,
        ) -> Result<fastly_log_analytics::admin::ApiResponse, String> {
            self.inner.charge()?;
            self.api_calls.set(self.api_calls.get() + 1);
            Ok(fastly_log_analytics::admin::ApiResponse {
                status: self.api_status.get(),
                body: json!({}),
                retry_after: None,
            })
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            self.inner.admin_fos(request)
        }
    }

    let rt = CasGenRt::new();
    let service = service();
    let store = ingest::storage::Store {
        runtime: &rt,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let settings = OperationalLogSettings::default();

    // 1. Seed existing state (other datasets already swept today), then sweep with expired data.
    let done_days: serde_json::Map<String, Value> =
        ingest::retention::datasets(&service, &settings)
            .into_iter()
            .filter(|(name, _, days)| name != "ops:cron_runs" && *days > 0)
            .map(|(name, _, days)| {
                let cutoff = (BASE as i64 - i64::from(days) * 86_400).div_euclid(3600) * 3600;
                let hour = ingest::hour_dir(cutoff);
                let day = &hour[..hour.len() - "hour=00/".len()];
                let marker = json!(format!("{name}@{day}"));
                (name, marker)
            })
            .collect();
    rt.inner.kv.borrow_mut().insert(
        ingest::retention::STATE_KEY.into(),
        (1, json!({"done_days": done_days, "datasets": {}})),
    );
    rt.inner.bucket.borrow_mut().insert(
        "processed/ops/cron_runs/year=2026/month=01/day=01/hour=00/part.parquet".into(),
        100,
    );
    rt.reset_exec();
    let pre = rt.admin_get(ingest::retention::STATE_KEY).unwrap();
    let report = ingest::retention::retention_sweep_from_state(
        &store,
        &settings,
        4,
        None,
        0,
        Some(pre),
        true,
    )
    .unwrap();
    assert_eq!(report.deleted, 1);
    assert!(!report.more_pending);
    assert_eq!(rt.api_calls.get(), 1);
    // 1 GET (state) + 2 CAS (mark purge_pending, final commit clearing purge_pending + setting last_sweep).
    assert_eq!(
        rt.inner
            .admin_gets
            .borrow()
            .iter()
            .filter(|k| k.starts_with("retention:"))
            .cloned()
            .collect::<Vec<_>>(),
        vec![ingest::retention::STATE_KEY]
    );
    assert_eq!(
        rt.inner
            .admin_cases
            .borrow()
            .iter()
            .filter(|k| k.starts_with("retention:"))
            .cloned()
            .collect::<Vec<_>>(),
        vec![ingest::retention::STATE_KEY, ingest::retention::STATE_KEY,]
    );
    let saved = rt.inner.kv.borrow()[ingest::retention::STATE_KEY].1.clone();
    assert!(saved.get("purge_pending").is_none(), "{saved}");
    assert_eq!(saved["last_sweep"]["complete"], true, "{saved}");
    assert!(!rt.inner.kv.borrow().contains_key("retention:purge"));
    assert!(!rt.inner.kv.borrow().contains_key("retention:last_sweep"));

    // 2. Repeat sweep (nothing expired, nothing dirty): 1 GET + 1 CAS (0 KV A delta, -2 KV B vs baseline).
    rt.inner.clock.set(ingest::retention::SWEEP_INTERVAL_S);
    rt.reset_exec();
    let pre = rt.admin_get(ingest::retention::STATE_KEY).unwrap();
    let repeat = ingest::retention::retention_sweep_from_state(
        &store,
        &settings,
        4,
        None,
        0,
        Some(pre),
        true,
    )
    .unwrap();
    assert_eq!(repeat.deleted, 0);
    assert!(!repeat.more_pending);
    assert_eq!(rt.api_calls.get(), 0);
    assert_eq!(
        rt.inner
            .admin_gets
            .borrow()
            .iter()
            .filter(|k| k.starts_with("retention:"))
            .count(),
        1
    );
    assert_eq!(
        rt.inner
            .admin_cases
            .borrow()
            .iter()
            .filter(|k| k.starts_with("retention:"))
            .count(),
        1
    );

    // 3. Purge retry: existing purge_pending is retried and cleared in 1 GET + 1 CAS (-2 KV A, -2 KV B).
    let (g, mut v) = rt.inner.kv.borrow()[ingest::retention::STATE_KEY].clone();
    v["purge_pending"] = json!(BASE);
    rt.inner
        .kv
        .borrow_mut()
        .insert(ingest::retention::STATE_KEY.into(), (g + 1, v));
    rt.api_status.set(503);
    rt.reset_exec();
    let pre = rt.admin_get(ingest::retention::STATE_KEY).unwrap();
    let failed = ingest::retention::retention_sweep_from_state(
        &store,
        &settings,
        4,
        None,
        0,
        Some(pre),
        true,
    )
    .unwrap();
    assert!(failed.more_pending);
    assert_eq!(
        rt.inner.kv.borrow()[ingest::retention::STATE_KEY].1["purge_pending"],
        BASE
    );
    assert_eq!(
        rt.inner.kv.borrow()[ingest::retention::STATE_KEY].1["last_sweep"]["complete"],
        false
    );

    rt.api_status.set(200);
    rt.reset_exec();
    let pre = rt.admin_get(ingest::retention::STATE_KEY).unwrap();
    let retried = ingest::retention::retention_sweep_from_state(
        &store,
        &settings,
        4,
        None,
        0,
        Some(pre),
        true,
    )
    .unwrap();
    assert!(!retried.more_pending);
    assert_eq!(rt.api_calls.get(), 1);
    assert_eq!(
        rt.inner
            .admin_gets
            .borrow()
            .iter()
            .filter(|k| k.starts_with("retention:"))
            .count(),
        1
    );
    assert_eq!(
        rt.inner
            .admin_cases
            .borrow()
            .iter()
            .filter(|k| k.starts_with("retention:"))
            .count(),
        1
    );
    let cleared = rt.inner.kv.borrow()[ingest::retention::STATE_KEY].1.clone();
    assert!(cleared.get("purge_pending").is_none(), "{cleared}");
    assert_eq!(cleared["last_sweep"]["complete"], true, "{cleared}");

    // 4. CAS conflict never overwrites purge_pending or last_sweep.
    let (g, mut v) = rt.inner.kv.borrow()[ingest::retention::STATE_KEY].clone();
    v["purge_pending"] = json!(BASE + 99);
    v["last_sweep"] = json!({"at": BASE + 100, "complete": false, "next": 3});
    let snapshot_before = v.clone();
    rt.inner
        .kv
        .borrow_mut()
        .insert(ingest::retention::STATE_KEY.into(), (g + 1, v));
    rt.force_conflict.set(true);
    rt.reset_exec();
    let pre = rt.admin_get(ingest::retention::STATE_KEY).unwrap();
    let err = ingest::retention::retention_sweep_from_state(
        &store,
        &settings,
        4,
        None,
        3,
        Some(pre),
        true,
    )
    .unwrap_err();
    assert_eq!(err, "retention_state_conflict");
    assert_eq!(
        rt.inner.kv.borrow()[ingest::retention::STATE_KEY].1,
        snapshot_before
    );
    rt.force_conflict.set(false);

    // 5. When admin_cas_gen returns None and a concurrent writer replaced purge_pending before
    // the fallback GET, return retention_state_conflict instead of clobbering.
    let mut base_v = snapshot_before.clone();
    base_v.as_object_mut().unwrap().remove("purge_pending");
    base_v["done_days"] = json!({});
    base_v["datasets"] = json!({});
    rt.inner
        .kv
        .borrow_mut()
        .insert(ingest::retention::STATE_KEY.into(), (10, base_v));
    rt.inner.bucket.borrow_mut().insert(
        "processed/ops/cron_runs/year=2026/month=01/day=02/hour=00/part.parquet".into(),
        100,
    );
    rt.return_gen.set(false);
    rt.reset_exec();
    let pre = rt.admin_get(ingest::retention::STATE_KEY).unwrap();
    // Simulate a concurrent writer changing purge_pending after mark_purge by overwriting the
    // stored value and disabling before_write lag for this key.
    struct RaceRt<'a>(&'a CasGenRt, Cell<bool>);
    impl SetupStores for RaceRt<'_> {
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
    impl Runtime for RaceRt<'_> {
        fn config(&self, key: &str) -> Result<Option<String>, String> {
            self.0.config(key)
        }
        fn secret(&self, key: &str) -> Result<Option<String>, String> {
            self.0.secret(key)
        }
        fn random(&self) -> Result<[u8; 32], String> {
            self.0.random()
        }
        fn now(&self) -> u64 {
            self.0.now()
        }
        fn vcpu_ms(&self) -> u64 {
            self.0.vcpu_ms()
        }
        fn checks(&self, r: bool) -> Result<Value, String> {
            self.0.checks(r)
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
            self.0.admin_remaining_calls()
        }
        fn kv_list(
            &self,
            prefix: &str,
            cursor: Option<&str>,
            limit: u32,
        ) -> Result<KvPage, String> {
            self.0.kv_list(prefix, cursor, limit)
        }
        fn admin_get(&self, key: &str) -> Result<Option<Record>, String> {
            if self.1.get() && key == ingest::retention::STATE_KEY {
                return Ok(Some(Record {
                    generation: "99".into(),
                    value: json!({
                        "purge_pending": BASE + 777,
                        "last_sweep": {"at": BASE + 100, "complete": false, "next": 3}
                    }),
                }));
            }
            self.0.admin_get(key)
        }
        fn admin_cas(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            self.admin_cas_gen(key, generation, value).map(|(c, _)| c)
        }
        fn admin_cas_gen(
            &self,
            key: &str,
            generation: Option<&str>,
            value: &Value,
        ) -> Result<(bool, Option<String>), String> {
            let res = self.0.admin_cas_gen(key, generation, value)?;
            if res.0 && key == ingest::retention::STATE_KEY {
                self.1.set(true);
            }
            Ok(res)
        }
        fn admin_api(
            &self,
            request: ApiRequest<'_>,
        ) -> Result<fastly_log_analytics::admin::ApiResponse, String> {
            self.0.admin_api(request)
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            self.0.admin_fos(request)
        }
    }
    let race = RaceRt(&rt, Cell::new(false));
    let race_store = ingest::storage::Store {
        runtime: &race,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let race_err = ingest::retention::retention_sweep_from_state(
        &race_store,
        &settings,
        4,
        None,
        0,
        Some(pre),
        true,
    )
    .unwrap_err();
    assert_eq!(race_err, "retention_state_conflict");
}

#[test]
fn scheduled_storage_reconcile_starts_in_memory_and_folds_terminal_marker() {
    let fake = LaggingKv::default();
    fake.bucket.borrow_mut().insert(
        "processed/request/year=2027/month=01/day=15/hour=08/part.parquet".into(),
        100,
    );
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    fake.new_execution();
    let report = ingest::retention::scheduled_storage_reconcile_step(&store, 0)
        .unwrap()
        .unwrap();
    let snapshot = report.snapshot.expect("completes in one execution");
    assert_eq!(
        snapshot["datasets"]["pq_request"],
        json!({"bytes": 100, "objects": 1})
    );
    assert_eq!(snapshot["completed_at"], BASE);
    assert_eq!(*fake.admin_gets.borrow(), vec!["storage:reconcile"]);
    let cases = fake.admin_cases.borrow().clone();
    assert_eq!(cases, vec!["storage:reconcile"], "{cases:?}");
    let (generation, saved) = fake.kv.borrow()["storage:reconcile"].clone();
    assert_eq!(generation, 1);
    assert_eq!(saved["completed_at"], BASE);
    assert!(saved.get("pending_completion_at").is_none());
    assert!(fake.kv.borrow().keys().all(|k| !k.starts_with("logq_")));
    let objects = fake.objects.borrow();
    assert_eq!(objects.len(), 1);
    let (inv_key, inv_bytes) = objects.iter().next().unwrap();
    assert!(
        inv_key.starts_with("processed/ops/storage_inventory/"),
        "{inv_key}"
    );
    let inv_rows = fastly_log_analytics::telemetry::schema::from_parquet(
        LogKind::StorageInventory,
        inv_bytes.clone(),
    )
    .unwrap();
    assert_eq!(inv_rows.len(), 2);
    assert!(inv_rows
        .iter()
        .any(|row| row["complete"] == false && row["size"] == 100));
    assert!(inv_rows.iter().any(|row| {
        row["complete"] == true
            && row["expected_objects"] == 1
            && row["expected_bytes"] == 100
            && row["completed_at"] == BASE * 1000
    }));
    drop(objects);

    fake.new_execution();
    assert!(
        ingest::retention::scheduled_storage_reconcile_step(&store, 0)
            .unwrap()
            .is_none()
    );
    assert_eq!(*fake.admin_gets.borrow(), vec!["storage:reconcile"]);
    assert!(fake.admin_cases.borrow().is_empty());

    fake.clock.set(ingest::retention::RECONCILE_INTERVAL_S);
    fake.new_execution();
    let next = ingest::retention::scheduled_storage_reconcile_step(&store, 0)
        .unwrap()
        .unwrap();
    assert_eq!(
        next.snapshot.unwrap()["completed_at"],
        BASE + ingest::retention::RECONCILE_INTERVAL_S
    );
    assert_eq!(*fake.admin_gets.borrow(), vec!["storage:reconcile"]);
    assert_eq!(*fake.admin_cases.borrow(), vec!["storage:reconcile"]);
    assert_eq!(fake.kv.borrow()["storage:reconcile"].0, 2);
}

#[test]
fn scheduled_storage_reconcile_lost_final_cas_leaves_complete_snapshot_and_retries() {
    let fake = LaggingKv::default();
    fake.bucket.borrow_mut().insert(
        "processed/request/year=2027/month=01/day=15/hour=08/part.parquet".into(),
        100,
    );
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    fake.new_execution();
    *fake.drop_cas.borrow_mut() = Some("storage:reconcile".into());
    assert_eq!(
        ingest::retention::scheduled_storage_reconcile_step(&store, 0),
        Err(ingest::retention::StorageReconcileError::Conflict)
    );
    assert!(!fake.kv.borrow().contains_key("storage:reconcile"));

    fake.clock.set(120);
    fake.new_execution();
    let report = ingest::retention::scheduled_storage_reconcile_step(&store, 0)
        .unwrap()
        .unwrap();
    assert_eq!(report.snapshot.unwrap()["completed_at"], BASE + 120);
    assert_eq!(fake.kv.borrow()["storage:reconcile"].0, 1);

    assert!(fake.kv.borrow().keys().all(|k| !k.starts_with("logq_")));
    let mut markers_by_snapshot: BTreeMap<String, usize> = BTreeMap::new();
    for (key, body) in fake.objects.borrow().iter() {
        assert!(key.starts_with("processed/ops/storage_inventory/"), "{key}");
        let rows = fastly_log_analytics::telemetry::schema::from_parquet(
            LogKind::StorageInventory,
            body.clone(),
        )
        .unwrap();
        for row in rows {
            if row["complete"] == true {
                let id = row["snapshot_id"].as_str().unwrap().to_owned();
                *markers_by_snapshot.entry(id).or_default() += 1;
            }
        }
    }
    assert_eq!(markers_by_snapshot.len(), 2, "{markers_by_snapshot:?}");
    assert!(markers_by_snapshot.values().all(|&count| count == 1));
}

#[test]
fn scheduled_storage_reconcile_falls_back_to_checkpoint_when_partial_then_resumed() {
    let fake = LaggingKv::default();
    fake.bucket.borrow_mut().insert(
        "processed/request/year=2027/month=01/day=15/hour=08/part.parquet".into(),
        100,
    );
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    fake.new_execution();
    fake.calls.set(32 - 5);
    let first = ingest::retention::scheduled_storage_reconcile_step(&store, 0)
        .unwrap()
        .unwrap();
    assert!(first.snapshot.is_none());
    assert_eq!(*fake.admin_gets.borrow(), vec!["storage:reconcile"]);
    assert_eq!(*fake.admin_cases.borrow(), vec!["storage:reconcile"]);
    assert_eq!(fake.kv.borrow()["storage:reconcile"].0, 1);
    assert_eq!(fake.kv.borrow()["storage:reconcile"].1["index"], 2);

    fake.new_execution();
    let second = ingest::retention::scheduled_storage_reconcile_step(&store, 0);
    assert_eq!(
        second,
        Err(ingest::retention::StorageReconcileError::Conflict)
    );
    assert_eq!(
        *fake.admin_gets.borrow(),
        vec!["storage:reconcile", "storage:reconcile"]
    );
    assert_eq!(fake.kv.borrow()["storage:reconcile"].0, 2);
    assert_eq!(
        fake.kv.borrow()["storage:reconcile"].1["pending_completion_at"],
        BASE
    );
    assert!(fake.kv.borrow()["storage:reconcile"].1["completed_at"].is_null());

    fake.new_execution();
    let third = ingest::retention::scheduled_storage_reconcile_step(&store, 0)
        .unwrap()
        .unwrap();
    assert_eq!(
        third.snapshot.unwrap()["datasets"]["pq_request"],
        json!({"bytes": 100, "objects": 1})
    );
    assert_eq!(*fake.admin_gets.borrow(), vec!["storage:reconcile"]);
    assert_eq!(fake.kv.borrow()["storage:reconcile"].0, 3);
    assert_eq!(
        fake.kv.borrow()["storage:reconcile"].1["completed_at"],
        BASE
    );
    assert!(fake.kv.borrow()["storage:reconcile"]
        .1
        .get("pending_completion_at")
        .is_none());
}

#[test]
fn scheduled_storage_reconcile_falls_back_to_checkpoint_when_folded_chunk_exceeds_cap() {
    let fake = LaggingKv::default();
    let pad = "a".repeat(3700);
    for i in 0..140 {
        fake.bucket
            .borrow_mut()
            .insert(format!("raw/request/{pad}-{i:04}"), 100);
    }
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    fake.new_execution();
    let first = ingest::retention::scheduled_storage_reconcile_step(&store, 0);
    assert_eq!(
        first,
        Err(ingest::retention::StorageReconcileError::Conflict)
    );
    assert_eq!(
        *fake.admin_gets.borrow(),
        vec!["storage:reconcile", "storage:reconcile"]
    );
    assert!(fake.kv.borrow().keys().all(|k| !k.starts_with("logq_")));
    assert_eq!(fake.objects.borrow().len(), 2);
    assert_eq!(fake.kv.borrow()["storage:reconcile"].0, 1);
    assert_eq!(
        fake.kv.borrow()["storage:reconcile"].1["pending_completion_at"],
        BASE
    );
    assert!(fake.kv.borrow()["storage:reconcile"].1["completed_at"].is_null());

    fake.new_execution();
    let second = ingest::retention::scheduled_storage_reconcile_step(&store, 0)
        .unwrap()
        .unwrap();
    assert_eq!(
        second.snapshot.unwrap()["datasets"]["raw_request"],
        json!({"bytes": 14_000, "objects": 140})
    );
    assert_eq!(fake.objects.borrow().len(), 3);
    assert_eq!(fake.kv.borrow()["storage:reconcile"].0, 2);
    assert_eq!(
        fake.kv.borrow()["storage:reconcile"].1["completed_at"],
        BASE
    );
}

#[test]
fn storage_reconcile_stops_listing_once_its_vcpu_share_is_spent() {
    let fake = LaggingKv::default();
    for i in 0..6000 {
        fake.bucket
            .borrow_mut()
            .insert(format!("raw/request/obj-{i:04}"), 100);
    }
    fake.vcpu_per_fos.set(200);
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    fake.new_execution();
    let report = ingest::retention::scheduled_storage_reconcile_step(&store, 0)
        .unwrap()
        .unwrap();
    assert!(report.snapshot.is_none());
    assert_eq!(report.inventory_rows.len(), 3000);
    assert_eq!(
        fake.kv.borrow()["storage:reconcile"].1["token"],
        "raw/request/obj-2999"
    );
}

/// The inventory rows every outbox chunk holds, terminal markers included.
fn outbox_inventory(fake: &LaggingKv) -> Vec<Value> {
    assert!(fake.kv.borrow().keys().all(|k| !k.starts_with("logq_")));
    fake.objects
        .borrow()
        .iter()
        .filter(|(key, _)| key.starts_with("processed/ops/storage_inventory/"))
        .flat_map(|(_, bytes)| {
            fastly_log_analytics::telemetry::schema::from_parquet(
                LogKind::StorageInventory,
                bytes.clone(),
            )
            .unwrap()
        })
        .collect()
}

#[test]
fn storage_reconcile_sums_index_folders_into_one_row_per_day() {
    const DAY: u64 = 86_400;
    let fake = LaggingKv::default();
    for (key, size, age) in [
        ("processed/request/year=2027/part.parquet", 100, 0),
        ("processed/_catalog/day-a.json", 10, 2 * DAY),
        ("processed/_catalog/day-b.json", 30, 2 * DAY - 3600),
        ("processed/_catalog/blk.json", 5, 10 * DAY),
        ("processed/_catalog/old-1.json", 4, 100 * DAY),
        ("processed/_catalog/old-2.json", 6, 200 * DAY),
        ("processed/_sources/x.json", 7, 0),
        ("meta/cron-runs/dt=2027-01-15/r.json", 3, 0),
    ] {
        fake.bucket.borrow_mut().insert(key.into(), size);
        fake.mtimes.borrow_mut().insert(key.into(), BASE - age);
    }
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    fake.new_execution();
    let snapshot = ingest::retention::scheduled_storage_reconcile_step(&store, 0)
        .unwrap()
        .unwrap()
        .snapshot
        .expect("completes in one execution");
    assert_eq!(
        snapshot["datasets"]["internal"],
        json!({"bytes": 62, "objects": 6})
    );
    assert_eq!(snapshot["datasets"]["pq_ops"]["bytes"], 3);

    let (markers, rows): (Vec<Value>, Vec<Value>) = outbox_inventory(&fake)
        .into_iter()
        .partition(|row| row["complete"] == true);
    let mut internal: Vec<(u64, String)> = rows
        .iter()
        .filter(|row| row["dataset"] == "internal")
        .map(|row| {
            let at = row["last_modified"].as_str().unwrap().to_owned();
            (row["size"].as_u64().unwrap(), at)
        })
        .collect();
    internal.sort();
    // Each row is dated at its bytes' mean; files older than 62 days share one.
    assert_eq!(
        internal,
        [
            (5, "2027-01-05T08:00:00Z".to_string()),
            (7, "2027-01-15T08:00:00Z".to_string()),
            (10, "2026-08-08T08:00:00Z".to_string()),
            (40, "2027-01-13T08:45:00Z".to_string()),
        ]
    );
    assert_eq!(rows.len(), 6);
    assert_eq!(markers.len(), 1);
    assert_eq!(markers[0]["expected_objects"], 6);
    assert_eq!(markers[0]["expected_bytes"], 165);
}

#[test]
fn storage_reconcile_keeps_index_folder_totals_across_executions() {
    let fake = LaggingKv::default();
    for i in 0..2500 {
        let key = format!("processed/_catalog/blk-{i:04}.json");
        fake.bucket.borrow_mut().insert(key.clone(), 2);
        fake.mtimes.borrow_mut().insert(key, BASE - 3600);
    }
    fake.vcpu_per_fos.set(500);
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let mut snapshot = None;
    for _ in 0..40 {
        fake.new_execution();
        match ingest::retention::scheduled_storage_reconcile_step(&store, 0) {
            Ok(report) => snapshot = report.and_then(|report| report.snapshot),
            // This fake's reads lag writes, so the turn that finishes listing completes next turn.
            Err(error) => assert_eq!(error, ingest::retention::StorageReconcileError::Conflict),
        }
        if snapshot.is_some() {
            break;
        }
    }
    assert_eq!(
        snapshot.unwrap()["datasets"]["internal"],
        json!({"bytes": 5000, "objects": 2500})
    );
    let (markers, rows): (Vec<Value>, Vec<Value>) = outbox_inventory(&fake)
        .into_iter()
        .partition(|row| row["complete"] == true);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["size"], 5000);
    assert_eq!(markers[0]["expected_objects"], 1);
    assert_eq!(markers[0]["expected_bytes"], 5000);
}

fn seed_delete_queue(fake: &LaggingKv, run_id: &str, raw_key: &str) {
    fake.bucket.borrow_mut().insert(raw_key.into(), 12);
    fake.kv.borrow_mut().insert(
        format!("{}{run_id}", ingest::DELETEQ_PREFIX),
        (
            1,
            json!({
                "run_id": run_id,
                "keys": [raw_key],
                "sizes": [12],
                "inflight_keys": [],
                "held": [],
                "planned_at": BASE,
            }),
        ),
    );
}

#[test]
fn raw_delete_drains_queues_past_earlier_ingest_keys_in_one_list_call() {
    let fake = LaggingKv::default();
    {
        let mut kv = fake.kv.borrow_mut();
        kv.insert("ingest:backfill".into(), (1, json!({"status": "complete"})));
        for i in 0..15 {
            kv.insert(format!("ingest:cmcd:{i:02}"), (1, json!({})));
            kv.insert(format!("ingest:compact_state:{i:02}"), (1, json!({})));
        }
        kv.insert(ingest::WATERMARK_KEY.into(), (1, json!({"run_id": "q2"})));
    }
    seed_delete_queue(&fake, "q1", "raw/request/r1.zst");
    seed_delete_queue(&fake, "q2", "raw/request/r2.zst");
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let report = ingest::retention::raw_delete_with_inline(
        &store,
        &LogBuffer::new(SID, "del"),
        4,
        &OperationalLogSettings::default(),
        &[],
        true,
    )
    .unwrap();
    assert_eq!(
        (
            report.queues,
            report.deleted,
            report.failed,
            report.more_pending
        ),
        (2, 2, 0, false)
    );
    assert_eq!(
        *fake.kv_lists.borrow(),
        vec![("ingest:deleteq:".into(), None, 1000)]
    );
    assert!(!fake.kv.borrow().contains_key("ingest:deleteq:q1"));
    assert!(!fake.kv.borrow().contains_key("ingest:deleteq:q2"));
    assert!(!fake.bucket.borrow().contains_key("raw/request/r1.zst"));
    assert!(!fake.bucket.borrow().contains_key("raw/request/r2.zst"));
}

#[test]
fn raw_delete_paginates_past_more_than_one_page_of_earlier_ingest_keys() {
    let fake = LaggingKv::default();
    {
        let mut kv = fake.kv.borrow_mut();
        for i in 0..1005 {
            kv.insert(format!("ingest:cmcd:{i:04}"), (1, json!({})));
        }
        kv.insert(ingest::WATERMARK_KEY.into(), (1, json!({"run_id": "q2"})));
    }
    seed_delete_queue(&fake, "q1", "raw/request/r1.zst");
    seed_delete_queue(&fake, "q2", "raw/request/r2.zst");
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let report = ingest::retention::raw_delete_with_inline(
        &store,
        &LogBuffer::new(SID, "del"),
        4,
        &OperationalLogSettings::default(),
        &[],
        true,
    )
    .unwrap();
    assert_eq!(
        (
            report.queues,
            report.deleted,
            report.failed,
            report.more_pending
        ),
        (2, 2, 0, false)
    );
    assert_eq!(
        *fake.kv_lists.borrow(),
        vec![
            ("ingest:deleteq:".into(), None, 1000),
            (
                "ingest:deleteq:".into(),
                Some("ingest:cmcd:0999".into()),
                1000
            ),
        ]
    );
    assert!(!fake.kv.borrow().contains_key("ingest:deleteq:q1"));
    assert!(!fake.kv.borrow().contains_key("ingest:deleteq:q2"));
    assert!(!fake.bucket.borrow().contains_key("raw/request/r1.zst"));
    assert!(!fake.bucket.borrow().contains_key("raw/request/r2.zst"));
}

#[test]
fn raw_delete_stops_paginating_cleanly_when_kv_budget_runs_out() {
    let fake = LaggingKv::default();
    {
        let mut kv = fake.kv.borrow_mut();
        for i in 0..1005 {
            kv.insert(format!("ingest:cmcd:{i:04}"), (1, json!({})));
        }
        kv.insert(ingest::WATERMARK_KEY.into(), (1, json!({"run_id": "q1"})));
    }
    seed_delete_queue(&fake, "q1", "raw/request/r1.zst");
    fake.kv_ops.set(KV_OP_BUDGET - 5);
    let service = service();
    let store = ingest::storage::Store {
        runtime: &fake,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let report = ingest::retention::raw_delete_with_inline(
        &store,
        &LogBuffer::new(SID, "del"),
        4,
        &OperationalLogSettings::default(),
        &[],
        true,
    )
    .unwrap();
    assert_eq!(
        (report.queues, report.deleted, report.more_pending),
        (0, 0, true)
    );
    assert_eq!(
        *fake.kv_lists.borrow(),
        vec![("ingest:deleteq:".into(), None, 1000)]
    );
    assert!(fake.kv.borrow().contains_key("ingest:deleteq:q1"));
    assert!(fake.bucket.borrow().contains_key("raw/request/r1.zst"));
}
