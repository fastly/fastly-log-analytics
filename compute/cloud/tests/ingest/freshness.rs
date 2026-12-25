use super::*;
use ingest::coordinator::{self, Options};
use sha2::{Digest, Sha256};

pub(super) fn finish_tick(fake: &Fake) -> Value {
    let mut result = run_tick(fake);
    for _ in 0..10 {
        let pending = fastly_log_analytics::admin::schedule::peek(
            fake,
            fastly_log_analytics::admin::schedule::SCHED_KEY,
        )
        .is_some_and(|record| {
            [
                &record.mirror.jobs.ingest,
                &record.mirror.jobs.rum,
                &record.mirror.jobs.raw_delete,
            ]
            .iter()
            .any(|job| job.more_pending && job.retry_after <= fake.now.get() + 1)
        });
        if !pending {
            return result;
        }
        fake.now.set(fake.now.get() + 1);
        result = run_tick(fake);
        assert!(fake.calls.get() <= 32);
    }
    panic!("scheduled publication did not finish bounded continuations");
}

fn ingest_available(fake: &Fake, svc: &Service) -> Result<ingest::Report, String> {
    fake.new_request();
    let report = coordinator::coordinate(
        fake,
        svc,
        "ak",
        "sk",
        Instant::now(),
        &LogBuffer::new(SID, "freshness"),
        &Options::request(fake),
    );
    assert!(fake.calls.get() <= 32, "coordinator backend-call budget");
    assert!(
        fake.worker_max_calls.get() <= 32,
        "worker backend-call budget"
    );
    assert!(fake.cache_ops.get() <= 32, "cache-operation budget");
    report
}

fn discover_ips(fake: &Fake) -> Vec<String> {
    let query = format!("from={}&to={}", iso_url(BASE - 60), iso_url(BASE + 180));
    let (_, keys) = catalog_keys(fake, &query);
    let mut ips = Vec::new();
    for key in keys {
        for batch in batches(&fake.bucket.borrow()[&key]) {
            let col = batch
                .column_by_name("ip")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            ips.extend((0..col.len()).map(|i| col.value(i).to_owned()));
        }
    }
    ips.sort();
    ips
}

#[test]
fn ten_second_available_object_with_enveloped_worker_credentials_commits() {
    let fake = Fake::new(BASE + 10);
    fake.fos_envelope.set(true);
    let mut svc = service();
    svc.log_period = 10;
    put_raw(&fake, BASE, "envelope", &[line(BASE + 1, "enveloped")]);

    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 1);
    assert_eq!(discover_ips(&fake), ["enveloped"]);
}

#[test]
fn ten_second_available_objects_commit_and_recent_late_keys_remain_exact() {
    let fake = Fake::new(BASE + 10);
    let mut svc = service();
    svc.log_period = 10;
    put_raw(&fake, BASE, "z", &[line(BASE + 1, "first")]);
    let first = ingest_available(&fake, &svc).unwrap();
    assert_eq!(
        first.converted, 1,
        "available immutable object must not wait 120s"
    );
    assert_eq!(discover_ips(&fake), ["first"]);

    fake.now.set((BASE + 20) as u64);
    let late = put_raw(&fake, BASE, "a", &[line(BASE + 2, "same-minute")]);
    fake.mtimes.borrow_mut().insert(late, BASE + 15);
    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 1);
    assert_eq!(discover_ips(&fake), ["first", "same-minute"]);

    fake.now.set((BASE + 70) as u64);
    let late = put_raw(&fake, BASE, "b", &[line(BASE + 3, "previous-minute")]);
    fake.mtimes.borrow_mut().insert(late, BASE + 65);
    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 1);
    assert_eq!(
        discover_ips(&fake),
        ["first", "previous-minute", "same-minute"]
    );
    for now in [80, 190, 310] {
        fake.now.set((BASE + now) as u64);
        assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 0);
    }
    assert_eq!(
        discover_ips(&fake),
        ["first", "previous-minute", "same-minute"]
    );
}

#[test]
fn ten_second_available_object_lost_worker_reply_retries_without_duplicate_commit() {
    let fake = Fake::new(BASE + 10);
    let mut svc = service();
    svc.log_period = 10;
    put_raw(&fake, BASE, "z", &[line(BASE + 1, "retried")]);
    fake.worker_faults
        .borrow_mut()
        .push_back(WorkerFault::LostReply);
    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 0);
    assert_eq!(discover_ips(&fake), Vec::<String>::new());
    fake.now.set((BASE + 10) as u64 + coordinator::LEASE_S + 1);
    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 1);
    assert_eq!(discover_ips(&fake), ["retried"]);
    fake.now.set(fake.now.get() + 10);
    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 0);
    assert_eq!(discover_ips(&fake), ["retried"]);
}

#[test]
fn ten_second_clock_commits_available_objects_within_one_poll_period() {
    let fake = Fake::new(BASE + 10);
    tick_runtime(&fake);
    let mut svc = service();
    svc.log_period = 10;
    fake.kv.borrow_mut().insert(
        format!("svc:{SID}"),
        (1, serde_json::to_value(svc).unwrap()),
    );
    put_raw(&fake, BASE, "available", &[line(BASE + 1, "clock")]);
    let available_at = fake.now.get();
    let mut committed_at = None;
    for elapsed in 0..=10 {
        fake.now.set(available_at + elapsed);
        run_tick(&fake);
        assert!(fake.calls.get() <= 32);
        assert!(fake.worker_max_calls.get() <= 32);
        let committed = fake
            .kv
            .borrow()
            .get(ingest::WATERMARK_KEY)
            .is_some_and(|(_, root)| root["catalog"]["generation"].as_u64().unwrap_or(0) > 0);
        if committed {
            committed_at = Some(fake.now.get());
            break;
        }
    }
    let committed_at = committed_at.expect("available-object to committed catalog exceeded 10s");
    assert!(committed_at - available_at <= 10);
    assert_eq!(discover_ips(&fake), ["clock"]);
}

#[test]
fn failed_root_publication_does_not_publish_receipts_or_duplicate_a_retry() {
    let fake = Fake::new(BASE + 10);
    let mut svc = service();
    svc.log_period = 10;
    put_raw(&fake, BASE, "z", &[line(BASE + 1, "root-retry")]);
    fake.fail_watermark.set(true);
    assert_eq!(
        ingest_available(&fake, &svc).unwrap_err(),
        "injected_watermark_failure"
    );
    assert_eq!(discover_ips(&fake), Vec::<String>::new());
    fake.fail_watermark.set(false);
    fake.now.set(fake.now.get() + coordinator::LEASE_S + 1);
    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 1);
    assert_eq!(discover_ips(&fake), ["root-retry"]);
    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 0);
    assert_eq!(discover_ips(&fake), ["root-retry"]);
}

fn pending_source_request(fake: &Fake, svc: &Service) -> fastly_log_analytics::http::Request {
    let kv = fake.kv.borrow();
    let plan = &kv[ingest::PLAN_KEY].1;
    let previous = kv.get(ingest::WATERMARK_KEY);
    let root = previous
        .map(|(_, root)| root.clone())
        .unwrap_or(Value::Null);
    let body = json!({
        "maintenance": "source_index", "service_id": svc.service_id,
        "region": svc.fos_region, "bucket": svc.fos_bucket, "prefix": ingest::scope(svc),
        "plan_id": plan["plan_id"], "attempt": plan["attempt"],
        "base_generation": previous.map(|(generation, _)| generation.to_string()),
        "base_identity": hex::encode(Sha256::digest(serde_json::to_vec(&root).unwrap())),
        "root": root, "keys": plan["raw_keys"], "stop_ms": 31_000,
    });
    fastly_log_analytics::http::Request {
        method: "POST".into(),
        path: ingest::worker::PATH.into(),
        headers: [("x-fla-worker-key".into(), "fos-secret".into())].into(),
        body: body.to_string().into_bytes(),
    }
}

fn helper_response(fake: &Fake, request: &fastly_log_analytics::http::Request) -> Value {
    let response = fake.execution("source_index_worker", || {
        let response = ingest::worker::handle_worker_ingest(fake, request);
        assert!(fake.calls.get() <= 32);
        response
    });
    assert_eq!(response.status, 200);
    serde_json::from_slice(&response.body).unwrap()
}

#[test]
fn source_index_peer_requires_existing_worker_auth_and_rejects_stale_root() {
    let fake = Fake::new(BASE + 10);
    let mut svc = service();
    svc.log_period = 10;
    put_raw(&fake, BASE, "a", &[line(BASE, "private-ip")]);
    fake.worker_faults
        .borrow_mut()
        .push_back(WorkerFault::LostReply);
    ingest_available(&fake, &svc).unwrap();
    let request = pending_source_request(&fake, &svc);
    let unauthorized = fastly_log_analytics::http::Request {
        method: request.method.clone(),
        path: request.path.clone(),
        headers: Default::default(),
        body: request.body.clone(),
    };
    let response = fake.execution("source_index_worker", || {
        ingest::worker::handle_worker_ingest(&fake, &unauthorized)
    });
    assert_eq!(response.status, 403);
    assert_eq!(String::from_utf8(response.body).unwrap(), "Forbidden");
    assert!(fake.keys("processed/_sources/").is_empty());

    fake.kv.borrow_mut().insert(
        ingest::WATERMARK_KEY.into(),
        (1, json!({"run_id": "competing-root"})),
    );
    let before = fake.kv.borrow().clone();
    let stale = helper_response(&fake, &request);
    assert_eq!(stale["status"], "stale");
    assert_eq!(stale["noop_reason"], "source_index_base_mismatch");
    let metrics = fastly_log_analytics::telemetry::execution::WorkerExecutionMetrics::from_reply(
        "catalog",
        None,
        Some(&stale),
    );
    assert_eq!(
        serde_json::to_value(metrics).unwrap()["noop_reason"],
        "source_index_base_mismatch"
    );
    assert_eq!(*fake.kv.borrow(), before);
    assert!(fake.keys("processed/_sources/").is_empty());

    let retry = pending_source_request(&fake, &svc);
    assert_eq!(helper_response(&fake, &retry)["status"], "ok");
}

#[test]
fn source_index_peer_recovers_from_stale_local_watermark_via_fresh_lookup() {
    let fake = Fake::new(BASE + 10);
    let mut svc = service();
    svc.log_period = 10;
    put_raw(&fake, BASE, "a", &[line(BASE, "first")]);
    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 1);

    // Advance the authoritative KV head (simulating a coordinator `admin_get_fresh` commit),
    // while pinning local POP `admin_get` on the worker to the previous stale generation.
    let stale_rec = {
        let kv = fake.kv.borrow();
        let (g, v) = kv.get(ingest::WATERMARK_KEY).unwrap();
        fastly_log_analytics::admin::Record {
            generation: g.to_string(),
            value: v.clone(),
        }
    };
    fake.kv.borrow_mut().insert(
        ingest::WATERMARK_KEY.into(),
        (
            stale_rec.generation.parse::<u64>().unwrap() + 1,
            json!({"run_id": "newer-head", "key": stale_rec.value["key"]}),
        ),
    );
    fake.now.set((BASE + 20) as u64);
    put_raw(&fake, BASE, "b", &[line(BASE + 15, "second")]);
    fake.worker_faults
        .borrow_mut()
        .push_back(WorkerFault::LostReply);
    ingest_available(&fake, &svc).unwrap();
    let request = pending_source_request(&fake, &svc);

    *fake.sticky_stale_watermark.borrow_mut() = Some((stale_rec, false, true));
    let reply = helper_response(&fake, &request);
    assert_eq!(
        reply["status"], "ok",
        "worker should fall back to admin_get_fresh when local KV lags behind base_generation: {reply:?}"
    );
}

#[test]
fn coordinator_marks_stale_watermark_after_source_index_base_mismatch_and_commits() {
    let fake = Fake::new(BASE + 10);
    let mut svc = service();
    svc.log_period = 10;
    put_raw(&fake, BASE, "a", &[line(BASE, "first")]);
    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 1);

    let stale_rec = {
        let kv = fake.kv.borrow();
        let (g, v) = kv.get(ingest::WATERMARK_KEY).unwrap();
        fastly_log_analytics::admin::Record {
            generation: g.to_string(),
            value: v.clone(),
        }
    };
    // Authoritative KV moved ahead, while a cold coordinator POP still reads `stale_rec`.
    fake.kv.borrow_mut().insert(
        ingest::WATERMARK_KEY.into(),
        (
            stale_rec.generation.parse::<u64>().unwrap() + 1,
            json!({
                "run_id": "newer-head",
                "key": stale_rec.value["key"],
                "raw_sources": stale_rec.value["raw_sources"],
                "catalog": stale_rec.value["catalog"],
            }),
        ),
    );
    fake.now.set((BASE + 20) as u64);
    put_raw(&fake, BASE, "b", &[line(BASE + 15, "second")]);

    // Pin coordinator `admin_get` to `stale_rec` until `mark_kv_stale` flags it dead, while
    // `admin_get_fresh` (and the worker) reads the authoritative head.
    *fake.sticky_stale_watermark.borrow_mut() = Some((stale_rec.clone(), true, false));
    let first = ingest_available(&fake, &svc).unwrap();
    assert_eq!(first.converted, 0);
    assert!(
        fake.dead_watermarks
            .borrow()
            .contains(&stale_rec.generation),
        "source_index_base_mismatch should mark the stale watermark generation dead"
    );

    let second = ingest_available(&fake, &svc).unwrap();
    assert_eq!(second.converted, 1);
    assert_eq!(discover_ips(&fake), ["first", "second"]);
}

#[test]
fn source_index_peer_does_not_classify_a_superseded_plan_as_a_base_mismatch() {
    let fake = Fake::new(BASE + 10);
    let svc = service();
    put_raw(&fake, BASE, "a", &[line(BASE, "private-ip")]);
    fake.worker_faults
        .borrow_mut()
        .push_back(WorkerFault::LostReply);
    ingest_available(&fake, &svc).unwrap();
    let request = pending_source_request(&fake, &svc);
    fake.kv.borrow_mut().get_mut(ingest::PLAN_KEY).unwrap().1["attempt"] = 2.into();
    let before = fake.kv.borrow().clone();

    let stale = helper_response(&fake, &request);
    assert_eq!(stale["status"], "stale");
    assert!(stale.get("noop_reason").is_none());
    assert_eq!(*fake.kv.borrow(), before);
    assert!(fake.keys("processed/_sources/").is_empty());
}

#[test]
fn source_index_peer_checkpoint_resumes_without_publishing_a_root() {
    let fake = Fake::new(BASE + 10);
    let svc = service();
    for minute in 0..10 {
        put_raw(
            &fake,
            BASE + minute * 60,
            "a",
            &[line(BASE + minute * 60, "row")],
        );
    }
    fake.worker_faults
        .borrow_mut()
        .push_back(WorkerFault::LostReply);
    ingest_available(&fake, &svc).unwrap();
    let request = pending_source_request(&fake, &svc);
    let mut finished = false;
    let mut final_reply = Value::Null;
    for _ in 0..10 {
        let reply = helper_response(&fake, &request);
        assert!(reply["calls"].as_u64().unwrap() <= 32);
        assert!(!fake.kv.borrow().contains_key(ingest::WATERMARK_KEY));
        if reply["status"] == "ok" {
            final_reply = reply;
            finished = true;
            break;
        }
        assert_eq!(reply["status"], "pending");
    }
    assert!(finished, "bounded peer work must make durable progress");
    let raw_sources = final_reply["raw_sources"].to_string();
    for minute in 0..10 {
        assert!(
            raw_sources.contains(&raw_key(BASE + minute * 60, "a")),
            "missing minute {minute} in {raw_sources}"
        );
    }
}

#[test]
fn lost_source_index_peer_reply_reuses_immutable_receipts_on_retry() {
    let fake = Fake::new(BASE + 10);
    let mut svc = service();
    svc.log_period = 10;
    let pad = "p".repeat(880);
    for i in 0..10 {
        put_raw(
            &fake,
            BASE,
            &format!("{pad}-{i}"),
            &[line(BASE + 1, "source-retry")],
        );
    }
    fake.worker_faults
        .borrow_mut()
        .extend([WorkerFault::Ok, WorkerFault::LostReply]);
    let pending = ingest_available(&fake, &svc).unwrap();
    assert!(pending.more_pending);
    assert_eq!(discover_ips(&fake), Vec::<String>::new());
    let receipts = fake.keys("processed/_sources/");
    assert!(!receipts.is_empty());
    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 10);
    assert_eq!(fake.keys("processed/_sources/"), receipts);
    assert_eq!(discover_ips(&fake), vec!["source-retry"; 10]);
}

#[test]
fn scheduled_forward_traffic_does_not_starve_a_same_minute_late_object() {
    let fake = Fake::new(BASE + 60);
    tick_runtime(&fake);
    let mut svc = service();
    svc.log_period = 60;
    fake.kv.borrow_mut().insert(
        format!("svc:{SID}"),
        (1, serde_json::to_value(svc).unwrap()),
    );
    put_raw(&fake, BASE, "z", &[line(BASE + 1, "initial")]);
    for now in 60..70 {
        fake.now.set((BASE + now) as u64);
        run_tick(&fake);
        assert!(fake.calls.get() <= 32);
    }
    let late = put_raw(&fake, BASE, "a", &[line(BASE + 2, "late")]);
    fake.mtimes.borrow_mut().insert(late, BASE + 65);
    put_raw(&fake, BASE, "zz", &[line(BASE + 61, "forward")]);
    for now in 120..=130 {
        fake.now.set((BASE + now) as u64);
        run_tick(&fake);
        assert!(fake.calls.get() <= 32);
    }
    assert_eq!(discover_ips(&fake), ["forward", "initial", "late"]);
}

#[test]
fn retained_prefix_sweep_uses_receipts_not_upload_skew_after_the_hot_window() {
    let fake = Fake::new(BASE + 239);
    let mut svc = service();
    svc.log_period = 10;
    let mut options = Options::request(&fake);
    options.sweep = true;
    let run = |fake: &Fake| {
        fake.new_request();
        let report = coordinator::coordinate(
            fake,
            &svc,
            "ak",
            "sk",
            Instant::now(),
            &LogBuffer::new(SID, "retained-freshness"),
            &options,
        )
        .unwrap();
        assert!(fake.calls.get() <= 32);
        assert!(fake.worker_max_calls.get() <= 32);
        report
    };
    put_raw(&fake, BASE, "z", &[line(BASE, "retained")]);
    assert_eq!(run(&fake).converted, 1);
    fake.now.set((BASE + 245) as u64);
    let late = put_raw(&fake, BASE, "a", &[line(BASE + 1, "outside-hot")]);
    fake.mtimes.borrow_mut().insert(late, BASE + 245);
    for now in 245..=255 {
        fake.now.set((BASE + now) as u64);
        run(&fake);
        if discover_ips(&fake).len() == 2 {
            break;
        }
    }
    assert_eq!(discover_ips(&fake), ["outside-hot", "retained"]);
    fake.now.set((BASE + 400) as u64);
    run(&fake);
    fake.now.set((BASE + 530) as u64);
    run(&fake);
    assert_eq!(discover_ips(&fake), ["outside-hot", "retained"]);
}

fn scheduled_ingest(fake: &Fake, svc: &Service) -> ingest::Report {
    fake.new_request();
    let mut options = Options::request(fake);
    options.sweep = true;
    let report = coordinator::coordinate(
        fake,
        svc,
        "ak",
        "sk",
        Instant::now(),
        &LogBuffer::new(SID, "scheduled-freshness"),
        &options,
    )
    .unwrap();
    assert!(fake.calls.get() <= 32);
    assert!(fake.worker_max_calls.get() <= 32);
    report
}

#[test]
fn retained_sweep_makes_progress_under_continuous_forward_arrivals() {
    let fake = Fake::new(BASE + 600);
    let mut svc = service();
    svc.log_period = 10;
    put_raw(&fake, BASE + 600, "first", &[line(BASE + 600, "initial")]);
    scheduled_ingest(&fake, &svc);
    let late = put_raw(&fake, BASE, "late", &[line(BASE, "older-late")]);
    fake.mtimes.borrow_mut().insert(late, BASE + 601);
    for now in (610..=1000).step_by(10) {
        fake.now.set((BASE + now) as u64);
        put_raw(
            &fake,
            BASE + now,
            &format!("forward-{now}"),
            &[line(BASE + now, "forward")],
        );
        scheduled_ingest(&fake, &svc);
        if processed_ips(&fake).iter().any(|ip| ip == "older-late") {
            return;
        }
    }
    panic!("retained-prefix ingestion starved behind ongoing forward/hot arrivals");
}

#[test]
fn disabled_retention_does_not_exclude_a_raw_prefix_older_than_one_day() {
    let now = BASE + 3 * DAY;
    let fake = Fake::new(now);
    let mut svc = service();
    svc.log_period = 10;
    svc.log_retention_days = 0;
    put_raw(&fake, now, "first", &[line(now, "initial")]);
    scheduled_ingest(&fake, &svc);
    put_raw(&fake, BASE, "old-late", &[line(BASE, "historical")]);
    for step in 1..=4 {
        fake.now.set((now + step * 120) as u64);
        scheduled_ingest(&fake, &svc);
    }
    assert_eq!(processed_ips(&fake), ["historical", "initial"]);
}

#[test]
fn retained_raw_backfill_reuses_receipts_after_delete_queue_consumption() {
    let fake = Fake::new(BASE + 3600);
    let mut svc = service();
    svc.delete_after = false;
    let raw = put_raw(&fake, BASE, "a", &[line(BASE, "retained-row")]);
    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 1);
    delete_tick(&fake, &svc);
    assert!(deleteq(&fake).is_empty());
    assert!(fake.bucket.borrow().contains_key(&raw));
    let report = backfill(&fake, "");
    assert_eq!((report.converted, report.failed), (0, 0));
    assert_eq!(discover_ips(&fake), ["retained-row"]);
}

#[test]
fn internal_worker_requests_are_read_past_the_public_body_cap() {
    let runtime = Fake::new(0);
    let worker = |path: &str, key: Option<&str>| fastly_log_analytics::http::Request {
        method: "POST".into(),
        path: path.into(),
        headers: key
            .map(|k| [("x-fla-worker-key".into(), k.into())].into())
            .unwrap_or_default(),
        body: Vec::new(),
    };
    let limit = |req: &fastly_log_analytics::http::Request| {
        fastly_log_analytics::http::body_limit_for_runtime(&runtime, req)
    };
    // A source_index request carries the whole watermark root; truncating it at 64 KiB stalled ingest.
    assert!(limit(&worker(ingest::worker::PATH, Some("fos-secret"))) >= 1024 * 1024);
    assert!(limit(&worker(ingest::worker::RANGE_PATH, Some("fos-secret"))) >= 1024 * 1024);
    // Unauthenticated header presence with a bogus worker key must NOT amplify the body cap to 2 MiB.
    assert_eq!(limit(&worker(ingest::worker::PATH, Some("bogus"))), 65_536);
    assert_eq!(
        limit(&worker(ingest::worker::RANGE_PATH, Some("bogus"))),
        65_536
    );
    assert_eq!(limit(&worker(ingest::worker::PATH, None)), 65_536);
    assert_eq!(
        limit(&worker("/api/admin/settings", Some("fos-secret"))),
        65_536
    );
    // Non-runtime body_limit never grants 2 MiB on header presence alone.
    assert_eq!(
        fastly_log_analytics::http::body_limit(&worker(ingest::worker::PATH, Some("fos-secret"))),
        65_536
    );
}

#[test]
fn source_index_peer_succeeds_when_watermark_exceeds_request_limit() {
    let fake = Fake::new(BASE + 10);
    let mut svc = service();
    svc.log_period = 10;
    // Seed a watermark larger than source_index::REQUEST_LIMIT (1 MiB) so sending the full
    // watermark in the worker request body would trip `source_index_capacity`.
    let oversized = "x".repeat(1_200_000);
    fake.kv.borrow_mut().insert(
        ingest::WATERMARK_KEY.into(),
        (1, json!({ "run_id": "seed", "padding": oversized })),
    );
    let key = put_raw(&fake, BASE, "a", &[line(BASE, "private-ip")]);
    let report = ingest_available(&fake, &svc).unwrap();
    assert_eq!(report.failed, 0);
    assert_eq!(report.converted, 1);
    assert!(
        fake.kv.borrow()[ingest::WATERMARK_KEY].1["raw_sources"]
            .to_string()
            .contains(&key),
        "peer must record raw source in watermark raw_sources"
    );
}

#[test]
fn raw_scan_due_preserves_more_pending_when_width_room_is_exhausted() {
    let fake = Fake::new(BASE + 120);
    let mut svc = service();
    svc.log_period = 60;
    let first = put_raw(&fake, BASE, "z", &[line(BASE + 1, "first")]);
    assert_eq!(ingest_available(&fake, &svc).unwrap().converted, 1);

    fake.kv.borrow_mut().remove(ingest::PLAN_KEY);
    fake.kv.borrow_mut().insert(
        ingest::WATERMARK_KEY.into(),
        (
            2,
            json!({
                "key": first,
                "run_id": "prior",
                "raw_scan_due": true,
            }),
        ),
    );
    fake.new_request();
    let mut opts = Options::request(&fake);
    opts.sweep = true;
    // Exhaust width_room(5) while still leaving enough budget for plan_new's LIST call.
    opts.reserve = 20;
    let report = coordinator::coordinate(
        &fake,
        &svc,
        "ak",
        "sk",
        Instant::now(),
        &LogBuffer::new(SID, "freshness"),
        &opts,
    )
    .unwrap();
    assert!(
        report.more_pending,
        "raw_scan_due must keep more_pending=true when width_room(5) == 0 so catchup tick drains immediately"
    );
}

#[test]
fn sixty_second_clock_discovers_below_watermark_late_pop_in_active_tail() {
    use fastly_log_analytics::admin::{clock_ttl_s, cron_audit_snapshot, schedule};

    let fake = Fake::new(BASE + 12);
    tick_runtime(&fake);
    let mut svc = service();
    svc.log_period = 60;
    fake.kv.borrow_mut().insert(
        format!("svc:{SID}"),
        (1, serde_json::to_value(&svc).unwrap()),
    );

    let pop_a = put_raw(&fake, BASE, "10_POPA", &[line(BASE + 1, "pop-a")]);
    fake.mtimes.borrow_mut().insert(pop_a.clone(), BASE + 10);

    let probe_every_s = cron_audit_snapshot(&fake).clock_interval_s().max(1);
    assert_eq!(probe_every_s, 120);
    // Reconcile scales per-POP `check_interval` for at least 4 staggered probing POPs, so the
    // shield sees probes at `probe_every_s / 4` (30 s for a 60 s log period).
    let shield_probe_every_s = (probe_every_s / 4).max(1);
    let mut cache_until = 0u64;
    let mut continue_at: Option<u64> = None;
    let mut pop_b_uploaded = false;
    let mut pop_b_visible_at = None;

    for t in (BASE as u64 + 12)..=(BASE as u64 + 140) {
        fake.now.set(t);
        if !pop_b_uploaded && t == BASE as u64 + 18 {
            let pop_b = put_raw(&fake, BASE, "02_POPB", &[line(BASE + 2, "pop-b")]);
            assert!(pop_b < pop_a, "expected late POP B key < watermark key");
            fake.mtimes.borrow_mut().insert(pop_b, BASE + 18);
            pop_b_uploaded = true;
        }
        let probe_due = (t - (BASE as u64 + 12)).is_multiple_of(shield_probe_every_s);
        let cont_due = continue_at == Some(t);
        if cont_due || (probe_due && t >= cache_until) {
            continue_at = None;
            fake.new_request();
            let ttl = clock_ttl_s(&fake, "/_tick");
            cache_until = t + ttl;
            run_tick(&fake);
            if schedule::clock_continue_wanted(&fake, "/_tick") {
                continue_at = Some(t + 1);
            }
            if discover_ips(&fake) == ["pop-a", "pop-b"] {
                pop_b_visible_at = Some(t);
                break;
            }
        }
    }

    let visible = pop_b_visible_at.expect("POP B never became visible by T+140s");
    assert!(
        visible <= BASE as u64 + 75,
        "expected POP B visible within period + 15s (<= T+75s), got T+{}s (probe_every_s={probe_every_s}, shield_probe_every_s={shield_probe_every_s})",
        visible - BASE as u64
    );
}

#[test]
fn recent_candidates_wraps_partial_raw_scan_before_going_idle() {
    let fake = Fake::new(BASE + 12);
    tick_runtime(&fake);
    let mut svc = service();
    svc.log_period = 60;
    fake.kv.borrow_mut().insert(
        format!("svc:{SID}"),
        (1, serde_json::to_value(&svc).unwrap()),
    );

    let pop_a = put_raw(&fake, BASE, "10_POPA", &[line(BASE + 1, "pop-a")]);
    fake.mtimes.borrow_mut().insert(pop_a.clone(), BASE + 10);
    let _ = finish_tick(&fake);
    assert_eq!(discover_ips(&fake), ["pop-a"]);

    // Simulate a prior partial recent scan pausing at POP A when late POP B (< POP A) lands.
    {
        let mut kv = fake.kv.borrow_mut();
        let entry = kv.get_mut(ingest::WATERMARK_KEY).unwrap();
        entry.0 += 1;
        entry.1["raw_scan"] = pop_a.clone().into();
        entry.1["raw_scan_due"] = true.into();
    }
    fake.now
        .set(fastly_log_analytics::admin::schedule::next_ingest_at(
            &fastly_log_analytics::admin::schedule::peek(
                &fake,
                fastly_log_analytics::admin::schedule::SCHED_KEY,
            )
            .unwrap()
            .mirror,
        ));
    let pop_b = put_raw(&fake, BASE, "02_POPB", &[line(BASE + 2, "pop-b")]);
    assert!(pop_b < pop_a);
    fake.mtimes.borrow_mut().insert(pop_b, BASE + 18);

    // Ensure the next active-tail tick picks up POP B immediately without waiting a full period.
    let _ = finish_tick(&fake);
    assert_eq!(
        discover_ips(&fake),
        ["pop-a", "pop-b"],
        "finishing a partial raw_scan past POP B must wrap back to floor before clearing more_pending"
    );
    let wm = &fake.kv.borrow()[ingest::WATERMARK_KEY].1;
    assert_eq!(wm["raw_scan"], "");
    assert_eq!(wm["raw_scan_stop"], "");
    assert_eq!(wm["raw_scan_due"], false);
}

#[test]
fn multi_page_recent_settle_window_terminates_without_infinite_wrap_loop() {
    let fake = Fake::new(BASE + 70);
    tick_runtime(&fake);
    let mut svc = service();
    svc.log_period = 60;
    fake.kv.borrow_mut().insert(
        format!("svc:{SID}"),
        (1, serde_json::to_value(&svc).unwrap()),
    );

    // Seed 225 raw objects within the 60s settle window so `recent_candidates` exceeds
    // LIST_PAGE (200) and requires multiple passes; it must finish and go idle cleanly.
    for i in 0..225usize {
        let pop = format!("p{i:03}");
        let key = put_raw(
            &fake,
            BASE + 60,
            &pop,
            &[line(BASE + 61, &format!("ip-{i}"))],
        );
        fake.mtimes.borrow_mut().insert(key, BASE + 65);
    }
    let _ = finish_tick(&fake);
    {
        let wm_after_forward = fake.kv.borrow()[ingest::WATERMARK_KEY].1.clone();
        assert_eq!(
            wm_after_forward["raw_scan_due"], false,
            "watermark after initial ingest should not be stuck in an infinite recent wrap loop"
        );
        assert_eq!(wm_after_forward["raw_scan"], "");
        assert_eq!(wm_after_forward["raw_scan_stop"], "");
    }

    // Now force `recent_candidates` itself through >200 objects (starting from floor after a reset)
    // and confirm multi-page scans terminate cleanly instead of looping floor -> next -> floor.
    {
        let mut kv = fake.kv.borrow_mut();
        let entry = kv.get_mut(ingest::WATERMARK_KEY).unwrap();
        entry.0 += 1;
        entry.1["raw_scan"] = "".into();
        entry.1["raw_scan_stop"] = "".into();
        entry.1["raw_scan_due"] = true.into();
    }
    let late = put_raw(&fake, BASE, "000_LATE", &[line(BASE + 2, "late-multi")]);
    fake.mtimes.borrow_mut().insert(late, BASE + 66);

    let mut iterations = 0;
    for _ in 0..15 {
        iterations += 1;
        fake.now.set(fake.now.get() + 5);
        fake.new_request();
        run_tick(&fake);
        let cont = fastly_log_analytics::admin::schedule::clock_continue_wanted(&fake, "/_tick");
        let wm = &fake.kv.borrow()[ingest::WATERMARK_KEY].1;
        if !cont && wm["raw_scan_due"] != true {
            break;
        }
    }
    let wm = &fake.kv.borrow()[ingest::WATERMARK_KEY].1;
    assert_eq!(
        wm["raw_scan_due"], false,
        "looped after {iterations} ticks: {wm}"
    );
    assert_eq!(wm["raw_scan"], "");
    assert_eq!(wm["raw_scan_stop"], "");
    assert!(
        discover_ips(&fake).iter().any(|ip| ip == "late-multi"),
        "expected late-multi to be discovered across multi-page scan"
    );
}
