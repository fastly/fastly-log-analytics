use super::support::*;
use fastly_log_analytics::ingest::{
    self,
    convert::{self, RequestSchema, Segment},
    worker,
};
use serde_json::json;
use std::collections::BTreeMap;

#[test]
fn a_fine_segment_size_cuts_a_large_object_into_at_most_the_object_segment_cap() {
    let fake = Fake::new();
    fake.set("ingest_segment_kib", "64");
    let mut seed = 7;
    let mut text = Vec::new();
    let mut expected = Vec::new();
    for i in 0..20_000 {
        let id = format!("big-{i:06}");
        let url = format!("/{}", random_text(&mut seed, 80));
        text.extend_from_slice(
            json!({"timestamp": iso(BASE + (i % 60)), "ip": id, "status": 200, "url": url})
                .to_string()
                .as_bytes(),
        );
        text.push(b'\n');
        expected.push(id);
    }
    let name = long_name("big", 900);
    let key = raw_key(BASE, &name, "zst");
    let body = gz(&text);
    assert!(body.len() as u64 * 8 / (64 * 1024) > 3 * ingest::coordinator::MAX_OBJECT_SEGMENTS);
    fake.bucket.borrow_mut().insert(key.clone(), body);
    tick(&fake).unwrap();
    let first = plan(&fake);
    let segments = first["segments"].as_object().unwrap().len();
    assert!(
        (3..=ingest::coordinator::MAX_OBJECT_SEGMENTS as usize).contains(&segments),
        "{segments} segments"
    );
    drain(&fake, 30);
    assert_eq!(processed_ips(&fake), sorted(expected));
    assert_eq!(deleteq_keys(&fake), vec![key]);
    assert!(fake.plan_peak.get() <= KV_READ_LIMIT);
}

#[test]
fn a_resegment_past_the_plan_bound_holds_its_object_visibly_and_loses_no_line() {
    let fake = Fake::new();
    fake.set("ingest_segment_kib", "64");
    fake.set("ingest_relay", "16");
    let mut by_key = BTreeMap::new();
    for i in 0..100 {
        let name = long_name(&format!("dense{i:03}"), 900);
        let ids = put_object(&fake, BASE, &name, 600, 1000, false);
        by_key.insert(raw_key(BASE, &name, "zst"), ids);
    }
    drain(&fake, 40);
    let held = held_keys(&fake);
    assert!(!held.is_empty(), "no object was held");
    let mut expected: Vec<String> = by_key
        .iter()
        .filter(|(k, _)| !held.contains(k))
        .flat_map(|(_, ids)| ids.clone())
        .collect();
    expected.sort();
    assert_eq!(processed_ips(&fake), expected);
    for key in &held {
        assert!(fake.bucket.borrow().contains_key(key));
    }
    let mut accounted = deleteq_keys(&fake);
    accounted.extend(held);
    accounted.sort();
    assert_eq!(accounted, by_key.keys().cloned().collect::<Vec<_>>());
    assert!(
        fake.plan_peak.get() <= KV_READ_LIMIT,
        "{}",
        fake.plan_peak.get()
    );
}

#[test]
fn straggler_replan_fits_within_kv_limit_and_preserves_sweep_cursor() {
    let fake = Fake::new();
    let prior_cursor = raw_key(BASE, "cursor-before-straggler-batch", "zst");
    let mark_key = raw_key(BASE + 3600, "watermark", "zst");
    fake.kv.borrow_mut().insert(
        ingest::WATERMARK_KEY.into(),
        (
            1,
            json!({
                "key": mark_key,
                "run_id": "wm0",
                "at": BASE as u64 + 3600,
                "sweep": {"after": prior_cursor, "at": BASE as u64 + 3600},
                "passes": [],
                "swept": [],
            }),
        ),
    );
    let mut raw_keys = Vec::new();
    let mut sizes = Vec::new();
    for i in 0..240 {
        let name = long_name(&format!("strag{i:03}"), 900);
        put_object(&fake, BASE + 60, &name, 2, 10, false);
        let key = raw_key(BASE + 60, &name, "zst");
        let sz = fake.bucket.borrow()[&key].len() as u64;
        raw_keys.push(key);
        sizes.push(sz);
    }
    let mut shards = BTreeMap::new();
    for (idx, chunk) in raw_keys.chunks(worker::SHARD_MAX_OBJECTS).enumerate() {
        shards.insert(idx.to_string(), chunk.to_vec());
    }
    let straggler_plan = json!({
        "version": 2,
        "plan_id": "abandonedstr",
        "nonce": "0102030405060708",
        "stream": "request",
        "table": "request",
        "schema": RequestSchema::base().hash(),
        "custom": [],
        "window_s": 60,
        "sizes": sizes,
        "raw_keys": raw_keys,
        "shards": shards,
        "segments": {},
        "segment_bytes": 0,
        "results": {},
        "failures": {"0": 3},
        "attempt": 3,
        "lease_until": 0,
        "created_at": BASE as u64 + 3600,
        "abandoning": "shard_failures",
        "replans": 3,
        "straggler": true,
        "sweep_next": "",
    });
    fake.kv
        .borrow_mut()
        .insert(ingest::PLAN_KEY.into(), (1, straggler_plan));
    tick(&fake).unwrap();
    let replanned = plan(&fake);
    assert_eq!(replanned["straggler"], true, "{replanned}");
    assert!(replanned["abandoning"].is_null(), "{replanned}");
    let kept = replanned["raw_keys"].as_array().unwrap().len();
    assert!(kept > 0 && kept < raw_keys.len(), "kept={kept}");
    assert_eq!(replanned["sweep_next"], prior_cursor);
    assert!(
        fake.plan_peak.get() <= KV_READ_LIMIT,
        "plan_peak={}",
        fake.plan_peak.get()
    );
}

#[test]
fn worker_segment_prefix_skip_stops_at_vcpu_budget_before_wall_stop() {
    let fake = Fake::new();
    let (text, _) = ndjson(40_000);
    let key = raw_key(BASE, "vcpu-skip", "zst");
    let body = gz(&text);
    fake.bucket.borrow_mut().insert(key.clone(), body.clone());
    let mut shard = shard_request(std::slice::from_ref(&key));
    shard.segment = Some(Segment {
        start: text.len() as u64 - 1000,
        end: None,
    });
    shard.segment_bytes = 64 * 1024;
    // Wall clock does not advance (stall_after_get is false), but worker vCPU reaches 800 ms.
    fake.vcpu_after_get.set(worker::VCPU_STOP_MS);
    let reply = run_worker(&fake, &shard, worker::RANGE_PATH);
    assert_eq!(reply["status"], "error", "{reply}");
    assert_eq!(reply["error"], "worker_budget_stopped");
    assert!(fake.keys("processed/").is_empty());
    assert_eq!(fake.bucket.borrow()[&key], body);
}

#[test]
fn persistently_budget_stopping_single_segment_shard_is_held_on_replan_and_other_shards_commit() {
    let fake = Fake::new();
    fake.set("ingest_segment_kib", "64");
    let (bad_text, _) = ndjson(25_000);
    assert!(bad_text.len() as u64 > 2 * convert::CHECKPOINT_BYTES);
    let bad_key = raw_key(BASE, "a-bad-seg", "zst");
    let bad_body = gz(&bad_text);
    assert!(bad_body.len() * 8 > 2 * 64 * 1024);
    fake.bucket
        .borrow_mut()
        .insert(bad_key.clone(), bad_body.clone());
    let good_ids = put_object(&fake, BASE + 60, "b-good", 40, 10, false);
    let good_key = raw_key(BASE + 60, "b-good", "zst");
    // Fetching `bad_key` burns the worker vCPU budget, so segments whose prefix >= CHECKPOINT_BYTES
    // fail with `worker_budget_stopped` on every attempt.
    fake.stall_keys.borrow_mut().insert(bad_key.clone());

    drain(&fake, 15);
    assert!(committed(&fake));
    assert_eq!(processed_ips(&fake), sorted(good_ids));
    assert_eq!(deleteq_keys(&fake), vec![good_key]);
    assert_eq!(held_keys(&fake), vec![bad_key.clone()]);
    assert_eq!(fake.bucket.borrow()[&bad_key], bad_body);
    let held_reasons: Vec<String> = fake
        .kv
        .borrow()
        .iter()
        .filter(|(k, _)| k.starts_with(ingest::DELETEQ_PREFIX))
        .flat_map(|(_, (_, v))| {
            v["held"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| {
                    assert_eq!(h["status"], "failed");
                    h["reason"].as_str().unwrap().to_owned()
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(held_reasons, vec!["worker_budget_stopped".to_owned()]);
}

#[test]
fn default_segment_bytes_pre_segments_above_default_estimated_and_allows_higher_override() {
    assert_eq!(ingest::coordinator::DEFAULT_SEGMENT_BYTES, 6144 * 1024);
    assert_eq!(ingest::coordinator::SHARD_MAX_ZSTD_BYTES, 512 * 1024);
    assert_eq!(ingest::coordinator::MAX_OBJECT_SEGMENTS, 30);
    assert_eq!(ingest::worker::MAX_SEGMENT_BYTES, 24 * 1024 * 1024);

    let fake = Fake::new();
    let mut seed = 17u64;
    let mut text = Vec::new();
    let mut expected = Vec::new();
    for i in 0..16_000 {
        let id = format!("seg-{i:06}");
        let url = format!("/{}", random_text(&mut seed, 100));
        text.extend_from_slice(
            json!({"timestamp": iso(BASE + (i % 60)), "ip": id, "status": 200, "url": url})
                .to_string()
                .as_bytes(),
        );
        text.push(b'\n');
        expected.push(id);
    }
    let key = raw_key(BASE, "medium-zst", "zst");
    let body = gz(&text);
    // ~1.4 MiB zstd (~11 MiB estimated at 8:1): > 6 MiB default, <= 24 MiB max.
    assert!(body.len() as u64 * 8 > ingest::coordinator::DEFAULT_SEGMENT_BYTES);
    assert!(body.len() as u64 * 8 <= ingest::worker::MAX_SEGMENT_BYTES);
    fake.bucket.borrow_mut().insert(key.clone(), body.clone());

    tick(&fake).unwrap();
    let first = plan(&fake);
    assert_eq!(first["version"], 3, "{first}");
    assert_eq!(
        first["segment_bytes"],
        ingest::coordinator::DEFAULT_SEGMENT_BYTES
    );
    assert!(first["segments"].as_object().unwrap().len() >= 2, "{first}");
    drain(&fake, 20);
    assert!(committed(&fake));
    assert_eq!(processed_ips(&fake), sorted(expected.clone()));
    assert_eq!(deleteq_keys(&fake), vec![key.clone()]);

    // Explicit `ingest_segment_kib = 24576` (24 MiB) overrides upward to MAX_SEGMENT_BYTES.
    let fake_hi = Fake::new();
    fake_hi.set("ingest_segment_kib", "24576");
    fake_hi.bucket.borrow_mut().insert(key, body);
    tick(&fake_hi).unwrap();
    let hi_plan = plan(&fake_hi);
    assert_eq!(hi_plan["version"], 2, "{hi_plan}");
    assert_eq!(hi_plan["segment_bytes"], ingest::worker::MAX_SEGMENT_BYTES);
    assert!(hi_plan.get("segments").is_none());
    assert_eq!(processed_ips(&fake_hi), sorted(expected));
}

#[test]
fn single_file_heap_guard_returns_segment_and_resegment_halves_small_objects() {
    let fake = Fake::new();
    let (text, expected) = ndjson(1_200);
    assert!(text.len() > 100 * 1024);
    assert!(text.len() < 4 * 1024 * 1024);
    let key = raw_key(BASE, "heap-single", "zst");
    let body = gz(&text);
    fake.bucket.borrow_mut().insert(key.clone(), body);

    // Worker returns `segment` before Parquet encoding when heap >= HEAP_SPLIT_MIB on a lone
    // unsegmented object with segmenting enabled.
    fake.heap_mib.set(Some(worker::HEAP_SPLIT_MIB));
    let mut shard = shard_request(std::slice::from_ref(&key));
    shard.segment_bytes = ingest::coordinator::DEFAULT_SEGMENT_BYTES;
    let reply = run_worker(&fake, &shard, worker::PATH);
    assert_eq!(reply["status"], "segment", "{reply}");
    assert_eq!(reply["total"], text.len() as u64);
    assert!(fake.keys("processed/").is_empty());

    // End-to-end: coordinator receives `segment` with total <= segment_bytes, halves
    // segment_bytes, cuts into >= 2 segments, and drains without loss or duplicates.
    fake.heap_mib.set(None);
    fake.heap_once_whole.set(Some(worker::HEAP_SPLIT_MIB));
    tick(&fake).unwrap();
    let after = plan(&fake);
    assert_eq!(after["version"], 3, "{after}");
    let seg_bytes = after["segment_bytes"].as_u64().unwrap();
    assert!(
        seg_bytes < ingest::coordinator::DEFAULT_SEGMENT_BYTES,
        "expected halved segment_bytes, got {seg_bytes}"
    );
    assert!(after["segments"].as_object().unwrap().len() >= 2, "{after}");
    drain(&fake, 15);
    assert!(committed(&fake));
    assert_eq!(processed_ips(&fake), sorted(expected));
    assert_eq!(deleteq_keys(&fake), vec![key]);
}

#[test]
fn heap_pressure_splits_a_closed_range_before_writes_without_overlapping_its_tail() {
    let fake = Fake::new();
    fake.set("ingest_segment_kib", "256");
    fake.set("ingest_fanout", "1");
    let expected = put_object(&fake, BASE, "closed", 8_000, 80, false);
    fake.heap_mib.set(Some(worker::HEAP_SPLIT_MIB));
    tick(&fake).unwrap();
    let saved = plan(&fake);
    assert_eq!(saved["version"], 3);
    assert!(
        fake.keys("processed/").is_empty(),
        "closed segment wrote under pressure"
    );
    assert_eq!(saved["lease_until"], 0);
    fake.heap_mib.set(None);
    drain(&fake, 20);
    assert_eq!(processed_ips(&fake), sorted(expected));
    assert!(held_keys(&fake).is_empty());
}

#[test]
fn segmented_backlog_recovers_within_settle_without_relearning_the_worker_limit() {
    let fake = Fake::new();
    fake.missing_segment_bytes_above.set(Some(1024 * 1024));
    let mut seed = 29;
    let mut expected = Vec::new();
    for minute in [BASE, BASE + 60] {
        let mut text = String::new();
        for i in 0..6_000 {
            let rid = format!("{minute}-{i:04}");
            let url = format!("/assets/{}/index.js", random_text(&mut seed, 130));
            for (edge, pop) in [(true, "ORD"), (false, "IAD")] {
                let id = format!("{rid}-{pop}");
                let row = json!({
                    "timestamp": iso(minute + i / 100), "ip": id, "url": url,
                    "status": 200, "cache": "MISS", "edge": edge, "pop": pop,
                    "rid": if edge { rid.as_str() } else { id.as_str() },
                    "prid": if edge { "" } else { &rid }, "ttfb": 0.025,
                    "ua": random_text(&mut seed, 80)
                });
                text.push_str(&row.to_string());
                text.push('\n');
                expected.push(id);
            }
        }
        let body = zst(text.as_bytes());
        assert!(body.len() > 1024 * 1024);
        fake.bucket
            .borrow_mut()
            .insert(raw_key(minute, "logs", "zst"), body);
        let mut busy = 0;
        for _ in 0..80 {
            // tick() advances 120 s, but under backlog the next turn is only 6 s later.
            fake.now.set(fake.now.get() - 114);
            let report = tick(&fake).unwrap();
            busy += usize::from(report.busy);
            if report.converted != 0 {
                break;
            }
        }
        assert!(
            committed(&fake),
            "still pending after 480 s ({busy} busy ticks)"
        );
        if minute == BASE {
            assert_eq!(busy, 14, "one 90 s lease between six-second turns");
        } else {
            assert_eq!(busy, 0, "the next file hit the same worker limit");
        }
    }
    assert_eq!(processed_ips(&fake), sorted(expected));
    assert!(held_keys(&fake).is_empty());
    assert_eq!(deleteq_keys(&fake).len(), 2);
    assert!(fake.plan_peak.get() <= KV_READ_LIMIT);
}

#[test]
fn repeated_worker_missing_halves_segment_bytes_until_segments_succeed() {
    let fake = Fake::new();
    let mut seed = 29u64;
    let mut text = Vec::new();
    let mut expected = Vec::new();
    for i in 0..14_000 {
        let id = format!("oom-{i:06}");
        let url = format!("/{}", random_text(&mut seed, 100));
        text.extend_from_slice(
            json!({"timestamp": iso(BASE + (i % 60)), "ip": id, "status": 200, "url": url})
                .to_string()
                .as_bytes(),
        );
        text.push(b'\n');
        expected.push(id);
    }
    let big_key = raw_key(BASE, "a-big", "zst");
    let big_body = gz(&text);
    assert!(big_body.len() as u64 * 8 > ingest::coordinator::DEFAULT_SEGMENT_BYTES);
    fake.bucket.borrow_mut().insert(big_key.clone(), big_body);
    let small_ids = put_object(&fake, BASE + 60, "b-small", 20, 10, false);
    let small_key = raw_key(BASE + 60, "b-small", "zst");
    expected.extend(small_ids);

    // Segments larger than 512 KiB crash with `worker_missing`. Replans halve 6 MiB -> 3 MiB -> 1.5 MiB -> 768 KiB -> 384 KiB.
    fake.missing_segment_bytes_above.set(Some(512 * 1024));
    drain(&fake, 40);
    assert!(committed(&fake));
    assert_eq!(processed_ips(&fake), sorted(expected));
    let mut dq = deleteq_keys(&fake);
    dq.sort();
    assert_eq!(dq, vec![big_key, small_key]);
    assert!(held_keys(&fake).is_empty());
}

#[test]
fn persistent_worker_missing_on_unsegmented_or_segmented_poison_object_holds_at_min_segment() {
    let fake = Fake::new();
    let (bad_text, _) = ndjson(800);
    let bad_key = raw_key(BASE, "a-poison", "zst");
    let bad_body = gz(&bad_text);
    // Small enough to start unsegmented (estimate <= 6 MiB at default segment size).
    assert!(bad_body.len() as u64 * 8 <= ingest::coordinator::DEFAULT_SEGMENT_BYTES);
    fake.bucket
        .borrow_mut()
        .insert(bad_key.clone(), bad_body.clone());
    let good_ids = put_object(&fake, BASE + 60, "b-good", 30, 10, false);
    let good_key = raw_key(BASE + 60, "b-good", "zst");
    fake.missing_keys.borrow_mut().insert(bad_key.clone());

    // Replan 1 must subdivide the unsegmented poison object into >= 2 segments (2 MiB), then
    // keep halving down to 64 KiB (MIN_SEGMENT_BYTES), and finally hold it with `worker_missing`
    // while `b-good` converts and commits.
    drain(&fake, 80);
    assert!(committed(&fake));
    assert_eq!(processed_ips(&fake), sorted(good_ids));
    assert_eq!(deleteq_keys(&fake), vec![good_key]);
    assert_eq!(held_keys(&fake), vec![bad_key.clone()]);
    assert_eq!(fake.bucket.borrow()[&bad_key], bad_body);
    let held_reasons: Vec<String> = fake
        .kv
        .borrow()
        .iter()
        .filter(|(k, _)| k.starts_with(ingest::DELETEQ_PREFIX))
        .flat_map(|(_, (_, v))| {
            v["held"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h["reason"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(held_reasons, vec!["worker_missing".to_owned()]);
}

#[test]
fn default_sizing_pre_segments_two_mib_to_three_and_fits_sixteen_mib_within_plan_bytes() {
    let fake_two_mib = Fake::new();
    let two_mib_key = raw_key(BASE, "wave-1920kib", "zst");
    // 1.92 MiB zstd (15.36 MiB estimated at 8:1) -> ceil(15.36 / 6) = 3 segments on plan 1.
    let two_mib_body = vec![0u8; 2_013_265];
    fake_two_mib
        .bucket
        .borrow_mut()
        .insert(two_mib_key.clone(), two_mib_body);
    tick(&fake_two_mib).unwrap();
    let two_plan = plan(&fake_two_mib);
    assert_eq!(two_plan["version"], 3, "{two_plan}");
    assert_eq!(
        two_plan["segment_bytes"],
        ingest::coordinator::DEFAULT_SEGMENT_BYTES
    );
    assert_eq!(
        two_plan["segments"].as_object().unwrap().len(),
        3,
        "{two_plan}"
    );
    assert!(fake_two_mib.plan_peak.get() <= KV_READ_LIMIT);

    // 16 MiB zstd (128 MiB estimated at 8:1) -> ceil(128 / 6) = 22 segments (within MAX_OBJECT_SEGMENTS = 30) and fits PLAN_BYTES.
    let fake_sixteen_mib = Fake::new();
    let sixteen_key = raw_key(BASE, &long_name("burst-16mib", 80), "zst");
    let sixteen_body = vec![0u8; 16 * 1024 * 1024];
    fake_sixteen_mib
        .bucket
        .borrow_mut()
        .insert(sixteen_key, sixteen_body);
    tick(&fake_sixteen_mib).unwrap();
    let sixteen_plan = plan(&fake_sixteen_mib);
    assert_eq!(sixteen_plan["version"], 3, "{sixteen_plan}");
    assert_eq!(
        sixteen_plan["segments"].as_object().unwrap().len(),
        22,
        "{sixteen_plan}"
    );
    assert_eq!(
        sixteen_plan["segment_bytes"].as_u64().unwrap(),
        ingest::coordinator::DEFAULT_SEGMENT_BYTES,
        "{sixteen_plan}"
    );
    assert!(
        fake_sixteen_mib.plan_peak.get() <= KV_READ_LIMIT,
        "plan_peak={}",
        fake_sixteen_mib.plan_peak.get()
    );
}

#[test]
fn small_objects_pack_multi_key_shards_within_compressed_shard_cap() {
    let fake = Fake::new();
    for i in 0..30 {
        let key = raw_key(BASE, &format!("low-rps-{i:02}"), "zst");
        fake.bucket.borrow_mut().insert(key, vec![0u8; 22 * 1024]);
    }
    tick(&fake).unwrap();
    let p = plan(&fake);
    assert_eq!(p["version"], 2, "{p}");
    assert!(p.get("segments").is_none(), "{p}");
    let shards = p["shards"].as_object().unwrap();
    assert!(!shards.is_empty());
    for (id, keys) in shards {
        let count = keys.as_array().unwrap().len();
        // 512 KiB / 22 KiB = 23 max, capped by SHARD_MAX_OBJECTS (22); balance packs fewer across 8 workers.
        assert!((1..=22).contains(&count), "shard {id} packed {count} keys");
    }
}
