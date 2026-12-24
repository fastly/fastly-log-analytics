use crate::{
    admin::{rfc3339_from_secs, Service},
    ingest::cache_state,
    shell::{cache_ops_remaining, Runtime},
};
use serde_json::{json, Map, Value};
use std::{collections::BTreeMap, time::Duration};

const STATUS_CODES: &[u16] = &[
    200, 204, 301, 302, 304, 400, 401, 403, 404, 429, 500, 502, 503, 504,
];
const OBJ_SIZE_KEYS: &[&str] = &["1k", "10k", "100k", "1m", "10m", "100m", "1g", "other"];
const STATUS_BREAKDOWN_KEYS: &[&str] = &[
    "status_1xx",
    "status_2xx",
    "status_3xx",
    "status_4xx",
    "status_5xx",
];

const SEED_CACHE_TTL: Duration = Duration::from_secs(15);
const TICK_CACHE_TTL: Duration = Duration::from_secs(1);
const LAST_GOOD_TTL: Duration = Duration::from_secs(300);
const SEED_TIMEOUT: Duration = Duration::from_secs(5);
const TICK_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Default)]
struct PopCounter {
    incomplete_cache: bool,
    missing_errors: bool,
    requests: i64,
    errors: i64,
    hits: i64,
    miss: i64,
}

fn json_i64(obj: &Map<String, Value>, key: &str) -> i64 {
    match obj.get(key) {
        Some(Value::Number(num)) => {
            if let Some(v) = num.as_i64() {
                v
            } else if let Some(v) = num.as_u64() {
                i64::try_from(v).unwrap_or(i64::MAX)
            } else if let Some(v) = num.as_f64() {
                v as i64
            } else {
                0
            }
        }
        _ => 0,
    }
}

fn json_f64(obj: &Map<String, Value>, key: &str) -> f64 {
    match obj.get(key) {
        Some(Value::Number(num)) => num.as_f64().unwrap_or(0.0),
        _ => 0.0,
    }
}

fn round_dp(value: f64, places: u32) -> f64 {
    let factor = 10_f64.powi(places as i32);
    let rounded = (value * factor).round() / factor;
    if rounded == 0.0 {
        0.0
    } else {
        rounded
    }
}

pub fn transform_single_second(data_point: &Value, timestamp: String) -> Value {
    let mut tick = transform_rt_response(
        &json!({
            "Data": [data_point],
            "Timestamp": 0,
            "AggregateDelay": 0,
        }),
        0,
    );
    if let Some(obj) = tick.as_object_mut() {
        obj.insert("timestamp".into(), Value::String(timestamp));
    }
    tick
}

pub fn transform_rt_response(rt_json: &Value, now: u64) -> Value {
    let data_points = rt_json
        .get("Data")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let n = (data_points.len().max(1)) as f64;

    let mut total_requests: i64 = 0;
    let mut total_errors: i64 = 0;
    let mut total_hits: i64 = 0;
    let mut total_miss: i64 = 0;
    let mut total_pass: i64 = 0;
    let mut total_synth: i64 = 0;
    let mut total_bandwidth: i64 = 0;
    let mut total_shield: i64 = 0;
    let mut _total_shield_resp_bytes: i64 = 0;
    let mut total_waf_blocked: i64 = 0;
    let mut total_waf_logged: i64 = 0;
    let mut total_waf_passed: i64 = 0;
    let mut total_bereq_bytes: i64 = 0;
    let mut status_breakdown: BTreeMap<String, i64> = BTreeMap::new();
    let mut pop_counters: BTreeMap<String, PopCounter> = BTreeMap::new();

    let mut total_origin_offload: f64 = 0.0;
    let mut sum_hit_time: f64 = 0.0;
    let mut sum_miss_time: f64 = 0.0;
    let mut sum_pass_time: f64 = 0.0;

    let mut total_http2: i64 = 0;
    let mut total_http3: i64 = 0;
    let mut total_ipv6: i64 = 0;
    let mut total_tls_v12: i64 = 0;
    let mut total_tls_v13: i64 = 0;

    let mut total_ddos_action_blackhole: i64 = 0;
    let mut total_ddos_action_tarpit: i64 = 0;
    let mut total_ddos_action_close: i64 = 0;
    let mut total_ddos_action_downgrade: i64 = 0;
    let mut total_ddos_detect: i64 = 0;
    let mut total_ddos_mitigate: i64 = 0;

    let mut status_detail: BTreeMap<String, i64> = BTreeMap::new();
    let mut object_size_distribution: BTreeMap<String, i64> = BTreeMap::new();

    let mut total_origin_fetches: i64 = 0;
    let mut total_origin_revalidations: i64 = 0;
    let mut total_origin_cache_fetches: i64 = 0;

    let mut total_shield_hit_requests: i64 = 0;
    let mut total_shield_miss_requests: i64 = 0;
    let mut total_shield_revalidations: i64 = 0;
    let mut total_shield_fetch_body_bytes: i64 = 0;

    let mut total_request_collapse_usable: i64 = 0;
    let mut total_request_collapse_unusable: i64 = 0;

    let mut total_segblock_origin: i64 = 0;
    let mut total_segblock_shield: i64 = 0;

    let mut total_bot_challenge_starts: i64 = 0;
    let mut total_bot_challenges_issued: i64 = 0;
    let mut total_bot_challenges_succeeded: i64 = 0;
    let mut total_bot_challenges_failed: i64 = 0;
    let mut total_bot_detected: i64 = 0;
    let mut total_bot_verified: i64 = 0;
    let mut total_bot_ai_crawlers: i64 = 0;

    let mut sum_compute_exec_time: f64 = 0.0;
    let mut sum_compute_req_time: f64 = 0.0;
    let mut total_compute_ram: i64 = 0;
    let mut total_compute_bereq_errors: i64 = 0;
    let mut total_compute_guest_errors: i64 = 0;
    let mut total_compute_resource_exceeded: i64 = 0;

    let mut total_restarts: i64 = 0;
    let mut total_recv_sub_count: i64 = 0;
    let mut sum_recv_sub_time: f64 = 0.0;
    let mut total_fetch_sub_count: i64 = 0;
    let mut sum_fetch_sub_time: f64 = 0.0;
    let mut total_deliver_sub_count: i64 = 0;
    let mut sum_deliver_sub_time: f64 = 0.0;
    let mut total_error_sub_count: i64 = 0;
    let mut sum_error_sub_time: f64 = 0.0;

    let mut miss_histogram: BTreeMap<String, i64> = BTreeMap::new();
    let empty_map = Map::new();
    let mut aggregates = Vec::with_capacity(data_points.len());

    for point in data_points {
        let dc_data = point.get("datacenter").and_then(Value::as_object);
        if let Some(dc_map) = dc_data {
            for (pop_name, pop_stats) in dc_map {
                let Some(pop_obj) = pop_stats.as_object() else {
                    continue;
                };
                let pop_reqs = json_i64(pop_obj, "requests");
                if pop_reqs > 0 {
                    let entry = pop_counters.entry(pop_name.clone()).or_default();
                    entry.incomplete_cache |= !pop_obj.get("hits").is_some_and(Value::is_number)
                        || !pop_obj.get("miss").is_some_and(Value::is_number);
                    entry.missing_errors |=
                        !pop_obj.get("status_5xx").is_some_and(Value::is_number);
                    entry.requests += pop_reqs;
                    entry.errors += json_i64(pop_obj, "status_5xx");
                    entry.hits += json_i64(pop_obj, "hits");
                    entry.miss += json_i64(pop_obj, "miss");
                }
            }
        }

        let mut agg = point
            .get("aggregated")
            .and_then(Value::as_object)
            .or(dc_data)
            .unwrap_or(&empty_map);
        if let Some(all_obj) = agg.get("all").and_then(Value::as_object) {
            agg = all_obj;
        } else if !agg.contains_key("requests") && !agg.contains_key("status_2xx") {
            if let Some(first_obj) = agg.values().find_map(Value::as_object) {
                agg = first_obj;
            }
        }

        aggregates.push(agg);
        let requests = json_i64(agg, "requests");
        total_requests += requests;
        total_errors += json_i64(agg, "status_5xx") + json_i64(agg, "status_4xx");
        total_hits += json_i64(agg, "hits");
        total_miss += json_i64(agg, "miss");
        total_pass += json_i64(agg, "pass");
        total_synth += json_i64(agg, "synth");
        total_bandwidth += json_i64(agg, "resp_body_bytes") + json_i64(agg, "resp_header_bytes");
        total_shield += json_i64(agg, "shield");
        _total_shield_resp_bytes +=
            json_i64(agg, "shield_resp_body_bytes") + json_i64(agg, "shield_resp_header_bytes");
        total_waf_blocked += json_i64(agg, "waf_blocked");
        total_waf_logged += json_i64(agg, "waf_logged");
        total_waf_passed += json_i64(agg, "waf_passed");
        total_bereq_bytes +=
            json_i64(agg, "bereq_header_bytes") + json_i64(agg, "bereq_body_bytes");

        total_origin_offload += json_f64(agg, "origin_offload");
        sum_hit_time += json_f64(agg, "hit_time");
        sum_miss_time += json_f64(agg, "miss_time");
        sum_pass_time += json_f64(agg, "pass_time");

        total_http2 += json_i64(agg, "http2");
        total_http3 += json_i64(agg, "http3");
        total_ipv6 += json_i64(agg, "ipv6");
        total_tls_v12 += json_i64(agg, "tls_v12");
        total_tls_v13 += json_i64(agg, "tls_v13");

        total_ddos_action_blackhole += json_i64(agg, "ddos_action_blackhole");
        total_ddos_action_tarpit += json_i64(agg, "ddos_action_tarpit");
        total_ddos_action_close += json_i64(agg, "ddos_action_close");
        total_ddos_action_downgrade += json_i64(agg, "ddos_action_downgrade");
        total_ddos_detect += json_i64(agg, "ddos_protection_requests_detect_count");
        total_ddos_mitigate += json_i64(agg, "ddos_protection_requests_mitigate_count");

        for &code in STATUS_CODES {
            let key_in = format!("status_{code}");
            let count = json_i64(agg, &key_in);
            if count != 0 {
                *status_detail.entry(code.to_string()).or_insert(0) += count;
            }
        }
        for &size_key in OBJ_SIZE_KEYS {
            let key_in = format!("object_size_{size_key}");
            let count = json_i64(agg, &key_in);
            if count != 0 {
                *object_size_distribution
                    .entry(size_key.to_string())
                    .or_insert(0) += count;
            }
        }

        total_origin_fetches += json_i64(agg, "origin_fetches");
        total_origin_revalidations += json_i64(agg, "origin_revalidations");
        total_origin_cache_fetches += json_i64(agg, "origin_cache_fetches");

        total_shield_hit_requests += json_i64(agg, "shield_hit_requests");
        total_shield_miss_requests += json_i64(agg, "shield_miss_requests");
        total_shield_revalidations += json_i64(agg, "shield_revalidations");
        total_shield_fetch_body_bytes += json_i64(agg, "shield_fetch_body_bytes");

        total_request_collapse_usable += json_i64(agg, "request_collapse_usable_count");
        total_request_collapse_unusable += json_i64(agg, "request_collapse_unusable_count");

        total_segblock_origin += json_i64(agg, "segblock_origin_fetches");
        total_segblock_shield += json_i64(agg, "segblock_shield_fetches");

        total_bot_challenge_starts += json_i64(agg, "bot_challenge_starts");
        total_bot_challenges_issued += json_i64(agg, "bot_challenges_issued");
        total_bot_challenges_succeeded += json_i64(agg, "bot_challenges_succeeded");
        total_bot_challenges_failed += json_i64(agg, "bot_challenges_failed");
        total_bot_detected += json_i64(agg, "bot_edge_requests_detected_count");
        total_bot_verified += json_i64(agg, "bot_edge_requests_verified_count");
        total_bot_ai_crawlers += json_i64(agg, "bot_edge_requests_ai_crawler_count");

        sum_compute_exec_time += json_f64(agg, "compute_execution_time_ms");
        sum_compute_req_time += json_f64(agg, "compute_request_time_ms");
        total_compute_ram += json_i64(agg, "compute_ram_used");
        total_compute_bereq_errors += json_i64(agg, "compute_bereq_errors");
        total_compute_guest_errors += json_i64(agg, "compute_guest_errors");
        total_compute_resource_exceeded += json_i64(agg, "compute_resource_limit_exceeded");

        total_restarts += json_i64(agg, "restarts");
        total_recv_sub_count += json_i64(agg, "recv_sub_count");
        sum_recv_sub_time += json_f64(agg, "recv_sub_time");
        total_fetch_sub_count += json_i64(agg, "fetch_sub_count");
        sum_fetch_sub_time += json_f64(agg, "fetch_sub_time");
        total_deliver_sub_count += json_i64(agg, "deliver_sub_count");
        sum_deliver_sub_time += json_f64(agg, "deliver_sub_time");
        total_error_sub_count += json_i64(agg, "error_sub_count");
        sum_error_sub_time += json_f64(agg, "error_sub_time");

        if let Some(hist) = agg.get("miss_histogram").and_then(Value::as_object) {
            for (bucket, _) in hist {
                let count = json_i64(hist, bucket);
                *miss_histogram.entry(bucket.clone()).or_insert(0) += count;
            }
        }
        for &code_key in STATUS_BREAKDOWN_KEYS {
            let count = json_i64(agg, code_key);
            if count != 0 {
                *status_breakdown.entry(code_key.to_string()).or_insert(0) += count;
            }
        }
    }

    let measured = |key: &str| {
        !aggregates.is_empty()
            && aggregates
                .iter()
                .all(|agg| agg.get(key).is_some_and(Value::is_number))
    };
    let cache_hit_ratio = cache_state::hit_ratio(total_hits, total_miss)
        .filter(|_| measured("hits") && measured("miss"));
    let error_rate = (total_requests > 0
        && measured("requests")
        && measured("status_4xx")
        && measured("status_5xx"))
    .then(|| total_errors as f64 / total_requests as f64);
    let shield_hit_ratio =
        cache_state::hit_ratio(total_shield_hit_requests, total_shield_miss_requests)
            .filter(|_| measured("shield_hit_requests") && measured("shield_miss_requests"));

    let degraded_pops: Vec<String> = pop_counters
        .iter()
        .filter(|(_, c)| {
            c.errors > 0 && c.requests > 0 && (c.errors as f64 / c.requests as f64) > 0.05
        })
        .map(|(name, _)| name.clone())
        .collect();

    let estimated_cost = (total_requests as f64 / 10_000.0) * 0.008
        + (total_bandwidth as f64 / 1_000_000_000.0) * 0.08;
    let origin_offload = round_dp(total_origin_offload / n, 4);

    let hit_latency_ms = round_dp((sum_hit_time / n) * 1000.0, 2);
    let miss_latency_ms = round_dp((sum_miss_time / n) * 1000.0, 2);
    let pass_latency_ms = round_dp((sum_pass_time / n) * 1000.0, 2);

    let (h2_pct, h3_pct, ipv6_pct, tls12_pct, tls13_pct) = if total_requests > 0 {
        let reqs = total_requests as f64;
        (
            round_dp((total_http2 as f64 / reqs) * 100.0, 2),
            round_dp((total_http3 as f64 / reqs) * 100.0, 2),
            round_dp((total_ipv6 as f64 / reqs) * 100.0, 2),
            round_dp((total_tls_v12 as f64 / reqs) * 100.0, 2),
            round_dp((total_tls_v13 as f64 / reqs) * 100.0, 2),
        )
    } else {
        (0.0, 0.0, 0.0, 0.0, 0.0)
    };

    let compute_exec_time_ms = round_dp(sum_compute_exec_time / n, 2);
    let compute_req_time_ms = round_dp(sum_compute_req_time / n, 2);
    let compute_ram_avg = (total_compute_ram as f64 / n).round() as i64;

    let vcl_recv_time_ms = round_dp((sum_recv_sub_time / n) / 1_000_000.0, 2);
    let vcl_fetch_time_ms = round_dp((sum_fetch_sub_time / n) / 1_000_000.0, 2);
    let vcl_deliver_time_ms = round_dp((sum_deliver_sub_time / n) / 1_000_000.0, 2);
    let vcl_error_time_ms = round_dp((sum_error_sub_time / n) / 1_000_000.0, 2);

    let mut pops_vec: Vec<_> = pop_counters.iter().collect();
    pops_vec.sort_by(|a, b| b.1.requests.cmp(&a.1.requests).then_with(|| a.0.cmp(b.0)));
    let top_pops: Vec<Value> = pops_vec
        .into_iter()
        .take(15)
        .map(|(name, c)| {
            let hit_ratio = cache_state::hit_ratio(c.hits, c.miss)
                .filter(|_| !c.incomplete_cache)
                .map(|value| round_dp(value, 4));
            let pop_err_rate = (!c.missing_errors && c.requests > 0)
                .then(|| round_dp(c.errors as f64 / c.requests as f64, 4));
            json!({
                "name": name,
                "requests": c.requests,
                "errors": c.errors,
                "hits": c.hits,
                "miss": c.miss,
                "hit_ratio": hit_ratio,
                "error_rate": pop_err_rate,
            })
        })
        .collect();

    let all_pops: Map<String, Value> = pop_counters
        .iter()
        .filter(|(_, c)| c.requests > 0)
        .map(|(name, c)| (name.clone(), json!({"r": c.requests, "e": c.errors})))
        .collect();

    let aggregate_delay = rt_json
        .get("AggregateDelay")
        .and_then(Value::as_i64)
        .unwrap_or(0);

    let mut data = Map::new();
    data.insert(
        "requests_per_second".into(),
        json!(measured("requests").then(|| round_dp(total_requests as f64 / n, 2))),
    );
    data.insert(
        "error_rate".into(),
        json!(error_rate.map(|v| round_dp(v, 4))),
    );
    data.insert(
        "cache_hit_ratio".into(),
        json!(cache_hit_ratio.map(|v| round_dp(v, 4))),
    );
    data.insert(
        "bandwidth_mbps".into(),
        json!(
            (measured("resp_body_bytes") && measured("resp_header_bytes"))
                .then(|| round_dp((total_bandwidth as f64 / n) * 8.0 / 1_000_000.0, 3))
        ),
    );
    data.insert("total_requests".into(), json!(total_requests));
    data.insert("total_hits".into(), json!(total_hits));
    data.insert("total_miss".into(), json!(total_miss));
    data.insert("total_pass".into(), json!(total_pass));
    data.insert("total_errors".into(), json!(total_errors));
    data.insert("status_breakdown".into(), json!(status_breakdown));
    data.insert(
        "estimated_cost_usd".into(),
        json!(round_dp(estimated_cost, 6)),
    );
    data.insert(
        "origin_requests_per_second".into(),
        json!(round_dp(total_miss as f64 / n, 2)),
    );
    data.insert(
        "origin_bandwidth_mbps".into(),
        json!(round_dp(
            (total_bereq_bytes as f64 / n) * 8.0 / 1_000_000.0,
            3
        )),
    );
    data.insert("shield_requests".into(), json!(total_shield));
    data.insert(
        "shield_hit_ratio".into(),
        json!(shield_hit_ratio.map(|v| round_dp(v, 4))),
    );
    data.insert("pass_requests".into(), json!(total_pass));
    data.insert("synth_requests".into(), json!(total_synth));
    data.insert("waf_blocked".into(), json!(total_waf_blocked));
    data.insert("waf_logged".into(), json!(total_waf_logged));
    data.insert("waf_passed".into(), json!(total_waf_passed));
    data.insert("pop_count".into(), json!(pop_counters.len()));
    if pop_counters.values().all(|c| !c.missing_errors)
        && (!pop_counters.is_empty() || total_requests == 0)
    {
        data.insert("degraded_pops".into(), json!(degraded_pops));
    }
    data.insert("origin_offload".into(), json!(origin_offload));
    data.insert("hit_latency_ms".into(), json!(hit_latency_ms));
    data.insert("miss_latency_ms".into(), json!(miss_latency_ms));
    data.insert("pass_latency_ms".into(), json!(pass_latency_ms));
    data.insert("http2".into(), json!(total_http2));
    data.insert("http3".into(), json!(total_http3));
    data.insert("ipv6".into(), json!(total_ipv6));
    data.insert("tls_v12".into(), json!(total_tls_v12));
    data.insert("tls_v13".into(), json!(total_tls_v13));
    data.insert("h2_pct".into(), json!(h2_pct));
    data.insert("h3_pct".into(), json!(h3_pct));
    data.insert("ipv6_pct".into(), json!(ipv6_pct));
    data.insert("tls12_pct".into(), json!(tls12_pct));
    data.insert("tls13_pct".into(), json!(tls13_pct));
    data.insert(
        "ddos_action_blackhole".into(),
        json!(total_ddos_action_blackhole),
    );
    data.insert("ddos_action_tarpit".into(), json!(total_ddos_action_tarpit));
    data.insert("ddos_action_close".into(), json!(total_ddos_action_close));
    data.insert(
        "ddos_action_downgrade".into(),
        json!(total_ddos_action_downgrade),
    );
    data.insert("ddos_detect".into(), json!(total_ddos_detect));
    data.insert("ddos_mitigate".into(), json!(total_ddos_mitigate));
    data.insert("status_detail".into(), json!(status_detail));
    data.insert(
        "object_size_distribution".into(),
        json!(object_size_distribution),
    );
    data.insert("origin_fetches".into(), json!(total_origin_fetches));
    data.insert(
        "origin_revalidations".into(),
        json!(total_origin_revalidations),
    );
    data.insert(
        "origin_cache_fetches".into(),
        json!(total_origin_cache_fetches),
    );
    data.insert(
        "shield_hit_requests".into(),
        json!(total_shield_hit_requests),
    );
    data.insert(
        "shield_miss_requests".into(),
        json!(total_shield_miss_requests),
    );
    data.insert(
        "shield_revalidations".into(),
        json!(total_shield_revalidations),
    );
    data.insert(
        "shield_fetch_body_bytes".into(),
        json!(total_shield_fetch_body_bytes),
    );
    data.insert(
        "request_collapse_usable".into(),
        json!(total_request_collapse_usable),
    );
    data.insert(
        "request_collapse_unusable".into(),
        json!(total_request_collapse_unusable),
    );
    data.insert(
        "segblock_origin_fetches".into(),
        json!(total_segblock_origin),
    );
    data.insert(
        "segblock_shield_fetches".into(),
        json!(total_segblock_shield),
    );
    data.insert(
        "bot_challenge_starts".into(),
        json!(total_bot_challenge_starts),
    );
    data.insert(
        "bot_challenges_issued".into(),
        json!(total_bot_challenges_issued),
    );
    data.insert(
        "bot_challenges_succeeded".into(),
        json!(total_bot_challenges_succeeded),
    );
    data.insert(
        "bot_challenges_failed".into(),
        json!(total_bot_challenges_failed),
    );
    data.insert("bot_detected".into(), json!(total_bot_detected));
    data.insert("bot_verified".into(), json!(total_bot_verified));
    data.insert("bot_ai_crawlers".into(), json!(total_bot_ai_crawlers));
    data.insert("compute_exec_time_ms".into(), json!(compute_exec_time_ms));
    data.insert("compute_req_time_ms".into(), json!(compute_req_time_ms));
    data.insert("compute_ram_used".into(), json!(compute_ram_avg));
    data.insert(
        "compute_bereq_errors".into(),
        json!(total_compute_bereq_errors),
    );
    data.insert(
        "compute_guest_errors".into(),
        json!(total_compute_guest_errors),
    );
    data.insert(
        "compute_resource_exceeded".into(),
        json!(total_compute_resource_exceeded),
    );
    data.insert("restarts".into(), json!(total_restarts));
    data.insert("vcl_recv_count".into(), json!(total_recv_sub_count));
    data.insert("vcl_recv_time_ms".into(), json!(vcl_recv_time_ms));
    data.insert("vcl_fetch_count".into(), json!(total_fetch_sub_count));
    data.insert("vcl_fetch_time_ms".into(), json!(vcl_fetch_time_ms));
    data.insert("vcl_deliver_count".into(), json!(total_deliver_sub_count));
    data.insert("vcl_deliver_time_ms".into(), json!(vcl_deliver_time_ms));
    data.insert("vcl_error_count".into(), json!(total_error_sub_count));
    data.insert("vcl_error_time_ms".into(), json!(vcl_error_time_ms));
    data.insert("miss_histogram".into(), json!(miss_histogram));
    data.insert("top_pops".into(), json!(top_pops));
    data.insert("all_pops".into(), json!(all_pops));

    // A zero accumulator is not evidence that Fastly reported the counter.
    data.retain(|key, _| match key.as_str() {
        "requests_per_second"
        | "error_rate"
        | "cache_hit_ratio"
        | "shield_hit_ratio"
        | "bandwidth_mbps" => true,
        "total_requests" => measured("requests"),
        "total_hits" => measured("hits"),
        "total_miss" | "origin_requests_per_second" => measured("miss"),
        "total_pass" | "pass_requests" => measured("pass"),
        "total_errors" | "status_breakdown" => measured("status_4xx") && measured("status_5xx"),
        "status_detail" => STATUS_CODES
            .iter()
            .any(|code| measured(&format!("status_{code}"))),
        "object_size_distribution" => OBJ_SIZE_KEYS
            .iter()
            .any(|size| measured(&format!("object_size_{size}"))),
        "estimated_cost_usd" => {
            measured("requests") && measured("resp_body_bytes") && measured("resp_header_bytes")
        }
        "origin_bandwidth_mbps" => measured("bereq_body_bytes") && measured("bereq_header_bytes"),
        "shield_requests" => measured("shield"),
        "synth_requests" => measured("synth"),
        "pop_count" | "top_pops" | "all_pops" | "degraded_pops" => !data_points.is_empty(),
        "hit_latency_ms" => measured("hit_time"),
        "miss_latency_ms" => measured("miss_time"),
        "pass_latency_ms" => measured("pass_time"),
        "h2_pct" => total_requests > 0 && measured("requests") && measured("http2"),
        "h3_pct" => total_requests > 0 && measured("requests") && measured("http3"),
        "ipv6_pct" => total_requests > 0 && measured("requests") && measured("ipv6"),
        "tls12_pct" => total_requests > 0 && measured("requests") && measured("tls_v12"),
        "tls13_pct" => total_requests > 0 && measured("requests") && measured("tls_v13"),
        "ddos_detect" => measured("ddos_protection_requests_detect_count"),
        "ddos_mitigate" => measured("ddos_protection_requests_mitigate_count"),
        "request_collapse_usable" => measured("request_collapse_usable_count"),
        "request_collapse_unusable" => measured("request_collapse_unusable_count"),
        "bot_detected" => measured("bot_edge_requests_detected_count"),
        "bot_verified" => measured("bot_edge_requests_verified_count"),
        "bot_ai_crawlers" => measured("bot_edge_requests_ai_crawler_count"),
        "compute_exec_time_ms" => measured("compute_execution_time_ms"),
        "compute_req_time_ms" => measured("compute_request_time_ms"),
        "compute_resource_exceeded" => measured("compute_resource_limit_exceeded"),
        "vcl_recv_count" => measured("recv_sub_count"),
        "vcl_recv_time_ms" => measured("recv_sub_time"),
        "vcl_fetch_count" => measured("fetch_sub_count"),
        "vcl_fetch_time_ms" => measured("fetch_sub_time"),
        "vcl_deliver_count" => measured("deliver_sub_count"),
        "vcl_deliver_time_ms" => measured("deliver_sub_time"),
        "vcl_error_count" => measured("error_sub_count"),
        "vcl_error_time_ms" => measured("error_sub_time"),
        "miss_histogram" => {
            !aggregates.is_empty()
                && aggregates
                    .iter()
                    .all(|agg| agg.get("miss_histogram").is_some_and(Value::is_object))
        }
        source => measured(source),
    });

    json!({
        "event": "metrics_tick",
        "event_schema_version": 2,
        "timestamp": rfc3339_from_secs(now),
        "status": "ok",
        "data": data,
        "aggregate_delay": aggregate_delay,
    })
}

pub fn gap_tick_payload(now: u64) -> Value {
    transform_rt_response(
        &json!({
            "Data": [],
            "Timestamp": 0,
            "AggregateDelay": 0,
        }),
        now,
    )
}

pub fn error_tick_payload(last_good: Option<&Value>, now: u64) -> Value {
    let fallback_data = last_good
        .and_then(|tick| tick.get("data"))
        .cloned()
        .unwrap_or_else(|| {
            json!({
                "requests_per_second": null,
                "error_rate": null,
                "cache_hit_ratio": null,
                "bandwidth_mbps": null,
            })
        });
    json!({
        "event": "metrics_tick",
        "event_schema_version": 1,
        "timestamp": rfc3339_from_secs(now),
        "status": "rt_down",
        "data": fallback_data,
        "aggregate_delay": 0,
    })
}

pub fn is_error_tick_response(payload: &Value) -> bool {
    payload.get("error").is_some()
        || payload.get("ticks").is_none()
        || payload["tick"]["status"].as_str() == Some("rt_down")
}

fn cache_lookup_json(runtime: &impl Runtime, key: &str) -> Option<Value> {
    if cache_ops_remaining(runtime) <= 8 {
        return None;
    }
    let Ok(Some((body, _))) = runtime.core_cache_lookup(key) else {
        return None;
    };
    serde_json::from_slice(&body).ok()
}

fn cache_store_json(runtime: &impl Runtime, key: &str, ttl: Duration, value: &Value) {
    if cache_ops_remaining(runtime) <= 8 {
        return;
    }
    let Ok(bytes) = serde_json::to_vec(value) else {
        return;
    };
    let _ = runtime.core_cache_put(key, &[], ttl, bytes, Vec::new());
}

fn resolve_service_token(runtime: &impl Runtime, service: &Service) -> Option<String> {
    if !service.fastly_token_ref.is_empty() {
        if let Ok(Some(token)) = runtime.secret(&service.fastly_token_ref) {
            if !token.trim().is_empty() {
                return Some(token);
            }
        }
    }
    runtime
        .secret("fastly_token")
        .ok()
        .flatten()
        .filter(|token| !token.trim().is_empty())
}

fn seed_cache_key(service_id: &str) -> String {
    format!("fla:rt:seed:v1:{service_id}")
}

fn tick_cache_key(service_id: &str, cursor: u64) -> String {
    format!("fla:rt:tick:v1:{service_id}:{cursor}")
}

fn last_good_cache_key(service_id: &str) -> String {
    format!("fla:rt:lastgood:v1:{service_id}")
}

pub fn seed_response(runtime: &impl Runtime, service: &Service, now: u64) -> Value {
    let seed_key = seed_cache_key(&service.service_id);
    if let Some(cached) = cache_lookup_json(runtime, &seed_key) {
        return cached;
    }

    let lastgood_key = last_good_cache_key(&service.service_id);
    let Some(token) = resolve_service_token(runtime, service) else {
        let last_good = cache_lookup_json(runtime, &lastgood_key);
        return json!({
            "ticks": [error_tick_payload(last_good.as_ref(), now)],
            "cursor": 0,
        });
    };

    let seed_path = format!("/v1/channel/{}/ts/h/limit/15", service.service_id);
    let mut response = runtime.realtime_api(&seed_path, &token, SEED_TIMEOUT);
    if matches!(response, Ok((502..=504, _))) {
        response = runtime.realtime_api(&seed_path, &token, SEED_TIMEOUT);
    }
    if matches!(&response, Err(err) if err == "backend_response_too_large") {
        let fallback_path = format!("/v1/channel/{}/ts/h/limit/1", service.service_id);
        response = runtime.realtime_api(&fallback_path, &token, SEED_TIMEOUT);
    }
    match response {
        Ok((200, rt_json)) if rt_json.is_object() => {
            let cursor = rt_json
                .get("Timestamp")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let data_points = rt_json
                .get("Data")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let ticks: Vec<Value> = if data_points.len() > 1 {
                let base_ts = cursor.saturating_sub(data_points.len() as u64);
                data_points
                    .iter()
                    .enumerate()
                    .map(|(i, point)| {
                        transform_single_second(point, rfc3339_from_secs(base_ts + i as u64))
                    })
                    .collect()
            } else if data_points.len() == 1 {
                let tick_ts = if cursor > 0 {
                    cursor.saturating_sub(1)
                } else {
                    now
                };
                vec![transform_rt_response(&rt_json, tick_ts)]
            } else {
                vec![gap_tick_payload(now)]
            };
            if data_points.is_empty() {
                // Only preserve actual RT observations in lastgood
            } else if let Some(last) = ticks.last() {
                cache_store_json(runtime, &lastgood_key, LAST_GOOD_TTL, last);
            }
            let payload = json!({
                "ticks": ticks,
                "cursor": cursor,
            });
            cache_store_json(runtime, &seed_key, SEED_CACHE_TTL, &payload);
            payload
        }
        Err(err) if err == "rt_timeout" => json!({
            "ticks": [gap_tick_payload(now)],
            "cursor": 0,
        }),
        _ => {
            let last_good = cache_lookup_json(runtime, &lastgood_key);
            json!({
                "ticks": [error_tick_payload(last_good.as_ref(), now)],
                "cursor": 0,
            })
        }
    }
}

pub fn tick_response(runtime: &impl Runtime, service: &Service, cursor: u64, now: u64) -> Value {
    let tick_key = tick_cache_key(&service.service_id, cursor);
    if let Some(cached) = cache_lookup_json(runtime, &tick_key) {
        return cached;
    }

    let lastgood_key = last_good_cache_key(&service.service_id);
    let Some(token) = resolve_service_token(runtime, service) else {
        let last_good = cache_lookup_json(runtime, &lastgood_key);
        return json!({
            "tick": error_tick_payload(last_good.as_ref(), now),
            "cursor": cursor,
        });
    };

    let path = if cursor == 0 {
        format!("/v1/channel/{}/ts/h/limit/1", service.service_id)
    } else {
        format!("/v1/channel/{}/ts/{cursor}", service.service_id)
    };

    let mut response = runtime.realtime_api(&path, &token, TICK_TIMEOUT);
    if matches!(response, Ok((502..=504, _))) {
        response = runtime.realtime_api(&path, &token, TICK_TIMEOUT);
    }
    match response {
        Ok((200, rt_json)) if rt_json.is_object() => {
            let next_cursor = rt_json
                .get("Timestamp")
                .and_then(Value::as_u64)
                .unwrap_or(cursor);
            let data_points = rt_json
                .get("Data")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let ticks: Vec<Value> = if data_points.is_empty() {
                vec![gap_tick_payload(now)]
            } else if data_points.len() == 1 {
                let tick_ts = if next_cursor > 0 {
                    next_cursor.saturating_sub(1)
                } else {
                    now
                };
                let transformed = transform_rt_response(&rt_json, tick_ts);
                cache_store_json(runtime, &lastgood_key, LAST_GOOD_TTL, &transformed);
                vec![transformed]
            } else {
                let base_ts = next_cursor.saturating_sub(data_points.len() as u64);
                let out: Vec<Value> = data_points
                    .iter()
                    .enumerate()
                    .map(|(i, point)| {
                        transform_single_second(point, rfc3339_from_secs(base_ts + i as u64))
                    })
                    .collect();
                if let Some(last) = out.last() {
                    cache_store_json(runtime, &lastgood_key, LAST_GOOD_TTL, last);
                }
                out
            };
            let tick = ticks
                .last()
                .cloned()
                .unwrap_or_else(|| gap_tick_payload(now));
            let payload = json!({
                "tick": tick,
                "ticks": ticks,
                "cursor": next_cursor,
            });
            // Never pin clients on an empty poll with an unchanged cursor.
            if !data_points.is_empty() || next_cursor > cursor {
                cache_store_json(runtime, &tick_key, TICK_CACHE_TTL, &payload);
            }
            payload
        }
        Err(err) if err == "rt_timeout" => json!({
            "tick": gap_tick_payload(now),
            "cursor": cursor,
        }),
        _ => {
            let last_good = cache_lookup_json(runtime, &lastgood_key);
            json!({
                "tick": error_tick_payload(last_good.as_ref(), now),
                "cursor": cursor,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        setup::SetupStores,
        shell::{CoreCacheEntry, CoreCacheError},
    };
    use std::{cell::RefCell, collections::VecDeque};

    #[derive(Default)]
    struct MockRtRuntime {
        secrets: BTreeMap<String, String>,
        responses: RefCell<VecDeque<Result<(u16, Value), String>>>,
        calls: RefCell<Vec<(String, String)>>,
        cache: RefCell<BTreeMap<String, CoreCacheEntry>>,
    }

    impl SetupStores for MockRtRuntime {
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

    impl Runtime for MockRtRuntime {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, name: &str) -> Result<Option<String>, String> {
            Ok(self.secrets.get(name).cloned())
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            1_700_000_200
        }
        fn checks(&self, _: bool) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn versions(&self) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn compute_service_id(&self) -> Option<String> {
            Some("fla-app".into())
        }
        fn compute_service_version(&self) -> Option<String> {
            Some("1".into())
        }
        fn realtime_api(
            &self,
            path: &str,
            token: &str,
            _timeout: Duration,
        ) -> Result<(u16, Value), String> {
            self.calls
                .borrow_mut()
                .push((path.to_owned(), token.to_owned()));
            self.responses
                .borrow_mut()
                .pop_front()
                .unwrap_or_else(|| Err("rt_unavailable".into()))
        }
        fn core_cache_lookup(&self, key: &str) -> Result<Option<CoreCacheEntry>, CoreCacheError> {
            Ok(self.cache.borrow().get(key).cloned())
        }
        fn core_cache_replace(
            &self,
            key: &str,
            _surrogate_keys: &[&str],
            _ttl: Duration,
            update: &dyn Fn(Option<CoreCacheEntry>) -> CoreCacheEntry,
        ) -> Result<(), CoreCacheError> {
            let prev = self.cache.borrow().get(key).cloned();
            let next = update(prev);
            self.cache.borrow_mut().insert(key.to_owned(), next);
            Ok(())
        }
    }

    fn fixture_service() -> Service {
        serde_json::from_value(json!({
            "service_id": "svc-1",
            "name": "Fixture",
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
            "fos_prefix": "",
            "fos_region": "us-east",
            "fos_endpoint": "https://s3.example.com",
            "log_fields": [],
            "field_limits": {},
            "fastly_token_ref": "svc_token_1",
            "fos_access_key_ref": "ak",
            "fos_secret_key_ref": "sk",
            "owner": "fla-app",
            "bucket_adopted": true,
            "bucket_checked": true,
            "last_activated_version": 1,
            "last_reconcile": null,
            "pending_job_id": null
        }))
        .unwrap()
    }

    #[test]
    fn undefined_ratios_are_not_zero_or_perfect_hits() {
        let tick = transform_rt_response(
            &json!({"Data": [{
                "aggregated": {"requests": 2, "hits": 2, "shield_hit_requests": 0, "shield_miss_requests": 0},
                "datacenter": {"SJC": {"requests": 2, "hits": 0, "miss": 0}}
            }]}),
            0,
        );
        assert!(tick["data"]["cache_hit_ratio"].is_null());
        assert!(tick["data"]["shield_hit_ratio"].is_null());
        assert!(tick["data"]["top_pops"][0]["hit_ratio"].is_null());
        assert!(tick["data"]["error_rate"].is_null());
        assert!(tick["data"]["degraded_pops"].is_null());
        assert!(tick["data"]["status_breakdown"].is_null());
        assert!(tick["data"]["waf_blocked"].is_null());
        let misses = transform_rt_response(
            &json!({"Data": [{"aggregated": {"requests": 1, "hits": 0, "miss": 1}}]}),
            0,
        );
        assert_eq!(misses["data"]["cache_hit_ratio"], 0.0);
        assert!(gap_tick_payload(0)["data"]["cache_hit_ratio"].is_null());
        assert!(error_tick_payload(None, 0)["data"]["cache_hit_ratio"].is_null());
    }

    #[test]
    fn transform_rt_response_aggregates_metrics_and_pops() {
        let rt_json = json!({
            "Timestamp": 1_700_000_120,
            "AggregateDelay": 2,
            "Data": [{
                "aggregated": {
                    "requests": 100,
                    "hits": 80,
                    "miss": 15,
                    "pass": 5,
                    "synth": 2,
                    "errors": 4,
                    "status_2xx": 90,
                    "status_4xx": 6,
                    "status_5xx": 4,
                    "resp_body_bytes": 1_000_000,
                    "resp_header_bytes": 250_000,
                    "shield": 10,
                    "waf_blocked": 3,
                    "waf_logged": 2,
                    "waf_passed": 50,
                    "http2": 70,
                    "http3": 20,
                    "ipv6": 30,
                    "tls_v12": 10,
                    "tls_v13": 90,
                    "ddos_action_close": 1,
                    "ddos_action_blackhole": 2,
                    "ddos_action_tarpit": 0,
                    "bot_challenge_starts": 5,
                    "recv_sub_time": 3_345_405,
                    "fetch_sub_time": 45_000_000,
                    "deliver_sub_time": 1_250_000,
                    "error_sub_time": 500_000,
                    "miss_histogram": {"0": 12, "100": 3},
                    "origin_offload": 0.75
                },
                "datacenter": {
                    "SJC": {"requests": 60, "errors": 1, "hits": 50, "miss": 8},
                    "IAD": {"requests": 40, "errors": 3, "hits": 30, "miss": 7}
                }
            }]
        });

        let payload = transform_rt_response(&rt_json, 1_700_000_120);
        assert_eq!(payload["event"], "metrics_tick");
        assert_eq!(payload["status"], "ok");
        assert_eq!(payload["aggregate_delay"], 2);
        let data = &payload["data"];
        assert_eq!(data["requests_per_second"], 100.0);
        assert_eq!(data["error_rate"], 0.1);
        assert_eq!(data["cache_hit_ratio"], 0.8421);
        assert_eq!(data["bandwidth_mbps"], 10.0);
        assert_eq!(data["estimated_cost_usd"], 0.00018);
        assert_eq!(data["waf_blocked"], 3);
        assert_eq!(data["bot_challenge_starts"], 5);
        assert_eq!(data["vcl_recv_time_ms"], 3.35);
        assert_eq!(data["vcl_fetch_time_ms"], 45.0);
        assert_eq!(data["vcl_deliver_time_ms"], 1.25);
        assert_eq!(data["vcl_error_time_ms"], 0.5);
        assert_eq!(data["ddos_action_blackhole"], 2);
        assert_eq!(data["ddos_action_close"], 1);
        assert_eq!(data["top_pops"][0]["name"], "SJC");
        assert_eq!(data["top_pops"][0]["hit_ratio"], 0.8621);
        assert_eq!(data["top_pops"][1]["hit_ratio"], 0.8108);
        assert_eq!(data["miss_histogram"]["0"], 12);
    }

    #[test]
    fn seed_response_backfills_history_and_uses_core_cache() {
        let rt = MockRtRuntime::default();
        let service = fixture_service();
        rt.responses.borrow_mut().push_back(Ok((
            200,
            json!({
                "Timestamp": 1_700_000_100,
                "Data": [
                    {"aggregated": {"requests": 10, "hits": 5, "miss": 5}},
                    {"aggregated": {"requests": 20, "hits": 15, "miss": 5}}
                ]
            }),
        )));

        let mut rt_with_secret = rt;
        rt_with_secret
            .secrets
            .insert("svc_token_1".into(), "secret-rt-token-xyz".into());

        let first = seed_response(&rt_with_secret, &service, 1_700_000_100);
        assert_eq!(first["cursor"], 1_700_000_100);
        let ticks = first["ticks"].as_array().unwrap();
        assert_eq!(ticks.len(), 2);
        assert_eq!(ticks[0]["data"]["requests_per_second"], 10.0);
        assert_eq!(ticks[1]["data"]["requests_per_second"], 20.0);
        assert_ne!(ticks[0]["timestamp"], ticks[1]["timestamp"]);
        assert!(!first.to_string().contains("secret-rt-token-xyz"));

        let second = seed_response(&rt_with_secret, &service, 1_700_000_101);
        assert_eq!(second, first);
        assert_eq!(rt_with_secret.calls.borrow().len(), 1);
        assert_eq!(
            rt_with_secret.calls.borrow()[0].0,
            "/v1/channel/svc-1/ts/h/limit/15"
        );
    }

    #[test]
    fn seed_response_falls_back_to_limit_1_retries_503_and_treats_timeout_as_gap() {
        let mut rt = MockRtRuntime::default();
        rt.secrets.insert("svc_token_1".into(), "tok".into());
        let service = fixture_service();

        rt.responses
            .borrow_mut()
            .push_back(Err("backend_response_too_large".into()));
        rt.responses.borrow_mut().push_back(Ok((
            200,
            json!({
                "Timestamp": 1_700_000_500,
                "Data": [{"aggregated": {"requests": 9, "hits": 9, "miss": 0}}]
            }),
        )));
        let fallback = seed_response(&rt, &service, 1_700_000_500);
        assert_eq!(fallback["cursor"], 1_700_000_500);
        assert_eq!(fallback["ticks"][0]["status"], "ok");
        assert_eq!(rt.calls.borrow()[0].0, "/v1/channel/svc-1/ts/h/limit/15");
        assert_eq!(rt.calls.borrow()[1].0, "/v1/channel/svc-1/ts/h/limit/1");

        let mut rt2 = MockRtRuntime::default();
        rt2.secrets.insert("svc_token_1".into(), "tok".into());
        rt2.responses.borrow_mut().push_back(Ok((503, Value::Null)));
        rt2.responses.borrow_mut().push_back(Ok((
            200,
            json!({
                "Timestamp": 1_700_000_510,
                "Data": [{"aggregated": {"requests": 4, "hits": 4, "miss": 0}}]
            }),
        )));
        let retried = seed_response(&rt2, &service, 1_700_000_510);
        assert_eq!(retried["cursor"], 1_700_000_510);
        assert_eq!(rt2.calls.borrow().len(), 2);

        let mut rt3 = MockRtRuntime::default();
        rt3.secrets.insert("svc_token_1".into(), "tok".into());
        rt3.responses
            .borrow_mut()
            .push_back(Err("rt_timeout".into()));
        let timed_out = seed_response(&rt3, &service, 1_700_000_520);
        assert_eq!(timed_out["cursor"], 0);
        assert_eq!(timed_out["ticks"][0]["status"], "ok");
        assert!(timed_out["ticks"][0]["data"]["requests_per_second"].is_null());
    }

    #[test]
    fn tick_response_handles_cursor_timeout_and_rt_down_with_lastgood() {
        let mut rt = MockRtRuntime::default();
        rt.secrets
            .insert("fastly_token".into(), "secret-fallback-token".into());
        let service = fixture_service();

        rt.responses.borrow_mut().push_back(Ok((
            200,
            json!({
                "Timestamp": 1_700_000_105,
                "Data": [{"aggregated": {"requests": 42, "hits": 40, "miss": 2}}]
            }),
        )));
        rt.responses
            .borrow_mut()
            .push_back(Err("rt_timeout".into()));
        rt.responses.borrow_mut().push_back(Ok((500, Value::Null)));

        let ok_tick = tick_response(&rt, &service, 0, 1_700_000_105);
        assert_eq!(ok_tick["cursor"], 1_700_000_105);
        assert_eq!(ok_tick["tick"]["status"], "ok");
        assert_eq!(ok_tick["tick"]["data"]["requests_per_second"], 42.0);
        assert_eq!(rt.calls.borrow()[0].0, "/v1/channel/svc-1/ts/h/limit/1");

        let gap_tick = tick_response(&rt, &service, 1_700_000_105, 1_700_000_106);
        assert_eq!(gap_tick["cursor"], 1_700_000_105);
        assert_eq!(gap_tick["tick"]["status"], "ok");
        assert!(gap_tick["tick"]["data"]["requests_per_second"].is_null());
        assert_eq!(rt.calls.borrow()[1].0, "/v1/channel/svc-1/ts/1700000105");

        let err_tick = tick_response(&rt, &service, 1_700_000_106, 1_700_000_107);
        assert_eq!(err_tick["cursor"], 1_700_000_106);
        assert_eq!(err_tick["tick"]["status"], "rt_down");
        assert_eq!(err_tick["tick"]["data"]["requests_per_second"], 42.0);
        assert!(!err_tick.to_string().contains("secret-fallback-token"));
    }

    #[test]
    fn transform_computes_shield_hit_ratio_from_shield_hits_and_misses() {
        let rt_json = json!({
            "Timestamp": 1_700_000_200,
            "Data": [{
                "aggregated": {
                    "requests": 100,
                    "hits": 80,
                    "miss": 20,
                    "shield": 50,
                    "shield_hit_requests": 40,
                    "shield_miss_requests": 10,
                }
            }]
        });
        let payload = transform_rt_response(&rt_json, 1_700_000_200);
        assert_eq!(payload["data"]["shield_hit_ratio"], 0.8);
    }

    #[test]
    fn tick_response_emits_per_second_ticks_without_summing_multi_second_responses() {
        let mut rt = MockRtRuntime::default();
        rt.secrets.insert("svc_token_1".into(), "tok".into());
        let service = fixture_service();
        rt.responses.borrow_mut().push_back(Ok((
            200,
            json!({
                "Timestamp": 1_700_000_302,
                "AggregateDelay": 3,
                "Data": [
                    {"aggregated": {"requests": 10, "hits": 8, "miss": 2}},
                    {"aggregated": {"requests": 20, "hits": 15, "miss": 5}}
                ]
            }),
        )));

        let out = tick_response(&rt, &service, 1_700_000_300, 1_700_000_302);
        let ticks = out["ticks"].as_array().expect("ticks array");
        assert_eq!(ticks.len(), 2);
        assert_eq!(ticks[0]["data"]["total_requests"], 10);
        assert_eq!(ticks[1]["data"]["total_requests"], 20);
        assert_eq!(out["tick"]["data"]["total_requests"], 20);
        assert_eq!(out["cursor"], 1_700_000_302);
    }

    #[test]
    fn tick_response_does_not_cache_timeouts_or_empty_polls_and_retries_transient_503() {
        let mut rt = MockRtRuntime::default();
        rt.secrets.insert("svc_token_1".into(), "tok".into());
        let service = fixture_service();

        rt.responses
            .borrow_mut()
            .push_back(Err("rt_timeout".into()));
        rt.responses
            .borrow_mut()
            .push_back(Ok((200, json!({"Timestamp": 1_700_000_400, "Data": []}))));
        rt.responses.borrow_mut().push_back(Ok((503, Value::Null)));
        rt.responses.borrow_mut().push_back(Ok((
            200,
            json!({
                "Timestamp": 1_700_000_401,
                "Data": [{"aggregated": {"requests": 7, "hits": 7, "miss": 0}}]
            }),
        )));

        let timed_out = tick_response(&rt, &service, 1_700_000_400, 1_700_000_400);
        assert_eq!(timed_out["cursor"], 1_700_000_400);
        assert!(timed_out["tick"]["data"]["requests_per_second"].is_null());

        let empty = tick_response(&rt, &service, 1_700_000_400, 1_700_000_401);
        assert_eq!(empty["cursor"], 1_700_000_400);
        assert!(empty["tick"]["data"]["requests_per_second"].is_null());

        let recovered = tick_response(&rt, &service, 1_700_000_400, 1_700_000_402);
        assert_eq!(recovered["cursor"], 1_700_000_401);
        assert_eq!(recovered["tick"]["status"], "ok");
        assert_eq!(recovered["tick"]["data"]["requests_per_second"], 7.0);
        assert_eq!(rt.calls.borrow().len(), 4);
    }

    #[test]
    fn seed_response_caches_for_15s_ttl() {
        struct TtlRt {
            inner: MockRtRuntime,
            ttls: RefCell<BTreeMap<String, Duration>>,
        }
        impl SetupStores for TtlRt {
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
        impl Runtime for TtlRt {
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
            fn realtime_api(
                &self,
                path: &str,
                token: &str,
                timeout: Duration,
            ) -> Result<(u16, Value), String> {
                self.inner.realtime_api(path, token, timeout)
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
                self.ttls.borrow_mut().insert(key.to_owned(), ttl);
                self.inner
                    .core_cache_replace(key, surrogate_keys, ttl, update)
            }
        }

        let mut inner = MockRtRuntime::default();
        inner.secrets.insert("svc_token_1".into(), "tok".into());
        inner.responses.borrow_mut().push_back(Ok((
            200,
            json!({
                "Timestamp": 1_700_000_600,
                "Data": [{"aggregated": {"requests": 12, "hits": 10, "miss": 2}}]
            }),
        )));
        let rt = TtlRt {
            inner,
            ttls: RefCell::new(BTreeMap::new()),
        };
        let service = fixture_service();
        let first = seed_response(&rt, &service, 1_700_000_600);
        assert_eq!(first["cursor"], 1_700_000_600);
        assert_eq!(
            rt.ttls.borrow().get(&seed_cache_key(&service.service_id)),
            Some(&Duration::from_secs(15))
        );
        let second = seed_response(&rt, &service, 1_700_000_610);
        assert_eq!(second, first);
        assert_eq!(rt.inner.calls.borrow().len(), 1);
    }
}
