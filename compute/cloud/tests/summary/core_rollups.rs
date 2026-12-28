use super::support::*;
use fastly_log_analytics::ingest::{
    bundle as summary_bundle, convert,
    summary::{self, Hll},
};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};

#[test]
fn csv_summary_requires_a_string_backing_column() {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
    use std::sync::Arc;

    let make_batch = |source: ArrayRef| {
        RecordBatch::try_from_iter(vec![
            (
                "timestamp",
                Arc::new(TimestampMillisecondArray::from(vec![BASE * 1000])) as ArrayRef,
            ),
            ("waf_sig", source),
        ])
        .unwrap()
    };
    let string = make_batch(Arc::new(StringArray::from(vec!["first, second"])));
    let numeric = make_batch(Arc::new(Int64Array::from(vec![200])));
    let string_out = read(&summary::write_summary(&[&string], BASE).unwrap());
    let numeric_out = read(&summary::write_summary(&[&numeric], BASE).unwrap());
    let values = |output: &[Map<String, Value>]| {
        bundle(output, "all_fields")
            .iter()
            .filter(|row| row["field"] == "waf_sig_ind")
            .map(|row| row["value"].as_str().unwrap().to_owned())
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(
        values(&string_out),
        BTreeSet::from(["first".to_owned(), "second".to_owned()])
    );
    assert!(values(&numeric_out).is_empty());
}

#[test]
fn waterfall_keeps_download_when_origin_first_byte_is_zero() {
    let rows = vec![json!({
        "timestamp": iso(BASE * 1000),
        "cache": "MISS",
        "ttfb": 0.075,
        "elapsed": 100_000,
        "ottfb": 0,
        "ottlb": 60_000
    })];
    let batch = batch(&rows);
    let output = read(&summary::write_summary(&[&batch], BASE).unwrap());
    let overview = bundle(&output, "overview");
    assert_eq!(overview.len(), 1);
    assert_eq!(mf(overview[0], "origin_wait_sum"), Some(0.0));
    assert_eq!(mf(overview[0], "origin_download_sum"), Some(60.0));
    assert_eq!(mf_exact(overview[0], "waterfall_first_byte_count"), Some(1));
    assert_eq!(mf_exact(overview[0], "waterfall_last_byte_count"), Some(1));
}

#[test]
fn waterfall_validity_counts_survive_hour_and_day_bundles() {
    let rows = vec![
        json!({"timestamp": iso(BASE * 1000), "cache": "HIT", "ttfb": 0.075, "elapsed": 100_000}),
        json!({"timestamp": iso(BASE * 1000 + 1), "cache": "MISS", "ttfb": 0.075, "elapsed": 100_000}),
        json!({"timestamp": iso(BASE * 1000 + 2), "cache": "MISS", "ttfb": 0.075, "elapsed": 100_000,
            "ottfb": 0, "ottlb": 60_000}),
        json!({"timestamp": iso(BASE * 1000 + 3), "cache": "MISS", "ttfb": 0.075, "elapsed": 100_000,
            "ottfb": 10_000}),
    ];
    let batch = batch(&rows);
    let window = summary::write_summary(&[&batch], BASE).unwrap();
    let hour = summary_bundle::merge(&[&window], BASE, summary_bundle::Unit::Hour).unwrap();
    let day = summary_bundle::merge(&[&hour], BASE, summary_bundle::Unit::Day).unwrap();
    for data in [&window, &hour, &day] {
        let output = read(data);
        let overview = bundle(&output, "overview");
        assert_eq!(mf_exact(overview[0], "waterfall_count"), Some(4));
        assert_eq!(mf_exact(overview[0], "waterfall_first_byte_count"), Some(3));
        assert_eq!(mf_exact(overview[0], "waterfall_last_byte_count"), Some(2));
        assert_eq!(mf(overview[0], "origin_download_sum"), Some(60.0));
    }
}

#[test]
fn compound_cache_states_count_by_what_actually_happened() {
    let row = |at: i64, cache: &str| {
        json!({"timestamp": iso(BASE * 1000 + at), "cache": cache, "ttfb": 0.010,
            "elapsed": 20_000, "resp_bytes": 100})
    };
    let rows = vec![
        row(0, "HIT-SYNTH"),
        row(1, "HIT-STALE-CLUSTER"),
        row(2, "MISS-WAIT-CLUSTER"),
        row(3, "HIT-REFRESH"),
        row(4, "ERROR-LOSTHDR"),
        row(5, "PASS-WAIT"),
        row(6, "hit-wait-cluster"),
    ];
    let output = read(&summary::write_summary(&[&batch(&rows)], BASE).unwrap());
    let overview = bundle(&output, "overview");
    let ov = overview[0];
    assert_eq!(mf_exact(ov, "hit_requests"), Some(3));
    assert_eq!(mf_exact(ov, "miss_requests"), Some(1));
    assert_eq!(mf_exact(ov, "pass_requests"), Some(1));
    assert_eq!(mf_exact(ov, "synth_requests"), Some(1));
    assert_eq!(mf_exact(ov, "origin_requests"), Some(3));
    assert_eq!(mf_exact(ov, "bandwidth_saved_bytes"), Some(300));
    assert_eq!(mf_exact(ov, "hit_elapsed_count"), Some(3));
    assert_eq!(mf_exact(ov, "miss_elapsed_count"), Some(1));
    assert_eq!(mf_exact(ov, "waterfall_count"), Some(7));
    assert_eq!(mf_exact(ov, "waterfall_first_byte_count"), Some(3));
    assert_eq!(mf_exact(ov, "waterfall_last_byte_count"), Some(3));
    assert_eq!(mf(ov, "origin_wait_sum"), Some(0.0));
    assert_eq!(mf(ov, "origin_download_sum"), Some(0.0));
    let hits: i64 = bundle(&output, "time_series")
        .iter()
        .map(|r| mf_exact(r, "hits").unwrap())
        .sum();
    assert_eq!(hits, 3);
    let misses: i64 = bundle(&output, "time_series")
        .iter()
        .map(|r| mf_exact(r, "miss_requests").unwrap())
        .sum();
    assert_eq!(misses, 1);
    let classes: BTreeMap<String, i64> = bundle(&output, "value")
        .iter()
        .filter(|r| r["field"] == "cache")
        .map(|r| {
            (
                r["value"].as_str().unwrap().to_owned(),
                mf_exact(r, "requests").unwrap(),
            )
        })
        .collect();
    assert_eq!(
        classes,
        BTreeMap::from([
            ("ERROR".to_owned(), 1),
            ("HIT".to_owned(), 3),
            ("MISS".to_owned(), 1),
            ("PASS".to_owned(), 1),
            ("SYNTH".to_owned(), 1),
        ])
    );
}

#[test]
fn waterfall_origin_times_follow_the_classified_origin() {
    let rows = vec![
        json!({"timestamp": iso(BASE * 1000), "cache": "HIT-REFRESH", "ttfb": 0.075,
            "elapsed": 100_000}),
        json!({"timestamp": iso(BASE * 1000 + 1), "cache": "HIT-REFRESH", "ttfb": 0.075,
            "elapsed": 100_000, "ottfb": 20_000, "ottlb": 50_000}),
        json!({"timestamp": iso(BASE * 1000 + 2), "cache": "HIT-SYNTH", "ttfb": 0.075,
            "elapsed": 100_000}),
        json!({"timestamp": iso(BASE * 1000 + 3), "cache": "HIT", "ttfb": 0.075,
            "elapsed": 100_000, "ottfb": -1, "ottlb": 30_000}),
        json!({"timestamp": iso(BASE * 1000 + 4), "cache": "MISS", "ttfb": 0.075,
            "elapsed": 100_000, "ottfb": -1, "ottlb": 30_000}),
        json!({"timestamp": iso(BASE * 1000 + 5), "cache": "MISS", "ttfb": 0.075,
            "elapsed": 100_000, "ottfb": 10_000, "ottlb": -1}),
        json!({"timestamp": iso(BASE * 1000 + 6), "cache": "ERROR", "ttfb": 0.075,
            "elapsed": 100_000}),
        json!({"timestamp": iso(BASE * 1000 + 7), "cache": "HIT", "elapsed": 100_000}),
    ];
    let output = read(&summary::write_summary(&[&batch(&rows)], BASE).unwrap());
    let ov = bundle(&output, "overview")[0];
    assert_eq!(mf_exact(ov, "waterfall_count"), Some(7));
    assert_eq!(mf_exact(ov, "waterfall_first_byte_count"), Some(4));
    assert_eq!(mf_exact(ov, "waterfall_last_byte_count"), Some(3));
    assert_eq!(mf(ov, "origin_wait_sum"), Some(30.0));
    assert_eq!(mf(ov, "origin_download_sum"), Some(60.0));
}

/// The bundles with rows that count cache outcomes or depend on the classified origin; every
/// row in them carries `cache_state_v2_requests` equal to its own `requests`.
const MARKED: [&str; 11] = [
    "overview",
    "time_series",
    "dims",
    "filtered_rollups",
    "origin",
    "series1",
    "series5",
    "urls",
    "asset_urls",
    "ins_url",
    "value",
];

fn marked_rows<'a>(output: &'a [Map<String, Value>], name: &str) -> Vec<&'a Map<String, Value>> {
    bundle(output, name)
}

#[test]
fn cache_state_marker_equals_each_rows_requests() {
    let assets = custom_batch(
        &[
            json!({"timestamp": iso(BASE * 1000), "url": "/app.js", "asset_type": "JavaScript",
            "content_encoding": "identity", "cache": "HIT-SYNTH", "resp_bytes": 100,
            "status": 200, "ttl": 0}),
        ],
        &[
            ("asset_type", convert::Kind::Utf8),
            ("content_encoding", convert::Kind::Utf8),
            ("ttl", convert::Kind::Float64),
        ],
    );
    let outputs = [
        read(&summary::write_summary(&[&batch(&fixture())], BASE).unwrap()),
        read(&summary::write_summary(&[&batch(&fixture_v3(0, 700))], BASE).unwrap()),
        read(&summary::write_summary(&[&assets], BASE).unwrap()),
    ];
    for name in MARKED {
        let rows: Vec<_> = outputs.iter().flat_map(|o| marked_rows(o, name)).collect();
        assert!(!rows.is_empty(), "{name}");
        for row in rows {
            let req = mf_exact(row, "requests").expect("requests");
            assert_eq!(
                mf_exact(row, "cache_state_v2_requests"),
                Some(req),
                "{name} {:?} {:?}",
                row.get("field"),
                row.get("value")
            );
        }
    }
}

#[test]
fn filtered_rollups_count_error_outcomes_through_bundling() {
    let caches = [
        "ERROR",
        "ERROR-LOSTHDR",
        "BG-ERROR-PASS",
        "error-wait",
        "MISS",
        "PASS",
        "HIT",
        "HIT-SYNTH",
        "SYNTH",
    ];
    let window = |offset: i64| {
        let rows: Vec<Value> = caches
            .iter()
            .enumerate()
            .map(|(k, cache)| {
                json!({"timestamp": iso(BASE * 1000 + offset + k as i64), "method": "GET",
                    "status": 200, "cache": cache})
            })
            .collect();
        summary::write_summary(&[&batch(&rows)], BASE).unwrap()
    };
    let (first, second) = (window(0), window(100));
    let hour = summary_bundle::merge(&[&first, &second], BASE, summary_bundle::Unit::Hour).unwrap();
    let day = summary_bundle::merge(&[&hour], BASE, summary_bundle::Unit::Day).unwrap();
    for (data, n) in [(&first, 1), (&hour, 2), (&day, 2)] {
        let output = read(data);
        let row = bundle(&output, "filtered_rollups")
            .into_iter()
            .find(|r| r["field"] == "method" && r["value"] == "GET")
            .expect("GET row");
        assert_eq!(mf_exact(row, "requests"), Some(9 * n));
        assert_eq!(mf_exact(row, "error_requests"), Some(4 * n));
        assert_eq!(mf_exact(row, "miss_requests"), Some(n));
        assert_eq!(mf_exact(row, "pass_requests"), Some(n));
        assert_eq!(mf_exact(row, "hit_requests"), Some(n));
        assert_eq!(mf_exact(row, "cache_state_v2_requests"), Some(9 * n));
        let ov = bundle(&output, "overview")[0];
        assert_eq!(
            mf_exact(ov, "origin_requests"),
            Some(
                mf_exact(row, "miss_requests").unwrap()
                    + mf_exact(row, "pass_requests").unwrap()
                    + mf_exact(row, "error_requests").unwrap()
            )
        );
    }
}

#[test]
fn cache_state_marker_falls_short_of_requests_when_a_legacy_source_is_merged() {
    let legacy =
        include_bytes!("../fixtures/summaries/legacy-summary-before-cache-state-v2.parquet");
    let window = |offset: i64| {
        let rows: Vec<Value> = fixture_v3(offset, 50);
        summary::write_summary(&[&batch(&rows)], BASE).unwrap()
    };
    let (first, second) = (window(0), window(1));
    let marker_vs_total = |data: &[u8], name: &str| -> Vec<(Option<i64>, i64)> {
        let output = read(data);
        marked_rows(&output, name)
            .into_iter()
            .map(|r| {
                (
                    mf_exact(r, "cache_state_v2_requests"),
                    mf_exact(r, "requests").unwrap(),
                )
            })
            .collect()
    };
    let fresh =
        summary_bundle::merge(&[&first, &second], BASE, summary_bundle::Unit::Hour).unwrap();
    for name in ["overview", "time_series", "dims", "origin", "value"] {
        let rows = marker_vs_total(&fresh, name);
        assert!(!rows.is_empty(), "{name}");
        assert!(rows.iter().all(|(m, t)| *m == Some(*t)), "{name} {rows:?}");
    }
    let mixed = summary_bundle::merge(
        &[legacy.as_slice(), &first],
        BASE,
        summary_bundle::Unit::Hour,
    )
    .unwrap();
    let day = summary_bundle::merge(&[&mixed], BASE, summary_bundle::Unit::Day).unwrap();
    for data in [&mixed, &day] {
        let overview = marker_vs_total(data, "overview");
        assert_eq!(overview.len(), 1);
        let (marker, total) = overview[0];
        assert!(marker.unwrap() < total, "{marker:?} {total}");
        let series = marker_vs_total(data, "time_series");
        assert!(series.iter().any(|(m, t)| m.is_none_or(|m| m < *t)));
        assert!(series.iter().all(|(m, t)| m.is_none_or(|m| m <= *t)));
    }
}

#[test]
fn legacy_waterfall_counts_remain_incomplete_through_bundling() {
    let legacy =
        include_bytes!("../fixtures/summaries/legacy-summary-before-cache-state-v2.parquet");
    let row = json!({
        "timestamp": iso(BASE * 1000), "cache": "MISS", "ttfb": 0.075,
        "elapsed": 100_000, "ottfb": 0, "ottlb": 60_000
    });
    let batch = batch(&[row]);
    let corrected = summary::write_summary(&[&batch], BASE).unwrap();
    let hour = summary_bundle::merge(
        &[legacy.as_slice(), &corrected],
        BASE,
        summary_bundle::Unit::Hour,
    )
    .unwrap();
    let day = summary_bundle::merge(&[&hour], BASE, summary_bundle::Unit::Day).unwrap();
    for data in [&hour, &day] {
        let output = read(data);
        let overview = bundle(&output, "overview");
        let total = mf_exact(overview[0], "waterfall_count").unwrap();
        assert!(total > 1);
        assert_eq!(mf_exact(overview[0], "waterfall_first_byte_count"), Some(1));
        assert_eq!(mf_exact(overview[0], "waterfall_last_byte_count"), Some(1));
    }
}

#[test]
fn asset_urls_rows_match_the_raw_tables() {
    let rows = vec![
        json!({"timestamp": iso(BASE * 1000), "url": "/app.js", "asset_type": "JavaScript",
            "content_encoding": "identity", "cache": "MISS", "resp_bytes": 100,
            "status": 200, "ttl": 0}),
        json!({"timestamp": iso(BASE * 1000 + 1), "path": "/app.js", "asset_type": "JavaScript",
            "content_encoding": "GZIP", "cache": "MISS", "resp_bytes": 200,
            "status": 500, "ttl": 7200}),
        json!({"timestamp": iso(BASE * 1000 + 2), "url": "/index.html", "asset_type": "HTML",
            "content_encoding": Value::Null, "cache": "HIT", "resp_bytes": 300,
            "status": 200, "ttl": 0}),
        json!({"timestamp": iso(BASE * 1000 + 3), "url": "/style.css", "asset_type": "CSS",
            "content_encoding": "", "cache": "MISS-CLUSTER", "resp_bytes": 400,
            "status": 404, "ttl": 1800}),
        json!({"timestamp": iso(BASE * 1000 + 4), "url": "/data.json", "asset_type": "JSON",
            "content_encoding": "IDENTITY", "cache": Value::Null, "resp_bytes": 500,
            "status": 200, "ttl": 0}),
    ];
    let b = custom_batch(
        &rows,
        &[
            ("asset_type", convert::Kind::Utf8),
            ("content_encoding", convert::Kind::Utf8),
            ("ttl", convert::Kind::Float64),
        ],
    );
    let out = read(&summary::write_summary(&[&b], BASE).unwrap());
    let rows = bundle(&out, "asset_urls");
    let large: BTreeMap<_, _> = rows
        .iter()
        .filter(|r| r["field"] == "large")
        .map(|r| {
            (
                s(&Value::Object((*r).clone()), "value").unwrap().to_owned(),
                *r,
            )
        })
        .collect();
    assert_eq!(large.len(), 2);
    assert_eq!(
        mf_exact(
            large["[\"/app.js\",\"JavaScript\",\"identity\"]"],
            "requests"
        ),
        Some(1)
    );
    assert_eq!(
        mf_exact(
            large["[\"/app.js\",\"JavaScript\",\"identity\"]"],
            "resp_bytes_sum"
        ),
        Some(100)
    );
    assert_eq!(
        mi(
            large["[\"/app.js\",\"JavaScript\",\"identity\"]"],
            "status_min"
        ),
        Some(200)
    );
    assert!(!large.keys().any(|k| k.contains("unknown")));

    let low: BTreeMap<_, _> = rows
        .iter()
        .filter(|r| r["field"] == "low_ttl")
        .map(|r| {
            (
                s(&Value::Object((*r).clone()), "value").unwrap().to_owned(),
                *r,
            )
        })
        .collect();
    assert_eq!(low.len(), 3);
    assert_eq!(
        mf(low["[\"/app.js\",\"JavaScript\",\"MISS\"]"], "ttl_sum"),
        Some(0.0)
    );
    assert_eq!(
        mf(low["[\"/style.css\",\"CSS\",\"MISS-CLUSTER\"]"], "ttl_sum"),
        Some(1800.0)
    );
}

#[test]
fn summary_matches_a_brute_force_computation_over_the_rows() {
    let rows = fixture();
    let b = batch(&rows);
    let out = read(&summary::write_summary(&[&b], BASE).unwrap());

    // time_series: the dashboard's minute buckets (hit is the classified hit outcome, 5xx is
    // 500-599, 4xx any other status >= 400).
    let mut minutes: BTreeMap<i64, [f64; 9]> = BTreeMap::new();
    for row in &rows {
        let m = minutes.entry(minute_of(row)).or_default();
        let status = i(row, "status");
        m[0] += 1.0;
        let s5 = status.is_some_and(|s| (500..=599).contains(&s));
        m[1] += f64::from(u8::from(!s5 && status.is_some_and(|s| s >= 400)));
        m[2] += f64::from(u8::from(s5));
        m[3] += f64::from(u8::from(hit(s(row, "cache"))));
        m[4] += f64::from(u8::from(s(row, "cache").is_some()));
        m[5] += i(row, "resp_bytes").unwrap() as f64;
        if let Some(t) = f(row, "ttfb") {
            m[6] += t;
            m[7] += 1.0;
        }
        m[8] += f64::from(u8::from(outcome_is(s(row, "cache"), Outcome::Miss)));
    }
    let series = bundle(&out, "time_series");
    assert_eq!(series.len(), minutes.len());
    for (row, (minute, m)) in series.iter().zip(&minutes) {
        assert_eq!(row["bucket"], *minute);
        for (k, col) in [
            "requests",
            "status_4xx",
            "status_5xx",
            "hits",
            "cache_total",
            "resp_bytes_sum",
        ]
        .iter()
        .enumerate()
        {
            assert_eq!(exact_f64(&row[*col]) as f64, m[k], "{col}");
        }
        close(&row["ttfb_sum"], m[6]);
        assert_eq!(exact_f64(&row["ttfb_count"]) as f64, m[7]);
        assert_eq!(exact_f64(&row["miss_requests"]) as f64, m[8]);
    }

    // overview: hit, miss, pass and synthetic by classified outcome; origin requests are the
    // outcomes that went to origin or failed (miss, pass, error).
    let ov = bundle(&out, "overview");
    assert_eq!(ov.len(), 1);
    let ov = ov[0];
    let count = |pred: &dyn Fn(&Value) -> bool| rows.iter().filter(|r| pred(r)).count() as f64;
    let sum = |pred: &dyn Fn(&Value) -> bool, val: &dyn Fn(&Value) -> Option<f64>| -> f64 {
        rows.iter().filter(|r| pred(r)).filter_map(val).sum()
    };
    let is = |r: &Value, outcome: Outcome| outcome_is(s(r, "cache"), outcome);
    assert_eq!(ov["bucket"], BASE * 1000);
    assert_eq!(ov["requests"], rows.len() as f64);
    assert_eq!(ov["hit_requests"], count(&|r| hit(s(r, "cache"))));
    assert_eq!(
        ov["hit_requests"],
        series.iter().map(|r| exact_f64(&r["hits"])).sum::<i64>() as f64
    );
    assert_eq!(ov["miss_requests"], count(&|r| is(r, Outcome::Miss)));
    assert_eq!(ov["pass_requests"], count(&|r| is(r, Outcome::Pass)));
    assert_eq!(ov["synth_requests"], count(&|r| is(r, Outcome::Synthetic)));
    assert!(exact_f64(&ov["synth_requests"]) > 0);
    assert_eq!(
        ov["origin_requests"],
        count(&|r| is(r, Outcome::Miss) || is(r, Outcome::Pass) || is(r, Outcome::Error))
    );
    assert_eq!(
        exact_f64(&ov["bandwidth_saved_bytes"]) as f64,
        sum(&|r| hit(s(r, "cache")), &|r| f(r, "resp_bytes"))
    );
    assert_eq!(
        exact_f64(&ov["total_bandwidth_bytes"]) as f64,
        sum(&|_| true, &|r| f(r, "resp_bytes"))
    );
    assert_eq!(
        ov["threats_blocked"],
        count(&|r| r["waf"] == true && i(r, "waf_resp") == Some(406))
    );
    assert_eq!(
        (
            ov["shield_hit_requests"].clone(),
            ov["shield_total_requests"].clone()
        ),
        (json!(0.0), json!(0.0))
    );
    close(
        &ov["hit_elapsed_sum"],
        sum(&|r| hit(s(r, "cache")), &|r| f(r, "elapsed")),
    );
    close(
        &ov["miss_ttfb_sum"],
        sum(&|r| is(r, Outcome::Miss), &|r| f(r, "ttfb")),
    );
    assert_eq!(
        ov["miss_ttfb_count"],
        count(&|r| is(r, Outcome::Miss) && r.get("ttfb").is_some())
    );
    let both = |r: &Value| r.get("ttfb").is_some() && r.get("elapsed").is_some();
    let ottfb_ms = |r: &Value| {
        f(r, "ottfb")
            .filter(|&v| v >= 0.0)
            .map(|v| v / 1000.0)
            .or_else(|| no_origin(s(r, "cache")).then_some(0.0))
    };
    let ottlb_ms = |r: &Value| {
        if f(r, "ottfb").is_none() && no_origin(s(r, "cache")) {
            Some(0.0)
        } else {
            ottfb_ms(r).and_then(|_| f(r, "ottlb").filter(|&v| v >= 0.0).map(|v| v / 1000.0))
        }
    };
    assert_eq!(ov["waterfall_count"], count(&both));
    close(
        &ov["edge_processing_sum"],
        sum(&both, &|r| {
            Some((f(r, "ttfb")? * 1000.0 - ottfb_ms(r)?).max(0.0))
        }),
    );
    close(&ov["origin_wait_sum"], sum(&both, &ottfb_ms));
    close(
        &ov["origin_download_sum"],
        sum(&both, &|r| Some((ottlb_ms(r)? - ottfb_ms(r)?).max(0.0))),
    );
    close(
        &ov["client_download_sum"],
        sum(&both, &|r| {
            Some((f(r, "elapsed")? / 1000.0 - ottlb_ms(r)?.max(f(r, "ttfb")? * 1000.0)).max(0.0))
        }),
    );
    let ips: BTreeSet<&str> = rows.iter().filter_map(|r| s(r, "ip")).collect();
    assert_eq!(ov["ip_count_observed"], ips.len() as i64);
    let mut hll = Hll::default();
    ips.iter()
        .for_each(|ip| hll.add_hash(summary::hll_hash(ip)));
    assert_eq!(ov["ip_sketch"], hex::encode(hll.to_bytes()));

    // all_fields: CAST AS VARCHAR without NULL, '' kept as the dashboard counts it, exact
    // floats for age, split+trim without empty tokens for waf_sig_ind.
    let mut expected: BTreeMap<&str, BTreeMap<String, i64>> = BTreeMap::new();
    for row in &rows {
        let mut add = |field: &'static str, value: String| {
            *expected.entry(field).or_default().entry(value).or_default() += 1;
        };
        for field in ["cache", "status", "edge", "pop", "asn", "ip"] {
            match row.get(field) {
                None | Some(Value::Null) => {}
                Some(Value::String(v)) => add(field, v.clone()),
                Some(v) => add(field, v.to_string()),
            }
        }
        for token in s(row, "waf_sig").unwrap().split(',') {
            if !token.trim().is_empty() {
                add("waf_sig_ind", token.trim().to_owned());
            }
        }
    }
    let fields = bundle(&out, "all_fields");
    let totals = bundle(&out, "field_totals");
    // The catalog fields and the referral stems.
    assert_eq!(totals.len(), summary::fields().len() + 1);
    for (field, values) in &expected {
        let got: BTreeMap<String, i64> = fields
            .iter()
            .filter(|r| r["field"] == *field)
            .map(|r| {
                (
                    r["value"].as_str().unwrap().to_owned(),
                    exact_f64(&r["count"]),
                )
            })
            .collect();
        assert_eq!(&got, values, "{field}");
        let total = totals.iter().find(|r| r["field"] == *field).unwrap();
        assert_eq!(total["count"], values.values().sum::<i64>() as f64);
        assert_eq!(total["truncated"], false);
    }
    assert!(expected["edge"].contains_key("true"));
    assert!(expected["pop"].contains_key(""));
    for excluded in ["age", "ttl", "hits", "conn_requests", "waf_ms"] {
        assert!(
            !totals.iter().any(|r| r["field"] == excluded),
            "{excluded} must not be summarized"
        );
    }
    assert!(expected["waf_sig_ind"].keys().eq(["a", "b", "c"]));

    // all_fields_ip: only the fields a page reads sketches of, with exact distinct IPs per
    // value and the sketch of exactly those IPs.
    let ip_rows = bundle(&out, "all_fields_ip");
    assert!(
        ip_rows
            .iter()
            .all(|r| summary::ip_sketch_fields().contains(&r["field"].as_str().unwrap())),
        "unread sketches"
    );
    for field_name in ["tls_ciphers_sha", "tls_cipher"] {
        for row in ip_rows.iter().filter(|r| r["field"] == field_name) {
            let value = row["value"].as_str().unwrap();
            let ips: BTreeSet<&str> = rows
                .iter()
                .filter(|r| s(r, field_name) == Some(value))
                .filter_map(|r| s(r, "ip"))
                .collect();
            let mut hll = Hll::default();
            ips.iter()
                .for_each(|ip| hll.add_hash(summary::hll_hash(ip)));
            assert_eq!(row["ip_count_observed"], ips.len() as i64);
            assert_eq!(row["ip_sketch"], hex::encode(hll.to_bytes()));
            assert_eq!(row["sample_capped"], false);
        }
        assert_eq!(
            ip_rows.iter().filter(|r| r["field"] == field_name).count(),
            3
        );
    }

    let mut sessions: BTreeMap<(String, Option<String>), Vec<&Value>> = BTreeMap::new();
    for row in rows.iter().filter(|r| r.get("ip").is_some()) {
        let key = (
            s(row, "ip").unwrap().to_owned(),
            s(row, "ja4").map(str::to_owned),
        );
        sessions.entry(key).or_default().push(row);
    }
    let got = bundle(&out, "sessions");
    assert_eq!(got.len(), sessions.len());
    for row in got {
        let key = (
            row["ip"].as_str().unwrap().to_owned(),
            row.get("ja4").and_then(Value::as_str).map(str::to_owned),
        );
        let group = &sessions[&key];
        assert_eq!(row["req_count"], group.len() as f64);
        assert_eq!(
            row["first_ts"],
            group.iter().map(|r| ts_ms(r)).min().unwrap()
        );
        assert_eq!(
            row["last_ts"],
            group.iter().map(|r| ts_ms(r)).max().unwrap()
        );
        assert_eq!(
            row["country"],
            group.iter().filter_map(|r| s(r, "country")).min().unwrap()
        );
        assert_eq!(
            row["ua_min"],
            group.iter().filter_map(|r| s(r, "ua")).min().unwrap()
        );
        assert_eq!(
            row["rtt_count"],
            group
                .iter()
                .filter(|r| r.get("tcp_rtt").is_some_and(|v| !v.is_null()))
                .count() as f64
        );
        assert_eq!(
            row["edge_count"],
            group.iter().filter(|r| r["edge"] == true).count() as f64
        );
        assert_eq!(
            row["shield_count"],
            group.iter().filter(|r| r["edge"] == false).count() as f64
        );
        assert_eq!(
            row["total_bytes"],
            group.iter().filter_map(|r| i(r, "resp_bytes")).sum::<i64>() as f64
        );
    }

    // dims: additive per-dimension metrics; empty pop is skipped.
    let dims = bundle(&out, "dims");
    for row in dims.iter().filter(|r| r["field"] == "pop") {
        let group: Vec<&Value> = rows
            .iter()
            .filter(|r| s(r, "pop") == row["value"].as_str())
            .collect();
        assert_eq!(row["requests"], group.len() as f64);
        assert_eq!(
            row["errors"],
            group
                .iter()
                .filter(|r| i(r, "status").is_some_and(|s| s >= 400 || s == 0))
                .count() as f64
        );
        let lat: Vec<f64> = group
            .iter()
            .filter_map(|r| f(r, "ottfb").or_else(|| f(r, "ttfb").map(|t| t * 1e6)))
            .collect();
        assert_eq!(row["lat_us_count"], lat.len() as f64);
        close(&row["lat_us_sum"], lat.iter().sum());
        assert_eq!(
            row["ost_5xx_count"],
            group
                .iter()
                .filter(|r| i(r, "ost").is_some_and(|o| o >= 500))
                .count() as f64
        );
    }
    assert_eq!(dims.iter().filter(|r| r["field"] == "pop").count(), 3);
}

#[test]
fn top_k_keeps_the_most_frequent_values_and_totals_stay_exact() {
    let mut rows = Vec::new();
    for n in 0..(summary::TOP_K as i64 + 50) {
        let repeat = if n < 3 { 5 } else { 1 };
        for _ in 0..repeat {
            rows.push(json!({"timestamp": iso(BASE * 1000), "url": format!("/u{n:05}")}));
        }
    }
    let b = batch(&rows);
    let out = read(&summary::write_summary(&[&b], BASE).unwrap());
    let urls: Vec<_> = bundle(&out, "all_fields")
        .into_iter()
        .filter(|r| r["field"] == "url")
        .collect();
    assert_eq!(urls.len(), summary::TOP_K);
    assert_eq!(urls[0]["value"], "/u00000");
    assert_eq!(urls[0]["count"], 5.0);
    // Ties break by value, so the cut is deterministic.
    assert_eq!(urls[3]["value"], "/u00003");
    assert_eq!(
        urls.last().unwrap()["value"],
        format!("/u{:05}", summary::TOP_K - 1)
    );
    let total = bundle(&out, "field_totals")
        .into_iter()
        .find(|r| r["field"] == "url")
        .unwrap();
    assert_eq!(total["count"], rows.len() as f64);
    assert_eq!(total["truncated"], true);
    let ip_spread = bundle(&out, "all_fields_ip");
    assert!(
        ip_spread.iter().all(|r| r["field"] != "url"),
        "no IPs, no sketch"
    );
}

#[test]
fn custom_columns_are_summarized_but_system_columns_are_not() {
    use convert::Kind;
    let custom = [
        ("tenant", Kind::Utf8),
        ("score", Kind::Int64),
        ("ratio", Kind::Float64),
        ("flag", Kind::Bool),
        ("empty", Kind::Utf8),
        ("extension_probe", Kind::Utf8),
        ("cmcd_br", Kind::Int64),
        ("rum_lcp", Kind::Float64),
        ("edge_x", Kind::Utf8),
        ("fastly_req_id", Kind::Utf8),
        ("lt_run_id", Kind::Utf8),
        ("lt_request_id", Kind::Utf8),
    ];
    let rows: Vec<Value> = (0..6i64)
        .map(|i| {
            let tenant = ["acme", "acme", "beta"][i as usize % 3];
            json!({"timestamp": iso(BASE * 1000 + i), "ip": format!("10.0.0.{i}"),
                "_fla_source_fields_v1": "00:extension_probe",
                "tenant": tenant, "score": i % 2,
                "ratio": 0.5, "flag": i % 2 == 0, "extension_probe": if i == 5 { None } else if i < 4 { Some("alpha") } else { Some("beta") },
                "cmcd_br": 3000, "rum_lcp": 1.5,
                "edge_x": "e", "fastly_req_id": format!("r{i}"),
                "lt_run_id": "run-7", "lt_request_id": format!("q{i}")})
        })
        .collect();
    let b = custom_batch(&rows, &custom);
    let out = read(&summary::write_summary(&[&b], BASE).unwrap());
    let totals: BTreeMap<String, i64> = bundle(&out, "field_totals")
        .into_iter()
        .map(|r| {
            (
                r["field"].as_str().unwrap().to_owned(),
                exact_f64(&r["count"]),
            )
        })
        .collect();
    assert_eq!(totals["tenant"], 6);
    assert_eq!(totals["score"], 6);
    assert_eq!(totals["ratio"], 6);
    assert_eq!(totals["flag"], 6);
    assert_eq!(totals["extension_probe"], 5);
    assert!(bundle(&out, "dim_totals")
        .iter()
        .any(|row| { row["value"] == "ins_source" && row["field"] == "extension_probe" }));
    assert_eq!(
        totals["empty"], 0,
        "an all-null custom column still gets a total"
    );
    for system in [
        "cmcd_br",
        "rum_lcp",
        "edge_x",
        "fastly_req_id",
        "lt_run_id",
        "lt_request_id",
        "ts_ms",
    ] {
        assert!(!totals.contains_key(system), "{system} is not a card");
    }
    let values = |field: &str| -> BTreeMap<String, i64> {
        bundle(&out, "all_fields")
            .into_iter()
            .filter(|r| r["field"] == field)
            .map(|r| {
                (
                    r["value"].as_str().unwrap().to_owned(),
                    exact_f64(&r["count"]),
                )
            })
            .collect()
    };
    assert_eq!(
        values("tenant"),
        BTreeMap::from([("acme".into(), 4), ("beta".into(), 2)])
    );
    assert_eq!(
        values("score"),
        BTreeMap::from([("0".into(), 3), ("1".into(), 3)])
    );
    assert_eq!(
        values("flag"),
        BTreeMap::from([("false".into(), 3), ("true".into(), 3)])
    );
    assert_eq!(values("ratio"), BTreeMap::from([("0.5".into(), 6)]));
    assert_eq!(
        values("extension_probe"),
        BTreeMap::from([("alpha".into(), 4), ("beta".into(), 1)])
    );
    assert!(!bundle(&out, "all_fields_ip")
        .iter()
        .any(|r| r["field"] == "tenant"));
}

#[test]
fn bundles_keep_a_custom_field_only_when_every_source_summarized_it() {
    use fastly_log_analytics::ingest::bundle;
    let rows = |offset: i64| -> Vec<Value> {
        (0..3i64)
            .map(|i| json!({"timestamp": iso((BASE + offset) * 1000 + i), "tenant": "acme"}))
            .collect()
    };
    let with = |offset: i64| {
        let b = custom_batch(&rows(offset), &[("tenant", convert::Kind::Utf8)]);
        summary::write_summary(&[&b], BASE + offset).unwrap()
    };
    let without = summary::write_summary(&[&batch(&rows(WINDOW))], BASE + WINDOW).unwrap();
    let total = |bytes: &[u8], field: &str| -> Option<i64> {
        bundle(&read(bytes), "field_totals")
            .into_iter()
            .find(|r| r["field"] == field)
            .map(|r| exact_f64(&r["count"]))
    };
    let full = bundle::merge(&[&with(0), &with(WINDOW)], BASE, bundle::Unit::Hour).unwrap();
    assert_eq!(total(&full, "tenant"), Some(6));
    let mixed = bundle::merge(&[&with(0), &without], BASE, bundle::Unit::Hour).unwrap();
    assert_eq!(
        total(&mixed, "tenant"),
        None,
        "a partial count would read as exact"
    );
    assert_eq!(total(&mixed, "url"), Some(0), "catalog fields are kept");
    let day = bundle::merge(&[&full, &mixed], BASE, bundle::Unit::Day).unwrap();
    assert_eq!(total(&day, "tenant"), None);
}

#[test]
fn bundles_keep_only_the_ip_sketches_a_page_reads() {
    use fastly_log_analytics::ingest::bundle::{self as bundles, Unit};
    let w1 = summary::write_summary(&[&batch(&fixture())], BASE).unwrap();
    let sketched = |out: &[Map<String, Value>]| -> BTreeSet<String> {
        bundle(out, "all_fields_ip")
            .into_iter()
            .map(|r| r["field"].as_str().unwrap().to_owned())
            .collect()
    };
    let w1_rows = read(&w1);
    let present_fields: BTreeSet<String> = bundle(&w1_rows, "all_fields")
        .into_iter()
        .filter_map(|r| r["field"].as_str().map(str::to_owned))
        .collect();
    let expected_sketched: BTreeSet<String> = summary::ip_sketch_fields()
        .iter()
        .copied()
        .filter(|f| present_fields.contains(*f))
        .map(str::to_owned)
        .collect();
    assert!(
        expected_sketched.contains("tls_ciphers_sha") && expected_sketched.contains("tls_cipher")
    );
    assert_eq!(sketched(&w1_rows), expected_sketched);
    let old = with_sketches_for(&w1, "country");
    assert_eq!(
        sketched(&read(&old)),
        BTreeSet::from(["country".to_owned()])
    );
    let hour = read(&bundles::merge(&[&old, &w1], BASE, Unit::Hour).unwrap());
    assert_eq!(sketched(&hour), expected_sketched);
    let tls = |out: &[Map<String, Value>]| -> Vec<(String, i64)> {
        bundle(out, "all_fields_ip")
            .into_iter()
            .map(|r| {
                (
                    r["value"].as_str().unwrap().to_owned(),
                    exact_f64(&r["count"]),
                )
            })
            .collect()
    };
    assert_eq!(tls(&hour), tls(&read(&w1)));
}

#[test]
fn rows_without_a_timestamp_are_left_out() {
    let rows = vec![
        json!({"timestamp": iso(BASE * 1000 + 1), "cache": "HIT", "ip": "a"}),
        json!({"cache": "HIT", "ip": "b"}),
    ];
    let b = batch(&rows);
    assert_eq!(b.num_rows(), 2);
    let out = read(&summary::write_summary(&[&b], BASE).unwrap());
    assert_eq!(bundle(&out, "overview")[0]["requests"], 1.0);
    assert_eq!(bundle(&out, "sessions").len(), 1);
}

#[test]
fn edge_score_reason_ind_summarizes_csv_tokens_alongside_waf_sig_ind() {
    let rows = vec![
        json!({
            "timestamp": iso(BASE * 1000 + 1),
            "cache": "HIT",
            "waf_sig": "sig-a, sig-b",
            "edge_score_reason": "cookie-missing, rare-transition",
        }),
        json!({
            "timestamp": iso(BASE * 1000 + 2),
            "cache": "MISS",
            "waf_sig": "sig-b",
            "edge_score_reason": "cookie-missing",
        }),
    ];
    let b = custom_batch(&rows, &[("edge_score_reason", convert::Kind::Utf8)]);
    let out = read(&summary::write_summary(&[&b], BASE).unwrap());
    let totals = bundle(&out, "field_totals");
    let esr_total = totals
        .iter()
        .find(|r| r["field"] == "edge_score_reason_ind")
        .unwrap();
    assert_eq!(esr_total["count"], 3.0);
    let esr_values: BTreeMap<String, i64> = bundle(&out, "all_fields")
        .into_iter()
        .filter(|r| r["field"] == "edge_score_reason_ind")
        .map(|r| {
            (
                r["value"].as_str().unwrap().to_owned(),
                exact_f64(&r["count"]),
            )
        })
        .collect();
    assert_eq!(
        esr_values,
        BTreeMap::from([
            ("cookie-missing".to_owned(), 2),
            ("rare-transition".to_owned(), 1),
        ])
    );
    let waf_values: BTreeMap<String, i64> = bundle(&out, "all_fields")
        .into_iter()
        .filter(|r| r["field"] == "waf_sig_ind")
        .map(|r| {
            (
                r["value"].as_str().unwrap().to_owned(),
                exact_f64(&r["count"]),
            )
        })
        .collect();
    assert_eq!(
        waf_values,
        BTreeMap::from([("sig-a".to_owned(), 1), ("sig-b".to_owned(), 2)])
    );

    // Bundling two current summaries keeps edge_score_reason_ind; mixing one pre-existing
    // summary that lacks edge_score_reason_ind in field_totals omits it rather than emitting
    // partial counts.
    use fastly_log_analytics::ingest::bundle as bundle_mod;
    let make_window = |offset: i64| {
        let win_rows = vec![json!({
            "timestamp": iso((BASE + offset) * 1000 + 1),
            "cache": "HIT",
            "edge_score_reason": "cookie-missing",
        })];
        let batch = custom_batch(&win_rows, &[("edge_score_reason", convert::Kind::Utf8)]);
        summary::write_summary(&[&batch], BASE + offset).unwrap()
    };
    let w1 = make_window(0);
    let w2 = make_window(WINDOW);
    let total_of = |bytes: &[u8], field: &str| -> Option<i64> {
        bundle(&read(bytes), "field_totals")
            .into_iter()
            .find(|r| r["field"] == field)
            .map(|r| exact_f64(&r["count"]))
    };
    let all_new = bundle_mod::merge(&[&w1, &w2], BASE, bundle_mod::Unit::Hour).unwrap();
    assert_eq!(total_of(&all_new, "edge_score_reason_ind"), Some(2));

    let legacy_w2 = rename_summary_field(&w2, "edge_score_reason_ind", "__legacy_absent");
    let mixed = bundle_mod::merge(&[&w1, &legacy_w2], BASE, bundle_mod::Unit::Hour).unwrap();
    assert_eq!(total_of(&mixed, "edge_score_reason_ind"), None);
}
