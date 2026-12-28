use super::{
    support::*,
    v3_network_origin::{fnv, group_rows},
};
use bytes::Bytes;
use fastly_log_analytics::ingest::{
    bundle, convert,
    summary::{self, Hll},
};
use md5::{Digest, Md5};
use parquet::{
    arrow::arrow_reader::ParquetRecordBatchReaderBuilder,
    basic::{Compression as Codec, ZstdLevel},
};
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, BTreeSet};

type Want = BTreeMap<(String, String, String, i64), Map<String, Value>>;

fn source_marker(excluded: Option<&str>) -> String {
    let fields = fastly_log_analytics::catalog::data()["fields"]
        .as_array()
        .unwrap();
    let mut bits = vec![0u8; 32];
    for field in fields {
        let Some(slot) = field["wire_slot"].as_u64() else {
            continue;
        };
        if field["id"].as_str() != excluded {
            bits[slot as usize / 8] |= 1 << (slot % 8);
        }
    }
    format!("{}:edge_sid", hex::encode(bits))
}

fn source_marked_rollup(rows: Vec<Value>) -> Vec<Map<String, Value>> {
    read(&summary::write_summary(&[&batch(&rows)], BASE).unwrap())
}

fn has_source_marker(rows: &[Map<String, Value>], field: &str) -> bool {
    rows.iter().any(|row| {
        row.get("bundle") == Some(&json!("dim_totals"))
            && row.get("value") == Some(&json!("ins_source"))
            && row.get("field") == Some(&json!(field))
    })
}

#[test]
fn categorical_recipes_keep_counts_and_capture_through_bundles() {
    let rows = [
        ("GET", json!("gzip")),
        ("POST", json!("")),
        ("GET", Value::Null),
        ("", json!("br")),
    ]
    .map(|(method, encoding)| {
        json!({
            "timestamp": iso(BASE * 1000),
            "method": method,
            "resp_header_content_encoding": encoding,
            "_fla_source_fields_v1": source_marker(None)
        })
    });
    let window = summary::write_summary(&[&batch(&rows)], BASE).unwrap();
    let hour = bundle::merge(&[&window], BASE, bundle::Unit::Hour).unwrap();
    let day = bundle::merge(&[&hour], BASE, bundle::Unit::Day).unwrap();
    for data in [&window, &hour, &day] {
        let output = read(data);
        for (field, total, expected) in [
            ("method", 4, vec![("", 1), ("GET", 2), ("POST", 1)]),
            (
                "resp_header_content_encoding",
                3,
                vec![("", 1), ("br", 1), ("gzip", 1)],
            ),
        ] {
            let actual: BTreeMap<_, _> = output
                .iter()
                .filter(|row| row["bundle"] == "all_fields" && row["field"] == field)
                .map(|row| {
                    (
                        row["value"].as_str().unwrap(),
                        mf_exact(row, "count").unwrap(),
                    )
                })
                .collect();
            assert_eq!(actual, expected.into_iter().collect(), "{field}");
            let totals = output
                .iter()
                .find(|row| row["bundle"] == "field_totals" && row["field"] == field)
                .unwrap();
            assert_eq!(mf_exact(totals, "count"), Some(total), "{field}");
            assert!(has_source_marker(&output, field), "{field}");
        }
    }
}

#[test]
fn categorical_recipe_capture_stays_unknown_for_disabled_or_legacy_sources() {
    for field in ["method", "resp_header_content_encoding"] {
        let make = |marker: Option<String>| {
            let mut row = json!({
                "timestamp": iso(BASE * 1000),
                "method": "GET",
                "resp_header_content_encoding": "gzip"
            });
            if let Some(marker) = marker {
                row["_fla_source_fields_v1"] = marker.into();
            }
            summary::write_summary(&[&batch(&[row])], BASE).unwrap()
        };
        let complete = make(Some(source_marker(None)));
        for marker in [None, Some(source_marker(Some(field)))] {
            let unknown = make(marker);
            assert!(!has_source_marker(&read(&unknown), field));
            let hour = bundle::merge(&[&complete, &unknown], BASE, bundle::Unit::Hour).unwrap();
            let day = bundle::merge(&[&hour], BASE, bundle::Unit::Day).unwrap();
            for data in [&hour, &day] {
                assert!(!has_source_marker(&read(data), field), "{field}");
            }
        }
    }
}

#[test]
fn usable_status_coverage_requires_positive_values_through_bundles() {
    let make = |status: Value| {
        summary::write_summary(
            &[&batch(&[json!({
                "timestamp": iso(BASE * 1000),
                "status": status,
                "_fla_source_fields_v1": source_marker(None)
            })])],
            BASE,
        )
        .unwrap()
    };
    let marker = "!status:positive_v1";
    let complete = make(json!(200));
    assert!(has_source_marker(&read(&complete), marker));
    for status in [100, 599, 999] {
        assert!(has_source_marker(&read(&make(json!(status))), marker));
    }
    for invalid in [Value::Null, json!(0), json!(-1)] {
        let incomplete = make(invalid);
        assert!(!has_source_marker(&read(&incomplete), marker));
        let mixed = bundle::merge(&[&complete, &incomplete], BASE, bundle::Unit::Hour).unwrap();
        assert!(!has_source_marker(&read(&mixed), marker));
    }
    let hour = bundle::merge(&[&complete, &complete], BASE, bundle::Unit::Hour).unwrap();
    assert!(has_source_marker(&read(&hour), marker));
}

#[test]
fn sampling_semantics_coverage_requires_unsampled_rows_through_bundles() {
    let source = source_marker(None);
    let (bits, custom) = source.split_once(':').unwrap();
    let mut bits = hex::decode(bits).unwrap();
    bits[31] |= 0x80;
    let trusted = format!("{}:{custom}", hex::encode(bits));
    let make = |prob: f64| {
        summary::write_summary(
            &[&batch(&[json!({
                "timestamp": iso(BASE * 1000),
                "sample_prob": prob,
                "_fla_source_fields_v1": trusted,
                "country": "CA"
            })])],
            BASE,
        )
        .unwrap()
    };
    let unsampled = make(1.0);
    let fractional = make(0.4);
    let small = make(0.005);
    let marker = "!sampling:unsampled_v2";
    assert!(has_source_marker(&read(&unsampled), marker));
    assert!(!has_source_marker(&read(&fractional), marker));
    assert!(!has_source_marker(&read(&small), marker));
    let hour = bundle::merge(&[&unsampled, &unsampled], BASE, bundle::Unit::Hour).unwrap();
    assert!(has_source_marker(&read(&hour), marker));
    let mixed = bundle::merge(&[&unsampled, &fractional], BASE, bundle::Unit::Hour).unwrap();
    assert!(!has_source_marker(&read(&mixed), marker));
    let day = bundle::merge(&[&hour, &mixed], BASE, bundle::Unit::Day).unwrap();
    assert!(!has_source_marker(&read(&day), marker));
}

#[test]
fn sampled_ipv6_counts_and_provenance_survive_hour_and_day_bundles() {
    let source = source_marker(None);
    let (bits, custom) = source.split_once(':').unwrap();
    let mut bits = hex::decode(bits).unwrap();
    bits[31] |= 0x80;
    let trusted = format!("{}:{custom}", hex::encode(bits));
    let make = |ipv6: bool, prob: f64| {
        summary::write_summary(
            &[&batch(&[json!({
                "timestamp": iso(BASE * 1000),
                "is_ipv6": ipv6,
                "sample_prob": prob,
                "_fla_source_fields_v1": trusted,
            })])],
            BASE,
        )
        .unwrap()
    };
    let sampled = make(true, 0.1);
    let unsampled = make(false, 1.0);
    let hour = bundle::merge(&[&sampled, &unsampled], BASE, bundle::Unit::Hour).unwrap();
    let day = bundle::merge(&[&hour], BASE, bundle::Unit::Day).unwrap();
    for data in [&hour, &day] {
        let rows = read(data);
        let count = |bundle_name: &str, field_name: &str, value_name: &str, column: &str| {
            rows.iter()
                .find(|row| {
                    row.get("bundle").and_then(Value::as_str) == Some(bundle_name)
                        && row.get("field").and_then(Value::as_str).unwrap_or("") == field_name
                        && row.get("value").and_then(Value::as_str).unwrap_or("") == value_name
                })
                .and_then(|row| mf_exact(row, column))
        };
        assert_eq!(count("overview", "", "", "requests"), Some(11));
        assert_eq!(count("all_fields", "is_ipv6", "true", "count"), Some(10));
        assert_eq!(count("all_fields", "is_ipv6", "false", "count"), Some(1));
        assert!(!has_source_marker(&rows, "!sampling:unsampled_v2"));
    }
}

#[test]
fn sampling_coverage_requires_trusted_capture_provenance() {
    let marker = "!sampling:unsampled_v2";
    let source = source_marker(None);
    let row = |prob: Value, provenance: &str| {
        json!({
            "timestamp": iso(BASE * 1000),
            "_fla_source_fields_v1": provenance,
            "sample_prob": prob,
        })
    };
    let (bits, custom) = source.split_once(':').unwrap();
    let mut bits = hex::decode(bits).unwrap();
    bits[31] |= 0x80;
    let trusted = format!("{}:{custom}", hex::encode(bits));
    assert!(has_source_marker(
        &source_marked_rollup(vec![row(json!(1.0), &trusted)]),
        marker
    ));
    for (prob, provenance) in [
        (json!(1.0), source.as_str()),
        (Value::Null, trusted.as_str()),
        (json!(0.0), trusted.as_str()),
        (json!(-1.0), trusted.as_str()),
        (json!(0.5), trusted.as_str()),
    ] {
        assert!(!has_source_marker(
            &source_marked_rollup(vec![row(prob, provenance)]),
            marker
        ));
    }
}

#[test]
fn insight_source_coverage_distinguishes_empty_disabled_and_legacy_windows() {
    let row = |marker: Option<String>| {
        let mut row = json!({"timestamp": iso(BASE * 1000), "ip": "192.0.2.1"});
        if let Some(marker) = marker {
            row["_fla_source_fields_v1"] = marker.into();
        }
        row
    };
    let complete = source_marked_rollup(vec![row(Some(source_marker(None)))]);
    assert!(has_source_marker(&complete, "conn_requests"));
    let disabled = source_marked_rollup(vec![row(Some(source_marker(Some("conn_requests"))))]);
    assert!(!has_source_marker(&disabled, "conn_requests"));
    assert!(has_source_marker(&disabled, "ip"));
    let mixed = source_marked_rollup(vec![row(Some(source_marker(None))), row(None)]);
    assert!(!has_source_marker(&mixed, "conn_requests"));
}

#[test]
fn malformed_source_marker_never_claims_coverage() {
    let valid = source_marker(None);
    for malformed in [
        format!("{valid},"),
        format!("{valid},!invalid-name"),
        format!("{valid},,another"),
    ] {
        let rows = source_marked_rollup(vec![json!({
            "timestamp": iso(BASE * 1000),
            "ip": "192.0.2.1",
            "_fla_source_fields_v1": malformed,
        })]);
        assert!(!has_source_marker(&rows, "ip"));
    }
}

#[test]
fn custom_marker_cannot_claim_a_disabled_catalog_field() {
    let rows = source_marked_rollup(vec![json!({
        "timestamp": iso(BASE * 1000),
        "ip": "192.0.2.1",
        "_fla_source_fields_v1": format!("{},ip", source_marker(Some("ip"))),
    })]);
    assert!(!has_source_marker(&rows, "ip"));
}

#[test]
fn source_marker_matches_frontend_wire_vectors() {
    let rows = source_marked_rollup(vec![json!({
        "timestamp": iso(BASE * 1000),
        "ip": "192.0.2.1",
        "_fla_source_fields_v1": "04000000:edge_sid,!old_field",
    })]);
    assert!(has_source_marker(&rows, "ip"));
    assert!(has_source_marker(&rows, "edge_sid"));
    assert!(!has_source_marker(&rows, "conn_requests"));
    assert!(!has_source_marker(&rows, "old_field"));
}

#[test]
fn empty_legacy_batch_does_not_remove_other_batches_source_coverage() {
    let marked = batch(&[json!({
        "timestamp": iso(BASE * 1000),
        "ip": "192.0.2.1",
        "_fla_source_fields_v1": source_marker(None),
    })]);
    let marker_index = marked.schema().index_of("_fla_source_fields_v1").unwrap();
    let legacy_indices: Vec<usize> = (0..marked.num_columns())
        .filter(|&i| i != marker_index)
        .collect();
    let empty_legacy = marked.slice(0, 0).project(&legacy_indices).unwrap();
    let summary = summary::write_summary(&[&empty_legacy, &marked], BASE).unwrap();
    assert!(has_source_marker(&read(&summary), "ip"));
}

#[test]
fn empty_legacy_summary_does_not_remove_other_sources_coverage() {
    let marked = batch(&[json!({
        "timestamp": iso(BASE * 1000),
        "ip": "192.0.2.1",
        "_fla_source_fields_v1": source_marker(None),
    })]);
    let marker_index = marked.schema().index_of("_fla_source_fields_v1").unwrap();
    let legacy_indices: Vec<usize> = (0..marked.num_columns())
        .filter(|&i| i != marker_index)
        .collect();
    let empty_legacy = marked.slice(0, 0).project(&legacy_indices).unwrap();
    let full = summary::write_summary(&[&marked], BASE).unwrap();
    let empty = summary::write_summary(&[&empty_legacy], BASE).unwrap();
    let merged = bundle::merge(&[&full, &empty], BASE, bundle::Unit::Hour).unwrap();
    assert!(has_source_marker(&read(&merged), "ip"));
}

#[test]
fn insight_source_coverage_intersects_through_hour_and_day_bundles() {
    let make = |excluded: Option<&str>| {
        let row = json!({
            "timestamp": iso(BASE * 1000),
            "ip": "192.0.2.1",
            "_fla_source_fields_v1": source_marker(excluded),
        });
        summary::write_summary(&[&batch(&[row])], BASE).unwrap()
    };
    let complete = make(None);
    let disabled = make(Some("conn_requests"));
    let hour = bundle::merge(&[&complete, &complete], BASE, bundle::Unit::Hour).unwrap();
    assert!(has_source_marker(&read(&hour), "conn_requests"));
    let day = bundle::merge(&[&hour, &disabled], BASE, bundle::Unit::Day).unwrap();
    let rows = read(&day);
    assert!(!has_source_marker(&rows, "conn_requests"));
    assert!(has_source_marker(&rows, "ip"));
    let legacy = summary::write_summary(
        &[&batch(&[
            json!({"timestamp": iso(BASE * 1000), "ip": "192.0.2.1"}),
        ])],
        BASE,
    )
    .unwrap();
    let mixed = bundle::merge(&[&hour, &legacy], BASE, bundle::Unit::Day).unwrap();
    assert!(!has_source_marker(&read(&mixed), "ip"));
}

#[test]
fn generated_compact_log_carries_capture_coverage_through_ingest_and_summary() {
    let config = json!({"preset": "full", "field_overrides": {"conn_requests": false}});
    let format = fastly_log_analytics::logging::generate_compact_log_format(&config).unwrap();
    let trailer = format.rsplit_once(",{").unwrap().1;
    let trailer: Value =
        serde_json::from_str(&format!("{{{}", &trailer[..trailer.len() - 1])).unwrap();
    let catalog = fastly_log_analytics::catalog::data()["fields"]
        .as_array()
        .unwrap();
    let mut logged: Vec<&Value> = catalog
        .iter()
        .filter(|field| fastly_log_analytics::catalog::logged_vcl(field).is_some())
        .collect();
    logged.sort_by_key(|field| field["wire_slot"].as_u64().unwrap_or(u64::MAX));
    let mut line = vec![Value::Null; logged.len()];
    let slot = |name| logged.iter().position(|field| field["id"] == name).unwrap();
    line[slot("ts_ms")] = json!(BASE * 1000);
    line[slot("ip")] = json!("192.0.2.1");
    line.push(trailer);
    let raw = serde_json::to_vec(&line).unwrap();
    let encoded = zstd::stream::encode_all(raw.as_slice(), 1).unwrap();
    let converted = convert::convert_object(&encoded, 60, BASE).unwrap();
    let batch = converted.windows.into_values().next().unwrap();
    let rows = read(&summary::write_summary(&[&batch], BASE).unwrap());
    assert!(has_source_marker(&rows, "ip"));
    assert!(!has_source_marker(&rows, "conn_requests"));
}

/// The expected row of `group`/`field`/`value` at `bucket`, created empty.
fn want_row<'a>(
    want: &'a mut Want,
    group: &str,
    field: &str,
    value: &str,
    bucket: i64,
) -> &'a mut Map<String, Value> {
    want.entry((group.into(), field.into(), value.into(), bucket))
        .or_insert_with(|| {
            let mut m = Map::new();
            m.insert("bundle".into(), group.into());
            m.insert("bucket".into(), bucket.into());
            m.insert("field".into(), field.into());
            m.insert("value".into(), value.into());
            m
        })
}

/// Adds `v` to `row[col]`, keeping Float64 representation.
fn add_to(row: &mut Map<String, Value>, col: &str, v: Value) {
    let sum = match (row.get(col), &v) {
        (None, _) => v,
        (Some(a), b) => (a.as_f64().unwrap() + b.as_f64().unwrap()).into(),
    };
    row.insert(col.into(), sum);
}

fn same_map(a: &Map<String, Value>, b: &Map<String, Value>, what: &str) {
    let keys = |m: &Map<String, Value>| m.keys().cloned().collect::<BTreeSet<_>>();
    assert_eq!(keys(a), keys(b), "{what}");
    for (k, v) in a {
        match (v, &b[k]) {
            (Value::Number(x), Value::Number(y)) if x.is_f64() && y.is_f64() => {
                close(v, y.as_f64().unwrap());
            }
            (x, y) => assert_eq!(x, y, "{what} {k}"),
        }
    }
}

/// /fastly-value's cache class: the classified outcome, '' when the state is empty.
fn value_class(cache: Option<&str>) -> &'static str {
    if cache_state::trim(cache.unwrap_or("")).is_empty() {
        return "";
    }
    match state(cache).outcome {
        Outcome::Hit => "HIT",
        Outcome::Miss => "MISS",
        Outcome::Pass => "PASS",
        Outcome::Synthetic => "SYNTH",
        Outcome::Error => "ERROR",
        Outcome::Other => "OTHER",
    }
}

fn non_empty<'a>(r: &'a Value, key: &str) -> Option<&'a str> {
    s(r, key).filter(|v| !v.is_empty())
}

/// The /security and /fastly-value rows and their `dim_totals` the brute-force way.
fn security_value_want(rows: &[Value], bucket: i64) -> (Want, BTreeMap<(String, String), i64>) {
    let mut want = Want::new();
    let mut totals: BTreeMap<(String, String), i64> = BTreeMap::new();
    let mut total = |g: &str, f: &str, n: i64| {
        *totals.entry((g.into(), f.into())).or_default() += n;
    };
    for (g, f) in [
        ("header_ip", "ip"),
        ("bot_ua", "ua"),
        ("tls_fp", "fp"),
        ("tls_fp", "fp_country"),
        ("proxy", "sample"),
    ]
    .into_iter()
    .chain(summary::VALUE_FIELDS.iter().map(|f| ("value", *f)))
    {
        total(g, f, 0);
    }
    for r in rows {
        let ts = ts_ms(r);
        let day = ts.div_euclid(86_400_000) * 86_400_000;
        let ip = non_empty(r, "ip");
        if let (Some(ip), Some(h)) = (ip, i(r, "req_header_bytes")) {
            total("header_ip", "ip", 1);
            let row = want_row(&mut want, "header_ip", "ip", ip, bucket);
            let max = i(&Value::Object(row.clone()), "value_max").unwrap_or(i64::MIN);
            row.insert("value_max".into(), max.max(h).into());
        }
        if let Some(ua) = non_empty(r, "ua") {
            total("bot_ua", "ua", 1);
            let row = want_row(&mut want, "bot_ua", "ua", ua, bucket);
            add_to(
                row,
                "resp_bytes_sum",
                (i(r, "resp_bytes").unwrap() as f64).into(),
            );
            add_to(row, "requests", 1.0.into());
            add_to(row, "count", f64::from(u8::from(ip.is_some())).into());
        }
        if let Some(fp) = non_empty(r, "ja3").or_else(|| non_empty(r, "ja4")) {
            total("tls_fp", "fp", 1);
            let row = want_row(&mut want, "tls_fp", "fp", fp, bucket);
            add_to(row, "requests", 1.0.into());
            add_to(
                row,
                "count",
                f64::from(u8::from(non_empty(r, "p_type").is_some())).into(),
            );
            if let Some(country) = s(r, "country") {
                total("tls_fp", "fp_country", 1);
                let key = json!([fp, country]).to_string();
                let row = want_row(&mut want, "tls_fp", "fp_country", &key, bucket);
                add_to(row, "requests", 1.0.into());
            }
        }

        let mut value = |field: &str, v: &str, cols: &[(&str, Value)]| {
            total("value", field, 1);
            let row = want_row(&mut want, "value", field, v, day);
            add_to(row, "requests", 1.0.into());
            add_to(row, "cache_state_v2_requests", 1.0.into());
            for (col, n) in cols {
                add_to(row, col, n.clone());
            }
        };
        let class = value_class(s(r, "cache"));
        let bytes = i(r, "resp_bytes").unwrap() as f64;
        value(
            "cache",
            class,
            &[
                ("resp_bytes_sum", bytes.into()),
                ("count", 1.0.into()),
                ("elapsed_sum", (i(r, "elapsed").unwrap() as f64).into()),
                ("elapsed_count", 1.0.into()),
            ],
        );
        let edge = r.get("edge").and_then(Value::as_bool);
        if edge == Some(false) {
            value("shield", class, &[]);
        }
        let output = non_empty(r, "io_output_format");
        if output.is_some() {
            let leg = edge.map_or("", |e| if e { "true" } else { "false" });
            value(
                "io",
                leg,
                &[("resp_bytes_sum", bytes.into()), ("count", 1.0.into())],
            );
        }
        let io = i(r, "io_input_bytes").zip(i(r, "io_output_bytes"));
        if let Some((a, b)) = io {
            value(
                "io_both",
                "",
                &[
                    ("io_in_sum", (a as f64).into()),
                    ("io_out_sum", (b as f64).into()),
                ],
            );
        }
        if let Some(name) = non_empty(r, "_bot_name") {
            value("bot_name", name, &[]);
        }
        for token in s(r, "waf_sig").unwrap_or("").split(',') {
            if !token.is_empty() {
                value("waf_signal", token, &[]);
            }
        }
        if let (Some(input), Some(output)) = (non_empty(r, "io_input_format"), output) {
            let ratio = io
                .filter(|(_, b)| *b != 0)
                .map(|(a, b)| a as f64 / b as f64);
            value(
                "io_pair",
                &json!([input, output]).to_string(),
                &[
                    ("ratio_sum", ratio.unwrap_or(0.0).into()),
                    ("ratio_count", f64::from(u8::from(ratio.is_some())).into()),
                ],
            );
        }

        if let Some(rtt) = i(r, "rtt_min") {
            total("proxy", "sample", 1);
            let key = format!("{:019}", fnv(s(r, "rid").unwrap()));
            let row = want_row(&mut want, "proxy", "sample", &key, bucket);
            row.insert("requests".into(), 1.0.into());
            row.insert("rtt_min".into(), (rtt as f64).into());
            for (col, from) in [
                ("ip", "ip"),
                ("asn", "asn"),
                ("tcp_rtt", "tcp_rtt"),
                ("lat_sum", "lat"),
                ("lon_sum", "lon"),
                ("pop", "pop"),
                ("country", "country"),
                ("label", "city"),
            ] {
                match r.get(from) {
                    None | Some(Value::Null) => {}
                    Some(Value::Number(n)) if col != "asn" => {
                        row.insert(col.into(), n.as_f64().unwrap().into());
                    }
                    Some(v) => {
                        row.insert(col.into(), v.clone());
                    }
                }
            }
        }
    }
    (want, totals)
}

#[test]
fn security_and_value_rows_match_a_brute_force_computation() {
    let rows = fixture_sv(0, 400);
    let out = read(&summary::write_summary(&[&batch(&rows)], BASE).unwrap());
    let (want, totals) = security_value_want(&rows, BASE * 1000);
    let groups = ["header_ip", "bot_ua", "tls_fp", "value", "proxy"];
    let got: Want = out
        .iter()
        .filter(|r| groups.contains(&r["bundle"].as_str().unwrap()))
        .map(|r| {
            let key = (
                r["bundle"].as_str().unwrap().to_owned(),
                r["field"].as_str().unwrap().to_owned(),
                r["value"].as_str().unwrap().to_owned(),
                r["bucket"].as_i64().unwrap(),
            );
            (key, r.clone())
        })
        .collect();
    assert_eq!(
        got.keys().collect::<Vec<_>>(),
        want.keys().collect::<Vec<_>>()
    );
    for (key, row) in &want {
        same_map(&got[key], row, &format!("{key:?}"));
    }
    for g in groups {
        assert!(got.keys().any(|k| k.0 == g), "{g} has rows");
    }
    let cache_classes: BTreeSet<&str> = got
        .keys()
        .filter(|k| k.0 == "value" && k.1 == "cache")
        .map(|k| k.2.as_str())
        .collect();
    assert_eq!(
        cache_classes,
        BTreeSet::from(["", "ERROR", "HIT", "MISS", "OTHER", "PASS", "SYNTH"])
    );
    let got_totals: BTreeMap<(String, String), i64> = bundle(&out, "dim_totals")
        .into_iter()
        .filter(|r| groups.contains(&r["value"].as_str().unwrap()))
        .map(|r| {
            assert_eq!(r["truncated"], false);
            (
                (
                    r["value"].as_str().unwrap().to_owned(),
                    r["field"].as_str().unwrap().to_owned(),
                ),
                exact_f64(&r["requests"]),
            )
        })
        .collect();
    assert_eq!(got_totals, totals);

    // Referral stems are an all_fields field, with the catalog fields' IP counts.
    let mut stems: BTreeMap<String, i64> = BTreeMap::new();
    for r in &rows {
        if let Some(stem) = summary::ref_stem(s(r, "ip"), s(r, "ua"), s(r, "referer")) {
            *stems.entry(stem).or_default() += 1;
        }
    }
    assert!(stems.len() >= 4, "{stems:?}");
    let got: BTreeMap<String, i64> = bundle(&out, "all_fields")
        .into_iter()
        .filter(|r| r["field"] == summary::REF_STEM)
        .map(|r| {
            (
                r["value"].as_str().unwrap().to_owned(),
                exact_f64(&r["count"]),
            )
        })
        .collect();
    assert_eq!(got, stems);
    let total = bundle(&out, "field_totals")
        .into_iter()
        .find(|r| r["field"] == summary::REF_STEM)
        .unwrap();
    assert_eq!(total["count"], stems.values().sum::<i64>() as f64);
}

#[test]
fn referral_stems_follow_the_raw_regexes() {
    let ip = Some("10.0.0.1");
    for (ua, referer, want) in [
        ("Mozilla", "https://www.example.com/a", Some("example")),
        ("Mozilla", "http://news.site.org/x", Some("news")),
        ("Mozilla", "-", None),
        ("Mozilla", "", None),
        ("ChatGPT-User/1.0", "", Some("chatgpt")),
        ("perplexity-user", "-", Some("perplexity")),
        ("Googlebot", "https://g.com/", None),
        ("HeadlessChrome", "https://g.com/", None),
        ("Mozilla", "https://www./", Some("www")),
        ("Mozilla", "HTTPS://Foo.Bar:443/", Some("foo")),
        ("Mozilla", "ftp://x https://y.z/", Some("y")),
        ("Mozilla", "https:///nohost http://late.io", Some("late")),
        ("x -user", "https://r.com", Some("r")),
        ("abc-userx", "", Some("abc")),
        ("a.b-externalfetcher", "", Some("b")),
        ("-user", "", None),
        ("Mozilla", "https://www.ex ample.com", Some("ex")),
        ("Mozilla", "https://wwwx.com", Some("wwwx")),
        ("Mozilla", "http://www.:8080", Some("www")),
        ("Mozilla", "no scheme here", None),
        ("MeinBot-User", "https://x.com", None),
    ] {
        assert_eq!(
            summary::ref_stem(ip, Some(ua), Some(referer)).as_deref(),
            want,
            "{ua:?} {referer:?}"
        );
    }
    for ip in [None, Some("")] {
        assert_eq!(
            summary::ref_stem(ip, Some("Mozilla"), Some("https://a.com")),
            None
        );
    }
    assert_eq!(
        summary::ref_stem(ip, None, Some("https://a.com")).as_deref(),
        Some("a")
    );
}

#[test]
fn security_and_value_groups_cut_to_their_top_k() {
    let header_k = summary::HEADER_IP_K as i64;
    let mut rows: Vec<Value> = (0..header_k + 20)
        .map(|n| {
            json!({
                "timestamp": iso(BASE * 1000 + n),
                "ip": format!("10.2.{}.{}", n / 256, n % 256),
                "req_header_bytes": 100 + n * 10,
                "rid": format!("r{n}"),
                "rtt_min": 5,
                "_bot_name": format!("bot{n:04}"),
            })
        })
        .collect();
    let extra = summary::SAMPLE_K as i64 + summary::VALUE_TOP_K as i64;
    rows.extend((0..extra).map(|n| {
        json!({
            "timestamp": iso(BASE * 1000 + n),
            "rid": format!("s{n}"),
            "rtt_min": 7,
            "_bot_name": if n < 50 { "bot0000".to_owned() } else { format!("bot{n:04}") },
        })
    }));
    let out = read(&summary::write_summary(&[&batch(&rows)], BASE).unwrap());

    let (ips, total) = group_rows(&out, "header_ip", "ip");
    assert_eq!(total["requests"], (header_k + 20) as f64);
    assert_eq!(total["truncated"], true);
    let kept: BTreeSet<i64> = ips
        .values()
        .map(|r| r["value_max"].as_i64().unwrap())
        .collect();
    assert_eq!(kept, (20..header_k + 20).map(|n| 100 + n * 10).collect());

    let (sample, total) = group_rows(&out, "proxy", "sample");
    assert_eq!(total["requests"], rows.len() as f64);
    assert_eq!(total["truncated"], true);
    let mut keys: Vec<i64> = rows.iter().map(|r| fnv(s(r, "rid").unwrap())).collect();
    keys.sort_unstable();
    keys.truncate(summary::SAMPLE_K);
    assert_eq!(
        sample.keys().cloned().collect::<Vec<_>>(),
        keys.iter().map(|k| format!("{k:019}")).collect::<Vec<_>>()
    );

    let bots: Vec<&Map<String, Value>> = bundle(&out, "value")
        .into_iter()
        .filter(|r| r["field"] == "bot_name")
        .collect();
    assert_eq!(bots.len(), summary::VALUE_TOP_K);
    assert_eq!(bots[0]["value"], "bot0000");
    let total = bundle(&out, "dim_totals")
        .into_iter()
        .find(|r| r["value"] == "value" && r["field"] == "bot_name")
        .unwrap();
    assert_eq!(total["requests"], rows.len() as f64);
    assert_eq!(total["truncated"], true);
}

#[test]
fn hll_matches_the_reference_vectors() {
    // Vectors from an independent Python HLL++ (p=12, sparse p'=25, fla's md5 hash and rank),
    // shared with frontend/lib/cloud-engine/dashboard/hll.test.ts.
    let sketch = |items: &mut dyn Iterator<Item = String>| {
        let mut h = Hll::default();
        items.for_each(|ip| h.add_hash(summary::hll_hash(&ip)));
        h
    };
    let one = sketch(&mut std::iter::once("192.0.2.1".to_owned()));
    assert_eq!(hex::encode(one.to_bytes()), "020c0001c5f6e48903");
    assert_eq!(one.count(), 1);

    let few = sketch(&mut (0..20).map(|i| format!("10.0.0.{i}")));
    let bytes = few.to_bytes();
    assert_eq!(bytes.len(), 85);
    assert_eq!(
        hex::encode(Md5::digest(&bytes)),
        "39c35cb9e9b2f005a5373f90038ca841"
    );
    assert_eq!(few.count(), 20);

    let many = sketch(&mut (0..2000).map(|i| format!("10.0.{}.{}", i / 256, i % 256)));
    let bytes = many.to_bytes();
    assert_eq!(bytes.len(), 3 + 4096);
    assert_eq!(
        &bytes[..12],
        &hex::decode("020c01030000010101000200").unwrap()[..]
    );
    assert_eq!(
        hex::encode(Md5::digest(&bytes)),
        "1c52cca58c4d6b0afa94b13423e57317"
    );
    assert_eq!(many.count(), 1977);

    let mut merged = Hll::from_bytes(&one.to_bytes()).unwrap();
    merged.merge(&many);
    let mut both = many.clone();
    both.add_hash(summary::hll_hash("192.0.2.1"));
    assert_eq!(merged.to_bytes(), both.to_bytes());
    assert!(Hll::from_bytes(&bytes[..4098]).is_none());
}

#[test]
fn summaries_are_reproducible_and_zstd_compressed() {
    let rows = fixture();
    let b = batch(&rows);
    let first = summary::write_summary(&[&b], BASE).unwrap();
    let again = summary::write_summary(&[&batch(&rows)], BASE).unwrap();
    assert_eq!(first, again);
    // A summary's row groups leave most columns null; only those skip the codec.
    for (bytes, plain_when_null) in [
        (first, true),
        (convert::write_parquet(&[&b]).unwrap(), false),
    ] {
        let open =
            || ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&bytes)).unwrap();
        for (i, group) in open().metadata().row_groups().iter().enumerate() {
            let rows = group.num_rows() as usize;
            let reader = open()
                .with_row_groups(vec![i])
                .with_batch_size(rows)
                .build();
            let values = reader.unwrap().next().unwrap().unwrap();
            for (column, array) in group.columns().iter().zip(values.columns()) {
                let expected = if plain_when_null && array.null_count() == rows {
                    Codec::UNCOMPRESSED
                } else {
                    Codec::ZSTD(ZstdLevel::try_new(1).unwrap())
                };
                assert_eq!(column.compression(), expected, "{}", column.column_path());
            }
        }
    }
    let key = summary::summary_key(
        &summary::summary_prefix("", "request"),
        BASE,
        BASE + WINDOW,
        "p1s0",
        400,
    );
    assert_eq!(
        key,
        "processed/summary/request/year=2027/month=01/day=15/hour=08/summary=1800000000-1800000300-p1s0-n400.parquet"
    );
}

#[test]
fn ins_url_counts_status_ge_500_and_classified_cache_outcomes() {
    let rows = vec![
        json!({"timestamp": iso(BASE * 1000), "url": "/a", "status": 503, "cache": "HIT"}),
        json!({"timestamp": iso(BASE * 1000 + 1), "url": "/a", "status": 600, "cache": "hit-stale"}),
        json!({"timestamp": iso(BASE * 1000 + 2), "url": "/a", "status": 200, "cache": "HIT-CLUSTER"}),
        json!({"timestamp": iso(BASE * 1000 + 3), "url": "/a", "status": 200, "cache": "MISS-CLUSTER"}),
        json!({"timestamp": iso(BASE * 1000 + 4), "url": "/a", "status": 200, "cache": "PASS-FOO"}),
        json!({"timestamp": iso(BASE * 1000 + 6), "url": "/a", "status": 200, "cache": "HIT-SYNTH"}),
        json!({"timestamp": iso(BASE * 1000 + 7), "url": "/a", "status": 200, "cache": "PASS-WAIT"}),
        json!({"timestamp": iso(BASE * 1000 + 5), "url": Value::Null, "status": 503, "cache": "HIT"}),
    ];
    let b = batch(&rows);
    let summary_rows = read(&summary::write_summary(&[&b], BASE).unwrap());
    let total = summary_rows
        .iter()
        .find(|r| r["bundle"] == "dim_totals" && r["field"] == "url" && r["value"] == "ins_url")
        .expect("ins_url dim_totals row");
    assert_eq!(total["requests"], 7.0);
    assert_eq!(total["truncated"], false);

    let url_rows: Vec<&Map<String, Value>> = summary_rows
        .iter()
        .filter(|r| r["bundle"] == "ins_url" && r["field"] == "url")
        .collect();
    assert_eq!(url_rows.len(), 1);
    let row = url_rows[0];
    assert_eq!(row["value"], "/a");
    assert_eq!(row["requests"], 7.0);
    assert_eq!(row["status_5xx"], 2.0);
    assert_eq!(row["hit_requests"], 3.0);
    assert_eq!(row["miss_requests"], 1.0);
    assert_eq!(row["pass_requests"], 1.0);
}

#[test]
fn ins_url_records_all_error_statuses_and_survives_compaction() {
    let rows = [200, 399, 400, 404, 500, 600]
        .into_iter()
        .enumerate()
        .map(|(i, status)| {
            json!({"timestamp": iso(BASE * 1000 + i as i64), "url": "/.env", "status": status})
        })
        .collect::<Vec<_>>();
    let summary = summary::write_summary(&[&batch(&rows)], BASE).unwrap();
    let hour = bundle::merge(&[&summary, &summary], BASE, bundle::Unit::Hour).unwrap();
    let day = bundle::merge(&[&hour], BASE, bundle::Unit::Day).unwrap();
    for (bytes, expected) in [(&summary, 4.0), (&hour, 8.0), (&day, 8.0)] {
        let rows = read(bytes);
        assert!(has_source_marker(&rows, "!probe_url:errors_v1"));
        let row = rows
            .iter()
            .find(|r| r["bundle"] == "ins_url" && r["value"] == "/.env")
            .unwrap();
        assert_eq!(row["errors"], expected);
    }
}

#[test]
fn ins_url_error_proof_is_lost_when_old_and_new_summaries_are_merged() {
    use arrow_array::{Array, RecordBatchReader, StringArray};
    use parquet::arrow::ArrowWriter;

    let rows = vec![json!({"timestamp": iso(BASE * 1000), "url": "/.env", "status": 404})];
    let current = summary::write_summary(&[&batch(&rows)], BASE).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(current.clone()))
        .unwrap()
        .build()
        .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), reader.schema(), None).unwrap();
    let mut removed = false;
    for batch in reader {
        let batch = batch.unwrap();
        let fields = batch
            .column_by_name("field")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let marker = (0..batch.num_rows())
            .find(|&i| fields.is_valid(i) && fields.value(i) == "!probe_url:errors_v1");
        if let Some(i) = marker {
            writer.write(&batch.slice(0, i)).unwrap();
            writer
                .write(&batch.slice(i + 1, batch.num_rows() - i - 1))
                .unwrap();
            removed = true;
        } else {
            writer.write(&batch).unwrap();
        }
    }
    assert!(removed);
    let legacy = writer.into_inner().unwrap();
    let hour = bundle::merge(&[&current, &legacy], BASE, bundle::Unit::Hour).unwrap();
    let day = bundle::merge(&[&hour], BASE, bundle::Unit::Day).unwrap();
    assert!(!has_source_marker(&read(&hour), "!probe_url:errors_v1"));
    assert!(!has_source_marker(&read(&day), "!probe_url:errors_v1"));
}

#[test]
fn ins_url_error_counts_follow_existing_sample_weights_without_certifying_sampling() {
    let rows = vec![
        json!({"timestamp": iso(BASE * 1000), "url": "/.env", "status": 404, "sample_prob": 0.1}),
        json!({"timestamp": iso(BASE * 1000 + 1), "url": "/.env", "status": 200, "sample_prob": 1.0}),
    ];
    let summary = read(&summary::write_summary(&[&batch(&rows)], BASE).unwrap());
    let row = summary
        .iter()
        .find(|r| r["bundle"] == "ins_url" && r["value"] == "/.env")
        .unwrap();
    assert_eq!(row["requests"], 11.0);
    assert_eq!(row["errors"], 10.0);
    assert!(!has_source_marker(&summary, "!sampling:unsampled_v2"));
}

#[test]
fn ins_url_error_counts_are_bounded_by_the_existing_url_cut() {
    let rows = (0..501)
        .map(|i| json!({"timestamp": iso(BASE * 1000 + i), "url": format!("/probe-{i}"), "status": 404}))
        .collect::<Vec<_>>();
    let summary = read(&summary::write_summary(&[&batch(&rows)], BASE).unwrap());
    let total = summary
        .iter()
        .find(|r| r["bundle"] == "dim_totals" && r["field"] == "url" && r["value"] == "ins_url")
        .unwrap();
    assert_eq!(total["truncated"], true);
    let urls: Vec<_> = summary
        .iter()
        .filter(|r| r["bundle"] == "ins_url")
        .collect();
    assert_eq!(urls.len(), 500);
    assert!(urls.iter().all(|row| row["errors"] == 1.0));
}

#[test]
fn ins_ip_counts_denied_auth_and_404_per_ip() {
    let rows = vec![
        json!({"timestamp": iso(BASE * 1000), "ip": "1.1.1.1", "url": "/LOGIN", "status": 401}),
        json!({"timestamp": iso(BASE * 1000 + 1), "ip": "1.1.1.1", "url": "/missing", "status": 404}),
        json!({"timestamp": iso(BASE * 1000 + 2), "ip": "2.2.2.2", "url": "/login", "status": 200}),
        json!({"timestamp": iso(BASE * 1000 + 3), "ip": "3.3.3.3", "url": "/x", "status": 403}),
        json!({"timestamp": iso(BASE * 1000 + 4), "ip": "4.4.4.4", "url": Value::Null, "status": 401}),
        json!({"timestamp": iso(BASE * 1000 + 5), "ip": "", "url": "/missing", "status": 404}),
        json!({"timestamp": iso(BASE * 1000 + 6), "ip": Value::Null, "url": "/missing", "status": 404}),
    ];
    let b = batch(&rows);
    let summary_rows = read(&summary::write_summary(&[&b], BASE).unwrap());
    let total = summary_rows
        .iter()
        .find(|r| r["bundle"] == "dim_totals" && r["field"] == "ip" && r["value"] == "ins_ip")
        .expect("ins_ip dim_totals row");
    assert_eq!(total["requests"], 2.0);
    assert_eq!(total["truncated"], false);

    let ip_rows: Vec<&Map<String, Value>> = summary_rows
        .iter()
        .filter(|r| r["bundle"] == "ins_ip" && r["field"] == "ip")
        .collect();
    assert_eq!(ip_rows.len(), 1);
    let row = ip_rows[0];
    assert_eq!(row["value"], "1.1.1.1");
    assert_eq!(row["requests"], 2.0);
    assert_eq!(row["errors"], 1.0);
    assert_eq!(row["count"], 1.0);
}

#[test]
fn ins_lat_keys_city_by_region_and_country() {
    let rows = vec![
        json!({"timestamp": iso(BASE * 1000), "city": "Springfield", "region": "IL", "country": "US", "pop": "ORD", "elapsed": 20_000}),
        json!({"timestamp": iso(BASE * 1000 + 1), "city": "Springfield", "region": "MO", "country": "US", "pop": "ORD", "elapsed": 40_000}),
        json!({"timestamp": iso(BASE * 1000 + 2), "city": "Springfield", "region": Value::Null, "country": Value::Null, "pop": "DFW", "elapsed": 30_000}),
        json!({"timestamp": iso(BASE * 1000 + 3), "city": "", "region": "IL", "country": "US", "pop": "", "elapsed": 50_000}),
        json!({"timestamp": iso(BASE * 1000 + 4), "city": Value::Null, "region": "IL", "country": "US", "pop": Value::Null, "elapsed": 60_000}),
    ];
    let b = batch(&rows);
    let summary_rows = read(&summary::write_summary(&[&b], BASE).unwrap());

    let city_total = summary_rows
        .iter()
        .find(|r| r["bundle"] == "dim_totals" && r["field"] == "city" && r["value"] == "ins_lat")
        .expect("ins_lat city dim_totals row");
    assert_eq!(city_total["requests"], 3.0);
    assert_eq!(city_total["truncated"], false);

    let city_rows: Vec<&Map<String, Value>> = summary_rows
        .iter()
        .filter(|r| r["bundle"] == "ins_lat" && r["field"] == "city")
        .collect();
    assert_eq!(city_rows.len(), 3);
    let keys: std::collections::BTreeSet<&str> = city_rows
        .iter()
        .map(|r| r["value"].as_str().unwrap())
        .collect();
    assert!(keys.contains(r#"["Springfield","IL","US"]"#));
    assert!(keys.contains(r#"["Springfield","MO","US"]"#));
    assert!(keys.contains(r#"["Springfield",null,null]"#));
    for r in &city_rows {
        assert_eq!(r["requests"], 1.0);
        assert_eq!(r["elapsed_count"], 1.0);
    }

    let pop_total = summary_rows
        .iter()
        .find(|r| r["bundle"] == "dim_totals" && r["field"] == "pop" && r["value"] == "ins_lat")
        .expect("ins_lat pop dim_totals row");
    assert_eq!(pop_total["requests"], 3.0);
    assert_eq!(pop_total["truncated"], false);

    let pop_rows: Vec<&Map<String, Value>> = summary_rows
        .iter()
        .filter(|r| r["bundle"] == "ins_lat" && r["field"] == "pop")
        .collect();
    assert_eq!(pop_rows.len(), 2);
    let ord = pop_rows.iter().find(|r| r["value"] == "ORD").unwrap();
    assert_eq!(ord["requests"], 2.0);
    assert_eq!(ord["elapsed_count"], 2.0);
    let dfw = pop_rows.iter().find(|r| r["value"] == "DFW").unwrap();
    assert_eq!(dfw["requests"], 1.0);
    assert_eq!(dfw["elapsed_count"], 1.0);
}

#[test]
fn ins_asn_counts_proxy_and_hosting() {
    let rows = vec![
        json!({"timestamp": iso(BASE * 1000), "asn": 15169, "p_type": "hosting"}),
        json!({"timestamp": iso(BASE * 1000 + 1), "asn": 15169, "p_type": "HOSTING"}),
        json!({"timestamp": iso(BASE * 1000 + 2), "asn": 15169, "p_type": ""}),
        json!({"timestamp": iso(BASE * 1000 + 3), "asn": 15169, "p_type": Value::Null}),
        json!({"timestamp": iso(BASE * 1000 + 4), "asn": 13335, "p_type": ""}),
        json!({"timestamp": iso(BASE * 1000 + 5), "asn": Value::Null, "p_type": "hosting"}),
    ];
    let b = batch(&rows);
    let summary_rows = read(&summary::write_summary(&[&b], BASE).unwrap());
    let total = summary_rows
        .iter()
        .find(|r| r["bundle"] == "dim_totals" && r["field"] == "asn" && r["value"] == "ins_asn")
        .expect("ins_asn dim_totals row");
    assert_eq!(total["requests"], 2.0);
    assert_eq!(total["truncated"], false);

    let asn_rows: Vec<&Map<String, Value>> = summary_rows
        .iter()
        .filter(|r| r["bundle"] == "ins_asn" && r["field"] == "asn")
        .collect();
    assert_eq!(asn_rows.len(), 1);
    let row = asn_rows[0];
    assert_eq!(row["value"], "15169");
    assert_eq!(row["requests"], 2.0);
    assert_eq!(row["count"], 1.0);
}

#[test]
fn filtered_rollups_counts_low_card_filters() {
    let rows = vec![
        json!({
            "timestamp": iso(BASE * 1000),
            "status": 200,
            "cache": "HIT",
            "pop": "IAD",
            "country": "US",
            "proto": "HTTP/2",
            "method": "GET",
            "content_type": "Application/JSON; charset=utf-8",
            "edge": true,
            "resp_bytes": 1000,
            "ttfb": 0.010,
            "elapsed": 25_000,
            "tcp_rtt": 12_000,
            "ottfb": 5_000,
            "ottlb": 8_000,
            "ost": 200,
        }),
        json!({
            "timestamp": iso(BASE * 1000 + 1000),
            "status": 503,
            "cache": "MISS",
            "pop": "LHR",
            "country": "GB",
            "proto": "HTTP/1.1",
            "method": "POST",
            "content_type": "text/html",
            "edge": false,
            "resp_bytes": 500,
            "ttfb": 0.050,
            "elapsed": 80_000,
            "tcp_rtt": 30_000,
            "ottfb": 40_000,
            "ottlb": 60_000,
            "ost": 502,
        }),
    ];
    let b = custom_batch(&rows, &[("content_type", convert::Kind::Utf8)]);
    let summary_rows = read(&summary::write_summary(&[&b], BASE).unwrap());

    for field in summary::FILTERED_ROLLUP_FIELDS {
        let total = summary_rows
            .iter()
            .find(|r| {
                r["bundle"] == "dim_totals"
                    && r["field"] == field
                    && r["value"] == "filtered_rollups"
            })
            .unwrap_or_else(|| panic!("missing filtered_rollups dim_totals for {field}"));
        assert_eq!(total["requests"], 2.0);
        assert_eq!(total["truncated"], false);
    }

    let ct_json = summary_rows
        .iter()
        .find(|r| {
            r["bundle"] == "filtered_rollups"
                && r["field"] == "content_type"
                && r["value"] == "json"
        })
        .expect("normalized content_type row");
    assert_eq!(ct_json["requests"], 1.0);
    assert_eq!(ct_json["count"], 1.0);
    assert_eq!(ct_json["hit_requests"], 1.0);
    assert_eq!(ct_json["cache_hits"], 1.0);
    assert_eq!(ct_json["miss_requests"], 0.0);
    assert_eq!(ct_json["resp_bytes_sum"], 1000.0);
    assert_eq!(ct_json["ost_total_count"], 1.0);
    assert_eq!(ct_json["ost_5xx_count"], 0.0);
    assert!(hist_cell(ct_json, "ttfb_hist").is_some());
    assert!(hist_cell(ct_json, "elapsed_hist").is_some());
    assert!(hist_cell(ct_json, "rtt_hist").is_some());
    assert!(hist_cell(ct_json, "ottfb_hist").is_some());
    assert!(hist_cell(ct_json, "ottlb_hist").is_some());

    let edge_false = summary_rows
        .iter()
        .find(|r| {
            r["bundle"] == "filtered_rollups" && r["field"] == "edge" && r["value"] == "false"
        })
        .expect("edge=false row");
    assert_eq!(edge_false["requests"], 1.0);
    assert_eq!(edge_false["errors"], 1.0);
    assert_eq!(edge_false["status_5xx"], 1.0);
    assert_eq!(edge_false["miss_requests"], 1.0);
    assert_eq!(edge_false["ost_5xx_count"], 1.0);

    // Truncation test: 20 distinct methods > cap 16 -> truncated = true
    let many: Vec<Value> = (0..20)
        .map(|i| json!({"timestamp": iso(BASE * 1000 + i), "method": format!("M{i:02}")}))
        .collect();
    let mb = batch(&many);
    let mrows = read(&summary::write_summary(&[&mb], BASE).unwrap());
    let mtotal = mrows
        .iter()
        .find(|r| {
            r["bundle"] == "dim_totals"
                && r["field"] == "method"
                && r["value"] == "filtered_rollups"
        })
        .expect("method dim_totals");
    assert_eq!(mtotal["requests"], 20.0);
    assert_eq!(mtotal["truncated"], true);
    let kept = mrows
        .iter()
        .filter(|r| r["bundle"] == "filtered_rollups" && r["field"] == "method")
        .count();
    assert_eq!(kept, 16);
}

#[test]
fn shield_routes_join_edge_rid_to_shield_prid_within_a_window() {
    let rows = vec![
        // One edge row joined to two shield rows (many-to-many), one with negative delta.
        json!({"timestamp": iso(BASE * 1000), "edge": true, "rid": "r1", "pop": "EWR", "ottfb": 50_000}),
        json!({"timestamp": iso(BASE * 1000 + 1), "edge": false, "prid": "r1", "pop": "IAD", "ottfb": 20_000}),
        json!({"timestamp": iso(BASE * 1000 + 2), "edge": false, "prid": "r1", "pop": "ORD", "ottfb": 60_000}),
        // Shield row with no edge.
        json!({"timestamp": iso(BASE * 1000 + 3), "edge": false, "prid": "r_orphan", "pop": "IAD", "ottfb": 10_000}),
        // ttfb-only rows (seconds -> *1e6 fallback).
        json!({"timestamp": iso(BASE * 1000 + 4), "edge": true, "rid": "r2", "pop": "LHR", "ttfb": 0.080}),
        json!({"timestamp": iso(BASE * 1000 + 5), "edge": false, "prid": "r2", "pop": "AMS", "ttfb": 0.030}),
    ];
    let b = batch(&rows);
    let summary_rows = read(&summary::write_summary(&[&b], BASE).unwrap());
    let total = summary_rows
        .iter()
        .find(|r| {
            r["bundle"] == "dim_totals" && r["field"] == "route" && r["value"] == "shield_routes"
        })
        .expect("shield_routes dim_totals row");
    assert_eq!(total["requests"], 3.0);
    assert_eq!(total["truncated"], false);

    let route_rows: Vec<&Map<String, Value>> = summary_rows
        .iter()
        .filter(|r| r["bundle"] == "shield_routes" && r["field"] == "route")
        .collect();
    assert_eq!(route_rows.len(), 3);

    let ewr_iad = route_rows
        .iter()
        .find(|r| r["value"] == "[\"EWR\",\"IAD\"]")
        .unwrap();
    assert_eq!(ewr_iad["requests"], 1.0);
    assert_eq!(ewr_iad["errors"], 0.0);
    let h = hist_cell(ewr_iad, "overhead_hist").unwrap();
    assert_eq!((h.min, h.max, h.count()), (30_000, 30_000, 1));

    let ewr_ord = route_rows
        .iter()
        .find(|r| r["value"] == "[\"EWR\",\"ORD\"]")
        .unwrap();
    assert_eq!(ewr_ord["requests"], 1.0);
    assert_eq!(ewr_ord["errors"], 1.0);
    let h = hist_cell(ewr_ord, "overhead_hist").unwrap();
    assert_eq!((h.min, h.max, h.count()), (-10_000, -10_000, 1));

    let lhr_ams = route_rows
        .iter()
        .find(|r| r["value"] == "[\"LHR\",\"AMS\"]")
        .unwrap();
    assert_eq!(lhr_ams["requests"], 1.0);
    assert_eq!(lhr_ams["errors"], 0.0);
    let h = hist_cell(lhr_ams, "overhead_hist").unwrap();
    assert_eq!((h.min, h.max, h.count()), (50_000, 50_000, 1));
}

#[test]
fn ins_ip_win_and_ja_sketches_round_trip_and_merge_across_bundles() {
    use fastly_log_analytics::ingest::bundle::{self, Unit};

    let hll_count = |row: &Map<String, Value>, col: &str| -> u64 {
        let raw = hex::decode(row[col].as_str().expect(col)).unwrap();
        Hll::from_bytes(&raw).expect("valid hll").count()
    };

    let rows_a = vec![
        json!({"timestamp": iso(BASE * 1000), "ip": "1.1.1.1", "url": "/LOGIN", "status": 401, "ja4": "fp1", "ja3": "j1"}),
        json!({"timestamp": iso(BASE * 1000 + 1), "ip": "1.1.1.1", "url": "/LOGIN", "status": 403, "ja4": "fp1", "ja3": "j1"}),
        json!({"timestamp": iso(BASE * 1000 + 2), "ip": "1.1.1.1", "url": "/login-v2", "status": 200, "ja4": "fp1", "ja3": "j1"}),
        json!({"timestamp": iso(BASE * 1000 + 3), "ip": "1.1.1.1", "url": "/miss-a", "status": 404, "ja4": "fp1", "ja3": "j1"}),
        json!({"timestamp": iso(BASE * 1000 + 4), "ip": "1.1.1.1", "url": "/miss-a", "status": 404, "ja4": "fp1", "ja3": "j1"}),
        json!({"timestamp": iso(BASE * 1000 + 5), "ip": "1.1.1.1", "url": "/miss-b", "status": 404, "ja4": "fp1", "ja3": "j1"}),
        json!({"timestamp": iso(BASE * 1000 + 6), "ip": "1.1.1.1", "url": "/ok", "status": 200, "ja4": "fp1", "ja3": "j1"}),
        json!({"timestamp": iso(BASE * 1000 + 7), "ip": "2.2.2.2", "url": "/ok", "status": 200, "ja4": "fp1", "ja3": "j1"}),
        json!({"timestamp": iso(BASE * 1000 + 8), "ip": "3.3.3.3", "url": "/oauth", "status": 401, "ja4": "fp2"}),
        json!({"timestamp": iso(BASE * 1000 + 9), "ip": "3.3.3.3", "url": "/home", "status": 200, "ja4": "fp2"}),
    ];
    let rows_b = vec![
        json!({"timestamp": iso((BASE + 300) * 1000), "ip": "1.1.1.1", "url": "/signin", "status": 403, "ja4": "fp1", "ja3": "j1"}),
        json!({"timestamp": iso((BASE + 300) * 1000 + 1), "ip": "1.1.1.1", "url": "/miss-c", "status": 404, "ja4": "fp1", "ja3": "j1"}),
        json!({"timestamp": iso((BASE + 300) * 1000 + 2), "ip": "4.4.4.4", "url": "/ok", "status": 200, "ja4": "fp1", "ja3": "j1"}),
    ];
    let wa = summary::write_summary(&[&batch(&rows_a)], BASE).unwrap();
    let wb = summary::write_summary(&[&batch(&rows_b)], BASE + 300).unwrap();

    let summary_rows = read(&wa);
    let win_total = summary_rows
        .iter()
        .find(|r| r["bundle"] == "dim_totals" && r["field"] == "ip_win" && r["value"] == "ins_ip")
        .expect("ins_ip/ip_win dim_totals row");
    // `ins_ip/ip_win` drops benign IPs (no 401/403 denials or 404s), so 2.2.2.2 is omitted.
    assert_eq!(win_total["requests"], 9.0);
    assert_eq!(win_total["truncated"], false);

    let win_rows: BTreeMap<String, &Map<String, Value>> = summary_rows
        .iter()
        .filter(|r| r["bundle"] == "ins_ip" && r["field"] == "ip_win")
        .map(|r| (r["value"].as_str().unwrap().to_owned(), r))
        .collect();
    assert_eq!(win_rows.len(), 2);
    assert!(!win_rows.contains_key("2.2.2.2"));
    let r1 = win_rows["1.1.1.1"];
    assert_eq!(r1["requests"], 5.0);
    assert_eq!(r1["errors"], 2.0);
    assert_eq!(r1["count"], 3.0);
    assert_eq!(r1["auth_attempts"], 3.0);
    assert_eq!(r1["ip_total_reqs"], 7.0);
    assert_eq!(hll_count(r1, "auth_path_sketch"), 2);
    assert_eq!(hll_count(r1, "not_found_path_sketch"), 2);

    let r3 = win_rows["3.3.3.3"];
    assert_eq!(r3["requests"], 1.0);
    assert_eq!(r3["errors"], 1.0);
    assert_eq!(r3["count"], 0.0);
    assert_eq!(r3["auth_attempts"], 1.0);
    assert_eq!(r3["ip_total_reqs"], 2.0);

    assert!(summary_rows
        .iter()
        .any(|r| r["bundle"] == "field_ip_totals" && r["field"] == "ja4"));
    assert!(summary_rows
        .iter()
        .any(|r| r["bundle"] == "field_ip_totals" && r["field"] == "ja3"));
    let ja4_fp1 = summary_rows
        .iter()
        .find(|r| r["bundle"] == "all_fields_ip" && r["field"] == "ja4" && r["value"] == "fp1")
        .expect("ja4 all_fields_ip row");
    assert_eq!(hll_count(ja4_fp1, "ip_sketch"), 2);

    let hour = bundle::merge(&[wa.as_slice(), wb.as_slice()], BASE, Unit::Hour).unwrap();
    let day = bundle::merge(&[hour.as_slice()], BASE, Unit::Day).unwrap();
    let day_rows = read(&day);
    let day_r1 = day_rows
        .iter()
        .find(|r| r["bundle"] == "ins_ip" && r["field"] == "ip_win" && r["value"] == "1.1.1.1")
        .expect("merged ip_win row");
    assert_eq!(day_r1["requests"], 7.0);
    assert_eq!(day_r1["errors"], 3.0);
    assert_eq!(day_r1["count"], 4.0);
    assert_eq!(day_r1["auth_attempts"], 4.0);
    assert_eq!(day_r1["ip_total_reqs"], 9.0);
    assert_eq!(hll_count(day_r1, "auth_path_sketch"), 3);
    assert_eq!(hll_count(day_r1, "not_found_path_sketch"), 3);

    let day_fp1 = day_rows
        .iter()
        .find(|r| r["bundle"] == "all_fields_ip" && r["field"] == "ja4" && r["value"] == "fp1")
        .expect("merged ja4 row");
    assert_eq!(hll_count(day_fp1, "ip_sketch"), 3);
}

#[test]
fn unified_filter_slices_align_status_between_filtered_rollups_and_pivot_slices() {
    let rows = vec![
        json!({"timestamp": iso(BASE * 1000), "status": 200, "cache": "HIT", "method": "GET", "edge": true}),
        json!({"timestamp": iso(BASE * 1000 + 1000), "status": 200, "cache": "HIT", "method": "GET", "edge": true}),
        json!({"timestamp": iso(BASE * 1000 + 2000), "status": 503, "cache": "MISS", "method": "POST", "edge": false}),
    ];
    let out = read(&summary::write_summary(&[&batch(&rows)], BASE).unwrap());

    for status in ["200", "503"] {
        let fr = out
            .iter()
            .find(|r| {
                r["bundle"] == "filtered_rollups" && r["field"] == "status" && r["value"] == status
            })
            .unwrap();
        let so = out
            .iter()
            .find(|r| {
                r["bundle"] == "slice_overview"
                    && r["pivot"] == "status"
                    && r["pivot_value"] == status
            })
            .unwrap();
        assert_eq!(fr["requests"], so["requests"]);
    }
    let pt = out
        .iter()
        .find(|r| r["bundle"] == "pivot_totals" && r["pivot"] == "status")
        .unwrap();
    let dt = out
        .iter()
        .find(|r| {
            r["bundle"] == "dim_totals"
                && r["field"] == "status"
                && r["value"] == "filtered_rollups"
        })
        .unwrap();
    assert_eq!(pt["count"], dt["requests"]);
}

#[test]
fn p2_5_insights_fields_round_trip_and_merge_across_hour_and_day_bundles() {
    let hll_count = |row: &Map<String, Value>, col: &str| -> u64 {
        let raw = hex::decode(row[col].as_str().expect(col)).unwrap();
        Hll::from_bytes(&raw).expect("valid hll").count()
    };
    let rows_a = vec![
        json!({
            "timestamp": iso(BASE * 1000),
            "ip": "1.1.1.1",
            "url": "/.env",
            "ua": "Mozilla/5.0 Chrome/120.0.0.0 Safari/537.36",
            "ja4": "fp_res",
            "ja3": "j3_res",
            "asn": 15169,
            "country": "US",
            "metro": 501,
            "tcp_rtt": 45_000,
            "delivery_rate": 2_000_000,
            "c_type": "residential",
            "c_speed": "broadband",
            "conn_requests": 120,
            "edge_sid": "s1",
        }),
        json!({
            "timestamp": iso((BASE + 120) * 1000),
            "ip": "1.1.1.1",
            "url": "/a/b/c",
            "referer": "",
            "ua": "Mozilla/5.0 Chrome/120.0.0.0 Safari/537.36",
            "ja4": "fp_res",
            "ja3": "j3_res",
            "asn": 13335,
            "country": "US",
            "metro": 501,
            "tcp_rtt": 55_000,
            "delivery_rate": 4_000_000,
            "c_type": "cellular",
            "c_speed": "mobile",
            "conn_requests": 300,
            "edge_sid": "s2",
        }),
    ];
    let rows_b = vec![json!({
        "timestamp": iso((BASE + 60) * 1000),
        "ip": "2.2.2.2",
        "url": "/wp-login.php",
        "ua": "Mozilla/5.0 Chrome/120.0.0.0 Safari/537.36",
        "ja4": "fp_res",
        "asn": 7018,
        "p_type": "hosting",
        "edge_sid": "s3",
    })];
    let wa = summary::write_summary(
        &[&custom_batch(&rows_a, &[("edge_sid", convert::Kind::Utf8)])],
        BASE,
    )
    .unwrap();
    let wb = summary::write_summary(
        &[&custom_batch(&rows_b, &[("edge_sid", convert::Kind::Utf8)])],
        BASE + 60,
    )
    .unwrap();
    let hour = fastly_log_analytics::ingest::bundle::merge(
        &[wa.as_slice(), wb.as_slice()],
        BASE,
        fastly_log_analytics::ingest::bundle::Unit::Hour,
    )
    .unwrap();
    let day = fastly_log_analytics::ingest::bundle::merge(
        &[hour.as_slice()],
        BASE,
        fastly_log_analytics::ingest::bundle::Unit::Day,
    )
    .unwrap();
    let day_rows = read(&day);

    for (group, field) in [
        ("ins_ip", "stale_browser"),
        ("ins_ip", "ip_ls"),
        ("ins_ip", "ip_odc"),
        ("ins_ip", "ip_ca"),
        ("ins_ip", "ip_sh"),
        ("ins_ip", "rfd_ja4"),
        ("ins_ip", "rfd_ja3"),
        ("ins_lat", "metro_dr"),
        ("ins_lat", "asn_metro"),
        ("ins_asn", "c_type_mix"),
    ] {
        assert!(
            day_rows
                .iter()
                .any(|r| r["bundle"] == "dim_totals" && r["field"] == field && r["value"] == group),
            "missing dim_totals presence mark for {group}/{field}"
        );
    }

    let sb = day_rows
        .iter()
        .find(|r| {
            r["bundle"] == "ins_ip" && r["field"] == "stale_browser" && r["value"] == "Chrome 120"
        })
        .unwrap();
    assert_eq!(sb["requests"], 3.0);
    assert_eq!(hll_count(sb, "auth_path_sketch"), 2);

    let ls = day_rows
        .iter()
        .find(|r| r["bundle"] == "ins_ip" && r["field"] == "ip_ls" && r["value"] == "1.1.1.1")
        .unwrap();
    assert_eq!(ls["requests"], 1.0);
    assert_eq!(hll_count(ls, "auth_path_sketch"), 1);
    let ls_hist = hist_cell(ls, "elapsed_hist").unwrap();
    assert_eq!(ls_hist.min, BASE);
    assert_eq!(ls_hist.max, BASE);

    let odc = day_rows
        .iter()
        .find(|r| r["bundle"] == "ins_ip" && r["field"] == "ip_odc" && r["value"] == "1.1.1.1")
        .unwrap();
    assert_eq!(odc["requests"], 1.0);
    assert_eq!(hll_count(odc, "auth_path_sketch"), 1);

    let ca = day_rows
        .iter()
        .find(|r| r["bundle"] == "ins_ip" && r["field"] == "ip_ca" && r["value"] == "1.1.1.1")
        .unwrap();
    assert_eq!(ca["requests"], 2.0);
    assert_eq!(ca["elapsed_sum"], 420.0);
    assert_eq!(hist_cell(ca, "elapsed_hist").unwrap().max, 300);

    let sh = day_rows
        .iter()
        .find(|r| r["bundle"] == "ins_ip" && r["field"] == "ip_sh" && r["value"] == "1.1.1.1")
        .unwrap();
    assert_eq!(sh["requests"], 2.0);
    assert_eq!(hll_count(sh, "auth_path_sketch"), 2);

    // rfd_ja4 excludes p_type == "hosting" (row from 2.2.2.2).
    let rfd = day_rows
        .iter()
        .find(|r| r["bundle"] == "ins_ip" && r["field"] == "rfd_ja4" && r["value"] == "fp_res")
        .unwrap();
    assert_eq!(rfd["requests"], 2.0);
    assert_eq!(hll_count(rfd, "auth_path_sketch"), 1);
    assert_eq!(hll_count(rfd, "not_found_path_sketch"), 2);

    let metro = day_rows
        .iter()
        .find(|r| r["bundle"] == "ins_lat" && r["field"] == "metro_dr" && r["value"] == "501")
        .unwrap();
    assert_eq!(metro["requests"], 2.0);
    assert_eq!(metro["elapsed_count"], 2.0);

    let asn_m = day_rows
        .iter()
        .find(|r| {
            r["bundle"] == "ins_lat" && r["field"] == "asn_metro" && r["value"] == "[15169,501]"
        })
        .unwrap();
    assert_eq!(asn_m["requests"], 1.0);
    assert_eq!(hist_cell(asn_m, "elapsed_hist").unwrap().min, 45_000);

    let ct = day_rows
        .iter()
        .find(|r| {
            r["bundle"] == "ins_asn"
                && r["field"] == "c_type_mix"
                && r["value"] == r#"["residential","broadband"]"#
        })
        .unwrap();
    assert_eq!(ct["requests"], 1.0);
}

#[test]
fn stale_browser_preserves_leading_zero_major_and_emits_exact_marker() {
    let rows_data = vec![
        json!({
            "timestamp": iso(BASE * 1000),
            "ip": "1.1.1.1",
            "ua": "Mozilla/5.0 Chrome/01.0.0.0 Safari/537.36",
        }),
        json!({
            "timestamp": iso((BASE + 10) * 1000),
            "ip": "2.2.2.2",
            "ua": "Mozilla/5.0 Chrome/1.0.0.0 Safari/537.36",
        }),
    ];
    let w = summary::write_summary(&[&batch(&rows_data)], BASE).unwrap();
    let rows = read(&w);

    assert!(
        rows.iter().any(|r| {
            r["bundle"] == "dim_totals"
                && r["field"] == "!stale_browser:exact_v1"
                && r["value"] == "ins_source"
        }),
        "missing ins_source/!stale_browser:exact_v1 marker"
    );

    let c01 = rows
        .iter()
        .find(|r| {
            r["bundle"] == "ins_ip" && r["field"] == "stale_browser" && r["value"] == "Chrome 01"
        })
        .expect("Chrome 01 must remain separate from Chrome 1");
    assert_eq!(c01["requests"], 1.0);

    let c1 = rows
        .iter()
        .find(|r| {
            r["bundle"] == "ins_ip" && r["field"] == "stale_browser" && r["value"] == "Chrome 1"
        })
        .expect("Chrome 1 must remain separate from Chrome 01");
    assert_eq!(c1["requests"], 1.0);
}

#[test]
fn complete_source_coverage_pcr_ip_rsa_and_fp_cov_round_trip_and_merge() {
    use fastly_log_analytics::ingest::bundle::{self, Unit};

    let marker = source_marker(None);
    let rows_a = vec![
        json!({
            "timestamp": iso(BASE * 1000),
            "url": "/static/app.js",
            "status": 200,
            "resp_bytes": 2048,
            "resp_header_content_encoding": "",
            "ip": "1.1.1.1",
            "req_header_bytes": 16384,
            "ja4": "fp1",
            "ja3": "j1",
            "_fla_source_fields_v1": marker,
        }),
        json!({
            "timestamp": iso(BASE * 1000 + 1),
            "url": "/static/app.js",
            "status": 200,
            "resp_bytes": 2048,
            "resp_header_content_encoding": "gzip",
            "ip": "1.1.1.1",
            "req_header_bytes": 8192,
            "ja4": "fp1",
            "ja3": "j1",
            "_fla_source_fields_v1": marker,
        }),
        json!({
            "timestamp": iso(BASE * 1000 + 2),
            "url": "/api/data",
            "status": 200,
            "resp_bytes": 2048,
            "resp_header_content_encoding": "",
            "ip": "2.2.2.2",
            "req_header_bytes": 512,
            "ja4": "fp2",
            "_fla_source_fields_v1": marker,
        }),
        json!({
            "timestamp": iso(BASE * 1000 + 3),
            "url": "/static/app.js",
            "status": 304,
            "resp_bytes": 4096,
            "resp_header_content_encoding": "",
            "ip": "2.2.2.2",
            "req_header_bytes": 512,
            "_fla_source_fields_v1": marker,
        }),
        json!({
            "timestamp": iso(BASE * 1000 + 4),
            "url": "/static/app.js",
            "status": 200,
            "resp_bytes": 512,
            "resp_header_content_encoding": "",
            "ip": "2.2.2.2",
            "req_header_bytes": 512,
            "_fla_source_fields_v1": marker,
        }),
    ];
    let rows_b_unmarked = vec![json!({
        "timestamp": iso((BASE + 300) * 1000),
        "url": "/static/app.js",
        "status": 200,
        "resp_bytes": 2048,
        "resp_header_content_encoding": "br",
        "ip": "1.1.1.1",
        "req_header_bytes": 4096,
        "ja4": "fp1",
    })];
    let wa = summary::write_summary(&[&batch(&rows_a)], BASE).unwrap();
    let wb = summary::write_summary(&[&batch(&rows_b_unmarked)], BASE + 300).unwrap();

    let rows_wa = read(&wa);
    assert!(
        has_source_marker(&rows_wa, "!source_coverage:complete_v1"),
        "expected ins_source/!source_coverage:complete_v1 when all rows carry _fla_source_fields_v1"
    );
    let rows_wb = read(&wb);
    assert!(
        !has_source_marker(&rows_wb, "!source_coverage:complete_v1"),
        "must omit !source_coverage:complete_v1 when any row lacks _fla_source_fields_v1"
    );

    let pcr = rows_wa
        .iter()
        .find(|r| r["bundle"] == "ins_url" && r["field"] == "pcr" && r["value"] == "/static/app.js")
        .expect("ins_url/pcr row for /static/app.js");
    assert_eq!(pcr["requests"], 2.0);
    assert_eq!(pcr["count"], 1.0);
    assert!(rows_wa
        .iter()
        .all(|r| !(r["bundle"] == "ins_url" && r["field"] == "pcr" && r["value"] == "/api/data")));

    let rsa = rows_wa
        .iter()
        .find(|r| r["bundle"] == "ins_ip" && r["field"] == "ip_rsa" && r["value"] == "1.1.1.1")
        .expect("ins_ip/ip_rsa row for 1.1.1.1");
    assert_eq!(rsa["requests"], 2.0);
    assert_eq!(rsa["count"], 2.0);
    assert_eq!(rsa["elapsed_sum"], 24576.0);

    let fp_ja4 = rows_wa
        .iter()
        .find(|r| r["bundle"] == "ins_ip" && r["field"] == "fp_cov" && r["value"] == "ja4")
        .expect("ins_ip/fp_cov ja4 row");
    assert_eq!(fp_ja4["requests"], 3.0);
    let fp_ja3 = rows_wa
        .iter()
        .find(|r| r["bundle"] == "ins_ip" && r["field"] == "fp_cov" && r["value"] == "ja3")
        .expect("ins_ip/fp_cov ja3 row");
    assert_eq!(fp_ja3["requests"], 2.0);

    let day_mixed = bundle::merge(
        &[wa.as_slice(), wb.as_slice()],
        BASE - (BASE % 86_400),
        Unit::Day,
    )
    .unwrap();
    let mixed_rows = read(&day_mixed);
    assert!(
        !has_source_marker(&mixed_rows, "!source_coverage:complete_v1"),
        "bundle merge must intersect !source_coverage:complete_v1 across summaries"
    );
    let merged_pcr = mixed_rows
        .iter()
        .find(|r| r["bundle"] == "ins_url" && r["field"] == "pcr" && r["value"] == "/static/app.js")
        .unwrap();
    assert_eq!(merged_pcr["requests"], 3.0);
    assert_eq!(merged_pcr["count"], 1.0);
    let merged_rsa = mixed_rows
        .iter()
        .find(|r| r["bundle"] == "ins_ip" && r["field"] == "ip_rsa" && r["value"] == "1.1.1.1")
        .unwrap();
    assert_eq!(merged_rsa["requests"], 3.0);
    assert_eq!(merged_rsa["elapsed_sum"], 28672.0);
}
