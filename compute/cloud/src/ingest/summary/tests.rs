use super::accumulators::{top_urls, UrlAgg};
use super::schema::{
    fields, fields_from_catalog, ip_sketch_fields, DEFAULT_FIELDS, DEFAULT_IP_SKETCH_FIELDS,
    SUMMARY_VERSION, URL_K,
};
use super::writer::{
    asset_path, encoding_compressed, encoding_norm, sample_key, url_asset_type, url_compressible,
    verified_bots, write_summary,
};
use super::SpaceSaving;
use crate::ingest::arrow::{cell, col};
use crate::ingest::convert::{self, FastMap};
use crate::ingest::hist;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMillisecondArray,
};
use std::{borrow::Cow, collections::BTreeMap, sync::Arc};

#[test]
fn default_summary_field_lists_match_catalog() {
    let cat = crate::catalog::data();
    let expected_fields: Vec<&str> = cat["summary_fields"]
        .as_array()
        .expect("catalog.json summary_fields")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    let expected_sketches: Vec<&str> = cat["ip_sketch_fields"]
        .as_array()
        .expect("catalog.json ip_sketch_fields")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(!expected_fields.is_empty());
    assert!(!expected_sketches.is_empty());
    let legacy_fields: Vec<_> = fields()
        .iter()
        .copied()
        .filter(|field| cat["categorical_rollups"].get(*field).is_none())
        .collect();
    assert_eq!(legacy_fields, expected_fields);
    for (field, recipe) in cat["categorical_rollups"].as_object().unwrap() {
        let position = recipe["position"].as_u64().unwrap() as usize;
        assert_eq!(fields()[position], field);
    }
    assert_eq!(ip_sketch_fields(), expected_sketches.as_slice());
    for f in DEFAULT_FIELDS {
        assert!(
            fields().contains(f),
            "DEFAULT_FIELDS entry {f} missing from catalog summary_fields"
        );
    }
    for f in DEFAULT_IP_SKETCH_FIELDS {
        assert!(
            ip_sketch_fields().contains(f),
            "DEFAULT_IP_SKETCH_FIELDS entry {f} missing from catalog ip_sketch_fields"
        );
    }
}

/// The browser residuals' `sample` keys are merged with these and the smallest kept, so both
/// must hash onto the same `[0, 2^63)` scale; `frontend` reads the same vectors.
#[test]
fn sample_keys_match_the_shared_browser_vectors() {
    let vectors: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("../../../tests/fixtures/sample_keys.json")).unwrap();
    assert!(!vectors.is_empty());
    for v in &vectors {
        let input = format!(
            "{}|{}|{}",
            v["ts_ms"].as_i64().unwrap(),
            v["url"].as_str().unwrap_or(""),
            v["row"].as_u64().unwrap()
        );
        let expected: i64 = v["key"].as_str().unwrap().parse().unwrap();
        assert!(expected >= 0, "{input}");
        assert_eq!(
            sample_key(Some(&input), 0, None, None, 0),
            expected,
            "{input}"
        );
    }
}

#[test]
fn categorical_plan_does_not_infer_support_from_legacy_field_flags() {
    for change in [
        serde_json::json!({"version": 2}),
        serde_json::json!({"coverage": "enabled_in_settings"}),
        serde_json::json!({"empty": "count"}),
        serde_json::json!({"nulls": "count"}),
        serde_json::json!({"kind": "sum"}),
        serde_json::json!({"normalization": "fold_case"}),
        serde_json::json!({"position": 500}),
    ] {
        let mut catalog = crate::catalog::data().clone();
        catalog["summary_fields"]
            .as_array_mut()
            .unwrap()
            .push("method".into());
        catalog["categorical_rollups"]["method"]
            .as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        assert!(!fields_from_catalog(&catalog).contains(&"method"));
    }
    let legacy = serde_json::json!({"summary_fields": ["method", "resp_header_content_encoding"]});
    assert_eq!(
        fields_from_catalog(&legacy),
        ["method", "resp_header_content_encoding"]
    );
    assert_eq!(fields_from_catalog(&serde_json::json!({})), DEFAULT_FIELDS);
}

#[test]
fn categorical_plan_cannot_emit_a_zero_for_a_missing_or_incompatible_source() {
    for change in [
        serde_json::json!({"id": "renamed_method"}),
        serde_json::json!({"duckdb_type": "DOUBLE"}),
        serde_json::json!({"wire_slot": 255}),
    ] {
        let mut catalog = crate::catalog::data().clone();
        catalog["fields"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|entry| entry["id"] == "method")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        let fields = fields_from_catalog(&catalog);
        assert!(!fields.contains(&"method"));
        assert!(fields.contains(&"resp_header_content_encoding"));
    }
}

mod asset_rule_tests {
    use super::*;

    #[test]
    fn assets_follow_the_raw_url_and_encoding_rules() {
        for (url, kind) in [
            ("/a/LOGO.PNG", "Images"),
            ("/r.pdf", "Documents"),
            ("/app.mjs", "JavaScript/CSS"),
            ("/f.woff2", "Fonts"),
            ("/s/seg.ts", "Video"),
            ("/login", "API/Dynamic"),
            ("/x.js?v=1", "JavaScript/CSS"),
        ] {
            assert_eq!(url_asset_type(asset_path(url)), kind, "{url}");
        }
        assert!(
            url_compressible("/i.SVG")
                && url_compressible("/d.json")
                && !url_compressible("/p.png")
        );
        assert_eq!(encoding_norm(None), "uncompressed");
        assert_eq!(encoding_norm(Some("")), "uncompressed");
        assert_eq!(encoding_norm(Some("gzip, br")), "br");
        assert_eq!(encoding_norm(Some("GZIP")), "gzip");
        assert_eq!(encoding_norm(Some("ZSTD")), "zstd");
        assert!(encoding_compressed(Some("Deflate")) && !encoding_compressed(Some("gzip, br")));
    }
}

mod map_metro_tests {
    use super::*;
    use crate::ingest::bundle::{self, Unit};
    use bytes::Bytes;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    #[test]
    fn source_coverage_rejects_oversized_markers_but_preserves_captured_null() {
        let slot = crate::catalog::data()["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|field| field["id"] == "method")
            .unwrap()["wire_slot"]
            .as_u64()
            .unwrap() as usize;
        let mut bits = [0u8; 32];
        bits[slot / 8] |= 1 << (slot % 8);
        let encoded = hex::encode(bits);
        let markers = [
            Some(format!("{encoded}:")),
            Some(format!("{}:", hex::encode(&bits[..=slot / 8]))),
            Some(format!("{encoded}:{}", "a".repeat(3200))),
            Some(format!("{encoded}00:")),
            Some(format!("{encoded}:{}", "a".repeat(3201))),
            None,
        ];
        let base = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let timestamp = time::OffsetDateTime::from_unix_timestamp(base + 1)
            .unwrap()
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap();
        let observed: Vec<bool> = markers
            .into_iter()
            .map(|marker| {
                let mut row = serde_json::json!({"timestamp": timestamp, "method": null});
                if let Some(marker) = marker {
                    row["_fla_source_fields_v1"] = marker.into();
                }
                let plain = format!("{row}\n");
                let compressed = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
                let converted =
                    convert::convert_object_capped(&compressed, 300, base, u64::MAX, &schema)
                        .unwrap();
                let batch = converted.windows.into_values().next().unwrap();
                let parquet = write_summary(&[&batch], base).unwrap();
                let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet))
                    .unwrap()
                    .build()
                    .unwrap();
                reader.into_iter().any(|batch| {
                    let batch = batch.unwrap();
                    let bundle = col::<StringArray>(&batch, "bundle").unwrap();
                    let field = col::<StringArray>(&batch, "field").unwrap();
                    let value = col::<StringArray>(&batch, "value").unwrap();
                    (0..batch.num_rows()).any(|i| {
                        bundle.value(i) == "dim_totals"
                            && field.value(i) == "method"
                            && value.value(i) == "ins_source"
                    })
                })
            })
            .collect();
        assert_eq!(observed, [true, true, true, false, false, false]);
    }

    fn has_prid_none_marker(parquet: Vec<u8>) -> bool {
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        reader.into_iter().any(|batch| {
            let batch = batch.unwrap();
            let bundle = col::<StringArray>(&batch, "bundle").unwrap();
            let field = col::<StringArray>(&batch, "field").unwrap();
            let value = col::<StringArray>(&batch, "value").unwrap();
            (0..batch.num_rows()).any(|i| {
                bundle.value(i) == "dim_totals"
                    && field.value(i) == "!prid:none_v1"
                    && value.value(i) == "ins_source"
            })
        })
    }

    #[test]
    fn shield_leg_coverage_emits_prid_none_only_when_no_live_shield_prid_exists() {
        let start: i64 = 1_800_000_000;
        let t0 = start * 1000;
        let make_batch = |ts: Vec<Option<i64>>,
                          edges: Vec<Option<bool>>,
                          prids: Vec<Option<&str>>,
                          probs: Option<Vec<Option<f64>>>,
                          markers: Option<Vec<Option<&str>>>| {
            let mut cols: Vec<(&str, ArrayRef)> = vec![
                (
                    "timestamp",
                    Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")),
                ),
                ("edge", Arc::new(BooleanArray::from(edges))),
                ("prid", Arc::new(StringArray::from(prids))),
            ];
            if let Some(p) = probs {
                cols.push(("sample_prob", Arc::new(Float64Array::from(p))));
            }
            if let Some(m) = markers {
                cols.push(("_fla_source_fields_v1", Arc::new(StringArray::from(m))));
            }
            RecordBatch::try_from_iter(cols).unwrap()
        };

        let none_batch = make_batch(
            vec![Some(t0), Some(t0 + 1), Some(t0 + 2), Some(t0 + 3)],
            vec![Some(true), None, Some(false), Some(false)],
            vec![Some("p-edge"), Some("p-null-edge"), None, Some("")],
            None,
            None,
        );
        assert!(has_prid_none_marker(
            write_summary(&[&none_batch], start).unwrap()
        ));

        let present_batch = make_batch(
            vec![Some(t0), Some(t0 + 1)],
            vec![Some(true), Some(false)],
            vec![Some("p-edge"), Some("p-shield")],
            None,
            None,
        );
        assert!(!has_prid_none_marker(
            write_summary(&[&present_batch], start).unwrap()
        ));

        let dead_shield_batch = make_batch(
            vec![Some(t0), None],
            vec![Some(true), Some(false)],
            vec![None, Some("p-dead")],
            None,
            None,
        );
        assert!(has_prid_none_marker(
            write_summary(&[&dead_shield_batch], start).unwrap()
        ));

        let empty_batch = make_batch(vec![], vec![], vec![], None, None);
        assert!(has_prid_none_marker(
            write_summary(&[&empty_batch], start).unwrap()
        ));
        assert!(has_prid_none_marker(write_summary(&[], start).unwrap()));

        let sampled_none = make_batch(
            vec![Some(t0), Some(t0 + 1)],
            vec![Some(true), Some(false)],
            vec![Some("p-edge"), Some("")],
            Some(vec![Some(0.5), Some(0.5)]),
            None,
        );
        assert!(has_prid_none_marker(
            write_summary(&[&sampled_none], start).unwrap()
        ));

        let sampled_present = make_batch(
            vec![Some(t0), Some(t0 + 1)],
            vec![Some(true), Some(false)],
            vec![Some("p-edge"), Some("p-shield")],
            Some(vec![Some(0.5), Some(0.5)]),
            Some(vec![Some(":"), Some(":")]),
        );
        assert!(!has_prid_none_marker(
            write_summary(&[&sampled_present], start).unwrap()
        ));

        let minimal_batch = RecordBatch::try_from_iter(vec![(
            "timestamp",
            Arc::new(TimestampMillisecondArray::from(vec![Some(t0)]).with_timezone("UTC"))
                as ArrayRef,
        )])
        .unwrap();
        assert!(has_prid_none_marker(
            write_summary(&[&minimal_batch], start).unwrap()
        ));
    }

    #[test]
    fn verified_bot_tags_are_split_trimmed_and_case_insensitive() {
        assert_eq!(
            verified_bots(" noise, VERIFIED-BOT.Googlebot, verified-bot.BingBot, Search duckbot "),
            vec!["Googlebot", "BingBot"]
        );
    }

    fn read_city_labels(parquet: Vec<u8>) -> BTreeMap<String, Option<String>> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut out = BTreeMap::new();
        for batch in reader {
            let batch = batch.unwrap();
            let bundle = col::<StringArray>(&batch, "bundle").unwrap();
            let field = col::<StringArray>(&batch, "field").unwrap();
            let value = col::<StringArray>(&batch, "value").unwrap();
            let label = col::<StringArray>(&batch, "label").unwrap();
            for i in 0..batch.num_rows() {
                if bundle.is_valid(i)
                    && bundle.value(i) == "series5"
                    && field.is_valid(i)
                    && field.value(i) == "city"
                    && value.is_valid(i)
                {
                    let l = label.is_valid(i).then(|| label.value(i).to_owned());
                    out.insert(value.value(i).to_owned(), l);
                }
            }
        }
        out
    }

    #[test]
    fn series5_city_records_positive_metro_in_label_and_bundle_preserves_it() {
        let base = 1_800_000_000i64;
        let schema = convert::RequestSchema::new(Vec::new());
        let make_window = |offset: i64, rows: &[serde_json::Value]| -> Vec<u8> {
            let mut plain = Vec::new();
            for row in rows {
                plain.extend_from_slice(row.to_string().as_bytes());
                plain.push(b'\n');
            }
            let gz = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
            let converted =
                convert::convert_object_capped(&gz, 300, base + offset, u64::MAX, &schema).unwrap();
            let batch = converted.windows.into_values().next().unwrap();
            write_summary(&[&batch], base + offset).unwrap()
        };
        let ts = |s: i64| {
            time::OffsetDateTime::from_unix_timestamp(base + s)
                .unwrap()
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap()
        };

        let w1 = make_window(
            0,
            &[
                serde_json::json!({"timestamp": ts(1), "country": "US", "city": "New York", "lat": 40.71, "lon": -74.01, "metro": 501}),
                serde_json::json!({"timestamp": ts(2), "country": "US", "city": "Denver", "lat": 39.74, "lon": -104.99, "metro": 0}),
                serde_json::json!({"timestamp": ts(3), "country": "GB", "city": "London", "lat": 51.51, "lon": -0.13}),
            ],
        );
        let w2 = make_window(
            300,
            &[
                serde_json::json!({"timestamp": ts(301), "country": "US", "city": "New York", "lat": 40.71, "lon": -74.01, "metro": 501}),
                serde_json::json!({"timestamp": ts(302), "country": "US", "city": "Denver", "lat": 39.74, "lon": -104.99, "metro": 751}),
            ],
        );

        let w1_labels = read_city_labels(w1.clone());
        assert_eq!(
            w1_labels.get(r#"["US","New York"]"#),
            Some(&Some("501".to_owned()))
        );
        assert_eq!(w1_labels.get(r#"["US","Denver"]"#), Some(&None));
        assert_eq!(w1_labels.get(r#"["GB","London"]"#), Some(&None));

        let hour = bundle::merge(&[w1.as_slice(), w2.as_slice()], base, Unit::Hour).unwrap();
        let hour_labels = read_city_labels(hour.clone());
        assert_eq!(
            hour_labels.get(r#"["US","New York"]"#),
            Some(&Some("501".to_owned()))
        );
        assert_eq!(
            hour_labels.get(r#"["US","Denver"]"#),
            Some(&Some("751".to_owned()))
        );
        assert_eq!(hour_labels.get(r#"["GB","London"]"#), Some(&None));

        let day = bundle::merge(&[hour.as_slice()], base, Unit::Day).unwrap();
        let day_labels = read_city_labels(day);
        assert_eq!(
            day_labels.get(r#"["US","New York"]"#),
            Some(&Some("501".to_owned()))
        );
        assert_eq!(
            day_labels.get(r#"["US","Denver"]"#),
            Some(&Some("751".to_owned()))
        );
        assert_eq!(day_labels.get(r#"["GB","London"]"#), Some(&None));
    }

    #[test]
    fn top_urls_retains_slowest_urls_beyond_alphabetical_cutoff() {
        let mut map: FastMap<Cow<'static, str>, UrlAgg> = FastMap::default();
        for i in 0..(URL_K + 500) {
            let mut u = UrlAgg::default();
            u.add(None, Some(hist_val(1_000)));
            map.insert(Cow::Owned(format!("/a_fast_{i:05}")), u);
        }
        let mut slow_elapsed = UrlAgg::default();
        slow_elapsed.add(None, Some(hist_val(10_111_570)));
        map.insert(Cow::Borrowed("/z_slow_elapsed"), slow_elapsed);

        let mut slow_ttfb = UrlAgg::default();
        slow_ttfb.add(Some(hist_val(8_200_000)), Some(hist_val(2_000)));
        map.insert(Cow::Borrowed("/z_slow_ttfb"), slow_ttfb);

        let (kept, total, truncated) = top_urls(map, URL_K, 5);
        assert!(truncated);
        assert_eq!(total, (URL_K + 502) as i64);
        assert_eq!(kept.len(), URL_K);
        let urls: std::collections::HashSet<&str> = kept.iter().map(|(u, _)| u.as_ref()).collect();
        assert!(urls.contains("/z_slow_elapsed"), "slow elapsed URL evicted");
        assert!(
            urls.contains("/z_slow_ttfb"),
            "slow origin TTFB URL evicted"
        );
    }

    fn hist_val(us: i64) -> (i64, i16) {
        (us, hist::slot(us))
    }

    #[test]
    fn space_saving_preserves_top_k_within_memory_budget_and_merges_associatively() {
        let mut a = SpaceSaving::new();
        let mut b = SpaceSaving::new();
        for i in 0..10_000 {
            a.add(
                format!("/item/{}", i % 5_000),
                if i % 10 == 0 { 20 } else { 1 },
            );
            b.add(
                format!("/item/{}", (i * 7) % 5_000),
                if i % 15 == 0 { 15 } else { 1 },
            );
        }
        assert!(a.counters.len() <= 4096);
        assert!(a.to_bytes().len() < 128 * 1024);

        let mut ab = a.clone();
        ab.merge(&b);
        let mut ba = b.clone();
        ba.merge(&a);
        assert_eq!(ab.to_bytes(), ba.to_bytes());
        assert_eq!(SpaceSaving::from_bytes(&ab.to_bytes()), Some(ab));
    }

    #[test]
    fn crawler_ua_emits_byte_bearing_rows_and_dim_totals_presence_row() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "ua": "GPTBot/1.0",
                "resp_bytes": 1200
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "ua": "GPTBot/1.0",
                "resp_bytes": 800
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:03Z",
                "ua": "python-requests/2.31",
                "resp_bytes": 500
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:04Z",
                "ua": "Mozilla/5.0 Chrome/120.0",
                "resp_bytes": 5000
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut crawler_rows = BTreeMap::new();
        let mut dim_total = None;
        for rb in reader {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            let bytes = col::<Int64Array>(&rb, "resp_bytes_sum").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "crawler_ua" && f.value(i) == "ua" {
                    crawler_rows.insert(v.value(i).to_owned(), (reqs.value(i), bytes.value(i)));
                } else if b.value(i) == "dim_totals"
                    && f.value(i) == "ua"
                    && v.value(i) == "crawler_ua"
                {
                    dim_total = Some(reqs.value(i));
                }
            }
        }
        assert_eq!(SUMMARY_VERSION, "3");
        assert_eq!(dim_total, Some(3));
        assert_eq!(crawler_rows.get("GPTBot/1.0"), Some(&(2, 2000)));
        assert_eq!(crawler_rows.get("python-requests/2.31"), Some(&(1, 500)));
        assert!(!crawler_rows.contains_key("Mozilla/5.0 Chrome/120.0"));

        // Empty crawler traffic still emits dim_totals presence row with requests = 0.
        let human_only = serde_json::json!({
            "timestamp": "2027-01-15T08:00:05Z",
            "ua": "Mozilla/5.0 Chrome/120.0",
            "resp_bytes": 100
        })
        .to_string();
        let gz_h = zstd::stream::encode_all(human_only.as_bytes(), 1).unwrap();
        let conv_h = convert::convert_object_capped(&gz_h, 300, start, u64::MAX, &schema).unwrap();
        let batch_h = conv_h.windows.into_values().next().unwrap();
        let pq_h = write_summary(&[&batch_h], start).unwrap();
        let reader_h = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(pq_h))
            .unwrap()
            .build()
            .unwrap();
        let mut saw_presence = None;
        for rb in reader_h {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "dim_totals" && f.value(i) == "ua" && v.value(i) == "crawler_ua" {
                    saw_presence = Some(reqs.value(i));
                }
            }
        }
        assert_eq!(saw_presence, Some(0));
    }

    #[test]
    fn ins_lat_server_region_emits_hist_and_dim_totals() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "server_region": "US-East",
                "elapsed": 120_000
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "server_region": "US-East"
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:03Z",
                "server_region": "EU-West",
                "elapsed": 450_000
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:04Z",
                "server_region": "",
                "elapsed": 900_000
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut region_rows = BTreeMap::new();
        let mut dim_total = None;
        for rb in reader {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            let ec = col::<Int64Array>(&rb, "elapsed_count").unwrap();
            let eh = rb
                .column_by_name("elapsed_hist")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::BinaryArray>()
                .unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "ins_lat" && f.value(i) == "server_region" {
                    region_rows.insert(
                        v.value(i).to_owned(),
                        (
                            reqs.value(i),
                            ec.value(i),
                            !eh.is_null(i) && !eh.value(i).is_empty(),
                        ),
                    );
                } else if b.value(i) == "dim_totals"
                    && f.value(i) == "server_region"
                    && v.value(i) == "ins_lat"
                {
                    dim_total = Some(reqs.value(i));
                }
            }
        }
        assert_eq!(SUMMARY_VERSION, "3");
        assert_eq!(dim_total, Some(3));
        assert_eq!(region_rows.get("US-East"), Some(&(2, 1, true)));
        assert_eq!(region_rows.get("EU-West"), Some(&(1, 1, true)));
        assert!(!region_rows.contains_key(""));

        let empty_plain = serde_json::json!({
            "timestamp": "2027-01-15T08:00:05Z",
            "pop": "ORD",
            "elapsed": 100_000
        })
        .to_string();
        let gz_empty = zstd::stream::encode_all(empty_plain.as_bytes(), 1).unwrap();
        let converted_empty =
            convert::convert_object_capped(&gz_empty, 300, start, u64::MAX, &schema).unwrap();
        let batch_empty = converted_empty.windows.into_values().next().unwrap();
        let parquet_empty = write_summary(&[&batch_empty], start).unwrap();
        let reader_empty =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet_empty))
                .unwrap()
                .build()
                .unwrap();
        let mut saw_presence = None;
        for rb in reader_empty {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "dim_totals"
                    && f.value(i) == "server_region"
                    && v.value(i) == "ins_lat"
                {
                    saw_presence = Some(reqs.value(i));
                }
            }
        }
        assert_eq!(saw_presence, Some(0));
    }

    #[test]
    fn ins_lat_ottfb_and_timeout_split_emit_hists_and_dim_totals() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::new(Vec::new());
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "ottfb": 120_000,
                "oconnect_ms": 20
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "ottfb": 200_000
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:03Z",
                "oconnect_ms": 15
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut ottfb_rows = BTreeMap::new();
        let mut ts_rows = BTreeMap::new();
        let mut dim_totals = BTreeMap::new();
        for rb in reader {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            let ec = col::<Int64Array>(&rb, "elapsed_count").unwrap();
            let eh = rb
                .column_by_name("elapsed_hist")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::BinaryArray>()
                .unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "ins_lat" && f.value(i) == "ottfb" {
                    ottfb_rows.insert(
                        v.value(i).to_owned(),
                        (
                            reqs.value(i),
                            ec.value(i),
                            !eh.is_null(i) && !eh.value(i).is_empty(),
                        ),
                    );
                } else if b.value(i) == "ins_lat" && f.value(i) == "timeout_split" {
                    ts_rows.insert(
                        v.value(i).to_owned(),
                        (
                            reqs.value(i),
                            ec.value(i),
                            !eh.is_null(i) && !eh.value(i).is_empty(),
                        ),
                    );
                } else if b.value(i) == "dim_totals"
                    && v.value(i) == "ins_lat"
                    && matches!(f.value(i), "ottfb" | "timeout_split")
                {
                    dim_totals.insert(f.value(i).to_owned(), reqs.value(i));
                }
            }
        }
        assert_eq!(SUMMARY_VERSION, "3");
        assert_eq!(dim_totals.get("ottfb"), Some(&2));
        assert_eq!(dim_totals.get("timeout_split"), Some(&3));
        assert_eq!(ottfb_rows.get("all"), Some(&(2, 2, true)));
        assert_eq!(ts_rows.get("connect"), Some(&(2, 2, true)));
        assert_eq!(ts_rows.get("read"), Some(&(1, 1, true)));

        let empty_plain = serde_json::json!({
            "timestamp": "2027-01-15T08:00:05Z",
            "pop": "ORD",
            "elapsed": 100_000
        })
        .to_string();
        let gz_empty = zstd::stream::encode_all(empty_plain.as_bytes(), 1).unwrap();
        let converted_empty =
            convert::convert_object_capped(&gz_empty, 300, start, u64::MAX, &schema).unwrap();
        let batch_empty = converted_empty.windows.into_values().next().unwrap();
        let parquet_empty = write_summary(&[&batch_empty], start).unwrap();
        let reader_empty =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet_empty))
                .unwrap()
                .build()
                .unwrap();
        let mut saw_presence = BTreeMap::new();
        for rb in reader_empty {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "dim_totals"
                    && v.value(i) == "ins_lat"
                    && matches!(f.value(i), "ottfb" | "timeout_split")
                {
                    saw_presence.insert(f.value(i).to_owned(), reqs.value(i));
                }
            }
        }
        assert_eq!(saw_presence.get("ottfb"), Some(&0));
        assert_eq!(saw_presence.get("timeout_split"), Some(&0));
    }

    #[test]
    fn ins_asn_health_emits_aggregates_and_dim_totals() {
        let start = 1_800_000_000;
        let schema = convert::RequestSchema::for_fields(&serde_json::json!({
            "custom_fields": [
                {"name": "client_ploss", "duckdb_type": "DOUBLE", "enabled": true},
                {"name": "client_tcpi_rttvar", "duckdb_type": "DOUBLE", "enabled": true},
                {"name": "client_tcpi_delta_retrans", "duckdb_type": "DOUBLE", "enabled": true}
            ]
        }));
        let plain = [
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:01Z",
                "asn": 15169,
                "ploss": 0.1,
                "rtt_var": 50,
                "client_ploss": 0.9,
                "client_tcpi_rttvar": 100000,
                "client_tcpi_delta_retrans": 99,
                "retrans": 2
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:02Z",
                "asn": 15169,
                "ploss": 0.2,
                "retrans": 0
            })
            .to_string(),
            serde_json::json!({
                "timestamp": "2027-01-15T08:00:03Z",
                "asn": 13335,
                "client_ploss": 0.5,
                "client_tcpi_delta_retrans": 20,
                "rtt_var": 15
            })
            .to_string(),
        ]
        .join("\n");
        let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
        let batch = converted.windows.into_values().next().unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();

        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut health_rows = BTreeMap::new();
        let mut dim_total = None;
        for rb in reader {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            let ps = col::<Float64Array>(&rb, "ploss_sum").unwrap();
            let pc = col::<Int64Array>(&rb, "ploss_count").unwrap();
            let rs = col::<Float64Array>(&rb, "rttvar_sum").unwrap();
            let rc = col::<Int64Array>(&rb, "rttvar_count").unwrap();
            let rts = col::<Float64Array>(&rb, "retrans_sum").unwrap();
            let rtc = col::<Int64Array>(&rb, "retrans_count").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "ins_asn" && f.value(i) == "health" {
                    health_rows.insert(
                        v.value(i).to_owned(),
                        (
                            reqs.value(i),
                            ps.value(i),
                            pc.value(i),
                            rs.value(i),
                            rc.value(i),
                            rts.value(i),
                            rtc.value(i),
                        ),
                    );
                } else if b.value(i) == "dim_totals"
                    && f.value(i) == "health"
                    && v.value(i) == "ins_asn"
                {
                    dim_total = Some(reqs.value(i));
                }
            }
        }
        assert_eq!(SUMMARY_VERSION, "3");
        assert_eq!(dim_total, Some(3));
        let g = health_rows.get("15169").expect("15169 health row");
        assert_eq!(g.0, 2);
        assert!((g.1 - 0.3).abs() < 1e-9);
        assert_eq!(g.2, 2);
        assert!((g.3 - 50.0).abs() < 1e-9);
        assert_eq!(g.4, 1);
        assert!((g.5 - 2.0).abs() < 1e-9);
        assert_eq!(g.6, 2);

        let c = health_rows.get("13335").expect("13335 health row");
        assert_eq!(c.0, 1);
        assert_eq!(c.2, 0);
        assert!((c.3 - 15.0).abs() < 1e-9);
        assert_eq!(c.4, 1);
        assert_eq!(c.6, 0);

        let empty_plain = serde_json::json!({
            "timestamp": "2027-01-15T08:00:05Z",
            "pop": "ORD",
            "elapsed": 100_000
        })
        .to_string();
        let gz_empty = zstd::stream::encode_all(empty_plain.as_bytes(), 1).unwrap();
        let converted_empty =
            convert::convert_object_capped(&gz_empty, 300, start, u64::MAX, &schema).unwrap();
        let batch_empty = converted_empty.windows.into_values().next().unwrap();
        let parquet_empty = write_summary(&[&batch_empty], start).unwrap();
        let reader_empty =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(parquet_empty))
                .unwrap()
                .build()
                .unwrap();
        let mut saw_presence = None;
        for rb in reader_empty {
            let rb = rb.unwrap();
            let b = col::<StringArray>(&rb, "bundle").unwrap();
            let f = col::<StringArray>(&rb, "field").unwrap();
            let v = col::<StringArray>(&rb, "value").unwrap();
            let reqs = col::<Int64Array>(&rb, "requests").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "dim_totals" && f.value(i) == "health" && v.value(i) == "ins_asn" {
                    saw_presence = Some(reqs.value(i));
                }
            }
        }
        assert_eq!(saw_presence, Some(0));
    }
}

mod accessor_tests {
    use super::*;
    use arrow_array::{BinaryArray, Int32Array};

    fn accessor_batch() -> RecordBatch {
        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "s",
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    None,
                    Some(""),
                    Some("d"),
                ])),
            ),
            (
                "f",
                Arc::new(Float64Array::from(vec![
                    Some(1.5),
                    None,
                    Some(f64::NAN),
                    Some(f64::INFINITY),
                ])),
            ),
            (
                "i32",
                Arc::new(Int32Array::from(vec![Some(-3), None, Some(0), Some(9)])),
            ),
            (
                "i64",
                Arc::new(Int64Array::from(vec![Some(-3), None, Some(0), Some(9)])),
            ),
            (
                "ts",
                Arc::new(TimestampMillisecondArray::from(vec![
                    Some(5),
                    None,
                    Some(0),
                    Some(-1),
                ])),
            ),
            (
                "bin",
                Arc::new(BinaryArray::from(vec![
                    Some(&b"x"[..]),
                    None,
                    Some(&b""[..]),
                    Some(&b"yz"[..]),
                ])),
            ),
            (
                "b",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    None,
                    Some(false),
                    Some(true),
                ])),
            ),
        ];
        RecordBatch::try_from_iter(columns).unwrap()
    }

    #[test]
    fn column_accessors_read_typed_cells_and_skip_nulls() {
        let batch = accessor_batch();
        assert!(col::<StringArray>(&batch, "f").is_none());
        assert!(col::<StringArray>(&batch, "missing").is_none());
        let rows = 0..4;
        let s = col::<StringArray>(&batch, "s");
        assert_eq!(
            rows.clone().map(|r| cell(s, r)).collect::<Vec<_>>(),
            [Some("a"), None, Some(""), Some("d")]
        );
        let i = col::<Int64Array>(&batch, "i64");
        assert_eq!(
            rows.clone().map(|r| cell(i, r)).collect::<Vec<_>>(),
            [Some(-3), None, Some(0), Some(9)]
        );
        let f = col::<Float64Array>(&batch, "f");
        let got: Vec<_> = rows.clone().map(|r| cell(f, r)).collect();
        assert_eq!(
            (got[0], got[1], got[3]),
            (Some(1.5), None, Some(f64::INFINITY))
        );
        assert!(got[2].is_some_and(f64::is_nan));
        let b = col::<BooleanArray>(&batch, "b");
        assert_eq!(
            rows.clone().map(|r| cell(b, r)).collect::<Vec<_>>(),
            [Some(true), None, Some(false), Some(true)]
        );
        assert_eq!(cell(None::<&StringArray>, 0), None);
    }

    #[test]
    fn write_summary_streams_multiple_row_groups_and_keeps_shield_join_on_row_zero() {
        use super::super::schema::{MAX_SUMMARY_RG_ROWS, SHIELD_JOIN, SHIELD_LEG_BYTES};
        use bytes::Bytes;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let start = 1_700_000_000;
        let mut bits = [0u8; 32];
        bits[31] = 128;
        for id in ["edge", "pop", "prid", "rid", "ttfb", "sample_prob"] {
            if let Some(slot) = crate::catalog::data()["fields"]
                .as_array()
                .and_then(|arr| arr.iter().find(|f| f["id"].as_str() == Some(id)))
                .and_then(|f| f["wire_slot"].as_u64())
            {
                bits[slot as usize / 8] |= 1 << (slot % 8);
            }
        }
        let marker = format!("{}:", hex::encode(bits));
        // 1,200 distinct URLs/IPs pushes summary output well past MAX_SUMMARY_RG_ROWS (4,096).
        let n = 1_200;
        let ts: Vec<i64> = (0..n).map(|i| start * 1000 + i as i64).collect();
        let urls: Vec<String> = (0..n).map(|i| format!("/p/{i}")).collect();
        let ips: Vec<String> = (0..n).map(|i| format!("198.51.100.{}", i % 250)).collect();
        let rids: Vec<String> = (0..n).map(|i| format!("rid-{i}")).collect();
        let prids: Vec<String> = (0..n).map(|i| format!("prid-{i}")).collect();
        let pops: Vec<&str> = vec!["SJC"; n];
        let edges: Vec<bool> = vec![true; n];
        let ttfbs: Vec<f64> = vec![0.01; n];
        let probs: Vec<f64> = vec![1.0; n];
        let markers: Vec<&str> = vec![marker.as_str(); n];
        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "timestamp",
                Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")),
            ),
            ("url", Arc::new(StringArray::from(urls))),
            ("ip", Arc::new(StringArray::from(ips))),
            ("rid", Arc::new(StringArray::from(rids))),
            ("prid", Arc::new(StringArray::from(prids))),
            ("pop", Arc::new(StringArray::from(pops))),
            ("edge", Arc::new(BooleanArray::from(edges))),
            ("ttfb", Arc::new(Float64Array::from(ttfbs))),
            ("sample_prob", Arc::new(Float64Array::from(probs))),
            (
                "_fla_source_fields_v1",
                Arc::new(StringArray::from(markers)),
            ),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet)).unwrap();
        let meta = reader.metadata().clone();
        assert!(
            meta.num_row_groups() > 1,
            "expected multi-row-group streaming output, got {}",
            meta.num_row_groups()
        );
        for rg in meta.row_groups() {
            assert!(
                rg.num_rows() <= MAX_SUMMARY_RG_ROWS as i64,
                "row group exceeded MAX_SUMMARY_RG_ROWS: {}",
                rg.num_rows()
            );
        }
        let mut join_rows = 0usize;
        let mut row0_has_join = false;
        let mut row_idx = 0usize;
        for part in reader.build().unwrap() {
            let b = part.unwrap();
            let join = col::<BinaryArray>(&b, SHIELD_JOIN);
            assert!(join.is_some(), "missing {SHIELD_JOIN} column");
            let join = join.unwrap();
            for r in 0..b.num_rows() {
                if !join.is_null(r) {
                    join_rows += 1;
                    if row_idx == 0 {
                        assert_eq!(join.value(r).len(), n * SHIELD_LEG_BYTES);
                        row0_has_join = true;
                    }
                }
                row_idx += 1;
            }
        }
        assert!(row0_has_join, "row 0 (overview) must carry {SHIELD_JOIN}");
        assert_eq!(join_rows, 1, "only row 0 should carry {SHIELD_JOIN}");
    }

    #[test]
    fn summary_empty_pivots_absent_referer_and_borrowed_custom_fields() {
        use super::super::schema::REF_STEM;
        use bytes::Bytes;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let start = 1_700_000_040i64;
        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "timestamp",
                Arc::new(
                    TimestampMillisecondArray::from(vec![start * 1000, start * 1000 + 1])
                        .with_timezone("UTC"),
                ),
            ),
            (
                "ip",
                Arc::new(StringArray::from(vec!["198.51.100.1", "198.51.100.2"])),
            ),
            (
                "ua",
                Arc::new(StringArray::from(vec![
                    "Mozilla/5.0 (Macintosh)",
                    "ChatGPT-User/1.0",
                ])),
            ),
            (
                "my_custom",
                Arc::new(StringArray::from(vec!["alpha", "beta"])),
            ),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut ref_stem_values = Vec::new();
        let mut custom_values = Vec::new();
        let mut slice_rows = 0usize;
        for part in reader {
            let b = part.unwrap();
            let bundle = col::<StringArray>(&b, "bundle").unwrap();
            let field_name = col::<StringArray>(&b, "field").unwrap();
            let value = col::<StringArray>(&b, "value").unwrap();
            for r in 0..b.num_rows() {
                match bundle.value(r) {
                    "slice_totals" | "slice_fields" => slice_rows += 1,
                    "all_fields" if !field_name.is_null(r) => match field_name.value(r) {
                        REF_STEM => ref_stem_values.push(value.value(r).to_owned()),
                        "my_custom" => custom_values.push(value.value(r).to_owned()),
                        _ => {}
                    },
                    _ => {}
                }
            }
        }
        assert_eq!(slice_rows, 0);
        assert_eq!(ref_stem_values, vec!["chatgpt"]);
        assert_eq!(custom_values, vec!["alpha", "beta"]);
    }

    #[test]
    fn filtered_value_fields_match_cross_product_and_emit_expected_rows() {
        use super::super::schema::{
            filtered_value_cap, schema, DAY_MS, FILTERED_ROLLUP_FIELDS, FILTERED_VALUE_FIELDS,
            FILTERED_VALUE_METRICS, SERIES_STEP_MS,
        };
        use bytes::Bytes;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        assert_eq!(SUMMARY_VERSION, "3");
        assert_eq!(schema().fields().len(), 111);
        assert_eq!(
            FILTERED_VALUE_FIELDS.len(),
            FILTERED_ROLLUP_FIELDS.len() * FILTERED_VALUE_METRICS.len()
        );
        for (k, f) in FILTERED_ROLLUP_FIELDS.iter().enumerate() {
            for (m, metric) in FILTERED_VALUE_METRICS.iter().enumerate() {
                assert_eq!(
                    FILTERED_VALUE_FIELDS[k * FILTERED_VALUE_METRICS.len() + m],
                    format!("{f}:{metric}")
                );
            }
        }
        assert_eq!(filtered_value_cap("status:cache"), 64 * 7);
        assert_eq!(filtered_value_cap("status:proto"), 64 * 5);
        assert_eq!(filtered_value_cap("status:tls"), 64 * 2);
        assert_eq!(filtered_value_cap("edge:is_ipv6"), 2 * 2);

        let start = 1_800_000_000i64;
        let t0 = start * 1000;
        let day_ms = t0.div_euclid(DAY_MS) * DAY_MS;
        let step0 = t0.div_euclid(SERIES_STEP_MS) * SERIES_STEP_MS;
        let step1 = step0 + SERIES_STEP_MS;

        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "timestamp",
                Arc::new(
                    TimestampMillisecondArray::from(vec![
                        step0 + 1_000,
                        step0 + 2_000,
                        step0 + 3_000,
                        step1 + 1_000,
                        step1 + 2_000,
                        step1 + 3_000,
                    ])
                    .with_timezone("UTC"),
                ),
            ),
            (
                "status",
                Arc::new(Int64Array::from(vec![
                    Some(200),
                    Some(200),
                    Some(200),
                    Some(200),
                    Some(200),
                    Some(404),
                ])),
            ),
            (
                "cache",
                Arc::new(StringArray::from(vec![
                    Some("HIT"),
                    Some("HIT-STALE"),
                    Some("MISS"),
                    Some("PASS"),
                    Some(""),
                    Some("MISS"),
                ])),
            ),
            (
                "edge",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    Some(false),
                    Some(true),
                    None,
                    Some(true),
                ])),
            ),
            (
                "resp_bytes",
                Arc::new(Int64Array::from(vec![
                    Some(100),
                    Some(200),
                    Some(0),
                    None,
                    Some(50),
                    Some(10),
                ])),
            ),
            (
                "elapsed",
                Arc::new(Int64Array::from(vec![
                    Some(1_000),
                    Some(3_000),
                    Some(10_000),
                    None,
                    Some(500),
                    Some(2_000),
                ])),
            ),
            (
                "proto",
                Arc::new(StringArray::from(vec![
                    Some("HTTP/3"),
                    Some("h2"),
                    Some("1.1"),
                    Some("HTTP/1.0"),
                    Some("-"),
                    None,
                ])),
            ),
            (
                "tls",
                Arc::new(StringArray::from(vec![
                    Some("TLSv1.3"),
                    Some(""),
                    Some("-"),
                    Some("null"),
                    None,
                    Some("TLSv1.2"),
                ])),
            ),
            (
                "is_ipv6",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    None,
                    Some(true),
                    Some(false),
                    Some(true),
                ])),
            ),
            (
                "content_type",
                Arc::new(StringArray::from(vec![
                    Some("Text/HTML; charset=utf-8"),
                    Some("text/html"),
                    None,
                    None,
                    None,
                    None,
                ])),
            ),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();

        type FvKey = (String, i64, String);
        type FvVal = (i64, i64, i64, i64, f64, i64);
        let mut rows: BTreeMap<FvKey, FvVal> = BTreeMap::new();
        let mut totals: BTreeMap<String, (i64, bool)> = BTreeMap::new();
        let mut saw_filtered_rollups = false;
        for part in reader {
            let b = part.unwrap();
            let bundle = col::<StringArray>(&b, "bundle").unwrap();
            let bucket = col::<TimestampMillisecondArray>(&b, "bucket").unwrap();
            let field = col::<StringArray>(&b, "field").unwrap();
            let value = col::<StringArray>(&b, "value").unwrap();
            let reqs = col::<Int64Array>(&b, "requests").unwrap();
            let v2 = col::<Int64Array>(&b, "cache_state_v2_requests").unwrap();
            let bytes = col::<Int64Array>(&b, "resp_bytes_sum").unwrap();
            let count = col::<Int64Array>(&b, "count").unwrap();
            let esum = col::<Float64Array>(&b, "elapsed_sum").unwrap();
            let ecnt = col::<Int64Array>(&b, "elapsed_count").unwrap();
            let trunc = col::<BooleanArray>(&b, "truncated").unwrap();
            for r in 0..b.num_rows() {
                match bundle.value(r) {
                    "filtered_rollups" => saw_filtered_rollups = true,
                    "dim_totals" if value.value(r) == "filtered_value" => {
                        totals.insert(
                            field.value(r).to_owned(),
                            (reqs.value(r), trunc.is_valid(r) && trunc.value(r)),
                        );
                    }
                    "filtered_value" => {
                        let k = (
                            field.value(r).to_owned(),
                            bucket.value(r),
                            value.value(r).to_owned(),
                        );
                        let v = (
                            reqs.value(r),
                            v2.value(r),
                            if bytes.is_valid(r) { bytes.value(r) } else { 0 },
                            if count.is_valid(r) { count.value(r) } else { 0 },
                            if esum.is_valid(r) { esum.value(r) } else { 0.0 },
                            if ecnt.is_valid(r) { ecnt.value(r) } else { 0 },
                        );
                        rows.insert(k, v);
                    }
                    _ => {}
                }
            }
        }
        assert!(saw_filtered_rollups);
        assert_eq!(totals.len(), FILTERED_VALUE_FIELDS.len());
        for f in FILTERED_VALUE_FIELDS {
            assert_eq!(totals.get(f).map(|t| t.1), Some(false), "field {f}");
        }
        assert_eq!(totals["status:cache"], (6, false));
        assert_eq!(totals["status:shield"], (2, false));
        assert_eq!(totals["status:proto"], (6, false));
        assert_eq!(totals["status:tls"], (3, false));
        assert_eq!(totals["status:is_ipv6"], (5, false));
        assert_eq!(totals["content_type:cache"], (2, false));

        assert_eq!(
            rows.get(&("status:cache".into(), day_ms, r#"["200","HIT"]"#.into())),
            Some(&(2, 2, 300, 2, 4_000.0, 2))
        );
        assert_eq!(
            rows.get(&("status:cache".into(), day_ms, r#"["200","MISS"]"#.into())),
            Some(&(1, 1, 0, 1, 10_000.0, 1))
        );
        assert_eq!(
            rows.get(&("status:cache".into(), day_ms, r#"["200","PASS"]"#.into())),
            Some(&(1, 1, 0, 0, 0.0, 0))
        );
        assert_eq!(
            rows.get(&("status:cache".into(), day_ms, r#"["200",""]"#.into())),
            Some(&(1, 1, 50, 1, 500.0, 1))
        );
        assert_eq!(
            rows.get(&("status:shield".into(), day_ms, r#"["200","HIT"]"#.into())),
            Some(&(1, 1, 0, 0, 0.0, 0))
        );
        assert_eq!(
            rows.get(&("status:shield".into(), day_ms, r#"["200","MISS"]"#.into())),
            Some(&(1, 1, 0, 0, 0.0, 0))
        );
        assert!(!rows.contains_key(&("status:shield".into(), day_ms, r#"["200","PASS"]"#.into())));
        assert_eq!(
            rows.get(&("status:proto".into(), step0, r#"["200","HTTP/3"]"#.into())),
            Some(&(1, 1, 0, 0, 0.0, 0))
        );
        assert_eq!(
            rows.get(&("status:proto".into(), step0, r#"["200","HTTP/2"]"#.into())),
            Some(&(1, 1, 0, 0, 0.0, 0))
        );
        assert_eq!(
            rows.get(&("status:proto".into(), step0, r#"["200","HTTP/1.1"]"#.into())),
            Some(&(1, 1, 0, 0, 0.0, 0))
        );
        assert_eq!(
            rows.get(&("status:proto".into(), step1, r#"["200","Other"]"#.into())),
            Some(&(1, 1, 0, 0, 0.0, 0))
        );
        assert_eq!(
            rows.get(&("status:proto".into(), step1, r#"["200",""]"#.into())),
            Some(&(1, 1, 0, 0, 0.0, 0))
        );
        assert_eq!(
            rows.get(&("status:proto".into(), step1, r#"["404",""]"#.into())),
            Some(&(1, 1, 0, 0, 0.0, 0))
        );
        assert_eq!(
            rows.get(&("status:tls".into(), day_ms, r#"["200","true"]"#.into())),
            Some(&(1, 1, 0, 0, 0.0, 0))
        );
        assert_eq!(
            rows.get(&("status:tls".into(), day_ms, r#"["200","false"]"#.into())),
            Some(&(1, 1, 0, 0, 0.0, 0))
        );
        assert!(!rows.contains_key(&("status:tls".into(), day_ms, r#"["200",""]"#.into())));
        assert_eq!(
            rows.get(&("status:is_ipv6".into(), day_ms, r#"["200","true"]"#.into())),
            Some(&(2, 2, 0, 0, 0.0, 0))
        );
        assert_eq!(
            rows.get(&("status:is_ipv6".into(), day_ms, r#"["200","false"]"#.into())),
            Some(&(2, 2, 0, 0, 0.0, 0))
        );
        assert_eq!(
            rows.get(&(
                "content_type:cache".into(),
                day_ms,
                r#"["html","HIT"]"#.into()
            )),
            Some(&(2, 2, 300, 2, 4_000.0, 2))
        );
    }

    #[test]
    fn filtered_value_overflow_caps_rows_and_marks_truncated() {
        use super::super::schema::filtered_value_cap;
        use bytes::Bytes;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let start = 1_800_000_000i64;
        let t0 = start * 1000;
        let cap = filtered_value_cap("method:is_ipv6");
        assert_eq!(cap, 32);
        let mut ts = Vec::new();
        let mut methods = Vec::new();
        let mut ipv6 = Vec::new();
        for m in 0..17 {
            for flag in [true, false] {
                ts.push(t0 + (ts.len() as i64) * 1_000);
                methods.push(format!("M{m:02}"));
                ipv6.push(flag);
            }
        }
        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "timestamp",
                Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")),
            ),
            ("method", Arc::new(StringArray::from(methods))),
            ("is_ipv6", Arc::new(BooleanArray::from(ipv6))),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut count = 0usize;
        let mut total = None;
        for part in reader {
            let b = part.unwrap();
            let bundle = col::<StringArray>(&b, "bundle").unwrap();
            let field = col::<StringArray>(&b, "field").unwrap();
            let value = col::<StringArray>(&b, "value").unwrap();
            let reqs = col::<Int64Array>(&b, "requests").unwrap();
            let trunc = col::<BooleanArray>(&b, "truncated").unwrap();
            for r in 0..b.num_rows() {
                if bundle.value(r) == "filtered_value" && field.value(r) == "method:is_ipv6" {
                    count += 1;
                } else if bundle.value(r) == "dim_totals"
                    && value.value(r) == "filtered_value"
                    && field.value(r) == "method:is_ipv6"
                {
                    total = Some((reqs.value(r), trunc.is_valid(r) && trunc.value(r)));
                }
            }
        }
        assert_eq!(count, cap);
        assert_eq!(total, Some((34, true)));
    }

    #[test]
    fn content_type_rollups_normalize_raw_mime_and_drop_sentinels() {
        use bytes::Bytes;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let start = 1_800_000_000i64;
        let t0 = start * 1000;
        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "timestamp",
                Arc::new(
                    TimestampMillisecondArray::from(vec![
                        t0,
                        t0 + 1_000,
                        t0 + 2_000,
                        t0 + 3_000,
                        t0 + 4_000,
                        t0 + 5_000,
                    ])
                    .with_timezone("UTC"),
                ),
            ),
            (
                "cache",
                Arc::new(StringArray::from(vec![
                    "HIT", "HIT", "MISS", "HIT", "HIT", "HIT",
                ])),
            ),
            (
                "content_type",
                Arc::new(StringArray::from(vec![
                    Some("Text/HTML; charset=utf-8"),
                    Some("text/html"),
                    Some("Application/JSON; charset=utf-8"),
                    Some("-"),
                    Some("(null)"),
                    Some("unknown"),
                ])),
            ),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut fr = BTreeMap::<String, i64>::new();
        let mut fv = BTreeMap::<String, i64>::new();
        for part in reader {
            let b = part.unwrap();
            let bundle = col::<StringArray>(&b, "bundle").unwrap();
            let field = col::<StringArray>(&b, "field").unwrap();
            let value = col::<StringArray>(&b, "value").unwrap();
            let reqs = col::<Int64Array>(&b, "requests").unwrap();
            for r in 0..b.num_rows() {
                if bundle.value(r) == "filtered_rollups" && field.value(r) == "content_type" {
                    fr.insert(value.value(r).to_owned(), reqs.value(r));
                } else if bundle.value(r) == "filtered_value"
                    && field.value(r) == "content_type:cache"
                {
                    fv.insert(value.value(r).to_owned(), reqs.value(r));
                }
            }
        }
        assert_eq!(fr, BTreeMap::from([("html".into(), 2), ("json".into(), 1)]));
        assert_eq!(
            fv,
            BTreeMap::from([
                (r#"["html","HIT"]"#.into(), 2),
                (r#"["json","MISS"]"#.into(), 1),
            ])
        );
    }

    #[test]
    fn filtered_net_roundtrips_all_fields_keys_and_column_semantics() {
        use super::super::schema::{
            filtered_net_cap, filtered_net_series_cap, schema, FILTERED_NET_FIELDS,
            FILTERED_NET_GROUP_FIELDS, FILTERED_NET_SERIES_FIELDS, FILTERED_NET_STATUS_K,
            SERIES_STEP_MS,
        };
        use bytes::Bytes;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        assert_eq!(SUMMARY_VERSION, "3");
        assert_eq!(schema().fields().len(), 111);
        assert_eq!(FILTERED_NET_FIELDS, ["status"]);
        assert_eq!(FILTERED_NET_STATUS_K, 16);
        assert_eq!(FILTERED_NET_GROUP_FIELDS.len(), 10);
        assert_eq!(FILTERED_NET_SERIES_FIELDS.len(), 4);
        for f in [
            "status:country",
            "status:asn",
            "status:pop",
            "status:q_region",
            "status:q_asn",
        ] {
            assert_eq!(filtered_net_cap(f), 1600, "{f}");
        }
        assert_eq!(filtered_net_cap("status:proto"), 128);
        assert_eq!(filtered_net_cap("status:t_proto"), 128);
        assert_eq!(filtered_net_cap("status:t_connection"), 48);
        assert_eq!(filtered_net_cap("status:q_overall"), 16);
        assert_eq!(filtered_net_cap("status:t_overall"), 16);
        assert_eq!(filtered_net_series_cap("status:overall"), 16);
        assert_eq!(filtered_net_series_cap("status:asn"), 300);
        assert_eq!(filtered_net_series_cap("status:city"), 400);
        assert_eq!(filtered_net_series_cap("status:metro_city"), 400);

        let slot = crate::catalog::data()["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|field| field["id"] == "retrans")
            .unwrap()["wire_slot"]
            .as_u64()
            .unwrap() as usize;
        let mut bits = [0u8; 32];
        bits[slot / 8] |= 1 << (slot % 8);
        let retrans_marker = format!("{}:", hex::encode(bits));

        let start = 1_800_000_000i64;
        let step0 = (start * 1000).div_euclid(SERIES_STEP_MS) * SERIES_STEP_MS;
        let step1 = step0 + SERIES_STEP_MS;

        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "timestamp",
                Arc::new(
                    TimestampMillisecondArray::from(vec![
                        step0 + 1_000,
                        step0 + 2_000,
                        step1 + 1_000,
                    ])
                    .with_timezone("UTC"),
                ),
            ),
            (
                "status",
                Arc::new(Int64Array::from(vec![Some(200), Some(200), Some(404)])),
            ),
            (
                "cache",
                Arc::new(StringArray::from(vec![
                    Some("HIT"),
                    Some("MISS"),
                    Some("MISS"),
                ])),
            ),
            (
                "country",
                Arc::new(StringArray::from(vec![Some("US"), None, Some("DE")])),
            ),
            (
                "region",
                Arc::new(StringArray::from(vec![Some("CA"), None, Some("BE")])),
            ),
            (
                "city",
                Arc::new(StringArray::from(vec![
                    Some("San Jose"),
                    Some("London"),
                    Some("Berlin"),
                ])),
            ),
            (
                "metro",
                Arc::new(Int64Array::from(vec![Some(807), None, Some(0)])),
            ),
            (
                "lat",
                Arc::new(Float64Array::from(vec![Some(37.3), Some(51.5), Some(52.5)])),
            ),
            (
                "lon",
                Arc::new(Float64Array::from(vec![
                    Some(-121.9),
                    Some(-0.1),
                    Some(13.4),
                ])),
            ),
            (
                "asn",
                Arc::new(Int64Array::from(vec![
                    Some(13335),
                    Some(13335),
                    Some(64512),
                ])),
            ),
            (
                "as_name",
                Arc::new(StringArray::from(vec![
                    Some("Cloudflare"),
                    Some("BetaNet"),
                    Some("PeerNet"),
                ])),
            ),
            (
                "pop",
                Arc::new(StringArray::from(vec![Some("SJC"), Some(""), Some("FRA")])),
            ),
            (
                "proto",
                Arc::new(StringArray::from(vec![
                    Some("HTTP/2"),
                    Some("HTTP/3"),
                    Some("HTTP/2"),
                ])),
            ),
            (
                "transport",
                Arc::new(StringArray::from(vec![
                    Some("tcp"),
                    Some("quic"),
                    Some("tcp"),
                ])),
            ),
            (
                "retrans",
                Arc::new(Int64Array::from(vec![Some(2), Some(0), None])),
            ),
            (
                "_fla_source_fields_v1",
                Arc::new(StringArray::from(vec![
                    Some(retrans_marker.as_str()),
                    Some(retrans_marker.as_str()),
                    Some(retrans_marker.as_str()),
                ])),
            ),
            (
                "tcp_rtt",
                Arc::new(Int64Array::from(vec![
                    Some(10_000),
                    Some(20_000),
                    Some(30_000),
                ])),
            ),
            (
                "ttfb",
                Arc::new(Float64Array::from(vec![
                    Some(0.015),
                    Some(0.025),
                    Some(0.04),
                ])),
            ),
            (
                "client_ploss",
                Arc::new(Float64Array::from(vec![Some(0.02), None, Some(0.05)])),
            ),
            (
                "client_tcpi_rttvar",
                Arc::new(Float64Array::from(vec![Some(500.0), Some(700.0), None])),
            ),
            (
                "client_cwnd",
                Arc::new(Float64Array::from(vec![Some(10.0), Some(20.0), Some(30.0)])),
            ),
            (
                "delivery_rate",
                Arc::new(Float64Array::from(vec![
                    Some(1000.0),
                    Some(2000.0),
                    Some(3000.0),
                ])),
            ),
            (
                "resp_bytes",
                Arc::new(Int64Array::from(vec![Some(1000), Some(2000), Some(500)])),
            ),
            (
                "elapsed",
                Arc::new(Int64Array::from(vec![Some(1000), Some(2000), Some(1000)])),
            ),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();

        type NetKey = (String, String, i64, String);
        #[derive(Debug, PartialEq)]
        struct NetRow {
            requests: i64,
            count: Option<i64>,
            retrans: Option<i64>,
            hits: Option<i64>,
            misses: Option<i64>,
            bytes: Option<i64>,
            label: Option<String>,
            has_rtt_hist: bool,
            has_ttfb_hist: bool,
        }
        let mut net_rows: BTreeMap<NetKey, NetRow> = BTreeMap::new();
        let mut totals: BTreeMap<(String, String), (i64, bool)> = BTreeMap::new();

        for part in reader {
            let b = part.unwrap();
            let bundle = col::<StringArray>(&b, "bundle").unwrap();
            let bucket = col::<TimestampMillisecondArray>(&b, "bucket").unwrap();
            let field = col::<StringArray>(&b, "field").unwrap();
            let value = col::<StringArray>(&b, "value").unwrap();
            let reqs = col::<Int64Array>(&b, "requests").unwrap();
            let v2 = col::<Int64Array>(&b, "cache_state_v2_requests").unwrap();
            let count = col::<Int64Array>(&b, "count").unwrap();
            let retrans = col::<Int64Array>(&b, "retrans_count").unwrap();
            let hits = col::<Int64Array>(&b, "cache_hits").unwrap();
            let misses = col::<Int64Array>(&b, "miss_requests").unwrap();
            let bytes = col::<Int64Array>(&b, "resp_bytes_sum").unwrap();
            let label = col::<StringArray>(&b, "label").unwrap();
            let rtt_hist = col::<arrow_array::BinaryArray>(&b, "rtt_hist").unwrap();
            let ttfb_hist = col::<arrow_array::BinaryArray>(&b, "ttfb_hist").unwrap();
            let trunc = col::<BooleanArray>(&b, "truncated").unwrap();
            for r in 0..b.num_rows() {
                match bundle.value(r) {
                    "dim_totals"
                        if matches!(value.value(r), "filtered_net" | "filtered_net_series") =>
                    {
                        totals.insert(
                            (value.value(r).to_owned(), field.value(r).to_owned()),
                            (reqs.value(r), trunc.is_valid(r) && trunc.value(r)),
                        );
                    }
                    bname @ ("filtered_net" | "filtered_net_series") => {
                        assert_eq!(v2.value(r), reqs.value(r), "{bname} {}", field.value(r));
                        if !(bname == "filtered_net" && field.value(r) == "status:pop") {
                            assert!(
                                !ttfb_hist.is_valid(r),
                                "ttfb_hist must only be set on filtered_net/status:pop, got {bname}/{}",
                                field.value(r)
                            );
                        }
                        net_rows.insert(
                            (
                                bname.to_owned(),
                                field.value(r).to_owned(),
                                bucket.value(r),
                                value.value(r).to_owned(),
                            ),
                            NetRow {
                                requests: reqs.value(r),
                                count: count.is_valid(r).then(|| count.value(r)),
                                retrans: retrans.is_valid(r).then(|| retrans.value(r)),
                                hits: hits.is_valid(r).then(|| hits.value(r)),
                                misses: misses.is_valid(r).then(|| misses.value(r)),
                                bytes: bytes.is_valid(r).then(|| bytes.value(r)),
                                label: label.is_valid(r).then(|| label.value(r).to_owned()),
                                has_rtt_hist: rtt_hist.is_valid(r),
                                has_ttfb_hist: ttfb_hist.is_valid(r),
                            },
                        );
                    }
                    _ => {}
                }
            }
        }

        let win_ms = start * 1000;
        for f in FILTERED_NET_GROUP_FIELDS {
            assert_eq!(
                totals.get(&("filtered_net".into(), f.into())).map(|t| t.1),
                Some(false),
                "missing/truncated filtered_net/{f}"
            );
        }
        for f in FILTERED_NET_SERIES_FIELDS {
            assert_eq!(
                totals
                    .get(&("filtered_net_series".into(), f.into()))
                    .map(|t| t.1),
                Some(false),
                "missing/truncated filtered_net_series/{f}"
            );
        }

        let get_net = |field: &str, key: &str| {
            net_rows
                .get(&("filtered_net".into(), field.into(), win_ms, key.into()))
                .unwrap_or_else(|| panic!("missing filtered_net/{field}/{key}"))
        };
        let us = get_net("status:country", r#"["200","US"]"#);
        assert_eq!(
            (us.requests, us.hits, us.misses, us.bytes),
            (1, Some(1), Some(0), Some(1000))
        );
        assert!(us.has_rtt_hist && !us.has_ttfb_hist);
        assert_eq!(
            get_net("status:country", r#"["200","Unknown"]"#).requests,
            1
        );

        let asn = get_net("status:asn", r#"["200","13335"]"#);
        assert_eq!(asn.requests, 2);
        assert_eq!(asn.label.as_deref(), Some("BetaNet"));
        assert!(!asn.has_ttfb_hist);

        let pop = get_net("status:pop", r#"["200","SJC"]"#);
        assert_eq!(pop.requests, 1);
        assert!(pop.has_rtt_hist && pop.has_ttfb_hist);
        assert!(!net_rows.contains_key(&(
            "filtered_net".into(),
            "status:pop".into(),
            win_ms,
            r#"["200",""]"#.into()
        )));

        assert_eq!(get_net("status:proto", r#"["200","HTTP/2"]"#).requests, 1);
        assert_eq!(get_net("status:proto", r#"["200","HTTP/3"]"#).requests, 1);
        assert_eq!(get_net("status:q_overall", r#"["200",""]"#).requests, 2);
        assert_eq!(
            get_net("status:q_region", r#"["200","US","CA"]"#).requests,
            1
        );

        let q_asn = get_net("status:q_asn", r#"["200","13335"]"#);
        assert_eq!(q_asn.requests, 2);
        assert_eq!(q_asn.label.as_deref(), Some("BetaNet"));

        assert_eq!(get_net("status:t_overall", r#"["200",""]"#).requests, 2);
        assert_eq!(get_net("status:t_proto", r#"["200","HTTP/2"]"#).requests, 1);
        let tcp = get_net("status:t_connection", r#"["200","tcp"]"#);
        assert_eq!(
            (tcp.requests, tcp.count, tcp.retrans),
            (1, Some(1), Some(1))
        );
        let quic = get_net("status:t_connection", r#"["200","quic"]"#);
        assert_eq!(
            (quic.requests, quic.count, quic.retrans),
            (1, Some(0), Some(0))
        );
        let tcp_404 = get_net("status:t_connection", r#"["404","tcp"]"#);
        assert_eq!(
            (tcp_404.requests, tcp_404.count, tcp_404.retrans),
            (1, Some(0), Some(0))
        );

        let get_series = |field: &str, bkt: i64, key: &str| {
            net_rows
                .get(&("filtered_net_series".into(), field.into(), bkt, key.into()))
                .unwrap_or_else(|| panic!("missing filtered_net_series/{field}/{key}"))
        };
        assert_eq!(
            get_series("status:overall", step0, r#"["200",""]"#).requests,
            2
        );
        assert_eq!(
            get_series("status:overall", step1, r#"["404",""]"#).requests,
            1
        );
        assert_eq!(
            get_series("status:asn", step0, r#"["200","13335"]"#)
                .label
                .as_deref(),
            Some("BetaNet")
        );
        let san_jose = get_series("status:city", step0, r#"["200","US","San Jose"]"#);
        assert_eq!(san_jose.label.as_deref(), Some("807"));
        let london = get_series("status:city", step0, r#"["200",null,"London"]"#);
        assert_eq!(london.label, None);
        assert_eq!(
            get_series("status:metro_city", step0, r#"["200","US","San Jose"]"#).requests,
            1
        );
        assert!(!net_rows.contains_key(&(
            "filtered_net_series".into(),
            "status:metro_city".into(),
            step0,
            r#"["200",null,"London"]"#.into()
        )));
        assert!(!net_rows.contains_key(&(
            "filtered_net_series".into(),
            "status:metro_city".into(),
            step1,
            r#"["404","DE","Berlin"]"#.into()
        )));
    }

    #[test]
    fn filtered_net_caps_statuses_at_k_and_marks_truncated() {
        use super::super::schema::FILTERED_NET_STATUS_K;
        use bytes::Bytes;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let start = 1_800_000_000i64;
        let t0 = start * 1000;
        let mut ts = Vec::new();
        let mut statuses = Vec::new();
        let mut countries = Vec::new();
        for s in 0..(FILTERED_NET_STATUS_K as i64 + 1) {
            ts.push(t0 + s * 1_000);
            statuses.push(200 + s);
            countries.push("US");
        }
        let columns: Vec<(&str, ArrayRef)> = vec![
            (
                "timestamp",
                Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")),
            ),
            ("status", Arc::new(Int64Array::from(statuses))),
            ("country", Arc::new(StringArray::from(countries))),
        ];
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let parquet = write_summary(&[&batch], start).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();
        let mut count = 0usize;
        let mut total = None;
        for part in reader {
            let b = part.unwrap();
            let bundle = col::<StringArray>(&b, "bundle").unwrap();
            let field = col::<StringArray>(&b, "field").unwrap();
            let value = col::<StringArray>(&b, "value").unwrap();
            let reqs = col::<Int64Array>(&b, "requests").unwrap();
            let trunc = col::<BooleanArray>(&b, "truncated").unwrap();
            for r in 0..b.num_rows() {
                if bundle.value(r) == "filtered_net" && field.value(r) == "status:country" {
                    count += 1;
                } else if bundle.value(r) == "dim_totals"
                    && value.value(r) == "filtered_net"
                    && field.value(r) == "status:country"
                {
                    total = Some((reqs.value(r), trunc.is_valid(r) && trunc.value(r)));
                }
            }
        }
        assert_eq!(count, FILTERED_NET_STATUS_K);
        assert_eq!(total, Some((FILTERED_NET_STATUS_K as i64 + 1, true)));
    }

    #[test]
    fn row_weight_handles_absent_null_invalid_and_fractional_probs() {
        use super::super::accumulators::{IpTable, Rows};
        let start = 1_800_000_000i64;
        let t0 = start * 1000;
        let no_prob = RecordBatch::try_from_iter(vec![(
            "timestamp",
            Arc::new(TimestampMillisecondArray::from(vec![t0, t0 + 1]).with_timezone("UTC"))
                as ArrayRef,
        )])
        .unwrap();
        let mut ip_table = IpTable::default();
        let rows = Rows::new(&no_prob, &mut ip_table).unwrap();
        assert_eq!((rows.row_weight(0), rows.row_weight(1)), (1, 1));

        let with_prob = RecordBatch::try_from_iter(vec![
            (
                "timestamp",
                Arc::new(
                    TimestampMillisecondArray::from(vec![
                        t0,
                        t0 + 1,
                        t0 + 2,
                        t0 + 3,
                        t0 + 4,
                        t0 + 5,
                        t0 + 6,
                    ])
                    .with_timezone("UTC"),
                ) as ArrayRef,
            ),
            (
                "sample_prob",
                Arc::new(Float64Array::from(vec![
                    None,
                    Some(f64::NAN),
                    Some(0.0),
                    Some(-0.5),
                    Some(1.0),
                    Some(0.5),
                    Some(0.001),
                ])),
            ),
        ])
        .unwrap();
        let rows = Rows::new(&with_prob, &mut ip_table).unwrap();
        let weights: Vec<usize> = (0..7).map(|i| rows.row_weight(i)).collect();
        assert_eq!(weights, [1, 1, 1, 1, 1, 2, 100]);
    }

    #[test]
    fn summary_parity_for_asn_keys_shield_routes_cache_reuse_asset_urls_and_insight_hlls() {
        use crate::ingest::hll::{hash as hll_hash, Hll, SPARSE_MAX};
        use bytes::Bytes;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let start = 1_800_000_000i64;
        let t0 = start * 1000;
        let batch_a = RecordBatch::try_from_iter(vec![
            (
                "timestamp",
                Arc::new(
                    TimestampMillisecondArray::from(vec![t0, t0 + 1_000, t0 + 2_000, t0 + 3_000])
                        .with_timezone("UTC"),
                ) as ArrayRef,
            ),
            (
                "ip",
                Arc::new(StringArray::from(vec![
                    Some("192.0.2.10"),
                    Some("192.0.2.10"),
                    Some("198.51.100.20"),
                    Some("203.0.113.30"),
                ])),
            ),
            (
                "status",
                Arc::new(Int64Array::from(vec![
                    Some(200),
                    Some(404),
                    Some(502),
                    Some(401),
                ])),
            ),
            (
                "cache",
                Arc::new(StringArray::from(vec![
                    Some("hit-stale"),
                    Some("MISS"),
                    Some("   "),
                    Some("MISS"),
                ])),
            ),
            (
                "cache_status",
                Arc::new(StringArray::from(vec![
                    Some(""),
                    Some("hit"),
                    None,
                    Some("PASS"),
                ])),
            ),
            (
                "asn",
                Arc::new(Int64Array::from(vec![
                    Some(64512),
                    Some(64512),
                    Some(64513),
                    Some(64514),
                ])),
            ),
            (
                "url",
                Arc::new(StringArray::from(vec![
                    Some("/app.js"),
                    Some("/login"),
                    Some("/api/v1/data"),
                    Some("/login"),
                ])),
            ),
            (
                "content_encoding",
                Arc::new(StringArray::from(vec![
                    Some("NONE"),
                    Some("gzip"),
                    Some("Identity"),
                    Some("br"),
                ])),
            ),
            (
                "resp_bytes",
                Arc::new(Int64Array::from(vec![
                    Some(2048),
                    Some(512),
                    Some(4096),
                    Some(128),
                ])),
            ),
            (
                "ttl",
                Arc::new(Float64Array::from(vec![
                    Some(120.0),
                    Some(120.0),
                    Some(300.0),
                    Some(7200.0),
                ])),
            ),
            (
                "content_type",
                Arc::new(StringArray::from(vec![
                    Some("application/javascript"),
                    Some("text/html"),
                    Some("application/json"),
                    Some("text/plain"),
                ])),
            ),
            (
                "edge",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    Some(true),
                    Some(false),
                ])),
            ),
            (
                "pop",
                Arc::new(StringArray::from(vec![
                    Some("AAA"),
                    Some("BBB"),
                    Some("AAA"),
                    Some("CCC"),
                ])),
            ),
            (
                "rid",
                Arc::new(StringArray::from(vec![Some("r1"), None, Some("r2"), None])),
            ),
            (
                "prid",
                Arc::new(StringArray::from(vec![None, Some("r1"), None, Some("r2")])),
            ),
            (
                "ottfb",
                Arc::new(Int64Array::from(vec![
                    Some(20_000),
                    Some(12_000),
                    Some(10_000),
                    Some(15_000),
                ])),
            ),
            (
                "ja4",
                Arc::new(StringArray::from(vec![
                    Some("fp-a"),
                    Some("fp-a"),
                    Some("fp-b"),
                    Some("fp-a"),
                ])),
            ),
            (
                "ua",
                Arc::new(StringArray::from(vec![
                    Some("Mozilla/5.0 Chrome/120.0.0.0"),
                    Some("Mozilla/5.0 Chrome/120.0.0.0"),
                    Some("Mozilla/5.0 Chrome/135.0.0.0"),
                    Some("Mozilla/5.0 Chrome/120.0.0.0"),
                ])),
            ),
            (
                "sample_prob",
                Arc::new(Float64Array::from(vec![
                    Some(1.0),
                    Some(0.5),
                    Some(1.0),
                    Some(1.0),
                ])),
            ),
        ])
        .unwrap();

        // Second batch uses string-typed asn matching 64513 to verify cross-batch key merging.
        let batch_b = RecordBatch::try_from_iter(vec![
            (
                "timestamp",
                Arc::new(TimestampMillisecondArray::from(vec![t0 + 4_000]).with_timezone("UTC"))
                    as ArrayRef,
            ),
            ("asn", Arc::new(StringArray::from(vec![Some("64513")]))),
            ("elapsed", Arc::new(Int64Array::from(vec![Some(5_000)]))),
        ])
        .unwrap();

        let parquet = write_summary(&[&batch_a, &batch_b], start).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(parquet))
            .unwrap()
            .build()
            .unwrap();

        let mut overview_hits = None;
        let mut overview_misses = None;
        let mut series_asn: BTreeMap<String, i64> = BTreeMap::new();
        let mut url_asn: BTreeMap<String, i64> = BTreeMap::new();
        let mut shield_routes: BTreeMap<String, (i64, i64)> = BTreeMap::new();
        let mut large_assets: BTreeMap<String, (i64, i64)> = BTreeMap::new();
        let mut low_ttl_assets: BTreeMap<String, (i64, f64)> = BTreeMap::new();
        let mut ins_urls: BTreeMap<String, (i64, i64, i64, i64, i64)> = BTreeMap::new();
        let mut fv_cache: BTreeMap<String, i64> = BTreeMap::new();
        let mut stale_sketch: Option<Vec<u8>> = None;
        let mut rfd_ja4_ips: Option<Vec<u8>> = None;
        let mut rfd_ja4_asns: Option<Vec<u8>> = None;

        for part in reader {
            let b = part.unwrap();
            let bundle = col::<StringArray>(&b, "bundle").unwrap();
            let field = col::<StringArray>(&b, "field").unwrap();
            let value = col::<StringArray>(&b, "value").unwrap();
            let reqs = col::<Int64Array>(&b, "requests").unwrap();
            let errs = col::<Int64Array>(&b, "errors").unwrap();
            let s5 = col::<Int64Array>(&b, "status_5xx").unwrap();
            let hits = col::<Int64Array>(&b, "hit_requests").unwrap();
            let misses = col::<Int64Array>(&b, "miss_requests").unwrap();
            let passes = col::<Int64Array>(&b, "pass_requests").unwrap();
            let bytes = col::<Int64Array>(&b, "resp_bytes_sum").unwrap();
            let ttl_sum = col::<Float64Array>(&b, "ttl_sum").unwrap();
            let auth_sketch = col::<BinaryArray>(&b, "auth_path_sketch").unwrap();
            let nf_sketch = col::<BinaryArray>(&b, "not_found_path_sketch").unwrap();

            for r in 0..b.num_rows() {
                match bundle.value(r) {
                    "overview" => {
                        overview_hits = Some(hits.value(r));
                        overview_misses = Some(misses.value(r));
                    }
                    "series5" if field.value(r) == "asn" => {
                        *series_asn.entry(value.value(r).to_owned()).or_default() += reqs.value(r);
                    }
                    "urls" if field.value(r) == "asn" => {
                        url_asn.insert(value.value(r).to_owned(), reqs.value(r));
                    }
                    "shield_routes" if field.value(r) == "route" => {
                        shield_routes
                            .insert(value.value(r).to_owned(), (reqs.value(r), errs.value(r)));
                    }
                    "asset_urls" if field.value(r) == "large" => {
                        large_assets
                            .insert(value.value(r).to_owned(), (reqs.value(r), bytes.value(r)));
                    }
                    "asset_urls" if field.value(r) == "low_ttl" => {
                        low_ttl_assets
                            .insert(value.value(r).to_owned(), (reqs.value(r), ttl_sum.value(r)));
                    }
                    "ins_url" if field.value(r) == "url" => {
                        ins_urls.insert(
                            value.value(r).to_owned(),
                            (
                                reqs.value(r),
                                errs.value(r),
                                s5.value(r),
                                hits.value(r),
                                passes.value(r),
                            ),
                        );
                    }
                    "filtered_value" if field.value(r) == "status:cache" => {
                        fv_cache.insert(value.value(r).to_owned(), reqs.value(r));
                    }
                    "ins_ip"
                        if field.value(r) == "stale_browser" && value.value(r) == "Chrome 120" =>
                    {
                        stale_sketch = auth_sketch
                            .is_valid(r)
                            .then(|| auth_sketch.value(r).to_vec());
                    }
                    "ins_ip" if field.value(r) == "rfd_ja4" && value.value(r) == "fp-a" => {
                        rfd_ja4_ips = auth_sketch
                            .is_valid(r)
                            .then(|| auth_sketch.value(r).to_vec());
                        rfd_ja4_asns = nf_sketch.is_valid(r).then(|| nf_sketch.value(r).to_vec());
                    }
                    _ => {}
                }
            }
        }

        // Row 1 has sample_prob=0.5 (weight 2), so overview counts cache column (not cache_status):
        // hit-stale (1) + MISS (2 + 1) = 1 hit, 3 misses.
        assert_eq!((overview_hits, overview_misses), (Some(1), Some(3)));
        // filtered_value uses COALESCE(NULLIF(cache_status, ''), cache):
        // 200: empty cache_status -> HIT (1), 404: cache_status=hit -> HIT (2),
        // 502: whitespace-only cache -> "" (1), 401: cache_status=PASS -> PASS (1).
        assert_eq!(fv_cache.get(r#"["200","HIT"]"#), Some(&1));
        assert_eq!(fv_cache.get(r#"["404","HIT"]"#), Some(&2));
        assert_eq!(fv_cache.get(r#"["502",""]"#), Some(&1));
        assert_eq!(fv_cache.get(r#"["401","PASS"]"#), Some(&1));

        // series5/asn uses i64 keys; urls/asn merges Int64(64513) and Utf8("64513").
        assert_eq!(series_asn.get("64512"), Some(&3));
        assert_eq!(series_asn.get("64513"), Some(&2));
        assert_eq!(series_asn.get("64514"), Some(&1));
        assert_eq!(url_asn.get("64512"), Some(&3));
        assert_eq!(url_asn.get("64513"), Some(&2));
        assert_eq!(url_asn.get("64514"), Some(&1));

        // shield_routes keys by (&str, &str), multiplying weighted shield row 1 (weight 2)
        // and counting negative overhead (10000 - 15000) as error.
        assert_eq!(shield_routes.get(r#"["AAA","BBB"]"#), Some(&(2, 0)));
        assert_eq!(shield_routes.get(r#"["AAA","CCC"]"#), Some(&(1, 1)));

        // asset_urls lazy allocations: large matches NONE/Identity case-insensitively;
        // low_ttl excludes HITs (including cache_status="hit" on row 1), keeps empty
        // cache_status (skip_empty=false) on row 0, and keeps whitespace-only cache on row 2.
        assert_eq!(
            large_assets.get(r#"["/app.js","JavaScript","none"]"#),
            Some(&(1, 2048))
        );
        assert_eq!(
            large_assets.get(r#"["/api/v1/data","JSON","identity"]"#),
            Some(&(1, 4096))
        );
        assert_eq!(large_assets.len(), 2);
        assert_eq!(
            low_ttl_assets.get(r#"["/app.js","JavaScript",""]"#),
            Some(&(1, 120.0))
        );
        assert_eq!(
            low_ttl_assets.get(r#"["/api/v1/data","JSON","   "]"#),
            Some(&(1, 300.0))
        );
        assert_eq!(low_ttl_assets.len(), 2);

        // ins_url folds error count (404 weight 2 + 401 weight 1 = 3) into ins_urls pass.
        assert_eq!(ins_urls.get("/app.js"), Some(&(1, 0, 0, 1, 0)));
        assert_eq!(ins_urls.get("/login"), Some(&(3, 3, 0, 0, 0)));
        assert_eq!(ins_urls.get("/api/v1/data"), Some(&(1, 1, 1, 0, 0)));

        // Insight HLL sketches match direct incremental Hll::add_hash byte-for-byte.
        let mut want_ips = Hll::default();
        want_ips.add_hash(hll_hash("192.0.2.10"));
        want_ips.add_hash(hll_hash("203.0.113.30"));
        let mut want_asns = Hll::default();
        want_asns.add_hash(hll_hash("64512"));
        want_asns.add_hash(hll_hash("64514"));
        assert_eq!(
            stale_sketch.as_deref(),
            Some(want_ips.to_bytes().as_slice())
        );
        assert_eq!(rfd_ja4_ips.as_deref(), Some(want_ips.to_bytes().as_slice()));
        assert_eq!(
            rfd_ja4_asns.as_deref(),
            Some(want_asns.to_bytes().as_slice())
        );

        // Verify write_insights HLL promotion past SPARSE_MAX matches direct Hll::add_hash.
        let n = SPARSE_MAX + 50;
        let ts: Vec<i64> = (0..n).map(|i| t0 + i as i64).collect();
        let ips: Vec<String> = (0..n)
            .map(|i| format!("198.51.{}.{}", (i / 250) % 250, i % 250))
            .collect();
        let uas = vec!["Mozilla/5.0 Chrome/119.0.0.0"; n];
        let dense_batch = RecordBatch::try_from_iter(vec![
            (
                "timestamp",
                Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")) as ArrayRef,
            ),
            ("ip", Arc::new(StringArray::from(ips.clone()))),
            ("ua", Arc::new(StringArray::from(uas))),
        ])
        .unwrap();
        let dense_pq = write_summary(&[&dense_batch], start).unwrap();
        let dense_reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(dense_pq))
            .unwrap()
            .build()
            .unwrap();
        let mut got_dense = None;
        for part in dense_reader {
            let b = part.unwrap();
            let bundle = col::<StringArray>(&b, "bundle").unwrap();
            let field = col::<StringArray>(&b, "field").unwrap();
            let value = col::<StringArray>(&b, "value").unwrap();
            let auth_sketch = col::<BinaryArray>(&b, "auth_path_sketch").unwrap();
            for r in 0..b.num_rows() {
                if bundle.value(r) == "ins_ip"
                    && field.value(r) == "stale_browser"
                    && value.value(r) == "Chrome 119"
                {
                    got_dense = Some(auth_sketch.value(r).to_vec());
                }
            }
        }
        let mut want_dense = Hll::default();
        for ip in &ips {
            want_dense.add_hash(hll_hash(ip));
        }
        assert!(want_dense.is_dense());
        assert_eq!(got_dense.as_deref(), Some(want_dense.to_bytes().as_slice()));
    }
}
