use super::driver::*;
use super::keys::*;
use super::merge::{Op::Merge, *};
use super::partial_io::*;
use super::shield_join::*;
use crate::admin::FosResponse;
use crate::ingest::convert;
use crate::ingest::request_plan::request_catalog_plan_id;
use crate::ingest::{
    convert::FastMap,
    hist::Hist,
    request_plan::current_request_catalog_plan_id,
    storage::{Store, CDN_READ_LIMIT},
    summary::{self, Hll, Out, C, V},
};
use arrow_array::{Array, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, file::metadata::KeyValue};
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};

fn exact_i64_col(batch: &RecordBatch, name: &str) -> Option<Int64Array> {
    let arr = crate::ingest::arrow::col::<Float64Array>(batch, name)?;
    Some(Int64Array::from_iter((0..arr.len()).map(|i| {
        arr.is_valid(i).then(|| {
            let v = arr.value(i);
            assert!(
                v.is_finite() && v.fract() == 0.0,
                "{name}[{i}]={v} not exact int"
            );
            v as i64
        })
    })))
}

pub(super) fn window(offset: i64, custom: bool) -> Vec<u8> {
    let base = 1_800_000_000 + offset;
    let mut plain = Vec::new();
    for i in 0..3 {
        plain.extend_from_slice(
            serde_json::json!({"timestamp": time::OffsetDateTime::from_unix_timestamp(base + i).unwrap().format(&time::format_description::well_known::Rfc3339).unwrap(), "tenant": "acme"})
                .to_string()
                .as_bytes(),
        );
        plain.push(b'\n');
    }
    let gz = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
    let schema = convert::RequestSchema::new(if custom {
        vec![convert::CustomColumn {
            name: "tenant".into(),
            kind: convert::Kind::Utf8,
            slot_only: false,
            legacy_slot: None,
        }]
    } else {
        Vec::new()
    });
    let rows = convert::convert_object_capped(&gz, 300, base, u64::MAX, &schema).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    summary::write_summary(&[&batch], base).unwrap()
}

fn tenant_total(bytes: Vec<u8>) -> Option<f64> {
    let mut acc = Acc::default();
    acc.fold(bytes, 1).unwrap();
    acc.fields
        .get("tenant")
        .filter(|f| acc.covered("tenant", f))
        .map(|f| f.total)
}

pub(super) fn shield_window(
    offset: i64,
    legs: &[(bool, &str, &str, i64)],
    sampled: bool,
) -> Vec<u8> {
    let start = 1_800_000_000 + offset;
    let mut bits = [0_u8; 32];
    bits[31] = 128;
    for field in crate::catalog::data()["fields"].as_array().unwrap() {
        if matches!(
            field["id"].as_str(),
            Some("edge" | "pop" | "rid" | "prid" | "ottfb" | "sample_prob")
        ) {
            let slot = field["wire_slot"].as_u64().unwrap() as usize;
            bits[slot / 8] |= 1 << (slot % 8);
        }
    }
    let mut input = Vec::new();
    for &(edge, pop, id, us) in legs {
        let row = serde_json::json!({
            "timestamp": time::OffsetDateTime::from_unix_timestamp(start).unwrap().format(&time::format_description::well_known::Rfc3339).unwrap(),
            "edge": edge, "pop": pop, "ottfb": us, "rid": if edge { id } else { "child" },
            "prid": if edge { "" } else { id }, "sample_prob": if sampled { 0.5 } else { 1.0 },
            "_fla_source_fields_v1": format!("{}:", hex::encode(bits)),
        });
        serde_json::to_writer(&mut input, &row).unwrap();
        input.push(b'\n');
    }
    let compressed = zstd::stream::encode_all(input.as_slice(), 1).unwrap();
    let rows = convert::convert_object(&compressed, 60, start).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    summary::write_summary(&[&batch], start).unwrap()
}

#[test]
fn shield_routes_join_separate_pop_shards_through_partial_hour_and_day() {
    let start = 1_800_000_000;
    let edge = shield_window(0, &[(true, "CHI", "a", 120_000)], false);
    let shield = shield_window(
        60,
        &[(false, "IAD", "a", 95_000), (false, "IAD", "a", 85_000)],
        false,
    );
    let local = shield_window(
        300,
        &[(true, "CHI", "b", 130_000), (false, "IAD", "b", 90_000)],
        false,
    );
    let mut acc = Acc::default();
    acc.fold(edge.clone(), 1).unwrap();
    let mut resumed = Acc::decode_partial(&acc.encode_partial(), Unit::Hour).unwrap();
    resumed.fold(shield.clone(), 1).unwrap();
    resumed.fold(local.clone(), 1).unwrap();
    let mut resumed = Acc::decode_partial(&resumed.encode_partial(), Unit::Hour).unwrap();
    resumed.prune();
    let hour = resumed.finish(start, Unit::Hour).unwrap();
    assert_eq!(
        hour,
        merge(&[&edge, &shield, &local], start, Unit::Hour).unwrap()
    );
    let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
    for file in [hour, day] {
        let mut decoded = Acc::new(Unit::Day);
        decoded.fold(file, 1).unwrap();
        let routes = &decoded.groups[group_index("shield_routes").unwrap()];
        let cells = &routes["route"].values.untimed()[r#"["CHI","IAD"]"#];
        assert_eq!(GroupAcc::requests_cells(cells), 3.0);
        let h = match &cells[1] {
            Cell::H(h) => h.as_ref().clone(),
            Cell::PackedHist(bytes) => Hist::from_bytes(bytes).unwrap(),
            _ => panic!("missing overhead distribution"),
        };
        assert_eq!((h.count(), h.min, h.max), (3, 25_000, 40_000));
        assert!(routes.contains_key("!complete_v2"));
    }
}

#[test]
fn shield_routes_never_certify_unresolved_sampled_or_legacy_inputs() {
    let start = 1_800_000_000;
    let edge = shield_window(0, &[(true, "CHI", "a", 120_000)], false);
    let shield = shield_window(0, &[(false, "IAD", "a", 95_000)], false);
    let good = merge(&[&shield, &edge], start, Unit::Hour).unwrap();
    let certified = |file| {
        let mut decoded = Acc::new(Unit::Day);
        decoded.fold(file, 1).unwrap();
        decoded.groups[group_index("shield_routes").unwrap()].contains_key("!complete_v2")
    };
    assert!(certified(good.clone()));
    for bad in [
        shield_window(60, &[(false, "IAD", "unmatched", 1)], false),
        shield_window(60, &[(false, "IAD", "a", 1)], true),
        window(60, false),
    ] {
        let hour = merge(&[&shield, &edge, &bad], start, Unit::Hour).unwrap();
        assert!(!certified(hour.clone()));
        assert!(!certified(
            merge(&[&good, &hour], start, Unit::Day).unwrap()
        ));
    }
}

#[test]
fn shield_routes_reject_a_request_with_two_edges_in_reach_and_negative_overhead() {
    let start = 1_800_000_000;
    let first = shield_window(
        0,
        &[(true, "CHI", "a", 120_000), (false, "IAD", "a", 95_000)],
        false,
    );
    let later = shield_window(300, &[(true, "SEA", "later", 100_000)], false);
    let mut acc = Acc::new(Unit::Hour);
    acc.fold(first, 1).unwrap();
    acc.fold(later, 1).unwrap();
    let partial = acc.encode_partial();
    let mut proofs = Vec::new();
    for legs in [
        vec![(true, "LAX", "a", 100_000)],
        vec![(true, "LAX", "later", 10_000), (false, "IAD", "later", 1)],
        vec![(true, "LAX", "later", 10_000)],
        vec![(true, "LAX", "b", 1), (false, "IAD", "b", 10_000)],
        vec![(true, "LAX", "b", 10_000), (false, "IAD", "b", 1)],
    ] {
        let mut resumed = Acc::decode_partial(&partial, Unit::Hour).unwrap();
        resumed.fold(shield_window(600, &legs, false), 1).unwrap();
        let hour = resumed.finish(start, Unit::Hour).unwrap();
        let mut result = Acc::new(Unit::Day);
        result.fold(hour, 1).unwrap();
        let routes = &result.groups[group_index("shield_routes").unwrap()];
        proofs.push((
            routes.contains_key("!complete_v1"),
            routes.contains_key("!complete_v2"),
        ));
    }
    assert_eq!(
        proofs,
        [
            (false, true),
            (false, false),
            (false, true),
            (false, false),
            (false, true)
        ]
    );
}

/// One leg of request `id`, as window summaries store it.
fn shield_leg(id: u64, edge: bool, pop: &str, us: u32) -> [u8; summary::SHIELD_LEG_BYTES] {
    // A bijection of `id`, so two requests never share a prefix.
    let mix = |v: u64| {
        (v ^ (v >> 31))
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .rotate_left(29)
    };
    let mut leg = [0; summary::SHIELD_LEG_BYTES];
    leg[..8].copy_from_slice(&mix(id + 1).to_le_bytes());
    leg[8..16].copy_from_slice(&mix(id + 1).wrapping_mul(3).to_le_bytes());
    leg[16..19].copy_from_slice(pop.as_bytes());
    leg[19] = u8::from(edge);
    leg[20..].copy_from_slice(&us.to_le_bytes());
    leg
}

/// A window summary at `offset` seconds into the hour whose requests are `legs`.
fn leg_window(offset: i64, legs: &[u8]) -> Vec<u8> {
    let small = shield_window(offset, &[(true, "CHI", "x", 1)], false);
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(small)).unwrap();
    let schema = builder.schema().clone();
    let version = KeyValue::new(
        "flp_summary".to_owned(),
        Some(summary::SUMMARY_VERSION.to_owned()),
    );
    let mut writer =
        convert::SummaryBatchWriter::try_new(schema.clone(), vec![version], false).unwrap();
    let requests = schema.index_of("requests").unwrap();
    let join = schema.index_of(summary::SHIELD_JOIN).unwrap();
    for batch in builder.build().unwrap() {
        let batch = batch.unwrap();
        let held = crate::ingest::arrow::col::<arrow_array::BinaryArray>(&batch, "shield_join_v1")
            .unwrap();
        let counts = crate::ingest::arrow::col::<Float64Array>(&batch, "requests").unwrap();
        let rows = 0..batch.num_rows();
        let mut columns = batch.columns().to_vec();
        columns[requests] = std::sync::Arc::new(Float64Array::from_iter(rows.clone().map(|i| {
            if held.is_valid(i) {
                Some((legs.len() / summary::SHIELD_LEG_BYTES) as f64)
            } else {
                counts.is_valid(i).then(|| counts.value(i))
            }
        })));
        columns[join] = std::sync::Arc::new(arrow_array::BinaryArray::from_iter(
            rows.map(|i| held.is_valid(i).then_some(legs)),
        ));
        writer
            .write_row_group(&RecordBatch::try_new(schema.clone(), columns).unwrap())
            .unwrap();
    }
    writer.finish().unwrap()
}

const BUSY_FILES: usize = 12;
const BUSY_MINUTE_PAIRS: u64 = 12_000;

/// Every request of a busy hour, by minute and then by file. Each minute has 24,000 edge requests
/// that the edge answered and 12,000 that reached a shield, and each kind of POP writes files of
/// its own. A shield request logged just after its minute ended is in the next minute's file.
fn busy_hour(minutes: u64) -> Vec<Vec<Vec<u8>>> {
    const EDGES: [&str; 9] = [
        "CHI", "LAX", "SEA", "AMS", "FRA", "LHR", "NRT", "SYD", "GRU",
    ];
    const SHIELDS: [&str; 3] = ["IAD", "PDX", "CDG"];
    let mut hour = vec![vec![Vec::new(); BUSY_FILES]; minutes as usize];
    for minute in 0..minutes {
        for n in 0..3 * BUSY_MINUTE_PAIRS {
            let id = minute * 3 * BUSY_MINUTE_PAIRS + n;
            let at = (n % EDGES.len() as u64) as usize;
            hour[minute as usize][at].extend_from_slice(&shield_leg(id, true, EDGES[at], 90_000));
            if n < BUSY_MINUTE_PAIRS {
                let late = n < 20 && minute + 1 < minutes;
                let shield = (n / 9 % SHIELDS.len() as u64) as usize;
                hour[(minute + u64::from(late)) as usize][EDGES.len() + shield]
                    .extend_from_slice(&shield_leg(id, false, SHIELDS[shield], 50_000));
            }
        }
    }
    hour
}

fn busy_windows(hour: &[Vec<Vec<u8>>]) -> impl Iterator<Item = Vec<u8>> + '_ {
    hour.iter().enumerate().flat_map(|(minute, files)| {
        files
            .iter()
            .map(move |legs| leg_window(minute as i64 * 60, legs))
    })
}

fn shield_route_total(bundle: Vec<u8>) -> Option<f64> {
    let mut decoded = Acc::new(Unit::Day);
    decoded.fold(bundle, 1).unwrap();
    let routes = &decoded.groups[group_index("shield_routes").unwrap()];
    routes
        .contains_key(SHIELD_ROUTE_PROOF)
        .then(|| routes["route"].total)
}

#[test]
fn a_busy_hour_certifies_its_shield_routes() {
    let windows = busy_hour(60);
    let hour = TreeHour::new(busy_windows(&windows));
    let (bundle, _) = hour.bundle(32);
    assert_eq!(
        shield_route_total(bundle),
        Some((60 * BUSY_MINUTE_PAIRS) as f64)
    );
}

#[test]
fn a_busy_hour_with_one_unpaired_shield_request_stays_uncertified() {
    let mut windows = busy_hour(4);
    let hour = TreeHour::new(busy_windows(&windows));
    assert_eq!(
        shield_route_total(hour.bundle(32).0),
        Some((4 * BUSY_MINUTE_PAIRS) as f64)
    );
    // Its edge request's log line never arrived.
    windows[2][BUSY_FILES - 1].extend_from_slice(&shield_leg(u64::MAX / 2, false, "CDG", 1));
    let hour = TreeHour::new(busy_windows(&windows));
    assert_eq!(shield_route_total(hour.bundle(32).0), None);
}

#[test]
fn shield_partial_supports_a_full_hour_at_100_rps_within_retry_limit() {
    let mut join = ShieldJoin::default();
    let mut routes = GroupAcc::default();
    let mut legs = Vec::new();
    for minute in 0..60_i64 {
        legs.clear();
        for i in 0..6_000_i64 {
            let edge = i != 5_999;
            let id = minute * 6_000 + i.min(5_998);
            legs.extend_from_slice(&Sha256::digest(id.to_le_bytes())[..16]);
            legs.extend_from_slice(if edge { b"CHI" } else { b"IAD" });
            legs.push(u8::from(edge));
            legs.extend_from_slice(&u32::from(edge).to_le_bytes());
        }
        join.push(minute * 60_000, &legs, &mut routes)
            .unwrap_or_else(|| panic!("lost join at minute {minute}"));
    }
    // Measure the guard alongside pruned, high-cardinality summary groups.
    let mut acc = Acc::new(Unit::Hour);
    for i in 0..12 {
        acc.fold(live_window(i * 300, 400), 1).unwrap();
        acc.prune();
    }
    acc.shield_join = Some(join);
    let group = group_index("shield_routes").unwrap();
    acc.groups[group].insert("!pending".into(), routes);
    let packed = acc.encode_packed_ref(CDN_READ_LIMIT).unwrap();
    let size: usize = packed.iter().map(Vec::len).sum();
    assert!(
        size < super::super::storage::RETRYABLE_PAYLOAD_LIMIT,
        "{size}"
    );
    let mut resumed = Acc::decode_packed_partial(packed, Unit::Hour).unwrap();
    let mut routes = resumed.groups[group].remove("!pending").unwrap();
    resumed
        .shield_join
        .as_mut()
        .unwrap()
        .finish(&mut routes)
        .unwrap();
    assert_eq!(routes.total, 60.0);
}

#[test]
fn shield_partial_multipart_roundtrips_under_partial_part_limit() {
    let mut join = ShieldJoin::default();
    let mut routes = GroupAcc::default();
    let mut legs = Vec::new();
    for minute in 0..60_i64 {
        legs.clear();
        for i in 0..6_000_i64 {
            let edge = i != 5_999;
            let id = minute * 6_000 + i.min(5_998);
            legs.extend_from_slice(&Sha256::digest(id.to_le_bytes())[..16]);
            legs.extend_from_slice(if edge { b"CHI" } else { b"IAD" });
            legs.push(u8::from(edge));
            legs.extend_from_slice(&u32::from(edge).to_le_bytes());
        }
        join.push(minute * 60_000, &legs, &mut routes).unwrap();
    }
    let mut acc = Acc::new(Unit::Hour);
    for i in 0..12 {
        acc.fold(live_window(i * 300, 400), 1).unwrap();
        acc.prune();
    }
    // Add extra high-cardinality url rows so the compressed partial spans > 1 object at 4 MiB
    // (or verify exact multi-part split at 512 KiB).
    let urls_idx = GROUPS.iter().position(|g| g.name == "urls").unwrap();
    let url_acc = acc.group_acc(urls_idx, "url");
    for i in 0..45_000_i64 {
        let a = hex::encode(Sha256::digest(i.to_le_bytes()));
        let b = hex::encode(Sha256::digest((i + 1_000_000).to_le_bytes()));
        url_acc.values.untimed_mut().insert(
            format!("/edge/shield/{a}/{b}"),
            vec![Cell::I(1), Cell::I(2), Cell::I(3), Cell::I(4)],
        );
    }
    acc.shield_join = Some(join);
    let group = group_index("shield_routes").unwrap();
    acc.groups[group].insert("!pending".into(), routes);
    let expected = acc.shield_join.clone();
    let packed = acc.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();
    assert!(
        packed.len() >= 2,
        "expected multi-part packed partial, got {}",
        packed.len()
    );
    let resumed = Acc::decode_packed_partial(packed, Unit::Hour).unwrap();
    assert_eq!(resumed.shield_join, expected);
}

#[test]
fn holding_too_many_legs_only_drops_the_proof() {
    let legs = |ids: std::ops::Range<u64>| -> Vec<u8> {
        ids.flat_map(|id| shield_leg(id, true, "CHI", 1)).collect()
    };
    let max = MAX_HELD_LEGS as u64;
    let mut acc = Acc::new(Unit::Hour);
    let mut join = ShieldJoin::default();
    let mut routes = GroupAcc::default();
    join.push(0, &legs(0..max), &mut routes).unwrap();
    acc.shield_join = Some(join);
    acc.fold(shield_window(0, &[(true, "SEA", "b", 1)], false), 1)
        .unwrap();
    assert!(acc.shield_join.is_none());
    let hour = acc.finish(1_800_000_000, Unit::Hour).unwrap();
    let mut result = Acc::new(Unit::Day);
    result.fold(hour.clone(), 1).unwrap();
    assert_eq!(result.fields["pop"].total, 1.0);
    assert_eq!(shield_route_total(hour), None);

    // Minutes that later sources cannot reach any more do not count.
    let mut join = ShieldJoin::default();
    for minute in 0..5 {
        join.push(minute * 60_000, &legs(0..max / 2), &mut routes)
            .unwrap();
    }
    assert_eq!(join.held() as u64, max / 2 * 2);
}

/// The previous hour's last requests, then this hour's first ones.
fn hour_end(edges: &[(i64, u64)]) -> Vec<u8> {
    let mut join = ShieldJoin::default();
    let mut routes = GroupAcc::default();
    for &(ms, id) in edges {
        join.push(ms, &shield_leg(id, true, "CHI", 900), &mut routes)
            .unwrap();
    }
    join.last_edges(3_600_000).unwrap()
}

#[test]
fn a_join_leaves_only_the_first_minute_to_the_previous_hour() {
    let run = |legs: &[(i64, u64, bool)]| {
        let mut join = ShieldJoin::default();
        let mut routes = GroupAcc::default();
        for &(ms, id, edge) in legs {
            let pop = if edge { "CHI" } else { "IAD" };
            join.push(ms, &shield_leg(id, edge, pop, 100), &mut routes)
                .unwrap();
        }
        let paired = join.finish(&mut routes).is_some();
        (join, routes, paired)
    };
    let first = [(0, 1, false), (0, 2, true), (59_000, 2, false)];
    let (mut join, mut routes, paired) = run(&first);
    assert!(paired);
    assert_eq!((join.early.len(), routes.total), (1, 1.0));
    // Only the last minute's edge requests, or the last window's, are in reach.
    join.join_previous(&hour_end(&[(3_480_000, 1), (3_540_000, 3)]), &mut routes);
    assert_eq!((join.early.len(), join.lost), (1, false));
    join.join_previous(&hour_end(&[(3_300_000, 1)]), &mut routes);
    assert_eq!((join.early.len(), routes.total, join.lost), (0, 2.0, false));

    let (mut join, mut routes, _) = run(&first);
    join.join_previous(&hour_end(&[(3_540_000, 1), (3_540_000, 1)]), &mut routes);
    assert!(join.lost, "two edge requests");
    let (mut join, mut routes, _) = run(&first);
    join.join_previous(&hour_end(&[(3_540_000, 1)])[..18], &mut routes);
    assert!(join.lost, "a torn object");

    let (join, _, paired) = run(&[(0, 2, true), (60_000, 1, false), (3_599_000, 4, true)]);
    assert!(!paired);
    // The hour that lost its own proof does not cost the next one its.
    assert_eq!(join.last_edges(3_600_000).unwrap().len(), 4 + 15);
}

#[test]
fn an_hour_pairs_its_first_shield_requests_with_the_previous_hours_last_edge_requests() {
    let end_key = hour_end_key("processed/summary/request/", TreeHour::START - 3_600);
    // One long fold, then a tree.
    for minutes in [8, SUB_BUNDLE_MIN as i64 + 4] {
        let pairs = |start: i64, extra: Option<(i64, bool)>| {
            (0..minutes).map(move |minute| {
                let id = (start + minute * 60) as u64;
                let mut legs = shield_leg(id, true, "CHI", 90_000).to_vec();
                legs.extend_from_slice(&shield_leg(id, false, "IAD", 50_000));
                if let Some((_, edge)) = extra.filter(|(at, _)| *at == minute) {
                    let pop = if edge { "SEA" } else { "IAD" };
                    legs.extend_from_slice(&shield_leg(7, edge, pop, 60_000));
                }
                leg_window(start - TreeHour::START + minute * 60, &legs)
            })
        };
        let before = |extra| {
            let start = TreeHour::START - minutes * 60;
            let mut hour = TreeHour::new(pairs(start, extra));
            hour.start = TreeHour::START - 3_600;
            let total = shield_route_total(hour.bundle(32).0);
            let end = hour.rt.objects.borrow().get(&end_key).cloned();
            (total, end)
        };
        let after = |end: Option<Vec<u8>>| {
            let hour = TreeHour::new(pairs(TreeHour::START, Some((0, false))));
            hour.rt
                .objects
                .borrow_mut()
                .extend(end.map(|end| (end_key.clone(), end)));
            shield_route_total(hour.bundle(32).0)
        };
        let (total, end) = before(Some((minutes - 1, true)));
        assert_eq!(total, Some(minutes as f64));
        assert_eq!(after(end.clone()), Some((minutes + 1) as f64));

        // A snapshot of the open hour is certified too, but it is no end for the next hour.
        if minutes == 8 {
            let mut hour = TreeHour::new(pairs(TreeHour::START, Some((0, false))));
            hour.open = true;
            hour.rt
                .objects
                .borrow_mut()
                .insert(end_key.clone(), end.clone().unwrap());
            hour.pass(32, &BTreeMap::new());
            let objects = hour.rt.objects.borrow();
            let snapshot = objects.iter().find(|(k, _)| k.contains("open_bundle="));
            assert_eq!(
                shield_route_total(snapshot.unwrap().1.clone()),
                Some((minutes + 1) as f64)
            );
            assert_eq!(objects.keys().filter(|k| k.contains("edges/")).count(), 1);
        }

        // The edge request was never logged, or the hour before is not bundled yet.
        let (total, end) = before(None);
        assert_eq!(total, Some(minutes as f64));
        assert!(end.is_some());
        assert_eq!(after(end), None);
        assert_eq!(after(None), None);
        assert_eq!(after(Some(b"torn".to_vec())), None);
    }
}

#[test]
fn only_a_shielded_hour_saves_its_last_edge_requests() {
    let edges: Vec<u8> = (0..9)
        .flat_map(|id| shield_leg(id, true, "CHI", 90_000))
        .collect();
    let hour = TreeHour::new((0..4).map(|minute| leg_window(minute * 60, &edges)));
    hour.bundle(32);
    assert_eq!(hour.rt.objects.borrow().len(), 4 + 1);
}

#[test]
fn shield_overheads_below_zero_only_withhold_the_proof_when_they_are_the_median() {
    let start = 1_800_000_000;
    let certified = |fast: usize| {
        let ids: Vec<String> = (0..5).map(|i| format!("id{i}")).collect();
        let legs: Vec<_> = ids
            .iter()
            .enumerate()
            .flat_map(|(i, id)| {
                let edge_us = if i < fast { 1_000 } else { 90_000 };
                [
                    (true, "CHI", id.as_str(), edge_us),
                    (false, "IAD", id, 50_000),
                ]
            })
            .collect();
        shield_route_total(merge(&[&shield_window(0, &legs, false)], start, Unit::Hour).unwrap())
    };
    assert_eq!(
        [0, 2, 3, 5].map(certified),
        [Some(5.0), Some(5.0), None, None]
    );
}

#[test]
fn resumed_partials_keep_custom_field_coverage() {
    for (sources, want) in [
        ([true, true, true], Some(9.0)),
        ([true, true, false], None),
        ([false, true, true], None),
        ([true, false, true], None),
    ] {
        let windows: Vec<Vec<u8>> = sources
            .iter()
            .enumerate()
            .map(|(i, custom)| window(i as i64 * 300, *custom))
            .collect();
        let mut first = Acc::default();
        for w in &windows[..2] {
            first.fold(w.clone(), 1).unwrap();
        }
        let partial = first.write(1_800_000_000, None, "hour").unwrap();
        let mut resumed = Acc::default();
        resumed.fold(partial, 2).unwrap();
        resumed.fold(windows[2].clone(), 1).unwrap();
        let fin = resumed
            .write(1_800_000_000, Some(Unit::Hour), "hour")
            .unwrap();
        let refs: Vec<&[u8]> = windows.iter().map(Vec::as_slice).collect();
        let one_shot = merge(&refs, 1_800_000_000, Unit::Hour).unwrap();
        assert_eq!(tenant_total(fin.clone()), want, "{sources:?}");
        assert_eq!(fin, one_shot, "{sources:?}");
    }
}

/// A window summary over rows with the v3 columns; ASNs past `SERIES_ASN_K` force cuts.
fn rich_window(offset: i64) -> Vec<u8> {
    let base = 1_800_000_000 + offset;
    let fmt = &time::format_description::well_known::Rfc3339;
    let mut plain = Vec::new();
    for i in 0..400_i64 {
        let ts = time::OffsetDateTime::from_unix_timestamp(base + i % 300).unwrap();
        let row = serde_json::json!({
            "timestamp": ts.format(fmt).unwrap(),
            "status": ([200, 503, 404][(i % 3) as usize]),
            "cache": (["HIT", "MISS"][(i % 2) as usize]),
            "ttfb": 0.001 * (i % 40) as f64,
            "elapsed": 1_000 + i * 37,
            "ottfb": 500 + i,
            "tcp_rtt": 2_000 + i % 90,
            "ploss": 0.01,
            "asn": i % 150 + offset,
            "proto": (["HTTP/2", "HTTP/3"][(i % 2) as usize]),
            "country": (["US", "DE"][(i % 2) as usize]),
            // 60 cities per window, 240 over an hour's four: past `SERIES_CITY_K`.
            "city": format!("c{}", i % 60 + offset / 5),
            "lat": 1.5,
            "lon": -2.5,
            "waf_sig": (["VERIFIED-BOT.googlebot", "x"][(i % 2) as usize]),
            "req_header_bytes": 100 * (i % 50),
            "url": (["/a.js", "/b.css", "/c"][(i % 3) as usize]),
            "rid": format!("r{offset}-{i}"),
        });
        plain.extend_from_slice(row.to_string().as_bytes());
        plain.push(b'\n');
    }
    let zst = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
    let rows = convert::convert_object(&zst, 300, base).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    summary::write_summary(&[&batch], base).unwrap()
}

fn flp_summary(bytes: &[u8]) -> Option<String> {
    footer_value(bytes, "flp_summary")
}

fn footer_value(bytes: &[u8], key: &str) -> Option<String> {
    ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
        .unwrap()
        .metadata()
        .file_metadata()
        .key_value_metadata()?
        .iter()
        .find(|kv| kv.key == key)?
        .value
        .clone()
}

#[test]
fn connection_mix_preserves_empty_speed_through_partial_and_day_bundle() {
    let line = concat!(
        "{\"timestamp\":\"2027-01-15T08:00:00Z\",\"c_type\":\"cellular\",\"c_speed\":null}\n",
        "{\"timestamp\":\"2027-01-15T08:00:00Z\",\"c_type\":\"cellular\",\"c_speed\":\"\"}\n",
    );
    let compressed = zstd::stream::encode_all(line.as_bytes(), 1).unwrap();
    let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    let source = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
    let mix_group = group_index("ins_asn").unwrap();
    let source_group = group_index("ins_source").unwrap();
    let marker = "!c_type_mix:exact_v1";

    let mut first = Acc::new(Unit::Hour);
    first.fold(source.clone(), 1).unwrap();
    let mix = &first.groups[mix_group]["c_type_mix"];
    assert_eq!(
        GroupAcc::requests_cells(&mix.values.untimed()["[\"cellular\",null]"]),
        1.0
    );
    assert_eq!(
        GroupAcc::requests_cells(&mix.values.untimed()["[\"cellular\",\"\"]"]),
        1.0
    );
    assert!(first.groups[source_group].contains_key(marker));
    assert!(!first.groups[source_group].contains_key("!sampling:unsampled_v2"));

    let mut resumed = Acc::decode_partial(&first.encode_partial(), Unit::Hour).unwrap();
    resumed.fold(source, 1).unwrap();
    let hour = resumed
        .write(1_800_000_000, Some(Unit::Hour), "hour")
        .unwrap();
    let mut day = Acc::new(Unit::Day);
    day.fold(hour, 1).unwrap();
    let mix = &day.groups[mix_group]["c_type_mix"];
    assert_eq!(
        GroupAcc::requests_cells(&mix.values.untimed()["[\"cellular\",null]"]),
        2.0
    );
    assert_eq!(
        GroupAcc::requests_cells(&mix.values.untimed()["[\"cellular\",\"\"]"]),
        2.0
    );
    assert!(day.groups[source_group].contains_key(marker));
    let bundle = day.write(1_800_000_000, Some(Unit::Day), "day").unwrap();
    let mut result = Acc::new(Unit::Day);
    result.fold(bundle, 1).unwrap();
    assert!(result.groups[source_group].contains_key(marker));
}

#[test]
fn connection_mix_proof_is_lost_when_a_legacy_source_is_resumed() {
    let line =
        b"{\"timestamp\":\"2027-01-15T08:00:00Z\",\"c_type\":\"cellular\",\"c_speed\":\"\"}\n";
    let compressed = zstd::stream::encode_all(line.as_slice(), 1).unwrap();
    let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    let corrected = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
    let group = group_index("ins_source").unwrap();
    let marker = "!c_type_mix:exact_v1";
    let mut legacy_acc = Acc::new(Unit::Hour);
    legacy_acc.fold(corrected.clone(), 1).unwrap();
    assert!(legacy_acc.groups[group].remove(marker).is_some());
    let legacy = legacy_acc
        .write(1_800_000_000, Some(Unit::Hour), "hour")
        .unwrap();
    let mut first = Acc::new(Unit::Hour);
    first.fold(corrected, 1).unwrap();
    let mut resumed = Acc::decode_partial(&first.encode_partial(), Unit::Hour).unwrap();
    resumed.fold(legacy, 1).unwrap();
    let hour = resumed
        .write(1_800_000_000, Some(Unit::Hour), "hour")
        .unwrap();
    let mut day = Acc::new(Unit::Day);
    day.fold(hour, 1).unwrap();
    assert!(!day.groups[group].contains_key(marker));
}

#[test]
fn connection_mix_proof_rejects_non_string_speed_column() {
    let line =
        b"{\"timestamp\":\"2027-01-15T08:00:00Z\",\"c_type\":\"cellular\",\"c_speed\":\"\"}\n";
    let compressed = zstd::stream::encode_all(line.as_slice(), 1).unwrap();
    let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    let schema = batch.schema();
    let index = schema.index_of("c_speed").unwrap();
    let mut fields = schema.fields().to_vec();
    fields[index] = std::sync::Arc::new(arrow_schema::Field::new(
        "c_speed",
        arrow_schema::DataType::Int64,
        true,
    ));
    let mut columns = batch.columns().to_vec();
    columns[index] = std::sync::Arc::new(arrow_array::Int64Array::from(vec![Some(1)]));
    let bad = arrow_array::RecordBatch::try_new(
        std::sync::Arc::new(arrow_schema::Schema::new(fields)),
        columns,
    )
    .unwrap();
    let source = summary::write_summary(&[&bad], 1_800_000_000).unwrap();
    let mut result = Acc::new(Unit::Hour);
    result.fold(source, 1).unwrap();
    assert!(!result.groups[group_index("ins_source").unwrap()].contains_key("!c_type_mix:exact_v1"));
}

#[test]
fn connection_mix_truncation_survives_partial_and_day_bundle() {
    let mut lines = String::new();
    for i in 0..=summary::DIM_K {
        lines.push_str(&format!(
            "{{\"timestamp\":\"2027-01-15T08:00:00Z\",\"c_type\":\"cellular\",\"c_speed\":\"speed-{i}\"}}\n"
        ));
    }
    let compressed = zstd::stream::encode_all(lines.as_bytes(), 1).unwrap();
    let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    let source = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
    let group = group_index("ins_asn").unwrap();
    let mut first = Acc::new(Unit::Hour);
    first.fold(source.clone(), 1).unwrap();
    assert!(first.groups[group]["c_type_mix"].truncated);
    let mut resumed = Acc::decode_partial(&first.encode_partial(), Unit::Hour).unwrap();
    resumed.fold(source, 1).unwrap();
    let hour = resumed
        .write(1_800_000_000, Some(Unit::Hour), "hour")
        .unwrap();
    let mut day = Acc::new(Unit::Day);
    day.fold(hour, 1).unwrap();
    assert!(day.groups[group]["c_type_mix"].truncated);
    let day_bundle = day.write(1_800_000_000, Some(Unit::Day), "day").unwrap();
    let mut result = Acc::new(Unit::Day);
    result.fold(day_bundle, 1).unwrap();
    assert!(result.groups[group]["c_type_mix"].truncated);
}

#[test]
fn historical_source_claims_need_proof_through_partial_hour_and_day() {
    let start = 1_800_000_000;
    let group = group_index("ins_source").unwrap();
    let independent = "!c_type_mix:exact_v1";
    // Older v3 writers emitted identical claims for captured nulls and oversized bitmaps.
    let mut old = Out::new();
    old.push(&[
        (C::Bundle, V::S("overview")),
        (C::Bucket, V::I(start * 1000)),
        (C::Requests, V::I(1)),
    ]);
    for field in ["method", independent] {
        old.push(&[
            (C::Bundle, V::S("dim_totals")),
            (C::FieldName, V::S(field)),
            (C::Value, V::S("ins_source")),
            (C::Requests, V::I(0)),
        ]);
    }
    let legacy = convert::write_with_metadata(
        summary::schema(),
        &[&old.finish_batch().unwrap()],
        vec![KeyValue::new("flp_summary".into(), "3".to_owned())],
    )
    .unwrap();
    let make = |bytes| {
        let row = serde_json::json!({
            "timestamp": "2027-01-15T08:00:00Z",
            "method": null,
            "_fla_source_fields_v1": format!("{}:", "ff".repeat(bytes)),
        });
        let input = zstd::stream::encode_all(row.to_string().as_bytes(), 1).unwrap();
        let rows = convert::convert_object(&input, 60, start).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        summary::write_summary(&[&batch], start).unwrap()
    };
    let fresh = make(32);
    let invalid = make(33);
    let captured = |bytes| {
        let mut acc = Acc::new(Unit::Day);
        acc.fold(bytes, 1).unwrap();
        assert!(acc.groups[group].contains_key(independent));
        acc.groups[group].contains_key("method")
    };
    assert!(captured(fresh.clone()));
    assert!(!captured(invalid.clone()));
    assert!(captured(legacy.clone()));
    assert!(!captured(merge(&[&legacy], start, Unit::Hour).unwrap()));
    assert!(!captured(merge(&[&legacy], start, Unit::Day).unwrap()));

    for (source, expected) in [(legacy, false), (invalid, false), (fresh.clone(), true)] {
        let mut partial = Acc::new(Unit::Hour);
        partial.fold(source, 1).unwrap();
        let mut resumed = Acc::decode_partial(&partial.encode_partial(), Unit::Hour).unwrap();
        resumed.fold(fresh.clone(), 1).unwrap();
        let hour = resumed.write(start, Some(Unit::Hour), "hour").unwrap();
        let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
        assert_eq!(captured(hour), expected);
        assert_eq!(captured(day), expected);
    }
}

#[test]
fn unsampled_v2_summaries_preserve_field_claims_without_explicit_capture_proof() {
    let start = 1_800_000_000;
    let group = group_index("ins_source").unwrap();
    let line = format!(
        "{{\"timestamp\":\"2027-01-15T08:00:00Z\",\"method\":\"GET\",\"_fla_source_fields_v1\":\"{}80:\"}}\n",
        "00".repeat(31),
    );
    let input = zstd::stream::encode_all(line.as_bytes(), 1).unwrap();
    let rows = convert::convert_object(&input, 60, start).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    let certified = summary::write_summary(&[&batch], start).unwrap();

    let mut pre_capture_acc = Acc::new(Unit::Hour);
    pre_capture_acc.fold(certified, 1).unwrap();
    pre_capture_acc.groups[group].remove(summary::SOURCE_CAPTURE_PROOF);
    pre_capture_acc.group_acc(group, "method").sources = 1;
    let pre_capture = pre_capture_acc
        .write(start, Some(Unit::Hour), "hour")
        .unwrap();

    let hour = merge(&[&pre_capture], start, Unit::Hour).unwrap();
    let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
    for bundled in [hour, day] {
        let mut acc = Acc::new(Unit::Day);
        acc.fold(bundled, 1).unwrap();
        assert!(acc.groups[group].contains_key("!sampling:unsampled_v2"));
        assert!(acc.groups[group].contains_key("method"));
    }
}

#[test]
fn sampling_coverage_survives_partial_resume_and_intersects_legacy_sources() {
    let line = format!(
        "{{\"timestamp\":\"2027-01-15T08:00:00Z\",\"status\":200,\"_fla_source_fields_v1\":\"{}80:\"}}\n",
        "00".repeat(31),
    );
    let compressed = zstd::stream::encode_all(line.as_bytes(), 1).unwrap();
    let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    let certified = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
    let marker = "!sampling:unsampled_v2";
    let status_marker = "!status:positive_v1";
    let group = group_index("ins_source").unwrap();
    let mut legacy_acc = Acc::new(Unit::Hour);
    legacy_acc.fold(certified.clone(), 1).unwrap();
    legacy_acc.groups[group].remove(marker);
    legacy_acc.groups[group].remove(status_marker);
    let legacy = legacy_acc
        .write(1_800_000_000, Some(Unit::Hour), "hour")
        .unwrap();
    let line = b"{\"timestamp\":\"2027-01-15T08:00:00Z\",\"sample_prob\":0.005}\n";
    let compressed = zstd::stream::encode_all(line.as_slice(), 1).unwrap();
    let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    let sampled = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
    for (other, expected) in [(&certified, true), (&legacy, false), (&sampled, false)] {
        let mut first = Acc::new(Unit::Hour);
        first.fold(certified.clone(), 1).unwrap();
        let mut resumed = Acc::decode_partial(&first.encode_partial(), Unit::Hour).unwrap();
        resumed.fold(other.clone(), 1).unwrap();
        let output = resumed
            .write(1_800_000_000, Some(Unit::Hour), "hour")
            .unwrap();
        let mut result = Acc::new(Unit::Day);
        result.fold(output, 1).unwrap();
        assert_eq!(result.groups[group].contains_key(marker), expected);
        assert_eq!(result.groups[group].contains_key(status_marker), expected);
    }
}

#[test]
fn waterfall_validity_survives_partial_resume_with_legacy_source() {
    let legacy = include_bytes!(
        "../../../tests/fixtures/summaries/legacy-summary-before-cache-state-v2.parquet"
    );
    let line = b"{\"timestamp\":\"2027-01-15T08:00:00Z\",\"cache\":\"MISS\",\"ttfb\":0.075,\"elapsed\":100000,\"ottfb\":0,\"ottlb\":60000}\n";
    let compressed = zstd::stream::encode_all(line.as_slice(), 1).unwrap();
    let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    let corrected = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
    let mut partial = Acc::new(Unit::Hour);
    partial.fold(legacy.to_vec(), 1).unwrap();
    let mut resumed = Acc::decode_partial(&partial.encode_partial(), Unit::Hour).unwrap();
    resumed.fold(corrected.clone(), 1).unwrap();
    let hour = resumed
        .write(1_800_000_000, Some(Unit::Hour), "hour")
        .unwrap();
    let expected = merge(&[legacy.as_slice(), &corrected], 1_800_000_000, Unit::Hour).unwrap();
    assert_eq!(hour, expected);
}

#[test]
fn status_and_waterfall_coverage_survive_partial_resume_together() {
    let make_window = |status: serde_json::Value, timing: bool| {
        let line = serde_json::json!({
            "timestamp": "2027-01-15T08:00:00Z",
            "status": status,
            "cache": "MISS",
            "ttfb": 0.075,
            "elapsed": 100000,
            "ottfb": timing.then_some(0),
            "ottlb": timing.then_some(60000),
        })
        .to_string();
        let compressed = zstd::stream::encode_all(line.as_bytes(), 1).unwrap();
        let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        summary::write_summary(&[&batch], 1_800_000_000).unwrap()
    };
    let fresh = make_window(serde_json::json!(200), true);
    let incomplete = make_window(serde_json::Value::Null, false);
    let legacy = include_bytes!(
        "../../../tests/fixtures/summaries/legacy-summary-before-cache-state-v2.parquet"
    );
    let group = group_index("ins_source").unwrap();
    let index = |column: C| {
        OV_COLS
            .iter()
            .position(|(candidate, _)| *candidate as usize == column as usize)
            .unwrap()
    };
    for (other, has_status, valid_count, expected_count) in [
        (fresh.as_slice(), true, 2, Some(2)),
        (incomplete.as_slice(), false, 1, Some(2)),
        (legacy.as_slice(), false, 1, None),
    ] {
        let mut first = Acc::new(Unit::Hour);
        first.fold(fresh.clone(), 1).unwrap();
        let mut resumed = Acc::decode_partial(&first.encode_partial(), Unit::Hour).unwrap();
        resumed.fold(other.to_vec(), 1).unwrap();
        let hour = resumed
            .write(1_800_000_000, Some(Unit::Hour), "hour")
            .unwrap();
        assert_eq!(
            hour,
            merge(&[&fresh, other], 1_800_000_000, Unit::Hour).unwrap()
        );
        let mut day = Acc::new(Unit::Day);
        day.fold(hour, 1).unwrap();
        let day = day.write(1_800_000_000, Some(Unit::Day), "day").unwrap();
        let mut result = Acc::new(Unit::Day);
        result.fold(day, 1).unwrap();
        assert_eq!(
            result.groups[group].contains_key("!status:positive_v1"),
            has_status
        );
        let count = |column| {
            result
                .overview
                .values()
                .map(|(cells, _, _)| match cells[index(column)] {
                    Cell::F(v) => v as i64,
                    Cell::I(v) => v,
                    _ => 0,
                })
                .sum::<i64>()
        };
        let total = count(C::WaterfallCount);
        if let Some(expected) = expected_count {
            assert_eq!(total, expected);
        } else {
            assert!(total > valid_count);
        }
        assert_eq!(count(C::WaterfallFirstByteCount), valid_count);
        assert_eq!(count(C::WaterfallLastByteCount), valid_count);
    }
}

#[test]
fn binary_partials_resume_v3_state_to_the_same_bytes() {
    let windows: Vec<Vec<u8>> = (0..4).map(|i| rich_window(i * 300)).collect();
    let refs: Vec<&[u8]> = windows.iter().map(Vec::as_slice).collect();
    for unit in [Unit::Hour, Unit::Day] {
        let mut first = Acc::new(unit);
        for w in &windows[..2] {
            first.fold(w.clone(), 1).unwrap();
            first.prune();
        }
        let partial = first.encode_partial();
        let mut resumed = Acc::decode_partial(&partial, unit).unwrap();
        assert_eq!(resumed.encode_partial().len(), partial.len());
        for w in &windows[2..] {
            resumed.fold(w.clone(), 1).unwrap();
            resumed.prune();
        }
        let fin = resumed
            .write(1_800_000_000, Some(unit), unit.label())
            .unwrap();
        assert_eq!(fin, merge(&refs, 1_800_000_000, unit).unwrap());
        assert_eq!(flp_summary(&fin).as_deref(), Some("4"));
    }
    let mut acc = Acc::new(Unit::Hour);
    for w in &windows {
        acc.fold(w.clone(), 1).unwrap();
        acc.prune();
    }
    let asn = &acc.groups[1]["asn"];
    assert_eq!(asn.values.len(), summary::SERIES_ASN_K);
    assert!(asn.truncated);
    assert_eq!(asn.total, 1600.0);
    assert_eq!(acc.sample.len(), summary::SAMPLE_K);
    assert!(acc
        .sample
        .windows(2)
        .all(|w| (w[0].0, w[0].1) <= (w[1].0, w[1].1)));
    assert!(Acc::decode_partial(&acc.encode_partial()[..40], Unit::Hour).is_err());
}

#[test]
fn packed_partials_split_into_objects_under_the_limit_and_resume_to_the_same_bytes() {
    let windows: Vec<Vec<u8>> = (0..4).map(|i| rich_window(i * 300)).collect();
    let refs: Vec<&[u8]> = windows.iter().map(Vec::as_slice).collect();
    let mut first = Acc::new(Unit::Day);
    for w in &windows[..2] {
        first.fold(w.clone(), 1).unwrap();
        first.prune();
    }
    let raw = first.encode_partial();
    let objects = pack_partial(&raw, 4096).unwrap();
    assert!(objects.len() > 2, "{} objects", objects.len());
    assert!(objects.iter().all(|o| o.len() <= 4096));
    assert!(objects.iter().map(Vec::len).sum::<usize>() < raw.len());
    assert_eq!(packed_parts(&objects[0]), Some(objects.len()));
    assert_eq!(packed_parts(&raw), None);
    assert_eq!(unpack_partial(&objects).unwrap(), raw);
    assert!(unpack_partial(&objects[..objects.len() - 1]).is_err());

    let mut resumed = Acc::decode_partial(&unpack_partial(&objects).unwrap(), Unit::Day).unwrap();
    for w in &windows[2..] {
        resumed.fold(w.clone(), 1).unwrap();
        resumed.prune();
    }
    let fin = resumed
        .write(1_800_000_000, Some(Unit::Day), Unit::Day.label())
        .unwrap();
    assert_eq!(fin, merge(&refs, 1_800_000_000, Unit::Day).unwrap());

    let head = "p/year=2027/month=01/day=15/partial=c2-n9-h00000000000000ab.parquet";
    let part = part_key(head, 1);
    assert_eq!(
        part,
        "p/year=2027/month=01/day=15/partial=c2-n9-h00000000000000ab-p1.parquet"
    );
    assert_eq!(parse_name(&part), None);
}

#[test]
fn counting_zstd_writer_and_chunked_vec_reader_roundtrip_multi_chunk() {
    let windows: Vec<Vec<u8>> = (0..4).map(|i| rich_window(i * 300)).collect();
    let mut acc = Acc::new(Unit::Day);
    for w in &windows {
        acc.fold(w.clone(), 1).unwrap();
        acc.prune();
    }
    let expected = acc.encode_partial();
    let small_limit = PACKED_HEAD + 64;
    let objects = acc.encode_packed_ref(small_limit).unwrap();
    assert!(
        objects.len() >= 3,
        "expected >=3 chunks, got {}",
        objects.len()
    );
    assert!(objects.iter().all(|o| o.len() <= small_limit));
    assert_eq!(packed_parts(&objects[0]), Some(objects.len()));
    assert_eq!(unpack_partial(&objects).unwrap(), expected);

    let decoded = Acc::decode_packed_partial(objects, Unit::Day).unwrap();
    assert_eq!(
        decoded
            .write(1_800_000_000, Some(Unit::Day), Unit::Day.label())
            .unwrap(),
        acc.write(1_800_000_000, Some(Unit::Day), Unit::Day.label())
            .unwrap()
    );
}

#[test]
fn binary_partials_keep_gated_field_coverage() {
    let windows: Vec<Vec<u8>> = (0..2).map(|i| rich_window(i * 300)).collect();
    let has = |bytes: Vec<u8>| {
        let mut acc = Acc::default();
        acc.fold(bytes, 1).unwrap();
        let series = GROUPS.iter().position(|x| x.name == "series5").unwrap();
        ["transport", "origin", "urls", "quality", "city"].map(|g| match g {
            "city" => acc.groups[series].contains_key("city"),
            _ => {
                let at = GROUPS.iter().position(|x| x.name == g).unwrap();
                !acc.groups[at].is_empty()
            }
        })
    };
    let mut first = Acc::default();
    first.fold(windows[0].clone(), 1).unwrap();
    // A source from before the transport, origin, urls, quality and city rows.
    first.sources += 1;
    let mut resumed = Acc::decode_partial(&first.encode_partial(), Unit::Hour).unwrap();
    resumed.fold(windows[1].clone(), 1).unwrap();
    let fin = resumed
        .write(1_800_000_000, Some(Unit::Hour), "hour")
        .unwrap();
    assert_eq!(has(fin), [false; 5]);
    let refs: Vec<&[u8]> = windows.iter().map(Vec::as_slice).collect();
    assert_eq!(
        has(merge(&refs, 1_800_000_000, Unit::Hour).unwrap()),
        [true; 5]
    );
}

#[test]
fn hours_keep_the_candidate_margin_and_days_write_the_planned_k() {
    use arrow_array::{Array, BooleanArray, StringArray};
    // `series5` values of `want` and whether the bundle flags that group field as cut.
    let read = |bundle: &[u8], want: &str| {
        let mut asns = BTreeSet::new();
        let mut flagged = None;
        for batch in ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bundle.to_vec()))
            .unwrap()
            .build()
            .unwrap()
        {
            let batch = batch.unwrap();
            let col = |name: &str| batch.column_by_name(name).unwrap().clone();
            let (kind, field, value, cut) =
                (col("bundle"), col("field"), col("value"), col("truncated"));
            let kind = kind.as_any().downcast_ref::<StringArray>().unwrap();
            let field = field.as_any().downcast_ref::<StringArray>().unwrap();
            let value = value.as_any().downcast_ref::<StringArray>().unwrap();
            let cut = cut.as_any().downcast_ref::<BooleanArray>().unwrap();
            for i in 0..batch.num_rows() {
                if field.is_null(i) || field.value(i) != want {
                    continue;
                }
                match kind.value(i) {
                    "series5" => {
                        asns.insert(value.value(i).to_owned());
                    }
                    "dim_totals" if value.value(i) == "series5" => flagged = Some(cut.value(i)),
                    _ => {}
                }
            }
        }
        (asns.len(), flagged)
    };
    let windows: Vec<Vec<u8>> = (0..4).map(|i| rich_window(i * 300)).collect();
    let refs: Vec<&[u8]> = windows.iter().map(Vec::as_slice).collect();
    // A day folds hour bundles, so an hour must keep the 4x margin for the day's ranking.
    let hour = merge(&refs, 1_800_000_000, Unit::Hour).unwrap();
    assert_eq!(read(&hour, "asn"), (summary::SERIES_ASN_K, Some(true)));
    assert_eq!(read(&hour, "city"), (summary::SERIES_CITY_K, Some(true)));
    let day = merge(&[&hour], 1_800_000_000, Unit::Day).unwrap();
    assert_eq!(read(&day, "asn"), (SERIES_ASN_TOP_K, Some(true)));
    assert_eq!(read(&day, "city"), (SERIES_CITY_TOP_K, Some(true)));
}

/// Every resumed execution decodes the partial first and encodes it last, on top of the
/// folds: print that cost with an hour's worth of state (ASN dims past `DIM_K`).
#[test]
#[ignore = "measurement; run with --release --ignored --nocapture"]
fn partial_round_trip_cost() {
    let mut acc = Acc::new(Unit::Hour);
    for i in 0..60 {
        acc.fold(rich_window(i * 60), 1).unwrap();
        acc.prune();
    }
    assert_eq!(acc.groups[0]["asn"].values.len(), summary::DIM_K);
    let t = std::time::Instant::now();
    let partial = acc.encode_partial();
    let encode = t.elapsed();
    let t = std::time::Instant::now();
    let back = Acc::decode_partial(&partial, Unit::Hour).unwrap();
    let decode = t.elapsed();
    assert_eq!(back.encode_partial().len(), partial.len());
    println!(
        "partial {} B: encode {:.1} ms, decode {:.1} ms",
        partial.len(),
        encode.as_secs_f64() * 1000.0,
        decode.as_secs_f64() * 1000.0
    );
}

/// A window summary shaped like a live one (~200 KB): `rows` rows over one minute with
/// high-cardinality IPs, URLs, UAs, ASNs and cities and a spread of statuses.
fn live_window(offset: i64, rows: i64) -> Vec<u8> {
    let base = 1_800_000_000 + offset;
    let fmt = &time::format_description::well_known::Rfc3339;
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64 ^ offset as u64;
    let mut next = |n: u64| {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % n
    };
    let statuses = [
        200, 200, 200, 200, 206, 304, 301, 302, 404, 403, 500, 503, 429,
    ];
    let mut plain = Vec::new();
    for i in 0..rows {
        let ts = time::OffsetDateTime::from_unix_timestamp(base + i % 60).unwrap();
        let row = serde_json::json!({
            "timestamp": ts.format(fmt).unwrap(),
            "ip": format!("10.{}.{}.{}", next(4), next(16), next(64)),
            "status": statuses[next(statuses.len() as u64) as usize],
            "cache": (["HIT", "MISS", "PASS"][next(3) as usize]),
            "ttfb": 0.001 * next(400) as f64,
            "elapsed": 1_000 + next(90_000),
            "resp_bytes": next(2_000_000),
            "host": format!("h{}.example", next(6)),
            "url": format!("/p/{}/{}", next(40), next(60)),
            "method": (["GET", "GET", "POST", "HEAD"][next(4) as usize]),
            "proto": (["HTTP/2", "HTTP/3", "HTTP/1.1"][next(3) as usize]),
            "ua": format!("Mozilla/5.0 agent{}", next(150)),
            "referer": format!("https://r{}.example/", next(80)),
            "pop": format!("P{:02}", next(60)),
            "country": format!("C{}", next(40)),
            "city": format!("city{}", next(300)),
            "lat": 1.5,
            "lon": -2.5,
            "asn": 1000 + next(400),
            "tcp_rtt": 2_000 + next(90_000),
            "ottfb": 500 + next(5_000),
            "ost": statuses[next(statuses.len() as u64) as usize],
            "backend": format!("b{}", next(4)),
            "ja4": format!("t13d{}", next(120)),
            "waf_sig": (["VERIFIED-BOT.googlebot", "x", ""][next(3) as usize]),
            "req_header_bytes": 100 * next(50),
            "content_type": (["text/html", "image/png", "application/json"][next(3) as usize]),
            "rid": format!("r{offset}-{i}"),
        });
        plain.extend_from_slice(row.to_string().as_bytes());
        plain.push(b'\n');
    }
    let zst = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
    let rows = convert::convert_object(&zst, 300, base).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    summary::write_summary(&[&batch], base).unwrap()
}

/// A digest of every value a bundle holds, whatever its Parquet encoding.
fn content_hash(bundle: &[u8]) -> String {
    let mut digest = Sha256::new();
    let bundle = bytes::Bytes::copy_from_slice(bundle);
    let reader = ParquetRecordBatchReaderBuilder::try_new(bundle).unwrap();
    for batch in reader.build().unwrap() {
        let batch = batch.unwrap();
        let cols = Cols::new(&batch);
        for row in 0..batch.num_rows() {
            digest.update(b"row");
            for (c, col) in cols.0.iter().enumerate() {
                let value = match *col {
                    TypedCol::Utf8(a) if a.is_valid(row) => a.value(row).as_bytes().to_vec(),
                    TypedCol::I64(a) if a.is_valid(row) => a.value(row).to_le_bytes().to_vec(),
                    TypedCol::Ts(a) if a.is_valid(row) => a.value(row).to_le_bytes().to_vec(),
                    TypedCol::F64(a) if a.is_valid(row) => a.value(row).to_le_bytes().to_vec(),
                    TypedCol::Bool(a) if a.is_valid(row) => vec![u8::from(a.value(row))],
                    TypedCol::Bin(a) if a.is_valid(row) => a.value(row).to_vec(),
                    _ => continue,
                };
                digest.update([c as u8]);
                digest.update((value.len() as u32).to_le_bytes());
                digest.update(value);
            }
        }
    }
    hex::encode(digest.finalize())
}

/// Folding and pruning live-shaped windows past every cut (IPs, URLs, sessions, small-K
/// dims) keeps writing the same bundle, directly and through a partial round trip. A new hash
/// here means other numbers on the dashboard, not a cheaper way to the same ones.
#[test]
fn a_pruned_hour_writes_the_same_bundle() {
    let mut acc = Acc::new(Unit::Hour);
    for i in 0..24 {
        acc.fold(live_window(i * 24, 400), 1).unwrap();
        acc.prune();
    }
    assert!(acc.sessions.len() == summary::SESSION_K && acc.fields["url"].truncated);
    assert!(acc.groups[group_index("ins_source").unwrap()].contains_key("!c_type_mix:exact_v1"));
    assert!(acc.groups[group_index("ins_source").unwrap()].contains_key("!probe_url:errors_v1"));
    assert!(acc.groups[group_index("ins_source").unwrap()].contains_key("!prid:none_v1"));
    let partial = acc.encode_partial();
    let bundle = acc.write(1_800_000_000, Some(Unit::Hour), "hour").unwrap();
    let source_group = group_index("ins_source").unwrap();
    let mut day = Acc::new(Unit::Day);
    day.fold(bundle.clone(), 1).unwrap();
    assert!(day.groups[source_group].contains_key("!c_type_mix:exact_v1"));
    assert!(day.groups[source_group].contains_key("!probe_url:errors_v1"));
    assert!(day.groups[source_group].contains_key("!prid:none_v1"));
    let day_bundle = day.write(1_800_000_000, Some(Unit::Day), "day").unwrap();
    let mut compacted = Acc::new(Unit::Day);
    compacted.fold(day_bundle, 1).unwrap();
    assert!(compacted.groups[source_group].contains_key("!c_type_mix:exact_v1"));
    assert!(compacted.groups[source_group].contains_key("!probe_url:errors_v1"));
    assert!(compacted.groups[source_group].contains_key("!prid:none_v1"));
    assert!(compacted.groups[group_index("assets").unwrap()].contains_key("asset_status"));
    assert_eq!(
        content_hash(&bundle),
        "7532662e1300e15919a0df82e46529d7c7b1b4faf74b7b63be2adc5235d5fd16"
    );
    let resumed = Acc::decode_partial(&partial, Unit::Hour).unwrap();
    assert!(resumed.groups[source_group].contains_key("!probe_url:errors_v1"));
    assert!(resumed.groups[source_group].contains_key("!prid:none_v1"));
    assert_eq!(
        resumed
            .write(1_800_000_000, Some(Unit::Hour), "hour")
            .unwrap(),
        bundle
    );
}

/// The CPU of one open-hour bundling turn on a live-sized hour: resume the partial, fold the
/// new windows, then encode the partial or write the `open_bundle=` snapshot.
#[test]
#[ignore = "measurement; run with --release --ignored --nocapture"]
fn open_hour_turn_cost() {
    let windows: Vec<Vec<u8>> = (0..150).map(|i| live_window(i * 24, 1000)).collect();
    let ms = |t: std::time::Instant| t.elapsed().as_secs_f64() * 1000.0;
    let mut acc = Acc::new(Unit::Hour);
    let t = std::time::Instant::now();
    for w in &windows[..142] {
        acc.fold(w.clone(), 1).unwrap();
        acc.prune();
    }
    let fold_each = ms(t) / 142.0;
    let t = std::time::Instant::now();
    let partial = acc.encode_partial();
    let encode = ms(t);
    let t = std::time::Instant::now();
    let packed = pack_partial(&partial, CDN_READ_LIMIT).unwrap();
    let pack = ms(t);
    let t = std::time::Instant::now();
    let unpacked = unpack_partial(&packed).unwrap();
    let unpack = ms(t);
    let t = std::time::Instant::now();
    let mut acc = Acc::decode_partial(&unpacked, Unit::Hour).unwrap();
    let decode = ms(t);
    let t = std::time::Instant::now();
    for w in &windows[142..] {
        acc.fold(w.clone(), 1).unwrap();
        acc.prune();
    }
    let tail = ms(t);
    let t = std::time::Instant::now();
    let snapshot = acc.write(1_800_000_000, Some(Unit::Hour), "hour").unwrap();
    let finish = ms(t);
    println!(
        "window {} B, partial {} B ({} packed), snapshot {} B: fold {fold_each:.1} \
         ms/window, decode {decode:.1} ms (+{unpack:.1} unpack), encode {encode:.1} ms \
         (+{pack:.1} pack), 8-window tail {tail:.1} ms, finish {finish:.1} ms",
        windows[0].len(),
        partial.len(),
        packed.iter().map(Vec::len).sum::<usize>(),
        snapshot.len(),
    );
}

#[test]
fn a_source_of_another_version_marks_the_bundle_mixed() {
    let v3 = rich_window(0);
    let batch = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(v3.clone()))
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let v2 = convert::write_with_metadata(
        summary::schema(),
        &[&batch],
        vec![KeyValue::new("flp_summary".into(), "2".to_owned())],
    )
    .unwrap();
    let start = 1_800_000_000;
    let clean = merge(&[&v3, &v3], start, Unit::Hour).unwrap();
    assert_eq!(flp_summary(&clean).as_deref(), Some("4"));
    let mixed = merge(&[&v3, &v2], start, Unit::Hour).unwrap();
    assert_eq!(flp_summary(&mixed).as_deref(), Some("mixed"));
    let day = merge(&[&clean, &mixed], start, Unit::Day).unwrap();
    assert_eq!(flp_summary(&day).as_deref(), Some("mixed"));

    let mut acc = Acc::new(Unit::Hour);
    acc.fold(v2, 1).unwrap();
    let resumed = Acc::decode_partial(&acc.encode_partial(), Unit::Hour).unwrap();
    assert!(resumed.foreign);
    let partial = acc.write(start, None, "hour").unwrap();
    assert_eq!(flp_summary(&partial).as_deref(), Some("mixed"));
}

#[test]
fn names_round_trip_and_fingerprints_follow_the_sorted_sources() {
    let windows = vec![
        "p/year=2027/month=01/day=15/hour=08/summary=1800000060-1800000120-p1s0-n3.parquet"
            .to_owned(),
        "p/year=2027/month=01/day=15/hour=08/summary=1800000000-1800000060-p1s0-n2.parquet"
            .to_owned(),
    ];
    let key = hour_bundle_key("h/", 1_800_000_000, &windows);
    let name = parse_name(&key).unwrap();
    assert_eq!(
        (name.kind, name.unit, name.count, name.rows),
        (NameKind::Hour, 8, 2, 5)
    );
    let mut reversed = windows.clone();
    reversed.reverse();
    assert_eq!(hour_bundle_key("h/", 1_800_000_000, &reversed), key);
    let day = day_bundle_key("d/", 1_799_971_200, std::slice::from_ref(&key));
    assert!(day.starts_with("d/year=2027/month=01/day=15/day_bundle=c1-n5-h"));
    let name = parse_name(&day).unwrap();
    assert_eq!((name.kind, name.unit, name.count), (NameKind::Day, 15, 1));
    assert_eq!(
        parse_name("x/partial=c1-n5-h00000000000000ff.parquet")
            .unwrap()
            .fp,
        255
    );
    assert!(parse_name("x/summary=1-2-p1s0-n1.parquet").is_none());
}

#[test]
fn open_view_marked_handles_late_window_via_last_modified_and_guards_missing_timestamps() {
    use crate::ingest::storage::Object;
    let obj = |key: &str, lm: Option<&str>| Object {
        key: key.to_owned(),
        size: 100,
        last_modified: lm.map(str::to_owned),
    };
    let base = "processed/rum/summary/year=2027/month=01/day=15/hour=08/";
    let w1 = format!("{base}summary=1800000000-1800000060-p1s0-n1.parquet");
    let w2 = format!("{base}summary=1800000120-1800000180-p1s0-n1.parquet");
    let w3 = format!("{base}summary=1800000180-1800000240-p1s0-n1.parquet");
    // Late window sorting between w1 and w2, written after the open bundle.
    let late = format!("{base}summary=1800000060-1800000120-p2s0-n1.parquet");
    let open_key = open_bundle_key(
        "processed/summary_bundle/rum/",
        1_800_000_000,
        1_800_000_180_000,
        &[w1.clone(), w2.clone()],
    );
    let bundle = obj(&open_key, Some("2027-01-15T08:10:00Z"));
    let windows = vec![
        obj(&w1, Some("2027-01-15T08:01:00Z")),
        obj(&late, Some("2027-01-15T08:11:00Z")),
        obj(&w2, Some("2027-01-15T08:03:00Z")),
        obj(&w3, Some("2027-01-15T08:04:00Z")),
    ];

    let view = open_view_marked("summary=", 8, &windows, std::slice::from_ref(&bundle))
        .expect("late window falls back to LastModified partitioning");
    assert_eq!(view.bundle.as_deref(), Some(open_key.as_str()));
    assert_eq!(view.windows, vec![late.clone(), w3.clone()]);

    // Missing LastModified on any window disables the fallback so nothing is miscounted.
    let mut missing_lm = windows.clone();
    missing_lm[2].last_modified = None;
    assert!(open_view_marked("summary=", 8, &missing_lm, std::slice::from_ref(&bundle)).is_none());

    // A late window sharing the bundle's timestamp breaks the covered prefix fingerprint safely.
    let mut same_ts = windows;
    same_ts[1].last_modified = Some("2027-01-15T08:10:00Z".into());
    assert!(open_view_marked("summary=", 8, &same_ts, &[bundle]).is_none());
}

use std::alloc::{GlobalAlloc, Layout, System};

thread_local! {
    static ALLOC_CAP: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
}

#[test]
fn dense_day_partial_resume_preserves_worker_headroom() {
    use super::super::hist::Bucket;
    let start = 1_799_971_200;
    let mut day = Acc::new(Unit::Day);
    day.sources = 23;
    let series = group_index("series5").unwrap();
    let group = day.group_acc(series, "asn");
    group.sources = 23;
    let rows = group.values.timed_mut().entry("64500".into()).or_default();
    for i in 0..23 {
        let mut cells = vec![Cell::Null; SERIES_COLS.len()];
        cells[0] = Cell::I(2800);
        for (cell, (_, op)) in cells.iter_mut().zip(SERIES_COLS) {
            if matches!(op, Merge) {
                let mut h = Hist::default();
                h.min = 730;
                h.max = 180_000;
                h.buckets = (100..380).map(|slot| Bucket::new(slot, 10)).collect();
                *cell = Cell::H(Box::new(h));
            }
        }
        rows.insert((start + i * HOUR_S) * 1000, cells);
    }
    let packed = day.encode_packed_ref(CDN_READ_LIMIT).unwrap();
    let resumed = Acc::decode_packed_partial(packed, Unit::Day).unwrap();
    let bytes: usize = resumed.groups[series]["asn"].values.timed()["64500"]
        .values()
        .flatten()
        .map(|cell| match cell {
            Cell::H(h) => h.buckets.capacity() * size_of::<Bucket>(),
            Cell::PackedHist(bytes) => bytes.len(),
            _ => 0,
        })
        .sum();
    // Leave room for the other groups, the next hour and the compressed checkpoint.
    assert!(bytes * (summary::SERIES_ASN_K + summary::SERIES_CITY_K) < 40 * 1024 * 1024);
    assert_eq!(
        resumed.write(start, Some(Unit::Day), "day").unwrap(),
        day.write(start, Some(Unit::Day), "day").unwrap()
    );
}

struct CappedAlloc;

// SAFETY: Delegates directly to `std::alloc::System` with unmodified `layout`/`ptr`
// arguments when within the thread-local test cap, or returns `null_mut()` per the
// `GlobalAlloc` contract when a single allocation exceeds the Wasm memory ceiling.
unsafe impl GlobalAlloc for CappedAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if ALLOC_CAP.with(|cap| layout.size() > cap.get()) {
            return std::ptr::null_mut();
        }
        // SAFETY: Caller upholds `GlobalAlloc::alloc` preconditions (`layout.size() > 0`).
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if ALLOC_CAP.with(|cap| layout.size() > cap.get()) {
            return std::ptr::null_mut();
        }
        // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` preconditions.
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if ALLOC_CAP.with(|cap| new_size > cap.get()) {
            return std::ptr::null_mut();
        }
        // SAFETY: Caller upholds `GlobalAlloc::realloc` preconditions.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: Caller upholds `GlobalAlloc::dealloc` preconditions.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static TEST_ALLOC: CappedAlloc = CappedAlloc;

struct CapGuard;
impl Drop for CapGuard {
    fn drop(&mut self) {
        ALLOC_CAP.with(|cap| cap.set(usize::MAX));
    }
}

#[test]
fn decode_partial_rejects_oversized_element_counts_without_oom_and_preserves_valid_roundtrip() {
    ALLOC_CAP.with(|cap| cap.set(64 * 1024 * 1024));
    let _guard = CapGuard;

    let mut invalid_empty_sources = PARTIAL_MAGIC.to_vec();
    invalid_empty_sources.extend_from_slice(&1u64.to_le_bytes());
    invalid_empty_sources.extend_from_slice(&2u64.to_le_bytes());
    assert_eq!(
        Acc::decode_partial(&invalid_empty_sources, Unit::Hour)
            .err()
            .as_deref(),
        Some("partial_unreadable:sources")
    );

    for count in [0x4000_0000u32, u32::MAX] {
        let mut raw_cells = PARTIAL_MAGIC.to_vec();
        raw_cells.extend_from_slice(&1u64.to_le_bytes()); // sources
        raw_cells.extend_from_slice(&0u64.to_le_bytes()); // empty_sources
        raw_cells.extend_from_slice(&1u32.to_le_bytes()); // ov_len = 1
        raw_cells.extend_from_slice(&0i64.to_le_bytes()); // hour = 0
        raw_cells.extend_from_slice(&count.to_le_bytes()); // cells len
        assert_eq!(
            Acc::decode_partial(&raw_cells, Unit::Hour).err().as_deref(),
            Some("partial_unreadable:overview")
        );

        let mut raw_val = PARTIAL_MAGIC.to_vec();
        raw_val.extend_from_slice(&1u64.to_le_bytes()); // sources
        raw_val.extend_from_slice(&0u64.to_le_bytes()); // empty_sources
        raw_val.extend_from_slice(&0u32.to_le_bytes()); // ov_len = 0
        raw_val.extend_from_slice(&0u32.to_le_bytes()); // min_len = 0
        raw_val.extend_from_slice(&1u32.to_le_bytes()); // fld_len = 1
        raw_val.extend_from_slice(&1u32.to_le_bytes()); // field str len = 1
        raw_val.push(b'f');
        raw_val.extend_from_slice(&1i64.to_le_bytes()); // total
        raw_val.push(0); // truncated
        raw_val.extend_from_slice(&1u64.to_le_bytes()); // f_sources
        raw_val.extend_from_slice(&count.to_le_bytes()); // val_len
        assert_eq!(
            Acc::decode_partial(&raw_val, Unit::Hour).err().as_deref(),
            Some("partial_unreadable:field_values")
        );

        let mut raw_ses = PARTIAL_MAGIC.to_vec();
        raw_ses.extend_from_slice(&1u64.to_le_bytes()); // sources
        raw_ses.extend_from_slice(&0u64.to_le_bytes()); // empty_sources
        raw_ses.extend_from_slice(&0u32.to_le_bytes()); // ov_len = 0
        raw_ses.extend_from_slice(&0u32.to_le_bytes()); // min_len = 0
        raw_ses.extend_from_slice(&0u32.to_le_bytes()); // fld_len = 0
        raw_ses.extend_from_slice(&count.to_le_bytes()); // ses_len
        assert_eq!(
            Acc::decode_partial(&raw_ses, Unit::Hour).err().as_deref(),
            Some("partial_unreadable:sessions")
        );

        let mut raw_grp = PARTIAL_MAGIC.to_vec();
        raw_grp.extend_from_slice(&1u64.to_le_bytes()); // sources
        raw_grp.extend_from_slice(&0u64.to_le_bytes()); // empty_sources
        raw_grp.extend_from_slice(&0u32.to_le_bytes()); // ov_len = 0
        raw_grp.extend_from_slice(&0u32.to_le_bytes()); // min_len = 0
        raw_grp.extend_from_slice(&0u32.to_le_bytes()); // fld_len = 0
        raw_grp.extend_from_slice(&0u32.to_le_bytes()); // ses_len = 0
        raw_grp.extend_from_slice(&1u32.to_le_bytes()); // groups[0] f_len = 1
        raw_grp.extend_from_slice(&1u32.to_le_bytes()); // field str len = 1
        raw_grp.push(b'g');
        raw_grp.extend_from_slice(&1i64.to_le_bytes()); // total
        raw_grp.push(0); // truncated
        raw_grp.extend_from_slice(&1u64.to_le_bytes()); // sources
        raw_grp.extend_from_slice(&count.to_le_bytes()); // v_len
        assert_eq!(
            Acc::decode_partial(&raw_grp, Unit::Hour).err().as_deref(),
            Some("partial_unreadable:group_values")
        );
    }

    // Valid empty & populated partial round-trips remain intact
    let empty_acc = Acc::new(Unit::Hour);
    let empty_encoded = empty_acc.encode_partial();
    let empty_decoded = Acc::decode_partial(&empty_encoded, Unit::Hour).unwrap();
    assert_eq!(empty_decoded.encode_partial(), empty_encoded);

    let mut populated = Acc::new(Unit::Hour);
    populated.fold(rich_window(0), 1).unwrap();
    let pop_encoded = populated.encode_partial();
    let pop_decoded = Acc::decode_partial(&pop_encoded, Unit::Hour).unwrap();
    assert_eq!(pop_decoded.encode_partial().len(), pop_encoded.len());
}

#[test]
fn ttl_bucket_survives_high_cardinality_across_window_hour_and_day_bundles() {
    let fmt = &time::format_description::well_known::Rfc3339;
    let make_window = |hour_offset: i64, start_ttl: i64| -> Vec<u8> {
        let base = 1_800_000_000 + hour_offset * HOUR_S;
        let mut plain = Vec::new();
        // 360 distinct TTLs per window (720 across 2 windows > DAY_TOP_K = 500):
        // 60 in "< 60s", 100 in "1m - 1h", 100 in "1h - 1d", 100 in "> 1d", plus 5 nulls.
        let mut ttls: Vec<Option<f64>> = Vec::new();
        for j in 0..60 {
            ttls.push(Some((j as f64) + (hour_offset as f64) * 0.5));
        }
        for j in 0..100 {
            ttls.push(Some(60.0 + (start_ttl + j) as f64));
        }
        for j in 0..100 {
            ttls.push(Some(3600.0 + (start_ttl + j) as f64));
        }
        for j in 0..100 {
            ttls.push(Some(86400.0 + (start_ttl + j) as f64));
        }
        for _ in 0..5 {
            ttls.push(None);
        }
        for (i, ttl) in ttls.into_iter().enumerate() {
            let ts = time::OffsetDateTime::from_unix_timestamp(base + (i as i64) % 300).unwrap();
            let mut obj = serde_json::json!({
                "timestamp": ts.format(fmt).unwrap(),
                "status": 200,
                "cache": "HIT",
                "url": "/ttl-test",
            });
            if let Some(v) = ttl {
                obj["ttl"] = serde_json::json!(v);
            }
            plain.extend_from_slice(obj.to_string().as_bytes());
            plain.push(b'\n');
        }
        let zst = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
        let rows = convert::convert_object(&zst, 300, base).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        summary::write_summary(&[&batch], base).unwrap()
    };

    let w0 = make_window(0, 0);
    let w1 = make_window(1, 200);

    let mut h0 = Acc::new(Unit::Hour);
    h0.fold(w0, 1).unwrap();
    let h0_bytes = h0.finish(1_800_000_000, Unit::Hour).unwrap();

    let mut h1 = Acc::new(Unit::Hour);
    h1.fold(w1, 1).unwrap();
    let h1_bytes = h1.finish(1_800_000_000 + HOUR_S, Unit::Hour).unwrap();

    let mut day = Acc::new(Unit::Day);
    day.fold(h0_bytes, 1).unwrap();
    day.fold(h1_bytes, 1).unwrap();
    let day_bytes = day.finish(1_800_000_000, Unit::Day).unwrap();

    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(day_bytes))
        .unwrap()
        .build()
        .unwrap();
    let mut buckets: HashMap<String, i64> = HashMap::new();
    let mut ttl_bucket_total: Option<(i64, bool)> = None;
    let mut all_fields_ttl_present = false;
    for batch in reader {
        let batch = batch.unwrap();
        let bundle = batch
            .column_by_name("bundle")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let field = batch
            .column_by_name("field")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let value = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let requests = exact_i64_col(&batch, "requests").unwrap();
        let truncated = batch
            .column_by_name("truncated")
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            match (bundle.value(i), field.value(i)) {
                ("urls", "ttl_bucket") => {
                    *buckets.entry(value.value(i).to_owned()).or_default() += requests.value(i);
                }
                ("dim_totals", "ttl_bucket") if value.value(i) == "urls" => {
                    ttl_bucket_total = Some((requests.value(i), truncated.value(i)));
                }
                ("field_totals", "ttl") | ("all_fields", "ttl") => {
                    all_fields_ttl_present = true;
                }
                _ => {}
            }
        }
    }

    assert!(
        !all_fields_ttl_present,
        "ttl should not be emitted in all_fields or field_totals"
    );
    assert_eq!(ttl_bucket_total, Some((720, false)));
    assert_eq!(buckets.get("< 60s"), Some(&120));
    assert_eq!(buckets.get("1m - 1h"), Some(&200));
    assert_eq!(buckets.get("1h - 1d"), Some(&200));
    assert_eq!(buckets.get("> 1d"), Some(&200));
    assert_eq!(buckets.len(), 4);
}

#[test]
fn bundle_ctx_catalog_windows_and_present_validate_day_version_and_service_id() {
    use crate::{
        admin::{FosRequest, FosResponse, Record, Service},
        ingest::catalog::{Day, Head, Reference, VERSION},
        setup::SetupStores,
        shell::Runtime,
    };
    use serde_json::{json, Value};
    use std::{
        cell::{Cell, RefCell},
        time::Instant,
    };

    struct MockRt {
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
        remaining: Cell<u32>,
    }
    impl SetupStores for MockRt {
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
    impl Runtime for MockRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(Some("tok".into()))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            1_800_003_600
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
            Ok(None)
        }
        fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
            Ok(true)
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            let key = request.key.trim_start_matches('/');
            match self.objects.borrow().get(key) {
                Some(body) => Ok(FosResponse {
                    status: 200,
                    body: body.clone(),
                    cdn_cache: None,
                    retry_after: None,
                }),
                None => Ok(FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                }),
            }
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining.get()
        }
    }

    let svc: Service = serde_json::from_value(json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
        "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
        "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
        "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
        "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
        "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
        "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();

    let hour = 1_800_000_000i64;
    let day = hour - hour.rem_euclid(DAY_S);
    let day_key = "processed/_catalog/day-schema-bundle.json".to_owned();
    let catalog = Head {
        version: VERSION,
        generation: 5,
        days: BTreeMap::from([(day, day_key.clone())]),
        ..Default::default()
    };

    let cases: Vec<(&str, Day, Option<&str>)> = vec![
        (
            "foreign_service_id",
            Day {
                version: VERSION,
                service_id: Some("foreign-svc".into()),
                ..Default::default()
            },
            Some("catalog_manifest_invalid"),
        ),
        (
            "unsupported_version",
            Day {
                version: VERSION + 1,
                service_id: Some(svc.service_id.clone()),
                ..Default::default()
            },
            Some("catalog_version_unsupported"),
        ),
        (
            "legacy_service_id_none",
            Day {
                version: VERSION,
                service_id: None,
                hours: BTreeMap::from([(
                    hour + HOUR_S,
                    Reference {
                        key: "processed/_catalog/blk-other-hour.json".into(),
                        generation: 5,
                    },
                )]),
                ..Default::default()
            },
            None,
        ),
    ];

    for (label, day_obj, expected_err) in cases {
        let rt = MockRt {
            objects: RefCell::new(BTreeMap::from([(
                day_key.clone(),
                serde_json::to_vec(&day_obj).unwrap(),
            )])),
            remaining: Cell::new(32),
        };
        let store = Store {
            runtime: &rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "cdn",
            reserve: 0,
            windows: "processed/summary/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_003_600,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: catalog.clone(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };

        let mut state = State::default();
        let cw_res = ctx.catalog_windows(&mut state, hour, true);
        assert_eq!(
            cw_res.err().as_deref(),
            expected_err,
            "({label}): Ctx::catalog_windows Day validation mismatch"
        );

        let present_res = ctx.present(day);
        match expected_err {
            Some(expected) => assert_eq!(
                present_res.err().as_deref(),
                Some(expected),
                "({label}): Ctx::present Day validation mismatch"
            ),
            None => {
                let hours = present_res
                    .expect("Ctx::present must accept legacy v2 Day with service_id: None")
                    .expect("Ctx::present must have budget");
                assert!(hours.contains(&(hour + HOUR_S)));
            }
        }
    }
}

#[test]
fn bundle_ctx_caches_catalog_day_reads_by_key() {
    use crate::{
        admin::{FosRequest, FosResponse, Record, Service},
        ingest::catalog::{Day, Head, VERSION},
        setup::SetupStores,
        shell::Runtime,
    };
    use serde_json::{json, Value};
    use std::{
        cell::{Cell, RefCell},
        time::Instant,
    };

    struct MockRt {
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
        gets: RefCell<Vec<String>>,
        remaining: Cell<u32>,
    }
    impl SetupStores for MockRt {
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
    impl Runtime for MockRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(Some("tok".into()))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            1_800_003_600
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
            Ok(None)
        }
        fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
            Ok(true)
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            let key = request.key.trim_start_matches('/').to_owned();
            self.gets.borrow_mut().push(key.clone());
            match self.objects.borrow().get(&key) {
                Some(body) => Ok(FosResponse {
                    status: 200,
                    body: body.clone(),
                    cdn_cache: None,
                    retry_after: None,
                }),
                None => Ok(FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                }),
            }
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining.get()
        }
    }

    let svc: Service = serde_json::from_value(json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
        "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
        "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
        "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
        "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
        "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
        "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();
    let hour = 1_800_000_000i64;
    let day = hour - hour.rem_euclid(DAY_S);
    let key1 = "processed/_catalog/day-cache-1.json".to_owned();
    let key2 = "processed/_catalog/day-cache-2.json".to_owned();
    let key_bad = "processed/_catalog/day-cache-bad.json".to_owned();
    let day_body = serde_json::to_vec(&Day {
        version: VERSION,
        service_id: Some("svc".into()),
        ..Default::default()
    })
    .unwrap();
    let rt = MockRt {
        objects: RefCell::new(BTreeMap::from([
            (key1.clone(), day_body.clone()),
            (key2.clone(), day_body),
            (key_bad.clone(), b"{not-json".to_vec()),
        ])),
        gets: RefCell::new(Vec::new()),
        remaining: Cell::new(32),
    };
    let store = Store {
        runtime: &rt,
        service: &svc,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx = Ctx {
        store: &store,
        cdn_key: "cdn",
        reserve: 0,
        windows: "processed/summary/".into(),
        bundles: "processed/summary_bundles/".into(),
        marker: "summary=",
        now: 1_800_003_600,
        present: HashMap::new(),
        prefetched_lists: HashMap::new(),
        report: BundleReport::default(),
        catalog: Head {
            version: VERSION,
            generation: 5,
            days: BTreeMap::from([(day, key1.clone())]),
            ..Default::default()
        },
        catalog_day_cache: HashMap::new(),
        publication: None,
        referenced: None,
        vcpu_seen: 0,
        entry_vcpu_ms: 0,
    };
    let mut state = State::default();
    assert_eq!(
        ctx.catalog_windows(&mut state, hour, true).unwrap(),
        Some(Vec::new())
    );
    assert_eq!(
        ctx.catalog_windows(&mut state, hour + HOUR_S, true)
            .unwrap(),
        Some(Vec::new())
    );
    assert!(ctx.present(day).unwrap().is_some());
    assert_eq!(*rt.gets.borrow(), vec![key1.clone()]);

    ctx.catalog.days.insert(day, key2.clone());
    state.inventory = None;
    assert_eq!(
        ctx.catalog_windows(&mut state, hour, true).unwrap(),
        Some(Vec::new())
    );
    assert_eq!(*rt.gets.borrow(), vec![key1.clone(), key2.clone()]);

    ctx.catalog.days.insert(day, key_bad.clone());
    state.inventory = None;
    assert!(ctx.catalog_windows(&mut state, hour, true).is_err());
    assert!(ctx.catalog_windows(&mut state, hour, true).is_err());
    assert_eq!(
        *rt.gets.borrow(),
        vec![key1, key2, key_bad.clone(), key_bad]
    );
}

#[test]
fn hour_and_day_bundles_retain_slow_urls_across_partial_and_prune() {
    let mut acc = Acc::new(Unit::Hour);
    let urls_idx = GROUPS.iter().position(|g| g.name == "urls").unwrap();
    let insert_url = |acc: &mut Acc, url: &str, ttfb_us: Option<i64>, elapsed_us: i64| {
        let mut lat = Hist::default();
        if let Some(t) = ttfb_us {
            lat.add(t);
        }
        let mut elapsed = Hist::default();
        elapsed.add(elapsed_us);
        let group_acc = acc.group_acc(urls_idx, "url");
        group_acc.total += 1.0;
        group_acc.values.untimed_mut().insert(
            url.to_owned(),
            vec![
                Cell::I(1),
                Cell::I(1),
                Cell::F(elapsed_us as f64),
                Cell::I(1),
                if lat.is_empty() {
                    Cell::Null
                } else {
                    Cell::H(Box::new(lat))
                },
                Cell::H(Box::new(elapsed)),
            ],
        );
    };
    for i in 0..(summary::URL_K + 600) {
        insert_url(&mut acc, &format!("/a_fast_{i:05}"), None, 1_000);
    }
    insert_url(&mut acc, "/z_slow_elapsed", None, 10_111_570);
    insert_url(&mut acc, "/z_slow_ttfb", Some(7_500_000), 2_000);

    acc.prune();
    let encoded = acc.encode_partial();
    let mut resumed = Acc::decode_partial(&encoded, Unit::Hour).unwrap();
    resumed.prune();

    let kept_urls = &resumed.groups[urls_idx]["url"];
    assert!(kept_urls.values.untimed().contains_key("/z_slow_elapsed"));
    assert!(kept_urls.values.untimed().contains_key("/z_slow_ttfb"));

    let ranked_day = kept_urls.ranked_urls(DAY_URL_K, 5.0);
    let day_names: std::collections::HashSet<&str> =
        ranked_day.iter().map(|(u, _)| u.as_str()).collect();
    assert!(day_names.contains("/z_slow_elapsed"));
    assert!(day_names.contains("/z_slow_ttfb"));
}

#[test]
fn write_summary_and_bundle_prune_retains_single_hit_multi_hour_slow_urls() {
    let base = 1_800_000_000;
    let ts = time::OffsetDateTime::from_unix_timestamp(base + 1)
        .unwrap()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    let mut plain = Vec::new();
    // More than SLOW_URL_RESERVE (256) fast URLs meeting `requests > 5` inside one window
    for i in 0..300 {
        let line = format!(
            "{{\"timestamp\":\"{ts}\",\"url\":\"/b_fast_hi_{i:04}\",\"elapsed\":2000,\"ttfb\":0.01}}\n"
        );
        for _ in 0..7 {
            plain.extend_from_slice(line.as_bytes());
        }
    }
    for i in 0..summary::URL_K {
        let line = format!("{{\"timestamp\":\"{ts}\",\"url\":\"/a_fast_{i:05}\",\"elapsed\":1000,\"ttfb\":0.01}}\n");
        plain.extend_from_slice(line.as_bytes());
        plain.extend_from_slice(line.as_bytes());
    }
    // Only 1 request in this hour/window, like /messagebroker/http (14 reqs over 24h)
    plain.extend_from_slice(
        format!("{{\"timestamp\":\"{ts}\",\"url\":\"/messagebroker/http\",\"elapsed\":10303000,\"ttfb\":0.01}}\n")
            .as_bytes(),
    );
    let gz = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
    let schema = convert::RequestSchema::new(Vec::new());
    let rows = convert::convert_object_capped(&gz, 300, base, u64::MAX, &schema).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    let win_bytes = summary::write_summary(&[&batch], base).unwrap();

    let mut acc = Acc::new(Unit::Hour);
    acc.fold(win_bytes, 1).unwrap();
    acc.prune();
    let urls_idx = GROUPS.iter().position(|g| g.name == "urls").unwrap();
    let kept = &acc.groups[urls_idx]["url"];
    assert!(
        kept.values.untimed().contains_key("/messagebroker/http"),
        "1-hit slow URL within busy window must survive window & hour pruning"
    );
    let ranked_day = kept.ranked_urls(DAY_URL_K, 5.0);
    assert!(
        ranked_day
            .iter()
            .any(|(u, _)| u.as_str() == "/messagebroker/http"),
        "1-hit slow URL must survive DAY_URL_K pruning too"
    );
}

#[test]
fn streaming_write_emits_valid_layout_metadata_and_packs_owned_partials() {
    let win = rich_window(0);
    let start = 1_800_000_000;
    for unit in [Some(Unit::Hour), None] {
        let mut acc = Acc::new(Unit::Hour);
        acc.fold(win.clone(), 1).unwrap();
        acc.prune();
        let raw = acc.encode_partial();
        let packed = pack_partial_owned(raw.clone(), 4096).unwrap();
        assert_eq!(unpack_partial(&packed).unwrap(), raw);
        let bytes = acc.write(start, unit, "hour").unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        let meta = reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap();
        let layout = meta
            .iter()
            .find(|kv| kv.key == "flp_summary_layout")
            .and_then(|kv| kv.value.as_deref())
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_str(layout).unwrap();
        let rg = parsed["rg"].as_array().unwrap();
        assert_eq!(rg.len(), reader.metadata().num_row_groups());
        if unit == Some(Unit::Hour) {
            let urls_rg = rg
                .iter()
                .find(|entry| entry.as_array().unwrap().iter().any(|g| g == "urls"))
                .expect("urls row group present");
            assert_eq!(
                urls_rg.as_array().unwrap(),
                &vec![serde_json::json!("urls")]
            );
            let proxy_rg = rg
                .iter()
                .find(|entry| entry.as_array().unwrap().iter().any(|g| g == "proxy"))
                .expect("proxy row group present");
            assert!(!proxy_rg.as_array().unwrap().iter().any(|g| g == "sample"));
        }
    }
}

#[test]
fn streaming_partial_roundtrips_and_matches_legacy_pack() {
    let win = rich_window(0);
    let start = 1_800_000_000;
    let mut acc = Acc::new(Unit::Hour);
    acc.fold(win, 1).unwrap();
    acc.prune();

    let expected_sha = hex::encode(Sha256::digest(
        Acc::decode_partial(&acc.encode_partial(), Unit::Hour)
            .unwrap()
            .write(start, Some(Unit::Hour), "hour")
            .unwrap(),
    ));

    let packed_ref = acc.encode_packed_ref(4096).unwrap();
    assert!(packed_ref.len() > 1);
    let legacy_packed = pack_partial(&acc.encode_partial(), 4096).unwrap();
    assert_eq!(
        hex::encode(Sha256::digest(
            Acc::decode_packed_partial(packed_ref.clone(), Unit::Hour)
                .unwrap()
                .write(start, Some(Unit::Hour), "hour")
                .unwrap()
        )),
        expected_sha
    );
    assert_eq!(
        hex::encode(Sha256::digest(
            Acc::decode_packed_partial(legacy_packed, Unit::Hour)
                .unwrap()
                .write(start, Some(Unit::Hour), "hour")
                .unwrap()
        )),
        expected_sha
    );

    let packed_owned = acc.encode_packed_owned(4096).unwrap();
    assert_eq!(packed_owned, packed_ref);

    let mut tagged_truncated = packed_ref.clone();
    tagged_truncated.last_mut().unwrap().truncate(1);
    assert_eq!(
        Acc::decode_packed_partial(tagged_truncated, Unit::Hour)
            .err()
            .as_deref(),
        Some("partial_unreadable:parts_tag")
    );

    let mut tagged_trailing = packed_ref.clone();
    tagged_trailing
        .last_mut()
        .unwrap()
        .extend_from_slice(b"corrupt-trailing-frame");
    assert_eq!(
        Acc::decode_packed_partial(tagged_trailing, Unit::Hour)
            .err()
            .as_deref(),
        Some("partial_unreadable:parts_tag")
    );

    let mut legacy_truncated = packed_ref;
    let parsed = parse_packed_header(&legacy_truncated[0]).unwrap();
    let mut legacy_head = vec![0u8; PACKED_LEGACY_HEAD];
    legacy_head[..PACKED_LEGACY_MAGIC.len()].copy_from_slice(PACKED_LEGACY_MAGIC);
    legacy_head[5..9].copy_from_slice(&(parsed.parts as u32).to_le_bytes());
    legacy_head[9..17].copy_from_slice(&parsed.raw_len.to_le_bytes());
    legacy_head.extend_from_slice(&legacy_truncated[0][parsed.head_len..]);
    legacy_truncated[0] = legacy_head;
    let mut legacy_with_trailing = legacy_truncated.clone();
    legacy_truncated.last_mut().unwrap().truncate(1);
    assert_eq!(
        Acc::decode_packed_partial(legacy_truncated, Unit::Hour)
            .err()
            .as_deref(),
        Some("partial_unreadable:eof")
    );

    legacy_with_trailing
        .last_mut()
        .unwrap()
        .extend_from_slice(b"corrupt-trailing-frame");
    assert_eq!(
        Acc::decode_packed_partial(legacy_with_trailing, Unit::Hour)
            .err()
            .as_deref(),
        Some("partial_unreadable:trailing")
    );
}

#[test]
fn streaming_partial_avoids_large_contiguous_raw_buffer_under_alloc_cap() {
    let mut acc = Acc::new(Unit::Hour);
    let urls_idx = GROUPS.iter().position(|g| g.name == "urls").unwrap();
    let entry = acc.group_acc(urls_idx, "url");
    for i in 0..25_000 {
        entry.values.untimed_mut().insert(
            format!("/synthetic/path/with/some/length/item/{i:05}"),
            vec![Cell::I(1), Cell::I(2), Cell::I(3), Cell::I(4)],
        );
    }
    acc.sources = 1;
    let raw_len = acc.encode_partial().len();
    assert!(raw_len > 2 * 1024 * 1024);

    ALLOC_CAP.with(|cap| cap.set(raw_len - 1));
    let _guard = CapGuard;

    let packed = acc.encode_packed_owned(256 * 1024).unwrap();
    let decoded = Acc::decode_packed_partial(packed, Unit::Hour).unwrap();
    assert_eq!(decoded.groups[urls_idx]["url"].values.len(), 25_000);
}

#[test]
fn large_slice_fields_split_into_bounded_row_groups_with_valid_layout() {
    let start = 1_800_000_000i64;
    let mut acc = Acc::new(Unit::Hour);
    acc.sources = 1;
    acc.fields.insert(
        "url".into(),
        FieldAcc {
            total: 70_000.0,
            truncated: false,
            values: Default::default(),
            sources: 1,
            ..Default::default()
        },
    );
    let mut status_slices = FastMap::default();
    for s_idx in 0..145usize {
        let mut field_values = FastMap::default();
        for u_idx in 0..500usize {
            field_values.insert(format!("/path/{u_idx:03}"), (500 - u_idx) as f64);
        }
        let mut fields = BTreeMap::new();
        fields.insert(
            "url".into(),
            SliceField {
                total: 500.0,
                truncated: false,
                values: field_values,
                ..Default::default()
            },
        );
        status_slices.insert(
            format!("{:03}", 200 + s_idx),
            SliceAcc {
                requests: 500.0,
                ips: Hll::default(),
                minutes: BTreeMap::new(),
                fields,
            },
        );
    }
    acc.pivots.insert(
        "status".into(),
        PivotAcc {
            total: 72_500.0,
            truncated: false,
            values: status_slices,
            sources: 1,
            ..Default::default()
        },
    );

    let bytes = acc.write(start, Some(Unit::Hour), "hour").unwrap();
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone())).unwrap();
    let meta = reader.metadata();
    let kv = meta.file_metadata().key_value_metadata().unwrap();
    let layout_str = kv
        .iter()
        .find(|kv| kv.key == "flp_summary_layout")
        .and_then(|kv| kv.value.as_deref())
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_str(layout_str).unwrap();
    let rgs = parsed["rg"].as_array().unwrap();
    assert_eq!(
        rgs.len(),
        meta.num_row_groups(),
        "flp_summary_layout row-group count must equal actual Parquet row groups"
    );
    assert!(
        meta.num_row_groups() >= 5,
        "expected large slice_fields section to split across multiple bounded row groups, got {}",
        meta.num_row_groups()
    );
    for rg_idx in 0..meta.num_row_groups() {
        assert!(
            meta.row_group(rg_idx).num_rows() <= MAX_SUMMARY_RG_ROWS as i64,
            "row group {rg_idx} exceeded {MAX_SUMMARY_RG_ROWS} rows: {}",
            meta.row_group(rg_idx).num_rows()
        );
    }

    let mut folded = Acc::new(Unit::Day);
    folded.fold(bytes, 1).unwrap();
    assert_eq!(folded.pivots["status"].values.len(), 145);
    assert_eq!(folded.pivots["status"].total, 72_500.0);
}

#[test]
fn counting_zstd_writer_single_and_multi_part_match_unpack() {
    let mut payload = PARTIAL_MAGIC.to_vec();
    payload.reserve(64 * 1024);
    for i in 0..2048u32 {
        payload.extend_from_slice(format!("row-{i:04}-payload-data;").as_bytes());
    }

    let mut single_writer = CountingZstdWriter::new(1_000_000).unwrap();
    single_writer.put(&payload).unwrap();
    let single_objs = single_writer.finish_split().unwrap();
    assert_eq!(single_objs.len(), 1);
    assert_eq!(unpack_partial(&single_objs).unwrap(), payload);

    let mut multi_writer = CountingZstdWriter::new(128).unwrap();
    multi_writer.put(&payload).unwrap();
    let multi_objs = multi_writer.finish_split().unwrap();
    assert!(multi_objs.len() > 1);
    assert!(multi_objs.iter().all(|o| o.len() <= 128));
    assert_eq!(unpack_partial(&multi_objs).unwrap(), payload);
}

#[test]
fn group_index_matches_groups_and_packed_partial_roundtrips() {
    for (idx, g) in GROUPS.iter().enumerate() {
        assert_eq!(group_index(g.name), Some(idx));
    }
    assert_eq!(group_index("nonexistent"), None);

    let start = 1_800_000_000;
    let win = rich_window(0);
    let expected = merge(&[&win], start, Unit::Hour).unwrap();

    let make_acc = || {
        let mut acc = Acc::new(Unit::Hour);
        acc.fold(win.clone(), 1).unwrap();
        acc.prune();
        acc
    };

    let single = make_acc().encode_packed_owned(1_000_000).unwrap();
    assert_eq!(single.len(), 1);
    assert_eq!(
        Acc::decode_packed_partial(single.clone(), Unit::Hour)
            .unwrap()
            .write(start, Some(Unit::Hour), "hour")
            .unwrap(),
        expected
    );

    let multi = make_acc().encode_packed_owned(128).unwrap();
    assert!(multi.len() > 1);
    assert!(multi.iter().all(|obj| obj.len() <= 128));
    assert_eq!(
        Acc::decode_packed_partial(multi, Unit::Hour)
            .unwrap()
            .write(start, Some(Unit::Hour), "hour")
            .unwrap(),
        expected
    );

    let mut bad_len = single.clone();
    bad_len[0][PACKED_MAGIC.len() + 4..PACKED_MAGIC.len() + 12]
        .copy_from_slice(&0u64.to_le_bytes());
    assert_eq!(
        Acc::decode_packed_partial(bad_len, Unit::Hour)
            .err()
            .as_deref(),
        Some("partial_unreadable:eof")
    );

    let mut trailing = single;
    trailing[0].extend_from_slice(b"trailing");
    assert_eq!(
        Acc::decode_packed_partial(trailing, Unit::Hour)
            .err()
            .as_deref(),
        Some("partial_unreadable:trailing")
    );
}

fn window_catalog_provenance(bytes: &[u8]) -> Option<String> {
    footer_value(bytes, "flp_request_catalog_plan")
}

#[test]
fn window_catalog_provenance_does_not_claim_capture_or_custom_plan_coverage() {
    let captured = window(0, true);
    let uncaptured = window(0, false);
    let plan = window_catalog_provenance(&captured)
        .expect("request window lost its emitting catalog-plan provenance");
    assert_eq!(plan, current_request_catalog_plan_id());
    assert_eq!(
        window_catalog_provenance(&uncaptured).as_deref(),
        Some(plan.as_str())
    );
    assert_eq!(tenant_total(captured), Some(3.0));
    assert_eq!(tenant_total(uncaptured), None);
}

#[test]
fn window_catalog_provenance_preserves_genuine_zero_and_unknown_capture() {
    let slot = crate::catalog::data()["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|field| field["id"] == "method")
        .unwrap()["wire_slot"]
        .as_u64()
        .unwrap() as usize;
    let mut bits = vec![0; slot / 8 + 1];
    bits[slot / 8] |= 1 << (slot % 8);
    let marker = format!("{}:", hex::encode(bits));
    let mut plans = Vec::new();
    for captured in [true, false] {
        let mut input = serde_json::json!({"timestamp": "2027-01-15T08:00:00Z"});
        if captured {
            input["method"] = serde_json::Value::Null;
            input["_fla_source_fields_v1"] = serde_json::Value::String(marker.clone());
        }
        let line = serde_json::to_vec(&input).unwrap();
        let compressed = zstd::stream::encode_all(line.as_slice(), 1).unwrap();
        let rows = convert::convert_object(&compressed, 300, 1_800_000_000).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        let window = summary::write_summary(&[&batch], 1_800_000_000).unwrap();
        plans.push(window_catalog_provenance(&window).unwrap());
        let mut acc = Acc::new(Unit::Hour);
        acc.fold(window, 1).unwrap();
        assert_eq!(acc.fields["method"].total, 0.0);
        assert_eq!(
            acc.groups[group_index("ins_source").unwrap()].contains_key("method"),
            captured
        );
    }
    assert_eq!(plans[0], plans[1]);
}

#[test]
fn window_catalog_provenance_is_not_promoted_through_legacy_or_resumed_bundles() {
    let current = window(0, true);
    assert!(window_catalog_provenance(&current).is_some());
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(current.clone())).unwrap();
    let metadata = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .iter()
        .filter(|kv| kv.key != "flp_request_catalog_plan")
        .cloned()
        .collect();
    let batches: Vec<_> = reader.build().unwrap().map(Result::unwrap).collect();
    assert_eq!(batches.len(), 1);
    let legacy = convert::encode_record_batch(summary::schema(), &batches[0], metadata).unwrap();
    assert_eq!(window_catalog_provenance(&legacy), None);

    for inputs in [
        vec![current.as_slice()],
        vec![current.as_slice(), legacy.as_slice()],
    ] {
        let hour = merge(&inputs, 1_800_000_000, Unit::Hour).unwrap();
        assert_eq!(window_catalog_provenance(&hour), None);
        assert_eq!(tenant_total(hour.clone()), Some((3 * inputs.len()) as f64));
        let day = merge(&[&hour], 1_800_000_000, Unit::Day).unwrap();
        assert_eq!(window_catalog_provenance(&day), None);
        assert_eq!(tenant_total(day), Some((3 * inputs.len()) as f64));
    }

    let mut partial = Acc::new(Unit::Hour);
    partial.fold(current, 1).unwrap();
    let mut resumed = Acc::decode_partial(&partial.encode_partial(), Unit::Hour).unwrap();
    resumed.fold(legacy, 1).unwrap();
    let hour = resumed
        .write(1_800_000_000, Some(Unit::Hour), "hour")
        .unwrap();
    assert_eq!(window_catalog_provenance(&hour), None);
    assert_eq!(tenant_total(hour), Some(6.0));
}

#[test]
fn categorical_counts_require_totals_from_every_source_even_after_resume() {
    let start = 1_800_000_000;
    let mut old = Acc::new(Unit::Hour);
    old.fold(window(0, false), 1).unwrap();
    old.fields.remove("method").unwrap();
    old.fields.remove("status").unwrap();
    let legacy = old.write(start, Some(Unit::Hour), "hour").unwrap();
    let mut partial = Acc::new(Unit::Day);
    partial.fold(legacy, 1).unwrap();
    let mut resumed = Acc::decode_partial(&partial.encode_partial(), Unit::Day).unwrap();
    resumed.fold(window(3600, false), 1).unwrap();
    let day = resumed.write(start, Some(Unit::Day), "day").unwrap();
    let mut output = Acc::default();
    output.fold(day, 1).unwrap();
    assert!(!output.fields.contains_key("method"));
    assert!(!output.fields.contains_key("status"));
    assert_eq!(output.fields["resp_header_content_encoding"].total, 0.0);
}

#[test]
fn catalog_plan_binds_recipe_semantics_even_with_identical_fields() {
    let mut catalog = crate::catalog::data().clone();
    catalog["categorical_rollups"]["method"]["nulls"] = "count".into();
    assert_ne!(
        request_catalog_plan_id(
            convert::schema_hash(),
            summary::fields(),
            summary::ip_sketch_fields(),
            &catalog,
        ),
        current_request_catalog_plan_id()
    );
}

#[test]
fn catalog_plan_changes_invalidate_durable_partial_identity() {
    let schema = super::super::convert::schema_hash();
    let catalog = crate::catalog::data();
    let fields = summary::fields();
    let ips = summary::ip_sketch_fields();
    let current = current_request_catalog_plan_id();
    let mut fewer_fields = fields.to_vec();
    fewer_fields.pop();
    let mut reversed_fields = fields.to_vec();
    reversed_fields.reverse();
    let mut fewer_ips = ips.to_vec();
    fewer_ips.pop();
    let mut changed_enum = catalog.clone();
    changed_enum["enum_encodings"]["CONN_SPEED_ENCODE"]["broadband"] = serde_json::json!("Z");
    let changed = [
        request_catalog_plan_id(schema, &fewer_fields, ips, catalog),
        request_catalog_plan_id(schema, &reversed_fields, ips, catalog),
        request_catalog_plan_id(schema, fields, &fewer_ips, catalog),
        request_catalog_plan_id("other-schema", fields, ips, catalog),
        request_catalog_plan_id(schema, fields, ips, &changed_enum),
    ];
    let names = ["summary=1800000000-1800000300-p1s0-n1.parquet"];
    for plan in changed {
        assert_ne!(plan, current);
        let other_layout = Acc::layout().replace(current, &plan);
        assert_ne!(partial_fp(&other_layout, names), partial_fingerprint(names));
    }
}

#[test]
fn url_error_counts_invalidate_partial_state_without_that_column() {
    let layout = Acc::layout();
    let (prefix, url) = layout.split_once("|ins_url:").unwrap();
    let (cols, rest) = url.split_once('|').unwrap();
    let previous = format!("{prefix}|ins_url:{}|{rest}", cols.replace(",errors", ""));
    let names = ["summary=1800000000-1800000300-p1s0-n1.parquet"];
    assert_ne!(partial_fp(&previous, names), partial_fingerprint(names));
}

#[test]
fn catalog_plan_tracks_effective_virtual_csv_sources() {
    let schema = super::super::convert::schema_hash();
    let fields = summary::fields();
    let ips = summary::ip_sketch_fields();
    let mut catalog = crate::catalog::data().clone();
    catalog["virtual_csv_columns"]["waf_sig_ind"] = serde_json::json!("edge_score_reason");
    assert_eq!(
        summary::effective_virtual_csv_columns(&catalog)["waf_sig_ind"],
        "edge_score_reason"
    );
    assert_ne!(
        request_catalog_plan_id(schema, fields, ips, &catalog),
        current_request_catalog_plan_id(),
        "a virtual categorical counter must not resume a different source column"
    );
    catalog["virtual_csv_columns"] = serde_json::Value::Null;
    assert_eq!(
        request_catalog_plan_id(schema, fields, ips, &catalog),
        current_request_catalog_plan_id(),
        "explicit built-in mappings and their fallback have identical semantics"
    );
    catalog["virtual_csv_columns"] = serde_json::json!({"waf_sig_ind": false});
    assert_eq!(
        summary::effective_virtual_csv_columns(&catalog)["waf_sig_ind"],
        "waf_sig"
    );
    assert_eq!(
        request_catalog_plan_id(schema, fields, ips, &catalog),
        current_request_catalog_plan_id(),
        "non-string mappings use the same production fallback"
    );
}

#[test]
fn catalog_plan_tracks_effective_legacy_enum_tables() {
    let mut catalog = crate::catalog::data().clone();
    catalog["enum_encodings"] = serde_json::Value::Null;
    catalog["enum_field_tables"] = serde_json::Value::Null;
    let identity = |catalog: &serde_json::Value| {
        request_catalog_plan_id(
            super::super::convert::schema_hash(),
            summary::fields(),
            summary::ip_sketch_fields(),
            catalog,
        )
    };
    let before = identity(&catalog);
    assert_eq!(
        super::super::convert::effective_enum_decode_maps(&catalog)["c_speed"]["B"],
        "broadband"
    );
    assert_eq!(
        before,
        current_request_catalog_plan_id(),
        "explicit and legacy fallback tables decode the same values"
    );
    catalog["CONN_SPEED_ENCODE"]["broadband"] = serde_json::json!("Z");
    assert_eq!(
        super::super::convert::effective_enum_decode_maps(&catalog)["c_speed"]["Z"],
        "broadband"
    );
    assert_ne!(
        identity(&catalog),
        before,
        "the production decoder also supports legacy top-level enum tables"
    );
}

#[test]
fn catalog_plan_tracks_marker_slots_outside_the_logged_wire_layout() {
    let mut catalog = crate::catalog::data().clone();
    let field = catalog["fields"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|field| field["id"] == "waf_sig_ind")
        .unwrap();
    assert!(crate::catalog::logged_vcl(field).is_none());
    field["wire_slot"] = serde_json::json!(254);
    assert_ne!(
        request_catalog_plan_id(
            super::super::convert::schema_hash(),
            summary::fields(),
            summary::ip_sketch_fields(),
            &catalog,
        ),
        current_request_catalog_plan_id(),
        "capture-marker interpretation is not limited to logged wire columns"
    );
}

#[test]
fn catalog_plan_identity_ignores_presentation_metadata() {
    let mut catalog = crate::catalog::data().clone();
    catalog["fields"][0]["label"] = serde_json::json!("A different display label");
    catalog["fields"][0]["description"] = serde_json::json!("Different help text");
    catalog["CONN_SPEED_ENCODE"]["broadband"] = serde_json::json!("Z");
    assert_eq!(
        request_catalog_plan_id(
            super::super::convert::schema_hash(),
            summary::fields(),
            summary::ip_sketch_fields(),
            &catalog,
        ),
        current_request_catalog_plan_id()
    );
}

#[test]
fn legacy_field_ip_source_counts_do_not_match_the_current_partial_fingerprint() {
    let names = ["summary=1800000000-1800000300-p1s0-n1.parquet"];
    let legacy_layout =
        Acc::layout().replacen(&format!("request:v{PARTIAL_VERSION}"), "request:v4", 1);
    assert_ne!(
        partial_fp(&legacy_layout, names),
        partial_fingerprint(names)
    );
}

#[test]
fn field_ip_coverage_survives_sketch_caps_and_partial_resume() {
    let start = 1_800_000_000;
    let window = |offset: usize, n: usize| {
        let plain: String = (offset..offset + n)
            .map(|i| {
                format!(
                    "{{\"timestamp\":\"2027-01-15T08:00:01Z\",\"ip\":\"192.0.2.1\",\"tls_ciphers_sha\":\"{i:064x}\"}}\n"
                )
            })
            .collect();
        let compressed = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
        let rows = convert::convert_object(&compressed, 300, start).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        summary::write_summary(&[&batch], start).unwrap()
    };
    let coverage = |bytes: Vec<u8>| {
        let mut found = None;
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let cols = Cols::new(&batch);
            for i in 0..batch.num_rows() {
                if cols.s(C::Bundle, i) == Some("field_ip_totals")
                    && cols.s(C::FieldName, i) == Some("tls_ciphers_sha")
                {
                    found = match cols.0[C::Truncated as usize] {
                        TypedCol::Bool(a) if a.is_valid(i) => Some(a.value(i)),
                        _ => None,
                    };
                }
            }
        }
        found
    };
    assert_eq!(coverage(window(0, summary::IP_TOP_K + 1)), Some(true));
    let first = window(0, 300);
    assert_eq!(coverage(first.clone()), Some(false));
    let mut hour = Acc::new(Unit::Hour);
    hour.fold(first, 1).unwrap();
    hour.prune();
    hour.fold(window(300, 300), 1).unwrap();
    hour.prune();
    let packed = hour.encode_packed_owned(1_000_000).unwrap();
    let resumed = Acc::decode_packed_partial(packed, Unit::Hour).unwrap();
    let hour = resumed.write(start, Some(Unit::Hour), "hour").unwrap();
    assert_ne!(coverage(hour.clone()), Some(false));
    let mut day = Acc::new(Unit::Day);
    day.fold(hour, 1).unwrap();
    let day = day.write(start, Some(Unit::Day), "day").unwrap();
    assert_ne!(coverage(day), Some(false));
}

#[test]
fn ins_ip_win_and_field_ip_totals_roundtrip_partial_and_gate_older_sources() {
    let start = 1_800_000_000;
    let schema = convert::RequestSchema::new(Vec::new());
    let plain = [
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:01Z",
            "ip": "1.1.1.1",
            "url": "/login",
            "status": 401,
            "ja4": "fp1",
            "ja3": "j1",
            "tls_ciphers_sha": "c1"
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:02Z",
            "ip": "2.2.2.2",
            "url": "/missing",
            "status": 404,
            "ja4": "fp1",
            "ja3": "j1",
            "tls_ciphers_sha": "c1"
        })
        .to_string(),
    ]
    .join("\n");
    let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
    let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
    let batch = converted.windows.into_values().next().unwrap();
    let new_win = summary::write_summary(&[&batch], start).unwrap();

    // Simulate a legacy v3 summary that lacks ins_ip/ip_win and field_ip_totals.
    let legacy_win = {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(new_win.clone()))
            .unwrap()
            .build()
            .unwrap();
        let mut filtered_batches = Vec::new();
        for rb in reader {
            let rb = rb.unwrap();
            let b_col = rb
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let f_col = rb
                .column_by_name("field")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let mut cols_vec = rb.columns().to_vec();
            let new_bundles: StringArray = (0..rb.num_rows())
                .map(|i| {
                    let bundle = b_col.value(i);
                    let field = f_col.value(i);
                    let drop_row = bundle == "field_ip_totals"
                        || (bundle == "ins_ip" && field == "ip_win")
                        || (bundle == "dim_totals" && field == "ip_win")
                        || (bundle == "all_fields_ip" && matches!(field, "ja4" | "ja3"));
                    Some(if drop_row { "legacy_ignored" } else { bundle })
                })
                .collect();
            let b_idx = rb.schema().index_of("bundle").unwrap();
            cols_vec[b_idx] = std::sync::Arc::new(new_bundles);
            filtered_batches.push(RecordBatch::try_new(rb.schema(), cols_vec).unwrap());
        }
        let refs: Vec<&RecordBatch> = filtered_batches.iter().collect();
        convert::write_with_metadata(
            summary::schema(),
            &refs,
            vec![KeyValue::new(
                "flp_summary".into(),
                summary::SUMMARY_VERSION.to_string(),
            )],
        )
        .unwrap()
    };

    // 1. Clean packed-partial round-trip preserves ip_win & field_ip_totals.
    let mut clean_acc = Acc::new(Unit::Hour);
    clean_acc.fold(new_win.clone(), 1).unwrap();
    clean_acc.prune();
    let packed = clean_acc.encode_packed_owned(1_000_000).unwrap();
    let clean_bundle = Acc::decode_packed_partial(packed, Unit::Hour)
        .unwrap()
        .write(start, Some(Unit::Hour), "hour")
        .unwrap();
    let has_row = |bytes: &[u8], want_bundle: &str, want_field: &str| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build()
            .unwrap();
        reader.into_iter().any(|rb| {
            let rb = rb.unwrap();
            let b = rb
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let f = rb
                .column_by_name("field")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..rb.num_rows()).any(|i| b.value(i) == want_bundle && f.value(i) == want_field)
        })
    };
    assert!(has_row(&clean_bundle, "ins_ip", "ip_win"));
    assert!(has_row(&clean_bundle, "field_ip_totals", "ja4"));
    assert!(has_row(&clean_bundle, "all_fields_ip", "ja4"));

    // 2. Mixing with a legacy v3 summary gates ip_win and ja4/ja3/tls_ciphers_sha IP sketches out,
    // while retaining ins_ip/ip.
    let mixed_bundle = merge(
        &[new_win.as_slice(), legacy_win.as_slice()],
        start,
        Unit::Hour,
    )
    .unwrap();
    assert!(has_row(&mixed_bundle, "ins_ip", "ip"));
    assert!(!has_row(&mixed_bundle, "ins_ip", "ip_win"));
    assert!(!has_row(&mixed_bundle, "field_ip_totals", "ja4"));
    assert!(!has_row(&mixed_bundle, "all_fields_ip", "ja4"));
    assert!(!has_row(
        &mixed_bundle,
        "field_ip_totals",
        "tls_ciphers_sha"
    ));
    assert!(!has_row(&mixed_bundle, "all_fields_ip", "tls_ciphers_sha"));
}

#[test]
fn partial_raw_max_is_256_mib_and_writer_matches_reader() {
    assert_eq!(PARTIAL_RAW_MAX, 256 << 20);
    let over = (PARTIAL_RAW_MAX as usize) + 1;
    let mut head = Vec::new();
    head.extend_from_slice(PACKED_MAGIC);
    head.extend_from_slice(&1u32.to_le_bytes());
    head.extend_from_slice(&(over as u64).to_le_bytes());
    head.extend_from_slice(&0u64.to_le_bytes());
    assert_eq!(
        unpack_partial(&[head]).unwrap_err(),
        "partial_unreadable:raw_len_max"
    );
    let mut legacy_head = Vec::new();
    legacy_head.extend_from_slice(PACKED_LEGACY_MAGIC);
    legacy_head.extend_from_slice(&1u32.to_le_bytes());
    legacy_head.extend_from_slice(&(over as u64).to_le_bytes());
    assert_eq!(
        unpack_partial(&[legacy_head]).unwrap_err(),
        "partial_unreadable:raw_len_max"
    );
    assert_eq!(
        pack_partial_chunks(over, &[0u8; 4], 4096).unwrap_err(),
        "partial_raw_too_large"
    );
    let mut writer = CountingZstdWriter::new(PARTIAL_PART_LIMIT).unwrap();
    let chunk = vec![0u8; 1 << 20];
    for _ in 0..256 {
        writer.put(&chunk).unwrap();
    }
    writer.put(&[0u8]).unwrap();
    assert_eq!(writer.finish_split().unwrap_err(), "partial_raw_too_large");
}

#[test]
fn crawler_ua_roundtrips_and_gates_legacy_sources() {
    let start = 1_800_000_000;
    let schema = convert::RequestSchema::new(Vec::new());
    let plain = [
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:01Z",
            "ua": "GPTBot/1.0",
            "resp_bytes": 4096
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:02Z",
            "ua": "Mozilla/5.0 Chrome/120.0",
            "resp_bytes": 1024
        })
        .to_string(),
    ]
    .join("\n");
    let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
    let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
    let batch = converted.windows.into_values().next().unwrap();
    let new_win = summary::write_summary(&[&batch], start).unwrap();

    let legacy_win = {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(new_win.clone()))
            .unwrap()
            .build()
            .unwrap();
        let mut filtered_batches = Vec::new();
        for rb in reader {
            let rb = rb.unwrap();
            let b_col = rb
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let v_col = rb
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let mut cols_vec = rb.columns().to_vec();
            let new_bundles: StringArray = (0..rb.num_rows())
                .map(|i| {
                    let bundle = b_col.value(i);
                    let drop_row = bundle == "crawler_ua"
                        || (bundle == "dim_totals"
                            && !v_col.is_null(i)
                            && v_col.value(i) == "crawler_ua");
                    Some(if drop_row { "legacy_ignored" } else { bundle })
                })
                .collect();
            let b_idx = rb.schema().index_of("bundle").unwrap();
            cols_vec[b_idx] = std::sync::Arc::new(new_bundles);
            filtered_batches.push(RecordBatch::try_new(rb.schema(), cols_vec).unwrap());
        }
        let refs: Vec<&RecordBatch> = filtered_batches.iter().collect();
        convert::write_with_metadata(
            summary::schema(),
            &refs,
            vec![KeyValue::new(
                "flp_summary".into(),
                summary::SUMMARY_VERSION.to_string(),
            )],
        )
        .unwrap()
    };

    let mut clean_acc = Acc::new(Unit::Hour);
    clean_acc.fold(new_win.clone(), 1).unwrap();
    clean_acc.fold(new_win.clone(), 1).unwrap();
    clean_acc.prune();
    let packed = clean_acc.encode_packed_owned(1_000_000).unwrap();
    let clean_bundle = Acc::decode_packed_partial(packed, Unit::Hour)
        .unwrap()
        .write(start, Some(Unit::Hour), "hour")
        .unwrap();

    let read_crawler_ua = |bytes: &[u8]| -> (Option<i64>, Option<(i64, i64)>) {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut dim_total = None;
        let mut gpt_row = None;
        for rb in reader {
            let rb = rb.unwrap();
            let b = rb
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let f = rb
                .column_by_name("field")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let v = rb
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let reqs = exact_i64_col(&rb, "requests").unwrap();
            let rbytes = exact_i64_col(&rb, "resp_bytes_sum").unwrap();
            for i in 0..rb.num_rows() {
                if b.value(i) == "dim_totals" && f.value(i) == "ua" && v.value(i) == "crawler_ua" {
                    dim_total = Some(reqs.value(i));
                } else if b.value(i) == "crawler_ua"
                    && f.value(i) == "ua"
                    && v.value(i) == "GPTBot/1.0"
                {
                    gpt_row = Some((reqs.value(i), rbytes.value(i)));
                }
            }
        }
        (dim_total, gpt_row)
    };

    assert_eq!(read_crawler_ua(&clean_bundle), (Some(2), Some((2, 8192))));

    let mixed_bundle = merge(
        &[new_win.as_slice(), legacy_win.as_slice()],
        start,
        Unit::Hour,
    )
    .unwrap();
    assert_eq!(read_crawler_ua(&mixed_bundle), (None, None));
}

#[test]
fn stale_browser_exact_marker_roundtrips_and_gates_legacy_sources() {
    let start = 1_800_000_000;
    let schema = convert::RequestSchema::new(Vec::new());
    let plain = [
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:01Z",
            "ip": "1.1.1.1",
            "ua": "Mozilla/5.0 Chrome/01.0"
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:02Z",
            "ip": "2.2.2.2",
            "ua": "Mozilla/5.0 Chrome/1.0"
        })
        .to_string(),
    ]
    .join("\n");
    let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
    let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
    let batch = converted.windows.into_values().next().unwrap();
    let new_win = summary::write_summary(&[&batch], start).unwrap();

    let legacy_win = {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(new_win.clone()))
            .unwrap()
            .build()
            .unwrap();
        let mut filtered_batches = Vec::new();
        for rb in reader {
            let rb = rb.unwrap();
            let b_col = rb
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let f_col = rb
                .column_by_name("field")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let mut cols_vec = rb.columns().to_vec();
            let new_bundles: StringArray = (0..rb.num_rows())
                .map(|i| {
                    let bundle = b_col.value(i);
                    let field = f_col.value(i);
                    let drop_row = bundle == "dim_totals" && field == "!stale_browser:exact_v1";
                    Some(if drop_row { "legacy_ignored" } else { bundle })
                })
                .collect();
            let b_idx = rb.schema().index_of("bundle").unwrap();
            cols_vec[b_idx] = std::sync::Arc::new(new_bundles);
            filtered_batches.push(RecordBatch::try_new(rb.schema(), cols_vec).unwrap());
        }
        let refs: Vec<&RecordBatch> = filtered_batches.iter().collect();
        convert::write_with_metadata(
            summary::schema(),
            &refs,
            vec![KeyValue::new(
                "flp_summary".into(),
                summary::SUMMARY_VERSION.to_string(),
            )],
        )
        .unwrap()
    };

    let has_exact = |bytes: &[u8]| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build()
            .unwrap();
        reader.into_iter().any(|rb| {
            let rb = rb.unwrap();
            let b = rb
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let f = rb
                .column_by_name("field")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let v = rb
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..rb.num_rows()).any(|i| {
                b.value(i) == "dim_totals"
                    && f.value(i) == "!stale_browser:exact_v1"
                    && v.value(i) == "ins_source"
            })
        })
    };

    let clean = merge(&[new_win.as_slice()], start, Unit::Hour).unwrap();
    assert!(has_exact(&clean));

    let mixed = merge(
        &[new_win.as_slice(), legacy_win.as_slice()],
        start,
        Unit::Hour,
    )
    .unwrap();
    assert!(!has_exact(&mixed));
}

#[test]
fn ins_lat_server_region_folds_and_drops_on_mixed_legacy_v3() {
    let start = 1_800_000_000;
    let schema = convert::RequestSchema::new(Vec::new());
    let plain = [
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:01Z",
            "pop": "ORD",
            "server_region": "US-Central",
            "elapsed": 250_000
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:02Z",
            "pop": "ORD",
            "server_region": "US-Central",
            "elapsed": 350_000
        })
        .to_string(),
    ]
    .join("\n");
    let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
    let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
    let batch = converted.windows.into_values().next().unwrap();
    let new_win = summary::write_summary(&[&batch], start).unwrap();

    let legacy_win = {
        let mut filtered_batches = Vec::new();
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&new_win))
                .unwrap()
                .build()
                .unwrap();
        for rb in reader {
            let rb = rb.unwrap();
            let b_col = rb
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let f_col = rb
                .column_by_name("field")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let v_col = rb
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let mut cols_vec = rb.columns().to_vec();
            let new_bundles: StringArray = (0..rb.num_rows())
                .map(|i| {
                    let bundle = b_col.value(i);
                    let field = f_col.value(i);
                    let value = v_col.value(i);
                    let drop_row = (bundle == "ins_lat" && field == "server_region")
                        || (bundle == "dim_totals"
                            && field == "server_region"
                            && value == "ins_lat");
                    Some(if drop_row { "legacy_ignored" } else { bundle })
                })
                .collect();
            let b_idx = rb.schema().index_of("bundle").unwrap();
            cols_vec[b_idx] = std::sync::Arc::new(new_bundles);
            filtered_batches.push(RecordBatch::try_new(rb.schema(), cols_vec).unwrap());
        }
        let refs: Vec<&RecordBatch> = filtered_batches.iter().collect();
        convert::write_with_metadata(
            summary::schema(),
            &refs,
            vec![KeyValue::new(
                "flp_summary".into(),
                summary::SUMMARY_VERSION.to_string(),
            )],
        )
        .unwrap()
    };

    let has_region = |bytes: &[u8], field: &str| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build()
            .unwrap();
        reader.into_iter().any(|rb| {
            let rb = rb.unwrap();
            let b = rb
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let f = rb
                .column_by_name("field")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let v = rb
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..rb.num_rows()).any(|i| {
                (b.value(i) == "ins_lat" && f.value(i) == field)
                    || (b.value(i) == "dim_totals"
                        && f.value(i) == field
                        && v.value(i) == "ins_lat")
            })
        })
    };

    let clean = merge(&[new_win.as_slice(), new_win.as_slice()], start, Unit::Hour).unwrap();
    assert!(has_region(&clean, "server_region"));
    assert!(has_region(&clean, "pop"));

    let mixed = merge(
        &[new_win.as_slice(), legacy_win.as_slice()],
        start,
        Unit::Hour,
    )
    .unwrap();
    assert!(!has_region(&mixed, "server_region"));
    assert!(has_region(&mixed, "pop"));
}

#[test]
fn ins_lat_ottfb_and_timeout_split_fold_and_drop_on_mixed_legacy_v3() {
    let start = 1_800_000_000;
    let schema = convert::RequestSchema::new(Vec::new());
    let plain = [
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:01Z",
            "pop": "ORD",
            "elapsed": 250_000,
            "ottfb": 120_000,
            "oconnect_ms": 20
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:02Z",
            "pop": "ORD",
            "elapsed": 350_000,
            "ottfb": 200_000,
            "oconnect_ms": 30
        })
        .to_string(),
    ]
    .join("\n");
    let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
    let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
    let batch = converted.windows.into_values().next().unwrap();
    let new_win = summary::write_summary(&[&batch], start).unwrap();

    let legacy_win = {
        let mut filtered_batches = Vec::new();
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&new_win))
                .unwrap()
                .build()
                .unwrap();
        for rb in reader {
            let rb = rb.unwrap();
            let b_col = rb
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let f_col = rb
                .column_by_name("field")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let v_col = rb
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let mut cols_vec = rb.columns().to_vec();
            let new_bundles: StringArray = (0..rb.num_rows())
                .map(|i| {
                    let bundle = b_col.value(i);
                    let field = f_col.value(i);
                    let value = v_col.value(i);
                    let drop_row = (bundle == "ins_lat"
                        && matches!(field, "ottfb" | "timeout_split"))
                        || (bundle == "dim_totals"
                            && matches!(field, "ottfb" | "timeout_split")
                            && value == "ins_lat");
                    Some(if drop_row { "legacy_ignored" } else { bundle })
                })
                .collect();
            let b_idx = rb.schema().index_of("bundle").unwrap();
            cols_vec[b_idx] = std::sync::Arc::new(new_bundles);
            filtered_batches.push(RecordBatch::try_new(rb.schema(), cols_vec).unwrap());
        }
        let refs: Vec<&RecordBatch> = filtered_batches.iter().collect();
        convert::write_with_metadata(
            summary::schema(),
            &refs,
            vec![KeyValue::new(
                "flp_summary".into(),
                summary::SUMMARY_VERSION.to_string(),
            )],
        )
        .unwrap()
    };

    let has_field = |bytes: &[u8], field: &str| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build()
            .unwrap();
        reader.into_iter().any(|rb| {
            let rb = rb.unwrap();
            let b = rb
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let f = rb
                .column_by_name("field")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let v = rb
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..rb.num_rows()).any(|i| {
                (b.value(i) == "ins_lat" && f.value(i) == field)
                    || (b.value(i) == "dim_totals"
                        && f.value(i) == field
                        && v.value(i) == "ins_lat")
            })
        })
    };

    let clean = merge(&[new_win.as_slice(), new_win.as_slice()], start, Unit::Hour).unwrap();
    assert!(has_field(&clean, "ottfb"));
    assert!(has_field(&clean, "timeout_split"));
    assert!(has_field(&clean, "pop"));

    let mixed = merge(
        &[new_win.as_slice(), legacy_win.as_slice()],
        start,
        Unit::Hour,
    )
    .unwrap();
    assert!(!has_field(&mixed, "ottfb"));
    assert!(!has_field(&mixed, "timeout_split"));
    assert!(has_field(&mixed, "pop"));
}

#[test]
fn ins_asn_health_folds_and_drops_on_mixed_legacy_v3() {
    let start = 1_800_000_000;
    let schema = convert::RequestSchema::new(Vec::new());
    let plain = [
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:01Z",
            "asn": 15169,
            "p_type": "hosting",
            "ploss": 0.1,
            "rtt_var": 40,
            "retrans": 3
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:02Z",
            "asn": 15169,
            "p_type": "hosting",
            "ploss": 0.2,
            "rtt_var": 60,
            "retrans": 1
        })
        .to_string(),
    ]
    .join("\n");
    let gz = zstd::stream::encode_all(plain.as_bytes(), 1).unwrap();
    let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
    let batch = converted.windows.into_values().next().unwrap();
    let new_win = summary::write_summary(&[&batch], start).unwrap();

    let legacy_win = {
        let mut filtered_batches = Vec::new();
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&new_win))
                .unwrap()
                .build()
                .unwrap();
        for rb in reader {
            let rb = rb.unwrap();
            let b_col = rb
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let f_col = rb
                .column_by_name("field")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let v_col = rb
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let mut cols_vec = rb.columns().to_vec();
            let new_bundles: StringArray = (0..rb.num_rows())
                .map(|i| {
                    let bundle = b_col.value(i);
                    let field = f_col.value(i);
                    let value = v_col.value(i);
                    let drop_row = (bundle == "ins_asn" && field == "health")
                        || (bundle == "dim_totals" && field == "health" && value == "ins_asn");
                    Some(if drop_row { "legacy_ignored" } else { bundle })
                })
                .collect();
            let b_idx = rb.schema().index_of("bundle").unwrap();
            cols_vec[b_idx] = std::sync::Arc::new(new_bundles);
            filtered_batches.push(RecordBatch::try_new(rb.schema(), cols_vec).unwrap());
        }
        let refs: Vec<&RecordBatch> = filtered_batches.iter().collect();
        convert::write_with_metadata(
            summary::schema(),
            &refs,
            vec![KeyValue::new(
                "flp_summary".into(),
                summary::SUMMARY_VERSION.to_string(),
            )],
        )
        .unwrap()
    };

    let has_asn_field = |bytes: &[u8], field: &str| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build()
            .unwrap();
        reader.into_iter().any(|rb| {
            let rb = rb.unwrap();
            let b = rb
                .column_by_name("bundle")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let f = rb
                .column_by_name("field")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let v = rb
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..rb.num_rows()).any(|i| {
                (b.value(i) == "ins_asn" && f.value(i) == field)
                    || (b.value(i) == "dim_totals"
                        && f.value(i) == field
                        && v.value(i) == "ins_asn")
            })
        })
    };

    let clean = merge(&[new_win.as_slice(), new_win.as_slice()], start, Unit::Hour).unwrap();
    assert!(has_asn_field(&clean, "health"));
    assert!(has_asn_field(&clean, "asn"));

    let mixed = merge(
        &[new_win.as_slice(), legacy_win.as_slice()],
        start,
        Unit::Hour,
    )
    .unwrap();
    assert!(!has_asn_field(&mixed, "health"));
    assert!(has_asn_field(&mixed, "asn"));
}

#[test]
fn resumed_partial_defers_before_folding_on_memory_stop() {
    use crate::{
        admin::{FosRequest, FosResponse, Record, Service},
        ingest::catalog::Head,
        setup::SetupStores,
        shell::Runtime,
    };
    use serde_json::{json, Value};
    use std::{
        cell::{Cell, RefCell},
        time::Instant,
    };

    assert_eq!(HEAP_STOP_MIB, 88);

    struct MockRt {
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
        fetched: RefCell<Vec<String>>,
        remaining: Cell<u32>,
        heap_mib: Cell<Option<u32>>,
    }
    impl SetupStores for MockRt {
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
    impl Runtime for MockRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(Some("tok".into()))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            1_800_003_600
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
            Ok(None)
        }
        fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
            Ok(true)
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            let key = request.key.trim_start_matches('/').to_owned();
            self.fetched.borrow_mut().push(key.clone());
            match self.objects.borrow().get(&key) {
                Some(body) => Ok(FosResponse {
                    status: 200,
                    body: body.clone(),
                    cdn_cache: None,
                    retry_after: None,
                }),
                None => Ok(FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                }),
            }
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining.get()
        }
        fn admin_cdn_get(
            &self,
            _service_id: &str,
            key: &str,
            _cdn_key: &str,
            _max_bytes: usize,
            _timeout: std::time::Duration,
        ) -> Result<FosResponse, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            let key = key.trim_start_matches('/').to_owned();
            self.fetched.borrow_mut().push(key.clone());
            match self.objects.borrow().get(&key) {
                Some(body) => Ok(FosResponse {
                    status: 200,
                    body: body.clone(),
                    cdn_cache: None,
                    retry_after: None,
                }),
                None => Ok(FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                }),
            }
        }
        fn heap_mib(&self) -> Option<u32> {
            self.heap_mib.get()
        }
    }

    let svc: Service = serde_json::from_value(json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
        "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
        "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
        "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
        "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
        "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
        "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();

    let w0 = window(0, false);
    let w1 = window(300, false);
    let folder = "processed/summary_bundles/hour=1800000000/";
    let s0 = format!("{folder}summary=w0-n3.parquet");
    let s1 = format!("{folder}summary=w1-n3.parquet");
    let final_key = format!("{folder}hour_bundle=c2-n6.parquet");

    let mut acc = Acc::fresh(Unit::Hour);
    acc.fold_source(w0.clone()).unwrap();
    let mut partial_objs = acc.encode_packed_owned(CDN_READ_LIMIT).unwrap();
    assert_eq!(partial_objs.len(), 1);
    let fp = partial_fp(&Acc::layout(), ["summary=w0-n3.parquet"]);
    let partial_key = format!("{folder}partial=c1-n3-h{fp:016x}.parquet");

    let rt = MockRt {
        objects: RefCell::new(BTreeMap::from([
            (partial_key.clone(), partial_objs.pop().unwrap()),
            (s0.clone(), w0),
            (s1.clone(), w1),
        ])),
        fetched: RefCell::new(Vec::new()),
        remaining: Cell::new(32),
        heap_mib: Cell::new(Some(HEAP_STOP_MIB)),
    };
    let store = Store {
        runtime: &rt,
        service: &svc,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx = Ctx {
        store: &store,
        cdn_key: "cdn",
        reserve: 0,
        windows: "processed/summary/".into(),
        bundles: "processed/summary_bundles/".into(),
        marker: "summary=",
        now: 1_800_003_600,
        present: HashMap::new(),
        prefetched_lists: HashMap::new(),
        report: BundleReport::default(),
        catalog: Head::default(),
        catalog_day_cache: HashMap::new(),
        publication: None,
        referenced: None,
        vcpu_seen: 0,
        entry_vcpu_ms: 0,
    };
    let job = Job {
        sources: vec![s0, s1.clone()],
        partials: vec![partial_key.clone()],
        final_key: Some(&final_key),
        folder: folder.to_owned(),
        start: 1_800_000_000,
        unit: Unit::Hour,
        coverage: None,
    };

    let step = ctx.build::<Acc>(job, None).unwrap();
    assert!(matches!(step, Step::Pending));
    assert_eq!(ctx.report.stopped, Some("heap"));
    assert_eq!(ctx.report.partials, 0);
    assert_eq!(rt.fetched.borrow().as_slice(), &[partial_key]);
    assert!(!rt.fetched.borrow().contains(&s1));
}

#[test]
fn read_partial_memory_stop_makes_progress_without_livelock() {
    use crate::{
        admin::{FosRequest, FosResponse, Record, Service},
        ingest::catalog::Head,
        setup::SetupStores,
        shell::Runtime,
    };
    use serde_json::{json, Value};
    use std::{
        cell::{Cell, RefCell},
        time::Instant,
    };

    struct MockRt {
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
        remaining: Cell<u32>,
        heap_mib: Cell<Option<u32>>,
    }
    impl SetupStores for MockRt {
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
    impl Runtime for MockRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(Some("tok".into()))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            1_800_003_600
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
            Ok(None)
        }
        fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
            Ok(true)
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            let key = request.key.trim_start_matches('/').to_owned();
            match request.method {
                "PUT" => {
                    self.objects.borrow_mut().insert(key, request.body.to_vec());
                    Ok(FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    })
                }
                "POST" => Ok(FosResponse {
                    status: 200,
                    body: b"<DeleteResult/>".to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                }),
                _ => match self.objects.borrow().get(&key) {
                    Some(body) => Ok(FosResponse {
                        status: 200,
                        body: body.clone(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                    None => Ok(FosResponse {
                        status: 404,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                },
            }
        }
        fn admin_fos_etag(
            &self,
            request: FosRequest<'_>,
        ) -> Result<(FosResponse, Option<String>), String> {
            use md5::{Digest, Md5};
            let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
            let response = self.admin_fos(request)?;
            Ok((response, Some(etag)))
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining.get()
        }
        fn admin_cdn_get(
            &self,
            _service_id: &str,
            key: &str,
            _cdn_key: &str,
            _max_bytes: usize,
            _timeout: std::time::Duration,
        ) -> Result<FosResponse, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            let key = key.trim_start_matches('/').to_owned();
            if key.contains("partial=") {
                self.heap_mib.set(Some(HEAP_STOP_MIB));
            }
            match self.objects.borrow().get(&key) {
                Some(body) => Ok(FosResponse {
                    status: 200,
                    body: body.clone(),
                    cdn_cache: None,
                    retry_after: None,
                }),
                None => Ok(FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                }),
            }
        }
        fn heap_mib(&self) -> Option<u32> {
            self.heap_mib.get()
        }
    }

    let svc: Service = serde_json::from_value(json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
        "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
        "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
        "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
        "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
        "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
        "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();

    let w0 = window(0, false);
    let w1 = window(300, false);
    let w2 = window(600, false);
    let expected = merge(
        &[w0.as_slice(), w1.as_slice(), w2.as_slice()],
        1_800_000_000,
        Unit::Hour,
    )
    .unwrap();
    let folder = "processed/summary_bundles/hour=1800000000/";
    let s0 = format!("{folder}summary=w0-n3.parquet");
    let s1 = format!("{folder}summary=w1-n3.parquet");
    let s2 = format!("{folder}summary=w2-n3.parquet");
    let final_key = format!("{folder}hour_bundle=c3-n9.parquet");

    let mut acc = Acc::fresh(Unit::Hour);
    acc.fold_source(w0.clone()).unwrap();
    let mut partial_objs = acc.encode_packed_owned(CDN_READ_LIMIT).unwrap();
    assert_eq!(partial_objs.len(), 1);
    let fp = partial_fp(&Acc::layout(), ["summary=w0-n3.parquet"]);
    let partial_key = format!("{folder}partial=c1-n3-h{fp:016x}.parquet");

    let rt = MockRt {
        objects: RefCell::new(BTreeMap::from([
            (partial_key, partial_objs.pop().unwrap()),
            (s0.clone(), w0),
            (s1.clone(), w1),
            (s2.clone(), w2),
        ])),
        remaining: Cell::new(64),
        heap_mib: Cell::new(Some(40)),
    };

    let run_turn = |rt: &MockRt| {
        rt.heap_mib.set(Some(40));
        let store = Store {
            runtime: rt,
            service: &svc,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "cdn",
            reserve: 0,
            windows: "processed/summary/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_003_600,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let partials: Vec<String> = rt
            .objects
            .borrow()
            .keys()
            .filter(|k| k.contains("partial="))
            .cloned()
            .collect();
        let job = Job {
            sources: vec![s0.clone(), s1.clone(), s2.clone()],
            partials,
            final_key: Some(&final_key),
            folder: folder.to_owned(),
            start: 1_800_000_000,
            unit: Unit::Hour,
            coverage: None,
        };
        let step = ctx.build::<Acc>(job, None).unwrap();
        (step, ctx.report)
    };

    // Turn 1: `read_partial` itself pushes heap to `HEAP_STOP_MIB`, yet it folds `s1` and
    // writes a c2 partial instead of livelocking.
    let (step1, rep1) = run_turn(&rt);
    assert!(matches!(step1, Step::Pending));
    assert_eq!(rep1.stopped, Some("heap"));
    assert_eq!(rep1.partials, 1);
    assert!(rt
        .objects
        .borrow()
        .keys()
        .any(|k| k.contains("partial=c2-n6-h")));

    // Turn 2: resumes c2 partial (pushing heap to `HEAP_STOP_MIB`), folds `s2`, and defers
    // final write via c3 partial.
    let (step2, rep2) = run_turn(&rt);
    assert!(matches!(step2, Step::Pending));
    assert_eq!(rep2.stopped, Some("heap"));
    assert_eq!(rep2.partials, 1);
    assert!(rt
        .objects
        .borrow()
        .keys()
        .any(|k| k.contains("partial=c3-n9-h")));

    // Turn 3: resumes c3 partial with no remaining sources to fold and writes `final_key`.
    let (step3, rep3) = run_turn(&rt);
    assert!(matches!(step3, Step::Done));
    assert_eq!(rep3.stopped, None);
    assert_eq!(rt.objects.borrow().get(&final_key), Some(&expected));
}

#[test]
fn summary_bundle_memory_guards_prevent_oom_without_livelock() {
    use crate::{
        admin::{FosRequest, FosResponse, Record, Service},
        ingest::catalog::Head,
        setup::SetupStores,
        shell::Runtime,
    };
    use serde_json::{json, Value};
    use std::{
        cell::{Cell, RefCell},
        time::Instant,
    };

    struct MockRt {
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
        remaining: Cell<u32>,
        linear_high_water: Cell<Option<u64>>,
        set_linear_on_put_partial: Cell<Option<u64>>,
        set_linear_on_cdn_get: Cell<Option<u64>>,
    }
    impl SetupStores for MockRt {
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
    impl Runtime for MockRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(Some("tok".into()))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            1_800_003_600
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
            Ok(None)
        }
        fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
            Ok(true)
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            let key = request.key.trim_start_matches('/').to_owned();
            match request.method {
                "PUT" => {
                    if key.contains("partial=") {
                        if let Some(bytes) = self.set_linear_on_put_partial.get() {
                            self.linear_high_water.set(Some(bytes));
                        }
                    }
                    self.objects.borrow_mut().insert(key, request.body.to_vec());
                    Ok(FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    })
                }
                "POST" => Ok(FosResponse {
                    status: 200,
                    body: b"<DeleteResult/>".to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                }),
                _ => match self.objects.borrow().get(&key) {
                    Some(body) => Ok(FosResponse {
                        status: 200,
                        body: body.clone(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                    None => Ok(FosResponse {
                        status: 404,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                },
            }
        }
        fn admin_fos_etag(
            &self,
            request: FosRequest<'_>,
        ) -> Result<(FosResponse, Option<String>), String> {
            use md5::{Digest, Md5};
            let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
            let response = self.admin_fos(request)?;
            Ok((response, Some(etag)))
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining.get()
        }
        fn admin_cdn_get(
            &self,
            _service_id: &str,
            key: &str,
            _cdn_key: &str,
            _max_bytes: usize,
            _timeout: std::time::Duration,
        ) -> Result<FosResponse, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            let key = key.trim_start_matches('/').to_owned();
            if !key.contains("partial=") {
                if let Some(bytes) = self.set_linear_on_cdn_get.get() {
                    self.linear_high_water.set(Some(bytes));
                }
            }
            match self.objects.borrow().get(&key) {
                Some(body) => Ok(FosResponse {
                    status: 200,
                    body: body.clone(),
                    cdn_cache: None,
                    retry_after: None,
                }),
                None => Ok(FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                }),
            }
        }
        fn linear_memory_high_water_bytes(&self) -> Option<u64> {
            self.linear_high_water.get()
        }
    }

    let svc: Service = serde_json::from_value(json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
        "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
        "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
        "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
        "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
        "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
        "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();

    let folder = "processed/summary_bundles/hour=1800000000/";
    fn make_ctx<'a, 'b>(store: &'a Store<'b, MockRt>) -> Ctx<'a, 'b, MockRt> {
        Ctx {
            store,
            cdn_key: "cdn",
            reserve: 0,
            windows: "processed/summary/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_003_600,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        }
    }

    // 1. Resumed full partial with prior work in the same execution defers `acc.finish` on
    //    `FINAL_LINEAR_MEMORY_STOP_BYTES`, while a fresh execution without prior work finishes.
    let w0 = window(0, false);
    let w1 = window(300, false);
    let s0 = format!("{folder}summary=w0-n3.parquet");
    let s1 = format!("{folder}summary=w1-n3.parquet");
    let final_key = format!("{folder}hour_bundle=c2-n6.parquet");
    let mut acc = Acc::fresh(Unit::Hour);
    acc.fold_source(w0.clone()).unwrap();
    acc.fold_source(w1.clone()).unwrap();
    let mut partial_objs = acc.encode_packed_owned(CDN_READ_LIMIT).unwrap();
    let fp = partial_fp(
        &Acc::layout(),
        ["summary=w0-n3.parquet", "summary=w1-n3.parquet"],
    );
    let partial_key = format!("{folder}partial=c2-n6-h{fp:016x}.parquet");

    let rt1 = MockRt {
        objects: RefCell::new(BTreeMap::from([
            (partial_key.clone(), partial_objs.pop().unwrap()),
            (s0.clone(), w0.clone()),
            (s1.clone(), w1.clone()),
        ])),
        remaining: Cell::new(32),
        linear_high_water: Cell::new(Some(FINAL_LINEAR_MEMORY_STOP_BYTES)),
        set_linear_on_put_partial: Cell::new(None),
        set_linear_on_cdn_get: Cell::new(None),
    };
    let store1 = Store {
        runtime: &rt1,
        service: &svc,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx1 = make_ctx(&store1);
    ctx1.report.sources = 1;
    let step = ctx1
        .build::<Acc>(
            Job {
                sources: vec![s0.clone(), s1.clone()],
                partials: vec![partial_key.clone()],
                final_key: Some(&final_key),
                folder: folder.to_owned(),
                start: 1_800_000_000,
                unit: Unit::Hour,
                coverage: None,
            },
            None,
        )
        .unwrap();
    assert!(matches!(step, Step::Pending));
    assert_eq!(ctx1.report.stopped, Some("heap"));
    assert!(!rt1.objects.borrow().contains_key(&final_key));

    let mut ctx1_fresh = make_ctx(&store1);
    let step_fresh = ctx1_fresh
        .build::<Acc>(
            Job {
                sources: vec![s0.clone(), s1.clone()],
                partials: vec![partial_key],
                final_key: Some(&final_key),
                folder: folder.to_owned(),
                start: 1_800_000_000,
                unit: Unit::Hour,
                coverage: None,
            },
            None,
        )
        .unwrap();
    assert!(matches!(step_fresh, Step::Done));
    assert!(rt1.objects.borrow().contains_key(&final_key));

    // 2. Prior work + `memory_stop()` triggered during folding drops `acc` and defers
    //    without encoding a partial on top of an already-high heap.
    let rt2 = MockRt {
        objects: RefCell::new(BTreeMap::from([(s0.clone(), w0), (s1.clone(), w1)])),
        remaining: Cell::new(32),
        linear_high_water: Cell::new(None),
        set_linear_on_put_partial: Cell::new(None),
        set_linear_on_cdn_get: Cell::new(Some(LINEAR_MEMORY_STOP_BYTES)),
    };
    let store2 = Store {
        runtime: &rt2,
        service: &svc,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx2 = make_ctx(&store2);
    ctx2.report.bytes_written = 1024;
    let step2 = ctx2
        .build::<Acc>(
            Job {
                sources: vec![s0, s1],
                partials: Vec::new(),
                final_key: Some(&final_key),
                folder: folder.to_owned(),
                start: 1_800_000_000,
                unit: Unit::Hour,
                coverage: None,
            },
            None,
        )
        .unwrap();
    assert!(matches!(step2, Step::Pending));
    assert_eq!(ctx2.report.stopped, Some("heap"));
    assert_eq!(ctx2.report.partials, 0);
    assert!(!rt2.objects.borrow().keys().any(|k| k.contains("partial=")));

    // 3. `open_due` re-checks `final_memory_stop()` after `encode_packed_ref` and partial PUT
    //    so it does not call `acc.finish` on top of high linear memory.
    let mut open_sources = Vec::new();
    let mut open_objects = BTreeMap::new();
    for i in 0..OPEN_BUNDLE_MIN {
        let offset = (i as i64) * 60;
        let start = 1_800_000_000 + offset;
        let key = format!("{folder}summary={start}-{}-s{i}-n3.parquet", start + 60);
        open_objects.insert(key.clone(), window(offset, false));
        open_sources.push(key);
    }
    let rt3 = MockRt {
        objects: RefCell::new(open_objects),
        remaining: Cell::new(64),
        linear_high_water: Cell::new(None),
        set_linear_on_put_partial: Cell::new(Some(FINAL_LINEAR_MEMORY_STOP_BYTES)),
        set_linear_on_cdn_get: Cell::new(None),
    };
    let store3 = Store {
        runtime: &rt3,
        service: &svc,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx3 = make_ctx(&store3);
    let mut state = State::default();
    let step3 = ctx3
        .build::<Acc>(
            Job {
                sources: open_sources,
                partials: Vec::new(),
                final_key: None,
                folder: folder.to_owned(),
                start: 1_800_000_000,
                unit: Unit::Hour,
                coverage: None,
            },
            Some(Open {
                state: &mut state,
                covered: 0,
                settled: 1_800_003_600,
                cached_partials: false,
            }),
        )
        .unwrap();
    assert!(matches!(step3, Step::Pending));
    assert_eq!(ctx3.report.stopped, Some("heap"));
    assert_eq!(ctx3.report.partials, 1);
    assert!(!rt3
        .objects
        .borrow()
        .keys()
        .any(|k| k.contains("open_bundle=")));
}

#[test]
fn open_due_memory_stop_uses_owned_encode_and_prior_work_read_partial_defers_before_decode() {
    use crate::{
        admin::{FosRequest, FosResponse, Record, Service},
        ingest::catalog::Head,
        setup::SetupStores,
        shell::Runtime,
    };
    use serde_json::{json, Value};
    use std::{
        cell::{Cell, RefCell},
        sync::atomic::{AtomicBool, Ordering},
        time::Instant,
    };

    static ENCODE_REF_CALLED: AtomicBool = AtomicBool::new(false);
    static ENCODE_OWNED_CALLED: AtomicBool = AtomicBool::new(false);
    static DECODE_PACKED_CALLED: AtomicBool = AtomicBool::new(false);

    struct TrackFold(Acc);
    impl Fold for TrackFold {
        fn fresh(unit: Unit) -> Self {
            Self(Acc::fresh(unit))
        }
        fn fold_source(&mut self, bytes: Vec<u8>) -> Result<(), String> {
            self.0.fold_source(bytes)
        }
        fn prune_state(&mut self) {
            self.0.prune_state()
        }
        fn encode(&self) -> Result<Vec<u8>, String> {
            self.0.encode()
        }
        fn decode(raw: &[u8], unit: Unit) -> Result<Self, String> {
            Acc::decode(raw, unit).map(Self)
        }
        fn encode_packed_ref(&self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
            ENCODE_REF_CALLED.store(true, Ordering::SeqCst);
            self.0.encode_packed_ref(limit)
        }
        fn encode_packed_owned(self, limit: usize) -> Result<Vec<Vec<u8>>, String> {
            ENCODE_OWNED_CALLED.store(true, Ordering::SeqCst);
            self.0.encode_packed_owned(limit)
        }
        fn decode_packed(objects: Vec<Vec<u8>>, unit: Unit) -> Result<Self, String> {
            DECODE_PACKED_CALLED.store(true, Ordering::SeqCst);
            Acc::decode_packed(objects, unit).map(Self)
        }
        fn finish(self, start: i64, unit: Unit) -> Result<Vec<u8>, String> {
            self.0.finish(start, unit)
        }
        fn layout() -> String {
            Acc::layout()
        }
    }

    struct MockRt {
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
        remaining: Cell<u32>,
        heap_mib: Cell<Option<u32>>,
        trigger_heap_on_source_n: Cell<Option<usize>>,
        source_gets: Cell<usize>,
        trigger_heap_on_partial_get: Cell<bool>,
        set_remaining_on_source_n: Cell<Option<(usize, u32)>>,
    }
    impl SetupStores for MockRt {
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
    impl Runtime for MockRt {
        fn config(&self, _: &str) -> Result<Option<String>, String> {
            Ok(None)
        }
        fn secret(&self, _: &str) -> Result<Option<String>, String> {
            Ok(Some("tok".into()))
        }
        fn random(&self) -> Result<[u8; 32], String> {
            Ok([0; 32])
        }
        fn now(&self) -> u64 {
            1_800_003_600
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
            Ok(None)
        }
        fn admin_cas(&self, _: &str, _: Option<&str>, _: &Value) -> Result<bool, String> {
            Ok(true)
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            let key = request.key.trim_start_matches('/').to_owned();
            match request.method {
                "PUT" => {
                    self.objects.borrow_mut().insert(key, request.body.to_vec());
                    Ok(FosResponse {
                        status: 200,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    })
                }
                "POST" => Ok(FosResponse {
                    status: 200,
                    body: b"<DeleteResult/>".to_vec(),
                    cdn_cache: None,
                    retry_after: None,
                }),
                _ => match self.objects.borrow().get(&key) {
                    Some(body) => Ok(FosResponse {
                        status: 200,
                        body: body.clone(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                    None => Ok(FosResponse {
                        status: 404,
                        body: Vec::new(),
                        cdn_cache: None,
                        retry_after: None,
                    }),
                },
            }
        }
        fn admin_fos_etag(
            &self,
            request: FosRequest<'_>,
        ) -> Result<(FosResponse, Option<String>), String> {
            use md5::{Digest, Md5};
            let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
            let response = self.admin_fos(request)?;
            Ok((response, Some(etag)))
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining.get()
        }
        fn admin_cdn_get(
            &self,
            _service_id: &str,
            key: &str,
            _cdn_key: &str,
            _max_bytes: usize,
            _timeout: std::time::Duration,
        ) -> Result<FosResponse, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            let key = key.trim_start_matches('/').to_owned();
            if key.contains("partial=") {
                if self.trigger_heap_on_partial_get.get() {
                    self.heap_mib.set(Some(HEAP_STOP_MIB));
                }
            } else {
                let n = self.source_gets.get() + 1;
                self.source_gets.set(n);
                if self.trigger_heap_on_source_n.get() == Some(n) {
                    self.heap_mib.set(Some(HEAP_STOP_MIB));
                }
                if let Some((target_n, rem_after)) = self.set_remaining_on_source_n.get() {
                    if n == target_n {
                        self.remaining.set(rem_after);
                    }
                }
            }
            match self.objects.borrow().get(&key) {
                Some(body) => Ok(FosResponse {
                    status: 200,
                    body: body.clone(),
                    cdn_cache: None,
                    retry_after: None,
                }),
                None => Ok(FosResponse {
                    status: 404,
                    body: Vec::new(),
                    cdn_cache: None,
                    retry_after: None,
                }),
            }
        }
        fn heap_mib(&self) -> Option<u32> {
            self.heap_mib.get()
        }
    }

    let svc: Service = serde_json::from_value(json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
        "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
        "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
        "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
        "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
        "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
        "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();

    let folder = "processed/summary_bundles/hour=1800000000/";
    let mut open_sources = Vec::new();
    let mut open_objects = BTreeMap::new();
    for i in 0..OPEN_BUNDLE_MIN {
        let offset = (i as i64) * 60;
        let start = 1_800_000_000 + offset;
        let key = format!("{folder}summary={start}-{}-s{i}-n3.parquet", start + 60);
        open_objects.insert(key.clone(), window(offset, false));
        open_sources.push(key);
    }

    // 1. `!prior_work` + `open_due` + `memory_stop()` on the last fold forces `keep_for_open = false`
    //    so `encode_packed_owned` runs instead of holding `acc` live via `encode_packed_ref`.
    ENCODE_REF_CALLED.store(false, Ordering::SeqCst);
    ENCODE_OWNED_CALLED.store(false, Ordering::SeqCst);
    DECODE_PACKED_CALLED.store(false, Ordering::SeqCst);
    let rt1 = MockRt {
        objects: RefCell::new(open_objects.clone()),
        remaining: Cell::new(64),
        heap_mib: Cell::new(Some(40)),
        trigger_heap_on_source_n: Cell::new(Some(OPEN_BUNDLE_MIN)),
        source_gets: Cell::new(0),
        trigger_heap_on_partial_get: Cell::new(false),
        set_remaining_on_source_n: Cell::new(None),
    };
    let store1 = Store {
        runtime: &rt1,
        service: &svc,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx1 = Ctx {
        store: &store1,
        cdn_key: "cdn",
        reserve: 0,
        windows: "processed/summary/".into(),
        bundles: "processed/summary_bundles/".into(),
        marker: "summary=",
        now: 1_800_003_600,
        present: HashMap::new(),
        prefetched_lists: HashMap::new(),
        report: BundleReport::default(),
        catalog: Head::default(),
        catalog_day_cache: HashMap::new(),
        publication: None,
        referenced: None,
        vcpu_seen: 0,
        entry_vcpu_ms: 0,
    };
    let mut state = State::default();
    let step1 = ctx1
        .build::<TrackFold>(
            Job {
                sources: open_sources.clone(),
                partials: Vec::new(),
                final_key: None,
                folder: folder.to_owned(),
                start: 1_800_000_000,
                unit: Unit::Hour,
                coverage: None,
            },
            Some(Open {
                state: &mut state,
                covered: 0,
                settled: 1_800_003_600,
                cached_partials: false,
            }),
        )
        .unwrap();
    assert!(matches!(step1, Step::Pending));
    assert_eq!(ctx1.report.stopped, Some("heap"));
    assert_eq!(ctx1.report.partials, 1);
    assert!(ENCODE_OWNED_CALLED.load(Ordering::SeqCst));
    assert!(!ENCODE_REF_CALLED.load(Ordering::SeqCst));
    assert!(!rt1
        .objects
        .borrow()
        .keys()
        .any(|k| k.contains("open_bundle=")));

    // 2. `prior_work` + `memory_stop()` triggered during `read_partial` defers before
    //    `A::decode_packed` so the partial is not decoded on top of high memory.
    DECODE_PACKED_CALLED.store(false, Ordering::SeqCst);
    let partial_key = rt1
        .objects
        .borrow()
        .keys()
        .find(|k| k.contains("partial="))
        .cloned()
        .unwrap();
    let rt2 = MockRt {
        objects: RefCell::new(rt1.objects.borrow().clone()),
        remaining: Cell::new(64),
        heap_mib: Cell::new(Some(40)),
        trigger_heap_on_source_n: Cell::new(None),
        source_gets: Cell::new(0),
        trigger_heap_on_partial_get: Cell::new(true),
        set_remaining_on_source_n: Cell::new(None),
    };
    let store2 = Store {
        runtime: &rt2,
        service: &svc,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx2 = Ctx {
        store: &store2,
        cdn_key: "cdn",
        reserve: 0,
        windows: "processed/summary/".into(),
        bundles: "processed/summary_bundles/".into(),
        marker: "summary=",
        now: 1_800_003_600,
        present: HashMap::new(),
        prefetched_lists: HashMap::new(),
        report: BundleReport::default(),
        catalog: Head::default(),
        catalog_day_cache: HashMap::new(),
        publication: None,
        referenced: None,
        vcpu_seen: 0,
        entry_vcpu_ms: 0,
    };
    ctx2.report.sources = 1;
    let step2 = ctx2
        .build::<TrackFold>(
            Job {
                sources: open_sources.clone(),
                partials: vec![partial_key.clone()],
                final_key: None,
                folder: folder.to_owned(),
                start: 1_800_000_000,
                unit: Unit::Hour,
                coverage: None,
            },
            None,
        )
        .unwrap();
    assert!(matches!(step2, Step::Pending));
    assert_eq!(ctx2.report.stopped, Some("heap"));
    assert!(!DECODE_PACKED_CALLED.load(Ordering::SeqCst));

    // 3. `inventory_blocks > 0` counts as `prior_work` so multi-block catalog inventory walks
    //    also defer on `memory_stop()` before decoding a partial on top of high memory.
    DECODE_PACKED_CALLED.store(false, Ordering::SeqCst);
    let rt3 = MockRt {
        objects: RefCell::new(rt1.objects.borrow().clone()),
        remaining: Cell::new(64),
        heap_mib: Cell::new(Some(40)),
        trigger_heap_on_source_n: Cell::new(None),
        source_gets: Cell::new(0),
        trigger_heap_on_partial_get: Cell::new(true),
        set_remaining_on_source_n: Cell::new(None),
    };
    let store3 = Store {
        runtime: &rt3,
        service: &svc,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx3 = Ctx {
        store: &store3,
        cdn_key: "cdn",
        reserve: 0,
        windows: "processed/summary/".into(),
        bundles: "processed/summary_bundles/".into(),
        marker: "summary=",
        now: 1_800_003_600,
        present: HashMap::new(),
        prefetched_lists: HashMap::new(),
        report: BundleReport {
            inventory_blocks: 1,
            ..BundleReport::default()
        },
        catalog: Head::default(),
        catalog_day_cache: HashMap::new(),
        publication: None,
        referenced: None,
        vcpu_seen: 0,
        entry_vcpu_ms: 0,
    };
    let step3 = ctx3
        .build::<TrackFold>(
            Job {
                sources: open_sources.clone(),
                partials: vec![partial_key],
                final_key: None,
                folder: folder.to_owned(),
                start: 1_800_000_000,
                unit: Unit::Hour,
                coverage: None,
            },
            None,
        )
        .unwrap();
    assert!(matches!(step3, Step::Pending));
    assert_eq!(ctx3.report.stopped, Some("heap"));
    assert!(!DECODE_PACKED_CALLED.load(Ordering::SeqCst));

    // 4. `open_due` without room for partial PUT + open_bundle PUT + state write (or +1 delete
    //    when an older partial exists) forces `keep_for_open = false` so `encode_packed_owned`
    //    runs instead of keeping `acc` live through `encode_packed_ref`.
    ENCODE_REF_CALLED.store(false, Ordering::SeqCst);
    ENCODE_OWNED_CALLED.store(false, Ordering::SeqCst);
    let rt4 = MockRt {
        objects: RefCell::new(open_objects.clone()),
        remaining: Cell::new(OPEN_BUNDLE_MIN as u32 + 4),
        heap_mib: Cell::new(Some(40)),
        trigger_heap_on_source_n: Cell::new(None),
        source_gets: Cell::new(0),
        trigger_heap_on_partial_get: Cell::new(false),
        set_remaining_on_source_n: Cell::new(Some((OPEN_BUNDLE_MIN, 2))),
    };
    let store4 = Store {
        runtime: &rt4,
        service: &svc,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx4 = Ctx {
        store: &store4,
        cdn_key: "cdn",
        reserve: 0,
        windows: "processed/summary/".into(),
        bundles: "processed/summary_bundles/".into(),
        marker: "summary=",
        now: 1_800_003_600,
        present: HashMap::new(),
        prefetched_lists: HashMap::new(),
        report: BundleReport::default(),
        catalog: Head::default(),
        catalog_day_cache: HashMap::new(),
        publication: None,
        referenced: None,
        vcpu_seen: 0,
        entry_vcpu_ms: 0,
    };
    let mut state4 = State::default();
    let step4 = ctx4
        .build::<TrackFold>(
            Job {
                sources: open_sources.clone(),
                partials: Vec::new(),
                final_key: None,
                folder: folder.to_owned(),
                start: 1_800_000_000,
                unit: Unit::Hour,
                coverage: None,
            },
            Some(Open {
                state: &mut state4,
                covered: 0,
                settled: 1_800_003_600,
                cached_partials: false,
            }),
        )
        .unwrap();
    assert!(matches!(step4, Step::Pending));
    assert_eq!(ctx4.report.partials, 1);
    assert_eq!(ctx4.report.stopped, Some("call_budget"));
    assert!(ENCODE_OWNED_CALLED.load(Ordering::SeqCst));
    assert!(!ENCODE_REF_CALLED.load(Ordering::SeqCst));
    assert!(!rt4
        .objects
        .borrow()
        .keys()
        .any(|k| k.contains("open_bundle=")));

    // With a previous partial (delete_stale may consume 1 call), room(3) also forces owned encode.
    let prior_n = OPEN_BUNDLE_MIN - 1;
    let mut prior_acc = Acc::fresh(Unit::Hour);
    for i in 0..prior_n {
        prior_acc
            .fold_source(window((i as i64) * 60, false))
            .unwrap();
    }
    let prior_names: Vec<&str> = open_sources[..prior_n]
        .iter()
        .map(|k| file_name(k))
        .collect();
    let prior_fp = super::keys::partial_fp(&Acc::layout(), prior_names);
    let existing_partial = format!(
        "{folder}partial=c{prior_n}-n{}-h{prior_fp:016x}.parquet",
        prior_n * 3
    );
    let prior_body = prior_acc
        .encode_packed_owned(PARTIAL_PART_LIMIT)
        .unwrap()
        .pop()
        .unwrap();
    let mut objs5 = open_objects;
    objs5.insert(existing_partial.clone(), prior_body);
    ENCODE_REF_CALLED.store(false, Ordering::SeqCst);
    ENCODE_OWNED_CALLED.store(false, Ordering::SeqCst);
    let rt5 = MockRt {
        objects: RefCell::new(objs5),
        // Pass room(5) pre-gate and fold tail (5), then simulate retry leaving 3 (< 4).
        remaining: Cell::new(6),
        heap_mib: Cell::new(Some(40)),
        trigger_heap_on_source_n: Cell::new(None),
        source_gets: Cell::new(0),
        trigger_heap_on_partial_get: Cell::new(false),
        set_remaining_on_source_n: Cell::new(Some((1, 3))),
    };
    let store5 = Store {
        runtime: &rt5,
        service: &svc,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx5 = Ctx {
        store: &store5,
        cdn_key: "cdn",
        reserve: 0,
        windows: "processed/summary/".into(),
        bundles: "processed/summary_bundles/".into(),
        marker: "summary=",
        now: 1_800_003_600,
        present: HashMap::new(),
        prefetched_lists: HashMap::new(),
        report: BundleReport::default(),
        catalog: Head::default(),
        catalog_day_cache: HashMap::new(),
        publication: None,
        referenced: None,
        vcpu_seen: 0,
        entry_vcpu_ms: 0,
    };
    let mut state5 = State::default();
    let step5 = ctx5
        .build::<TrackFold>(
            Job {
                sources: open_sources,
                partials: vec![existing_partial],
                final_key: None,
                folder: folder.to_owned(),
                start: 1_800_000_000,
                unit: Unit::Hour,
                coverage: None,
            },
            Some(Open {
                state: &mut state5,
                covered: 0,
                settled: 1_800_003_600,
                cached_partials: false,
            }),
        )
        .unwrap();
    assert!(matches!(step5, Step::Pending));
    assert_eq!(ctx5.report.partials, 1);
    assert_eq!(ctx5.report.stopped, Some("call_budget"));
    assert!(ENCODE_OWNED_CALLED.load(Ordering::SeqCst));
    assert!(!ENCODE_REF_CALLED.load(Ordering::SeqCst));
}

#[test]
fn acc_fold_projects_non_null_columns_per_row_group_with_exact_parity() {
    let start = 1_800_000_000i64;
    let mut src = Acc::new(Unit::Hour);
    src.fold(rich_window(0), 1).unwrap();
    src.prune();
    let hour_bundle = src.write(start, Some(Unit::Hour), "hour").unwrap();

    let meta =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&hour_bundle))
            .unwrap()
            .metadata()
            .clone();
    assert!(meta.num_row_groups() > 1, "expected multiple row groups");
    let saw_all_null_col = (0..meta.num_row_groups()).any(|rg| {
        let rg_meta = meta.row_group(rg);
        let rows = rg_meta.num_rows();
        rows > 0
            && (0..rg_meta.num_columns()).any(|col| {
                rg_meta
                    .column(col)
                    .statistics()
                    .and_then(|s| s.null_count_opt())
                    .is_some_and(|nc| (nc as i64) >= rows)
            })
    });
    assert!(
        saw_all_null_col,
        "expected sparse row groups with all-null columns"
    );

    let mut projected = Acc::new(Unit::Day);
    projected.fold(hour_bundle.clone(), 1).unwrap();

    // Compare against unprojected read across all columns of the same file.
    let unprojected_builder =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(&hour_bundle))
            .unwrap();
    let reader = unprojected_builder.with_batch_size(1024).build().unwrap();
    let mut unprojected = Acc::new(Unit::Day);
    let mut seen = BTreeSet::new();
    let mut seen_field_ips = BTreeMap::new();
    let mut seen_groups = BTreeSet::new();
    let mut seen_pivots = BTreeSet::new();
    let mut saw_overview = false;
    let mut empty_overview = true;
    for batch in reader {
        let batch = batch.unwrap();
        let cols = Cols::new(&batch);
        for i in 0..batch.num_rows() {
            let Some(bundle) = cols.s(C::Bundle, i) else {
                continue;
            };
            match bundle {
                "overview" => {
                    saw_overview = true;
                    empty_overview &= cols.i(C::Requests, i) == Some(0);
                }
                "field_totals" => {
                    seen.insert(cols.s(C::FieldName, i).unwrap_or_default().to_owned());
                }
                "field_ip_totals" => {
                    let f = cols.s(C::FieldName, i).unwrap_or_default();
                    let complete = matches!(
                        cols.0[C::Truncated as usize],
                        TypedCol::Bool(a) if a.is_valid(i) && !a.value(i)
                    );
                    seen_field_ips
                        .entry(f.to_owned())
                        .and_modify(|held| *held &= complete)
                        .or_insert(complete);
                }
                "pivot_totals" => {
                    if let Some(p) = cols.s(C::Pivot, i) {
                        seen_pivots.insert(p.to_owned());
                    }
                }
                "dim_totals" => {
                    let g = cols.s(C::Value, i).unwrap_or_default();
                    if let Some(g) = group_index(g).filter(|&idx| unprojected.holds(&GROUPS[idx])) {
                        seen_groups
                            .insert((g, cols.s(C::FieldName, i).unwrap_or_default().to_owned()));
                    }
                }
                _ => {}
            }
            unprojected.fold_row(&cols, i, bundle);
        }
    }
    for field in seen {
        unprojected.fields.entry(field).or_default().sources += 1;
    }
    for (field, complete) in seen_field_ips {
        let entry = unprojected.field_ip_sources.entry(field).or_insert(0);
        if complete {
            *entry += 1;
        }
    }
    for (g, field) in seen_groups {
        unprojected.group_acc(g, &field).sources += 1;
    }
    for pivot in seen_pivots {
        unprojected.pivots.entry(pivot).or_default().sources += 1;
    }
    unprojected.sources += 1;
    if saw_overview && empty_overview {
        unprojected.empty_sources += 1;
    }

    assert_eq!(projected.sources, unprojected.sources);
    assert_eq!(projected.empty_sources, unprojected.empty_sources);
    assert_eq!(projected.fields.len(), unprojected.fields.len());
    assert_eq!(
        projected.write(start, Some(Unit::Day), "day").unwrap(),
        unprojected.write(start, Some(Unit::Day), "day").unwrap(),
    );
}

#[test]
fn day_partial_keeps_nontimed_histograms_packed_and_matches_direct_day_bundle() {
    let base = 1_800_000_000;
    let h0 = merge(&[&rich_window(base)], base, Unit::Hour).unwrap();
    let h1 = merge(&[&rich_window(base + HOUR_S)], base + HOUR_S, Unit::Hour).unwrap();

    let mut day = Acc::new(Unit::Day);
    day.fold(h0.clone(), 1).unwrap();
    day.prune();
    let packed = day.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();

    let mut resumed = Acc::decode_packed_partial(packed, Unit::Day).unwrap();
    let dims_idx = group_index("dims").unwrap();
    assert!(resumed.groups[dims_idx]
        .values()
        .flat_map(|g| g.values.untimed().values())
        .flatten()
        .any(|cell| matches!(cell, Cell::PackedHist(_))));

    resumed.fold(h1.clone(), 1).unwrap();
    resumed.prune();
    assert!(resumed.groups[dims_idx]
        .values()
        .flat_map(|g| g.values.untimed().values())
        .flatten()
        .any(|cell| matches!(cell, Cell::PackedHist(_))));

    let day_start = base - base.rem_euclid(DAY_S);
    assert_eq!(
        resumed.write(day_start, Some(Unit::Day), "day").unwrap(),
        merge(&[&h0, &h1], day_start, Unit::Day).unwrap()
    );
}

#[test]
fn url_metrics_reads_packed_and_unpacked_histograms_identically() {
    let mut ttfb = Hist::default();
    ttfb.add(7_500_000);
    let mut elapsed = Hist::default();
    elapsed.add(10_111_570);
    let ttfb_bytes = ttfb.to_bytes().unwrap().into_boxed_slice();
    let elapsed_bytes = elapsed.to_bytes().unwrap().into_boxed_slice();

    let unpacked = vec![
        Cell::I(12),
        Cell::I(12),
        Cell::F(240_000.0),
        Cell::I(12),
        Cell::H(Box::new(ttfb)),
        Cell::H(Box::new(elapsed)),
    ];
    let packed = vec![
        Cell::I(12),
        Cell::I(12),
        Cell::F(240_000.0),
        Cell::I(12),
        Cell::PackedHist(ttfb_bytes),
        Cell::PackedHist(elapsed_bytes),
    ];
    assert_eq!(
        GroupAcc::url_metrics(&packed),
        GroupAcc::url_metrics(&unpacked)
    );
    assert_eq!(
        GroupAcc::url_metrics(&packed),
        (12.0, 10_111_570, 20_000, 7_500_000)
    );
}

#[test]
fn chunked_sink_caps_chunk_len_and_capacity_at_limit() {
    use std::io::Write;
    let limit = 4096;
    let mut sink = ChunkedSink::new(limit).unwrap();
    let payload = vec![0x5a_u8; limit * 3 + 123];
    sink.write_all(&payload).unwrap();
    let objects = sink.finish(payload.len()).unwrap();
    assert_eq!(objects.len(), 4);
    for (idx, chunk) in objects.iter().enumerate() {
        assert!(chunk.len() <= limit, "chunk {idx} len {}", chunk.len());
        assert!(
            chunk.capacity() <= limit,
            "chunk {idx} capacity {}",
            chunk.capacity()
        );
    }
    assert_eq!(objects[0].len(), limit);
    assert_eq!(objects[1].len(), limit);
    assert_eq!(objects[2].len(), limit);
    assert_eq!(objects[3].len(), 123 + PACKED_HEAD);

    let lazy_limit = 100_000;
    let mut lazy = ChunkedSink::new(lazy_limit).unwrap();
    lazy.write_all(&[0x33_u8; 1024]).unwrap();
    let small = lazy.finish(1024).unwrap();
    assert_eq!(small.len(), 1);
    assert!(
        small[0].capacity() <= 64 * 1024,
        "cap {}",
        small[0].capacity()
    );
    assert!(small[0].capacity() < lazy_limit);

    let mut grow = ChunkedSink::new(lazy_limit).unwrap();
    let large_payload = vec![0x77_u8; lazy_limit + 70_000];
    grow.write_all(&large_payload).unwrap();
    let grown = grow.finish(large_payload.len()).unwrap();
    assert_eq!(grown.len(), 2);
    for (idx, chunk) in grown.iter().enumerate() {
        assert!(chunk.len() <= lazy_limit, "chunk {idx} len {}", chunk.len());
        assert!(
            chunk.capacity() <= lazy_limit,
            "chunk {idx} capacity {}",
            chunk.capacity()
        );
    }
}

#[test]
fn sub_bundle_key_roundtrips_and_parse_name_rejects_it() {
    use super::keys::{parse_sub_name, sub_bundle_key};
    let key = sub_bundle_key(
        "processed/summary/request/year=2026/month=12/day=21/hour=06/",
        1,
        32,
        16,
        12_345,
        0x0123_4567_89ab_cdef,
    );
    let parsed = parse_sub_name(&key).expect("parse_sub_name should match");
    assert_eq!(parsed.level, 1);
    assert_eq!(parsed.start, 32);
    assert_eq!(parsed.count, 16);
    assert_eq!(parsed.rows, 12_345);
    assert_eq!(parsed.fp, 0x0123_4567_89ab_cdef);
    assert!(parse_name(&key).is_none());
}

/// A fake store with a call budget, where each read can cost vCPU.
#[derive(Default)]
struct TreeRt {
    objects: RefCell<BTreeMap<String, Vec<u8>>>,
    fetched: RefCell<Vec<String>>,
    remaining: std::cell::Cell<u32>,
    vcpu: std::cell::Cell<u64>,
    read_ms: std::cell::Cell<u64>,
    /// Calls the execution keeps for after the pass.
    reserve: std::cell::Cell<u32>,
}

impl TreeRt {
    fn spend(&self) -> Result<(), String> {
        let left = self.remaining.get().checked_sub(1);
        self.remaining.set(left.ok_or("backend_budget_exhausted")?);
        Ok(())
    }

    fn reply(status: u16, body: Vec<u8>) -> FosResponse {
        FosResponse {
            status,
            body,
            cdn_cache: None,
            retry_after: None,
        }
    }

    fn partials(&self) -> Vec<String> {
        let objects = self.objects.borrow();
        let partials = objects
            .keys()
            .filter(|k| file_name(k).starts_with("partial="));
        partials.cloned().collect()
    }
}

impl crate::setup::SetupStores for TreeRt {
    fn config_present(&self, _: &str) -> Result<bool, String> {
        Ok(false)
    }
    fn secret_present(&self, _: &str) -> Result<bool, String> {
        Ok(false)
    }
    fn state_linked(&self) -> Result<bool, String> {
        Ok(true)
    }
}

impl crate::shell::Runtime for TreeRt {
    fn config(&self, _: &str) -> Result<Option<String>, String> {
        Ok(None)
    }
    fn secret(&self, _: &str) -> Result<Option<String>, String> {
        Ok(None)
    }
    fn random(&self) -> Result<[u8; 32], String> {
        Ok([1; 32])
    }
    fn now(&self) -> u64 {
        1_800_004_000
    }
    fn checks(&self, _: bool) -> Result<serde_json::Value, String> {
        Ok(serde_json::Value::Null)
    }
    fn versions(&self) -> Result<serde_json::Value, String> {
        Ok(serde_json::Value::Null)
    }
    fn compute_service_id(&self) -> Option<String> {
        None
    }
    fn compute_service_version(&self) -> Option<String> {
        None
    }
    fn vcpu_ms(&self) -> u64 {
        self.vcpu.get()
    }
    fn heap_mib(&self) -> Option<u32> {
        Some(48)
    }
    fn admin_remaining_calls(&self) -> u32 {
        self.remaining.get()
    }
    fn admin_fos(&self, request: crate::admin::FosRequest<'_>) -> Result<FosResponse, String> {
        self.spend()?;
        let key = request.key.trim_start_matches('/').to_owned();
        let mut objects = self.objects.borrow_mut();
        if request.method == "PUT" {
            objects.insert(key, request.body.to_vec());
            return Ok(Self::reply(200, Vec::new()));
        }
        assert!(request.method == "POST" && request.query.contains("delete"));
        let body = String::from_utf8_lossy(&request.body).into_owned();
        let mut out = String::from("<DeleteResult>");
        for (key, _) in body
            .split("<Key>")
            .skip(1)
            .filter_map(|k| k.split_once("</Key>"))
        {
            objects.remove(key);
            out.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
        }
        out.push_str("</DeleteResult>");
        Ok(Self::reply(200, out.into_bytes()))
    }
    fn admin_fos_etag(
        &self,
        request: crate::admin::FosRequest<'_>,
    ) -> Result<(FosResponse, Option<String>), String> {
        use md5::{Digest, Md5};
        let etag = format!("\"{}\"", hex::encode(Md5::digest(&request.body)));
        let response = self.admin_fos(request)?;
        Ok((response, Some(etag)))
    }
    fn admin_cdn_get(
        &self,
        _: &str,
        key: &str,
        _: &str,
        _: usize,
        _: std::time::Duration,
    ) -> Result<FosResponse, String> {
        self.spend()?;
        self.vcpu.set(self.vcpu.get() + self.read_ms.get());
        let key = key.trim_start_matches('/').to_owned();
        self.fetched.borrow_mut().push(key.clone());
        Ok(match self.objects.borrow().get(&key) {
            Some(body) => Self::reply(200, body.clone()),
            None => Self::reply(404, Vec::new()),
        })
    }
}

const BUDGET_CALLS: u32 = 32;
const TREE_FOLDER: &str = "processed/summary/request/hour=1800000000/";

/// One closed hour of `windows`, bundled one execution at a time.
struct TreeHour {
    rt: TreeRt,
    start: i64,
    open: bool,
    sources: Vec<String>,
    final_key: String,
}

impl TreeHour {
    const START: i64 = 1_800_000_000;

    fn new(windows: impl IntoIterator<Item = Vec<u8>>) -> Self {
        let rt = TreeRt::default();
        let mut sources = Vec::new();
        for (i, window) in windows.into_iter().enumerate() {
            let (a, b) = (Self::START, Self::START + 60);
            let key = format!("{TREE_FOLDER}summary={a}-{b}-{i:04}-n1.parquet");
            rt.objects.borrow_mut().insert(key.clone(), window);
            sources.push(key);
        }
        let final_key = hour_bundle_key("processed/summary_bundles/", Self::START, &sources);
        Self {
            rt,
            start: Self::START,
            open: false,
            sources,
            final_key,
        }
    }

    /// The linear partial over the first `count` windows that a build before the tree fold left.
    fn linear_partial(&self, count: usize) -> String {
        let names = names(&self.sources[..count]);
        let fp = partial_fp(&Acc::layout(), names);
        format!("{TREE_FOLDER}partial=c{count}-n{count}-h{fp:016x}.parquet")
    }

    /// One execution with `calls` left, resuming from the partials in the store.
    fn pass(&self, calls: u32, sizes: &BTreeMap<String, u64>) -> (Step, BundleReport) {
        let mut failed = BTreeMap::new();
        self.pass_with_failures(calls, sizes, &mut failed).unwrap()
    }

    fn pass_with_failures(
        &self,
        calls: u32,
        sizes: &BTreeMap<String, u64>,
        failed_partials: &mut BTreeMap<String, u8>,
    ) -> Result<(Step, BundleReport), String> {
        let service = serde_json::from_value(serde_json::json!({
            "service_id": "svc", "name": "n", "status": "active", "created_at": 0,
            "updated_at": 0, "config_version": 1, "logging_enabled": true,
            "logging_endpoint_name": "e", "log_period": 120, "sample_rate": 1,
            "edge_only": false, "custom_condition": "",
            "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
            "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
            "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
            "owner": "o", "bucket_adopted": false, "bucket_checked": false,
            "last_activated_version": null, "last_reconcile": null, "pending_job_id": null
        }))
        .unwrap();
        self.rt.remaining.set(calls);
        self.rt.vcpu.set(0);
        self.rt.fetched.borrow_mut().clear();
        let store = Store {
            runtime: &self.rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "cdn",
            reserve: self.rt.reserve.get(),
            windows: "processed/summary/request/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_004_000,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: crate::ingest::catalog::Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let job = Job {
            sources: self.sources.clone(),
            partials: self.rt.partials(),
            final_key: (!self.open).then_some(self.final_key.as_str()),
            folder: TREE_FOLDER.into(),
            start: self.start,
            unit: Unit::Hour,
            coverage: None,
        };
        let mut state = State::default();
        let open = self.open.then_some(Open {
            state: &mut state,
            covered: 0,
            settled: self.start + 3_600,
            cached_partials: false,
        });
        let step = ctx.build_with_sizes_and_failures::<Acc>(
            job,
            open,
            sizes,
            &BTreeMap::new(),
            failed_partials,
            None,
            false,
            None,
        )?;
        Ok((step, ctx.report))
    }

    fn fold_level_0(&self) {
        while self.rt.partials().len() < self.sources.len() / SUB_CHUNK {
            self.pass(SUB_CHUNK as u32 + 4, &BTreeMap::new());
        }
    }

    /// Runs executions until the bundle is written, and returns it and how many that took.
    fn bundle(&self, calls: u32) -> (Vec<u8>, usize) {
        for passes in 1..=2 * self.sources.len() + 8 {
            if let (Step::Done, _) = self.pass(calls, &BTreeMap::new()) {
                assert_eq!(self.rt.partials(), Vec::<String>::new(), "left partials");
                return (self.rt.objects.borrow()[&self.final_key].clone(), passes);
            }
        }
        panic!("the tree fold never finished: {:?}", self.rt.partials());
    }

    fn one_fold(&self) -> Vec<u8> {
        let objects = self.rt.objects.borrow();
        let windows: Vec<&[u8]> = self.sources.iter().map(|k| &objects[k][..]).collect();
        merge(&windows, Self::START, Unit::Hour).unwrap()
    }
}

#[test]
fn a_tree_folded_hour_is_the_bundle_one_fold_writes() {
    // Every field and slice stays under its candidate limit, but `digest` has twice the values a
    // bundle writes, spread so that no window or node holds a value's whole count.
    let wide_window = |w: i64| {
        let mut plain = Vec::new();
        for i in 0..60_i64 {
            let n = (w * 37 + i * i) % 1_000;
            let row = serde_json::json!({
                "timestamp": time::OffsetDateTime::from_unix_timestamp(1_800_000_000 + w * 20 + i % 20)
                    .unwrap()
                    .format(&time::format_description::well_known::Rfc3339)
                    .unwrap(),
                "status": 200,
                "digest": format!("d{n}"),
                "elapsed": 1_000 * (1 + i),
                "url": format!("/{}", i % 7),
                "ip": format!("10.0.0.{}", (w + i) % 200),
                "city": format!("c{}", i % 50),
                "rid": format!("r{w}-{i}"),
            });
            plain.extend_from_slice(row.to_string().as_bytes());
            plain.push(b'\n');
        }
        let zst = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
        let rows = convert::convert_object(&zst, 3600, 1_800_000_000).unwrap();
        let batch = rows.windows.into_values().next().unwrap();
        summary::write_summary(&[&batch], 1_800_000_000).unwrap()
    };
    let hour = TreeHour::new((0..SUB_BUNDLE_MIN as i64 + 12).map(wide_window));
    let mut exact = Acc::new(Unit::Hour);
    exact.fold(hour.one_fold(), 1).unwrap();
    assert!(exact.fields["digest"].truncated && exact.fields["digest"].values.len() == HOUR_TOP_K);

    // Enough calls for one full node, then for several.
    let (step, _) = hour.pass(SUB_CHUNK as u32 + 4, &BTreeMap::new());
    assert!(matches!(step, Step::Pending));
    let first = hour.rt.partials();
    assert!(
        first.len() == 1 && first[0].contains("partial=sub-L0-s0-c16-"),
        "{first:?}"
    );
    let (step, _) = hour.pass(32, &BTreeMap::new());
    assert!(matches!(step, Step::Pending));
    let fetched = hour.rt.fetched.borrow().clone();
    assert!(hour.sources[..SUB_CHUNK]
        .iter()
        .all(|s| !fetched.contains(s)));
    assert_eq!(hour.bundle(32).0, hour.one_fold());
}

#[test]
fn tree_nodes_pair_shield_legs_across_their_seams() {
    // Each minute's six windows hold three edges, then their shields: a node of 16 windows
    // starts and ends between the two. One minute's shields come a window late.
    let ids: Vec<String> = (0..144).map(|i| format!("id{i}")).collect();
    let windows = (0..144_usize).map(|i| {
        let minute = (i / 6) as i64;
        let edge = i % 6 < 3;
        let id = if edge { &ids[i] } else { &ids[i - 3] };
        let late = if minute == 7 && !edge { 60 } else { 0 };
        let us = if edge { 90_000 } else { 50_000 + i as i64 };
        let pop = if edge { "CHI" } else { "IAD" };
        shield_window(minute * 60 + late, &[(edge, pop, id, us)], false)
    });
    let hour = TreeHour::new(windows);
    let (bundle, _) = hour.bundle(32);
    assert_eq!(bundle, hour.one_fold());
    let mut decoded = Acc::new(Unit::Day);
    decoded.fold(bundle, 1).unwrap();
    let routes = &decoded.groups[group_index("shield_routes").unwrap()];
    assert_eq!(routes["route"].total, 72.0);
    assert!(routes.contains_key(SHIELD_ROUTE_PROOF));
}

/// Runs of pushes joined by [`ShieldJoin::append`] settle exactly what one run would, including
/// when they must give up: a shield with no edge, and an edge seen twice.
#[test]
fn appended_shield_joins_settle_what_one_run_would() {
    let mut seed = 7_u64;
    let mut next = move |n: u64| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (seed >> 33) % n
    };
    let leg = |id: u64, edge: bool| {
        let mut leg = [0; summary::SHIELD_LEG_BYTES];
        leg[..16].copy_from_slice(&Sha256::digest(id.to_le_bytes())[..16]);
        leg[16..19].copy_from_slice(if edge { b"CHI" } else { b"IAD" });
        leg[19] = u8::from(edge);
        leg[20..].copy_from_slice(&(if edge { 900 + id as u32 } else { 100 }).to_le_bytes());
        leg
    };
    let (mut kept, mut lost) = (0, 0);
    for case in 0..400_u64 {
        let mut ts = 0;
        let buckets: Vec<i64> = (0..24)
            .map(|_| {
                ts += [0, 0, 20_000, 60_000, 150_000][next(5) as usize];
                ts
            })
            .collect();
        let mut legs = vec![Vec::new(); buckets.len()];
        for id in 0..40 {
            let at = next(24) as usize;
            legs[at].extend_from_slice(&leg(id, true));
            for _ in 0..next(3) {
                let near: Vec<usize> = (0..24)
                    .filter(|&w| (buckets[w] - buckets[at]).abs() <= 60_000)
                    .collect();
                legs[near[next(near.len() as u64) as usize]].extend_from_slice(&leg(id, false));
            }
        }
        // Some cases lose the proof: an orphan shield, or a paired edge logged again.
        match case % 4 {
            0 => legs[next(24) as usize].extend_from_slice(&leg(1_000, false)),
            1 => legs[next(24) as usize].extend_from_slice(&leg(next(40), true)),
            _ => {}
        }
        let run = |range: std::ops::Range<usize>, first: bool| {
            let mut acc = if first {
                Acc::fresh(Unit::Hour)
            } else {
                Acc::fresh_after(Unit::Hour)
            };
            let mut join = acc.shield_join.take();
            let mut routes = GroupAcc::default();
            for w in range.filter(|&w| !legs[w].is_empty()) {
                join = join.and_then(|mut join| {
                    join.push(buckets[w], &legs[w], &mut routes).map(|()| join)
                });
            }
            (join, routes)
        };
        let settled = |(join, mut routes): (Option<ShieldJoin>, GroupAcc)| {
            let mut join = join?;
            join.finish(&mut routes)?;
            let mut early: Vec<u64> = join.early.ids;
            early.sort_unstable();
            let counts: BTreeMap<String, f64> = routes
                .values
                .untimed()
                .iter()
                .map(|(route, cells)| (route.clone(), GroupAcc::requests_cells(cells)))
                .collect();
            Some((routes.total, counts, early))
        };
        let one = settled(run(0..24, true));
        *(if one.is_some() { &mut kept } else { &mut lost }) += 1;
        // Uneven runs, appended left to right and as a tree of pairs.
        let mut cuts: Vec<usize> = (0..next(6)).map(|_| 1 + next(23) as usize).collect();
        cuts.extend([0, 24]);
        cuts.sort_unstable();
        cuts.dedup();
        let runs = || {
            cuts.windows(2)
                .map(|c| run(c[0]..c[1], c[0] == 0))
                .collect::<Vec<_>>()
        };
        type Run = (Option<ShieldJoin>, GroupAcc);
        let append = |(join, mut routes): Run, (next, added): Run| {
            let route_map = routes.values.untimed_mut();
            let GroupRows::Untimed(added_map) = added.values else {
                panic!("shield routes are untimed");
            };
            for (route, cells) in added_map {
                let count = GroupAcc::requests_cells(&cells);
                let held = route_map
                    .entry(route)
                    .or_insert_with(|| vec![Cell::F(0.0), Cell::Null, Cell::F(0.0)]);
                let Cell::F(cur) = held[0] else {
                    panic!("shield route requests must be Float64");
                };
                held[0] = Cell::F(cur + count);
            }
            routes.total += added.total;
            let join = join
                .zip(next)
                .and_then(|(mut join, next)| join.append(next, &mut routes).map(|()| join));
            (join, routes)
        };
        let left_to_right = runs().into_iter().reduce(append).unwrap();
        assert_eq!(
            settled(left_to_right),
            one,
            "case {case} cuts {cuts:?} buckets {buckets:?}"
        );
        let mut level = runs();
        while level.len() > 1 {
            let mut pairs = level.into_iter();
            level = std::iter::from_fn(|| {
                let left = pairs.next()?;
                Some(match pairs.next() {
                    Some(right) => append(left, right),
                    None => left,
                })
            })
            .collect();
        }
        assert_eq!(
            settled(level.pop().unwrap()),
            one,
            "case {case} cuts {cuts:?} tree"
        );
    }
    assert!(kept > 100 && lost > 100, "kept {kept} lost {lost}");
}

#[test]
fn a_tree_fold_advances_when_one_read_spends_the_execution() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 8 * SUB_CHUNK));
    hour.rt.read_ms.set(NODE_VCPU_STOP_MS);
    // One window per node, then halving: a merge that could stop after one node would copy it up
    // a level forever.
    let (bundle, passes) = hour.bundle(32);
    assert_eq!(bundle, hour.one_fold());
    assert!(passes < 2 * (8 * SUB_CHUNK) + 8, "{passes}");
    // The last merge had no vCPU left for the Parquet write, so it saved one node and the final
    // execution read only that.
    let last = hour.rt.fetched.borrow().clone();
    assert!(last.len() == 1 && last[0].contains("-s0-c128-"), "{last:?}");
}

#[test]
fn the_last_merge_writes_the_bundle_while_it_has_vcpu_to_spare() {
    let last_reads = |read_ms: u64| {
        let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 8 * SUB_CHUNK));
        hour.fold_level_0();
        hour.rt.read_ms.set(read_ms);
        let (bundle, _) = hour.bundle(BUDGET_CALLS);
        assert_eq!(bundle, hour.one_fold());
        let reads = hour.rt.fetched.borrow().len();
        reads
    };
    // Eight level-0 nodes: read and finished together, or merged first and written from one node.
    assert_eq!(last_reads(TREE_FINISH_VCPU_STOP_MS / 8 - 20), 8);
    assert_eq!(last_reads(TREE_FINISH_VCPU_STOP_MS / 2), 1);
}

#[test]
fn a_stage_pass_folds_less_than_a_worker_to_leave_vcpu_for_its_own_work() {
    let first_node = |reserve: u32| {
        let hour = TreeHour::new(std::iter::repeat_n(window(0, false), SUB_BUNDLE_MIN));
        hour.rt.read_ms.set(100);
        hour.rt.reserve.set(reserve);
        hour.pass(BUDGET_CALLS, &BTreeMap::new());
        let node = hour.rt.partials().remove(0);
        parse_sub_name(&node).unwrap().count as u64
    };
    // As many 100 ms folds as end before the stop.
    let fit = |kept: u64| (NODE_VCPU_STOP_MS - kept - 1) / 100;
    assert_eq!(first_node(WORKER_CALL_RESERVE), fit(0));
    assert_eq!(first_node(STAGE_CALL_RESERVE), fit(STAGE_VCPU_RESERVE_MS));
}

#[test]
fn a_tree_fold_rebuilds_a_node_it_cannot_read() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 8 * SUB_CHUNK));
    hour.fold_level_0();
    let broken = hour.rt.partials()[3].clone();
    hour.rt
        .objects
        .borrow_mut()
        .get_mut(&broken)
        .unwrap()
        .truncate(40);
    let (step, report) = hour.pass(32, &BTreeMap::new());
    assert!(matches!(step, Step::Pending) && report.more_pending);
    assert_eq!((report.discarded, report.deleted), (1, 1));
    assert!(!hour.rt.partials().contains(&broken));
    assert_eq!(hour.bundle(32).0, hour.one_fold());
}

#[test]
fn tree_fold_breaks_repeated_unreadable_node_loop_instead_of_rebuilding() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 8 * SUB_CHUNK));
    hour.fold_level_0();
    let broken = hour.rt.partials()[3].clone();
    let mut failed_partials = BTreeMap::new();

    hour.rt
        .objects
        .borrow_mut()
        .get_mut(&broken)
        .unwrap()
        .truncate(40);
    let (step, report) = hour
        .pass_with_failures(32, &BTreeMap::new(), &mut failed_partials)
        .unwrap();
    assert!(matches!(step, Step::Pending) && report.more_pending);
    assert_eq!((report.discarded, report.deleted), (1, 1));
    assert_eq!(failed_partials.get(&broken).copied(), Some(1));
    assert!(report
        .errors
        .iter()
        .any(|e| e.starts_with("partial_unreadable:") && e.contains(file_name(&broken))));

    // Rebuild once, then corrupt the same node key again to simulate a deterministic failure.
    hour.fold_level_0();
    assert!(hour.rt.partials().contains(&broken));
    hour.rt
        .objects
        .borrow_mut()
        .get_mut(&broken)
        .unwrap()
        .truncate(40);
    let err = hour
        .pass_with_failures(32, &BTreeMap::new(), &mut failed_partials)
        .err()
        .expect("second consecutive unreadable failure must stop looping");
    assert!(
        err.starts_with("partial_unreadable_loop:") && err.contains(file_name(&broken)),
        "{err}"
    );
    assert_eq!(failed_partials.get(&broken).copied(), Some(2));
    assert!(hour.rt.partials().contains(&broken));
}

#[test]
fn tree_fold_clears_failed_partials_after_hour_completes() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 8 * SUB_CHUNK));
    hour.fold_level_0();
    let broken = hour.rt.partials()[3].clone();
    let mut failed_partials = BTreeMap::new();
    hour.rt
        .objects
        .borrow_mut()
        .get_mut(&broken)
        .unwrap()
        .truncate(40);
    let (step, _) = hour
        .pass_with_failures(32, &BTreeMap::new(), &mut failed_partials)
        .unwrap();
    assert!(matches!(step, Step::Pending));
    assert_eq!(failed_partials.get(&broken).copied(), Some(1));

    for _ in 0..2 * hour.sources.len() + 8 {
        let (step, _) = hour
            .pass_with_failures(32, &BTreeMap::new(), &mut failed_partials)
            .unwrap();
        if matches!(step, Step::Done) {
            assert!(failed_partials.is_empty(), "{failed_partials:?}");
            return;
        }
    }
    panic!("tree fold never completed");
}

#[test]
fn closed_hour_switches_from_a_lagging_linear_partial_to_tree_fold_and_deletes_it() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), SUB_BUNDLE_MIN + 16));
    let linear = hour.linear_partial(16);
    let mut acc = Acc::fresh(Unit::Hour);
    for _ in 0..16 {
        acc.fold(window(0, false), 1).unwrap();
    }
    let mut objects = acc.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();
    let body = objects.pop().unwrap();
    hour.rt.objects.borrow_mut().insert(linear.clone(), body);
    hour.pass(32, &BTreeMap::new());
    assert!(
        !hour.rt.fetched.borrow().contains(&linear),
        "decoded {linear}"
    );
    assert!(hour
        .rt
        .partials()
        .iter()
        .any(|k| k.contains("partial=sub-L0-")));
    assert_eq!(hour.bundle(32).0, hour.one_fold());
}

#[test]
fn closed_hour_tree_fold_reuses_valid_linear_partial_and_skips_failed_or_oversized() {
    let make_hour = || {
        let hour = TreeHour::new(std::iter::repeat_n(window(0, false), SUB_BUNDLE_MIN + 16));
        let linear = hour.linear_partial(16);
        let mut acc = Acc::fresh(Unit::Hour);
        for _ in 0..16 {
            acc.fold(window(0, false), 1).unwrap();
        }
        let mut objects = acc.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();
        let body = objects.pop().unwrap();
        let size = body.len() as u64;
        assert!(size < PARTIAL_PART_LIMIT as u64);
        hour.rt.objects.borrow_mut().insert(linear.clone(), body);
        (hour, linear, size)
    };

    // Valid single-object linear partial < PARTIAL_PART_LIMIT is seeded at (0, 0) and reused.
    let (hour, linear, size) = make_hour();
    let sizes = BTreeMap::from([(linear.clone(), size)]);
    let (step1, _) = hour.pass(32, &sizes);
    assert!(matches!(step1, Step::Pending));
    assert!(!hour.rt.fetched.borrow().contains(&linear));
    let after_1 = hour.rt.partials();
    assert!(after_1.iter().any(|k| k.contains("partial=sub-L0-s16-")));
    assert!(!after_1.iter().any(|k| k.contains("partial=sub-L0-s0-")));
    let mut fetched_all = Vec::new();
    fetched_all.extend(hour.rt.fetched.borrow().iter().cloned());
    let mut done = false;
    for _ in 0..2 * hour.sources.len() + 8 {
        let (step, _) = hour.pass(32, &sizes);
        fetched_all.extend(hour.rt.fetched.borrow().iter().cloned());
        if matches!(step, Step::Done) {
            done = true;
            break;
        }
    }
    assert!(done, "tree fold never completed");
    assert!(hour.sources[..16].iter().all(|w| !fetched_all.contains(w)));
    assert!(hour.rt.partials().is_empty());
    assert_eq!(hour.rt.objects.borrow()[&hour.final_key], hour.one_fold());

    // Oversized (>= PARTIAL_PART_LIMIT) linear partial is not seeded into build_tree.
    let (hour_big, linear_big, _) = make_hour();
    let big_sizes = BTreeMap::from([(linear_big, PARTIAL_PART_LIMIT as u64)]);
    hour_big.pass(32, &big_sizes);
    assert!(hour_big
        .rt
        .partials()
        .iter()
        .any(|k| k.contains("partial=sub-L0-s0-")));

    // Linear partial already recorded in failed_partials (>= 1) is not seeded into build_tree.
    let (hour_fail, linear_fail, fail_size) = make_hour();
    let fail_sizes = BTreeMap::from([(linear_fail.clone(), fail_size)]);
    let mut failed_partials = BTreeMap::from([(linear_fail, 1)]);
    hour_fail
        .pass_with_failures(32, &fail_sizes, &mut failed_partials)
        .unwrap();
    assert!(hour_fail
        .rt
        .partials()
        .iter()
        .any(|k| k.contains("partial=sub-L0-s0-")));
}

#[test]
fn closed_hour_switches_from_oversized_late_linear_partial_to_tree_fold() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 8 * SUB_CHUNK + 16));
    let head = hour.linear_partial(100);
    let half = TREE_FOLD_SWITCH_PARTIAL_BYTES / 2;
    let sizes = BTreeMap::from([(head.clone(), half), (part_key(&head, 1), half)]);
    for key in sizes.keys() {
        hour.rt.objects.borrow_mut().insert(key.clone(), vec![0]);
    }
    let (step, _) = hour.pass(32, &sizes);
    assert!(matches!(step, Step::Pending));
    assert!(!hour.rt.fetched.borrow().contains(&head));
    assert!(hour
        .rt
        .partials()
        .iter()
        .any(|k| k.contains("partial=sub-L0-")));
}

#[test]
fn closed_hour_switches_from_multipart_linear_partial_even_with_few_remaining_windows() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 24));
    let head = hour.linear_partial(20);
    let part = part_key(&head, 1);
    hour.rt.objects.borrow_mut().insert(head.clone(), vec![0]);
    hour.rt.objects.borrow_mut().insert(part, vec![0]);
    let (step, _) = hour.pass(32, &BTreeMap::new());
    assert!(matches!(step, Step::Pending));
    assert!(!hour.rt.fetched.borrow().contains(&head));
    assert!(hour
        .rt
        .partials()
        .iter()
        .any(|k| k.contains("partial=sub-L0-")));
}

#[test]
fn open_hour_stops_growing_multipart_linear_partial() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 24));
    let head = hour.linear_partial(12);
    let part = part_key(&head, 1);
    hour.rt.objects.borrow_mut().insert(head.clone(), vec![0]);
    hour.rt.objects.borrow_mut().insert(part.clone(), vec![0]);
    let service = serde_json::from_value(serde_json::json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0,
        "updated_at": 0, "config_version": 1, "logging_enabled": true,
        "logging_endpoint_name": "e", "log_period": 120, "sample_rate": 1,
        "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
        "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
        "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
        "owner": "o", "bucket_adopted": false, "bucket_checked": false,
        "last_activated_version": null, "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();
    hour.rt.remaining.set(32);
    hour.rt.vcpu.set(0);
    hour.rt.fetched.borrow_mut().clear();
    let store = Store {
        runtime: &hour.rt,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: std::time::Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx = Ctx {
        store: &store,
        cdn_key: "cdn",
        reserve: hour.rt.reserve.get(),
        windows: "processed/summary/request/".into(),
        bundles: "processed/summary_bundles/".into(),
        marker: "summary=",
        now: 1_800_004_000,
        present: HashMap::new(),
        prefetched_lists: HashMap::new(),
        report: BundleReport::default(),
        catalog: crate::ingest::catalog::Head::default(),
        catalog_day_cache: HashMap::new(),
        publication: None,
        referenced: None,
        vcpu_seen: 0,
        entry_vcpu_ms: 0,
    };
    let mut state = State::default();
    let step = ctx
        .build_with_sizes::<Acc>(
            Job {
                sources: hour.sources.clone(),
                partials: vec![head.clone(), part],
                final_key: None,
                folder: TREE_FOLDER.into(),
                start: TreeHour::START,
                unit: Unit::Hour,
                coverage: None,
            },
            Some(Open {
                state: &mut state,
                covered: 0,
                settled: TreeHour::START + 24 * 60,
                cached_partials: true,
            }),
            &BTreeMap::new(),
        )
        .unwrap();
    assert!(matches!(step, Step::Done));
    assert!(!hour.rt.fetched.borrow().contains(&head));
}

#[test]
fn bundle_datasets_skips_bump_led_when_active_finishes_but_rotates_on_unvisited() {
    use crate::{
        admin::{FosRequest, FosResponse, Record, Service},
        ingest::WATERMARK_KEY,
        setup::SetupStores,
        shell::Runtime,
    };
    use serde_json::{json, Value};
    use std::{
        cell::{Cell, RefCell},
        time::Instant,
    };

    const NOW: i64 = 1_800_003_600;

    struct MockRt {
        kv: RefCell<BTreeMap<String, (String, Value)>>,
        objects: RefCell<BTreeMap<String, Vec<u8>>>,
        cas_keys: RefCell<Vec<String>>,
        remaining: Cell<u32>,
        usage: crate::telemetry::usage::UsageAgg,
    }
    impl SetupStores for MockRt {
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
    impl Runtime for MockRt {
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
            NOW as u64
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
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            Ok(self.kv.borrow().get(key).map(|(generation, value)| Record {
                generation: generation.clone(),
                value: value.clone(),
            }))
        }
        fn admin_cas(
            &self,
            key: &str,
            expected: Option<&str>,
            value: &Value,
        ) -> Result<bool, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            let mut kv = self.kv.borrow_mut();
            let current = kv.get(key).map(|(g, _)| g.as_str());
            if current != expected {
                return Ok(false);
            }
            let next_gen = current.and_then(|g| g.parse::<u64>().ok()).unwrap_or(0) + 1;
            kv.insert(key.to_owned(), (next_gen.to_string(), value.clone()));
            self.cas_keys.borrow_mut().push(key.to_owned());
            Ok(true)
        }
        fn admin_fos(&self, request: FosRequest<'_>) -> Result<FosResponse, String> {
            let rem = self.remaining.get();
            if rem == 0 {
                return Err("backend_budget_exhausted".into());
            }
            self.remaining.set(rem - 1);
            if request.method == "POST" && request.query.contains("delete") {
                let body = String::from_utf8_lossy(&request.body);
                let mut out = String::from("<DeleteResult>");
                let mut objs = self.objects.borrow_mut();
                for part in body.split("<Key>").skip(1) {
                    if let Some((k, _)) = part.split_once("</Key>") {
                        objs.remove(k);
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
            Err(format!("unexpected {} {}", request.method, request.key))
        }
        fn admin_remaining_calls(&self) -> u32 {
            self.remaining.get()
        }
        fn usage_agg(&self) -> Option<&crate::telemetry::usage::UsageAgg> {
            Some(&self.usage)
        }
        fn heap_mib(&self) -> Option<u32> {
            Some(48)
        }
    }

    let mut svc: Service = serde_json::from_value(json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0, "updated_at": 0,
        "config_version": 1, "logging_enabled": true, "logging_endpoint_name": "e",
        "log_period": 120, "sample_rate": 1, "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "", "fos_region": "us-east-1",
        "fos_endpoint": "x", "log_fields": [], "field_limits": {}, "fastly_token_ref": "t",
        "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk", "owner": "o",
        "bucket_adopted": false, "bucket_checked": false, "last_activated_version": null,
        "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();
    svc.cmcd.enabled = true;
    svc.rum.enabled = false;

    let retired_key = format!("{}hour={NOW}/old.parquet", bundle_prefix("", TABLE));
    let seed = |remaining: u32| {
        let mut kv = BTreeMap::new();
        kv.insert(WATERMARK_KEY.to_owned(), ("1".into(), json!({ "key": "" })));
        kv.insert(
            CMCD_STATE_KEY.to_owned(),
            (
                "1".into(),
                serde_json::to_value(State {
                    led: 0,
                    next_hour: Some(NOW),
                    revisited_at: NOW,
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        kv.insert(
            STATE_KEY.to_owned(),
            (
                "1".into(),
                serde_json::to_value(State {
                    led: 100,
                    next_hour: Some(NOW),
                    revisited_at: NOW,
                    retire: BTreeMap::from([(retired_key.clone(), NOW - 1)]),
                    retire_sizes: BTreeMap::from([(retired_key.clone(), 4242)]),
                    ..State::default()
                })
                .unwrap(),
            ),
        );
        let mut objects = BTreeMap::new();
        objects.insert(retired_key.clone(), vec![1]);
        MockRt {
            kv: RefCell::new(kv),
            objects: RefCell::new(objects),
            cas_keys: RefCell::new(Vec::new()),
            remaining: Cell::new(remaining),
            usage: crate::telemetry::usage::UsageAgg::default(),
        }
    };
    fn make_store<'a, R: Runtime>(runtime: &'a R, service: &'a Service) -> Store<'a, R> {
        Store {
            runtime,
            service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: Instant::now(),
            vcpu_start: 0,
        }
    }

    // (a) Idle leader (cmcd) followed by active request dataset finishing in the same execution
    // must not spend a bump_led CAS on cmcd.
    let rt = seed(32);
    let reports = bundle_datasets(&make_store(&rt, &svc), "ck", WORKER_CALL_RESERVE, 4).unwrap();
    assert!(reports.cmcd_first);
    assert_eq!(reports.request.unwrap().unwrap().deleted, 1);
    assert_eq!(*rt.cas_keys.borrow(), vec![STATE_KEY.to_owned()]);
    assert_eq!(rt.kv.borrow()[CMCD_STATE_KEY].1["led"], json!(0));
    assert_eq!(rt.kv.borrow()[STATE_KEY].1["led"], json!(NOW));
    let rows = rt
        .usage
        .drain_rows(&crate::auth::settings::UsageLogging::default());
    let del = rows.iter().find(|r| r["op"] == "DELETE_OBJECTS").unwrap();
    assert_eq!(del["bytes_deleted"], 4242);
    assert_eq!(del["bytes_deleted_complete"], true);
    assert!(rt.kv.borrow()[STATE_KEY].1.get("retire_sizes").is_none());

    // (b) When calls run out after the idle leader with unvisited pending work on request, cmcd
    // still rotates behind request so request runs first on the next tick.
    let rt = seed(WORKER_CALL_RESERVE + 6);
    let tick1 = bundle_datasets(&make_store(&rt, &svc), "ck", WORKER_CALL_RESERVE, 4).unwrap();
    assert!(tick1.cmcd_first);
    assert!(tick1.request.is_none());
    let cmcd = tick1.cmcd.unwrap().unwrap();
    assert!(cmcd.more_pending);
    assert_eq!(cmcd.stopped, Some("call_budget"));
    assert_eq!(*rt.cas_keys.borrow(), vec![CMCD_STATE_KEY.to_owned()]);
    assert_eq!(rt.kv.borrow()[CMCD_STATE_KEY].1["led"], json!(NOW));

    rt.cas_keys.borrow_mut().clear();
    rt.remaining.set(32);
    let tick2 = bundle_datasets(&make_store(&rt, &svc), "ck", WORKER_CALL_RESERVE, 4).unwrap();
    assert!(!tick2.cmcd_first);
    assert_eq!(tick2.request.unwrap().unwrap().deleted, 1);
    assert_eq!(*rt.cas_keys.borrow(), vec![STATE_KEY.to_owned()]);
    assert!(!rt.objects.borrow().contains_key(&retired_key));
}

#[test]
fn open_hour_caps_linear_partial_that_exhausts_vcpu_on_decode() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 24));
    let linear = hour.linear_partial(12);
    let mut acc = Acc::fresh(Unit::Hour);
    for _ in 0..12 {
        acc.fold(window(0, false), 1).unwrap();
    }
    let mut objects = acc.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();
    let body = objects.pop().unwrap();
    hour.rt.objects.borrow_mut().insert(linear.clone(), body);
    let service = serde_json::from_value(serde_json::json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0,
        "updated_at": 0, "config_version": 1, "logging_enabled": true,
        "logging_endpoint_name": "e", "log_period": 120, "sample_rate": 1,
        "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
        "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
        "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
        "owner": "o", "bucket_adopted": false, "bucket_checked": false,
        "last_activated_version": null, "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();
    let mut state = State::default();
    let run_open = |state: &mut State, read_ms: u64| {
        hour.rt.remaining.set(32);
        hour.rt.vcpu.set(0);
        hour.rt.read_ms.set(read_ms);
        hour.rt.fetched.borrow_mut().clear();
        let store = Store {
            runtime: &hour.rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "cdn",
            reserve: hour.rt.reserve.get(),
            windows: "processed/summary/request/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_004_000,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: crate::ingest::catalog::Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let step = ctx
            .build_with_sizes::<Acc>(
                Job {
                    sources: hour.sources.clone(),
                    partials: vec![linear.clone()],
                    final_key: None,
                    folder: TREE_FOLDER.into(),
                    start: TreeHour::START,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state,
                    covered: 0,
                    settled: TreeHour::START + 24 * 60,
                    cached_partials: true,
                }),
                &BTreeMap::new(),
            )
            .unwrap();
        (step, ctx.report)
    };
    let (step1, rep1) = run_open(&mut state, VCPU_STOP_MS);
    assert!(matches!(step1, Step::Done));
    assert_eq!(rep1.stopped, Some("vcpu"));
    assert_eq!(state.open_capped.get(&TreeHour::START), Some(&linear));
    assert!(
        rep1.stop_detail.as_deref().is_some_and(|d| d
            .starts_with("open_hour:resumed=12/24:done=12:")
            && d.ends_with(":capped=1")),
        "unexpected stop_detail: {:?}",
        rep1.stop_detail
    );

    let (step2, rep2) = run_open(&mut state, VCPU_STOP_MS);
    assert!(matches!(step2, Step::Done));
    assert_eq!(rep2.stopped, None);
    assert!(!hour.rt.fetched.borrow().contains(&linear));
}

#[test]
fn closed_hour_drops_linear_partial_that_exhausts_vcpu_on_decode_and_enters_tree_fold() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), SUB_BUNDLE_MIN));
    let linear = hour.linear_partial(20);
    let mut acc = Acc::fresh(Unit::Hour);
    for _ in 0..20 {
        acc.fold(window(0, false), 1).unwrap();
    }
    let mut objects = acc.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();
    let body = objects.pop().unwrap();
    hour.rt.objects.borrow_mut().insert(linear.clone(), body);
    hour.rt.read_ms.set(VCPU_STOP_MS);
    let (step1, rep1) = hour.pass(32, &BTreeMap::new());
    assert!(matches!(step1, Step::Pending));
    assert_eq!(rep1.stopped, Some("vcpu"));
    assert_eq!(rep1.discarded, 1);
    assert_eq!(rep1.deleted, 1);
    assert!(!hour.rt.objects.borrow().contains_key(&linear));
    assert!(
        rep1.stop_detail.as_deref().is_some_and(
            |d| d.starts_with("hour:resumed=20/32:done=20:") && d.ends_with(":dropped=1")
        ),
        "unexpected stop_detail: {:?}",
        rep1.stop_detail
    );

    hour.rt.read_ms.set(0);
    let (step2, _) = hour.pass(32, &BTreeMap::new());
    assert!(matches!(step2, Step::Pending));
    assert!(hour
        .rt
        .partials()
        .iter()
        .any(|k| k.contains("partial=sub-L0-")));
}

#[test]
fn inline_stage_reserve_does_not_cap_or_drop_resumable_linear_partials() {
    let service = serde_json::from_value(serde_json::json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0,
        "updated_at": 0, "config_version": 1, "logging_enabled": true,
        "logging_endpoint_name": "e", "log_period": 120, "sample_rate": 1,
        "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
        "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
        "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
        "owner": "o", "bucket_adopted": false, "bucket_checked": false,
        "last_activated_version": null, "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();

    // Open hour: inline STAGE_CALL_RESERVE adds STAGE_VCPU_RESERVE_MS (200), so a 200ms decode
    // hits vcpu stop without proving a fresh worker pass cannot resume the partial.
    let open_hour = TreeHour::new(std::iter::repeat_n(window(0, false), 24));
    let open_linear = open_hour.linear_partial(12);
    let mut open_acc = Acc::fresh(Unit::Hour);
    for _ in 0..12 {
        open_acc.fold(window(0, false), 1).unwrap();
    }
    let mut open_objects = open_acc.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();
    open_hour
        .rt
        .objects
        .borrow_mut()
        .insert(open_linear.clone(), open_objects.pop().unwrap());

    let run_open = |reserve: u32, entry_vcpu_ms: u64, read_ms: u64, state: &mut State| {
        open_hour.rt.remaining.set(32);
        open_hour.rt.vcpu.set(entry_vcpu_ms);
        open_hour.rt.read_ms.set(read_ms);
        let store = Store {
            runtime: &open_hour.rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "cdn",
            reserve,
            windows: "processed/summary/request/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_004_000,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: crate::ingest::catalog::Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms,
        };
        let step = ctx
            .build_with_sizes::<Acc>(
                Job {
                    sources: open_hour.sources.clone(),
                    partials: vec![open_linear.clone()],
                    final_key: None,
                    folder: TREE_FOLDER.into(),
                    start: TreeHour::START,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state,
                    covered: 0,
                    settled: TreeHour::START + 24 * 60,
                    cached_partials: true,
                }),
                &BTreeMap::new(),
            )
            .unwrap();
        (step, ctx.report)
    };

    let mut state = State::default();
    let (stage_step, stage_rep) =
        run_open(STAGE_CALL_RESERVE, 0, STAGE_VCPU_RESERVE_MS, &mut state);
    assert!(matches!(stage_step, Step::Pending));
    assert_eq!(stage_rep.stopped, Some("vcpu"));
    assert!(
        !state.open_capped.contains_key(&TreeHour::START),
        "inline STAGE_CALL_RESERVE pass must not cap open_bundle"
    );

    // Non-lead worker pass starting with VCPU_STOP_MS / 2 - 1 pre-spent must not cap either.
    let prespent = VCPU_STOP_MS / 2 - 1;
    let (prespent_step, prespent_rep) = run_open(
        WORKER_CALL_RESERVE,
        prespent,
        VCPU_STOP_MS - prespent,
        &mut state,
    );
    assert!(matches!(prespent_step, Step::Pending));
    assert_eq!(prespent_rep.stopped, Some("vcpu"));
    assert!(
        !state.open_capped.contains_key(&TreeHour::START),
        "pre-spent worker pass must not cap open_bundle"
    );

    // Fresh worker pass hitting vcpu stop after resuming still caps open_capped.
    let (worker_step, worker_rep) = run_open(WORKER_CALL_RESERVE, 0, VCPU_STOP_MS, &mut state);
    assert!(matches!(worker_step, Step::Done));
    assert_eq!(worker_rep.stopped, Some("vcpu"));
    assert_eq!(state.open_capped.get(&TreeHour::START), Some(&open_linear));

    // Closed hour: inline STAGE_CALL_RESERVE and pre-spent non-lead worker passes must not drop
    // a resumable linear partial.
    let closed_hour = TreeHour::new(std::iter::repeat_n(window(0, false), SUB_BUNDLE_MIN));
    let closed_linear = closed_hour.linear_partial(20);
    let mut closed_acc = Acc::fresh(Unit::Hour);
    for _ in 0..20 {
        closed_acc.fold(window(0, false), 1).unwrap();
    }
    let mut closed_objects = closed_acc.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();
    closed_hour
        .rt
        .objects
        .borrow_mut()
        .insert(closed_linear.clone(), closed_objects.pop().unwrap());

    let run_closed = |reserve: u32, entry_vcpu_ms: u64, read_ms: u64| {
        closed_hour.rt.remaining.set(32);
        closed_hour.rt.vcpu.set(entry_vcpu_ms);
        closed_hour.rt.read_ms.set(read_ms);
        let store = Store {
            runtime: &closed_hour.rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "cdn",
            reserve,
            windows: "processed/summary/request/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_004_000,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: crate::ingest::catalog::Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms,
        };
        let step = ctx
            .build_with_sizes::<Acc>(
                Job {
                    sources: closed_hour.sources.clone(),
                    partials: closed_hour.rt.partials(),
                    final_key: Some(&closed_hour.final_key),
                    folder: TREE_FOLDER.into(),
                    start: TreeHour::START,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
                &BTreeMap::new(),
            )
            .unwrap();
        (step, ctx.report)
    };

    let (stage_closed_step, stage_closed_rep) =
        run_closed(STAGE_CALL_RESERVE, 0, STAGE_VCPU_RESERVE_MS);
    assert!(matches!(stage_closed_step, Step::Pending));
    assert_eq!(stage_closed_rep.stopped, Some("vcpu"));
    assert_eq!(stage_closed_rep.discarded, 0);
    assert!(
        closed_hour.rt.objects.borrow().contains_key(&closed_linear),
        "inline STAGE_CALL_RESERVE pass must not drop resumable closed-hour linear partial"
    );

    let (prespent_closed_step, prespent_closed_rep) =
        run_closed(WORKER_CALL_RESERVE, prespent, VCPU_STOP_MS - prespent);
    assert!(matches!(prespent_closed_step, Step::Pending));
    assert_eq!(prespent_closed_rep.stopped, Some("vcpu"));
    assert_eq!(prespent_closed_rep.discarded, 0);
    assert!(
        closed_hour.rt.objects.borrow().contains_key(&closed_linear),
        "pre-spent worker pass must not drop resumable closed-hour linear partial"
    );

    // Fresh worker pass hitting vcpu stop still drops the unresumable closed-hour linear partial.
    let (worker_closed_step, worker_closed_rep) = run_closed(WORKER_CALL_RESERVE, 0, VCPU_STOP_MS);
    assert!(matches!(worker_closed_step, Step::Pending));
    assert_eq!(worker_closed_rep.stopped, Some("vcpu"));
    assert_eq!(worker_closed_rep.discarded, 1);
    assert!(!closed_hour.rt.objects.borrow().contains_key(&closed_linear));
}

#[test]
fn day_stop_vcpu_after_partial_decode_records_stop_detail() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 4));
    let day_start = TreeHour::START - TreeHour::START.rem_euclid(DAY_S);
    let day_folder = "processed/summary_bundles/day=1800000000/";
    let names = names(&hour.sources[..2]);
    let fp = partial_fp(&Acc::layout(), names);
    let linear = format!("{day_folder}partial=c2-n2-h{fp:016x}.parquet");
    let mut acc = Acc::fresh(Unit::Day);
    for _ in 0..2 {
        acc.fold(window(0, false), 1).unwrap();
    }
    let mut objects = acc.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();
    let body = objects.pop().unwrap();
    hour.rt.objects.borrow_mut().insert(linear.clone(), body);
    hour.rt.read_ms.set(VCPU_STOP_MS);
    hour.rt.remaining.set(32);
    hour.rt.vcpu.set(0);
    let service = serde_json::from_value(serde_json::json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0,
        "updated_at": 0, "config_version": 1, "logging_enabled": true,
        "logging_endpoint_name": "e", "log_period": 120, "sample_rate": 1,
        "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
        "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
        "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
        "owner": "o", "bucket_adopted": false, "bucket_checked": false,
        "last_activated_version": null, "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();
    let store = Store {
        runtime: &hour.rt,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: std::time::Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx = Ctx {
        store: &store,
        cdn_key: "cdn",
        reserve: hour.rt.reserve.get(),
        windows: "processed/summary/request/".into(),
        bundles: "processed/summary_bundles/".into(),
        marker: "summary=",
        now: 1_800_004_000,
        present: HashMap::new(),
        prefetched_lists: HashMap::new(),
        report: BundleReport::default(),
        catalog: crate::ingest::catalog::Head::default(),
        catalog_day_cache: HashMap::new(),
        publication: None,
        referenced: None,
        vcpu_seen: 0,
        entry_vcpu_ms: 0,
    };
    let final_key = day_bundle_key("processed/summary_bundles/", day_start, &hour.sources);
    let step = ctx
        .build::<Acc>(
            Job {
                sources: hour.sources.clone(),
                partials: vec![linear],
                final_key: Some(&final_key),
                folder: day_folder.into(),
                start: day_start,
                unit: Unit::Day,
                coverage: None,
            },
            None,
        )
        .unwrap();
    assert!(matches!(step, Step::Pending));
    assert_eq!(ctx.report.stopped, Some("vcpu"));
    assert!(
        ctx.report
            .stop_detail
            .as_deref()
            .is_some_and(|d| d.starts_with("day:resumed=2/4:done=2:decode_ms=")),
        "unexpected stop_detail: {:?}",
        ctx.report.stop_detail
    );
}

/// A partial of an hour whose shield join is encoded as `join`.
fn partial_with_join(join: &[u8]) -> Vec<u8> {
    let mut acc = Acc::new(Unit::Hour);
    acc.sources = 1;
    acc.shield_join = None;
    let mut raw = acc.encode_partial();
    // Its tag, the unit's empty tail, `foreign`, `min_sample_prob` (f64) and `weights_exact` (u8) end the partial.
    let at = raw.len() - 11;
    assert_eq!(&raw[at..at + 2], &[0, 0]);
    raw.splice(at..=at, join.iter().copied());
    raw
}

#[test]
fn shield_joins_roundtrip_through_a_partial() {
    let busy = busy_hour(2);
    for (follows, lost) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut join = ShieldJoin {
            follows,
            lost,
            ..Default::default()
        };
        join.push(
            0,
            &shield_leg(u64::MAX / 2, false, "IAD", 7),
            &mut GroupAcc::default(),
        )
        .unwrap();
        for (minute, files) in busy.iter().enumerate() {
            for legs in files {
                join.push(minute as i64 * 60_000, legs, &mut GroupAcc::default())
                    .unwrap();
            }
        }
        join.early = join.windows[&0].edges.clone();
        let mut acc = Acc::new(Unit::Hour);
        acc.sources = 1;
        acc.shield_join = Some(join.clone());
        let back = Acc::decode_partial(&acc.encode_partial(), Unit::Hour).unwrap();
        assert_eq!(back.shield_join, Some(join));
    }
}

#[test]
fn shield_join_wire_rejects_malformed_legs_and_windows() {
    let join_of = |tag: u8, early: u32, starts: &[i64]| {
        let mut raw = vec![tag];
        raw.extend_from_slice(&early.to_le_bytes());
        raw.extend_from_slice(&(starts.len() as u32).to_le_bytes());
        for start in starts {
            raw.extend_from_slice(&start.to_le_bytes());
            raw.extend_from_slice(&[0; 8]);
        }
        partial_with_join(&raw)
    };
    let err = |raw: Vec<u8>| Acc::decode_partial(&raw, Unit::Hour).err();
    assert_eq!(err(join_of(1, 0, &[0, 60_000])), None);
    for tag in [2, 8, 9] {
        let want = "partial_unreadable:shield_join_tag".to_string();
        assert_eq!(err(join_of(tag, 0, &[0])), Some(want));
    }
    for starts in [[0, 0], [60_000, 0]] {
        let want = "partial_unreadable:shield_windows".to_string();
        assert_eq!(err(join_of(1, 0, &starts)), Some(want));
    }
    for early in [3, MAX_HELD_LEGS as u32 + 1, u32::MAX] {
        let want = "partial_unreadable:shield_legs".to_string();
        assert_eq!(err(join_of(1, early, &[0])), Some(want));
    }
}

#[test]
fn untimed_group_omits_bucket_wire_overhead_and_v13_invalidates_v12() {
    assert_eq!(PARTIAL_VERSION, 14);
    let names = ["summary=1800000000-1800000300-p1s0-n1.parquet"];
    let v12_layout = Acc::layout().replacen("request:v14", "request:v13", 1);
    assert_ne!(partial_fp(&v12_layout, names), partial_fingerprint(names));

    let mut base = Acc::new(Unit::Hour);
    base.sources = 1;
    let empty_len = base.encode_partial().len();

    let dims_idx = group_index("dims").unwrap();
    let gacc = base.group_acc(dims_idx, "country");
    gacc.sources = 1;
    gacc.total = 2.0;
    for (k, v) in [("US", 1), ("DE", 1)] {
        gacc.values.untimed_mut().insert(k.into(), vec![Cell::I(v)]);
    }
    let with_two = base.encode_partial().len();
    // Field header: str("country")=11 + total(8) + truncated(1) + sources(8) + v_len(4) = 32 bytes.
    // Per untimed value: str(4+2) + cells_len(4) + tag(1) + i64(8) = 19 bytes (no r_len(4) + bucket(8)).
    assert_eq!(with_two - empty_len, 32 + 2 * 19);
    let decoded = Acc::decode_partial(&base.encode_partial(), Unit::Hour).unwrap();
    assert_eq!(decoded.groups[dims_idx]["country"].values.len(), 2);
}

#[test]
fn filtered_value_roundtrips_through_hour_partial_and_day_bundle() {
    let start = 1_800_000_000i64;
    let w1 = rich_window(0);
    let w2 = rich_window(300);

    let hour = merge(&[&w1, &w2], start, Unit::Hour).unwrap();
    let mut acc = Acc::new(Unit::Hour);
    acc.fold(w1.clone(), 1).unwrap();
    let mut resumed = Acc::decode_partial(&acc.encode_partial(), Unit::Hour).unwrap();
    resumed.fold(w2.clone(), 1).unwrap();
    resumed.prune();
    assert_eq!(
        resumed.write(start, Some(Unit::Hour), "hour").unwrap(),
        hour
    );

    let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();

    let inspect = |bytes: &[u8]| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut fv_totals = BTreeSet::new();
        let mut status_cache_buckets = BTreeSet::new();
        let mut status_proto_buckets = BTreeSet::new();
        let mut status_200_hit_reqs = 0i64;
        for part in reader {
            let b = part.unwrap();
            let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
            let bucket =
                crate::ingest::arrow::col::<arrow_array::TimestampMillisecondArray>(&b, "bucket")
                    .unwrap();
            let field = crate::ingest::arrow::col::<StringArray>(&b, "field").unwrap();
            let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
            let reqs = exact_i64_col(&b, "requests").unwrap();
            for r in 0..b.num_rows() {
                if bundle.value(r) == "dim_totals" && value.value(r) == "filtered_value" {
                    fv_totals.insert(field.value(r).to_owned());
                } else if bundle.value(r) == "filtered_value" {
                    match field.value(r) {
                        "status:cache" => {
                            status_cache_buckets.insert(bucket.value(r));
                            if value.value(r) == r#"["200","HIT"]"# {
                                status_200_hit_reqs += reqs.value(r);
                            }
                        }
                        "status:proto" => {
                            status_proto_buckets.insert(bucket.value(r));
                        }
                        _ => {}
                    }
                }
            }
        }
        (
            fv_totals,
            status_cache_buckets,
            status_proto_buckets,
            status_200_hit_reqs,
        )
    };

    let day_ms = (start * 1000).div_euclid(86_400_000) * 86_400_000;
    let (h_totals, h_cache_bkts, h_proto_bkts, h_hit) = inspect(&hour);
    assert_eq!(h_totals.len(), summary::FILTERED_VALUE_FIELDS.len());
    assert_eq!(h_cache_bkts, BTreeSet::from([day_ms]));
    assert_eq!(
        h_proto_bkts,
        BTreeSet::from([start * 1000, (start + 300) * 1000])
    );
    assert!(h_hit > 0);

    let (d_totals, d_cache_bkts, d_proto_bkts, d_hit) = inspect(&day);
    assert_eq!(d_totals.len(), summary::FILTERED_VALUE_FIELDS.len());
    assert_eq!(d_cache_bkts, BTreeSet::from([day_ms]));
    assert_eq!(d_proto_bkts, BTreeSet::from([start * 1000]));
    assert_eq!(d_hit, h_hit);
}

#[test]
fn filtered_value_is_dropped_when_merged_with_older_v3_summary() {
    let start = 1_800_000_000i64;
    let new_win = rich_window(0);
    let other_win = rich_window(300);
    let fv_idx = group_index("filtered_value").unwrap();
    let mut old_acc = Acc::new(Unit::Hour);
    old_acc.fold(other_win, 1).unwrap();
    old_acc.groups[fv_idx].clear();
    let old_win = old_acc.write(start, Some(Unit::Hour), "hour").unwrap();
    assert_eq!(flp_summary(&old_win).as_deref(), Some("4"));

    for sources in [
        [new_win.as_slice(), old_win.as_slice()],
        [old_win.as_slice(), new_win.as_slice()],
    ] {
        let hour = merge(&sources, start, Unit::Hour).unwrap();
        let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
        for bundle_bytes in [hour, day] {
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bundle_bytes))
                .unwrap()
                .build()
                .unwrap();
            let mut saw_fv = false;
            let mut saw_fv_total = false;
            let mut saw_filtered_rollups = false;
            for part in reader {
                let b = part.unwrap();
                let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
                let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
                for r in 0..b.num_rows() {
                    match bundle.value(r) {
                        "filtered_value" => saw_fv = true,
                        "dim_totals" if value.value(r) == "filtered_value" => saw_fv_total = true,
                        "filtered_rollups" => saw_filtered_rollups = true,
                        _ => {}
                    }
                }
            }
            assert!(
                !saw_fv,
                "mixed old/new v3 merge must not emit filtered_value rows"
            );
            assert!(
                !saw_fv_total,
                "mixed old/new v3 merge must not emit filtered_value dim_totals"
            );
            assert!(
                saw_filtered_rollups,
                "existing filtered_rollups must remain intact"
            );
        }
    }
}

#[test]
fn filtered_net_roundtrips_through_hour_partial_and_day_bundle() {
    let start = 1_800_000_000i64;
    let w1 = rich_window(0);
    let w2 = rich_window(300);

    let hour = merge(&[&w1, &w2], start, Unit::Hour).unwrap();
    let mut acc = Acc::new(Unit::Hour);
    acc.fold(w1.clone(), 1).unwrap();
    let mut resumed = Acc::decode_partial(&acc.encode_partial(), Unit::Hour).unwrap();
    resumed.fold(w2.clone(), 1).unwrap();
    resumed.prune();
    assert_eq!(
        resumed.write(start, Some(Unit::Hour), "hour").unwrap(),
        hour
    );

    let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();

    let inspect = |bytes: &[u8]| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut net_totals = BTreeSet::new();
        let mut series_totals = BTreeSet::new();
        let mut overall_buckets = BTreeSet::new();
        let mut status_200_us_reqs = 0i64;
        for part in reader {
            let b = part.unwrap();
            let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
            let bucket =
                crate::ingest::arrow::col::<arrow_array::TimestampMillisecondArray>(&b, "bucket")
                    .unwrap();
            let field = crate::ingest::arrow::col::<StringArray>(&b, "field").unwrap();
            let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
            let reqs = exact_i64_col(&b, "requests").unwrap();
            for r in 0..b.num_rows() {
                match bundle.value(r) {
                    "dim_totals" if value.value(r) == "filtered_net" => {
                        net_totals.insert(field.value(r).to_owned());
                    }
                    "dim_totals" if value.value(r) == "filtered_net_series" => {
                        series_totals.insert(field.value(r).to_owned());
                    }
                    "filtered_net"
                        if field.value(r) == "status:country"
                            && value.value(r) == r#"["200","US"]"# =>
                    {
                        status_200_us_reqs += reqs.value(r);
                    }
                    "filtered_net_series"
                        if field.value(r) == "status:overall"
                            && value.value(r) == r#"["200",""]"# =>
                    {
                        overall_buckets.insert(bucket.value(r));
                    }
                    _ => {}
                }
            }
        }
        (
            net_totals,
            series_totals,
            overall_buckets,
            status_200_us_reqs,
        )
    };

    let (h_net, h_series, h_bkts, h_reqs) = inspect(&hour);
    assert_eq!(h_net.len(), summary::FILTERED_NET_GROUP_FIELDS.len());
    assert_eq!(h_series.len(), summary::FILTERED_NET_SERIES_FIELDS.len());
    assert_eq!(h_bkts, BTreeSet::from([start * 1000, (start + 300) * 1000]));
    assert!(h_reqs > 0);

    let (d_net, d_series, d_bkts, d_reqs) = inspect(&day);
    assert_eq!(d_net.len(), summary::FILTERED_NET_GROUP_FIELDS.len());
    assert_eq!(d_series.len(), summary::FILTERED_NET_SERIES_FIELDS.len());
    assert_eq!(d_bkts, BTreeSet::from([start * 1000]));
    assert_eq!(d_reqs, h_reqs);
}

#[test]
fn filtered_net_is_dropped_when_merged_with_older_v3_summary() {
    let start = 1_800_000_000i64;
    let new_win = rich_window(0);
    let other_win = rich_window(300);
    let net_idx = group_index("filtered_net").unwrap();
    let series_idx = group_index("filtered_net_series").unwrap();
    let mut old_acc = Acc::new(Unit::Hour);
    old_acc.fold(other_win, 1).unwrap();
    old_acc.groups[net_idx].clear();
    old_acc.groups[series_idx].clear();
    let old_win = old_acc.write(start, Some(Unit::Hour), "hour").unwrap();
    assert_eq!(flp_summary(&old_win).as_deref(), Some("4"));

    for sources in [
        [new_win.as_slice(), old_win.as_slice()],
        [old_win.as_slice(), new_win.as_slice()],
    ] {
        let hour = merge(&sources, start, Unit::Hour).unwrap();
        let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
        for bundle_bytes in [hour, day] {
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bundle_bytes))
                .unwrap()
                .build()
                .unwrap();
            let mut saw_net = false;
            let mut saw_net_series = false;
            let mut saw_net_total = false;
            let mut saw_filtered_rollups = false;
            let mut saw_filtered_value = false;
            for part in reader {
                let b = part.unwrap();
                let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
                let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
                for r in 0..b.num_rows() {
                    match bundle.value(r) {
                        "filtered_net" => saw_net = true,
                        "filtered_net_series" => saw_net_series = true,
                        "dim_totals"
                            if matches!(value.value(r), "filtered_net" | "filtered_net_series") =>
                        {
                            saw_net_total = true;
                        }
                        "filtered_rollups" => saw_filtered_rollups = true,
                        "filtered_value" => saw_filtered_value = true,
                        _ => {}
                    }
                }
            }
            assert!(
                !saw_net && !saw_net_series,
                "mixed old/new v3 merge must not emit filtered_net* rows"
            );
            assert!(
                !saw_net_total,
                "mixed old/new v3 merge must not emit filtered_net* dim_totals"
            );
            assert!(
                saw_filtered_rollups && saw_filtered_value,
                "existing filtered_rollups and filtered_value must remain intact"
            );
        }
    }
}

fn origin_rich_window(offset: i64) -> Vec<u8> {
    let base = 1_800_000_000 + offset;
    let fmt = &time::format_description::well_known::Rfc3339;
    let mut plain = Vec::new();
    for i in 0..120_i64 {
        let ts = time::OffsetDateTime::from_unix_timestamp(base + i % 300).unwrap();
        let status = [200, 503, 404][(i % 3) as usize];
        let ost = match i % 5 {
            0 => serde_json::json!(200),
            1 => serde_json::json!(502),
            2 => serde_json::json!(99),
            3 => serde_json::json!(600),
            _ => serde_json::Value::Null,
        };
        let row = serde_json::json!({
            "timestamp": ts.format(fmt).unwrap(),
            "status": status,
            "cache": (["MISS", "PASS"][(i % 2) as usize]),
            "edge": (i % 2 == 0),
            "pop": (["SJC", "IAD"][(i % 2) as usize]),
            "oip": (["10.0.0.1", "10.0.0.2", "-"][(i % 3) as usize]),
            "ost": ost,
            "ttfb": 0.010 + (i % 20) as f64 * 0.001,
            "ottfb": if i % 4 == 0 { serde_json::Value::Null } else { serde_json::json!(5_000 + i * 50) },
            "ottlb": 20_000 + i * 50,
            "elapsed": 25_000 + i * 50,
            "obytes": 1024 + i,
            "url": (["/api/a", "/api/b", "/api/c"][(i % 3) as usize]),
        });
        plain.extend_from_slice(row.to_string().as_bytes());
        plain.push(b'\n');
    }
    let zst = zstd::stream::encode_all(plain.as_slice(), 1).unwrap();
    let rows = convert::convert_object(&zst, 300, base).unwrap();
    let batch = rows.windows.into_values().next().unwrap();
    summary::write_summary(&[&batch], base).unwrap()
}

#[test]
fn filtered_origin_roundtrips_through_hour_partial_and_day_bundle() {
    let start = 1_800_000_000i64;
    let w1 = origin_rich_window(0);
    let w2 = origin_rich_window(300);

    let hour = merge(&[&w1, &w2], start, Unit::Hour).unwrap();
    let mut acc = Acc::new(Unit::Hour);
    acc.fold(w1.clone(), 1).unwrap();
    let mut resumed = Acc::decode_partial(&acc.encode_partial(), Unit::Hour).unwrap();
    resumed.fold(w2.clone(), 1).unwrap();
    resumed.prune();
    assert_eq!(
        resumed.write(start, Some(Unit::Hour), "hour").unwrap(),
        hour
    );

    let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();

    let inspect = |bytes: &[u8]| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut origin_totals = BTreeSet::new();
        let mut series_totals = BTreeSet::new();
        let mut overall_buckets = BTreeSet::new();
        let mut status_200_overall = 0i64;
        let mut status_200_ost_neg1 = 0i64;
        let mut status_200_oip_reqs = 0i64;
        for part in reader {
            let b = part.unwrap();
            let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
            let bucket =
                crate::ingest::arrow::col::<arrow_array::TimestampMillisecondArray>(&b, "bucket")
                    .unwrap();
            let field = crate::ingest::arrow::col::<StringArray>(&b, "field").unwrap();
            let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
            let reqs = exact_i64_col(&b, "requests").unwrap();
            let count = exact_i64_col(&b, "count").unwrap();
            for r in 0..b.num_rows() {
                match bundle.value(r) {
                    "dim_totals" if value.value(r) == "filtered_origin" => {
                        origin_totals.insert(field.value(r).to_owned());
                    }
                    "dim_totals" if value.value(r) == "filtered_origin_series" => {
                        series_totals.insert(field.value(r).to_owned());
                    }
                    "filtered_origin"
                        if field.value(r) == "status:overall"
                            && value.value(r) == r#"["200",""]"# =>
                    {
                        status_200_overall += reqs.value(r);
                    }
                    "filtered_origin"
                        if field.value(r) == "status:ost"
                            && value.value(r) == r#"["200","-1"]"# =>
                    {
                        status_200_ost_neg1 += count.value(r);
                    }
                    "filtered_origin"
                        if field.value(r) == "status:oip"
                            && value.value(r) == r#"["200","10.0.0.1"]"# =>
                    {
                        status_200_oip_reqs += reqs.value(r);
                    }
                    "filtered_origin_series"
                        if field.value(r) == "status:overall"
                            && value.value(r) == r#"["200",""]"# =>
                    {
                        overall_buckets.insert(bucket.value(r));
                    }
                    _ => {}
                }
            }
        }
        (
            origin_totals,
            series_totals,
            overall_buckets,
            status_200_overall,
            status_200_ost_neg1,
            status_200_oip_reqs,
        )
    };

    let (h_orig, h_series, h_bkts, h_overall, h_neg1, h_oip) = inspect(&hour);
    assert_eq!(h_orig.len(), summary::FILTERED_ORIGIN_FIELDS.len());
    assert_eq!(h_series.len(), summary::FILTERED_ORIGIN_SERIES_FIELDS.len());
    assert_eq!(h_bkts, BTreeSet::from([start * 1000, (start + 300) * 1000]));
    assert_eq!(h_overall, 80);
    assert!(h_neg1 > 0);
    assert!(h_oip > 0);

    let (d_orig, d_series, d_bkts, d_overall, d_neg1, d_oip) = inspect(&day);
    assert_eq!(d_orig.len(), summary::FILTERED_ORIGIN_FIELDS.len());
    assert_eq!(d_series.len(), summary::FILTERED_ORIGIN_SERIES_FIELDS.len());
    assert_eq!(d_bkts, BTreeSet::from([start * 1000]));
    assert_eq!((d_overall, d_neg1, d_oip), (h_overall, h_neg1, h_oip));
}

#[test]
fn filtered_origin_is_dropped_when_merged_with_older_v3_summary() {
    let start = 1_800_000_000i64;
    let new_win = origin_rich_window(0);
    let other_win = origin_rich_window(300);
    let orig_idx = group_index("filtered_origin").unwrap();
    let series_idx = group_index("filtered_origin_series").unwrap();
    let mut old_acc = Acc::new(Unit::Hour);
    old_acc.fold(other_win, 1).unwrap();
    old_acc.groups[orig_idx].clear();
    old_acc.groups[series_idx].clear();
    let old_win = old_acc.write(start, Some(Unit::Hour), "hour").unwrap();
    assert_eq!(flp_summary(&old_win).as_deref(), Some("4"));

    for sources in [
        [new_win.as_slice(), old_win.as_slice()],
        [old_win.as_slice(), new_win.as_slice()],
    ] {
        let hour = merge(&sources, start, Unit::Hour).unwrap();
        let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
        for bundle_bytes in [hour, day] {
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bundle_bytes))
                .unwrap()
                .build()
                .unwrap();
            let mut saw_orig = false;
            let mut saw_orig_series = false;
            let mut saw_orig_total = false;
            let mut saw_net = false;
            for part in reader {
                let b = part.unwrap();
                let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
                let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
                for r in 0..b.num_rows() {
                    match bundle.value(r) {
                        "filtered_origin" => saw_orig = true,
                        "filtered_origin_series" => saw_orig_series = true,
                        "dim_totals"
                            if matches!(
                                value.value(r),
                                "filtered_origin" | "filtered_origin_series"
                            ) =>
                        {
                            saw_orig_total = true;
                        }
                        "filtered_net" => saw_net = true,
                        _ => {}
                    }
                }
            }
            assert!(
                !saw_orig && !saw_orig_series,
                "mixed old/new v3 merge must not emit filtered_origin* rows"
            );
            assert!(
                !saw_orig_total,
                "mixed old/new v3 merge must not emit filtered_origin* dim_totals"
            );
            assert!(saw_net, "existing filtered_net must remain intact");
        }
    }
}

#[test]
fn filtered_origin_url_slow_reserve_and_day_cap_survive_merge() {
    use arrow_array::{ArrayRef, RecordBatch, TimestampMillisecondArray};
    use std::sync::Arc;

    let start = 1_800_000_000i64;
    let make_win = |offset: i64, start_idx: usize, count: usize, add_slow: bool| {
        let t0 = (start + offset) * 1000;
        let mut ts = Vec::new();
        let mut statuses = Vec::new();
        let mut urls: Vec<String> = Vec::new();
        let mut ottfbs = Vec::new();
        let mut push_url = |u: String, n: usize, lat_us: i64| {
            for _ in 0..n {
                ts.push(t0 + (ts.len() as i64 % 300) * 100);
                statuses.push(200i64);
                urls.push(u.clone());
                ottfbs.push(lat_us);
            }
        };
        for i in start_idx..start_idx + count {
            push_url(format!("/fast/{i:04}"), 20, 1_000);
        }
        if add_slow {
            push_url("/slow-elig".into(), 6, 9_000_000);
            push_url("/slow-spike".into(), 1, 99_000_000);
        }
        let cols: Vec<(&str, ArrayRef)> = vec![
            (
                "timestamp",
                Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")),
            ),
            ("status", Arc::new(Int64Array::from(statuses))),
            ("url", Arc::new(StringArray::from(urls))),
            ("ottfb", Arc::new(Int64Array::from(ottfbs))),
        ];
        let batch = RecordBatch::try_from_iter(cols).unwrap();
        summary::write_summary(&[&batch], start + offset).unwrap()
    };

    let w1 = make_win(0, 0, 600, true);
    let w2 = make_win(300, 600, 600, false);
    let hour = merge(&[&w1, &w2], start, Unit::Hour).unwrap();
    let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();

    for (label, bytes) in [("hour", hour), ("day", day)] {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut kept = BTreeSet::new();
        let mut total_trunc = None;
        for part in reader {
            let b = part.unwrap();
            let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
            let field = crate::ingest::arrow::col::<StringArray>(&b, "field").unwrap();
            let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
            let trunc =
                crate::ingest::arrow::col::<arrow_array::BooleanArray>(&b, "truncated").unwrap();
            for r in 0..b.num_rows() {
                if bundle.value(r) == "filtered_origin" && field.value(r) == "status:url" {
                    kept.insert(value.value(r).to_owned());
                } else if bundle.value(r) == "dim_totals"
                    && value.value(r) == "filtered_origin"
                    && field.value(r) == "status:url"
                {
                    total_trunc = Some(trunc.is_valid(r) && trunc.value(r));
                }
            }
        }
        assert_eq!(kept.len(), DAY_URL_K, "{label}");
        assert_eq!(total_trunc, Some(true), "{label}");
        assert!(kept.contains(r#"["200","/slow-elig"]"#), "{label}");
        assert!(kept.contains(r#"["200","/slow-spike"]"#), "{label}");
    }
}

fn perf_rich_window(offset: i64) -> Vec<u8> {
    use arrow_array::{ArrayRef, Float64Array, RecordBatch, TimestampMillisecondArray};
    use std::sync::Arc;

    let start = 1_800_000_000i64;
    let t0 = (start + offset) * 1000;
    let n = 40usize;
    let ts: Vec<i64> = (0..n).map(|i| t0 + (i as i64) * 1_000).collect();
    let statuses: Vec<i64> = (0..n).map(|i| if i % 4 == 0 { 404 } else { 200 }).collect();
    let urls: Vec<String> = (0..n).map(|i| format!("/p{}", i % 5)).collect();
    let asns: Vec<i64> = (0..n).map(|i| 15169 + (i as i64 % 3)).collect();
    let ttls: Vec<f64> = (0..n)
        .map(|i| [30.0, 120.0, 7200.0, 90000.0][i % 4])
        .collect();
    let ttfbs: Vec<f64> = (0..n).map(|i| 0.02 + (i as f64 % 5.0) * 0.01).collect();
    let elapsed: Vec<i64> = (0..n).map(|i| 50_000 + (i as i64 % 5) * 10_000).collect();
    let ottfbs: Vec<Option<i64>> = (0..n).map(|i| (i % 2 == 0).then_some(10_000)).collect();
    let ottlbs: Vec<Option<i64>> = (0..n).map(|i| (i % 2 == 0).then_some(25_000)).collect();
    let caches: Vec<&str> = (0..n)
        .map(|i| if i % 2 == 0 { "MISS" } else { "HIT" })
        .collect();
    let cols: Vec<(&str, ArrayRef)> = vec![
        (
            "timestamp",
            Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")),
        ),
        ("status", Arc::new(Int64Array::from(statuses))),
        ("url", Arc::new(StringArray::from(urls))),
        ("asn", Arc::new(Int64Array::from(asns))),
        ("ttl", Arc::new(Float64Array::from(ttls))),
        ("ttfb", Arc::new(Float64Array::from(ttfbs))),
        ("elapsed", Arc::new(Int64Array::from(elapsed))),
        ("ottfb", Arc::new(Int64Array::from(ottfbs))),
        ("ottlb", Arc::new(Int64Array::from(ottlbs))),
        ("cache", Arc::new(StringArray::from(caches))),
    ];
    let batch = RecordBatch::try_from_iter(cols).unwrap();
    summary::write_summary(&[&batch], start + offset).unwrap()
}

#[test]
fn filtered_perf_roundtrips_through_hour_partial_and_day_bundle() {
    let start = 1_800_000_000i64;
    let w1 = perf_rich_window(0);
    let w2 = perf_rich_window(300);

    let hour = merge(&[&w1, &w2], start, Unit::Hour).unwrap();
    let mut acc = Acc::new(Unit::Hour);
    acc.fold(w1.clone(), 1).unwrap();
    let mut resumed = Acc::decode_partial(&acc.encode_partial(), Unit::Hour).unwrap();
    resumed.fold(w2.clone(), 1).unwrap();
    resumed.prune();
    assert_eq!(
        resumed.write(start, Some(Unit::Hour), "hour").unwrap(),
        hour
    );

    let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
    let inspect = |bytes: &[u8]| {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut perf_totals = BTreeSet::new();
        let mut series_totals = BTreeSet::new();
        let mut series_buckets = BTreeSet::new();
        let mut wf_200 = 0i64;
        let mut ttl_200 = 0i64;
        for part in reader {
            let b = part.unwrap();
            let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
            let bucket =
                crate::ingest::arrow::col::<arrow_array::TimestampMillisecondArray>(&b, "bucket")
                    .unwrap();
            let field = crate::ingest::arrow::col::<StringArray>(&b, "field").unwrap();
            let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
            let reqs = exact_i64_col(&b, "requests").unwrap();
            let wfc = exact_i64_col(&b, "waterfall_count").unwrap();
            for r in 0..b.num_rows() {
                match bundle.value(r) {
                    "dim_totals" if value.value(r) == "filtered_perf" => {
                        perf_totals.insert(field.value(r).to_owned());
                    }
                    "dim_totals" if value.value(r) == "filtered_perf_series" => {
                        series_totals.insert(field.value(r).to_owned());
                    }
                    "filtered_perf"
                        if field.value(r) == "status:waterfall"
                            && value.value(r) == r#"["200",""]"# =>
                    {
                        wf_200 += wfc.value(r);
                    }
                    "filtered_perf"
                        if field.value(r) == "status:ttl_bucket"
                            && value.value(r).starts_with(r#"["200","#) =>
                    {
                        ttl_200 += reqs.value(r);
                    }
                    "filtered_perf_series"
                        if field.value(r) == "status:waterfall"
                            && value.value(r) == r#"["200",""]"# =>
                    {
                        series_buckets.insert(bucket.value(r));
                    }
                    _ => {}
                }
            }
        }
        (perf_totals, series_totals, series_buckets, wf_200, ttl_200)
    };

    let (h_perf, h_series, h_bkts, h_wf, h_ttl) = inspect(&hour);
    assert_eq!(h_perf.len(), summary::FILTERED_PERF_FIELDS.len());
    assert_eq!(h_series.len(), summary::FILTERED_PERF_SERIES_FIELDS.len());
    assert_eq!(h_bkts, BTreeSet::from([start * 1000, (start + 300) * 1000]));
    assert_eq!((h_wf, h_ttl), (60, 60));

    let (d_perf, d_series, d_bkts, d_wf, d_ttl) = inspect(&day);
    assert_eq!(d_perf.len(), summary::FILTERED_PERF_FIELDS.len());
    assert_eq!(d_series.len(), summary::FILTERED_PERF_SERIES_FIELDS.len());
    assert_eq!(d_bkts, BTreeSet::from([start * 1000]));
    assert_eq!((d_wf, d_ttl), (60, 60));
}

#[test]
fn filtered_perf_is_dropped_when_merged_with_older_v3_summary() {
    let start = 1_800_000_000i64;
    let new_win = perf_rich_window(0);
    let other_win = perf_rich_window(300);
    let perf_idx = group_index("filtered_perf").unwrap();
    let series_idx = group_index("filtered_perf_series").unwrap();
    let mut old_acc = Acc::new(Unit::Hour);
    old_acc.fold(other_win, 1).unwrap();
    old_acc.groups[perf_idx].clear();
    old_acc.groups[series_idx].clear();
    let old_win = old_acc.write(start, Some(Unit::Hour), "hour").unwrap();

    for sources in [
        [new_win.as_slice(), old_win.as_slice()],
        [old_win.as_slice(), new_win.as_slice()],
    ] {
        let hour = merge(&sources, start, Unit::Hour).unwrap();
        let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
        for bundle_bytes in [hour, day] {
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bundle_bytes))
                .unwrap()
                .build()
                .unwrap();
            let mut saw_perf = false;
            let mut saw_perf_series = false;
            let mut saw_perf_total = false;
            let mut saw_origin = false;
            for part in reader {
                let b = part.unwrap();
                let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
                let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
                for r in 0..b.num_rows() {
                    match bundle.value(r) {
                        "filtered_perf" => saw_perf = true,
                        "filtered_perf_series" => saw_perf_series = true,
                        "dim_totals"
                            if matches!(
                                value.value(r),
                                "filtered_perf" | "filtered_perf_series"
                            ) =>
                        {
                            saw_perf_total = true;
                        }
                        "filtered_origin" => saw_origin = true,
                        _ => {}
                    }
                }
            }
            assert!(
                !saw_perf && !saw_perf_series && !saw_perf_total,
                "mixed old/new v3 merge must drop filtered_perf*"
            );
            assert!(saw_origin, "existing filtered_origin must remain intact");
        }
    }
}

#[test]
fn filtered_perf_url_and_asn_slow_reserve_and_day_cap_survive_merge() {
    use arrow_array::{ArrayRef, RecordBatch, TimestampMillisecondArray};
    use std::sync::Arc;

    let start = 1_800_000_000i64;
    let make_win = |offset: i64, start_idx: usize, count: usize, add_slow: bool| {
        let t0 = (start + offset) * 1000;
        let mut ts = Vec::new();
        let mut statuses = Vec::new();
        let mut urls: Vec<String> = Vec::new();
        let mut asns = Vec::new();
        let mut elapsed = Vec::new();
        let mut push_row = |u: String, asn: i64, n: usize, el_us: i64| {
            for _ in 0..n {
                ts.push(t0 + (ts.len() as i64 % 300) * 100);
                statuses.push(200i64);
                urls.push(u.clone());
                asns.push(asn);
                elapsed.push(el_us);
            }
        };
        for i in start_idx..start_idx + count {
            push_row(format!("/fast/{i:04}"), 1000 + i as i64, 20, 1_000);
        }
        if add_slow {
            push_row("/slow-elig".into(), 9001, 11, 9_000_000);
            push_row("/slow-spike".into(), 9002, 1, 99_000_000);
        }
        let batch = RecordBatch::try_from_iter(vec![
            (
                "timestamp",
                Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")) as ArrayRef,
            ),
            ("status", Arc::new(Int64Array::from(statuses))),
            ("url", Arc::new(StringArray::from(urls))),
            ("asn", Arc::new(Int64Array::from(asns))),
            ("elapsed", Arc::new(Int64Array::from(elapsed))),
        ])
        .unwrap();
        summary::write_summary(&[&batch], start + offset).unwrap()
    };

    let w1 = make_win(0, 0, 600, true);
    let w2 = make_win(300, 600, 600, false);
    let hour = merge(&[&w1, &w2], start, Unit::Hour).unwrap();
    let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();

    for (label, bytes) in [("hour", hour), ("day", day)] {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut kept_urls = BTreeSet::new();
        let mut kept_asns = BTreeSet::new();
        let mut url_trunc = None;
        let mut asn_trunc = None;
        for part in reader {
            let b = part.unwrap();
            let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
            let field = crate::ingest::arrow::col::<StringArray>(&b, "field").unwrap();
            let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
            let trunc =
                crate::ingest::arrow::col::<arrow_array::BooleanArray>(&b, "truncated").unwrap();
            for r in 0..b.num_rows() {
                if bundle.value(r) == "filtered_perf" && field.value(r) == "status:url" {
                    kept_urls.insert(value.value(r).to_owned());
                } else if bundle.value(r) == "filtered_perf" && field.value(r) == "status:asn" {
                    kept_asns.insert(value.value(r).to_owned());
                } else if bundle.value(r) == "dim_totals" && value.value(r) == "filtered_perf" {
                    let is_t = trunc.is_valid(r) && trunc.value(r);
                    if field.value(r) == "status:url" {
                        url_trunc = Some(is_t);
                    } else if field.value(r) == "status:asn" {
                        asn_trunc = Some(is_t);
                    }
                }
            }
        }
        assert_eq!(kept_urls.len(), DAY_URL_K, "{label}");
        assert_eq!(kept_asns.len(), DAY_URL_K, "{label}");
        assert_eq!(url_trunc, Some(true), "{label}");
        assert_eq!(asn_trunc, Some(true), "{label}");
        assert!(kept_urls.contains(r#"["200","/slow-elig"]"#), "{label}");
        assert!(kept_urls.contains(r#"["200","/slow-spike"]"#), "{label}");
        assert!(kept_asns.contains(r#"["200","9001"]"#), "{label}");
        assert!(kept_asns.contains(r#"["200","9002"]"#), "{label}");
    }
}

fn sec_rich_window(offset: i64, ip_prefix: &str, hdr_base: i64) -> Vec<u8> {
    use arrow_array::{ArrayRef, RecordBatch, TimestampMillisecondArray};
    use std::sync::Arc;

    let start = 1_800_000_000i64;
    let t0 = (start + offset) * 1000;
    let n = 40usize;
    let ts: Vec<i64> = (0..n).map(|i| t0 + (i as i64) * 1000).collect();
    let status: Vec<i64> = (0..n).map(|i| if i % 4 == 0 { 404 } else { 200 }).collect();
    let ip: Vec<String> = (0..n).map(|i| format!("{ip_prefix}.{}", i % 10)).collect();
    let resp_bytes: Vec<i64> = (0..n).map(|i| 100 + (i as i64) * 10).collect();
    let hdr_bytes: Vec<i64> = (0..n).map(|i| hdr_base + (i as i64) * 100).collect();
    let conn_reqs: Vec<i64> = (0..n).map(|i| (i as i64 % 5) + 1).collect();
    let ua: Vec<String> = (0..n).map(|i| format!("Agent-{}", i % 6)).collect();
    let referer: Vec<&str> = (0..n)
        .map(|i| {
            if i % 2 == 0 {
                "https://google.com/"
            } else {
                "https://bing.com/"
            }
        })
        .collect();
    let tls_sha: Vec<&str> = (0..n)
        .map(|i| if i % 2 == 0 { "sha-1" } else { "sha-2" })
        .collect();
    let tls_cipher: Vec<&str> = (0..n)
        .map(|i| {
            if i % 2 == 0 {
                "TLS_AES_128_GCM_SHA256"
            } else {
                "TLS_CHACHA20_POLY1305_SHA256"
            }
        })
        .collect();
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "timestamp",
            Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")),
        ),
        ("status", Arc::new(Int64Array::from(status))),
        ("ip", Arc::new(StringArray::from(ip))),
        ("resp_bytes", Arc::new(Int64Array::from(resp_bytes))),
        ("req_header_bytes", Arc::new(Int64Array::from(hdr_bytes))),
        ("conn_requests", Arc::new(Int64Array::from(conn_reqs))),
        ("ua", Arc::new(StringArray::from(ua))),
        ("referer", Arc::new(StringArray::from(referer))),
        ("tls_ciphers_sha", Arc::new(StringArray::from(tls_sha))),
        ("tls_cipher", Arc::new(StringArray::from(tls_cipher))),
    ];
    let schema = Arc::new(arrow_schema::Schema::new(
        columns
            .iter()
            .map(|(n, a)| arrow_schema::Field::new(*n, a.data_type().clone(), true))
            .collect::<Vec<_>>(),
    ));
    let batch =
        RecordBatch::try_new(schema, columns.into_iter().map(|(_, a)| a).collect()).unwrap();
    summary::write_summary(&[&batch], start + offset).unwrap()
}

#[test]
fn filtered_sec_roundtrips_through_hour_partial_and_day_bundle() {
    let start = 1_800_000_000i64;
    let w1 = sec_rich_window(0, "10.1.0", 200);
    let w2 = sec_rich_window(300, "10.2.0", 500);

    let hour = merge(&[&w1, &w2], start, Unit::Hour).unwrap();
    let mut acc = Acc::new(Unit::Hour);
    acc.fold(w1.clone(), 1).unwrap();
    let mut resumed = Acc::decode_partial(&acc.encode_partial(), Unit::Hour).unwrap();
    resumed.fold(w2.clone(), 1).unwrap();
    resumed.prune();
    assert_eq!(
        resumed.write(start, Some(Unit::Hour), "hour").unwrap(),
        hour
    );

    let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
    for bytes in [hour, day] {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut sec_totals = BTreeSet::new();
        let mut ov_200 = (0i64, 0i64);
        let mut max_hip_200_9 = 0i64;
        let mut sha1_ips = 0u64;
        for part in reader {
            let b = part.unwrap();
            let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
            let field = crate::ingest::arrow::col::<StringArray>(&b, "field").unwrap();
            let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
            let reqs = exact_i64_col(&b, "requests").unwrap();
            let tbw = exact_i64_col(&b, "total_bandwidth_bytes").unwrap();
            let vmax = crate::ingest::arrow::col::<Int64Array>(&b, "value_max").unwrap();
            let sk =
                crate::ingest::arrow::col::<arrow_array::BinaryArray>(&b, "ip_sketch").unwrap();
            for r in 0..b.num_rows() {
                match bundle.value(r) {
                    "dim_totals" if value.value(r) == "filtered_sec" => {
                        sec_totals.insert(field.value(r).to_owned());
                    }
                    "filtered_sec"
                        if field.value(r) == "status:overview_bw"
                            && value.value(r) == r#"["200",""]"# =>
                    {
                        ov_200 = (reqs.value(r), tbw.value(r));
                    }
                    "filtered_sec"
                        if field.value(r) == "status:header_ip"
                            && value.value(r) == r#"["200","10.2.0.9"]"# =>
                    {
                        max_hip_200_9 = vmax.value(r);
                    }
                    "filtered_sec"
                        if field.value(r) == "status:tls_ciphers_sha_ip"
                            && value.value(r) == r#"["200","sha-1"]"# =>
                    {
                        sha1_ips = Hll::from_bytes(sk.value(r)).unwrap().count();
                    }
                    _ => {}
                }
            }
        }
        assert_eq!(sec_totals.len(), summary::FILTERED_SEC_FIELDS.len());
        assert_eq!(ov_200.0, 60);
        assert!(ov_200.1 > 0);
        assert_eq!(max_hip_200_9, 500 + 39 * 100);
        assert_eq!(sha1_ips, 10);
    }
}

#[test]
fn filtered_sec_is_dropped_when_merged_with_older_v3_summary() {
    let start = 1_800_000_000i64;
    let new_win = sec_rich_window(0, "10.1.0", 200);
    let other_win = perf_rich_window(300);
    let sec_idx = group_index("filtered_sec").unwrap();
    let mut old_acc = Acc::new(Unit::Hour);
    old_acc.fold(other_win, 1).unwrap();
    old_acc.groups[sec_idx].clear();
    let old_win = old_acc.write(start, Some(Unit::Hour), "hour").unwrap();

    for sources in [
        [new_win.as_slice(), old_win.as_slice()],
        [old_win.as_slice(), new_win.as_slice()],
    ] {
        let hour = merge(&sources, start, Unit::Hour).unwrap();
        let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
        for bundle_bytes in [hour, day] {
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bundle_bytes))
                .unwrap()
                .build()
                .unwrap();
            let mut saw_sec = false;
            let mut saw_sec_total = false;
            let mut saw_origin = false;
            let mut saw_perf = false;
            for part in reader {
                let b = part.unwrap();
                let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
                let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
                for r in 0..b.num_rows() {
                    match bundle.value(r) {
                        "filtered_sec" => saw_sec = true,
                        "dim_totals" if value.value(r) == "filtered_sec" => saw_sec_total = true,
                        "filtered_origin" => saw_origin = true,
                        "filtered_perf" => saw_perf = true,
                        _ => {}
                    }
                }
            }
            assert!(
                !saw_sec && !saw_sec_total,
                "mixed old/new v3 merge must drop filtered_sec"
            );
            assert!(
                saw_origin && saw_perf,
                "existing filtered_origin and filtered_perf must remain intact"
            );
        }
    }
}

#[test]
fn filtered_sec_header_ip_keeps_top_20_per_status_across_merge() {
    use arrow_array::{ArrayRef, RecordBatch, TimestampMillisecondArray};
    use std::sync::Arc;

    let start = 1_800_000_000i64;
    let make_win = |offset: i64| {
        let t0 = (start + offset) * 1000;
        let mut ts = Vec::new();
        let mut status = Vec::new();
        let mut ip = Vec::new();
        let mut hdr = Vec::new();
        for i in 0..25i64 {
            ts.push(t0 + i * 1000);
            status.push(200i64);
            ip.push(format!("10.200.0.{i}"));
            hdr.push(100_000 + i * 100);

            ts.push(t0 + 30_000 + i * 1000);
            status.push(404i64);
            ip.push(format!("10.404.0.{i}"));
            hdr.push(1_000 + i * 10);
        }
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new(
                "timestamp",
                arrow_schema::DataType::Timestamp(
                    arrow_schema::TimeUnit::Millisecond,
                    Some("UTC".into()),
                ),
                true,
            ),
            arrow_schema::Field::new("status", arrow_schema::DataType::Int64, true),
            arrow_schema::Field::new("ip", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("req_header_bytes", arrow_schema::DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")) as ArrayRef,
                Arc::new(Int64Array::from(status)) as ArrayRef,
                Arc::new(StringArray::from(ip)) as ArrayRef,
                Arc::new(Int64Array::from(hdr)) as ArrayRef,
            ],
        )
        .unwrap();
        summary::write_summary(&[&batch], start + offset).unwrap()
    };

    let w1 = make_win(0);
    let w2 = make_win(300);
    let hour = merge(&[&w1, &w2], start, Unit::Hour).unwrap();
    let day = merge(&[&hour], start - start % DAY_S, Unit::Day).unwrap();
    for bytes in [hour, day] {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
            .unwrap()
            .build()
            .unwrap();
        let mut s200 = BTreeSet::new();
        let mut s404 = BTreeSet::new();
        let mut trunc = None;
        for part in reader {
            let b = part.unwrap();
            let bundle = crate::ingest::arrow::col::<StringArray>(&b, "bundle").unwrap();
            let field = crate::ingest::arrow::col::<StringArray>(&b, "field").unwrap();
            let value = crate::ingest::arrow::col::<StringArray>(&b, "value").unwrap();
            let t =
                crate::ingest::arrow::col::<arrow_array::BooleanArray>(&b, "truncated").unwrap();
            for r in 0..b.num_rows() {
                if bundle.value(r) == "filtered_sec" && field.value(r) == "status:header_ip" {
                    if value.value(r).starts_with(r#"["200","#) {
                        s200.insert(value.value(r).to_owned());
                    } else if value.value(r).starts_with(r#"["404","#) {
                        s404.insert(value.value(r).to_owned());
                    }
                } else if bundle.value(r) == "dim_totals"
                    && value.value(r) == "filtered_sec"
                    && field.value(r) == "status:header_ip"
                {
                    trunc = Some(t.is_valid(r) && t.value(r));
                }
            }
        }
        assert_eq!(s200.len(), summary::FILTERED_SEC_HEADER_IP_PER_STATUS);
        assert_eq!(s404.len(), summary::FILTERED_SEC_HEADER_IP_PER_STATUS);
        assert_eq!(trunc, Some(true));
        assert!(s200.contains(r#"["200","10.200.0.24"]"#));
        assert!(s404.contains(r#"["404","10.404.0.24"]"#));
        assert!(!s200.contains(r#"["200","10.200.0.0"]"#));
        assert!(!s404.contains(r#"["404","10.404.0.0"]"#));
    }
}

#[test]
fn quarter_sub_bundle_key_and_sub_views_marked_handle_edges_and_straddlers() {
    use crate::ingest::storage::Object;
    let day = 1_800_000_000 - 1_800_000_000 % 86_400;
    let h07 = day + 7 * 3600;
    let q1_start = h07 + 900;
    let mk_win = |a: i64, b: i64, tag: &str| Object {
        key: format!(
            "processed/summary/request/{}hour=07/summary={a}-{b}-{tag}-n5.parquet",
            day_dir(h07)
        ),
        size: 100,
        last_modified: Some("2027-01-15T07:30:00Z".into()),
    };
    let w_q0 = mk_win(h07, h07 + 300, "a");
    let w_straddle = mk_win(h07 + 840, h07 + 960, "s");
    let w_q1_a = mk_win(q1_start, q1_start + 300, "b");
    let w_q1_b = mk_win(q1_start + 300, q1_start + 600, "c");
    let w_q1_late = Object {
        key: format!(
            "processed/summary/request/{}hour=07/summary={}-{}-late-n5.parquet",
            day_dir(h07),
            q1_start + 600,
            q1_start + 900
        ),
        size: 100,
        last_modified: Some("2027-01-15T07:35:00Z".into()),
    };
    let q1_key = quarter_bundle_key(
        "processed/summary_bundle/request/",
        q1_start,
        &[w_q1_a.key.clone(), w_q1_b.key.clone()],
    );
    let parsed = parse_name(&q1_key).unwrap();
    assert_eq!(parsed.kind, NameKind::Sub);
    assert_eq!(parsed.unit, 7);
    assert_eq!(parsed.minute, Some(15));
    assert_eq!(parsed.count, 2);
    assert!(parse_name("processed/summary_bundle/request/year=2027/month=01/day=15/sub_bundle=07-10-c1-n1-h0000000000000000.parquet").is_none());
    assert!(parse_name("processed/summary_bundle/request/year=2027/month=01/day=15/sub_bundle=24-00-c1-n1-h0000000000000000.parquet").is_none());
    let sub_obj = Object {
        key: q1_key.clone(),
        size: 500,
        last_modified: Some("2027-01-15T07:31:00Z".into()),
    };
    let view = sub_views_marked(
        "summary=",
        7,
        &[
            w_q0.clone(),
            w_straddle.clone(),
            w_q1_a,
            w_q1_b,
            w_q1_late.clone(),
        ],
        &[sub_obj],
        day,
        h07 + 120,
        h07 + 3600,
    );
    assert_eq!(view.bundles, vec![(q1_start, q1_key)]);
    assert_eq!(view.windows, vec![w_q0.key, w_straddle.key, w_q1_late.key]);
}

#[test]
fn merge_deduplicates_sample_rows_even_under_sample_k() {
    let start = 1_800_000_000i64;
    let schema = convert::RequestSchema::new(Vec::new());
    let lines = [
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:01Z",
            "ip": "192.0.2.1",
            "url": "/dup",
            "ttfb": 0.05,
            "req_id": "same-req-id"
        })
        .to_string(),
        serde_json::json!({
            "timestamp": "2027-01-15T08:00:02Z",
            "ip": "192.0.2.2",
            "url": "/other",
            "ttfb": 0.06,
            "req_id": "other-req-id"
        })
        .to_string(),
    ]
    .join("\n");
    let gz = zstd::stream::encode_all(lines.as_bytes(), 1).unwrap();
    let converted = convert::convert_object_capped(&gz, 300, start, u64::MAX, &schema).unwrap();
    let batch = converted.windows.into_values().next().unwrap();
    let win = summary::write_summary(&[&batch], start).unwrap();
    let merged = merge(&[&win, &win], start, Unit::Hour).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(merged))
        .unwrap()
        .build()
        .unwrap();
    let mut keys = Vec::new();
    for rb in reader {
        let rb = rb.unwrap();
        let b = crate::ingest::arrow::col::<StringArray>(&rb, "bundle").unwrap();
        let sk = crate::ingest::arrow::col::<Int64Array>(&rb, "sample_key").unwrap();
        for i in 0..rb.num_rows() {
            if b.value(i) == "sample" {
                keys.push(sk.value(i));
            }
        }
    }
    assert_eq!(keys.len(), 2);
    assert_ne!(keys[0], keys[1]);
}

#[test]
fn bundle_write_uses_zstd_level_minus_one_losslessly() {
    use parquet::file::reader::ChunkReader;

    let base = 1_800_000_000;
    let w0 = rich_window(0);
    let w1 = rich_window(300);
    let h0 = merge(&[&w0, &w1], base, Unit::Hour).unwrap();
    let h1 = merge(&[&rich_window(HOUR_S)], base + HOUR_S, Unit::Hour).unwrap();
    let day_start = base - base.rem_euclid(DAY_S);
    let day = merge(&[&h0, &h1], day_start, Unit::Day).unwrap();

    for (label, fast_bytes) in [("hour", &h0), ("day", &day)] {
        let pq = bytes::Bytes::copy_from_slice(fast_bytes);
        let builder = ParquetRecordBatchReaderBuilder::try_new(pq.clone()).unwrap();
        let meta = builder.metadata().clone();
        let schema = builder.schema().clone();
        let kv: Vec<KeyValue> = meta
            .file_metadata()
            .key_value_metadata()
            .into_iter()
            .flatten()
            .filter(|kv| kv.key != "ARROW:schema")
            .cloned()
            .collect();

        let mut fast_batches = Vec::new();
        let mut level1 = convert::SummaryBatchWriter::try_new(schema.clone(), kv, false).unwrap();
        for rg in 0..meta.num_row_groups() {
            let rg_rows = meta.row_group(rg).num_rows() as usize;
            let rg_batches: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(pq.clone())
                .unwrap()
                .with_row_groups(vec![rg])
                .with_batch_size(rg_rows.max(1))
                .build()
                .unwrap()
                .map(|b| b.unwrap())
                .collect();
            for b in &rg_batches {
                level1.write_row_group(b).unwrap();
                fast_batches.push(b.clone());
            }
        }
        let level1_bytes = level1.finish().unwrap();

        let level1_batches: Vec<RecordBatch> =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(level1_bytes.clone()))
                .unwrap()
                .build()
                .unwrap()
                .map(|b| b.unwrap())
                .collect();
        let fast_all: Vec<RecordBatch> = ParquetRecordBatchReaderBuilder::try_new(pq.clone())
            .unwrap()
            .build()
            .unwrap()
            .map(|b| b.unwrap())
            .collect();
        assert_eq!(fast_all.len(), level1_batches.len(), "{label}");
        for (a, b) in fast_all.iter().zip(&level1_batches) {
            assert_eq!(a.columns(), b.columns(), "{label}");
        }
        assert!(!fast_batches.is_empty(), "{label}");

        let mut differs_from_one = false;
        let mut frames = 0usize;
        for group in meta.row_groups() {
            for column in group.columns() {
                let start = column
                    .dictionary_page_offset()
                    .unwrap_or(column.data_page_offset()) as u64;
                let chunk = pq
                    .get_bytes(start, column.compressed_size() as usize)
                    .unwrap();
                let mut at = 0;
                while at + 4 <= chunk.len() {
                    if chunk[at..at + 4] != [0x28, 0xb5, 0x2f, 0xfd] {
                        at += 1;
                        continue;
                    }
                    let len = zstd::zstd_safe::find_frame_compressed_size(&chunk[at..]).unwrap();
                    let frame = &chunk[at..at + len];
                    let raw = zstd::stream::decode_all(frame).unwrap();
                    let one = zstd::bulk::compress(&raw, 1).unwrap();
                    differs_from_one |= one != frame;
                    frames += 1;
                    at += len;
                }
            }
        }
        assert!(frames > 0, "{label}");
        assert!(differs_from_one, "{label} frames matched level 1");
    }
}

#[test]
fn day_defer_hist_repack_keeps_cell_h_until_memory_pressure_and_matches_packed_output() {
    let base = 1_800_000_000;
    let h0 = merge(&[&rich_window(0)], base, Unit::Hour).unwrap();
    let h1 = merge(&[&rich_window(HOUR_S)], base + HOUR_S, Unit::Hour).unwrap();
    let day_start = base - base.rem_euclid(DAY_S);
    let dims_idx = group_index("dims").unwrap();

    let mut day = Acc::new(Unit::Day);
    day.fold(h0.clone(), 1).unwrap();
    day.prune();
    let packed = day.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();

    let mut deferred = Acc::decode_packed_partial(packed.clone(), Unit::Day).unwrap();
    deferred.set_hist_repack_mode(true, false);
    deferred.fold(h1.clone(), 1).unwrap();
    deferred.prune();
    assert!(deferred.groups[dims_idx]
        .values()
        .flat_map(|g| g.values.untimed().values())
        .flatten()
        .any(|cell| matches!(cell, Cell::H(_))));

    let mut pressured = Acc::decode_packed_partial(packed, Unit::Day).unwrap();
    pressured.set_hist_repack_mode(false, true);
    pressured.fold(h1.clone(), 1).unwrap();
    assert!(
        pressured.groups[dims_idx]
            .values()
            .flat_map(|g| g.values.untimed().values())
            .flatten()
            .any(|cell| matches!(cell, Cell::H(_))),
        "fold must keep merged histograms unpacked until prune repacks once"
    );
    pressured.prune();
    assert!(!pressured.groups[dims_idx]
        .values()
        .flat_map(|g| g.values.untimed().values())
        .flatten()
        .any(|cell| matches!(cell, Cell::H(_))));

    deferred.set_hist_repack_mode(false, true);
    deferred.prune();
    assert!(!deferred.groups[dims_idx]
        .values()
        .flat_map(|g| g.values.untimed().values())
        .flatten()
        .any(|cell| matches!(cell, Cell::H(_))));

    let expected = merge(&[&h0, &h1], day_start, Unit::Day).unwrap();
    assert_eq!(
        deferred.write(day_start, Some(Unit::Day), "day").unwrap(),
        expected
    );
    assert_eq!(
        pressured.write(day_start, Some(Unit::Day), "day").unwrap(),
        expected
    );
}

#[test]
fn resumed_partial_with_prior_work_seeds_fold_ms_from_decode() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 4));
    let day_start = TreeHour::START - TreeHour::START.rem_euclid(DAY_S);
    let day_folder = "processed/summary_bundles/day=1800000000/";
    let names = names(&hour.sources[..2]);
    let fp = partial_fp(&Acc::layout(), names);
    let linear = format!("{day_folder}partial=c2-n2-h{fp:016x}.parquet");
    let mut acc = Acc::fresh(Unit::Day);
    for _ in 0..2 {
        acc.fold(window(0, false), 1).unwrap();
    }
    let mut objects = acc.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();
    let body = objects.pop().unwrap();
    hour.rt.objects.borrow_mut().insert(linear.clone(), body);
    // decode_ms=180 leaves vcpu_seen=180 (< DAY_VCPU_STOP_MS=350), while 180 + 180 >= 350.
    hour.rt.read_ms.set(180);
    hour.rt.remaining.set(32);
    hour.rt.vcpu.set(0);
    let service = serde_json::from_value(serde_json::json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0,
        "updated_at": 0, "config_version": 1, "logging_enabled": true,
        "logging_endpoint_name": "e", "log_period": 120, "sample_rate": 1,
        "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
        "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
        "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
        "owner": "o", "bucket_adopted": false, "bucket_checked": false,
        "last_activated_version": null, "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();
    let store = Store {
        runtime: &hour.rt,
        service: &service,
        access_key: "ak".into(),
        secret_key: "sk".into(),
        started: std::time::Instant::now(),
        vcpu_start: 0,
    };
    let mut ctx = Ctx {
        store: &store,
        cdn_key: "cdn",
        reserve: hour.rt.reserve.get(),
        windows: "processed/summary/request/".into(),
        bundles: "processed/summary_bundles/".into(),
        marker: "summary=",
        now: 1_800_004_000,
        present: HashMap::new(),
        prefetched_lists: HashMap::new(),
        report: BundleReport {
            bytes_written: 1,
            ..BundleReport::default()
        },
        catalog: crate::ingest::catalog::Head::default(),
        catalog_day_cache: HashMap::new(),
        publication: None,
        referenced: None,
        vcpu_seen: 0,
        entry_vcpu_ms: 0,
    };
    let final_key = day_bundle_key("processed/summary_bundles/", day_start, &hour.sources);
    let step = ctx
        .build::<Acc>(
            Job {
                sources: hour.sources.clone(),
                partials: vec![linear],
                final_key: Some(&final_key),
                folder: day_folder.into(),
                start: day_start,
                unit: Unit::Day,
                coverage: None,
            },
            None,
        )
        .unwrap();
    assert!(matches!(step, Step::Pending));
    assert_eq!(ctx.report.stopped, Some("vcpu"));
    assert!(
        ctx.report
            .stop_detail
            .as_deref()
            .is_some_and(|d| d.starts_with("day:resumed=2/4:done=2:decode_ms=180:")),
        "unexpected stop_detail: {:?}",
        ctx.report.stop_detail
    );
}

#[test]
fn dirty_tracked_prune_matches_full_prune_and_skips_untouched_collections() {
    fn write_source(build: impl FnOnce(&mut Out)) -> Vec<u8> {
        let mut out = Out::new();
        build(&mut out);
        let batch = out.finish_batch().unwrap();
        let writer = crate::ingest::convert::SummaryBatchWriter::try_new_with_zstd_level(
            summary::schema(),
            vec![KeyValue::new("flp_summary".into(), "4".to_string())],
            false,
            -1,
        );
        let mut writer = writer.unwrap();
        writer.write_row_group(&batch).unwrap();
        writer.finish().unwrap()
    }

    fn force_all_unpruned(acc: &mut Acc) {
        for f in acc.fields.values_mut() {
            f.pruned = false;
            f.sketches_pruned = false;
        }
        acc.sessions_pruned = false;
        acc.sample_pruned = false;
        for group in &mut acc.groups {
            for g in group.values_mut() {
                g.pruned = false;
            }
        }
        for p in acc.pivots.values_mut() {
            p.pruned = false;
            for s in p.values.values_mut() {
                for sf in s.fields.values_mut() {
                    sf.pruned = false;
                }
            }
        }
    }

    let start = 1_800_000_000i64;
    let bucket = start * 1000;
    let sketch = |seed: u64| {
        let mut h = Hll::default();
        h.add_hash(seed);
        h.to_bytes()
    };

    let src1 = write_source(|out| {
        for i in 0..(summary::TOP_K + 20) {
            let v = format!("/u/{i:04}");
            let count = (summary::TOP_K + 30 - i) as f64;
            out.push(&[
                (C::Bundle, V::S("all_fields")),
                (C::FieldName, V::S("tls_ciphers_sha")),
                (C::Value, V::S(&v)),
                (C::Count, V::F(count)),
            ]);
            if i < summary::IP_TOP_K + 10 {
                let blob = sketch(i as u64);
                out.push(&[
                    (C::Bundle, V::S("all_fields_ip")),
                    (C::FieldName, V::S("tls_ciphers_sha")),
                    (C::Value, V::S(&v)),
                    (C::Count, V::F(1.0)),
                    (C::IpSketch, V::Bin(&blob)),
                ]);
            }
        }
        for i in 0..5 {
            let v = format!("{}", 200 + i);
            out.push(&[
                (C::Bundle, V::S("all_fields")),
                (C::FieldName, V::S("status")),
                (C::Value, V::S(&v)),
                (C::Count, V::F(10.0)),
            ]);
        }
        for i in 0..(summary::SESSION_K + 5) {
            let ip = format!("192.0.2.{}.{i}", i % 256);
            out.push(&[
                (C::Bundle, V::S("sessions")),
                (C::Ip, V::S(&ip)),
                (C::FirstTs, V::I(bucket + i as i64)),
                (C::LastTs, V::I(bucket + i as i64)),
                (C::ReqCount, V::F((summary::SESSION_K + 10 - i) as f64)),
            ]);
        }
        for i in 0..(summary::SAMPLE_K + 5) {
            out.push(&[
                (C::Bundle, V::S("sample")),
                (C::SampleKey, V::I((i % (summary::SAMPLE_K + 3)) as i64)),
                (C::Bucket, V::I(bucket + i as i64)),
            ]);
        }
        out.push(&[
            (C::Bundle, V::S("dims")),
            (C::FieldName, V::S("country")),
            (C::Value, V::S("US")),
            (C::Requests, V::F(50.0)),
        ]);
        for i in 0..(summary::PIVOT_K + 3) {
            let pv = format!("{}", 200 + i);
            out.push(&[
                (C::Bundle, V::S("slice_overview")),
                (C::Pivot, V::S("status")),
                (C::PivotValue, V::S(&pv)),
                (C::Requests, V::F((summary::PIVOT_K + 10 - i) as f64)),
            ]);
            out.push(&[
                (C::Bundle, V::S("slice_fields")),
                (C::Pivot, V::S("status")),
                (C::PivotValue, V::S(&pv)),
                (C::FieldName, V::S("url")),
                (C::Value, V::S("/a")),
                (C::Count, V::F(1.0)),
            ]);
        }
    });
    // Batch 2 touches only `status` via `all_fields` (no sketches, sessions, sample, groups, pivots).
    let src2 = write_source(|out| {
        for i in 0..(summary::TOP_K + 5) {
            let v = format!("s{i:04}");
            out.push(&[
                (C::Bundle, V::S("all_fields")),
                (C::FieldName, V::S("status")),
                (C::Value, V::S(&v)),
                (C::Count, V::F((summary::TOP_K + 10 - i) as f64)),
            ]);
        }
    });
    // Batch 3 introduces a new `url` sketch past IP_TOP_K, new sample rows, sessions, and a pivot slice.
    let src3 = write_source(|out| {
        let blob = sketch(99_999);
        out.push(&[
            (C::Bundle, V::S("all_fields_ip")),
            (C::FieldName, V::S("tls_ciphers_sha")),
            (C::Value, V::S("/u/0000")),
            (C::Count, V::F(500.0)),
            (C::IpSketch, V::Bin(&blob)),
        ]);
        let blob2 = sketch(100_001);
        out.push(&[
            (C::Bundle, V::S("all_fields_ip")),
            (C::FieldName, V::S("tls_ciphers_sha")),
            (C::Value, V::S("/u/new_sketched")),
            (C::Count, V::F(999_999.0)),
            (C::IpSketch, V::Bin(&blob2)),
        ]);
        out.push(&[
            (C::Bundle, V::S("all_fields")),
            (C::FieldName, V::S("tls_ciphers_sha")),
            (C::Value, V::S("/u/new_sketched")),
            (C::Count, V::F(999_999.0)),
        ]);
        out.push(&[
            (C::Bundle, V::S("sample")),
            (C::SampleKey, V::I(0)),
            (C::Bucket, V::I(bucket - 10)),
        ]);
        out.push(&[
            (C::Bundle, V::S("sessions")),
            (C::Ip, V::S("198.51.100.1")),
            (C::FirstTs, V::I(bucket)),
            (C::LastTs, V::I(bucket)),
            (C::ReqCount, V::F(999_999.0)),
        ]);
        out.push(&[
            (C::Bundle, V::S("slice_overview")),
            (C::Pivot, V::S("status")),
            (C::PivotValue, V::S("999")),
            (C::Requests, V::F(999_999.0)),
        ]);
    });

    let dims_idx = group_index("dims").unwrap();
    let mut tracked = Acc::new(Unit::Hour);
    let mut reference = Acc::new(Unit::Hour);

    tracked.fold(src1.clone(), 1).unwrap();
    tracked.prune();
    reference.fold(src1, 1).unwrap();
    force_all_unpruned(&mut reference);
    reference.prune();

    assert!(
        tracked.fields["tls_ciphers_sha"].pruned
            && tracked.fields["tls_ciphers_sha"].sketches_pruned
    );
    assert_eq!(
        tracked.fields["tls_ciphers_sha"].values.len(),
        summary::TOP_K
    );
    assert_eq!(
        tracked.fields["tls_ciphers_sha"]
            .values
            .values()
            .filter(|v| v.sketch.is_some())
            .count(),
        summary::IP_TOP_K
    );
    assert!(tracked.fields["status"].pruned && tracked.fields["status"].sketches_pruned);
    assert!(tracked.sessions_pruned && tracked.sample_pruned);
    assert!(tracked.groups[dims_idx]["country"].pruned);
    assert!(tracked.pivots["status"].pruned);

    tracked.fold(src2.clone(), 1).unwrap();
    assert!(!tracked.fields["status"].pruned);
    assert!(tracked.fields["status"].sketches_pruned);
    assert!(
        tracked.fields["tls_ciphers_sha"].pruned
            && tracked.fields["tls_ciphers_sha"].sketches_pruned
    );
    assert!(tracked.sessions_pruned && tracked.sample_pruned);
    assert!(tracked.groups[dims_idx]["country"].pruned);
    assert!(tracked.pivots["status"].pruned);
    tracked.prune();
    reference.fold(src2, 1).unwrap();
    force_all_unpruned(&mut reference);
    reference.prune();

    tracked.fold(src3.clone(), 1).unwrap();
    assert!(
        !tracked.fields["tls_ciphers_sha"].pruned
            && !tracked.fields["tls_ciphers_sha"].sketches_pruned
    );
    assert!(!tracked.sessions_pruned && !tracked.sample_pruned);
    assert!(!tracked.pivots["status"].pruned);
    assert!(tracked.groups[dims_idx]["country"].pruned);
    tracked.prune();
    assert_eq!(
        tracked.fields["tls_ciphers_sha"]
            .values
            .values()
            .filter(|v| v.sketch.is_some())
            .count(),
        summary::IP_TOP_K
    );
    reference.fold(src3, 1).unwrap();
    force_all_unpruned(&mut reference);
    reference.prune();

    // Also confirm absorb_packed clears dirty flags for merged sections.
    let mut extra = Acc::new(Unit::Hour);
    extra
        .fold(
            write_source(|out| {
                let blob = sketch(123_456);
                out.push(&[
                    (C::Bundle, V::S("all_fields_ip")),
                    (C::FieldName, V::S("tls_ciphers_sha")),
                    (C::Value, V::S("/u/from_packed")),
                    (C::Count, V::F(1_000_000.0)),
                    (C::IpSketch, V::Bin(&blob)),
                ]);
                out.push(&[
                    (C::Bundle, V::S("all_fields")),
                    (C::FieldName, V::S("tls_ciphers_sha")),
                    (C::Value, V::S("/u/from_packed")),
                    (C::Count, V::F(1_000_000.0)),
                ]);
                out.push(&[
                    (C::Bundle, V::S("sample")),
                    (C::SampleKey, V::I(1)),
                    (C::Bucket, V::I(bucket - 20)),
                ]);
            }),
            1,
        )
        .unwrap();
    let packed = extra.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();
    tracked.absorb_packed(packed.clone()).unwrap();
    assert!(
        !tracked.fields["tls_ciphers_sha"].pruned
            && !tracked.fields["tls_ciphers_sha"].sketches_pruned
    );
    assert!(!tracked.sample_pruned);
    assert!(tracked.groups[dims_idx]["country"].pruned);
    tracked.prune();
    assert_eq!(
        tracked.fields["tls_ciphers_sha"]
            .values
            .values()
            .filter(|v| v.sketch.is_some())
            .count(),
        summary::IP_TOP_K
    );
    reference.absorb_packed(packed).unwrap();
    force_all_unpruned(&mut reference);
    reference.prune();

    assert_eq!(
        tracked.write(start, Some(Unit::Hour), "hour").unwrap(),
        reference.write(start, Some(Unit::Hour), "hour").unwrap()
    );
}

#[test]
fn linear_final_write_defers_after_heavy_fold_below_final_fold_stop() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 2));
    // Two folds of 150 ms end at 300 ms: below FINAL_FOLD_VCPU_STOP_MS (450) so the final
    // source folds, yet >= FINAL_WRITE_VCPU_STOP_MS (250) so acc.finish() defers to next pass.
    const { assert!(FINAL_WRITE_VCPU_STOP_MS <= 300 && 300 < FINAL_FOLD_VCPU_STOP_MS) };
    hour.rt.read_ms.set(150);
    let (step, report) = hour.pass(32, &BTreeMap::new());
    assert!(matches!(step, Step::Pending));
    assert_eq!(report.stopped, Some("vcpu"));
    assert_eq!(report.partials, 1);
    assert_eq!(report.hours, 0);
    assert!(
        !hour.rt.objects.borrow().contains_key(&hour.final_key),
        "acc.finish() must defer when fold vCPU already reached FINAL_WRITE_VCPU_STOP_MS"
    );
    hour.rt.read_ms.set(50);
    let (bundle, passes) = hour.bundle(32);
    assert_eq!(passes, 1);
    assert_eq!(bundle, hour.one_fold());
}

#[test]
fn tree_single_final_node_defers_instead_of_stacking_on_prior_work() {
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), SUB_BUNDLE_MIN));
    hour.fold_level_0();
    // Merge level-0 nodes into one level-1 node covering the full hour.
    hour.rt.read_ms.set(0);
    let service = serde_json::from_value(serde_json::json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0,
        "updated_at": 0, "config_version": 1, "logging_enabled": true,
        "logging_endpoint_name": "e", "log_period": 120, "sample_rate": 1,
        "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
        "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
        "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
        "owner": "o", "bucket_adopted": false, "bucket_checked": false,
        "last_activated_version": null, "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();
    let mut node_acc = Acc::fresh(Unit::Hour);
    for key in hour.rt.partials() {
        let obj = hour.rt.objects.borrow().get(&key).unwrap().clone();
        node_acc.absorb_packed(vec![obj]).unwrap();
    }
    let level1_key = sub_bundle_key(
        TREE_FOLDER,
        1,
        0,
        SUB_BUNDLE_MIN,
        hour.sources.iter().map(|k| name_rows(k)).sum(),
        partial_fp(&Acc::layout(), names(&hour.sources)),
    );
    let mut objs = node_acc.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();
    assert_eq!(objs.len(), 1);
    hour.rt
        .objects
        .borrow_mut()
        .insert(level1_key.clone(), objs.pop().unwrap());

    let run_pass = |reserve: u32, bytes_written: u64| {
        hour.rt.remaining.set(32);
        hour.rt.vcpu.set(0);
        hour.rt.read_ms.set(TREE_FINISH_VCPU_STOP_MS);
        let store = Store {
            runtime: &hour.rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "cdn",
            reserve,
            windows: "processed/summary/request/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_004_000,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport {
                bytes_written,
                ..BundleReport::default()
            },
            catalog: crate::ingest::catalog::Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let step = ctx
            .build::<Acc>(
                Job {
                    sources: hour.sources.clone(),
                    partials: hour.rt.partials(),
                    final_key: Some(&hour.final_key),
                    folder: TREE_FOLDER.into(),
                    start: TreeHour::START,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
            )
            .unwrap();
        (step, ctx.report)
    };

    // Inline stage pass must defer without rewriting the node or running acc.finish().
    let before_partials = hour.rt.partials();
    let (stage_step, stage_rep) = run_pass(STAGE_CALL_RESERVE, 0);
    assert!(matches!(stage_step, Step::Pending));
    assert_eq!(stage_rep.stopped, Some("vcpu"));
    assert!(stage_rep.more_pending);
    assert_eq!(hour.rt.partials(), before_partials);
    assert!(!hour.rt.objects.borrow().contains_key(&hour.final_key));

    // Worker pass with prior work must also defer cleanly.
    let (prior_step, prior_rep) = run_pass(WORKER_CALL_RESERVE, 1);
    assert!(matches!(prior_step, Step::Pending));
    assert_eq!(prior_rep.stopped, Some("vcpu"));
    assert!(prior_rep.more_pending);
    assert_eq!(hour.rt.partials(), before_partials);
    assert!(!hour.rt.objects.borrow().contains_key(&hour.final_key));

    // Fresh worker pass finishes the single node to avoid livelock.
    let (done_step, _) = run_pass(WORKER_CALL_RESERVE, 0);
    assert!(matches!(done_step, Step::Done));
    assert_eq!(
        hour.rt.objects.borrow().get(&hour.final_key).unwrap(),
        &hour.one_fold()
    );
}

#[test]
fn partial_drop_keeps_its_own_threshold_above_final_write_stops() {
    let service: crate::admin::Service = serde_json::from_value(serde_json::json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0,
        "updated_at": 0, "config_version": 1, "logging_enabled": true,
        "logging_endpoint_name": "e", "log_period": 120, "sample_rate": 1,
        "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
        "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
        "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
        "owner": "o", "bucket_adopted": false, "bucket_checked": false,
        "last_activated_version": null, "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();

    let run_closed = |unit: Unit, count: usize, covered: usize, read_ms: u64| {
        let hour = TreeHour::new(std::iter::repeat_n(window(0, false), count));
        let folder = if unit == Unit::Day {
            "processed/summary_bundles/day=1800000000/"
        } else {
            TREE_FOLDER
        };
        let fp = partial_fp(&Acc::layout(), names(&hour.sources[..covered]));
        let linear = format!("{folder}partial=c{covered}-n{covered}-h{fp:016x}.parquet");
        let mut acc = Acc::fresh(unit);
        for _ in 0..covered {
            acc.fold(window(0, false), 1).unwrap();
        }
        let mut objects = acc.encode_packed_owned(PARTIAL_PART_LIMIT).unwrap();
        hour.rt
            .objects
            .borrow_mut()
            .insert(linear.clone(), objects.pop().unwrap());
        hour.rt.remaining.set(32);
        hour.rt.vcpu.set(0);
        hour.rt.read_ms.set(read_ms);
        let store = Store {
            runtime: &hour.rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "cdn",
            reserve: WORKER_CALL_RESERVE,
            windows: "processed/summary/request/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_004_000,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: crate::ingest::catalog::Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let step = ctx
            .build_with_sizes::<Acc>(
                Job {
                    sources: hour.sources.clone(),
                    partials: hour.rt.partials(),
                    final_key: Some(&hour.final_key),
                    folder: folder.into(),
                    start: TreeHour::START,
                    unit,
                    coverage: None,
                },
                None,
                &BTreeMap::new(),
            )
            .unwrap();
        let kept = hour.rt.objects.borrow().contains_key(&linear);
        (step, ctx.report, kept)
    };

    let (step, rep, kept) = run_closed(Unit::Hour, SUB_BUNDLE_MIN, 20, FINAL_WRITE_VCPU_STOP_MS);
    assert!(matches!(step, Step::Pending));
    assert_eq!(rep.stopped, Some("vcpu"));
    assert_eq!(rep.discarded, 0);
    assert!(
        kept,
        "closed-hour partial must not drop at FINAL_WRITE_VCPU_STOP_MS"
    );

    let (step, rep, kept) = run_closed(Unit::Hour, SUB_BUNDLE_MIN, 20, PARTIAL_CAP_DROP_VCPU_MS);
    assert!(matches!(step, Step::Pending));
    assert_eq!(rep.stopped, Some("vcpu"));
    assert_eq!(rep.discarded, 1);
    assert!(
        !kept,
        "closed-hour partial must drop at PARTIAL_CAP_DROP_VCPU_MS"
    );

    let (step, rep, kept) = run_closed(Unit::Day, DAY_SUB_BUNDLE_MIN, 5, DAY_WRITE_VCPU_STOP_MS);
    assert!(matches!(step, Step::Pending));
    assert_eq!(rep.stopped, Some("vcpu"));
    assert_eq!(rep.discarded, 0);
    assert!(
        kept,
        "closed-day partial must not drop at DAY_WRITE_VCPU_STOP_MS"
    );

    let (step, rep, kept) = run_closed(Unit::Day, DAY_SUB_BUNDLE_MIN, 5, DAY_PARTIAL_DROP_VCPU_MS);
    assert!(matches!(step, Step::Pending));
    assert_eq!(rep.stopped, Some("vcpu"));
    assert_eq!(rep.discarded, 1);
    assert!(
        !kept,
        "closed-day partial must drop at DAY_PARTIAL_DROP_VCPU_MS"
    );
}

#[test]
fn open_combined_write_defers_finish_while_zero_fold_publishes() {
    let service: crate::admin::Service = serde_json::from_value(serde_json::json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0,
        "updated_at": 0, "config_version": 1, "logging_enabled": true,
        "logging_endpoint_name": "e", "log_period": 120, "sample_rate": 1,
        "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
        "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
        "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
        "owner": "o", "bucket_adopted": false, "bucket_checked": false,
        "last_activated_version": null, "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), OPEN_BUNDLE_MIN));
    let mut state = State::default();
    let run_open = |state: &mut State, entry_vcpu_ms: u64, read_ms: u64| {
        hour.rt.remaining.set(32);
        hour.rt.vcpu.set(entry_vcpu_ms);
        hour.rt.read_ms.set(read_ms);
        let store = Store {
            runtime: &hour.rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "cdn",
            reserve: WORKER_CALL_RESERVE,
            windows: "processed/summary/request/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_004_000,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport::default(),
            catalog: crate::ingest::catalog::Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms,
        };
        let step = ctx
            .build_with_sizes::<Acc>(
                Job {
                    sources: hour.sources.clone(),
                    partials: hour.rt.partials(),
                    final_key: None,
                    folder: TREE_FOLDER.into(),
                    start: TreeHour::START,
                    unit: Unit::Hour,
                    coverage: None,
                },
                Some(Open {
                    state,
                    covered: 0,
                    settled: TreeHour::START + (OPEN_BUNDLE_MIN as i64) * 60,
                    cached_partials: true,
                }),
                &BTreeMap::new(),
            )
            .unwrap();
        (step, ctx.report)
    };

    // Folding turn landing between OPEN_COMBINED_WRITE_VCPU_STOP_MS and OPEN_WRITE_VCPU_STOP_MS
    // writes the partial and defers acc.finish() onto a zero-fold turn.
    let (step1, rep1) = run_open(&mut state, OPEN_COMBINED_WRITE_VCPU_STOP_MS, 10);
    assert!(matches!(step1, Step::Pending));
    assert_eq!(rep1.partials, 1);
    assert_eq!(rep1.stopped, Some("vcpu"));
    assert!(state.open_bundles.is_empty());
    assert_eq!(hour.rt.partials().len(), 1);

    // Zero-fold re-decode turn between OPEN_COMBINED_WRITE_VCPU_STOP_MS and
    // OPEN_WRITE_VCPU_STOP_MS still publishes open_bundle= so open hours never starve.
    let zero_fold_read_ms = (OPEN_COMBINED_WRITE_VCPU_STOP_MS + OPEN_WRITE_VCPU_STOP_MS) / 2;
    const {
        assert!(
            OPEN_COMBINED_WRITE_VCPU_STOP_MS < OPEN_WRITE_VCPU_STOP_MS
                && (OPEN_COMBINED_WRITE_VCPU_STOP_MS + OPEN_WRITE_VCPU_STOP_MS) / 2
                    < OPEN_WRITE_VCPU_STOP_MS
        );
    }
    let (step2, rep2) = run_open(&mut state, 0, zero_fold_read_ms);
    assert!(matches!(step2, Step::Done));
    assert_eq!(rep2.partials, 0);
    assert!(state.open_bundles.contains_key(&TreeHour::START));
    assert_eq!(
        hour.rt.objects.borrow()[&state.open_bundles[&TreeHour::START]],
        hour.one_fold()
    );
}

#[test]
fn tree_pairing_respects_hard_vcpu_ceiling_when_prior_spent() {
    let service: crate::admin::Service = serde_json::from_value(serde_json::json!({
        "service_id": "svc", "name": "n", "status": "active", "created_at": 0,
        "updated_at": 0, "config_version": 1, "logging_enabled": true,
        "logging_endpoint_name": "e", "log_period": 120, "sample_rate": 1,
        "edge_only": false, "custom_condition": "",
        "fos_bucket": "fos-abcdefghijklmnopqrst12-logs", "fos_prefix": "",
        "fos_region": "us-east-1", "fos_endpoint": "x", "log_fields": [], "field_limits": {},
        "fastly_token_ref": "t", "fos_access_key_ref": "ak", "fos_secret_key_ref": "sk",
        "owner": "o", "bucket_adopted": false, "bucket_checked": false,
        "last_activated_version": null, "last_reconcile": null, "pending_job_id": null
    }))
    .unwrap();
    let hour = TreeHour::new(std::iter::repeat_n(window(0, false), 8 * SUB_CHUNK));
    hour.fold_level_0();
    let run_tree = |reserve: u32, bytes_written: u64, read_ms: u64| {
        hour.rt.remaining.set(32);
        hour.rt.vcpu.set(0);
        hour.rt.read_ms.set(read_ms);
        let store = Store {
            runtime: &hour.rt,
            service: &service,
            access_key: "ak".into(),
            secret_key: "sk".into(),
            started: std::time::Instant::now(),
            vcpu_start: 0,
        };
        let mut ctx = Ctx {
            store: &store,
            cdn_key: "cdn",
            reserve,
            windows: "processed/summary/request/".into(),
            bundles: "processed/summary_bundles/".into(),
            marker: "summary=",
            now: 1_800_004_000,
            present: HashMap::new(),
            prefetched_lists: HashMap::new(),
            report: BundleReport {
                bytes_written,
                ..BundleReport::default()
            },
            catalog: crate::ingest::catalog::Head::default(),
            catalog_day_cache: HashMap::new(),
            publication: None,
            referenced: None,
            vcpu_seen: 0,
            entry_vcpu_ms: 0,
        };
        let step = ctx
            .build_with_sizes::<Acc>(
                Job {
                    sources: hour.sources.clone(),
                    partials: hour.rt.partials(),
                    final_key: Some(&hour.final_key),
                    folder: TREE_FOLDER.into(),
                    start: TreeHour::START,
                    unit: Unit::Hour,
                    coverage: None,
                },
                None,
                &BTreeMap::new(),
            )
            .unwrap();
        (step, ctx.report)
    };

    // With stage reserve (200ms) and 200ms per node read: vcpu after node 0 is 400ms, so
    // vcpu + fold_ms = 600ms >= PAIRING_VCPU_STOP_MS (550ms) — must not bypass stop.
    let before = hour.rt.partials();
    let (stage_step, stage_rep) = run_tree(STAGE_CALL_RESERVE, 0, 200);
    assert!(matches!(stage_step, Step::Pending));
    assert_eq!(stage_rep.stopped, Some("vcpu"));
    assert!(stage_rep.more_pending);
    assert_eq!(hour.rt.partials(), before);

    // Same on a worker turn that already performed prior work.
    let (prior_step, prior_rep) = run_tree(WORKER_CALL_RESERVE, 1, 300);
    assert!(matches!(prior_step, Step::Pending));
    assert_eq!(prior_rep.stopped, Some("vcpu"));
    assert!(prior_rep.more_pending);
    assert_eq!(hour.rt.partials(), before);

    // Fresh worker turn retries and advances past level 0.
    let (fresh_step, fresh_rep) = run_tree(WORKER_CALL_RESERVE, 0, 300);
    assert!(matches!(fresh_step, Step::Pending));
    assert!(fresh_rep.partials >= 1);
    assert!(hour
        .rt
        .partials()
        .iter()
        .any(|k| k.contains("partial=sub-L1-")));
}

#[test]
fn counting_zstd_writer_batches_primitives_across_buffer_boundary() {
    let mut expected = Vec::new();
    let mut writer = CountingZstdWriter::new(PARTIAL_PART_LIMIT).unwrap();
    expected.put(PARTIAL_MAGIC).unwrap();
    writer.put(PARTIAL_MAGIC).unwrap();
    // Span > 2x the 128 KiB internal buffer using mixed primitive writes and a large slice.
    for i in 0..20_000u32 {
        expected.put_u8((i & 0xff) as u8).unwrap();
        writer.put_u8((i & 0xff) as u8).unwrap();
        expected.put_u32(i).unwrap();
        writer.put_u32(i).unwrap();
        expected.put_u64(u64::from(i) * 17).unwrap();
        writer.put_u64(u64::from(i) * 17).unwrap();
        expected.put_i64(-(i as i64)).unwrap();
        writer.put_i64(-(i as i64)).unwrap();
        expected.put_f64(f64::from(i) * 0.25).unwrap();
        writer.put_f64(f64::from(i) * 0.25).unwrap();
    }
    let big = vec![0xabu8; 192 * 1024];
    expected.put(&big).unwrap();
    writer.put(&big).unwrap();
    expected.put_u8(0x7f).unwrap();
    writer.put_u8(0x7f).unwrap();

    let objects = writer.finish_split().unwrap();
    assert_eq!(objects.len(), 1);
    assert!(objects[0].capacity() <= PARTIAL_PART_LIMIT);
    assert!(objects[0].capacity() < PARTIAL_PART_LIMIT);
    assert_eq!(unpack_partial(&objects).unwrap(), expected);
}
