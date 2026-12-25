"""Unit tests for high-scale capture contract (empty string vs omitted/null)."""

from __future__ import annotations

import pytest

from backend.high_scale.archive.clickhouse_batch import (
    _DOMAIN_COLUMNS,
    HighScaleBatch,
    _extract_custom_fields,
    _rows_for_domain,
)
from backend.high_scale.capture import captured_fields, captured_sources, covers
from backend.high_scale.insights.batches import (
    _build_ip_abuse,
    _build_ip_abuse_candidates,
    _build_ip_abuse_legacy_referer,
)
from backend.high_scale.insights.sql_queries import DETECTIONS, _base_sql
from backend.high_scale.origin import build_origin_projection_rows


@pytest.mark.no_postgres
def test_origin_projection_preserves_uncaptured_minutes_and_sparse_source_keys() -> None:
    timestamp = "2026-12-10T00:00:00Z"
    event = {"timestamp": timestamp, "ottfb": 0, "ottlb": 0}
    projection = build_origin_projection_rows(
        (
            event,
            {**event, "ottfb": None, "ottlb": ""},
            {"timestamp": "2026-12-10T00:01:00Z"},
            {"timestamp": "2026-12-10T00:02:00Z", "ottfb": 3},
            {"timestamp": "2026-12-10T00:02:10Z"},
        )
    )
    assert len(projection.summary_rows) == 3
    observed, disabled, mixed = projection.summary_rows
    assert observed["requests"] == 1 and observed["latency_p50_us"] == 0
    assert disabled["requests"] == 0 and mixed["requests"] == 1
    assert covers(observed["capture_v1"], "ottfb", "ottlb")
    assert disabled["capture_v1"] == mixed["capture_v1"] == 0


@pytest.mark.no_postgres
def test_extract_custom_fields_preserves_top_level_empty_string_and_excludes_none() -> None:
    captured_empty = _extract_custom_fields({"referer": ""})
    assert "referer" in captured_empty
    assert captured_empty["referer"] == ""

    captured_null = _extract_custom_fields({"referer": None})
    assert "referer" not in captured_null

    omitted = _extract_custom_fields({"url": "/catalog/items/123"})
    assert "referer" not in omitted


@pytest.mark.no_postgres
def test_extract_custom_fields_preserves_top_level_null_insight_fields_and_bitmask() -> None:
    from backend.high_scale.capture import capture_masks, insight_capture_mask

    row = {"url": "/ok", "hits": None, "age": None, "oretries": None, "metro": None}
    stored = _extract_custom_fields(row)
    for field in ("hits", "age", "oretries", "metro"):
        assert stored[field] == ""
    expected_mask = insight_capture_mask(("hits", "age", "oretries", "metro"))
    assert (int(stored["_fla_insight_capture_v1"]) & expected_mask) == expected_mask

    # Parquet replay padding (absent from raw_json) must not invent capture bits or empty map entries.
    replay = {
        "_record_kind": "event",
        "raw_json": '{"url":"/ok"}',
        "url": "/ok",
        "hits": None,
        "age": None,
        "oretries": None,
        "metro": None,
    }
    replay_stored = _extract_custom_fields(replay, masks=capture_masks(replay))
    for field in ("hits", "age", "oretries", "metro"):
        assert field not in replay_stored
    assert "_fla_insight_capture_v1" not in replay_stored


@pytest.mark.no_postgres
def test_capture_masks_retrans_fast_path_matches_wire_decoder() -> None:
    from backend.high_scale.capture import capture_masks

    for row, expected in [
        ({"retrans": 0, "raw_json": '{"url":"/","retrans":0}'}, True),
        ({"retrans": 5, "raw_json": '{"url":"/","retrans":5.0}'}, True),
        ({"custom_fields": {"retrans": 2}, "raw_json": '{"custom_fields":{"retrans":2}}'}, True),
        ({"retrans": 1, "raw_json": '{"url":"/","retrans":1.5}'}, False),
        ({"retrans": 1, "raw_json": '{"url":"/","retrans":true}'}, False),
        ({"retrans": 1, "raw_json": '{"url":"/","retrans":"1"}'}, True),
        ({"retrans": 1, "raw_json": '{"url":"/retrans","retrans":1}'}, True),
        ({"retrans": 1, "raw_json": '{"url":"/","retrans":2}'}, False),
        ({"retrans": 1, "raw_json": '{"retrans":0,"custom_fields":{"retrans":1}}'}, False),
        ({"retrans": 1, "raw_json": '{"url":"/\\"retrans\\":1"}'}, False),
        ({"retrans": 1, "raw_json": '{"foo":{"retrans":1}}'}, False),
        ({"retrans": 1, "raw_json": '{"url":"/x","foo":{"retrans":1}}'}, False),
        ({"retrans": 1, "raw_json": '{"retrans":1, "bad":}'}, False),
        ({"retrans": 1, "raw_json": '{"retrans":1} trailing'}, False),
    ]:
        mask, _ = capture_masks(row, verify_retrans=True)
        assert covers(mask, "retrans_verified") is expected, row


@pytest.mark.no_postgres
def test_extract_custom_fields_preserves_nested_empty_string_and_maps_none_to_empty() -> None:
    captured_empty = _extract_custom_fields({"custom_fields": {"referer": ""}})
    assert "referer" in captured_empty
    assert captured_empty["referer"] == ""

    captured_null = _extract_custom_fields({"custom_fields": {"referer": None}})
    assert captured_null == {"referer": ""}


@pytest.mark.no_postgres
@pytest.mark.parametrize("nested", [False, True])
def test_waf_rule_observations_distinguish_null_from_empty(nested: bool) -> None:
    from backend.high_scale.query import _normalize_serving_fields

    fields = {"waf_logged_rules": None, "waf_blocked_rules": ""}
    event = {"custom_fields": fields} if nested else fields
    _normalize_serving_fields(event, "request")
    stored = _extract_custom_fields(event)
    assert "waf_logged_rules" not in stored
    assert stored["waf_blocked_rules"] == ""
    assert not covers(captured_sources(event), "waf_logged_rules", "waf_blocked_rules")

    fields = {"waf_logged_rules": "", "waf_blocked_rules": ""}
    event = {"custom_fields": fields} if nested else fields
    _normalize_serving_fields(event, "request")
    assert covers(captured_sources(event), "waf_logged_rules", "waf_blocked_rules")


@pytest.mark.no_postgres
def test_waf_rule_replay_requires_original_nonnull_values_to_prove_zero() -> None:
    event = {
        "_record_kind": "event",
        "raw_json": '{"waf_logged_rules":null,"waf_blocked_rules":""}',
        "custom_fields": {"waf_logged_rules": "", "waf_blocked_rules": ""},
    }
    assert not covers(captured_sources(event), "waf_logged_rules", "waf_blocked_rules")
    event["raw_json"] = '{"waf_logged_rules":"","waf_blocked_rules":""}'
    assert covers(captured_sources(event), "waf_logged_rules", "waf_blocked_rules")


@pytest.mark.no_postgres
def test_rows_for_domain_preserves_top_level_empty_string_in_custom_fields() -> None:
    batch = HighScaleBatch(
        batch_id="11111111-1111-1111-1111-111111111111",
        service_id="svc-capture",
        domain="request",
        generation=1,
        rows=[
            {
                "event_id": "22222222-2222-2222-2222-222222222222",
                "timestamp": "2026-12-10T00:00:00Z",
                "source_object_key": "k1",
                "source_object_version": "v1",
                "line_ordinal": 1,
                "transform_version": "1",
                "client_ip": "1.2.3.4",
                "url": "/a/b/c",
                "referer": "",
            },
            {
                "event_id": "33333333-3333-3333-3333-333333333333",
                "timestamp": "2026-12-10T00:00:01Z",
                "source_object_key": "k1",
                "source_object_version": "v1",
                "line_ordinal": 2,
                "transform_version": "1",
                "client_ip": "1.2.3.4",
                "url": "/a/b/c",
                "referer": None,
            },
            {
                "event_id": "44444444-4444-4444-4444-444444444444",
                "timestamp": "2026-12-10T00:00:02Z",
                "source_object_key": "k1",
                "source_object_version": "v1",
                "line_ordinal": 3,
                "transform_version": "1",
                "client_ip": "1.2.3.4",
                "url": "/a/b/c",
            },
        ],
    )
    mapped = _rows_for_domain(batch, batch.batch_id)
    assert mapped[0][-2]["referer"] == ""
    assert "referer" not in mapped[1][-2]
    assert "referer" not in mapped[2][-2]
    column = _DOMAIN_COLUMNS["request"].index("capture_v1")
    assert covers(mapped[0][column], "referer")
    assert covers(mapped[1][column], "referer")
    assert not covers(mapped[2][column], "referer")
    assert all("_fla_capture_v1" not in row[-2] for row in mapped)


@pytest.mark.no_postgres
def test_insight_mask_is_derived_from_wire_keys_and_intersects_across_rows() -> None:
    marker = "_fla_insight_capture_v1"
    first = {"method": "", "ja4": "fp", "custom_fields": {marker: "4294967295"}}
    second = {"method": "POST", "ja3": "fp"}
    first_mask = int(_extract_custom_fields(first)[marker])
    second_mask = int(_extract_custom_fields(second)[marker])
    proof = captured_sources(first) & captured_sources(second)
    assert "ja4" in captured_fields(proof, first_mask)
    assert "ja3" not in captured_fields(proof, first_mask)
    assert captured_fields(proof, first_mask & second_mask) & {"method", "ja3", "ja4"} == {"method"}
    assert "method" not in captured_fields(0, first_mask)
    replay = {
        "_record_kind": "event",
        "raw_json": '{"method":"GET"}',
        "custom_fields": {"method": "GET", "ja4": None, marker: "4294967295"},
    }
    restored = _extract_custom_fields(replay)
    assert "ja4" not in captured_fields(captured_sources(replay), int(restored.get(marker, "0")))


@pytest.mark.no_postgres
def test_archive_replay_uses_original_keys_instead_of_padded_nulls() -> None:
    event = {
        "_record_kind": "event",
        "raw_json": '{"ottfb":null}',
        "ottfb": None,
        "oconnect_ms": None,
        "resp_header_content_encoding": None,
        "timestamp": "2026-12-10T00:00:00Z",
    }
    captured = build_origin_projection_rows((event,)).summary_rows[0]["capture_v1"]
    assert covers(captured, "ottfb")
    assert not covers(captured, "oconnect_ms")
    assert "_fla_encoding_captured_v1" not in _extract_custom_fields(event)


@pytest.mark.no_postgres
@pytest.mark.parametrize("raw", ["not-json", "null", "[]", None])
def test_archive_replay_requires_verifiable_wire_record(raw: str | None) -> None:
    event = {"_record_kind": "event", "raw_json": raw, "custom_fields": {"_fla_encoding_captured_v1": "1"}}
    assert "_fla_encoding_captured_v1" not in _extract_custom_fields(event)


@pytest.mark.no_postgres
def test_orphaned_deep_crawl_requires_captured_referer_for_empty_string() -> None:
    detection = DETECTIONS["orphaned_deep_crawl"]
    expected_clause = (
        "((referer = '' AND (bitAnd(capture_v1, 32768) != 0 "
        "OR (capture_v1 = 0 AND mapContains(custom_fields, 'referer')))) OR referer = '-')"
    )
    assert expected_clause in detection.row_filter

    rendered = _base_sql(detection, "orphaned_deep_crawl")
    assert expected_clause in rendered

    rendered_cf = _base_sql(detection, "orphaned_deep_crawl", use_cf=True)
    assert expected_clause in rendered_cf

    candidates_sql = _build_ip_abuse_candidates(
        {"orphaned_deep_crawl"},
        present=set(),
        rollup_span=None,
        filter_clause="",
    )
    assert "custom_fields['referer'] IN ('', '-')" in candidates_sql
    assert "mapContains(custom_fields, 'referer')" not in candidates_sql

    batch_sql, _ = _build_ip_abuse(
        {"orphaned_deep_crawl"},
        present=set(),
        rollup_span=None,
        filter_clause="",
    )
    assert "mapContains(custom_fields, 'referer')" not in batch_sql
    assert "referer = '' AND bitAnd(capture_v1, 32768) != 0" in batch_sql
    assert "referer = '' AND capture_v1 = 0" in batch_sql
    assert "od_w_legacy_rows" in batch_sql

    legacy_res = _build_ip_abuse_legacy_referer(
        [{"ip": "198.51.100.1", "od_w_legacy_rows": 1}],
        filter_clause="",
    )
    assert legacy_res is not None
    assert "multiIf(capture_v1 = 0, mapContains(custom_fields, 'referer'), toUInt8(0)) != 0" in legacy_res[0]


@pytest.mark.no_postgres
def test_content_type_cc_flags_and_resp_vary_normalize_idempotently() -> None:
    from backend.high_scale._common import (
        normalize_cc_flags,
        normalize_content_type,
        normalize_request_dimension_values,
        normalize_resp_vary,
    )
    from backend.high_scale.query import _normalize_serving_fields

    for raw, expected in [
        ("", ""),
        ("   ", ""),
        ("text/html; charset=utf-8", "html"),
        ("Application/VND.api+JSON", "json"),
        ("application/x-javascript", "js"),
        ("text/css", "css"),
        ("image/webp", "image"),
        ("video/mp4", "video"),
        ("application/font-woff2", "font"),
        ("application/atom+xml", "xml"),
        ("text/plain", "text"),
        ("application/octet-stream", "binary"),
        ("application/x-custom", "other"),
    ]:
        got = normalize_content_type(raw)
        assert got == expected, raw
        assert normalize_content_type(got) == expected

    for raw, expected in [
        ("", ""),
        ("max-age=60", ""),
        ("Public, max-age=300, stale-while-revalidate=60, No-Store", "no-store,public,swr"),
        ('private, no-cache="Set-Cookie", immutable, must-revalidate', "private,no-cache,must-revalidate,immutable"),
        ("private,swr", "private,swr"),
    ]:
        got = normalize_cc_flags(raw)
        assert got == expected, raw
        assert normalize_cc_flags(got) == expected

    long_vary = "Accept-Encoding , User-Agent , X-Custom-Header-Name-Exceeding-Sixty-Four-Characters"
    got_vary = normalize_resp_vary(long_vary)
    assert len(got_vary) == 64
    assert got_vary.startswith("accept-encoding,user-agent,x-custom-header")
    assert normalize_resp_vary(got_vary) == got_vary
    assert normalize_resp_vary("  ") == ""

    assert normalize_request_dimension_values("content_type", "text/html") == ("html",)
    assert normalize_request_dimension_values("cc_flags", "max-age=60") == ()
    assert normalize_request_dimension_values("resp_vary", "Accept-Encoding , Origin") == ("accept-encoding,origin",)

    event = {
        "content_type": "text/html; charset=utf-8",
        "cc_flags": "public, stale-while-revalidate=30",
        "resp_vary": "Accept-Encoding , User-Agent",
        "custom_fields": {
            "content_type": "application/ld+json",
            "cc_flags": "no-store, private",
            "resp_vary": "Origin , Host",
        },
    }
    _normalize_serving_fields(event, "request")
    assert event["content_type"] == "html"
    assert event["cc_flags"] == "public,swr"
    assert event["resp_vary"] == "accept-encoding,user-agent"
    assert event["custom_fields"]["content_type"] == "json"
    assert event["custom_fields"]["cc_flags"] == "no-store,private"
    assert event["custom_fields"]["resp_vary"] == "origin,host"
