"""Parity tests for High-Scale /dashboard Top-10 dimension cards and drill-down filters."""

from __future__ import annotations

from collections import Counter
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale._common import request_filter_clauses
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.dashboard import aggregates, field_values
from backend.high_scale.ingest_controller import HighScaleService, compute_dimension_counts
from backend.models.analytics import AggregatesRequest, FieldValuesRequest
from backend.models.common import FilterSpec

pytestmark = pytest.mark.no_postgres

_START = "2026-09-15T00:00:00Z"
_END = "2026-09-15T01:00:00Z"


def _watermark() -> ServingWatermark:
    return ServingWatermark(
        service_id="svc-cards",
        domain="request",
        owner_epoch=1,
        coverage_start=datetime(2026, 9, 14, tzinfo=UTC),
        coverage_end=datetime(2026, 9, 16, tzinfo=UTC),
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=None,
        exact=True,
    )


def test_compute_dimension_counts_normalizes_values_and_splits_waf_sig_ind() -> None:
    rows = (
        {
            "timestamp": "2026-09-15T00:00:10Z",
            "url": "/a",
            "country": "US",
            "ip": "1.1.1.1",
            "status": 200,
            "ttl": 120.077,
            "age": 0.4,
            "conn_requests": 3,
            "edge": True,
            "is_ipv6": False,
            "waf": None,
            "waf_resp": None,
            "c_speed": "B",
            "p_type": "H",
            "p_desc": "c",
            "waf_sig": "SQLI, XSS , SQLI",
        },
        {
            "timestamp": "2026-09-15T00:00:20Z",
            "url": "/b",
            "country": "CA",
            "ip": "1.1.1.2",
            "status": 404,
            "ttl": None,
            "age": "",
            "conn_requests": 25,
            "edge": False,
            "is_ipv6": True,
            "waf": "True",
            "waf_resp": 406,
            "c_speed": "broadband",
            "p_type": "",
            "p_desc": None,
            "waf_sig": "",
        },
    )
    by_dim_val: dict[tuple[str, str], int] = {}
    for item in compute_dimension_counts("request", rows):
        key = (item["dimension"], item["value"])
        by_dim_val[key] = by_dim_val.get(key, 0) + item["count"]

    assert by_dim_val[("ttl", "120")] == 1
    assert by_dim_val[("age", "0")] == 1
    assert by_dim_val[("conn_requests", "2\u20135")] == 1
    assert by_dim_val[("conn_requests", "21+")] == 1
    assert by_dim_val[("edge", "true")] == 1 and by_dim_val[("edge", "false")] == 1
    assert by_dim_val[("waf", "true")] == 1
    assert by_dim_val[("c_speed", "broadband")] == 2
    assert by_dim_val[("p_type", "hosting")] == 1
    assert by_dim_val[("p_desc", "cloud")] == 1
    assert by_dim_val[("waf_sig_ind", "SQLI")] == 2
    assert by_dim_val[("waf_sig_ind", "XSS")] == 1
    assert ("status", "200") in by_dim_val
    for dim, val in by_dim_val:
        assert val not in ("", "None", "null"), f"unexpected sentinel value {(dim, val)!r}"


def test_unfiltered_dashboard_aggregates_normalizes_legacy_rows_enriches_asn_and_derives_waf_sig_ind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    legacy_rows: dict[str, list[tuple[str, int]]] = {
        "url": [("/a", 10)],
        "ttl": [("None", 4), ("120.077", 3), ("120.2", 3)],
        "age": [("", 5), ("0.4", 5)],
        "conn_requests": [("1", 5), ("2", 3), ("4", 2), ("10", 2)],
        "c_speed": [("None", 2), ("B", 4), ("broadband", 4)],
        "p_type": [("None", 6), ("H", 4)],
        "p_desc": [("", 7), ("c", 3)],
        "edge": [("True", 6), ("true", 2), ("False", 2)],
        "asn": [("15169", 7), ("None", 3)],
        "waf_sig": [("SQLI, XSS", 4), ("None", 6)],
        "waf_sig_ind": [],
    }
    captured_limits: list[dict[str, int] | None] = []

    def _fake_batch(client, *, dimensions, limits=None, **kwargs):
        captured_limits.append(dict(limits) if limits else None)
        out = {}
        for d in dimensions:
            entries = legacy_rows.get(d, [])
            tot = sum(c for _, c in entries)
            out[d] = SimpleNamespace(top_values=tuple(entries), request_count=tot)
        return out

    monkeypatch.setattr("backend.high_scale.dashboard.query_clickhouse_aggregates_batch", _fake_batch)
    monkeypatch.setattr(
        "backend.core.fos_client.get_asn_names",
        lambda svc_id, asns: {15169: "Google LLC"},
    )

    svc = HighScaleService(
        service_id="svc-cards",
        client=SimpleNamespace(execute=lambda sql, params=None: []),
        cursor_secret=b"secret",
        request_watermark=_watermark(),
    )
    resp = aggregates(
        svc,
        AggregatesRequest(
            fields=["ttl", "age", "conn_requests", "c_speed", "p_type", "p_desc", "edge", "asn", "waf_sig_ind"],
            include_time_series=False,
            include_map_data=False,
        ),
        _START,
        _END,
    )
    assert resp.data["ttl"].total == 6
    assert [(e.value, e.count) for e in resp.data["ttl"].top] == [(120, 6)]
    assert resp.data["age"].total == 5
    assert [(e.value, e.count) for e in resp.data["age"].top] == [(0, 5)]
    assert [(e.value, e.count) for e in resp.data["conn_requests"].top] == [
        ("1", 5),
        ("2\u20135", 5),
        ("6\u201320", 2),
    ]
    assert resp.data["c_speed"].total == 8
    assert [(e.value, e.count) for e in resp.data["c_speed"].top] == [("broadband", 8)]
    assert resp.data["p_type"].total == 4
    assert [(e.value, e.count) for e in resp.data["p_type"].top] == [("hosting", 4)]
    assert resp.data["p_desc"].total == 3
    assert [(e.value, e.count) for e in resp.data["p_desc"].top] == [("cloud", 3)]
    assert [(e.value, e.count) for e in resp.data["edge"].top] == [(True, 8), (False, 2)]
    assert resp.data["asn"].total == 7
    assert [(e.value, e.count, e.label) for e in resp.data["asn"].top] == [(15169, 7, "Google LLC (15169)")]
    assert Counter((e.value, e.count) for e in resp.data["waf_sig_ind"].top) == Counter({("SQLI", 4), ("XSS", 4)})
    assert captured_limits and "ttl" in (captured_limits[0] or {})


def test_filtered_dashboard_aggregates_and_field_values_waf_sig_ind_and_ttl_null_guard() -> None:
    calls: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "SELECT count() AS c FROM request_facts" in sql:
                return [{"c": 10}]
            if "splitByChar(',', custom_fields['waf_sig'])" in sql:
                return [{"v": "SQLI", "c": 4, "nn_total": 8}, {"v": "XSS", "c": 4, "nn_total": 8}]
            if "AS v, count() AS c" in sql:
                return [{"v": "120", "c": 3, "nn_total": 3}]
            return []

    svc = HighScaleService(
        service_id="svc-cards",
        client=_Client(),
        cursor_secret=b"secret",
        request_watermark=_watermark(),
    )
    resp = aggregates(
        svc,
        AggregatesRequest(
            fields=["ttl", "waf_sig_ind"],
            filters={"country": FilterSpec(mode="include", values=["US"])},
            include_time_series=False,
            include_map_data=False,
        ),
        _START,
        _END,
    )
    ttl_sql = next(s for s in calls if "custom_fields['ttl']" in s and "AS v" in s)
    assert "toFloat64OrNull" in ttl_sql and "toFloat64OrZero" not in ttl_sql
    assert resp.data["ttl"].total == 3
    assert [(e.value, e.count) for e in resp.data["ttl"].top] == [(120, 3)]
    assert resp.data["waf_sig_ind"].total == 8
    assert [(e.value, e.count) for e in resp.data["waf_sig_ind"].top] == [("SQLI", 4), ("XSS", 4)]
    fv = field_values(
        svc,
        FieldValuesRequest(field="waf_sig_ind", search="SQL"),
        _START,
        _END,
    )
    assert [(v.value, v.count) for v in fv.values] == [("SQLI", 4), ("XSS", 4)]
    waf_queries = [sql for sql in calls if "splitByChar(',', custom_fields['waf_sig'])" in sql]
    assert len(waf_queries) == 2
    assert all("ORDER BY c DESC, v ASC" in sql for sql in waf_queries)


def test_filtered_dashboard_weights_sampled_requests_and_marks_estimates() -> None:
    calls: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "AS min_sample_prob" in sql:
                return [{"min_sample_prob": 0.25}]
            if "AS v" in sql:
                return [{"v": "US", "c": 8, "nn_total": 8}]
            if "AS c FROM request_facts" in sql:
                return [{"c": 8}]
            return []

    svc = HighScaleService(
        service_id="svc-sampled",
        client=_Client(),
        cursor_secret=b"secret",
        request_watermark=_watermark(),
    )
    resp = aggregates(
        svc,
        AggregatesRequest(
            fields=["country"],
            filters={"status": FilterSpec(mode="include", values=["200"])},
            include_time_series=False,
            include_map_data=False,
        ),
        _START,
        _END,
    )

    assert resp.total_rows == 8
    assert resp.data["country"].total == 8
    assert resp.approx is True
    assert resp.approx_note == "Request counts are inverse-probability estimates from sample_prob."
    assert any("sum(" in sql and "sample_prob" in sql for sql in calls)


def test_request_filter_clauses_supports_conn_requests_buckets_and_ttl_zero_guard() -> None:
    inc_clauses, inc_params = request_filter_clauses(
        {"conn_requests": {"mode": "include", "values": ["2\u20135", "21+"]}}
    )
    assert len(inc_clauses) == 1
    assert "BETWEEN 2 AND 5" in inc_clauses[0] and ">= 21" in inc_clauses[0]
    assert inc_params["flt_k0"] == "conn_requests"

    exc_clauses, _ = request_filter_clauses({"conn_requests": {"mode": "exclude", "values": ["6-20"]}})
    assert len(exc_clauses) == 1
    assert "BETWEEN 6 AND 20" in exc_clauses[0] and "NOT" in exc_clauses[0]

    ttl0_clauses, _ = request_filter_clauses({"ttl": {"mode": "include", "values": [0]}})
    assert len(ttl0_clauses) == 1 and "!= ''" in ttl0_clauses[0]


def _normalize_sql_shape(sql: str) -> str:
    import re

    return re.sub(r"\{[^}]+\}", "?", re.sub(r"\s+", " ", sql)).strip()


def test_aggregates_batch_custom_limits_batched_without_duplicates_minute_path() -> None:
    from datetime import UTC, datetime

    from backend.high_scale.aggregate_query import query_clickhouse_aggregates_batch
    from backend.high_scale.archive import ServingWatermark

    calls: list[str] = []

    class _MinuteClient:
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            calls.append(sql)
            if "request_aggregates_1h" in sql or "max(" in sql.lower() or "min(" in sql.lower():
                return []
            if "AS total_count" in sql and "GROUP BY dimension" in sql:
                return [
                    {"dimension": "url", "total_count": 100},
                    {"dimension": "country", "total_count": 200},
                    {"dimension": "edge", "total_count": 50},
                    {"dimension": "hits", "total_count": 80},
                ]
            rows: list[dict] = []
            for i in range(15):
                rows.append({"dimension": "url", "value": f"/p{i}", "aggregate_count": 100 - i})
            for i in range(15):
                rows.append({"dimension": "country", "value": f"C{i:02d}", "aggregate_count": 200 - i})
            for i in range(12):
                rows.append({"dimension": "edge", "value": f"E{i}", "aggregate_count": 50 - i})
            for i in range(11):
                rows.append({"dimension": "hits", "value": str(i), "aggregate_count": 80 - i})
            return rows

    wm = ServingWatermark(
        "svc-batch",
        "request",
        1,
        datetime(2026, 10, 23, 0, 0, tzinfo=UTC),
        datetime(2026, 10, 24, 1, 0, tzinfo=UTC),
        "cursor",
        "evt-1",
        "evt-1",
        True,
    )
    res = query_clickhouse_aggregates_batch(
        _MinuteClient(),  # type: ignore[arg-type]
        service_id="svc-batch",
        domain="request",
        dimensions=["url", "country", "edge", "hits"],
        start=datetime(2026, 10, 24, 0, 0, tzinfo=UTC),
        end=datetime(2026, 10, 24, 1, 0, tzinfo=UTC),
        watermark=wm,
        limits={"country": 250, "edge": 16, "hits": 64},
    )

    agg_calls = [c for c in calls if "request_aggregates" in c and "request_aggregates_1h" not in c]
    assert len(agg_calls) == 2
    shapes = [_normalize_sql_shape(c) for c in agg_calls]
    assert len(shapes) == len(set(shapes))
    top_sql = next(c for c in agg_calls if "aggregate_count" in c)
    assert "row_number()" in top_sql and "CASE dimension" in top_sql
    assert len(res["url"].top_values) == 10
    assert len(res["country"].top_values) == 15
    assert len(res["edge"].top_values) == 12
    assert len(res["hits"].top_values) == 11
    assert res["country"].request_count == 200
    assert res["edge"].request_count == 50


def test_aggregates_batch_custom_limits_batched_without_duplicates_hourly_path(monkeypatch) -> None:
    from datetime import UTC, datetime

    import backend.high_scale.aggregate_query as aq
    from backend.high_scale.archive import ServingWatermark

    start = datetime(2026, 10, 23, 0, 0, tzinfo=UTC)
    end = datetime(2026, 10, 24, 0, 0, tzinfo=UTC)
    monkeypatch.setattr(aq, "can_use_hourly_rollup", lambda *_args, **_kwargs: (start, end))

    calls: list[str] = []

    class _HourlyClient:
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            calls.append(sql)
            if "UNION ALL (SELECT" in sql or "LIMIT 500)" in sql:
                return [
                    {"dimension": "ttl", "value": str(i), "aggregate_count": 500 - i, "total_count": 900}
                    for i in range(14)
                ] + [
                    {"dimension": "age", "value": str(i), "aggregate_count": 400 - i, "total_count": 850}
                    for i in range(12)
                ]
            return [
                {"dimension": "url", "value": f"/u{i}", "aggregate_count": 100 - i, "total_count": 1000}
                for i in range(15)
            ] + [
                {"dimension": "country", "value": f"C{i:02d}", "aggregate_count": 200 - i, "total_count": 1000}
                for i in range(18)
            ]

    wm = ServingWatermark(
        "svc-hourly",
        "request",
        1,
        start,
        end,
        "cursor",
        "evt-1",
        "evt-1",
        True,
    )
    res = aq.query_clickhouse_aggregates_batch(
        _HourlyClient(),  # type: ignore[arg-type]
        service_id="svc-hourly",
        domain="request",
        dimensions=["url", "country", "ttl", "age"],
        start=start,
        end=end,
        watermark=wm,
        limits={"country": 250, "ttl": 500, "age": 500},
    )

    assert len(calls) == 2
    shapes = [_normalize_sql_shape(c) for c in calls]
    assert len(shapes) == len(set(shapes))
    heavy_sql = next(c for c in calls if "LIMIT 500)" in c)
    fast_sql = next(c for c in calls if "CASE dimension" in c)
    assert "sum(sum(request_count)) OVER () AS total_count" in heavy_sql
    assert "row_number()" in fast_sql
    assert len(res["url"].top_values) == 10
    assert len(res["country"].top_values) == 18
    assert len(res["ttl"].top_values) == 14
    assert len(res["age"].top_values) == 12
    assert res["ttl"].request_count == 900
    assert res["age"].request_count == 850


def test_field_values_asn_limit_forwarding_and_name_search(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core import fos_client

    monkeypatch.setattr(fos_client, "_bundled_asn_names", lambda: {15169: "Google LLC, US", 7922: "Comcast Cable, US"})
    monkeypatch.setattr(
        fos_client,
        "get_asn_names",
        lambda _svc, asns: {
            int(a): ("Google LLC, US" if int(a) == 15169 else "Comcast Cable, US" if int(a) == 7922 else f"AS{int(a)}")
            for a in asns
        },
    )
    from backend.core import metadata as metadata_db

    monkeypatch.setattr(metadata_db, "asn_ints_for_search", lambda _svc, _pat: [])

    calls: list[tuple[str, dict[str, Any]]] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            p = dict(params or {})
            calls.append((sql, p))
            if "FROM request_aggregates" in sql and "AS total_count" in sql:
                return [{"total_count": 30}]
            if "FROM request_aggregates" in sql:
                return [
                    {"value": "15169", "aggregate_count": 20},
                    {"value": "7922", "aggregate_count": 10},
                ]
            if "FROM request_facts" in sql:
                if "matched_asn_strs" in p:
                    assert "15169" in p["matched_asn_strs"]
                return [{"v": "15169", "c": 12}]
            return []

    svc = HighScaleService(
        service_id="svc-cards",
        client=_Client(),
        cursor_secret=b"secret",
        request_watermark=_watermark(),
    )

    unfiltered = field_values(svc, FieldValuesRequest(field="asn", search="", limit=50), _START, _END)
    assert any("LIMIT 50" in sql for sql, _ in calls)
    assert [(v.value, v.count, v.label) for v in unfiltered.values] == [
        (15169, 20, "Google LLC, US (15169)"),
        (7922, 10, "Comcast Cable, US (7922)"),
    ]

    calls.clear()
    by_name = field_values(svc, FieldValuesRequest(field="asn", search="google", limit=50), _START, _END)
    assert any("FROM request_aggregates" in sql for sql, _ in calls)
    assert not any("FROM request_facts" in sql for sql, _ in calls)
    assert [(v.value, v.count, v.label) for v in by_name.values] == [
        (15169, 20, "Google LLC, US (15169)"),
    ]

    calls.clear()
    by_as_prefix = field_values(svc, FieldValuesRequest(field="asn", search="AS7922", limit=50), _START, _END)
    assert [(v.value, v.count, v.label) for v in by_as_prefix.values] == [
        (7922, 10, "Comcast Cable, US (7922)"),
    ]

    calls.clear()
    filtered_name = field_values(
        svc,
        FieldValuesRequest(
            field="asn",
            search="google",
            limit=50,
            filters={"country": FilterSpec(mode="include", values=["US"])},
        ),
        _START,
        _END,
    )
    facts_sql, facts_params = next((sql, p) for sql, p in calls if "FROM request_facts" in sql)
    assert "matched_asn_strs" in facts_sql
    assert "15169" in facts_params["matched_asn_strs"]
    assert [(v.value, v.count, v.label) for v in filtered_name.values] == [
        (15169, 12, "Google LLC, US (15169)"),
    ]


def test_field_values_country_pop_and_virtual_cards_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            p = dict(params or {})
            calls.append((sql, p))
            dim = p.get("dimension")
            if "FROM request_aggregates" in sql and "AS total_count" in sql:
                return [{"total_count": 30}]
            if "FROM request_aggregates" in sql and dim == "country":
                return [
                    {"value": "DE", "aggregate_count": 15},
                    {"value": "US", "aggregate_count": 10},
                ]
            if "FROM request_aggregates" in sql and dim == "pop":
                return [
                    {"value": "DEN", "aggregate_count": 20},
                    {"value": "NRT", "aggregate_count": 5},
                ]
            if "FROM request_aggregates" in sql and dim == "edge_score_reason_ind":
                return [
                    {"value": "cookie-missing", "aggregate_count": 9},
                    {"value": "rare-transition", "aggregate_count": 3},
                ]
            if "FROM request_facts" in sql and "splitByChar(',', custom_fields['edge_score_reason'])" in sql:
                return [{"v": "rare-transition", "c": 4}]
            if "FROM request_facts" in sql:
                if "matched_countries" in p:
                    assert "DE" in p["matched_countries"]
                    return [{"v": "DE", "c": 8}]
                if "matched_pops" in p:
                    assert "DEN" in p["matched_pops"]
                    return [{"v": "DEN", "c": 7}]
            return []

    svc = HighScaleService(
        service_id="svc-cards",
        client=_Client(),
        cursor_secret=b"secret",
        request_watermark=_watermark(),
    )

    country_rollup = field_values(svc, FieldValuesRequest(field="country", search="Germany", limit=50), _START, _END)
    assert [(v.value, v.count) for v in country_rollup.values] == [("DE", 15)]

    country_filtered = field_values(
        svc,
        FieldValuesRequest(
            field="country",
            search="Germany",
            limit=50,
            filters={"status": FilterSpec(mode="include", values=["200"])},
        ),
        _START,
        _END,
    )
    assert [(v.value, v.count) for v in country_filtered.values] == [("DE", 8)]

    pop_rollup = field_values(svc, FieldValuesRequest(field="pop", search="Denver", limit=50), _START, _END)
    assert [(v.value, v.count) for v in pop_rollup.values] == [("DEN", 20)]

    pop_filtered = field_values(
        svc,
        FieldValuesRequest(
            field="pop",
            search="Denver",
            limit=50,
            filters={"status": FilterSpec(mode="include", values=["200"])},
        ),
        _START,
        _END,
    )
    assert [(v.value, v.count) for v in pop_filtered.values] == [("DEN", 7)]

    reason_rollup = field_values(
        svc, FieldValuesRequest(field="edge_score_reason_ind", search="rare", limit=50), _START, _END
    )
    assert [(v.value, v.count) for v in reason_rollup.values] == [("rare-transition", 4)]

    reason_filtered = field_values(
        svc,
        FieldValuesRequest(
            field="edge_score_reason_ind",
            search="rare",
            limit=50,
            filters={"status": FilterSpec(mode="include", values=["200"])},
        ),
        _START,
        _END,
    )
    assert [(v.value, v.count) for v in reason_filtered.values] == [("rare-transition", 4)]

    from backend.high_scale import security as hs_security

    monkeypatch.setattr(hs_security, "_scope", lambda *args, **kwargs: SimpleNamespace())
    monkeypatch.setattr(
        hs_security,
        "_top_bots",
        lambda *_args, **_kwargs: {
            "bots": [
                {"id": "googlebot", "name": "Googlebot", "request_count": 12},
                {"id": "bingbot", "name": "Bingbot", "request_count": 4},
            ],
            "ngwaf_bots": [
                {"name": "BadBot", "request_count": 9},
            ],
        },
    )

    bots = field_values(svc, FieldValuesRequest(field="_bot_name", search="google", limit=50), _START, _END)
    assert [(v.value, v.count, v.label) for v in bots.values] == [("googlebot", 12, "Googlebot")]

    ngwaf_bots = field_values(svc, FieldValuesRequest(field="_ngwaf_bot_name", search="bad", limit=50), _START, _END)
    assert [(v.value, v.count, v.label) for v in ngwaf_bots.values] == [("BadBot", 9, "BadBot")]


def test_field_values_falls_back_to_request_facts_when_watermark_is_none_and_no_silent_except_pass() -> None:
    import ast
    from pathlib import Path

    calls: list[tuple[str, dict[str, Any]]] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append((sql, dict(params or {})))
            return [{"v": "US", "c": 5}]

    svc = HighScaleService(
        service_id="svc-cards",
        client=_Client(),
        cursor_secret=b"secret",
        request_watermark=None,
    )
    resp = field_values(
        svc,
        FieldValuesRequest(field="country", search="US"),
        "2026-01-01T01:00:00Z",
        "2026-01-01T02:00:00Z",
    )
    assert [(v.value, v.count) for v in resp.values] == [("US", 5)]
    ((sql, _params),) = calls
    assert "high_scale_batch_publications FINAL" in sql
    assert "event_timestamp >= {start:DateTime64(3)}" in sql
    assert "event_timestamp < {end_upper:DateTime64(3)}" in sql

    repo_root = Path(__file__).resolve().parents[2]
    import inspect

    from backend.high_scale.dashboard import _matching_pop_codes

    targets = [
        ("backend/core/fos_client.py", (repo_root / "backend/core/fos_client.py").read_text()),
        ("dashboard._matching_pop_codes", inspect.getsource(_matching_pop_codes)),
    ]
    for label, src in targets:
        tree = ast.parse(src)
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.ExceptHandler)
                and isinstance(node.type, ast.Name)
                and node.type.id == "Exception"
                and len(node.body) == 1
                and isinstance(node.body[0], ast.Pass)
            ):
                raise AssertionError(f"Silent except Exception: pass in {label}:{node.lineno}")
