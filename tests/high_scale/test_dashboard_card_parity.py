from __future__ import annotations

import json
import re
from collections import Counter
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.client import PendingBatchSnapshot
from backend.core.clickhouse.params import _parameter
from backend.high_scale._common import build_published_facts_where, request_filter_clauses
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.dashboard import aggregates, field_values
from backend.high_scale.ingest_controller import HighScaleService, compute_dimension_counts
from backend.models.analytics import AggregatesRequest, FieldValuesRequest
from backend.models.common import FilterSpec
from tests.high_scale._ch_test_helpers import FakeRealCHClient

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
            "hits": 7,
            "conn_requests": 3,
            "waf_ms": 12,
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

    for excluded in ("ttl", "age", "hits", "conn_requests", "waf_ms"):
        assert not any(dim == excluded for dim, _ in by_dim_val), f"{excluded} must not be rolled up"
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
    assert resp.data["ttl"].total == 0 and resp.data["ttl"].top == []
    assert resp.data["age"].total == 0 and resp.data["age"].top == []
    assert resp.data["conn_requests"].total == 0 and resp.data["conn_requests"].top == []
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
    assert captured_limits and "ttl" not in (captured_limits[0] or {})
    assert "age" not in (captured_limits[0] or {}) and "conn_requests" not in (captured_limits[0] or {})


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
    assert [(e.value, e.count) for e in resp.data["ttl"].top] == [("120", 3)]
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


def test_custom_integer_filters_follow_the_service_across_fact_readers(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.network import _pop_fact_key

    configs = {"svc-cards": {"log_fields": {"custom_fields": [{"name": "bytes_cf", "sql_type": "INTEGER"}]}}}
    monkeypatch.setattr("backend.config.load_config", configs.get)
    filters = {"bytes_cf": [{"mode": "include", "values": ["42.0"]}, {"mode": "exclude", "values": ["2.0"]}]}
    sql, params = build_published_facts_where("svc-cards", _START, _END, filters)
    assert "NOT match(" in sql and re.search(params["filter_0_0"], "42")
    _, literal = build_published_facts_where("other", _START, _END, filters)
    assert literal["filter_0_0"] == "42.0"
    service = HighScaleService("svc-cards", SimpleNamespace(), b"secret", _watermark())
    window = _watermark()
    key = _pop_fact_key(service, window.coverage_start, window.coverage_end, filters)
    assert key is not None
    assert _pop_fact_key(
        service, window.coverage_start, window.coverage_end, {"bytes_cf": filters["bytes_cf"][:1]}
    ) not in {key}


def test_custom_predicates_on_stored_map_values(monkeypatch: pytest.MonkeyPatch) -> None:
    chdb = pytest.importorskip("chdb")
    fields = [
        {"name": f"probe_{name}", "sql_type": name.upper()} for name in ("bigint", "double", "boolean", "varchar")
    ]
    monkeypatch.setattr("backend.config.load_config", lambda _: {"log_fields": {"custom_fields": fields}})

    def matches(field: str, mode: str, values: list[str]) -> list[str]:
        clauses, params = request_filter_clauses(
            {f"probe_{field}": {"mode": mode, "values": values}}, service_id="svc-cards"
        )
        sql = f"""
            SELECT id FROM (
                SELECT id, map('probe_boolean', b, 'probe_double', d, 'probe_bigint', i, 'probe_varchar', s) AS custom_fields
                FROM values('id String, b String, d String, i String, s String',
                    ('a', '1', '1.2500', '9007199254740993.00', 'a.b[1]_x%'),
                    ('b', 'TRUE', '125e-2', '9007199254740992', 'axb[1]_x%'),
                    ('c', '0', '1.26', '9007199254740994', 'literal'),
                    ('d', '', '', '', ''))
            ) WHERE {clauses[0]} ORDER BY id
        """
        return str(chdb.query(sql, "TSV", params=params)).splitlines()

    assert matches("bigint", ">", ["9007199254740992"]) == ["a", "c"]
    assert matches("bigint", "<", ["9007199254740993"]) == ["b"]
    assert matches("bigint", ">=", ["9007199254740992.5"]) == ["a", "c"]
    assert matches("boolean", "include", ["true"]) == ["a", "b"]
    assert matches("boolean", "exclude", ["0"]) == ["a", "b", "d"]
    assert matches("double", "include", ["1.25"]) == ["a", "b"]
    assert matches("double", "exclude", ["1.25"]) == ["c", "d"]
    assert matches("varchar", "include", ["a.b[1]_*%", "literal"]) == ["a", "c"]
    assert matches("varchar", "exclude", ["a.b[1]_*%", "literal"]) == ["b", "d"]
    assert matches("varchar", "include", ["*"]) == ["a", "b", "c"]


def test_dashboard_custom_integer_filters_match_exactly(monkeypatch: pytest.MonkeyPatch) -> None:
    fields = [
        {"name": "probe_len", "sql_type": "BIGINT", "value_type": "numeric"},
        {"name": "probe_label", "sql_type": "VARCHAR", "value_type": "string"},
        {"name": "retired", "sql_type": "BIGINT", "enabled": False},
    ]
    configs = {"svc-cards": {"log_fields": {"custom_fields": fields}}}
    monkeypatch.setattr("backend.config.load_config", configs.get)
    counts: list[tuple[str, dict[str, Any]]] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            if "SELECT count() AS c FROM request_facts" in sql:
                assert params is not None
                counts.append((sql, params))
                stored = ["42", "42.0", "42.00", "42.01", "420", "042", ""]
                values = [v for k, v in params.items() if k.startswith("flt_0_")]
                if "match(custom_fields[" in sql:
                    hits = sum(any(re.search(v, row) for v in values) for row in stored)
                else:
                    hits = sum(row in values for row in stored)
                return [{"c": len(stored) - hits if "NOT match(custom_fields[" in sql else hits}]
            return []

    svc = HighScaleService("svc-cards", _Client(), b"secret", _watermark())
    for value in (42, "42", "42.0", "42.00", 42.0):
        for mode, expected in (("include", 3), ("exclude", 4)):
            req = AggregatesRequest.model_validate(
                {
                    "fields": [],
                    "include_time_series": False,
                    "include_map_data": False,
                    "filters": {"probe_len": {"mode": mode, "values": [value]}},
                }
            )
            assert aggregates(svc, req, _START, _END).total_rows == expected

    req = AggregatesRequest.model_validate(
        {
            "fields": [],
            "include_time_series": False,
            "include_map_data": False,
            "filters": {
                "filter_probe_len": [
                    {"mode": "include", "values": ["9007199254740993.0", "-2.00", "0.0", None]},
                    {"mode": "exclude", "values": ["42.0", "42.1", "42.0x", "42e0", "9223372036854775808.0", 2.0**53]},
                    {"mode": "~", "values": ["42.0"]},
                ],
                "probe_label": ["42.0"],
                "unknown": ["42.0"],
                "retired": ["42.0"],
            },
        }
    )
    aggregates(svc, req, _START, _END)
    sql, params = counts[-1]
    assert "NOT match(custom_fields[{flt_k1:String}]" in sql
    assert re.search(params["flt_0_0"], "9007199254740993")
    assert not re.search(params["flt_0_0"], "9007199254740992")
    assert re.search(params["flt_0_1"], "-2.00")
    assert re.search(params["flt_0_2"], "-0")
    assert re.search(params["flt_1_0"], "42.00")
    for i, literal in enumerate(("42.1", "42.0x", "42e0", "9223372036854775808.0", "9007199254740992.0"), 1):
        assert params[f"flt_1_{i}"] == literal
    assert params["flt_2_0"] == params["flt_3_0"] == params["flt_4_0"] == params["flt_5_0"] == "42.0"


@pytest.mark.parametrize("field", ["ttl", "age"])
def test_rounded_filters_distinguish_missing_from_zero(field: str) -> None:
    import chdb

    def matches(mode: str, values: list[int | str | None]) -> list[str]:
        clauses, params = request_filter_clauses({field: {"mode": mode, "values": values}})
        sql = f"""
            SELECT id FROM (
                SELECT id, map(k, v) AS custom_fields FROM values('id String, k String, v String',
                    ('absent', 'other', '1'), ('empty', '{field}', ''), ('invalid', '{field}', '-'),
                    ('rounded', '{field}', '0.4'), ('two', '{field}', '1.9'), ('zero', '{field}', '0'))
            ) WHERE {clauses[0]} ORDER BY id
        """
        return str(chdb.query(sql, "TSV", params=params)).splitlines()

    assert matches("include", [None]) == ["absent", "empty", "invalid"]
    assert matches("exclude", [None]) == ["rounded", "two", "zero"]
    assert matches("include", [0]) == ["rounded", "zero"]
    assert matches("exclude", [0]) == ["absent", "empty", "invalid", "two"]
    assert matches("include", [None, 0]) == ["absent", "empty", "invalid", "rounded", "zero"]
    assert matches("exclude", [None, 0]) == ["two"]
    assert matches("~", [None, "^2$"]) == ["absent", "empty", "invalid", "two"]


def test_request_filter_clauses_supports_conn_requests_buckets() -> None:
    inc_clauses, inc_params = request_filter_clauses(
        {"conn_requests": {"mode": "include", "values": ["2\u20135", "21+"]}}
    )
    assert len(inc_clauses) == 1
    assert "BETWEEN 2 AND 5" in inc_clauses[0] and ">= 21" in inc_clauses[0]
    assert inc_params["flt_k0"] == "conn_requests"

    exc_clauses, _ = request_filter_clauses({"conn_requests": {"mode": "exclude", "values": ["6-20"]}})
    assert len(exc_clauses) == 1
    assert "BETWEEN 6 AND 20" in exc_clauses[0] and "NOT" in exc_clauses[0]


def _normalize_sql_shape(sql: str) -> str:
    import re

    return re.sub(r"\{[^}]+\}", "?", re.sub(r"\s+", " ", sql)).strip()


def test_minute_top_values_do_not_mix_dimensions_in_clickhouse() -> None:
    from chdb.session import Session

    from backend.high_scale.aggregate_query import query_clickhouse_aggregates_batch
    from tests.high_scale._ch_test_helpers import EmbeddedInsightClient

    with Session() as db:
        db.query("""
            SET max_threads=1;
            SET session_timezone='UTC';
            SET date_time_input_format='best_effort';
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UInt64,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES ('svc-cards', 'request_aggregate', '1', 1, 'visible', 1);
            CREATE TABLE request_aggregates
                (dimension String, value String, request_count UInt64, w_request_count Float64 DEFAULT 0,
                 service_id String DEFAULT 'svc-cards',
                 bucket_start DateTime64(3) DEFAULT '2026-09-15 00:00:00', batch_id UInt64 DEFAULT 1,
                 publication_state String DEFAULT 'visible') ENGINE = Memory;
            INSERT INTO request_aggregates (dimension, value, request_count)
                VALUES ('url', '/a', 3), ('url', '/b', 1), ('ua', 'Browser', 7), ('country', 'US', 9)
        """)
        result = query_clickhouse_aggregates_batch(
            EmbeddedInsightClient(db),
            service_id="svc-cards",
            domain="request",
            dimensions=["url", "ua"],
            start=datetime.fromisoformat(_START),
            end=datetime.fromisoformat(_END),
            watermark=_watermark(),
            limits={"url": 1},
        )
    assert result["url"].top_values == (("/a", 3),)
    assert result["url"].request_count == 4
    assert result["ua"].top_values == (("Browser", 7),)
    assert result["ua"].request_count == 7


def test_aggregates_batch_custom_limits_batched_without_duplicates_minute_path() -> None:
    from datetime import UTC, datetime

    from backend.high_scale.aggregate_query import query_clickhouse_aggregates_batch
    from backend.high_scale.archive import ServingWatermark

    calls: list[str] = []

    class _MinuteClient:
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            calls.append(sql)
            if "request_aggregates_1h" in sql or re.search(r"\b(?:max|min)\(", sql, re.I):
                return []
            if "AS total_count" in sql and "GROUP BY dimension" in sql:
                return [
                    {"dimension": "url", "total_count": 100},
                    {"dimension": "country", "total_count": 200},
                    {"dimension": "edge", "total_count": 50},
                    {"dimension": "hits", "total_count": 80},
                ]
            if params and "url" in params.values():
                return [{"dimension": "url", "value": f"/p{i}", "aggregate_count": 100 - i} for i in range(15)]
            rows: list[dict] = []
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
    assert len(agg_calls) == 3
    assert sum("AS total_count" in c for c in agg_calls) == 1
    shapes = [_normalize_sql_shape(c) for c in agg_calls]
    assert len(shapes) == len(set(shapes))
    fast_sql = next(c for c in agg_calls if "groupArraySortedIf(" in c)
    assert "row_number()" not in fast_sql
    assert "conn_requests" not in fast_sql
    assert "groupArraySortedIf(250)((-item_count, value)," in fast_sql
    assert "groupArraySortedIf(16)((-item_count, value)," in fast_sql
    assert "groupArraySortedIf(64)((-item_count, value)," in fast_sql
    assert any("GROUP BY value" in c and c.endswith("LIMIT 10") for c in agg_calls)
    assert res["url"].request_count == 100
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
            if params and "url" in params.values():
                return (
                    [
                        {"dimension": "url", "value": f"/u{i}", "aggregate_count": 100 - i, "total_count": 1000}
                        for i in range(15)
                    ]
                    + [
                        {"dimension": "ttl", "value": str(i), "aggregate_count": 500 - i, "total_count": 900}
                        for i in range(14)
                    ]
                    + [
                        {"dimension": "age", "value": str(i), "aggregate_count": 400 - i, "total_count": 850}
                        for i in range(12)
                    ]
                )
            return [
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
        dimensions=["url", "country", "ttl", "age", "city", "status"],
        start=start,
        end=end,
        watermark=wm,
        limits={"country": 250, "ttl": 500, "age": 500},
    )

    assert len(calls) == 2
    shapes = [_normalize_sql_shape(c) for c in calls]
    assert len(shapes) == len(set(shapes))
    heavy_sql = next(c for c in calls if "hgdim_0" in c)
    fast_sql = next(c for c in calls if c != heavy_sql)
    assert "groupArraySortedIf(500)((-item_count, value)," in heavy_sql
    assert "groupArraySortedIf(10)((-item_count, value)," in heavy_sql
    assert "row_number()" in fast_sql
    assert len(res["url"].top_values) == 10
    assert len(res["country"].top_values) == 18
    assert len(res["ttl"].top_values) == 14
    assert len(res["age"].top_values) == 12
    assert res["ttl"].request_count == 900
    assert res["age"].request_count == 850
    assert res["city"].request_count == 0
    assert res["city"].top_values == ()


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
            for value in p.values():
                _parameter(value)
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
                    assert "JSONExtract({matched_asn_strs:String}, 'Array(String)')" in sql
                    assert "15169" in json.loads(p["matched_asn_strs"])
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
    assert "JSONExtract({matched_asn_strs:String}, 'Array(String)')" in facts_sql
    assert "15169" in json.loads(facts_params["matched_asn_strs"])
    assert [(v.value, v.count, v.label) for v in filtered_name.values] == [
        (15169, 12, "Google LLC, US (15169)"),
    ]


def test_field_values_country_pop_and_virtual_cards_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            p = dict(params or {})
            for value in p.values():
                _parameter(value)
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
                    assert "JSONExtract({matched_countries:String}, 'Array(String)')" in sql
                    assert "DE" in json.loads(p["matched_countries"])
                    return [{"v": "DE", "c": 8}]
                if "matched_pops" in p:
                    assert "JSONExtract({matched_pops:String}, 'Array(String)')" in sql
                    assert "DEN" in json.loads(p["matched_pops"])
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
    assert "high_scale_batch_publications FINAL" not in sql
    assert "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in sql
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


def test_projection_custom_cards_share_bounded_exact_fact_scans() -> None:
    from chdb.session import Session

    from tests.high_scale._ch_test_helpers import EmbeddedInsightClient

    with Session() as db:
        db.query("SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'")
        db.query("""
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UInt64,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES ('svc-cards', 'request', '1', 1, 'visible', 1);
            CREATE TABLE request_facts
                (service_id String, event_timestamp DateTime64(3), batch_id UInt64,
                 publication_state String, custom_fields Map(String, String))
                ENGINE = MergeTree ORDER BY (service_id, event_timestamp);
            INSERT INTO request_facts
                SELECT if(number = 12, 'other', 'svc-cards'),
                       toDateTime64('2026-09-15 00:00:00', 3) + if(number = 13, 3600, 0),
                       if(number = 14, 2, 1), if(number = 15, 'pending', 'visible'),
                       map('probe_id', toString(number % 11), 'probe_plan', if(number < 3, 'paid', ''),
                           'probe_tail', 'last')
                FROM numbers(16)
        """)
        embedded = EmbeddedInsightClient(db)

        def execute(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            if "request_aggregates" in sql:
                return [{"total_count": 12, "value": "HIT", "aggregate_count": 12}]
            return embedded.execute(sql, params)

        client = FakeRealCHClient(execute)
        svc = HighScaleService("svc-cards", client, b"secret", _watermark())
        empty = [f"probe_empty_{i}" for i in range(6)]
        req = AggregatesRequest(
            fields=["probe_id", "probe_plan", *empty, "probe_id", "probe_tail"], sections=["topten"]
        )
        resp = aggregates(svc, req, _START, _END)

    scans = [sql for sql, _, _ in client.calls if "FROM request_facts" in sql]
    assert len(scans) == 2
    assert resp.total_rows == resp.total_rows_total == 12
    assert resp.earliest_log_at == "2026-09-14T00:00:00+00:00"
    assert resp.latest_log_at == "2026-09-16T00:00:00+00:00"
    assert resp.data["probe_id"].total == 12
    assert [(r.value, r.count) for r in resp.data["probe_id"].top] == [
        ("0", 2),
        *((v, 1) for v in ("1", "10", "2", "3", "4", "5", "6", "7", "8")),
    ]
    assert resp.data["probe_plan"].total == 3
    assert [(r.value, r.count) for r in resp.data["probe_plan"].top] == [("paid", 3)]
    assert all(resp.data[f].total == 0 and not resp.data[f].top for f in empty)
    assert resp.data["probe_tail"].total == 12


def test_unfiltered_real_ch_extra_fact_virtual_csv_separates_prewhere_from_array_join(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "ARRAY JOIN" in sql and "PREWHERE" in sql:
                assert " WHERE " in sql, f"Missing WHERE clause in: {sql}"
                after_prewhere = sql.split("PREWHERE ", 1)[1].rsplit(" GROUP BY ", 1)[0]
                prewhere_part, where_part = after_prewhere.rsplit(" WHERE ", 1)
                assert "custom_fields['edge_score_reason'] != ''" in prewhere_part
                assert "sig" not in prewhere_part
                assert "trimBoth(sig) != ''" in where_part
                return [
                    {"v": "cookie-missing", "cnt": 7, "nn_total": 9},
                    {"v": "rare-transition", "cnt": 2, "nn_total": 9},
                ]
            return []

    monkeypatch.setattr("backend.high_scale.dashboard.is_real_clickhouse_client", lambda _c: True)
    monkeypatch.setattr(
        "backend.high_scale.dashboard.query_clickhouse_aggregates_batch",
        lambda *_args, **_kwargs: {
            "url": SimpleNamespace(top_values=(("/a", 10),), request_count=10),
            "cache": SimpleNamespace(top_values=(("HIT", 10),), request_count=10),
        },
    )

    svc = HighScaleService(
        service_id="svc-cards",
        client=_Client(),
        cursor_secret=b"secret",
        request_watermark=_watermark(),
    )
    resp = aggregates(
        svc,
        AggregatesRequest(
            fields=["url", "edge_score_reason_ind"],
            include_time_series=False,
            include_map_data=False,
        ),
        _START,
        _END,
    )
    assert any("ARRAY JOIN" in sql for sql in calls)
    assert resp.data["edge_score_reason_ind"].total == 9
    assert [(e.value, e.count) for e in resp.data["edge_score_reason_ind"].top] == [
        ("cookie-missing", 7),
        ("rare-transition", 2),
    ]


def test_coalesced_breakdown_virtual_csv_separates_prewhere_from_array_join() -> None:
    from backend.high_scale.breakdowns import DimensionBreakdownSpec, build_coalesced_breakdown_branch

    sql = build_coalesced_breakdown_branch(
        DimensionBreakdownSpec(
            section="score_reasons",
            cf_key="edge_score_reason_ind",
            key_alias="reason",
            kind_tag="sr",
        ),
        pk_sample="",
        include_v3_col=False,
    )
    assert "PREWHERE __WHERE__ AND custom_fields['edge_score_reason'] != '' WHERE _csv_tok != '' " in sql
    prewhere_part = sql.split("PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
    assert "_csv_tok" not in prewhere_part


_PENDING_SNAPSHOTS = {
    "empty": PendingBatchSnapshot(datetime(2026, 9, 15, 1, tzinfo=UTC), {}),
    "non_empty": PendingBatchSnapshot(
        datetime(2026, 9, 15, 1, tzinfo=UTC), {"request": ("00000000-0000-4000-8000-000000000001",)}
    ),
}


def _filtered_url_breakdown(client: FakeRealCHClient) -> list[str]:
    svc = HighScaleService(
        service_id="svc-cards", client=client, cursor_secret=b"secret", request_watermark=_watermark()
    )
    aggregates(
        svc,
        AggregatesRequest(
            fields=["url", "country", "pop"],
            filters={"country": FilterSpec(mode="include", values=["US"])},
            include_time_series=False,
            include_map_data=False,
        ),
        _START,
        _END,
    )
    return [sql for sql, _, _ in client.calls]


@pytest.mark.parametrize("snapshot", ["empty", "non_empty"])
def test_filtered_breakdown_uses_prewhere_approx_top_k_once_the_final_fence_is_rewritten(snapshot: str) -> None:
    calls = _filtered_url_breakdown(FakeRealCHClient(lambda _sql, _params: [], pending=_PENDING_SNAPSHOTS[snapshot]))
    breakdown = [sql for sql in calls if "approx_top_kIf" in sql]
    assert breakdown
    assert all(
        "FROM request_facts PREWHERE " in sql
        and "high_scale_batch_publications PREWHERE updated_at >= " in sql
        and "high_scale_batch_publications FINAL" not in sql
        for sql in breakdown
    )


def test_filtered_breakdown_keeps_the_where_path_while_the_final_fence_remains() -> None:
    calls = _filtered_url_breakdown(FakeRealCHClient(lambda _sql, _params: []))
    assert not any("approx_top_kIf" in sql for sql in calls)
    assert not any("high_scale_batch_publications FINAL" in sql for sql in calls)
    assert any(
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in sql
        for sql in calls
    )


def test_projection_custom_cards_execute_chunks_in_parallel_and_isolate_errors() -> None:
    import threading

    from backend.core.clickhouse import ClickHouseError

    barrier = threading.Barrier(2, timeout=2.0)

    def execute(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "request_aggregates" in sql:
            return [{"total_count": 5, "value": "HIT", "aggregate_count": 5}]
        if "FROM request_facts" in sql:
            barrier.wait()
            if "probe_tail" in sql:
                raise ClickHouseError("simulated chunk failure", query_id="q-err")
            return [{"field_name": "probe_0", "v": "ok", "c": 5, "nn_total": 5}]
        return []

    client = FakeRealCHClient(execute)
    svc = HighScaleService("svc-cards", client, b"secret", _watermark())
    fields = [*(f"probe_{i}" for i in range(8)), "probe_tail"]
    resp = aggregates(svc, AggregatesRequest(fields=fields, sections=["topten"]), _START, _END)

    assert len([sql for sql, _, _ in client.calls if "FROM request_facts" in sql]) == 2
    assert resp.data["probe_0"].total == 5
    assert [(e.value, e.count) for e in resp.data["probe_0"].top] == [("ok", 5)]
    assert resp.data["probe_tail"].total == 0
    assert not resp.data["probe_tail"].top


def test_bundle_reuses_ua_rollup_and_fuses_virtual_custom_cards(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import dashboard as hs_dashboard
    from backend.high_scale import security as hs_security
    from backend.repositories.security import _BOT_UA_CLASSIFY_LIMIT

    hs_dashboard._dashboard_memo.cache.clear()
    hs_dashboard._dashboard_memo._telemetry_cache.clear()
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    classified_inputs: list[list[tuple[str, int]]] = []

    def _fake_classify(pairs: list[tuple[str, int]], limit: int) -> list[dict[str, Any]]:
        classified_inputs.append(list(pairs))
        return (
            [{"name": "Googlebot", "id": "googlebot", "category": "search", "request_count": pairs[0][1]}]
            if pairs
            else []
        )

    monkeypatch.setattr(hs_security, "classify_ua_counts", _fake_classify)

    seen: list[str] = []
    crawler = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"

    def execute(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        seen.append(sql)
        if "chart_bucket" in sql:
            return [{"chart_bucket": _START, "value": 50}]
        if "FROM request_aggregates" in sql:
            dims = [str(v) for k, v in params.items() if k.startswith(("dim_", "mdim_", "hdim_"))]
            rows: list[dict[str, Any]] = []
            if "cache" in dims:
                rows.append({"dimension": "cache", "value": "HIT", "aggregate_count": 50, "dim_total": 50})
            if "country" in dims:
                rows.append({"dimension": "country", "value": "US", "aggregate_count": 50, "dim_total": 50})
            if "ua" in dims:
                rows.append({"dimension": "ua", "value": crawler, "aggregate_count": 40, "dim_total": 50})
                rows.extend(
                    {
                        "dimension": "ua",
                        "value": f"Browser/{i}",
                        "aggregate_count": 10 - i if i < 10 else 0,
                        "dim_total": 50,
                    }
                    for i in range(12)
                )
            return rows
        if "arrayConcat(" in sql and "FROM request_facts" in sql:
            return [
                *[{"field_name": "edge_score_reason", "v": f"r{i}", "c": 20 - i, "nn_total": 100} for i in range(12)],
                {"field_name": "edge_score_reason_ind", "v": "sig_a", "c": 30, "nn_total": 45},
                {"field_name": "edge_score_reason_ind", "v": "sig_b", "c": 15, "nn_total": 45},
            ]
        return []

    client = FakeRealCHClient(execute)
    svc = HighScaleService("svc-cards", client, b"secret", _watermark())
    res = hs_dashboard.bundle(
        svc,
        AggregatesRequest(
            fields=["cache", "ua", "edge_score_reason", "edge_score_reason_ind"],
        ),
        _START,
        _END,
    )

    assert not any("/* hs_security:top_bots_ua */" in sql for sql in seen)
    assert any(
        f"LIMIT {_BOT_UA_CLASSIFY_LIMIT + 1}" in sql or f"THEN {_BOT_UA_CLASSIFY_LIMIT + 1}" in sql for sql in seen
    )
    fact_sqls = [sql for sql in seen if "FROM request_facts" in sql]
    assert len(fact_sqls) == 1
    assert "arrayConcat(" in fact_sqls[0]
    assert "CAST('edge_score_reason_ind' AS String)" in fact_sqls[0]
    assert "LIMIT 100 BY field_name" in fact_sqls[0]
    assert len(res["aggregates"].data["ua"].top) == 10
    assert len(res["aggregates"].data["edge_score_reason"].top) == 10
    assert [(e.value, e.count) for e in res["aggregates"].data["edge_score_reason_ind"].top] == [
        ("sig_a", 30),
        ("sig_b", 15),
    ]
    assert classified_inputs and classified_inputs[0][0] == (crawler, 40)
    assert any("Googlebot" in str(b.get("name") or "") for b in res["top_bots"].model_dump()["bots"])

    # Warm dashboard memo with cold top_bots memo must not deadlock and must fall back cleanly.
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()
    seen.clear()
    res_warm_dash = hs_dashboard.bundle(
        svc,
        AggregatesRequest(
            fields=["cache", "ua", "edge_score_reason", "edge_score_reason_ind"],
        ),
        _START,
        _END,
    )
    assert res_warm_dash["aggregates"].is_cached is True
    assert any("/* hs_security:top_bots_ua */" in sql for sql in seen)

    # Fields excluding "ua" must not deadlock and must fall back cleanly.
    hs_dashboard._dashboard_memo.cache.clear()
    hs_dashboard._dashboard_memo._telemetry_cache.clear()
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()
    seen.clear()
    res_no_ua = hs_dashboard.bundle(
        svc,
        AggregatesRequest(fields=["cache"]),
        _START,
        _END,
    )
    assert "cache" in res_no_ua["aggregates"].data
    assert any("/* hs_security:top_bots_ua */" in sql for sql in seen)


def test_partial_minute_window_splits_interior_aggregates_and_edge_facts() -> None:
    from backend.high_scale import dashboard as hs_dashboard

    hs_dashboard._dashboard_memo.cache.clear()
    hs_dashboard._dashboard_memo._telemetry_cache.clear()
    p_start = "2026-09-14T00:00:15+00:00"
    p_end = "2026-09-14T02:00:45+00:00"

    def _handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "chart_bucket" in sql:
            assert params["start"] == datetime(2026, 9, 14, 0, 1, tzinfo=UTC)
            assert params["end"] == datetime(2026, 9, 14, 2, 0, tzinfo=UTC)
            return [
                {"chart_bucket": datetime(2026, 9, 14, 0, 0, tzinfo=UTC), "value": 100},
                {"chart_bucket": datetime(2026, 9, 14, 1, 0, tzinfo=UTC), "value": 200},
                {"chart_bucket": datetime(2026, 9, 14, 2, 0, tzinfo=UTC), "value": 50},
            ]
        if "request_aggregates_1h_v2" in sql:
            return []
        if "FROM request_aggregates" in sql:
            assert params["start"] == datetime(2026, 9, 14, 0, 1, tzinfo=UTC)
            assert params["end"] == datetime(2026, 9, 14, 2, 0, tzinfo=UTC)
            dims = [str(v) for k, v in params.items() if k.startswith(("dim_", "mdim_", "hdim_"))]
            rows: list[dict[str, Any]] = []
            if "cache" in dims:
                rows.append(
                    {"dimension": "cache", "value": "HIT", "aggregate_count": 350, "dim_total": 350, "total_count": 350}
                )
            if "country" in dims:
                rows.append(
                    {
                        "dimension": "country",
                        "value": "US",
                        "aggregate_count": 300,
                        "dim_total": 350,
                        "total_count": 350,
                    }
                )
                rows.append(
                    {"dimension": "country", "value": "", "aggregate_count": 50, "dim_total": 350, "total_count": 350}
                )
            if "url" in dims:
                # /u10 sits at rank 11 in interior (count 10) and jumps into top 10 once edge adds 50
                for i in range(10):
                    rows.append(
                        {
                            "dimension": "url",
                            "value": f"/u{i}",
                            "aggregate_count": 30 - i,
                            "dim_total": 350,
                            "total_count": 350,
                        }
                    )
                rows.append(
                    {"dimension": "url", "value": "/u10", "aggregate_count": 10, "dim_total": 350, "total_count": 350}
                )
            return rows
        if "FROM request_facts" in sql and "approx_top_kIf" in sql:
            assert params["edge_0_s"] == datetime(2026, 9, 14, 0, 0, 15, tzinfo=UTC)
            assert params["edge_0_e"] == datetime(2026, 9, 14, 0, 1, 0, tzinfo=UTC)
            assert params["edge_1_s"] == datetime(2026, 9, 14, 2, 0, 0, tzinfo=UTC)
            assert params["edge_1_e"] == datetime(2026, 9, 14, 2, 0, 45, tzinfo=UTC)
            return [
                {
                    "__total_count__": 70,
                    "__min_sample_prob__": None,
                    "_nn_cache": 70,
                    "_f_cache": [{"item": "HIT", "count": 70}],
                    "_nn_country": 60,
                    "_f_country": [{"item": "US", "count": 40}, {"item": "GB", "count": 20}],
                    "_nn_url": 70,
                    "_f_url": [{"item": "/u10", "count": 50}, {"item": "/u0", "count": 20}],
                    "__ts_buckets__": [
                        {"item": datetime(2026, 9, 14, 0, 0, tzinfo=UTC), "count": 25},
                        {"item": datetime(2026, 9, 14, 2, 0, tzinfo=UTC), "count": 45},
                    ],
                }
            ]
        return []

    client = FakeRealCHClient(_handler, pending=_PENDING_SNAPSHOTS["empty"])
    svc = HighScaleService("svc-cards", client, b"secret", _watermark())
    resp = aggregates(svc, AggregatesRequest(fields=["url", "country"], chart_interval="1 hour"), p_start, p_end)
    assert any("FROM request_aggregates" in sql for sql, _, _ in client.calls)
    edge_calls = [sql for sql, _, _ in client.calls if "FROM request_facts" in sql]
    assert len(edge_calls) == 1
    assert resp.total_rows == 420
    assert resp.data["url"].total == 420
    assert resp.data["url"].top[0].value == "/u10" and resp.data["url"].top[0].count == 60
    assert resp.data["url"].top[1].value == "/u0" and resp.data["url"].top[1].count == 50
    # country: interior 350 (with 50 empty sentinel dropped) + edge non-empty 60 = 360
    assert resp.data["country"].total == 360
    assert {(m.country, m.count) for m in resp.map_data} == {("US", 340), ("GB", 20)}
    assert [(p.time[:13], p.value) for p in resp.time_series] == [
        ("2026-09-14T00", 125.0),
        ("2026-09-14T01", 200.0),
        ("2026-09-14T02", 95.0),
    ]

    # Empty interior (crosses only one minute boundary) falls back cleanly to _filtered_aggregates
    hs_dashboard._dashboard_memo.cache.clear()
    empty_int_client = FakeRealCHClient(lambda _sql, _p: [], pending=_PENDING_SNAPSHOTS["empty"])
    empty_int_svc = HighScaleService("svc-cards", empty_int_client, b"secret", _watermark())
    aggregates(
        empty_int_svc,
        AggregatesRequest(fields=["url", "country"], include_time_series=False),
        "2026-09-14T00:00:15+00:00",
        "2026-09-14T00:01:45+00:00",
    )
    assert not any("FROM request_aggregates" in sql for sql, _, _ in empty_int_client.calls)
    assert any("FROM request_facts" in sql for sql, _, _ in empty_int_client.calls)

    # Edge slice with sample_prob < 1 falls back cleanly to weighted _filtered_aggregates
    hs_dashboard._dashboard_memo.cache.clear()

    def _weighted_edge_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "FROM request_facts" in sql and "edge_0_s" in sql:
            return [{"__total_count__": 10, "__min_sample_prob__": 0.25}]
        if "AS min_sample_prob" in sql:
            return [{"min_sample_prob": 0.25}]
        if "AS c FROM request_facts" in sql:
            return [{"c": 40}]
        if "SELECT pair.1 AS field_name" in sql:
            return [{"field_name": "url", "v": "/w", "c": 40}]
        return []

    w_client = FakeRealCHClient(_weighted_edge_handler, pending=_PENDING_SNAPSHOTS["empty"])
    w_svc = HighScaleService("svc-cards", w_client, b"secret", _watermark())
    w_resp = aggregates(
        w_svc, AggregatesRequest(fields=["url", "country", "status"], include_time_series=False), p_start, p_end
    )
    assert w_resp.approx is True
    assert w_resp.total_rows == 40

    # Weighted edge with unsampled interior keeps rollup interior and only re-queries edge weighted.
    hs_dashboard._dashboard_memo.cache.clear()
    seen_w: list[str] = []

    def _edge_only_weighted_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        seen_w.append(sql)
        if "FROM request_aggregates" in sql:
            return [{"value": "/a", "aggregate_count": 30}] if "AS total_count" not in sql else [{"total_count": 30}]
        if "AS min_sample_prob" in sql and "edge_0_s" not in sql:
            return [{"min_sample_prob": None}]
        if "edge_0_s" in sql and "AS __total_count__" in sql:
            if "__min_sample_prob__" in sql:
                return [{"__total_count__": 2, "__min_sample_prob__": 0.25}]
            return [{"__total_count__": 8}]
        if "edge_0_s" in sql and "SELECT pair.1 AS field_name" in sql:
            return [{"field_name": "url", "v": "/a", "c": 8, "nn_total": 8}]
        return []

    ew_client = FakeRealCHClient(_edge_only_weighted_handler, pending=_PENDING_SNAPSHOTS["empty"])
    ew_svc = HighScaleService("svc-cards", ew_client, b"secret", _watermark())
    ew_resp = aggregates(ew_svc, AggregatesRequest(fields=["url"], include_time_series=False), p_start, p_end)
    assert ew_resp.total_rows == 38
    assert any("FROM request_aggregates" in s for s in seen_w)
    assert any("AS min_sample_prob" in s and "edge_0_s" not in s for s in seen_w)
    assert not any("SELECT pair.1 AS field_name" in s and "edge_0_s" not in s for s in seen_w)


def test_dashboard_chart_metric_routes_exact_metrics_to_rollups() -> None:
    from backend.high_scale import dashboard as hs_dashboard

    for metric, expected_dim, expected_val in (
        ("5xx", "status", 4.0),
        ("4xx", "status", 7.0),
        ("hit_rate", "cache", 60.0),
    ):
        hs_dashboard._dashboard_memo.cache.clear()
        seen: list[str] = []

        def _handler(
            sql: str, params: dict[str, Any], _dim: str = expected_dim, _m: str = metric
        ) -> list[dict[str, Any]]:
            seen.append(sql)
            if "FROM request_aggregates" in sql:
                if "AS chart_bucket" in sql:
                    assert params["metric_dimension"] == _dim
                    return [
                        {
                            "chart_bucket": "2026-09-14T00:01:00Z",
                            "num": 4 if _m == "5xx" else (7 if _m == "4xx" else 3),
                            "den": 5,
                        }
                    ]
                if "AS total_count" in sql:
                    return [{"total_count": 100}]
                return [{"value": "/a", "aggregate_count": 100}]
            if "FROM request_facts" in sql and "edge_0_s" in params and "AS chart_bucket" in sql:
                return [{"chart_bucket": "2026-09-14T00:01:00Z", "num": 3, "den": 5}] if _m == "hit_rate" else []
            return []

        client = FakeRealCHClient(_handler, pending=_PENDING_SNAPSHOTS["empty"])
        svc = HighScaleService("svc-cards", client, b"secret", _watermark())
        resp = aggregates(
            svc,
            AggregatesRequest(
                fields=["url"],
                chart_metric=metric,
                chart_interval="1 minute",
                include_time_series=True,
                include_map_data=False,
            ),
            "2026-09-14T00:01:00Z",
            "2026-09-14T00:05:00Z",
        )
        assert any("FROM request_aggregates" in s and "AS chart_bucket" in s for s in seen), metric
        assert not any("FROM request_facts" in s for s in seen), metric
        assert resp.time_series and resp.time_series[0].value == expected_val

    # Partial-minute hit_rate combines numerator and denominator sums across interior and edge.
    hs_dashboard._dashboard_memo.cache.clear()
    seen_pm: list[str] = []

    def _pm_hit_handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        seen_pm.append(sql)
        if "FROM request_aggregates" in sql and "AS chart_bucket" in sql:
            return [{"chart_bucket": "2026-09-14T00:01:00Z", "num": 1, "den": 4}]
        if "FROM request_facts" in sql and "edge_0_s" in params and "AS chart_bucket" in sql:
            return [{"chart_bucket": "2026-09-14T00:01:00Z", "num": 4, "den": 6}]
        return []

    pm_client = FakeRealCHClient(_pm_hit_handler, pending=_PENDING_SNAPSHOTS["empty"])
    pm_svc = HighScaleService("svc-cards", pm_client, b"secret", _watermark())
    pm_resp = aggregates(
        pm_svc,
        AggregatesRequest(
            fields=["url"],
            chart_metric="hit_rate",
            chart_interval="1 minute",
            include_time_series=True,
            include_map_data=False,
        ),
        "2026-09-14T00:00:30Z",
        "2026-09-14T00:05:00Z",
    )
    assert any("FROM request_aggregates" in s and "AS chart_bucket" in s for s in seen_pm)
    assert any("FROM request_facts" in s and "AS chart_bucket" in s for s in seen_pm)
    assert pm_resp.time_series and pm_resp.time_series[0].value == 50.0

    # throughput still stays on request_facts because hit-only resp_bytes is not in rollups.
    hs_dashboard._dashboard_memo.cache.clear()
    seen_tp: list[str] = []
    tp_client = FakeRealCHClient(lambda sql, _p: seen_tp.append(sql) or [], pending=_PENDING_SNAPSHOTS["empty"])
    tp_svc = HighScaleService("svc-cards", tp_client, b"secret", _watermark())
    aggregates(
        tp_svc,
        AggregatesRequest(
            fields=["url"],
            chart_metric="throughput",
            chart_interval="1 minute",
            include_time_series=True,
            include_map_data=False,
        ),
        "2026-09-14T00:01:00Z",
        "2026-09-14T00:05:00Z",
    )
    assert not any("FROM request_aggregates" in s and "AS chart_bucket" in s for s in seen_tp)
    assert any("FROM request_facts" in s and "AS bucket_start" in s for s in seen_tp)


def test_filtered_top_n_collapses_materialized_chunks_and_folds_sample_prob() -> None:
    from backend.high_scale import dashboard as hs_dashboard

    hs_dashboard._dashboard_memo.cache.clear()
    # All materialized => 1 scan (not 3), and min_sample_prob folded into that single PREWHERE scan
    mat_client = FakeRealCHClient(
        lambda _sql, _p: [{"__total_count__": 10, "__min_sample_prob__": None}],
        materialized_cf=True,
        pending=_PENDING_SNAPSHOTS["empty"],
    )
    mat_svc = HighScaleService("svc-mat-1scan", mat_client, b"secret", _watermark())
    aggregates(
        mat_svc,
        AggregatesRequest(
            fields=["url", "country", "asn", "pop", "ua"],
            filters={"country": FilterSpec(mode="include", values=["US"])},
            include_time_series=False,
            include_map_data=False,
        ),
        _START,
        _END,
    )
    approx_calls = [sql for sql, _, _ in mat_client.calls if "approx_top_kIf" in sql]
    assert len(approx_calls) == 1
    assert "AS __min_sample_prob__" in approx_calls[0]
    assert "FROM request_facts PREWHERE " in approx_calls[0]
    assert not [sql for sql, _, _ in mat_client.calls if "AS min_sample_prob" in sql]

    # Non-materialized => keeps 3-way bucket grouping
    hs_dashboard._dashboard_memo.cache.clear()
    unmat_client = FakeRealCHClient(lambda _sql, _p: [], materialized_cf=False, pending=_PENDING_SNAPSHOTS["empty"])
    unmat_svc = HighScaleService("svc-unmat-3scan", unmat_client, b"secret", _watermark())
    aggregates(
        unmat_svc,
        AggregatesRequest(
            fields=["url", "country", "asn", "pop", "ua"],
            filters={"country": FilterSpec(mode="include", values=["US"])},
            include_time_series=False,
            include_map_data=False,
        ),
        _START,
        _END,
    )
    assert len([sql for sql, _, _ in unmat_client.calls if "approx_top_kIf" in sql]) == 3

    # Materialized + custom Map key => keeps bucket grouping
    hs_dashboard._dashboard_memo.cache.clear()
    mixed_client = FakeRealCHClient(lambda _sql, _p: [], materialized_cf=True, pending=_PENDING_SNAPSHOTS["empty"])
    mixed_svc = HighScaleService("svc-mixed-map", mixed_client, b"secret", _watermark())
    aggregates(
        mixed_svc,
        AggregatesRequest(
            fields=["url", "country", "asn", "pop", "my_custom_key"],
            filters={"country": FilterSpec(mode="include", values=["US"])},
            include_time_series=False,
            include_map_data=False,
        ),
        _START,
        _END,
    )
    assert len([sql for sql, _, _ in mixed_client.calls if "approx_top_kIf" in sql]) >= 2

    # Standalone sampling query (<= 2 fields) uses PREWHERE when fence is rewritten
    hs_dashboard._dashboard_memo.cache.clear()
    small_client = FakeRealCHClient(lambda _sql, _p: [], materialized_cf=True, pending=_PENDING_SNAPSHOTS["empty"])
    small_svc = HighScaleService("svc-small-prewhere", small_client, b"secret", _watermark())
    aggregates(
        small_svc,
        AggregatesRequest(
            fields=["url"],
            filters={"country": FilterSpec(mode="include", values=["US"])},
            include_time_series=False,
            include_map_data=False,
        ),
        _START,
        _END,
    )
    sample_calls = [sql for sql, _, _ in small_client.calls if "AS min_sample_prob" in sql]
    assert len(sample_calls) == 1
    assert "FROM request_facts PREWHERE " in sample_calls[0]

    # Folded min_sample_prob < 1 falls back cleanly to exact weighted query
    hs_dashboard._dashboard_memo.cache.clear()

    def _folded_weighted_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "approx_top_kIf" in sql:
            return [{"__total_count__": 2, "__min_sample_prob__": 0.25}]
        if "SELECT pair.1 AS field_name" in sql:
            return [{"field_name": "url", "v": "/home", "c": 8}]
        if "AS c FROM request_facts" in sql:
            return [{"c": 8}]
        return []

    fw_client = FakeRealCHClient(_folded_weighted_handler, materialized_cf=True, pending=_PENDING_SNAPSHOTS["empty"])
    fw_svc = HighScaleService("svc-folded-weighted", fw_client, b"secret", _watermark())
    fw_resp = aggregates(
        fw_svc,
        AggregatesRequest(
            fields=["url", "country", "asn"],
            filters={"country": FilterSpec(mode="include", values=["US"])},
            include_time_series=False,
            include_map_data=False,
        ),
        _START,
        _END,
    )
    assert fw_resp.approx is True
    assert fw_resp.total_rows == 8
    assert fw_resp.data["url"].top[0].value == "/home"


def test_bundle_partial_minute_reuses_ua_sink_and_filtered_path_seeds_sink(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from concurrent.futures import Future

    from backend.high_scale import dashboard as hs_dashboard
    from backend.high_scale import security as hs_security

    hs_dashboard._dashboard_memo.cache.clear()
    hs_dashboard._dashboard_memo._telemetry_cache.clear()
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    crawler = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"
    seen: list[str] = []

    def _split_handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        seen.append(sql)
        if "chart_bucket" in sql:
            return [{"chart_bucket": _START, "value": 50}]
        if "FROM request_aggregates" in sql:
            dims = [str(v) for k, v in params.items() if k.startswith(("dim_", "mdim_", "hdim_"))]
            rows: list[dict[str, Any]] = []
            if "cache" in dims:
                rows.append({"dimension": "cache", "value": "HIT", "aggregate_count": 50, "dim_total": 50})
            if "ua" in dims:
                rows.append({"dimension": "ua", "value": crawler, "aggregate_count": 30, "dim_total": 50})
            return rows
        if "FROM request_facts" in sql and "approx_top_kIf" in sql:
            return [
                {
                    "__total_count__": 20,
                    "__min_sample_prob__": None,
                    "_nn_ua": 20,
                    "_f_ua": [{"item": crawler, "count": 15}],
                    "__ts_buckets__": [{"item": datetime(2026, 9, 14, 0, 0, tzinfo=UTC), "count": 20}],
                }
            ]
        return []

    svc = HighScaleService(
        "svc-cards",
        FakeRealCHClient(_split_handler, pending=_PENDING_SNAPSHOTS["empty"]),
        b"secret",
        _watermark(),
    )
    res = hs_dashboard.bundle(
        svc,
        AggregatesRequest(fields=["cache", "ua"]),
        "2026-09-14T00:00:15+00:00",
        "2026-09-14T02:00:45+00:00",
    )
    assert not any("/* hs_security:top_bots_ua */" in sql for sql in seen)
    bots = res["top_bots"].model_dump()["bots"]
    assert any("Google Crawler" in str(b.get("name") or "") and int(b.get("request_count") or 0) == 45 for b in bots)

    # Empty-interior partial-minute bundle runs filtered path first and avoids redundant top_bots_ua
    hs_dashboard._dashboard_memo.cache.clear()
    hs_security._security_memo.cache.clear()
    seen.clear()

    def _filtered_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        seen.append(sql)
        if "approx_top_kIf" in sql:
            return [
                {
                    "__total_count__": 12,
                    "__min_sample_prob__": None,
                    "_nn_cache": 12,
                    "_f_cache": [{"item": "HIT", "count": 12}],
                    "_nn_country": 12,
                    "_f_country": [{"item": "US", "count": 12}],
                    "_nn_ua": 12,
                    "_f_ua": [{"item": crawler, "count": 12}],
                    "__ngwaf_bot__": [{"item": "googlebot\x1fsearch", "count": 12}],
                    "__ts_buckets__": [{"item": datetime(2026, 9, 14, 0, 0, tzinfo=UTC), "count": 12}],
                }
            ]
        return []

    empty_svc = HighScaleService(
        "svc-cards",
        FakeRealCHClient(_filtered_handler, materialized_cf=True, pending=_PENDING_SNAPSHOTS["empty"]),
        b"secret",
        _watermark(),
    )
    res_empty = hs_dashboard.bundle(
        empty_svc,
        AggregatesRequest(fields=["cache", "country", "ua"]),
        "2026-09-14T00:00:15+00:00",
        "2026-09-14T00:01:45+00:00",
    )
    assert not any("/* hs_security:top_bots_ua */" in sql for sql in seen)
    assert any(
        "Google Crawler" in str(b.get("name") or "") and int(b.get("request_count") or 0) == 12
        for b in res_empty["top_bots"].model_dump()["bots"]
    )

    # Direct _dashboard_aggregates with ua_rows_sink on filtered path populates sink with ua rows (not None)
    hs_dashboard._dashboard_memo.cache.clear()
    hs_security._security_memo.cache.clear()
    sink: Future[list[tuple[str, int]] | None] = Future()
    hs_dashboard._dashboard_aggregates(
        empty_svc,
        AggregatesRequest(
            fields=["cache", "country", "ua"],
            filters={"country": FilterSpec(mode="include", values=["US"])},
        ),
        _START,
        _END,
        ua_rows_sink=sink,
    )
    assert sink.done() and sink.result() == [(crawler, 12)]


def test_unfiltered_virtual_csv_skips_fact_fallback_when_backing_key_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale import dashboard as hs_dashboard

    hs_dashboard._dashboard_memo.cache.clear()
    hs_dashboard._dashboard_memo._telemetry_cache.clear()
    calls: list[str] = []

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        calls.append(sql)
        if "custom_fields['waf_sig']" in sql:
            return [{"sig": "SQLI, XSS", "cnt": 3}]
        return []

    client = FakeRealCHClient(_handler, pending=_PENDING_SNAPSHOTS["empty"])
    svc = HighScaleService("svc-waf-skip", client, b"secret", _watermark())

    # Backing key present in responses with empty top_values means zero signals; skip request_facts fallback.
    monkeypatch.setattr(
        "backend.high_scale.dashboard.query_clickhouse_aggregates_batch",
        lambda *_args, **_kwargs: {
            "cache": SimpleNamespace(top_values=(("HIT", 10),), request_count=10),
            "waf_sig_ind": SimpleNamespace(top_values=(), request_count=0),
            "waf_sig": SimpleNamespace(top_values=(), request_count=0),
        },
    )
    resp_empty = aggregates(
        svc,
        AggregatesRequest(fields=["waf_sig_ind"], include_time_series=False, include_map_data=False),
        _START,
        _END,
    )
    assert resp_empty.data["waf_sig_ind"].top == []
    assert resp_empty.data["waf_sig_ind"].total == 0
    assert not any("FROM request_facts" in sql for sql in calls)

    # Backing key absent from responses keeps the raw request_facts fallback.
    hs_dashboard._dashboard_memo.cache.clear()
    monkeypatch.setattr(
        "backend.high_scale.dashboard._aggregates_batch",
        lambda *_args, **_kwargs: {
            "cache": SimpleNamespace(top_values=(("HIT", 10),), request_count=10),
            "waf_sig_ind": SimpleNamespace(top_values=(), request_count=0),
        },
    )
    resp_fb = aggregates(
        svc,
        AggregatesRequest(fields=["waf_sig_ind"], include_time_series=False, include_map_data=False),
        _START,
        _END,
    )
    assert any("FROM request_facts" in sql for sql in calls)
    assert Counter((e.value, e.count) for e in resp_fb.data["waf_sig_ind"].top) == Counter({("SQLI", 3), ("XSS", 3)})


def test_field_values_partial_minute_splits_rollup_and_edge_facts(monkeypatch: pytest.MonkeyPatch) -> None:
    p_start = "2026-09-14T00:00:15+00:00"
    p_end = "2026-09-14T02:00:45+00:00"
    seen: list[tuple[str, dict[str, Any]]] = []

    def _handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        seen.append((sql, dict(params)))
        if "request_aggregates_1h_v2" in sql:
            return []
        if "FROM request_aggregates" in sql:
            assert params["start"] == datetime(2026, 9, 14, 0, 1, tzinfo=UTC)
            assert params["end"] == datetime(2026, 9, 14, 2, 0, tzinfo=UTC)
            dim = params.get("dimension")
            if "AS total_count" in sql:
                return [{"total_count": 300}]
            if dim == "url" and "ILIKE {search_pat:String}" in sql:
                assert params["search_pat"] == "%/api%"
                return [{"v": "/api/v1", "c": 2}]
            if dim == "url":
                return [
                    {"value": "/a", "aggregate_count": 50},
                    {"value": "/b", "aggregate_count": 30},
                    {"value": "/c", "aggregate_count": 10},
                ]
            if dim == "asn":
                return [
                    {"value": "15169", "aggregate_count": 40},
                    {"value": "7922", "aggregate_count": 20},
                ]
            if dim == "waf_sig_ind":
                return [{"value": "SQLI", "aggregate_count": 5}]
        if "FROM request_facts" in sql and "edge_0_s" in params:
            assert params["edge_0_s"] == datetime(2026, 9, 14, 0, 0, 15, tzinfo=UTC)
            assert params["edge_0_e"] == datetime(2026, 9, 14, 0, 1, 0, tzinfo=UTC)
            assert params["edge_1_s"] == datetime(2026, 9, 14, 2, 0, 0, tzinfo=UTC)
            assert params["edge_1_e"] == datetime(2026, 9, 14, 2, 0, 45, tzinfo=UTC)
            if "splitByChar(',', custom_fields['waf_sig'])" in sql:
                return [{"v": "SQLI", "c": 2}, {"v": "XSS", "c": 4}]
            if "matched_asn_strs" in params:
                assert "15169" in json.loads(params["matched_asn_strs"])
                return [{"v": "15169", "c": 7}]
            if params.get("search_pat") == "%/api%":
                return [{"v": "/api/v1", "c": 1}]
            return [{"v": "/c", "c": 60}, {"v": "/a", "c": 5}]
        if "FROM request_facts" in sql:
            return [{"v": "B", "c": 3}]
        return []

    monkeypatch.setattr("backend.high_scale.dashboard.search_matching_asn_ints", lambda _sid, _q: {15169})
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda _sid, _asns: {15169: "Google LLC"})
    client = FakeRealCHClient(_handler, pending=_PENDING_SNAPSHOTS["empty"])
    svc = HighScaleService("svc-cards", client, b"secret", _watermark())

    # Unfiltered url with limit=2 promotes /c from #3 in interior to #1 after adding edge count.
    fv_url = field_values(svc, FieldValuesRequest(field="url", limit=2), p_start, p_end)
    assert [(v.value, v.count) for v in fv_url.values] == [("/c", 70), ("/a", 55)]
    assert any("FROM request_aggregates" in s for s, _ in seen)
    assert any("FROM request_facts" in s and "edge_0_s" in p for s, p in seen)

    # Label search on asn splits interior rollup + filtered edge facts.
    seen.clear()
    fv_asn = field_values(svc, FieldValuesRequest(field="asn", search="google", limit=10), p_start, p_end)
    assert [(v.value, v.count, v.label) for v in fv_asn.values] == [(15169, 47, "Google LLC (15169)")]
    assert any("FROM request_aggregates" in s for s, _ in seen)
    assert any("FROM request_facts" in s and "matched_asn_strs" in p for s, p in seen)

    # Virtual CSV field merges interior tokens with edge ARRAY JOIN tokens.
    seen.clear()
    fv_waf = field_values(svc, FieldValuesRequest(field="waf_sig_ind", limit=10), p_start, p_end)
    assert [(v.value, v.count) for v in fv_waf.values] == [("SQLI", 7), ("XSS", 4)]
    assert any("FROM request_aggregates" in s for s, _ in seen)
    assert any("splitByChar(',', custom_fields['waf_sig'])" in s and "edge_0_s" in p for s, p in seen)

    # Plain single-field search routes interior to request_aggregates and stitches edge facts.
    seen.clear()
    fv_search = field_values(svc, FieldValuesRequest(field="url", search="/api", limit=10), p_start, p_end)
    assert [(v.value, v.count) for v in fv_search.values] == [("/api/v1", 3)]
    assert any("FROM request_aggregates" in s and "ILIKE {search_pat:String}" in s for s, _ in seen)
    assert any("FROM request_facts" in s and "edge_0_s" in p for s, p in seen)
    # Non-plain search still goes straight to full-window request_facts.
    seen.clear()
    fv_non_plain = field_values(svc, FieldValuesRequest(field="c_speed", search="B", limit=10), p_start, p_end)
    assert [(v.value, v.count) for v in fv_non_plain.values] == [("broadband", 3)]
    assert not any("FROM request_aggregates" in s for s, _ in seen)
    assert any("FROM request_facts" in s and "edge_0_s" not in p for s, p in seen)
    # Sub-minute window with no full-minute interior falls back cleanly to request_facts.
    seen.clear()
    field_values(
        svc,
        FieldValuesRequest(field="url", limit=10),
        "2026-09-14T00:00:15+00:00",
        "2026-09-14T00:01:45+00:00",
    )
    assert not any("FROM request_aggregates" in s for s, _ in seen)
    assert any("FROM request_facts" in s and "edge_0_s" not in p for s, p in seen)


@pytest.mark.no_postgres
def test_source_extents_caches_stale_unpublished_batches_and_skips_empty_domains(monkeypatch) -> None:
    from types import SimpleNamespace
    from uuid import UUID

    from backend.core.clickhouse.client import bump_batch_delete_generation
    from backend.high_scale import dashboard as hs_dashboard

    hs_dashboard._stale_unpublished_extents.clear()
    stale_bid = str(UUID(int=101))
    empty_stale_bid = str(UUID(int=102))
    active_bid = str(UUID(int=103))
    version = 1
    calls: list[str] = []

    class _RealLikeClient:
        _http = SimpleNamespace(_transport=object())
        _pub_fence_stale_s = 300

        def execute(self, sql: str, params=None):  # noqa: ARG002
            calls.append(sql)
            if "FROM high_scale_batch_publications" in sql and "is_stale" in sql:
                return [
                    {"domain": "request", "batch_id": stale_bid, "latest_version": version, "is_stale": 1},
                    {"domain": "request", "batch_id": empty_stale_bid, "latest_version": 1, "is_stale": 1},
                    {"domain": "request", "batch_id": active_bid, "latest_version": 1, "is_stale": 0},
                ]
            if ":stale:request" in sql:
                return [
                    {
                        "batch_id_str": stale_bid,
                        "total_rows": 4,
                        "earliest_log_at": "2026-12-28T05:00:00+00:00",
                        "latest_log_at": "2026-12-28T05:05:00+00:00",
                    }
                ]
            if "UNION ALL" in sql:
                return [
                    {
                        "domain": "request",
                        "part": "all",
                        "total_rows": 100,
                        "earliest_log_at": "2026-12-28T04:00:00+00:00",
                        "latest_log_at": "2026-12-28T06:00:00+00:00",
                    },
                    {"domain": "request", "part": "pending", "total_rows": 0},
                    {
                        "domain": "request",
                        "part": "unpublished",
                        "total_rows": 6,
                        "earliest_log_at": "2026-12-28T05:50:00+00:00",
                        "latest_log_at": "2026-12-28T05:55:00+00:00",
                    },
                    {"domain": "rum_vitals", "part": "all", "total_rows": 0},
                ]
            return []

    client = _RealLikeClient()
    sources = [
        hs_dashboard._ExtentSource("request", "request_facts", "request"),
        hs_dashboard._ExtentSource("rum_vitals", "rum_vitals_facts", "rum_vitals"),
    ]
    first = hs_dashboard._source_extents(client, "svc-ext", sources, tag="t1")
    assert first["request"] == (90, "2026-12-28T04:00:00+00:00", "2026-12-28T06:00:00+00:00")
    assert first["rum_vitals"] == (0, None, None)
    main_sql = next(s for s in calls if "UNION ALL" in s)
    # rum_vitals has no non-visible batches, so no unpublished branch touches rum_vitals_facts.
    assert "SELECT 'rum_vitals' AS domain, 'unpublished' AS part" not in main_sql
    # active batch is queried live; stale batches are fetched once and cached.
    assert active_bid in main_sql and stale_bid not in main_sql
    assert len([s for s in calls if ":stale:request" in s]) == 1

    # Second call hits stale cache for both non-empty and empty stale batches.
    calls.clear()
    second = hs_dashboard._source_extents(client, "svc-ext", sources, tag="t2")
    assert second == first
    assert [s for s in calls if ":stale:request" in s] == []

    # Bumping manifest_version invalidates only that stale batch.
    version = 2
    calls.clear()
    hs_dashboard._source_extents(client, "svc-ext", sources, tag="t3")
    stale_q = [s for s in calls if ":stale:request" in s]
    assert len(stale_q) == 1
    assert stale_bid in stale_q[0] and empty_stale_bid not in stale_q[0]

    # Bumping batch_delete_generation invalidates all cached stale extents.
    bump_batch_delete_generation()
    calls.clear()
    hs_dashboard._source_extents(client, "svc-ext", sources, tag="t4")
    stale_q2 = [s for s in calls if ":stale:request" in s]
    assert len(stale_q2) == 1
    assert stale_bid in stale_q2[0] and empty_stale_bid in stale_q2[0]


@pytest.mark.no_postgres
def test_source_extents_uses_array_param_and_reuses_client_empty_stale_cache() -> None:
    import json
    from types import SimpleNamespace
    from uuid import UUID

    from backend.high_scale import dashboard as hs_dashboard

    hs_dashboard._stale_unpublished_extents.clear()
    assert hs_dashboard._stale_unpublished_extents.ttl_seconds >= 86400.0
    stale_bids = [str(UUID(int=200 + i)) for i in range(40)]
    known_empty = set(stale_bids[:10])
    present = stale_bids[10]
    req_calls: list[tuple[str, dict, object]] = []
    exec_calls: list[str] = []

    class _ArrayCapableClient:
        _http = SimpleNamespace(_transport=object())
        _pub_fence_stale_s = 300

        def known_empty_stale_batches(self, service_id: str, domain: str, versions: dict[str, int]) -> set[str]:
            assert service_id == "svc-arr"
            assert domain == "request"
            return {bid for bid in versions if bid in known_empty}

        def _request(self, _op: str, *, data=None, settings=None):
            req_calls.append((data["query"], dict(data), settings))
            return [
                {
                    "batch_id_str": present,
                    "total_rows": 7,
                    "earliest_log_at": "2026-12-28T05:00:00+00:00",
                    "latest_log_at": "2026-12-28T05:05:00+00:00",
                }
            ]

        def execute(self, sql: str, params=None):  # noqa: ARG002
            exec_calls.append(sql)
            if "FROM high_scale_batch_publications" in sql and "is_stale" in sql:
                return [
                    {"domain": "request", "batch_id": bid, "latest_version": 1, "is_stale": 1} for bid in stale_bids
                ]
            if "'all' AS part" in sql:
                return [
                    {
                        "domain": "request",
                        "part": "all",
                        "total_rows": 50,
                        "earliest_log_at": "2026-12-28T04:00:00+00:00",
                        "latest_log_at": "2026-12-28T06:00:00+00:00",
                    },
                    {"domain": "request", "part": "pending", "total_rows": 0},
                ]
            raise AssertionError(f"unexpected execute SQL: {sql}")

    out = hs_dashboard._source_extents(
        _ArrayCapableClient(),
        "svc-arr",
        [hs_dashboard._ExtentSource("request", "request_facts", "request")],
        tag="t_arr",
    )
    assert out["request"] == (43, "2026-12-28T04:00:00+00:00", "2026-12-28T06:00:00+00:00")
    assert all("stale_bid" not in s for s in exec_calls)
    assert len(req_calls) == 1
    sql, data, settings = req_calls[0]
    assert "stale_bid" not in sql
    assert "high_scale_batch_publications" not in sql
    assert (
        "PREWHERE service_id={service_id:String} AND publication_state = 'visible' AND batch_id IN {batch_ids:Array(UUID)}"
        in sql
    )
    sent = set(json.loads(data["param_batch_ids"].replace("'", '"')))
    assert sent == set(stale_bids[10:])
    assert not (sent & known_empty)
    assert settings == {"max_execution_time": "120"}


@pytest.mark.no_postgres
def test_source_extents_chunks_large_stale_arrays_below_poco_form_limit() -> None:
    import json
    from types import SimpleNamespace
    from uuid import UUID

    from backend.high_scale import dashboard as hs_dashboard

    hs_dashboard._stale_unpublished_extents.clear()
    stale_bids = [str(UUID(int=5000 + i)) for i in range(4501)]
    req_calls: list[dict[str, str]] = []

    class _ChunkClient:
        _http = SimpleNamespace(_transport=object())
        _pub_fence_stale_s = 300

        def known_empty_stale_batches(self, service_id: str, domain: str, versions: dict[str, int]) -> set[str]:
            return set()

        def _request(self, _op: str, *, data=None, settings=None):  # noqa: ARG002
            req_calls.append(dict(data))
            return []

        def execute(self, sql: str, params=None):  # noqa: ARG002
            if "FROM high_scale_batch_publications" in sql and "is_stale" in sql:
                return [
                    {"domain": "request", "batch_id": bid, "latest_version": 1, "is_stale": 1} for bid in stale_bids
                ]
            if "UNION ALL" in sql:
                return [{"domain": "request", "part": "all", "total_rows": 0}]
            raise AssertionError(f"unexpected execute SQL: {sql}")

    hs_dashboard._source_extents(
        _ChunkClient(),
        "svc-chunk",
        [hs_dashboard._ExtentSource("request", "request_facts", "request")],
        tag="t_chunk",
    )
    assert len(req_calls) == 1
    data = req_calls[0]
    assert "arrayConcat({b0:Array(UUID)}, {b1:Array(UUID)}, {b2:Array(UUID)})" in data["query"]
    assert "param_batch_ids" not in data
    seen_ids: list[str] = []
    for idx in range(3):
        raw = data[f"param_b{idx}"]
        assert len(raw) <= 131_072
        seen_ids.extend(json.loads(raw.replace("'", '"')))
    assert set(seen_ids) == set(stale_bids)

    # Above 16 chunks (32,000 UUIDs), split into bounded queries of at most 16 chunks each.
    hs_dashboard._stale_unpublished_extents.clear()
    req_calls.clear()
    huge_bids = [str(UUID(int=100_000 + i)) for i in range(32_001)]
    stale_bids = huge_bids
    hs_dashboard._source_extents(
        _ChunkClient(),
        "svc-chunk-huge",
        [hs_dashboard._ExtentSource("request", "request_facts", "request")],
        tag="t_chunk_huge",
    )
    assert len(req_calls) == 2
    first_data, second_data = req_calls
    assert "arrayConcat(" in first_data["query"]
    assert "param_batch_ids" not in first_data
    huge_seen: list[str] = []
    for idx in range(16):
        raw = first_data[f"param_b{idx}"]
        assert len(raw) <= 131_072
        huge_seen.extend(json.loads(raw.replace("'", '"')))
    assert "param_b16" not in first_data
    assert "arrayConcat(" not in second_data["query"]
    assert "batch_id IN {batch_ids:Array(UUID)}" in second_data["query"]
    assert len(second_data["param_batch_ids"]) <= 131_072
    huge_seen.extend(json.loads(second_data["param_batch_ids"].replace("'", '"')))
    assert set(huge_seen) == set(huge_bids)


@pytest.mark.no_postgres
@pytest.mark.parametrize("analyzer", [0, 1])
def test_source_extents_stale_array_concat_chdb_parity(analyzer: int) -> None:
    import json
    from types import SimpleNamespace
    from uuid import UUID

    chdb = pytest.importorskip("chdb.session")
    from backend.core.clickhouse.client import batch_delete_generation
    from backend.core.clickhouse.params import _parameter
    from backend.high_scale import dashboard as hs_dashboard
    from backend.repositories.utils.response_cache import client_cache_token

    hs_dashboard._stale_unpublished_extents.clear()
    hs_dashboard._partition_row_counts.clear()
    stale_bids = sorted(str(UUID(int=80_000 + i)) for i in range(2005))
    pub_bid = str(UUID(int=79_999))
    pend_bid = str(UUID(int=79_998))
    stale_edge_early = stale_bids[0]
    stale_mid = stale_bids[1]
    stale_edge_late = stale_bids[2002]
    d_base = (datetime.now(UTC) - timedelta(days=2)).strftime("%Y-%m-%d")

    session = chdb.Session()
    try:
        session.query(f"SET session_timezone='UTC', enable_analyzer={analyzer}")
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, manifest_version UInt64, "
            "publication_state String, updated_at DateTime('UTC')"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        session.query(
            "CREATE TABLE request_facts ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), batch_id UUID, publication_state String"
            ") ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_timestamp) "
            "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('svc-sc', 'request', 1, '{pub_bid}', 1, 'visible', '{d_base} 01:00:00')"
        )
        old_ts = f"{d_base} 00:00:00"
        stale_pub_rows = ", ".join(f"('svc-sc', 'request', 1, '{bid}', 1, 'pending', '{old_ts}')" for bid in stale_bids)
        session.query(f"INSERT INTO high_scale_batch_publications VALUES {stale_pub_rows}")
        session.query(
            "INSERT INTO request_facts VALUES "
            f"('svc-sc', '{d_base} 01:00:00.000', '{stale_edge_early}', 'visible'), "
            f"('svc-sc', '{d_base} 02:00:00.000', '{stale_edge_early}', 'visible'), "
            f"('svc-sc', '{d_base} 03:00:00.000', '{pub_bid}', 'visible'), "
            f"('svc-sc', '{d_base} 04:00:00.000', '{stale_mid}', 'visible'), "
            f"('svc-sc', '{d_base} 05:00:00.000', '{pub_bid}', 'visible'), "
            f"('svc-sc', '{d_base} 06:00:00.000', '{stale_edge_late}', 'visible'), "
            f"('svc-sc', '{d_base} 07:00:00.000', '{stale_edge_late}', 'visible'), "
            f"('svc-sc', '{d_base} 08:00:00.000', '{stale_edge_late}', 'visible'), "
            f"('svc-sc', '{d_base} 04:30:00.000', '{stale_edge_late}', 'pending'), "
            f"('svc-sc', '{d_base} 09:00:00.000', '{pend_bid}', 'pending'), "
            f"('svc-other', '{d_base} 01:00:00.000', '{stale_edge_early}', 'visible')"
        )
        req_calls: list[dict[str, str]] = []

        class _ChdbArrayClient:
            _http = SimpleNamespace(_transport=object())
            _pub_fence_stale_s = 300

            def execute(self, sql: str, params=None):
                encoded = {k: _parameter(v) for k, v in (params or {}).items()}
                raw = str(session.query(sql, "JSON", params=encoded))
                return json.loads(raw)["data"] if raw.strip() else []

            def _request(self, _op: str, *, data=None, settings=None):  # noqa: ARG002
                req_calls.append(dict(data))
                ch_params = {k.removeprefix("param_"): v for k, v in data.items() if k.startswith("param_")}
                raw = str(session.query(data["query"], "JSON", params=ch_params))
                return json.loads(raw)["data"] if raw.strip() else []

        client = _ChdbArrayClient()
        src = [hs_dashboard._ExtentSource("request", "request_facts", "request")]
        out = hs_dashboard._source_extents(client, "svc-sc", src, tag="chdb_sc1")
        assert out["request"] == (2, f"{d_base}T03:00:00+00:00", f"{d_base}T05:00:00+00:00")
        assert len(req_calls) == 1
        data = req_calls[0]
        assert "arrayConcat({b0:Array(UUID)}, {b1:Array(UUID)})" in data["query"]
        assert len(data["param_b0"]) <= 131_072
        assert len(data["param_b1"]) <= 131_072
        token = client_cache_token(client)
        delete_gen = batch_delete_generation()
        assert hs_dashboard._stale_unpublished_extents[
            (token, "svc-sc", "request_facts", delete_gen, stale_edge_early, 1)
        ] == (
            2,
            f"{d_base}T01:00:00+00:00",
            f"{d_base}T02:00:00+00:00",
        )
        assert hs_dashboard._stale_unpublished_extents[
            (token, "svc-sc", "request_facts", delete_gen, stale_mid, 1)
        ] == (
            1,
            f"{d_base}T04:00:00+00:00",
            f"{d_base}T04:00:00+00:00",
        )
        assert hs_dashboard._stale_unpublished_extents[
            (token, "svc-sc", "request_facts", delete_gen, stale_edge_late, 1)
        ] == (
            3,
            f"{d_base}T06:00:00+00:00",
            f"{d_base}T08:00:00+00:00",
        )
        assert hs_dashboard._stale_unpublished_extents[
            (token, "svc-sc", "request_facts", delete_gen, stale_bids[500], 1)
        ] == (
            0,
            None,
            None,
        )

        # Second call hits the per-batch cache and issues zero stale array queries.
        req_calls.clear()
        out2 = hs_dashboard._source_extents(client, "svc-sc", src, tag="chdb_sc2")
        assert out2 == out
        assert req_calls == []
    finally:
        session.close()


@pytest.mark.no_postgres
def test_fetch_non_visible_batches_delegates_to_client_and_falls_back_to_final() -> None:
    from uuid import UUID

    from backend.high_scale import dashboard as hs_dashboard

    bid = str(UUID(int=77))
    delegated_calls: list[tuple[str, tuple[str, ...]]] = []

    class _SharedClient:
        def get_non_visible_batches(
            self, service_id: str, domains: list[str]
        ) -> dict[str, dict[str, tuple[int, bool]]]:
            delegated_calls.append((service_id, tuple(domains)))
            return {"request": {bid: (3, True)}}

    assert hs_dashboard._fetch_non_visible_batches(_SharedClient(), "svc-1", ["request"]) == {
        "request": {bid: (3, True)}
    }
    assert delegated_calls == [("svc-1", ("request",))]

    fallback_sqls: list[str] = []

    class _LegacyClient:
        _pub_fence_stale_s = 300

        def execute(self, sql: str, params=None):  # noqa: ARG002
            fallback_sqls.append(sql)
            return [{"domain": "request", "batch_id": bid, "latest_version": 2, "is_stale": 1}]

    assert hs_dashboard._fetch_non_visible_batches(_LegacyClient(), "svc-1", ["request"]) == {
        "request": {bid: (2, True)}
    }
    assert len(fallback_sqls) == 1
    assert "FROM high_scale_batch_publications FINAL" in fallback_sqls[0]
    assert "PREWHERE batch_id IN" not in fallback_sqls[0]


@pytest.mark.no_postgres
def test_aggregates_batch_splits_client_ip_with_grouping_sets_on_chdb(monkeypatch) -> None:
    import json
    import re
    from types import SimpleNamespace
    from uuid import UUID

    chdb = pytest.importorskip("chdb.session")
    from backend.high_scale import dashboard as hs_dashboard

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    b_vis, b_pend = str(UUID(int=201)), str(UUID(int=202))
    wm_ip = ServingWatermark(
        service_id="svc-ip",
        domain="request",
        owner_epoch=1,
        coverage_start=datetime(2026, 12, 28, tzinfo=UTC),
        coverage_end=datetime(2026, 12, 29, tzinfo=UTC),
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=None,
        exact=True,
    )
    session = chdb.Session()
    try:
        for tbl in (
            "high_scale_batch_publications",
            "request_aggregates_v2",
            "request_aggregates_1h_v2",
            "request_aggregates_1h_v2_marker",
            "request_aggregates_1h_v2_dirty",
        ):
            session.query(f"DROP TABLE IF EXISTS {tbl}")
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id String, service_id LowCardinality(String), domain LowCardinality(String), "
            "generation String, publication_state Enum8('pending' = 1, 'visible' = 2), "
            "manifest_version UInt64"
            ") ENGINE = ReplacingMergeTree(manifest_version) "
            "ORDER BY (service_id, domain, generation, batch_id)"
        )
        session.query(
            "CREATE TABLE request_aggregates_v2 ("
            "service_id LowCardinality(String), bucket_start DateTime('UTC'), "
            "dimension LowCardinality(String), value String, request_count UInt64, "
            "w_request_count Float64 DEFAULT 0, "
            "batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2)"
            ") ENGINE = MergeTree ORDER BY (service_id, dimension, bucket_start, value, batch_id)"
        )
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{b_vis}', 'svc-ip', 'request_aggregate', '1', 'visible', 1), "
            f"('{b_pend}', 'svc-ip', 'request_aggregate', '1', 'pending', 1)"
        )
        session.query(
            "INSERT INTO request_aggregates_v2 "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
            f"('svc-ip', '2026-12-28 05:10:00', 'client_ip', '1.1.1.1', 5, '{b_vis}', 'visible'), "
            f"('svc-ip', '2026-12-28 05:20:00', 'client_ip', '1.1.1.1', 7, '{b_vis}', 'visible'), "
            f"('svc-ip', '2026-12-28 05:15:00', 'client_ip', '2.2.2.2', 9, '{b_vis}', 'visible'), "
            f"('svc-ip', '2026-12-28 05:15:00', 'client_ip', '3.3.3.3', 4, '{b_vis}', 'visible'), "
            f"('svc-ip', '2026-12-28 05:15:00', 'client_ip', '9.9.9.9', 99, '{b_pend}', 'visible'), "
            f"('svc-ip', '2026-12-28 05:15:00', 'url', '/home', 25, '{b_vis}', 'visible')"
        )
        seen_sql: list[str] = []

        class _ChdbRealLikeClient:
            _http = SimpleNamespace(_transport=object())

            def execute(self, sql: str, params=None):
                seen_sql.append(sql)
                rendered = sql
                for key, val in (params or {}).items():
                    if hasattr(val, "strftime"):
                        lit = f"'{val.strftime('%Y-%m-%d %H:%M:%S')}'"
                    else:
                        lit = "'" + str(val).replace("'", "\\'") + "'"
                    rendered = re.sub(rf"\{{{key}:[^}}]+\}}", lit, rendered)
                return list(json.loads(str(session.query(rendered, "JSON")))["data"])

        other_dims_seen: list[list[str]] = []

        def _fake_other_batch(_client, *, dimensions, **_kw):
            other_dims_seen.append(list(dimensions))
            return {d: SimpleNamespace(top_values=(("/home", 25),), request_count=25) for d in dimensions}

        monkeypatch.setattr(hs_dashboard, "query_clickhouse_aggregates_batch", _fake_other_batch)
        svc = HighScaleService(
            service_id="svc-ip",
            client=_ChdbRealLikeClient(),
            cursor_secret=b"secret",
            request_watermark=wm_ip,
        )
        # 1. Sub-hour window hits _query_client_ip_aggregate with PREWHERE, bounded GROUPING SETS, and exact fallback.
        out = hs_dashboard._aggregates_batch(
            svc,
            start_time="2026-12-28T05:05:00+00:00",
            end_time="2026-12-28T05:55:00+00:00",
            fields=["ip", "url"],
            watermark=wm_ip,
            limits={"ip": 2},
        )
        assert other_dims_seen == [["url"]]
        assert all("GROUPING SETS ((value)" not in q for q in seen_sql)
        assert any("GROUPING SETS ((is_heavy, val_key), ())" in q for q in seen_sql)
        assert all("PREWHERE service_id=" in q and "dimension='client_ip'" in q for q in seen_sql)
        assert any("uniqExact((bucket_start, batch_id)) AS n_slices" in q for q in seen_sql)
        assert len(seen_sql) == 2
        # Exact total includes 3.3.3.3 (4) even with limit=2, and excludes pending batch (99).
        assert out["ip"].request_count == 25
        assert out["ip"].top_values == (("1.1.1.1", 12), ("2.2.2.2", 9))
        assert out["url"].top_values == (("/home", 25),)

        # 2. Empty service returns 0 total and empty top_values cleanly without pass1 or fallback scans.
        seen_sql.clear()
        empty_resp = hs_dashboard._query_client_ip_aggregate(
            _ChdbRealLikeClient(),
            service_id="svc-none",
            start=None,
            end=None,
            watermark=wm_ip,
            limit=2,
        )
        assert empty_resp.request_count == 0
        assert empty_resp.top_values == ()
        assert len(seen_sql) == 1

        # 3. Heavy hitters trigger exact 2-pass pigeonhole on request_aggregates_v2 (tail IPs excluded from Pass 2).
        b_heavy = str(UUID(int=203))
        session.query(
            f"INSERT INTO high_scale_batch_publications VALUES ('{b_heavy}', 'svc-ph', 'request_aggregate', '1', 'visible', 1)"
        )
        session.query(
            "INSERT INTO request_aggregates_v2 "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
            f"('svc-ph', '2026-12-28 05:10:00', 'client_ip', '10.0.0.1', 500, '{b_heavy}', 'visible'), "
            f"('svc-ph', '2026-12-28 05:20:00', 'client_ip', '10.0.0.1', 50, '{b_heavy}', 'visible'), "
            f"('svc-ph', '2026-12-28 05:10:00', 'client_ip', '10.0.0.2', 400, '{b_heavy}', 'visible'), "
            f"('svc-ph', '2026-12-28 05:20:00', 'client_ip', '10.0.0.2', 90, '{b_heavy}', 'visible'), "
            f"('svc-ph', '2026-12-28 05:10:00', 'client_ip', '10.0.0.3', 10, '{b_heavy}', 'visible'), "
            f"('svc-ph', '2026-12-28 05:20:00', 'client_ip', '10.0.0.4', 20, '{b_heavy}', 'visible')"
        )
        seen_sql.clear()
        ph_resp = hs_dashboard._query_client_ip_aggregate(
            _ChdbRealLikeClient(),
            service_id="svc-ph",
            start=datetime(2026, 12, 28, 5, 5, tzinfo=UTC),
            end=datetime(2026, 12, 28, 5, 55, tzinfo=UTC),
            watermark=wm_ip,
            limit=2,
        )
        assert ph_resp.request_count == 1070
        assert ph_resp.top_values == (("10.0.0.1", 550), ("10.0.0.2", 490))
        assert all("GROUPING SETS ((value)" not in q for q in seen_sql)
        pass1_sqls = [q for q in seen_sql if "ph_seed" in q]
        assert len(pass1_sqls) == 1
        assert "GROUPING SETS ((is_heavy, val_key), ())" in pass1_sqls[0]
        pass2_sqls = [q for q in seen_sql if "value IN (" in q]
        assert len(pass2_sqls) == 1
        assert "10.0.0.3" not in pass2_sqls[0] and "10.0.0.4" not in pass2_sqls[0]
        assert len(seen_sql) == 2

        # 3b. If seen_slices > n_slices (duplicate row in one slice), pigeonhole falls back to exact GROUP BY value.
        b_dup = str(UUID(int=204))
        session.query(
            f"INSERT INTO high_scale_batch_publications VALUES ('{b_dup}', 'svc-dup', 'request_aggregate', '1', 'visible', 1)"
        )
        session.query(
            "INSERT INTO request_aggregates_v2 "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
            f"('svc-dup', '2026-12-28 05:10:00', 'client_ip', '10.0.0.1', 500, '{b_dup}', 'visible'), "
            f"('svc-dup', '2026-12-28 05:10:00', 'client_ip', '10.0.0.1', 500, '{b_dup}', 'visible'), "
            f"('svc-dup', '2026-12-28 05:10:00', 'client_ip', '10.0.0.2', 400, '{b_dup}', 'visible'), "
            f"('svc-dup', '2026-12-28 05:10:00', 'client_ip', '10.0.0.3', 10, '{b_dup}', 'visible')"
        )
        seen_sql.clear()
        dup_resp = hs_dashboard._query_client_ip_aggregate(
            _ChdbRealLikeClient(),
            service_id="svc-dup",
            start=datetime(2026, 12, 28, 5, 5, tzinfo=UTC),
            end=datetime(2026, 12, 28, 5, 55, tzinfo=UTC),
            watermark=wm_ip,
            limit=2,
        )
        assert dup_resp.request_count == 1410
        assert dup_resp.top_values == (("10.0.0.1", 1000), ("10.0.0.2", 400))
        assert any("GROUP BY value ORDER BY aggregate_count DESC" in q for q in seen_sql)

        # 4. Aligned sealed 1h and 90m windows route through request_aggregates_1h_v2 + pigeonhole with exact edge tail.
        session.query(
            "CREATE TABLE request_aggregates_1h_v2 ("
            "service_id LowCardinality(String), bucket_start DateTime('UTC'), "
            "dimension LowCardinality(String), value String, request_count UInt64, "
            "w_request_count Float64 DEFAULT 0, generation UInt64"
            ") ENGINE = MergeTree ORDER BY (service_id, dimension, bucket_start, value, generation)"
        )
        session.query(
            "CREATE TABLE request_aggregates_1h_v2_marker ("
            "service_id LowCardinality(String), bucket_start DateTime('UTC'), "
            "generation UInt64, built_at UInt64"
            ") ENGINE = MergeTree ORDER BY (service_id, bucket_start, generation)"
        )
        session.query(
            "CREATE TABLE request_aggregates_1h_v2_dirty ("
            "service_id LowCardinality(String), bucket_start DateTime('UTC'), "
            "dirty_at UInt64"
            ") ENGINE = MergeTree ORDER BY (service_id, bucket_start)"
        )
        session.query(
            "INSERT INTO request_aggregates_1h_v2 VALUES "
            "('svc-ip', '2026-12-28 05:00:00', 'client_ip', '20.0.0.1', 500, 0, 1), "
            "('svc-ip', '2026-12-28 05:00:00', 'client_ip', '20.0.0.2', 350, 0, 1), "
            "('svc-ip', '2026-12-28 05:00:00', 'client_ip', '20.0.0.3', 15, 0, 1)"
        )
        session.query("INSERT INTO request_aggregates_1h_v2_marker VALUES ('svc-ip', '2026-12-28 05:00:00', 1, 100)")
        session.query(
            "INSERT INTO request_aggregates_v2 "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
            f"('svc-ip', '2026-12-28 06:10:00', 'client_ip', '20.0.0.2', 200, '{b_vis}', 'visible')"
        )
        seen_sql.clear()
        out_1h = hs_dashboard._aggregates_batch(
            svc,
            start_time="2026-12-28T05:00:00+00:00",
            end_time="2026-12-28T06:00:00+00:00",
            fields=["ip"],
            watermark=wm_ip,
            limits={"ip": 2},
        )
        assert out_1h["ip"].request_count == 865
        assert out_1h["ip"].top_values == (("20.0.0.1", 500), ("20.0.0.2", 350))
        assert any("FROM request_aggregates_1h_v2" in q and "ph_seed" in q for q in seen_sql)

        seen_sql.clear()
        out_90m = hs_dashboard._aggregates_batch(
            svc,
            start_time="2026-12-28T05:00:00+00:00",
            end_time="2026-12-28T06:30:00+00:00",
            fields=["ip"],
            watermark=wm_ip,
            limits={"ip": 2},
        )
        assert out_90m["ip"].request_count == 1065
        assert out_90m["ip"].top_values == (("20.0.0.2", 550), ("20.0.0.1", 500))
        assert any("FROM request_aggregates_1h_v2" in q and "ph_seed" in q for q in seen_sql)
    finally:
        for tbl in (
            "high_scale_batch_publications",
            "request_aggregates_v2",
            "request_aggregates_1h_v2",
            "request_aggregates_1h_v2_marker",
            "request_aggregates_1h_v2_dirty",
        ):
            session.query(f"DROP TABLE IF EXISTS {tbl}")
        session.close()


@pytest.mark.no_postgres
@pytest.mark.parametrize("analyzer", [0, 1])
def test_every_row_extent_uses_order_by_limit_without_system_parts(analyzer: int) -> None:
    import json

    chdb = pytest.importorskip("chdb.session")
    from backend.high_scale import dashboard as hs_dashboard

    sql = hs_dashboard._every_row_extent(hs_dashboard._ExtentSource("request", "request_facts", "request"))
    assert "system.parts" not in sql
    assert "minOrNull" not in sql
    assert "maxOrNull" not in sql
    assert "ORDER BY toStartOfHour(event_timestamp) ASC, event_timestamp ASC LIMIT 1" in sql
    assert "ORDER BY toStartOfHour(event_timestamp) DESC, event_timestamp DESC LIMIT 1" in sql

    agg_sql = hs_dashboard._every_row_extent(
        hs_dashboard._ExtentSource(
            "rum_errors_aggregate", "rum_error_aggregates", "rum_errors_aggregate", "count()", "bucket_start"
        )
    )
    assert "ORDER BY bucket_start ASC LIMIT 1" in agg_sql
    assert "ORDER BY bucket_start DESC LIMIT 1" in agg_sql

    session = chdb.Session()
    try:
        session.query(f"SET session_timezone='UTC', enable_analyzer={analyzer}")
        session.query(
            "CREATE TABLE request_facts ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), "
            "publication_state Enum8('pending' = 1, 'visible' = 2)"
            ") ENGINE = MergeTree ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        session.query(
            "INSERT INTO request_facts VALUES "
            "('svc-a', '2026-12-01 03:10:00.250', 'visible'), "
            "('svc-a', '2026-12-05 11:45:00.750', 'visible')"
        )
        query = (
            f"SELECT 'request' AS domain, 'all' AS part, {sql} "
            "UNION ALL "
            "SELECT 'request' AS domain, 'pending' AS part, count() AS total_rows, "
            "min(event_timestamp) AS earliest_log_at, max(event_timestamp) AS latest_log_at "
            "FROM request_facts WHERE service_id = {service_id:String} AND publication_state != 'visible'"
        )
        rows_a = json.loads(str(session.query(query, "JSON", params={"service_id": "svc-a"})))["data"]
        by_part_a = {r["part"]: r for r in rows_a}
        assert hs_dashboard._parse_extent_row(by_part_a["all"]) == (
            2,
            "2026-12-01T03:10:00.250000+00:00",
            "2026-12-05T11:45:00.750000+00:00",
        )
        rows_empty = json.loads(str(session.query(query, "JSON", params={"service_id": "svc-empty"})))["data"]
        by_part_e = {r["part"]: r for r in rows_empty}
        assert by_part_e["all"]["earliest_log_at"] is None
        assert by_part_e["all"]["latest_log_at"] is None
        assert hs_dashboard._parse_extent_row(by_part_e["all"]) == (0, None, None)
    finally:
        session.close()


def test_header_metrics_single_flight_coalescing_zero_staleness(monkeypatch: pytest.MonkeyPatch) -> None:
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from backend.high_scale import dashboard as hs_dashboard
    from backend.repositories.utils import response_cache

    hs_dashboard._header_metrics_cache.clear()
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.is_rum_enabled", lambda _cfg: False)
    entered = threading.Event()
    release = threading.Event()
    follower_waiting = threading.Event()
    allow_follower = threading.Event()
    call_count = 0
    call_lock = threading.Lock()
    current_rows = 100

    class _NotifyWaitEvent:
        def __init__(self, inner: threading.Event, on_wait: threading.Event) -> None:
            self._inner = inner
            self._on_wait = on_wait

        def wait(self, timeout: float | None = None) -> bool:
            self._on_wait.set()
            return self._inner.wait(timeout=timeout)

        def set(self) -> None:
            self._inner.set()

    def _watch_flight(key_prefix: str) -> None:
        with response_cache._registry_lock:
            slot = next(v for k, v in response_cache._registry.items() if k.startswith(key_prefix))
            slot.event = _NotifyWaitEvent(slot.event, follower_waiting)  # type: ignore[assignment]

    class _CoalesceClient:
        def execute(self, sql: str, _params=None):
            nonlocal call_count
            if "hs_dashboard:header_metrics:all" in sql:
                with call_lock:
                    call_count += 1
                    n = call_count
                if n == 1:
                    entered.set()
                    release.wait(timeout=2.0)
                return [
                    {
                        "domain": "request",
                        "part": "all",
                        "total_rows": current_rows,
                        "earliest_log_at": datetime(2026, 12, 20, 1, 0, tzinfo=UTC),
                        "latest_log_at": datetime(2026, 12, 20, 2, 0, tzinfo=UTC),
                    }
                ]
            return []

    client = _CoalesceClient()
    ext_a: dict[str, Any] = {}
    ext_b: dict[str, Any] = {}

    def _run_extent(target: dict[str, Any], wait_for_leader: bool) -> None:
        if wait_for_leader:
            assert allow_follower.wait(timeout=2.0)
        target.update(hs_dashboard._query_all_source_extents(client, "svc-hm-sf", include_rum=False))

    with ThreadPoolExecutor(max_workers=2) as pool:
        fa = pool.submit(_run_extent, ext_a, False)
        fb = pool.submit(_run_extent, ext_b, True)
        assert entered.wait(timeout=2.0)
        _watch_flight("hs_header_extents:")
        allow_follower.set()
        assert follower_waiting.wait(timeout=2.0)
        release.set()
        fa.result(timeout=3.0)
        fb.result(timeout=3.0)

    assert call_count == 1
    assert ext_a["request"][0] == 100
    assert ext_b["request"][0] == 100

    # Zero staleness: after the in-flight query finishes, the next call hits ClickHouse fresh.
    current_rows = 105
    ext_c = hs_dashboard._query_all_source_extents(client, "svc-hm-sf", include_rum=False)
    assert call_count == 2
    assert ext_c["request"][0] == 105

    # Cold header_metrics also coalesces concurrent callers without reusing an earlier result once cache is cleared.
    call_count = 0
    current_rows = 200
    entered.clear()
    release.clear()
    follower_waiting.clear()
    allow_follower.clear()
    hs_dashboard._header_metrics_cache.clear()
    svc = HighScaleService(service_id="svc-hm-sf", client=client, cursor_secret=b"s", request_watermark=None)

    def _run_hm(wait_for_leader: bool) -> dict[str, Any]:
        if wait_for_leader:
            assert allow_follower.wait(timeout=2.0)
        return hs_dashboard.header_metrics(svc)

    with ThreadPoolExecutor(max_workers=2) as pool:
        ha = pool.submit(_run_hm, False)
        hb = pool.submit(_run_hm, True)
        assert entered.wait(timeout=2.0)
        _watch_flight("hs_header_metrics:")
        allow_follower.set()
        assert follower_waiting.wait(timeout=2.0)
        release.set()
        res_a = ha.result(timeout=3.0)
        res_b = hb.result(timeout=3.0)

    assert call_count == 1
    assert res_a["local_rows"] == 200
    assert res_b["local_rows"] == 200
    assert res_a is not res_b
    hs_dashboard._header_metrics_cache.clear()
    current_rows = 207
    assert hs_dashboard.header_metrics(svc)["local_rows"] == 207
    assert call_count == 2


def test_query_client_ip_aggregate_skips_pass1_when_seed_times_slices_exceeds_bound() -> None:
    from backend.high_scale import dashboard as hs_dashboard

    seen_sql: list[str] = []

    class _MockIPClient:
        def execute(self, sql: str, _params=None):
            seen_sql.append(sql)
            if "uniqExact((bucket_start, batch_id)) AS n_slices" in sql:
                # seed=100, n_slices=10 -> seed * n_slices = 1000 >= total/limit = 5000/10 = 500
                return [
                    {
                        "is_total": 1,
                        "is_heavy": 0,
                        "val_key": "",
                        "observed_w": 5000.0,
                        "seen_slices": 10,
                        "n_slices": 10,
                    },
                    {
                        "is_total": 0,
                        "is_heavy": 1,
                        "val_key": "198.51.100.1",
                        "observed_w": 400.0,
                        "seen_slices": 4,
                        "n_slices": 4,
                    },
                ]
            if "value IN (" in sql:
                raise AssertionError("pass2_sql must be skipped when seed * n_slices exceeds total/limit")
            return [{"value": "198.51.100.1", "aggregate_count": 400.0}]

    wm_ip = ServingWatermark(
        service_id="svc-ip-skip",
        domain="request",
        owner_epoch=1,
        coverage_start=datetime(2026, 12, 20, tzinfo=UTC),
        coverage_end=datetime(2026, 12, 21, tzinfo=UTC),
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=None,
        exact=True,
    )
    resp = hs_dashboard._query_client_ip_aggregate(
        _MockIPClient(),
        service_id="svc-ip-skip",
        start=datetime(2026, 12, 20, 0, 0, tzinfo=UTC),
        end=datetime(2026, 12, 20, 1, 0, tzinfo=UTC),
        watermark=wm_ip,
        limit=10,
    )
    assert resp.request_count == 5000
    assert resp.top_values == (("198.51.100.1", 400),)
    assert len(seen_sql) == 2
    assert not any("value IN (" in q for q in seen_sql)


@pytest.mark.no_postgres
def test_source_extents_caches_closed_partitions_and_invalidates_on_sig_and_delete_gen() -> None:
    from types import SimpleNamespace
    from uuid import UUID

    from backend.core.clickhouse.client import bump_batch_delete_generation
    from backend.high_scale import dashboard as hs_dashboard

    hs_dashboard._partition_row_counts.clear()
    hs_dashboard._stale_unpublished_extents.clear()
    today = datetime.now(UTC).strftime("%Y%m%d")
    closed_a = (datetime.now(UTC) - timedelta(days=2)).strftime("%Y%m%d")
    closed_b = (datetime.now(UTC) - timedelta(days=1)).strftime("%Y%m%d")
    active_bid = str(UUID(int=202))
    sigs: dict[str, tuple[int, int, int, int]] = {
        closed_a: (1, 100, 1000, 111),
        closed_b: (1, 200, 2000, 222),
        today: (1, 50, 3000, 333),
    }
    raw_counts: dict[str, dict[str, int]] = {
        "svc-a": {closed_a: 60, closed_b: 80, today: 15},
        "svc-b": {closed_a: 40, closed_b: 120, today: 35},
    }
    non_vis: list[dict[str, Any]] = []
    unpub_count = 0
    parts_error = False
    bad_partition = False
    calls: list[str] = []

    class _PartitionAwareClient:
        _http = SimpleNamespace(_transport=object())
        _pub_fence_stale_s = 300

        def execute(self, sql: str, params=None):
            calls.append(sql)
            if "FROM high_scale_batch_publications" in sql:
                return list(non_vis)
            if "FROM system.parts" in sql:
                if parts_error:
                    raise RuntimeError("system.parts denied")
                if bad_partition:
                    return [
                        {
                            "table": "request_facts_v2",
                            "partition": "tuple()",
                            "part_count": 1,
                            "total_part_rows": 1,
                            "max_mod": 1,
                            "parts_sig": 1,
                        }
                    ]
                return [
                    {
                        "table": "request_facts_v2",
                        "partition": p,
                        "part_count": pc,
                        "total_part_rows": tr,
                        "max_mod": mm,
                        "parts_sig": ps,
                    }
                    for p, (pc, tr, mm, ps) in sigs.items()
                ]
            if ":parts_count:request" in sql:
                sid = str((params or {}).get("service_id") or "")
                return [
                    {"partition_id": p, "total_rows": cnt}
                    for p, cnt in raw_counts.get(sid, {}).items()
                    if f"'{p}'" in sql
                ]
            if "'all' AS part" in sql:
                sid = str((params or {}).get("service_id") or "")
                total_match = re.search(r"toUInt64\((\d+)\) AS total_rows", sql)
                all_total = int(total_match.group(1)) if total_match else sum(raw_counts.get(sid, {}).values())
                out = [
                    {
                        "domain": "request",
                        "part": "all",
                        "total_rows": all_total,
                        "earliest_log_at": "2026-12-28T01:00:00+00:00",
                        "latest_log_at": "2026-12-30T12:00:00+00:00",
                    }
                ]
                if "'unpublished' AS part" in sql:
                    out.append({"domain": "request", "part": "unpublished", "total_rows": unpub_count})
                return out
            return []

    client = _PartitionAwareClient()
    src = [hs_dashboard._ExtentSource("request", "request_facts_v2", "request")]

    # Cold call scans both closed partitions and today.
    r1 = hs_dashboard._source_extents(client, "svc-a", src, tag="t_pc1")
    assert r1["request"][0] == 155
    pc_sql1 = [s for s in calls if ":parts_count:request" in s]
    assert len(pc_sql1) == 1
    assert closed_a in pc_sql1[0] and closed_b in pc_sql1[0] and today in pc_sql1[0]

    # Warm call scans ONLY today's open partition.
    calls.clear()
    raw_counts["svc-a"][today] = 22
    r2 = hs_dashboard._source_extents(client, "svc-a", src, tag="t_pc2")
    assert r2["request"][0] == 162
    pc_sql2 = [s for s in calls if ":parts_count:request" in s]
    assert len(pc_sql2) == 1
    assert closed_a not in pc_sql2[0] and closed_b not in pc_sql2[0] and today in pc_sql2[0]

    # Multi-tenant isolation: svc-b does not reuse svc-a's cached counts.
    calls.clear()
    rb = hs_dashboard._source_extents(client, "svc-b", src, tag="t_pcb")
    assert rb["request"][0] == 195

    # Active non-visible batch is still subtracted live from cached raw total.
    calls.clear()
    non_vis.append({"domain": "request", "batch_id": active_bid, "latest_version": 1, "is_stale": 0})
    unpub_count = 12
    r_nv = hs_dashboard._source_extents(client, "svc-a", src, tag="t_pcnv")
    assert r_nv["request"][0] == 150
    non_vis.clear()
    unpub_count = 0

    # Part-set signature change on closed_a invalidates ONLY closed_a.
    sigs[closed_a] = (2, 105, 1050, 999)
    raw_counts["svc-a"][closed_a] = 65
    calls.clear()
    r3 = hs_dashboard._source_extents(client, "svc-a", src, tag="t_pc3")
    assert r3["request"][0] == 167
    pc_sql3 = [s for s in calls if ":parts_count:request" in s]
    assert closed_a in pc_sql3[0] and closed_b not in pc_sql3[0] and today in pc_sql3[0]

    # delete_gen bump invalidates all closed partitions.
    bump_batch_delete_generation()
    calls.clear()
    hs_dashboard._source_extents(client, "svc-a", src, tag="t_pc4")
    pc_sql4 = [s for s in calls if ":parts_count:request" in s]
    assert closed_a in pc_sql4[0] and closed_b in pc_sql4[0] and today in pc_sql4[0]

    # Zero-row tenant skips UNION ALL extent scan completely.
    raw_counts["svc-empty"] = {}
    calls.clear()
    re_res = hs_dashboard._source_extents(client, "svc-empty", src, tag="t_pce")
    assert re_res["request"] == (0, None, None)
    assert not any("'all' AS part" in s for s in calls)

    # Non-YYYYMMDD partition or system.parts error falls back to _every_row_extent.
    bad_partition = True
    calls.clear()
    r_bad = hs_dashboard._source_extents(client, "svc-a", src, tag="t_pcbad")
    assert r_bad["request"][0] == 167
    assert any("(SELECT count() FROM request_facts_v2" in s for s in calls)
    bad_partition = False
    parts_error = True
    calls.clear()
    r_err = hs_dashboard._source_extents(client, "svc-a", src, tag="t_pcerr")
    assert r_err["request"][0] == 167
    assert any("(SELECT count() FROM request_facts_v2" in s for s in calls)


@pytest.mark.no_postgres
@pytest.mark.parametrize("analyzer", [0, 1])
def test_source_extents_partition_cache_chdb_parity(analyzer: int) -> None:
    import json
    from types import SimpleNamespace

    chdb = pytest.importorskip("chdb.session")
    from backend.core.clickhouse.params import _parameter
    from backend.high_scale import dashboard as hs_dashboard

    hs_dashboard._partition_row_counts.clear()
    d_old1 = (datetime.now(UTC) - timedelta(days=3)).strftime("%Y-%m-%d")
    d_old2 = (datetime.now(UTC) - timedelta(days=2)).strftime("%Y-%m-%d")
    d_today = datetime.now(UTC).strftime("%Y-%m-%d")
    p_old1 = d_old1.replace("-", "")
    p_old2 = d_old2.replace("-", "")
    p_today = d_today.replace("-", "")

    session = chdb.Session()
    try:
        session.query(f"SET session_timezone='UTC', enable_analyzer={analyzer}")
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, manifest_version UInt64, "
            "publication_state String, updated_at DateTime('UTC')"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        session.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), batch_id UUID"
            ") ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_timestamp) "
            "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        bid = "00000000-0000-0000-0000-000000000301"
        session.query(
            f"INSERT INTO request_facts_v2 VALUES "
            f"('svc-a', '{d_old1} 05:00:00.000', '{bid}'), "
            f"('svc-a', '{d_old1} 06:00:00.000', '{bid}'), "
            f"('svc-a', '{d_old2} 07:00:00.000', '{bid}'), "
            f"('svc-a', '{d_today} 01:00:00.000', '{bid}'), "
            f"('svc-b', '{d_old1} 08:00:00.000', '{bid}')"
        )
        executed: list[str] = []

        class _ChdbClient:
            _http = SimpleNamespace(_transport=object())
            _pub_fence_stale_s = 300

            def execute(self, sql: str, params=None):
                executed.append(sql)
                encoded = {k: _parameter(v) for k, v in (params or {}).items()}
                raw = str(session.query(sql, "JSON", params=encoded))
                return json.loads(raw)["data"] if raw.strip() else []

        client = _ChdbClient()
        src = [hs_dashboard._ExtentSource("request", "request_facts_v2", "request")]
        first = hs_dashboard._source_extents(client, "svc-a", src, tag="chdb_pc1")
        assert first["request"][0] == 4
        assert first["request"][1] == f"{d_old1}T05:00:00+00:00"
        assert first["request"][2] == f"{d_today}T01:00:00+00:00"
        pc1 = [s for s in executed if ":parts_count:request" in s]
        assert p_old1 in pc1[0] and p_old2 in pc1[0] and p_today in pc1[0]

        executed.clear()
        second = hs_dashboard._source_extents(client, "svc-a", src, tag="chdb_pc2")
        assert second == first
        pc2 = [s for s in executed if ":parts_count:request" in s]
        assert p_old1 not in pc2[0] and p_old2 not in pc2[0] and p_today in pc2[0]

        # Late row arriving in closed partition p_old1 changes system.parts signature and invalidates cache.
        session.query(f"INSERT INTO request_facts_v2 VALUES ('svc-a', '{d_old1} 09:00:00.000', '{bid}')")
        executed.clear()
        third = hs_dashboard._source_extents(client, "svc-a", src, tag="chdb_pc3")
        assert third["request"][0] == 5
        pc3 = [s for s in executed if ":parts_count:request" in s]
        assert p_old1 in pc3[0] and p_old2 not in pc3[0] and p_today in pc3[0]

        # Multi-tenant accuracy for svc-b.
        rb = hs_dashboard._source_extents(client, "svc-b", src, tag="chdb_pcb")
        assert rb["request"][0] == 1
    finally:
        session.close()


def test_dashboard_watermark_overlaps_aggregates_and_time_series(monkeypatch: pytest.MonkeyPatch) -> None:
    import threading

    from backend.high_scale import dashboard as hs_dashboard

    hs_dashboard._dashboard_memo.cache.clear()
    hs_dashboard._dashboard_memo._telemetry_cache.clear()
    monkeypatch.setattr(hs_dashboard, "_HS_DASHBOARD_CACHE_TTL", 60.0)
    monkeypatch.setattr(hs_dashboard, "can_use_hourly_rollup", lambda *_a, **_kw: None)

    wm = _watermark()
    # Barrier of 3 proves watermark, aggregates_batch, and time_series all run concurrently.
    barrier = threading.Barrier(3, timeout=3.0)
    wm_calls = 0

    def _wm_fn() -> ServingWatermark:
        nonlocal wm_calls
        wm_calls += 1
        barrier.wait()
        return wm

    def _fake_batch(*_args: Any, **kwargs: Any) -> dict[str, Any]:
        batch_wm = kwargs["watermark"]
        batch_wm.validate()
        assert batch_wm.service_id == "svc-wm-par" and batch_wm.domain == "request"
        barrier.wait()
        return {
            "cache": SimpleNamespace(top_values=(("HIT", 12),), request_count=12),
            "status": SimpleNamespace(top_values=(("200", 12),), request_count=12),
        }

    def _fake_ts(*_args: Any, **_kwargs: Any) -> list[Any]:
        barrier.wait()
        return [hs_dashboard.TimeSeriesPoint(time="2026-09-14T00:00:00+00:00", value=12.0)]

    monkeypatch.setattr(hs_dashboard, "query_clickhouse_aggregates_batch", _fake_batch)
    monkeypatch.setattr(hs_dashboard, "_time_series", _fake_ts)

    client = FakeRealCHClient(lambda _sql, _params=None: [], pending=_PENDING_SNAPSHOTS["empty"])
    svc = HighScaleService("svc-wm-par", client, b"secret", _wm_fn)
    resp = aggregates(
        svc, AggregatesRequest(fields=["cache"], include_time_series=True, include_map_data=False), _START, _END
    )

    assert wm_calls == 1
    assert resp.total_rows == 12
    assert resp.earliest_log_at == wm.coverage_start.isoformat()
    assert resp.latest_log_at == wm.coverage_end.isoformat()
    assert any(t.get("section") == "dashboard.watermark" for t in resp.section_timings)
    assert len(resp.time_series) == 1 and resp.time_series[0].value == 12.0

    # Warm cache hit must not invoke watermark_for again.
    cached_resp = aggregates(
        svc, AggregatesRequest(fields=["cache"], include_time_series=True, include_map_data=False), _START, _END
    )
    assert wm_calls == 1
    assert cached_resp.earliest_log_at == wm.coverage_start.isoformat()
    assert cached_resp.latest_log_at == wm.coverage_end.isoformat()


def test_dashboard_watermark_error_propagates_and_finishes_ua_sink(monkeypatch: pytest.MonkeyPatch) -> None:
    from concurrent.futures import Future

    from backend.high_scale import dashboard as hs_dashboard

    hs_dashboard._dashboard_memo.cache.clear()
    hs_dashboard._dashboard_memo._telemetry_cache.clear()
    monkeypatch.setattr(hs_dashboard, "_HS_DASHBOARD_CACHE_TTL", 60.0)
    monkeypatch.setattr(hs_dashboard, "can_use_hourly_rollup", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        hs_dashboard,
        "query_clickhouse_aggregates_batch",
        lambda *_a, **_kw: {
            "ua": SimpleNamespace(top_values=(("curl/8", 5),), request_count=5),
            "status": SimpleNamespace(top_values=(("200", 5),), request_count=5),
            "cache": SimpleNamespace(top_values=(("HIT", 5),), request_count=5),
        },
    )
    monkeypatch.setattr(hs_dashboard, "_time_series", lambda *_a, **_kw: [])

    def _boom() -> ServingWatermark:
        raise RuntimeError("wm down")

    client = FakeRealCHClient(lambda _sql, _params=None: [], pending=_PENDING_SNAPSHOTS["empty"])
    svc = HighScaleService("svc-wm-err", client, b"secret", _boom)
    sink: Future[list[tuple[str, int]] | None] = Future()
    with pytest.raises(RuntimeError, match="wm down"):
        hs_dashboard._dashboard_aggregates(
            svc,
            AggregatesRequest(fields=["ua"], include_time_series=False, include_map_data=False),
            _START,
            _END,
            ua_rows_sink=sink,
        )
    assert sink.done()


def test_dashboard_filtered_watermark_overlaps_fact_query(monkeypatch: pytest.MonkeyPatch) -> None:
    import threading

    from backend.high_scale import dashboard as hs_dashboard

    hs_dashboard._dashboard_memo.cache.clear()
    hs_dashboard._dashboard_memo._telemetry_cache.clear()
    monkeypatch.setattr(hs_dashboard, "_HS_DASHBOARD_CACHE_TTL", 60.0)

    wm = _watermark()
    barrier = threading.Barrier(2, timeout=3.0)

    def _wm_fn() -> ServingWatermark:
        barrier.wait()
        return wm

    def _handler(sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if "min_sample_prob" in sql:
            return [{"min_sample_prob": 1.0}]
        if "AS nn_total" in sql:
            barrier.wait()
            return [{"v": "HIT", "c": 3, "nn_total": 3}]
        if "AS c FROM" in sql:
            return [{"c": 3}]
        return []

    client = FakeRealCHClient(_handler, pending=_PENDING_SNAPSHOTS["empty"])
    svc = HighScaleService("svc-wm-filt", client, b"secret", _wm_fn)
    resp = aggregates(
        svc,
        AggregatesRequest(
            fields=["cache"],
            filters={"country": FilterSpec(mode="include", values=["US"])},
            include_time_series=False,
            include_map_data=False,
        ),
        _START,
        _END,
    )
    assert resp.total_rows == 3
    assert resp.earliest_log_at == wm.coverage_start.isoformat()
    assert resp.latest_log_at == wm.coverage_end.isoformat()
    assert any(t.get("section") == "dashboard.watermark" for t in resp.section_timings)


def test_exact_card_sql_split_prewhere_filters_empty_before_array_join() -> None:
    from backend.high_scale import dashboard as hs_dashboard

    sql = hs_dashboard._exact_card_sql(
        ["url", "ip"],
        "publication_state='visible' AND batch_id IN (SELECT batch_id FROM high_scale_batch_publications)",
        limit=250,
        prewhere=False,
        prewhere_sql="service_id={service_id:String} AND (event_timestamp >= {edge_0_s:DateTime64(3)})",
        include_totals=True,
        table="request_facts",
    )
    assert "arrayFilter(p -> p.2 != '', [" in sql
    assert "ARRAY JOIN pairs AS pair" in sql
    assert "PREWHERE service_id={service_id:String} AND (event_timestamp >= {edge_0_s:DateTime64(3)}) " in sql
    assert "WHERE publication_state='visible' AND batch_id IN (SELECT " in sql
    assert "AND v != ''" not in sql


def test_edge_facts_prewhere_low_card_map_and_ua_only_limit_chdb_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    chdb = pytest.importorskip("chdb.session")
    from concurrent.futures import Future

    from backend.high_scale import dashboard as hs_dashboard

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    hs_dashboard._dashboard_memo.cache.clear()
    hs_dashboard._dashboard_memo._telemetry_cache.clear()

    session = chdb.Session()
    try:
        session.query("SET session_timezone='UTC'")
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree ORDER BY (service_id, domain, generation, batch_id, manifest_version)"
        )
        session.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "url String, client_ip Nullable(IPv6), country LowCardinality(String), "
            "`_cf_status` Nullable(UInt16), `_cf_edge` Nullable(UInt8), "
            "`_cf_is_ipv6` Nullable(UInt8), `_cf_waf` Nullable(UInt8), "
            "`_cf_ddos_detected` Nullable(UInt8), `_cf_req_is_range` Nullable(UInt8), "
            "`_cf_sample_prob` Nullable(Float64), custom_fields Map(String, String)"
            ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
        )
        vis_bid = "00000000-0000-0000-0000-000000000001"
        hid_bid = "00000000-0000-0000-0000-000000000002"
        session.query(
            f"INSERT INTO high_scale_batch_publications VALUES "
            f"('svc-e', 'request', 1, '{vis_bid}', 'visible', 1), "
            f"('svc-e', 'request', 1, '{hid_bid}', 'pending', 1)"
        )
        session.query(
            f"INSERT INTO request_facts_v2 SELECT "
            f"'svc-e', "
            f"toDateTime64('2026-09-14 00:00:15', 3, 'UTC') + toIntervalSecond(number % 40), "
            f"toUUID('{vis_bid}'), "
            f"if(number % 7 = 0, '', concat('/p/', toString(number % 300))), "
            f"if(number % 11 = 0, NULL, toIPv6(concat('::ffff:192.0.2.', toString(1 + (number % 200))))), "
            f"['US', 'GB', '', 'DE', 'FR'][1 + (number % 5)], "
            f"if(number % 9 = 0, NULL, toUInt16([200, 404, 500, 302][1 + (number % 4)])), "
            f"if(number % 6 = 0, NULL, toUInt8(number % 2)), "
            f"if(number % 8 = 0, NULL, toUInt8(number % 2)), "
            f"if(number % 10 = 0, NULL, toUInt8(number % 2)), "
            f"if(number % 12 = 0, NULL, toUInt8(number % 2)), "
            f"if(number % 13 = 0, NULL, toUInt8(number % 2)), "
            f"CAST(NULL AS Nullable(Float64)), "
            f"map("
            f"'cache', ['HIT', 'MISS', '', 'PASS'][1 + (number % 4)], "
            f"'backend', if(number % 17 = 0, '', concat('be-', toString(number % 260))), "
            f"'ua', if(number % 13 = 0, '', concat('UA/', toString(number % 320))), "
            f"'referer', if(number % 5 = 0, '', concat('https://ref/', toString(number % 280)))"
            f") FROM numbers(1200)"
        )
        session.query(
            f"INSERT INTO request_facts_v2 VALUES ("
            f"'svc-e', '2026-09-14 00:00:20.000', '{hid_bid}', '/hidden', toIPv6('::ffff:198.51.100.9'), "
            f"'ZZ', 599, 1, 0, 1, 1, 1, NULL, map('cache','HIDDEN','backend','be-hidden','ua','UA/hidden','referer',''))"
        )

        def _fmt_params(raw: dict[str, Any]) -> dict[str, Any]:
            out: dict[str, Any] = {}
            for k, v in raw.items():
                if isinstance(v, datetime):
                    out[k] = v.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                else:
                    out[k] = v
            return out

        def _run_edge(weighted_mode: bool) -> tuple[dict[str, Any], list[str]]:
            seen_sql: list[str] = []

            def _handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
                seen_sql.append(sql)
                if "request_aggregates_1h_v2" in sql:
                    return []
                if "FROM request_aggregates" in sql:
                    return [] if "AS total_count" not in sql else [{"total_count": 0}]
                if "FROM request_facts_v2" in sql:
                    res = json.loads(str(session.query(sql, "JSON", params=_fmt_params(params))))
                    return res["data"]
                return []

            client = FakeRealCHClient(_handler, pending=None)
            monkeypatch.setattr(client, "_get_pending_batches", lambda _sid: None)
            svc = HighScaleService("svc-e", client, b"secret", _watermark())
            sink: Future[list[tuple[str, int]] | None] = Future()
            fields = ["url", "ip", "ua", "referer", "country", "status", "edge", "cache", "backend"]
            if weighted_mode:
                session.query(
                    f"ALTER TABLE request_facts_v2 UPDATE `_cf_sample_prob` = "
                    f"multiIf(equals(country, 'US'), 0.25, equals(country, 'GB'), 0.5, equals(country, 'DE'), 0.3, 1.0) "
                    f"WHERE batch_id = toUUID('{vis_bid}')"
                )
            resp = hs_dashboard._dashboard_aggregates(
                svc,
                AggregatesRequest(fields=fields, chart_interval="1 hour"),
                "2026-09-14T00:00:15+00:00",
                "2026-09-14T02:00:45+00:00",
                ua_rows_sink=sink,
            )
            return {"resp": resp, "ua_sink": sink.result()}, seen_sql

        def _legacy_exact(fields: list[str], *, weighted_mode: bool) -> dict[str, tuple[list[tuple[str, int]], int]]:
            fence = (
                "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
                "WHERE service_id='svc-e' AND domain='request' "
                "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
            )
            edge_cond = (
                "service_id='svc-e' AND event_timestamp >= toDateTime64('2026-09-14 00:00:15', 3, 'UTC') "
                "AND event_timestamp < toDateTime64('2026-09-14 00:01:00', 3, 'UTC') "
                f"AND {fence}"
            )
            sql_all = hs_dashboard._exact_card_sql(
                fields,
                edge_cond,
                limit=250,
                prewhere=False,
                weighted=weighted_mode,
                include_totals=True,
                table="request_facts_v2",
            )
            rows = json.loads(str(session.query(sql_all, "JSON")))["data"]
            out: dict[str, tuple[list[tuple[str, int]], int]] = {}
            for r in rows:
                fn = str(r["field_name"])
                items, _ = out.setdefault(fn, ([], int(r["nn_total"])))
                items.append((str(r["v"]), int(r["c"])))
            ua_sql = hs_dashboard._exact_card_sql(
                ["ua"],
                edge_cond,
                limit=2001,
                prewhere=False,
                weighted=weighted_mode,
                include_totals=True,
                table="request_facts_v2",
            )
            ua_rows = json.loads(str(session.query(ua_sql, "JSON")))["data"]
            out["ua"] = ([(str(r["v"]), int(r["c"])) for r in ua_rows], int(ua_rows[0]["nn_total"]))
            return out

        def _assert_sql_invariants(fact_sqls: list[str], *, weighted_mode: bool) -> None:
            for sql in fact_sqls:
                assert "PREWHERE service_id={service_id:String} AND (" in sql, sql
                assert "WHERE batch_id IN (SELECT batch_id FROM high_scale_batch_publications" in sql, sql
                pre_part = sql.split("WHERE batch_id IN", 1)[0]
                assert "high_scale_batch_publications" not in pre_part, sql
            low_sqls = [s for s in fact_sqls if ("sumMapIf(map(" if weighted_mode else "sumMapIf(map(") in s]
            assert len(low_sqls) == 1
            assert "ARRAY JOIN" not in low_sqls[0]
            assert "OVER (" not in low_sqls[0]
            high_sqls = [s for s in fact_sqls if "ARRAY JOIN pairs AS pair" in s]
            assert len(high_sqls) == 1
            assert "LIMIT 250 BY field_name" in high_sqls[0]
            assert "LIMIT 2001" not in high_sqls[0]
            assert "arrayFilter(p -> p.2 != '', [" in high_sqls[0]
            ua_sqls = [s for s in fact_sqls if "LIMIT 2001" in s]
            assert len(ua_sqls) == 1
            assert "ARRAY JOIN" not in ua_sqls[0]

        for weighted_mode in (False, True):
            hs_dashboard._dashboard_memo.cache.clear()
            got, seen_sql = _run_edge(weighted_mode)
            fact_sqls = [s for s in seen_sql if "FROM request_facts_v2" in s and "edge_0_s" in s]
            if weighted_mode:
                fact_sqls = [s for s in fact_sqls if "__min_sample_prob__" not in s]
            _assert_sql_invariants(fact_sqls, weighted_mode=weighted_mode)
            expected = _legacy_exact(
                ["url", "ip", "ua", "referer", "country", "status", "edge", "cache", "backend"],
                weighted_mode=weighted_mode,
            )
            resp = got["resp"]
            for f in ("url", "ip", "ua", "referer", "country", "status", "edge", "cache", "backend"):
                exp_entries, exp_total = expected[f]
                assert resp.data[f].total == exp_total, (weighted_mode, f)
                exp_top10 = [(e[0], e[1]) for e in exp_entries[:10]]
                got_top10 = [(str(x.value).lower() if f == "edge" else str(x.value), x.count) for x in resp.data[f].top]
                assert got_top10 == exp_top10, (weighted_mode, f, got_top10, exp_top10)
            assert len(got["ua_sink"]) == 320
            assert got["ua_sink"] == expected["ua"][0]
            assert all(k != "ZZ" for k, _ in expected["country"][0])
            assert all(k != "/hidden" for k, _ in expected["url"][0])
            assert resp.map_data
            assert all(m.country != "ZZ" for m in resp.map_data)
            assert {m.country: m.count for m in resp.map_data} == dict(expected["country"][0])
    finally:
        session.close()
