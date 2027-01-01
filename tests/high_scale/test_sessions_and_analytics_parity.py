from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.client import PendingBatchSnapshot
from backend.core.rum_ingest import _parse_rum_line
from backend.high_scale import cmcd as hs_cmcd
from backend.high_scale import dashboard as hs_dashboard
from backend.high_scale import performance as hs_performance
from backend.high_scale import rum as hs_rum
from backend.high_scale.archive import HighScaleBatch, ServingWatermark
from backend.high_scale.archive.clickhouse_batch import _rows_for_domain
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.query import _normalize_serving_fields
from backend.models.analytics import AggregatesRequest, CmcdRequest, FieldValuesRequest, SessionsRequest
from backend.models.common import FilterSpec
from tests.high_scale._ch_test_helpers import FakeRealCHClient

pytestmark = pytest.mark.no_postgres


class _PredicateClient:
    def __init__(self, handler=None) -> None:
        self.calls: list[tuple[str, dict[str, Any] | None]] = []
        self._handler = handler

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(params) if params is not None else None))
        if self._handler is not None:
            return self._handler(sql, params or {})
        return []


def _service(client: Any, *, start: datetime | None = None, end: datetime | None = None) -> HighScaleService:
    s = start or datetime(2026, 10, 23, 16, 0, 0, tzinfo=UTC)
    e = end or datetime(2026, 10, 23, 18, 0, 0, tzinfo=UTC)
    return HighScaleService(
        service_id="svc-parity-test",
        client=client,
        cursor_secret=b"parity-secret",
        request_watermark=ServingWatermark("svc-parity-test", "request", 1, s, e, None, None, None, True),
    )


@pytest.mark.parametrize("metric", ["ttfb", "ttfb_ms", "req_size"])
def test_dashboard_missing_metric_buckets_are_not_zeros_or_lost_requests(metric: str) -> None:
    client = _PredicateClient(
        lambda sql, p: [
            {"bucket_start": "2026-10-23T16:00:00Z", "value": None, "_bucket_cnt": 17},
            {"bucket_start": "2026-10-23T16:01:00Z", "value": 0, "_bucket_cnt": 3},
        ]
    )
    args = (_service(client), None, None, "1 minute", metric, "1=1", {})
    plain = hs_dashboard._facts_time_series(*args)
    counted, total = hs_dashboard._facts_time_series_with_count(*args)
    assert plain == counted and [point.value for point in plain] == [0.0]
    assert "16:01" in plain[0].time and total == 20
    assert len(client.calls) == 2
    for sql, _ in client.calls:
        assert "ifNull(quantile" not in sql and "groupBitAnd(capture_v1)" in sql


def test_dashboard_half_open_window_excludes_exact_end_everywhere() -> None:
    start = datetime(2026, 10, 23, 16, 0, 0, tzinfo=UTC)
    end = datetime(2026, 10, 23, 18, 0, 0, tzinfo=UTC)

    def _handle(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "FROM request_aggregates" in sql and "chart_bucket" in sql:
            return [{"chart_bucket": "2026-10-23T16:00:00Z", "value": 5}]
        if "FROM request_aggregates" in sql and "GROUP BY dimension, value" in sql:
            return [
                {"dimension": "url", "value": "/a", "aggregate_count": 4, "dim_total": 4},
                {"dimension": "country", "value": "US", "aggregate_count": 5, "dim_total": 5},
                {"dimension": "cache", "value": "HIT", "aggregate_count": 5, "dim_total": 5},
            ]
        return []

    client = _PredicateClient(_handle)
    svc = _service(client, start=start, end=end)
    res = hs_dashboard.dashboard_aggregates(
        svc,
        AggregatesRequest(
            fields=["url"], sections=["core", "topten"], chart_metric="requests", chart_interval="1 minute"
        ),
        start.isoformat(),
        end.isoformat(),
    )
    assert res.total_rows == 5
    assert res.data["url"].total == 4
    assert not any("end_exact" in (p or {}) for _, p in client.calls)
    for sql, params in client.calls:
        if "FROM request_aggregates" in sql:
            assert "bucket_start < {end:DateTime64(3)}" in sql
            assert params and params["end"] == end

    client.calls.clear()
    hs_dashboard.dashboard_aggregates(
        svc,
        AggregatesRequest(
            fields=["url"],
            filters={"status": FilterSpec(mode="include", values=["200"])},
            chart_metric="p95_latency",
            chart_interval="1 minute",
        ),
        start.isoformat(),
        end.isoformat(),
    )
    fact_calls = [(sql, p) for sql, p in client.calls if "FROM request_facts" in sql]
    assert fact_calls
    for sql, _ in fact_calls:
        assert "event_timestamp < {end_upper:DateTime64(3)}" in sql
        assert "event_timestamp <= {end_upper:DateTime64(3)}" not in sql

    client.calls.clear()
    hs_dashboard.field_values(svc, FieldValuesRequest(field="url", search="a"), start.isoformat(), end.isoformat())
    for sql, _ in client.calls:
        if "event_timestamp" in sql:
            assert "event_timestamp < {end_upper:DateTime64(3)}" in sql
            assert "event_timestamp <= {end_upper:DateTime64(3)}" not in sql


@pytest.mark.parametrize(
    ("metric", "expected_tokens"),
    [
        ("p50_latency", ("quantile", "0.5", "elapsed")),
        ("p95_latency", ("quantile", "0.95", "elapsed")),
        ("p99_latency", ("quantile", "0.99", "elapsed")),
        ("ttfb", ("quantile", "0.95", "ottfb", "ttfb")),
        ("ttfb_ms", ("quantile", "0.5", "ttfb")),
        ("req_size", ("quantile", "0.5", "req_bytes", "req_header_bytes")),
        ("throughput", ("resp_bytes", "HIT")),
    ],
)
def test_dashboard_facts_time_series_implements_all_chart_metrics(
    metric: str, expected_tokens: tuple[str, ...]
) -> None:
    client = _PredicateClient(
        lambda sql, p: [{"bucket_start": "2026-10-23T16:00:00Z", "value": 12.5, "_bucket_cnt": 3}]
    )
    svc = _service(client)
    pts = hs_dashboard._facts_time_series(
        svc,
        "2026-10-23T16:00:00Z",
        "2026-10-23T18:00:00Z",
        "1 minute",
        metric,
        "service_id={service_id:String}",
        {"service_id": "svc-parity-test"},
    )
    assert pts and pts[0].value == 12.5
    sql, _ = client.calls[0]
    for tok in expected_tokens:
        assert tok in sql, f"metric={metric} missing {tok!r} in SQL: {sql}"
    assert "AS value" in sql

    client.calls.clear()
    pts2, cnt = hs_dashboard._facts_time_series_with_count(
        svc,
        "2026-10-23T16:00:00Z",
        "2026-10-23T18:00:00Z",
        "1 minute",
        metric,
        "service_id={service_id:String}",
        {"service_id": "svc-parity-test"},
    )
    assert cnt == 3 and pts2[0].value == 12.5
    sql2, _ = client.calls[0]
    for tok in expected_tokens:
        assert tok in sql2


def test_dashboard_map_data_returns_more_than_ten_countries() -> None:
    countries = [(f"C{i:02d}", 100 - i) for i in range(15)]

    def _handle(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "FROM request_facts" in sql and "field_name" in sql:
            out = [{"field_name": "url", "v": "/a", "c": 500}]
            out.extend({"field_name": "country", "v": c, "c": cnt} for c, cnt in countries)
            return out
        if "FROM request_facts" in sql and "GROUP BY v" in sql:
            if "country AS v" in sql or "country" in sql and "url AS v" not in sql:
                return [{"v": c, "c": cnt} for c, cnt in countries]
            return [{"v": "/a", "c": 500}]
        if "FROM request_facts" in sql and "count() AS c" in sql:
            return [{"c": 500}]
        if "FROM request_facts" in sql:
            return [{"bucket_start": "2026-10-23T16:00:00Z", "value": 500, "_bucket_cnt": 500}]
        return []

    client = _PredicateClient(_handle)
    svc = _service(client)
    res = hs_dashboard.dashboard_aggregates(
        svc,
        AggregatesRequest(
            fields=["url", "country"],
            filters={"status": FilterSpec(mode="include", values=["200"])},
            sections=["core", "topten"],
            chart_metric="requests",
        ),
        "2026-10-23T16:00:00Z",
        "2026-10-23T18:00:00Z",
    )
    assert len(res.map_data) == 15
    assert len(res.data["country"].top) == 10


def test_performance_ttl_dist_uses_canonical_four_buckets() -> None:
    seen_sql: list[str] = []

    def _handle(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        seen_sql.append(sql)
        if "FROM performance_minute_summary" in sql:
            return [{"ttl_legacy_rows": 0, "ttl_lt_60s": 5, "ttl_1m_1h": 7, "ttl_1h_1d": 0, "ttl_gt_1d": 0}]
        return [{"bucket": "< 60s", "count": 5, "min_ttl": -1.0}, {"bucket": "1m - 1h", "count": 7, "min_ttl": 60.0}]

    svc = _service(_PredicateClient(_handle))
    res = hs_performance.performance_aggregates(
        svc,
        SimpleNamespace(filters={}, bucket_seconds=300, sort_by="p99"),
        "2026-10-23T12:00:00Z",
        "2026-10-23T18:00:00Z",
        sections={"ttl_dist"},
    )
    summary_sql = seen_sql[0]
    assert "FROM performance_minute_summary" in summary_sql
    for col in ("ttl_lt_60s", "ttl_1m_1h", "ttl_1h_1d", "ttl_gt_1d"):
        assert col in summary_sql
    assert [(b.bucket, b.count) for b in res.ttl_dist] == [("< 60s", 5), ("1m - 1h", 7)]

    res_filtered = hs_performance.performance_aggregates(
        svc,
        SimpleNamespace(filters={"country": ["US"]}, bucket_seconds=300, sort_by="p99"),
        "2026-10-23T12:00:00Z",
        "2026-10-23T18:00:00Z",
        sections={"ttl_dist"},
    )
    ttl_sql = seen_sql[1]
    for label in ("'< 60s'", "'1m - 1h'", "'1h - 1d'", "'> 1d'"):
        assert label in ttl_sql
    assert "< 60" in ttl_sql and "< 3600" in ttl_sql and "< 86400" in ttl_sql
    assert "isFinite(ttl)" in ttl_sql
    assert "<10s" not in ttl_sql and "<30m" not in ttl_sql
    assert [(b.bucket, b.count) for b in res_filtered.ttl_dist] == [("< 60s", 5), ("1m - 1h", 7)]


def test_cmcd_half_open_window_and_direct_request_filters() -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    def _handle(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        calls.append((sql, params))
        if "cmcd:probe" in sql:
            return [
                {
                    "events": 5,
                    "sessions": 2,
                    "has_bl": 1,
                    "has_br": 1,
                    "has_bs": 1,
                    "has_mtp": 1,
                    "has_ot": 1,
                    "has_sf": 1,
                    "has_su": 0,
                    "has_tb": 1,
                    "has_cid": 1,
                    "has_country": 1,
                    "has_asn": 1,
                    "rebuffer_sessions": 0,
                    "avg_br_v": 1000.0,
                    "avg_br_all": 1000.0,
                    "avg_bl_v": 500.0,
                    "avg_bl_all": 500.0,
                    "med_mtp_v": 2000.0,
                    "med_mtp_all": 2000.0,
                }
            ]
        return []

    svc = _service(_PredicateClient(_handle))
    res = hs_cmcd.cmcd_aggregates(
        svc,
        CmcdRequest(bucket_seconds=300, filters={"status": FilterSpec(mode="include", values=["200"])}),
        "2026-10-23T12:00:00Z",
        "2026-10-23T18:00:00Z",
        {"overview", "sessions_ts"},
        False,
    )
    assert res["has_data"] is True
    assert len(res["sessions_ts"]) == 72
    probe_sql = calls[0][0]
    assert "event_timestamp < {end:DateTime64(3)}" in probe_sql
    assert "event_timestamp <= {end:DateTime64(3)}" not in probe_sql
    assert "FROM request_facts" in probe_sql
    assert "request_event_id IN (SELECT event_id" not in probe_sql


def test_clickhouse_batch_uses_matching_event_uuid_namespace_for_request_links() -> None:
    ts = "2026-10-23T16:00:00Z"
    req_batch = HighScaleBatch(
        "b-1",
        "svc-parity-test",
        "request",
        "1",
        (
            {
                "event_id": "raw-evt-1",
                "timestamp": ts,
                "source_object_key": "k",
                "source_object_version": "v",
                "line_ordinal": 0,
                "transform_version": "1",
                "country": "US",
                "client_ip": "1.2.3.4",
                "url": "/v",
                "cmcd": {"sid": "s1"},
            },
        ),
    )
    cmcd_batch = HighScaleBatch(
        "b-2",
        "svc-parity-test",
        "cmcd",
        "1",
        ({"request_event_id": "raw-evt-1", "timestamp": ts, "fields": {"sid": "s1"}, "country": "US"},),
    )
    req_uuid = _rows_for_domain(req_batch, "batch-uuid-1")[0][1]
    cmcd_req_uuid = _rows_for_domain(cmcd_batch, "batch-uuid-2")[0][2]
    assert req_uuid == cmcd_req_uuid


def test_rum_half_open_bounds_and_percent_decoding() -> None:
    calls: list[str] = []

    def _handle(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        calls.append(sql)
        if "rum_analytics_counts" in sql:
            return [{"beacons": 1, "pageviews": 1, "interactions": 0, "errors": 0}]
        return []

    svc = _service(_PredicateClient(_handle))
    res = hs_rum.rum_analytics(svc, "2026-10-23T16:00:00Z", "2026-10-23T18:00:00Z")
    assert res["trends"]["timestamps"] == ["2026-10-23T16:00:00+00:00", "2026-10-23T17:00:00+00:00"]
    for sql in calls:
        assert "event_timestamp < {end:DateTime64(3, 'UTC')}" in sql
        assert "event_timestamp <= {end:DateTime64(3, 'UTC')}" not in sql

    vitals, errors = _parse_rum_line(
        {
            "timestamp": "2026-10-23T16:00:05Z",
            "rum_pathname": "%2Frum-demo%2F",
            "rum_error_message": "Uncaught%20RangeError%3A%20boom",
            "rum_error_file": "https%3A%2F%2Fexample.test%2Fapp.js",
            "rum_cid": "cid-1",
        },
        "svc-parity-test",
    )
    assert not vitals and len(errors) == 1
    assert errors[0]["pathname"] == "/rum-demo/"
    assert errors[0]["error_message"] == "Uncaught RangeError: boom"
    assert errors[0]["error_file"] == "https://example.test/app.js"

    ev = {
        "url": "/rum-beacon?rum_pathname=%2",
        "rum_pathname": "%2Frum-demo%2F",
        "rum_error_message": "ReferenceError%3A%20x",
    }
    _normalize_serving_fields(ev, "rum_errors")
    assert ev["pathname"] == "/rum-demo/"
    assert ev["error_message"] == "ReferenceError: x"


def _sessions_page_sql(pending: PendingBatchSnapshot | None) -> str:
    from backend.high_scale.sessions import sessions_endpoint

    client = FakeRealCHClient(lambda _sql, _params: [], pending=pending)
    sessions_endpoint(
        SimpleNamespace(service_id="svc-sessions", client=client),  # type: ignore[arg-type]
        SessionsRequest(limit=2, sort_by="req_count", sort_dir="desc"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    return next(sql for sql, _, _ in client.calls if "sessions:page" in sql)


@pytest.mark.parametrize("by_domain", [{}, {"request": ("00000000-0000-4000-8000-000000000001",)}])
def test_sessions_use_the_slim_prewhere_index_once_the_final_fence_is_rewritten(
    by_domain: dict[str, tuple[str, ...]],
) -> None:
    page_sql = _sessions_page_sql(PendingBatchSnapshot(datetime(2026, 9, 15, 1, tzinfo=UTC), by_domain))
    assert "FROM request_facts\n        PREWHERE " in page_sql
    assert "high_scale_batch_publications PREWHERE updated_at >= " in page_sql
    assert "high_scale_batch_publications FINAL" not in page_sql


def test_sessions_keep_the_where_index_while_the_final_fence_remains() -> None:
    page_sql = _sessions_page_sql(None)
    assert "FROM request_facts\n        PREWHERE " not in page_sql
    assert "high_scale_batch_publications FINAL" not in page_sql
    assert "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in page_sql


def _prewhere_clauses(sql: str) -> list[str]:
    import re

    clauses: list[str] = []
    for match in re.finditer(r"\bPREWHERE\b", sql):
        depth = 0
        idx = match.end()
        while idx < len(sql):
            ch = sql[idx]
            if ch == "(":
                depth += 1
            elif ch == ")":
                if depth == 0:
                    break
                depth -= 1
            elif depth == 0 and re.match(r"\b(?:WHERE|GROUP\s+BY|ORDER\s+BY|HAVING|LIMIT|UNION|SETTINGS)\b", sql[idx:]):
                break
            idx += 1
        clauses.append(sql[match.end() : idx])
    return clauses


def _assert_no_subquery_in_prewhere(sql: str) -> None:
    for clause in _prewhere_clauses(sql):
        assert "SELECT" not in clause, f"SELECT subquery leaked into PREWHERE: {clause}"


_UNREWRITTEN_FENCE = (
    "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
    "WHERE service_id={service_id:String} AND domain='request' "
    "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
)


@pytest.mark.parametrize("reason", ["replicated", "too_many_pending"])
def test_sessions_keep_slim_and_packed_paths_when_publication_fence_remains_unrewritten(
    monkeypatch: pytest.MonkeyPatch,
    reason: str,
) -> None:
    from backend.high_scale import sessions as hs_sessions

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "0")
    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
    hs_sessions._ja4_dict_cache.clear()
    hs_sessions._sessions_memo.cache.clear()
    hs_sessions._sessions_memo._telemetry_cache.clear()
    hs_sessions._session_ip_form_cache.clear()
    pending = (
        PendingBatchSnapshot(
            datetime(2026, 9, 15, 1, tzinfo=UTC),
            {"request": tuple(f"00000000-0000-4000-8000-{i:012x}" for i in range(251))},
        )
        if reason == "too_many_pending"
        else PendingBatchSnapshot(datetime(2026, 9, 15, 1, tzinfo=UTC), {})
    )

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "sessions:ja4_dict" in sql:
            return [{"ja4": "j1", "has_ipv6": 0, "has_fallback_ip": 0}]
        if "sessions:page" in sql and "needs_fallback_row" in sql:
            return [
                {
                    "ip": "1.2.3.4",
                    "jid": 0,
                    "session_start": "2026-09-15 00:05:00.000",
                    "session_end": "2026-09-15 00:10:00.000",
                    "req_count": 3,
                    "total_sessions": 1,
                    "needs_fallback": 0,
                }
            ]
        return []

    client = FakeRealCHClient(_handler, pending=pending)
    if reason == "replicated":
        client._pub_fence_table_replicated = True
    sessions_endpoint = hs_sessions.sessions_endpoint
    sessions_endpoint(
        SimpleNamespace(service_id=f"svc-unrewritten-{reason}", client=client),  # type: ignore[arg-type]
        SessionsRequest(
            limit=2,
            sort_by="req_count",
            sort_dir="desc",
            filters={"status": FilterSpec(mode="include", values=["200"])},
        ),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    ja4_sql = next(sql for sql, _, _ in client.calls if "sessions:ja4_dict" in sql)
    page_sql = next(sql for sql, _, _ in client.calls if "sessions:page" in sql)
    enrich_sql = next(sql for sql, _, _ in client.calls if "sessions:enrich" in sql)
    assert "needs_fallback_row" in page_sql
    for raw_col in ("AS has_rtt,", "AS has_edge,", "AS has_esid,", "AS has_cmcd"):
        assert raw_col not in page_sql
    for sql in (ja4_sql, page_sql, enrich_sql):
        _assert_no_subquery_in_prewhere(sql)
        assert "WHERE " in sql and _UNREWRITTEN_FENCE in sql


def test_sessions_slim_fallback_and_keyed_raw_arm_use_where_when_fence_remains(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale import sessions as hs_sessions

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "0")
    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
    hs_sessions._ja4_dict_cache.clear()
    hs_sessions._sessions_memo.cache.clear()
    hs_sessions._sessions_memo._telemetry_cache.clear()
    hs_sessions._session_ip_form_cache.clear()

    def _fallback_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "sessions:page" in sql and "needs_fallback_row" in sql:
            return [{"needs_fallback": 1}]
        return []

    client = FakeRealCHClient(_fallback_handler, pending=None)
    hs_sessions.sessions_endpoint(
        SimpleNamespace(service_id="svc-slim-fallback", client=client),  # type: ignore[arg-type]
        SessionsRequest(limit=2, sort_by="req_count", sort_dir="desc"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    fallback_pages = [sql for sql, _, _ in client.calls if "sessions:page" in sql and "needs_fallback_row" not in sql]
    assert len(fallback_pages) == 1
    fallback_sql = fallback_pages[0]
    for raw_col in ("AS has_rtt,", "AS has_edge,", "AS has_esid,", "AS has_cmcd"):
        assert raw_col not in fallback_sql
    assert "FROM request_facts\n        WHERE " in fallback_sql
    assert _UNREWRITTEN_FENCE in fallback_sql
    _assert_no_subquery_in_prewhere(fallback_sql)

    client_keyed = FakeRealCHClient(lambda _sql, _params: [], pending=None)
    hs_sessions.sessions_endpoint(
        SimpleNamespace(service_id="svc-keyed-raw-arm", client=client_keyed),  # type: ignore[arg-type]
        SessionsRequest(limit=2, sort_by="req_count", sort_dir="desc"),
        "2026-09-15T00:00:00.250Z",
        "2026-09-15T01:00:00.750Z",
    )
    keyed_pages = [sql for sql, _, _ in client_keyed.calls if "sessions:page" in sql]
    assert keyed_pages
    for sql in keyed_pages:
        assert "FROM request_facts\n        WHERE " in sql
        assert _UNREWRITTEN_FENCE in sql
        _assert_no_subquery_in_prewhere(sql)


@pytest.mark.parametrize("table", ["request_facts", "request_facts_v2"])
@pytest.mark.parametrize("allow_ipv6", [False, True])
def test_ja4_dict_and_packed_sql_avoid_prewhere_for_unrewritten_fence(table: str, allow_ipv6: bool) -> None:
    from backend.high_scale import sessions as hs_sessions

    where = f"service_id={{service_id:String}} AND {_UNREWRITTEN_FENCE}"
    ja4_sql = hs_sessions._build_ja4_dict_facts_sql(table, where)
    assert f"FROM {table} WHERE {where}" in ja4_sql
    _assert_no_subquery_in_prewhere(ja4_sql)
    packed = hs_sessions._build_packed_sessions_page_sql(
        where,
        ja4_values=["", "j1"],
        base_s=1_789_430_400,
        end_s=1_789_434_000,
        sort_by="req_count",
        sort_dir="DESC",
        allow_ipv6=allow_ipv6,
        table=table,
    )
    assert packed is not None
    packed_sql, _ = packed
    assert f"FROM {table}\n        WHERE {where}" in packed_sql
    _assert_no_subquery_in_prewhere(packed_sql)


def test_sessions_real_ch_uses_event_timestamp_and_fast_prewhere_without_final_fence() -> None:
    from backend.high_scale.sessions import sessions_endpoint

    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 1, tzinfo=UTC), {})
    client = FakeRealCHClient(lambda _sql, _params: [], pending=pending)
    sessions_endpoint(
        SimpleNamespace(service_id="svc-sessions", client=client),  # type: ignore[arg-type]
        SessionsRequest(limit=2, sort_by="total_bytes", sort_dir="desc"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    page_sql = next(sql for sql, _, _ in client.calls if "sessions:page" in sql)
    assert "FROM request_facts\n        PREWHERE " in page_sql
    assert "custom_fields['ts_ms']" not in page_sql
    assert "high_scale_batch_publications FINAL" not in page_sql


def test_sessions_skips_any_window_aggregates_when_svc_cfg_is_loaded(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend import config as svcconfig
    from backend.high_scale.sessions import sessions_endpoint

    monkeypatch.setattr(
        svcconfig, "load_config", lambda _sid: {"log_fields": {"schema_version": 2, "custom_fields": []}}
    )
    monkeypatch.setattr(svcconfig, "active_log_field_ids", lambda _cfg: ["ja4", "edge"])
    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 1, tzinfo=UTC), {})
    client = FakeRealCHClient(lambda _sql, _params: [], pending=pending)
    res = sessions_endpoint(
        SimpleNamespace(service_id="svc-sessions-cfg", client=client),  # type: ignore[arg-type]
        SessionsRequest(limit=2, sort_by="req_count", sort_dir="desc"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    page_sql = next(sql for sql, _, _ in client.calls if "sessions:page" in sql)
    assert "max(ja4 != '') OVER ()" not in page_sql
    assert "max(has_rtt_row) OVER ()" not in page_sql
    assert res["has_ja4"] is True and res["has_edge"] is True and res["has_rtt"] is False


def test_sessions_prebucket_parity_in_chdb(tmp_path) -> None:
    import json

    chdb = pytest.importorskip("chdb.session")
    from backend.high_scale import sessions as hs_sessions

    db = chdb.Session(str(tmp_path))
    try:
        db.query(
            """
            CREATE TABLE IF NOT EXISTS request_facts (
                service_id String,
                publication_state String,
                batch_id UUID,
                event_timestamp DateTime64(3, 'UTC'),
                client_ip String,
                url String,
                country String,
                custom_fields Map(String, String),
                cmcd Map(String, String)
            ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)
            """
        )
        bid = "00000000-0000-4000-8000-000000000001"
        # Two bursts separated by >1800s (1801s between 10:00:59 and 10:31:00), plus unsorted events inside minute 0.
        db.query(
            f"""
            INSERT INTO request_facts VALUES
            ('svc', 'visible', '{bid}', '2026-09-15 10:00:59.000', '1.2.3.4', '/b', 'US', {{'ja4':'j1','status':'404','resp_bytes':'50','edge':'true','tcp_rtt':'12000'}}, {{}}),
            ('svc', 'visible', '{bid}', '2026-09-15 10:00:10.000', '1.2.3.4', '/a', 'US', {{'ja4':'j1','status':'200','resp_bytes':'100','edge':'true','tcp_rtt':'10000'}}, {{}}),
            ('svc', 'visible', '{bid}', '2026-09-15 10:31:00.000', '1.2.3.4', '/c', 'US', {{'ja4':'j1','status':'503','resp_bytes':'200','edge':'false','edge_sid':'e1'}}, {{'sid':'cm1'}}),
            ('svc', 'visible', '{bid}', '2026-09-15 11:01:00.000', '1.2.3.4', '/d', 'US', {{'ja4':'j1','status':'200','resp_bytes':'10','edge':'true'}}, {{}})
            """
        )
        where = "service_id = 'svc' AND publication_state = 'visible'"
        db.query(
            f"""
            INSERT INTO request_facts
            SELECT 'busy', 'visible', toUUID('{bid}'),
                   toDateTime64('2026-09-15 10:00:00', 3, 'UTC') + toIntervalMinute(number),
                   '1.2.3.4', '/', 'US', map('ja4','j1'), map()
            FROM numbers(60)
            """
        )
        sample_w = hs_sessions._request_weight_expr("request_facts")
        for cte in (
            hs_sessions._SESSIONS_SLIM_INDEX_FAST_CTE.format(
                where_clause=f"PREWHERE {where}", request_timestamp="event_timestamp", sample_weight=sample_w
            ),
            hs_sessions._SESSIONS_INDEX_FAST_CTE.format(
                where_clause=f"WHERE {where}", request_timestamp="event_timestamp", sample_weight=sample_w
            ),
            hs_sessions._SESSIONS_FAST_CTE.format(
                where_clause=f"WHERE {where}", request_timestamp="event_timestamp", sample_weight=sample_w
            ),
        ):
            cte = cte.replace("{min_reqs_flag:UInt32}", "100").replace("{min_4xx_pct_flag:Float64}", "40.0")
            sql = (
                cte
                + " SELECT session_start, session_end, req_count, reqs_4xx, reqs_5xx, total_bytes, edge_count, shield_count, flagged, is_streaming FROM flagged_sessions ORDER BY session_start ASC"
            )
            busy = cte.replace("service_id = 'svc'", "service_id = 'busy'")
            buckets = busy + " SELECT length(raw_buckets) AS n FROM pair_grouped"
            assert int(json.loads(str(db.query(buckets, "JSON")))["data"][0]["n"]) == 2
            out = json.loads(str(db.query(sql, "JSON")))["data"]
            assert len(out) == 2
            assert out[0]["session_start"].startswith("2026-09-15 10:00:10")
            assert out[0]["session_end"].startswith("2026-09-15 10:00:59")
            assert int(out[0]["req_count"]) == 2
            assert out[1]["session_start"].startswith("2026-09-15 10:31:00")
            assert out[1]["session_end"].startswith("2026-09-15 11:01:00")
            assert int(out[1]["req_count"]) == 2
            if out[0]["total_bytes"] == "150" or int(out[0]["total_bytes"]) == 150:
                assert int(out[0]["reqs_4xx"]) == 1 and int(out[0]["flagged"]) == 1 and int(out[0]["is_streaming"]) == 0
                assert (
                    int(out[1]["reqs_5xx"]) == 1
                    and int(out[1]["shield_count"]) == 1
                    and int(out[1]["is_streaming"]) == 1
                )
    finally:
        db.close()


def test_sessions_packed_key_parity_and_fallback_in_chdb(tmp_path) -> None:
    import json

    chdb = pytest.importorskip("chdb.session")
    from backend.high_scale import sessions as hs_sessions

    db = chdb.Session(str(tmp_path))
    try:
        db.query(
            """
            CREATE TABLE IF NOT EXISTS request_facts (
                service_id String,
                publication_state String,
                batch_id UUID,
                event_timestamp DateTime64(3, 'UTC'),
                client_ip String,
                url String,
                country String,
                custom_fields Map(String, String),
                cmcd Map(String, String)
            ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)
            """
        )
        bid = "00000000-0000-4000-8000-000000000001"
        db.query(
            f"""
            INSERT INTO request_facts VALUES
            ('v4', 'visible', '{bid}', '2026-09-15 10:00:10.000', '2.0.0.1', '/a', 'US', {{'ja4':'jb'}}, {{}}),
            ('v4', 'visible', '{bid}', '2026-09-15 10:00:10.000', '10.0.0.1', '/a', 'US', {{'ja4':'jb'}}, {{}}),
            ('v4', 'visible', '{bid}', '2026-09-15 10:00:10.000', '10.0.0.1', '/b', 'US', {{'ja4':'ja'}}, {{}}),
            ('v4', 'visible', '{bid}', '2026-09-15 10:00:10.000', '10.0.0.1', '/c', 'US', {{'ja4':''}}, {{}}),
            ('v4', 'visible', '{bid}', '2026-09-15 10:31:00.000', '2.0.0.1', '/d', 'US', {{'ja4':'jb'}}, {{}}),
            ('v4', 'visible', '{bid}', '2026-09-15 11:00:00.000', '2.0.0.1', '/e', 'US', {{'ja4':'jb'}}, {{}}),
            ('v6', 'visible', '{bid}', '2026-09-15 10:00:10.000', '2001:db8::1', '/a', 'US', {{'ja4':'ja'}}, {{}}),
            ('v6', 'visible', '{bid}', '2026-09-15 10:00:10.000', '10.0.0.1', '/a', 'US', {{'ja4':'ja'}}, {{}})
            """
        )
        base_s = int(datetime(2026, 9, 15, 10, 0, 0, tzinfo=UTC).timestamp())
        end_s = int(datetime(2026, 9, 15, 12, 0, 0, tzinfo=UTC).timestamp())
        where_v4 = "service_id = 'v4' AND publication_state = 'visible'"
        ja4s = ["", "ja", "jb"]

        def _bind(sql: str, params: dict[str, Any]) -> str:
            out = (
                sql.replace("{min_reqs_flag:UInt32}", "100")
                .replace("{min_4xx_pct_flag:Float64}", "40.0")
                .replace("{limit:UInt32}", "100")
                .replace("{offset:UInt32}", "0")
            )
            for k, v in params.items():
                escaped = v.replace("'", "\\'")
                out = out.replace(f"{{{k}:String}}", f"'{escaped}'")
            return out

        for sort_by, sort_dir in (
            ("session_start", "desc"),
            ("req_count", "desc"),
            ("ip", "asc"),
            ("ja4", "desc"),
        ):
            packed = hs_sessions._build_packed_sessions_page_sql(
                where_v4,
                ja4_values=ja4s,
                base_s=base_s,
                end_s=end_s,
                sort_by=sort_by,
                sort_dir=sort_dir,
            )
            assert packed is not None
            packed_sql, ja4_params = packed
            assert "jk0" in ja4_params and "'jb'" not in packed_sql
            packed_rows = json.loads(str(db.query(_bind(packed_sql, ja4_params), "JSON")))["data"]
            assert packed_rows and all(int(r["needs_fallback"]) == 0 for r in packed_rows)
            got = [
                (
                    r["ip"],
                    ja4s[int(r["jid"])],
                    r["session_start"],
                    r["session_end"],
                    int(r["req_count"]),
                    int(r["total_sessions"]),
                )
                for r in packed_rows
            ]

            ref_sql = (
                hs_sessions._SESSIONS_SLIM_INDEX_FAST_CTE.format(
                    where_clause=f"PREWHERE {where_v4}",
                    request_timestamp="event_timestamp",
                    sample_weight=hs_sessions._request_weight_expr("request_facts"),
                )
                + " SELECT ip, ja4, session_start, session_end, req_count, count() OVER () AS total_sessions "
                f"FROM flagged_sessions ORDER BY {sort_by} {sort_dir}, ip ASC, ja4 ASC, session_start ASC, session_end ASC "
                "LIMIT 100 OFFSET 0"
            )
            ref_rows = json.loads(str(db.query(_bind(ref_sql, {}), "JSON")))["data"]
            exp = [
                (r["ip"], r["ja4"], r["session_start"], r["session_end"], int(r["req_count"]), int(r["total_sessions"]))
                for r in ref_rows
            ]
            assert got == exp, f"mismatch for sort={sort_by} {sort_dir}"

        # IPv6 row triggers needs_fallback=1 so the caller falls back to the general CTE.
        packed_v6 = hs_sessions._build_packed_sessions_page_sql(
            "service_id = 'v6' AND publication_state = 'visible'",
            ja4_values=["ja"],
            base_s=base_s,
            end_s=end_s,
            sort_by="session_start",
            sort_dir="desc",
        )
        assert packed_v6 is not None
        v6_rows = json.loads(str(db.query(_bind(*packed_v6), "JSON")))["data"]
        assert v6_rows and int(v6_rows[0]["needs_fallback"]) == 1

        # Unseen JA4 value triggers needs_fallback=1.
        packed_unk = hs_sessions._build_packed_sessions_page_sql(
            where_v4,
            ja4_values=["ja"],
            base_s=base_s,
            end_s=end_s,
            sort_by="session_start",
            sort_dir="desc",
        )
        assert packed_unk is not None
        unk_rows = json.loads(str(db.query(_bind(*packed_unk), "JSON")))["data"]
        assert unk_rows and int(unk_rows[0]["needs_fallback"]) == 1

        # Too many distinct JA4 values skips the packed path.
        assert (
            hs_sessions._build_packed_sessions_page_sql(
                where_v4,
                ja4_values=[f"j{i}" for i in range(hs_sessions._MAX_PACKED_JA4 + 1)],
                base_s=base_s,
                end_s=end_s,
                sort_by="session_start",
                sort_dir="desc",
            )
            is None
        )
    finally:
        db.close()


def test_sessions_packed_ipv6_parity_and_fallback_in_chdb() -> None:
    import json
    from uuid import uuid4

    chdb = pytest.importorskip("chdb.session")
    from backend.high_scale import sessions as hs_sessions

    db_name = f"hs_sess_v6_{uuid4().hex[:12]}"
    with chdb.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            db.query(
                """
                CREATE TABLE request_facts (
                    service_id String,
                    publication_state String,
                    batch_id UUID,
                    event_timestamp DateTime64(3, 'UTC'),
                    client_ip String,
                    url String,
                    country String,
                    custom_fields Map(String, String),
                    cmcd Map(String, String)
                ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)
                """
            )
            bid = "00000000-0000-4000-8000-000000000001"
            db.query(
                f"""
                INSERT INTO request_facts VALUES
                ('mix', 'visible', '{bid}', '2026-09-15 10:00:10.000', '2.0.0.1', '/a', 'US', {{'ja4':'jb'}}, {{}}),
                ('mix', 'visible', '{bid}', '2026-09-15 10:00:10.000', '0.0.0.0', '/b', 'US', {{'ja4':'ja'}}, {{}}),
                ('mix', 'visible', '{bid}', '2026-09-15 10:00:10.000', '::ffff:2.0.0.1', '/c', 'US', {{'ja4':'jb'}}, {{}}),
                ('mix', 'visible', '{bid}', '2026-09-15 10:00:10.000', '2001:db8::1', '/d', 'US', {{'ja4':'ja'}}, {{}}),
                ('mix', 'visible', '{bid}', '2026-09-15 10:00:10.000', '2001:db8::1', '/e', 'US', {{'ja4':''}}, {{}}),
                ('mix', 'visible', '{bid}', '2026-09-15 10:31:00.000', '2001:db8::1', '/f', 'US', {{'ja4':'ja'}}, {{}}),
                ('mix', 'visible', '{bid}', '2026-09-15 11:00:00.000', '2001:db8::1', '/g', 'US', {{'ja4':'ja'}}, {{}}),
                ('mix', 'visible', '{bid}', '2026-09-15 10:00:20.000', '::1', '/h', 'US', {{'ja4':'jb'}}, {{}}),
                ('fb_zero', 'visible', '{bid}', '2026-09-15 10:00:10.000', '::', '/a', 'US', {{'ja4':'ja'}}, {{}}),
                ('fb_noncanon', 'visible', '{bid}', '2026-09-15 10:00:10.000', '2001:0db8::1', '/a', 'US', {{'ja4':'ja'}}, {{}}),
                ('fb_empty', 'visible', '{bid}', '2026-09-15 10:00:10.000', '', '/a', 'US', {{'ja4':'ja'}}, {{}}),
                ('fb_bad', 'visible', '{bid}', '2026-09-15 10:00:10.000', 'not-an-ip', '/a', 'US', {{'ja4':'ja'}}, {{}})
                """
            )
            base_s = int(datetime(2026, 9, 15, 10, 0, 0, tzinfo=UTC).timestamp())
            end_s = int(datetime(2026, 9, 15, 12, 0, 0, tzinfo=UTC).timestamp())
            where_mix = "service_id = 'mix' AND publication_state = 'visible'"
            ja4s = ["", "ja", "jb"]

            def _bind(sql: str, params: dict[str, Any]) -> str:
                out = (
                    sql.replace("{min_reqs_flag:UInt32}", "100")
                    .replace("{min_4xx_pct_flag:Float64}", "40.0")
                    .replace("{limit:UInt32}", "100")
                    .replace("{offset:UInt32}", "0")
                )
                for k, v in params.items():
                    escaped = v.replace("'", "\\'")
                    out = out.replace(f"{{{k}:String}}", f"'{escaped}'")
                return out

            for sort_by, sort_dir in (
                ("session_start", "desc"),
                ("session_end", "asc"),
                ("req_count", "desc"),
                ("ip", "asc"),
                ("ja4", "desc"),
            ):
                packed = hs_sessions._build_packed_sessions_page_sql(
                    where_mix,
                    ja4_values=ja4s,
                    base_s=base_s,
                    end_s=end_s,
                    sort_by=sort_by,
                    sort_dir=sort_dir,
                    allow_ipv6=True,
                )
                assert packed is not None
                packed_sql, ja4_params = packed
                packed_rows = json.loads(str(db.query(_bind(packed_sql, ja4_params), "JSON")))["data"]
                assert packed_rows and all(int(r["needs_fallback"]) == 0 for r in packed_rows)
                got = [
                    (
                        r["ip"],
                        ja4s[int(r["jid"])],
                        r["session_start"],
                        r["session_end"],
                        int(r["req_count"]),
                        int(r["total_sessions"]),
                    )
                    for r in packed_rows
                ]
                ref_sql = (
                    hs_sessions._SESSIONS_SLIM_INDEX_FAST_CTE.format(
                        where_clause=f"PREWHERE {where_mix}",
                        request_timestamp="event_timestamp",
                        sample_weight=hs_sessions._request_weight_expr("request_facts"),
                    )
                    + " SELECT ip, ja4, session_start, session_end, req_count, count() OVER () AS total_sessions "
                    f"FROM flagged_sessions ORDER BY {sort_by} {sort_dir}, ip ASC, ja4 ASC, session_start ASC, session_end ASC "
                    "LIMIT 100 OFFSET 0"
                )
                ref_rows = json.loads(str(db.query(_bind(ref_sql, {}), "JSON")))["data"]
                exp = [
                    (
                        r["ip"],
                        r["ja4"],
                        r["session_start"],
                        r["session_end"],
                        int(r["req_count"]),
                        int(r["total_sessions"]),
                    )
                    for r in ref_rows
                ]
                assert got == exp, f"mismatch for sort={sort_by} {sort_dir}: {got} != {exp}"

            for fb_sid in ("fb_zero", "fb_noncanon", "fb_empty", "fb_bad"):
                packed_fb = hs_sessions._build_packed_sessions_page_sql(
                    f"service_id = '{fb_sid}' AND publication_state = 'visible'",
                    ja4_values=ja4s,
                    base_s=base_s,
                    end_s=end_s,
                    sort_by="session_start",
                    sort_dir="desc",
                    allow_ipv6=True,
                )
                assert packed_fb is not None
                fb_rows = json.loads(str(db.query(_bind(*packed_fb), "JSON")))["data"]
                assert fb_rows and int(fb_rows[0]["needs_fallback"]) == 1, f"{fb_sid} did not trigger fallback"

            # Unseen JA4 triggers needs_fallback=1.
            packed_unk = hs_sessions._build_packed_sessions_page_sql(
                where_mix,
                ja4_values=["ja"],
                base_s=base_s,
                end_s=end_s,
                sort_by="session_start",
                sort_dir="desc",
                allow_ipv6=True,
            )
            assert packed_unk is not None
            unk_rows = json.loads(str(db.query(_bind(*packed_unk), "JSON")))["data"]
            assert unk_rows and int(unk_rows[0]["needs_fallback"]) == 1

            # Out-of-range timestamp triggers needs_fallback=1.
            packed_oor = hs_sessions._build_packed_sessions_page_sql(
                where_mix,
                ja4_values=ja4s,
                base_s=end_s,
                end_s=end_s + 3600,
                sort_by="session_start",
                sort_dir="desc",
                allow_ipv6=True,
            )
            assert packed_oor is not None
            oor_rows = json.loads(str(db.query(_bind(*packed_oor), "JSON")))["data"]
            assert oor_rows and int(oor_rows[0]["needs_fallback"]) == 1

            # Too many gap-bucket bits for UInt32 skips packed IPv6 cleanly.
            assert (
                hs_sessions._build_packed_sessions_page_sql(
                    where_mix,
                    ja4_values=[f"j{i}" for i in range(hs_sessions._MAX_PACKED_JA4)],
                    base_s=base_s,
                    end_s=base_s + (1 << 23) * 1800,
                    sort_by="session_start",
                    sort_dir="desc",
                    allow_ipv6=True,
                )
                is None
            )
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_sessions_packed_ipv6_v2_binary_mask_edge_cases_in_chdb() -> None:
    import json
    from uuid import uuid4

    chdb = pytest.importorskip("chdb.session")
    from backend.high_scale import sessions as hs_sessions

    db_name = f"hs_sess_v2_mask_{uuid4().hex[:12]}"
    with chdb.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            db.query(
                """
                CREATE TABLE request_facts_v2 (
                    service_id LowCardinality(String),
                    event_timestamp DateTime64(3, 'UTC'),
                    client_ip Nullable(IPv6),
                    custom_fields Map(String, String),
                    `_cf_sample_prob` Nullable(Float64)
                ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)
                """
            )
            db.query(
                """
                INSERT INTO request_facts_v2 (service_id, event_timestamp, client_ip, custom_fields) VALUES
                ('ok', '2026-09-15 10:00:10.000', toIPv6OrNull('1.2.3.4'), {'ja4':'ja'}),
                ('ok', '2026-09-15 10:00:11.000', toIPv6OrNull('0.0.0.0'), {'ja4':'ja'}),
                ('ok', '2026-09-15 10:00:12.000', toIPv6OrNull('::ffff:1.2.3.4'), {'ja4':'ja'}),
                ('ok', '2026-09-15 10:00:13.000', toIPv6OrNull('::ffff:0.0.0.0'), {'ja4':'ja'}),
                ('ok', '2026-09-15 10:00:14.000', toIPv6OrNull('::1'), {'ja4':'ja'}),
                ('ok', '2026-09-15 10:00:15.000', toIPv6OrNull('2001:db8::1'), {'ja4':'ja'}),
                ('fb_zero', '2026-09-15 10:00:10.000', toIPv6OrNull('::'), {'ja4':'ja'}),
                ('fb_null', '2026-09-15 10:00:10.000', NULL, {'ja4':'ja'})
                """
            )
            base_s = int(datetime(2026, 9, 15, 10, 0, 0, tzinfo=UTC).timestamp())
            end_s = int(datetime(2026, 9, 15, 12, 0, 0, tzinfo=UTC).timestamp())

            def _bind(sql: str, params: dict[str, Any]) -> str:
                out = (
                    sql.replace("{min_reqs_flag:UInt32}", "100")
                    .replace("{min_4xx_pct_flag:Float64}", "40.0")
                    .replace("{limit:UInt32}", "100")
                    .replace("{offset:UInt32}", "0")
                )
                for k, v in params.items():
                    out = out.replace(f"{{{k}:String}}", f"'{v}'")
                return out

            packed_ok = hs_sessions._build_packed_sessions_page_sql(
                "service_id = 'ok'",
                ja4_values=["ja"],
                base_s=base_s,
                end_s=end_s,
                sort_by="ip",
                sort_dir="ASC",
                allow_ipv6=True,
                table="request_facts_v2",
            )
            assert packed_ok is not None
            ok_sql, ok_params = packed_ok
            assert "startsWith(IPv6NumToString(" not in ok_sql
            assert "bitAnd(_ip128_raw," in ok_sql
            rows = json.loads(str(db.query(_bind(ok_sql, ok_params), "JSON")))["data"]
            assert [(r["ip"], int(r["req_count"]), int(r["needs_fallback"])) for r in rows] == [
                ("0.0.0.0", 2, 0),
                ("1.2.3.4", 2, 0),
                ("2001:db8::1", 1, 0),
                ("::1", 1, 0),
            ]

            for sid in ("fb_zero", "fb_null"):
                packed_fb = hs_sessions._build_packed_sessions_page_sql(
                    f"service_id = '{sid}'",
                    ja4_values=["ja"],
                    base_s=base_s,
                    end_s=end_s,
                    sort_by="ip",
                    sort_dir="ASC",
                    allow_ipv6=True,
                    table="request_facts_v2",
                )
                assert packed_fb is not None
                fb_rows = json.loads(str(db.query(_bind(*packed_fb), "JSON")))["data"]
                assert fb_rows and int(fb_rows[0]["needs_fallback"]) == 1, f"{sid} did not trigger fallback"
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_sessions_packed_fallback_reruns_general_page_sql() -> None:
    from backend.high_scale.sessions import sessions_endpoint

    seen: list[str] = []

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "sessions:ja4_dict" in sql:
            seen.append("ja4_dict")
            return [{"ja4": "j1"}]
        if "needs_fallback_row" in sql:
            seen.append("packed")
            return [
                {
                    "ip": "0.0.0.0",
                    "jid": 1,
                    "session_start": "2026-09-15 00:00:00.000",
                    "session_end": "2026-09-15 00:00:00.000",
                    "req_count": 1,
                    "total_sessions": 1,
                    "needs_fallback": 1,
                }
            ]
        if "sessions:page" in sql:
            seen.append("general")
            return [
                {
                    "ip": "2001:db8::1",
                    "ja4": "j1",
                    "session_start": "2026-09-15 00:00:00.000",
                    "session_end": "2026-09-15 00:00:00.000",
                    "req_count": 1,
                    "total_sessions": 1,
                    "any_ja4": 1,
                }
            ]
        if "sessions:enrich" in sql:
            seen.append("enrich")
            return [{"row_idx": 0, "en_unique_urls": 1, "en_country": "US"}]
        return []

    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 1, tzinfo=UTC), {})
    client = FakeRealCHClient(_handler, pending=pending)
    res = sessions_endpoint(
        SimpleNamespace(service_id="svc-packed-fallback", client=client),  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    assert seen[:3] == ["ja4_dict", "packed", "general"]
    assert res["sessions"][0]["ip"] == "2001:db8::1"
    assert res["has_ja4"] is True


def test_sessions_skips_ja4_dict_when_ja4_disabled_and_falls_back_if_present(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.sessions import sessions_endpoint

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {"service_id": _sid})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["url", "status", "cache"])
    seen: list[str] = []

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "sessions:ja4_dict" in sql:
            seen.append("ja4_dict")
            return []
        if "needs_fallback_row" in sql:
            seen.append("packed")
            return [
                {
                    "ip": "203.0.113.10",
                    "jid": 0,
                    "session_start": "2026-09-15 00:00:00.000",
                    "session_end": "2026-09-15 00:01:00.000",
                    "req_count": 3,
                    "total_sessions": 1,
                    "needs_fallback": 0,
                }
            ]
        if "sessions:enrich" in sql:
            seen.append("enrich")
            return [{"row_idx": 0, "en_unique_urls": 2, "en_country": "US"}]
        return []

    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 1, tzinfo=UTC), {})
    client = FakeRealCHClient(_handler, pending=pending)
    res = sessions_endpoint(
        SimpleNamespace(service_id="svc-no-ja4-skip", client=client),  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    assert seen == ["packed", "enrich"]
    assert res["sessions"][0]["ip"] == "203.0.113.10"
    assert res["has_ja4"] is False


@pytest.mark.parametrize("metric", ["p50_latency", "p95_latency", "p99_latency", "ttfb", "ttfb_ms", "req_size"])
def test_dashboard_facts_time_series_uses_tdigest_on_real_ch_and_exact_otherwise(metric: str) -> None:
    real_client = FakeRealCHClient(
        lambda _sql, _p: [{"bucket_start": "2026-10-23T16:00:00Z", "value": 12.5, "_bucket_cnt": 3}]
    )
    real_svc = _service(real_client)
    hs_dashboard._facts_time_series(
        real_svc,
        "2026-10-23T16:00:00Z",
        "2026-10-23T18:00:00Z",
        "1 minute",
        metric,
        "service_id={service_id:String}",
        {"service_id": "svc-parity-test"},
    )
    hs_dashboard._facts_time_series_with_count(
        real_svc,
        "2026-10-23T16:00:00Z",
        "2026-10-23T18:00:00Z",
        "1 minute",
        metric,
        "service_id={service_id:String}",
        {"service_id": "svc-parity-test"},
    )
    assert len(real_client.calls) == 2
    for sql, _, _ in real_client.calls:
        assert "quantileTDigestOrNullIf(" in sql
        assert "quantileExactOrNullIf(" not in sql

    fake_client = _PredicateClient(
        lambda _sql, _p: [{"bucket_start": "2026-10-23T16:00:00Z", "value": 12.5, "_bucket_cnt": 3}]
    )
    hs_dashboard._facts_time_series(
        _service(fake_client),
        "2026-10-23T16:00:00Z",
        "2026-10-23T18:00:00Z",
        "1 minute",
        metric,
        "service_id={service_id:String}",
        {"service_id": "svc-parity-test"},
    )
    assert "quantileExactOrNullIf(" in fake_client.calls[0][0]
    assert "quantileTDigestOrNullIf(" not in fake_client.calls[0][0]


def test_enrich_paginated_sessions_uses_tdigest_on_real_ch_and_median_otherwise() -> None:
    from backend.high_scale import sessions as hs_sessions

    row = {
        "ip": "203.0.113.10",
        "ja4": "t13d",
        "session_start": "2026-09-15T00:00:00Z",
        "session_end": "2026-09-15T00:01:00Z",
        "req_count": 3,
    }
    real_client = FakeRealCHClient(lambda _sql, _p: [])
    hs_sessions._enrich_paginated_sessions(
        SimpleNamespace(service_id="svc-rtt", client=real_client),  # type: ignore[arg-type]
        [dict(row)],
        "service_id={service_id:String}",
        {"service_id": "svc-rtt"},
    )
    real_sql = real_client.calls[0][0]
    assert "toFloat64OrNull(custom_fields['tcp_rtt']) AS en_tcp_rtt" in real_sql
    assert "quantileTDigest(0.5)(en_tcp_rtt) / 1000.0 AS en_median_rtt_ms" in real_sql
    assert "median(en_tcp_rtt)" not in real_sql

    fake_client = _PredicateClient(lambda _sql, _p: [])
    hs_sessions._enrich_paginated_sessions(
        SimpleNamespace(service_id="svc-rtt", client=fake_client),  # type: ignore[arg-type]
        [dict(row)],
        "service_id={service_id:String}",
        {"service_id": "svc-rtt"},
    )
    fake_sql = fake_client.calls[0][0]
    assert "toFloat64OrNull(custom_fields['tcp_rtt']) AS en_tcp_rtt" in fake_sql
    assert "median(en_tcp_rtt) / 1000.0 AS en_median_rtt_ms" in fake_sql
    assert "quantileTDigest(0.5)(" not in fake_sql

    no_rtt_client = FakeRealCHClient(lambda _sql, _p: [])
    no_rtt_row = dict(row)
    hs_sessions._enrich_paginated_sessions(
        SimpleNamespace(service_id="svc-rtt", client=no_rtt_client),  # type: ignore[arg-type]
        [no_rtt_row],
        "service_id={service_id:String}",
        {"service_id": "svc-rtt"},
        include_rtt=False,
    )
    no_rtt_sql = no_rtt_client.calls[0][0]
    assert "tcp_rtt" not in no_rtt_sql
    assert "quantileTDigest(0.5)(" not in no_rtt_sql
    assert "en_median_rtt_ms" not in no_rtt_sql
    assert no_rtt_row["median_rtt_ms"] is None


def test_sessions_enrich_hoists_status_and_edge_and_skips_rtt_when_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    import json

    from backend.high_scale.sessions import sessions_endpoint

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {"service_id": _sid})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["url", "status", "edge", "ja4"])

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "sessions:ja4_dict" in sql:
            return [{"ja4": "j1"}]
        if "needs_fallback_row" in sql:
            return [
                {
                    "ip": "203.0.113.10",
                    "jid": 0,
                    "session_start": "2026-09-15 00:00:00.000",
                    "session_end": "2026-09-15 00:01:00.000",
                    "req_count": 3,
                    "total_sessions": 1,
                    "needs_fallback": 0,
                }
            ]
        if "sessions:enrich" in sql:
            return [
                {
                    "row_idx": 0,
                    "en_unique_urls": 2,
                    "en_country": "US",
                    "en_reqs_4xx": 1,
                    "en_reqs_5xx": 0,
                    "en_status_known": 3,
                    "en_total_bytes": 120,
                    "en_edge_count": 2,
                    "en_shield_count": 1,
                    "en_streaming_reqs": 0,
                }
            ]
        return []

    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 1, tzinfo=UTC), {})
    client = FakeRealCHClient(_handler, pending=pending)
    res = sessions_endpoint(
        SimpleNamespace(service_id="svc-enrich-hoist", client=client),  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    enrich_sql, enrich_params = next((sql, params) for sql, params, _ in client.calls if "sessions:enrich" in sql)
    assert "JSONExtract({en_uips:String}, 'Array(String)')" in enrich_sql
    assert isinstance(enrich_params["en_uips"], str) and json.loads(enrich_params["en_uips"]) == ["203.0.113.10"]
    assert enrich_sql.count("toInt32OrZero(custom_fields['status'])") == 1
    assert "countIf(en_status > 0) AS en_status_known" in enrich_sql
    assert enrich_sql.count("lower(custom_fields['edge'])") == 1
    assert "tcp_rtt" not in enrich_sql
    assert "en_median_rtt_ms" not in enrich_sql
    assert res["sessions"][0]["median_rtt_ms"] is None
    assert res["sessions"][0]["reqs_4xx"] == 1
    assert res["sessions"][0]["edge_count"] == 2
    assert res["sessions"][0]["shield_count"] == 1
    assert res["has_rtt"] is False


def test_sessions_ja4_dict_cache_isolation_watermark_callable_and_invalidation() -> None:
    from backend.high_scale import sessions as hs_sessions
    from backend.repositories.utils.response_cache import invalidate_service_cache

    hs_sessions._ja4_dict_cache.clear()
    hs_sessions._sessions_memo.cache.clear()
    hs_sessions._sessions_memo._telemetry_cache.clear()

    def _make_handler(counts: dict[str, int]):
        def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
            if "sessions:ja4_dict" in sql:
                counts["ja4_dict"] += 1
                return [{"ja4": "j1"}]
            if "needs_fallback_row" in sql:
                return [
                    {
                        "ip": "203.0.113.10",
                        "jid": 0,
                        "session_start": "2026-09-15 00:00:00.000",
                        "session_end": "2026-09-15 00:01:00.000",
                        "req_count": 2,
                        "total_sessions": 1,
                        "needs_fallback": 0,
                    }
                ]
            if "sessions:enrich" in sql:
                return [{"row_idx": 0, "en_unique_urls": 1, "en_country": "US"}]
            return []

        return _handler

    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 1, tzinfo=UTC), {})
    start = datetime(2026, 9, 15, 0, 0, 0, tzinfo=UTC)
    end = datetime(2026, 9, 15, 1, 0, 0, tzinfo=UTC)
    wm_calls = 0

    def _lazy_wm() -> ServingWatermark:
        nonlocal wm_calls
        wm_calls += 1
        raise AssertionError("lazy request_watermark callable must not be invoked")

    counts_a = {"ja4_dict": 0}
    client_a = FakeRealCHClient(_make_handler(counts_a), pending=pending)
    svc_lazy = HighScaleService(
        service_id="svc-ja4-a",
        client=client_a,
        cursor_secret=b"s",
        request_watermark=_lazy_wm,
    )
    hs_sessions.sessions_endpoint(
        svc_lazy,
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
        start.isoformat(),
        end.isoformat(),
    )
    # Different sort misses _sessions_memo but reuses _ja4_dict_cache.
    hs_sessions.sessions_endpoint(
        svc_lazy, SessionsRequest(limit=10, sort_by="req_count", sort_dir="desc"), start.isoformat(), end.isoformat()
    )
    assert counts_a["ja4_dict"] == 1
    assert wm_calls == 0

    # Same client token on a different service must never share cached ja4 values.
    svc_b = HighScaleService(
        service_id="svc-ja4-b",
        client=client_a,
        cursor_secret=b"s",
        request_watermark=_lazy_wm,
    )
    hs_sessions.sessions_endpoint(
        svc_b, SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"), start.isoformat(), end.isoformat()
    )
    assert counts_a["ja4_dict"] == 2

    # Ingest invalidation clears only the named service.
    invalidate_service_cache("svc-ja4-a", scope="ingest")
    hs_sessions.sessions_endpoint(
        svc_lazy, SessionsRequest(limit=10, sort_by="ip", sort_dir="asc"), start.isoformat(), end.isoformat()
    )
    assert counts_a["ja4_dict"] == 3
    hs_sessions.sessions_endpoint(
        svc_b, SessionsRequest(limit=10, sort_by="ip", sort_dir="asc"), start.isoformat(), end.isoformat()
    )
    assert counts_a["ja4_dict"] == 3

    # Advancing a concrete ServingWatermark invalidates the cache key immediately.
    counts_wm = {"ja4_dict": 0}
    client_wm = FakeRealCHClient(_make_handler(counts_wm), pending=pending)
    wm1 = ServingWatermark("svc-ja4-wm", "request", 1, start, end, None, None, "ev-1", True)
    wm2 = ServingWatermark("svc-ja4-wm", "request", 1, start, end, None, None, "ev-2", True)
    hs_sessions.sessions_endpoint(
        HighScaleService(service_id="svc-ja4-wm", client=client_wm, cursor_secret=b"s", request_watermark=wm1),
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
        start.isoformat(),
        end.isoformat(),
    )
    hs_sessions.sessions_endpoint(
        HighScaleService(service_id="svc-ja4-wm", client=client_wm, cursor_secret=b"s", request_watermark=wm2),
        SessionsRequest(limit=10, sort_by="req_count", sort_dir="desc"),
        start.isoformat(),
        end.isoformat(),
    )
    assert counts_wm["ja4_dict"] == 2


def test_sessions_ja4_dict_uses_rollup_and_packs_ipv6(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import sessions as hs_sessions

    hs_sessions._ja4_dict_cache.clear()
    hs_sessions._sessions_memo.cache.clear()
    hs_sessions._sessions_memo._telemetry_cache.clear()
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 4, tzinfo=UTC), {})

    # Short (<2h) unfiltered minute-aligned window reads request_aggregates_v2 and packs IPv6 instead of skipping.
    seen_v6: list[str] = []

    def _ipv6_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "sessions:ja4_dict" in sql:
            seen_v6.append("ja4_dict")
            return [{"ja4": "", "has_ipv6": 1}, {"ja4": "j1", "has_ipv6": 0}]
        if "needs_fallback_row" in sql:
            seen_v6.append("packed")
            return [
                {
                    "ip": "2001:db8::1",
                    "jid": 1,
                    "session_start": "2026-09-15 00:00:00.000",
                    "session_end": "2026-09-15 00:00:00.000",
                    "req_count": 1,
                    "total_sessions": 1,
                    "needs_fallback": 0,
                }
            ]
        if "sessions:page" in sql:
            seen_v6.append("general")
            return []
        if "sessions:enrich" in sql:
            seen_v6.append("enrich")
            return [{"row_idx": 0, "en_unique_urls": 1, "en_country": "US"}]
        return []

    client_v6 = FakeRealCHClient(_ipv6_handler, pending=pending)
    svc_v6 = SimpleNamespace(service_id="svc-ja4-v6", client=client_v6)
    res_v6 = hs_sessions.sessions_endpoint(
        svc_v6,  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    assert seen_v6 == ["ja4_dict", "packed", "enrich"]
    assert res_v6["sessions"][0]["ip"] == "2001:db8::1"
    assert res_v6["sessions"][0]["ja4"] == "j1"
    ja4_sql, ja4_params = next((sql, params) for sql, params, _ in client_v6.calls if "sessions:ja4_dict" in sql)
    assert "FROM request_facts" not in ja4_sql
    assert "FROM request_aggregates_v2 " in ja4_sql
    assert "dimension IN ('ja4', 'is_ipv6')" in ja4_sql
    assert f"LIMIT {hs_sessions._MAX_PACKED_JA4 + 1} BY has_ipv6" in ja4_sql
    assert "domain='request_aggregate'" in ja4_sql
    assert ja4_params["start"] == datetime(2026, 9, 15, 0, 0, tzinfo=UTC)
    assert ja4_params["end"] == datetime(2026, 9, 15, 1, 0, tzinfo=UTC)
    packed_v6_sql = next(sql for sql, _, _ in client_v6.calls if "needs_fallback_row" in sql)
    assert packed_v6_sql.count("IPv6StringToNumOrDefault(client_ip)") == 1
    assert packed_v6_sql.count("position(client_ip, ':') = 0") == 1
    assert "toUInt128(0)" in packed_v6_sql

    # Second call with a different sort reuses cached has_ipv6=True without rerunning ja4_dict.
    seen_v6.clear()
    hs_sessions.sessions_endpoint(
        svc_v6,  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="req_count", sort_dir="desc"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    assert seen_v6 == ["packed", "enrich"]

    # >=2h window with edge minutes uses pinned _resolve_hourly_rollup_plan (1h_v2) + request_aggregates_v2 branches.
    def _long_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "request_aggregates_1h_v2_marker" in sql:
            return [{"hour_ts": int(datetime(2026, 9, 15, 1, 0, tzinfo=UTC).timestamp()), "max_generation": 1}]
        if "sessions:ja4_dict" in sql:
            return [{"ja4": "j1", "has_ipv6": 0}]
        return []

    client_long = FakeRealCHClient(_long_handler, pending=pending)
    hs_sessions.sessions_endpoint(
        SimpleNamespace(service_id="svc-ja4-long", client=client_long),  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
        "2026-09-15T00:15:00Z",
        "2026-09-15T03:30:00Z",
    )
    long_sql, long_params = next((sql, params) for sql, params, _ in client_long.calls if "sessions:ja4_dict" in sql)
    assert "request_aggregates_1h_v2" in long_sql
    assert "request_aggregates_1h_v2_marker" not in long_sql
    assert "request_aggregates_1h_v2_dirty" not in long_sql
    assert "request_aggregates_v2" in long_sql
    assert "FROM request_facts" not in long_sql
    assert long_params["h_start"] == datetime(2026, 9, 15, 1, 0, tzinfo=UTC)
    assert long_params["h_end"] == datetime(2026, 9, 15, 3, 0, tzinfo=UTC)
    _, packed_params = next((sql, params) for sql, params, _ in client_long.calls if "needs_fallback_row" in sql)
    assert packed_params["jk0"] == "" and packed_params["jk1"] == "j1"

    # Empty rollup result still prepends "" for packed scan and is not cached.
    empty_calls = {"ja4_dict": 0}

    def _empty_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "sessions:ja4_dict" in sql:
            empty_calls["ja4_dict"] += 1
        return []

    client_empty = FakeRealCHClient(_empty_handler, pending=pending)
    svc_empty = SimpleNamespace(service_id="svc-ja4-empty", client=client_empty)
    hs_sessions.sessions_endpoint(
        svc_empty,  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    hs_sessions.sessions_endpoint(
        svc_empty,  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="req_count", sort_dir="desc"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    assert empty_calls["ja4_dict"] == 2
    _, empty_packed_params = next((sql, params) for sql, params, _ in client_empty.calls if "needs_fallback_row" in sql)
    assert empty_packed_params["jk0"] == ""


def test_sessions_ja4_dict_keeps_facts_when_filtered_or_partial_minute(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import sessions as hs_sessions

    hs_sessions._ja4_dict_cache.clear()
    hs_sessions._sessions_memo.cache.clear()
    hs_sessions._sessions_memo._telemetry_cache.clear()
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 2, tzinfo=UTC), {})

    client_flt = FakeRealCHClient(lambda _sql, _params: [], pending=pending)
    hs_sessions.sessions_endpoint(
        SimpleNamespace(service_id="svc-ja4-flt", client=client_flt),  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc", filters={"country": ["US"]}),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    flt_sql = next(sql for sql, _, _ in client_flt.calls if "sessions:ja4_dict" in sql)
    assert "FROM request_facts PREWHERE " in flt_sql
    assert "AS has_ipv6" in flt_sql
    assert "AS has_fallback_ip" in flt_sql

    client_sec = FakeRealCHClient(lambda _sql, _params: [], pending=pending)
    hs_sessions.sessions_endpoint(
        SimpleNamespace(service_id="svc-ja4-sec", client=client_sec),  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
        "2026-09-15T00:00:30Z",
        "2026-09-15T01:00:15Z",
    )
    sec_sql, sec_params = next((sql, params) for sql, params, _ in client_sec.calls if "sessions:ja4_dict" in sql)
    assert "FROM request_aggregates_v2 " in sec_sql
    assert "FROM request_facts" not in sec_sql
    assert sec_params["start"] == datetime(2026, 9, 15, 0, 0, 0, tzinfo=UTC)
    assert sec_params["end"] == datetime(2026, 9, 15, 1, 1, 0, tzinfo=UTC)


@pytest.mark.parametrize("v2_enabled", [False, True])
def test_sessions_ja4_dict_facts_detects_ipv6_and_fallback_without_triple_scan(
    monkeypatch: pytest.MonkeyPatch, v2_enabled: bool
) -> None:
    from backend.high_scale import sessions as hs_sessions

    hs_sessions._ja4_dict_cache.clear()
    hs_sessions._sessions_memo.cache.clear()
    hs_sessions._sessions_memo._telemetry_cache.clear()
    if v2_enabled:
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    else:
        monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 2, tzinfo=UTC), {})
    seen_v6: list[str] = []

    def _v6_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "sessions:ja4_dict" in sql:
            seen_v6.append("ja4_dict")
            return [{"ja4": "j1", "has_ipv6": 1, "has_fallback_ip": 0}]
        if "needs_fallback_row" in sql:
            seen_v6.append("packed")
            return [
                {
                    "ip": "2001:db8::1",
                    "jid": 0,
                    "session_start": "2026-09-15 00:00:00.000",
                    "session_end": "2026-09-15 00:00:00.000",
                    "req_count": 1,
                    "total_sessions": 1,
                    "any_ja4": 1,
                    "needs_fallback": 0,
                }
            ]
        if "sessions:page" in sql:
            seen_v6.append("general")
            return []
        if "sessions:enrich" in sql:
            seen_v6.append("enrich")
            return [{"row_idx": 0, "en_unique_urls": 1, "en_country": "US"}]
        return []

    client_v6 = FakeRealCHClient(_v6_handler, pending=pending)
    res_v6 = hs_sessions.sessions_endpoint(
        SimpleNamespace(service_id=f"svc-flt-v6-{v2_enabled}", client=client_v6),  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc", filters={"country": ["US"]}),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    assert seen_v6 == ["ja4_dict", "packed", "enrich"]
    packed_sql = next(sql for sql, _, _ in client_v6.calls if "needs_fallback_row" in sql)
    assert "ip128" in packed_sql and "AS jg" in packed_sql
    assert res_v6["sessions"][0]["ip"] == "2001:db8::1"

    seen_fb: list[str] = []

    def _fb_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "sessions:ja4_dict" in sql:
            seen_fb.append("ja4_dict")
            return [{"ja4": "j1", "has_ipv6": 1, "has_fallback_ip": 1}]
        if "needs_fallback_row" in sql:
            seen_fb.append("packed")
            return []
        if "sessions:page" in sql:
            seen_fb.append("general")
            return []
        return []

    svc_fb = SimpleNamespace(
        service_id=f"svc-flt-fb-{v2_enabled}", client=FakeRealCHClient(_fb_handler, pending=pending)
    )
    hs_sessions.sessions_endpoint(
        svc_fb,  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc", filters={"country": ["US"]}),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    assert seen_fb == ["ja4_dict", "general"]
    seen_fb.clear()
    # Different sort misses _sessions_memo but reuses cached skip_packed=True.
    hs_sessions.sessions_endpoint(
        svc_fb,  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="req_count", sort_dir="desc", filters={"country": ["US"]}),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    assert seen_fb == ["general"]


def test_sessions_ja4_dict_facts_ipv6_and_fallback_detection_in_chdb() -> None:
    import json
    from uuid import uuid4

    chdb = pytest.importorskip("chdb.session")
    from backend.high_scale import sessions as hs_sessions

    db_name = f"hs_ja4_fb_{uuid4().hex[:12]}"
    with chdb.Session() as db:
        db.query(f"SET session_timezone='UTC'; CREATE DATABASE {db_name}; USE {db_name}")
        try:
            db.query(
                """
                CREATE TABLE request_facts (
                    service_id String, event_timestamp DateTime64(3, 'UTC'),
                    client_ip String, custom_fields Map(String, String)
                ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp);
                CREATE TABLE request_facts_v2 (
                    service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'),
                    client_ip Nullable(IPv6), custom_fields Map(String, String),
                    `_cf_sample_prob` Nullable(Float64)
                ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp);
                INSERT INTO request_facts VALUES
                    ('v4', '2026-09-15 00:00:10.000', '1.2.3.4', {'ja4': 'j1'}),
                    ('z4', '2026-09-15 00:00:10.000', '0.0.0.0', {'ja4': 'j1'}),
                    ('v6', '2026-09-15 00:00:10.000', '2001:db8::1', {'ja4': 'j1'}),
                    ('empty', '2026-09-15 00:00:10.000', '', {'ja4': 'j1'}),
                    ('unspec', '2026-09-15 00:00:10.000', '::', {'ja4': 'j1'});
                INSERT INTO request_facts_v2 (service_id, event_timestamp, client_ip, custom_fields) VALUES
                    ('v4', '2026-09-15 00:00:10.000', toIPv6OrNull('1.2.3.4'), {'ja4': 'j1'}),
                    ('v4m', '2026-09-15 00:00:10.000', toIPv6OrNull('::ffff:1.2.3.4'), {'ja4': 'j1'}),
                    ('z4', '2026-09-15 00:00:10.000', toIPv6OrNull('0.0.0.0'), {'ja4': 'j1'}),
                    ('v6', '2026-09-15 00:00:10.000', toIPv6OrNull('2001:db8::1'), {'ja4': 'j1'}),
                    ('null', '2026-09-15 00:00:10.000', NULL, {'ja4': 'j1'}),
                    ('unspec', '2026-09-15 00:00:10.000', toIPv6OrNull('::'), {'ja4': 'j1'});
                """
            )
            cases = [
                ("request_facts", "v4", 0, 0),
                ("request_facts", "z4", 1, 0),
                ("request_facts", "v6", 1, 0),
                ("request_facts", "empty", 0, 1),
                ("request_facts", "unspec", 1, 1),
                ("request_facts_v2", "v4", 0, 0),
                ("request_facts_v2", "v4m", 0, 0),
                ("request_facts_v2", "z4", 1, 0),
                ("request_facts_v2", "v6", 1, 0),
                ("request_facts_v2", "null", 1, 1),
                ("request_facts_v2", "unspec", 1, 1),
            ]
            for tbl, sid, exp_v6, exp_fb in cases:
                sql = hs_sessions._build_ja4_dict_facts_sql(tbl, f"service_id = '{sid}'")
                rows = json.loads(str(db.query(sql, "JSON")))["data"]
                assert len(rows) == 1, (tbl, sid, rows)
                assert (int(rows[0]["has_ipv6"]), int(rows[0]["has_fallback_ip"])) == (exp_v6, exp_fb), (tbl, sid, rows)
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_sessions_rolling_window_uses_rollup_and_keeps_exact_any_ja4_in_chdb(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json
    from uuid import uuid4

    chdb = pytest.importorskip("chdb.session")
    from backend.core.clickhouse.params import _date_value
    from backend.high_scale import sessions as hs_sessions

    hs_sessions._ja4_dict_cache.clear()
    hs_sessions._sessions_memo.cache.clear()
    hs_sessions._sessions_memo._telemetry_cache.clear()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    monkeypatch.setattr(hs_sessions, "is_real_clickhouse_client", lambda _c: True)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: None)

    db_name = f"hs_roll_ja4_{uuid4().hex[:12]}"
    vis = "00000000-0000-4000-8000-000000000001"
    with chdb.Session() as db:
        db.query(f"SET session_timezone='UTC'; CREATE DATABASE {db_name}; USE {db_name}")
        try:
            db.query(
                f"""
                CREATE TABLE high_scale_batch_publications
                    (service_id String, domain String, generation String, batch_id UUID,
                     publication_state String, manifest_version UInt64)
                    ENGINE = ReplacingMergeTree(manifest_version)
                    ORDER BY (service_id, domain, generation, batch_id);
                CREATE TABLE request_aggregates_v2
                    (service_id LowCardinality(String), bucket_start DateTime('UTC'),
                     dimension LowCardinality(String), value String, request_count UInt64,
                     w_request_count Float64 DEFAULT 0,
                     batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2))
                    ENGINE = MergeTree()
                    ORDER BY (service_id, dimension, bucket_start, value, batch_id);
                CREATE TABLE request_facts_v2 (
                    service_id LowCardinality(String),
                    event_timestamp DateTime64(3, 'UTC'),
                    batch_id UUID,
                    country LowCardinality(String),
                    client_ip Nullable(IPv6),
                    url String,
                    custom_fields Map(String, String),
                    cmcd Map(String, String),
                    `_cf_tcp_rtt` Nullable(UInt32),
                    `_cf_edge` Nullable(UInt8),
                    `_cf_resp_bytes` Nullable(UInt64),
                    `_cf_status` Nullable(UInt16),
                    `_cf_asn` Nullable(UInt32),
                    `_cf_sample_prob` Nullable(Float64)
                ) ENGINE = MergeTree()
                ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp);
                INSERT INTO high_scale_batch_publications VALUES
                    ('svc', 'request', '1', '{vis}', 'visible', 1),
                    ('svc', 'request_aggregate', '1', '{vis}', 'visible', 1);
                INSERT INTO request_aggregates_v2
                    (service_id, bucket_start, dimension, value, request_count, batch_id, publication_state)
                VALUES
                    ('svc', '2026-09-15 00:00:00', 'ja4', 'outside_ja4', 1, '{vis}', 'visible'),
                    ('svc', '2026-09-15 00:10:00', 'is_ipv6', 'true', 1, '{vis}', 'visible');
                INSERT INTO request_facts_v2
                    (service_id, event_timestamp, batch_id, country, client_ip, url, custom_fields, cmcd,
                     `_cf_tcp_rtt`, `_cf_edge`, `_cf_resp_bytes`, `_cf_status`, `_cf_asn`)
                VALUES
                    ('svc', '2026-09-15 00:00:10.000', '{vis}', 'US', toIPv6OrNull('1.2.3.4'), '/outside', {{'ja4':'outside_ja4','status':'200'}}, {{}}, NULL, 1, 10, 200, 64500),
                    ('svc', '2026-09-15 00:05:00.250', '{vis}', 'US', toIPv6OrNull('2001:db8::1'), '/inside', {{'ja4':'','status':'200'}}, {{}}, 5000, 1, 100, 200, 64500);
                """
            )

            class _Client:
                def __init__(self) -> None:
                    self.calls: list[str] = []

                def rewrite_publication_fence(self, sql: str, _params: dict[str, Any] | None = None) -> str:
                    marker = (
                        "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
                        "WHERE service_id={service_id:String} AND domain='request' "
                        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
                    )
                    return sql.replace(marker, f"batch_id = toUUID('{vis}')")

                def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                    self.calls.append(sql)
                    bound = {
                        k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()
                    }
                    raw = str(db.query(sql, "JSON", params=bound)).strip()
                    return json.loads(raw)["data"] if raw else []

            client = _Client()
            res = hs_sessions.sessions_endpoint(
                SimpleNamespace(service_id="svc", client=client),  # type: ignore[arg-type]
                SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
                "2026-09-15T00:00:30.100Z",
                "2026-09-15T01:00:15.500Z",
            )
            assert any("sessions:ja4_dict" in q and "request_aggregates_v2" in q for q in client.calls)
            assert any("needs_fallback_row" in q and "ip128" in q for q in client.calls)
            assert not any("sessions:page" in q and "needs_fallback_row" not in q for q in client.calls)
            assert not any("cmcd_projection_facts" in q for q in client.calls)
            assert len(res["sessions"]) == 1
            assert res["sessions"][0]["ip"] == "2001:db8::1"
            assert res["sessions"][0]["ja4"] == ""
            assert res["has_ja4"] is False
            assert res["has_cmcd"] is False
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_sessions_v2_enrich_and_detail_use_raw_ipv6_predicates_in_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    import json
    from uuid import uuid4

    chdb = pytest.importorskip("chdb.session")
    from backend.core.clickhouse.params import _date_value
    from backend.high_scale import sessions as hs_sessions
    from backend.models.analytics import SessionDetailRequest

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    db_name = f"hs_v2_ip_bf_{uuid4().hex[:12]}"
    vis = "00000000-0000-4000-8000-000000000001"
    with chdb.Session() as db:
        db.query(f"SET session_timezone='UTC'; CREATE DATABASE {db_name}; USE {db_name}")
        try:
            db.query(
                f"""
                CREATE TABLE high_scale_batch_publications
                    (service_id String, domain String, generation String, batch_id UUID,
                     publication_state String, manifest_version UInt64)
                    ENGINE = ReplacingMergeTree(manifest_version)
                    ORDER BY (service_id, domain, generation, batch_id);
                CREATE TABLE request_facts_v2 (
                    service_id LowCardinality(String),
                    event_timestamp DateTime64(3, 'UTC'),
                    batch_id UUID,
                    country LowCardinality(String),
                    client_ip Nullable(IPv6),
                    url String,
                    custom_fields Map(String, String),
                    cmcd Map(String, String),
                    `_cf_elapsed` Nullable(UInt64),
                    `_cf_tcp_rtt` Nullable(UInt32),
                    `_cf_edge` Nullable(UInt8),
                    `_cf_resp_bytes` Nullable(UInt64),
                    `_cf_status` Nullable(UInt16),
                    `_cf_asn` Nullable(UInt32),
                    `_cf_sample_prob` Nullable(Float64),
                    INDEX idx_client_ip client_ip TYPE bloom_filter(0.01) GRANULARITY 4
                ) ENGINE = MergeTree()
                ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp);
                INSERT INTO high_scale_batch_publications VALUES ('svc', 'request', '1', '{vis}', 'visible', 1);
                INSERT INTO request_facts_v2
                    (service_id, event_timestamp, batch_id, country, client_ip, url, custom_fields, cmcd,
                     `_cf_elapsed`, `_cf_tcp_rtt`, `_cf_edge`, `_cf_resp_bytes`, `_cf_status`, `_cf_asn`)
                VALUES
                    ('svc', '2026-09-15 00:01:00.000', '{vis}', 'US', toIPv6OrNull('1.2.3.4'), '/v4', {{'ja4':'j1','ua':'A'}}, {{}}, 1000, 5000, 1, 100, 200, 64500),
                    ('svc', '2026-09-15 00:02:00.000', '{vis}', 'CA', toIPv6OrNull('0.0.0.0'), '/z4', {{'ja4':'j1','ua':'B'}}, {{}}, 1000, 6000, 1, 100, 200, 64501),
                    ('svc', '2026-09-15 00:03:00.000', '{vis}', 'GB', toIPv6OrNull('2001:db8::1'), '/v6', {{'ja4':'j1','ua':'C'}}, {{}}, 1000, 7000, 1, 100, 200, 64502),
                    ('svc', '2026-09-15 00:04:00.000', '{vis}', 'DE', toIPv6OrNull('::'), '/unspec', {{'ja4':'j1','ua':'D'}}, {{}}, 1000, 8000, 0, 100, 404, 64503),
                    ('svc', '2026-09-15 00:05:00.000', '{vis}', 'FR', NULL, '/null', {{'ja4':'j1','ua':'E'}}, {{}}, 1000, 9000, 1, 100, 500, 64504);
                """
            )

            class _Client:
                def __init__(self) -> None:
                    self.calls: list[tuple[str, dict[str, Any]]] = []

                def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                    self.calls.append((sql, dict(params or {})))
                    bound = {
                        k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()
                    }
                    raw = str(db.query(sql, "JSON", params=bound)).strip()
                    return json.loads(raw)["data"] if raw else []

            client = _Client()
            svc = SimpleNamespace(service_id="svc", client=client)
            start, end = "2026-09-15T00:00:00Z", "2026-09-15T01:00:00Z"
            expected_detail = [
                ("1.2.3.4", ["/v4"], "1.2.3.4"),
                ("::ffff:1.2.3.4", ["/v4"], "1.2.3.4"),
                ("0.0.0.0", ["/z4"], "0.0.0.0"),
                ("2001:db8::1", ["/v6"], "2001:db8::1"),
                ("2001:0DB8::1", ["/v6"], "2001:db8::1"),
                ("::", ["/unspec"], "::"),
                ("", ["/null"], ""),
                ("not-an-ip", [], ""),
                (" 1.2.3.4 ", [], ""),
                ("1.2.3.4'; DROP TABLE request_facts_v2; --", [], ""),
            ]
            for ip_in, exp_urls, exp_ip_out in expected_detail:
                client.calls.clear()
                det = hs_sessions.sessions_detail(svc, SessionDetailRequest(), start, end, ip_in, "j1")  # type: ignore[arg-type]
                sql, q_params = client.calls[0]
                where_sql = sql.split("\n    WHERE ", 1)[1]
                assert "replaceRegexpOne" not in where_sql and "IPv6NumToString" not in where_sql
                assert [r["url"] for r in det["data"]] == exp_urls, (ip_in, det)
                if exp_urls:
                    assert det["data"][0]["ip"] == exp_ip_out
                if ip_in == "":
                    assert "isNull(client_ip)" in where_sql
                elif exp_urls:
                    assert "client_ip = toIPv6({ip_v6:String})" in where_sql
                    assert "ip_v6" in q_params
                else:
                    assert "0 = 1" in where_sql

            # Enrich: single IPv4 uses raw equality without regex or unused en_uips.
            client.calls.clear()
            single_row = [
                {
                    "ip": "1.2.3.4",
                    "ja4": "j1",
                    "session_start": "2026-09-15T00:01:00Z",
                    "session_end": "2026-09-15T00:01:00Z",
                    "req_count": 1,
                }
            ]
            hs_sessions._enrich_paginated_sessions(
                svc,  # type: ignore[arg-type]
                single_row,
                "service_id={service_id:String}",
                {"service_id": "svc"},
                table="request_facts_v2",
            )
            single_sql, single_params = client.calls[0]
            assert "replaceRegexpOne" not in single_sql and "IPv6NumToString" not in single_sql
            assert "client_ip = toIPv6('::ffff:1.2.3.4')" in single_sql
            assert "client_ip = pk.pk_ip" in single_sql
            assert "en_uips" not in single_params
            assert single_row[0]["country"] == "US" and single_row[0]["ua"] == "A"

            # Enrich: mixed IPv4 + IPv6 + unspecified '::' + NULL '' must never conflate '::' and NULL.
            client.calls.clear()
            mixed_rows = [
                {
                    "ip": "1.2.3.4",
                    "ja4": "j1",
                    "session_start": "2026-09-15T00:01:00Z",
                    "session_end": "2026-09-15T00:01:00Z",
                    "req_count": 1,
                },
                {
                    "ip": "2001:db8::1",
                    "ja4": "j1",
                    "session_start": "2026-09-15T00:03:00Z",
                    "session_end": "2026-09-15T00:03:00Z",
                    "req_count": 1,
                },
                {
                    "ip": "::",
                    "ja4": "j1",
                    "session_start": "2026-09-15T00:04:00Z",
                    "session_end": "2026-09-15T00:04:00Z",
                    "req_count": 1,
                },
                {
                    "ip": "",
                    "ja4": "j1",
                    "session_start": "2026-09-15T00:05:00Z",
                    "session_end": "2026-09-15T00:05:00Z",
                    "req_count": 1,
                },
            ]
            hs_sessions._enrich_paginated_sessions(
                svc,  # type: ignore[arg-type]
                mixed_rows,
                "service_id={service_id:String}",
                {"service_id": "svc"},
                table="request_facts_v2",
            )
            mixed_sql, _ = client.calls[0]
            assert "replaceRegexpOne" not in mixed_sql and "IPv6NumToString" not in mixed_sql
            assert (
                "(isNull(client_ip) OR client_ip IN (toIPv6('::ffff:1.2.3.4'), toIPv6('2001:db8::1'), toIPv6('::')))"
                in mixed_sql
            )
            assert [(r["country"], r["ua"]) for r in mixed_rows] == [
                ("US", "A"),
                ("GB", "C"),
                ("DE", "D"),
                ("FR", "E"),
            ]
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_enrich_paginated_sessions_prunes_distant_time_windows() -> None:
    from backend.high_scale import sessions as hs_sessions

    client = FakeRealCHClient(lambda _sql, _p: [])
    distant_rows = [
        {
            "ip": "203.0.113.10",
            "ja4": "j1",
            "session_start": "2026-09-08T12:00:00Z",
            "session_end": "2026-09-08T12:05:00Z",
            "req_count": 5,
        },
        {
            "ip": "203.0.113.11",
            "ja4": "j1",
            "session_start": datetime(2026, 9, 15, 11, 55, 0),
            "session_end": datetime(2026, 9, 15, 12, 0, 0),
            "req_count": 5,
        },
    ]
    hs_sessions._enrich_paginated_sessions(
        SimpleNamespace(service_id="svc-win", client=client),  # type: ignore[arg-type]
        distant_rows,
        "service_id={service_id:String}",
        {"service_id": "svc-win"},
    )
    distant_sql, distant_params = client.calls[0][0], client.calls[0][1]
    assert "event_timestamp >= toDateTime(" in distant_sql and " OR (" in distant_sql
    assert distant_params["scan_start"] == datetime(2026, 9, 8, 12, 0, 0, tzinfo=UTC)
    assert distant_params["end_time"] == datetime(2026, 9, 15, 12, 0, 0, 1000, tzinfo=UTC)

    # Naive UTC timestamp must not shift by local timezone.
    lo_expected = int(datetime(2026, 9, 15, 11, 55, 0, tzinfo=UTC).timestamp())
    assert f"toDateTime({lo_expected}, 'UTC')" in distant_sql

    # Adjacent cluster does not add an OR disjunction.
    client.calls.clear()
    close_rows = [
        {
            "ip": "203.0.113.10",
            "ja4": "j1",
            "session_start": "2026-09-15T11:50:00Z",
            "session_end": "2026-09-15T11:55:00Z",
            "req_count": 5,
        },
        {
            "ip": "203.0.113.11",
            "ja4": "j1",
            "session_start": "2026-09-15T11:56:00Z",
            "session_end": "2026-09-15T12:00:00Z",
            "req_count": 5,
        },
    ]
    hs_sessions._enrich_paginated_sessions(
        SimpleNamespace(service_id="svc-win", client=client),  # type: ignore[arg-type]
        close_rows,
        "service_id={service_id:String}",
        {"service_id": "svc-win"},
    )
    assert " OR (" not in client.calls[0][0]

    # Many disjoint windows are capped to _MAX_ENRICH_TIME_WINDOWS.
    many_intervals = [(i * 3600, i * 3600 + 60) for i in range(40)]
    merged = hs_sessions._merged_enrich_time_windows(many_intervals)
    assert len(merged) == hs_sessions._MAX_ENRICH_TIME_WINDOWS
    assert merged[0][0] == 0 and merged[-1][1] == 39 * 3600 + 60

    # Single contiguous span strictly narrower than [scan_start, end_time) still prunes.
    client.calls.clear()
    narrow_params = {
        "service_id": "svc-win",
        "scan_start": datetime(2026, 9, 8, 12, 0, 0, tzinfo=UTC),
        "end_time": datetime(2026, 9, 15, 12, 0, 0, tzinfo=UTC),
    }
    hs_sessions._enrich_paginated_sessions(
        SimpleNamespace(service_id="svc-win", client=client),  # type: ignore[arg-type]
        close_rows,
        "service_id={service_id:String}",
        narrow_params,
    )
    single_sql = client.calls[0][0]
    expected_lo = int(datetime(2026, 9, 15, 11, 50, 0, tzinfo=UTC).timestamp())
    expected_hi = int(datetime(2026, 9, 15, 12, 0, 1, tzinfo=UTC).timestamp())
    assert (
        f"AND ((event_timestamp >= toDateTime({expected_lo}, 'UTC') "
        f"AND event_timestamp < toDateTime({expected_hi}, 'UTC')))"
    ) in single_sql

    # Dense multi-span strictly narrower than [scan_start, end_time) also emits the covering span.
    client.calls.clear()
    dense_rows = [
        {
            "ip": "203.0.113.10",
            "ja4": "j1",
            "session_start": "2026-09-15T11:40:00Z",
            "session_end": "2026-09-15T11:48:00Z",
            "req_count": 5,
        },
        {
            "ip": "203.0.113.11",
            "ja4": "j1",
            "session_start": "2026-09-15T11:51:00Z",
            "session_end": "2026-09-15T12:00:00Z",
            "req_count": 5,
        },
    ]
    hs_sessions._enrich_paginated_sessions(
        SimpleNamespace(service_id="svc-win", client=client),  # type: ignore[arg-type]
        dense_rows,
        "service_id={service_id:String}",
        narrow_params,
    )
    dense_sql = client.calls[0][0]
    dense_lo = int(datetime(2026, 9, 15, 11, 40, 0, tzinfo=UTC).timestamp())
    assert (
        f"AND ((event_timestamp >= toDateTime({dense_lo}, 'UTC') "
        f"AND event_timestamp < toDateTime({expected_hi}, 'UTC')))"
    ) in dense_sql

    # Single span covering the full [scan_start, end_time) adds no redundant window clause.
    client.calls.clear()
    full_params = {
        "service_id": "svc-win",
        "scan_start": datetime(2026, 9, 15, 11, 50, 0, tzinfo=UTC),
        "end_time": datetime(2026, 9, 15, 12, 0, 1, tzinfo=UTC),
    }
    hs_sessions._enrich_paginated_sessions(
        SimpleNamespace(service_id="svc-win", client=client),  # type: ignore[arg-type]
        close_rows,
        "service_id={service_id:String}",
        full_params,
    )
    assert "event_timestamp >= toDateTime(" not in client.calls[0][0]


def test_enrich_paginated_sessions_gates_cmcd_map_read_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    import json
    import re

    import chdb

    from backend.high_scale import sessions as hs_sessions
    from backend.high_scale.sessions import sessions_endpoint

    db_name = "test_enrich_cmcd_gate"
    with chdb.session.Session() as db:
        db.query(f"CREATE DATABASE IF NOT EXISTS {db_name}")
        db.query(
            f"""
            CREATE TABLE {db_name}.request_facts (
                service_id String,
                event_timestamp DateTime64(3, 'UTC'),
                precise_timestamp DateTime64(3, 'UTC'),
                batch_id UUID,
                publication_state String,
                country String,
                client_ip String,
                url String,
                custom_fields Map(String, String),
                cmcd Map(String, String),
                sample_rate Float64
            ) ENGINE = MergeTree()
            ORDER BY (service_id, event_timestamp)
            """
        )
        db.query(
            f"""
            CREATE TABLE {db_name}.high_scale_batch_publications (
                batch_id UUID,
                service_id String,
                domain String,
                generation String,
                publication_state String,
                manifest_version UInt64
            ) ENGINE = MergeTree()
            ORDER BY tuple()
            """
        )
        bid = "00000000-0000-0000-0000-000000000099"
        db.query(
            f"INSERT INTO {db_name}.high_scale_batch_publications VALUES "
            f"('{bid}', 'svc-cmcd', 'request', '1', 'visible', 1)"
        )
        db.query(
            f"""
            INSERT INTO {db_name}.request_facts VALUES
            ('svc-cmcd', toDateTime64('2026-09-15 11:55:00.000', 3, 'UTC'),
             toDateTime64('2026-09-15 11:55:00.250', 3, 'UTC'), '{bid}', 'visible', 'US',
             '203.0.113.10', '/seg1.m4s',
             map('ja4', 'j1', 'status', '200', 'resp_bytes', '512', 'edge', '1', 'ua', 'UA1'),
             map('sid', 'stream-1'), 1.0)
            """
        )
        db.query(f"USE {db_name}")
        monkeypatch.setattr("backend.high_scale.sessions.request_facts_read_table", lambda: "request_facts")
        monkeypatch.setattr("backend.high_scale.sessions.session_rollup_read_enabled", lambda: False)

        class _ChdbClient(FakeRealCHClient):
            def __init__(self) -> None:
                super().__init__(self._run)

            def _run(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
                if "sessions:ja4_dict" in sql:
                    return [{"ja4": "j1", "has_ipv6": 0}]
                if "request_aggregates_1h_v2_marker" in sql or "request_aggregates" in sql:
                    return []
                if "sessions:page" in sql or "needs_fallback_row" in sql:
                    return [
                        {
                            "ip": "203.0.113.10",
                            "jid": 1,
                            "session_start": "2026-09-15 11:55:00.000",
                            "session_end": "2026-09-15 11:55:00.000",
                            "req_count": 1,
                            "total_sessions": 1,
                            "needs_fallback": 0,
                        }
                    ]
                rendered = sql
                for k, v in params.items():
                    if isinstance(v, datetime):
                        lit = f"'{v.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}'"
                    else:
                        lit = f"'{str(v).replace(chr(39), chr(92) + chr(39))}'"
                    rendered = re.sub(rf"\{{{re.escape(k)}:[^}}]+\}}", lit, rendered)
                raw = str(db.query(rendered, "JSON")).strip()
                return list(json.loads(raw).get("data", [])) if raw else []

        try:
            for cmcd_on in (False, True):
                hs_sessions._ja4_dict_cache.clear()
                hs_sessions._sessions_memo.cache.clear()
                hs_sessions._sessions_memo._telemetry_cache.clear()
                monkeypatch.setattr(
                    "backend.config.load_config",
                    lambda _sid, _on=cmcd_on: {"service_id": _sid, "cmcd": {"enabled": _on}},
                )
                monkeypatch.setattr(
                    "backend.config.active_log_field_ids",
                    lambda _cfg: ["url", "status", "edge", "ja4", "ua"],
                )
                client = _ChdbClient()
                res = sessions_endpoint(
                    SimpleNamespace(service_id="svc-cmcd", client=client),  # type: ignore[arg-type]
                    SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
                    "2026-09-08T12:00:00Z",
                    "2026-09-15T12:00:00Z",
                )
                enrich_sql = next(sql for sql, _, _ in client.calls if "sessions:enrich" in sql)
                assert "event_timestamp >= toDateTime(" in enrich_sql
                assert res["sessions"][0]["unique_urls"] == 1
                assert res["sessions"][0]["country"] == "US"
                if cmcd_on:
                    assert "cmcd['sid'] AS en_cmcd_sid" in enrich_sql
                    assert res["sessions"][0]["is_streaming"] is True
                    assert res["has_cmcd"] is True
                else:
                    assert "cmcd['sid']" not in enrich_sql
                    assert "toUInt64(0) AS en_streaming_reqs" in enrich_sql
                    assert res["sessions"][0]["is_streaming"] is False
                    assert res["has_cmcd"] is False
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_sessions_skips_cmcd_projection_facts_probe_when_cfg_none(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import sessions as hs_sessions

    hs_sessions._ja4_dict_cache.clear()
    hs_sessions._sessions_memo.cache.clear()
    hs_sessions._sessions_memo._telemetry_cache.clear()
    monkeypatch.setattr("backend.config.load_config", lambda _sid: None)

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "cmcd_projection_facts" in sql:
            raise AssertionError(f"unexpected cmcd_projection_facts probe: {sql}")
        if "sessions:ja4_dict" in sql:
            return [{"ja4": "j1", "has_ipv6": 0}]
        if "needs_fallback_row" in sql:
            return [
                {
                    "ip": "203.0.113.10",
                    "jid": 1,
                    "session_start": "2026-09-15 00:00:00.000",
                    "session_end": "2026-09-15 00:01:00.000",
                    "req_count": 2,
                    "total_sessions": 1,
                    "any_ja4": 1,
                    "needs_fallback": 0,
                }
            ]
        if "sessions:enrich" in sql:
            return [{"row_idx": 0, "en_unique_urls": 1, "en_country": "US", "en_streaming_reqs": 0}]
        return []

    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 2, tzinfo=UTC), {})
    client = FakeRealCHClient(_handler, pending=pending)
    res = hs_sessions.sessions_endpoint(
        SimpleNamespace(service_id="svc-no-cmcd-probe", client=client),  # type: ignore[arg-type]
        SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    assert not any("cmcd_projection_facts" in sql for sql, _, _ in client.calls)
    assert res["has_cmcd"] is False


def test_sessions_ja4_dict_rollup_parity_in_chdb(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    import json

    chdb = pytest.importorskip("chdb.session")
    from backend.core.clickhouse.params import _date_value
    from backend.high_scale import sessions as hs_sessions

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    vis = "00000000-0000-4000-8000-000000000001"
    pend = "00000000-0000-4000-8000-000000000002"
    db = chdb.Session(str(tmp_path))
    try:
        db.query(
            f"""
            SET session_timezone='UTC';
            SET date_time_input_format='best_effort';
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UUID,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version)
                ORDER BY (service_id, domain, generation, batch_id);
            CREATE TABLE request_aggregates_v2
                (service_id LowCardinality(String), bucket_start DateTime('UTC'),
                 dimension LowCardinality(String), value String, request_count UInt64,
                 w_request_count Float64 DEFAULT 0,
                 batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2))
                ENGINE = MergeTree()
                ORDER BY (service_id, dimension, bucket_start, value, batch_id);
            CREATE TABLE request_aggregates_1h_v2
                (service_id LowCardinality(String), bucket_start DateTime('UTC'),
                 dimension LowCardinality(String), value String, request_count UInt64,
                 w_request_count Float64 DEFAULT 0,
                 generation UInt64)
                ENGINE = MergeTree()
                ORDER BY (service_id, dimension, bucket_start, generation, value);
            CREATE TABLE request_aggregates_1h_v2_marker
                (service_id LowCardinality(String), bucket_start DateTime('UTC'),
                 generation UInt64, source_digest String, source_rows UInt64,
                 source_requests UInt64, built_at UInt64, source_w_requests Float64 DEFAULT 0)
                ENGINE = ReplacingMergeTree(generation)
                ORDER BY (service_id, bucket_start);
            CREATE TABLE request_aggregates_1h_v2_dirty
                (service_id LowCardinality(String), bucket_start DateTime('UTC'), dirty_at UInt64)
                ENGINE = ReplacingMergeTree(dirty_at)
                ORDER BY (service_id, bucket_start);
            INSERT INTO high_scale_batch_publications VALUES
                ('s_no_ipv6', 'request_aggregate', '1', '{vis}', 'visible', 1),
                ('s_no_ipv6', 'request_aggregate', '1', '{pend}', 'pending', 1),
                ('s_ipv6_cap', 'request_aggregate', '1', '{vis}', 'visible', 1),
                ('s_false_vars', 'request_aggregate', '1', '{vis}', 'visible', 1),
                ('s_unobs_zero', 'request_aggregate', '1', '{vis}', 'visible', 1),
                ('s_both', 'request_aggregate', '1', '{vis}', 'visible', 1),
                ('s_no_ja4_v4', 'request_aggregate', '1', '{vis}', 'visible', 1);
            INSERT INTO request_aggregates_1h_v2_marker
                (service_id, bucket_start, generation, source_digest, source_rows, source_requests, built_at)
            VALUES
                ('s_no_ipv6', '2026-09-15 01:00:00', 10, 'd1', 1, 1, 100),
                ('s_no_ipv6', '2026-09-15 02:00:00', 10, 'd2', 1, 1, 100),
                ('s_ipv6_cap', '2026-09-15 01:00:00', 10, 'd3', 1, 1, 100);
            INSERT INTO request_aggregates_1h_v2_dirty VALUES
                ('s_no_ipv6', '2026-09-15 02:00:00', 100);
            INSERT INTO request_aggregates_1h_v2
                (service_id, bucket_start, dimension, value, request_count, generation)
            VALUES
                ('s_no_ipv6', '2026-09-15 01:00:00', 'ja4', 'j_sealed', 5, 10),
                ('s_no_ipv6', '2026-09-15 01:00:00', 'is_ipv6', 'false', 10, 10),
                ('s_no_ipv6', '2026-09-15 01:00:00', 'is_ipv6', 'true', 0, 10),
                ('s_no_ipv6', '2026-09-15 02:00:00', 'is_ipv6', 'true', 99, 10);
            INSERT INTO request_aggregates_v2
                (service_id, bucket_start, dimension, value, request_count, batch_id, publication_state)
            VALUES
                ('s_no_ipv6', '2026-09-15 02:10:00', 'ja4', 'j_live', 2, '{vis}', 'visible'),
                ('s_no_ipv6', '2026-09-15 02:10:00', 'ja4', 'j_pending', 3, '{pend}', 'visible'),
                ('s_no_ipv6', '2026-09-15 02:10:00', 'is_ipv6', 'true', 5, '{pend}', 'visible'),
                ('s_ipv6_cap', '2026-09-15 03:10:00', 'is_ipv6', 'true', 1, '{vis}', 'visible'),
                ('s_ipv6_cap', '2026-09-15 03:10:00', 'is_ipv6', '1', 2, '{vis}', 'visible'),
                ('s_ipv6_cap', '2026-09-15 03:10:00', 'is_ipv6', 't', 1, '{vis}', 'visible'),
                ('s_ipv6_cap', '2026-09-15 03:10:00', 'is_ipv6', 'yes', 1, '{vis}', 'visible'),
                ('s_false_vars', '2026-09-15 02:10:00', 'is_ipv6', '0', 1, '{vis}', 'visible'),
                ('s_false_vars', '2026-09-15 02:10:00', 'is_ipv6', 'F', 1, '{vis}', 'visible'),
                ('s_false_vars', '2026-09-15 02:10:00', 'is_ipv6', 'NO', 1, '{vis}', 'visible'),
                ('s_false_vars', '2026-09-15 02:10:00', 'ja4', 'j_v4', 3, '{vis}', 'visible'),
                ('s_unobs_zero', '2026-09-15 02:10:00', 'is_ipv6', 'false', 0, '{vis}', 'visible'),
                ('s_unobs_zero', '2026-09-15 02:10:00', 'is_ipv6', 'unknown', 4, '{vis}', 'visible'),
                ('s_unobs_zero', '2026-09-15 02:10:00', 'ja4', 'j_unk', 2, '{vis}', 'visible'),
                ('s_both', '2026-09-15 02:10:00', 'is_ipv6', 'false', 2, '{vis}', 'visible'),
                ('s_both', '2026-09-15 02:10:00', 'is_ipv6', 'true', 1, '{vis}', 'visible'),
                ('s_both', '2026-09-15 02:10:00', 'ja4', 'j_both', 3, '{vis}', 'visible'),
                ('s_no_ja4_v4', '2026-09-15 02:10:00', 'is_ipv6', 'false', 4, '{vis}', 'visible');
            """
        )
        many_ja4 = ", ".join(f"('s_ipv6_cap', '2026-09-15 01:00:00', 'ja4', 'j_{i:03d}', 1, 10)" for i in range(300))
        db.query(
            "INSERT INTO request_aggregates_1h_v2 "
            "(service_id, bucket_start, dimension, value, request_count, generation) "
            f"VALUES {many_ja4}"
        )

        def _query(sid: str, s: datetime, e: datetime) -> list[dict[str, Any]]:
            client = SimpleNamespace(enable_hourly_rollups=True)
            sql, q_params = hs_sessions._build_ja4_dict_rollup_sql(client, sid, s, e)
            bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in q_params.items()}
            raw = str(db.query(sql, "JSON", params=bound))
            return json.loads(raw)["data"] if raw.strip() else []

        start_long = datetime(2026, 9, 15, 0, 30, tzinfo=UTC)
        end_long = datetime(2026, 9, 15, 3, 30, tzinfo=UTC)
        no_ipv6_rows = _query("s_no_ipv6", start_long, end_long)
        assert no_ipv6_rows == [
            {"ja4": "", "has_ipv6": 0, "ipv6_observed": 1},
            {"ja4": "j_live", "has_ipv6": 0, "ipv6_observed": 0},
            {"ja4": "j_sealed", "has_ipv6": 0, "ipv6_observed": 0},
        ]

        cap_rows = _query("s_ipv6_cap", start_long, end_long)
        assert [r for r in cap_rows if int(r["has_ipv6"]) == 1] == [{"ja4": "", "has_ipv6": 1, "ipv6_observed": 1}]
        assert len([r for r in cap_rows if int(r["has_ipv6"]) == 0 and int(r["ipv6_observed"]) == 0]) == (
            hs_sessions._MAX_PACKED_JA4 + 1
        )

        short_start = datetime(2026, 9, 15, 2, 0, tzinfo=UTC)
        short_end = datetime(2026, 9, 15, 3, 0, tzinfo=UTC)
        short_rows = _query("s_no_ipv6", short_start, short_end)
        assert short_rows == [{"ja4": "j_live", "has_ipv6": 0, "ipv6_observed": 0}]

        assert _query("s_false_vars", short_start, short_end) == [
            {"ja4": "", "has_ipv6": 0, "ipv6_observed": 1},
            {"ja4": "j_v4", "has_ipv6": 0, "ipv6_observed": 0},
        ]
        assert _query("s_unobs_zero", short_start, short_end) == [
            {"ja4": "j_unk", "has_ipv6": 0, "ipv6_observed": 0},
        ]
        assert _query("s_both", short_start, short_end) == [
            {"ja4": "", "has_ipv6": 1, "ipv6_observed": 1},
            {"ja4": "", "has_ipv6": 0, "ipv6_observed": 1},
            {"ja4": "j_both", "has_ipv6": 0, "ipv6_observed": 0},
        ]
        assert _query("s_no_ja4_v4", short_start, short_end) == [
            {"ja4": "", "has_ipv6": 0, "ipv6_observed": 1},
        ]

        # Real-shaped client uses _resolve_hourly_rollup_plan and omits marker/dirty LEFT JOIN (inline and CTE paths).
        class _ChdbPlanClient:
            enable_hourly_rollups = True
            _http = SimpleNamespace(_transport=object())

            def __init__(self) -> None:
                self.calls: list[str] = []

            def execute(self, sql: str, q_params: dict[str, Any]) -> list[dict[str, Any]]:
                self.calls.append(sql)
                bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in q_params.items()}
                raw = str(db.query(sql, "JSON", params=bound))
                return json.loads(raw)["data"] if raw.strip() else []

        from backend.high_scale import aggregate_query as aq

        aq._invalidate_agg_hourly_plan_cache("")
        plan_client = _ChdbPlanClient()
        for analyzer in (0, 1):
            db.query(f"SET enable_analyzer = {analyzer}")
            aq._invalidate_agg_hourly_plan_cache("s_no_ipv6")
            plan_client.calls.clear()
            pinned_sql, pinned_params = hs_sessions._build_ja4_dict_rollup_sql(
                plan_client, "s_no_ipv6", start_long, end_long
            )
            assert "request_aggregates_1h_v2_marker" not in pinned_sql
            assert "request_aggregates_1h_v2_dirty" not in pinned_sql
            assert "request_aggregates_1h_v2" in pinned_sql
            pinned_rows = plan_client.execute(pinned_sql, pinned_params)
            assert pinned_rows == no_ipv6_rows

        # >48 clean hours exercises the WITH _clean_pairs CTE branch in both analyzer modes.
        many_start = datetime(2026, 9, 10, 0, 0, tzinfo=UTC)
        many_marker_vals = ", ".join(
            f"('s_many_hrs', '{(many_start + timedelta(hours=i)):%Y-%m-%d %H:%M:%S}', {i % 40 + 1}, 'd{i}', 1, 1, 100)"
            for i in range(52)
        )
        many_agg_vals = ", ".join(
            f"('s_many_hrs', '{(many_start + timedelta(hours=i)):%Y-%m-%d %H:%M:%S}', 'ja4', 'j_{i % 3}', 1, {i % 40 + 1})"
            for i in range(52)
        )
        db.query(
            "INSERT INTO request_aggregates_1h_v2_marker "
            "(service_id, bucket_start, generation, source_digest, source_rows, source_requests, built_at) "
            f"VALUES {many_marker_vals}"
        )
        db.query(
            "INSERT INTO request_aggregates_1h_v2 "
            "(service_id, bucket_start, dimension, value, request_count, generation) "
            f"VALUES {many_agg_vals}"
        )
        many_end = many_start + timedelta(hours=52)
        expected_many = _query("s_many_hrs", many_start, many_end)
        for analyzer in (0, 1):
            db.query(f"SET enable_analyzer = {analyzer}")
            aq._invalidate_agg_hourly_plan_cache("s_many_hrs")
            cte_sql, cte_params = hs_sessions._build_ja4_dict_rollup_sql(
                plan_client, "s_many_hrs", many_start, many_end
            )
            assert "WITH _clean_pairs AS (" in cte_sql
            assert "request_aggregates_1h_v2_marker" not in cte_sql
            assert "request_aggregates_1h_v2_dirty" not in cte_sql
            assert plan_client.execute(cte_sql, cte_params) == expected_many
    finally:
        db.close()


def test_sessions_ja4_dict_rollup_ipv6_observed_vs_unobserved_and_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import sessions as hs_sessions

    hs_sessions._ja4_dict_cache.clear()
    hs_sessions._sessions_memo.cache.clear()
    hs_sessions._sessions_memo._telemetry_cache.clear()
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    pending = PendingBatchSnapshot(datetime(2026, 9, 15, 2, tzinfo=UTC), {})
    start, end = "2026-09-15T00:00:00Z", "2026-09-15T01:00:00Z"

    cases = [
        (
            "svc-obs-v4",
            [{"ja4": "", "has_ipv6": 0, "ipv6_observed": 1}, {"ja4": "j1", "has_ipv6": 0, "ipv6_observed": 0}],
            False,
        ),
        (
            "svc-obs-v6",
            [
                {"ja4": "", "has_ipv6": 1, "ipv6_observed": 1},
                {"ja4": "", "has_ipv6": 0, "ipv6_observed": 1},
                {"ja4": "j1", "has_ipv6": 0, "ipv6_observed": 0},
            ],
            True,
        ),
        ("svc-unobs", [{"ja4": "j1", "has_ipv6": 0, "ipv6_observed": 0}], True),
        ("svc-no-ja4-v4", [{"ja4": "", "has_ipv6": 0, "ipv6_observed": 1}], False),
    ]
    for sid, dict_rows, expect_ipv6 in cases:
        seen: list[str] = []

        def _handler(
            sql: str, _params: dict[str, Any], _rows: list[dict[str, Any]] = dict_rows
        ) -> list[dict[str, Any]]:
            if "sessions:ja4_dict" in sql:
                seen.append("ja4_dict")
                return _rows
            if "needs_fallback_row" in sql:
                seen.append("packed_v6" if "ip128" in sql else "packed_v4")
                return []
            if "sessions:page" in sql:
                seen.append("general")
            return []

        client = FakeRealCHClient(_handler, pending=pending)
        svc = SimpleNamespace(service_id=sid, client=client)
        hs_sessions.sessions_endpoint(
            svc,  # type: ignore[arg-type]
            SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
            start,
            end,
        )
        expected_packed = "packed_v6" if expect_ipv6 else "packed_v4"
        assert seen == ["ja4_dict", expected_packed], (sid, seen)

        seen.clear()
        hs_sessions.sessions_endpoint(
            svc,  # type: ignore[arg-type]
            SessionsRequest(limit=10, sort_by="req_count", sort_dir="desc"),
            start,
            end,
        )
        assert seen == [expected_packed], (sid, seen)


def test_sessions_ja4_dict_unobserved_ipv6_avoids_fallback_in_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    import json
    from uuid import uuid4

    chdb = pytest.importorskip("chdb.session")
    from backend.core.clickhouse.params import _date_value
    from backend.high_scale import sessions as hs_sessions

    hs_sessions._ja4_dict_cache.clear()
    hs_sessions._sessions_memo.cache.clear()
    hs_sessions._sessions_memo._telemetry_cache.clear()
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    monkeypatch.setattr(hs_sessions, "is_real_clickhouse_client", lambda _c: True)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: None)

    db_name = f"hs_ja4_unobs_{uuid4().hex[:12]}"
    vis = "00000000-0000-4000-8000-000000000001"
    with chdb.Session() as db:
        db.query(f"SET session_timezone='UTC'; CREATE DATABASE {db_name}; USE {db_name}")
        try:
            db.query(
                f"""
                CREATE TABLE high_scale_batch_publications
                    (service_id String, domain String, generation String, batch_id UUID,
                     publication_state String, manifest_version UInt64)
                    ENGINE = ReplacingMergeTree(manifest_version)
                    ORDER BY (service_id, domain, generation, batch_id);
                CREATE TABLE request_aggregates_v2
                    (service_id LowCardinality(String), bucket_start DateTime('UTC'),
                     dimension LowCardinality(String), value String, request_count UInt64,
                     w_request_count Float64 DEFAULT 0,
                     batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2))
                    ENGINE = MergeTree()
                    ORDER BY (service_id, dimension, bucket_start, value, batch_id);
                CREATE TABLE request_facts_v2 (
                    service_id LowCardinality(String),
                    event_timestamp DateTime64(3, 'UTC'),
                    batch_id UUID,
                    country LowCardinality(String),
                    client_ip Nullable(IPv6),
                    url String,
                    custom_fields Map(String, String),
                    cmcd Map(String, String),
                    `_cf_tcp_rtt` Nullable(UInt32),
                    `_cf_edge` Nullable(UInt8),
                    `_cf_resp_bytes` Nullable(UInt64),
                    `_cf_status` Nullable(UInt16),
                    `_cf_asn` Nullable(UInt32),
                    `_cf_sample_prob` Nullable(Float64)
                ) ENGINE = MergeTree()
                ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp);
                INSERT INTO high_scale_batch_publications VALUES
                    ('s_v4', 'request', '1', '{vis}', 'visible', 1),
                    ('s_v4', 'request_aggregate', '1', '{vis}', 'visible', 1),
                    ('s_v6', 'request', '1', '{vis}', 'visible', 1),
                    ('s_v6', 'request_aggregate', '1', '{vis}', 'visible', 1),
                    ('s_unobs', 'request', '1', '{vis}', 'visible', 1),
                    ('s_unobs', 'request_aggregate', '1', '{vis}', 'visible', 1);
                INSERT INTO request_aggregates_v2
                    (service_id, bucket_start, dimension, value, request_count, batch_id, publication_state)
                VALUES
                    ('s_v4', '2026-09-15 00:05:00', 'ja4', 'j1', 1, '{vis}', 'visible'),
                    ('s_v4', '2026-09-15 00:05:00', 'is_ipv6', 'false', 1, '{vis}', 'visible'),
                    ('s_v6', '2026-09-15 00:05:00', 'ja4', 'j1', 1, '{vis}', 'visible'),
                    ('s_v6', '2026-09-15 00:05:00', 'is_ipv6', 'true', 1, '{vis}', 'visible'),
                    ('s_unobs', '2026-09-15 00:05:00', 'ja4', 'j1', 1, '{vis}', 'visible');
                INSERT INTO request_facts_v2
                    (service_id, event_timestamp, batch_id, country, client_ip, url, custom_fields, cmcd,
                     `_cf_tcp_rtt`, `_cf_edge`, `_cf_resp_bytes`, `_cf_status`, `_cf_asn`)
                VALUES
                    ('s_v4', '2026-09-15 00:05:00.000', '{vis}', 'US', toIPv6OrNull('1.2.3.4'), '/v4', {{'ja4':'j1','status':'200'}}, {{}}, 5000, 1, 100, 200, 64500),
                    ('s_v6', '2026-09-15 00:05:00.000', '{vis}', 'US', toIPv6OrNull('2001:db8::1'), '/v6', {{'ja4':'j1','status':'200'}}, {{}}, 5000, 1, 100, 200, 64500),
                    ('s_unobs', '2026-09-15 00:05:00.000', '{vis}', 'US', toIPv6OrNull('2001:db8::2'), '/unobs', {{'ja4':'j1','status':'200'}}, {{}}, 5000, 1, 100, 200, 64500);
                """
            )

            class _Client:
                def __init__(self) -> None:
                    self.calls: list[str] = []

                def rewrite_publication_fence(self, sql: str, _params: dict[str, Any] | None = None) -> str:
                    marker = (
                        "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
                        "WHERE service_id={service_id:String} AND domain='request' "
                        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
                    )
                    return sql.replace(marker, f"batch_id = toUUID('{vis}')")

                def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                    self.calls.append(sql)
                    bound = {
                        k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()
                    }
                    raw = str(db.query(sql, "JSON", params=bound)).strip()
                    return json.loads(raw)["data"] if raw else []

            start, end = "2026-09-15T00:00:00Z", "2026-09-15T01:00:00Z"
            for sid, expect_ip, expect_v6 in (
                ("s_v4", "1.2.3.4", False),
                ("s_v6", "2001:db8::1", True),
                ("s_unobs", "2001:db8::2", True),
            ):
                client = _Client()
                svc = SimpleNamespace(service_id=sid, client=client)
                res = hs_sessions.sessions_endpoint(
                    svc,  # type: ignore[arg-type]
                    SessionsRequest(limit=10, sort_by="session_start", sort_dir="desc"),
                    start,
                    end,
                )
                assert any("sessions:ja4_dict" in q for q in client.calls), sid
                packed_qs = [q for q in client.calls if "needs_fallback_row" in q]
                assert len(packed_qs) == 1, (sid, client.calls)
                assert ("ip128" in packed_qs[0]) is expect_v6, (sid, expect_v6)
                assert not any("sessions:page" in q and "needs_fallback_row" not in q for q in client.calls), sid
                assert [(s["ip"], s["ja4"]) for s in res["sessions"]] == [(expect_ip, "j1")], (sid, res)

                client.calls.clear()
                res2 = hs_sessions.sessions_endpoint(
                    svc,  # type: ignore[arg-type]
                    SessionsRequest(limit=10, sort_by="req_count", sort_dir="desc"),
                    start,
                    end,
                )
                assert not any("sessions:ja4_dict" in q for q in client.calls), sid
                assert [(s["ip"], s["ja4"]) for s in res2["sessions"]] == [(expect_ip, "j1")], (sid, res2)
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_r79_packed_sessions_rewrite_cf_ja4_and_single_ja4_and_sample_prob_binding() -> None:
    from backend.core.clickhouse.client import ClickHouseClient
    from backend.high_scale import sessions as hs_sessions

    client = object.__new__(ClickHouseClient)
    client._ready_materialized_cf_keys = lambda *, table=None: frozenset({"ja4", "sample_prob"})  # type: ignore[method-assign]
    base_s = 1_789_466_400
    where = f"service_id = 's' AND event_timestamp >= toDateTime({base_s}, 'UTC')"

    for allow_ipv6 in (False, True):
        for end_s, end_ceil_s in (
            (base_s + 1800, None),
            (base_s + 3600, None),
            (base_s + 7200, None),
            (base_s + 1801, base_s + 1800),
        ):
            for ja4_values in ([""], ["j1"], ["", "j1"]):
                packed = hs_sessions._build_packed_sessions_page_sql(
                    where,
                    ja4_values=ja4_values,
                    base_s=base_s,
                    end_s=end_s,
                    end_ceil_s=end_ceil_s,
                    sort_by="req_count",
                    sort_dir="DESC",
                    allow_ipv6=allow_ipv6,
                    table="request_facts_v2",
                    assume_bounds_enforced=True,
                )
                assert packed is not None
                sql, params = packed
                assert "SELECT *," not in sql
                assert sql.count("`_cf_sample_prob`") == 1
                assert "`_cf_sample_prob` AS _sp" in sql
                if len(ja4_values) == 1:
                    assert "transform(" not in sql
                    assert "if(custom_fields['ja4'] = {jk0:String}, 0, 1)" in sql
                rewritten = client.rewrite_publication_fence(sql, params)
                assert "custom_fields['ja4']" not in rewritten
                assert "`_cf_ja4`" in rewritten

    # Keyed v4/v6 SQL also drops SELECT *, so rewrite_publication_fence rewrites custom_fields['ja4'].
    arm = hs_sessions._RawSessionArm("event_timestamp", f"PREWHERE {where}", "scan_start", "end_time")
    sources = hs_sessions._SessionPageSources("request_facts_v2", (arm,))
    for ip_form in (hs_sessions._IP_FORM_V4, hs_sessions._IP_FORM_V6):
        keyed_sql = hs_sessions._build_keyed_sessions_page_sql(
            sources,
            base_s=base_s,
            end_s=base_s + 7200,
            sort_by="session_start",
            sort_dir="DESC",
            ip_form=ip_form,
            flag_ja4=True,
            ja4_values=["", "j1"],
        )
        assert keyed_sql is not None
        assert "SELECT *," not in keyed_sql
        rewritten_keyed = client.rewrite_publication_fence(keyed_sql, {"kjd0": "", "kjd1": "j1"})
        assert "custom_fields['ja4']" not in rewritten_keyed
        assert "`_cf_ja4`" in rewritten_keyed


def test_r79_packed_sessions_v2_binary_ipv4_extraction_parity_in_chdb() -> None:
    import json
    from uuid import uuid4

    chdb = pytest.importorskip("chdb.session")
    from backend.core.clickhouse.constants import REQUEST_FACTS_V2_CLIENT_IP_SQL
    from backend.high_scale import sessions as hs_sessions

    db_name = f"hs_r79_ip4_{uuid4().hex[:12]}"
    cases = [
        ("c_null", "NULL", True),
        ("c_unspec", "toIPv6('::')", True),
        ("c_mapped_zero", "toIPv6('::ffff:0.0.0.0')", True),
        ("c_mapped_v4", "toIPv6('::ffff:10.20.30.40')", False),
        ("c_loopback_v6", "toIPv6('::1')", True),
        ("c_compat_v4", "toIPv6('::1.2.3.4')", True),
        ("c_nat64", "toIPv6('64:ff9b::1.2.3.4')", True),
        ("c_doc_v6", "toIPv6('2001:db8::1')", True),
    ]
    with chdb.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            db.query(
                """
                CREATE TABLE request_facts_v2 (
                    service_id LowCardinality(String),
                    event_timestamp DateTime64(3, 'UTC'),
                    client_ip Nullable(IPv6),
                    custom_fields Map(String, String),
                    `_cf_ja4` LowCardinality(String),
                    `_cf_sample_prob` Nullable(Float64)
                ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)
                """
            )
            values_sql = ", ".join(
                f"('{sid}', '2026-09-15 10:05:00.000', {ip_sql}, {{}}, 'j1', NULL)" for sid, ip_sql, _ in cases
            )
            db.query(f"INSERT INTO request_facts_v2 VALUES {values_sql}")
            base_s = int(datetime(2026, 9, 15, 10, 0, 0, tzinfo=UTC).timestamp())
            end_s = base_s + 1800

            for sid, _ip_sql, expect_fb in cases:
                parity_q = (
                    "WITH ifNull(client_ip, toIPv6('::')) AS _ip_nn, "
                    "reinterpretAsUInt128(reinterpretAsFixedString(_ip_nn)) AS _ip128_raw "
                    f"SELECT IPv4StringToNumOrDefault({REQUEST_FACTS_V2_CLIENT_IP_SQL}) AS old_num, "
                    f"if(bitAnd(_ip128_raw, {hs_sessions._V4_MAPPED_MASK_SQL}) = {hs_sessions._V4_MAPPED_PREFIX_SQL}, "
                    "toUInt32(byteSwap(_ip128_raw)), toUInt32(0)) AS new_num "
                    f"FROM request_facts_v2 WHERE service_id = '{sid}'"
                )
                prow = json.loads(str(db.query(parity_q, "JSON")))["data"][0]
                assert prow["new_num"] == prow["old_num"], sid

                packed = hs_sessions._build_packed_sessions_page_sql(
                    f"service_id = '{sid}'",
                    ja4_values=["j1"],
                    base_s=base_s,
                    end_s=end_s,
                    sort_by="ip",
                    sort_dir="ASC",
                    allow_ipv6=False,
                    table="request_facts_v2",
                    assume_bounds_enforced=True,
                )
                assert packed is not None
                sql, params = packed
                assert "REQUEST_FACTS_V2_CLIENT_IP_SQL" not in sql
                assert "replaceRegexpOne" not in sql
                assert "bitAnd(_ip_num," in sql
                sql = (
                    sql.replace("custom_fields['ja4']", "`_cf_ja4`")
                    .replace("{jk0:String}", f"'{params['jk0']}'")
                    .replace("{min_reqs_flag:UInt32}", "100")
                    .replace("{min_4xx_pct_flag:Float64}", "40.0")
                    .replace("{limit:UInt32}", "10")
                    .replace("{offset:UInt32}", "0")
                )
                rows = json.loads(str(db.query(sql, "JSON")))["data"]
                assert len(rows) == 1
                assert bool(int(rows[0]["needs_fallback"])) is expect_fb, sid
                if not expect_fb:
                    assert rows[0]["ip"] == "10.20.30.40"
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_r79_packed_single_pass_two_bucket_and_lex_ip_order_in_chdb() -> None:
    import json
    from uuid import uuid4

    chdb = pytest.importorskip("chdb.session")
    from backend.high_scale import sessions as hs_sessions

    db_name = f"hs_r79_sp_{uuid4().hex[:12]}"
    with chdb.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            db.query(
                """
                CREATE TABLE request_facts_v2 (
                    service_id LowCardinality(String),
                    event_timestamp DateTime64(3, 'UTC'),
                    client_ip Nullable(IPv6),
                    custom_fields Map(String, String),
                    `_cf_ja4` LowCardinality(String),
                    `_cf_sample_prob` Nullable(Float64)
                ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)
                """
            )
            db.query(
                """
                INSERT INTO request_facts_v2 VALUES
                ('s', '2026-09-15 10:00:00.000', toIPv6('::ffff:10.0.0.1'), {}, 'j1', 0.5),
                ('s', '2026-09-15 10:00:00.000', toIPv6('::ffff:2.0.0.1'), {}, 'j1', 0.5),
                ('s', '2026-09-15 10:00:00.000', toIPv6('::ffff:10.0.0.1'), {}, 'j1', 0.5),
                ('s', '2026-09-15 10:00:00.000', toIPv6('::ffff:2.0.0.1'), {}, 'j1', 0.5),
                ('s', '2026-09-15 10:29:59.999', toIPv6('::ffff:10.0.0.1'), {}, 'j1', 0.25),
                ('s', '2026-09-15 10:30:00.000', toIPv6('::ffff:10.0.0.1'), {}, 'j1', 0.25),
                ('s', '2026-09-15 10:00:00.500', toIPv6('::ffff:1.2.3.4'), {}, 'j2', 0.3),
                ('s', '2026-09-15 10:30:01.000', toIPv6('::ffff:1.2.3.4'), {}, 'j2', 0.3),
                ('s', '2026-09-15 10:15:00.000', toIPv6('::ffff:1.2.3.4'), {}, '', NULL),
                ('s', '2026-09-15 10:00:00.000', toIPv6('::ffff:10.0.0.1'), {}, 'j3', 0.5),
                ('s', '2026-09-15 10:00:00.000', toIPv6('::ffff:2.0.0.1'), {}, 'j3', 0.5),
                ('s_v6', '2026-09-15 10:00:00.000', toIPv6('2001:db8::1'), {}, 'j1', 0.5),
                ('s_v6', '2026-09-15 10:25:00.000', toIPv6('2001:db8::1'), {}, 'j1', 0.5),
                ('s_v6', '2026-09-15 10:00:00.000', toIPv6('::ffff:10.0.0.1'), {}, 'j1', 0.5),
                ('s_v6', '2026-09-15 10:00:00.000', toIPv6('::ffff:2.0.0.1'), {}, 'j1', 0.5),
                ('s_oor', '2026-09-15 10:05:00.000', toIPv6('::ffff:1.2.3.4'), {}, 'j1', NULL),
                ('s_oor', '2026-09-15 10:35:00.000', toIPv6('::ffff:1.2.3.4'), {}, 'j1', NULL),
                ('s_oor', '2026-09-15 11:10:00.000', toIPv6('::ffff:1.2.3.4'), {}, 'j1', NULL)
                """
            )
            base_s = int(datetime(2026, 9, 15, 10, 0, 0, tzinfo=UTC).timestamp())
            ja4s = ["", "j1", "j2", "j3"]

            def _run(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
                q = (
                    sql.replace("custom_fields['ja4']", "`_cf_ja4`")
                    .replace("{min_reqs_flag:UInt32}", "100")
                    .replace("{min_4xx_pct_flag:Float64}", "40.0")
                    .replace("{limit:UInt32}", "100")
                    .replace("{offset:UInt32}", "0")
                )
                for k, v in params.items():
                    q = q.replace(f"{{{k}:String}}", f"'{v}'")
                return json.loads(str(db.query(q, "JSON")))["data"]

            def _shape(rows: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
                return [
                    (
                        r["ip"],
                        ja4s[int(r["jid"])],
                        r["session_start"],
                        r["session_end"],
                        int(r["req_count"]),
                        int(r["sid"]),
                        int(r["total_sessions"]),
                        int(r["any_ja4"]),
                        int(r["needs_fallback"]),
                    )
                    for r in rows
                ]

            for analyzer in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                for sid, allow_v6 in (("s", False), ("s_v6", True)):
                    # <= 1800s: single-pass matches general 2-stage on the exact same bounded rows.
                    w_30m = (
                        f"service_id = '{sid}' "
                        f"AND event_timestamp >= toDateTime({base_s}, 'UTC') "
                        f"AND event_timestamp < toDateTime({base_s + 1800}, 'UTC')"
                    )
                    sp = hs_sessions._build_packed_sessions_page_sql(
                        w_30m,
                        ja4_values=ja4s,
                        base_s=base_s,
                        end_s=base_s + 1800,
                        sort_by="req_count",
                        sort_dir="DESC",
                        allow_ipv6=allow_v6,
                        table="request_facts_v2",
                        assume_bounds_enforced=True,
                    )
                    ref = hs_sessions._build_packed_sessions_page_sql(
                        w_30m,
                        ja4_values=ja4s,
                        base_s=base_s,
                        end_s=base_s + 7200,
                        sort_by="req_count",
                        sort_dir="DESC",
                        allow_ipv6=allow_v6,
                        table="request_facts_v2",
                        assume_bounds_enforced=True,
                    )
                    assert sp is not None and ref is not None
                    assert "gap_buckets AS" not in sp[0]
                    assert "pair_2b AS" not in sp[0]
                    assert "arraySort(" not in sp[0]
                    assert "gap_buckets AS" in ref[0]
                    assert _shape(_run(*sp)) == _shape(_run(*ref))

                    # end_s = base_s + 1801 with end_ceil_s = base_s + 1800 also selects single-pass.
                    sp_ceil = hs_sessions._build_packed_sessions_page_sql(
                        w_30m,
                        ja4_values=ja4s,
                        base_s=base_s,
                        end_s=base_s + 1801,
                        end_ceil_s=base_s + 1800,
                        sort_by="req_count",
                        sort_dir="DESC",
                        allow_ipv6=allow_v6,
                        table="request_facts_v2",
                        assume_bounds_enforced=True,
                    )
                    assert sp_ceil is not None and "gap_buckets AS" not in sp_ceil[0]
                    assert _shape(_run(*sp_ceil)) == _shape(_run(*ref))

                    # Lexicographic text ordering on tie: '10.0.0.1' < '2.0.0.1'.
                    sp_rows = _run(*sp)
                    j1_tie = [
                        r["ip"] for r in sp_rows if ja4s[int(r["jid"])] == "j1" and r["ip"] in ("10.0.0.1", "2.0.0.1")
                    ]
                    if sid == "s":
                        j3_tie = [r["ip"] for r in sp_rows if ja4s[int(r["jid"])] == "j3"]
                        assert j3_tie == ["10.0.0.1", "2.0.0.1"]
                    else:
                        assert j1_tie == ["10.0.0.1", "2.0.0.1"]

                    # EXPLAIN verifies Window step holds no formatted IP strings and scans MergeTree once.
                    q_exp = (
                        sp[0]
                        .replace("custom_fields['ja4']", "`_cf_ja4`")
                        .replace("{min_reqs_flag:UInt32}", "100")
                        .replace("{min_4xx_pct_flag:Float64}", "40.0")
                        .replace("{limit:UInt32}", "100")
                        .replace("{offset:UInt32}", "0")
                    )
                    for k, v in sp[1].items():
                        q_exp = q_exp.replace(f"{{{k}:String}}", f"'{v}'")
                    plan = str(db.query("EXPLAIN header=1 " + q_exp))
                    assert plan.count("ReadFromMergeTree") == 1
                    win_lines: list[str] = []
                    lines = plan.splitlines()
                    for idx, line in enumerate(lines):
                        if "Window (Window step" in line:
                            win_lines = lines[idx : idx + 15]
                            break
                    assert win_lines
                    assert not any("IPv4NumToString" in ln or "IPv6NumToString" in ln for ln in win_lines)

                    # 1800 < span <= 3600: two_bucket_split_ms matches general 2-stage identically.
                    w_60m = (
                        f"service_id = '{sid}' "
                        f"AND event_timestamp >= toDateTime({base_s}, 'UTC') "
                        f"AND event_timestamp < toDateTime({base_s + 3600}, 'UTC')"
                    )
                    tb = hs_sessions._build_packed_sessions_page_sql(
                        w_60m,
                        ja4_values=ja4s,
                        base_s=base_s,
                        end_s=base_s + 3600,
                        sort_by="req_count",
                        sort_dir="DESC",
                        allow_ipv6=allow_v6,
                        table="request_facts_v2",
                        assume_bounds_enforced=True,
                    )
                    ref_60m = hs_sessions._build_packed_sessions_page_sql(
                        w_60m,
                        ja4_values=ja4s,
                        base_s=base_s,
                        end_s=base_s + 7200,
                        sort_by="req_count",
                        sort_dir="DESC",
                        allow_ipv6=allow_v6,
                        table="request_facts_v2",
                        assume_bounds_enforced=True,
                    )
                    assert tb is not None and ref_60m is not None
                    assert "pair_2b AS" in tb[0]
                    assert "arraySort(" not in tb[0]
                    assert _shape(_run(*tb)) == _shape(_run(*ref_60m))

                    # Single-JA4 exact semantics: known 'j1' returns 0 for j1 rows and fallback=1 for others.
                    sp_one = hs_sessions._build_packed_sessions_page_sql(
                        w_30m,
                        ja4_values=["j1"],
                        base_s=base_s,
                        end_s=base_s + 1800,
                        sort_by="ip",
                        sort_dir="ASC",
                        allow_ipv6=allow_v6,
                        table="request_facts_v2",
                        assume_bounds_enforced=True,
                    )
                    assert sp_one is not None and "transform(" not in sp_one[0]
                    one_rows = _run(*sp_one)
                    assert (
                        any(int(r["needs_fallback"]) == 1 for r in one_rows)
                        if sid == "s"
                        else all(int(r["needs_fallback"]) == 0 for r in one_rows)
                    )

                # Guarded (assume_bounds_enforced=False) single-pass and 2-bucket flag out-of-range rows.
                for end_off in (1800, 3600):
                    guarded = hs_sessions._build_packed_sessions_page_sql(
                        "service_id = 's_oor'",
                        ja4_values=ja4s,
                        base_s=base_s,
                        end_s=base_s + end_off,
                        sort_by="req_count",
                        sort_dir="DESC",
                        allow_ipv6=False,
                        table="request_facts_v2",
                        assume_bounds_enforced=False,
                    )
                    assert guarded is not None
                    g_rows = _run(*guarded)
                    assert g_rows and int(g_rows[0]["needs_fallback"]) == 1
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")
