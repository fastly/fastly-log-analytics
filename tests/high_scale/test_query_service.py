from __future__ import annotations

import asyncio
import contextvars
import json
import re
import sqlite3
import time
from collections.abc import Iterator
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from threading import Event, Lock, current_thread
from time import monotonic, sleep
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import httpx
import pytest

from backend import config
from backend.core import clickhouse as ch
from backend.core.cache_state import ch_outcome_in, ch_ratio_predicates
from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, current_workload
from backend.core.metadata import usage_log
from backend.core.request_telemetry import Attribution, HighScaleSections, current_attribution, current_clickhouse_scope
from backend.high_scale import dashboard, network, origin, security
from backend.high_scale import insights as hs_insights
from backend.high_scale import performance as hs_performance
from backend.high_scale import security as hs_security
from backend.high_scale import sessions as hs_sessions
from backend.high_scale._common import KeysetCursor, request_filter_clauses
from backend.high_scale.aggregate_query import (
    AggregateRequest,
    query_clickhouse_aggregate,
    query_clickhouse_aggregates_batch,
)
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.capture import ALL_CAPTURED, captured_sources, insight_capture_mask
from backend.high_scale.dashboard import aggregates, bundle, header_metrics
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import (
    COLUMNS,
    DETECTIONS,
    botnet_grouping,
    cache_collapse_detail_endpoint,
    insights_endpoint,
)
from backend.high_scale.insights.rollup import ROLLUP_DETECTIONS, ROLLUP_SHAPES
from backend.high_scale.network import (
    get_pop_health,
    get_transport_metrics,
    network_bundle,
    network_health,
    network_quality,
)
from backend.high_scale.origin import ORIGIN_SEMANTIC_VERSION
from backend.high_scale.origin import aggregates as origin_aggregates
from backend.high_scale.performance import WATERFALL_SEMANTIC_VERSION, WATERFALL_UNWEIGHTED_SEMANTIC_VERSION
from backend.high_scale.query_service import (
    SCATTER_SAMPLE_SIZE,
    build_origin_projection_rows,
    build_performance_projection_rows,
    query_request_facts,
)
from backend.high_scale.query_service import (
    _timestamp as _fact_timestamp,
)
from backend.high_scale.recovery import RecoveryReport
from backend.high_scale.sampling import clickhouse_sample_weight_sql
from backend.high_scale.sessions import sessions_detail, sessions_endpoint
from backend.models.analytics import (
    AggregatesRequest,
    CacheCollapseDetailRequest,
    FieldValuesRequest,
    InsightsRequest,
    NetworkBundleRequest,
    NetworkHealthRequest,
    NetworkQualityRequest,
    PerformanceAggregatesResponse,
    SecurityTopBotsResponse,
    SessionDetailRequest,
    SessionsRequest,
    SessionsResponse,
)
from backend.models.common import FilterSpec
from backend.repositories.insights import registry
from backend.utils import telemetry
from backend.utils.telemetry import get_page_load_id, set_page_load_id
from tests.high_scale import test_ingest_controller as ingest_cases


class _Client:
    def __init__(self, rows):
        self.rows, self.sql, self.params = rows, "", None

    def execute(self, sql, params=None):
        self.sql, self.params = sql, params
        return self.rows


def _watermark(domain: str = "request") -> ServingWatermark:
    return ServingWatermark(
        "svc", domain, 1, datetime(2026, 9, 11, 20, 0, tzinfo=UTC), datetime(2026, 9, 11, 20, 5, tzinfo=UTC),
        "cursor", "event-2", "event-2", True,
    )  # fmt: skip


def _row(second: int, event_id: str) -> dict:
    return {"event_id": event_id, "timestamp": datetime(2026, 9, 11, 20, 0, second, tzinfo=UTC)}


def test_request_rum_and_cmcd_facts_queries() -> None:
    t0, t1 = datetime(2026, 9, 11, 20, 0, tzinfo=UTC), datetime(2026, 9, 11, 21, 0, tzinfo=UTC)
    client = _Client([_row(1, "event-1"), _row(2, "event-2")])
    page = query_request_facts(
        client, service_id="svc", start=t0, end=t1, cursor_secret=b"secret", watermark=_watermark(),
        limit=1, now=datetime(2026, 9, 11, 20, 6, tzinfo=UTC),
    )  # fmt: skip
    assert "publication_state = 'visible'" in client.sql
    assert "high_scale_batch_publications FINAL" not in client.sql
    assert "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in client.sql
    assert "domain='request'" in client.sql
    assert page.rows == (client.rows[0],)
    assert page.next_cursor and KeysetCursor.decode(page.next_cursor, b"secret").event_id == "event-1"
    assert page.metadata.exact is True and page.metadata.freshness_lag_seconds == 60

    bad_cursor = KeysetCursor(t0, "event-1", "svc", "rum_vitals").encode(b"secret")
    with pytest.raises(ValueError, match="service and domain"):
        query_request_facts(
            _Client([]), service_id="svc", start=t0, end=t1, cursor_secret=b"secret",
            watermark=_watermark(), cursor=bad_cursor,
        )  # fmt: skip

    for end_hour, limit, match in ((20, 100, "query end"), (21, 501, "between")):
        with pytest.raises(ValueError, match=match):
            query_request_facts(
                _Client([]), service_id="svc", start=t0, end=datetime(2026, 9, 11, end_hour, 0, tzinfo=UTC),
                cursor_secret=b"secret", watermark=_watermark(), limit=limit,
            )  # fmt: skip


@pytest.mark.no_postgres
def test_query_request_facts_uses_request_facts_v2_when_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    t0, t1 = datetime(2026, 9, 11, 20, 0, tzinfo=UTC), datetime(2026, 9, 11, 21, 0, tzinfo=UTC)
    client = _Client([_row(1, "event-1")])
    page = query_request_facts(
        client,
        service_id="svc",
        start=t0,
        end=t1,
        cursor_secret=b"secret",
        watermark=_watermark(),
        limit=10,
        now=datetime(2026, 9, 11, 20, 6, tzinfo=UTC),
    )
    assert len(page.rows) == 1
    assert "FROM request_facts_v2 " in client.sql
    assert "publication_state = 'visible'" not in client.sql
    assert "publication_state='visible'" not in client.sql
    assert "_cf_ts_ms" not in client.sql
    assert "IPv6NumToString(client_ip)" in client.sql
    assert "domain='request'" in client.sql


@pytest.mark.no_postgres
@pytest.mark.parametrize(("field", "value"), [("pop", "IAD"), ("country", "US"), ("domain", "example.org")])
def test_request_fact_filters_reject_disabled_fields(field: str, value: str, monkeypatch: pytest.MonkeyPatch) -> None:
    from fastapi import HTTPException

    from backend.models.admin import HighScaleRequestFactRequest
    from backend.routers.admin.high_scale import request_facts

    monkeypatch.setattr(config, "active_log_field_ids", lambda cfg: cfg["active_log_field_ids"])
    client = _Client([])
    service = SimpleNamespace(service_id="svc", client=client, cursor_secret=b"secret", watermark=_watermark)
    registry = SimpleNamespace(resolve=lambda sid: service)
    ctx = SimpleNamespace(
        service_id="svc",
        source={"active_log_field_ids": ["status"]},
        analyst_session=None,
        clamp=lambda start, end: (start, end),
    )
    req = HighScaleRequestFactRequest.model_validate(
        {"start_time": "2026-09-11T20:00:00Z", "end_time": "2026-09-11T20:05:00Z", field: value}
    )
    with pytest.raises(HTTPException) as exc:
        request_facts("svc", req, ctx, registry)
    assert exc.value.status_code == 400
    assert ("host" if field == "domain" else field) in exc.value.detail["message"]
    assert not client.sql
    ctx.source["active_log_field_ids"] = ["host", "pop", "country"]
    request_facts("svc", req, ctx, registry)
    assert client.params[f"filter_{field}"] == value


@pytest.mark.no_postgres
def test_request_fact_domain_filter_never_matches_a_path_or_query_string() -> None:
    client = _Client([])
    start = datetime(2026, 9, 11, 20, tzinfo=UTC)
    query_request_facts(
        client,
        service_id="svc",
        start=start,
        end=start + timedelta(minutes=5),
        cursor_secret=b"secret",
        watermark=_watermark(),
        domain_filter="example.org",
    )
    assert client.params["filter_domain"] == "example.org"
    assert "url ILIKE" not in client.sql


@pytest.mark.no_postgres
def test_request_fact_cursor_uses_recovered_millisecond_timestamp() -> None:
    start = datetime(2026, 9, 11, 20, 0, 0, 78000, tzinfo=UTC)
    end = datetime(2026, 9, 11, 20, 5, tzinfo=UTC)
    cursor_ts = datetime(2026, 9, 11, 20, 2, 15, 78000, tzinfo=UTC)
    cursor = KeysetCursor(cursor_ts, "00000000-0000-0000-0000-000000000001", "svc", "request").encode(b"secret")
    client = _Client([])
    query_request_facts(
        client, service_id="svc", start=start, end=end, cursor_secret=b"secret", watermark=_watermark(), cursor=cursor
    )
    assert "custom_fields['ts_ms']" in client.sql
    assert client.params["cursor_scan_timestamp"] == cursor_ts.replace(microsecond=0)
    assert client.params["scan_start"] == cursor_ts.replace(microsecond=0)


@pytest.mark.no_postgres
def test_request_facts_telemetry_is_logged_once_per_query_after_tracked_query_cap(monkeypatch) -> None:
    logged: list[str] = []
    monkeypatch.setattr(usage_log, "log_telemetry_query", lambda **kw: logged.append(kw["sql"]))
    settings = config.ClickHouseConfig(
        host="localhost", port=8123, database="analytics", user="default", password="", secure=False,
        pool_max_size=1, pool_timeout_s=0.05,
    )  # fmt: skip
    client = ch.ClickHouseClient(
        settings, transport=httpx.MockTransport(lambda _req: httpx.Response(200, json={"data": []}))
    )
    t0, t1 = datetime(2026, 9, 11, 20, 0, tzinfo=UTC), datetime(2026, 9, 11, 21, 0, tzinfo=UTC)

    def run_capped_requests() -> None:
        telemetry.start_call_tracking()
        set_page_load_id("page-cap")
        telemetry.get_queries().extend({"sql": "filler"} for _ in range(telemetry.MAX_TRACKED_QUERIES))
        sections = HighScaleSections("svc", "logs")
        for _ in range(2):
            sections.run(
                "facts",
                lambda: query_request_facts(
                    client, service_id="svc", start=t0, end=t1, cursor_secret=b"secret", watermark=_watermark()
                ),
            )
        assert len(telemetry.get_queries()) == telemetry.MAX_TRACKED_QUERIES

    try:
        contextvars.copy_context().run(run_capped_requests)
    finally:
        client.close()
    assert len(logged) == 2 and all("FROM request_facts" in sql for sql in logged)


@pytest.mark.no_postgres
def test_request_facts_uses_prewhere_and_bounded_scan_upper_subquery(tmp_path) -> None:
    t0, t1 = datetime(2026, 9, 11, 20, 0, tzinfo=UTC), datetime(2026, 9, 11, 21, 0, tzinfo=UTC)
    client = _Client([])
    query_request_facts(
        client, service_id="svc", start=t0, end=t1, cursor_secret=b"secret", watermark=_watermark(), limit=2
    )
    assert "AS scan_upper" in client.sql
    assert "PREWHERE service_id={service_id:String}" in client.sql
    assert "ORDER BY toStartOfHour(event_timestamp) ASC, event_timestamp ASC LIMIT {limit:UInt32}" in client.sql
    assert "coalesce(scan_upper" in client.sql

    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session(str(tmp_path))
    try:
        db.query(
            "CREATE TABLE request_facts ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), event_id UUID, "
            "publication_state String, batch_id UUID, source_object_key String, "
            "source_object_version String, line_ordinal UInt64, country String, "
            "client_ip String, url String, custom_fields Map(String, String), cmcd Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp, event_id)"
        )
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation String, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        bid = "00000000-0000-0000-0000-000000000099"
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc', 'request', '1', '{bid}', 'visible', 1)")
        db.query(
            "INSERT INTO request_facts VALUES "
            f"('svc','2026-09-11 20:00:00.000','00000000-0000-0000-0000-000000000001','visible','{bid}','k1','v1',1,'US','198.51.100.1','/a',map('ts_ms','1789156800900'),map()),"
            f"('svc','2026-09-11 20:00:00.200','00000000-0000-0000-0000-000000000002','visible','{bid}','k1','v1',2,'US','198.51.100.2','/b',map(),map()),"
            f"('svc','2026-09-11 20:05:00.000','00000000-0000-0000-0000-000000000003','visible','{bid}','k1','v1',3,'US','198.51.100.3','/c',map(),map())"
        )

        class _ChdbClient:
            def execute(self, sql, params=None):
                rendered = {
                    k: v.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if isinstance(v, datetime) else str(v)
                    for k, v in (params or {}).items()
                }
                out = db.query(f"{sql} SETTINGS session_timezone = 'UTC'", "JSONEachRow", params=rendered)
                return [json.loads(line) for line in str(out).splitlines() if line.strip()]

        page = query_request_facts(
            _ChdbClient(),
            service_id="svc",
            start=t0,
            end=t1,
            cursor_secret=b"secret",
            watermark=_watermark(),
            limit=2,
        )
        assert [r["event_id"] for r in page.rows] == [
            "00000000-0000-0000-0000-000000000002",
            "00000000-0000-0000-0000-000000000001",
        ]
        empty_page = query_request_facts(
            _ChdbClient(),
            service_id="other-svc",
            start=t0,
            end=t1,
            cursor_secret=b"secret",
            watermark=ServingWatermark(
                "other-svc",
                "request",
                1,
                t0,
                t1,
                "c",
                "e",
                "e",
                True,
            ),
            limit=2,
        )
        assert empty_page.rows == ()
    finally:
        db.close()


@pytest.mark.no_postgres
def test_request_timestamp_recovery_handles_historical_values_in_clickhouse(tmp_path) -> None:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session(str(tmp_path))
    try:
        db.query(
            "CREATE TABLE facts (label String, event_timestamp DateTime64(3, 'UTC'), "
            "custom_fields Map(String, String)) ENGINE=Memory"
        )
        db.query(
            "INSERT INTO facts VALUES "
            "('legacy','2026-09-11 20:00:00.000',map('ts_ms','1789156800078')),"
            "('missing','2026-09-11 20:00:00.000',map()),"
            "('malformed','2026-09-11 20:00:00.000',map('ts_ms','bad')),"
            "('conflict','2026-09-11 20:00:00.000',map('ts_ms','1789156801000')),"
            "('precise','2026-09-11 20:00:00.500',map('ts_ms','1789156800078'))"
        )
        rows = [
            json.loads(line)
            for line in str(
                db.query(
                    f"SELECT label, {hs_sessions._REQUEST_TIMESTAMP} AS timestamp FROM facts ORDER BY label",
                    "JSONEachRow",
                )
            ).splitlines()
        ]
        assert {row["label"]: row["timestamp"] for row in rows} == {
            "legacy": "2026-09-11 20:00:00.078",
            "missing": "2026-09-11 20:00:00.000",
            "malformed": "2026-09-11 20:00:00.000",
            "conflict": "2026-09-11 20:00:00.000",
            "precise": "2026-09-11 20:00:00.500",
        }
    finally:
        db.close()


@pytest.mark.no_postgres
@pytest.mark.parametrize("value", ["2026-09-11 20:00:00.078", datetime(2026, 9, 11, 20, 0, 0, 78000)])
def test_request_fact_cursor_interprets_naive_clickhouse_timestamps_as_utc(value: str | datetime) -> None:
    try:
        with pytest.MonkeyPatch.context() as monkeypatch:
            monkeypatch.setenv("TZ", "America/New_York")
            time.tzset()
            assert _fact_timestamp({"timestamp": value}) == datetime(2026, 9, 11, 20, 0, 0, 78000, tzinfo=UTC)
    finally:
        time.tzset()


NOW = datetime(2026, 9, 11, 12, 0, tzinfo=UTC)


@pytest.mark.no_postgres
def test_request_filter_clauses_translation_and_safety() -> None:
    clauses, params = request_filter_clauses(
        {"country": FilterSpec(mode="include", values=["US", "CA"]), "status": {"mode": "exclude", "values": [404, "500"]}}
    )  # fmt: skip
    assert clauses == [
        "(country IN ({flt_0_0:String}, {flt_0_1:String}))",
        "(custom_fields[{flt_k1:String}] NOT IN ({flt_1_0:String}, {flt_1_1:String}))",
    ]
    assert params == {"flt_0_0": "US", "flt_0_1": "CA", "flt_k1": "status", "flt_1_0": "404", "flt_1_1": "500"}
    for key in ("ip", "client_ip", "IP", "xfilter_ip"):
        assert request_filter_clauses({key: {"mode": "include", "values": ["203.0.113.7"]}})[0] == [
            "(client_ip IN ({flt_0_0:String}))"
        ]
    h_clauses, h_params = request_filter_clauses({"status'] OR 1=1 --": {"mode": "include", "values": ["x"]}})
    h_sql = " ".join(h_clauses)
    assert "OR 1=1" not in h_sql and "'" not in h_sql and h_params["flt_k0"] == "statusor11"
    for empty_flt in (None, {}, {"country": {"mode": "include", "values": ["", "  "]}, "pop": {"mode": "include", "values": []}}):  # fmt: skip
        assert request_filter_clauses(empty_flt) == ([], {})
    assert request_filter_clauses({"pop": {"mode": "include", "values": [None, "SJC"]}})[0] == [
        "(custom_fields[{flt_k0:String}] IN ({flt_0_0:String}) OR custom_fields[{flt_k0:String}] = '')"
    ]
    assert request_filter_clauses({"pop": {"mode": "exclude", "values": [None]}})[0] == ["(custom_fields[{flt_k0:String}] != '')"]  # fmt: skip
    f_clauses, f_params = request_filter_clauses({"ttl": {"mode": "include", "values": [3600]}})
    assert "{flt_k0:String}" in f_clauses[0] and "{flt_0_0:String}" in f_clauses[0]
    assert f_params == {"flt_k0": "ttl", "flt_0_0": "3600"}


def test_request_filter_clauses_numeric_suffix_and_multi_bucket_no_aliasing() -> None:
    clauses, params = request_filter_clauses(
        {
            "response_1": [
                {"mode": "include", "values": ["alpha", "beta"]},
                {"mode": "exclude", "values": ["gamma"]},
            ],
            "response": {"mode": "include", "values": ["ok"]},
        }
    )
    assert len(clauses) == 3
    assert params["flt_k0"] == "response_1"
    assert params["flt_k1"] == "response_1"
    assert params["flt_k2"] == "response"
    assert params["flt_0_0"] == "alpha"
    assert params["flt_0_1"] == "beta"
    assert params["flt_1_0"] == "gamma"
    assert params["flt_2_0"] == "ok"
    assert "IN" in clauses[0] and "NOT IN" in clauses[1] and "IN" in clauses[2]


@pytest.mark.parametrize("key", ["_bot_name", "_ngwaf_bot_name", "_tunnel_requests"])
def test_filters_the_fact_table_cannot_express_raise(key: str) -> None:
    with pytest.raises(ValueError, match="do not support filtering"):
        request_filter_clauses({key: {"mode": "include", "values": ["x"]}})


@pytest.mark.parametrize(
    ("key", "backing"),
    [("waf_sig_ind", "waf_sig"), ("edge_score_reason_ind", "edge_score_reason")],
)
def test_virtual_csv_filters_expand_via_array_exists(key: str, backing: str) -> None:
    clauses, params = request_filter_clauses({key: {"mode": "include", "values": ["SQLI", "XSS"]}})
    assert len(clauses) == 1
    assert "arrayExists(x -> trimBoth(x) IN (" in clauses[0]
    assert params["flt_k0"] == backing
    assert params["flt_0_0"] == "SQLI" and params["flt_0_1"] == "XSS"


def test_high_scale_cache_observations_do_not_execute_the_repeat() -> None:
    perf_client = _PerfClient()
    sec_client = ingest_cases._Client()
    sec_svc, sec_req = ingest_cases._service(sec_client), ingest_cases._req()
    cmcd_client = ingest_cases._Client_cmcd()
    dash_svc, dash_client = _recording_service()
    dash_req = AggregatesRequest(fields=["url"], include_time_series=False)
    for calls, run, is_model in (
        (perf_client.calls, lambda: _run_perf(perf_client, sections={"waterfall"}), True),
        (sec_client.calls, lambda: security.security_aggregates(sec_svc, sec_req, ingest_cases.START, ingest_cases.END, sections={"ipv6_adoption"}), True),
        (sec_client.calls, lambda: security.top_bots(sec_svc, sec_req, ingest_cases.START, ingest_cases.END), True),
        (cmcd_client.calls, lambda: ingest_cases._run(cmcd_client, sections={"overview"}), False),
        (dash_client.calls, lambda: dashboard.aggregates(dash_svc, dash_req, "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"), True),
    ):  # fmt: skip
        first = run()
        count = len(calls)
        hit = run()
        assert count > 0 and len(calls) == count
        if is_model:
            assert first.response_cache.state == "miss" and hit.response_cache.state == "hit" and hit.is_cached is True
        else:
            assert first["_response_cache"]["state"] == "miss" and hit["_response_cache"]["state"] == "hit"


@pytest.mark.parametrize("filtered", [False, True])
@pytest.mark.parametrize(
    ("start", "end"),
    [
        ("2026-01-01T00:00:01Z", "2026-01-02T00:00:00Z"),
        ("2026-01-01T00:00:00Z", "2026-01-02T00:00:01Z"),
        ("2026-01-01T00:00:00Z", "2026-01-02T00:00:00.001Z"),
    ],
)
def test_dashboard_cache_does_not_alias_different_event_windows(filtered: bool, start: str, end: str) -> None:
    service, client = _recording_service()
    req = AggregatesRequest(
        fields=["url"], include_time_series=False, include_map_data=False,
        filters={"country": {"mode": "include", "values": ["US"]}} if filtered else {},
    )  # fmt: skip
    dashboard.aggregates(service, req, "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z")
    previous_calls = len(client.calls)
    changed = dashboard.aggregates(service, req, start, end)
    assert changed.response_cache.state == "miss" and len(client.calls) > previous_calls
    changed_calls = len(client.calls)
    repeat = dashboard.aggregates(service, req, start, end)
    assert repeat.response_cache.state == "hit" and len(client.calls) == changed_calls


def test_dashboard_cache_invalidates_when_request_watermark_advances() -> None:
    from dataclasses import replace

    service, client = _recording_service()
    req = AggregatesRequest(fields=["url"], include_time_series=False, include_map_data=False)
    start, end = "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"
    first = dashboard.aggregates(service, req, start, end)
    assert first.response_cache.state == "miss"
    cached = dashboard.aggregates(service, req, start, end)
    assert cached.response_cache.state == "hit"
    calls_before = len(client.calls)

    advanced_service = replace(
        service,
        request_watermark=ServingWatermark(
            service.service_id,
            "request",
            2,
            datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            datetime(2026, 1, 2, 0, 5, tzinfo=UTC),
            "cursor-2",
            "event-3",
            "event-3",
            True,
        ),
    )
    refreshed = dashboard.aggregates(advanced_service, req, start, end)
    assert refreshed.response_cache.state == "miss" and len(client.calls) > calls_before
    assert refreshed.latest_log_at == "2026-01-02T00:05:00+00:00"


@pytest.mark.parametrize("empty_first", [False, True])
def test_dashboard_cache_keeps_empty_and_default_field_selections_distinct(empty_first: bool) -> None:
    service, client = _recording_service()
    selections = [[], None] if empty_first else [None, []]
    for fields in selections:
        req = AggregatesRequest(fields=fields, sections=["topten"])
        response = dashboard.aggregates(service, req, *_WINDOW)
        assert bool(response.data) is (fields is None)
        assert response.response_cache.state == "miss"
        count = len(client.calls)
        repeat = dashboard.aggregates(service, req, *_WINDOW)
        assert repeat.response_cache.state == "hit" and len(client.calls) == count
        assert repeat.data == response.data


@pytest.mark.parametrize(
    ("start", "end"),
    [
        ("2026-01-01T01:00:00Z", "2026-01-01T02:00:00Z"),
        ("2026-01-01T01:00:00.001Z", "2026-01-01T02:00:00.001Z"),
        (None, "2026-01-01T02:00:00Z"),
        ("2026-01-01T01:00:00Z", None),
    ],
)
def test_dashboard_fact_readers_preserve_exact_bounds(start: str | None, end: str | None) -> None:
    service, client = _net_service()
    dashboard.field_values(service, FieldValuesRequest(field="country", search="US"), start, end)
    ((sql, params),) = client.calls
    assert params["service_id"] == service.service_id
    assert "high_scale_batch_publications FINAL" not in sql
    assert "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in sql
    if start is not None:
        assert "event_timestamp >= {start:DateTime64(3)}" in sql
        assert params["start"] == datetime.fromisoformat(start)
    if end is not None:
        assert "event_timestamp < {end_upper:DateTime64(3)}" in sql
        assert params["end_upper"] == datetime.fromisoformat(end)


class _ScopeClient:
    def __init__(self) -> None:
        self.scopes: list[dict] = []

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        self.scopes.append(current_clickhouse_scope())
        return []


@pytest.mark.parametrize("reader", ["origin", "performance", "security"])
def test_selected_reader_sections_attribute_real_dispatch_without_extra_queries(reader: str) -> None:
    client = _ScopeClient()
    service = SimpleNamespace(service_id="service-test", client=client)
    req = SimpleNamespace(filters={}, bucket_seconds=3600, sort_by="p99")
    start, end = "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"
    probes = 0
    if reader == "origin":
        timings, source = origin.aggregates(service, req, start, end, sections={"status_codes"})["section_timings"], "projection"  # fmt: skip
        assert len(client.scopes) == 2 and len(timings) == 2
        by_section = {t["section"]: t for t in timings}
        assert set(by_section) == {"origin.status_codes", "origin.legacy_requests"}
        assert by_section["origin.status_codes"]["activity"] == "compute"
        assert by_section["origin.status_codes"]["source"] == "projection"
        assert by_section["origin.legacy_requests"]["activity"] == "overhead"
        assert by_section["origin.legacy_requests"]["source"] == "fact"
        for scope in client.scopes:
            assert scope["service_id"] == "service-test"
        scope_by_id = {s["section_id"]: s for s in client.scopes}
        for timing in timings:
            assert timing["section_id"] in scope_by_id
            assert timing["source"] == scope_by_id[timing["section_id"]]["source"]
            assert timing["server_cpu_ms"] is None and timing["timing_kind"] == "client_section_wall"
        return
    elif reader == "performance":
        timings, source = hs_performance.performance_aggregates(service, req, start, end, sections={"ttl_dist"}).section_timings, "projection"  # fmt: skip
    else:
        timings, source = security.security_aggregates(service, req, start, end, sections={"req_size_dist"}).section_timings, "fact"  # fmt: skip
    assert len(client.scopes) == 1 + probes and len(timings) == 1 + probes
    for scope, timing in zip(client.scopes, timings, strict=True):
        assert scope["service_id"] == "service-test" and scope["source"] == source
        assert timing["section_id"] == scope["section_id"]
        assert timing["server_cpu_ms"] is None and timing["timing_kind"] == "client_section_wall"
    if probes:
        assert [t["section"] for t in timings] == ["origin.semantic_versions", "origin.status_codes"]
        assert [t["activity"] for t in timings] == ["overhead", "compute"]


@pytest.mark.parametrize("reader,expected_queries", [("transport", 2), ("quality", 5)])
def test_network_queries_have_named_fact_sections(reader: str, expected_queries: int) -> None:
    client = _ScopeClient()
    service = SimpleNamespace(service_id="service-test", client=client)
    start, end = "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"
    result = (
        network.get_transport_metrics(service, start, end, {})
        if reader == "transport"
        else network.network_quality(service, NetworkQualityRequest(), start, end)
    )
    assert len(client.scopes) == expected_queries and len(result.section_timings) == expected_queries
    assert all(scope["service_id"] == "service-test" and scope["source"] == "fact" for scope in client.scopes)
    assert len({scope["section_id"] for scope in client.scopes}) == expected_queries


def test_bot_component_and_network_bundle_section_attribution() -> None:
    client, net_client = _ScopeClient(), _ScopeClient()
    bot_resp = security.top_bots(SimpleNamespace(service_id="service-test", client=client), SimpleNamespace(filters={}), "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z")  # fmt: skip
    assert bot_resp.section_timings[0]["source"] == "projection" and [s["source"] for s in client.scopes] == ["projection", "projection"]  # fmt: skip
    assert len({s["section_id"] for s in client.scopes}) == 1
    net_resp = network.network_bundle(SimpleNamespace(service_id="service-test", client=net_client), NetworkBundleRequest(sections=["pop_health"]), "2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z")  # fmt: skip
    assert net_resp.pop_health == [] and len(net_client.scopes) == 1 and len(net_resp.section_timings) == 1
    assert net_resp.section_timings[0]["section_id"] == net_client.scopes[0]["section_id"] and net_resp.section_timings[0]["section"] == "network.pop_health"  # fmt: skip


_SESS_START = "2026-09-15T00:00:00Z"
_SESS_END = "2026-09-16T00:00:00Z"


def _session_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "ip": "203.0.113.7", "ja4": "t13d1516h2_abc",
        "session_start": datetime(2026, 9, 15, 10, 0, 0, tzinfo=UTC), "session_end": "2026-09-15 10:20:00.000",
        "req_count": 1500, "asn": 7922, "country": "US", "unique_urls": 40, "ua": "curl/8",
        "reqs_4xx": 10, "reqs_5xx": 1, "total_bytes": 123456, "median_rtt_ms": 12.5,
        "edge_count": 1000, "shield_count": 500, "edge_sid": "es-1", "streaming_reqs": 3,
        "flagged": 1, "is_streaming": 1, "sid": 0, "total_sessions": 321,
        "any_rtt": 1, "any_ja4": 1, "any_edge": 1, "any_edge_sid": 1, "any_cmcd": 1,
    }  # fmt: skip
    row.update(overrides)
    return row


class _SessClient:
    def __init__(self, rows: list[dict[str, Any]] | None = None, *, total: int = 0, fail: bool = False) -> None:
        self.calls: list[tuple[str, dict]] = []
        self._rows = [_session_row()] if rows is None else rows
        self._total = total
        self._fail = fail

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        self.calls.append((sql, params or {}))
        if self._fail:
            raise RuntimeError("clickhouse unavailable")
        if "sessions:count" in sql:
            return [{"total_sessions": self._total}]
        if "sessions:page" in sql:
            return self._rows
        raise AssertionError(sql)

    def sql(self, marker: str) -> tuple[str, dict]:
        return next((sql, params) for sql, params in self.calls if marker in sql)


def _run_sess(client: _SessClient, **overrides: Any) -> dict[str, Any]:
    req = SessionsRequest(**overrides)
    return sessions_endpoint(SimpleNamespace(service_id="svc", client=client), req, _SESS_START, _SESS_END)  # type: ignore[arg-type]


@pytest.fixture(autouse=True)
def _sess_asn_names(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(hs_sessions, "_asn_label_map", lambda service_id, asns: {asn: f"AS{asn} Name" for asn in asns})


@pytest.mark.no_postgres
def test_session_filters_fencing_sorting_paging_and_flags() -> None:
    client = _SessClient()
    _run_sess(client, filters={"country": {"mode": "include", "values": ["US"]}, "pop": {"mode": "exclude", "values": ["SJC"]}})  # fmt: skip
    sql, params = client.sql("sessions:page")
    assert "country IN ({flt_0_0:String})" in sql and "custom_fields[{flt_k1:String}] NOT IN ({flt_1_0:String})" in sql
    assert params["flt_0_0"] == "US" and params["flt_k1"] == "pop" and params["flt_1_0"] == "SJC" and params["service_id"] == "svc"  # fmt: skip
    assert "publication_state='visible'" in sql
    assert "high_scale_batch_publications FINAL" not in sql
    assert "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in sql
    assert "domain='request'" in sql and "event_timestamp >= {scan_start:DateTime64(3)}" in sql
    assert (
        "lower(custom_fields['edge']) IN ('1', 'true')" in sql
        and "lower(custom_fields['edge']) IN ('0', 'false')" in sql
    )

    c_sort, c_bad_sort, c_page, c_flags, c_stream = _SessClient(), _SessClient(), _SessClient(), _SessClient(), _SessClient()  # fmt: skip
    _run_sess(c_sort, sort_by="req_count", sort_dir="asc")
    assert "ORDER BY req_count ASC" in c_sort.sql("sessions:page")[0]
    _run_sess(c_bad_sort, sort_by="1; DROP TABLE x")
    bad_sql, _ = c_bad_sort.sql("sessions:page")
    assert "ORDER BY session_start DESC" in bad_sql and "DROP TABLE" not in bad_sql
    _run_sess(c_page, page=3, limit=25)
    page_sql, page_params = c_page.sql("sessions:page")
    assert "LIMIT {limit:UInt32} OFFSET {offset:UInt32}" in page_sql and page_params["limit"] == 25 and page_params["offset"] == 50  # fmt: skip

    result = _run_sess(c_flags)
    _, flag_params = c_flags.sql("sessions:page")
    assert (flag_params["min_reqs_flag"], flag_params["min_4xx_pct_flag"], result["min_reqs_flag"], result["min_4xx_pct_flag"]) == (1000, 20.0, 1000, 20.0)  # fmt: skip
    custom = _run_sess(_SessClient(), min_reqs_flag=50, min_4xx_pct_flag=5.5)
    assert custom["min_reqs_flag"] == 50 and custom["min_4xx_pct_flag"] == 5.5

    _run_sess(c_stream, streaming_only=True)
    stream_sql, stream_params = c_stream.sql("sessions:page")
    assert "cmcd['sid']" in stream_sql and "custom_fields['cmcd_sid']" not in stream_sql and stream_params.get("streaming_only") == 1  # fmt: skip


@pytest.mark.no_postgres
def test_session_ctes_avoid_sibling_select_aliases_for_clickhouse_24_8() -> None:
    import re

    expected_aliases = {
        "_SESSIONS_INDEX_FAST_CTE": ("p_min_ms", "p_max_ms", "raw_buckets"),
        "_SESSIONS_SLIM_INDEX_FAST_CTE": ("p_min_ms", "p_max_ms", "raw_buckets"),
        "_SESSIONS_FAST_CTE": ("p_min_ms", "p_max_ms", "raw_buckets"),
    }
    for cte_name, aliases in expected_aliases.items():
        cte = getattr(hs_sessions, cte_name)
        m = re.search(r"pair_grouped AS \(\s*SELECT(.*?)FROM gap_buckets\s+GROUP BY", cte, re.DOTALL)
        assert m is not None, cte_name
        pair_grouped_select = m.group(1)
        for alias in aliases:
            assert f"AS {alias}" in pair_grouped_select, (cte_name, alias)
            without_decl = pair_grouped_select.replace(f"AS {alias}", "")
            assert not re.search(rf"\b{alias}\b", without_decl), (
                f"{cte_name} references sibling alias {alias} in pair_grouped SELECT"
            )
        raw_m = re.search(r"WITH raw_events AS \(\s*SELECT(.*?)FROM request_facts", cte, re.DOTALL)
        assert raw_m is not None, cte_name
        assert "AS edge," not in raw_m.group(1) and "AS status," not in raw_m.group(1), cte_name
        assert ", []" not in cte and ",\n                []" not in cte, (
            f"{cte_name} contains untyped [] literal inside if()"
        )
        assert "starts[sess_idx + 1] - 1, length(" not in cte
        assert "starts[sess_idx + 1] - starts[sess_idx], length(" not in cte
        assert "pair_sorted AS (" in cte and "pair_sessions AS (" in cte


def test_session_totals_empty_pages_availability_and_cleaning() -> None:
    res_limit = _run_sess(_SessClient(), limit=1)
    assert (res_limit["total"], res_limit["page"], res_limit["limit"]) == (321, 1, 1)

    c_past = _SessClient(rows=[], total=40)
    res_past = _run_sess(c_past, page=9, limit=5)
    assert res_past["sessions"] == [] and res_past["total"] == 40 and "sessions:count" in " ".join(sql for sql, _ in c_past.calls)  # fmt: skip

    c_empty = _SessClient(rows=[])
    assert _run_sess(c_empty)["total"] == 0 and all("sessions:count" not in sql for sql, _ in c_empty.calls)

    present = _run_sess(_SessClient())
    absent = _run_sess(_SessClient(rows=[_session_row(any_rtt=0, any_ja4=0, any_edge=0, any_edge_sid=0, any_cmcd=0, median_rtt_ms=None)]))  # fmt: skip
    flags = ("has_rtt", "has_ja4", "has_edge", "has_edge_sid", "has_cmcd")
    assert tuple(present[k] for k in flags) == (True,) * 5 and tuple(absent[k] for k in flags) == (False,) * 5

    (row,) = present["sessions"]
    assert row["session_start"] == "2026-09-15T10:00:00Z" and row["session_end"] == "2026-09-15T10:20:00.000Z"
    assert row["flagged"] is True and row["is_streaming"] is True and present["asn_names"] == {7922: "AS7922 Name"}
    assert not ({"sid", "total_sessions", "any_rtt", "any_ja4", "any_edge", "any_edge_sid", "any_cmcd", "streaming_reqs"} & set(row))  # fmt: skip

    model = SessionsResponse.model_validate(present)
    assert model.total == 321 and model.sessions[0].asn == 7922 and model.asn_names[7922] == "AS7922 Name"
    with pytest.raises(RuntimeError, match="unavailable"):
        _run_sess(_SessClient(fail=True))


@pytest.mark.no_postgres
def test_session_detail_executes_and_returns_cmcd_fields(tmp_path) -> None:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session(str(tmp_path))
    try:
        db.query(
            "CREATE TABLE request_facts (service_id String, publication_state String, batch_id UUID, "
            "event_timestamp DateTime64(3, 'UTC'), custom_fields Map(String, String), "
            "cmcd Map(String, String), url String, client_ip String, country String) ENGINE=Memory"
        )
        db.query(
            "CREATE TABLE high_scale_batch_publications "
            "(service_id String, domain String, generation String, batch_id UUID, "
            "publication_state String, manifest_version UInt64) "
            "ENGINE=ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        batch = "00000000-0000-0000-0000-000000000001"
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc','request','1','{batch}','visible',1)")
        db.query(
            "INSERT INTO request_facts VALUES "
            f"('svc','visible','{batch}','2026-09-11 20:00:00',map('ja4','ja4-x'),"
            "map('ot','v','br','1200','bs','true','sid','stream-1'),'/video','203.0.113.7','')"
        )

        class Client:
            def execute(self, sql, params):
                for name, value in params.items():
                    if isinstance(value, datetime):
                        sql = sql.replace(
                            f"{{{name}:DateTime64(3)}}",
                            f"toDateTime64('{value.strftime('%Y-%m-%d %H:%M:%S.%f')}', 3, 'UTC')",
                        )
                    else:
                        sql = sql.replace(f"{{{name}:String}}", f"'{value}'")
                return [json.loads(line) for line in str(db.query(sql, "JSONEachRow")).splitlines()]

        service = SimpleNamespace(service_id="svc", client=Client())
        result = sessions_detail(
            service, SessionDetailRequest(), "2026-09-11T20:00:00Z", "2026-09-11T20:00:01Z", "203.0.113.7", "ja4-x"
        )
        (row,) = result["data"]
        assert row["url"] == "/video"
        assert (row["cmcd_ot"], row["cmcd_br"], row["cmcd_bs"], row["cmcd_sid"]) == ("v", 1200, True, "stream-1")
    finally:
        db.close()


@pytest.mark.no_postgres
@pytest.mark.parametrize("use_token", [False, True])
def test_single_request_session_http_detail_keeps_exact_bounds(monkeypatch, use_token: bool) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.core.request_context import build_request_context, seal_session_token
    from backend.routers.session_scoring import scoring_analytics
    from tests.conftest import make_test_request_context

    captured = {}
    monkeypatch.setattr(scoring_analytics, "require_high_scale", lambda ctx: object())

    def detail(service, req, start, end, ip, ja4):
        captured.update(start=start, end=end, ip=ip, ja4=ja4)
        return {"data": [], "columns": []}

    monkeypatch.setattr(hs_sessions, "sessions_detail", detail)
    app = FastAPI()
    app.include_router(scoring_analytics.sessions_router)
    app.dependency_overrides[build_request_context] = lambda: make_test_request_context(service_id="svc")
    instant = "2026-09-11T20:00:00.078Z"
    body = (
        {"session_token": seal_session_token("203.0.113.7", "ja4-x", instant, instant, service_id="svc")}
        if use_token
        else {"ip": "203.0.113.7", "ja4": "ja4-x", "start_time": instant, "end_time": instant}
    )
    with TestClient(app) as client:
        response = client.post("/api/sessions/detail", json=body)
    assert response.status_code == 200
    assert response.json()["data"] == []
    assert datetime.fromisoformat(captured["start"]) == datetime.fromisoformat(instant)
    assert datetime.fromisoformat(captured["end"]) == datetime.fromisoformat(instant)
    assert (captured["ip"], captured["ja4"]) == ("203.0.113.7", "ja4-x")


@pytest.mark.no_postgres
def test_single_request_session_does_not_include_adjacent_requests(monkeypatch) -> None:
    from fastapi import HTTPException

    from backend.routers.session_scoring import scoring_analytics
    from backend.utils.remote_access import TimeBounds, clamp_or_400

    captured = {}
    monkeypatch.setattr(scoring_analytics, "require_high_scale", lambda ctx: object())

    def detail(service, req, start, end, ip, ja4):
        captured.update(start=start, end=end)
        return {"data": [], "columns": []}

    monkeypatch.setattr(hs_sessions, "sessions_detail", detail)
    ctx = SimpleNamespace(analyst_session=None, clamp=lambda start, end: clamp_or_400(TimeBounds(), start, end))
    instant = "2026-09-11T20:00:00.078Z"
    scoring_analytics.sessions_detail(SessionDetailRequest(ip="203.0.113.7", start_time=instant, end_time=instant), ctx)
    assert datetime.fromisoformat(captured["start"]) == datetime.fromisoformat(instant)
    assert datetime.fromisoformat(captured["end"]) == datetime.fromisoformat(instant)

    bounds = TimeBounds(start=datetime(2026, 9, 11, 20, 0, 0, 78500, tzinfo=UTC))
    ctx.clamp = lambda start, end: clamp_or_400(bounds, start, end)
    with pytest.raises(HTTPException) as exc:
        scoring_analytics.sessions_detail(
            SessionDetailRequest(ip="203.0.113.7", start_time=instant, end_time=instant), ctx
        )
    assert exc.value.status_code == 400


@pytest.mark.no_postgres
def test_session_detail_recovers_legacy_request_milliseconds() -> None:
    client = _SessClient()
    client.execute = lambda sql, params=None: client.calls.append((sql, params or {})) or []  # type: ignore[method-assign]
    sessions_detail(
        SimpleNamespace(service_id="svc", client=client),  # type: ignore[arg-type]
        SessionDetailRequest(),
        "2026-09-11T20:00:00.078Z",
        "2026-09-11T20:00:01.211Z",
        "203.0.113.7",
        "ja4-x",
    )
    sql, params = client.calls[0]
    assert "custom_fields['ts_ms']" in sql
    assert "event_timestamp >= {scan_start:DateTime64(3)}" in sql
    assert params["scan_start"] == datetime(2026, 9, 11, 20, 0, tzinfo=UTC)
    assert "ORDER BY timestamp ASC" in sql


@pytest.mark.no_postgres
@pytest.mark.parametrize("token_first", [False, True])
def test_session_detail_empty_ja4_token_scopes_identity_and_cache(tmp_path, monkeypatch, token_first) -> None:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session(str(tmp_path))
    try:
        db.query(
            "CREATE TABLE request_facts (service_id String, publication_state String, batch_id UUID, "
            "event_timestamp DateTime64(3, 'UTC'), custom_fields Map(String, String), "
            "cmcd Map(String, String), url String, client_ip String, country String) ENGINE=Memory"
        )
        db.query(
            "CREATE TABLE high_scale_batch_publications "
            "(service_id String, domain String, generation String, batch_id UUID, "
            "publication_state String, manifest_version UInt64) "
            "ENGINE=ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        batch = "00000000-0000-0000-0000-000000000001"
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc','request','1','{batch}','visible',1)")
        db.query(
            "INSERT INTO request_facts VALUES "
            f"('svc','visible','{batch}','2026-09-11 20:00:00',map(),"
            "map('ot','v','br','1200','bs','true','sid','stream-1'),'/no-ja4','203.0.113.7',''),"
            f"('svc','visible','{batch}','2026-09-11 20:00:00',map('ja4','other'),map(),'/other-ja4','203.0.113.7','')"
        )

        class Client:
            def execute(self, sql, params):
                for name, value in params.items():
                    if isinstance(value, datetime):
                        sql = sql.replace(
                            f"{{{name}:DateTime64(3)}}",
                            f"toDateTime64('{value.strftime('%Y-%m-%d %H:%M:%S.%f')}', 3, 'UTC')",
                        )
                    else:
                        sql = sql.replace(f"{{{name}:String}}", f"'{value}'")
                return [json.loads(line) for line in str(db.query(sql, "JSONEachRow")).splitlines()]

        monkeypatch.setattr(hs_sessions, "is_real_clickhouse_client", lambda _: True)
        service = SimpleNamespace(service_id="svc", client=Client())
        raw = SessionDetailRequest()
        token = SessionDetailRequest(session_token="signed-token")
        requests = [token, raw] if token_first else [raw, token]
        results = [
            sessions_detail(service, req, "2026-09-11T20:00:00Z", "2026-09-11T20:00:01Z", "203.0.113.7", None)["data"]
            for req in requests
        ]
        by_kind = dict(zip(("token", "raw") if token_first else ("raw", "token"), results, strict=True))
        assert {row["url"] for row in by_kind["token"]} == {"/no-ja4"}
        assert {row["url"] for row in by_kind["raw"]} == {"/no-ja4", "/other-ja4"}
        (row,) = by_kind["token"]
        assert (row["cmcd_ot"], row["cmcd_br"], row["cmcd_bs"], row["cmcd_sid"]) == ("v", 1200, True, "stream-1")
    finally:
        db.close()


@pytest.mark.no_postgres
@pytest.mark.parametrize("sort_by", ["session_start", "req_count", "unique_urls"])
def test_session_list_uses_precise_legacy_timestamps(sort_by: str) -> None:
    client = _SessClient(rows=[])
    _run_sess(client, sort_by=sort_by)
    sql, _ = client.sql("sessions:page")
    assert "custom_fields['ts_ms']" in sql
    assert "event_timestamp >= {scan_start:DateTime64(3)}" in sql


@pytest.mark.no_postgres
def test_session_list_does_not_cache_different_subsecond_windows_together() -> None:
    client = _SessClient(rows=[])
    service = SimpleNamespace(service_id="svc", client=client)
    for start in ("2026-09-15T10:00:00.078Z", "2026-09-15T10:00:00.211Z"):
        sessions_endpoint(service, SessionsRequest(), start, _SESS_END)  # type: ignore[arg-type]
    assert len([sql for sql, _ in client.calls if "sessions:page" in sql]) == 2


@pytest.mark.no_postgres
def test_session_enrichment_includes_last_request() -> None:
    client = _Client([])
    row = _session_row(session_end="2026-09-15T10:20:00.211Z")
    hs_sessions._enrich_paginated_sessions(
        SimpleNamespace(service_id="svc", client=client),  # type: ignore[arg-type]
        [row],
        "event_timestamp < {end_time:DateTime64(3)}",
        {"service_id": "svc"},
    )
    assert client.params["end_time"] == datetime(2026, 9, 15, 10, 20, 0, 212000, tzinfo=UTC)


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("req_count", "known_status", "observed_4xx", "expected_4xx", "expected_flagged"),
    [
        (1, 1, 0, 0, False),
        (1, 0, 0, None, None),
        (2, 1, 0, None, None),
        (3, 0, 0, None, True),
        (2, 1, 1, None, True),
    ],
)
def test_session_enrichment_preserves_unknown_status(
    req_count: int, known_status: int, observed_4xx: int, expected_4xx: int | None, expected_flagged: bool | None
) -> None:
    class Client:
        def execute(self, sql: str, params: dict) -> list[dict]:
            self.sql = sql
            return [
                {
                    "row_idx": 0,
                    "en_reqs_4xx": observed_4xx,
                    "en_reqs_5xx": 0,
                    "en_status_known": known_status,
                }
            ]

    client = Client()
    row = _session_row(req_count=req_count)
    hs_sessions._enrich_paginated_sessions(
        SimpleNamespace(service_id="svc", client=client),  # type: ignore[arg-type]
        [row],
        "1",
        {"min_reqs_flag": 3, "min_4xx_pct_flag": 25},
    )
    assert row["reqs_4xx"] == expected_4xx
    assert row["reqs_5xx"] == expected_4xx
    assert row["flagged"] is expected_flagged
    assert "toInt32OrZero(custom_fields['status']) AS en_status" in client.sql
    assert client.sql.count("toInt32OrZero(custom_fields['status'])") == 1
    assert "countIf(en_status > 0) AS en_status_known" in client.sql
    assert "lower(custom_fields['edge']) AS en_edge" in client.sql
    assert client.sql.count("lower(custom_fields['edge'])") == 1


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("sort_by", "flagged_only", "status_expression"),
    [
        (
            "req_count",
            True,
            "toUInt64(ifNull(toInt32OrNull(custom_fields['status']) > 0, 0) = 0) AS status_missing_flag",
        ),
        (
            "unique_urls",
            False,
            "if(toInt32OrNull(custom_fields['status']) > 0, toInt32OrNull(custom_fields['status']), NULL) AS status",
        ),
    ],
)
def test_session_queries_bind_thresholds_and_preserve_missing_status(
    sort_by: str, flagged_only: bool, status_expression: str
) -> None:
    client = _SessClient()
    _run_sess(client, sort_by=sort_by, flagged_only=flagged_only, min_reqs_flag=3, min_4xx_pct_flag=25)
    sql, params = client.sql("sessions:page")
    assert status_expression in sql
    assert "if(status_missing = 0, observed_4xx, NULL) AS reqs_4xx" in sql
    assert "if(status_missing = 0, observed_5xx, NULL) AS reqs_5xx" in sql
    assert "status_missing > 0, CAST(NULL, 'Nullable(UInt8)')" in sql
    assert params["min_reqs_flag"] == 3
    assert params["min_4xx_pct_flag"] == 25
    assert params["flagged_only"] == int(flagged_only)


@pytest.mark.no_postgres
def test_detail_and_two_phase_session_enrichment() -> None:
    client = _SessClient()
    client.execute = lambda sql, params=None: client.calls.append((sql, params or {})) or []  # type: ignore[method-assign]
    sessions_detail(SimpleNamespace(service_id="svc", client=client), SessionDetailRequest(), _SESS_START, _SESS_END, "203.0.113.7", "ja4-x")  # type: ignore[arg-type]  # fmt: skip
    sql, params = client.calls[0]
    assert "publication_state='visible'" in sql
    assert "high_scale_batch_publications FINAL" not in sql
    assert "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in sql
    assert "client_ip = {ip:String}" in sql and "custom_fields['ja4'] = {ja4:String}" in sql
    assert "FROM request_facts\n    WHERE " in sql
    assert all(
        f"AS cmcd_{field}" in sql
        for field in ("ot", "br", "bl", "sf", "st", "d", "mtp", "tb", "bs", "su", "cid", "sid", "v")
    )
    assert params["ip"] == "203.0.113.7" and params["ja4"] == "ja4-x"

    fast_row = {k: v for k, v in _session_row().items() if k not in {"asn", "country", "unique_urls", "ua", "median_rtt_ms", "edge_sid"}}  # fmt: skip
    calls: list[tuple[str, dict]] = []

    class _TwoPhaseClient:
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            calls.append((sql, params or {}))
            if "sessions:page" in sql:
                return [fast_row]
            if "sessions:enrich" in sql:
                return [{"row_idx": 0, "asn": 15169, "country": "DE", "unique_urls": 77, "ua": "Mozilla/5.0", "median_rtt_ms": 8.25, "edge_sid": "es-fast"}]  # fmt: skip
            raise AssertionError(sql)

    res = sessions_endpoint(SimpleNamespace(service_id="svc", client=_TwoPhaseClient()), SessionsRequest(sort_by="req_count", sort_dir="desc", filters={"country": {"mode": "include", "values": ["DE"]}}), _SESS_START, _SESS_END)  # type: ignore[arg-type]  # fmt: skip
    assert len(calls) == 2
    page_sql, _ = calls[0]
    enrich_sql, enrich_params = calls[1]
    assert "uniqState" not in page_sql and "medianState" not in page_sql
    assert "sessions:enrich" in enrich_sql and "JSONExtract({en_uips:String}, 'Array(String)')" in enrich_sql
    assert json.loads(enrich_params["en_ips"]) == ["203.0.113.7"]
    assert "min(country) AS en_country" in enrich_sql and "min(country) AS country" not in enrich_sql
    s0 = res["sessions"][0]
    assert (s0["asn"], s0["country"], s0["unique_urls"], s0["ua"], s0["median_rtt_ms"], s0["edge_sid"]) == (15169, "DE", 77, "Mozilla/5.0", 8.25, "es-fast")  # fmt: skip

    rtt_client = _SessClient()
    _run_sess(rtt_client, sort_by="median_rtt_ms", sort_dir="desc")
    rtt_sql, _ = rtt_client.sql("sessions:page")
    assert "toUInt8(median_rtt_ms IS NOT NULL) AS has_rtt_row" in rtt_sql
    assert "toUInt8(edge_sid != '') AS has_edge_sid_row" in rtt_sql
    assert "toUInt8(max(edge_sid) != '')" not in rtt_sql


class PredicateClient:
    def __init__(self, timestamps: list[datetime]) -> None:
        self.calls: list[str] = []
        self._lock = Lock()
        self.db = sqlite3.connect(":memory:", check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("toStartOfMinute", 1, lambda value: value[:16] + ":00.000000")
        self.db.create_function("toStartOfHour", 1, lambda value: value[:13] + ":00:00.000000")
        self.db.create_function("toFloat64", 1, float)
        self.db.create_function("if", 3, lambda cond, truthy, falsy: truthy if cond else falsy)
        self.db.create_aggregate(
            "argMax",
            2,
            type(
                "_ArgMax",
                (),
                {
                    "__init__": lambda s: setattr(s, "_best", None),
                    "step": lambda s, v, k: setattr(s, "_best", (k, v)) if s._best is None or k >= s._best[0] else None,
                    "finalize": lambda s: s._best[1] if s._best is not None else None,
                },
            ),
        )
        self.db.executescript(
            "CREATE TABLE request_facts "
            "(event_timestamp TEXT, url TEXT, country TEXT, service_id TEXT, batch_id TEXT, publication_state TEXT);"
            "CREATE TABLE high_scale_batch_publications "
            "(service_id TEXT, batch_id TEXT, domain TEXT, generation TEXT, "
            "publication_state TEXT, manifest_version INTEGER);"
            "INSERT INTO high_scale_batch_publications VALUES "
            "('svc', 'facts', 'request', '1', 'visible', 1), "
            "('svc', 'projection', 'request_aggregate', '1', 'visible', 1);"
        )
        self.db.executemany(
            "INSERT INTO request_facts VALUES (?, '/a', 'US', 'svc', 'facts', 'visible')",
            [(self.stamp(value),) for value in timestamps],
        )
        self.db.execute(
            "CREATE TABLE request_aggregates AS "
            "SELECT toStartOfMinute(event_timestamp) AS bucket_start, 'url' AS dimension, url AS value, "
            "count(*) AS request_count, CAST(count(*) AS REAL) AS w_request_count, "
            "service_id, 'projection' AS batch_id, publication_state FROM request_facts "
            "GROUP BY bucket_start, url, service_id, publication_state UNION ALL "
            "SELECT toStartOfMinute(event_timestamp), 'cache', 'HIT', count(*), CAST(count(*) AS REAL), "
            "service_id, 'projection', publication_state FROM request_facts "
            "GROUP BY toStartOfMinute(event_timestamp), service_id, publication_state UNION ALL "
            "SELECT toStartOfMinute(event_timestamp), 'country', country, count(*), CAST(count(*) AS REAL), "
            "service_id, 'projection', publication_state FROM request_facts "
            "GROUP BY toStartOfMinute(event_timestamp), country, service_id, publication_state"
        )

    @staticmethod
    def stamp(value: datetime) -> str:
        return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")

    @staticmethod
    def _translate_grouped_top_sql(sql: str) -> str:
        match = re.fullmatch(
            r"SELECT dimension, tupleElement\(_top_item, 2\) AS value, "
            r"if\(tupleElement\(_top_item, 1\) = 0, 0\.0, -toFloat64\(tupleElement\(_top_item, 1\)\)\) "
            r"AS aggregate_count, dim_total FROM "
            r"\(SELECT dimension, sum\(item_count\) AS dim_total, (.+?) AS _top_items FROM \((.+)\) "
            r"GROUP BY dimension\) ARRAY JOIN _top_items AS _top_item "
            r"ORDER BY dimension ASC, aggregate_count DESC, value ASC",
            sql,
        )
        if match is None:
            return sql
        top_expr, inner_sql = match.groups()
        uniform = re.fullmatch(r"groupArraySorted\((\d+)\)\(\(-item_count, value\)\)", top_expr)
        if uniform is not None:
            limit_expr = uniform.group(1)
        else:
            parts = re.findall(
                r"groupArraySortedIf\((\d+)\)\(\(-item_count, value\), (dimension=:\w+|dimension IN \([^)]+\))\)",
                top_expr,
            )
            rebuilt = (
                "arrayConcat("
                + ", ".join(f"groupArraySortedIf({lim})((-item_count, value), {cond})" for lim, cond in parts)
                + ")"
            )
            if not parts or rebuilt != top_expr:
                raise AssertionError(f"Unsupported grouped top expression in PredicateClient: {top_expr}")
            when_sql = " ".join(f"WHEN {cond} THEN {lim}" for lim, cond in parts)
            limit_expr = f"CASE {when_sql} ELSE 0 END"
        return (
            "SELECT dimension, value, if(item_count = 0, 0.0, item_count) AS aggregate_count, dim_total FROM ("
            "SELECT dimension, value, item_count, "
            "sum(item_count) OVER (PARTITION BY dimension) AS dim_total, "
            "row_number() OVER (PARTITION BY dimension ORDER BY item_count DESC, value ASC) AS _rn "
            f"FROM ({inner_sql})"
            f") WHERE _rn <= {limit_expr} "
            "ORDER BY dimension ASC, aggregate_count DESC, value ASC"
        )

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        with self._lock:
            self.calls.append(sql)
            if " AS min_sample_prob FROM request_facts " in sql:
                return [{"min_sample_prob": None}]
            sql = re.sub(r"\{(\w+):[^}]+\}", r":\1", sql).replace(" FINAL", "")
            sql = sql.replace(clickhouse_sample_weight_sql(), "1.0")
            sql = sql.replace(dashboard._SAMPLE_PROB, "1.0")
            sql = sql.replace(
                "toStartOfInterval(bucket_start, INTERVAL :bucket_seconds SECOND)", "toStartOfMinute(bucket_start)"
            ).replace("LIMIT 10 BY dimension", "")
            sql = self._translate_grouped_top_sql(sql)
            if sql.startswith("(SELECT "):
                # SQLite needs a derived table for each independently ordered, limited branch.
                sql = "SELECT * FROM " + sql.replace(") UNION ALL (SELECT ", ") UNION ALL SELECT * FROM (SELECT ")
            bindings = {k: self.stamp(v) if isinstance(v, datetime) else v for k, v in (params or {}).items()}
            return [dict(row) for row in self.db.execute(sql, bindings).fetchall()]


_WINDOWS = [
    ("2026-10-23T00:20:17Z", "2026-10-24T00:20:17Z"),
    ("2026-10-23T00:20:17.125Z", "2026-10-24T00:20:17.125Z"),
    ("2026-10-23T00:20:17.125Z", "2026-10-24T00:20:00Z"),
    ("2026-10-23T00:20:00Z", "2026-10-24T00:20:17.125Z"),
    ("2026-10-23T00:20:00Z", "2026-10-24T00:20:00Z"),
    ("2026-10-23T00:20:00Z", "2026-10-23T00:20:00Z"),
    ("2026-10-23T00:20:17.125Z", "2026-10-23T00:20:17.125Z"),
]


@pytest.fixture
def event_window(request):
    start, end = (datetime.fromisoformat(value).astimezone(UTC) for value in request.param)
    tick = timedelta(milliseconds=1)
    client = PredicateClient(
        [start - tick, start, start + tick, end - tick, end, end + tick, end + timedelta(seconds=30)]
    )
    service = HighScaleService(
        service_id="svc",
        client=client,
        cursor_secret=b"secret",
        request_watermark=ServingWatermark("svc", "request", 1, start, end, None, None, None, True),
    )
    try:
        yield service, start, end
    finally:
        client.db.close()


@pytest.mark.no_postgres
@pytest.mark.parametrize("event_window", [_WINDOWS[4]], indirect=True)
@pytest.mark.parametrize("interval", ["1 minute", "1 hour"])
def test_dashboard_counts_requests_without_url_capture(event_window, interval: str) -> None:
    service, start, end = event_window
    client = service.client
    client.enable_hourly_rollups = interval == "1 hour"
    client.db.executescript(
        "CREATE TEMP VIEW request_aggregates AS SELECT * FROM main.request_aggregates WHERE dimension != 'url';"
        "CREATE VIEW request_aggregates_1h_v2 AS SELECT '2026-10-23 12:00:00.000000' AS bucket_start, "
        "'cache' AS dimension, 'MISS' AS value, 5 AS request_count, 5.0 AS w_request_count, "
        "'svc' AS service_id, 1 AS generation;"
        "CREATE VIEW request_aggregates_1h_v2_marker AS SELECT 'svc' AS service_id, "
        "'2026-10-23 12:00:00.000000' AS bucket_start, 1 AS generation, 100 AS built_at;"
        "CREATE VIEW request_aggregates_1h_v2_dirty AS SELECT '' AS service_id, "
        "'' AS bucket_start, 0 AS dirty_at WHERE 0;"
    )
    result = aggregates(
        service,
        AggregatesRequest(fields=["url"], chart_interval=interval, include_map_data=False),
        start.isoformat(),
        end.isoformat(),
    )
    expected = 8 if client.enable_hourly_rollups else 3
    assert result.total_rows == result.total_rows_total == expected
    assert sum(point.value for point in result.time_series) == expected
    assert not result.data["url"].top and result.data["url"].total == 0
    assert all("request_facts" not in sql for sql in client.calls)


@pytest.mark.parametrize("event_window", _WINDOWS, indirect=True)
@pytest.mark.parametrize("entrypoint", [aggregates, bundle])
def test_dashboard_matches_exact_half_open_facts(event_window, entrypoint) -> None:
    service, start, end = event_window
    client = service.client
    expected = client.db.execute(
        "SELECT count(*) FROM request_facts WHERE service_id = 'svc' AND publication_state = 'visible' "
        "AND batch_id = 'facts' AND event_timestamp >= ? AND event_timestamp < ?",
        (client.stamp(start), client.stamp(end)),
    ).fetchone()[0]

    response = entrypoint(
        service,
        AggregatesRequest(
            fields=["url", "country"], sections=["core", "topten"], chart_metric="requests", chart_interval="1 minute"
        ),
        start.isoformat(),
        end.isoformat(),
    )
    if entrypoint is bundle:
        response = response["aggregates"]

    assert response.total_rows == response.total_rows_total == expected
    for field in ("url", "country"):
        assert response.data[field].total == expected and sum(row.count for row in response.data[field].top) == expected
    assert sum(row.count for row in response.map_data) == expected
    assert sum(row.value for row in response.time_series) == expected

    if any(value.second or value.microsecond for value in (start, end)):
        assert client.calls and all("FROM request_facts" in sql for sql in client.calls)
    else:
        assert any("FROM request_aggregates" in sql for sql in client.calls)


@pytest.mark.parametrize("event_window", [_WINDOWS[4]], indirect=True)
@pytest.mark.parametrize("batched", [False, True])
def test_request_projection_excludes_the_end_bucket(event_window, batched) -> None:
    service, start, end = event_window
    watermark = service.watermark_for("request")
    responses = (
        query_clickhouse_aggregates_batch(
            service.client,
            service_id="svc",
            domain="request",
            dimensions=["url", "country"],
            start=start,
            end=end,
            watermark=watermark,
        )  # fmt: skip
        if batched
        else {
            "url": query_clickhouse_aggregate(
                service.client, AggregateRequest("svc", "request", start, end, "url"), watermark=watermark
            )
        }  # fmt: skip
    )
    for response in responses.values():
        assert response.request_count == 3 and sum(count for _, count in response.top_values) == 3


_PERF_START = "2026-09-16T14:00:00Z"
_PERF_END = "2026-09-16T15:00:00Z"
_PERCENTILE_ROW = {"value": "/slow", "req_count": 9, "avg_ms": 12.5, "p50_ms": 10.0, "p95_ms": 20.0, "p99_ms": 30.0}


class _PerfClient:
    def __init__(self, answers: dict[str, list[dict]] | None = None) -> None:
        self.answers = answers or {}
        self.calls: list[tuple[str, dict]] = []

    def execute(self, sql, params=None):
        self.calls.append((sql, params or {}))
        return self.answers.get(sql.split("/* perf:", 1)[1].split(" */", 1)[0], [])

    def sql_for(self, marker: str) -> tuple[str, dict]:
        return next(call for call in self.calls if f"/* perf:{marker} */" in call[0])

    @property
    def markers(self) -> set[str]:
        return {sql.split("/* perf:", 1)[1].split(" */", 1)[0] for sql, _ in self.calls}


def _perf_service(client: _PerfClient) -> SimpleNamespace:
    return SimpleNamespace(service_id="svc", client=client)


def _perf_req(**kwargs) -> SimpleNamespace:
    return SimpleNamespace(**{"filters": {}, "sort_by": "p99", **kwargs})


def _run_perf(client: _PerfClient, req=None, sections=None, start=_PERF_START, end=_PERF_END):
    return hs_performance.performance_aggregates(_perf_service(client), req or _perf_req(), start, end, sections=sections)  # fmt: skip


@pytest.mark.no_postgres
def test_waterfall_scatter_and_top_asn_labels(monkeypatch) -> None:
    wf_row = {"total_requests": 4, "first_byte_requests": 3, "last_byte_requests": 2, "edge_processing": 12.5, "origin_wait": 40.0, "origin_download": 5.0, "client_download": 9.25}  # fmt: skip
    client = _PerfClient({"waterfall": [wf_row]})
    res = _run_perf(client, sections={"waterfall", "scatter"})
    assert res.waterfall.avg is not None and res.waterfall.avg.model_dump() == {"edge_processing": 12.5, "origin_wait": 40.0, "origin_download": 5.0, "client_download": 9.25}  # fmt: skip
    assert res.scatter == [] and "scatter" not in client.markers
    sql, params = client.sql_for("waterfall")
    assert (res.waterfall.total_requests, res.waterfall.first_byte_requests, res.waterfall.last_byte_requests) == (
        4,
        3,
        2,
    )
    assert "FROM performance_minute_summary" in sql and "request_facts" not in sql
    assert "sum(edge_processing_sum_ms) AS edge_processing_sum_ms" in sql and "GROUP BY bucket ORDER BY bucket ASC" in sql and "publication_state='visible'" in sql and params["service_id"] == "svc"  # fmt: skip

    bucket_rows = [
        {
            "bucket": "2026-09-16T14:00:00Z",
            "total_requests": 4,
            "first_byte_requests": 3,
            "last_byte_requests": 2,
            "edge_processing_sum_ms": 37.5,
            "origin_wait_sum_ms": 120.0,
            "origin_download_sum_ms": 10.0,
            "client_download_sum_ms": 18.5,
        }
    ]
    res_bucket = _run_perf(_PerfClient({"waterfall": bucket_rows}), sections={"waterfall"})
    assert res_bucket.waterfall.avg is not None and res_bucket.waterfall.avg.model_dump() == {
        "edge_processing": 12.5,
        "origin_wait": 40.0,
        "origin_download": 5.0,
        "client_download": 9.25,
    }
    assert len(res_bucket.waterfall.timeseries) == 1
    assert res_bucket.waterfall.timeseries[0].bucket == "2026-09-16T14:00:00Z"

    zero_row = {"total_requests": 0, "first_byte_requests": 0, "last_byte_requests": 0, "edge_processing": None, "origin_wait": None, "origin_download": None, "client_download": None}  # fmt: skip
    res_zero = _run_perf(_PerfClient({"waterfall": [zero_row]}), sections={"waterfall"})
    assert res_zero.waterfall.avg is None
    res_empty = _run_perf(_PerfClient({"waterfall": []}), sections={"waterfall"})
    assert res_empty.waterfall.avg is None

    sc_only_client = _PerfClient()
    sc_only_res = _run_perf(sc_only_client, sections={"scatter"})
    assert sc_only_res.scatter == [] and sc_only_client.calls == []

    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda service_id, asns: {7922: "Comcast Cable"} if asns else {})  # fmt: skip
    row = {**_PERCENTILE_ROW, "value": "7922", "req_count": 40}
    res_asn = _run_perf(_PerfClient({"top_asns": [row, {**row, "value": "64512"}]}), sections={"top_asns", "top_urls"})
    assert [a.asn for a in res_asn.top_asns] == [7922, 64512]
    assert res_asn.top_asns[0].label == "Comcast Cable (7922)" and res_asn.top_asns[1].label == "AS64512"


@pytest.mark.parametrize("filtered", [False, True])
def test_asn_enrichment_is_disjoint_overhead_and_cache_reuse_is_historical(monkeypatch: pytest.MonkeyPatch, filtered: bool) -> None:  # fmt: skip
    clock, scopes = [0.0], {}
    monkeypatch.setattr("backend.core.request_telemetry.time.perf_counter", lambda: clock[0])

    class Client(_PerfClient):
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            scopes["query"] = current_clickhouse_scope()
            clock[0] += 0.01
            return super().execute(sql, params)

    def labels(service_id: str, asns: list[int]) -> dict[int, str]:
        assert service_id == "svc" and asns == [7922]
        scopes["labels"] = current_clickhouse_scope()
        clock[0] += 0.04
        return {7922: "Comcast Cable"}

    monkeypatch.setattr("backend.core.fos_client.get_asn_names", labels)
    client = Client({"top_asns": [{**_PERCENTILE_ROW, "value": "7922", "req_count": 40}]})
    req = _perf_req(filters={"country": FilterSpec(mode="include", values=["US"])} if filtered else {})
    token = current_attribution.set(Attribution(kind="admin", request_id="request-perf"))
    previous_page = get_page_load_id()
    set_page_load_id("page-perf")
    try:
        response = _run_perf(client, req, sections={"top_asns"})
        hit = _run_perf(client, req, sections={"top_asns"})
    finally:
        set_page_load_id(previous_page)
        current_attribution.reset(token)

    timings = {row["section"]: row for row in response.section_timings}
    query, enrichment = timings["performance.top_asns"], timings["performance.asn_labels"]
    assert query["source"] == ("fact" if filtered else "projection") and query["activity"] == "compute" and query["time_ms"] == pytest.approx(10)  # fmt: skip
    assert enrichment["source"] == "unknown" and enrichment["activity"] == "overhead" and enrichment["time_ms"] == pytest.approx(40)  # fmt: skip
    assert enrichment["executor_dispatch"] == "inline" and enrichment["executor_wait_ms"] is None
    assert scopes["query"]["section_id"] == query["section_id"] and scopes["labels"]["section_id"] == enrichment["section_id"] and query["section_id"] != enrichment["section_id"]  # fmt: skip
    for row in timings.values():
        assert (row["service_id"], row["request_id"], row["page_load_id"], row["server_cpu_ms"]) == ("svc", "request-perf", "page-perf", None)  # fmt: skip
    assert response.top_asns[0].label == "Comcast Cable (7922)" and hit.response_cache.state == "hit" and hit.section_timings == response.section_timings  # fmt: skip
    assert len(client.calls) == 1 and clock[0] == pytest.approx(0.05) and current_clickhouse_scope()["section_id"] is None  # fmt: skip


@pytest.mark.parametrize(("sort_by", "column"), [("avg", "avg_ms"), ("p50", "p50_ms"), ("p95", "p95_ms"), ("p99", "p99_ms")])  # fmt: skip
def test_sort_by_orders_the_top_tables(sort_by, column):
    client = _PerfClient()
    _run_perf(client, _perf_req(sort_by=sort_by), sections={"top_urls", "top_asns"})
    for marker in ("top_urls", "top_asns"):
        assert f"ORDER BY {column} DESC NULLS LAST" in client.sql_for(marker)[0]


@pytest.mark.no_postgres
def test_perf_latencies_thresholds_sections_ttl_and_unfiltered_projections() -> None:
    client = _PerfClient({"top_urls": [_PERCENTILE_ROW]})
    res = _run_perf(client, sections={"top_urls", "top_asns"})
    url = res.top_urls[0]
    assert (url.avg, url.p50, url.p95, url.p99) == (12.5, 10.0, 20.0, 30.0) and client.sql_for("top_urls")[0].count("/ 1000.0") == 4  # fmt: skip
    assert "HAVING req_count > 5" in client.sql_for("top_urls")[0] and "HAVING req_count > 10" in client.sql_for("top_asns")[0]  # fmt: skip

    c_ttl = _PerfClient(
        {"ttl_dist": [{"ttl_legacy_rows": 0, "ttl_lt_60s": 3, "ttl_1m_1h": 7, "ttl_1h_1d": 0, "ttl_gt_1d": 0}]}
    )
    res_ttl = _run_perf(c_ttl, sections={"ttl_dist"})
    assert c_ttl.markers == {"ttl_dist"} and res_ttl.top_urls == [] and res_ttl.top_asns == [] and res_ttl.scatter == [] and res_ttl.waterfall.avg is None  # fmt: skip
    assert [(b.bucket, b.count) for b in res_ttl.ttl_dist] == [("< 60s", 3), ("1m - 1h", 7)]
    ttl_sql, ttl_params = c_ttl.sql_for("ttl_dist")
    assert "FROM performance_minute_summary" in ttl_sql and "request_facts" not in ttl_sql
    assert "LIMIT" not in ttl_sql and "ttl_semantic_version < {ttl_semantic_version:UInt8}" in ttl_sql
    assert ttl_params["ttl_semantic_version"] == 1

    c_all = _PerfClient(
        {
            "top_urls": [_PERCENTILE_ROW],
        }
    )
    res_all = _run_perf(c_all, sections=None)
    assert isinstance(res_all, PerformanceAggregatesResponse) and res_all.approx is True
    assert res_all.scatter == []
    assert c_all.markers == {"top_urls", "top_asns", "ttl_dist", "waterfall"}
    assert not any("performance_scatter" in sql for sql, _ in c_all.calls)
    assert not any("request_aggregates" in sql for sql, _ in c_all.calls)
    for sql, params in c_all.calls:
        assert "high_scale_batch_publications" in sql and params["start"].isoformat().startswith("2026-09-16T14:00:00")


def test_perf_filters_against_request_facts_and_validation() -> None:
    wf = {"total_requests": 1, "first_byte_requests": 1, "last_byte_requests": 1, "edge_processing": 1.0, "origin_wait": 2.0, "origin_download": 3.0, "client_download": 4.0}  # fmt: skip
    client = _PerfClient({"top_urls": [_PERCENTILE_ROW], "waterfall": [wf]})
    res = _run_perf(client, _perf_req(filters={"country": FilterSpec(mode="include", values=["US"])}))
    assert res.top_urls[0].p99 == 30.0 and res.waterfall.avg is not None and res.waterfall.avg.client_download == 4.0
    assert res.scatter == [] and res.approx is False and client.markers == {"top_urls", "top_asns", "ttl_dist", "waterfall"}  # fmt: skip
    for sql, params in client.calls:
        assert "FROM request_facts" in sql and "performance_minute" not in sql and "performance_scatter" not in sql
        assert "country IN ({filter_0_0:String})" in sql and params["filter_0_0"] == "US"
        assert "publication_state='visible'" in sql and "event_timestamp >=" in sql

    c_sort = _PerfClient()
    _run_perf(c_sort, _perf_req(filters={"asn": FilterSpec(mode="exclude", values=["64512"])}, sort_by="avg"), sections={"top_urls", "top_asns"})  # fmt: skip
    assert "ORDER BY avg_ms DESC NULLS LAST" in c_sort.sql_for("top_urls")[0] and "NOT IN" in c_sort.sql_for("top_asns")[0]  # fmt: skip

    with pytest.raises(ValueError, match="unsupported"):
        _run_perf(_PerfClient(), _perf_req(filters={"_tunnel_requests": FilterSpec(mode="include", values=["x"])}))
    with pytest.raises(ValueError, match="unsupported"):
        _run_perf(_PerfClient(), _perf_req(filters={"1bad": FilterSpec(mode="include", values=["x"])}))
    custom_client = _PerfClient()
    _run_perf(custom_client, _perf_req(filters={"not_a_field": FilterSpec(mode="include", values=["x"])}))
    assert any("custom_fields" in sql and "not_a_field" in str(params) for sql, params in custom_client.calls)

    c_empty = _PerfClient()
    _run_perf(c_empty, _perf_req(filters={"country": FilterSpec(mode="include", values=[])}), sections={"waterfall"})
    assert "FROM performance_minute_summary" in c_empty.sql_for("waterfall")[0]


def _perf_event(**overrides):
    event = {
        "event_id": "evt-1", "timestamp": "2026-09-16T14:00:01Z", "url": "/a", "asn": "7922",
        "cache": "MISS", "elapsed": 250_000, "ttfb": 0.1, "ottfb": 40_000, "ottlb": 90_000,
    }  # fmt: skip
    event.update(overrides)
    return event


@pytest.mark.no_postgres
def test_waterfall_projection_distinguishes_zero_from_missing_origin_timing() -> None:
    zero = build_performance_projection_rows(
        (_perf_event(elapsed=100_000, ttfb=0.075, ottfb=0, ottlb=60_000),)
    ).summary_rows[0]
    missing = build_performance_projection_rows(
        (_perf_event(elapsed=100_000, ttfb=0.075, ottfb=None, ottlb=60_000),)
    ).summary_rows[0]

    assert zero["origin_wait_sum_ms"] == 0
    assert zero["origin_download_sum_ms"] == 60
    assert (zero["first_byte_count"], zero["last_byte_count"], zero["semantic_version"]) == (
        1,
        1,
        WATERFALL_UNWEIGHTED_SEMANTIC_VERSION,
    )
    assert (missing["first_byte_count"], missing["last_byte_count"]) == (0, 0)
    hit = build_performance_projection_rows(
        (_perf_event(elapsed=100_000, ttfb=0.075, cache="HIT", ottfb=None, ottlb=None),)
    ).summary_rows[0]
    assert (hit["first_byte_count"], hit["last_byte_count"], hit["origin_wait_sum_ms"]) == (1, 1, 0)
    first_only = build_performance_projection_rows(
        (_perf_event(elapsed=100_000, ttfb=0.075, ottfb=0, ottlb=None),)
    ).summary_rows[0]
    assert (first_only["first_byte_count"], first_only["last_byte_count"]) == (1, 0)


@pytest.mark.no_postgres
@pytest.mark.parametrize("filtered", [False, True])
def test_waterfall_response_preserves_unavailable_components(filtered: bool) -> None:
    row = {
        "total_requests": 2,
        "first_byte_requests": 1,
        "last_byte_requests": 1,
        "edge_processing": None,
        "origin_wait": None,
        "origin_download": None,
        "client_download": 75.0,
    }
    filters = {"country": FilterSpec(mode="include", values=["US"])} if filtered else {}
    response = _run_perf(_PerfClient({"waterfall": [row]}), _perf_req(filters=filters), sections={"waterfall"})

    assert response.waterfall.total_requests == 2
    assert response.waterfall.avg is not None
    assert response.waterfall.avg.model_dump() == {
        "edge_processing": None,
        "origin_wait": None,
        "origin_download": None,
        "client_download": 75.0,
    }


@pytest.mark.no_postgres
def test_waterfall_queries_count_known_rows_and_flag_legacy_summary_rows() -> None:
    client = _PerfClient()
    _run_perf(client, _perf_req(), sections={"waterfall"})
    sql, params = client.sql_for("waterfall")
    assert "sum(component_count) AS total_requests" in sql
    assert "sum(first_byte_count) AS first_byte_requests" in sql
    assert "sum(last_byte_count) AS last_byte_requests" in sql
    assert "countIf(semantic_version < {waterfall_semantic_version:UInt8}) AS legacy_rows" in sql
    assert params["waterfall_semantic_version"] == 3 and WATERFALL_SEMANTIC_VERSION == 4
    assert client.markers == {"waterfall"}
    filtered = _PerfClient()
    _run_perf(
        filtered, _perf_req(filters={"country": FilterSpec(mode="include", values=["US"])}), sections={"waterfall"}
    )
    sql = filtered.sql_for("waterfall")[0]
    assert "custom_fields['cache']" in sql and "startsWith" not in sql
    assert "sumIf(_sample_weight, isNotNull(ottfb_ms)) AS first_byte_requests" in sql
    assert "sumIf(_sample_weight, isNotNull(ottlb_ms)) AS last_byte_requests" in sql


@pytest.mark.no_postgres
def test_waterfall_range_with_legacy_summary_rows_is_computed_from_request_facts() -> None:
    summary = {"legacy_rows": 1, "total_requests": 9, "first_byte_requests": 9, "last_byte_requests": 9, "edge_processing": 999.0, "origin_wait": 999.0, "origin_download": 999.0, "client_download": 999.0}  # fmt: skip
    facts = {"total_requests": 3, "first_byte_requests": 2, "last_byte_requests": 1, "edge_processing": 1.0, "origin_wait": 2.0, "origin_download": 3.0, "client_download": 4.0}  # fmt: skip
    client = _PerfClient({"waterfall": [summary], "waterfall_fallback": [facts]})

    waterfall = _run_perf(client, _perf_req(), sections={"waterfall"}).waterfall

    assert waterfall.avg is not None and waterfall.avg.model_dump() == {"edge_processing": 1.0, "origin_wait": 2.0, "origin_download": 3.0, "client_download": 4.0}  # fmt: skip
    assert (waterfall.total_requests, waterfall.first_byte_requests, waterfall.last_byte_requests) == (3, 2, 1)
    summary_sql, summary_params = client.sql_for("waterfall")
    fallback_sql, fallback_params = client.sql_for("waterfall_fallback")
    assert "FROM performance_minute_summary" in summary_sql
    assert "FROM request_facts" in fallback_sql and "performance_minute_summary" not in fallback_sql
    assert (fallback_params["start"], fallback_params["end"]) == (summary_params["start"], summary_params["end"])


@pytest.mark.no_postgres
def test_waterfall_retains_an_all_unavailable_result() -> None:
    client = _PerfClient(
        {
            "waterfall": [
                {
                    "total_requests": 1,
                    "edge_processing": None,
                    "origin_wait": None,
                    "origin_download": None,
                    "client_download": None,
                }
            ]
        }
    )
    result = _run_perf(client, _perf_req(), sections={"waterfall"}).waterfall.avg
    assert result is not None
    assert all(value is None for value in result.model_dump().values())


_WATERFALL_EVENTS = (
    _perf_event(event_id="w1", cache="HIT", elapsed=100_000, ttfb=0.010, ottfb=None, ottlb=None),
    _perf_event(event_id="w2", cache="MISS", elapsed=200_000, ttfb=0.080, ottfb=50_000, ottlb=120_000),
    _perf_event(event_id="w3", cache="MISS-CLUSTER", elapsed=300_000, ttfb=0.100, ottfb=None, ottlb=None),
    _perf_event(event_id="w4", cache="HIT-REFRESH", elapsed=50_000, ttfb=0.020, ottfb=None, ottlb=None),
    _perf_event(event_id="w5", cache="HITPASS", elapsed=400_000, ttfb=0.200, ottfb=150_000, ottlb=None),
)
_WATERFALL_EXPECTED_AVG = {
    "edge_processing": pytest.approx(30.0),
    "origin_wait": pytest.approx(200.0 / 3),
    "origin_download": pytest.approx(35.0),
    "client_download": pytest.approx(85.0),
}


@pytest.mark.no_postgres
def test_waterfall_projection_counts_known_rows_by_cache_state_origin() -> None:
    (summary,) = build_performance_projection_rows(_WATERFALL_EVENTS).summary_rows
    assert (summary["component_count"], summary["first_byte_count"], summary["last_byte_count"]) == (5, 3, 2)
    assert summary["edge_processing_sum_ms"] == pytest.approx(90.0)
    assert summary["origin_wait_sum_ms"] == pytest.approx(200.0)
    assert summary["origin_download_sum_ms"] == pytest.approx(70.0)
    assert summary["client_download_sum_ms"] == pytest.approx(170.0)
    synth = build_performance_projection_rows(
        (_perf_event(cache="HIT-SYNTH-CLUSTER", elapsed=100_000, ttfb=0.01, ottfb=None, ottlb=None),)
    ).summary_rows[0]
    assert (synth["first_byte_count"], synth["last_byte_count"], synth["origin_wait_sum_ms"]) == (1, 1, 0)


def _waterfall_chdb_client(tmp_path, *, legacy_row: bool):
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session(str(tmp_path))
    try:
        bid = "00000000-0000-0000-0000-0000000000aa"
        db.query(
            "CREATE TABLE high_scale_batch_publications (service_id String, domain String, generation String, "
            "batch_id UUID, publication_state String, manifest_version UInt64) "
            "ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        for domain in ("request", "performance_summary"):
            db.query(
                f"INSERT INTO high_scale_batch_publications VALUES ('svc', '{domain}', '1', '{bid}', 'visible', 1)"
            )
        db.query(
            "CREATE TABLE request_facts (service_id String, event_timestamp DateTime64(3, 'UTC'), event_id String, "
            "publication_state String, batch_id UUID, line_ordinal UInt64, country String, client_ip String, url String, "
            "custom_fields Map(String, String)) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp, event_id)"
        )
        facts = [
            *_WATERFALL_EVENTS,
            _perf_event(event_id="w6", cache="MISS", elapsed=9_000_000, ttfb=5.0, ottfb=1, ottlb=2),
        ]
        for i, event in enumerate(facts):
            fields = {k: str(event[k]) for k in ("cache", "elapsed", "ttfb", "ottfb", "ottlb") if event[k] is not None}
            cf = ", ".join(f"'{k}', '{v}'" for k, v in fields.items())
            country = "CA" if event["event_id"] == "w6" else "US"
            ts = "2026-09-16 14:01:01" if event["event_id"] == "w6" else "2026-09-16 14:00:01"
            db.query(
                f"INSERT INTO request_facts VALUES ('svc', '{ts}', '{event['event_id']}', 'visible', "
                f"'{bid}', {i}, '{country}', '198.51.100.1', '/a', map({cf}))"
            )
        db.query(
            "CREATE TABLE performance_minute_summary (service_id String, bucket_start DateTime('UTC'), "
            "component_count UInt64, w_component_count Float64 DEFAULT 0, "
            "edge_processing_sum_ms Float64, w_edge_processing_sum_ms Float64 DEFAULT 0, "
            "origin_wait_sum_ms Float64, w_origin_wait_sum_ms Float64 DEFAULT 0, "
            "origin_download_sum_ms Float64, w_origin_download_sum_ms Float64 DEFAULT 0, "
            "client_download_sum_ms Float64, w_client_download_sum_ms Float64 DEFAULT 0, "
            "batch_id UUID, publication_state String, "
            "first_byte_count UInt64 DEFAULT 0, w_first_byte_count Float64 DEFAULT 0, "
            "last_byte_count UInt64 DEFAULT 0, w_last_byte_count Float64 DEFAULT 0, "
            "semantic_version UInt8 DEFAULT 1"
            ") ENGINE = MergeTree() ORDER BY (service_id, bucket_start)"
        )
        (summary,) = build_performance_projection_rows(_WATERFALL_EVENTS, emit_weighted=True).summary_rows
        db.query(
            "INSERT INTO performance_minute_summary (service_id, bucket_start, component_count, w_component_count, "
            "edge_processing_sum_ms, w_edge_processing_sum_ms, origin_wait_sum_ms, w_origin_wait_sum_ms, "
            "origin_download_sum_ms, w_origin_download_sum_ms, client_download_sum_ms, w_client_download_sum_ms, "
            "batch_id, publication_state, first_byte_count, w_first_byte_count, last_byte_count, w_last_byte_count, "
            "semantic_version) VALUES ('svc', '2026-09-16 14:00:00', "
            f"{summary['component_count']}, {summary['w_component_count']}, "
            f"{summary['edge_processing_sum_ms']}, {summary['w_edge_processing_sum_ms']}, "
            f"{summary['origin_wait_sum_ms']}, {summary['w_origin_wait_sum_ms']}, "
            f"{summary['origin_download_sum_ms']}, {summary['w_origin_download_sum_ms']}, "
            f"{summary['client_download_sum_ms']}, {summary['w_client_download_sum_ms']}, "
            f"'{bid}', 'visible', {summary['first_byte_count']}, {summary['w_first_byte_count']}, "
            f"{summary['last_byte_count']}, {summary['w_last_byte_count']}, {summary['semantic_version']})"
        )
        if legacy_row:
            db.query(
                "INSERT INTO performance_minute_summary (service_id, bucket_start, component_count, "
                "edge_processing_sum_ms, origin_wait_sum_ms, origin_download_sum_ms, client_download_sum_ms, "
                "batch_id, publication_state, first_byte_count, last_byte_count, semantic_version) VALUES "
                f"('svc', '2026-09-16 14:01:00', 4, 999.0, 0.0, 0.0, 999.0, '{bid}', 'visible', 4, 4, 2)"
            )
    except Exception:
        db.close()
        raise

    def _param(value: Any) -> str:
        if isinstance(value, datetime):
            return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        if isinstance(value, list | tuple):
            return "[" + ", ".join("'" + str(v).replace("'", "\\'") + "'" for v in value) + "]"
        return str(value)

    class _ChdbClient:
        def execute(self, sql, params=None):
            out = db.query(
                f"{sql} SETTINGS session_timezone = 'UTC'",
                "JSONEachRow",
                params={k: _param(v) for k, v in (params or {}).items()},
            )
            return [json.loads(line) for line in str(out).splitlines() if line.strip()]

    return db, _ChdbClient()


@pytest.mark.no_postgres
@pytest.mark.parametrize("filtered", [False, True])
def test_waterfall_averages_each_component_over_rows_with_known_origin_timing(tmp_path, filtered: bool) -> None:
    db, client = _waterfall_chdb_client(tmp_path, legacy_row=False)
    try:
        filters = {"country": FilterSpec(mode="include", values=["US"])} if filtered else {}
        waterfall = _run_perf(client, _perf_req(filters=filters), sections={"waterfall"}).waterfall
    finally:
        db.close()
    assert waterfall.avg is not None and waterfall.avg.model_dump() == _WATERFALL_EXPECTED_AVG
    assert (waterfall.total_requests, waterfall.first_byte_requests, waterfall.last_byte_requests) == (5, 3, 2)


@pytest.mark.no_postgres
def test_waterfall_never_mixes_a_legacy_summary_row_into_the_average(tmp_path) -> None:
    db, client = _waterfall_chdb_client(tmp_path, legacy_row=True)
    try:
        waterfall = _run_perf(client, _perf_req(), sections={"waterfall"}).waterfall
    finally:
        db.close()
    assert waterfall.avg is not None and waterfall.avg.model_dump() == {
        "edge_processing": pytest.approx((90.0 + 4999.999) / 4),
        "origin_wait": pytest.approx(200.001 / 4),
        "origin_download": pytest.approx(70.001 / 3),
        "client_download": pytest.approx(4170.0 / 3),
    }
    assert (waterfall.total_requests, waterfall.first_byte_requests, waterfall.last_byte_requests) == (6, 4, 3)


@pytest.mark.no_postgres
def test_ttl_projection_counts_outside_waterfall_and_respects_boundaries() -> None:
    events = (
        _perf_event(event_id="t-neg", ttfb=None, elapsed=None, ttl=-5),
        _perf_event(event_id="t-zero", ttfb=None, elapsed=100_000, ttl="0"),
        _perf_event(event_id="t-59", ttfb=0.01, elapsed=None, ttl=59.999),
        _perf_event(event_id="t-60", ttfb=None, elapsed=None, ttl=60),
        _perf_event(event_id="t-3599", ttfb=None, elapsed=None, ttl="3599.5"),
        _perf_event(event_id="t-3600", ttfb=None, elapsed=None, ttl=3600),
        _perf_event(event_id="t-86399", ttfb=None, elapsed=None, ttl=86399.5),
        _perf_event(event_id="t-86400", ttfb=None, elapsed=None, ttl="86400"),
        _perf_event(event_id="t-big", ttfb=None, elapsed=None, ttl=172800),
        _perf_event(event_id="t-nan", ttfb=None, elapsed=None, ttl="NaN"),
        _perf_event(event_id="t-inf", ttfb=None, elapsed=None, ttl="Inf"),
        _perf_event(event_id="t-ninf", ttfb=None, elapsed=None, ttl="-Inf"),
        _perf_event(event_id="t-dash", ttfb=None, elapsed=None, ttl="-"),
        _perf_event(event_id="t-empty", ttfb=None, elapsed=None, ttl=""),
        _perf_event(event_id="t-none", ttfb=None, elapsed=None, ttl=None),
        _perf_event(event_id="t-bool", ttfb=None, elapsed=None, ttl=True),
        _perf_event(event_id="t-bad-only", timestamp="2026-09-16T14:05:01Z", ttfb=None, elapsed=None, ttl="NaN"),
    )
    proj = build_performance_projection_rows(events, emit_weighted=True)
    assert len(proj.summary_rows) == 1
    row = proj.summary_rows[0]
    assert row["bucket_start"] == "2026-09-16T14:00:00+00:00"
    assert (row["component_count"], row["first_byte_count"], row["last_byte_count"]) == (0, 0, 0)
    assert (row["ttl_lt_60s"], row["ttl_1m_1h"], row["ttl_1h_1d"], row["ttl_gt_1d"]) == (3, 2, 2, 2)
    assert row["ttl_semantic_version"] == 2
    assert row["semantic_version"] == WATERFALL_SEMANTIC_VERSION == 4


@pytest.mark.no_postgres
def test_ttl_dist_rollup_chdb_parity_edges_and_mixed_legacy_fallback(tmp_path) -> None:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session(str(tmp_path))
    bid = "00000000-0000-0000-0000-0000000000bb"
    try:
        db.query(
            "CREATE TABLE high_scale_batch_publications (service_id String, domain String, generation String, "
            "batch_id UUID, publication_state String, manifest_version UInt64) "
            "ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        for domain in ("request", "performance_summary"):
            db.query(
                f"INSERT INTO high_scale_batch_publications VALUES ('svc', '{domain}', '1', '{bid}', 'visible', 1)"
            )
        db.query(
            "CREATE TABLE request_facts (service_id String, event_timestamp DateTime64(3, 'UTC'), event_id String, "
            "publication_state String, batch_id UUID, line_ordinal UInt64, country String, client_ip String, url String, "
            "custom_fields Map(String, String)) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp, event_id)"
        )
        db.query(
            "CREATE TABLE performance_minute_summary (service_id String, bucket_start DateTime('UTC'), "
            "component_count UInt64, w_component_count Float64 DEFAULT 0, "
            "edge_processing_sum_ms Float64, w_edge_processing_sum_ms Float64 DEFAULT 0, "
            "origin_wait_sum_ms Float64, w_origin_wait_sum_ms Float64 DEFAULT 0, "
            "origin_download_sum_ms Float64, w_origin_download_sum_ms Float64 DEFAULT 0, "
            "client_download_sum_ms Float64, w_client_download_sum_ms Float64 DEFAULT 0, "
            "batch_id UUID, publication_state String, "
            "first_byte_count UInt64 DEFAULT 0, w_first_byte_count Float64 DEFAULT 0, "
            "last_byte_count UInt64 DEFAULT 0, w_last_byte_count Float64 DEFAULT 0, "
            "semantic_version UInt8 DEFAULT 1, "
            "ttl_lt_60s UInt64 DEFAULT 0, w_ttl_lt_60s Float64 DEFAULT 0, "
            "ttl_1m_1h UInt64 DEFAULT 0, w_ttl_1m_1h Float64 DEFAULT 0, "
            "ttl_1h_1d UInt64 DEFAULT 0, w_ttl_1h_1d Float64 DEFAULT 0, "
            "ttl_gt_1d UInt64 DEFAULT 0, w_ttl_gt_1d Float64 DEFAULT 0, "
            "ttl_semantic_version UInt8 DEFAULT 0"
            ") ENGINE = MergeTree() ORDER BY (service_id, bucket_start)"
        )
        # 14:00: waterfall + TTL-only (missing ttfb/elapsed) + NaN/Inf/- + boundary TTLs
        min0 = (
            _perf_event(event_id="m0-1", timestamp="2026-09-16T14:00:10Z", cache="MISS", elapsed=200_000, ttfb=0.08, ottfb=50_000, ottlb=120_000, ttl="0"),
            _perf_event(event_id="m0-2", timestamp="2026-09-16T14:00:20Z", cache="HIT", elapsed=None, ttfb=None, ottfb=None, ottlb=None, ttl="60"),
            _perf_event(event_id="m0-3", timestamp="2026-09-16T14:00:30Z", cache="HIT", elapsed=100_000, ttfb=None, ottfb=None, ottlb=None, ttl="3600"),
            _perf_event(event_id="m0-4", timestamp="2026-09-16T14:00:40Z", cache="HIT", elapsed=None, ttfb=0.01, ottfb=None, ottlb=None, ttl="86400"),
            _perf_event(event_id="m0-5", timestamp="2026-09-16T14:00:41Z", cache="HIT", elapsed=None, ttfb=None, ottfb=None, ottlb=None, ttl="NaN"),
            _perf_event(event_id="m0-6", timestamp="2026-09-16T14:00:42Z", cache="HIT", elapsed=None, ttfb=None, ottfb=None, ottlb=None, ttl="Inf"),
            _perf_event(event_id="m0-7", timestamp="2026-09-16T14:00:43Z", cache="HIT", elapsed=None, ttfb=None, ottfb=None, ottlb=None, ttl="-Inf"),
            _perf_event(event_id="m0-8", timestamp="2026-09-16T14:00:44Z", cache="HIT", elapsed=None, ttfb=None, ottfb=None, ottlb=None, ttl="-"),
        )  # fmt: skip
        # 14:01: complete minute with waterfall row + TTL
        min1 = (
            _perf_event(event_id="m1-1", timestamp="2026-09-16T14:01:10Z", cache="HIT", elapsed=100_000, ttfb=0.02, ottfb=None, ottlb=None, ttl="120"),
        )  # fmt: skip
        # 14:02: partial-minute edge only (not in summary table for 14:02:00..14:02:30 query)
        edge_events = (
            _perf_event(event_id="e-1", timestamp="2026-09-16T14:02:10Z", cache="HIT", elapsed=None, ttfb=None, ottfb=None, ottlb=None, ttl="30"),
            _perf_event(event_id="e-2", timestamp="2026-09-16T14:02:15Z", cache="HIT", elapsed=None, ttfb=None, ottfb=None, ottlb=None, ttl="NaN"),
        )  # fmt: skip
        all_events = (*min0, *min1, *edge_events)
        for i, ev in enumerate(all_events):
            fields = {k: str(ev[k]) for k in ("cache", "elapsed", "ttfb", "ottfb", "ottlb", "ttl") if ev[k] is not None}
            cf = ", ".join(f"'{k}', '{v}'" for k, v in fields.items())
            ts = ev["timestamp"].replace("T", " ").replace("Z", "")
            db.query(
                f"INSERT INTO request_facts VALUES ('svc', '{ts}', '{ev['event_id']}', 'visible', "
                f"'{bid}', {i}, 'US', '198.51.100.1', '/a', map({cf}))"
            )
        for s in build_performance_projection_rows((*min0, *min1), emit_weighted=True).summary_rows:
            ts = s["bucket_start"].replace("T", " ").replace("+00:00", "")
            db.query(
                "INSERT INTO performance_minute_summary (service_id, bucket_start, component_count, w_component_count, "
                "edge_processing_sum_ms, w_edge_processing_sum_ms, origin_wait_sum_ms, w_origin_wait_sum_ms, "
                "origin_download_sum_ms, w_origin_download_sum_ms, client_download_sum_ms, w_client_download_sum_ms, "
                "batch_id, publication_state, first_byte_count, w_first_byte_count, last_byte_count, "
                "w_last_byte_count, semantic_version, ttl_lt_60s, w_ttl_lt_60s, ttl_1m_1h, w_ttl_1m_1h, "
                "ttl_1h_1d, w_ttl_1h_1d, ttl_gt_1d, w_ttl_gt_1d, ttl_semantic_version) VALUES ('svc', "
                f"'{ts}', {s['component_count']}, {s['w_component_count']}, "
                f"{s['edge_processing_sum_ms']}, {s['w_edge_processing_sum_ms']}, "
                f"{s['origin_wait_sum_ms']}, {s['w_origin_wait_sum_ms']}, "
                f"{s['origin_download_sum_ms']}, {s['w_origin_download_sum_ms']}, "
                f"{s['client_download_sum_ms']}, {s['w_client_download_sum_ms']}, '{bid}', 'visible', "
                f"{s['first_byte_count']}, {s['w_first_byte_count']}, {s['last_byte_count']}, "
                f"{s['w_last_byte_count']}, {s['semantic_version']}, "
                f"{s['ttl_lt_60s']}, {s['w_ttl_lt_60s']}, {s['ttl_1m_1h']}, {s['w_ttl_1m_1h']}, "
                f"{s['ttl_1h_1d']}, {s['w_ttl_1h_1d']}, {s['ttl_gt_1d']}, {s['w_ttl_gt_1d']}, "
                f"{s['ttl_semantic_version']})"
            )

        def _param(value: Any) -> str:
            if isinstance(value, datetime):
                return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            if isinstance(value, list | tuple):
                return "[" + ", ".join("'" + str(v).replace("'", "\\'") + "'" for v in value) + "]"
            return str(value)

        class _ChdbClient:
            def __init__(self, *, real: bool = False) -> None:
                self.calls: list[str] = []
                if real:
                    self._http = SimpleNamespace(_transport=object())

            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                self.calls.append(sql)
                out = db.query(
                    f"{sql} SETTINGS session_timezone = 'UTC'",
                    "JSONEachRow",
                    params={k: _param(v) for k, v in (params or {}).items()},
                )
                return [json.loads(line) for line in str(out).splitlines() if line.strip()]

        # 1. Clean whole-minute rollup matches raw filtered facts exactly (same country='US' on all rows).
        hs_performance._perf_memo.cache.clear()
        rollup_c = _ChdbClient()
        raw_c = _ChdbClient()
        r_rollup = _run_perf(rollup_c, sections={"ttl_dist"}, start="2026-09-16T14:00:00Z", end="2026-09-16T14:02:00Z")
        hs_performance._perf_memo.cache.clear()
        r_raw = _run_perf(
            raw_c,
            _perf_req(filters={"country": FilterSpec(mode="include", values=["US"])}),
            sections={"ttl_dist"},
            start="2026-09-16T14:00:00Z",
            end="2026-09-16T14:02:00Z",
        )
        assert [(b.bucket, b.count) for b in r_rollup.ttl_dist] == [
            ("< 60s", 1),
            ("1m - 1h", 2),
            ("1h - 1d", 1),
            ("> 1d", 1),
        ]
        assert r_rollup.ttl_dist == r_raw.ttl_dist
        assert len(rollup_c.calls) == 1 and "performance_minute_summary" in rollup_c.calls[0]
        assert "request_facts" not in rollup_c.calls[0]

        # 2. Partial-minute _MinuteEdges unions clipped TTL-only row (and ignores NaN) cleanly.
        hs_performance._perf_memo.cache.clear()
        edge_c = _ChdbClient()
        r_edge = _run_perf(edge_c, sections={"ttl_dist"}, start="2026-09-16T14:00:00Z", end="2026-09-16T14:02:30Z")
        assert [(b.bucket, b.count) for b in r_edge.ttl_dist] == [
            ("< 60s", 2),
            ("1m - 1h", 2),
            ("1h - 1d", 1),
            ("> 1d", 1),
        ]
        assert len(edge_c.calls) == 1

        # 3. Fused real-CH clean unfiltered call runs a single /* perf:ttl_waterfall */ scan with _MinuteEdges.
        hs_performance._perf_memo.cache.clear()
        fused_c = _ChdbClient(real=True)
        r_fused = _run_perf(
            fused_c,
            sections={"ttl_dist", "waterfall"},
            start="2026-09-16T14:00:00Z",
            end="2026-09-16T14:02:30Z",
        )
        assert len(fused_c.calls) == 1 and "/* perf:ttl_waterfall */" in fused_c.calls[0]
        assert "performance_minute_summary" in fused_c.calls[0]
        assert r_fused.ttl_dist == r_edge.ttl_dist
        assert r_fused.waterfall.total_requests == 2

        # 4. Mixed ttl_semantic_version=0 + 1 with semantic_version=3: ttl_dist falls back, waterfall stays on rollup!
        db.query(
            "INSERT INTO performance_minute_summary (service_id, bucket_start, component_count, "
            "edge_processing_sum_ms, origin_wait_sum_ms, origin_download_sum_ms, client_download_sum_ms, "
            "batch_id, publication_state, first_byte_count, last_byte_count, semantic_version, "
            "ttl_lt_60s, ttl_1m_1h, ttl_1h_1d, ttl_gt_1d, ttl_semantic_version) "
            "VALUES ('svc', '2026-09-16 14:01:00', "
            f"0, 0.0, 0.0, 0.0, 0.0, '{bid}', 'visible', 0, 0, 3, 999, 0, 0, 0, 0)"
        )
        hs_performance._perf_memo.cache.clear()
        mixed_c = _ChdbClient()
        r_mixed_ttl = _run_perf(
            mixed_c, sections={"ttl_dist"}, start="2026-09-16T14:00:00Z", end="2026-09-16T14:02:00Z"
        )
        hs_performance._perf_memo.cache.clear()
        mixed_wf_c = _ChdbClient()
        r_mixed_wf = _run_perf(
            mixed_wf_c, sections={"waterfall"}, start="2026-09-16T14:00:00Z", end="2026-09-16T14:02:00Z"
        )
        assert r_mixed_ttl.ttl_dist == r_raw.ttl_dist
        assert any("/* perf:ttl_dist_fallback */" in s for s in mixed_c.calls)
        assert len(mixed_wf_c.calls) == 1 and "request_facts" not in mixed_wf_c.calls[0]
        assert r_mixed_wf.waterfall.total_requests == 2

        hs_performance._perf_memo.cache.clear()
        fused_ttl_leg = _ChdbClient(real=True)
        r_fused_ttl_leg = _run_perf(
            fused_ttl_leg,
            sections={"ttl_dist", "waterfall"},
            start="2026-09-16T14:00:00Z",
            end="2026-09-16T14:02:00Z",
        )
        assert len(fused_ttl_leg.calls) == 2
        assert "/* perf:ttl_waterfall */" in fused_ttl_leg.calls[0]
        assert "/* perf:ttl_dist_fallback */" in fused_ttl_leg.calls[1]
        assert "performance_minute_summary" in fused_ttl_leg.calls[1]
        assert "NOT (" in fused_ttl_leg.calls[1]
        assert r_fused_ttl_leg.ttl_dist == r_raw.ttl_dist
        assert r_fused_ttl_leg.waterfall.total_requests == 2

        # 5. Also verify waterfall-only legacy (semantic_version=2, ttl_semantic_version=1) keeps ttl_dist on rollup.
        db.query("DELETE FROM performance_minute_summary WHERE ttl_semantic_version = 0")
        db.query(
            "INSERT INTO performance_minute_summary (service_id, bucket_start, component_count, "
            "edge_processing_sum_ms, origin_wait_sum_ms, origin_download_sum_ms, client_download_sum_ms, "
            "batch_id, publication_state, first_byte_count, last_byte_count, semantic_version, "
            "ttl_lt_60s, ttl_1m_1h, ttl_1h_1d, ttl_gt_1d, ttl_semantic_version) "
            "VALUES ('svc', '2026-09-16 14:01:00', "
            f"1, 500.0, 0.0, 0.0, 0.0, '{bid}', 'visible', 1, 1, 2, 0, 0, 0, 0, 1)"
        )
        hs_performance._perf_memo.cache.clear()
        fused_wf_leg = _ChdbClient(real=True)
        r_fused_wf_leg = _run_perf(
            fused_wf_leg,
            sections={"ttl_dist", "waterfall"},
            start="2026-09-16T14:00:00Z",
            end="2026-09-16T14:02:00Z",
        )
        assert len(fused_wf_leg.calls) == 2
        assert "/* perf:ttl_waterfall */" in fused_wf_leg.calls[0]
        assert "/* perf:waterfall_fallback */" in fused_wf_leg.calls[1]
        assert "performance_minute_summary" in fused_wf_leg.calls[1]
        assert "NOT (" in fused_wf_leg.calls[1]
        assert r_fused_wf_leg.ttl_dist == r_raw.ttl_dist
        assert r_fused_wf_leg.waterfall.total_requests == 2
    finally:
        db.close()


@pytest.mark.no_postgres
def test_build_performance_projection_rows() -> None:
    events = (
        _perf_event(),
        _perf_event(event_id="evt-2", timestamp="2026-09-16T14:00:30Z", elapsed=150_000, ttfb=0.05, ottfb=None, ottlb=None),
        _perf_event(event_id="evt-3", timestamp="2026-09-16T14:01:00Z"),
    )  # fmt: skip
    original = deepcopy(events)
    projection = build_performance_projection_rows(events, emit_weighted=True)
    assert events == original
    assert projection.summary_rows == (
        {"bucket_start": "2026-09-16T14:00:00+00:00", "component_count": 2, "w_component_count": 2.0, "first_byte_count": 1, "w_first_byte_count": 1.0, "last_byte_count": 1, "w_last_byte_count": 1.0, "semantic_version": 4, "edge_processing_sum_ms": 60.0, "w_edge_processing_sum_ms": 60.0, "origin_wait_sum_ms": 40.0, "w_origin_wait_sum_ms": 40.0, "origin_download_sum_ms": 50.0, "w_origin_download_sum_ms": 50.0, "client_download_sum_ms": 150.0, "w_client_download_sum_ms": 150.0, "ttl_lt_60s": 0, "w_ttl_lt_60s": 0.0, "ttl_1m_1h": 0, "w_ttl_1m_1h": 0.0, "ttl_1h_1d": 0, "w_ttl_1h_1d": 0.0, "ttl_gt_1d": 0, "w_ttl_gt_1d": 0.0, "ttl_semantic_version": 2},
        {"bucket_start": "2026-09-16T14:01:00+00:00", "component_count": 1, "w_component_count": 1.0, "first_byte_count": 1, "w_first_byte_count": 1.0, "last_byte_count": 1, "w_last_byte_count": 1.0, "semantic_version": 4, "edge_processing_sum_ms": 60.0, "w_edge_processing_sum_ms": 60.0, "origin_wait_sum_ms": 40.0, "w_origin_wait_sum_ms": 40.0, "origin_download_sum_ms": 50.0, "w_origin_download_sum_ms": 50.0, "client_download_sum_ms": 150.0, "w_client_download_sum_ms": 150.0, "ttl_lt_60s": 0, "w_ttl_lt_60s": 0.0, "ttl_1m_1h": 0, "w_ttl_1m_1h": 0.0, "ttl_1h_1d": 0, "w_ttl_1h_1d": 0.0, "ttl_gt_1d": 0, "w_ttl_gt_1d": 0.0, "ttl_semantic_version": 2},
    )  # fmt: skip

    clamped = build_performance_projection_rows(
        (_perf_event(elapsed=10_000, ttfb=0.001, ottfb=40_000, ottlb=20_000),)
    ).summary_rows[0]
    assert (
        clamped["edge_processing_sum_ms"], clamped["origin_download_sum_ms"],
        clamped["client_download_sum_ms"], clamped["origin_wait_sum_ms"],
    ) == (0.0, 0.0, 0.0, 40.0)  # fmt: skip

    empty_proj = build_performance_projection_rows(
        (
            _perf_event(ttfb=None),
            _perf_event(event_id="e2", elapsed="", ottfb=None),
            _perf_event(event_id="e3", ttfb="nan"),
        )
    )
    assert empty_proj.summary_rows == () and empty_proj.scatter_rows == ()

    sc_proj = build_performance_projection_rows(
        (
            _perf_event(),
            _perf_event(event_id="evt-hit", cache="HIT", elapsed=120_000, ttfb=0.02, ottfb=10_000),
            _perf_event(event_id="evt-neg", elapsed=1_000, ttfb=0.02),
            _perf_event(event_id="evt-nocache", cache=None),
            _perf_event(event_id="evt-no-elapsed", elapsed=None, ttfb=0.08, ottfb=30_000),
        )
    )
    assert {(r["cache"], r["origin_ms"], r["edge_ms"]) for r in sc_proj.scatter_rows} == {
        ("MISS", 40.0, 60.0),
        ("HIT", 10.0, 10.0),
        ("", 40.0, 60.0),
        ("MISS", 30.0, 50.0),
    }  # fmt: skip
    assert all(
        0 <= r["sample_key"] < 2**64 and r["bucket_start"] == "2026-09-16T14:00:00+00:00" and r["semantic_version"] == 2
        for r in sc_proj.scatter_rows
    )
    assert sum(row["component_count"] for row in sc_proj.summary_rows) == 4

    sample_events = tuple(_perf_event(event_id=f"evt-{i}") for i in range(SCATTER_SAMPLE_SIZE * 2))
    sample_proj = build_performance_projection_rows(sample_events)
    keys = [r["sample_key"] for r in sample_proj.scatter_rows]
    assert len(keys) == SCATTER_SAMPLE_SIZE and keys == sorted(keys)
    assert [
        r["sample_key"] for r in build_performance_projection_rows(tuple(reversed(sample_events))).scatter_rows
    ] == keys
    import hashlib

    from backend.high_scale.performance import _sample_key

    assert _sample_key({"event_id": "evt-0"}, 0) == int.from_bytes(
        hashlib.blake2b(b"evt-0", digest_size=8).digest(), "big"
    )

    dim_proj = build_performance_projection_rows(
        (_perf_event(asn=7922), _perf_event(event_id="e2", url="/b", asn=15169))
    )
    assert {(r["dimension"], r["value"]) for r in dim_proj.dimension_rows} == {
        ("url", "/a"), ("url", "/b"), ("asn", "7922"), ("asn", "15169"),
    }  # fmt: skip


def test_performance_dimension_sketches_merge_across_minutes_and_preserve_legacy_fallback() -> None:
    from backend.high_scale._common import percentiles as _exact_percentiles
    from backend.high_scale.ingest_controller.service import _ORIGIN_COLUMNS

    # Minute 1: 100 fast requests (10 ms = 10_000 us). Minute 2: 100 slow requests (1000 ms = 1_000_000 us).
    # True combined p50 is ~10-1000 ms midpoint (~505 ms or 10/1000 boundary), p95 and p99 are 1000 ms.
    # Weighted average of per-minute p99s would wrongly collapse to (10 + 1000) / 2 = 505 ms!
    fast_us = [10_000.0 + i * 10.0 for i in range(100)]
    slow_us = [1_000_000.0 + i * 100.0 for i in range(100)]
    events = tuple(
        _perf_event(event_id=f"f-{i}", timestamp="2026-09-16T14:00:05Z", url="/skew", asn=64500, elapsed=v)
        for i, v in enumerate(fast_us)
    ) + tuple(
        _perf_event(event_id=f"s-{i}", timestamp="2026-09-16T14:01:05Z", url="/skew", asn=64500, elapsed=v)
        for i, v in enumerate(slow_us)
    )
    proj = build_performance_projection_rows(events)
    url_rows = [r for r in proj.dimension_rows if r["dimension"] == "url" and r["value"] == "/skew"]
    assert len(url_rows) == 2
    assert all(r["latency_sk_v"] and r["latency_sk_w"] for r in url_rows)

    expanded_us: list[float] = []
    for row in url_rows:
        for centroid, weight in zip(row["latency_sk_v"], row["latency_sk_w"], strict=True):
            expanded_us.extend([centroid] * weight)
    merged_p50, merged_p95, merged_p99 = (v / 1000.0 for v in _exact_percentiles(expanded_us, (0.5, 0.95, 0.99)))
    exact_p50, exact_p95, exact_p99 = (v / 1000.0 for v in _exact_percentiles(fast_us + slow_us, (0.5, 0.95, 0.99)))
    legacy_weighted_p99 = (
        sum(r["latency_p99_ms"] * r["latency_count"] for r in url_rows)
        / sum(r["latency_count"] for r in url_rows)
        / 1000.0
    )
    assert merged_p95 == pytest.approx(exact_p95, rel=0.02)
    assert merged_p99 == pytest.approx(exact_p99, rel=0.02)
    assert merged_p99 > 980.0 and legacy_weighted_p99 < 550.0  # proves sketch avoids weighted-avg collapse
    assert merged_p50 <= exact_p50 * 1.05 or abs(merged_p50 - exact_p50) < 500.0

    table_name, columns = _ORIGIN_COLUMNS["performance_dimensions"]
    assert table_name == "performance_minute_dimensions"
    assert {"latency_sk_v", "latency_sk_w"} <= set(columns)

    executed_sql: list[str] = []

    class _CaptureClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            executed_sql.append(sql)
            return [
                {
                    "value": "/skew",
                    "req_count": 200,
                    "avg_ms": 505.0,
                    "p50_ms": merged_p50,
                    "p95_ms": merged_p95,
                    "p99_ms": merged_p99,
                }
            ]

    out = _run_perf(_CaptureClient(), sections={"top_urls"})
    assert len(executed_sql) == 1
    sql = executed_sql[0]
    assert "arrayCumSum(" in sql and "arrayFirst(" in sql
    assert "greatest(toFloat64(0.0), least(toFloat64(total_w), toFloat64(0.5) * toFloat64(total_w)))" in sql
    assert "greatest(toFloat64(0.0), least(toFloat64(total_w), toFloat64(0.95) * toFloat64(total_w)))" in sql
    assert "greatest(toFloat64(0.0), least(toFloat64(total_w), toFloat64(0.99) * toFloat64(total_w)))" in sql
    assert "if(raw_total_w > 0 AND raw_total_w >= raw_req_count," in sql
    assert "sum(latency_p99_ms * g_lat_cnt)" in sql
    assert "/ 1000.0" in sql and "AS p99_ms" in sql
    assert "ORDER BY p99_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, value ASC" in sql
    assert out.top_urls[0].p99 == pytest.approx(merged_p99, abs=0.1)


@pytest.fixture
def script(monkeypatch: pytest.MonkeyPatch):
    from scripts import backfill_high_scale as module

    service = SimpleNamespace(manifest_catalog=object(), archive=object(), client=MagicMock())
    monkeypatch.setattr(module.app_config, "load_clickhouse_config", lambda: object())
    monkeypatch.setattr(module, "ClickHouseClient", lambda settings: MagicMock())
    monkeypatch.setattr(
        module, "get_high_scale_service_registry", lambda: MagicMock(resolve=MagicMock(return_value=service))
    )
    monkeypatch.setattr(module, "register_high_scale_services_from_environment", lambda *a, **k: None)
    for attr in (
        "PostgresControlPlane",
        "PostgresBatchManifestStore",
        "AggregateBatchAdapter",
        "ClickHousePublication",
    ):
        monkeypatch.setattr(module, attr, lambda *a, **k: MagicMock())
    return module


def _run_backfill_script(script, monkeypatch, argv: list[str], *, complete: bool = True):
    seen: dict = {}
    monkeypatch.setattr(
        script,
        "rebuild_performance_projections_from_fos",
        lambda *a, **kw: (seen.update(kw), RecoveryReport(True, complete, True, complete, complete, 2, 5, (), "rb-1"))[
            1
        ],
    )
    monkeypatch.setattr("sys.argv", ["backfill", *argv])
    return script.main_performance(), seen


def test_backfill_script_cli_options_and_exit_codes(script, monkeypatch, capsys) -> None:
    code, seen = _run_backfill_script(
        script, monkeypatch, ["--service-id", "svc", "--until", "2026-10-20T12:00:00Z", "--days", "7"]
    )
    io = capsys.readouterr()
    assert (code, seen["now"], seen["window"], seen["service_id"]) == (
        0, datetime(2026, 10, 20, 12, 0, tzinfo=UTC), timedelta(days=7), "svc",
    )  # fmt: skip
    assert '"rebuild_id": "rb-1"' in io.out and seen["rebuild_id"] and f"rebuild_id={seen['rebuild_id']}" in io.err
    assert (
        _run_backfill_script(
            script, monkeypatch, ["--service-id", "svc", "--until", "2026-10-20T12:00:00Z"], complete=False
        )[0]
        == 1
    )

    for bad_argv in (["--service-id", "svc"], ["--service-id", "svc", "--until", "2026-10-20T12:00:00"]):
        with pytest.raises(SystemExit) as exc:
            _run_backfill_script(script, monkeypatch, bad_argv)
        assert exc.value.code == 2

    _, explicit = _run_backfill_script(
        script, monkeypatch, ["--service-id", "svc", "--until", "2026-10-20T12:00:00Z", "--rebuild-id", "abc123"]
    )
    assert explicit["rebuild_id"] == "abc123"


_NET_START = datetime(2026, 9, 15, 0, 0, tzinfo=UTC)
_NET_END = datetime(2026, 9, 15, 1, 0, tzinfo=UTC)
_NET_START_S = "2026-09-15T00:00:00Z"
_NET_END_S = "2026-09-15T01:00:00Z"
_B0 = int(_NET_START.timestamp())
_B1 = int(datetime(2026, 9, 15, 0, 15, tzinfo=UTC).timestamp())
_ASN_NAMES = {7922: "Comcast Cable Communications"}


class RecordingClient:
    def __init__(self, responder):
        self.calls: list[tuple[str, dict]] = []
        self._responder = responder

    def execute(self, sql, params=None):
        self.calls.append((sql, dict(params or {})))
        return self._responder(sql, params or {})

    def matching(self, needle: str) -> list[tuple[str, dict]]:
        return [c for c in self.calls if needle in c[0]]


def _net_service(responder=lambda sql, params: []) -> tuple[HighScaleService, RecordingClient]:
    client = RecordingClient(responder)
    return HighScaleService(service_id="svc", client=client, cursor_secret=b"s", request_watermark=None), client


@pytest.fixture(autouse=True)
def _no_asn_network_lookup():
    with patch(
        "backend.core.fos_client.get_asn_names",
        side_effect=lambda _s, asns: {a: _ASN_NAMES.get(a, f"AS{a}") for a in asns},
    ):
        yield


def test_quality_scatter_filters_and_error_propagation():
    def responder(sql, params):
        if "AS cache_state" in sql:
            return [{"rtt_ms": 20.123, "ttfb_ms": 55.557, "cache_state": "HIT"}, {"rtt_ms": 31.0, "ttfb_ms": 140.0, "cache_state": "UNKNOWN"}]  # fmt: skip
        return []

    service, client = _net_service(responder)
    resp = network_quality(
        service, NetworkQualityRequest(start_time=_NET_START_S, end_time=_NET_END_S), _NET_START_S, _NET_END_S
    )
    assert [(p.rtt_ms, p.ttfb_ms, p.cache) for p in resp.scatter] == [(20.12, 55.56, "HIT"), (31.0, 140.0, "UNKNOWN")]
    ((sql, params),) = client.matching("AS cache_state")
    assert "LIMIT 2000" in sql and "toFloat64OrNull(custom_fields['ttfb']) > 0" in sql
    assert "toFloat64OrNull(custom_fields['tcp_rtt']) > 0" in sql and params["service_id"] == "svc"

    service2, client2 = _net_service(
        lambda sql, p: (
            [{"label": 7922, "rtt_ms": 20.0, "reqs": 10}]
            if "toInt32OrNull(custom_fields['asn']) AS label" in sql
            else []
        )
    )
    req2 = NetworkQualityRequest(
        start_time=_NET_START_S,
        end_time=_NET_END_S,
        filters={"country": FilterSpec(mode="include", values=["US", "CA"])},
    )
    resp2 = network_quality(service2, req2, _NET_START_S, _NET_END_S)
    assert len(client2.calls) == 5
    for q_sql, q_params in client2.calls:
        assert "country IN ({filter_0_0:String}, {filter_0_1:String})" in q_sql
        assert q_params["filter_0_0"] == "US" and q_params["filter_0_1"] == "CA"
    assert resp2.by_asn[0].value == "7922" and resp2.by_asn[0].label == "Comcast Cable Communications (7922)"

    def fail_scatter(sql, p):
        if "AS cache_state" in sql:
            raise RuntimeError("clickhouse down")
        return []

    with pytest.raises(RuntimeError, match="clickhouse down"):
        network_quality(_net_service(fail_scatter)[0], NetworkQualityRequest(), _NET_START_S, _NET_END_S)


def test_pop_health_aggregates_and_default_bounds():
    rows = [
        {"pop": "SJC", "requests": 200, "errors": 10, "p50_rtt_us": 18000.0, "p95_ttfb_ms": 320.5, "cache_hits": 150, "cache_cacheable": 160, "bandwidth_bytes": 4096},
        {"pop": "LHR", "requests": 50, "errors": 0, "p50_rtt_us": None, "p95_ttfb_ms": None, "cache_hits": 0, "cache_cacheable": 0, "bandwidth_bytes": None},
    ]  # fmt: skip
    service, client = _net_service(lambda sql, params: rows)
    sjc, lhr = get_pop_health(service, _NET_START, _NET_END).data
    assert (sjc.pop, sjc.requests, sjc.errors, sjc.error_rate) == ("SJC", 200, 10, 5.0)
    assert (sjc.p50_rtt_us, sjc.p95_ttfb_ms, sjc.cache_hit_rate, sjc.bandwidth_bytes) == (18000.0, 320.5, 93.75, 4096)
    assert (lhr.p50_rtt_us, lhr.p95_ttfb_ms, lhr.cache_hit_rate, lhr.bandwidth_bytes) == (None, None, 0.0, 0)
    assert (sjc.cache_hits, sjc.cache_cacheable, lhr.cache_hits, lhr.cache_cacheable) == (150, 160, 0, 0)
    ((sql, params),) = client.calls
    assert "countIf(toInt32OrZero(custom_fields['status']) >= 500)" in sql
    hit_pred, cacheable_pred = ch_ratio_predicates("hit_ratio", "custom_fields['cache']")
    assert (
        f"countIf({hit_pred}) AS cache_hits, countIf({cacheable_pred}) AS cache_cacheable" in sql
        and params["start"] == _NET_START
        and params["end"] == _NET_END
    )

    s_def, c_def = _net_service()
    get_pop_health(s_def, None, None)
    assert (c_def.calls[0][1]["end"] - c_def.calls[0][1]["start"]).total_seconds() == 86400

    s_naive, c_naive = _net_service()
    get_pop_health(s_naive, datetime(2026, 9, 15, 0, 0), datetime(2026, 9, 15, 1, 0))
    assert c_naive.calls[0][1]["start"].tzinfo is UTC and c_naive.calls[0][1]["end"].tzinfo is UTC


def test_health_threads_filters_map_asn_and_reports_throughput():
    def responder(sql, params):
        if "rtt_jitter_us" in sql and "GROUP BY asn" in sql:
            return [{"asn": 7922, "bucket_ts": _B0, "reqs": 100, "throughput_bps": 1_250_000.4, "rtt_med_us": 20000.0, "rtt_baseline_us": 18000.0, "rtt_congestion_us": 2000.0, "avg_ploss": 0.0, "rtt_jitter_us": 1000.0, "error_pct": 0.0}]  # fmt: skip
        return []

    service, client = _net_service(responder)
    req = NetworkHealthRequest(
        start_time=_NET_START_S,
        end_time=_NET_END_S,
        sections=["summary", "heatmap", "map_buckets"],
        map_asn="7922",
        filters={
            "country": FilterSpec(mode="exclude", values=["CN"]),
            "asn": FilterSpec(mode="include", values=["15169"]),
        },
    )
    resp = network_health(service, req, _NET_START_S, _NET_END_S)
    assert resp.heatmap[0].buckets[0].throughput_bps == 1_250_000.0
    assert resp.heatmap[0].label == resp.leaderboard[0].label == "Comcast Cable Communications (7922)"
    assert len(client.calls) == 5
    for sql, params in client.calls:
        assert "country NOT IN ({filter_0_0:String})" in sql and "15169" not in params.values()
    ((map_sql, map_params),) = client.matching("AS lat")
    assert "toInt32OrNull(custom_fields['asn']) = {map_asn:Int32}" in map_sql and map_params["map_asn"] == 7922
    for needle in ("AS region", "GROUP BY asn, c_speed", "quantile(0.95)"):
        assert "map_asn" not in client.matching(needle)[0][0]


@pytest.mark.no_postgres
def test_health_shielding_analysis_and_section_pruning():
    def responder(sql, params):
        if "INNER JOIN" in sql:
            return [
                {"edge_pop": "DEN", "shield_pop": "IAD", "requests": 400, "p50_ms": 40.0, "p95_ms": 90.0, "p99_ms": 120.0},
                {"edge_pop": "LHR", "shield_pop": "IAD", "requests": 10, "p50_ms": 300.0, "p95_ms": 500.0, "p99_ms": None},
            ]  # fmt: skip
        return []

    service, client = _net_service(responder)
    req = NetworkHealthRequest(
        start_time=_NET_START_S,
        end_time=_NET_END_S,
        sections=["shielding_analysis"],
        filters={"pop": FilterSpec(mode="include", values=["DEN"])},
    )
    pop_coords = {"DEN": (39.86, -104.67), "IAD": (38.94, -77.46), "LHR": (51.47, -0.45)}
    with patch("backend.utils.pop_utils.get_pop_lat_lon_map", return_value=pop_coords):
        resp = network_health(service, req, _NET_START_S, _NET_END_S)

    shield = resp.shielding_analysis
    assert shield is not None and shield.has_data is True
    assert [(r.edge_pop, r.shield_pop, r.requests) for r in shield.rows] == [("DEN", "IAD", 400), ("LHR", "IAD", 10)]
    assert shield.rows[0].p95_ms == 90.0 and shield.rows[1].p99_ms is None and shield.rows[0].distance_km is not None
    assert (shield.total_routes, shield.truncated) == (2, False) and len(client.calls) == 1
    edge_cte, shield_cte = client.calls[0][0].split("INNER JOIN")
    assert "custom_fields[{filter_k0:String}] IN ({filter_0_0:String})" in edge_cte
    assert client.calls[0][1]["filter_k0"] == "pop" and "filter_0_0" not in shield_cte

    for n_val in (0, 1):
        network._SHIELD_ACTIVE_CACHE.clear()
        svc_n, _ = _net_service(lambda sql, p, n=n_val: [{"n": n}] if "SELECT count() AS n" in sql else [])
        r_n = network_health(svc_n, NetworkHealthRequest(sections=["shielding_analysis"]), _NET_START_S, _NET_END_S)
        assert r_n.shielding_analysis.has_data is False and r_n.shielding_analysis.edge_only is None

    svc_eo, eo_client = _net_service()
    with patch("backend.high_scale.network._is_service_edge_only", return_value=True):
        r_eo = network_health(svc_eo, NetworkHealthRequest(sections=["shielding_analysis"]), _NET_START_S, _NET_END_S)
    assert r_eo.shielding_analysis.has_data is False and r_eo.shielding_analysis.edge_only is True
    assert len(eo_client.calls) == 0

    s_core, c_core = _net_service()
    network_health(s_core, NetworkHealthRequest(sections=["map_buckets", "cities"]), _NET_START_S, _NET_END_S)
    assert c_core.calls and not c_core.matching("INNER JOIN")


def test_transport_and_bundle_queries():
    t_row = {
        "total_reqs": 100, "total_bytes": 10, "rtt_p50": 10.0, "rtt_p90": 20.0, "rtt_p95": 30.0, "rtt_p99": 40.0,
        "avg_retrans": None, "avg_ploss_pct": 0.5, "avg_del_rate_mbps": None,
    }  # fmt: skip
    service, client = _net_service(lambda sql, p: [t_row] if "avg_del_rate_mbps" in sql else [])
    with patch("backend.config.active_log_field_ids", return_value=["status", "tcp_rtt", "ploss"]):
        resp = get_transport_metrics(
            service, _NET_START_S, _NET_END_S, {"pop": FilterSpec(mode="include", values=["SJC"])}
        )
    assert (
        resp.missing_fields == ["retrans", "delivery_rate", "transport"]
        and resp.has_transport_data is True
        and len(client.calls) == 2
    )
    for sql, params in client.calls:
        assert "custom_fields[{filter_k0:String}] IN ({filter_0_0:String})" in sql
        assert params["filter_k0"] == "pop" and params["filter_0_0"] == "SJC"

    with patch("backend.config.active_log_field_ids", return_value=["status"]):
        resp_empty = get_transport_metrics(
            _net_service(lambda sql, p: [t_row] if "avg_del_rate_mbps" in sql else [])[0], _NET_START_S, _NET_END_S
        )
    assert resp_empty.has_transport_data is False and resp_empty.missing_fields == [
        "tcp_rtt",
        "retrans",
        "ploss",
        "delivery_rate",
        "transport",
    ]

    def bundle_responder(sql, params):
        if "AS cache_state" in sql:
            return [{"rtt_ms": 10.0, "ttfb_ms": 50.0, "cache_state": "MISS"}]
        if "AS bandwidth_bytes" in sql:
            return [{"pop": "SJC", "requests": 10, "errors": 1, "p50_rtt_us": 1.0, "p95_ttfb_ms": 2.0, "cache_hits": 5, "cache_cacheable": 10, "bandwidth_bytes": 7}]  # fmt: skip
        return []

    b_svc, b_client = _net_service(bundle_responder)
    b_resp = network_bundle(
        b_svc,
        NetworkBundleRequest(
            start_time=_NET_START_S, end_time=_NET_END_S, filters={"country": FilterSpec(mode="include", values=["US"])}
        ),
        _NET_START_S,
        _NET_END_S,
    )
    assert b_resp.pop_health and b_resp.pop_health[0].pop == "SJC" and b_resp.quality.scatter[0].cache == "MISS"
    assert b_resp.transport is not None and b_resp.health is not None
    for _, params in (
        b_client.matching("AS cache_state")
        + b_client.matching("avg_del_rate_mbps")
        + b_client.matching("AS bandwidth_bytes")
    ):
        assert params["filter_0_0"] == "US"

    s_sel, c_sel = _net_service()
    sel_resp = network_bundle(
        s_sel,
        NetworkBundleRequest(start_time=_NET_START_S, end_time=_NET_END_S, sections=["pop_health"]),
        _NET_START_S,
        _NET_END_S,
    )
    assert sel_resp.health is None and sel_resp.quality is None and sel_resp.transport is None
    assert sel_resp.pop_health == [] and len(c_sel.calls) == 1
    obs = sel_resp.component_observations["pop_health"]
    assert (
        obs.response_cache.state == "bypass"
        and obs.section_timings
        and obs.section_timings[0].model_extra["source"] == "fact"
    )


class _FailingClient:
    def __init__(self, marker: str = "") -> None:
        self._marker = marker

    def execute(self, sql, params=None):
        if self._marker in sql:
            raise RuntimeError("clickhouse down")
        return []


def _failing_service(marker: str = "") -> HighScaleService:
    return HighScaleService(service_id="svc", client=_FailingClient(marker), cursor_secret=b"s", request_watermark=None)


@pytest.mark.parametrize(
    ("marker", "call"),
    [
        (
            "",
            lambda s: network_health(
                s,
                NetworkHealthRequest(start_time=_NET_START_S, end_time=_NET_END_S, sections=["heatmap"]),
                _NET_START_S,
                _NET_END_S,
            ),
        ),
        (
            "",
            lambda s: network_quality(
                s, NetworkQualityRequest(start_time=_NET_START_S, end_time=_NET_END_S), _NET_START_S, _NET_END_S
            ),
        ),
        ("", lambda s: get_transport_metrics(s, _NET_START_S, _NET_END_S)),
        (
            "GROUP BY label",
            lambda s: network_quality(
                s, NetworkQualityRequest(start_time=_NET_START_S, end_time=_NET_END_S), _NET_START_S, _NET_END_S
            ),
        ),
        ("proto_clean", lambda s: get_transport_metrics(s, _NET_START_S, _NET_END_S)),
    ],
)
def test_clickhouse_failures_propagate(marker, call) -> None:
    with pytest.raises(RuntimeError, match="clickhouse down"):
        call(_failing_service(marker))


class _Req:
    start_time = _NET_START.isoformat().replace("+00:00", "Z")
    end_time = _NET_END.isoformat().replace("+00:00", "Z")
    bucket_seconds = 300
    top_n = 30
    region_country = "US"


class _NetHealthFakeClient:
    def execute(self, sql, params=None):
        if "INNER JOIN" in sql:
            return []
        if "rtt_jitter_us" in sql and "GROUP BY asn" in sql:
            return [
                {"asn": 7922, "bucket_ts": _B0, "reqs": 100, "rtt_med_us": 20000.0, "rtt_baseline_us": 18000.0, "rtt_congestion_us": 2000.0, "avg_ploss": 0.0, "rtt_jitter_us": 1000.0, "error_pct": 0.0},
                {"asn": 7922, "bucket_ts": _B1, "reqs": 80, "rtt_med_us": 21000.0, "rtt_baseline_us": 18500.0, "rtt_congestion_us": 2500.0, "avg_ploss": 0.0, "rtt_jitter_us": 1200.0, "error_pct": 0.0},
                {"asn": 15169, "bucket_ts": _B0, "reqs": 60, "rtt_med_us": 90000.0, "rtt_baseline_us": 30000.0, "rtt_congestion_us": 150000.0, "avg_ploss": 0.03, "rtt_jitter_us": 80000.0, "error_pct": 8.0},
            ]  # fmt: skip
        if "AS lat" in sql:
            return [
                {"country": "US", "city": "san jose", "lat": 37.33, "lon": -121.89, "metro": "807", "bucket_ts": _B0, "rtt_med_us": 20000.0, "avg_ploss": 0.0, "error_pct": 0.0, "reqs": 100},
                {"country": "US", "city": "boston", "lat": 42.36, "lon": -71.06, "metro": "506", "bucket_ts": _B1, "rtt_med_us": 90000.0, "avg_ploss": 0.03, "error_pct": 8.0, "reqs": 60},
            ]  # fmt: skip
        if "AS region" in sql:
            return [
                {"country": "US", "city": "san jose", "region": "California", "metro": "807", "avg_ploss": 0.0, "error_pct": 0.0, "total_reqs": 100},
                {"country": "US", "city": "boston", "region": "Massachusetts", "metro": "506", "avg_ploss": 0.03, "error_pct": 8.0, "total_reqs": 60},
            ]  # fmt: skip
        if "GROUP BY asn, c_speed" in sql:
            return [
                {"asn": 7922, "c_speed": "fast", "cnt": 150},
                {"asn": 7922, "c_speed": "medium", "cnt": 30},
                {"asn": 15169, "c_speed": "slow", "cnt": 60},
            ]
        if "quantile(0.95)" in sql:
            return [{"asn": 7922, "p95": 40000.0, "p99": 60000.0}, {"asn": 15169, "p95": 180000.0, "p99": 260000.0}]
        if "AS label" in sql:
            return [{"value": "US", "label": "US", "rtt_ms": 21.0, "reqs": 160}]
        return []


def _health_service() -> HighScaleService:
    return HighScaleService(
        service_id="svc", client=_NetHealthFakeClient(), cursor_secret=b"secret", request_watermark=None
    )


def test_network_health_and_quality_full_clickhouse_payload():
    svc = _health_service()
    resp = network_health(svc, _Req(), _Req.start_time, _Req.end_time)
    assert resp.buckets and len(resp.buckets) == 12 and resp.heatmap
    assert resp.heatmap[0].buckets and resp.heatmap[0].asn == 7922 and resp.leaderboard
    lead = {row.asn: row for row in resp.leaderboard}
    assert lead[7922].health_score_now is not None and lead[15169].health_score_now < lead[7922].health_score_now
    assert lead[7922].p95_rtt_us == 40000.0 and lead[7922].c_speed_mix
    assert resp.map_buckets and resp.cities and any(c.name for c in resp.cities) and resp.metro_leaderboard
    assert resp.summary is not None and resp.summary.global_health_score != 100.0
    assert resp.summary.total_reqs == 240 and resp.summary.worst_asn is not None

    q_resp = network_quality(svc, _Req(), _Req.start_time, _Req.end_time)
    assert q_resp.by_region and q_resp.by_country and q_resp.by_region[0].rtt_ms > 0


def _real_ch_net_service(service_id: str, responder) -> tuple[HighScaleService, RecordingClient]:
    client = RecordingClient(responder)
    client._http = SimpleNamespace(_transport=SimpleNamespace())
    return HighScaleService(
        service_id=service_id, client=client, cursor_secret=b"secret", request_watermark=None
    ), client


def test_network_health_real_ch_uses_rollups_subminute_sampling_and_fast_shielding(monkeypatch):
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_s, end_s = "2026-09-14T00:00:00Z", "2026-09-15T00:00:00Z"

    def responder(sql, params):
        if "FROM request_aggregates" in sql:
            return [{"asn": 7922, "cnt": 3000}]
        if "FROM network_minute_dimensions" in sql and "/* network:v2_coverage */" not in sql:
            return [
                {
                    "asn": 7922,
                    "c_speed": "fast",
                    "cnt": 2500,
                    "p95_sum": 40000.0 * 2500,
                    "p95_w": 2500,
                    "p99_sum": 60000.0 * 2500,
                    "p99_w": 2500,
                },
                {
                    "asn": 7922,
                    "c_speed": "medium",
                    "cnt": 500,
                    "p95_sum": 44000.0 * 500,
                    "p95_w": 500,
                    "p99_sum": 66000.0 * 500,
                    "p99_w": 500,
                },
            ]
        if "AS throughput_bps" in sql:
            return [
                {
                    "asn": 7922,
                    "bucket_ts": int(datetime(2026, 9, 14, 0, 0, tzinfo=UTC).timestamp()),
                    "reqs": 100,
                    "throughput_bps": 1_500_000.0,
                    "rtt_med_us": 20000.0,
                    "rtt_p95_us": (40000.0 * 2500 + 44000.0 * 500) / 3000,
                    "rtt_p99_us": (60000.0 * 2500 + 66000.0 * 500) / 3000,
                    "rtt_baseline_us": 18000.0,
                    "rtt_congestion_us": 2000.0,
                    "avg_ploss": 0.0,
                    "rtt_jitter_us": 1000.0,
                    "error_pct": 0.0,
                    "speed_map": {"fast": 250, "medium": 50},
                }
            ]
        if "AS lat" in sql:
            return [
                {
                    "country": "US",
                    "city": "san jose",
                    "region": "California",
                    "metro": "807",
                    "bucket_ts": int(datetime(2026, 9, 14, 0, 0, tzinfo=UTC).timestamp()),
                    "lat": "37.33",
                    "lon": "-121.89",
                    "rtt_med_us": 20000.0,
                    "avg_ploss": 0.0,
                    "error_pct": 0.0,
                    "reqs": 100,
                }
            ]
        if "SELECT count() AS n" in sql:
            return [{"n": 10001}]
        if "INNER JOIN" in sql:
            return [
                {
                    "edge_pop": "DEN",
                    "shield_pop": "IAD",
                    "requests": 50,
                    "p50_ms": 40.0,
                    "p95_ms": 90.0,
                    "p99_ms": 120.0,
                }
            ]
        return []

    svc, client = _real_ch_net_service("svc-realch-24h", responder)
    req = NetworkHealthRequest(start_time=start_s, end_time=end_s, bucket_seconds=300, top_n=30)
    resp = network_health(svc, req, start_s, end_s)

    assert resp.summary is not None and resp.summary.total_reqs == 2000
    assert resp.heatmap[0].buckets[0].reqs == 2000
    assert resp.cities[0].lat == 37.33 and resp.cities[0].lon == -121.89
    assert resp.leaderboard[0].c_speed_mix == {"fast": 0.833, "medium": 0.167}
    assert resp.leaderboard[0].p95_rtt_us == pytest.approx((40000.0 * 2500 + 44000.0 * 500) / 3000)
    assert resp.leaderboard[0].p99_rtt_us == pytest.approx((60000.0 * 2500 + 66000.0 * 500) / 3000)

    assert not [c for c in client.matching("FROM network_minute_dimensions") if "/* network:v2_coverage */" not in c[0]]
    assert client.matching("sumMapIf(")

    # Heatmap uses two-stage TDigest state+merge + the hit-outcome predicate, and single-modulo line_ordinal sampling for >24 buckets.
    ((heatmap_sql, _),) = client.matching("AS throughput_bps")
    assert "line_ordinal % 20 = 0" in heatmap_sql
    assert "event_timestamp >= toDateTime(" not in heatmap_sql
    assert ") % 20 = 0" not in heatmap_sql
    assert "toMinute" not in heatmap_sql and "toSecond" not in heatmap_sql
    assert "quantileTDigestState(0.5)(" in heatmap_sql
    assert "quantileTDigestMergeIf(0.5)(tp_st, _iw = 0) AS throughput_bps" in heatmap_sql
    assert "quantilesTDigestState(0.1, 0.5, 0.95, 0.99)(_rtt) AS rtt_st" in heatmap_sql
    assert "quantilesTDigestMerge(0.1, 0.5, 0.95, 0.99)(rtt_st) AS rtt_quants" in heatmap_sql
    hit_outcome = ch_outcome_in("custom_fields['cache']", "hit")
    assert f"if({hit_outcome} AND _elapsed > 0" in heatmap_sql

    ((map_sql, _),) = client.matching("AS lat")
    assert "anyIf(custom_fields['lat'], custom_fields['lat'] != '') AS lat" in map_sql

    # Shielding uses PREWHERE + padded PK time-window sampling + single-pass quantilesTDigest.
    ((shield_sql, _),) = client.matching("INNER JOIN")
    assert "PREWHERE" in shield_sql
    assert "event_timestamp >= toDateTime(" in shield_sql
    assert "cityHash64" not in shield_sql
    assert "count() * 20 AS requests" in shield_sql
    assert "quantilesTDigest(0.50, 0.95, 0.99)" in shield_sql
    assert resp.shielding_analysis is not None and resp.shielding_analysis.rows[0].requests == 50


def test_network_health_real_ch_uses_exact_shielding_when_window_has_few_shield_rows(monkeypatch):
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_s, end_s = "2026-09-14T00:00:00Z", "2026-09-15T00:00:00Z"

    def responder(sql, params):
        if "SELECT count() AS n" in sql:
            return [{"n": 18}]
        if "INNER JOIN" in sql:
            return [
                {
                    "edge_pop": "CHI",
                    "shield_pop": "IAD",
                    "requests": 14,
                    "p50_ms": 23.0,
                    "p95_ms": 120.0,
                    "p99_ms": 121.8,
                }
            ]
        return []

    svc, client = _real_ch_net_service("svc-realch-sparse-sh", responder)
    req = NetworkHealthRequest(
        start_time=start_s,
        end_time=end_s,
        sections=["shielding_analysis"],
    )
    resp = network_health(svc, req, start_s, end_s)

    ((shield_sql, _),) = client.matching("INNER JOIN")
    assert "cityHash64" not in shield_sql
    assert "count() * 1 AS requests" in shield_sql
    assert resp.shielding_analysis is not None
    assert resp.shielding_analysis.has_data is True
    assert resp.shielding_analysis.rows[0].edge_pop == "CHI"
    assert resp.shielding_analysis.rows[0].shield_pop == "IAD"
    assert resp.shielding_analysis.rows[0].requests == 14


def test_network_health_real_ch_falls_back_when_network_rollup_empty(monkeypatch):
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_s, end_s = "2026-09-14T23:00:00Z", "2026-09-15T00:00:00Z"

    def responder(sql, params):
        if "FROM request_aggregates" in sql:
            return [{"asn": 7922, "cnt": 1000}]
        if "AS throughput_bps" in sql:
            return [
                {
                    "asn": 7922,
                    "bucket_ts": int(datetime(2026, 9, 14, 23, 0, tzinfo=UTC).timestamp()),
                    "reqs": 200,
                    "throughput_bps": 1_000_000.0,
                    "rtt_med_us": 20000.0,
                    "rtt_p95_us": 45000.0,
                    "rtt_p99_us": 70000.0,
                    "rtt_baseline_us": 18000.0,
                    "rtt_congestion_us": 2000.0,
                    "avg_ploss": 0.0,
                    "rtt_jitter_us": 1000.0,
                    "error_pct": 0.0,
                    "speed_map": {"fast": 100},
                }
            ]
        return []

    svc, client = _real_ch_net_service("svc-realch-fallback", responder)
    req = NetworkHealthRequest(start_time=start_s, end_time=end_s, bucket_seconds=300, top_n=30)
    resp = network_health(svc, req, start_s, end_s)

    assert not [c for c in client.matching("FROM network_minute_dimensions") if "/* network:v2_coverage */" not in c[0]]
    assert client.matching("sumMapIf(")
    assert resp.leaderboard[0].p95_rtt_us == 45000.0
    assert resp.leaderboard[0].c_speed_mix == {"fast": 1.0}


_WINDOW = ("2026-09-15T00:00:00Z", "2026-09-16T00:00:00Z")


class FakeClient:
    def execute(self, sql, params=None):
        if "AS chart_bucket" in sql:
            return [{"chart_bucket": "2026-09-15 19:00:00", "value": 12}]
        if "AS bucket_start" in sql or "SELECT bucket_start" in sql:
            return [{"bucket_start": "2026-09-15 19:00:00", "value": 12}]
        if "AS v, count() AS c" in sql:
            return [{"v": "/synthetic", "c": 12}]
        if "count() AS c FROM request_facts" in sql:
            return [{"c": 12}]
        if "hs_dashboard:header_metrics:all" in sql:
            rows_map = {"request": (12, 0), "rum_vitals": (8, 1), "rum_errors": (2, 2)}
            return [
                {
                    "domain": domain,
                    "part": "all",
                    "total_rows": total,
                    "earliest_log_at": datetime(2026, 9, 15, 18, min_off, tzinfo=UTC),
                    "latest_log_at": datetime(2026, 9, 15, 19, min_off, tzinfo=UTC),
                }
                for domain, (total, min_off) in rows_map.items()
            ]
        if "max(event_timestamp)" in sql:
            domain = (params or {}).get("domain_0")
            rows_map = {"request": (12, 0), "rum_vitals": (8, 1), "rum_errors": (2, 2)}
            total, min_off = rows_map[domain]
            return [
                {
                    "domain": domain,
                    "part": "all",
                    "total_rows": total,
                    "earliest_log_at": datetime(2026, 9, 15, 18, min_off, tzinfo=UTC),
                    "latest_log_at": datetime(2026, 9, 15, 19, min_off, tzinfo=UTC),
                }
            ]
        return [{"value": "/synthetic", "aggregate_count": 12, "total_count": 12}]


class _RecordingClient(FakeClient):
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    def execute(self, sql, params=None):
        self.calls.append((sql, params or {}))
        return super().execute(sql, params)


def _default_watermark() -> ServingWatermark:
    return ServingWatermark(
        service_id="svc",
        domain="request",
        owner_epoch=1,
        coverage_start=datetime(2026, 9, 15, tzinfo=UTC),
        coverage_end=datetime(2026, 9, 16, tzinfo=UTC),
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=None,
        exact=True,
    )


def _service_with_watermark(client: Any = None, watermark: Any = None) -> HighScaleService:
    return HighScaleService(
        service_id="svc",
        client=client or FakeClient(),
        cursor_secret=b"secret",
        request_watermark=_default_watermark() if watermark is None else watermark,
    )


def _recording_service() -> tuple[HighScaleService, _RecordingClient]:
    client = _RecordingClient()
    return _service_with_watermark(client=client), client


def test_high_scale_dashboard_aggregates_and_extents():
    service = _service_with_watermark()
    response = aggregates(service, AggregatesRequest(fields=["url", "country"]), *_WINDOW)
    assert response.total_rows == 12 and response.data["url"].total == 12 and response.map_data
    assert response.time_series[0].value == 12 and response.time_series[0].time == "2026-09-15T19:00:00Z"
    assert response.earliest_log_at == "2026-09-15T00:00:00+00:00"
    assert response.latest_log_at == "2026-09-16T00:00:00+00:00"

    flt_resp = aggregates(
        service,
        AggregatesRequest(
            filters={"host": {"mode": "include", "values": ["example.com"]}},
            chart_interval="1 minute",
            chart_metric="requests",
        ),
        *_WINDOW,
    )
    assert flt_resp.time_series[0].value == 12 and flt_resp.time_series[0].time == "2026-09-15T19:00:00Z"
    assert flt_resp.earliest_log_at == "2026-09-15T00:00:00+00:00"
    assert flt_resp.latest_log_at == "2026-09-16T00:00:00+00:00"

    dims_resp = aggregates(service, AggregatesRequest(fields=["host", "method", "status", "cache", "ua"]), *_WINDOW)
    assert set(dims_resp.data) == {"host", "method", "status", "cache", "ua"}
    assert all(field.total == 12 for field in dims_resp.data.values())


@pytest.mark.parametrize("filters", [{}, {"country": {"mode": "include", "values": ["US"]}}])
def test_high_scale_dashboard_empty_card_selection_preserves_core_panels(filters):
    response = aggregates(_service_with_watermark(), AggregatesRequest(fields=[], filters=filters), *_WINDOW)
    assert response.data == {}
    assert response.total_rows == 12
    assert response.map_data
    assert response.time_series[0].value == 12


def test_high_scale_header_metrics_and_clickhouse_failure_propagation():
    metrics = header_metrics(_service_with_watermark())
    assert metrics["request"] == {
        "earliest_log_at": "2026-09-15T18:00:00+00:00",
        "latest_log_at": "2026-09-15T19:00:00+00:00",
        "total_rows": 12,
        "last_sync_at": None,
    }
    assert metrics["rum"] == {
        "earliest_log_at": "2026-09-15T18:01:00+00:00",
        "latest_log_at": "2026-09-15T19:02:00+00:00",
        "total_rows": 10,
        "last_sync_at": None,
    }
    assert (
        metrics["earliest_log_at"] == "2026-09-15T18:00:00+00:00"
        and metrics["latest_log_at"] == "2026-09-15T19:00:00+00:00"
    )
    assert metrics["local_rows"] == 22

    class _SpaceTimestampClient:
        def execute(self, sql, params=None):
            return [
                {
                    "domain": domain,
                    "part": "all",
                    "total_rows": total,
                    "earliest_log_at": "2026-09-15 18:00:00.000",
                    "latest_log_at": "2026-09-15 19:00:00.000",
                }
                for domain, total in (("request", 5), ("rum_vitals", 0), ("rum_errors", 1))
            ]

    str_metrics = header_metrics(
        HighScaleService(service_id="svc", client=_SpaceTimestampClient(), cursor_secret=b"s", request_watermark=None)
    )
    assert str_metrics["earliest_log_at"] == "2026-09-15T18:00:00+00:00"
    assert str_metrics["latest_log_at"] == "2026-09-15T19:00:00+00:00"
    assert str_metrics["request"]["latest_log_at"] == "2026-09-15T19:00:00+00:00"

    class _Failing:
        def execute(self, sql, params=None):
            if "rum_error_aggregates" in sql:
                raise RuntimeError("clickhouse down")
            return []

    with pytest.raises(RuntimeError, match="clickhouse down"):
        header_metrics(
            HighScaleService(service_id="svc", client=_Failing(), cursor_secret=b"s", request_watermark=None)
        )


def test_high_scale_dashboard_reuses_request_watermark_once_per_bundle():
    calls = {"count": 0}

    def request_watermark():
        calls["count"] += 1
        return _default_watermark()

    service = _service_with_watermark(watermark=request_watermark)
    response = aggregates(service, AggregatesRequest(fields=["url", "country", "host"]), *_WINDOW)
    assert response.total_rows == 12 and calls["count"] == 1


def test_high_scale_time_series_intervals_and_end_minute_fence():
    service, client = _recording_service()
    aggregates(service, AggregatesRequest(fields=["url"]), "2026-09-15T00:00:00Z", "2026-09-15T19:00:00Z")
    ts_queries = [s for s, _ in client.calls if "FROM request_aggregates" in s]
    assert ts_queries and any("bucket_start < {end:DateTime64(3)}" in q for q in ts_queries)

    client.calls.clear()
    resp_1s = aggregates(
        service,
        AggregatesRequest(fields=["url"], chart_interval="1 second"),
        "2026-09-15T00:00:00Z",
        "2026-09-15T01:00:00Z",
    )
    assert any("toStartOfSecond(event_timestamp)" in s for s, _ in client.calls)
    assert not any("FROM request_aggregates" in s for s, _ in client.calls)
    assert resp_1s.interval == "1 second"

    resp_1s_24h = aggregates(service, AggregatesRequest(fields=["url"], chart_interval="1 second"), *_WINDOW)
    assert resp_1s_24h.interval == "1 hour"


@pytest.mark.parametrize(
    ("interval", "seconds"), [("1 minute", 60), ("5 minutes", 300), ("1 hour", 3600), ("1 day", 86400)]
)
def test_high_scale_time_series_groups_by_returned_interval(interval: str, seconds: int) -> None:
    service, client = _recording_service()
    response = aggregates(service, AggregatesRequest(fields=["url"], chart_interval=interval), *_WINDOW)
    query, params = next(
        (sql, p) for sql, p in client.calls if "FROM request_aggregates" in sql and "AS chart_bucket" in sql
    )
    assert "toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND)" in query
    assert "GROUP BY chart_bucket ORDER BY chart_bucket" in query
    assert params["bucket_seconds"] == seconds and response.interval == interval and response.time_series[0].value == 12


@pytest.mark.parametrize("filtered", [False, True])
def test_dashboard_attributes_projection_and_fact_dispatch_and_reuses_historical_cache(monkeypatch, filtered):
    from backend.core.request_telemetry import current_clickhouse_scope

    service, client = _recording_service()
    scopes = []
    execute = client.execute
    monkeypatch.setattr(
        client, "execute", lambda sql, params=None: (scopes.append(current_clickhouse_scope()), execute(sql, params))[1]
    )
    req = AggregatesRequest(
        fields=["url"], filters={"host": {"mode": "include", "values": ["example.com"]}} if filtered else {}
    )
    response = aggregates(service, req, *_WINDOW)
    assert scopes and len(scopes) == len(client.calls)
    assert all(s["service_id"] == "svc" and s["source"] == ("fact" if filtered else "projection") for s in scopes)
    assert all(s["section_id"] in {row["section_id"] for row in response.section_timings} for s in scopes)

    calls_before = len(client.calls)
    hit = aggregates(service, req, *_WINDOW)
    assert hit.response_cache.state == "hit" and len(client.calls) == calls_before
    assert hit.section_timings == response.section_timings


@pytest.mark.parametrize(
    ("start_time", "end_time"),
    [
        ("2026-09-15T00:00:17Z", "2026-09-16T00:00:00Z"),
        ("2026-09-15T00:00:00Z", "2026-09-16T00:00:17Z"),
        ("2026-09-15T00:00:00.001Z", "2026-09-16T00:00:00Z"),
        ("2026-09-15T00:00:00Z", "2026-09-16T00:00:00.001Z"),
    ],
)
def test_unfiltered_subminute_windows_use_scoped_facts(start_time: str, end_time: str) -> None:
    service, client = _recording_service()
    response = aggregates(service, AggregatesRequest(fields=["url", "country"]), start_time, end_time)
    start, end = datetime.fromisoformat(start_time), datetime.fromisoformat(end_time)
    assert client.calls
    for sql, params in client.calls:
        assert "FROM request_facts" in sql
        assert "high_scale_batch_publications FINAL" not in sql
        assert "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in sql
        assert (
            "event_timestamp >= {start:DateTime64(3)}" in sql and "event_timestamp < {end_upper:DateTime64(3)}" in sql
        )
        assert params["service_id"] == "svc" and params["start"] == start and params["end_upper"] == end
    assert all(row["source"] == "fact" for row in response.section_timings if row["activity"] != "overhead")


def test_filtered_aggregates_translation_fence_and_unsupported_fields():
    service, client = _recording_service()
    aggregates(
        service,
        AggregatesRequest(
            fields=["url"],
            filters={"country": {"mode": "include", "values": ["US"]}, "pop": {"mode": "exclude", "values": ["SJC"]}},
        ),
        *_WINDOW,
    )
    facts = [(sql, params) for sql, params in client.calls if "FROM request_facts" in sql]
    assert facts
    for sql, params in facts:
        assert (
            "country IN ({flt_0_0:String})" in sql and "custom_fields[{flt_k1:String}] NOT IN ({flt_1_0:String})" in sql
        )
        assert "high_scale_batch_publications FINAL" not in sql and "domain='request'" in sql
        assert "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in sql
        assert params["flt_0_0"] == "US" and params["flt_1_0"] == "SJC"

    client.calls.clear()
    aggregates(
        service, AggregatesRequest(fields=["url"], filters={"rid": {"mode": "include", "values": ["abc"]}}), *_WINDOW
    )
    assert any(params.get("flt_k0") == "rid" for _, params in client.calls)

    with pytest.raises(ValueError, match="do not support filtering"):
        aggregates(
            service, AggregatesRequest(filters={"_bot_name": {"mode": "include", "values": ["googlebot"]}}), *_WINDOW
        )


@pytest.mark.parametrize("failing", ["AS v, count() AS c", "count() AS c FROM request_facts", "AS bucket_start"])
def test_filtered_aggregate_failures_propagate_instead_of_rendering_empty_cards(failing):
    class Failing(FakeClient):
        def execute(self, sql, params=None):
            if failing in sql:
                raise RuntimeError("clickhouse unavailable")
            return super().execute(sql, params)

    service = _service_with_watermark(client=Failing())
    with pytest.raises(RuntimeError, match="unavailable"):
        aggregates(
            service,
            AggregatesRequest(fields=["url"], filters={"host": {"mode": "include", "values": ["example.com"]}}),
            *_WINDOW,
        )


def test_panel_flags_and_sections_selector():
    service, client = _recording_service()
    r_no_ts = aggregates(service, AggregatesRequest(fields=["url"], include_time_series=False), *_WINDOW)
    assert r_no_ts.time_series == [] and all("AS chart_bucket" not in sql for sql, _ in client.calls)

    client.calls.clear()
    r_no_map = aggregates(
        service, AggregatesRequest(fields=["url"], include_map_data=False, include_time_series=False), *_WINDOW
    )
    assert r_no_map.map_data == [] and not any(p.get("dimension") == "country" for _, p in client.calls)

    r_map_default = aggregates(service, AggregatesRequest(fields=["url"]), *_WINDOW)
    assert r_map_default.map_data and "country" not in r_map_default.data

    topten = aggregates(service, AggregatesRequest(fields=["url"], sections=["topten"]), *_WINDOW)
    assert topten.data and topten.time_series == [] and topten.map_data == []

    core = aggregates(service, AggregatesRequest(fields=["url"], sections=["core"]), *_WINDOW)
    assert core.data == {} and core.time_series and core.map_data


def test_bundle_top_bots_and_section_gating(monkeypatch):
    seen: list[tuple] = []

    def fake_top_bots(service, req, start_time, end_time):
        seen.append((service.service_id, start_time, end_time))
        return SecurityTopBotsResponse.with_telemetry(
            bots=[],
            ngwaf_bots=[
                {
                    "id": "googlebot",
                    "name": "Googlebot",
                    "category": "search",
                    "request_count": 5,
                    "verified_count": 5,
                    "impersonator_count": 0,
                    "unverified_count": 0,
                    "verification_coverage": 1.0,
                    "pending_count": 0,
                }
            ],
        )

    monkeypatch.setattr(hs_security, "top_bots", fake_top_bots)
    service, client = _recording_service()
    result = bundle(service, AggregatesRequest(fields=["url"]), *_WINDOW)
    assert (
        seen == [("svc", *_WINDOW)] and result["top_bots"].ngwaf_bots[0].id == "googlebot" and result["aggregates"].data
    )

    monkeypatch.setattr(hs_security, "top_bots", lambda *a, **k: pytest.fail("bots were not requested"))
    core_only = bundle(service, AggregatesRequest(fields=["url"], sections=["core"]), *_WINDOW)
    assert core_only["top_bots"] is None and core_only["aggregates"] is not None

    monkeypatch.setattr(
        hs_security, "top_bots", lambda *a, **k: SecurityTopBotsResponse.with_telemetry(bots=[], ngwaf_bots=[])
    )
    client.calls.clear()
    bots_only = bundle(service, AggregatesRequest(sections=["bots"]), *_WINDOW)
    assert bots_only["aggregates"] is None and bots_only["top_bots"] is not None and client.calls == []


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("agg_state", "bot_state", "expected"),
    [
        ("hit", "hit", "hit"),
        ("miss", "hit", "miss"),
        ("hit", "miss", "miss"),
        ("miss", "miss", "miss"),
        ("bypass", "hit", "bypass"),
        ("hit", "bypass", "bypass"),
        ("bypass", "miss", "bypass"),
    ],
)
def test_bundle_response_cache_state_distinguishes_hit_miss_and_bypass(monkeypatch, agg_state, bot_state, expected):
    from backend.high_scale import dashboard as hs_dashboard
    from backend.models.analytics import AggregatesResponse
    from backend.models.common import ResponseCacheObservation

    def fake_agg(*_a, **_k):
        return AggregatesResponse.with_telemetry(
            data={},
            time_series=[],
            map_data=[],
            where_clause="test",
            interval="1 hour",
            metric="requests",
            total_rows=0,
            total_rows_total=0,
            is_cached=agg_state == "hit",
            response_cache=ResponseCacheObservation(state=agg_state, prewarmer=False),
        )

    def fake_bots(*_a, **_k):
        return SecurityTopBotsResponse.with_telemetry(
            bots=[],
            ngwaf_bots=[],
            is_cached=bot_state == "hit",
            response_cache=ResponseCacheObservation(state=bot_state, prewarmer=False),
        )

    monkeypatch.setattr(hs_dashboard, "aggregates", fake_agg)
    monkeypatch.setattr(hs_security, "top_bots", fake_bots)
    service, _ = _recording_service()
    result = bundle(service, AggregatesRequest(fields=["url"]), *_WINDOW)
    assert result["_response_cache"]["state"] == expected
    assert result["is_cached"] is (expected == "hit")


class _OriginClient:
    def __init__(self, legacy_rows: int = 0) -> None:
        self.calls: list[tuple[str, dict]] = []
        self.legacy_rows = legacy_rows

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        return [{"captured": ALL_CAPTURED, **row} for row in self._rows(sql, params)]

    def _rows(self, sql: str, params: dict | None = None) -> list[dict]:
        self.calls.append((sql, params or {}))
        if "origin:legacy_requests" in sql:
            return []
        if "origin:semantic_versions" in sql:
            return [{"legacy_rows": self.legacy_rows}]
        legacy = {"legacy_rows": self.legacy_rows}
        if "origin:summary" in sql:
            return [
                {
                    **legacy,
                    "requests": 10,
                    "misses": 6,
                    "passes": 2,
                    "origin_5xx": 1,
                    "status_count": 10,
                    "latency_q": [1000.0, 1500.0, 2500.0, 3000.0],
                    "latency_n": 10,
                    "ttlb_q": [2000.0, 4000.0],
                    "ttlb_n": 10,
                    "overhead_q": [500.0],
                    "overhead_n": 10,
                    "bytes_q": [128.0],
                    "bytes_n": 10,
                }
            ]
        if "origin:timeseries" in sql:
            return [{**legacy, "time": "2026-09-14 10:00:00", "miss_count": 6, "value_q": [2500.0], "value_n": 6}]
        if "origin:slow_urls" in sql:
            return [{**legacy, "value": "/slow", "requests": 5, "latency_q": [1000.0, 2500.0, 3000.0], "latency_n": 5}]
        if "origin:status_codes" in sql:
            return [{**legacy, "value": "503", "requests": 2, "total_requests": 10}]
        if "origin:path_breakdown" in sql:
            return [{**legacy, "value": "false", "requests": 4, "latency_q": [1200.0, 2400.0], "latency_n": 4}]
        if "origin:pop_latency" in sql:
            return [
                {**legacy, "value": "SJC", "requests": 4, "latency_q": [1000.0, 1000.0], "latency_n": 4},
                {**legacy, "value": "IAD", "requests": 3, "latency_q": [1200.0, 2000.0], "latency_n": 3},
                {**legacy, "value": "LAX", "requests": 3, "latency_q": [1500.0, 5000.0], "latency_n": 3},
            ]
        if "origin:ip_health" in sql:
            return [
                {
                    **legacy,
                    "value": "203.0.113.1",
                    "requests": 7,
                    "origin_5xx": 1,
                    "latency_q": [1000.0, 3000.0],
                    "latency_n": 7,
                }
            ]
        raise AssertionError(sql)


class _OriginFactsClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        return [{"captured": ALL_CAPTURED, **row} for row in self._rows(sql, params)]

    def _rows(self, sql: str, params: dict | None = None) -> list[dict]:
        self.calls.append((sql, params or {}))
        if "origin:facts_summary" in sql:
            return [
                {
                    "requests": 10,
                    "misses": 6,
                    "passes": 2,
                    "origin_5xx": 1,
                    "status_count": 10,
                    "latency_q": [1000.0, 1500.0, 2500.0, 3000.0],
                    "ttlb_n": 10,
                    "ttlb_q": [2000.0, 4000.0],
                    "overhead_n": 10,
                    "overhead_q": 500.0,
                    "bytes_n": 10,
                    "bytes_q": 128.0,
                }
            ]
        if "origin:facts_slow_urls" in sql:
            return [{"value": "/slow", "requests": 5, "latency_q": [1000.0, 2500.0, 3000.0]}]
        if "origin:facts_status_codes" in sql:
            return [{"value": 503, "requests": 2}, {"value": 200, "requests": 8}]
        if "origin:facts_pop_latency" in sql:
            return [{"value": "SJC", "requests": 4, "origin_5xx": 0, "latency_n": 4, "latency_q": [1000.0, 2000.0]}]
        raise AssertionError(sql)


def _origin_request(**overrides):
    return SimpleNamespace(
        **{
            "filters": {},
            "bucket_minutes": 5,
            "split_by_leg": False,
            "timeseries_metric": "ttfb",
            "timeseries_percentile": "p95",
            "slow_urls_limit": 20,
            "slow_urls_min_requests": 1,
            "ip_health_limit": 30,
            "pop_latency_limit": 30,
            **overrides,
        }
    )


_ALL_ORIGIN_SECTIONS = {
    "summary",
    "timeseries",
    "slow_urls",
    "status_codes",
    "path_breakdown",
    "pop_latency",
    "ip_health",
}


@pytest.mark.no_postgres
@pytest.mark.parametrize("filtered", [True, False])
def test_mixed_origin_history_does_not_report_captured_subset(filtered: bool) -> None:
    base = _OriginFactsClient() if filtered else _OriginClient()

    def execute(sql: str, params: dict | None = None) -> list[dict]:
        rows = base.execute(sql, params)
        return [{**row, "captured": 0} for row in rows]

    service = SimpleNamespace(service_id="svc", client=SimpleNamespace(execute=execute))
    filters = {"country": FilterSpec(mode="include", values=["US"])} if filtered else {}
    result = origin_aggregates(service, _origin_request(filters=filters), None, None, sections={"summary", "slow_urls"})
    assert result["summary"]["has_data"] is False
    assert result["summary"]["ottfb_p95_ms"] is None and result["summary"]["ottlb_p95_ms"] is None
    assert not result["slow_urls"]["rows"]
    assert len(base.calls) == (2 if filtered else 3)


@pytest.mark.no_postgres
@pytest.mark.parametrize("sections", [{"slow_urls"}, _ALL_ORIGIN_SECTIONS])
def test_legacy_request_without_any_origin_projection_suppresses_window(sections: set[str]) -> None:
    class LegacyGap(_OriginClient):
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            rows = super().execute(sql, params)
            if "origin:legacy_requests" in sql:
                return [{"legacy": 1}]
            return rows

    client = LegacyGap()
    service = SimpleNamespace(service_id="svc", client=client)
    result = origin_aggregates(
        service, _origin_request(), "2026-09-14T10:00:00Z", "2026-09-14T11:00:00Z", sections=sections
    )
    assert not result["has_data"] and not result["slow_urls"]["rows"]
    assert all(not result[section]["has_data"] for section in sections)
    if "summary" in sections:
        assert result["summary"]["ottfb_p95_ms"] is None and result["summary"]["total_misses"] is None
    ((sql, params),) = [call for call in client.calls if "origin:legacy_requests" in call[0]]
    assert "capture_v1 = 0" in sql and "LIMIT 1" in sql and "custom_fields" not in sql
    assert "domain='request'" in sql and "publication_state='visible'" in sql
    assert params["service_id"] == "svc"
    assert params["start"] == datetime(2026, 9, 14, 10, tzinfo=UTC)
    assert params["end"] == datetime(2026, 9, 14, 11, tzinfo=UTC)


@pytest.mark.no_postgres
def test_shapes_all_origin_sections_from_bounded_projection_queries() -> None:
    client = _OriginClient()
    service = SimpleNamespace(service_id="svc", client=client)
    result = origin_aggregates(
        service, _origin_request(), "2026-09-14T10:00:00Z", "2026-09-14T11:00:00Z", sections=_ALL_ORIGIN_SECTIONS
    )

    assert result["has_data"] is True
    assert result["summary"]["ottfb_p95_ms"] == 2.5 and result["summary"]["origin_error_rate"] == 0.1
    assert result["timeseries"]["series"][0]["value"] == 2.5 and result["slow_urls"]["rows"][0]["url"] == "/slow"
    assert result["status_codes"]["rows"][0] == {"status": 503, "count": 2, "pct": 20.0}
    assert (
        result["path_breakdown"]["shielding_detected"] is True and result["pop_latency"]["rows"][2]["elevated"] is True
    )
    assert result["ip_health"]["rows"][0]["error_pct"] == 14.3
    assert all(
        "high_scale_batch_publications FINAL" not in sql
        and "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in sql
        and params["service_id"] == "svc"
        for sql, params in client.calls
    )
    assert next(p for s, p in client.calls if "origin:slow_urls" in s)["limit"] == 20
    assert not any("origin:semantic_versions" in sql for sql, _ in client.calls)
    dim_queries = [sql for sql, _ in client.calls if "FROM origin_minute_dimensions" in sql]
    assert dim_queries and all(
        "sum(origin_minute_dimensions.requests)" in s and "sum(requests)" not in s for s in dim_queries
    )
    assert "HAVING sum(origin_minute_dimensions.requests) >= 10" in next(
        s for s, _ in client.calls if "origin:ip_health" in s
    )

    for section in ("summary", "timeseries", "slow_urls", "path_breakdown", "pop_latency", "ip_health"):
        assert result[section]["_approx"] is True
        assert "histogram sketch" in result[section]["_approx_note"] and "1%" in result[section]["_approx_note"]
    assert "_approx" not in result["status_codes"]

    percentile_queries = [sql for sql, _ in client.calls if "_q" in sql or "quantiles" in sql]
    assert percentile_queries
    for sql in percentile_queries:
        assert "sumMap" in sql and "_sk_v" in sql and "_sk_wf" in sql
        assert "latency_p50_us" not in sql and "latency_p95_us" not in sql and "* latency_count" not in sql


@pytest.mark.no_postgres
def test_origin_ip_health_rounds_error_pct_to_one_decimal_on_single_section_and_shaper() -> None:
    from backend.repositories.utils.response_shaping import shape_origin_ip_health_row

    client = _OriginClient()
    service = SimpleNamespace(service_id="svc", client=client)
    result = origin_aggregates(
        service, _origin_request(), "2026-09-14T10:00:00Z", "2026-09-14T11:00:00Z", sections={"ip_health"}
    )
    assert result["ip_health"]["rows"][0]["error_pct"] == 14.3
    assert shape_origin_ip_health_row("146.75.77.51", 19599, 77.5, 129.7, 1 * 100.0 / 19599)["error_pct"] == 0.0
    assert (
        shape_origin_ip_health_row("146.75.77.51", 19599, 77.5, 129.7, 1 * 100.0 / 19599, ndigits=2)["error_pct"]
        == 0.01
    )


@pytest.mark.no_postgres
def test_filtered_requests_read_request_facts_exactly_instead_of_failing() -> None:
    client = _OriginFactsClient()
    service = SimpleNamespace(service_id="svc", client=client)
    req = _origin_request(filters={"country": FilterSpec(mode="include", values=["US"])})
    result = origin_aggregates(
        service, req, None, None, sections={"summary", "slow_urls", "status_codes", "pop_latency"}
    )

    sqls = [sql for sql, _ in client.calls]
    assert sqls and all(
        "FROM (SELECT" in sql and "request_facts" in sql and "origin_minute_" not in sql for sql in sqls
    )
    assert all(params["filter_0_0"] == "US" for _, params in client.calls)
    assert result["summary"]["_approx"] is False and result["slow_urls"]["_approx"] is False
    assert result["summary"]["ottfb_p95_ms"] == 2.5 and result["summary"]["origin_error_rate"] == 0.1
    assert [row["status"] for row in result["status_codes"]["rows"]] == [503, 200]
    assert result["status_codes"]["rows"][0]["pct"] == 20.0


@pytest.mark.no_postgres
def test_origin_filter_validation_section_gating_and_bucket_guards() -> None:
    client = _OriginClient()
    service = SimpleNamespace(service_id="svc", client=client)
    origin_aggregates(
        service,
        _origin_request(filters={"country": FilterSpec(mode="include", values=[])}),
        None,
        None,
        sections={"summary"},
    )
    assert any("origin_minute_summary" in sql for sql, _ in client.calls)

    client.calls.clear()
    res = origin_aggregates(service, _origin_request(), None, None, sections={"summary"})
    assert {sql.split(" */", 1)[0] for sql, _ in client.calls} == {
        "/* origin:summary",
        "/* origin:legacy_requests",
    }
    assert "summary" in res and "timeseries" not in res

    with pytest.raises(ValueError, match="_bot_name"):
        origin_aggregates(
            service,
            _origin_request(filters={"_bot_name": FilterSpec(mode="include", values=["x"])}),
            None,
            None,
            sections={"summary"},
        )

    with pytest.raises(ValueError, match="bucket_minutes"):
        origin_aggregates(service, _origin_request(bucket_minutes=0.5), None, None, sections={"timeseries"})


@pytest.mark.no_postgres
def test_origin_unfiltered_range_with_legacy_projection_rows_reads_request_facts() -> None:
    class _LegacyClient(_OriginClient):
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            if "FROM request_facts" in sql or "origin:legacy_windows" in sql:
                self.calls.append((sql, params or {}))
                return []
            return super().execute(sql, params)

    client = _LegacyClient(legacy_rows=1)
    service = SimpleNamespace(service_id="svc", client=client)
    sections = {"summary", "timeseries", "slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"}
    result = origin_aggregates(
        service, _origin_request(), "2026-09-14T10:00:00Z", "2026-09-14T11:00:00Z", sections=sections
    )

    projection_calls = [
        (sql, params)
        for sql, params in client.calls
        if "origin_minute_" in sql and "request_facts" not in sql and "origin:legacy_windows" not in sql
    ]
    assert projection_calls
    assert all(
        "countIf(semantic_version < {origin_semantic_version:UInt8})" in sql
        and params["origin_semantic_version"] == 2
        and ORIGIN_SEMANTIC_VERSION == 3
        for sql, params in projection_calls
    )
    assert any("origin:legacy_windows" in sql for sql, _ in client.calls)
    section_sqls = [sql for sql, _ in client.calls if "request_facts" in sql and "origin:legacy_requests" not in sql]
    assert len(section_sqls) == len(sections)
    assert all("request_facts" in sql and "origin_minute_" not in sql for sql in section_sqls)
    assert result["summary"]["has_data"] is False and result["summary"]["_approx"] is False
    fact_timings = [
        t for t in result["section_timings"] if t["section"] != "origin.legacy_requests" and t["source"] == "fact"
    ]
    assert len(fact_timings) == len(sections)


@pytest.mark.no_postgres
def test_origin_unfiltered_range_with_partial_legacy_windows_uses_hybrid_queries() -> None:
    class _PartialLegacyClient(_OriginClient):
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            if "origin:legacy_windows" in sql:
                self.calls.append((sql, params or {}))
                return [{"hr": "2026-09-14 10:00:00", "lo": "2026-09-14 10:05:00", "hi": "2026-09-14 10:05:00"}]
            if "request_facts" in sql and "origin:legacy_requests" not in sql:
                self.calls.append((sql, params or {}))
                return []
            return super().execute(sql, params)

    client = _PartialLegacyClient(legacy_rows=1)
    service = SimpleNamespace(service_id="svc", client=client)
    sections = {"summary", "timeseries", "slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"}
    result = origin_aggregates(
        service, _origin_request(), "2026-09-14T10:00:00Z", "2026-09-14T11:00:00Z", sections=sections
    )
    hybrid_sqls = [sql for sql, _ in client.calls if "request_facts" in sql and "origin:legacy_requests" not in sql]
    assert len(hybrid_sqls) == len(sections)
    start_ep = int(datetime(2026, 9, 14, 10, 5, tzinfo=UTC).timestamp())
    end_ep = int(datetime(2026, 9, 14, 10, 6, tzinfo=UTC).timestamp())
    for sql in hybrid_sqls:
        assert "origin_minute_" in sql
        assert f"event_timestamp >= toDateTime({start_ep}, 'UTC')" in sql
        assert f"event_timestamp < toDateTime({end_ep}, 'UTC')" in sql
        assert f"NOT (((bucket_start >= toDateTime({start_ep}, 'UTC')" in sql
    assert result["summary"]["has_data"] is False
    assert result["timeseries"]["_approx"] is True
    assert result["slow_urls"]["_approx"] is True


@pytest.mark.no_postgres
def test_origin_unfiltered_range_with_only_current_projection_rows_reads_projections() -> None:
    client = _OriginClient(legacy_rows=0)
    service = SimpleNamespace(service_id="svc", client=client)
    result = origin_aggregates(
        service, _origin_request(), "2026-09-14T10:00:00Z", "2026-09-14T11:00:00Z", sections=_ALL_ORIGIN_SECTIONS
    )

    assert not any("origin:semantic_versions" in sql for sql, _ in client.calls)
    section_sqls = [sql for sql, _ in client.calls if "origin:legacy_requests" not in sql]
    assert section_sqls
    assert all(
        "origin_minute_" in sql
        and "request_facts" not in sql
        and "countIf(semantic_version < {origin_semantic_version:UInt8})" in sql
        for sql in section_sqls
    )
    assert result["summary"]["_approx"] is True and result["summary"]["ottfb_p95_ms"] == 2.5
    section_timings = [t for t in result["section_timings"] if t["section"] != "origin.legacy_requests"]
    assert section_timings and {t["source"] for t in section_timings} == {"projection"}


@pytest.mark.no_postgres
def test_origin_legacy_projection_probe_counts_rows_in_both_tables(tmp_path) -> None:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session(str(tmp_path))
    bid = "00000000-0000-0000-0000-0000000000bb"
    try:
        db.query(
            "CREATE TABLE high_scale_batch_publications (service_id String, domain String, generation String, "
            "batch_id UUID, publication_state String, manifest_version UInt64) "
            "ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        for domain in ("origin_summary", "origin_dimensions"):
            db.query(
                f"INSERT INTO high_scale_batch_publications VALUES ('svc', '{domain}', '1', '{bid}', 'visible', 1)"
            )
        for table in ("origin_minute_summary", "origin_minute_dimensions"):
            db.query(
                f"CREATE TABLE {table} (service_id String, bucket_start DateTime('UTC'), batch_id UUID, "
                "publication_state String, semantic_version UInt8 DEFAULT 1) ENGINE = MergeTree() ORDER BY bucket_start"
            )
        db.query(f"INSERT INTO origin_minute_summary VALUES ('svc', '2026-09-14 10:00:00', '{bid}', 'visible', 2)")
        db.query(
            f"INSERT INTO origin_minute_dimensions VALUES ('svc', '2026-09-14 10:00:00', '{bid}', 'visible', 2), "
            f"('svc', '2026-09-14 10:05:00', '{bid}', 'visible', 1), "
            f"('svc', '2026-09-14 12:00:00', '{bid}', 'visible', 1)"
        )

        class _ChdbClient:
            def execute(self, sql, params=None):
                rendered = {
                    k: v.strftime("%Y-%m-%d %H:%M:%S.000") if isinstance(v, datetime) else str(v)
                    for k, v in (params or {}).items()
                }
                out = db.query(f"{sql} SETTINGS session_timezone = 'UTC'", "JSONEachRow", params=rendered)
                return [json.loads(line) for line in str(out).splitlines() if line.strip()]

        service = SimpleNamespace(service_id="svc", client=_ChdbClient())
        assert origin._legacy_projection_rows(service, "2026-09-14T10:00:00Z", "2026-09-14T11:00:00Z") == 1
        assert origin._legacy_projection_rows(service, "2026-09-14T10:00:00Z", "2026-09-14T10:01:00Z") == 0
        assert origin._legacy_projection_rows(service, None, None) == 2
    finally:
        db.close()


def test_origin_empty_sketch_observations_handling() -> None:
    class _NoSketch(_OriginClient):
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            if "origin:slow_urls" in sql:
                return [
                    {
                        "value": "/legacy",
                        "requests": 9,
                        "latency_q": [0.0, 0.0, 0.0],
                        "latency_n": 0,
                        "captured": ALL_CAPTURED,
                    }
                ]
            if "origin:summary" in sql:
                return [
                    {
                        "requests": 4,
                        "misses": 0,
                        "passes": 0,
                        "origin_5xx": 0,
                        "status_count": 4,
                        "latency_q": [0.0] * 4,
                        "latency_n": 0,
                        "ttlb_q": [0.0, 0.0],
                        "ttlb_n": 0,
                        "overhead_q": [0.0],
                        "overhead_n": 0,
                        "bytes_q": [0.0],
                        "bytes_n": 0,
                    }
                ]
            return super().execute(sql, params)

    service = SimpleNamespace(service_id="svc", client=_NoSketch())
    res_slow = origin_aggregates(service, _origin_request(), None, None, sections={"slow_urls"})
    row = res_slow["slow_urls"]["rows"][0]
    assert row["requests"] == 9 and row["p50_ms"] is None and row["p95_ms"] is None and row["p99_ms"] is None

    res_sum = origin_aggregates(service, _origin_request(), None, None, sections={"summary"})
    assert res_sum["has_data"] is False and res_sum["summary"]["has_data"] is False


@pytest.mark.no_postgres
def test_builds_minute_summary_dimension_rows_and_mergeable_sketches():
    events = (
        {
            "timestamp": "2026-09-16T14:00:01Z",
            "cache": "MISS",
            "ost": 200,
            "ottfb": 1000,
            "ottlb": 1800,
            "elapsed": 2300,
            "obytes": 100,
            "url": "/a",
            "pop": "SJC",
            "oip": "192.0.2.10",
            "edge": True,
        },
        {
            "timestamp": "2026-09-16T14:00:40Z",
            "cache": "PASS",
            "ost": 503,
            "ttfb": 0.002,
            "ottlb": 2800,
            "elapsed": 3400,
            "obytes": 300,
            "url": "/a",
            "pop": "SJC",
            "oip": "192.0.2.10",
            "edge": False,
        },
        {
            "timestamp": "2026-09-16T14:01:00Z",
            "cache": "HIT",
            "ost": 829,
            "ottfb": "",
            "url": "/b",
            "pop": "IAD",
            "oip": "192.0.2.20",
            "edge": True,
        },
    )
    original = deepcopy(events)
    projection = build_origin_projection_rows(events, emit_weighted=True)
    assert events == original
    summary_row, sparse_row = projection.summary_rows
    assert sparse_row["requests"] == 0
    for metric in ("latency", "ttlb", "overhead", "origin_bytes"):
        assert sum(summary_row[f"{metric}_sk_w"]) == 2
        assert len(summary_row[f"{metric}_sk_v"]) == len(summary_row[f"{metric}_sk_w"])
    for key in [k for k in summary_row if "_sk_" in k]:
        del summary_row[key]
    assert projection.summary_rows[:1] == (
        {
            "bucket_start": "2026-09-16T14:00:00+00:00",
            "capture_v1": captured_sources(events[0]) & captured_sources(events[1]),
            "requests": 2,
            "w_requests": 2.0,
            "misses": 1,
            "w_misses": 1.0,
            "passes": 1,
            "w_passes": 1.0,
            "origin_5xx": 1,
            "w_origin_5xx": 1.0,
            "status_count": 2,
            "w_status_count": 2.0,
            "origin_bytes": 400,
            "w_origin_bytes": 400.0,
            "latency_count": 2,
            "w_latency_count": 2.0,
            "ttlb_count": 2,
            "w_ttlb_count": 2.0,
            "overhead_count": 2,
            "w_overhead_count": 2.0,
            "origin_bytes_count": 2,
            "w_origin_bytes_count": 2.0,
            "latency_p50_us": 1500.0,
            "latency_p75_us": 1750.0,
            "latency_p95_us": 1950.0,
            "latency_p99_us": 1990.0,
            "ttlb_p50_us": 2300.0,
            "ttlb_p95_us": 2750.0,
            "cdn_overhead_p50_us": 550.0,
            "origin_bytes_p50": 200.0,
            "semantic_version": ORIGIN_SEMANTIC_VERSION,
        },
    )
    assert ORIGIN_SEMANTIC_VERSION == 3
    assert {row["semantic_version"] for row in projection.dimension_rows} == {ORIGIN_SEMANTIC_VERSION}
    url = next(row for row in projection.dimension_rows if row["dimension"] == "url" and row["value"] == "/a")
    assert url["requests"] == 2 and url["origin_5xx"] == 1 and url["latency_p50_us"] == 1500.0
    status = next(row for row in projection.dimension_rows if row["dimension"] == "status" and row["value"] == "-1")
    assert (
        status["requests"] == 1
        and status["latency_count"] == 0
        and status["latency_sk_v"] == []
        and status["latency_sk_w"] == []
    )

    # Identical observations merge into a single sketch bin of weight 2
    same_proj = build_origin_projection_rows((events[0], {**events[0], "timestamp": "2026-09-16T14:00:40Z"}))
    (same_sum,) = same_proj.summary_rows
    assert same_sum["latency_sk_w"] == [2] and same_sum["latency_sk_v"][0] == pytest.approx(1000.0, rel=0.01)

    bad_proj = build_origin_projection_rows(
        (
            {"timestamp": "invalid", "ottfb": 10},
            {"timestamp": "2026-09-16T14:00:00Z", "ottfb": float("nan"), "ost": "bad"},
        )
    )
    assert len(bad_proj.summary_rows) == 1 and bad_proj.summary_rows[0]["requests"] == 0
    assert [row["dimension"] for row in bad_proj.dimension_rows] == ["_capture"]


FINGERPRINT_DETECTIONS = {"botnet_grouping", "repeated_patterns_fp", "impossible_distance"}
EVERY_CARD = set(DETECTIONS) | FINGERPRINT_DETECTIONS
ALL_FIELDS = sorted({name for detection in DETECTIONS.values() for name in detection.columns} - {"signal"}) + [
    "waf_sig",
    "ja3",
    "ja4",
    "oconnect_ms",
    "edge",
    "lat",
    "lon",
]


@pytest.fixture(autouse=True)
def _pop_coordinates(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {"SJC": (37.36, -121.93), "IAD": (38.94, -77.46)}
    )


@pytest.fixture(autouse=True)
def _every_log_field_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core.catalog import LOG_FIELD_CATALOG

    monkeypatch.setattr(
        "backend.config.active_log_field_ids", lambda _cfg: [*(f["id"] for f in LOG_FIELD_CATALOG), "edge_sid"]
    )


class _InsightsClient:
    def __init__(
        self,
        rows: dict[str, list[dict[str, Any]]] | None = None,
        *,
        history_hours: float = 400.0,
        fields: list[str] | None = None,
        fail: set[str] | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict]] = []
        self._rows = rows or {}
        self._history_hours = history_hours
        self._fields = ALL_FIELDS if fields is None else fields
        self._fail = fail or set()

    def _candidate_rows(self, name: str) -> list[dict[str, Any]]:
        base = name.removesuffix("_candidates")
        if base in self._fail:
            raise RuntimeError("clickhouse unavailable")
        base_rows = self._rows.get(base, [])
        if base == "batch_fingerprint_spread":
            out: list[dict[str, Any]] = []
            for row in base_rows:
                if row.get("fp_val"):
                    out.append({"kind": "fp", "k": row["fp_val"]})
                if row.get("tls_ciphers_sha"):
                    out.append({"kind": "cipher", "k": row["tls_ciphers_sha"]})
            return out
        if base == "batch_network_asn":
            out_nasn: list[dict[str, Any]] = []
            for row in base_rows:
                if row.get("asn_str"):
                    out_nasn.append({"kind": "asn", "k": str(row["asn_str"])})
                if row.get("metro"):
                    out_nasn.append({"kind": "metro", "k": str(row["metro"])})
            return out_nasn
        if base == "batch_origin_perf":
            return [{"ok": 1}] if base_rows else []
        return [{"k": row.get("ip") or row.get("url") or "cand"} for row in base_rows]

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        params = params or {}
        self.calls.append((sql, params))
        marker = re.search(r"/\* insight:(\w+) \*/", sql)
        assert marker, sql
        name = marker.group(1)
        if name in self._fail:
            raise RuntimeError("clickhouse unavailable")
        if name == "history":
            return [
                {
                    "earliest": params["window_end"] - timedelta(hours=self._history_hours),
                    "captured": ALL_CAPTURED,
                    "insight_mask": insight_capture_mask(self._fields),
                    "window_total": 1234,
                    "window_invalid_status": 0,
                    "baseline_invalid_status": 0,
                }
            ]
        if name == "crawler_disparity_candidates":
            return self._rows.get(name, [])
        if name in ("error_spikes_window", "error_spikes_window_qual"):
            rows = [{"url": row["url"]} for row in self._rows.get("error_spikes", []) if row.get("url") is not None]
            return rows or [{"url": "/x"}]
        if name == "crawler_disparity_referral_matches":
            return [{"_k": "ref", "val": "https://alpha.example/"}]
        if name == "new_probe_urls_window":
            rows = [{"url": row["url"]} for row in self._rows.get("new_probe_urls", []) if row.get("url")]
            return rows or [{"url": "/.env"}]
        if name == "new_probe_urls_prior":
            return []
        if name == "low_and_slow_candidates":
            return [{"ip": row["ip"]} for row in self._rows.get("low_and_slow", []) if row.get("ip")]
        if name.startswith("group_"):
            tags = re.findall(r"SELECT '(\w+)' AS _q, formatRow\('JSONEachRow', \*\) AS _r", sql)
            if "if(dim = 3, 'batch_url_perf_candidates', 'batch_latency_dim_window') AS _q" in sql:
                tags.extend(["batch_latency_dim_window", "batch_url_perf_candidates"])
            if any(tag in self._fail or tag.removesuffix("_candidates") in self._fail for tag in tags):
                raise RuntimeError("clickhouse unavailable")
            out_group: list[dict[str, Any]] = []
            for tag in tags:
                rows = (
                    self._candidate_rows(tag)
                    if tag.endswith("_candidates") and tag != "crawler_disparity_candidates"
                    else self._rows.get(tag, [])
                )
                for row in rows:
                    out_group.append({"_q": tag, "_r": json.dumps(row)})
            return out_group
        if name == "crawler_disparity_referrals_window":
            return self._rows.get("crawler_disparity_referrals", [])
        if name == "crawler_disparity_referrals_baseline":
            return self._rows.get("crawler_disparity_referrals", [])
        if name.endswith("_candidates"):
            return self._candidate_rows(name)
        if name == "compression_snapshot" and name not in self._rows:
            return [
                {
                    "proof": 1,
                    "url": "",
                    "scanned": 100,
                    "missing_encoding": 0,
                    "invalid_values": 0,
                    "invalid_sampling": 0,
                    "min_sample_prob": 1.0,
                    "w_total": 0.0,
                    "b_total": 0.0,
                    "w_rate": None,
                    "b_rate": None,
                }
            ]
        return self._rows.get(name, [])

    def queries(self) -> dict[str, tuple[str, dict]]:
        out: dict[str, tuple[str, dict]] = {}
        for sql, params in self.calls:
            name = re.search(r"/\* insight:(\w+) \*/", sql).group(1)  # type: ignore[union-attr]
            out[name] = (sql, params)
            if name.startswith("group_"):
                body = sql.split("*/", 1)[1].strip()
                fused_marker = "SELECT if(dim = 3, 'batch_url_perf_candidates', 'batch_latency_dim_window') AS _q,"
                if fused_marker in body:
                    fused_branch = fused_marker + body.split(fused_marker, 1)[1].split(" UNION ALL SELECT '", 1)[0]
                    out["batch_url_perf_candidates"] = (fused_branch, dict(params))
                    out["batch_latency_dim_window"] = (fused_branch, dict(params))
                parts = re.split(
                    r"(?:^|\bUNION ALL\s+)SELECT '(\w+)' AS _q, formatRow\('JSONEachRow', \*\) AS _r FROM \(", body
                )
                for idx in range(1, len(parts), 2):
                    tag = parts[idx]
                    branch = parts[idx + 1].strip()
                    if branch.endswith(")"):
                        branch = branch[:-1]
                    branch_params = dict(params)
                    for m in re.finditer(r"\{(rollup_(?:start|end))_(\d+):", branch):
                        orig_name, alias_name = m.group(1), f"{m.group(1)}_{m.group(2)}"
                        if alias_name in params:
                            branch_params[orig_name] = params[alias_name]
                    out[tag] = (branch, branch_params)
        return out


def _run_insights(
    client: _InsightsClient, *, mask_ips: bool = False, window: float = 24.0, baseline: float = 168.0, **clamp: Any
):
    service = SimpleNamespace(service_id="svc", client=client)
    req = InsightsRequest(window_size_hrs=window, baseline_hours=baseline)
    return insights_endpoint(service, req, clamp.get("clamp_start"), clamp.get("clamp_end"), mask_ips)  # type: ignore[arg-type]


def _insight_cards(response) -> dict[str, dict]:
    return {card["id"]: card for card in json.loads(response.model_dump_json(by_alias=True))["insights"]}


def test_insights_run_only_when_the_log_field_settings_enable_their_fields(monkeypatch) -> None:
    from backend.core.catalog import LOG_FIELD_CATALOG

    definition = next(d for d in registry.get_all() if d.id == "error_spikes")
    left_off = definition.required_fields[-1]
    monkeypatch.setattr(
        "backend.config.active_log_field_ids",
        lambda _cfg: [*(f["id"] for f in LOG_FIELD_CATALOG if f["id"] != left_off), "edge_sid"],
    )
    client = _InsightsClient()
    _run_insights(client)
    assert "error_spikes" not in client.queries()

    every = _InsightsClient()
    monkeypatch.setattr(
        "backend.config.active_log_field_ids", lambda _cfg: [*(f["id"] for f in LOG_FIELD_CATALOG), "edge_sid"]
    )
    _run_insights(every)
    assert "error_spikes" in every.queries()


def test_detections_registry_and_investigate_cards() -> None:
    assert callable(hs_insights.insights_endpoint) and callable(hs_insights.cache_collapse_detail_endpoint)
    registered = {definition.id: definition for definition in registry.get_all()}
    for insight_id, detection in DETECTIONS.items():
        assert insight_id in registered and registered[insight_id].row_processor is not None
        assert set(detection.columns) <= set(COLUMNS), insight_id
    assert botnet_grouping("ja3").columns == ("ip", "ja3")
    with pytest.raises(ValueError, match="ja4 or ja3"):
        botnet_grouping("x; DROP TABLE y")

    client = _InsightsClient(
        {
            "error_spikes": [
                {"url": "/api", "w_rate": 0.62, "b_rate": 0.01, "w_errors": 31, "w_total": 50, "b_total": 400},
                {"url": "/b", "w_rate": 0.10, "b_rate": 0.0, "w_errors": 5, "w_total": 50, "b_total": 400},
            ]
        }
    )
    cards = _insight_cards(_run_insights(client))
    card = cards["error_spikes"]
    assert (
        card["severity"] == "critical"
        and card["summary"] == "2 URLs with elevated server error rates"
        and card["category"] == "origin"
    )
    first = card["items"][0]
    assert first["label"] == "/api" and first["unit"] == "% 5xx"
    assert first["current_val"] == pytest.approx(62.0) and first["baseline_val"] == pytest.approx(1.0)
    assert first["meta"]["errors"] == 31 and first["meta"]["filters"] == {"url": "/api"}
    assert (
        first["investigate_url"].startswith("/dashboard?service=svc&start=")
        and "filter_url=%2Fapi" in first["investigate_url"]
    )
    assert (
        cards["latency_regression"]["severity"] == "clean"
        and cards["latency_regression"]["summary"] == "No latency regression detected"
    )


def test_every_detection_runs_and_query_is_visible_scoped_and_parameterized() -> None:
    client = _InsightsClient()
    response = _run_insights(client)
    cards = _insight_cards(response)
    assert set(cards) == EVERY_CARD == {definition.id for definition in registry.get_all()}
    assert all(card["severity"] == "clean" for card in cards.values())
    assert json.loads(response.model_dump_json(by_alias=True))["window_hours"] == 24.0

    queries = client.queries()
    for insight_id in EVERY_CARD:
        qkey = _query_key_for(insight_id, queries)
        sql, params = queries[qkey]
        assert (
            "FROM request_facts" in sql
            and "service_id={service_id:String}" in sql
            and "publication_state='visible'" in sql
        )
        assert "high_scale_batch_publications FINAL" not in sql and "domain='request'" in sql
        assert "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in sql
        assert "event_timestamp < {window_end:DateTime64(3)}" in sql
        window_only = (
            qkey in {"batch_window_url", "batch_beaconing", "ddos_detection_events_buckets", "new_probe_urls_window"}
            or qkey.endswith(("_candidates", "_window"))
            or (qkey in DETECTIONS and DETECTIONS[qkey].window_only)
            or qkey in {"repeated_patterns_fp", "impossible_distance"}
        )
        lower = "{window_start:DateTime64(3)}" if window_only else "{baseline_start:DateTime64(3)}"
        fact_scans = sql.split("FROM request_facts")[1:]
        assert fact_scans, (insight_id, qkey)
        for scan in fact_scans:
            assert "service_id={service_id:String}" in scan, (insight_id, qkey)
            assert "publication_state='visible'" in scan, (insight_id, qkey)
            assert "event_timestamp >= {" in scan and "event_timestamp < {window_end:DateTime64(3)}" in scan, (
                insight_id,
                qkey,
            )
        assert f"event_timestamp >= {lower}" in sql, (insight_id, qkey)
        assert (
            params["service_id"] == "svc" and params["baseline_start"] < params["window_start"] < params["window_end"]
        )

    for sql, params in client.calls:
        assert "svc" not in sql
        assert re.findall(r"\{(\w+):", sql) and all(name in params for name in re.findall(r"\{(\w+):", sql))


@pytest.mark.parametrize("insight_id", ["low_and_slow", "new_probe_urls"])
def test_probe_detections_filter_in_a_time_free_prewhere(insight_id: str) -> None:
    from backend.high_scale.insights.sql_queries import _PROBE_PREWHERE

    # ClickHouse's query condition cache keys on the exact filter; a PREWHERE free of the
    # moving time bounds lets later evaluations skip granules that never matched the regex.
    client = _InsightsClient({"low_and_slow": [{"ip": "203.0.113.10"}]})
    _run_insights(client)
    qkey = "new_probe_urls_window" if insight_id == "new_probe_urls" else insight_id
    sql, _ = client.queries()[qkey]
    if insight_id == "new_probe_urls":
        prewhere = re.search(r"FROM request_facts PREWHERE (.*?) WHERE ", sql)
        assert prewhere, sql
        pre_sql = prewhere.group(1)
        assert "batch_id" not in pre_sql and "high_scale_batch_publications" not in pre_sql
        assert pre_sql.index("service_id={service_id:String}") < pre_sql.index("event_timestamp >=")
        assert pre_sql.index("event_timestamp < {window_end:DateTime64(3)}") < pre_sql.index(_PROBE_PREWHERE)
        assert sql.count("{probe_regex:String}") == 1
    else:
        assert "low_and_slow_candidates" not in client.queries()
        ls_pre, ls_where = sql.split("FROM request_facts PREWHERE ", 1)[1].split(" WHERE (", 1)
        assert "service_id={service_id:String}" in ls_pre
        assert "event_timestamp >= {window_start:DateTime64(3)}" in ls_pre
        assert "client_ip != ''" in ls_pre
        assert "client_ip IN JSONExtract(" not in ls_pre
        assert _PROBE_PREWHERE not in ls_pre
        assert "multiSearchAnyCaseInsensitive" not in ls_pre
        assert _PROBE_PREWHERE in ls_where
        assert sql.count("{probe_regex:String}") == 0
        assert "match(" not in sql
        assert "url != ''" not in sql


def test_crawler_disparity_guard_reads_only_window_rows() -> None:
    client = _InsightsClient()
    _run_insights(client)
    queries = client.queries()
    assert "crawler_disparity_candidates" in queries
    assert "crawler_disparity_bots" not in queries
    assert "crawler_disparity_referrals" not in queries
    assert "crawler_disparity_site_totals" not in queries
    assert "crawler_disparity" not in queries
    sql, _ = queries["crawler_disparity_candidates"]
    assert sql.count("FROM request_facts") == 1
    assert "referer" not in sql
    assert "client_ip" not in sql
    assert "resp_bytes" not in sql
    assert "event_timestamp >= {window_start:DateTime64(3)}" in sql
    assert "event_timestamp >= {baseline_start:DateTime64(3)}" not in sql
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) % 4 = 0" not in sql
    assert "toDateTime(" in sql
    assert "HAVING w_crawls >= 50" in sql
    assert "multiSearchAnyCaseInsensitive(_ua," in sql


def test_vary_fragmentation_and_ddos_detection_events_r55_sql_and_short_circuit() -> None:
    from backend.high_scale.insights.sql_queries import (
        DETECTIONS,
        _base_sql,
        crawler_disparity_bots_sql,
        crawler_disparity_candidates_sql,
        crawler_disparity_referrals_sql,
        ddos_detection_events_buckets_sql,
    )

    end = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
    w_start = end - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)

    for table, expected_vary, expected_ddos_pred in (
        ("request_facts", "`_cf_resp_vary`", "`_cf_ddos_detected` IN ('1', 'true', 'True', 'TRUE')"),
        ("request_facts_v2", "`_cf_resp_vary`", "`_cf_ddos_detected` = 1"),
    ):
        vary_sql = _base_sql(
            DETECTIONS["vary_fragmentation"],
            "vary_fragmentation",
            use_cf=True,
            window_hours=24.0,
            window_start=w_start,
            window_end=end,
            table=table,
        )
        vary_after_pre = vary_sql.split(f"FROM {table} PREWHERE ", 1)[1]
        assert "event_timestamp >= {window_start:DateTime64(3)}" in vary_sql
        assert f"({expected_vary} = '*' OR multiSearchAnyCaseInsensitive({expected_vary}" in vary_after_pre
        assert "event_timestamp < {window_end:DateTime64(3)}" in vary_after_pre
        assert (
            vary_after_pre.index("service_id")
            < vary_after_pre.index("event_timestamp")
            < vary_after_pre.index(expected_vary)
        )
        assert DETECTIONS["vary_fragmentation"].row_filter == ""

        ddos_buckets = ddos_detection_events_buckets_sql(use_cf=True, table=table)
        assert f"FROM {table} PREWHERE " in ddos_buckets
        assert expected_ddos_pred in ddos_buckets
        ddos_count = _base_sql(
            DETECTIONS["ddos_detection_events"],
            "ddos_detection_events",
            use_cf=True,
            window_hours=24.0,
            window_start=w_start,
            window_end=end,
            table=table,
        )
        assert "GROUP BY bucket_ts" in ddos_count
        assert "formatDateTime(bucket_ts, '%Y-%m-%dT%H:%i:%SZ') AS bucket" in ddos_count
        assert ("countIf(ddos_detected = 1)" in ddos_count) == (table == "request_facts_v2")

        cand_sql = crawler_disparity_candidates_sql(
            use_cf=True,
            window_hours=24.0,
            window_start=w_start,
            window_end=end,
            weight_counts=True,
            table=table,
        )
        assert "referer" not in cand_sql and "client_ip" not in cand_sql and "resp_bytes" not in cand_sql
        assert "sum(_sample_weight)" in cand_sql

        bots_sql = crawler_disparity_bots_sql(
            "bot_stem IN JSONExtract({cand_bot_0:String}, 'Array(String)')",
            use_cf=True,
            baseline_hours=168.0,
            window_hours=24.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=end,
            weight_counts=True,
            table=table,
        )
        assert "sumIf(_sample_weight, is_w)" in bots_sql
        assert "sumIf(bot_resp_bytes, is_w)" in bots_sql
        assert "sumIf(bot_resp_bytes * _sample_weight" not in bots_sql
        assert "referer" not in bots_sql and "client_ip" not in bots_sql

        refs_sql = crawler_disparity_referrals_sql(
            cand_bots_arr="JSONExtract({b:String}, 'Array(String)')",
            cand_cons_arr="JSONExtract({c:String}, 'Array(String)')",
            cand_doms_arr="JSONExtract({d:String}, 'Array(String)')",
            cand_doms_non_empty_arr="JSONExtract({dne:String}, 'Array(String)')",
            cand_cons_ge3_arr="JSONExtract({c3:String}, 'Array(String)')",
            cand_bots_ge3_arr="JSONExtract({b3:String}, 'Array(String)')",
            use_cf=True,
            baseline_hours=168.0,
            window_hours=24.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=end,
            table=table,
        )
        if table == "request_facts_v2":
            assert "uniqCombinedState(assumeNotNull(client_ip)) AS ip_state" in refs_sql
            assert "replaceRegexpOne" not in refs_sql
        else:
            assert "uniqCombinedState(client_ip) AS ip_state" in refs_sql
        assert "uniqCombinedMergeIf(ip_state, is_w)" in refs_sql
        assert "uniqCombinedMergeIf(ip_state, NOT is_w)" in refs_sql
        assert "replaceRegexpAll(" not in refs_sql
        assert "ref_grp AS (" not in refs_sql
        assert "ref_vals" not in refs_sql
        assert "ua_vals" not in refs_sql
        assert refs_sql.count(f"FROM {table} ") == 1
        assert "GROUP BY ref_stem, is_w" in refs_sql
        assert "GROUP BY bot_stem" in refs_sql
        assert "WHERE ref_stem != '' AND (" in refs_sql
        assert ") GROUP BY ref_stem, is_w" in refs_sql
        assert refs_sql.count("translate(ref_stem, 'aeiou', '') IN ") == 1
        assert "translate(_ua_stem, 'aeiou', '')" not in refs_sql
        assert "translate(_ref_dom, 'aeiou', '')" not in refs_sql
        assert "JSONExtract({b3:String}, 'Array(String)') AS _cd_bots3" in refs_sql
        assert refs_sql.count("JSONExtract({b3:String}, 'Array(String)')") == 1
        assert refs_sql.count("multiSearchAny(ref_stem, _cd_bots3)") == 1
        assert "multiSearchAny(_ua_stem," not in refs_sql
        assert "multiSearchAny(_ref_dom," not in refs_sql
        assert "arrayStringConcat(_cd_bots3, char(0))" in refs_sql
        refs_pre, refs_where = refs_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in refs_pre
        assert "batch_id" in refs_where or "high_scale_batch_publications" in refs_where
        assert ("isNotNull(client_ip)" in refs_where) == (table == "request_facts_v2")

    # Empty DDoS buckets short-circuit skips the count query; populated buckets push [b, b+300) PK ranges.
    empty_client = _InsightsClient()
    _run_insights(empty_client)
    empty_q = empty_client.queries()
    assert "ddos_detection_events_buckets" in empty_q
    assert "ddos_detection_events" not in empty_q

    b0 = 1766707200
    ddos_client = _InsightsClient(
        rows={
            "ddos_detection_events_buckets": [
                {"bucket_epoch": b0},
                {"bucket_epoch": b0 + 300},
                {"bucket_epoch": b0 + 900},
            ],
            "ddos_detection_events": [{"bucket": "2025-12-26T00:00:00Z", "ddos_reqs": 5, "total": 100}],
        }
    )
    ddos_cards = _insight_cards(_run_insights(ddos_client))
    assert ddos_cards["ddos_detection_events"]["items"][0]["current_val"] == 5
    ddos_sql, _ = ddos_client.queries()["ddos_detection_events"]
    assert f"toDateTime({b0}, 'UTC')" in ddos_sql and f"toDateTime({b0 + 600}, 'UTC')" in ddos_sql
    assert f"toDateTime({b0 + 900}, 'UTC')" in ddos_sql and f"toDateTime({b0 + 1200}, 'UTC')" in ddos_sql

    # Full two-phase crawler_disparity merge respects HAVING, ORDER BY, LIMIT, and site totals.
    crawler_client = _InsightsClient(
        rows={
            "crawler_disparity_candidates": [
                {"bot_stem": "alpha", "w_crawls": 200},
                {"bot_stem": "beta", "w_crawls": 120},
                {"bot_stem": "skip", "w_crawls": 10},
            ],
            "crawler_disparity_bots": [
                {
                    "bot_stem": "alpha",
                    "raw_tok": "alphabot",
                    "ua_dom": "alpha",
                    "w_crawls": 200,
                    "b_crawls": 400,
                    "w_bytes": 5000,
                    "b_bytes": 10000,
                },
                {
                    "bot_stem": "beta",
                    "raw_tok": "betabot",
                    "ua_dom": "beta",
                    "w_crawls": 120,
                    "b_crawls": 60,
                    "w_bytes": 2000,
                    "b_bytes": 1000,
                },
                {
                    "bot_stem": "skip",
                    "raw_tok": "skipbot",
                    "ua_dom": "",
                    "w_crawls": 10,
                    "b_crawls": 0,
                    "w_bytes": 100,
                    "b_bytes": 0,
                },
            ],
            "crawler_disparity_referrals": [
                {"bot_stem": "alpha", "w_referrals": 1, "b_referrals": 2},
                {"bot_stem": "beta", "w_referrals": 10, "b_referrals": 5},
            ],
            "crawler_disparity_site_totals": [{"site_resp_total": 100000}],
        }
    )
    crawler_cards = _insight_cards(_run_insights(crawler_client))
    items = crawler_cards["crawler_disparity"]["items"]
    assert len(items) == 1
    assert items[0]["meta"]["crawls"] == 200
    assert items[0]["meta"]["referrals"] == 1
    assert items[0]["meta"]["bandwidth_share_pct"] == 5.0
    assert items[0]["baseline_val"] == 200.0
    assert "crawler_disparity_site_totals" in crawler_client.queries()

    # >64 disjoint DDoS buckets falls back to the un-restricted window scan without giant OR ASTs.
    many_buckets = [{"bucket_epoch": b0 + i * 600} for i in range(65)]
    many_client = _InsightsClient(
        rows={
            "ddos_detection_events_buckets": many_buckets,
            "ddos_detection_events": [],
        }
    )
    _run_insights(many_client)
    many_sql, _ = many_client.queries()["ddos_detection_events"]
    assert f"toDateTime({b0}, 'UTC')" not in many_sql


class _RollupInsightsClient(_InsightsClient):
    """History reports per-hour totals; the rollup matches them except for the ``mismatch``-th baseline hour."""

    def __init__(self, *, mismatch: int | None = None, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.mismatch = mismatch

    @staticmethod
    def _hours(start: datetime, end: datetime) -> list[int]:
        hour = int(start.timestamp()) // 3600 * 3600
        return list(range(hour, int(end.timestamp()) + 1, 3600))

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        rows = super().execute(sql, params)
        params = params or {}
        if "/* insight:history */" in sql and "groupArray(hour)" in sql:
            hours = self._hours(params["baseline_start"], params["window_end"])
            rows[0] |= {"hours": hours, "hour_rows": [7] * len(hours), "hour_checksums": [str(h * 3) for h in hours]}
        if "/* insight:rollup_coverage */" in sql:
            hours = self._hours(params["coverage_start"], params["coverage_end"] - timedelta(seconds=1))
            assert params["coverage_start"] == datetime.fromtimestamp(hours[0], UTC)
            bad = hours[self.mismatch] if self.mismatch is not None else None
            return [
                {"shape": shape, "hour": str(h), "row_count": "7", "batch_checksum": str(h * 3 + (h == bad))}
                for shape in ROLLUP_SHAPES
                for h in hours
            ]
        return rows


def _floor_hour(value: datetime) -> datetime:
    return value.replace(minute=0, second=0, microsecond=0)


def _ceil_hour(value: datetime) -> datetime:
    floor = _floor_hour(value)
    return floor if floor == value else floor + timedelta(hours=1)


def _query_key_for(insight_id: str, queries: dict[str, tuple[str, dict[str, Any]]]) -> str:
    if insight_id == "payload_compression_regression" and "compression_snapshot" in queries:
        return "compression_snapshot"
    from backend.high_scale.insights.batches import BATCH_BY_DETECTION

    batch = BATCH_BY_DETECTION.get(insight_id)
    if batch is not None:
        if f"batch_{batch.name}" in queries:
            return f"batch_{batch.name}"
        if f"batch_{batch.name}_baseline" in queries:
            return f"batch_{batch.name}_baseline"
        if f"batch_{batch.name}_window" in queries:
            return f"batch_{batch.name}_window"
        if f"batch_{batch.name}_candidates" in queries:
            return f"batch_{batch.name}_candidates"
    if insight_id not in queries:
        if insight_id == "crawler_disparity" and "crawler_disparity_candidates" in queries:
            return "crawler_disparity_candidates"
        if insight_id == "low_and_slow" and "low_and_slow_candidates" in queries:
            return "low_and_slow_candidates"
        if insight_id == "ddos_detection_events" and "ddos_detection_events_buckets" in queries:
            return "ddos_detection_events_buckets"
        if insight_id == "new_probe_urls" and "new_probe_urls_window" in queries:
            return "new_probe_urls_window"
    return insight_id


def test_insights_read_fully_matched_baseline_hours_from_the_rollup() -> None:
    client = _RollupInsightsClient(
        rows={
            "batch_url_cache_window": [{"url": "/cached", "c_w_hit": 90.0, "c_w_total": 100.0}],
            "batch_url_cache_baseline": [{"url": "/cached", "c_b_hit": 900.0, "c_b_total": 1000.0}],
            "batch_geo_window": [
                {"g_city": 1, "country": "US", "w_cnt": 10.0},
                {"g_city": 0, "country": "US", "city": "Austin", "region": "TX", "w_cnt": 10.0, "w_err": 0.0},
            ],
            "batch_geo_baseline": [
                {"g_city": 1, "country": "US", "b_cnt": 2000.0},
                {"g_city": 0, "country": "US", "city": "Austin", "region": "TX", "b_cnt": 2000.0, "b_err": 0.0},
            ],
        }
    )
    cards = _insight_cards(_run_insights(client))
    assert all(card["severity"] == "clean" for card in cards.values())
    queries = client.queries()
    history_sql, params = queries["history"]
    assert (
        "sum(cityHash64(batch_id)) AS h_checksum" in history_sql
        and ") GROUP BY hour_bucket)" in history_sql
        and "GROUP BY hour_bucket, batch_id" not in history_sql
    )
    expected = (_ceil_hour(params["baseline_start"]), _floor_hour(params["window_start"]))
    coverage_sql, coverage_params = queries["rollup_coverage"]
    assert (coverage_params["coverage_start"], coverage_params["coverage_end"]) == expected
    assert "high_scale_batch_publications FINAL" not in coverage_sql
    assert (
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in coverage_sql
    )
    assert "FROM request_insight_hourly" in coverage_sql
    for insight_id in EVERY_CARD:
        sql, detection_params = queries[_query_key_for(insight_id, queries)]
        if insight_id in ROLLUP_DETECTIONS:
            assert f"shape = '{ROLLUP_DETECTIONS[insight_id]}'" in sql, insight_id
            assert (detection_params["rollup_start"], detection_params["rollup_end"]) == expected
        else:
            assert "request_insight_hourly" not in sql and "rollup_start" not in detection_params, insight_id
    for sql, call_params in client.calls:
        assert "svc" not in sql and all(name in call_params for name in re.findall(r"\{(\w+):", sql))


def test_insights_rollup_skips_hours_whose_totals_disagree() -> None:
    client = _RollupInsightsClient(mismatch=100)
    _run_insights(client)
    cov_params = client.queries()["rollup_coverage"][1]
    first = cov_params["coverage_start"]
    end = cov_params["coverage_end"]
    sql, detection_params = client.queries()["error_spikes"]
    assert (detection_params["rollup_start"], detection_params["rollup_end"]) == (first, end)
    gap_start = int((first + timedelta(hours=100)).timestamp())
    gap_end = int((first + timedelta(hours=101)).timestamp())
    expected_bucket = (
        f"((bucket_start >= toDateTime({int(first.timestamp())}, 'UTC') AND bucket_start < toDateTime({gap_start}, 'UTC'))"
        f" OR (bucket_start >= toDateTime({gap_end}, 'UTC') AND bucket_start < toDateTime({int(end.timestamp())}, 'UTC')))"
    )
    expected_raw = (
        f"AND NOT (((event_timestamp >= toDateTime({int(first.timestamp())}, 'UTC') AND event_timestamp < toDateTime({gap_start}, 'UTC'))"
        f" OR (event_timestamp >= toDateTime({gap_end}, 'UTC') AND event_timestamp < toDateTime({int(end.timestamp())}, 'UTC'))))"
    )
    assert expected_bucket in sql
    assert expected_raw in sql


@pytest.mark.parametrize("case", ["filtered", "coverage_fails", "no_hours"])
def test_insights_fall_back_to_raw_facts_when_the_rollup_cannot_be_trusted(case: str) -> None:
    if case == "no_hours":
        client: _InsightsClient = _InsightsClient()
    else:
        client = _RollupInsightsClient(fail={"rollup_coverage"} if case == "coverage_fails" else None)
    if case == "filtered":
        req = InsightsRequest(filters={"url": FilterSpec(mode="include", values=["/a"])})
        response = insights_endpoint(SimpleNamespace(service_id="svc", client=client), req, None, None, False)  # type: ignore[arg-type]
    else:
        response = _run_insights(client)
    cards = _insight_cards(response)
    assert all(card["severity"] == "clean" for card in cards.values())
    queries = client.queries()
    assert ("rollup_coverage" in queries) == (case == "coverage_fails")
    if case == "filtered":
        assert "groupArray" not in queries["history"][0]
    for insight_id in ROLLUP_DETECTIONS:
        sql, params = queries[_query_key_for(insight_id, queries)]
        assert "request_insight_hourly" not in sql and "rollup_start" not in params, (case, insight_id)


@pytest.mark.no_postgres
@pytest.mark.parametrize("fails", [False, True])
def test_insights_detector_telemetry_survives_async_and_worker_boundaries(
    fails: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    import structlog
    from structlog.testing import capture_logs

    from backend.core.request_telemetry import tracker

    monkeypatch.setattr(tracker, "_logger", structlog.get_logger(tracker.__name__))
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})

    class Client(_InsightsClient):
        def __init__(self) -> None:
            super().__init__(fail={"error_spikes"} if fails else set())
            self.scopes: dict[str, tuple[dict[str, Any], str]] = {}

        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            marker = re.search(r"/\* insight:(\w+) \*/", sql)
            assert marker is not None
            self.scopes[marker.group(1)] = (current_clickhouse_scope(), current_thread().name)
            return super().execute(sql, params)

    client = Client()
    secret = "sentinel-insight-private-filter"
    req = InsightsRequest(filters={"url": FilterSpec(mode="include", values=[secret])})
    service = SimpleNamespace(service_id="svc", client=client)
    token = current_attribution.set(Attribution(kind="admin", request_id="request-insights"))
    previous_page = get_page_load_id()
    set_page_load_id("page-insights")

    async def invoke() -> Any:
        return await asyncio.to_thread(insights_endpoint, service, req, None, None)

    try:
        with capture_logs() as logs:
            response = asyncio.run(invoke())
    finally:
        set_page_load_id(previous_page)
        current_attribution.reset(token)

    expected_detector = "error_spikes"
    assert {"history", expected_detector} <= client.scopes.keys()
    assert "fields" not in client.scopes
    for detector, (scope, thread) in client.scopes.items():
        assert scope["component"] == "insights" and scope["section"] == f"insights.{detector}"
        assert scope["source"] == "fact" and scope["service_id"] == "svc"
        assert scope["request_id"] == "request-insights" and scope["page_load_id"] == "page-insights"
        assert scope["section_id"] is not None and thread.startswith("hs-insights")
    sections = {entry["section"]: entry for entry in logs if entry["event"] == "high_scale.section"}
    assert set(sections) == {f"insights.{detector}" for detector in client.scopes}
    assert sections[f"insights.{expected_detector}"]["outcome"] == ("error" if fails else "success")
    assert _insight_cards(response)["error_spikes"]["severity"] == ("error" if fails else "clean")
    assert secret not in json.dumps(logs, default=str)
    assert current_clickhouse_scope()["section_id"] is None


class _GatedInsightsClient(_InsightsClient):
    """Detector reads (and optionally the metadata reads) wait for ``gate`` so a scan can be held in flight."""

    def __init__(self, *args: Any, gate_meta: bool = False, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.gate = Event()
        self.gate.set()
        self._gate_meta = gate_meta
        self.workloads: set[str | None] = set()

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        self.workloads.add(current_workload())
        meta = "insight:history" in sql or "insight:hour_requests" in sql
        if self._gate_meta or not meta:
            assert self.gate.wait(10)
        return super().execute(sql, params)

    def scans(self) -> int:
        return sum("insight:history" in sql for sql, _ in self.calls)


def _drain_insights_refreshes() -> None:
    from backend.high_scale.insights import evaluator

    for job in list(evaluator._INSIGHTS_JOBS.values()):
        job.future.exception(timeout=10)


def _insights_body(response) -> dict[str, Any]:
    return json.loads(response.model_dump_json(by_alias=True))


@pytest.fixture
def _insights_clock(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[float]]:
    import time

    real_monotonic = time.monotonic
    skew = [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: real_monotonic() + skew[0])
    from backend.high_scale.insights import evaluator

    for cache in (
        evaluator._INSIGHTS_CACHE,
        evaluator._INSIGHTS_TELEMETRY_CACHE,
        evaluator._INSIGHTS_PARTIAL_CACHE,
        evaluator._INSIGHTS_LAST_RESULT,
        evaluator._INSIGHTS_REFRESH_FAILURES,
    ):
        cache.clear()
    yield skew
    _drain_insights_refreshes()


def test_partial_insights_results_keep_card_errors_and_refresh_in_background(_insights_clock: list[float]) -> None:
    skew = _insights_clock
    spike = {"error_spikes": [{"url": "/x", "w_rate": 0.9, "b_rate": 0.0, "w_errors": 9, "w_total": 10, "b_total": 99}]}
    client = _InsightsClient(spike, fail={"batch_url_perf"})
    service = HighScaleService(service_id="svc", client=client, cursor_secret=b"s", request_watermark=None)
    req = InsightsRequest(window_size_hrs=24, baseline_hours=168)

    first = insights_endpoint(service, req, None, None)
    assert not first.is_cached and _insight_cards(first)["latency_regression"]["severity"] == "error"
    computed_calls = len(client.calls)
    client._fail = set()

    retry = insights_endpoint(service, req, None, None)
    retry_cards = _insight_cards(retry)
    assert retry.is_cached and len(client.calls) == computed_calls
    assert retry_cards["latency_regression"]["severity"] == "error"
    assert retry_cards["latency_regression"]["summary"] == "Query failed: RuntimeError"
    assert retry_cards["error_spikes"]["severity"] == "critical"

    client._fail = {"batch_url_perf"}
    forced = insights_endpoint(service, req, None, None, force_refresh=True)
    assert not forced.is_cached and len(client.calls) == 2 * computed_calls

    skew[0] += 61.0
    client._fail = set()
    expired = insights_endpoint(service, req, None, None)
    body = _insights_body(expired)
    assert (
        expired.is_cached
        and body["refreshing"] is True
        and body["computed_at"] == _insights_body(forced)["computed_at"]
    )
    assert _insight_cards(expired)["latency_regression"]["severity"] == "error"
    _drain_insights_refreshes()
    expected_total = len(client.calls)
    refresh_calls = client.calls[2 * computed_calls :]
    assert 0 < len(refresh_calls) < computed_calls
    assert all(not re.search(r"/\* insight:(?!group_)\w+_candidates \*/", sql) for sql, _ in refresh_calls)

    skew[0] += 200.0
    clean = insights_endpoint(service, req, None, None)
    assert clean.is_cached and len(client.calls) == expected_total
    assert _insight_cards(clean)["latency_regression"]["severity"] == "clean"
    assert _insights_body(clean)["refreshing"] is False


def test_stale_insights_are_served_immediately_while_a_single_refresh_runs(_insights_clock: list[float]) -> None:
    skew = _insights_clock
    spike = {"error_spikes": [{"url": "/x", "w_rate": 0.9, "b_rate": 0.0, "w_errors": 9, "w_total": 10, "b_total": 99}]}
    client = _GatedInsightsClient(spike)
    service = HighScaleService(service_id="svc", client=client, cursor_secret=b"s", request_watermark=None)
    req = InsightsRequest(window_size_hrs=24, baseline_hours=168)

    first = _insights_body(insights_endpoint(service, req, None, None))
    assert first["pending"] is False and first["refreshing"] is False and client.scans() == 1
    assert client.workloads == {None}
    client.workloads.clear()

    skew[0] += 301.0
    client.gate.clear()
    started = monotonic()
    stale = [insights_endpoint(service, req, None, None) for _ in range(3)]
    assert monotonic() - started < 2.0
    for response in stale:
        body = _insights_body(response)
        assert response.is_cached and body["refreshing"] is True and body["pending"] is False
        assert body["computed_at"] == first["computed_at"] and body["insights"] == first["insights"]

    client.gate.set()
    _drain_insights_refreshes()
    assert client.scans() == 2 and client.workloads == {BACKGROUND_WORKLOAD}
    refreshed = insights_endpoint(service, req, None, None)
    body = _insights_body(refreshed)
    assert refreshed.is_cached and body["refreshing"] is False and client.scans() == 2
    assert body["computed_at"] > first["computed_at"]
    assert _insight_cards(refreshed)["error_spikes"]["severity"] == "critical"


def test_cold_insights_answer_with_pending_cards_instead_of_holding_the_request(
    _insights_clock: list[float], monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.high_scale.insights import evaluator

    monkeypatch.setattr(evaluator, "_COLD_WAIT_SECONDS", 0.05)
    spike = {"error_spikes": [{"url": "/x", "w_rate": 0.9, "b_rate": 0.0, "w_errors": 9, "w_total": 10, "b_total": 99}]}
    client = _GatedInsightsClient(spike)
    client.gate.clear()
    service = HighScaleService(service_id="svc", client=client, cursor_secret=b"s", request_watermark=None)
    req = InsightsRequest(window_size_hrs=24, baseline_hours=168)

    started = monotonic()
    pending = [insights_endpoint(service, req, None, None) for _ in range(2)]
    assert monotonic() - started < 2.0 and client.scans() == 1
    for response in pending:
        body = _insights_body(response)
        cards = _insight_cards(response)
        assert body["pending"] is True and body["computed_at"] == "" and not response.is_cached
        assert set(cards) == EVERY_CARD
        assert all(
            card["severity"] == "info" and card["summary"].startswith("Evaluating") and card["placeholder"] is True
            for card in cards.values()
        )

    client.gate.set()
    _drain_insights_refreshes()
    done = insights_endpoint(service, req, None, None)
    body = _insights_body(done)
    assert done.is_cached and body["pending"] is False and body["computed_at"]
    assert _insight_cards(done)["error_spikes"]["severity"] == "critical" and client.scans() == 1
    assert not any(card.get("placeholder") for card in _insight_cards(done).values())


def test_background_insights_failures_stay_visible(
    _insights_clock: list[float], monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.high_scale.insights import evaluator

    skew = _insights_clock
    monkeypatch.setattr(evaluator, "_COLD_WAIT_SECONDS", 0.05)
    monkeypatch.setattr(evaluator, "_META_WAIT_SECONDS", 0.05)
    client = _GatedInsightsClient(gate_meta=True)
    service = HighScaleService(service_id="svc", client=client, cursor_secret=b"s", request_watermark=None)
    req = InsightsRequest(window_size_hrs=24, baseline_hours=168)

    client.gate.clear()
    client._fail = {"history"}
    assert _insights_body(insights_endpoint(service, req, None, None))["pending"] is True
    client.gate.set()
    _drain_insights_refreshes()
    with pytest.raises(RuntimeError, match="unavailable"):
        insights_endpoint(service, req, None, None)

    client._fail = set()
    monkeypatch.setattr(evaluator, "_COLD_WAIT_SECONDS", 5.0)
    good = _insights_body(insights_endpoint(service, req, None, None))
    assert good["pending"] is False and good["refresh_error"] is None

    skew[0] += 301.0
    client._fail = {"history"}
    insights_endpoint(service, req, None, None)
    _drain_insights_refreshes()
    stale = _insights_body(insights_endpoint(service, req, None, None))
    assert stale["computed_at"] == good["computed_at"] and stale["insights"] == good["insights"]
    assert stale["refresh_error"] == "RuntimeError"


def _hs_service(client: _InsightsClient) -> HighScaleService:
    return HighScaleService(service_id="svc", client=client, cursor_secret=b"s", request_watermark=None)


def test_queued_cold_insights_answer_pending_and_start_their_wait_when_the_scan_begins(
    _insights_clock: list[float], monkeypatch: pytest.MonkeyPatch
) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from backend.high_scale.insights import evaluator

    monkeypatch.setattr(evaluator, "_COLD_POOL", ThreadPoolExecutor(max_workers=1))
    monkeypatch.setattr(evaluator, "_COLD_WAIT_SECONDS", 0.05)
    monkeypatch.setattr(evaluator, "_META_WAIT_SECONDS", 0.05)
    busy = _GatedInsightsClient(gate_meta=True)
    busy.gate.clear()
    req = InsightsRequest(window_size_hrs=24, baseline_hours=168)
    blocker = insights_endpoint(_hs_service(busy), req, None, None)
    assert _insights_body(blocker)["pending"] is True and blocker.insights == []

    client = _InsightsClient()
    for _ in range(3):
        started = monotonic()
        body = _insights_body(insights_endpoint(_hs_service(client), req, None, None))
        assert monotonic() - started < 2.0
        assert body["pending"] is True and body["insights"] == [] and body["computed_at"] == ""
        assert body["window_hours"] == 24 and body["baseline_hours"] == 168
    assert client.calls == []

    busy.gate.set()
    _drain_insights_refreshes()
    done = insights_endpoint(_hs_service(client), req, None, None)
    assert done.is_cached and set(_insight_cards(done)) == EVERY_CARD


def test_cold_insights_are_not_starved_by_prewarms_or_stale_refreshes(
    _insights_clock: list[float], monkeypatch: pytest.MonkeyPatch
) -> None:
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from backend.high_scale.insights import evaluator

    monkeypatch.setattr(evaluator, "_REFRESH_POOL", ThreadPoolExecutor(max_workers=1))
    busy = _GatedInsightsClient(gate_meta=True)
    busy.gate.clear()
    req = InsightsRequest(window_size_hrs=24, baseline_hours=168)
    forced: dict[str, Any] = {}

    def prewarm(name: str, client: _InsightsClient) -> None:
        forced[name] = insights_endpoint(_hs_service(client), req, None, None, force_refresh=True)

    threads = [threading.Thread(target=prewarm, args=("busy", busy))]
    threads[0].start()
    while not evaluator._INSIGHTS_JOBS:
        sleep(0.01)
    queued = _InsightsClient()
    threads.append(threading.Thread(target=prewarm, args=("queued", queued)))
    threads[1].start()
    while len(evaluator._INSIGHTS_JOBS) < 2:
        sleep(0.01)

    for client in (_InsightsClient(), queued):
        response = insights_endpoint(_hs_service(client), req, None, None)
        assert _insights_body(response)["pending"] is False and set(_insight_cards(response)) == EVERY_CARD
    assert sum("insight:history" in sql for sql, _ in queued.calls) == 1

    busy.gate.set()
    for thread in threads:
        thread.join(10)
    assert set(_insight_cards(forced["queued"])) == EVERY_CARD
    assert sum("insight:history" in sql for sql, _ in queued.calls) == 1


def test_insights_failures_are_retried_after_a_forced_refresh_or_once_old(
    _insights_clock: list[float], monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.high_scale.insights import evaluator

    skew = _insights_clock
    req = InsightsRequest(window_size_hrs=24, baseline_hours=168)
    client = _InsightsClient(fail={"history"})
    service = _hs_service(client)
    with pytest.raises(RuntimeError):
        insights_endpoint(service, req, None, None, force_refresh=True)
    client._fail = set()
    assert _insights_body(insights_endpoint(service, req, None, None))["pending"] is False

    other = _GatedInsightsClient(fail={"history"}, gate_meta=True)
    other.gate.clear()
    monkeypatch.setattr(evaluator, "_COLD_WAIT_SECONDS", 0.0)
    monkeypatch.setattr(evaluator, "_META_WAIT_SECONDS", 0.0)
    assert _insights_body(insights_endpoint(_hs_service(other), req, None, None))["pending"] is True
    other.gate.set()
    _drain_insights_refreshes()
    other._fail = set()
    skew[0] += 61.0
    monkeypatch.setattr(evaluator, "_COLD_WAIT_SECONDS", 5.0)
    assert _insights_body(insights_endpoint(_hs_service(other), req, None, None))["pending"] is False


@pytest.mark.no_postgres
def test_insufficient_history_and_missing_fields_or_pop_coords(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    client_short = _InsightsClient(history_hours=29.0)
    cards_short = _insight_cards(_run_insights(client_short))
    assert set(cards_short) == EVERY_CARD
    for insight_id, card in cards_short.items():
        if insight_id in {
            "impossible_distance",
            "low_and_slow",
            "repeated_patterns",
            "repeated_patterns_fp",
            "tail_latency",
            "cache_ttl_mismatch",
            "image_optimization_opportunities",
            "origin_ip_failure",
            "origin_retries",
            "vary_fragmentation",
            "ddos_detection_events",
        }:
            assert card["severity"] == "clean"
        else:
            assert (
                card["severity"] == "info"
                and card["summary"] == "Requires 168h of historical data (only 5.0h available)"
                and card["items"] == []
            )
    assert {k for k in client_short.queries() if not k.startswith("group_")} == {
        "hour_requests",
        "history",
        "history_prior",
        "batch_beaconing",
        "batch_window_url_candidates",
        "origin_ip_failure",
        "impossible_distance",
        "low_and_slow",
        "vary_fragmentation",
        "ddos_detection_events_buckets",
    }  # type: ignore[union-attr]

    from backend.core.catalog import LOG_FIELD_CATALOG

    monkeypatch.setattr(
        "backend.config.active_log_field_ids",
        lambda _cfg: [f["id"] for f in LOG_FIELD_CATALOG if f["id"] not in {"elapsed", "ottfb"}],
    )
    client_no_lat = _InsightsClient()
    cards_no_lat = _insight_cards(_run_insights(client_no_lat))
    for omitted in ("latency_regression", "tail_latency", "pop_latency_regression", "origin_latency_spike"):
        assert omitted not in cards_no_lat and omitted not in client_no_lat.queries()
    assert "error_spikes" in cards_no_lat

    with monkeypatch.context() as m:
        m.setattr(
            "backend.config.active_log_field_ids",
            lambda _cfg: [f["id"] for f in LOG_FIELD_CATALOG if f["id"] not in {"ja4", "ja3"}],
        )
        assert not (FINGERPRINT_DETECTIONS & set(_insight_cards(_run_insights(_InsightsClient()))))
    no_lat_queries = client_no_lat.queries()
    assert "custom_fields['ja4'] != ''" in no_lat_queries[_query_key_for("botnet_grouping", no_lat_queries)][0]
    with monkeypatch.context() as m:
        m.setattr(
            "backend.config.active_log_field_ids",
            lambda _cfg: [f["id"] for f in LOG_FIELD_CATALOG if f["id"] != "ja4"],
        )
        client_ja3 = _InsightsClient()
        _run_insights(client_ja3)
    ja3_queries = client_ja3.queries()
    assert "custom_fields['ja3'] != ''" in ja3_queries[_query_key_for("botnet_grouping", ja3_queries)][0]

    monkeypatch.setattr(
        "backend.utils.pop_utils.get_pop_lat_lon_map",
        lambda: {"SJC": (37.36, -121.93), "SJC'; DROP TABLE x": (1.0, 2.0)},
    )
    client_pop = _InsightsClient()
    _run_insights(client_pop)
    pop_sql = client_pop.queries()["impossible_distance"][0]
    assert "'SJC'" in pop_sql and "DROP TABLE" not in pop_sql

    monkeypatch.setattr("backend.utils.pop_utils.get_pop_lat_lon_map", dict)
    assert "impossible_distance" not in _insight_cards(_run_insights(_InsightsClient()))


@pytest.mark.no_postgres
def test_botnet_uses_enabled_ja3_even_when_ja4_is_stored(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core.catalog import LOG_FIELD_CATALOG

    monkeypatch.setattr("backend.config.load_config", lambda _service_id: {})
    monkeypatch.setattr(
        "backend.config.active_log_field_ids",
        lambda _cfg: [field["id"] for field in LOG_FIELD_CATALOG if field["id"] != "ja4"],
    )
    client = _InsightsClient()
    cards = _insight_cards(_run_insights(client))
    assert "botnet_grouping" in cards
    assert "residential_fingerprint_dispersion" not in cards
    queries = client.queries()
    sql = queries[_query_key_for("botnet_grouping", queries)][0]
    assert "custom_fields['ja3'] != ''" in sql
    assert "custom_fields['ja4'] != ''" not in sql


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("insight_id", "fields"),
    [
        ("waf_signal_spikes", ["waf_sig"]),
        ("region_latency", ["server_region", "elapsed"]),
    ],
)
def test_insights_dispatch_with_minimal_fields(
    monkeypatch: pytest.MonkeyPatch, insight_id: str, fields: list[str]
) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _service_id: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["timestamp", *fields])
    client = _InsightsClient(fields=["timestamp", *fields])

    assert insight_id in _insight_cards(_run_insights(client))
    queries = client.queries()
    assert _query_key_for(insight_id, queries) in queries


def test_insights_failures_masking_asn_and_window_clamping(monkeypatch: pytest.MonkeyPatch) -> None:
    client_fail = _InsightsClient(
        {"error_spikes": [{"url": "/x", "w_rate": 0.9, "b_rate": 0.0, "w_errors": 9, "w_total": 10, "b_total": 99}]},
        fail={"batch_url_perf"},
    )
    cards = _insight_cards(_run_insights(client_fail))
    assert (
        cards["latency_regression"]["severity"] == "error"
        and cards["latency_regression"]["summary"] == "Query failed: RuntimeError"
    )
    assert cards["latency_regression"]["items"] == [] and cards["error_spikes"]["severity"] == "critical"

    with pytest.raises(RuntimeError, match="unavailable"):
        _run_insights(_InsightsClient(fail={"history"}))

    rows = {
        "batch_ip_outlier": [
            {
                "ip": "203.0.113.77",
                "max_bytes": 9000,
                "avg_bytes": 4000.0,
                "rs_w_total": 8,
                "rs_b_p95": 1000.0,
                "rs_b_total": 50,
                "max_reqs": 0,
                "avg_reqs": 0.0,
                "ca_w_total": 0,
                "ca_b_p95": 0.0,
                "ca_b_total": 0,
            }
        ]
    }
    plain = _insight_cards(_run_insights(_InsightsClient(rows)))["request_size_anomaly"]["items"][0]
    masked = _insight_cards(_run_insights(_InsightsClient(rows), mask_ips=True))["request_size_anomaly"]["items"][0]
    assert "203.0.113.77" in json.dumps(plain) and "203.0.113.77" not in json.dumps(masked)

    seen: list[tuple[str, list]] = []
    monkeypatch.setattr(
        "backend.core.fos_client.get_asn_names",
        lambda sid, asns: (seen.append((sid, list(asns))), {7922: "Comcast"})[1],
    )
    asn_rows = [
        {
            "asn": 7922,
            "w_cnt": 90,
            "b_cnt": 5,
            "w_total_all": 120,
            "b_total_all": 1000,
            "w_hosting": 0,
            "w_p_total": 0,
            "b_hosting": 0,
            "b_p_total": 0,
        }
    ]
    asn_card = _insight_cards(_run_insights(_InsightsClient({"batch_asn": asn_rows})))["asn_concentration"]
    assert (
        seen == [("svc", [7922])]
        and asn_card["items"][0]["label"] == "AS7922 (Comcast)"
        and asn_card["severity"] == "critical"
    )

    now = datetime.now(UTC)
    client_clamp = _InsightsClient()
    _run_insights(
        client_clamp,
        clamp_start=(now - timedelta(hours=30)).isoformat(),
        clamp_end=(now - timedelta(hours=2)).isoformat(),
    )
    _, h_params = client_clamp.queries()["history"]
    assert h_params["window_end"] <= now - timedelta(hours=2) + timedelta(seconds=1)
    assert h_params["baseline_start"] >= now - timedelta(hours=30) - timedelta(seconds=1)
    assert h_params["window_start"] >= h_params["baseline_start"]

    client_win = _InsightsClient()
    _run_insights(client_win, window=6.0, baseline=48.0)
    _, w_params = client_win.queries()["error_spikes"]
    assert w_params["window_hours"] == 6.0 and w_params["baseline_hours"] == 48.0
    assert w_params["window_end"] - w_params["window_start"] == pytest.approx(
        timedelta(hours=6), abs=timedelta(seconds=1)
    )
    assert w_params["window_start"] - w_params["baseline_start"] == pytest.approx(
        timedelta(hours=48), abs=timedelta(seconds=1)
    )


class _InsightsDetailClient:
    def __init__(self, *, empty: bool = False) -> None:
        self.calls: list[tuple[str, dict]] = []
        self._empty = empty

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        self.calls.append((sql, params or {}))
        if "cache_collapse_rates" in sql:
            zeros = dict.fromkeys(("w_hits", "w_miss", "w_pass", "w_total", "b_hits", "b_miss", "b_pass", "b_total"), 0)
            return (
                [zeros]
                if self._empty
                else [
                    {
                        **zeros,
                        "w_hits": 10,
                        "w_miss": 30,
                        "w_pass": 10,
                        "w_total": 55,
                        "b_hits": 90,
                        "b_miss": 10,
                        "b_pass": 5,
                        "b_total": 120,
                    }
                ]
            )
        if "cache_collapse_timeline" in sql:
            return (
                []
                if self._empty
                else [
                    {"bucket": "2026-09-14 10:00:00", "total_requests": 40, "real_hits": 10, "misses": 30},
                    {"bucket": datetime(2026, 9, 14, 11, tzinfo=UTC), "total_requests": 4, "real_hits": 0, "misses": 0},
                ]
            )
        if "cache_collapse_misses" in sql:
            return (
                []
                if self._empty
                else [
                    {
                        "timestamp": "2026-09-14 10:59:00.000",
                        "cache": "MISS",
                        "pop": "SJC",
                        "ip": "203.0.113.9",
                        "status": 200,
                    },
                    {
                        "timestamp": datetime(2026, 9, 14, 10, 58, tzinfo=UTC),
                        "cache": "",
                        "pop": "",
                        "ip": "",
                        "status": None,
                    },
                ]
            )
        raise AssertionError(sql)


def _collapse_detail(client: Any, *, mask_ips: bool = False, window: float = 24.0, baseline: float = 168.0):
    req = CacheCollapseDetailRequest(url="/hot", window_size_hrs=window, baseline_hours=baseline)
    service = SimpleNamespace(service_id="svc", client=client)
    return json.loads(cache_collapse_detail_endpoint(service, req, None, None, mask_ips).model_dump_json(by_alias=True))  # type: ignore[arg-type]


@pytest.mark.no_postgres
@pytest.mark.parametrize("baseline_misses, available", [(0, False), (4, True)])
def test_cache_collapse_detail_undefined_and_measured_zero(baseline_misses, available) -> None:
    class Client(_InsightsDetailClient):
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            if "cache_collapse_rates" in sql:
                return [
                    {
                        "w_hits": 0,
                        "w_miss": 2,
                        "w_pass": 0,
                        "w_total": 2,
                        "b_hits": 0,
                        "b_miss": baseline_misses,
                        "b_pass": 4 - baseline_misses,
                        "b_total": 4,
                    }
                ]
            if "cache_collapse_timeline" in sql:
                return [
                    {"bucket": "2026-09-14 10:00:00", "total_requests": 4, "real_hits": 0, "misses": baseline_misses},
                    {"bucket": "2026-09-14 11:00:00", "total_requests": 2, "real_hits": 0, "misses": 2},
                ]
            return []

    result = _collapse_detail(Client())
    assert result["baseline_hit_rate"] == 0.0
    assert result["baseline_hit_rate_defined"] is available
    assert result["window_hit_rate"] == 0.0
    assert result["timeline"][1]["hit_rate"] == 0.0
    assert result["timeline"][1]["hit_rate_defined"] is True
    assert result["timeline"][1]["expected_hits"] == 0.0
    assert result["timeline"][1]["expected_hits_defined"] is available
    assert result["timeline"][0]["hit_rate"] == 0.0
    assert result["timeline"][0]["hit_rate_defined"] is available


@pytest.mark.no_postgres
def test_cache_collapse_detail_timeline_misses_scoping_and_empty() -> None:
    client = _InsightsDetailClient()
    result = _collapse_detail(client)
    assert result["url"] == "/hot" and result["has_data"] is True
    assert result["breakdown"] == {"hits": 10, "misses": 30, "passes": 10, "other": 5}
    assert result["window_hit_rate"] == pytest.approx(25.0) and result["baseline_hit_rate"] == pytest.approx(90.0)
    assert result["window_pass_rate"] == pytest.approx(10 / 55 * 100) and result["baseline_pass_rate"] == pytest.approx(
        5 / 120 * 100
    )
    first = result["timeline"][0]
    assert (
        first["bucket"] == "2026-09-14T10:00:00Z"
        and first["expected_hits"] == pytest.approx(40 * 0.9)
        and first["hit_rate"] == pytest.approx(0.25)
    )
    assert (
        result["timeline"][1]["hit_rate"] == 0.0
        and result["timeline"][1]["bucket"] == "2026-09-14T11:00:00Z"
        and result["clusters"] == []
    )

    plain = result["recent_misses"]
    masked = _collapse_detail(_InsightsDetailClient(), mask_ips=True)["recent_misses"]
    assert plain[0] == {
        "timestamp": "2026-09-14T10:59:00.000Z",
        "cache": "MISS",
        "pop": "SJC",
        "ip": "203.0.113.9",
        "status": 200,
    }
    assert plain[1]["cache"] == "UNKNOWN" and plain[1]["status"] is None and plain[1]["pop"] is None
    assert masked[0]["ip"] != "203.0.113.9"

    assert len(client.calls) == 3
    miss_sql = next(sql for sql, _ in client.calls if "cache_collapse_misses" in sql)
    assert "custom_fields['ts_ms']" in miss_sql
    for sql, params in client.calls:
        assert "url = {url:String}" in sql and params["url"] == "/hot"
        assert "publication_state='visible'" in sql
        assert "high_scale_batch_publications FINAL" not in sql
        assert "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in sql
        assert "event_timestamp >= {scan_start:DateTime64(3)}" in sql and params["service_id"] == "svc"

    empty_res = _collapse_detail(_InsightsDetailClient(empty=True))
    assert empty_res["has_data"] is False and empty_res["timeline"] == [] and empty_res["recent_misses"] == []
    assert empty_res["breakdown"] == {"hits": 0, "misses": 0, "passes": 0, "other": 0}
    assert empty_res["baseline_hit_rate_defined"] is False


@pytest.mark.no_postgres
def test_cache_collapse_recent_misses_respect_precise_window(tmp_path) -> None:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session(str(tmp_path))
    try:
        db.query(
            "CREATE TABLE request_facts (service_id String, publication_state String, batch_id UUID, "
            "event_timestamp DateTime64(3, 'UTC'), custom_fields Map(String, String), "
            "url String, client_ip String) ENGINE=MergeTree ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            "CREATE TABLE high_scale_batch_publications "
            "(service_id String, domain String, generation String, batch_id UUID, "
            "publication_state String, manifest_version UInt64) "
            "ENGINE=ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        batch = "00000000-0000-0000-0000-000000000001"
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc','request','1','{batch}','visible',1)")
        for value in (
            "2026-09-11T18:00:00.499+00:00",
            "2026-09-11T18:00:00.500+00:00",
            "2026-09-11T19:00:00.499+00:00",
            "2026-09-11T19:00:00.500+00:00",
            "2026-09-11T19:00:00.700+00:00",
            "2026-09-11T20:00:00.499+00:00",
            "2026-09-11T20:00:00.500+00:00",
        ):
            dt = datetime.fromisoformat(value)
            millis = int(dt.timestamp() * 1000)
            second = dt.strftime("%Y-%m-%d %H:%M:%S")
            db.query(
                "INSERT INTO request_facts VALUES "
                f"('svc','visible','{batch}','{second}',map('ts_ms','{millis}','cache','MISS'),'/hot','')"
            )
        client = _InsightsDetailClient()
        service = SimpleNamespace(service_id="svc", client=client)
        req = CacheCollapseDetailRequest(url="/hot", window_size_hrs=1, baseline_hours=1)
        cache_collapse_detail_endpoint(service, req, "2026-09-11T18:00:00.500Z", "2026-09-11T20:00:00.500Z")
        sql, params = next(call for call in client.calls if "cache_collapse_misses" in call[0])
        sql = sql.replace("{service_id:String}", "'svc'").replace("{url:String}", "'/hot'")
        for name in ("baseline_start", "scan_start", "window_end"):
            if name in params:
                sql = sql.replace(
                    f"{{{name}:DateTime64(3)}}",
                    f"toDateTime64('{params[name].strftime('%Y-%m-%d %H:%M:%S.%f')}', 3, 'UTC')",
                )
        result = [json.loads(line) for line in str(db.query(sql, "JSONEachRow")).splitlines()]
        assert [row["timestamp"] for row in result] == [
            "2026-09-11 20:00:00.499",
            "2026-09-11 19:00:00.700",
            "2026-09-11 19:00:00.500",
            "2026-09-11 19:00:00.499",
            "2026-09-11 18:00:00.500",
        ]
        rates_sql, _ = next(call for call in client.calls if "cache_collapse_rates" in call[0])
        rates_sql = rates_sql.replace("{service_id:String}", "'svc'").replace("{url:String}", "'/hot'")
        for name in ("baseline_start", "scan_start", "window_start", "window_end"):
            if name in params:
                rates_sql = rates_sql.replace(
                    f"{{{name}:DateTime64(3)}}",
                    f"toDateTime64('{params[name].strftime('%Y-%m-%d %H:%M:%S.%f')}', 3, 'UTC')",
                )
        rates = json.loads(str(db.query(rates_sql, "JSONEachRow")))
        assert rates["w_miss"] == 3 and rates["w_total"] == 3
        assert rates["b_miss"] == 2 and rates["b_total"] == 2
    finally:
        db.close()


@pytest.mark.parametrize(
    ("window", "baseline", "interval"),
    [
        (1.0, 1.0, "INTERVAL 1 MINUTE"),
        (6.0, 6.0, "INTERVAL 5 MINUTE"),
        (24.0, 96.0, "INTERVAL 1 HOUR"),
        (24.0, 168.0, "INTERVAL 4 HOUR"),
    ],
)
def test_cache_collapse_detail_bucket_size_follows_the_lookback(window: float, baseline: float, interval: str) -> None:
    client = _InsightsDetailClient()
    _collapse_detail(client, window=window, baseline=baseline)
    assert interval in next(sql for sql, _ in client.calls if "cache_collapse_timeline" in sql)


def test_high_scale_readers_subminute_windows_do_not_collide_in_memo_cache() -> None:
    from backend.high_scale import cmcd as hs_cmcd
    from backend.high_scale.ingest_controller import service as hs_service
    from backend.models.analytics import SecurityAggregatesRequest

    hs_cmcd._memo.cache.clear()
    hs_performance._perf_memo.cache.clear()
    hs_security._security_memo.cache.clear()
    hs_service._memo.cache.clear()

    w1 = ("2026-09-14T10:00:05Z", "2026-09-14T10:00:30Z")
    w2 = ("2026-09-14T10:00:05Z", "2026-09-14T10:00:55Z")

    class _SubminuteClient:
        def __init__(self) -> None:
            self.calls: list[tuple[str, dict[str, Any]]] = []

        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            self.calls.append((sql, params or {}))
            if "cmcd:probe" in sql:
                return [{"events": 0}]
            return []

    client = _SubminuteClient()
    svc = HighScaleService(
        service_id="svc-submin",
        client=client,
        cursor_secret=b"secret",
        request_watermark=ServingWatermark("svc-submin", "request", 1, None, None, None, None, None, True),
    )

    cmcd_req = SimpleNamespace(filters=None, sections=["overview"], bucket_seconds=300, top_n=10)
    r_cmcd_1 = hs_cmcd.cmcd_aggregates(svc, cmcd_req, *w1, {"overview"}, False)
    r_cmcd_2 = hs_cmcd.cmcd_aggregates(svc, cmcd_req, *w2, {"overview"}, False)
    assert r_cmcd_1["_response_cache"]["state"] == "miss"
    assert r_cmcd_2["_response_cache"]["state"] == "miss"

    r_perf_1 = hs_performance.performance_aggregates(svc, SimpleNamespace(filters={}), *w1, sections={"summary"})
    r_perf_2 = hs_performance.performance_aggregates(svc, SimpleNamespace(filters={}), *w2, sections={"summary"})
    assert r_perf_1.response_cache.state == "miss"
    assert r_perf_2.response_cache.state == "miss"

    r_sec_1 = hs_security.security_aggregates(svc, SecurityAggregatesRequest(sections=["tls_fingerprints"]), *w1)
    r_sec_2 = hs_security.security_aggregates(svc, SecurityAggregatesRequest(sections=["tls_fingerprints"]), *w2)
    assert r_sec_1.response_cache.state == "miss"
    assert r_sec_2.response_cache.state == "miss"

    calls_before_assets = len(client.calls)
    hs_service.assets_aggregates(svc, SimpleNamespace(filters={}), *w1)
    calls_after_w1 = len(client.calls)
    hs_service.assets_aggregates(svc, SimpleNamespace(filters={}), *w2)
    calls_after_w2 = len(client.calls)
    assert calls_after_w1 > calls_before_assets
    assert calls_after_w2 > calls_after_w1


def test_dashboard_uses_half_open_window_excluding_exact_end_time() -> None:
    start = datetime(2026, 10, 23, 0, 20, 0, tzinfo=UTC)
    end = datetime(2026, 10, 23, 0, 21, 0, tzinfo=UTC)
    client = PredicateClient(
        [
            start,
            start + timedelta(seconds=30),
            end,
            end + timedelta(seconds=15),
        ]
    )
    try:
        service = HighScaleService(
            service_id="svc",
            client=client,
            cursor_secret=b"secret",
            request_watermark=ServingWatermark("svc", "request", 1, start, end, None, None, None, True),
        )
        res = aggregates(
            service,
            AggregatesRequest(
                fields=["url", "country"],
                sections=["core", "topten"],
                chart_metric="requests",
                chart_interval="1 minute",
            ),
            start.isoformat(),
            end.isoformat(),
        )
        assert res.total_rows == res.total_rows_total == 2
        assert res.data["url"].total == 2 and sum(r.count for r in res.data["url"].top) == 2
        assert sum(r.count for r in res.map_data) == 2
        assert sum(r.value for r in res.time_series) == 2

        fv = dashboard.field_values(
            service,
            FieldValuesRequest(field="url", limit=10),
            start.isoformat(),
            end.isoformat(),
        )
        assert sum(v.count for v in fv.values) == 2
    finally:
        client.db.close()


def test_top_bots_unfiltered_reads_request_aggregates_and_filtered_reads_facts() -> None:
    class _RecordingClient:
        def __init__(self) -> None:
            self.queries: list[str] = []

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            self.queries.append(sql)
            return []

    unfiltered_client = _RecordingClient()
    security.top_bots(
        SimpleNamespace(service_id="svc-bot", client=unfiltered_client),
        SimpleNamespace(filters={}),
        "2026-01-01T00:00:00Z",
        "2026-01-02T00:00:00Z",
    )
    ua_queries = [q for q in unfiltered_client.queries if "hs_security:top_bots_ua" in q]
    assert len(ua_queries) == 1
    assert "FROM request_aggregates" in ua_queries[0]
    assert "dimension='ua'" in ua_queries[0]
    assert "FROM request_facts" not in ua_queries[0]

    filtered_client = _RecordingClient()
    security.top_bots(
        SimpleNamespace(service_id="svc-bot", client=filtered_client),
        SimpleNamespace(filters={"country": {"mode": "include", "values": ["US"]}}),
        "2026-01-01T00:00:00Z",
        "2026-01-02T00:00:00Z",
    )
    filtered_ua_queries = [q for q in filtered_client.queries if "hs_security:top_bots_ua" in q]
    assert len(filtered_ua_queries) == 1
    assert "FROM request_facts" in filtered_ua_queries[0]


def test_watermark_and_header_metrics_ttl_caches_reuse_results() -> None:
    from backend.high_scale.ingest_controller.service import _watermark
    from backend.utils.bounded_cache import CacheRegistry

    CacheRegistry.clear_all()
    calls: list[str] = []

    class _CountingClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "AS row_id" in sql:
                return [{"edge": "last", "event_timestamp": "2026-01-02T00:00:00Z", "row_id": "evt-1"}]
            return [
                {
                    "domain": domain,
                    "part": "all",
                    "total_rows": 100,
                    "earliest_log_at": "2026-01-01T00:00:00Z",
                    "latest_log_at": "2026-01-02T00:00:00Z",
                }
                for domain in ("request", "rum_vitals", "rum_errors")
            ]

    client = _CountingClient()
    wm1 = _watermark(client, "svc-cache", "request", owner_epoch=1)
    wm2 = _watermark(client, "svc-cache", "request", owner_epoch=1)
    assert wm1 == wm2
    assert len(calls) == 1

    calls.clear()
    svc = SimpleNamespace(service_id="svc-cache", client=client)
    hm1 = header_metrics(svc)  # type: ignore[arg-type]
    hm2 = header_metrics(svc)  # type: ignore[arg-type]
    assert hm1 == hm2
    assert len(calls) == 1
    assert "UNION ALL" in calls[0]


@pytest.mark.no_postgres
def test_header_metrics_default_ttl_and_swr_avoids_foreground_queries(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import dashboard as hs_dashboard
    from backend.utils.bounded_cache import CacheRegistry
    from backend.utils.telemetry.metrics import clear_queries, get_queries

    CacheRegistry.clear_all()
    assert hs_dashboard._HS_HEADER_METRICS_CACHE_TTL == 15.0

    calls = {"count": 0}
    refresh_done = Event()

    class _SwrClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            calls["count"] += 1
            get_queries().append({"sql": sql, "time_ms": 1.0, "engine": "ClickHouse"})
            if calls["count"] > 1:
                refresh_done.set()
            total = 100 if calls["count"] <= 1 else 250
            return [
                {
                    "domain": domain,
                    "part": "all",
                    "total_rows": total,
                    "earliest_log_at": "2026-01-01T00:00:00Z",
                    "latest_log_at": "2026-01-02T00:00:00Z",
                }
                for domain in ("request", "rum_vitals", "rum_errors")
            ]

    svc = SimpleNamespace(service_id="svc-swr", client=_SwrClient())
    hm_cold = header_metrics(svc)  # type: ignore[arg-type]
    assert hm_cold["request"]["total_rows"] == 100
    assert calls["count"] == 1

    monkeypatch.setattr(hs_dashboard, "_FORCE_SWR_IN_TESTS", True)
    hs_dashboard._header_metrics_cache._cache.clear()

    clear_queries()
    hm_swr = header_metrics(svc)  # type: ignore[arg-type]
    fg_queries = list(get_queries())

    assert hm_swr["request"]["total_rows"] == 100
    assert len(fg_queries) == 0
    assert refresh_done.wait(timeout=2.0)
    sleep(0.05)
    hm_fresh = header_metrics(svc)  # type: ignore[arg-type]
    assert hm_fresh["request"]["total_rows"] == 250


def test_resolve_window_only_fetches_status_for_auto_range() -> None:
    from backend.core.request_context import RequestContext

    dummy_ctx = SimpleNamespace(
        source={"name": "svc-test", "service_id": "svc-test"},
        clamp=lambda s, e: (s, e),
    )
    with patch("backend.config.get_status") as mock_status:
        mock_status.return_value = {"earliest_log_at": "2026-01-01T00:00:00Z"}
        RequestContext.resolve_window(
            dummy_ctx,  # type: ignore[arg-type]
            SimpleNamespace(
                range_token="24h",
                anchor="2026-01-02T00:00:00Z",
                start_time=None,
                end_time=None,
            ),
        )
        assert mock_status.call_count == 0
        RequestContext.resolve_window(
            dummy_ctx,  # type: ignore[arg-type]
            SimpleNamespace(
                range_token="auto",
                anchor="2026-01-02T00:00:00Z",
                start_time=None,
                end_time=None,
            ),
        )
        assert mock_status.call_count == 1


def test_filtered_request_normalizes_list_shorthand_and_range_alias() -> None:
    from backend.models.analytics import AggregatesRequest

    req = AggregatesRequest.model_validate(
        {
            "range": "24h",
            "filters": {
                "country": ["US"],
                "cache": ["HIT"],
                "filter_mode": "exclude",
            },
        }
    )
    assert req.range_token == "24h"
    assert req.filters["country"].mode == "exclude"
    assert req.filters["country"].values == ["US"]
    assert req.filters["cache"].mode == "exclude"
    assert req.filters["cache"].values == ["HIT"]
    assert "filter_mode" not in req.filters


@pytest.mark.no_postgres
def test_hourly_rollup_stitching_and_fallback() -> None:
    from datetime import UTC, datetime

    from backend.high_scale.aggregate_query import (
        can_use_hourly_rollup,
        query_clickhouse_aggregates_batch,
    )

    queries: list[str] = []

    class _HourlyClient:
        enable_hourly_rollups = True

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            queries.append(sql)
            if "AS aggregate_count" in sql:
                return [{"dimension": "country", "value": "US", "aggregate_count": 42}]
            return [{"dimension": "country", "total_count": 42}]

    client = _HourlyClient()
    st = datetime(2026, 1, 1, 0, 15, tzinfo=UTC)
    et = datetime(2026, 1, 2, 0, 45, tzinfo=UTC)
    wm = ServingWatermark(
        "svc-1h",
        "request",
        1,
        datetime(2025, 12, 31, 0, 0, tzinfo=UTC),
        datetime(2026, 1, 3, 0, 0, tzinfo=UTC),
        "cursor",
        "evt-1",
        "evt-1",
        True,
    )
    assert can_use_hourly_rollup(client, "request", st, et) is not None
    assert can_use_hourly_rollup(client, "request", st, st + timedelta(minutes=90)) is None
    assert can_use_hourly_rollup(client, "request", st, st + timedelta(minutes=119)) == (
        st.replace(hour=1, minute=0),
        st.replace(hour=2, minute=0),
    )
    aligned = st.replace(hour=1, minute=0)
    assert can_use_hourly_rollup(client, "request", aligned, aligned + timedelta(hours=1)) == (
        aligned,
        aligned + timedelta(hours=1),
    )
    assert can_use_hourly_rollup(client, "request", aligned, aligned + timedelta(minutes=90)) == (
        aligned,
        aligned + timedelta(hours=1),
    )
    assert can_use_hourly_rollup(client, "request", st, st + timedelta(hours=2)) == (
        st.replace(hour=1, minute=0),
        st.replace(hour=2, minute=0),
    )

    res = query_clickhouse_aggregates_batch(
        client,
        service_id="svc-1h",
        domain="request",
        dimensions=["country", "client_ip"],
        start=st,
        end=et,
        watermark=wm,
    )
    assert res["country"].request_count == 42
    assert len(queries) == 2
    assert any("FROM request_aggregates_1h" in q and "UNION ALL" in q for q in queries)
    rollup_queries = [q for q in queries if "FROM request_aggregates_1h" in q]
    assert rollup_queries
    assert all(
        "batch_id = toUUID(" not in q
        and "batch_id IN" in q
        and "high_scale_batch_publications FINAL" not in q
        and "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in q
        for q in rollup_queries
    )


@pytest.mark.no_postgres
def test_hourly_rollup_fence_has_no_nil_batch_exemption() -> None:
    from backend.high_scale._common import visible_rollup_publication_fence_sql

    fence = visible_rollup_publication_fence_sql("request_aggregate")

    assert fence.startswith("batch_id IN (SELECT batch_id FROM high_scale_batch_publications ")
    assert "FINAL" not in fence
    assert "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in fence
    assert "domain='request_aggregate'" in fence


@pytest.mark.no_postgres
def test_legacy_range_shorthand() -> None:
    from backend.models.admin.high_scale import HighScaleRequestFactRequest
    from backend.models.analytics.origin import OriginAggregatesRequest, OriginTimeseriesRequest

    req_ts = OriginTimeseriesRequest.model_validate({"service_id": "svc-1", "range": "24h"})
    assert req_ts.start_time is not None and req_ts.end_time is not None

    req_agg = OriginAggregatesRequest.model_validate({"service_id": "svc-1", "range": "24h"})
    assert req_agg.range_token == "24h"

    req_facts = HighScaleRequestFactRequest.model_validate({"service_id": "svc-1", "range": "30d"})
    assert req_facts.start_time is not None and req_facts.end_time is not None


@pytest.mark.no_postgres
def test_fast_publication_fence_sessions_index_fast_and_filtered_bundle_optimizations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale import _common as hs_common
    from backend.high_scale import dashboard as hs_dashboard
    from backend.models.analytics import AggregatesRequest

    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    class _RealTransport:
        pass

    class _RealHttp:
        _transport = _RealTransport()

    queries: list[str] = []

    class _RealClient:
        _http = _RealHttp()

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            queries.append(sql)
            if "countIf(publication_state != 'visible')" in sql:
                return [{"non_vis": 0, "tot": 100}]
            if "approx_top_kIf" in sql:
                return [
                    {
                        "__total_count__": 50,
                        "_f_url": [{"item": "/home", "count": 50}],
                        "_f_country": [{"item": "US", "count": 50}],
                        "_f_ua": [{"item": "Googlebot/2.1", "count": 20}],
                        "__ngwaf_bot__": [{"item": "googlebot\x1fsearch", "count": 20}],
                        "__ts_buckets__": [{"item": datetime(2026, 1, 1, 12, 0, tzinfo=UTC), "count": 50}],
                    }
                ]
            if "SELECT pair.1 AS field_name" in sql:
                return [
                    {"field_name": "url", "v": "/home", "c": 50},
                    {"field_name": "country", "v": "US", "c": 50},
                    {"field_name": "ua", "v": "Googlebot/2.1", "c": 20},
                    {"field_name": "__ngwaf_bot__", "v": "googlebot\x1fsearch", "c": 20},
                ]
            if "_bucket_cnt" in sql:
                return [{"bucket_start": datetime(2026, 1, 1, 12, 0, tzinfo=UTC), "value": 50, "_bucket_cnt": 50}]
            if "sessions:page" in sql:
                return [
                    {
                        "ip": "203.0.113.7",
                        "ja4": "t13d",
                        "jid": 0,
                        "needs_fallback": 0,
                        "session_start": datetime(2026, 1, 1, 10, 0, tzinfo=UTC),
                        "session_end": datetime(2026, 1, 1, 10, 5, tzinfo=UTC),
                        "req_count": 10,
                        "reqs_4xx": 0,
                        "reqs_5xx": 0,
                        "total_bytes": 0,
                        "edge_count": 1,
                        "shield_count": 0,
                        "has_rtt_row": 1,
                        "has_edge_sid_row": 1,
                        "streaming_reqs": 1,
                        "sid": 1,
                        "flagged": False,
                        "is_streaming": True,
                        "total_sessions": 1,
                        "any_rtt": 1,
                        "any_ja4": 1,
                        "any_edge": 1,
                        "any_edge_sid": 1,
                        "any_cmcd": 1,
                    }
                ]
            if "sessions:enrich" in sql:
                return [
                    {
                        "row_idx": 0,
                        "en_asn": 15169,
                        "en_country": "US",
                        "en_unique_urls": 5,
                        "en_ua": "Mozilla/5.0",
                        "en_median_rtt_ms": 12.5,
                        "en_edge_sid": "es-1",
                        "en_reqs_4xx": 5,
                        "en_reqs_5xx": 1,
                        "en_status_known": 10,
                        "en_total_bytes": 4096,
                        "en_edge_count": 8,
                        "en_shield_count": 2,
                        "en_streaming_reqs": 3,
                    }
                ]
            return []

    client = _RealClient()
    clauses = hs_common.visible_fact_clauses("request", client=client, service_id="svc-fast")
    assert clauses == [
        "service_id={service_id:String}",
        "publication_state='visible'",
        "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
        "WHERE service_id={service_id:String} AND domain='request' "
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')",
    ]
    assert (
        hs_common.visible_publication_fence_sql("request", client=client, service_id="svc-fast")
        == "publication_state='visible' AND batch_id IN (SELECT batch_id FROM "
        "high_scale_batch_publications WHERE service_id={service_id:String} "
        "AND domain='request' "
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
    )

    wm = SimpleNamespace(
        coverage_start=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
        coverage_end=datetime(2026, 1, 2, 0, 0, tzinfo=UTC),
        last_visible_event_id="evt-1",
    )
    svc = SimpleNamespace(service_id="svc-fast", client=client, watermark_for=lambda _d: wm)
    queries.clear()
    bundle_res = hs_dashboard.bundle(
        svc,  # type: ignore[arg-type]
        AggregatesRequest(filters={"country": ["US"]}, fields=["url", "country", "ua"]),
        "2026-01-01T00:00:00Z",
        "2026-01-02T00:00:00Z",
    )
    assert bundle_res["aggregates"].total_rows == 50
    assert all(
        "high_scale_batch_publications FINAL" not in q
        and "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in q
        for q in queries
        if "FROM request_facts" in q or "FROM request_aggregates" in q
    )
    assert not any("/* hs_security:top_bots_ua */" in q for q in queries)

    wm.last_visible_event_id = "evt-2"
    queries.clear()
    bundle_res_warm = hs_dashboard.bundle(
        svc,  # type: ignore[arg-type]
        AggregatesRequest(filters={"country": ["US"]}, fields=["url", "country", "ua"]),
        "2026-01-01T00:00:00Z",
        "2026-01-02T00:00:00Z",
    )
    assert bundle_res_warm["aggregates"].total_rows == 50
    assert len(queries) == 0

    queries.clear()
    sess_res = sessions_endpoint(
        svc,  # type: ignore[arg-type]
        SessionsRequest(sort_by="req_count", sort_dir="desc", min_reqs_flag=100, min_4xx_pct_flag=20.0),
        "2026-01-01T00:00:00Z",
        "2026-01-02T00:00:00Z",
    )
    s0 = sess_res["sessions"][0]
    assert s0["reqs_4xx"] == 5 and s0["total_bytes"] == 4096 and s0["flagged"] is True and s0["is_streaming"] is True


@pytest.mark.no_postgres
def test_sessions_long_window_avoids_minute_stride_sampling_and_decoder_expands_vcl_codes() -> None:
    from backend.high_scale.archive import ArchiveSourceObject
    from backend.high_scale.query import decode_source_object

    decoded = decode_source_object(
        ArchiveSourceObject(
            service_id="svc",
            domain="request",
            object_key="raw/request/sample.jsonl",
            checksum="abc",
            size_bytes=100,
        ),
        b'{"timestamp":"2026-10-18T12:00:00Z","url":"/a","ip":"1.2.3.4","p_type":"H","c_speed":"B","p_desc":"v"}\n',
        transform_version="v1",
    )
    assert len(decoded.events) == 1
    ev = decoded.events[0]
    assert ev["p_type"] == "hosting"
    assert ev["c_speed"] == "broadband"
    assert ev["p_desc"] == "vpn"

    class _RealChSessClient(_SessClient):
        def __init__(self):
            super().__init__(
                rows=[
                    {
                        "ip": "203.0.113.7",
                        "ja4": "ja4-a",
                        "session_start": "2026-10-18T00:00:00Z",
                        "session_end": "2026-10-18T00:05:00Z",
                        "req_count": 7,
                        "total_sessions": 1,
                    }
                ]
            )
            self._http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            self.calls.append((sql, params or {}))
            if "request_aggregates_1h_v2_marker" in sql or "request_aggregates" in sql:
                return []
            if "sessions:page" in sql:
                return [{**r, "jid": 0, "needs_fallback": 0} for r in self._rows]
            if "sessions:enrich" in sql:
                return [
                    {
                        "row_idx": 0,
                        "en_req_count": 7,
                        "en_session_start": "2026-10-18T00:00:00Z",
                        "en_session_end": "2026-10-18T00:05:00Z",
                        "en_asn": 15169,
                        "en_country": "US",
                        "en_unique_urls": 3,
                        "en_ua": "Mozilla/5.0",
                        "en_median_rtt_ms": 5.0,
                        "en_edge_sid": "",
                        "en_reqs_4xx": 1,
                        "en_reqs_5xx": 0,
                        "en_status_known": 7,
                        "en_total_bytes": 1000,
                        "en_edge_count": 7,
                        "en_shield_count": 0,
                        "en_streaming_reqs": 0,
                    }
                ]
            raise AssertionError(sql)

    client = _RealChSessClient()
    res = sessions_endpoint(
        SimpleNamespace(service_id="svc-exact", client=client),  # type: ignore[arg-type]
        SessionsRequest(sort_by="req_count", sort_dir="desc"),
        "2026-10-18T00:00:00Z",
        "2026-10-18T12:00:00Z",
    )
    for sql, _ in client.calls:
        assert "toMinute(event_timestamp) %" not in sql
        assert "toStartOfMinute(event_timestamp) IN" not in sql
    assert res["sessions"][0]["req_count"] == 7
    assert res["sessions"][0]["reqs_4xx"] == 1


@pytest.mark.no_postgres
def test_enrich_paginated_sessions_bounds_clickhouse_http_form_fields_at_limit_500() -> None:
    rows = [
        {
            "ip": f"198.51.{i // 250}.{(i % 250) + 1}",
            "ja4": f"t13d_{i:04d}",
            "session_start": "2026-10-18T00:00:00Z",
            "session_end": "2026-10-18T00:05:00Z",
            "req_count": 1000 - i,
            "total_sessions": 500,
        }
        for i in range(500)
    ]

    class _Limit500Client(_SessClient):
        def __init__(self) -> None:
            super().__init__(rows=rows)
            self._http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            self.calls.append((sql, params or {}))
            if "request_aggregates_1h_v2_marker" in sql or "request_aggregates" in sql:
                return []
            if "sessions:page" in sql:
                return [{**r, "jid": 0, "needs_fallback": 0} for r in self._rows]
            if "sessions:enrich" in sql:
                return []
            raise AssertionError(sql)

    client = _Limit500Client()
    sessions_endpoint(
        SimpleNamespace(service_id="svc-500", client=client),  # type: ignore[arg-type]
        SessionsRequest(sort_by="req_count", sort_dir="desc", limit=500),
        "2026-10-18T00:00:00Z",
        "2026-10-18T12:00:00Z",
    )
    enrich_sql, enrich_params = client.sql("sessions:enrich")
    assert len(enrich_params) < 30
    assert all(len(str(v).encode("utf-8")) < 65536 for v in enrich_params.values())
    assert len(enrich_sql.encode("utf-8")) < 65536


@pytest.mark.no_postgres
def test_insights_weighted_fact_sql_scopes_sample_weight_and_propagates_ctes(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.insights.sql_queries import _base_sql

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    client = _InsightsClient()
    _run_insights(client)
    queries = client.queries()
    timeout_sql = _base_sql(DETECTIONS["timeout_split"], "timeout_split", weight_counts=True)

    crawler_sql = _base_sql(DETECTIONS["crawler_disparity"], "crawler_disparity", weight_counts=True)
    for insight_id, sql in (
        ("impossible_distance", queries["impossible_distance"][0]),
        ("crawler_disparity", crawler_sql),
        ("stale_browser_version", queries["stale_browser_version"][0]),
        ("shield_path_degradation", queries["shield_path_degradation"][0]),
        ("timeout_split", timeout_sql),
    ):
        if insight_id in ("stale_browser_version", "shield_path_degradation"):
            if insight_id == "stale_browser_version":
                assert "_sample_weight" not in sql.split("FROM request_facts", 1)[1]
                assert sql.count("sumIf(") == 2 and "AS w_reqs" in sql and "AS b_reqs" in sql
            else:
                assert "sumIf(_sample_weight, is_w)" in sql
                assert ", e.4 AS _sample_weight" in sql
                assert "_sample_weight" not in sql.split("FROM request_facts", 1)[1].split("grp AS (", 1)[0]
            continue
        base_idx = sql.index("base AS (")
        body_idx = sql.index(")  , ", base_idx)
        base_cte = sql[base_idx:body_idx]
        body = sql[body_idx:]
        for guard_part in base_cte.split("FROM request_facts")[1:]:
            assert "_sample_weight" not in guard_part, insight_id
        assert "sum(_sample_weight)" in body or "sumIf(_sample_weight" in body, insight_id

    assert (
        "sum(_sample_weight)"
        in queries["impossible_distance"][0].split("grouped AS (", 1)[1].split("with_pops AS (", 1)[0]
    )
    for cte_prefix in ("with_pops AS (", "flagged AS ("):
        segment = queries["impossible_distance"][0].split(cte_prefix, 1)[1].split(" FROM ", 1)[0]
        assert "_grp_w" in segment
    for cte_prefix in ("pre AS (", "tagged AS (", "classified AS ("):
        segment = crawler_sql.split(cte_prefix, 1)[1].split(" FROM ", 1)[0]
        assert "_sample_weight" in segment
    assert "sum(_sample_weight)" in queries["crawler_disparity_candidates"][0]
    assert ", e.4 AS _sample_weight" in queries["shield_path_degradation"][0]
    assert "_sample_weight" in timeout_sql.split("prepared AS (", 1)[1].split(" FROM ", 1)[0]


@pytest.mark.no_postgres
def test_header_metrics_skips_rum_tables_when_disabled_and_uses_unpublished_clause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.core.clickhouse.client import PendingBatchSnapshot
    from backend.high_scale import dashboard as hs_dashboard
    from tests.high_scale._ch_test_helpers import FakeRealCHClient

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {"rum_enabled": False})
    client = FakeRealCHClient(
        lambda _sql, _params: [
            {
                "domain": "request",
                "part": "all",
                "total_rows": 42,
                "earliest_log_at": "2026-12-17T10:00:00Z",
                "latest_log_at": "2026-12-17T11:00:00Z",
            }
        ],
        pending=PendingBatchSnapshot(datetime(2026, 12, 17, 11, tzinfo=UTC), {}),
    )
    client.unpublished_batch_clause = lambda sid, dom, p: (  # type: ignore[attr-defined]
        f"batch_id IN (SELECT toUUID(batch_id) FROM high_scale_batch_publications PREWHERE updated_at >= '2026-12-17 10:59:00' WHERE service_id = {{service_id:String}} AND domain = {{{p}:String}})"
    )
    hs_dashboard._header_metrics_cache._cache.clear()
    metrics = header_metrics(
        HighScaleService(service_id="svc-no-rum", client=client, cursor_secret=b"s", request_watermark=None)
    )
    assert metrics["request"]["total_rows"] == 42
    assert metrics["rum"] == {"earliest_log_at": None, "latest_log_at": None, "total_rows": 0, "last_sync_at": None}
    assert len(client.calls) == 3
    meta_sql, parts_sql, extent_sql = client.calls[0][0], client.calls[1][0], client.calls[2][0]
    assert "high_scale_batch_publications" in meta_sql
    assert "PREWHERE service_id = {service_id:String} AND publication_state = 'pending'" in meta_sql
    assert "high_scale_batch_publications FINAL" not in meta_sql
    assert "system.parts" in parts_sql
    assert "rum_vitals_facts" not in meta_sql and "rum_error_facts" not in meta_sql
    assert "rum_vitals_facts" not in parts_sql and "rum_error_facts" not in parts_sql
    assert "rum_vitals_facts" not in extent_sql and "rum_error_facts" not in extent_sql
    assert "high_scale_batch_publications FINAL" not in extent_sql
    assert "AS part" in extent_sql and "unpublished" not in extent_sql


@pytest.mark.no_postgres
def test_query_request_facts_rewrites_publication_fence_when_client_supports_it() -> None:
    t0, t1 = datetime(2026, 9, 11, 20, 0, tzinfo=UTC), datetime(2026, 9, 11, 21, 0, tzinfo=UTC)
    seen_rewrite: list[tuple[str, dict[str, Any]]] = []

    class _RewritingClient(_Client):
        def rewrite_publication_fence(self, sql: str, params: dict[str, Any] | None = None) -> str:
            seen_rewrite.append((sql, dict(params or {})))
            return "(batch_id NOT IN (toUUID('00000000-0000-0000-0000-0000000000aa')))"

    client = _RewritingClient([_row(1, "event-1")])
    page = query_request_facts(
        client,
        service_id="svc",
        start=t0,
        end=t1,
        cursor_secret=b"secret",
        watermark=_watermark(),
        limit=10,
        now=datetime(2026, 9, 11, 20, 6, tzinfo=UTC),
    )
    assert len(page.rows) == 1
    assert len(seen_rewrite) == 1
    assert "high_scale_batch_publications" in seen_rewrite[0][0]
    assert seen_rewrite[0][1]["service_id"] == "svc"
    assert "(batch_id NOT IN (toUUID('00000000-0000-0000-0000-0000000000aa')))" in client.sql
    assert "high_scale_batch_publications" not in client.sql
