"""Unit and chdb parity tests for ``HIGH_SCALE_AGG_V2_READ`` across all 18 ``request_aggregates`` read sites."""

from __future__ import annotations

import json
import re
import threading
from collections.abc import Mapping, Sequence
from concurrent.futures import Future
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest

from backend.core.clickhouse.constants import (
    REQUEST_AGGREGATES_TABLE,
    REQUEST_AGGREGATES_V2_TABLE,
    agg_v2_read_enabled,
    request_aggregates_read_table,
)
from backend.high_scale import aggregate_query as aq
from backend.high_scale import dashboard as hs_dashboard
from backend.high_scale import hourly_rollup as hr
from backend.high_scale import network as hs_network
from backend.high_scale import security as hs_security
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.ingest_controller import HighScaleService
from backend.models.analytics import AggregatesRequest, NetworkHealthRequest

_BARE_V1_RE = re.compile(r"\brequest_aggregates\b")
_V2_RE = re.compile(r"\brequest_aggregates_v2\b")
_SERVICE_ID = "svc-agg-v2"
_BATCH_VISIBLE = "11111111-1111-1111-1111-111111111111"
_BATCH_PENDING = "22222222-2222-2222-2222-222222222222"


def _watermark(service_id: str = _SERVICE_ID) -> ServingWatermark:
    return ServingWatermark(
        service_id=service_id,
        domain="request",
        owner_epoch=1,
        coverage_start=datetime(2026, 12, 20, 0, 0, tzinfo=UTC),
        coverage_end=datetime(2026, 12, 20, 6, 0, tzinfo=UTC),
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=None,
        exact=True,
    )


def _clear_caches() -> None:
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()
    hs_network._network_memo.cache.clear()
    hs_network._network_model_cache.clear()
    hs_network._network_json_cache.clear()


class _RecordingRealClient:
    """ClickHouse client double that activates real-CH and hourly-rollup SQL paths."""

    enable_hourly_rollups = True

    def __init__(self, handler: Any = None) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.inserted: list[tuple[str, list[str], list[tuple[Any, ...]]]] = []
        self._handler = handler
        self._http = SimpleNamespace(_transport=SimpleNamespace())

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: Mapping[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        del settings
        bound = dict(params or {})
        self.calls.append((sql, bound))
        if callable(self._handler):
            return self._handler(sql, bound)
        return []

    def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> None:
        self.inserted.append((table, list(columns), list(rows)))


def _ch_service(client: Any) -> HighScaleService:
    return HighScaleService(
        service_id=_SERVICE_ID,
        client=client,
        cursor_secret=b"secret",
        request_watermark=_watermark,
    )


def _assert_sql_pair(label: str, off_sqls: list[str], on_sqls: list[str], *, min_refs: int = 1) -> None:
    off_refs = sum(len(_BARE_V1_RE.findall(sql)) for sql in off_sqls)
    on_v2_refs = sum(len(_V2_RE.findall(sql)) for sql in on_sqls)
    on_v1_refs = sum(len(_BARE_V1_RE.findall(sql)) for sql in on_sqls)
    assert off_refs >= min_refs, f"{label}: expected >= {min_refs} v1 refs when OFF, got {off_refs}: {off_sqls}"
    assert all(not _V2_RE.search(sql) for sql in off_sqls), f"{label}: unexpected v2 ref when OFF: {off_sqls}"
    assert on_v1_refs == 0, f"{label}: leaked v1 ref when ON: {on_sqls}"
    assert on_v2_refs == off_refs, f"{label}: expected {off_refs} v2 refs when ON, got {on_v2_refs}: {on_sqls}"
    normalized_on = [_V2_RE.sub(REQUEST_AGGREGATES_TABLE, sql) for sql in on_sqls]
    assert normalized_on == off_sqls, f"{label}: SQL changed beyond table swap"


def _capture_site_sqls(label: str) -> dict[str, list[str]]:
    """Run every read site once against a recording client and return emitted SQL referencing aggregates."""
    _clear_caches()
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    edge_start = datetime(2026, 12, 20, 0, 30, tzinfo=UTC)
    edge_end = datetime(2026, 12, 20, 3, 30, tzinfo=UTC)
    min_start = datetime(2026, 12, 20, 1, 0, tzinfo=UTC)
    min_end = datetime(2026, 12, 20, 1, 30, tzinfo=UTC)
    hour = datetime(2026, 12, 20, 2, 0, tzinfo=UTC)
    out: dict[str, list[str]] = {}

    def _run_case(name: str, fn: Any, handler: Any = None) -> None:
        _clear_caches()
        client = _RecordingRealClient(handler)
        fn(client)
        out[name] = [sql for sql, _ in client.calls if _BARE_V1_RE.search(sql) or _V2_RE.search(sql)]

    if label == "all":
        # aggregate_query.py:105 (minute single & batch)
        _run_case(
            "aq_single_minute",
            lambda c: aq.query_clickhouse_aggregate(
                c,
                aq.AggregateRequest(
                    service_id=_SERVICE_ID, domain="request", start=min_start, end=min_end, dimension="url"
                ),
                watermark=_watermark(),
                now=now,
            ),
        )
        _run_case(
            "aq_batch_minute",
            lambda c: aq.query_clickhouse_aggregates_batch(
                c,
                service_id=_SERVICE_ID,
                domain="request",
                dimensions=["url", "country"],
                start=min_start,
                end=min_end,
                watermark=_watermark(),
                now=now,
            ),
        )
        # aggregate_query.py:222 (hourly_rollup_v2_sql)
        out["aq_hourly_rollup_v2_sql"] = [
            aq.hourly_rollup_v2_sql(select="dimension, value, request_count", where="dimension='url'")
        ]
        # aggregate_query.py:386,390 (single hourly + edge tot_union and top_union)
        _run_case(
            "aq_single_hourly_edge",
            lambda c: aq.query_clickhouse_aggregate(
                c,
                aq.AggregateRequest(
                    service_id=_SERVICE_ID, domain="request", start=edge_start, end=edge_end, dimension="url"
                ),
                watermark=_watermark(),
                now=now,
            ),
        )
        # aggregate_query.py:631,672 (batch hourly fast + heavy with edge)
        _run_case(
            "aq_batch_hourly_edge",
            lambda c: aq.query_clickhouse_aggregates_batch(
                c,
                service_id=_SERVICE_ID,
                domain="request",
                dimensions=["country", "url"],
                start=edge_start,
                end=edge_end,
                watermark=_watermark(),
                now=now,
            ),
        )
        # hourly_rollup.py:242,276,350,418
        _run_case("hr_digest", lambda c: hr.compute_hour_digest(c, _SERVICE_ID, hour))
        _run_case("hr_unpublished", lambda c: hr.has_unpublished_batch_in_hour(c, _SERVICE_ID, hour))
        _run_case(
            "hr_build_hour",
            lambda c: hr.build_hour(c, _SERVICE_ID, hour, now=now),
            handler=lambda sql, _p: (
                [{"pub_count": 1, "pub_xor": 5}]
                if "AS pub_count" in sql
                else (
                    [{"dimension": "status"}]
                    if "SELECT DISTINCT dimension" in sql
                    else (
                        [
                            {
                                "source_rows": 2,
                                "total_requests": 5,
                                "status_requests": 3,
                                "batch_count": 1,
                                "batch_xor": 9,
                            }
                        ]
                        if "batch_xor" in sql
                        else (
                            [{"status_requests": 3, "status_w_requests": 3.0}]
                            if "sum(request_count) AS status_requests" in sql
                            else []
                        )
                    )
                )
            ),
        )
        _run_case("hr_candidates", lambda c: hr.list_candidate_hours(c, _SERVICE_ID, now=now))
        # dashboard.py:541,559
        _run_case(
            "dashboard_ts_hourly_edge",
            lambda c: hs_dashboard._time_series(_ch_service(c), edge_start.isoformat(), edge_end.isoformat(), "1 hour"),
        )
        _run_case(
            "dashboard_ts_minute",
            lambda c: hs_dashboard._time_series(_ch_service(c), min_start.isoformat(), min_end.isoformat(), "1 minute"),
        )

        # network.py:901,917
        def _net_call(c: _RecordingRealClient, s: datetime, e: datetime) -> None:
            shared: Future[list[int] | None] = Future()
            shared.set_result(None)
            req = NetworkHealthRequest(
                start_time=s.isoformat(), end_time=e.isoformat(), top_n=5, sections=["leaderboard"]
            )
            hs_network.network_health(_ch_service(c), req, s.isoformat(), e.isoformat(), top_asn_fut=shared)

        _run_case("network_top_asn_hourly_edge", lambda c: _net_call(c, edge_start, edge_end))
        _run_case("network_top_asn_minute", lambda c: _net_call(c, min_start, min_end))
        # security.py:605,624,832,1540,1549
        _run_case(
            "security_wellknown_hourly_edge",
            lambda c: hs_security._wellknown_bots(
                _ch_service(c), hs_security._scope(_ch_service(c), None, edge_start.isoformat(), edge_end.isoformat())
            ),
        )
        _run_case(
            "security_wellknown_minute",
            lambda c: hs_security._wellknown_bots(
                _ch_service(c), hs_security._scope(_ch_service(c), None, min_start.isoformat(), min_end.isoformat())
            ),
        )
        _run_case(
            "security_window_budget",
            lambda c: hs_security._hs_window_exceeds_exact_budget(c, _SERVICE_ID, min_start, min_end),
        )
        _run_case(
            "security_top_bots_hourly_edge",
            lambda c: hs_security._top_bots(
                _ch_service(c),
                hs_security._scope(_ch_service(c), None, edge_start.isoformat(), edge_end.isoformat()),
                5,
            ),
        )
        _run_case(
            "security_top_bots_minute",
            lambda c: hs_security._top_bots(
                _ch_service(c), hs_security._scope(_ch_service(c), None, min_start.isoformat(), min_end.isoformat()), 5
            ),
        )
    return out


@pytest.mark.no_postgres
def test_agg_v2_read_flag_defaults_off_and_recognizes_truthy_values(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    assert agg_v2_read_enabled() is False
    assert request_aggregates_read_table() == REQUEST_AGGREGATES_TABLE == "request_aggregates"
    assert REQUEST_AGGREGATES_V2_TABLE == "request_aggregates_v2"

    for truthy in ("1", "true", "TRUE", "yes", "on"):
        monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", truthy)
        assert agg_v2_read_enabled() is True
        assert request_aggregates_read_table() == REQUEST_AGGREGATES_V2_TABLE

    for falsy in ("", "0", "false", "no", "off"):
        monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", falsy)
        assert agg_v2_read_enabled() is False
        assert request_aggregates_read_table() == REQUEST_AGGREGATES_TABLE


@pytest.mark.no_postgres
def test_all_19_read_sites_switch_cleanly_between_v1_and_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    off = _capture_site_sqls("all")

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    on = _capture_site_sqls("all")

    expected_min_refs = {
        "aq_single_minute": 2,
        "aq_batch_minute": 1,
        "aq_hourly_rollup_v2_sql": 1,
        "aq_single_hourly_edge": 4,  # 2 live rollup fallbacks + 2 edge unions
        "aq_batch_hourly_edge": 4,  # fast live+edge + heavy live+edge
        "hr_digest": 1,
        "hr_unpublished": 1,
        "hr_build_hour": 3,  # before digest + list dims + INSERT SELECT
        "hr_candidates": 1,
        "dashboard_ts_hourly_edge": 3,  # hourly live+edge + empty-rows fallback
        "dashboard_ts_minute": 1,
        "network_top_asn_hourly_edge": 2,  # hourly live + edge
        "network_top_asn_minute": 1,
        "security_wellknown_hourly_edge": 2,  # hourly live + edge
        "security_wellknown_minute": 1,
        "security_window_budget": 1,
        "security_top_bots_hourly_edge": 2,  # hourly live + edge
        "security_top_bots_minute": 1,
    }
    assert set(off) == set(expected_min_refs)
    assert set(on) == set(expected_min_refs)
    for name, min_refs in expected_min_refs.items():
        _assert_sql_pair(name, off[name], on[name], min_refs=min_refs)


@pytest.mark.no_postgres
def test_security_window_budget_memo_separates_v1_and_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_caches()
    start = datetime(2026, 12, 20, 1, 0, tzinfo=UTC)
    end = datetime(2026, 12, 20, 2, 0, tzinfo=UTC)

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "request_aggregates_v2" in sql:
            return [{"total_requests": 3_000_000}]
        return [{"total_requests": 100}]

    client = _RecordingRealClient(_handler)
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    assert hs_security._hs_window_exceeds_exact_budget(client, _SERVICE_ID, start, end) is False

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    assert hs_security._hs_window_exceeds_exact_budget(client, _SERVICE_ID, start, end) is True
    assert len(client.calls) == 2
    assert "FROM request_aggregates " in client.calls[0][0]
    assert "FROM request_aggregates_v2 " in client.calls[1][0]
    for sql, _ in client.calls:
        assert "publication_state='visible'" in sql
        assert "domain='request_aggregate'" in sql
        assert "argMax(publication_state, manifest_version) = 'visible'" in sql
        assert "AND bucket_start < {end:DateTime64(3)}" in sql
        assert "toStartOfMinute({end:DateTime64(3)})" not in sql


@pytest.mark.no_postgres
def test_security_window_budget_fences_pending_and_uses_half_open_end(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    _clear_caches()
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    with chdb_session.Session(str(tmp_path / "budget")) as db:
        _seed_chdb(db, populate_v1=False, populate_v2=True)
        db.query(
            "INSERT INTO request_aggregates_v2 "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
            f"('{_SERVICE_ID}', '2026-12-20 01:05:00', 'cache', 'HIT', 10, '{_BATCH_VISIBLE}', 'visible'), "
            f"('{_SERVICE_ID}', '2026-12-20 01:10:00', 'cache', 'HIT', 15, '{_BATCH_VISIBLE}', 'visible')"
        )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{_SERVICE_ID}', 'request', '1', '{_BATCH_VISIBLE}', 'visible', 1), "
            f"('{_SERVICE_ID}', 'request', '1', '{_BATCH_PENDING}', 'pending', 1)"
        )
        fact_rows = [
            *(
                f"('{_SERVICE_ID}', '2026-12-20 01:10:15.000', '{_BATCH_VISIBLE}', 'visible', 'US', '1.2.3.4', '/a', map())"
                for _ in range(15)
            ),
            *(
                f"('{_SERVICE_ID}', '2026-12-20 01:10:15.000', '{_BATCH_PENDING}', 'pending', 'US', '1.2.3.4', '/p', map())"
                for _ in range(99)
            ),
            f"('{_SERVICE_ID}', '2026-12-20 01:10:30.000', '{_BATCH_VISIBLE}', 'visible', 'US', '1.2.3.4', '/edge', map())",
        ]
        db.query(
            "INSERT INTO request_facts "
            "(service_id, event_timestamp, batch_id, publication_state, country, client_ip, url, custom_fields) VALUES "
            + ", ".join(fact_rows)
        )
        client = _ChdbAggClient(db)
        start = datetime(2026, 12, 20, 1, 0, 0, tzinfo=UTC)
        on_minute_end = datetime(2026, 12, 20, 1, 10, 0, tzinfo=UTC)
        mid_minute_end = datetime(2026, 12, 20, 1, 10, 30, tzinfo=UTC)
        next_minute_end = datetime(2026, 12, 20, 1, 11, 0, tzinfo=UTC)

        # On-minute end counts [01:00, 01:10) aggregate only (10 visible), excluding 01:10 agg/facts and pending 99.
        assert (
            hs_security._hs_window_exceeds_exact_budget(client, _SERVICE_ID, start, on_minute_end, max_rows=9) is True
        )
        assert (
            hs_security._hs_window_exceeds_exact_budget(client, _SERVICE_ID, start, on_minute_end, max_rows=10) is False
        )
        # Mid-minute end splits [01:00, 01:10) agg (10) + [01:10:00, 01:10:30) facts (15) = 25,
        # avoiding whole-minute over-count from 01:10 agg (25), pending 99, and 01:10:30 half-open end.
        assert (
            hs_security._hs_window_exceeds_exact_budget(client, _SERVICE_ID, start, mid_minute_end, max_rows=20) is True
        )
        assert (
            hs_security._hs_window_exceeds_exact_budget(client, _SERVICE_ID, start, mid_minute_end, max_rows=25)
            is False
        )
        # Full minute [01:00, 01:11) includes 01:05 (10) + 01:10 (10 + 15) = 35 visible, excluding pending 99.
        assert (
            hs_security._hs_window_exceeds_exact_budget(client, _SERVICE_ID, start, next_minute_end, max_rows=34)
            is True
        )
        assert (
            hs_security._hs_window_exceeds_exact_budget(client, _SERVICE_ID, start, next_minute_end, max_rows=35)
            is False
        )


@pytest.mark.no_postgres
def test_agg_v2_memo_keys_separate_v1_and_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    start = datetime(2026, 12, 20, 1, 0, tzinfo=UTC)
    end = datetime(2026, 12, 20, 1, 30, tzinfo=UTC)

    # 1. dashboard._filtered_aggregates seeds hs_sec_top_bots_inner, read by security._top_bots.
    _clear_caches()

    def _dash_bot_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS field_name" in sql:
            return [{"field_name": "ua", "v": "Googlebot/2.1", "c": 42}] if "('ua'," in sql else []
        if "AS c FROM request_facts" in sql:
            return [{"c": 42}]
        if "request_aggregates_v2" in sql:
            return [{"ua": "bingbot/2.0", "cnt": 9}]
        return []

    dash_client = _RecordingRealClient(_dash_bot_handler)
    dash_svc = _ch_service(dash_client)
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    hs_dashboard._filtered_aggregates(
        dash_svc,
        AggregatesRequest(fields=["ua", "country", "status"], include_time_series=False, include_map_data=False),
        start.isoformat(),
        end.isoformat(),
    )
    calls_after_seed = len(dash_client.calls)
    sec_scope = hs_security._scope(dash_svc, None, start.isoformat(), end.isoformat())
    v1_bots = hs_security._top_bots(dash_svc, sec_scope, 10)
    assert len(dash_client.calls) == calls_after_seed

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    v2_bots = hs_security._top_bots(dash_svc, sec_scope, 10)
    v2_sqls = [sql for sql, _ in dash_client.calls[calls_after_seed:]]
    assert any(_V2_RE.search(sql) for sql in v2_sqls)
    assert not any(_BARE_V1_RE.search(sql) for sql in v2_sqls)
    assert v2_bots != v1_bots

    # 2. security.top_bots (hs_security_top_bots) caches separately per read table.
    _clear_caches()
    tb_client = _RecordingRealClient(
        lambda sql, _p: (
            [{"ua": "bingbot/2.0", "cnt": 9}]
            if _V2_RE.search(sql)
            else ([{"ua": "Googlebot/2.1", "cnt": 42}] if _BARE_V1_RE.search(sql) else [])
        )
    )
    tb_svc = _ch_service(tb_client)
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    hs_security.top_bots(tb_svc, None, start.isoformat(), end.isoformat())
    v1_tb_calls = len(tb_client.calls)
    assert any(_BARE_V1_RE.search(sql) for sql, _ in tb_client.calls)
    hs_security.top_bots(tb_svc, None, start.isoformat(), end.isoformat())
    assert len(tb_client.calls) == v1_tb_calls

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    hs_security.top_bots(tb_svc, None, start.isoformat(), end.isoformat())
    v2_tb_sqls = [sql for sql, _ in tb_client.calls[v1_tb_calls:]]
    assert any(_V2_RE.search(sql) for sql in v2_tb_sqls)
    assert not any(_BARE_V1_RE.search(sql) for sql in v2_tb_sqls)

    # 3. network.network_health (hs_network_health) caches separately per read table.
    _clear_caches()
    net_client = _RecordingRealClient()
    net_svc = _ch_service(net_client)
    net_req = NetworkHealthRequest(
        start_time=start.isoformat(), end_time=end.isoformat(), top_n=5, sections=["leaderboard"]
    )

    def _fresh_empty_fut() -> Future[list[int] | None]:
        fut: Future[list[int] | None] = Future()
        fut.set_result(None)
        return fut

    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    hs_network.network_health(net_svc, net_req, start.isoformat(), end.isoformat(), top_asn_fut=_fresh_empty_fut())
    v1_net_calls = len(net_client.calls)
    assert any(_BARE_V1_RE.search(sql) for sql, _ in net_client.calls)
    hs_network.network_health(net_svc, net_req, start.isoformat(), end.isoformat(), top_asn_fut=_fresh_empty_fut())
    assert len(net_client.calls) == v1_net_calls

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    hs_network.network_health(net_svc, net_req, start.isoformat(), end.isoformat(), top_asn_fut=_fresh_empty_fut())
    v2_net_sqls = [sql for sql, _ in net_client.calls[v1_net_calls:]]
    assert any(_V2_RE.search(sql) for sql in v2_net_sqls)
    assert not any(_BARE_V1_RE.search(sql) for sql in v2_net_sqls)


class _ChdbAggClient:
    """Standalone chdb wrapper implementing execute + insert_rows for real-CH parity checks."""

    enable_hourly_rollups = True

    def __init__(self, db: Any) -> None:
        self.db = db
        self.lock = threading.Lock()
        self.sqls: list[str] = []
        self._http = SimpleNamespace(_transport=SimpleNamespace())

    def _format_param_value(self, value: Any) -> str:
        from backend.core.clickhouse.params import _date_value

        if isinstance(value, datetime):
            return _date_value(value)
        return str(value)

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: Mapping[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        del settings
        self.sqls.append(sql)
        bound = {k: self._format_param_value(v) for k, v in (params or {}).items()}
        with self.lock:
            raw = str(self.db.query(sql, "JSON", params=bound))
        if not raw.strip():
            return []
        return json.loads(raw)["data"]

    def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> None:
        if not rows:
            return
        values_sql: list[str] = []
        for row in rows:
            rendered: list[str] = []
            for item in row:
                if isinstance(item, datetime):
                    ts = item.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
                    rendered.append(f"'{ts}'")
                elif isinstance(item, str):
                    escaped = item.replace("\\", "\\\\").replace("'", "\\'")
                    rendered.append(f"'{escaped}'")
                elif isinstance(item, UUID):
                    rendered.append(f"'{item}'")
                else:
                    rendered.append(str(item))
            values_sql.append(f"({', '.join(rendered)})")
        cols_sql = ", ".join(columns)
        with self.lock:
            self.db.query(f"INSERT INTO {table} ({cols_sql}) VALUES {', '.join(values_sql)}")


def _load_standalone_request_agg_ddl() -> str:
    """Extract v1/v2 request_aggregates and hourly_v2 DDL from request_schema.sql for standalone chdb."""
    from pathlib import Path

    raw = Path("backend/high_scale/sql/request_schema.sql").read_text(encoding="utf-8")
    tables = (
        "request_aggregates",
        "request_aggregates_v2",
        "request_aggregates_1h_v2",
        "request_aggregates_1h_v2_marker",
        "request_aggregates_1h_v2_dirty",
    )
    stmts: list[str] = []
    for chunk in raw.split(";"):
        stmt = chunk.strip()
        if any(
            stmt.startswith(f"CREATE TABLE IF NOT EXISTS {tbl}\n") or f"\nCREATE TABLE IF NOT EXISTS {tbl}\n" in stmt
            for tbl in tables
        ):
            stmt = re.sub(
                r"ReplicatedReplacingMergeTree\(([^)]*)\)\s*\([^)]*\)",
                r"ReplacingMergeTree(\1)",
                stmt,
            )
            stmt = re.sub(r"ReplicatedMergeTree\([^)]*\)", "MergeTree()", stmt)
            stmts.append(stmt)
    assert len(stmts) == len(tables)
    return ";\n".join(stmts) + ";"


def _seed_chdb(db: Any, *, populate_v1: bool, populate_v2: bool) -> None:
    ddl = _load_standalone_request_agg_ddl()
    db.query(f"""
        SET session_timezone='UTC';
        SET date_time_input_format='best_effort';
        {ddl}
        ALTER TABLE request_aggregates ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0;
        ALTER TABLE request_aggregates_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0;
        ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0;
        ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0;
        CREATE TABLE high_scale_batch_publications
            (service_id String, domain String, generation String, batch_id UUID,
             publication_state String, manifest_version UInt64)
            ENGINE = ReplacingMergeTree(manifest_version)
            ORDER BY (service_id, domain, generation, batch_id);
        INSERT INTO high_scale_batch_publications VALUES
            ('{_SERVICE_ID}', 'request_aggregate', '1', '{_BATCH_VISIBLE}', 'visible', 1),
            ('{_SERVICE_ID}', 'request_aggregate', '1', '{_BATCH_PENDING}', 'pending', 1);
        CREATE TABLE request_facts
            (service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID,
             publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String),
             client_ip String, url String, custom_fields Map(String, String))
            ENGINE = MergeTree()
            ORDER BY (service_id, event_timestamp);
        CREATE TABLE security_minute_dimensions
            (service_id LowCardinality(String), bucket_start DateTime('UTC'), dimension LowCardinality(String),
             value String, requests UInt64,
             w_requests Float64 DEFAULT 0, w_verified_count Float64 DEFAULT 0,
             w_impersonator_count Float64 DEFAULT 0, w_unverified_count Float64 DEFAULT 0,
             batch_id UUID,
             publication_state Enum8('pending' = 1, 'visible' = 2),
             wellknown_bot_name String DEFAULT '', bot_category String DEFAULT '')
            ENGINE = MergeTree()
            ORDER BY (service_id, bucket_start, dimension, value);
        CREATE TABLE network_minute_dimensions
            (service_id LowCardinality(String), bucket_start DateTime('UTC'), dimension LowCardinality(String),
             value String, requests UInt64, batch_id UUID,
             publication_state Enum8('pending' = 1, 'visible' = 2))
            ENGINE = MergeTree()
            ORDER BY (service_id, bucket_start, dimension, value);
    """)
    agg_rows = f"""
        ('{_SERVICE_ID}', '2026-12-20 00:40:00', 'cache', 'HIT', 4, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 00:40:00', 'status', '200', 4, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 00:40:00', 'url', '/edge-early', 4, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 00:40:00', 'country', 'US', 4, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 00:40:00', 'asn', '64501', 4, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 00:40:00', 'ua', 'Googlebot/2.1', 4, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 01:10:00', 'cache', 'HIT', 10, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 01:10:00', 'status', '200', 10, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 01:10:00', 'url', '/sealed', 10, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 01:10:00', 'country', 'US', 10, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 01:10:00', 'asn', '64501', 10, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 01:10:00', 'ua', 'Googlebot/2.1', 10, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 01:10:00', 'cache', 'MISS', 99, '{_BATCH_PENDING}', 'pending'),
        ('{_SERVICE_ID}', '2026-12-20 02:15:00', 'cache', 'MISS', 7, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 02:15:00', 'status', '200', 7, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 02:15:00', 'url', '/dirty', 7, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 02:15:00', 'country', 'DE', 7, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 02:15:00', 'asn', '64502', 7, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 02:15:00', 'ua', 'curl/8.0', 7, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 03:20:00', 'cache', 'HIT', 5, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 03:20:00', 'status', '200', 5, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 03:20:00', 'url', '/edge-late', 5, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 03:20:00', 'country', 'US', 5, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 03:20:00', 'asn', '64501', 5, '{_BATCH_VISIBLE}', 'visible'),
        ('{_SERVICE_ID}', '2026-12-20 03:20:00', 'ua', 'Googlebot/2.1', 5, '{_BATCH_VISIBLE}', 'visible')
    """
    if populate_v1:
        db.query(
            "INSERT INTO request_aggregates "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) "
            f"VALUES {agg_rows}"
        )
    if populate_v2:
        db.query(
            "INSERT INTO request_aggregates_v2 "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) "
            f"VALUES {agg_rows}"
        )
    # Seal hour 01:00 (clean) and mark hour 02:00 dirty so live fallback runs against request_aggregates[_v2].
    source_for_seed = "request_aggregates" if populate_v1 else "request_aggregates_v2"
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    client = _ChdbAggClient(db)
    digest_01 = hr.compute_hour_digest(client, _SERVICE_ID, datetime(2026, 12, 20, 1, 0, tzinfo=UTC))
    client.execute(
        f"INSERT INTO {hr.HOURLY_V2_TABLE} (service_id, bucket_start, dimension, value, request_count, generation) "
        f"SELECT service_id, toStartOfHour(bucket_start), dimension, value, sum(request_count), 1000 "
        f"FROM {source_for_seed} WHERE service_id = '{_SERVICE_ID}' "
        "AND bucket_start >= '2026-12-20 01:00:00' AND bucket_start < '2026-12-20 02:00:00' "
        f"AND batch_id = '{_BATCH_VISIBLE}' GROUP BY service_id, toStartOfHour(bucket_start), dimension, value"
    )
    client.insert_rows(
        hr.HOURLY_V2_MARKER_TABLE,
        list(hr.HOURLY_V2_MARKER_COLUMNS),
        [
            (
                _SERVICE_ID,
                datetime(2026, 12, 20, 1, 0, tzinfo=UTC),
                1000,
                digest_01.digest,
                digest_01.source_rows,
                digest_01.status_requests,
                1000,
                digest_01.source_w_requests,
            )
        ],
    )
    client.insert_rows(
        hr.HOURLY_V2_DIRTY_TABLE,
        list(hr.HOURLY_V2_DIRTY_COLUMNS),
        [(_SERVICE_ID, datetime(2026, 12, 20, 2, 0, tzinfo=UTC), int(now.timestamp() * 1000))],
    )


def _run_all_sites_chdb(client: _ChdbAggClient, *, run_build_hour: bool = True) -> dict[str, Any]:
    _clear_caches()
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    edge_start = datetime(2026, 12, 20, 0, 30, tzinfo=UTC)
    edge_end = datetime(2026, 12, 20, 3, 30, tzinfo=UTC)
    min_start = datetime(2026, 12, 20, 2, 0, tzinfo=UTC)
    min_end = datetime(2026, 12, 20, 2, 30, tzinfo=UTC)
    dirty_hour = datetime(2026, 12, 20, 2, 0, tzinfo=UTC)
    pending_hour = datetime(2026, 12, 20, 1, 0, tzinfo=UTC)
    svc = _ch_service(client)

    single_min = aq.query_clickhouse_aggregate(
        client,
        aq.AggregateRequest(service_id=_SERVICE_ID, domain="request", start=min_start, end=min_end, dimension="url"),
        watermark=_watermark(),
        now=now,
    )
    single_edge = aq.query_clickhouse_aggregate(
        client,
        aq.AggregateRequest(service_id=_SERVICE_ID, domain="request", start=edge_start, end=edge_end, dimension="url"),
        watermark=_watermark(),
        now=now,
    )
    batch_min = aq.query_clickhouse_aggregates_batch(
        client,
        service_id=_SERVICE_ID,
        domain="request",
        dimensions=["country", "url"],
        start=min_start,
        end=min_end,
        watermark=_watermark(),
        now=now,
    )
    batch_edge = aq.query_clickhouse_aggregates_batch(
        client,
        service_id=_SERVICE_ID,
        domain="request",
        dimensions=["country", "url"],
        start=edge_start,
        end=edge_end,
        watermark=_watermark(),
        now=now,
    )
    ts_edge = hs_dashboard._time_series(svc, edge_start.isoformat(), edge_end.isoformat(), "1 hour")
    ts_min = hs_dashboard._time_series(svc, min_start.isoformat(), min_end.isoformat(), "1 minute")

    def _top_asns(s: datetime, e: datetime) -> list[str]:
        _clear_caches()
        before = len(client.sqls)
        shared: Future[list[int] | None] = Future()
        shared.set_result(None)
        req = NetworkHealthRequest(start_time=s.isoformat(), end_time=e.isoformat(), top_n=5, sections=["leaderboard"])
        hs_network.network_health(svc, req, s.isoformat(), e.isoformat(), top_asn_fut=shared)
        matches = re.findall(r"custom_fields\['asn'\] IN \(([^)]+)\)", "\n".join(client.sqls[before:]))
        return matches

    net_asns_edge = _top_asns(edge_start, edge_end)
    net_asns_min = _top_asns(min_start, min_end)

    wk_edge = hs_security._wellknown_bots(
        svc, hs_security._scope(svc, None, edge_start.isoformat(), edge_end.isoformat())
    )
    wk_min = hs_security._wellknown_bots(svc, hs_security._scope(svc, None, min_start.isoformat(), min_end.isoformat()))
    budget_min = hs_security._hs_window_exceeds_exact_budget(client, _SERVICE_ID, edge_start, edge_end, max_rows=20)
    tb_edge = hs_security._top_bots(svc, hs_security._scope(svc, None, edge_start.isoformat(), edge_end.isoformat()), 5)
    tb_min = hs_security._top_bots(svc, hs_security._scope(svc, None, min_start.isoformat(), min_end.isoformat()), 5)

    digest_dirty = hr.compute_hour_digest(client, _SERVICE_ID, dirty_hour)
    unpub_01 = hr.has_unpublished_batch_in_hour(client, _SERVICE_ID, pending_hour)
    unpub_02 = hr.has_unpublished_batch_in_hour(client, _SERVICE_ID, dirty_hour)
    candidates = hr.list_candidate_hours(client, _SERVICE_ID, days=7, now=now)
    build_res = hr.build_hour(client, _SERVICE_ID, dirty_hour, now=now, force=True) if run_build_hour else None
    built_rows = (
        client.execute(
            f"SELECT dimension, value, request_count FROM {hr.HOURLY_V2_TABLE} "
            f"WHERE service_id='{_SERVICE_ID}' AND bucket_start='2026-12-20 02:00:00' "
            f"AND generation={build_res.generation} ORDER BY dimension, value"
        )
        if build_res is not None and build_res.generation is not None
        else []
    )
    return {
        "single_min": (single_min.request_count, single_min.top_values),
        "single_edge": (single_edge.request_count, single_edge.top_values),
        "batch_min": {d: (r.request_count, r.top_values) for d, r in batch_min.items()},
        "batch_edge": {d: (r.request_count, r.top_values) for d, r in batch_edge.items()},
        "ts_edge": [(p.time, p.value) for p in ts_edge],
        "ts_min": [(p.time, p.value) for p in ts_min],
        "net_asns_edge": net_asns_edge,
        "net_asns_min": net_asns_min,
        "wk_edge": wk_edge,
        "wk_min": wk_min,
        "budget_min": budget_min,
        "tb_edge": tb_edge,
        "tb_min": tb_min,
        "digest_dirty": digest_dirty,
        "unpub_01": unpub_01,
        "unpub_02": unpub_02,
        "candidates": candidates,
        "build_status": (build_res.status, build_res.source_rows, build_res.source_requests) if build_res else None,
        "built_rows": built_rows,
    }


@pytest.mark.no_postgres
def test_chdb_parity_v1_vs_v2_without_projection(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    # Populate only v1 in session 1 and only v2 in session 2 so any stray read fails parity immediately.
    with chdb_session.Session(str(tmp_path / "v1")) as db_v1:
        monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
        _seed_chdb(db_v1, populate_v1=True, populate_v2=False)
        v1_client = _ChdbAggClient(db_v1)
        off_res = _run_all_sites_chdb(v1_client)
        assert not any(_V2_RE.search(sql) for sql in v1_client.sqls)

    with chdb_session.Session(str(tmp_path / "v2")) as db_v2:
        monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
        _seed_chdb(db_v2, populate_v1=False, populate_v2=True)
        v2_client = _ChdbAggClient(db_v2)
        on_res = _run_all_sites_chdb(v2_client)
        assert not any(_BARE_V1_RE.search(sql) for sql in v2_client.sqls)
        assert any(_V2_RE.search(sql) for sql in v2_client.sqls)

    assert off_res["single_edge"] == (26, (("/sealed", 10), ("/dirty", 7), ("/edge-late", 5), ("/edge-early", 4)))
    assert off_res["single_min"] == (7, (("/dirty", 7),))
    assert off_res["net_asns_edge"] == ["'64501', '64502'"]
    assert off_res["net_asns_min"] == ["'64502'"]
    assert off_res["budget_min"] is True
    assert off_res["unpub_01"] is True
    assert off_res["unpub_02"] is False
    assert off_res["build_status"] == ("rebuilt", 2, 7)
    assert on_res == off_res
