"""Unit tests for Control Room SSE header flush and ClickHouse error query PREWHERE."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from fastapi import Request, Response
from sse_starlette.sse import ensure_bytes

from backend.repositories.control_room import RECENT_HIGH_SCALE_ERRORS
from backend.routers.control_room import control_room_error_stream, realtime_stream

pytestmark = pytest.mark.no_postgres


def _fake_request(path: str) -> Request:
    async def _receive() -> dict[str, str]:
        await asyncio.sleep(3600)
        return {"type": "http.disconnect"}

    scope = {
        "type": "http",
        "method": "GET",
        "path": path,
        "headers": [],
        "query_string": b"",
    }
    return Request(scope, receive=_receive)


@pytest.mark.asyncio
async def test_realtime_stream_emits_initial_comment_before_first_tick() -> None:
    gate = asyncio.Event()
    sample_tick = {
        "event": "metrics_tick",
        "timestamp": "2026-12-13T00:00:00Z",
        "status": "ok",
        "data": {"requests_per_second": 42},
    }

    async def fake_subscribe(_service_id: str) -> AsyncIterator[dict[str, object]]:
        await gate.wait()
        yield sample_tick

    request = _fake_request("/api/services/svc-test/realtime-stream")
    with (
        patch("backend.core.realtime.poller") as mock_poller,
        patch("backend.core.realtime.publisher") as mock_publisher,
    ):
        mock_publisher.subscribe = fake_subscribe
        resp = await realtime_stream(request, "svc-test", _access=None)
        mock_poller.ensure_polling.assert_called_once_with("svc-test")

        aiter = resp.body_iterator.__aiter__()
        try:
            first_item = await asyncio.wait_for(aiter.__anext__(), timeout=0.2)
            encoded = ensure_bytes(first_item, "\r\n")
            assert encoded == b": connected\r\n\r\n"
            assert b"data:" not in encoded

            gate.set()
            second_item = await asyncio.wait_for(aiter.__anext__(), timeout=1.0)
            second_encoded = ensure_bytes(second_item, "\r\n")
            assert b"data:" in second_encoded
            assert json.loads(second_item) == sample_tick
        finally:
            aclose = getattr(aiter, "aclose", None)
            if callable(aclose):
                await aclose()


@pytest.mark.asyncio
async def test_control_room_error_stream_emits_initial_comment_when_empty() -> None:
    fake_service = SimpleNamespace(
        service_id="svc-test",
        client=SimpleNamespace(execute=MagicMock(return_value=[])),
    )
    registry = SimpleNamespace(resolve=MagicMock(return_value=fake_service))
    request = _fake_request("/api/services/svc-test/control-room/error-stream")

    resp = await control_room_error_stream(request, "svc-test", _access=None, registry=registry)
    aiter = resp.body_iterator.__aiter__()
    try:
        first_item = await asyncio.wait_for(aiter.__anext__(), timeout=0.2)
        encoded = ensure_bytes(first_item, "\r\n")
        assert encoded == b": connected\r\n\r\n"
        assert b"data:" not in encoded
    finally:
        aclose = getattr(aiter, "aclose", None)
        if callable(aclose):
            await aclose()


def test_recent_high_scale_errors_uses_prewhere_before_status_where() -> None:
    upper = RECENT_HIGH_SCALE_ERRORS.upper()
    prewhere_idx = upper.index("PREWHERE")
    where_idx = upper.index("WHERE", prewhere_idx + len("PREWHERE"))
    prewhere_clause = RECENT_HIGH_SCALE_ERRORS[prewhere_idx:where_idx]
    where_clause = RECENT_HIGH_SCALE_ERRORS[where_idx:]

    assert "service_id" in prewhere_clause
    assert "event_timestamp >= now() - INTERVAL 15 MINUTE" in prewhere_clause
    assert "publication_state = 'visible'" in prewhere_clause
    assert "toInt32OrZero(custom_fields['status']) BETWEEN 400 AND 599" in where_clause


@pytest.mark.asyncio
async def test_control_room_error_stream_includes_event_field_in_json() -> None:
    fake_rows = [
        {
            "event_id": "err-1",
            "timestamp": "2026-12-15T20:00:00Z",
            "status": 503,
            "url": "/boom",
            "pop": "SJC",
            "client_ip": "198.51.100.1",
        }
    ]
    fake_service = SimpleNamespace(
        service_id="svc-test",
        client=SimpleNamespace(execute=MagicMock(return_value=fake_rows)),
    )
    registry = SimpleNamespace(resolve=MagicMock(return_value=fake_service))
    request = _fake_request("/api/services/svc-test/control-room/error-stream")

    resp = await control_room_error_stream(request, "svc-test", _access=None, registry=registry)
    aiter = resp.body_iterator.__aiter__()
    try:
        _connected = await asyncio.wait_for(aiter.__anext__(), timeout=0.2)
        second_item = await asyncio.wait_for(aiter.__anext__(), timeout=0.5)
        encoded = ensure_bytes(second_item, "\r\n")
        assert b"event: error_event" in encoded
        assert second_item["event"] == "error_event"
        decoded = json.loads(second_item["data"])
        assert decoded["event"] == "error_event"
        assert decoded["event_id"] == "err-1"
    finally:
        aclose = getattr(aiter, "aclose", None)
        if callable(aclose):
            await aclose()


@pytest.mark.asyncio
async def test_realtime_seed_ignores_gapped_replay_ticks(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core import realtime as poller_mod
    from backend.routers import control_room as cr_mod

    gapped_ticks = [
        {
            "event": "metrics_tick",
            "event_schema_version": 2,
            "timestamp": f"2026-12-15T20:00:{i:02d}+00:00",
            "status": "ok",
            "data": {"requests_per_second": 99.0},
        }
        for i in range(59)
    ] + [
        {
            "event": "metrics_tick",
            "event_schema_version": 2,
            "timestamp": "2026-12-15T20:10:00+00:00",
            "status": "ok",
            "data": {"requests_per_second": 2.0},
        }
    ]
    fresh_seed = [
        {
            "event": "metrics_tick",
            "event_schema_version": 2,
            "timestamp": f"2026-12-15T20:09:{i:02d}+00:00",
            "status": "ok",
            "data": {"requests_per_second": 2.0},
        }
        for i in range(60)
    ]
    monkeypatch.setattr(poller_mod.publisher, "get_recent_ticks", lambda sid, count=60: gapped_ticks)
    monkeypatch.setattr(cr_mod, "_fetch_seed_ticks", lambda sid: fresh_seed)
    monkeypatch.setattr(poller_mod.poller, "ensure_polling", lambda sid: None)

    resp = await cr_mod.realtime_seed(
        _fake_request("/api/services/svc-test/realtime-seed"), Response(), "svc-test", _access=None
    )
    assert len(resp.ticks) == 60
    assert resp.ticks[0]["data"]["requests_per_second"] == 2.0


@pytest.mark.asyncio
async def test_control_room_correlate_splits_waf_sig_tokens() -> None:
    from backend.models.common import CorrelateRequest
    from backend.routers import control_room as cr_mod

    captured_sql: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None):
            captured_sql.append(sql)
            return [
                {"value": "SQLI, XSS", "aggregate_count": 4},
                {"value": "SQLI", "aggregate_count": 3},
            ]

    svc = SimpleNamespace(
        service_id="svc-test",
        client=_Client(),
        watermark_for=lambda _dom: SimpleNamespace(coverage_end=None, validate=lambda: None),
    )
    req = _fake_request("/api/services/svc-test/control-room/correlate")
    req.state.analyst_session = None
    out = await cr_mod.control_room_correlate(
        body=CorrelateRequest(dimension="waf_sig", window_minutes=60, limit=5),
        service_id="svc-test",
        request=req,
        _access=None,
        registry=SimpleNamespace(resolve=lambda _sid: svc),
    )
    assert "splitByChar" in captured_sql[0]
    assert "arrayJoin" in captured_sql[0]
    assert out["top"] == [
        {"value": "SQLI", "count": 7},
        {"value": "XSS", "count": 4},
    ]


def test_fetch_seed_ticks_uses_limit_60_caches_coalesces_and_isolates_services(monkeypatch: pytest.MonkeyPatch) -> None:
    import threading

    from backend import config as svcconfig
    from backend.routers import control_room as cr_mod

    cr_mod.clear_seed_cache()
    monkeypatch.setattr(svcconfig, "get_fastly_api_key", lambda sid: f"tok-{sid}")
    monkeypatch.setattr(
        svcconfig, "get_fastly_service_id", lambda sid: "shared-fsid" if sid != "svc-c" else "other-fsid"
    )
    monkeypatch.setattr("backend.core.realtime.transform_single_second", lambda point, ts: {"ts": ts, "v": point["v"]})

    started = threading.Event()
    release = threading.Event()
    calls: list[tuple[str, str]] = []
    calls_lock = threading.Lock()

    def _fake_rt(path: str, *, token: str, **kwargs: object) -> dict[str, object]:
        with calls_lock:
            calls.append((path, token))
        if len(calls) == 1:
            started.set()
            release.wait(timeout=5.0)
        return {"Timestamp": 1002, "Data": [{"v": 1}, {"v": 2}]}

    monkeypatch.setattr("backend.core.fastly.client.fastly_rt", _fake_rt)

    results: list[list[dict[str, object]]] = []
    t1 = threading.Thread(target=lambda: results.append(cr_mod._fetch_seed_ticks("svc-a", count=60)))
    t1.start()
    assert started.wait(timeout=2.0)

    t2_ready = threading.Event()

    def _run_t2() -> None:
        t2_ready.set()
        results.append(cr_mod._fetch_seed_ticks("svc-a", count=1))

    # Second concurrent caller for the same (service_id, fastly_service_id) coalesces onto t1.
    t2 = threading.Thread(target=_run_t2)
    t2.start()
    assert t2_ready.wait(timeout=2.0)
    import time

    time.sleep(0.02)
    release.set()
    t1.join(timeout=2.0)
    t2.join(timeout=2.0)

    assert calls == [("/v1/channel/shared-fsid/ts/h/limit/60", "tok-svc-a")]
    assert sorted(len(r) for r in results) == [1, 2]

    # Warm hit for same (service_id, fastly_service_id) does not call fastly_rt again.
    warm = cr_mod._fetch_seed_ticks("svc-a", count=60)
    assert len(warm) == 2
    assert len(calls) == 1

    # Different service_id sharing the same fastly_service_id must NOT share cached ticks.
    other_tenant = cr_mod._fetch_seed_ticks("svc-b", count=60)
    assert len(other_tenant) == 2
    assert calls == [
        ("/v1/channel/shared-fsid/ts/h/limit/60", "tok-svc-a"),
        ("/v1/channel/shared-fsid/ts/h/limit/60", "tok-svc-b"),
    ]

    # Mutating a returned tick dict does not poison the cached entry.
    warm[0]["v"] = 999
    assert cr_mod._fetch_seed_ticks("svc-a", count=60)[0]["v"] == 1

    # Missing API key never serves cached ticks.
    monkeypatch.setattr(svcconfig, "get_fastly_api_key", lambda sid: None)
    assert cr_mod._fetch_seed_ticks("svc-a", count=60) == []

    # Failed fetch is not cached.
    cr_mod.clear_seed_cache()
    monkeypatch.setattr(svcconfig, "get_fastly_api_key", lambda sid: "tok-svc-c")

    fail_calls = 0

    def _flaky_rt(path: str, *, token: str, **kwargs: object) -> dict[str, object]:
        nonlocal fail_calls
        fail_calls += 1
        if fail_calls == 1:
            raise RuntimeError("HTTP 500")
        return {"Timestamp": 1001, "Data": [{"v": 7}]}

    monkeypatch.setattr("backend.core.fastly.client.fastly_rt", _flaky_rt)
    assert cr_mod._fetch_seed_ticks("svc-c", count=60) == []
    assert cr_mod._fetch_seed_ticks("svc-c", count=60)[0]["v"] == 7
    assert fail_calls == 2
    cr_mod.clear_seed_cache()


def test_recent_high_scale_errors_sql_v2_defers_ip_and_event_id_past_limit_20(tmp_path: object) -> None:
    from pathlib import Path

    from backend.repositories.control_room import recent_high_scale_errors_sql

    chdb_session = pytest.importorskip("chdb.session")
    sql = recent_high_scale_errors_sql("request_facts_v2")
    outer_sel, inner = sql.split("FROM (", 1)
    assert "toString(event_id) AS event_id" in outer_sel
    assert "replaceRegexpOne(" in outer_sel
    assert "toString(event_id)" not in inner
    assert "replaceRegexpOne(" not in inner
    inner_pre, inner_where = inner.split("PREWHERE ", 1)[1].split("WHERE ", 1)
    assert "high_scale_batch_publications" not in inner_pre
    assert "batch_id" not in inner_pre
    assert "high_scale_batch_publications" in inner_where
    assert "ORDER BY event_timestamp DESC, event_id DESC" in inner_where
    assert "LIMIT 20" in inner_where

    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"
    db_path = Path(str(tmp_path)) / "cr_v2"
    with chdb_session.Session(path=str(db_path)) as db:
        db.query("SET session_timezone='UTC'; SET max_threads=1")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('svc-1', 'request', 1, '{b_vis}', 'visible', 1), "
            f"('svc-1', 'request', 1, '{b_pend}', 'pending', 1)"
        )
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_id UUID, event_timestamp DateTime64(3, 'UTC'), "
            "batch_id UUID, url String, custom_fields Map(String, String), "
            "`_cf_status` Nullable(UInt16), client_ip Nullable(IPv6)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
        )
        rows_sql: list[str] = []
        for idx in range(1, 26):
            eid = f"00000000-0000-0000-0000-{idx:012d}"
            ip_sql = (
                "NULL" if idx == 25 else "toIPv6('2001:db8::9')" if idx == 24 else f"toIPv6('::ffff:198.51.100.{idx}')"
            )
            rows_sql.append(
                f"('svc-1', '{eid}', now64(3) - toIntervalSecond({300 - idx}), '{b_vis}', "
                f"'/err/{idx}', map('pop', 'SJC'), {400 if idx % 2 == 0 else 503}, {ip_sql})"
            )
        rows_sql.append(
            f"('svc-1', '00000000-0000-0000-0000-000000000099', now64(3), '{b_pend}', "
            "'/pend', map('pop', 'SJC'), 503, toIPv6('::ffff:192.0.2.1'))"
        )
        rows_sql.append(
            f"('svc-1', '00000000-0000-0000-0000-000000000098', now64(3), '{b_vis}', "
            "'/ok', map('pop', 'SJC'), 399, toIPv6('::ffff:192.0.2.2'))"
        )
        rows_sql.append(
            f"('svc-1', '00000000-0000-0000-0000-000000000097', now64(3), '{b_vis}', "
            "'/high', map('pop', 'SJC'), 600, toIPv6('::ffff:192.0.2.3'))"
        )
        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(rows_sql))
        out = json.loads(str(db.query(sql, "JSON", params={"service_id": "svc-1"})))["data"]
        assert len(out) == 20
        assert out[0]["event_id"] == "00000000-0000-0000-0000-000000000025"
        assert out[0]["client_ip"] == ""
        assert out[1]["event_id"] == "00000000-0000-0000-0000-000000000024"
        assert out[1]["client_ip"] == "2001:db8::9"
        assert out[2]["event_id"] == "00000000-0000-0000-0000-000000000023"
        assert out[2]["client_ip"] == "198.51.100.23"
        assert out[-1]["event_id"] == "00000000-0000-0000-0000-000000000006"
