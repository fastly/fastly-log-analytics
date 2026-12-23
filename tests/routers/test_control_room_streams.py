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
