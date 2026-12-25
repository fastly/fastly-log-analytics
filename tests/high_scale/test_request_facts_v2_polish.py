"""Focused regression tests for R44 request_facts_v2 polish items."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import chdb
import pytest
from fastapi import Request

from backend.core.clickhouse.constants import (
    REQUEST_FACTS_V2_TABLE,
    request_aggregates_read_table,
)
from backend.high_scale import dashboard as hs_dashboard
from backend.high_scale import security as hs_security
from backend.high_scale._common import (
    _ROUNDED_INT_DIMENSIONS,
    _V2_TYPED_CF_KEYS,
    REQUEST_FACTS_V2_CLIENT_IP_SQL,
    normalize_cache_bound,
    v2_typed_cf_string_expr,
)
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.ingest_controller import HighScaleService
from backend.models.analytics import AggregatesRequest
from backend.models.common import CorrelateRequest
from backend.repositories.utils.response_cache import client_cache_token, service_digest_key
from backend.routers import control_room as cr_mod

pytestmark = pytest.mark.no_postgres


def _fake_request(path: str) -> Request:
    async def _receive() -> dict[str, str]:
        await asyncio.sleep(3600)
        return {"type": "http.disconnect"}

    req = Request(
        {"type": "http", "method": "POST", "path": path, "headers": [], "query_string": b""},
        receive=_receive,
    )
    req.state.analyst_session = None
    return req


def test_v2_typed_cf_rounded_expr_is_non_nullable_string_in_chdb() -> None:
    rounded_typed = sorted(_V2_TYPED_CF_KEYS & _ROUNDED_INT_DIMENSIONS)
    assert rounded_typed
    for key in rounded_typed:
        expr = v2_typed_cf_string_expr(key)
        assert expr is not None
        assert expr.startswith("ifNull(if(isFinite(")
        assert expr.endswith("), '')")

        sql = (
            f"SELECT toTypeName(v) AS t, v, "
            f"mapUpdate(mapFilter((_cf_k, _cf_v) -> _cf_v != '', map('{key}', v)), "
            f"CAST(map(), 'Map(String, String)')) AS m "
            f"FROM (SELECT {expr} AS v FROM ("
            f"SELECT CAST(raw, 'Nullable(Float64)') AS `_cf_{key}` "
            f"FROM (SELECT arrayJoin([NULL, 12.6, nan, inf]) AS raw)))"
        )
        rows = json.loads(chdb.query(sql, "JSON").data())["data"]
        assert [r["t"] for r in rows] == ["String"] * 4
        assert [r["v"] for r in rows] == ["", "13", "", ""]
        assert [r["m"] for r in rows] == [{}, {key: "13"}, {}, {}]


def test_dashboard_top_bots_memo_key_separates_v1_and_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    start = datetime(2026, 12, 20, 1, 0, tzinfo=UTC).isoformat()
    end = datetime(2026, 12, 20, 1, 30, tzinfo=UTC).isoformat()
    service_id = "svc-dash-memo-polish"
    wm = ServingWatermark(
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

    class _RealClient:
        def __init__(self) -> None:
            self._http = SimpleNamespace(_transport=SimpleNamespace())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            del params
            if "AS field_name" in sql:
                return [{"field_name": "ua", "v": "Googlebot/2.1", "c": 5}] if "('ua'," in sql else []
            if "AS c FROM " in sql:
                return [{"c": 5}]
            return []

    client = _RealClient()
    service = HighScaleService(
        service_id=service_id,
        client=client,
        cursor_secret=b"k" * 32,
        request_watermark=wm,
    )
    req = AggregatesRequest(fields=["ua", "country", "status"], include_time_series=False, include_map_data=False)

    def _expected_key(*, include_rt: bool) -> str:
        scope = hs_security._scope(service, req, start, end)
        payload: dict[str, Any] = {
            "ep": "hs_sec_top_bots_inner",
            "cid": client_cache_token(client),
            "s": normalize_cache_bound(scope.start),
            "e": normalize_cache_bound(scope.end),
            "n": 10,
            "w": scope.where,
            "p": sorted((k, str(v)) for k, v in scope.params.items() if k not in ("start", "end")),
            "t": request_aggregates_read_table(),
        }
        if include_rt:
            payload["rt"] = REQUEST_FACTS_V2_TABLE
        return service_digest_key(service_id, payload)

    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    hs_dashboard._filtered_aggregates(service, req, start, end)
    v1_key = _expected_key(include_rt=False)
    assert list(hs_security._security_memo.cache.keys()) == [v1_key]

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    hs_dashboard._filtered_aggregates(service, req, start, end)
    v2_key = _expected_key(include_rt=True)
    assert v2_key != v1_key
    assert set(hs_security._security_memo.cache.keys()) == {v1_key, v2_key}


@pytest.mark.asyncio
async def test_control_room_correlate_switches_between_v1_and_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    assert not hasattr(cr_mod, "HIGH_SCALE_CORRELATE_TOP_VALUES")
    assert not hasattr(cr_mod, "HIGH_SCALE_CORRELATE_CSV_TOP_VALUES")

    executed: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            del params
            executed.append(sql)
            return [{"value": "SQLI, XSS", "aggregate_count": 2}]

    svc = SimpleNamespace(
        service_id="svc-cr-polish",
        client=_Client(),
        watermark_for=lambda _dom: SimpleNamespace(coverage_end=None, validate=lambda: None),
    )
    registry = SimpleNamespace(resolve=lambda _sid: svc)
    req = _fake_request("/api/services/svc-cr-polish/control-room/correlate")

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    await cr_mod.control_room_correlate(
        body=CorrelateRequest(dimension="status", window_minutes=60, limit=5),
        service_id="svc-cr-polish",
        request=req,
        _access=None,
        registry=registry,
    )
    v1_status_sql = executed[-1]
    assert "FROM request_facts\n" in v1_status_sql
    assert "publication_state='visible'" in v1_status_sql
    assert "toInt32OrZero(custom_fields['status']) BETWEEN 400 AND 599" in v1_status_sql
    assert "toString(custom_fields['status']) AS value" in v1_status_sql

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    await cr_mod.control_room_correlate(
        body=CorrelateRequest(dimension="status", window_minutes=60, limit=5),
        service_id="svc-cr-polish",
        request=req,
        _access=None,
        registry=registry,
    )
    v2_status_sql = executed[-1]
    assert "FROM request_facts_v2\n" in v2_status_sql
    assert "publication_state='visible'" not in v2_status_sql
    assert "ifNull(toInt32(`_cf_status`), 0) BETWEEN 400 AND 599" in v2_status_sql
    assert "toString(ifNull(toString(`_cf_status`), '')) AS value" in v2_status_sql

    await cr_mod.control_room_correlate(
        body=CorrelateRequest(dimension="ip", window_minutes=60, limit=5),
        service_id="svc-cr-polish",
        request=req,
        _access=None,
        registry=registry,
    )
    assert REQUEST_FACTS_V2_CLIENT_IP_SQL in executed[-1]

    out = await cr_mod.control_room_correlate(
        body=CorrelateRequest(dimension="waf_sig", window_minutes=60, limit=5),
        service_id="svc-cr-polish",
        request=req,
        _access=None,
        registry=registry,
    )
    v2_csv_sql = executed[-1]
    assert "FROM request_facts_v2\n" in v2_csv_sql
    assert "splitByChar(',', toString(" in v2_csv_sql
    assert out["top"] == [{"value": "SQLI", "count": 2}, {"value": "XSS", "count": 2}]
