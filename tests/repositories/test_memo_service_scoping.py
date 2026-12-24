from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, Literal

import pytest

from backend.high_scale import dashboard as hs_dashboard
from backend.high_scale import network as hs_network
from backend.high_scale import origin as hs_origin
from backend.high_scale import performance as hs_perf
from backend.high_scale import security as hs_security
from backend.high_scale import sessions as hs_sessions
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.ingest_controller import service as hs_assets
from backend.models.analytics import (
    AggregatesRequest,
    AssetsRequest,
    NetworkBundleRequest,
    SessionDetailRequest,
    SessionsRequest,
)
from backend.repositories.utils.response_cache import ResponseMemo, invalidate_service_cache

pytestmark = pytest.mark.no_postgres

START, END = "2026-09-01T00:00:00Z", "2026-09-01T02:00:00Z"
_MEMOS: tuple[ResponseMemo, ...] = (
    hs_dashboard._dashboard_memo,
    hs_origin._origin_memo,
    hs_perf._perf_memo,
    hs_security._security_memo,
    hs_sessions._sessions_memo,
    hs_assets._memo,
    hs_network._network_memo,
)


class _EmptyClient:
    def __init__(self) -> None:
        self._http = SimpleNamespace(_transport=SimpleNamespace())

    def execute(self, *_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        return []


def _service(service_id: str) -> HighScaleService:
    wm = ServingWatermark(service_id, "request", 1, None, None, None, None, None, True)
    return HighScaleService(
        service_id=service_id, client=_EmptyClient(), cursor_secret=b"not-a-secret", request_watermark=wm
    )


def _req(**extra: Any) -> SimpleNamespace:
    return SimpleNamespace(**{"filters": {}, "bucket_seconds": 3600, **extra})


_SITES: dict[str, tuple[ResponseMemo, Callable[[HighScaleService], Any]]] = {
    "dashboard": (
        hs_dashboard._dashboard_memo,
        lambda s: hs_dashboard.dashboard_aggregates(s, AggregatesRequest(fields=["url"]), START, END),
    ),
    "origin": (
        hs_origin._origin_memo,
        lambda s: hs_origin.origin_aggregates(s, _req(), START, END, sections={"summary"}),
    ),
    "performance": (
        hs_perf._perf_memo,
        lambda s: hs_perf.performance_aggregates(s, _req(sort_by="p50"), START, END, sections={"waterfall"}),
    ),
    "value_summary": (
        hs_perf._perf_memo,
        lambda s: hs_perf.value_summary(s, _req(chart_interval="1 hour"), START, END, sections={"overview"}),
    ),
    "security": (
        hs_security._security_memo,
        lambda s: hs_security.security_aggregates(s, _req(), START, END, sections={"ipv6_adoption"}),
    ),
    "security_top_bots": (hs_security._security_memo, lambda s: hs_security.top_bots(s, _req(), START, END)),
    "security_proxies": (hs_security._security_memo, lambda s: hs_security.get_proxies_data(s, _req(), START, END)),
    "security_threat_intel": (
        hs_security._security_memo,
        lambda s: hs_security.get_security_threat_intel(s, START, END),
    ),
    "sessions": (
        hs_sessions._sessions_memo,
        lambda s: hs_sessions.sessions_endpoint(s, SessionsRequest(), START, END),
    ),
    "sessions_detail": (
        hs_sessions._sessions_memo,
        lambda s: hs_sessions.sessions_detail(s, SessionDetailRequest(), START, END, "192.0.2.1", None),
    ),
    "assets": (hs_assets._memo, lambda s: hs_assets.assets_aggregates(s, AssetsRequest(), START, END)),
    "network_health": (
        hs_network._network_memo,
        lambda s: hs_network.network_health(
            s, _req(bucket_seconds=300, top_n=30, map_asn="all", sections=None), START, END
        ),
    ),
    "network_quality": (
        hs_network._network_memo,
        lambda s: hs_network.network_quality(s, _req(region_country="US"), START, END),
    ),
    "network_pop_health": (
        hs_network._network_memo,
        lambda s: hs_network.get_pop_health(
            s, datetime(2026, 9, 1, 0, tzinfo=UTC), datetime(2026, 9, 1, 2, tzinfo=UTC)
        ),
    ),
    "network_transport": (hs_network._network_memo, lambda s: hs_network.get_transport_metrics(s, START, END)),
    "network_bundle": (
        hs_network._network_memo,
        lambda s: hs_network.network_bundle(s, NetworkBundleRequest(), START, END),
    ),
}


@pytest.fixture(autouse=True)
def _clear_memos() -> Any:
    for memo in _MEMOS:
        memo.cache.clear()
        memo._telemetry_cache.clear()
    yield
    for memo in _MEMOS:
        memo.cache.clear()
        memo._telemetry_cache.clear()


@pytest.mark.parametrize("name", sorted(_SITES))
def test_memo_entries_are_keyed_by_service(name: str) -> None:
    memo, call = _SITES[name]
    call(_service("svc-scope-a"))
    keys = [str(k) for k in memo.cache.keys()]
    assert keys
    assert all(k.startswith("svc-scope-a:") for k in keys), keys


@pytest.mark.parametrize("scope", ["ingest", "all"])
@pytest.mark.parametrize("name", sorted(_SITES))
def test_invalidation_clears_only_the_named_service(name: str, scope: Literal["ingest", "all"]) -> None:
    memo, call = _SITES[name]
    call(_service("svc-scope-b"))
    kept = dict(memo.cache.items())
    assert kept
    call(_service("svc-scope-a"))
    assert len(memo.cache) > len(kept)
    invalidate_service_cache("svc-scope-a", scope=scope)
    if scope == "ingest" and not memo.invalidate_on_ingest:
        assert len(memo.cache) > len(kept)
    else:
        assert dict(memo.cache.items()) == kept


def test_high_scale_analytical_memos_survive_ingest_invalidation() -> None:
    from backend.high_scale import cmcd as hs_cmcd
    from backend.high_scale import rum as hs_rum

    memos = (
        hs_dashboard._dashboard_memo,
        hs_security._security_memo,
        hs_rum._rum_memo,
        hs_cmcd._memo,
        hs_origin._origin_memo,
    )
    key = "svc-ingest-keep:entry"
    try:
        for memo in memos:
            assert memo.invalidate_on_ingest is False
            memo.cache[key] = {"ok": True}
        invalidate_service_cache("svc-ingest-keep", scope="ingest")
        for memo in memos:
            assert key in memo.cache
        invalidate_service_cache("svc-ingest-keep", scope="all")
        for memo in memos:
            assert key not in memo.cache
    finally:
        for memo in memos:
            memo.cache.pop(key, None)
            memo._telemetry_cache.pop(key, None)
