from __future__ import annotations

import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale import cmcd as hs_cmcd
from backend.high_scale import origin as hs_origin
from backend.high_scale import performance as hs_perf
from backend.high_scale import rum as hs_rum
from backend.models.analytics import CmcdRequest
from backend.repositories.utils.response_cache import ResponseMemo
from backend.routers import usage

pytestmark = pytest.mark.no_postgres

START, END = "2026-09-01T00:00:00Z", "2026-09-01T02:00:00Z"
_VOLATILE = {"is_cached", "_response_cache", "response_cache"}


class _Gate:
    def __init__(self) -> None:
        self.calls = 0
        self.entered = threading.Event()
        self.release = threading.Event()
        self.release.set()

    def hit(self) -> None:
        self.calls += 1
        self.entered.set()
        assert self.release.wait(5)


@dataclass
class _Site:
    memo: ResponseMemo
    flight: str
    strip: tuple[str, ...]
    call: Callable[[], Any]
    call_unkeyed: Callable[[], Any] | None


def _as_dict(value: Any) -> Any:
    return value.model_dump() if hasattr(value, "model_dump") else value


def _body(value: Any) -> Any:
    value = _as_dict(value)
    if isinstance(value, dict):
        return {k: v for k, v in value.items() if k not in _VOLATILE}
    return value


def _spy(monkeypatch: pytest.MonkeyPatch, memo: ResponseMemo) -> list[tuple[Any, ...]]:
    log: list[tuple[Any, ...]] = []
    get, coalesce, put = memo.get_with_telemetry, memo.coalesce, memo.put

    def _get(key: str) -> dict | None:
        log.append(("get", key))
        return get(key)

    def _coalesce(key: str, build: Callable[[], dict]) -> dict:
        log.append(("coalesce", key))
        return coalesce(key, build)

    def _put(key: str, value: dict, *, strip: tuple[str, ...] = ()) -> None:
        log.append(("put", key, tuple(strip)))
        put(key, value, strip=strip)

    monkeypatch.setattr(memo, "get_with_telemetry", _get)
    monkeypatch.setattr(memo, "coalesce", _coalesce)
    monkeypatch.setattr(memo, "put", _put)
    return log


def _real_client() -> Any:
    return SimpleNamespace(_http=SimpleNamespace(_transport=SimpleNamespace()), execute=lambda *_a, **_k: [])


def _rum_analytics(monkeypatch: pytest.MonkeyPatch, gate: _Gate) -> _Site:
    def _compute(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        gate.hit()
        return {"beacon_count": 7, "vitals": {"lcp": {"p75": 1.5}}}

    monkeypatch.setattr(hs_rum, "_rum_analytics_compute", _compute)
    keyed = SimpleNamespace(service_id="svc-rum-a", client=_real_client())
    unkeyed = SimpleNamespace(service_id="svc-rum-a", client=SimpleNamespace(execute=lambda *_a, **_k: []))
    return _Site(
        hs_rum._rum_memo,
        "hs_rum_analytics",
        (),
        lambda: hs_rum.rum_analytics(keyed, START, END),  # type: ignore[arg-type]
        lambda: hs_rum.rum_analytics(unkeyed, START, END),  # type: ignore[arg-type]
    )


def _rum_live(monkeypatch: pytest.MonkeyPatch, gate: _Gate) -> _Site:
    def _compute(*_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        gate.hit()
        return [{"metric": "LCP", "value": 1.5}, {"metric": "CLS", "value": 0.1}]

    monkeypatch.setattr(hs_rum, "_rum_live_events_compute", _compute)
    keyed = SimpleNamespace(service_id="svc-rum-l", client=_real_client())
    unkeyed = SimpleNamespace(service_id="svc-rum-l", client=SimpleNamespace(execute=lambda *_a, **_k: []))
    return _Site(
        hs_rum._rum_memo,
        "hs_rum_live",
        (),
        lambda: hs_rum.rum_live_events(keyed, START, END, 25),  # type: ignore[arg-type]
        lambda: hs_rum.rum_live_events(unkeyed, START, END, 25),  # type: ignore[arg-type]
    )


def _cmcd(monkeypatch: pytest.MonkeyPatch, gate: _Gate) -> _Site:
    def _compute(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        gate.hit()
        return {"overview": {"sessions": 3}, "section_timings": {"overview": 1.0}}

    monkeypatch.setattr(hs_cmcd, "_cmcd_aggregates_compute", _compute)
    svc = SimpleNamespace(service_id="svc-cmcd", client=SimpleNamespace(execute=lambda *_a, **_k: []))
    req = CmcdRequest(bucket_seconds=300, top_n=10)

    def _unkeyed() -> Any:
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(hs_cmcd, "_HS_CMCD_CACHE_TTL", 0.0)
            return hs_cmcd.cmcd_aggregates(svc, req, START, END, None, False)  # type: ignore[arg-type]

    return _Site(
        hs_cmcd._memo,
        "hs_cmcd_agg",
        ("section_timings",),
        lambda: hs_cmcd.cmcd_aggregates(svc, req, START, END, None, False),  # type: ignore[arg-type]
        _unkeyed,
    )


def _gated_sections(monkeypatch: pytest.MonkeyPatch, module: Any, gate: _Gate) -> None:
    real = module.HighScaleSections

    def _sections(*args: Any, **kwargs: Any) -> Any:
        gate.hit()
        return real(*args, **kwargs)

    monkeypatch.setattr(module, "HighScaleSections", _sections)


def _origin(monkeypatch: pytest.MonkeyPatch, gate: _Gate) -> _Site:
    _gated_sections(monkeypatch, hs_origin, gate)
    keyed = SimpleNamespace(service_id="svc-origin", client=_real_client())
    unkeyed = SimpleNamespace(service_id="svc-origin", client=SimpleNamespace(execute=lambda *_a, **_k: []))
    req = SimpleNamespace(filters={})
    return _Site(
        hs_origin._origin_memo,
        "hs_origin_agg",
        (),
        lambda: hs_origin.origin_aggregates(keyed, req, START, END, sections={"summary"}),  # type: ignore[arg-type]
        lambda: hs_origin.origin_aggregates(unkeyed, req, START, END, sections={"summary"}),  # type: ignore[arg-type]
    )


def _value_summary(monkeypatch: pytest.MonkeyPatch, gate: _Gate) -> _Site:
    _gated_sections(monkeypatch, hs_perf, gate)
    svc = SimpleNamespace(service_id="svc-value", client=SimpleNamespace(execute=lambda *_a, **_k: []))
    req = SimpleNamespace(filters={}, chart_interval="1 hour")
    return _Site(
        hs_perf._perf_memo,
        "hs_value_summary",
        (),
        lambda: hs_perf.value_summary(svc, req, START, END, sections={"overview"}),  # type: ignore[arg-type]
        lambda: hs_perf.value_summary(svc, req, None, None, sections={"overview"}),  # type: ignore[arg-type]
    )


def _usage_bandwidth(monkeypatch: pytest.MonkeyPatch, gate: _Gate) -> _Site:
    def _fastly_api(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        gate.hit()
        return {"data": [{"start_time": 1_795_514_400, "bandwidth": 1000, "requests": 50}]}

    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _sid: "tok-a")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)
    monkeypatch.setattr(usage, "_fastly_api", _fastly_api)
    src = {"name": "svc-bw", "service_id": "svc-bw", "logging_service_id": "log-bw", "cdn_service_id": "cdn-bw"}
    return _Site(
        usage._USAGE_RESPONSE_MEMO,
        "usage_bandwidth",
        (),
        lambda: usage.usage_bandwidth(start="2026-11-24T10:00:05Z", end="2026-11-24T11:00:05Z", by="hour", source=src),
        None,
    )


_SITES = {
    "rum_analytics": _rum_analytics,
    "rum_live_events": _rum_live,
    "cmcd_aggregates": _cmcd,
    "origin_aggregates": _origin,
    "value_summary": _value_summary,
    "usage_bandwidth": _usage_bandwidth,
}


@pytest.fixture(params=sorted(_SITES))
def site(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> tuple[_Site, _Gate]:
    gate = _Gate()
    built = _SITES[request.param](monkeypatch, gate)
    built.memo.cache.clear()
    built.memo._telemetry_cache.clear()
    yield built, gate
    built.memo.cache.clear()
    built.memo._telemetry_cache.clear()


def _cache_obs(value: Any) -> dict[str, Any] | None:
    value = _as_dict(value)
    if not isinstance(value, dict):
        return None
    return value.get("_response_cache", value.get("response_cache"))


def test_second_call_is_a_cache_hit_with_identical_body(
    site: tuple[_Site, _Gate], monkeypatch: pytest.MonkeyPatch
) -> None:
    s, gate = site
    log = _spy(monkeypatch, s.memo)

    first = s.call()
    assert gate.calls == 1
    key = log[0][1]
    assert log == [("get", key), ("coalesce", f"{s.flight}:{key}"), ("get", key), ("put", key, s.strip)]
    first_obs = _cache_obs(first)
    if first_obs is not None:
        assert first_obs["state"] == "miss"
        assert first_obs["single_flight"] == "leader"

    log.clear()
    second = s.call()
    assert gate.calls == 1
    assert log == [("get", key)]
    second_obs = _cache_obs(second)
    if second_obs is not None:
        assert second_obs["state"] == "hit"
        assert "single_flight" not in second_obs
        assert _as_dict(second)["is_cached"] is True
    expected = _body(first)
    if isinstance(expected, dict):
        expected = {k: v for k, v in expected.items() if k not in s.strip}
    assert _body(second) == expected


def test_concurrent_calls_build_once(site: tuple[_Site, _Gate], monkeypatch: pytest.MonkeyPatch) -> None:
    s, gate = site
    log = _spy(monkeypatch, s.memo)
    gate.release.clear()
    with ThreadPoolExecutor(max_workers=2) as pool:
        leader = pool.submit(s.call)
        assert gate.entered.wait(5)
        follower = pool.submit(s.call)
        deadline = time.monotonic() + 5
        while sum(1 for entry in log if entry[0] == "coalesce") < 2:
            assert time.monotonic() < deadline
            time.sleep(0.005)
        time.sleep(0.02)
        gate.release.set()
        lead, follow = leader.result(5), follower.result(5)
    assert gate.calls == 1
    assert _body(follow) == _body(lead)
    follow_obs = _cache_obs(follow)
    if follow_obs is not None:
        assert follow_obs["single_flight"] == "follower"
        assert follow_obs["state"] == "unknown"
    assert [entry[0] for entry in log].count("put") == 1


def test_unkeyed_branch_builds_without_touching_the_memo(
    site: tuple[_Site, _Gate], monkeypatch: pytest.MonkeyPatch
) -> None:
    s, gate = site
    if s.call_unkeyed is None:
        pytest.skip("site is always keyed")
    log = _spy(monkeypatch, s.memo)
    first = s.call_unkeyed()
    second = s.call_unkeyed()
    assert gate.calls == 2
    assert log == []
    first_body, second_body = _body(first), _body(second)
    if isinstance(first_body, dict):
        first_body.pop("section_timings", None)
        second_body.pop("section_timings", None)
    assert first_body == second_body
    obs = _cache_obs(first)
    if obs is not None:
        assert obs["state"] == "bypass"
        assert "single_flight" not in obs


def test_get_or_build_hits_after_first_build_and_strips_on_put() -> None:
    memo = ResponseMemo(ttl=15, prewarmer=False)
    builds: list[int] = []

    def _build() -> dict:
        builds.append(1)
        return {"rows": [1], "section_timings": {"a": 1.0}}

    first = memo.get_or_build("k", "flight", _build, strip=("section_timings",))
    second = memo.get_or_build("k", "flight", _build, strip=("section_timings",))
    assert len(builds) == 1
    assert first["_response_cache"]["state"] == "miss"
    assert first["section_timings"] == {"a": 1.0}
    assert second["_response_cache"]["state"] == "hit"
    assert "section_timings" not in second
    assert second["rows"] == [1]


def test_get_or_build_runs_build_once_for_concurrent_callers(monkeypatch: pytest.MonkeyPatch) -> None:
    memo = ResponseMemo(ttl=15, prewarmer=False)
    log = _spy(monkeypatch, memo)
    gate = _Gate()
    gate.release.clear()

    def _build() -> dict:
        gate.hit()
        return {"rows": [2]}

    with ThreadPoolExecutor(max_workers=2) as pool:
        leader = pool.submit(memo.get_or_build, "c", "flight", _build)
        assert gate.entered.wait(5)
        follower = pool.submit(memo.get_or_build, "c", "flight", _build)
        deadline = time.monotonic() + 5
        while [entry[0] for entry in log].count("coalesce") < 2:
            assert time.monotonic() < deadline
            time.sleep(0.005)
        time.sleep(0.02)
        gate.release.set()
        lead, follow = leader.result(5), follower.result(5)
    assert gate.calls == 1
    assert lead["rows"] == follow["rows"] == [2]
    assert {lead["_response_cache"]["single_flight"], follow["_response_cache"]["single_flight"]} == {
        "leader",
        "follower",
    }
