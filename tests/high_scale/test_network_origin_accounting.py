from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale.capture import ALL_CAPTURED
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.network import (
    _network_json_cache,
    _network_memo,
    _network_model_cache,
    get_pop_health,
    get_transport_metrics,
    network_bundle,
    network_quality,
)
from backend.high_scale.origin import _origin_memo, origin_aggregates
from backend.models.analytics import NetworkBundleRequest, NetworkHealthRequest, NetworkQualityRequest
from backend.repositories.utils.response_cache import invalidate_service_cache


class _FakeRealCHClient:
    def __init__(self, responder: Any) -> None:
        self._responder = responder
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._http = SimpleNamespace(_transport=SimpleNamespace())

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        p = dict(params or {})
        self.calls.append((sql, p))
        return self._responder(sql, p)


def _clear_caches() -> None:
    _network_memo.cache.clear()
    _network_model_cache.clear()
    _network_json_cache.clear()
    _origin_memo.cache.clear()


@pytest.mark.no_postgres
@pytest.mark.parametrize("bundled", [False, True])
def test_transport_cache_keeps_exact_window_and_filter(bundled: bool) -> None:
    _clear_caches()

    def responder(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "proto_map" not in sql:
            return []
        start = params["start"]
        end = params["end"]
        event = start.replace(second=10, microsecond=0)
        positive = start <= event < end and params.get("filter_0_0") == "US"
        return [
            {
                "total_reqs": 1,
                "total_bytes": 0,
                "rtt_quants": [None] * 4,
                "avg_retrans": 100.0 if positive else 0.0,
                "proto_map": {"HTTP/2": 1},
            }
        ]

    client = _FakeRealCHClient(responder)
    svc = HighScaleService(service_id="svc-tr-exact-cache", client=client, cursor_secret=b"s", request_watermark=None)
    end = "2026-09-14T12:00:30.000Z"
    us = {"country": {"mode": "include", "values": ["US"]}}
    ca = {"country": {"mode": "include", "values": ["CA"]}}

    def read(start: str, filters: dict[str, Any], window_end: str = end) -> float | None:
        if bundled:
            result = network_bundle(
                svc, NetworkBundleRequest(sections=["transport"], filters=filters), start, window_end
            )
            assert result.transport is not None
            return result.transport.retrans_rate_pct
        return get_transport_metrics(svc, start, window_end, filters).retrans_rate_pct

    assert read("2026-09-14T12:00:00.000Z", us) == 100.0
    assert read("2026-09-14T12:00:20.000Z", us) == 0.0
    assert read("2026-09-14T12:00:10.001Z", us) == 0.0
    assert read("2026-09-14T12:00:00.000Z", us, "2026-09-14T12:00:10.000Z") == 0.0
    assert read("2026-09-14T12:00:00.000Z", us, "2026-09-14T12:00:10.001Z") == 100.0
    assert read("2026-09-14T12:00:00.000Z", ca) == 0.0
    calls = len(client.calls)
    assert read("2026-09-14T12:00:00.000Z", us) == 100.0
    assert read("2026-09-14T12:00:00+00:00", us) == 100.0
    assert read("2026-09-14T13:00:00+01:00", us, "2026-09-14T13:00:30+01:00") == 100.0
    assert read("2026-09-14T12:00:00", us, "2026-09-14T12:00:30") == 100.0
    assert len(client.calls) == calls


@pytest.mark.no_postgres
@pytest.mark.parametrize("bundled", [False, True])
def test_transport_mixed_timezone_window_is_consistent_cold_and_warm(bundled: bool) -> None:
    _clear_caches()

    def responder(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "proto_map" not in sql:
            return []
        assert params["start"] == datetime(2026, 9, 14, 12, 0, 0, tzinfo=UTC)
        assert params["end"] == datetime(2026, 9, 14, 12, 0, 30, tzinfo=UTC)
        return [{"total_reqs": 1, "total_bytes": 0, "rtt_quants": [None] * 4, "avg_retrans": 0, "proto_map": {}}]

    client = _FakeRealCHClient(responder)
    svc = HighScaleService(service_id="svc-mixed-zone", client=client, cursor_secret=b"s", request_watermark=None)
    req = NetworkBundleRequest(sections=["transport"])

    def read(start: str, end: str) -> float | None:
        if bundled:
            transport = network_bundle(svc, req, start, end).transport
            assert transport is not None
            return transport.retrans_rate_pct
        return get_transport_metrics(svc, start, end).retrans_rate_pct

    assert read("2026-09-14T12:00:00", "2026-09-14T12:00:30Z") == 0
    calls = len(client.calls)
    assert read("2026-09-14T13:00:00+01:00", "2026-09-14T12:00:30") == 0
    assert len(client.calls) == calls


@pytest.mark.no_postgres
@pytest.mark.parametrize("bundled", [False, True])
def test_transport_cache_distinguishes_same_wall_time_at_different_offsets(bundled: bool) -> None:
    _clear_caches()

    def responder(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "proto_map" not in sql:
            return []
        return [
            {
                "total_reqs": 1,
                "total_bytes": 0,
                "rtt_quants": [None] * 4,
                "avg_retrans": float(params["start"].hour == 12) * 100,
                "proto_map": {},
            }
        ]

    client = _FakeRealCHClient(responder)
    svc = HighScaleService(service_id="svc-distinct-zones", client=client, cursor_secret=b"s", request_watermark=None)
    req = NetworkBundleRequest(sections=["transport"])

    def read(start: str, end: str) -> float | None:
        if bundled:
            transport = network_bundle(svc, req, start, end).transport
            assert transport is not None
            return transport.retrans_rate_pct
        return get_transport_metrics(svc, start, end).retrans_rate_pct

    assert read("2026-09-14T12:00:00Z", "2026-09-14T12:00:30Z") == 100
    assert read("2026-09-14T12:00:00+01:00", "2026-09-14T12:00:30+01:00") == 0
    assert len([sql for sql, _ in client.calls if "proto_map" in sql]) == 2
    assert len([sql for sql, _ in client.calls if "/* hs_network:window_rows */" in sql]) <= 2


@pytest.mark.no_postgres
@pytest.mark.parametrize("bundled", [False, True])
def test_quality_cache_keeps_exact_window_when_called_from_bundle(bundled: bool) -> None:
    _clear_caches()

    def responder(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "country AS label" in sql:
            return [{"label": "US", "rtt_ms": float(params["start"].second), "reqs": 1}]
        return []

    client = _FakeRealCHClient(responder)
    svc = HighScaleService(
        service_id="svc-quality-exact-cache", client=client, cursor_secret=b"s", request_watermark=None
    )
    filters = {"country": {"mode": "include", "values": ["US"]}}
    end = "2026-09-14T12:00:30.000Z"

    def read(start: str) -> float:
        if bundled:
            result = network_bundle(
                svc, NetworkBundleRequest(sections=["quality"], filters=filters), start, end
            ).quality
            assert result is not None
        else:
            result = network_quality(svc, NetworkQualityRequest(filters=filters), start, end)
        return result.by_country[0].rtt_ms

    assert read("2026-09-14T12:00:01.000Z") == 1.0
    assert read("2026-09-14T12:00:02.000Z") == 2.0
    calls = len(client.calls)
    assert read("2026-09-14T13:00:02+01:00") == 2.0
    assert read("2026-09-14T12:00:02") == 2.0
    assert len(client.calls) == calls


@pytest.mark.no_postgres
@pytest.mark.parametrize("bundled", [False, True])
def test_pop_cache_keeps_exact_window_when_called_from_bundle(bundled: bool) -> None:
    _clear_caches()

    def responder(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS bandwidth_bytes" in sql:
            return [
                {
                    "pop": "SJC",
                    "requests": params["start"].second,
                    "errors": 0,
                    "p50_rtt_us": 10.0,
                    "p95_ttfb_ms": 20.0,
                    "cache_hits": 0,
                    "cache_cacheable": 0,
                    "bandwidth_bytes": 0,
                }
            ]
        return []

    client = _FakeRealCHClient(responder)
    svc = HighScaleService(service_id="svc-pop-exact-cache", client=client, cursor_secret=b"s", request_watermark=None)
    filters = {"country": {"mode": "include", "values": ["US"]}}
    end = "2026-09-14T12:00:30.000Z"

    def read(start: str) -> int:
        if bundled:
            result = network_bundle(svc, NetworkBundleRequest(sections=["pop_health"], filters=filters), start, end)
            assert result.pop_health is not None
            return result.pop_health[0].requests
        return (
            get_pop_health(svc, datetime.fromisoformat(start), datetime.fromisoformat(end), filters=filters)
            .data[0]
            .requests
        )

    assert read("2026-09-14T12:00:01.000Z") == 1
    assert read("2026-09-14T12:00:02.000Z") == 2
    calls = len(client.calls)
    assert read("2026-09-14T13:00:02+01:00") == 2
    assert read("2026-09-14T12:00:02") == 2
    assert len(client.calls) == calls


@pytest.mark.no_postgres
@pytest.mark.parametrize("bundled", [False, True])
def test_shielding_cache_keeps_exact_window_when_called_from_bundle(
    bundled: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.high_scale import network

    _clear_caches()
    network._SHIELD_ACTIVE_CACHE.clear()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(network, "_is_service_edge_only", lambda _: False)

    def responder(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "SELECT count() AS n" in sql:
            return [{"n": int(params["start"].second == 2)}]
        if "INNER JOIN" in sql:
            return [{"edge_pop": "SJC", "shield_pop": "LAX", "requests": 1, "p50_ms": 1, "p95_ms": 1, "p99_ms": 1}]
        return []

    client = _FakeRealCHClient(responder)
    svc = HighScaleService(
        service_id="svc-shield-exact-cache", client=client, cursor_secret=b"s", request_watermark=None
    )
    end = "2026-09-14T12:00:30.000Z"

    def read(start: str) -> bool:
        if bundled:
            health = network_bundle(svc, NetworkBundleRequest(sections=["shielding_analysis"]), start, end).health
            assert health is not None
        else:
            health = network.network_health(svc, NetworkHealthRequest(sections=["shielding_analysis"]), start, end)
        assert health.shielding_analysis is not None
        return health.shielding_analysis.has_data

    assert read("2026-09-14T12:00:01.000Z") is False
    assert read("2026-09-14T12:00:02.000Z") is True
    calls = len(client.calls)
    assert read("2026-09-14T13:00:02+01:00") is True
    assert read("2026-09-14T12:00:02") is True
    assert len(client.calls) == calls


@pytest.mark.no_postgres
def test_transport_pop_fact_cache_does_not_cross_windows() -> None:
    _clear_caches()

    def responder(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "proto_map" in sql:
            return [
                {
                    "total_reqs": 1,
                    "total_bytes": 100,
                    "rtt_quants": [None] * 4,
                    "avg_retrans": 0.0,
                    "proto_map": {"HTTP/2": 1},
                    "pop_reqs_map": {"SJC": 1},
                    "pop_hits_map": {"SJC": 1},
                    "pop_cacheable_map": {"SJC": 1},
                    "pop_bytes_map": {"SJC": 100},
                }
            ]
        if "UNION ALL" in sql:
            assert params["start"].second == 2
            return [
                {"kind": "rollup", "pop": "SJC", "req_count": 1, "errors": 0, "p50_rtt_us": 1, "p95_ttfb_ms": 1},
                {
                    "kind": "fact",
                    "pop": "SJC",
                    "req_count": 1,
                    "cache_hits": 0,
                    "cache_cacheable": 1,
                    "bandwidth_bytes": 200,
                },
            ]
        return []

    client = _FakeRealCHClient(responder)
    svc = HighScaleService(service_id="svc-pop-shared-exact", client=client, cursor_secret=b"s", request_watermark=None)
    end = "2026-09-14T12:00:30.000Z"
    get_transport_metrics(svc, "2026-09-14T12:00:01.000Z", end)
    pop = get_pop_health(svc, datetime.fromisoformat("2026-09-14T12:00:02Z"), datetime.fromisoformat(end))
    assert pop.data[0].bandwidth_bytes == 200
    assert pop.data[0].cache_hit_rate == 0.0
    assert (pop.data[0].cache_hits, pop.data[0].cache_cacheable) == (0, 1)


@pytest.mark.no_postgres
def test_transport_pop_fact_cache_shares_equivalent_timezone_windows() -> None:
    _clear_caches()

    def responder(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "proto_map" in sql:
            return [
                {
                    "total_reqs": 1,
                    "total_bytes": 100,
                    "rtt_quants": [None] * 4,
                    "avg_retrans": 0.0,
                    "proto_map": {"HTTP/2": 1},
                    "pop_reqs_map": {"SJC": 1},
                    "pop_hits_map": {"SJC": 1},
                    "pop_cacheable_map": {"SJC": 1},
                    "pop_bytes_map": {"SJC": 100},
                }
            ]
        assert "request_facts" not in sql
        if "network_minute_dimensions" in sql:
            return [{"pop": "SJC", "req_count": 1, "errors": 0, "p50_rtt_us": 1, "p95_ttfb_ms": 1}]
        return []

    client = _FakeRealCHClient(responder)
    svc = HighScaleService(service_id="svc-pop-shared-zones", client=client, cursor_secret=b"s", request_watermark=None)
    get_transport_metrics(svc, "2026-09-14T12:00:01Z", "2026-09-14T12:00:30Z")
    pop = get_pop_health(
        svc, datetime.fromisoformat("2026-09-14T13:00:01+01:00"), datetime.fromisoformat("2026-09-14T12:00:30")
    )
    assert pop.data[0].bandwidth_bytes == 100
    assert pop.data[0].cache_hit_rate == 100.0


@pytest.mark.no_postgres
def test_pop_health_24h_uses_rollup_errors_and_skips_fact_tdigest(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    def responder(sql: str, _params: dict[str, Any]):
        if "/* hs_network:window_rows */" in sql:
            return []
        if "UNION ALL" in sql:
            return [
                {
                    "kind": "rollup",
                    "pop": "SJC",
                    "req_count": 10_000,
                    "errors": 42,
                    "p50_rtt_us": 19_500.0,
                    "p95_ttfb_ms": 62.5,
                    "cache_hits": 0,
                    "cache_cacheable": 0,
                    "bandwidth_bytes": 0,
                },
                {
                    "kind": "fact",
                    "pop": "SJC",
                    "req_count": 500,
                    "errors": None,
                    "p50_rtt_us": None,
                    "p95_ttfb_ms": None,
                    "cache_hits": 250,
                    "cache_cacheable": 500,
                    "bandwidth_bytes": 50_000,
                },
                {
                    "kind": "rollup",
                    "pop": "LHR",
                    "req_count": 100,
                    "errors": 0,
                    "p50_rtt_us": 1.0,
                    "p95_ttfb_ms": 1.0,
                    "cache_hits": 0,
                    "cache_cacheable": 0,
                    "bandwidth_bytes": 0,
                },
            ]
        return []

    client = _FakeRealCHClient(responder)
    svc = HighScaleService(service_id="svc-pop-ch", client=client, cursor_secret=b"s", request_watermark=None)
    resp = get_pop_health(svc, datetime(2026, 11, 24, 11, 0, tzinfo=UTC), datetime(2026, 11, 25, 11, 0, tzinfo=UTC))

    data_calls = [
        (s, p)
        for s, p in client.calls
        if "/* hs_network:window_rows */" not in s
        and "/* hs_network:window_rows_plan */" not in s
        and "/* network:v2_coverage */" not in s
    ]
    assert len(data_calls) == 1
    sql = data_calls[0][0]
    assert "event_timestamp >= toDateTime(" in sql
    assert "% 20 = 0" not in sql
    assert "cityHash64(event_id)" not in sql
    assert "quantileTDigest" not in sql
    assert "sum(if(semantic_version >= 3, w_errors, toFloat64(errors)))" in sql
    assert resp.data[0].requests == 10_000
    assert resp.data[0].errors == 42
    assert resp.data[0].p50_rtt_us == 19_500.0
    assert resp.data[0].p95_ttfb_ms == 62.5
    assert resp.data[0].cache_hit_rate == 50.0
    assert (resp.data[0].cache_hits, resp.data[0].cache_cacheable) == (5_000, 10_000)
    assert resp.data[1].pop == "LHR" and resp.data[1].cache_hit_rate == 0.0
    assert (resp.data[1].cache_hits, resp.data[1].cache_cacheable) == (None, None)


@pytest.mark.no_postgres
def test_network_caches_survive_ingest_invalidation_for_the_same_window(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    def responder(sql: str, _params: dict[str, Any]):
        if "FROM network_minute_dimensions" in sql:
            return [{"dimension": "country", "label": "US", "rtt_ms": 25.0, "reqs": 100}]
        if "cache_state" in sql:
            return [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 200
        if "proto_map" in sql:
            return [
                {
                    "total_reqs": 50,
                    "total_bytes": 5000,
                    "rtt_quants": [10000.0, 20000.0, 30000.0, 40000.0],
                    "avg_retrans": 0.1,
                    "avg_ploss_pct": 0.2,
                    "avg_del_rate_mbps": 10.0,
                    "proto_map": {"HTTP/2": 50},
                }
            ]
        return []

    client = _FakeRealCHClient(responder)
    svc = HighScaleService(service_id="svc-net-cache", client=client, cursor_secret=b"s", request_watermark=None)

    network_quality(svc, NetworkQualityRequest(), "2026-11-24T10:57:15.150Z", "2026-11-25T10:57:15.150Z")
    get_transport_metrics(svc, "2026-11-24T10:57:15.150Z", "2026-11-25T10:57:15.150Z")
    network_bundle(
        svc,
        NetworkBundleRequest(sections=["quality", "transport"]),
        "2026-11-24T10:57:15.150Z",
        "2026-11-25T10:57:15.150Z",
    )
    calls_after_cold = len(client.calls)

    invalidate_service_cache("svc-net-cache", scope="ingest")

    q_hit = network_quality(svc, NetworkQualityRequest(), "2026-11-24T10:57:15.150Z", "2026-11-25T10:57:15.150Z")
    t_hit = get_transport_metrics(svc, "2026-11-24T10:57:15.150Z", "2026-11-25T10:57:15.150Z")
    b_hit = network_bundle(
        svc,
        NetworkBundleRequest(sections=["quality", "transport"]),
        "2026-11-24T10:57:15.150Z",
        "2026-11-25T10:57:15.150Z",
    )
    assert len(client.calls) == calls_after_cold
    assert q_hit.is_cached is True
    assert t_hit.total_requests == 1000
    assert b_hit.is_cached is True

    invalidate_service_cache("svc-net-cache", scope="all")
    assert len(_network_memo.cache) == 0
    assert len(_network_model_cache) == 0
    assert len(_network_json_cache) == 0


@pytest.mark.no_postgres
@pytest.mark.parametrize("sections", [{"slow_urls"}, {"slow_urls", "status_codes"}])
def test_unrequested_legacy_dimension_cannot_certify_mixed_origin_coverage(sections: set[str]) -> None:
    def responder(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        legacy = "OR capture_v1 = 0" in sql
        return [
            {
                "dimension": "url",
                "value": "/slow",
                "requests": 50,
                "latency_q": [1000.0, 5000.0, 9000.0],
                "latency_n": 50,
                "captured": 0 if legacy else ALL_CAPTURED,
            }
        ]

    client = _FakeRealCHClient(responder)
    svc = HighScaleService(service_id="svc-legacy", client=client, cursor_secret=b"s", request_watermark=None)
    result = origin_aggregates(svc, SimpleNamespace(filters={}), None, None, sections=sections)
    assert not result["slow_urls"]["rows"]
    assert len([sql for sql, _ in client.calls if "origin:legacy_requests" not in sql]) == 1


@pytest.mark.no_postgres
def test_origin_aggregates_batches_dimensions_into_single_scan_and_exact_caches() -> None:
    _clear_caches()

    def responder(sql: str, _params: dict[str, Any]):
        if "origin:summary" in sql:
            return [
                {
                    "requests": 100,
                    "origin_5xx": 2,
                    "origin_4xx": 1,
                    "latency_q": [1000.0, 2500.0, 4000.0],
                    "latency_n": 100,
                    "ottlb_q": [1200.0, 3000.0],
                    "ottlb_n": 100,
                    "elapsed_q": [1500.0, 3500.0],
                    "elapsed_n": 100,
                    "total_bytes": 50_000,
                }
            ]
        if "origin:dimensions_batch" in sql:
            return [
                {
                    "dimension": "url",
                    "value": "/slow",
                    "requests": 50,
                    "origin_5xx": 1,
                    "latency_q": [1000.0, 5000.0, 9000.0],
                    "latency_n": 50,
                },
                {
                    "dimension": "status",
                    "value": "200",
                    "requests": 98,
                    "origin_5xx": 0,
                    "latency_q": [],
                    "latency_n": 0,
                },
                {
                    "dimension": "status",
                    "value": "503",
                    "requests": 2,
                    "origin_5xx": 2,
                    "latency_q": [],
                    "latency_n": 0,
                },
                {
                    "dimension": "edge",
                    "value": "true",
                    "requests": 70,
                    "origin_5xx": 1,
                    "latency_q": [1000.0, 2000.0, 3000.0],
                    "latency_n": 70,
                },
                {
                    "dimension": "edge",
                    "value": "false",
                    "requests": 30,
                    "origin_5xx": 1,
                    "latency_q": [1200.0, 2200.0, 3200.0],
                    "latency_n": 30,
                },
                {
                    "dimension": "pop",
                    "value": "SJC",
                    "requests": 100,
                    "origin_5xx": 2,
                    "latency_q": [1000.0, 2500.0, 4000.0],
                    "latency_n": 100,
                },
                {
                    "dimension": "oip",
                    "value": "10.0.0.1",
                    "requests": 100,
                    "origin_5xx": 2,
                    "latency_q": [1000.0, 2500.0, 4000.0],
                    "latency_n": 100,
                },
            ]
        return []

    client = _FakeRealCHClient(lambda sql, params: [dict(row, captured=ALL_CAPTURED) for row in responder(sql, params)])
    svc = HighScaleService(service_id="svc-orig-ch", client=client, cursor_secret=b"s", request_watermark=None)
    req = SimpleNamespace(
        filters={},
        slow_urls_limit=20,
        slow_urls_min_requests=10,
        pop_latency_limit=30,
        ip_health_limit=30,
    )
    sections = {"summary", "slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"}
    res = origin_aggregates(svc, req, "2026-11-24T10:57:00Z", "2026-11-25T10:57:00Z", sections=sections)

    dim_calls = [
        (sql, params)
        for sql, params in client.calls
        if "FROM origin_minute_dimensions" in sql
        and "origin:semantic_versions" not in sql
        and "origin:legacy_precheck" not in sql
    ]
    assert len(dim_calls) == 1
    assert any("origin:legacy_precheck" in sql for sql, _ in client.calls)
    dim_sql, dim_params = dim_calls[0]
    assert "origin:dimensions_batch" in dim_sql
    assert "Array(String)" not in dim_sql
    assert "LIMIT {" not in dim_sql
    assert "LIMIT 100 BY dimension" in dim_sql
    assert "dimension IN ({dim_0:String}" in dim_sql
    assert "dimension = 'url', toFloat64(ifNotFinite(latency_q[1], -1.0))" in dim_sql
    assert "toFloat64(ifNotFinite(latency_q[2], -1.0))" in dim_sql
    assert "dims" not in dim_params
    assert "per_dim_limit" not in dim_params
    assert {dim_params[k] for k in dim_params if k.startswith("dim_")} == {"url", "status", "edge", "pop", "oip"}
    assert res["slow_urls"]["rows"][0]["url"] == "/slow"
    assert res["status_codes"]["rows"][0] == {"status": 200, "count": 98, "pct": 98.0}
    assert res["path_breakdown"]["shielding_detected"] is True
    assert res["pop_latency"]["rows"][0]["pop"] == "SJC"
    assert res["ip_health"]["rows"][0]["error_pct"] == pytest.approx(2.0)

    calls_before = len(client.calls)
    res_hit = origin_aggregates(svc, req, "2026-11-24T10:57:00Z", "2026-11-25T10:57:00Z", sections=sections)
    assert len(client.calls) == calls_before
    assert res_hit["is_cached"] is True
    assert calls_before == 5
    for suffix in ("10.100", "45.900", "45.900"):
        origin_aggregates(svc, req, f"2026-11-24T10:57:{suffix}Z", "2026-11-25T10:57:00Z", sections={"summary"})
    partial_calls = client.calls[calls_before:]
    assert len(partial_calls) == 5
    summary_calls = [(sql, p) for sql, p in partial_calls if "origin:summary" in sql]
    assert len(summary_calls) == 2
    assert all("origin_minute_summary" in sql and "edge_0_s" in p for sql, p in summary_calls)
    assert not any("origin:facts_summary" in sql for sql, _ in partial_calls)
    leg_calls = [(sql, p) for sql, p in partial_calls if "origin:legacy_requests" in sql]
    assert len(leg_calls) == 2
    assert all("lr_0_s" in p and "lr_1_s" in p for _, p in leg_calls)
    invalidate_service_cache("svc-orig-ch", scope="ingest")
    origin_aggregates(svc, req, "2026-11-24T10:57:45.900Z", "2026-11-25T10:57:00Z", sections={"summary"})
    assert len(client.calls) == calls_before + 5
    invalidate_service_cache("svc-orig-ch", scope="all")
    origin_aggregates(svc, req, "2026-11-24T10:57:45.900Z", "2026-11-25T10:57:00Z", sections={"summary"})
    assert len(client.calls) == calls_before + 8


@pytest.mark.no_postgres
def test_log_accounting_index_and_invalidation_scope() -> None:
    from backend.high_scale.postgres_control.control_plane import (
        _CONCURRENT_BILLING_INDEXES,
        SOURCE_OBJECTS_REQUEST_FLUSH_INDEX,
    )
    from backend.routers.admin import log_accounting as _la

    idx_map = dict(_CONCURRENT_BILLING_INDEXES)
    assert SOURCE_OBJECTS_REQUEST_FLUSH_INDEX in idx_map
    ddl = idx_map[SOURCE_OBJECTS_REQUEST_FLUSH_INDEX]
    assert "(service_id, object_key)" in ddl
    assert "INCLUDE (accepted_rows)" in ddl
    assert "WHERE domain = 'request' AND status NOT IN ('discovered', 'claimed')" in ddl

    _la._LOCAL_COUNTS_CACHE.set(("test-key",), {"2026-11-25T10": (10, 1)})
    invalidate_service_cache("svc-1", scope="ingest")
    assert _la._LOCAL_COUNTS_CACHE.get(("test-key",)) == {"2026-11-25T10": (10, 1)}

    invalidate_service_cache("svc-1", scope="all")
    assert _la._LOCAL_COUNTS_CACHE.get(("test-key",)) is None


@pytest.mark.no_postgres
def test_insights_evaluator_concurrency_caps() -> None:
    from backend.high_scale.insights import evaluator as _ev

    assert _ev._MAX_WORKERS == 2
    assert _ev._BACKGROUND_MAX_WORKERS == 2
    assert _ev._COLD_POOL._max_workers == 1
    assert _ev._REFRESH_POOL._max_workers == 1


@pytest.mark.no_postgres
def test_insights_url_batches_avoid_double_scan_subquery() -> None:
    from backend.high_scale.insights import batches as _b

    sql_perf, _ = _b._build_url_perf(
        {"url_latency_regression", "compression_drop"},
        present={"url", "elapsed", "content_type", "resp_bytes", "compression"},
        rollup_span=None,
        filter_clause="",
    )
    sql_cache, _ = _b._build_url_cache(
        {"cache_collapse", "pass_rate_surge"},
        present={"url", "cache_status"},
        rollup_span=None,
        filter_clause="",
    )
    assert "WHERE url IN (SELECT url FROM base" not in sql_perf
    assert "WHERE url IN (SELECT url FROM base" not in sql_cache


@pytest.mark.no_postgres
def test_usage_log_covering_index_hour_aligned_skip_and_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core.metadata import fos_usage as _fu

    assert any(
        "idx_usage_service_ts_agg" in stmt
        and "(service_id, timestamp, operation_class, operation_type, count, bytes)" in stmt
        for stmt in _fu._SCHEMA
    )

    class _FakeCursor:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self._rows = rows

        def fetchall(self) -> list[dict[str, Any]]:
            return self._rows

    class _FakeCon:
        def __init__(self) -> None:
            self.calls: list[tuple[str, list[Any]]] = []

        def execute(self, sql: str, params: list[Any]) -> _FakeCursor:
            self.calls.append((sql, list(params)))
            return _FakeCursor([{"operation_class": "A", "operation_type": "list_objects", "c": 42, "b": 1024}])

    _fu._USAGE_AGG_CACHE.clear()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    con = _FakeCon()

    rows1 = _fu._query_usage_log_aggregate_rollup(
        con, "svc-u1", "2026-11-24T12:00:00.000Z", "2026-11-25T12:15:00.000Z", ""
    )
    assert len(con.calls) == 1
    sql_aligned = con.calls[0][0]
    assert "hour >= ? AND hour < ?" in sql_aligned
    assert sql_aligned.count("FROM usage_log\n") == 1
    assert rows1 == [{"operation_class": "A", "operation_type": "list_objects", "c": 42, "b": 1024}]

    rows2 = _fu._query_usage_log_aggregate_rollup(
        con, "svc-u1", "2026-11-24T12:00:00.000Z", "2026-11-25T12:15:00.000Z", ""
    )
    assert len(con.calls) == 1
    assert rows2 == rows1

    _fu._invalidate_usage_agg_cache("svc-u1")
    _fu._query_usage_log_aggregate_rollup(con, "svc-u1", "2026-11-24T12:00:00.000Z", "2026-11-25T12:15:00.000Z", "")
    assert len(con.calls) == 2

    _fu._query_usage_log_aggregate_rollup(con, "svc-u1", "2026-11-24T12:05:00.000Z", "2026-11-25T12:15:00.000Z", "")
    assert len(con.calls) == 3
    sql_unaligned = con.calls[2][0]
    assert "hour > ? AND hour < ?" in sql_unaligned
    assert sql_unaligned.count("FROM usage_log\n") == 2
    _fu._USAGE_AGG_CACHE.clear()
