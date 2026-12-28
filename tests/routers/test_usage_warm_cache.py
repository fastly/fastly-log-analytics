from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend import config as svcconfig
from backend.core import metadata as metadata_db
from backend.core.fastly import client as fastly_client
from backend.core.metadata import fos_usage
from backend.high_scale import postgres_control
from backend.high_scale import rum as hs_rum
from backend.repositories.utils.response_cache import invalidate_service_cache
from backend.routers import usage

pytestmark = pytest.mark.no_postgres


def _hs_registry(service_ids: set[str], client: Any = None) -> Any:
    class _Reg:
        def resolve(self, sid: str) -> Any:
            if sid in service_ids:
                return SimpleNamespace(service_id=sid, client=client)
            return None

    return _Reg()


def test_fastly_api_warm_hit_across_seconds_in_same_minute_and_misses_on_window_change(monkeypatch):
    calls: list[dict[str, Any]] = []

    def fake_metrics(**kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        return {"data": [{"start_time": kwargs["from_epoch"], "requests": 100}]}

    monkeypatch.setattr(fastly_client, "fastly_platform_metrics", fake_metrics)

    base_from = 1_760_000_040
    base_to = base_from + 3600
    r1 = usage._fastly_api("svc-a", "hour", base_from + 5, base_to + 5, ("requests",), "tok-a")
    r2 = usage._fastly_api("svc-a", "hour", base_from + 45, base_to + 45, ("requests",), "tok-a")
    assert r1 == r2
    assert len(calls) == 1

    usage._fastly_api("svc-a", "hour", base_from + 65, base_to + 65, ("requests",), "tok-a")
    assert len(calls) == 2

    usage._fastly_api("svc-b", "hour", base_from + 5, base_to + 5, ("requests",), "tok-a")
    assert len(calls) == 3

    usage._fastly_api("svc-a", "hour", base_from + 5, base_to + 5, ("requests",), "tok-b")
    assert len(calls) == 4


def test_prefill_excludes_stale_log_edge_ratio_without_losing_platform_counts(monkeypatch):
    cfg = {"service_id": "svc-a", "log_fields": {"groups": []}}
    monkeypatch.setattr(svcconfig, "load_config", lambda sid: cfg)
    monkeypatch.setattr(svcconfig, "get_status", lambda sid: {"edge_ratio": 80})
    monkeypatch.setattr(svcconfig, "load_usage_logging_config", lambda: {})
    monkeypatch.setattr(usage, "_compute_prefill_metadata_averages", lambda *args, **kwargs: (None, None))
    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_registry(set()))
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda sid: "test-token")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda key: key)
    stats = {"data": [{"start_time": 1767225600, "requests": 1000, "edge_requests": 750}]}
    monkeypatch.setattr(usage, "_fastly_api", lambda *args: stats)
    result = asyncio.run(usage.prefill(svcconfig.config_to_source(cfg)))
    assert result.edge_requests_per_day == 750
    assert result.edge_ratio is None


def test_prefill_caches_endpoint_chain_stats_and_edge_ratio_while_reflecting_local_config(monkeypatch):
    source_a = svcconfig.config_to_source({"service_id": "svc-a", "cdn_service_id": "cdn-a"})
    source_b = svcconfig.config_to_source({"service_id": "svc-b", "cdn_service_id": "cdn-b"})

    counts = {"version": 0, "endpoint": 0, "condition": 0, "stats": 0, "ch": 0}
    snapshot_interval = {"value": 5}

    def fake_active_version(svc_id: str, api_key: str) -> int:
        counts["version"] += 1
        return 7

    def fake_log_endpoint(svc_id: str, ver: int, name: str, api_key: str) -> dict[str, Any]:
        counts["endpoint"] += 1
        return {"period": 60, "response_condition": "Log Sampling"}

    def fake_find_condition(cond_name: str, svc_id: str, ver: int, api_key: str) -> dict[str, Any]:
        counts["condition"] += 1
        return {"statement": "randombool(50, 100) && req.restarts == 0"}

    def fake_metrics(**kwargs: Any) -> dict[str, Any]:
        counts["stats"] += 1
        return {"data": [{"start_time": 1_767_225_600, "requests": 1000, "edge_requests": 800}]}

    class _FakeCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            counts["ch"] += 1
            return [{"edge_ratio": 82.5}]

    class _FakePG:
        def request_files_per_flush(self, sid: str) -> float:
            return 4.0

    fake_ch = _FakeCH()
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _sid: "tok-secret")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)
    monkeypatch.setattr(fastly_client, "get_active_version", fake_active_version)
    monkeypatch.setattr(fastly_client, "get_log_endpoint", fake_log_endpoint)
    monkeypatch.setattr(fastly_client, "find_condition", fake_find_condition)
    monkeypatch.setattr(fastly_client, "fastly_platform_metrics", fake_metrics)
    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_registry({"svc-a", "svc-b"}, fake_ch))
    monkeypatch.setattr(usage, "visible_publication_fence_sql", lambda *a, **kw: "1=1")
    monkeypatch.setattr(
        svcconfig,
        "load_config",
        lambda _name: {
            "log_period": 60,
            "provisioning": {
                "sample_rate": 50,
                "edge_only": True,
                "cron_sync": {"snapshot_interval_minutes": snapshot_interval["value"]},
            },
        },
    )
    monkeypatch.setattr(svcconfig, "get_status", lambda _name: {})
    monkeypatch.setattr(svcconfig, "load_usage_logging_config", lambda: {})
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakePG)
    monkeypatch.setattr(hs_rum, "rum_beacons_by_date", lambda *a, **kw: {"2026-11-20": (100, 5)})

    first = asyncio.run(usage.prefill(source_a))
    assert first.log_period_seconds == 60
    assert first.sample_rate == 50
    assert first.edge_only is True
    assert first.edge_ratio == 82.5
    assert first.requests_per_day == 1000
    assert first.snapshot_interval_minutes == 5
    assert counts == {"version": 0, "endpoint": 0, "condition": 0, "stats": 1, "ch": 1}

    snapshot_interval["value"] = 60
    second = asyncio.run(usage.prefill(source_a))
    assert second.log_period_seconds == 60
    assert second.edge_ratio == 82.5
    assert second.requests_per_day == 1000
    assert second.snapshot_interval_minutes == 60
    assert counts == {"version": 0, "endpoint": 0, "condition": 0, "stats": 1, "ch": 1}

    asyncio.run(usage.prefill(source_b))
    assert counts == {"version": 0, "endpoint": 0, "condition": 0, "stats": 2, "ch": 2}


def test_usage_current_storage_warm_hit_service_isolation_time_range_and_invalidation(monkeypatch):
    src_a = {"name": "svc-a", "service_id": "svc-a", "bucket": "b", "prefix": ""}
    src_b = {"name": "svc-b", "service_id": "svc-b", "bucket": "b", "prefix": ""}

    pg_calls = {"storage": 0, "archive": 0, "billing": 0}
    billing_complete = {"value": True}

    class _FakePG:
        def source_storage_window(self, sid: str, start: Any, end: Any) -> dict[str, int]:
            pg_calls["storage"] += 1
            return {"files": 10, "bytes": 5000, "rum_bytes": 500}

        def archive_storage_summary(self, sid: str) -> dict[str, int]:
            pg_calls["archive"] += 1
            return {"live_bytes": 2000, "live_objects": 4, "expired_30d_bytes": 100, "live_rum_bytes": 200}

        def storage_billing_summary(self, sid: str, start: Any, end: Any, *, minimum_days: int = 30) -> Any:
            pg_calls["billing"] += 1
            return (1.5, 0.5, 0.25, billing_complete["value"], ["high-scale:postgres"])

    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_registry({"svc-a", "svc-b"}))
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakePG)
    monkeypatch.setattr(svcconfig, "load_config", lambda _n: {})
    monkeypatch.setattr(svcconfig, "get_status", lambda _n: {"storage_bytes": 1000, "storage_files": 2})
    monkeypatch.setattr(
        "backend.core.metadata.ingest_log.get_quarantine_storage_total",
        lambda _n: 0,
    )

    r1 = usage.usage_current_storage(start="2026-11-24T10:00:05Z", end="2026-11-24T11:00:05Z", source=src_a)
    assert pg_calls == {"storage": 1, "archive": 1, "billing": 1}
    assert r1.archive_bytes == 2000

    r2 = usage.usage_current_storage(start="2026-11-24T10:00:30Z", end="2026-11-24T11:00:30Z", source=src_a)
    assert pg_calls == {"storage": 1, "archive": 1, "billing": 1}
    assert r2.archive_bytes == 2000
    assert r2.is_cached is True

    usage.usage_current_storage(start="2026-11-24T09:00:05Z", end="2026-11-24T11:00:05Z", source=src_a)
    assert pg_calls == {"storage": 1, "archive": 1, "billing": 2}

    usage.usage_current_storage(start="2026-11-24T10:00:05Z", end="2026-11-24T11:00:05Z", source=src_b)
    assert pg_calls == {"storage": 2, "archive": 2, "billing": 3}

    invalidate_service_cache("svc-a")
    usage.usage_current_storage(start="2026-11-24T10:00:30Z", end="2026-11-24T11:00:30Z", source=src_a)
    assert pg_calls == {"storage": 3, "archive": 3, "billing": 4}
    usage.usage_current_storage(start="2026-11-24T10:00:30Z", end="2026-11-24T11:00:30Z", source=src_b)
    assert pg_calls == {"storage": 3, "archive": 3, "billing": 4}

    invalidate_service_cache("svc-a")
    billing_complete["value"] = False
    r_inc_1 = usage.usage_current_storage(start="2026-11-24T10:00:05Z", end="2026-11-24T11:00:05Z", source=src_a)
    r_inc_2 = usage.usage_current_storage(start="2026-11-24T10:00:30Z", end="2026-11-24T11:00:30Z", source=src_a)
    assert r_inc_1.storage_billing_complete is False
    assert r_inc_2.storage_billing_complete is False
    assert r_inc_2.is_cached is True
    assert pg_calls == {"storage": 4, "archive": 4, "billing": 5}

    class _FailingBillingPG(_FakePG):
        def storage_billing_summary(self, sid: str, start: Any, end: Any, *, minimum_days: int = 30) -> Any:
            pg_calls["billing"] += 1
            raise RuntimeError("pg down")

    invalidate_service_cache("svc-a")
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FailingBillingPG)
    r_err_1 = usage.usage_current_storage(start="2026-11-24T10:00:05Z", end="2026-11-24T11:00:05Z", source=src_a)
    r_err_2 = usage.usage_current_storage(start="2026-11-24T10:00:30Z", end="2026-11-24T11:00:30Z", source=src_a)
    assert r_err_1.storage_billing_complete is False
    assert r_err_2.storage_billing_complete is False
    assert "high-scale:postgres_unavailable" in r_err_1.storage_billing_provenance
    assert pg_calls == {"storage": 5, "archive": 5, "billing": 7}


def test_usage_operations_and_log_activity_warm_cache_and_invalidation(monkeypatch):
    src_a = {
        "name": "svc-a",
        "service_id": "svc-a",
        "logging_service_id": "log-a",
        "cdn_service_id": "cdn-a",
    }
    ops_calls = 0

    def fake_ops(sid: str, start_str: str, end_str: str, gran: str) -> dict[str, Any]:
        nonlocal ops_calls
        ops_calls += 1
        return {
            "data": [{"date": "2026-11-24T10:00", "class_a": 10, "class_b": 20}],
            "total_class_a": 10,
            "total_class_b": 20,
        }

    monkeypatch.setattr(fos_usage, "get_usage_operation_buckets", fake_ops)

    o1 = usage.usage_operations(start="2026-11-24T10:00:05Z", end="2026-11-24T11:00:05Z", by="hour", source=src_a)
    o2 = usage.usage_operations(start="2026-11-24T10:00:40Z", end="2026-11-24T11:00:40Z", by="hour", source=src_a)
    assert ops_calls == 1
    assert o1.total_class_a == o2.total_class_a == 10
    assert o2.is_cached is True

    usage.usage_operations(start="2026-11-24T10:00:40Z", end="2026-11-24T11:00:40Z", by="day", source=src_a)
    assert ops_calls == 2

    invalidate_service_cache("svc-a")
    usage.usage_operations(start="2026-11-24T10:00:40Z", end="2026-11-24T11:00:40Z", by="hour", source=src_a)
    assert ops_calls == 3

    activity_calls = {"pg": 0, "fastly": 0}

    class _FakeActivityPG:
        def source_activity(self, sid: str, start: Any, end: Any, by: str) -> list[tuple[str, int, int]]:
            activity_calls["pg"] += 1
            return [("2026-11-24T10:00", 50, 1024)]

    def fake_metrics(**kwargs: Any) -> dict[str, Any]:
        activity_calls["fastly"] += 1
        return {"data": [{"start_time": 1_795_514_400, "requests": 50, "log": 50}]}

    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_registry({"svc-a"}))
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakeActivityPG)
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _sid: "tok-a")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)
    monkeypatch.setattr(fastly_client, "fastly_platform_metrics", fake_metrics)

    a1 = usage.usage_log_activity(source=src_a, start="2026-11-24T10:00:05Z", end="2026-11-24T11:00:05Z", by="hour")
    a2 = usage.usage_log_activity(source=src_a, start="2026-11-24T10:00:40Z", end="2026-11-24T11:00:40Z", by="hour")
    assert activity_calls == {"pg": 1, "fastly": 1}
    assert a1.total_rows == a2.total_rows == 50
    assert a2.is_cached is True

    invalidate_service_cache("svc-a")
    usage.usage_log_activity(source=src_a, start="2026-11-24T10:00:40Z", end="2026-11-24T11:00:40Z", by="hour")
    assert activity_calls["pg"] == 2

    empty_calls = 0

    def fake_empty_then_seeded(src: dict[str, Any], start_str: str, end_str: str, by: str) -> dict[str, Any]:
        nonlocal empty_calls
        empty_calls += 1
        if empty_calls == 1:
            return {"granularity": by, "data": [], "total_rows": 0, "total_bytes": 0}
        return {
            "granularity": by,
            "data": [{"time": "2026-01-01T10:00", "row_count": 300, "bytes": 13000}],
            "total_rows": 300,
            "total_bytes": 13000,
        }

    src_empty = {"name": "svc-empty", "service_id": "svc-empty", "logging_service_id": ""}
    monkeypatch.setattr(usage, "_get_log_activity", fake_empty_then_seeded)
    e1 = usage.usage_log_activity(source=src_empty, start="2026-01-01", end="2026-01-02", by="hour")
    e2 = usage.usage_log_activity(source=src_empty, start="2026-01-01", end="2026-01-02", by="hour")
    assert (e1.total_rows, e2.total_rows, e2.total_bytes, empty_calls) == (0, 300, 13000, 2)


def test_usage_rum_breakdown_high_scale_warm_hit_across_seconds_in_same_minute(monkeypatch):
    src_a = {"name": "svc-a", "service_id": "svc-a"}
    src_b = {"name": "svc-b", "service_id": "svc-b"}
    ch_calls = 0

    def fake_beacons(hs_service: Any, start_str: str, end_str: str) -> dict[str, tuple[int, int]]:
        nonlocal ch_calls
        ch_calls += 1
        return {"2026-11-24": (420, 7)}

    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_registry({"svc-a", "svc-b"}))
    monkeypatch.setattr(hs_rum, "rum_beacons_by_date", fake_beacons)
    monkeypatch.setattr(svcconfig, "load_usage_logging_config", lambda: {"class_a_rate_per_1k": 0.0025})

    r1 = usage.usage_rum_breakdown(start="2026-11-24T10:00:05Z", end="2026-11-24T11:00:05Z", by="day", source=src_a)
    r2 = usage.usage_rum_breakdown(start="2026-11-24T10:00:45Z", end="2026-11-24T11:00:45Z", by="day", source=src_a)
    assert ch_calls == 1
    assert r1.total_beacons == r2.total_beacons == 420

    usage.usage_rum_breakdown(start="2026-11-24T10:01:05Z", end="2026-11-24T11:01:05Z", by="day", source=src_a)
    assert ch_calls == 2

    usage.usage_rum_breakdown(start="2026-11-24T10:00:05Z", end="2026-11-24T11:00:05Z", by="day", source=src_b)
    assert ch_calls == 3

    assert metadata_db is not None


def test_usage_bandwidth_warm_cache_and_invalidation(monkeypatch):
    src_a = {"name": "svc-a", "service_id": "svc-a", "logging_service_id": "log-a", "cdn_service_id": "cdn-a"}
    src_b = {"name": "svc-b", "service_id": "svc-b", "logging_service_id": "log-b", "cdn_service_id": "cdn-b"}
    bw_calls = 0

    def fake_fastly_api(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        nonlocal bw_calls
        bw_calls += 1
        return {"data": [{"start_time": 1_795_514_400, "bandwidth": 1000, "requests": 50}]}

    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _sid: "tok-a")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)
    monkeypatch.setattr(usage, "_fastly_api", fake_fastly_api)

    b1 = usage.usage_bandwidth(start="2026-11-24T10:00:05Z", end="2026-11-24T11:00:05Z", by="hour", source=src_a)
    b2 = usage.usage_bandwidth(start="2026-11-24T10:00:45Z", end="2026-11-24T11:00:45Z", by="hour", source=src_a)
    assert bw_calls == 1
    assert b1.total_bytes == b2.total_bytes == 1000
    assert b1.total_requests == b2.total_requests == 50
    assert b1.complete is True
    assert b1.covered_from == 1_795_514_400
    assert b1.covered_to == 1_795_518_000
    assert b2.is_cached is True

    usage.usage_bandwidth(start="2026-11-24T10:00:45Z", end="2026-11-24T11:00:45Z", by="day", source=src_a)
    assert bw_calls == 2

    usage.usage_bandwidth(start="2026-11-24T10:00:05Z", end="2026-11-24T11:00:05Z", by="hour", source=src_b)
    assert bw_calls == 3

    invalidate_service_cache("svc-a")
    usage.usage_bandwidth(start="2026-11-24T10:00:45Z", end="2026-11-24T11:00:45Z", by="hour", source=src_a)
    assert bw_calls == 4


def test_usage_bandwidth_successful_empty_stats_are_complete_zero(monkeypatch):
    source = {
        "name": "svc-empty",
        "service_id": "svc-empty",
        "logging_service_id": "log-empty",
        "cdn_service_id": "cdn-empty",
    }
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _sid: "tok-empty")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda key: key)
    monkeypatch.setattr(usage, "_fastly_api", lambda *_args, **_kwargs: {"data": []})

    result = usage.usage_bandwidth(
        start="2026-11-24T10:00:00Z",
        end="2026-11-24T11:00:00Z",
        by="hour",
        source=source,
    )

    assert result.data == []
    assert result.total_bytes == result.total_requests == 0
    assert result.complete is True
    assert result.covered_from == int(datetime(2026, 11, 24, 10, tzinfo=UTC).timestamp())
    assert result.covered_to == int(datetime(2026, 11, 24, 11, tzinfo=UTC).timestamp())


def test_usage_get_endpoints_emit_cache_control(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    src = {"name": "svc-a", "service_id": "svc-a", "logging_service_id": "log-a", "cdn_service_id": "cdn-a"}
    app = FastAPI()
    app.include_router(usage.router)
    app.dependency_overrides[usage.get_source] = lambda: src

    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _sid: "tok-a")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)
    monkeypatch.setattr(usage, "_fastly_api", lambda *_a, **_kw: {"data": []})
    monkeypatch.setattr(
        fos_usage,
        "get_usage_operation_buckets",
        lambda *_a, **_kw: {"data": [], "total_class_a": 0, "total_class_b": 0},
    )
    monkeypatch.setattr(svcconfig, "load_usage_logging_config", lambda: {"class_a_rate_per_1k": 0.0025})

    client = TestClient(app)
    for path in (
        "/api/usage/prefill/rates",
        "/api/usage/operations?start=2026-11-24T10:00:00Z&end=2026-11-24T11:00:00Z&by=hour",
        "/api/usage/bandwidth?start=2026-11-24T10:00:00Z&end=2026-11-24T11:00:00Z&by=hour",
    ):
        resp = client.get(path)
        assert resp.status_code == 200, (path, resp.text)
        assert resp.headers.get("cache-control") == usage._USAGE_CACHE_CONTROL


def test_usage_prefill_rates_exposes_the_rum_log_period(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    app = FastAPI()
    app.include_router(usage.router)
    app.dependency_overrides[usage.get_source] = lambda: {"name": "svc-rum-period", "service_id": "svc-rum-period"}
    monkeypatch.setattr(svcconfig, "load_config", lambda _name: {"rum": {"enabled": True, "log_period": 600}})
    monkeypatch.setattr(svcconfig, "get_status", lambda _name: {})
    monkeypatch.setattr(svcconfig, "load_usage_logging_config", lambda: {})

    resp = TestClient(app).get("/api/usage/prefill/rates")
    assert resp.status_code == 200, resp.text
    assert resp.json()["rum_log_period"] == 600


def test_usage_bandwidth_degrades_on_fastly_401_and_403_keeps_502_on_500(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    src = {"name": "svc-auth", "service_id": "svc-auth", "logging_service_id": "log-auth", "cdn_service_id": "cdn-auth"}
    app = FastAPI()
    app.include_router(usage.router)
    app.dependency_overrides[usage.get_source] = lambda: src
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _sid: "tok-auth")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)

    client = TestClient(app)
    for code in (401, 403):
        usage._USAGE_RESPONSE_MEMO.cache.clear()

        def _auth_fail(*_a, _code=code, **_kw):
            raise RuntimeError(f"HTTP {_code} GET /service/cdn-auth/ts/hour\n    Unauthorized")

        monkeypatch.setattr(usage, "_fastly_api", _auth_fail)
        resp = client.get("/api/usage/bandwidth?start=2026-11-24T10:00:00Z&end=2026-11-24T11:00:00Z&by=hour")
        assert resp.status_code == 200, (code, resp.text)
        assert resp.json()["data"] == []
        assert resp.json()["total_bytes"] == 0
        assert resp.json()["total_requests"] == 0
        assert resp.json()["complete"] is False
        assert resp.json()["covered_from"] is None
        assert resp.json()["covered_to"] is None

    usage._USAGE_RESPONSE_MEMO.cache.clear()
    monkeypatch.setattr(usage, "_fastly_api", lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("HTTP 500 boom")))
    resp_500 = client.get("/api/usage/bandwidth?start=2026-11-24T10:00:00Z&end=2026-11-24T11:00:00Z&by=hour")
    assert resp_500.status_code == 502


def test_usage_current_storage_runs_independent_postgres_queries_concurrently(monkeypatch):
    import threading

    src = {"name": "svc-par", "service_id": "svc-par", "bucket": "b", "prefix": ""}
    barrier = threading.Barrier(4, timeout=2.0)

    class _ConcurrentPG:
        def source_storage_window(self, sid: str, start: Any, end: Any) -> dict[str, int]:
            barrier.wait()
            return {"files": 10, "bytes": 5000, "rum_bytes": 500}

        def archive_storage_summary(self, sid: str) -> dict[str, int]:
            barrier.wait()
            return {"live_bytes": 2000, "live_objects": 4, "expired_30d_bytes": 100, "live_rum_bytes": 200}

        def storage_billing_summary(self, sid: str, start: Any, end: Any, *, minimum_days: int = 30) -> Any:
            barrier.wait()
            return (1.5, 0.5, 0.25, True, ["high-scale:postgres"])

    def _quarantine_total(_name: str) -> int:
        barrier.wait()
        return 123

    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_registry({"svc-par"}))
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _ConcurrentPG)
    monkeypatch.setattr(svcconfig, "load_config", lambda _n: {})
    monkeypatch.setattr(svcconfig, "get_status", lambda _n: {"storage_bytes": 1000, "storage_files": 2})
    monkeypatch.setattr("backend.core.metadata.ingest_log.get_quarantine_storage_total", _quarantine_total)

    resp = usage.usage_current_storage(start="2026-11-24T10:00:05Z", end="2026-11-24T11:00:05Z", source=src)
    assert resp.archive_bytes == 2000
    assert resp.quarantine_bytes == 123
    assert resp.storage_billing_complete is True


def test_prefill_runs_metadata_fastly_and_edge_ratio_concurrently(monkeypatch):
    import threading

    source = svcconfig.config_to_source({"service_id": "svc-par-prefill", "cdn_service_id": "cdn-par"})
    barrier = threading.Barrier(4, timeout=2.0)

    class _ConcurrentPG:
        def request_files_per_flush(self, sid: str) -> float:
            barrier.wait()
            return 6.0

    def _concurrent_rum(*_a: Any, **_kw: Any) -> dict[str, tuple[int, int]]:
        barrier.wait()
        return {"2026-11-24": (250, 9)}

    def _concurrent_metrics(**_kw: Any) -> dict[str, Any]:
        barrier.wait()
        return {"data": [{"start_time": 1_767_225_600, "requests": 1000, "edge_requests": 800}]}

    class _ConcurrentCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            barrier.wait()
            return [{"edge_ratio": 77.5}]

    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _sid: "tok-secret")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)
    monkeypatch.setattr(fastly_client, "get_active_version", lambda *_a: None)
    monkeypatch.setattr(fastly_client, "fastly_platform_metrics", _concurrent_metrics)
    monkeypatch.setattr(
        usage,
        "get_high_scale_service_registry",
        lambda: _hs_registry({"svc-par-prefill"}, _ConcurrentCH()),
    )
    monkeypatch.setattr(usage, "visible_publication_fence_sql", lambda *a, **kw: "1=1")
    monkeypatch.setattr(svcconfig, "load_config", lambda _n: {})
    monkeypatch.setattr(svcconfig, "get_status", lambda _n: {})
    monkeypatch.setattr(svcconfig, "load_usage_logging_config", lambda: {})
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _ConcurrentPG)
    monkeypatch.setattr(hs_rum, "rum_beacons_by_date", _concurrent_rum)

    resp = asyncio.run(usage.prefill(source))
    assert resp.avg_nodes_per_flush == 6
    assert resp.rum_beacons_per_day == 250
    assert resp.requests_per_day == 1000
    assert resp.edge_ratio == 77.5


def test_prefill_edge_ratio_bounds_clickhouse_window_and_negative_caches_none(monkeypatch):
    source = svcconfig.config_to_source({"service_id": "svc-edge-none", "cdn_service_id": "cdn-edge-none"})
    ch_queries: list[tuple[str, dict[str, Any] | None]] = []

    class _EmptyEdgeCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            ch_queries.append((sql, params))
            return [{"edge_ratio": None}]

    class _FakePG:
        def request_files_per_flush(self, sid: str) -> float:
            return 2.0

    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _sid: None)
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)
    monkeypatch.setattr(
        usage,
        "get_high_scale_service_registry",
        lambda: _hs_registry({"svc-edge-none"}, _EmptyEdgeCH()),
    )
    monkeypatch.setattr(usage, "visible_publication_fence_sql", lambda *a, **kw: "1=1")
    monkeypatch.setattr(svcconfig, "load_config", lambda _n: {})
    monkeypatch.setattr(svcconfig, "get_status", lambda _n: {})
    monkeypatch.setattr(svcconfig, "load_usage_logging_config", lambda: {})
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakePG)
    monkeypatch.setattr(hs_rum, "rum_beacons_by_date", lambda *a, **kw: {})

    first = asyncio.run(usage.prefill(source))
    second = asyncio.run(usage.prefill(source))
    assert first.edge_ratio is None
    assert second.edge_ratio is None
    assert len(ch_queries) == 1
    sql, params = ch_queries[0]
    assert params is not None
    assert "bucket_start >= {int_start:DateTime64(3)}" in sql
    assert "bucket_start < {int_end:DateTime64(3)}" in sql
    assert timedelta(days=7) - timedelta(minutes=2) <= (params["int_end"] - params["int_start"]) <= timedelta(days=7)
    for start_key in (k for k in params if k.startswith("edge_") and k.endswith("_s")):
        end_key = f"{start_key[:-2]}_e"
        assert end_key in params
        assert f"event_timestamp >= {{{start_key}:DateTime64(3)}}" in sql
        assert f"event_timestamp < {{{end_key}:DateTime64(3)}}" in sql
        assert timedelta(0) < (params[end_key] - params[start_key]) < timedelta(minutes=1)


def test_usage_rum_breakdown_coalesces_concurrent_requests_and_invalidates(monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    src = {"name": "svc-rum-sf", "service_id": "svc-rum-sf"}
    entered = threading.Event()
    release = threading.Event()
    ch_calls = 0

    def slow_beacons(hs_service: Any, start_str: str, end_str: str) -> dict[str, tuple[int, int]]:
        nonlocal ch_calls
        ch_calls += 1
        entered.set()
        release.wait(timeout=2.0)
        return {"2026-11-24": (333, 3)}

    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_registry({"svc-rum-sf"}))
    monkeypatch.setattr(hs_rum, "rum_beacons_by_date", slow_beacons)
    monkeypatch.setattr(svcconfig, "load_usage_logging_config", lambda: {"class_a_rate_per_1k": 0.0025})

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(
            usage.usage_rum_breakdown,
            start="2026-11-24T10:00:05Z",
            end="2026-11-24T11:00:05Z",
            by="day",
            source=src,
        )
        assert entered.wait(timeout=2.0)
        f2 = pool.submit(
            usage.usage_rum_breakdown,
            start="2026-11-24T10:00:30Z",
            end="2026-11-24T11:00:30Z",
            by="day",
            source=src,
        )
        release.set()
        r1 = f1.result()
        r2 = f2.result()

    assert ch_calls == 1
    assert r1.total_beacons == r2.total_beacons == 333

    r3 = usage.usage_rum_breakdown(start="2026-11-24T10:00:45Z", end="2026-11-24T11:00:45Z", by="day", source=src)
    assert ch_calls == 1
    assert r3.is_cached is True

    invalidate_service_cache("svc-rum-sf")
    r4 = usage.usage_rum_breakdown(start="2026-11-24T10:00:45Z", end="2026-11-24T11:00:45Z", by="day", source=src)
    assert ch_calls == 2
    assert r4.total_beacons == 333


def test_round_fastly_epoch_window_aligns_start_without_pushing_end_future():
    base = int(datetime(2026, 12, 24, 10, 15, 35, tzinfo=UTC).timestamp())
    end = base + 3600
    assert usage._round_fastly_epoch_window(base, end, "minute") == (
        int(datetime(2026, 12, 24, 10, 15, 0, tzinfo=UTC).timestamp()),
        int(datetime(2026, 12, 24, 11, 15, 0, tzinfo=UTC).timestamp()),
    )
    assert usage._round_fastly_epoch_window(base, end, "hour") == (
        int(datetime(2026, 12, 24, 10, 0, 0, tzinfo=UTC).timestamp()),
        int(datetime(2026, 12, 24, 11, 15, 0, tzinfo=UTC).timestamp()),
    )
    assert usage._round_fastly_epoch_window(base, end, "day") == (
        int(datetime(2026, 12, 24, 0, 0, 0, tzinfo=UTC).timestamp()),
        int(datetime(2026, 12, 24, 11, 15, 0, tzinfo=UTC).timestamp()),
    )
    sub_min_from = int(datetime(2026, 12, 24, 10, 0, 5, tzinfo=UTC).timestamp())
    sub_min_to = sub_min_from + 40
    assert usage._round_fastly_epoch_window(sub_min_from, sub_min_to, "minute") == (
        int(datetime(2026, 12, 24, 10, 0, 0, tzinfo=UTC).timestamp()),
        sub_min_to,
    )
    assert usage._round_fastly_epoch_window(sub_min_from, sub_min_from, "minute") == (
        int(datetime(2026, 12, 24, 10, 0, 0, tzinfo=UTC).timestamp()),
        sub_min_from,
    )
    exact_min = int(datetime(2026, 12, 24, 10, 0, 0, tzinfo=UTC).timestamp())
    assert usage._round_fastly_epoch_window(exact_min, exact_min, "minute") == (
        exact_min,
        int(datetime(2026, 12, 24, 10, 1, 0, tzinfo=UTC).timestamp()),
    )


def test_usage_log_activity_rolling_swr_shared_pool_and_contextvars(monkeypatch):
    import contextvars
    import threading
    import time
    from datetime import timedelta

    from backend.utils.bounded_cache import SWRTTLCache
    from backend.utils.date_utils import iso_z

    marker: contextvars.ContextVar[str] = contextvars.ContextVar("act_marker", default="unset")
    seen_ctx: list[str] = []
    submitted_pool_calls: list[Any] = []
    orig_submit = usage._LOG_ACTIVITY_POOL.submit

    def _tracking_submit(fn: Any, *args: Any, **kwargs: Any) -> Any:
        submitted_pool_calls.append(fn)
        return orig_submit(fn, *args, **kwargs)

    src = {"name": "svc-act-roll", "service_id": "svc-act-roll", "logging_service_id": "log-roll"}
    pg_calls = 0
    fastly_windows: list[tuple[int, int]] = []
    refreshed = threading.Event()

    class _FakeActivityPG:
        def source_activity(self, sid: str, start: Any, end: Any, by: str) -> list[tuple[str, int, int]]:
            nonlocal pg_calls
            pg_calls += 1
            seen_ctx.append(marker.get())
            if pg_calls == 2:
                refreshed.set()
            return [("2026-12-24T10:00", 10 * pg_calls, 100 * pg_calls)]

    def _fake_fastly(
        entity_id: str | None,
        granularity: str,
        from_epoch: int,
        to_epoch: int,
        metrics: tuple[str, ...],
        api_key: str,
    ) -> dict[str, Any]:
        seen_ctx.append(marker.get())
        fastly_windows.append((from_epoch, to_epoch))
        raise RuntimeError("fastly unavailable")

    short_rolling = SWRTTLCache(maxsize=16, ttl_seconds=0.05, stale_ttl_seconds=60.0)
    monkeypatch.setattr(usage, "_USAGE_ROLLING_LOG_ACTIVITY_CACHE", short_rolling)
    monkeypatch.setattr(usage, "_LOG_ACTIVITY_POOL", SimpleNamespace(submit=_tracking_submit))
    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_registry({"svc-act-roll"}))
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakeActivityPG)
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _sid: "tok-roll")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)
    monkeypatch.setattr(usage, "_fastly_api", _fake_fastly)

    invalidate_service_cache("svc-act-roll")
    now = datetime.now(UTC)
    tok = marker.set("req-1")
    try:
        r1 = usage.usage_log_activity(
            source=src,
            start=iso_z(now - timedelta(hours=1)),
            end=iso_z(now),
            by="minute",
        )
        assert r1.total_rows == 10
        assert len(submitted_pool_calls) == 2
        assert seen_ctx == ["req-1", "req-1"]
        assert fastly_windows[0][0] % 60 == 0
        assert fastly_windows[0][1] % 60 == 0

        r2 = usage.usage_log_activity(
            source=src,
            start=iso_z(now - timedelta(hours=1, minutes=2)),
            end=iso_z(now - timedelta(minutes=2)),
            by="minute",
        )
        assert r2.total_rows == 10
        assert r2.is_cached is True
        assert pg_calls == 1

        time.sleep(0.08)
        usage._USAGE_RESPONSE_MEMO.cache.clear()
        usage._USAGE_LOG_ACTIVITY_CACHE.clear()
        r3 = usage.usage_log_activity(
            source=src,
            start=iso_z(now - timedelta(hours=1, minutes=2)),
            end=iso_z(now - timedelta(minutes=2)),
            by="minute",
        )
        assert r3.total_rows == 10
        assert r3.is_cached is True
        assert refreshed.wait(timeout=2.0)
    finally:
        marker.reset(tok)
        invalidate_service_cache("svc-act-roll")


def test_prewarm_usage_storage_warms_log_activity_windows_fail_soft(monkeypatch):
    src = {"name": "svc-act-pw", "service_id": "svc-act-pw", "bucket": "bkt", "prefix": ""}
    source_activity_calls: list[tuple[str, int]] = []
    log_activity_calls: list[tuple[str, int]] = []

    class _FakePG:
        def source_activity(self, sid: str, start: Any, end: Any, by: str) -> list[tuple[str, int, int]]:
            hours = round((end - start).total_seconds() / 3600.0)
            source_activity_calls.append((by, hours))
            if by == "day":
                raise RuntimeError("30d backfill failed")
            return []

    def _fake_log_activity(*, source: dict[str, Any], start: str, end: str, by: str) -> Any:
        s_dt = datetime.fromisoformat(start.replace("Z", "+00:00"))
        e_dt = datetime.fromisoformat(end.replace("Z", "+00:00"))
        hours = round((e_dt - s_dt).total_seconds() / 3600.0)
        log_activity_calls.append((by, hours))
        if hours == 6:
            raise RuntimeError("6h window failed")
        return None

    monkeypatch.setattr("backend.core.fos_client.get_source_for_service", lambda _sid: src)
    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_registry({"svc-act-pw"}))
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakePG)
    monkeypatch.setattr(usage, "usage_current_storage", lambda **_kw: None)
    monkeypatch.setattr(usage, "usage_log_activity", _fake_log_activity)

    usage.prewarm_usage_storage("svc-act-pw")
    assert source_activity_calls == [("day", 720)]
    assert log_activity_calls == [("minute", 1), ("minute", 6), ("hour", 168)]
