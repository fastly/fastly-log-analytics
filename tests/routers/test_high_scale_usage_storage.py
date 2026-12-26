from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from backend import config as svcconfig
from backend.high_scale import postgres_control
from backend.repositories.utils.response_cache import ResponseMemo, invalidate_service_cache
from backend.routers import usage
from backend.utils.bounded_cache import CacheRegistry, SWRTTLCache


def _hs_reg(sids: set[str]):
    class _Reg:
        def resolve(self, sid: str):
            return SimpleNamespace(service_id=sid) if sid in sids else None

    return _Reg()


def test_ingest_scoped_invalidation_preserves_usage_memo_and_rolling_swr_caches():
    analytics_memo = ResponseMemo(ttl=60.0, maxsize=16)
    analytics_memo.put("svc-ch-storage:analytics", {"ok": True})
    usage._USAGE_RESPONSE_MEMO.put("svc-ch-storage:usage", {"ok": True})
    usage._USAGE_ROLLING_STORAGE_CACHE[("svc-ch-storage", "svc-ch-storage", "b", "", 6, True, 30)] = {"ok": True}
    usage._SOURCE_STORAGE_WINDOW_CACHE[("svc-ch-storage", "svc-ch-storage", 30)] = {"total_files": 1, "total_bytes": 10}
    usage._ARCHIVE_STORAGE_SUMMARY_CACHE["svc-ch-storage"] = (10, 3, 0, 0, True)

    try:
        invalidate_service_cache("svc-ch-storage", scope="ingest")
        assert analytics_memo.get("svc-ch-storage:analytics") is None
        assert usage._USAGE_RESPONSE_MEMO.get("svc-ch-storage:usage") is not None
        assert (
            usage._USAGE_ROLLING_STORAGE_CACHE.get(("svc-ch-storage", "svc-ch-storage", "b", "", 6, True, 30))
            is not None
        )
        assert usage._SOURCE_STORAGE_WINDOW_CACHE.get(("svc-ch-storage", "svc-ch-storage", 30)) is not None
        assert usage._ARCHIVE_STORAGE_SUMMARY_CACHE.get("svc-ch-storage") is not None

        invalidate_service_cache("svc-ch-storage")
        assert usage._USAGE_RESPONSE_MEMO.get("svc-ch-storage:usage") is None
        assert (
            usage._USAGE_ROLLING_STORAGE_CACHE.get(("svc-ch-storage", "svc-ch-storage", "b", "", 6, True, 30)) is None
        )
        assert usage._SOURCE_STORAGE_WINDOW_CACHE.get(("svc-ch-storage", "svc-ch-storage", 30)) is None
        assert usage._ARCHIVE_STORAGE_SUMMARY_CACHE.get("svc-ch-storage") is None
    finally:
        invalidate_service_cache("svc-ch-storage")


def test_log_discovery_cron_invalidation_scope_depends_on_force_and_discovered(monkeypatch):
    from backend.cron.jobs import sync as sync_mod

    monkeypatch.delenv("FLA_DEV_NO_CRONS", raising=False)
    monkeypatch.setattr("backend.config.VALKEY_URL", "")
    monkeypatch.setattr(
        "backend.config.load_config",
        lambda _sid: {
            "service_id": "svc-disc",
            "log_period": 10,
            "provisioning": {"cron_sync": {"enabled": True, "polling_mode": "fixed"}},
        },
    )
    monkeypatch.setattr(
        sync_mod,
        "get_source_for_service",
        lambda _sid: {"name": "svc-disc", "service_id": "svc-disc", "bucket": "b"},
    )
    monkeypatch.setattr("backend.utils.telemetry.should_defer_cron", lambda *_a, **_kw: True)
    monkeypatch.setattr("backend.cron.jobs._common.publish_sync_status_safe", MagicMock())
    monkeypatch.setattr("backend.cron.jobs._common.finalize_cron_duration", MagicMock())

    @contextmanager
    def _fake_cron_run(*_a, **_kw):
        yield SimpleNamespace(ok=True, run_id=None, include_log_output=False, success=MagicMock(), fail=MagicMock())

    monkeypatch.setattr(sync_mod, "cron_run", _fake_cron_run)

    inv_mock = MagicMock()
    monkeypatch.setattr(sync_mod, "invalidate_service_cache", inv_mock)

    monkeypatch.setattr(sync_mod, "discover_prefix", lambda *_a, **_kw: 0)
    sync_mod._run_log_discovery_cron.__wrapped__("svc-disc", force=False)
    inv_mock.assert_not_called()

    monkeypatch.setattr(sync_mod, "discover_prefix", lambda *_a, **_kw: 2)
    sync_mod._run_log_discovery_cron.__wrapped__("svc-disc", force=False)
    inv_mock.assert_called_once_with("svc-disc", scope="ingest")

    inv_mock.reset_mock()
    monkeypatch.setattr(sync_mod, "_claim_heavy_refresh", lambda _sid: False)
    sync_mod._run_log_discovery_cron.__wrapped__("svc-disc", force=True)
    inv_mock.assert_called_once_with("svc-disc")


def test_prewarm_usage_storage_warms_24h_6h_and_1h_sharing_30d_source_and_archive_caches(monkeypatch):
    assert isinstance(usage._SOURCE_STORAGE_WINDOW_CACHE, SWRTTLCache)
    assert isinstance(usage._ARCHIVE_STORAGE_SUMMARY_CACHE, SWRTTLCache)
    assert "routers.usage._SOURCE_STORAGE_WINDOW_CACHE" in CacheRegistry.names()
    assert "routers.usage._ARCHIVE_STORAGE_SUMMARY_CACHE" in CacheRegistry.names()

    invalidate_service_cache("svc-pw11")
    usage._STORAGE_INSPECTION_CACHE.clear()

    calls = {"source": 0, "archive": 0, "billing": 0}

    class _FakePG:
        def source_storage_window(self, sid, start, end):
            calls["source"] += 1
            return {"files": 10, "bytes": 5000, "rum_bytes": 500}

        def archive_storage_summary(self, sid):
            calls["archive"] += 1
            return {"live_bytes": 2000, "live_objects": 6, "expired_30d_bytes": 100, "live_rum_bytes": 200}

        def storage_billing_summary(self, sid, start, end, *, minimum_days=30):
            calls["billing"] += 1
            hours = round((end - start).total_seconds() / 3600.0)
            return (float(hours), 0.0, 0.0, True, ["high-scale:archive_manifests", "high-scale:source_objects"])

    src = {"name": "svc-pw11", "service_id": "svc-pw11", "bucket": "b", "prefix": ""}
    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_reg({"svc-pw11"}))
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakePG)
    monkeypatch.setattr(svcconfig, "load_config", lambda _n: {})
    monkeypatch.setattr(svcconfig, "get_status", lambda _n: {"storage_bytes": 100, "storage_files": 1})
    monkeypatch.setattr("backend.core.metadata.ingest_log.get_quarantine_storage_total", lambda _n: 0)
    monkeypatch.setattr("backend.core.fos_client.get_source_for_service", lambda _sid: src)

    usage.prewarm_usage_storage("svc-pw11")

    assert calls == {"source": 1, "archive": 1, "billing": 5}

    invalidate_service_cache("svc-pw11", scope="ingest")
    now = datetime.now(UTC)
    for hours in (24, 6, 1, 168, 720):
        s = (now - timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:00Z")
        e = now.strftime("%Y-%m-%dT%H:%M:00Z")
        resp = usage.usage_current_storage(start=s, end=e, source=src)
        assert resp.is_cached is True
        assert resp.live_billed_gb_hours == float(hours)
    assert calls == {"source": 1, "archive": 1, "billing": 5}

    invalidate_service_cache("svc-pw11")


def test_swr_storage_fetch_serves_stale_immediately_and_refreshes_in_background():
    short_cache = SWRTTLCache(maxsize=8, ttl_seconds=0.05, stale_ttl_seconds=60.0)
    calls = 0
    refreshed = threading.Event()

    def _fetch():
        nonlocal calls
        calls += 1
        if calls == 2:
            time.sleep(0.05)
            refreshed.set()
        return {"v": calls}

    assert usage._swr_storage_fetch(short_cache, ("k",), _fetch, label="storage-swr-test") == {"v": 1}
    time.sleep(0.08)

    t0 = time.monotonic()
    stale = usage._swr_storage_fetch(short_cache, ("k",), _fetch, label="storage-swr-test")
    assert stale == {"v": 1}
    assert time.monotonic() - t0 < 0.04
    assert refreshed.wait(timeout=2.0)

    deadline = time.monotonic() + 1.0
    while short_cache.get(("k",)) != {"v": 2} and time.monotonic() < deadline:
        time.sleep(0.01)
    assert short_cache.get(("k",)) == {"v": 2}


def test_source_objects_activity_covering_index_registered_and_built():
    from backend.high_scale.postgres_control.control_plane import (
        _CONCURRENT_BILLING_INDEXES,
        SOURCE_OBJECTS_ACTIVITY_INDEX,
        PostgresControlPlane,
    )

    idx_map = dict(_CONCURRENT_BILLING_INDEXES)
    assert SOURCE_OBJECTS_ACTIVITY_INDEX in idx_map
    ddl = idx_map[SOURCE_OBJECTS_ACTIVITY_INDEX]
    assert "INCLUDE (log_lines, accepted_rows, malformed_rows, size_bytes)" in ddl
    assert "WHERE status NOT IN ('discovered', 'claimed')" in ddl

    executed: list[str] = []

    class FakeConn:
        autocommit = False

        def execute(self, sql, params=None):
            executed.append(sql)
            res = MagicMock()
            if "pg_try_advisory_lock" in sql:
                res.fetchone.return_value = (True,)
            else:
                res.fetchone.return_value = None
            return res

    class FakePool:
        @contextmanager
        def connection(self, timeout=None):
            yield FakeConn()

    cp = PostgresControlPlane(pool=FakePool())
    assert cp.ensure_committed_manifest_index() == "built"
    assert any(SOURCE_OBJECTS_ACTIVITY_INDEX in s and s.startswith("CREATE INDEX CONCURRENTLY") for s in executed)


def test_rolling_storage_cache_key_supports_sub_hour_run_window_and_swr_billing_caches(monkeypatch):
    now = datetime(2026, 11, 26, 12, 0, 0, tzinfo=UTC)
    src = {"name": "svc-run", "service_id": "svc-run", "bucket": "b", "prefix": ""}

    assert (
        usage._rolling_storage_cache_key(
            "svc-run", src, now - timedelta(seconds=120), now, now, delete_after=True, retention_days=30
        )
        is None
    )
    k_run_1 = usage._rolling_storage_cache_key(
        "svc-run", src, now - timedelta(seconds=610), now, now, delete_after=True, retention_days=30
    )
    k_run_2 = usage._rolling_storage_cache_key(
        "svc-run", src, now - timedelta(seconds=640), now, now, delete_after=True, retention_days=30
    )
    assert k_run_1 is not None and k_run_1 == k_run_2
    assert k_run_1[4] == ("5m", 2)

    invalidate_service_cache("svc-run")
    calls = {"billing": 0}
    pg_fail = {"value": False}

    class _FakePG:
        def source_storage_window(self, sid, start, end):
            return {"files": 1, "bytes": 100, "rum_bytes": 0}

        def archive_storage_summary(self, sid):
            return {"live_bytes": 100, "live_objects": 1, "expired_30d_bytes": 0, "live_rum_bytes": 0}

        def storage_billing_summary(self, sid, start, end, *, minimum_days=30):
            calls["billing"] += 1
            if pg_fail["value"]:
                raise RuntimeError("pg transient down")
            return (1.0, 0.0, 0.0, True, ["high-scale:archive_manifests"])

    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_reg({"svc-run"}))
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakePG)
    monkeypatch.setattr(svcconfig, "load_config", lambda _n: {})
    monkeypatch.setattr(svcconfig, "get_status", lambda _n: {"storage_bytes": 10, "storage_files": 1})
    monkeypatch.setattr("backend.core.metadata.ingest_log.get_quarantine_storage_total", lambda _n: 0)

    real_now = datetime.now(UTC)
    s_iso = (real_now - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    e_iso = real_now.strftime("%Y-%m-%dT%H:%M:%SZ")
    r1 = usage.usage_current_storage(start=s_iso, end=e_iso, source=src)
    assert r1.storage_billing_complete is True
    assert calls == {"billing": 1}

    s2_iso = (real_now - timedelta(minutes=10) + timedelta(seconds=20)).strftime("%Y-%m-%dT%H:%M:%SZ")
    e2_iso = (real_now + timedelta(seconds=20)).strftime("%Y-%m-%dT%H:%M:%SZ")
    r2 = usage.usage_current_storage(start=s2_iso, end=e2_iso, source=src)
    assert r2.is_cached is True
    assert calls == {"billing": 1}

    usage._USAGE_ROLLING_STORAGE_CACHE.clear()
    usage._USAGE_RESPONSE_MEMO.cache.clear()
    usage.usage_current_storage(start=s_iso, end=e_iso, source=src)
    assert calls == {"billing": 1}

    invalidate_service_cache("svc-run")
    pg_fail["value"] = True
    r_err1 = usage.usage_current_storage(start=s_iso, end=e_iso, source=src)
    r_err2 = usage.usage_current_storage(start=s_iso, end=e_iso, source=src)
    assert r_err1.storage_billing_complete is False and r_err2.storage_billing_complete is False
    assert calls["billing"] == 3
    invalidate_service_cache("svc-run")


def test_prewarm_usage_storage_batches_pg_billing_multi_window_and_uses_330s_ttls(monkeypatch):
    assert usage._USAGE_RESPONSE_MEMO.cache.ttl_seconds == 330.0
    assert usage._USAGE_ROLLING_STORAGE_CACHE.ttl_seconds == 330.0
    assert usage._SOURCE_STORAGE_WINDOW_CACHE.ttl_seconds == 330.0
    assert usage._ARCHIVE_STORAGE_SUMMARY_CACHE.ttl_seconds == 330.0
    assert usage._PG_BILLING_SUMMARY_CACHE.ttl_seconds == 330.0

    invalidate_service_cache("svc-multi")
    usage._STORAGE_INSPECTION_CACHE.clear()
    calls = {"source": 0, "archive": 0, "billing_single": 0, "billing_multi": 0}
    seen_windows: list[tuple[datetime, datetime]] = []

    class _FakePGMulti:
        def source_storage_window(self, sid, start, end):
            calls["source"] += 1
            return {"files": 10, "bytes": 5000, "rum_bytes": 500}

        def archive_storage_summary(self, sid):
            calls["archive"] += 1
            return {"live_bytes": 2000, "live_objects": 6, "expired_30d_bytes": 100, "live_rum_bytes": 200}

        def storage_billing_summary(self, sid, start, end, *, minimum_days=30):
            calls["billing_single"] += 1
            raise AssertionError(
                "single-window billing should not be called when storage_billing_summaries_multi exists"
            )

        def storage_billing_summaries_multi(self, sid, windows, *, minimum_days=30):
            calls["billing_multi"] += 1
            seen_windows.extend(windows)
            return {
                (w_s, w_e): (
                    float(round((w_e - w_s).total_seconds() / 3600.0)),
                    0.0,
                    0.0,
                    True,
                    ["high-scale:archive_manifests", "high-scale:source_objects"],
                )
                for w_s, w_e in windows
            }

    src = {"name": "svc-multi", "service_id": "svc-multi", "bucket": "b", "prefix": ""}
    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_reg({"svc-multi"}))
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakePGMulti)
    monkeypatch.setattr(svcconfig, "load_config", lambda _n: {})
    monkeypatch.setattr(svcconfig, "get_status", lambda _n: {"storage_bytes": 100, "storage_files": 1})
    monkeypatch.setattr("backend.core.metadata.ingest_log.get_quarantine_storage_total", lambda _n: 0)
    monkeypatch.setattr("backend.core.fos_client.get_source_for_service", lambda _sid: src)

    usage.prewarm_usage_storage("svc-multi")
    assert calls == {"source": 1, "archive": 1, "billing_single": 0, "billing_multi": 1}
    assert len(seen_windows) == 5
    assert len(usage._PG_BILLING_SUMMARY_CACHE) == 5

    invalidate_service_cache("svc-multi", scope="ingest")
    now = datetime.now(UTC)
    for hours in (24, 6, 1, 168, 720):
        s = (now - timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:00Z")
        e = now.strftime("%Y-%m-%dT%H:%M:00Z")
        resp = usage.usage_current_storage(start=s, end=e, source=src)
        assert resp.is_cached is True
        assert resp.live_billed_gb_hours == float(hours)
    assert calls == {"source": 1, "archive": 1, "billing_single": 0, "billing_multi": 1}
    invalidate_service_cache("svc-multi")


def test_storage_billing_summaries_multi_batches_source_and_archive_queries():
    from backend.high_scale.postgres_control import PostgresControlPlane

    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    windows = [
        (now - timedelta(hours=1), now),
        (now - timedelta(hours=24), now),
        (now - timedelta(hours=720), now),
    ]
    executed_sql: list[str] = []

    class _MultiConn:
        @contextmanager
        def transaction(self):
            yield self

        def execute(self, sql: str, params=None):
            executed_sql.append(sql)
            res = MagicMock()
            if "high_scale_source_objects" in sql:
                res.fetchall.return_value = [
                    (0, 10.0, 1.0, 2.0, 0, None),
                    (1, 20.0, 2.0, 3.0, 1, None),
                    (2, 30.0, 3.0, 4.0, 0, None),
                ]
            else:
                res.fetchall.return_value = [
                    (0, 1.5, 0.5, 0.25, 0),
                    (1, 2.5, 0.5, 0.25, 0),
                    (2, 3.5, 0.5, 0.25, 0),
                ]
            return res

    class _Pool:
        @contextmanager
        def connection(self, timeout=None):
            yield _MultiConn()

    cp = PostgresControlPlane(pool=_Pool())
    out = cp.storage_billing_summaries_multi("svc-pg", windows, minimum_days=30)
    data_sql = [s for s in executed_sql if not s.startswith("SET ")]
    assert len(data_sql) == 2
    assert any("high_scale_source_objects" in s and "UNNEST" in s for s in data_sql)
    assert any("high_scale_archive_manifests" in s and "UNNEST" in s for s in data_sql)
    assert out[windows[0]] == (11.5, 1.5, 2.25, True, ["high-scale:archive_manifests", "high-scale:source_objects"])
    assert out[windows[1]][3] is False
    assert out[windows[2]] == (33.5, 3.5, 4.25, True, ["high-scale:archive_manifests", "high-scale:source_objects"])


@pytest.mark.no_postgres
def test_storage_billing_summary_and_current_storage_expose_incomplete_rows_and_bytes(monkeypatch):
    from backend.high_scale.postgres_control import PostgresControlPlane

    now = datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC)
    start = now - timedelta(hours=24)
    executed_sql: list[tuple[str, tuple]] = []

    class _Conn:
        @contextmanager
        def transaction(self):
            yield self

        def execute(self, sql: str, params=None):
            executed_sql.append((sql, tuple(params or ())))
            res = MagicMock()
            if "high_scale_source_objects" in sql:
                res.fetchone.return_value = (1.0, 2.0, 3.0, 138, None, 71373)
                res.fetchall.return_value = [(0, 1.0, 2.0, 3.0, 138, None, 71373)]
            else:
                res.fetchone.return_value = (0.5, 0.25, 0.1, 2, 1024)
                res.fetchall.return_value = [(0, 0.5, 0.25, 0.1, 2, 1024)]
            return res

    class _Pool:
        @contextmanager
        def connection(self, timeout=None):
            yield _Conn()

    cp = PostgresControlPlane(pool=_Pool())
    summary = cp.storage_billing_summary("svc-inc", start, now)
    assert summary == (1.5, 2.25, 3.1, False, ["high-scale:archive_manifests", "high-scale:source_objects"])
    assert summary.incomplete_rows == 140
    assert summary.incomplete_bytes == 72397

    multi = cp.storage_billing_summaries_multi("svc-inc", [(start, now)])
    assert multi[(start, now)][3] is False
    assert multi[(start, now)].incomplete_rows == 140
    assert multi[(start, now)].incomplete_bytes == 72397

    select_queries = [(s, p) for s, p in executed_sql if "SELECT " in s]
    assert len(select_queries) == 4
    for sql, params in select_queries:
        assert sql.count("%s") == len(params)
    assert any("incomplete_bytes" in s and "source_missing" in s for s, _ in select_queries)
    assert any("unknown_bytes" in s and "source_missing" in s for s, _ in select_queries)

    invalidate_service_cache("svc-inc")
    usage._STORAGE_INSPECTION_CACHE.clear()

    class _FakePG:
        def source_storage_window(self, sid, s, e):
            return {"files": 1, "bytes": 100, "rum_bytes": 0}

        def archive_storage_summary(self, sid):
            return {"live_bytes": 0, "live_objects": 0, "expired_30d_bytes": 0, "live_rum_bytes": 0}

        def storage_billing_summary(self, sid, s, e, *, minimum_days=30):
            return summary

    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _hs_reg({"svc-inc"}))
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakePG)
    monkeypatch.setattr(svcconfig, "load_config", lambda _n: {})
    monkeypatch.setattr(svcconfig, "get_status", lambda _n: {"storage_bytes": 0, "storage_files": 0})
    monkeypatch.setattr("backend.core.metadata.ingest_log.get_quarantine_storage_total", lambda _n: 0)

    resp = usage.usage_current_storage(
        start=start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        end=now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        source={"name": "svc-inc", "service_id": "svc-inc", "bucket": "b", "prefix": ""},
    )
    assert resp.storage_billing_complete is False
    assert resp.incomplete_rows == 140
    assert resp.incomplete_bytes == 72397
    invalidate_service_cache("svc-inc")
