from __future__ import annotations

import json
import threading
import time
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest


@pytest.mark.no_postgres
@pytest.mark.parametrize("by, terraform", [("hour", False), ("day", False), ("hour", True)])
def test_log_accounting_compares_only_whole_buckets_under_current_policy(monkeypatch, by, terraform):
    from backend import config
    from backend.core import metadata
    from backend.services import log_accounting as accounting

    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    if by == "day":
        now = now.replace(hour=0)
    step = timedelta(hours=1 if by == "hour" else 24)
    change = now - 2 * step + timedelta(minutes=5)
    labels = [(now - i * step).strftime("%Y-%m-%dT%H" if by == "hour" else "%Y-%m-%d") for i in (3, 2, 1)]
    cfg = {"provisioning": {"sample_rate": 50}}
    details = {"sample_rate": {"from": 10, "to": 50}}
    if terraform:
        cfg["storage_mode"] = "terraform"
        details = {"sample_rate": 50, "edge_only": False, "terraform_managed": True}
    monkeypatch.setattr(config, "load_config", lambda _: cfg)
    monkeypatch.setattr(config, "get_fastly_api_key", lambda _: "test")
    monkeypatch.setattr(
        metadata,
        "list_audit",
        lambda *args, **kwargs: [
            {
                "event_type": "logging_settings_update",
                "timestamp": str(now),
                "details": '{"period":{"from":60,"to":120}}',
            },
            {
                "event_type": "logging_settings_update",
                "timestamp": str(change),
                "details": json.dumps(details),
            },
        ],
    )
    monkeypatch.setattr(accounting, "_fetch_fastly_request_counts", lambda *a, **kw: dict.fromkeys(labels, 1000))
    monkeypatch.setattr(accounting, "_clickhouse_row_counts_per_bucket", lambda *a: dict(zip(labels, [100, 250, 500])))
    monkeypatch.setattr(accounting, "get_high_scale_service_registry", lambda: SimpleNamespace(resolve=lambda _: None))
    monkeypatch.setattr(metadata, "get_log_accounting_counts", lambda *a: {})
    monkeypatch.setattr(metadata, "get_latest_ingest_ts", lambda *a: None)
    result = accounting.compute_log_accounting(
        {"name": f"history-{by}-{terraform}", "logging_service_id": "svc"}, hours=96, by=by
    )
    assert result["sustained_loss"] is None
    if terraform:
        assert result["buckets"] == []
    else:
        assert result["from_ts"] == (now - step).strftime("%Y-%m-%dT%H:%M:%SZ")
        assert result["totals"].fastly_requests == result["totals"].our_rows == 500


def test_log_accounting_caches_are_swr_and_registered():
    from backend.services import log_accounting as _la
    from backend.utils.bounded_cache import CacheRegistry, SWRTTLCache

    for cache_name in (
        "_FASTLY_COUNTS_CACHE",
        "_CLICKHOUSE_COUNTS_CACHE",
        "_LOCAL_COUNTS_CACHE",
        "_LATEST_INGEST_CACHE",
    ):
        cache = getattr(_la, cache_name)
        assert isinstance(cache, SWRTTLCache), f"{cache_name} must be an SWRTTLCache"
        assert f"services.log_accounting.{cache_name}" in CacheRegistry.names()


def test_log_accounting_runs_latest_ingest_concurrently_with_counts(monkeypatch):
    from backend import config as svcconfig
    from backend.high_scale import postgres_control
    from backend.services import log_accounting as _la

    for c in (
        _la._FASTLY_COUNTS_CACHE,
        _la._CLICKHOUSE_COUNTS_CACHE,
        _la._LOCAL_COUNTS_CACHE,
        _la._LATEST_INGEST_CACHE,
    ):
        c.clear()

    barrier = threading.Barrier(4, timeout=2.0)
    now_hr = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    lbl = (now_hr - timedelta(hours=1)).strftime("%Y-%m-%dT%H")

    class _FakePG:
        def request_flush_accounting(self, sid, start, end, width):
            barrier.wait()
            return {lbl: (100, 2)}

        def latest_request_ingest(self, sid):
            barrier.wait()
            return datetime.now(UTC) - timedelta(seconds=30)

    def _fake_fastly(*_a, **_kw):
        barrier.wait()
        return {lbl: 100}

    def _fake_ch(*_a, **_kw):
        barrier.wait()
        return {lbl: 100}

    class _FakeReg:
        def resolve(self, _sid):
            return object()

    monkeypatch.setattr(_la, "get_high_scale_service_registry", lambda: _FakeReg())
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakePG)
    monkeypatch.setattr(_la, "_fetch_fastly_request_counts", _fake_fastly)
    monkeypatch.setattr(_la, "_clickhouse_row_counts_per_bucket", _fake_ch)
    monkeypatch.setattr(svcconfig, "get_fastly_api_key", lambda _sid: "tok")
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {})

    src = {"name": "svc-la-par", "service_id": "svc-la-par", "logging_service_id": "log-la-par"}
    result = _la.compute_log_accounting(src, hours=24, by="hour")
    assert result["totals"].fastly_requests == 100
    assert result["catchup"]["status"] == "caught_up"


def test_log_accounting_coalesces_cold_misses_and_serves_stale_while_revalidating(monkeypatch):
    from backend.routers.admin import log_accounting as _la
    from backend.utils.bounded_cache import SWRTTLCache

    short_cache = SWRTTLCache(maxsize=16, ttl_seconds=0.05, stale_ttl_seconds=60.0)
    calls = 0
    started = threading.Event()
    release = threading.Event()
    refresh_done = threading.Event()

    def _fetch():
        nonlocal calls
        calls += 1
        if calls == 1:
            started.set()
            release.wait(timeout=2.0)
            return {"2026-11-25T00": 100}
        time.sleep(0.05)
        refresh_done.set()
        return {"2026-11-25T00": 250}

    results: list[dict[str, int]] = []

    def _worker():
        results.append(_la._swr_fetch(short_cache, ("k",), _fetch, label="test"))

    t1 = threading.Thread(target=_worker)
    t2 = threading.Thread(target=_worker)
    t1.start()
    assert started.wait(timeout=2.0)
    t2.start()
    time.sleep(0.03)
    release.set()
    t1.join(timeout=2.0)
    t2.join(timeout=2.0)

    assert calls == 1
    assert results == [{"2026-11-25T00": 100}, {"2026-11-25T00": 100}]

    time.sleep(0.08)
    t0 = time.monotonic()
    stale = _la._swr_fetch(short_cache, ("k",), _fetch, label="test")
    assert stale == {"2026-11-25T00": 100}
    assert time.monotonic() - t0 < 0.04
    assert refresh_done.wait(timeout=2.0)

    deadline = time.monotonic() + 1.0
    while short_cache.get(("k",)) != {"2026-11-25T00": 250} and time.monotonic() < deadline:
        time.sleep(0.01)
    assert _la._swr_fetch(short_cache, ("k",), _fetch, label="test") == {"2026-11-25T00": 250}


def test_prewarm_log_accounting_warms_and_swallows_errors():
    from backend.services import log_accounting as _la

    with (
        patch("backend.core.fos_client.get_source_for_service", return_value={"name": "svc-1", "service_id": "svc-1"}),
        patch.object(_la, "compute_log_accounting", side_effect=RuntimeError("fastly down")) as mock_compute,
    ):
        _la.prewarm_log_accounting("svc-1")
    mock_compute.assert_called_once_with({"name": "svc-1", "service_id": "svc-1"}, hours=24, by="hour")


def test_log_accounting_degrades_on_fastly_401_and_raises_502_on_other_errors(monkeypatch):
    import pytest
    from fastapi import HTTPException

    from backend import config as svcconfig
    from backend.high_scale import postgres_control
    from backend.services import log_accounting as _la

    for c in (
        _la._FASTLY_COUNTS_CACHE,
        _la._CLICKHOUSE_COUNTS_CACHE,
        _la._LOCAL_COUNTS_CACHE,
        _la._LATEST_INGEST_CACHE,
    ):
        c.clear()

    now_hr = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    lbl = (now_hr - timedelta(hours=1)).strftime("%Y-%m-%dT%H")

    class _FakePG:
        def request_flush_accounting(self, sid, start, end, width):
            return {lbl: (42, 1)}

        def latest_request_ingest(self, sid):
            return datetime.now(UTC) - timedelta(seconds=30)

    class _FakeReg:
        def resolve(self, _sid):
            return object()

    monkeypatch.setattr(_la, "get_high_scale_service_registry", lambda: _FakeReg())
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakePG)
    monkeypatch.setattr(_la, "_clickhouse_row_counts_per_bucket", lambda *_a, **_kw: {lbl: 42})
    monkeypatch.setattr(svcconfig, "get_fastly_api_key", lambda _sid: "tok-expired")
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {})
    monkeypatch.setattr(
        _la,
        "_fetch_fastly_request_counts",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("HTTP 401 GET /service/log-auth/ts\n    Unauthorized")),
    )

    src = {"name": "svc-la-auth", "service_id": "svc-la-auth", "logging_service_id": "log-auth"}
    res = _la.compute_log_accounting(src, hours=24, by="hour")
    assert res["totals"].fastly_requests == 0
    assert res["totals"].our_rows == 42
    assert len(res["buckets"]) == 1

    monkeypatch.setattr(
        _la,
        "_fetch_fastly_request_counts",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("HTTP 500 upstream down")),
    )
    with pytest.raises(HTTPException) as exc_info:
        _la.compute_log_accounting(src, hours=24, by="hour")
    assert exc_info.value.status_code == 502


@pytest.mark.no_postgres
def test_rollup_accepts_serialized_utc_bounds_without_scanning_facts(monkeypatch):
    from backend.core.clickhouse.params import _date_value
    from backend.services import log_accounting as accounting
    from tests.high_scale.conftest import clickhouse_single_node_ddl

    chdb = pytest.importorskip("chdb")
    session = chdb.session.Session()
    db_name = "fla_acct_bounds"
    session.query(f"DROP DATABASE IF EXISTS {db_name}")
    session.query(f"CREATE DATABASE {db_name}")
    session.query(f"USE {db_name}")
    for stmt in clickhouse_single_node_ddl():
        session.query(stmt)
    end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    start = end - timedelta(hours=1)
    start_s = start.strftime("%Y-%m-%d %H:%M:%S")
    batch_id = "00000000-0000-0000-0000-000000000001"
    seal_batch_id = "00000000-0000-0000-0000-0000000000fe"
    session.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
        f"VALUES ('{batch_id}', 'bounds', 'request', 1, 'd', 7, 7, 1, 'visible', 1)"
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, request_count, row_count) VALUES "
        f"('bounds', toDateTime('{start_s}', 'UTC'), 'misc', '{batch_id}', 'visible', 7.0, 7), "
        f"('bounds', toDateTime('{end:%Y-%m-%d %H:%M:%S}', 'UTC'), 'misc', '{batch_id}', 'visible', 9.0, 9)"
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair_marker "
        "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
        f"('bounds', toDateTime('{start_s}', 'UTC'), '{seal_batch_id}', 0, 'cs0', 1000)"
    )
    session.query(
        "INSERT INTO request_aggregates_1h_v2_dirty (service_id, bucket_start, dirty_at) VALUES "
        f"('bounds', toDateTime('{start_s}', 'UTC'), 0)"
    )
    queries = []

    class RollupClient:
        def execute(self, sql, params):
            queries.append(sql)
            bound = {k: _date_value(v) if isinstance(v, datetime) else v for k, v in params.items()}
            return json.loads(str(session.query(sql, "JSON", params=bound)))["data"]

    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", RollupClient)
    accounting._CLICKHOUSE_COUNTS_CACHE.clear()
    counts = accounting._clickhouse_row_counts_per_bucket({"name": "bounds"}, start, end, "hour")
    assert counts == {start.strftime("%Y-%m-%dT%H"): 7}
    assert len(queries) == 3
    assert "request_insight_hourly_v2_repair_marker" in queries[0] or "settled_hours" in queries[0]
    assert "request_insight_hourly_v2_repair_marker" in queries[1]
    assert "request_insight_hourly_v2_repair FINAL" in queries[2]
    assert "request_insight_hourly_v2_effective" not in queries[2]
    assert "DateTime64(6, 'UTC')" in queries[2]


@pytest.mark.no_postgres
def test_log_accounting_prefers_hourly_rollup_and_caches_logging_policy(monkeypatch):
    from backend import config as svcconfig
    from backend.core import metadata
    from backend.repositories import value as value_repo
    from backend.services import log_accounting as _la

    _la._CLICKHOUSE_COUNTS_CACHE.clear()
    value_repo._LOGGING_POLICY_CACHE.clear()

    now_hr = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    start = now_hr - timedelta(hours=24)
    bucket_lbl = (now_hr - timedelta(hours=1)).strftime("%Y-%m-%dT%H")
    seen_sql: list[str] = []

    class _FakeCH:
        def execute(self, sql, params=None):
            seen_sql.append(sql)
            if "insight:settled_hours" in sql:
                return []
            if "request_insight_hourly_v2_repair FINAL" in sql:
                return [{"bucket": bucket_lbl, "n": 321}]
            if "request_insight_hourly_v2_repair_marker" in sql:
                return [{"hour": int((start + timedelta(hours=i)).timestamp())} for i in range(24)]
            raise AssertionError(f"unexpected fallback query: {sql}")

    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: _FakeCH())
    counts = _la._clickhouse_row_counts_per_bucket({"name": "svc-rollup"}, start, now_hr, "hour")
    assert counts == {bucket_lbl: 321}
    assert len(seen_sql) == 3
    assert "insight:settled_hours" in seen_sql[0]
    assert "request_insight_hourly_v2_repair_marker" in seen_sql[1]
    assert "request_insight_hourly_v2_repair FINAL" in seen_sql[2]
    assert "request_insight_hourly_v2_effective" not in seen_sql[2]
    assert "PREWHERE service_id={service_id:String} AND shape = 'misc'" in seen_sql[2]

    assert _la._FASTLY_COUNTS_TTL == 300.0
    assert _la._CLICKHOUSE_COUNTS_TTL == 300.0

    audit_calls = 0

    def _real_style_audit(*_args, **_kwargs):
        nonlocal audit_calls
        audit_calls += 1
        return []

    _real_style_audit.__module__ = "backend.core.metadata.admin_state"
    monkeypatch.setattr(metadata, "list_audit", _real_style_audit)
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {})

    first = value_repo.logging_policy_start("svc-pol", {}, start, now_hr, "hour")
    second = value_repo.logging_policy_start("svc-pol", {}, start, now_hr, "hour")
    assert first == second == start
    assert audit_calls == 1
    value_repo._invalidate_logging_policy_cache("svc-pol")
    value_repo.logging_policy_start("svc-pol", {}, start, now_hr, "hour")
    assert audit_calls == 2


def test_storage_billing_summary_splits_updated_branch_to_bound_to_start_utc():
    from backend.high_scale.postgres_control.control_plane import (
        _CONCURRENT_BILLING_INDEXES,
        ARCHIVE_MANIFESTS_EXPIRED_BILLING_INDEX,
        SOURCE_OBJECTS_UPDATED_BILLING_INDEX,
        PostgresControlPlane,
    )

    idx_map = dict(_CONCURRENT_BILLING_INDEXES)
    assert SOURCE_OBJECTS_UPDATED_BILLING_INDEX in idx_map
    assert "INCLUDE" in idx_map[SOURCE_OBJECTS_UPDATED_BILLING_INDEX]
    assert "WHERE status IN ('source_deleted', 'source_missing')" in idx_map[SOURCE_OBJECTS_UPDATED_BILLING_INDEX]
    assert ARCHIVE_MANIFESTS_EXPIRED_BILLING_INDEX in idx_map
    assert "INCLUDE" in idx_map[ARCHIVE_MANIFESTS_EXPIRED_BILLING_INDEX]
    assert "WHERE state <> 'artifact_uploading'" in idx_map[ARCHIVE_MANIFESTS_EXPIRED_BILLING_INDEX]

    executed: list[tuple[str, tuple]] = []

    class FakeConn:
        @contextmanager
        def transaction(self):
            yield

        def execute(self, sql, params=None):
            executed.append((sql, tuple(params or ())))
            res = MagicMock()
            res.fetchone.return_value = (1.5, 0.5, 0.25, 0)
            if "high_scale_source_objects" in sql:
                res.fetchone.return_value += (None,)
            return res

    class FakePool:
        @contextmanager
        def connection(self, timeout=None):
            yield FakeConn()

    cp = PostgresControlPlane(pool=FakePool())
    now = datetime(2026, 11, 25, 8, 0, 0, tzinfo=UTC)
    start = now - timedelta(hours=24)
    min_cutoff = start - timedelta(days=30)

    live, deleted, minimum, complete, sources = cp.storage_billing_summary("svc-1", start, now)
    assert (live, deleted, minimum, complete) == (3.0, 1.0, 0.5, True)
    assert sources == ["high-scale:archive_manifests", "high-scale:source_objects"]

    src_sql, src_params = next((s, p) for s, p in executed if "FROM high_scale_source_objects" in s)
    arc_sql, arc_params = next((s, p) for s, p in executed if "FROM high_scale_archive_manifests" in s)

    assert src_sql.count("UNION ALL") == 5
    assert "AND updated_at > %s AND discovered_at <= %s" in src_sql
    assert "AND discovered_at IS NULL AND updated_at > %s" in src_sql
    assert src_sql.count("FROM high_scale_source_deleted_rollups") == 2
    assert "AND discovered_minute > %s AND discovered_minute < %s" in src_sql
    assert "AND deleted_minute > %s AND discovered_minute <= %s" in src_sql
    assert src_sql.count("%s") == len(src_params)
    assert arc_sql.count("UNION ALL") == 3
    assert "AND archive_expired_at > %s AND created_at <= %s" in arc_sql
    assert "AND created_at IS NULL AND archive_expired_at > %s" in arc_sql

    assert start in src_params
    assert min_cutoff in src_params
    assert start in arc_params
    assert min_cutoff in arc_params


def test_usage_current_storage_rolling_swr_cache_and_invalidation(monkeypatch):
    from backend import config as svcconfig
    from backend.high_scale import postgres_control
    from backend.repositories.utils.response_cache import invalidate_service_cache
    from backend.routers import usage
    from backend.utils.bounded_cache import CacheRegistry, SWRTTLCache

    assert isinstance(usage._USAGE_ROLLING_STORAGE_CACHE, SWRTTLCache)
    assert "routers.usage._USAGE_ROLLING_STORAGE_CACHE" in CacheRegistry.names()

    short_swr = SWRTTLCache(maxsize=16, ttl_seconds=0.05, stale_ttl_seconds=60.0)
    monkeypatch.setattr(usage, "_USAGE_ROLLING_STORAGE_CACHE", short_swr)
    usage._USAGE_RESPONSE_MEMO.cache.clear()
    usage._STORAGE_INSPECTION_CACHE.clear()

    billing_calls = 0
    refresh_done = threading.Event()

    class _FakePG:
        def source_storage_window(self, sid, start, end):
            return {"files": 5, "bytes": 2000, "rum_bytes": 100}

        def archive_storage_summary(self, sid):
            return {"live_bytes": 500, "live_objects": 3, "expired_30d_bytes": 0, "live_rum_bytes": 0}

        def storage_billing_summary(self, sid, start, end, *, minimum_days=30):
            nonlocal billing_calls
            billing_calls += 1
            if billing_calls == 2:
                time.sleep(0.05)
                refresh_done.set()
            return (float(billing_calls), 0.0, 0.0, True, ["high-scale:archive_manifests", "high-scale:source_objects"])

    class _FakeReg:
        def resolve(self, _sid):
            return SimpleNamespace(service_id=_sid)

    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: _FakeReg())
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakePG)
    monkeypatch.setattr(svcconfig, "load_config", lambda _n: {})
    monkeypatch.setattr(svcconfig, "get_status", lambda _n: {"storage_bytes": 100, "storage_files": 1})
    monkeypatch.setattr("backend.core.metadata.ingest_log.get_quarantine_storage_total", lambda _n: 0)

    src = {"name": "svc-roll", "service_id": "svc-roll", "bucket": "b", "prefix": ""}
    now = datetime.now(UTC)
    s1 = (now - timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:00Z")
    e1 = now.strftime("%Y-%m-%dT%H:%M:00Z")

    r1 = usage.usage_current_storage(start=s1, end=e1, source=src)
    assert r1.live_billed_gb_hours == 1.0
    assert billing_calls == 1

    s2 = (now - timedelta(hours=24) + timedelta(seconds=65)).strftime("%Y-%m-%dT%H:%M:00Z")
    e2 = (now + timedelta(seconds=65)).strftime("%Y-%m-%dT%H:%M:00Z")
    r2 = usage.usage_current_storage(start=s2, end=e2, source=src)
    assert r2.live_billed_gb_hours == 1.0
    assert r2.is_cached is True
    assert billing_calls == 1

    time.sleep(0.08)
    t0 = time.monotonic()
    r3 = usage.usage_current_storage(start=s2, end=e2, source=src)
    assert r3.live_billed_gb_hours == 1.0
    assert r3.is_cached is True
    assert time.monotonic() - t0 < 0.04
    assert refresh_done.wait(timeout=2.0)

    deadline = time.monotonic() + 1.0
    while True:
        usage._USAGE_RESPONSE_MEMO.cache.clear()
        r4 = usage.usage_current_storage(start=s2, end=e2, source=src)
        if r4.live_billed_gb_hours == 2.0 or time.monotonic() >= deadline:
            break
        time.sleep(0.01)
    assert r4.live_billed_gb_hours == 2.0

    invalidate_service_cache("svc-roll")
    assert len(short_swr) == 0


def test_prewarm_usage_storage_warms_and_swallows_errors():
    from backend.routers import usage

    with (
        patch(
            "backend.core.fos_client.get_source_for_service",
            return_value={"name": "svc-u1", "service_id": "svc-u1", "bucket": "b"},
        ),
        patch.object(usage, "usage_current_storage", side_effect=RuntimeError("pg down")) as mock_storage,
    ):
        usage.prewarm_usage_storage("svc-u1")
    mock_storage.assert_called_once()
    call_kw = mock_storage.call_args.kwargs
    assert call_kw["source"] == {"name": "svc-u1", "service_id": "svc-u1", "bucket": "b"}
    assert call_kw["start"] and call_kw["end"]


def test_initialize_service_runs_all_four_prewarms_concurrently():
    from backend.core import lifespan

    barrier = threading.Barrier(4, timeout=2.0)
    passed: list[str] = []

    def fake_sync(_sid: str):
        barrier.wait()
        passed.append("sync")

    def fake_scoring(_sid: str):
        barrier.wait()
        passed.append("scoring")

    def fake_accounting(_sid: str):
        barrier.wait()
        passed.append("log_accounting")

    def fake_usage(_sid: str):
        barrier.wait()
        passed.append("usage_storage")

    modules = {
        "backend.routers.admin": MagicMock(compute_sync_status_cached=fake_sync),
        "backend.routers.session_scoring.scoring_vcl": MagicMock(prewarm_scoring_status=fake_scoring),
        "backend.services.log_accounting": MagicMock(prewarm_log_accounting=fake_accounting),
        "backend.routers.usage": MagicMock(prewarm_usage_storage=fake_usage),
    }

    with (
        patch("backend.core.metadata.reap_running_cron_runs", return_value=0),
        patch.object(lifespan._fos, "get_source_for_service", return_value={"name": "svc-par"}),
        patch.object(lifespan.importlib, "import_module", side_effect=lambda name: modules[name]),
    ):
        lifespan._initialize_service({"service_id": "svc-par"})

    assert sorted(passed) == ["log_accounting", "scoring", "sync", "usage_storage"]


def _discovery_owner():
    from backend.high_scale.postgres_control import PostgresControlPlane

    control = PostgresControlPlane()
    control.create_schema()
    service_id = f"svc-puts-{uuid4().hex}"
    epoch = control.initialize_owner(service_id, owner="high_scale", source_cursor="initial").owner_epoch
    return control, service_id, {"expected_owner": "high_scale", "expected_owner_epoch": epoch}


def _log_object(domain_path: str, stamp: str):
    day, hour = stamp[:10], stamp[11:13]
    year, month, dom = day.split("-")
    key = f"{domain_path}/year={year}/month={month}/day={dom}/hour={hour}/minute=00/{stamp}-a1.log.gz"
    return SimpleNamespace(object_key=key, checksum="etag", size_bytes=100, version=None)


def test_discovery_records_one_class_a_put_per_new_log_object():
    from backend.core.metadata import fos_usage

    control, sid, fence = _discovery_owner()
    first = _log_object("raw/request", "2026-03-10T05:00:00.000")
    second = _log_object("raw/request", "2026-03-10T05:30:00.000")
    third = _log_object("raw/request", "2026-03-10T06:00:00.000")
    rum = _log_object("raw/rum", "2026-03-10T05:00:00.000")

    control.discover_sources_batch(sid, "request", [first, second], **fence)
    control.discover_sources_batch(sid, "request", [first, second, third], **fence)
    for domain in ("rum_vitals", "rum_errors"):
        control.discover_source(sid, domain, rum.object_key, rum.checksum, size_bytes=rum.size_bytes, **fence)

    points = fos_usage.get_usage_operation_buckets(sid, "2026-03-10T00:00:00Z", "2026-03-10T23:00:00Z", by="hour")
    assert {p["date"]: p["class_a"] for p in points["data"] if p["class_a"]} == {
        "2026-03-10T05:00": 3,
        "2026-03-10T06:00": 1,
    }


def test_discovery_survives_a_failed_usage_write(monkeypatch):
    from backend.high_scale.postgres_control import control_plane

    control, sid, fence = _discovery_owner()
    monkeypatch.setattr(
        control_plane,
        "record_log_delivery_puts",
        lambda connection, *_: connection.execute("SELECT * FROM no_such_usage_table"),
    )
    source = _log_object("raw/request", "2026-03-10T05:00:00.000")

    control.discover_sources_batch(sid, "request", [source], **fence)

    with control.transaction(read_only=True) as connection:
        stored = connection.execute(
            "SELECT count(*) FROM high_scale_source_objects WHERE service_id=%s", (sid,)
        ).fetchone()
    assert stored[0] == 1


def test_log_activity_counts_raw_log_lines_not_expanded_rows():
    control, sid, fence = _discovery_owner()
    beacon = _log_object("raw/rum", "2026-03-10T05:00:00.000")
    request = _log_object("raw/request", "2026-03-10T05:00:00.000")
    control.discover_sources_batch(sid, "rum_vitals", [beacon], **fence)
    control.discover_sources_batch(sid, "request", [request], **fence)
    keys = [beacon.object_key, request.object_key]
    control.claim_sources_batch(sid, keys, "w1", lease_seconds=60, **fence)
    control.record_source_counts_batch(
        sid,
        [(beacon.object_key, 25, 0, 500, 1), (request.object_key, 9, 1, 900)],
        expected_owner_epoch=fence["expected_owner_epoch"],
    )
    with control.transaction() as connection:
        connection.execute("UPDATE high_scale_source_objects SET status='appended' WHERE service_id=%s", (sid,))

    now = datetime.now(UTC)
    activity = control.source_activity(sid, now - timedelta(hours=1), now + timedelta(hours=1), "day")

    # One beacon line, plus ten request lines from a row recorded before line counts existed.
    assert sum(rows for _, rows, _ in activity) == 11


@pytest.mark.parametrize("delete_after", [True, False], ids=["delete_after", "keep_raw"])
def test_storage_breakdown_splits_raw_files_by_whether_they_are_still_stored(monkeypatch, delete_after):
    from backend import config as svcconfig
    from backend.routers import usage

    control, sid, _fence = _discovery_owner()
    now = datetime.now(UTC)
    objects = [
        ("kept-old", "request", "acknowledged", 1000, 45),
        ("pending", "rum_vitals", "discovered", 200, 0),
        ("deleted", "request", "source_deleted", 30, 1),
        ("deleted-rum", "rum_errors", "source_deleted", 4, 1),
        ("deleted-past-minimum", "request", "source_deleted", 9999, 45),
    ]
    with control.transaction() as connection:
        for key, domain, status, size, age_days in objects:
            connection.execute(
                "INSERT INTO high_scale_source_objects (object_id, service_id, domain, object_key, checksum, "
                "size_bytes, status, discovered_at) VALUES (%s, %s, %s, %s, 'c', %s, %s, %s)",
                (f"{sid}:{key}", sid, domain, key, size, status, now - timedelta(days=age_days, minutes=1)),
            )
    cfg = {"provisioning": {"cron_sync": {"delete_after": delete_after}}}
    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: SimpleNamespace(resolve=lambda _: sid))
    monkeypatch.setattr(svcconfig, "load_config", lambda _: cfg)
    monkeypatch.setattr(svcconfig, "get_status", lambda _: {})

    response = usage.usage_current_storage(
        start=(now - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:00Z"),
        end=now.strftime("%Y-%m-%dT%H:%M:00Z"),
        source={"name": sid, "service_id": sid, "bucket": "b", "prefix": ""},
    )

    assert (response.raw_stored_request_bytes, response.raw_stored_rum_bytes) == (1000, 200)
    assert (response.regular_log_bytes, response.rum_bytes) == (30, 4)
    assert (response.live_bytes, response.live_files, response.deleted_bytes) == (1200, 2, 34)


@pytest.mark.parametrize("fails", [False, True], ids=["ok", "clickhouse_error"])
def test_archive_query_records_clickhouse_object_storage_requests(monkeypatch, fails):
    from backend.config import ClickHouseConfig
    from backend.core import fos_client
    from backend.core.clickhouse import ClickHouseClient
    from backend.core.metadata import fos_usage
    from backend.high_scale import query as hs_query
    from backend.models.analytics import QueryRequest

    # Usage logging is off (always, under pytest): S3 requests are metered either way.
    monkeypatch.setattr(
        fos_client,
        "get_source_for_service",
        lambda _: {"endpoint": "fos.example", "bucket": "b", "access_key_id": "AK", "secret_access_key": "SK"},
    )
    monkeypatch.setattr(hs_query, "_resolve_archive_manifest_ids", lambda *_: ("aaaa1111", "bbbb2222"))
    client = ClickHouseClient(
        ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password="")
    )
    tags: list[str] = []
    lookups: list[str] = []

    def _fake_request(_operation, *, data=None, settings=None, content=None):
        sql = data["query"]
        if sql == "SYSTEM FLUSH LOGS query_log":
            return []
        if "system.query_log" in sql:
            lookups.append(data["param_log_comment"])
            return [{"queries": 1, "head_objects": 2, "get_objects": 3, "list_objects": 1}]
        tags.append((settings or {}).get("log_comment", ""))
        if fails:
            raise RuntimeError("S3 access denied")
        return [{"url": "/a"}]

    monkeypatch.setattr(client, "_request", _fake_request)
    service = SimpleNamespace(service_id=f"svc{uuid4().hex[:19]}", client=client)
    request = QueryRequest(sql="SELECT url FROM archive_logs LIMIT 5")

    if fails:
        with pytest.raises(RuntimeError, match="access denied"):
            hs_query.query_endpoint(service, request, None, None, mask_ips=False)
    else:
        assert hs_query.query_endpoint(service, request, None, None, mask_ips=False)["row_count"] == 1

    assert len(tags) == 1 and tags[0]
    assert lookups == tags
    now = datetime.now(UTC)
    ledger = fos_usage.get_usage_operation_buckets(
        service.service_id,
        (now - timedelta(hours=1)).strftime("%Y-%m-%dT%H:00:00Z"),
        (now + timedelta(hours=1)).strftime("%Y-%m-%dT%H:00:00Z"),
        by="hour",
    )
    assert (ledger["total_class_b"], ledger["total_class_a"]) == (5, 1)


@pytest.mark.no_postgres
def test_clickhouse_row_counts_per_bucket_uses_prewhere(monkeypatch):
    from datetime import UTC, datetime, timedelta

    from backend.routers.admin import log_accounting as _la

    _la._CLICKHOUSE_COUNTS_CACHE.clear()
    captured: list[str] = []

    class _FakeCHClient:
        def execute(self, sql: str, _params: dict):
            captured.append(sql)
            if "request_insight_hourly_v2_repair_marker" in sql or "request_insight_hourly_v2_effective" in sql:
                return []
            return [{"bucket": "2026-12-11T10", "n": 42}]

    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: _FakeCHClient())
    end = datetime(2026, 12, 11, 11, 0, tzinfo=UTC)
    start = end - timedelta(hours=2)
    counts = _la._clickhouse_row_counts_per_bucket({"name": "svc-prewhere"}, start, end, "hour")
    assert counts == {"2026-12-11T10": 42}
    assert any("FROM request_facts PREWHERE " in sql for sql in captured)


@pytest.mark.no_postgres
def test_usage_operations_merges_scorer_kv_store_operations(monkeypatch):
    from backend.core.metadata import fos_usage
    from backend.routers import usage as usage_router

    monkeypatch.setattr(
        fos_usage,
        "get_usage_operation_buckets",
        lambda *_a, **_kw: {
            "data": [{"date": "2026-12-23T10:00", "class_a": 12, "class_b": 34}],
            "total_class_a": 12,
            "total_class_b": 34,
        },
    )
    monkeypatch.setattr(
        "backend.config.load_config",
        lambda _sid: {"scoring": {"scoring_service_id": "scorer-svc-1"}},
    )
    monkeypatch.setattr(usage_router, "get_fastly_api_key", lambda _sid: "tok-test")
    monkeypatch.setattr(usage_router, "api_key_or_mock", lambda t: t)
    monkeypatch.setattr(
        usage_router,
        "_fastly_api",
        lambda *_a, **_kw: {
            "data": [
                {
                    "start_time": 1_797_933_600,  # 2026-12-22T10:00:00Z
                    "kv_store_class_a_operations": 7,
                    "kv_store_class_b_operations": 900,
                },
                {
                    "start_time": 1_798_020_000,  # 2026-12-23T10:00:00Z
                    "kv_store_class_a_operations": 3,
                    "kv_store_class_b_operations": 120,
                },
            ]
        },
    )
    resp = usage_router.usage_operations(
        start="2026-12-22T09:00:00Z",
        end="2026-12-23T11:00:00Z",
        by="hour",
        source={"name": "svc-kv-ops", "service_id": "svc-kv-ops"},
    )
    by_date = {p.date: p for p in resp.data}
    assert by_date["2026-12-23T10:00:00Z"].class_a == 12
    assert by_date["2026-12-23T10:00:00Z"].kv_class_a == 3
    assert by_date["2026-12-23T10:00:00Z"].kv_class_b == 120
    assert by_date["2026-12-22T10:00:00Z"].class_a == 0
    assert by_date["2026-12-22T10:00:00Z"].kv_class_b == 900
    assert "fastly:platform-metrics" in resp.provenance
    assert "kv_store_class_b_operations" in resp.fos_fields_found
    assert resp.availability is not None
    assert resp.availability.status == "ok"
    assert resp.availability.complete is True
    assert resp.availability.reason is None


def test_usage_bandwidth_ignores_cdn_service_matching_logged_service(monkeypatch):
    from backend.routers import usage as usage_router

    called = False

    def _fail_fastly(*_args, **_kwargs):
        nonlocal called
        called = True
        raise AssertionError("usage_bandwidth must not query the logged source service as a CDN proxy")

    monkeypatch.setattr(usage_router, "get_fastly_api_key", lambda _sid: "tok-test")
    monkeypatch.setattr(usage_router, "api_key_or_mock", lambda tok: tok)
    monkeypatch.setattr(usage_router, "_fastly_api", _fail_fastly)

    resp = usage_router.usage_bandwidth(
        start="2026-12-22T09:00:00Z",
        end="2026-12-23T09:00:00Z",
        by="hour",
        source={
            "name": "svc-same",
            "service_id": "svc-same",
            "logging_service_id": "svc-same",
            "cdn_service_id": "svc-same",
        },
    )
    assert called is False
    assert resp.complete is False
    assert resp.reason == "cdn_service_id_matches_logged_service"
    assert resp.data == []
    assert resp.availability is not None
    assert resp.availability.status == "unavailable"
    assert resp.availability.complete is False
    assert resp.availability.reason == "cdn_service_id_matches_logged_service"


def _frozen_datetime(fixed_now: datetime):
    class _FrozenDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed_now.astimezone(tz) if tz is not None else fixed_now.replace(tzinfo=None)

    return _FrozenDatetime


@pytest.mark.no_postgres
def test_usage_bandwidth_day_stitches_incomplete_utc_tail_without_double_counting(monkeypatch):
    from backend.routers import usage as usage_router

    usage_router._USAGE_RESPONSE_MEMO.cache.clear()
    fixed_now = datetime(2026, 12, 25, 15, 23, 30, tzinfo=UTC)
    monkeypatch.setattr(usage_router, "datetime", _frozen_datetime(fixed_now))
    monkeypatch.setattr(usage_router, "get_fastly_api_key", lambda _sid: "tok-test")
    monkeypatch.setattr(usage_router, "api_key_or_mock", lambda tok: tok)

    dec24 = int(datetime(2026, 12, 24, 0, 0, tzinfo=UTC).timestamp())
    dec25_00 = int(datetime(2026, 12, 25, 0, 0, tzinfo=UTC).timestamp())
    dec25_14 = int(datetime(2026, 12, 25, 14, 0, tzinfo=UTC).timestamp())
    dec25_15 = int(datetime(2026, 12, 25, 15, 0, tzinfo=UTC).timestamp())
    dec25_15_05 = int(datetime(2026, 12, 25, 15, 5, tzinfo=UTC).timestamp())
    calls: list[tuple[str, int, int]] = []

    def _fake_api(_svc, granularity, from_ts, to_ts, _metrics, _key):
        calls.append((granularity, from_ts, to_ts))
        if granularity == "day":
            return {"data": [{"start_time": dec24, "bandwidth": 1000, "requests": 10}]}
        if granularity == "hour":
            return {
                "data": [
                    {"start_time": dec24 + 3600, "bandwidth": 99999, "requests": 999},
                    {"start_time": dec25_00, "bandwidth": 200, "requests": 2},
                    {"start_time": dec25_14, "bandwidth": 300, "requests": 3},
                ]
            }
        if granularity == "minute":
            return {
                "data": [
                    {"start_time": dec25_14 + 60, "bandwidth": 88888, "requests": 888},
                    {"start_time": dec25_15, "bandwidth": 40, "requests": 4},
                    {"start_time": dec25_15_05, "bandwidth": 50, "requests": 5},
                ]
            }
        raise AssertionError(f"unexpected granularity: {granularity}")

    monkeypatch.setattr(usage_router, "_fastly_api", _fake_api)
    src = {
        "name": "svc-tail-day",
        "service_id": "svc-tail-day",
        "logging_service_id": "log-tail-day",
        "cdn_service_id": "cdn-tail-day",
    }
    resp = usage_router.usage_bandwidth(
        start="2026-12-20T00:00:00Z",
        end="2026-12-25T15:23:30Z",
        by="day",
        source=src,
    )
    assert [c[0] for c in calls] == ["day", "hour", "minute"]
    assert resp.complete is True
    assert resp.reason is None
    by_day = {p.time: (p.bandwidth_bytes, p.requests) for p in resp.data}
    assert by_day == {
        "2026-12-24": (1000, 10),
        "2026-12-25": (590, 14),
    }
    assert resp.total_bytes == 1590
    assert resp.total_requests == 24

    usage_router._USAGE_RESPONSE_MEMO.cache.clear()
    calls.clear()

    def _fake_api_with_day_overlap(_svc, granularity, from_ts, to_ts, _metrics, _key):
        calls.append((granularity, from_ts, to_ts))
        if granularity == "day":
            return {
                "data": [
                    {"start_time": dec24, "bandwidth": 1000, "requests": 10},
                    {"start_time": dec25_00, "bandwidth": 500, "requests": 5},
                ]
            }
        raise AssertionError(f"must not fetch {granularity} when current day already returned")

    monkeypatch.setattr(usage_router, "_fastly_api", _fake_api_with_day_overlap)
    resp_overlap = usage_router.usage_bandwidth(
        start="2026-12-20T00:00:00Z",
        end="2026-12-25T15:23:30Z",
        by="day",
        source=src,
    )
    assert [c[0] for c in calls] == ["day"]
    assert resp_overlap.total_bytes == 1500
    assert resp_overlap.total_requests == 15


@pytest.mark.no_postgres
def test_usage_bandwidth_day_stitches_missing_yesterday_right_after_midnight(monkeypatch):
    from backend.routers import usage as usage_router

    usage_router._USAGE_RESPONSE_MEMO.cache.clear()
    fixed_now = datetime(2026, 12, 26, 0, 52, 0, tzinfo=UTC)
    monkeypatch.setattr(usage_router, "datetime", _frozen_datetime(fixed_now))
    monkeypatch.setattr(usage_router, "get_fastly_api_key", lambda _sid: "tok-test")
    monkeypatch.setattr(usage_router, "api_key_or_mock", lambda tok: tok)

    dec24 = int(datetime(2026, 12, 24, 0, 0, tzinfo=UTC).timestamp())
    dec25_00 = int(datetime(2026, 12, 25, 0, 0, tzinfo=UTC).timestamp())
    dec26_00_05 = int(datetime(2026, 12, 26, 0, 5, tzinfo=UTC).timestamp())
    calls: list[tuple[str, int, int]] = []

    def _fake_api(_svc, granularity, from_ts, to_ts, _metrics, _key):
        calls.append((granularity, from_ts, to_ts))
        if granularity == "day":
            return {"data": [{"start_time": dec24, "bandwidth": 1000, "requests": 10}]}
        if granularity == "hour":
            assert from_ts == dec25_00
            return {"data": [{"start_time": dec25_00, "bandwidth": 400, "requests": 4}]}
        if granularity == "minute":
            return {"data": [{"start_time": dec26_00_05, "bandwidth": 75, "requests": 3}]}
        raise AssertionError(f"unexpected granularity: {granularity}")

    monkeypatch.setattr(usage_router, "_fastly_api", _fake_api)
    resp = usage_router.usage_bandwidth(
        start="2026-12-20T00:00:00Z",
        end="2026-12-26T00:52:00Z",
        by="day",
        source={
            "name": "svc-midnight",
            "service_id": "svc-midnight",
            "logging_service_id": "log-midnight",
            "cdn_service_id": "cdn-midnight",
        },
    )
    assert [c[0] for c in calls] == ["day", "hour", "minute"]
    assert {p.time: (p.bandwidth_bytes, p.requests) for p in resp.data} == {
        "2026-12-24": (1000, 10),
        "2026-12-25": (400, 4),
        "2026-12-26": (75, 3),
    }


@pytest.mark.no_postgres
def test_usage_bandwidth_hour_stitches_current_utc_hour_minutes_without_double_counting(monkeypatch):
    from backend.routers import usage as usage_router

    usage_router._USAGE_RESPONSE_MEMO.cache.clear()
    fixed_now = datetime(2026, 12, 25, 15, 23, 0, tzinfo=UTC)
    monkeypatch.setattr(usage_router, "datetime", _frozen_datetime(fixed_now))
    monkeypatch.setattr(usage_router, "get_fastly_api_key", lambda _sid: "tok-test")
    monkeypatch.setattr(usage_router, "api_key_or_mock", lambda tok: tok)

    h14 = int(datetime(2026, 12, 25, 14, 0, tzinfo=UTC).timestamp())
    h15 = int(datetime(2026, 12, 25, 15, 0, tzinfo=UTC).timestamp())
    calls: list[str] = []

    def _fake_api(_svc, granularity, _from_ts, _to_ts, _metrics, _key):
        calls.append(granularity)
        if granularity == "hour":
            return {"data": [{"start_time": h14, "bandwidth": 500, "requests": 5}]}
        if granularity == "minute":
            return {
                "data": [
                    {"start_time": h14 + 3540, "bandwidth": 9999, "requests": 99},
                    {"start_time": h15, "bandwidth": 120, "requests": 1},
                    {"start_time": h15 + 600, "bandwidth": 80, "requests": 2},
                ]
            }
        raise AssertionError(f"unexpected granularity: {granularity}")

    monkeypatch.setattr(usage_router, "_fastly_api", _fake_api)
    resp = usage_router.usage_bandwidth(
        start="2026-12-24T15:23:00Z",
        end="2026-12-25T15:23:00Z",
        by="hour",
        source={
            "name": "svc-tail-hour",
            "service_id": "svc-tail-hour",
            "logging_service_id": "log-tail-hour",
            "cdn_service_id": "cdn-tail-hour",
        },
    )
    assert calls == ["hour", "minute"]
    assert resp.complete is True
    assert resp.reason is None
    assert {p.time: (p.bandwidth_bytes, p.requests) for p in resp.data} == {
        "2026-12-25T14:00:00Z": (500, 5),
        "2026-12-25T15:00:00Z": (200, 3),
    }
    assert resp.availability is not None
    assert resp.availability.status == "ok"
    assert resp.availability.complete is True
    assert resp.availability.reason is None
    assert resp.total_bytes == 700
    assert resp.total_requests == 8


@pytest.mark.no_postgres
def test_usage_bandwidth_sets_reason_and_logs_warning_on_missing_cdn_and_tail_errors(monkeypatch, caplog):
    import logging

    from backend.routers import usage as usage_router

    usage_router._USAGE_RESPONSE_MEMO.cache.clear()
    fixed_now = datetime(2026, 12, 25, 15, 23, 0, tzinfo=UTC)
    monkeypatch.setattr(usage_router, "datetime", _frozen_datetime(fixed_now))
    monkeypatch.setattr(usage_router, "get_fastly_api_key", lambda _sid: "tok-test")
    monkeypatch.setattr(usage_router, "api_key_or_mock", lambda tok: tok)

    with caplog.at_level(logging.WARNING, logger=usage_router.logger.name):
        missing = usage_router.usage_bandwidth(
            start="2026-12-24T00:00:00Z",
            end="2026-12-25T15:23:00Z",
            by="hour",
            source={"name": "svc-no-cdn", "service_id": "svc-no-cdn", "logging_service_id": "log-no-cdn"},
        )
    assert missing.complete is False
    assert missing.reason == "cdn_service_id_missing"
    assert any(r.levelno == logging.WARNING and "cdn_service_id" in r.getMessage() for r in caplog.records)

    caplog.clear()
    usage_router._USAGE_RESPONSE_MEMO.cache.clear()
    h14 = int(datetime(2026, 12, 25, 14, 0, tzinfo=UTC).timestamp())

    def _tail_boom(_svc, granularity, _from_ts, _to_ts, _metrics, _key):
        if granularity == "hour":
            return {"data": [{"start_time": h14, "bandwidth": 500, "requests": 5}]}
        raise RuntimeError("HTTP 500 minute boom")

    monkeypatch.setattr(usage_router, "_fastly_api", _tail_boom)
    with caplog.at_level(logging.WARNING, logger=usage_router.logger.name):
        partial = usage_router.usage_bandwidth(
            start="2026-12-24T15:23:00Z",
            end="2026-12-25T15:23:00Z",
            by="hour",
            source={
                "name": "svc-tail-err",
                "service_id": "svc-tail-err",
                "logging_service_id": "log-tail-err",
                "cdn_service_id": "cdn-tail-err",
            },
        )
    assert partial.complete is False
    assert partial.reason == "tail_minute_failed"
    assert partial.total_bytes == 500
    assert any(r.levelno == logging.WARNING and "minute" in r.getMessage() for r in caplog.records)


@pytest.mark.no_postgres
def test_usage_log_activity_warns_and_returns_reason_on_platform_metrics_failure(monkeypatch, caplog):
    import logging

    from backend.routers import usage as usage_router

    usage_router._USAGE_RESPONSE_MEMO.cache.clear()
    usage_router._USAGE_LOG_ACTIVITY_CACHE.clear()
    usage_router._USAGE_ROLLING_LOG_ACTIVITY_CACHE.clear()
    monkeypatch.setattr(usage_router, "get_fastly_api_key", lambda _sid: "tok-test")
    monkeypatch.setattr(usage_router, "api_key_or_mock", lambda tok: tok)
    monkeypatch.setattr(
        usage_router,
        "_get_log_activity",
        lambda *_args: {
            "data": [{"time": "2026-12-20T10:00", "row_count": 12, "bytes": 340}],
            "total_rows": 12,
            "total_bytes": 340,
            "granularity": "hour",
        },
    )

    def _bad_metric(*_args, **_kwargs):
        raise RuntimeError("HTTP 400 invalid metric")

    monkeypatch.setattr(usage_router, "_fastly_api", _bad_metric)
    with caplog.at_level(logging.WARNING, logger=usage_router.logger.name):
        resp = usage_router.usage_log_activity(
            source={"name": "svc-act-err", "service_id": "svc-act-err", "logging_service_id": "log-act-err"},
            start="2026-12-20T10:00:00Z",
            end="2026-12-20T11:00:00Z",
            by="hour",
        )
    assert resp.total_rows == 12
    assert resp.reason == "platform_metrics_failed"
    assert [p.time for p in resp.data] == ["2026-12-20T10:00:00Z"]
    assert resp.availability is not None
    assert resp.availability.status == "partial"
    assert resp.availability.complete is False
    assert resp.availability.reason == "platform_metrics_failed"
    assert any(r.levelno == logging.WARNING and "log_activity" in r.getMessage() for r in caplog.records)


@pytest.mark.no_postgres
def test_log_accounting_mixed_sealed_and_unsealed_hours_match_request_facts(monkeypatch):
    from uuid import UUID

    from backend.core.clickhouse.params import _date_value
    from backend.services import log_accounting as accounting
    from tests.high_scale.conftest import clickhouse_single_node_ddl

    chdb = pytest.importorskip("chdb")
    session = chdb.session.Session()
    db_name = "fla_acct_mixed"
    session.query(f"DROP DATABASE IF EXISTS {db_name}")
    session.query(f"CREATE DATABASE {db_name}")
    session.query(f"USE {db_name}")
    for stmt in clickhouse_single_node_ddl():
        session.query(stmt)
    base = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)
    h0, h1, h2, h3 = (base + timedelta(hours=i) for i in range(4))
    end = base + timedelta(hours=4)
    b0 = "00000000-0000-0000-0000-000000000010"
    b0_rep = "00000000-0000-0000-0000-000000000014"
    b0_tomb = "00000000-0000-0000-0000-000000000015"
    b1 = "00000000-0000-0000-0000-000000000011"
    b2 = "00000000-0000-0000-0000-000000000012"
    b3 = "00000000-0000-0000-0000-000000000013"
    b_seal = "00000000-0000-0000-0000-0000000000fe"
    b_pending = "00000000-0000-0000-0000-000000000099"

    def _ts(dt: datetime) -> str:
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

    for i, bid in enumerate((b0, b0_rep, b0_tomb, b1, b2, b3), 1):
        session.query(
            "INSERT INTO high_scale_batch_publications "
            "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
            f"VALUES ('{bid}', 'svc-gap', 'request', 1, 'd', 1, 1, 1, 'visible', {i})"
        )
    session.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
        f"VALUES ('{b_pending}', 'svc-gap', 'request', 1, 'd', 1, 1, 1, 'pending', 1)"
    )

    # h0 (sealed): 11 clean (b0) + 4 repaired (b0_rep gen2 deduped) + 0 tombstoned (b0_tomb) = 15 visible (+ 2 pending excluded).
    # h1 (unsealed, stale rollup row present): 5 visible rows (includes exact hour-start and hour-end-1ms).
    # h2 (sealed, non-contiguous): 7 visible rows.
    # h3 (unsealed, absent from rollup): 13 visible rows.
    fact_values = (
        [(h0 + timedelta(minutes=i), b0, "visible") for i in range(11)]
        + [(h0 + timedelta(minutes=i), b0_rep, "visible") for i in range(4)]
        + [(h0 + timedelta(minutes=1), b_pending, "pending") for _ in range(2)]
        + [
            (h1, b1, "visible"),
            (h1 + timedelta(minutes=15), b1, "visible"),
            (h1 + timedelta(minutes=30), b1, "visible"),
            (h1 + timedelta(minutes=45), b1, "visible"),
            (h2 - timedelta(milliseconds=1), b1, "visible"),
        ]
        + [(h2 + timedelta(minutes=i), b2, "visible") for i in range(7)]
        + [(h3 + timedelta(minutes=i), b3, "visible") for i in range(13)]
    )
    session.query(
        "INSERT INTO request_facts "
        "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url) VALUES "
        + ", ".join(
            f"('svc-gap', generateUUIDv4(), toDateTime64('{_ts(ts)}', 3, 'UTC'), toDateTime64('{_ts(ts)}', 3, 'UTC'), 'k', 'v1', {idx}, '1', '{bid}', '{state}', 'US', '1.2.3.4', '/u')"
            for idx, (ts, bid, state) in enumerate(fact_values)
        )
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, request_count, row_count) VALUES "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), 'misc', '{b0}', 'visible', 11.0, 11), "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), 'url_status', '{b0}', 'visible', 11.0, 11), "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), 'misc', '{b0_rep}', 'visible', 2.0, 2), "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), 'misc', '{b0_tomb}', 'visible', 9.0, 9), "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), 'misc', '{b_pending}', 'pending', 2.0, 2), "
        f"('svc-gap', toDateTime('{_ts(h1)[:-4]}', 'UTC'), 'misc', '{b1}', 'visible', 1.0, 1), "
        f"('svc-gap', toDateTime('{_ts(h2)[:-4]}', 'UTC'), 'misc', '{b2}', 'visible', 7.0, 7)"
    )
    # Repair gen2 (inserted twice) supersedes gen1 and base for b0_rep; b0_tomb is tombstoned at gen2.
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair "
        "(service_id, bucket_start, shape, batch_id, publication_state, request_count, row_count, repair_generation, source_checksum) VALUES "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), 'misc', '{b0_rep}', 'visible', 3.0, 3, 1, 'cs1'), "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), 'misc', '{b0_rep}', 'visible', 4.0, 4, 2, 'cs2'), "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), 'misc', '{b0_rep}', 'visible', 4.0, 4, 2, 'cs2'), "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), 'misc', '{b0_tomb}', 'visible', 99.0, 99, 1, 'cs1')"
    )
    # Only h0 and h2 carry fresh repair markers with built_at > dirty_at; h1 and h3 are unsealed.
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair_marker "
        "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), '{b_seal}', 1, 'ok', 0), "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), '{b_seal}', 2, 'ok', 2000), "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), '{b0_rep}', 1, 'cs1', 1000), "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), '{b0_rep}', 2, 'cs2', 2000), "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), '{b0_tomb}', 1, 'cs1', 1000), "
        f"('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), '{b0_tomb}', 2, 'absent', 2000), "
        f"('svc-gap', toDateTime('{_ts(h2)[:-4]}', 'UTC'), '{b_seal}', 1, 'ok', 2000)"
    )
    session.query(
        f"INSERT INTO request_aggregates_1h_v2_dirty VALUES ('svc-gap', toDateTime('{_ts(h0)[:-4]}', 'UTC'), 1500)"
    )

    executed: list[tuple[str, dict[str, object]]] = []

    class _GapClient:
        def execute(self, sql: str, params=None):
            bound = {
                k: (_date_value(v) if isinstance(v, datetime) else str(v) if isinstance(v, UUID) else v)
                for k, v in (params or {}).items()
            }
            executed.append((sql, bound))
            return json.loads(str(session.query(sql, "JSON", params=bound)))["data"]

    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", _GapClient)
    monkeypatch.setattr(
        "backend.high_scale._common.visible_publication_fence_sql",
        lambda *a, **kw: "publication_state = 'visible'",
    )

    expected_hourly = {
        h0.strftime("%Y-%m-%dT%H"): 15,
        h1.strftime("%Y-%m-%dT%H"): 5,
        h2.strftime("%Y-%m-%dT%H"): 7,
        h3.strftime("%Y-%m-%dT%H"): 13,
    }
    for analyzer in (0, 1):
        for nulls in (0, 1):
            session.query(f"SET enable_analyzer = {analyzer}")
            session.query(f"SET join_use_nulls = {nulls}")
            executed.clear()
            accounting._CLICKHOUSE_COUNTS_CACHE.clear()
            hourly = accounting._clickhouse_row_counts_per_bucket({"name": "svc-gap"}, base, end, "hour")
            assert hourly == expected_hourly, (analyzer, nulls, hourly)
    marker_q = [q for q, _ in executed if "request_aggregates_1h_v2_dirty" in q]
    rollup_q = [(q, p) for q, p in executed if "request_insight_hourly_v2_repair FINAL" in q]
    facts_q = [q for q, _ in executed if "FROM request_facts" in q]
    assert len(marker_q) == 1 and "FINAL" not in marker_q[0]
    assert len(rollup_q) == 1 and "OR" in rollup_q[0][0]
    assert "request_insight_hourly_v2_effective" not in rollup_q[0][0]
    assert len(facts_q) == 1 and "OR" in facts_q[0]

    # Exact parity against the effective view for h0 (clean + repaired + tombstoned).
    session.query("SET enable_analyzer = 1")
    session.query("SET join_use_nulls = 0")
    eff_rows = json.loads(
        str(
            session.query(
                "SELECT toUInt64(sum(row_count)) AS n FROM request_insight_hourly_v2_effective "
                f"WHERE service_id = 'svc-gap' AND shape = 'misc' AND publication_state = 'visible' "
                f"AND bucket_start = toDateTime('{_ts(h0)[:-4]}', 'UTC')",
                "JSON",
            )
        )
    )["data"]
    assert int(eff_rows[0]["n"]) == 15

    # Verify PREWHERE pushdown on base, repair FINAL, and repair_marker.
    plan = session.query("EXPLAIN actions=1 " + rollup_q[0][0], "TSV", params=rollup_q[0][1]).bytes().decode()
    assert "request_insight_hourly_v2_repair)" in plan and "FINAL: 1" in plan, plan
    assert "Prewhere filter" in plan, plan
    assert plan.count("service_id = \\'svc-gap\\'") >= 3 or plan.count("service_id = 'svc-gap'") >= 3, plan
    assert plan.count("shape = \\'misc\\'") >= 2 or plan.count("shape = 'misc'") >= 2, plan
    assert "bucket_start >=" in plan and "bucket_start <" in plan, plan

    # by="day" must sum sealed + unsealed hours in the same day with zero double-counting.
    executed.clear()
    accounting._CLICKHOUSE_COUNTS_CACHE.clear()
    daily = accounting._clickhouse_row_counts_per_bucket({"name": "svc-gap"}, base, end, "day")
    assert daily == {base.strftime("%Y-%m-%d"): 40}


@pytest.mark.no_postgres
@pytest.mark.parametrize("mode", ["no_markers", "marker_error", "rollup_error", "gap_facts_error"])
def test_log_accounting_rollup_fallbacks_never_return_partial_counts(monkeypatch, mode):
    from backend.services import log_accounting as accounting

    end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    start = end - timedelta(hours=3)
    h0, h1, h2 = (start + timedelta(hours=i) for i in range(3))
    queries: list[str] = []

    class _FallbackClient:
        def execute(self, sql: str, params=None):
            queries.append(sql)
            if "request_insight_hourly_v2_repair FINAL" in sql:
                if mode == "rollup_error":
                    raise RuntimeError("rollup unavailable")
                return [{"bucket": h0.strftime("%Y-%m-%dT%H"), "n": 11}]
            if "request_insight_hourly_v2_repair_marker" in sql:
                if mode == "marker_error":
                    raise RuntimeError("marker unavailable")
                if mode == "no_markers":
                    return []
                return [{"hour": int(h0.timestamp())}]
            if "FROM request_facts" in sql:
                if mode == "gap_facts_error":
                    raise RuntimeError("facts unavailable")
                return [
                    {"bucket": h0.strftime("%Y-%m-%dT%H"), "n": 11},
                    {"bucket": h1.strftime("%Y-%m-%dT%H"), "n": 5},
                    {"bucket": h2.strftime("%Y-%m-%dT%H"), "n": 7},
                ]
            raise AssertionError(f"unexpected SQL: {sql}")

    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", _FallbackClient)
    monkeypatch.setattr("backend.high_scale._common.visible_publication_fence_sql", lambda *a, **kw: "1")
    accounting._CLICKHOUSE_COUNTS_CACHE.clear()
    counts = accounting._clickhouse_row_counts_per_bucket({"name": f"svc-{mode}"}, start, end, "hour")

    if mode == "gap_facts_error":
        assert counts == {}
    else:
        assert counts == {
            h0.strftime("%Y-%m-%dT%H"): 11,
            h1.strftime("%Y-%m-%dT%H"): 5,
            h2.strftime("%Y-%m-%dT%H"): 7,
        }
    if mode == "no_markers":
        assert not any("request_insight_hourly_v2_repair FINAL" in q for q in queries)
    if mode in ("no_markers", "marker_error", "rollup_error"):
        facts_q = next(q for q in queries if "FROM request_facts" in q)
        assert " OR " not in facts_q


@pytest.mark.no_postgres
def test_log_accounting_query_fn_merges_sealed_and_unsealed_hours(monkeypatch):
    from backend.services import log_accounting as accounting

    end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    start = end - timedelta(hours=2)
    h0, h1 = start, start + timedelta(hours=1)
    seen: list[str] = []

    class _QueryClient:
        def query(self, sql: str, parameters=None):
            seen.append(sql)
            if "request_insight_hourly_v2_repair FINAL" in sql:
                return SimpleNamespace(result_rows=[(h0.strftime("%Y-%m-%dT%H"), 10)])
            if "request_insight_hourly_v2_repair_marker" in sql:
                return SimpleNamespace(result_rows=[(int(h0.timestamp()),)])
            if "FROM request_facts" in sql:
                assert "req_start_time" in sql and "event_timestamp" not in sql
                return SimpleNamespace(result_rows=[(h1.strftime("%Y-%m-%dT%H"), 4)])
            raise AssertionError(f"unexpected SQL: {sql}")

    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", _QueryClient)
    monkeypatch.setattr("backend.high_scale._common.visible_publication_fence_sql", lambda *a, **kw: "1")
    accounting._CLICKHOUSE_COUNTS_CACHE.clear()
    counts = accounting._clickhouse_row_counts_per_bucket({"name": "svc-query-fn"}, start, end, "hour")
    assert counts == {h0.strftime("%Y-%m-%dT%H"): 10, h1.strftime("%Y-%m-%dT%H"): 4}
    assert len(seen) == 3


@pytest.mark.no_postgres
@pytest.mark.parametrize("scenario", ["late_dirty_batch", "legacy_built_at_zero", "missing_built_at_column"])
def test_log_accounting_unseals_dirty_legacy_or_unmigrated_hours(monkeypatch, scenario):
    from uuid import UUID

    from backend.core.clickhouse.params import _date_value
    from backend.services import log_accounting as accounting

    chdb = pytest.importorskip("chdb")
    session = chdb.session.Session()
    db_name = f"fla_acct_{scenario}"
    session.query(f"DROP DATABASE IF EXISTS {db_name}")
    session.query(f"CREATE DATABASE {db_name}")
    session.query(f"USE {db_name}")
    base = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)
    h0 = base
    end = base + timedelta(hours=1)
    b0 = "00000000-0000-0000-0000-000000000020"
    b_late = "00000000-0000-0000-0000-000000000021"

    session.query(
        """
        CREATE TABLE request_facts (
            service_id String,
            event_timestamp DateTime64(3, 'UTC'),
            batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2)
        ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)
        """
    )
    session.query(
        """
        CREATE TABLE request_insight_hourly_v2_effective (
            service_id String,
            bucket_start DateTime('UTC'),
            shape String,
            batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2),
            row_count UInt64
        ) ENGINE = MergeTree() ORDER BY (service_id, shape, bucket_start)
        """
    )
    if scenario == "missing_built_at_column":
        session.query(
            """
            CREATE TABLE request_insight_hourly_v2_repair_marker (
                service_id String,
                bucket_start DateTime('UTC'),
                batch_id UUID,
                repair_generation UInt64,
                source_checksum String
            ) ENGINE = ReplacingMergeTree(repair_generation) ORDER BY (service_id, bucket_start, batch_id)
            """
        )
    else:
        session.query(
            """
            CREATE TABLE request_insight_hourly_v2_repair_marker (
                service_id String,
                bucket_start DateTime('UTC'),
                batch_id UUID,
                repair_generation UInt64,
                source_checksum String,
                built_at UInt64 DEFAULT 0
            ) ENGINE = ReplacingMergeTree(repair_generation) ORDER BY (service_id, bucket_start, batch_id)
            """
        )
        session.query(
            """
            CREATE TABLE request_aggregates_1h_v2_dirty (
                service_id String,
                bucket_start DateTime('UTC'),
                dirty_at UInt64
            ) ENGINE = ReplacingMergeTree(dirty_at) ORDER BY (service_id, bucket_start)
            """
        )

    ts = h0.strftime("%Y-%m-%d %H:%M:%S")
    # Rollup only has the initial 10 rows from b0; a late batch b_late adds 6 more visible rows.
    fact_rows = [(h0 + timedelta(minutes=i), b0) for i in range(10)] + [
        (h0 + timedelta(minutes=20 + i), b_late) for i in range(6)
    ]
    session.query(
        "INSERT INTO request_facts VALUES "
        + ", ".join(
            f"('svc-late', toDateTime64('{dt.strftime('%Y-%m-%d %H:%M:%S')}.000', 3, 'UTC'), '{bid}', 'visible')"
            for dt, bid in fact_rows
        )
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2_effective VALUES "
        f"('svc-late', toDateTime('{ts}', 'UTC'), 'misc', '{b0}', 'visible', 10)"
    )
    if scenario == "late_dirty_batch":
        session.query(
            "INSERT INTO request_insight_hourly_v2_repair_marker VALUES "
            f"('svc-late', toDateTime('{ts}', 'UTC'), '{b0}', 1, 'v2:old', 2000)"
        )
        session.query(
            f"INSERT INTO request_aggregates_1h_v2_dirty VALUES ('svc-late', toDateTime('{ts}', 'UTC'), 3000)"
        )
    elif scenario == "legacy_built_at_zero":
        # Empty dirty table, legacy marker with built_at=0 -> must still fall back to request_facts.
        session.query(
            "INSERT INTO request_insight_hourly_v2_repair_marker VALUES "
            f"('svc-late', toDateTime('{ts}', 'UTC'), '{b0}', 1, 'old', 0)"
        )
    else:
        session.query(
            "INSERT INTO request_insight_hourly_v2_repair_marker VALUES "
            f"('svc-late', toDateTime('{ts}', 'UTC'), '{b0}', 1, 'old')"
        )

    executed: list[str] = []

    class _Client:
        def execute(self, sql: str, params=None):
            executed.append(sql)
            bound = {
                k: (_date_value(v) if isinstance(v, datetime) else str(v) if isinstance(v, UUID) else v)
                for k, v in (params or {}).items()
            }
            return json.loads(str(session.query(sql, "JSON", params=bound)))["data"]

    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", _Client)
    monkeypatch.setattr(
        "backend.high_scale._common.visible_publication_fence_sql",
        lambda *a, **kw: "publication_state = 'visible'",
    )
    accounting._CLICKHOUSE_COUNTS_CACHE.clear()
    counts = accounting._clickhouse_row_counts_per_bucket({"name": f"svc-late-{scenario}"}, h0, end, "hour")
    assert counts == {}
    accounting._CLICKHOUSE_COUNTS_CACHE.clear()
    counts = accounting._clickhouse_row_counts_per_bucket({"name": "svc-late"}, h0, end, "hour")
    assert counts == {h0.strftime("%Y-%m-%dT%H"): 16}
    assert any("FROM request_facts" in q for q in executed)
    assert not any("request_insight_hourly_v2_repair FINAL" in q for q in executed)


@pytest.mark.no_postgres
def test_usage_current_storage_warns_and_reports_availability_on_partial_failures(monkeypatch, caplog):
    import logging

    from backend import config as svcconfig
    from backend.high_scale import postgres_control
    from backend.repositories.utils.response_cache import invalidate_service_cache
    from backend.routers import usage as usage_router

    class _Reg:
        def resolve(self, sid: str):
            return SimpleNamespace(service_id=sid)

    class _BadPG:
        def source_storage_window(self, sid, start, end):
            return {"files": 1, "bytes": 100, "rum_bytes": 0}

        def archive_storage_summary(self, sid):
            raise RuntimeError("archive boom")

        def storage_billing_summary(self, sid, start, end, *, minimum_days=30):
            raise RuntimeError("pg boom")

    src = {"name": "svc-avail-err", "service_id": "svc-avail-err", "bucket": "b", "prefix": ""}
    invalidate_service_cache("svc-avail-err")
    usage_router._STORAGE_INSPECTION_CACHE.clear()
    monkeypatch.setattr(usage_router, "get_high_scale_service_registry", lambda: _Reg())
    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _BadPG)
    monkeypatch.setattr(svcconfig, "load_config", lambda _n: {})
    monkeypatch.setattr(svcconfig, "get_status", lambda _n: {"storage_bytes": 0, "storage_files": 0})
    monkeypatch.setattr(
        "backend.core.metadata.ingest_log.get_quarantine_storage_total",
        lambda _n: (_ for _ in ()).throw(RuntimeError("quarantine boom")),
    )

    with caplog.at_level(logging.WARNING, logger=usage_router.logger.name):
        resp = usage_router.usage_current_storage(
            start="2026-12-20T10:00:00Z",
            end="2026-12-20T11:00:00Z",
            source=src,
        )

    assert resp.availability is not None
    assert resp.availability.status == "unavailable"
    assert resp.availability.complete is False
    assert resp.availability.reason == "postgres_unavailable,archive_summary_unavailable,quarantine_unavailable"
    assert (src["name"], src["bucket"], src["prefix"]) not in usage_router._STORAGE_INSPECTION_CACHE
    messages = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any("archive summary failed" in m for m in messages)
    assert any("storage_billing_summary failed" in m for m in messages)
    assert any("get_quarantine_storage_total failed" in m for m in messages)
    invalidate_service_cache("svc-avail-err")


@pytest.mark.no_postgres
def test_usage_operations_warns_and_sets_reason_on_ledger_and_kv_failures(monkeypatch, caplog):
    import logging

    from backend.core.metadata import fos_usage
    from backend.repositories.utils.response_cache import invalidate_service_cache
    from backend.routers import usage as usage_router

    invalidate_service_cache("svc-ops-err")
    monkeypatch.setattr(
        fos_usage,
        "get_usage_operation_buckets",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("ledger down")),
    )
    with caplog.at_level(logging.WARNING, logger=usage_router.logger.name):
        down = usage_router.usage_operations(
            start="2026-12-20T10:00:00Z",
            end="2026-12-20T11:00:00Z",
            by="hour",
            source={"name": "svc-ops-err", "service_id": "svc-ops-err"},
        )
    assert down.complete is False
    assert down.reason == "usage_log_unavailable"
    assert down.availability is not None
    assert down.availability.status == "unavailable"
    assert down.availability.complete is False
    assert down.availability.reason == "usage_log_unavailable"
    assert any("local usage_log query failed" in r.getMessage() for r in caplog.records if r.levelno == logging.WARNING)

    caplog.clear()
    invalidate_service_cache("svc-ops-kv-err")
    monkeypatch.setattr(
        fos_usage,
        "get_usage_operation_buckets",
        lambda *_a, **_kw: {
            "data": [{"date": "2026-12-20T10:00", "class_a": 5, "class_b": 2}],
            "total_class_a": 5,
            "total_class_b": 2,
        },
    )
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {"scoring": {"scoring_service_id": "scorer-err"}})
    monkeypatch.setattr(usage_router, "get_fastly_api_key", lambda _sid: "tok-kv")
    monkeypatch.setattr(usage_router, "api_key_or_mock", lambda t: t)
    monkeypatch.setattr(
        usage_router,
        "_fastly_api",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("fastly kv boom")),
    )
    with caplog.at_level(logging.WARNING, logger=usage_router.logger.name):
        partial = usage_router.usage_operations(
            start="2026-12-20T10:00:00Z",
            end="2026-12-20T11:00:00Z",
            by="hour",
            source={"name": "svc-ops-kv-err", "service_id": "svc-ops-kv-err"},
        )
    assert partial.complete is False
    assert partial.reason == "scorer_kv_metrics_failed"
    assert [p.date for p in partial.data] == ["2026-12-20T10:00:00Z"]
    assert partial.availability is not None
    assert partial.availability.status == "partial"
    assert partial.availability.complete is False
    assert partial.availability.reason == "scorer_kv_metrics_failed"
    assert any(
        "scorer KV metrics request failed" in r.getMessage() for r in caplog.records if r.levelno == logging.WARNING
    )


@pytest.mark.no_postgres
def test_usage_rum_breakdown_and_prefill_warn_on_failures_and_normalize_buckets(monkeypatch, caplog):
    import asyncio
    import logging

    from backend import config as svcconfig
    from backend.core import metadata as metadata_db
    from backend.high_scale import rum as hs_rum
    from backend.repositories.utils.response_cache import invalidate_service_cache
    from backend.routers import usage as usage_router

    invalidate_service_cache("svc-rum-fail")
    usage_router._RUM_BREAKDOWN_CACHE.clear()
    monkeypatch.setattr(
        usage_router, "get_high_scale_service_registry", lambda: SimpleNamespace(resolve=lambda _s: None)
    )
    monkeypatch.setattr(svcconfig, "load_usage_logging_config", lambda: {"class_a_rate_per_1k": 0.01})
    monkeypatch.setattr(
        metadata_db,
        "get_rum_beacons_by_date",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("rum db down")),
    )
    with caplog.at_level(logging.WARNING, logger=usage_router.logger.name):
        rum_err = usage_router.usage_rum_breakdown(
            start="2026-12-20T00:00:00Z",
            end="2026-12-21T00:00:00Z",
            by="day",
            source={"name": "svc-rum-fail", "service_id": "svc-rum-fail"},
        )
    assert rum_err.availability is not None
    assert rum_err.availability.status == "unavailable"
    assert rum_err.availability.complete is False
    assert rum_err.availability.reason == "rum_metadata_unavailable"
    assert "unavailable" in rum_err.note
    assert any(
        "metadata RUM breakdown query failed" in r.getMessage() for r in caplog.records if r.levelno == logging.WARNING
    )

    invalidate_service_cache("svc-rum-trunc")
    monkeypatch.setattr(
        usage_router,
        "get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda sid: SimpleNamespace(service_id=sid)),
    )
    monkeypatch.setattr(hs_rum, "rum_beacons_by_date", lambda *_a, **_kw: {"2026-12-20": (10, 1)})
    rum_trunc = usage_router.usage_rum_breakdown(
        start="2025-01-01T00:00:00Z",
        end="2026-12-21T00:00:00Z",
        by="day",
        source={"name": "svc-rum-trunc", "service_id": "svc-rum-trunc"},
    )
    assert rum_trunc.availability is not None
    assert rum_trunc.availability.status == "partial"
    assert rum_trunc.availability.complete is False
    assert rum_trunc.availability.reason == "retention_window_truncated"

    caplog.clear()
    monkeypatch.setattr(
        usage_router,
        "_compute_prefill_rates",
        lambda *_a, **_kw: ({"rum_retention_days": 30}, {}),
    )
    monkeypatch.setattr(usage_router, "_compute_prefill_metadata_averages", lambda *_a, **_kw: (None, None))
    monkeypatch.setattr(usage_router, "get_fastly_api_key", lambda *_a: "tok-prefill")
    monkeypatch.setattr(usage_router, "api_key_or_mock", lambda k: k)
    monkeypatch.setattr(svcconfig, "get_status", lambda *_a: {})
    monkeypatch.setattr(
        usage_router,
        "_fastly_api",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("fastly stats boom")),
    )
    with caplog.at_level(logging.WARNING, logger=usage_router.logger.name):
        asyncio.run(usage_router.prefill({"name": "svc-prefill-warn", "service_id": "svc-prefill-warn"}))
    assert any("Fastly stats request failed" in r.getMessage() for r in caplog.records if r.levelno == logging.WARNING)

    assert usage_router._normalize_bucket_ts("2026-12-20T10", "hour") == "2026-12-20T10:00:00Z"
    assert usage_router._normalize_bucket_ts("2026-12-20T10:00", "hour") == "2026-12-20T10:00:00Z"
    assert usage_router._normalize_bucket_ts("2026-12-20T10:05", "minute") == "2026-12-20T10:05:00Z"
    assert usage_router._normalize_bucket_ts("2026-12-20T10:05:42", "second") == "2026-12-20T10:05:42Z"
    assert usage_router._normalize_bucket_ts("2026-12-20T10:05:42Z", "second") == "2026-12-20T10:05:42Z"
    assert usage_router._normalize_bucket_ts("2026-12-20", "day") == "2026-12-20"
