from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from backend.core import lifespan
from backend.high_scale.ingest_controller.coordinator import S3SourceObjectLister
from backend.high_scale.insights import sql_queries
from backend.high_scale.postgres_control import control_plane as cp_mod
from backend.routers import usage

pytestmark = pytest.mark.no_postgres


def test_concurrent_billing_indexes_include_all_five_partial_covering_indexes() -> None:
    idx_map = dict(cp_mod._CONCURRENT_BILLING_INDEXES)

    for existing in (
        cp_mod.SOURCE_OBJECTS_BILLING_INDEX,
        cp_mod.SOURCE_OBJECTS_UPDATED_BILLING_INDEX,
        cp_mod.ARCHIVE_MANIFESTS_BILLING_INDEX,
        cp_mod.ARCHIVE_MANIFESTS_EXPIRED_BILLING_INDEX,
        cp_mod.SOURCE_OBJECTS_ACTIVITY_INDEX,
        cp_mod.SOURCE_OBJECTS_REQUEST_FLUSH_INDEX,
    ):
        assert existing in idx_map

    expected = {
        cp_mod.SOURCE_OBJECTS_ACTIVE_BILLING_INDEX: (
            "high_scale_source_objects_active_billing_idx",
            "ON high_scale_source_objects (service_id, discovered_at) INCLUDE (size_bytes)",
            "WHERE status = ANY(ARRAY['discovered', 'claimed', 'appended', 'archived', 'acknowledged'])",
        ),
        cp_mod.SOURCE_OBJECTS_DELETED_BILLING_INDEX: (
            "high_scale_source_objects_deleted_billing_idx",
            "ON high_scale_source_objects (service_id, discovered_at) INCLUDE (size_bytes, status, updated_at)",
            "WHERE status IN ('source_deleted', 'source_missing')",
        ),
        cp_mod.ARCHIVE_MANIFESTS_LIVE_BILLING_INDEX: (
            "high_scale_archive_manifests_live_billing_idx",
            "ON high_scale_archive_manifests (service_id, created_at) INCLUDE (artifact_size)",
            "WHERE state <> 'artifact_uploading' AND archive_expired_at IS NULL",
        ),
        cp_mod.ARCHIVE_MANIFESTS_CREATED_EXPIRED_BILLING_INDEX: (
            "high_scale_archive_manifests_created_expired_billing_idx",
            "ON high_scale_archive_manifests (service_id, created_at) INCLUDE (artifact_size, archive_expired_at)",
            "WHERE state <> 'artifact_uploading' AND archive_expired_at IS NOT NULL",
        ),
    }
    for const_name, fragments in expected.items():
        assert const_name == fragments[0]
        assert const_name in idx_map
        ddl = idx_map[const_name]
        assert ddl.startswith("CREATE INDEX CONCURRENTLY IF NOT EXISTS ")
        for frag in fragments[1:]:
            assert frag in ddl


def test_concurrent_prune_indexes_registered_outside_schema_ddl() -> None:
    idx_map = dict(cp_mod._CONCURRENT_BILLING_INDEXES)
    expected = {
        cp_mod.DELETION_AUTHORIZATIONS_MANIFEST_INDEX: (
            "high_scale_deletion_authorizations_manifest_idx",
            "ON high_scale_deletion_authorizations (manifest_id, object_id)",
        ),
        cp_mod.PUBLICATION_MANIFESTS_PRUNE_V2_INDEX: (
            "high_scale_publication_manifests_prune_v2_idx",
            "ON high_scale_publication_manifests (service_id, domain, updated_at, batch_id)",
            "WHERE status IN ('visible', 'superseded', 'abandoned')",
        ),
    }
    for const_name, fragments in expected.items():
        assert const_name == fragments[0]
        assert const_name in idx_map
        ddl = idx_map[const_name]
        assert ddl.startswith("CREATE INDEX CONCURRENTLY IF NOT EXISTS ")
        for frag in fragments[1:]:
            assert frag in ddl
        assert fragments[0] not in cp_mod.SCHEMA_DDL


def test_concurrent_rollup_and_early_prune_indexes_registered_outside_schema_ddl() -> None:
    idx_map = dict(cp_mod._CONCURRENT_BILLING_INDEXES)
    expected = {
        cp_mod.DELETION_AUTHORIZATIONS_CONSUMED_INDEX: (
            "high_scale_deletion_authorizations_consumed_idx",
            "ON high_scale_deletion_authorizations (consumed_at, object_id, manifest_id)",
            "WHERE consumed_at IS NOT NULL",
        ),
        cp_mod.ARCHIVE_MANIFESTS_SOURCE_DELETED_INDEX: (
            "high_scale_archive_manifests_source_deleted_idx",
            "ON high_scale_archive_manifests (service_id, updated_at, manifest_id)",
            "WHERE state = 'source_deleted' AND sources_json IS NOT NULL",
        ),
        cp_mod.SOURCE_DELETED_ROLLUPS_DISCOVERED_INDEX: (
            "high_scale_source_deleted_rollups_discovered_idx",
            "ON high_scale_source_deleted_rollups (service_id, discovered_minute)",
        ),
        cp_mod.SOURCE_DELETED_ROLLUPS_DELETED_INDEX: (
            "high_scale_source_deleted_rollups_deleted_idx",
            "ON high_scale_source_deleted_rollups (service_id, deleted_minute)",
        ),
    }
    for const_name, fragments in expected.items():
        assert const_name == fragments[0]
        assert const_name in idx_map
        ddl = idx_map[const_name]
        assert ddl.startswith("CREATE INDEX CONCURRENTLY IF NOT EXISTS ")
        for frag in fragments[1:]:
            assert frag in ddl
        assert fragments[0] not in cp_mod.SCHEMA_DDL


def test_prune_expired_ledger_rows_sets_timeouts_and_uses_skip_locked() -> None:
    executed: list[str] = []

    class _FakeCur:
        rowcount = 0

        def fetchall(self) -> list[Any]:
            return []

        def fetchone(self) -> tuple[int]:
            return (0,)

    class _FakeConn:
        def execute(self, sql: str, params: Any = None) -> _FakeCur:
            executed.append(sql)
            return _FakeCur()

    class _FakeControl:
        def __init__(self) -> None:
            self._manifest_sources_pruned_before: dict[Any, Any] = {}

        @contextmanager
        def transaction(self):
            yield _FakeConn()

        prune_expired_ledger_rows = cp_mod.PostgresControlPlane.prune_expired_ledger_rows

    counts = _FakeControl().prune_expired_ledger_rows("svc-1", {"request": 10}, limit=50)
    assert set(counts) == {
        "archive_manifest_sources",
        "deletion_authorizations",
        "archive_manifests",
        "source_objects",
        "source_deleted_rolled_up",
        "source_deleted_rollups",
        "publication_manifests",
    }
    assert any("SET LOCAL lock_timeout" in s for s in executed)
    assert any("SET LOCAL statement_timeout" in s for s in executed)
    # One row an hour, so expiring activity hours never needs a batch.
    # Publication manifests (18 domains × 2 passes) and source_deleted rollups seek per domain.
    deletes = [s for s in executed if "DELETE FROM " in s and "high_scale_source_activity_hours" not in s]
    assert len(deletes) == 44
    assert not any("pm.domain = ANY(%s)" in s for s in deletes)
    assert any("pm.domain = %s" in s for s in deletes)
    assert any("so.domain = %s" in s and "INSERT INTO high_scale_source_deleted_rollups" in s for s in deletes)
    for alias in ("ms", "da", "am", "so", "sr", "pm"):
        assert any(
            "WITH doomed AS MATERIALIZED (" in s
            and "USING doomed WHERE target.ctid = doomed.ctid" in s
            and f"FOR UPDATE OF {alias} SKIP LOCKED" in s
            for s in deletes
        )
    assert any("INSERT INTO high_scale_source_deleted_rollups" in s and "ON CONFLICT" in s for s in deletes)


def test_prune_expired_ledger_rows_fails_closed_for_stale_pending_domains() -> None:
    executed: list[tuple[str, Any]] = []

    class _FakeCur:
        rowcount = 0

        def __init__(self, rows: list[Any] | None = None) -> None:
            self._rows = rows or []

        def fetchall(self) -> list[Any]:
            return self._rows

        def fetchone(self) -> tuple[int]:
            return (0,)

    class _FakeConn:
        def execute(self, sql: str, params: Any = None) -> _FakeCur:
            executed.append((sql, params))
            if sql.startswith("SELECT DISTINCT domain FROM high_scale_publication_manifests"):
                return _FakeCur([("performance_scatter",), ("rum_vitals_aggregate",)])
            return _FakeCur()

    class _FakeControl:
        def __init__(self) -> None:
            self._manifest_sources_pruned_before: dict[Any, Any] = {}

        @contextmanager
        def transaction(self):
            yield _FakeConn()

        prune_expired_ledger_rows = cp_mod.PostgresControlPlane.prune_expired_ledger_rows

    _FakeControl().prune_expired_ledger_rows("svc-1", {"request": 30, "rum_vitals": 30, "rum_errors": 30}, limit=50)
    # Stale pending publications keep their base source domains protected for manifest sources and rollups;
    # consumed deletion authorizations still prune because they do not depend on publications.
    assert any("da.consumed_at IS NOT NULL" in sql for sql, _ in executed)
    assert not any("am.state = 'source_deleted' AND am.sources_json IS NOT NULL" in sql for sql, _ in executed)
    assert not any("INSERT INTO high_scale_source_deleted_rollups" in sql for sql, _ in executed)
    # Early visible publication pruning only pauses the stale domains themselves plus "request" (for
    # _prove_republished_siblings); unrelated request-derived and RUM domains still prune.
    early_pub_domains = {params[1] for sql, params in executed if "AND pm.status = 'visible'" in sql}
    assert "performance_scatter" not in early_pub_domains
    assert "request" not in early_pub_domains
    assert "rum_vitals_aggregate" not in early_pub_domains
    assert early_pub_domains == set(cp_mod._PUBLICATION_PARENT_DOMAINS) - {
        "performance_scatter",
        "request",
        "rum_vitals_aggregate",
    }


def test_archive_expirer_drains_multiple_prune_batches_only_when_hitting_limit() -> None:
    from backend.high_scale.postgres_control.deletion import HighScaleArchiveExpirer

    control = MagicMock()
    control.expirable_archive_manifests.return_value = ()
    control.prune_expired_ledger_rows.side_effect = [
        {"deletion_authorizations": 50},
        {"source_deleted_rolled_up": 50},
        {"source_deleted_rolled_up": 12},
    ]
    expirer = HighScaleArchiveExpirer(
        control=control,
        archive=MagicMock(),
        retention_loader=lambda _s: {"request": 30},
    )
    assert expirer.expire("svc", limit=50) == 0
    assert control.prune_expired_ledger_rows.call_count == 3


def test_rollup_table_wired_into_billing_storage_window_and_activity_queries() -> None:
    executed: list[tuple[str, tuple[Any, ...]]] = []

    class _FakeCur:
        def fetchone(self) -> tuple[Any, ...]:
            return (0, 0, 0, 0, 0, 0)

        def fetchall(self) -> list[Any]:
            return []

    class _FakeConn:
        def execute(self, sql: str, params: Any = None) -> _FakeCur:
            executed.append((sql, tuple(params or ())))
            return _FakeCur()

    class _FakeControl:
        @contextmanager
        def transaction(self, read_only: bool = False):
            assert read_only is True
            yield _FakeConn()

        source_storage_window = cp_mod.PostgresControlPlane.source_storage_window
        source_activity = cp_mod.PostgresControlPlane.source_activity
        _ledger_activity_hours = staticmethod(cp_mod.PostgresControlPlane._ledger_activity_hours)

    ctrl = _FakeControl()
    start = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    end = datetime(2026, 11, 2, 0, 0, tzinfo=UTC)
    ctrl.source_storage_window("svc-1", start, end)
    ctrl.source_activity("svc-1", start, end, "minute")
    ctrl._ledger_activity_hours(_FakeConn(), "svc-1", start, end, "<")

    assert len(executed) == 3
    for sql, _params in executed:
        assert "high_scale_source_deleted_rollups" in sql
        assert sql.count("%s") == len(_params)
    assert "to_char(" not in executed[1][0]
    assert "date_trunc(%s, discovered_at AT TIME ZONE 'UTC')" in executed[1][0]
    assert "date_trunc(%s, discovered_minute AT TIME ZONE 'UTC')" in executed[1][0]

    multi_executed: list[tuple[str, tuple[Any, ...]]] = []

    class _FakeMultiCur:
        def __init__(self, is_src: bool) -> None:
            self._is_src = is_src

        def fetchone(self) -> tuple[Any, ...]:
            return (1.0, 2.0, 3.0, 0, None) if self._is_src else (1.0, 2.0, 3.0, 0)

        def fetchall(self) -> list[Any]:
            return [(0, 1.0, 2.0, 3.0, 0, None)] if self._is_src else [(0, 1.0, 2.0, 3.0, 0)]

    class _FakeMultiConn:
        def execute(self, sql: str, params: Any = None) -> _FakeMultiCur:
            multi_executed.append((sql, tuple(params or ())))
            return _FakeMultiCur("high_scale_source_objects" in sql)

    class _FakeMultiControl:
        @contextmanager
        def transaction(self, read_only: bool = False):
            assert read_only is True
            yield _FakeMultiConn()

        storage_billing_summary = cp_mod.PostgresControlPlane.storage_billing_summary
        storage_billing_summaries_multi = cp_mod.PostgresControlPlane.storage_billing_summaries_multi

    mctrl = _FakeMultiControl()
    mctrl.storage_billing_summary("svc-1", start, end)
    mctrl.storage_billing_summaries_multi("svc-1", [(start, end)])
    select_queries = [(s, p) for s, p in multi_executed if "SELECT " in s]
    assert len(select_queries) == 4
    src_queries = [(s, p) for s, p in select_queries if "high_scale_source_deleted_rollups" in s]
    assert len(src_queries) == 2
    for sql, params in src_queries:
        assert sql.count("FROM high_scale_source_deleted_rollups") == 2
        assert sql.count("%s") == len(params)
    for sql, params in select_queries:
        assert sql.count("%s") == len(params)


def test_usage_swr_caches_use_24h_stale_ttl_and_prewarm_covers_7d_and_30d(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert usage._USAGE_ROLLING_STORAGE_CACHE.stale_ttl_seconds == 86400.0
    assert usage._SOURCE_STORAGE_WINDOW_CACHE.stale_ttl_seconds == 86400.0
    assert usage._ARCHIVE_STORAGE_SUMMARY_CACHE.stale_ttl_seconds == 86400.0
    assert usage._PG_BILLING_SUMMARY_CACHE.stale_ttl_seconds == 86400.0

    called_hours: list[int] = []

    def _fake_usage_current_storage(*, start: str, end: str, source: dict[str, str]) -> None:
        del source
        s_dt = datetime.fromisoformat(start.replace("Z", "+00:00")).astimezone(UTC)
        e_dt = datetime.fromisoformat(end.replace("Z", "+00:00")).astimezone(UTC)
        called_hours.append(round((e_dt - s_dt).total_seconds() / 3600.0))

    monkeypatch.setattr(
        "backend.core.fos_client.get_source_for_service",
        lambda sid: {"name": sid, "service_id": sid, "bucket": "bkt", "prefix": ""},
    )
    monkeypatch.setattr(usage, "usage_current_storage", _fake_usage_current_storage)

    usage.prewarm_usage_storage("svc-prewarm-5w")
    assert called_hours == [24, 6, 1, 168, 720]


def test_lifespan_usage_storage_refresher_runs_periodically_and_stops_on_event() -> None:
    stop_event = threading.Event()
    calls: list[str] = []
    ran_twice = threading.Event()

    def _fake_prewarm(sid: str) -> None:
        calls.append(sid)
        if len(calls) >= 2:
            ran_twice.set()

    with (
        patch.object(lifespan.svcconfig, "list_configs", return_value=[{"service_id": "svc-ref-1"}]),
        patch.object(usage, "prewarm_usage_storage", side_effect=_fake_prewarm),
    ):
        thread = lifespan._start_usage_storage_refresher(stop_event, interval_seconds=0.01)
        try:
            assert ran_twice.wait(timeout=2.0), "refresher loop did not run periodically"
        finally:
            t0 = time.monotonic()
            stop_event.set()
            thread.join(timeout=1.0)
            elapsed = time.monotonic() - t0
    assert not thread.is_alive()
    assert elapsed < 0.5
    assert len(calls) >= 2


def test_source_activity_typed_bucket_formatting_and_backfill_guards() -> None:
    naive_utc = datetime(2026, 11, 7, 10, 59, 42)
    aware_utc = datetime(2026, 11, 7, 10, 59, 42, tzinfo=UTC)
    aware_offset = datetime(2026, 11, 7, 5, 59, 42, tzinfo=timezone(timedelta(hours=-5)))
    for dt in (naive_utc, aware_utc, aware_offset):
        assert cp_mod._format_activity_bucket(dt, cp_mod._ACTIVITY_BUCKET_LABELS["minute"]) == "2026-11-07T10:59"
        assert cp_mod._format_activity_bucket(dt, cp_mod._ACTIVITY_BUCKET_LABELS["second"]) == "2026-11-07T10:59:42"

    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    missing_hour = now - timedelta(hours=3)
    calls = {"finish": 0, "ledger_ro": 0}

    class _EmptyCur:
        def fetchall(self) -> list[Any]:
            return []

    class _ReadOnlyConn:
        def execute(self, sql: str, params: Any = None) -> _EmptyCur:
            return _EmptyCur()

    class _GuardedControl:
        @contextmanager
        def transaction(self, read_only: bool = False):
            assert read_only is True
            yield _ReadOnlyConn()

        def _ledger_activity_hours(
            self, connection: Any, service_id: str, start: datetime, end: datetime, until: str
        ) -> dict[datetime, tuple[int, int, int]]:
            if until == "<" and start == missing_hour and end == missing_hour + timedelta(hours=1):
                calls["ledger_ro"] += 1
            return {missing_hour: (1, 5, 50)}

        def _finish_activity_hours(
            self, service_id: str, hours: list[datetime]
        ) -> dict[datetime, tuple[int, int, int]]:
            calls["finish"] += 1
            return {hours[0]: (1, 5, 50)}

        _source_activity_by_hours = cp_mod.PostgresControlPlane._source_activity_by_hours

    sid = "svc-guard-test"
    ctrl = _GuardedControl()
    start = missing_hour
    end = missing_hour + timedelta(hours=1)
    try:
        assert cp_mod._try_acquire_activity_backfill(sid) is True
        ctrl._source_activity_by_hours(sid, start, end, "%Y-%m-%dT%H:00")
        assert calls == {"finish": 0, "ledger_ro": 1}

        cp_mod._release_activity_backfill(sid)
        ctrl._source_activity_by_hours(sid, start, end, "%Y-%m-%dT%H:00")
        assert calls == {"finish": 1, "ledger_ro": 1}

        ctrl._source_activity_by_hours(sid, start, end, "%Y-%m-%dT%H:00")
        assert calls == {"finish": 2, "ledger_ro": 1}
    finally:
        cp_mod._release_activity_backfill(sid)


def test_crawler_disparity_uses_prewhere_single_regex_stem_and_ua_prefilter() -> None:
    det = sql_queries.DETECTIONS["crawler_disparity"]
    assert det.prewhere
    assert "custom_fields['ua'] != ''" in det.prewhere
    assert "multiSearchAnyCaseInsensitive(custom_fields['ua']," in det.prewhere

    assert sql_queries._BOT_STEM.count("replaceRegexpOne") == 1
    assert "coalesce(nullIf(" in sql_queries._BOT_STEM

    rendered = sql_queries._base_sql(det, "crawler_disparity", baseline_hours=168.0)
    assert f"FROM request_facts PREWHERE {det.prewhere} WHERE " in rendered


def test_s3_lister_should_backscan_minute_allows_2_with_1_5s_cooldown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_now = {"t": 100.0}
    monkeypatch.setattr("backend.high_scale.ingest_controller.coordinator.time.monotonic", lambda: fake_now["t"])

    lister = S3SourceObjectLister(MagicMock(), bucket="bkt")
    key = "raw/request/year=2026/month=11/day=30/hour=12/minute=00/"

    assert lister._should_backscan_minute(key) is True
    fake_now["t"] += 1.4
    assert lister._should_backscan_minute(key) is False

    fake_now["t"] += 1.5
    assert lister._should_backscan_minute(key) is True

    fake_now["t"] += 10.0
    assert lister._should_backscan_minute(key) is False


def test_discover_sources_batch_selects_without_for_update() -> None:
    executed_sql: list[str] = []
    inserted = {"done": False}

    class _FakeCursor:
        def __init__(self, rows: list[tuple]) -> None:
            self._rows = rows

        def fetchall(self) -> list[tuple]:
            return self._rows

    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    existing_row = (
        "obj-1",
        "svc-disc",
        "request",
        "raw/request/a.log.zst",
        "sha-a",
        100,
        "v1",
        "discovered",
        None,
        None,
        0,
        None,
        None,
        0,
        0,
        None,
        now,
        now,
    )
    missing_row = (
        "obj-2",
        "svc-disc",
        "request",
        "raw/request/b.log.zst",
        "sha-b",
        200,
        "v1",
        "discovered",
        None,
        None,
        0,
        None,
        None,
        0,
        0,
        None,
        now,
        now,
    )

    class _FakeConn:
        def execute(self, sql: str, params=()):
            del params
            executed_sql.append(sql)
            if "INSERT INTO high_scale_source_objects" in sql:
                inserted["done"] = True
                return _FakeCursor([])
            if "FROM high_scale_source_objects" in sql:
                return _FakeCursor([missing_row] if inserted["done"] else [existing_row])
            raise AssertionError(f"Unexpected SQL: {sql}")

    plane = object.__new__(cp_mod.PostgresControlPlane)

    @contextmanager
    def _fake_tx(*, read_only: bool = False):
        assert read_only is False
        yield _FakeConn()

    plane.transaction = _fake_tx  # type: ignore[method-assign]
    plane._fenced_owner = lambda *_a, **_kw: None  # type: ignore[method-assign]

    objs = [
        SimpleNamespace(object_key="raw/request/a.log.zst", checksum="sha-a", size_bytes=100, version="v1"),
        SimpleNamespace(object_key="raw/request/b.log.zst", checksum="sha-b", size_bytes=200, version="v1"),
    ]
    res = plane.discover_sources_batch(
        "svc-disc",
        "request",
        objs,
        expected_owner="high_scale",
        expected_owner_epoch=1,
    )
    assert set(res) == {"raw/request/a.log.zst", "raw/request/b.log.zst"}

    select_stmts = [s for s in executed_sql if s.startswith("SELECT * FROM high_scale_source_objects")]
    assert len(select_stmts) == 2
    for stmt in select_stmts:
        assert "FOR UPDATE" not in stmt


def test_network_long_range_burst_fallbacks_use_ordinal_sampling_and_cache_pop_facts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import timedelta

    from backend.high_scale import network as hs_network
    from tests.high_scale._ch_test_helpers import FakeRealCHClient

    hs_network._network_memo.cache.clear()
    hs_network._network_memo._telemetry_cache.clear()
    hs_network._pop_rollup_cache.clear()
    hs_network._pop_fact_cache.clear()
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr(
        "backend.config.active_log_field_ids", lambda _cfg: ["pop", "tcp_rtt", "ttfb", "resp_bytes", "cache", "status"]
    )

    end = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)

    def _pop_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* network:v2_coverage */" in sql:
            return []
        if "/* hs_network:active_slices */" in sql:
            return [
                {"bucket_ts": int((start_30d + timedelta(hours=h)).timestamp()), "row_count": 200_000}
                for h in range(720)
            ]
        if "UNION ALL" in sql:
            return [
                {
                    "kind": "rollup",
                    "pop": "SJC",
                    "req_count": 5000,
                    "errors": 10,
                    "p50_rtt_us": 12000.0,
                    "p95_ttfb_ms": 40.0,
                    "cache_hits": 0,
                    "cache_cacheable": 0,
                    "bandwidth_bytes": 0,
                }
            ]
        if "event_timestamp >= toDateTime(" in sql and "line_ordinal" not in sql:
            return [
                {"pop": "SJC", "requests": 420, "cache_hits": 210, "cache_cacheable": 420, "bandwidth_bytes": 102400}
            ]
        raise AssertionError(f"Unbounded or ordinal fallback should not run on 30d pop_health: {sql}")

    pop_client = FakeRealCHClient(_pop_handler)
    pop_svc = SimpleNamespace(service_id="svc-burst-pop", client=pop_client)
    pop_res = hs_network.get_pop_health(pop_svc, start_30d, end)  # type: ignore[arg-type]
    pop_cov = [s for s, _, _ in pop_client.calls if "/* network:v2_coverage */" in s]
    pop_data = [s for s, _, _ in pop_client.calls if "FROM request_facts" in s]
    assert len(pop_cov) == 1
    assert len(pop_data) == 2
    assert "line_ordinal %" not in pop_data[1]
    assert "event_timestamp >= toDateTime(" in pop_data[1]
    assert pop_res.data[0].pop == "SJC"
    assert pop_res.data[0].requests == 5000
    assert any(v[1] > 1 for v in hs_network._pop_fact_cache.values())

    burst_ts = int((end - timedelta(hours=1)).timestamp())

    def _tr_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "FROM network_minute_dimensions" in sql and "/* network:v2_coverage */" not in sql:
            return []
        if "/* hs_network:active_minutes */" in sql:
            return [{"active_mins": 2, "min_ts": burst_ts, "max_ts": burst_ts + 60, "mins": [burst_ts, burst_ts + 60]}]
        if f"toDateTime({burst_ts}, 'UTC')" in sql and f"toDateTime({burst_ts + 120}, 'UTC')" in sql:
            return [
                {
                    "total_reqs": 3000,
                    "total_bytes": 300000,
                    "rtt_quants": [10000.0, 20000.0, 25000.0, 30000.0],
                    "avg_retrans": 0.1,
                    "avg_ploss_pct": 0.0,
                    "avg_del_rate_mbps": 12.0,
                    "proto_map": {"HTTP/2": 3000},
                    "pop_reqs_map": {"SJC": 3000},
                    "pop_hits_map": {"SJC": 1500},
                    "pop_cacheable_map": {"SJC": 3000},
                    "pop_bytes_map": {"SJC": 300000},
                }
            ]
        if "toDateTime(" in sql:
            return [{"total_reqs": 0}]
        raise AssertionError(f"summary_fallback should try active-minute PK bounds before unsampled full scan: {sql}")

    tr_client = FakeRealCHClient(_tr_handler)
    tr_svc = SimpleNamespace(service_id="svc-burst-tr", client=tr_client)
    tr_res = hs_network.get_transport_metrics(tr_svc, start_30d.isoformat(), end.isoformat())  # type: ignore[arg-type]
    tr_cov = [s for s, _, _ in tr_client.calls if "/* network:v2_coverage */" in s]
    tr_data = [
        s
        for s, _, _ in tr_client.calls
        if "/* network:v2_coverage */" not in s and "/* hs_network:active_minutes */" not in s
    ]
    assert len(tr_cov) == 1
    assert len(tr_data) == 2
    assert f"toDateTime({burst_ts}, 'UTC')" in tr_data[1]
    assert f"toDateTime({burst_ts + 120}, 'UTC')" in tr_data[1]
    assert "line_ordinal" not in tr_data[1]
    assert hs_network._pop_fact_cache
    assert tr_res.total_requests == 3000
    assert tr_res.bandwidth_bytes == 300000

    hs_network._network_memo.cache.clear()
    pop2_res = hs_network.get_pop_health(
        tr_svc,  # type: ignore[arg-type]
        start_30d,
        end,
        pop_rollup_fut=None,
    )
    assert pop2_res.data[0].requests == 3000
