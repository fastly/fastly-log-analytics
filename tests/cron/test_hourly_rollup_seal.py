from __future__ import annotations

import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from backend.cron.jobs.maintenance import _run_hourly_rollup_seal

pytestmark = pytest.mark.no_postgres


def test_hourly_rollup_seal_seals_insights_with_durable_generation(monkeypatch: pytest.MonkeyPatch) -> None:
    client = object()
    agg_calls: list[tuple[str, int, int | None, bool]] = []
    insight_calls: list[dict[str, object]] = []
    gen_factory = lambda: 7  # noqa: E731

    fake_control = MagicMock()
    fake_store = MagicMock(next_repair_generation=gen_factory)
    cleanup_calls: list[str] = []

    monkeypatch.setattr("backend.cron.scheduler.dev_mode_no_crons", lambda: False)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: client)
    monkeypatch.setattr(
        "backend.high_scale.hourly_rollup.backfill_service",
        lambda _c, sid, days=2, max_hours=None, apply=True: (
            agg_calls.append((sid, days, max_hours, apply))
            or SimpleNamespace(sealed=(), rebuilt=(), open_or_unpublished=(), aborted=())
        ),
    )
    monkeypatch.setattr("backend.high_scale.postgres_control.PostgresControlPlane", lambda: fake_control)
    monkeypatch.setattr("backend.high_scale.insights.rollup_migration.PostgresMigrationStore", lambda _c: fake_store)
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_backfill.seal_recent_hours",
        lambda _c, sid, **kw: (
            insight_calls.append({"service_id": sid, **kw})
            or SimpleNamespace(scanned=46, rewritten=1, skipped_clean=45, plans=())
        ),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_backfill.cleanup_stale_repair_generations",
        lambda _c, sid, **_kw: (
            cleanup_calls.append(sid)
            or SimpleNamespace(service_id=sid, eligible_batches=2, repair_batches_pruned=1, marker_batches_pruned=1)
        ),
    )

    _run_hourly_rollup_seal("svc-1")

    assert agg_calls == [("svc-1", 2, 4, True)]
    fake_control.create_schema.assert_called_once()
    assert len(insight_calls) == 1
    assert insight_calls[0]["service_id"] == "svc-1"
    assert insight_calls[0]["days"] == 1
    assert insight_calls[0]["skip_recent_hours"] == 2
    assert insight_calls[0]["max_hours"] == 4
    assert insight_calls[0]["repair_generation_factory"] is gen_factory
    assert cleanup_calls == ["svc-1"]


def test_hourly_rollup_seal_logs_insight_failure_without_breaking_agg_seal(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    agg_calls: list[str] = []
    cleanup_calls: list[str] = []

    monkeypatch.setattr("backend.cron.scheduler.dev_mode_no_crons", lambda: False)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: object())
    monkeypatch.setattr(
        "backend.high_scale.hourly_rollup.backfill_service",
        lambda _c, sid, **_kw: (
            agg_calls.append(sid) or SimpleNamespace(sealed=(), rebuilt=(), open_or_unpublished=(), aborted=())
        ),
    )
    monkeypatch.setattr(
        "backend.high_scale.postgres_control.PostgresControlPlane",
        lambda: (_ for _ in ()).throw(RuntimeError("postgres unavailable")),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_backfill.cleanup_stale_repair_generations",
        lambda _c, sid, **_kw: (
            cleanup_calls.append(sid)
            or SimpleNamespace(service_id=sid, eligible_batches=0, repair_batches_pruned=0, marker_batches_pruned=0)
        ),
    )

    with caplog.at_level(logging.WARNING, logger="backend.scheduler"):
        _run_hourly_rollup_seal("svc-1")

    assert agg_calls == ["svc-1"]
    assert cleanup_calls == ["svc-1"]
    assert any("insight rollup seal failed" in rec.getMessage() for rec in caplog.records)


def test_hourly_rollup_seal_logs_repair_cleanup_failure_without_breaking_other_seals(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    sess_calls: list[str] = []
    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
    monkeypatch.setattr("backend.cron.scheduler.dev_mode_no_crons", lambda: False)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: object())
    monkeypatch.setattr(
        "backend.high_scale.hourly_rollup.backfill_service",
        lambda _c, _sid, **_kw: SimpleNamespace(sealed=(), rebuilt=(), open_or_unpublished=(), aborted=()),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_backfill.cleanup_stale_repair_generations",
        lambda _c, _sid, **_kw: (_ for _ in ()).throw(RuntimeError("cleanup boom")),
    )
    monkeypatch.setattr(
        "backend.high_scale.session_settled_rollup.backfill_settled_sessions",
        lambda _c, sid, **_kw: (
            sess_calls.append(sid)
            or SimpleNamespace(settled=(), compacted=(), joins_repaired=(), incomplete=(), aborted=())
        ),
    )

    with caplog.at_level(logging.WARNING, logger="backend.scheduler"):
        _run_hourly_rollup_seal("svc-1")

    assert sess_calls == ["svc-1"]
    assert any("insight repair cleanup failed" in rec.getMessage() for rec in caplog.records)


def test_hourly_rollup_seal_compacts_settled_sessions_when_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    sess_calls: list[dict[str, object]] = []
    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
    monkeypatch.setattr("backend.cron.scheduler.dev_mode_no_crons", lambda: False)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: object())
    monkeypatch.setattr(
        "backend.high_scale.hourly_rollup.backfill_service",
        lambda _c, _sid, **_kw: SimpleNamespace(sealed=(), rebuilt=(), open_or_unpublished=(), aborted=()),
    )
    monkeypatch.setattr("backend.high_scale.postgres_control.PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_migration.PostgresMigrationStore",
        lambda _c: MagicMock(next_repair_generation=lambda: 1),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_backfill.seal_recent_hours",
        lambda _c, _sid, **_kw: SimpleNamespace(scanned=0, rewritten=0, skipped_clean=0, plans=()),
    )
    monkeypatch.setattr(
        "backend.high_scale.session_settled_rollup.backfill_settled_sessions",
        lambda _c, sid, **kw: (
            sess_calls.append({"service_id": sid, **kw})
            or SimpleNamespace(settled=(), compacted=(1,), joins_repaired=(), incomplete=(), aborted=())
        ),
    )

    _run_hourly_rollup_seal("svc-1")

    assert len(sess_calls) == 1
    assert sess_calls[0]["service_id"] == "svc-1"
    assert sess_calls[0]["apply"] is True
    assert sess_calls[0]["days"] == 2
    assert sess_calls[0]["skip_recent_buckets"] == 1
    assert sess_calls[0]["max_buckets"] == 48


def test_hourly_rollup_seal_logs_session_settled_failure_without_breaking_other_seals(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_WRITE", "1")
    monkeypatch.setattr("backend.cron.scheduler.dev_mode_no_crons", lambda: False)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: object())
    monkeypatch.setattr(
        "backend.high_scale.hourly_rollup.backfill_service",
        lambda _c, _sid, **_kw: SimpleNamespace(sealed=(), rebuilt=(), open_or_unpublished=(), aborted=()),
    )
    monkeypatch.setattr("backend.high_scale.postgres_control.PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_migration.PostgresMigrationStore",
        lambda _c: MagicMock(next_repair_generation=lambda: 1),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_backfill.seal_recent_hours",
        lambda _c, _sid, **_kw: SimpleNamespace(scanned=0, rewritten=0, skipped_clean=0, plans=()),
    )
    monkeypatch.setattr(
        "backend.high_scale.session_settled_rollup.backfill_settled_sessions",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("session settled boom")),
    )

    with caplog.at_level(logging.WARNING, logger="backend.scheduler"):
        _run_hourly_rollup_seal("svc-1")

    assert any("session settled rollup seal failed" in rec.getMessage() for rec in caplog.records)


def test_hourly_rollup_seal_seals_performance_hourly_rollup(monkeypatch: pytest.MonkeyPatch) -> None:
    perf_calls: list[dict[str, object]] = []
    monkeypatch.setattr("backend.cron.scheduler.dev_mode_no_crons", lambda: False)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: object())
    monkeypatch.setattr(
        "backend.high_scale.hourly_rollup.backfill_service",
        lambda _c, _sid, **_kw: SimpleNamespace(sealed=(), rebuilt=(), open_or_unpublished=(), aborted=()),
    )
    monkeypatch.setattr("backend.high_scale.postgres_control.PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_migration.PostgresMigrationStore",
        lambda _c: MagicMock(next_repair_generation=lambda: 1),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_backfill.seal_recent_hours",
        lambda _c, _sid, **_kw: SimpleNamespace(scanned=0, rewritten=0, skipped_clean=0, plans=()),
    )
    monkeypatch.setattr(
        "backend.high_scale.performance_hourly_rollup.backfill_perf_hours",
        lambda _c, sid, **kw: (
            perf_calls.append({"service_id": sid, **kw})
            or SimpleNamespace(sealed=(), rebuilt=(1,), open_or_unpublished=(), aborted=())
        ),
    )

    _run_hourly_rollup_seal("svc-1")

    assert len(perf_calls) == 1
    assert perf_calls[0] == {"service_id": "svc-1", "days": 1, "max_hours": 4, "apply": True}


def test_hourly_rollup_seal_logs_performance_failure_without_breaking_other_seals(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr("backend.cron.scheduler.dev_mode_no_crons", lambda: False)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: object())
    monkeypatch.setattr(
        "backend.high_scale.hourly_rollup.backfill_service",
        lambda _c, _sid, **_kw: SimpleNamespace(sealed=(), rebuilt=(), open_or_unpublished=(), aborted=()),
    )
    monkeypatch.setattr("backend.high_scale.postgres_control.PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_migration.PostgresMigrationStore",
        lambda _c: MagicMock(next_repair_generation=lambda: 1),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_backfill.seal_recent_hours",
        lambda _c, _sid, **_kw: SimpleNamespace(scanned=0, rewritten=0, skipped_clean=0, plans=()),
    )
    monkeypatch.setattr(
        "backend.high_scale.performance_hourly_rollup.backfill_perf_hours",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("perf hourly boom")),
    )

    with caplog.at_level(logging.WARNING, logger="backend.scheduler"):
        _run_hourly_rollup_seal("svc-1")

    assert any("performance hourly rollup seal failed" in rec.getMessage() for rec in caplog.records)


def test_hourly_rollup_seal_seals_origin_hourly_rollup(monkeypatch: pytest.MonkeyPatch) -> None:
    origin_calls: list[dict[str, object]] = []
    monkeypatch.setattr("backend.cron.scheduler.dev_mode_no_crons", lambda: False)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: object())
    monkeypatch.setattr(
        "backend.high_scale.hourly_rollup.backfill_service",
        lambda _c, _sid, **_kw: SimpleNamespace(sealed=(), rebuilt=(), open_or_unpublished=(), aborted=()),
    )
    monkeypatch.setattr("backend.high_scale.postgres_control.PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_migration.PostgresMigrationStore",
        lambda _c: MagicMock(next_repair_generation=lambda: 1),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_backfill.seal_recent_hours",
        lambda _c, _sid, **_kw: SimpleNamespace(scanned=0, rewritten=0, skipped_clean=0, plans=()),
    )
    monkeypatch.setattr(
        "backend.high_scale.origin_hourly_rollup.backfill_origin_hours",
        lambda _c, sid, **kw: (
            origin_calls.append({"service_id": sid, **kw})
            or SimpleNamespace(sealed=(), rebuilt=(1,), open_or_unpublished=(), aborted=())
        ),
    )

    _run_hourly_rollup_seal("svc-1")

    assert len(origin_calls) == 1
    assert origin_calls[0] == {"service_id": "svc-1", "days": 1, "max_hours": 4, "apply": True}


def test_hourly_rollup_seal_logs_origin_failure_without_breaking_other_seals(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr("backend.cron.scheduler.dev_mode_no_crons", lambda: False)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: object())
    monkeypatch.setattr(
        "backend.high_scale.hourly_rollup.backfill_service",
        lambda _c, _sid, **_kw: SimpleNamespace(sealed=(), rebuilt=(), open_or_unpublished=(), aborted=()),
    )
    monkeypatch.setattr("backend.high_scale.postgres_control.PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_migration.PostgresMigrationStore",
        lambda _c: MagicMock(next_repair_generation=lambda: 1),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_backfill.seal_recent_hours",
        lambda _c, _sid, **_kw: SimpleNamespace(scanned=0, rewritten=0, skipped_clean=0, plans=()),
    )
    monkeypatch.setattr(
        "backend.high_scale.origin_hourly_rollup.backfill_origin_hours",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("origin hourly boom")),
    )

    with caplog.at_level(logging.WARNING, logger="backend.scheduler"):
        _run_hourly_rollup_seal("svc-1")

    assert any("origin hourly rollup seal failed" in rec.getMessage() for rec in caplog.records)


def test_hourly_rollup_seal_logs_settled_compacted_and_runs_sweep_independently(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    client = SimpleNamespace(execute=lambda *_a, **_kw: [], insert_rows=lambda *_a, **_kw: 0)
    sweep_calls: list[dict[str, object]] = []

    monkeypatch.setattr("backend.cron.scheduler.dev_mode_no_crons", lambda: False)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: client)
    monkeypatch.setattr(
        "backend.high_scale.hourly_rollup.backfill_service",
        lambda _c, _sid, **_kw: SimpleNamespace(sealed=(), rebuilt=(), open_or_unpublished=(), aborted=()),
    )
    monkeypatch.setattr("backend.high_scale.postgres_control.PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_migration.PostgresMigrationStore",
        lambda _c: MagicMock(next_repair_generation=lambda: 1),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_backfill.seal_recent_hours",
        lambda _c, _sid, **_kw: SimpleNamespace(scanned=2, rewritten=0, skipped_clean=2, plans=(), settled_compacted=2),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.settled_rollup.sweep_dirty_settled_hours",
        lambda _c, sid, **kw: (
            sweep_calls.append({"service_id": sid, **kw})
            or SimpleNamespace(
                backlog=85,
                attempted=4,
                compacted=3,
                clean=0,
                unpublished=1,
                aborted=0,
                failed=0,
                cooldown_skipped=2,
            )
        ),
    )

    with caplog.at_level(logging.INFO, logger="backend.scheduler"):
        _run_hourly_rollup_seal("svc-1")

    assert sweep_calls == [{"service_id": "svc-1", "max_hours": 4}]
    msgs = [rec.getMessage() for rec in caplog.records]
    assert any("settled_compacted=2" in msg for msg in msgs)
    assert any(
        "settled_sweep backlog=85 attempted=4 settled_compacted=3" in msg and "unpublished=1" in msg for msg in msgs
    )


def test_hourly_rollup_seal_logs_sweep_failure_and_runs_when_insight_seal_fails(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    client = SimpleNamespace(execute=lambda *_a, **_kw: [], insert_rows=lambda *_a, **_kw: 0)
    cleanup_calls: list[str] = []

    monkeypatch.setattr("backend.cron.scheduler.dev_mode_no_crons", lambda: False)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: client)
    monkeypatch.setattr(
        "backend.high_scale.hourly_rollup.backfill_service",
        lambda _c, _sid, **_kw: SimpleNamespace(sealed=(), rebuilt=(), open_or_unpublished=(), aborted=()),
    )
    monkeypatch.setattr(
        "backend.high_scale.postgres_control.PostgresControlPlane",
        lambda: (_ for _ in ()).throw(RuntimeError("pg down")),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.settled_rollup.sweep_dirty_settled_hours",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("sweep boom")),
    )
    monkeypatch.setattr(
        "backend.high_scale.insights.rollup_backfill.cleanup_stale_repair_generations",
        lambda _c, sid, **_kw: (
            cleanup_calls.append(sid)
            or SimpleNamespace(service_id=sid, eligible_batches=0, repair_batches_pruned=0, marker_batches_pruned=0)
        ),
    )

    with caplog.at_level(logging.WARNING, logger="backend.scheduler"):
        _run_hourly_rollup_seal("svc-1")

    assert cleanup_calls == ["svc-1"]
    msgs = [rec.getMessage() for rec in caplog.records]
    assert any("insight rollup seal failed" in msg for msg in msgs)
    assert any("settled insight sweep failed" in msg for msg in msgs)
