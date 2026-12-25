from __future__ import annotations

import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from backend.cron.jobs.maintenance import _run_hourly_rollup_seal

pytestmark = pytest.mark.no_postgres


def test_hourly_rollup_seal_seals_insights_with_durable_generation(monkeypatch: pytest.MonkeyPatch) -> None:
    client = object()
    agg_calls: list[tuple[str, int, bool]] = []
    insight_calls: list[dict[str, object]] = []
    gen_factory = lambda: 7  # noqa: E731

    fake_control = MagicMock()
    fake_store = MagicMock(next_repair_generation=gen_factory)

    monkeypatch.setattr("backend.cron.scheduler.dev_mode_no_crons", lambda: False)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: client)
    monkeypatch.setattr(
        "backend.high_scale.hourly_rollup.backfill_service",
        lambda _c, sid, days=2, apply=True: (
            agg_calls.append((sid, days, apply))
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

    _run_hourly_rollup_seal("svc-1")

    assert agg_calls == [("svc-1", 2, True)]
    fake_control.create_schema.assert_called_once()
    assert len(insight_calls) == 1
    assert insight_calls[0]["service_id"] == "svc-1"
    assert insight_calls[0]["days"] == 2
    assert insight_calls[0]["skip_recent_hours"] == 2
    assert insight_calls[0]["repair_generation_factory"] is gen_factory


def test_hourly_rollup_seal_logs_insight_failure_without_breaking_agg_seal(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    agg_calls: list[str] = []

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

    with caplog.at_level(logging.WARNING, logger="backend.scheduler"):
        _run_hourly_rollup_seal("svc-1")

    assert agg_calls == ["svc-1"]
    assert any("insight rollup seal failed" in rec.getMessage() for rec in caplog.records)
