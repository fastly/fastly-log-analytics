from __future__ import annotations

from typing import Any

import pytest

pytestmark = pytest.mark.no_postgres


class _FakeMvClient:
    def __init__(self, initial: list[str], *, sticky: set[str] | None = None) -> None:
        self.present = list(initial)
        self.sticky = set(sticky or ())
        self.calls: list[str] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        del params
        self.calls.append(sql)
        if "FROM system.tables" in sql:
            return [{"name": name} for name in self.present]
        if sql.startswith("DROP VIEW IF EXISTS "):
            target = sql.removeprefix("DROP VIEW IF EXISTS ").strip()
            if target not in self.sticky and target in self.present:
                self.present.remove(target)
            return []
        raise AssertionError(f"unexpected SQL: {sql}")


def test_mv_offload_dry_run_drops_nothing() -> None:
    from backend.high_scale.mv_offload import OFFLOAD_MATERIALIZED_VIEWS, run_mv_offload

    client = _FakeMvClient(list(OFFLOAD_MATERIALIZED_VIEWS))
    lines: list[str] = []
    res = run_mv_offload(client, apply=False, emit=lines.append)

    assert res.applied is False
    assert res.present == tuple(sorted(OFFLOAD_MATERIALIZED_VIEWS))
    assert res.dropped == ()
    assert res.remaining == res.present
    assert all(not c.startswith("DROP VIEW") for c in client.calls)
    assert any("would drop" in line for line in lines)


def test_mv_offload_apply_drops_only_allowlisted_views_and_is_idempotent() -> None:
    from backend.high_scale.mv_offload import run_mv_offload

    client = _FakeMvClient(["request_insight_hourly_v2_mv", "slo_burn_5m_mv", "other_unrelated_mv"])
    lines: list[str] = []
    res = run_mv_offload(client, apply=True, emit=lines.append)

    assert res.applied is True
    assert res.present == ("request_insight_hourly_v2_mv", "slo_burn_5m_mv")
    assert res.dropped == ("request_insight_hourly_v2_mv", "slo_burn_5m_mv")
    assert res.remaining == ()
    drops = [c for c in client.calls if c.startswith("DROP VIEW")]
    assert drops == [
        "DROP VIEW IF EXISTS request_insight_hourly_v2_mv",
        "DROP VIEW IF EXISTS slo_burn_5m_mv",
    ]
    assert "other_unrelated_mv" in client.present

    client.calls.clear()
    second = run_mv_offload(client, apply=True, emit=lines.append)
    assert second.present == ()
    assert second.dropped == ()
    assert second.remaining == ()
    assert all(not c.startswith("DROP VIEW") for c in client.calls)


def test_mv_offload_cli_exit_codes(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    from backend.high_scale import mv_offload

    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: None)
    assert mv_offload.main([]) == 2
    assert "ClickHouse is not configured" in capsys.readouterr().err

    sticky_client = _FakeMvClient(["slo_burn_5m_mv"], sticky={"slo_burn_5m_mv"})
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: sticky_client)
    assert mv_offload.main(["--apply"]) == 1
    assert "still present" in capsys.readouterr().err

    clean_client = _FakeMvClient(["slo_burn_hourly_mv"])
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: clean_client)
    assert mv_offload.main([]) == 0
    assert clean_client.present == ["slo_burn_hourly_mv"]
    assert mv_offload.main(["--apply"]) == 0
    assert clean_client.present == []
