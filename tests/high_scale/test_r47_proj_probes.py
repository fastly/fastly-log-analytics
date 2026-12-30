"""Regression tests ensuring ``request_facts_v2.proj_probes`` stays removed and is dropped on upgrade."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest

from backend.high_scale import request_facts_v2_migration as mig
from backend.high_scale.archive import clickhouse_batch

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"


def test_schema_omits_proj_probes_and_keeps_idx_url_is_probe() -> None:
    v2_sql = (_SQL_ROOT / "request_facts_v2_schema.sql").read_text("utf-8")
    assert "INDEX idx_url_is_probe url_is_probe TYPE minmax GRANULARITY 1" in v2_sql
    assert "proj_probes" not in v2_sql
    assert "PROJECTION " not in v2_sql
    assert not hasattr(mig, "ensure_proj_probes_projection")
    assert not hasattr(mig, "PROJ_PROBES_ADD_SQL")


def test_ensure_proj_probes_projection_dropped_is_idempotent_and_non_blocking(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class _FakeClient:
        def __init__(
            self,
            *,
            existing: tuple[str, ...] = (),
            inspect_error: Exception | None = None,
            drop_error: Exception | None = None,
        ) -> None:
            self.existing = existing
            self.inspect_error = inspect_error
            self.drop_error = drop_error
            self.executed: list[str] = []

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            self.executed.append(sql)
            if "FROM system.projections" in sql:
                if self.inspect_error is not None:
                    raise self.inspect_error
                return [{"name": name} for name in self.existing]
            if self.drop_error is not None and "DROP PROJECTION" in sql:
                raise self.drop_error
            return []

    log = logging.getLogger("test.proj_probes_drop")
    caplog.set_level(logging.WARNING)

    c_absent = _FakeClient()
    clickhouse_batch._ensure_proj_probes_projection_dropped(c_absent, log)  # type: ignore[arg-type]
    assert not any("DROP PROJECTION" in sql for sql in c_absent.executed)

    c_other = _FakeClient(existing=("other_proj",))
    clickhouse_batch._ensure_proj_probes_projection_dropped(c_other, log)  # type: ignore[arg-type]
    assert not any("DROP PROJECTION" in sql for sql in c_other.executed)

    c_present = _FakeClient(existing=("proj_probes",))
    clickhouse_batch._ensure_proj_probes_projection_dropped(c_present, log)  # type: ignore[arg-type]
    drops = [sql for sql in c_present.executed if sql.startswith("ALTER")]
    assert drops == ["ALTER TABLE request_facts_v2 DROP PROJECTION IF EXISTS proj_probes"]

    c_inspect_fail = _FakeClient(inspect_error=RuntimeError("inspect boom"))
    clickhouse_batch._ensure_proj_probes_projection_dropped(c_inspect_fail, log)  # type: ignore[arg-type]
    assert any("inspect boom" in rec.getMessage() for rec in caplog.records)

    c_drop_fail = _FakeClient(existing=("proj_probes",), drop_error=RuntimeError("drop boom"))
    clickhouse_batch._ensure_proj_probes_projection_dropped(c_drop_fail, log)  # type: ignore[arg-type]
    assert any("drop boom" in rec.getMessage() for rec in caplog.records)


def test_promote_cf_columns_drops_proj_probes_instead_of_adding(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    class _NoopClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            return []

    for name in (
        "_ensure_publication_table_ttl",
        "_ensure_publication_batch_id_index",
        "_ensure_performance_summary_ttl_columns",
        "_ensure_network_dimension_columns",
        "_ensure_network_by_dim_projection_dropped",
        "_ensure_round9_weighted_columns",
        "_ensure_request_aggregates_1h_v2_projections",
        "_ensure_table_settings",
        "_ensure_map_basic_settings",
        "_ensure_r44_bloom_index_granularity",
        "_ensure_stale_publication_state_index_dropped",
        "_ensure_cmcd_default_columns",
    ):
        monkeypatch.setattr(clickhouse_batch, name, lambda _c, _l: None)
    monkeypatch.setattr(
        clickhouse_batch,
        "_ensure_request_facts_v2_url_is_probe_column",
        lambda _c, _l: calls.append("url_is_probe"),
    )
    monkeypatch.setattr(
        clickhouse_batch,
        "_ensure_proj_probes_projection_dropped",
        lambda _c, _l: calls.append("drop_proj_probes"),
    )

    clickhouse_batch.promote_cf_columns_and_mvs(_NoopClient())  # type: ignore[arg-type]
    assert calls == ["url_is_probe", "drop_proj_probes"]
    assert not hasattr(clickhouse_batch, "_ensure_request_facts_v2_projections")
