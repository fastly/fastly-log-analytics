"""Unit and chDB tests for the filtered ``request_facts_v2.proj_probes`` projection."""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE
from backend.core.clickhouse.params import _date_value
from backend.high_scale import request_facts_v2_migration as mig
from backend.high_scale.archive import clickhouse_batch
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.insights import rollup
from backend.high_scale.insights import sql_queries as sq
from backend.repositories.insights.shaping import PROBE_REGEX

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SVC = "svc-proj-probe"
_B_VIS = "11111111-1111-4111-8111-111111111111"
_NOW = datetime(2026, 12, 30, 12, 0, 0, tzinfo=UTC)
_WINDOW_START = _NOW - timedelta(hours=24)
_BASELINE_START = _NOW - timedelta(hours=48)


class _ChdbClient:
    def __init__(self, db: Any) -> None:
        self._db = db

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()}
        raw = str(self._db.query(sql, "JSON", params=bound)).strip()
        return [] if not raw else json.loads(raw)["data"]


def _exec_ddl_text(db: Any, text: str) -> None:
    ddl = prepare_schema_sql(text, replicated=False)
    for stmt in ddl.split(";"):
        cleaned = "\n".join(line for line in stmt.splitlines() if not line.lstrip().startswith("--")).strip()
        if cleaned:
            db.query(cleaned)


@contextmanager
def _isolated_chdb() -> Iterator[Any]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"proj_probes_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            _exec_ddl_text(db, (_SQL_ROOT / "publication_schema.sql").read_text("utf-8"))
            _exec_ddl_text(db, (_SQL_ROOT / "request_facts_v2_schema.sql").read_text("utf-8"))
            yield db
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def _norm_sql(sql: str) -> str:
    return re.sub(r"\s+", " ", sql).strip()


def _norm_rows(rows: list[dict[str, Any]]) -> list[tuple[tuple[str, Any], ...]]:
    return sorted(tuple(sorted(row.items())) for row in rows)


def _seed_dataset(db: Any, *, table: str = REQUEST_FACTS_V2_TABLE, row_count: int = 200_000) -> None:
    db.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
        "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
        f"('{_B_VIS}', '{_SVC}', 'request', 'g1', 'd1', {row_count}, {row_count}, 1, 'visible', 1, "
        "toDateTime64('2026-12-30 12:00:00.000', 3, 'UTC'))"
    )
    db.query(
        f"INSERT INTO {table} "
        "(service_id, event_id, event_timestamp, ingest_timestamp, batch_id, country, client_ip, url, "
        "url_is_probe, `_cf_sample_prob`, `_cf_status`) "
        "SELECT "
        f"'{_SVC}', generateUUIDv4(), "
        "toDateTime64('2026-12-28 12:00:00.000', 3, 'UTC') + toIntervalSecond(number % (48 * 3600)), "
        "toDateTime64('2026-12-30 12:00:00.000', 3, 'UTC'), "
        f"toUUID('{_B_VIS}'), 'US', "
        "if(number % 100 = 0, NULL, toIPv6(concat('::ffff:192.0.2.', toString(number % 250)))), "
        "if(number % 43 = 0, concat('/.env.', toString(number % 50)), concat('/page/', toString(number % 500))), "
        "toUInt8(number % 43 = 0), "
        "if(number % 2 = 0, 1.0, 0.5), "
        "toUInt16(if(number % 43 = 0, 404, 200)) "
        f"FROM numbers({row_count})"
    )


def _base_params() -> dict[str, str]:
    return {
        "service_id": _SVC,
        "window_start": _date_value(_WINDOW_START),
        "window_end": _date_value(_NOW),
        "baseline_start": _date_value(_BASELINE_START),
        "probe_regex": PROBE_REGEX,
        "baseline_hours": "24.0",
        "window_hours": "24.0",
        "w_rollup_start": _date_value(_WINDOW_START),
        "w_rollup_end": _date_value(_WINDOW_START + timedelta(hours=1)),
    }


def test_schema_declares_proj_probes_matching_migration_constant() -> None:
    v2_sql = (_SQL_ROOT / "request_facts_v2_schema.sql").read_text("utf-8")
    assert "INDEX idx_url_is_probe url_is_probe TYPE minmax GRANULARITY 1" in v2_sql
    match = re.search(r"PROJECTION proj_probes\s*\((.*?)\n\s*\)\n\)", v2_sql, re.DOTALL)
    assert match is not None
    assert _norm_sql(match.group(1)) == _norm_sql(mig.PROJ_PROBES_BODY_SQL)
    assert "client_ip," in mig.PROJ_PROBES_BODY_SQL
    assert "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)" in mig.PROJ_PROBES_BODY_SQL
    assert mig.PROJ_PROBES_ADD_SQL == (
        f"ALTER TABLE request_facts_v2 ADD PROJECTION IF NOT EXISTS proj_probes ({mig.PROJ_PROBES_BODY_SQL})"
    )
    assert mig.PROJ_PROBES_MATERIALIZE_SQL == (
        "ALTER TABLE request_facts_v2 MATERIALIZE PROJECTION proj_probes SETTINGS mutations_sync = 0"
    )


def test_ensure_proj_probes_projection_is_idempotent_and_non_blocking(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class _FakeClient:
        def __init__(self, *, has_col: bool = True, existing: tuple[str, ...] = (), fail: bool = False) -> None:
            self.has_col = has_col
            self.existing = existing
            self.fail = fail
            self.executed: list[str] = []

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            self.executed.append(sql)
            if "FROM system.columns" in sql:
                return [{"name": mig.URL_IS_PROBE_COLUMN}] if self.has_col else []
            if "FROM system.projections" in sql:
                return [{"name": name} for name in self.existing]
            if self.fail and "ADD PROJECTION" in sql:
                raise RuntimeError("unsupported projection")
            return []

    log = logging.getLogger("test.proj_probes")
    caplog.set_level(logging.WARNING)

    c_no_col = _FakeClient(has_col=False)
    assert mig.ensure_proj_probes_projection(c_no_col) is False
    assert not any(s.startswith("ALTER") for s in c_no_col.executed)

    c_present = _FakeClient(existing=(mig.PROJ_PROBES_NAME,))
    assert mig.ensure_proj_probes_projection(c_present) is False
    assert not any(s.startswith("ALTER") for s in c_present.executed)

    c_add = _FakeClient()
    assert mig.ensure_proj_probes_projection(c_add) is True
    alters = [s for s in c_add.executed if s.startswith("ALTER")]
    assert alters == [mig.PROJ_PROBES_ADD_SQL, mig.PROJ_PROBES_MATERIALIZE_SQL]

    c_fail = _FakeClient(fail=True)
    clickhouse_batch._ensure_request_facts_v2_projections(c_fail, log)  # type: ignore[arg-type]
    assert any("unsupported projection" in rec.getMessage() for rec in caplog.records)


def test_promote_cf_columns_ensures_url_is_probe_before_proj_probes(monkeypatch: pytest.MonkeyPatch) -> None:
    order: list[str] = []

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
        lambda _c, _l: order.append("url_is_probe"),
    )
    monkeypatch.setattr(
        clickhouse_batch,
        "_ensure_request_facts_v2_projections",
        lambda _c, _l: order.append("proj_probes"),
    )

    clickhouse_batch.promote_cf_columns_and_mvs(_NoopClient())  # type: ignore[arg-type]
    assert order == ["url_is_probe", "proj_probes"]


def test_chdb_proj_probes_selection_parity_and_delete_consistency() -> None:
    params = _base_params()
    ip_in = "client_ip IN (toIPv6('::ffff:192.0.2.1'), toIPv6('::ffff:192.0.2.2'))"
    cand_urls = "('/.env.0', '/.env.1')"

    with _isolated_chdb() as db:
        _seed_dataset(db)
        db.query(f"OPTIMIZE TABLE {REQUEST_FACTS_V2_TABLE} FINAL")

        pstats = json.loads(
            str(
                db.query(
                    "SELECT name, sum(rows) AS r FROM system.projection_parts "
                    f"WHERE table = '{REQUEST_FACTS_V2_TABLE}' AND active GROUP BY name",
                    "JSON",
                )
            )
        )["data"]
        assert {row["name"]: int(row["r"]) for row in pstats} == {mig.PROJ_PROBES_NAME: 4652}

        hit_queries = {
            "ls_cand_weighted": sq.low_and_slow_candidates_sql(
                table=REQUEST_FACTS_V2_TABLE, has_url_is_probe=True, weight_counts=True
            ),
            "ls_cand_unweighted": sq.low_and_slow_candidates_sql(
                table=REQUEST_FACTS_V2_TABLE, has_url_is_probe=True, weight_counts=False
            ),
            "ls_cand_sampled": sq.low_and_slow_candidates_sql(
                table=REQUEST_FACTS_V2_TABLE, has_url_is_probe=True, weight_counts=True, row_sample_stride=4
            ),
            "ls_phase2_weighted": sq.low_and_slow_sql(
                ip_in, table=REQUEST_FACTS_V2_TABLE, has_url_is_probe=True, weight_counts=True
            ),
            "ls_phase2_unweighted": sq.low_and_slow_sql(
                ip_in, table=REQUEST_FACTS_V2_TABLE, has_url_is_probe=True, weight_counts=False
            ),
            "ls_base_fallback": sq._base_sql(
                sq.DETECTIONS["low_and_slow"],
                "low_and_slow",
                table=REQUEST_FACTS_V2_TABLE,
                has_url_is_probe=True,
                weight_counts=True,
            ),
            "npu_window": sq.new_probe_urls_window_sql(table=REQUEST_FACTS_V2_TABLE, has_url_is_probe=True),
            "npu_prior": sq.new_probe_urls_prior_sql(cand_urls, table=REQUEST_FACTS_V2_TABLE, has_url_is_probe=True),
        }
        for name, sql in hit_queries.items():
            plan = str(db.query(f"EXPLAIN projections=1 {sql}", "TabSeparated", params=params))
            assert "ReadFromMergeTree (proj_probes)" in plan, f"{name} missed proj_probes:\n{plan}"
            res_on = json.loads(str(db.query(f"{sql} SETTINGS optimize_use_projections=1", "JSON", params=params)))
            res_off = json.loads(str(db.query(f"{sql} SETTINGS optimize_use_projections=0", "JSON", params=params)))
            assert _norm_rows(res_on["data"]) == _norm_rows(res_off["data"]), f"{name} parity mismatch"
            assert int(res_on["statistics"]["rows_read"]) < int(res_off["statistics"]["rows_read"])

        ls_before_drop = json.loads(str(db.query(hit_queries["ls_cand_weighted"], "JSON", params=params)))["data"]
        assert ls_before_drop
        npu_prior_before_drop = json.loads(str(db.query(hit_queries["npu_prior"], "JSON", params=params)))["data"]
        assert npu_prior_before_drop

        npu_mixed_win = rollup.new_probe_urls_mixed_window_sql(
            sq.DETECTIONS["new_probe_urls"],
            "url_status",
            window_start=_WINDOW_START,
            window_end=_NOW,
            table=REQUEST_FACTS_V2_TABLE,
            has_url_is_probe=True,
            window_settled_hours=[(int(_WINDOW_START.timestamp()), int(_WINDOW_START.timestamp()) + 3600)],
            window_unsettled_spans=[(int(_WINDOW_START.timestamp()) + 3600, int(_NOW.timestamp()))],
        )
        raw_branch = npu_mixed_win.rsplit("UNION ALL ", 1)[1][:-1]
        plan_mixed = str(db.query(f"EXPLAIN projections=1 {raw_branch}", "TabSeparated", params=params))
        assert "ReadFromMergeTree (proj_probes)" in plan_mixed

        # Outer scan of new_probe_urls _base_sql omits url_is_probe = 1 and misses proj_probes until added.
        npu_base = (
            sq._base_sql(
                sq.DETECTIONS["new_probe_urls"],
                "new_probe_urls",
                table=REQUEST_FACTS_V2_TABLE,
                has_url_is_probe=True,
                weight_counts=True,
            )
            .replace("__W_SCALE__", "")
            .replace("__B_SCALE__", "")
            .replace("__W_SAMPLE__", "")
            .replace("__B_SAMPLE__", "")
        )
        plan_npu_orig = str(db.query(f"EXPLAIN projections=1 {npu_base}", "TabSeparated", params=params))
        assert "ReadFromMergeTree (proj_probes)" not in plan_npu_orig
        npu_base_with_probe = npu_base.replace(
            "PREWHERE url IN (SELECT url FROM probe_w_urls)",
            "PREWHERE url_is_probe = 1 AND url IN (SELECT url FROM probe_w_urls)",
        )
        plan_npu_fixed = str(db.query(f"EXPLAIN projections=1 {npu_base_with_probe}", "TabSeparated", params=params))
        assert "ReadFromMergeTree (proj_probes)" in plan_npu_fixed
        npu_on = json.loads(
            str(db.query(f"{npu_base_with_probe} SETTINGS optimize_use_projections=1", "JSON", params=params))
        )
        npu_off = json.loads(
            str(db.query(f"{npu_base_with_probe} SETTINGS optimize_use_projections=0", "JSON", params=params))
        )
        assert _norm_rows(npu_on["data"]) == _norm_rows(npu_off["data"])
        assert int(npu_on["statistics"]["rows_read"]) < int(npu_off["statistics"]["rows_read"])

        # Heavyweight DELETE mutation succeeds and keeps proj_probes consistent with the base table.
        db.query(
            f"ALTER TABLE {REQUEST_FACTS_V2_TABLE} DELETE "
            "WHERE event_timestamp >= toDateTime64('2026-12-29 12:00:00.000', 3, 'UTC') "
            "SETTINGS mutations_sync = 1"
        )
        del_on = int(
            json.loads(
                str(db.query(f"SELECT count() AS c FROM {REQUEST_FACTS_V2_TABLE} WHERE url_is_probe = 1", "JSON"))
            )["data"][0]["c"]
        )
        del_off = int(
            json.loads(
                str(
                    db.query(
                        f"SELECT count() AS c FROM {REQUEST_FACTS_V2_TABLE} WHERE url_is_probe = 1 "
                        "SETTINGS optimize_use_projections=0",
                        "JSON",
                    )
                )
            )["data"][0]["c"]
        )
        pstats_after = json.loads(
            str(
                db.query(
                    "SELECT name, sum(rows) AS r FROM system.projection_parts "
                    f"WHERE table = '{REQUEST_FACTS_V2_TABLE}' AND active GROUP BY name",
                    "JSON",
                )
            )
        )["data"]
        expected_after_del = sum(1 for n in range(200_000) if n % 43 == 0 and (n % (48 * 3600)) < 24 * 3600)
        assert del_on == del_off == expected_after_del
        assert {row["name"]: int(row["r"]) for row in pstats_after} == {mig.PROJ_PROBES_NAME: expected_after_del}

        # Dropping proj_probes falls back seamlessly with identical results.
        db.query(f"ALTER TABLE {REQUEST_FACTS_V2_TABLE} DROP PROJECTION {mig.PROJ_PROBES_NAME}")
        npu_prior_after_drop = json.loads(str(db.query(hit_queries["npu_prior"], "JSON", params=params)))["data"]
        assert _norm_rows(npu_prior_after_drop) == _norm_rows(npu_prior_before_drop)


def test_chdb_upgrade_and_partial_materialization_parity() -> None:
    with _isolated_chdb() as db:
        client = _ChdbClient(db)
        db.query(f"ALTER TABLE {REQUEST_FACTS_V2_TABLE} DROP PROJECTION {mig.PROJ_PROBES_NAME}")
        _seed_dataset(db, row_count=100_000)
        db.query(f"OPTIMIZE TABLE {REQUEST_FACTS_V2_TABLE} FINAL")

        assert mig.ensure_proj_probes_projection(client) is True
        assert mig.ensure_proj_probes_projection(client) is False

        # Newly inserted part has proj_probes while the older part does not yet.
        _seed_dataset(db, row_count=100_000)
        c_on = int(
            json.loads(
                str(db.query(f"SELECT count() AS c FROM {REQUEST_FACTS_V2_TABLE} WHERE url_is_probe = 1", "JSON"))
            )["data"][0]["c"]
        )
        c_off = int(
            json.loads(
                str(
                    db.query(
                        f"SELECT count() AS c FROM {REQUEST_FACTS_V2_TABLE} WHERE url_is_probe = 1 "
                        "SETTINGS optimize_use_projections=0",
                        "JSON",
                    )
                )
            )["data"][0]["c"]
        )
        assert c_on == c_off == 4652

        db.query(
            f"ALTER TABLE {REQUEST_FACTS_V2_TABLE} MATERIALIZE PROJECTION {mig.PROJ_PROBES_NAME} "
            "SETTINGS mutations_sync = 1"
        )
        pstats = json.loads(
            str(
                db.query(
                    "SELECT name, sum(rows) AS r FROM system.projection_parts "
                    f"WHERE table = '{REQUEST_FACTS_V2_TABLE}' AND active GROUP BY name",
                    "JSON",
                )
            )
        )["data"]
        assert {row["name"]: int(row["r"]) for row in pstats} == {mig.PROJ_PROBES_NAME: 4652}
