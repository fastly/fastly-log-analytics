"""Unit and real chDB tests for the compacted settled hourly insight rollup."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pytest

from backend.core.clickhouse.client import _BATCH_DERIVED_TABLES, ClickHouseClient
from backend.core.clickhouse.constants import (
    CLICKHOUSE_HIGH_SCALE_COLUMNS,
    CLICKHOUSE_HIGH_SCALE_TABLES,
    ClickHouseError,
)
from backend.high_scale.archive.clickhouse_batch import (
    ClickHouseBatchAdapter,
    HighScaleBatch,
    PreEncodedRequestFacts,
    prepare_schema_sql,
)
from backend.high_scale.insights import batches, evaluator, rollup_backfill, settled_rollup
from backend.high_scale.insights.rollup import (
    ROLLUP_BASE_TABLE,
    ROLLUP_DETECTIONS,
    ROLLUP_EFFECTIVE_COLUMNS,
    ROLLUP_INSERT_COLUMNS,
    ROLLUP_REPAIR_MARKER_TABLE,
    ROLLUP_REPAIR_TABLE,
    ROLLUP_SHAPES,
    ROLLUP_TABLE,
    SETTLED_ROLLUP_TABLE,
    rollup_base_sql,
    rollup_select_sql,
    scoped_effective_rollup_from_sql,
)
from backend.high_scale.insights.sql_queries import DETECTIONS
from tests.high_scale.conftest import clickhouse_single_node_ddl

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SCHEMA_FILE = SQL_ROOT / "request_schema.sql"
_SETTLED_TABLES = (
    SETTLED_ROLLUP_TABLE,
    settled_rollup.SETTLED_ROLLUP_MARKER_TABLE,
    settled_rollup.SETTLED_ROLLUP_DIRTY_TABLE,
)
_B_CLEAN = "00000000-0000-0000-0000-000000000101"
_B_REPAIRED = "00000000-0000-0000-0000-000000000102"
_B_TOMB = "00000000-0000-0000-0000-000000000103"
_B_SAMPLED = "00000000-0000-0000-0000-000000000104"
_B_PENDING = "00000000-0000-0000-0000-000000000105"
_B_OTHER_SVC = "00000000-0000-0000-0000-000000000106"
_B_H2 = "00000000-0000-0000-0000-000000000107"


@contextmanager
def _isolated_chdb(*, include_settled: bool = True) -> Iterator[tuple[Any, str]]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"r74_settled_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        for stmt in clickhouse_single_node_ddl():
            if not include_settled and any(name in stmt for name in _SETTLED_TABLES):
                continue
            db.query(stmt)
        try:
            yield db, db_name
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def _sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, datetime):
        dt = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
        return f"toDateTime64('{dt.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
    if isinstance(value, date):
        return f"'{value.isoformat()}'"
    escaped = str(value).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _bind_params(sql: str, params: dict[str, Any] | None) -> str:
    if not params:
        return sql

    def _replace(match: re.Match[str]) -> str:
        name = match.group(1)
        ch_type = match.group(2)
        if name not in params:
            return match.group(0)
        lit = _sql_literal(params[name])
        if ch_type.startswith("DateTime64"):
            return lit
        if ch_type == "UInt64":
            return f"toUInt64({lit})"
        if ch_type == "UUID":
            return f"toUUID({lit})"
        if ch_type == "Float64":
            return f"toFloat64({lit})"
        return lit

    return re.sub(r"\{([a-zA-Z0-9_]+):([^}]+)\}", _replace, sql)


class _ChdbClient:
    """Thin client adapter executing parameterized SQL and insert_rows against chDB."""

    def __init__(self, db: Any) -> None:
        self.db = db
        self.queries: list[str] = []
        self.settings_log: list[dict[str, str] | None] = []
        self.inserted: list[tuple[str, list[str], list[tuple[Any, ...]]]] = []
        self.on_before_verify_read: Any = None

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        self.queries.append(sql)
        self.settings_log.append(settings)
        if self.on_before_verify_read is not None and f"FROM {SETTLED_ROLLUP_TABLE}" in sql and "shape_rows" in sql:
            hook = self.on_before_verify_read
            self.on_before_verify_read = None
            hook()
        bound = _bind_params(sql, params)
        raw = self.db.query(bound, "JSONEachRow")
        text = raw.bytes().decode("utf-8").strip() if raw is not None else ""
        if not text:
            return []
        return [json.loads(line) for line in text.splitlines() if line]

    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
        if not rows:
            return 0
        self.inserted.append((table, list(columns), list(rows)))
        col_sql = ", ".join(columns)
        vals_sql = ", ".join("(" + ", ".join(_sql_literal(v) for v in row) + ")" for row in rows)
        self.db.query(f"INSERT INTO {table} ({col_sql}) VALUES {vals_sql}")
        return len(rows)


def _insert_publication(
    db: Any,
    batch_id: str,
    service_id: str,
    state: str = "visible",
    version: int = 1,
) -> None:
    db.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
        f"VALUES ('{batch_id}', '{service_id}', 'request', 1, 'd', 1, 1, 1, '{state}', {version})"
    )


def _insert_fact(
    db: Any,
    *,
    service_id: str,
    batch_id: str,
    ts: datetime,
    url: str,
    country: str = "US",
    cf: dict[str, str],
    pub_state: str = "visible",
    line_ordinal: int = 1,
) -> None:
    cf_literal = "{" + ", ".join(f"'{k}': '{v}'" for k, v in cf.items()) + "}"
    promoted_keys = [
        k
        for k in cf
        if k
        in {
            "status",
            "cache",
            "transport",
            "ost",
            "p_type",
            "method",
            "c_type",
            "c_speed",
            "city",
            "region",
            "asn",
            "ua",
            "referer",
            "waf_sig",
            "sample_prob",
        }
    ]
    promoted_cols = "".join(f", `_cf_{k}`" for k in promoted_keys)
    promoted_vals = "".join(f", '{cf[k]}'" for k in promoted_keys)
    ts_str = ts.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.000")
    db.query(
        "INSERT INTO request_facts "
        "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
        f"line_ordinal, transform_version, batch_id, publication_state, capture_v1, country, client_ip, url, custom_fields{promoted_cols}) "
        f"VALUES ('{service_id}', '{uuid4()}', '{ts_str}', '{ts_str}', 'k', 'v1', "
        f"{line_ordinal}, '1', '{batch_id}', '{pub_state}', 65535, '{country}', '1.2.3.4', '{url}', {cf_literal}{promoted_vals})"
    )


def _populate_rollup_from_facts(db: Any, service_id: str, hour: datetime, batch_id: str) -> None:
    end = hour + timedelta(hours=1)
    where = _bind_params(
        "service_id={service_id:String} AND event_timestamp >= {h_start:DateTime64(3)} "
        "AND event_timestamp < {h_end:DateTime64(3)} AND batch_id={batch_id:UUID}",
        {"service_id": service_id, "h_start": hour, "h_end": end, "batch_id": batch_id},
    )
    db.query(
        f"INSERT INTO {ROLLUP_BASE_TABLE} ({ROLLUP_INSERT_COLUMNS}) {rollup_select_sql(where, table='request_facts')}"
    )


def _seed_rich_hour(db: Any, service_id: str, hour: datetime) -> None:
    """Seed clean, repaired gen-1->gen-2 (duplicated), tombstoned, sampled, pending, and other-service data."""
    _insert_publication(db, _B_CLEAN, service_id, "visible", 1)
    _insert_publication(db, _B_REPAIRED, service_id, "visible", 1)
    _insert_publication(db, _B_TOMB, service_id, "pending", 1)
    _insert_publication(db, _B_TOMB, service_id, "pending", 2)
    _insert_publication(db, _B_SAMPLED, service_id, "visible", 1)
    _insert_publication(db, _B_OTHER_SVC, "other-svc", "visible", 1)

    cf_base = {
        "status": "200",
        "cache": "HIT",
        "transport": "quic",
        "ost": "200",
        "p_type": "",
        "method": "GET",
        "c_type": "wifi",
        "c_speed": "fast",
        "city": "Seattle",
        "region": "WA",
        "asn": "15169",
        "ua": "Mozilla/5.0",
        "referer": "https://ref.example",
        "waf_sig": "SQLI",
        "sample_prob": "1",
    }
    _insert_fact(
        db,
        service_id=service_id,
        batch_id=_B_CLEAN,
        ts=hour + timedelta(minutes=5),
        url="/clean",
        country="US",
        cf=cf_base,
        line_ordinal=1,
    )
    _insert_fact(
        db,
        service_id=service_id,
        batch_id=_B_CLEAN,
        ts=hour + timedelta(minutes=10),
        url="/clean",
        country="US",
        cf={**cf_base, "status": "502", "cache": "MISS", "city": "Portland", "region": "OR", "asn": "13335"},
        line_ordinal=2,
    )
    _insert_fact(
        db,
        service_id=service_id,
        batch_id=_B_REPAIRED,
        ts=hour + timedelta(minutes=15),
        url="/repaired",
        country="DE",
        cf={**cf_base, "status": "503", "cache": "PASS", "transport": "tcp", "ost": "503", "p_type": "hosting"},
        line_ordinal=3,
    )
    _insert_fact(
        db,
        service_id=service_id,
        batch_id=_B_SAMPLED,
        ts=hour + timedelta(minutes=20),
        url="/sampled",
        country="JP",
        cf={**cf_base, "status": "200", "cache": "HIT", "method": "POST", "sample_prob": "0.5"},
        line_ordinal=4,
    )
    _insert_fact(
        db,
        service_id="other-svc",
        batch_id=_B_OTHER_SVC,
        ts=hour + timedelta(minutes=25),
        url="/other",
        country="FR",
        cf=cf_base,
        line_ordinal=5,
    )

    _populate_rollup_from_facts(db, service_id, hour, _B_CLEAN)
    _populate_rollup_from_facts(db, service_id, hour, _B_SAMPLED)
    _populate_rollup_from_facts(db, "other-svc", hour, _B_OTHER_SVC)

    # Stale base rows for repaired + tombstoned batches to prove effective replacement and tombstoning.
    h_str = hour.strftime("%Y-%m-%d %H:%M:%S")
    for shape in ROLLUP_SHAPES:
        db.query(
            f"INSERT INTO {ROLLUP_BASE_TABLE} "
            "(service_id, bucket_start, shape, batch_id, publication_state, url, country, cf_status, request_count, row_count) VALUES "
            f"('{service_id}', '{h_str}', '{shape}', '{_B_REPAIRED}', 'visible', '/stale-repaired', 'ZZ', '500', 99.0, 99), "
            f"('{service_id}', '{h_str}', '{shape}', '{_B_TOMB}', 'visible', '/stale-tomb', 'ZZ', '404', 77.0, 77)"
        )

    # Repair gen 1 (superseded) and gen 2 (duplicated to verify FINAL dedup).
    end = hour + timedelta(hours=1)
    rep_where = _bind_params(
        "service_id={service_id:String} AND event_timestamp >= {h_start:DateTime64(3)} "
        "AND event_timestamp < {h_end:DateTime64(3)} AND batch_id={batch_id:UUID}",
        {"service_id": service_id, "h_start": hour, "h_end": end, "batch_id": _B_REPAIRED},
    )
    for shape in ROLLUP_SHAPES:
        db.query(
            f"INSERT INTO {ROLLUP_REPAIR_TABLE} "
            "(service_id, bucket_start, shape, batch_id, publication_state, url, country, cf_status, request_count, row_count, repair_generation, source_checksum) VALUES "
            f"('{service_id}', '{h_str}', '{shape}', '{_B_REPAIRED}', 'visible', '/gen1', 'XX', '500', 55.0, 55, 1, 'cs1'), "
            f"('{service_id}', '{h_str}', '{shape}', '{_B_TOMB}', 'visible', '/tomb-gen1', 'XX', '404', 88.0, 88, 1, 'cs1')"
        )
    insert_gen2 = (
        f"INSERT INTO {ROLLUP_REPAIR_TABLE} ({ROLLUP_INSERT_COLUMNS}, repair_generation, source_checksum) "
        f"SELECT *, toUInt64(2), 'cs2' FROM ({rollup_select_sql(rep_where, table='request_facts')})"
    )
    db.query(insert_gen2)
    db.query(insert_gen2)
    db.query(
        f"INSERT INTO {ROLLUP_REPAIR_MARKER_TABLE} "
        "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
        f"('{service_id}', '{h_str}', '{_B_REPAIRED}', 1, 'cs1', 10), "
        f"('{service_id}', '{h_str}', '{_B_REPAIRED}', 2, 'cs2', 20), "
        f"('{service_id}', '{h_str}', '{_B_TOMB}', 1, 'cs1', 10), "
        f"('{service_id}', '{h_str}', '{_B_TOMB}', 2, 'absent', 20)"
    )


def test_static_ddl_allowlist_and_prepare_schema_sql() -> None:
    text = _SCHEMA_FILE.read_text("utf-8")
    assert "ALTER TABLE" not in text
    for name in _SETTLED_TABLES:
        assert f"CREATE TABLE IF NOT EXISTS {name}" in text
        assert name in CLICKHOUSE_HIGH_SCALE_TABLES
    assert "batch_checksum" in CLICKHOUSE_HIGH_SCALE_COLUMNS
    for name in _SETTLED_TABLES:
        assert name not in _BATCH_DERIVED_TABLES["request_facts"]

    standalone = prepare_schema_sql(text, replicated=False)
    for name in _SETTLED_TABLES:
        assert f"/clickhouse/tables/{{shard}}/{name}" not in standalone
    assert "ENGINE = MergeTree()" in standalone
    assert "ENGINE = ReplacingMergeTree(generation)" in standalone
    assert "ENGINE = ReplacingMergeTree(dirty_at)" in standalone

    with _isolated_chdb() as (db, db_name):
        # Also verify prepare_schema_sql output executes cleanly on a fresh database.
        alt_db = f"{db_name}_prep"
        db.query(f"CREATE DATABASE {alt_db}")
        db.query(f"USE {alt_db}")
        cleaned = "\n".join(line for line in standalone.splitlines() if not line.lstrip().startswith("--"))
        for stmt in cleaned.split(";"):
            if stmt.strip():
                db.query(stmt.strip())
        cols = json.loads(
            str(
                db.query(
                    f"SELECT name FROM system.columns WHERE database = '{alt_db}' AND table = '{SETTLED_ROLLUP_TABLE}'",
                    "JSON",
                )
            )
        )["data"]
        col_names = [row["name"] for row in cols]
        assert "batch_id" not in col_names
        assert "publication_state" not in col_names
        assert "generation" in col_names
        assert col_names[-3:] == ["generation", "request_count", "row_count"]
        db.query(f"DROP DATABASE {alt_db}")


def test_compaction_parity_all_shapes_empty_hour_and_batch_geo() -> None:
    now = datetime(2026, 12, 27, 3, 30, tzinfo=UTC)
    h1 = datetime(2026, 12, 26, 22, 0, tzinfo=UTC)
    h_empty = datetime(2026, 12, 26, 23, 0, tzinfo=UTC)
    h2 = datetime(2026, 12, 27, 0, 0, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        _seed_rich_hour(db, "svc1", h1)
        client = _ChdbClient(db)

        res1 = settled_rollup.compact_settled_hour(client, "svc1", h1, now=now)
        assert res1.status == "compacted"
        assert res1.source_rows == 4
        assert res1.generation is not None and res1.generation > 0
        # Verify insert_deduplication_token was passed on the compaction INSERT.
        insert_idx = next(i for i, q in enumerate(client.queries) if f"INSERT INTO {SETTLED_ROLLUP_TABLE}" in q)
        assert client.settings_log[insert_idx] is not None
        assert "insert_deduplication_token" in client.settings_log[insert_idx]  # type: ignore[operator]

        # Re-running on an unchanged settled hour is a clean no-op.
        res1_again = settled_rollup.compact_settled_hour(client, "svc1", h1, now=now)
        assert res1_again.status == "clean"
        assert res1_again.generation == res1.generation

        # Empty closed hour compacts with source_rows=0, batch_checksum=0 and no row inserts.
        q_before = len(client.queries)
        res_empty = settled_rollup.compact_settled_hour(client, "svc1", h_empty, now=now)
        assert res_empty.status == "compacted"
        assert res_empty.source_rows == 0
        assert res_empty.batch_checksum == 0
        assert not any(f"INSERT INTO {SETTLED_ROLLUP_TABLE}" in q for q in client.queries[q_before:])

        # Second non-empty hour left unsettled to verify partial settled + unsettled UNION ALL parity.
        _insert_publication(db, _B_H2, "svc1", "visible", 1)
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=_B_H2,
            ts=h2 + timedelta(minutes=5),
            url="/unsettled",
            country="CA",
            cf={
                "status": "500",
                "cache": "MISS",
                "transport": "quic",
                "ost": "500",
                "p_type": "",
                "method": "GET",
                "c_type": "wifi",
                "c_speed": "fast",
                "city": "Toronto",
                "region": "ON",
                "asn": "577",
                "ua": "Agent/2",
                "referer": "",
                "waf_sig": "",
                "sample_prob": "1",
            },
        )
        _populate_rollup_from_facts(db, "svc1", h2, _B_H2)

        settled_map = settled_rollup.read_settled_hours(client, "svc1", h1, h2 + timedelta(hours=1))
        assert set(settled_map) == {int(h1.timestamp()), int(h_empty.timestamp())}

        # Verify parity against request_insight_hourly_v2_effective for all 8 shapes and all analyzer/nulls combos.
        dim_cols = tuple(c for c in ROLLUP_EFFECTIVE_COLUMNS if c not in {"batch_id", "publication_state"})
        key_cols = ", ".join(c for c in dim_cols if c not in {"request_count", "row_count"})
        eff_fence = (
            "service_id={service_id:String} AND publication_state='visible' AND batch_id IN "
            "(SELECT batch_id FROM high_scale_batch_publications WHERE service_id={service_id:String} "
            "AND domain='request' GROUP BY generation, batch_id "
            "HAVING argMax(publication_state, manifest_version) = 'visible')"
        )

        # 100% settled parity for [h1, h2)
        s_pairs_full, u_spans_full = settled_rollup.split_settled_spans(h1, h2, settled_map)
        assert u_spans_full == ()

        # Mixed settled + unsettled parity for [h1, h2 + 1h)
        s_pairs_mixed, u_spans_mixed = settled_rollup.split_settled_spans(h1, h2 + timedelta(hours=1), settled_map)
        assert u_spans_mixed == ((int(h2.timestamp()), int((h2 + timedelta(hours=1)).timestamp())),)

        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                for shape in ROLLUP_SHAPES:
                    for end_dt, s_pairs, u_spans in (
                        (h2, s_pairs_full, u_spans_full),
                        (h2 + timedelta(hours=1), s_pairs_mixed, u_spans_mixed),
                    ):
                        params = {"service_id": "svc1", "start": h1, "end": end_dt}
                        expected = client.execute(
                            f"SELECT {key_cols}, round(sum(request_count), 6) AS reqs, sum(row_count) AS rows "
                            f"FROM {ROLLUP_TABLE} "
                            f"WHERE {eff_fence} AND shape = '{shape}' "
                            "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
                            f"GROUP BY {key_cols} ORDER BY {key_cols}",
                            params,
                        )
                        scoped_from = scoped_effective_rollup_from_sql(
                            shape,
                            "start",
                            "end",
                            columns=dim_cols,
                            settled_hours=s_pairs,
                            unsettled_spans=u_spans,
                        )
                        actual = client.execute(
                            f"SELECT {key_cols}, round(sum(request_count), 6) AS reqs, sum(row_count) AS rows "
                            f"FROM {scoped_from} GROUP BY {key_cols} ORDER BY {key_cols}",
                            params,
                        )
                        assert actual == expected, (analyzer, nulls, shape, end_dt, actual, expected)
                        if end_dt == h2:
                            assert sum(float(r["reqs"]) for r in actual) == pytest.approx(5.0)
                            assert sum(int(r["rows"]) for r in actual) == 4
                            assert ROLLUP_BASE_TABLE not in scoped_from
                            assert f"{ROLLUP_REPAIR_TABLE} FINAL" not in scoped_from

                # Verify batch_geo SQL executes identically on settled-only and mixed spans.
                geo_params = {
                    "service_id": "svc1",
                    "baseline_start": h1,
                    "rollup_start": h1,
                    "rollup_end": h2,
                    "window_start": h2,
                    "window_end": h2 + timedelta(hours=1),
                    "baseline_hours": 2.0,
                    "window_hours": 1.0,
                }
                geo_expected_sql, _ = batches._build_geo(
                    {"new_country_traffic", "city_surges", "city_error_spikes", "new_city_traffic"},
                    present={"country", "city", "region", "status"},
                    rollup_span=(h1, h2),
                    filter_clause="",
                    baseline_hours=2.0,
                    window_hours=1.0,
                    baseline_start=h1,
                    window_start=h2,
                    window_end=h2 + timedelta(hours=1),
                )
                geo_settled_sql, _ = batches._build_geo(
                    {"new_country_traffic", "city_surges", "city_error_spikes", "new_city_traffic"},
                    present={"country", "city", "region", "status"},
                    rollup_span=(h1, h2),
                    filter_clause="",
                    baseline_hours=2.0,
                    window_hours=1.0,
                    baseline_start=h1,
                    window_start=h2,
                    window_end=h2 + timedelta(hours=1),
                    settled_hours=s_pairs_full,
                    unsettled_spans=u_spans_full,
                )
                assert ROLLUP_BASE_TABLE not in geo_settled_sql
                assert client.execute(geo_settled_sql, geo_params) == client.execute(geo_expected_sql, geo_params)

                # Verify standalone rollup_base_sql executes cleanly on 100% settled baseline.
                err_sql = rollup_base_sql(
                    DETECTIONS["error_spikes"],
                    "error_spikes",
                    ROLLUP_DETECTIONS["error_spikes"],
                    window_start=h2,
                    window_end=h2 + timedelta(hours=1),
                    settled_hours=s_pairs_full,
                    unsettled_spans=u_spans_full,
                )
                assert ROLLUP_BASE_TABLE not in err_sql
                assert f"{ROLLUP_REPAIR_TABLE} FINAL" not in err_sql
                client.execute(err_sql, geo_params)

        # Guard against requesting batch_id or publication_state from settled_v1.
        with pytest.raises(ValueError, match="batch_id"):
            scoped_effective_rollup_from_sql(
                "url_status",
                "start",
                "end",
                columns=("batch_id", "request_count"),
                settled_hours=s_pairs_full,
                unsettled_spans=u_spans_full,
            )


def test_invalidation_hooks_and_missing_table_rolling_deploy() -> None:
    now = datetime(2026, 12, 27, 3, 30, tzinfo=UTC)
    h1 = datetime(2026, 12, 26, 22, 0, tzinfo=UTC)
    h2 = datetime(2026, 12, 26, 23, 0, tzinfo=UTC)
    h3 = datetime(2026, 12, 27, 0, 0, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        for hr in (h1, h2, h3):
            _insert_publication(db, _B_CLEAN, "svc1", "visible", 1)
            _insert_fact(
                db,
                service_id="svc1",
                batch_id=_B_CLEAN,
                ts=hr + timedelta(minutes=5),
                url="/ok",
                cf={"status": "200", "sample_prob": "1"},
            )
            _populate_rollup_from_facts(db, "svc1", hr, _B_CLEAN)

        client = _ChdbClient(db)
        for hr in (h1, h2, h3):
            assert settled_rollup.compact_settled_hour(client, "svc1", hr, now=now).status == "compacted"
        assert set(settled_rollup.read_settled_hours(client, "svc1", h1, h3 + timedelta(hours=1))) == {
            int(h1.timestamp()),
            int(h2.timestamp()),
            int(h3.timestamp()),
        }

        # Hook 1a: ClickHouseBatchAdapter._prepare_batch_insert (row batch) wraps before_visible.
        adapter = ClickHouseBatchAdapter(client)  # type: ignore[arg-type]
        orig_called: list[str] = []
        row_batch = HighScaleBatch(
            batch_id="late-row-1",
            service_id="svc1",
            domain="request",
            generation="1",
            rows=(
                {
                    "event_id": "e1",
                    "timestamp": (h1 + timedelta(minutes=30)).isoformat(),
                    "source_object_key": "obj-1",
                    "source_object_version": "v1",
                    "line_ordinal": 1,
                    "transform_version": "1",
                    "url": "/late",
                    "country": "US",
                    "client_ip": "1.2.3.4",
                },
            ),
            before_visible=lambda: orig_called.append("row"),
        )
        with patch.object(adapter, "_direct_cf_columns_ready", return_value=False):
            prepared_row = adapter._prepare_batch_insert(row_batch, str(uuid4()))
        assert prepared_row.batch.before_visible is not None
        prepared_row.batch.before_visible()
        assert orig_called == ["row"]
        assert int(h1.timestamp()) not in settled_rollup.read_settled_hours(client, "svc1", h1, h3 + timedelta(hours=1))

        # Hook 1b: PreEncodedRequestFacts path marks every hour in [min_ts, max_ts] dirty.
        client.insert_rows = _ChdbClient.insert_rows.__get__(client, _ChdbClient)  # type: ignore[method-assign]
        client.insert_rowbinary = lambda *_a, **_kw: None  # type: ignore[attr-defined]
        pre = PreEncodedRequestFacts(
            rb_zstd_chunks=((b"x", 1),),
            digest="sha256:" + "0" * 64,
            row_count=1,
            min_ts=h2 + timedelta(minutes=1),
            max_ts=h2 + timedelta(minutes=59),
        )
        pre_batch = HighScaleBatch(
            batch_id="late-pre-1",
            service_id="svc1",
            domain="request",
            generation="1",
            rows=(),
            before_visible=lambda: orig_called.append("pre"),
        )
        with patch.object(adapter, "_direct_cf_columns_ready", return_value=True):
            prepared_pre = adapter._prepare_batch_insert(pre_batch, str(uuid4()), pre_encoded=pre)
        assert prepared_pre.batch.before_visible is not None
        prepared_pre.batch.before_visible()
        assert orig_called == ["row", "pre"]
        assert int(h2.timestamp()) not in settled_rollup.read_settled_hours(client, "svc1", h1, h3 + timedelta(hours=1))

        # Hook 2: delete_batch_rows for request_facts marks touched hours dirty before deleting.
        del_client = object.__new__(ClickHouseClient)
        del_events: list[str] = []

        def _fake_exec(sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "SELECT DISTINCT service_id" in sql:
                del_events.append("select_hours")
                return [{"service_id": "svc1", "hour": h3.isoformat()}]
            if sql.startswith("ALTER TABLE `request_facts` DELETE"):
                del_events.append("delete_facts")
            return []

        def _fake_insert_rows(table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
            del_events.append(f"insert_dirty:{table}")
            return client.insert_rows(table, columns, rows)

        del_client.execute = _fake_exec  # type: ignore[method-assign]
        del_client.insert_rows = _fake_insert_rows  # type: ignore[method-assign]
        del_client.delete_batch_rows("request_facts", _B_CLEAN)
        assert del_events[:3] == [
            "select_hours",
            f"insert_dirty:{settled_rollup.SETTLED_ROLLUP_DIRTY_TABLE}",
            "delete_facts",
        ]
        assert int(h3.timestamp()) not in settled_rollup.read_settled_hours(client, "svc1", h1, h3 + timedelta(hours=1))

        # Hook 2b: delete_batch_rows also triggers for request_facts_v2.
        v2_events: list[str] = []

        def _fake_v2_exec(sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "FROM request_facts_v2" in sql:
                v2_events.append("select_v2_hours")
                return [{"service_id": "svc1", "hour": h3.isoformat()}]
            return []

        del_client.execute = _fake_v2_exec  # type: ignore[method-assign]
        del_client.delete_batch_rows("request_facts_v2", _B_CLEAN)
        assert v2_events == ["select_v2_hours"]

        # Hook 3: apply_hour marks plan.hour dirty right after before_mutation() and before first repair INSERT.
        hook3_now = datetime.now(UTC)
        assert (
            settled_rollup.compact_settled_hour(client, "svc1", h3, now=hook3_now + timedelta(seconds=5)).status
            == "compacted"
        )
        order: list[str] = []
        orig_exec = client.execute
        orig_insert_rows = client.insert_rows

        def _tracked_exec(
            sql: str, params: dict[str, Any] | None = None, *, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            if sql.startswith(f"INSERT INTO {ROLLUP_REPAIR_TABLE}"):
                order.append("insert_repair")
            elif sql.startswith(f"INSERT INTO {ROLLUP_REPAIR_MARKER_TABLE}"):
                order.append("insert_marker")
            return orig_exec(sql, params, settings=settings)

        def _tracked_insert_rows(table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
            if table == settled_rollup.SETTLED_ROLLUP_DIRTY_TABLE:
                order.append("mark_dirty")
            return orig_insert_rows(table, columns, rows)

        client.execute = _tracked_exec  # type: ignore[method-assign]
        client.insert_rows = _tracked_insert_rows  # type: ignore[method-assign]
        plan = rollup_backfill.HourPlan(
            hour=h3,
            missing=[_B_CLEAN],
            source_checksums={_B_CLEAN: "cs-1"},
            raw_rows=1,
        )
        rollup_backfill.apply_hour(
            client,
            "svc1",
            plan,
            batch_size=10,
            repair_generation=10,
            before_mutation=lambda: order.append("before_mutation"),
            now=hook3_now + timedelta(seconds=10),
        )
        assert order[:3] == ["before_mutation", "mark_dirty", "insert_repair"]
        assert int(h3.timestamp()) not in settled_rollup.read_settled_hours(client, "svc1", h1, h3 + timedelta(hours=1))

        # Rolling-deploy safety: missing dirty table warns and returns [], while real errors propagate.
        class _MissingDirtyClient:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                return []

            def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
                raise ClickHouseError("UNKNOWN_TABLE", query_id="q1", status_code=404, ch_code=60)

        assert settled_rollup.mark_insight_hours_dirty(_MissingDirtyClient(), "svc1", [h1], now=now) == []

        class _BrokenDirtyClient:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                return []

            def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
                raise ClickHouseError("ACCESS_DENIED", query_id="q2", status_code=403, ch_code=497)

        with pytest.raises(ClickHouseError, match="ACCESS_DENIED"):
            settled_rollup.mark_insight_hours_dirty(_BrokenDirtyClient(), "svc1", [h1], now=now)


def test_concurrent_dirty_race_pins_generation_and_aborts_compaction() -> None:
    now = datetime(2026, 12, 27, 3, 30, tzinfo=UTC)
    h1 = datetime(2026, 12, 26, 22, 0, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        _insert_publication(db, _B_CLEAN, "svc1", "visible", 1)
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=_B_CLEAN,
            ts=h1 + timedelta(minutes=5),
            url="/pinned",
            cf={"status": "200", "sample_prob": "1"},
        )
        _populate_rollup_from_facts(db, "svc1", h1, _B_CLEAN)
        client = _ChdbClient(db)
        res = settled_rollup.compact_settled_hour(client, "svc1", h1, now=now)
        assert res.status == "compacted" and res.generation is not None

        # Snapshot settled hours BEFORE a concurrent dirty write lands.
        settled_map = settled_rollup.read_settled_hours(client, "svc1", h1, h1 + timedelta(hours=1))
        s_pairs, u_spans = settled_rollup.split_settled_spans(h1, h1 + timedelta(hours=1), settled_map)
        assert u_spans == ()

        # Concurrent dirty write arrives before the SELECT executes.
        settled_rollup.mark_insight_hours_dirty(client, "svc1", [h1], now=now + timedelta(seconds=1))
        assert settled_rollup.read_settled_hours(client, "svc1", h1, h1 + timedelta(hours=1)) == {}

        # Pinned (bucket_start, generation) query still returns the hour without silently dropping it.
        scoped_from = scoped_effective_rollup_from_sql(
            "url_status",
            "start",
            "end",
            columns=("url", "request_count"),
            settled_hours=s_pairs,
            unsettled_spans=u_spans,
        )
        rows = client.execute(
            f"SELECT url, request_count FROM {scoped_from}",
            {"service_id": "svc1", "start": h1, "end": h1 + timedelta(hours=1)},
        )
        assert rows == [{"url": "/pinned", "request_count": 1}]

        # Compaction aborts if a dirty write lands mid-compaction and does NOT advance marker generation.
        prev_marker = settled_rollup.get_settled_hour_marker(client, "svc1", h1)
        assert prev_marker is not None
        client.on_before_verify_read = lambda: settled_rollup.mark_insight_hours_dirty(
            client, "svc1", [h1], now=now + timedelta(seconds=20)
        )
        raced = settled_rollup.compact_settled_hour(client, "svc1", h1, now=now + timedelta(seconds=10))
        assert raced.status == "aborted_race"
        after_marker = settled_rollup.get_settled_hour_marker(client, "svc1", h1)
        assert after_marker == prev_marker

        # Re-compaction after race succeeds with newer generation and schedules async DELETE with gen - 600_000.
        later = now + timedelta(minutes=20)
        recomp = settled_rollup.compact_settled_hour(client, "svc1", h1, now=later)
        assert recomp.status == "compacted"
        assert recomp.generation is not None and recomp.generation > prev_marker.generation
        deletes = [q for q in client.queries if f"ALTER TABLE {SETTLED_ROLLUP_TABLE} DELETE" in q]
        assert len(deletes) == 1
        assert "SETTINGS mutations_sync=0" in deletes[0]
        idx = client.queries.index(deletes[0])
        assert idx >= 0


def test_explain_and_evaluator_skip_v2_and_repair_final_when_100pct_settled() -> None:
    now = datetime(2026, 12, 27, 3, 0, tzinfo=UTC)
    h1 = datetime(2026, 12, 26, 22, 0, tzinfo=UTC)
    h_empty = datetime(2026, 12, 26, 23, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 27, 0, 0, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        _insert_publication(db, _B_CLEAN, "svc1", "visible", 1)
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=_B_CLEAN,
            ts=h1 + timedelta(minutes=10),
            url="/api",
            cf={"status": "200", "cache": "HIT", "sample_prob": "1"},
        )
        _populate_rollup_from_facts(db, "svc1", h1, _B_CLEAN)
        client = _ChdbClient(db)
        assert settled_rollup.compact_settled_hour(client, "svc1", h1, now=now).status == "compacted"
        assert settled_rollup.compact_settled_hour(client, "svc1", h_empty, now=now).status == "compacted"

        settled_map = settled_rollup.read_settled_hours(client, "svc1", h1, w_start)
        s_pairs, u_spans = settled_rollup.split_settled_spans(h1, w_start, settled_map)
        assert u_spans == ()
        scoped = scoped_effective_rollup_from_sql(
            "url_status",
            "start",
            "end",
            columns=("bucket_start", "url", "cf_status", "request_count"),
            settled_hours=s_pairs,
            unsettled_spans=u_spans,
        )
        assert ROLLUP_BASE_TABLE not in scoped
        assert ROLLUP_REPAIR_TABLE not in scoped
        assert ROLLUP_REPAIR_MARKER_TABLE not in scoped
        plan_sql = _bind_params(
            f"EXPLAIN actions=1 SELECT url, sum(request_count) FROM {scoped} GROUP BY url",
            {"service_id": "svc1", "start": h1, "end": w_start},
        )
        plan = db.query(plan_sql, "TSV").bytes().decode("utf-8")
        assert SETTLED_ROLLUP_TABLE in plan
        assert ROLLUP_BASE_TABLE not in plan
        assert ROLLUP_REPAIR_TABLE not in plan
        assert "FINAL: 1" not in plan

        # Evaluator skips coverage_sql_for_spans and repair_marker_exists_sql when baseline hours are 100% settled.
        # Build matching history checksum from request_facts directly.
        hist_row = client.execute(
            "SELECT toUInt32(toUnixTimestamp(toStartOfHour(event_timestamp))) AS hour, "
            "sum(b_rows) AS rows, sum(cityHash64(batch_id) * b_rows) AS cs "
            "FROM (SELECT event_timestamp, batch_id, count() AS b_rows FROM request_facts "
            "WHERE service_id='svc1' AND event_timestamp >= {s:DateTime64(3)} AND event_timestamp < {e:DateTime64(3)} "
            "GROUP BY event_timestamp, batch_id) GROUP BY hour",
            {"s": h1, "e": w_start},
        )[0]
        seen_calls: list[tuple[str, dict[str, Any] | None]] = []

        class _EvalClient:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                seen_calls.append((sql, dict(params) if params is not None else None))
                if "insight:hour_requests" in sql:
                    return [{"hour": int(h1.timestamp()), "requests": 1}]
                if "insight:history" in sql:
                    return [
                        {
                            "earliest": h1.isoformat(),
                            "has_prior": 1,
                            "window_total": 10,
                            "min_sample_prob": 1.0,
                            "captured": 0xFFFFFFFF,
                            "hour_captured": [0xFFFFFFFF],
                            "window_captured": 0xFFFFFFFF,
                            "insight_mask": 0xFFFFFFFF,
                            "hour_masks": [0xFFFFFFFF],
                            "window_mask": 0xFFFFFFFF,
                            "window_invalid_status": 0,
                            "baseline_invalid_status": 0,
                            "hours": [int(h1.timestamp())],
                            "hour_rows": [int(hist_row["rows"])],
                            "hour_checksums": [str(hist_row["cs"])],
                            "hour_earliest": [h1.isoformat()],
                            "hour_totals": [1.0],
                            "hour_min_probs": [1.0],
                            "hour_invalid_status": [0],
                        }
                    ]
                if settled_rollup.SETTLED_ROLLUP_MARKER_TABLE in sql:
                    return client.execute(sql, params)
                return []

        from types import SimpleNamespace

        service = SimpleNamespace(service_id="svc1", client=_EvalClient())
        with (
            patch("backend.config.load_config", return_value={}),
            patch("backend.config.is_edge_only", return_value=True),
        ):
            evaluator._evaluate(
                service,  # type: ignore[arg-type]
                window_hours=1.0,
                baseline_hours=2.0,
                clamp_start=h1.isoformat(),
                clamp_end=(w_start + timedelta(hours=1)).isoformat(),
                mask_ips=False,
                filter_clause="",
                filter_params={},
                enabled_fields=frozenset({"timestamp", "url", "status", "cache"}),
                bypass_history_cache=True,
            )
        seen_sqls = [s for s, _ in seen_calls]
        assert not any("insight:rollup_coverage" in s for s in seen_sqls)
        baseline_marker_checks = [
            p for s, p in seen_calls if "insight:rollup_repair_markers" in s and p and p["min_span"] < w_start
        ]
        assert baseline_marker_checks == []
        rollup_queries = [s for s in seen_sqls if SETTLED_ROLLUP_TABLE in s and "SELECT" in s and "marker" not in s]
        assert rollup_queries
        assert all(ROLLUP_BASE_TABLE not in s and f"{ROLLUP_REPAIR_TABLE} FINAL" not in s for s in rollup_queries)


def test_read_settled_hours_fails_closed_when_tables_missing() -> None:
    h1 = datetime(2026, 12, 27, 10, 0, tzinfo=UTC)
    with _isolated_chdb(include_settled=False) as (db, _):
        client = _ChdbClient(db)
        assert settled_rollup.read_settled_hours(client, "svc1", h1, h1 + timedelta(hours=2)) == {}


def test_compact_guards_seal_hook_and_cli_dry_run_apply() -> None:
    now = datetime(2026, 12, 27, 3, 30, tzinfo=UTC)
    h1 = datetime(2026, 12, 26, 22, 0, tzinfo=UTC)
    open_h = datetime(2026, 12, 27, 2, 0, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        client = _ChdbClient(db)
        with pytest.raises(ValueError, match="skip_recent_hours"):
            settled_rollup.compact_settled_hour(client, "svc1", h1, now=now, skip_recent_hours=1)
        assert settled_rollup.compact_settled_hour(client, "svc1", open_h, now=now).status == "open"

        # Unpublished batch rejects compaction.
        _insert_publication(db, _B_PENDING, "svc1", "pending", 1)
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=_B_PENDING,
            ts=h1 + timedelta(minutes=1),
            url="/pend",
            cf={"status": "200", "sample_prob": "1"},
        )
        assert settled_rollup.compact_settled_hour(client, "svc1", h1, now=now).status == "unpublished"

        # Mismatched rollup (missing shapes) aborts compaction without writing marker.
        _insert_publication(db, _B_CLEAN, "svc1", "visible", 1)
        h_bad = datetime(2026, 12, 26, 21, 0, tzinfo=UTC)
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=_B_CLEAN,
            ts=h_bad + timedelta(minutes=1),
            url="/bad",
            cf={"status": "200", "sample_prob": "1"},
        )
        assert settled_rollup.compact_settled_hour(client, "svc1", h_bad, now=now).status == "aborted_mismatch"
        assert settled_rollup.get_settled_hour_marker(client, "svc1", h_bad) is None

        # Populate valid hour for backfill CLI dry-run + apply + seal_recent_hours.
        h_ok = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=_B_CLEAN,
            ts=h_ok + timedelta(minutes=1),
            url="/ok",
            cf={"status": "200", "sample_prob": "1"},
        )
        _populate_rollup_from_facts(db, "svc1", h_ok, _B_CLEAN)

        dry = settled_rollup.backfill_settled_service(client, "svc1", days=1, apply=False, now=now)
        assert h_ok in dry.stale
        assert settled_rollup.get_settled_hour_marker(client, "svc1", h_ok) is None

        # seal_recent_hours hook fails safe when compact_settled_hour raises and still returns SealReport.
        with patch.object(rollup_backfill, "compact_settled_hour", side_effect=RuntimeError("boom")):
            report_fail = rollup_backfill.seal_recent_hours(
                client,
                "svc1",
                days=1,
                skip_recent_hours=2,
                max_hours=0,
                max_settled_hours=2,
                now=now,
                repair_generation_factory=lambda: 1,
            )
            assert report_fail.settled_compacted == 0

        report_ok = rollup_backfill.seal_recent_hours(
            client,
            "svc1",
            days=1,
            skip_recent_hours=2,
            max_hours=0,
            max_settled_hours=4,
            now=now,
            repair_generation_factory=lambda: 1,
        )
        # 01:00, 00:00, and 23:00 are clean closed hours before hitting the unpublished 22:00 hour at max_hours=0.
        assert report_ok.settled_compacted == 3
        assert (
            settled_rollup.get_settled_hour_marker(client, "svc1", datetime(2026, 12, 27, 1, 0, tzinfo=UTC)) is not None
        )

        # Verify CLI dry-run + --apply compact h_ok cleanly while leaving unpublished/mismatched hours unmarked.
        with (
            patch("backend.core.clickhouse.get_clickhouse_client", return_value=client),
            patch.object(settled_rollup, "_now_utc", return_value=now),
        ):
            assert settled_rollup.main(["--service-id", "svc1", "--days", "1"]) == 0
            assert settled_rollup.get_settled_hour_marker(client, "svc1", h_ok) is None
            assert settled_rollup.main(["--service-id", "svc1", "--days", "1", "--apply"]) == 1
        assert settled_rollup.get_settled_hour_marker(client, "svc1", h_ok) is not None
        assert settled_rollup.get_settled_hour_marker(client, "svc1", h_bad) is None
        assert settled_rollup.get_settled_hour_marker(client, "svc1", h1) is None


def test_settled_hours_combined_with_mixed_unsettled_marker_split() -> None:
    now = datetime(2026, 12, 27, 5, 0, tzinfo=UTC)
    h0 = datetime(2026, 12, 26, 22, 0, tzinfo=UTC)  # settled + has repair marker
    h1 = datetime(2026, 12, 26, 23, 0, tzinfo=UTC)  # unsettled + clean
    h2 = datetime(2026, 12, 27, 0, 0, tzinfo=UTC)  # unsettled + repair marker
    w_start = datetime(2026, 12, 27, 1, 0, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        _seed_rich_hour(db, "svc1", h0)  # has repair markers
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=_B_CLEAN,
            ts=h1 + timedelta(minutes=10),
            url="/h1-clean",
            cf={"status": "200", "cache": "HIT", "sample_prob": "1"},
            line_ordinal=10,
        )
        _populate_rollup_from_facts(db, "svc1", h1, _B_CLEAN)
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=_B_CLEAN,
            ts=h2 + timedelta(minutes=10),
            url="/h2-repaired",
            cf={"status": "500", "cache": "MISS", "sample_prob": "1"},
            line_ordinal=11,
        )
        _populate_rollup_from_facts(db, "svc1", h2, _B_CLEAN)
        h2_str = h2.strftime("%Y-%m-%d %H:%M:%S")
        db.query(
            f"INSERT INTO {ROLLUP_REPAIR_MARKER_TABLE} "
            "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
            f"('svc1', '{h2_str}', '{_B_CLEAN}', 1, 'cs-h2', 100)"
        )
        end = h2 + timedelta(hours=1)
        rep_where = _bind_params(
            "service_id={service_id:String} AND event_timestamp >= {h_start:DateTime64(3)} "
            "AND event_timestamp < {h_end:DateTime64(3)} AND batch_id={batch_id:UUID}",
            {"service_id": "svc1", "h_start": h2, "h_end": end, "batch_id": _B_CLEAN},
        )
        db.query(
            f"INSERT INTO {ROLLUP_REPAIR_TABLE} ({ROLLUP_INSERT_COLUMNS}, repair_generation, source_checksum) "
            f"SELECT *, toUInt64(1), 'cs-h2' FROM ({rollup_select_sql(rep_where, table='request_facts')})"
        )

        client = _ChdbClient(db)
        assert settled_rollup.compact_settled_hour(client, "svc1", h0, now=now).status == "compacted"

        hist_rows = client.execute(
            "SELECT toUInt32(toUnixTimestamp(toStartOfHour(event_timestamp))) AS hour, "
            "sum(b_rows) AS rows, sum(cityHash64(batch_id) * b_rows) AS cs "
            "FROM (SELECT toStartOfHour(event_timestamp) AS event_timestamp, batch_id, count() AS b_rows "
            "FROM request_facts WHERE service_id='svc1' AND publication_state='visible' "
            "AND event_timestamp >= {s:DateTime64(3)} AND event_timestamp < {e:DateTime64(3)} "
            "GROUP BY event_timestamp, batch_id) GROUP BY hour ORDER BY hour",
            {"s": h0, "e": w_start},
        )
        hours = [int(r["hour"]) for r in hist_rows]
        hour_rows = [int(r["rows"]) for r in hist_rows]
        hour_cs = [str(r["cs"]) for r in hist_rows]
        assert hours == [int(h0.timestamp()), int(h1.timestamp()), int(h2.timestamp())]

        seen_calls: list[tuple[str, dict[str, Any] | None]] = []

        class _EvalClient:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                seen_calls.append((sql, dict(params) if params is not None else None))
                if "insight:hour_requests" in sql:
                    return [{"hour": h, "requests": r} for h, r in zip(hours, hour_rows, strict=True)]
                if "insight:history" in sql:
                    return [
                        {
                            "earliest": h0.isoformat(),
                            "has_prior": 1,
                            "window_total": 10,
                            "min_sample_prob": 1.0,
                            "captured": 0xFFFFFFFF,
                            "hour_captured": [0xFFFFFFFF] * len(hours),
                            "window_captured": 0xFFFFFFFF,
                            "insight_mask": 0xFFFFFFFF,
                            "hour_masks": [0xFFFFFFFF] * len(hours),
                            "window_mask": 0xFFFFFFFF,
                            "window_invalid_status": 0,
                            "baseline_invalid_status": 0,
                            "hours": hours,
                            "hour_rows": hour_rows,
                            "hour_checksums": hour_cs,
                            "hour_earliest": [h0.isoformat(), h1.isoformat(), h2.isoformat()],
                            "hour_totals": [float(r) for r in hour_rows],
                            "hour_min_probs": [1.0] * len(hours),
                            "hour_invalid_status": [0] * len(hours),
                        }
                    ]
                if (
                    settled_rollup.SETTLED_ROLLUP_MARKER_TABLE in sql
                    or "/* insight:rollup_repair_markers */" in sql
                    or "/* insight:rollup_coverage */" in sql
                ):
                    return client.execute(sql, params)
                if "/* insight:error_spikes_window */" in sql or "/* insight:error_spikes_window_qual */" in sql:
                    return [{"url": "/err"}]
                return []

        from types import SimpleNamespace

        service = SimpleNamespace(service_id="svc1", client=_EvalClient())
        try:
            with (
                patch("backend.config.load_config", return_value={}),
                patch("backend.config.is_edge_only", return_value=True),
            ):
                evaluator._evaluate(
                    service,  # type: ignore[arg-type]
                    window_hours=1.0,
                    baseline_hours=3.0,
                    clamp_start=h0.isoformat(),
                    clamp_end=(w_start + timedelta(hours=1)).isoformat(),
                    mask_ips=False,
                    filter_clause="",
                    filter_params={},
                    enabled_fields=frozenset({"timestamp", "url", "status", "cache"}),
                    bypass_history_cache=True,
                )
        finally:
            evaluator._INSIGHTS_HISTORY_CACHE.clear()
            evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
            evaluator._INSIGHTS_COVERAGE_CACHE.clear()
            evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()

        marker_sql, marker_params = next(
            (s, p) for s, p in seen_calls if "/* insight:rollup_repair_markers */" in s and p is not None
        )
        assert "SELECT DISTINCT toUInt32(toUnixTimestamp(bucket_start)) AS hour" in marker_sql
        assert (marker_params["min_span"], marker_params["max_span"]) == (h1, w_start)
        assert f"toDateTime({int(h0.timestamp())}, 'UTC')" not in marker_sql

        cov_calls = [(s, p) for s, p in seen_calls if "/* insight:rollup_coverage */" in s and p is not None]
        assert len(cov_calls) == 2
        clean_sql, clean_p = next((s, p) for s, p in cov_calls if "latest_markers" not in s)
        marked_sql, marked_p = next((s, p) for s, p in cov_calls if "WITH latest_markers AS (" in s)
        assert f"FROM {ROLLUP_BASE_TABLE} PREWHERE " in clean_sql
        assert "repair FINAL" not in clean_sql
        assert (clean_p["coverage_start"], clean_p["coverage_end"]) == (h1, h2)
        assert f"FROM {ROLLUP_REPAIR_TABLE} FINAL PREWHERE " in marked_sql
        assert (marked_p["coverage_start"], marked_p["coverage_end"]) == (h2, w_start)

        err_params = next(p for s, p in seen_calls if "/* insight:error_spikes */" in s and p is not None)
        assert (err_params["rollup_start"], err_params["rollup_end"]) == (h0, w_start)


def test_sweep_dirty_settled_hours_compacts_over_24h_oldest_first_without_starvation(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import logging

    monkeypatch.setattr(settled_rollup, "_SWEEP_RETRY_AFTER", {})
    now = datetime(2026, 12, 31, 10, 30, tzinfo=UTC)
    h_old_unpub = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    h_old_rep_only = datetime(2026, 12, 27, 10, 0, tzinfo=UTC)
    h_mid_dirty = datetime(2026, 12, 28, 10, 0, tzinfo=UTC)
    h_clean = datetime(2026, 12, 29, 10, 0, tzinfo=UTC)
    h_new_missing = datetime(2026, 12, 30, 8, 0, tzinfo=UTC)
    h_open = datetime(2026, 12, 31, 9, 0, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        _insert_publication(db, _B_CLEAN, "svc1", "visible", 1)
        _insert_publication(db, _B_PENDING, "svc1", "pending", 1)
        client = _ChdbClient(db)

        for hr, url in (
            (h_old_rep_only, "/rep-only"),
            (h_mid_dirty, "/mid-dirty"),
            (h_clean, "/clean"),
            (h_new_missing, "/new-missing"),
            (h_open, "/open"),
        ):
            _insert_fact(
                db,
                service_id="svc1",
                batch_id=_B_CLEAN,
                ts=hr + timedelta(minutes=5),
                url=url,
                cf={"status": "200", "sample_prob": "1"},
            )
            _populate_rollup_from_facts(db, "svc1", hr, _B_CLEAN)

        _insert_fact(
            db,
            service_id="svc1",
            batch_id=_B_PENDING,
            ts=h_old_unpub + timedelta(minutes=5),
            url="/unpub",
            cf={"status": "200", "sample_prob": "1"},
        )
        settled_rollup.mark_insight_hours_dirty(client, "svc1", [h_old_unpub, h_new_missing, h_open], now=now)

        for hr in (h_old_rep_only, h_clean):
            hr_str = hr.strftime("%Y-%m-%d %H:%M:%S")
            end = hr + timedelta(hours=1)
            rep_where = _bind_params(
                "service_id={service_id:String} AND event_timestamp >= {h_start:DateTime64(3)} "
                "AND event_timestamp < {h_end:DateTime64(3)} AND batch_id={batch_id:UUID}",
                {"service_id": "svc1", "h_start": hr, "h_end": end, "batch_id": _B_CLEAN},
            )
            db.query(
                f"INSERT INTO {ROLLUP_REPAIR_TABLE} ({ROLLUP_INSERT_COLUMNS}, repair_generation, source_checksum) "
                f"SELECT *, toUInt64(1), 'cs1' FROM ({rollup_select_sql(rep_where, table='request_facts')})"
            )
            db.query(
                f"INSERT INTO {ROLLUP_REPAIR_MARKER_TABLE} "
                "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
                f"('svc1', '{hr_str}', '{_B_CLEAN}', 1, 'cs1', 10)"
            )

        assert settled_rollup.compact_settled_hour(client, "svc1", h_clean, now=now - timedelta(hours=1)).status == (
            "compacted"
        )
        mid_initial = settled_rollup.compact_settled_hour(client, "svc1", h_mid_dirty, now=now - timedelta(hours=2))
        assert mid_initial.status == "compacted" and mid_initial.generation is not None
        settled_rollup.mark_insight_hours_dirty(client, "svc1", [h_mid_dirty], now=now)

        # Verify candidate discovery across analyzer and join_use_nulls combinations.
        expected_backlog = [h_old_unpub, h_old_rep_only, h_mid_dirty, h_new_missing]
        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                assert (
                    settled_rollup.list_dirty_or_missing_settled_hours(client, "svc1", now=now) == expected_backlog
                ), (analyzer, nulls)

        # Tick 1: oldest unpublished hour enters cooldown without blowing max_hours; next oldest compacts.
        with caplog.at_level(logging.WARNING, logger="backend.high_scale.insights.settled_rollup"):
            r1 = settled_rollup.sweep_dirty_settled_hours(client, "svc1", max_hours=2, now=now)
        assert r1 == settled_rollup.SettledSweepReport(
            service_id="svc1",
            backlog=4,
            attempted=2,
            compacted=1,
            clean=0,
            unpublished=1,
            aborted=0,
            failed=0,
            cooldown_skipped=0,
        )
        assert settled_rollup.get_settled_hour_marker(client, "svc1", h_old_unpub) is None
        assert settled_rollup.get_settled_hour_marker(client, "svc1", h_old_rep_only) is not None
        assert any("unpublished" in rec.getMessage() for rec in caplog.records)
        # Compaction SQL must scope v2_repair publication fence instead of hoisting an unscoped fence over UNION ALL.
        compact_insert = next(q for q in client.queries if f"INSERT INTO {SETTLED_ROLLUP_TABLE}" in q)
        assert "AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY" in compact_insert

        # Tick 2 inside cooldown skips h_old_unpub and compacts the remaining 2 >24h hours.
        r2 = settled_rollup.sweep_dirty_settled_hours(client, "svc1", max_hours=2, now=now + timedelta(seconds=60))
        assert r2 == settled_rollup.SettledSweepReport(
            service_id="svc1",
            backlog=3,
            attempted=2,
            compacted=2,
            clean=0,
            unpublished=0,
            aborted=0,
            failed=0,
            cooldown_skipped=1,
        )
        mid_after = settled_rollup.get_settled_hour_marker(client, "svc1", h_mid_dirty)
        assert mid_after is not None and mid_after.generation > mid_initial.generation
        assert settled_rollup.get_settled_hour_marker(client, "svc1", h_new_missing) is not None
        assert settled_rollup.get_settled_hour_marker(client, "svc1", h_open) is None

        # Tick 3 inside cooldown does zero compaction attempts.
        r3 = settled_rollup.sweep_dirty_settled_hours(client, "svc1", max_hours=2, now=now + timedelta(seconds=120))
        assert r3 == settled_rollup.SettledSweepReport(
            service_id="svc1",
            backlog=1,
            attempted=0,
            compacted=0,
            clean=0,
            unpublished=0,
            aborted=0,
            failed=0,
            cooldown_skipped=1,
        )

        # Tick 4 past cooldown retries the stuck unpublished hour and compacts h_open once it closes.
        r4 = settled_rollup.sweep_dirty_settled_hours(client, "svc1", max_hours=2, now=now + timedelta(seconds=3601))
        assert (
            r4.backlog == 2
            and r4.attempted == 2
            and r4.compacted == 1
            and r4.unpublished == 1
            and r4.cooldown_skipped == 0
        )
        assert settled_rollup.get_settled_hour_marker(client, "svc1", h_open) is not None


def test_sweep_missing_tables_failure_cooldown_and_seal_logs_non_clean_statuses(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import logging

    monkeypatch.setattr(settled_rollup, "_SWEEP_RETRY_AFTER", {})
    now = datetime(2026, 12, 31, 10, 30, tzinfo=UTC)
    h1 = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    h2 = datetime(2026, 12, 27, 10, 0, tzinfo=UTC)
    h3 = datetime(2026, 12, 28, 10, 0, tzinfo=UTC)

    class _MissingClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            raise ClickHouseError("UNKNOWN_TABLE", query_id="q1", status_code=404, ch_code=60)

        def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
            return 0

    assert settled_rollup.sweep_dirty_settled_hours(_MissingClient(), "svc1", now=now) == (
        settled_rollup.SettledSweepReport(service_id="svc1")
    )

    class _CandidateClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            return [{"hour": int(h1.timestamp())}, {"hour": int(h2.timestamp())}]

        def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
            return 0

    def _fake_compact(_client: Any, _sid: str, hour: datetime, **_kw: Any) -> settled_rollup.CompactHourResult:
        if hour == h1:
            raise RuntimeError("transient ch timeout")
        return settled_rollup.CompactHourResult(hour, "aborted_mismatch", 1)

    with (
        patch.object(settled_rollup, "compact_settled_hour", side_effect=_fake_compact),
        caplog.at_level(logging.WARNING, logger="backend.high_scale.insights.settled_rollup"),
    ):
        report = settled_rollup.sweep_dirty_settled_hours(_CandidateClient(), "svc1", max_hours=2, now=now)
        assert report == settled_rollup.SettledSweepReport(
            service_id="svc1",
            backlog=2,
            attempted=2,
            compacted=0,
            clean=0,
            unpublished=0,
            aborted=1,
            failed=1,
            cooldown_skipped=0,
        )
        # Both failing and aborted hours are put on cooldown.
        report2 = settled_rollup.sweep_dirty_settled_hours(
            _CandidateClient(), "svc1", max_hours=2, now=now + timedelta(seconds=30)
        )
        assert report2.cooldown_skipped == 2 and report2.attempted == 0

    statuses = iter(
        [
            settled_rollup.CompactHourResult(h1, "unpublished"),
            settled_rollup.CompactHourResult(h2, "aborted_mismatch", 2),
            settled_rollup.CompactHourResult(h3, "aborted_race", 3),
        ]
    )

    class _SealClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            return []

        def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
            return 0

    caplog.clear()
    with (
        patch.object(rollup_backfill, "_clean_sealed_hours", return_value=set()),
        patch.object(
            rollup_backfill,
            "plan_hours",
            return_value=[rollup_backfill.HourPlan(hour=h) for h in (h1, h2, h3)],
        ),
        patch.object(rollup_backfill, "compact_settled_hour", side_effect=lambda *_a, **_kw: next(statuses)),
        caplog.at_level(logging.WARNING, logger="backend.high_scale.insights.rollup_backfill"),
    ):
        rep = rollup_backfill.seal_recent_hours(
            _SealClient(),
            "svc1",
            days=1,
            skip_recent_hours=2,
            max_hours=0,
            max_settled_hours=4,
            now=now,
            repair_generation_factory=lambda: 1,
        )
    assert rep.settled_compacted == 0
    msgs = [rec.getMessage() for rec in caplog.records]
    for status in ("unpublished", "aborted_mismatch", "aborted_race"):
        assert any(status in msg for msg in msgs), (status, msgs)


@pytest.mark.parametrize("analyzer", [0, 1])
def test_compact_excludes_pg_superseded_batches_from_gate_but_not_settled_rows(
    monkeypatch: pytest.MonkeyPatch, analyzer: int
) -> None:
    from backend.core.clickhouse.params import _parameter

    monkeypatch.setattr(settled_rollup, "_SWEEP_RETRY_AFTER", {})
    now = datetime(2026, 12, 31, 10, 30, tzinfo=UTC)
    h_superseded = datetime(2026, 12, 28, 6, 0, tzinfo=UTC)
    h_active_pending = datetime(2026, 12, 29, 6, 0, tzinfo=UTC)
    h_superseded_only = datetime(2026, 12, 30, 0, 0, tzinfo=UTC)
    b_superseded = "00000000-0000-0000-0000-000000000201"
    b_active_pending = "00000000-0000-0000-0000-000000000202"
    b_superseded_only = "00000000-0000-0000-0000-000000000203"

    class _FallbackChdbClient(_ChdbClient):
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            # Assert every query stays safely under ClickHouse max_query_size and uses scalar params accepted by ClickHouseClient.
            assert len(sql.encode("utf-8")) < 8192
            for value in (params or {}).values():
                _parameter(value)
            return super().execute(sql, params, settings=settings)

        def unpublished_batch_clause(self, _service_id: str, _domain: str, _domain_param: str) -> str | None:
            # Simulate >250 pending IDs forcing the NOT (visible_publication_fence_sql(...)) fallback.
            return None

    with _isolated_chdb() as (db, _):
        db.query(f"SET enable_analyzer = {analyzer}")
        client = _FallbackChdbClient(db)
        _insert_publication(db, _B_CLEAN, "svc1", "visible", 1)
        _insert_publication(db, b_superseded, "svc1", "pending", 1)
        _insert_publication(db, b_active_pending, "svc1", "pending", 1)
        _insert_publication(db, b_superseded_only, "svc1", "pending", 1)

        # Hour 1: visible batch + PG-superseded batch present in both request_facts and v2_repair.
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=_B_CLEAN,
            ts=h_superseded + timedelta(minutes=5),
            url="/visible-ok",
            cf={"status": "200", "sample_prob": "1"},
            line_ordinal=1,
        )
        _populate_rollup_from_facts(db, "svc1", h_superseded, _B_CLEAN)
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=b_superseded,
            ts=h_superseded + timedelta(minutes=10),
            url="/superseded-must-not-appear",
            cf={"status": "500", "sample_prob": "1"},
            pub_state="pending",
            line_ordinal=2,
        )
        h_sup_str = h_superseded.strftime("%Y-%m-%d %H:%M:%S")
        for shape in ROLLUP_SHAPES:
            db.query(
                f"INSERT INTO {ROLLUP_REPAIR_TABLE} "
                "(service_id, bucket_start, shape, batch_id, publication_state, url, country, cf_status, request_count, row_count, repair_generation, source_checksum) VALUES "
                f"('svc1', '{h_sup_str}', '{shape}', '{b_superseded}', 'visible', '/superseded-repair', 'ZZ', '500', 42.0, 42, 1, 'cs-sup')"
            )
        db.query(
            f"INSERT INTO {ROLLUP_REPAIR_MARKER_TABLE} "
            "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
            f"('svc1', '{h_sup_str}', '{b_superseded}', 1, 'cs-sup', 10)"
        )

        # Hour 2: genuinely PG-pending batch (not retired) must stay blocked.
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=b_active_pending,
            ts=h_active_pending + timedelta(minutes=5),
            url="/active-pending",
            cf={"status": "200", "sample_prob": "1"},
            pub_state="pending",
            line_ordinal=1,
        )

        # Hour 3: only PG-superseded batch -> compacts with source_rows=0 and folds zero rows.
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=b_superseded_only,
            ts=h_superseded_only + timedelta(minutes=5),
            url="/superseded-only",
            cf={"status": "502", "sample_prob": "1"},
            pub_state="pending",
            line_ordinal=1,
        )
        settled_rollup.mark_insight_hours_dirty(
            client, "svc1", [h_superseded, h_active_pending, h_superseded_only], now=now
        )

        # Fail-closed when retired_batch_uuids is unavailable (None with PG down or empty DSN).
        monkeypatch.delenv("METADATA_DSN", raising=False)
        assert settled_rollup.compact_settled_hour(client, "svc1", h_superseded, now=now).status == "unpublished"
        assert settled_rollup.get_settled_hour_marker(client, "svc1", h_superseded) is None

        # PG lookup failure also fails closed to empty set (unpublished).
        load_calls: list[datetime] = []

        def _failing_load(_sid: str, _domain: str, *, since: datetime) -> frozenset[str]:
            load_calls.append(since)
            return frozenset()

        monkeypatch.setattr(settled_rollup, "_load_retired_batch_uuids", _failing_load)
        assert settled_rollup.compact_settled_hour(client, "svc1", h_superseded, now=now).status == "unpublished"
        assert load_calls == [h_superseded]

        # Sweep loads retired_batch_uuids once with min(eligible_batch) and compacts only superseded hours.
        retired = frozenset({b_superseded, b_superseded_only})
        sweep_loads: list[datetime] = []

        def _ok_load(_sid: str, _domain: str, *, since: datetime) -> frozenset[str]:
            sweep_loads.append(since)
            return retired

        monkeypatch.setattr(settled_rollup, "_load_retired_batch_uuids", _ok_load)
        report = settled_rollup.sweep_dirty_settled_hours(client, "svc1", max_hours=4, now=now)
        assert sweep_loads == [h_superseded]
        assert report == settled_rollup.SettledSweepReport(
            service_id="svc1",
            backlog=3,
            attempted=3,
            compacted=2,
            clean=0,
            unpublished=1,
            aborted=0,
            failed=0,
            cooldown_skipped=0,
        )

        # Superseded rows from neither request_facts nor v2_repair entered settled_v1.
        marker1 = settled_rollup.get_settled_hour_marker(client, "svc1", h_superseded)
        assert marker1 is not None and marker1.source_rows == 1
        settled_rows = client.execute(
            f"SELECT shape, url, request_count, row_count FROM {SETTLED_ROLLUP_TABLE} "
            "WHERE service_id={service_id:String} AND bucket_start=toDateTime({h:DateTime64(3, 'UTC')}) "
            "AND generation={gen:UInt64}",
            {"service_id": "svc1", "h": h_superseded, "gen": marker1.generation},
        )
        assert len(settled_rows) == len(ROLLUP_SHAPES)
        for row in settled_rows:
            assert row["row_count"] == 1
            assert row["request_count"] == pytest.approx(1.0)
            assert "superseded" not in str(row["url"])

        assert settled_rollup.get_settled_hour_marker(client, "svc1", h_active_pending) is None

        marker3 = settled_rollup.get_settled_hour_marker(client, "svc1", h_superseded_only)
        assert marker3 is not None and marker3.source_rows == 0
        settled_only_rows = client.execute(
            f"SELECT count() AS cnt FROM {SETTLED_ROLLUP_TABLE} "
            "WHERE service_id={service_id:String} AND bucket_start=toDateTime({h:DateTime64(3, 'UTC')})",
            {"service_id": "svc1", "h": h_superseded_only},
        )
        assert int(settled_only_rows[0]["cnt"]) == 0

        # Next sweep while h_active_pending is on cooldown skips Postgres lookup completely.
        sweep_loads.clear()
        cooldown_report = settled_rollup.sweep_dirty_settled_hours(
            client, "svc1", max_hours=4, now=now + timedelta(seconds=30)
        )
        assert sweep_loads == []
        assert cooldown_report.cooldown_skipped == 1 and cooldown_report.attempted == 0


@pytest.mark.parametrize("analyzer", [0, 1])
def test_large_retired_batch_set_handles_overflow_without_array_uuid_params(analyzer: int) -> None:
    from backend.core.clickhouse.params import _parameter

    now = datetime(2026, 12, 31, 10, 30, tzinfo=UTC)
    h_all_retired = datetime(2026, 12, 30, 0, 0, tzinfo=UTC)
    h_has_active = datetime(2026, 12, 30, 1, 0, tzinfo=UTC)
    retired_uuids = [f"00000000-0000-5000-8000-{i:012x}" for i in range(3200)]
    retired_set = frozenset(retired_uuids)
    active_uuid = "00000000-0000-5000-9000-000000000001"
    hour_batches = retired_uuids[:250]

    class _StrictScalarChdbClient(_ChdbClient):
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            assert "Array(UUID)" not in sql
            assert len(sql.encode("utf-8")) < 4096
            for value in (params or {}).values():
                _parameter(value)
            return super().execute(sql, params, settings=settings)

        def unpublished_batch_clause(self, _service_id: str, _domain: str, _domain_param: str) -> str | None:
            return None

    def _bulk_insert_pending(db: Any, hour: datetime, batch_ids: list[str]) -> None:
        ts_str = (hour + timedelta(minutes=1)).strftime("%Y-%m-%d %H:%M:%S.000")
        pub_vals = ", ".join(f"('{bid}', 'svc1', 'request', 1, 'd', 1, 1, 1, 'pending', 1)" for bid in batch_ids)
        db.query(
            "INSERT INTO high_scale_batch_publications "
            "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
            f"VALUES {pub_vals}"
        )
        fact_vals = ", ".join(
            f"('svc1', '{uuid4()}', '{ts_str}', '{ts_str}', 'k', 'v1', {idx}, '1', '{bid}', 'pending', 65535, 'US', '1.2.3.4', '/sup', {{'status': '200'}})"
            for idx, bid in enumerate(batch_ids, start=1)
        )
        db.query(
            "INSERT INTO request_facts "
            "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
            "line_ordinal, transform_version, batch_id, publication_state, capture_v1, country, client_ip, url, custom_fields) "
            f"VALUES {fact_vals}"
        )

    with _isolated_chdb() as (db, _):
        db.query(f"SET enable_analyzer = {analyzer}")
        client = _StrictScalarChdbClient(db)
        _insert_publication(db, _B_CLEAN, "svc1", "visible", 1)
        _insert_fact(
            db,
            service_id="svc1",
            batch_id=_B_CLEAN,
            ts=h_all_retired + timedelta(minutes=5),
            url="/visible",
            cf={"status": "200", "sample_prob": "1"},
            line_ordinal=500,
        )
        _populate_rollup_from_facts(db, "svc1", h_all_retired, _B_CLEAN)
        _bulk_insert_pending(db, h_all_retired, hour_batches)

        res_ok = settled_rollup.compact_settled_hour(
            client, "svc1", h_all_retired, now=now, retired_batch_uuids=retired_set
        )
        assert res_ok.status == "compacted"
        assert res_ok.source_rows == 1
        assert any("LIMIT 3201" in q for q in client.queries)

        # Adding one active non-retired batch beyond the 200-row first page still blocks compaction.
        _bulk_insert_pending(db, h_has_active, [*hour_batches, active_uuid])
        res_blocked = settled_rollup.compact_settled_hour(
            client, "svc1", h_has_active, now=now, retired_batch_uuids=retired_set
        )
        assert res_blocked.status == "unpublished"
        assert settled_rollup.get_settled_hour_marker(client, "svc1", h_has_active) is None

        # Failing closed when the scan reaches _UNPUBLISHED_FULL_SCAN_LIMIT.
        with patch.object(settled_rollup, "_UNPUBLISHED_FULL_SCAN_LIMIT", 200):
            assert (
                settled_rollup.has_unpublished_batch_in_hour(
                    client, "svc1", h_all_retired, retired_batch_uuids=retired_set
                )
                is True
            )
