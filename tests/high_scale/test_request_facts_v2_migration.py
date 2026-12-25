"""End-to-end chDB and CLI tests for ``request_facts_v2`` schema, backfill, and parity audit."""

from __future__ import annotations

import json
import re
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from backend.core.clickhouse.constants import PROMOTED_CF_COLUMNS
from backend.core.clickhouse.params import _date_value
from backend.high_scale import request_facts_v2_migration as mig
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_B1 = "11111111-1111-4111-8111-111111111111"
_B2 = "22222222-2222-4222-8222-222222222222"
_B3 = "33333333-3333-4333-8333-333333333333"
_B4 = "44444444-4444-4444-8444-444444444444"
_E1 = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
_E2 = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa2"
_E3 = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa3"
_E4 = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa4"
_E5 = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa5"
_E6 = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa6"


class _EmbeddedMigrationClient:
    def __init__(self, db: Any) -> None:
        self.db = db
        self.lock = threading.Lock()
        self.executed: list[str] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.executed.append(sql)
        bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()}
        with self.lock:
            raw = str(self.db.query(sql, "JSON", params=bound)).strip()
        if not raw:
            return []
        return json.loads(raw)["data"]


def _parse_create_table_columns(sql_text: str, table_name: str) -> tuple[list[str], list[str]]:
    match = re.search(rf"CREATE TABLE IF NOT EXISTS {re.escape(table_name)}\s*\((.*?)\n\)\nENGINE", sql_text, re.DOTALL)
    assert match is not None, f"CREATE TABLE block for {table_name} not found"
    cols: list[str] = []
    indexes: list[str] = []
    for raw_line in match.group(1).splitlines():
        line = raw_line.strip().rstrip(",")
        if not line or line.startswith("--"):
            continue
        if line.startswith("INDEX "):
            indexes.append(line.split()[1])
        else:
            cols.append(line.split()[0].strip("`"))
    return cols, indexes


def _exec_ddl_file(db: Any, filename: str, *, only_table: str | None = None) -> None:
    ddl = prepare_schema_sql((SQL_ROOT / filename).read_text("utf-8"), replicated=False)
    for stmt in ddl.split(";"):
        lines = [line for line in stmt.splitlines() if not line.lstrip().startswith("--")]
        cleaned = "\n".join(lines).strip()
        if not cleaned:
            continue
        if only_table is not None and f"CREATE TABLE IF NOT EXISTS {only_table}\n" not in cleaned:
            if not cleaned.startswith(f"CREATE TABLE IF NOT EXISTS {only_table} "):
                continue
        db.query(cleaned)


@contextmanager
def _isolated_chdb() -> Iterator[Any]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"rf_v2_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            _exec_ddl_file(db, "request_schema.sql", only_table=mig.SOURCE_TABLE)
            _exec_ddl_file(db, "request_facts_v2_schema.sql", only_table=mig.TARGET_TABLE)
            yield db
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def _sql_str(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _sql_map(mapping: dict[str, str]) -> str:
    if not mapping:
        return "map()"
    pairs = [f"{_sql_str(k)}, {_sql_str(v)}" for k, v in mapping.items()]
    return f"map({', '.join(pairs)})"


def _insert_v1_rows(db: Any, rows: list[dict[str, Any]]) -> None:
    v1_cols, _ = _parse_create_table_columns((SQL_ROOT / "request_schema.sql").read_text("utf-8"), mig.SOURCE_TABLE)
    tuples: list[str] = []
    for row in rows:
        values: list[str] = []
        for col in v1_cols:
            if col == "event_id":
                values.append(f"toUUID({_sql_str(row['event_id'])})")
            elif col == "batch_id":
                values.append(f"toUUID({_sql_str(row['batch_id'])})")
            elif col in {"event_timestamp", "ingest_timestamp"}:
                ts = row.get(col, row["event_timestamp"])
                values.append(f"toDateTime64({_sql_str(ts)}, 3, 'UTC')")
            elif col == "line_ordinal":
                values.append(str(int(row.get("line_ordinal", 1))))
            elif col == "capture_v1":
                values.append(str(int(row.get("capture_v1", 0))))
            elif col in {"custom_fields", "cmcd"}:
                values.append(_sql_map(row.get(col, {})))
            else:
                default = "visible" if col == "publication_state" else ""
                values.append(_sql_str(str(row.get(col, default))))
        tuples.append(f"({', '.join(values)})")
    cols_sql = ", ".join(f"`{c}`" if c.startswith("_cf_") else c for c in v1_cols)
    db.query(f"INSERT INTO {mig.SOURCE_TABLE} ({cols_sql}) VALUES {', '.join(tuples)}")


def _table_count(db: Any, table: str) -> int:
    return int(json.loads(str(db.query(f"SELECT count() AS n FROM {table}", "JSON")))["data"][0]["n"])


def _query_json(db: Any, sql: str) -> list[dict[str, Any]]:
    return json.loads(str(db.query(sql, "JSON")))["data"]


def _base_v1_row(
    service_id: str,
    event_id: str,
    event_timestamp: str,
    batch_id: str,
    **overrides: Any,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "service_id": service_id,
        "event_id": event_id,
        "event_timestamp": event_timestamp,
        "ingest_timestamp": event_timestamp,
        "source_object_key": "logs/2026/12/25/part-0001.gz",
        "source_object_version": "v1",
        "line_ordinal": 1,
        "transform_version": "t3",
        "batch_id": batch_id,
        "publication_state": "visible",
        "country": "US",
        "client_ip": "1.2.3.4",
        "url": "/index.html",
        "custom_fields": {},
        "cmcd": {},
        "capture_v1": 7,
    }
    row.update(overrides)
    return row


def test_schema_has_111_columns_zero_drift_and_no_comment_semicolons() -> None:
    v1_sql = (SQL_ROOT / "request_schema.sql").read_text("utf-8")
    v2_sql = (SQL_ROOT / "request_facts_v2_schema.sql").read_text("utf-8")

    for line in v2_sql.splitlines():
        if line.lstrip().startswith("--"):
            assert ";" not in line, f"semicolon in comment: {line}"

    v1_cols, v1_indexes = _parse_create_table_columns(v1_sql, mig.SOURCE_TABLE)
    v2_cols, v2_indexes = _parse_create_table_columns(v2_sql, mig.TARGET_TABLE)

    expected_cols = [c for c in v1_cols if c not in mig.DROPPED_V1_COLUMNS]
    assert len(v1_cols) == 113
    assert len(v2_cols) == 111
    assert v2_cols == expected_cols
    assert list(mig.REQUEST_FACTS_V2_COLUMNS) == v2_cols

    v2_cf_cols = [c for c in v2_cols if c.startswith("_cf_")]
    assert len(v2_cf_cols) == 96
    assert set(v2_cf_cols) == set(PROMOTED_CF_COLUMNS) - {"_cf_ts_ms"}

    assert v2_indexes == [idx for idx in v1_indexes if idx != "idx_publication_state"]
    assert "idx_client_ip" in v2_indexes

    with _isolated_chdb() as db:
        described = {r["name"]: r["type"] for r in _query_json(db, f"DESCRIBE TABLE {mig.TARGET_TABLE}")}
        assert len(described) == 111
        assert list(described) == v2_cols
        assert described["client_ip"] == "Nullable(IPv6)"
        assert described["_cf__fla_insight_capture_v1"] == "UInt32"
        assert described["_cf__fla_encoding_captured_v1"] == "UInt8"
        assert described["_cf_retrans"] == "Nullable(UInt64)"
        assert described["_cf_edge_score_exec_us"] == "Nullable(Int64)"
        assert described["_cf_status"] == "Nullable(UInt16)"
        assert described["_cf_oretries"] == "Nullable(UInt8)"
        assert described["_cf_is_bot"] == "Nullable(UInt8)"
        assert described["_cf_ttfb"] == "Nullable(Float64)"
        assert described["_cf_ua"] == "String"


def test_bloom_filter_on_nullable_ipv6_and_to_ipv6_or_null_behavior() -> None:
    with _isolated_chdb() as db:
        client = _EmbeddedMigrationClient(db)
        now = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
        h1 = now - timedelta(hours=1)
        ts = h1.strftime("%Y-%m-%d %H:10:00.123")
        _insert_v1_rows(
            db,
            [
                _base_v1_row("svc-ip", _E1, ts, _B1, client_ip="1.2.3.4"),
                _base_v1_row("svc-ip", _E2, ts, _B1, client_ip="2001:db8::1"),
                _base_v1_row("svc-ip", _E3, ts, _B1, client_ip=""),
                _base_v1_row("svc-ip", _E4, ts, _B1, client_ip="not-an-ip"),
            ],
        )
        report = mig.backfill_request_facts_v2(client, start=h1, end=now, now=now, apply=True)
        assert report.ok is True

        rows = {
            r["event_id"]: r["client_ip"]
            for r in _query_json(db, f"SELECT toString(event_id) AS event_id, client_ip FROM {mig.TARGET_TABLE}")
        }
        assert rows == {
            _E1: "::ffff:1.2.3.4",
            _E2: "2001:db8::1",
            _E3: None,
            _E4: None,
        }
        filtered = _query_json(
            db,
            f"SELECT toString(event_id) AS event_id FROM {mig.TARGET_TABLE} WHERE client_ip = toIPv6OrNull('1.2.3.4')",
        )
        assert [r["event_id"] for r in filtered] == [_E1]


def test_dry_run_apply_idempotency_and_ttl_clamping() -> None:
    with _isolated_chdb() as db:
        client = _EmbeddedMigrationClient(db)
        now = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
        h1 = now - timedelta(hours=3)
        h2 = now - timedelta(hours=2)
        h3 = now - timedelta(hours=1)
        too_old = now - timedelta(days=31)

        _insert_v1_rows(
            db,
            [
                _base_v1_row("svc-a", _E1, h1.strftime("%Y-%m-%d %H:05:00.250"), _B1),
                _base_v1_row("svc-a", _E2, h1.strftime("%Y-%m-%d %H:15:00.500"), _B2),
                _base_v1_row("svc-b", _E3, h2.strftime("%Y-%m-%d %H:20:00.000"), _B3, publication_state="pending"),
                _base_v1_row("svc-a", _E4, h3.strftime("%Y-%m-%d %H:30:00.000"), _B4),
                _base_v1_row("svc-a", _E5, too_old.strftime("%Y-%m-%d %H:00:00.000"), _B1),
            ],
        )

        # Seed _B2 into v2 to simulate a previously dual-written batch.
        db.query(
            f"INSERT INTO {mig.TARGET_TABLE} ({mig._TARGET_COLUMNS_SQL}) "
            f"SELECT {mig._INSERT_SELECT_SQL} FROM {mig.SOURCE_TABLE} WHERE batch_id = toUUID('{_B2}')"
        )
        client.executed.clear()

        dry = mig.backfill_request_facts_v2(client, start=too_old, end=now, now=now, chunk_size="hour", apply=False)
        assert dry.mode == "dry-run"
        assert dry.ttl_clamped is True
        assert dry.skipped_ttl_hours > 0
        assert _table_count(db, mig.TARGET_TABLE) == 1
        assert not any(sql.startswith("INSERT INTO") for sql in client.executed)
        assert sum(c.skipped_existing_batches for c in dry.chunks) == 1
        assert sum(c.skipped_existing_rows for c in dry.chunks) == 1
        assert sum(c.candidate_rows for c in dry.chunks) == 3

        applied = mig.backfill_request_facts_v2(client, start=h1, end=now, now=now, chunk_size="hour", apply=True)
        assert applied.mode == "apply"
        assert applied.ok is True
        assert applied.parity is not None
        assert applied.parity.ok is True
        assert applied.parity.buckets_checked == 3
        assert applied.parity.source_rows == 4
        assert applied.parity.v2_rows == 4
        assert _table_count(db, mig.TARGET_TABLE) == 4
        assert sum(c.applied for c in applied.chunks) == 3

        rerun = mig.backfill_request_facts_v2(client, start=h1, end=now, now=now, chunk_size="day", apply=True)
        assert rerun.ok is True
        assert sum(c.applied for c in rerun.chunks) == 0
        assert sum(c.skipped_existing_batches for c in rerun.chunks) == 4
        assert sum(c.skipped_existing_rows for c in rerun.chunks) == 4
        assert _table_count(db, mig.TARGET_TABLE) == 4


def test_ts_ms_recovery_type_coercion_and_retrans_large_uint64() -> None:
    with _isolated_chdb() as db:
        client = _EmbeddedMigrationClient(db)
        now = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
        base_dt = now - timedelta(hours=1)
        base_ms = int(base_dt.timestamp() * 1000)
        boundary_dt = base_dt + timedelta(minutes=59, seconds=59)
        boundary_ms = int(boundary_dt.timestamp() * 1000)
        large_retrans = str((2**63) - 1)

        _insert_v1_rows(
            db,
            [
                # In-window _cf_ts_ms recovers sub-second timestamp and tests valid coercions.
                _base_v1_row(
                    "svc-t",
                    _E1,
                    base_dt.strftime("%Y-%m-%d %H:%M:%S.000"),
                    _B1,
                    _cf_ts_ms=str(base_ms + 456),
                    _cf_status="200",
                    _cf_oretries="3",
                    _cf_asn="64500",
                    _cf_retrans=large_retrans,
                    _cf_edge_score_exec_us="-1234",
                    _cf_ttfb="12.5",
                    _cf_is_bot="YES",
                    _cf_is_ssl="t",
                    _cf_waf="False",
                    _cf_edge="0",
                    _cf_ipv6="no",
                    _cf_is_shield="1",
                    _cf__fla_encoding_captured_v1="1",
                    _cf__fla_insight_capture_v1="42",
                    _cf_ua="Mozilla/5.0",
                    custom_fields={"b": "2", "a": "1"},
                ),
                # Legacy row: _cf_ts_ms empty, ts_ms only in custom_fields; boundary second stays inside same hour.
                _base_v1_row(
                    "svc-t",
                    _E2,
                    boundary_dt.strftime("%Y-%m-%d %H:%M:%S.000"),
                    _B1,
                    _cf_ts_ms="",
                    custom_fields={"ts_ms": str(boundary_ms + 999)},
                ),
                # Out-of-window _cf_ts_ms (below and above) must NOT modify event_timestamp.
                _base_v1_row(
                    "svc-t",
                    _E3,
                    base_dt.strftime("%Y-%m-%d %H:%M:%S.000"),
                    _B1,
                    _cf_ts_ms=str(base_ms - 1),
                ),
                _base_v1_row(
                    "svc-t",
                    _E4,
                    base_dt.strftime("%Y-%m-%d %H:%M:%S.000"),
                    _B1,
                    _cf_ts_ms=str(base_ms + 1000),
                ),
                # Already sub-second event_timestamp must NOT be overwritten by _cf_ts_ms.
                _base_v1_row(
                    "svc-t",
                    _E5,
                    base_dt.strftime("%Y-%m-%d %H:%M:%S.250"),
                    _B1,
                    _cf_ts_ms=str(base_ms + 900),
                ),
                # Malformed numeric and boolean strings become NULL (or 0 for non-nullable defaults).
                _base_v1_row(
                    "svc-t",
                    _E6,
                    base_dt.strftime("%Y-%m-%d %H:%M:%S.000"),
                    _B1,
                    _cf_ts_ms="not-a-ts",
                    _cf_status="99999",
                    _cf_oretries="-1",
                    _cf_retrans="abc",
                    _cf_edge_score_exec_us="12.5",
                    _cf_ttfb="nan",
                    _cf_is_bot="maybe",
                    _cf_waf="",
                    _cf__fla_encoding_captured_v1="maybe",
                    _cf__fla_insight_capture_v1="bad",
                ),
            ],
        )

        report = mig.backfill_request_facts_v2(client, start=base_dt, end=now, now=now, apply=True)
        assert report.ok is True
        assert report.parity is not None and report.parity.ok is True

        by_id = {
            r["event_id"]: r
            for r in _query_json(
                db,
                "SELECT toString(event_id) AS event_id, "
                "toUnixTimestamp64Milli(event_timestamp) AS ts_ms, "
                "_cf_status, _cf_oretries, _cf_asn, toString(_cf_retrans) AS retrans, "
                "_cf_edge_score_exec_us, _cf_ttfb, _cf_is_bot, _cf_is_ssl, _cf_waf, "
                "_cf_edge, _cf_ipv6, _cf_is_shield, _cf__fla_encoding_captured_v1, "
                "_cf__fla_insight_capture_v1, _cf_ua "
                f"FROM {mig.TARGET_TABLE}",
            )
        }
        r1 = by_id[_E1]
        assert int(r1["ts_ms"]) == base_ms + 456
        assert r1["_cf_status"] == 200
        assert r1["_cf_oretries"] == 3
        assert r1["_cf_asn"] == 64500
        assert r1["retrans"] == large_retrans
        assert int(r1["_cf_edge_score_exec_us"]) == -1234
        assert r1["_cf_ttfb"] == 12.5
        assert r1["_cf_is_bot"] == 1
        assert r1["_cf_is_ssl"] == 1
        assert r1["_cf_waf"] == 0
        assert r1["_cf_edge"] == 0
        assert r1["_cf_ipv6"] == 0
        assert r1["_cf_is_shield"] == 1
        assert r1["_cf__fla_encoding_captured_v1"] == 1
        assert r1["_cf__fla_insight_capture_v1"] == 42
        assert r1["_cf_ua"] == "Mozilla/5.0"

        assert int(by_id[_E2]["ts_ms"]) == boundary_ms + 999
        assert int(by_id[_E3]["ts_ms"]) == base_ms
        assert int(by_id[_E4]["ts_ms"]) == base_ms
        assert int(by_id[_E5]["ts_ms"]) == base_ms + 250

        r6 = by_id[_E6]
        assert int(r6["ts_ms"]) == base_ms
        assert r6["_cf_status"] is None
        assert r6["_cf_oretries"] is None
        assert r6["retrans"] is None
        assert r6["_cf_edge_score_exec_us"] is None
        assert r6["_cf_ttfb"] is None
        assert r6["_cf_is_bot"] is None
        assert r6["_cf_waf"] is None
        assert r6["_cf__fla_encoding_captured_v1"] == 0
        assert r6["_cf__fla_insight_capture_v1"] == 0


def test_verify_parity_fails_on_tampered_row_and_cli_modes(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with _isolated_chdb() as db:
        client = _EmbeddedMigrationClient(db)
        monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: client)

        now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
        h1 = now - timedelta(hours=2)
        _insert_v1_rows(
            db,
            [
                _base_v1_row(
                    "svc-cli",
                    _E1,
                    h1.strftime("%Y-%m-%d %H:05:00.000"),
                    _B1,
                    _cf_retrans="12345",
                    _cf_is_bot="true",
                )
            ],
        )

        rc_dry = mig.main(["--service-id", "svc-cli", "--days", "1", "--json"])
        assert rc_dry == 0
        dry_payload = json.loads(capsys.readouterr().out)
        assert dry_payload["mode"] == "dry-run"
        assert dry_payload["candidate_rows"] == 1
        assert _table_count(db, mig.TARGET_TABLE) == 0

        rc_verify_fail = mig.main(["--service-id", "svc-cli", "--days", "1", "--verify", "--json"])
        assert rc_verify_fail == 1
        assert json.loads(capsys.readouterr().out)["parity"]["mismatch_count"] == 1

        rc_apply = mig.main(["--service-id", "svc-cli", "--days", "1", "--apply", "--json"])
        assert rc_apply == 0
        apply_payload = json.loads(capsys.readouterr().out)
        assert apply_payload["ok"] is True
        assert apply_payload["applied_chunks"] == 1

        rc_verify_ok = mig.main(["--service-id", "svc-cli", "--days", "1", "--verify"])
        assert rc_verify_ok == 0
        out = capsys.readouterr().out
        assert "ok=true" in out
        assert "mismatches=0" in out

        # Tamper with a single row value in v2 and ensure verify_parity catches the hash mismatch.
        db.query(f"TRUNCATE TABLE {mig.TARGET_TABLE}")
        db.query(
            f"INSERT INTO {mig.TARGET_TABLE} ({mig._TARGET_COLUMNS_SQL}) "
            f"SELECT {mig._INSERT_SELECT_SQL.replace('toUInt64OrNull(`_cf_retrans`)', 'toNullable(toUInt64(99999))')} "
            f"FROM {mig.SOURCE_TABLE}"
        )
        rc_tampered = mig.main(["--service-id", "svc-cli", "--days", "1", "--verify", "--json"])
        assert rc_tampered == 1
        tampered = json.loads(capsys.readouterr().out)
        assert tampered["ok"] is False
        assert tampered["parity"]["mismatches"][0]["diff_fields"] == ["row_hash_xor"]


def _seed_publication(db: Any, service_id: str, batch_id: str, state: str) -> None:
    db.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
        "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
        f"('{batch_id}', '{service_id}', 'request', 'g1', 'd1', 1, 1, 1, '{state}', 1, "
        "toDateTime64('2026-12-25 13:00:00.000', 3, 'UTC'))"
    )


def test_shared_v2_helpers_fences_ipv6_filters_and_sampling_on_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core.clickhouse.client import rewrite_materialized_cf_sql
    from backend.high_scale._common import (
        REQUEST_TIMESTAMP_SQL,
        build_clickhouse_filters,
        build_published_facts_where,
        request_timestamp_sql,
        visible_fact_clauses,
        visible_publication_fence_sql,
        visible_rollup_publication_fence_sql,
    )
    from backend.high_scale.sampling import clickhouse_sample_weight_sql

    # Flag OFF preserves v1 SQL byte-for-byte.
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    assert request_timestamp_sql() == REQUEST_TIMESTAMP_SQL
    assert request_timestamp_sql("request_facts_v2") == "event_timestamp"
    assert "publication_state='visible'" in visible_publication_fence_sql("request")
    assert "publication_state='visible'" in visible_fact_clauses("request")
    assert "publication_state='visible'" not in visible_publication_fence_sql("request", table="request_facts_v2")
    assert "publication_state='visible'" not in visible_publication_fence_sql(table="request_facts_v2")
    assert visible_publication_fence_sql("request", table="request_facts_v2") == visible_rollup_publication_fence_sql(
        "request"
    )
    assert visible_fact_clauses("request", table="request_facts_v2") == [
        "service_id={service_id:String}",
        visible_rollup_publication_fence_sql("request"),
    ]
    v1_where, _ = build_published_facts_where("svc-ip", None, None)
    assert "publication_state='visible'" in v1_where

    # Flag ON drops row-level publication_state for request only, keeping other domains and explicit v1 untouched.
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    assert request_timestamp_sql() == "event_timestamp"
    assert request_timestamp_sql("request_facts") == REQUEST_TIMESTAMP_SQL
    assert visible_publication_fence_sql("request") == visible_rollup_publication_fence_sql("request")
    assert "publication_state='visible'" in visible_publication_fence_sql(None)
    assert "publication_state='visible'" in visible_publication_fence_sql("rum_vitals")
    assert "publication_state='visible'" in visible_publication_fence_sql("request_aggregate")
    assert "publication_state='visible'" in visible_publication_fence_sql("request", table="request_facts")
    assert "publication_state='visible'" in visible_fact_clauses("rum_vitals")
    assert "publication_state='visible'" in visible_fact_clauses("request", table="request_facts")
    assert visible_fact_clauses("request") == [
        "service_id={service_id:String}",
        visible_rollup_publication_fence_sql("request"),
    ]
    flag_on_default_filter_sql, _ = build_clickhouse_filters({"client_ip": {"values": ["1.2.3.4"]}})
    assert "IPv6NumToString" not in flag_on_default_filter_sql

    with _isolated_chdb() as db:
        _exec_ddl_file(db, "publication_schema.sql", only_table="high_scale_batch_publications")
        client = _EmbeddedMigrationClient(db)
        now = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
        h1 = now - timedelta(hours=1)
        ts = h1.strftime("%Y-%m-%d %H:10:00.250")
        _insert_v1_rows(
            db,
            [
                _base_v1_row("svc-s", _E1, ts, _B1, client_ip="1.2.3.4", custom_fields={"sample_prob": "0.25"}),
                _base_v1_row("svc-s", _E2, ts, _B1, client_ip="2001:db8::1", custom_fields={"sample_prob": "0"}),
                _base_v1_row("svc-s", _E3, ts, _B1, client_ip="", custom_fields={}),
                _base_v1_row("svc-s", _E4, ts, _B2, client_ip="1.2.3.4", publication_state="pending"),
            ],
        )
        _seed_publication(db, "svc-s", _B1, "visible")
        _seed_publication(db, "svc-s", _B2, "pending")
        report = mig.backfill_request_facts_v2(client, start=h1, end=now, now=now, apply=True)
        assert report.ok is True

        # Batch-level fence on request_facts_v2 shows _B1 and hides pending _B2 with zero publication_state error.
        where_sql, params = build_published_facts_where("svc-s", None, None, table="request_facts_v2")
        assert "publication_state='visible'" not in where_sql
        rows = client.execute(
            f"SELECT toString(event_id) AS event_id FROM request_facts_v2 WHERE {where_sql} ORDER BY event_id",
            params,
        )
        assert [r["event_id"] for r in rows] == [_E1, _E2, _E3]

        # Flag-ON default filter SQL without table= still executes cleanly against v1 request_facts.
        v1_ip_where, v1_ip_params = build_published_facts_where(
            "svc-s", None, None, {"client_ip": {"values": ["1.2.3.4"]}}
        )
        v1_ip_rows = client.execute(
            f"SELECT toString(event_id) AS event_id FROM request_facts WHERE {v1_ip_where}",
            v1_ip_params,
        )
        assert [r["event_id"] for r in v1_ip_rows] == [_E1]

        # Explicit table="request_facts_v2" handles IPv4, IPv6, NULL, exclude, invalid IP, regex, and numeric modes.
        def _run_ip_filter(flt: dict[str, Any]) -> list[str]:
            w, p = build_published_facts_where("svc-s", None, None, flt, table="request_facts_v2")
            res = client.execute(
                f"SELECT toString(event_id) AS event_id FROM request_facts_v2 WHERE {w} ORDER BY event_id",
                p,
            )
            return [r["event_id"] for r in res]

        assert _run_ip_filter({"client_ip": {"values": ["1.2.3.4"]}}) == [_E1]
        assert _run_ip_filter({"ip": {"values": ["2001:db8::1"]}}) == [_E2]
        assert _run_ip_filter({"client_ip": {"values": [None]}}) == [_E3]
        assert _run_ip_filter({"client_ip": {"mode": "exclude", "values": ["1.2.3.4"]}}) == [_E2, _E3]
        assert _run_ip_filter({"client_ip": {"values": ["not-an-ip"]}}) == []
        assert _run_ip_filter({"client_ip": {"mode": "exclude", "values": ["not-an-ip"]}}) == [_E1, _E2, _E3]
        assert _run_ip_filter({"client_ip": {"mode": "~", "values": [r"^1\.2\."]}}) == [_E1]
        assert _run_ip_filter({"client_ip": {"mode": "!~", "values": [r"^1\.2\."]}}) == [_E2, _E3]
        assert _run_ip_filter({"client_ip": {"mode": ">", "values": [0]}}) == []

        # Sample weight SQL survives rewrite_materialized_cf_sql on request_facts_v2 and computes exact weights in chdb.
        weight_expr = clickhouse_sample_weight_sql()
        sample_sql = (
            f"SELECT toString(event_id) AS event_id, {weight_expr} AS w "
            f"FROM request_facts_v2 WHERE {where_sql} ORDER BY event_id"
        )
        rewritten = rewrite_materialized_cf_sql(sample_sql, params, table="request_facts_v2")
        assert "`_cf_sample_prob`" not in rewritten
        assert "custom_fields['sample_prob']" in rewritten
        weights = {r["event_id"]: float(r["w"]) for r in client.execute(rewritten, params)}
        assert weights == {_E1: 4.0, _E2: 1.0, _E3: 1.0}
