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
        db.query("SET session_timezone='UTC'")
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


def test_schema_has_112_columns_zero_drift_and_no_comment_semicolons() -> None:
    v1_sql = (SQL_ROOT / "request_schema.sql").read_text("utf-8")
    v2_sql = (SQL_ROOT / "request_facts_v2_schema.sql").read_text("utf-8")

    for line in v2_sql.splitlines():
        if line.lstrip().startswith("--"):
            assert ";" not in line, f"semicolon in comment: {line}"

    v1_cols, v1_indexes = _parse_create_table_columns(v1_sql, mig.SOURCE_TABLE)
    v2_cols, v2_indexes = _parse_create_table_columns(v2_sql, mig.TARGET_TABLE)

    expected_cols = [c for c in v1_cols if c not in mig.DROPPED_V1_COLUMNS]
    assert len(v1_cols) == 113
    assert len(v2_cols) == 112
    assert mig.URL_IS_PROBE_COLUMN in v2_cols
    non_mat_v2_cols = [c for c in v2_cols if c != mig.URL_IS_PROBE_COLUMN]
    assert non_mat_v2_cols == expected_cols
    assert len(mig.REQUEST_FACTS_V2_COLUMNS) == 112
    assert list(mig.REQUEST_FACTS_V2_COLUMNS) == v2_cols

    v2_cf_cols = [c for c in v2_cols if c.startswith("_cf_")]
    assert len(v2_cf_cols) == 96
    assert set(v2_cf_cols) == set(PROMOTED_CF_COLUMNS) - {"_cf_ts_ms"}

    assert "idx_publication_state" not in v1_indexes
    assert v2_indexes == v1_indexes
    assert "idx_client_ip" in v2_indexes

    with _isolated_chdb() as db:
        desc_rows = _query_json(db, f"DESCRIBE TABLE {mig.TARGET_TABLE}")
        described = {r["name"]: r["type"] for r in desc_rows}
        assert len(described) == 112
        assert list(described) == v2_cols
        assert described["url_is_probe"] == "UInt8"
        probe_meta = next(r for r in desc_rows if r["name"] == "url_is_probe")
        assert probe_meta["default_type"] == "DEFAULT"
        assert probe_meta["default_expression"] == "0"
        assert described["client_ip"] == "Nullable(IPv6)"
        assert described["_cf__fla_insight_capture_v1"] == "UInt32"
        assert described["_cf__fla_encoding_captured_v1"] == "UInt8"
        assert described["_cf_retrans"] == "Nullable(UInt64)"
        assert described["_cf_edge_score_exec_us"] == "Nullable(Int64)"
        assert described["_cf_metro"] == "Nullable(UInt32)"
        assert described["_cf_status"] == "Nullable(UInt16)"
        assert {c: described[c] for c in mig.REQUEST_FACTS_V2_COLUMNS} == mig.REQUEST_FACTS_V2_COLUMN_TYPES
        assert described["_cf_oretries"] == "Nullable(UInt8)"
        assert described["_cf_is_bot"] == "Nullable(UInt8)"
        assert described["_cf_ttfb"] == "Nullable(Float64)"
        by_name = {r["name"]: r for r in desc_rows}
        for col in ("_cf_ja3", "_cf_ja4", "_cf_referer", "_cf_tls_ciphers_sha", "_cf_ua"):
            assert described[col] == "LowCardinality(String)", col
            assert by_name[col]["default_type"] == "DEFAULT", col
            assert by_name[col]["default_expression"] == "''", col
            assert by_name[col]["codec_expression"] == "ZSTD(1)", col
            assert col in mig._CF_KEEP_LC, col
            assert col not in mig._CF_LC_TO_STRING, col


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


def test_map_only_transition_rows_recover_promoted_cf_fields_from_custom_fields() -> None:
    with _isolated_chdb() as db:
        client = _EmbeddedMigrationClient(db)
        now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
        base_dt = now - timedelta(hours=2)
        ts = base_dt.strftime("%Y-%m-%d %H:15:00.123")
        _insert_v1_rows(
            db,
            [
                # Transition-hour map-only row: direct _cf_* columns are empty while values sit in custom_fields.
                _base_v1_row(
                    "svc-map-only",
                    _E1,
                    ts,
                    _B1,
                    _cf_transport="",
                    _cf__fla_insight_capture_v1="",
                    _cf_status="",
                    _cf_is_bot="",
                    _cf_ua="",
                    custom_fields={
                        "transport": "tcp",
                        "_fla_insight_capture_v1": "4194271",
                        "status": "200",
                        "is_bot": "true",
                        "ua": "curl/8.0",
                    },
                ),
                # Direct column takes precedence when both are populated.
                _base_v1_row(
                    "svc-map-only",
                    _E2,
                    ts,
                    _B1,
                    _cf_transport="quic",
                    _cf__fla_insight_capture_v1="7",
                    custom_fields={"transport": "tcp", "_fla_insight_capture_v1": "4194271"},
                ),
                # Missing in both stays default empty / 0 / NULL.
                _base_v1_row(
                    "svc-map-only",
                    _E3,
                    ts,
                    _B1,
                    _cf_transport="",
                    _cf__fla_insight_capture_v1="",
                    _cf_status="",
                    _cf_is_bot="",
                    custom_fields={},
                ),
            ],
        )

        report = mig.backfill_request_facts_v2(
            client, service_id="svc-map-only", start=base_dt, end=now, now=now, apply=True, verify=True
        )
        assert report.ok is True
        assert report.parity is not None and report.parity.ok is True

        by_id = {
            r["event_id"]: r
            for r in _query_json(
                db,
                "SELECT toString(event_id) AS event_id, "
                "_cf_transport, _cf__fla_insight_capture_v1, _cf_status, _cf_is_bot, _cf_ua "
                f"FROM {mig.TARGET_TABLE}",
            )
        }
        assert by_id[_E1]["_cf_transport"] == "tcp"
        assert by_id[_E1]["_cf__fla_insight_capture_v1"] == 4194271
        assert by_id[_E1]["_cf_status"] == 200
        assert by_id[_E1]["_cf_is_bot"] == 1
        assert by_id[_E1]["_cf_ua"] == "curl/8.0"

        assert by_id[_E2]["_cf_transport"] == "quic"
        assert by_id[_E2]["_cf__fla_insight_capture_v1"] == 7

        assert by_id[_E3]["_cf_transport"] == ""
        assert by_id[_E3]["_cf__fla_insight_capture_v1"] == 0
        assert by_id[_E3]["_cf_status"] is None
        assert by_id[_E3]["_cf_is_bot"] is None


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
        retrans_expr = f"toUInt64OrNull({mig._cf_src_expr('_cf_retrans')})"
        db.query(
            f"INSERT INTO {mig.TARGET_TABLE} ({mig._TARGET_COLUMNS_SQL}) "
            f"SELECT {mig._INSERT_SELECT_SQL.replace(retrans_expr, 'toNullable(toUInt64(99999))')} "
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


def _strip_v2_typed_custom_fields(db: Any) -> None:
    """Drop all typed _cf_* keys from request_facts_v2.custom_fields so tests prove readers never fall back to Map."""
    from backend.high_scale._common import _V2_TYPED_CF_KEYS

    keys_sql = ", ".join(_sql_str(k) for k in sorted(_V2_TYPED_CF_KEYS))
    db.query(
        "ALTER TABLE request_facts_v2 UPDATE "
        f"custom_fields = mapFilter((k, v) -> k NOT IN ({keys_sql}), custom_fields) "
        "WHERE 1 SETTINGS mutations_sync = 1"
    )


def _seed_v1_and_backfill_wave1a(db: Any, client: _EmbeddedMigrationClient, *, service_id: str) -> tuple[str, str]:
    now = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
    h1 = now - timedelta(hours=1)
    t1 = h1.strftime("%Y-%m-%d %H:10:00.250")
    t2 = h1.strftime("%Y-%m-%d %H:11:00.500")
    t3 = h1.strftime("%Y-%m-%d %H:12:00.750")
    t4 = h1.strftime("%Y-%m-%d %H:13:00.000")
    large_retrans = str((2**63) - 1)
    common_str = {
        "cache": "MISS",
        "pop": "SJC",
        "oip": "198.51.100.10",
        "ua": "Mozilla/5.0 Googlebot/2.1",
        "waf_sig": "SQLI, XSS",
        "ngwaf_bot": "goodbot",
        "ngwaf_bot_category": "search",
        "tenant_id": "acme",
    }

    def _row(
        eid: str,
        ts: str,
        bid: str,
        *,
        pub: str = "visible",
        ip: str = "1.2.3.4",
        country: str = "US",
        url: str = "/api/v1",
        cf: dict[str, str],
        capture_v1: int = 0xFFFFFFFF,
    ) -> dict[str, Any]:
        overrides: dict[str, Any] = {
            "publication_state": pub,
            "client_ip": ip,
            "country": country,
            "url": url,
            "capture_v1": capture_v1,
            "custom_fields": cf,
        }
        for k, v in cf.items():
            if f"_cf_{k}" in mig.REQUEST_FACTS_V2_COLUMNS:
                overrides[f"_cf_{k}"] = v
        return _base_v1_row(service_id, eid, ts, bid, **overrides)

    r1_cf = {
        **common_str,
        "status": "200",
        "asn": "64500",
        "resp_bytes": "1000",
        "req_bytes": "200",
        "req_header_bytes": "50",
        "edge": "true",
        "waf": "false",
        "is_bot": "true",
        "is_ssl": "true",
        "bytes": "5000",
        "retrans": large_retrans,
        "edge_score_exec_us": "-1234",
        "edge_score": "0.75",
        "tcp_rtt": "40",
        "ottfb": "12000",
        "ttfb": "0.020",
        "ottlb": "18000",
        "elapsed": "25000",
        "obytes": "1500",
        "ost": "200",
        "conn_requests": "1",
        "ttl": "120.6",
        "age": "0.4",
        "sample_prob": "1",
        "_fla_encoding_captured_v1": "1",
        "_fla_insight_capture_v1": "7",
    }
    r2_cf = {
        **common_str,
        "cache": "HIT",
        "pop": "IAD",
        "oip": "198.51.100.20",
        "tenant_id": "beta",
        "status": "502",
        "asn": "64501",
        "resp_bytes": "4000",
        "req_bytes": "400",
        "req_header_bytes": "100",
        "edge": "false",
        "waf": "true",
        "is_bot": "0",
        "is_ssl": "false",
        "bytes": "10000",
        "retrans": "42",
        "edge_score_exec_us": "500",
        "edge_score": "1.25",
        "tcp_rtt": "120",
        "ttfb": "0.050",
        "ottlb": "40000",
        "elapsed": "80000",
        "obytes": "3000",
        "ost": "502",
        "conn_requests": "4",
        "ttl": "60.2",
        "age": "5.8",
        "sample_prob": "0.5",
        "_fla_encoding_captured_v1": "0",
        "_fla_insight_capture_v1": "0",
    }
    r3_cf = {
        **common_str,
        "cache": "MISS",
        "pop": "SJC",
        "oip": "198.51.100.10",
        "tenant_id": "acme",
        "status": "404",
        "asn": "64500",
        "resp_bytes": "200",
        "edge": "1",
        "ttfb": "0.010",
        "elapsed": "15000",
        "ost": "404",
        "conn_requests": "10",
        "sample_prob": "1",
        "waf_sig": "XSS",
    }
    # Row 4 has NULLs across typed numeric/bool columns and IPv6 client_ip.
    r4_cf = {"cache": "PASS", "pop": "FRA", "tenant_id": "gamma"}
    # Row 5 belongs to unpublished batch _B2 and must stay hidden on both v1 and v2.
    r5_cf = {**r2_cf, "status": "503", "ost": "503", "elapsed": "999000"}

    _insert_v1_rows(
        db,
        [
            _row(_E1, t1, _B1, ip="1.2.3.4", country="US", url="/a", cf=r1_cf),
            _row(_E2, t2, _B1, ip="1.2.3.5", country="CA", url="/b", cf=r2_cf),
            _row(_E3, t3, _B1, ip="2001:db8::1", country="US", url="/a", cf=r3_cf),
            _row(_E4, t4, _B1, ip="2001:db8::2", country="DE", url="/null", cf=r4_cf),
            _row(_E5, t2, _B2, pub="pending", ip="9.9.9.9", country="GB", url="/hidden", cf=r5_cf),
        ],
    )
    _seed_publication(db, service_id, _B1, "visible")
    _seed_publication(db, service_id, _B2, "pending")
    report = mig.backfill_request_facts_v2(client, start=h1, end=now, now=now, apply=True)
    assert report.ok is True
    _strip_v2_typed_custom_fields(db)
    return h1.isoformat(), now.isoformat()


def test_v2_typed_cf_key_sets_match_schema_and_common_filters_parity_on_chdb(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.core.clickhouse.constants import REQUEST_FACTS_V2_STRING_CF_KEYS
    from backend.high_scale import _common

    with _isolated_chdb() as db:
        _exec_ddl_file(db, "publication_schema.sql", only_table="high_scale_batch_publications")
        described = {
            r["name"].removeprefix("_cf_"): r["type"]
            for r in _query_json(db, f"DESCRIBE TABLE {mig.TARGET_TABLE}")
            if r["name"].startswith("_cf_")
        }
        assert set(described) == set(REQUEST_FACTS_V2_STRING_CF_KEYS) | _common._V2_TYPED_CF_KEYS
        assert not (set(REQUEST_FACTS_V2_STRING_CF_KEYS) & _common._V2_TYPED_CF_KEYS)
        for key in REQUEST_FACTS_V2_STRING_CF_KEYS:
            assert described[key] in {"String", "LowCardinality(String)"}
        for key in _common._V2_BOOL_NON_NULL_KEYS:
            assert described[key] == "UInt8"
        for key in _common._V2_BOOL_NULL_KEYS:
            assert described[key] == "Nullable(UInt8)"
        for key in _common._V2_INT_NON_NULL_KEYS:
            assert described[key] == "UInt32"
        for key in _common._V2_INT_NULL_KEYS:
            assert described[key] in {
                "Nullable(UInt8)",
                "Nullable(UInt16)",
                "Nullable(UInt32)",
                "Nullable(UInt64)",
                "Nullable(Int64)",
            }
        for key in _common._V2_FLOAT_NULL_KEYS:
            assert described[key] == "Nullable(Float64)"

        client = _EmbeddedMigrationClient(db)
        svc_id = "svc-w1a-flt"
        _seed_v1_and_backfill_wave1a(db, client, service_id=svc_id)
        monkeypatch.setattr(_common, "_custom_filter_types", lambda _sid: {})

        from backend.high_scale._common import build_published_facts_where

        def _query_ids(flt: dict[str, Any], table: str | None) -> tuple[list[str], str]:
            where_sql, params = build_published_facts_where(svc_id, None, None, flt, table=table)
            src = table or "request_facts"
            rows = client.execute(
                f"SELECT toString(event_id) AS event_id FROM {src} WHERE {where_sql} ORDER BY event_id",
                params,
            )
            return [r["event_id"] for r in rows], where_sql

        cases: list[tuple[dict[str, Any], list[str]]] = [
            ({"status": {"values": ["200"]}}, [_E1]),
            ({"status": {"values": [200, "404"]}}, [_E1, _E3]),
            ({"status": {"values": ["200", None]}}, [_E1, _E4]),
            ({"status": {"values": ["200", "abc"]}}, [_E1]),
            ({"status": {"values": ["abc"]}}, []),
            ({"status": {"mode": "exclude", "values": ["200"]}}, [_E2, _E3, _E4]),
            ({"status": {"mode": "exclude", "values": ["200", None]}}, [_E2, _E3]),
            ({"status": {"mode": "exclude", "values": ["abc"]}}, [_E1, _E2, _E3, _E4]),
            ({"status": {"mode": ">=", "values": [400]}}, [_E2, _E3]),
            ({"status": {"mode": "<", "values": [400]}}, [_E1]),
            ({"status": {"mode": ">=", "values": [500, None]}}, [_E2, _E4]),
            ({"status": {"mode": "~", "values": ["^50"]}}, [_E2]),
            ({"status": {"mode": "!~", "values": ["^50"]}}, [_E1, _E3, _E4]),
            ({"status": {"mode": "~", "values": ["^2", None]}}, [_E1, _E4]),
            ({"asn": {"values": ["64500"]}}, [_E1, _E3]),
            ({"asn": {"mode": "exclude", "values": ["64501"]}}, [_E1, _E3, _E4]),
            ({"retrans": {"values": [str((2**63) - 1)]}}, [_E1]),
            ({"edge_score_exec_us": {"values": ["-1234"]}}, [_E1]),
            ({"edge_score_exec_us": {"mode": "<", "values": [0]}}, [_E1]),
            ({"resp_bytes": {"mode": ">", "values": [500]}}, [_E1, _E2]),
            ({"tcp_rtt": {"mode": ">=", "values": [100]}}, [_E2]),
            ({"ottfb": {"mode": ">", "values": [10000]}}, [_E1]),
            ({"ttfb": {"mode": ">=", "values": [0.02]}}, [_E1, _E2]),
            ({"elapsed": {"mode": ">=", "values": [25000]}}, [_E1, _E2]),
            ({"sample_prob": {"mode": "<", "values": [1]}}, [_E2]),
            ({"edge": {"values": ["true"]}}, [_E1, _E3]),
            ({"edge": {"values": ["1"]}}, [_E1, _E3]),
            ({"edge": {"values": ["false", None]}}, [_E2, _E4]),
            ({"edge": {"mode": "exclude", "values": ["true"]}}, [_E2, _E4]),
            ({"edge": {"values": ["maybe"]}}, []),
            ({"waf": {"values": ["true"]}}, [_E2]),
            ({"waf": {"mode": "exclude", "values": ["true"]}}, [_E1, _E3, _E4]),
            ({"_fla_encoding_captured_v1": {"values": ["1"]}}, [_E1]),
            ({"_fla_insight_capture_v1": {"values": ["7"]}}, [_E1]),
            ({"_fla_insight_capture_v1": {"mode": ">", "values": [0]}}, [_E1]),
            ({"conn_requests": {"values": ["1"]}}, [_E1]),
            ({"conn_requests": {"values": ["2-5"]}}, [_E2]),
            ({"conn_requests": {"values": ["6-20"]}}, [_E3]),
            ({"conn_requests": {"values": ["21+"]}}, []),
            ({"conn_requests": {"mode": "exclude", "values": ["2-5"]}}, [_E1, _E3, _E4]),
            ({"conn_requests": {"mode": "exclude", "values": ["1", "2-5", None]}}, [_E3]),
            ({"ttl": {"values": ["121"]}}, [_E1]),
            ({"ttl": {"values": ["60", None]}}, [_E2, _E3, _E4]),
            ({"ttl": {"mode": "exclude", "values": ["121"]}}, [_E2, _E3, _E4]),
            ({"age": {"values": ["0"]}}, [_E1]),
            ({"age": {"values": ["6"]}}, [_E2]),
            ({"ttl": {"mode": "~", "values": ["^12"]}}, [_E1]),
            ({"pop": {"values": ["SJC"]}}, [_E1, _E3]),
            ({"cache": {"values": ["HIT"]}}, [_E2]),
            ({"waf_sig_ind": {"values": ["XSS"]}}, [_E1, _E2, _E3]),
            ({"tenant_id": {"values": ["acme"]}}, [_E1, _E3]),
            ({"client_ip": {"values": ["2001:db8::1"]}}, [_E3]),
            ({"client_ip": {"mode": "~", "values": [r"^1\.2\.3\."]}}, [_E1, _E2]),
        ]
        for flt, expected in cases:
            v1_ids, v1_sql = _query_ids(flt, None)
            v2_ids, v2_sql = _query_ids(flt, "request_facts_v2")
            assert v1_ids == expected, f"v1 mismatch for {flt}: {v1_ids} != {expected} ({v1_sql})"
            assert v2_ids == expected, f"v2 mismatch for {flt}: {v2_ids} != {expected} ({v2_sql})"
            assert "`_cf_" not in v1_sql, f"v1 leaked _cf_ column for {flt}: {v1_sql}"
            if any(k in _common._V2_TYPED_CF_KEYS for k in flt):
                assert "`_cf_" in v2_sql or v2_sql.endswith(("AND (0 = 1)", "AND (1 = 1)")), (
                    f"v2 failed to read typed _cf_ column for {flt}: {v2_sql}"
                )
                assert "custom_fields[" not in v2_sql, f"v2 unexpectedly touched custom_fields for {flt}: {v2_sql}"
            elif any(k in REQUEST_FACTS_V2_STRING_CF_KEYS or k == "tenant_id" for k in flt):
                assert "custom_fields[" in v2_sql, f"v2 string/custom key should keep custom_fields for {flt}: {v2_sql}"

        # v2 stores _fla_encoding_captured_v1 (UInt8) and _fla_insight_capture_v1 (UInt32) as DEFAULT 0.
        v1_enc0, _ = _query_ids({"_fla_encoding_captured_v1": {"values": ["0"]}}, None)
        v2_enc0, _ = _query_ids({"_fla_encoding_captured_v1": {"values": ["0"]}}, "request_facts_v2")
        assert v1_enc0 == [_E2]
        assert v2_enc0 == [_E2, _E3, _E4]
        v1_ins_none, _ = _query_ids({"_fla_insight_capture_v1": {"values": [None]}}, None)
        v2_ins_none, _ = _query_ids({"_fla_insight_capture_v1": {"values": [None]}}, "request_facts_v2")
        assert v1_ins_none == [_E3, _E4]
        assert v2_ins_none == []

        # Non-catalog boolean key (is_bot) stores normalized 1/0/NULL on v2.
        v2_bot_true, _ = _query_ids({"is_bot": {"values": ["true"]}}, "request_facts_v2")
        v2_bot_false, _ = _query_ids({"is_bot": {"values": ["0"]}}, "request_facts_v2")
        v2_bot_regex, _ = _query_ids({"is_bot": {"mode": "~", "values": ["^tr"]}}, "request_facts_v2")
        assert v2_bot_true == [_E1]
        assert v2_bot_false == [_E2]
        assert v2_bot_regex == [_E1]

        # Custom field SQL types (BIGINT / DOUBLE / BOOLEAN) on promoted typed columns work directly on v2.
        monkeypatch.setattr(
            _common,
            "_custom_filter_types",
            lambda _sid: {"bytes": "BIGINT", "edge_score": "DOUBLE", "is_ssl": "BOOLEAN"},
        )
        assert _query_ids({"bytes": {"values": [5000]}}, "request_facts_v2")[0] == [_E1]
        assert _query_ids({"bytes": {"mode": ">", "values": [6000]}}, "request_facts_v2")[0] == [_E2]
        assert _query_ids({"edge_score": {"values": [0.75]}}, "request_facts_v2")[0] == [_E1]
        assert _query_ids({"edge_score": {"mode": "exclude", "values": [0.75]}}, "request_facts_v2")[0] == [
            _E2,
            _E3,
            _E4,
        ]
        assert _query_ids({"is_ssl": {"values": ["1"]}}, "request_facts_v2")[0] == [_E1]
        assert _query_ids({"is_ssl": {"values": ["false"]}}, "request_facts_v2")[0] == [_E2]


def test_origin_and_dashboard_wave1a_v2_parity_on_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core.clickhouse.constants import REQUEST_FACTS_V2_STRING_CF_KEYS
    from backend.high_scale import dashboard as hs_dashboard
    from backend.high_scale import origin as hs_origin
    from backend.high_scale.archive import ServingWatermark
    from backend.high_scale.ingest_controller import HighScaleService
    from backend.models.analytics import AggregatesRequest, FieldValuesRequest, OriginAggregatesRequest

    with _isolated_chdb() as db:
        _exec_ddl_file(db, "publication_schema.sql", only_table="high_scale_batch_publications")
        _exec_ddl_file(db, "origin_schema.sql")
        _exec_ddl_file(db, "request_schema.sql", only_table="request_aggregates")
        seed_client = _EmbeddedMigrationClient(db)
        svc_id = "svc-w1a-e2e"
        start_iso, end_iso = _seed_v1_and_backfill_wave1a(db, seed_client, service_id=svc_id)

        client = _EmbeddedMigrationClient(db)
        wm = ServingWatermark(
            service_id=svc_id,
            domain="request",
            owner_epoch=1,
            coverage_start=datetime.fromisoformat(start_iso),
            coverage_end=datetime.fromisoformat(end_iso),
            last_accepted_cursor=None,
            last_archived_event_id=None,
            last_visible_event_id=None,
            exact=True,
        )
        service = HighScaleService(service_id=svc_id, client=client, cursor_secret=b"k" * 32, request_watermark=wm)
        hs_origin._origin_memo.cache.clear()
        hs_origin._legacy_requests_hour_cache.clear()
        hs_dashboard._dashboard_memo.cache.clear()
        hs_dashboard._header_metrics_cache._cache.clear()
        hs_dashboard._far_edges.clear()

        def _strip_timings(obj: Any) -> Any:
            if isinstance(obj, dict):
                return {
                    k: _strip_timings(v)
                    for k, v in obj.items()
                    if k not in ("section_timings", "debug_queries", "debug_calls", "debug_sqlite", "response_cache")
                }
            if isinstance(obj, list):
                return [_strip_timings(x) for x in obj]
            return obj

        def _has_row_pub_state(sql: str) -> bool:
            return any(
                tok in sql
                for tok in ("publication_state='visible'", "publication_state = 'visible'", "publication_state !=")
            )

        # 1. origin.py: _check_legacy_requests, _facts_scope_sql, and full origin_aggregates parity.
        all_sections = {
            "summary",
            "timeseries",
            "slow_urls",
            "status_codes",
            "path_breakdown",
            "pop_latency",
            "ip_health",
        }
        origin_req = OriginAggregatesRequest(
            filters={"status": {"values": ["200", "502"]}},
            bucket_minutes=1,
            slow_urls_min_requests=1,
        )
        monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
        client.executed.clear()
        assert hs_origin._check_legacy_requests(service, start_iso, end_iso, is_real_ch=False) == []
        assert "FROM request_facts " in client.executed[-1]
        v1_sum_scope = hs_origin._facts_scope_sql(service, start_iso, end_iso, None, summary_only=True)
        assert "FROM request_facts " in v1_sum_scope.base
        v1_origin = _strip_timings(
            hs_origin.origin_aggregates(service, origin_req, start_iso, end_iso, sections=all_sections)
        )

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        hs_origin._origin_memo.cache.clear()
        client.executed.clear()
        assert hs_origin._check_legacy_requests(service, start_iso, end_iso, is_real_ch=False) == []
        assert "FROM request_facts_v2 " in client.executed[-1]
        assert not _has_row_pub_state(client.executed[-1])
        assert hs_origin._check_legacy_requests(service, start_iso, end_iso, is_real_ch=True) == []
        v2_sum_scope = hs_origin._facts_scope_sql(service, start_iso, end_iso, None, summary_only=True)
        assert "FROM request_facts_v2 " in v2_sum_scope.base
        assert "`_cf_ottfb`" in v2_sum_scope.base
        assert "`_cf_ttfb`" in v2_sum_scope.base
        client.executed.clear()
        v2_origin = _strip_timings(
            hs_origin.origin_aggregates(service, origin_req, start_iso, end_iso, sections=all_sections)
        )
        assert v2_origin == v1_origin
        assert v2_origin["has_data"] is True
        # r2 has cache='HIT' and ottfb=NULL (origin='none'), so only r1 (ost=200) contributes to origin_error_rate.
        assert v2_origin["summary"]["origin_error_rate"] == pytest.approx(0.0)
        assert all("request_facts_v2" in q and not _has_row_pub_state(q) for q in client.executed)

        # Verify ottfb=NULL falls back to ttfb*1e6 when cache=HIT/MISS on v2, and edge_s uses multiIf on _cf_edge.
        monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
        v1_origin_all = _strip_timings(
            hs_origin.origin_aggregates(
                service,
                OriginAggregatesRequest(
                    filters={"cache": {"values": ["MISS", "HIT", "PASS"]}},
                    bucket_minutes=1,
                    slow_urls_min_requests=1,
                ),
                start_iso,
                end_iso,
                sections=all_sections,
            )
        )
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        v2_origin_all = _strip_timings(
            hs_origin.origin_aggregates(
                service,
                OriginAggregatesRequest(
                    filters={"cache": {"values": ["MISS", "HIT", "PASS"]}},
                    bucket_minutes=1,
                    slow_urls_min_requests=1,
                ),
                start_iso,
                end_iso,
                sections=all_sections,
            )
        )
        assert v2_origin_all == v1_origin_all
        # r1 contributes ottfb=12ms and r3 (ottfb=NULL, cache=MISS) falls back to ttfb=10ms; CH quantile returns 12ms.
        assert v2_origin_all["summary"]["total_misses"] == 2
        assert v2_origin_all["summary"]["ottfb_p50_ms"] == pytest.approx(12.0)
        assert v2_origin_all["path_breakdown"]["shielding_detected"] is False

        # 2. dashboard.py: _header_tables, _source_extents, _published_edge, _field_sql_column, metrics, exact cards.
        monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
        assert hs_dashboard._header_tables()["request"] == "request_facts"
        v1_ext = hs_dashboard._query_all_source_extents(client, svc_id, include_rum=False)

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        assert hs_dashboard._header_tables()["request"] == "request_facts_v2"
        client.executed.clear()
        v2_ext = hs_dashboard._query_all_source_extents(client, svc_id, include_rum=False)
        assert v2_ext == v1_ext
        assert v2_ext["request"][0] == 4
        assert all(not _has_row_pub_state(q) for q in client.executed)

        req_src = hs_dashboard._ExtentSource("request", "request_facts_v2", "request")
        client.executed.clear()
        edge_latest = hs_dashboard._published_edge(
            client, req_src, {"service_id": svc_id, "domain_0": "request"}, "domain_0", "DESC"
        )
        assert edge_latest is not None
        assert not _has_row_pub_state(client.executed[-1])

        assert hs_dashboard._field_sql_column("ip", table="request_facts_v2") == (
            hs_dashboard.REQUEST_FACTS_V2_CLIENT_IP_SQL
        )
        assert (
            hs_dashboard._field_sql_column("status", table="request_facts_v2") == "ifNull(toString(`_cf_status`), '')"
        )
        assert hs_dashboard._field_sql_column("edge", table="request_facts_v2").startswith("multiIf(`_cf_edge` = 1")
        assert hs_dashboard._field_sql_column("ttl", table="request_facts_v2").startswith(
            "ifNull(if(isFinite(`_cf_ttl`)"
        )
        assert hs_dashboard._field_sql_column("cache", table="request_facts_v2") == "custom_fields['cache']"
        assert hs_dashboard._field_sql_column("tenant_id", table="request_facts_v2") == "custom_fields['tenant_id']"

        # _client_ready_cf_keys and _all_fields_materialized recognize v2 typed columns as not needing Map rewrites.
        assert hs_dashboard._all_fields_materialized(
            ["status", "edge", "cache"],
            frozenset({"cache", "ngwaf_bot", "ngwaf_bot_category"}),
            include_bots=True,
            table="request_facts_v2",
        )
        assert not hs_dashboard._all_fields_materialized(
            ["status", "cache"],
            frozenset({"status"}),
            include_bots=False,
            table="request_facts_v2",
        )
        from tests.high_scale._ch_test_helpers import FakeRealCHClient

        fake_real = FakeRealCHClient(materialized_cf=True)
        assert (
            hs_dashboard._client_ready_cf_keys(fake_real, table="request_facts_v2") == REQUEST_FACTS_V2_STRING_CF_KEYS
        )

        # Every _facts_time_series metric matches v1 identically on chdb (both exact and real-CH TDigest modes).
        metrics = (
            "requests",
            "5xx",
            "4xx",
            "hit_rate",
            "p50_latency",
            "p95_latency",
            "p99_latency",
            "ttfb",
            "ttfb_ms",
            "req_size",
            "throughput",
        )
        v1_w, v1_p = hs_dashboard.request_filter_clauses({}, service_id=svc_id, table="request_facts")
        v2_w, v2_p = hs_dashboard.request_filter_clauses({}, service_id=svc_id, table="request_facts_v2")
        v1_full_w = " AND ".join([*hs_dashboard.visible_fact_clauses("request", table="request_facts"), *v1_w])
        v2_full_w = " AND ".join([*hs_dashboard.visible_fact_clauses("request", table="request_facts_v2"), *v2_w])
        v1_params = {"service_id": svc_id, **v1_p}
        v2_params = {"service_id": svc_id, **v2_p}
        for metric in metrics:
            v1_pts, v1_cnt = hs_dashboard._facts_time_series_with_count(
                service,
                start_iso,
                end_iso,
                "1 minute",
                metric,
                v1_full_w,
                v1_params,
                weighted=True,
                table="request_facts",
            )
            v2_pts, v2_cnt = hs_dashboard._facts_time_series_with_count(
                service,
                start_iso,
                end_iso,
                "1 minute",
                metric,
                v2_full_w,
                v2_params,
                weighted=True,
                table="request_facts_v2",
            )
            assert v2_cnt == v1_cnt == 5, f"weighted count mismatch for {metric}: {v2_cnt} vs {v1_cnt}"
            assert [(p.time, p.value) for p in v2_pts] == [(p.time, p.value) for p in v1_pts], (
                f"metric {metric} mismatch"
            )
            _, v2_tdigest = hs_dashboard._facts_time_series_exprs(
                "1 minute", metric, is_real_ch=True, table="request_facts_v2"
            )
            td_rows = client.execute(
                f"SELECT toStartOfMinute(event_timestamp) AS bucket_start, {v2_tdigest} AS value "
                f"FROM request_facts_v2 WHERE {v2_full_w} GROUP BY bucket_start ORDER BY bucket_start",
                v2_params,
            )
            assert len(td_rows) == 4

        # _exact_card_sql with weighted=True, prewhere=True, include_bots=True, and virtual_fields runs cleanly on v2.
        card_sql = hs_dashboard._exact_card_sql(
            ["status", "edge", "cache", "tenant_id"],
            v2_full_w,
            limit=10,
            prewhere=True,
            weighted=True,
            include_bots=True,
            include_totals=True,
            virtual_fields=(("waf_sig_ind", "waf_sig"),),
            table="request_facts_v2",
        )
        assert ", `_cf_sample_prob`" in card_sql
        assert "FROM request_facts_v2 " in card_sql
        card_rows = client.execute(card_sql, v2_params)
        by_field: dict[str, dict[str, int]] = {}
        for cr in card_rows:
            by_field.setdefault(cr["field_name"], {})[cr["v"]] = int(cr["c"])
        assert by_field["status"] == {"502": 2, "200": 1, "404": 1}
        assert by_field["edge"] == {"false": 2, "true": 2}
        assert by_field["waf_sig_ind"] == {"XSS": 4, "SQLI": 3}
        assert by_field["tenant_id"] == {"acme": 2, "beta": 2, "gamma": 1}

        # dashboard_aggregates (weighted filtered) and field_values match v1 identically.
        agg_req = AggregatesRequest(
            filters={"status": {"mode": "exclude", "values": ["999"]}},
            fields=["status", "edge", "ip", "ttl", "cache", "waf_sig_ind", "tenant_id"],
            chart_interval="1 minute",
            chart_metric="requests",
        )
        monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
        hs_dashboard._dashboard_memo.cache.clear()
        v1_agg = _strip_timings(hs_dashboard.dashboard_aggregates(service, agg_req, start_iso, end_iso).model_dump())

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        hs_dashboard._dashboard_memo.cache.clear()
        client.executed.clear()
        v2_agg = _strip_timings(hs_dashboard.dashboard_aggregates(service, agg_req, start_iso, end_iso).model_dump())
        assert v2_agg == v1_agg
        assert v2_agg["total_rows"] == 5
        assert v2_agg["approx"] is True
        assert all("request_facts_v2" in q and not _has_row_pub_state(q) for q in client.executed)

        for field_name in ("status", "edge", "ip", "ttl", "cache", "waf_sig_ind", "tenant_id"):
            fv_req = FieldValuesRequest(field=field_name, filters={"pop": {"values": ["SJC", "IAD", "FRA"]}})
            monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
            v1_fv = _strip_timings(hs_dashboard.field_values(service, fv_req, start_iso, end_iso).model_dump())
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
            client.executed.clear()
            v2_fv = _strip_timings(hs_dashboard.field_values(service, fv_req, start_iso, end_iso).model_dump())
            assert v2_fv == v1_fv, f"field_values mismatch for {field_name}"
            assert all("request_facts_v2" in q and not _has_row_pub_state(q) for q in client.executed)


def _strip_test_timings(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {
            k: _strip_test_timings(v)
            for k, v in obj.items()
            if k
            not in (
                "section_timings",
                "debug_queries",
                "debug_calls",
                "debug_sqlite",
                "debug_postgres",
                "_debug_postgres",
                "response_cache",
                "cache_state",
                "is_cached",
                "cached_at",
                "query_ms",
            )
        }
    if isinstance(obj, list):
        return [_strip_test_timings(x) for x in obj]
    return obj


def _has_row_pub_state(sql: str) -> bool:
    return any(
        tok in sql for tok in ("publication_state='visible'", "publication_state = 'visible'", "publication_state !=")
    )


def _seed_v1_and_backfill_wave1b(
    db: Any, client: _EmbeddedMigrationClient, *, service_id: str
) -> tuple[str, str, datetime, datetime]:
    from backend.high_scale.capture import capture_mask

    now = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
    h1 = now - timedelta(hours=1)
    retrans_mask = capture_mask("retrans_verified")

    def _row(
        idx: int,
        ts: str,
        bid: str,
        *,
        pub: str = "visible",
        country: str = "US",
        url: str = "/img/hero.png",
        cf: dict[str, str],
        capture_v1: int = 0xFFFFFFFF,
    ) -> dict[str, Any]:
        eid = f"bbbbbbbb-bbbb-4bbb-8bbb-{idx:012d}"
        overrides: dict[str, Any] = {
            "publication_state": pub,
            "client_ip": "1.2.3.4",
            "country": country,
            "url": url,
            "capture_v1": capture_v1 | retrans_mask,
            "custom_fields": cf,
        }
        for k, v in cf.items():
            if f"_cf_{k}" in mig.REQUEST_FACTS_V2_COLUMNS:
                overrides[f"_cf_{k}"] = v
        return _base_v1_row(service_id, eid, ts, bid, **overrides)

    rows: list[dict[str, Any]] = []
    # 12 edge rows across 2 ASNs and 2 POPs so top_urls (>5) and top_asns (>10) emit rows.
    for i in range(1, 13):
        minute = 10 + (i % 5)
        sec = (i * 4) % 60
        ts = h1.strftime(f"%Y-%m-%d %H:{minute:02d}:{sec:02d}.250")
        is_hit = i % 3 == 0
        is_edge_pair = i <= 4
        cf: dict[str, str] = {
            "cache": "HIT" if is_hit else ("PASS" if i % 4 == 0 else "MISS"),
            "pop": "SJC" if i % 2 == 1 else "IAD",
            "city": "San Jose" if i % 2 == 1 else "Ashburn",
            "region": "California" if i % 2 == 1 else "Virginia",
            "metro": "807" if i % 2 == 1 else "511",
            "lat": "37.3382" if i % 2 == 1 else "39.0438",
            "lon": "-121.8863" if i % 2 == 1 else "-77.4874",
            "asn": "64500",
            "c_speed": "broadband" if i % 2 == 1 else "mobile",
            "status": "502" if i == 5 else ("404" if i == 6 else "200"),
            "tcp_rtt": str(20_000 + i * 2_000),
            "rtt_min": str(15_000 + i * 1_000),
            "rtt_var": str(2_000 + i * 200),
            "ploss": str(round(0.01 * (i % 4), 4)),
            "ttfb": str(round(0.015 + i * 0.002, 4)),
            "elapsed": str(30_000 + i * 5_000),
            "resp_bytes": "0" if i == 2 else str(60_000 + i * 1000),
            "bytes": str(99_000 + i * 100),
            "edge": "true" if i <= 10 else "false",
            "is_shield": "true" if i in (9, 10) else "false",
            "rid": f"rid-{i}" if is_edge_pair else "",
            "prid": f"rid-{i}" if i in (11, 12) else "",
            "proto": "HTTP/3" if i % 3 == 0 else ("HTTP/2" if i % 3 == 1 else "HTTP/1.1"),
            "protocol": "h2",
            "transport": "tcp" if i % 2 == 1 else "quic",
            "retrans": str(2 if i in (1, 3) else 0),
            "delivery_rate": str(1_000_000 + i * 100_000),
            "ttl": str([30, 120, 7200, 90000][i % 4]),
            "is_ssl": "true" if i % 3 == 0 else ("false" if i % 3 == 1 else ""),
            "tls_version": "1.3" if i % 2 == 0 else "",
            "is_ipv6": "true" if i % 4 == 0 else ("false" if i % 4 == 1 else ""),
            "ipv6": "true" if i % 4 == 2 else "false",
            "waf": "true" if i in (1, 2, 3, 4) else ("false" if i in (5, 6) else ""),
            "waf_resp": "406" if i == 1 else ("200" if i == 2 else ""),
            "waf_sig": (
                "SQLI, VERIFIED-BOT.google" if i == 1 else ("XSS" if i == 3 else ("BOT-ANALYSIS" if i == 4 else ""))
            ),
            "_bot_name": "Googlebot" if i in (1, 2) else "",
            "ua": "Mozilla/5.0 TestAgent",
            "resp_header_content_type": "image/jpeg" if i in (1, 2) else "",
            "content_type": "image/webp" if i in (3, 4) else "text/html",
            "io_output_format": "webp" if i in (3, 4) else "",
            "ofmt": "avif" if i == 5 else "",
            "io_input_format": "jpeg" if i in (3, 4) else "",
            "ifmt": "png" if i == 5 else "",
            "io_input_bytes": "80000" if i in (3, 4, 5) else "",
            "io_output_bytes": "20000" if i in (3, 4, 5) else "",
        }
        if i <= 4:
            cf["ottfb"] = str(8_000 + i * 1_000) if i != 2 else ""
            cf["ottlb"] = str(15_000 + i * 1_000) if i != 2 else ""
        if i == 7:
            # Explicit NULLs across typed columns (absent keys).
            for k in (
                "tcp_rtt",
                "rtt_min",
                "rtt_var",
                "ploss",
                "status",
                "asn",
                "ttfb",
                "elapsed",
                "resp_bytes",
                "edge",
                "is_shield",
                "metro",
                "lat",
                "lon",
                "delivery_rate",
                "retrans",
                "ttl",
                "is_ssl",
                "is_ipv6",
                "ipv6",
                "waf",
                "waf_resp",
            ):
                cf.pop(k, None)
        if i in (11, 12):
            # Shield legs paired with edges rid-1 and rid-2.
            cf["prid"] = f"rid-{i - 10}"
            cf["pop"] = "ORD"
            cf["edge"] = "false"
            cf["ottfb"] = "3000"
            cf["ottlb"] = "6000"
        url = "/img/hero.png" if i <= 7 else "/api/data"
        country = "US" if i % 2 == 1 else "CA"
        rows.append(_row(i, ts, _B1, country=country, url=url, cf=cf))

    # Unpublished batch row that must never appear on v1 or v2.
    rows.append(
        _row(
            99,
            h1.strftime("%Y-%m-%d %H:12:00.000"),
            _B2,
            pub="pending",
            url="/hidden",
            cf={
                "cache": "MISS",
                "pop": "FRA",
                "asn": "64599",
                "status": "503",
                "tcp_rtt": "999000",
                "ttfb": "9.0",
                "elapsed": "999000",
                "resp_bytes": "999999",
                "edge": "false",
                "prid": "hidden-prid",
            },
        )
    )
    _insert_v1_rows(db, rows)
    _seed_publication(db, service_id, _B1, "visible")
    _seed_publication(db, service_id, _B2, "pending")
    report = mig.backfill_request_facts_v2(client, start=h1, end=now, now=now, apply=True)
    assert report.ok is True
    _strip_v2_typed_custom_fields(db)
    return h1.isoformat(), now.isoformat(), h1, now


def test_wave1b_v1_sql_unchanged_when_flag_false(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import network as hs_network
    from backend.high_scale import performance as hs_perf

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    assert hs_network._base_where() == hs_network._BASE_WHERE
    assert hs_network._rtt_filter() == hs_network._RTT_FILTER
    assert hs_network._ch_fact_query("count()", "1=1") == "SELECT count() FROM request_facts WHERE 1=1"
    assert hs_perf._elapsed_us_expr() == hs_perf._ELAPSED_US
    assert hs_perf._elapsed_ms_expr() == hs_perf._ELAPSED_MS
    assert hs_perf._ttfb_ms_expr() == hs_perf._TTFB_MS
    assert hs_perf._ottfb_us_expr() == "toFloat64OrNull(custom_fields['ottfb'])"
    assert hs_perf._ottlb_us_expr() == "toFloat64OrNull(custom_fields['ottlb'])"
    assert hs_perf._ttl_float_expr() == "toFloat64OrNull(custom_fields['ttl'])"
    assert hs_perf._asn_key_expr() == "custom_fields['asn']"
    assert "request_facts" in hs_network._base_where(
        "request_facts"
    ) or "publication_state='visible'" in hs_network._base_where("request_facts")


def test_network_wave1b_v2_parity_on_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core.clickhouse.constants import REQUEST_FACTS_V2_STRING_CF_KEYS
    from backend.high_scale import network as hs_network
    from backend.high_scale.archive import ServingWatermark
    from backend.high_scale.ingest_controller import HighScaleService
    from backend.models.analytics import NetworkBundleRequest, NetworkHealthRequest, NetworkQualityRequest

    with _isolated_chdb() as db:
        _exec_ddl_file(db, "publication_schema.sql", only_table="high_scale_batch_publications")
        _exec_ddl_file(db, "network_schema.sql")
        _exec_ddl_file(db, "request_schema.sql", only_table="request_aggregates")
        seed_client = _EmbeddedMigrationClient(db)
        svc_id = "svc-w1b-net"
        start_iso, end_iso, start_dt, end_dt = _seed_v1_and_backfill_wave1b(db, seed_client, service_id=svc_id)

        client = _EmbeddedMigrationClient(db)
        wm = ServingWatermark(
            service_id=svc_id,
            domain="request",
            owner_epoch=1,
            coverage_start=start_dt,
            coverage_end=end_dt,
            last_accepted_cursor=None,
            last_archived_event_id=None,
            last_visible_event_id=None,
            exact=True,
        )
        service = HighScaleService(service_id=svc_id, client=client, cursor_secret=b"k" * 32, request_watermark=wm)
        typed_cf_banned = tuple(
            f"custom_fields['{k}']"
            for k in (
                "tcp_rtt",
                "rtt_min",
                "rtt_var",
                "ploss",
                "status",
                "asn",
                "ttfb",
                "elapsed",
                "resp_bytes",
                "edge",
                "ottfb",
                "metro",
                "lat",
                "lon",
                "delivery_rate",
                "retrans",
            )
        )
        assert not any(k.split("'")[1] in REQUEST_FACTS_V2_STRING_CF_KEYS for k in typed_cf_banned)

        def _assert_v2_queries(queries: list[str]) -> None:
            fact_queries = [q for q in queries if "request_facts" in q]
            assert fact_queries, f"expected request_facts_v2 queries, got: {queries}"
            for q in fact_queries:
                assert "FROM request_facts " not in q, q
                assert "request_facts_v2" in q, q
                for branch in q.split(" UNION ALL "):
                    if "request_facts_v2" in branch:
                        assert not _has_row_pub_state(branch), branch
                for bad in typed_cf_banned:
                    assert bad not in q, f"typed key leaked into v2 SQL: {bad} in {q}"

        for real_ch_mode in (False, True):
            monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda _c, m=real_ch_mode: m)
            flt = {"country": {"values": ["US", "CA"]}}
            health_req = NetworkHealthRequest(bucket_seconds=300, top_n=10, filters=flt)
            health_asn_req = NetworkHealthRequest(bucket_seconds=300, top_n=10, map_asn="64500")
            quality_req = NetworkQualityRequest(region_country="US", filters=flt)

            monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
            hs_network._invalidate_network_caches("all")
            hs_network._network_memo.cache.clear()
            v1_shield = _strip_test_timings(
                hs_network._shielding_analysis(service, start_dt, end_dt, None).model_dump()
            )
            v1_health = _strip_test_timings(
                hs_network.network_health(service, health_req, start_iso, end_iso).model_dump()
            )
            v1_health_asn = _strip_test_timings(
                hs_network.network_health(service, health_asn_req, start_iso, end_iso).model_dump()
            )
            v1_quality = _strip_test_timings(
                hs_network.network_quality(service, quality_req, start_iso, end_iso).model_dump()
            )
            v1_pop = _strip_test_timings(hs_network.get_pop_health(service, start_dt, end_dt, filters=flt).model_dump())
            v1_pop_unflt = _strip_test_timings(hs_network.get_pop_health(service, start_dt, end_dt).model_dump())
            v1_transport = _strip_test_timings(
                hs_network.get_transport_metrics(service, start_iso, end_iso, flt).model_dump()
            )

            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
            hs_network._invalidate_network_caches("all")
            hs_network._network_memo.cache.clear()

            client.executed.clear()
            v2_shield = _strip_test_timings(
                hs_network._shielding_analysis(service, start_dt, end_dt, None).model_dump()
            )
            _assert_v2_queries(client.executed)
            assert v2_shield == v1_shield
            assert v2_shield["has_data"] is True

            client.executed.clear()
            v2_health = _strip_test_timings(
                hs_network.network_health(service, health_req, start_iso, end_iso).model_dump()
            )
            _assert_v2_queries(client.executed)
            assert v2_health == v1_health
            assert v2_health["has_data"] is True

            client.executed.clear()
            v2_health_asn = _strip_test_timings(
                hs_network.network_health(service, health_asn_req, start_iso, end_iso).model_dump()
            )
            _assert_v2_queries(client.executed)
            assert v2_health_asn == v1_health_asn

            client.executed.clear()
            v2_quality = _strip_test_timings(
                hs_network.network_quality(service, quality_req, start_iso, end_iso).model_dump()
            )
            _assert_v2_queries(client.executed)
            assert v2_quality == v1_quality
            assert len(v2_quality["scatter"]) > 0

            client.executed.clear()
            v2_pop = _strip_test_timings(hs_network.get_pop_health(service, start_dt, end_dt, filters=flt).model_dump())
            _assert_v2_queries(client.executed)
            assert v2_pop == v1_pop
            assert len(v2_pop["data"]) > 0

            client.executed.clear()
            v2_pop_unflt = _strip_test_timings(hs_network.get_pop_health(service, start_dt, end_dt).model_dump())
            _assert_v2_queries(client.executed)
            assert v2_pop_unflt == v1_pop_unflt

            client.executed.clear()
            v2_transport = _strip_test_timings(
                hs_network.get_transport_metrics(service, start_iso, end_iso, flt).model_dump()
            )
            _assert_v2_queries(client.executed)
            assert v2_transport == v1_transport
            assert v2_transport["total_requests"] == 12

        # Memo / cache keys isolate v1 vs v2.
        monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
        k_v1 = hs_network._pop_fact_key(service, start_dt, end_dt, None)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        k_v2 = hs_network._pop_fact_key(service, start_dt, end_dt, None)
        assert k_v1 is not None and k_v2 is not None and k_v1 != k_v2
        assert k_v2[-1] == "request_facts_v2"
        assert k_v1[-1] != "request_facts_v2"
        monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda _c: False)
        bundle = hs_network.network_bundle(service, NetworkBundleRequest(), start_iso, end_iso)
        assert bundle.transport is not None and bundle.transport.total_requests == 12


def test_performance_wave1b_v2_parity_on_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import performance as hs_perf
    from backend.high_scale.archive import ServingWatermark
    from backend.high_scale.ingest_controller import HighScaleService
    from backend.models.analytics import PerformanceRequest, ValueSummaryRequest

    with _isolated_chdb() as db:
        _exec_ddl_file(db, "publication_schema.sql", only_table="high_scale_batch_publications")
        _exec_ddl_file(db, "performance_schema.sql")
        _exec_ddl_file(db, "request_schema.sql", only_table="request_aggregates")
        seed_client = _EmbeddedMigrationClient(db)
        svc_id = "svc-w1b-perf"
        start_iso, end_iso, start_dt, end_dt = _seed_v1_and_backfill_wave1b(db, seed_client, service_id=svc_id)

        client = _EmbeddedMigrationClient(db)
        wm = ServingWatermark(
            service_id=svc_id,
            domain="request",
            owner_epoch=1,
            coverage_start=start_dt,
            coverage_end=end_dt,
            last_accepted_cursor=None,
            last_archived_event_id=None,
            last_visible_event_id=None,
            exact=True,
        )
        service = HighScaleService(service_id=svc_id, client=client, cursor_secret=b"k" * 32, request_watermark=wm)
        typed_cf_banned = tuple(
            f"custom_fields['{k}']"
            for k in (
                "elapsed",
                "ttfb",
                "ottfb",
                "ottlb",
                "asn",
                "ttl",
                "is_shield",
                "edge",
                "waf",
                "waf_resp",
                "resp_bytes",
                "bytes",
                "is_ssl",
                "is_ipv6",
                "ipv6",
            )
        )
        ready_calls: list[str | None] = []

        def _ready_cf_keys(*, table: str | None = None) -> frozenset[str]:
            ready_calls.append(table)
            return (
                frozenset({"proto", "tls_version", "is_shield", "resp_bytes", "is_ipv6"})
                if table == "request_facts_v2"
                else frozenset({"proto", "tls_version"})
            )

        client._ready_materialized_cf_keys = _ready_cf_keys  # type: ignore[attr-defined]

        def _assert_v2_queries(queries: list[str]) -> None:
            fact_queries = [q for q in queries if "request_facts" in q]
            assert fact_queries, f"expected request_facts_v2 queries, got: {queries}"
            for q in fact_queries:
                assert "FROM request_facts " not in q, q
                assert "request_facts_v2" in q, q
                for branch in q.split(" UNION ALL "):
                    if "request_facts_v2" in branch:
                        assert not _has_row_pub_state(branch), branch
                for bad in typed_cf_banned:
                    assert bad not in q, f"typed key leaked into v2 SQL: {bad} in {q}"

        flt = {"country": {"values": ["US", "CA"]}}
        perf_req = PerformanceRequest(filters=flt, sort_by="p95")
        val_sections = {"overview", "caching", "security", "bots", "performance", "network", "io"}
        val_req = ValueSummaryRequest(filters=flt, chart_interval="1 hour")
        partial_start = (start_dt + timedelta(seconds=15)).isoformat()
        partial_end = (end_dt - timedelta(seconds=15)).isoformat()

        for real_ch_mode in (False, True):
            monkeypatch.setattr(hs_perf, "is_real_clickhouse_client", lambda _c, m=real_ch_mode: m)

            monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
            hs_perf._perf_memo.cache.clear()
            v1_edge_where, _ = hs_perf._facts_where(
                svc_id, partial_start, partial_end, {}, end_inclusive=False, table="request_facts"
            )
            assert "publication_state='visible'" in v1_edge_where
            v1_perf = _strip_test_timings(
                hs_perf.performance_aggregates(service, perf_req, start_iso, end_iso).model_dump()
            )
            v1_hist_url = hs_perf._facts_histogram_percentile_rows(
                service,
                marker="u",
                dimension="url",
                start_time=start_iso,
                end_time=end_iso,
                sort_column="p95_ms",
                min_requests=5,
            )
            v1_hist_batch = hs_perf._facts_histogram_percentile_batch(
                service,
                dimensions=["url", "asn"],
                start_time=start_iso,
                end_time=end_iso,
                sort_column="p95_ms",
            )
            v1_val = _strip_test_timings(
                hs_perf.value_summary(service, val_req, start_iso, end_iso, sections=val_sections).model_dump()
            )
            v1_io_only = _strip_test_timings(
                hs_perf.value_summary(service, val_req, start_iso, end_iso, sections={"io"}).model_dump()
            )

            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
            hs_perf._perf_memo.cache.clear()
            ready_calls.clear()

            _, v2_edges = hs_perf._performance_sources(svc_id, partial_start, partial_end, {})
            assert v2_edges is not None and not _has_row_pub_state(v2_edges.where)

            client.executed.clear()
            v2_perf = _strip_test_timings(
                hs_perf.performance_aggregates(service, perf_req, start_iso, end_iso).model_dump()
            )
            _assert_v2_queries(client.executed)
            assert v2_perf == v1_perf
            assert len(v2_perf["top_urls"]) > 0
            assert len(v2_perf["top_asns"]) > 0
            assert len(v2_perf["ttl_dist"]) > 0
            assert v2_perf["waterfall"]["total_requests"] > 0

            client.executed.clear()
            v2_hist_url = hs_perf._facts_histogram_percentile_rows(
                service,
                marker="u",
                dimension="url",
                start_time=start_iso,
                end_time=end_iso,
                sort_column="p95_ms",
                min_requests=5,
            )
            v2_hist_batch = hs_perf._facts_histogram_percentile_batch(
                service,
                dimensions=["url", "asn"],
                start_time=start_iso,
                end_time=end_iso,
                sort_column="p95_ms",
            )
            _assert_v2_queries(client.executed)
            assert v2_hist_url == v1_hist_url
            assert v2_hist_batch == v1_hist_batch

            client.executed.clear()
            v2_val = _strip_test_timings(
                hs_perf.value_summary(service, val_req, start_iso, end_iso, sections=val_sections).model_dump()
            )
            _assert_v2_queries(client.executed)
            assert v2_val == v1_val
            assert v2_val["overview"]["total_requests"] == 12
            assert v2_val["security"]["waf_blocked"] == 1
            assert v2_val["security"]["waf_logged"] == 1
            assert v2_val["security"]["waf_passed"] == 1
            assert v2_val["io"]["io_transforms"] == 3
            if real_ch_mode:
                assert ready_calls == ["request_facts_v2"]
                assert any("coalesce(`_cf_resp_bytes`, `_cf_bytes`)" in q for q in client.executed)
                assert any("coalesce(`_cf_is_ipv6`, `_cf_ipv6`)" in q for q in client.executed)
                assert any("`_cf_is_shield`" in q and "`_cf_edge`" in q for q in client.executed)

            client.executed.clear()
            v2_io_only = _strip_test_timings(
                hs_perf.value_summary(service, val_req, start_iso, end_iso, sections={"io"}).model_dump()
            )
            _assert_v2_queries(client.executed)
            assert v2_io_only == v1_io_only


def test_migration_disables_cf_rewrite_preserving_legacy_ts_ms_parity() -> None:
    from backend.core.clickhouse.client import rewrite_materialized_cf_sql

    class _RewritingMigrationClient(_EmbeddedMigrationClient):
        def __init__(self, db: Any) -> None:
            super().__init__(db)
            self.calls: list[tuple[str, bool]] = []

        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            rewrite_cf: bool = True,
        ) -> list[dict[str, Any]]:
            self.calls.append((sql, rewrite_cf))
            effective_sql = (
                rewrite_materialized_cf_sql(sql, params, table=mig.SOURCE_TABLE)
                if rewrite_cf and f"FROM {mig.SOURCE_TABLE}" in sql
                else sql
            )
            return super().execute(effective_sql, params)

    with _isolated_chdb() as db:
        client = _RewritingMigrationClient(db)
        now = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
        base_dt = now - timedelta(hours=1)
        base_ms = int(base_dt.timestamp() * 1000)

        # Pre-promotion row: _cf_ts_ms is empty and ts_ms only lives in custom_fields.
        _insert_v1_rows(
            db,
            [
                _base_v1_row(
                    "svc-cf",
                    _E1,
                    base_dt.strftime("%Y-%m-%d %H:%M:%S.000"),
                    _B1,
                    _cf_ts_ms="",
                    custom_fields={"ts_ms": str(base_ms + 456)},
                )
            ],
        )

        # Insert using unrewritten SQL first so v2 holds the recovered sub-second timestamp.
        db.query(
            f"INSERT INTO {mig.TARGET_TABLE} ({mig._TARGET_COLUMNS_SQL}) "
            f"SELECT {mig._INSERT_SELECT_SQL} FROM {mig.SOURCE_TABLE}"
        )
        v2_rows = _query_json(db, f"SELECT toUnixTimestamp64Milli(event_timestamp) AS ts_ms FROM {mig.TARGET_TABLE}")
        assert int(v2_rows[0]["ts_ms"]) == base_ms + 456

        # Sanity-check that rewrite_cf=True would indeed break the legacy ts_ms fallback expression.
        broken_sql = rewrite_materialized_cf_sql(mig._V1_ROW_HASH_SQL, table=mig.SOURCE_TABLE)
        assert "custom_fields['ts_ms']" not in broken_sql

        parity = mig.verify_parity(client, service_id="svc-cf", start=base_dt, end=now, now=now)
        assert parity.ok is True
        assert parity.mismatches == ()
        assert client.calls
        assert all(rewrite_cf is False for _, rewrite_cf in client.calls)

        client.calls.clear()
        db.query(f"TRUNCATE TABLE {mig.TARGET_TABLE}")
        report = mig.backfill_request_facts_v2(
            client, service_id="svc-cf", start=base_dt, end=now, now=now, apply=True, verify=True
        )
        assert report.ok is True
        assert len(client.calls) >= 4
        assert all(rewrite_cf is False for _, rewrite_cf in client.calls)
        reloaded = _query_json(db, f"SELECT toUnixTimestamp64Milli(event_timestamp) AS ts_ms FROM {mig.TARGET_TABLE}")
        assert int(reloaded[0]["ts_ms"]) == base_ms + 456


def test_cf_metro_uint32_backfill_parity_and_ready_type_check() -> None:
    from backend.high_scale.archive.clickhouse_batch import ClickHouseBatchAdapter

    with _isolated_chdb() as db:
        client = _EmbeddedMigrationClient(db)
        now = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
        h1 = now - timedelta(hours=1)
        ts = h1.strftime("%Y-%m-%d %H:10:00.123")
        _insert_v1_rows(
            db,
            [
                _base_v1_row("svc-metro", _E1, ts, _B1, _cf_metro="826047", custom_fields={"metro": "826047"}),
                _base_v1_row("svc-metro", _E2, ts, _B1, _cf_metro="4294967295", custom_fields={"metro": "4294967295"}),
                _base_v1_row("svc-metro", _E3, ts, _B1, _cf_metro="", custom_fields={}),
            ],
        )
        report = mig.backfill_request_facts_v2(client, start=h1, end=now, now=now, apply=True, verify=True)
        assert report.ok is True
        rows = {
            r["event_id"]: r["_cf_metro"]
            for r in _query_json(db, f"SELECT toString(event_id) AS event_id, `_cf_metro` FROM {mig.TARGET_TABLE}")
        }
        assert rows == {_E1: 826047, _E2: 4294967295, _E3: None}
        assert ClickHouseBatchAdapter(client)._request_facts_v2_ready() is True

    class _StaticColsClient:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self._rows = rows

        def execute(self, _sql: str) -> list[dict[str, Any]]:
            return self._rows

    # Must fail closed when _cf_metro is still Nullable(UInt16) or type metadata is absent.
    with _isolated_chdb() as db:
        desc = _query_json(db, f"DESCRIBE TABLE {mig.TARGET_TABLE}")
    valid_cols = [{"name": r["name"], "type": r["type"]} for r in desc]
    stale_mat_probe_cols = [
        {"name": r["name"], "type": r["type"], "default_kind": "MATERIALIZED"}
        if r["name"] == mig.URL_IS_PROBE_COLUMN
        else {"name": r["name"], "type": r["type"]}
        for r in desc
    ]
    stale_metro_cols = [
        {"name": r["name"], "type": "Nullable(UInt16)" if r["name"] == "_cf_metro" else r["type"]} for r in valid_cols
    ]
    no_type_cols = [{"name": r["name"]} for r in valid_cols]
    assert ClickHouseBatchAdapter(_StaticColsClient(valid_cols))._request_facts_v2_ready() is True
    assert ClickHouseBatchAdapter(_StaticColsClient(stale_mat_probe_cols))._request_facts_v2_ready() is False
    assert ClickHouseBatchAdapter(_StaticColsClient(stale_metro_cols))._request_facts_v2_ready() is False
    assert ClickHouseBatchAdapter(_StaticColsClient(no_type_cols))._request_facts_v2_ready() is False


def test_request_facts_v2_columns_are_all_allowlisted_for_rowbinary() -> None:
    from backend.core.clickhouse.constants import CLICKHOUSE_TABLE_COLUMNS

    cols = mig.REQUEST_FACTS_V2_COLUMNS
    assert len(set(cols)) == len(cols)
    missing = set(cols) - set(CLICKHOUSE_TABLE_COLUMNS[mig.TARGET_TABLE])
    assert not missing, f"REQUEST_FACTS_V2_COLUMNS missing from CLICKHOUSE_TABLE_COLUMNS: {sorted(missing)}"


def test_pack_batch_chunks_greedy_and_oversized_single_batch() -> None:
    assert mig.MAX_INSERT_CHUNK_ROWS == 100_000
    assert mig._pack_batch_chunks([]) == []
    assert mig._pack_batch_chunks(
        [
            (_B1, 150_000),
            (_B2, 60_000),
            (_B3, 50_000),
            (_B4, 40_000),
            ("55555555-5555-4555-8555-555555555555", 30_000),
        ]
    ) == [
        [_B1],
        [_B2, _B4],
        [_B3, "55555555-5555-4555-8555-555555555555"],
    ]
    with pytest.raises(ValueError, match="max_rows"):
        mig._pack_batch_chunks([(_B1, 1)], max_rows=0)


def test_backfill_chunks_inserts_keeps_oversized_batch_intact_and_recovers_partial_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    b5 = "55555555-5555-4555-8555-555555555555"
    monkeypatch.setattr(mig, "MAX_INSERT_CHUNK_ROWS", 3)

    with _isolated_chdb() as db:
        now = datetime(2026, 12, 25, 14, 0, tzinfo=UTC)
        h1 = now - timedelta(hours=1)
        ts = h1.strftime("%Y-%m-%d %H:10:00.123")
        # _B1: 4 rows (oversized > 3, must execute alone); _B2: 2, _B3: 2, _B4: 1, b5: 1.
        _insert_v1_rows(
            db,
            [
                _base_v1_row("svc-chunk", str(uuid4()), ts, _B1, line_ordinal=1),
                _base_v1_row("svc-chunk", str(uuid4()), ts, _B1, line_ordinal=2),
                _base_v1_row("svc-chunk", str(uuid4()), ts, _B1, line_ordinal=3),
                _base_v1_row("svc-chunk", str(uuid4()), ts, _B1, line_ordinal=4),
                _base_v1_row("svc-chunk", str(uuid4()), ts, _B2, line_ordinal=1),
                _base_v1_row("svc-chunk", str(uuid4()), ts, _B2, line_ordinal=2),
                _base_v1_row("svc-chunk", str(uuid4()), ts, _B3, line_ordinal=1),
                _base_v1_row("svc-chunk", str(uuid4()), ts, _B3, line_ordinal=2),
                _base_v1_row("svc-chunk", str(uuid4()), ts, _B4, line_ordinal=1),
                _base_v1_row("svc-chunk", str(uuid4()), ts, b5, line_ordinal=1),
            ],
        )

        # Simulate failure on the 2nd INSERT chunk, then verify retry finishes cleanly with zero duplicates.
        base_client = _EmbeddedMigrationClient(db)
        insert_sqls: list[str] = []
        fail_on_second = True

        class _FlakyInsertClient:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                nonlocal fail_on_second
                if sql.startswith("INSERT INTO"):
                    insert_sqls.append(sql)
                    if fail_on_second and len(insert_sqls) == 2:
                        fail_on_second = False
                        raise RuntimeError("simulated mid-chunk insert failure")
                return base_client.execute(sql, params)

        client = _FlakyInsertClient()
        with pytest.raises(RuntimeError, match="simulated mid-chunk insert failure"):
            mig.backfill_request_facts_v2(client, start=h1, end=now, now=now, apply=True)

        assert len(insert_sqls) == 2
        assert f"batch_id = toUUID('{_B1}')" in insert_sqls[0]
        for other in (_B2, _B3, _B4, b5):
            assert other not in insert_sqls[0]
        assert _table_count(db, mig.TARGET_TABLE) == 4

        insert_sqls.clear()
        report = mig.backfill_request_facts_v2(client, start=h1, end=now, now=now, apply=True, verify=True)
        assert report.ok is True
        assert report.parity is not None and report.parity.ok is True
        assert _table_count(db, mig.TARGET_TABLE) == 10
        assert len(insert_sqls) == 2
        batch_counts = {_B1: 4, _B2: 2, _B3: 2, _B4: 1, b5: 1}
        for sql in insert_sqls:
            assert _B1 not in sql
            matched = [bid for bid in batch_counts if bid in sql]
            assert sum(batch_counts[bid] for bid in matched) <= 3

        insert_sqls.clear()
        rerun = mig.backfill_request_facts_v2(client, start=h1, end=now, now=now, apply=True, verify=True)
        assert rerun.ok is True
        assert insert_sqls == []
        assert sum(c.applied for c in rerun.chunks) == 0
        assert _table_count(db, mig.TARGET_TABLE) == 10


def test_legacy_string_to_lc_transition_compat_and_rowbinary_parity() -> None:
    import ipaddress
    import tempfile

    from backend.core.clickhouse.rowbinary import encode_rowbinary
    from backend.high_scale.archive.clickhouse_batch import ClickHouseBatchAdapter

    lc_restored = ("_cf_ja3", "_cf_ja4", "_cf_referer", "_cf_tls_ciphers_sha", "_cf_ua")
    assert mig.REQUEST_FACTS_V2_LEGACY_STRING_TO_LC_COLUMNS == frozenset(lc_restored)
    for col in lc_restored:
        assert col in mig._CF_KEEP_LC
        assert col not in mig._CF_LC_TO_STRING
        assert mig.REQUEST_FACTS_V2_COLUMN_TYPES[col] == "LowCardinality(String)"

    class _StaticColsClient:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self._rows = rows

        def execute(self, _sql: str) -> list[dict[str, Any]]:
            return self._rows

    with _isolated_chdb() as db:
        desc = _query_json(db, f"DESCRIBE TABLE {mig.TARGET_TABLE}")
    valid_cols = [{"name": r["name"], "type": r["type"]} for r in desc]
    legacy_string_cols = [
        {"name": r["name"], "type": "String" if r["name"] in lc_restored else r["type"]} for r in valid_cols
    ]
    assert ClickHouseBatchAdapter(_StaticColsClient(valid_cols))._request_facts_v2_ready() is True
    assert ClickHouseBatchAdapter(_StaticColsClient(legacy_string_cols))._request_facts_v2_ready() is True

    # Each single legacy column still as String is accepted, while wrong types or non-legacy drift fail closed.
    for col in lc_restored:
        single_legacy = [{"name": r["name"], "type": "String" if r["name"] == col else r["type"]} for r in valid_cols]
        assert ClickHouseBatchAdapter(_StaticColsClient(single_legacy))._request_facts_v2_ready() is True
        bad_nullable = [
            {"name": r["name"], "type": "Nullable(String)" if r["name"] == col else r["type"]} for r in valid_cols
        ]
        assert ClickHouseBatchAdapter(_StaticColsClient(bad_nullable))._request_facts_v2_ready() is False
        missing_col = [r for r in valid_cols if r["name"] != col]
        assert ClickHouseBatchAdapter(_StaticColsClient(missing_col))._request_facts_v2_ready() is False

    for strict_col, bad_type in (
        ("_cf_pop", "String"),
        ("_cf_host", "String"),
        ("_cf_cid", "LowCardinality(String)"),
    ):
        drifted = [{"name": r["name"], "type": bad_type if r["name"] == strict_col else r["type"]} for r in valid_cols]
        assert ClickHouseBatchAdapter(_StaticColsClient(drifted))._request_facts_v2_ready() is False

    # Verify RowBinary (_enc_str) roundtrip directly into LowCardinality(String) and across ALTER from String.
    def _rb_row(event_id: str, values: dict[str, Any]) -> tuple[Any, ...]:
        ts = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
        nullable_cols = (
            set(mig._CF_NULLABLE_UINT8)
            | set(mig._CF_NULLABLE_UINT16)
            | set(mig._CF_NULLABLE_UINT32)
            | set(mig._CF_NULLABLE_UINT64)
            | set(mig._CF_NULLABLE_INT64)
            | set(mig._CF_NULLABLE_BOOL)
            | set(mig._CF_NULLABLE_FLOAT64)
        )
        base: dict[str, Any] = {
            "service_id": "svc-lc",
            "event_id": event_id,
            "event_timestamp": ts,
            "ingest_timestamp": ts,
            "source_object_key": "k",
            "source_object_version": "v1",
            "line_ordinal": 1,
            "transform_version": "t3",
            "batch_id": _B1,
            "country": "US",
            "client_ip": ipaddress.IPv4Address("192.0.2.1"),
            "url": "/",
            "url_is_probe": 0,
            "custom_fields": {},
            "cmcd": {},
            "capture_v1": 0,
            "_cf__fla_encoding_captured_v1": 0,
            "_cf__fla_insight_capture_v1": 0,
        }
        base.update(values)
        return tuple(base.get(c, None if c in nullable_cols else "") for c in mig.REQUEST_FACTS_V2_COLUMNS)

    sample_pre = {
        "_cf_ja3": "ja3-alpha",
        "_cf_ja4": "t13d1516h2_abc_def",
        "_cf_referer": "https://example.com/café",
        "_cf_tls_ciphers_sha": "sha-001",
        "_cf_ua": "Mozilla/5.0 (Test)",
    }
    sample_empty = dict.fromkeys(lc_restored, "")
    sample_post = {
        "_cf_ja3": "ja3-post",
        "_cf_ja4": "t13d1516h2_post_val",
        "_cf_referer": "https://example.com/after",
        "_cf_tls_ciphers_sha": "sha-post",
        "_cf_ua": "curl/8.7",
    }
    col_sql = ", ".join(f"`{c}`" if c.startswith("_cf_") else c for c in mig.REQUEST_FACTS_V2_COLUMNS)

    def _insert_rb(db: Any, rows: list[tuple[Any, ...]]) -> None:
        payload = encode_rowbinary(mig.TARGET_TABLE, mig.REQUEST_FACTS_V2_COLUMNS, rows)
        types = {r["name"]: r["type"] for r in _query_json(db, f"DESCRIBE TABLE {mig.TARGET_TABLE}")}
        schema_sql = ", ".join(f"`{c}` {types[c]}" for c in mig.REQUEST_FACTS_V2_COLUMNS)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v2.rb"
            path.write_bytes(payload)
            db.query(
                f"INSERT INTO {mig.TARGET_TABLE} ({col_sql}) "
                f"SELECT {col_sql} FROM file('{path}', 'RowBinary', {_sql_str(schema_sql)})"
            )

    with _isolated_chdb() as db:
        _insert_rb(db, [_rb_row(_E1, sample_pre), _rb_row(_E2, sample_empty)])
        select_cols = ", ".join(f"`{c}`, toTypeName(`{c}`) AS `t_{c}`" for c in lc_restored)
        got = {
            r["event_id"]: r
            for r in _query_json(db, f"SELECT toString(event_id) AS event_id, {select_cols} FROM {mig.TARGET_TABLE}")
        }
        for col in lc_restored:
            assert got[_E1][col] == sample_pre[col]
            assert got[_E1][f"t_{col}"] == "LowCardinality(String)"
            assert got[_E2][col] == ""

        # Simulate legacy table with those 5 columns still String, insert, ALTER in one statement, then insert again.
        alter_to_str = ", ".join(f"MODIFY COLUMN `{c}` String CODEC(ZSTD(1))" for c in lc_restored)
        db.query(f"ALTER TABLE {mig.TARGET_TABLE} {alter_to_str} SETTINGS mutations_sync = 1")
        _insert_rb(db, [_rb_row(_E3, sample_pre)])
        alter_to_lc = ", ".join(
            f"MODIFY COLUMN `{c}` LowCardinality(String) DEFAULT '' CODEC(ZSTD(1))" for c in lc_restored
        )
        db.query(f"ALTER TABLE {mig.TARGET_TABLE} {alter_to_lc} SETTINGS mutations_sync = 1")
        _insert_rb(db, [_rb_row(_E4, sample_post)])
        after = {
            r["event_id"]: r
            for r in _query_json(db, f"SELECT toString(event_id) AS event_id, {select_cols} FROM {mig.TARGET_TABLE}")
        }
        for col in lc_restored:
            assert after[_E3][col] == sample_pre[col]
            assert after[_E3][f"t_{col}"] == "LowCardinality(String)"
            assert after[_E4][col] == sample_post[col]
            assert after[_E4][f"t_{col}"] == "LowCardinality(String)"
