"""Unit and real chDB parity tests for R14 session suffix scan, joins, query shape, and candidate lookups."""

from __future__ import annotations

import ast
import json
import re
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pytest

from backend.core.clickhouse.client import rewrite_materialized_cf_sql
from backend.core.clickhouse.constants import (
    SESSION_GAP_BUCKETS_TABLE,
    ClickHouseError,
)
from backend.high_scale import session_settled_rollup, sessions
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql, publication_batch_uuid
from backend.high_scale.archive.manifests import ServingWatermark, build_batch_id_from_manifest_id
from backend.high_scale.ingest_controller.service import HighScaleService
from backend.models.analytics import SessionsRequest
from tests.high_scale.test_session_rollup import _insert_receipt, _seed_batch

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SCHEMA_FILE = SQL_ROOT / "session_rollup_schema.sql"
_SERVICE_ID = "svc-r14-sess"
_JOINS_TABLE = session_settled_rollup.SESSION_GAP_BUCKET_JOINS_TABLE


def _statements(filename: str) -> list[str]:
    ddl = prepare_schema_sql((SQL_ROOT / filename).read_text("utf-8"), replicated=False)
    cleaned = "\n".join(line for line in ddl.splitlines() if not line.lstrip().startswith("--"))
    return [stmt.strip() for stmt in cleaned.split(";") if stmt.strip()]


@contextmanager
def _isolated_chdb(*, include_joins: bool = True) -> Iterator[tuple[Any, str]]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"r14_sess_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        for filename in (
            "publication_schema.sql",
            "request_schema.sql",
            "request_facts_v2_schema.sql",
            "session_rollup_schema.sql",
        ):
            for stmt in _statements(filename):
                if "CREATE MATERIALIZED VIEW" in stmt or "request_insight_hourly" in stmt:
                    continue
                if not include_joins and _JOINS_TABLE in stmt:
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
    def __init__(self, db: Any) -> None:
        self._db = db
        self.calls: list[str] = []
        self.params_log: list[dict[str, Any] | None] = []

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, str] | None = None,  # noqa: ARG002
    ) -> list[dict[str, Any]]:
        self.calls.append(sql)
        self.params_log.append(dict(params) if params is not None else None)
        rewritten = rewrite_materialized_cf_sql(sql, params)
        bound = _bind_params(rewritten, params)
        raw = self._db.query(bound, "JSONEachRow")
        text = raw.bytes().decode("utf-8").strip() if raw is not None else ""
        if not text:
            return []
        return [json.loads(line) for line in text.splitlines() if line]

    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
        if not rows:
            return 0
        col_sql = ", ".join(columns)
        vals_sql = ", ".join("(" + ", ".join(_sql_literal(v) for v in row) + ")" for row in rows)
        self._db.query(f"INSERT INTO {table} ({col_sql}) VALUES {vals_sql}")
        return len(rows)


def _make_service(db: Any, service_id: str = _SERVICE_ID) -> tuple[HighScaleService, _ChdbClient]:
    client = _ChdbClient(db)
    svc = HighScaleService(
        service_id=service_id,
        client=client,  # type: ignore[arg-type]
        cursor_secret=b"test-secret",
        request_watermark=ServingWatermark(
            service_id=service_id,
            domain="request",
            owner_epoch="1",
            coverage_start=datetime(2026, 12, 1, tzinfo=UTC),
            coverage_end=datetime(2026, 12, 31, tzinfo=UTC),
            last_accepted_cursor="c1",
            last_archived_event_id="e1",
            last_visible_event_id="e1",
            exact=True,
        ),
    )
    return svc, client


def _clear_caches() -> None:
    sessions._sessions_memo.cache.clear()
    sessions._ja4_dict_cache.clear()
    sessions._session_rollup_visibility_cache.clear()
    sessions._session_rollup_coverage_cache.clear()
    sessions._session_ip_form_cache.clear()


def test_r14_schema_ddl_and_zero_backend_asserts() -> None:
    text = _SCHEMA_FILE.read_text("utf-8")
    assert "ALTER TABLE" not in text
    assert f"CREATE TABLE IF NOT EXISTS {_JOINS_TABLE}" in text
    standalone = prepare_schema_sql(text, replicated=False)
    assert f"/clickhouse/tables/{{shard}}/{_JOINS_TABLE}" not in standalone
    assert "ENGINE = ReplacingMergeTree(built_at)" in standalone

    root = Path(__file__).resolve().parents[2]
    for rel in ("backend/high_scale/sessions.py", "backend/high_scale/session_settled_rollup.py"):
        tree = ast.parse((root / rel).read_text("utf-8"))
        assert not any(isinstance(node, ast.Assert) for node in ast.walk(tree)), rel

    with _isolated_chdb() as (db, db_name):
        meta = json.loads(
            str(
                db.query(
                    f"SELECT sorting_key FROM system.tables WHERE database = '{db_name}' AND name = '{_JOINS_TABLE}'",
                    "JSON",
                )
            )
        )["data"][0]
        assert meta["sorting_key"] == "service_id, gap_bucket, cur_gen, prev_gen"


def test_r14_suffix_scan_and_joins_full_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)  # settled
    b1 = datetime(2026, 12, 26, 20, 30, tzinfo=UTC)  # settled: exact 1800s (ms diff 1800998) vs 1801s
    b2 = datetime(2026, 12, 26, 21, 0, tzinfo=UTC)  # empty settled
    b3 = datetime(2026, 12, 26, 21, 30, tzinfo=UTC)  # settled: long session starts here
    b4 = datetime(2026, 12, 26, 22, 0, tzinfo=UTC)  # settled: long session continues
    b5 = datetime(2026, 12, 26, 22, 30, tzinfo=UTC)  # settled: recent tail sessions
    b6 = datetime(2026, 12, 26, 23, 0, tzinfo=UTC)  # settled: recent tail sessions
    b7 = datetime(2026, 12, 26, 23, 30, tzinfo=UTC)  # live unsettled
    win_start = b0 - timedelta(minutes=10, milliseconds=250)  # subsecond edge0
    win_end = b7 + timedelta(minutes=40, milliseconds=750)  # subsecond edge1

    with _isolated_chdb() as (db, _):
        # edge0 -> b0 continuation + b0-only
        _seed_batch(
            db,
            _SERVICE_ID,
            "edge0",
            [
                {"ts": b0 - timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "e0"},
                {"ts": b0 - timedelta(minutes=8), "client_ip": "198.51.100.10", "ja4": "onlye0"},
            ],
        )
        # b0 -> b1:
        # - 198.51.100.2: 20:29:59.001 -> 20:59:59.999 => raw ms diff 1,800,998 ms, intDiv diff 1800 => SAME session!
        # - 198.51.100.3: 20:29:59.999 -> 21:00:00.000 => intDiv diff 1801 => SPLIT into 2 sessions!
        # Wait: 21:00:00.000 belongs to b2, so test 1801s inside b0/b1: 20:29:58.999 -> 20:59:59.000 (1801s) vs 20:29:59.001 -> 20:59:59.999 (1800s).
        _seed_batch(
            db,
            _SERVICE_ID,
            "b0-main",
            [
                {"ts": b0 + timedelta(minutes=1), "client_ip": "198.51.100.1", "ja4": "e0"},
                {
                    "ts": b0 + timedelta(minutes=29, seconds=59, milliseconds=1),
                    "client_ip": "198.51.100.2",
                    "ja4": "j1800",
                },
                {
                    "ts": b0 + timedelta(minutes=29, seconds=58, milliseconds=999),
                    "client_ip": "198.51.100.3",
                    "ja4": "j1801",
                },
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "b1-main",
            [
                {
                    "ts": b1 + timedelta(minutes=29, seconds=59, milliseconds=999),
                    "client_ip": "198.51.100.2",
                    "ja4": "j1800",
                },
                {
                    "ts": b1 + timedelta(minutes=29, seconds=59),
                    "client_ip": "198.51.100.3",
                    "ja4": "j1801",
                },
            ],
        )
        # b2 intentionally empty!
        # b3..edge1: long session spanning b3 -> b4 -> b5 -> b6 -> b7 -> edge1, plus newer sessions in b6..edge1.
        _seed_batch(
            db,
            _SERVICE_ID,
            "b3-b6",
            [
                {"ts": b3 + timedelta(minutes=15), "client_ip": "2001:db8::99", "ja4": "long"},
                {"ts": b4 + timedelta(minutes=10), "client_ip": "2001:db8::99", "ja4": "long"},
                {"ts": b4 + timedelta(minutes=28), "client_ip": "2001:db8::99", "ja4": "long"},
                {"ts": b5 + timedelta(minutes=15), "client_ip": "2001:db8::99", "ja4": "long"},
                {"ts": b5 + timedelta(minutes=20), "client_ip": "", "ja4": "blank"},
                {"ts": b6 + timedelta(minutes=5), "client_ip": "2001:db8::99", "ja4": "long"},
                {"ts": b6 + timedelta(minutes=10), "client_ip": "198.51.100.20", "ja4": "t1"},
                {"ts": b6 + timedelta(minutes=15), "client_ip": "::", "ja4": "unspec"},
                {"ts": b6 + timedelta(minutes=25), "client_ip": "198.51.100.21", "ja4": "t2"},
            ],
        )
        # Live b7 + edge1
        _seed_batch(
            db,
            _SERVICE_ID,
            "b7-live",
            [
                {"ts": b7 + timedelta(minutes=5), "client_ip": "2001:db8::99", "ja4": "long"},
                {"ts": b7 + timedelta(minutes=12), "client_ip": "198.51.100.22", "ja4": "t3"},
                {"ts": b7 + timedelta(minutes=22), "client_ip": "198.51.100.23", "ja4": "t4"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "edge1",
            [
                {"ts": b7 + timedelta(minutes=32), "client_ip": "2001:db8::99", "ja4": "long"},
                {"ts": b7 + timedelta(minutes=35), "client_ip": "198.51.100.24", "ja4": "t5"},
            ],
        )

        svc, client = _make_service(db)
        # Compact b0..b6 newest-first to verify next_b join backfill matches oldest-first.
        for slot in range(6, -1, -1):
            res = session_settled_rollup.compact_settled_session_bucket(
                client, _SERVICE_ID, b0 + timedelta(minutes=30 * slot), now=now
            )
            assert res.status == "compacted"

        # Verify exact continuation count between b0 and b1: only 198.51.100.2 (1800s) continues; 198.51.100.3 (1801s) splits.
        m0 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b0)
        m1 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b1)
        assert m0 is not None and m1 is not None
        joins = session_settled_rollup.read_settled_session_bucket_joins(
            client, _SERVICE_ID, b0, b7 + timedelta(hours=1)
        )
        assert joins is not None
        b1_join = joins[(int(b1.timestamp()), m1.generation, m0.generation)]
        assert b1_join.prev_continued_sessions == 1
        # Empty bucket b2 has 0 rows and 0 continuation.
        m2 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b2)
        m3 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b3)
        assert m2 is not None and m3 is not None
        assert joins[(int(b2.timestamp()), m2.generation, m1.generation)].bucket_rows == 0
        assert joins[(int(b2.timestamp()), m2.generation, m1.generation)].prev_continued_sessions == 0
        assert joins[(int(b3.timestamp()), m3.generation, m2.generation)].prev_continued_sessions == 0

        monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")

        # Aligned 100% settled window [b0, b7): zero data rows read for total_sessions.
        aligned_start, aligned_end = b0.isoformat(), b7.isoformat()
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        _clear_caches()
        raw_aligned = sessions.sessions_endpoint(
            svc, SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50), aligned_start, aligned_end
        )

        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)

                # Test aligned window: no boundary_totals data query at all!
                monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
                _clear_caches()
                client.calls.clear()
                got_aligned = sessions.sessions_endpoint(
                    svc,
                    SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50),
                    aligned_start,
                    aligned_end,
                )
                assert got_aligned == raw_aligned, (analyzer, nulls)
                assert not any("/* sessions:boundary_totals */" in q for q in client.calls)
                page_sql = next(q for q in client.calls if "/* sessions:page */" in q)
                assert "count() OVER ()" not in page_sql
                assert "bucket_breaks" not in page_sql
                assert "bucket_sids" not in page_sql
                assert "GROUP BY gap_bucket, generation, has_ip, client_ip, ja4" not in page_sql

                # Test mixed window with edge0, b0..b6 settled, empty b2, live b7, edge1 across sorts and offsets.
                for sort_by, page, limit in (
                    ("session_start", 1, 2),
                    ("session_start", 2, 2),
                    ("session_end", 1, 3),
                    ("session_end", 2, 2),
                    ("req_count", 1, 5),
                    ("ip", 1, 5),
                    ("ja4", 1, 5),
                ):
                    req = SessionsRequest(sort_by=sort_by, sort_dir="desc", page=page, limit=limit)
                    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
                    _clear_caches()
                    expected = sessions.sessions_endpoint(svc, req, win_start.isoformat(), win_end.isoformat())

                    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
                    _clear_caches()
                    client.calls.clear()
                    actual = sessions.sessions_endpoint(svc, req, win_start.isoformat(), win_end.isoformat())
                    assert actual == expected, (analyzer, nulls, sort_by, page, limit)
                    page_q = next(q for q in client.calls if "/* sessions:page */" in q)
                    eff_sort_by = sessions.normalize_sessions_sort(sort_by, "desc")[0]
                    if eff_sort_by in ("session_start", "session_end"):
                        assert "count() OVER ()" not in page_q
                    else:
                        assert "count() OVER ()" in page_q
                        assert not any("/* sessions:boundary_totals */" in q for q in client.calls)
                    if eff_sort_by != "req_count":
                        assert "b_reqs" not in page_q
                        assert "w_b_reqs" not in page_q
                    assert "bucket_breaks" not in page_q
                    assert "bucket_sids" not in page_q
                    if sort_by in ("session_start", "session_end") and page == 1:
                        # Suffix scan skips b0, b1, b2 on the page query!
                        assert b0.strftime("%Y-%m-%d %H:%M:%S") not in page_q
                        assert str(int(b0.timestamp())) not in page_q
                        assert str(int(b1.timestamp())) not in page_q

        # Verify session_end DESC suspect extension updated 2001:db8::99's start back to b3 and exact req_count=7.
        _clear_caches()
        end_page = sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_end", sort_dir="desc", page=1, limit=3),
            win_start.isoformat(),
            win_end.isoformat(),
        )
        long_row = next(r for r in end_page["sessions"] if r["ip"] == "2001:db8::99")
        assert long_row["session_start"].startswith("2026-12-26T21:45:00")
        assert long_row["req_count"] == 7

        # Dirty + re-compact b0 updates b1 join row for new prev_gen; stale prev_gen is ignored.
        _seed_batch(
            db,
            _SERVICE_ID,
            "b0-late",
            [
                {
                    "ts": b0 + timedelta(minutes=29, seconds=59),
                    "client_ip": "198.51.100.3",
                    "ja4": "j1801",
                }
            ],
        )
        session_settled_rollup.mark_session_buckets_dirty(client, _SERVICE_ID, [b0], now=now + timedelta(seconds=10))
        _clear_caches()
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        expected_after = sessions.sessions_endpoint(
            svc, SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50), aligned_start, aligned_end
        )
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        _clear_caches()
        dirty_after = sessions.sessions_endpoint(
            svc, SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50), aligned_start, aligned_end
        )
        assert dirty_after == expected_after

        recomp_b0 = session_settled_rollup.compact_settled_session_bucket(
            client, _SERVICE_ID, b0, now=now + timedelta(minutes=1)
        )
        assert recomp_b0.status == "compacted" and recomp_b0.generation is not None
        assert recomp_b0.generation > m0.generation
        joins_after = session_settled_rollup.read_settled_session_bucket_joins(
            client, _SERVICE_ID, b0, b7 + timedelta(hours=1)
        )
        assert joins_after is not None
        assert joins_after[(int(b1.timestamp()), m1.generation, recomp_b0.generation)].prev_continued_sessions == 2
        _clear_caches()
        client.calls.clear()
        recomp_res = sessions.sessions_endpoint(
            svc, SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50), aligned_start, aligned_end
        )
        assert recomp_res == expected_after
        assert not any("/* sessions:boundary_totals */" in q for q in client.calls)

        # Deep offset falls back to full-window page query (still exact and still uses join totals).
        with patch.object(sessions, "_SUFFIX_MAX_NEEDED", 2):
            _clear_caches()
            client.calls.clear()
            deep = sessions.sessions_endpoint(
                svc,
                SessionsRequest(sort_by="session_start", sort_dir="desc", page=2, limit=2),
                win_start.isoformat(),
                win_end.isoformat(),
            )
            monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
            _clear_caches()
            expected_deep = sessions.sessions_endpoint(
                svc,
                SessionsRequest(sort_by="session_start", sort_dir="desc", page=2, limit=2),
                win_start.isoformat(),
                win_end.isoformat(),
            )
            assert deep == expected_deep


def test_r14_session_end_weighted_extension_and_v1_raw_with_bindings(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    b1 = datetime(2026, 12, 26, 20, 30, tzinfo=UTC)
    b2 = datetime(2026, 12, 26, 21, 0, tzinfo=UTC)
    b3 = datetime(2026, 12, 26, 21, 30, tzinfo=UTC)
    with _isolated_chdb() as (db, _):
        # Fractional sample weights across 3 adjacent buckets where naive per-bucket rounding would drift (1.4 -> 1 + 1 + 1 = 3 vs round(4.2) = 4).
        sample_prob = repr(1.0 / 1.4)
        for bkt, name in ((b0, "w0"), (b1, "w1"), (b2, "w2")):
            ts = bkt + timedelta(minutes=15)
            ts_str = ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            ts_ms = int(ts.timestamp() * 1000)
            req_bid = publication_batch_uuid(
                _SERVICE_ID, "request", "1", build_batch_id_from_manifest_id(f"{name}:request")
            )
            agg_bid = publication_batch_uuid(
                _SERVICE_ID, "request_aggregate", "1", build_batch_id_from_manifest_id(f"{name}:request_aggregate")
            )
            sess_bid = publication_batch_uuid(
                _SERVICE_ID, "session_gap_buckets", "1", build_batch_id_from_manifest_id(f"{name}:session_gap_buckets")
            )
            _insert_receipt(db, _SERVICE_ID, "request", req_bid, "visible")
            _insert_receipt(db, _SERVICE_ID, "request_aggregate", agg_bid, "visible")
            _insert_receipt(db, _SERVICE_ID, "session_gap_buckets", sess_bid, "visible")
            db.query(
                "INSERT INTO request_facts "
                "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
                "line_ordinal, transform_version, country, client_ip, url, custom_fields, cmcd, batch_id, "
                "publication_state, _cf_ja4, _cf_status, _cf_sample_prob) "
                "VALUES "
                f"('{_SERVICE_ID}', '{uuid4()}', toDateTime64('{ts_str}', 3, 'UTC'), "
                f"toDateTime64('{ts_str}', 3, 'UTC'), '{name}', 'v1', 0, 'v1', 'US', '198.51.100.7', '/w', "
                f"map('ja4', 'wt', 'status', '200', 'sample_prob', '{sample_prob}'), map(), '{req_bid}', "
                f"'visible', 'wt', '200', '{sample_prob}')"
            )
            db.query(
                "INSERT INTO request_aggregates "
                "(service_id, bucket_start, dimension, value, request_count, w_request_count, batch_id, publication_state) "
                "VALUES "
                f"('{_SERVICE_ID}', '{ts.replace(second=0, microsecond=0).strftime('%Y-%m-%d %H:%M:%S')}', "
                f"'status', '200', 1, 1.4, '{agg_bid}', 'visible')"
            )
            db.query(
                "INSERT INTO session_gap_buckets "
                "(service_id, gap_bucket, has_ip, client_ip, ja4, batch_id, publication_state, b_min_ms, b_max_ms, b_reqs, w_b_reqs) "
                "VALUES "
                f"('{_SERVICE_ID}', '{bkt.strftime('%Y-%m-%d %H:%M:%S')}', 1, toIPv6('::ffff:198.51.100.7'), "
                f"'wt', '{sess_bid}', 'visible', {ts_ms}, {ts_ms}, 1, 1.4)"
            )
        _seed_batch(
            db,
            _SERVICE_ID,
            "w3",
            [
                {"ts": b3 + timedelta(minutes=10), "client_ip": "198.51.100.8", "ja4": "other"},
                {"ts": b3 + timedelta(minutes=20), "client_ip": "198.51.100.9", "ja4": "other2"},
            ],
        )
        svc, client = _make_service(db)
        for slot in range(4):
            assert (
                session_settled_rollup.compact_settled_session_bucket(
                    client, _SERVICE_ID, b0 + timedelta(minutes=30 * slot), now=now
                ).status
                == "compacted"
            )
        monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "0")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        _clear_caches()
        # Request with edge0 on request_facts v1 exercises WITH _sp and _ip_parsed bindings.
        win_s = (b0 - timedelta(minutes=5)).isoformat()
        win_e = (b3 + timedelta(minutes=35)).isoformat()
        req = SessionsRequest(sort_by="session_end", sort_dir="desc", page=1, limit=3)
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        expected = sessions.sessions_endpoint(svc, req, win_s, win_e)
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        _clear_caches()
        client.calls.clear()
        actual = sessions.sessions_endpoint(svc, req, win_s, win_e)
        assert actual == expected
        wt_row = next(r for r in actual["sessions"] if r["ip"] == "198.51.100.7")
        assert wt_row["req_count"] == 4
        assert any("AS _sp" in q for q in client.calls)
        assert any("AS _ip_parsed" in q for q in client.calls)


def test_r14_needs_fallback_offset_zero_and_nonzero() -> None:
    b0 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "fb",
            [
                {"ts": b0 + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "known"},
                {"ts": b0 + timedelta(minutes=10), "client_ip": "198.51.100.2", "ja4": "known"},
                {"ts": b0 + timedelta(minutes=15), "client_ip": "198.51.100.3", "ja4": "unseen"},
            ],
        )
        _, client = _make_service(db)
        arm = sessions._RawSessionArm(
            "event_timestamp",
            f"WHERE service_id = '{_SERVICE_ID}' AND event_timestamp >= toDateTime('{b0:%Y-%m-%d %H:%M:%S}', 'UTC') "
            f"AND event_timestamp < toDateTime('{(b0 + timedelta(hours=1)):%Y-%m-%d %H:%M:%S}', 'UTC')",
            "scan_start",
            "end_time",
        )
        sources = sessions._SessionPageSources("request_facts_v2", (arm,))
        base_params = {
            "service_id": _SERVICE_ID,
            "min_reqs_flag": 100,
            "min_4xx_pct_flag": 10.0,
            "limit": 1,
        }
        for analyzer in (0, 1):
            db.query(f"SET enable_analyzer = {analyzer}")
            extra0: dict[str, Any] = {}
            sql_off0 = sessions._build_keyed_sessions_page_sql(
                sources,
                base_s=int(b0.timestamp()),
                end_s=int((b0 + timedelta(hours=1)).timestamp()) + 1,
                sort_by="session_start",
                sort_dir="asc",
                ip_form=sessions._IP_FORM_V4,
                flag_ja4=False,
                ja4_values=["known"],
                extra_params=extra0,
                include_total_window=False,
                offset_is_zero=True,
            )
            assert sql_off0 is not None
            assert "count() OVER ()" not in sql_off0
            assert "max(needs_fallback_row) OVER ()" not in sql_off0
            rows0 = client.execute(sql_off0, {**base_params, **extra0, "offset": 0})
            assert len(rows0) == 1 and int(rows0[0]["needs_fallback"]) == 1

            extra1: dict[str, Any] = {}
            sql_off1 = sessions._build_keyed_sessions_page_sql(
                sources,
                base_s=int(b0.timestamp()),
                end_s=int((b0 + timedelta(hours=1)).timestamp()) + 1,
                sort_by="session_start",
                sort_dir="asc",
                ip_form=sessions._IP_FORM_V4,
                flag_ja4=False,
                ja4_values=["known"],
                extra_params=extra1,
                include_total_window=False,
                offset_is_zero=False,
            )
            assert sql_off1 is not None
            assert "max(needs_fallback_row) OVER ()" in sql_off1
            rows1 = client.execute(sql_off1, {**base_params, **extra1, "offset": 1})
            assert len(rows1) == 1 and int(rows1[0]["needs_fallback"]) == 1


def test_r14_rolling_deploy_missing_joins_table_fails_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 27, 6, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    b1 = datetime(2026, 12, 26, 20, 30, tzinfo=UTC)
    with _isolated_chdb(include_joins=False) as (db, _):
        _seed_batch(db, _SERVICE_ID, "r0", [{"ts": b0 + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "a"}])
        _seed_batch(db, _SERVICE_ID, "r1", [{"ts": b1 + timedelta(minutes=5), "client_ip": "198.51.100.2", "ja4": "b"}])
        svc, client = _make_service(db)
        # Compaction succeeds even when joins table does not exist yet.
        assert (
            session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b0, now=now).status
            == "compacted"
        )
        assert (
            session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b1, now=now).status
            == "compacted"
        )
        assert (
            session_settled_rollup.read_settled_session_bucket_joins(client, _SERVICE_ID, b0, b1 + timedelta(hours=1))
            is None
        )

        monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        _clear_caches()
        client.calls.clear()
        res = sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50),
            b0.isoformat(),
            (b1 + timedelta(minutes=30)).isoformat(),
        )
        assert res["total"] == 2
        page_q = next(q for q in client.calls if "/* sessions:page */" in q)
        assert "count() OVER ()" in page_q

        # Non-missing-table errors must still propagate during join write.
        class _BrokenJoinClient:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:  # noqa: ARG002
                return []

            def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:  # noqa: ARG002
                raise ClickHouseError("ACCESS_DENIED", query_id="q", status_code=403, ch_code=497)

        with pytest.raises(ClickHouseError, match="ACCESS_DENIED"):
            session_settled_rollup._publish_bucket_joins_after_compact(
                _BrokenJoinClient(), _SERVICE_ID, b0, 1, 1, 1, built_at=1
            )


def test_r14_list_candidate_buckets_uses_chunked_point_lookups() -> None:
    now = datetime(2026, 12, 27, 4, 0, tzinfo=UTC)
    b_sess = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    b_agg_only = datetime(2026, 12, 25, 22, 30, tzinfo=UTC)
    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "cand-s",
            [{"ts": b_sess + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"}],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "cand-a",
            [{"ts": b_agg_only + timedelta(minutes=5), "client_ip": "198.51.100.2", "ja4": "j2"}],
            emit_session_rollup=False,
        )
        _, client = _make_service(db)
        for analyzer in (0, 1):
            db.query(f"SET enable_analyzer = {analyzer}")
            client.calls.clear()
            got = session_settled_rollup.list_candidate_buckets(client, _SERVICE_ID, days=2, now=now)
            assert got == [b_sess, b_agg_only], analyzer
            assert all("SELECT DISTINCT gap_bucket" not in q for q in client.calls)
            assert all("LIMIT 1" in q for q in client.calls)
            # 2 days - 4 recent = 92 slots -> 2 chunks of <= 48 on session_gap_buckets.
            sess_queries = [q for q in client.calls if f"FROM {SESSION_GAP_BUCKETS_TABLE} " in q]
            assert len(sess_queries) == 2


def test_r16_boundary_totals_single_live_scan_and_exactness(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    base = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)

    # 20 aligned 30m slots:
    # 0..3 settled (with joins)
    # 4..14 live (11 live slots; 0..14 gives 3->4 settled->live + 10 live->live)
    # 15 empty, 16 live (isolated row-only live slot), 17 raw gap, 18 live (live->raw->live), 19 settled
    # Also test partial raw edges: edge0 before slot 0, edge1 after slot 19.
    def _slot(i: int) -> datetime:
        return base + timedelta(minutes=30 * i)

    win_start = _slot(0) - timedelta(minutes=5)
    win_end = _slot(20) + timedelta(minutes=5)
    fence_sql = sessions.visible_rollup_publication_fence_sql("session_gap_buckets")

    with _isolated_chdb() as (db, _):
        # Leading raw edge0 continuing into settled slot 0.
        _seed_batch(
            db,
            _SERVICE_ID,
            "r16-e0",
            [{"ts": _slot(0) - timedelta(minutes=2), "client_ip": "198.51.100.1", "ja4": "e0s0"}],
        )
        # Settled slots 0..3: slot 3 connects to live slot 4 (exact 1800s vs 1801s, plus NULL IP vs '::' IP vs ja4).
        _seed_batch(
            db,
            _SERVICE_ID,
            "r16-s03",
            [
                {"ts": _slot(0) + timedelta(minutes=1), "client_ip": "198.51.100.1", "ja4": "e0s0"},
                {"ts": _slot(1) + timedelta(minutes=10), "client_ip": "198.51.100.2", "ja4": "s1"},
                {"ts": _slot(1) + timedelta(minutes=25), "client_ip": "198.51.100.4", "ja4": "s12"},
                {"ts": _slot(2) + timedelta(minutes=5), "client_ip": "198.51.100.4", "ja4": "s12"},
                {"ts": _slot(2) + timedelta(minutes=10), "client_ip": "198.51.100.3", "ja4": "s2"},
                {
                    "ts": _slot(3) + timedelta(minutes=29, seconds=59, milliseconds=1),
                    "client_ip": "198.51.100.10",
                    "ja4": "tie1800",
                },
                {
                    "ts": _slot(3) + timedelta(minutes=29, seconds=58, milliseconds=999),
                    "client_ip": "198.51.100.11",
                    "ja4": "tie1801",
                },
                {"ts": _slot(3) + timedelta(minutes=20), "client_ip": None, "ja4": ""},
                {"ts": _slot(3) + timedelta(minutes=21), "client_ip": "::", "ja4": ""},
            ],
        )
        # 11 contiguous live slots 4..14:
        # - 4 continues tie1800 (1800s) and splits tie1801 (1801s)
        # - 4 continues NULL IP (has_ip=0, '::', '') AND '::' IP (has_ip=1, '::', ''), keeping them distinct
        # - 5..14 exercise live->live continuation, exact 1800s/1801s, and a 3-slot live run
        live_rows: list[dict[str, Any]] = [
            {
                "ts": _slot(4) + timedelta(minutes=29, seconds=59, milliseconds=999),
                "client_ip": "198.51.100.10",
                "ja4": "tie1800",
            },
            {
                "ts": _slot(4) + timedelta(minutes=29, seconds=59),
                "client_ip": "198.51.100.11",
                "ja4": "tie1801",
            },
            {"ts": _slot(4) + timedelta(minutes=10), "client_ip": None, "ja4": ""},
            {"ts": _slot(4) + timedelta(minutes=11), "client_ip": "::", "ja4": ""},
            {"ts": _slot(4) + timedelta(minutes=12), "client_ip": "::", "ja4": "nonempty"},
        ]
        for i in range(4, 15):
            live_rows.append({"ts": _slot(i) + timedelta(minutes=15), "client_ip": "2001:db8::42", "ja4": "run"})
            live_rows.append({"ts": _slot(i) + timedelta(minutes=5), "client_ip": f"198.51.100.{50 + i}", "ja4": "u"})
        # Live->live 1800s vs 1801s tie on slots 8->9.
        live_rows.extend(
            [
                {
                    "ts": _slot(8) + timedelta(minutes=29, seconds=59, milliseconds=5),
                    "client_ip": "198.51.100.80",
                    "ja4": "ltie",
                },
                {
                    "ts": _slot(9) + timedelta(minutes=29, seconds=59, milliseconds=999),
                    "client_ip": "198.51.100.80",
                    "ja4": "ltie",
                },
                {
                    "ts": _slot(8) + timedelta(minutes=29, seconds=58, milliseconds=999),
                    "client_ip": "198.51.100.81",
                    "ja4": "lsplit",
                },
                {
                    "ts": _slot(9) + timedelta(minutes=29, seconds=59, milliseconds=0),
                    "client_ip": "198.51.100.81",
                    "ja4": "lsplit",
                },
            ]
        )
        # Slot 14 -> slot 15 empty -> slot 16 live: same key in 14 and 16 MUST NOT merge!
        live_rows.append({"ts": _slot(14) + timedelta(minutes=29), "client_ip": "198.51.100.90", "ja4": "gap"})
        live_rows.append({"ts": _slot(16) + timedelta(minutes=1), "client_ip": "198.51.100.90", "ja4": "gap"})
        # Slot 16 live -> slot 17 raw gap -> slot 18 live -> slot 19 settled -> edge1 raw.
        live_rows.append({"ts": _slot(16) + timedelta(minutes=25), "client_ip": "198.51.100.91", "ja4": "midraw"})
        live_rows.append({"ts": _slot(18) + timedelta(minutes=5), "client_ip": "198.51.100.91", "ja4": "midraw"})
        live_rows.append({"ts": _slot(18) + timedelta(minutes=20), "client_ip": "198.51.100.92", "ja4": "l18s19"})
        _seed_batch(db, _SERVICE_ID, "r16-live", live_rows)

        # Duplicate batch_id row in session_gap_buckets (same visible batch_id) + hidden pending receipt row.
        dup_bid = publication_batch_uuid(
            _SERVICE_ID, "session_gap_buckets", "1", build_batch_id_from_manifest_id("r16-dup:session_gap_buckets")
        )
        _insert_receipt(db, _SERVICE_ID, "session_gap_buckets", dup_bid, "visible")
        dup_ts = _slot(6) + timedelta(minutes=10)
        dup_ms = int(dup_ts.timestamp() * 1000)
        b6_str = _slot(6).strftime("%Y-%m-%d %H:%M:%S")
        db.query(
            "INSERT INTO session_gap_buckets "
            "(service_id, gap_bucket, has_ip, client_ip, ja4, batch_id, publication_state, b_min_ms, b_max_ms, b_reqs, w_b_reqs) "
            "VALUES "
            f"('{_SERVICE_ID}', '{b6_str}', 1, toIPv6('::ffff:198.51.100.56'), 'u', '{dup_bid}', 'visible', {dup_ms}, {dup_ms + 1000}, 1, 1.0), "
            f"('{_SERVICE_ID}', '{b6_str}', 1, toIPv6('::ffff:198.51.100.56'), 'u', '{dup_bid}', 'visible', {dup_ms - 500}, {dup_ms + 2000}, 1, 1.0)"
        )
        pend_bid = publication_batch_uuid(
            _SERVICE_ID, "session_gap_buckets", "1", build_batch_id_from_manifest_id("r16-pend:session_gap_buckets")
        )
        _insert_receipt(db, _SERVICE_ID, "session_gap_buckets", pend_bid, "pending")
        db.query(
            "INSERT INTO session_gap_buckets "
            "(service_id, gap_bucket, has_ip, client_ip, ja4, batch_id, publication_state, b_min_ms, b_max_ms, b_reqs, w_b_reqs) "
            "VALUES "
            f"('{_SERVICE_ID}', '{b6_str}', 1, toIPv6('::ffff:198.51.100.250'), 'ghost', '{pend_bid}', 'visible', {dup_ms}, {dup_ms}, 1, 1.0)"
        )
        # Slot 17 is a raw gap (emit_session_rollup=False).
        _seed_batch(
            db,
            _SERVICE_ID,
            "r16-s17-raw",
            [
                {"ts": _slot(17) + timedelta(minutes=10), "client_ip": "198.51.100.91", "ja4": "midraw"},
                {"ts": _slot(17) + timedelta(minutes=15), "client_ip": "198.51.100.93", "ja4": "only17"},
            ],
            emit_session_rollup=False,
        )
        # Slot 19 settled + edge1 raw continuation.
        _seed_batch(
            db,
            _SERVICE_ID,
            "r16-s19",
            [
                {"ts": _slot(19) + timedelta(minutes=1), "client_ip": "198.51.100.92", "ja4": "l18s19"},
                {"ts": _slot(19) + timedelta(minutes=28), "client_ip": "198.51.100.94", "ja4": "s19e1"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r16-e1",
            [{"ts": _slot(20) + timedelta(minutes=2), "client_ip": "198.51.100.94", "ja4": "s19e1"}],
        )

        svc, client = _make_service(db)
        for slot_i in (0, 1, 2, 3, 19):
            assert (
                session_settled_rollup.compact_settled_session_bucket(
                    client, _SERVICE_ID, _slot(slot_i), now=now
                ).status
                == "compacted"
            )

        joins = session_settled_rollup.read_settled_session_bucket_joins(client, _SERVICE_ID, _slot(0), _slot(20))
        assert joins is not None
        cov = sessions._session_rollup_coverage_with_settled(svc, _slot(0), _slot(20))
        assert cov is not None
        gap_buckets, _gap_spans, settled_pairs, unsettled_spans = cov
        slots = sessions._build_session_slots(
            win_start, win_end, _slot(0), _slot(20), gap_buckets, settled_pairs, unsettled_spans
        )
        assert sum(1 for s in slots if s.kind == "live") == 13

        monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        _clear_caches()
        raw_res = sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50),
            win_start.isoformat(),
            win_end.isoformat(),
        )
        expected_total = raw_res["total"]

        # Verify exactness across analyzer/join_use_nulls matrix AND SQL shape (1 live scan, 1 fence).
        bt_sql = ""
        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                client.calls.clear()
                client.params_log.clear()
                got = sessions._compute_boundary_total_sessions(
                    svc,
                    slots,
                    joins,
                    table="request_facts_v2",
                    req_ts_sql="event_timestamp",
                    is_real_ch=True,
                )
                assert got == expected_total, (analyzer, nulls)
                bt_pairs = [
                    (q, p or {})
                    for q, p in zip(client.calls, client.params_log, strict=True)
                    if "/* sessions:boundary_totals */" in q
                ]
                bt_calls = [q for q, _p in bt_pairs]
                assert bt_calls
                assert all("lagInFrame" not in q and "WINDOW " not in q for q in bt_calls)
                assert all(q.count(" UNION ALL ") < sessions._BOUNDARY_EDGE_UNION_BATCH_SIZE for q in bt_calls)
                assert all(q.count(fence_sql) <= 2 * sessions._BOUNDARY_EDGE_UNION_BATCH_SIZE for q in bt_calls)
                assert all(
                    q.count(f"FROM {SESSION_GAP_BUCKETS_TABLE} ") <= 2 * sessions._BOUNDARY_EDGE_UNION_BATCH_SIZE
                    for q in bt_calls
                )
                assert all(
                    q.count(f"FROM {sessions.SESSION_GAP_BUCKETS_SETTLED_TABLE} ")
                    <= 2 * sessions._BOUNDARY_EDGE_UNION_BATCH_SIZE
                    for q in bt_calls
                )
                assert any(" UNION ALL " in q and "edge_idx" in q for q in bt_calls)
                bt_sql = max(bt_calls, key=lambda q: q.count(fence_sql))

        # Verify rewrite_publication_fence stays bounded per batched query (even at _PUB_FENCE_MAX_IDS).
        from backend.core.clickhouse.client import _PUB_FENCE_MAX_IDS, ClickHouseClient, PendingBatchSnapshot

        fake_ch = object.__new__(ClickHouseClient)
        fake_ch._replicated_profile = lambda: False  # type: ignore[method-assign]
        fake_ch._publication_table_replicated = lambda: False  # type: ignore[method-assign]
        pending_ids = tuple(str(uuid4()) for _ in range(100))
        fake_ch._get_pending_batches = lambda _sid: PendingBatchSnapshot(  # type: ignore[method-assign]
            taken_at=now,
            by_domain={"session_gap_buckets": pending_ids},
        )
        for q in bt_calls:
            rewritten = fake_ch.rewrite_publication_fence(q, {"service_id": _SERVICE_ID}, rewrite_cf=False)
            assert rewritten.count("toUUID('") == q.count(fence_sql) * 100
            assert len(rewritten) < 100_000
        # Leading/trailing partial edges resolve to session_gap_buckets; only interior raw gaps (slots 7, 18) touch request_facts_v2.
        raw_param_keys = sorted(
            k for q, p in bt_pairs if "FROM request_facts_v2 " in q for k in p if k.endswith("_start")
        )
        assert raw_param_keys
        raw_starts = {p[k] for q, p in bt_pairs if "FROM request_facts_v2 " in q for k in p if k.endswith("_start")}
        assert raw_starts == {slots[7].start_dt, slots[18].start_dt}
        assert slots[0].start_dt not in raw_starts and slots[21].start_dt not in raw_starts
        bt_fences = bt_sql.count(fence_sql)
        assert bt_fences >= 2
        bt_all_fences = bt_sql.count("high_scale_batch_publications")
        rewritten_live = fake_ch.rewrite_publication_fence(bt_sql, {"service_id": _SERVICE_ID}, rewrite_cf=False)
        assert rewritten_live.count("toUUID('") == bt_fences * 100
        assert rewritten_live.count("toUUID(batch_id)") == bt_all_fences
        assert len(rewritten_live) < 100_000
        max_pending_ids = tuple(str(uuid4()) for _ in range(_PUB_FENCE_MAX_IDS))
        fake_ch._get_pending_batches = lambda _sid: PendingBatchSnapshot(  # type: ignore[method-assign]
            taken_at=now,
            by_domain={"session_gap_buckets": max_pending_ids},
        )
        rewritten_max = fake_ch.rewrite_publication_fence(bt_sql, {"service_id": _SERVICE_ID}, rewrite_cf=False)
        assert rewritten_max.count("toUUID('") == bt_fences * _PUB_FENCE_MAX_IDS
        assert len(rewritten_max) < 262_144

        # Verify scattered live slots (alternating settled/live), isolated live slot (no edges),
        # and missing settled->settled continuation edge (need_rows empty, need_edges non-empty).
        m1 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, _slot(1))
        m2 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, _slot(2))
        m3 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, _slot(3))
        m19 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, _slot(19))
        assert m1 and m2 and m3 and m19

        # Isolated live slot flanked by empty slots (need_edges == []).
        iso_slots = (
            sessions._SessionSlot(_slot(15), _slot(16), "empty"),
            sessions._SessionSlot(_slot(16), _slot(17), "live"),
            sessions._SessionSlot(_slot(19), _slot(20), "empty"),
        )
        client.calls.clear()
        iso_total = sessions._compute_boundary_total_sessions(
            svc, iso_slots, {}, table="request_facts_v2", req_ts_sql="event_timestamp", is_real_ch=True
        )
        assert iso_total == 2
        assert len(client.calls) == 1 and "lagInFrame" not in client.calls[0]
        assert client.calls[0].count(fence_sql) == 1

        # Scattered live slots between settled buckets: settled->live and live->settled normalize to LEFT JOIN
        # and batch into 1 UNION ALL query with exact per-edge deltas across analyzer/join_use_nulls.
        scattered_slots = (
            sessions._SessionSlot(_slot(3), _slot(4), "settled", generation=m3.generation),
            sessions._SessionSlot(_slot(4), _slot(5), "live"),
            sessions._SessionSlot(_slot(18), _slot(19), "live"),
            sessions._SessionSlot(_slot(19), _slot(20), "settled", generation=m19.generation),
        )
        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                client.calls.clear()
                scattered_total = sessions._compute_boundary_total_sessions(
                    svc, scattered_slots, joins, table="request_facts_v2", req_ts_sql="event_timestamp", is_real_ch=True
                )
                assert scattered_total == 11, (analyzer, nulls)
                assert len(client.calls) == 1, (analyzer, nulls, client.calls)
                q = client.calls[0]
                assert q.count(" UNION ALL ") == 1
                assert q.count("LEFT JOIN") == 2 and "RIGHT JOIN" not in q
                assert q.count(fence_sql) == 2
                assert q.count(f"FROM {SESSION_GAP_BUCKETS_TABLE} ") == 2
                assert q.count(f"FROM {sessions.SESSION_GAP_BUCKETS_SETTLED_TABLE} ") == 2
                assert "edge_idx" in q and "lagInFrame" not in q and "WINDOW " not in q
                edge_rows = client.execute(q, {"service_id": _SERVICE_ID})
                assert {(int(r["edge_idx"]), int(r["delta"])) for r in edge_rows} == {(0, 4), (1, 1)}, (
                    analyzer,
                    nulls,
                    edge_rows,
                )

        # Missing settled->settled edges while bucket_rows exist (need_rows == [], need_edges != []) batch into 1 INNER UNION ALL.
        triple_slots = (
            sessions._SessionSlot(_slot(1), _slot(2), "settled", generation=m1.generation),
            sessions._SessionSlot(_slot(2), _slot(3), "settled", generation=m2.generation),
            sessions._SessionSlot(_slot(3), _slot(4), "settled", generation=m3.generation),
        )
        partial_joins = {
            (int(_slot(1).timestamp()), m1.generation, 0): session_settled_rollup.SettledSessionBucketJoin(
                bucket=int(_slot(1).timestamp()),
                cur_gen=m1.generation,
                prev_gen=0,
                bucket_rows=2,
                prev_continued_sessions=0,
                built_at=1,
            ),
            (int(_slot(2).timestamp()), m2.generation, 999999): session_settled_rollup.SettledSessionBucketJoin(
                bucket=int(_slot(2).timestamp()),
                cur_gen=m2.generation,
                prev_gen=999999,
                bucket_rows=2,
                prev_continued_sessions=0,
                built_at=1,
            ),
            (int(_slot(3).timestamp()), m3.generation, 999999): session_settled_rollup.SettledSessionBucketJoin(
                bucket=int(_slot(3).timestamp()),
                cur_gen=m3.generation,
                prev_gen=999999,
                bucket_rows=4,
                prev_continued_sessions=0,
                built_at=1,
            ),
        }
        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                client.calls.clear()
                triple_total = sessions._compute_boundary_total_sessions(
                    svc,
                    triple_slots,
                    partial_joins,
                    table="request_facts_v2",
                    req_ts_sql="event_timestamp",
                    is_real_ch=True,
                )
                assert triple_total == 7, (analyzer, nulls)
                assert len(client.calls) == 1, (analyzer, nulls, client.calls)
                q = client.calls[0]
                assert not re.search(rf"\b{SESSION_GAP_BUCKETS_TABLE}\b", q)
                assert q.count(" UNION ALL ") == 1 and q.count("INNER JOIN") == 2
                assert "edge_idx" in q and "lagInFrame" not in q and "WINDOW " not in q
                edge_rows = client.execute(q, {"service_id": _SERVICE_ID})
                assert {(int(r["edge_idx"]), int(r["delta"])) for r in edge_rows} == {(0, -1), (1, 0)}, (
                    analyzer,
                    nulls,
                    edge_rows,
                )


def test_r27b_boundary_totals_partial_edges_use_covering_buckets(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    b_lead = datetime(2026, 12, 26, 4, 30, tzinfo=UTC)
    b_mid = datetime(2026, 12, 26, 5, 0, tzinfo=UTC)
    b_trail = datetime(2026, 12, 26, 5, 30, tzinfo=UTC)
    lead_start = datetime(2026, 12, 26, 4, 42, 0, tzinfo=UTC)
    trail_end = datetime(2026, 12, 26, 5, 45, 0, tzinfo=UTC)

    def _raw_total(
        svc: HighScaleService, start_dt: datetime, end_dt: datetime, *, table: str = "request_facts_v2"
    ) -> int:
        req_ts_sql = sessions.request_timestamp_sql(table)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1" if table == "request_facts_v2" else "0")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        _clear_caches()
        res = sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50),
            start_dt.isoformat(),
            end_dt.isoformat(),
        )
        assert req_ts_sql
        return int(res["total"])

    # (a) Leading settled edge + (b) trailing settled edge + (d) single-bucket raw fallback + (e) analyzer=0/1.
    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "r27b-settled-lead",
            [
                # Excluded: strictly before lead_start, including start_ms - 1ms.
                {"ts": b_lead + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "pre"},
                {
                    "ts": lead_start - timedelta(milliseconds=1),
                    "client_ip": "198.51.100.2",
                    "ja4": "pre1ms",
                },
                # Included: exact start_ms.
                {"ts": lead_start, "client_ip": "198.51.100.3", "ja4": "eq"},
                # Straddling start_ms and continuing into b_mid (04:55 -> 05:10 = 900s <= 1800s).
                {"ts": b_lead + timedelta(minutes=5), "client_ip": "198.51.100.4", "ja4": "strad_cont"},
                {"ts": b_lead + timedelta(minutes=25), "client_ip": "198.51.100.4", "ja4": "strad_cont"},
                # Straddling start_ms and NOT continuing into b_mid (04:43 -> 05:15 = 1920s > 1800s).
                {"ts": b_lead + timedelta(minutes=5), "client_ip": "198.51.100.5", "ja4": "strad_split"},
                {"ts": b_lead + timedelta(minutes=13), "client_ip": "198.51.100.5", "ja4": "strad_split"},
                # After-start only, plus NULL IP vs '::' IP distinction.
                {"ts": b_lead + timedelta(minutes=20), "client_ip": None, "ja4": ""},
                {"ts": b_lead + timedelta(minutes=21), "client_ip": "::", "ja4": ""},
                # Key for single-bucket test: events < 04:40 and >= 04:50 with zero events in [04:40, 04:50).
                {"ts": b_lead + timedelta(minutes=6), "client_ip": "198.51.100.9", "ja4": "bridge_out"},
                {"ts": b_lead + timedelta(minutes=24), "client_ip": "198.51.100.9", "ja4": "bridge_out"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r27b-settled-mid",
            [
                {"ts": b_mid + timedelta(minutes=10), "client_ip": "198.51.100.4", "ja4": "strad_cont"},
                {"ts": b_mid + timedelta(minutes=15), "client_ip": "198.51.100.5", "ja4": "strad_split"},
                {"ts": b_mid + timedelta(minutes=20), "client_ip": "198.51.100.20", "ja4": "mid_cont"},
                {"ts": b_mid + timedelta(minutes=5), "client_ip": "198.51.100.21", "ja4": "mid_split"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r27b-settled-trail",
            [
                # Included: before trail_end, exact end_ms - 1ms.
                {"ts": b_trail + timedelta(minutes=5), "client_ip": "198.51.100.30", "ja4": "tb"},
                {
                    "ts": trail_end - timedelta(milliseconds=1),
                    "client_ip": "198.51.100.31",
                    "ja4": "tb1ms",
                },
                # Excluded: exact end_ms and strictly after end_ms.
                {"ts": trail_end, "client_ip": "198.51.100.32", "ja4": "teq"},
                {"ts": b_trail + timedelta(minutes=25), "client_ip": "198.51.100.33", "ja4": "taft"},
                # Straddling trail_end and continued from b_mid (05:20 -> 05:32 = 720s <= 1800s).
                {"ts": b_trail + timedelta(minutes=2), "client_ip": "198.51.100.20", "ja4": "mid_cont"},
                {"ts": b_trail + timedelta(minutes=25), "client_ip": "198.51.100.20", "ja4": "mid_cont"},
                # Straddling trail_end and NOT continued from b_mid (05:05 -> 05:42 = 2220s > 1800s).
                {"ts": b_trail + timedelta(minutes=12), "client_ip": "198.51.100.21", "ja4": "mid_split"},
                {"ts": b_trail + timedelta(minutes=26), "client_ip": "198.51.100.21", "ja4": "mid_split"},
            ],
        )
        svc, client = _make_service(db)
        for bkt in (b_lead, b_mid, b_trail):
            assert (
                session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, bkt, now=now).status
                == "compacted"
            )
        m_mid = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_mid)
        assert m_mid is not None
        joins = session_settled_rollup.read_settled_session_bucket_joins(client, _SERVICE_ID, b_mid, b_trail)
        assert joins is not None

        monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)

        expected_full = _raw_total(svc, lead_start, trail_end)
        slots_both = (
            sessions._SessionSlot(lead_start, b_mid, "raw"),
            sessions._SessionSlot(b_mid, b_trail, "settled", generation=m_mid.generation),
            sessions._SessionSlot(b_trail, trail_end, "raw"),
        )
        # Single-bucket raw window [04:40, 04:50): only strad_split (04:43) is inside; bridge_out must NOT match!
        sb_start = datetime(2026, 12, 26, 4, 40, 0, tzinfo=UTC)
        sb_end = datetime(2026, 12, 26, 4, 50, 0, tzinfo=UTC)
        expected_sb = _raw_total(svc, sb_start, sb_end)
        assert expected_sb == 3  # strad_split, eq (04:42), bridge_out excluded!
        slots_single = (sessions._SessionSlot(sb_start, sb_end, "raw"),)
        # Overlapping tuple returned by _split_30m_window(sb_start, sb_end) must also stay raw.
        assert (
            sessions._partial_edge_info(
                (sessions._SessionSlot(sb_start, b_mid, "raw"), sessions._SessionSlot(b_lead, sb_end, "raw")), 0
            )
            is None
        )
        assert (
            sessions._partial_edge_info(
                (sessions._SessionSlot(sb_start, b_mid, "raw"), sessions._SessionSlot(b_lead, sb_end, "raw")), 1
            )
            is None
        )
        # Sub-millisecond bound must fall back to raw.
        sub_ms_slots = (
            sessions._SessionSlot(lead_start.replace(microsecond=123), b_mid, "raw"),
            sessions._SessionSlot(b_mid, b_trail, "settled", generation=m_mid.generation),
        )
        assert sessions._partial_edge_info(sub_ms_slots, 0) is None

        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                _clear_caches()
                client.calls.clear()
                got_both = sessions._compute_boundary_total_sessions(
                    svc,
                    slots_both,
                    joins,
                    table="request_facts_v2",
                    req_ts_sql="event_timestamp",
                    is_real_ch=True,
                )
                assert got_both == expected_full, (analyzer, nulls)
                bt_both = [q for q in client.calls if "/* sessions:boundary_totals */" in q]
                assert bt_both
                assert all("FROM request_facts_v2" not in q for q in bt_both)
                assert any(f"FROM {sessions.SESSION_GAP_BUCKETS_SETTLED_TABLE} " in q for q in bt_both)
                assert all(f"FROM {SESSION_GAP_BUCKETS_TABLE} " not in q for q in bt_both)

                # Empty settled leading/trailing edges skip data queries entirely.
                empty_lead_b = b_lead - timedelta(minutes=30)
                assert session_settled_rollup.compact_settled_session_bucket(
                    client, _SERVICE_ID, empty_lead_b, now=now
                ).status in ("compacted", "clean")
                empty_slots = (
                    sessions._SessionSlot(empty_lead_b + timedelta(minutes=10), b_lead, "raw"),
                    sessions._SessionSlot(b_mid, b_trail, "settled", generation=m_mid.generation),
                )
                client.calls.clear()
                assert (
                    sessions._compute_boundary_total_sessions(
                        svc,
                        empty_slots,
                        joins,
                        table="request_facts_v2",
                        req_ts_sql="event_timestamp",
                        is_real_ch=True,
                    )
                    == 4
                )
                assert not any("/* sessions:boundary_totals */" in q for q in client.calls)

                # Single-bucket MUST fall back to raw request_facts_v2.
                client.calls.clear()
                got_sb = sessions._compute_boundary_total_sessions(
                    svc,
                    slots_single,
                    {},
                    table="request_facts_v2",
                    req_ts_sql="event_timestamp",
                    is_real_ch=True,
                )
                assert got_sb == expected_sb, (analyzer, nulls)
                bt_sb = [q for q in client.calls if "/* sessions:boundary_totals */" in q]
                assert len(bt_sb) == 1
                assert "FROM request_facts_v2" in bt_sb[0]
                assert sessions.SESSION_GAP_BUCKETS_SETTLED_TABLE not in bt_sb[0]

        # Dirtying a settled leading edge routes to live session_gap_buckets (not stale settled).
        _seed_batch(
            db,
            _SERVICE_ID,
            "r27b-lead-late",
            [{"ts": b_lead + timedelta(minutes=28), "client_ip": "198.51.100.88", "ja4": "late"}],
        )
        session_settled_rollup.mark_session_buckets_dirty(client, _SERVICE_ID, [b_lead], now=now + timedelta(seconds=5))
        expected_dirty = _raw_total(svc, lead_start, trail_end)
        assert expected_dirty == expected_full + 1
        _clear_caches()
        client.calls.clear()
        got_dirty = sessions._compute_boundary_total_sessions(
            svc, slots_both, joins, table="request_facts_v2", req_ts_sql="event_timestamp", is_real_ch=True
        )
        assert got_dirty == expected_dirty
        bt_dirty = [q for q in client.calls if "/* sessions:boundary_totals */" in q]
        assert bt_dirty
        assert any(f"FROM {SESSION_GAP_BUCKETS_TABLE} " in q for q in bt_dirty)
        assert all("FROM request_facts_v2" not in q for q in bt_dirty)

    # (c) Live multi-batch partial edge buckets (one batch < start_ms, another >= start_ms; incomplete falls back to raw).
    with _isolated_chdb() as (db, _):
        # Leading live edge: same key across two batches (batch 1 < lead_start, batch 2 >= lead_start).
        _seed_batch(
            db,
            _SERVICE_ID,
            "r27b-live-l1",
            [
                {"ts": b_lead + timedelta(minutes=2), "client_ip": "198.51.100.40", "ja4": "mb_lead_in"},
                {"ts": b_lead + timedelta(minutes=3), "client_ip": "198.51.100.41", "ja4": "mb_lead_out"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r27b-live-l2",
            [
                {"ts": b_lead + timedelta(minutes=26), "client_ip": "198.51.100.40", "ja4": "mb_lead_in"},
                {"ts": b_lead + timedelta(minutes=11), "client_ip": "198.51.100.41", "ja4": "mb_lead_out"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r27b-live-mid",
            [
                {"ts": b_mid + timedelta(minutes=10), "client_ip": "198.51.100.40", "ja4": "mb_lead_in"},
                {"ts": b_mid + timedelta(minutes=20), "client_ip": "198.51.100.50", "ja4": "mb_trail_in"},
            ],
        )
        # Trailing live edge: same key across two batches (batch 1 >= trail_end, batch 2 < trail_end).
        _seed_batch(
            db,
            _SERVICE_ID,
            "r27b-live-t1",
            [
                {"ts": b_trail + timedelta(minutes=25), "client_ip": "198.51.100.50", "ja4": "mb_trail_in"},
                {"ts": b_trail + timedelta(minutes=20), "client_ip": "198.51.100.51", "ja4": "mb_trail_out"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r27b-live-t2",
            [
                {"ts": b_trail + timedelta(minutes=5), "client_ip": "198.51.100.50", "ja4": "mb_trail_in"},
                {"ts": b_trail + timedelta(minutes=28), "client_ip": "198.51.100.51", "ja4": "mb_trail_out"},
            ],
        )
        svc, client = _make_service(db)
        monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)

        expected_live = _raw_total(svc, lead_start, trail_end)
        assert expected_live == 2
        slots_live = (
            sessions._SessionSlot(lead_start, b_mid, "raw"),
            sessions._SessionSlot(b_mid, b_trail, "live"),
            sessions._SessionSlot(b_trail, trail_end, "raw"),
        )
        for analyzer in (0, 1):
            db.query(f"SET enable_analyzer = {analyzer}")
            _clear_caches()
            client.calls.clear()
            got_live = sessions._compute_boundary_total_sessions(
                svc, slots_live, {}, table="request_facts_v2", req_ts_sql="event_timestamp", is_real_ch=True
            )
            assert got_live == expected_live, analyzer
            bt_live = [q for q in client.calls if "/* sessions:boundary_totals */" in q]
            assert len(bt_live) == 1
            assert all("FROM request_facts_v2" not in q for q in bt_live)
            assert all(q.count(f"FROM {SESSION_GAP_BUCKETS_TABLE} ") == 1 for q in bt_live)

        # Incomplete live leading edge (missing session_gap_buckets row) MUST fall back to raw request_facts_v2.
        _seed_batch(
            db,
            _SERVICE_ID,
            "r27b-live-gap",
            [{"ts": b_lead + timedelta(minutes=22), "client_ip": "198.51.100.77", "ja4": "gap_only"}],
            emit_session_rollup=False,
        )
        expected_gap = _raw_total(svc, lead_start, trail_end)
        assert expected_gap == 3
        _clear_caches()
        client.calls.clear()
        got_gap = sessions._compute_boundary_total_sessions(
            svc, slots_live, {}, table="request_facts_v2", req_ts_sql="event_timestamp", is_real_ch=True
        )
        assert got_gap == expected_gap
        bt_gap = [q for q in client.calls if "/* sessions:boundary_totals */" in q]
        assert len(bt_gap) == 1
        # Only the incomplete leading edge (edge 0) falls back to request_facts_v2; trailing edge stays live.
        assert sum(q.count("FROM request_facts_v2") for q in bt_gap) == 1
        assert sum(q.count(f"FROM {SESSION_GAP_BUCKETS_TABLE} ") for q in bt_gap) == 1


def test_r28_settled_buckets_single_query_and_edge_batching(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    b_lead = datetime(2026, 12, 26, 4, 30, tzinfo=UTC)
    b_mid1 = datetime(2026, 12, 26, 5, 0, tzinfo=UTC)
    b_mid2 = datetime(2026, 12, 26, 5, 30, tzinfo=UTC)
    b_trail = datetime(2026, 12, 26, 6, 0, tzinfo=UTC)
    lead_start = datetime(2026, 12, 26, 4, 42, 0, tzinfo=UTC)
    trail_end = datetime(2026, 12, 26, 6, 15, 0, tzinfo=UTC)

    def _raw_total(svc: HighScaleService, start_dt: datetime, end_dt: datetime) -> int:
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        _clear_caches()
        res = sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50),
            start_dt.isoformat(),
            end_dt.isoformat(),
        )
        return int(res["total"])

    def _settled_calls(client: _ChdbClient) -> list[tuple[str, dict[str, Any] | None]]:
        return [
            (q, p)
            for q, p in zip(client.calls, client.params_log, strict=True)
            if "/* sessions:settled_buckets */" in q
        ]

    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "r28-lead",
            [
                {"ts": b_lead + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "pre"},
                {"ts": lead_start + timedelta(minutes=2), "client_ip": "198.51.100.2", "ja4": "lead_cont"},
                {"ts": lead_start + timedelta(minutes=4), "client_ip": "198.51.100.3", "ja4": "lead_only"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r28-mid1",
            [
                {"ts": b_mid1 + timedelta(minutes=10), "client_ip": "198.51.100.2", "ja4": "lead_cont"},
                {"ts": b_mid1 + timedelta(minutes=20), "client_ip": "198.51.100.4", "ja4": "mid_cont"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r28-mid2",
            [
                {"ts": b_mid2 + timedelta(minutes=5), "client_ip": "198.51.100.4", "ja4": "mid_cont"},
                {"ts": b_mid2 + timedelta(minutes=22), "client_ip": "198.51.100.5", "ja4": "trail_cont"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r28-trail",
            [
                {"ts": b_trail + timedelta(minutes=5), "client_ip": "198.51.100.5", "ja4": "trail_cont"},
                {"ts": b_trail + timedelta(minutes=10), "client_ip": "198.51.100.6", "ja4": "trail_only"},
                {"ts": b_trail + timedelta(minutes=25), "client_ip": "198.51.100.7", "ja4": "post"},
            ],
        )
        svc, client = _make_service(db)
        for bkt in (b_lead, b_mid1, b_mid2, b_trail):
            assert (
                session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, bkt, now=now).status
                == "compacted"
            )
        monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)

        expected_unaligned = _raw_total(svc, lead_start, trail_end)
        expected_aligned = _raw_total(svc, b_mid1, b_trail)
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        req = SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50)

        # Cold unaligned: exactly 1 settled_buckets query covering interior + both edges.
        _clear_caches()
        client.calls.clear()
        client.params_log.clear()
        cold = sessions.sessions_endpoint(svc, req, lead_start.isoformat(), trail_end.isoformat())
        assert cold["total"] == expected_unaligned
        cold_sb = _settled_calls(client)
        assert len(cold_sb) == 1
        assert cold_sb[0][1] is not None
        assert cold_sb[0][1]["start"] == b_lead
        assert cold_sb[0][1]["end"] == b_trail + timedelta(minutes=30)

        # Warm unaligned (coverage cache warm, response memo cleared): 1 batched IN query for edge buckets only.
        sessions._sessions_memo.cache.clear()
        client.calls.clear()
        client.params_log.clear()
        warm = sessions.sessions_endpoint(svc, req, lead_start.isoformat(), trail_end.isoformat())
        assert warm["total"] == expected_unaligned
        warm_sb = _settled_calls(client)
        assert len(warm_sb) == 1
        warm_sql = warm_sb[0][0]
        assert "gap_bucket IN (" in warm_sql
        assert f"toDateTime({int(b_lead.timestamp())}, 'UTC')" in warm_sql
        assert f"toDateTime({int(b_trail.timestamp())}, 'UTC')" in warm_sql
        assert f"toDateTime({int(b_mid1.timestamp())}, 'UTC')" not in warm_sql
        assert f"toDateTime({int(b_mid2.timestamp())}, 'UTC')" not in warm_sql

        # Aligned: unchanged (1 cold, 0 warm).
        _clear_caches()
        client.calls.clear()
        client.params_log.clear()
        aligned_cold = sessions.sessions_endpoint(svc, req, b_mid1.isoformat(), b_trail.isoformat())
        assert aligned_cold["total"] == expected_aligned
        aligned_sb = _settled_calls(client)
        assert len(aligned_sb) == 1
        assert aligned_sb[0][1] is not None
        assert aligned_sb[0][1]["start"] == b_mid1
        assert aligned_sb[0][1]["end"] == b_trail

        sessions._sessions_memo.cache.clear()
        client.calls.clear()
        client.params_log.clear()
        aligned_warm = sessions.sessions_endpoint(svc, req, b_mid1.isoformat(), b_trail.isoformat())
        assert aligned_warm["total"] == expected_aligned
        assert _settled_calls(client) == []

        # Sub-ms leading edge must not widen settled_start.
        lead_sub = lead_start.replace(microsecond=123)
        expected_sub = _raw_total(svc, lead_sub, trail_end)
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        _clear_caches()
        client.calls.clear()
        client.params_log.clear()
        sub_res = sessions.sessions_endpoint(svc, req, lead_sub.isoformat(), trail_end.isoformat())
        assert sub_res["total"] == expected_sub
        sub_sb = _settled_calls(client)
        assert len(sub_sb) == 1
        assert sub_sb[0][1] is not None
        assert sub_sb[0][1]["start"] == b_mid1
        assert sub_sb[0][1]["end"] == b_trail + timedelta(minutes=30)

        # Direct _compute_boundary_total_sessions tests: None, narrower snapshot, half-covered, covered-empty.
        m_mid1 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_mid1)
        m_mid2 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_mid2)
        m_lead = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_lead)
        assert m_mid1 and m_mid2 and m_lead
        joins = session_settled_rollup.read_settled_session_bucket_joins(client, _SERVICE_ID, b_mid1, b_trail)
        assert joins is not None
        slots = (
            sessions._SessionSlot(lead_start, b_mid1, "raw"),
            sessions._SessionSlot(b_mid1, b_mid2, "settled", generation=m_mid1.generation),
            sessions._SessionSlot(b_mid2, b_trail, "settled", generation=m_mid2.generation),
            sessions._SessionSlot(b_trail, trail_end, "raw"),
        )

        # settled_snapshot=None batches both edge lookups into 1 IN query.
        client.calls.clear()
        client.params_log.clear()
        got_none = sessions._compute_boundary_total_sessions(
            svc, slots, joins, table="request_facts_v2", req_ts_sql="event_timestamp", is_real_ch=True
        )
        assert got_none == expected_unaligned
        none_sb = _settled_calls(client)
        assert len(none_sb) == 1
        assert "gap_bucket IN (" in none_sb[0][0]
        assert f"toDateTime({int(b_lead.timestamp())}, 'UTC')" in none_sb[0][0]
        assert f"toDateTime({int(b_trail.timestamp())}, 'UTC')" in none_sb[0][0]

        # Narrower snapshot (aligned coalesce leader) probes both uncovered edges in 1 IN query.
        narrow_snap = (
            int(b_mid1.timestamp()),
            int(b_trail.timestamp()),
            {int(b_mid1.timestamp()): m_mid1, int(b_mid2.timestamp()): m_mid2},
        )
        client.calls.clear()
        client.params_log.clear()
        got_narrow = sessions._compute_boundary_total_sessions(
            svc,
            slots,
            joins,
            table="request_facts_v2",
            req_ts_sql="event_timestamp",
            is_real_ch=True,
            settled_snapshot=narrow_snap,
        )
        assert got_narrow == expected_unaligned
        narrow_sb = _settled_calls(client)
        assert len(narrow_sb) == 1
        assert "gap_bucket IN (" in narrow_sb[0][0]
        assert f"toDateTime({int(b_lead.timestamp())}, 'UTC')" in narrow_sb[0][0]
        assert f"toDateTime({int(b_trail.timestamp())}, 'UTC')" in narrow_sb[0][0]

        # Half-covered snapshot probes only the uncovered trailing edge.
        half_snap = (
            int(b_lead.timestamp()),
            int(b_trail.timestamp()),
            {int(b_lead.timestamp()): m_lead, int(b_mid1.timestamp()): m_mid1, int(b_mid2.timestamp()): m_mid2},
        )
        client.calls.clear()
        client.params_log.clear()
        got_half = sessions._compute_boundary_total_sessions(
            svc,
            slots,
            joins,
            table="request_facts_v2",
            req_ts_sql="event_timestamp",
            is_real_ch=True,
            settled_snapshot=half_snap,
        )
        assert got_half == expected_unaligned
        half_sb = _settled_calls(client)
        assert len(half_sb) == 1
        assert "gap_bucket IN (" in half_sb[0][0]
        assert f"toDateTime({int(b_lead.timestamp())}, 'UTC')" not in half_sb[0][0]
        assert f"toDateTime({int(b_trail.timestamp())}, 'UTC')" in half_sb[0][0]

        # Covered-but-empty snapshot (e.g. dirty/fail-closed) does NOT re-query settled_buckets.
        _clear_caches()
        client.calls.clear()
        client.params_log.clear()
        empty_snap = (int(b_lead.timestamp()), int((b_trail + timedelta(minutes=30)).timestamp()), {})
        got_empty = sessions._compute_boundary_total_sessions(
            svc,
            slots,
            joins,
            table="request_facts_v2",
            req_ts_sql="event_timestamp",
            is_real_ch=True,
            settled_snapshot=empty_snap,
        )
        assert got_empty == expected_unaligned
        assert _settled_calls(client) == []

        # Concurrent coalesce: aligned leader's narrower snapshot bounds are preserved for unaligned follower.
        _clear_caches()
        entered = threading.Event()
        follower_waiting = threading.Event()
        release = threading.Event()
        orig_read = sessions.read_settled_session_buckets
        orig_coalesce = sessions.coalesce
        results: dict[str, Any] = {}

        def _gated_read(*args: Any, **kwargs: Any) -> Any:
            if not entered.is_set():
                entered.set()
                release.wait(timeout=5.0)
            return orig_read(*args, **kwargs)

        def _tracking_coalesce(key: str, build: Any) -> Any:
            if threading.current_thread().name == "unaligned-follower":
                follower_waiting.set()
            return orig_coalesce(key, build)

        monkeypatch.setattr(sessions, "read_settled_session_buckets", _gated_read)
        monkeypatch.setattr(sessions, "coalesce", _tracking_coalesce)

        def _run_aligned_leader() -> None:
            results["leader"] = sessions._fetch_session_rollup_coverage(
                svc, b_mid1, b_trail, include_settled=True, return_weight_mode=True
            )

        def _run_unaligned_follower() -> None:
            results["follower"] = sessions._fetch_session_rollup_coverage(
                svc,
                b_mid1,
                b_trail,
                include_settled=True,
                return_weight_mode=True,
                settled_bounds=(b_lead, b_trail + timedelta(minutes=30)),
                return_settled_snapshot=True,
            )

        t_leader = threading.Thread(target=_run_aligned_leader, name="aligned-leader")
        t_follower = threading.Thread(target=_run_unaligned_follower, name="unaligned-follower")
        try:
            t_leader.start()
            assert entered.wait(timeout=5.0)
            t_follower.start()
            assert follower_waiting.wait(timeout=5.0)
            threading.Event().wait(0.02)
        finally:
            release.set()
            t_leader.join(timeout=5.0)
            t_follower.join(timeout=5.0)
        assert results["leader"] is not None
        assert results["follower"] is not None
        follower_packed, follower_snap = results["follower"]
        assert follower_packed == results["leader"]
        assert follower_snap is not None
        assert (follower_snap[0], follower_snap[1]) == (int(b_mid1.timestamp()), int(b_trail.timestamp()))
        assert int(b_lead.timestamp()) not in follower_snap[2]
        assert int(b_trail.timestamp()) not in follower_snap[2]


def test_r32_boundary_totals_batches_unsettled_edge_coverage(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    b_lead = datetime(2026, 12, 26, 4, 30, tzinfo=UTC)
    b_mid = datetime(2026, 12, 26, 5, 0, tzinfo=UTC)
    b_trail = datetime(2026, 12, 26, 5, 30, tzinfo=UTC)
    lead_start = datetime(2026, 12, 26, 4, 42, 0, tzinfo=UTC)
    trail_end = datetime(2026, 12, 26, 5, 45, 0, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "r32-live-lead",
            [
                {"ts": b_lead + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "pre"},
                {"ts": lead_start + timedelta(minutes=3), "client_ip": "198.51.100.2", "ja4": "lead_cont"},
                {"ts": lead_start + timedelta(minutes=5), "client_ip": "198.51.100.3", "ja4": "lead_only"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r32-mid",
            [
                {"ts": b_mid + timedelta(minutes=5), "client_ip": "198.51.100.2", "ja4": "lead_cont"},
                {"ts": b_mid + timedelta(minutes=20), "client_ip": "198.51.100.4", "ja4": "trail_cont"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r32-live-trail",
            [
                {"ts": b_trail + timedelta(minutes=5), "client_ip": "198.51.100.4", "ja4": "trail_cont"},
                {"ts": b_trail + timedelta(minutes=8), "client_ip": "198.51.100.5", "ja4": "trail_only"},
                {"ts": b_trail + timedelta(minutes=25), "client_ip": "198.51.100.6", "ja4": "post"},
            ],
        )
        svc, client = _make_service(db)
        assert (
            session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_mid, now=now).status
            == "compacted"
        )
        m_mid = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_mid)
        assert m_mid is not None
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        _clear_caches()
        expected = int(
            sessions.sessions_endpoint(
                svc,
                SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50),
                lead_start.isoformat(),
                trail_end.isoformat(),
            )["total"]
        )

        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        slots = (
            sessions._SessionSlot(lead_start, b_mid, "raw"),
            sessions._SessionSlot(b_mid, b_trail, "settled", generation=m_mid.generation),
            sessions._SessionSlot(b_trail, trail_end, "raw"),
        )
        _clear_caches()
        client.calls.clear()
        got_cold = sessions._compute_boundary_total_sessions(
            svc, slots, {}, table="request_facts_v2", req_ts_sql="event_timestamp", is_real_ch=True
        )
        assert got_cold == expected
        cov_calls_cold = [q for q in client.calls if "/* sessions:rollup_coverage */" in q]
        assert len(cov_calls_cold) == 1

        # Second call reuses the populated visibility + coverage caches (0 coverage queries).
        client.calls.clear()
        got_warm = sessions._compute_boundary_total_sessions(
            svc, slots, {}, table="request_facts_v2", req_ts_sql="event_timestamp", is_real_ch=True
        )
        assert got_warm == expected
        assert not [q for q in client.calls if "/* sessions:rollup_coverage */" in q]


def test_r32_suffix_page_fetches_ja4_dict_once_across_expansion(monkeypatch: pytest.MonkeyPatch) -> None:
    base = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)
    slots = tuple(
        sessions._SessionSlot(
            base + timedelta(minutes=30 * i),
            base + timedelta(minutes=30 * (i + 1)),
            "settled",
            generation=1,
        )
        for i in range(12)
    )
    end_dt = slots[-1].end_dt
    ja4_calls: list[tuple[datetime, datetime]] = []

    def _fake_ja4(_svc: Any, s_dt: datetime, e_dt: datetime) -> tuple[list[str] | None, bool]:
        ja4_calls.append((s_dt, e_dt))
        return ["j1"], False

    keyed_prefetched: list[tuple[list[str] | None, bool] | None] = []

    def _fake_keyed(
        _svc: Any,
        _sources: Any,
        _params: dict[str, Any],
        *,
        prefetched_ja4: tuple[list[str] | None, bool] | None = None,
        **_kwargs: Any,
    ) -> list[dict[str, Any]]:
        keyed_prefetched.append(prefetched_ja4)
        # Return too few rows on the first call so _try_suffix_sessions_page expands cut_idx.
        if len(keyed_prefetched) == 1:
            return [{"ip": "198.51.100.1", "ja4": "j1", "session_start": end_dt - timedelta(minutes=5)}]
        return [
            {
                "ip": f"198.51.100.{i}",
                "ja4": "j1",
                "session_start": end_dt - timedelta(minutes=1),
            }
            for i in range(1, 3)
        ]

    monkeypatch.setattr(sessions, "_fetch_rollup_ja4_literals", _fake_ja4)
    monkeypatch.setattr(sessions, "_keyed_sessions_page", _fake_keyed)
    monkeypatch.setattr(
        sessions,
        "_sources_for_slots",
        lambda *_a, **_k: (
            sessions._SessionPageSources(
                table="request_facts_v2",
                arms=(),
                settled_rollup_filter_sql="1=1",
            ),
            {},
        ),
    )
    monkeypatch.setattr(sessions, "_compute_boundary_total_sessions", lambda *_a, **_k: 2)
    res = sessions._try_suffix_sessions_page(
        object(),  # type: ignore[arg-type]
        slots,
        {},
        table="request_facts_v2",
        req_ts_sql="event_timestamp",
        is_real_ch=True,
        params={"service_id": _SERVICE_ID},
        offset=0,
        limit=2,
        sort_by="session_start",
        sort_dir="desc",
        end_dt=end_dt,
        rollup_outer_select="",
        use_rollup_ja4=True,
        ja4_start_dt=base,
    )
    assert res is not None and res[1] == 2
    assert len(keyed_prefetched) >= 2
    assert ja4_calls == [(base, end_dt)]
    assert keyed_prefetched == [(["j1"], False)] * len(keyed_prefetched)

    # Even when _fetch_rollup_ja4_literals returns (None, True) (uncached), it runs only once.
    ja4_calls.clear()
    keyed_prefetched.clear()
    monkeypatch.setattr(
        sessions, "_fetch_rollup_ja4_literals", lambda _s, s_dt, e_dt: ja4_calls.append((s_dt, e_dt)) or (None, True)
    )
    res_none = sessions._try_suffix_sessions_page(
        object(),  # type: ignore[arg-type]
        slots,
        {},
        table="request_facts_v2",
        req_ts_sql="event_timestamp",
        is_real_ch=True,
        params={"service_id": _SERVICE_ID},
        offset=0,
        limit=2,
        sort_by="session_start",
        sort_dir="desc",
        end_dt=end_dt,
        rollup_outer_select="",
        use_rollup_ja4=True,
        ja4_start_dt=base,
    )
    assert res_none is not None and len(keyed_prefetched) >= 2
    assert ja4_calls == [(base, end_dt)]
    assert keyed_prefetched == [(None, True)] * len(keyed_prefetched)


def test_r34_compact_clean_and_isolated_publish_repair_prev_gen_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 29, 23, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 29, 17, 30, tzinfo=UTC)
    b1 = datetime(2026, 12, 29, 18, 0, tzinfo=UTC)
    b2 = datetime(2026, 12, 29, 18, 30, tzinfo=UTC)
    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "r34-b0",
            [{"ts": b0 + timedelta(minutes=25), "client_ip": "198.51.100.1", "ja4": "c01"}],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r34-b1",
            [
                {"ts": b1 + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "c01"},
                {"ts": b1 + timedelta(minutes=25), "client_ip": "198.51.100.2", "ja4": "c12"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r34-b2",
            [{"ts": b2 + timedelta(minutes=5), "client_ip": "198.51.100.2", "ja4": "c12"}],
        )
        svc, client = _make_service(db)

        # Settle b2 first so it initially gets prev_gen = 0.
        assert (
            session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b2, now=now).status
            == "compacted"
        )
        m2 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b2)
        assert m2 is not None

        # Compact b0 so it exists as a clean predecessor for b1 later.
        assert (
            session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b0, now=now).status
            == "compacted"
        )
        m0 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b0)
        assert m0 is not None

        # Fail the prev_b write when compacting b1; next_b (b2) must still be attempted and repaired.
        orig_write = session_settled_rollup._write_bucket_join_row

        def _fail_b1_write(c: Any, sid: str, cur_b: datetime, *args: Any) -> None:
            if cur_b == b1:
                raise ClickHouseError("TRANSIENT", query_id="q", status_code=503, ch_code=999)
            orig_write(c, sid, cur_b, *args)

        with (
            patch.object(session_settled_rollup, "_write_bucket_join_row", side_effect=_fail_b1_write),
            pytest.raises(ClickHouseError, match="TRANSIENT"),
        ):
            session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b1, now=now)

        m1 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b1)
        assert m1 is not None
        joins_mid = session_settled_rollup.read_settled_session_bucket_joins(
            client, _SERVICE_ID, b0, b2 + timedelta(minutes=30)
        )
        assert joins_mid is not None
        assert (int(b2.timestamp()), m2.generation, m1.generation) in joins_mid
        assert (int(b1.timestamp()), m1.generation, m0.generation) not in joins_mid

        # Simulate b1 stuck with prev_gen=0 and b2 stuck with prev_gen=0.
        db.query(f"TRUNCATE TABLE {_JOINS_TABLE}")
        orig_write(client, _SERVICE_ID, b0, m0.generation, 0, 1, 0, 100)
        orig_write(client, _SERVICE_ID, b1, m1.generation, 0, 2, 0, 100)
        orig_write(client, _SERVICE_ID, b2, m2.generation, 0, 1, 0, 100)

        # Calling compact on clean b1 repairs both b1 (from b0) and next_b b2 (from b1).
        assert session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b1, now=now).status == "clean"
        joins_after = session_settled_rollup.read_settled_session_bucket_joins(
            client, _SERVICE_ID, b0, b2 + timedelta(minutes=30)
        )
        assert joins_after is not None
        assert joins_after[(int(b1.timestamp()), m1.generation, m0.generation)].prev_continued_sessions == 1
        assert joins_after[(int(b2.timestamp()), m2.generation, m1.generation)].prev_continued_sessions == 1
        assert session_settled_rollup.ensure_settled_session_bucket_join(client, _SERVICE_ID, b1, m1, now=now) is False
        assert session_settled_rollup.ensure_settled_session_bucket_join(client, _SERVICE_ID, b2, m2, now=now) is False

        # Querying /sessions over [b0, b2+30m) must hit joins with zero boundary_totals reads.
        monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        _clear_caches()
        client.calls.clear()
        res = sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50),
            b0.isoformat(),
            (b2 + timedelta(minutes=30)).isoformat(),
        )
        assert res["total"] == 2
        assert not any("/* sessions:boundary_totals */" in q for q in client.calls)


def test_r34_backfill_repairs_joins_bounded_and_under_verify_clean_and_max_buckets() -> None:
    now = datetime(2026, 12, 29, 23, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 29, 16, 30, tzinfo=UTC)
    b1 = datetime(2026, 12, 29, 17, 0, tzinfo=UTC)
    b2 = datetime(2026, 12, 29, 17, 30, tzinfo=UTC)
    b3 = datetime(2026, 12, 29, 18, 0, tzinfo=UTC)
    with _isolated_chdb() as (db, _):
        for idx, bkt in enumerate((b0, b1, b2, b3)):
            rows = [{"ts": bkt + timedelta(minutes=5), "client_ip": f"198.51.100.{idx}", "ja4": f"j{idx}"}]
            if idx < 3:
                rows.append({"ts": bkt + timedelta(minutes=25), "client_ip": f"203.0.113.{idx}", "ja4": f"c{idx}"})
            if idx > 0:
                rows.append(
                    {"ts": bkt + timedelta(minutes=5), "client_ip": f"203.0.113.{idx - 1}", "ja4": f"c{idx - 1}"}
                )
            _seed_batch(db, _SERVICE_ID, f"r34-bf-{idx}", rows)
        _, client = _make_service(db)
        markers = {}
        for bkt in (b0, b1, b2, b3):
            res = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, bkt, now=now)
            assert res.status == "compacted"
            m = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, bkt)
            assert m is not None
            markers[bkt] = m

        # Reset joins so every settled bucket only has prev_gen = 0.
        db.query(f"TRUNCATE TABLE {_JOINS_TABLE}")
        for bkt, row_count in ((b0, 2), (b1, 3), (b2, 3), (b3, 2)):
            session_settled_rollup._write_bucket_join_row(
                client, _SERVICE_ID, bkt, markers[bkt].generation, 0, row_count, 0, 100
            )

        # prev_marker is None and existing row is present -> no spurious rewrite.
        assert (
            session_settled_rollup.ensure_settled_session_bucket_join(client, _SERVICE_ID, b0, markers[b0], now=now)
            is False
        )

        # verify_clean=True with max_join_repairs=2 repairs only the 2 newest missing edges (b3, b2).
        r1 = session_settled_rollup.backfill_settled_sessions(
            client, _SERVICE_ID, days=1, apply=True, verify_clean=True, max_join_repairs=2, now=now
        )
        assert r1.joins_repaired == [b3, b2]
        assert not r1.aborted

        # max_buckets=0 (no compactions allowed) still repairs the remaining missing edge (b1).
        r2 = session_settled_rollup.backfill_settled_sessions(
            client, _SERVICE_ID, days=1, apply=True, max_buckets=0, max_join_repairs=2, now=now
        )
        assert r2.joins_repaired == [b1]
        assert not r2.aborted

        # Third sweep is completely idle (no inserts, no prev_continued_sessions join queries).
        client.calls.clear()
        r3 = session_settled_rollup.backfill_settled_sessions(
            client, _SERVICE_ID, days=1, apply=True, max_join_repairs=2, now=now
        )
        assert r3.joins_repaired == []
        assert not any("INNER JOIN" in q for q in client.calls)

        # Re-compact b1 cleanly with a new generation while skipping next_b join publish -> b2 has stale prev_gen.
        _seed_batch(
            db,
            _SERVICE_ID,
            "r34-bf-b1-late",
            [{"ts": b1 + timedelta(minutes=26), "client_ip": "198.51.100.99", "ja4": "late"}],
        )
        session_settled_rollup.mark_session_buckets_dirty(client, _SERVICE_ID, [b1], now=now + timedelta(seconds=5))
        orig_ensure = session_settled_rollup.ensure_settled_session_bucket_join

        def _skip_b2_once(c: Any, sid: str, cur_b: datetime, *args: Any, **kw: Any) -> bool:
            if cur_b == b2:
                return False
            return orig_ensure(c, sid, cur_b, *args, **kw)

        with patch.object(session_settled_rollup, "ensure_settled_session_bucket_join", side_effect=_skip_b2_once):
            recomp = session_settled_rollup.compact_settled_session_bucket(
                client, _SERVICE_ID, b1, now=now + timedelta(seconds=10)
            )
        assert recomp.status == "compacted" and recomp.generation is not None
        assert recomp.generation > markers[b1].generation

        r4 = session_settled_rollup.backfill_settled_sessions(
            client, _SERVICE_ID, days=1, apply=True, max_buckets=0, max_join_repairs=2, now=now + timedelta(seconds=15)
        )
        assert r4.joins_repaired == [b2]
        joins_final = session_settled_rollup.read_settled_session_bucket_joins(
            client, _SERVICE_ID, b0, b3 + timedelta(minutes=30)
        )
        assert joins_final is not None
        assert (int(b2.timestamp()), markers[b2].generation, recomp.generation) in joins_final


def test_r34_ensure_join_missing_table_on_write_and_backfill_join_failure_isolated() -> None:
    now = datetime(2026, 12, 29, 23, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 29, 17, 0, tzinfo=UTC)
    b1 = datetime(2026, 12, 29, 17, 30, tzinfo=UTC)
    b2 = datetime(2026, 12, 29, 18, 0, tzinfo=UTC)
    with _isolated_chdb() as (db, _):
        for idx, bkt in enumerate((b0, b1, b2)):
            _seed_batch(
                db,
                _SERVICE_ID,
                f"r34-iso-{idx}",
                [{"ts": bkt + timedelta(minutes=5), "client_ip": f"198.51.100.{idx}", "ja4": "x"}],
            )
        _, client = _make_service(db)
        markers = {}
        for bkt in (b0, b1, b2):
            assert (
                session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, bkt, now=now).status
                == "compacted"
            )
            m = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, bkt)
            assert m is not None
            markers[bkt] = m

        db.query(f"TRUNCATE TABLE {_JOINS_TABLE}")
        for bkt in (b0, b1, b2):
            session_settled_rollup._write_bucket_join_row(
                client, _SERVICE_ID, bkt, markers[bkt].generation, 0, 1, 0, 100
            )

        def _missing_on_write(*_a: Any, **_kw: Any) -> None:
            raise ClickHouseError("UNKNOWN_TABLE", query_id="q", status_code=404, ch_code=60)

        with patch.object(session_settled_rollup, "_write_bucket_join_row", side_effect=_missing_on_write):
            assert (
                session_settled_rollup.ensure_settled_session_bucket_join(client, _SERVICE_ID, b2, markers[b2], now=now)
                is False
            )

        # A transient failure on b2 records b2 in aborted and still repairs b1.
        orig_write = session_settled_rollup._write_bucket_join_row

        def _fail_b2(c: Any, sid: str, cur_b: datetime, *args: Any) -> None:
            if cur_b == b2:
                raise RuntimeError("timeout joining b2")
            orig_write(c, sid, cur_b, *args)

        with patch.object(session_settled_rollup, "_write_bucket_join_row", side_effect=_fail_b2):
            rep = session_settled_rollup.backfill_settled_sessions(
                client, _SERVICE_ID, days=1, apply=True, max_buckets=0, max_join_repairs=2, now=now
            )
        assert rep.aborted == [b2]
        assert rep.joins_repaired == [b1]

        # Attempt budget stops after max_join_repairs even when attempts fail.
        with patch.object(session_settled_rollup, "_write_bucket_join_row", side_effect=_fail_b2):
            capped = session_settled_rollup.backfill_settled_sessions(
                client, _SERVICE_ID, days=1, apply=True, max_buckets=0, max_join_repairs=1, now=now
            )
        assert capped.aborted == [b2]
        assert capped.joins_repaired == []

        with pytest.raises(ValueError, match="max_join_repairs"):
            session_settled_rollup.backfill_settled_sessions(
                client, _SERVICE_ID, days=1, apply=True, max_join_repairs=-1, now=now
            )


def test_r63_suffix_extend_batches_slots_and_chunks_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    slots_dt = [b0 + timedelta(minutes=30 * i) for i in range(7)]
    with _isolated_chdb() as (db, _):
        # Settled b0 (unrelated), settled b1..b2, live b3..b4, raw b5, settled b6 (cut_idx=6).
        _seed_batch(
            db,
            _SERVICE_ID,
            "ext_s0",
            [{"ts": slots_dt[0] + timedelta(minutes=5), "client_ip": "198.51.100.9", "ja4": "j9"}],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "ext_s1",
            [
                {"ts": slots_dt[1] + timedelta(minutes=20), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": slots_dt[1] + timedelta(minutes=25), "client_ip": "198.51.100.1", "ja4": "j1"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "ext_s2",
            [{"ts": slots_dt[2] + timedelta(minutes=15), "client_ip": "198.51.100.1", "ja4": "j1"}],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "ext_l3",
            [{"ts": slots_dt[3] + timedelta(minutes=15), "client_ip": "198.51.100.1", "ja4": "j1"}],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "ext_l4",
            [
                {"ts": slots_dt[4] + timedelta(minutes=15), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": slots_dt[4] + timedelta(minutes=20), "client_ip": "198.51.100.2", "ja4": "j2"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "ext_r5",
            [
                {"ts": slots_dt[5] + timedelta(minutes=10), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": slots_dt[5] + timedelta(minutes=15), "client_ip": "198.51.100.2", "ja4": "j2"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "ext_s6",
            [
                {"ts": slots_dt[6] + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": slots_dt[6] + timedelta(minutes=10), "client_ip": "198.51.100.3", "ja4": "j3"},
            ],
        )
        svc, client = _make_service(db)
        m0 = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, slots_dt[0], now=now)
        m1 = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, slots_dt[1], now=now)
        m2 = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, slots_dt[2], now=now)
        m6 = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, slots_dt[6], now=now)
        assert (
            m0.generation is not None
            and m1.generation is not None
            and m2.generation is not None
            and m6.generation is not None
        )

        slots = (
            sessions._SessionSlot(slots_dt[0], slots_dt[1], "settled", m0.generation),
            sessions._SessionSlot(slots_dt[1], slots_dt[2], "settled", m1.generation),
            sessions._SessionSlot(slots_dt[2], slots_dt[3], "settled", m2.generation),
            sessions._SessionSlot(slots_dt[3], slots_dt[4], "live", 0),
            sessions._SessionSlot(slots_dt[4], slots_dt[5], "live", 0),
            sessions._SessionSlot(slots_dt[5], slots_dt[6], "raw", 0),
            sessions._SessionSlot(slots_dt[6], slots_dt[6] + timedelta(minutes=30), "settled", m6.generation),
        )
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "0")

        # 1. Suspect that ends cleanly inside tail (no extension) fires 1 query and 0 reqs queries.
        no_ext_rows = [
            {
                "ip": "198.51.100.3",
                "ja4": "j3",
                "session_start": slots_dt[6] + timedelta(minutes=10),
                "session_end": slots_dt[6] + timedelta(minutes=10),
                "req_count": 1,
            }
        ]
        client.calls.clear()
        assert sessions._extend_session_end_suspects(
            svc,
            no_ext_rows,
            slots,
            6,
            [0],
            table="request_facts",
            req_ts_sql="event_timestamp",
            is_real_ch=True,
        )
        assert len([q for q in client.calls if "/* sessions:suffix_extend */" in q]) == 1
        assert len([q for q in client.calls if "/* sessions:suffix_extend_reqs */" in q]) == 0
        assert no_ext_rows[0]["req_count"] == 1

        # 2. Mixed suspects extending across raw + live + settled: 1 lookback + 1 tail reqs query.
        def _make_rows() -> list[dict[str, Any]]:
            return [
                {
                    "ip": "198.51.100.1",
                    "ja4": "j1",
                    "session_start": slots_dt[6] + timedelta(minutes=5),
                    "session_end": slots_dt[6] + timedelta(minutes=5),
                    "req_count": 1,
                },
                {
                    "ip": "198.51.100.3",
                    "ja4": "j3",
                    "session_start": slots_dt[6] + timedelta(minutes=10),
                    "session_end": slots_dt[6] + timedelta(minutes=10),
                    "req_count": 1,
                },
            ]

        rows_batched = _make_rows()
        client.calls.clear()
        assert sessions._extend_session_end_suspects(
            svc,
            rows_batched,
            slots,
            6,
            [0, 1],
            table="request_facts",
            req_ts_sql="event_timestamp",
            is_real_ch=True,
        )
        ext_calls = [q for q in client.calls if "/* sessions:suffix_extend */" in q]
        exr_calls = [q for q in client.calls if "/* sessions:suffix_extend_reqs */" in q]
        assert len(ext_calls) == 1
        assert len(exr_calls) == 1
        assert "(gap_bucket, generation) IN (" in ext_calls[0]
        assert "gap_bucket IN (" in ext_calls[0]
        assert ext_calls[0].count("FROM session_gap_buckets WHERE") == 1
        assert ext_calls[0].count("FROM session_gap_buckets_settled_v1 WHERE") == 1
        assert "(gap_bucket, generation) IN (" not in exr_calls[0]
        assert str(int(slots_dt[6].timestamp())) in exr_calls[0]
        assert str(int(slots_dt[1].timestamp())) not in exr_calls[0]
        assert rows_batched[0]["session_start"] == slots_dt[1] + timedelta(minutes=20)
        assert rows_batched[0]["req_count"] == 7
        assert rows_batched[1]["req_count"] == 1

        # 3. Chunking keys (_SUFFIX_EXTEND_KEY_CHUNK_SIZE=1) preserves exact parity.
        rows_chunked = _make_rows()
        with patch.object(sessions, "_SUFFIX_EXTEND_KEY_CHUNK_SIZE", 1):
            client.calls.clear()
            assert sessions._extend_session_end_suspects(
                svc,
                rows_chunked,
                slots,
                6,
                [0, 1],
                table="request_facts",
                req_ts_sql="event_timestamp",
                is_real_ch=True,
            )
            assert len([q for q in client.calls if "/* sessions:suffix_extend */" in q]) == 2
        assert rows_chunked == rows_batched


def test_r63_packed_flags_and_rollup_ja4_pushdown() -> None:
    b0 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    packed_no_ja4 = sessions._build_packed_sessions_page_sql(
        "service_id={service_id:String}",
        ja4_values=["", "abc"],
        base_s=int(b0.timestamp()),
        end_s=int((b0 + timedelta(hours=1)).timestamp()) + 1,
        sort_by="session_start",
        sort_dir="desc",
        allow_ipv6=False,
        table="request_facts_v2",
        assume_bounds_enforced=True,
        flag_ja4=False,
        include_total_window=False,
        offset_is_zero=True,
    )
    assert packed_no_ja4 is not None
    assert "max(toUInt8(jid !=" not in packed_no_ja4[0]
    assert "toUInt8(0) AS any_ja4" in packed_no_ja4[0]
    assert "needs_fallback_row AS needs_fallback" in packed_no_ja4[0]

    packed_ja4 = sessions._build_packed_sessions_page_sql(
        "service_id={service_id:String}",
        ja4_values=["", "abc"],
        base_s=int(b0.timestamp()),
        end_s=int((b0 + timedelta(hours=1)).timestamp()) + 1,
        sort_by="session_start",
        sort_dir="desc",
        allow_ipv6=False,
        table="request_facts_v2",
        assume_bounds_enforced=True,
        flag_ja4=True,
        offset_is_zero=False,
    )
    assert packed_ja4 is not None
    assert "max(toUInt8(jid != 0)) OVER () AS any_ja4" in packed_ja4[0]
    assert "count() OVER () AS total_sessions" in packed_ja4[0]

    sources = sessions._SessionPageSources(
        table="request_facts_v2",
        arms=(),
        rollup_filter_sql=(
            f"WHERE service_id={{service_id:String}} AND gap_bucket = toDateTime({int(b0.timestamp())}, 'UTC') "
            "AND publication_state='visible'"
        ),
        settled_rollup_filter_sql=(
            f"WHERE service_id={{service_id:String}} AND gap_bucket = toDateTime({int(b0.timestamp())}, 'UTC') "
            "AND generation = toUInt64(1)"
        ),
        live_weight_mode="unweighted",
    )
    cte_sql = sessions._build_session_rollup_cte(sources)
    assert "GROUP BY gap_bucket, has_ip, client_ip, ja4" in cte_sql
    assert "GROUP BY has_ip, client_ip, ja4, gap_bucket" not in cte_sql

    keyed_sql = sessions._build_keyed_sessions_page_sql(
        sources,
        base_s=int(b0.timestamp()),
        end_s=int((b0 + timedelta(hours=1)).timestamp()) + 1,
        sort_by="session_start",
        sort_dir="desc",
        ip_form=sessions._IP_FORM_V6,
        flag_ja4=False,
        ja4_values=["", "abc"],
        extra_params={},
    )
    assert keyed_sql is not None
    rollup_part, after_rollup = keyed_sql.split("\n    gap_buckets AS (", 1)
    assert rollup_part.count("transform(ja4, jd,") == 2
    assert "AS ja4_id" in rollup_part
    assert "transform(ja4, jd," not in after_rollup
