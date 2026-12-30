"""Unit, invalidation, and real chDB parity tests for ``session_gap_buckets_settled_v1``."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest

from backend.core.clickhouse.client import _BATCH_DERIVED_TABLES, ClickHouseClient, rewrite_materialized_cf_sql
from backend.core.clickhouse.constants import (
    CLICKHOUSE_HIGH_SCALE_TABLES,
    SESSION_GAP_BUCKETS_SETTLED_DIRTY_TABLE,
    SESSION_GAP_BUCKETS_SETTLED_MARKER_TABLE,
    SESSION_GAP_BUCKETS_SETTLED_TABLE,
    SESSION_GAP_BUCKETS_TABLE,
    ClickHouseError,
)
from backend.high_scale import session_settled_rollup, sessions
from backend.high_scale._native import PreEncodedDerivedTable
from backend.high_scale.archive.clickhouse_batch import (
    HighScaleBatch,
    prepare_schema_sql,
    publication_batch_uuid,
)
from backend.high_scale.archive.manifests import ServingWatermark, build_batch_id_from_manifest_id
from backend.high_scale.ingest_controller.service import AggregateBatchAdapter, HighScaleService
from backend.models.analytics import SessionsRequest
from tests.high_scale.test_session_rollup import _insert_receipt, _seed_batch

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SCHEMA_FILE = SQL_ROOT / "session_rollup_schema.sql"
_SERVICE_ID = "svc-settled-sess"
_SETTLED_TABLES = (
    SESSION_GAP_BUCKETS_SETTLED_TABLE,
    SESSION_GAP_BUCKETS_SETTLED_MARKER_TABLE,
    SESSION_GAP_BUCKETS_SETTLED_DIRTY_TABLE,
)


def _statements(filename: str) -> list[str]:
    ddl = prepare_schema_sql((SQL_ROOT / filename).read_text("utf-8"), replicated=False)
    cleaned = "\n".join(line for line in ddl.splitlines() if not line.lstrip().startswith("--"))
    return [stmt.strip() for stmt in cleaned.split(";") if stmt.strip()]


@contextmanager
def _isolated_chdb(*, include_settled: bool = True, add_r9_cols: bool = True) -> Iterator[tuple[Any, str]]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"r6_sess_settled_{uuid4().hex[:12]}"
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
                if not include_settled and any(name in stmt for name in _SETTLED_TABLES):
                    continue
                db.query(stmt)
        if add_r9_cols:
            db.query(
                f"ALTER TABLE {SESSION_GAP_BUCKETS_TABLE} "
                "ADD COLUMN IF NOT EXISTS w_b_reqs SimpleAggregateFunction(sum, Float64) DEFAULT 0"
            )
            if include_settled:
                db.query(
                    f"ALTER TABLE {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
                    "ADD COLUMN IF NOT EXISTS w_b_reqs Float64 DEFAULT 0"
                )
                db.query(
                    f"ALTER TABLE {SESSION_GAP_BUCKETS_SETTLED_MARKER_TABLE} "
                    "ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0"
                )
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
        self.calls.append(sql)
        self.settings_log.append(settings)
        if (
            self.on_before_verify_read is not None
            and f"FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE}" in sql
            and "settled_reqs" in sql
        ):
            hook = self.on_before_verify_read
            self.on_before_verify_read = None
            hook()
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
        self.inserted.append((table, list(columns), list(rows)))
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


def test_static_ddl_allowlist_and_prepare_schema_sql() -> None:
    text = _SCHEMA_FILE.read_text("utf-8")
    assert "ALTER TABLE" not in text
    for name in _SETTLED_TABLES:
        assert f"CREATE TABLE IF NOT EXISTS {name}" in text
        assert name in CLICKHOUSE_HIGH_SCALE_TABLES
    assert SESSION_GAP_BUCKETS_SETTLED_TABLE not in _BATCH_DERIVED_TABLES.get("session_gap_buckets", ())

    standalone = prepare_schema_sql(text, replicated=False)
    for name in _SETTLED_TABLES:
        assert f"/clickhouse/tables/{{shard}}/{name}" not in standalone
    assert "ENGINE = MergeTree()" in standalone
    assert "ENGINE = ReplacingMergeTree(generation)" in standalone
    assert "ENGINE = ReplacingMergeTree(dirty_at)" in standalone

    with _isolated_chdb(add_r9_cols=False) as (db, db_name):
        cols = json.loads(
            str(
                db.query(
                    "SELECT name, type FROM system.columns "
                    f"WHERE database = '{db_name}' AND table = '{SESSION_GAP_BUCKETS_SETTLED_TABLE}' "
                    "ORDER BY position",
                    "JSON",
                )
            )
        )["data"]
        assert [(r["name"], r["type"]) for r in cols] == [
            ("service_id", "LowCardinality(String)"),
            ("gap_bucket", "DateTime('UTC')"),
            ("has_ip", "UInt8"),
            ("client_ip", "IPv6"),
            ("ja4", "LowCardinality(String)"),
            ("generation", "UInt64"),
            ("b_min_ms", "Int64"),
            ("b_max_ms", "Int64"),
            ("b_reqs", "UInt64"),
            ("w_b_reqs", "Float64"),
        ]
        table_meta = json.loads(
            str(
                db.query(
                    "SELECT sorting_key FROM system.tables "
                    f"WHERE database = '{db_name}' AND name = '{SESSION_GAP_BUCKETS_SETTLED_TABLE}'",
                    "JSON",
                )
            )
        )["data"][0]
        assert table_meta["sorting_key"] == "service_id, gap_bucket, generation, has_ip, client_ip, ja4"


def test_compaction_deduplicates_cross_batch_rows_and_empty_bucket() -> None:
    now = datetime(2026, 12, 27, 4, 0, tzinfo=UTC)
    b1 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    b_empty = datetime(2026, 12, 26, 20, 30, tzinfo=UTC)
    b2 = datetime(2026, 12, 26, 21, 0, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        # 5 overlapping batches share identical (has_ip, client_ip, ja4) keys -> 5x duplication in live table.
        for idx in range(5):
            _seed_batch(
                db,
                _SERVICE_ID,
                f"dup-{idx}",
                [
                    {"ts": b1 + timedelta(minutes=idx), "client_ip": "198.51.100.1", "ja4": "t13d"},
                    {"ts": b1 + timedelta(minutes=10 + idx), "client_ip": "2001:db8::1", "ja4": "q13d"},
                    {"ts": b1 + timedelta(minutes=15 + idx), "client_ip": "", "ja4": ""},
                    {"ts": b1 + timedelta(minutes=20 + idx), "client_ip": "::", "ja4": ""},
                ],
            )
        _seed_batch(
            db,
            "other-svc",
            "other-0",
            [{"ts": b1 + timedelta(minutes=2), "client_ip": "203.0.113.9", "ja4": "other"}],
        )

        _, client = _make_service(db)
        live_rows = client.execute(
            f"SELECT count() AS n, sum(b_reqs) AS reqs FROM {SESSION_GAP_BUCKETS_TABLE} "
            "WHERE service_id={sid:String} AND gap_bucket=toDateTime({b:DateTime64(3, 'UTC')})",
            {"sid": _SERVICE_ID, "b": b1},
        )[0]
        assert int(live_rows["n"]) == 20
        assert int(live_rows["reqs"]) == 20

        res = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b1, now=now)
        assert res.status == "compacted"
        assert res.source_rows == 20
        assert res.source_requests == 20
        assert res.generation is not None and res.generation > 0
        insert_idx = next(
            i for i, q in enumerate(client.calls) if f"INSERT INTO {SESSION_GAP_BUCKETS_SETTLED_TABLE}" in q
        )
        assert client.settings_log[insert_idx] is not None
        assert "insert_deduplication_token" in client.settings_log[insert_idx]  # type: ignore[operator]

        settled_rows = client.execute(
            f"SELECT count() AS n, sum(b_reqs) AS reqs FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
            "WHERE service_id={sid:String} AND gap_bucket=toDateTime({b:DateTime64(3, 'UTC')}) "
            "AND generation={g:UInt64}",
            {"sid": _SERVICE_ID, "b": b1, "g": res.generation},
        )[0]
        assert int(settled_rows["n"]) == 4
        assert int(settled_rows["reqs"]) == 20

        # Re-compacting an unchanged bucket is a clean no-op.
        res_again = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b1, now=now)
        assert res_again.status == "clean"
        assert res_again.generation == res.generation

        # Empty closed bucket writes marker with 0 rows/requests and skips INSERT into settled table.
        q_before = len(client.calls)
        res_empty = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_empty, now=now)
        assert res_empty.status == "compacted"
        assert res_empty.source_rows == 0
        assert res_empty.source_requests == 0
        assert res_empty.batch_checksum == 0
        assert not any(f"INSERT INTO {SESSION_GAP_BUCKETS_SETTLED_TABLE}" in q for q in client.calls[q_before:])

        settled_map = session_settled_rollup.read_settled_session_buckets(
            client, _SERVICE_ID, b1, b2 + timedelta(minutes=30)
        )
        assert set(settled_map) == {int(b1.timestamp()), int(b_empty.timestamp())}
        s_pairs, u_spans = session_settled_rollup.split_settled_session_spans(
            b1, b2 + timedelta(minutes=30), settled_map
        )
        assert s_pairs == (
            (int(b1.timestamp()), res.generation),
            (int(b_empty.timestamp()), res_empty.generation),
        )
        assert u_spans == ((int(b2.timestamp()), int((b2 + timedelta(minutes=30)).timestamp())),)


def test_compaction_guards_backfill_and_cli() -> None:
    now = datetime(2026, 12, 27, 4, 15, tzinfo=UTC)
    b_ok = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    b_unpub = datetime(2026, 12, 26, 20, 30, tzinfo=UTC)
    b_short = datetime(2026, 12, 26, 21, 0, tzinfo=UTC)
    b_orphan = datetime(2026, 12, 26, 21, 30, tzinfo=UTC)
    b_open = datetime(2026, 12, 27, 3, 0, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        _, client = _make_service(db)
        with pytest.raises(ValueError, match="skip_recent_buckets"):
            session_settled_rollup.compact_settled_session_bucket(
                client, _SERVICE_ID, b_ok, now=now, skip_recent_buckets=0
            )
        with pytest.raises(ValueError, match="skip_recent_buckets"):
            session_settled_rollup.backfill_settled_sessions(client, _SERVICE_ID, now=now, skip_recent_buckets=0)
        assert (
            session_settled_rollup.compact_settled_session_bucket(
                client, _SERVICE_ID, b_open + timedelta(hours=1), now=now, skip_recent_buckets=1
            ).status
            == "open"
        )
        assert (
            session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_open, now=now).status == "open"
        )

        _seed_batch(
            db,
            _SERVICE_ID,
            "ok",
            [{"ts": b_ok + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"}],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "pend",
            [{"ts": b_unpub + timedelta(minutes=5), "client_ip": "198.51.100.2", "ja4": "j2"}],
            sess_state="pending",
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "short",
            [{"ts": b_short + timedelta(minutes=5), "client_ip": "198.51.100.3", "ja4": "j3"}],
            emit_session_rollup=False,
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "orphan",
            [{"ts": b_orphan + timedelta(minutes=5), "client_ip": "198.51.100.4", "ja4": "j4"}],
            emit_agg=False,
        )

        assert (
            session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_unpub, now=now).status
            == "unpublished"
        )
        assert (
            session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_short, now=now).status
            == "incomplete"
        )
        assert (
            session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_orphan, now=now).status
            == "incomplete"
        )

        dry = session_settled_rollup.backfill_settled_sessions(client, _SERVICE_ID, days=1, apply=False, now=now)
        assert b_ok in dry.stale
        assert b_unpub in dry.open_or_unpublished
        assert b_short in dry.incomplete
        assert b_orphan in dry.incomplete
        assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_ok) is None

        with (
            patch("backend.core.clickhouse.get_clickhouse_client", return_value=client),
            patch.object(session_settled_rollup, "_now_utc", return_value=now),
        ):
            assert session_settled_rollup.main(["--service-id", _SERVICE_ID, "--days", "1"]) == 0
            assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_ok) is None
            assert session_settled_rollup.main(["--service-id", _SERVICE_ID, "--days", "1", "--apply"]) == 0
        assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_ok) is not None
        assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_unpub) is None
        assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_short) is None
        assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_orphan) is None

        # skip_recent_buckets=1 still protects the current open bucket and settle_grace_seconds,
        # while allowing the previous closed bucket to compact once settled.
        b_prev = datetime(2026, 12, 27, 3, 30, tzinfo=UTC)
        _seed_batch(
            db,
            _SERVICE_ID,
            "prev",
            [{"ts": b_prev + timedelta(minutes=5), "client_ip": "198.51.100.9", "ja4": "jp"}],
        )
        assert (
            session_settled_rollup.compact_settled_session_bucket(
                client,
                _SERVICE_ID,
                b_prev,
                now=datetime(2026, 12, 27, 4, 2, tzinfo=UTC),
                skip_recent_buckets=1,
            ).status
            == "open"
        )
        assert (
            session_settled_rollup.compact_settled_session_bucket(
                client,
                _SERVICE_ID,
                b_prev,
                now=datetime(2026, 12, 27, 4, 6, tzinfo=UTC),
                skip_recent_buckets=1,
            ).status
            == "compacted"
        )


def test_digest_passes_external_group_by_settings_and_backfill_isolates_bucket_errors(
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    now = datetime(2026, 12, 27, 4, 0, tzinfo=UTC)
    b_bad = datetime(2026, 12, 27, 1, 0, tzinfo=UTC)
    b_good = datetime(2026, 12, 27, 0, 30, tzinfo=UTC)

    seen_settings: list[dict[str, str] | None] = []

    class _SettingsClient:
        def execute(
            self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            seen_settings.append(settings)
            return [
                {
                    "source_rows": 0,
                    "distinct_keys": 0,
                    "source_requests": 0,
                    "batch_checksum": 0,
                    "batch_count": 0,
                    "batch_xor": 0,
                    "min_ms": 0,
                    "max_ms": 0,
                }
            ]

        def insert_rows(self, *_a: Any, **_kw: Any) -> None:
            return None

    session_settled_rollup.compute_session_bucket_digest(_SettingsClient(), _SERVICE_ID, b_good)
    assert seen_settings == [
        {
            "max_execution_time": "120",
            "max_threads": "2",
            "max_bytes_before_external_group_by": "1073741824",
            "optimize_aggregation_in_order": "1",
        }
    ]

    with _isolated_chdb() as (db, _):
        _seed_batch(
            db, _SERVICE_ID, "bad", [{"ts": b_bad + timedelta(minutes=5), "client_ip": "198.51.100.9", "ja4": "jb"}]
        )
        _seed_batch(
            db, _SERVICE_ID, "good", [{"ts": b_good + timedelta(minutes=5), "client_ip": "198.51.100.8", "ja4": "jg"}]
        )
        _, client = _make_service(db)
        orig_compact = session_settled_rollup.compact_settled_session_bucket

        def _flaky_compact(c: Any, sid: str, bucket: datetime, **kw: Any) -> Any:
            if bucket == b_bad:
                raise RuntimeError("ClickHouse timeout")
            return orig_compact(c, sid, bucket, **kw)

        with (
            patch.object(session_settled_rollup, "compact_settled_session_bucket", side_effect=_flaky_compact),
            caplog.at_level(logging.WARNING, logger=session_settled_rollup.__name__),
        ):
            report = session_settled_rollup.backfill_settled_sessions(client, _SERVICE_ID, days=1, apply=True, now=now)

        assert b_bad in report.aborted
        assert b_good in report.compacted
        assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_good) is not None
        assert any("ClickHouse timeout" in rec.getMessage() for rec in caplog.records)

        # verify_rows runs with max_execution_time=120 when client accepts settings.
        client.calls.clear()
        client.settings_log.clear()
        res_verify = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_bad, now=now)
        assert res_verify.status == "compacted"
        verify_idx = next(
            i
            for i, q in enumerate(client.calls)
            if f"FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE}" in q and "settled_reqs" in q
        )
        assert client.settings_log[verify_idx] == {
            "max_execution_time": "120",
            "max_threads": "2",
            "max_bytes_before_external_group_by": "134217728",
            "join_algorithm": "full_sorting_merge",
        }

        # backfill_settled_sessions(apply=True) skips digest scans for clean sealed buckets by default.
        client.calls.clear()
        skipped = session_settled_rollup.backfill_settled_sessions(client, _SERVICE_ID, days=1, apply=True, now=now)
        assert b_good in skipped.settled and b_bad in skipped.settled
        assert not any("groupBitXor" in q for q in client.calls)
        assert not any("SELECT 1 AS found" in q for q in client.calls)

        # verify_clean=True forces full digest verification again.
        client.calls.clear()
        checked = session_settled_rollup.backfill_settled_sessions(
            client, _SERVICE_ID, days=1, apply=True, now=now, verify_clean=True
        )
        assert b_good in checked.settled and b_bad in checked.settled
        assert any("groupBitXor" in q for q in client.calls)


def test_invalidation_hooks_and_missing_table_rolling_deploy() -> None:
    now = datetime(2026, 12, 27, 4, 0, tzinfo=UTC)
    b1 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    b2 = datetime(2026, 12, 26, 20, 30, tzinfo=UTC)
    b3 = datetime(2026, 12, 26, 21, 0, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        for bkt, name in ((b1, "h1"), (b2, "h2"), (b3, "h3")):
            _seed_batch(
                db,
                _SERVICE_ID,
                name,
                [{"ts": bkt + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"}],
            )
        _, client = _make_service(db)
        for bkt in (b1, b2, b3):
            assert (
                session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, bkt, now=now).status
                == "compacted"
            )
        assert set(
            session_settled_rollup.read_settled_session_buckets(client, _SERVICE_ID, b1, b3 + timedelta(minutes=30))
        ) == {int(b1.timestamp()), int(b2.timestamp()), int(b3.timestamp())}

        # Hook 1a: AggregateBatchAdapter row batch wraps before_visible for session_gap_buckets.
        adapter = AggregateBatchAdapter(client)  # type: ignore[arg-type]
        called: list[str] = []
        row_batch = HighScaleBatch(
            batch_id=build_batch_id_from_manifest_id("late-row:session_gap_buckets"),
            service_id=_SERVICE_ID,
            domain="session_gap_buckets",
            generation="1",
            rows=(
                {
                    "gap_bucket": b1.isoformat(),
                    "has_ip": 1,
                    "client_ip": "198.51.100.9",
                    "ja4": "late",
                    "b_min_ms": int((b1 + timedelta(minutes=1)).timestamp() * 1000),
                    "b_max_ms": int((b1 + timedelta(minutes=2)).timestamp() * 1000),
                    "b_reqs": 1,
                },
            ),
            before_visible=lambda: called.append("row"),
        )
        prep_row = adapter._prepare_batch_insert(
            row_batch, publication_batch_uuid(_SERVICE_ID, row_batch.domain, "1", row_batch.batch_id)
        )
        assert prep_row.batch.before_visible is not None
        prep_row.batch.before_visible()
        assert called == ["row"]
        assert int(b1.timestamp()) not in session_settled_rollup.read_settled_session_buckets(
            client, _SERVICE_ID, b1, b3 + timedelta(minutes=30)
        )

        # Hook 1b: PreEncodedDerivedTable marks every 30-minute bucket in [min_ts, max_ts].
        pre_client = MagicMock()
        pre_client.insert_rowbinary.return_value = 1
        pre_client.insert_rows.side_effect = client.insert_rows
        pre_adapter = AggregateBatchAdapter(pre_client)
        pre = PreEncodedDerivedTable(
            domain="session_gap_buckets",
            rb_zstd=b"x",
            uncomp_bytes=1,
            row_count=1,
            digest="sha256:" + "0" * 64,
            min_ts=b2,
            max_ts=b2 + timedelta(minutes=10),
        )
        pre_batch = HighScaleBatch(
            batch_id=build_batch_id_from_manifest_id("late-pre:session_gap_buckets"),
            service_id=_SERVICE_ID,
            domain="session_gap_buckets",
            generation="1",
            rows=(),
            before_visible=lambda: called.append("pre"),
        )
        prep_pre = pre_adapter._prepare_batch_insert(
            pre_batch,
            publication_batch_uuid(_SERVICE_ID, pre_batch.domain, "1", pre_batch.batch_id),
            pre_encoded=pre,
        )
        assert prep_pre.batch.before_visible is not None
        prep_pre.batch.before_visible()
        assert called == ["row", "pre"]
        assert int(b2.timestamp()) not in session_settled_rollup.read_settled_session_buckets(
            client, _SERVICE_ID, b1, b3 + timedelta(minutes=30)
        )

        # Hook 2: delete_batch_rows marks touched buckets dirty before deleting session_gap_buckets.
        del_client = object.__new__(ClickHouseClient)
        del_events: list[str] = []
        bid_h3 = publication_batch_uuid(
            _SERVICE_ID, "session_gap_buckets", "1", build_batch_id_from_manifest_id("h3:session_gap_buckets")
        )

        def _fake_exec(sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "SELECT DISTINCT service_id" in sql:
                del_events.append("select_buckets")
                return [{"service_id": _SERVICE_ID, "gap_bucket": b3.isoformat()}]
            if sql.startswith(f"ALTER TABLE `{SESSION_GAP_BUCKETS_TABLE}` DELETE"):
                del_events.append("delete_buckets")
            return []

        def _fake_insert(table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
            del_events.append(f"insert_dirty:{table}")
            return client.insert_rows(table, columns, rows)

        del_client.execute = _fake_exec  # type: ignore[method-assign]
        del_client.insert_rows = _fake_insert  # type: ignore[method-assign]
        del_client.delete_batch_rows(SESSION_GAP_BUCKETS_TABLE, bid_h3)
        assert del_events == [
            "select_buckets",
            f"insert_dirty:{SESSION_GAP_BUCKETS_SETTLED_DIRTY_TABLE}",
            "delete_buckets",
        ]
        assert int(b3.timestamp()) not in session_settled_rollup.read_settled_session_buckets(
            client, _SERVICE_ID, b1, b3 + timedelta(minutes=30)
        )

        # Rolling-deploy safety: missing tables warn and return [], real errors propagate.
        class _MissingTableClient:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                raise ClickHouseError("UNKNOWN_TABLE", query_id="q0", status_code=404, ch_code=60)

            def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
                raise ClickHouseError("UNKNOWN_TABLE", query_id="q1", status_code=404, ch_code=60)

        assert (
            session_settled_rollup.mark_session_buckets_dirty(_MissingTableClient(), _SERVICE_ID, [b1], now=now) == []
        )
        assert (
            session_settled_rollup.mark_session_batch_buckets_dirty(
                _MissingTableClient(), SESSION_GAP_BUCKETS_TABLE, bid_h3, now=now
            )
            == []
        )

        class _BrokenClient:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                return []

            def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
                raise ClickHouseError("ACCESS_DENIED", query_id="q2", status_code=403, ch_code=497)

        with pytest.raises(ClickHouseError, match="ACCESS_DENIED"):
            session_settled_rollup.mark_session_buckets_dirty(_BrokenClient(), _SERVICE_ID, [b1], now=now)


def test_concurrent_dirty_race_pins_generation_and_aborts_compaction() -> None:
    now = datetime(2026, 12, 27, 4, 0, tzinfo=UTC)
    b1 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "race",
            [{"ts": b1 + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"}],
        )
        _, client = _make_service(db)
        res = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b1, now=now)
        assert res.status == "compacted" and res.generation is not None

        prev_marker = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b1)
        assert prev_marker is not None
        session_settled_rollup.mark_session_buckets_dirty(client, _SERVICE_ID, [b1], now=now + timedelta(seconds=1))
        assert (
            session_settled_rollup.read_settled_session_buckets(client, _SERVICE_ID, b1, b1 + timedelta(minutes=30))
            == {}
        )
        client.on_before_verify_read = lambda: session_settled_rollup.mark_session_buckets_dirty(
            client, _SERVICE_ID, [b1], now=now + timedelta(seconds=20)
        )
        raced = session_settled_rollup.compact_settled_session_bucket(
            client, _SERVICE_ID, b1, now=now + timedelta(seconds=10)
        )
        assert raced.status == "aborted_race"
        assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b1) == prev_marker

        later = now + timedelta(minutes=20)
        recomp = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b1, now=later)
        assert recomp.status == "compacted"
        assert recomp.generation is not None and recomp.generation > prev_marker.generation
        deletes = [q for q in client.calls if f"ALTER TABLE {SESSION_GAP_BUCKETS_SETTLED_TABLE} DELETE" in q]
        assert len(deletes) == 1
        assert "SETTINGS mutations_sync=0" in deletes[0]


def test_sessions_reader_union_parity_fallback_and_explain(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 27, 6, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)  # settled (2 overlapping batches)
    b1 = datetime(2026, 12, 26, 20, 30, tzinfo=UTC)  # settled (empty)
    b2 = datetime(2026, 12, 26, 21, 0, tzinfo=UTC)  # settled (IPv6 + blank IP + ::)
    b3 = datetime(2026, 12, 26, 21, 30, tzinfo=UTC)  # unsettled live
    b4 = datetime(2026, 12, 26, 22, 0, tzinfo=UTC)  # gap (missing session_gap_buckets)
    b5 = datetime(2026, 12, 26, 22, 30, tzinfo=UTC)  # unsettled live

    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "s-a",
            [
                {"ts": b0 + timedelta(minutes=2), "client_ip": "198.51.100.1", "ja4": "t13d"},
                {"ts": b0 + timedelta(minutes=15), "client_ip": "198.51.100.2", "ja4": ""},
                {"ts": b2 + timedelta(minutes=1), "client_ip": "2001:db8::1", "ja4": "q13d"},
                {"ts": b2 + timedelta(minutes=5), "client_ip": "", "ja4": "t13d"},
                {"ts": b2 + timedelta(minutes=10), "client_ip": "::", "ja4": "t13d"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "s-b",
            [
                {"ts": b0 + timedelta(minutes=25), "client_ip": "198.51.100.1", "ja4": "t13d"},
                {"ts": b2 + timedelta(minutes=20), "client_ip": "198.51.100.1", "ja4": "t13d"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "live-tail",
            [
                {"ts": b3 + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "t13d"},
                {"ts": b3 + timedelta(minutes=10), "client_ip": "2001:db8::9", "ja4": "q13d"},
                {"ts": b5 + timedelta(minutes=5), "client_ip": "198.51.100.3", "ja4": "j3"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "gap-mid",
            [{"ts": b4 + timedelta(minutes=7), "client_ip": "198.51.100.4", "ja4": "gap"}],
            emit_session_rollup=False,
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "edges",
            [
                {"ts": b0 - timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "t13d"},
                {"ts": b5 + timedelta(minutes=35), "client_ip": "198.51.100.3", "ja4": "j3"},
            ],
        )

        svc, client = _make_service(db)
        monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        req = SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50)

        # Empty settled table (fresh install): graceful fallback to live session_gap_buckets.
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        _clear_caches()
        raw_full = sessions.sessions_endpoint(
            svc, req, (b0 - timedelta(minutes=10)).isoformat(), (b5 + timedelta(minutes=40)).isoformat()
        )
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        _clear_caches()
        client.calls.clear()
        client.settings_log.clear()
        assert (
            sessions.sessions_endpoint(
                svc, req, (b0 - timedelta(minutes=10)).isoformat(), (b5 + timedelta(minutes=40)).isoformat()
            )
            == raw_full
        )
        live_page_sql = next(s for s in client.calls if "/* sessions:page */" in s)
        assert SESSION_GAP_BUCKETS_SETTLED_TABLE not in live_page_sql
        assert SESSION_GAP_BUCKETS_TABLE in live_page_sql

        # Compact b0, b1 (empty), b2.
        for bkt in (b0, b1, b2):
            assert (
                session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, bkt, now=now).status
                == "compacted"
            )

        # 100% settled aligned window: [b0, b3)
        settled_win = (b0.isoformat(), b3.isoformat())
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        _clear_caches()
        raw_settled = sessions.sessions_endpoint(svc, req, *settled_win)

        mixed_win = ((b0 - timedelta(minutes=10)).isoformat(), (b5 + timedelta(minutes=40)).isoformat())

        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                for real_ch in (False, True):
                    monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c, r=real_ch: r)
                    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")

                    # 100% settled window skips live session_gap_buckets completely.
                    _clear_caches()
                    client.calls.clear()
                    client.settings_log.clear()
                    got_settled = sessions.sessions_endpoint(svc, req, *settled_win)
                    assert got_settled == raw_settled, (analyzer, nulls, real_ch)
                    page_s = next(s for s in client.calls if "/* sessions:page */" in s)
                    assert SESSION_GAP_BUCKETS_SETTLED_TABLE in page_s
                    assert f"FROM {SESSION_GAP_BUCKETS_TABLE}\n" not in page_s
                    assert f"FROM {SESSION_GAP_BUCKETS_TABLE} " not in page_s
                    if real_ch:
                        assert client.settings_log[client.calls.index(page_s)] == {"optimize_aggregation_in_order": "1"}

                    # Mixed settled + live tail + gap + raw edges matches raw exactly.
                    _clear_caches()
                    client.calls.clear()
                    client.settings_log.clear()
                    got_mixed = sessions.sessions_endpoint(svc, req, *mixed_win)
                    assert got_mixed == raw_full, (analyzer, nulls, real_ch)
                    page_m = [s for s in client.calls if "/* sessions:page */" in s][-1]
                    assert SESSION_GAP_BUCKETS_SETTLED_TABLE in page_m
                    assert SESSION_GAP_BUCKETS_TABLE in page_m
                    assert "request_facts_v2" in page_m

        # EXPLAIN on 100% settled keyed query confirms live session_gap_buckets is absent.
        db.query("SET enable_analyzer = 1")
        db.query("SET join_use_nulls = 0")
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        _clear_caches()
        client.calls.clear()
        client.settings_log.clear()
        sessions.sessions_endpoint(svc, req, *settled_win)
        page_s = next(s for s in client.calls if "/* sessions:page */" in s)
        plan_sql = _bind_params(
            f"EXPLAIN actions=1 {page_s}",
            {
                "service_id": _SERVICE_ID,
                "sgb_start": b0,
                "sgb_end": b3,
                "start_time": b0,
                "scan_start": b0,
                "end_time": b3,
                "min_reqs_flag": 100,
                "min_4xx_pct_flag": 10.0,
                "flagged_only": 0,
                "streaming_only": 0,
                "limit": 50,
                "offset": 0,
            },
        )
        plan = db.query(plan_sql, "TSV").bytes().decode("utf-8")
        assert SESSION_GAP_BUCKETS_SETTLED_TABLE in plan
        assert f".{SESSION_GAP_BUCKETS_TABLE}" not in plan.replace(f".{SESSION_GAP_BUCKETS_SETTLED_TABLE}", "")

        # Late request_aggregate in a settled bucket makes coverage treat it as a gap stitched from raw facts.
        late_agg_bid = publication_batch_uuid(
            _SERVICE_ID, "request_aggregate", "1", build_batch_id_from_manifest_id("late-agg")
        )
        _insert_receipt(db, _SERVICE_ID, "request_aggregate", late_agg_bid, "visible")
        db.query(
            "INSERT INTO request_aggregates "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
            f"('{_SERVICE_ID}', '{b0.strftime('%Y-%m-%d %H:%M:%S')}', 'status', '200', 50, '{late_agg_bid}', 'visible')"
        )
        _clear_caches()
        client.calls.clear()
        got_gap = sessions.sessions_endpoint(svc, req, *settled_win)
        assert got_gap == raw_settled
        page_gap = [s for s in client.calls if "/* sessions:page */" in s][-1]
        assert "request_facts_v2" in page_gap
        assert b0.strftime("%Y-%m-%d %H:%M:%S") not in page_gap.split("gap_buckets AS (", 1)[0]

        # Dirty mark routes b2 immediately back to live session_gap_buckets.
        session_settled_rollup.mark_session_buckets_dirty(client, _SERVICE_ID, [b2], now=now + timedelta(seconds=5))
        _clear_caches()
        client.calls.clear()
        got_dirty = sessions.sessions_endpoint(svc, req, b2.isoformat(), b3.isoformat())
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        _clear_caches()
        raw_b2 = sessions.sessions_endpoint(svc, req, b2.isoformat(), b3.isoformat())
        assert got_dirty == raw_b2
        page_dirty = next(s for s in client.calls if "/* sessions:page */" in s)
        assert SESSION_GAP_BUCKETS_SETTLED_TABLE not in page_dirty
        assert SESSION_GAP_BUCKETS_TABLE in page_dirty


def test_sessions_reader_falls_back_when_settled_tables_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    with _isolated_chdb(include_settled=False) as (db, _):
        b0 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
        _seed_batch(
            db,
            _SERVICE_ID,
            "live-only",
            [{"ts": b0 + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"}],
        )
        svc, client = _make_service(db)
        monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        _clear_caches()
        assert (
            session_settled_rollup.read_settled_session_buckets(client, _SERVICE_ID, b0, b0 + timedelta(hours=1)) == {}
        )
        req = SessionsRequest(sort_by="session_start", sort_dir="desc")
        res = sessions.sessions_endpoint(svc, req, b0.isoformat(), (b0 + timedelta(hours=1)).isoformat())
        assert res["total"] == 1
        assert any(SESSION_GAP_BUCKETS_TABLE in s for s in client.calls if "/* sessions:page */" in s)


def test_sessions_settled_keyed_ipv4_and_ipv6_match_general(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 27, 6, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    with _isolated_chdb() as (db, _):
        v4_sid = f"{_SERVICE_ID}-v4"
        svc_v4, client = _make_service(db, service_id=v4_sid)
        _seed_batch(
            db,
            v4_sid,
            "v4-0",
            [
                {"ts": b0 + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": b0 + timedelta(minutes=35), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": b0 + timedelta(minutes=95), "client_ip": "198.51.100.1", "ja4": "j1"},
                {"ts": b0 + timedelta(minutes=10), "client_ip": "198.51.100.2", "ja4": ""},
            ],
        )
        for slot in range(4):
            assert (
                session_settled_rollup.compact_settled_session_bucket(
                    client, v4_sid, b0 + timedelta(minutes=30 * slot), now=now
                ).status
                == "compacted"
            )
        monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        win = (b0.isoformat(), (b0 + timedelta(hours=2)).isoformat())
        for sort_by in sorted(sessions._INDEX_FAST_SORTS):
            req = SessionsRequest(sort_by=sort_by, sort_dir="desc")
            _clear_caches()
            with patch.object(sessions, "_keyed_sessions_page", return_value=None):
                expected = sessions.sessions_endpoint(svc_v4, req, *win)
            _clear_caches()
            actual = sessions.sessions_endpoint(svc_v4, req, *win)
            assert actual == expected, sort_by
            assert actual["total"] == 3


def test_read_settled_session_buckets_explicit_buckets_param() -> None:
    now = datetime(2026, 12, 27, 6, 0, tzinfo=UTC)
    b1 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    b2 = datetime(2026, 12, 26, 20, 30, tzinfo=UTC)
    b3 = datetime(2026, 12, 26, 21, 0, tzinfo=UTC)
    with _isolated_chdb() as (db, _):
        _, client = _make_service(db)
        for bkt in (b1, b2, b3):
            _seed_batch(
                db,
                _SERVICE_ID,
                f"exp-{int(bkt.timestamp())}",
                [{"ts": bkt + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"}],
            )
            assert (
                session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, bkt, now=now).status
                == "compacted"
            )
        session_settled_rollup.mark_session_buckets_dirty(client, _SERVICE_ID, [b3], now=now + timedelta(seconds=5))

        client.calls.clear()
        assert session_settled_rollup.read_settled_session_buckets(client, _SERVICE_ID, b1, b3, buckets=[]) == {}
        assert client.calls == []

        client.calls.clear()
        got = session_settled_rollup.read_settled_session_buckets(client, _SERVICE_ID, b1, b3, buckets=[b1, b3])
        assert list(got.keys()) == [int(b1.timestamp())]
        assert len(client.calls) == 1
        sql = client.calls[0]
        assert "gap_bucket IN (" in sql
        assert f"toDateTime({int(b1.timestamp())}, 'UTC')" in sql
        assert f"toDateTime({int(b3.timestamp())}, 'UTC')" in sql
        assert f"toDateTime({int(b2.timestamp())}, 'UTC')" not in sql

        class _BoomClient:
            def execute(self, *_a: Any, **_k: Any) -> list[dict[str, Any]]:
                raise RuntimeError("boom")

        assert (
            session_settled_rollup.read_settled_session_buckets(_BoomClient(), _SERVICE_ID, b1, b3, buckets=[b1]) == {}
        )
