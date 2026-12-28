"""End-to-end chDB and CLI tests for ``request_aggregates_v2`` backfill and parity audit."""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from backend.core.clickhouse.constants import REQUEST_AGGREGATES_V2_TABLE
from backend.core.clickhouse.params import _date_value
from backend.high_scale import aggregates_v2_migration as mig

pytestmark = pytest.mark.no_postgres

_B1 = "11111111-1111-4111-8111-111111111111"
_B2 = "22222222-2222-4222-8222-222222222222"
_B3 = "33333333-3333-4333-8333-333333333333"
_B4 = "44444444-4444-4444-8444-444444444444"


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


def _create_tables(db: Any) -> None:
    db.query(
        """
        CREATE TABLE request_aggregates
        (
            service_id LowCardinality(String),
            bucket_start DateTime('UTC'),
            dimension LowCardinality(String),
            value String,
            request_count UInt64,
            batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2),
            w_request_count Float64 DEFAULT 0
        )
        ENGINE = MergeTree
        PARTITION BY toYYYYMMDD(bucket_start)
        ORDER BY (service_id, bucket_start, dimension, value, batch_id)
        """
    )
    db.query(
        f"""
        CREATE TABLE {REQUEST_AGGREGATES_V2_TABLE}
        (
            service_id LowCardinality(String),
            bucket_start DateTime('UTC'),
            dimension LowCardinality(String),
            value String,
            request_count UInt64,
            batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2),
            w_request_count Float64 DEFAULT 0,
            INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1
        )
        ENGINE = MergeTree
        PARTITION BY toYYYYMMDD(bucket_start)
        ORDER BY (service_id, dimension, bucket_start, value, batch_id)
        """
    )


def _insert_agg_rows(db: Any, table: str, rows: list[tuple[Any, ...]]) -> None:
    values = ", ".join(
        f"('{row[0]}', toDateTime('{row[1]}', 'UTC'), '{row[2]}', '{row[3]}', {row[4]}, toUUID('{row[5]}'), '{row[6]}', {row[7] if len(row) > 7 else 0.0})"
        for row in rows
    )
    db.query(
        f"INSERT INTO {table} (service_id, bucket_start, dimension, value, request_count, batch_id, publication_state, w_request_count) "
        f"VALUES {values}"
    )


def _table_count(db: Any, table: str) -> int:
    return int(json.loads(str(db.query(f"SELECT count() AS n FROM {table}", "JSON")))["data"][0]["n"])


@contextmanager
def _isolated_chdb() -> Iterator[Any]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"agg_v2_mig_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            _create_tables(db)
            yield db
        finally:
            db.query(f"USE default; DROP DATABASE IF EXISTS {db_name}")


def test_backfill_multihour_idempotent_skips_dual_written_and_passes_parity() -> None:
    with _isolated_chdb() as db:
        client = _EmbeddedMigrationClient(db)

        now = datetime(2026, 12, 23, 14, 0, tzinfo=UTC)
        h1 = now - timedelta(hours=3)
        h2 = now - timedelta(hours=2)
        h3 = now - timedelta(hours=1)
        too_old = now - timedelta(days=31)

        _insert_agg_rows(
            db,
            mig.SOURCE_TABLE,
            [
                ("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "status", "200", 10, _B1, "visible"),
                ("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "cache", "HIT", 10, _B1, "visible"),
                ("svc-a", h1.strftime("%Y-%m-%d %H:15:00"), "status", "404", 3, _B2, "visible"),
                ("svc-b", h2.strftime("%Y-%m-%d %H:20:00"), "status", "500", 7, _B3, "pending"),
                ("svc-b", h2.strftime("%Y-%m-%d %H:20:00"), "country", "US", 7, _B3, "pending"),
                ("svc-a", h3.strftime("%Y-%m-%d %H:30:00"), "country", "DE", 4, _B4, "visible"),
                ("svc-a", too_old.strftime("%Y-%m-%d %H:00:00"), "status", "200", 99, _B1, "visible"),
            ],
        )
        # Simulate _B2 already dual-written to request_aggregates_v2.
        _insert_agg_rows(
            db,
            mig.TARGET_TABLE,
            [
                ("svc-a", h1.strftime("%Y-%m-%d %H:15:00"), "status", "404", 3, _B2, "visible"),
            ],
        )

        dry = mig.backfill_aggregates_v2(
            client,
            start=too_old,
            end=now,
            now=now,
            chunk_size="hour",
            apply=False,
        )
        assert dry.mode == "dry-run"
        assert dry.ttl_clamped is True
        assert dry.skipped_ttl_hours > 0
        assert _table_count(db, mig.TARGET_TABLE) == 1
        assert not any(sql.startswith("INSERT INTO") for sql in client.executed)
        assert sum(c.skipped_existing_batches for c in dry.chunks) == 1
        assert sum(c.skipped_existing_rows for c in dry.chunks) == 1
        assert sum(c.candidate_rows for c in dry.chunks) == 5

        applied = mig.backfill_aggregates_v2(
            client,
            start=h1,
            end=now,
            now=now,
            chunk_size="hour",
            apply=True,
        )
        assert applied.mode == "apply"
        assert applied.ok is True
        assert applied.parity is not None
        assert applied.parity.ok is True
        assert applied.parity.buckets_checked == 3
        assert applied.parity.source_rows == 6
        assert applied.parity.v2_rows == 6
        assert applied.parity.source_request_count == 41
        assert applied.parity.v2_request_count == 41
        assert _table_count(db, mig.TARGET_TABLE) == 6
        assert sum(c.applied for c in applied.chunks) == 3

        rerun = mig.backfill_aggregates_v2(
            client,
            start=h1,
            end=now,
            now=now,
            chunk_size="day",
            apply=True,
        )
        assert rerun.ok is True
        assert sum(c.applied for c in rerun.chunks) == 0
        assert sum(c.skipped_existing_batches for c in rerun.chunks) == 4
        assert sum(c.skipped_existing_rows for c in rerun.chunks) == 6
        assert _table_count(db, mig.TARGET_TABLE) == 6


def test_parity_audit_catches_single_row_value_mismatch_and_missing_bucket() -> None:
    with _isolated_chdb() as db:
        client = _EmbeddedMigrationClient(db)

        now = datetime(2026, 12, 23, 14, 0, tzinfo=UTC)
        h1 = now - timedelta(hours=2)
        h2 = now - timedelta(hours=1)

        _insert_agg_rows(
            db,
            mig.SOURCE_TABLE,
            [
                ("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "status", "200", 10, _B1, "visible"),
                ("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "cache", "HIT", 10, _B1, "visible"),
                ("svc-b", h2.strftime("%Y-%m-%d %H:10:00"), "country", "JP", 5, _B2, "visible"),
            ],
        )
        _insert_agg_rows(
            db,
            mig.TARGET_TABLE,
            [
                # Deliberate 1-row publication_state + count mismatch on status row.
                ("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "status", "200", 9, _B1, "pending"),
                ("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "cache", "HIT", 10, _B1, "visible"),
                # Extra bucket present only in v2.
                ("svc-c", h2.strftime("%Y-%m-%d %H:15:00"), "status", "200", 1, _B3, "visible"),
            ],
        )

        parity = mig.verify_parity(client, start=h1, end=now, now=now, chunk_size="hour")
        assert parity.ok is False
        assert len(parity.mismatches) == 3

        by_service = {m.service_id: m for m in parity.mismatches}
        assert by_service["svc-a"].kind == "value_mismatch"
        assert set(by_service["svc-a"].diff_fields) == {
            "total_request_count",
            "status_request_count",
            "row_hash_xor",
        }
        assert by_service["svc-b"].kind == "missing_in_v2"
        assert by_service["svc-b"].diff_fields == ("bucket_present",)
        assert by_service["svc-c"].kind == "extra_in_v2"
        assert by_service["svc-c"].diff_fields == ("bucket_present",)


def test_parity_audit_catches_duplicate_row_even_when_xor_cancels() -> None:
    with _isolated_chdb() as db:
        client = _EmbeddedMigrationClient(db)

        now = datetime(2026, 12, 23, 14, 0, tzinfo=UTC)
        h1 = now - timedelta(hours=1)
        row = ("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "status", "200", 10, _B1, "visible")
        _insert_agg_rows(db, mig.SOURCE_TABLE, [row])
        _insert_agg_rows(db, mig.TARGET_TABLE, [row, row, row])

        parity = mig.verify_parity(client, start=h1, end=now, now=now, chunk_size="hour")
        assert parity.ok is False
        assert len(parity.mismatches) == 1
        assert set(parity.mismatches[0].diff_fields) == {
            "row_count",
            "total_request_count",
            "status_request_count",
        }


def test_parity_audit_catches_hash_only_mutation_with_identical_counts() -> None:
    with _isolated_chdb() as db:
        client = _EmbeddedMigrationClient(db)

        now = datetime(2026, 12, 23, 14, 0, tzinfo=UTC)
        h1 = now - timedelta(hours=1)

        _insert_agg_rows(
            db,
            mig.SOURCE_TABLE,
            [("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "status", "200", 10, _B1, "visible", 25.0)],
        )
        _insert_agg_rows(
            db,
            mig.TARGET_TABLE,
            [("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "status", "200", 10, _B1, "pending", 25.0)],
        )

        parity = mig.verify_parity(client, start=h1, end=now, now=now, chunk_size="hour")
        assert parity.ok is False
        assert len(parity.mismatches) == 1
        assert parity.mismatches[0].diff_fields == ("row_hash_xor",)


def test_parity_audit_catches_w_request_count_mismatch() -> None:
    with _isolated_chdb() as db:
        client = _EmbeddedMigrationClient(db)

        now = datetime(2026, 12, 23, 14, 0, tzinfo=UTC)
        h1 = now - timedelta(hours=1)

        _insert_agg_rows(
            db,
            mig.SOURCE_TABLE,
            [("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "status", "200", 10, _B1, "visible", 25.5)],
        )
        _insert_agg_rows(
            db,
            mig.TARGET_TABLE,
            [("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "status", "200", 10, _B1, "visible", 25.0)],
        )

        parity = mig.verify_parity(client, start=h1, end=now, now=now, chunk_size="hour")
        assert parity.ok is False
        assert len(parity.mismatches) == 1
        assert parity.mismatches[0].diff_fields == ("row_hash_xor",)


def test_cli_modes_default_dry_run_apply_and_verify(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    with _isolated_chdb() as db:
        client = _EmbeddedMigrationClient(db)
        monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: client)

        now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
        h1 = now - timedelta(hours=2)
        _insert_agg_rows(
            db,
            mig.SOURCE_TABLE,
            [("svc-cli", h1.strftime("%Y-%m-%d %H:05:00"), "status", "200", 4, _B1, "visible")],
        )

        rc_dry = mig.main(["--service-id", "svc-cli", "--days", "1", "--json"])
        assert rc_dry == 0
        dry_payload = json.loads(capsys.readouterr().out)
        assert dry_payload["mode"] == "dry-run"
        assert dry_payload["candidate_rows"] == 1
        assert _table_count(db, mig.TARGET_TABLE) == 0

        rc_verify_fail = mig.main(["--service-id", "svc-cli", "--days", "1", "--verify", "--json"])
        assert rc_verify_fail == 1
        verify_fail = json.loads(capsys.readouterr().out)
        assert verify_fail["mode"] == "verify"
        assert verify_fail["ok"] is False
        assert verify_fail["parity"]["mismatch_count"] == 1

        rc_apply = mig.main(["--service-id", "svc-cli", "--days", "1", "--apply", "--json"])
        assert rc_apply == 0
        apply_payload = json.loads(capsys.readouterr().out)
        assert apply_payload["mode"] == "apply"
        assert apply_payload["ok"] is True
        assert apply_payload["applied_chunks"] == 1
        assert _table_count(db, mig.TARGET_TABLE) == 1

        rc_verify_ok = mig.main(["--service-id", "svc-cli", "--days", "1", "--verify"])
        assert rc_verify_ok == 0
        out = capsys.readouterr().out
        assert "ok=true" in out
        assert "mismatches=0" in out


def test_resolve_window_rejects_invalid_and_expired_windows() -> None:
    now = datetime(2026, 12, 23, 14, 0, tzinfo=UTC)
    with pytest.raises(ValueError, match="days must be positive"):
        mig.resolve_window(days=0, now=now)
    with pytest.raises(ValueError, match="after window start"):
        mig.resolve_window(start=now, end=now - timedelta(hours=1), now=now)
    with pytest.raises(ValueError, match="29-day TTL bound"):
        mig.resolve_window(start=now - timedelta(days=35), end=now - timedelta(days=31), now=now)
    with pytest.raises(ValueError, match="invalid service_id"):
        mig.backfill_aggregates_v2(_EmbeddedMigrationClient(None), service_id="bad;id", now=now)
