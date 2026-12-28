"""End-to-end chDB and CLI tests for ``performance_minute_dimensions_v2`` backfill and parity audit."""

from __future__ import annotations

import json
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from backend.core.clickhouse.params import _date_value
from backend.high_scale import perf_dims_v2_migration as mig
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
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
    ddl = prepare_schema_sql((SQL_ROOT / "performance_schema.sql").read_text("utf-8"), replicated=False)
    for stmt in ddl.split(";"):
        lines = [line for line in stmt.splitlines() if not line.lstrip().startswith("--")]
        cleaned = "\n".join(lines).strip()
        if cleaned:
            db.query(cleaned)


def _fmt_nullable(value: float | None) -> str:
    return "NULL" if value is None else repr(value)


def _insert_perf_rows(
    db: Any,
    table: str,
    rows: list[dict[str, Any]],
) -> None:
    tuples: list[str] = []
    for r in rows:
        sk_v = ", ".join(repr(float(v)) for v in r["latency_sk_v"])
        sk_w = ", ".join(str(int(w)) for w in r["latency_sk_w"])
        sk_wf = ", ".join(repr(float(w)) for w in r.get("latency_sk_wf", []))
        tuples.append(
            f"('{r['service_id']}', toDateTime('{r['ts']}', 'UTC'), '{r['dimension']}', '{r['value']}', "
            f"{int(r['requests'])}, {int(r['latency_count'])}, "
            f"{_fmt_nullable(r.get('latency_sum_ms'))}, {_fmt_nullable(r.get('latency_p50_ms'))}, "
            f"{_fmt_nullable(r.get('latency_p95_ms'))}, {_fmt_nullable(r.get('latency_p99_ms'))}, "
            f"{_fmt_nullable(r.get('latency_min_us'))}, {_fmt_nullable(r.get('latency_max_us'))}, "
            f"CAST([{sk_v}], 'Array(Float64)'), CAST([{sk_w}], 'Array(UInt32)'), "
            f"{int(r.get('semantic_version', 2))}, toUUID('{r['batch_id']}'), '{r['publication_state']}', "
            f"{repr(float(r.get('w_requests', 0.0)))}, {repr(float(r.get('w_latency_count', 0.0)))}, "
            f"{_fmt_nullable(r.get('w_latency_sum_ms'))}, CAST([{sk_wf}], 'Array(Float64)'))"
        )
    cols = ", ".join(mig.PERF_DIMS_V2_COLUMNS)
    db.query(f"INSERT INTO {table} ({cols}) VALUES {', '.join(tuples)}")


def _row(
    service_id: str,
    ts: str,
    dimension: str,
    value: str,
    batch_id: str,
    *,
    requests: int = 10,
    latency_count: int = 10,
    latency_sum_ms: float | None = 12_000.0,
    latency_p50_ms: float | None = 1000.0,
    latency_p95_ms: float | None = 1500.0,
    latency_p99_ms: float | None = 2000.0,
    latency_min_us: float | None = 500.0,
    latency_max_us: float | None = 2500.0,
    latency_sk_v: list[float] | None = None,
    latency_sk_w: list[int] | None = None,
    w_requests: float = 0.0,
    w_latency_count: float = 0.0,
    w_latency_sum_ms: float | None = None,
    latency_sk_wf: list[float] | None = None,
    semantic_version: int = 2,
    publication_state: str = "visible",
) -> dict[str, Any]:
    return {
        "service_id": service_id,
        "ts": ts,
        "dimension": dimension,
        "value": value,
        "requests": requests,
        "latency_count": latency_count,
        "latency_sum_ms": latency_sum_ms,
        "latency_p50_ms": latency_p50_ms,
        "latency_p95_ms": latency_p95_ms,
        "latency_p99_ms": latency_p99_ms,
        "latency_min_us": latency_min_us,
        "latency_max_us": latency_max_us,
        "latency_sk_v": [1000.0, 2000.0] if latency_sk_v is None else latency_sk_v,
        "latency_sk_w": [6, 4] if latency_sk_w is None else latency_sk_w,
        "w_requests": w_requests,
        "w_latency_count": w_latency_count,
        "w_latency_sum_ms": w_latency_sum_ms,
        "latency_sk_wf": [] if latency_sk_wf is None else latency_sk_wf,
        "semantic_version": semantic_version,
        "batch_id": batch_id,
        "publication_state": publication_state,
    }


def _table_count(db: Any, table: str) -> int:
    return int(json.loads(str(db.query(f"SELECT count() AS n FROM {table}", "JSON")))["data"][0]["n"])


def test_backfill_multihour_idempotent_skips_dual_written_and_passes_parity() -> None:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session()
    _create_tables(db)
    client = _EmbeddedMigrationClient(db)

    now = datetime(2026, 12, 23, 14, 0, tzinfo=UTC)
    h1 = now - timedelta(hours=3)
    h2 = now - timedelta(hours=2)
    h3 = now - timedelta(hours=1)
    too_old = now - timedelta(days=31)

    _insert_perf_rows(
        db,
        mig.SOURCE_TABLE,
        [
            _row("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "url", "/a", _B1, requests=10, latency_count=8),
            _row(
                "svc-a",
                h1.strftime("%Y-%m-%d %H:05:00"),
                "asn",
                "64500",
                _B1,
                requests=10,
                latency_count=0,
                latency_sum_ms=None,
                latency_p50_ms=None,
                latency_p95_ms=None,
                latency_p99_ms=None,
                latency_min_us=None,
                latency_max_us=None,
                latency_sk_v=[],
                latency_sk_w=[],
            ),
            _row("svc-a", h1.strftime("%Y-%m-%d %H:15:00"), "url", "/b", _B2, requests=3, latency_count=3),
            _row(
                "svc-b",
                h2.strftime("%Y-%m-%d %H:20:00"),
                "url",
                "/c",
                _B3,
                requests=7,
                latency_count=7,
                publication_state="pending",
            ),
            _row("svc-a", h3.strftime("%Y-%m-%d %H:30:00"), "asn", "64501", _B4, requests=4, latency_count=4),
            _row("svc-a", too_old.strftime("%Y-%m-%d %H:00:00"), "url", "/old", _B1, requests=99, latency_count=99),
        ],
    )
    # Simulate _B2 already dual-written to performance_minute_dimensions_v2.
    _insert_perf_rows(
        db,
        mig.TARGET_TABLE,
        [_row("svc-a", h1.strftime("%Y-%m-%d %H:15:00"), "url", "/b", _B2, requests=3, latency_count=3)],
    )

    dry = mig.backfill_perf_dims_v2(client, start=too_old, end=now, now=now, chunk_size="hour", apply=False)
    assert dry.mode == "dry-run"
    assert dry.ttl_clamped is True
    assert dry.skipped_ttl_hours > 0
    assert _table_count(db, mig.TARGET_TABLE) == 1
    assert not any(sql.startswith("INSERT INTO") for sql in client.executed)
    assert sum(c.skipped_existing_batches for c in dry.chunks) == 1
    assert sum(c.skipped_existing_rows for c in dry.chunks) == 1
    assert sum(c.candidate_rows for c in dry.chunks) == 4

    applied = mig.backfill_perf_dims_v2(client, start=h1, end=now, now=now, chunk_size="hour", apply=True)
    assert applied.mode == "apply"
    assert applied.ok is True
    assert applied.parity is not None
    assert applied.parity.ok is True
    assert applied.parity.buckets_checked == 3
    assert applied.parity.source_rows == 5
    assert applied.parity.v2_rows == 5
    assert applied.parity.source_requests == 34
    assert applied.parity.v2_requests == 34
    assert applied.parity.source_latency_count == 22
    assert applied.parity.v2_latency_count == 22
    assert _table_count(db, mig.TARGET_TABLE) == 5
    assert sum(c.applied for c in applied.chunks) == 3

    rerun = mig.backfill_perf_dims_v2(client, start=h1, end=now, now=now, chunk_size="day", apply=True)
    assert rerun.ok is True
    assert sum(c.applied for c in rerun.chunks) == 0
    assert sum(c.skipped_existing_batches for c in rerun.chunks) == 4
    assert sum(c.skipped_existing_rows for c in rerun.chunks) == 5
    assert _table_count(db, mig.TARGET_TABLE) == 5


def test_parity_audit_catches_sketch_and_null_vs_zero_and_missing_extra_buckets() -> None:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session()
    _create_tables(db)
    client = _EmbeddedMigrationClient(db)

    now = datetime(2026, 12, 23, 14, 0, tzinfo=UTC)
    h1 = now - timedelta(hours=2)
    h2 = now - timedelta(hours=1)
    ts1 = h1.strftime("%Y-%m-%d %H:05:00")
    ts2 = h2.strftime("%Y-%m-%d %H:10:00")

    _insert_perf_rows(
        db,
        mig.SOURCE_TABLE,
        [
            _row("svc-sk", ts1, "url", "/a", _B1, latency_sk_v=[1000.0, 2000.0], latency_sk_w=[6, 4]),
            _row("svc-null", ts1, "url", "/n", _B1, latency_sum_ms=None),
            _row("svc-miss", ts2, "url", "/m", _B2),
        ],
    )
    _insert_perf_rows(
        db,
        mig.TARGET_TABLE,
        [
            _row("svc-sk", ts1, "url", "/a", _B1, latency_sk_v=[1000.0, 2001.0], latency_sk_w=[6, 4]),
            _row("svc-null", ts1, "url", "/n", _B1, latency_sum_ms=0.0),
            _row("svc-extra", ts2, "url", "/e", _B3),
        ],
    )

    parity = mig.verify_parity(client, start=h1, end=now, now=now, chunk_size="hour")
    assert parity.ok is False
    by_service = {m.service_id: m for m in parity.mismatches}
    assert set(by_service) == {"svc-sk", "svc-null", "svc-miss", "svc-extra"}
    assert by_service["svc-sk"].diff_fields == ("row_hash_xor",)
    assert by_service["svc-null"].diff_fields == ("row_hash_xor",)
    assert by_service["svc-miss"].kind == "missing_in_v2"
    assert by_service["svc-extra"].kind == "extra_in_v2"


def test_parity_audit_catches_weighted_column_mismatches() -> None:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session()
    _create_tables(db)
    client = _EmbeddedMigrationClient(db)

    now = datetime(2026, 12, 23, 14, 0, tzinfo=UTC)
    h1 = now - timedelta(hours=1)
    ts1 = h1.strftime("%Y-%m-%d %H:05:00")

    _insert_perf_rows(
        db,
        mig.SOURCE_TABLE,
        [
            _row("svc-w", ts1, "url", "/a", _B1, w_requests=10.5, w_latency_sum_ms=None, latency_sk_wf=[1.5, 2.5]),
            _row("svc-wf", ts1, "url", "/b", _B1, w_requests=10.0, w_latency_sum_ms=25.0, latency_sk_wf=[1.5, 2.5]),
        ],
    )
    _insert_perf_rows(
        db,
        mig.TARGET_TABLE,
        [
            _row("svc-w", ts1, "url", "/a", _B1, w_requests=10.5, w_latency_sum_ms=0.0, latency_sk_wf=[1.5, 2.5]),
            _row("svc-wf", ts1, "url", "/b", _B1, w_requests=10.0, w_latency_sum_ms=25.0, latency_sk_wf=[1.5, 3.0]),
        ],
    )

    parity = mig.verify_parity(client, start=h1, end=now, now=now, chunk_size="hour")
    assert parity.ok is False
    by_service = {m.service_id: m for m in parity.mismatches}
    assert set(by_service) == {"svc-w", "svc-wf"}
    assert by_service["svc-w"].diff_fields == ("row_hash_xor",)
    assert by_service["svc-wf"].diff_fields == ("row_hash_xor",)


def test_parity_audit_catches_duplicate_row_even_when_xor_cancels() -> None:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session()
    _create_tables(db)
    client = _EmbeddedMigrationClient(db)

    now = datetime(2026, 12, 23, 14, 0, tzinfo=UTC)
    h1 = now - timedelta(hours=1)
    sample = _row("svc-a", h1.strftime("%Y-%m-%d %H:05:00"), "url", "/dup", _B1, requests=10, latency_count=8)
    _insert_perf_rows(db, mig.SOURCE_TABLE, [sample])
    _insert_perf_rows(db, mig.TARGET_TABLE, [sample, sample, sample])

    parity = mig.verify_parity(client, start=h1, end=now, now=now, chunk_size="hour")
    assert parity.ok is False
    assert len(parity.mismatches) == 1
    assert set(parity.mismatches[0].diff_fields) == {
        "row_count",
        "total_requests",
        "total_latency_count",
    }


def test_cli_modes_default_dry_run_apply_and_verify(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session()
    _create_tables(db)
    client = _EmbeddedMigrationClient(db)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: client)

    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    h1 = now - timedelta(hours=2)
    _insert_perf_rows(
        db,
        mig.SOURCE_TABLE,
        [_row("svc-cli", h1.strftime("%Y-%m-%d %H:05:00"), "url", "/cli", _B1, requests=4, latency_count=4)],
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
        mig.backfill_perf_dims_v2(_EmbeddedMigrationClient(None), service_id="bad;id", now=now)
