"""Unit and real chDB parity tests for ``origin_hourly_dimensions_v1`` rollup and readers."""

from __future__ import annotations

import json
import math
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from backend.core.clickhouse.constants import CLICKHOUSE_HIGH_SCALE_TABLES
from backend.high_scale import origin as hs_origin
from backend.high_scale import origin_hourly_rollup as ohr
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.capture import ALL_CAPTURED
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.origin import (
    _invalidate_legacy_precheck_cache,
    _origin_memo,
    _weighted_sketch,
    origin_aggregates,
)
from backend.models.analytics import OriginAggregatesRequest

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SVC = "svc-r19-origin"
_BID_1 = "00000000-0000-4000-8000-000000000401"
_BID_2 = "00000000-0000-4000-8000-000000000402"
_BID_3 = "00000000-0000-4000-8000-000000000403"
_BID_4 = "00000000-0000-4000-8000-000000000404"
_BID_5 = "00000000-0000-4000-8000-000000000405"
_DIM_SECTIONS = frozenset({"slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"})
_ALL_SECTIONS = _DIM_SECTIONS | {"summary", "timeseries"}


def _clear_caches() -> None:
    _origin_memo.cache.clear()
    _invalidate_legacy_precheck_cache(_SVC)


class _FakeClient:
    def __init__(self, handler=None) -> None:
        self.executed: list[tuple[str, dict[str, Any]]] = []
        self.inserted: list[tuple[str, list[str], list[tuple[Any, ...]]]] = []
        self._handler = handler

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.executed.append((sql, bound))
        if self._handler is not None:
            return self._handler(sql, bound)
        return []

    def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> None:
        self.inserted.append((table, list(columns), list(rows)))


def _digest_row(
    *,
    source_rows: int = 4,
    legacy_rows: int = 0,
    min_semantic_version: int = 2,
    total_requests: int = 20,
    raw_total_w_requests: float = 30.0,
    resolved_total_w_requests: float = 30.0,
    total_w_origin_5xx: float = 3.0,
    total_w_origin_bytes: float = 4096.0,
    total_w_latency_count: float = 28.0,
    batch_count: int = 2,
    batch_xor: int = 7,
) -> dict[str, Any]:
    return {
        "source_rows": source_rows,
        "legacy_rows": legacy_rows,
        "min_semantic_version": min_semantic_version,
        "total_requests": total_requests,
        "raw_total_w_requests": raw_total_w_requests,
        "resolved_total_w_requests": resolved_total_w_requests,
        "total_w_origin_5xx": total_w_origin_5xx,
        "total_w_origin_bytes": total_w_origin_bytes,
        "total_w_latency_count": total_w_latency_count,
        "batch_count": batch_count,
        "batch_xor": batch_xor,
    }


def test_mark_origin_hours_dirty_deduplicates_and_enforces_ttl_guard() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    recent = datetime(2026, 12, 23, 10, 35, tzinfo=UTC)
    too_old = now - timedelta(days=30)
    client = _FakeClient()

    marked = ohr.mark_origin_hours_dirty(client, _SVC, [recent, recent.replace(minute=5), too_old], now=now)

    assert marked == [datetime(2026, 12, 23, 10, 0, tzinfo=UTC)]
    assert len(client.inserted) == 1
    table, cols, rows = client.inserted[0]
    assert table == ohr.ORIGIN_HOURLY_V1_DIRTY_TABLE
    assert cols == list(ohr.ORIGIN_HOURLY_V1_DIRTY_COLUMNS)
    assert rows == [(_SVC, datetime(2026, 12, 23, 10, 0, tzinfo=UTC), int(now.timestamp() * 1000))]


def test_mark_origin_batch_hours_dirty_targets_only_origin_minute_dimensions() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 9, 0, tzinfo=UTC)

    def handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        assert "FROM origin_minute_dimensions" in sql
        assert params["batch_id"] == _BID_1
        return [{"service_id": _SVC, "hour": hour}]

    client = _FakeClient(handler)
    assert ohr.mark_origin_batch_hours_dirty(client, "origin_minute_dimensions", _BID_1, now=now) == [(_SVC, hour)]
    assert client.inserted[0][0] == ohr.ORIGIN_HOURLY_V1_DIRTY_TABLE
    assert ohr.mark_origin_batch_hours_dirty(client, "performance_minute_dimensions", _BID_1, now=now) == []


def test_build_origin_hour_guards_ttl_open_unpublished_and_legacy() -> None:
    now = datetime(2026, 12, 23, 12, 2, tzinfo=UTC)
    old_client = _FakeClient()
    assert ohr.build_origin_hour(old_client, _SVC, now - timedelta(days=31), now=now).status == "skipped_ttl"
    assert old_client.executed == []

    open_client = _FakeClient()
    assert (
        ohr.build_origin_hour(
            open_client, _SVC, datetime(2026, 12, 23, 11, 0, tzinfo=UTC), now=now, settle_grace_seconds=300
        ).status
        == "open"
    )
    assert open_client.executed == []

    unpub_client = _FakeClient(lambda sql, _p: [{"found": 1}] if "LIMIT 1" in sql else [])
    res = ohr.build_origin_hour(unpub_client, _SVC, datetime(2026, 12, 23, 10, 0, tzinfo=UTC), now=now)
    assert res.status == "unpublished"
    assert unpub_client.inserted == []

    legacy_client = _FakeClient(lambda sql, _p: [_digest_row(legacy_rows=2)] if "groupBitXor" in sql else [])
    legacy_res = ohr.build_origin_hour(legacy_client, _SVC, datetime(2026, 12, 23, 10, 0, tzinfo=UTC), now=now)
    assert legacy_res.status == "legacy"
    assert legacy_client.inserted == []


def test_build_origin_hour_ignores_retired_unpublished_batches() -> None:
    now = datetime(2026, 12, 23, 12, 10, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "SELECT DISTINCT toString(batch_id)" in sql:
            return [{"batch_id": _BID_2}]
        if "AS pub_count" in sql:
            return [{"pub_count": 2, "pub_xor": 11}]
        if "batch_xor" in sql:
            assert "sipHash64(batch_id," in sql
            assert "toString(batch_id)" not in sql
            return [_digest_row(min_semantic_version=3)]
        if f"FROM {ohr.ORIGIN_HOURLY_V1_TABLE}" in sql:
            return [
                {
                    "total_requests": 30.0,
                    "total_origin_5xx": 3.0,
                    "total_origin_bytes": 4096.0,
                    "total_latency_count": 28.0,
                }
            ]
        return []

    client = _FakeClient(handler)
    res = ohr.build_origin_hour(client, _SVC, hour, now=now, retired_batch_uuids=frozenset({_BID_2}))
    assert res.status == "rebuilt"
    assert sum("batch_xor" in sql for sql, _ in client.executed) == 1
    inserts = [sql for sql, _p in client.executed if sql.startswith(f"INSERT INTO {ohr.ORIGIN_HOURLY_V1_TABLE}")]
    assert len(inserts) == 1
    assert "if(semantic_version >= 3" not in inserts[0]
    assert "latency_sk_w)" not in inserts[0]
    assert "latency_sk_wf" in inserts[0]
    assert client.inserted[0][0] == ohr.ORIGIN_HOURLY_V1_MARKER_TABLE


def test_build_origin_hour_skips_clean_and_aborts_on_mismatch_or_race() -> None:
    now = datetime(2026, 12, 23, 12, 10, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    digest = ohr.OriginHourDigest(4, 0, 20, 30.0, 3.0, 4096.0, 28.0, 2, 7, 30.0).digest

    def clean_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if ohr.ORIGIN_HOURLY_V1_MARKER_TABLE in sql:
            return [
                {
                    "latest_generation": 1000,
                    "source_digest": digest,
                    "source_rows": 4,
                    "source_requests": 20,
                    "source_w_requests": 30.0,
                    "built_at": 1000,
                }
            ]
        if ohr.ORIGIN_HOURLY_V1_DIRTY_TABLE in sql:
            return [{"dirty_at": 900}]
        if "batch_xor" in sql:
            return [_digest_row()]
        return []

    clean_client = _FakeClient(clean_handler)
    assert ohr.build_origin_hour(clean_client, _SVC, hour, now=now).status == "clean"
    assert clean_client.inserted == []

    for bad_field, bad_val in (
        ("total_requests", 29.0),
        ("total_origin_5xx", 2.0),
        ("total_origin_bytes", 4095.0),
        ("total_latency_count", 27.0),
    ):
        verify = {
            "total_requests": 30.0,
            "total_origin_5xx": 3.0,
            "total_origin_bytes": 4096.0,
            "total_latency_count": 28.0,
            bad_field: bad_val,
        }

        def mismatch_handler(sql: str, _p: dict[str, Any], _verify: dict[str, float] = verify) -> list[dict[str, Any]]:
            if "AS pub_count" in sql:
                return [{"pub_count": 2, "pub_xor": 11}]
            if "batch_xor" in sql:
                return [_digest_row()]
            if f"FROM {ohr.ORIGIN_HOURLY_V1_TABLE}" in sql:
                return [_verify]
            return []

        mismatch_client = _FakeClient(mismatch_handler)
        assert ohr.build_origin_hour(mismatch_client, _SVC, hour, now=now).status == "aborted_mismatch"
        assert mismatch_client.inserted == []

    pub_calls = {"n": 0}
    calls = {"n": 0}

    def race_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS pub_count" in sql:
            pub_calls["n"] += 1
            return [{"pub_count": 2 if pub_calls["n"] == 1 else 3, "pub_xor": 11 if pub_calls["n"] == 1 else 99}]
        if "batch_xor" in sql:
            calls["n"] += 1
            return [_digest_row(batch_xor=7 if calls["n"] == 1 else 99)]
        if f"FROM {ohr.ORIGIN_HOURLY_V1_TABLE}" in sql:
            return [
                {
                    "total_requests": 30.0,
                    "total_origin_5xx": 3.0,
                    "total_origin_bytes": 4096.0,
                    "total_latency_count": 28.0,
                }
            ]
        return []

    race_client = _FakeClient(race_handler)
    assert ohr.build_origin_hour(race_client, _SVC, hour, now=now).status == "aborted_race"
    assert any(
        "if(semantic_version >= 3" in sql
        for sql, _p in race_client.executed
        if sql.startswith(f"INSERT INTO {ohr.ORIGIN_HOURLY_V1_TABLE}")
    )
    assert race_client.inserted == []


def test_backfill_origin_hours_verify_clean_fast_path_vs_full_check_and_max_hours() -> None:
    now = datetime(2026, 12, 23, 12, 10, tzinfo=UTC)
    h1 = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    h2 = datetime(2026, 12, 23, 9, 0, tzinfo=UTC)
    digest = ohr.OriginHourDigest(4, 0, 20, 30.0, 3.0, 4096.0, 28.0, 2, 7, 30.0).digest

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS hour_epoch" in sql:
            hits = []
            for h in (h1, h2):
                h_s = int(h.timestamp())
                day_s = (h_s // 86400) * 86400
                if f"toUInt32({h_s}) AS hour_epoch" in sql:
                    hits.append({"hour_epoch": h_s})
                elif f"toUInt32({day_s}) AS hour_epoch" in sql:
                    hits.append({"hour_epoch": day_s})
            return hits
        if ohr.ORIGIN_HOURLY_V1_MARKER_TABLE in sql:
            return [
                {
                    "latest_generation": 1000,
                    "source_digest": digest,
                    "source_rows": 4,
                    "source_requests": 20,
                    "source_w_requests": 30.0,
                    "built_at": 1000,
                }
            ]
        if ohr.ORIGIN_HOURLY_V1_DIRTY_TABLE in sql:
            return [{"dirty_at": 900}]
        if "groupBitXor" in sql:
            return [_digest_row()]
        return []

    fast_client = _FakeClient(handler)
    fast_report = ohr.backfill_origin_hours(fast_client, _SVC, apply=True, now=now, verify_clean=False)
    assert fast_report.sealed == [h1, h2]
    assert not any("groupBitXor" in sql for sql, _ in fast_client.executed)
    assert not any("AS found" in sql for sql, _ in fast_client.executed)

    full_client = _FakeClient(handler)
    full_report = ohr.backfill_origin_hours(full_client, _SVC, apply=True, now=now, verify_clean=True, max_hours=1)
    assert full_report.sealed == [h1]
    assert sum("groupBitXor" in sql for sql, _ in full_client.executed) == 1


def test_build_origin_hour_cleans_stale_generations_and_publishes_empty_marker() -> None:
    now = datetime(2026, 12, 23, 12, 10, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    prev_gen = int((now - timedelta(hours=1)).timestamp() * 1000)

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if ohr.ORIGIN_HOURLY_V1_MARKER_TABLE in sql:
            return [
                {
                    "latest_generation": prev_gen,
                    "source_digest": "sha256:old",
                    "source_rows": 4,
                    "source_requests": 20,
                    "source_w_requests": 30.0,
                    "built_at": prev_gen,
                }
            ]
        if ohr.ORIGIN_HOURLY_V1_DIRTY_TABLE in sql:
            return [{"dirty_at": prev_gen + 10}]
        if "groupBitXor" in sql:
            return [
                _digest_row(
                    source_rows=0,
                    total_requests=0,
                    raw_total_w_requests=0.0,
                    resolved_total_w_requests=0.0,
                    total_w_origin_5xx=0.0,
                    total_w_origin_bytes=0.0,
                    total_w_latency_count=0.0,
                    batch_count=0,
                    batch_xor=0,
                )
            ]
        return []

    client = _FakeClient(handler)
    res = ohr.build_origin_hour(client, _SVC, hour, now=now)
    assert res.status == "rebuilt"
    assert res.source_rows == 0
    assert not any(sql.startswith("INSERT INTO") for sql, _ in client.executed)
    assert any(sql.startswith(f"ALTER TABLE {ohr.ORIGIN_HOURLY_V1_TABLE} DELETE") for sql, _ in client.executed)


def test_resolve_origin_hourly_plan_timeout_reraises_and_errors_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(hs_origin, "is_real_clickhouse_client", lambda _c: True)
    start = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    end = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)

    class _TimeoutErr(RuntimeError):
        reason = "timeout"

    class _Code159Err(RuntimeError):
        ch_code = 159

    class _ErrClient:
        def __init__(self, exc: Exception) -> None:
            self._exc = exc
            self.calls = 0

        def execute(self, _sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            self.calls += 1
            raise self._exc

    _clear_caches()
    with pytest.raises(_TimeoutErr):
        hs_origin._resolve_origin_hourly_plan(_ErrClient(_TimeoutErr("timed out")), _SVC, start, end)

    _clear_caches()
    with pytest.raises(_Code159Err):
        hs_origin._resolve_origin_hourly_plan(_ErrClient(_Code159Err("timeout 159")), _SVC, start, end)

    _clear_caches()
    miss_client = _ErrClient(RuntimeError("UNKNOWN_TABLE"))
    assert hs_origin._resolve_origin_hourly_plan(miss_client, _SVC, start, end) is None
    assert hs_origin._resolve_origin_hourly_plan(miss_client, _SVC, start, end) is None
    assert miss_client.calls == 1
    _invalidate_legacy_precheck_cache(_SVC)
    assert hs_origin._resolve_origin_hourly_plan(miss_client, _SVC, start, end) is None
    assert miss_client.calls == 2


def test_origin_hourly_tables_allowlisted() -> None:
    for tbl in (ohr.ORIGIN_HOURLY_V1_TABLE, ohr.ORIGIN_HOURLY_V1_MARKER_TABLE, ohr.ORIGIN_HOURLY_V1_DIRTY_TABLE):
        assert tbl in CLICKHOUSE_HIGH_SCALE_TABLES


def test_ingest_controller_marks_closed_origin_dimension_hours_dirty() -> None:
    from backend.high_scale.archive import HighScaleBatch
    from backend.high_scale.ingest_controller.service import AggregateBatchAdapter

    now = datetime.now(UTC)
    closed_bucket = (now - timedelta(hours=3)).replace(minute=15, second=0, microsecond=0)
    open_bucket = now.replace(minute=0, second=0, microsecond=0)
    prior_called: list[str] = []
    client = _FakeClient()
    adapter = AggregateBatchAdapter(client)  # type: ignore[arg-type]
    batch = HighScaleBatch(
        batch_id="batch-origin-1",
        service_id=_SVC,
        domain="origin_dimensions",
        generation="1",
        rows=(
            {
                "bucket_start": closed_bucket.isoformat(),
                "capture_v1": ALL_CAPTURED,
                "dimension": "url",
                "value": "/a",
                "requests": 1,
                "origin_5xx": 0,
                "origin_bytes": 100,
                "latency_count": 1,
                "latency_p50_us": 1000.0,
                "latency_p95_us": 1000.0,
                "latency_p99_us": 1000.0,
                "latency_sk_v": [1000.0],
                "latency_sk_w": [1],
                "semantic_version": 2,
            },
            {
                "bucket_start": open_bucket.isoformat(),
                "capture_v1": ALL_CAPTURED,
                "dimension": "url",
                "value": "/b",
                "requests": 1,
                "origin_5xx": 0,
                "origin_bytes": 100,
                "latency_count": 1,
                "latency_p50_us": 1000.0,
                "latency_p95_us": 1000.0,
                "latency_p99_us": 1000.0,
                "latency_sk_v": [1000.0],
                "latency_sk_w": [1],
                "semantic_version": 2,
            },
        ),
        before_visible=lambda: prior_called.append("fenced"),
    )

    prepared = adapter._prepare_batch_insert(batch, _BID_1)
    assert prepared.batch.before_visible is not None
    prepared.batch.before_visible()

    assert prior_called == ["fenced"]
    assert len(client.inserted) == 1
    table, _cols, rows = client.inserted[0]
    assert table == ohr.ORIGIN_HOURLY_V1_DIRTY_TABLE
    assert [r[1] for r in rows] == [closed_bucket.replace(minute=0)]


class _ChdbClient:
    def __init__(self, db: Any, *, real_ch: bool = True) -> None:
        self._db = db
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._real_ch = real_ch

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.calls.append((sql, bound))
        rendered = sql
        for key, val in bound.items():
            if isinstance(val, datetime):
                dt = val.astimezone(UTC)
                lit = f"toDateTime64('{dt.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
                rendered = rendered.replace(f"{{{key}:DateTime64(3, 'UTC')}}", lit)
                rendered = rendered.replace(f"{{{key}:DateTime64(3)}}", lit)
            elif isinstance(val, int):
                rendered = rendered.replace(f"{{{key}:UInt64}}", str(val))
                rendered = rendered.replace(f"{{{key}:UInt32}}", str(val))
                rendered = rendered.replace(f"{{{key}:UInt8}}", str(val))
                rendered = rendered.replace(f"{{{key}:Int32}}", str(val))
            elif isinstance(val, list):
                items = ", ".join(f"'{str(v)}'" for v in val)
                rendered = rendered.replace(f"{{{key}:Array(UUID)}}", f"[{items}]")
            else:
                esc = str(val).replace("\\", "\\\\").replace("'", "\\'")
                rendered = rendered.replace(f"{{{key}:String}}", f"'{esc}'")
                rendered = rendered.replace(f"{{{key}:UUID}}", f"'{esc}'")
        raw = str(self._db.query(rendered, "JSON")).strip()
        if not raw:
            return []
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            return []
        return payload.get("data", [])

    def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> None:
        if not rows:
            return
        values_sql = []
        for row in rows:
            cells = []
            for v in row:
                if isinstance(v, datetime):
                    cells.append(f"toDateTime('{v.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S')}', 'UTC')")
                elif isinstance(v, (int, float)):
                    cells.append(str(v))
                else:
                    esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
                    cells.append(f"'{esc}'")
            values_sql.append(f"({', '.join(cells)})")
        self._db.query(f"INSERT INTO {table} ({', '.join(columns)}) VALUES {', '.join(values_sql)}")


def _make_origin_dim_row(
    bucket_str: str,
    dimension: str,
    value: str,
    latencies_us: list[float],
    weights: list[float],
    *,
    batch_id: str,
    sem_ver: int,
    capture_v1: int = ALL_CAPTURED,
    origin_5xx: int = 0,
    w_origin_5xx: float = 0.0,
    origin_bytes: int = 0,
    w_origin_bytes: float = 0.0,
    extra_requests: int = 0,
    extra_w_requests: float = 0.0,
) -> dict[str, Any]:
    sk_v, sk_w, sk_wf = _weighted_sketch(latencies_us, weights)
    unweighted_sorted = sorted(latencies_us)

    def _pct(p: float) -> float | None:
        if not unweighted_sorted:
            return None
        idx = min(len(unweighted_sorted) - 1, max(0, int(math.ceil(p * len(unweighted_sorted))) - 1))
        return unweighted_sorted[idx]

    raw_cnt = len(latencies_us)
    w_cnt = sum(weights)
    row: dict[str, Any] = {
        "service_id": _SVC,
        "bucket_start": bucket_str,
        "dimension": dimension,
        "value": value,
        "requests": raw_cnt + extra_requests,
        "origin_5xx": origin_5xx,
        "origin_bytes": origin_bytes,
        "latency_count": raw_cnt,
        "latency_p50_us": _pct(0.50),
        "latency_p95_us": _pct(0.95),
        "latency_p99_us": _pct(0.99),
        "latency_sk_v": sk_v,
        "latency_sk_w": sk_w,
        "batch_id": batch_id,
        "publication_state": "visible",
        "capture_v1": capture_v1,
        "semantic_version": sem_ver,
    }
    if sem_ver >= 3:
        row.update(
            {
                "w_requests": w_cnt + extra_w_requests,
                "w_origin_5xx": w_origin_5xx,
                "w_origin_bytes": w_origin_bytes,
                "w_latency_count": w_cnt,
                "latency_sk_wf": sk_wf,
            }
        )
    return row


def _exec_ddl(db: Any, filename: str) -> None:
    ddl = prepare_schema_sql((_SQL_ROOT / filename).read_text("utf-8"), replicated=False)
    cleaned = "\n".join(line for line in ddl.splitlines() if not line.lstrip().startswith("--"))
    for stmt in cleaned.split(";"):
        if stmt.strip():
            db.query(stmt.strip())


def _seed_chdb(db: Any, *, ea: int) -> list[dict[str, Any]]:
    db.query(
        f"SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET enable_analyzer={ea}"
    )
    for tbl in (
        "high_scale_batch_publications",
        "request_facts",
        "origin_minute_summary",
        "origin_minute_dimensions",
        ohr.ORIGIN_HOURLY_V1_TABLE,
        ohr.ORIGIN_HOURLY_V1_MARKER_TABLE,
        ohr.ORIGIN_HOURLY_V1_DIRTY_TABLE,
    ):
        db.query(f"DROP TABLE IF EXISTS {tbl} SYNC")
    _exec_ddl(db, "publication_schema.sql")
    _exec_ddl(db, "request_schema.sql")
    _exec_ddl(db, "origin_schema.sql")

    pubs = [
        {
            "batch_id": bid,
            "service_id": _SVC,
            "domain": dom,
            "generation": "1",
            "batch_digest": "d",
            "expected_rows": 1,
            "visible_rows": 1,
            "quorum_acked": 1,
            "publication_state": "visible",
            "manifest_version": 1,
            "updated_at": "2026-12-25 09:00:00.000",
        }
        for bid in (_BID_1, _BID_2, _BID_3, _BID_4, _BID_5)
        for dom in ("request", "origin_summary", "origin_dimensions")
    ]
    db.query("INSERT INTO high_scale_batch_publications FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in pubs))

    # Sub-minute edge facts around [09:00, 12:00).
    edge_facts = [
        {
            "service_id": _SVC,
            "event_id": "00000000-0000-4000-8000-000000000501",
            "event_timestamp": "2026-12-25 08:59:30.000",
            "batch_id": _BID_1,
            "publication_state": "visible",
            "capture_v1": ALL_CAPTURED,
            "line_ordinal": 1,
            "url": "/url/a",
            "country": "US",
            "custom_fields": {
                "ottfb": "95000",
                "ost": "200",
                "pop": "IAD",
                "edge": "true",
                "oip": "198.51.100.1",
                "cache": "MISS",
                "sample_prob": "0.5",
            },
        },
        {
            "service_id": _SVC,
            "event_id": "00000000-0000-4000-8000-000000000502",
            "event_timestamp": "2026-12-25 12:00:20.000",
            "batch_id": _BID_1,
            "publication_state": "visible",
            "capture_v1": ALL_CAPTURED,
            "line_ordinal": 2,
            "url": "/url/b",
            "country": "DE",
            "custom_fields": {
                "ottfb": "85000",
                "ost": "502",
                "pop": "FRA",
                "edge": "false",
                "oip": "198.51.100.1",
                "cache": "PASS",
                "sample_prob": "0.5",
            },
        },
    ]
    db.query("INSERT INTO request_facts FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in edge_facts))

    # Minimal summary row in 09:00 so combined summary+dimensions query exercises projection summary branch.
    summary_rows = [
        {
            "service_id": _SVC,
            "bucket_start": "2026-12-25 09:05:00",
            "requests": 4,
            "misses": 3,
            "passes": 1,
            "origin_5xx": 1,
            "status_count": 4,
            "origin_bytes": 4096,
            "latency_count": 4,
            "ttlb_count": 0,
            "overhead_count": 0,
            "origin_bytes_count": 0,
            "latency_p50_us": 10000.0,
            "latency_p75_us": 15000.0,
            "latency_p95_us": 20000.0,
            "latency_p99_us": 20000.0,
            "latency_sk_v": [10000.0, 20000.0],
            "latency_sk_w": [2, 2],
            "batch_id": _BID_1,
            "publication_state": "visible",
            "capture_v1": ALL_CAPTURED,
            "semantic_version": 2,
        }
    ]
    db.query("INSERT INTO origin_minute_summary FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in summary_rows))

    # Hour 09:00: fully sealed, mixed v2 (_BID_1) and v3 (_BID_2), all dimensions + status sketch stripping.
    initial_rows: list[dict[str, Any]] = [
        _make_origin_dim_row(
            "2026-12-25 09:05:00",
            "url",
            "/url/a",
            [10000.0, 12000.0, 15000.0, 20000.0],
            [1.0, 1.0, 1.0, 1.0],
            batch_id=_BID_1,
            sem_ver=2,
            origin_bytes=2000,
        ),
        _make_origin_dim_row(
            "2026-12-25 09:20:00",
            "url",
            "/url/a",
            [14000.0, 18000.0, 22000.0],
            [2.0, 4.0, 2.0],
            batch_id=_BID_2,
            sem_ver=3,
            w_origin_bytes=3200.0,
        ),
        _make_origin_dim_row(
            "2026-12-25 09:05:00",
            "url",
            "/url/b",
            [40000.0, 45000.0],
            [1.0, 1.0],
            batch_id=_BID_1,
            sem_ver=2,
            origin_bytes=1200,
        ),
        _make_origin_dim_row(
            "2026-12-25 09:05:00",
            "status",
            "200",
            [10000.0, 15000.0],
            [1.0, 1.0],
            batch_id=_BID_1,
            sem_ver=2,
            extra_requests=2,
        ),
        _make_origin_dim_row(
            "2026-12-25 09:20:00",
            "status",
            "502",
            [50000.0],
            [2.0],
            batch_id=_BID_2,
            sem_ver=3,
            origin_5xx=1,
            w_origin_5xx=2.0,
        ),
        _make_origin_dim_row(
            "2026-12-25 09:05:00",
            "edge",
            "true",
            [10000.0, 12000.0],
            [1.0, 1.0],
            batch_id=_BID_1,
            sem_ver=2,
        ),
        _make_origin_dim_row(
            "2026-12-25 09:20:00",
            "edge",
            "false",
            [30000.0, 35000.0],
            [2.0, 2.0],
            batch_id=_BID_2,
            sem_ver=3,
        ),
        _make_origin_dim_row(
            "2026-12-25 09:05:00",
            "pop",
            "IAD",
            [11000.0, 14000.0],
            [1.0, 1.0],
            batch_id=_BID_1,
            sem_ver=2,
        ),
        _make_origin_dim_row(
            "2026-12-25 09:20:00",
            "pop",
            "FRA",
            [28000.0, 32000.0],
            [2.0, 2.0],
            batch_id=_BID_2,
            sem_ver=3,
        ),
        _make_origin_dim_row(
            "2026-12-25 09:05:00",
            "oip",
            "198.51.100.1",
            [10000.0 + i * 1000.0 for i in range(10)],
            [1.0] * 10,
            batch_id=_BID_1,
            sem_ver=2,
            origin_5xx=2,
            origin_bytes=5000,
        ),
        _make_origin_dim_row(
            "2026-12-25 09:20:00",
            "oip",
            "198.51.100.1",
            [20000.0, 25000.0],
            [2.0, 4.0],
            batch_id=_BID_2,
            sem_ver=3,
            origin_5xx=1,
            w_origin_5xx=2.0,
            w_origin_bytes=6000.0,
        ),
        _make_origin_dim_row(
            "2026-12-25 09:05:00",
            "_capture",
            "",
            [],
            [],
            batch_id=_BID_1,
            sem_ver=2,
            capture_v1=ALL_CAPTURED,
        ),
        # Hour 10:00: initially sealed, then dirtied by _BID_4.
        _make_origin_dim_row(
            "2026-12-25 10:10:00",
            "url",
            "/url/b",
            [5000.0, 6000.0],
            [2.0, 2.0],
            batch_id=_BID_2,
            sem_ver=3,
        ),
        _make_origin_dim_row(
            "2026-12-25 10:10:00",
            "pop",
            "SJC",
            [5000.0, 6000.0],
            [2.0, 2.0],
            batch_id=_BID_2,
            sem_ver=3,
        ),
        _make_origin_dim_row(
            "2026-12-25 10:10:00",
            "_capture",
            "",
            [],
            [],
            batch_id=_BID_2,
            sem_ver=3,
            capture_v1=ALL_CAPTURED,
        ),
        # Hour 11:00: unbuilt (open).
        _make_origin_dim_row(
            "2026-12-25 11:05:00",
            "url",
            "/url/c",
            [60000.0, 70000.0],
            [2.0, 2.0],
            batch_id=_BID_3,
            sem_ver=3,
        ),
        _make_origin_dim_row(
            "2026-12-25 11:05:00",
            "status",
            "503",
            [],
            [],
            batch_id=_BID_3,
            sem_ver=3,
            origin_5xx=2,
            w_origin_5xx=4.0,
            extra_requests=2,
            extra_w_requests=4.0,
        ),
        _make_origin_dim_row(
            "2026-12-25 11:05:00",
            "_capture",
            "",
            [],
            [],
            batch_id=_BID_3,
            sem_ver=3,
            capture_v1=ALL_CAPTURED,
        ),
        # Hour 12:00: sealed hour with a capture_v1=0 row on a real dim value verifying sentinel folding.
        _make_origin_dim_row(
            "2026-12-25 12:15:00",
            "url",
            "/url/uncaptured",
            [99000.0, 100000.0],
            [2.0, 2.0],
            batch_id=_BID_2,
            sem_ver=3,
            capture_v1=0,
            origin_5xx=1,
            w_origin_5xx=2.0,
            w_origin_bytes=512.0,
        ),
        _make_origin_dim_row(
            "2026-12-25 12:20:00",
            "url",
            "/url/captured",
            [12000.0, 14000.0],
            [2.0, 2.0],
            batch_id=_BID_2,
            sem_ver=3,
            capture_v1=ALL_CAPTURED,
        ),
    ]
    db.query(
        "INSERT INTO origin_minute_dimensions FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in initial_rows)
    )

    return [
        _make_origin_dim_row(
            "2026-12-25 10:55:00",
            "url",
            "/url/b",
            [750000.0, 800000.0],
            [4.0, 4.0],
            batch_id=_BID_4,
            sem_ver=3,
        ),
        _make_origin_dim_row(
            "2026-12-25 10:55:00",
            "pop",
            "SJC",
            [750000.0, 800000.0],
            [4.0, 4.0],
            batch_id=_BID_4,
            sem_ver=3,
        ),
    ]


def _svc(client: _ChdbClient) -> HighScaleService:
    return HighScaleService(service_id=_SVC, client=client, cursor_secret=b"secret", request_watermark=None)


def _strip_timing(payload: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in payload.items() if k != "section_timings"}


def _origin_req() -> OriginAggregatesRequest:
    return OriginAggregatesRequest(
        bucket_minutes=60,
        slow_urls_min_requests=1,
        slow_urls_limit=20,
        pop_latency_limit=20,
        ip_health_limit=20,
        timeseries_metric="ttfb",
        timeseries_percentile="p95",
    )


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_origin_hourly_v1_exact_parity_capture_folding_dirty_open_edges_and_fail_closed(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    def _restore_real_ch() -> None:
        monkeypatch.setattr(hs_origin, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))

    _restore_real_ch()
    req = _origin_req()
    start_iso = "2026-12-25T08:59:30Z"
    end_iso = "2026-12-25T12:00:30Z"
    start_dt = datetime(2026, 12, 25, 8, 59, 30, tzinfo=UTC)
    end_dt = datetime(2026, 12, 25, 12, 0, 30, tzinfo=UTC)
    seal_now = datetime(2026, 12, 25, 13, 10, tzinfo=UTC)

    with Session() as db:
        late_rows = _seed_chdb(db, ea=enable_analyzer)
        build_client = _ChdbClient(db)
        report = ohr.backfill_origin_hours(build_client, _SVC, days=2, apply=True, now=seal_now)
        # 09:00, 10:00, 11:00, 12:00 are all settled at 13:10; rebuild 09:00, 10:00, 12:00 and leave 11:00 open.
        assert sorted(report.rebuilt) == [
            datetime(2026, 12, 25, 9, 0, tzinfo=UTC),
            datetime(2026, 12, 25, 10, 0, tzinfo=UTC),
            datetime(2026, 12, 25, 11, 0, tzinfo=UTC),
            datetime(2026, 12, 25, 12, 0, tzinfo=UTC),
        ]
        # Drop 11:00 marker/rows so 11:00 behaves as an unbuilt open hour during parity checks.
        db.query(
            f"ALTER TABLE {ohr.ORIGIN_HOURLY_V1_MARKER_TABLE} DELETE WHERE bucket_start = toDateTime('2026-12-25 11:00:00', 'UTC') SETTINGS mutations_sync=1"
        )
        db.query(
            f"ALTER TABLE {ohr.ORIGIN_HOURLY_V1_TABLE} DELETE WHERE bucket_start = toDateTime('2026-12-25 11:00:00', 'UTC') SETTINGS mutations_sync=1"
        )

        # Verify capture_v1=0 row in 12:00 folded into ('_capture', '') with empty sketch, and status sketch stripped.
        folded = build_client.execute(
            f"SELECT dimension, value, capture_v1, length(latency_sk_v) AS sk_len "
            f"FROM {ohr.ORIGIN_HOURLY_V1_TABLE} "
            "WHERE bucket_start = toDateTime('2026-12-25 12:00:00', 'UTC') ORDER BY dimension, value"
        )
        assert folded == [
            {"dimension": "_capture", "value": "", "capture_v1": 0, "sk_len": 0},
            {"dimension": "url", "value": "/url/captured", "capture_v1": ALL_CAPTURED, "sk_len": 2},
        ]
        status_sk = build_client.execute(
            f"SELECT value, length(latency_sk_v) AS sk_len "
            f"FROM {ohr.ORIGIN_HOURLY_V1_TABLE} "
            "WHERE bucket_start = toDateTime('2026-12-25 09:00:00', 'UTC') AND dimension = 'status' ORDER BY value"
        )
        assert status_sk == [{"value": "200", "sk_len": 0}, {"value": "502", "sk_len": 0}]

        # Mark 10:00 dirty and insert late batch; readers must route 10:00 back to minute rows.
        ohr.mark_origin_hours_dirty(
            build_client, _SVC, [datetime(2026, 12, 25, 10, 0, tzinfo=UTC)], now=seal_now + timedelta(minutes=2)
        )
        db.query(
            "INSERT INTO origin_minute_dimensions FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in late_rows)
        )

        # Batched dimensions across sealed + dirty + open + sub-minute edges match minute-only baseline exactly.
        _clear_caches()
        monkeypatch.setattr(hs_origin, "_resolve_origin_hourly_plan", lambda *_a, **_kw: None)
        base_res = origin_aggregates(_svc(_ChdbClient(db)), req, start_iso, end_iso, sections=set(_DIM_SECTIONS))
        monkeypatch.undo()
        _restore_real_ch()
        _clear_caches()
        hr_client = _ChdbClient(db)
        hr_res = origin_aggregates(_svc(hr_client), req, start_iso, end_iso, sections=set(_DIM_SECTIONS))
        assert any(
            ohr.ORIGIN_HOURLY_V1_TABLE in sql and "/* origin:dimensions_batch */" in sql for sql, _ in hr_client.calls
        )
        assert _strip_timing(hr_res) == _strip_timing(base_res)

        # Single-section readers (_dimension_rows) also use hourly table with exact parity.
        for sec in sorted(_DIM_SECTIONS):
            _clear_caches()
            monkeypatch.setattr(hs_origin, "_resolve_origin_hourly_plan", lambda *_a, **_kw: None)
            base_single = origin_aggregates(_svc(_ChdbClient(db)), req, start_iso, end_iso, sections={sec})
            monkeypatch.undo()
            _restore_real_ch()
            _clear_caches()
            hr_single_client = _ChdbClient(db)
            hr_single = origin_aggregates(_svc(hr_single_client), req, start_iso, end_iso, sections={sec})
            assert any(
                ohr.ORIGIN_HOURLY_V1_TABLE in sql and f"/* origin:{sec} */" in sql for sql, _ in hr_single_client.calls
            )
            assert _strip_timing(hr_single) == _strip_timing(base_single)

        # Gap inside sealed hour 09:00 leaves no clean hours in [09:00, 12:00), so plan is None.
        _clear_caches()
        gap_plan = hs_origin._resolve_origin_hourly_plan(
            _ChdbClient(db),
            _SVC,
            start_dt,
            end_dt,
            ((datetime(2026, 12, 25, 9, 15, tzinfo=UTC), datetime(2026, 12, 25, 9, 16, tzinfo=UTC)),),
        )
        assert gap_plan is None

        # Sealed uncaptured hour [12:00, 13:00) suppresses rows via folded ('_capture', '') sentinel.
        _clear_caches()
        uncap_client = _ChdbClient(db)
        uncap_res = origin_aggregates(
            _svc(uncap_client), req, "2026-12-25T12:00:00Z", "2026-12-25T13:00:00Z", sections=set(_DIM_SECTIONS)
        )
        assert not any("/* origin:legacy_precheck */" in sql for sql, _ in uncap_client.calls)
        assert uncap_res["slow_urls"]["rows"] == []
        assert uncap_res["status_codes"]["rows"] == []

        # Fully sealed aligned hour [09:00, 10:00) scans ONLY origin_hourly_dimensions_v1 and skips legacy_precheck.
        _clear_caches()
        pure_client = _ChdbClient(db)
        pure_res = origin_aggregates(
            _svc(pure_client), req, "2026-12-25T09:00:00Z", "2026-12-25T10:00:00Z", sections=set(_DIM_SECTIONS)
        )
        assert not any("/* origin:legacy_precheck */" in sql for sql, _ in pure_client.calls)
        dim_sqls = [sql for sql, _ in pure_client.calls if "/* origin:dimensions_batch */" in sql]
        assert len(dim_sqls) == 1
        assert f"FROM {ohr.ORIGIN_HOURLY_V1_TABLE}" in dim_sqls[0]
        assert "FROM origin_minute_dimensions" not in dim_sqls[0]
        url_a = next(r for r in pure_res["slow_urls"]["rows"] if r["url"] == "/url/a")
        assert url_a["requests"] == 12
        ip_row = next(r for r in pure_res["ip_health"]["rows"] if r["oip"] == "198.51.100.1")
        assert ip_row["requests"] == 16
        assert ip_row["error_pct"] == 25.0

        # Combined summary+dimensions query on fully sealed [09:00, 10:00) skips origin_minute_dimensions in legacy_precheck.
        _clear_caches()
        combo_client = _ChdbClient(db)
        origin_aggregates(
            _svc(combo_client), req, "2026-12-25T09:00:00Z", "2026-12-25T10:00:00Z", sections=set(_ALL_SECTIONS)
        )
        precheck_sqls = [sql for sql, _ in combo_client.calls if "/* origin:legacy_precheck */" in sql]
        assert len(precheck_sqls) == 1
        assert "origin_minute_summary" in precheck_sqls[0]
        assert "origin_minute_dimensions" not in precheck_sqls[0]

        # Rolling deploy safety: dropping hourly tables fails closed to origin_minute_dimensions.
        monkeypatch.setattr(hs_origin, "_resolve_origin_hourly_plan", lambda *_a, **_kw: None)
        _clear_caches()
        expected_after_drop = origin_aggregates(
            _svc(_ChdbClient(db)), req, start_iso, end_iso, sections=set(_DIM_SECTIONS)
        )
        monkeypatch.undo()
        _restore_real_ch()
        for tbl in (
            ohr.ORIGIN_HOURLY_V1_TABLE,
            ohr.ORIGIN_HOURLY_V1_MARKER_TABLE,
            ohr.ORIGIN_HOURLY_V1_DIRTY_TABLE,
        ):
            db.query(f"DROP TABLE IF EXISTS {tbl} SYNC")
        _clear_caches()
        fc_res = origin_aggregates(_svc(_ChdbClient(db)), req, start_iso, end_iso, sections=set(_DIM_SECTIONS))
        assert _strip_timing(fc_res) == _strip_timing(expected_after_drop)
