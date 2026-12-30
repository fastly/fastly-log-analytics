"""Unit and real chDB parity tests for ``performance_hourly_dimensions_v1`` rollup and readers."""

from __future__ import annotations

import json
import math
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from backend.core.clickhouse.constants import (
    CLICKHOUSE_HIGH_SCALE_TABLES,
    PERFORMANCE_DIMENSIONS_TABLE,
    PERFORMANCE_DIMENSIONS_V2_TABLE,
)
from backend.high_scale import performance as hs_perf
from backend.high_scale import performance_hourly_rollup as phr
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.origin import _weighted_sketch
from backend.high_scale.performance import (
    _invalidate_perf_legacy_precheck_cache,
    _perf_memo,
    performance_aggregates,
)
from backend.models.analytics import PerformanceRequest

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SVC = "svc-r14-perf"
_BID_1 = "00000000-0000-4000-8000-000000000201"
_BID_2 = "00000000-0000-4000-8000-000000000202"
_BID_3 = "00000000-0000-4000-8000-000000000203"
_BID_4 = "00000000-0000-4000-8000-000000000204"
_BID_5 = "00000000-0000-4000-8000-000000000205"


def _clear_caches() -> None:
    _perf_memo.cache.clear()
    _invalidate_perf_legacy_precheck_cache(_SVC)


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
    dimensions: tuple[str, ...] = ("url", "asn"),
    total_requests: int = 20,
    raw_total_w_requests: float = 30.0,
    resolved_total_w_requests: float = 30.0,
    total_w_latency_count: float = 28.0,
    total_raw_latency_count: int = 18,
    batch_count: int = 2,
    batch_xor: int = 7,
) -> dict[str, Any]:
    return {
        "source_rows": source_rows,
        "legacy_rows": legacy_rows,
        "min_semantic_version": min_semantic_version,
        "dimensions": list(dimensions),
        "total_requests": total_requests,
        "raw_total_w_requests": raw_total_w_requests,
        "resolved_total_w_requests": resolved_total_w_requests,
        "total_w_latency_count": total_w_latency_count,
        "total_raw_latency_count": total_raw_latency_count,
        "batch_count": batch_count,
        "batch_xor": batch_xor,
    }


def test_mark_perf_hours_dirty_deduplicates_and_enforces_ttl_guard() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    recent = datetime(2026, 12, 23, 10, 35, tzinfo=UTC)
    too_old = now - timedelta(days=30)
    client = _FakeClient()

    marked = phr.mark_perf_hours_dirty(client, _SVC, [recent, recent.replace(minute=5), too_old], now=now)

    assert marked == [datetime(2026, 12, 23, 10, 0, tzinfo=UTC)]
    assert len(client.inserted) == 1
    table, cols, rows = client.inserted[0]
    assert table == phr.PERF_HOURLY_V1_DIRTY_TABLE
    assert cols == list(phr.PERF_HOURLY_V1_DIRTY_COLUMNS)
    assert rows == [(_SVC, datetime(2026, 12, 23, 10, 0, tzinfo=UTC), int(now.timestamp() * 1000))]


@pytest.mark.parametrize("table", [PERFORMANCE_DIMENSIONS_TABLE, PERFORMANCE_DIMENSIONS_V2_TABLE])
def test_mark_perf_batch_hours_dirty_supports_v1_and_v2_and_ignores_others(table: str) -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 9, 0, tzinfo=UTC)

    def handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        assert f"FROM {table}" in sql
        assert params["batch_id"] == _BID_1
        return [{"service_id": _SVC, "hour": hour}]

    client = _FakeClient(handler)
    assert phr.mark_perf_batch_hours_dirty(client, table, _BID_1, now=now) == [(_SVC, hour)]
    assert client.inserted[0][0] == phr.PERF_HOURLY_V1_DIRTY_TABLE
    assert phr.mark_perf_batch_hours_dirty(client, "request_aggregates", _BID_1, now=now) == []


def test_build_perf_hour_guards_ttl_open_unpublished_and_legacy() -> None:
    now = datetime(2026, 12, 23, 12, 2, tzinfo=UTC)
    old_client = _FakeClient()
    assert phr.build_perf_hour(old_client, _SVC, now - timedelta(days=31), now=now).status == "skipped_ttl"
    assert old_client.executed == []

    open_client = _FakeClient()
    assert (
        phr.build_perf_hour(
            open_client, _SVC, datetime(2026, 12, 23, 11, 0, tzinfo=UTC), now=now, settle_grace_seconds=300
        ).status
        == "open"
    )
    assert open_client.executed == []

    unpub_client = _FakeClient(lambda sql, _p: [{"found": 1}] if "LIMIT 1" in sql else [])
    res = phr.build_perf_hour(unpub_client, _SVC, datetime(2026, 12, 23, 10, 0, tzinfo=UTC), now=now)
    assert res.status == "unpublished"
    assert unpub_client.inserted == []

    legacy_client = _FakeClient(lambda sql, _p: [_digest_row(legacy_rows=2)] if "groupBitXor" in sql else [])
    legacy_res = phr.build_perf_hour(legacy_client, _SVC, datetime(2026, 12, 23, 10, 0, tzinfo=UTC), now=now)
    assert legacy_res.status == "legacy"
    assert legacy_client.inserted == []


def test_build_perf_hour_ignores_retired_unpublished_batches() -> None:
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
        if f"FROM {phr.PERF_HOURLY_V1_TABLE}" in sql:
            return [{"total_requests": 30.0, "total_latency_count": 28.0, "total_raw_latency_count": 18}]
        return []

    client = _FakeClient(handler)
    res = phr.build_perf_hour(client, _SVC, hour, now=now, retired_batch_uuids=frozenset({_BID_2}))
    assert res.status == "rebuilt"
    assert sum("batch_xor" in sql for sql, _ in client.executed) == 1
    inserts = [(sql, p) for sql, p in client.executed if sql.startswith(f"INSERT INTO {phr.PERF_HOURLY_V1_TABLE}")]
    assert [p["dimension"] for _sql, p in inserts] == ["asn", "url"]
    assert all("if(semantic_version >= 3" not in sql and "latency_sk_wf" in sql for sql, _p in inserts)
    assert all("arraySum(latency_sk_w)" in sql for sql, _p in inserts)
    assert client.inserted[0][0] == phr.PERF_HOURLY_V1_MARKER_TABLE


def test_build_perf_hour_skips_clean_and_aborts_on_mismatch_or_race() -> None:
    now = datetime(2026, 12, 23, 12, 10, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    digest = phr.PerfHourDigest(4, 0, 20, 30.0, 28.0, 18, 2, 7, 30.0).digest

    def clean_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if phr.PERF_HOURLY_V1_MARKER_TABLE in sql:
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
        if phr.PERF_HOURLY_V1_DIRTY_TABLE in sql:
            return [{"dirty_at": 900}]
        if "batch_xor" in sql:
            return [_digest_row()]
        return []

    clean_client = _FakeClient(clean_handler)
    assert phr.build_perf_hour(clean_client, _SVC, hour, now=now).status == "clean"
    assert clean_client.inserted == []

    def mismatch_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS pub_count" in sql:
            return [{"pub_count": 2, "pub_xor": 11}]
        if "batch_xor" in sql:
            return [_digest_row()]
        if f"FROM {phr.PERF_HOURLY_V1_TABLE}" in sql:
            return [{"total_requests": 30.0, "total_latency_count": 28.0, "total_raw_latency_count": 17}]
        return []

    mismatch_client = _FakeClient(mismatch_handler)
    assert phr.build_perf_hour(mismatch_client, _SVC, hour, now=now).status == "aborted_mismatch"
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
        if f"FROM {phr.PERF_HOURLY_V1_TABLE}" in sql:
            return [{"total_requests": 30.0, "total_latency_count": 28.0, "total_raw_latency_count": 18}]
        return []

    race_client = _FakeClient(race_handler)
    assert phr.build_perf_hour(race_client, _SVC, hour, now=now).status == "aborted_race"
    assert all(
        "if(semantic_version >= 3" in sql
        for sql, _p in race_client.executed
        if sql.startswith(f"INSERT INTO {phr.PERF_HOURLY_V1_TABLE}")
    )
    assert race_client.inserted == []


def test_backfill_perf_hours_verify_clean_fast_path_vs_full_check_and_max_hours() -> None:
    now = datetime(2026, 12, 23, 12, 10, tzinfo=UTC)
    h1 = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    h2 = datetime(2026, 12, 23, 9, 0, tzinfo=UTC)
    digest = phr.PerfHourDigest(4, 0, 20, 30.0, 28.0, 18, 2, 7, 30.0).digest

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS hour_epoch" in sql:
            if "toDateTime(" in sql and "bucket_start < toDateTime(" in sql:
                hits = []
                for h in (h1, h2):
                    h_s = int(h.timestamp())
                    day_s = (h_s // 86400) * 86400
                    if f"toUInt32({h_s}) AS hour_epoch" in sql or f"toUInt32({day_s}) AS hour_epoch" in sql:
                        hits.append({"hour_epoch": h_s if f"toUInt32({h_s}) AS hour_epoch" in sql else day_s})
                return hits
            return []
        if phr.PERF_HOURLY_V1_MARKER_TABLE in sql:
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
        if phr.PERF_HOURLY_V1_DIRTY_TABLE in sql:
            return [{"dirty_at": 900}]
        if "groupBitXor" in sql:
            return [_digest_row()]
        return []

    fast_client = _FakeClient(handler)
    fast_report = phr.backfill_perf_hours(fast_client, _SVC, apply=True, now=now, verify_clean=False)
    assert fast_report.sealed == [h1, h2]
    assert not any("groupBitXor" in sql for sql, _ in fast_client.executed)
    assert not any("AS found" in sql for sql, _ in fast_client.executed)

    full_client = _FakeClient(handler)
    full_report = phr.backfill_perf_hours(full_client, _SVC, apply=True, now=now, verify_clean=True, max_hours=1)
    assert full_report.sealed == [h1]
    assert sum("groupBitXor" in sql for sql, _ in full_client.executed) == 1


def test_build_perf_hour_cleans_stale_generations_and_publishes_empty_marker() -> None:
    now = datetime(2026, 12, 23, 12, 10, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    prev_gen = int((now - timedelta(hours=1)).timestamp() * 1000)

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if phr.PERF_HOURLY_V1_MARKER_TABLE in sql:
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
        if phr.PERF_HOURLY_V1_DIRTY_TABLE in sql:
            return [{"dirty_at": prev_gen + 10}]
        if "groupBitXor" in sql:
            return [
                _digest_row(
                    source_rows=0,
                    total_requests=0,
                    raw_total_w_requests=0.0,
                    resolved_total_w_requests=0.0,
                    total_w_latency_count=0.0,
                    total_raw_latency_count=0,
                    batch_count=0,
                    batch_xor=0,
                )
            ]
        return []

    client = _FakeClient(handler)
    res = phr.build_perf_hour(client, _SVC, hour, now=now)
    assert res.status == "rebuilt"
    assert res.source_rows == 0
    assert not any(sql.startswith("INSERT INTO") for sql, _ in client.executed)
    assert any(sql.startswith(f"ALTER TABLE {phr.PERF_HOURLY_V1_TABLE} DELETE") for sql, _ in client.executed)


def test_resolve_perf_hourly_plan_timeout_reraises_and_errors_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(hs_perf, "is_real_clickhouse_client", lambda _c: True)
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
        hs_perf._resolve_perf_hourly_plan(_ErrClient(_TimeoutErr("timed out")), _SVC, start, end)

    _clear_caches()
    with pytest.raises(_Code159Err):
        hs_perf._resolve_perf_hourly_plan(_ErrClient(_Code159Err("timeout 159")), _SVC, start, end)

    _clear_caches()
    miss_client = _ErrClient(RuntimeError("UNKNOWN_TABLE"))
    assert hs_perf._resolve_perf_hourly_plan(miss_client, _SVC, start, end) is None
    assert hs_perf._resolve_perf_hourly_plan(miss_client, _SVC, start, end) is None
    assert miss_client.calls == 1
    _invalidate_perf_legacy_precheck_cache(_SVC)
    assert hs_perf._resolve_perf_hourly_plan(miss_client, _SVC, start, end) is None
    assert miss_client.calls == 2


def test_perf_hourly_tables_allowlisted() -> None:
    for tbl in (phr.PERF_HOURLY_V1_TABLE, phr.PERF_HOURLY_V1_MARKER_TABLE, phr.PERF_HOURLY_V1_DIRTY_TABLE):
        assert tbl in CLICKHOUSE_HIGH_SCALE_TABLES


def test_delete_batch_rows_marks_perf_hours_dirty(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core.clickhouse import client as ch_client_mod

    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(
        phr,
        "mark_perf_batch_hours_dirty",
        lambda _c, table, bid: calls.append((table, bid)) or [],
    )
    stub = object.__new__(ch_client_mod.ClickHouseClient)
    monkeypatch.setattr(stub, "_delete_batch_from", lambda *_a, **_kw: None)
    monkeypatch.setattr(ch_client_mod, "bump_batch_delete_generation", lambda: None)

    for tbl in (PERFORMANCE_DIMENSIONS_TABLE, PERFORMANCE_DIMENSIONS_V2_TABLE):
        stub.delete_batch_rows(tbl, _BID_1)
    assert calls == [(PERFORMANCE_DIMENSIONS_TABLE, _BID_1), (PERFORMANCE_DIMENSIONS_V2_TABLE, _BID_1)]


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


def _make_perf_dim_row(
    bucket_str: str,
    dimension: str,
    value: str,
    latencies_us: list[float],
    weights: list[float],
    *,
    batch_id: str,
    sem_ver: int,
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
    w_sum = sum(v * w for v, w in zip(latencies_us, weights, strict=True))
    row: dict[str, Any] = {
        "service_id": _SVC,
        "bucket_start": bucket_str,
        "dimension": dimension,
        "value": value,
        "requests": raw_cnt + extra_requests,
        "latency_count": raw_cnt,
        "latency_sum_ms": sum(latencies_us) if latencies_us else None,
        "latency_p50_ms": _pct(0.50),
        "latency_p95_ms": _pct(0.95),
        "latency_p99_ms": _pct(0.99),
        "latency_min_us": min(latencies_us) if latencies_us else None,
        "latency_max_us": max(latencies_us) if latencies_us else None,
        "latency_sk_v": sk_v,
        "latency_sk_w": sk_w,
        "semantic_version": sem_ver,
        "batch_id": batch_id,
        "publication_state": "visible",
    }
    if sem_ver >= 3:
        row.update(
            {
                "w_requests": w_cnt + extra_w_requests,
                "w_latency_count": w_cnt,
                "w_latency_sum_ms": w_sum if latencies_us else None,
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


def _seed_chdb(db: Any, *, ea: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    db.query(
        f"SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET enable_analyzer={ea}"
    )
    for tbl in (
        "high_scale_batch_publications",
        "request_facts",
        "performance_minute_dimensions",
        "performance_minute_dimensions_v2",
        "performance_minute_summary",
        "performance_scatter_samples",
        phr.PERF_HOURLY_V1_TABLE,
        phr.PERF_HOURLY_V1_MARKER_TABLE,
        phr.PERF_HOURLY_V1_DIRTY_TABLE,
    ):
        db.query(f"DROP TABLE IF EXISTS {tbl} SYNC")
    _exec_ddl(db, "publication_schema.sql")
    _exec_ddl(db, "request_schema.sql")
    _exec_ddl(db, "performance_schema.sql")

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
            "updated_at": "2026-12-25 10:00:00.000",
        }
        for bid in (_BID_1, _BID_2, _BID_3, _BID_4, _BID_5)
        for dom in ("request", "performance_dimensions")
    ]
    db.query("INSERT INTO high_scale_batch_publications FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in pubs))

    # Sub-minute edge events (outside [10:00, 13:00)) exercising partial edge merging with hourly rollup.
    edge_facts = [
        {
            "service_id": _SVC,
            "event_id": "00000000-0000-4000-8000-000000000301",
            "event_timestamp": "2026-12-25 09:59:30.000",
            "batch_id": _BID_1,
            "publication_state": "visible",
            "line_ordinal": 1,
            "url": "/url/00",
            "country": "US",
            "custom_fields": {"asn": "64500", "elapsed": "950000", "sample_prob": "0.5"},
        },
        {
            "service_id": _SVC,
            "event_id": "00000000-0000-4000-8000-000000000302",
            "event_timestamp": "2026-12-25 13:00:20.000",
            "batch_id": _BID_1,
            "publication_state": "visible",
            "line_ordinal": 2,
            "url": "/url/01",
            "country": "DE",
            "custom_fields": {"asn": "64501", "elapsed": "850000", "sample_prob": "0.5"},
        },
    ]
    db.query("INSERT INTO request_facts FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in edge_facts))

    initial_rows: list[dict[str, Any]] = []
    # 25 URLs and 25 ASNs in sealed hour 10:00 (mixed sem_ver=2 and sem_ver=3) so Stage 1 pruning engages.
    for i in range(25):
        base_us = 1000.0 * (i + 1)
        url = f"/url/{i:02d}"
        asn = str(64500 + i)
        # sem_ver=2 unweighted batch (_BID_1).
        lats_v2 = [base_us + j * 120.0 for j in range(4)]
        ws_v2 = [1.0] * len(lats_v2)
        if i == 0:
            lats_v2.append(900_000.0)
            ws_v2.append(1.0)
        initial_rows.append(
            _make_perf_dim_row("2026-12-25 10:05:00", "url", url, lats_v2, ws_v2, batch_id=_BID_1, sem_ver=2)
        )
        initial_rows.append(
            _make_perf_dim_row("2026-12-25 10:05:00", "asn", asn, lats_v2, ws_v2, batch_id=_BID_1, sem_ver=2)
        )
        # sem_ver=3 weighted fractional batch (_BID_2).
        lats_v3 = [base_us + 500.0 + j * 200.0 for j in range(4)]
        ws_v3 = [2.0, 2.0, 4.0, 2.0]
        initial_rows.append(
            _make_perf_dim_row("2026-12-25 10:25:00", "url", url, lats_v3, ws_v3, batch_id=_BID_2, sem_ver=3)
        )
        initial_rows.append(
            _make_perf_dim_row("2026-12-25 10:25:00", "asn", asn, lats_v3, ws_v3, batch_id=_BID_2, sem_ver=3)
        )

    # Timed=0 row (NULL latency_sum_ms, empty sketch) verifies NULL/empty handling.
    initial_rows.append(
        _make_perf_dim_row(
            "2026-12-25 10:40:00",
            "url",
            "/url/untimed",
            [],
            [],
            batch_id=_BID_2,
            sem_ver=3,
            extra_requests=10,
            extra_w_requests=20.0,
        )
    )
    # Bot dimension row in 10:00.
    initial_rows.append(
        _make_perf_dim_row(
            "2026-12-25 10:45:00", "bot", "GoodBot", [12000.0, 15000.0], [2.0, 2.0], batch_id=_BID_2, sem_ver=3
        )
    )
    # Hour 11:00: initially sealed, then dirtied by _BID_4.
    initial_rows.append(
        _make_perf_dim_row(
            "2026-12-25 11:10:00",
            "url",
            "/url/02",
            [5000.0, 6000.0, 7000.0],
            [2.0, 2.0, 2.0],
            batch_id=_BID_2,
            sem_ver=3,
        )
    )
    initial_rows.append(
        _make_perf_dim_row(
            "2026-12-25 11:10:00", "asn", "64502", [5000.0, 6000.0, 7000.0], [2.0, 2.0, 2.0], batch_id=_BID_2, sem_ver=3
        )
    )
    # Hour 12:00: unbuilt (open).
    initial_rows.append(
        _make_perf_dim_row(
            "2026-12-25 12:05:00",
            "url",
            "/url/03",
            [40000.0, 50000.0, 60000.0],
            [2.0, 2.0, 2.0],
            batch_id=_BID_3,
            sem_ver=3,
        )
    )
    initial_rows.append(
        _make_perf_dim_row(
            "2026-12-25 12:05:00",
            "asn",
            "64503",
            [40000.0, 50000.0, 60000.0],
            [2.0, 2.0, 2.0],
            batch_id=_BID_3,
            sem_ver=3,
        )
    )
    db.query(
        "INSERT INTO performance_minute_dimensions_v2 FORMAT JSONEachRow\n"
        + "\n".join(json.dumps(r) for r in initial_rows)
    )

    late_rows = [
        _make_perf_dim_row(
            "2026-12-25 11:55:00", "url", "/url/02", [750000.0, 800000.0], [4.0, 4.0], batch_id=_BID_4, sem_ver=3
        ),
        _make_perf_dim_row(
            "2026-12-25 11:55:00", "asn", "64502", [750000.0, 800000.0], [4.0, 4.0], batch_id=_BID_4, sem_ver=3
        ),
    ]
    return initial_rows, late_rows


def _svc(client: _ChdbClient) -> HighScaleService:
    return HighScaleService(service_id=_SVC, client=client, cursor_secret=b"secret", request_watermark=None)


def _strip_telemetry(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        k: v
        for k, v in payload.items()
        if k
        not in {
            "section_timings",
            "debug_queries",
            "debug_calls",
            "debug_sqlite",
            "debug_postgres",
            "is_cached",
            "response_cache",
        }
    }


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_perf_hourly_v1_exact_parity_mixed_versions_pruning_dirty_open_edges_and_fail_closed(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
    monkeypatch.setattr(hs_perf, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_: {})

    start_iso = "2026-12-25T09:59:30Z"
    end_iso = "2026-12-25T13:00:30Z"
    start_dt = datetime(2026, 12, 25, 9, 59, 30, tzinfo=UTC)
    end_dt = datetime(2026, 12, 25, 13, 0, 30, tzinfo=UTC)
    seal_now = datetime(2026, 12, 25, 12, 10, tzinfo=UTC)

    with Session() as db:
        _, late_rows = _seed_chdb(db, ea=enable_analyzer)
        build_client = _ChdbClient(db)
        report = phr.backfill_perf_hours(build_client, _SVC, days=2, apply=True, now=seal_now)
        assert sorted(report.rebuilt) == [
            datetime(2026, 12, 25, 10, 0, tzinfo=UTC),
            datetime(2026, 12, 25, 11, 0, tzinfo=UTC),
        ]
        assert datetime(2026, 12, 25, 12, 0, tzinfo=UTC) in report.open_or_unpublished

        # Mark 11:00 dirty and insert late batch; readers must route 11:00 back to minute rows.
        phr.mark_perf_hours_dirty(
            build_client, _SVC, [datetime(2026, 12, 25, 11, 0, tzinfo=UTC)], now=seal_now + timedelta(minutes=2)
        )
        db.query(
            "INSERT INTO performance_minute_dimensions_v2 FORMAT JSONEachRow\n"
            + "\n".join(json.dumps(r) for r in late_rows)
        )

        # Verify every sort mode (avg, p50, p95, p99) has exact parity against minute-only baseline.
        for sort_by in ("avg", "p50", "p95", "p99"):
            _clear_caches()
            monkeypatch.setattr(hs_perf, "_resolve_perf_hourly_plan", lambda *_a, **_kw: None)
            base_client = _ChdbClient(db)
            base_res = performance_aggregates(
                _svc(base_client),
                PerformanceRequest(sort_by=sort_by),
                start_iso,
                end_iso,
                sections={"top_urls", "top_asns"},
            )
            monkeypatch.undo()
            monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
            monkeypatch.setattr(hs_perf, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
            monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_: {})
            _clear_caches()
            hr_client = _ChdbClient(db)
            hr_res = performance_aggregates(
                _svc(hr_client),
                PerformanceRequest(sort_by=sort_by),
                start_iso,
                end_iso,
                sections={"top_urls", "top_asns"},
            )
            assert any(phr.PERF_HOURLY_V1_TABLE in sql and "/* perf:top_dims */" in sql for sql, _ in hr_client.calls)
            assert _strip_telemetry(hr_res.model_dump(mode="json")) == _strip_telemetry(
                base_res.model_dump(mode="json")
            )

        # Single-section readers (_projection_percentile_rows) also use hourly table with exact parity.
        for sec in ("top_urls", "top_asns"):
            _clear_caches()
            monkeypatch.setattr(hs_perf, "_resolve_perf_hourly_plan", lambda *_a, **_kw: None)
            base_single = performance_aggregates(
                _svc(_ChdbClient(db)),
                PerformanceRequest(sort_by="p95"),
                start_iso,
                end_iso,
                sections={sec},
            )
            monkeypatch.undo()
            monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
            monkeypatch.setattr(hs_perf, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
            monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_: {})
            _clear_caches()
            hr_single_client = _ChdbClient(db)
            hr_single = performance_aggregates(
                _svc(hr_single_client),
                PerformanceRequest(sort_by="p95"),
                start_iso,
                end_iso,
                sections={sec},
            )
            assert any(
                phr.PERF_HOURLY_V1_TABLE in sql and f"/* perf:{sec} */" in sql for sql, _ in hr_single_client.calls
            )
            assert _strip_telemetry(hr_single.model_dump(mode="json")) == _strip_telemetry(
                base_single.model_dump(mode="json")
            )

        # Gap inside sealed hour 10:00 excludes 10:00 from clean_pairs.
        _clear_caches()
        gap_plan = hs_perf._resolve_perf_hourly_plan(
            _ChdbClient(db),
            _SVC,
            start_dt,
            end_dt,
            ((datetime(2026, 12, 25, 10, 15, tzinfo=UTC), datetime(2026, 12, 25, 10, 16, tzinfo=UTC)),),
        )
        assert gap_plan is None

        # Fully sealed aligned hour [10:00, 11:00) scans ONLY performance_hourly_dimensions_v1 and skips legacy_precheck.
        _clear_caches()
        pure_client = _ChdbClient(db)
        pure_res = performance_aggregates(
            _svc(pure_client),
            PerformanceRequest(sort_by="p99"),
            "2026-12-25T10:00:00Z",
            "2026-12-25T11:00:00Z",
            sections={"top_urls", "top_asns"},
        )
        assert not any("/* perf:legacy_precheck */" in sql for sql, _ in pure_client.calls)
        top_dims_sqls = [sql for sql, _ in pure_client.calls if "/* perf:top_dims" in sql]
        assert len(top_dims_sqls) == 2
        assert all(phr.PERF_HOURLY_V1_TABLE in sql for sql in top_dims_sqls)
        assert all("performance_minute_dimensions" not in sql for sql in top_dims_sqls)
        assert len(pure_res.top_urls) == 20
        assert len(pure_res.top_asns) == 20
        assert all(r.url != "/url/untimed" for r in pure_res.top_urls)
        # /url/00 has 5 v2 rows (1.0 each) + 4 v3 rows (2+2+4+2 = 10.0) = 15 total weighted requests.
        url00 = next(r for r in pure_res.top_urls if r.url == "/url/00")
        assert url00.requests == 15

        # Rolling deploy safety: dropping hourly tables fails closed to performance_minute_dimensions_v2.
        monkeypatch.setattr(hs_perf, "_resolve_perf_hourly_plan", lambda *_a, **_kw: None)
        _clear_caches()
        expected_after_drop = performance_aggregates(
            _svc(_ChdbClient(db)),
            PerformanceRequest(sort_by="p95"),
            start_iso,
            end_iso,
            sections={"top_urls", "top_asns"},
        )
        monkeypatch.undo()
        monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
        monkeypatch.setattr(hs_perf, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
        monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_: {})
        for tbl in (
            phr.PERF_HOURLY_V1_TABLE,
            phr.PERF_HOURLY_V1_MARKER_TABLE,
            phr.PERF_HOURLY_V1_DIRTY_TABLE,
        ):
            db.query(f"DROP TABLE IF EXISTS {tbl} SYNC")
        _clear_caches()
        fc_res = performance_aggregates(
            _svc(_ChdbClient(db)),
            PerformanceRequest(sort_by="p95"),
            start_iso,
            end_iso,
            sections={"top_urls", "top_asns"},
        )
        assert _strip_telemetry(fc_res.model_dump(mode="json")) == _strip_telemetry(
            expected_after_drop.model_dump(mode="json")
        )
