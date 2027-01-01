"""Parity, EXPLAIN, and scan-reduction tests for R36 candidate hour discovery and fused boundary totals."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from backend.core.clickhouse.constants import SESSION_GAP_BUCKETS_TABLE
from backend.high_scale import cmcd_session_hourly_rollup as csh
from backend.high_scale import hourly_rollup as hr
from backend.high_scale import origin_hourly_rollup as ohr
from backend.high_scale import performance_hourly_rollup as phr
from backend.high_scale import session_settled_rollup, sessions
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from tests.high_scale.test_r14_sessions_suffix_and_joins import (
    _SERVICE_ID,
    _bind_params,
    _clear_caches,
    _isolated_chdb,
    _sql_literal,
)
from tests.high_scale.test_r31_sessions_boundary import _old_window_boundary_total_sessions
from tests.high_scale.test_session_rollup import _seed_batch

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SVC = "svc-r36"


class _StatsChdbClient:
    def __init__(self, db: Any) -> None:
        self._db = db
        self.calls: list[tuple[str, dict[str, Any], dict[str, str] | None]] = []
        self.rows_read = 0
        self.bytes_read = 0

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        bound = dict(params or {})
        st = dict(settings) if settings is not None else None
        self.calls.append((sql, bound, st))
        rendered = _bind_params(sql, bound)
        if st:
            opts = ", ".join(f"{k}={v!r}" if not str(v).isdigit() else f"{k}={v}" for k, v in st.items())
            rendered = f"{rendered} SETTINGS {opts}"
        raw = self._db.query(rendered, "JSON")
        text = raw.bytes().decode("utf-8").strip() if raw is not None else ""
        if not text:
            return []
        payload = json.loads(text)
        stats = payload.get("statistics") or {}
        self.rows_read += int(stats.get("rows_read") or 0)
        self.bytes_read += int(stats.get("bytes_read") or 0)
        return list(payload.get("data") or [])

    def explain_indexes(self, sql: str, params: dict[str, Any] | None = None) -> str:
        rendered = _bind_params(sql, dict(params or {}))
        return self._db.query(f"EXPLAIN indexes=1 {rendered}", "TabSeparatedRaw").bytes().decode("utf-8")

    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
        if not rows:
            return 0
        col_sql = ", ".join(columns)
        vals_sql = ", ".join("(" + ", ".join(_sql_literal(v) for v in row) + ")" for row in rows)
        self._db.query(f"INSERT INTO {table} ({col_sql}) VALUES {vals_sql}")
        return len(rows)


def _reference_distinct_hours(db: Any, table: str, service_id: str, start: datetime, end: datetime) -> list[datetime]:
    s_ts = int(start.timestamp())
    e_ts = int(end.timestamp())
    raw = db.query(
        f"SELECT DISTINCT toStartOfHour(bucket_start) AS hour FROM {table} "
        f"WHERE service_id='{service_id}' "
        f"AND bucket_start >= toDateTime({s_ts}, 'UTC') "
        f"AND bucket_start < toDateTime({e_ts}, 'UTC') "
        "ORDER BY hour DESC",
        "JSONEachRow",
    )
    text = raw.bytes().decode("utf-8").strip()
    if not text:
        return []
    out: list[datetime] = []
    for line in text.splitlines():
        val = json.loads(line)["hour"]
        dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        out.append(dt.replace(minute=0, second=0, microsecond=0))
    return out


def _reference_rows_read(db: Any, table: str, service_id: str, start: datetime, end: datetime) -> int:
    s_ts = int(start.timestamp())
    e_ts = int(end.timestamp())
    payload = json.loads(
        db.query(
            f"SELECT DISTINCT toStartOfHour(bucket_start) AS hour FROM {table} "
            f"WHERE service_id='{service_id}' "
            f"AND bucket_start >= toDateTime({s_ts}, 'UTC') "
            f"AND bucket_start < toDateTime({e_ts}, 'UTC') "
            "ORDER BY hour DESC",
            "JSON",
        )
        .bytes()
        .decode("utf-8")
    )
    return int(payload["statistics"]["rows_read"])


def _init_rollup_tables(db: Any) -> None:
    for fname in ("cmcd_rollup_schema.sql", "performance_schema.sql", "origin_schema.sql"):
        sql = prepare_schema_sql((_SQL_ROOT / fname).read_text("utf-8"), replicated=False)
        for stmt in sql.split(";"):
            stmt = stmt.strip()
            if stmt:
                db.query(stmt)


def test_candidate_hour_discovery_parity_explain_and_scan_reduction(monkeypatch: pytest.MonkeyPatch) -> None:
    import chdb

    db = chdb.session.Session()
    _init_rollup_tables(db)
    now = datetime(2026, 12, 30, 14, 30, tzinfo=UTC)
    d_old = datetime(2026, 12, 27, 0, 0, tzinfo=UTC)
    d_mid = datetime(2026, 12, 28, 0, 0, tzinfo=UTC)
    d_full = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
    d_now = datetime(2026, 12, 30, 0, 0, tzinfo=UTC)
    start = hr._hour_utc(now - timedelta(days=3))
    end = hr._hour_utc(now) + timedelta(hours=1)

    # Dense CMCD data across 2 parts on d_full (10 hours x 100K rows/hr) plus mid-day boundary & pending rows.
    for part in range(2):
        db.query(
            "INSERT INTO cmcd_session_minute (service_id, bucket_start, sid_h, cid, country, asn, sf, st, semantic_version, batch_id, publication_state) "
            f"SELECT '{_SVC}', toDateTime({int(d_full.timestamp())}, 'UTC') + toIntervalSecond(number % 36000), "
            f"number + {part * 1000000}, 'c', 'US', 13335, 'h', 'v', 2, generateUUIDv4(), 'visible' FROM numbers(500000)"
        )
    # Include an hour just before start (excluded), mid-day hour on d_old, pending row on d_mid, and another service.
    db.query(
        "INSERT INTO cmcd_session_minute (service_id, bucket_start, sid_h, cid, country, asn, sf, st, semantic_version, batch_id, publication_state) VALUES "
        f"('{_SVC}', toDateTime({int((start - timedelta(hours=1)).timestamp())}, 'UTC'), 1, 'c', 'US', 1, 'h', 'v', 2, generateUUIDv4(), 'visible'), "
        f"('{_SVC}', toDateTime({int((d_old + timedelta(hours=16, minutes=10)).timestamp())}, 'UTC'), 2, 'c', 'US', 1, 'h', 'v', 2, generateUUIDv4(), 'visible'), "
        f"('{_SVC}', toDateTime({int((d_mid + timedelta(hours=5, minutes=20)).timestamp())}, 'UTC'), 3, 'c', 'US', 1, 'h', 'v', 2, generateUUIDv4(), 'pending'), "
        f"('other', toDateTime({int((d_now + timedelta(hours=2)).timestamp())}, 'UTC'), 4, 'c', 'US', 1, 'h', 'v', 2, generateUUIDv4(), 'visible')"
    )

    # Dense perf_v2 data (url/asn/bot) on d_full plus single-dimension hours & a bot-only day.
    for dim in ("url", "asn", "bot"):
        db.query(
            "INSERT INTO performance_minute_dimensions_v2 (service_id, bucket_start, dimension, value, requests, latency_count, latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state) "
            f"SELECT '{_SVC}', toDateTime({int(d_full.timestamp())}, 'UTC') + toIntervalSecond(number % 36000), "
            f"'{dim}', concat('v', toString(number % 200)), 1, 1, [], [], 3, generateUUIDv4(), 'visible' FROM numbers(400000)"
        )
    # Complete all 24 hours of d_full for 'url' so 'asn' and 'bot' skip d_full completely.
    for h in range(10, 24):
        db.query(
            "INSERT INTO performance_minute_dimensions_v2 (service_id, bucket_start, dimension, value, requests, latency_count, latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state) VALUES "
            f"('{_SVC}', toDateTime({int((d_full + timedelta(hours=h, minutes=5)).timestamp())}, 'UTC'), 'url', '/fill', 1, 1, [], [], 3, generateUUIDv4(), 'visible')"
        )
    db.query(
        "INSERT INTO performance_minute_dimensions_v2 (service_id, bucket_start, dimension, value, requests, latency_count, latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state) VALUES "
        f"('{_SVC}', toDateTime({int((d_old + timedelta(hours=15, minutes=1)).timestamp())}, 'UTC'), 'asn', '13335', 1, 1, [], [], 3, generateUUIDv4(), 'visible'), "
        f"('{_SVC}', toDateTime({int((d_mid + timedelta(hours=3, minutes=2)).timestamp())}, 'UTC'), 'bot', 'mybot', 1, 1, [], [], 3, generateUUIDv4(), 'visible'), "
        f"('{_SVC}', toDateTime({int((d_now + timedelta(hours=14, minutes=5)).timestamp())}, 'UTC'), 'url', '/edge', 1, 1, [], [], 3, generateUUIDv4(), 'pending'), "
        f"('other', toDateTime({int((d_now + timedelta(hours=1)).timestamp())}, 'UTC'), 'url', '/other', 1, 1, [], [], 3, generateUUIDv4(), 'visible')"
    )
    # perf v1 includes a custom dimension outside ('url', 'asn', 'bot') which v1 must still discover.
    db.query(
        "INSERT INTO performance_minute_dimensions (service_id, bucket_start, dimension, value, requests, latency_count, latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state) VALUES "
        f"('{_SVC}', toDateTime({int((d_mid + timedelta(hours=7)).timestamp())}, 'UTC'), 'custom_dim', 'x', 1, 1, [], [], 3, generateUUIDv4(), 'visible'), "
        f"('{_SVC}', toDateTime({int((d_now + timedelta(hours=14)).timestamp())}, 'UTC'), 'url', '/now', 1, 1, [], [], 3, generateUUIDv4(), 'visible')"
    )

    # Dense origin_minute_dimensions data across 10 hours + sparse single-dim hours.
    db.query(
        "INSERT INTO origin_minute_dimensions (service_id, bucket_start, dimension, value, requests, origin_5xx, origin_bytes, latency_count, latency_sk_v, latency_sk_w, batch_id, publication_state, semantic_version) "
        f"SELECT '{_SVC}', toDateTime({int(d_full.timestamp())}, 'UTC') + toIntervalSecond(number % 36000), "
        "'url', concat('/u', toString(number % 200)), 1, 0, 100, 1, [], [], generateUUIDv4(), 'visible', 3 FROM numbers(500000)"
    )
    db.query(
        "INSERT INTO origin_minute_dimensions (service_id, bucket_start, dimension, value, requests, origin_5xx, origin_bytes, latency_count, latency_sk_v, latency_sk_w, batch_id, publication_state, semantic_version) VALUES "
        f"('{_SVC}', toDateTime({int((d_mid + timedelta(hours=8)).timestamp())}, 'UTC'), 'oip', '192.0.2.1', 1, 0, 0, 1, [], [], generateUUIDv4(), 'pending', 3), "
        f"('{_SVC}', toDateTime({int((d_now + timedelta(hours=14)).timestamp())}, 'UTC'), 'status', '200', 1, 0, 0, 0, [], [], generateUUIDv4(), 'visible', 3)"
    )

    client = _StatsChdbClient(db)
    for analyzer in (0, 1):
        db.query(f"SET enable_analyzer = {analyzer}")

        # 1. CMCD session minute
        client.calls.clear()
        client.rows_read = 0
        got_cmcd = csh.list_candidate_cmcd_session_hours(client, _SVC, days=3, now=now)
        exp_cmcd = _reference_distinct_hours(db, "cmcd_session_minute", _SVC, start, end)
        assert got_cmcd == exp_cmcd, (analyzer, got_cmcd, exp_cmcd)
        old_cmcd_rows = _reference_rows_read(db, "cmcd_session_minute", _SVC, start, end)
        assert client.rows_read < old_cmcd_rows // 3, (analyzer, client.rows_read, old_cmcd_rows)
        assert all("SELECT DISTINCT toStartOfHour" not in sql for sql, _, _ in client.calls)
        assert all(st and st["max_threads"] == "1" and st["max_block_size"] == "8192" for _, _, st in client.calls)
        sample_cmcd = (
            f"SELECT toUInt32(1) AS h FROM cmcd_session_minute WHERE service_id={{service_id:String}} "
            f"AND bucket_start >= toDateTime({int(d_full.timestamp())}, 'UTC') "
            f"AND bucket_start < toDateTime({int((d_full + timedelta(hours=1)).timestamp())}, 'UTC') LIMIT 1"
        )
        cmcd_plan = client.explain_indexes(sample_cmcd, {"service_id": _SVC})
        assert "Search Algorithm: binary search" in cmcd_plan
        assert "generic exclusion search" not in cmcd_plan

        # 2. Performance v2
        monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "1")
        client.calls.clear()
        client.rows_read = 0
        got_perf_v2 = phr.list_candidate_perf_hours(client, _SVC, days=3, now=now)
        exp_perf_v2 = _reference_distinct_hours(db, "performance_minute_dimensions_v2", _SVC, start, end)
        assert got_perf_v2 == exp_perf_v2, (analyzer, got_perf_v2, exp_perf_v2)
        old_perf_rows = _reference_rows_read(db, "performance_minute_dimensions_v2", _SVC, start, end)
        assert client.rows_read < old_perf_rows // 4, (analyzer, client.rows_read, old_perf_rows)
        # d_full has all 24 hours in 'url', so 'asn' and 'bot' passes must not probe d_full.
        d_full_day_marker = f"toUInt32({int(d_full.timestamp())}) AS hour_epoch"
        assert not any(p.get("dimension") in ("asn", "bot") and d_full_day_marker in sql for sql, p, _ in client.calls)
        sample_perf_v2 = (
            "SELECT toUInt32(1) AS h FROM performance_minute_dimensions_v2 "
            "WHERE service_id={service_id:String} AND dimension={dimension:String} "
            f"AND bucket_start >= toDateTime({int(d_full.timestamp())}, 'UTC') "
            f"AND bucket_start < toDateTime({int((d_full + timedelta(hours=1)).timestamp())}, 'UTC') LIMIT 1"
        )
        perf_v2_plan = client.explain_indexes(sample_perf_v2, {"service_id": _SVC, "dimension": "url"})
        assert "Search Algorithm: binary search" in perf_v2_plan
        assert "generic exclusion search" not in perf_v2_plan

        # 3. Performance v1 (no dimension predicate -> discovers custom_dim too)
        monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "0")
        client.calls.clear()
        got_perf_v1 = phr.list_candidate_perf_hours(client, _SVC, days=3, now=now)
        exp_perf_v1 = _reference_distinct_hours(db, "performance_minute_dimensions", _SVC, start, end)
        assert got_perf_v1 == exp_perf_v1
        assert d_mid + timedelta(hours=7) in got_perf_v1
        assert all("dimension=" not in sql for sql, _, _ in client.calls)

        # 4. Origin minute dimensions
        client.calls.clear()
        client.rows_read = 0
        got_origin = ohr.list_candidate_origin_hours(client, _SVC, days=3, now=now)
        exp_origin = _reference_distinct_hours(db, "origin_minute_dimensions", _SVC, start, end)
        assert got_origin == exp_origin, (analyzer, got_origin, exp_origin)
        old_origin_rows = _reference_rows_read(db, "origin_minute_dimensions", _SVC, start, end)
        assert client.rows_read < old_origin_rows // 3, (analyzer, client.rows_read, old_origin_rows)
        sample_origin = (
            "SELECT toUInt32(1) AS h FROM origin_minute_dimensions WHERE service_id={service_id:String} "
            f"AND bucket_start >= toDateTime({int(d_full.timestamp())}, 'UTC') "
            f"AND bucket_start < toDateTime({int((d_full + timedelta(hours=1)).timestamp())}, 'UTC') LIMIT 1"
        )
        origin_plan = client.explain_indexes(sample_origin, {"service_id": _SVC})
        assert "Search Algorithm: binary search" in origin_plan
        assert "generic exclusion search" not in origin_plan


def test_boundary_totals_fuses_shared_live_buckets_with_exact_parity() -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    base = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)

    def _slot(i: int) -> datetime:
        return base + timedelta(minutes=30 * i)

    with _isolated_chdb() as (db, _):
        # Seed settled slots 0 and 3, plus 14 contiguous live slots 1..2 and 4..17 (and clipped trailing slot 18).
        rows: list[dict[str, Any]] = [
            {"ts": _slot(0) + timedelta(minutes=29, seconds=59), "client_ip": "198.51.100.1", "ja4": "s0l1"},
            {"ts": _slot(1) + timedelta(minutes=1), "client_ip": "198.51.100.1", "ja4": "s0l1"},
            {
                "ts": _slot(1) + timedelta(minutes=29, seconds=59, milliseconds=1),
                "client_ip": "198.51.100.2",
                "ja4": "tie1800",
            },
            {
                "ts": _slot(2) + timedelta(minutes=29, seconds=59, milliseconds=999),
                "client_ip": "198.51.100.2",
                "ja4": "tie1800",
            },
            {
                "ts": _slot(1) + timedelta(minutes=29, seconds=58, milliseconds=999),
                "client_ip": "198.51.100.3",
                "ja4": "tie1801",
            },
            {
                "ts": _slot(2) + timedelta(minutes=29, seconds=59, milliseconds=0),
                "client_ip": "198.51.100.3",
                "ja4": "tie1801",
            },
            {"ts": _slot(1) + timedelta(minutes=10), "client_ip": None, "ja4": ""},
            {"ts": _slot(2) + timedelta(minutes=10), "client_ip": None, "ja4": ""},
            {"ts": _slot(1) + timedelta(minutes=11), "client_ip": "::", "ja4": ""},
            {"ts": _slot(2) + timedelta(minutes=11), "client_ip": "::", "ja4": ""},
            {"ts": _slot(2) + timedelta(minutes=28), "client_ip": "198.51.100.4", "ja4": "l2s3"},
            {"ts": _slot(3) + timedelta(minutes=1), "client_ip": "198.51.100.4", "ja4": "l2s3"},
        ]
        # 14 contiguous live slots 4..17 plus clipped trailing slot 18 (within _BOUNDARY_FUSED_MAX_LIVE_SLOTS=64).
        for i in range(4, 18):
            rows.append({"ts": _slot(i) + timedelta(minutes=10), "client_ip": "2001:db8::99", "ja4": "chain"})
            rows.append({"ts": _slot(i) + timedelta(minutes=15), "client_ip": f"198.51.100.{50 + i}", "ja4": "uniq"})
        rows.append({"ts": _slot(18) + timedelta(minutes=2), "client_ip": "2001:db8::99", "ja4": "chain"})
        rows.append({"ts": _slot(18) + timedelta(minutes=20), "client_ip": "198.51.100.200", "ja4": "after_clip"})
        _seed_batch(db, _SERVICE_ID, "r36-seed", rows)

        client = _StatsChdbClient(db)
        from backend.high_scale.archive.manifests import ServingWatermark
        from backend.high_scale.ingest_controller.service import HighScaleService

        svc = HighScaleService(
            service_id=_SERVICE_ID,
            client=client,  # type: ignore[arg-type]
            cursor_secret=b"test-secret",
            request_watermark=ServingWatermark(
                service_id=_SERVICE_ID,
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
        m0 = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, _slot(0), now=now)
        m2 = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, _slot(2), now=now)
        m3 = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, _slot(3), now=now)
        assert m0.status == "compacted" and m2.status == "compacted" and m3.status == "compacted"
        joins = session_settled_rollup.read_settled_session_bucket_joins(client, _SERVICE_ID, _slot(0), _slot(4)) or {}
        assert (int(_slot(0).timestamp()), m0.generation, 0) in joins
        assert (int(_slot(2).timestamp()), m2.generation, 0) in joins
        assert (int(_slot(3).timestamp()), m3.generation, m2.generation) in joins

        trail_end = _slot(18) + timedelta(minutes=10)
        cases = {
            # Single live bucket between two settled slots whose row counts are in joins_map -> LEFT JOIN path, 1 live scan.
            "settled_live_settled_left_join": (
                (
                    sessions._SessionSlot(_slot(0), _slot(1), "settled", generation=m0.generation),
                    sessions._SessionSlot(_slot(1), _slot(2), "live"),
                    sessions._SessionSlot(_slot(2), _slot(3), "settled", generation=m2.generation),
                ),
                joins,
                1,
            ),
            # Single live bucket between two settled slots missing joins_map -> GROUP BY path, 1 live scan.
            "settled_live_settled_groupby": (
                (
                    sessions._SessionSlot(_slot(0), _slot(1), "settled", generation=m0.generation),
                    sessions._SessionSlot(_slot(1), _slot(2), "live"),
                    sessions._SessionSlot(_slot(2), _slot(3), "settled", generation=m2.generation),
                ),
                {},
                1,
            ),
            # Two adjacent live buckets between settled slots -> 1 live scan across all 3 edges.
            "settled_live_live_settled": (
                (
                    sessions._SessionSlot(_slot(0), _slot(1), "settled", generation=m0.generation),
                    sessions._SessionSlot(_slot(1), _slot(2), "live"),
                    sessions._SessionSlot(_slot(2), _slot(3), "live"),
                    sessions._SessionSlot(_slot(3), _slot(4), "settled", generation=m3.generation),
                ),
                joins,
                1,
            ),
            # 14 contiguous live slots + clipped trailing partial edge -> 1 fused live scan (chunk cap 64).
            "long_live_chain_with_clip": (
                (
                    sessions._SessionSlot(_slot(3), _slot(4), "settled", generation=m3.generation),
                    *(sessions._SessionSlot(_slot(i), _slot(i + 1), "live") for i in range(4, 18)),
                    sessions._SessionSlot(_slot(18), trail_end, "raw"),
                ),
                joins,
                1,
            ),
        }

        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                for name, (case_slots, case_joins, max_live_scans) in cases.items():
                    _clear_caches()
                    expected = _old_window_boundary_total_sessions(
                        svc,
                        case_slots,
                        case_joins,
                        table="request_facts_v2",
                        req_ts_sql="event_timestamp",
                        is_real_ch=True,
                    )
                    _clear_caches()
                    client.calls.clear()
                    got = sessions._compute_boundary_total_sessions(
                        svc,
                        case_slots,
                        case_joins,
                        table="request_facts_v2",
                        req_ts_sql="event_timestamp",
                        is_real_ch=True,
                    )
                    assert got == expected, (name, analyzer, nulls, got, expected)
                    bt_calls = [(sql, st) for sql, _p, st in client.calls if "/* sessions:boundary_totals */" in sql]
                    live_scans = sum(sql.count(f"FROM {SESSION_GAP_BUCKETS_TABLE} ") for sql, _st in bt_calls)
                    assert live_scans == max_live_scans, (name, analyzer, nulls, live_scans, max_live_scans)
                    for sql, st in bt_calls:
                        if f"FROM {SESSION_GAP_BUCKETS_TABLE} " in sql:
                            assert st == {"optimize_aggregation_in_order": "1"}


def test_boundary_totals_fuses_24h_live_run_with_chunked_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    from uuid import uuid4

    from backend.core.clickhouse.client import _PUB_FENCE_MAX_IDS, ClickHouseClient, PendingBatchSnapshot
    from backend.high_scale.archive.manifests import ServingWatermark
    from backend.high_scale.ingest_controller.service import HighScaleService

    assert sessions._BOUNDARY_FUSED_MAX_LIVE_SLOTS == 64
    base = datetime(2026, 12, 24, 0, 0, tzinfo=UTC)

    def _slot(i: int) -> datetime:
        return base + timedelta(minutes=30 * i)

    with _isolated_chdb() as (db, _):
        rows: list[dict[str, Any]] = []
        for i in range(66):
            rows.append({"ts": _slot(i) + timedelta(minutes=10), "client_ip": "2001:db8::99", "ja4": "chain"})
            rows.append({"ts": _slot(i) + timedelta(minutes=15), "client_ip": f"198.51.100.{i}", "ja4": "uniq"})
        # Exact 1800s continuation vs 1801s break across chunk boundary slot 11->12.
        rows.append(
            {
                "ts": _slot(11) + timedelta(minutes=29, seconds=59, milliseconds=1),
                "client_ip": "198.51.100.200",
                "ja4": "tie1800",
            }
        )
        rows.append(
            {
                "ts": _slot(12) + timedelta(minutes=29, seconds=59, milliseconds=999),
                "client_ip": "198.51.100.200",
                "ja4": "tie1800",
            }
        )
        rows.append(
            {
                "ts": _slot(11) + timedelta(minutes=29, seconds=58, milliseconds=999),
                "client_ip": "198.51.100.201",
                "ja4": "tie1801",
            }
        )
        rows.append(
            {
                "ts": _slot(12) + timedelta(minutes=29, seconds=59, milliseconds=0),
                "client_ip": "198.51.100.201",
                "ja4": "tie1801",
            }
        )
        rows.append({"ts": _slot(0) + timedelta(minutes=2), "client_ip": "198.51.100.210", "ja4": "before_clip"})
        rows.append({"ts": _slot(48) + timedelta(minutes=25), "client_ip": "198.51.100.211", "ja4": "after_clip"})
        _seed_batch(db, _SERVICE_ID, "r67-24h", rows)

        client = _StatsChdbClient(db)
        svc = HighScaleService(
            service_id=_SERVICE_ID,
            client=client,  # type: ignore[arg-type]
            cursor_secret=b"test-secret",
            request_watermark=ServingWatermark(
                service_id=_SERVICE_ID,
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
        fake_ch = object.__new__(ClickHouseClient)
        fake_ch._replicated_profile = lambda: False  # type: ignore[method-assign]
        fake_ch._publication_table_replicated = lambda: False  # type: ignore[method-assign]
        pending_ids = tuple(str(uuid4()) for _ in range(_PUB_FENCE_MAX_IDS))
        fake_ch._get_pending_batches = lambda _sid: PendingBatchSnapshot(  # type: ignore[method-assign]
            taken_at=base,
            by_domain={"session_gap_buckets": pending_ids},
        )

        cases = {
            "aligned_24h_48_live": (tuple(sessions._SessionSlot(_slot(i), _slot(i + 1), "live") for i in range(48)), 1),
            "unaligned_24h_49_live": (
                (
                    sessions._SessionSlot(_slot(0) + timedelta(minutes=10), _slot(1), "raw"),
                    *(sessions._SessionSlot(_slot(i), _slot(i + 1), "live") for i in range(1, 48)),
                    sessions._SessionSlot(_slot(48), _slot(48) + timedelta(minutes=10), "raw"),
                ),
                1,
            ),
            "over_cap_66_live": (tuple(sessions._SessionSlot(_slot(i), _slot(i + 1), "live") for i in range(66)), 2),
        }

        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                for name, (case_slots, expected_queries) in cases.items():
                    monkeypatch.setattr(sessions, "_BOUNDARY_FUSED_MAX_LIVE_SLOTS", 12)
                    _clear_caches()
                    client.calls.clear()
                    chunked_total = sessions._compute_boundary_total_sessions(
                        svc, case_slots, {}, table="request_facts_v2", req_ts_sql="event_timestamp", is_real_ch=True
                    )
                    chunked_bt = [sql for sql, _p, _st in client.calls if "/* sessions:boundary_totals */" in sql]
                    assert len(chunked_bt) > 1

                    monkeypatch.setattr(sessions, "_BOUNDARY_FUSED_MAX_LIVE_SLOTS", 64)
                    _clear_caches()
                    client.calls.clear()
                    fused_total = sessions._compute_boundary_total_sessions(
                        svc, case_slots, {}, table="request_facts_v2", req_ts_sql="event_timestamp", is_real_ch=True
                    )
                    bt_calls = [(sql, p, st) for sql, p, st in client.calls if "/* sessions:boundary_totals */" in sql]
                    assert fused_total == chunked_total, (name, analyzer, nulls, fused_total, chunked_total)
                    assert len(bt_calls) == expected_queries, (name, analyzer, nulls, len(bt_calls), expected_queries)
                    for sql, params, st in bt_calls:
                        assert st == {"optimize_aggregation_in_order": "1"}
                        rewritten = fake_ch.rewrite_publication_fence(sql, params, rewrite_cf=False)
                        assert len(sql.encode("utf-8")) < 16_384
                        assert len(rewritten.encode("utf-8")) < 32_768
