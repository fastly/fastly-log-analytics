"""chDB tests for scoped legacy (semantic_version < 2) fallback merged with v2 origin projections."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal
from uuid import uuid4

import pytest

from backend.high_scale._common import pk_range_or_expr
from backend.high_scale.archive.clickhouse_batch import _extract_custom_fields, prepare_schema_sql
from backend.high_scale.capture import capture_masks
from backend.high_scale.origin import (
    ORIGIN_SEMANTIC_VERSION,
    _origin_memo,
    build_origin_projection_rows,
    origin_aggregates,
)
from backend.models.analytics import OriginAggregatesRequest
from tests.high_scale._ch_test_helpers import EmbeddedInsightClient, make_ch_test_service

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_ALL_SECTIONS = {
    "summary",
    "timeseries",
    "slow_urls",
    "status_codes",
    "path_breakdown",
    "pop_latency",
    "ip_health",
}


def _sql_lit(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
    return str(value)


def _ch_map(mapping: dict[str, str]) -> str:
    return "map(" + ", ".join(f"{_sql_lit(k)}, {_sql_lit(v)}" for k, v in mapping.items()) + ")"


def _ch_array(values: list[Any], elem_type: str) -> str:
    return f"CAST([{', '.join(str(v) for v in values)}], 'Array({elem_type})')"


def _strip_timing(payload: dict[str, Any]) -> dict[str, Any]:
    out = {
        k: v for k, v in payload.items() if k not in ("section_timings", "is_cached", "_is_cached", "_response_cache")
    }
    if "status_codes" in out and isinstance(out["status_codes"], dict) and "rows" in out["status_codes"]:
        out["status_codes"] = {
            **out["status_codes"],
            "rows": sorted(out["status_codes"]["rows"], key=lambda r: (-r["count"], r["status"])),
        }
    return out


class _RecordingClient(EmbeddedInsightClient):
    def __init__(self, db: Any, *, real_ch: bool = False) -> None:
        super().__init__(db)
        self.calls: list[str] = []
        if real_ch:
            self._http = SimpleNamespace(_transport=object())

    def execute(self, sql: str, params: dict[str, Any], *, settings: Any = None) -> list[dict[str, Any]]:
        self.calls.append(sql)
        return super().execute(sql, params, settings=settings)


_ORIGIN_TEST_VIEWS = ("request_insight_hourly_v2_effective",)
_ORIGIN_TEST_TABLES = (
    "high_scale_batch_publications",
    "request_facts",
    "request_aggregates",
    "request_aggregates_v2",
    "request_aggregates_1h_v2",
    "request_aggregates_1h_v2_marker",
    "request_aggregates_1h_v2_dirty",
    "request_insight_hourly_v2",
    "request_insight_hourly_v2_repair",
    "request_insight_hourly_v2_repair_marker",
    "origin_minute_summary",
    "origin_minute_dimensions",
)


def _drop_db_objects(db: Any) -> None:
    for view in _ORIGIN_TEST_VIEWS:
        db.query(f"DROP VIEW IF EXISTS {view}")
    for table in _ORIGIN_TEST_TABLES:
        db.query(f"DROP TABLE IF EXISTS {table}")


def _close_db(db: Any) -> None:
    try:
        _drop_db_objects(db)
    finally:
        db.close()


def _init_db(tmp_path: Path, service_id: str) -> Any:
    del tmp_path, service_id
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session()
    _drop_db_objects(db)
    db.query("SET session_timezone='UTC', date_time_input_format='best_effort'")
    for fname in ("publication_schema.sql", "request_schema.sql", "origin_schema.sql"):
        ddl = prepare_schema_sql((SQL_ROOT / fname).read_text("utf-8"), replicated=False)
        for stmt in ddl.split(";"):
            lines = [line for line in stmt.splitlines() if not line.lstrip().startswith("--")]
            cleaned = "\n".join(lines).strip()
            if cleaned:
                db.query(cleaned)
    return db


def _seed_dataset(
    db: Any,
    service_id: str,
    rows: list[dict[str, Any]],
    *,
    legacy_summary_minutes: set[datetime],
    legacy_dim_minutes: set[datetime],
    poison_facts_rows: list[dict[str, Any]] | None = None,
) -> None:
    batch_id = str(uuid4())
    for domain in ("request", "origin_summary", "origin_dimensions"):
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES ("
            f"{_sql_lit(batch_id)}, {_sql_lit(service_id)}, {_sql_lit(domain)}, "
            "'g1', 'dig', 1, 1, 1, 'visible', 1, now64(3))"
        )
    all_facts = list(rows) + list(poison_facts_rows or [])
    fact_values = []
    for idx, row in enumerate(all_facts):
        mask = row.get("_capture_mask")
        if mask is None:
            mask, _ = capture_masks(row)
        cf = _extract_custom_fields(row, masks=(mask, 0))
        ts_str = row["timestamp"].replace("T", " ").replace("Z", "").replace("+00:00", "")
        fact_values.append(
            f"({_sql_lit(service_id)}, {_sql_lit(str(uuid4()))}, "
            f"toDateTime64({_sql_lit(ts_str)}, 3, 'UTC'), toDateTime64({_sql_lit(ts_str)}, 3, 'UTC'), "
            f"'obj', 'v1', {idx}, 't1', {_sql_lit(batch_id)}, 'visible', "
            f"'US', '198.51.100.1', {_sql_lit(row['url'])}, "
            f"CAST({_ch_map(cf)}, 'Map(String, String)'), CAST(map(), 'Map(String, String)'), {mask})"
        )
    if fact_values:
        db.query(
            "INSERT INTO request_facts (service_id, event_id, event_timestamp, ingest_timestamp, "
            "source_object_key, source_object_version, line_ordinal, transform_version, batch_id, "
            "publication_state, country, client_ip, url, custom_fields, cmcd, capture_v1) VALUES "
            + ", ".join(fact_values)
        )

    projection = build_origin_projection_rows(tuple(rows), emit_weighted=True)
    summary_values = []
    for entry in projection.summary_rows:
        bucket = datetime.fromisoformat(entry["bucket_start"]).astimezone(UTC)
        is_legacy = bucket in legacy_summary_minutes
        sem_ver = 1 if is_legacy else entry["semantic_version"]
        misses = 99999 if is_legacy else entry["misses"]
        passes = 88888 if is_legacy else entry["passes"]
        w_misses = 99999.0 if is_legacy else entry["w_misses"]
        w_passes = 88888.0 if is_legacy else entry["w_passes"]
        bucket_str = entry["bucket_start"].replace("T", " ").replace("+00:00", "")
        summary_values.append(
            f"({_sql_lit(service_id)}, toDateTime({_sql_lit(bucket_str)}, 'UTC'), "
            f"{entry['requests']}, {misses}, {passes}, "
            f"{entry['origin_5xx']}, {entry['status_count']}, {entry['origin_bytes']}, "
            f"{entry['latency_count']}, {entry['ttlb_count']}, {entry['overhead_count']}, "
            f"{entry['origin_bytes_count']}, "
            f"{_sql_lit(entry['latency_p50_us'])}, {_sql_lit(entry['latency_p75_us'])}, "
            f"{_sql_lit(entry['latency_p95_us'])}, {_sql_lit(entry['latency_p99_us'])}, "
            f"{_sql_lit(entry['ttlb_p50_us'])}, {_sql_lit(entry['ttlb_p95_us'])}, "
            f"{_sql_lit(entry['cdn_overhead_p50_us'])}, {_sql_lit(entry['origin_bytes_p50'])}, "
            f"{_ch_array(entry['latency_sk_v'], 'Float64')}, {_ch_array(entry['latency_sk_w'], 'UInt32')}, "
            f"{_ch_array(entry['ttlb_sk_v'], 'Float64')}, {_ch_array(entry['ttlb_sk_w'], 'UInt32')}, "
            f"{_ch_array(entry['overhead_sk_v'], 'Float64')}, {_ch_array(entry['overhead_sk_w'], 'UInt32')}, "
            f"{_ch_array(entry['origin_bytes_sk_v'], 'Float64')}, {_ch_array(entry['origin_bytes_sk_w'], 'UInt32')}, "
            f"{_sql_lit(batch_id)}, 'visible', {entry['capture_v1']}, {sem_ver}, "
            f"{entry['w_requests']}, {w_misses}, {w_passes}, "
            f"{entry['w_origin_5xx']}, {entry['w_status_count']}, {entry['w_origin_bytes']}, "
            f"{entry['w_latency_count']}, {entry['w_ttlb_count']}, {entry['w_overhead_count']}, "
            f"{entry['w_origin_bytes_count']}, "
            f"{_ch_array(entry['latency_sk_wf'], 'Float64')}, "
            f"{_ch_array(entry['ttlb_sk_wf'], 'Float64')}, "
            f"{_ch_array(entry['overhead_sk_wf'], 'Float64')}, "
            f"{_ch_array(entry['origin_bytes_sk_wf'], 'Float64')})"
        )
    if summary_values:
        db.query(
            "INSERT INTO origin_minute_summary ("
            "service_id, bucket_start, requests, misses, passes, origin_5xx, status_count, origin_bytes, "
            "latency_count, ttlb_count, overhead_count, origin_bytes_count, "
            "latency_p50_us, latency_p75_us, latency_p95_us, latency_p99_us, "
            "ttlb_p50_us, ttlb_p95_us, cdn_overhead_p50_us, origin_bytes_p50, "
            "latency_sk_v, latency_sk_w, ttlb_sk_v, ttlb_sk_w, "
            "overhead_sk_v, overhead_sk_w, origin_bytes_sk_v, origin_bytes_sk_w, "
            "batch_id, publication_state, capture_v1, semantic_version, "
            "w_requests, w_misses, w_passes, w_origin_5xx, w_status_count, w_origin_bytes, "
            "w_latency_count, w_ttlb_count, w_overhead_count, w_origin_bytes_count, "
            "latency_sk_wf, ttlb_sk_wf, overhead_sk_wf, origin_bytes_sk_wf"
            ") VALUES " + ", ".join(summary_values)
        )

    dim_values = []
    for entry in projection.dimension_rows:
        bucket = datetime.fromisoformat(entry["bucket_start"]).astimezone(UTC)
        is_legacy = bucket in legacy_dim_minutes
        sem_ver = 1 if is_legacy else entry["semantic_version"]
        reqs = 77777 if is_legacy and entry["dimension"] != "_capture" else entry["requests"]
        w_reqs = 77777.0 if is_legacy and entry["dimension"] != "_capture" else entry["w_requests"]
        bucket_str = entry["bucket_start"].replace("T", " ").replace("+00:00", "")
        dim_values.append(
            f"({_sql_lit(service_id)}, toDateTime({_sql_lit(bucket_str)}, 'UTC'), "
            f"{_sql_lit(entry['dimension'])}, {_sql_lit(entry['value'])}, "
            f"{reqs}, {entry['origin_5xx']}, {entry['origin_bytes']}, {entry['latency_count']}, "
            f"{_sql_lit(entry['latency_p50_us'])}, {_sql_lit(entry['latency_p95_us'])}, "
            f"{_sql_lit(entry['latency_p99_us'])}, "
            f"{_ch_array(entry['latency_sk_v'], 'Float64')}, {_ch_array(entry['latency_sk_w'], 'UInt32')}, "
            f"{_sql_lit(batch_id)}, 'visible', {entry['capture_v1']}, {sem_ver}, "
            f"{w_reqs}, {entry['w_origin_5xx']}, {entry['w_origin_bytes']}, {entry['w_latency_count']}, "
            f"{_ch_array(entry['latency_sk_wf'], 'Float64')})"
        )
    if dim_values:
        db.query(
            "INSERT INTO origin_minute_dimensions ("
            "service_id, bucket_start, dimension, value, requests, origin_5xx, origin_bytes, latency_count, "
            "latency_p50_us, latency_p95_us, latency_p99_us, latency_sk_v, latency_sk_w, "
            "batch_id, publication_state, capture_v1, semantic_version, "
            "w_requests, w_origin_5xx, w_origin_bytes, w_latency_count, latency_sk_wf"
            ") VALUES " + ", ".join(dim_values)
        )


def _event(
    at: datetime,
    url: str,
    *,
    ottfb: float | None = 50000.0,
    ottlb: float | None = 80000.0,
    elapsed: float | None = 120000.0,
    obytes: int | None = 1024,
    ost: int | None = 200,
    cache: str = "MISS",
    pop: str = "IAD",
    edge: bool = True,
    oip: str = "203.0.113.10",
    ttfb: float | None = None,
    capture_mask: int | None = None,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "timestamp": at.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "url": url,
        "cache": cache,
        "pop": pop,
        "edge": edge,
        "oip": oip,
        "ost": ost,
        "ottfb": ottfb,
        "ottlb": ottlb,
        "elapsed": elapsed,
        "obytes": obytes,
        "ttfb": ttfb,
    }
    if capture_mask is not None:
        row["_capture_mask"] = capture_mask
    return row


def _build_30d_rows(base: datetime) -> tuple[list[dict[str, Any]], set[datetime], set[datetime]]:
    legacy_summary_min = base + timedelta(days=9, hours=5, minutes=3)
    legacy_dim_min = base + timedelta(days=24, hours=12, minutes=7)
    rows: list[dict[str, Any]] = []

    # Day 1 (v2): mixed URLs and status codes, shielding leg (edge=False)
    for i in range(6):
        rows.append(
            _event(
                base + timedelta(days=0, hours=1, minutes=i),
                "/threshold",
                ottfb=20000.0 + i * 5000.0,
                ottlb=35000.0 + i * 5000.0,
                elapsed=30000.0 + i * 6000.0,  # includes negative overhead (elapsed < ottlb)
                obytes=0 if i == 0 else 512 * i,
                ost=502 if i == 0 else 200,
                cache="MISS" if i < 4 else "PASS",
                pop="SJC",
                edge=i % 2 == 0,
                oip="203.0.113.10",
            )
        )

    # Day 10 hour 05: v2 minute at 05:00 + legacy minute at 05:03 (same 5m timeseries bucket!) + v2 at 05:06
    for i in range(4):
        rows.append(
            _event(
                legacy_summary_min + timedelta(seconds=i * 10),
                "/threshold",
                ottfb=150000.0 + i * 25000.0,
                ottlb=210000.0 + i * 25000.0,
                elapsed=190000.0 + i * 35000.0,  # includes negative overhead (elapsed < ottlb) in legacy facts
                obytes=0 if i == 0 else 4096 + i * 256,
                ost=503 if i == 0 else 200,
                cache="MISS" if i < 3 else "PASS",
                pop="SYD",
                edge=False,
                oip="203.0.113.10",
            )
        )
    # Row with status & oip but no latency in legacy minute
    rows.append(
        _event(
            legacy_summary_min + timedelta(seconds=50),
            "/no-lat",
            ottfb=None,
            ottlb=None,
            elapsed=None,
            obytes=None,
            ost=500,
            cache="HIT",
            pop="IAD",
            edge=True,
            oip="203.0.113.20",
        )
    )
    rows.append(
        _event(
            base + timedelta(days=9, hours=5, minutes=0, seconds=15),
            "/same-hour-v2",
            ottfb=40000.0,
            ottlb=60000.0,
            elapsed=80000.0,
            obytes=1024,
            ost=200,
            cache="MISS",
            pop="IAD",
            edge=True,
            oip="203.0.113.20",
        )
    )
    rows.append(
        _event(
            base + timedelta(days=9, hours=5, minutes=6, seconds=15),
            "/same-hour-v2",
            ottfb=70000.0,
            ottlb=90000.0,
            elapsed=110000.0,
            obytes=2048,
            ost=204,
            cache="PASS",
            pop="IAD",
            edge=True,
            oip="203.0.113.20",
        )
    )

    # Day 25 hour 12: legacy in dimensions table only, v2 in summary table (different minute from Day 10!)
    for i in range(8):
        rows.append(
            _event(
                legacy_dim_min + timedelta(seconds=i * 5),
                "/legacy-dim",
                ottfb=90000.0 + i * 10000.0,
                ottlb=120000.0 + i * 10000.0,
                elapsed=150000.0 + i * 10000.0,
                obytes=2000 + i * 100,
                ost=999 if i == 0 else 200,
                cache="MISS",
                pop="FRA",
                edge=True,
                oip="203.0.113.20",
            )
        )
    # Day 29 (v2): extra rows so OIP 203.0.113.20 crosses >= 10 across legacy + v2
    for i in range(2):
        rows.append(
            _event(
                base + timedelta(days=28, hours=3, minutes=i),
                "/legacy-dim",
                ottfb=50.0 + i * 10.0,  # sub-100us branch of _centroid
                ottlb=80.0,
                elapsed=100.0,
                obytes=75_000_000,  # above 60M branch of _centroid
                ost=200,
                cache="MISS",
                pop="FRA",
                edge=True,
                oip="203.0.113.20",
            )
        )
    return rows, {legacy_summary_min}, {legacy_dim_min}


@pytest.mark.parametrize("real_ch", [False, True])
def test_origin_mixed_legacy_and_v2_30d_scopes_facts_scan_and_matches_full_v2(tmp_path: Path, real_ch: bool) -> None:
    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=30)
    rows, leg_sum, leg_dim = _build_30d_rows(base)

    # Poison a v2 minute in request_facts on Day 15: if the fallback ever scans Day 15, counts & percentiles break.
    poison = [
        _event(
            base + timedelta(days=14, hours=10, minutes=1),
            "/poison-must-not-be-scanned",
            ottfb=99_999_999.0,
            ottlb=99_999_999.0,
            elapsed=99_999_999.0,
            obytes=999_999_999,
            ost=503,
            cache="MISS",
            pop="XXX",
            edge=False,
            oip="198.51.100.99",
        )
        for _ in range(15)
    ]

    db = _init_db(tmp_path / "db", "svc-mixed")
    try:
        _seed_dataset(
            db,
            "svc-mixed",
            rows,
            legacy_summary_minutes=leg_sum,
            legacy_dim_minutes=leg_dim,
            poison_facts_rows=poison,
        )
        _seed_dataset(
            db,
            "svc-pure",
            rows,
            legacy_summary_minutes=set(),
            legacy_dim_minutes=set(),
        )
        req = OriginAggregatesRequest(
            bucket_minutes=5,
            slow_urls_min_requests=10,
            slow_urls_limit=20,
            pop_latency_limit=20,
            ip_health_limit=20,
            timeseries_metric="ttfb",
            timeseries_percentile="p95",
        )
        mixed_client = _RecordingClient(db, real_ch=real_ch)
        pure_client = _RecordingClient(db, real_ch=real_ch)
        mixed = origin_aggregates(
            make_ch_test_service(mixed_client, "svc-mixed", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections=_ALL_SECTIONS,
        )
        pure = origin_aggregates(
            make_ch_test_service(pure_client, "svc-pure", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections=_ALL_SECTIONS,
        )
    finally:
        _close_db(db)

    assert _strip_timing(mixed) == _strip_timing(pure)
    assert mixed["summary"]["_approx"] is True
    assert mixed["summary"]["total_misses"] == 18
    assert mixed["summary"]["total_passes"] == 4
    # /threshold crosses min_requests=10 only when legacy (4) + v2 (6) merge.
    assert [r["url"] for r in mixed["slow_urls"]["rows"]] == ["/legacy-dim", "/threshold"]
    assert {r["oip"]: r["requests"] for r in mixed["ip_health"]["rows"]} == {
        "203.0.113.10": 10,
        "203.0.113.20": 13,
    }
    assert "/poison-must-not-be-scanned" not in {r["url"] for r in mixed["slow_urls"]["rows"]}

    sum_expected = [(int(m.timestamp()), int((m + timedelta(minutes=1)).timestamp())) for m in sorted(leg_sum)]
    dim_expected = [(int(m.timestamp()), int((m + timedelta(minutes=1)).timestamp())) for m in sorted(leg_dim)]
    union_expected = [
        (int(m.timestamp()), int((m + timedelta(minutes=1)).timestamp())) for m in sorted(leg_sum | leg_dim)
    ]
    fact_section_sqls = [
        sql for sql in mixed_client.calls if "request_facts" in sql and "origin:legacy_requests" not in sql
    ]
    assert fact_section_sqls
    for sql in fact_section_sqls:
        if real_ch:
            wins = sum_expected if "origin_minute_summary" in sql else dim_expected
        else:
            wins = union_expected
        assert pk_range_or_expr(wins, column="event_timestamp") in sql
        assert f"NOT ({pk_range_or_expr(wins, column='bucket_start')})" in sql
    if real_ch:
        assert not any("origin:legacy_windows" in sql for sql in mixed_client.calls)
        assert len(pure_client.calls) == 5
        assert any("origin:hourly_plan" in sql for sql in pure_client.calls)
        assert any("origin:legacy_precheck" in sql for sql in pure_client.calls)
        assert any("origin:summary_ts" in sql for sql in pure_client.calls)
        assert len(mixed_client.calls) == 5
        assert any("origin:hourly_plan" in sql for sql in mixed_client.calls)
        assert any("origin:legacy_precheck" in sql for sql in mixed_client.calls)
        assert not any(
            "origin_minute_" in sql and "request_facts" not in sql and "origin:legacy_precheck" not in sql
            for sql in mixed_client.calls
        )
        sum_ts_sqls = [sql for sql in fact_section_sqls if "origin:summary_ts" in sql]
        assert len(sum_ts_sqls) == 1
        assert "value_sk_v" not in sum_ts_sqls[0]
        assert "val_m" not in sum_ts_sqls[0]
        assert sum_ts_sqls[0].count("toFloat64OrNull(custom_fields['ottfb'])") == 1
        for col in ("custom_fields['pop']", "custom_fields['oip']", "custom_fields['edge']", "url"):
            assert col not in sum_ts_sqls[0]
        assert sum("origin:dimensions_batch" in sql for sql in fact_section_sqls) == 1
    else:
        assert any("origin:legacy_windows" in sql for sql in mixed_client.calls)


def test_origin_mixed_capture_zero_in_legacy_or_v2_suppresses_window(tmp_path: Path) -> None:
    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=5)
    leg_min = base + timedelta(days=1, hours=2, minutes=10)
    db = _init_db(tmp_path / "cap0", "svc-cap0-leg")
    try:
        # Case 1: capture_v1=0 HIT-only row inside legacy minute
        _seed_dataset(
            db,
            "svc-cap0-leg",
            [
                _event(base + timedelta(hours=1), "/v2", ottfb=10000.0),
                _event(leg_min, "/leg", ottfb=None, ost=None, cache="HIT", capture_mask=0),
            ],
            legacy_summary_minutes={leg_min},
            legacy_dim_minutes=set(),
        )
        # Case 2: capture_v1=0 row in a v2 minute outside legacy window
        _seed_dataset(
            db,
            "svc-cap0-v2",
            [
                _event(base + timedelta(hours=1), "/v2", ottfb=10000.0, capture_mask=0),
                _event(leg_min, "/leg", ottfb=20000.0),
            ],
            legacy_summary_minutes={leg_min},
            legacy_dim_minutes=set(),
        )
        # Case 3: capture_v1=0 row only in request_facts outside legacy window (no projection row at that minute)
        _seed_dataset(
            db,
            "svc-cap0-gap",
            [
                _event(base + timedelta(hours=1), "/v2", ottfb=10000.0),
                _event(leg_min, "/leg", ottfb=20000.0),
            ],
            legacy_summary_minutes={leg_min},
            legacy_dim_minutes=set(),
            poison_facts_rows=[
                _event(base + timedelta(days=3, hours=4), "/unproj", ottfb=None, ost=None, cache="HIT", capture_mask=0)
            ],
        )
        client = _RecordingClient(db, real_ch=True)
        for sid in ("svc-cap0-leg", "svc-cap0-v2", "svc-cap0-gap"):
            res = origin_aggregates(
                make_ch_test_service(client, sid, b""),
                OriginAggregatesRequest(bucket_minutes=5, slow_urls_min_requests=1),
                base.isoformat(),
                end.isoformat(),
                sections={"summary", "timeseries", "slow_urls", "status_codes"},
            )
            assert res["has_data"] is False, sid
            assert all(not res[s]["has_data"] for s in ("summary", "timeseries", "slow_urls", "status_codes")), sid
    finally:
        _close_db(db)


def test_origin_mixed_full_window_legacy_uses_exact_facts_path(tmp_path: Path) -> None:
    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(minutes=2)
    rows = [
        _event(base, "/a", ottfb=10000.0),
        _event(base + timedelta(minutes=1), "/a", ottfb=20000.0),
    ]
    db = _init_db(tmp_path / "full-leg", "svc-full-leg")
    try:
        _seed_dataset(
            db,
            "svc-full-leg",
            rows,
            legacy_summary_minutes={base, base + timedelta(minutes=1)},
            legacy_dim_minutes={base, base + timedelta(minutes=1)},
        )
        client = _RecordingClient(db, real_ch=True)
        res = origin_aggregates(
            make_ch_test_service(client, "svc-full-leg", b""),
            OriginAggregatesRequest(bucket_minutes=1, slow_urls_min_requests=1),
            base.isoformat(),
            end.isoformat(),
            sections={"summary", "slow_urls"},
        )
    finally:
        _close_db(db)

    assert res["summary"]["has_data"] is True
    assert res["summary"]["_approx"] is False
    assert res["summary"]["ottfb_p50_ms"] == 20.0
    assert ORIGIN_SEMANTIC_VERSION == 3


def test_origin_mixed_unbounded_and_gap_window_collapsing(tmp_path: Path) -> None:
    from backend.high_scale.origin import _collapse_legacy_windows

    base = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    spans = [(base + timedelta(hours=i * 2), base + timedelta(hours=i * 2, minutes=1)) for i in range(40)]
    # Add two adjacent spans to confirm adjacency merging
    spans.append((base + timedelta(hours=0, minutes=1), base + timedelta(hours=0, minutes=2)))
    collapsed = _collapse_legacy_windows(spans, max_windows=32)
    assert len(collapsed) == 32
    assert collapsed[0][0] == base
    assert collapsed[-1][1] == base + timedelta(hours=78, minutes=1)
    # Every original span must be covered by some collapsed span.
    for lo, hi in spans:
        assert any(c_lo <= lo and hi <= c_hi for c_lo, c_hi in collapsed)


def test_origin_single_table_legacy_leaves_clean_table_on_wave1(tmp_path: Path) -> None:
    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=30)
    rows, leg_sum, leg_dim = _build_30d_rows(base)
    db = _init_db(tmp_path / "single-tbl", "svc-sum-only")
    try:
        _seed_dataset(db, "svc-sum-only", rows, legacy_summary_minutes=leg_sum, legacy_dim_minutes=set())
        _seed_dataset(db, "svc-dim-only", rows, legacy_summary_minutes=set(), legacy_dim_minutes=leg_dim)
        _seed_dataset(db, "svc-pure", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        req = OriginAggregatesRequest(
            bucket_minutes=1440,
            slow_urls_min_requests=10,
            slow_urls_limit=20,
            pop_latency_limit=20,
            ip_health_limit=20,
            timeseries_metric="ttfb",
            timeseries_percentile="p95",
        )
        c_sum = _RecordingClient(db, real_ch=True)
        c_dim = _RecordingClient(db, real_ch=True)
        c_pure = _RecordingClient(db, real_ch=True)
        r_sum = origin_aggregates(
            make_ch_test_service(c_sum, "svc-sum-only", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections=_ALL_SECTIONS,
        )
        r_dim = origin_aggregates(
            make_ch_test_service(c_dim, "svc-dim-only", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections=_ALL_SECTIONS,
        )
        r_pure = origin_aggregates(
            make_ch_test_service(c_pure, "svc-pure", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections=_ALL_SECTIONS,
        )
    finally:
        _close_db(db)

    assert _strip_timing(r_sum) == _strip_timing(r_pure)
    assert _strip_timing(r_dim) == _strip_timing(r_pure)
    assert not any("origin:legacy_windows" in sql for sql in c_sum.calls)
    sum_facts = [sql for sql in c_sum.calls if "request_facts" in sql and "origin:legacy_requests" not in sql]
    assert len(sum_facts) == 1 and "origin:summary_ts" in sum_facts[0]
    dim_facts = [sql for sql in c_dim.calls if "request_facts" in sql and "origin:legacy_requests" not in sql]
    assert len(dim_facts) == 1 and "origin:dimensions_batch" in dim_facts[0]
    assert not any("origin:legacy_windows" in sql for sql in c_dim.calls)


def test_origin_mixed_majority_legacy_routes_to_exact_facts(tmp_path: Path) -> None:
    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(hours=4)
    rows = [
        _event(
            base + timedelta(minutes=i * 30),
            "/maj",
            ottfb=10_000.0 + i * 5_000.0,
            ottlb=20_000.0 + i * 5_000.0,
            elapsed=30_000.0 + i * 5_000.0,
            obytes=1024 + i * 100,
            ost=503 if i == 0 else 200,
        )
        for i in range(8)
    ]
    # Exact 50% cutoff: [00:00, 01:00) + [01:00, 02:00) = 120m / 240m = 0.5.
    leg_half = {
        base,
        base + timedelta(minutes=59),
        base + timedelta(hours=1),
        base + timedelta(hours=1, minutes=59),
    }
    # Below cutoff: [00:00, 01:00) + [01:00, 01:30) = 90m / 240m = 0.375 < 0.5.
    leg_minor = {
        base,
        base + timedelta(minutes=59),
        base + timedelta(hours=1),
        base + timedelta(hours=1, minutes=29),
    }
    db = _init_db(tmp_path / "maj-leg", "svc-half")
    try:
        rows_half = [
            *rows,
            _event(base + timedelta(minutes=59), "/maj", ottfb=40_000.0),
            _event(base + timedelta(hours=1, minutes=59), "/maj", ottfb=45_000.0),
        ]
        rows_minor = [
            *rows,
            _event(base + timedelta(minutes=59), "/maj", ottfb=40_000.0),
            _event(base + timedelta(hours=1, minutes=29), "/maj", ottfb=45_000.0),
        ]
        _seed_dataset(db, "svc-half", rows_half, legacy_summary_minutes=leg_half, legacy_dim_minutes=set())
        _seed_dataset(db, "svc-half-pure", rows_half, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        _seed_dataset(db, "svc-minor", rows_minor, legacy_summary_minutes=leg_minor, legacy_dim_minutes=set())
        _seed_dataset(db, "svc-minor-pure", rows_minor, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        req = OriginAggregatesRequest(bucket_minutes=60, timeseries_metric="ttfb", timeseries_percentile="p95")

        c_half = _RecordingClient(db, real_ch=True)
        r_half = origin_aggregates(
            make_ch_test_service(c_half, "svc-half", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections={"summary", "timeseries"},
        )
        r_half_pure = origin_aggregates(
            make_ch_test_service(_RecordingClient(db, real_ch=True), "svc-half-pure", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections={"summary", "timeseries"},
        )
        c_minor = _RecordingClient(db, real_ch=True)
        r_minor = origin_aggregates(
            make_ch_test_service(c_minor, "svc-minor", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections={"summary", "timeseries"},
        )
        r_minor_pure = origin_aggregates(
            make_ch_test_service(_RecordingClient(db, real_ch=True), "svc-minor-pure", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections={"summary", "timeseries"},
        )
    finally:
        _close_db(db)

    assert r_half["summary"]["_approx"] is False
    assert r_half["summary"]["total_misses"] == r_half_pure["summary"]["total_misses"]
    half_facts = [s for s in c_half.calls if "origin:facts_summary_ts" in s]
    assert len(half_facts) == 1
    assert "origin_minute_summary" not in half_facts[0]
    assert "sumMapIf" not in half_facts[0]
    assert "ts_value" not in half_facts[0]
    assert half_facts[0].count("toFloat64OrNull(custom_fields['ottfb'])") == 1
    for col in ("custom_fields['pop']", "custom_fields['oip']", "custom_fields['edge']", "url"):
        assert col not in half_facts[0]

    assert r_minor["summary"]["_approx"] is True
    assert _strip_timing(r_minor) == _strip_timing(r_minor_pure)
    minor_hyb = [s for s in c_minor.calls if "origin:summary_ts" in s and "request_facts" in s]
    assert len(minor_hyb) == 1
    assert "value_sk_v" not in minor_hyb[0]
    assert "sumMapIf" in minor_hyb[0]


@pytest.mark.parametrize(
    ("metric", "percentile"),
    [("ttfb", "p50"), ("ttfb", "p95"), ("ttlb", "p95"), ("ttlb", "p99")],
)
def test_origin_hybrid_summary_ts_reuses_sketch_without_fifth_sum_map(
    tmp_path: Path, metric: str, percentile: str
) -> None:
    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=2)
    leg_min = base + timedelta(hours=10, minutes=5)
    rows = [
        _event(base + timedelta(hours=1, minutes=i), "/a", ottfb=10_000.0 + i * 2_000.0, ottlb=30_000.0 + i * 3_000.0)
        for i in range(5)
    ] + [
        _event(leg_min + timedelta(seconds=i * 10), "/b", ottfb=50_000.0 + i * 5_000.0, ottlb=90_000.0 + i * 4_000.0)
        for i in range(5)
    ]
    db = _init_db(tmp_path / f"reuse-{metric}-{percentile}", "svc-mix")
    try:
        _seed_dataset(db, "svc-mix", rows, legacy_summary_minutes={leg_min}, legacy_dim_minutes=set())
        _seed_dataset(db, "svc-pure", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        req = OriginAggregatesRequest(
            bucket_minutes=1440,
            timeseries_metric=metric,
            timeseries_percentile=percentile,
        )
        c_mix = _RecordingClient(db, real_ch=True)
        r_mix = origin_aggregates(
            make_ch_test_service(c_mix, "svc-mix", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections={"summary", "timeseries"},
        )
        r_pure = origin_aggregates(
            make_ch_test_service(_RecordingClient(db, real_ch=True), "svc-pure", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections={"summary", "timeseries"},
        )
    finally:
        _close_db(db)

    assert _strip_timing(r_mix) == _strip_timing(r_pure)
    hyb_sqls = [s for s in c_mix.calls if "origin:summary_ts" in s and "request_facts" in s]
    assert len(hyb_sqls) == 1
    assert hyb_sqls[0].count("sumMapIf(") == 4
    assert "value_sk_v" not in hyb_sqls[0]
    assert "val_m" not in hyb_sqls[0]


def test_origin_dimensions_batch_inlines_low_count_legacy_url_span(tmp_path: Path) -> None:
    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=5)
    leg_min = base + timedelta(days=2, hours=4, minutes=12)
    rows = [
        *[_event(base + timedelta(hours=1, minutes=i), "/threshold", ottfb=20_000.0 + i * 1_000.0) for i in range(8)],
        *[_event(leg_min + timedelta(seconds=i * 10), "/threshold", ottfb=80_000.0 + i * 5_000.0) for i in range(3)],
        _event(leg_min + timedelta(seconds=50), "/tiny-leg", ottfb=120_000.0),
    ]
    poison = [_event(base + timedelta(days=3), "/poison", ottfb=99_999_999.0, ost=503) for _ in range(15)]
    db = _init_db(tmp_path / "low-cnt-dim", "svc-low")
    try:
        _seed_dataset(
            db,
            "svc-low",
            rows,
            legacy_summary_minutes=set(),
            legacy_dim_minutes={leg_min},
            poison_facts_rows=poison,
        )
        _seed_dataset(db, "svc-pure", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        # Corrupt only the low-count URL row's semantic_version so clean high-count groups rely on HAVING/QUALIFY.
        db.query(
            "ALTER TABLE origin_minute_dimensions UPDATE semantic_version = 2 "
            "WHERE service_id = 'svc-low' AND NOT (dimension = 'url' AND value = '/tiny-leg')"
        )
        req = OriginAggregatesRequest(bucket_minutes=1440, slow_urls_min_requests=10)
        c_mix = _RecordingClient(db, real_ch=True)
        r_mix = origin_aggregates(
            make_ch_test_service(c_mix, "svc-low", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections={"slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"},
        )
        r_pure = origin_aggregates(
            make_ch_test_service(_RecordingClient(db, real_ch=True), "svc-pure", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections={"slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"},
        )
    finally:
        _close_db(db)

    assert _strip_timing(r_mix) == _strip_timing(r_pure)
    assert [r["url"] for r in r_mix["slow_urls"]["rows"]] == ["/threshold"]
    assert not any("origin:legacy_windows" in s for s in c_mix.calls)
    dim_hyb = [s for s in c_mix.calls if "origin:dimensions_batch" in s and "request_facts" in s]
    assert len(dim_hyb) == 1
    win = [(int(leg_min.timestamp()), int((leg_min + timedelta(minutes=1)).timestamp()))]
    assert pk_range_or_expr(win, column="event_timestamp") in dim_hyb[0]


@pytest.mark.parametrize(
    ("metric", "percentile"),
    [("ttfb", "p50"), ("ttfb", "p95"), ("ttlb", "p95"), ("ttlb", "p99")],
)
def test_origin_facts_summary_ts_reuses_exact_quantiles_with_full_parity(
    tmp_path: Path, metric: str, percentile: str
) -> None:
    from backend.high_scale.origin import (
        _facts_scope,
        _facts_summary,
        _facts_summary_and_timeseries,
        _facts_timeseries,
    )

    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=2)
    rows = [
        _event(
            base + timedelta(hours=i * 4, minutes=j),
            "/exact",
            ottfb=10_000.0 + i * 7_000.0 + j * 1_500.0,
            ottlb=30_000.0 + i * 9_000.0 + j * 2_000.0 if (i + j) % 3 else None,
            elapsed=60_000.0 + i * 11_000.0,
            obytes=512 + j * 128,
            ost=502 if j == 0 else 200,
        )
        for i in range(6)
        for j in range(4)
    ]
    rows.append(_event(base + timedelta(hours=10), "/hit-only", ottfb=None, ottlb=None, ost=None, cache="HIT"))
    db = _init_db(tmp_path / f"facts-reuse-{metric}-{percentile}", "svc-facts")
    try:
        _seed_dataset(db, "svc-facts", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        client = _RecordingClient(db, real_ch=True)
        svc = make_ch_test_service(client, "svc-facts", b"")
        req = OriginAggregatesRequest(
            bucket_minutes=720,
            timeseries_metric=metric,
            timeseries_percentile=percentile,
        )
        scope = _facts_scope(svc, base.isoformat(), end.isoformat(), {}, summary_only=True)
        combined_sum, combined_ts = _facts_summary_and_timeseries(svc, scope, req)
        ref_sum = _facts_summary(svc, scope)
        ref_ts = _facts_timeseries(svc, scope, req)
    finally:
        _close_db(db)

    assert combined_sum == ref_sum
    assert combined_ts == ref_ts
    combined_sqls = [s for s in client.calls if "origin:facts_summary_ts" in s]
    assert len(combined_sqls) == 1
    assert "ts_value" not in combined_sqls[0]
    assert "ts_value_n" not in combined_sqls[0]


def test_origin_facts_dimensions_batch_grouping_sets_without_empty_set_parity(tmp_path: Path) -> None:
    from backend.high_scale.origin import (
        _facts_dimensions_batch,
        _facts_latency_dimension,
        _facts_scope,
        _facts_slow_urls,
        _facts_status_codes,
    )

    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=2)
    rows: list[dict[str, Any]] = []
    # High-count URLs, low-count URL, POPs, edge true/false, OIPs >=10 and <10, HIT with no status/latency.
    for i in range(12):
        rows.append(
            _event(
                base + timedelta(minutes=i),
                "/slow-a",
                ottfb=100_000.0 + i * 1_000.0,
                ost=502 if i == 0 else 200,
                pop="IAD" if i < 6 else "SJC",
                edge=i % 2 == 0,
                oip="203.0.113.10",
            )
        )
        rows.append(
            _event(
                base + timedelta(minutes=20 + i),
                "/slow-b",
                ottfb=50_000.0 + i * 2_000.0,
                ost=204 if i < 4 else 200,
                pop="FRA",
                edge=True,
                oip="203.0.113.20",
            )
        )
    # Slow URL below min_requests=10 (must not steal a top-1 slot when url is capture_dim)
    for i in range(2):
        rows.append(
            _event(
                base + timedelta(minutes=40 + i),
                "/tiny-very-slow",
                ottfb=900_000.0,
                ost=503,
                pop="NRT",
                edge=False,
                oip="203.0.113.30",
            )
        )
    # Empty-key HIT rows (latency_us IS NULL, status IS NULL, edge='', pop='', oip='')
    rows.append(
        _event(
            base + timedelta(hours=1),
            "",
            ottfb=None,
            ottlb=None,
            elapsed=None,
            obytes=None,
            ost=None,
            cache="HIT",
            pop="",
            edge=None,  # type: ignore[arg-type]
            oip="",
        )
    )
    rows_cap0 = [
        *rows[:-1],
        _event(
            base + timedelta(hours=1),
            "",
            ottfb=None,
            ottlb=None,
            elapsed=None,
            obytes=None,
            ost=None,
            cache="HIT",
            pop="",
            edge=None,  # type: ignore[arg-type]
            oip="",
            capture_mask=0,
        ),
    ]

    db = _init_db(tmp_path / "dims-gs", "svc-all")
    try:
        _seed_dataset(db, "svc-all", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        _seed_dataset(db, "svc-cap0", rows_cap0, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        client = _RecordingClient(db, real_ch=True)
        svc = make_ch_test_service(client, "svc-all", b"")
        scope = _facts_scope(svc, base.isoformat(), end.isoformat(), {})

        req = OriginAggregatesRequest(
            slow_urls_min_requests=10,
            slow_urls_limit=1,
            pop_latency_limit=2,
            ip_health_limit=1,
        )
        all_dims = ["url", "status", "edge", "pop", "oip"]
        batched = _facts_dimensions_batch(
            svc, scope, dimensions=all_dims, min_requests=10, slow_limit=1, pop_limit=2, ip_limit=1
        )
        ref_urls = _facts_slow_urls(svc, scope, req)
        ref_status = _facts_status_codes(svc, scope)
        ref_edge = _facts_latency_dimension(svc, scope, marker="edge", dimension="edge")
        ref_pop = _facts_latency_dimension(svc, scope, marker="pop", dimension="pop", limit=2)
        ref_oip = _facts_latency_dimension(svc, scope, marker="oip", dimension="oip", limit=1)

        assert [r["value"] for r in batched["url"]] == [r["url"] for r in ref_urls["rows"]]
        assert [(r["value"], int(r["requests"])) for r in batched["status"]] == [
            (str(r["status"]), int(r["count"])) for r in ref_status["rows"]
        ]
        assert [(r["value"], int(r["requests"])) for r in batched["edge"]] == [
            (r["value"], int(r["requests"])) for r in ref_edge
        ]
        assert [(r["value"], int(r["requests"])) for r in batched["pop"]] == [
            (r["value"], int(r["requests"])) for r in ref_pop
        ]
        assert [(r["value"], int(r["requests"])) for r in batched["oip"]] == [
            (r["value"], int(r["requests"])) for r in ref_oip
        ]

        # Test subsets exercising every capture_dim branch (status, pop, oip, url) with strict limits
        for subset in (["url", "status"], ["pop", "oip"], ["url", "pop"], ["url", "oip"], ["url"]):
            sub_res = _facts_dimensions_batch(
                svc, scope, dimensions=subset, min_requests=10, slow_limit=1, pop_limit=2, ip_limit=1
            )
            if "url" in subset:
                assert [r["value"] for r in sub_res["url"]] == ["/slow-a"]
            if "pop" in subset:
                assert len(sub_res["pop"]) == 2
                assert all(r["value"] != "" for r in sub_res["pop"])
            if "oip" in subset:
                assert [r["value"] for r in sub_res["oip"]] == ["203.0.113.10"]
            if "status" in subset:
                assert all(r["value"] != "-2" for r in sub_res["status"])

        # capture_v1 = 0 only on empty-key HIT row must suppress every dimension in every subset
        svc_cap0 = make_ch_test_service(client, "svc-cap0", b"")
        scope_cap0 = _facts_scope(svc_cap0, base.isoformat(), end.isoformat(), {})
        for subset in (all_dims, ["url", "status"], ["pop", "oip"], ["url", "oip"], ["url"]):
            suppressed = _facts_dimensions_batch(
                svc_cap0, scope_cap0, dimensions=subset, min_requests=10, slow_limit=1, pop_limit=2, ip_limit=1
            )
            assert suppressed == {dim: [] for dim in subset}, subset

        # Empty match set returns empty lists
        empty_scope = _facts_scope(
            svc, (end + timedelta(days=1)).isoformat(), (end + timedelta(days=2)).isoformat(), {}
        )
        assert _facts_dimensions_batch(
            svc, empty_scope, dimensions=all_dims, min_requests=10, slow_limit=1, pop_limit=2, ip_limit=1
        ) == {dim: [] for dim in all_dims}

        batch_sqls = [s for s in client.calls if "origin:facts_dimensions_batch" in s]
        assert batch_sqls
        for sql in batch_sqls:
            assert "ARRAY JOIN" not in sql
            assert "GROUP BY GROUPING SETS (" in sql
            assert ", ()" not in sql
    finally:
        _close_db(db)


def test_origin_legacy_precheck_skips_projection_and_caches_per_table(tmp_path: Path) -> None:
    from backend.high_scale.origin import _legacy_precheck_cache
    from backend.repositories.utils.response_cache import invalidate_service_cache

    _origin_memo.cache.clear()
    _legacy_precheck_cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(hours=4)
    # 2h of legacy rows = 50% of 4h window (majority-legacy cutoff).
    leg_maj = {base, base + timedelta(minutes=59), base + timedelta(hours=1), base + timedelta(hours=1, minutes=59)}
    rows = [
        _event(base + timedelta(minutes=i * 30), "/maj", ottfb=10_000.0 + i * 5_000.0, ost=200) for i in range(8)
    ] + [
        _event(base + timedelta(minutes=59), "/maj", ottfb=40_000.0),
        _event(base + timedelta(hours=1, minutes=59), "/maj", ottfb=45_000.0),
    ]
    db = _init_db(tmp_path / "precheck-origin", "svc-maj")
    try:
        _seed_dataset(db, "svc-maj", rows, legacy_summary_minutes=leg_maj, legacy_dim_minutes=leg_maj)
        _seed_dataset(db, "svc-sum-only", rows, legacy_summary_minutes={base}, legacy_dim_minutes=set())
        _seed_dataset(db, "svc-v2", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        req = OriginAggregatesRequest(
            bucket_minutes=60,
            slow_urls_min_requests=1,
            slow_urls_limit=20,
            pop_latency_limit=20,
            ip_health_limit=20,
            timeseries_metric="ttfb",
            timeseries_percentile="p95",
        )

        # Majority-legacy on both tables skips projection scans and legacy_requests.
        c_maj = _RecordingClient(db, real_ch=True)
        r_maj = origin_aggregates(
            make_ch_test_service(c_maj, "svc-maj", b""), req, base.isoformat(), end.isoformat(), sections=_ALL_SECTIONS
        )
        assert r_maj["summary"]["_approx"] is False
        assert any("origin:legacy_precheck" in s for s in c_maj.calls)
        assert not any("origin:legacy_requests" in s for s in c_maj.calls)
        assert not any("origin_minute_" in s and "origin:legacy_precheck" not in s for s in c_maj.calls)
        assert any("origin:facts_summary_ts" in s for s in c_maj.calls)
        assert any("origin:facts_dimensions_batch" in s for s in c_maj.calls)

        # Summary-only partial legacy skips summary projection scan while keeping dimensions on projection.
        c_sum = _RecordingClient(db, real_ch=True)
        r_sum = origin_aggregates(
            make_ch_test_service(c_sum, "svc-sum-only", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections=_ALL_SECTIONS,
        )
        assert r_sum["summary"]["_approx"] is True
        assert any("origin:summary_ts" in s and "request_facts" in s for s in c_sum.calls)
        assert not any("origin:summary_ts" in s and "request_facts" not in s for s in c_sum.calls)
        assert any("origin:dimensions_batch" in s and "request_facts" not in s for s in c_sum.calls)

        # All-v2 caches the pre-check probe across response-memo clears, respects watermark/client isolation,
        # survives scope="ingest", and clears on scope="all".
        c_v2 = _RecordingClient(db, real_ch=True)
        wm_callable = lambda: SimpleNamespace(owner_epoch=99)  # noqa: E731
        svc_v2 = make_ch_test_service(c_v2, "svc-v2", b"")
        svc_v2_cb = SimpleNamespace(service_id="svc-v2", client=c_v2, request_watermark=wm_callable)
        r_v2_1 = origin_aggregates(svc_v2_cb, req, base.isoformat(), end.isoformat(), sections=_ALL_SECTIONS)
        assert sum("origin:legacy_precheck" in s for s in c_v2.calls) == 1
        _origin_memo.cache.clear()
        r_v2_2 = origin_aggregates(svc_v2_cb, req, base.isoformat(), end.isoformat(), sections=_ALL_SECTIONS)
        assert sum("origin:legacy_precheck" in s for s in c_v2.calls) == 1
        assert _strip_timing(r_v2_1) == _strip_timing(r_v2_2)

        # Ingest invalidation keeps pre-check cache warm.
        _origin_memo.cache.clear()
        invalidate_service_cache("svc-v2", scope="ingest")
        origin_aggregates(svc_v2_cb, req, base.isoformat(), end.isoformat(), sections=_ALL_SECTIONS)
        assert sum("origin:legacy_precheck" in s for s in c_v2.calls) == 1

        # Different owner_epoch misses cache.
        _origin_memo.cache.clear()
        svc_v2_wm1 = SimpleNamespace(service_id="svc-v2", client=c_v2, request_watermark=SimpleNamespace(owner_epoch=1))
        origin_aggregates(svc_v2_wm1, req, base.isoformat(), end.isoformat(), sections=_ALL_SECTIONS)
        assert sum("origin:legacy_precheck" in s for s in c_v2.calls) == 2

        # Different client token misses cache.
        c_v2_other = _RecordingClient(db, real_ch=True)
        svc_v2_other = SimpleNamespace(
            service_id="svc-v2", client=c_v2_other, request_watermark=SimpleNamespace(owner_epoch=1)
        )
        origin_aggregates(svc_v2_other, req, base.isoformat(), end.isoformat(), sections=_ALL_SECTIONS)
        assert sum("origin:legacy_precheck" in s for s in c_v2_other.calls) == 1

        # Explicit scope="all" clears pre-check cache.
        _origin_memo.cache.clear()
        invalidate_service_cache("svc-v2", scope="all")
        origin_aggregates(svc_v2_wm1, req, base.isoformat(), end.isoformat(), sections=_ALL_SECTIONS)
        assert sum("origin:legacy_precheck" in s for s in c_v2.calls) == 3

        # Sanity: svc_v2 created via make_ch_test_service still returns clean v2 results.
        r_san = origin_aggregates(svc_v2, req, base.isoformat(), end.isoformat(), sections=_ALL_SECTIONS)
        assert r_san["summary"]["_approx"] is True
    finally:
        _close_db(db)


def test_origin_partial_minute_splits_projection_and_edge_facts(tmp_path: Path) -> None:
    _origin_memo.cache.clear()
    base = datetime(2027, 1, 2, 10, 0, tzinfo=UTC)
    p_start = base + timedelta(seconds=15, milliseconds=250)
    p_end = base + timedelta(minutes=5, seconds=45, milliseconds=750)
    rows = [
        _event(base + timedelta(seconds=5), "/before", ottfb=99_000.0, ost=503, pop="EWR"),
        _event(base + timedelta(seconds=20), "/lead", ottfb=12_000.0, ost=200, pop="IAD"),
        _event(base + timedelta(minutes=1, seconds=10), "/mid", ottfb=20_000.0, ost=200, pop="SJC"),
        _event(base + timedelta(minutes=2, seconds=10), "/mid", ottfb=30_000.0, ost=502, pop="SJC", edge=False),
        _event(base + timedelta(minutes=3, seconds=10), "/mid", ottfb=40_000.0, ost=200, pop="IAD"),
        _event(base + timedelta(minutes=5, seconds=20), "/trail", ottfb=50_000.0, ost=200, pop="DEN"),
        _event(base + timedelta(minutes=5, seconds=50), "/after", ottfb=88_000.0, ost=500, pop="LAX"),
    ]
    req = OriginAggregatesRequest(
        bucket_minutes=5,
        slow_urls_min_requests=1,
        slow_urls_limit=20,
        pop_latency_limit=20,
        ip_health_limit=20,
        timeseries_metric="ttfb",
        timeseries_percentile="p95",
    )
    db = _init_db(tmp_path / "partial-origin", "svc-partial-v2")
    try:
        _seed_dataset(db, "svc-partial-v2", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        _seed_dataset(
            db,
            "svc-partial-mixed",
            rows,
            legacy_summary_minutes={base + timedelta(minutes=2)},
            legacy_dim_minutes={base + timedelta(minutes=2)},
        )

        # Pure v2 interior + clipped sub-minute edges avoids full-window facts queries.
        c_split = _RecordingClient(db, real_ch=True)
        r_split = origin_aggregates(
            make_ch_test_service(c_split, "svc-partial-v2", b""),
            req,
            p_start.isoformat(),
            p_end.isoformat(),
            sections=_ALL_SECTIONS,
        )
        c_full = _RecordingClient(db, real_ch=False)
        r_full = origin_aggregates(
            make_ch_test_service(c_full, "svc-partial-v2", b""),
            req,
            p_start.isoformat(),
            p_end.isoformat(),
            sections=_ALL_SECTIONS,
        )
        assert not any("origin:facts_summary_ts" in s or "origin:facts_dimensions_batch" in s for s in c_split.calls)
        assert any("origin:summary_ts" in s and "origin_minute_summary" in s for s in c_split.calls)
        assert any("origin:dimensions_batch" in s and "origin_minute_dimensions" in s for s in c_split.calls)
        assert r_split["summary"]["_approx"] is True
        assert r_split["summary"]["total_misses"] == r_full["summary"]["total_misses"] == 5
        assert r_split["summary"]["origin_error_rate"] == pytest.approx(r_full["summary"]["origin_error_rate"])
        assert {(r["status"], r["count"]) for r in r_split["status_codes"]["rows"]} == {
            (200, 4),
            (502, 1),
        }
        assert {r["url"] for r in r_split["slow_urls"]["rows"]} == {"/lead", "/mid", "/trail"}
        assert {r["pop"] for r in r_split["pop_latency"]["rows"]} == {"IAD", "SJC", "DEN"}
        assert r_split["path_breakdown"]["shielding_detected"] is True
        assert [(p["time"].replace(".000Z", "Z"), p["miss_count"]) for p in r_split["timeseries"]["series"]] == [
            (p["time"].replace(".000Z", "Z"), p["miss_count"]) for p in r_full["timeseries"]["series"]
        ]

        # Mixed legacy interior minute + sub-minute edges combines disjointly without param collision.
        _origin_memo.cache.clear()
        c_mix = _RecordingClient(db, real_ch=True)
        r_mix = origin_aggregates(
            make_ch_test_service(c_mix, "svc-partial-mixed", b""),
            req,
            p_start.isoformat(),
            p_end.isoformat(),
            sections=_ALL_SECTIONS,
        )
        assert r_mix["summary"]["total_misses"] == 5
        assert {(r["status"], r["count"]) for r in r_mix["status_codes"]["rows"]} == {(200, 4), (502, 1)}
        assert {r["url"] for r in r_mix["slow_urls"]["rows"]} == {"/lead", "/mid", "/trail"}

        # Window with no whole-minute interior still takes exact full-facts path.
        _origin_memo.cache.clear()
        c_narrow = _RecordingClient(db, real_ch=True)
        origin_aggregates(
            make_ch_test_service(c_narrow, "svc-partial-v2", b""),
            req,
            (base + timedelta(seconds=15)).isoformat(),
            (base + timedelta(minutes=1, seconds=45)).isoformat(),
            sections=_ALL_SECTIONS,
        )
        assert any("origin:facts_summary_ts" in s for s in c_narrow.calls)
        assert any("origin:facts_dimensions_batch" in s for s in c_narrow.calls)
    finally:
        _close_db(db)


def test_origin_legacy_requests_caches_completed_hours_and_detects_gaps(tmp_path: Path) -> None:
    from backend.high_scale.origin import _legacy_precheck_cache, _legacy_requests_hour_cache
    from backend.repositories.utils.response_cache import invalidate_service_cache

    _origin_memo.cache.clear()
    _legacy_precheck_cache.clear()
    _legacy_requests_hour_cache.clear()
    # Completed hours strictly in the past relative to UTC now and within the 30-day TTL.
    base = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    end = base + timedelta(hours=4)
    rows = [_event(base + timedelta(hours=i, minutes=10), "/ok", ottfb=15_000.0) for i in range(4)]
    req = OriginAggregatesRequest(bucket_minutes=60, slow_urls_min_requests=1)
    db = _init_db(tmp_path / "legreq-origin", "svc-lr-clean")
    try:
        _seed_dataset(db, "svc-lr-clean", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        _seed_dataset(
            db,
            "svc-lr-gap",
            rows,
            legacy_summary_minutes=set(),
            legacy_dim_minutes=set(),
            poison_facts_rows=[
                _event(
                    base + timedelta(hours=2, minutes=5), "/unproj", ottfb=None, ost=None, cache="HIT", capture_mask=0
                )
            ],
        )

        c_clean = _RecordingClient(db, real_ch=True)
        svc_clean = make_ch_test_service(c_clean, "svc-lr-clean", b"")
        r1 = origin_aggregates(svc_clean, req, base.isoformat(), end.isoformat(), sections={"summary"})
        assert r1["has_data"] is True
        assert sum("origin:legacy_requests" in s for s in c_clean.calls) == 1

        # Sub-window strictly within cached completed hours emits zero legacy_requests queries.
        _origin_memo.cache.clear()
        r2 = origin_aggregates(
            svc_clean,
            req,
            (base + timedelta(hours=1)).isoformat(),
            (base + timedelta(hours=3)).isoformat(),
            sections={"summary"},
        )
        assert r2["has_data"] is True
        assert sum("origin:legacy_requests" in s for s in c_clean.calls) == 1

        # Ingest invalidation leaves completed-hour cache warm; scope="all" clears it.
        _origin_memo.cache.clear()
        invalidate_service_cache("svc-lr-clean", scope="ingest")
        origin_aggregates(svc_clean, req, base.isoformat(), end.isoformat(), sections={"summary"})
        assert sum("origin:legacy_requests" in s for s in c_clean.calls) == 1

        # Partial-hour edges around cached completed hours on the same client only query the two partial edge spans.
        _origin_memo.cache.clear()
        calls_before_shift = len(c_clean.calls)
        origin_aggregates(
            svc_clean,
            req,
            (base + timedelta(minutes=30)).isoformat(),
            (end + timedelta(minutes=30)).isoformat(),
            sections={"summary"},
        )
        lr_calls = [s for s in c_clean.calls[calls_before_shift:] if "origin:legacy_requests" in s]
        assert len(lr_calls) == 1
        assert "lr_0_s" in lr_calls[0] and "lr_1_s" in lr_calls[0]

        # Different client misses cache (client token isolation).
        _origin_memo.cache.clear()
        c_other = _RecordingClient(db, real_ch=True)
        origin_aggregates(
            make_ch_test_service(c_other, "svc-lr-clean", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections={"summary"},
        )
        assert sum("origin:legacy_requests" in s for s in c_other.calls) == 1

        _origin_memo.cache.clear()
        invalidate_service_cache("svc-lr-clean", scope="all")
        origin_aggregates(svc_clean, req, base.isoformat(), end.isoformat(), sections={"summary"})
        assert sum("origin:legacy_requests" in s for s in c_clean.calls) == 3

        # Unprojected capture_v1=0 row in a completed hour is detected, suppresses window, and caches True.
        _origin_memo.cache.clear()
        c_gap = _RecordingClient(db, real_ch=True)
        svc_gap = make_ch_test_service(c_gap, "svc-lr-gap", b"")
        g1 = origin_aggregates(svc_gap, req, base.isoformat(), end.isoformat(), sections={"summary"})
        assert g1["has_data"] is False
        assert sum("origin:legacy_requests" in s for s in c_gap.calls) == 1

        _origin_memo.cache.clear()
        g2 = origin_aggregates(svc_gap, req, base.isoformat(), end.isoformat(), sections={"summary"})
        assert g2["has_data"] is False
        assert sum("origin:legacy_requests" in s for s in c_gap.calls) == 1
    finally:
        _close_db(db)


@pytest.mark.parametrize("analyzer", [0, 1])
def test_origin_facts_summary_ts_two_level_state_merge_parity_chdb(tmp_path: Path, analyzer: int) -> None:
    from backend.high_scale.origin import (
        _facts_scope,
        _facts_summary,
        _facts_summary_and_timeseries,
        _facts_timeseries,
    )

    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=2)
    rows = [
        _event(
            base + timedelta(hours=i * 4, minutes=j),
            "/exact",
            ottfb=10_000.0 + i * 7_000.0 + j * 1_500.0,
            ottlb=30_000.0 + i * 9_000.0 + j * 2_000.0 if (i + j) % 3 else None,
            elapsed=60_000.0 + i * 11_000.0 if j % 2 == 0 else None,
            obytes=512 + j * 128 if j != 1 else None,
            ost=502 if j == 0 else 200,
        )
        for i in range(6)
        for j in range(4)
    ]
    rows.append(_event(base + timedelta(hours=10), "/hit-only", ottfb=None, ottlb=None, ost=None, cache="HIT"))
    rows_cap0 = [
        *rows[:-1],
        _event(base + timedelta(hours=10), "/hit-only", ottfb=None, ottlb=None, ost=None, cache="HIT", capture_mask=0),
    ]
    db = _init_db(tmp_path / f"facts-state-a{analyzer}", "svc-state")
    try:
        db.query(f"SET enable_analyzer={analyzer}")
        _seed_dataset(db, "svc-state", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        _seed_dataset(db, "svc-state-cap0", rows_cap0, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        client = _RecordingClient(db, real_ch=True)
        svc = make_ch_test_service(client, "svc-state", b"")
        scope = _facts_scope(svc, base.isoformat(), end.isoformat(), {}, summary_only=True)
        for metric, percentile in (("ttfb", "p50"), ("ttlb", "p95"), ("ttlb", "p99")):
            req = OriginAggregatesRequest(
                bucket_minutes=720, timeseries_metric=metric, timeseries_percentile=percentile
            )
            combined_sum, combined_ts = _facts_summary_and_timeseries(svc, scope, req)
            assert combined_sum == _facts_summary(svc, scope)
            assert combined_ts == _facts_timeseries(svc, scope, req)
            assert combined_sum["_approx"] is False
            assert combined_ts["_approx"] is False

        empty_scope = _facts_scope(
            svc, (end + timedelta(days=1)).isoformat(), (end + timedelta(days=2)).isoformat(), {}, summary_only=True
        )
        req_default = OriginAggregatesRequest(bucket_minutes=720)
        assert _facts_summary_and_timeseries(svc, empty_scope, req_default) == (
            _facts_summary(svc, empty_scope),
            _facts_timeseries(svc, empty_scope, req_default),
        )

        svc_cap0 = make_ch_test_service(client, "svc-state-cap0", b"")
        scope_cap0 = _facts_scope(svc_cap0, base.isoformat(), end.isoformat(), {}, summary_only=True)
        cap0_sum, cap0_ts = _facts_summary_and_timeseries(svc_cap0, scope_cap0, req_default)
        assert cap0_sum["has_data"] is False
        assert cap0_ts["has_data"] is False
    finally:
        _close_db(db)

    combined_sqls = [s for s in client.calls if "origin:facts_summary_ts" in s]
    assert combined_sqls
    for sql in combined_sqls:
        for token in (
            "quantilesExactState(",
            "quantilesExactMerge(",
            "quantilesExactIfState(",
            "quantilesExactIfMerge(",
            "quantileExactIfState(0.5)",
            "quantileExactIfMerge(0.5)",
            "GROUP BY ts_bucket",
            "GROUP BY GROUPING SETS ((ts_bucket), ())",
        ):
            assert token in sql


@pytest.mark.parametrize("analyzer", [0, 1])
def test_origin_facts_dimensions_batch_split_eligible_parity_chdb(tmp_path: Path, analyzer: int) -> None:
    from backend.high_scale.origin import (
        _facts_dimensions_batch,
        _facts_latency_dimension,
        _facts_scope,
        _facts_slow_urls,
        _facts_status_codes,
    )

    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=2)
    rows: list[dict[str, Any]] = []
    for i in range(10):
        rows.append(
            _event(
                base + timedelta(minutes=i),
                "/url-ok",
                ottfb=80_000.0 + i * 2_000.0,
                ost=503 if i < 2 else 200,
                pop="IAD" if i < 5 else "SJC",
                edge=i % 2 == 0,
                oip="203.0.113.10",
            )
        )
    for i in range(9):
        rows.append(
            _event(
                base + timedelta(minutes=20 + i),
                "/url-9",
                ottfb=200_000.0,
                ost=500,
                pop="FRA",
                edge=True,
                oip="203.0.113.9",
            )
        )
    rows.append(_event(base + timedelta(minutes=40), "/one-hit-slow", ottfb=999_000.0, ost=504, oip="203.0.113.1"))
    rows.append(
        _event(
            base + timedelta(hours=1),
            "",
            ottfb=None,
            ottlb=None,
            elapsed=None,
            obytes=None,
            ost=None,
            cache="HIT",
            pop="",
            edge=None,  # type: ignore[arg-type]
            oip="",
        )
    )
    rows_cap0 = [
        *rows[:-1],
        _event(
            base + timedelta(hours=1),
            "",
            ottfb=None,
            ottlb=None,
            elapsed=None,
            obytes=None,
            ost=None,
            cache="HIT",
            pop="",
            edge=None,  # type: ignore[arg-type]
            oip="",
            capture_mask=0,
        ),
    ]

    db = _init_db(tmp_path / f"dims-split-a{analyzer}", "svc-split")
    try:
        db.query(f"SET enable_analyzer={analyzer}")
        _seed_dataset(db, "svc-split", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        _seed_dataset(db, "svc-split-cap0", rows_cap0, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        client = _RecordingClient(db, real_ch=True)
        svc = make_ch_test_service(client, "svc-split", b"")
        scope = _facts_scope(svc, base.isoformat(), end.isoformat(), {})
        req = OriginAggregatesRequest(
            slow_urls_min_requests=10, slow_urls_limit=5, pop_latency_limit=5, ip_health_limit=5
        )
        all_dims = ["url", "status", "edge", "pop", "oip"]
        batched = _facts_dimensions_batch(
            svc, scope, dimensions=all_dims, min_requests=10, slow_limit=5, pop_limit=5, ip_limit=5
        )
        ref_urls = _facts_slow_urls(svc, scope, req)
        ref_status = _facts_status_codes(svc, scope)
        ref_edge = _facts_latency_dimension(svc, scope, marker="edge", dimension="edge")
        ref_pop = _facts_latency_dimension(svc, scope, marker="pop", dimension="pop", limit=5)
        ref_oip = _facts_latency_dimension(svc, scope, marker="oip", dimension="oip", limit=5)

        assert [(r["value"], int(r["requests"]), r["latency_q"]) for r in batched["url"]] == [
            (r["url"], int(r["requests"]), [r["p50_ms"] * 1000.0, r["p95_ms"] * 1000.0, r["p99_ms"] * 1000.0])
            for r in ref_urls["rows"]
        ]
        assert [(r["value"], int(r["requests"])) for r in batched["status"]] == [
            (str(r["status"]), int(r["count"])) for r in ref_status["rows"]
        ]
        assert [(r["value"], int(r["requests"]), r["latency_q"][:2]) for r in batched["edge"]] == [
            (r["value"], int(r["requests"]), r["latency_q"]) for r in ref_edge
        ]
        assert [(r["value"], int(r["requests"]), r["latency_q"][:2]) for r in batched["pop"]] == [
            (r["value"], int(r["requests"]), r["latency_q"]) for r in ref_pop
        ]
        assert [(r["value"], int(r["requests"]), int(r["origin_5xx"]), r["latency_q"][:2]) for r in batched["oip"]] == [
            (r["value"], int(r["requests"]), int(r["origin_5xx"]), r["latency_q"]) for r in ref_oip
        ]
        assert [r["value"] for r in batched["url"]] == ["/url-ok"]
        assert [r["value"] for r in batched["oip"]] == ["203.0.113.10"]
        assert int(batched["oip"][0]["origin_5xx"]) == 2
        assert all(int(r["origin_5xx"]) == 0 and r["latency_q"] == [] for r in batched["status"])

        for subset in (["url", "status"], ["pop", "oip"], ["url", "oip"], ["url"], ["edge", "pop"], ["status"]):
            sub = _facts_dimensions_batch(
                svc, scope, dimensions=subset, min_requests=10, slow_limit=5, pop_limit=5, ip_limit=5
            )
            assert set(sub) == set(subset)
            for dim in subset:
                assert [(r["value"], int(r["requests"])) for r in sub[dim]] == [
                    (r["value"], int(r["requests"])) for r in batched[dim]
                ]

        svc_cap0 = make_ch_test_service(client, "svc-split-cap0", b"")
        scope_cap0 = _facts_scope(svc_cap0, base.isoformat(), end.isoformat(), {})
        for subset in (all_dims, ["url", "status"], ["pop", "oip"], ["url", "oip"], ["url"], ["status"]):
            assert _facts_dimensions_batch(
                svc_cap0, scope_cap0, dimensions=subset, min_requests=10, slow_limit=5, pop_limit=5, ip_limit=5
            ) == {dim: [] for dim in subset}
    finally:
        _close_db(db)

    stage1_sqls = [s for s in client.calls if "origin:facts_dimensions_stage1" in s]
    batch_sqls = [s for s in client.calls if "origin:facts_dimensions_batch" in s]
    assert stage1_sqls
    assert batch_sqls
    full_sql = batch_sqls[0]
    assert "stage1 AS (" not in full_sql
    assert "eligible_url AS (" not in full_sql
    assert "eligible_oip AS (" not in full_sql
    assert "url IN ('/url-ok')" in full_sql
    assert "oip IN ('203.0.113.10')" in full_sql
    assert full_sql.count("countIf(status BETWEEN 500 AND 599)") == 1
    no_oip_sql = next(s for s in batch_sqls if "oip IN (" not in s and "url IN (" in s)
    assert "countIf(status BETWEEN 500 AND 599)" not in no_oip_sql


@pytest.mark.parametrize(
    ("metric", "percentile"),
    [("ttfb", "p50"), ("ttfb", "p95"), ("ttlb", "p95"), ("ttlb", "p99")],
)
def test_origin_summary_ts_reuses_sketch_without_fifth_sum_map(
    tmp_path: Path, metric: Literal["ttfb", "ttlb"], percentile: Literal["p50", "p95", "p99"]
) -> None:
    from backend.high_scale.origin import _origin_summary, _summary_and_timeseries, _timeseries

    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=2)
    rows = [
        _event(
            base + timedelta(hours=i * 6, minutes=j),
            "/a",
            ottfb=10_000.0 + i * 3_000.0 + j * 1_000.0,
            ottlb=30_000.0 + i * 4_000.0 + j * 2_000.0,
            elapsed=60_000.0 + i * 5_000.0,
            obytes=512 + j * 64,
            ost=503 if j == 0 else 200,
        )
        for i in range(4)
        for j in range(3)
    ]
    db = _init_db(tmp_path / f"sum-ts-reuse-{metric}-{percentile}", "svc-pure")
    try:
        _seed_dataset(db, "svc-pure", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        req = OriginAggregatesRequest(
            bucket_minutes=720,
            timeseries_metric=metric,
            timeseries_percentile=percentile,
        )
        client = _RecordingClient(db, real_ch=True)
        svc = make_ch_test_service(client, "svc-pure", b"")
        got_sum, got_ts, got_spans = _summary_and_timeseries(svc, req, base.isoformat(), end.isoformat())
        ref_sum = _origin_summary(svc, base.isoformat(), end.isoformat())
        ref_ts = _timeseries(svc, req, base.isoformat(), end.isoformat())
    finally:
        _close_db(db)

    assert got_sum == ref_sum
    assert got_ts == ref_ts
    assert got_spans is None
    sqls = [s for s in client.calls if "origin:summary_ts" in s]
    assert len(sqls) == 1
    assert sqls[0].count("sumMap(") == 4
    assert "AS value_m" not in sqls[0]
    assert "AS value_q" not in sqls[0]
    assert "AS value_n" not in sqls[0]


def test_origin_summary_ts_non_matching_metric_keeps_value_sketch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.high_scale import origin as hs_origin

    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=1)
    rows = [
        _event(
            base + timedelta(hours=i),
            "/ovh",
            ottfb=10_000.0,
            ottlb=20_000.0,
            elapsed=45_000.0 + i * 5_000.0,
        )
        for i in range(3)
    ]
    db = _init_db(tmp_path / "sum-ts-fallback", "svc-ovh")
    try:
        _seed_dataset(db, "svc-ovh", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        monkeypatch.setattr(hs_origin, "_resolve_timeseries_metric", lambda _req: ("overhead_us", "overhead", 0.5))
        client = _RecordingClient(db, real_ch=True)
        svc = make_ch_test_service(client, "svc-ovh", b"")
        req = OriginAggregatesRequest(bucket_minutes=1440)
        got_sum, got_ts, _ = hs_origin._summary_and_timeseries(svc, req, base.isoformat(), end.isoformat())
        ref_ts = hs_origin._timeseries(svc, req, base.isoformat(), end.isoformat())
    finally:
        _close_db(db)

    assert got_sum["has_data"] is True
    assert got_ts == ref_ts
    sql = next(s for s in client.calls if "origin:summary_ts" in s)
    assert sql.count("sumMap(") == 5
    assert "AS value_m" in sql
    assert "AS value_q" in sql
    assert "AS value_n" in sql


def test_origin_dimensions_batch_skips_legacy_maps_when_precheck_empty(tmp_path: Path) -> None:
    import threading

    from backend.high_scale.origin import _dimensions_batch_rows

    _origin_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=2)
    leg_min = base + timedelta(hours=10)
    rows = [
        *[
            _event(base + timedelta(hours=1, minutes=i), "/hot", ottfb=20_000.0 + i * 1_000.0, oip="203.0.113.10")
            for i in range(12)
        ],
        _event(base + timedelta(hours=2), "/cold", ottfb=90_000.0, oip="203.0.113.20", ost=503, edge=False, pop="SJC"),
    ]
    dim_sections = {"slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"}
    all_dims = ["url", "status", "edge", "pop", "oip"]
    db = _init_db(tmp_path / "dims-skip-leg", "svc-clean")
    try:
        _seed_dataset(db, "svc-clean", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        _seed_dataset(db, "svc-leg", rows, legacy_summary_minutes=set(), legacy_dim_minutes={base + timedelta(hours=2)})
        req = OriginAggregatesRequest(bucket_minutes=1440, slow_urls_min_requests=10)

        c_agg_real = _RecordingClient(db, real_ch=True)
        r_agg_real = origin_aggregates(
            make_ch_test_service(c_agg_real, "svc-clean", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections=dim_sections,
        )
        c_agg_fake = _RecordingClient(db, real_ch=False)
        r_agg_fake = origin_aggregates(
            make_ch_test_service(c_agg_fake, "svc-clean", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections=dim_sections,
        )

        c_empty = _RecordingClient(db, real_ch=True)
        svc_clean_empty = make_ch_test_service(c_empty, "svc-clean", b"")
        g_empty, sp_empty = _dimensions_batch_rows(
            svc_clean_empty,
            dimensions=all_dims,
            start_time=base.isoformat(),
            end_time=end.isoformat(),
            min_requests=10,
            per_dim_limit=100,
            pre_dims_windows=[],
        )
        c_none = _RecordingClient(db, real_ch=True)
        svc_clean_none = make_ch_test_service(c_none, "svc-clean", b"")
        g_none, sp_none = _dimensions_batch_rows(
            svc_clean_none,
            dimensions=all_dims,
            start_time=base.isoformat(),
            end_time=end.isoformat(),
            min_requests=10,
            per_dim_limit=100,
            pre_dims_windows=None,
        )
        c_nonempty = _RecordingClient(db, real_ch=True)
        svc_clean_nonempty = make_ch_test_service(c_nonempty, "svc-clean", b"")
        g_nonempty, sp_nonempty = _dimensions_batch_rows(
            svc_clean_nonempty,
            dimensions=all_dims,
            start_time=base.isoformat(),
            end_time=end.isoformat(),
            min_requests=10,
            per_dim_limit=100,
            pre_dims_windows=[(leg_min, leg_min + timedelta(minutes=1))],
        )

        c_leg = _RecordingClient(db, real_ch=True)
        ev = threading.Event()
        _, sp_leg = _dimensions_batch_rows(
            make_ch_test_service(c_leg, "svc-leg", b""),
            dimensions=all_dims,
            start_time=base.isoformat(),
            end_time=end.isoformat(),
            min_requests=10,
            per_dim_limit=100,
            legacy_event=ev,
            pre_dims_windows=None,
        )
    finally:
        _close_db(db)

    assert _strip_timing(r_agg_real) == _strip_timing(r_agg_fake)
    assert g_empty == g_none == g_nonempty
    assert sp_empty is None and sp_none is None and sp_nonempty is None
    assert [r["value"] for r in g_empty["url"]] == ["/hot"]
    assert [r["value"] for r in g_empty["oip"]] == ["203.0.113.10"]

    for skipped_sql in (
        next(s for s in c_agg_real.calls if "origin:dimensions_batch" in s),
        c_empty.calls[0],
    ):
        assert "countIf(" not in skipped_sql
        assert "minMapIf(" not in skipped_sql
        assert "maxMapIf(" not in skipped_sql
        assert "minMap(" not in skipped_sql
        assert "maxMap(" not in skipped_sql
        assert "grp_legacy_rows" not in skipped_sql
        assert "toUInt64(0) AS legacy_rows" in skipped_sql
        assert "AS legacy_lo_map" in skipped_sql
        assert "AS legacy_hi_map" in skipped_sql

    for fallback_sql in (c_none.calls[0], c_nonempty.calls[0], c_leg.calls[0]):
        assert "countIf(" in fallback_sql
        assert "minMapIf(" in fallback_sql
        assert "maxMapIf(" in fallback_sql
        assert "minMap(grp_legacy_lo_map) OVER ()" in fallback_sql
        assert "maxMap(grp_legacy_hi_map) OVER ()" in fallback_sql

    assert ev.is_set()
    assert sp_leg == [(base + timedelta(hours=2), base + timedelta(hours=2, minutes=1))]


def test_dimensions_batch_eligible_filter_parity(tmp_path: Path) -> None:
    import threading

    from backend.high_scale.origin import _dimensions_batch_rows, _facts_scope_sql

    _origin_memo.cache.clear()
    base = datetime(2026, 12, 29, 10, 0, tzinfo=UTC)
    m_leg = base + timedelta(minutes=1)
    end = base + timedelta(minutes=2)
    rows: list[dict[str, Any]] = []
    # Hot url (12 reqs) and hot oip (12 reqs), borderline url (6 in minute 0 + 5 in minute 1 = 11),
    # tail urls (1 req each), tail oips (1 req each), and a legacy tail url (1 req in m_leg).
    for i in range(12):
        rows.append(_event(base + timedelta(seconds=i), "/hot", oip="203.0.113.10", ottfb=40_000.0 + i, ost=200))
    for i in range(6):
        rows.append(_event(base + timedelta(seconds=20 + i), "/border", oip="203.0.113.99", ottfb=80_000.0, ost=200))
    for i in range(5):
        rows.append(_event(m_leg + timedelta(seconds=i), "/border", oip="203.0.113.99", ottfb=90_000.0, ost=200))
    for t in range(10):
        rows.append(
            _event(base + timedelta(seconds=30 + t), f"/tail/{t}", oip=f"198.51.100.{t}", ottfb=500_000.0, ost=500)
        )
    rows.append(_event(m_leg + timedelta(seconds=30), "/legacy-tail", oip="192.0.2.1", ottfb=300_000.0, ost=200))

    db = _init_db(tmp_path, "svc-elig")
    try:
        _seed_dataset(db, "svc-elig", rows, legacy_summary_minutes=set(), legacy_dim_minutes={m_leg})
        # Reset the poisoned 77777 legacy count on /legacy-tail and 192.0.2.1 so both stay below thresholds.
        db.query(
            "ALTER TABLE origin_minute_dimensions UPDATE requests = 1, w_requests = 1.0 "
            "WHERE value IN ('/legacy-tail', '192.0.2.1') SETTINGS mutations_sync = 1"
        )
        client = _RecordingClient(db, real_ch=True)
        svc = make_ch_test_service(client, "svc-elig", b"")

        # 1. skip_legacy=False with a legacy tail url (requests=1 < 10) must still set legacy_event/spans.
        ev = threading.Event()
        g_leg, sp_leg = _dimensions_batch_rows(
            svc,
            dimensions=["url", "status", "pop", "oip"],
            start_time=base.isoformat(),
            end_time=end.isoformat(),
            min_requests=10,
            per_dim_limit=20,
            legacy_event=ev,
            pre_dims_windows=None,
        )
        leg_sql = client.calls[-1]
        assert "WITH eligible AS (" in leg_sql
        assert ev.is_set()
        assert sp_leg == [(m_leg, end)]
        assert {r["value"] for r in g_leg["url"]} == {"/hot", "/border"}
        assert {r["value"] for r in g_leg["oip"]} == {"203.0.113.10", "203.0.113.99"}

        # 2. hybrid (minute 0 from projection, minute 1 from facts) must retain /border (6 + 5 = 11 >= 10)
        epoch_pairs = [(int(m_leg.timestamp()), int(end.timestamp()))]
        hybrid_facts = _facts_scope_sql(
            svc,
            base.isoformat(),
            end.isoformat(),
            None,
            extra_prewhere=(pk_range_or_expr(epoch_pairs, column="event_timestamp"),),
        )
        client.calls.clear()
        g_hyb, _ = _dimensions_batch_rows(
            svc,
            dimensions=["url", "status", "pop", "oip"],
            start_time=base.isoformat(),
            end_time=end.isoformat(),
            min_requests=10,
            per_dim_limit=20,
            hybrid=(hybrid_facts, epoch_pairs),
        )
        hyb_sql = client.calls[-1]
        assert "eligible AS (" not in hyb_sql
        assert hyb_sql.count("FROM request_facts") == 1
        assert {r["value"] for r in g_hyb["url"]} == {"/hot", "/border"}
        assert {r["value"] for r in g_hyb["oip"]} == {"203.0.113.10", "203.0.113.99"}
        assert {r["value"] for r in g_hyb["status"]} == {"200", "500"}

        # 3. skip_legacy=True on clean table drops all legacy clauses and retains exact rows.
        db.query("DELETE FROM origin_minute_dimensions WHERE semantic_version < 2")
        client.calls.clear()
        g_skip, sp_skip = _dimensions_batch_rows(
            svc,
            dimensions=["url", "status", "pop", "oip"],
            start_time=base.isoformat(),
            end_time=end.isoformat(),
            min_requests=10,
            per_dim_limit=20,
            pre_dims_windows=[],
        )
        skip_sql = client.calls[-1]
        assert "WITH eligible AS (" in skip_sql
        assert "countIf(" not in skip_sql
        assert sp_skip is None
        assert {r["value"] for r in g_skip["url"]} == {"/hot"}
        assert {r["value"] for r in g_skip["oip"]} == {"203.0.113.10"}
    finally:
        _close_db(db)
