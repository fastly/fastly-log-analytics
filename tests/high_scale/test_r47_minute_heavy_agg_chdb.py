"""chDB parity tests for the rolling 1h minute-level heavy aggregate fallback."""

from __future__ import annotations

import json
import re
import threading
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale import aggregate_query as aq
from backend.high_scale.archive import ServingWatermark

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r47-agg"
_BID_VIS = "00000000-0000-4000-8000-000000000001"
_BID_REPUB = "00000000-0000-4000-8000-000000000002"
_BID_PENDING = "00000000-0000-4000-8000-000000000003"
_BID_SUPERSEDED = "00000000-0000-4000-8000-000000000004"
_SQL_DIR = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_HEAVY_DIMS = ("client_ip", "ttl", "age", "asn", "city", "url", "ua", "referer", "digest", "ja3")


def _wm() -> ServingWatermark:
    return ServingWatermark(
        service_id=_SVC,
        domain="request",
        owner_epoch=1,
        coverage_start=datetime(2026, 12, 25, 9, 0, tzinfo=UTC),
        coverage_end=datetime(2026, 12, 25, 12, 0, tzinfo=UTC),
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=None,
        exact=True,
    )


class _ChdbClient:
    enable_hourly_rollups = True

    def __init__(self, db: Any) -> None:
        self._db = db
        self._lock = threading.Lock()
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._http = SimpleNamespace(_transport=SimpleNamespace())

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound_raw = dict(params or {})
        self.calls.append((sql, bound_raw))
        bound = {
            k: v.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if isinstance(v, datetime) else str(v)
            for k, v in bound_raw.items()
        }
        with self._lock:
            raw = str(self._db.query(sql, "JSON", params=bound)).strip()
        return json.loads(raw)["data"] if raw else []


def _agg_v2_ddl() -> str:
    raw = (_SQL_DIR / "request_schema.sql").read_text(encoding="utf-8")
    for chunk in raw.split(";"):
        stmt = chunk.strip()
        if stmt.startswith("CREATE TABLE IF NOT EXISTS request_aggregates_v2\n") or (
            "\nCREATE TABLE IF NOT EXISTS request_aggregates_v2\n" in stmt
        ):
            return re.sub(r"ReplicatedMergeTree\([^)]+\)", "MergeTree()", stmt) + ";"
    raise AssertionError("request_aggregates_v2 DDL not found")


def _seed_db(db: Any, *, enable_analyzer: int) -> None:
    db.query(f"""
        SET max_threads=1;
        SET session_timezone='UTC';
        SET date_time_input_format='best_effort';
        SET enable_analyzer={enable_analyzer};
        {_agg_v2_ddl()}
        CREATE TABLE high_scale_batch_publications (
            service_id String, domain String, generation String, batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64
        ) ENGINE = ReplacingMergeTree(manifest_version)
          ORDER BY (service_id, domain, generation, batch_id);
        INSERT INTO high_scale_batch_publications VALUES
            ('{_SVC}', 'request_aggregate', '1', '{_BID_VIS}', 'visible', 1),
            ('{_SVC}', 'request_aggregate', '1', '{_BID_REPUB}', 'pending', 1),
            ('{_SVC}', 'request_aggregate', '1', '{_BID_REPUB}', 'visible', 2),
            ('{_SVC}', 'request_aggregate', '1', '{_BID_PENDING}', 'pending', 1),
            ('{_SVC}', 'request_aggregate', '1', '{_BID_SUPERSEDED}', 'visible', 1),
            ('{_SVC}', 'request_aggregate', '1', '{_BID_SUPERSEDED}', 'pending', 2);
    """)
    # Rolling 1h window [10:15:00, 11:15:00) spans two partial UTC hours; city is absent, referer is zero-count only.
    rows = [
        # Fast dims + conn_requests bucketing
        ("2026-12-25 10:15:00", "status", "200", 12, 12.0, _BID_VIS, "visible"),
        ("2026-12-25 11:14:00", "status", "404", 3, 0.0, _BID_REPUB, "visible"),
        ("2026-12-25 10:30:00", "cache", "HIT", 9, 9.0, _BID_VIS, "visible"),
        ("2026-12-25 10:30:00", "conn_requests", "25", 4, 4.0, _BID_VIS, "visible"),
        ("2026-12-25 10:45:00", "conn_requests", "3", 2, 2.0, _BID_VIS, "visible"),
        # Weighted + unweighted fallback + ties across both sides of 11:00 boundary
        ("2026-12-25 10:20:00", "url", "/b", 5, 5.0, _BID_VIS, "visible"),
        ("2026-12-25 11:05:00", "url", "/a", 2, 5.0, _BID_REPUB, "visible"),
        ("2026-12-25 10:50:00", "url", "/c", 4, 0.0, _BID_VIS, "visible"),
        ("2026-12-25 11:10:00", "url", "", 1, 1.0, _BID_VIS, "visible"),
        # ua with distinct limit (4) and empty string value
        ("2026-12-25 10:16:00", "ua", "bot-1", 10, 10.0, _BID_VIS, "visible"),
        ("2026-12-25 10:17:00", "ua", "bot-2", 8, 8.0, _BID_VIS, "visible"),
        ("2026-12-25 11:01:00", "ua", "bot-3", 6, 6.0, _BID_REPUB, "visible"),
        ("2026-12-25 11:02:00", "ua", "bot-4", 4, 4.0, _BID_VIS, "visible"),
        ("2026-12-25 11:03:00", "ua", "bot-5", 1, 1.0, _BID_VIS, "visible"),
        # Other heavy dims
        ("2026-12-25 10:25:00", "client_ip", "198.51.100.2", 5, 5.0, _BID_VIS, "visible"),
        ("2026-12-25 11:05:00", "client_ip", "198.51.100.1", 5, 5.0, _BID_REPUB, "visible"),
        ("2026-12-25 10:35:00", "ttl", "300", 7, 7.0, _BID_VIS, "visible"),
        ("2026-12-25 10:35:00", "age", "42", 6, 6.0, _BID_VIS, "visible"),
        ("2026-12-25 10:35:00", "asn", "13335", 11, 11.0, _BID_VIS, "visible"),
        ("2026-12-25 10:35:00", "digest", "sha256:abc", 3, 3.0, _BID_VIS, "visible"),
        ("2026-12-25 10:35:00", "ja3", "ja3-b", 4, 4.0, _BID_VIS, "visible"),
        ("2026-12-25 11:12:00", "ja3", "ja3-a", 4, 4.0, _BID_REPUB, "visible"),
        # Zero-count row to verify -0.0 -> 0.0 normalization
        ("2026-12-25 10:40:00", "referer", "https://zero.example/", 0, 0.0, _BID_VIS, "visible"),
        # Fencing rows that must all be excluded
        ("2026-12-25 10:30:00", "url", "/pending-batch", 999, 999.0, _BID_PENDING, "visible"),
        ("2026-12-25 10:30:00", "url", "/superseded-batch", 888, 888.0, _BID_SUPERSEDED, "visible"),
        ("2026-12-25 10:30:00", "url", "/pending-row", 777, 777.0, _BID_VIS, "pending"),
        ("2026-12-25 10:30:00", "ja3", "ja3-pending", 555, 555.0, _BID_PENDING, "visible"),
        ("2026-12-25 10:30:00", "ua", "bot-superseded", 444, 444.0, _BID_SUPERSEDED, "visible"),
        # Boundary out-of-window rows (strict [start, end))
        ("2026-12-25 10:14:00", "url", "/before-window", 500, 500.0, _BID_VIS, "visible"),
        ("2026-12-25 11:15:00", "url", "/at-end", 600, 600.0, _BID_VIS, "visible"),
    ]
    db.query(
        "INSERT INTO request_aggregates_v2 "
        "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state, w_request_count) VALUES "
        + ", ".join(f"('{_SVC}', '{ts}', '{d}', '{v}', {c}, '{bid}', '{st}', {w})" for ts, d, v, c, w, bid, st in rows)
    )


def _reference_union_results(
    client: _ChdbClient,
    *,
    dims: tuple[str, ...],
    limits: dict[str, int],
    start: datetime,
    end: datetime,
) -> dict[str, tuple[int, tuple[tuple[str, int], ...]]]:
    metric = "if(w_request_count > 0, w_request_count, toFloat64(request_count))"
    fence = (
        "publication_state='visible' AND batch_id IN ("
        "SELECT batch_id FROM high_scale_batch_publications "
        "WHERE service_id={service_id:String} AND domain='request_aggregate' "
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
    )
    params: dict[str, Any] = {"service_id": _SVC, "start": start, "end": end}
    branches: list[str] = []
    for idx, dim in enumerate(dims):
        key = f"ref_d_{idx}"
        params[key] = dim
        branches.append(
            f"(SELECT {{{key}:String}} AS dimension, value, sum({metric}) AS aggregate_count, "
            f"sum(sum({metric})) OVER () AS dim_total "
            "FROM request_aggregates_v2 AS src "
            f"WHERE service_id={{service_id:String}} AND bucket_start >= {{start:DateTime64(3)}} "
            f"AND bucket_start < {{end:DateTime64(3)}} AND {fence} AND src.dimension={{{key}:String}} "
            f"GROUP BY value ORDER BY aggregate_count DESC, value ASC LIMIT {limits[dim]})"
        )
    rows = client.execute(" UNION ALL ".join(branches), params)
    out: dict[str, tuple[int, tuple[tuple[str, int], ...]]] = {d: (0, ()) for d in dims}
    totals: dict[str, int] = {}
    tops: dict[str, list[tuple[str, int]]] = {d: [] for d in dims}
    for row in rows:
        d = str(row["dimension"])
        totals[d] = max(0, int(round(float(row["dim_total"]))))
        tops[d].append((str(row["value"]), max(0, int(round(float(row["aggregate_count"]))))))
    for d in dims:
        out[d] = (totals.get(d, 0), tuple(tops[d]))
    return out


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_rolling_1h_minute_heavy_single_scan_mixed_limits_parity(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    start = datetime(2026, 12, 25, 10, 15, 0, tzinfo=UTC)
    end = datetime(2026, 12, 25, 11, 15, 0, tzinfo=UTC)
    limits = {d: (4 if d == "ua" else 2) for d in _HEAVY_DIMS}
    with Session() as db:
        _seed_db(db, enable_analyzer=enable_analyzer)
        client = _ChdbClient(db)
        assert aq.can_use_hourly_rollup(client, "request", start, end) is None
        expected = _reference_union_results(client, dims=_HEAVY_DIMS, limits=limits, start=start, end=end)
        client.calls.clear()

        res = aq.query_clickhouse_aggregates_batch(
            client,
            service_id=_SVC,
            domain="request",
            dimensions=["status", "cache", "conn_requests", *_HEAVY_DIMS],
            start=start,
            end=end,
            watermark=_wm(),
            limits=limits,
        )

    heavy_sql = next(sql for sql, _ in client.calls if "groupArraySortedIf(" in sql)
    assert heavy_sql.count("FROM request_aggregates_v2 ") == 1
    assert heavy_sql.count("FROM high_scale_batch_publications ") == 1
    assert "UNION ALL" not in heavy_sql
    assert "row_number() OVER (PARTITION BY dimension" not in heavy_sql
    assert "PREWHERE" not in heavy_sql

    for dim in _HEAVY_DIMS:
        assert (res[dim].request_count, res[dim].top_values) == expected[dim], dim

    assert res["url"].request_count == 15
    assert res["url"].top_values == (("/a", 5), ("/b", 5))
    assert res["ua"].request_count == 29
    assert res["ua"].top_values == (("bot-1", 10), ("bot-2", 8), ("bot-3", 6), ("bot-4", 4))
    assert res["client_ip"].top_values == (("198.51.100.1", 5), ("198.51.100.2", 5))
    assert res["ja3"].top_values == (("ja3-a", 4), ("ja3-b", 4))
    assert res["referer"].request_count == 0
    assert res["referer"].top_values == (("https://zero.example/", 0),)
    assert res["city"].request_count == 0
    assert res["city"].top_values == ()
    assert res["status"].request_count == 15
    assert res["cache"].request_count == 9
    assert res["conn_requests"].top_values == (("21+", 4), ("2\u20135", 2))


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_rolling_1h_minute_heavy_uniform_and_single_dim_paths(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    start = datetime(2026, 12, 25, 10, 15, 0, tzinfo=UTC)
    end = datetime(2026, 12, 25, 11, 15, 0, tzinfo=UTC)
    with Session() as db:
        _seed_db(db, enable_analyzer=enable_analyzer)
        client = _ChdbClient(db)
        uniform_res = aq.query_clickhouse_aggregates_batch(
            client,
            service_id=_SVC,
            domain="request",
            dimensions=["url", "client_ip", "ja3"],
            start=start,
            end=end,
            watermark=_wm(),
            limits={"url": 2, "client_ip": 2, "ja3": 2},
        )
        uniform_sql = client.calls[-1][0]
        assert uniform_sql.count("FROM request_aggregates_v2 ") == 1
        assert uniform_sql.count("FROM high_scale_batch_publications ") == 1
        assert "groupArraySorted(2)((-item_count, value))" in uniform_sql
        assert "groupArraySortedIf" not in uniform_sql
        assert uniform_res["url"].top_values == (("/a", 5), ("/b", 5))
        assert uniform_res["client_ip"].top_values == (("198.51.100.1", 5), ("198.51.100.2", 5))
        assert uniform_res["ja3"].top_values == (("ja3-a", 4), ("ja3-b", 4))

        client.calls.clear()
        single_res = aq.query_clickhouse_aggregates_batch(
            client,
            service_id=_SVC,
            domain="request",
            dimensions=["status", "ua"],
            start=start,
            end=end,
            watermark=_wm(),
            limits={"ua": 3},
        )
        assert any("LIMIT 3" in sql and "src.dimension={mdim_0:String}" in sql for sql, _ in client.calls)
        assert single_res["status"].request_count == 15
        assert single_res["ua"].request_count == 29
        assert single_res["ua"].top_values == (("bot-1", 10), ("bot-2", 8), ("bot-3", 6))


def _reference_fast_row_number_results(
    client: _ChdbClient,
    *,
    dims: tuple[str, ...],
    limits: dict[str, int],
    start: datetime,
    end: datetime,
    include_conn_case: bool,
) -> dict[str, tuple[int, tuple[tuple[str, int], ...]]]:
    metric = aq._REQUEST_AGG_WEIGHT
    val_sql = aq._bucketed_dim_value_sql() if include_conn_case else "value"
    fence = (
        "publication_state='visible' AND batch_id IN ("
        "SELECT batch_id FROM high_scale_batch_publications "
        "WHERE service_id={service_id:String} AND domain='request_aggregate' "
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
    )
    params: dict[str, Any] = {"service_id": _SVC, "start": start, "end": end}
    phs: list[str] = []
    when_parts: list[str] = []
    for idx, dim in enumerate(dims):
        key = f"rf_d_{idx}"
        params[key] = dim
        phs.append(f"{{{key}:String}}")
        if limits[dim] != 10:
            when_parts.append(f"WHEN {{{key}:String}} THEN {limits[dim]}")
    lim_expr = f"CASE dimension {' '.join(when_parts)} ELSE 10 END" if when_parts else "10"
    sql = (
        "SELECT dimension, value, aggregate_count, dim_total FROM ("
        f"SELECT dimension, {val_sql} AS value, sum({metric}) AS aggregate_count, "
        f"sum(sum({metric})) OVER (PARTITION BY dimension) AS dim_total, "
        f"row_number() OVER (PARTITION BY dimension ORDER BY sum({metric}) DESC, value ASC) AS _rn "
        "FROM request_aggregates_v2 "
        f"WHERE service_id={{service_id:String}} AND dimension IN ({', '.join(phs)}) "
        f"AND bucket_start >= {{start:DateTime64(3)}} AND bucket_start < {{end:DateTime64(3)}} AND {fence} "
        "GROUP BY dimension, value"
        f") WHERE _rn <= {lim_expr} ORDER BY dimension ASC, aggregate_count DESC, value ASC"
    )
    rows = client.execute(sql, params)
    totals: dict[str, int] = {}
    tops: dict[str, list[tuple[str, int]]] = {d: [] for d in dims}
    for row in rows:
        d = str(row["dimension"])
        totals[d] = max(0, int(round(float(row["dim_total"]))))
        tops[d].append((str(row["value"]), max(0, int(round(float(row["aggregate_count"]))))))
    return {d: (totals.get(d, 0), tuple(tops[d])) for d in dims}


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_rolling_1h_minute_fast_dims_parity_and_conn_requests_edges(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    from backend.high_scale import dashboard as hs_dashboard

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    start = datetime(2026, 12, 25, 10, 15, 0, tzinfo=UTC)
    end = datetime(2026, 12, 25, 11, 15, 0, tzinfo=UTC)
    with Session() as db:
        _seed_db(db, enable_analyzer=enable_analyzer)
        extra_rows = [
            ("2026-12-25 10:20:00", "status", "201", 6, 6.0, _BID_VIS, "visible"),
            ("2026-12-25 10:21:00", "status", "301", 6, 6.0, _BID_REPUB, "visible"),
            ("2026-12-25 10:22:00", "status", "500", 1, 1.0, _BID_VIS, "visible"),
            ("2026-12-25 10:23:00", "cache", "MISS", 4, 4.0, _BID_VIS, "visible"),
            ("2026-12-25 10:24:00", "cache", "PASS", 4, 4.0, _BID_VIS, "visible"),
            ("2026-12-25 10:25:00", "country", "US", 7, 7.0, _BID_VIS, "visible"),
            ("2026-12-25 10:26:00", "country", "CA", 5, 5.0, _BID_VIS, "visible"),
            ("2026-12-25 10:27:00", "country", "DE", 5, 5.0, _BID_REPUB, "visible"),
            ("2026-12-25 10:28:00", "country", "FR", 2, 2.0, _BID_VIS, "visible"),
            ("2026-12-25 10:29:00", "method", "GET", 0, 0.0, _BID_VIS, "visible"),
        ]
        conn_edges = [
            ("1", 1),
            ("2", 2),
            ("5", 3),
            ("6", 4),
            ("20", 5),
            ("21", 6),
            ("21+", 7),
            ("2-5", 2),
            ("2\u20135", 1),
            ("6-20", 3),
            ("6\u201320", 1),
            ("", 2),
            ("0", 3),
            ("-", 4),
            ("-5", 1),
            ("?", 2),
            ("null", 1),
            ("NULL", 1),
            ("none", 1),
            ("None", 1),
            ("N/A", 1),
            ("n/a", 1),
            ("unknown", 1),
            ("Unknown", 1),
            ("(none)", 1),
            ("abc", 2),
            ("999999", 3),
            (" 3 ", 1),
            ("3.4", 1),
            ("20.6", 1),
        ]
        extra_rows.extend(
            ("2026-12-25 10:32:00", "conn_requests", val, cnt, float(cnt), _BID_VIS, "visible")
            for val, cnt in conn_edges
        )
        db.query(
            "INSERT INTO request_aggregates_v2 "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state, w_request_count) VALUES "
            + ", ".join(
                f"('{_SVC}', '{ts}', '{d}', '{v}', {c}, '{bid}', '{st}', {w})" for ts, d, v, c, w, bid, st in extra_rows
            )
        )
        client = _ChdbClient(db)

        # 1. Mixed limits without conn_requests skip the conn_requests CASE and use groupArraySortedIf.
        fast_dims = ("status", "cache", "country", "method")
        fast_limits = {"status": 2, "cache": 2, "country": 3, "method": 1}
        expected_fast = _reference_fast_row_number_results(
            client, dims=fast_dims, limits=fast_limits, start=start, end=end, include_conn_case=False
        )
        client.calls.clear()
        fast_res = aq.query_clickhouse_aggregates_batch(
            client,
            service_id=_SVC,
            domain="request",
            dimensions=list(fast_dims),
            start=start,
            end=end,
            watermark=_wm(),
            limits=fast_limits,
        )
        assert len(client.calls) == 1
        fast_sql = client.calls[0][0]
        assert "groupArraySortedIf(" in fast_sql
        assert "row_number()" not in fast_sql
        assert "conn_requests" not in fast_sql
        for dim in fast_dims:
            assert (fast_res[dim].request_count, fast_res[dim].top_values) == expected_fast[dim], dim

        # 2. Mixed limits with conn_requests preserve exact bucketed counts including invalid/sentinel edges.
        conn_dims = ("status", "country", "conn_requests")
        conn_limits = {"status": 2, "country": 3, "conn_requests": 10}
        expected_conn = _reference_fast_row_number_results(
            client, dims=conn_dims, limits=conn_limits, start=start, end=end, include_conn_case=True
        )
        client.calls.clear()
        conn_res = aq.query_clickhouse_aggregates_batch(
            client,
            service_id=_SVC,
            domain="request",
            dimensions=list(conn_dims),
            start=start,
            end=end,
            watermark=_wm(),
            limits=conn_limits,
        )
        assert len(client.calls) == 1
        assert "groupArraySortedIf(" in client.calls[0][0]
        assert "row_number()" not in client.calls[0][0]
        for dim in conn_dims:
            assert (conn_res[dim].request_count, conn_res[dim].top_values) == expected_conn[dim], dim

        # 3. Small total skips pass1 pigeonhole and falls back directly with exact parity (seed*4=400 >= 490/3).
        ip_rows = [
            ("2026-12-25 10:20:00", "client_ip", "198.51.100.10", 150, 0.0, _BID_VIS, "visible"),
            ("2026-12-25 10:25:00", "client_ip", "198.51.100.11", 1, 160.0, _BID_REPUB, "visible"),
            ("2026-12-25 10:25:00", "client_ip", "198.51.100.12", 50, 0.0, _BID_VIS, "visible"),
            ("2026-12-25 10:20:00", "client_ip", "198.51.100.12", 120, 0.0, _BID_VIS, "visible"),
            ("2026-12-25 10:20:00", "client_ip", "198.51.100.99", 999, 0.0, _BID_PENDING, "visible"),
        ]
        db.query(
            "INSERT INTO request_aggregates_v2 "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state, w_request_count) VALUES "
            + ", ".join(
                f"('{_SVC}', '{ts}', '{d}', '{v}', {c}, '{bid}', '{st}', {w})" for ts, d, v, c, w, bid, st in ip_rows
            )
        )
        client.calls.clear()
        small_ip_resp = hs_dashboard._query_client_ip_aggregate(
            client,
            service_id=_SVC,
            start=start,
            end=end,
            watermark=_wm(),
            limit=3,
        )
        assert any("GROUPING SETS ((is_heavy, val_key), ())" in sql for sql, _ in client.calls)
        assert not any("AND value IN (" in sql for sql, _ in client.calls)
        assert small_ip_resp.request_count == 490
        assert small_ip_resp.top_values == (("198.51.100.12", 170), ("198.51.100.11", 160), ("198.51.100.10", 150))

        # 4. Larger total runs pass1 PREWHERE + pass2 exact lookup for weighted and unweighted heavy rows.
        heavy_ip_rows = [
            ("2026-12-25 10:20:00", "client_ip", "198.51.100.20", 600, 0.0, _BID_VIS, "visible"),
            ("2026-12-25 10:25:00", "client_ip", "198.51.100.21", 1, 700.0, _BID_REPUB, "visible"),
            ("2026-12-25 10:25:00", "client_ip", "198.51.100.22", 50, 0.0, _BID_VIS, "visible"),
            ("2026-12-25 10:20:00", "client_ip", "198.51.100.22", 500, 0.0, _BID_VIS, "visible"),
            ("2026-12-25 10:20:00", "client_ip", "198.51.100.99", 9999, 0.0, _BID_PENDING, "visible"),
        ]
        db.query(
            "INSERT INTO request_aggregates_v2 "
            "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state, w_request_count) VALUES "
            + ", ".join(
                f"('{_SVC}', '{ts}', '{d}', '{v}', {c}, '{bid}', '{st}', {w})"
                for ts, d, v, c, w, bid, st in heavy_ip_rows
            )
        )
        client.calls.clear()
        ip_resp = hs_dashboard._query_client_ip_aggregate(
            client,
            service_id=_SVC,
            start=start,
            end=end,
            watermark=_wm(),
            limit=3,
        )
        pass1_sql = next(sql for sql, _ in client.calls if "ph_seed" in sql)
        assert "GROUPING SETS ((is_heavy, val_key), ())" in pass1_sql
        assert any("AND value IN (" in sql for sql, _ in client.calls)
        assert ip_resp.request_count == 2340
        assert ip_resp.top_values == (("198.51.100.21", 700), ("198.51.100.20", 600), ("198.51.100.22", 550))


def test_minute_grouped_top_query_handles_uint64_cmcd_metric() -> None:
    from chdb.session import Session

    ddl = (_SQL_DIR / "cmcd_aggregate_schema.sql").read_text(encoding="utf-8")
    ddl = re.sub(r"ReplicatedMergeTree\([^)]+\)", "MergeTree()", ddl)
    start = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    end = datetime(2026, 12, 25, 10, 5, tzinfo=UTC)
    wm = ServingWatermark(_SVC, "cmcd", 1, start, end, None, None, None, True)
    with Session() as db:
        db.query("SET max_threads=1; SET session_timezone='UTC'; " + ddl)
        db.query(f"""
            CREATE TABLE high_scale_batch_publications (
                service_id String, domain String, generation String, batch_id UUID,
                publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64
            ) ENGINE = ReplacingMergeTree(manifest_version)
              ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES ('{_SVC}', 'cmcd_aggregate', '1', '{_BID_VIS}', 'visible', 1);
            INSERT INTO cmcd_aggregates VALUES
                ('{_SVC}', '2026-12-25 10:01:00', 'cmcd_session', 's1', 5, 1, '{_BID_VIS}', 'visible'),
                ('{_SVC}', '2026-12-25 10:01:00', 'cmcd_session', 's0', 0, 1, '{_BID_VIS}', 'visible'),
                ('{_SVC}', '2026-12-25 10:01:00', 'cmcd_object_type', 'v', 3, 1, '{_BID_VIS}', 'visible');
        """)
        client = _ChdbClient(db)
        res = aq.query_clickhouse_aggregates_batch(
            client,
            service_id=_SVC,
            domain="cmcd",
            dimensions=["cmcd_session", "cmcd_object_type"],
            start=start,
            end=end,
            watermark=wm,
            limits={"cmcd_session": 5, "cmcd_object_type": 2},
        )
    assert any("groupArraySortedIf(" in sql for sql, _ in client.calls)
    assert res["cmcd_session"].request_count == 5
    assert res["cmcd_session"].top_values == (("s1", 5), ("s0", 0))
    assert res["cmcd_object_type"].request_count == 3
    assert res["cmcd_object_type"].top_values == (("v", 3),)
