"""Round 12 parity, edge-case, and concurrency tests for exact client_ip pigeonhole Top-N and stale extent coalescing."""

from __future__ import annotations

import json
import re
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest

from backend.high_scale import aggregate_query as aq
from backend.high_scale import dashboard as hs_dashboard
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.ingest_controller import HighScaleService

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r12-ip"
_BID_VIS = "00000000-0000-4000-8000-000000000001"
_BID_PEND = "00000000-0000-4000-8000-000000000099"
_SQL_DIR = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_BASE = datetime(2026, 12, 20, 0, 0, 0, tzinfo=UTC)


def _wm(service_id: str = _SVC) -> ServingWatermark:
    return ServingWatermark(
        service_id=service_id,
        domain="request",
        owner_epoch=1,
        coverage_start=_BASE,
        coverage_end=_BASE + timedelta(hours=26),
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=None,
        exact=True,
    )


def _standalone_ddl(filename: str, tables: tuple[str, ...]) -> str:
    raw = (_SQL_DIR / filename).read_text(encoding="utf-8")
    stmts: list[str] = []
    for chunk in raw.split(";"):
        stmt = chunk.strip()
        if any(
            stmt.startswith(f"CREATE TABLE IF NOT EXISTS {tbl}\n") or f"\nCREATE TABLE IF NOT EXISTS {tbl}\n" in stmt
            for tbl in tables
        ):
            stmt = re.sub(
                r"ReplicatedReplacingMergeTree\(([^)]*)\)\s*\([^)]*\)",
                r"ReplacingMergeTree(\1)",
                stmt,
            )
            stmt = re.sub(r"ReplicatedMergeTree\([^)]+\)", "MergeTree()", stmt)
            stmts.append(stmt)
    assert len(stmts) == len(tables)
    return ";\n".join(stmts) + ";"


class _ChdbClient:
    enable_hourly_rollups = True

    def __init__(self, db: Any) -> None:
        self._db = db
        self._lock = threading.Lock()
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._http = SimpleNamespace(_transport=SimpleNamespace())

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound_raw = dict(params or {})
        bound = {
            k: v.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if isinstance(v, datetime) else str(v)
            for k, v in bound_raw.items()
        }
        with self._lock:
            self.calls.append((sql, bound_raw))
            raw = str(self._db.query(sql, "JSON", params=bound)).strip()
        return json.loads(raw)["data"] if raw else []


def _init_db(db: Any, *, enable_analyzer: int = 1) -> None:
    ddl = _standalone_ddl(
        "request_schema.sql",
        (
            "request_aggregates_v2",
            "request_aggregates_1h_v2",
            "request_aggregates_1h_v2_marker",
            "request_aggregates_1h_v2_dirty",
        ),
    )
    db.query(f"""
        SET max_threads=1;
        SET session_timezone='UTC';
        SET date_time_input_format='best_effort';
        SET enable_analyzer={enable_analyzer};
        {ddl}
        CREATE TABLE high_scale_batch_publications (
            service_id String, domain String, generation String, batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64
        ) ENGINE = ReplacingMergeTree(manifest_version)
          ORDER BY (service_id, domain, generation, batch_id);
        INSERT INTO high_scale_batch_publications VALUES
            ('{_SVC}', 'request_aggregate', '1', '{_BID_VIS}', 'visible', 1),
            ('{_SVC}', 'request_aggregate', '1', '{_BID_PEND}', 'pending', 1);
    """)


def _insert_clean_hours(
    db: Any,
    rows: list[tuple[int, str, str, int, float, int]],
    markers: dict[int, int],
) -> None:
    if rows:
        values_sql = ", ".join(
            f"('{_SVC}', '{(_BASE + timedelta(hours=h)).strftime('%Y-%m-%d %H:%M:%S')}', "
            f"'{dim}', '{val.replace(chr(92), chr(92) * 2).replace(chr(39), chr(92) + chr(39))}', "
            f"{rc}, {gen}, {wc})"
            for h, dim, val, rc, wc, gen in rows
        )
        db.query(
            "INSERT INTO request_aggregates_1h_v2 "
            "(service_id, bucket_start, dimension, value, request_count, generation, w_request_count) VALUES "
            + values_sql
        )
    if markers:
        marker_sql = ", ".join(
            f"('{_SVC}', '{(_BASE + timedelta(hours=h)).strftime('%Y-%m-%d %H:%M:%S')}', {gen}, 'dig', 1, 1, 1000, 1.0)"
            for h, gen in sorted(markers.items())
        )
        db.query("INSERT INTO request_aggregates_1h_v2_marker VALUES " + marker_sql)


def _insert_minute_rows(db: Any, rows: list[tuple[datetime, str, str, int, float, str, str]]) -> None:
    if not rows:
        return
    values_sql = ", ".join(
        f"('{_SVC}', '{ts.strftime('%Y-%m-%d %H:%M:%S')}', '{dim}', "
        f"'{val.replace(chr(92), chr(92) * 2).replace(chr(39), chr(92) + chr(39))}', "
        f"{rc}, '{bid}', '{state}', {wc})"
        for ts, dim, val, rc, wc, bid, state in rows
    )
    db.query(
        "INSERT INTO request_aggregates_v2 "
        "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state, w_request_count) VALUES "
        + values_sql
    )


def _exact_full_rollup_reference(
    db: Any, start: datetime, end: datetime, limit: int
) -> tuple[int, tuple[tuple[str, int], ...]]:
    client = _ChdbClient(db)
    h_start, h_end = aq.ceil_utc_hour(start), aq.floor_utc_hour(end)
    plan = aq._resolve_hourly_rollup_plan(client, _SVC, h_start, h_end)
    assert plan is not None
    cte = aq._hourly_rollup_plan_cte(plan)
    pair_ref = aq._CLEAN_PAIRS_REF if plan.clean_pairs else None
    edge_clause = aq._hourly_edge_time_clause(start, end, h_start, h_end)
    fence = aq.visible_publication_fence_sql("request_aggregate")
    params = {
        "service_id": _SVC,
        "dimension": "client_ip",
        "start": start,
        "end": end,
        **aq.hourly_rollup_params(h_start, h_end),
    }
    union = aq._hourly_rollup_v2_sql(
        select=f"value, sum({aq._REQUEST_AGG_WEIGHT}) AS agg_cnt",
        where="dimension={dimension:String}",
        group_by="value",
        plan=plan,
        clean_pairs_sql=pair_ref,
    )
    if edge_clause is not None:
        union += (
            f" UNION ALL SELECT value, sum({aq._REQUEST_AGG_WEIGHT}) AS agg_cnt FROM request_aggregates_v2 "
            f"WHERE service_id={{service_id:String}} AND dimension={{dimension:String}} "
            f"AND {edge_clause} AND {fence} GROUP BY value"
        )
    tot_rows = client.execute(f"{cte}SELECT sum(agg_cnt) AS total_count FROM ({union})", params)
    top_rows = client.execute(
        f"{cte}SELECT value, sum(agg_cnt) AS aggregate_count FROM ({union}) "
        f"GROUP BY value ORDER BY aggregate_count DESC, value ASC LIMIT {limit}",
        params,
    )
    return (
        aq._rounded_non_neg_int(tot_rows[0]["total_count"]),
        tuple((str(r["value"]), aq._rounded_non_neg_int(r["aggregate_count"])) for r in top_rows),
    )


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_pigeonhole_edge_cases_match_exact_full_query(monkeypatch: pytest.MonkeyPatch, enable_analyzer: int) -> None:
    from chdb.session import Session

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    clean_rows: list[tuple[int, str, str, int, float, int]] = []
    markers = {h: 200 for h in range(24)}

    for h in range(24):
        # Multi-generation trap: stale gen 100 has huge counts and must be ignored completely.
        clean_rows.append((h, "client_ip", "198.51.100.250", 9999, 9999.0, 100))
        # Edge case 1a: 99 in every clean hour (2376 total) — never enters Pass 1 clean.
        clean_rows.append((h, "client_ip", "10.0.0.99", 99, 99.0, 200))
        # Edge case 1b: 100 in hour 0 + 99 in 23 hours (2377 total) — enters Pass 1 with ub=2400 < M.
        clean_rows.append((h, "client_ip", "10.0.0.100", 100 if h == 0 else 99, 100.0 if h == 0 else 99.0, 200))
        # Edge case 1c: 101 in hour 0 + 99 in 23 hours (2378 total) — ub=2401 == M, must enter Pass 2 and lose tie.
        clean_rows.append((h, "client_ip", "10.0.0.101", 101 if h == 0 else 99, 101.0 if h == 0 else 99.0, 200))
        # Edge case 2a: 0 clean rows >= 100 (99 each hour = 2376), boosted by dirty_w = 500 -> 2876.
        clean_rows.append((h, "client_ip", "10.0.0.200", 99, 99.0, 200))
        # Edge case 2b: seen in Pass 1 clean with 105*24=2520 plus small dirty_w=40 (< D=100) -> 2560.
        clean_rows.append((h, "client_ip", "10.0.0.201", 105, 105.0, 200))
        # Edge case 3: Tie-breakers at exact M=2401 (value ASC must choose 10.0.0.01 over 10.0.0.09).
        clean_rows.append((h, "client_ip", "10.0.0.01", 101 if h == 0 else 100, 101.0 if h == 0 else 100.0, 200))
        clean_rows.append((h, "client_ip", "10.0.0.09", 101 if h == 0 else 100, 101.0 if h == 0 else 100.0, 200))
        # Edge case 5: Fractional weights (99.5 omitted in Pass 1 vs 100.5 included in Pass 1).
        clean_rows.append((h, "client_ip", "10.0.1.99", 99, 99.5, 200))
        clean_rows.append((h, "client_ip", "10.0.1.105", 100, 100.5, 200))
        # Special SQL characters & empty IP.
        clean_rows.append((h, "client_ip", "ip'quote\\slash", 110, 110.0, 200))
        clean_rows.append((h, "client_ip", "", 111, 111.0, 200))
        # High ranker pushing M cleanly above S*24 + D = 2500 (for clean+dirty tests).
        clean_rows.append((h, "client_ip", "203.0.113.10", 120, 120.0, 200))
        clean_rows.append((h, "client_ip", "203.0.113.20", 115, 115.0, 200))
        clean_rows.append((h, "client_ip", "203.0.113.30", 112, 112.0, 200))
        # Clear top-N threshold with a low value of 2501 when dirty is absent (limit=7).
        clean_rows.append((h, "client_ip", "203.0.113.40", 109, 109.0, 200))
        clean_rows.append((h, "client_ip", "203.0.113.50", 108, 108.0, 200))

    start = _BASE
    end = _BASE + timedelta(hours=24)

    with Session() as db:
        _init_db(db, enable_analyzer=enable_analyzer)
        _insert_clean_hours(db, clean_rows, markers)

        # Case A: Clean-only 24h window with limit=10 so M=2401 and unseen_ub=2400.
        expected_tot, expected_top = _exact_full_rollup_reference(db, start, end, 10)
        client = _ChdbClient(db)
        resp = aq.query_clickhouse_aggregate(
            client,
            aq.AggregateRequest(service_id=_SVC, domain="request", start=start, end=end, dimension="client_ip"),
            watermark=_wm(),
            limit=10,
        )
        assert resp.request_count == expected_tot
        assert resp.top_values == expected_top
        assert any("ph_seed" in p for _, p in client.calls)
        assert not any("ph_dirty_seed" in p for _, p in client.calls)
        # 10.0.0.101 has ub=2401 == M so it must be verified in Pass 2 clean; 10.0.0.100 (ub=2400) must not.
        pass2_clean_sql = [sql for sql, _ in client.calls if "clean_w" in sql]
        assert len(pass2_clean_sql) == 1
        assert "10.0.0.101" in pass2_clean_sql[0]
        assert "10.0.0.100" not in pass2_clean_sql[0]
        assert "10.0.0.01" in [ip for ip, _ in resp.top_values]
        assert "10.0.0.09" not in [ip for ip, _ in resp.top_values]
        assert "198.51.100.250" not in [ip for ip, _ in resp.top_values]

        # Case B: Add 1 dirty hour (hour 24) + partial edge [25:00, 25:30), including pending batch that must be excluded.
        dirty_rows = [
            (_BASE + timedelta(hours=24, minutes=5), "client_ip", "10.0.0.200", 520, 520.0, _BID_VIS, "visible"),
            (_BASE + timedelta(hours=24, minutes=10), "client_ip", "10.0.0.201", 40, 40.0, _BID_VIS, "visible"),
            (_BASE + timedelta(hours=24, minutes=15), "client_ip", "10.0.0.250", 9999, 9999.0, _BID_PEND, "pending"),
            (_BASE + timedelta(hours=25, minutes=10), "client_ip", "10.0.0.201", 30, 30.0, _BID_VIS, "visible"),
            (_BASE + timedelta(hours=25, minutes=10), "client_ip", "203.0.113.10", 5, 5.0, _BID_VIS, "visible"),
            (_BASE + timedelta(hours=25, minutes=10), "client_ip", "10.0.0.251", 8888, 8888.0, _BID_PEND, "pending"),
        ]
        _insert_minute_rows(db, dirty_rows)
        end_dirty = _BASE + timedelta(hours=25, minutes=30)

        expected_tot_d, expected_top_d = _exact_full_rollup_reference(db, start, end_dirty, 9)
        client_d = _ChdbClient(db)
        resp_d = aq.query_clickhouse_aggregate(
            client_d,
            aq.AggregateRequest(service_id=_SVC, domain="request", start=start, end=end_dirty, dimension="client_ip"),
            watermark=_wm(),
            limit=9,
        )
        assert resp_d.request_count == expected_tot_d
        assert resp_d.top_values == expected_top_d
        assert any("ph_seed" in p for _, p in client_d.calls)
        assert any("ph_dirty_seed" in p for _, p in client_d.calls)
        # 10.0.0.200 (2376 clean + 520 dirty = 2896) must lead.
        assert resp_d.top_values[0] == ("10.0.0.200", 2896)
        # 10.0.0.201 (2520 clean + 40 dirty + 30 edge = 2590) must include both sub-D dirty and edge counts.
        assert ("10.0.0.201", 2590) in resp_d.top_values
        assert "10.0.0.250" not in [ip for ip, _ in resp_d.top_values]
        assert "10.0.0.251" not in [ip for ip, _ in resp_d.top_values]


def test_pigeonhole_falls_back_on_quiet_window_many_dirty_hours_and_control_chars(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from chdb.session import Session

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    markers = {h: 100 for h in range(24)}
    quiet_rows = [(h, "client_ip", "192.0.2.1", 10, 10.0, 100) for h in range(24)]
    quiet_rows += [(h, "client_ip", "192.0.2.2", 5, 5.0, 100) for h in range(24)]

    with Session() as db:
        _init_db(db, enable_analyzer=1)
        _insert_clean_hours(db, quiet_rows, markers)

        # Quiet window: S * 24 = 2400 >= M (240) -> falls back to exact full scan.
        client_q = _ChdbClient(db)
        resp_q = aq.query_clickhouse_aggregate(
            client_q,
            aq.AggregateRequest(
                service_id=_SVC,
                domain="request",
                start=_BASE,
                end=_BASE + timedelta(hours=24),
                dimension="client_ip",
            ),
            watermark=_wm(),
            limit=2,
        )
        assert resp_q.request_count == 360
        assert resp_q.top_values == (("192.0.2.1", 240), ("192.0.2.2", 120))
        assert any("GROUP BY value ORDER BY aggregate_count DESC" in sql for sql, _ in client_q.calls)

        # 3 populated unsealed hours (> 2) -> skips pigeonhole entirely without issuing ph_seed.
        _insert_minute_rows(
            db,
            [
                (_BASE + timedelta(hours=24, minutes=5), "client_ip", "192.0.2.3", 1, 1.0, _BID_VIS, "visible"),
                (_BASE + timedelta(hours=25, minutes=5), "client_ip", "192.0.2.3", 1, 1.0, _BID_VIS, "visible"),
                (_BASE + timedelta(hours=26, minutes=5), "client_ip", "192.0.2.3", 1, 1.0, _BID_VIS, "visible"),
            ],
        )
        client_dirty = _ChdbClient(db)
        resp_dirty = aq.query_clickhouse_aggregate(
            client_dirty,
            aq.AggregateRequest(
                service_id=_SVC,
                domain="request",
                start=_BASE,
                end=_BASE + timedelta(hours=27),
                dimension="client_ip",
            ),
            watermark=_wm(),
            limit=2,
        )
        assert resp_dirty.top_values == (("192.0.2.1", 240), ("192.0.2.2", 120))
        assert not any("ph_seed" in p for _, p in client_dirty.calls)

        # Control character in a candidate IP triggers clean fallback to full exact query.
        ctrl_rows = [(h, "client_ip", "bad\nip", 200, 200.0, 100) for h in range(24)] + [
            (h, "client_ip", "203.0.113.5", 150, 150.0, 100) for h in range(24)
        ]
        _insert_clean_hours(db, ctrl_rows, {})
        client_ctrl = _ChdbClient(db)
        resp_ctrl = aq.query_clickhouse_aggregate(
            client_ctrl,
            aq.AggregateRequest(
                service_id=_SVC,
                domain="request",
                start=_BASE,
                end=_BASE + timedelta(hours=24),
                dimension="client_ip",
            ),
            watermark=_wm(),
            limit=2,
        )
        assert resp_ctrl.top_values == (("bad\nip", 4800), ("203.0.113.5", 3600))
        assert any("GROUP BY value ORDER BY aggregate_count DESC" in sql for sql, _ in client_ctrl.calls)


def test_pigeonhole_parity_and_row_reduction_on_synthetic_24h_dataset(monkeypatch: pytest.MonkeyPatch) -> None:
    from chdb.session import Session

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    rows: list[tuple[int, str, str, int, float, int]] = []
    markers = {h: 100 for h in range(24)}
    for h in range(24):
        # 500 low-volume IPs per hour (12,000 rows, all < 100).
        for i in range(500):
            rc = 1 + (i % 99)
            rows.append((h, "client_ip", f"198.18.{i // 256}.{i % 256}", rc, float(rc), 100))
        # 15 heavy hitters comfortably above S * 24 + D = 2500.
        for i in range(15):
            rc = 150 + i * 20
            rows.append((h, "client_ip", f"203.0.113.{i + 1}", rc, float(rc), 100))

    start = _BASE
    end = _BASE + timedelta(hours=24)
    with Session() as db:
        _init_db(db, enable_analyzer=1)
        _insert_clean_hours(db, rows, markers)

        t0 = time.perf_counter()
        exp_tot, exp_top = _exact_full_rollup_reference(db, start, end, 10)
        full_ms = (time.perf_counter() - t0) * 1000

        client = _ChdbClient(db)
        t1 = time.perf_counter()
        resp = aq.query_clickhouse_aggregate(
            client,
            aq.AggregateRequest(service_id=_SVC, domain="request", start=start, end=end, dimension="client_ip"),
            watermark=_wm(),
            limit=10,
        )
        ph_ms = (time.perf_counter() - t1) * 1000

        assert resp.request_count == exp_tot
        assert resp.top_values == exp_top
        assert any("ph_seed" in p for _, p in client.calls)
        assert not any("GROUP BY value ORDER BY aggregate_count DESC" in sql for sql, _ in client.calls)
        # Every heavy hitter appeared in all 24 clean hours, so Pass 2 clean is completely skipped.
        assert not any("clean_w" in sql for sql, _ in client.calls)
        assert full_ms >= 0.0 and ph_ms >= 0.0


def test_dashboard_aggregates_batch_splits_client_ip_on_hourly_rollup_path(monkeypatch: pytest.MonkeyPatch) -> None:
    from chdb.session import Session

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    clean_rows: list[tuple[int, str, str, int, float, int]] = []
    markers = {h: 100 for h in range(24)}
    for h in range(24):
        clean_rows.append((h, "status", "200", 500, 500.0, 100))
        clean_rows.append((h, "url", "/home", 500, 500.0, 100))
        clean_rows.append((h, "client_ip", "203.0.113.1", 200, 200.0, 100))
        clean_rows.append((h, "client_ip", "203.0.113.2", 150, 150.0, 100))
        clean_rows.append((h, "client_ip", "198.51.100.7", 5, 5.0, 100))

    with Session() as db:
        _init_db(db, enable_analyzer=1)
        _insert_clean_hours(db, clean_rows, markers)
        client = _ChdbClient(db)
        other_dims_seen: list[list[str]] = []
        orig_batch = hs_dashboard.query_clickhouse_aggregates_batch

        def _spy_batch(cli, **kwargs):
            other_dims_seen.append(list(kwargs["dimensions"]))
            return orig_batch(cli, **kwargs)

        monkeypatch.setattr(hs_dashboard, "query_clickhouse_aggregates_batch", _spy_batch)
        svc = HighScaleService(service_id=_SVC, client=client, cursor_secret=b"secret", request_watermark=_wm())
        out = hs_dashboard._aggregates_batch(
            svc,
            start_time=_BASE.isoformat(),
            end_time=(_BASE + timedelta(hours=24)).isoformat(),
            fields=["ip", "status", "url"],
            watermark=_wm(),
            limits={"ip": 1},
        )

    assert other_dims_seen == [["status", "url"]]
    assert out["ip"].top_values == (("203.0.113.1", 4800),)
    assert out["ip"].request_count == 8520
    assert out["status"].top_values == (("200", 12000),)
    assert out["url"].top_values == (("/home", 12000),)
    # client_ip used the hourly rollup pigeonhole path, never minute GROUPING SETS.
    assert any("ph_seed" in p for _, p in client.calls)
    assert not any("GROUPING SETS" in sql for sql, _ in client.calls)


def test_source_extents_coalesces_concurrent_cold_stale_scans() -> None:
    hs_dashboard._stale_unpublished_extents.clear()
    assert hs_dashboard._stale_unpublished_extents.maxsize >= 32768
    stale_bid = str(UUID(int=901))
    stale_calls = 0
    stale_lock = threading.Lock()
    entered = threading.Event()

    class _SlowStaleClient:
        _http = SimpleNamespace(_transport=object())
        _pub_fence_stale_s = 300

        def execute(self, sql: str, params=None):  # noqa: ARG002
            nonlocal stale_calls
            if "FROM high_scale_batch_publications" in sql and "is_stale" in sql:
                return [{"domain": "request", "batch_id": stale_bid, "latest_version": 1, "is_stale": 1}]
            if ":stale:request" in sql:
                with stale_lock:
                    stale_calls += 1
                entered.set()
                time.sleep(0.05)
                return [
                    {
                        "batch_id_str": stale_bid,
                        "total_rows": 3,
                        "earliest_log_at": "2026-12-20T01:00:00+00:00",
                        "latest_log_at": "2026-12-20T01:05:00+00:00",
                    }
                ]
            if "UNION ALL" in sql or "'all' AS part" in sql:
                return [
                    {
                        "domain": "request",
                        "part": "all",
                        "total_rows": 10,
                        "earliest_log_at": "2026-12-20T00:00:00+00:00",
                        "latest_log_at": "2026-12-20T02:00:00+00:00",
                    }
                ]
            return []

    client = _SlowStaleClient()
    src = [hs_dashboard._ExtentSource("request", "request_facts_v2", "request")]
    results: list[dict[str, tuple[int, str | None, str | None]]] = []
    res_lock = threading.Lock()

    def _run() -> None:
        r = hs_dashboard._source_extents(client, "svc-coal", src, tag="t_coal")
        with res_lock:
            results.append(r)

    t1 = threading.Thread(target=_run)
    t2 = threading.Thread(target=_run)
    t1.start()
    entered.wait(timeout=2.0)
    t2.start()
    t1.join(timeout=5.0)
    t2.join(timeout=5.0)

    assert stale_calls == 1
    assert results == [
        {"request": (7, "2026-12-20T00:00:00+00:00", "2026-12-20T02:00:00+00:00")},
        {"request": (7, "2026-12-20T00:00:00+00:00", "2026-12-20T02:00:00+00:00")},
    ]


def _build_30d_18_dirty_span_layout() -> tuple[list[int], list[tuple[int, int]]]:
    """Return 216 clean hours and 18 disjoint dirty spans totaling 504 calendar hours across 30 days."""
    clean_hours: list[int] = []
    dirty_spans: list[tuple[int, int]] = []
    cursor = 0
    for _ in range(18):
        clean_hours.extend(range(cursor, cursor + 12))
        cursor += 12
        dirty_spans.append((cursor, cursor + 28))
        cursor += 28
    assert len(clean_hours) == 216
    assert len(dirty_spans) == 18
    assert sum(hi - lo for lo, hi in dirty_spans) == 504
    assert cursor == 720
    return clean_hours, dirty_spans


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_pigeonhole_probes_empty_and_sparse_dirty_spans(monkeypatch: pytest.MonkeyPatch, enable_analyzer: int) -> None:
    from chdb.session import Session

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    clean_hours, dirty_spans = _build_30d_18_dirty_span_layout()
    clean_rows: list[tuple[int, str, str, int, float, int]] = []
    markers = {h: 200 for h in clean_hours}
    for h in clean_hours:
        clean_rows.append((h, "client_ip", "198.51.100.250", 9999, 9999.0, 100))
        clean_rows.append((h, "client_ip", "203.0.113.1", 150, 150.0, 200))
        clean_rows.append((h, "client_ip", "203.0.113.2", 130, 130.0, 200))
        clean_rows.append((h, "client_ip", "203.0.113.3", 115, 115.0, 200))
        clean_rows.append((h, "client_ip", "10.0.0.99", 99, 99.0, 200))
        clean_rows.append((h, "client_ip", "10.0.0.10", 12, 12.0, 200))

    start = _BASE
    end = _BASE + timedelta(hours=720)
    with Session() as db:
        _init_db(db, enable_analyzer=enable_analyzer)
        _insert_clean_hours(db, clean_rows, markers)
        # Pending rows inside empty dirty spans must be ignored by the probe and excluded from counts.
        _insert_minute_rows(
            db,
            [
                (
                    _BASE + timedelta(hours=dirty_spans[0][0] + 1, minutes=5),
                    "client_ip",
                    "10.0.0.250",
                    50000,
                    50000.0,
                    _BID_PEND,
                    "pending",
                ),
                (
                    _BASE + timedelta(hours=dirty_spans[5][0] + 2, minutes=5),
                    "client_ip",
                    "10.0.0.251",
                    50000,
                    50000.0,
                    _BID_PEND,
                    "pending",
                ),
            ],
        )

        # (a) 18 empty dirty spans (504 calendar hours) recover exact pigeonhole without scanning dirty pass 1.
        exp_tot, exp_top = _exact_full_rollup_reference(db, start, end, 3)
        client_empty = _ChdbClient(db)
        resp_empty = aq.query_clickhouse_aggregate(
            client_empty,
            aq.AggregateRequest(service_id=_SVC, domain="request", start=start, end=end, dimension="client_ip"),
            watermark=_wm(),
            limit=3,
        )
        assert resp_empty.request_count == exp_tot
        assert resp_empty.top_values == exp_top
        assert any("ph_seed" in p for _, p in client_empty.calls)
        assert not any("ph_dirty_seed" in p for _, p in client_empty.calls)
        assert not any("GROUP BY value ORDER BY aggregate_count DESC" in sql for sql, _ in client_empty.calls)

        # (a2) Partial edge clause still runs ph_dirty_seed on the edge only while keeping 18 empty spans pruned.
        _insert_minute_rows(
            db,
            [
                (
                    _BASE + timedelta(hours=720, minutes=10),
                    "client_ip",
                    "203.0.113.3",
                    10000,
                    10000.0,
                    _BID_VIS,
                    "visible",
                )
            ],
        )
        end_edge = _BASE + timedelta(hours=720, minutes=30)
        exp_tot_e, exp_top_e = _exact_full_rollup_reference(db, start, end_edge, 3)
        client_edge = _ChdbClient(db)
        resp_edge = aq.query_clickhouse_aggregate(
            client_edge,
            aq.AggregateRequest(service_id=_SVC, domain="request", start=start, end=end_edge, dimension="client_ip"),
            watermark=_wm(),
            limit=3,
        )
        assert resp_edge.request_count == exp_tot_e
        assert resp_edge.top_values == exp_top_e
        assert resp_edge.top_values[0] == ("203.0.113.3", 216 * 115 + 10000)
        dirty_calls_e = [sql for sql, p in client_edge.calls if "ph_dirty_seed" in p]
        assert len(dirty_calls_e) == 1
        assert dirty_calls_e[0].count("bucket_start >=") == 1

        # (b1) 1 populated dirty hour among 18 dirty spans accounts for sub-seed and boosted rows exactly.
        h_pop_1 = dirty_spans[2][0] + 3
        _insert_minute_rows(
            db,
            [
                (
                    _BASE + timedelta(hours=h_pop_1, minutes=5),
                    "client_ip",
                    "10.0.0.99",
                    15000,
                    15000.0,
                    _BID_VIS,
                    "visible",
                ),
                (
                    _BASE + timedelta(hours=h_pop_1, minutes=15),
                    "client_ip",
                    "203.0.113.2",
                    40,
                    40.0,
                    _BID_VIS,
                    "visible",
                ),
            ],
        )
        exp_tot_1, exp_top_1 = _exact_full_rollup_reference(db, start, end, 3)
        client_1 = _ChdbClient(db)
        resp_1 = aq.query_clickhouse_aggregate(
            client_1,
            aq.AggregateRequest(service_id=_SVC, domain="request", start=start, end=end, dimension="client_ip"),
            watermark=_wm(),
            limit=3,
        )
        assert resp_1.request_count == exp_tot_1
        assert resp_1.top_values == exp_top_1
        assert resp_1.top_values[0] == ("10.0.0.99", 216 * 99 + 15000)
        assert ("203.0.113.2", 216 * 130 + 40) in resp_1.top_values
        dirty_calls_1 = [sql for sql, p in client_1.calls if "ph_dirty_seed" in p]
        assert len(dirty_calls_1) == 1
        assert dirty_calls_1[0].count("bucket_start >=") == 1
        assert not any("GROUP BY value ORDER BY aggregate_count DESC" in sql for sql, _ in client_1.calls)

        # (b2) 2 populated dirty hours among 18 dirty spans still run exact pigeonhole scoped to those 2 hours.
        h_pop_2 = dirty_spans[11][0] + 7
        _insert_minute_rows(
            db,
            [
                (
                    _BASE + timedelta(hours=h_pop_2, minutes=5),
                    "client_ip",
                    "10.0.0.10",
                    30000,
                    30000.0,
                    _BID_VIS,
                    "visible",
                ),
                (
                    _BASE + timedelta(hours=h_pop_2, minutes=10),
                    "client_ip",
                    "203.0.113.1",
                    25,
                    25.0,
                    _BID_VIS,
                    "visible",
                ),
            ],
        )
        exp_tot_2, exp_top_2 = _exact_full_rollup_reference(db, start, end, 3)
        client_2 = _ChdbClient(db)
        resp_2 = aq.query_clickhouse_aggregate(
            client_2,
            aq.AggregateRequest(service_id=_SVC, domain="request", start=start, end=end, dimension="client_ip"),
            watermark=_wm(),
            limit=3,
        )
        assert resp_2.request_count == exp_tot_2
        assert resp_2.top_values == exp_top_2
        assert resp_2.top_values == (
            ("10.0.0.99", 216 * 99 + 15000),
            ("10.0.0.10", 216 * 12 + 30000),
            ("203.0.113.1", 216 * 150 + 25),
        )
        dirty_calls_2 = [sql for sql, p in client_2.calls if "ph_dirty_seed" in p]
        assert len(dirty_calls_2) == 1
        assert dirty_calls_2[0].count("bucket_start >=") == 2
        assert not any("GROUP BY value ORDER BY aggregate_count DESC" in sql for sql, _ in client_2.calls)

        # (c) 3 populated dirty hours among 18 dirty spans bail out cleanly without issuing ph_seed.
        h_pop_3 = dirty_spans[17][0] + 2
        _insert_minute_rows(
            db,
            [(_BASE + timedelta(hours=h_pop_3, minutes=5), "client_ip", "203.0.113.99", 5, 5.0, _BID_VIS, "visible")],
        )
        exp_tot_3, exp_top_3 = _exact_full_rollup_reference(db, start, end, 3)
        client_3 = _ChdbClient(db)
        resp_3 = aq.query_clickhouse_aggregate(
            client_3,
            aq.AggregateRequest(service_id=_SVC, domain="request", start=start, end=end, dimension="client_ip"),
            watermark=_wm(),
            limit=3,
        )
        assert resp_3.request_count == exp_tot_3
        assert resp_3.top_values == exp_top_3
        assert not any("ph_seed" in p for _, p in client_3.calls)
        assert not any("ph_dirty_seed" in p for _, p in client_3.calls)
        assert any("GROUP BY value ORDER BY aggregate_count DESC" in sql for sql, _ in client_3.calls)


def test_pigeonhole_probe_race_and_error_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    from chdb.session import Session

    from backend.core.clickhouse import ClickHouseError

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    clean_hours, dirty_spans = _build_30d_18_dirty_span_layout()
    clean_rows = [(h, "client_ip", "203.0.113.1", 150, 150.0, 200) for h in clean_hours]
    clean_rows += [(h, "client_ip", "203.0.113.2", 130, 130.0, 200) for h in clean_hours]
    markers = {h: 200 for h in clean_hours}
    start = _BASE
    end = _BASE + timedelta(hours=720)

    class _RaceClient(_ChdbClient):
        def __init__(self, db: Any) -> None:
            super().__init__(db)
            self._injected = False

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            res = super().execute(sql, params)
            if not self._injected and "SELECT DISTINCT toStartOfHour(bucket_start)" in sql:
                self._injected = True
                _insert_minute_rows(
                    self._db,
                    [
                        (
                            _BASE + timedelta(hours=dirty_spans[9][0] + 4, minutes=5),
                            "client_ip",
                            "198.51.100.77",
                            90000,
                            90000.0,
                            _BID_VIS,
                            "visible",
                        )
                    ],
                )
            return res

    class _ProbeErrorClient(_ChdbClient):
        def __init__(self, db: Any, exc: ClickHouseError) -> None:
            super().__init__(db)
            self._exc = exc

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "SELECT DISTINCT toStartOfHour(bucket_start)" in sql:
                raise self._exc
            return super().execute(sql, params)

    with Session() as db:
        _init_db(db, enable_analyzer=1)
        _insert_clean_hours(db, clean_rows, markers)

        # Batch becomes visible in an excluded dirty span right after the probe returns empty.
        race_client = _RaceClient(db)
        resp_race = aq.query_clickhouse_aggregate(
            race_client,
            aq.AggregateRequest(service_id=_SVC, domain="request", start=start, end=end, dimension="client_ip"),
            watermark=_wm(),
            limit=2,
        )
        assert race_client._injected
        assert any("SELECT 1 AS has_row" in sql for sql, _ in race_client.calls)
        exp_tot, exp_top = _exact_full_rollup_reference(db, start, end, 2)
        assert resp_race.request_count == exp_tot
        assert resp_race.top_values == exp_top
        assert resp_race.top_values[0] == ("198.51.100.77", 90000)
        assert any("GROUP BY value ORDER BY aggregate_count DESC" in sql for sql, _ in race_client.calls)

    with Session() as db2:
        _init_db(db2, enable_analyzer=1)
        _insert_clean_hours(db2, clean_rows, markers)

        # Non-timeout probe error fails closed to exact full fallback.
        err_client = _ProbeErrorClient(db2, ClickHouseError("probe boom", query_id="q-probe-err"))
        resp_err = aq.query_clickhouse_aggregate(
            err_client,
            aq.AggregateRequest(service_id=_SVC, domain="request", start=start, end=end, dimension="client_ip"),
            watermark=_wm(),
            limit=2,
        )
        assert resp_err.request_count == 216 * 280
        assert resp_err.top_values == (("203.0.113.1", 216 * 150), ("203.0.113.2", 216 * 130))
        assert not any("ph_seed" in p for _, p in err_client.calls)
        assert any("GROUP BY value ORDER BY aggregate_count DESC" in sql for sql, _ in err_client.calls)

        # Timeout probe error propagates cleanly (wrapped by query_clickhouse_aggregate as ValueError).
        timeout_client = _ProbeErrorClient(db2, ClickHouseError("timed out", query_id="q-probe-to", ch_code=159))
        with pytest.raises(ValueError, match="timed out"):
            aq.query_clickhouse_aggregate(
                timeout_client,
                aq.AggregateRequest(service_id=_SVC, domain="request", start=start, end=end, dimension="client_ip"),
                watermark=_wm(),
                limit=2,
            )


def test_pigeonhole_uses_filtered_and_totals_projections_with_exact_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from chdb.session import Session

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    ddl = _standalone_ddl(
        "request_schema.sql",
        (
            "request_aggregates_v2",
            "request_aggregates_1h_v2",
            "request_aggregates_1h_v2_marker",
            "request_aggregates_1h_v2_dirty",
        ),
    ).replace(
        "TTL bucket_start + INTERVAL 90 DAY;",
        "TTL bucket_start + INTERVAL 90 DAY SETTINGS index_granularity = 1024;",
        1,
    )
    with Session() as db:
        db.query(f"""
            SET max_threads=1;
            SET session_timezone='UTC';
            SET date_time_input_format='best_effort';
            SET enable_analyzer=1;
            {ddl}
            CREATE TABLE high_scale_batch_publications (
                service_id String, domain String, generation String, batch_id UUID,
                publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64
            ) ENGINE = ReplacingMergeTree(manifest_version)
              ORDER BY (service_id, domain, generation, batch_id);
        """)
        # 55 hours (> 48 inline limit -> exercises WITH _clean_pairs CTE) with low-hit tail + heavy hitters in one part.
        heavy_rows: list[tuple[int, str, str, int, float, int]] = []
        for h in range(55):
            # Boundary weights: zero-w rc=100 (in), frac 99.5 (out of Pass 1), frac 100.0 (in), plus 10 top IPs > 100.
            heavy_rows.append((h, "client_ip", "198.51.100.200", 100, 0.0, 100))
            heavy_rows.append((h, "client_ip", "198.51.100.201", 100, 99.5, 100))
            heavy_rows.append((h, "client_ip", "198.51.100.202", 50, 100.0, 100))
            heavy_rows.append((h, "client_ip", "198.51.100.250", 9999, 9999.0, 50))
            for idx in range(10):
                w = 120.0 + idx * 15.0
                heavy_rows.append((h, "client_ip", f"203.0.113.{idx + 1}", int(w), w, 100))
        heavy_selects = " UNION ALL ".join(
            f"SELECT '{_SVC}', toDateTime('{(_BASE + timedelta(hours=h)).strftime('%Y-%m-%d %H:%M:%S')}', 'UTC'), "
            f"'{dim}', '{val}', {rc}, {gen}, {wc}"
            for h, dim, val, rc, wc, gen in heavy_rows
        )
        db.query(f"""
            INSERT INTO request_aggregates_1h_v2
                (service_id, bucket_start, dimension, value, request_count, generation, w_request_count)
            SELECT
                '{_SVC}',
                toDateTime('{_BASE.strftime("%Y-%m-%d %H:%M:%S")}', 'UTC') + toIntervalHour(number % 55),
                if(number % 50 = 1, 'url', 'client_ip'),
                concat('10.', toString(intDiv(number, 65536) % 256), '.', toString(intDiv(number, 256) % 256), '.', toString(number % 256)),
                1 + (number % 99),
                100,
                if(number % 2 = 0, 0.0, toFloat64(1 + (number % 99)))
            FROM numbers(120000)
            UNION ALL
            {heavy_selects};
        """)
        _insert_clean_hours(db, [], {h: 100 for h in range(55)})
        db.query("OPTIMIZE TABLE request_aggregates_1h_v2 FINAL;")

        proj_stats = json.loads(
            str(
                db.query(
                    "SELECT name, sum(rows) AS r FROM system.projection_parts "
                    "WHERE table = 'request_aggregates_1h_v2' AND active GROUP BY name ORDER BY name",
                    "JSON",
                )
            )
        )["data"]
        assert {row["name"]: int(row["r"]) for row in proj_stats}["proj_client_ip_ge_100"] == 55 * 13

        def _explain(sql: str, params: dict[str, Any]) -> str:
            bound = {
                k: v.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if isinstance(v, datetime) else str(v)
                for k, v in params.items()
            }
            return str(db.query(f"EXPLAIN projections=1 {sql}", "TabSeparated", params=bound))

        wm_55 = ServingWatermark(
            service_id=_SVC,
            domain="request",
            owner_epoch=1,
            coverage_start=_BASE,
            coverage_end=_BASE + timedelta(hours=55),
            last_accepted_cursor=None,
            last_archived_event_id=None,
            last_visible_event_id=None,
            exact=True,
        )

        # Inline predicate (24h <= 48 hours) and CTE predicate (55h > 48 hours) both hit both projections.
        for hours in (24, 55):
            end_dt = _BASE + timedelta(hours=hours)
            client_on = _ChdbClient(db)
            resp_on = aq.query_clickhouse_aggregate(
                client_on,
                aq.AggregateRequest(service_id=_SVC, domain="request", start=_BASE, end=end_dt, dimension="client_ip"),
                watermark=wm_55,
                limit=10,
            )
            pass1_call = next((sql, p) for sql, p in client_on.calls if "ph_seed" in p)
            tot_call = next((sql, p) for sql, p in client_on.calls if "AS total_count" in sql)
            assert "ReadFromMergeTree (proj_client_ip_ge_100)" in _explain(*pass1_call)
            assert "ReadFromMergeTree (proj_hour_totals)" in _explain(*tot_call)
            explain_99 = _explain(pass1_call[0], {**pass1_call[1], "ph_seed": 99.0})
            assert "ReadFromMergeTree (proj_client_ip_ge_100)" not in explain_99
            assert re.search(r"ReadFromMergeTree \([^)]*request_aggregates_1h_v2\)", explain_99)

            # Exact parity with projections disabled (same result as older installs without projections).
            pass1_on = json.loads(
                str(
                    db.query(
                        f"{pass1_call[0]} SETTINGS optimize_use_projections=1",
                        "JSON",
                        params={
                            k: v.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if isinstance(v, datetime) else str(v)
                            for k, v in pass1_call[1].items()
                        },
                    )
                )
            )["data"]
            pass1_off = json.loads(
                str(
                    db.query(
                        f"{pass1_call[0]} SETTINGS optimize_use_projections=0",
                        "JSON",
                        params={
                            k: v.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if isinstance(v, datetime) else str(v)
                            for k, v in pass1_call[1].items()
                        },
                    )
                )
            )["data"]
            assert pass1_on == pass1_off
            seen_pass1 = {row["value"] for row in pass1_on}
            assert "198.51.100.200" in seen_pass1
            assert "198.51.100.202" in seen_pass1
            assert "198.51.100.201" not in seen_pass1
            assert "198.51.100.250" not in seen_pass1

            exp_tot, exp_top = _exact_full_rollup_reference(db, _BASE, end_dt, 10)
            assert resp_on.request_count == exp_tot
            assert resp_on.top_values == exp_top

        # Stale-generation DELETE mutation succeeds and keeps projections consistent.
        db.query(
            f"ALTER TABLE request_aggregates_1h_v2 DELETE WHERE service_id = '{_SVC}' AND generation = 50 "
            "SETTINGS mutations_sync = 1"
        )
        proj_after = json.loads(
            str(
                db.query(
                    "SELECT name, sum(rows) AS r FROM system.projection_parts "
                    "WHERE table = 'request_aggregates_1h_v2' AND active GROUP BY name ORDER BY name",
                    "JSON",
                )
            )
        )["data"]
        assert {row["name"]: int(row["r"]) for row in proj_after}["proj_client_ip_ge_100"] == 55 * 12

        # Dropping projections falls back seamlessly with identical exact results.
        db.query("ALTER TABLE request_aggregates_1h_v2 DROP PROJECTION proj_client_ip_ge_100")
        db.query("ALTER TABLE request_aggregates_1h_v2 DROP PROJECTION proj_hour_totals")
        end_55 = _BASE + timedelta(hours=55)
        exp_tot_fb, exp_top_fb = _exact_full_rollup_reference(db, _BASE, end_55, 10)
        resp_fb = aq.query_clickhouse_aggregate(
            _ChdbClient(db),
            aq.AggregateRequest(service_id=_SVC, domain="request", start=_BASE, end=end_55, dimension="client_ip"),
            watermark=wm_55,
            limit=10,
        )
        assert resp_fb.request_count == exp_tot_fb
        assert resp_fb.top_values == exp_top_fb
