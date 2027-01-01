"""Round 10 regression and chdb parity tests for heavy aggregate scans and network v2 edge/sketch paths."""

from __future__ import annotations

import json
import math
import re
import threading
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.cache_state import classify as classify_cache_state
from backend.high_scale import aggregate_query as aq
from backend.high_scale import network as hs_network
from backend.high_scale._common import sketch
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.capture import capture_mask
from backend.high_scale.ingest_controller import HighScaleService
from backend.models.analytics import (
    NetworkBundleRequest,
    NetworkHealthRequest,
    NetworkQualityRequest,
)

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r10-perf"
_BID_1 = "00000000-0000-4000-8000-000000000001"
_BID_2 = "00000000-0000-4000-8000-000000000002"
_BID_PENDING = "00000000-0000-4000-8000-000000000099"
_SQL_DIR = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"


def _wm() -> ServingWatermark:
    return ServingWatermark(
        service_id=_SVC,
        domain="request",
        owner_epoch=1,
        coverage_start=datetime(2026, 12, 25, 0, 0, tzinfo=UTC),
        coverage_end=datetime(2026, 12, 25, 6, 0, tzinfo=UTC),
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=None,
        exact=True,
    )


def _clear_net_caches() -> None:
    hs_network._network_memo.cache.clear()
    hs_network._invalidate_network_caches(_SVC)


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

    def matching(self, needle: str) -> list[str]:
        return [sql for sql, _ in self.calls if needle in sql]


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


def _seed_agg_db(db: Any, *, enable_analyzer: int) -> None:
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
            ('{_SVC}', 'request_aggregate', '1', '{_BID_1}', 'visible', 1),
            ('{_SVC}', 'request_aggregate', '1', '{_BID_PENDING}', 'pending', 1);
    """)
    sealed_rows = [
        ("status", "200", 10, 10.0),
        ("url", "/b", 5, 5.0),
        ("url", "/a", 5, 5.0),
        ("url", "/c", 2, 2.0),
        ("ua", "ua-1", 4, 4.0),
        ("ua", "ua-2", 3, 3.0),
        ("ua", "ua-3", 2, 2.0),
        ("ua", "ua-4", 1, 1.0),
        ("asn", "13335", 7, 7.0),
        ("asn", "20940", 3, 3.0),
        ("client_ip", "198.51.100.2", 4, 8.0),
        ("client_ip", "198.51.100.1", 4, 8.0),
        ("client_ip", "198.51.100.3", 1, 1.0),
        ("ja3", "ja3-z", 5, 5.0),
        ("ja3", "ja3-a", 5, 5.0),
        ("ja3", "", 1, 1.0),
    ]
    db.query(
        "INSERT INTO request_aggregates_1h_v2 "
        "(service_id, bucket_start, dimension, value, request_count, generation, w_request_count) VALUES "
        + ", ".join(f"('{_SVC}', '2026-12-25 01:00:00', '{d}', '{v}', {c}, 100, {w})" for d, v, c, w in sealed_rows)
    )
    db.query(
        "INSERT INTO request_aggregates_1h_v2_marker VALUES "
        f"('{_SVC}', '2026-12-25 01:00:00', 100, 'dig', {len(sealed_rows)}, 10, 1000, 10.0)"
    )
    dirty_and_edge_rows = [
        ("2026-12-25 02:10:00", "status", "200", 6, 6.0, _BID_1, "visible"),
        ("2026-12-25 02:10:00", "url", "/b", 3, 3.0, _BID_1, "visible"),
        ("2026-12-25 02:10:00", "url", "/a", 3, 3.0, _BID_1, "visible"),
        ("2026-12-25 02:10:00", "url", "/d", 1, 1.0, _BID_1, "visible"),
        ("2026-12-25 02:10:00", "ua", "ua-4", 9, 9.0, _BID_1, "visible"),
        ("2026-12-25 02:10:00", "asn", "13335", 1, 1.0, _BID_1, "visible"),
        ("2026-12-25 02:10:00", "asn", "15169", 5, 5.0, _BID_1, "visible"),
        ("2026-12-25 02:10:00", "client_ip", "198.51.100.3", 10, 10.0, _BID_1, "visible"),
        ("2026-12-25 02:10:00", "client_ip", "198.51.100.9", 99, 99.0, _BID_PENDING, "pending"),
        ("2026-12-25 02:10:00", "ja3", "ja3-b", 6, 6.0, _BID_1, "visible"),
        ("2026-12-25 02:10:00", "city", "NYC", 0, 0.0, _BID_1, "visible"),
        ("2026-12-25 03:15:00", "url", "/a", 1, 1.0, _BID_1, "visible"),
        ("2026-12-25 03:15:00", "ja3", "ja3-a", 2, 2.0, _BID_1, "visible"),
        ("2026-12-25 03:15:00", "ja3", "ja3-m", 99, 99.0, _BID_PENDING, "pending"),
    ]
    db.query(
        "INSERT INTO request_aggregates_v2 "
        "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state, w_request_count) VALUES "
        + ", ".join(
            f"('{_SVC}', '{ts}', '{d}', '{v}', {c}, '{bid}', '{st}', {w})"
            for ts, d, v, c, w, bid, st in dirty_and_edge_rows
        )
    )
    db.query(f"INSERT INTO request_aggregates_1h_v2_dirty VALUES ('{_SVC}', '2026-12-25 02:00:00', 2000)")


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_hourly_heavy_query_scans_each_table_once_and_matches_exact_limits(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    start = datetime(2026, 12, 25, 1, 0, 0, tzinfo=UTC)
    end = datetime(2026, 12, 25, 3, 30, 0, tzinfo=UTC)
    heavy_dims = ("url", "ua", "asn", "city", "client_ip", "ja3")
    with Session() as db:
        _seed_agg_db(db, enable_analyzer=enable_analyzer)
        client = _ChdbClient(db)
        res = aq.query_clickhouse_aggregates_batch(
            client,
            service_id=_SVC,
            domain="request",
            dimensions=["status", *heavy_dims],
            start=start,
            end=end,
            watermark=_wm(),
            limits={"url": 2, "ua": 3, "asn": 2, "city": 2, "client_ip": 2, "ja3": 2},
        )

    heavy_sql = next(sql for sql, _ in client.calls if "groupArraySortedIf(" in sql)
    assert heavy_sql.count("FROM request_aggregates_1h_v2 ") == 1
    assert heavy_sql.count("FROM request_aggregates_v2 ") == 2  # 1 dirty span scan + 1 edge scan (never 3x)
    assert "row_number() OVER (PARTITION BY dimension" not in heavy_sql
    assert "UNION ALL SELECT {" not in heavy_sql

    assert res["status"].request_count == 16
    assert res["url"].request_count == 20
    assert res["url"].top_values == (("/a", 9), ("/b", 8))
    assert res["ua"].request_count == 19
    assert res["ua"].top_values == (("ua-4", 10), ("ua-1", 4), ("ua-2", 3))
    assert res["asn"].request_count == 16
    assert res["asn"].top_values == (("13335", 8), ("15169", 5))
    assert res["city"].request_count == 0
    assert res["city"].top_values == (("NYC", 0),)
    assert res["client_ip"].request_count == 27
    assert res["client_ip"].top_values == (("198.51.100.3", 11), ("198.51.100.1", 8))
    assert res["ja3"].request_count == 19
    assert res["ja3"].top_values == (("ja3-a", 7), ("ja3-b", 6))


def test_hourly_heavy_query_uniform_limit_uses_single_group_array_sorted(monkeypatch: pytest.MonkeyPatch) -> None:
    from chdb.session import Session

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    start = datetime(2026, 12, 25, 1, 0, 0, tzinfo=UTC)
    end = datetime(2026, 12, 25, 3, 30, 0, tzinfo=UTC)
    with Session() as db:
        _seed_agg_db(db, enable_analyzer=1)
        client = _ChdbClient(db)
        res = aq.query_clickhouse_aggregates_batch(
            client,
            service_id=_SVC,
            domain="request",
            dimensions=["url", "client_ip", "ja3"],
            start=start,
            end=end,
            watermark=_wm(),
            limits={"url": 2, "client_ip": 2, "ja3": 2},
        )

    assert len(client.matching("groupArraySorted(2)")) == 1
    heavy_sql = client.matching("groupArraySorted(2)")[0]
    assert "groupArraySortedIf" not in heavy_sql
    assert heavy_sql.count("FROM request_aggregates_1h_v2 ") == 1
    assert heavy_sql.count("FROM request_aggregates_v2 ") == 2
    assert res["url"].top_values == (("/a", 9), ("/b", 8))
    assert res["client_ip"].top_values == (("198.51.100.3", 11), ("198.51.100.1", 8))
    assert res["ja3"].top_values == (("ja3-a", 7), ("ja3-b", 6))


def _clean_proto(raw: str) -> str:
    return {
        "3.0": "HTTP/3",
        "3": "HTTP/3",
        "2.0": "HTTP/2",
        "2": "HTTP/2",
        "1.1": "HTTP/1.1",
        "1.0": "HTTP/1.0",
        "": "Other",
    }.get(raw, raw)


def _pcts(values: list[float], qs: tuple[float, ...]) -> tuple[float | None, ...]:
    if not values:
        return tuple(None for _ in qs)
    ordered = sorted(values)
    last = len(ordered) - 1
    out: list[float | None] = []
    for q in qs:
        pos = last * q
        lo, hi = math.floor(pos), math.ceil(pos)
        out.append(ordered[lo] if lo == hi else ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo))
    return tuple(out)


def _edge_events() -> list[dict[str, Any]]:
    base = datetime(2026, 12, 25, 10, 0, 0, tzinfo=UTC)
    return [
        # Leading partial edge (10:00:20, inside [10:00:15, 10:01:00))
        {
            "event_id": "e-lead-0",
            "timestamp": (base + timedelta(seconds=20)).isoformat(),
            "country": "US",
            "region": "CA",
            "city": "San Jose",
            "metro": "807",
            "lat": 37.3382,
            "lon": -121.8863,
            "pop": "SJC",
            "asn": "13335",
            "c_speed": "B",
            "status": "200",
            "cache": "HIT",
            "resp_bytes": "1000",
            "elapsed": "10000",
            "ttfb": "0.02",
            "tcp_rtt": "15000",
            "rtt_min": "10000",
            "rtt_var": "1500",
            "ploss": "0.01",
            "delivery_rate": "500000",
            "transport": "tcp",
            "retrans": "1",
            "retrans_verified": True,
            "proto": "3",
        },
        # Excluded before window start (10:00:10)
        {
            "event_id": "e-before",
            "timestamp": (base + timedelta(seconds=10)).isoformat(),
            "country": "DE",
            "region": "HE",
            "city": "Frankfurt",
            "metro": "",
            "lat": 50.1109,
            "lon": 8.6821,
            "pop": "FRA",
            "asn": "24940",
            "c_speed": "B",
            "status": "500",
            "cache": "MISS",
            "resp_bytes": "9999",
            "elapsed": "50000",
            "ttfb": "0.5",
            "tcp_rtt": "90000",
            "rtt_min": "80000",
            "rtt_var": "5000",
            "ploss": "0.5",
            "delivery_rate": "10000",
            "transport": "tcp",
            "retrans": "5",
            "retrans_verified": True,
            "proto": "1.1",
        },
        # Covered whole interior minutes (10:01:xx and 10:02:xx)
        {
            "event_id": "e-mid-0",
            "timestamp": (base + timedelta(minutes=1, seconds=10)).isoformat(),
            "country": "US",
            "region": "NY",
            "city": "New York",
            "metro": "501",
            "lat": 40.7128,
            "lon": -74.006,
            "pop": "JFK",
            "asn": "13335",
            "c_speed": "M",
            "status": "200",
            "cache": "HIT",
            "resp_bytes": "2000",
            "elapsed": "20000",
            "ttfb": "0.04",
            "tcp_rtt": "30000",
            "rtt_min": "20000",
            "rtt_var": "2000",
            "ploss": "0.02",
            "delivery_rate": "300000",
            "transport": "tcp",
            "retrans": "0",
            "retrans_verified": True,
            "proto": "2.0",
        },
        {
            "event_id": "e-mid-1",
            "timestamp": (base + timedelta(minutes=2, seconds=25)).isoformat(),
            "country": "GB",
            "region": "ENG",
            "city": "London",
            "metro": "",
            "lat": 51.5074,
            "lon": -0.1278,
            "pop": "LHR",
            "asn": "20940",
            "c_speed": "S",
            "status": "503",
            "cache": "MISS",
            "resp_bytes": "3000",
            "elapsed": "30000",
            "ttfb": "0.06",
            "tcp_rtt": "50000",
            "rtt_min": "40000",
            "rtt_var": "3000",
            "ploss": "0.03",
            "delivery_rate": "200000",
            "transport": "quic",
            "retrans": "0",
            "retrans_verified": True,
            "proto": "3.0",
        },
        # Trailing partial edge (10:03:20, inside [10:03:00, 10:03:45)) with weighted sample_prob=0.5
        {
            "event_id": "e-trail-0",
            "timestamp": (base + timedelta(minutes=3, seconds=20)).isoformat(),
            "country": "US",
            "region": "CA",
            "city": "San Jose",
            "metro": "807",
            "lat": 37.3382,
            "lon": -121.8863,
            "pop": "SJC",
            "asn": "13335",
            "c_speed": "B",
            "status": "200",
            "cache": "MISS",
            "resp_bytes": "500",
            "elapsed": "10000",
            "ttfb": "0.03",
            "tcp_rtt": "20000",
            "rtt_min": "25000",  # negative congestion sample tests signed u64 key order
            "rtt_var": "1000",
            "ploss": "0.04",
            "delivery_rate": "400000",
            "transport": "tcp",
            "retrans": "0",
            "retrans_verified": True,
            "proto": "2.0",
            "sample_prob": "0.5",
        },
        # Excluded after window end (10:03:50)
        {
            "event_id": "e-after",
            "timestamp": (base + timedelta(minutes=3, seconds=50)).isoformat(),
            "country": "JP",
            "region": "13",
            "city": "Tokyo",
            "metro": "",
            "lat": 35.6762,
            "lon": 139.6503,
            "pop": "NRT",
            "asn": "2516",
            "c_speed": "B",
            "status": "200",
            "cache": "HIT",
            "resp_bytes": "8888",
            "elapsed": "40000",
            "ttfb": "0.2",
            "tcp_rtt": "70000",
            "rtt_min": "60000",
            "rtt_var": "4000",
            "ploss": "0.2",
            "delivery_rate": "50000",
            "transport": "tcp",
            "retrans": "2",
            "retrans_verified": True,
            "proto": "1.1",
        },
    ]


def _build_dim_rows(events: list[dict[str, Any]], *, sem_ver_by_minute: dict[int, int]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, int, str, str, str], dict[str, Any]] = defaultdict(
        lambda: {
            "requests": 0,
            "errors": 0,
            "tcp_rtts": [],
            "ttfbs": [],
            "ploss_sum": 0.0,
            "ploss_count": 0,
            "bytes": 0,
            "cache_hits": 0,
            "cache_cacheable": 0,
            "delivery_rate_sum": 0.0,
            "delivery_rate_count": 0,
            "non_tq_count": 0,
            "retrans_pos_count": 0,
            "retrans_unverified_count": 0,
            "tcp_count": 0,
            "lat": None,
            "lon": None,
            "rtt_mins": [],
            "rtt_congs": [],
            "rtt_vars": [],
            "throughputs": [],
        }
    )
    for ev in events:
        dt = datetime.fromisoformat(ev["timestamp"].replace("Z", "+00:00")).astimezone(UTC)
        bkt = dt.replace(second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
        sv = sem_ver_by_minute.get(dt.minute, 3)
        status = int(ev["status"])
        tcp_rtt = float(ev["tcp_rtt"])
        ttfb = float(ev["ttfb"])
        ploss = float(ev["ploss"])
        resp_bytes = int(ev["resp_bytes"])
        cache_state = classify_cache_state(ev["cache"])
        is_hit = cache_state.outcome == "hit"
        is_cacheable = is_hit or cache_state.outcome == "miss"
        delivery_rate = float(ev["delivery_rate"])
        transport = ev["transport"]
        is_tcp = transport == "tcp"
        rtt_min = float(ev["rtt_min"])
        rtt_var = float(ev["rtt_var"])
        elapsed = float(ev["elapsed"])
        tp = resp_bytes * 1_000_000.0 / elapsed if (is_hit and elapsed > 0) else None

        def _upd(dim: str, val: str, cs: str) -> None:
            acc = groups[(bkt, sv, dim, val, cs)]
            acc["requests"] += 1
            acc["errors"] += int(status >= 500)
            acc["tcp_rtts"].append(tcp_rtt)
            acc["ttfbs"].append(ttfb)
            acc["ploss_sum"] += ploss
            acc["ploss_count"] += 1
            acc["bytes"] += resp_bytes
            acc["cache_hits"] += int(is_hit)
            acc["cache_cacheable"] += int(is_cacheable)
            acc["delivery_rate_sum"] += delivery_rate
            acc["delivery_rate_count"] += 1
            acc["non_tq_count"] += int(transport not in ("tcp", "quic"))
            acc["retrans_pos_count"] += int(is_tcp and float(ev["retrans"]) > 0)
            acc["retrans_unverified_count"] += int(is_tcp and not ev["retrans_verified"])
            acc["tcp_count"] += int(is_tcp)
            if dim == "geo":
                acc["lat"] = float(ev["lat"])
                acc["lon"] = float(ev["lon"])
            if dim == "asn":
                acc["rtt_mins"].append(rtt_min)
                acc["rtt_congs"].append(tcp_rtt - rtt_min)
                acc["rtt_vars"].append(rtt_var)
                if tp is not None:
                    acc["throughputs"].append(tp)

        _upd("country", ev["country"], "")
        _upd("asn", ev["asn"], ev["c_speed"])
        _upd("pop", ev["pop"], "")
        _upd("region", ev["region"], "")
        _upd("summary", "", "")
        _upd("proto", _clean_proto(ev["proto"]), "")
        _upd("geo", f"{ev['country']}\t{ev['city']}\t{ev['region']}\t{ev['metro']}", "")

    out: list[dict[str, Any]] = []
    for (bkt, sv, dim, val, cs), acc in sorted(groups.items()):
        rtt_p50, rtt_p95, rtt_p99 = _pcts(acc["tcp_rtts"], (0.50, 0.95, 0.99))
        ttfb_p50, ttfb_p95 = _pcts(acc["ttfbs"], (0.50, 0.95))
        rtt_sk = sketch(acc["tcp_rtts"])
        ttfb_sk = sketch(acc["ttfbs"])
        rmin_sk = sketch(acc["rtt_mins"]) if dim == "asn" else ([], [])
        rcong_sk = sketch(acc["rtt_congs"]) if dim == "asn" else ([], [])
        rvar_sk = sketch(acc["rtt_vars"]) if dim == "asn" else ([], [])
        tp_sk = sketch(acc["throughputs"]) if dim == "asn" else ([], [])
        out.append(
            {
                "service_id": _SVC,
                "bucket_start": bkt,
                "dimension": dim,
                "value": val,
                "c_speed": cs,
                "requests": acc["requests"],
                "errors": acc["errors"],
                "tcp_rtt_count": len(acc["tcp_rtts"]),
                "tcp_rtt_sum": sum(acc["tcp_rtts"]),
                "tcp_rtt_p50_us": rtt_p50,
                "tcp_rtt_p95_us": rtt_p95,
                "tcp_rtt_p99_us": rtt_p99,
                "ploss_sum": acc["ploss_sum"],
                "ploss_count": acc["ploss_count"],
                "ttfb_p50_us": ttfb_p50,
                "ttfb_p95_us": ttfb_p95,
                "batch_id": _BID_1,
                "publication_state": "visible",
                "bytes": acc["bytes"],
                "cache_hits": acc["cache_hits"],
                "cache_cacheable": acc["cache_cacheable"],
                "delivery_rate_sum": acc["delivery_rate_sum"],
                "delivery_rate_count": acc["delivery_rate_count"],
                "non_tq_count": acc["non_tq_count"],
                "retrans_pos_count": acc["retrans_pos_count"],
                "retrans_unverified_count": acc["retrans_unverified_count"],
                "tcp_count": acc["tcp_count"],
                "lat": acc["lat"],
                "lon": acc["lon"],
                "ttfb_count": len(acc["ttfbs"]),
                "tcp_rtt_sk_v": rtt_sk[0],
                "tcp_rtt_sk_w": rtt_sk[1],
                "tcp_rtt_sk_wf": [float(w) for w in rtt_sk[1]] if sv >= 3 else [],
                "ttfb_sk_v": ttfb_sk[0],
                "ttfb_sk_w": ttfb_sk[1],
                "ttfb_sk_wf": [float(w) for w in ttfb_sk[1]] if sv >= 3 else [],
                "rtt_min_sk_v": rmin_sk[0],
                "rtt_min_sk_w": rmin_sk[1],
                "rtt_min_sk_wf": [float(w) for w in rmin_sk[1]] if sv >= 3 else [],
                "rtt_cong_sk_v": rcong_sk[0],
                "rtt_cong_sk_w": rcong_sk[1],
                "rtt_cong_sk_wf": [float(w) for w in rcong_sk[1]] if sv >= 3 else [],
                "rtt_var_sk_v": rvar_sk[0],
                "rtt_var_sk_w": rvar_sk[1],
                "rtt_var_sk_wf": [float(w) for w in rvar_sk[1]] if sv >= 3 else [],
                "throughput_sk_v": tp_sk[0],
                "throughput_sk_w": tp_sk[1],
                "throughput_sk_wf": [float(w) for w in tp_sk[1]] if sv >= 3 else [],
                "semantic_version": sv,
                "w_requests": float(acc["requests"]) if sv >= 3 else 0.0,
                "w_errors": float(acc["errors"]) if sv >= 3 else 0.0,
                "w_tcp_rtt_count": float(len(acc["tcp_rtts"])) if sv >= 3 else 0.0,
                "w_tcp_rtt_sum": float(sum(acc["tcp_rtts"])) if sv >= 3 else None,
                "w_ploss_sum": float(acc["ploss_sum"]) if sv >= 3 else None,
                "w_ploss_count": float(acc["ploss_count"]) if sv >= 3 else 0.0,
                "w_bytes": float(acc["bytes"]) if sv >= 3 else 0.0,
                "w_cache_hits": float(acc["cache_hits"]) if sv >= 3 else 0.0,
                "w_cache_cacheable": float(acc["cache_cacheable"]) if sv >= 3 else 0.0,
                "w_delivery_rate_sum": float(acc["delivery_rate_sum"]) if sv >= 3 else 0.0,
                "w_delivery_rate_count": float(acc["delivery_rate_count"]) if sv >= 3 else 0.0,
                "w_non_tq_count": float(acc["non_tq_count"]) if sv >= 3 else 0.0,
                "w_retrans_pos_count": float(acc["retrans_pos_count"]) if sv >= 3 else 0.0,
                "w_retrans_unverified_count": float(acc["retrans_unverified_count"]) if sv >= 3 else 0.0,
                "w_tcp_count": float(acc["tcp_count"]) if sv >= 3 else 0.0,
                "w_ttfb_count": float(len(acc["ttfbs"])) if sv >= 3 else 0.0,
            }
        )
    return out


def _seed_network_db(db: Any, events: list[dict[str, Any]], *, dim_rows: list[dict[str, Any]], ea: int) -> None:
    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql

    net_ddl = prepare_schema_sql((_SQL_DIR / "network_schema.sql").read_text(encoding="utf-8"), replicated=False)
    db.query(
        f"SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET enable_analyzer={ea}"
    )
    for tbl in ("high_scale_batch_publications", "request_facts", "request_aggregates", "network_minute_dimensions"):
        db.query(f"DROP TABLE IF EXISTS {tbl} SYNC")
    db.query("""
        CREATE TABLE high_scale_batch_publications (
            service_id String, domain String, generation String, batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64
        ) ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
        CREATE TABLE request_facts (
            service_id String, event_id String, event_timestamp DateTime64(3, 'UTC'),
            batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2), line_ordinal UInt64,
            country String, custom_fields Map(String, String), capture_v1 UInt32
        ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp);
        CREATE TABLE request_aggregates (
            service_id LowCardinality(String), bucket_start DateTime('UTC'),
            dimension LowCardinality(String), value String, request_count UInt64,
            batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2)
        ) ENGINE = MergeTree() ORDER BY (service_id, bucket_start, dimension, value, batch_id);
    """)
    db.query(net_ddl)
    pubs = [
        f"('{_SVC}', '{d}', '1', '{_BID_1}', 'visible', 1)"
        for d in ("request", "request_aggregate", "network_dimensions")
    ]
    db.query("INSERT INTO high_scale_batch_publications VALUES " + ", ".join(pubs))

    retrans_bit = capture_mask("retrans_verified")
    fact_rows = []
    agg_counts: dict[tuple[str, str, str], int] = defaultdict(int)
    for idx, ev in enumerate(events):
        ts = datetime.fromisoformat(ev["timestamp"].replace("Z", "+00:00")).astimezone(UTC)
        bkt = ts.replace(second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
        cf = {
            k: "" if ev.get(k) is None else str(ev[k])
            for k in (
                "region",
                "city",
                "metro",
                "lat",
                "lon",
                "pop",
                "asn",
                "c_speed",
                "status",
                "cache",
                "resp_bytes",
                "elapsed",
                "ttfb",
                "tcp_rtt",
                "rtt_min",
                "rtt_var",
                "ploss",
                "delivery_rate",
                "transport",
                "retrans",
                "proto",
                "sample_prob",
            )
        }
        fact_rows.append(
            {
                "service_id": _SVC,
                "event_id": ev["event_id"],
                "event_timestamp": ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                "batch_id": _BID_1,
                "publication_state": "visible",
                "line_ordinal": idx + 1,
                "country": ev["country"],
                "custom_fields": cf,
                "capture_v1": retrans_bit if ev["retrans_verified"] else 0,
            }
        )
        agg_counts[(bkt, "status", cf["status"])] += 1
        agg_counts[(bkt, "cache", cf["cache"])] += 1

    db.query("INSERT INTO request_facts FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in fact_rows))
    db.query(
        "INSERT INTO request_aggregates FORMAT JSONEachRow\n"
        + "\n".join(
            json.dumps(
                {
                    "service_id": _SVC,
                    "bucket_start": bkt,
                    "dimension": dim,
                    "value": val,
                    "request_count": cnt,
                    "batch_id": _BID_1,
                    "publication_state": "visible",
                }
            )
            for (bkt, dim, val), cnt in sorted(agg_counts.items())
        )
    )
    if dim_rows:
        db.query(
            "INSERT INTO network_minute_dimensions FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in dim_rows)
        )


def _svc(client: _ChdbClient) -> HighScaleService:
    return HighScaleService(service_id=_SVC, client=client, cursor_secret=b"secret", request_watermark=None)


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_network_bundle_and_endpoints_stitch_partial_edges_on_v2_rollup(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    events = _edge_events()
    # Mixed semantic_version 2 (min 1) and 3 (min 2) inside interior minutes, plus weighted trailing edge.
    dim_rows = _build_dim_rows(events, sem_ver_by_minute={1: 2, 2: 3})
    start_iso = "2026-12-25T10:00:15Z"
    end_iso = "2026-12-25T10:03:45Z"
    s_dt = datetime(2026, 12, 25, 10, 0, 15, tzinfo=UTC)
    e_dt = datetime(2026, 12, 25, 10, 3, 45, tzinfo=UTC)

    with Session() as db:
        _clear_net_caches()
        _seed_network_db(db, events, dim_rows=dim_rows, ea=enable_analyzer)
        client = _ChdbClient(db)
        assert hs_network._network_v2_coverage_status(client, _SVC, s_dt, e_dt) == "unavailable"
        _clear_net_caches()
        client.calls.clear()
        bundle = hs_network.network_bundle(
            _svc(client),
            NetworkBundleRequest(start_time=start_iso, end_time=end_iso, bucket_seconds=60, top_n=10),
            start_iso,
            end_iso,
        )

    assert len(client.matching("/* network:v2_coverage */")) == 1
    assert any("UNION ALL" in s for s in client.matching("/* hs_network:quality_v2 */"))
    assert any("UNION ALL" in s for s in client.matching("/* hs_network:pop_transport_v2 */"))
    assert not client.matching("/* hs_network:transport_v2 */")
    assert not client.matching("/* hs_network:pop_v2 */")
    assert any("UNION ALL" in s for s in client.matching("/* hs_network:heatmap_v2 */"))
    assert any("UNION ALL" in s for s in client.matching("/* hs_network:map_metro_v2 */"))
    assert not any("pop_reqs_map" in s for s in client.matching("FROM request_facts"))

    # Expected totals for [10:00:15, 10:03:45): e-lead-0 (w=1) + e-mid-0 (w=1) + e-mid-1 (w=1) + e-trail-0 (w=2) = 5.
    assert bundle.transport is not None
    assert bundle.transport.total_requests == 5
    assert bundle.transport.bandwidth_bytes == 1000 + 2000 + 3000 + 2 * 500
    assert bundle.transport.retrans_rate_pct == pytest.approx(100.0 / 4.0, rel=1e-6)  # 1 of 4 weighted TCP reqs
    assert bundle.transport.packet_loss_pct == pytest.approx((0.01 + 0.02 + 0.03 + 2 * 0.04) / 5 * 100.0, rel=1e-5)
    assert bundle.transport.delivery_rate_mbps == pytest.approx(
        (500000 + 300000 + 200000 + 2 * 400000) / 5 * 8.0 / 1e6, rel=1e-5
    )
    assert sorted((p.protocol, p.requests) for p in bundle.transport.protocol_distribution) == [
        ("HTTP/2", 3),
        ("HTTP/3", 2),
    ]

    assert bundle.quality is not None
    assert {r["value"]: r["reqs"] for r in bundle.quality.by_country} == {"US": 4, "GB": 1}
    assert {r["value"]: r["reqs"] for r in bundle.quality.by_asn} == {"13335": 4, "20940": 1}
    assert {r["value"]: r["reqs"] for r in bundle.quality.by_pop} == {"SJC": 3, "JFK": 1, "LHR": 1}
    assert {r["value"]: r["reqs"] for r in bundle.quality.by_region} == {"CA": 3, "NY": 1}
    us_rtt = next(r["rtt_ms"] for r in bundle.quality.by_country if r["value"] == "US")
    assert us_rtt == pytest.approx((15000 + 30000 + 2 * 20000) / 4 / 1000.0, abs=0.02)

    assert bundle.pop_health is not None
    pop_map = {p.pop: p for p in bundle.pop_health}
    assert pop_map["SJC"].requests == 3
    assert pop_map["SJC"].bandwidth_bytes == 2000
    assert pop_map["SJC"].cache_hits == 1
    assert pop_map["SJC"].cache_cacheable == 3
    assert pop_map["JFK"].requests == 1
    assert pop_map["LHR"].requests == 1
    assert pop_map["LHR"].errors == 1

    assert bundle.health is not None and bundle.health.has_data is True
    assert bundle.health.summary.total_reqs == 5


def test_pure_v2_network_queries_omit_hist_bounds_and_limit_before_quantile_unpack(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_net_caches()
    calls: list[str] = []

    class _StubClient:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            del params
            calls.append(sql)
            if "/* hs_network:top_asns_v2 */" in sql:
                return [{"asn": 13335, "cnt": 100}]
            return []

    monkeypatch.setattr(hs_network, "_network_v2_coverage_status", lambda *_a, **_kw: "v2")
    monkeypatch.setattr(hs_network, "visible_publication_fence_sql", lambda *_a, **_kw: "1=1")
    svc = HighScaleService(service_id=_SVC, client=_StubClient(), cursor_secret=b"secret", request_watermark=None)
    start_iso, end_iso = "2026-12-25T10:00:00Z", "2026-12-26T10:00:00Z"
    s_dt, e_dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC), datetime(2026, 12, 26, 10, 0, tzinfo=UTC)

    hs_network.network_health(svc, NetworkHealthRequest(bucket_seconds=3600, top_n=10), start_iso, end_iso)
    hs_network.get_pop_health(svc, s_dt, e_dt)
    hs_network.get_transport_metrics(svc, start_iso, end_iso)

    assert not any("/* hs_network:heatmap_whole_v2 */" in s for s in calls)
    for tag in ("map_metro_v2", "heatmap_v2", "pop_v2", "transport_v2"):
        sql = next(s for s in calls if f"/* hs_network:{tag} */" in s)
        assert "_hist_bounds" not in sql, f"{tag} should not carry _hist_bounds when no raw spans are stitched"
    for tag in ("heatmap_v2", "transport_v2"):
        sql = next(s for s in calls if f"/* hs_network:{tag} */" in s)
        assert "reinterpretAsUInt64" in sql, f"{tag} should keep UInt64 bit-order keys for signed sketches"
    pop_sql = next(s for s in calls if "/* hs_network:pop_v2 */" in s)
    assert "reinterpretAsUInt64" not in pop_sql
    assert pop_sql.count("arraySum(rtt_m.2)") == 1
    assert pop_sql.count("arrayCumSum(rtt_m.2)") == 1
    mm_sql = next(s for s in calls if "/* hs_network:map_metro_v2 */" in s)
    assert "sumMap" not in mm_sql and "tcp_rtt_sk_v" not in mm_sql
    assert "(is_metro = 1 AND rn <= 200) OR (is_metro = 0 AND rn <= 100)" in mm_sql
    hm_sql = next(s for s in calls if "/* hs_network:heatmap_v2 */" in s)
    assert "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in hm_sql
    assert hm_sql.index("FROM (") < hm_sql.index("arrayCumSum(rtt_m.2)") < hm_sql.index("LIMIT 200 BY is_whole, asn")
    assert hm_sql.count("arraySum(rtt_m.2)") == 1
    assert hm_sql.count("arrayCumSum(rtt_m.2)") == 1


def test_quality_v1_rollup_bars_sql_is_valid_when_sampled(monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression test for the stray adjacent string literal in _rollup_bars_only when scale_mul is non-empty."""
    from chdb.session import Session

    _clear_net_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    events = _edge_events()
    dim_rows = _build_dim_rows(events, sem_ver_by_minute={0: 1, 1: 1, 2: 1, 3: 1})
    s_dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    e_dt = datetime(2026, 12, 25, 10, 4, tzinfo=UTC)
    monkeypatch.setattr(hs_network, "_network_v2_coverage_status", lambda *_a, **_kw: "legacy")
    monkeypatch.setattr(hs_network, "_network_dim_sample_stride", lambda _span_s: 2)
    monkeypatch.setattr(hs_network, "_network_dim_time_sample_clause", lambda _stride, **_kw: ("", 2))

    with Session() as db:
        _seed_network_db(db, events, dim_rows=dim_rows, ea=1)
        client = _ChdbClient(db)
        nq = hs_network.network_quality(
            _svc(client),
            NetworkQualityRequest(region_country="US"),
            s_dt.isoformat(),
            e_dt.isoformat(),
        )
    assert any("toUInt64(round(sum(" in s and " * 2)) AS reqs" in s for s, _ in client.calls)
    assert nq.by_country


def test_f64_order_key_roundtrips_signed_values_in_chdb() -> None:
    from chdb.session import Session

    key_expr = hs_network._f64_order_key_expr("_v")
    inv_expr = hs_network._f64_key_to_val_expr("_k")
    with Session() as db:
        raw = str(
            db.query(
                f"SELECT _v, ({key_expr}) AS _k, ({inv_expr}) AS back "
                "FROM (SELECT arrayJoin([-50000.0, -0.5, -0.0, 0.0, 0.5, 100.0, 60000000.0]) AS _v) "
                "ORDER BY _k ASC",
                "JSON",
            )
        )
    rows = json.loads(raw)["data"]
    assert [r["back"] for r in rows] == [-50000, -0.5, 0, 0, 0.5, 100, 60000000]
    assert rows[2]["_k"] == rows[3]["_k"]
    assert [r["_k"] for r in rows] == sorted(r["_k"] for r in rows)
