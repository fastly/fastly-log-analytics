"""Real chdb parity and fallback tests for `network_minute_dimensions` semantic_version = 2 reads."""

from __future__ import annotations

import json
import math
import threading
from collections import defaultdict
from concurrent.futures import Future
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.cache_state import classify as classify_cache_state
from backend.high_scale import network as hs_network
from backend.high_scale._common import sketch
from backend.high_scale.capture import capture_mask
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.network import (
    _invalidate_network_caches,
    _network_memo,
    _network_v2_coverage_status,
    get_pop_health,
    get_transport_metrics,
    network_bundle,
    network_health,
    network_quality,
)
from backend.models.analytics import (
    NetworkBundleRequest,
    NetworkHealthRequest,
    NetworkQualityRequest,
)

_SCHEMA_DIR = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SVC = "svc-net-v2"
_BID_1 = "00000000-0000-4000-8000-000000000001"
_BID_2 = "00000000-0000-4000-8000-000000000002"
_START = "2026-12-25T10:00:00Z"
_END = "2026-12-25T10:03:00Z"


def _clear_caches() -> None:
    _network_memo.cache.clear()
    _invalidate_network_caches(_SVC)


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
        lo = math.floor(pos)
        hi = math.ceil(pos)
        out.append(ordered[lo] if lo == hi else ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo))
    return tuple(out)


def _standalone_network_ddl() -> str:
    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql

    return prepare_schema_sql((_SCHEMA_DIR / "network_schema.sql").read_text(), replicated=False)


def _build_v2_dim_rows(events: list[dict[str, Any]], *, batch_id: str, sem_ver: int = 2) -> list[dict[str, Any]]:
    """Mirror `compute/hs-fast/src/projections.rs` network_v2 aggregation for deterministic chdb seeding."""
    groups: dict[tuple[str, str, str, str], dict[str, Any]] = defaultdict(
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
        status = ev.get("status")
        is_error = status is not None and int(status) >= 500
        tcp_rtt = float(ev["tcp_rtt"]) if ev.get("tcp_rtt") not in (None, "") else None
        ttfb = float(ev["ttfb"]) if ev.get("ttfb") not in (None, "") else None
        ploss = float(ev["ploss"]) if ev.get("ploss") not in (None, "") else None
        c_speed = str(ev.get("c_speed") or "").strip()
        resp_bytes = max(0, int(ev.get("resp_bytes") or 0))
        cache_state = classify_cache_state(str(ev.get("cache") or ""))
        is_hit = cache_state.outcome == "hit"
        is_cacheable = is_hit or cache_state.outcome == "miss"
        delivery_rate = float(ev["delivery_rate"]) if ev.get("delivery_rate") not in (None, "") else None
        transport = str(ev.get("transport") or "").strip()
        is_tcp = transport == "tcp"
        is_non_tq = transport not in ("tcp", "quic")
        retrans = float(ev["retrans"]) if ev.get("retrans") not in (None, "") else None
        retrans_pos = is_tcp and retrans is not None and retrans > 0.0
        retrans_unverified = is_tcp and not bool(ev.get("retrans_verified", True))
        rtt_min = float(ev["rtt_min"]) if ev.get("rtt_min") not in (None, "") else None
        rtt_var = float(ev["rtt_var"]) if ev.get("rtt_var") not in (None, "") else None
        lat = float(ev["lat"]) if ev.get("lat") not in (None, "") else None
        lon = float(ev["lon"]) if ev.get("lon") not in (None, "") else None
        elapsed = float(ev["elapsed"]) if ev.get("elapsed") not in (None, "") else None
        throughput_bps = (
            resp_bytes * 1_000_000.0 / elapsed if (is_hit and elapsed is not None and elapsed > 0) else None
        )

        def _upd(dim: str, val: str, cs: str) -> None:
            acc = groups[(bkt, dim, val, cs)]
            acc["requests"] += 1
            acc["errors"] += int(is_error)
            if tcp_rtt is not None and tcp_rtt > 0:
                acc["tcp_rtts"].append(tcp_rtt)
                if dim == "asn":
                    if rtt_min is not None:
                        acc["rtt_mins"].append(rtt_min)
                        acc["rtt_congs"].append(tcp_rtt - rtt_min)
                    if rtt_var is not None:
                        acc["rtt_vars"].append(rtt_var)
            if ttfb is not None and ttfb > 0:
                acc["ttfbs"].append(ttfb)
            if ploss is not None:
                acc["ploss_sum"] += ploss
                acc["ploss_count"] += 1
            acc["bytes"] += resp_bytes
            acc["cache_hits"] += int(is_hit)
            acc["cache_cacheable"] += int(is_cacheable)
            if delivery_rate is not None:
                acc["delivery_rate_sum"] += delivery_rate
                acc["delivery_rate_count"] += 1
            acc["non_tq_count"] += int(is_non_tq)
            acc["retrans_pos_count"] += int(retrans_pos)
            acc["retrans_unverified_count"] += int(retrans_unverified)
            acc["tcp_count"] += int(is_tcp)
            if dim == "geo":
                if acc["lat"] is None and lat is not None and math.isfinite(lat):
                    acc["lat"] = lat
                if acc["lon"] is None and lon is not None and math.isfinite(lon):
                    acc["lon"] = lon
            if dim == "asn" and throughput_bps is not None:
                acc["throughputs"].append(throughput_bps)

        country = str(ev.get("country") or "").strip()
        region = str(ev.get("region") or "").strip()
        city = str(ev.get("city") or "").strip()
        metro = "" if ev.get("metro") in (None, "") else str(ev["metro"])
        pop = str(ev.get("pop") or "").strip()
        asn_val = "" if ev.get("asn") in (None, "") else str(ev["asn"]).strip()
        if country:
            _upd("country", country, "")
        if asn_val:
            _upd("asn", asn_val, c_speed)
        if pop:
            _upd("pop", pop, "")
        if region:
            _upd("region", region, "")
        if sem_ver >= 2:
            _upd("summary", "", "")
            _upd("proto", _clean_proto(str(ev.get("proto") or "").strip()), "")
            if country and tcp_rtt is not None and tcp_rtt > 0:
                _upd("geo", f"{country}\t{city}\t{region}\t{metro}", "")

    out: list[dict[str, Any]] = []
    for (bkt, dim, val, cs), acc in sorted(groups.items()):
        rtt_p50, rtt_p95, rtt_p99 = _pcts(acc["tcp_rtts"], (0.50, 0.95, 0.99))
        ttfb_p50, ttfb_p95 = _pcts(acc["ttfbs"], (0.50, 0.95))
        rtt_sk = sketch(acc["tcp_rtts"]) if sem_ver >= 2 else ([], [])
        ttfb_sk = sketch(acc["ttfbs"]) if sem_ver >= 2 else ([], [])
        rmin_sk = sketch(acc["rtt_mins"]) if (sem_ver >= 2 and dim == "asn") else ([], [])
        rcong_sk = sketch(acc["rtt_congs"]) if (sem_ver >= 2 and dim == "asn") else ([], [])
        rvar_sk = sketch(acc["rtt_vars"]) if (sem_ver >= 2 and dim == "asn") else ([], [])
        tp_sk = sketch(acc["throughputs"]) if (sem_ver >= 2 and dim == "asn") else ([], [])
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
                "tcp_rtt_sum": sum(acc["tcp_rtts"]) if acc["tcp_rtts"] else None,
                "tcp_rtt_p50_us": rtt_p50,
                "tcp_rtt_p95_us": rtt_p95,
                "tcp_rtt_p99_us": rtt_p99,
                "ploss_sum": acc["ploss_sum"] if acc["ploss_count"] > 0 else None,
                "ploss_count": acc["ploss_count"],
                "ttfb_p50_us": ttfb_p50,
                "ttfb_p95_us": ttfb_p95,
                "batch_id": batch_id,
                "publication_state": "visible",
                "bytes": acc["bytes"] if sem_ver >= 2 else 0,
                "cache_hits": acc["cache_hits"] if sem_ver >= 2 else 0,
                "cache_cacheable": acc["cache_cacheable"] if sem_ver >= 2 else 0,
                "delivery_rate_sum": acc["delivery_rate_sum"] if sem_ver >= 2 else 0.0,
                "delivery_rate_count": acc["delivery_rate_count"] if sem_ver >= 2 else 0,
                "non_tq_count": acc["non_tq_count"] if sem_ver >= 2 else 0,
                "retrans_pos_count": acc["retrans_pos_count"] if sem_ver >= 2 else 0,
                "retrans_unverified_count": acc["retrans_unverified_count"] if sem_ver >= 2 else 0,
                "tcp_count": acc["tcp_count"] if sem_ver >= 2 else 0,
                "lat": acc["lat"] if sem_ver >= 2 else None,
                "lon": acc["lon"] if sem_ver >= 2 else None,
                "ttfb_count": len(acc["ttfbs"]) if sem_ver >= 2 else 0,
                "tcp_rtt_sk_v": rtt_sk[0],
                "tcp_rtt_sk_w": rtt_sk[1],
                "ttfb_sk_v": ttfb_sk[0],
                "ttfb_sk_w": ttfb_sk[1],
                "rtt_min_sk_v": rmin_sk[0],
                "rtt_min_sk_w": rmin_sk[1],
                "rtt_cong_sk_v": rcong_sk[0],
                "rtt_cong_sk_w": rcong_sk[1],
                "rtt_var_sk_v": rvar_sk[0],
                "rtt_var_sk_w": rvar_sk[1],
                "throughput_sk_v": tp_sk[0],
                "throughput_sk_w": tp_sk[1],
                "semantic_version": sem_ver,
            }
        )
    return out


def _sample_events() -> list[dict[str, Any]]:
    base = datetime(2026, 12, 25, 10, 0, 0, tzinfo=UTC)
    rows: list[dict[str, Any]] = []
    # Minute 0 (10:00): skewed low RTT cluster (10000-20000us) across US/CA/807/SJC/13335
    for i in range(6):
        rows.append(
            {
                "event_id": f"m0-{i}",
                "timestamp": (base + timedelta(seconds=i * 5)).isoformat(),
                "country": "US",
                "region": "CA",
                "city": "San Jose",
                "metro": "807",
                "lat": 37.3382 if i >= 1 else "",  # First row missing lat/lon to test first-finite lookup.
                "lon": -121.8863 if i >= 1 else "",
                "pop": "SJC",
                "asn": "13335",
                "c_speed": "B" if i < 4 else "M",
                "status": "200" if i < 5 else "503",
                "cache": "HIT" if i < 4 else "MISS",
                "edge": "true",
                "resp_bytes": str(1000 + i * 200),
                "elapsed": str(10000 + i * 2000),
                "ttfb": str(0.02 + i * 0.005),
                "tcp_rtt": str(10000 + i * 2000),
                "rtt_min": "8000",
                "rtt_var": str(1000 + i * 200),
                "ploss": "0.01",
                "delivery_rate": str(500000 + i * 10000),
                "transport": "tcp",
                "retrans": "2" if i == 0 else "0",
                "retrans_verified": True,
                "proto": "3" if i < 3 else "2.0",
            }
        )
    # Minute 1 (10:01): higher RTT tail on US/NY/JFK/13335 + GB/London/LHR/20940 + invalid ASNs
    for i in range(4):
        rows.append(
            {
                "event_id": f"m1-us-{i}",
                "timestamp": (base + timedelta(minutes=1, seconds=i * 10)).isoformat(),
                "country": "US",
                "region": "NY",
                "city": "New York",
                "metro": "501",
                "lat": 40.7128,
                "lon": -74.0060,
                "pop": "JFK",
                "asn": "13335",
                "c_speed": "S",
                "status": "200",
                "cache": "HIT" if i < 2 else "PASS",
                "edge": "true",
                "resp_bytes": "2000",
                "elapsed": "40000",
                "ttfb": str(0.08 + i * 0.02),
                "tcp_rtt": str(40000 + i * 15000),
                "rtt_min": "20000",
                "rtt_var": "4000",
                "ploss": "0.03",
                "delivery_rate": "250000",
                "transport": "tcp",
                "retrans": "1" if i == 1 else "0",
                "retrans_verified": True,
                "proto": "1.1" if i < 2 else "",
            }
        )
    rows.extend(
        [
            {
                "event_id": "m1-gb-0",
                "timestamp": (base + timedelta(minutes=1, seconds=45)).isoformat(),
                "country": "GB",
                "region": "ENG",
                "city": "London",
                "metro": "",
                "lat": 51.5074,
                "lon": -0.1278,
                "pop": "LHR",
                "asn": "20940",
                "c_speed": "",
                "status": "200",
                "cache": "HIT",
                "edge": "true",
                "resp_bytes": "3000",
                "elapsed": "20000",
                "ttfb": "0.03",
                "tcp_rtt": "25000",
                "rtt_min": "18000",
                "rtt_var": "2000",
                "ploss": "0.0",
                "delivery_rate": "800000",
                "transport": "quic",
                "retrans": "0",
                "retrans_verified": True,
                "proto": "3.0",
            },
            {
                "event_id": "m2-gb-0",
                "timestamp": (base + timedelta(minutes=2, seconds=5)).isoformat(),
                "country": "GB",
                "region": "ENG",
                "city": "London",
                "metro": "",
                "lat": 51.5074,
                "lon": -0.1278,
                "pop": "LHR",
                "asn": "20940",
                "c_speed": "B",
                "status": "502",
                "cache": "MISS",
                "edge": "true",
                "resp_bytes": "500",
                "elapsed": "50000",
                "ttfb": "0.09",
                "tcp_rtt": "90000",
                "rtt_min": "22000",
                "rtt_var": "6000",
                "ploss": "0.04",
                "delivery_rate": "100000",
                "transport": "quic",
                "retrans": "0",
                "retrans_verified": True,
                "proto": "2",
            },
            # Invalid ASN (-1) and missing tcp_rtt row in minute 2.
            {
                "event_id": "m2-bad-asn",
                "timestamp": (base + timedelta(minutes=2, seconds=15)).isoformat(),
                "country": "US",
                "region": "CA",
                "city": "San Jose",
                "metro": "807",
                "lat": 37.3382,
                "lon": -121.8863,
                "pop": "SJC",
                "asn": "-1",
                "c_speed": "B",
                "status": "200",
                "cache": "HIT",
                "edge": "true",
                "resp_bytes": "400",
                "elapsed": "15000",
                "ttfb": "0.01",
                "tcp_rtt": "15000",
                "rtt_min": "10000",
                "rtt_var": "500",
                "ploss": "0.0",
                "delivery_rate": "400000",
                "transport": "quic",
                "retrans": "0",
                "retrans_verified": True,
                "proto": "2.0",
            },
            {
                "event_id": "m2-nortt",
                "timestamp": (base + timedelta(minutes=2, seconds=30)).isoformat(),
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
                "edge": "true",
                "resp_bytes": "100",
                "elapsed": "5000",
                "ttfb": "0.01",
                "tcp_rtt": "",
                "rtt_min": "",
                "rtt_var": "",
                "ploss": "",
                "delivery_rate": "",
                "transport": "quic",
                "retrans": "0",
                "retrans_verified": True,
                "proto": "1.0",
            },
        ]
    )
    return rows


class _ChdbClient:
    def __init__(self, db: Any) -> None:
        self._db = db
        self._lock = threading.Lock()
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._http = SimpleNamespace(_transport=SimpleNamespace())

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(params or {})))
        bound = {
            k: v.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if isinstance(v, datetime) else str(v)
            for k, v in (params or {}).items()
        }
        with self._lock:
            raw = str(self._db.query(sql, "JSON", params=bound)).strip()
        return json.loads(raw)["data"] if raw else []

    def matching(self, needle: str) -> list[str]:
        return [sql for sql, _ in self.calls if needle in sql]


def _seed_db(
    db: Any,
    events: list[dict[str, Any]],
    *,
    dim_rows: list[dict[str, Any]] | None = None,
    include_agg_rows: bool = True,
    extra_agg_rows: list[dict[str, Any]] | None = None,
    batch_ids: tuple[str, ...] = (_BID_1,),
) -> None:
    db.query("SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'")
    for tbl in (
        "high_scale_batch_publications",
        "request_facts",
        "request_aggregates",
        "network_minute_dimensions",
    ):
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
    db.query(_standalone_network_ddl())

    pub_lines = []
    for bid in batch_ids:
        for domain in ("request", "request_aggregate", "network_dimensions"):
            pub_lines.append(f"('{_SVC}', '{domain}', '1', '{bid}', 'visible', 1)")
    db.query("INSERT INTO high_scale_batch_publications VALUES " + ", ".join(pub_lines))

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
                "edge",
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
            )
        }
        # Raw network_health in legacy/chdb reads `custom_fields['tcp_rtt_min']`? No, it reads `rtt_min` and `rtt_var` and `ploss`.
        fact_rows.append(
            {
                "service_id": _SVC,
                "event_id": ev["event_id"],
                "event_timestamp": ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                "batch_id": _BID_1,
                "publication_state": "visible",
                "line_ordinal": idx + 1,
                "country": str(ev.get("country") or ""),
                "custom_fields": cf,
                "capture_v1": retrans_bit if ev.get("retrans_verified", True) else 0,
            }
        )
        if include_agg_rows:
            if cf["status"]:
                agg_counts[(bkt, "status", cf["status"])] += 1
            if cf["cache"]:
                agg_counts[(bkt, "cache", cf["cache"])] += 1
            if cf["asn"]:
                agg_counts[(bkt, "asn", cf["asn"])] += 1
            if cf["proto"]:
                agg_counts[(bkt, "proto", cf["proto"])] += 1
            if cf["edge"]:
                agg_counts[(bkt, "edge", cf["edge"])] += 1

    db.query("INSERT INTO request_facts FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in fact_rows))
    agg_rows = [
        {
            "service_id": _SVC,
            "bucket_start": bkt,
            "dimension": dim,
            "value": val,
            "request_count": cnt,
            "batch_id": _BID_1,
            "publication_state": "visible",
        }
        for (bkt, dim, val), cnt in sorted(agg_counts.items())
    ]
    if extra_agg_rows:
        agg_rows.extend(extra_agg_rows)
    if agg_rows:
        db.query("INSERT INTO request_aggregates FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in agg_rows))
    if dim_rows:
        db.query(
            "INSERT INTO network_minute_dimensions FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in dim_rows)
        )


def _svc(client: _ChdbClient) -> HighScaleService:
    return HighScaleService(service_id=_SVC, client=client, cursor_secret=b"secret", request_watermark=None)


@pytest.mark.no_postgres
@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_network_v2_rollup_matches_raw_chdb_across_all_endpoints(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    events = _sample_events()
    v2_rows = _build_v2_dim_rows(events, batch_id=_BID_1, sem_ver=2)
    s_dt, e_dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC), datetime(2026, 12, 25, 10, 3, tzinfo=UTC)
    q_req = NetworkQualityRequest(region_country="US", start_time=_START, end_time=_END)
    nh_req = NetworkHealthRequest(start_time=_START, end_time=_END, bucket_seconds=60, top_n=10)

    with Session() as db:
        _seed_db(db, events, dim_rows=[])
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        raw_client = _ChdbClient(db)
        raw_tr = get_transport_metrics(_svc(raw_client), _START, _END)
        _clear_caches()
        raw_pop = get_pop_health(_svc(raw_client), s_dt, e_dt)
        _clear_caches()
        raw_q = network_quality(_svc(raw_client), q_req, _START, _END)
        _clear_caches()
        raw_nh = network_health(_svc(raw_client), nh_req, _START, _END)

        _clear_caches()
        _seed_db(db, events, dim_rows=v2_rows)
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        v2_client = _ChdbClient(db)
        v2_tr = get_transport_metrics(_svc(v2_client), _START, _END)
        assert not v2_client.matching("FROM request_facts"), "transport v2 must not scan request_facts"
        _clear_caches()
        v2_client.calls.clear()
        v2_pop = get_pop_health(_svc(v2_client), s_dt, e_dt)
        assert not v2_client.matching("FROM request_facts"), "pop_health v2 must not scan request_facts"
        _clear_caches()
        v2_client.calls.clear()
        v2_q = network_quality(_svc(v2_client), q_req, _START, _END)
        for sql in v2_client.matching("FROM request_facts"):
            assert "cache_state" in sql, f"Unexpected raw request_facts scan in network_quality: {sql}"
        _clear_caches()
        v2_client.calls.clear()
        v2_nh = network_health(_svc(v2_client), nh_req, _START, _END)
        # Only shielding_analysis probe may touch request_facts on covered v2 windows.
        for sql in v2_client.matching("FROM request_facts"):
            assert "custom_fields['prid']" in sql, f"Unexpected raw request_facts scan in network_health: {sql}"
        assert v2_client.matching("/* hs_network:heatmap_v2 */")
        assert v2_client.matching("/* hs_network:map_metro_v2 */")

    assert v2_tr.total_requests == raw_tr.total_requests == len(events)
    assert v2_tr.bandwidth_bytes == raw_tr.bandwidth_bytes
    assert v2_tr.retrans_rate_pct == pytest.approx(raw_tr.retrans_rate_pct, rel=1e-6)
    assert v2_tr.packet_loss_pct == pytest.approx(raw_tr.packet_loss_pct, abs=0.01)
    assert v2_tr.delivery_rate_mbps == pytest.approx(raw_tr.delivery_rate_mbps, abs=0.01)
    assert sorted((p.protocol, p.requests) for p in v2_tr.protocol_distribution) == sorted(
        (p.protocol, p.requests) for p in raw_tr.protocol_distribution
    )
    assert v2_tr.tcp_rtt_p50_ms == pytest.approx(raw_tr.tcp_rtt_p50_ms, rel=0.08)
    assert v2_tr.tcp_rtt_p95_ms == pytest.approx(raw_tr.tcp_rtt_p95_ms, rel=0.08)
    assert v2_tr.tcp_rtt_p99_ms == pytest.approx(raw_tr.tcp_rtt_p99_ms, rel=0.08)

    raw_pop_map = {p.pop: p for p in raw_pop.data}
    v2_pop_map = {p.pop: p for p in v2_pop.data}
    assert set(v2_pop_map) == set(raw_pop_map) == {"SJC", "JFK", "LHR"}
    for code, rp in raw_pop_map.items():
        vp = v2_pop_map[code]
        assert vp.requests == rp.requests
        assert vp.errors == rp.errors
        assert vp.error_rate == rp.error_rate
        assert vp.cache_hits == rp.cache_hits
        assert vp.cache_cacheable == rp.cache_cacheable
        assert vp.cache_hit_rate == rp.cache_hit_rate
        assert vp.bandwidth_bytes == rp.bandwidth_bytes
        assert vp.p50_rtt_us == pytest.approx(rp.p50_rtt_us, rel=0.08)
        assert vp.p95_ttfb_ms == pytest.approx(rp.p95_ttfb_ms, rel=0.08)

    assert [(r["value"], r["reqs"]) for r in v2_q.by_country] == [(r["value"], r["reqs"]) for r in raw_q.by_country]
    assert [(r["value"], r["reqs"]) for r in v2_q.by_asn] == [(r["value"], r["reqs"]) for r in raw_q.by_asn]
    assert [(r["value"], r["reqs"]) for r in v2_q.by_pop] == [(r["value"], r["reqs"]) for r in raw_q.by_pop]
    assert [(r["value"], r["reqs"]) for r in v2_q.by_region] == [(r["value"], r["reqs"]) for r in raw_q.by_region]
    for attr in ("by_country", "by_asn", "by_pop", "by_region"):
        for vr, rr in zip(getattr(v2_q, attr), getattr(raw_q, attr), strict=True):
            assert vr["rtt_ms"] == pytest.approx(rr["rtt_ms"], abs=0.02)

    assert v2_nh.has_data is True
    assert v2_nh.summary.total_reqs == raw_nh.summary.total_reqs
    assert v2_nh.countries == raw_nh.countries
    assert v2_nh.has_metro == raw_nh.has_metro
    assert [(c.name, c.lat, c.lon) for c in v2_nh.cities] == [(c.name, c.lat, c.lon) for c in raw_nh.cities]
    assert [(m.city, m.total_reqs) for m in v2_nh.metro_leaderboard] == [
        (m.city, m.total_reqs) for m in raw_nh.metro_leaderboard
    ]
    raw_lb = {r.asn: r for r in raw_nh.leaderboard}
    v2_lb = {r.asn: r for r in v2_nh.leaderboard}
    assert set(v2_lb) == set(raw_lb) == {13335, 20940}
    for asn, rl in raw_lb.items():
        vl = v2_lb[asn]
        assert vl.total_reqs == rl.total_reqs
        assert vl.c_speed_mix == rl.c_speed_mix
        assert vl.p95_rtt_us == pytest.approx(rl.p95_rtt_us, rel=0.08)
        assert vl.p99_rtt_us == pytest.approx(rl.p99_rtt_us, rel=0.08)
    raw_hm = {h["asn"]: {b["bucket"]: b for b in h["buckets"]} for h in raw_nh.heatmap}
    v2_hm = {h["asn"]: {b["bucket"]: b for b in h["buckets"]} for h in v2_nh.heatmap}
    assert set(v2_hm) == set(raw_hm)
    for asn, rbkts in raw_hm.items():
        assert set(v2_hm[asn]) == set(rbkts)
        for bkt, rb in rbkts.items():
            vb = v2_hm[asn][bkt]
            assert vb["reqs"] == rb["reqs"]
            assert vb["rtt_med_us"] == pytest.approx(rb["rtt_med_us"], rel=0.08)
            assert vb["rtt_baseline_us"] == pytest.approx(rb["rtt_baseline_us"], rel=0.08)
            assert vb["rtt_congestion_us"] == pytest.approx(rb["rtt_congestion_us"], rel=0.08)
            assert vb["rtt_jitter_us"] == pytest.approx(rb["rtt_jitter_us"], rel=0.08)
            assert vb["throughput_bps"] == pytest.approx(rb["throughput_bps"], rel=0.08)


@pytest.mark.no_postgres
def test_network_v2_bundle_checks_coverage_once_and_skips_raw_facts(monkeypatch: pytest.MonkeyPatch) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    events = _sample_events()
    v2_rows = _build_v2_dim_rows(events, batch_id=_BID_1, sem_ver=2)

    with Session() as db:
        _seed_db(db, events, dim_rows=v2_rows)
        client = _ChdbClient(db)
        req = NetworkBundleRequest(start_time=_START, end_time=_END, bucket_seconds=60, top_n=10)
        resp = network_bundle(_svc(client), req, _START, _END)

    assert resp.health is not None and resp.health.has_data is True
    assert resp.quality is not None
    assert resp.pop_health is not None
    assert resp.transport is not None and resp.transport.total_requests == len(events)
    assert len(client.matching("/* network:v2_coverage */")) == 1
    non_raw_exempt_facts = [
        sql
        for sql in client.matching("FROM request_facts")
        if "cache_state" not in sql and "custom_fields['prid']" not in sql
    ]
    assert non_raw_exempt_facts == []


@pytest.mark.no_postgres
@pytest.mark.parametrize("reason", ["retrans_unverified", "non_tq"])
def test_network_v2_retrans_returns_null_when_unverified_or_non_tq(
    monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    events = [
        {
            "event_id": "e1",
            "timestamp": "2026-12-25T10:00:10Z",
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
            "edge": "true",
            "resp_bytes": "1000",
            "elapsed": "10000",
            "ttfb": "0.02",
            "tcp_rtt": "20000",
            "rtt_min": "15000",
            "rtt_var": "1000",
            "ploss": "0.01",
            "delivery_rate": "500000",
            "transport": "tcp" if reason == "retrans_unverified" else "udp",
            "retrans": "2",
            "retrans_verified": reason != "retrans_unverified",
            "proto": "2.0",
        }
    ]
    with Session() as db:
        _seed_db(db, events, dim_rows=_build_v2_dim_rows(events, batch_id=_BID_1, sem_ver=2))
        client = _ChdbClient(db)
        tr = get_transport_metrics(_svc(client), "2026-12-25T10:00:00Z", "2026-12-25T10:01:00Z")

    assert not client.matching("FROM request_facts")
    assert tr.retrans_rate_pct is None


@pytest.mark.no_postgres
def test_network_v2_weighted_sketch_merges_skewed_minutes(monkeypatch: pytest.MonkeyPatch) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    base = datetime(2026, 12, 25, 10, 0, 0, tzinfo=UTC)
    events = [
        {
            "event_id": f"f-{i}",
            "timestamp": (base + timedelta(seconds=i % 55)).isoformat(),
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
            "edge": "true",
            "resp_bytes": "1000",
            "elapsed": "10000",
            "ttfb": "0.01",
            "tcp_rtt": "10000",
            "rtt_min": "8000",
            "rtt_var": "500",
            "ploss": "0.0",
            "delivery_rate": "500000",
            "transport": "tcp",
            "retrans": "0",
            "retrans_verified": True,
            "proto": "2.0",
        }
        for i in range(90)
    ] + [
        {
            "event_id": f"s-{i}",
            "timestamp": (base + timedelta(minutes=1, seconds=i * 3)).isoformat(),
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
            "edge": "true",
            "resp_bytes": "1000",
            "elapsed": "10000",
            "ttfb": "0.20",
            "tcp_rtt": "200000",
            "rtt_min": "150000",
            "rtt_var": "10000",
            "ploss": "0.0",
            "delivery_rate": "100000",
            "transport": "tcp",
            "retrans": "0",
            "retrans_verified": True,
            "proto": "2.0",
        }
        for i in range(10)
    ]
    with Session() as db:
        _seed_db(db, events, dim_rows=_build_v2_dim_rows(events, batch_id=_BID_1, sem_ver=2))
        client = _ChdbClient(db)
        tr = get_transport_metrics(_svc(client), "2026-12-25T10:00:00Z", "2026-12-25T10:02:00Z")

    assert not client.matching("FROM request_facts")
    assert tr.tcp_rtt_p50_ms == pytest.approx(10.0, rel=0.05)
    assert tr.tcp_rtt_p95_ms == pytest.approx(200.0, rel=0.05)
    assert tr.tcp_rtt_p99_ms == pytest.approx(200.0, rel=0.05)


@pytest.mark.no_postgres
@pytest.mark.parametrize("gap_mode", ["missing_minute", "partial_batch", "mixed_missing_minute", "mixed_partial_v2"])
def test_network_v2_partial_coverage_falls_back_to_raw(monkeypatch: pytest.MonkeyPatch, gap_mode: str) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    events = _sample_events()
    v2_rows = _build_v2_dim_rows(events, batch_id=_BID_1, sem_ver=2)
    extra_agg: list[dict[str, Any]] = []
    if gap_mode == "missing_minute":
        dim_rows = [r for r in v2_rows if not r["bucket_start"].startswith("2026-12-25 10:02:")]
        batch_ids: tuple[str, ...] = (_BID_1,)
    elif gap_mode == "partial_batch":
        dim_rows = v2_rows
        extra_agg.append(
            {
                "service_id": _SVC,
                "bucket_start": "2026-12-25 10:00:00",
                "dimension": "status",
                "value": "200",
                "request_count": 100,
                "batch_id": _BID_2,
                "publication_state": "visible",
            }
        )
        batch_ids = (_BID_1, _BID_2)
    elif gap_mode == "mixed_missing_minute":
        m0_rows = _build_v2_dim_rows([e for e in events if "10:00:" in e["timestamp"]], batch_id=_BID_1, sem_ver=2)
        m1_legacy = _build_v2_dim_rows([e for e in events if "10:01:" in e["timestamp"]], batch_id=_BID_2, sem_ver=1)
        dim_rows = m0_rows + m1_legacy
        batch_ids = (_BID_1, _BID_2)
    else:
        m0_rows = _build_v2_dim_rows([e for e in events if "10:00:" in e["timestamp"]], batch_id=_BID_1, sem_ver=2)
        m1_legacy = _build_v2_dim_rows([e for e in events if "10:01:" in e["timestamp"]], batch_id=_BID_2, sem_ver=1)
        m2_rows = _build_v2_dim_rows([e for e in events if "10:02:" in e["timestamp"]], batch_id=_BID_1, sem_ver=2)
        dim_rows = m0_rows + m1_legacy + m2_rows
        extra_agg.append(
            {
                "service_id": _SVC,
                "bucket_start": "2026-12-25 10:00:00",
                "dimension": "status",
                "value": "200",
                "request_count": 100,
                "batch_id": _BID_2,
                "publication_state": "visible",
            }
        )
        batch_ids = (_BID_1, _BID_2)

    with Session() as db:
        _seed_db(db, events, dim_rows=dim_rows, extra_agg_rows=extra_agg, batch_ids=batch_ids)
        client = _ChdbClient(db)
        cov = _network_v2_coverage_status(
            client, _SVC, datetime(2026, 12, 25, 10, 0, tzinfo=UTC), datetime(2026, 12, 25, 10, 3, tzinfo=UTC)
        )
        tr = get_transport_metrics(_svc(client), _START, _END)
        pop = get_pop_health(
            _svc(client), datetime(2026, 12, 25, 10, 0, tzinfo=UTC), datetime(2026, 12, 25, 10, 3, tzinfo=UTC)
        )
        nh = network_health(
            _svc(client), NetworkHealthRequest(start_time=_START, end_time=_END, bucket_seconds=60), _START, _END
        )
        nq = network_quality(_svc(client), NetworkQualityRequest(region_country="US"), _START, _END)

    assert cov == "incomplete"
    assert tr.total_requests == len(events)
    assert sum(p.requests for p in pop.data) == len(events)
    assert nh.has_data is True
    assert sum(r["reqs"] for r in nq.by_country) == sum(1 for e in events if e.get("tcp_rtt"))
    assert client.matching("/* network:v2_coverage */")
    assert client.matching("FROM request_facts"), f"{gap_mode} must read request_facts for uncovered data"
    # Pure-v2 gap modes stitch rollups + raw in pop_health, network_health, and quality;
    # mixed modes over 50% uncovered fall back completely.
    assert not client.matching("/* hs_network:transport_v2 */")
    if gap_mode in ("missing_minute", "partial_batch"):
        assert any("UNION ALL" in sql for sql in client.matching("/* hs_network:quality_v2 */"))
        assert any("UNION ALL" in sql for sql in client.matching("/* hs_network:pop_v2 */"))
        assert any("UNION ALL" in sql for sql in client.matching("/* hs_network:heatmap_v2 */"))
    else:
        assert not client.matching("/* hs_network:quality_v2 */")
        assert not client.matching("/* hs_network:pop_v2 */")
        assert not client.matching("/* hs_network:heatmap_v2 */")


@pytest.mark.no_postgres
@pytest.mark.parametrize("mode", ["all_v1", "mixed_by_minute", "mixed_same_minute"])
def test_network_v2_legacy_and_mixed_windows_stay_on_v1_rollups(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    events = _sample_events()
    if mode == "all_v1":
        dim_rows = _build_v2_dim_rows(events, batch_id=_BID_2, sem_ver=1)
        batch_ids: tuple[str, ...] = (_BID_1, _BID_2)
    elif mode == "mixed_by_minute":
        m0_rows = _build_v2_dim_rows([e for e in events if "10:00:" in e["timestamp"]], batch_id=_BID_1, sem_ver=2)
        m1_legacy = _build_v2_dim_rows([e for e in events if "10:01:" in e["timestamp"]], batch_id=_BID_2, sem_ver=1)
        m2_rows = _build_v2_dim_rows([e for e in events if "10:02:" in e["timestamp"]], batch_id=_BID_1, sem_ver=2)
        dim_rows = m0_rows + m1_legacy + m2_rows
        batch_ids = (_BID_1, _BID_2)
    else:
        m0_events = [e for e in events if "10:00:" in e["timestamp"]]
        m0_legacy = _build_v2_dim_rows(m0_events[:3], batch_id=_BID_2, sem_ver=1)
        m0_v2 = _build_v2_dim_rows(m0_events[3:], batch_id=_BID_1, sem_ver=2)
        rest_v2 = _build_v2_dim_rows([e for e in events if "10:00:" not in e["timestamp"]], batch_id=_BID_1, sem_ver=2)
        dim_rows = m0_legacy + m0_v2 + rest_v2
        batch_ids = (_BID_1, _BID_2)

    s_dt, e_dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC), datetime(2026, 12, 25, 10, 3, tzinfo=UTC)
    with Session() as db:
        _seed_db(db, events, dim_rows=dim_rows, batch_ids=batch_ids)
        client = _ChdbClient(db)
        cov = _network_v2_coverage_status(client, _SVC, s_dt, e_dt)
        tr = get_transport_metrics(_svc(client), _START, _END)
        client.calls.clear()
        pop = get_pop_health(_svc(client), s_dt, e_dt)
        pop_calls = list(client.calls)
        client.calls.clear()
        nh = network_health(
            _svc(client), NetworkHealthRequest(start_time=_START, end_time=_END, bucket_seconds=60), _START, _END
        )
        nh_calls = list(client.calls)
        client.calls.clear()
        nq = network_quality(_svc(client), NetworkQualityRequest(region_country="US"), _START, _END)
        nq_calls = list(client.calls)

    assert cov == "legacy"
    assert tr.total_requests == len(events)
    assert sum(p.requests for p in pop.data) == len(events)
    assert nh.has_data is True
    assert sum(r["reqs"] for r in nq.by_country) == sum(1 for e in events if e.get("tcp_rtt"))
    assert any("FROM network_minute_dimensions" in s for s, _ in pop_calls)
    assert not any("quantileTDigest" in s for s, _ in pop_calls)
    assert any("FROM network_minute_dimensions" in s for s, _ in nq_calls)
    if mode == "all_v1":
        assert not any("/* hs_network:pop_v2 */" in s for s, _ in pop_calls)
        assert not any("/* hs_network:quality_v2 */" in s for s, _ in nq_calls)
        assert not any("/* hs_network:heatmap_v2 */" in s for s, _ in nh_calls)
        for sql, _ in nq_calls:
            if "FROM request_facts" in sql:
                assert "cache_state" in sql or "'region' AS dimension" in sql, (
                    f"Unexpected raw bar scan in legacy network_quality: {sql}"
                )
    else:
        assert any("/* hs_network:pop_v2 */" in s and "UNION ALL" in s for s, _ in pop_calls)
        assert any("/* hs_network:quality_v2 */" in s and "UNION ALL" in s for s, _ in nq_calls)
        assert any("/* hs_network:heatmap_v2 */" in s and "UNION ALL" in s for s, _ in nh_calls)


@pytest.mark.no_postgres
@pytest.mark.parametrize("use_v2", [False, True])
def test_network_health_falls_back_when_top_asn_fut_times_out(monkeypatch: pytest.MonkeyPatch, use_v2: bool) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(hs_network, "_TOP_ASN_WAIT_TIMEOUT_S", 0.05)
    events = _sample_events()
    dim_rows = _build_v2_dim_rows(events, batch_id=_BID_1, sem_ver=2 if use_v2 else 1)
    top_asn_fut: Future[list[int] | None] = Future()

    with Session() as db:
        _seed_db(db, events, dim_rows=dim_rows, batch_ids=(_BID_1,))
        client = _ChdbClient(db)
        resp = network_health(
            _svc(client),
            NetworkHealthRequest(start_time=_START, end_time=_END, bucket_seconds=60, top_n=10),
            _START,
            _END,
            top_asn_fut=top_asn_fut,
        )

    assert not top_asn_fut.done()
    top_asn_fut.set_result([13335])
    assert resp.has_data is True
    assert resp.leaderboard
    if use_v2:
        assert client.matching("/* hs_network:top_asns_v2 */")
        assert client.matching("/* hs_network:heatmap_v2 */")
    else:
        assert client.matching("dimension='asn'")


@pytest.mark.no_postgres
def test_network_bundle_succeeds_when_quality_exceeds_top_asn_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(hs_network, "_TOP_ASN_WAIT_TIMEOUT_S", 0.05)
    events = _sample_events()
    m0_rows = _build_v2_dim_rows([e for e in events if "10:00:" in e["timestamp"]], batch_id=_BID_1, sem_ver=2)
    m1_legacy = _build_v2_dim_rows([e for e in events if "10:01:" in e["timestamp"]], batch_id=_BID_2, sem_ver=1)
    m2_rows = _build_v2_dim_rows([e for e in events if "10:02:" in e["timestamp"]], batch_id=_BID_1, sem_ver=2)
    release_quality = threading.Event()
    quality_delayed = False
    delay_lock = threading.Lock()

    class _SlowQualityChdbClient(_ChdbClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            nonlocal quality_delayed
            if "dimension IN ('country', 'asn', 'pop')" in sql and "/* network:v2_coverage */" not in sql:
                with delay_lock:
                    should_wait = not quality_delayed
                    quality_delayed = True
                if should_wait:
                    assert release_quality.wait(timeout=3.0), "health never fell back from top_asn timeout"
            if "dimension='asn'" in sql:
                release_quality.set()
            return super().execute(sql, params)

    with Session() as db:
        _seed_db(db, events, dim_rows=m0_rows + m1_legacy + m2_rows, batch_ids=(_BID_1, _BID_2))
        client = _SlowQualityChdbClient(db)
        req = NetworkBundleRequest(start_time=_START, end_time=_END, bucket_seconds=60, top_n=10)
        resp = network_bundle(_svc(client), req, _START, _END)

    assert resp.health is not None and resp.health.has_data is True
    assert resp.quality is not None and sum(r["reqs"] for r in resp.quality.by_country) == sum(
        1 for e in events if e.get("tcp_rtt")
    )
    assert resp.pop_health is not None and sum(p.requests for p in resp.pop_health) == len(events)
    assert resp.transport is not None and resp.transport.total_requests == len(events)


@pytest.mark.no_postgres
def test_network_v2_filters_map_asn_partial_minute_and_sub_minute_bucket_fall_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    events = _sample_events()
    v2_rows = _build_v2_dim_rows(events, batch_id=_BID_1, sem_ver=2)

    with Session() as db:
        _seed_db(db, events, dim_rows=v2_rows)
        client = _ChdbClient(db)

        get_transport_metrics(_svc(client), _START, _END, filters={"country": {"mode": "include", "values": ["US"]}})
        assert not client.matching("/* hs_network:transport_v2 */")
        assert client.matching("FROM request_facts")

        client.calls.clear()
        get_transport_metrics(_svc(client), "2026-12-25T10:00:30Z", _END)
        # Partial leading/trailing edges stitch request_facts onto transport_v2 instead of dropping the rollup.
        assert client.matching("/* hs_network:transport_v2 */")
        assert client.matching("FROM request_facts")

        client.calls.clear()
        network_health(
            _svc(client),
            NetworkHealthRequest(start_time=_START, end_time=_END, bucket_seconds=60, map_asn="13335"),
            _START,
            _END,
        )
        assert not client.matching("/* hs_network:heatmap_v2 */")
        assert client.matching("FROM request_facts")

        client.calls.clear()
        network_health(
            _svc(client),
            NetworkHealthRequest(start_time=_START, end_time=_END, bucket_seconds=30),
            _START,
            _END,
        )
        assert not client.matching("/* hs_network:heatmap_v2 */")
        assert client.matching("FROM request_facts")


@pytest.mark.no_postgres
def test_network_v2_coverage_populates_window_rows_cache_and_skips_region_scale(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from chdb.session import Session

    from backend.high_scale import network as hs_network

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    events = _sample_events()
    v2_rows = _build_v2_dim_rows(events, batch_id=_BID_1, sem_ver=2)
    s_dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    e_dt = datetime(2026, 12, 25, 10, 3, tzinfo=UTC)

    def _fail_stride(*_args: Any, **_kwargs: Any) -> int:
        raise AssertionError("_hs_effective_network_stride must not run on v2-covered network_quality")

    with Session() as db:
        _seed_db(db, events, dim_rows=v2_rows)
        client = _ChdbClient(db)
        monkeypatch.setattr(hs_network, "_hs_effective_network_stride", _fail_stride)
        nq = network_quality(_svc(client), NetworkQualityRequest(region_country="US"), _START, _END)
        cached_total = hs_network._cached_window_rows(client, _SVC, s_dt, e_dt)
        cov_calls = client.matching("/* network:v2_coverage */")
        win_calls = client.matching("/* hs_network:window_rows */")

    assert sum(r["reqs"] for r in nq.by_country) == sum(1 for e in events if e.get("tcp_rtt"))
    assert len(cov_calls) == 1
    assert "sum(agg_cache_reqs) AS total_rows" in cov_calls[0]
    assert cached_total == float(len(events))
    assert win_calls == []

    # Partial-minute windows return unavailable and do not populate _window_rows_cache.
    _clear_caches()
    with Session() as db:
        _seed_db(db, events, dim_rows=v2_rows)
        client_pm = _ChdbClient(db)
        s_pm = datetime(2026, 12, 25, 10, 0, 30, tzinfo=UTC)
        assert _network_v2_coverage_status(client_pm, _SVC, s_pm, e_dt) == "unavailable"
        assert hs_network._cached_window_rows(client_pm, _SVC, s_pm, e_dt) is None

    # Legacy window still caches total_rows from network:v2_coverage so region_scale avoids hs_network:window_rows.
    _clear_caches()
    legacy_rows = _build_v2_dim_rows(events, batch_id=_BID_2, sem_ver=1)
    with Session() as db:
        _seed_db(db, events, dim_rows=legacy_rows, batch_ids=(_BID_1, _BID_2))
        client_leg = _ChdbClient(db)
        assert _network_v2_coverage_status(client_leg, _SVC, s_dt, e_dt) == "legacy"
        assert hs_network._cached_window_rows(client_leg, _SVC, s_dt, e_dt) == float(len(events))
        assert hs_network._hs_window_rows_from_aggregates(client_leg, _SVC, s_dt, e_dt) == float(len(events))
        assert client_leg.matching("/* hs_network:window_rows */") == []


@pytest.mark.no_postgres
def test_legacy_bundle_shares_pop_fact_with_exact_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    events = _sample_events()
    legacy_rows = _build_v2_dim_rows(events, batch_id=_BID_2, sem_ver=1)
    s_dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    e_dt = datetime(2026, 12, 25, 10, 3, tzinfo=UTC)

    with Session() as db:
        _seed_db(db, events, dim_rows=legacy_rows, batch_ids=(_BID_1, _BID_2))
        client_bundle = _ChdbClient(db)
        req = NetworkBundleRequest(start_time=_START, end_time=_END, bucket_seconds=60, top_n=10)
        bundle = network_bundle(_svc(client_bundle), req, _START, _END)

        _clear_caches()
        client_solo = _ChdbClient(db)
        solo_tr = get_transport_metrics(_svc(client_solo), _START, _END)
        solo_pop = get_pop_health(_svc(client_solo), s_dt, e_dt)

    assert bundle.transport is not None and bundle.pop_health is not None
    assert bundle.transport.model_dump(exclude={"section_timings", "response_cache", "is_cached"}) == (
        solo_tr.model_dump(exclude={"section_timings", "response_cache", "is_cached"})
    )
    assert [p.model_dump() for p in bundle.pop_health] == [p.model_dump() for p in solo_pop.data]
    tr_fact_sqls = [s for s in client_bundle.matching("FROM request_facts") if "AS avg_retrans" in s]
    assert len(tr_fact_sqls) == 1
    assert "pop_reqs_map" in tr_fact_sqls[0]
    assert "pop_hits_map" in tr_fact_sqls[0]
    assert "pop_cacheable_map" in tr_fact_sqls[0]
    assert "pop_bytes_map" in tr_fact_sqls[0]
    assert [s for s in client_bundle.matching("FROM request_facts") if "AS cache_hits" in s] == []


@pytest.mark.no_postgres
def test_active_minute_pk_fallback_parity_and_empty_fallback_to_full_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    # 2-minute concentrated burst inside a 24h window chosen to miss the 16 PK sample slices.
    burst_start = datetime(2026, 12, 25, 0, 10, 0, tzinfo=UTC)
    end_dt = datetime(2026, 12, 26, 0, 0, 0, tzinfo=UTC)
    start_dt = end_dt - timedelta(hours=24)
    start_iso, end_iso = start_dt.isoformat(), end_dt.isoformat()
    sample_windows = hs_network._network_time_sample_windows(20, start=start_dt, end=end_dt)
    for offset_min in range(0, 1440, 2):
        cand = start_dt + timedelta(minutes=offset_min)
        c_lo, c_hi = int(cand.timestamp()), int((cand + timedelta(minutes=2)).timestamp())
        if all(c_hi <= w_lo or c_lo >= w_hi for w_lo, w_hi in sample_windows):
            burst_start = cand
            break
    burst_events = [
        {
            **ev,
            "event_id": f"b-{idx}",
            "timestamp": (burst_start + timedelta(seconds=(idx * 10) % 120)).isoformat(),
        }
        for idx, ev in enumerate(_sample_events())
    ]
    legacy_rows = _build_v2_dim_rows(burst_events, batch_id=_BID_2, sem_ver=1)
    assert hs_network._network_time_sample_clause(20, start=start_dt, end=end_dt)

    # (a) Active-minute PK fallback matches exact unsampled transport & region bars with no line_ordinal scan.
    monkeypatch.setattr(hs_network, "_hs_effective_network_stride", lambda *_a, **_kw: 20)
    with Session() as db:
        _seed_db(db, burst_events, dim_rows=legacy_rows, batch_ids=(_BID_1, _BID_2))
        client_active = _ChdbClient(db)
        tr_active = get_transport_metrics(_svc(client_active), start_iso, end_iso)
        nq_active = network_quality(_svc(client_active), NetworkQualityRequest(region_country="US"), start_iso, end_iso)

        _clear_caches()
        monkeypatch.setattr(hs_network, "_hs_effective_network_stride", lambda *_a, **_kw: 1)
        client_exact = _ChdbClient(db)
        tr_exact = get_transport_metrics(_svc(client_exact), start_iso, end_iso)
        nq_exact = network_quality(_svc(client_exact), NetworkQualityRequest(region_country="US"), start_iso, end_iso)

    assert tr_active.total_requests == tr_exact.total_requests == len(burst_events)
    assert tr_active.bandwidth_bytes == tr_exact.bandwidth_bytes
    assert tr_active.protocol_distribution == tr_exact.protocol_distribution
    assert nq_active.by_region == nq_exact.by_region
    assert client_active.matching("/* hs_network:active_minutes */")
    assert not any("line_ordinal" in s for s in client_active.matching("FROM request_facts"))
    assert any("event_timestamp >= toDateTime(" in s for s in client_active.matching("AS avg_retrans"))

    # (b) Empty request_aggregates falls back straight to unsampled full scan without line_ordinal modulo.
    _clear_caches()
    monkeypatch.setattr(hs_network, "_hs_effective_network_stride", lambda *_a, **_kw: 20)
    with Session() as db:
        _seed_db(db, burst_events, dim_rows=legacy_rows, include_agg_rows=False, batch_ids=(_BID_1, _BID_2))
        client_empty = _ChdbClient(db)
        tr_empty = get_transport_metrics(_svc(client_empty), start_iso, end_iso)

    assert tr_empty.total_requests == len(burst_events)
    assert client_empty.matching("/* hs_network:active_minutes */")
    assert not any("line_ordinal" in s for s in client_empty.matching("FROM request_facts"))

    # (c) Stale request_aggregates pointing at an empty minute falls back straight to unsampled full scan.
    _clear_caches()
    wrong_min = (burst_start + timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S")
    with Session() as db:
        _seed_db(
            db,
            burst_events,
            dim_rows=legacy_rows,
            include_agg_rows=False,
            extra_agg_rows=[
                {
                    "service_id": _SVC,
                    "bucket_start": wrong_min,
                    "dimension": "cache",
                    "value": "HIT",
                    "request_count": len(burst_events),
                    "batch_id": _BID_1,
                    "publication_state": "visible",
                }
            ],
            batch_ids=(_BID_1, _BID_2),
        )
        client_stale = _ChdbClient(db)
        tr_stale = get_transport_metrics(_svc(client_stale), start_iso, end_iso)

    assert tr_stale.total_requests == len(burst_events)
    assert client_stale.matching("/* hs_network:active_minutes */")
    assert not any("line_ordinal" in s for s in client_stale.matching("FROM request_facts"))


@pytest.mark.no_postgres
def test_hs_bucket_rows_from_aggregates_fences_and_seeds_window_rows_cache() -> None:
    from chdb.session import Session

    _clear_caches()
    start_dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    end_dt = start_dt + timedelta(hours=2)
    m0 = start_dt.strftime("%Y-%m-%d %H:%M:%S")
    m1 = (start_dt + timedelta(minutes=15)).strftime("%Y-%m-%d %H:%M:%S")
    m_zero = (start_dt + timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S")
    m_out = (end_dt + timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S")
    events = _sample_events()
    legacy_rows = _build_v2_dim_rows(events, batch_id=_BID_2, sem_ver=1)

    with Session() as db:
        _seed_db(
            db,
            events,
            dim_rows=legacy_rows,
            include_agg_rows=False,
            extra_agg_rows=[
                {
                    "service_id": _SVC,
                    "bucket_start": m0,
                    "dimension": "cache",
                    "value": "HIT",
                    "request_count": 2_000_000,
                    "batch_id": _BID_1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": m0,
                    "dimension": "cache",
                    "value": "MISS",
                    "request_count": 500_000,
                    "batch_id": _BID_1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": m0,
                    "dimension": "asn",
                    "value": "13335",
                    "request_count": 999_999,
                    "batch_id": _BID_1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": m1,
                    "dimension": "cache",
                    "value": "HIT",
                    "request_count": 100_000,
                    "batch_id": _BID_1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": m_zero,
                    "dimension": "cache",
                    "value": "HIT",
                    "request_count": 0,
                    "batch_id": _BID_1,
                    "publication_state": "visible",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": m1,
                    "dimension": "cache",
                    "value": "HIT",
                    "request_count": 777_777,
                    "batch_id": "00000000-0000-4000-8000-0000000000ff",
                    "publication_state": "pending",
                },
                {
                    "service_id": _SVC,
                    "bucket_start": m_out,
                    "dimension": "cache",
                    "value": "HIT",
                    "request_count": 555_555,
                    "batch_id": _BID_1,
                    "publication_state": "visible",
                },
            ],
            batch_ids=(_BID_1, _BID_2),
        )
        client = _ChdbClient(db)
        counts = hs_network._hs_bucket_rows_from_aggregates(client, _SVC, start_dt, end_dt, bucket_seconds=3600)
        assert counts == {
            int(start_dt.timestamp()): 2_500_000,
            int((start_dt + timedelta(minutes=15)).timestamp()): 100_000,
        }
        assert hs_network._cached_window_rows(client, _SVC, start_dt, end_dt) == 2_600_000.0
        assert hs_network._hs_window_rows_from_aggregates(client, _SVC, start_dt, end_dt) == 2_600_000.0
        assert len(client.matching("/* hs_network:bucket_rows */")) == 1
        assert client.matching("/* hs_network:window_rows */") == []

        assert (
            hs_network._hs_bucket_rows_from_aggregates(
                client, _SVC, start_dt, start_dt + timedelta(hours=25), bucket_seconds=3600
            )
            is None
        )
        assert len(client.matching("/* hs_network:bucket_rows */")) == 1


@pytest.mark.no_postgres
def test_network_v2_map_metro_and_heatmap_use_quantile_state_merge(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_caches()
    calls: list[str] = []

    class _StubClient:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "/* hs_network:top_asns_v2 */" in sql:
                return [{"asn": 7922, "cnt": 100}]
            return []

    from tests.high_scale._ch_test_helpers import make_ch_test_service

    monkeypatch.setattr(hs_network, "_network_v2_coverage_status", lambda *_a, **_kw: "v2")
    monkeypatch.setattr(hs_network, "visible_publication_fence_sql", lambda *_a, **_kw: "1=1")
    svc = make_ch_test_service(_StubClient(), _SVC, b"test-secret")
    network_health(
        svc,
        NetworkHealthRequest(bucket_seconds=3600, top_n=10, sections=["heatmap", "buckets", "metro_leaderboard"]),
        _START,
        "2026-12-26T10:00:00Z",
    )
    map_metro_sql = next(s for s in calls if "/* hs_network:map_metro_v2 */" in s)
    assert not any("/* hs_network:heatmap_whole_v2 */" in s for s in calls)
    heatmap_sql = next(s for s in calls if "/* hs_network:heatmap_v2 */" in s)
    assert "sumMapState(" not in map_metro_sql
    assert "sumMapMerge(" not in map_metro_sql
    assert "sumMap(" not in map_metro_sql
    assert "GROUP BY GROUPING SETS ((value, bucket_ts), (value))" in map_metro_sql
    assert "ORDER BY is_metro DESC, bucket_ts DESC, reqs DESC" in map_metro_sql
    assert "(is_metro = 1 AND rn <= 200) OR (is_metro = 0 AND rn <= 100)" in map_metro_sql
    assert "sumMapState(" not in heatmap_sql
    assert "sumMapMerge(" not in heatmap_sql
    assert "sumMap(" in heatmap_sql
    assert "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in heatmap_sql
    assert "grouping(bucket_ts) AS is_whole" in heatmap_sql
    assert "LIMIT 200 BY is_whole, asn" in heatmap_sql
    assert heatmap_sql.count("arraySum(rtt_m.2)") == 1
    assert heatmap_sql.count("arrayCumSum(rtt_m.2)") == 1


@pytest.mark.no_postgres
def test_network_v2_tightened_coverage_and_partial_edge_stitching(monkeypatch: pytest.MonkeyPatch) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    events = _sample_events()
    v2_rows = _build_v2_dim_rows(events, batch_id=_BID_1, sem_ver=2)

    # 1. net_reqs > agg_cache_reqs (extra summary rows without matching aggregates) is caught as incomplete.
    with Session() as db:
        overcount_rows = list(v2_rows)
        sample_sum = next(dict(r) for r in v2_rows if r["dimension"] == "summary")
        sample_sum["requests"] = int(sample_sum["requests"]) + 50
        sample_sum["batch_id"] = _BID_2
        overcount_rows.append(sample_sum)
        _seed_db(db, events, dim_rows=overcount_rows, batch_ids=(_BID_1, _BID_2))
        client = _ChdbClient(db)
        assert (
            _network_v2_coverage_status(
                client, _SVC, datetime(2026, 12, 25, 10, 0, tzinfo=UTC), datetime(2026, 12, 25, 10, 3, tzinfo=UTC)
            )
            == "incomplete"
        )

    # 2. Orphan network_minute_dimensions minute (has_v2=1, has_agg=0) is caught as incomplete.
    _clear_caches()
    with Session() as db:
        orphan_events = [e for e in events if not e["timestamp"].startswith("2026-12-25T10:02:")]
        _seed_db(db, orphan_events, dim_rows=v2_rows)
        client = _ChdbClient(db)
        assert (
            _network_v2_coverage_status(
                client, _SVC, datetime(2026, 12, 25, 10, 0, tzinfo=UTC), datetime(2026, 12, 25, 10, 3, tzinfo=UTC)
            )
            == "incomplete"
        )

    # 3. Sub-minute edges stitch raw request_facts into pop_health and network_health while using v2 interior.
    _clear_caches()
    p_start = "2026-12-25T10:00:15Z"
    p_end = "2026-12-25T10:02:45Z"
    s_dt = datetime(2026, 12, 25, 10, 0, 15, tzinfo=UTC)
    e_dt = datetime(2026, 12, 25, 10, 2, 45, tzinfo=UTC)
    expected_reqs = sum(
        1
        for e in events
        if s_dt <= datetime.fromisoformat(e["timestamp"].replace("Z", "+00:00")).astimezone(UTC) < e_dt
    )
    with Session() as db:
        _seed_db(db, events, dim_rows=v2_rows)
        client = _ChdbClient(db)
        pop = get_pop_health(_svc(client), s_dt, e_dt)
        nh = network_health(
            _svc(client), NetworkHealthRequest(start_time=p_start, end_time=p_end, bucket_seconds=60), p_start, p_end
        )
        assert sum(p.requests for p in pop.data) == expected_reqs
        assert nh.has_data is True
        assert any("UNION ALL" in sql for sql in client.matching("/* hs_network:pop_v2 */"))
        assert any("UNION ALL" in sql for sql in client.matching("/* hs_network:heatmap_v2 */"))
        assert any("UNION ALL" in sql for sql in client.matching("/* hs_network:map_metro_v2 */"))


@pytest.mark.no_postgres
def test_network_v2_heatmap_and_map_truncation_notes(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_caches()

    class _StubClient:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "/* hs_network:top_asns_v2 */" in sql:
                return [{"asn": 7922, "cnt": 1000}]
            if "/* hs_network:heatmap_buckets_pre_v2 */" in sql:
                return [{"asn": 7922, "min_ts": 1798192800}]
            if "/* hs_network:heatmap_v2 */" in sql:
                return [
                    {
                        "is_whole": 0,
                        "asn": 7922,
                        "bucket_ts": 1798192800 + i * 60,
                        "reqs": 10,
                        "rtt_quants": [1000.0, 2000.0, 3000.0, 4000.0],
                        "rtt_baseline_us": 1000.0,
                        "rtt_congestion_us": 1000.0,
                        "avg_ploss": 0.0,
                        "rtt_jitter_us": 100.0,
                        "error_pct": 0.0,
                    }
                    for i in range(200)
                ]
            if "/* hs_network:map_metro_v2 */" in sql:
                return [
                    {
                        "is_metro": 0,
                        "value": f"US\tSF\tCA\t{i // 100}",
                        "country": "US",
                        "city": "SF",
                        "region": "CA",
                        "metro": "",
                        "bucket_ts": 1798192800 + (i // 100) * 60,
                        "lat": 37.7,
                        "lon": -122.4,
                        "avg_ploss": 0.0,
                        "error_pct": 0.0,
                        "reqs": 1,
                    }
                    for i in range(20000)
                ]
            if "/* hs_network:map_metro_v2_sketches */" in sql:
                return [
                    {
                        "is_metro": 0,
                        "value": f"US\tSF\tCA\t{i // 100}",
                        "bucket_ts": 1798192800 + (i // 100) * 60,
                        "rtt_quants": [1000.0, 2000.0],
                    }
                    for i in range(20000)
                ]
            return []

    from tests.high_scale._ch_test_helpers import make_ch_test_service

    monkeypatch.setattr(hs_network, "_network_v2_coverage_status", lambda *_a, **_kw: "v2")
    monkeypatch.setattr(hs_network, "visible_publication_fence_sql", lambda *_a, **_kw: "1=1")
    svc = make_ch_test_service(_StubClient(), _SVC, b"test-secret")
    resp = network_health(
        svc,
        NetworkHealthRequest(bucket_seconds=60, top_n=10),
        _START,
        "2026-12-25T14:00:00Z",
    )
    assert resp.approx_note is not None
    assert "Older map buckets truncated" in resp.approx_note
    assert "Older heatmap buckets truncated at 200 buckets per ASN" in resp.approx_note


@pytest.mark.no_postgres
@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_network_v2_v3_only_skips_sk_w_and_scalar_prepass_matches_chdb(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})

    def _with_v3_weights(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        sk_cols = ("tcp_rtt", "ttfb", "rtt_min", "rtt_cong", "rtt_var", "throughput")
        w_cols = (
            "requests",
            "errors",
            "tcp_rtt_count",
            "ploss_count",
            "bytes",
            "cache_hits",
            "cache_cacheable",
            "delivery_rate_sum",
            "delivery_rate_count",
            "non_tq_count",
            "retrans_pos_count",
            "retrans_unverified_count",
            "tcp_count",
            "ttfb_count",
            "tcp_rtt_sum",
            "ploss_sum",
        )
        out: list[dict[str, Any]] = []
        for r in rows:
            nr = dict(r)
            for c in w_cols:
                nr[f"w_{c}"] = float(r[c]) if r.get(c) is not None else None
            for c in sk_cols:
                nr[f"{c}_sk_wf"] = [float(w) for w in r[f"{c}_sk_w"]]
            out.append(nr)
        return out

    base_events = _sample_events()
    v3_rows = _with_v3_weights(_build_v2_dim_rows(base_events, batch_id=_BID_1, sem_ver=3))
    v2_rows = _build_v2_dim_rows(base_events, batch_id=_BID_1, sem_ver=2)

    # 1. Pure sem_ver=3 window skips `_sk_w` / `if(semantic_version >= 3, ...)` across all v2 endpoints.
    with Session() as db:
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        _seed_db(db, base_events, dim_rows=v3_rows, batch_ids=(_BID_1,))
        client = _ChdbClient(db)
        plan = hs_network._network_v2_coverage_plan(
            client, _SVC, datetime(2026, 12, 25, 10, 0, tzinfo=UTC), datetime(2026, 12, 25, 10, 3, tzinfo=UTC)
        )
        assert plan.status == "v2" and plan.has_pre_v3 is False
        nh_v3 = network_health(_svc(client), NetworkHealthRequest(bucket_seconds=60, top_n=10), _START, _END)
        pop_v3 = get_pop_health(
            _svc(client), datetime(2026, 12, 25, 10, 0, tzinfo=UTC), datetime(2026, 12, 25, 10, 3, tzinfo=UTC)
        )
        tr_v3 = get_transport_metrics(_svc(client), _START, _END)
        assert nh_v3.has_data is True and pop_v3.data and tr_v3.total_requests > 0
        for tag in ("map_metro_v2_sketches", "heatmap_v2", "pop_v2", "transport_v2"):
            matched = client.matching(f"/* hs_network:{tag} */")
            assert matched, f"missing {tag}"
            for q in matched:
                assert "_sk_w)" not in q and "_sk_wf, arrayMap" not in q and "tcp_rtt_sk_wf" in q
                assert "sumMapState(" not in q and "sumMapMerge(" not in q
                assert "sumMapIfState(" not in q and "sumMapIfMerge(" not in q
                assert q.count("arraySum(rtt_m.2)") == 1
                assert q.count("arrayCumSum(rtt_m.2)") == 1
        assert not client.matching("/* hs_network:heatmap_whole_v2 */")

    # 2. Mixed/v2 sem_ver=2 rows keep the safe gated `_sk_wf` expression.
    _clear_caches()
    with Session() as db:
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        _seed_db(db, base_events, dim_rows=v2_rows, batch_ids=(_BID_1,))
        client = _ChdbClient(db)
        plan = hs_network._network_v2_coverage_plan(
            client, _SVC, datetime(2026, 12, 25, 10, 0, tzinfo=UTC), datetime(2026, 12, 25, 10, 3, tzinfo=UTC)
        )
        assert plan.status == "v2" and plan.has_pre_v3 is True
        network_health(_svc(client), NetworkHealthRequest(bucket_seconds=60, top_n=10), _START, _END)
        for tag in ("map_metro_v2_sketches", "heatmap_v2"):
            matched = client.matching(f"/* hs_network:{tag} */")
            assert matched and all("_sk_wf, arrayMap" in q for q in matched)
        assert not client.matching("/* hs_network:heatmap_whole_v2 */")

    # 3. Scalar LIMIT 200 BY pre-pass on a 240-minute window (> 200 buckets) matches unfiltered heatmap bit-for-bit.
    _clear_caches()
    win_start = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    win_end = win_start + timedelta(minutes=240)
    win_s_iso, win_e_iso = win_start.isoformat().replace("+00:00", "Z"), win_end.isoformat().replace("+00:00", "Z")
    agg_240_events = [
        {
            **base_events[0],
            "timestamp": (win_start + timedelta(minutes=m)).isoformat().replace("+00:00", "Z"),
            "asn": 7922 if m >= 10 else 13335,
            "tcp_rtt": (10000.0 if m >= 10 else 20000.0) + m * 100.0,
        }
        for m in range(240)
    ]
    dim_240 = _with_v3_weights(_build_v2_dim_rows(agg_240_events, batch_id=_BID_1, sem_ver=3))
    with Session() as db:
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        _seed_db(db, agg_240_events, dim_rows=dim_240, batch_ids=(_BID_1,))
        client = _ChdbClient(db)
        resp = network_health(
            _svc(client), NetworkHealthRequest(bucket_seconds=60, top_n=10, sections=["heatmap"]), win_s_iso, win_e_iso
        )
        pre_calls = client.matching("/* hs_network:heatmap_buckets_pre_v2 */")
        hm_calls = client.matching("/* hs_network:heatmap_v2 */")
        whole_calls = client.matching("/* hs_network:heatmap_whole_v2 */")
        assert len(pre_calls) == 1
        assert len(hm_calls) == 1
        assert len(whole_calls) == 1
        cutoff_7922 = int((win_start + timedelta(minutes=40)).timestamp())
        cutoff_13335 = int(win_start.timestamp())
        assert f"value = '7922' AND bucket_start >= toDateTime64({cutoff_7922}, 3, 'UTC')" in hm_calls[0]
        assert f"value = '13335' AND bucket_start >= toDateTime64({cutoff_13335}, 3, 'UTC')" in hm_calls[0]
        assert f"bucket_start >= toDateTime64({cutoff_13335}, 3, 'UTC')" in hm_calls[0]
        assert "toDateTime64(" not in whole_calls[0]
        by_asn = {int(h["asn"]): h["buckets"] for h in resp.heatmap}
        assert len(by_asn[7922]) == 200
        assert len(by_asn[13335]) == 10
        assert min(b["bucket"] for b in by_asn[7922]) == (win_start + timedelta(minutes=40)).strftime(
            "%Y-%m-%dT%H:%M:%S"
        )
        assert min(b["bucket"] for b in by_asn[13335]) == win_start.strftime("%Y-%m-%dT%H:%M:%S")
        assert resp.approx_note is not None
        assert "Older heatmap buckets truncated at 200 buckets per ASN" in resp.approx_note


@pytest.mark.no_postgres
@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_weighted_sketch_merge_raw_float_edge_cases_chdb(enable_analyzer: int) -> None:
    from chdb.session import Session

    bf_sql = hs_network._weighted_sketch_merge_q_sql("rtt_m", (0.1, 0.5, 0.9), raw_float=False)
    rf_sql = hs_network._weighted_sketch_merge_q_sql("rtt_m", (0.1, 0.5, 0.9), raw_float=True)
    bf_keys = f"arrayMap(_v -> {hs_network._f64_order_key_expr('_v')}, k)"
    cases = [
        (
            "empty",
            "CAST([], 'Array(Float64)')",
            "CAST([], 'Array(Float64)')",
            "CAST([], 'Array(Float64)')",
            "CAST([], 'Array(Float64)')",
        ),
        (
            "signed_zero_union",
            "[toFloat64(-0.0), 10.0]",
            "[toFloat64(1.0), 2.0]",
            "[toFloat64(0.0), 10.0]",
            "[toFloat64(3.0), 4.0]",
        ),
        (
            "inf_and_neg",
            "[toFloat64(-inf), -5.0, -0.0, toFloat64(inf)]",
            "[toFloat64(1.0), 2.0, 3.0, 4.0]",
            "[toFloat64(0.0), 20.0]",
            "[toFloat64(5.0), 6.0]",
        ),
        (
            "nan_pos",
            "[toFloat64(1.0), toFloat64(nan), 5.0]",
            "[toFloat64(2.0), 3.0, 4.0]",
            "[toFloat64(5.0), toFloat64(nan)]",
            "[toFloat64(1.0), 2.0]",
        ),
        (
            "nan_neg_tail",
            "[toFloat64(1.0), 2.0, 3.0]",
            "[toFloat64(1.0), 1.0, 1.0]",
            "[toFloat64(-nan), toFloat64(nan)]",
            "[toFloat64(0.5), 0.5]",
        ),
    ]
    with Session() as db:
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        for name, k1, w1, k2, w2 in cases:
            if name == "nan_neg_tail":
                # Verify raw_float merges +nan and -nan after +inf (does not misplace -nan before -inf).
                raw = json.loads(
                    str(
                        db.query(
                            f"SELECT arrayMap(_x -> toString(_x), {rf_sql}) AS rf FROM (SELECT sumMap(k, w) AS rtt_m FROM ("
                            f"SELECT {k1} AS k, {w1} AS w UNION ALL SELECT {k2} AS k, {w2} AS w))",
                            "JSON",
                        )
                    )
                )["data"][0]["rf"]
                assert raw == ["1", "2", "nan"]
                continue
            row = json.loads(
                str(
                    db.query(
                        f"SELECT arrayMap(_x -> toString(_x), _a.bf_q) AS bf_q, "
                        f"arrayMap(_x -> toString(_x), _b.rf_q) AS rf_q FROM ("
                        f"SELECT {bf_sql} AS bf_q FROM (SELECT sumMap({bf_keys}, w) AS rtt_m FROM ("
                        f"SELECT {k1} AS k, {w1} AS w UNION ALL SELECT {k2} AS k, {w2} AS w))"
                        f") AS _a CROSS JOIN ("
                        f"SELECT {rf_sql} AS rf_q FROM (SELECT sumMap(k, w) AS rtt_m FROM ("
                        f"SELECT {k1} AS k, {w1} AS w UNION ALL SELECT {k2} AS k, {w2} AS w))"
                        f") AS _b",
                        "JSON",
                    )
                )
            )["data"][0]
            assert row["rf_q"] == row["bf_q"], name
            assert "-0" not in row["rf_q"], name


@pytest.mark.no_postgres
@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_map_metro_v2_hourly_and_hybrid_two_step_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    from backend.high_scale import network_hourly_rollup as nhr

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
    monkeypatch.setattr(hs_network, "_network_v2_coverage_status", lambda *_a, **_kw: "v2")

    hour_dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    hour_ts = int(hour_dt.timestamp())
    edge_dt = datetime(2026, 12, 25, 11, 0, tzinfo=UTC)
    gen = 123456789

    def _geo_min_row(
        ts: datetime, val: str, cs: str, reqs: float, sk_v: list[float], sk_w: list[float], sem_ver: int, bid: str
    ) -> dict[str, Any]:
        return {
            "service_id": _SVC,
            "bucket_start": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "dimension": "geo",
            "value": val,
            "c_speed": cs,
            "requests": int(reqs),
            "errors": 1 if int(reqs) % 3 == 0 else 0,
            "tcp_rtt_count": int(reqs),
            "tcp_rtt_sum": 15000.0 * reqs,
            "tcp_rtt_p50_us": None,
            "tcp_rtt_p95_us": None,
            "tcp_rtt_p99_us": None,
            "ploss_sum": 0.01 * reqs,
            "ploss_count": int(reqs),
            "ttfb_p50_us": None,
            "ttfb_p95_us": None,
            "batch_id": bid,
            "publication_state": "visible",
            "bytes": 1000,
            "cache_hits": 0,
            "cache_cacheable": 0,
            "delivery_rate_sum": 0.0,
            "delivery_rate_count": 0,
            "non_tq_count": 0,
            "retrans_pos_count": 0,
            "retrans_unverified_count": 0,
            "tcp_count": int(reqs),
            "lat": 37.3,
            "lon": -121.9,
            "ttfb_count": 0,
            "tcp_rtt_sk_v": sk_v,
            "tcp_rtt_sk_w": [int(w) for w in sk_w] if sem_ver < 3 else [],
            "ttfb_sk_v": [],
            "ttfb_sk_w": [],
            "rtt_min_sk_v": [],
            "rtt_min_sk_w": [],
            "rtt_cong_sk_v": [],
            "rtt_cong_sk_w": [],
            "rtt_var_sk_v": [],
            "rtt_var_sk_w": [],
            "throughput_sk_v": [],
            "throughput_sk_w": [],
            "semantic_version": sem_ver,
            "w_requests": reqs,
            "w_errors": float(1 if int(reqs) % 3 == 0 else 0),
            "w_tcp_rtt_count": reqs,
            "w_ploss_count": reqs,
            "w_bytes": 1000.0,
            "w_cache_hits": 0.0,
            "w_cache_cacheable": 0.0,
            "w_delivery_rate_sum": 0.0,
            "w_delivery_rate_count": 0.0,
            "w_non_tq_count": 0.0,
            "w_retrans_pos_count": 0.0,
            "w_retrans_unverified_count": 0.0,
            "w_tcp_count": reqs,
            "w_ttfb_count": 0.0,
            "w_tcp_rtt_sum": 15000.0 * reqs,
            "w_ploss_sum": 0.01 * reqs,
            "tcp_rtt_sk_wf": sk_w if sem_ver >= 3 else [],
            "ttfb_sk_wf": [],
            "rtt_min_sk_wf": [],
            "rtt_cong_sk_wf": [],
            "rtt_var_sk_wf": [],
            "throughput_sk_wf": [],
        }

    def _geo_hr_row(val: str, cs: str, reqs: float, sk_v: list[float], sk_w: list[float]) -> dict[str, Any]:
        return {
            "service_id": _SVC,
            "bucket_start": hour_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "dimension": "geo",
            "value": val,
            "c_speed": cs,
            "generation": gen,
            "requests": reqs,
            "errors": float(1 if int(reqs) % 3 == 0 else 0),
            "tcp_rtt_count": reqs,
            "tcp_rtt_sum": 15000.0 * reqs,
            "ploss_sum": 0.01 * reqs,
            "ploss_count": reqs,
            "bytes": 1000.0,
            "cache_hits": 0.0,
            "cache_cacheable": 0.0,
            "delivery_rate_sum": 0.0,
            "delivery_rate_count": 0.0,
            "non_tq_count": 0.0,
            "retrans_pos_count": 0.0,
            "retrans_unverified_count": 0.0,
            "tcp_count": reqs,
            "ttfb_count": 0.0,
            "lat": 37.3,
            "lon": -121.9,
            "tcp_rtt_sk_v": sk_v,
            "tcp_rtt_sk_wf": sk_w,
            "ttfb_sk_v": [],
            "ttfb_sk_wf": [],
            "rtt_min_sk_v": [],
            "rtt_min_sk_wf": [],
            "rtt_cong_sk_v": [],
            "rtt_cong_sk_wf": [],
            "rtt_var_sk_v": [],
            "rtt_var_sk_wf": [],
            "throughput_sk_v": [],
            "throughput_sk_wf": [],
        }

    # 105 geo values: top 100 kept for map (valid metro), bottom 5 (invalid metro) dropped from value IN (...).
    min_rows: list[dict[str, Any]] = []
    hr_rows: list[dict[str, Any]] = []
    for i in range(105):
        metro = str(800 + i) if i < 100 else ""
        val = f"US\tCity{i:03d}\tCA\t{metro}"
        reqs = float(500 - i)
        if i == 0:
            sk_v, sk_w = [-0.0, 10000.0, 20000.0], [1.0, 2.5, 1.5]
        elif i == 1:
            sk_v, sk_w = [], []
        else:
            sk_v, sk_w = [12000.0 + i * 50.0, 25000.0 + i * 50.0], [1.0, 2.0]
        sem_ver = 3 if i < 2 else 2
        min_rows.append(_geo_min_row(hour_dt, val, "B", reqs, sk_v, sk_w, sem_ver, _BID_1))
        hr_rows.append(_geo_hr_row(val, "B", reqs, sk_v, sk_w))
    # Minute-edge rows (mixed sem_ver=2 and 3) overlapping top geo values plus a new value.
    min_rows.append(_geo_min_row(edge_dt, "US\tCity000\tCA\t800", "M", 10.0, [0.0, 30000.0], [2.0, 3.0], 3, _BID_1))
    min_rows.append(
        _geo_min_row(edge_dt + timedelta(minutes=1), "US\tCity000\tCA\t800", "M", 4.0, [15000.0], [4.0], 2, _BID_1)
    )
    min_rows.append(
        _geo_min_row(edge_dt, "US\tEdgeOnly\tNY\t501", "B", 600.0, [5000.0, 18000.0], [3.0, 2.0], 2, _BID_1)
    )

    with Session() as db:
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        _seed_db(db, _sample_events()[:1], dim_rows=min_rows, include_agg_rows=False, batch_ids=(_BID_1,))
        db.query(
            f"INSERT INTO {nhr.NETWORK_HOURLY_V1_TABLE} FORMAT JSONEachRow\n"
            + "\n".join(json.dumps(r) for r in hr_rows)
        )
        req = NetworkHealthRequest(bucket_seconds=3600, top_n=5, sections=["buckets", "metro_leaderboard"])

        def _data_only(resp: Any) -> dict[str, Any]:
            d = resp.model_dump(mode="json")
            d.pop("section_timings", None)
            d.pop("debug_queries", None)
            d.pop("debug_postgres", None)
            d.pop("debug_sqlite", None)
            return d

        # Pure hourly: compare two-step vs minute-only baseline (disable hourly plan).
        pure_s, pure_e = "2026-12-25T10:00:00Z", "2026-12-25T11:00:00Z"
        _clear_caches()
        monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, **_kw: None)
        base_pure = network_health(_svc(_ChdbClient(db)), req, pure_s, pure_e)
        _clear_caches()
        monkeypatch.setattr(
            hs_network,
            "_resolve_network_hourly_plan",
            lambda *_a, **_kw: hs_network._NetworkHourlyPlan(clean_pairs=((hour_ts, gen),), minute_spans=()),
        )
        pure_client = _ChdbClient(db)
        opt_pure = network_health(_svc(pure_client), req, pure_s, pure_e)
        s1_pure = pure_client.matching("/* hs_network:map_metro_v2 */")[0]
        s2_pure = pure_client.matching("/* hs_network:map_metro_v2_sketches */")[0]
        assert "sumMap" not in s1_pure and "tcp_rtt_sk_v" not in s1_pure
        assert "sumMapState(" not in s2_pure and "sumMapMerge(" not in s2_pure
        assert "reinterpretAsUInt64" not in s2_pure and "value IN (" in s2_pure
        assert "City104" not in s2_pure
        assert _data_only(opt_pure) == _data_only(base_pure)

        # Hybrid (sealed hour + minute edge with mixed sem_ver 2/3): exact parity vs minute-only baseline.
        hyb_s, hyb_e = "2026-12-25T10:00:00Z", "2026-12-25T11:05:00Z"
        _clear_caches()
        monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, **_kw: None)
        base_hyb = network_health(_svc(_ChdbClient(db)), req, hyb_s, hyb_e)
        _clear_caches()
        monkeypatch.setattr(
            hs_network,
            "_resolve_network_hourly_plan",
            lambda *_a, **_kw: hs_network._NetworkHourlyPlan(
                clean_pairs=((hour_ts, gen),),
                minute_spans=((int(edge_dt.timestamp()), int(edge_dt.timestamp()) + 300),),
            ),
        )
        hyb_client = _ChdbClient(db)
        opt_hyb = network_health(_svc(hyb_client), req, hyb_s, hyb_e)
        s2_hyb = hyb_client.matching("/* hs_network:map_metro_v2_sketches */")[0]
        assert "sumMapState(" not in s2_hyb and "sumMapMerge(" not in s2_hyb
        assert "reinterpretAsUInt64" not in s2_hyb and "value IN (" in s2_hyb
        assert "City104" not in s2_hyb
        assert _data_only(opt_hyb) == _data_only(base_hyb)

        # Empty result short-circuits without running map_metro_v2_sketches.
        _clear_caches()
        empty_client = _ChdbClient(db)
        monkeypatch.setattr(
            hs_network,
            "_resolve_network_hourly_plan",
            lambda *_a, **_kw: hs_network._NetworkHourlyPlan(clean_pairs=((hour_ts, gen + 999),), minute_spans=()),
        )
        empty_resp = network_health(_svc(empty_client), req, pure_s, pure_e)
        assert not empty_client.matching("/* hs_network:map_metro_v2_sketches */")
        assert empty_resp.metro_leaderboard == []

        # Control character (\n) in a retained geo value triggers single-query fallback with exact parity.
        nl_val = "US\tLine\nBreak\tCA\t899"
        db.query(
            "INSERT INTO network_minute_dimensions FORMAT JSONEachRow\n"
            + json.dumps(_geo_min_row(hour_dt, nl_val, "B", 999.0, [9000.0, 22000.0], [1.0, 1.0], 3, _BID_1))
        )
        db.query(
            f"INSERT INTO {nhr.NETWORK_HOURLY_V1_TABLE} FORMAT JSONEachRow\n"
            + json.dumps(_geo_hr_row(nl_val, "B", 999.0, [9000.0, 22000.0], [1.0, 1.0]))
        )
        _clear_caches()
        monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, **_kw: None)
        base_nl = network_health(_svc(_ChdbClient(db)), req, pure_s, pure_e)
        _clear_caches()
        monkeypatch.setattr(
            hs_network,
            "_resolve_network_hourly_plan",
            lambda *_a, **_kw: hs_network._NetworkHourlyPlan(clean_pairs=((hour_ts, gen),), minute_spans=()),
        )
        nl_client = _ChdbClient(db)
        fb_nl = network_health(_svc(nl_client), req, pure_s, pure_e)
        assert not nl_client.matching("/* hs_network:map_metro_v2_sketches */")
        mm_calls = nl_client.matching("/* hs_network:map_metro_v2 */")
        assert len(mm_calls) == 2 and "sumMap(sk_v, sk_w)" in mm_calls[1]
        assert _data_only(fb_nl) == _data_only(base_nl)


@pytest.mark.no_postgres
@pytest.mark.parametrize("enable_analyzer", [0, 1])
@pytest.mark.parametrize("use_v2_facts", [True, False])
@pytest.mark.parametrize("with_ready_cf", [True, False])
def test_network_raw_fallback_wrappers_rewrite_cf_without_star_subquery(
    monkeypatch: pytest.MonkeyPatch,
    enable_analyzer: int,
    use_v2_facts: bool,
    with_ready_cf: bool,
) -> None:
    """All 7 raw fallback wrappers avoid SELECT * so client.py rewrites custom_fields to _cf_* cleanly."""
    import re

    from chdb.session import Session

    from backend.core.clickhouse.client import rewrite_materialized_cf_sql
    from backend.core.clickhouse.constants import (
        _MATERIALIZED_CF_KEYS,
        REQUEST_FACTS_TABLE,
        REQUEST_FACTS_V2_STRING_CF_KEYS,
        REQUEST_FACTS_V2_TABLE,
    )
    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql

    _clear_caches()
    table = REQUEST_FACTS_V2_TABLE if use_v2_facts else REQUEST_FACTS_TABLE
    ready_keys = (
        (REQUEST_FACTS_V2_STRING_CF_KEYS if use_v2_facts else _MATERIALIZED_CF_KEYS) if with_ready_cf else frozenset()
    )
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1" if use_v2_facts else "0")

    class _CfRewritingChdbClient(_ChdbClient):
        def execute(
            self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None, rewrite_cf: bool = True
        ) -> list[dict[str, Any]]:
            bound = dict(params or {})
            sql_nostr = re.sub(r"'(?:\\.|''|[^'\\])*'", "''", sql)
            upper = sql_nostr.lstrip().upper()
            has_star = bool(
                re.search(r"(?:\bSELECT\s+(?:DISTINCT\s+|ALL\s+)?\*|\.\s*\*)", upper)
                and (upper.startswith("WITH") or re.search(r"\b(?:FROM|JOIN)\s*\(\s*(?:WITH|SELECT)\b", upper))
            )
            assert not has_star, f"SELECT * wrapper still triggers has_star_subquery:\n{sql[:400]}"
            rewritten = (
                rewrite_materialized_cf_sql(sql, bound, ready_keys=ready_keys, table=table)
                if (rewrite_cf and "custom_fields[" in sql)
                else sql
            )
            return super().execute(rewritten, bound)

    s_dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    e_dt = datetime(2026, 12, 25, 10, 2, tzinfo=UTC)
    edge_plan = hs_network._NetworkV2Plan(
        status="v2",
        edges=((s_dt, s_dt + timedelta(minutes=1)),),
        gap_spans=(),
        has_pre_v3=False,
    )
    with Session() as db:
        db.query(f"SET session_timezone='UTC', date_time_input_format='best_effort', enable_analyzer={enable_analyzer}")
        for fname in (
            "publication_schema.sql",
            "request_schema.sql",
            "request_facts_v2_schema.sql",
            "network_schema.sql",
        ):
            ddl = prepare_schema_sql((_SCHEMA_DIR / fname).read_text("utf-8"), replicated=False)
            for stmt in ddl.split(";"):
                cleaned = "\n".join(line for line in stmt.splitlines() if not line.lstrip().startswith("--")).strip()
                if cleaned:
                    db.query(cleaned)
        for dom in ("request", "network_dimensions"):
            db.query(
                "INSERT INTO high_scale_batch_publications "
                "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
                "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
                f"('{_BID_1}', '{_SVC}', '{dom}', '1', 'd', 1, 1, 1, 'visible', 1, "
                "toDateTime64('2026-12-25 10:01:00.000', 3, 'UTC'))"
            )
        if use_v2_facts:
            db.query(
                "INSERT INTO request_facts_v2 "
                "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
                "line_ordinal, transform_version, batch_id, country, client_ip, url, custom_fields, cmcd, capture_v1, "
                "`_cf_city`, `_cf_region`, `_cf_metro`, `_cf_lat`, `_cf_lon`, `_cf_asn`, `_cf_tcp_rtt`, `_cf_rtt_min`, "
                "`_cf_rtt_var`, `_cf_ploss`, `_cf_status`, `_cf_ttfb`, `_cf_elapsed`, `_cf_resp_bytes`, `_cf_cache`, "
                "`_cf_c_speed`, `_cf_pop`, `_cf_transport`, `_cf_proto`, `_cf_retrans`, `_cf_delivery_rate`, `_cf_sample_prob`) "
                "VALUES "
                f"('{_SVC}', generateUUIDv4(), toDateTime64('2026-12-25 10:00:30.000', 3, 'UTC'), "
                "toDateTime64('2026-12-25 10:01:00.000', 3, 'UTC'), 'k', '1', 1, '1', "
                f"'{_BID_1}', 'US', toIPv6('1.2.3.4'), '/a', "
                "{'city':'Denver','region':'CO','pop':'DEN','cache':'HIT','c_speed':'broadband','transport':'tcp','proto':'2.0'}, "
                "{}, 4294967295, 'Denver', 'CO', 751, 39.7, -104.9, 13335, 25000, 20000, 1000, 0.01, 200, 0.05, "
                "12000, 4096, 'HIT', 'broadband', 'DEN', 'tcp', '2.0', 1, 1000000, 0.5)"
            )
        else:
            db.query(
                "INSERT INTO request_facts "
                "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
                "line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, custom_fields, cmcd, capture_v1, "
                "`_cf_city`, `_cf_region`, `_cf_metro`, `_cf_lat`, `_cf_lon`, `_cf_asn`, `_cf_tcp_rtt`, `_cf_rtt_min`, "
                "`_cf_rtt_var`, `_cf_ploss`, `_cf_status`, `_cf_ttfb`, `_cf_elapsed`, `_cf_resp_bytes`, `_cf_cache`, "
                "`_cf_c_speed`, `_cf_pop`, `_cf_transport`, `_cf_proto`, `_cf_retrans`, `_cf_delivery_rate`, `_cf_sample_prob`) "
                "VALUES "
                f"('{_SVC}', generateUUIDv4(), toDateTime64('2026-12-25 10:00:30.000', 3, 'UTC'), "
                "toDateTime64('2026-12-25 10:01:00.000', 3, 'UTC'), 'k', '1', 1, '1', "
                f"'{_BID_1}', 'visible', 'US', '1.2.3.4', '/a', "
                "{'city':'Denver','region':'CO','metro':'751','lat':'39.7','lon':'-104.9','asn':'13335',"
                "'tcp_rtt':'25000','rtt_min':'20000','rtt_var':'1000','ploss':'0.01','status':'200','ttfb':'0.05',"
                "'elapsed':'12000','resp_bytes':'4096','cache':'HIT','c_speed':'broadband','pop':'DEN',"
                "'transport':'tcp','proto':'2.0','retrans':'1','delivery_rate':'1000000','sample_prob':'0.5'}, "
                "{}, 4294967295, 'Denver', 'CO', '751', '39.7', '-104.9', '13335', '25000', '20000', '1000', '0.01', "
                "'200', '0.05', '12000', '4096', 'HIT', 'broadband', 'DEN', 'tcp', '2.0', '1', '1000000', '0.5')"
            )
        db.query(
            "INSERT INTO network_minute_dimensions "
            "(service_id, batch_id, bucket_start, dimension, value, c_speed, requests, w_requests, semantic_version) VALUES "
            f"('{_SVC}', '{_BID_1}', toDateTime64('2026-12-25 10:01:00.000', 3, 'UTC'), 'summary', '', '', 1, 1.0, 3), "
            f"('{_SVC}', '{_BID_1}', toDateTime64('2026-12-25 10:01:00.000', 3, 'UTC'), 'asn', '13335', 'broadband', 1, 1.0, 3), "
            f"('{_SVC}', '{_BID_1}', toDateTime64('2026-12-25 10:01:00.000', 3, 'UTC'), 'pop', 'DEN', '', 1, 1.0, 3)"
        )
        client = _CfRewritingChdbClient(db)
        svc = _svc(client)
        nh = network_health(
            svc,
            NetworkHealthRequest(start_time=s_dt.isoformat(), end_time=e_dt.isoformat(), bucket_seconds=60),
            s_dt.isoformat(),
            e_dt.isoformat(),
            v2_plan=edge_plan,
        )
        assert nh.has_data is True
        nq = network_quality(
            svc, NetworkQualityRequest(region_country="US"), s_dt.isoformat(), e_dt.isoformat(), v2_plan=edge_plan
        )
        assert nq.by_country
        pop = get_pop_health(svc, s_dt, e_dt, v2_plan=edge_plan)
        assert pop.data
        tr = get_transport_metrics(svc, s_dt.isoformat(), e_dt.isoformat(), v2_plan=edge_plan)
        assert tr.total_requests > 0
        # Also trigger metro_whole_v2 (geo_whole_raw_src).
        _clear_caches()
        fake_hp = hs_network._NetworkHourlyPlan(
            clean_pairs=((int(s_dt.timestamp()), 1),),
            minute_spans=((int((s_dt + timedelta(minutes=1)).timestamp()), int(e_dt.timestamp())),),
        )
        network_health(
            svc,
            NetworkHealthRequest(start_time=s_dt.isoformat(), end_time=e_dt.isoformat(), bucket_seconds=60),
            s_dt.isoformat(),
            e_dt.isoformat(),
            v2_plan=edge_plan,
            hourly_plan_fn=lambda _g: fake_hp,
        )
        if with_ready_cf:
            pop_sqls = client.matching("/* hs_network:pop_v2 */")
            assert pop_sqls and "`_cf_pop` != ''" in pop_sqls[0]
            for tag in (
                "map_metro_v2",
                "metro_whole_v2",
                "heatmap_whole_v2",
                "heatmap_v2",
                "quality_v2",
                "pop_v2",
                "transport_v2",
            ):
                matched = [q for q in client.matching(f"/* hs_network:{tag} */") if f"FROM {table}" in q]
                assert matched, f"missing raw query for {tag}"
                for q in matched:
                    assert "custom_fields[" not in q, f"unrewritten custom_fields[ in {tag}:\n{q}"


@pytest.mark.no_postgres
def test_scatter_cold_window_rows_ignores_stale_header_cache_no_duplicate() -> None:
    from backend.high_scale import dashboard as hs_dashboard
    from tests.high_scale._ch_test_helpers import FakeRealCHClient, make_ch_test_service
    from tests.high_scale.test_pk_sampling import _parse_windows

    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    sample_row = {"rtt_ms": 11.0, "ttfb_ms": 22.0, "cache_state": "HIT"}
    sid = "svc-scatter-cold-hdr"

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* network:v2_coverage */" in sql:
            return [{"dim_legacy": 0, "dim_pre_v3": 0, "summary_rows": 0, "uncovered_minutes": 0, "gap_buckets": []}]
        if "AS ttfb_ms" in sql:
            return [sample_row] * 80
        return []

    hs_network._window_rows_cache.clear()
    hs_network._network_v2_plan_cache.clear()
    _network_memo.cache.clear()
    client = FakeRealCHClient(_handler)
    hdr_key = (sid, hs_network.client_cache_token(client))
    hs_dashboard._header_metrics_cache.set(
        hdr_key,
        {
            "request": {
                "total_rows": 100_000_000,
                "earliest_log_at": start_24h.isoformat(),
                "latest_log_at": end.isoformat(),
            }
        },
    )
    try:
        rows = hs_network._run_network_quality_scatter(
            make_ch_test_service(client, sid, b"secret"),
            start_24h,
            end,
            None,
            table="request_facts",
        )
        sc_direct = [sql for sql, _, _ in client.calls if "AS ttfb_ms" in sql]
        assert len(rows) == 80
        assert len(sc_direct) == 1
        assert sum(hi - lo for lo, hi in _parse_windows(sc_direct[0].split("PREWHERE", 1)[1])) == 16 * 30

        client.calls.clear()
        hs_network._window_rows_cache.clear()
        hs_network._network_v2_plan_cache.clear()
        _network_memo.cache.clear()
        resp = network_bundle(
            make_ch_test_service(client, sid, b"secret"),
            NetworkBundleRequest(sections=["quality"], bucket_seconds=300, top_n=10),
            start_24h.isoformat(),
            end.isoformat(),
        )
        sc_bundle = [sql for sql, _, _ in client.calls if "AS ttfb_ms" in sql]
        assert resp.quality is not None and len(resp.quality.scatter) == 80
        assert len(sc_bundle) == 1
        assert sum(hi - lo for lo, hi in _parse_windows(sc_bundle[0].split("PREWHERE", 1)[1])) == 16 * 30
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()
        hs_network._window_rows_cache.clear()
        hs_network._network_v2_plan_cache.clear()
        _network_memo.cache.clear()


@pytest.mark.no_postgres
@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_map_metro_v2_two_step_with_raw_spans_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    from backend.high_scale import network_hourly_rollup as nhr

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
    monkeypatch.setattr(hs_network, "visible_publication_fence_sql", lambda *_a, **_kw: "1=1")

    hour_dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    hour_ts = int(hour_dt.timestamp())
    edge_min_dt = datetime(2026, 12, 25, 11, 0, tzinfo=UTC)
    raw_edge_dt = datetime(2026, 12, 25, 11, 5, 30, tzinfo=UTC)
    gen = 987654321

    def _geo_min_row(
        ts: datetime, val: str, reqs: float, sk_v: list[float], sk_w: list[float], sem_ver: int
    ) -> dict[str, Any]:
        return {
            "service_id": _SVC,
            "bucket_start": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "dimension": "geo",
            "value": val,
            "c_speed": "B",
            "requests": int(reqs),
            "errors": 1 if int(reqs) % 4 == 0 else 0,
            "tcp_rtt_count": int(reqs),
            "tcp_rtt_sum": 15000.0 * reqs,
            "tcp_rtt_p50_us": None,
            "tcp_rtt_p95_us": None,
            "tcp_rtt_p99_us": None,
            "ploss_sum": 0.01 * reqs,
            "ploss_count": int(reqs),
            "ttfb_p50_us": None,
            "ttfb_p95_us": None,
            "batch_id": _BID_1,
            "publication_state": "visible",
            "bytes": 1000,
            "cache_hits": 0,
            "cache_cacheable": 0,
            "delivery_rate_sum": 0.0,
            "delivery_rate_count": 0,
            "non_tq_count": 0,
            "retrans_pos_count": 0,
            "retrans_unverified_count": 0,
            "tcp_count": int(reqs),
            "lat": 37.3,
            "lon": -121.9,
            "ttfb_count": 0,
            "tcp_rtt_sk_v": sk_v,
            "tcp_rtt_sk_w": [int(w) for w in sk_w] if sem_ver < 3 else [],
            "ttfb_sk_v": [],
            "ttfb_sk_w": [],
            "rtt_min_sk_v": [],
            "rtt_min_sk_w": [],
            "rtt_cong_sk_v": [],
            "rtt_cong_sk_w": [],
            "rtt_var_sk_v": [],
            "rtt_var_sk_w": [],
            "throughput_sk_v": [],
            "throughput_sk_w": [],
            "semantic_version": sem_ver,
            "w_requests": reqs,
            "w_errors": float(1 if int(reqs) % 4 == 0 else 0),
            "w_tcp_rtt_count": reqs,
            "w_ploss_count": reqs,
            "w_bytes": 1000.0,
            "w_cache_hits": 0.0,
            "w_cache_cacheable": 0.0,
            "w_delivery_rate_sum": 0.0,
            "w_delivery_rate_count": 0.0,
            "w_non_tq_count": 0.0,
            "w_retrans_pos_count": 0.0,
            "w_retrans_unverified_count": 0.0,
            "w_tcp_count": reqs,
            "w_ttfb_count": 0.0,
            "w_tcp_rtt_sum": 15000.0 * reqs,
            "w_ploss_sum": 0.01 * reqs,
            "tcp_rtt_sk_wf": sk_w if sem_ver >= 3 else [],
            "ttfb_sk_wf": [],
            "rtt_min_sk_wf": [],
            "rtt_cong_sk_wf": [],
            "rtt_var_sk_wf": [],
            "throughput_sk_wf": [],
        }

    def _geo_hr_row(val: str, reqs: float, sk_v: list[float], sk_w: list[float]) -> dict[str, Any]:
        return {
            "service_id": _SVC,
            "bucket_start": hour_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "dimension": "geo",
            "value": val,
            "c_speed": "B",
            "generation": gen,
            "requests": reqs,
            "errors": float(1 if int(reqs) % 4 == 0 else 0),
            "tcp_rtt_count": reqs,
            "tcp_rtt_sum": 15000.0 * reqs,
            "ploss_sum": 0.01 * reqs,
            "ploss_count": reqs,
            "bytes": 1000.0,
            "cache_hits": 0.0,
            "cache_cacheable": 0.0,
            "delivery_rate_sum": 0.0,
            "delivery_rate_count": 0.0,
            "non_tq_count": 0.0,
            "retrans_pos_count": 0.0,
            "retrans_unverified_count": 0.0,
            "tcp_count": reqs,
            "ttfb_count": 0.0,
            "lat": 37.3,
            "lon": -121.9,
            "tcp_rtt_sk_v": sk_v,
            "tcp_rtt_sk_wf": sk_w,
            "ttfb_sk_v": [],
            "ttfb_sk_wf": [],
            "rtt_min_sk_v": [],
            "rtt_min_sk_wf": [],
            "rtt_cong_sk_v": [],
            "rtt_cong_sk_wf": [],
            "rtt_var_sk_v": [],
            "rtt_var_sk_wf": [],
            "throughput_sk_v": [],
            "throughput_sk_wf": [],
        }

    min_rows: list[dict[str, Any]] = []
    hr_rows: list[dict[str, Any]] = []
    for i in range(105):
        metro = str(800 + i) if i < 100 else ""
        val = f"US\tCity{i:03d}\tCA\t{metro}"
        reqs = float(500 - i)
        sk_v, sk_w = [12000.0 + i * 50.0, 25000.0 + i * 50.0], [1.0, 2.0]
        sem_ver = 3 if i < 2 else 2
        min_rows.append(_geo_min_row(hour_dt, val, reqs, sk_v, sk_w, sem_ver))
        hr_rows.append(_geo_hr_row(val, reqs, sk_v, sk_w))
    min_rows.append(_geo_min_row(edge_min_dt, "US\tCity000\tCA\t800", 12.0, [14000.0, 28000.0], [2.0, 1.0], 3))
    min_rows.append(_geo_min_row(edge_min_dt, "US\tMinEdge\tNY\t501", 600.0, [9000.0, 18000.0], [3.0, 2.0], 2))

    raw_events = [
        {
            "event_id": "raw-geo-1",
            "timestamp": raw_edge_dt.isoformat(),
            "country": "US",
            "city": "City000",
            "region": "CA",
            "metro": "800",
            "lat": 37.3,
            "lon": -121.9,
            "asn": 13335,
            "tcp_rtt": 35000.0,
            "ploss": 0.02,
            "status": 500,
        },
        {
            "event_id": "raw-geo-2",
            "timestamp": raw_edge_dt.isoformat(),
            "country": "US",
            "city": "RawEdgeTop",
            "region": "TX",
            "metro": "623",
            "lat": 32.8,
            "lon": -96.8,
            "asn": 13335,
            "tcp_rtt": 18000.0,
            "ploss": 0.01,
            "status": 200,
        },
    ]

    def _data_only(resp: Any) -> dict[str, Any]:
        d = resp.model_dump(mode="json")
        d.pop("section_timings", None)
        d.pop("debug_queries", None)
        d.pop("debug_postgres", None)
        d.pop("debug_sqlite", None)
        return d

    with Session() as db:
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        _seed_db(db, raw_events, dim_rows=min_rows, include_agg_rows=False, batch_ids=(_BID_1,))
        db.query(
            "INSERT INTO request_facts "
            "(service_id, event_id, event_timestamp, batch_id, publication_state, line_ordinal, "
            "country, custom_fields, capture_v1) VALUES "
            f"('{_SVC}', 'raw-geo-weight', toDateTime64('2026-12-25 11:05:30.000', 3, 'UTC'), "
            f"'{_BID_1}', 'visible', 10, 'US', "
            "{'city':'RawEdgeTop','region':'TX','metro':'623','lat':'32.8','lon':'-96.8',"
            "'asn':'13335','tcp_rtt':'18000','ploss':'0.01','status':'200','sample_prob':'0.001'}, 4294967295)"
        )
        db.query(
            f"INSERT INTO {nhr.NETWORK_HOURLY_V1_TABLE} FORMAT JSONEachRow\n"
            + "\n".join(json.dumps(r) for r in hr_rows)
        )
        req = NetworkHealthRequest(bucket_seconds=3600, top_n=5, sections=["buckets", "metro_leaderboard"])

        # Case A: sealed hour + open minutes + raw trailing edge.
        hyb_s, hyb_e = "2026-12-25T10:00:00Z", "2026-12-25T11:05:45Z"
        edge_plan_a = hs_network._NetworkV2Plan(
            "v2", (), ((datetime(2026, 12, 25, 11, 5, tzinfo=UTC), datetime(2026, 12, 25, 11, 5, 45, tzinfo=UTC)),)
        )
        hp_a = hs_network._NetworkHourlyPlan(
            clean_pairs=((hour_ts, gen),),
            minute_spans=((int(edge_min_dt.timestamp()), int(edge_min_dt.timestamp()) + 300),),
        )
        _clear_caches()
        base_a = network_health(
            _svc(_ChdbClient(db)), req, hyb_s, hyb_e, v2_plan=edge_plan_a, hourly_plan_fn=lambda _g: None
        )
        _clear_caches()
        client_a = _ChdbClient(db)
        opt_a = network_health(_svc(client_a), req, hyb_s, hyb_e, v2_plan=edge_plan_a, hourly_plan_fn=lambda _g: hp_a)
        s1_a = client_a.matching("/* hs_network:map_metro_v2 */")[0]
        s2_a = client_a.matching("/* hs_network:map_metro_v2_sketches */")[0]
        assert "sumMap" not in s1_a and "tcp_rtt_sk_v" not in s1_a
        assert "FROM request_facts" in s1_a and "FROM request_facts" in s2_a
        assert "sumMapIf([" in s2_a and "value IN (" in s2_a and "City104" not in s2_a
        assert _data_only(opt_a) == _data_only(base_a)
        assert "Rawedgetop" in opt_a.metro_leaderboard[0].city

        # Case B: sealed hour + raw trailing edge only (empty minute_spans).
        raw_only_s, raw_only_e = "2026-12-25T10:00:00Z", "2026-12-25T11:00:45Z"
        edge_plan_b = hs_network._NetworkV2Plan(
            "v2", (), ((raw_edge_dt - timedelta(seconds=30), raw_edge_dt + timedelta(seconds=15)),)
        )
        hp_b = hs_network._NetworkHourlyPlan(clean_pairs=((hour_ts, gen),), minute_spans=())
        _clear_caches()
        base_b = network_health(
            _svc(_ChdbClient(db)), req, raw_only_s, raw_only_e, v2_plan=edge_plan_b, hourly_plan_fn=lambda _g: None
        )
        _clear_caches()
        client_b = _ChdbClient(db)
        opt_b = network_health(
            _svc(client_b), req, raw_only_s, raw_only_e, v2_plan=edge_plan_b, hourly_plan_fn=lambda _g: hp_b
        )
        s1_b = client_b.matching("/* hs_network:map_metro_v2 */")[0]
        s2_b = client_b.matching("/* hs_network:map_metro_v2_sketches */")[0]
        assert "sumMap" not in s1_b and "network_minute_dimensions" not in s1_b
        assert "network_minute_dimensions" not in s2_b and "FROM request_facts" in s2_b
        assert _data_only(opt_b) == _data_only(base_b)

        # Case C: control character in a raw-only geo value triggers single-query fallback with exact parity.
        db.query(
            "INSERT INTO request_facts "
            "(service_id, event_id, event_timestamp, batch_id, publication_state, line_ordinal, "
            "country, custom_fields, capture_v1) VALUES "
            f"('{_SVC}', 'raw-geo-nl', toDateTime64('2026-12-25 11:05:30.000', 3, 'UTC'), "
            f"'{_BID_1}', 'visible', 99, 'US', "
            "{'city':'Line\\nBreak','region':'TX','metro':'623','lat':'32.8','lon':'-96.8',"
            "'asn':'13335','tcp_rtt':'19000','ploss':'0.01','status':'200','sample_prob':'0.001'}, 4294967295)"
        )
        _clear_caches()
        base_c = network_health(
            _svc(_ChdbClient(db)), req, hyb_s, hyb_e, v2_plan=edge_plan_a, hourly_plan_fn=lambda _g: None
        )
        _clear_caches()
        client_c = _ChdbClient(db)
        fb_c = network_health(_svc(client_c), req, hyb_s, hyb_e, v2_plan=edge_plan_a, hourly_plan_fn=lambda _g: hp_a)
        assert not client_c.matching("/* hs_network:map_metro_v2_sketches */")
        mm_c = client_c.matching("/* hs_network:map_metro_v2 */")
        assert len(mm_c) == 2 and "sumMap(sk_v, sk_w)" in mm_c[1] and "_hist_bounds" in mm_c[1]
        assert _data_only(fb_c) == _data_only(base_c)


@pytest.mark.no_postgres
@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_heatmap_v2_flattened_minute_branch_chdb_parity(monkeypatch: pytest.MonkeyPatch, enable_analyzer: int) -> None:
    from chdb.session import Session

    from backend.high_scale import network_hourly_rollup as nhr

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
    monkeypatch.setattr(hs_network, "visible_publication_fence_sql", lambda *_a, **_kw: "1=1")

    hour_dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    hour_ts = int(hour_dt.timestamp())
    min_dt = datetime(2026, 12, 25, 11, 0, tzinfo=UTC)
    raw_dt = datetime(2026, 12, 25, 11, 5, 30, tzinfo=UTC)
    gen = 11223344

    def _asn_min_row(
        ts: datetime,
        cs: str,
        reqs: float,
        rtt_v: list[float],
        rtt_w: list[float],
        cong_v: list[float],
        sem_ver: int,
    ) -> dict[str, Any]:
        return {
            "service_id": _SVC,
            "bucket_start": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "dimension": "asn",
            "value": "13335",
            "c_speed": cs,
            "requests": int(reqs),
            "errors": 1,
            "tcp_rtt_count": int(reqs),
            "tcp_rtt_sum": 12000.0 * reqs,
            "tcp_rtt_p50_us": None,
            "tcp_rtt_p95_us": None,
            "tcp_rtt_p99_us": None,
            "ploss_sum": 0.02 * reqs,
            "ploss_count": int(reqs),
            "ttfb_p50_us": None,
            "ttfb_p95_us": None,
            "batch_id": _BID_1,
            "publication_state": "visible",
            "bytes": 1000,
            "cache_hits": 0,
            "cache_cacheable": 0,
            "delivery_rate_sum": 0.0,
            "delivery_rate_count": 0,
            "non_tq_count": 0,
            "retrans_pos_count": 0,
            "retrans_unverified_count": 0,
            "tcp_count": int(reqs),
            "lat": None,
            "lon": None,
            "ttfb_count": 0,
            "tcp_rtt_sk_v": rtt_v,
            "tcp_rtt_sk_w": [int(w) for w in rtt_w] if sem_ver < 3 else [],
            "ttfb_sk_v": [],
            "ttfb_sk_w": [],
            "rtt_min_sk_v": [10000.0],
            "rtt_min_sk_w": [int(reqs)] if sem_ver < 3 else [],
            "rtt_cong_sk_v": cong_v,
            "rtt_cong_sk_w": [int(reqs)] if sem_ver < 3 else [],
            "rtt_var_sk_v": [500.0],
            "rtt_var_sk_w": [int(reqs)] if sem_ver < 3 else [],
            "throughput_sk_v": [2_000_000.0],
            "throughput_sk_w": [int(reqs)] if sem_ver < 3 else [],
            "semantic_version": sem_ver,
            "w_requests": reqs,
            "w_errors": 1.0,
            "w_tcp_rtt_count": reqs,
            "w_ploss_count": reqs,
            "w_bytes": 1000.0,
            "w_cache_hits": 0.0,
            "w_cache_cacheable": 0.0,
            "w_delivery_rate_sum": 0.0,
            "w_delivery_rate_count": 0.0,
            "w_non_tq_count": 0.0,
            "w_retrans_pos_count": 0.0,
            "w_retrans_unverified_count": 0.0,
            "w_tcp_count": reqs,
            "w_ttfb_count": 0.0,
            "w_tcp_rtt_sum": 12000.0 * reqs,
            "w_ploss_sum": 0.02 * reqs,
            "tcp_rtt_sk_wf": rtt_w if sem_ver >= 3 else [],
            "ttfb_sk_wf": [],
            "rtt_min_sk_wf": [reqs] if sem_ver >= 3 else [],
            "rtt_cong_sk_wf": [reqs] if sem_ver >= 3 else [],
            "rtt_var_sk_wf": [reqs] if sem_ver >= 3 else [],
            "throughput_sk_wf": [reqs] if sem_ver >= 3 else [],
        }

    min_rows = [
        _asn_min_row(hour_dt, "broadband", 4.0, [10000.0, 20000.0], [2.0, 2.0], [-1500.0], 3),
        _asn_min_row(min_dt, "broadband", 3.0, [8000.0, 16000.0], [1.0, 2.0], [-2000.0], 3),
        _asn_min_row(min_dt + timedelta(minutes=1), "mobile", 2.0, [12000.0], [2.0], [-0.0], 2),
        _asn_min_row(min_dt + timedelta(minutes=2), "", 1.0, [15000.0], [1.0], [0.0], 3),
    ]
    hr_rows = [
        {
            "service_id": _SVC,
            "bucket_start": hour_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "dimension": "asn",
            "value": "13335",
            "c_speed": "broadband",
            "generation": gen,
            "requests": 4.0,
            "errors": 1.0,
            "tcp_rtt_count": 4.0,
            "tcp_rtt_sum": 48000.0,
            "ploss_sum": 0.08,
            "ploss_count": 4.0,
            "bytes": 1000.0,
            "cache_hits": 0.0,
            "cache_cacheable": 0.0,
            "delivery_rate_sum": 0.0,
            "delivery_rate_count": 0.0,
            "non_tq_count": 0.0,
            "retrans_pos_count": 0.0,
            "retrans_unverified_count": 0.0,
            "tcp_count": 4.0,
            "ttfb_count": 0.0,
            "lat": None,
            "lon": None,
            "tcp_rtt_sk_v": [10000.0, 20000.0],
            "tcp_rtt_sk_wf": [2.0, 2.0],
            "ttfb_sk_v": [],
            "ttfb_sk_wf": [],
            "rtt_min_sk_v": [10000.0],
            "rtt_min_sk_wf": [4.0],
            "rtt_cong_sk_v": [-1500.0],
            "rtt_cong_sk_wf": [4.0],
            "rtt_var_sk_v": [500.0],
            "rtt_var_sk_wf": [4.0],
            "throughput_sk_v": [2_000_000.0],
            "throughput_sk_wf": [4.0],
        }
    ]
    raw_events = [
        {
            "event_id": "raw-asn-1",
            "timestamp": raw_dt.isoformat(),
            "country": "US",
            "city": "SF",
            "region": "CA",
            "metro": "807",
            "asn": 13335,
            "tcp_rtt": 25000.0,
            "rtt_min": 10000.0,
            "rtt_var": 800.0,
            "ploss": 0.01,
            "status": 200,
            "cache": "HIT",
            "resp_bytes": 2000,
            "elapsed": 1000.0,
            "c_speed": "broadband",
        }
    ]
    edge_plan = hs_network._NetworkV2Plan(
        "v2", (), ((datetime(2026, 12, 25, 11, 5, tzinfo=UTC), datetime(2026, 12, 25, 11, 5, 45, tzinfo=UTC)),)
    )
    hp = hs_network._NetworkHourlyPlan(
        clean_pairs=((hour_ts, gen),),
        minute_spans=((int(min_dt.timestamp()), int(min_dt.timestamp()) + 300),),
    )

    with Session() as db:
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        _seed_db(db, raw_events, dim_rows=min_rows, include_agg_rows=False, batch_ids=(_BID_1,))
        db.query(
            f"INSERT INTO {nhr.NETWORK_HOURLY_V1_TABLE} FORMAT JSONEachRow\n"
            + "\n".join(json.dumps(r) for r in hr_rows)
        )
        req = NetworkHealthRequest(bucket_seconds=3600, top_n=5, sections=["heatmap"])

        # Hybrid (hourly + flattened minute + raw).
        _clear_caches()
        hyb_client = _ChdbClient(db)
        hyb_resp = network_health(
            _svc(hyb_client),
            req,
            "2026-12-25T10:00:00Z",
            "2026-12-25T11:05:45Z",
            v2_plan=edge_plan,
            hourly_plan_fn=lambda _g: hp,
        )
        hyb_sql = hyb_client.matching("/* hs_network:heatmap_v2 */")[0]
        hyb_min_before = hyb_sql.split("FROM network_minute_dimensions", 1)[0].rsplit("UNION ALL", 1)[-1]
        hyb_min_after = hyb_sql.split("FROM network_minute_dimensions", 1)[1].split("UNION ALL", 1)[0]
        assert "sumMap" in hyb_min_before
        assert "rtt_cong_sk_v)" not in hyb_min_before
        assert "cong_m.1" in hyb_min_before
        assert "GROUP BY asn, bucket_ts" in hyb_min_after

        # Minute + raw only (pre-aggregated minute, no hourly plan).
        _clear_caches()
        min_client = _ChdbClient(db)
        min_resp = network_health(
            _svc(min_client),
            req,
            "2026-12-25T10:00:00Z",
            "2026-12-25T11:05:45Z",
            v2_plan=edge_plan,
            hourly_plan_fn=lambda _g: None,
        )
        min_sql = min_client.matching("/* hs_network:heatmap_v2 */")[0]
        min_head = min_sql.split("FROM network_minute_dimensions", 1)[0]
        min_before = min_head.rsplit("FROM (", 1)[-1]
        min_wrap = min_head.rsplit("FROM (", 2)[-2]
        min_after = min_sql.split("FROM network_minute_dimensions", 1)[1].split("UNION ALL", 1)[0]
        assert "sumMap" in min_before
        assert "rtt_cong_sk_v)" not in min_before
        assert "cong_m.1" in min_wrap
        assert "GROUP BY asn, bucket_ts" in min_after

        d_hyb = hyb_resp.model_dump(mode="json")
        d_min = min_resp.model_dump(mode="json")
        for d in (d_hyb, d_min):
            d.pop("section_timings", None)
            d.pop("debug_queries", None)
        assert d_hyb == d_min
        assert hyb_resp.heatmap[0].buckets[0].rtt_congestion_us == 0.0


@pytest.mark.no_postgres
def test_get_transport_metrics_passes_gap_spans_to_hourly_plan_fn() -> None:
    from tests.high_scale._ch_test_helpers import FakeRealCHClient, make_ch_test_service

    _clear_caches()
    seen: list[tuple[tuple[datetime, datetime], ...]] = []
    client = FakeRealCHClient(lambda _sql, _p: [])
    plan = hs_network._NetworkV2Plan("v2", (), ())
    get_transport_metrics(
        make_ch_test_service(client, _SVC, b"secret"),
        "2026-12-25T10:00:00Z",
        "2026-12-25T11:00:00Z",
        v2_plan=plan,
        hourly_plan_fn=lambda gaps: seen.append(gaps) or None,
    )
    assert seen == [()]


@pytest.mark.no_postgres
def test_scatter_bursty_idle_24h_with_est_rows_runs_single_sliced_query() -> None:
    from tests.high_scale._ch_test_helpers import FakeRealCHClient, make_ch_test_service
    from tests.high_scale.test_pk_sampling import _parse_windows

    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    sample_row = {"rtt_ms": 11.0, "ttfb_ms": 22.0, "cache_state": "HIT"}
    sid = "svc-scatter-bursty-idle"

    def _run_case(
        row_count: int, wide_count: int | None = None, unsliced_count: int = 120
    ) -> tuple[list[dict[str, Any]], list[str]]:
        _clear_caches()

        def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
            if "AS ttfb_ms" not in sql:
                return []
            if "BY _sl" not in sql:
                return [sample_row] * unsliced_count
            width = sum(hi - lo for lo, hi in _parse_windows(sql.split("PREWHERE", 1)[1]))
            if width < 1000:
                return [sample_row] * row_count
            return [sample_row] * (row_count if wide_count is None else wide_count)

        client = FakeRealCHClient(_handler)
        key_info = hs_network._window_rows_cache_key(client, sid, start_24h, end)
        assert key_info is not None
        hs_network._window_rows_cache[key_info[0]] = 10_000_000.0
        rows = hs_network._run_network_quality_scatter(
            make_ch_test_service(client, sid, b"secret"),
            start_24h,
            end,
            None,
            table="request_facts",
        )
        return rows, [sql for sql, _, _ in client.calls if "AS ttfb_ms" in sql]

    # 15 of 16 slices saturated (1 idle slot) -> single narrow sliced query.
    rows_1875, calls_1875 = _run_case(1875)
    assert len(rows_1875) == 1875
    assert len(calls_1875) == 1
    assert sum(hi - lo for lo, hi in _parse_windows(calls_1875[0].split("PREWHERE", 1)[1])) == 16 * 18

    # 2 saturated slices (250 rows) -> still single narrow sliced query.
    rows_250, calls_250 = _run_case(250)
    assert len(rows_250) == 250
    assert len(calls_250) == 1
    assert sum(hi - lo for lo, hi in _parse_windows(calls_250[0].split("PREWHERE", 1)[1])) == 16 * 18

    # Genuinely sparse narrow slice (80 rows) widens via disjoint complement slices without re-scanning.
    rows_80, calls_80 = _run_case(80, wide_count=2000)
    assert len(rows_80) == 2000
    assert len(calls_80) == 2
    assert sum(hi - lo for lo, hi in _parse_windows(calls_80[1].split("PREWHERE", 1)[1])) == 16 * (337 - 18)

    # Disjoint complement yields 40 + 40 = 80 distinct rows (>= 50 acceptance bar) without a 3rd unsliced scan.
    rows_40, calls_40 = _run_case(40, wide_count=40, unsliced_count=120)
    assert len(rows_40) == 80
    assert len(calls_40) == 2

    # Strictly below 50 combined rows still falls back to unsliced query.
    rows_20, calls_20 = _run_case(20, wide_count=20, unsliced_count=120)
    assert len(rows_20) == 120
    assert len(calls_20) == 3
    assert "BY _sl" not in calls_20[2]


@pytest.mark.no_postgres
@pytest.mark.parametrize("enable_analyzer", [0, 1])
@pytest.mark.parametrize("sem_ver", [2, 3])
def test_pop_transport_v2_fusion_parity_and_explain_chdb(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int, sem_ver: int
) -> None:
    from chdb.session import Session

    from backend.high_scale import network_hourly_rollup as nhr

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(hs_network, "visible_publication_fence_sql", lambda *_a, **_kw: "1=1")

    base_events = _sample_events()
    hour_dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    hour_ts = int(hour_dt.timestamp())
    min_start = datetime(2026, 12, 25, 11, 0, tzinfo=UTC)
    raw_dt = datetime(2026, 12, 25, 11, 3, 20, tzinfo=UTC)
    gen = 44556677

    # Move base events into 10:00 (for sealed hour) + 11:00..11:02 (for minute tail) + 11:03:20 (for raw edge).
    ev_hour = [
        {**ev, "timestamp": (hour_dt + timedelta(seconds=idx * 10)).isoformat()}
        for idx, ev in enumerate(base_events[:4])
    ]
    ev_min = [
        {**ev, "timestamp": (min_start + timedelta(minutes=idx % 3, seconds=10)).isoformat()}
        for idx, ev in enumerate(base_events[4:])
    ]
    ev_min.append(
        {
            **base_events[0],
            "event_id": "no-pop-ev",
            "timestamp": (min_start + timedelta(minutes=1, seconds=30)).isoformat(),
            "pop": "",
        }
    )
    ev_raw = [{**base_events[1], "event_id": "edge-raw-1", "timestamp": raw_dt.isoformat(), "pop": "LAX", "proto": "3"}]
    all_events = [*ev_hour, *ev_min, *ev_raw]

    dim_rows = _build_v2_dim_rows([*ev_hour, *ev_min], batch_id=_BID_1, sem_ver=sem_ver)
    if sem_ver >= 3:
        sk_cols = ("tcp_rtt", "ttfb", "rtt_min", "rtt_cong", "rtt_var", "throughput")
        w_cols = (
            "requests",
            "errors",
            "tcp_rtt_count",
            "ploss_count",
            "bytes",
            "cache_hits",
            "cache_cacheable",
            "delivery_rate_sum",
            "delivery_rate_count",
            "non_tq_count",
            "retrans_pos_count",
            "retrans_unverified_count",
            "tcp_count",
            "ttfb_count",
            "tcp_rtt_sum",
            "ploss_sum",
        )
        dim_rows = [
            {
                **r,
                **{f"w_{c}": float(r[c]) if r.get(c) is not None else None for c in w_cols},
                **{f"{c}_sk_wf": [float(w) for w in r[f"{c}_sk_w"]] for c in sk_cols},
            }
            for r in dim_rows
        ]

    hr_base = _build_v2_dim_rows(ev_hour, batch_id=_BID_1, sem_ver=3)
    hr_rows = [
        {
            "service_id": _SVC,
            "bucket_start": hour_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "dimension": r["dimension"],
            "value": r["value"],
            "c_speed": r["c_speed"],
            "generation": gen,
            "requests": float(r["requests"]),
            "errors": float(r["errors"]),
            "tcp_rtt_count": float(r["tcp_rtt_count"]),
            "tcp_rtt_sum": r["tcp_rtt_sum"],
            "ploss_sum": r["ploss_sum"],
            "ploss_count": float(r["ploss_count"]),
            "bytes": float(r["bytes"]),
            "cache_hits": float(r["cache_hits"]),
            "cache_cacheable": float(r["cache_cacheable"]),
            "delivery_rate_sum": float(r["delivery_rate_sum"]),
            "delivery_rate_count": float(r["delivery_rate_count"]),
            "non_tq_count": float(r["non_tq_count"]),
            "retrans_pos_count": float(r["retrans_pos_count"]),
            "retrans_unverified_count": float(r["retrans_unverified_count"]),
            "tcp_count": float(r["tcp_count"]),
            "ttfb_count": float(r["ttfb_count"]),
            "lat": r["lat"],
            "lon": r["lon"],
            "tcp_rtt_sk_v": r["tcp_rtt_sk_v"],
            "tcp_rtt_sk_wf": [float(w) for w in r["tcp_rtt_sk_w"]],
            "ttfb_sk_v": r["ttfb_sk_v"],
            "ttfb_sk_wf": [float(w) for w in r["ttfb_sk_w"]],
            "rtt_min_sk_v": r["rtt_min_sk_v"],
            "rtt_min_sk_wf": [float(w) for w in r["rtt_min_sk_w"]],
            "rtt_cong_sk_v": r["rtt_cong_sk_v"],
            "rtt_cong_sk_wf": [float(w) for w in r["rtt_cong_sk_w"]],
            "rtt_var_sk_v": r["rtt_var_sk_v"],
            "rtt_var_sk_wf": [float(w) for w in r["rtt_var_sk_w"]],
            "throughput_sk_v": r["throughput_sk_v"],
            "throughput_sk_wf": [float(w) for w in r["throughput_sk_w"]],
        }
        for r in hr_base
    ]

    hp = hs_network._NetworkHourlyPlan(
        clean_pairs=((hour_ts, gen),),
        minute_spans=((int(min_start.timestamp()), int((min_start + timedelta(minutes=3)).timestamp())),),
    )
    pure_hp = hs_network._NetworkHourlyPlan(clean_pairs=((hour_ts, gen),), minute_spans=())

    def _explain_reads(db: Any, sql: str, params: dict[str, Any]) -> int:
        bound = {
            k: v.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if isinstance(v, datetime) else str(v) for k, v in params.items()
        }
        res = json.loads(str(db.query(f"EXPLAIN actions=0 {sql}", "JSON", params=bound)))
        text = "\n".join(row.get("explain", "") for row in res.get("data", []))
        return text.count("ReadFromMergeTree")

    with Session() as db:
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        _seed_db(db, all_events, dim_rows=dim_rows, include_agg_rows=False, batch_ids=(_BID_1,))
        db.query(
            f"INSERT INTO {nhr.NETWORK_HOURLY_V1_TABLE} FORMAT JSONEachRow\n"
            + "\n".join(json.dumps(r) for r in hr_rows)
        )
        # Seed marker so _resolve_network_hourly_plan sees hour_dt as clean.
        db.query(
            f"INSERT INTO {nhr.NETWORK_HOURLY_V1_MARKER_TABLE} "
            "(service_id, bucket_start, generation, source_digest, source_rows, source_requests, built_at, source_w_requests) "
            f"VALUES ('{_SVC}', toDateTime('{hour_dt.strftime('%Y-%m-%d %H:%M:%S')}', 'UTC'), {gen}, 'd', 1, 1, 1, 1.0)"
        )

        cases = [
            (
                "minute_only",
                "2026-12-25T11:00:00Z",
                "2026-12-25T11:03:00Z",
                hs_network._NetworkV2Plan("v2", (), (), has_pre_v3=(sem_ver < 3)),
                None,
                1,
            ),
            (
                "hybrid",
                "2026-12-25T10:00:00Z",
                "2026-12-25T11:03:00Z",
                hs_network._NetworkV2Plan("v2", (), (), has_pre_v3=(sem_ver < 3)),
                hp,
                2,
            ),
            (
                "minute_edges",
                "2026-12-25T11:00:00Z",
                "2026-12-25T11:03:45Z",
                hs_network._NetworkV2Plan(
                    "v2",
                    (),
                    ((datetime(2026, 12, 25, 11, 3, tzinfo=UTC), datetime(2026, 12, 25, 11, 3, 45, tzinfo=UTC)),),
                    has_pre_v3=(sem_ver < 3),
                ),
                None,
                2,
            ),
            (
                "hybrid_edges",
                "2026-12-25T10:00:00Z",
                "2026-12-25T11:03:45Z",
                hs_network._NetworkV2Plan(
                    "v2",
                    (),
                    ((datetime(2026, 12, 25, 11, 3, tzinfo=UTC), datetime(2026, 12, 25, 11, 3, 45, tzinfo=UTC)),),
                    has_pre_v3=(sem_ver < 3),
                ),
                hp,
                3,
            ),
        ]

        for label, s_iso, e_iso, v2_plan, h_plan, expected_reads in cases:
            s_dt = datetime.fromisoformat(s_iso.replace("Z", "+00:00"))
            e_dt = datetime.fromisoformat(e_iso.replace("Z", "+00:00"))
            monkeypatch.setattr(hs_network, "_resolve_network_v2_plan", lambda *_a, _p=v2_plan, **_kw: _p)
            monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, _h=h_plan, **_kw: _h)

            _clear_caches()
            ref_client = _ChdbClient(db)
            ref_pop = get_pop_health(_svc(ref_client), s_dt, e_dt)
            ref_tr = get_transport_metrics(_svc(ref_client), s_iso, e_iso)

            _clear_caches()
            fused_client = _ChdbClient(db)
            req = NetworkBundleRequest(start_time=s_iso, end_time=e_iso, sections=["pop_health", "transport"])
            b_resp = network_bundle(_svc(fused_client), req, s_iso, e_iso)

            pt_calls = [(sql, p) for sql, p in fused_client.calls if "/* hs_network:pop_transport_v2 */" in sql]
            assert len(pt_calls) == 1, f"{label}: expected 1 fused call, got {len(pt_calls)}"
            assert fused_client.matching("/* hs_network:pop_v2 */") == []
            assert fused_client.matching("/* hs_network:transport_v2 */") == []
            assert _explain_reads(db, pt_calls[0][0], pt_calls[0][1]) == expected_reads, label

            fused_pop = [item.model_dump(mode="json") for item in (b_resp.pop_health or [])]
            solo_pop = [item.model_dump(mode="json") for item in ref_pop.data]
            assert fused_pop == solo_pop, label
            fused_tr = b_resp.transport.model_dump(mode="json") if b_resp.transport else {}
            solo_tr = ref_tr.model_dump(mode="json")
            for d in (fused_tr, solo_tr):
                d.pop("section_timings", None)
                d.pop("cache", None)
            assert fused_tr == solo_tr, label

        # Pure hourly stays unfused (separate pop_v2 and transport_v2).
        pure_plan = hs_network._NetworkV2Plan("v2", (), (), has_pre_v3=(sem_ver < 3))
        monkeypatch.setattr(hs_network, "_resolve_network_v2_plan", lambda *_a, **_kw: pure_plan)
        monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, **_kw: pure_hp)
        _clear_caches()
        pure_client = _ChdbClient(db)
        network_bundle(
            _svc(pure_client),
            NetworkBundleRequest(
                start_time="2026-12-25T10:00:00Z",
                end_time="2026-12-25T11:00:00Z",
                sections=["pop_health", "transport"],
            ),
            "2026-12-25T10:00:00Z",
            "2026-12-25T11:00:00Z",
        )
        assert pure_client.matching("/* hs_network:pop_transport_v2 */") == []
        assert len(pure_client.matching("/* hs_network:pop_v2 */")) == 1
        assert len(pure_client.matching("/* hs_network:transport_v2 */")) == 1

        # gap_spans non-empty must NOT fuse (transport_v2 rejects gap_spans).
        gap_plan = hs_network._NetworkV2Plan(
            "v2",
            ((datetime(2026, 12, 25, 11, 1, tzinfo=UTC), datetime(2026, 12, 25, 11, 2, tzinfo=UTC)),),
            (),
            has_pre_v3=(sem_ver < 3),
        )
        monkeypatch.setattr(hs_network, "_resolve_network_v2_plan", lambda *_a, **_kw: gap_plan)
        monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, **_kw: None)
        _clear_caches()
        gap_client = _ChdbClient(db)
        network_bundle(
            _svc(gap_client),
            NetworkBundleRequest(
                start_time="2026-12-25T11:00:00Z",
                end_time="2026-12-25T11:03:00Z",
                sections=["pop_health", "transport"],
            ),
            "2026-12-25T11:00:00Z",
            "2026-12-25T11:03:00Z",
        )
        assert gap_client.matching("/* hs_network:pop_transport_v2 */") == []
        assert len(gap_client.matching("/* hs_network:pop_v2 */")) == 1
        assert gap_client.matching("/* hs_network:transport_v2 */") == []

        # Partial-warm cache (only pop cached) must NOT fuse.
        min_plan = hs_network._NetworkV2Plan("v2", (), (), has_pre_v3=(sem_ver < 3))
        monkeypatch.setattr(hs_network, "_resolve_network_v2_plan", lambda *_a, **_kw: min_plan)
        monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, **_kw: None)
        _clear_caches()
        warm_client = _ChdbClient(db)
        get_pop_health(
            _svc(warm_client),
            datetime(2026, 12, 25, 11, 0, tzinfo=UTC),
            datetime(2026, 12, 25, 11, 3, tzinfo=UTC),
        )
        warm_client.calls.clear()
        network_bundle(
            _svc(warm_client),
            NetworkBundleRequest(
                start_time="2026-12-25T11:00:00Z",
                end_time="2026-12-25T11:03:00Z",
                sections=["pop_health", "transport"],
            ),
            "2026-12-25T11:00:00Z",
            "2026-12-25T11:03:00Z",
        )
        assert warm_client.matching("/* hs_network:pop_transport_v2 */") == []
        assert len(warm_client.matching("/* hs_network:transport_v2 */")) == 1

        # Single section or filtered bundle must NOT fuse.
        _clear_caches()
        solo_sec_client = _ChdbClient(db)
        network_bundle(
            _svc(solo_sec_client),
            NetworkBundleRequest(
                start_time="2026-12-25T11:00:00Z",
                end_time="2026-12-25T11:03:00Z",
                sections=["pop_health"],
            ),
            "2026-12-25T11:00:00Z",
            "2026-12-25T11:03:00Z",
        )
        assert solo_sec_client.matching("/* hs_network:pop_transport_v2 */") == []
        assert len(solo_sec_client.matching("/* hs_network:pop_v2 */")) == 1
