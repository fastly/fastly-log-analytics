"""Unit and real chDB parity tests for R19 30d network scan elimination."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale import network as hs_network
from backend.high_scale import network_hourly_rollup as nhr
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.network import (
    _invalidate_network_caches,
    _network_memo,
    _network_v2_coverage_plan,
    _network_v2_coverage_status,
    get_pop_health,
    network_bundle,
    network_health,
    network_quality,
)
from backend.models.analytics import NetworkBundleRequest, NetworkHealthRequest, NetworkQualityRequest
from tests.high_scale._ch_test_helpers import FakeRealCHClient
from tests.high_scale.test_network_rollup_v2 import (
    _BID_1,
    _BID_2,
    _SVC,
    _build_v2_dim_rows,
    _ChdbClient,
    _seed_db,
    _svc,
)

pytestmark = pytest.mark.no_postgres

_RANGE_RE = re.compile(
    r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)"
)


def _clear_caches() -> None:
    _network_memo.cache.clear()
    _network_memo._telemetry_cache.clear()
    _invalidate_network_caches(_SVC)
    _invalidate_network_caches("all")


def _event(
    event_id: str,
    ts: datetime,
    *,
    country: str = "US",
    region: str = "CA",
    city: str = "san francisco",
    pop: str = "SJC",
    asn: str = "13335",
    status: int = 200,
    cache: str = "HIT",
    resp_bytes: int = 1024,
    tcp_rtt: float = 20_000.0,
    ttfb: float = 0.04,
) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "timestamp": ts.isoformat(),
        "country": country,
        "region": region,
        "city": city,
        "metro": "807",
        "lat": "37.77",
        "lon": "-122.42",
        "pop": pop,
        "asn": asn,
        "c_speed": "broadband",
        "status": status,
        "cache": cache,
        "edge": "SJC",
        "resp_bytes": resp_bytes,
        "elapsed": 10_000.0,
        "ttfb": ttfb,
        "tcp_rtt": tcp_rtt,
        "rtt_min": tcp_rtt * 0.8,
        "rtt_var": 1_000.0,
        "ploss": 0.0,
        "delivery_rate": 5_000_000.0,
        "transport": "tcp",
        "retrans": 0,
        "retrans_verified": True,
        "proto": "2.0",
    }


class _HourlyChdbClient(_ChdbClient):
    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
        if not rows:
            return
        payload = "\n".join(
            json.dumps(
                {
                    col: (val.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S") if isinstance(val, datetime) else val)
                    for col, val in zip(columns, row, strict=True)
                }
            )
            for row in rows
        )
        with self._lock:
            self._db.query(f"INSERT INTO {table} FORMAT JSONEachRow\n{payload}")


def _create_empty_hourly_tables(db: Any) -> None:
    for tbl in (
        nhr.NETWORK_HOURLY_V1_TABLE,
        nhr.NETWORK_HOURLY_V1_MARKER_TABLE,
        nhr.NETWORK_HOURLY_V1_DIRTY_TABLE,
    ):
        db.query(f"DROP TABLE IF EXISTS {tbl} SYNC")
    db.query(
        f"""
        CREATE TABLE {nhr.NETWORK_HOURLY_V1_TABLE} (
            service_id LowCardinality(String), bucket_start DateTime('UTC'),
            dimension LowCardinality(String), value String, c_speed LowCardinality(String),
            generation UInt64, requests Float64, errors Float64, tcp_rtt_count Float64,
            tcp_rtt_sum Nullable(Float64), ploss_sum Nullable(Float64), ploss_count Float64,
            bytes Float64, cache_hits Float64, cache_cacheable Float64,
            delivery_rate_sum Float64, delivery_rate_count Float64,
            non_tq_count Float64, retrans_pos_count Float64, retrans_unverified_count Float64,
            tcp_count Float64, ttfb_count Float64, lat Nullable(Float64), lon Nullable(Float64),
            tcp_rtt_sk_v Array(Float64), tcp_rtt_sk_wf Array(Float64),
            ttfb_sk_v Array(Float64), ttfb_sk_wf Array(Float64),
            rtt_min_sk_v Array(Float64), rtt_min_sk_wf Array(Float64),
            rtt_cong_sk_v Array(Float64), rtt_cong_sk_wf Array(Float64),
            rtt_var_sk_v Array(Float64), rtt_var_sk_wf Array(Float64),
            throughput_sk_v Array(Float64), throughput_sk_wf Array(Float64)
        ) ENGINE = MergeTree()
        ORDER BY (service_id, dimension, bucket_start, generation, value, c_speed);
        CREATE TABLE {nhr.NETWORK_HOURLY_V1_MARKER_TABLE} (
            service_id LowCardinality(String), bucket_start DateTime('UTC'),
            generation UInt64, source_digest String, source_rows UInt64,
            source_requests UInt64, built_at UInt64, source_w_requests Float64 DEFAULT 0
        ) ENGINE = ReplacingMergeTree(generation) ORDER BY (service_id, bucket_start);
        CREATE TABLE {nhr.NETWORK_HOURLY_V1_DIRTY_TABLE} (
            service_id LowCardinality(String), bucket_start DateTime('UTC'), dirty_at UInt64
        ) ENGINE = ReplacingMergeTree(dirty_at) ORDER BY (service_id, bucket_start);
        """
    )


def _assert_bounded_pk_ranges(sql: str, *, max_windows: int = 32) -> list[tuple[int, int]]:
    assert "line_ordinal %" not in sql, f"Non-PK line_ordinal modulo leaked into large-span query: {sql}"
    matches = [(int(lo), int(hi)) for lo, hi in _RANGE_RE.findall(sql)]
    assert 1 <= len(matches) <= max_windows, f"Expected 1..{max_windows} PK ranges, got {len(matches)} in: {sql}"
    for idx, (lo, hi) in enumerate(matches):
        assert hi > lo
        if idx > 0:
            assert lo > matches[idx - 1][1], f"PK ranges not strictly disjoint/sorted: {matches}"
    return matches


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_mixed_30d_v2_hourly_legacy_and_gap_exact_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    end_dt = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    start_dt = end_dt - timedelta(days=29)
    start_iso, end_iso = start_dt.isoformat(), end_dt.isoformat()
    sealed_hour = start_dt + timedelta(days=1, hours=10)
    live_v2_hour = start_dt + timedelta(days=19, hours=12)
    legacy_start = start_dt + timedelta(days=9, hours=4)
    legacy_end = legacy_start + timedelta(hours=2)
    gap_start = start_dt + timedelta(days=14, hours=8)
    gap_end = gap_start + timedelta(hours=2)
    legacy_str = legacy_start.strftime("%Y-%m-%d %H:%M:%S")
    gap_str = gap_start.strftime("%Y-%m-%d %H:%M:%S")

    # Sealed v2 hour, live v2 minute hour, 2h legacy v1 slice, and 2h missing gap.
    sealed_events = [
        _event("s1", sealed_hour + timedelta(minutes=5), region="CA", pop="SJC", tcp_rtt=15_000.0, resp_bytes=500),
        _event(
            "s2",
            sealed_hour + timedelta(minutes=40),
            region="CA",
            pop="SJC",
            cache="MISS",
            status=502,
            tcp_rtt=25_000.0,
            resp_bytes=700,
        ),
    ]
    live_v2_events = [
        _event("l1", live_v2_hour + timedelta(minutes=10), region="TX", pop="DFW", tcp_rtt=30_000.0, resp_bytes=900),
        _event(
            "l2",
            live_v2_hour + timedelta(minutes=50),
            region="TX",
            pop="DFW",
            cache="PASS",
            tcp_rtt=10_000.0,
            resp_bytes=1100,
        ),
    ]
    legacy_events = [
        _event(
            f"v1-{i}",
            legacy_start + timedelta(hours=i // 60, minutes=i % 60),
            region="NY",
            pop="IAD",
            tcp_rtt=40_000.0,
            resp_bytes=300,
        )
        for i in range(120)
    ]
    gap_events = [
        _event(
            f"gap-{i}",
            gap_start + timedelta(hours=i // 60, minutes=i % 60),
            region="WA",
            pop="SEA",
            tcp_rtt=50_000.0,
            resp_bytes=400,
        )
        for i in range(120)
    ]
    all_events = sealed_events + live_v2_events + legacy_events + gap_events
    v2_dim_rows = _build_v2_dim_rows(sealed_events + live_v2_events, batch_id=_BID_1, sem_ver=2)
    v1_dim_rows = _build_v2_dim_rows(legacy_events, batch_id=_BID_2, sem_ver=1)

    with Session() as db:
        _seed_db(db, all_events, dim_rows=[], batch_ids=(_BID_1, _BID_2))
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        raw_client = _ChdbClient(db)
        monkeypatch.setattr(hs_network, "_hs_effective_network_stride", lambda *_a, **_kw: 1)
        raw_q = network_quality(_svc(raw_client), NetworkQualityRequest(region_country="US"), start_iso, end_iso)
        _clear_caches()
        raw_pop = get_pop_health(_svc(raw_client), start_dt, end_dt)

        _clear_caches()
        _seed_db(db, all_events, dim_rows=v2_dim_rows + v1_dim_rows, batch_ids=(_BID_1, _BID_2))
        _create_empty_hourly_tables(db)
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        client = _HourlyChdbClient(db)
        res = nhr.build_network_hour(
            client,
            _SVC,
            sealed_hour,
            now=end_dt + timedelta(hours=1),
        )
        assert res.status == "rebuilt"

        _clear_caches()
        client.calls.clear()
        plan = _network_v2_coverage_plan(client, _SVC, start_dt, end_dt)
        cov = _network_v2_coverage_status(client, _SVC, start_dt, end_dt)
        assert cov == "incomplete"
        assert plan.can_stitch_v2 is True
        assert plan.stitch_gap_spans == (
            (legacy_start, legacy_end),
            (gap_start, gap_end),
        )

        client.calls.clear()
        q = network_quality(_svc(client), NetworkQualityRequest(region_country="US"), start_iso, end_iso)
        q_sqls = client.matching("/* hs_network:quality_v2 */")
        assert len(q_sqls) == 1
        assert nhr.NETWORK_HOURLY_V1_TABLE in q_sqls[0]
        assert "network_minute_dimensions" in q_sqls[0]
        assert legacy_str in q_sqls[0] and gap_str in q_sqls[0]
        assert not client.matching("region_bars_fallback")
        assert sorted(q.by_region, key=lambda r: (r.reqs, r.value)) == sorted(
            raw_q.by_region, key=lambda r: (r.reqs, r.value)
        )
        assert q.by_country == raw_q.by_country
        assert sorted(q.by_pop, key=lambda r: (r.reqs, r.value)) == sorted(
            raw_q.by_pop, key=lambda r: (r.reqs, r.value)
        )
        assert sorted(q.by_asn, key=lambda r: (r.reqs, r.value)) == sorted(
            raw_q.by_asn, key=lambda r: (r.reqs, r.value)
        )

        _clear_caches()
        client.calls.clear()
        pop = get_pop_health(_svc(client), start_dt, end_dt)
        pop_sqls = client.matching("/* hs_network:pop_v2 */")
        assert len(pop_sqls) == 1
        assert nhr.NETWORK_HOURLY_V1_TABLE in pop_sqls[0]
        assert "network_minute_dimensions" in pop_sqls[0]
        assert legacy_str in pop_sqls[0] and gap_str in pop_sqls[0]
        assert not any("line_ordinal %" in s for s, _ in client.calls)
        got_pops = {p.pop: (p.requests, p.errors, p.cache_hits, p.cache_cacheable, p.bandwidth_bytes) for p in pop.data}
        exp_pops = {
            p.pop: (p.requests, p.errors, p.cache_hits, p.cache_cacheable, p.bandwidth_bytes) for p in raw_pop.data
        }
        assert got_pops == exp_pops

        _clear_caches()
        bundle = network_bundle(
            _svc(client),
            NetworkBundleRequest(
                start_time=start_iso,
                end_time=end_iso,
                bucket_seconds=3600,
                sections=["quality", "pop_health", "transport"],
            ),
            start_iso,
            end_iso,
        )
        assert bundle.quality is not None and sorted(
            bundle.quality.by_region, key=lambda r: (r.reqs, r.value)
        ) == sorted(raw_q.by_region, key=lambda r: (r.reqs, r.value))
        assert bundle.pop_health is not None and sum(p.requests for p in bundle.pop_health) == len(all_events)


def test_mixed_30d_v2_with_only_legacy_slice_keeps_legacy_status_and_stitches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    end_dt = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    start_dt = end_dt - timedelta(days=29)
    start_iso, end_iso = start_dt.isoformat(), end_dt.isoformat()
    v1_ts = start_dt + timedelta(days=11, hours=6, minutes=15)

    v2_events = [
        _event("v2-1", start_dt + timedelta(days=4, hours=10), region="CA", pop="SJC", tcp_rtt=20_000.0),
        _event("v2-2", start_dt + timedelta(days=19, hours=10), region="TX", pop="DFW", tcp_rtt=30_000.0),
    ]
    v1_events = [
        _event("v1-1", v1_ts, region="NY", pop="IAD", tcp_rtt=40_000.0),
    ]
    all_events = v2_events + v1_events
    dim_rows = _build_v2_dim_rows(v2_events, batch_id=_BID_1, sem_ver=2) + _build_v2_dim_rows(
        v1_events, batch_id=_BID_2, sem_ver=1
    )

    with Session() as db:
        _seed_db(db, all_events, dim_rows=dim_rows, batch_ids=(_BID_1, _BID_2))
        client = _ChdbClient(db)
        cov = _network_v2_coverage_status(client, _SVC, start_dt, end_dt)
        plan = _network_v2_coverage_plan(client, _SVC, start_dt, end_dt)
        assert cov == "legacy"
        assert plan.can_stitch_v2 is True
        assert plan.stitch_gap_spans == ((v1_ts, v1_ts + timedelta(minutes=1)),)
        q = network_quality(_svc(client), NetworkQualityRequest(region_country="US"), start_iso, end_iso)
        pop = get_pop_health(_svc(client), start_dt, end_dt)
        assert client.matching("/* hs_network:quality_v2 */")
        assert client.matching("/* hs_network:pop_v2 */")
        assert [(r.value, r.reqs) for r in sorted(q.by_region, key=lambda x: x.value)] == [
            ("CA", 1),
            ("NY", 1),
            ("TX", 1),
        ]
        assert sum(p.requests for p in pop.data) == 3
        assert not any("line_ordinal %" in s for s, _ in client.calls)


def test_region_bars_fallback_never_emits_unbounded_30d_scan_when_active_minutes_exceed_2048(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    end = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)
    hourly_buckets = [
        {"bucket_ts": int((start_30d + timedelta(hours=h)).timestamp()), "row_count": 810_208} for h in range(720)
    ]

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* network:v2_coverage */" in sql:
            return [{"dim_legacy": 100, "summary_rows": 0, "uncovered_minutes": 0, "legacy_uncovered_minutes": 0}]
        if "FROM network_minute_dimensions" in sql:
            return [
                {"dimension": "country", "label": "US", "rtt_ms": 20.0, "reqs": 583_350_000},
                {"dimension": "asn", "label": "13335", "rtt_ms": 20.0, "reqs": 583_350_000},
                {"dimension": "pop", "label": "SJC", "rtt_ms": 20.0, "reqs": 583_350_000},
            ]
        if "/* hs_network:active_minutes */" in sql:
            return [
                {
                    "active_mins": 43_200,
                    "min_ts": int(start_30d.timestamp()),
                    "max_ts": int((end - timedelta(minutes=1)).timestamp()),
                    "mins": [],
                }
            ]
        if "/* hs_network:active_slices */" in sql:
            return hourly_buckets
        if "'region' AS dimension" in sql:
            if "toDateTime(" in sql and _RANGE_RE.search(sql):
                if len(_RANGE_RE.findall(sql)) == 32:
                    return [{"dimension": "region", "label": "CA", "rtt_ms": 18.0, "reqs": 1_000}]
            return []
        if "cache_state" in sql:
            return [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 50
        return []

    client = FakeRealCHClient(_handler)
    svc = HighScaleService(service_id="svc-reg-30d", client=client, cursor_secret=b"s", request_watermark=None)
    resp = network_quality(svc, NetworkQualityRequest(region_country="US"), start_30d.isoformat(), end.isoformat())

    reg_sqls = [s for s, _, _ in client.calls if "'region' AS dimension" in s]
    assert len(reg_sqls) == 2
    _assert_bounded_pk_ranges(reg_sqls[1], max_windows=32)
    assert "toUInt64(count() * 1)" not in reg_sqls[1]
    assert resp.by_region[0].value == "CA"
    assert resp.by_region[0].reqs == 1_000

    # Even if the bounded active slices return 0 rows, never fall through to an unbounded 30d scan.
    _clear_caches()

    def _empty_slices(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "'region' AS dimension" in sql:
            return []
        return _handler(sql, params)

    client_empty = FakeRealCHClient(_empty_slices)
    svc_empty = HighScaleService(
        service_id="svc-reg-30d-empty", client=client_empty, cursor_secret=b"s", request_watermark=None
    )
    resp_empty = network_quality(
        svc_empty, NetworkQualityRequest(region_country="US"), start_30d.isoformat(), end.isoformat()
    )
    reg_sqls_empty = [s for s, _, _ in client_empty.calls if "'region' AS dimension" in s]
    assert len(reg_sqls_empty) == 2
    _assert_bounded_pk_ranges(reg_sqls_empty[1], max_windows=32)
    assert resp_empty.by_region == []

    # Empty request_aggregates on 30d falls back to wider monotonic PK slices, never "" or line_ordinal %.
    _clear_caches()

    def _no_agg(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_network:active_slices */" in sql or "/* hs_network:window_rows */" in sql:
            return []
        if "'region' AS dimension" in sql:
            return []
        return _handler(sql, params)

    client_no_agg = FakeRealCHClient(_no_agg)
    svc_no_agg = HighScaleService(
        service_id="svc-reg-30d-noagg", client=client_no_agg, cursor_secret=b"s", request_watermark=None
    )
    network_quality(svc_no_agg, NetworkQualityRequest(region_country="US"), start_30d.isoformat(), end.isoformat())
    reg_sqls_no_agg = [s for s, _, _ in client_no_agg.calls if "'region' AS dimension" in s]
    assert len(reg_sqls_no_agg) == 2
    _assert_bounded_pk_ranges(reg_sqls_no_agg[1], max_windows=32)


def test_pop_health_fallback_never_emits_line_ordinal_modulo_on_30d(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr(
        "backend.config.active_log_field_ids", lambda _cfg: ["pop", "tcp_rtt", "ttfb", "resp_bytes", "cache", "status"]
    )

    end = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)
    hourly_buckets = [
        {"bucket_ts": int((start_30d + timedelta(hours=h)).timestamp()), "row_count": 810_208} for h in range(720)
    ]

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* network:v2_coverage */" in sql:
            return [{"dim_legacy": 50, "summary_rows": 0, "uncovered_minutes": 0, "legacy_uncovered_minutes": 0}]
        if "/* hs_network:active_slices */" in sql:
            return hourly_buckets
        if "UNION ALL" in sql:
            return [
                {
                    "kind": "rollup",
                    "pop": "SJC",
                    "req_count": 583_350_000,
                    "errors": 100,
                    "p50_rtt_us": 12_000.0,
                    "p95_ttfb_ms": 40.0,
                    "cache_hits": 0,
                    "cache_cacheable": 0,
                    "bandwidth_bytes": 0,
                }
            ]
        if "FROM request_facts" in sql and len(_RANGE_RE.findall(sql)) == 32:
            return [
                {
                    "pop": "SJC",
                    "requests": 1_000_000,
                    "cache_hits": 800_000,
                    "cache_cacheable": 900_000,
                    "bandwidth_bytes": 1_000_000_000,
                }
            ]
        return []

    client = FakeRealCHClient(_handler)
    svc = SimpleNamespace(service_id="svc-pop-30d", client=client)
    res = get_pop_health(svc, start_30d, end)  # type: ignore[arg-type]

    fact_sqls = [s for s, _, _ in client.calls if "FROM request_facts" in s and "UNION ALL" not in s]
    assert len(fact_sqls) == 1
    _assert_bounded_pk_ranges(fact_sqls[0], max_windows=32)
    assert res.data[0].pop == "SJC"
    assert res.data[0].requests == 583_350_000
    assert not any("line_ordinal %" in s for s, _, _ in client.calls)

    # Filtered 30d path (no rollup cache) must also avoid line_ordinal % 10 = 0 and unbounded "" scans.
    _clear_caches()

    def _filtered_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_network:active_slices */" in sql:
            return []
        if "/* hs_network:window_rows */" in sql:
            return []
        return []

    f_client = FakeRealCHClient(_filtered_handler)
    f_svc = SimpleNamespace(service_id="svc-pop-30d-filt", client=f_client)
    get_pop_health(f_svc, start_30d, end, filters={"country": ["US"]})  # type: ignore[arg-type]
    f_fact_sqls = [s for s, _, _ in f_client.calls if "FROM request_facts" in s]
    assert len(f_fact_sqls) == 2
    _assert_bounded_pk_ranges(f_fact_sqls[1], max_windows=32)
    assert not any("line_ordinal %" in s for s, _, _ in f_client.calls)


def test_network_health_30d_fallback_uses_active_slices_without_line_ordinal_modulo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    end = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)
    hourly_buckets = [
        {"bucket_ts": int((start_30d + timedelta(hours=h)).timestamp()), "row_count": 810_208} for h in range(720)
    ]

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_network:active_slices */" in sql:
            return hourly_buckets
        if "FROM request_aggregates" in sql:
            return [{"asn": 13335, "cnt": 1000}]
        if "AS lat" in sql and len(_RANGE_RE.findall(sql)) == 32:
            return [
                {
                    "is_metro": 0,
                    "country": "US",
                    "city": "austin",
                    "region": "Texas",
                    "metro": "635",
                    "bucket_ts": int(start_30d.timestamp()),
                    "lat": "30.26",
                    "lon": "-97.74",
                    "rtt_quants": [10_000.0, 20_000.0],
                    "avg_ploss": 0.0,
                    "error_pct": 0.0,
                    "reqs": 10,
                }
            ]
        return []

    client = FakeRealCHClient(_handler)
    svc = HighScaleService(service_id="svc-nh-30d-slices", client=client, cursor_secret=b"s", request_watermark=None)
    resp = network_health(
        svc,
        NetworkHealthRequest(sections=["heatmap", "map_buckets"], bucket_seconds=3600),
        start_30d.isoformat(),
        end.isoformat(),
    )
    map_sqls = [s for s, _, _ in client.calls if "AS lat" in s]
    assert len(map_sqls) == 2
    _assert_bounded_pk_ranges(map_sqls[1], max_windows=32)
    assert not any("line_ordinal % 10" in s for s, _, _ in client.calls)
    assert resp.map_buckets[0].cities[0].reqs > 10


def test_build_active_slices_from_buckets_properties() -> None:
    base = 1_764_547_200
    uniform = [(base + h * 3600, base + (h + 1) * 3600, 810_208) for h in range(720)]
    clause, scale = hs_network._build_active_slices_from_buckets(uniform, max_rows=1_500_000, max_slices=32)
    ranges = _assert_bounded_pk_ranges(clause, max_windows=32)
    assert len(ranges) == 32
    assert 350.0 <= scale <= 430.0

    burst_only = [(base + 100 * 3600 + i * 3600, base + 101 * 3600 + i * 3600, 20_000_000) for i in range(2)]
    b_clause, b_scale = hs_network._build_active_slices_from_buckets(burst_only, max_rows=1_500_000, max_slices=32)
    b_ranges = _assert_bounded_pk_ranges(b_clause, max_windows=32)
    assert all(lo >= burst_only[0][0] and hi <= burst_only[-1][1] for lo, hi in b_ranges)
    assert 20.0 <= b_scale <= 35.0

    small = [(base + h * 3600, base + (h + 1) * 3600, 1_000) for h in range(5)]
    s_clause, s_scale = hs_network._build_active_slices_from_buckets(small, max_rows=1_500_000, max_slices=32)
    assert s_scale == 1.0
    _assert_bounded_pk_ranges(s_clause, max_windows=32)


@pytest.mark.parametrize("enable_analyzer", [0, 1])
@pytest.mark.parametrize("clean_hours", [4, 52])
def test_request_aggregate_rollup_pinned_plan_inline_and_cte_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    enable_analyzer: int,
    clean_hours: int,
) -> None:
    from backend.high_scale import aggregate_query as aq
    from backend.high_scale import hourly_rollup as hr

    chdb_session = pytest.importorskip("chdb.session")
    _clear_caches()
    aq._agg_hourly_plan_cache.clear()
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)

    start = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    dirty_hour = start + timedelta(hours=clean_hours)
    h_end = dirty_hour + timedelta(hours=1)
    end = h_end + timedelta(minutes=15)
    vis = "11111111-1111-1111-1111-111111111111"

    class _PlanChdbClient:
        enable_hourly_rollups = True
        _http = SimpleNamespace(_transport=object())

        def __init__(self, db: Any) -> None:
            self._db = db
            self.sqls: list[str] = []

        def execute(self, sql: str, params: dict[str, Any] | None = None, **_kw: Any) -> list[dict[str, Any]]:
            from backend.core.clickhouse.params import _date_value

            self.sqls.append(sql)
            bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()}
            raw = str(self._db.query(sql, "JSON", params=bound))
            return json.loads(raw)["data"] if raw.strip() else []

    with chdb_session.Session(str(tmp_path / f"net-plan-{clean_hours}-{enable_analyzer}")) as db:
        db.query(f"""
            SET session_timezone='UTC';
            SET date_time_input_format='best_effort';
            SET enable_analyzer={enable_analyzer};
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UUID,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version)
                ORDER BY (service_id, domain, generation, batch_id);
            CREATE TABLE request_aggregates
                (service_id String, bucket_start DateTime64(3, 'UTC'), dimension String,
                 value String, request_count UInt64, w_request_count Float64 DEFAULT 0,
                 batch_id UUID, publication_state String)
                ENGINE = MergeTree() ORDER BY (service_id, bucket_start);
            CREATE TABLE {hr.HOURLY_V2_TABLE}
                (service_id String, bucket_start DateTime64(3, 'UTC'), dimension String,
                 value String, request_count UInt64, generation UInt64, w_request_count Float64 DEFAULT 0)
                ENGINE = MergeTree() ORDER BY (service_id, bucket_start, generation);
            CREATE TABLE {hr.HOURLY_V2_MARKER_TABLE}
                (service_id String, bucket_start DateTime64(3, 'UTC'), generation UInt64, built_at UInt64)
                ENGINE = MergeTree() ORDER BY (service_id, bucket_start);
            CREATE TABLE {hr.HOURLY_V2_DIRTY_TABLE}
                (service_id String, bucket_start DateTime64(3, 'UTC'), dirty_at UInt64)
                ENGINE = MergeTree() ORDER BY (service_id, bucket_start);
            INSERT INTO high_scale_batch_publications VALUES
                ('{_SVC}', 'request_aggregate', '1', '{vis}', 'visible', 1);
        """)
        sealed_vals: list[str] = []
        marker_vals: list[str] = []
        for h in range(clean_hours):
            ts = (start + timedelta(hours=h)).strftime("%Y-%m-%d %H:%M:%S")
            gen = 1 if clean_hours <= 48 else (1 if h % 2 == 0 else 2)
            sealed_vals.extend(
                [
                    f"('{_SVC}', '{ts}', 'proto', '2.0', 6, {gen}, 0)",
                    f"('{_SVC}', '{ts}', 'proto', '3.0', 4, {gen}, 0)",
                    f"('{_SVC}', '{ts}', 'cache', 'HIT', 10, {gen}, 0)",
                    f"('{_SVC}', '{ts}', 'edge', 'true', 10, {gen}, 0)",
                ]
            )
            marker_vals.append(f"('{_SVC}', '{ts}', {gen}, 200)")
        dirty_ts = dirty_hour.strftime("%Y-%m-%d %H:%M:%S")
        edge_ts = (h_end + timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S")
        marker_vals.append(f"('{_SVC}', '{dirty_ts}', 1, 200)")
        db.query(f"INSERT INTO {hr.HOURLY_V2_TABLE} VALUES " + ", ".join(sealed_vals))
        db.query(f"INSERT INTO {hr.HOURLY_V2_MARKER_TABLE} VALUES " + ", ".join(marker_vals))
        db.query(f"INSERT INTO {hr.HOURLY_V2_DIRTY_TABLE} VALUES ('{_SVC}', '{dirty_ts}', 300)")
        db.query(
            "INSERT INTO request_aggregates VALUES "
            f"('{_SVC}', '{dirty_ts}', 'proto', '1.1', 7, 0, '{vis}', 'visible'), "
            f"('{_SVC}', '{dirty_ts}', 'cache', 'MISS', 7, 0, '{vis}', 'visible'), "
            f"('{_SVC}', '{dirty_ts}', 'edge', 'true', 7, 0, '{vis}', 'visible'), "
            f"('{_SVC}', '{edge_ts}', 'proto', '3.0', 3, 0, '{vis}', 'visible'), "
            f"('{_SVC}', '{edge_ts}', 'cache', 'HIT', 3, 0, '{vis}', 'visible'), "
            f"('{_SVC}', '{edge_ts}', 'edge', 'true', 3, 0, '{vis}', 'visible')"
        )

        client = _PlanChdbClient(db)
        expected_total = float(clean_hours * 10 + 7 + 3)
        win_key = hs_network._window_rows_cache_key(client, _SVC, start, end)
        assert win_key is not None
        hs_network._window_rows_cache[win_key[0]] = expected_total

        pinned_proto = hs_network._fetch_proto_rollup(client, _SVC, start, end)
        pinned_shield = hs_network._shield_edge_rollup_windows(client, _SVC, start, end, window_rows=expected_total)
        assert any("/* hs_network:proto_rollup_plan */" in s for s in client.sqls)
        proto_sql = next(s for s in client.sqls if "/* hs_network:proto_rollup */" in s)
        shield_sql = next(s for s in client.sqls if "/* hs_network:shield_edge_rollup */" in s)
        for sql in (proto_sql, shield_sql):
            assert "request_aggregates_1h_v2_marker" not in sql
            assert "request_aggregates_1h_v2_dirty" not in sql
            if clean_hours <= 48:
                assert "WITH _clean_pairs AS" not in sql
                assert "generation = toUInt64(1)" in sql
            else:
                assert "WITH _clean_pairs AS (SELECT toDateTime(tupleElement(p, 1)" in sql

        client.sqls.clear()
        monkeypatch.setattr(aq, "_resolve_hourly_rollup_plan", lambda *_a, **_kw: None)
        unpinned_proto = hs_network._fetch_proto_rollup(client, _SVC, start, end)
        unpinned_shield = hs_network._shield_edge_rollup_windows(client, _SVC, start, end, window_rows=expected_total)
        unpinned_proto_sql = next(s for s in client.sqls if "/* hs_network:proto_rollup */" in s)
        assert "request_aggregates_1h_v2_marker" in unpinned_proto_sql
        assert pinned_proto == unpinned_proto
        assert pinned_shield == unpinned_shield == (True, None)
        assert pinned_proto is not None and pinned_proto[1] == int(expected_total)
        assert pinned_proto[0] == [
            {"proto_clean": "HTTP/2", "reqs": clean_hours * 6},
            {"proto_clean": "HTTP/3", "reqs": clean_hours * 4 + 3},
            {"proto_clean": "HTTP/1.1", "reqs": 7},
        ]


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_network_health_mixed_30d_v2_hourly_legacy_gap_and_edge_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    end_dt = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) + timedelta(seconds=30)
    start_dt = end_dt.replace(second=0) - timedelta(days=29)
    start_iso, end_iso = start_dt.isoformat(), end_dt.isoformat()
    sealed_hour = start_dt + timedelta(days=1, hours=10)
    live_v2_hour = start_dt + timedelta(days=19, hours=12)
    legacy_start = start_dt + timedelta(days=9, hours=4)
    gap_start = start_dt + timedelta(days=14, hours=8)
    edge_ts = end_dt - timedelta(seconds=15)
    legacy_str = legacy_start.strftime("%Y-%m-%d %H:%M:%S")
    gap_str = gap_start.strftime("%Y-%m-%d %H:%M:%S")
    edge_str = edge_ts.strftime("%Y-%m-%d %H:%M:%S")

    def _mk(
        eid: str,
        ts: datetime,
        *,
        city: str,
        region: str,
        metro: str,
        pop: str,
        asn: str,
        c_speed: str,
        status: int = 200,
        cache: str = "HIT",
        tcp_rtt: float = 20_000.0,
        ploss: float = 0.0,
        lat: str = "37.77",
        lon: str = "-122.42",
    ) -> dict[str, Any]:
        ev = _event(
            eid,
            ts,
            city=city,
            region=region,
            pop=pop,
            asn=asn,
            status=status,
            cache=cache,
            tcp_rtt=tcp_rtt,
            resp_bytes=1200,
        )
        ev["metro"] = metro
        ev["c_speed"] = c_speed
        ev["ploss"] = ploss
        ev["lat"] = lat
        ev["lon"] = lon
        return ev

    sealed_events = [
        _mk(
            "nh-s1",
            sealed_hour + timedelta(minutes=5),
            city="san francisco",
            region="CA",
            metro="807",
            pop="SJC",
            asn="13335",
            c_speed="broadband",
            tcp_rtt=15_000.0,
            ploss=0.01,
        ),
        _mk(
            "nh-s2",
            sealed_hour + timedelta(minutes=25),
            city="san francisco",
            region="CA",
            metro="807",
            pop="SJC",
            asn="13335",
            c_speed="broadband",
            status=502,
            cache="MISS",
            tcp_rtt=25_000.0,
            ploss=0.03,
        ),
        _mk(
            "nh-s3",
            sealed_hour + timedelta(minutes=45),
            city="dallas",
            region="TX",
            metro="623",
            pop="DFW",
            asn="15169",
            c_speed="mobile",
            tcp_rtt=30_000.0,
            ploss=0.02,
            lat="32.78",
            lon="-96.80",
        ),
        # tcp_rtt=0 row must stay out of geo/rtt counts while counting toward ASN error_pct.
        _mk(
            "nh-s4",
            sealed_hour + timedelta(minutes=50),
            city="san francisco",
            region="CA",
            metro="807",
            pop="SJC",
            asn="13335",
            c_speed="broadband",
            status=500,
            tcp_rtt=0.0,
            ploss=0.0,
        ),
    ]
    live_v2_events = [
        _mk(
            "nh-l1",
            live_v2_hour + timedelta(minutes=10),
            city="dallas",
            region="TX",
            metro="623",
            pop="DFW",
            asn="15169",
            c_speed="broadband",
            tcp_rtt=18_000.0,
            ploss=0.04,
            lat="32.78",
            lon="-96.80",
        ),
    ]
    legacy_events = [
        _mk(
            f"nh-v1-{i}",
            legacy_start + timedelta(minutes=i),
            city="new york",
            region="NY",
            metro="501",
            pop="IAD",
            asn="13335",
            c_speed="mobile",
            tcp_rtt=40_000.0,
            ploss=0.05,
            lat="40.71",
            lon="-74.01",
        )
        for i in range(60)
    ]
    gap_events = [
        _mk(
            f"nh-gap-{i}",
            gap_start + timedelta(minutes=i),
            city="seattle",
            region="WA",
            metro="819",
            pop="SEA",
            asn="15169",
            c_speed="mobile",
            status=503 if i % 10 == 0 else 200,
            tcp_rtt=50_000.0,
            ploss=0.06,
            lat="47.61",
            lon="-122.33",
        )
        for i in range(60)
    ]
    edge_events = [
        _mk(
            "nh-edge-1",
            edge_ts,
            city="austin",
            region="TX",
            metro="635",
            pop="DFW",
            asn="13335",
            c_speed="broadband",
            tcp_rtt=22_000.0,
            ploss=0.02,
            lat="30.27",
            lon="-97.74",
        ),
    ]
    all_events = sealed_events + live_v2_events + legacy_events + gap_events + edge_events
    v2_dim_rows = _build_v2_dim_rows(sealed_events + live_v2_events, batch_id=_BID_1, sem_ver=2)
    v1_dim_rows = _build_v2_dim_rows(legacy_events, batch_id=_BID_2, sem_ver=1)

    with Session() as db:
        _seed_db(db, all_events, dim_rows=v2_dim_rows + v1_dim_rows, batch_ids=(_BID_1, _BID_2))
        _create_empty_hourly_tables(db)
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        client = _HourlyChdbClient(db)
        res = nhr.build_network_hour(client, _SVC, sealed_hour, now=end_dt + timedelta(hours=1))
        assert res.status == "rebuilt"

        monkeypatch.setattr(hs_network, "_hs_effective_network_stride", lambda *_a, **_kw: 1)

        def _req(bs: int, **kw: Any) -> NetworkHealthRequest:
            return NetworkHealthRequest(start_time=start_iso, end_time=end_iso, bucket_seconds=bs, **kw)

        # bs=1800 (not 60, which clamp_bucket_seconds rounds to 300s on a 29d+30s span) exercises split_whole_hourly.
        for bs in (3600, 1800):
            _clear_caches()
            raw = network_health(
                _svc(client),
                _req(bs),
                start_iso,
                end_iso,
                v2_plan=hs_network._NetworkV2Plan("unavailable"),
            )
            _clear_caches()
            client.calls.clear()
            stitched = network_health(_svc(client), _req(bs), start_iso, end_iso)

            hm_sqls = client.matching("/* hs_network:heatmap_v2 */")
            assert len(hm_sqls) == 1
            assert "UNION ALL" in hm_sqls[0]
            assert "network_minute_dimensions" in hm_sqls[0]
            if bs == 3600:
                assert nhr.NETWORK_HOURLY_V1_TABLE in hm_sqls[0]
                mm_sqls = client.matching("/* hs_network:map_metro_v2 */")
                assert len(mm_sqls) == 1 and "UNION ALL" in mm_sqls[0]
                assert nhr.NETWORK_HOURLY_V1_TABLE in mm_sqls[0]
            else:
                map_sqls = client.matching("/* hs_network:map_v2 */")
                metro_sqls = client.matching("/* hs_network:metro_whole_v2 */")
                assert len(map_sqls) == 1 and "UNION ALL" in map_sqls[0]
                assert len(metro_sqls) == 1 and "UNION ALL" in metro_sqls[0]
                assert nhr.NETWORK_HOURLY_V1_TABLE in metro_sqls[0]
            # Confirm raw spans cover only legacy gap, missing gap, and sub-minute edge (not sealed/live v2 hours).
            hm_call = next((s, p) for s, p in client.calls if "/* hs_network:heatmap_v2 */" in s)
            raw_bound_strs = sorted(
                v.strftime("%Y-%m-%d %H:%M:%S")
                for k, v in hm_call[1].items()
                if k.startswith("net_raw_") and k.endswith("_s")
            )
            assert raw_bound_strs == sorted(
                [legacy_str, gap_str, edge_ts.replace(second=0).strftime("%Y-%m-%d %H:%M:%S")]
            )
            assert sealed_hour.strftime("%Y-%m-%d %H:%M:%S") not in raw_bound_strs
            assert live_v2_hour.strftime("%Y-%m-%d %H:%M:%S") not in raw_bound_strs

            expected_rtt_reqs = sum(1 for e in all_events if float(e.get("tcp_rtt") or 0) > 0)
            assert stitched.summary is not None and raw.summary is not None
            assert stitched.summary.total_reqs == raw.summary.total_reqs == expected_rtt_reqs
            assert {h.asn: h.total_reqs for h in stitched.heatmap} == {h.asn: h.total_reqs for h in raw.heatmap}
            assert {m.city: m.total_reqs for m in stitched.metro_leaderboard} == {
                m.city: m.total_reqs for m in raw.metro_leaderboard
            }
            got_map_reqs = sum(c.reqs for b in stitched.map_buckets for c in b.cities)
            exp_map_reqs = sum(c.reqs for b in raw.map_buckets for c in b.cities)
            assert got_map_reqs == exp_map_reqs == expected_rtt_reqs
            got_lb = {r.asn: r for r in stitched.leaderboard}
            exp_lb = {r.asn: r for r in raw.leaderboard}
            assert set(got_lb) == set(exp_lb)
            for asn in exp_lb:
                assert got_lb[asn].total_reqs == exp_lb[asn].total_reqs
                assert got_lb[asn].c_speed_mix == exp_lb[asn].c_speed_mix
            got_cells = {(h.asn, c.bucket): c for h in stitched.heatmap for c in h.buckets}
            exp_cells = {(h.asn, c.bucket): c for h in raw.heatmap for c in h.buckets}
            assert set(got_cells) == set(exp_cells)
            for key in exp_cells:
                assert got_cells[key].reqs == exp_cells[key].reqs
                # ASN denominator includes tcp_rtt=0 rows in v2 dimensions (nh-s4), unlike raw WHERE _rtt > 0.
                if bs == 3600 and key[0] == 13335 and key[1].startswith(sealed_hour.strftime("%Y-%m-%dT%H:")):
                    assert got_cells[key].avg_ploss == pytest.approx(0.04 / 3.0, abs=1e-4)
                    assert got_cells[key].error_pct == pytest.approx(200.0 / 3.0, abs=0.01)
                else:
                    assert got_cells[key].avg_ploss == pytest.approx(exp_cells[key].avg_ploss, abs=1e-4)
                    assert got_cells[key].error_pct == pytest.approx(exp_cells[key].error_pct, abs=0.01)
            got_map_cells = {(b.bucket, c.country, c.metro_code): c for b in stitched.map_buckets for c in b.cities}
            exp_map_cells = {(b.bucket, c.country, c.metro_code): c for b in raw.map_buckets for c in b.cities}
            assert set(got_map_cells) == set(exp_map_cells)
            for mkey in exp_map_cells:
                assert got_map_cells[mkey].reqs == exp_map_cells[mkey].reqs
                assert got_map_cells[mkey].avg_ploss == pytest.approx(exp_map_cells[mkey].avg_ploss, abs=1e-4)
                assert got_map_cells[mkey].error_pct == pytest.approx(exp_map_cells[mkey].error_pct, abs=0.01)
            assert edge_str >= edge_ts.replace(second=0).strftime("%Y-%m-%d %H:%M:%S")

        # map_only stitches via map_v2 without running heatmap_v2.
        _clear_caches()
        client.calls.clear()
        raw_map = network_health(
            _svc(client),
            _req(3600, sections=["map_buckets"]),
            start_iso,
            end_iso,
            v2_plan=hs_network._NetworkV2Plan("unavailable"),
        )
        _clear_caches()
        client.calls.clear()
        stitched_map = network_health(_svc(client), _req(3600, sections=["map_buckets"]), start_iso, end_iso)
        assert not client.matching("/* hs_network:heatmap_v2 */")
        assert any("UNION ALL" in s for s in client.matching("/* hs_network:map_v2 */"))
        assert sum(c.reqs for b in stitched_map.map_buckets for c in b.cities) == sum(
            c.reqs for b in raw_map.map_buckets for c in b.cities
        )

        # Filters and genuinely sub-minute effective bucket_seconds stay strictly on raw fallback.
        short_start_iso = (end_dt - timedelta(hours=1)).isoformat()
        for bad_req, s_iso in (
            (_req(3600, filters={"country": {"mode": "include", "values": ["US"]}}), start_iso),
            (_req(30), short_start_iso),
        ):
            _clear_caches()
            client.calls.clear()
            network_health(_svc(client), bad_req, s_iso, end_iso)
            assert not client.matching("/* hs_network:heatmap_v2 */")
            assert not client.matching("/* hs_network:map_v2 */")
            assert not client.matching("/* hs_network:map_metro_v2 */")

        # On 29d+30s, bs=30 clamps to 300s (a multiple of 60) and stays eligible for rollup.
        _clear_caches()
        client.calls.clear()
        clamped_res = network_health(_svc(client), _req(30), start_iso, end_iso)
        assert clamped_res.summary is not None
        assert client.matching("/* hs_network:heatmap_v2 */")


@pytest.mark.parametrize("table_name", ["request_facts", "request_facts_v2"])
def test_network_health_raw_fallback_drops_redundant_rtt_where_on_v2_only(
    monkeypatch: pytest.MonkeyPatch, table_name: str
) -> None:
    _clear_caches()
    monkeypatch.setattr(hs_network, "request_facts_read_table", lambda: table_name)
    start_s, end_s = "2026-12-25T10:00:00Z", "2026-12-25T11:00:00Z"

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* network:v2_coverage */" in sql:
            return [{"dim_legacy": 10, "summary_rows": 0, "uncovered_minutes": 0, "legacy_uncovered_minutes": 0}]
        if "FROM request_aggregates" in sql:
            return []
        return []

    client = FakeRealCHClient(_handler)
    is_v2 = table_name == "request_facts_v2"
    # map_asn="all" exercises combine_metro_in_map map_sql + speed_sql + h_sql.
    network_health(
        _svc(client),
        NetworkHealthRequest(start_time=start_s, end_time=end_s, bucket_seconds=60),
        start_s,
        end_s,
    )
    map_comb = next(s for s, *_ in client.calls if "AS lat" in s and "GROUP BY GROUPING SETS" in s)
    speed_sql = next(s for s, *_ in client.calls if "GROUP BY asn, c_speed" in s)
    h_sql = next(s for s, *_ in client.calls if "ARRAY JOIN [toUInt8(0), toUInt8(1)] AS _iw" in s)
    if is_v2:
        assert "`_cf_tcp_rtt` > 0" in map_comb and "WHERE _rtt > 0" not in map_comb
        assert "`_cf_tcp_rtt` > 0" in speed_sql and "AND toFloat64(`_cf_tcp_rtt`) > 0" not in speed_sql
        assert "`_cf_tcp_rtt` > 0" in h_sql and "WHERE _rtt > 0" not in h_sql
    else:
        assert "WHERE _rtt > 0" in map_comb
        assert "AND toFloat64OrNull(custom_fields['tcp_rtt']) > 0" in speed_sql
        assert "WHERE _rtt > 0" in h_sql

    # map_asn!="all" exercises separate map_sql + metro_sql.
    _clear_caches()
    client.calls.clear()
    network_health(
        _svc(client),
        NetworkHealthRequest(start_time=start_s, end_time=end_s, bucket_seconds=60, map_asn="13335"),
        start_s,
        end_s,
    )
    map_sep = next(s for s, *_ in client.calls if "AS lat" in s and "LIMIT 100 BY bucket_ts" in s)
    metro_sql = next(s for s, *_ in client.calls if "AS total_reqs" in s)
    if is_v2:
        assert "`_cf_tcp_rtt` > 0" in map_sep and "WHERE _rtt > 0" not in map_sep
        assert "`_cf_tcp_rtt` > 0" in metro_sql and "_rtt > 0 AND" not in metro_sql
    else:
        assert "WHERE _rtt > 0" in map_sep
        assert "WHERE _rtt > 0 AND" in metro_sql


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_network_health_h_sql_skips_unused_merges_on_whole_rollup_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from concurrent.futures import Future

    from chdb.session import Session

    _clear_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_dt = datetime(2026, 9, 14, 0, 0, tzinfo=UTC)
    end_dt = datetime(2026, 9, 14, 2, 0, tzinfo=UTC)
    start_s, end_s = start_dt.isoformat(), end_dt.isoformat()
    events = [
        {
            **_event(
                "hs-1",
                start_dt + timedelta(minutes=10),
                asn="7922",
                status=200,
                cache="HIT",
                tcp_rtt=20_000.0,
                resp_bytes=2000,
            ),
            "c_speed": "fast",
            "ploss": 0.01,
        },
        {
            **_event(
                "hs-2",
                start_dt + timedelta(minutes=20),
                asn="7922",
                status=503,
                cache="MISS",
                tcp_rtt=80_000.0,
                resp_bytes=1000,
            ),
            "c_speed": "slow",
            "ploss": 0.05,
        },
        {
            **_event(
                "hs-3",
                start_dt + timedelta(hours=1, minutes=10),
                asn="7922",
                status=200,
                cache="HIT",
                tcp_rtt=50_000.0,
                resp_bytes=2500,
            ),
            "c_speed": "medium",
            "ploss": 0.03,
        },
    ]

    with Session() as db:
        _seed_db(db, events, dim_rows=[], batch_ids=(_BID_1,))
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        client = _ChdbClient(db)
        top_fut: Future[list[int] | None] = Future()
        top_fut.set_result([7922])
        network_health(
            _svc(client),
            NetworkHealthRequest(start_time=start_s, end_time=end_s, bucket_seconds=3600, top_n=10),
            start_s,
            end_s,
            top_asn_fut=top_fut,
            v2_plan=hs_network._NetworkV2Plan("unavailable"),
            window_rows_fn=lambda: 3.0,
        )
        new_sql, new_params = next((s, p) for s, p in client.calls if "ARRAY JOIN [toUInt8(0), toUInt8(1)] AS _iw" in s)
        new_rows = client.execute(new_sql, new_params)
        gs_sql = (
            new_sql.replace(
                "SELECT _iw AS is_whole, asn, _bkt AS bucket_ts,",
                "SELECT grouping(bucket_ts) AS is_whole, asn, bucket_ts,",
            )
            .replace("quantileTDigestMergeIf(0.5)(tp_st, _iw = 0)", "quantileTDigestMerge(0.5)(tp_st)")
            .replace("quantileTDigestMergeIf(0.5)(rcong_st, _iw = 0)", "quantileTDigestMerge(0.5)(rcong_st)")
            .replace("quantileTDigestMergeIf(0.5)(rvar_st, _iw = 0)", "quantileTDigestMerge(0.5)(rvar_st)")
            .replace("sumMapIf(speed_map_st.1, speed_map_st.2, _iw = 0)", "sumMap(speed_map_st.1, speed_map_st.2)")
            .replace(
                "ARRAY JOIN [toUInt8(0), toUInt8(1)] AS _iw "
                "GROUP BY _iw, asn, if(_iw = 1, toInt64(0), toInt64(bucket_ts)) AS _bkt ",
                "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn)) ",
            )
        )
        gs_rows = client.execute(gs_sql, new_params)

    assert len(new_rows) == len(gs_rows) == 3
    whole_new = next(r for r in new_rows if int(r["is_whole"]) == 1)
    whole_gs = next(r for r in gs_rows if int(r["is_whole"]) == 1)
    assert whole_new["throughput_bps"] is None
    assert whole_new["rtt_congestion_us"] is None
    assert whole_new["rtt_jitter_us"] is None
    assert whole_new["speed_map"] == [[], []]
    assert whole_new["reqs"] == whole_gs["reqs"] == 3
    assert whole_new["rtt_quants"] == pytest.approx(whole_gs["rtt_quants"])
    assert whole_new["avg_ploss"] == pytest.approx(whole_gs["avg_ploss"])
    assert whole_new["error_pct"] == pytest.approx(whole_gs["error_pct"])
    for nr, gr in zip(
        sorted((r for r in new_rows if int(r["is_whole"]) == 0), key=lambda r: int(r["bucket_ts"])),
        sorted((r for r in gs_rows if int(r["is_whole"]) == 0), key=lambda r: int(r["bucket_ts"])),
        strict=True,
    ):
        assert nr == gr
