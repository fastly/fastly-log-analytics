from __future__ import annotations

import re
from concurrent.futures import Future
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.high_scale import dashboard as hs_dashboard
from backend.high_scale import network as hs_network
from backend.high_scale.insights.sql_queries import (
    DETECTIONS,
    INSIGHTS_BASELINE_MAX_ROWS,
    _base_sql,
    _pk_range_windows,
    build_baseline_sample_plan,
    build_pk_time_sample_clause,
    crawler_disparity_bots_sql,
    crawler_disparity_referrals_sql,
    crawler_disparity_site_total_sql,
    density_pk_range_windows,
    format_sample_weight_scale,
)
from backend.high_scale.network import (
    _hs_estimated_window_rows,
    _network_row_count_stride,
    _network_sample_stride,
    _network_time_sample_clause,
    get_transport_metrics,
)
from backend.repositories.utils.response_cache import client_cache_token
from tests.high_scale._ch_test_helpers import FakeRealCHClient, clear_network_caches, make_ch_test_service

pytestmark = pytest.mark.no_postgres

_RANGE_RE = re.compile(
    r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)"
)


def _parse_windows(clause: str) -> list[tuple[int, int]]:
    return [(int(a), int(b)) for a, b in _RANGE_RE.findall(clause)]


def test_network_sample_stride_20d_and_30d_use_1000_keeping_14d_at_500() -> None:
    assert _network_sample_stride(1_209_600) == 500
    assert _network_sample_stride(1_727_999) == 500
    assert _network_sample_stride(1_728_000) == 1000
    assert _network_sample_stride(2_592_000) == 1000


def test_network_time_sample_clause_restores_modulo_for_dense_buckets_and_caps_pk_windows() -> None:
    end = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    start_30d = end - timedelta(days=30)

    dense_24h = _network_time_sample_clause(20, bucket_seconds=300, start=start_24h, end=end)
    assert dense_24h == " AND line_ordinal % 20 = 0"

    dense_30d = _network_time_sample_clause(1000, bucket_seconds=3600, start=start_30d, end=end)
    assert "toStartOfInterval(event_timestamp, INTERVAL 18 SECOND) IN (" in dense_30d
    assert dense_30d.endswith(" AND line_ordinal % 5 = 0")

    sparse_24h = _network_time_sample_clause(20, bucket_seconds=3600, start=start_24h, end=end)
    sparse_windows = _parse_windows(sparse_24h)
    assert 1 <= len(sparse_windows) <= 24
    assert "toDateTime(" in sparse_24h
    assert "line_ordinal" not in sparse_24h

    sparse_12 = _network_time_sample_clause(20, bucket_seconds=7200, start=start_24h, end=end)
    assert len(_parse_windows(sparse_12)) <= 12

    for span_days, stride in ((1, 20), (7, 100), (14, 500), (30, 1000)):
        start = end - timedelta(days=span_days)
        clause = _network_time_sample_clause(stride, start=start, end=end)
        windows = _parse_windows(clause)
        assert 1 <= len(windows) <= 16
        assert clause.count(" OR ") <= 15
        assert "line_ordinal" not in clause
        assert "intDiv" not in clause
        assert all(b - a >= 120 for a, b in windows)
        expected_sampled = (span_days * 86400) // stride
        assert abs(sum(b - a for a, b in windows) - expected_sampled) <= len(windows)


def test_pk_range_windows_capped_at_16_and_insights_combined_under_22() -> None:
    end = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    end_ts = int(end.timestamp())

    for span_days, stride in ((7, 8), (14, 8), (30, 8)):
        span_s = span_days * 86400
        start_ts = end_ts - span_s
        windows = _pk_range_windows(start_ts, end_ts, stride)
        assert 1 <= len(windows) <= 16
        assert all(start_ts <= a < b <= end_ts for a, b in windows)
        assert all(windows[i][1] <= windows[i + 1][0] for i in range(len(windows) - 1))
        total_s = sum(b - a for a, b in windows)
        expected_s = span_s // stride
        assert abs(total_s - expected_s) <= len(windows)

    w_start = end - timedelta(hours=24)
    b_start = end - timedelta(days=14)
    clause = build_pk_time_sample_clause(
        b_stride=8,
        w_stride=4,
        baseline_start=b_start,
        window_start=w_start,
        window_end=end,
    )
    windows = _parse_windows(clause)
    assert len(windows) <= 22
    assert clause.count(" OR ") <= 21


def _seed_header_cache(
    client: Any,
    service_id: str,
    *,
    total_rows: int,
    earliest: datetime,
    latest: datetime,
) -> None:
    hs_dashboard._header_metrics_cache.set(
        (service_id, client_cache_token(client)),
        {
            "request": {
                "total_rows": total_rows,
                "earliest_log_at": earliest.isoformat(),
                "latest_log_at": latest.isoformat(),
            }
        },
    )


def _transport_row(
    *,
    total_reqs: int,
    total_bytes: int,
    proto_map: dict[str, int],
    pop_reqs_map: dict[str, int],
) -> list[dict[str, Any]]:
    return [
        {
            "total_reqs": total_reqs,
            "total_bytes": total_bytes,
            "rtt_quants": [10_000.0, 20_000.0, 30_000.0, 40_000.0],
            "avg_retrans": 0.5,
            "avg_ploss_pct": 1.25,
            "avg_del_rate_mbps": 16.0,
            "proto_map": proto_map,
            "pop_reqs_map": pop_reqs_map,
            "pop_hits_map": {k: v // 2 for k, v in pop_reqs_map.items()},
            "pop_cacheable_map": pop_reqs_map,
            "pop_bytes_map": {k: v * 100 for k, v in pop_reqs_map.items()},
        }
    ]


def test_network_row_count_stride_tiers() -> None:
    assert _network_row_count_stride(0) == 1
    assert _network_row_count_stride(1_500_000) == 1
    assert _network_row_count_stride(1_500_001) == 5
    assert _network_row_count_stride(7_500_000) == 5
    assert _network_row_count_stride(7_500_001) == 10
    assert _network_row_count_stride(15_000_000) == 10
    assert _network_row_count_stride(21_000_000) == 20
    assert _network_row_count_stride(30_000_000) == 20
    assert _network_row_count_stride(30_000_001) == 50
    assert _network_row_count_stride(75_000_000) == 50
    assert _network_row_count_stride(75_000_001) == 100
    assert _network_row_count_stride(150_000_000) == 100
    assert _network_row_count_stride(150_000_001) == 500
    assert _network_row_count_stride(750_000_000) == 500
    assert _network_row_count_stride(750_000_001) == 1000
    assert _network_row_count_stride(5_000_000_000) == 1000


def test_transport_row_count_sampling_exact_under_threshold_and_sampled_at_21m(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_network_caches()
    hs_network._pop_fact_cache.clear()
    hs_dashboard._header_metrics_cache._cache.clear()
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr(
        "backend.config.active_log_field_ids",
        lambda _cfg: ["tcp_rtt", "retrans", "ploss", "delivery_rate", "transport", "proto"],
    )
    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_1h = end - timedelta(hours=1)
    start_24h = end - timedelta(hours=24)

    try:
        # (a) <= 1.5M estimated rows in 1h stays exact (stride=1)
        exact_client = FakeRealCHClient(
            _transport_row(
                total_reqs=1_200_000,
                total_bytes=120_000_000,
                proto_map={"HTTP/2": 1_000_000, "HTTP/3": 200_000},
                pop_reqs_map={"SJC": 700_000, "IAD": 500_000},
            )
        )
        exact_svc = make_ch_test_service(exact_client, "svc-tr-exact-1h", b"secret")
        _seed_header_cache(exact_client, exact_svc.service_id, total_rows=28_800_000, earliest=start_24h, latest=end)
        assert _hs_estimated_window_rows(exact_client, exact_svc.service_id, start_1h, end) == pytest.approx(1_200_000)

        exact_sink: Future[tuple[list[dict[str, Any]], int] | None] = Future()
        exact_res = get_transport_metrics(exact_svc, start_1h.isoformat(), end.isoformat(), pop_fact_sink=exact_sink)
        exact_tr_sql = next(s for s, _, _ in exact_client.calls if "AS proto_map" in s)
        assert not _parse_windows(exact_tr_sql)
        assert exact_res.total_requests == 1_200_000
        assert exact_res.bandwidth_bytes == 120_000_000
        assert exact_res.approx_note is not None and "sampled at" not in exact_res.approx_note
        exact_pop_val = exact_sink.result()
        assert exact_pop_val is not None and exact_pop_val[1] == 1

        # (b) & (d) 21M estimated rows in 1h samples at stride=20 and scales counts/bytes/proto/pop accurately
        dense_client = FakeRealCHClient(
            _transport_row(
                total_reqs=1_050_000,
                total_bytes=105_000_000,
                proto_map={"HTTP/2": 800_000, "HTTP/3": 250_000},
                pop_reqs_map={"SJC": 650_000, "IAD": 400_000},
            )
        )
        dense_svc = make_ch_test_service(dense_client, "svc-tr-dense-1h", b"secret")
        # 504M rows across 24h => 21M estimated rows in 1h
        _seed_header_cache(dense_client, dense_svc.service_id, total_rows=504_000_000, earliest=start_24h, latest=end)
        assert _hs_estimated_window_rows(dense_client, dense_svc.service_id, start_1h, end) == pytest.approx(21_000_000)

        dense_sink: Future[tuple[list[dict[str, Any]], int] | None] = Future()
        dense_res = get_transport_metrics(dense_svc, start_1h.isoformat(), end.isoformat(), pop_fact_sink=dense_sink)
        dense_tr_sql = next(s for s, _, _ in dense_client.calls if "AS proto_map" in s)
        dense_windows = _parse_windows(dense_tr_sql)
        assert dense_windows
        assert sum(b - a for a, b in dense_windows) == 180
        assert dense_res.approx is True
        assert dense_res.approx_note is not None and "sampled at 1/20" in dense_res.approx_note
        assert dense_res.total_requests == 21_000_000
        assert dense_res.bandwidth_bytes == 2_100_000_000
        assert dense_res.retrans_rate_pct == 0.5
        assert dense_res.packet_loss_pct == 1.25
        assert dense_res.delivery_rate_mbps == 16.0
        assert dense_res.tcp_rtt_p50_ms == 10.0
        proto_counts = {p.protocol: p.requests for p in dense_res.protocol_distribution}
        assert proto_counts == {"HTTP/2": 16_000_000, "HTTP/3": 5_000_000}
        dense_pop_val = dense_sink.result()
        assert dense_pop_val is not None
        pop_rows, pop_stride = dense_pop_val
        assert pop_stride == 20
        assert {r["pop"]: r["requests"] for r in pop_rows} == {"SJC": 650_000, "IAD": 400_000}
        assert {r["pop"]: r["requests"] * pop_stride for r in pop_rows} == {"SJC": 13_000_000, "IAD": 8_000_000}

        # (c) Missing cache falls back cleanly to span stride (1 for 1h, 20 for 24h)
        miss_1h_client = FakeRealCHClient(
            _transport_row(
                total_reqs=500,
                total_bytes=50_000,
                proto_map={"HTTP/2": 500},
                pop_reqs_map={"SJC": 500},
            )
        )
        miss_1h_svc = make_ch_test_service(miss_1h_client, "svc-tr-miss-1h", b"secret")
        assert _hs_estimated_window_rows(miss_1h_client, miss_1h_svc.service_id, start_1h, end) is None
        miss_1h_res = get_transport_metrics(miss_1h_svc, start_1h.isoformat(), end.isoformat())
        assert not _parse_windows(next(s for s, _, _ in miss_1h_client.calls if "AS proto_map" in s))
        assert miss_1h_res.total_requests == 500

        miss_24h_client = FakeRealCHClient(
            _transport_row(
                total_reqs=500,
                total_bytes=50_000,
                proto_map={"HTTP/2": 500},
                pop_reqs_map={"SJC": 500},
            )
        )
        miss_24h_svc = make_ch_test_service(miss_24h_client, "svc-tr-miss-24h", b"secret")
        miss_24h_res = get_transport_metrics(miss_24h_svc, start_24h.isoformat(), end.isoformat())
        assert _parse_windows(next(s for s, _, _ in miss_24h_client.calls if "AS proto_map" in s))
        assert miss_24h_res.total_requests == 10_000
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()
        hs_network._pop_fact_cache.clear()
        clear_network_caches()


def test_hs_estimated_window_rows_short_window_no_86400_floor() -> None:
    hs_dashboard._header_metrics_cache._cache.clear()
    try:
        end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
        start_10m = end - timedelta(seconds=600)
        start_1m = end - timedelta(seconds=60)
        client = FakeRealCHClient([])
        svc = make_ch_test_service(client, "svc-est-short", b"secret")
        _seed_header_cache(client, svc.service_id, total_rows=5_000_000, earliest=start_10m, latest=end)
        assert _hs_estimated_window_rows(client, svc.service_id, start_10m, end) == pytest.approx(5_000_000)
        assert _hs_estimated_window_rows(client, svc.service_id, start_1m, end) == pytest.approx(500_000)

        zero_client = FakeRealCHClient([])
        zero_svc = make_ch_test_service(zero_client, "svc-est-zero", b"secret")
        _seed_header_cache(zero_client, zero_svc.service_id, total_rows=5_000_000, earliest=end, latest=end)
        assert _hs_estimated_window_rows(zero_client, zero_svc.service_id, start_1m, end) == pytest.approx(5_000_000)
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()


def test_network_row_count_sampling_applies_to_health_map_and_quality_region() -> None:
    from backend.models.analytics import NetworkHealthRequest, NetworkQualityRequest

    clear_network_caches()
    hs_dashboard._header_metrics_cache._cache.clear()
    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_10m = end - timedelta(seconds=600)
    start_10s = end - timedelta(seconds=10)
    b0 = int(start_10m.timestamp())

    try:
        # 21M rows in 10m => stride 20 for health (heatmap + map) and quality.region
        def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
            if "AS throughput_bps" in sql:
                return [
                    {
                        "is_whole": 0,
                        "asn": 7922,
                        "bucket_ts": b0,
                        "reqs": 100,
                        "throughput_bps": 1_000_000.0,
                        "rtt_avg_us": 20_000.0,
                        "rtt_quants": [10_000.0, 20_000.0, 30_000.0, 40_000.0],
                        "rtt_baseline_us": 10_000.0,
                        "rtt_congestion_us": 10_000.0,
                        "avg_ploss": 0.0,
                        "rtt_jitter_us": 500.0,
                        "error_pct": 0.0,
                        "speed_map": {"broadband": 100},
                    }
                ]
            if "AS lat" in sql and "AS rtt_quants" in sql:
                return [
                    {
                        "is_metro": 0,
                        "country": "US",
                        "city": "San Jose",
                        "region": "CA",
                        "metro": "",
                        "bucket_ts": b0,
                        "lat": "37.33",
                        "lon": "-121.89",
                        "rtt_quants": [10_000.0, 20_000.0],
                        "avg_ploss": 0.0,
                        "error_pct": 0.0,
                        "reqs": 50,
                    }
                ]
            if "FROM network_minute_dimensions" in sql:
                return [
                    {"dimension": "country", "label": "US", "rtt_ms": 20.0, "reqs": 1000},
                    {"dimension": "asn", "label": "7922", "rtt_ms": 20.0, "reqs": 1000},
                ]
            if "'region' AS dimension" in sql:
                return [{"dimension": "region", "label": "CA", "rtt_ms": 18.0, "reqs": 2000}]
            return []

        client = FakeRealCHClient(_handler)
        svc = make_ch_test_service(client, "svc-net-dense-10m", b"secret")
        _seed_header_cache(client, svc.service_id, total_rows=21_000_000, earliest=start_10m, latest=end)
        shared: Future[list[int] | None] = Future()
        shared.set_result([7922])
        h_resp = hs_network.network_health(
            svc,
            NetworkHealthRequest(bucket_seconds=300, top_n=10, sections=["health"]),
            start_10m.isoformat(),
            end.isoformat(),
            top_asn_fut=shared,
        )
        heatmap_sql = next(sql for sql, _, _ in client.calls if "AS throughput_bps" in sql)
        map_sql = next(sql for sql, _, _ in client.calls if "AS lat" in sql and "AS rtt_quants" in sql)
        assert _parse_windows(heatmap_sql)
        assert _parse_windows(map_sql)
        assert h_resp.approx is True
        assert h_resp.approx_note is not None and "sampled at 1/20" in h_resp.approx_note
        assert h_resp.heatmap[0].total_reqs == 2000
        assert h_resp.map_buckets[0].cities[0].reqs == 1000

        q_resp = hs_network.network_quality(svc, NetworkQualityRequest(), start_10m.isoformat(), end.isoformat())
        region_sql = next(sql for sql, _, _ in client.calls if "'region' AS dimension" in sql)
        assert _parse_windows(region_sql)
        assert "toUInt64(count() * 20) AS reqs" in region_sql
        assert q_resp.by_region[0].reqs == 2000

        # Under _HS_EXACT_MAX_ROWS stays exact (no sampling clause, no scaling)
        exact_client = FakeRealCHClient(_handler)
        exact_svc = make_ch_test_service(exact_client, "svc-net-exact-10m", b"secret")
        _seed_header_cache(exact_client, exact_svc.service_id, total_rows=1_200_000, earliest=start_10m, latest=end)
        shared_exact: Future[list[int] | None] = Future()
        shared_exact.set_result([7922])
        h_exact = hs_network.network_health(
            exact_svc,
            NetworkHealthRequest(bucket_seconds=300, top_n=10, sections=["health"]),
            start_10m.isoformat(),
            end.isoformat(),
            top_asn_fut=shared_exact,
        )
        assert not _parse_windows(next(sql for sql, _, _ in exact_client.calls if "AS throughput_bps" in sql))
        assert h_exact.heatmap[0].total_reqs == 100
        hs_network.network_quality(exact_svc, NetworkQualityRequest(), start_10m.isoformat(), end.isoformat())
        exact_region_sql = next(sql for sql, _, _ in exact_client.calls if "'region' AS dimension" in sql)
        assert not _parse_windows(exact_region_sql)
        assert "toUInt64(count() * 1) AS reqs" in exact_region_sql

        # span_s <= stride produces no sampling clause so scale_factor must stay 1 (never over-scale)
        tiny_client = FakeRealCHClient(_handler)
        tiny_svc = make_ch_test_service(tiny_client, "svc-net-tiny-10s", b"secret")
        _seed_header_cache(tiny_client, tiny_svc.service_id, total_rows=21_000_000, earliest=start_10s, latest=end)
        shared_tiny: Future[list[int] | None] = Future()
        shared_tiny.set_result([7922])
        h_tiny = hs_network.network_health(
            tiny_svc,
            NetworkHealthRequest(bucket_seconds=300, top_n=10, sections=["health"]),
            start_10s.isoformat(),
            end.isoformat(),
            top_asn_fut=shared_tiny,
        )
        assert not _parse_windows(next(sql for sql, _, _ in tiny_client.calls if "AS throughput_bps" in sql))
        assert h_tiny.heatmap[0].total_reqs == 100
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()
        clear_network_caches()


def test_network_quality_splits_rollup_and_region_and_resolves_top_asn_sink_immediately() -> None:
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from backend.models.analytics import NetworkQualityRequest

    clear_network_caches()
    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start = end - timedelta(hours=6)

    # 1. top_asn_sink resolves before region_bars completes
    allow_region = threading.Event()
    top_asn_sink: Future[list[int] | None] = Future()

    def _blocking_region_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "FROM network_minute_dimensions" in sql:
            assert "request_facts" not in sql
            return [
                {"dimension": "country", "label": "US", "rtt_ms": 20.0, "reqs": 100},
                {"dimension": "asn", "label": "7922", "rtt_ms": 20.0, "reqs": 100},
                {"dimension": "pop", "label": "SJC", "rtt_ms": 18.0, "reqs": 100},
            ]
        if "'region' AS dimension" in sql:
            assert allow_region.wait(timeout=3.0), "region should be unblocked after top_asn_sink resolves"
            return [{"dimension": "region", "label": "CA", "rtt_ms": 19.0, "reqs": 50}]
        return [{"rtt_ms": 10.0, "ttfb_ms": 20.0, "cache_state": "HIT"}] * 60

    svc = make_ch_test_service(FakeRealCHClient(_blocking_region_handler), "svc-q-split", b"secret")
    with ThreadPoolExecutor(max_workers=1) as pool:
        fut = pool.submit(
            hs_network.network_quality,
            svc,
            NetworkQualityRequest(),
            start.isoformat(),
            end.isoformat(),
            top_asn_sink=top_asn_sink,
        )
        assert top_asn_sink.result(timeout=1.0) == [7922]
        allow_region.set()
        resp = fut.result(timeout=3.0)
    assert [r.value for r in resp.by_asn] == ["7922"]
    assert [r.value for r in resp.by_region] == ["CA"]

    # 2. rollup error resolves top_asn_sink to None immediately
    err_sink: Future[list[int] | None] = Future()

    def _err_rollup_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "FROM network_minute_dimensions" in sql:
            raise RuntimeError("rollup boom")
        return []

    err_svc = make_ch_test_service(FakeRealCHClient(_err_rollup_handler), "svc-q-split-err", b"secret")
    with pytest.raises(RuntimeError, match="rollup boom"):
        hs_network.network_quality(
            err_svc, NetworkQualityRequest(), start.isoformat(), end.isoformat(), top_asn_sink=err_sink
        )
    assert err_sink.done() and err_sink.result() is None

    # 3. empty rollup resolves top_asn_sink to None immediately
    empty_sink: Future[list[int] | None] = Future()
    empty_svc = make_ch_test_service(FakeRealCHClient([]), "svc-q-split-empty", b"secret")
    hs_network.network_quality(
        empty_svc, NetworkQualityRequest(), start.isoformat(), end.isoformat(), top_asn_sink=empty_sink
    )
    assert empty_sink.done() and empty_sink.result() is None


def test_network_quality_scatter_uses_pk_time_slices_not_line_ordinal() -> None:
    from backend.models.analytics import NetworkQualityRequest

    clear_network_caches()
    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS ttfb_ms" in sql:
            return [{"rtt_ms": 10.0, "ttfb_ms": 20.0, "cache_state": "HIT"}] * 60
        return []

    c1 = FakeRealCHClient(_handler)
    s1 = make_ch_test_service(c1, "svc-scatter-pk", b"secret")
    hs_network.network_quality(s1, NetworkQualityRequest(), start_24h.isoformat(), end.isoformat())
    sc1 = next(sql for sql, _, _ in c1.calls if "AS ttfb_ms" in sql)
    assert "line_ordinal" not in sc1
    assert "UNION ALL" not in sc1
    assert "LIMIT 125 BY _sl" in sc1
    assert sc1.endswith("LIMIT 2000")
    windows = _parse_windows(sc1.split("PREWHERE", 1)[1])
    assert windows == _parse_windows(sc1.split("PREWHERE", 1)[0])
    assert 2 <= len(windows) <= 16
    assert all(windows[i][1] <= windows[i + 1][0] for i in range(len(windows) - 1))

    # Deterministic across calls
    clear_network_caches()
    c2 = FakeRealCHClient(_handler)
    s2 = make_ch_test_service(c2, "svc-scatter-pk", b"secret")
    hs_network.network_quality(s2, NetworkQualityRequest(), start_24h.isoformat(), end.isoformat())
    sc2 = next(sql for sql, _, _ in c2.calls if "AS ttfb_ms" in sql)
    assert sc1 == sc2

    # Fallback when fewer than 50 rows returned
    clear_network_caches()
    c3 = FakeRealCHClient(
        lambda sql, _p: [{"rtt_ms": 10.0, "ttfb_ms": 20.0, "cache_state": "HIT"}] * 10 if "AS ttfb_ms" in sql else []
    )
    s3 = make_ch_test_service(c3, "svc-scatter-fb", b"secret")
    hs_network.network_quality(s3, NetworkQualityRequest(), start_24h.isoformat(), end.isoformat())
    sc_fb = [sql for sql, _, _ in c3.calls if "AS ttfb_ms" in sql]
    assert len(sc_fb) == 2
    assert "line_ordinal" not in sc_fb[0] and "line_ordinal" not in sc_fb[1]
    assert "LIMIT 125 BY _sl" in sc_fb[0] and "BY _sl" not in sc_fb[1]
    assert "LIMIT 2000" in sc_fb[1]


def test_hs_estimated_window_rows_queries_aggregates_for_dense_short_window() -> None:
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from backend.core.clickhouse.constants import request_aggregates_read_table

    hs_network._window_rows_cache.clear()
    hs_dashboard._header_metrics_cache._cache.clear()
    end = datetime(2026, 12, 20, 12, 5, 10, tzinfo=UTC)
    start_5m = datetime(2026, 12, 20, 12, 0, 15, tzinfo=UTC)
    ten_days_ago = end - timedelta(days=10)
    gate = threading.Event()
    calls_lock = threading.Lock()
    query_count = 0

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        nonlocal query_count
        if "/* hs_network:window_rows */" in sql:
            with calls_lock:
                query_count += 1
            gate.wait(timeout=1.0)
            return [{"total_rows": "7000000"}]
        return []

    try:
        client = FakeRealCHClient(_handler)
        svc = make_ch_test_service(client, "svc-dense-win", b"secret")
        _seed_header_cache(client, svc.service_id, total_rows=100_000_000, earliest=ten_days_ago, latest=end)

        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = [
                pool.submit(
                    lambda: _hs_estimated_window_rows(client, svc.service_id, start_5m, end, query_aggregates=True)
                )
                for _ in range(4)
            ]
            gate.set()
            results = [f.result(timeout=2.0) for f in futs]

        assert results == [7_000_000.0] * 4
        assert query_count == 1
        win_sql, win_params, _ = client.calls[0]
        assert f"FROM {request_aggregates_read_table()}" in win_sql
        assert "dimension='cache'" in win_sql
        assert "service_id={service_id:String}" in win_sql
        assert "publication_state='visible'" in win_sql
        assert "bucket_start >= {start:DateTime64(3)}" in win_sql
        assert "bucket_start < {end:DateTime64(3)}" in win_sql
        assert win_params["service_id"] == svc.service_id
        assert win_params["start"] == datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC)
        assert win_params["end"] == datetime(2026, 12, 20, 12, 6, 0, tzinfo=UTC)
        assert hs_network._hs_effective_network_stride(client, svc.service_id, start_5m, end) == 5

        # Different sub-minute bounds rounding to the same [12:00, 12:06) range hit the cache
        est_cached = _hs_estimated_window_rows(
            client,
            svc.service_id,
            datetime(2026, 12, 20, 12, 0, 45, tzinfo=UTC),
            datetime(2026, 12, 20, 12, 5, 59, tzinfo=UTC),
            query_aggregates=True,
        )
        assert est_cached == 7_000_000.0
        assert len(client.calls) == 1

        # Invalidation clears _window_rows_cache so the next call re-queries
        hs_network._invalidate_network_caches(svc.service_id)
        assert _hs_estimated_window_rows(client, svc.service_id, start_5m, end, query_aggregates=True) == 7_000_000.0
        assert len(client.calls) == 2

        # Default query_aggregates=False keeps pure cache heuristic without hitting ClickHouse
        default_client = FakeRealCHClient(lambda _s, _p: [{"total_rows": 99_000_000}])
        _seed_header_cache(
            default_client, "svc-default-heuristic", total_rows=100_000_000, earliest=ten_days_ago, latest=end
        )
        assert _hs_estimated_window_rows(default_client, "svc-default-heuristic", start_5m, end) == pytest.approx(
            100_000_000 * ((end - start_5m).total_seconds() / (end - ten_days_ago).total_seconds())
        )
        assert default_client.calls == []
    finally:
        gate.set()
        hs_network._window_rows_cache.clear()
        hs_dashboard._header_metrics_cache._cache.clear()


def test_hs_estimated_window_rows_keeps_small_window_exact_and_falls_back() -> None:
    hs_network._window_rows_cache.clear()
    hs_dashboard._header_metrics_cache._cache.clear()
    end = datetime(2026, 12, 20, 12, 5, 0, tzinfo=UTC)
    start_5m = end - timedelta(minutes=5)
    ten_days_ago = end - timedelta(days=10)

    class _NonRealClient:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def execute(self, sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            self.calls.append(sql)
            return [{"total_rows": 99_000_000}]

    try:
        # Small window <= _HS_EXACT_MAX_ROWS stays exact (stride == 1)
        small_client = FakeRealCHClient(lambda _s, _p: [{"total_rows": 1_500_000}])
        assert (
            _hs_estimated_window_rows(small_client, "svc-small-win", start_5m, end, query_aggregates=True)
            == 1_500_000.0
        )
        assert hs_network._hs_effective_network_stride(small_client, "svc-small-win", start_5m, end) == 1

        # Explicit 0 row count is respected and cached instead of falling back to multi-day heuristic
        zero_client = FakeRealCHClient(lambda _s, _p: [{"total_rows": 0}])
        _seed_header_cache(zero_client, "svc-zero-win", total_rows=100_000_000, earliest=ten_days_ago, latest=end)
        assert _hs_estimated_window_rows(zero_client, "svc-zero-win", start_5m, end, query_aggregates=True) == 0.0
        assert _hs_estimated_window_rows(zero_client, "svc-zero-win", start_5m, end, query_aggregates=True) == 0.0
        assert len(zero_client.calls) == 1

        # Query error falls back to _header_metrics_cache and is not cached
        fail_state = {"boom": True}

        def _flaky_handler(_s: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
            if fail_state["boom"]:
                raise RuntimeError("rollup timeout")
            return [{"total_rows": 8_000_000}]

        flaky_client = FakeRealCHClient(_flaky_handler)
        _seed_header_cache(flaky_client, "svc-flaky-win", total_rows=100_000_000, earliest=ten_days_ago, latest=end)
        fallback_est = _hs_estimated_window_rows(flaky_client, "svc-flaky-win", start_5m, end, query_aggregates=True)
        assert fallback_est == pytest.approx(100_000_000 * (300 / 864_000))
        fail_state["boom"] = False
        assert (
            _hs_estimated_window_rows(flaky_client, "svc-flaky-win", start_5m, end, query_aggregates=True)
            == 8_000_000.0
        )
        assert len(flaky_client.calls) == 2

        # Empty/null rows fall back cleanly to _header_metrics_cache and negative-cache to prevent fan-out storms
        for label, bad_rows in (("empty", []), ("null", [{"total_rows": None}])):
            bad_client = FakeRealCHClient(lambda _s, _p, r=bad_rows: r)
            sid = f"svc-bad-{label}"
            _seed_header_cache(bad_client, sid, total_rows=100_000_000, earliest=ten_days_ago, latest=end)
            assert _hs_estimated_window_rows(bad_client, sid, start_5m, end, query_aggregates=True) == pytest.approx(
                100_000_000 * (300 / 864_000)
            )
            assert _hs_estimated_window_rows(bad_client, sid, start_5m, end, query_aggregates=True) == pytest.approx(
                100_000_000 * (300 / 864_000)
            )
            assert len(bad_client.calls) == 1

        # Non-real ClickHouse client never runs the rollup query and uses _header_metrics_cache directly
        non_real = _NonRealClient()
        _seed_header_cache(non_real, "svc-nonreal", total_rows=100_000_000, earliest=ten_days_ago, latest=end)
        assert _hs_estimated_window_rows(
            non_real, "svc-nonreal", start_5m, end, query_aggregates=True
        ) == pytest.approx(100_000_000 * (300 / 864_000))
        assert non_real.calls == []
    finally:
        hs_network._window_rows_cache.clear()
        hs_dashboard._header_metrics_cache._cache.clear()


def test_dense_short_window_inside_multiday_dataset_samples_consistently_across_bundle(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.models.analytics import NetworkBundleRequest

    clear_network_caches()
    hs_network._window_rows_cache.clear()
    hs_network._pop_rollup_cache.clear()
    hs_network._pop_fact_cache.clear()
    hs_dashboard._header_metrics_cache._cache.clear()
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr(
        "backend.config.active_log_field_ids",
        lambda _cfg: ["tcp_rtt", "retrans", "ploss", "delivery_rate", "transport", "proto"],
    )
    monkeypatch.setattr("backend.config.is_edge_only", lambda _cfg: True)
    end = datetime(2026, 12, 20, 12, 5, 0, tzinfo=UTC)
    start_5m = end - timedelta(minutes=5)
    ten_days_ago = end - timedelta(days=10)
    b0 = int(start_5m.timestamp())

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": 7_000_000}]
        if "AS throughput_bps" in sql:
            return [
                {
                    "is_whole": 0,
                    "asn": 7922,
                    "bucket_ts": b0,
                    "reqs": 100,
                    "throughput_bps": 1_000_000.0,
                    "rtt_avg_us": 20_000.0,
                    "rtt_quants": [10_000.0, 20_000.0, 30_000.0, 40_000.0],
                    "rtt_baseline_us": 10_000.0,
                    "rtt_congestion_us": 10_000.0,
                    "avg_ploss": 0.0,
                    "rtt_jitter_us": 500.0,
                    "error_pct": 0.0,
                    "speed_map": {"broadband": 100},
                }
            ]
        if "AS lat" in sql and "AS rtt_quants" in sql:
            return [
                {
                    "is_metro": 0,
                    "country": "US",
                    "city": "San Jose",
                    "region": "CA",
                    "metro": "",
                    "bucket_ts": b0,
                    "lat": "37.33",
                    "lon": "-121.89",
                    "rtt_quants": [10_000.0, 20_000.0],
                    "avg_ploss": 0.0,
                    "error_pct": 0.0,
                    "reqs": 50,
                }
            ]
        if "FROM network_minute_dimensions" in sql:
            return [
                {"dimension": "country", "label": "US", "rtt_ms": 20.0, "reqs": 1000},
                {"dimension": "asn", "label": "7922", "rtt_ms": 20.0, "reqs": 1000},
                {"dimension": "pop", "label": "SJC", "rtt_ms": 18.0, "reqs": 1000, "pop_reqs": 500, "pop_errors": 0},
            ]
        if "'region' AS dimension" in sql:
            return [{"dimension": "region", "label": "CA", "rtt_ms": 18.0, "reqs": 250}]
        if "AS cache_state" in sql:
            return [{"rtt_ms": 15.0, "ttfb_ms": 30.0, "cache_state": "HIT"}] * 60
        if "AS proto_map" in sql:
            return _transport_row(
                total_reqs=100,
                total_bytes=10_000,
                proto_map={"HTTP/2": 100},
                pop_reqs_map={"SJC": 100},
            )
        return []

    try:
        client = FakeRealCHClient(_handler)
        svc = make_ch_test_service(client, "svc-dense-bundle-5m", b"secret")
        _seed_header_cache(client, svc.service_id, total_rows=100_000_000, earliest=ten_days_ago, latest=end)
        resp = hs_network.network_bundle(
            svc,
            NetworkBundleRequest(bucket_seconds=300, top_n=10),
            start_5m.isoformat(),
            end.isoformat(),
        )
        win_calls = [s for s, _, _ in client.calls if "/* hs_network:window_rows */" in s]
        assert len(win_calls) == 1
        hm_sql = next(s for s, _, _ in client.calls if "AS throughput_bps" in s)
        map_sql = next(s for s, _, _ in client.calls if "AS lat" in s and "AS rtt_quants" in s)
        tr_sql = next(s for s, _, _ in client.calls if "AS proto_map" in s)
        reg_sql = next(s for s, _, _ in client.calls if "'region' AS dimension" in s)
        for label, sql in (("heatmap", hm_sql), ("map", map_sql), ("transport", tr_sql), ("region", reg_sql)):
            windows = _parse_windows(sql)
            assert windows and sum(b - a for a, b in windows) == 60, f"{label} did not sample 60/300s"
        assert "toUInt64(count() * 5) AS reqs" in reg_sql
        assert resp.health is not None and resp.health.heatmap[0].total_reqs == 500
        assert resp.health.map_buckets[0].cities[0].reqs == 250
        assert resp.health.approx_note is not None and "sampled at 1/5" in resp.health.approx_note
        assert resp.health.shielding_analysis is not None and resp.health.shielding_analysis.edge_only is True
        assert resp.transport is not None and resp.transport.total_requests == 500
        assert resp.transport.approx_note is not None and "sampled at 1/5" in resp.transport.approx_note
        assert resp.quality is not None and resp.quality.by_region[0].reqs == 250
        assert not any("SELECT count() AS n" in s for s, _, _ in client.calls)
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()
        hs_network._window_rows_cache.clear()
        hs_network._pop_rollup_cache.clear()
        hs_network._pop_fact_cache.clear()
        clear_network_caches()


def test_hs_window_rows_from_aggregates_uses_hourly_rollup_and_shielding_queries_aggregates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json
    from types import SimpleNamespace

    from chdb.session import Session

    hs_network._window_rows_cache.clear()
    hs_network._SHIELD_ACTIVE_CACHE.clear()
    end = datetime(2026, 12, 20, 14, 15, 0, tzinfo=UTC)
    start = datetime(2026, 12, 20, 11, 30, 0, tzinfo=UTC)

    class _ChdbRealClient:
        enable_hourly_rollups = True

        def __init__(self, db: Any) -> None:
            self._db = db
            self.calls: list[tuple[str, dict[str, Any]]] = []
            self._http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            bound = dict(params or {})
            self.calls.append((sql, bound))
            rendered = sql
            for key, val in bound.items():
                if isinstance(val, datetime):
                    lit = f"toDateTime64('{val.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')}', 3, 'UTC')"
                    rendered = rendered.replace(f"{{{key}:DateTime64(3)}}", lit)
                else:
                    rendered = rendered.replace(f"{{{key}:String}}", f"'{val}'")
            raw = str(self._db.query(rendered, "JSONEachRow")).strip()
            return [json.loads(line) for line in raw.splitlines() if line]

    try:
        with Session() as db:
            db.query(
                "CREATE TABLE high_scale_batch_publications "
                "(service_id String, domain String, generation String, batch_id UUID, "
                "publication_state String, manifest_version UInt64) "
                "ENGINE=ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
            )
            db.query(
                "CREATE TABLE request_aggregates "
                "(service_id String, bucket_start DateTime('UTC'), dimension String, value String, "
                "request_count UInt64, batch_id UUID, publication_state String) "
                "ENGINE=MergeTree ORDER BY (service_id, bucket_start)"
            )
            db.query(
                "CREATE TABLE request_aggregates_1h_v2 "
                "(service_id String, bucket_start DateTime('UTC'), dimension String, value String, "
                "request_count UInt64, generation UInt64) "
                "ENGINE=MergeTree ORDER BY (service_id, dimension, bucket_start, generation)"
            )
            db.query(
                "CREATE TABLE request_aggregates_1h_v2_marker "
                "(service_id String, bucket_start DateTime('UTC'), generation UInt64, built_at UInt64) "
                "ENGINE=MergeTree ORDER BY (service_id, bucket_start, generation)"
            )
            db.query(
                "CREATE TABLE request_aggregates_1h_v2_dirty "
                "(service_id String, bucket_start DateTime('UTC'), dirty_at UInt64) "
                "ENGINE=MergeTree ORDER BY (service_id, bucket_start)"
            )
            batch_vis = "00000000-0000-0000-0000-000000000001"
            db.query(
                f"INSERT INTO high_scale_batch_publications VALUES "
                f"('svc-hr-win','request_aggregate','1','{batch_vis}','visible',1)"
            )
            # Partial leading hour [11:30, 12:00): 40 visible minute rows
            # Sealed hour [12:00, 13:00): 100 in hourly rollup (minute table has stale 999 to prove rollup is read)
            # Dirty hour [13:00, 14:00): 200 in minute table (rollup has stale 111)
            # Partial trailing hour [14:00, 14:15): 50 in minute table (+ 300 at 14:30 outside window)
            db.query(
                f"INSERT INTO request_aggregates VALUES "
                f"('svc-hr-win','2026-12-20 11:30:00','cache','HIT',40,'{batch_vis}','visible'),"
                f"('svc-hr-win','2026-12-20 12:10:00','cache','HIT',999,'{batch_vis}','visible'),"
                f"('svc-hr-win','2026-12-20 13:20:00','cache','HIT',200,'{batch_vis}','visible'),"
                f"('svc-hr-win','2026-12-20 14:05:00','cache','HIT',50,'{batch_vis}','visible'),"
                f"('svc-hr-win','2026-12-20 14:30:00','cache','HIT',300,'{batch_vis}','visible')"
            )
            db.query(
                "INSERT INTO request_aggregates_1h_v2 VALUES "
                "('svc-hr-win','2026-12-20 12:00:00','cache','HIT',100,1),"
                "('svc-hr-win','2026-12-20 13:00:00','cache','HIT',111,1)"
            )
            db.query(
                "INSERT INTO request_aggregates_1h_v2_marker VALUES "
                "('svc-hr-win','2026-12-20 12:00:00',1,100),"
                "('svc-hr-win','2026-12-20 13:00:00',1,100)"
            )
            db.query("INSERT INTO request_aggregates_1h_v2_dirty VALUES ('svc-hr-win','2026-12-20 13:00:00',200)")
            db.query("ALTER TABLE request_aggregates ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0")
            db.query("ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0")
            client = _ChdbRealClient(db)
            total = _hs_estimated_window_rows(client, "svc-hr-win", start, end, query_aggregates=True)
            assert total == 390.0
            sql, params = client.calls[0]
            assert "request_aggregates_1h_v2" in sql
            assert params["h_start"] == datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
            assert params["h_end"] == datetime(2026, 12, 20, 14, 0, tzinfo=UTC)

        # _shielding_analysis passes query_aggregates=True on >7d windows so small services stay unsampled.
        monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
        end_sh = datetime(2026, 12, 20, 14, 0, tzinfo=UTC)
        start_30d = end_sh - timedelta(days=30)

        def _sh_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
            if "/* hs_network:window_rows */" in sql:
                return [{"total_rows": 200_000}]
            if "SELECT count() AS n" in sql:
                return [{"n": 0}]
            return []

        sh_client = FakeRealCHClient(_sh_handler)
        hs_network._shielding_analysis(
            make_ch_test_service(sh_client, "svc-sh-small-30d", b"secret"), start_30d, end_sh, None
        )
        assert any("/* hs_network:window_rows */" in s for s, _, _ in sh_client.calls)
        probe_sql = next(s for s, _, _ in sh_client.calls if "SELECT count() AS n" in s)
        assert "event_timestamp >= toDateTime(" not in probe_sql
    finally:
        hs_network._window_rows_cache.clear()
        hs_network._SHIELD_ACTIVE_CACHE.clear()


def test_burst_ordinal_fallback_stride_keeps_sampling_for_6h_and_24h_windows() -> None:
    fb = hs_network._burst_ordinal_fallback_stride
    assert fb(21600, 5) == 5
    assert fb(21600, 10) == 10
    assert fb(21600, 20) == 10
    assert fb(21600, 100) == 10
    assert fb(86400, 5) == 5
    assert fb(86400, 20) == 10
    assert fb(86400, 100) == 10
    assert fb(172800, 5) == 5
    assert fb(2592000, 1000) == 10
    assert fb(3600, 20) == 10
    assert fb(21600, 1) == 1
    assert fb(10, 20) == 1
    assert fb(0, 5) == 1


def test_transport_6h_burst_fallback_uses_active_minutes_before_full_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clear_network_caches()
    hs_network._pop_fact_cache.clear()
    hs_dashboard._header_metrics_cache._cache.clear()
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr(
        "backend.config.active_log_field_ids",
        lambda _cfg: ["tcp_rtt", "retrans", "ploss", "delivery_rate", "transport", "proto"],
    )
    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_6h = end - timedelta(hours=6)
    burst_ts = int((end - timedelta(minutes=30)).timestamp())

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": 5_000_000}]
        if "/* hs_network:window_rows_plan */" in sql or "/* hs_network:proto_rollup_plan */" in sql:
            return []
        if "/* hs_network:proto_rollup */" in sql:
            return [{"proto_clean": "HTTP/2", "reqs": 5_000_000}]
        if "/* hs_network:active_minutes */" in sql:
            return [{"active_mins": 2, "min_ts": burst_ts, "max_ts": burst_ts + 60, "mins": [burst_ts, burst_ts + 60]}]
        if "AS proto_clean" in sql and "FROM request_facts" in sql:
            raise AssertionError(f"protocols_fallback must not run when active-minute fallback is exact: {sql}")
        if f"toDateTime({burst_ts}, 'UTC')" in sql and f"toDateTime({burst_ts + 120}, 'UTC')" in sql:
            return [
                {
                    "total_reqs": 5_000_000,
                    "total_bytes": 500_000_000,
                    "rtt_quants": [10_000.0, 20_000.0, 30_000.0, 40_000.0],
                    "avg_retrans": 0.1,
                    "avg_ploss_pct": 0.0,
                    "avg_del_rate_mbps": 12.0,
                    "pop_reqs_map": {"SJC": 5_000_000},
                    "pop_hits_map": {"SJC": 2_500_000},
                    "pop_cacheable_map": {"SJC": 5_000_000},
                    "pop_bytes_map": {"SJC": 500_000_000},
                }
            ]
        if "event_timestamp >= toDateTime(" in sql:
            return [{"total_reqs": 0}]
        raise AssertionError(f"summary_fallback should try active-minute PK bounds before full scan: {sql}")

    try:
        client = FakeRealCHClient(_handler)
        svc = make_ch_test_service(client, "svc-tr-6h-burst", b"secret")
        res = get_transport_metrics(svc, start_6h.isoformat(), end.isoformat())
        fact_calls = [s for s, _, _ in client.calls if "FROM request_facts" in s]
        assert len(fact_calls) == 2
        assert "event_timestamp >= toDateTime(" in fact_calls[0]
        assert f"toDateTime({burst_ts}, 'UTC')" in fact_calls[1]
        assert f"toDateTime({burst_ts + 120}, 'UTC')" in fact_calls[1]
        assert "line_ordinal" not in fact_calls[1]
        assert res.total_requests == 5_000_000
        assert res.approx_note is None or "sampled at" not in res.approx_note
        assert [(p.protocol, p.requests) for p in res.protocol_distribution] == [("HTTP/2", 5_000_000)]

        # When active_minutes returns empty, skip line_ordinal modulo and fall back straight to full scan.
        clear_network_caches()
        hs_network._pop_fact_cache.clear()
        hs_dashboard._header_metrics_cache._cache.clear()

        def _empty_active_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
            if "/* hs_network:window_rows */" in sql:
                return [{"total_rows": 5_000_000}]
            if "/* hs_network:proto_rollup_plan */" in sql:
                return []
            if "/* hs_network:proto_rollup */" in sql:
                return [{"proto_clean": "HTTP/2", "reqs": 5_000_000}]
            if "/* hs_network:active_minutes */" in sql:
                return [{"active_mins": 0, "min_ts": 0, "max_ts": 0, "mins": []}]
            if "line_ordinal" in sql:
                raise AssertionError(f"summary_fallback must not run line_ordinal modulo scan: {sql}")
            if "event_timestamp >= toDateTime(" in sql:
                return [{"total_reqs": 0}]
            return [
                {
                    "total_reqs": 5_000_000,
                    "total_bytes": 500_000_000,
                    "rtt_quants": [10_000.0, 20_000.0, 30_000.0, 40_000.0],
                    "avg_retrans": 0.1,
                    "avg_ploss_pct": 0.0,
                    "avg_del_rate_mbps": 12.0,
                    "pop_reqs_map": {"SJC": 5_000_000},
                    "pop_hits_map": {"SJC": 2_500_000},
                    "pop_cacheable_map": {"SJC": 5_000_000},
                    "pop_bytes_map": {"SJC": 500_000_000},
                }
            ]

        client_empty = FakeRealCHClient(_empty_active_handler)
        svc_empty = make_ch_test_service(client_empty, "svc-tr-6h-burst-empty", b"secret")
        res_empty = get_transport_metrics(svc_empty, start_6h.isoformat(), end.isoformat())
        fact_calls_empty = [s for s, _, _ in client_empty.calls if "FROM request_facts" in s]
        assert len(fact_calls_empty) == 2
        assert "event_timestamp >= toDateTime(" in fact_calls_empty[0]
        assert "event_timestamp >= toDateTime(" not in fact_calls_empty[1]
        assert "line_ordinal" not in fact_calls_empty[1]
        assert res_empty.total_requests == 5_000_000
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()
        hs_network._pop_fact_cache.clear()
        clear_network_caches()


def test_network_health_6h_skips_duplicate_ordinal_fallback() -> None:
    from backend.models.analytics import NetworkHealthRequest

    clear_network_caches()
    hs_dashboard._header_metrics_cache._cache.clear()
    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_6h = end - timedelta(hours=6)
    b0 = int(start_6h.timestamp())

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": 5_000_000}]
        if "line_ordinal % 5 = 0" in sql:
            return []
        if "AS throughput_bps" in sql:
            return [
                {
                    "is_whole": 0,
                    "asn": 7922,
                    "bucket_ts": b0,
                    "reqs": 12,
                    "throughput_bps": 1_000_000.0,
                    "rtt_avg_us": 20_000.0,
                    "rtt_quants": [10_000.0, 20_000.0, 30_000.0, 40_000.0],
                    "rtt_baseline_us": 10_000.0,
                    "rtt_congestion_us": 10_000.0,
                    "avg_ploss": 0.0,
                    "rtt_jitter_us": 500.0,
                    "error_pct": 0.0,
                    "speed_map": {"broadband": 12},
                }
            ]
        return []

    try:
        client = FakeRealCHClient(_handler)
        svc = make_ch_test_service(client, "svc-nh-6h-dup", b"secret")
        shared: Future[list[int] | None] = Future()
        shared.set_result([7922])
        resp = hs_network.network_health(
            svc,
            NetworkHealthRequest(bucket_seconds=300, top_n=10, sections=["health"]),
            start_6h.isoformat(),
            end.isoformat(),
            top_asn_fut=shared,
        )
        hm_calls = [s for s, _, _ in client.calls if "AS throughput_bps" in s]
        assert len(hm_calls) == 2
        assert "AND line_ordinal % 5 = 0" in hm_calls[0]
        assert "line_ordinal" not in hm_calls[1]
        assert resp.heatmap[0].total_reqs == 12
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()
        clear_network_caches()


def _est_rows_from_hourly(hour_counts: dict[int, int], windows: list[tuple[int, int]]) -> float:
    total = 0.0
    for lo, hi in windows:
        first_h = (lo // 3600) * 3600
        last_h = ((hi - 1) // 3600) * 3600
        for h in range(first_h, last_h + 1, 3600):
            ov = min(hi, h + 3600) - max(lo, h)
            if ov > 0:
                total += hour_counts[h] * (ov / 3600.0)
    return total


def test_density_pk_range_windows_caps_burst_skew_and_matches_exact_weight() -> None:
    start = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    end = start + timedelta(hours=24)
    start_ts = int(start.timestamp())
    end_ts = int(end.timestamp())
    # R59-shaped burst: 6 hours (25% of wall time) hold 36.12M rows (54.7% of 66M).
    hour_counts = {start_ts + h * 3600: (6_020_000 if h >= 18 else 1_660_000) for h in range(24)}
    c_total = sum(hour_counts.values())
    assert c_total == 66_000_000

    windows, weight = density_pk_range_windows(
        start_ts, end_ts, stride=4, hour_counts=hour_counts, max_rows=INSIGHTS_BASELINE_MAX_ROWS
    )
    assert 1 <= len(windows) <= 16
    assert all(start_ts <= a < b <= end_ts for a, b in windows)
    assert all(windows[i][1] < windows[i + 1][0] for i in range(len(windows) - 1))
    assert all(b - a >= 60 for a, b in windows)

    sampled_est = _est_rows_from_hourly(hour_counts, windows)
    assert sampled_est <= INSIGHTS_BASELINE_MAX_ROWS * 1.05
    assert weight == pytest.approx(max(1.0, c_total / sampled_est), rel=1e-9)

    # Without max_rows, targets C_total / stride with exact Horvitz-Thompson weight.
    uncapped_windows, uncapped_weight = density_pk_range_windows(
        start_ts, end_ts, stride=4, hour_counts=hour_counts, max_rows=None
    )
    uncapped_est = _est_rows_from_hourly(hour_counts, uncapped_windows)
    assert uncapped_est == pytest.approx(c_total / 4.0, rel=0.02)
    assert uncapped_weight == pytest.approx(c_total / uncapped_est, rel=1e-9)

    exact_windows, exact_weight = density_pk_range_windows(
        start_ts, end_ts, stride=1, hour_counts=hour_counts, max_rows=INSIGHTS_BASELINE_MAX_ROWS
    )
    assert (exact_windows, exact_weight) == ([], 1.0)


def test_density_pk_range_windows_fallbacks_and_window_caps() -> None:
    end = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
    end_ts = int(end.timestamp())
    b_start = end - timedelta(days=14)
    w_start = end - timedelta(hours=24)
    b_ts = int(b_start.timestamp())
    w_ts = int(w_start.timestamp())

    expected_fallback = (_pk_range_windows(b_ts, w_ts, 8), 8.0)
    assert density_pk_range_windows(b_ts, w_ts, 8, hour_counts=None) == expected_fallback
    partial = {h: 1000 for h in range(b_ts + 3600, w_ts, 3600)}
    assert density_pk_range_windows(b_ts, w_ts, 8, hour_counts=partial) == expected_fallback
    zeros = {h: 0 for h in range(b_ts, w_ts, 3600)}
    assert density_pk_range_windows(b_ts, w_ts, 8, hour_counts=zeros) == expected_fallback

    burst_14d = {h: (4_000_000 if h >= w_ts - 6 * 3600 else 50_000) for h in range(b_ts, w_ts, 3600)}
    plan = build_baseline_sample_plan(b_start, w_start, 8, hour_counts=burst_14d, max_rows=INSIGHTS_BASELINE_MAX_ROWS)
    assert 1 <= len(plan[0]) <= 16
    clause = build_pk_time_sample_clause(
        b_stride=8,
        w_stride=4,
        baseline_start=b_start,
        window_start=w_start,
        window_end=end,
        baseline_sample_plan=plan,
    )
    combined = _parse_windows(clause)
    assert len(combined) <= 22
    assert clause.count(" OR ") <= 21
    for win in plan[0]:
        assert win in combined


def test_density_baseline_sample_plan_excludes_rollup_span() -> None:
    b_start = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    w_start = b_start + timedelta(hours=24)
    b_ts = int(b_start.timestamp())
    rollup_start = b_start + timedelta(hours=2)
    rollup_end = b_start + timedelta(hours=20)
    r_s_ts = int(rollup_start.timestamp())
    r_e_ts = int(rollup_end.timestamp())

    # Massive burst inside rollup-covered hours must be ignored completely when planning raw tails.
    hour_counts = {}
    for h in range(24):
        ts = b_ts + h * 3600
        if r_s_ts <= ts < r_e_ts:
            hour_counts[ts] = 50_000_000
        elif ts >= r_e_ts:
            hour_counts[ts] = 4_000_000
        else:
            hour_counts[ts] = 1_000_000

    plan = build_baseline_sample_plan(
        b_start,
        w_start,
        stride=4,
        hour_counts=hour_counts,
        rollup_span=(rollup_start, rollup_end),
        max_rows=INSIGHTS_BASELINE_MAX_ROWS,
    )
    windows, weight = plan
    assert 1 <= len(windows) <= 16
    assert all(b <= r_s_ts or a >= r_e_ts for a, b in windows)
    uncovered_total = 2 * 1_000_000 + 4 * 4_000_000
    sampled_est = _est_rows_from_hourly(hour_counts, list(windows))
    assert weight == pytest.approx(max(1.0, uncovered_total / sampled_est), rel=1e-9)

    full_cov_plan = build_baseline_sample_plan(
        b_start,
        w_start,
        stride=4,
        hour_counts=hour_counts,
        rollup_span=(b_start, w_start),
        max_rows=INSIGHTS_BASELINE_MAX_ROWS,
    )
    assert full_cov_plan == ((), 1.0)
    assert (
        build_pk_time_sample_clause(
            b_stride=4,
            w_stride=1,
            baseline_start=b_start,
            window_start=w_start,
            window_end=w_start + timedelta(hours=24),
            rollup_span=(b_start, w_start),
            baseline_sample_plan=full_cov_plan,
        )
        == " AND event_timestamp >= {window_start:DateTime64(3)}"
    )


def test_baseline_sample_plan_lockstep_across_sql_queries_and_batches() -> None:
    from backend.high_scale.insights import batches

    b_start = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    w_start = b_start + timedelta(hours=24)
    w_end = w_start + timedelta(hours=6)
    b_ts = int(b_start.timestamp())
    hour_counts = {b_ts + h * 3600: (6_020_000 if h >= 18 else 1_660_000) for h in range(24)}
    plan = build_baseline_sample_plan(
        b_start, w_start, stride=4, hour_counts=hour_counts, max_rows=INSIGHTS_BASELINE_MAX_ROWS
    )
    expected_windows = list(plan[0])
    expected_windows_with_w = expected_windows + [(int(w_start.timestamp()), int(w_end.timestamp()))]
    expected_scale = format_sample_weight_scale(plan[1])
    expected_num = expected_scale.removeprefix(" * ")
    assert expected_scale.startswith(" * ") and expected_num != "4"

    # Standalone _base_sql
    stale_sql = _base_sql(
        DETECTIONS["stale_browser_version"],
        "stale_browser_version",
        baseline_hours=24.0,
        window_hours=6.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
        baseline_sample_plan=plan,
    )
    assert _parse_windows(stale_sql) == expected_windows_with_w
    assert expected_scale in stale_sql

    # crawler_disparity bots / referrals / site_total
    bots_sql = crawler_disparity_bots_sql(
        "bot_stem IN ('google')",
        baseline_hours=24.0,
        window_hours=6.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
        baseline_sample_plan=plan,
    )
    assert _parse_windows(bots_sql) == expected_windows_with_w
    assert "AS b_crawls" in bots_sql and expected_scale in bots_sql
    refs_sql = crawler_disparity_referrals_sql(
        cand_bots_arr="['google']",
        cand_cons_arr="['ggl']",
        cand_doms_arr="['google']",
        baseline_hours=24.0,
        window_hours=6.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
        baseline_sample_plan=plan,
    )
    assert _parse_windows(refs_sql) == expected_windows_with_w
    site_sql = crawler_disparity_site_total_sql(
        window_hours=6.0, window_start=w_start, window_end=w_end, baseline_sample_plan=plan
    )
    assert expected_scale not in site_sql

    # batches.py helpers: _baseline_pk_sample_clause, _base_cte, _build_ip_abuse_baseline_legacy_referer, _build_latency_dim
    w_val, b_scale, clause = batches._baseline_pk_sample_clause(24.0, b_start, w_start, baseline_sample_plan=plan)
    assert w_val == plan[1]
    assert b_scale == expected_scale
    assert _parse_windows(clause) == expected_windows

    cte_sql, _ = batches._base_cte(
        "misc",
        [("cache", "custom_fields['cache']")],
        weighted=True,
        baseline_sample_stride=4,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
        baseline_sample_plan=plan,
    )
    assert _parse_windows(cte_sql) == expected_windows_with_w
    assert f"toFloat64({expected_num})" in cte_sql

    leg_spec = batches._build_ip_abuse_baseline_legacy_referer(
        [{"ip": "203.0.113.9", "od_b_legacy_rows": 3}],
        filter_clause="",
        baseline_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        baseline_sample_plan=plan,
    )
    assert leg_spec is not None
    assert _parse_windows(leg_spec[0]) == expected_windows
    assert expected_scale in leg_spec[0]

    lat_sql, _ = batches._build_latency_dim(
        {"pop_latency_regression", "region_latency"},
        present={"pop", "server_region", "elapsed"},
        rollup_span=None,
        filter_clause="",
        baseline_hours=24.0,
        window_hours=6.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
        baseline_sample_plan=plan,
    )
    assert _parse_windows(lat_sql) == expected_windows_with_w
    assert expected_scale in lat_sql


def test_evaluator_threads_single_density_plan_from_hour_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
    from backend.high_scale.insights import evaluator
    from tests.high_scale._ch_test_helpers import ALL_FIELDS

    end = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
    w_start = end - timedelta(hours=6)
    b_start = w_start - timedelta(hours=24)
    b_ts = int(b_start.timestamp())
    hour_counts = {b_ts + h * 3600: (6_020_000 if h >= 18 else 1_660_000) for h in range(24)}
    expected_windows, expected_weight = density_pk_range_windows(
        b_ts, int(w_start.timestamp()), stride=4, hour_counts=hour_counts, max_rows=INSIGHTS_BASELINE_MAX_ROWS
    )
    expected_windows_with_w = list(expected_windows) + [(int(w_start.timestamp()), int(end.timestamp()))]
    expected_scale = format_sample_weight_scale(expected_weight)
    expected_num = expected_scale.removeprefix(" * ")
    assert expected_num != "4"

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setattr("backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {"SJC": (37.36, -121.93)})
    monkeypatch.setattr(evaluator, "_window", lambda *_a, **_kw: (b_start, w_start, end))
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()

    recorded: dict[str, str] = {}

    class _FakeCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            del params
            marker = re.search(r"/\* insight:(\w+) \*/", sql)
            if not marker:
                return []
            name = marker.group(1)
            recorded[name] = sql
            if name == "hour_requests":
                return [{"hour": h, "requests": cnt} for h, cnt in hour_counts.items()]
            if name == "history":
                return [
                    {
                        "earliest": b_start - timedelta(hours=2),
                        "window_total": 5000,
                        "min_sample_prob": 1.0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask(ALL_FIELDS),
                        "window_mask": insight_capture_mask(ALL_FIELDS),
                        "hours": list(hour_counts),
                        "hour_rows": [10] * len(hour_counts),
                        "hour_checksums": [str(h * 7) for h in hour_counts],
                    }
                ]
            return []

    service = SimpleNamespace(service_id="svc-density-eval", client=_FakeCH())
    evaluator._evaluate(service, 6.0, 24.0, None, None, False, "", {}, frozenset(ALL_FIELDS))  # type: ignore[arg-type]

    assert "hour_requests" in recorded
    stale_q = recorded.get("stale_browser_version") or recorded.get("group_fact_baseline", "")
    assert "stale_browser_version" in stale_q, f"missing stale_browser_version; got {sorted(recorded)}"
    stale_branch = (
        re.search(
            r"SELECT 'stale_browser_version' AS _q, formatRow\('JSONEachRow', \*\) AS _r FROM \((.*?)\)(?: UNION ALL|$)",
            stale_q,
            re.DOTALL,
        )
        if "group_fact_baseline" in recorded
        else None
    )
    stale_sql = stale_branch.group(1) if stale_branch else stale_q
    assert _parse_windows(stale_sql) == expected_windows_with_w, "stale_browser_version"
    assert expected_scale in stale_sql, "stale_browser_version"
    assert "group_candidates" in recorded and "batch_latency_dim_window" in recorded["group_candidates"]
    assert "batch_misc" in recorded
    assert _parse_windows(recorded["batch_misc"]) == expected_windows_with_w
    assert f"toFloat64({expected_num})" in recorded["batch_misc"]


def test_build_pk_time_sample_clause_uncovered_spans() -> None:
    from backend.high_scale.insights.sql_queries import build_pk_time_sample_clause

    end = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
    w_start = end - timedelta(hours=6)
    b_start = w_start - timedelta(hours=24)
    w_end = end

    clause_w = build_pk_time_sample_clause(
        w_stride=2,
        b_stride=1,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
    )
    assert "OR event_timestamp <" not in clause_w
    assert clause_w.startswith(" AND ")

    clause_b = build_pk_time_sample_clause(
        w_stride=1,
        b_stride=2,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
    )
    assert "OR event_timestamp >=" not in clause_b
    assert clause_b.startswith(" AND ")


def test_short_high_rate_sample_windows_spread_across_span() -> None:
    import re
    from types import SimpleNamespace

    from backend.high_scale import network as hs_network
    from backend.high_scale import security as hs_security

    start = datetime.fromtimestamp(1798437934, tz=UTC)
    end = datetime.fromtimestamp(1798439070, tz=UTC)
    span_s = int((end - start).total_seconds())
    target_s = span_s // 50

    net_windows = hs_network._network_time_sample_windows(50, start=start, end=end)
    assert len(net_windows) >= 4
    assert sum(hi - lo for lo, hi in net_windows) == target_s
    assert net_windows[-1][1] > int(start.timestamp()) + span_s // 2
    assert all(net_windows[i][1] <= net_windows[i + 1][0] for i in range(len(net_windows) - 1))

    sec_clause = hs_security._security_pk_sample_clause(SimpleNamespace(start=start, end=end), 50)
    pairs = [
        (int(lo), int(hi))
        for lo, hi in re.findall(
            r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)",
            sec_clause,
        )
    ]
    assert len(pairs) >= 4
    assert sum(hi - lo for lo, hi in pairs) == target_s
    assert pairs[-1][1] > int(start.timestamp()) + span_s // 2
    assert all(pairs[i][1] <= pairs[i + 1][0] for i in range(len(pairs) - 1))


def test_security_pk_sample_clause_spreads_6h_stride_100_across_span() -> None:
    import re
    from types import SimpleNamespace

    from backend.high_scale import security as hs_security

    start = datetime.fromtimestamp(1798427220, tz=UTC)
    end = datetime.fromtimestamp(1798448820, tz=UTC)
    span_s = int((end - start).total_seconds())
    target_s = span_s // 100

    sec_clause = hs_security._security_pk_sample_clause(SimpleNamespace(start=start, end=end), 100)
    pairs = [
        (int(lo), int(hi))
        for lo, hi in re.findall(
            r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)",
            sec_clause,
        )
    ]
    assert len(pairs) == 16
    assert sum(hi - lo for lo, hi in pairs) == target_s
    assert pairs[-1][1] > int(start.timestamp()) + span_s // 2
    assert all(pairs[i][1] <= pairs[i + 1][0] for i in range(len(pairs) - 1))


def test_scatter_time_slices_shrink_proportionally_and_cap_cold() -> None:
    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    start_30d = end - timedelta(days=30)

    baseline_24h = hs_network._scatter_time_slices(start_24h, end, cap_cold=False)
    cold_24h = hs_network._scatter_time_slices(start_24h, end)
    high_24h = hs_network._scatter_time_slices(start_24h, end, est_rows=100_000_000)
    mid_24h = hs_network._scatter_time_slices(start_24h, end, est_rows=10_000_000)
    high_30d = hs_network._scatter_time_slices(start_30d, end, est_rows=100_000_000)

    assert len(baseline_24h) == len(cold_24h) == len(high_24h) == len(mid_24h) == len(high_30d) == 16
    assert sum(hi - lo for lo, hi in baseline_24h) == 16 * 337
    assert sum(hi - lo for lo, hi in cold_24h) == 16 * 30
    assert sum(hi - lo for lo, hi in high_24h) == 16 * 2
    assert sum(hi - lo for lo, hi in mid_24h) == 16 * 18
    assert sum(hi - lo for lo, hi in high_30d) == 16 * 52
    for windows in (cold_24h, high_24h, mid_24h, high_30d):
        assert all(windows[i][1] <= windows[i + 1][0] for i in range(len(windows) - 1))


def test_scatter_widens_on_sparse_and_bursty_windows_and_respects_filters() -> None:
    from backend.models.analytics import NetworkQualityRequest
    from backend.models.common.base import FilterSpec

    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    sample_row = {"rtt_ms": 10.0, "ttfb_ms": 20.0, "cache_state": "HIT"}

    def _seed_win_rows(client: FakeRealCHClient, sid: str, total: float) -> None:
        key_info = hs_network._window_rows_cache_key(client, sid, start_24h, end)
        assert key_info is not None
        hs_network._window_rows_cache[key_info[0]] = total

    # 1. High-volume 24h window with full shrunk sample runs a single narrow query.
    clear_network_caches()
    c_dense = FakeRealCHClient(lambda sql, _p: [sample_row] * 2000 if "AS ttfb_ms" in sql else [])
    _seed_win_rows(c_dense, "svc-sc-dense", 100_000_000.0)
    res_dense = hs_network.network_quality(
        make_ch_test_service(c_dense, "svc-sc-dense", b"secret"),
        NetworkQualityRequest(),
        start_24h.isoformat(),
        end.isoformat(),
    )
    sc_dense = [sql for sql, _, _ in c_dense.calls if "AS ttfb_ms" in sql]
    assert len(sc_dense) == 1
    assert sum(hi - lo for lo, hi in _parse_windows(sc_dense[0].split("PREWHERE", 1)[1])) == 32
    assert len(res_dense.scatter) == 2000

    # 2. Sparse result on shrunk slices widens to baseline 1/16th slices and recovers full points.
    clear_network_caches()
    attempts: list[int] = []

    def _sparse_then_full(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS ttfb_ms" not in sql:
            return []
        width = sum(hi - lo for lo, hi in _parse_windows(sql.split("PREWHERE", 1)[1]))
        attempts.append(width)
        return [sample_row] * 80 if width < 1000 else [sample_row] * 2000

    c_sparse = FakeRealCHClient(_sparse_then_full)
    _seed_win_rows(c_sparse, "svc-sc-sparse", 10_000_000.0)
    res_sparse = hs_network.network_quality(
        make_ch_test_service(c_sparse, "svc-sc-sparse", b"secret"),
        NetworkQualityRequest(),
        start_24h.isoformat(),
        end.isoformat(),
    )
    assert attempts == [16 * 18, 16 * (337 - 18)]
    assert len(res_sparse.scatter) == 2000

    # 3. Burst missing both shrunk and baseline slices falls back to unsliced query.
    clear_network_caches()
    burst_calls: list[str] = []

    def _burst_miss_slices(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS ttfb_ms" not in sql:
            return []
        burst_calls.append(sql)
        return [] if "BY _sl" in sql else [sample_row] * 150

    c_burst = FakeRealCHClient(_burst_miss_slices)
    _seed_win_rows(c_burst, "svc-sc-burst", 10_000_000.0)
    res_burst = hs_network.network_quality(
        make_ch_test_service(c_burst, "svc-sc-burst", b"secret"),
        NetworkQualityRequest(),
        start_24h.isoformat(),
        end.isoformat(),
    )
    assert len(burst_calls) == 3
    assert sum(hi - lo for lo, hi in _parse_windows(burst_calls[0].split("PREWHERE", 1)[1])) == 16 * 18
    assert sum(hi - lo for lo, hi in _parse_windows(burst_calls[1].split("PREWHERE", 1)[1])) == 16 * (337 - 18)
    assert "BY _sl" not in burst_calls[2]
    assert len(res_burst.scatter) == 150

    # 4. Very small window skips LIMIT per slice BY _sl so a single-burst window is never capped.
    clear_network_caches()
    c_tiny = FakeRealCHClient(lambda sql, _p: [sample_row] * 400 if "AS ttfb_ms" in sql else [])
    _seed_win_rows(c_tiny, "svc-sc-tiny", 1_500.0)
    res_tiny = hs_network.network_quality(
        make_ch_test_service(c_tiny, "svc-sc-tiny", b"secret"),
        NetworkQualityRequest(),
        start_24h.isoformat(),
        end.isoformat(),
    )
    sc_tiny = [sql for sql, _, _ in c_tiny.calls if "AS ttfb_ms" in sql]
    assert len(sc_tiny) == 1 and "BY _sl" not in sc_tiny[0]
    assert len(res_tiny.scatter) == 400

    # 5. Filtered high-volume query ignores unfiltered est_rows and uses the cold cap.
    clear_network_caches()
    c_filt = FakeRealCHClient(lambda sql, _p: [sample_row] * 2000 if "AS ttfb_ms" in sql else [])
    _seed_win_rows(c_filt, "svc-sc-filt", 100_000_000.0)
    hs_network.network_quality(
        make_ch_test_service(c_filt, "svc-sc-filt", b"secret"),
        NetworkQualityRequest(filters={"country": FilterSpec(mode="include", values=["US"])}),
        start_24h.isoformat(),
        end.isoformat(),
    )
    sc_filt = [sql for sql, _, _ in c_filt.calls if "AS ttfb_ms" in sql]
    assert len(sc_filt) == 1
    assert sum(hi - lo for lo, hi in _parse_windows(sc_filt[0].split("PREWHERE", 1)[1])) == 16 * 30


def test_network_bundle_runs_scatter_concurrently_with_v2_coverage() -> None:
    import threading
    import time

    from backend.models.analytics import NetworkBundleRequest, NetworkQualityRequest

    clear_network_caches()
    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    barrier = threading.Barrier(2, timeout=3.0)
    started_at: dict[str, float] = {}
    lock = threading.Lock()

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* network:v2_coverage */" in sql:
            with lock:
                started_at["v2_coverage"] = time.monotonic()
            barrier.wait()
            return [{"dim_legacy": 0, "dim_pre_v3": 0, "summary_rows": 0, "uncovered_minutes": 0, "gap_buckets": []}]
        if "AS ttfb_ms" in sql:
            with lock:
                started_at["scatter"] = time.monotonic()
            barrier.wait()
            return [{"rtt_ms": 12.5, "ttfb_ms": 34.0, "cache_state": "HIT"}] * 60
        return []

    client = FakeRealCHClient(_handler)
    svc = make_ch_test_service(client, "svc-bundle-parallel", b"secret")
    resp = hs_network.network_bundle(
        svc,
        NetworkBundleRequest(sections=["quality"], bucket_seconds=300, top_n=10),
        start_24h.isoformat(),
        end.isoformat(),
    )
    assert "v2_coverage" in started_at and "scatter" in started_at
    assert resp.quality is not None and len(resp.quality.scatter) == 60
    assert any(t.section == "network.quality.scatter" for t in resp.section_timings)
    assert any(t.section == "network.quality.scatter" for t in resp.quality.section_timings)

    # When hs_network_quality is already memo-cached, bundle does not prefetch scatter.
    hs_network._network_v2_plan_cache.clear()
    c_warm = FakeRealCHClient(
        lambda sql, _p: (
            [{"dim_legacy": 0, "dim_pre_v3": 0, "summary_rows": 0, "uncovered_minutes": 0, "gap_buckets": []}]
            if "/* network:v2_coverage */" in sql
            else [{"rtt_ms": 12.5, "ttfb_ms": 34.0, "cache_state": "HIT"}] * 60
            if "AS ttfb_ms" in sql
            else []
        )
    )
    svc_warm = make_ch_test_service(c_warm, "svc-bundle-qwarm", b"secret")
    hs_network.network_quality(svc_warm, NetworkQualityRequest(), start_24h.isoformat(), end.isoformat())
    assert sum(1 for sql, _, _ in c_warm.calls if "AS ttfb_ms" in sql) == 1
    hs_network.network_bundle(
        svc_warm,
        NetworkBundleRequest(sections=["quality"], bucket_seconds=300, top_n=10),
        start_24h.isoformat(),
        end.isoformat(),
    )
    assert sum(1 for sql, _, _ in c_warm.calls if "AS ttfb_ms" in sql) == 1
