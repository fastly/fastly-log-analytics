from __future__ import annotations

import re
from concurrent.futures import Future
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.high_scale import dashboard as hs_dashboard
from backend.high_scale import network as hs_network
from backend.high_scale.insights.sql_queries import _pk_range_windows, build_pk_time_sample_clause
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
        assert not _parse_windows(exact_client.calls[0][0])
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
        dense_windows = _parse_windows(dense_client.calls[0][0])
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
        assert not _parse_windows(miss_1h_client.calls[0][0])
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
        assert _parse_windows(miss_24h_client.calls[0][0])
        assert miss_24h_res.total_requests == 10_000
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()
        hs_network._pop_fact_cache.clear()
        clear_network_caches()
