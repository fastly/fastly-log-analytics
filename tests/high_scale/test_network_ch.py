from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.network import (
    _network_time_sample_clause,
    get_pop_health,
    get_transport_metrics,
    network_health,
    network_quality,
)
from backend.models.analytics import NetworkHealthRequest, NetworkQualityRequest
from backend.models.common import FilterSpec
from tests.high_scale._ch_test_helpers import RecordingCHClient as _RecordingCHClient
from tests.high_scale._ch_test_helpers import clear_network_caches as _clear_network_caches

pytestmark = pytest.mark.no_postgres

_RANGE_RE = re.compile(
    r"\(event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)\)"
)


def _parse_windows(clause: str) -> list[tuple[int, int]]:
    return [(int(a), int(b)) for a, b in _RANGE_RE.findall(clause)]


def test_network_time_sample_clause_emits_monotonic_pk_ranges_for_30d_and_buckets() -> None:
    end = datetime(2026, 11, 25, 13, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)
    start_ts, end_ts = int(start_30d.timestamp()), int(end.timestamp())

    clause = _network_time_sample_clause(100, start=start_30d, end=end)
    assert "%" not in clause
    assert "intDiv" not in clause
    assert "line_ordinal" not in clause
    windows = _parse_windows(clause)
    assert len(windows) == 16
    assert sum(b - a for a, b in windows) == (end_ts - start_ts) // 100
    assert all(start_ts <= a < b <= end_ts for a, b in windows)
    assert all(windows[i][1] <= windows[i + 1][0] for i in range(len(windows) - 1))
    assert len({datetime.fromtimestamp(a, tz=UTC).hour for a, _ in windows}) >= 4

    start_24h = end - timedelta(hours=24)
    b_clause = _network_time_sample_clause(20, bucket_seconds=3600, start=start_24h, end=end)
    assert "%" not in b_clause
    assert "intDiv" not in b_clause
    b_windows = _parse_windows(b_clause)
    assert len(b_windows) == 24
    assert sum(b - a for a, b in b_windows) == (24 * 3600) // 20

    dense_30d_hour = _network_time_sample_clause(1000, bucket_seconds=3600, start=start_30d, end=end)
    assert "toStartOfInterval(event_timestamp, INTERVAL 18 SECOND) IN (" in dense_30d_hour
    assert dense_30d_hour.count("toDateTime(") == 720
    assert dense_30d_hour.endswith(" AND line_ordinal % 5 = 0")

    dense_30d_300 = _network_time_sample_clause(1000, bucket_seconds=300, start=start_30d, end=end)
    assert "line_ordinal" not in dense_30d_300
    assert len(_parse_windows(dense_30d_300)) == 16

    naive_clause = _network_time_sample_clause(
        100,
        start=start_30d.replace(tzinfo=None),
        end=end.replace(tzinfo=None),
    )
    assert naive_clause == clause


def test_network_endpoints_use_pk_range_sampling_for_30d_and_clean_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 25, 13, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)

    pop_client = _RecordingCHClient(
        lambda sql, _p: (
            []
            if ("UNION ALL" in sql or "/* hs_network:active_slices */" in sql or "/* hs_network:window_rows */" in sql)
            else [
                {
                    "pop": "SJC",
                    "requests": 1000,
                    "errors": 5,
                    "p50_rtt_us": 15000.0,
                    "p95_ttfb_ms": 50.0,
                    "cache_hits": 700,
                    "bandwidth_bytes": 100_000,
                }
            ]
        )
    )
    pop_svc = HighScaleService(service_id="svc-pop-30d", client=pop_client, cursor_secret=b"s", request_watermark=None)
    pop_res = get_pop_health(pop_svc, start_30d, end)
    pop_calls = [c for c in pop_client.calls if "FROM request_facts" in c[0]]
    assert len(pop_calls) == 2
    assert _RANGE_RE.search(pop_calls[0][0])
    assert "% 100" not in pop_calls[0][0]
    assert _RANGE_RE.search(pop_calls[1][0])
    assert "line_ordinal %" not in pop_calls[1][0]
    assert pop_res.data[0].pop == "SJC"

    q_client = _RecordingCHClient(
        lambda sql, _p: (
            [
                {"dimension": "country", "label": "US", "rtt_ms": 20.0, "reqs": 1000},
                {"dimension": "asn", "label": "13335", "rtt_ms": 20.0, "reqs": 1000},
            ]
            if "FROM network_minute_dimensions" in sql
            else (
                [{"dimension": "region", "label": "California", "rtt_ms": 18.0, "reqs": 500}]
                if "'region' AS dimension" in sql
                else [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 200
            )
        )
    )
    q_svc = HighScaleService(service_id="svc-q-30d", client=q_client, cursor_secret=b"s", request_watermark=None)
    network_quality(q_svc, NetworkQualityRequest(), start_30d.isoformat(), end.isoformat())
    bars_sql = next(s for s, _, _ in q_client.calls if "FROM network_minute_dimensions" in s)
    assert "request_facts" not in bars_sql
    assert "bucket_start >=" in bars_sql
    assert "% 100" not in bars_sql
    region_sql = next(s for s, _, _ in q_client.calls if "'region' AS dimension" in s)
    assert len(_parse_windows(region_sql)) == 16
    assert "% 100" not in region_sql

    nh_client = _RecordingCHClient(
        lambda sql, _p: (
            [{"asn": 13335, "cnt": 1000}]
            if "FROM request_aggregates" in sql
            else (
                [
                    {
                        "asn": 13335,
                        "bucket_ts": int(start_30d.timestamp()),
                        "reqs": 50,
                        "throughput_bps": 1000.0,
                        "rtt_avg_us": 20000.0,
                        "rtt_quants": [10000.0, 20000.0, 40000.0, 60000.0],
                        "rtt_baseline_us": 15000.0,
                        "rtt_congestion_us": 5000.0,
                        "avg_ploss": 0.0,
                        "rtt_jitter_us": 1000.0,
                        "error_pct": 0.0,
                        "speed_map": {},
                    }
                ]
                if "AS rtt_quants" in sql
                and "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in sql
                and "toStartOfInterval(event_timestamp, INTERVAL 18 SECOND)" not in sql
                and "line_ordinal" not in sql
                else []
            )
        )
    )
    nh_svc = HighScaleService(service_id="svc-nh-30d", client=nh_client, cursor_secret=b"s", request_watermark=None)
    nh_resp = network_health(
        nh_svc,
        NetworkHealthRequest(sections=["heatmap", "map_buckets"], bucket_seconds=3600),
        start_30d.isoformat(),
        end.isoformat(),
    )
    hm_sampled = [
        s
        for s, _, _ in nh_client.calls
        if "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in s
        and "toStartOfInterval(event_timestamp, INTERVAL 18 SECOND) IN (" in s
    ]
    hm_wider_fallback = [
        s
        for s, _, _ in nh_client.calls
        if "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in s
        and "toStartOfInterval(" not in s
        and _RANGE_RE.search(s)
        and "line_ordinal" not in s
    ]
    assert len(hm_sampled) == 1 and hm_sampled[0].count("toDateTime(") == 720
    assert "AND line_ordinal % 5 = 0" in hm_sampled[0]
    assert len(hm_wider_fallback) == 1
    assert not any("line_ordinal % 10" in s for s, _, _ in nh_client.calls)
    assert nh_resp.available is True

    tr_client = _RecordingCHClient(
        [
            {
                "total_reqs": 50,
                "total_bytes": 50000,
                "rtt_quants": [10000.0, 20000.0, 30000.0, 40000.0],
                "avg_retrans": 0.1,
                "avg_ploss_pct": 0.05,
                "avg_del_rate_mbps": 12.5,
                "proto_map": {"HTTP/2": 50},
            }
        ]
    )
    tr_svc = HighScaleService(service_id="svc-tr-30d", client=tr_client, cursor_secret=b"s", request_watermark=None)
    get_transport_metrics(tr_svc, start_30d.isoformat(), end.isoformat(), {})
    tr_sql = next(s for s, _, _ in tr_client.calls if "FROM request_facts" in s)
    assert len(_parse_windows(tr_sql)) == 16
    assert "% 100" not in tr_sql


def test_network_health_per_section_ordinal_and_exact_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import backend.high_scale.network as hs_network

    hs_network._invalidate_network_caches("all")
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 25, 13, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)
    b0 = int(start_30d.timestamp())

    hm_row = {
        "is_whole": 0,
        "asn": 13335,
        "bucket_ts": b0,
        "reqs": 5,
        "throughput_bps": 1000.0,
        "rtt_avg_us": 20000.0,
        "rtt_quants": [10000.0, 20000.0, 40000.0, 60000.0],
        "rtt_baseline_us": 15000.0,
        "rtt_congestion_us": 5000.0,
        "avg_ploss": 0.0,
        "rtt_jitter_us": 1000.0,
        "error_pct": 0.0,
        "speed_map": {},
    }
    map_row = {
        "is_metro": 0,
        "country": "US",
        "city": "austin",
        "region": "Texas",
        "metro": "635",
        "bucket_ts": b0,
        "lat": "30.26",
        "lon": "-97.74",
        "rtt_quants": [10000.0, 20000.0],
        "avg_ploss": 0.0,
        "error_pct": 0.0,
        "reqs": 7,
    }
    metro_row = {
        "country": "US",
        "city": "austin",
        "region": "Texas",
        "metro": "635",
        "rtt_quants": [10000.0, 20000.0],
        "avg_ploss": 0.0,
        "error_pct": 0.0,
        "total_reqs": 3,
    }

    # 1a: Only map is empty at stride=1000; map hits via wider monotonic PK slices, heatmap stays at 1000x.
    def _map_only_empty(sql: str, _p: dict) -> list[dict]:
        if "FROM request_aggregates" in sql:
            return [{"asn": 13335, "cnt": 1000}]
        if "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in sql:
            return [hm_row]
        if "AS lat" in sql and _RANGE_RE.search(sql):
            return [map_row]
        return []

    c1 = _RecordingCHClient(_map_only_empty)
    s1 = HighScaleService(service_id="svc-nh-fb-map", client=c1, cursor_secret=b"s", request_watermark=None)
    r1 = network_health(
        s1,
        NetworkHealthRequest(sections=["heatmap", "map_buckets"], bucket_seconds=3600),
        start_30d.isoformat(),
        end.isoformat(),
    )
    hm_calls = [s for s, _, _ in c1.calls if "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in s]
    map_calls = [s for s, _, _ in c1.calls if "AS lat" in s]
    assert len(hm_calls) == 1
    assert len(map_calls) == 2
    assert _RANGE_RE.search(map_calls[1]) and "line_ordinal %" not in map_calls[1]
    assert r1.heatmap[0].total_reqs == 5000
    assert r1.map_buckets[0].cities[0].reqs == 700
    assert r1.approx is True
    assert "1/1000" in (r1.approx_note or "")

    # 1b: Only heatmap is empty at stride=1000 and misses wider PK slices; no line_ordinal % or unbounded 30d scan.
    hs_network._invalidate_network_caches("all")

    def _hm_only_empty(sql: str, _p: dict) -> list[dict]:
        if "FROM request_aggregates" in sql:
            return [{"asn": 13335, "cnt": 1000}]
        if "AS lat" in sql:
            return [map_row]
        return []

    c2 = _RecordingCHClient(_hm_only_empty)
    s2 = HighScaleService(service_id="svc-nh-fb-hm", client=c2, cursor_secret=b"s", request_watermark=None)
    r2 = network_health(
        s2,
        NetworkHealthRequest(sections=["heatmap", "map_buckets"], bucket_seconds=3600),
        start_30d.isoformat(),
        end.isoformat(),
    )
    hm_calls2 = [s for s, _, _ in c2.calls if "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in s]
    map_calls2 = [s for s, _, _ in c2.calls if "AS lat" in s]
    assert len(map_calls2) == 1
    assert len(hm_calls2) == 2
    assert _RANGE_RE.search(hm_calls2[1]) and "line_ordinal %" not in hm_calls2[1]
    assert r2.heatmap == []
    assert r2.map_buckets[0].cities[0].reqs == 7000
    assert "1/1000" in (r2.approx_note or "")

    # 1c: separate_metro=True where only metro is empty at stride=1000; metro hits via wider monotonic PK slices.
    hs_network._invalidate_network_caches("all")

    def _metro_only_empty(sql: str, _p: dict) -> list[dict]:
        if "FROM request_aggregates" in sql:
            return [{"asn": 13335, "cnt": 1000}]
        if "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in sql:
            return [hm_row]
        if "AS lat" in sql:
            return [map_row]
        if "AS total_reqs" in sql and _RANGE_RE.search(sql):
            return [metro_row]
        return []

    c3 = _RecordingCHClient(_metro_only_empty)
    s3 = HighScaleService(service_id="svc-nh-fb-metro", client=c3, cursor_secret=b"s", request_watermark=None)
    r3 = network_health(
        s3,
        NetworkHealthRequest(sections=["health", "map_buckets"], bucket_seconds=3600, map_asn="13335"),
        start_30d.isoformat(),
        end.isoformat(),
    )
    metro_calls3 = [s for s, _, _ in c3.calls if "AS total_reqs" in s]
    hm_calls3 = [s for s, _, _ in c3.calls if "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in s]
    map_calls3 = [s for s, _, _ in c3.calls if "AS lat" in s]
    assert len(hm_calls3) == 1
    assert len(map_calls3) == 1
    assert len(metro_calls3) == 2
    assert _RANGE_RE.search(metro_calls3[1]) and "line_ordinal %" not in metro_calls3[1]
    assert r3.metro_leaderboard[0].total_reqs == 300

    # 1d: Both empty at stride=1000 and wider slices, small window confirmed -> falls back unsampled (1x).
    hs_network._invalidate_network_caches("all")

    def _both_tiny(sql: str, _p: dict) -> list[dict]:
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": 500}]
        if "FROM request_aggregates" in sql:
            return [{"asn": 13335, "cnt": 1000}]
        if "toStartOfInterval(" in sql or "line_ordinal" in sql or _RANGE_RE.search(sql):
            return []
        if "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in sql:
            return [hm_row]
        if "AS lat" in sql:
            return [map_row]
        return []

    c4 = _RecordingCHClient(_both_tiny)
    s4 = HighScaleService(service_id="svc-nh-fb-tiny", client=c4, cursor_secret=b"s", request_watermark=None)
    r4 = network_health(
        s4,
        NetworkHealthRequest(sections=["heatmap", "map_buckets"], bucket_seconds=3600),
        start_30d.isoformat(),
        end.isoformat(),
    )
    assert r4.heatmap[0].total_reqs == 5
    assert r4.map_buckets[0].cities[0].reqs == 7
    assert "Request counts are sampled" not in (r4.approx_note or "")


def test_transport_metrics_uses_proto_rollup_and_preserves_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import backend.high_scale.network as hs_network

    hs_network._invalidate_network_caches("all")
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 25, 13, 0, tzinfo=UTC)
    start_6h = end - timedelta(hours=6)

    # 2a: Complete unfiltered proto rollup omits proto from request_facts and serves exact distribution.
    def _proto_hit(sql: str, params: dict) -> list[dict]:
        if "/* hs_network:window_rows_plan */" in sql:
            return [{"hour_ts": int(params["h_start"].timestamp()), "max_generation": 1}]
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": 1000}]
        if "/* hs_network:proto_rollup_plan */" in sql:
            return [{"hour_ts": int(params["h_start"].timestamp()), "max_generation": 1}]
        if "/* hs_network:proto_rollup */" in sql:
            return [{"proto_clean": "HTTP/2", "reqs": 700}, {"proto_clean": "HTTP/3", "reqs": 300}]
        if "FROM request_facts" in sql:
            return [
                {
                    "total_reqs": 1000,
                    "total_bytes": 50000,
                    "rtt_quants": [10000.0, 20000.0, 30000.0, 40000.0],
                    "avg_retrans": 0.1,
                    "avg_ploss_pct": 0.05,
                    "avg_del_rate_mbps": 12.5,
                }
            ]
        return []

    c_hit = _RecordingCHClient(_proto_hit)
    s_hit = HighScaleService(service_id="svc-tr-proto-hit", client=c_hit, cursor_secret=b"s", request_watermark=None)
    pop_cache_key = hs_network._pop_fact_key(s_hit, start_6h, end, {})
    assert pop_cache_key is not None
    hs_network._pop_fact_cache[pop_cache_key] = ([], 1)
    res_hit = get_transport_metrics(s_hit, start_6h.isoformat(), end.isoformat(), {})
    proto_6h_sql = next(s for s, _, _ in c_hit.calls if "/* hs_network:proto_rollup */" in s)
    assert "request_aggregates_1h_v2" in proto_6h_sql
    assert "request_aggregates_1h_v2_marker" not in proto_6h_sql
    assert "request_aggregates_1h_v2_dirty" not in proto_6h_sql
    fact_sqls = [s for s, _, _ in c_hit.calls if "FROM request_facts" in s]
    assert len(fact_sqls) == 1
    assert "custom_fields['proto']" not in fact_sqls[0]
    assert "proto_map" not in fact_sqls[0]
    assert "GROUP BY pop" not in fact_sqls[0]
    assert "GROUP BY proto" not in fact_sqls[0]
    assert [(p.protocol, p.requests, p.share_pct) for p in res_hit.protocol_distribution] == [
        ("HTTP/2", 700, 70.0),
        ("HTTP/3", 300, 30.0),
    ]
    assert res_hit.total_requests == 1000

    # 2b & 2c: Filtered or partial-minute windows never query proto rollup.
    hs_network._invalidate_network_caches("all")
    c_filt = _RecordingCHClient(
        [
            {
                "total_reqs": 10,
                "total_bytes": 1000,
                "rtt_quants": [10000.0, 20000.0, 30000.0, 40000.0],
                "avg_retrans": 0.0,
                "avg_ploss_pct": 0.0,
                "avg_del_rate_mbps": 5.0,
                "proto_map": {"HTTP/2": 10},
            }
        ]
    )
    s_filt = HighScaleService(service_id="svc-tr-proto-filt", client=c_filt, cursor_secret=b"s", request_watermark=None)
    get_transport_metrics(
        s_filt, start_6h.isoformat(), end.isoformat(), {"country": {"mode": "include", "values": ["US"]}}
    )
    get_transport_metrics(s_filt, (start_6h + timedelta(seconds=30)).isoformat(), end.isoformat(), {})
    assert not any("/* hs_network:proto_rollup */" in s for s, _, _ in c_filt.calls)
    assert all("proto_map" in s for s, _, _ in c_filt.calls if "FROM request_facts" in s)

    # 2d: Incomplete proto rollup falls back cleanly to single request_facts scan with proto_map.
    hs_network._invalidate_network_caches("all")

    def _proto_inc(sql: str, _p: dict) -> list[dict]:
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": 1000}]
        if "/* hs_network:proto_rollup */" in sql:
            return [{"proto_clean": "HTTP/2", "reqs": 950}]
        return [
            {
                "total_reqs": 1000,
                "total_bytes": 50000,
                "rtt_quants": [10000.0, 20000.0, 30000.0, 40000.0],
                "avg_retrans": 0.1,
                "avg_ploss_pct": 0.05,
                "avg_del_rate_mbps": 12.5,
                "proto_map": {"HTTP/2": 950, "Other": 50},
            }
        ]

    c_inc = _RecordingCHClient(_proto_inc)
    s_inc = HighScaleService(service_id="svc-tr-proto-inc", client=c_inc, cursor_secret=b"s", request_watermark=None)
    res_inc = get_transport_metrics(s_inc, start_6h.isoformat(), end.isoformat(), {})
    assert len([s for s, _, _ in c_inc.calls if "FROM request_facts" in s]) == 1
    assert [(p.protocol, p.requests) for p in res_inc.protocol_distribution] == [("HTTP/2", 950), ("Other", 50)]

    # 2e: Stale rollup (scale_factor==1 and total_reqs != window_rows) falls back to raw proto_sql.
    hs_network._invalidate_network_caches("all")

    def _proto_stale(sql: str, _p: dict) -> list[dict]:
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": 1000}]
        if "/* hs_network:proto_rollup */" in sql:
            return [{"proto_clean": "HTTP/2", "reqs": 1000}]
        if "AS proto_clean" in sql and "FROM request_facts" in sql:
            return [{"proto_clean": "HTTP/3", "reqs": 1200}]
        return [
            {
                "total_reqs": 1200,
                "total_bytes": 50000,
                "rtt_quants": [10000.0, 20000.0, 30000.0, 40000.0],
                "avg_retrans": 0.1,
                "avg_ploss_pct": 0.05,
                "avg_del_rate_mbps": 12.5,
            }
        ]

    c_stale = _RecordingCHClient(_proto_stale)
    s_stale = HighScaleService(
        service_id="svc-tr-proto-stale", client=c_stale, cursor_secret=b"s", request_watermark=None
    )
    stale_pop_key = hs_network._pop_fact_key(s_stale, start_6h, end, {})
    assert stale_pop_key is not None
    hs_network._pop_fact_cache[stale_pop_key] = ([], 1)
    res_stale = get_transport_metrics(s_stale, start_6h.isoformat(), end.isoformat(), {})
    assert [(p.protocol, p.requests) for p in res_stale.protocol_distribution] == [("HTTP/3", 1200)]

    # 2f: want_pop_fact=True with valid proto rollup drops proto from GROUP BY while keeping pop_reqs_map.
    hs_network._invalidate_network_caches("all")
    from concurrent.futures import Future

    pop_fut: Future = Future()

    def _proto_with_pop(sql: str, _p: dict) -> list[dict]:
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": 1000}]
        if "/* hs_network:proto_rollup */" in sql:
            return [{"proto_clean": "HTTP/2", "reqs": 1000}]
        return [
            {
                "total_reqs": 1000,
                "total_bytes": 50000,
                "rtt_quants": [10000.0, 20000.0, 30000.0, 40000.0],
                "avg_retrans": 0.1,
                "avg_ploss_pct": 0.05,
                "avg_del_rate_mbps": 12.5,
                "pop_reqs_map": {"SJC": 1000},
                "pop_hits_map": {"SJC": 800},
                "pop_cacheable_map": {"SJC": 1000},
                "pop_bytes_map": {"SJC": 50000},
                "proto_map": {"HTTP/2": 1000},
            }
        ]

    c_pop = _RecordingCHClient(_proto_with_pop)
    s_pop = HighScaleService(service_id="svc-tr-proto-pop", client=c_pop, cursor_secret=b"s", request_watermark=None)
    res_pop = get_transport_metrics(s_pop, start_6h.isoformat(), end.isoformat(), {}, pop_fact_sink=pop_fut)
    pop_fact_sql = next(s for s, _, _ in c_pop.calls if "FROM request_facts" in s)
    assert "GROUP BY pop, cache" in pop_fact_sql
    assert not any("/* hs_network:proto_rollup */" in s for s, _, _ in c_pop.calls)
    assert "proto_map" in pop_fact_sql
    assert pop_fut.result() == (
        [{"pop": "SJC", "requests": 1000, "cache_hits": 800, "cache_cacheable": 1000, "bandwidth_bytes": 50000}],
        1,
    )
    assert [(p.protocol, p.requests) for p in res_pop.protocol_distribution] == [("HTTP/2", 1000)]

    # 2g: Sub-hour window (no whole UTC hour) hits minute table directly with a single GROUP BY clause.
    hs_network._invalidate_network_caches("all")
    start_45m = end - timedelta(minutes=45)

    def _proto_45m(sql: str, params: dict) -> list[dict]:
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": 1000}]
        if "/* hs_network:proto_rollup_plan */" in sql:
            return [{"hour_ts": int(params["h_start"].timestamp()), "max_generation": 1}]
        if "/* hs_network:proto_rollup */" in sql:
            return [{"proto_clean": "HTTP/2", "reqs": 1000}]
        return [
            {
                "total_reqs": 1000,
                "total_bytes": 50000,
                "rtt_quants": [10000.0, 20000.0, 30000.0, 40000.0],
                "avg_retrans": 0.1,
                "avg_ploss_pct": 0.05,
                "avg_del_rate_mbps": 12.5,
            }
        ]

    c_45m = _RecordingCHClient(_proto_45m)
    s_45m = HighScaleService(service_id="svc-tr-proto-45m", client=c_45m, cursor_secret=b"s", request_watermark=None)
    pop_45m_key = hs_network._pop_fact_key(s_45m, start_45m, end, {})
    assert pop_45m_key is not None
    hs_network._pop_fact_cache[pop_45m_key] = ([], 1)
    res_45m = get_transport_metrics(s_45m, start_45m.isoformat(), end.isoformat(), {})
    proto_45m_sql = next(s for s, _, _ in c_45m.calls if "/* hs_network:proto_rollup */" in s)
    assert "request_aggregates_1h_v2" not in proto_45m_sql
    assert proto_45m_sql.count("GROUP BY proto_clean") == 1
    assert "ORDER BY reqs DESC" in proto_45m_sql
    assert [(p.protocol, p.requests) for p in res_45m.protocol_distribution] == [("HTTP/2", 1000)]

    # Aligned 1h window uses the hourly rollup.
    hs_network._invalidate_network_caches("all")
    start_1h = end - timedelta(hours=1)
    c_1h = _RecordingCHClient(_proto_45m)
    s_1h = HighScaleService(service_id="svc-tr-proto-1h", client=c_1h, cursor_secret=b"s", request_watermark=None)
    pop_1h_key = hs_network._pop_fact_key(s_1h, start_1h, end, {})
    assert pop_1h_key is not None
    hs_network._pop_fact_cache[pop_1h_key] = ([], 1)
    res_1h = get_transport_metrics(s_1h, start_1h.isoformat(), end.isoformat(), {})
    proto_1h_sql = next(s for s, _, _ in c_1h.calls if "/* hs_network:proto_rollup */" in s)
    assert "request_aggregates_1h_v2" in proto_1h_sql
    assert "request_aggregates_1h_v2_marker" not in proto_1h_sql
    assert "request_aggregates_1h_v2_dirty" not in proto_1h_sql
    assert [(p.protocol, p.requests) for p in res_1h.protocol_distribution] == [("HTTP/2", 1000)]


def test_shielding_analysis_short_circuits_via_edge_rollup_only_when_proven(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import backend.high_scale.network as hs_network
    from backend.high_scale._common import normalize_cache_bound
    from backend.high_scale.network import _shielding_analysis
    from backend.repositories.utils.response_cache import client_cache_token

    hs_network._invalidate_network_caches("all")
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 25, 13, 0, tzinfo=UTC)
    start_6h = end - timedelta(hours=6)
    start_8d = end - timedelta(days=8)

    def _hour_rows(start: datetime, specs: list[tuple[int, int, int, int]]) -> list[dict]:
        return [
            {
                "bucket_ts": int((start + timedelta(hours=offset)).timestamp()),
                "bucket_s": 3600,
                "cache_rows": cache_n,
                "edge_true_rows": true_n,
                "edge_false_rows": false_n,
                "total_edge_rows": total_n,
            }
            for offset, cache_n, true_n, false_n, total_n in (
                (i, c, t, f, tot) for i, (c, t, f, tot) in enumerate(specs)
            )
        ]

    # 3a: Warm <20d window_rows (as populated by network_health) proves zero edge='false' rows -> zero request_facts queries.
    def _all_edge(sql: str, params: dict) -> list[dict]:
        if "/* hs_network:window_rows_plan */" in sql:
            return [{"hour_ts": int(params["h_start"].timestamp()), "max_generation": 1}]
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": 5000}]
        if "/* hs_network:shield_edge_rollup_plan */" in sql:
            return [{"hour_ts": int(params["h_start"].timestamp()), "max_generation": 1}]
        if "/* hs_network:shield_edge_rollup */" in sql:
            return _hour_rows(start_6h, [(1000, 1000, 0, 1000)] * 5)
        raise AssertionError(f"unexpected request_facts query: {sql}")

    c_edge = _RecordingCHClient(_all_edge)
    s_edge = HighScaleService(service_id="svc-sh-edge-only", client=c_edge, cursor_secret=b"s", request_watermark=None)
    assert hs_network._hs_window_rows_from_aggregates(c_edge, s_edge.service_id, start_6h, end) == 5000.0
    res_edge = _shielding_analysis(s_edge, start_6h, end, None)
    assert res_edge.has_data is False
    assert res_edge.edge_only is None
    assert res_edge.rows == []
    edge_6h_sql = next(s for s, _, _ in c_edge.calls if "/* hs_network:shield_edge_rollup */" in s)
    assert "request_aggregates_1h_v2" in edge_6h_sql
    assert "request_aggregates_1h_v2_marker" not in edge_6h_sql
    assert "request_aggregates_1h_v2_dirty" not in edge_6h_sql
    assert "dimension IN ('cache', 'edge')" in edge_6h_sql
    assert not any("FROM request_facts" in s for s, _, _ in c_edge.calls)
    win_key = (
        s_edge.service_id,
        client_cache_token(c_edge),
        normalize_cache_bound(start_6h),
        normalize_cache_bound(end),
    )
    assert hs_network._SHIELD_ACTIVE_CACHE[win_key] is False
    assert (s_edge.service_id, client_cache_token(c_edge)) not in hs_network._SHIELD_ACTIVE_CACHE

    # 3a-long: Cold >7d window automatically fetches window_rows and edge rollup to short-circuit.
    hs_network._invalidate_network_caches("all")
    c_8d = _RecordingCHClient(_all_edge)
    s_8d = HighScaleService(service_id="svc-sh-edge-8d", client=c_8d, cursor_secret=b"s", request_watermark=None)
    res_8d = _shielding_analysis(s_8d, start_8d, end, None)
    assert res_8d.has_data is False
    assert any("/* hs_network:window_rows */" in s for s, _, _ in c_8d.calls)
    assert any("/* hs_network:shield_edge_rollup */" in s for s, _, _ in c_8d.calls)
    assert not any("FROM request_facts" in s for s, _, _ in c_8d.calls)

    # 3a-cold-short: Cold <=7d direct call skips rollup probe overhead and goes straight to request_facts probe.
    hs_network._invalidate_network_caches("all")
    c_cold_6h = _RecordingCHClient(lambda sql, _p: [{"n": 0}] if "SELECT count() AS n" in sql else [])
    s_cold_6h = HighScaleService(
        service_id="svc-sh-cold-6h", client=c_cold_6h, cursor_secret=b"s", request_watermark=None
    )
    _shielding_analysis(s_cold_6h, start_6h, end, None)
    assert not any("/* hs_network:window_rows */" in s for s, _, _ in c_cold_6h.calls)
    assert not any("/* hs_network:shield_edge_rollup */" in s for s, _, _ in c_cold_6h.calls)
    assert len(c_cold_6h.calls) == 1

    # 3a-known-shield: Service already known to have shields skips edge rollup check on <=7d windows.
    hs_network._invalidate_network_caches("all")
    c_known = _RecordingCHClient(
        lambda sql, _p: (
            [{"total_rows": 5000}]
            if "/* hs_network:window_rows */" in sql
            else (
                [{"n": 1, "prids": ["p1"]}]
                if "SELECT count() AS n" in sql
                else [
                    {"edge_pop": "SJC", "shield_pop": "IAD", "requests": 1, "p50_ms": 5.0, "p95_ms": 6.0, "p99_ms": 7.0}
                ]
            )
        )
    )
    s_known = HighScaleService(service_id="svc-sh-known", client=c_known, cursor_secret=b"s", request_watermark=None)
    hs_network._SHIELD_ACTIVE_CACHE[(s_known.service_id, client_cache_token(c_known))] = True
    assert hs_network._hs_window_rows_from_aggregates(c_known, s_known.service_id, start_6h, end) == 5000.0
    assert _shielding_analysis(s_known, start_6h, end, None).has_data is True
    assert not any("/* hs_network:shield_edge_rollup */" in s for s, _, _ in c_known.calls)

    # 3b: >=50% active, mismatched cache total, incomplete/unknown edge rows fall back to full request_facts probe.
    for case_name, edge_rows in (
        ("has_shield_ge_50pct", _hour_rows(start_6h, [(1000, 999, 1, 1000)] * 3 + [(1000, 1000, 0, 1000)] * 2)),
        ("cache_total_mismatch", _hour_rows(start_6h, [(999, 999, 0, 999)] * 5)),
        ("incomplete_all", _hour_rows(start_6h, [(1000, 999, 0, 999)] * 5)),
        ("unexpected_val_all", _hour_rows(start_6h, [(1000, 990, 0, 1000)] * 5)),
    ):
        hs_network._invalidate_network_caches("all")

        def _fallback_handler(sql: str, _p: dict, rows: list[dict] = edge_rows) -> list[dict]:
            if "/* hs_network:window_rows */" in sql:
                return [{"total_rows": 5000}]
            if "/* hs_network:shield_edge_rollup */" in sql:
                return rows
            if "SELECT count() AS n" in sql:
                return [{"n": 1, "prids": ["p1"]}]
            return [
                {"edge_pop": "SJC", "shield_pop": "IAD", "requests": 1, "p50_ms": 5.0, "p95_ms": 6.0, "p99_ms": 7.0}
            ]

        c_fb = _RecordingCHClient(_fallback_handler)
        s_fb = HighScaleService(
            service_id=f"svc-sh-fb-{case_name}", client=c_fb, cursor_secret=b"s", request_watermark=None
        )
        assert hs_network._hs_window_rows_from_aggregates(c_fb, s_fb.service_id, start_6h, end) == 5000.0
        res_fb = _shielding_analysis(s_fb, start_6h, end, None)
        assert res_fb.has_data is True, case_name
        assert any("/* hs_network:shield_edge_rollup */" in s for s, _, _ in c_fb.calls), case_name
        probe_sql = next(s for s, _, _ in c_fb.calls if "SELECT count() AS n" in s)
        assert "event_timestamp >= toDateTime(" not in probe_sql, case_name

    # 3c: Filtered or partial-minute windows never query shield_edge_rollup even when window_rows is warm or >7d.
    hs_network._invalidate_network_caches("all")
    c_skip = _RecordingCHClient(
        lambda sql, _p: (
            [{"total_rows": 5000}]
            if "/* hs_network:window_rows */" in sql
            else ([{"n": 0}] if "SELECT count() AS n" in sql else [])
        )
    )
    s_skip = HighScaleService(service_id="svc-sh-skip", client=c_skip, cursor_secret=b"s", request_watermark=None)
    assert hs_network._hs_window_rows_from_aggregates(c_skip, s_skip.service_id, start_6h, end) == 5000.0
    _shielding_analysis(s_skip, start_6h, end, {"country": {"mode": "include", "values": ["US"]}})
    _shielding_analysis(s_skip, start_8d + timedelta(seconds=30), end, None)
    assert not any("/* hs_network:shield_edge_rollup */" in s for s, _, _ in c_skip.calls)


def test_shielding_analysis_rollup_windows_skip_stride_probe_and_keep_unknown_buckets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import backend.high_scale.network as hs_network
    from backend.high_scale.network import _shielding_analysis
    from backend.repositories.utils.response_cache import client_cache_token

    hs_network._invalidate_network_caches("all")
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 25, 13, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)
    active_h = start_30d + timedelta(days=5)
    incomplete_h = start_30d + timedelta(days=20)
    active_ts = int(active_h.timestamp())
    incomplete_ts = int(incomplete_h.timestamp())

    # Known-active service on >7d still narrows probe & join via rollup windows and skips stride=50.
    rollup_rows = [
        {
            "bucket_ts": int((start_30d + timedelta(hours=h)).timestamp()),
            "bucket_s": 3600,
            "cache_rows": 1000,
            "edge_true_rows": 990 if h == 120 else (999 if h == 480 else 1000),
            "edge_false_rows": 10 if h == 120 else 0,
            "total_edge_rows": 999 if h == 480 else 1000,
        }
        for h in range(0, 720, 24)
    ]
    total_cache = len(rollup_rows) * 1000
    assert rollup_rows[5]["bucket_ts"] == active_ts
    assert rollup_rows[20]["bucket_ts"] == incomplete_ts

    def _sparse_handler(sql: str, _p: dict) -> list[dict]:
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": total_cache}]
        if "/* hs_network:shield_edge_rollup */" in sql:
            return rollup_rows
        if "SELECT count() AS n" in sql:
            return [{"n": 10_001, "prids": []}]
        return [{"edge_pop": "SJC", "shield_pop": "IAD", "requests": 1000, "p50_ms": 5.0, "p95_ms": 6.0, "p99_ms": 7.0}]

    client = _RecordingCHClient(_sparse_handler)
    svc = HighScaleService(service_id="svc-sh-win-sparse", client=client, cursor_secret=b"s", request_watermark=None)
    hs_network._SHIELD_ACTIVE_CACHE[(svc.service_id, client_cache_token(client))] = True
    res = _shielding_analysis(svc, start_30d, end, None)
    assert res.has_data is True

    probe_calls = [s for s, _, _ in client.calls if "SELECT count() AS n" in s]
    assert len(probe_calls) == 1
    assert "LIMIT 10001" in probe_calls[0]
    assert f"event_timestamp >= toDateTime({active_ts}, 'UTC')" in probe_calls[0]
    assert f"event_timestamp >= toDateTime({incomplete_ts}, 'UTC')" in probe_calls[0]

    join_sql = next(s for s, _, _ in client.calls if "INNER JOIN" in s)
    edge_part, shield_part = join_sql.split("INNER JOIN", 1)
    assert f"event_timestamp >= toDateTime({active_ts}, 'UTC')" in shield_part
    assert f"event_timestamp >= toDateTime({incomplete_ts}, 'UTC')" in shield_part
    assert f"event_timestamp >= toDateTime({active_ts - 60}, 'UTC')" in edge_part
    assert f"event_timestamp >= toDateTime({incomplete_ts - 60}, 'UTC')" in edge_part
    assert "cityHash64(custom_fields['prid']) %" in shield_part
    assert "cityHash64(custom_fields['rid']) %" in edge_part

    # >64 disjoint windows whose collapsed spans reach >=50% fall back to unwindowed probe.
    hs_network._invalidate_network_caches("all")
    start_130h = end - timedelta(hours=130)
    many_rows = [
        {
            "bucket_ts": int((start_130h + timedelta(hours=h)).timestamp()),
            "bucket_s": 3600,
            "cache_rows": 100,
            "edge_true_rows": 99 if h % 2 == 0 else 100,
            "edge_false_rows": 1 if h % 2 == 0 else 0,
            "total_edge_rows": 100,
        }
        for h in range(130)
    ]
    # 65 active even hours collapsed to 64 merges one 1h gap -> 66h/130h >= 50%.
    c_dense = _RecordingCHClient(
        lambda sql, _p: [{"total_rows": 13_000}] if "/* hs_network:window_rows */" in sql else many_rows
    )
    assert hs_network._shield_edge_rollup_windows(c_dense, "svc-sh-collapse-50", start_130h, end) == (False, None)

    # Dense rollup windows (active_s * stride > span_s * 2) intersect time-sample windows and rescale by active_s / sampled_s.
    hs_network._invalidate_network_caches("all")
    start_10d = end - timedelta(days=10)
    dense_rows = [
        {
            "bucket_ts": int((start_10d + timedelta(hours=h)).timestamp()),
            "bucket_s": 3600,
            "cache_rows": 1000,
            "edge_true_rows": 900 if h < 100 else 1000,
            "edge_false_rows": 100 if h < 100 else 0,
            "total_edge_rows": 1000,
        }
        for h in range(240)
    ]
    c_int = _RecordingCHClient(
        lambda sql, _p: (
            [{"total_rows": 240_000}]
            if "/* hs_network:window_rows */" in sql
            else (
                dense_rows
                if "/* hs_network:shield_edge_rollup */" in sql
                else (
                    [{"n": 10_001}]
                    if "SELECT count() AS n" in sql
                    else [
                        {
                            "edge_pop": "SJC",
                            "shield_pop": "IAD",
                            "requests": 500,
                            "p50_ms": 5.0,
                            "p95_ms": 6.0,
                            "p99_ms": 7.0,
                        }
                    ]
                )
            )
        )
    )
    s_int = HighScaleService(service_id="svc-sh-win-dense", client=c_int, cursor_secret=b"s", request_watermark=None)
    assert _shielding_analysis(s_int, start_10d, end, None).has_data is True
    int_join = next(s for s, _, _ in c_int.calls if "INNER JOIN" in s)
    assert "cityHash64" not in int_join
    assert "count() * 1 AS requests" not in int_join


def test_shielding_analysis_rollup_windows_chdb_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("chdb")
    import json
    import re

    from chdb.session import Session

    import backend.high_scale.network as hs_network
    from backend.high_scale.network import _shielding_analysis

    def _bind(sql: str, params: dict[str, Any]) -> str:
        def _repl(match: re.Match[str]) -> str:
            key, ch_type = match.group(1), match.group(2)
            val = params[key]
            if isinstance(val, datetime):
                formatted = val.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                return f"toDateTime64('{formatted}', 3, 'UTC')"
            escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
            return f"'{escaped}'" if ch_type == "String" else str(val)

        return re.sub(r"\{([A-Za-z0-9_]+):([A-Za-z0-9()]+)\}", _repl, sql)

    hs_network._invalidate_network_caches("all")
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start = datetime(2026, 9, 1, 0, 0, tzinfo=UTC)
    end = datetime(2026, 9, 11, 0, 0, tzinfo=UTC)
    shield_hr = datetime(2026, 9, 3, 4, 0, tzinfo=UTC)
    incomplete_hr = datetime(2026, 9, 8, 9, 0, tzinfo=UTC)
    # Include a boundary shield at 04:00:10 whose parent edge row landed 30s earlier at 03:59:40.
    fact_rows = [
        "('svc-sh-rup', '2026-09-03 03:59:40', 1, 'visible', map('edge', 'true', 'rid', 'p-bnd', 'pop', 'SJC', 'ottfb', '30000'))",
        "('svc-sh-rup', '2026-09-03 04:00:10', 1, 'visible', map('edge', 'false', 'prid', 'p-bnd', 'pop', 'IAD', 'ottfb', '10000'))",
        "('svc-sh-rup', '2026-09-08 09:10:00', 1, 'visible', map('edge', 'true', 'rid', 'p-inc', 'pop', 'CHI', 'ottfb', '25000'))",
        "('svc-sh-rup', '2026-09-08 09:10:05', 1, 'visible', map('edge', 'false', 'prid', 'p-inc', 'pop', 'IAD', 'ottfb', '15000'))",
    ]
    for h_off in (1, 100, 200):
        ts = (start + timedelta(hours=h_off, minutes=5)).strftime("%Y-%m-%d %H:%M:%S")
        fact_rows.append(
            f"('svc-sh-rup', '{ts}', 1, 'visible', map('edge', 'true', 'rid', 'e-{h_off}', 'pop', 'JFK', 'ottfb', '5000'))"
        )
    # Rollup intentionally omits edge dimension on incomplete_hr (09-08 09:00) so it stays active/unknown.
    agg_rows = [
        "('svc-sh-rup', '2026-09-01 01:05:00', 'cache', 'HIT', 1, 1, 'visible')",
        "('svc-sh-rup', '2026-09-01 01:05:00', 'edge', 'true', 1, 1, 'visible')",
        "('svc-sh-rup', '2026-09-03 03:59:00', 'cache', 'MISS', 1, 1, 'visible')",
        "('svc-sh-rup', '2026-09-03 03:59:00', 'edge', 'true', 1, 1, 'visible')",
        "('svc-sh-rup', '2026-09-03 04:00:00', 'cache', 'MISS', 1, 1, 'visible')",
        "('svc-sh-rup', '2026-09-03 04:00:00', 'edge', 'false', 1, 1, 'visible')",
        "('svc-sh-rup', '2026-09-05 04:05:00', 'cache', 'HIT', 1, 1, 'visible')",
        "('svc-sh-rup', '2026-09-05 04:05:00', 'edge', 'true', 1, 1, 'visible')",
        "('svc-sh-rup', '2026-09-08 09:10:00', 'cache', 'MISS', 2, 1, 'visible')",
        "('svc-sh-rup', '2026-09-09 08:05:00', 'cache', 'HIT', 1, 1, 'visible')",
        "('svc-sh-rup', '2026-09-09 08:05:00', 'edge', 'true', 1, 1, 'visible')",
    ]

    with Session() as db:
        db.query("SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'")
        db.query(
            """
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UInt64,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES
                ('svc-sh-rup', 'request', '1', 1, 'visible', 1),
                ('svc-sh-rup', 'request_aggregate', '1', 1, 'visible', 1);
            CREATE TABLE request_facts
                (service_id String, event_timestamp DateTime64(3), batch_id UInt64,
                 publication_state String, custom_fields Map(String, String))
                ENGINE = MergeTree ORDER BY (service_id, event_timestamp);
            CREATE TABLE request_aggregates
                (service_id String, bucket_start DateTime('UTC'), dimension String, value String,
                 request_count UInt64, batch_id UInt64, publication_state String)
                ENGINE = MergeTree ORDER BY (service_id, dimension, bucket_start);
            CREATE TABLE request_aggregates_1h_v2
                (service_id String, bucket_start DateTime('UTC'), dimension String, value String,
                 request_count UInt64, generation UInt64)
                ENGINE = MergeTree ORDER BY (service_id, dimension, bucket_start, generation, value);
            CREATE TABLE request_aggregates_1h_v2_marker
                (service_id String, bucket_start DateTime('UTC'), generation UInt64, built_at UInt64)
                ENGINE = ReplacingMergeTree(generation) ORDER BY (service_id, bucket_start);
            CREATE TABLE request_aggregates_1h_v2_dirty
                (service_id String, bucket_start DateTime('UTC'), dirty_at UInt64)
                ENGINE = ReplacingMergeTree(dirty_at) ORDER BY (service_id, bucket_start);
            """
        )
        db.query(f"INSERT INTO request_facts VALUES {', '.join(fact_rows)}")
        db.query(f"INSERT INTO request_aggregates VALUES {', '.join(agg_rows)}")
        # Seal the first 24 hours into request_aggregates_1h_v2 so the UNION ALL hourly + live path executes.
        db.query(
            """
            INSERT INTO request_aggregates_1h_v2
            SELECT service_id, toStartOfHour(bucket_start), dimension, value, sum(request_count), 1
            FROM request_aggregates
            WHERE bucket_start < toDateTime('2026-09-02 00:00:00', 'UTC')
            GROUP BY service_id, toStartOfHour(bucket_start), dimension, value;
            INSERT INTO request_aggregates_1h_v2_marker VALUES ('svc-sh-rup', '2026-09-01 01:00:00', 1, 100);
            ALTER TABLE request_aggregates ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0;
            ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0;
            """
        )

        def _db_handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            out = str(db.query(_bind(sql, params), "JSONEachRow"))
            return [json.loads(line) for line in out.splitlines() if line.strip()]

        baseline_client = _RecordingCHClient(
            lambda sql, params: [] if "/* hs_network:shield_edge_rollup */" in sql else _db_handler(sql, params)
        )
        baseline_svc = HighScaleService(
            service_id="svc-sh-rup", client=baseline_client, cursor_secret=b"s", request_watermark=None
        )
        baseline_res = _shielding_analysis(baseline_svc, start, end, None)

        hs_network._invalidate_network_caches("all")
        win_client = _RecordingCHClient(_db_handler)
        win_svc = HighScaleService(
            service_id="svc-sh-rup", client=win_client, cursor_secret=b"s", request_watermark=None
        )
        win_res = _shielding_analysis(win_svc, start, end, None)

    assert win_res.has_data is True
    assert win_res.rows == baseline_res.rows
    assert {(r.edge_pop, r.shield_pop, r.requests) for r in win_res.rows} == {
        ("SJC", "IAD", 1),
        ("CHI", "IAD", 1),
    }
    probe_sql = next(s for s, _, _ in win_client.calls if "SELECT count() AS n" in s)
    assert f"toDateTime({int(shield_hr.timestamp())}, 'UTC')" in probe_sql
    assert f"toDateTime({int(incomplete_hr.timestamp())}, 'UTC')" in probe_sql
    assert "toDateTime(" in probe_sql
    # Direct minute-level path on <=24h window also skips clean minutes while keeping incomplete minutes.
    hs_network._invalidate_network_caches("all")
    monkeypatch.setattr("backend.high_scale.aggregate_query.can_use_hourly_rollup", lambda *_a, **_kw: None)
    with Session() as db:
        db.query("SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'")
        db.query(
            """
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UInt64,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES ('svc-sh-min', 'request_aggregate', '1', 1, 'visible', 1);
            CREATE TABLE request_aggregates
                (service_id String, bucket_start DateTime('UTC'), dimension String, value String,
                 request_count UInt64, batch_id UInt64, publication_state String)
                ENGINE = MergeTree ORDER BY (service_id, dimension, bucket_start);
            INSERT INTO request_aggregates VALUES
                ('svc-sh-min', '2026-09-03 01:00:00', 'cache', 'HIT', 10, 1, 'visible'),
                ('svc-sh-min', '2026-09-03 01:00:00', 'edge', 'true', 10, 1, 'visible'),
                ('svc-sh-min', '2026-09-03 02:15:00', 'cache', 'MISS', 5, 1, 'visible'),
                ('svc-sh-min', '2026-09-03 02:15:00', 'edge', 'false', 5, 1, 'visible'),
                ('svc-sh-min', '2026-09-03 05:30:00', 'cache', 'HIT', 3, 1, 'visible');
            """
        )
        m_start = datetime(2026, 9, 3, 0, 0, tzinfo=UTC)
        m_end = datetime(2026, 9, 4, 0, 0, tzinfo=UTC)
        m_client = _RecordingCHClient(
            lambda sql, params: [
                json.loads(line)
                for line in str(db.query(_bind(sql, params), "JSONEachRow")).splitlines()
                if line.strip()
            ]
        )
        no_sh, m_wins = hs_network._shield_edge_rollup_windows(m_client, "svc-sh-min", m_start, m_end)
    assert no_sh is False
    assert m_wins == (
        (
            int(datetime(2026, 9, 3, 2, 15, tzinfo=UTC).timestamp()),
            int(datetime(2026, 9, 3, 2, 16, tzinfo=UTC).timestamp()),
        ),
        (
            int(datetime(2026, 9, 3, 5, 30, tzinfo=UTC).timestamp()),
            int(datetime(2026, 9, 3, 5, 31, tzinfo=UTC).timestamp()),
        ),
    )


def _estimated_window_rows(windows: list[tuple[int, int]], minute_counts: dict[int, int]) -> float:
    est = 0.0
    for w_lo, w_hi in windows:
        for m_ts, cnt in minute_counts.items():
            ov = min(w_hi, m_ts + 60) - max(w_lo, m_ts)
            if ov > 0:
                est += ov * (cnt / 60.0)
    return est


def test_network_budgeted_sample_clause_handles_burst_skew_skips_empty_and_falls_back() -> None:
    from backend.high_scale import network as hs_network

    end = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    start_ts = int(start_24h.timestamp())
    burst_hour_ts = start_ts + 10 * 3600

    # R59 worst-case skew: 2 minutes in hour 10 hold 3.4M rows; 1,438 quiet minutes hold 1K each.
    skewed: dict[int, int] = {start_ts + m * 60: 1_000 for m in range(1440)}
    skewed[burst_hour_ts] = 1_700_000
    skewed[burst_hour_ts + 60] = 1_700_000
    total_skewed = sum(skewed.values())
    p_expected = min(1.0, 1.0 / 20.0, 1_500_000 / total_skewed)

    clause, eff_stride = hs_network._network_budgeted_sample_clause(
        20, bucket_seconds=3600, start=start_24h, end=end, minute_counts=skewed, max_rows=1_500_000
    )
    windows = _parse_windows(clause)
    assert windows and "line_ordinal" not in clause
    assert eff_stride == pytest.approx(1.0 / p_expected)
    est_rows = _estimated_window_rows(windows, skewed)
    assert est_rows == pytest.approx(total_skewed * p_expected, rel=0.05)
    assert est_rows <= 1_500_000

    # Unequal heavy spikes inside the same hour still split to keep estimated rows near p * R_total.
    unequal = {start_ts + m * 60: 1_000 for m in range(1440)}
    unequal[burst_hour_ts] = 3_000_000
    unequal[burst_hour_ts + 60] = 400_000
    clause_u, eff_u = hs_network._network_budgeted_sample_clause(
        20, bucket_seconds=3600, start=start_24h, end=end, minute_counts=unequal, max_rows=1_500_000
    )
    windows_u = _parse_windows(clause_u)
    assert eff_u == 20.0
    assert _estimated_window_rows(windows_u, unequal) == pytest.approx(sum(unequal.values()) / 20.0, rel=0.05)

    # Empty minutes are skipped completely: every window stays strictly inside active minutes.
    sparse = {burst_hour_ts: 1_800_000, burst_hour_ts + 1200: 1_800_000}
    clause_sp, eff_sp = hs_network._network_budgeted_sample_clause(
        20, bucket_seconds=3600, start=start_24h, end=end, minute_counts=sparse, max_rows=1_500_000
    )
    windows_sp = _parse_windows(clause_sp)
    assert windows_sp and eff_sp == 20.0
    assert all(any(m_ts <= w_lo < w_hi <= m_ts + 60 for m_ts in sparse) for w_lo, w_hi in windows_sp)
    assert _estimated_window_rows(windows_sp, sparse) == pytest.approx(sum(sparse.values()) / 20.0)

    # When max_rows / R_total binds tighter than 1 / stride, effective_stride reflects the tighter probability.
    dense_45m = {start_ts + m * 60: 31_250 for m in range(1440)}  # R_total = 45,000,000
    clause_cap, eff_cap = hs_network._network_budgeted_sample_clause(
        5, bucket_seconds=3600, start=start_24h, end=end, minute_counts=dense_45m, max_rows=1_500_000
    )
    windows_cap = _parse_windows(clause_cap)
    assert eff_cap == 30.0
    assert "line_ordinal" not in clause_cap
    assert _estimated_window_rows(windows_cap, dense_45m) <= 1_500_000

    # When p * 60 < 1, adds ordinal factor so uniform inclusion probability still respects max_rows.
    dense_150m = {start_ts + m * 60: 104_167 for m in range(1440)}  # R_total ~= 150M
    clause_ord, eff_ord = hs_network._network_budgeted_sample_clause(
        100, bucket_seconds=3600, start=start_24h, end=end, minute_counts=dense_150m, max_rows=1_500_000
    )
    windows_ord = _parse_windows(clause_ord)
    assert eff_ord == 120.0
    assert clause_ord.endswith(" AND line_ordinal % 2 = 0")
    assert (_estimated_window_rows(windows_ord, dense_150m) / 2.0) <= 1_500_000

    # Fallbacks keep exact _network_time_sample_clause output and float(stride).
    for label, fb_bs, fb_start, fb_counts in (
        ("none", 3600, start_24h, None),
        ("empty", 3600, start_24h, {}),
        ("many_buckets", 300, start_24h, skewed),
        ("over_24h", 7200, end - timedelta(hours=25), skewed),
    ):
        fb_clause, fb_eff = hs_network._network_budgeted_sample_clause(
            20, bucket_seconds=fb_bs, start=fb_start, end=end, minute_counts=fb_counts, max_rows=1_500_000
        )
        assert fb_clause == _network_time_sample_clause(20, bucket_seconds=fb_bs, start=fb_start, end=end), label
        assert fb_eff == 20.0, label

    # Small window with stride=1 stays exact; R_total > max_rows with stride=1 still samples.
    assert hs_network._network_budgeted_sample_clause(
        1, bucket_seconds=3600, start=start_24h, end=end, minute_counts={burst_hour_ts: 500}, max_rows=1_500_000
    ) == ("", 1.0)
    c_s1, eff_s1 = hs_network._network_budgeted_sample_clause(
        1, bucket_seconds=3600, start=start_24h, end=end, minute_counts={burst_hour_ts: 3_000_000}, max_rows=1_500_000
    )
    assert c_s1 and eff_s1 == 2.0


def test_network_health_seeds_window_rows_and_scales_by_effective_stride(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale import network as hs_network

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    start_ts = int(start_24h.timestamp())
    # 45M rows total: _hs_effective_network_stride picks sample_stride=50 (ceil tier),
    # so p=min(1.0, 1/50, 1.5M/45M)=1/50, quantized to k/60=1/60 => effective_stride=60.0.
    minute_rows = [{"minute_ts": start_ts + m * 60, "row_count": 31_250} for m in range(1440)]

    def _handler(sql: str, _p: dict) -> list[dict]:
        if "/* hs_network:window_rows */" in sql:
            return minute_rows if "AS minute_ts" in sql else [{"total_rows": 45_000_000}]
        if "/* hs_network:bucket_rows */" in sql:
            return minute_rows
        if "FROM request_aggregates" in sql:
            return [{"asn": 7922, "cnt": 1000}]
        if "AS throughput_bps" in sql:
            return [
                {
                    "is_whole": 0,
                    "asn": 7922,
                    "bucket_ts": start_ts,
                    "reqs": 10,
                    "throughput_bps": 1_000_000.0,
                    "rtt_avg_us": 20_000.0,
                    "rtt_quants": [10_000.0, 20_000.0, 30_000.0, 40_000.0],
                    "rtt_baseline_us": 10_000.0,
                    "rtt_congestion_us": 10_000.0,
                    "avg_ploss": 0.0,
                    "rtt_jitter_us": 500.0,
                    "error_pct": 0.0,
                    "speed_map": {"broadband": 7, "mobile": 3},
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
                    "bucket_ts": start_ts,
                    "lat": "37.33",
                    "lon": "-121.89",
                    "rtt_quants": [10_000.0, 20_000.0],
                    "avg_ploss": 0.0,
                    "error_pct": 0.0,
                    "reqs": 4,
                }
            ]
        if "GROUP BY asn, c_speed" in sql:
            return [{"asn": 7922, "c_speed": "broadband", "cnt": 5}]
        return []

    captured_speed_mix: list[tuple[int, str, int]] = []
    orig_build_mix = hs_network.build_asn_speed_mix

    def _spy_build_mix(items: object) -> dict:
        rows = list(items)  # type: ignore[call-overload]
        captured_speed_mix.extend(rows)
        return orig_build_mix(rows)

    monkeypatch.setattr(hs_network, "build_asn_speed_mix", _spy_build_mix)

    # Without hourly rollup: single /* hs_network:window_rows */ query returns minute rows and seeds both caches.
    monkeypatch.setattr("backend.high_scale.aggregate_query.can_use_hourly_rollup", lambda *_a: None)
    client = _RecordingCHClient(_handler)
    svc = HighScaleService(service_id="svc-nh-budgeted", client=client, cursor_secret=b"s", request_watermark=None)
    resp = network_health(
        svc,
        NetworkHealthRequest(bucket_seconds=3600, top_n=10, sections=["health"]),
        start_24h.isoformat(),
        end.isoformat(),
    )
    assert len([s for s, _, _ in client.calls if "/* hs_network:window_rows */" in s]) == 1
    assert not [s for s, _, _ in client.calls if "/* hs_network:bucket_rows */" in s]
    assert hs_network._cached_window_rows(client, svc.service_id, start_24h, end) == 45_000_000.0
    assert resp.heatmap[0].total_reqs == 600  # 10 * 60.0 (not 10 * 50)
    assert resp.map_buckets[0].cities[0].reqs == 240  # 4 * 60.0 (not 4 * 50)
    assert resp.approx_note is not None and "sampled at 1/60" in resp.approx_note
    assert sorted(captured_speed_mix) == [(7922, "broadband", 420), (7922, "mobile", 180)]
    assert resp.leaderboard[0].c_speed_mix == {"broadband": 0.7, "mobile": 0.3}

    # Filtered request hits raw_speed_rows path and scales cnt by effective_stride (60.0).
    _clear_network_caches()
    captured_speed_mix.clear()
    client_f = _RecordingCHClient(_handler)
    svc_f = HighScaleService(
        service_id="svc-nh-budgeted-f", client=client_f, cursor_secret=b"s", request_watermark=None
    )
    resp_f = network_health(
        svc_f,
        NetworkHealthRequest(
            bucket_seconds=3600,
            top_n=10,
            sections=["health"],
            filters={"country": FilterSpec(mode="include", values=["US"])},
        ),
        start_24h.isoformat(),
        end.isoformat(),
    )
    assert resp_f.heatmap[0].total_reqs == 600
    assert captured_speed_mix == [(7922, "broadband", 300)]  # 5 * 60.0 (not 5 * 50)
    assert resp_f.leaderboard[0].c_speed_mix == {"broadband": 1.0}

    # Hourly rollup enabled (default prod path): window_rows uses total_rows, then bucket_rows fetches skew counts.
    monkeypatch.undo()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(hs_network, "build_asn_speed_mix", _spy_build_mix)
    _clear_network_caches()
    captured_speed_mix.clear()
    client_hr = _RecordingCHClient(_handler)
    svc_hr = HighScaleService(
        service_id="svc-nh-budgeted-hr", client=client_hr, cursor_secret=b"s", request_watermark=None
    )
    resp_hr = network_health(
        svc_hr,
        NetworkHealthRequest(bucket_seconds=3600, top_n=10, sections=["health"]),
        start_24h.isoformat(),
        end.isoformat(),
    )
    assert len([s for s, _, _ in client_hr.calls if "/* hs_network:window_rows */" in s]) == 1
    assert len([s for s, _, _ in client_hr.calls if "/* hs_network:bucket_rows */" in s]) == 1
    assert resp_hr.heatmap[0].total_reqs == 600
    assert resp_hr.map_buckets[0].cities[0].reqs == 240


def test_shielding_analysis_cold_24h_uses_window_rows_fn_and_falls_back_safely(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import backend.high_scale.network as hs_network
    from backend.high_scale.network import _shielding_analysis

    end = datetime(2026, 12, 29, 13, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)

    def _hour_rows(specs: list[tuple[int, int, int, int]]) -> list[dict]:
        return [
            {
                "bucket_ts": int((start_24h + timedelta(hours=i)).timestamp()),
                "bucket_s": 3600,
                "cache_rows": c,
                "edge_true_rows": t,
                "edge_false_rows": f,
                "total_edge_rows": tot,
            }
            for i, (c, t, f, tot) in enumerate(specs)
        ]

    # Cold 24h (cached_win_rows=None) with window_rows_fn invokes shield_edge_rollup and skips raw probe.
    hs_network._invalidate_network_caches("all")
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    win_calls = 0

    def _win_rows_24k() -> float:
        nonlocal win_calls
        win_calls += 1
        return 24_000.0

    c_edge = _RecordingCHClient(
        lambda sql, params: (
            [{"hour_ts": int(params["h_start"].timestamp()), "max_generation": 1}]
            if "/* hs_network:shield_edge_rollup_plan */" in sql
            else (
                _hour_rows([(1000, 1000, 0, 1000)] * 24)
                if "/* hs_network:shield_edge_rollup */" in sql
                else (_ for _ in ()).throw(AssertionError(f"unexpected query: {sql}"))
            )
        )
    )
    s_edge = HighScaleService(service_id="svc-sh-cold-24h", client=c_edge, cursor_secret=b"s", request_watermark=None)
    assert hs_network._cached_window_rows(c_edge, s_edge.service_id, start_24h, end) is None
    res_edge = _shielding_analysis(s_edge, start_24h, end, None, window_rows_fn=_win_rows_24k)
    assert win_calls == 1
    assert res_edge.has_data is False
    assert any("/* hs_network:shield_edge_rollup */" in s for s, _, _ in c_edge.calls)
    assert not any("FROM request_facts" in s for s, _, _ in c_edge.calls)

    # Incomplete, unexpected-value, and shield-bearing rollups still fall back to raw probe on cold 24h.
    for case_name, edge_rows in (
        ("incomplete", _hour_rows([(1000, 999, 0, 999)] * 24)),
        ("unknown_edge_val", _hour_rows([(1000, 990, 0, 1000)] * 24)),
        ("has_shields", _hour_rows([(1000, 995, 5, 1000)] * 24)),
    ):
        hs_network._invalidate_network_caches("all")
        c_fb = _RecordingCHClient(
            lambda sql, _p, rows=edge_rows: (
                rows
                if "/* hs_network:shield_edge_rollup */" in sql
                else (
                    [{"n": 1, "prids": ["p1"]}]
                    if "SELECT count() AS n" in sql
                    else [
                        {
                            "edge_pop": "SJC",
                            "shield_pop": "IAD",
                            "requests": 1,
                            "p50_ms": 5.0,
                            "p95_ms": 6.0,
                            "p99_ms": 7.0,
                        }
                    ]
                )
            )
        )
        s_fb = HighScaleService(
            service_id=f"svc-sh-cold-24h-{case_name}", client=c_fb, cursor_secret=b"s", request_watermark=None
        )
        res_fb = _shielding_analysis(s_fb, start_24h, end, None, window_rows_fn=lambda: 24_000.0)
        assert res_fb.has_data is True, case_name
        assert any("/* hs_network:shield_edge_rollup */" in s for s, _, _ in c_fb.calls), case_name
        assert any("SELECT count() AS n" in s for s, _, _ in c_fb.calls), case_name

    # window_rows_fn returning None skips the rollup SQL query and falls straight through to raw probe.
    hs_network._invalidate_network_caches("all")
    c_none = _RecordingCHClient(lambda sql, _p: [{"n": 0}] if "SELECT count() AS n" in sql else [])
    s_none = HighScaleService(
        service_id="svc-sh-cold-24h-none", client=c_none, cursor_secret=b"s", request_watermark=None
    )
    res_none = _shielding_analysis(s_none, start_24h, end, None, window_rows_fn=lambda: None)
    assert res_none.has_data is False
    assert not any("/* hs_network:shield_edge_rollup */" in s for s, _, _ in c_none.calls)
    assert any("SELECT count() AS n" in s for s, _, _ in c_none.calls)


def test_shielding_analysis_fallback_probe_splits_batch_fence_to_where(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import backend.high_scale.network as hs_network
    from backend.core.clickhouse.client import PendingBatchSnapshot
    from backend.high_scale.network import _shielding_analysis
    from tests.high_scale._ch_test_helpers import FakeRealCHClient

    end = datetime(2026, 12, 29, 13, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    pending_id = "11111111-1111-1111-1111-111111111111"
    snapshot = PendingBatchSnapshot(taken_at=end, by_domain={"request": (pending_id,)})

    for table, expected_edge in (
        ("request_facts", "`_cf_edge` IN ('false', '0', 'False', 'FALSE')"),
        ("request_facts_v2", "`_cf_edge` = 0"),
    ):
        hs_network._invalidate_network_caches("all")
        monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
        monkeypatch.setattr(hs_network, "request_facts_read_table", lambda t=table: t)
        client = FakeRealCHClient(
            lambda sql, _p: [{"n": 0}] if "SELECT count() AS n" in sql else [],
            materialized_cf=True,
            pending=snapshot,
        )
        svc = HighScaleService(
            service_id=f"svc-sh-probe-{table}", client=client, cursor_secret=b"s", request_watermark=None
        )
        assert _shielding_analysis(svc, start_24h, end, None).has_data is False
        probe_sql = next(s for s, _, _ in client.calls if "SELECT count() AS n" in s)
        prewhere_part, where_part = probe_sql.split("PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert expected_edge in prewhere_part
        assert "batch_id" not in prewhere_part
        assert "high_scale_batch_publications" not in prewhere_part
        assert f"batch_id NOT IN (toUUID('{pending_id}'))" in where_part
        assert "`_cf_prid` != ''" in where_part


def test_network_health_standalone_passes_window_rows_fn_for_cold_24h_shield_skip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import backend.high_scale.network as hs_network
    from backend.high_scale.network import network_health
    from backend.models.analytics import ShieldingAnalysis
    from backend.repositories.utils.response_cache import client_cache_token

    end = datetime(2026, 12, 29, 13, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)

    def _edge_hour_rows() -> list[dict]:
        return [
            {
                "bucket_ts": int((start_24h + timedelta(hours=i)).timestamp()),
                "bucket_s": 3600,
                "cache_rows": 1000,
                "edge_true_rows": 1000,
                "edge_false_rows": 0,
                "total_edge_rows": 1000,
            }
            for i in range(24)
        ]

    # Cold 24h standalone shielding-only request uses window_rows + shield_edge_rollup and skips raw probe.
    hs_network._invalidate_network_caches("all")
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    c_cold = _RecordingCHClient(
        lambda sql, params: (
            [{"hour_ts": int(params["h_start"].timestamp()), "max_generation": 1}]
            if "/* hs_network:window_rows_plan */" in sql
            else (
                [{"total_rows": 24_000}]
                if "/* hs_network:window_rows */" in sql
                else (
                    [{"hour_ts": int(params["h_start"].timestamp()), "max_generation": 1}]
                    if "/* hs_network:shield_edge_rollup_plan */" in sql
                    else (
                        _edge_hour_rows()
                        if "/* hs_network:shield_edge_rollup */" in sql
                        else (_ for _ in ()).throw(AssertionError(f"unexpected query: {sql}"))
                    )
                )
            )
        )
    )
    s_cold = HighScaleService(service_id="svc-nh-sh-cold", client=c_cold, cursor_secret=b"s", request_watermark=None)
    assert hs_network._cached_window_rows(c_cold, s_cold.service_id, start_24h, end) is None
    resp_cold = network_health(
        s_cold,
        NetworkHealthRequest(sections=["shielding_analysis"]),
        start_24h.isoformat(),
        end.isoformat(),
    )
    assert resp_cold.shielding_analysis is not None and resp_cold.shielding_analysis.has_data is False
    assert len([s for s, _, _ in c_cold.calls if "/* hs_network:window_rows */" in s]) == 1
    assert len([s for s, _, _ in c_cold.calls if "/* hs_network:shield_edge_rollup */" in s]) == 1
    assert not any("FROM request_facts" in s for s, _, _ in c_cold.calls)

    # Warm _window_rows_cache avoids issuing a second window_rows query.
    hs_network._invalidate_network_caches("all")
    c_warm = _RecordingCHClient(
        lambda sql, params: (
            [{"hour_ts": int(params["h_start"].timestamp()), "max_generation": 1}]
            if "/* hs_network:window_rows_plan */" in sql
            else (
                [{"total_rows": 24_000}]
                if "/* hs_network:window_rows */" in sql
                else (
                    [{"hour_ts": int(params["h_start"].timestamp()), "max_generation": 1}]
                    if "/* hs_network:shield_edge_rollup_plan */" in sql
                    else (
                        _edge_hour_rows()
                        if "/* hs_network:shield_edge_rollup */" in sql
                        else (_ for _ in ()).throw(AssertionError(f"unexpected query: {sql}"))
                    )
                )
            )
        )
    )
    s_warm = HighScaleService(service_id="svc-nh-sh-warm", client=c_warm, cursor_secret=b"s", request_watermark=None)
    assert hs_network._hs_window_rows_from_aggregates(c_warm, s_warm.service_id, start_24h, end) == 24_000.0
    c_warm.calls.clear()
    resp_warm = network_health(
        s_warm,
        NetworkHealthRequest(sections=["shielding_analysis"]),
        start_24h.isoformat(),
        end.isoformat(),
    )
    assert resp_warm.shielding_analysis is not None and resp_warm.shielding_analysis.has_data is False
    assert not any("/* hs_network:window_rows */" in s for s, _, _ in c_warm.calls)
    assert len([s for s, _, _ in c_warm.calls if "/* hs_network:shield_edge_rollup */" in s]) == 1
    assert not any("FROM request_facts" in s for s, _, _ in c_warm.calls)

    # Known active shields in _SHIELD_ACTIVE_CACHE skips both window_rows and shield_edge_rollup.
    hs_network._invalidate_network_caches("all")
    c_known = _RecordingCHClient(lambda sql, _p: [{"n": 0}] if "SELECT count() AS n" in sql else [])
    s_known = HighScaleService(service_id="svc-nh-sh-known", client=c_known, cursor_secret=b"s", request_watermark=None)
    hs_network._SHIELD_ACTIVE_CACHE[(s_known.service_id, client_cache_token(c_known))] = True
    network_health(
        s_known,
        NetworkHealthRequest(sections=["shielding_analysis"]),
        start_24h.isoformat(),
        end.isoformat(),
    )
    assert not any("/* hs_network:window_rows */" in s for s, _, _ in c_known.calls)
    assert not any("/* hs_network:shield_edge_rollup */" in s for s, _, _ in c_known.calls)

    # Filtered standalone network_health does not build window_rows_fn or probe rollups.
    hs_network._invalidate_network_caches("all")
    c_filt = _RecordingCHClient(lambda sql, _p: [{"n": 0}] if "SELECT count() AS n" in sql else [])
    s_filt = HighScaleService(service_id="svc-nh-sh-filt", client=c_filt, cursor_secret=b"s", request_watermark=None)
    network_health(
        s_filt,
        NetworkHealthRequest(
            sections=["shielding_analysis"],
            filters={"country": FilterSpec(mode="include", values=["US"])},
        ),
        start_24h.isoformat(),
        end.isoformat(),
    )
    assert not any("/* hs_network:window_rows */" in s for s, _, _ in c_filt.calls)
    assert not any("/* hs_network:shield_edge_rollup */" in s for s, _, _ in c_filt.calls)

    # Both core standalone paths (legacy and v2) pass a callable window_rows_fn through to _shielding_analysis.
    seen_fns: list[object] = []

    def _spy_shield(*_args: object, **kwargs: object) -> ShieldingAnalysis:
        seen_fns.append(kwargs.get("window_rows_fn"))
        return ShieldingAnalysis(has_data=False, edge_only=None, rows=[])

    monkeypatch.setattr(hs_network, "_shielding_analysis", _spy_shield)
    for table, use_v2 in (("request_facts", False), ("request_facts_v2", True)):
        hs_network._invalidate_network_caches("all")
        seen_fns.clear()
        monkeypatch.setattr(hs_network, "request_facts_read_table", lambda t=table: t)
        monkeypatch.setattr(
            hs_network,
            "_resolve_network_v2_plan",
            lambda *_a, v=use_v2, **_kw: hs_network._NetworkV2Plan(status="v2" if v else "unavailable"),
        )
        c_core = _RecordingCHClient(lambda sql, _p: [{"total_rows": 24_000}] if "window_rows" in sql else [])
        s_core = HighScaleService(
            service_id=f"svc-nh-sh-core-{table}", client=c_core, cursor_secret=b"s", request_watermark=None
        )
        network_health(
            s_core,
            NetworkHealthRequest(bucket_seconds=3600, top_n=10, sections=["health"]),
            start_24h.isoformat(),
            end.isoformat(),
        )
        assert any("FROM network_minute_dimensions" in s for s, _, _ in c_core.calls) is use_v2, table
        assert len(seen_fns) == 1, table
        assert callable(seen_fns[0]), table
