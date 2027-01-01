from __future__ import annotations

import re
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale import cmcd as hs_cmcd
from backend.high_scale import network as hs_network
from backend.high_scale import security as hs_security
from backend.high_scale.ingest_controller import HighScaleService
from backend.models.analytics import CmcdRequest, NetworkQualityRequest
from backend.repositories.utils.response_cache import client_cache_token
from tests.high_scale._ch_test_helpers import ALL_FIELDS, make_ch_test_service
from tests.high_scale._ch_test_helpers import FakeRealCHClient as _FakeRealCHClient

pytestmark = pytest.mark.no_postgres

_RANGE_RE = re.compile(
    r"\(event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)\)"
)
_DIM_RANGE_RE = re.compile(
    r"\(bucket_start >= toDateTime\((\d+), 'UTC'\) AND bucket_start < toDateTime\((\d+), 'UTC'\)\)"
)


def _service(client: Any, sid: str = "svc-pk-multi") -> HighScaleService:
    return make_ch_test_service(client, sid, b"pk-multi-test-secret-32-bytes-0!")


def _clear_all_caches() -> None:
    hs_network._network_memo.cache.clear()
    hs_network._network_memo._telemetry_cache.clear()
    hs_network._network_model_cache.clear()
    hs_network._network_json_cache.clear()
    hs_network._pop_rollup_cache.clear()
    hs_network._pop_fact_cache.clear()
    hs_network._SHIELD_ACTIVE_CACHE.clear()
    hs_network._window_rows_cache.clear()
    hs_cmcd._memo.cache.clear()
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()


def test_network_time_sample_clause_30d_dense_buckets_uses_pk_ranges_and_24h_dense_keeps_modulo() -> None:
    end = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)

    for bs, expected_win_s, expected_slots in ((3600, 18, 720), (14400, 72, 180)):
        clause = hs_network._network_time_sample_clause(1000, bucket_seconds=bs, start=start_30d, end=end)
        assert f"toStartOfInterval(event_timestamp, INTERVAL {expected_win_s} SECOND) IN (" in clause
        assert clause.count("toDateTime(") == expected_slots
        assert clause.endswith(" AND line_ordinal % 5 = 0")

    dense_30d_300 = hs_network._network_time_sample_clause(1000, bucket_seconds=300, start=start_30d, end=end)
    windows = [(int(a), int(b)) for a, b in _RANGE_RE.findall(dense_30d_300)]
    assert 1 <= len(windows) <= 16
    assert "line_ordinal" not in dense_30d_300
    assert "intDiv" not in dense_30d_300

    end_unaligned = datetime(2026, 11, 26, 12, 17, tzinfo=UTC)
    start_24h_unaligned = end_unaligned - timedelta(hours=24)
    unaligned_clause = hs_network._network_time_sample_clause(
        20, bucket_seconds=3600, start=start_24h_unaligned, end=end_unaligned
    )
    unaligned_windows = [(int(a), int(b)) for a, b in _RANGE_RE.findall(unaligned_clause)]
    assert len(unaligned_windows) == 25
    assert "line_ordinal" not in unaligned_clause

    start_24h = end - timedelta(hours=24)
    dense_24h = hs_network._network_time_sample_clause(20, bucket_seconds=300, start=start_24h, end=end)
    assert dense_24h == " AND line_ordinal % 20 = 0"


def test_shielding_analysis_30d_probe_falls_back_to_exact_before_caching_false(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale._common import normalize_cache_bound

    _clear_all_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)

    def _empty_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "event_timestamp >= toDateTime(" not in sql:
            assert win_key not in hs_network._SHIELD_ACTIVE_CACHE
        return [{"n": 0}]

    client = _FakeRealCHClient(_empty_handler)
    svc = _service(client, "svc-ch-shield")
    win_key = (
        svc.service_id,
        client_cache_token(client),
        normalize_cache_bound(start_30d),
        normalize_cache_bound(end),
    )

    res1 = hs_network._shielding_analysis(svc, start_30d, end, None)
    assert res1.has_data is False
    assert res1.rows == []
    assert res1.edge_only is None
    assert len(client.calls) == 4
    assert "/* hs_network:window_rows_plan */" in client.calls[0][0]
    assert "/* hs_network:window_rows */" in client.calls[1][0]
    probe_sql = client.calls[2][0]
    exact_probe_sql = client.calls[3][0]
    assert "LIMIT 201" in probe_sql
    assert "event_timestamp >= toDateTime(" in probe_sql
    windows = _RANGE_RE.findall(probe_sql)
    assert 1 <= len(windows) <= 16
    sampled_s = sum(int(b) - int(a) for a, b in windows)
    expected_min_s = (30 * 86400) // 50 - 32
    assert sampled_s >= expected_min_s
    assert "LIMIT 10001" in exact_probe_sql
    assert "event_timestamp >= toDateTime(" not in exact_probe_sql
    assert hs_network._SHIELD_ACTIVE_CACHE[win_key] is False
    assert (svc.service_id, client_cache_token(client)) not in hs_network._SHIELD_ACTIVE_CACHE

    res2 = hs_network._shielding_analysis(svc, start_30d, end, None)
    assert res2.has_data is False
    assert res2.rows == []
    assert res2.edge_only is None
    assert len(client.calls) == 4


def test_shielding_analysis_30d_sparse_rows_missed_by_sample_still_join(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale._common import normalize_cache_bound

    _clear_all_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)
    sparse_prids = ["req-edge-1", "req-edge-2"]

    def _sparse_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "SELECT count() AS n" in sql:
            if "event_timestamp >= toDateTime(" in sql:
                return [{"n": 0, "prids": []}]
            assert win_key not in hs_network._SHIELD_ACTIVE_CACHE
            return [{"n": len(sparse_prids), "prids": sparse_prids}]
        return [
            {
                "edge_pop": "SJC",
                "shield_pop": "IAD",
                "requests": len(sparse_prids),
                "p50_ms": 12.0,
                "p95_ms": 18.0,
                "p99_ms": 20.0,
            }
        ]

    client = _FakeRealCHClient(_sparse_handler)
    svc = _service(client, "svc-ch-shield-sparse")
    cache_key = (svc.service_id, client_cache_token(client))
    win_key = (
        svc.service_id,
        client_cache_token(client),
        normalize_cache_bound(start_30d),
        normalize_cache_bound(end),
    )

    res = hs_network._shielding_analysis(svc, start_30d, end, None)
    assert res.has_data is True
    assert [(r.edge_pop, r.shield_pop, r.requests) for r in res.rows] == [("SJC", "IAD", 2)]
    assert len(client.calls) == 5
    assert "/* hs_network:window_rows_plan */" in client.calls[0][0]
    assert "/* hs_network:window_rows */" in client.calls[1][0]
    assert "event_timestamp >= toDateTime(" in client.calls[2][0]
    assert "LIMIT 201" in client.calls[2][0]
    assert "event_timestamp >= toDateTime(" not in client.calls[3][0]
    assert "LIMIT 10001" in client.calls[3][0]
    join_sql, join_params = client.calls[4][0], client.calls[4][1]
    assert "cityHash64" not in join_sql
    assert "shield_prid_0" in join_sql
    assert join_params["shield_prid_0"] == "req-edge-1"
    assert join_params["shield_prid_1"] == "req-edge-2"
    assert hs_network._SHIELD_ACTIVE_CACHE[cache_key] is True
    assert hs_network._SHIELD_ACTIVE_CACHE[win_key] == ("count", 2, tuple(sparse_prids))


def test_network_minute_dimensions_7d_and_30d_pk_sampling_and_scaling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_all_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_a, **_kw: {13335: "Cloudflare"})

    assert hs_network._network_dim_sample_stride(86_400) == 1
    assert hs_network._network_dim_sample_stride(604_800) == 1
    assert hs_network._network_dim_sample_stride(691_200) == 5
    assert hs_network._network_dim_sample_stride(1_209_600) == 10
    assert hs_network._network_dim_sample_stride(1_728_000) == 20
    assert hs_network._network_dim_sample_stride(2_592_000) == 20

    end = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)

    def _quality_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "FROM network_minute_dimensions" in sql:
            return [
                {
                    "dimension": "country",
                    "label": "US",
                    "rtt_ms": 20.0,
                    "reqs": 5000,
                    "pop_reqs": 0,
                    "pop_errors": 0,
                    "p50_rtt_us": None,
                    "p95_ttfb_ms": None,
                },
                {
                    "dimension": "asn",
                    "label": "13335",
                    "rtt_ms": 21.0,
                    "reqs": 4000,
                    "pop_reqs": 0,
                    "pop_errors": 0,
                    "p50_rtt_us": None,
                    "p95_ttfb_ms": None,
                },
                {
                    "dimension": "pop",
                    "label": "SJC",
                    "rtt_ms": 18.0,
                    "reqs": 4500,
                    "pop_reqs": 5000,
                    "pop_errors": 40,
                    "p50_rtt_us": 18000.0,
                    "p95_ttfb_ms": 42.0,
                },
            ]
        return [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 60

    q_client = _FakeRealCHClient(_quality_handler)
    q_res = hs_network.network_quality(
        _service(q_client, "svc-ch-nq"),
        NetworkQualityRequest(),
        start_30d.isoformat(),
        end.isoformat(),
    )
    dim_sql = next(
        sql
        for sql, _, _ in q_client.calls
        if "FROM network_minute_dimensions" in sql and "/* network:v2_coverage */" not in sql
    )
    dim_windows = [(int(a), int(b)) for a, b in _DIM_RANGE_RE.findall(dim_sql)]
    assert 1 <= len(dim_windows) <= 16
    assert all(b > a and (b - a) % 60 == 0 for a, b in dim_windows)
    assert "* 20" in dim_sql
    assert q_res.by_country[0]["reqs"] == 5000

    _clear_all_caches()

    def _pop_fallback_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "UNION ALL" in sql and _DIM_RANGE_RE.search(sql):
            return [
                {
                    "kind": "fact",
                    "pop": "SJC",
                    "req_count": 100,
                    "errors": None,
                    "p50_rtt_us": None,
                    "p95_ttfb_ms": None,
                    "cache_hits": 80,
                    "bandwidth_bytes": 102400,
                }
            ]
        if "FROM network_minute_dimensions" in sql:
            return [{"pop": "SJC", "req_count": 2000, "errors": 4, "p50_rtt_us": 15000.0, "p95_ttfb_ms": 38.0}]
        return []

    pop_client = _FakeRealCHClient(_pop_fallback_handler)
    pop_res = hs_network.get_pop_health(_service(pop_client, "svc-ch-pop"), start_30d, end)
    dim_calls = [
        sql
        for sql, _, _ in pop_client.calls
        if "FROM network_minute_dimensions" in sql and "/* network:v2_coverage */" not in sql
    ]
    assert len(dim_calls) == 2
    assert 1 <= len(_DIM_RANGE_RE.findall(dim_calls[0])) <= 16
    assert "* 20" in dim_calls[0]
    assert not _DIM_RANGE_RE.search(dim_calls[1])
    assert pop_res.data[0].pop == "SJC"
    assert pop_res.data[0].requests == 2000


def test_cmcd_24h_samples_sessions_by_4_and_leaves_sub_24h_unsampled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_all_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    monkeypatch.setattr("backend.config.is_cmcd_enabled", lambda _cfg: True)
    monkeypatch.setattr(hs_cmcd, "_asn_names", lambda _sid, _asns: {7922: "Comcast"})

    assert hs_cmcd._cmcd_sample_stride(3600) == 1
    assert hs_cmcd._cmcd_sample_stride(43200) == 1
    assert hs_cmcd._cmcd_sample_stride(86400) == 4
    assert hs_cmcd._cmcd_sample_stride(604799) == 4
    assert hs_cmcd._cmcd_sample_stride(604800) == 8
    assert hs_cmcd._cmcd_sample_stride(1209599) == 8
    assert hs_cmcd._cmcd_sample_stride(1209600) == 10
    assert hs_cmcd._cmcd_sample_stride(1727999) == 10
    assert hs_cmcd._cmcd_sample_stride(1728000) == 20
    assert hs_cmcd._cmcd_sample_stride(2592000) == 20

    end = datetime(2026, 11, 26, 0, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    bucket_epoch = int((end - timedelta(hours=1)).timestamp())

    def _cmcd_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* cmcd:timeseries */" in sql:
            return [
                {
                    "is_probe": 0,
                    "row_kind": "ts",
                    "bd_k": "",
                    "bucket_ts": bucket_epoch,
                    "events": 25,
                    "has_bl": 1,
                    "has_br": 1,
                    "has_bs": 1,
                    "has_mtp": 1,
                    "has_ot": 1,
                    "has_su": 1,
                    "has_cid": 1,
                    "has_country": 1,
                    "has_asn": 1,
                    "has_sf": 1,
                    "has_st": 1,
                    "concurrent_sessions": 5,
                    "_reb_sess": 1,
                    "rebuffer_session_pct": 20.0,
                    "p50_buffer": 10.0,
                    "p95_buffer": 18.0,
                    "p50_buffer_all": 10.0,
                    "p95_buffer_all": 18.0,
                    "starvation_rate": 2.0,
                    "avg_bl_v": 10.0,
                    "avg_bl_all": 10.0,
                    "avg_bitrate": 3000.0,
                    "avg_bitrate_all": 3000.0,
                    "utilization_ratio": 0.5,
                    "utilization_ratio_all": 0.5,
                    "p50_throughput": 8000.0,
                    "p95_throughput": 9000.0,
                    "p99_throughput": 9500.0,
                    "p50_throughput_all": 8000.0,
                    "p95_throughput_all": 9000.0,
                    "p99_throughput_all": 9500.0,
                    "startup_ratio": 1.0,
                },
                {
                    "is_probe": 1,
                    "row_kind": "probe",
                    "bd_k": "",
                    "bucket_ts": 0,
                    "events": 25,
                    "has_bl": 1,
                    "has_br": 1,
                    "has_bs": 1,
                    "has_mtp": 1,
                    "has_ot": 1,
                    "has_su": 1,
                    "has_cid": 1,
                    "has_country": 1,
                    "has_asn": 1,
                    "has_sf": 1,
                    "has_st": 1,
                    "concurrent_sessions": 10,
                    "_reb_sess": 2,
                    "avg_bl_v": 10.0,
                    "avg_bl_all": 10.0,
                    "avg_bitrate": 3000.0,
                    "avg_bitrate_all": 3000.0,
                    "p50_throughput": 8000.0,
                    "p50_throughput_all": 8000.0,
                },
                {"is_probe": 1, "row_kind": "ot", "bd_k": "v", "events": 25},
            ]
        if "/* cmcd:sessions_and_breakdowns */" in sql:
            return [
                {"kind": "new_sessions", "k": str(bucket_epoch), "session_count": 3},
                {
                    "kind": "duration",
                    "k": "2",
                    "session_count": 10,
                    "positive_duration_sum": 900.0,
                    "positive_duration_count": 10,
                },
                {
                    "kind": "content",
                    "k": "c1",
                    "session_count": 4,
                    "rebuffer_rate": 25.0,
                    "avg_br": 3000.0,
                    "avg_bl": 10.0,
                },
            ]
        return []

    client = _FakeRealCHClient(_cmcd_handler)
    res_24h = hs_cmcd.cmcd_aggregates(
        _service(client, "svc-ch-cmcd-24h"),
        CmcdRequest(bucket_seconds=3600, top_n=10),
        start_24h.isoformat(),
        end.isoformat(),
        None,
        False,
    )
    assert client.calls
    for sql, _, _ in client.calls:
        assert "cityHash64(cmcd['sid']) % 4 = 0" in sql
        assert "lower(cmcd['bs'])" not in sql
        assert "lower(cmcd['su'])" not in sql
    assert res_24h["overview"]["active_sessions"] == 40
    assert res_24h["overview"]["peak_viewers"] == 20
    assert res_24h["session_duration_dist"][0]["session_count"] == 40
    assert res_24h["top_content"][0]["session_count"] == 16
    assert res_24h["object_type_dist"][0]["request_count"] == 100

    _clear_all_caches()
    client_6h = _FakeRealCHClient(_cmcd_handler)
    res_6h = hs_cmcd.cmcd_aggregates(
        _service(client_6h, "svc-ch-cmcd-6h"),
        CmcdRequest(bucket_seconds=300, top_n=10),
        (end - timedelta(hours=6)).isoformat(),
        end.isoformat(),
        None,
        False,
    )
    for sql, _, _ in client_6h.calls:
        assert "cityHash64(cmcd['sid']) %" not in sql
    assert res_6h["overview"]["active_sessions"] == 10


def test_cmcd_24h_sparse_sessions_falls_back_to_unsampled_exact_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_all_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    monkeypatch.setattr("backend.config.is_cmcd_enabled", lambda _cfg: True)
    monkeypatch.setattr(hs_cmcd, "_asn_names", lambda _sid, _asns: {7922: "Comcast"})

    end = datetime(2026, 11, 26, 0, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    bucket_1 = int((end - timedelta(hours=3)).timestamp())
    bucket_2 = int((end - timedelta(hours=2)).timestamp())
    bucket_3 = int((end - timedelta(hours=1)).timestamp())

    def _sparse_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        is_sampled = "cityHash64(cmcd['sid']) % 4 = 0" in sql
        if "/* cmcd:timeseries */" in sql:
            if is_sampled:
                return [
                    {
                        "is_probe": 0,
                        "row_kind": "ts",
                        "bd_k": "",
                        "bucket_ts": bucket_1,
                        "events": 12,
                        "has_bl": 1,
                        "has_br": 1,
                        "has_bs": 1,
                        "has_mtp": 1,
                        "has_ot": 1,
                        "has_su": 1,
                        "has_cid": 1,
                        "has_country": 1,
                        "has_asn": 1,
                        "has_sf": 1,
                        "has_st": 1,
                        "concurrent_sessions": 3,
                        "_reb_sess": 0,
                        "rebuffer_session_pct": 0.0,
                    },
                    {
                        "is_probe": 0,
                        "row_kind": "ts",
                        "bd_k": "",
                        "bucket_ts": bucket_3,
                        "events": 6,
                        "has_bl": 1,
                        "has_br": 1,
                        "has_bs": 1,
                        "has_mtp": 1,
                        "has_ot": 1,
                        "has_su": 1,
                        "has_cid": 1,
                        "has_country": 1,
                        "has_asn": 1,
                        "has_sf": 1,
                        "has_st": 1,
                        "concurrent_sessions": 1,
                        "_reb_sess": 0,
                        "rebuffer_session_pct": 0.0,
                    },
                    {
                        "is_probe": 1,
                        "row_kind": "probe",
                        "bd_k": "",
                        "bucket_ts": 0,
                        "events": 18,
                        "has_bl": 1,
                        "has_br": 1,
                        "has_bs": 1,
                        "has_mtp": 1,
                        "has_ot": 1,
                        "has_su": 1,
                        "has_cid": 1,
                        "has_country": 1,
                        "has_asn": 1,
                        "has_sf": 1,
                        "has_st": 1,
                        "concurrent_sessions": 8,
                        "_reb_sess": 0,
                    },
                    {"is_probe": 1, "row_kind": "ot", "bd_k": "v", "events": 18},
                ]
            return [
                {
                    "is_probe": 0,
                    "row_kind": "ts",
                    "bd_k": "",
                    "bucket_ts": b_ts,
                    "events": ev,
                    "has_bl": 1,
                    "has_br": 1,
                    "has_bs": 1,
                    "has_mtp": 1,
                    "has_ot": 1,
                    "has_su": 1,
                    "has_cid": 1,
                    "has_country": 1,
                    "has_asn": 1,
                    "has_sf": 1,
                    "has_st": 1,
                    "concurrent_sessions": conc,
                    "_reb_sess": 0,
                    "rebuffer_session_pct": 0.0,
                }
                for b_ts, conc, ev in ((bucket_1, 5, 24), (bucket_2, 5, 24), (bucket_3, 2, 24))
            ] + [
                {
                    "is_probe": 1,
                    "row_kind": "probe",
                    "bd_k": "",
                    "bucket_ts": 0,
                    "events": 72,
                    "has_bl": 1,
                    "has_br": 1,
                    "has_bs": 1,
                    "has_mtp": 1,
                    "has_ot": 1,
                    "has_su": 1,
                    "has_cid": 1,
                    "has_country": 1,
                    "has_asn": 1,
                    "has_sf": 1,
                    "has_st": 1,
                    "concurrent_sessions": 32,
                    "_reb_sess": 0,
                },
                {"is_probe": 1, "row_kind": "ot", "bd_k": "v", "events": 72},
            ]
        if "/* cmcd:sessions_and_breakdowns */" in sql:
            if is_sampled:
                return [
                    {"kind": "new_sessions", "k": str(bucket_1), "session_count": 3},
                    {
                        "kind": "duration",
                        "k": "2",
                        "session_count": 8,
                        "positive_duration_sum": 120.0,
                        "positive_duration_count": 8,
                    },
                    {
                        "kind": "content",
                        "k": "c1",
                        "session_count": 8,
                        "rebuffer_rate": 0.0,
                        "avg_br": 3000.0,
                        "avg_bl": 10.0,
                    },
                ]
            return [
                {"kind": "new_sessions", "k": str(bucket_1), "session_count": 5},
                {"kind": "new_sessions", "k": str(bucket_2), "session_count": 5},
                {"kind": "new_sessions", "k": str(bucket_3), "session_count": 2},
                {
                    "kind": "duration",
                    "k": "2",
                    "session_count": 32,
                    "positive_duration_sum": 480.0,
                    "positive_duration_count": 32,
                },
                {
                    "kind": "content",
                    "k": "c1",
                    "session_count": 32,
                    "rebuffer_rate": 0.0,
                    "avg_br": 3000.0,
                    "avg_bl": 10.0,
                },
            ]
        return []

    client = _FakeRealCHClient(_sparse_handler)
    res = hs_cmcd.cmcd_aggregates(
        _service(client, "svc-ch-cmcd-sparse"),
        CmcdRequest(bucket_seconds=300, top_n=10),
        start_24h.isoformat(),
        end.isoformat(),
        None,
        False,
    )
    assert any("cityHash64(cmcd['sid']) %" not in sql for sql, _, _ in client.calls)
    assert res["overview"]["active_sessions"] == 32
    assert res["overview"]["peak_viewers"] == 5
    non_zero_concurrent = [pt["concurrent_sessions"] for pt in res["sessions_ts"] if pt["concurrent_sessions"] > 0]
    assert non_zero_concurrent == [5, 5, 2]


def test_security_24h_sampling_and_bot_efficiency_pk_sampling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_all_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "")
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_a, **_kw: {})

    assert hs_security._security_sample_stride(3600) == 1
    assert hs_security._security_sample_stride(43_200) == 1
    assert hs_security._security_sample_stride(86_400) == 4
    assert hs_security._security_sample_stride(259_200) == 10
    assert hs_security._security_sample_stride(604_800) == 40
    assert hs_security._security_sample_stride(1_209_600) == 100
    assert hs_security._security_sample_stride(2_592_000) == 200

    end = datetime(2026, 11, 27, 0, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    bucket_epoch = int((end - timedelta(hours=1)).timestamp())

    def _sec_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:ipv6_adoption */" in sql:
            return [{"dimension": "is_ipv6", "bucket_ts": bucket_epoch, "key": "", "cnt": 25, "cnt2": 50}]
        if "/* hs_security:tls_and_ips */" in sql:
            return [
                {"kind": "fp", "k": "sha-1", "v1": 4, "v2": 50},
                {"kind": "ip", "k": "203.0.113.5", "v1": 8192, "v2": 0},
                {"kind": "ov", "k": "", "v1": 0, "v2": 0, "h_b_0": 100, "c_b_0": 100},
            ]
        if "/* hs_security:proxies_combined */" in sql:
            return [
                {
                    "active_proxies_count": 3,
                    "total_requests_count": 15,
                    "distance_mismatches_count": 2,
                    "q_tunnel": 10,
                    "q_wifi": 20,
                    "q_total": 100,
                    "isp_map": {13335: 7},
                    "top_clients": [],
                }
            ]
        if "/* hs_security:bot_efficiency */" in sql:
            return [
                {
                    "kind": "ua",
                    "key": "GPTBot/1.0",
                    "cnt": 25,
                    "resp_bytes": 5000,
                    "site_cnt": 1000,
                    "site_resp_bytes": 100000,
                },
                {
                    "kind": "ref",
                    "key": "chatgpt",
                    "cnt": 5,
                    "resp_bytes": 0,
                    "site_cnt": 0,
                    "site_resp_bytes": 0,
                },
            ]
        return []

    client_24h = _FakeRealCHClient(_sec_handler)
    req = SimpleNamespace(filters={}, bucket_seconds=3600)
    res_24h = hs_security.security_aggregates(
        _service(client_24h, "svc-ch-sec-24h"),
        req,
        start_24h.isoformat(),
        end.isoformat(),
        sections={
            "bot_efficiency",
            "proxies",
            "tls_fingerprints",
            "top_ips_header",
            "req_size_dist",
            "conn_reuse_dist",
            "ipv6_adoption",
        },
    ).model_dump()

    assert not any("/* hs_security:overview_5in1 */" in q for q, _, _ in client_24h.calls)
    tls_sql = next(q for q, _, _ in client_24h.calls if "/* hs_security:tls_and_ips */" in q)
    assert "UNION ALL" in tls_sql
    assert "GROUP BY k ORDER BY v1 DESC LIMIT 10" in tls_sql
    assert "line_ordinal %" not in tls_sql
    assert tls_sql.count("FROM request_facts PREWHERE") == 2
    assert 2 <= len(_RANGE_RE.findall(tls_sql)) <= 32
    ipv6_sql = next(q for q, _, _ in client_24h.calls if "/* hs_security:ipv6_adoption */" in q)
    assert "request_aggregates" in ipv6_sql and "request_facts" not in ipv6_sql

    bot_sql = next(q for q, _, _ in client_24h.calls if "/* hs_security:bot_efficiency */" in q)
    assert bot_sql.count("FROM request_facts") == 2
    assert "UNION ALL" in bot_sql
    assert 2 <= len(_RANGE_RE.findall(bot_sql)) <= 32

    assert res_24h["req_size_dist"] == [{"bucket": "0-256B", "count": 400}]
    assert res_24h["tls_fingerprints"] == [{"fingerprint": "sha-1", "ip_count": 4, "request_count": 200}]
    assert res_24h["bot_efficiency"][0]["request_count"] == 100
    assert res_24h["bot_efficiency"][0]["resp_bytes"] == 20000
    assert res_24h["bot_efficiency"][0]["referrals"] == 20
    assert res_24h["bot_efficiency"][0]["bandwidth_pct"] == 5.0
    assert res_24h["bot_efficiency"][0]["requests_per_referral"] == 5.0
    assert res_24h["bot_efficiency"][0]["bytes_per_referral"] == 1000.0

    _clear_all_caches()
    client_6h = _FakeRealCHClient(_sec_handler)
    res_6h = hs_security.security_aggregates(
        _service(client_6h, "svc-ch-sec-6h"),
        req,
        (end - timedelta(hours=6)).isoformat(),
        end.isoformat(),
        sections={"bot_efficiency", "proxies", "tls_fingerprints", "top_ips_header", "req_size_dist", "ipv6_adoption"},
    ).model_dump()
    for q, _, _ in client_6h.calls:
        assert "line_ordinal %" not in q
        assert "toDateTime(" not in q
    assert res_6h["bot_efficiency"][0]["request_count"] == 25
    assert res_6h["bot_efficiency"][0]["referrals"] == 5


def test_get_pop_health_coalesces_concurrent_cold_requests() -> None:
    _clear_all_caches()
    end = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    start_6h = end - timedelta(hours=6)

    window_rows_calls = 0
    execute_calls = 0
    call_lock = threading.Lock()
    entered_ch = threading.Event()
    release_ch = threading.Event()
    barrier = threading.Barrier(2, timeout=2.0)

    def _pop_handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        nonlocal execute_calls, window_rows_calls
        if "/* network:v2_coverage */" in sql or "/* hs_network:window_rows_plan */" in sql:
            return []
        if "/* hs_network:window_rows */" in sql:
            with call_lock:
                window_rows_calls += 1
            return []
        with call_lock:
            execute_calls += 1
        entered_ch.set()
        release_ch.wait(timeout=2.0)
        if "UNION ALL" in sql:
            return [
                {
                    "kind": "rollup",
                    "pop": "SJC",
                    "req_count": 500,
                    "errors": 2,
                    "p50_rtt_us": 15000.0,
                    "p95_ttfb_ms": 40.0,
                    "cache_hits": 0,
                    "bandwidth_bytes": 0,
                },
                {
                    "kind": "fact",
                    "pop": "SJC",
                    "req_count": 500,
                    "errors": None,
                    "p50_rtt_us": None,
                    "p95_ttfb_ms": None,
                    "cache_hits": 400,
                    "bandwidth_bytes": 204800,
                },
            ]
        return []

    client = _FakeRealCHClient(_pop_handler)
    svc_a = _service(client, "svc-ch-pop-coalesce")
    svc_b = _service(client, "svc-ch-pop-coalesce")

    def _worker(svc: HighScaleService) -> Any:
        barrier.wait()
        return hs_network.get_pop_health(svc, start_6h, end)

    with ThreadPoolExecutor(max_workers=2) as pool:
        fut_a = pool.submit(_worker, svc_a)
        fut_b = pool.submit(_worker, svc_b)
        assert entered_ch.wait(timeout=2.0)
        release_ch.set()
        res_a = fut_a.result(timeout=3.0)
        res_b = fut_b.result(timeout=3.0)

    assert window_rows_calls == 1
    assert execute_calls == 1
    non_cov_calls = [
        c
        for c in client.calls
        if "/* network:v2_coverage */" not in c[0] and "/* hs_network:window_rows_plan */" not in c[0]
    ]
    assert len(non_cov_calls) == 2
    assert res_a.data[0].pop == "SJC"
    assert res_b.data[0].pop == "SJC"
    assert res_a.data[0].requests == res_b.data[0].requests == 500
