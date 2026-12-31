from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.cache_state import ch_outcome_in, ch_ratio_predicates
from backend.core.clickhouse.constants import _QUERY_SETTINGS
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import evaluator as hs_evaluator
from backend.high_scale.insights.batches import (
    _baseline_sample_stride,
    _build_fingerprint_spread,
    _build_ip_abuse,
    _build_ip_outlier,
    _build_latency_dim,
    _build_network_asn,
    _build_origin_perf,
    _build_url_perf,
)
from backend.high_scale.insights.sql_queries import DETECTIONS, _base_sql
from backend.high_scale.network import (
    _network_time_sample_clause,
    _shielding_analysis,
    get_pop_health,
    get_transport_metrics,
    network_health,
    network_quality,
)
from backend.models.analytics import NetworkHealthRequest, NetworkQualityRequest
from tests.high_scale._ch_test_helpers import RecordingCHClient as _RecordingCHClient
from tests.high_scale._ch_test_helpers import clear_network_caches as _clear_network_caches


def test_network_time_sample_clause_uses_granule_skipping_event_timestamp() -> None:
    assert _network_time_sample_clause(1) == ""
    assert _network_time_sample_clause(20) == " AND intDiv(toUnixTimestamp(event_timestamp), 30) % 20 = 0"
    assert (
        _network_time_sample_clause(20, bucket_seconds=300)
        == " AND intDiv(toUnixTimestamp(event_timestamp), 15) % 20 = 0"
    )
    assert (
        _network_time_sample_clause(100, bucket_seconds=3600)
        == " AND intDiv(toUnixTimestamp(event_timestamp), 30) % 100 = 0"
    )
    assert _network_time_sample_clause(100, bucket_seconds=60) == " AND line_ordinal % 100 = 0"


def test_network_health_uses_time_block_sampling_and_empty_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 25, 13, 0, tzinfo=UTC)
    start = end - timedelta(hours=24)

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "FROM request_aggregates" in sql:
            return [{"asn": 13335, "cnt": 1000}]
        if "line_ordinal % 20 = 0" in sql:
            return []
        if "AS rtt_quants" in sql and "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in sql:
            return [
                {
                    "asn": 13335,
                    "bucket_ts": int(start.timestamp()),
                    "reqs": 10,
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
        return []

    client = _RecordingCHClient(_handler)
    service = HighScaleService(service_id="svc-nh", client=client, cursor_secret=b"s", request_watermark=None)
    req = NetworkHealthRequest(sections=["heatmap", "map_buckets"], bucket_seconds=300)
    resp = network_health(service, req, start.isoformat(), end.isoformat())

    fact_sqls = [sql for sql, _, _ in client.calls if "FROM request_facts" in sql]
    assert any("line_ordinal % 20 = 0" in s for s in fact_sqls)
    assert not any(") % 20 = 0" in s for s in fact_sqls)
    assert not any("event_timestamp >= toDateTime(" in s for s in fact_sqls)
    assert any("line_ordinal % 20 = 0" not in s for s in fact_sqls)
    assert resp.available is True


def test_pop_health_quality_transport_and_shielding_use_granule_skipping_and_fast_predicates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 25, 13, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    start_7d = end - timedelta(days=7)

    pop_client = _RecordingCHClient(
        [
            {
                "kind": "rollup",
                "pop": "SJC",
                "req_count": 2000,
                "errors": 10,
                "p50_rtt_us": 12000.0,
                "p95_ttfb_ms": 40.0,
                "cache_hits": 0,
                "cache_cacheable": 0,
                "bandwidth_bytes": 0,
            },
            {
                "kind": "fact",
                "pop": "SJC",
                "req_count": 100,
                "errors": None,
                "p50_rtt_us": None,
                "p95_ttfb_ms": None,
                "cache_hits": 80,
                "cache_cacheable": 100,
                "bandwidth_bytes": 50000,
            },
        ]
    )
    pop_svc = HighScaleService(service_id="svc-pop", client=pop_client, cursor_secret=b"s", request_watermark=None)
    pop_res = get_pop_health(pop_svc, start_24h, end)
    pop_sql = next(s for s, _, _ in pop_client.calls if "FROM request_facts" in s)
    assert "event_timestamp >= toDateTime(" in pop_sql
    assert "% 20 = 0" not in pop_sql
    assert "line_ordinal % 20" not in pop_sql
    hit_pred, cacheable_pred = ch_ratio_predicates("hit_ratio", "custom_fields['cache']")
    assert hit_pred == ch_outcome_in("custom_fields['cache']", "hit")
    assert cacheable_pred == ch_outcome_in("custom_fields['cache']", "hit", "miss")
    assert f"toUInt64(countIf({hit_pred})) AS cache_hits" in pop_sql
    assert f"toUInt64(countIf({cacheable_pred})) AS cache_cacheable" in pop_sql
    prewhere = pop_sql[pop_sql.index("FROM request_facts PREWHERE") :]
    assert "custom_fields['cache']" not in prewhere
    assert "startsWith(custom_fields['cache']" not in pop_sql
    assert pop_res.data[0].requests == 2000

    q_client = _RecordingCHClient(
        lambda sql, _p: (
            [
                {"dimension": "country", "label": "US", "rtt_ms": 20.0, "reqs": 100},
                {"dimension": "asn", "label": "13335", "rtt_ms": 20.0, "reqs": 100},
            ]
            if "FROM network_minute_dimensions" in sql
            else [{"rtt_ms": 20.0, "ttfb_ms": 50.0, "cache_state": "HIT"}] * 200
        )
    )
    q_svc = HighScaleService(service_id="svc-q", client=q_client, cursor_secret=b"s", request_watermark=None)
    network_quality(q_svc, NetworkQualityRequest(), start_24h.isoformat(), end.isoformat())
    q_sqls = [sql for sql, _, _ in q_client.calls]
    rollup_q = next(s for s in q_sqls if "FROM network_minute_dimensions" in s)
    assert "bucket_start >= {start:DateTime64(3)}" in rollup_q
    assert "request_facts" not in rollup_q
    assert "% 20 = 0" not in rollup_q
    assert "line_ordinal % 20" not in rollup_q
    region_q = next(s for s in q_sqls if "'region' AS dimension" in s)
    assert "event_timestamp >= toDateTime(" in region_q
    scatter_q = next(s for s in q_sqls if "AS ttfb_ms" in s)
    assert "line_ordinal" not in scatter_q
    assert "event_timestamp >= toDateTime(" in scatter_q
    assert scatter_q.index("event_timestamp >= toDateTime(") < scatter_q.index("custom_fields['tcp_rtt'] != ''")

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
    tr_svc = HighScaleService(service_id="svc-tr", client=tr_client, cursor_secret=b"s", request_watermark=None)
    get_transport_metrics(tr_svc, start_24h.isoformat(), end.isoformat(), {})
    tr_sql = next(s for s, _, _ in tr_client.calls if "AS proto_map" in s)
    assert "event_timestamp >= toDateTime(" in tr_sql
    assert "% 20 = 0" not in tr_sql
    assert "line_ordinal % 20" not in tr_sql

    sh_client = _RecordingCHClient(
        lambda sql, _p: (
            [{"n": 10001}]
            if "SELECT count() AS n" in sql
            else [
                {
                    "edge_pop": "SJC",
                    "shield_pop": "IAD",
                    "requests": 100,
                    "p50_ms": 10.0,
                    "p95_ms": 20.0,
                    "p99_ms": 30.0,
                }
            ]
        )
    )
    sh_svc = HighScaleService(service_id="svc-sh", client=sh_client, cursor_secret=b"s", request_watermark=None)
    _shielding_analysis(sh_svc, start_7d, end, None)
    sh_join_sql = sh_client.calls[1][0]
    assert "lower(custom_fields['edge'])" not in sh_join_sql
    assert "custom_fields['edge'] IN ('true', '1', 'True', 'TRUE')" in sh_join_sql
    assert "cityHash64" not in sh_join_sql
    assert "custom_fields['rid'] != ''" in sh_join_sql
    assert "event_timestamp >= toDateTime(" in sh_join_sql
    assert "count() * 100 AS requests" in sh_join_sql
    assert "ifNotFinite(" in sh_join_sql

    sparse_client = _RecordingCHClient(
        lambda sql, _p: (
            [{"n": 18}]
            if "SELECT count() AS n" in sql
            else [
                {
                    "edge_pop": "CHI",
                    "shield_pop": "IAD",
                    "requests": 18,
                    "p50_ms": 23.0,
                    "p95_ms": 120.0,
                    "p99_ms": 120.0,
                }
            ]
        )
    )
    sparse_svc = HighScaleService(
        service_id="svc-sh-sparse", client=sparse_client, cursor_secret=b"s", request_watermark=None
    )
    _shielding_analysis(sparse_svc, start_7d, end, None)
    _shielding_analysis(sparse_svc, start_24h, end, None)
    sparse_join_sql_7d = sparse_client.calls[1][0]
    sparse_join_sql_24h = sparse_client.calls[3][0]
    assert "cityHash64" not in sparse_join_sql_7d
    assert "count() * 1 AS requests" in sparse_join_sql_7d
    assert "cityHash64" not in sparse_join_sql_24h
    assert "count() * 1 AS requests" in sparse_join_sql_24h


def test_insights_baseline_sampling_pushed_pre_filters_and_standalone_fixes() -> None:
    assert _baseline_sample_stride(12.0) == 1
    assert _baseline_sample_stride(24.0) == 4
    assert _baseline_sample_stride(48.0) == 6
    assert _baseline_sample_stride(168.0) == 8

    present = {
        "url",
        "elapsed",
        "status",
        "resp_bytes",
        "resp_header_content_encoding",
        "pop",
        "server_region",
        "ottfb",
        "oconnect_ms",
        "city",
        "region",
        "country",
        "ip",
        "req_header_bytes",
        "conn_requests",
        "edge_sid",
        "referer",
        "asn",
        "metro",
        "ploss",
        "rtt_var",
        "retrans",
        "tcp_rtt",
        "delivery_rate",
        "ja4",
        "p_type",
        "tls_ciphers_sha",
    }

    sample_clause = (
        "event_timestamp >= {window_start:DateTime64(3)} OR intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0"
    )
    lat_sql, _ = _build_latency_dim(
        {"pop_latency_regression"}, present=present, rollup_span=None, filter_clause="", baseline_hours=168.0
    )
    assert sample_clause in lat_sql
    assert "countIf(is_b) * 8 AS b_total" in lat_sql

    url_sql, _ = _build_url_perf(
        {"latency_regression", "payload_compression_regression"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
    )
    assert sample_clause in url_sql
    assert "countIf(is_b AND elapsed IS NOT NULL) * 8 AS l_b_total" in url_sql

    origin_sql, _ = _build_origin_perf(
        {"origin_latency_spike", "timeout_split"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
    )
    assert sample_clause in origin_sql
    assert "custom_fields['ottfb'] != ''" in origin_sql
    assert "countIf(is_b AND oconnect_ms IS NOT NULL) * 8 AS ts_b_total" in origin_sql

    asn_sql, _ = _build_network_asn(
        {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
    )
    assert sample_clause in asn_sql
    assert "countIf(is_b) * 8 AS nah_b_total" in asn_sql

    ip_out_sql, _ = _build_ip_outlier(
        {"request_size_anomaly", "connection_abuse"}, present=present, rollup_span=None, filter_clause=""
    )
    assert "INNER JOIN win AS w ON b.raw_ip = w.raw_ip" in ip_out_sql
    assert "win_cands AS (" not in ip_out_sql
    assert "WITH win AS (" in ip_out_sql
    assert ip_out_sql.count("FROM request_facts") == 2
    ip_out_win, ip_out_base = ip_out_sql.split(") SELECT ", 1)
    assert ip_out_win.count("toInt64OrZero(custom_fields['req_header_bytes'])") == 1
    assert ip_out_base.count("toInt64OrZero(custom_fields['req_header_bytes'])") == 1
    assert ip_out_win.count("toInt64OrNull(custom_fields['conn_requests'])") == 1
    assert ip_out_base.count("toInt64OrNull(custom_fields['conn_requests'])") == 1
    for branch in (ip_out_win, ip_out_base):
        branch_pre, branch_where = branch.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in branch_pre
        assert "batch_id" in branch_where or "high_scale_batch_publications" in branch_where
        assert "client_ip != ''" in branch_pre
    assert "intDiv(toUnixTimestamp(event_timestamp)" not in ip_out_sql

    ip_abuse_sql, _ = _build_ip_abuse(
        {"content_discovery", "session_harvesting"}, present=present, rollup_span=None, filter_clause=""
    )
    assert ip_abuse_sql.index("client_ip IN (SELECT client_ip") < ip_abuse_sql.index("FROM base")
    assert "intDiv(toUnixTimestamp(event_timestamp)" not in ip_abuse_sql

    fp_sql, _ = _build_fingerprint_spread(
        {"botnet_grouping", "cipher_spread"}, present=present, rollup_span=None, filter_clause=""
    )
    assert fp_sql.index("IN (SELECT custom_fields['ja4']") < fp_sql.index("FROM base")
    assert "intDiv(toUnixTimestamp(event_timestamp)" not in fp_sql

    crawler_sql = _base_sql(DETECTIONS["crawler_disparity"], "crawler_disparity")
    assert "FROM base WHERE is_w" not in crawler_sql
    assert "event_timestamp >= {window_start:DateTime64(3)}" in crawler_sql

    low_slow_sql = _base_sql(DETECTIONS["low_and_slow"], "low_and_slow")
    assert "uniqCombined(url)" in low_slow_sql
    assert "uniqExact(url)" not in low_slow_sql

    shield_sql = _base_sql(DETECTIONS["shield_path_degradation"], "shield_path_degradation")
    assert "custom_fields['ottfb'] != ''" in shield_sql


def test_background_insights_throttles_clickhouse_max_threads(monkeypatch: pytest.MonkeyPatch) -> None:
    assert "max_threads" in _QUERY_SETTINGS
    hs_evaluator._INSIGHTS_CACHE.clear()
    hs_evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    hs_evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    hs_evaluator._INSIGHTS_LAST_RESULT.clear()
    hs_evaluator._INSIGHTS_REFRESH_FAILURES.clear()

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            return [{"earliest": datetime(2026, 11, 1, 0, 0, tzinfo=UTC), "window_total": 1000, "hours": []}]
        if "/* insight:fields */" in sql:
            return [{"fields": ["status", "elapsed", "pop"]}]
        return []

    client = _RecordingCHClient(_handler)
    service = HighScaleService(service_id="svc-bg-threads", client=client, cursor_secret=b"s", request_watermark=None)
    req = SimpleNamespace(window_size_hrs=24, baseline_hours=168, filters=None)

    hs_evaluator.insights_endpoint(service, req, None, None, force_refresh=True)
    assert client.calls
    for _, _, call_settings in client.calls:
        assert call_settings is not None
        assert call_settings.get("max_threads") == hs_evaluator._BACKGROUND_QUERY_MAX_THREADS


def test_shielding_analysis_pk_time_windows_padded_edge_tiers_and_hash_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import re

    from backend.high_scale import network as hs_network

    range_re = re.compile(
        r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)"
    )
    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)

    for days, expected_stride in ((7, 100), (14, 500), (20, 1000), (30, 1000)):
        _clear_network_caches()
        start = end - timedelta(days=days)
        client = _RecordingCHClient(
            lambda sql, _p: (
                [{"n": 10_001}]
                if "SELECT count() AS n" in sql
                else [
                    {
                        "edge_pop": "SJC",
                        "shield_pop": "IAD",
                        "requests": expected_stride,
                        "p50_ms": 10.0,
                        "p95_ms": 20.0,
                        "p99_ms": 30.0,
                    }
                ]
            )
        )
        svc = HighScaleService(
            service_id=f"svc-sh-pk-{days}d", client=client, cursor_secret=b"s", request_watermark=None
        )
        _shielding_analysis(svc, start, end, None)
        join_sql = next(sql for sql, _, _ in client.calls if "INNER JOIN" in sql)
        assert "cityHash64" not in join_sql
        edge_part, shield_part = join_sql.split("INNER JOIN", 1)
        shield_wins = [(int(a), int(b)) for a, b in range_re.findall(shield_part)]
        edge_wins = [(int(a), int(b)) for a, b in range_re.findall(edge_part)]
        assert 1 <= len(shield_wins) <= 16
        assert edge_wins
        start_ts, end_ts = int(start.timestamp()), int(end.timestamp())
        sampled_s = sum(b - a for a, b in shield_wins)
        raw_scale = (end_ts - start_ts) / sampled_s
        expected_scale = int(round(raw_scale)) if abs(raw_scale - round(raw_scale)) < 1e-6 else round(raw_scale, 4)
        assert f"count() * {expected_scale} AS requests" in join_sql
        expected_edge: list[tuple[int, int]] = []
        for lo, hi in shield_wins:
            p_lo, p_hi = max(start_ts, lo - 60), min(end_ts, hi + 60)
            if expected_edge and p_lo <= expected_edge[-1][1]:
                expected_edge[-1] = (expected_edge[-1][0], max(expected_edge[-1][1], p_hi))
            else:
                expected_edge.append((p_lo, p_hi))
        assert edge_wins == expected_edge

    # Sparse 30d traffic stays exact (no PK window sampling or cityHash64).
    _clear_network_caches()
    start_30d = end - timedelta(days=30)
    sparse_client = _RecordingCHClient(
        lambda sql, _p: (
            [{"n": 18, "prids": [f"r-{i}" for i in range(18)]}]
            if "SELECT count() AS n" in sql
            else [
                {
                    "edge_pop": "CHI",
                    "shield_pop": "IAD",
                    "requests": 18,
                    "p50_ms": 15.0,
                    "p95_ms": 25.0,
                    "p99_ms": 30.0,
                }
            ]
        )
    )
    sparse_svc = HighScaleService(
        service_id="svc-sh-pk-30d-sparse", client=sparse_client, cursor_secret=b"s", request_watermark=None
    )
    _shielding_analysis(sparse_svc, start_30d, end, None)
    sparse_join_sql = next(sql for sql, _, _ in sparse_client.calls if "INNER JOIN" in sql)
    assert "cityHash64" not in sparse_join_sql
    assert "event_timestamp >= toDateTime(" not in sparse_join_sql
    assert "count() * 1 AS requests" in sparse_join_sql

    # Hash fallback preserves rid != '' before cityHash64(...) % stride when PK windows are unavailable.
    _clear_network_caches()
    start_7d = end - timedelta(days=7)
    monkeypatch.setattr(hs_network, "_network_time_sample_windows", lambda *_a, **_kw: [])
    fb_client = _RecordingCHClient(
        lambda sql, _p: (
            [{"n": 10_001}]
            if "SELECT count() AS n" in sql
            else [
                {
                    "edge_pop": "SJC",
                    "shield_pop": "IAD",
                    "requests": 100,
                    "p50_ms": 10.0,
                    "p95_ms": 20.0,
                    "p99_ms": 30.0,
                }
            ]
        )
    )
    fb_svc = HighScaleService(service_id="svc-sh-fb", client=fb_client, cursor_secret=b"s", request_watermark=None)
    _shielding_analysis(fb_svc, start_7d, end, None)
    fb_join_sql = next(sql for sql, _, _ in fb_client.calls if "INNER JOIN" in sql)
    assert fb_join_sql.index("custom_fields['rid'] != ''") < fb_join_sql.index("cityHash64(custom_fields['rid']) % 100")
    assert "cityHash64(custom_fields['prid']) % 100 = 0" in fb_join_sql
    assert "count() * 100 AS requests" in fb_join_sql


def test_shielding_analysis_padded_boundary_join_parity_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("chdb")
    import json
    import re

    from chdb.session import Session

    from backend.high_scale import network as hs_network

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

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    start_7d = end - timedelta(days=7)
    # Use window[1] (offset > 0) so w_lo - 30s and w_lo - 90s stay inside [start_7d, end).
    w0_lo, w0_hi = hs_network._network_time_sample_windows(100, start=start_7d, end=end)[1]

    def _ts(epoch_s: int) -> str:
        return datetime.fromtimestamp(epoch_s, tz=UTC).strftime("%Y-%m-%d %H:%M:%S")

    fact_rows = [
        # Inside window: included (overhead = 20ms)
        (_ts(w0_lo + 10), "true", "rid", "pair-in", "SJC", "30000"),
        (_ts(w0_lo + 11), "false", "prid", "pair-in", "IAD", "10000"),
        # Edge 30s before w0_lo, shield 5s inside w0: included via ±60s edge padding (overhead = 40ms)
        (_ts(w0_lo - 30), "true", "rid", "pair-cross-in", "SJC", "50000"),
        (_ts(w0_lo + 5), "false", "prid", "pair-cross-in", "IAD", "10000"),
        # Shield 30s after w0_hi: excluded (shield_sub is unpadded)
        (_ts(w0_hi - 5), "true", "rid", "pair-shield-out", "SJC", "90000"),
        (_ts(w0_hi + 30), "false", "prid", "pair-shield-out", "IAD", "10000"),
        # Edge 90s before w0_lo: excluded (outside ±60s edge padding)
        (_ts(w0_lo - 90), "true", "rid", "pair-edge-far", "SJC", "80000"),
        (_ts(w0_lo + 5), "false", "prid", "pair-edge-far", "IAD", "10000"),
    ]

    with Session() as db:
        db.query("SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'")
        db.query(
            """
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UInt64,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES ('svc-sh-par', 'request', '1', 1, 'visible', 1);
            CREATE TABLE request_facts
                (service_id String, event_timestamp DateTime64(3), batch_id UInt64,
                 publication_state String, custom_fields Map(String, String))
                ENGINE = MergeTree ORDER BY (service_id, event_timestamp);
            """
        )
        values_sql = [
            f"('svc-sh-par', '{ts}', 1, 'visible', map('edge', '{edge}', '{id_key}', '{id_val}', 'pop', '{pop}', 'ottfb', '{ottfb}'))"
            for ts, edge, id_key, id_val, pop, ottfb in fact_rows
        ]
        db.query(f"INSERT INTO request_facts VALUES {', '.join(values_sql)}")

        def _handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            if "SELECT count() AS n" in sql:
                return [{"n": 10_001}]
            out = str(db.query(_bind(sql, params), "JSONEachRow"))
            return [json.loads(line) for line in out.splitlines() if line.strip()]

        client = _RecordingCHClient(_handler)
        svc = HighScaleService(service_id="svc-sh-par", client=client, cursor_secret=b"s", request_watermark=None)
        resp = _shielding_analysis(svc, start_7d, end, None)
        assert resp.has_data is True
        assert len(resp.rows) == 1
        row = resp.rows[0]
        assert (row.edge_pop, row.shield_pop, row.requests) == ("SJC", "IAD", 200)
        assert (row.p50_ms, row.p95_ms, row.p99_ms) == (20.0, 40.0, 40.0)


def test_shielding_analysis_post_join_hop_us_and_exact_bounds_parity_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("chdb")
    import json
    import re

    from chdb.session import Session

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

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start = datetime(2026, 9, 9, 0, 0, tzinfo=UTC)
    end = datetime(2026, 9, 16, 0, 0, tzinfo=UTC)
    ts_in = "2026-09-15 12:00:00"
    ts_in_1 = "2026-09-15 12:00:05"
    ts_unmatched = "2026-09-10 00:00:00"

    fact_rows = [
        # Valid ottfb (30ms - 10ms = 20ms)
        (
            ts_in,
            "true",
            "rid",
            "p-ottfb",
            "SJC",
            "map('edge', 'true', 'rid', 'p-ottfb', 'pop', 'SJC', 'ottfb', '30000', 'ttfb', '9')",
        ),
        (
            ts_in,
            "false",
            "prid",
            "p-ottfb",
            "IAD",
            "map('edge', 'false', 'prid', 'p-ottfb', 'pop', 'IAD', 'ottfb', '10000')",
        ),
        # ottfb='0' must NOT fall back to ttfb (0ms - 0ms = 0ms)
        (
            ts_in,
            "true",
            "rid",
            "p-zero",
            "SJC",
            "map('edge', 'true', 'rid', 'p-zero', 'pop', 'SJC', 'ottfb', '0', 'ttfb', '9')",
        ),
        (ts_in, "false", "prid", "p-zero", "IAD", "map('edge', 'false', 'prid', 'p-zero', 'pop', 'IAD', 'ottfb', '0')"),
        # invalid ottfb falls back to ttfb * 1e6 (0.04s = 40ms - 10ms = 30ms)
        (
            ts_in_1,
            "true",
            "rid",
            "p-bad",
            "SJC",
            "map('edge', 'true', 'rid', 'p-bad', 'pop', 'SJC', 'ottfb', 'bad', 'ttfb', '0.04')",
        ),
        (
            ts_in_1,
            "false",
            "prid",
            "p-bad",
            "IAD",
            "map('edge', 'false', 'prid', 'p-bad', 'pop', 'IAD', 'ottfb', '10000')",
        ),
        # empty ottfb falls back to ttfb * 1e6 (0.05s = 50ms - 10ms = 40ms)
        (
            ts_in_1,
            "true",
            "rid",
            "p-ttfb",
            "SJC",
            "map('edge', 'true', 'rid', 'p-ttfb', 'pop', 'SJC', 'ottfb', '', 'ttfb', '0.05')",
        ),
        (
            ts_in_1,
            "false",
            "prid",
            "p-ttfb",
            "IAD",
            "map('edge', 'false', 'prid', 'p-ttfb', 'pop', 'IAD', 'ottfb', '10000')",
        ),
        # both empty -> NULL ignored by quantilesTDigest
        (
            ts_in_1,
            "true",
            "rid",
            "p-null",
            "SJC",
            "map('edge', 'true', 'rid', 'p-null', 'pop', 'SJC', 'ottfb', '', 'ttfb', '')",
        ),
        (
            ts_in_1,
            "false",
            "prid",
            "p-null",
            "IAD",
            "map('edge', 'false', 'prid', 'p-null', 'pop', 'IAD', 'ottfb', '10000')",
        ),
        # unmatched edge row far outside shield burst
        (
            ts_unmatched,
            "true",
            "rid",
            "p-miss",
            "SJC",
            "map('edge', 'true', 'rid', 'p-miss', 'pop', 'SJC', 'ottfb', 'not-a-float')",
        ),
    ]

    with Session() as db:
        db.query("SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'")
        db.query(
            """
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UInt64,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES ('svc-sh-hop', 'request', '1', 1, 'visible', 1);
            CREATE TABLE request_facts
                (service_id String, event_timestamp DateTime64(3), batch_id UInt64,
                 publication_state String, custom_fields Map(String, String))
                ENGINE = MergeTree ORDER BY (service_id, event_timestamp);
            """
        )
        values_sql = [f"('svc-sh-hop', '{ts}', 1, 'visible', {cf_expr})" for ts, _, _, _, _, cf_expr in fact_rows]
        db.query(f"INSERT INTO request_facts VALUES {', '.join(values_sql)}")

        def _handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            out = str(db.query(_bind(sql, params), "JSONEachRow"))
            return [json.loads(line) for line in out.splitlines() if line.strip()]

        client = _RecordingCHClient(_handler)
        svc = HighScaleService(service_id="svc-sh-hop", client=client, cursor_secret=b"s", request_watermark=None)
        resp = _shielding_analysis(svc, start, end, None)
        assert resp.has_data is True
        assert len(resp.rows) == 1
        row = resp.rows[0]
        assert (row.edge_pop, row.shield_pop, row.requests) == ("SJC", "IAD", 5)
        assert row.p50_ms == pytest.approx(20.0, abs=0.5)
        assert row.p95_ms == pytest.approx(40.0, abs=1.0)
        assert row.p99_ms == pytest.approx(40.0, abs=1.0)


def test_shielding_analysis_per_hour_windows_and_null_hop_us_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("chdb")
    import json
    import re

    from chdb.session import Session

    from backend.high_scale import network as hs_network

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

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start = datetime(2026, 9, 1, 0, 0, tzinfo=UTC)
    end = datetime(2026, 10, 1, 0, 0, tzinfo=UTC)
    h2 = datetime(2026, 9, 5, 2, 10, tzinfo=UTC)
    h10 = datetime(2026, 9, 20, 10, 20, tzinfo=UTC)
    h2_ts = int(h2.timestamp())
    h10_ts = int(h10.timestamp())

    # 520 distinct prids (>500 cap) split across two distant hours, including NULL hop_us shield rows.
    rows_sql: list[str] = []
    for i in range(260):
        pid = f"p-h2-{i}"
        e_ts = (h2 + timedelta(seconds=i % 30)).strftime("%Y-%m-%d %H:%M:%S")
        s_ts = (h2 + timedelta(seconds=i % 30)).strftime("%Y-%m-%d %H:%M:%S")
        s_cf = (
            f"map('edge', 'false', 'prid', '{pid}', 'pop', 'IAD', 'ottfb', '', 'ttfb', '')"
            if i < 10
            else f"map('edge', 'false', 'prid', '{pid}', 'pop', 'IAD', 'ottfb', '10000')"
        )
        rows_sql.append(
            f"('svc-sh-hr', '{e_ts}', 1, 'visible', map('edge', 'true', 'rid', '{pid}', 'pop', 'SJC', 'ottfb', '30000'))"
        )
        rows_sql.append(f"('svc-sh-hr', '{s_ts}', 1, 'visible', {s_cf})")
    for i in range(260):
        pid = f"p-h10-{i}"
        e_ts = (h10 + timedelta(seconds=i % 30)).strftime("%Y-%m-%d %H:%M:%S")
        s_ts = (h10 + timedelta(seconds=i % 30)).strftime("%Y-%m-%d %H:%M:%S")
        rows_sql.append(
            f"('svc-sh-hr', '{e_ts}', 1, 'visible', map('edge', 'true', 'rid', '{pid}', 'pop', 'SJC', 'ottfb', '30000'))"
        )
        rows_sql.append(
            f"('svc-sh-hr', '{s_ts}', 1, 'visible', map('edge', 'false', 'prid', '{pid}', 'pop', 'IAD', 'ottfb', '10000'))"
        )

    with Session() as db:
        db.query("SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'")
        db.query(
            """
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UInt64,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES ('svc-sh-hr', 'request', '1', 1, 'visible', 1);
            CREATE TABLE request_facts
                (service_id String, event_timestamp DateTime64(3), batch_id UInt64,
                 publication_state String, custom_fields Map(String, String))
                ENGINE = MergeTree ORDER BY (service_id, event_timestamp);
            """
        )
        db.query(f"INSERT INTO request_facts VALUES {', '.join(rows_sql)}")

        def _handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            if "/* hs_network:window_rows_plan */" in sql:
                return []
            if "/* hs_network:window_rows */" in sql:
                return [{"total_rows": len(rows_sql)}]
            out = str(db.query(_bind(sql, params), "JSONEachRow"))
            return [json.loads(line) for line in out.splitlines() if line.strip()]

        client = _RecordingCHClient(_handler)
        svc = HighScaleService(service_id="svc-sh-hr", client=client, cursor_secret=b"s", request_watermark=None)
        resp1 = _shielding_analysis(svc, start, end, None)
        resp2 = _shielding_analysis(svc, start, end, None)

    assert resp1.has_data is True
    assert resp1.rows == resp2.rows
    assert len(resp1.rows) == 1
    assert (resp1.rows[0].edge_pop, resp1.rows[0].shield_pop, resp1.rows[0].requests) == ("SJC", "IAD", 520)
    assert resp1.rows[0].p50_ms == pytest.approx(20.0, abs=0.5)

    probe_calls = [call[0] for call in client.calls if "SELECT count() AS n" in call[0]]
    assert len(probe_calls) == 1
    assert "hr_lo_map" in probe_calls[0]
    assert "hr_hi_map" in probe_calls[0]
    join_calls = [call[0] for call in client.calls if "INNER JOIN" in call[0]]
    assert len(join_calls) == 2
    for join_sql in join_calls:
        assert "shield_prid_0" not in join_sql
        assert "hop_us IS NOT NULL" not in join_sql
        edge_part, shield_part = join_sql.split("INNER JOIN", 1)
        assert f"toDateTime({h2_ts}, 'UTC')" in shield_part
        assert f"toDateTime({h10_ts}, 'UTC')" in shield_part
        assert f"toDateTime({h2_ts - 60}, 'UTC')" in edge_part
        assert f"toDateTime({h10_ts - 60}, 'UTC')" in edge_part
        assert " OR " in shield_part
        assert " OR " in edge_part

    # >64 disjoint spans collapse smallest gaps while keeping the huge zero-shield gap unmerged.
    sparse = [(i * 1000, i * 1000 + 10) for i in range(40)] + [
        (1_000_000 + i * 1000, 1_000_000 + i * 1000 + 10) for i in range(40)
    ]
    collapsed = hs_network._collapse_shield_windows(sparse)
    assert len(collapsed) == hs_network._SHIELD_MAX_TIME_WINDOWS
    assert any(collapsed[i + 1][0] - collapsed[i][1] > 900_000 for i in range(len(collapsed) - 1))
