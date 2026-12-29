from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale import rum as hs_rum
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.batches import (
    DETECTION_BATCHES,
    _build_latency_dim,
    _build_origin_perf,
)
from backend.high_scale.insights.sql_queries import (
    _CRAWLER_UA_NEEDLES,
    _PROBE_PREWHERE,
    COLUMNS,
    DETECTIONS,
    _base_sql,
    crawler_disparity_site_total_sql,
)
from backend.high_scale.network import (
    _network_json_cache,
    _network_memo,
    _network_model_cache,
    get_pop_health,
    network_quality,
)
from backend.high_scale.sampling import clickhouse_sample_weight_sql
from backend.models.analytics import InsightsRequest, NetworkQualityRequest
from backend.utils.bounded_cache import CacheRegistry
from tests.high_scale._ch_test_helpers import RecordingCHClient as _RecordingCHClient

pytestmark = pytest.mark.no_postgres


def test_raw_standalone_detections_are_not_fused_into_group_raw_standalone(monkeypatch: pytest.MonkeyPatch) -> None:
    fields = [
        "timestamp",
        "url",
        "country",
        "status",
        "ua",
        "referer",
        "ip",
        "resp_bytes",
        "ottfb",
        "pop",
        "rid",
        "prid",
        "edge",
    ]
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: fields)
    monkeypatch.setattr("backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {"SJC": (37.36, -121.93)})

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            return [
                {
                    "earliest": datetime.now(UTC) - timedelta(days=10),
                    "window_total": 1000,
                    "hours": [],
                    "captured": ALL_CAPTURED,
                    "insight_mask": insight_capture_mask(fields),
                }
            ]
        return []

    client = _RecordingCHClient(_handler)
    service = SimpleNamespace(service_id="svc-unfuse", client=client)
    req = InsightsRequest(window_size_hrs=24, baseline_hours=168)
    evaluator.insights_endpoint(service, req, None, None)  # type: ignore[arg-type]

    sqls = [sql for sql, _, _ in client.calls]
    assert not any("/* insight:group_raw_standalone */" in s for s in sqls)
    joined = "\n".join(sqls)
    assert "crawler_disparity_candidates" in joined
    assert "stale_browser_version" in joined
    assert "shield_path_degradation" in joined


def test_batch_network_asn_candidates_latency_dim_and_origin_perf_prewhere() -> None:
    nasn_batch = next(b for b in DETECTION_BATCHES if b.name == "network_asn")
    assert nasn_batch.build_candidates_sql is not None
    assert nasn_batch.parse_candidates is not None

    present = {
        "asn",
        "metro",
        "ploss",
        "rtt_var",
        "retrans",
        "tcp_rtt",
        "country",
        "delivery_rate",
        "elapsed",
        "ottfb",
        "url",
        "oconnect_ms",
    }
    active_nasn = {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"}
    cand_sql = nasn_batch.build_candidates_sql(active_nasn, present=present, rollup_span=None, filter_clause="")
    assert "/* insight:batch_network_asn_candidates */" in cand_sql
    assert "GROUP BY GROUPING SETS ((asn), (asn, metro), (metro))" in cand_sql
    assert "countIf(is_nah) AS nah_cnt" in cand_sql
    assert "countIf(is_amp) AS amp_cnt" in cand_sql
    assert "countIf(is_mdd) AS mdd_cnt" in cand_sql
    assert "g_asn = 0 AND g_metro = 1 AND nah_cnt >= 50" in cand_sql
    assert "g_asn = 0 AND g_metro = 0 AND amp_cnt >= 20" in cand_sql
    assert "g_asn = 1 AND g_metro = 0 AND mdd_cnt >= 20" in cand_sql
    assert "LIMIT 501 BY kind" in cand_sql
    assert nasn_batch.parse_candidates(active_nasn, []) is None

    parsed = nasn_batch.parse_candidates(active_nasn, [{"kind": "asn", "k": "7922"}, {"kind": "metro", "k": "501"}])
    assert parsed == {"asn": ["7922"], "metro": ["501"]}
    c_params: dict[str, Any] = {}
    built_sql, _ = nasn_batch.build_sql(
        active_nasn,
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        candidates=parsed,
        candidate_params=c_params,
    )
    prewhere = re.search(r"FROM request_facts PREWHERE (.*?) SELECT ", built_sql)
    assert prewhere is not None
    assert "custom_fields['asn'] IN JSONExtract({cand_asn_0:String}, 'Array(String)')" in prewhere.group(1)
    assert "custom_fields['metro'] IN JSONExtract({cand_metro_0:String}, 'Array(String)')" in prewhere.group(1)
    assert "7922" in json.loads(c_params["cand_asn_0"]) and "501" in json.loads(c_params["cand_metro_0"])

    lat_sql, _ = _build_latency_dim(
        {"pop_latency_regression"}, present=present, rollup_span=None, filter_clause="", baseline_hours=168.0
    )
    lat_pre = re.search(r"FROM request_facts PREWHERE (.*?) WHERE ", lat_sql)
    assert lat_pre is not None and "custom_fields['elapsed'] != ''" in lat_pre.group(1)

    orig_batch = next(b for b in DETECTION_BATCHES if b.name == "origin_perf")
    assert orig_batch.build_candidates_sql is not None
    assert orig_batch.parse_candidates is not None
    assert orig_batch.parse_candidates({"origin_latency_spike", "timeout_split"}, []) is None
    orig_sql, _ = _build_origin_perf(
        {"origin_latency_spike", "timeout_split"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
    )
    orig_pre = re.search(r"FROM request_facts PREWHERE (.*?) WHERE (.*?) AND \(ottfb", orig_sql)
    assert orig_pre is not None
    assert "custom_fields['ottfb'] != ''" in orig_pre.group(1)
    assert "batch_id IN (" not in orig_pre.group(1)
    assert "batch_id IN (" in orig_pre.group(2)


def test_standalone_crawler_stale_shield_use_baseline_sampling_and_window_guards() -> None:
    sample_weight = clickhouse_sample_weight_sql()
    sample_clause = (
        "event_timestamp >= {window_start:DateTime64(3)} OR intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0"
    )

    crawler_sql = _base_sql(DETECTIONS["crawler_disparity"], "crawler_disparity", baseline_hours=168.0)
    assert sample_clause in crawler_sql
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) % 4 = 0" not in crawler_sql
    assert "countIf(is_b) * 8 AS b_cnt" in crawler_sql
    assert "sumIf(bot_resp_bytes, is_b AND is_bot_ua) * 8 AS b_b" in crawler_sql
    assert crawler_sql.count("FROM base") == 1
    assert "GROUP BY GROUPING SETS" in crawler_sql
    assert "HAVING (g_bot = 0 AND bot_stem != '' AND w_cnt >= 50) OR (g_ref = 0 AND ref_stem != '')" in crawler_sql

    stale_sql = _base_sql(DETECTIONS["stale_browser_version"], "stale_browser_version", baseline_hours=168.0)
    assert sample_clause in stale_sql
    assert "countIf(event_timestamp >= {window_start:DateTime64(3)}) AS w_reqs" in stale_sql
    assert "countIf(event_timestamp < {window_start:DateTime64(3)}) * 8 AS b_reqs" in stale_sql
    assert f"sumIf({sample_weight}, event_timestamp >= {{window_start:DateTime64(3)}}) AS w_guard_reqs" in stale_sql
    assert "sum(w_guard_reqs) >= 500" in stale_sql
    assert (
        r"AND _chrome_ver IN (SELECT extract(custom_fields['ua'], 'Chrome/([0-9]+)\.') "
        "FROM request_facts PREWHERE "
    ) in stale_sql
    assert f"GROUP BY 1 HAVING sum({sample_weight}) >= 500)" in stale_sql

    shield_sql = _base_sql(DETECTIONS["shield_path_degradation"], "shield_path_degradation", baseline_hours=168.0)
    assert sample_clause in shield_sql
    assert "GROUP BY custom_fields['pop']" not in shield_sql
    assert " LIMIT 1)) > 0" in shield_sql


def test_history_cache_is_registered_and_reused_for_identical_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["status", "url"])
    cache = evaluator._INSIGHTS_HISTORY_CACHE
    assert "high_scale.insights._INSIGHTS_HISTORY_CACHE" in CacheRegistry.names()
    assert cache.maxsize == 128
    assert cache.ttl_seconds == 60.0
    cache.clear()

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            return [{"earliest": datetime.now(UTC) - timedelta(days=2), "window_total": 100, "hours": []}]
        if "/* insight:fields */" in sql:
            return [{"fields": ["status", "url"]}]
        return []

    client = _RecordingCHClient(_handler)
    service = SimpleNamespace(service_id="svc-hist-cache", client=client)
    req = InsightsRequest(window_size_hrs=24, baseline_hours=24)

    end = (datetime.now(UTC) - timedelta(minutes=1)).isoformat()
    evaluator.insights_endpoint(service, req, None, end)  # type: ignore[arg-type]
    evaluator.insights_endpoint(service, req, None, end)  # type: ignore[arg-type]
    history_calls = [s for s, _, _ in client.calls if "/* insight:history */" in s]
    assert len(history_calls) == 1


def test_force_refresh_non_hs_service_also_applies_background_max_threads(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["status", "url"])

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            return [{"earliest": datetime.now(UTC) - timedelta(days=2), "window_total": 100, "hours": []}]
        if "/* insight:fields */" in sql:
            return [{"fields": ["status", "url"]}]
        return []

    client = _RecordingCHClient(_handler)
    service = SimpleNamespace(service_id="svc-bg-nonhs", client=client)
    req = InsightsRequest(window_size_hrs=24, baseline_hours=24)
    evaluator.insights_endpoint(service, req, None, None, force_refresh=True)  # type: ignore[arg-type]
    assert client.calls
    for _, _, settings in client.calls:
        assert settings is not None
        assert settings.get("max_threads") == evaluator._BACKGROUND_QUERY_MAX_THREADS


def test_rum_analytics_constrains_req_edge_with_rum_vitals_prewhere() -> None:
    class _RumClient:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            self.calls.append(sql)
            if "rum_analytics_counts" in sql:
                return [{"beacons": 1, "pageviews": 1, "interactions": 0, "errors": 0, "sampled": 0}]
            return []

    client = _RumClient()
    svc = HighScaleService("svc-rum-ch", client, b"secret", None)
    hs_rum.rum_analytics(svc, "2026-11-25T00:00:00Z", "2026-11-26T00:00:00Z")
    sql = next(s for s in client.calls if "rum_analytics_slowest" in s)
    assert "FROM request_facts PREWHERE " in sql
    assert "_cf_rid IN (SELECT req_id FROM rum_vitals_facts PREWHERE " in sql


def test_network_prewhere_filtered_pop_sampling_and_bundle_concurrency(monkeypatch: pytest.MonkeyPatch) -> None:
    _network_memo.cache.clear()
    _network_model_cache.clear()
    _network_json_cache.clear()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 26, 0, 0, tzinfo=UTC)
    start = end - timedelta(hours=24)

    client = _RecordingCHClient(
        lambda sql, _p: (
            [
                {
                    "pop": "SJC",
                    "requests": 100,
                    "errors": 1,
                    "p50_rtt_us": 10000.0,
                    "p95_ttfb_ms": 20.0,
                    "cache_hits": 80,
                    "bandwidth_bytes": 1000,
                }
            ]
            if "FROM request_facts" in sql
            else []
        )
    )
    svc = HighScaleService("svc-pop-flt", client, b"s", None)
    get_pop_health(svc, start, end, filters={"country": {"mode": "include", "values": ["US"]}})
    pop_flt_sql = next(s for s, _, _ in client.calls if "FROM request_facts" in s)
    assert "event_timestamp >= toDateTime(" in pop_flt_sql

    _network_memo.cache.clear()
    client.calls.clear()
    client._handler = lambda sql, _p: (
        [
            {"dimension": "country", "label": "US", "rtt_ms": 20.0, "reqs": 100},
            {"dimension": "asn", "label": "13335", "rtt_ms": 20.0, "reqs": 100},
        ]
        if "FROM network_minute_dimensions" in sql and "/* network:v2_coverage */" not in sql
        else [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 200
    )
    network_quality(svc, NetworkQualityRequest(), start.isoformat(), end.isoformat())
    dims_sql = next(
        s for s, _, _ in client.calls if "FROM network_minute_dimensions" in s and "/* network:v2_coverage */" not in s
    )
    assert "FROM network_minute_dimensions PREWHERE " in dims_sql
    assert "request_facts" not in dims_sql
    assert "tcp_rtt_count > 0" in dims_sql
    region_sql = next(s for s, _, _ in client.calls if "'region' AS dimension" in s)
    assert "custom_fields['tcp_rtt'] != '0'" in region_sql
    scatter_sql = next(s for s, _, _ in client.calls if "AS ttfb_ms" in s)
    assert "custom_fields['tcp_rtt'] != '0'" in scatter_sql
    assert "custom_fields['ttfb'] != '0'" in scatter_sql


def test_r26_crawler_request_size_and_low_and_slow_sql_optimizations() -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)

    crawler_sql = _base_sql(
        DETECTIONS["crawler_disparity"],
        "crawler_disparity",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    crawler_base = crawler_sql.split("base AS (", 1)[1].split("FROM request_facts", 1)[0]
    crawler_prewhere = crawler_sql.split("PREWHERE ", 1)[1].split(", pre AS (", 1)[0]
    crawler_pre = crawler_sql.split("pre AS (", 1)[1].split("tagged AS (", 1)[0]
    crawler_tagged = crawler_sql.split("tagged AS (", 1)[1].split("classified AS (", 1)[0]

    assert crawler_base.count(f"multiSearchAnyCaseInsensitive(custom_fields['ua'], {_CRAWLER_UA_NEEDLES})") == 1
    assert "AS is_bot_ua" in crawler_base
    assert (
        "if(is_bot_ua AND custom_fields['resp_bytes'] != '', "
        "coalesce(toInt64OrNull(custom_fields['resp_bytes']), toInt64(0)), toInt64(0)) AS bot_resp_bytes"
        in crawler_base
    )
    assert crawler_pre.count("multiSearchAnyCaseInsensitive(ua, ['-user', '-externalfetcher'])") == 1
    assert crawler_pre.count("multiSearchAnyCaseInsensitive(") == 1
    assert "positionCaseInsensitive(" not in crawler_pre
    assert "positionCaseInsensitive(custom_fields['ua'], '-user')" not in crawler_prewhere
    assert "positionCaseInsensitive(custom_fields['ua'], '-externalfetcher')" not in crawler_prewhere
    assert "multiSearchAnyCaseInsensitive(custom_fields['ua'], ['-user', '-externalfetcher'])" in crawler_prewhere
    assert "if(is_bot_ua, lower(ua), '') AS ua_lower" in crawler_tagged
    assert "extract(ua_lower," in crawler_tagged
    assert "position(ua_lower, 'http') > 0" in crawler_tagged
    assert "extract(lower(ua)," not in crawler_tagged
    assert "toInt64OrZero(custom_fields['resp_bytes'])" in crawler_disparity_site_total_sql()

    assert COLUMNS["req_header_bytes"] == "toInt64OrZero(custom_fields['req_header_bytes'])"
    req_sql = _base_sql(
        DETECTIONS["request_size_anomaly"],
        "request_size_anomaly",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    req_prewhere = req_sql.split("PREWHERE ", 1)[1].split(" WHERE (req_header_bytes > 0)", 1)[0]
    det_pre = f"AND ({DETECTIONS['request_size_anomaly'].prewhere})"
    assert det_pre in req_prewhere and "AND client_ip IN (" in req_prewhere
    assert req_prewhere.index(det_pre) < req_prewhere.index("AND client_ip IN (")
    assert "toInt64OrZero(custom_fields['req_header_bytes'])" in req_sql
    assert "toInt64OrNull(custom_fields['req_header_bytes'])" not in req_sql

    ls_sql = _base_sql(
        DETECTIONS["low_and_slow"],
        "low_and_slow",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    ls_prewhere, ls_where = ls_sql.split("PREWHERE ", 1)[1].split(" WHERE (", 1)
    assert "service_id=" in ls_prewhere
    assert "event_timestamp >= {window_start:DateTime64(3)}" in ls_prewhere
    assert _PROBE_PREWHERE not in ls_prewhere
    assert _PROBE_PREWHERE in ls_where
    assert "toUnixTimestamp(event_timestamp) AS sec" not in ls_sql
    assert "toInt64(toUnixTimestamp(event_timestamp))" not in ls_sql
    assert "toInt64(toUnixTimestamp(max(event_timestamp)) - toUnixTimestamp(min(event_timestamp))) AS span_s" in ls_sql
    assert "nullIf(toInt64(toUnixTimestamp(max(event_timestamp)) - toUnixTimestamp(min(event_timestamp))), 0)" in ls_sql
    assert (
        "HAVING hits >= 5 AND distinct_paths >= 3 AND span_s >= 600 AND count() * 1.0 / nullIf(span_s, 0) < 0.2"
        in ls_sql
    )
