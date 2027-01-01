from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.high_scale import network as hs_network
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.batches import _build_url_cache
from backend.high_scale.insights.rollup import rollup_base_sql
from backend.high_scale.insights.sql_queries import _PROBE_PREWHERE, DETECTIONS, _base_sql
from backend.models.analytics import InsightsRequest, NetworkQualityRequest
from backend.repositories.insights.shaping import NEW_PROBES
from backend.repositories.utils.response_cache import client_cache_token
from tests.high_scale._ch_test_helpers import ALL_FIELDS, complete_insight_history, make_ch_test_service
from tests.high_scale._ch_test_helpers import FakeRealCHClient as _FakeRealCHClient

pytestmark = pytest.mark.no_postgres


def _service(client: Any, sid: str = "svc-ins-net") -> HighScaleService:
    return make_ch_test_service(client, sid, b"ins-net-test-secret-32-bytes-00!")


@pytest.fixture(autouse=True)
def _stub_and_clear_caches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    hs_network._network_memo.cache.clear()
    hs_network._network_memo._telemetry_cache.clear()
    hs_network._network_model_cache.clear()
    hs_network._network_json_cache.clear()
    hs_network._pop_rollup_cache.clear()
    hs_network._SHIELD_ACTIVE_CACHE.clear()
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_LAST_RESULT.clear()
    evaluator._INSIGHTS_REFRESH_FAILURES.clear()


def test_cold_wait_seconds_reduced_for_sub_2s_cold_insights() -> None:
    assert 0 < evaluator._COLD_WAIT_SECONDS <= 1.5
    assert evaluator._COLD_WAIT_SECONDS == 1.3


def test_shield_path_degradation_skips_ch_when_shield_cache_false(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            return [complete_insight_history()]
        return []

    client = _FakeRealCHClient(_handler)
    svc = _service(client, "svc-ch-edge-only")
    shield_key = (svc.service_id, client_cache_token(client))

    def _has_shield_query(calls: list[tuple[str, Any, Any]]) -> bool:
        return any(
            "/* insight:shield_path_degradation */" in q
            or ("/* insight:group_fact_baseline */" in q and ("'shield_path_degradation'" in q or "'_sp_w'" in q))
            for q, _, _ in calls
        )

    hs_network._SHIELD_ACTIVE_CACHE[shield_key] = False
    resp = evaluator.insights_endpoint(
        svc,
        InsightsRequest(window_size_hrs=24, baseline_hours=168),
        None,
        None,
        force_refresh=True,
    )
    assert not _has_shield_query(client.calls)
    cards = {c["id"]: c for c in resp.model_dump()["insights"]}
    assert "shield_path_degradation" in cards
    assert cards["shield_path_degradation"]["items"] == []
    assert cards["shield_path_degradation"]["severity"] != "error"

    client.calls.clear()
    hs_network._SHIELD_ACTIVE_CACHE[shield_key] = True
    evaluator.insights_endpoint(
        svc,
        InsightsRequest(window_size_hrs=24, baseline_hours=168),
        None,
        None,
        force_refresh=True,
    )
    assert _has_shield_query(client.calls)


def test_shield_path_degradation_uses_v2_shield_cache_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(evaluator, "request_facts_read_table", lambda: "request_facts_v2")

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            return [complete_insight_history()]
        return []

    client = _FakeRealCHClient(_handler)
    svc = _service(client, "svc-ch-edge-only-v2")
    tok = client_cache_token(client)
    v2_key = (svc.service_id, tok, "request_facts_v2")
    v1_key = (svc.service_id, tok)

    def _has_shield_query(calls: list[tuple[str, Any, Any]]) -> bool:
        return any(
            "/* insight:shield_path_degradation */" in q
            or ("/* insight:group_fact_baseline */" in q and ("'shield_path_degradation'" in q or "'_sp_w'" in q))
            for q, _, _ in calls
        )

    hs_network._SHIELD_ACTIVE_CACHE[v2_key] = False
    resp = evaluator.insights_endpoint(
        svc,
        InsightsRequest(window_size_hrs=24, baseline_hours=168),
        None,
        None,
        force_refresh=True,
    )
    assert not _has_shield_query(client.calls)
    cards = {c["id"]: c for c in resp.model_dump()["insights"]}
    assert cards["shield_path_degradation"]["items"] == []
    assert cards["shield_path_degradation"]["severity"] != "error"

    hs_network._SHIELD_ACTIVE_CACHE.clear()
    client.calls.clear()
    hs_network._SHIELD_ACTIVE_CACHE[v1_key] = False
    evaluator.insights_endpoint(
        svc,
        InsightsRequest(window_size_hrs=24, baseline_hours=168),
        None,
        None,
        force_refresh=True,
    )
    assert _has_shield_query(client.calls)

    hs_network._SHIELD_ACTIVE_CACHE.clear()
    client.calls.clear()
    hs_network._SHIELD_ACTIVE_CACHE[v2_key] = True
    evaluator.insights_endpoint(
        svc,
        InsightsRequest(window_size_hrs=24, baseline_hours=168),
        None,
        None,
        force_refresh=True,
    )
    assert _has_shield_query(client.calls)


def test_probe_prewhere_excludes_pcre_and_keeps_match_in_row_filter() -> None:
    assert _PROBE_PREWHERE.startswith("multiSearchAnyCaseInsensitive(url, [")
    assert _PROBE_PREWHERE.endswith("])")
    assert "match(" not in _PROBE_PREWHERE
    assert "{probe_regex:String}" not in _PROBE_PREWHERE
    for needle in NEW_PROBES:
        assert f"'{needle}'" in _PROBE_PREWHERE

    for insight_id in ("new_probe_urls", "low_and_slow"):
        det = DETECTIONS[insight_id]
        assert det.prewhere == _PROBE_PREWHERE
        sql = _base_sql(det, insight_id)
        if insight_id == "new_probe_urls":
            pre = re.search(r"FROM request_facts PREWHERE (.*?) WHERE ", sql)
            assert pre is not None
            assert (
                pre.group(1)
                == f"{_PROBE_PREWHERE} AND service_id={{service_id:String}} AND publication_state='visible'"
            )
            assert "match(" not in pre.group(1)
            assert "match(url, {probe_regex:String})" in det.row_filter
            assert sql.count("match(url, {probe_regex:String})") == 1
            assert sql.index("WHERE ") < sql.index("match(url, {probe_regex:String})")
        else:
            ls_pre, ls_where = sql.split("FROM request_facts PREWHERE ", 1)[1].split(" WHERE (", 1)
            assert "service_id=" in ls_pre
            assert "event_timestamp >= {window_start:DateTime64(3)}" in ls_pre
            assert _PROBE_PREWHERE not in ls_pre
            assert _PROBE_PREWHERE in ls_where
            assert det.row_filter == "ip != ''"
            assert "match(" not in sql
            assert "{probe_regex:String}" not in sql
            assert "url != ''" not in sql
    assert all(p and p.isascii() and "'" not in p and "\\" not in p for p in NEW_PROBES)

    rollup_sql = rollup_base_sql(DETECTIONS["new_probe_urls"], "new_probe_urls", "url_status")
    raw_part, rollup_part = rollup_sql.split("UNION ALL", 1)
    assert f"PREWHERE {_PROBE_PREWHERE}" in raw_part
    assert "match(url, {probe_regex:String})" in raw_part.split(" WHERE ", 1)[1]
    assert "match(url, {probe_regex:String})" in rollup_part.split(" WHERE ", 1)[1]


def test_shield_path_degradation_samples_window_and_scales_count() -> None:
    det = DETECTIONS["shield_path_degradation"]
    assert det.window_sampled is True
    assert det.baseline_sampled is True

    sql_24h = _base_sql(det, "shield_path_degradation", baseline_hours=168.0, window_hours=24.0)
    assert (
        "((event_timestamp >= {window_start:DateTime64(3)} AND intDiv(toUnixTimestamp(event_timestamp), 300) % 4 = 0)"
        " OR (event_timestamp < {window_start:DateTime64(3)} AND intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0))"
        in sql_24h
    )
    assert "countIf(is_w) * 4 AS w_cnt" in sql_24h

    sql_1h = _base_sql(det, "shield_path_degradation", baseline_hours=168.0, window_hours=1.0)
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0" in sql_1h
    assert "countIf(is_w) AS w_cnt" in sql_1h


def test_build_url_cache_samples_24h_window_and_evaluates_with_window_hours() -> None:
    present = {"url", "cache"}
    active = {"cache_collapse", "cacheability_regression"}
    span = (datetime(2026, 11, 20, 0, tzinfo=UTC), datetime(2026, 11, 25, 0, tzinfo=UTC))

    sql_24h, src = _build_url_cache(
        active,
        present=present,
        rollup_span=span,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
    )
    assert src == "mixed"
    raw_part, rollup_part = sql_24h.split("UNION ALL", 1)
    assert (
        "((event_timestamp >= {window_start:DateTime64(3)} AND intDiv(toUnixTimestamp(event_timestamp), 300) % 4 = 0)"
        " OR (event_timestamp < {window_start:DateTime64(3)} AND intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0))"
        in raw_part
    )
    assert "if(event_timestamp < {window_start:DateTime64(3)}, toFloat64(8), toFloat64(4))" in raw_part
    assert "1.0 / toFloat64OrNull(custom_fields['sample_prob'])" in raw_part
    assert "intDiv(toUnixTimestamp(event_timestamp), 300)" not in rollup_part

    def _handler(q: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in q:
            return [complete_insight_history()]
        return []

    client = _FakeRealCHClient(_handler)
    evaluator.insights_endpoint(
        _service(client, "svc-ch-url-cache"),
        InsightsRequest(window_size_hrs=24, baseline_hours=168),
        None,
        None,
        force_refresh=True,
    )
    url_cache_q = next(q for q, _, _ in client.calls if "/* insight:batch_url_cache_window */" in q)
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) % 4 = 0" not in url_cache_q
    assert "toDateTime(" in url_cache_q
    assert "toFloat64(4)" in url_cache_q


def test_network_sample_stride_14d_is_500_and_standalone_quality_shares_pop_rollup_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    assert hs_network._network_sample_stride(1209600) == 500
    assert hs_network._network_sample_stride(2592000) == 1000

    end = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)
    start_24h = end - timedelta(hours=24)

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "'rollup' AS kind" in sql:
            return [
                {
                    "kind": "rollup",
                    "pop": "SJC",
                    "req_count": 200,
                    "errors": 2,
                    "p50_rtt_us": 15000.0,
                    "p95_ttfb_ms": 42.0,
                    "cache_hits": 0,
                    "cache_cacheable": 0,
                    "bandwidth_bytes": 0,
                },
                {
                    "kind": "fact",
                    "pop": "SJC",
                    "req_count": 10,
                    "errors": None,
                    "p50_rtt_us": None,
                    "p95_ttfb_ms": None,
                    "cache_hits": 6,
                    "cache_cacheable": 10,
                    "bandwidth_bytes": 4000,
                },
            ]
        if "FROM network_minute_dimensions" in sql and "GROUP BY dimension, label" in sql:
            return [
                {
                    "dimension": "country",
                    "label": "US",
                    "rtt_ms": 20.0,
                    "reqs": 500,
                    "pop_reqs": 0,
                    "pop_errors": 0,
                    "p50_rtt_us": None,
                    "p95_ttfb_ms": None,
                },
                {
                    "dimension": "asn",
                    "label": "13335",
                    "rtt_ms": 20.0,
                    "reqs": 500,
                    "pop_reqs": 0,
                    "pop_errors": 0,
                    "p50_rtt_us": None,
                    "p95_ttfb_ms": None,
                },
                {
                    "dimension": "pop",
                    "label": "SJC",
                    "rtt_ms": 15.0,
                    "reqs": 1000,
                    "pop_reqs": 1200,
                    "pop_errors": 12,
                    "p50_rtt_us": 15000.0,
                    "p95_ttfb_ms": 42.0,
                },
            ]
        if "AS cache_state" in sql:
            return [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 60
        if "AS bandwidth_bytes" in sql:
            return [{"pop": "SJC", "requests": 10, "cache_hits": 6, "cache_cacheable": 10, "bandwidth_bytes": 4000}]
        return []

    client = _FakeRealCHClient(_handler)
    svc = _service(client, "svc-ch-pop-cache")

    hs_network.network_quality(svc, NetworkQualityRequest(), start_30d.isoformat(), end.isoformat())
    assert (
        sum(
            1
            for sql, _, _ in client.calls
            if "FROM network_minute_dimensions" in sql and "/* network:v2_coverage */" not in sql
        )
        == 1
    )

    client.calls.clear()
    pop_30d = hs_network.get_pop_health(svc, start_30d, end)
    assert (
        sum(
            1
            for sql, _, _ in client.calls
            if "FROM network_minute_dimensions" in sql and "/* network:v2_coverage */" not in sql
        )
        == 0
    )
    assert len(client.calls) == 1
    assert pop_30d.data[0].pop == "SJC"
    assert pop_30d.data[0].requests == 1200
    assert pop_30d.data[0].errors == 12
    assert pop_30d.data[0].p50_rtt_us == 15000.0
    assert pop_30d.data[0].p95_ttfb_ms == 42.0
    assert pop_30d.data[0].cache_hit_rate == 60.0

    client.calls.clear()
    hs_network.get_pop_health(svc, start_24h, end)
    assert (
        sum(
            1
            for sql, _, _ in client.calls
            if "FROM network_minute_dimensions" in sql and "/* network:v2_coverage */" not in sql
        )
        == 1
    )
