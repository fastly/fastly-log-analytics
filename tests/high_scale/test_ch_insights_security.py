from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest

from backend.core.clickhouse.client import ClickHouseClient
from backend.high_scale import security
from backend.high_scale.capture import ALL_CAPTURED
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.batches import (
    _build_ip_outlier,
    _build_origin_perf,
    _build_origin_perf_urls,
)
from backend.high_scale.insights.sql_queries import (
    DETECTIONS,
    _base_sql,
    baseline_sample_stride,
)
from backend.models.analytics import InsightsRequest
from tests.high_scale._ch_test_helpers import ALL_FIELDS, complete_insight_history, make_ch_test_service

pytestmark = pytest.mark.no_postgres


class _FakeRealClickHouseClient(ClickHouseClient):
    """Fake ClickHouseClient that triggers real-CH SQL paths."""

    def __init__(self, handler: Any = None) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._handler = handler
        self._http = SimpleNamespace(_transport=object())

    def execute(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.calls.append((query, dict(params or {})))
        if callable(self._handler):
            return self._handler(query, params or {})
        return list(self._handler or [])

    def unpublished_batch_clause(self, service_id: str, domain: str, domain_param: str) -> None:
        return None


def _service(client: _FakeRealClickHouseClient, sid: str = "svc-ch-ins") -> HighScaleService:
    return make_ch_test_service(client, sid, b"ch-ins-test-secret-32-bytes-000!")


def _sec_req(filters: dict[str, Any] | None = None, bucket_seconds: int = 3600) -> tuple[Any, str, str]:
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    req = SimpleNamespace(filters=filters or {}, bucket_seconds=bucket_seconds)
    return req, (now - timedelta(hours=24)).isoformat(), now.isoformat()


@pytest.fixture(autouse=True)
def _clear_caches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_LAST_RESULT.clear()
    evaluator._INSIGHTS_REFRESH_FAILURES.clear()
    security._security_memo.cache.clear()
    security._security_memo._telemetry_cache.clear()


def test_baseline_sample_stride_raises_24h_and_48h_strides() -> None:
    assert baseline_sample_stride(12.0) == 1
    assert baseline_sample_stride(24.0) == 4
    assert baseline_sample_stride(48.0) == 6
    assert baseline_sample_stride(168.0) == 8

    sql_24h = _base_sql(DETECTIONS["stale_browser_version"], "stale_browser_version", baseline_hours=24.0)
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) % 4 = 0" in sql_24h
    assert "countIf(event_timestamp < {window_start:DateTime64(3)}) * 4 AS b_reqs" in sql_24h

    sql_48h = _base_sql(DETECTIONS["stale_browser_version"], "stale_browser_version", baseline_hours=48.0)
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) % 6 = 0" in sql_48h
    assert "countIf(event_timestamp < {window_start:DateTime64(3)}) * 6 AS b_reqs" in sql_48h


def test_crawler_disparity_drops_empty_grouping_set_scales_baseline_and_uses_subquery_total(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sql_sampled = _base_sql(DETECTIONS["crawler_disparity"], "crawler_disparity", baseline_hours=168.0)
    assert sql_sampled.count("FROM base") == 1
    assert "GROUP BY GROUPING SETS ((bot_stem), (ref_stem, is_w))" in sql_sampled
    assert "GROUP BY GROUPING SETS ((), " not in sql_sampled
    assert "HAVING (g_bot = 0 AND bot_stem != '' AND w_cnt >= 50) OR (g_ref = 0 AND ref_stem != '')" in sql_sampled
    assert "g_bot = 1 AND g_ref = 1" not in sql_sampled
    assert "countIf(is_b) * 8 AS b_cnt" in sql_sampled
    assert "sumIf(bot_resp_bytes, is_b AND is_bot_ua) * 8 AS b_b" in sql_sampled
    assert (
        "if(is_bot_ua AND custom_fields['resp_bytes'] != '', "
        "coalesce(toInt64OrNull(custom_fields['resp_bytes']), toInt64(0)), toInt64(0)) AS bot_resp_bytes" in sql_sampled
    )
    assert (
        "if(NOT is_bot_ua AND ip != '', multiSearchAnyCaseInsensitive(ua, ['-user', '-externalfetcher']), 0)"
        in sql_sampled
    )
    assert "site_totals AS (" not in sql_sampled
    assert "0.0 AS bandwidth_share_pct" in sql_sampled

    base_section = sql_sampled.split("pre AS (")[0]
    assert "OR (referer != '' AND referer != '-')" not in base_section
    assert (
        "AND ((custom_fields['referer'] != '' AND custom_fields['referer'] != '-') "
        "OR multiSearchAnyCaseInsensitive(custom_fields['ua']," in base_section
    )
    assert "(referer != '' AND referer != '-')" not in base_section

    sql_unsampled = _base_sql(DETECTIONS["crawler_disparity"], "crawler_disparity", baseline_hours=0.0)
    assert "countIf(is_b) AS b_cnt" in sql_unsampled
    assert "sumIf(bot_resp_bytes, is_b AND is_bot_ua) AS b_b" in sql_unsampled
    assert "__B_SCALE__" not in sql_unsampled

    def _make_handler(*, with_bot: bool) -> Any:
        def _handler(q: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
            if "/* insight:history */" in q:
                return [
                    {
                        "earliest": datetime.now(UTC) - timedelta(days=10),
                        "window_total": 1000,
                        "hours": [],
                        "captured": ALL_CAPTURED,
                    }
                ]
            if "/* insight:fields */" in q:
                return [{"fields": ALL_FIELDS}]
            if with_bot and "/* insight:group_candidates */" in q and "crawler_disparity_candidates" in q:
                import json

                return [{"_q": "crawler_disparity_candidates", "_r": json.dumps({"bot_stem": "gpt", "w_crawls": 1200})}]
            if with_bot and "/* insight:crawler_disparity_candidates */" in q:
                return [{"bot_stem": "gpt", "w_crawls": 1200}]
            if with_bot and "/* insight:crawler_disparity_bots */" in q:
                return [
                    {
                        "bot_stem": "gpt",
                        "raw_tok": "gptbot",
                        "ua_dom": "",
                        "w_crawls": 1200,
                        "b_crawls": 100,
                        "w_bytes": 250,
                        "b_bytes": 50,
                    }
                ]
            if with_bot and "/* insight:crawler_disparity_referrals */" in q:
                return [{"bot_stem": "gpt", "w_referrals": 1, "b_referrals": 1}]
            if with_bot and "/* insight:crawler_disparity_site_totals */" in q:
                return [{"site_resp_total": 1000}]
            return []

        return _handler

    monkeypatch.setattr(evaluator, "_use_materialized_cf", lambda _client: True)
    req = InsightsRequest(
        window_size_hrs=24, baseline_hours=168, filters={"country": {"mode": "include", "values": ["US"]}}
    )
    empty_client = _FakeRealClickHouseClient(_make_handler(with_bot=False))
    evaluator.insights_endpoint(_service(empty_client, "svc-ch-cf-empty"), req, None, None, force_refresh=True)
    assert not any("/* insight:crawler_disparity_site_totals */" in q for q, _ in empty_client.calls)

    client = _FakeRealClickHouseClient(_make_handler(with_bot=True))
    resp = evaluator.insights_endpoint(_service(client, "svc-ch-cf"), req, None, None, force_refresh=True)
    site_total_q = next(q for q, _ in client.calls if "/* insight:crawler_disparity_site_totals */" in q)
    site_total_frag = site_total_q.split("AS site_resp_total")[0].rsplit("greatest(", 1)[1]
    site_total_from = site_total_q.split("AS site_resp_total", 1)[1]
    assert "_cf_resp_bytes" in site_total_frag
    assert "country IN (" in site_total_from
    crawler_card = next(c for c in resp.insights if c.id == "crawler_disparity")
    assert crawler_card.items[0].meta["bandwidth_share_pct"] == 25.0


def test_origin_perf_orders_and_limits_to_11_rows() -> None:
    sql, _ = _build_origin_perf(
        {"origin_latency_spike", "timeout_split"},
        present={"ottfb", "url", "oconnect_ms"},
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
    )
    assert "SELECT toUInt8(1) AS g_url, '' AS w_url," in sql
    assert "GROUP BY url" not in sql
    assert sql.endswith("FROM base")
    url_sql, _ = _build_origin_perf_urls(filter_clause="")
    assert "SELECT toUInt8(0) AS g_url, url AS w_url," in url_sql
    assert url_sql.endswith("FROM base WHERE is_w GROUP BY url HAVING w_reqs >= 10 ORDER BY url_p95_ms DESC LIMIT 10")


def test_ip_outlier_supports_baseline_sampling_and_preserves_default() -> None:
    present = {"ip", "req_header_bytes", "conn_requests"}
    default_sql, _ = _build_ip_outlier(
        {"request_size_anomaly", "connection_abuse"}, present=present, rollup_span=None, filter_clause=""
    )
    assert "intDiv(toUnixTimestamp(event_timestamp)" not in default_sql
    assert "countIf(w.rs_w_total >= 3 AND b.rs_val > 0) AS rs_b_total" in default_sql
    assert "countIf(w.ca_w_total >= 5 AND w.max_reqs >= 50 AND b.ca_val > 0) AS ca_b_total" in default_sql
    assert "win_cands AS (" not in default_sql
    assert "WITH win AS (" in default_sql
    assert default_sql.count("FROM request_facts") == 2
    default_win, default_base = default_sql.split(") SELECT ", 1)
    assert default_win.count("toInt64OrZero(custom_fields['req_header_bytes'])") == 1
    assert default_base.count("toInt64OrZero(custom_fields['req_header_bytes'])") == 1
    assert default_win.count("toInt64OrNull(custom_fields['conn_requests'])") == 1
    assert default_base.count("toInt64OrNull(custom_fields['conn_requests'])") == 1
    for branch in (default_win, default_base):
        branch_pre, branch_where = branch.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in branch_pre
        assert "batch_id" in branch_where or "high_scale_batch_publications" in branch_where

    sampled_sql, _ = _build_ip_outlier(
        {"request_size_anomaly", "connection_abuse"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
    )
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0" in sampled_sql
    assert "countIf(w.rs_w_total >= 3 AND b.rs_val > 0) * 8 AS rs_b_total" in sampled_sql
    assert "countIf(w.ca_w_total >= 5 AND w.max_reqs >= 50 AND b.ca_val > 0) * 8 AS ca_b_total" in sampled_sql

    def _handler(q: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in q:
            return [complete_insight_history()]
        if "/* insight:group_candidates */" in q and "batch_ip_outlier_candidates" in q:
            import json

            return [{"_q": "batch_ip_outlier_candidates", "_r": json.dumps({"k": "203.0.113.1"})}]
        if "/* insight:batch_ip_outlier_candidates */" in q:
            return [{"k": "203.0.113.1"}]
        return []

    client = _FakeRealClickHouseClient(_handler)
    evaluator.insights_endpoint(
        _service(client, "svc-ch-ip"),
        InsightsRequest(window_size_hrs=24, baseline_hours=168),
        None,
        None,
        force_refresh=True,
    )
    ip_out_q = next(q for q, _ in client.calls if "/* insight:batch_ip_outlier */" in q)
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0" not in ip_out_q
    assert "toDateTime(" in ip_out_q
    assert "countIf(is_b AND req_header_bytes > 0) * 8 AS rs_b_total" in ip_out_q


def test_security_combined_ngwaf_unfiltered_uses_single_projection_query_and_memo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.core.request_telemetry import current_clickhouse_scope

    ch_sources: list[str | None] = []
    observations: list[dict[str, Any]] = []
    monkeypatch.setattr(
        "backend.core.request_telemetry._logger.info",
        lambda _event, **entry: observations.append(entry),
    )

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:ngwaf_combined */" in sql:
            ch_sources.append(current_clickhouse_scope().get("source"))
            return [
                {
                    "bucket_ts": 1_790_000_000,
                    "bot_name": "alpha_bot",
                    "wk_name": "",
                    "bot_cat": "crawler",
                    "count": 3,
                },
                {
                    "bucket_ts": 1_790_000_000,
                    "bot_name": "bingbot",
                    "wk_name": "bing",
                    "bot_cat": "search",
                    "count": 5,
                },
                {
                    "bucket_ts": 1_790_003_600,
                    "bot_name": "alpha_bot",
                    "wk_name": "alpha",
                    "bot_cat": "crawler",
                    "count": 10,
                },
            ]
        return []

    client = _FakeRealClickHouseClient(_handler)
    req, start_s, end_s = _sec_req()
    with patch("backend.config.get_ngwaf_workspace_id", return_value="ws-ngwaf-test"):
        res = security.security_aggregates(
            _service(client, "svc-ch-ngwaf"),
            req,
            start_s,
            end_s,
            sections={"ngwaf_verified_bots", "ngwaf_verified_bots_ts"},
        )

    combined_calls = [sql for sql, _ in client.calls if "/* hs_security:ngwaf_combined */" in sql]
    assert len(combined_calls) == 1
    assert not any("/* hs_security:ngwaf_bots */" in sql for sql, _ in client.calls)
    assert not any("/* hs_security:ngwaf_verified_bots_ts */" in sql for sql, _ in client.calls)
    assert "FROM security_minute_dimensions" in combined_calls[0]
    assert "request_facts" not in combined_calls[0]
    assert "GROUP BY bucket_ts, bot_name ORDER BY bucket_ts, bot_name" in combined_calls[0]
    assert ch_sources == ["projection"]
    assert any(o.get("section") == "security._combined_ngwaf" and o.get("source") == "projection" for o in observations)

    dumped = res.model_dump()
    assert dumped["ngwaf_configured"] is True
    assert dumped["ngwaf_verified_bots"] == [
        {"bot_name": "alpha_bot", "wellknown_bot_name": "alpha", "category": "crawler", "request_count": 13},
        {"bot_name": "bingbot", "wellknown_bot_name": "bing", "category": "search", "request_count": 5},
    ]
    assert dumped["ngwaf_verified_bots_ts"] == [
        {"time": "2026-09-21T14:13:20Z", "bot_name": "alpha_bot", "count": 3},
        {"time": "2026-09-21T14:13:20Z", "bot_name": "bingbot", "count": 5},
        {"time": "2026-09-21T15:13:20Z", "bot_name": "alpha_bot", "count": 10},
    ]

    with patch("backend.config.get_ngwaf_workspace_id", return_value="ws-ngwaf-test"):
        res_single = security.security_aggregates(
            _service(client, "svc-ch-ngwaf"),
            req,
            start_s,
            end_s,
            sections={"ngwaf_verified_bots"},
        )
    assert len(client.calls) == 1
    assert [r.model_dump() for r in res_single.ngwaf_verified_bots] == dumped["ngwaf_verified_bots"]


def test_security_combined_ngwaf_filtered_uses_request_facts_prewhere(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.core.request_telemetry import current_clickhouse_scope

    ch_sources: list[str | None] = []
    observations: list[dict[str, Any]] = []
    monkeypatch.setattr(
        "backend.core.request_telemetry._logger.info",
        lambda _event, **entry: observations.append(entry),
    )

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:ngwaf_combined */" in sql:
            ch_sources.append(current_clickhouse_scope().get("source"))
            return [
                {
                    "bucket_ts": 1_790_000_000,
                    "bot_name": "claudebot",
                    "wk_name": "claude",
                    "bot_cat": "ai",
                    "count": 7,
                }
            ]
        return []

    client = _FakeRealClickHouseClient(_handler)
    req, start_s, end_s = _sec_req(filters={"country": {"mode": "include", "values": ["US"]}})
    with patch("backend.config.get_ngwaf_workspace_id", return_value="ws-ngwaf-test"):
        res = security.security_aggregates(
            _service(client, "svc-ch-ngwaf-flt"),
            req,
            start_s,
            end_s,
            sections={"ngwaf_verified_bots", "ngwaf_verified_bots_ts"},
        )

    combined_calls = [(sql, params) for sql, params in client.calls if "/* hs_security:ngwaf_combined */" in sql]
    assert len(combined_calls) == 1
    sql, params = combined_calls[0]
    assert "FROM request_facts PREWHERE " in sql
    assert "security_minute_dimensions" not in sql
    assert "custom_fields['ngwaf_bot'] != ''" in sql
    assert params["filter_0_0"] == "US"
    assert ch_sources == ["fact"]
    assert any(o.get("section") == "security._combined_ngwaf" and o.get("source") == "fact" for o in observations)

    dumped = res.model_dump()
    assert dumped["ngwaf_verified_bots"] == [
        {"bot_name": "claudebot", "wellknown_bot_name": "claude", "category": "ai", "request_count": 7}
    ]
    assert dumped["ngwaf_verified_bots_ts"] == [{"time": "2026-09-21T14:13:20Z", "bot_name": "claudebot", "count": 7}]


def test_clickhouse_batch_preserves_waf_req_id_in_custom_fields() -> None:
    from backend.high_scale.archive.clickhouse_batch import _extract_custom_fields

    cf = _extract_custom_fields({"waf_req_id": "req-abc-123", "waf": "true", "ip": "1.2.3.4"})
    assert cf["waf_req_id"] == "req-abc-123"


def test_security_combined_ngwaf_falls_back_to_postgres_when_clickhouse_unenriched() -> None:
    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:ngwaf_combined */" in sql:
            return []
        if "/* hs_security:ngwaf_unenriched */" in sql:
            return [{"bucket_ts": 1_790_000_000, "waf_req_id": "wr-1", "cnt": 4}]
        return []

    class _FakePgConn:
        def execute(self, _sql: str, _params: Any = None):
            class _Cur:
                def fetchall(self_inner):
                    return [("wr-1", "OpenAI SearchBot", "ai-crawler", "OAI-SearchBot")]

            return _Cur()

        def close(self) -> None:
            pass

    client = _FakeRealClickHouseClient(_handler)
    req, start_s, end_s = _sec_req()
    with (
        patch("backend.config.get_ngwaf_workspace_id", return_value="ws-ngwaf-test"),
        patch("backend.core.metadata.base.get_pg_readonly_connection", return_value=_FakePgConn()),
    ):
        res = security.security_aggregates(
            _service(client, "svc-ch-ngwaf-fb"),
            req,
            start_s,
            end_s,
            sections={"ngwaf_verified_bots", "ngwaf_verified_bots_ts"},
        )

    dumped = res.model_dump()
    assert dumped["ngwaf_verified_bots"] == [
        {
            "bot_name": "OpenAI SearchBot",
            "wellknown_bot_name": "OAI-SearchBot",
            "category": "ai-crawler",
            "request_count": 4,
        }
    ]
    assert dumped["ngwaf_verified_bots_ts"] == [
        {"time": "2026-09-21T14:13:20Z", "bot_name": "OpenAI SearchBot", "count": 4}
    ]


def test_security_combined_ngwaf_merges_partial_projection_with_req_id_and_missing_req_id_postgres() -> None:
    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_security:ngwaf_combined */" in sql:
            return [
                {"bucket_ts": 1_790_003_600, "bot_name": "AhrefsBot", "wk_name": "ahrefs", "bot_cat": "seo", "count": 5}
            ]
        if "/* hs_security:overview_5in1 */" in sql:
            return [
                {
                    "bucket_ts": 1_790_000_000,
                    "total_rows": 100,
                    "tls_populated": 50,
                    "ipv6_rows": 0,
                    "unenriched_vb": 9,
                    "p_map": {},
                }
            ]
        if "/* hs_security:ngwaf_unenriched */" in sql:
            return [
                {"bucket_ts": 1_790_003_600, "waf_req_id": "wr-1", "cnt": 4},
                {
                    "bucket_ts": 1_790_000_000,
                    "waf_req_id": "",
                    "cnt": 5,
                    "min_ts": "2026-09-21T14:00:00Z",
                    "max_ts": "2026-09-21T14:59:59Z",
                },
            ]
        return []

    class _FakePgConn:
        def execute(self, sql: str, _params: Any = None):
            class _Cur:
                def fetchall(self_inner):
                    if "WHERE waf_req_id IN" in sql:
                        return [("wr-1", "AhrefsBot", "seo", "ahrefs")]
                    return [
                        ("AhrefsBot", "seo", "ahrefs", "2026-09-21T14:13:20Z", None),
                        ("AhrefsBot", "seo", "ahrefs", "2026-09-21T14:14:20Z", None),
                        ("GoogleBot", "search", "google", "2026-09-21T14:15:20Z", None),
                    ]

            return _Cur()

        def close(self) -> None:
            pass

    client = _FakeRealClickHouseClient(_handler)
    req, _, _ = _sec_req()
    start_s = "2026-09-21T13:00:00Z"
    end_s = "2026-09-21T17:00:00Z"
    with (
        patch("backend.config.get_ngwaf_workspace_id", return_value="ws-ngwaf-test"),
        patch("backend.core.metadata.base.get_pg_readonly_connection", return_value=_FakePgConn()),
    ):
        res = security.security_aggregates(
            _service(client, "svc-ch-ngwaf-partial"),
            req,
            start_s,
            end_s,
            sections={"ngwaf_verified_bots", "ngwaf_verified_bots_ts", "req_size_dist", "fingerprint_coverage"},
        )

    dumped = res.model_dump()
    assert dumped["ngwaf_verified_bots"] == [
        {"bot_name": "AhrefsBot", "wellknown_bot_name": "ahrefs", "category": "seo", "request_count": 11},
        {"bot_name": "GoogleBot", "wellknown_bot_name": "google", "category": "search", "request_count": 1},
    ]
    assert dumped["ngwaf_verified_bots_ts"] == [
        {"time": "2026-09-21T14:00:00Z", "bot_name": "AhrefsBot", "count": 2},
        {"time": "2026-09-21T14:00:00Z", "bot_name": "GoogleBot", "count": 1},
        {"time": "2026-09-21T15:13:20Z", "bot_name": "AhrefsBot", "count": 9},
    ]


def test_network_bundle_forwards_filters_to_pop_health() -> None:
    from types import SimpleNamespace

    from backend.high_scale import network as hs_network

    captured: dict[str, Any] = {}

    def _fake_pop(service, start_time, end_time, *, filters=None, **_kwargs):
        captured["filters"] = filters
        return hs_network.PopHealthListResponse(data=[], _approx=False)

    client = _FakeRealClickHouseClient(lambda _s, _p: [])
    req = SimpleNamespace(
        filters={"country": {"mode": "include", "values": ["US"]}},
        metric="health_score",
        bucket_seconds=3600,
        top_n=30,
        map_asn="all",
        region_country="US",
        sections=["pop_health"],
    )
    with patch.object(hs_network, "get_pop_health", side_effect=_fake_pop):
        hs_network.network_bundle(
            _service(client, "svc-net-pop-flt"),
            req,
            "2026-09-21T00:00:00Z",
            "2026-09-22T00:00:00Z",
        )
    assert captured["filters"] == req.filters


def test_pop_location_map_skips_code_only_bundled_entries() -> None:
    from backend.utils import pop_utils

    pop_utils._loc_cache.clear()
    with patch("backend.utils.pop_utils.get_pop_locations", return_value=[{"code": "LGA", "name": "LGA"}]):
        assert pop_utils.get_pop_location_map() == {}
    pop_utils._loc_cache.clear()


def test_network_health_uses_whole_window_asn_percentiles_and_score() -> None:
    from backend.high_scale import network as hs_network
    from backend.models.analytics import NetworkHealthRequest

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "FROM request_aggregates" in sql:
            return [{"asn": 16628, "cnt": 200}]
        if "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" in sql:
            return [
                {
                    "is_whole": 1,
                    "asn": 16628,
                    "bucket_ts": 0,
                    "reqs": 200,
                    "throughput_bps": 1000.0,
                    "rtt_avg_us": 15000.0,
                    "rtt_quants": [10000.0, 12000.0, 23270.0, 24200.0],
                    "rtt_baseline_us": 10000.0,
                    "rtt_congestion_us": 2000.0,
                    "avg_ploss": 0.12,
                    "rtt_jitter_us": 1000.0,
                    "error_pct": 0.0,
                    "speed_map": {},
                },
                {
                    "is_whole": 0,
                    "asn": 16628,
                    "bucket_ts": 1_790_002_800,
                    "reqs": 100,
                    "throughput_bps": 1000.0,
                    "rtt_avg_us": 12000.0,
                    "rtt_quants": [10000.0, 12000.0, 15000.0, 17000.0],
                    "rtt_baseline_us": 10000.0,
                    "rtt_congestion_us": 2000.0,
                    "avg_ploss": 0.12,
                    "rtt_jitter_us": 1000.0,
                    "error_pct": 0.0,
                    "speed_map": {},
                },
            ]
        return []

    client = _FakeRealClickHouseClient(_handler)
    hs_network._network_memo.cache.clear()
    hs_network._network_model_cache.clear()
    hs_network._network_json_cache.clear()
    resp = hs_network.network_health(
        _service(client, "svc-whole-asn"),
        NetworkHealthRequest(bucket_seconds=3600, top_n=10),
        "2026-09-21T00:00:00Z",
        "2026-09-22T00:00:00Z",
    )
    assert resp.leaderboard and resp.leaderboard[0].asn == 16628
    assert resp.leaderboard[0].p95_rtt_us == 23270.0
    assert resp.leaderboard[0].p99_rtt_us == 24200.0
    assert resp.leaderboard[0].health_score_now == hs_network._health_score(12000.0, 10000.0, 0.12, 0.0)


def test_scoring_source_uses_publication_fence_and_inner_event_timestamp_bound() -> None:
    from backend.high_scale._common import visible_fact_clauses
    from backend.routers.session_scoring.scoring_analytics import _scoring_source

    ts_pred = "timestamp >= parseDateTime64BestEffort('2026-11-24T00:00:00Z', 3, 'UTC')"
    sql = _scoring_source("ignored", ts_predicate=ts_pred)
    for clause in visible_fact_clauses("request"):
        assert clause in sql
    assert "event_timestamp >= parseDateTime64BestEffort('2026-11-24T00:00:00Z', 3, 'UTC')" in sql
