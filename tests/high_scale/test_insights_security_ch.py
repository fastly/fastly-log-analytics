from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.client import ClickHouseClient
from backend.high_scale import security
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.batches import (
    _build_fingerprint_spread,
    _build_ip_abuse,
    _build_ip_outlier,
    _build_latency_dim,
    _build_network_asn,
    _build_url_perf,
    _build_window_url,
)
from backend.high_scale.insights.sql_queries import DETECTIONS, _base_sql, compression_snapshot_sql
from backend.models.analytics import InsightsRequest
from tests.high_scale._ch_test_helpers import make_ch_test_service


class _FakeRealClickHouseClient(ClickHouseClient):
    """Fake ClickHouseClient that triggers real-CH SQL paths."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._http = SimpleNamespace(_transport=object())

    def execute(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.calls.append((query, dict(params or {})))
        if "/* insight:history */" in query:
            now = datetime.now(UTC)
            return [
                {
                    "earliest": now - timedelta(days=8),
                    "window_total": 5000,
                    "hours": [],
                    "hour_rows": [],
                    "hour_checksums": [],
                }
            ]
        if "/* insight:fields */" in query:
            return [
                {
                    "fields": [
                        "ua",
                        "referer",
                        "resp_bytes",
                        "elapsed",
                        "ottfb",
                        "pop",
                        "city",
                        "region",
                        "asn",
                        "metro",
                        "ja4",
                        "tls_ciphers_sha",
                    ]
                }
            ]
        if "/* hs_security:overview_5in1 */" in query:
            return [
                {
                    "bucket_ts": 1700000000,
                    "total_rows": 100,
                    "tls_populated": 80,
                    "ipv6_rows": 25,
                    "p_map": (["hosting"], [10]),
                }
            ]
        if "/* hs_security:top_ips_header */" in query:
            return [{"ip": "203.0.113.10", "max_header": 8192}]
        if "/* hs_security:proxies_combined */" in query:
            return [
                {
                    "active_proxies_count": 2,
                    "total_requests_count": 50,
                    "distance_mismatches_count": 1,
                    "q_tunnel": 10,
                    "q_wifi": 5,
                    "q_total": 100,
                    "isp_map": ([15169], [10]),
                    "top_clients": [],
                }
            ]
        return []


def _service(client: _FakeRealClickHouseClient) -> HighScaleService:
    return make_ch_test_service(client, "svc-insights-sec", b"insights-sec-secret-32-bytes-00!")


def _sec_req(filters: dict[str, Any] | None = None) -> tuple[Any, str, str]:
    now = datetime.now(UTC)
    req = SimpleNamespace(
        filters=filters or {},
        filter_mode="include",
        filters_exclude={},
        status_codes=None,
        search_query=None,
        cache_status=None,
        countries=None,
        pops=None,
        methods=None,
        content_types=None,
        client_ips=None,
        user_agents=None,
        hosts=None,
        urls=None,
        referers=None,
        asns=None,
        ja3s=None,
        ja4s=None,
        tls_versions=None,
        tls_ciphers=None,
        http_protocols=None,
        waf_actions=None,
        waf_signals=None,
        is_bot=None,
        bot_categories=None,
        proxy_types=None,
        min_latency_ms=None,
        max_latency_ms=None,
        min_bytes=None,
        max_bytes=None,
        min_header_bytes=None,
        max_header_bytes=None,
    )
    return req, (now - timedelta(hours=24)).isoformat(), now.isoformat()


def test_security_overview_groups_by_bucket_only_and_splits_top_ips_header() -> None:
    client = _FakeRealClickHouseClient()
    # Filter keeps overview_5in1 responsible for fingerprint_coverage instead of security_agg_rollup.
    req, start_s, end_s = _sec_req(filters={"country": {"mode": "include", "values": ["US"]}})
    result = security.security_aggregates(
        _service(client),
        req,
        start_s,
        end_s,
        sections={
            "fingerprint_coverage",
            "req_size_dist",
            "top_ips_header",
            "ipv6_adoption",
            "proxy_dist",
            "conn_reuse_dist",
        },
    )

    overview_calls = [sql for sql, _ in client.calls if "/* hs_security:overview_5in1 */" in sql]
    top_ip_calls = [sql for sql, _ in client.calls if "/* hs_security:top_ips_header */" in sql]
    assert len(overview_calls) == 1
    assert len(top_ip_calls) == 1

    overview_sql = overview_calls[0]
    assert "GROUP BY bucket_ts ORDER BY bucket_ts" in overview_sql
    assert "GROUP BY bucket_ts, client_ip" not in overview_sql
    assert "groupArraySortedIf" not in overview_sql

    top_ip_sql = top_ip_calls[0]
    assert "PREWHERE " in top_ip_sql
    assert "custom_fields['req_header_bytes'] != ''" in top_ip_sql

    dumped = result.model_dump()
    assert dumped["fingerprint_coverage"]["tls_ciphers_sha"] == 0.8
    assert dumped["top_ips_header"] == [{"ip": "203.0.113.10", "max_header": 8192}]


@pytest.mark.no_postgres
def test_security_bot_efficiency_and_proxies_optimize_prewhere_and_string_filters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda _service, _asns: {})
    client = _FakeRealClickHouseClient()
    req, start_s, end_s = _sec_req()
    result = security.security_aggregates(_service(client), req, start_s, end_s, sections={"bot_efficiency", "proxies"})

    bot_sql = next(sql for sql, _ in client.calls if "/* hs_security:bot_efficiency */" in sql)
    assert bot_sql.count("FROM request_facts") == 2
    assert "UNION ALL" in bot_sql
    assert "GROUP BY GROUPING SETS" not in bot_sql
    assert "ARRAY JOIN" not in bot_sql
    assert "concat(" not in bot_sql
    assert "sum(raw_cnt) OVER () AS site_cnt" in bot_sql
    assert "ifNull(sum(raw_resp_bytes) OVER (), 0.0) AS site_resp_bytes" in bot_sql
    assert "ORDER BY resp_bytes DESC, cnt DESC" in bot_sql
    assert "LIMIT 2000" in bot_sql
    assert "toFloat64(uniqCombined64(ip)) AS cnt" in bot_sql
    assert "WHERE ref_stem != ''" in bot_sql
    assert bot_sql.count("extract(lower(ua),") == 1
    assert bot_sql.count("extract(lower(referer),") == 1
    assert "multiSearchAnyCaseInsensitive(ua, ['-user', '-externalfetcher'])" in bot_sql
    assert "multiSearchAnyCaseInsensitive(ua, ['bot', 'crawler', 'spider'" in bot_sql
    assert "WHERE client_ip != ''" in bot_sql
    assert "if(ua_stem != '', ua_stem, if(is_ref_cand AND has_ref," in bot_sql
    assert "(?i)" not in bot_sql
    assert "NOT match(lower(ua)" not in bot_sql
    assert "FROM request_facts PREWHERE " in bot_sql
    assert "PREWHERE service_id={service_id:String}" in bot_sql

    proxies_sql = next(sql for sql, _ in client.calls if "/* hs_security:proxies_combined */" in sql)
    assert "AND custom_fields['rtt_min'] != ''" in proxies_sql
    assert proxies_sql.count("FROM request_facts") == 1
    assert "sumIf(_w, rtt_min > 0 AND tcp_rtt > 0) AS q_total" in proxies_sql
    quality_by_label = {row["label"]: row["value"] for row in result.model_dump()["traffic_quality"]}
    assert quality_by_label == {"Direct Connection": 85.0, "Active Tunnel / Proxy": 10.0, "WiFi / Mobile": 5.0}


def test_insights_standalone_queries_use_prewhere_and_avoid_expensive_scans() -> None:
    crawler_sql = _base_sql(DETECTIONS["crawler_disparity"], "crawler_disparity")
    assert "FROM request_facts PREWHERE " in crawler_sql
    assert "GROUP BY ua)" not in crawler_sql
    assert "IN (SELECT lower(ua) FROM base" not in crawler_sql
    assert crawler_sql.count("FROM base") == 1
    assert "GROUP BY GROUPING SETS" in crawler_sql
    assert "uniqCombinedStateIf(ip, ref_stem != '') AS ip_state" in crawler_sql
    assert "uniqCombinedMergeIf(ip_state," in crawler_sql
    assert "replaceRegexpAll(c.bot_stem" not in crawler_sql.split("combined AS")[1]
    assert "multiSearchAnyCaseInsensitive(ua," in crawler_sql

    stale_sql = _base_sql(DETECTIONS["stale_browser_version"], "stale_browser_version")
    assert "FROM request_facts PREWHERE " in stale_sql
    assert "IN (SELECT chrome_version FROM base" not in stale_sql
    assert "by_ua AS (" not in stale_sql
    assert "uniqCombinedIf(client_ip, event_timestamp >= {window_start:DateTime64(3)}) AS w_ips" in stale_sql
    assert "extract(ua," not in stale_sql
    assert "multiSearchAnyCaseInsensitive(ua, ['bot', 'crawler', 'spider'])" not in stale_sql

    shield_sql = _base_sql(DETECTIONS["shield_path_degradation"], "shield_path_degradation")
    assert "FROM request_facts PREWHERE " in shield_sql
    assert "((is_edge AND rid != '') OR (is_shield AND prid != ''))" in shield_sql
    assert "shield_logs" not in shield_sql
    assert "lower(edge)" not in shield_sql


def test_insights_batches_prune_window_partitions_and_precompute_image_predicate() -> None:
    present = {
        "url",
        "elapsed",
        "ttl",
        "hits",
        "age",
        "status",
        "resp_bytes",
        "ua",
        "oretries",
        "pop",
        "server_region",
        "ottfb",
        "city",
        "region",
        "country",
        "resp_header_content_encoding",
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

    win_url_sql, _ = _build_window_url(
        {"tail_latency", "image_optimization_opportunities"}, present=present, rollup_span=None, filter_clause=""
    )
    assert "AS _is_img" not in win_url_sql
    assert "GROUP BY url HAVING (if(multiSearchAnyCaseInsensitive(url," in win_url_sql
    assert "count() AS img_cnt" in win_url_sql
    assert "multiSearchAnyCaseInsensitive(url," in win_url_sql
    assert "ILIKE" not in win_url_sql

    lat_sql, _ = _build_latency_dim(
        {"pop_latency_regression", "region_latency", "city_latency_regressions"},
        present=present,
        rollup_span=None,
        filter_clause="",
    )
    assert "IN (SELECT custom_fields['city']" not in lat_sql
    assert "city_ok" not in lat_sql
    assert "grouping(city) = 0, city != '' AND w_total >= 10 AND b_total >= 50" in lat_sql
    assert "event_timestamp >= {window_start:DateTime64(3)}" in lat_sql

    url_sql, _ = _build_url_perf({"latency_regression"}, present=present, rollup_span=None, filter_clause="")
    assert "FROM base WHERE is_w" not in url_sql
    assert "multiSearchAnyCaseInsensitive(encoding," in compression_snapshot_sql("service_id={service_id:String}")

    ip_out_sql, _ = _build_ip_outlier(
        {"request_size_anomaly", "connection_abuse"}, present=present, rollup_span=None, filter_clause=""
    )
    assert "FROM base WHERE is_w" not in ip_out_sql
    assert "INNER JOIN win AS w ON b.raw_ip = w.raw_ip" in ip_out_sql
    ip_win, ip_base = ip_out_sql.split(") SELECT ", 1)
    for branch in (ip_win, ip_base):
        ip_pre, ip_where = branch.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in ip_pre
        assert "batch_id" in ip_where or "high_scale_batch_publications" in ip_where
    assert "HAVING rs_w_total >= 3 OR (ca_w_total >= 5 AND max_reqs >= 50)" in ip_win

    ip_out_sampled_sql, _ = _build_ip_outlier(
        {"request_size_anomaly", "connection_abuse"},
        present=present,
        rollup_span=None,
        filter_clause="",
        row_sample_stride=100,
    )
    assert "INNER JOIN win AS w ON b.raw_ip = w.raw_ip" in ip_out_sampled_sql
    sampled_win, sampled_base = ip_out_sampled_sql.split(") SELECT ", 1)
    for branch in (sampled_win, sampled_base):
        sampled_pre, sampled_where = branch.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in sampled_pre
        assert "batch_id" in sampled_where or "high_scale_batch_publications" in sampled_where
        assert "cityHash64(client_ip) % 100 = 0" in sampled_pre
    assert "HAVING rs_w_total >= 3 OR (ca_w_total >= 5 AND max_reqs >= 50)" in sampled_win
    assert "win_cands AS (" not in ip_out_sql
    assert "WITH win AS (" in ip_out_sql
    assert ip_out_sql.count("FROM request_facts") == 2
    assert ip_out_sql.count("toInt64OrZero(custom_fields['req_header_bytes'])") == 2
    assert ip_out_sql.count("toInt64OrNull(custom_fields['conn_requests'])") == 2
    ip_out_pre, ip_out_where = ip_out_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in ip_out_pre
    assert "batch_id" in ip_out_where or "high_scale_batch_publications" in ip_out_where
    assert "client_ip != ''" in ip_out_pre

    ip_abuse_sql, _ = _build_ip_abuse(
        {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"},
        present=present,
        rollup_span=None,
        filter_clause="",
    )
    assert "FROM base WHERE is_w" not in ip_abuse_sql
    assert "IN (SELECT client_ip FROM request_facts PREWHERE " in ip_abuse_sql

    asn_sql, _ = _build_network_asn(
        {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
        present=present,
        rollup_span=None,
        filter_clause="",
    )
    assert "GROUP BY custom_fields['asn'] HAVING count() >= 20" in asn_sql
    assert "GROUP BY custom_fields['metro'] HAVING count() >= 20" in asn_sql

    fp_sql, _ = _build_fingerprint_spread(
        {"botnet_grouping", "cipher_spread", "residential_fingerprint_dispersion"},
        present=present,
        rollup_span=None,
        filter_clause="",
    )
    assert "HAVING uniqCombined(client_ip) >= 4" in fp_sql


@pytest.mark.no_postgres
def test_insights_metadata_queries_use_prewhere_and_ch248_safe_sql(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    client = _FakeRealClickHouseClient()
    evaluator.insights_endpoint(
        _service(client),
        InsightsRequest(window_size_hrs=24, baseline_hours=168),
        None,
        None,
        force_refresh=True,
    )
    history_sql = next(sql for sql, _ in client.calls if "/* insight:history */" in sql)
    assert "FROM request_facts PREWHERE " in history_sql
    assert not any("/* insight:fields */" in sql for sql, _ in client.calls)
    for sql, _ in client.calls:
        assert ":Array(String)}" not in sql
        assert "} BY " not in sql


@pytest.mark.no_postgres
@pytest.mark.parametrize("is_real_ch", [True, False])
def test_security_bot_efficiency_single_pass_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    is_real_ch: bool,
) -> None:
    import json

    from backend.repositories.security import summarize_bot_efficiency_rows
    from tests.high_scale.test_request_facts_v2_migration import _isolated_chdb

    monkeypatch.setattr(security, "visible_publication_fence_sql", lambda *_a, **_kw: "1=1")
    monkeypatch.setattr(security, "is_real_clickhouse_client", lambda _c: is_real_ch)

    start = datetime(2026, 12, 20, 11, 0, tzinfo=UTC)
    end = datetime(2026, 12, 20, 14, 0, tzinfo=UTC)
    captured: list[tuple[str, dict[str, Any]]] = []

    def _ch_params_to_sql(sql: str, params: dict[str, Any]) -> str:
        rendered = sql
        for k, v in params.items():
            if isinstance(v, datetime):
                lit = f"toDateTime64('{v.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
                rendered = rendered.replace(f"{{{k}:DateTime64(3)}}", lit)
            else:
                esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
                rendered = rendered.replace(f"{{{k}:String}}", f"'{esc}'")
        return rendered

    with _isolated_chdb() as db:

        class _ChdbClient(ClickHouseClient):
            def __init__(self) -> None:
                self._http = SimpleNamespace(_transport=object())

            def execute(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                captured.append((query, dict(params or {})))
                sql = _ch_params_to_sql(query, dict(params or {}))
                raw = db.query(sql, fmt="JSONEachRow").bytes().decode("utf-8")
                return [json.loads(line) for line in raw.splitlines() if line.strip()]

        def _insert_row(
            ordinal: int,
            *,
            svc: str = "svc-insights-sec",
            ts: str = "2026-12-20 12:00:00",
            ip: str = "198.51.100.1",
            ua: str = "",
            referer: str = "",
            resp_bytes: str = "100",
        ) -> str:
            def _s(val: str) -> str:
                return "'" + val.replace("\\", "\\\\").replace("'", "\\'") + "'"

            return (
                f"(generateUUIDv4(), generateUUIDv4(), {_s(svc)}, toDateTime64({_s(ts)}, 3, 'UTC'), "
                f"toDateTime64({_s(ts)}, 3, 'UTC'), {ordinal}, {_s(ip)}, 'US', '/', "
                f"map('ua', {_s(ua)}, 'referer', {_s(referer)}, 'resp_bytes', {_s(resp_bytes)}))"
            )

        values = [
            # Empty UA with huge resp_bytes and valid referer: counts in site_* and ref, never consumes a top-2000 UA slot.
            _insert_row(1, ip="198.51.100.10", ua="", referer="https://www.openai.com/chat", resp_bytes="9999999"),
            # Duplicate IP for same ref stem -> deduped to 1 distinct IP.
            _insert_row(2, ip="198.51.100.10", ua="Mozilla/5.0", referer="https://openai.com/x", resp_bytes="50"),
            _insert_row(3, ip="198.51.100.11", ua="Mozilla/5.0", referer="https://www.openai.com/y", resp_bytes="50"),
            # Bot UA with referer: counts in ua and site_*, excluded from ref.
            _insert_row(
                4, ip="198.51.100.12", ua="GPTBot/1.0", referer="https://www.ignoredbot.com/", resp_bytes="500000"
            ),
            _insert_row(
                5,
                ip="198.51.100.13",
                ua="Mozilla/5.0 Crawler",
                referer="https://www.ignoredbot2.com/",
                resp_bytes="400000",
            ),
            # -user / -externalfetcher prefix extraction (preferred over referer) and empty-prefix fallback to referer.
            _insert_row(
                6, ip="198.51.100.14", ua="ChatGPT-User/1.0", referer="https://www.other.com/x", resp_bytes="300000"
            ),
            _insert_row(7, ip="198.51.100.15", ua="Claude-ExternalFetcher/1.0", referer="-", resp_bytes="250000"),
            _insert_row(
                8, ip="198.51.100.16", ua="Mozilla/5.0 -user", referer="https://www.fallback.org/p", resp_bytes="200000"
            ),
            # Bot UA with -user suffix still excluded from ref, kept in ua and site_*.
            _insert_row(
                15,
                ip="198.51.100.22",
                ua="MyBot-User/1.0",
                referer="https://www.ignoredbot3.com/",
                resp_bytes="120000",
            ),
            # Empty client_ip excluded from ref, kept in ua and site_*.
            _insert_row(9, ip="", ua="Perplexity-User/1.0", referer="https://www.noip.org/p", resp_bytes="150000"),
            # Non-matching referers and unparseable resp_bytes.
            _insert_row(10, ip="198.51.100.17", ua="Mozilla/5.0 BadRef", referer="-", resp_bytes="not-a-number"),
            _insert_row(11, ip="198.51.100.18", ua="Mozilla/5.0 BadUrl", referer="not-a-url", resp_bytes=""),
            # Out-of-window and wrong service_id rows must be excluded.
            _insert_row(
                12,
                svc="other-svc",
                ip="198.51.100.19",
                ua="GPTBot/1.0",
                referer="https://www.wrongsvc.com/",
                resp_bytes="888888",
            ),
            _insert_row(
                13,
                ts="2026-12-20 10:59:59",
                ip="198.51.100.20",
                ua="GPTBot/1.0",
                referer="https://www.early.com/",
                resp_bytes="777777",
            ),
            _insert_row(
                14,
                ts="2026-12-20 14:00:00",
                ip="198.51.100.21",
                ua="GPTBot/1.0",
                referer="https://www.late.com/",
                resp_bytes="666666",
            ),
        ]
        # 2,005 distinct non-empty UAs with unique resp_bytes (1001..3005) to test the exact top-2000 cutoff.
        for i in range(2005):
            values.append(
                _insert_row(
                    100 + i, ip=f"203.0.113.{i % 250}", ua=f"TailClient/{i}", referer="", resp_bytes=str(1001 + i)
                )
            )

        db.query(
            "INSERT INTO request_facts "
            "(event_id, batch_id, service_id, event_timestamp, ingest_timestamp, line_ordinal, client_ip, country, url, custom_fields) "
            "VALUES " + ", ".join(values)
        )

        client = _ChdbClient()
        req = SimpleNamespace(filters={})
        scope = security._scope(_service(client), req, start.isoformat(), end.isoformat())
        fused_summary = security._bot_efficiency(_service(client), scope)

        assert len(captured) == 1
        bot_sql, bot_params = captured[0]
        assert bot_sql.count("FROM request_facts") == 2
        assert "UNION ALL" in bot_sql
        assert ("PREWHERE " in bot_sql) is is_real_ch

        rendered_fused = _ch_params_to_sql(bot_sql, bot_params)
        fused_rows = [
            json.loads(line)
            for line in db.query(rendered_fused, fmt="JSONEachRow").bytes().decode("utf-8").splitlines()
            if line.strip()
        ]
        explain_fused = db.query(f"EXPLAIN indexes = 1 {rendered_fused}").bytes().decode("utf-8")
        assert explain_fused.count("ReadFromMergeTree") == 2

        where_kw = "PREWHERE" if is_real_ch else "WHERE"
        uniq_fn = "uniqCombined64" if is_real_ch else "uniqExact"
        ref_where = (
            "WHERE client_ip != '' AND ("
            "(custom_fields['referer'] != '' AND custom_fields['referer'] != '-') "
            "OR positionCaseInsensitive(custom_fields['ua'], '-user') > 0 "
            "OR positionCaseInsensitive(custom_fields['ua'], '-externalfetcher') > 0"
            ") AND NOT multiSearchAnyCaseInsensitive(custom_fields['ua'], "
            "['bot', 'crawler', 'spider', 'slurp', 'archiver', 'scraper', 'externalagent', 'extended', 'headless'])"
            if is_real_ch
            else "WHERE __WHERE__ AND client_ip != '' AND ("
            "(custom_fields['referer'] != '' AND custom_fields['referer'] != '-') "
            "OR positionCaseInsensitive(custom_fields['ua'], '-user') > 0 "
            "OR positionCaseInsensitive(custom_fields['ua'], '-externalfetcher') > 0"
            ") AND NOT match(lower(custom_fields['ua']), "
            "'(bot|crawler|spider|slurp|archiver|scraper|externalagent|extended|headless)')"
        )
        ref_stem_expr = (
            "ifNull(nullIf(if(positionCaseInsensitive(custom_fields['ua'], '-user') > 0 "
            "OR positionCaseInsensitive(custom_fields['ua'], '-externalfetcher') > 0, "
            "lower(extract(custom_fields['ua'], '(?i)([a-z0-9]+)-(?:user|externalfetcher)')), ''), ''), "
            "lower(extract(custom_fields['referer'], '(?i)https?://(?:www\\\\.)?([^/.:;\\\\s]+)')))"
            if is_real_ch
            else "ifNull(nullIf(if(positionCaseInsensitive(custom_fields['ua'], '-user') > 0 "
            "OR positionCaseInsensitive(custom_fields['ua'], '-externalfetcher') > 0, "
            "extract(lower(custom_fields['ua']), '([a-z0-9]+)-(?:user|externalfetcher)'), ''), ''), "
            "extract(lower(custom_fields['referer']), 'https?://(?:www\\\\.)?([^/.:;\\\\s]+)'))"
        )
        ref_from = (
            f"FROM request_facts PREWHERE __WHERE__ {ref_where}" if is_real_ch else f"FROM request_facts {ref_where}"
        )
        ref_sql = _ch_params_to_sql(
            f"""
            WITH ua_all AS (
                SELECT custom_fields['ua'] AS key, count() AS cnt,
                       ifNull(sum(toInt64OrZero(custom_fields['resp_bytes'])), 0) AS resp_bytes,
                       sum(count()) OVER () AS site_cnt,
                       ifNull(sum(sum(toInt64OrZero(custom_fields['resp_bytes']))) OVER (), 0) AS site_resp_bytes
                FROM request_facts {where_kw} __WHERE__ GROUP BY key
            ),
            ua_agg AS (
                SELECT 'ua' AS kind, key, cnt, resp_bytes, site_cnt, site_resp_bytes
                FROM ua_all WHERE key != '' ORDER BY resp_bytes DESC, cnt DESC LIMIT 2000
            ),
            ref_extracted AS (
                SELECT client_ip AS ip, {ref_stem_expr} AS ref_stem {ref_from}
            ),
            ref_agg AS (
                SELECT 'ref' AS kind, ref_stem AS key, {uniq_fn}(ip) AS cnt,
                       toInt64(0) AS resp_bytes, toUInt64(0) AS site_cnt, toInt64(0) AS site_resp_bytes
                FROM ref_extracted WHERE ref_stem != '' GROUP BY ref_stem
            )
            SELECT kind, key, cnt, resp_bytes, site_cnt, site_resp_bytes FROM ua_agg
            UNION ALL SELECT kind, key, cnt, resp_bytes, site_cnt, site_resp_bytes FROM ref_agg
            """.replace("__WHERE__", scope.where),
            scope.params,
        )
        explain_ref = db.query(f"EXPLAIN indexes = 1 {ref_sql}").bytes().decode("utf-8")
        assert explain_ref.count("ReadFromMergeTree") == 2

        ref_rows = [
            json.loads(line)
            for line in db.query(ref_sql, fmt="JSONEachRow").bytes().decode("utf-8").splitlines()
            if line.strip()
        ]

        def _norm(rows: list[dict[str, Any]]) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
            ua = sorted(
                (r["key"], int(r["cnt"]), int(r["resp_bytes"]), int(r["site_cnt"]), int(r["site_resp_bytes"]))
                for r in rows
                if r["kind"] == "ua"
            )
            ref = sorted(
                (r["key"], int(r["cnt"]), int(r["resp_bytes"]), int(r["site_cnt"]), int(r["site_resp_bytes"]))
                for r in rows
                if r["kind"] == "ref"
            )
            return ua, ref

        fused_ua, fused_ref = _norm(fused_rows)
        ref_ua, ref_ref = _norm(ref_rows)
        assert len(fused_ua) == 2000
        assert fused_ua == ref_ua
        assert fused_ref == ref_ref
        assert fused_ref == [
            ("chatgpt", 1, 0, 0, 0),
            ("claude", 1, 0, 0, 0),
            ("fallback", 1, 0, 0, 0),
            ("openai", 2, 0, 0, 0),
        ]

        ref_ua_row = next(r for r in ref_rows if r["kind"] == "ua")
        site_row = [("site", "", int(ref_ua_row["site_cnt"]), int(ref_ua_row["site_resp_bytes"]))]
        ref_tagged = site_row + [(str(r["kind"]), str(r["key"]), int(r["cnt"]), int(r["resp_bytes"])) for r in ref_rows]
        assert fused_summary == summarize_bot_efficiency_rows(ref_tagged)


@pytest.mark.no_postgres
@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_security_bot_efficiency_grouping_sets_low_cardinality_and_empty_ua(
    monkeypatch: pytest.MonkeyPatch,
    enable_analyzer: int,
) -> None:
    import json

    from backend.core.clickhouse.client import rewrite_materialized_cf_sql
    from tests.high_scale.test_request_facts_v2_migration import _isolated_chdb

    monkeypatch.setattr(security, "visible_publication_fence_sql", lambda *_a, **_kw: "1=1")
    monkeypatch.setattr(security, "is_real_clickhouse_client", lambda _c: True)

    start = datetime(2026, 12, 20, 11, 0, tzinfo=UTC)
    end = datetime(2026, 12, 20, 14, 0, tzinfo=UTC)

    def _render(sql: str, params: dict[str, Any]) -> str:
        rendered = rewrite_materialized_cf_sql(sql, params, table="request_facts")
        for k, v in params.items():
            if isinstance(v, datetime):
                lit = f"toDateTime64('{v.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
                rendered = rendered.replace(f"{{{k}:DateTime64(3)}}", lit)
            else:
                esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
                rendered = rendered.replace(f"{{{k}:String}}", f"'{esc}'")
        return rendered

    with _isolated_chdb() as db:
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        db.query("DROP TABLE IF EXISTS request_facts")
        db.query(
            """
            CREATE TABLE request_facts (
                service_id String,
                event_timestamp DateTime64(3, 'UTC'),
                client_ip String,
                `_cf_ua` LowCardinality(String) DEFAULT '',
                `_cf_referer` LowCardinality(String) DEFAULT '',
                `_cf_resp_bytes` LowCardinality(String) DEFAULT '',
                `_cf_sample_prob` String DEFAULT ''
            ) ENGINE = MergeTree ORDER BY (service_id, event_timestamp)
            """
        )

        class _LcClient(ClickHouseClient):
            def __init__(self) -> None:
                self._http = SimpleNamespace(_transport=object())
                self.last_sql = ""

            def execute(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                self.last_sql = _render(query, dict(params or {}))
                raw = db.query(self.last_sql, fmt="JSONEachRow").bytes().decode("utf-8")
                return [json.loads(line) for line in raw.splitlines() if line.strip()]

        client = _LcClient()
        scope = security._scope(_service(client), SimpleNamespace(filters={}), start.isoformat(), end.isoformat())
        # Empty table returns no rows.
        assert security._bot_efficiency(_service(client), scope) == []
        assert "`_cf_ua` AS ua" in client.last_sql
        assert "ARRAY JOIN" not in client.last_sql

        # Empty-UA-only + empty-IP rows: site totals include all rows, ref excludes empty IP, ua output omits key=''.
        db.query(
            """
            INSERT INTO request_facts
            (service_id, event_timestamp, client_ip, `_cf_ua`, `_cf_referer`, `_cf_resp_bytes`) VALUES
            ('svc-insights-sec', toDateTime64('2026-12-20 12:00:00', 3, 'UTC'), '198.51.100.1', '', 'https://www.openai.com/chat', '900'),
            ('svc-insights-sec', toDateTime64('2026-12-20 12:01:00', 3, 'UTC'), '', '', 'https://www.openai.com/chat', '100')
            """
        )
        rows = client.execute(client.last_sql.replace("/* hs_security:bot_efficiency */ ", ""))
        assert [
            (r["kind"], r["key"], int(r["cnt"]), int(r["resp_bytes"]), int(r["site_cnt"]), int(r["site_resp_bytes"]))
            for r in rows
        ] == [("ref", "openai", 1, 0, 0, 0)]
        # Verify ua stays LowCardinality(String) inside the GROUPING SETS query.
        type_raw = (
            db.query(
                "SELECT toTypeName(ua) AS t FROM ("
                "SELECT grouping(ua) AS g_ua, ua, ref_stem "
                "FROM (SELECT `_cf_ua` AS ua, `_cf_referer` AS ref_stem FROM request_facts) "
                "GROUP BY GROUPING SETS ((ua), (ref_stem))"
                ") LIMIT 1",
                fmt="JSONEachRow",
            )
            .bytes()
            .decode("utf-8")
        )
        assert json.loads(type_raw)["t"] == "LowCardinality(String)"

        # Add a bot UA row: site_resp_bytes must include the empty-UA rows (900 + 100 + 500 = 1500).
        db.query(
            """
            INSERT INTO request_facts
            (service_id, event_timestamp, client_ip, `_cf_ua`, `_cf_referer`, `_cf_resp_bytes`) VALUES
            ('svc-insights-sec', toDateTime64('2026-12-20 12:02:00', 3, 'UTC'), '198.51.100.2', 'GPTBot/1.0', 'https://www.openai.com/x', '500')
            """
        )
        summary = security._bot_efficiency(_service(client), scope)
        assert len(summary) == 1
        assert summary[0]["request_count"] == 1
        assert summary[0]["resp_bytes"] == 500
        assert summary[0]["bandwidth_pct"] == round(500 * 100.0 / 1500, 2)
        assert summary[0]["referrals"] == 1
