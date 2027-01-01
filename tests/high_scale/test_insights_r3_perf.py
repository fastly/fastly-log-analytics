from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.insights import batches, evaluator, sql_queries
from backend.repositories.insights import registry

pytestmark = pytest.mark.no_postgres


def _all_fields() -> frozenset[str]:
    fields: set[str] = {
        "url",
        "ip",
        "status",
        "cache",
        "elapsed",
        "ottfb",
        "ost",
        "pop",
        "server_region",
        "city",
        "region",
        "country",
        "ua",
        "referer",
        "resp_bytes",
        "req_header_bytes",
        "conn_requests",
        "ja4",
        "tls_ciphers_sha",
        "asn",
        "p_type",
        "fastly_error",
        "ddos_detected",
        "resp_vary",
    }
    for d in registry.get_all():
        fields.update(d.required_fields)
    return frozenset(fields)


def test_sparse_lowcard_detectors_put_selective_pred_first_in_prewhere() -> None:
    ddos_sql = sql_queries.ddos_detection_events_buckets_sql(table="request_facts")
    ddos_pre, ddos_where = ddos_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "custom_fields['ddos_detected']" in ddos_pre
    assert "batch_id" not in ddos_pre
    assert "event_timestamp" not in ddos_pre
    assert "service_id={service_id:String}" in ddos_where
    assert "event_timestamp >= {window_start:DateTime64(3)}" in ddos_where

    ferr_sql = sql_queries._base_sql(
        sql_queries.DETECTIONS["fastly_error_spike"],
        "fastly_error_spike",
        baseline_hours=24.0,
        window_hours=1.0,
        table="request_facts",
    )
    ferr_pre, ferr_where = ferr_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "custom_fields['fastly_error'] != ''" in ferr_pre
    assert "batch_id" not in ferr_pre
    assert "event_timestamp" not in ferr_pre
    assert "service_id={service_id:String}" in ferr_where
    assert "event_timestamp >= {baseline_start:DateTime64(3)}" in ferr_where

    vary_sql = sql_queries._base_sql(
        sql_queries.DETECTIONS["vary_fragmentation"],
        "vary_fragmentation",
        window_hours=24.0,
        table="request_facts",
    )
    vary_pre, vary_where = vary_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "multiSearchAnyCaseInsensitive(custom_fields['resp_vary'], ['*', 'cookie', 'user-agent'])" in vary_pre
    assert " OR " not in vary_pre
    assert "positionCaseInsensitive(" not in vary_pre
    assert "resp_vary'] != '' AND" not in vary_pre
    assert "batch_id" not in vary_pre
    assert "service_id={service_id:String}" in vary_pre
    assert "event_timestamp >= {window_start:DateTime64(3)}" in vary_pre
    assert vary_pre.index("service_id={service_id:String}") < vary_pre.index("multiSearchAnyCaseInsensitive(")
    assert vary_pre.index("event_timestamp >= {window_start:DateTime64(3)}") < vary_pre.index(
        "multiSearchAnyCaseInsensitive("
    )
    assert "custom_fields['resp_vary'] = '*'" in vary_where


def test_batch_ip_outlier_overflow_uses_single_pass_split_fence(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 28, 9, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    for flag, rs_expr, ca_expr in (
        ("false", "toInt64OrZero(custom_fields['req_header_bytes'])", "toInt64OrNull(custom_fields['conn_requests'])"),
        ("true", "toInt64(`_cf_req_header_bytes`)", "toInt64(`_cf_conn_requests`)"),
    ):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", flag)
        sql, _ = batches._build_ip_outlier(
            {"request_size_anomaly", "connection_abuse"},
            present=set(_all_fields()),
            rollup_span=None,
            filter_clause="",
            baseline_hours=24.0,
            window_hours=1.0,
            candidates={"ip": None},
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        assert "win_cands AS (" not in sql
        assert "WITH win AS (" in sql
        win_part, base_part = sql.split(") SELECT ", 1)
        assert rs_expr in win_part and rs_expr in base_part
        assert ca_expr in win_part and ca_expr in base_part
        assert "HAVING rs_w_total >= 3 OR (ca_w_total >= 5 AND max_reqs >= 50)" in win_part
        assert "quantileTDigestIf(0.95)(b.rs_val, w.rs_w_total >= 3 AND b.rs_val > 0)" in base_part
        assert "quantileTDigestIf(0.95)(b.ca_val, w.ca_w_total >= 5 AND w.max_reqs >= 50 AND b.ca_val > 0)" in base_part
        for branch in (win_part, base_part):
            pre, where = branch.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert "batch_id" not in pre
            assert "batch_id" in where or "high_scale_batch_publications" in where


def test_batch_fingerprint_spread_puts_candidate_prewhere_first() -> None:
    now = datetime(2026, 12, 28, 9, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    params: dict[str, Any] = {}
    sql, _ = batches._build_fingerprint_spread(
        {"botnet_grouping", "cipher_spread", "residential_fingerprint_dispersion"},
        present=set(_all_fields()),
        rollup_span=None,
        filter_clause="",
        baseline_hours=24.0,
        window_hours=1.0,
        candidates={"fp": ["t12d_fp"], "cipher": ["sha_1"]},
        candidate_params=params,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    pre, where = sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "service_id={service_id:String}" in pre
    assert "event_timestamp >=" in pre
    assert "IN JSONExtract({cand_fp_0:String}, 'Array(String)')" in pre
    assert "IN JSONExtract({cand_cipher_0:String}, 'Array(String)')" in pre
    assert "AS _in_fp" in pre and "AS _in_cipher" in pre
    assert "batch_id" not in pre
    assert "batch_id" in where or "high_scale_batch_publications" in where


def test_batch_latency_dim_keeps_exact_quantile_and_splits_batch_fence() -> None:
    now = datetime(2026, 12, 28, 9, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(days=7)
    sql, _ = batches._build_latency_dim(
        {"pop_latency_regression", "region_latency", "city_latency_regressions"},
        present=set(_all_fields()),
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert "quantileIf(0.95)" in sql
    assert "quantileTDigestIf(0.95)" not in sql
    base_part = sql.split("WITH base AS (", 1)[1].split(", expanded AS (", 1)[0]
    pre, where = base_part.rsplit(" FROM request_facts PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "service_id={service_id:String}" in pre
    assert "batch_id" not in pre
    assert "batch_id" in where or "high_scale_batch_publications" in where


def test_stale_browser_version_groups_by_cv_directly() -> None:
    now = datetime(2026, 12, 28, 9, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(days=7)
    sql = sql_queries._base_sql(
        sql_queries.DETECTIONS["stale_browser_version"],
        "stale_browser_version",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        table="request_facts",
    )
    assert "by_ua AS (" not in sql
    assert "by_cv AS (" in sql
    assert "GROUP BY cv" in sql
    assert "uniqCombinedIf(client_ip, event_timestamp >= {window_start:DateTime64(3)}) AS w_ips" in sql
    assert "extract(ua," not in sql
    assert "positionCaseInsensitive(ua," not in sql
    assert "multiSearchAnyCaseInsensitive(ua," not in sql
    assert "_chrome_ver IN (SELECT extract(" not in sql
    assert sql.count("FROM request_facts") == 1
    pre, where = sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in pre
    assert "batch_id" in where or "high_scale_batch_publications" in where


def test_crawler_disparity_uses_literal_arrays_and_splits_batch_fence(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr(
        "backend.config.active_log_field_ids",
        lambda _cfg: frozenset({"ua", "referer", "ip", "resp_bytes", "timestamp"}),
    )
    bots_sql = sql_queries.crawler_disparity_bots_sql("bot_stem IN ['google']", table="request_facts")
    b_pre, b_where = bots_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "service_id={service_id:String}" in b_pre
    assert "batch_id" not in b_pre
    assert "batch_id" in b_where or "high_scale_batch_publications" in b_where

    ref_sql = sql_queries.crawler_disparity_referrals_sql(
        cand_bots_arr="['google']",
        cand_cons_arr="['ggl']",
        cand_doms_arr="['']",
        table="request_facts",
    )
    r_pre, r_where = ref_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "service_id={service_id:String}" in r_pre
    assert "batch_id" not in r_pre
    assert "batch_id" in r_where or "high_scale_batch_publications" in r_where

    now = datetime(2026, 12, 28, 9, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    seen_queries: dict[str, str] = {}

    class _CrawlerClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": b_start - timedelta(hours=1),
                        "window_total": 1000,
                        "min_sample_prob": 1.0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask(frozenset({"ua", "referer", "ip", "resp_bytes"})),
                        "window_mask": insight_capture_mask(frozenset({"ua", "referer", "ip", "resp_bytes"})),
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                    }
                ]
            if "/* insight:crawler_disparity_candidates */" in sql:
                seen_queries["cand"] = sql
                return [{"bot_stem": "google"}]
            if "/* insight:crawler_disparity_bots */" in sql:
                seen_queries["bots"] = sql
                return [
                    {
                        "bot_stem": "google",
                        "raw_tok": "googlebot",
                        "ua_dom": "google",
                        "w_crawls": 500,
                        "b_crawls": 100,
                        "w_bytes": 10000,
                        "b_bytes": 2000,
                    }
                ]
            if "/* insight:crawler_disparity_referral_matches */" in sql:
                return [{"_k": "ref", "val": "https://www.google.com/"}]
            if "/* insight:crawler_disparity_referrals */" in sql:
                seen_queries["refs"] = sql
                return [{"bot_stem": "google", "w_referrals": 1, "b_referrals": 1}]
            if "/* insight:crawler_disparity_site_totals */" in sql:
                return [{"site_resp_total": 100000}]
            return []

    svc = SimpleNamespace(service_id="svc-test", client=_CrawlerClient())
    evaluator._evaluate(
        svc,
        window_hours=1.0,
        baseline_hours=24.0,
        clamp_start=None,
        clamp_end=now.isoformat(),
        mask_ips=False,
        filter_clause="",
        filter_params={},
        enabled_fields=frozenset({"ua", "referer", "ip", "resp_bytes", "timestamp"}),
    )
    assert "bots" in seen_queries and "refs" in seen_queries
    assert "JSONExtract(" not in seen_queries["bots"]
    assert "JSONExtract(" not in seen_queries["refs"]
    assert "['google']" in seen_queries["refs"]


def test_new_probe_urls_runs_window_first_and_skips_base_when_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr(
        "backend.config.active_log_field_ids",
        lambda _cfg: frozenset({"url", "status", "timestamp"}),
    )
    now = datetime(2026, 12, 28, 9, 0, tzinfo=UTC)
    b_start = now - timedelta(hours=25)
    calls: list[str] = []

    class _ProbeClient:
        def __init__(self, prior_urls: list[str], base_rows: list[dict[str, Any]] | None = None) -> None:
            self._prior_urls = prior_urls
            self._base_rows = base_rows or []

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": b_start - timedelta(hours=1),
                        "window_total": 1000,
                        "min_sample_prob": 1.0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask(frozenset({"url", "status"})),
                        "window_mask": insight_capture_mask(frozenset({"url", "status"})),
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                    }
                ]
            if "/* insight:new_probe_urls_window */" in sql:
                calls.append("window")
                return [{"url": "/.env"}, {"url": "/wp-login.php"}]
            if "/* insight:new_probe_urls_prior */" in sql:
                calls.append("prior")
                assert "'/.env'" in sql and "'/wp-login.php'" in sql
                return [{"url": u} for u in self._prior_urls]
            if "/* insight:new_probe_urls */" in sql:
                calls.append("base")
                assert "probe_w_urls" not in sql
                assert "'/wp-login.php'" in sql
                return self._base_rows
            return []

    svc_empty = SimpleNamespace(service_id="svc-test", client=_ProbeClient(["/.env", "/wp-login.php"]))
    env_empty, has_err_empty = evaluator._evaluate(
        svc_empty,  # type: ignore[arg-type]
        window_hours=1.0,
        baseline_hours=24.0,
        clamp_start=None,
        clamp_end=now.isoformat(),
        mask_ips=False,
        filter_clause="",
        filter_params={},
        enabled_fields=frozenset({"url", "status", "timestamp"}),
    )
    assert not has_err_empty
    assert calls == ["window", "prior"]
    assert all(c["id"] != "new_probe_urls" or not c["items"] for c in env_empty["insights"])

    calls.clear()
    svc_hit = SimpleNamespace(
        service_id="svc-test",
        client=_ProbeClient(
            ["/.env"],
            base_rows=[{"url": "/wp-login.php", "w_cnt": 5, "b_cnt": 0, "w_error_pct": 100.0}],
        ),
    )
    env_hit, has_err_hit = evaluator._evaluate(
        svc_hit,  # type: ignore[arg-type]
        window_hours=1.0,
        baseline_hours=24.0,
        clamp_start=None,
        clamp_end=now.isoformat(),
        mask_ips=False,
        filter_clause="",
        filter_params={},
        enabled_fields=frozenset({"url", "status", "timestamp"}),
    )
    assert not has_err_hit
    assert calls == ["window", "prior", "base"]
    probe_card = next(c for c in env_hit["insights"] if c["id"] == "new_probe_urls")
    assert len(probe_card["items"]) == 1


def test_split_visible_fact_clauses_separates_pk_and_batch_fence() -> None:
    pk_scope, batch_fence = sql_queries.split_visible_fact_clauses("request", table="request_facts")
    assert "service_id={service_id:String}" in pk_scope
    assert "publication_state='visible'" in pk_scope
    assert "batch_id" not in pk_scope
    assert "batch_id" in batch_fence or "high_scale_batch_publications" in batch_fence
