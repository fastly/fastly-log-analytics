from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.params import _parameter
from backend.high_scale._common import clickhouse_string_literal
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.insights import batches, evaluator, rollup, sql_queries
from tests.high_scale._ch_test_helpers import ALL_FIELDS

pytestmark = pytest.mark.no_postgres

_PARAM_RE = re.compile(r"\{([a-zA-Z_][a-zA-Z0-9_]*):[^}]+\}")


def _render_sql(sql: str, params: dict[str, Any]) -> str:
    def _sub(m: re.Match[str]) -> str:
        val = params[m.group(1)]
        if isinstance(val, datetime):
            return f"toDateTime64('{val.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
        if isinstance(val, str):
            return clickhouse_string_literal(val)
        return _parameter(val)

    return _PARAM_RE.sub(_sub, sql)


def test_ip_outlier_overflow_single_pass_respects_active_and_single_eval(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(days=7)

    for flag, rs_expr, cand_rs_expr, ca_expr in (
        (
            "false",
            "toInt64OrZero(custom_fields['req_header_bytes'])",
            "toInt64OrZero(custom_fields['req_header_bytes'])",
            "toInt64OrNull(custom_fields['conn_requests'])",
        ),
        ("true", "toInt64(`_cf_req_header_bytes`)", "`_cf_req_header_bytes`", "toInt64(`_cf_conn_requests`)"),
    ):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", flag)
        rs_only_sql, src = batches._build_ip_outlier(
            {"request_size_anomaly"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            baseline_hours=168.0,
            window_hours=24.0,
            candidates={"ip": None},
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            row_sample_stride=100,
        )
        assert src == "fact"
        assert "win_cands AS (" not in rs_only_sql
        assert "conn_requests" not in rs_only_sql
        rs_win, rs_base = rs_only_sql.split(") SELECT ", 1)
        assert rs_win.count(rs_expr) == 1 and rs_base.count(rs_expr) == 1
        assert "HAVING rs_w_total >= 3" in rs_win
        assert "quantileTDigestIf(0.95)(b.rs_val, b.rs_val > 0)" in rs_base
        for branch in (rs_win, rs_base):
            pre, where = branch.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert "batch_id" not in pre
            assert "batch_id" in where or "high_scale_batch_publications" in where

        cand_sql = batches._build_ip_outlier_candidates(
            {"request_size_anomaly"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            window_hours=24.0,
            window_start=w_start,
            window_end=now,
            row_sample_stride=100,
        )
        assert cand_sql.count(f"{cand_rs_expr} AS _rs_val") == 1
        if flag == "true":
            assert "toInt64(`_cf_req_header_bytes`)" not in cand_sql
        c_pre, c_where = cand_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in c_pre
        assert "batch_id" in c_where or "high_scale_batch_publications" in c_where

        both_sql, _ = batches._build_ip_outlier(
            {"request_size_anomaly", "connection_abuse"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            baseline_hours=168.0,
            window_hours=24.0,
            candidates={"ip": None},
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        assert "win_cands AS (" not in both_sql
        both_win, both_base = both_sql.split(") SELECT ", 1)
        assert both_win.count(rs_expr) == 1 and both_base.count(rs_expr) == 1
        assert both_win.count(ca_expr) == 1 and both_base.count(ca_expr) == 1


def test_ip_outlier_skips_candidates_scan_when_24h_high_stride(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr(
        "backend.config.active_log_field_ids",
        lambda _cfg: frozenset({"ip", "req_header_bytes", "timestamp"}),
    )
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    b_start = now - timedelta(hours=192)
    seen: list[str] = []

    class _FakeClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            tag = sql.split("*/", 1)[0].strip() if sql.startswith("/*") else sql[:40]
            seen.append(tag)
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": b_start - timedelta(hours=1),
                        "window_total": 100_000_000,
                        "min_sample_prob": 1.0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask(frozenset({"ip", "req_header_bytes"})),
                        "window_mask": insight_capture_mask(frozenset({"ip", "req_header_bytes"})),
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                    }
                ]
            return []

    monkeypatch.setattr(
        "backend.high_scale.network._hs_estimated_window_rows",
        lambda *_a, **_kw: 120_000_000.0,
    )
    monkeypatch.setattr(
        "backend.high_scale.network._network_row_count_stride",
        lambda *_a, **_kw: 100,
    )
    monkeypatch.setattr(evaluator, "is_real_clickhouse_client", lambda *_a, **_kw: True)
    svc = SimpleNamespace(service_id="svc-r6-ip-out", client=_FakeClient())
    evaluator._evaluate(
        svc,
        window_hours=24.0,
        baseline_hours=168.0,
        clamp_start=None,
        clamp_end=now.isoformat(),
        mask_ips=False,
        filter_clause="",
        filter_params={},
        enabled_fields=frozenset({"ip", "req_header_bytes", "timestamp"}),
    )
    assert "/* insight:batch_ip_outlier_candidates" in seen
    assert "/* insight:batch_ip_outlier" not in seen


def test_latency_dim_skips_win_cities_at_all_strides() -> None:
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(days=7)

    for stride in (100, 4):
        sql, _ = batches._build_latency_dim(
            {"pop_latency_regression", "region_latency", "city_latency_regressions"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            baseline_hours=168.0,
            window_hours=24.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            row_sample_stride=stride,
        )
        assert "IN (SELECT custom_fields['city']" not in sql
        assert "city_ok" not in sql
        assert "quantileIf(0.95)(assumeNotNull(elapsed), is_w) / 1000.0 AS w_p95" in sql
        assert "grouping(city) = 0, city != '' AND w_total >= 10 AND b_total >= 50" in sql


def test_crawler_disparity_referrals_pushes_stem_match_into_prewhere_and_matches_edge_cases() -> None:
    sql = sql_queries.crawler_disparity_referrals_sql(
        cand_bots_arr="['google', 'bing', 'gpt']",
        cand_cons_arr="['ggl', 'bng', 'gpt']",
        cand_doms_arr="['google', 'bing', 'openai']",
        cand_doms_non_empty_arr="['google', 'bing', 'openai']",
        cand_cons_ge3_arr="['ggl', 'bng', 'gpt']",
        cand_bots_ge3_arr="['google', 'bing', 'gpt']",
        table="request_facts",
    )
    assert "WITH ref_vals AS (" not in sql
    assert "ua_vals AS (" not in sql
    assert sql.count("FROM request_facts PREWHERE ") == 1
    assert "INNER JOIN " not in sql and "LEFT JOIN " not in sql
    pre, where = sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in pre
    assert "batch_id" in where or "high_scale_batch_publications" in where

    import chdb.session as chdb_session

    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=1)
    bid = "11111111-1111-1111-1111-111111111111"
    with chdb_session.Session() as db:
        db.query("CREATE DATABASE IF NOT EXISTS t_r6_crawler")
        db.query("USE t_r6_crawler")
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{bid}', 'visible', 1, '2026-12-28 11:00:00.000')"
        )
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, "
            "custom_fields Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        rows = [
            ("2026-12-28 11:10:00.000", "1.1.1.1", "Mozilla/5.0", "https://www.google.com/search?q=1"),
            ("2026-12-28 11:11:00.000", "1.1.1.2", "ChatGPT-User/1.0", "-"),
            ("2026-12-28 11:12:00.000", "1.1.1.3", "Mozilla/5.0", "https://openai.com/"),
            ("2026-12-28 11:13:00.000", "1.1.1.4", "Mozilla/5.0", "https://example.org/"),
            ("2026-12-28 11:14:00.000", "1.1.1.5", "Googlebot/2.1", "https://www.google.com/"),
            ("2026-12-28 10:10:00.000", "2.2.2.1", "Mozilla/5.0", "https://www.bing.com/"),
            ("2026-12-28 10:11:00.000", "2.2.2.2", "OAI-ExternalFetcher/1.0", ""),
        ]
        vals = ", ".join(
            f"('svc1', '{ts}', '{bid}', 'visible', '{ip}', map('ua', '{ua}', 'referer', '{ref}'))"
            for ts, ip, ua, ref in rows
        )
        db.query(f"INSERT INTO request_facts VALUES {vals}")
        rendered = _render_sql(
            sql,
            {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start, "window_end": now},
        )
        for analyzer in (0, 1):
            out = json.loads(str(db.query(f"{rendered} ORDER BY bot_stem SETTINGS enable_analyzer={analyzer}", "JSON")))
            got = {r["bot_stem"]: (int(r["w_referrals"]), int(r["b_referrals"])) for r in out["data"]}
            assert got == {"bing": (0, 1), "google": (1, 0), "gpt": (2, 0)}, (analyzer, got)


def test_url_cache_wraps_branches_and_scoped_rollup_uses_in_latest_markers() -> None:
    end = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = end - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)
    r_span = (b_start + timedelta(hours=1), w_start)

    uc_sql, src = batches._build_url_cache(
        {"cache_collapse", "cacheability_regression"},
        present={"url", "cache"},
        rollup_span=r_span,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=end,
    )
    assert src == "mixed"
    assert "GROUP BY url, cache" not in uc_sql
    assert "GROUP BY url" in uc_sql
    assert "win_urls AS (" in uc_sql
    assert "sum(p_w_total) AS p_w_total" in uc_sql
    assert "sum(p_b_total) AS p_b_total" in uc_sql

    eff_sql = rollup.scoped_effective_rollup_from_sql(
        "geo",
        "rollup_start",
        "rollup_end",
        columns=("country", "cf_city", "cf_region", "request_count"),
    )
    assert "FROM request_insight_hourly_v2_repair FINAL" in eff_sql
    repair_branch = eff_sql.split("FROM request_insight_hourly_v2_repair FINAL ", 1)[1]
    repair_pre, repair_after_pre = repair_branch.split(" WHERE ", 1)
    assert "(bucket_start, batch_id) IN (SELECT bucket_start, batch_id FROM latest_markers)" in repair_pre
    assert "INNER JOIN latest_markers AS m" in repair_after_pre
    assert "r.repair_generation = m.repair_generation" in repair_after_pre
