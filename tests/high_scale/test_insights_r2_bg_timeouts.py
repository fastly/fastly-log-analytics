"""Regression tests for Round 2 High-Scale Insights background timeout fixes."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, workload_scope
from backend.high_scale.insights import batches, evaluator, rollup, sql_queries

pytestmark = pytest.mark.no_postgres


def test_uncovered_window_tail_samples_when_rows_exceed_exact_budget() -> None:
    now = datetime(2026, 12, 28, 6, 20, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)
    b_span = (b_start + timedelta(hours=1), w_start - timedelta(hours=1))
    w_span = (w_start, now - timedelta(minutes=80))

    for builder, active, present in (
        (batches._build_url_cache, {"cache_collapse", "cacheability_regression"}, {"url", "cache"}),
        (batches._build_geo, {"new_country_traffic", "city_surges"}, {"country", "city", "region"}),
        (batches._build_misc, {"cache_hit_cliff", "method_drift"}, {"cache", "method"}),
        (batches._build_asn, {"asn_concentration", "new_asn_traffic"}, {"asn"}),
    ):
        dense_sql, dense_src = builder(
            active,
            present=present,
            rollup_span=b_span,
            window_rollup_span=w_span,
            filter_clause="",
            baseline_hours=168.0,
            window_hours=24.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            row_sample_stride=100,
            uncovered_window_rows=84_800_000.0,
        )
        assert dense_src == "mixed"
        assert "toFloat64(100)" in dense_sql.split("base AS (", 1)[1].split("UNION ALL", 1)[0]

        small_sql, small_src = builder(
            active,
            present=present,
            rollup_span=b_span,
            window_rollup_span=w_span,
            filter_clause="",
            baseline_hours=168.0,
            window_hours=24.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            row_sample_stride=100,
            uncovered_window_rows=500_000.0,
        )
        assert small_src == "mixed"
        assert "toFloat64(100)" not in small_sql.split("base AS (", 1)[1].split("UNION ALL", 1)[0]


def test_ip_abuse_candidates_filters_lowcard_before_hash_and_bounds_dense_short_window() -> None:
    now = datetime(2026, 12, 28, 6, 14, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    sql = batches._build_ip_abuse_candidates(
        {"content_discovery", "credential_enumeration", "orphaned_deep_crawl"},
        present={"url", "status", "referer"},
        rollup_span=None,
        filter_clause="",
        window_hours=1.0,
        window_start=w_start,
        window_end=now,
        row_sample_stride=50,
        est_window_rows=67_000_000.0,
    )
    prewhere = sql.split("PREWHERE ", 1)[1].split(" WHERE (client_ip", 1)[0]
    lc_idx = prewhere.index("custom_fields['status'] IN ('404', '401', '403')")
    hash_idx = prewhere.index("cityHash64(client_ip) % 50 = 0")
    assert lc_idx < hash_idx
    expected_sub = int((now - timedelta(seconds=600)).timestamp())
    assert f"event_timestamp >= toDateTime({expected_sub}, 'UTC')" in prewhere


def test_beaconing_caps_trailing_subwindow_on_dense_windows() -> None:
    now = datetime(2026, 12, 28, 6, 20, tzinfo=UTC)
    w_start = now - timedelta(hours=24)

    default_sql, _ = batches._build_beaconing(
        {"repeated_patterns", "repeated_patterns_fp"},
        present={"ja4"},
        rollup_span=None,
        filter_clause="",
        row_sample_stride=100,
        window_start=w_start,
        window_end=now,
    )
    default_sub = int((now - timedelta(hours=4)).timestamp())
    assert f"event_timestamp >= toDateTime({default_sub}, 'UTC')" in default_sql

    dense_sql, _ = batches._build_beaconing(
        {"repeated_patterns", "repeated_patterns_fp"},
        present={"ja4"},
        rollup_span=None,
        filter_clause="",
        row_sample_stride=100,
        window_start=w_start,
        window_end=now,
        est_window_rows=120_000_000.0,
    )
    # 86400 * 8M / 120M = 5760s (< 4h)
    dense_sub = int((now - timedelta(seconds=5760)).timestamp())
    assert f"event_timestamp >= toDateTime({dense_sub}, 'UTC')" in dense_sql


def test_low_and_slow_and_orphaned_deep_crawl_bound_dense_windows() -> None:
    now = datetime(2026, 12, 28, 6, 20, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)

    ls_sql = sql_queries._base_sql(
        sql_queries.DETECTIONS["low_and_slow"],
        "low_and_slow",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        row_sample_stride=100,
        est_window_rows=120_000_000.0,
    )
    expected_sub = int((now - timedelta(seconds=5760)).timestamp())
    assert f"event_timestamp >= toDateTime({expected_sub}, 'UTC')" in ls_sql

    od_sql = sql_queries._base_sql(
        sql_queries.DETECTIONS["orphaned_deep_crawl"],
        "orphaned_deep_crawl",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        row_sample_stride=100,
        est_window_rows=120_000_000.0,
    )
    assert f"event_timestamp >= toDateTime({expected_sub}, 'UTC')" in od_sql
    outer_pre = od_sql.split("PREWHERE ", 1)[1].split(" AND client_ip IN (", 1)[0]
    assert outer_pre.index("custom_fields['referer'] IN ('', '-')") < outer_pre.index("cityHash64(client_ip) % 100 = 0")
    assert od_sql.count("cityHash64(client_ip) % 100 = 0") == 2


def test_rollup_base_sql_samples_uncovered_window_tail_for_monoculture_and_waf() -> None:
    now = datetime(2026, 12, 28, 6, 20, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)
    b_span = (b_start + timedelta(hours=1), w_start - timedelta(hours=1))
    w_span = (w_start, now - timedelta(minutes=80))

    for insight_id, shape in (
        ("referer_monoculture", "referer"),
        ("ua_monoculture", "ua"),
        ("waf_signal_spikes", "waf"),
    ):
        dense_sql = rollup.rollup_base_sql(
            sql_queries.DETECTIONS[insight_id],
            insight_id,
            shape,
            row_sample_stride=100,
            window_start=w_start,
            window_end=now,
            rollup_span=b_span,
            window_rollup_span=w_span,
            uncovered_window_rows=84_800_000.0,
        )
        raw_branch = dense_sql.split("UNION ALL", 1)[0]
        assert "toFloat64(100)" in raw_branch
        assert "toDateTime(" in raw_branch
        # Sampled window slice must start at or after the uncovered tail boundary (w_span[1]).
        assert f"event_timestamp >= toDateTime({int(w_span[1].timestamp())}" in raw_branch or (
            any(
                int(part.split(",")[0]) >= int(w_span[1].timestamp())
                or int(part.split(",")[0]) < int(w_span[0].timestamp())
                for part in raw_branch.split("event_timestamp >= toDateTime(")[1:]
            )
        )

        exact_sql = rollup.rollup_base_sql(
            sql_queries.DETECTIONS[insight_id],
            insight_id,
            shape,
            row_sample_stride=100,
            window_start=w_start,
            window_end=now,
            rollup_span=b_span,
            window_rollup_span=w_span,
            uncovered_window_rows=500_000.0,
        )
        assert "toFloat64(100)" not in exact_sql.split("UNION ALL", 1)[0]


def test_store_preserves_prior_non_error_cards_on_background_partial() -> None:
    cache_key = ("svc-r2-preserve", 1, 24.0, 168.0, None, 0, "", (), ())
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_LAST_RESULT.clear()

    good_payload: dict[str, Any] = {
        "insights": [
            {"id": "cache_collapse", "severity": "clean", "summary": "OK"},
            {"id": "error_spikes", "severity": "critical", "summary": "500s"},
        ]
    }
    evaluator._store(cache_key, good_payload, False, [])

    degraded_payload: dict[str, Any] = {
        "insights": [
            {"id": "cache_collapse", "severity": "error", "summary": "Query failed: ClickHouse timeout"},
            {"id": "error_spikes", "severity": "clean", "summary": "Recovered"},
        ]
    }
    job = evaluator._start_or_join(
        cache_key,
        lambda on_meta=None: (degraded_payload, True),
        interactive=False,
        workload=BACKGROUND_WORKLOAD,
    )
    stored, _ = job.future.result(5)

    by_id = {c["id"]: c for c in stored["insights"]}
    assert by_id["cache_collapse"]["severity"] == "clean"
    assert by_id["cache_collapse"]["summary"] == "OK"
    assert by_id["error_spikes"]["severity"] == "clean"
    assert by_id["error_spikes"]["summary"] == "Recovered"
    assert cache_key in evaluator._INSIGHTS_PARTIAL_CACHE
    assert {c["id"]: c for c in evaluator._INSIGHTS_LAST_RESULT[cache_key][0]["insights"]}["cache_collapse"][
        "severity"
    ] == "clean"

    # Without BACKGROUND_WORKLOAD, error card replaces prior card as before.
    with workload_scope(None):
        page_job = evaluator._start_or_join(
            cache_key,
            lambda on_meta=None: (degraded_payload, True),
            interactive=True,
        )
        unpreserved, _ = page_job.future.result(5)
    assert {c["id"]: c for c in unpreserved["insights"]}["cache_collapse"]["severity"] == "error"

    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_LAST_RESULT.clear()
