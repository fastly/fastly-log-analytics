from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.high_scale.capture import ALL_CAPTURED
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.sql_queries import (
    DETECTIONS,
    _base_sql,
    baseline_sample_stride,
    crawler_disparity_site_total_sql,
    window_sample_stride,
)
from backend.high_scale.sampling import clickhouse_sample_weight_sql
from backend.models.analytics import InsightsRequest


def test_insights_sampling_strides_cover_7d_14d_30d() -> None:
    assert window_sample_stride(12.0) == 1
    assert window_sample_stride(24.0) == 4
    assert window_sample_stride(48.0) == 6
    assert window_sample_stride(168.0) == 12
    assert window_sample_stride(336.0) == 24
    assert window_sample_stride(720.0) == 40

    assert baseline_sample_stride(12.0) == 1
    assert baseline_sample_stride(24.0) == 4
    assert baseline_sample_stride(48.0) == 6
    assert baseline_sample_stride(168.0) == 8
    assert baseline_sample_stride(336.0) == 24
    assert baseline_sample_stride(720.0) == 48


@pytest.mark.no_postgres
def test_crawler_disparity_samples_site_resp_total_on_large_windows_and_keeps_filters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr(
        "backend.config.active_log_field_ids", lambda _cfg: ["ua", "referer", "ip", "resp_bytes", "timestamp"]
    )
    now = datetime(2026, 11, 27, 0, 0, tzinfo=UTC)
    w_start_720 = now - timedelta(hours=720)
    b_start_720 = w_start_720 - timedelta(hours=720)
    sql_720 = crawler_disparity_site_total_sql(
        window_hours=720.0,
        window_start=w_start_720,
        window_end=now,
    )
    site_total_720, site_from_720 = sql_720.split("AS site_resp_total", 1)
    site_total_720 = site_total_720.rsplit("greatest(", 1)[1]
    assert ") * 40, 1" in f"{site_total_720}, 1"
    assert "toDateTime(" in site_from_720
    assert "__W_SAMPLE__" not in sql_720
    assert "__W_SCALE__" not in sql_720

    w_start_12 = now - timedelta(hours=12)
    sql_12 = crawler_disparity_site_total_sql(
        window_hours=12.0,
        window_start=w_start_12,
        window_end=now,
    )
    site_total_12, site_from_12 = sql_12.split("AS site_resp_total", 1)
    site_total_12 = site_total_12.rsplit("greatest(", 1)[1]
    assert "toDateTime(" not in site_from_12
    assert "* " not in site_total_12

    calls: list[tuple[str, dict[str, Any]]] = []
    return_bot = {"enabled": False}

    class _FakeCH:
        _enable_cf_rewrite_in_tests = True

        def _has_materialized_cf_columns(self) -> bool:
            return True

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            calls.append((sql, params or {}))
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": datetime(2026, 10, 1, tzinfo=UTC),
                        "window_total": 1000,
                        "hours": [],
                        "captured": ALL_CAPTURED,
                    }
                ]
            if "/* insight:fields */" in sql:
                return [{"fields": ["ua", "referer", "ip", "resp_bytes", "country"]}]
            if return_bot["enabled"] and "/* insight:crawler_disparity_candidates */" in sql:
                return [{"bot_stem": "gpt", "w_crawls": 500}]
            if return_bot["enabled"] and "/* insight:crawler_disparity_bots */" in sql:
                return [
                    {
                        "bot_stem": "gpt",
                        "raw_tok": "gptbot",
                        "ua_dom": "",
                        "w_crawls": 500,
                        "b_crawls": 0,
                        "w_bytes": 250,
                        "b_bytes": 0,
                    }
                ]
            if return_bot["enabled"] and "/* insight:crawler_disparity_referrals */" in sql:
                return []
            if return_bot["enabled"] and "/* insight:crawler_disparity_site_totals */" in sql:
                return [{"site_resp_total": 1000}]
            return []

    class _Svc:
        service_id = "svc-ch-crawler"
        client = _FakeCH()

    req = InsightsRequest(
        window_size_hrs=168,
        baseline_hours=720,
        filters={"country": {"mode": "include", "values": ["US"]}},
    )
    evaluator.insights_endpoint(_Svc(), req, None, None, force_refresh=True)  # type: ignore[arg-type]
    assert not any("/* insight:crawler_disparity_site_totals */" in q for q, _ in calls)

    calls.clear()
    return_bot["enabled"] = True
    resp = evaluator.insights_endpoint(_Svc(), req, None, None, force_refresh=True)  # type: ignore[arg-type]
    site_total_q = next(q for q, _ in calls if "/* insight:crawler_disparity_site_totals */" in q)
    eval_site_total, eval_site_from = site_total_q.split("AS site_resp_total", 1)
    eval_site_total = eval_site_total.rsplit("greatest(", 1)[1]
    assert "_cf_resp_bytes" in eval_site_total
    assert "country IN (" in eval_site_from
    assert "* 12" in eval_site_total
    crawler_card = next(c for c in resp.insights if c.id == "crawler_disparity")
    assert crawler_card.items[0].meta["bandwidth_share_pct"] == 25.0


def test_stale_browser_version_samples_window_and_guard_on_24h_plus() -> None:
    sample_weight = clickhouse_sample_weight_sql()
    now = datetime(2026, 11, 27, 0, 0, tzinfo=UTC)
    w_start_24 = now - timedelta(hours=24)
    b_start_24 = w_start_24 - timedelta(hours=168)
    sql_24 = _base_sql(
        DETECTIONS["stale_browser_version"],
        "stale_browser_version",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start_24,
        window_start=w_start_24,
        window_end=now,
    )
    assert "countIf(event_timestamp >= {window_start:DateTime64(3)}) * 4 AS w_reqs" in sql_24
    assert f"sumIf({sample_weight}, event_timestamp >= {{window_start:DateTime64(3)}}) * 4 AS w_guard_reqs" in sql_24
    assert "HAVING w_guard_reqs >= 500)" in sql_24
    assert "__W_SAMPLE__" not in sql_24
    assert "toDateTime(" in sql_24.split("PREWHERE ", 1)[1].split(" WHERE ", 1)[0]

    w_start_12 = now - timedelta(hours=12)
    b_start_12 = w_start_12 - timedelta(hours=168)
    sql_12 = _base_sql(
        DETECTIONS["stale_browser_version"],
        "stale_browser_version",
        baseline_hours=168.0,
        window_hours=12.0,
        baseline_start=b_start_12,
        window_start=w_start_12,
        window_end=now,
    )
    assert "countIf(event_timestamp >= {window_start:DateTime64(3)}) AS w_reqs" in sql_12
    assert f"sumIf({sample_weight}, event_timestamp >= {{window_start:DateTime64(3)}}) AS w_guard_reqs" in sql_12
    assert "HAVING w_guard_reqs >= 500)" in sql_12
