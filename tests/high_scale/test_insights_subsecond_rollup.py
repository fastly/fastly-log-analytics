from __future__ import annotations

import json
import re
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.client import ClickHouseClient, PendingBatchSnapshot
from backend.core.clickhouse.constants import _QUERY_SETTINGS
from backend.high_scale.capture import ALL_CAPTURED, capture_mask, insight_capture_mask
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.batches import _build_network_asn
from backend.high_scale.insights.rollup import ROLLUP_SHAPES, rollup_base_sql
from backend.high_scale.insights.sql_queries import DETECTIONS
from backend.repositories.utils.response_cache import invalidate_service_cache
from tests.high_scale._ch_test_helpers import ALL_FIELDS, EmbeddedInsightClient

pytestmark = pytest.mark.no_postgres


class _FakeClickHouseClient(ClickHouseClient):
    def __init__(self, handler: Any = None) -> None:
        self.calls: list[tuple[str, dict[str, Any], dict[str, str] | None]] = []
        self._handler = handler
        self._http = SimpleNamespace(_transport=object())

    def _has_materialized_cf_columns(self) -> bool:
        return True

    def _get_pending_batches(self, _service_id: str) -> PendingBatchSnapshot | None:
        return None

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: Mapping[str, str] | None = None,
        rewrite_cf: bool = True,
    ) -> list[dict[str, Any]]:
        if settings:
            for key in settings:
                if key not in _QUERY_SETTINGS:
                    raise ValueError(f"ClickHouse query setting {key!r} is not allowed")
        rewritten = self.rewrite_publication_fence(sql, params, rewrite_cf=rewrite_cf)
        self.calls.append((rewritten, dict(params or {}), dict(settings) if settings else None))
        if callable(self._handler):
            rows = self._handler(rewritten, params or {})
        else:
            rows = list(self._handler or [])
        if "/* insight:history */" in rewritten:
            for row in rows:
                row.setdefault("window_invalid_status", 0)
                row.setdefault("baseline_invalid_status", 0)
                row.setdefault("captured", ALL_CAPTURED)
                row.setdefault("insight_mask", insight_capture_mask(ALL_FIELDS))
        return rows


def _hours(start: datetime, end: datetime) -> list[int]:
    hour = int(start.timestamp()) // 3600 * 3600
    return list(range(hour, int(end.timestamp()) + 1, 3600))


def test_evaluator_reads_long_mixed_rollup_baselines_unsampled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    b_start = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    w_end = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()

    def _handler(q: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in q:
            hours = _hours(params["baseline_start"], params["window_end"])
            return [
                {
                    "earliest": b_start - timedelta(days=2),
                    "window_total": 5000,
                    "hours": hours,
                    "hour_rows": [10] * len(hours),
                    "hour_checksums": [str(h * 7) for h in hours],
                }
            ]
        if "/* insight:fields */" in q:
            return [{"fields": ALL_FIELDS}]
        if "/* insight:rollup_coverage */" in q:
            cov_hours = _hours(params["coverage_start"], params["coverage_end"] - timedelta(hours=1))
            return [
                {"shape": shape, "hour": str(h), "row_count": "10", "batch_checksum": str(h * 7)}
                for shape in ROLLUP_SHAPES
                for h in cov_hours
            ]
        return []

    client = _FakeClickHouseClient(_handler)
    svc = HighScaleService(
        service_id="svc-ch-referer",
        client=client,
        cursor_secret=b"hs-test-secret-32-bytes-long!",
        request_watermark=lambda: w_end,
    )
    evaluator._evaluate(
        svc,
        24.0,
        168.0,
        None,
        w_end.isoformat(),
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
    )
    ref_sql = next(q for q, _, _ in client.calls if "/* insight:referer_monoculture */" in q)
    assert (
        "FROM request_insight_hourly_v2 AS b PREWHERE service_id={service_id:String} AND shape = 'referer'" in ref_sql
    )
    assert (
        "FROM request_insight_hourly_v2_repair FINAL PREWHERE service_id={service_id:String} AND shape = 'referer'"
        in ref_sql
    )
    assert "toDateTime(" not in ref_sql
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) %" not in ref_sql


def test_batch_network_asn_avoids_tdigest_and_gates_group_quantiles() -> None:
    sql, _ = _build_network_asn(
        {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        candidates={"asn": ["15169"], "metro": ["501"]},
        candidate_params={},
    )
    assert "quantileTDigestIf(" not in sql
    assert "quantileIf(0.95)(rtt_var, is_w AND asn_str != '') AS w_jitter" in sql
    assert "quantileIf(0.95)(rtt_var, is_b AND asn_str != '') AS b_jitter" in sql
    assert (
        "quantileIf(0.50)(tcp_rtt, is_w AND asn_str != '' AND metro != '' AND tcp_rtt > 0 AND country = 'US') / 1000.0 AS amp_w_med"
        in sql
    )
    assert (
        "quantileIf(0.50)(tcp_rtt, is_b AND asn_str != '' AND metro != '' AND tcp_rtt > 0 AND country = 'US') / 1000.0 AS amp_b_med"
        in sql
    )
    assert "quantileIf(0.5)(delivery_rate, is_w AND metro != '' AND delivery_rate > 0) AS mdd_w_med" in sql
    assert "quantileIf(0.5)(delivery_rate, is_b AND metro != '' AND delivery_rate > 0) AS mdd_b_med" in sql
    assert "countIf(is_w) * 4 AS nah_w_total" in sql
    assert "countIf(is_w AND tcp_rtt > 0 AND country = 'US') * 4 AS amp_w_total" in sql
    assert "countIf(is_w AND delivery_rate > 0) * 4 AS mdd_w_total" in sql


def test_new_probe_urls_rollup_gates_baseline_to_window_candidates_and_skips_baseline_status() -> None:
    sql = rollup_base_sql(DETECTIONS["new_probe_urls"], "new_probe_urls", "url_status")
    assert sql.startswith("/* insight:new_probe_urls */ WITH probe_w_urls AS (")
    assert "SELECT DISTINCT url FROM request_facts PREWHERE " in sql
    assert "url IN (SELECT url FROM probe_w_urls)" in sql
    raw_part, rollup_part = sql.split("UNION ALL", 1)
    assert "url IN (SELECT url FROM probe_w_urls)" in raw_part
    assert "url IN (SELECT url FROM probe_w_urls)" in rollup_part
    assert "CAST(NULL, 'Nullable(Int32)') AS status" in rollup_part
    assert "cf_status" not in rollup_part


def test_query_settings_allows_optimize_aggregation_in_order_and_coverage_succeeds_without_pytest_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert "optimize_aggregation_in_order" in _QUERY_SETTINGS
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()

    now = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)

    def _handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            hours = _hours(params["baseline_start"], params["window_end"])
            return [
                {
                    "earliest": now - timedelta(days=10),
                    "window_total": 5000,
                    "hours": hours,
                    "hour_rows": [10] * len(hours),
                    "hour_checksums": [str(h * 7) for h in hours],
                }
            ]
        if "/* insight:fields */" in sql:
            return [{"fields": ALL_FIELDS}]
        if "/* insight:rollup_coverage */" in sql:
            hours = _hours(params["coverage_start"], params["coverage_end"] - timedelta(seconds=1))
            return [
                {"shape": shape, "hour": str(h), "row_count": "10", "batch_checksum": str(h * 7)}
                for shape in ROLLUP_SHAPES
                for h in hours
            ]
        if "/* insight:error_spikes_window */" in sql or "/* insight:error_spikes_window_qual */" in sql:
            return [{"url": "/err"}]
        return []

    client = _FakeClickHouseClient(_handler)
    svc = HighScaleService(
        service_id="svc-cov-settings",
        client=client,
        cursor_secret=b"hs-cov-secret-32-bytes-long!!",
        request_watermark=lambda: now,
    )
    evaluator._evaluate(svc, 24.0, 168.0, None, now.isoformat(), False, "", {}, frozenset(ALL_FIELDS))
    cov_settings = next(s for q, _, s in client.calls if "/* insight:rollup_coverage */" in q)
    assert cov_settings == {"max_threads": "6", "optimize_aggregation_in_order": "1"}
    err_sql = next(q for q, _, _ in client.calls if "/* insight:error_spikes */" in q)
    assert "FROM request_insight_hourly" in err_sql


def test_base_sql_prefilters_new_probe_urls_and_error_spikes_and_preserves_filter_injection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale.insights.sql_queries import _base_sql

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["timestamp", "url", "status"])
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()

    probe_sql = _base_sql(DETECTIONS["new_probe_urls"], "new_probe_urls", baseline_hours=168.0, window_hours=24.0)
    assert probe_sql.startswith("/* insight:new_probe_urls */ WITH probe_w_urls AS (")
    assert probe_sql.count("{probe_regex:String}") == 1
    assert "CAST(NULL, 'Nullable(Int32)')) AS status" in probe_sql
    assert "url IN (SELECT url FROM probe_w_urls)" in probe_sql.split("base AS (", 1)[1]

    err_base = _base_sql(DETECTIONS["error_spikes"], "error_spikes", baseline_hours=168.0, window_hours=24.0)
    assert err_base.startswith("/* insight:error_spikes */ WITH err_w_urls AS (")
    assert err_base.count("FROM base") == 1
    assert "url IN (SELECT url FROM err_w_urls)" in err_base.split("base AS (", 1)[1]

    err_rollup = rollup_base_sql(DETECTIONS["error_spikes"], "error_spikes", "url_status")
    assert err_rollup.startswith("/* insight:error_spikes */ WITH err_w_urls AS (")
    assert err_rollup.count("FROM base") == 1
    raw_part, rollup_part = err_rollup.split("UNION ALL", 1)
    assert "url IN (SELECT url FROM err_w_urls)" in raw_part
    assert "url IN (SELECT url FROM err_w_urls)" in rollup_part

    now = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            return [{"earliest": now - timedelta(days=10), "window_total": 1000, "hours": []}]
        if "/* insight:fields */" in sql:
            return [{"fields": ["timestamp", "url", "status"]}]
        if "/* insight:error_spikes_window */" in sql or "/* insight:error_spikes_window_qual */" in sql:
            return [{"url": "/err"}]
        return []

    client = _FakeClickHouseClient(_handler)
    svc = HighScaleService(
        service_id="svc-err-filter",
        client=client,
        cursor_secret=b"hs-err-secret-32-bytes-long!!",
        request_watermark=lambda: now,
    )
    evaluator._evaluate(
        svc,
        24.0,
        168.0,
        None,
        now.isoformat(),
        False,
        "custom_fields['pop'] = 'SJC'",
        {},
        frozenset({"timestamp", "url", "status"}),
    )
    filtered_err_win_sql = next(q for q, _, _ in client.calls if "/* insight:error_spikes_window */" in q)
    filtered_err_sql = next(q for q, _, _ in client.calls if "/* insight:error_spikes */" in q)
    assert filtered_err_win_sql.count("`_cf_pop` = 'SJC'") == 1
    assert filtered_err_sql.count("`_cf_pop` = 'SJC'") == 1
    assert "err_w_urls" not in filtered_err_sql
    assert "'/err'" in filtered_err_sql


def test_batch_network_asn_prunes_empty_detectors_and_guards_subset_having() -> None:
    from backend.high_scale.insights.batches import (
        _build_network_asn_candidates,
        _parse_network_asn_candidates,
    )

    active = {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"}
    cand_sql = _build_network_asn_candidates(
        active,
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        window_hours=24.0,
    )
    assert "'nah_asn'" in cand_sql
    assert "'amp'" in cand_sql
    assert "'mdd_metro'" in cand_sql
    assert "GROUP BY GROUPING SETS" in cand_sql
    assert "UNION ALL" not in cand_sql
    assert cand_sql.count("FROM request_facts") == 1

    parsed_mdd_only = _parse_network_asn_candidates(active, [{"kind": "mdd_metro", "k": "501", "k2": ""}])
    assert parsed_mdd_only is not None
    assert parsed_mdd_only["nah_asn"] == []
    assert parsed_mdd_only["amp_asn"] == []
    assert parsed_mdd_only["mdd_metro"] == ["501"]

    mdd_params: dict[str, Any] = {}
    mdd_sql, _ = _build_network_asn(
        active,
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        candidates=parsed_mdd_only,
        candidate_params=mdd_params,
    )
    assert "ploss" not in mdd_sql and "rtt_var" not in mdd_sql and "tcp_rtt" not in mdd_sql
    assert "delivery_rate" in mdd_sql
    assert "GROUPING SETS ((metro))" in mdd_sql

    parsed_mixed = _parse_network_asn_candidates(
        active,
        [
            {"kind": "nah_asn", "k": "15169", "k2": ""},
            {"kind": "amp", "k": "7922", "k2": "501"},
        ],
    )
    mixed_params: dict[str, Any] = {}
    mixed_sql, _ = _build_network_asn(
        active,
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        candidates=parsed_mixed,
        candidate_params=mixed_params,
    )
    assert "asn_str IN JSONExtract({cand_nah_asn_0:String}, 'Array(String)')" in mixed_sql
    assert "asn_str IN JSONExtract({cand_amp_asn_0:String}, 'Array(String)')" in mixed_sql


def test_new_probe_urls_prunes_recurring_urls_and_url_cache_samples_rollup_hours() -> None:
    from backend.high_scale.insights.batches import _build_url_cache
    from backend.high_scale.insights.sql_queries import _base_sql

    for is_rollup, sql in (
        (
            True,
            rollup_base_sql(DETECTIONS["new_probe_urls"], "new_probe_urls", "url_status"),
        ),
        (
            False,
            _base_sql(DETECTIONS["new_probe_urls"], "new_probe_urls", baseline_hours=168.0, window_hours=24.0),
        ),
    ):
        assert "({window_start:DateTime64(3)} - INTERVAL 2 HOUR)" in sql
        assert "HAVING sumIf(toUInt64(1), event_timestamp >= {window_start:DateTime64(3)}) > 0" in sql
        assert "AND sumIf(toUInt64(1), event_timestamp < {window_start:DateTime64(3)}) = 0" in sql
        base_part = sql.split(", base AS (", 1)[1]
        if is_rollup:
            assert "PREWHERE url IN (SELECT url FROM probe_w_urls)" in base_part
        else:
            assert "AND url IN (SELECT url FROM probe_w_urls)" in base_part
        if is_rollup:
            assert not re.search(r"\bcount(If)?\(", sql)

    err_rollup = rollup_base_sql(DETECTIONS["error_spikes"], "error_spikes", "url_status")
    assert "url IN (SELECT url FROM err_w_urls)" in err_rollup.split("UNION ALL", 1)[1]

    end = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
    w_start = end - timedelta(hours=24)
    b_start = end - timedelta(days=7)
    url_cache_sql, src = _build_url_cache(
        {"cache_collapse", "cacheability_regression"},
        present={"url", "cache"},
        rollup_span=(b_start, w_start),
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=end,
    )
    assert src == "mixed"
    rollup_part = url_cache_sql.split("UNION ALL", 1)[1]
    assert (
        "FROM request_insight_hourly_v2 AS b PREWHERE service_id={service_id:String} AND shape = 'url_cache'"
        in rollup_part
    )
    assert (
        "FROM request_insight_hourly_v2_repair FINAL PREWHERE service_id={service_id:String} AND shape = 'url_cache'"
        in rollup_part
    )
    assert "bucket_start >= toDateTime(" not in rollup_part
    assert "request_count AS n" in rollup_part
    assert "request_count * 4" not in rollup_part
    assert "WHERE service_id={service_id:String}" in rollup_part


def test_crawler_disparity_sql_structure_and_regex():
    from backend.high_scale.insights.sql_queries import DETECTIONS, crawler_disparity_site_total_sql

    sql = DETECTIONS["crawler_disparity"].sql
    assert "site_totals AS (" not in sql
    assert "CROSS JOIN site_totals" not in sql
    assert "0.0 AS bandwidth_share_pct" in sql
    assert r"\s)" not in sql
    site_sql = crawler_disparity_site_total_sql()
    assert "/* insight:crawler_disparity_site_totals */" in site_sql
    assert "AS site_resp_total" in site_sql


@pytest.mark.parametrize(
    ("invalid_before_boundary", "expected_window_invalid"), [(True, False), (False, True), (None, False)]
)
def test_fractional_hour_boundary_does_not_reuse_whole_hour_status(
    monkeypatch: pytest.MonkeyPatch, invalid_before_boundary: bool | None, expected_window_invalid: bool
) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    now = datetime(2026, 11, 28, 15, 0, 0, 500000, tzinfo=UTC)
    boundary = now - timedelta(hours=3)
    hour = int(boundary.timestamp())
    baseline_start = boundary - timedelta(hours=48)
    baseline_hour = int(baseline_start.timestamp())
    old_hour = hour - 7200
    records = [
        (baseline_start - timedelta(milliseconds=400), 0),
        (baseline_start, 200),
        (boundary - timedelta(milliseconds=400), 0 if invalid_before_boundary is True else 200),
        (boundary + timedelta(milliseconds=400), 0 if invalid_before_boundary is False else 200),
    ]

    def handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            excludes_boundary = f"event_timestamp < toDateTime({hour}, 'UTC')" in sql
            excludes_baseline = f"event_timestamp >= toDateTime({baseline_hour + 3600}, 'UTC')" in sql
            observed = [
                (t, status)
                for t, status in records
                if t >= baseline_start
                and not (excludes_boundary and int(t.timestamp()) == hour)
                and not (excludes_baseline and int(t.timestamp()) == baseline_hour)
            ]
            return [
                {
                    "earliest": min((t for t, _ in observed), default=None),
                    "window_total": sum(t >= boundary for t, _ in observed),
                    "min_sample_prob": 1.0,
                    "window_invalid_status": sum(t >= boundary and status <= 0 for t, status in observed),
                    "baseline_invalid_status": sum(t < boundary and status <= 0 for t, status in observed),
                    "hours": [],
                    "hour_rows": [],
                    "hour_checksums": [],
                    "hour_earliest": [],
                    "hour_totals": [],
                    "hour_min_probs": [],
                    "hour_invalid_status": [],
                }
            ]
        if "/* insight:fields */" in sql:
            return [{"fields": ALL_FIELDS}]
        return []

    client = _FakeClickHouseClient(handler)
    svc = HighScaleService(
        service_id="fractional-status-boundary",
        client=client,
        cursor_secret=b"test-hour-cache-secret-32-bytes!",
        request_watermark=lambda: now,
    )
    key = (svc.service_id, evaluator.client_cache_token(client), evaluator.batch_delete_generation())
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE[(*key, hour)] = {
        "empty": False,
        "row_count": 2,
        "batch_checksum": "0",
        "earliest": records[2][0],
        "hour_total": 2.0,
        "min_sample_prob": 1.0,
        "invalid_status": int(invalid_before_boundary is not None),
    }
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE[(*key, baseline_hour)] = {
        "empty": False,
        "row_count": 2,
        "batch_checksum": "0",
        "earliest": records[0][0],
        "hour_total": 2.0,
        "min_sample_prob": 1.0,
        "invalid_status": 1,
    }
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE[(*key, old_hour)] = {"empty": True}
    result, _ = evaluator._evaluate(
        svc, 3.0, 48.0, None, now.isoformat(), True, "", {}, frozenset(ALL_FIELDS), bypass_history_cache=True
    )
    cards = {card["id"]: card for card in result["insights"]}
    assert (cards["error_spikes"].get("not_evaluated") == {"reason": "value_coverage"}) is (
        invalid_before_boundary is not None
    )
    window_card = cards["image_optimization_opportunities"]
    assert (window_card.get("not_evaluated") == {"reason": "value_coverage"}) is expected_window_invalid
    history_sql = next(sql for sql, _, _ in client.calls if "/* insight:history */" in sql)
    assert f"event_timestamp < toDateTime({hour}, 'UTC')" not in history_sql
    assert f"event_timestamp >= toDateTime({baseline_hour + 3600}, 'UTC')" not in history_sql


def test_meta_wait_and_hour_history_cache_reuse_and_delete_invalidation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    assert evaluator._META_WAIT_SECONDS <= 0.5

    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()

    now = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
    invalid_hour = int((now - timedelta(hours=36)).timestamp())
    late_mask = 0
    seen_history_sqls: list[str] = []

    def _handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            seen_history_sqls.append(sql)
            b_dt = params["baseline_start"]
            if not isinstance(b_dt, datetime):
                b_dt = datetime.fromisoformat(str(b_dt))
            w_dt = params["window_start"]
            if not isinstance(w_dt, datetime):
                w_dt = datetime.fromisoformat(str(w_dt))
            e_dt = params["window_end"]
            if not isinstance(e_dt, datetime):
                e_dt = datetime.fromisoformat(str(e_dt))
            all_h = _hours(b_dt, e_dt)
            matched_h = [h for h in all_h if f"toDateTime({h}, 'UTC')" in sql or "toDateTime(" not in sql]
            if "toDateTime(" in sql:
                matched_h = [
                    h
                    for h in all_h
                    if (
                        datetime.fromtimestamp(h, UTC) >= w_dt - timedelta(hours=1)
                        and datetime.fromtimestamp(h, UTC) < w_dt + timedelta(hours=1)
                    )
                    or h >= int((now - timedelta(hours=2)).timestamp())
                ]
            return [
                {
                    "earliest": b_dt,
                    "window_total": float(sum(20 for h in matched_h if datetime.fromtimestamp(h, UTC) >= w_dt)),
                    "min_sample_prob": 1.0,
                    "window_invalid_status": 0,
                    "baseline_invalid_status": sum(h == invalid_hour for h in matched_h),
                    "captured": ALL_CAPTURED
                    ^ ((capture_mask("oconnect_ms") | late_mask) if invalid_hour in matched_h else 0),
                    "hour_captured": [
                        ALL_CAPTURED ^ ((capture_mask("oconnect_ms") | late_mask) if h == invalid_hour else 0)
                        for h in matched_h
                    ],
                    "hours": matched_h,
                    "hour_rows": [20] * len(matched_h),
                    "hour_checksums": [str(h * 7) for h in matched_h],
                    "hour_earliest": [datetime.fromtimestamp(h, UTC).isoformat() for h in matched_h],
                    "hour_totals": [20.0] * len(matched_h),
                    "hour_min_probs": [1.0] * len(matched_h),
                    "hour_invalid_status": [int(h == invalid_hour) for h in matched_h],
                }
            ]
        if "/* insight:fields */" in sql:
            return [{"fields": ALL_FIELDS}]
        if "/* insight:rollup_coverage */" in sql:
            hours = _hours(params["coverage_start"], params["coverage_end"] - timedelta(seconds=1))
            return [
                {"shape": shape, "hour": str(h), "row_count": "20", "batch_checksum": str(h * 7)}
                for shape in ROLLUP_SHAPES
                for h in hours
            ]
        if "DELETE WHERE batch_id=" in sql:
            return []
        return []

    class _FakeCHWithDelete(_FakeClickHouseClient):
        def delete_batch_rows(self, table: str, batch_id: str) -> None:
            del table, batch_id
            from backend.core.clickhouse import client as ch_client_mod

            ch_client_mod.bump_batch_delete_generation()

    client = _FakeCHWithDelete(_handler)
    svc = HighScaleService(
        service_id="svc-hour-hist-cache",
        client=client,
        cursor_secret=b"test-hour-cache-secret-32-bytes!",
        request_watermark=lambda: now,
    )
    first, _ = evaluator._evaluate(
        svc, 24.0, 48.0, None, now.isoformat(), True, "", {}, frozenset(ALL_FIELDS), bypass_history_cache=True
    )
    assert next(card for card in first["insights"] if card["id"] == "error_spikes")["not_evaluated"] == {
        "reason": "value_coverage"
    }
    assert seen_history_sqls
    first_sql = seen_history_sqls[-1]
    assert "toStartOfHour(event_timestamp) AS hour_bucket" in first_sql
    assert "groupArray(hour)" in first_sql
    aligned_hour = int((now - timedelta(hours=24)).timestamp())
    aligned_cache_key = (
        svc.service_id,
        evaluator.client_cache_token(client),
        evaluator.batch_delete_generation(),
        aligned_hour,
    )
    assert aligned_cache_key in evaluator._INSIGHTS_HOUR_HISTORY_CACHE

    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    second, _ = evaluator._evaluate(svc, 24.0, 48.0, None, now.isoformat(), True, "", {}, frozenset(ALL_FIELDS))
    assert next(card for card in second["insights"] if card["id"] == "error_spikes")["not_evaluated"] == {
        "reason": "value_coverage"
    }
    for result in (first, second):
        cards = {card["id"]: card for card in result["insights"]}
        assert cards["timeout_split"]["not_evaluated"] == {"reason": "source_coverage"}
        assert cards["origin_latency_spike"]["severity"] == "clean"
    assert len(seen_history_sqls) == 2
    assert aligned_cache_key in evaluator._INSIGHTS_HOUR_HISTORY_CACHE
    second_sql = seen_history_sqls[-1]
    oldest_cached_hour = int((now - timedelta(hours=36)).timestamp())
    assert f"toDateTime({oldest_cached_hour}" not in second_sql
    assert "minOrNull(h_earliest) AS earliest" in second_sql
    assert "groupArray(h_earliest) AS hour_earliest" in second_sql
    assert "groupArray(h_min_prob) AS hour_min_probs" in second_sql
    assert "groupArray(earliest)" not in second_sql
    assert "groupArray(min_sample_prob)" not in second_sql
    assert "groupArray(window_total)" not in second_sql

    late_mask = capture_mask("ottfb")
    refreshed, _ = evaluator._evaluate(
        svc, 24.0, 48.0, None, now.isoformat(), True, "", {}, frozenset(ALL_FIELDS), bypass_history_cache=True
    )
    cards = {card["id"]: card for card in refreshed["insights"]}
    assert cards["origin_latency_spike"]["not_evaluated"] == {"reason": "source_coverage"}
    late_mask |= capture_mask("asn")
    invalidate_service_cache(svc.service_id, scope="ingest")
    ingested, _ = evaluator._evaluate(svc, 24.0, 48.0, None, now.isoformat(), True, "", {}, frozenset(ALL_FIELDS))
    cards = {card["id"]: card for card in ingested["insights"]}
    assert cards["network_asn_health"]["not_evaluated"] == {"reason": "source_coverage"}

    client.delete_batch_rows("request_facts", "11111111-1111-4111-8111-111111111111")
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._evaluate(
        svc, 24.0, 48.0, None, now.isoformat(), True, "", {}, frozenset(ALL_FIELDS), bypass_history_cache=True
    )
    assert len(seen_history_sqls) == 5
    third_sql = seen_history_sqls[-1]
    assert "event_timestamp >= {baseline_start:DateTime64(3)}" in third_sql


_BOUND = r"(\{\w+:DateTime64\(3\)\}|toDateTime\(\d+, 'UTC'\))"


class _HourlyService:
    """A service with ``rows[hour]`` requests, which notes the spans of request rows each evaluation reads."""

    def __init__(self, now: datetime, hours: int) -> None:
        self.now = now
        last = int(now.timestamp()) // 3600 * 3600
        self.rows = {last - 3600 * n: 20 for n in range(hours + 1)}
        self.totals_fail = False
        self.read: list[tuple[int, int]] = []
        self.service = HighScaleService(
            service_id="svc-finished-hours",
            client=_FakeClickHouseClient(self._answer),
            cursor_secret=b"test-hour-cache-secret-32-bytes!",
            request_watermark=lambda: now,
        )

    def _answer(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:hour_requests */" in sql:
            if self.totals_fail:
                raise RuntimeError("hourly totals unavailable")
            return [{"hour": h, "requests": str(n)} for h, n in self.rows.items()]
        if "/* insight:fields */" in sql:
            return [{"fields": ALL_FIELDS}]
        if "/* insight:history */" not in sql:
            return []

        def seconds(bound: str) -> int:
            if number := re.search(r"toDateTime\((\d+)", bound):
                return int(number[1])
            value = params[bound[1 : bound.index(":")]]
            return int((value if isinstance(value, datetime) else datetime.fromisoformat(str(value))).timestamp())

        spans = re.findall(rf"event_timestamp >= {_BOUND} AND event_timestamp < {_BOUND}", sql)
        self.read = [(seconds(lo), seconds(hi)) for lo, hi in spans]
        read = [h for h in self.rows if any(lo < h + 3600 and h < hi for lo, hi in self.read)]
        window = params["window_start"].timestamp()
        return [
            {
                "earliest": datetime.fromtimestamp(min(read), UTC),
                "has_prior": 1,
                "window_total": float(sum(self.rows[h] for h in read if h >= window)),
                "min_sample_prob": 1.0,
                "captured": ALL_CAPTURED,
                "window_captured": ALL_CAPTURED,
                "hour_captured": [ALL_CAPTURED] * len(read),
                "hours": read,
                "hour_rows": [self.rows[h] for h in read],
                "hour_checksums": [str(h * self.rows[h]) for h in read],
                "hour_earliest": [datetime.fromtimestamp(h, UTC).isoformat() for h in read],
                "hour_totals": [float(self.rows[h]) for h in read],
                "hour_min_probs": [1.0] * len(read),
                "hour_invalid_status": [0] * len(read),
            }
        ]

    def evaluate(self, **kwargs: Any) -> dict[str, Any]:
        """What the evaluation knows of every hour, read now or before."""
        evaluator._INSIGHTS_HISTORY_CACHE.clear()
        evaluator._evaluate(
            self.service, 24.0, 48.0, None, self.now.isoformat(), True, "", {}, frozenset(ALL_FIELDS), **kwargs
        )
        ((history,),) = evaluator._INSIGHTS_HISTORY_CACHE.values()
        keys = ("hours", "hour_rows", "hour_checksums")
        by_hour = sorted(zip(*(history[key] for key in keys), strict=True))
        return {"by_hour": by_hour, "window_total": history["window_total"]}


@pytest.fixture
def hourly_service(monkeypatch: pytest.MonkeyPatch) -> _HourlyService:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    return _HourlyService(datetime(2026, 11, 28, 12, 0, tzinfo=UTC), hours=72)


def test_finished_hours_are_read_again_only_when_late_logs_changed_them(hourly_service: _HourlyService) -> None:
    now = int(hourly_service.now.timestamp())
    day, hour = 86400, 3600
    first = hourly_service.evaluate(bypass_history_cache=True)
    assert hourly_service.read == [(now - 3 * day, now)]

    invalidate_service_cache("svc-finished-hours", scope="ingest")
    hourly_service.now += timedelta(minutes=30)
    hourly_service.rows[now] = 7
    late = now - 30 * hour
    hourly_service.rows[late] += 5
    reused = hourly_service.evaluate()
    # The two hours the baseline and the window now start in the middle of, the late one, and the hour under way.
    assert hourly_service.read == [
        (now - 3 * day + 1800, now - 3 * day + hour),
        (late, late + hour),
        (now - day, now - day + hour),
        (now, now + 1800),
    ]
    assert reused == hourly_service.evaluate(bypass_history_cache=True) != first
    assert hourly_service.read == [(now - 3 * day + 1800, now + 1800)]

    invalidate_service_cache("svc-finished-hours")
    hourly_service.evaluate()
    assert hourly_service.read == [(now - 3 * day + 1800, now + 1800)]


def test_finished_hours_are_not_trusted_without_their_totals(hourly_service: _HourlyService) -> None:
    now = int(hourly_service.now.timestamp())
    hourly_service.evaluate()
    hourly_service.totals_fail = True
    hourly_service.evaluate()
    assert hourly_service.read == [(now - 3 * 86400, now)]
    hourly_service.totals_fail = False
    hourly_service.evaluate()
    assert hourly_service.read == [(now - 3 * 86400, now)]


def test_a_late_batch_reaches_its_finished_hour_in_clickhouse(monkeypatch: pytest.MonkeyPatch) -> None:
    from chdb.session import Session

    from tests.high_scale._ch_test_helpers import make_ch_test_service
    from tests.high_scale.test_schema import SERVICE, _Fixture

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    end = datetime(2025, 1, 9, 12, 30, tzinfo=UTC)

    def batch(number: int, *ages: int) -> str:
        fx = _Fixture()
        fx.seed = "" if number > 1 else fx.seed
        sent = {"batch_id": str(uuid.UUID(int=number)), "publication_state": "visible"}
        times = [end - timedelta(hours=age) for age in ages]
        fx.insert("request_facts", "request", [{**fx.request(at, status=200), **sent} for at in times])
        total = {"service_id": SERVICE, "dimension": "cache", "value": "HIT", "request_count": 1, **sent}
        fx.insert(
            "request_aggregates", "request_aggregate", [{**total, "bucket_start": at.isoformat()} for at in times]
        )
        return fx.seed

    def rows_by_hour(**kwargs: Any) -> dict[int, tuple[int, str]]:
        evaluator._INSIGHTS_HISTORY_CACHE.clear()
        fields = frozenset({"timestamp", "url", "status"})
        evaluator._evaluate(service, 6, 6, None, end.isoformat(), False, "", {}, fields, max_workers=1, **kwargs)
        ((history,),) = evaluator._INSIGHTS_HISTORY_CACHE.values()
        rows = zip(history["hour_rows"], map(str, history["hour_checksums"]), strict=True)
        return dict(zip(map(int, history["hours"]), rows, strict=True))

    late = int((end - timedelta(hours=5)).timestamp()) // 3600 * 3600
    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        db.query(batch(1, 1, 4, 5, 9))
        service = make_ch_test_service(EmbeddedInsightClient(db), SERVICE, b"")
        first = rows_by_hour()
        kept = {key[-1]: entry["requests"] for key, entry in evaluator._INSIGHTS_HOUR_HISTORY_CACHE.items()}
        assert first[late][0] == kept[late] == 1 and kept[late + 2 * 3600] == 0

        db.query(batch(2, 5))
        reused = rows_by_hour()
        assert reused[late][0] == 2
        assert reused == rows_by_hour(bypass_history_cache=True)


@pytest.mark.parametrize("keep_hours", [False, True])
def test_a_scheduled_refresh_keeps_finished_hours_and_a_persons_does_not(
    monkeypatch: pytest.MonkeyPatch, hourly_service: _HourlyService, keep_hours: bool
) -> None:
    bypassed = []

    def evaluate(*_args: Any, bypass_history_cache: bool, **_kwargs: Any) -> tuple[dict[str, Any], bool]:
        bypassed.append(bypass_history_cache)
        raise RuntimeError("stop here")

    monkeypatch.setattr(evaluator, "_evaluate", evaluate)
    request = SimpleNamespace(window_size_hrs=24.0, baseline_hours=168.0)
    with pytest.raises(RuntimeError, match="stop here"):
        evaluator.insights_endpoint(
            hourly_service.service, request, None, None, force_refresh=True, keep_finished_hours=keep_hours
        )
    assert bypassed == [not keep_hours]


@pytest.mark.parametrize("layer", ["history", "admin", "analyst"])
def test_history_coverage_cache_distinguishes_subsecond_windows(monkeypatch: pytest.MonkeyPatch, layer: str) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    enabled = frozenset({"timestamp", "url", "ottfb"})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: enabled)
    end = datetime(2026, 11, 28, 12, 0, 5, 100000, tzinfo=UTC)
    history_ends = []

    def handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            history_ends.append(params["window_end"])
            captured = ALL_CAPTURED if params["window_end"] == end else 0
            return [{"earliest": params["baseline_start"], "window_total": 10, "captured": captured}]
        if "/* insight:fields */" in sql:
            return [{"fields": ["ottfb"]}]
        return []

    client = _FakeClickHouseClient(handler)
    svc = HighScaleService(
        service_id="svc-history-precision", client=client, cursor_secret=b"s", request_watermark=None
    )
    later = end + timedelta(milliseconds=1)
    for bound in (end, later, later):
        if layer == "history":
            payload, _ = evaluator._evaluate(svc, 1.0, 1.0, None, bound.isoformat(), False, "", {}, enabled)
        else:
            req = SimpleNamespace(window_size_hrs=1.0, baseline_hours=1.0, end_time=bound.isoformat())
            response = evaluator.insights_endpoint(
                svc, req, None, req.end_time, clamp_cache_key="||3" if layer == "analyst" else None
            )
            payload = response.model_dump(by_alias=True)
        card = next(card for card in payload["insights"] if card["id"] == "origin_latency_spike")
        if bound == end:
            assert card["severity"] == "clean"
        else:
            assert card["not_evaluated"] == {"reason": "source_coverage"}
    assert history_ends == [end, later]


def test_crawler_stale_and_shield_sql_optimizations() -> None:
    from backend.high_scale.insights import sql_queries

    end = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
    w_start = end - timedelta(hours=24)
    b_start = end - timedelta(hours=168)

    assert not hasattr(sql_queries, "_CRAWLER_IN_WINDOW")
    assert "toLowCardinality(" in DETECTIONS["crawler_disparity"].sql

    crawler_sql = sql_queries._base_sql(
        DETECTIONS["crawler_disparity"],
        "crawler_disparity",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=end,
    )
    crawler_pre = crawler_sql.split("FROM request_facts PREWHERE ", 1)[1].split(" WHERE (ua !=", 1)[0]
    assert "toDateTime(" in crawler_pre and "'UTC')" in crawler_pre
    assert "multiSearchAnyCaseInsensitive(custom_fields['ua']" in crawler_pre

    assert DETECTIONS["stale_browser_version"].prewhere == sql_queries._STALE_CHROME_WIN_FILTER
    stale_sql = sql_queries._base_sql(
        DETECTIONS["stale_browser_version"],
        "stale_browser_version",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=end,
    )
    stale_pre = stale_sql.split("FROM request_facts PREWHERE ", 1)[1].split(" WHERE (positionCaseInsensitive", 1)[0]
    assert "service_id={service_id:String}" in stale_pre
    assert "Chrome/" in stale_pre

    shield_sql = sql_queries._base_sql(
        DETECTIONS["shield_path_degradation"],
        "shield_path_degradation",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=end,
    )
    assert "edge_logs AS (" not in shield_sql
    assert "shield_logs AS (" not in shield_sql
    assert "LEFT JOIN shield_logs" not in shield_sql
    assert "GROUP BY req_id HAVING notEmpty(edges)" in shield_sql
    assert "quantileIf(0.50)" in shield_sql
    assert "quantileTDigestIf" not in shield_sql
    assert shield_sql.count("FROM request_facts") == 2


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_shield_path_degradation_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    use_v2: bool,
    analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    from backend.high_scale.insights import sql_queries

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    svc = "svc-spd"
    bid = "11111111-1111-1111-1111-111111111111"
    w_end = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = w_end - timedelta(hours=1)
    b_start = w_end - timedelta(hours=12)

    def _row(
        ts: datetime,
        pop: str,
        edge: str,
        rid: str,
        prid: str,
        ottfb: int,
    ) -> str:
        ts_s = ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        if use_v2:
            edge_v = "1" if edge == "1" else "0"
            return f"('{svc}', '{ts_s}', '{bid}', 'visible', '{pop}', {edge_v}, '{rid}', '{prid}', {ottfb}, 1.0, map())"
        return (
            f"('{svc}', '{ts_s}', '{bid}', 'visible', "
            f"map('pop', '{pop}', 'edge', '{edge}', 'rid', '{rid}', 'prid', '{prid}', 'ottfb', '{ottfb}'))"
        )

    vals: list[str] = []
    # Matched 1:1 edge+shield (b_p50=10ms, w_p50=250ms)
    for i in range(10):
        ts = b_start + timedelta(minutes=20 + i)
        vals.append(_row(ts, "LAX", "1", f"b-rid-{i}", "", 30000))
        vals.append(_row(ts, "SJC", "0", f"s-b-{i}", f"b-rid-{i}", 20000))
    for i in range(8):
        ts = w_start + timedelta(minutes=5 + i)
        vals.append(_row(ts, "LAX", "1", f"w-rid-{i}", "", 270000))
        vals.append(_row(ts, "SJC", "0", f"s-w-{i}", f"w-rid-{i}", 20000))
    # Unmatched edge -> 'Direct to Origin' (b_p50=10ms, w_p50=100ms)
    for i in range(6):
        vals.append(_row(b_start + timedelta(minutes=5 + i), "EWR", "1", f"ub-{i}", "", 10000))
        vals.append(_row(w_start + timedelta(minutes=5 + i), "EWR", "1", f"uw-{i}", "", 100000))
    # Duplicate prid (1 edge x 2 shields) + duplicate rid (2 edges x 2 shields = 4 pairs)
    for i in range(3):
        vals.append(_row(b_start + timedelta(minutes=40 + i), "SEA", "1", f"db-{i}", "", 50000))
        vals.append(_row(b_start + timedelta(minutes=40 + i), "SEA", "1", f"db-{i}", "", 50000))
        vals.append(_row(b_start + timedelta(minutes=40 + i), "DFW", "0", f"dsb1-{i}", f"db-{i}", 40000))
        vals.append(_row(b_start + timedelta(minutes=40 + i), "DFW", "0", f"dsb2-{i}", f"db-{i}", 40000))
    for i in range(2):
        vals.append(_row(w_start + timedelta(minutes=20 + i), "SEA", "1", f"dw-{i}", "", 200000))
        vals.append(_row(w_start + timedelta(minutes=20 + i), "SEA", "1", f"dw-{i}", "", 200000))
        vals.append(_row(w_start + timedelta(minutes=20 + i), "DFW", "0", f"dsw1-{i}", f"dw-{i}", 50000))
        vals.append(_row(w_start + timedelta(minutes=20 + i), "DFW", "0", f"dsw2-{i}", f"dw-{i}", 50000))
    # Shield row with empty pop MUST stay '' (not 'Direct to Origin')
    for i in range(5):
        vals.append(_row(b_start + timedelta(minutes=50 + i), "AMS", "1", f"eb-{i}", "", 30000))
        vals.append(_row(b_start + timedelta(minutes=50 + i), "", "0", f"esb-{i}", f"eb-{i}", 20000))
        vals.append(_row(w_start + timedelta(minutes=30 + i), "AMS", "1", f"ew-{i}", "", 120000))
        vals.append(_row(w_start + timedelta(minutes=30 + i), "", "0", f"esw-{i}", f"ew-{i}", 20000))
    # Unmatched shield row + edge with empty rid (non-empty prid) + shield with empty prid (non-empty rid) MUST drop
    for i in range(6):
        vals.append(_row(w_start + timedelta(minutes=40 + i), "ORD", "0", f"us-{i}", f"no-edge-{i}", 1000))
        vals.append(_row(w_start + timedelta(minutes=40 + i), "BOS", "1", "", f"bad-prid-{i}", 900000))
        vals.append(_row(w_start + timedelta(minutes=40 + i), "BOS", "0", f"bad-rid-{i}", "", 1000))

    with chdb_session.Session(path=str(tmp_path / f"spd_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            f"INSERT INTO high_scale_batch_publications VALUES ('{svc}', 'request', 1, '{bid}', 'visible', 1, '2026-12-29 10:00:00.000')"
        )
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), `_cf_pop` LowCardinality(String), "
                "`_cf_edge` Nullable(UInt8), `_cf_rid` String, `_cf_prid` String, "
                "`_cf_ottfb` Nullable(UInt64), `_cf_sample_prob` Nullable(Float64), custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))
        params = {
            "service_id": svc,
            "baseline_start": b_start.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "window_start": w_start.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "window_end": w_end.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
        }
        sql = sql_queries._base_sql(
            DETECTIONS["shield_path_degradation"],
            "shield_path_degradation",
            baseline_hours=11.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=w_end,
            table=table,
            use_cf=use_v2,
            params=params,
        )
        import json as _json

        bound = sql
        for k, v in params.items():
            bound = bound.replace(f"{{{k}:DateTime64(3)}}", f"toDateTime64('{v}', 3, 'UTC')")
            bound = bound.replace(f"{{{k}:String}}", f"'{v}'")
        db.query(f"SET enable_analyzer = {analyzer}")
        raw = db.query(f"SELECT * FROM ({bound}) FORMAT JSONEachRow")
        by_pair = {
            (r["edge_pop"], r["shield_pop"]): r
            for r in (_json.loads(line) for line in raw.data().splitlines() if line.strip())
        }
        assert set(by_pair) == {
            ("LAX", "SJC"),
            ("EWR", "Direct to Origin"),
            ("SEA", "DFW"),
            ("AMS", ""),
        }
        assert float(by_pair[("LAX", "SJC")]["b_p50"]) == pytest.approx(10.0)
        assert float(by_pair[("LAX", "SJC")]["w_p50"]) == pytest.approx(250.0)
        assert float(by_pair[("LAX", "SJC")]["w_cnt"]) == 8.0
        assert float(by_pair[("EWR", "Direct to Origin")]["b_p50"]) == pytest.approx(10.0)
        assert float(by_pair[("EWR", "Direct to Origin")]["w_p50"]) == pytest.approx(100.0)
        assert float(by_pair[("EWR", "Direct to Origin")]["w_cnt"]) == 6.0
        # 2 edges x 2 shields x 2 requests = 8 window pairs
        assert float(by_pair[("SEA", "DFW")]["b_p50"]) == pytest.approx(10.0)
        assert float(by_pair[("SEA", "DFW")]["w_p50"]) == pytest.approx(150.0)
        assert float(by_pair[("SEA", "DFW")]["w_cnt"]) == 8.0
        assert float(by_pair[("AMS", "")]["b_p50"]) == pytest.approx(10.0)
        assert float(by_pair[("AMS", "")]["w_p50"]) == pytest.approx(100.0)
        assert float(by_pair[("AMS", "")]["w_cnt"]) == 5.0


def test_sec_combined_overview_avoids_outer_custom_fields_references(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from backend.high_scale import security as hs_security

    seen: list[str] = []

    class _FakeRealCHClient(_FakeClickHouseClient):
        def __init__(self) -> None:
            def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
                seen.append(sql)
                if "/* hs_security:overview_5in1 */" in sql:
                    return [
                        {
                            "bucket_ts": 1_790_002_800,
                            "total_rows": 100,
                            "tls_populated": 40,
                            "ipv6_rows": 25,
                            "h_b_0": 100,
                            "c_b_0": 100,
                            "p_map": {},
                        }
                    ]
                return []

            super().__init__(_handler)
            self._http = SimpleNamespace(_transport=object())

    hs_security._security_memo.cache.clear()
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda *_args, **_kwargs: "")
    client = _FakeRealCHClient()
    end = datetime(2026, 9, 21, 16, 0, tzinfo=UTC)
    start = end - timedelta(hours=1)
    svc = HighScaleService(
        service_id="svc-sec-overview-outer",
        client=client,
        cursor_secret=b"opt38-sec-secret-32-bytes-long!!",
        request_watermark=lambda: end,
    )
    res = hs_security.security_aggregates(
        svc,
        SimpleNamespace(filters={"country": {"mode": "include", "values": ["US"]}}, bucket_seconds=3600),
        start.isoformat(),
        end.isoformat(),
        sections={"fingerprint_coverage", "req_size_dist", "ipv6_adoption", "proxy_dist", "conn_reuse_dist"},
    )
    overview_sql = next(q for q in seen if "/* hs_security:overview_5in1 */" in q)
    outer_select = overview_sql.split("FROM (SELECT", 1)[0]
    assert "custom_fields[" not in outer_select
    assert "sumIf(_w, has_tls) AS tls_populated" in outer_select
    assert "sumIf(_w, is_v6) AS ipv6_rows" in outer_select
    assert res.model_dump()["fingerprint_coverage"]["tls_ciphers_sha"] == 0.4


@pytest.mark.parametrize("filtered", [False, True])
def test_baseline_history_excludes_the_evaluation_window(monkeypatch: pytest.MonkeyPatch, filtered: bool) -> None:
    from chdb.session import Session

    from tests.high_scale._ch_test_helpers import make_ch_test_service
    from tests.high_scale.test_schema import SERVICE, _Fixture

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    end = datetime(2025, 1, 9, 12, 30, tzinfo=UTC)
    split = end - timedelta(hours=2)
    fx = _Fixture()
    rows = [fx.request(split - timedelta(hours=h), elapsed=1000) for h in (3, 1, 0)]
    unrelated = fx.request(split - timedelta(hours=5), url="/other")
    if not filtered:
        unrelated["service_id"] = "other"
    fx.insert("request_facts", "request", [*rows, unrelated])
    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        db.query(fx.seed)
        service = make_ch_test_service(EmbeddedInsightClient(db), SERVICE, b"")
        for baseline, clamp, expected in ((4, None, "3.0h"), (2, None, None), (2, 2.5, "1.0h"), (2, 1, "1.0h")):
            pending = []
            payload, partial = evaluator._evaluate(
                service,
                2,
                baseline,
                (split - timedelta(hours=clamp)).isoformat() if clamp else None,
                end.isoformat(),
                False,
                "url = '/ok'" if filtered else "",
                {},
                frozenset({"timestamp", "country", "url", "elapsed"}),
                on_meta=pending.append,
                max_workers=1,
            )
            assert not partial
            cards = {card["id"]: card for card in payload["insights"]}
            assert cards["tail_latency"]["severity"] == "clean"
            current = cards["new_country_traffic"]
            interim = next(card for card in pending[0]["insights"] if card["id"] == "new_country_traffic")
            if expected:
                assert f"only {expected} available" in current["summary"] == interim["summary"]
                assert current["severity"] == "info"
            else:
                assert current["severity"] == "clean"
                assert interim["placeholder"]


@pytest.mark.parametrize("legacy", [False, True])
def test_cached_hours_reject_unproven_map_fields(monkeypatch: pytest.MonkeyPatch, legacy: bool) -> None:
    from chdb.session import Session

    from backend.high_scale.archive.clickhouse_batch import _extract_custom_fields
    from backend.high_scale.capture import captured_sources
    from tests.high_scale._ch_test_helpers import make_ch_test_service
    from tests.high_scale.test_schema import SERVICE, _Fixture

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    end = datetime(2025, 1, 9, 12, tzinfo=UTC)
    fx = _Fixture()
    fields = {"method": "GET", "city": "Denver", "region": "CO", "elapsed": 1000, "oretries": 0}
    events = []
    for age in (12, 10, 5, 1):
        row = fx.request(end - timedelta(hours=age), **fields)
        wire = {"url": row["url"], "country": "US", **fields}
        if age == 10:
            if legacy:
                row["capture_v1"] = 0
            else:
                del wire["method"]
                del wire["region"]
                replay = {
                    **wire,
                    "_record_kind": "event",
                    "raw_json": json.dumps(wire),
                    "custom_fields": {"method": None, "region": None},
                }
                row["custom_fields"] = _extract_custom_fields(replay)
                row["capture_v1"] = captured_sources(replay)
        else:
            if age == 5:
                del wire["oretries"]
            row["custom_fields"] = _extract_custom_fields(wire)
            row["capture_v1"] = captured_sources(wire)
        events.append(row)
    fx.insert("request_facts", "request", events)
    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        db.query(fx.seed)
        service = make_ch_test_service(EmbeddedInsightClient(db), SERVICE, b"")
        for refresh in (True, False):
            evaluator._INSIGHTS_HISTORY_CACHE.clear()
            payload, partial = evaluator._evaluate(
                service,
                6,
                6,
                None,
                end.isoformat(),
                False,
                "",
                {},
                frozenset({"timestamp", "url", "country", *fields}),
                max_workers=1,
                bypass_history_cache=refresh,
            )
            assert not partial
            cards = {card["id"]: card for card in payload["insights"]}
            for name in ("method_drift", "new_city_traffic", "origin_retries"):
                assert cards[name]["not_evaluated"] == {"reason": "source_coverage"}, name
            assert cards["tail_latency"]["severity"] == "clean"


@pytest.mark.parametrize("filtered", [False, True])
def test_capture_toggles_within_the_boundary_hour(monkeypatch: pytest.MonkeyPatch, filtered: bool) -> None:
    from chdb.session import Session

    from backend.high_scale.archive.clickhouse_batch import _extract_custom_fields
    from backend.high_scale.capture import captured_sources
    from tests.high_scale._ch_test_helpers import make_ch_test_service
    from tests.high_scale.test_schema import SERVICE, _Fixture

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_: {})
    monkeypatch.setattr("backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {"SJC": (37.36, -121.93)})
    end = datetime(2025, 1, 9, 12, 30, tzinfo=UTC)
    split = end - timedelta(hours=1)
    fx = _Fixture()
    fields = dict(city="Denver", region="CO", asn=64500, elapsed=1000, ja3="alpha", ja4="beta", ua="Browser")
    rows = []
    for when in [split - timedelta(hours=2), split - timedelta(milliseconds=1), *[split] * 25]:
        row = fx.request(when, **fields)
        wire = {"country": "US", "ip": row["client_ip"], "url": row["url"], **fields}
        if when == split - timedelta(milliseconds=1):
            for name in ("region", "asn", "elapsed", "ja4"):
                del wire[name]
            del wire["country"]
            row["country"] = ""
        row["custom_fields"] = _extract_custom_fields(wire)
        row["capture_v1"] = captured_sources(wire)
        rows.append(row)
    fx.insert("request_facts", "request", rows)
    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        db.query(fx.seed)
        service = make_ch_test_service(EmbeddedInsightClient(db), SERVICE, b"")
        payload, partial = evaluator._evaluate(
            service,
            1,
            2,
            None,
            end.isoformat(),
            False,
            "url != ''" if filtered else "",
            {},
            frozenset({"timestamp", "url", "country", "ip", *fields}),
            max_workers=1,
            bypass_history_cache=True,
        )
    assert not partial
    cards = {card["id"]: card for card in payload["insights"]}
    for name in ("new_country_traffic", "new_city_traffic", "new_asn_traffic", "latency_regression"):
        assert cards[name]["not_evaluated"] == {"reason": "source_coverage"}, name
    assert cards["tail_latency"]["severity"] == "clean"
    assert cards["repeated_patterns_fp"]["severity"] == "clean"
    assert cards["botnet_grouping"]["severity"] == "clean"


@pytest.mark.parametrize("legacy_baseline", [False, True], ids=["complete", "mixed"])
def test_insights_full_week_capture_evaluation(monkeypatch: pytest.MonkeyPatch, legacy_baseline: bool) -> None:
    from chdb.session import Session

    from backend.high_scale.archive.clickhouse_batch import _extract_custom_fields
    from backend.models.analytics import InsightsResponse
    from tests.high_scale._ch_test_helpers import make_ch_test_service
    from tests.high_scale.test_schema import SERVICE, _Fixture

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_: {})
    monkeypatch.setattr("backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {})
    end = datetime(2025, 1, 9, tzinfo=UTC)
    split = end - timedelta(hours=24)
    start = split - timedelta(hours=168)
    fx = _Fixture()
    rows = []
    # Uniform 225s spacing divides both sampling blocks, so scaled crawler counts are exact.
    for i in range(192 * 16):
        when = start + timedelta(seconds=225 * i)
        current = when >= split
        fields = dict(
            pop="SJC",
            server_region="US-West",
            elapsed=800000 if current else 100000,
            ottfb=600000 if current else 50000,
            oconnect_ms=10,
            asn=64500,
            metro="807",
            delivery_rate=1000000,
            ploss=0.08 if current else 0.01,
            rtt_var=5000,
            retrans=0,
            ua="ExampleBot/1.0",
            referer="",
            resp_bytes=2048,
            status=200,
            resp_header_content_encoding="" if current else "gzip",
        )
        row = fx.request(when, "/app.js", **fields)
        row["custom_fields"] = _extract_custom_fields(fields)
        rows.append(row)
    if legacy_baseline:
        del rows[0]["capture_v1"]
        del rows[0]["custom_fields"]["_fla_encoding_captured_v1"]
    rows.extend([fx.request(start - timedelta(milliseconds=1)), fx.request(end)])
    fx.insert("request_facts", "request", rows)
    enabled = frozenset({"timestamp", "ip", "url", *fields})
    with Session() as db:
        db.query(
            "SET session_timezone='UTC'; SET date_time_input_format='best_effort'; "
            "SET max_threads=1; SET output_format_json_quote_64bit_integers=0"
        )
        db.query(fx.seed)
        service = make_ch_test_service(EmbeddedInsightClient(db), SERVICE, b"")
        payload, partial = evaluator._evaluate(
            service, 24, 168, None, end.isoformat(), False, "", {}, enabled, max_workers=1, bypass_history_cache=True
        )
    response = InsightsResponse.model_validate(payload)
    cards = {card.id: card for card in response.insights}
    assert not partial, {k: c.summary for k, c in cards.items() if c.severity == "error"}
    assert response.baseline_start == start.isoformat()
    assert response.baseline_end == response.window_start == split.isoformat()
    assert response.window_end == end.isoformat()
    assert response.window_total_requests == 384
    expected = {
        "region_latency": (800, 100),
        "origin_latency_spike": (600, 50),
        "timeout_split": (590, 40),
        "network_asn_health": (8, 1),
        "crawler_disparity": (384, 2688),
        "payload_compression_regression": (100, 0),
    }
    for name, values in expected.items():
        card = cards[name]
        if legacy_baseline:
            assert card.severity == "info" and not card.items, name
            assert card.not_evaluated and card.not_evaluated.reason == "source_coverage", name
        else:
            assert card.severity in {"warning", "critical"} and not card.not_evaluated, name
            (item,) = card.items
            assert (item.current_val, item.baseline_val) == values, name
            if card.id == "payload_compression_regression":
                compression = card.items[0].meta
                assert (compression.window_requests, compression.baseline_requests) == (384, 2688)


def test_insights_history_and_security_overview_chdb_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from backend.high_scale import security as hs_security
    from tests.high_scale.test_schema import _CH_SKIP, NOW, SERVICE, _Fixture, _make_client

    if _CH_SKIP.args[0]:
        pytest.skip(_CH_SKIP.kwargs.get("reason", "chdb not installed"))

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()

    fx = _Fixture()
    rows = [
        fx.request(NOW - timedelta(minutes=15), "/a", tls_ciphers_sha="sha-1", is_ipv6="1", ottfb=0, oconnect_ms=0),
        fx.request(NOW - timedelta(hours=3), "/b", tls_ciphers_sha="", is_ipv6="0", ottfb=42, oconnect_ms=3),
    ]
    del rows[1]["capture_v1"]
    fx.insert("request_facts", "request", rows)
    client = _make_client(fx.seed)
    try:
        svc = HighScaleService(
            service_id=SERVICE,
            client=client,
            cursor_secret=b"opt38-chdb-hist-sec-32-bytes!!!!",
            request_watermark=lambda: NOW,
        )
        payload, _partial = evaluator._evaluate(
            svc, 1.0, 2.0, None, NOW.isoformat(), False, "", {}, frozenset(ALL_FIELDS)
        )
        cards = {card["id"]: card for card in payload["insights"]}
        for name in ("origin_latency_spike", "timeout_split"):
            assert cards[name]["not_evaluated"] == {"reason": "source_coverage"}

        scope = hs_security._scope(
            svc,
            SimpleNamespace(filters={}, bucket_seconds=3600),
            (NOW - timedelta(hours=24)).isoformat(),
            NOW.isoformat(),
        )
        sec_out = hs_security._sec_combined_overview(svc, scope, None)
        assert sec_out["fingerprint_coverage"]["tls_ciphers_sha"] == pytest.approx(0.5)
        assert sec_out["ipv6_adoption"]
    finally:
        client.close()


@pytest.mark.parametrize(
    ("earliest_offset_hours", "expected_baseline_ready"),
    [
        (None, False),
        (0.5, False),
        (3.0, True),
        (4.0, True),
    ],
)
def test_history_sql_omits_exists_and_skips_lazy_has_prior_outside_baseline_gap(
    monkeypatch: pytest.MonkeyPatch,
    earliest_offset_hours: float | None,
    expected_baseline_ready: bool,
) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    now = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
    earliest = None if earliest_offset_hours is None else now - timedelta(hours=earliest_offset_hours)

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            return [{"earliest": earliest, "window_total": 100.0, "min_sample_prob": 1.0, "hours": []}]
        return []

    client = _FakeClickHouseClient(_handler)
    svc = HighScaleService(
        service_id="svc-no-prior",
        client=client,
        cursor_secret=b"test-no-prior-secret-32-bytes!!!",
        request_watermark=lambda: now,
    )
    payload, _ = evaluator._evaluate(
        svc, 1.0, 2.0, None, now.isoformat(), True, "", {}, frozenset(ALL_FIELDS), bypass_history_cache=True
    )
    history_sql = next(sql for sql, _, _ in client.calls if "/* insight:history */" in sql)
    assert "EXISTS" not in history_sql
    assert "has_prior" not in history_sql
    assert history_sql.count("toInt32OrNull(`_cf_status`)") == 1
    assert "isNull(toInt32OrNull(`_cf_status`) AS _st)" in history_sql and "_st <= 0" in history_sql
    assert "toUInt32OrZero(`_cf__fla_insight_capture_v1`)" in history_sql
    assert "CAST(" not in history_sql
    assert history_sql.count("if(_sp = 1.0, 1.0, 1.0 / _sp)") == 1
    assert "if(_sp = 1.0, 1.0, 1.0 / _sp) AS _w" in history_sql
    assert "sum(_w) AS h_total" in history_sql
    assert "sumIf(_w, _in_w) AS h_win_total" in history_sql
    assert ") GROUP BY hour_bucket)" in history_sql
    assert "GROUP BY hour_bucket, batch_id" not in history_sql
    assert "sum(cityHash64(batch_id)) AS h_checksum" in history_sql
    assert "groupBitAndIf(capture_v1, _in_w) AS h_win_captured" in history_sql
    assert "groupBitAndIf(_imask, _in_w) AS h_win_mask" in history_sql
    assert not any("/* insight:history_prior */" in sql for sql, _, _ in client.calls)
    cards = {card["id"]: card for card in payload["insights"]}
    insufficient = "Requires 2h of historical data" in cards["new_country_traffic"]["summary"]
    assert insufficient is (not expected_baseline_ready)


@pytest.mark.parametrize(
    ("now", "clamp_start", "rollup_hit", "fact_hit", "filter_clause", "expect_rollup", "expect_facts", "expect_ready"),
    [
        # Whole-hour baseline_start: rollup hit stops before request_facts.
        (datetime(2026, 11, 28, 12, 0, tzinfo=UTC), None, True, False, "", True, False, True),
        # Whole-hour baseline_start: rollup miss still falls back to request_facts for un-aggregated hours.
        (datetime(2026, 11, 28, 12, 0, tzinfo=UTC), None, False, True, "", True, True, True),
        # Whole-hour baseline_start: rollup miss + fact miss yields insufficient baseline.
        (datetime(2026, 11, 28, 12, 0, tzinfo=UTC), None, False, False, "", True, True, False),
        # Sub-hour baseline_start: rollup hit skips request_facts.
        (datetime(2026, 11, 28, 12, 30, tzinfo=UTC), None, True, False, "", True, False, True),
        # Sub-hour baseline_start: rollup miss falls back to request_facts edge slice.
        (datetime(2026, 11, 28, 12, 30, tzinfo=UTC), None, False, True, "", True, True, True),
        # Sub-hour baseline_start: rollup miss + edge miss yields insufficient baseline.
        (datetime(2026, 11, 28, 12, 30, tzinfo=UTC), None, False, False, "", True, True, False),
        # Filtered evaluation bypasses rollup and checks request_facts directly.
        (datetime(2026, 11, 28, 12, 0, tzinfo=UTC), None, True, True, "country = 'US'", False, True, True),
        # Clamp floor at baseline_start short-circuits with zero prior queries.
        (
            datetime(2026, 11, 28, 12, 30, tzinfo=UTC),
            "2026-11-28T09:30:00Z",
            True,
            True,
            "",
            False,
            False,
            False,
        ),
        # Multi-hour clamp with sub-hour bounds checks rollup then falls back to bounded request_facts.
        (
            datetime(2026, 11, 28, 12, 30, tzinfo=UTC),
            "2026-11-28T06:15:00Z",
            False,
            True,
            "",
            True,
            True,
            True,
        ),
    ],
)
def test_lazy_has_prior_rollup_edge_fallback_and_cache(
    monkeypatch: pytest.MonkeyPatch,
    now: datetime,
    clamp_start: str | None,
    rollup_hit: bool,
    fact_hit: bool,
    filter_clause: str,
    expect_rollup: bool,
    expect_facts: bool,
    expect_ready: bool,
) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    earliest = now - timedelta(hours=2)  # strictly inside (baseline_start=now-3h, window_start=now-1h)

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            return [{"earliest": earliest, "window_total": 100.0, "min_sample_prob": 1.0, "hours": []}]
        if "/* insight:history_prior */" in sql:
            if "FROM request_facts" in sql:
                return [{"found": 1}] if fact_hit else []
            return [{"found": 1}] if rollup_hit else []
        return []

    client = _FakeClickHouseClient(_handler)
    svc = HighScaleService(
        service_id="svc-lazy-prior",
        client=client,
        cursor_secret=b"test-lazy-prior-secret-32-bytes!",
        request_watermark=lambda: now,
    )
    payload, _ = evaluator._evaluate(
        svc, 1.0, 2.0, clamp_start, now.isoformat(), True, filter_clause, {}, frozenset(ALL_FIELDS)
    )
    prior_calls = [(sql, params) for sql, params, _ in client.calls if "/* insight:history_prior */" in sql]
    rollup_calls = [(sql, params) for sql, params in prior_calls if "FROM request_facts" not in sql]
    fact_calls = [(sql, params) for sql, params in prior_calls if "FROM request_facts" in sql]
    assert bool(rollup_calls) is expect_rollup
    assert bool(fact_calls) is expect_facts
    if rollup_calls:
        r_sql, r_params = rollup_calls[0]
        assert "dimension='cache'" in r_sql
        assert "domain='request_aggregate'" in r_sql
        assert "ORDER BY bucket_start DESC LIMIT 1" in r_sql
        assert r_params["prior_full_end"] == (now - timedelta(hours=3)).replace(minute=0, second=0, microsecond=0)
        if clamp_start == "2026-11-28T06:15:00Z":
            assert r_params["prior_full_start"] == datetime(2026, 11, 28, 7, 0, tzinfo=UTC)
    if fact_calls:
        f_sql, f_params = fact_calls[0]
        assert "ORDER BY toStartOfHour(event_timestamp) DESC, event_timestamp DESC LIMIT 1" in f_sql
        assert "event_timestamp < {baseline_start:DateTime64(3)}" in f_sql
        if clamp_start == "2026-11-28T06:15:00Z":
            assert "event_timestamp >= {history_floor:DateTime64(3)}" in f_sql
            assert f_params["history_floor"] == datetime(2026, 11, 28, 6, 15, tzinfo=UTC)
            assert f_params["baseline_start"] == datetime(2026, 11, 28, 9, 30, tzinfo=UTC)
    cards = {card["id"]: card for card in payload["insights"]}
    insufficient = "Requires 2h of historical data" in cards["new_country_traffic"]["summary"]
    assert insufficient is (not expect_ready)

    # Re-evaluating the same bounds must reuse cached has_prior without issuing another prior query.
    client.calls.clear()
    evaluator._evaluate(svc, 1.0, 2.0, clamp_start, now.isoformat(), True, filter_clause, {}, frozenset(ALL_FIELDS))
    assert not any("/* insight:history_prior */" in sql for sql, _, _ in client.calls)


def test_lazy_has_prior_and_single_status_bind_chdb_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    from tests.high_scale.test_schema import _CH_SKIP, SERVICE, _Fixture

    if _CH_SKIP.args[0]:
        pytest.skip(_CH_SKIP.kwargs.get("reason", "chdb not installed"))

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    end = datetime(2025, 1, 9, 15, 30, tzinfo=UTC)  # baseline_start=12:30, window_start=14:30
    fields = frozenset(ALL_FIELDS)

    class _RecordingEmbedded(EmbeddedInsightClient):
        def __init__(self, db: Any) -> None:
            super().__init__(db)
            self.calls: list[str] = []

        def execute(
            self, sql: str, params: dict[str, Any], *, settings: Mapping[str, str] | None = None
        ) -> list[dict[str, Any]]:
            self.calls.append(sql)
            return super().execute(sql, params, settings=settings)

    def _run_case(
        *,
        prior_full_hour_rollup: bool,
        prior_sub_hour_fact: bool,
    ) -> tuple[dict[str, dict[str, Any]], list[str], dict[str, Any]]:
        evaluator._INSIGHTS_CACHE.clear()
        evaluator._INSIGHTS_HISTORY_CACHE.clear()
        evaluator._INSIGHTS_COVERAGE_CACHE.clear()
        evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
        fx = _Fixture()
        fact_rows = [
            fx.request(end - timedelta(minutes=30), "/win", status=200),
            fx.request(end - timedelta(minutes=15), "/bad", status=""),
            fx.request(end - timedelta(hours=2), "/base", status=0),
        ]
        if prior_sub_hour_fact:
            fact_rows.append(fx.request(end - timedelta(hours=3, minutes=15), "/edge", status=200))
        fx.insert("request_facts", "request", fact_rows)
        if prior_full_hour_rollup:
            fx.insert(
                "request_aggregates",
                "request_aggregate",
                [
                    {
                        "service_id": SERVICE,
                        "bucket_start": datetime(2025, 1, 9, 10, 0, tzinfo=UTC).isoformat(),
                        "dimension": "cache",
                        "value": "HIT",
                        "request_count": 5,
                        "batch_id": "22222222-2222-4222-8222-222222222222",
                        "publication_state": "visible",
                    }
                ],
            )
        from chdb.session import Session

        with Session() as db:
            db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
            db.query(fx.seed)
            client = _RecordingEmbedded(db)
            svc = _make_client_service(client, SERVICE, end)
            payload, _ = evaluator._evaluate(
                svc, 1.0, 2.0, None, end.isoformat(), False, "", {}, fields, bypass_history_cache=True
            )
            ((cached,),) = evaluator._INSIGHTS_HISTORY_CACHE.values()
            return {c["id"]: c for c in payload["insights"]}, list(client.calls), cached

    def _make_client_service(client: Any, service_id: str, watermark: datetime) -> HighScaleService:
        return HighScaleService(
            service_id=service_id,
            client=client,
            cursor_secret=b"r22-chdb-lazy-prior-32-bytes!!!!",
            request_watermark=lambda: watermark,
        )

    # 1. Full-hour rollup hit: stops at request_aggregates, never touches request_facts for prior.
    cards_hit, calls_hit, cached_hit = _run_case(prior_full_hour_rollup=True, prior_sub_hour_fact=False)
    assert cached_hit["has_prior"] == 1
    assert int(cached_hit["window_invalid_status"]) == 1
    assert int(cached_hit["baseline_invalid_status"]) == 1
    assert "Requires 2h of historical data" not in cards_hit["new_country_traffic"]["summary"]
    history_sql = next(sql for sql in calls_hit if "/* insight:history */" in sql)
    assert "EXISTS" not in history_sql
    assert history_sql.count("toInt32OrNull(`_cf_status`)") == 1
    assert "toUInt32OrZero(`_cf__fla_insight_capture_v1`)" in history_sql
    assert "CAST(" not in history_sql
    assert history_sql.count("if(_sp = 1.0, 1.0, 1.0 / _sp)") == 1
    assert "if(_sp = 1.0, 1.0, 1.0 / _sp) AS _w" in history_sql
    assert "sum(_w) AS h_total" in history_sql
    assert "sumIf(_w, _in_w) AS h_win_total" in history_sql
    assert ") GROUP BY hour_bucket)" in history_sql
    assert "GROUP BY hour_bucket, batch_id" not in history_sql
    assert "sum(cityHash64(batch_id)) AS h_checksum" in history_sql
    assert "groupBitAndIf(capture_v1, _in_w) AS h_win_captured" in history_sql
    assert "groupBitAndIf(_imask, _in_w) AS h_win_mask" in history_sql
    prior_hit = [sql for sql in calls_hit if "/* insight:history_prior */" in sql]
    assert len(prior_hit) == 1 and "FROM request_facts" not in prior_hit[0]

    # 2. Sub-hour edge fallback: rollup misses, request_facts finds 12:15 row in [12:00, 12:30).
    cards_edge, calls_edge, cached_edge = _run_case(prior_full_hour_rollup=False, prior_sub_hour_fact=True)
    assert cached_edge["has_prior"] == 1
    assert "Requires 2h of historical data" not in cards_edge["new_country_traffic"]["summary"]
    prior_edge = [sql for sql in calls_edge if "/* insight:history_prior */" in sql]
    assert len(prior_edge) == 2
    assert "FROM request_facts" not in prior_edge[0] and "FROM request_facts" in prior_edge[1]

    # 3. No prior anywhere: rollup misses, edge misses, has_prior == 0.
    cards_none, calls_none, cached_none = _run_case(prior_full_hour_rollup=False, prior_sub_hour_fact=False)
    assert cached_none["has_prior"] == 0
    assert "Requires 2h of historical data" in cards_none["new_country_traffic"]["summary"]
    prior_none = [sql for sql in calls_none if "/* insight:history_prior */" in sql]
    assert len(prior_none) == 2
