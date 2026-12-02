"""Unit tests for Round 38 ClickHouse sub-second fixes on rollup_base_sql and batch_network_asn."""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.catalog import LOG_FIELD_CATALOG
from backend.core.clickhouse.client import ClickHouseClient
from backend.core.clickhouse.constants import _QUERY_SETTINGS
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.batches import _build_network_asn
from backend.high_scale.insights.rollup import ROLLUP_SHAPES, rollup_base_sql
from backend.high_scale.insights.sql_queries import DETECTIONS

pytestmark = pytest.mark.no_postgres

ALL_FIELDS = [*(f["id"] for f in LOG_FIELD_CATALOG), "edge_sid"]


class _FakeClickHouseClient(ClickHouseClient):
    """Fake ClickHouseClient capturing executed SQL and query parameters."""

    def __init__(self, handler: Any = None) -> None:
        self.calls: list[tuple[str, dict[str, Any], dict[str, str] | None]] = []
        self._handler = handler
        self._http = SimpleNamespace(_transport=object())

    def _has_materialized_cf_columns(self) -> bool:
        return True

    def _get_pending_batches(self, _service_id: str) -> dict[str, tuple[str, ...]] | None:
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
            return self._handler(rewritten, params or {})
        return list(self._handler or [])


def _hours(start: datetime, end: datetime) -> list[int]:
    hour = int(start.timestamp()) // 3600 * 3600
    return list(range(hour, int(end.timestamp()) + 1, 3600))


def test_rollup_base_sql_uses_monotonic_pk_range_sampling_when_bounds_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    b_start = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    w_start = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
    w_end = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
    r_start = datetime(2026, 11, 20, 14, 0, tzinfo=UTC)
    r_end = datetime(2026, 11, 27, 11, 0, tzinfo=UTC)

    sql = rollup_base_sql(
        DETECTIONS["referer_monoculture"],
        "referer_monoculture",
        "referer",
        baseline_hours=168.0,
        window_hours=24.0,
        rollup_span=(r_start, r_end),
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
    )
    assert "toDateTime(" in sql
    assert "intDiv(toUnixTimestamp(event_timestamp), 300) %" not in sql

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
        service_id="svc-opt38-referer",
        client=client,
        cursor_secret=b"opt38-test-secret-32-bytes-long!",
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
    assert "toDateTime(" in ref_sql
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
    sql = rollup_base_sql(
        DETECTIONS["new_probe_urls"],
        "new_probe_urls",
        "url_status",
        baseline_hours=168.0,
        window_hours=24.0,
    )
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
        return []

    client = _FakeClickHouseClient(_handler)
    svc = HighScaleService(
        service_id="svc-cov-settings",
        client=client,
        cursor_secret=b"opt38-cov-secret-32-bytes-long!!",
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

    err_rollup = rollup_base_sql(
        DETECTIONS["error_spikes"], "error_spikes", "url_status", baseline_hours=168.0, window_hours=24.0
    )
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
        return []

    client = _FakeClickHouseClient(_handler)
    svc = HighScaleService(
        service_id="svc-err-filter",
        client=client,
        cursor_secret=b"opt38-err-secret-32-bytes-long!!",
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
    filtered_err_sql = next(q for q, _, _ in client.calls if "/* insight:error_spikes */" in q)
    assert filtered_err_sql.count("`_cf_pop` = 'SJC'") == 2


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
    assert "'nah_asn' AS kind" in cand_sql
    assert "'amp' AS kind" in cand_sql
    assert "'mdd_metro' AS kind" in cand_sql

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
            rollup_base_sql(
                DETECTIONS["new_probe_urls"], "new_probe_urls", "url_status", baseline_hours=168.0, window_hours=24.0
            ),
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
        assert "PREWHERE url IN (SELECT url FROM probe_w_urls)" in base_part
        if is_rollup:
            assert not re.search(r"\bcount(If)?\(", sql)

    err_rollup = rollup_base_sql(
        DETECTIONS["error_spikes"], "error_spikes", "url_status", baseline_hours=168.0, window_hours=24.0
    )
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
    assert "FROM request_insight_hourly_v2_effective WHERE shape = 'url_cache'" in rollup_part
    assert "bucket_start >= toDateTime(" in rollup_part
    assert "request_count * 4 AS n" in rollup_part
    assert "WHERE service_id={service_id:String}" in rollup_part


def test_crawler_disparity_sql_structure_and_regex():
    from backend.high_scale.insights.sql_queries import DETECTIONS

    sql = DETECTIONS["crawler_disparity"].sql
    assert "site_totals AS (" in sql
    assert "CROSS JOIN site_totals" in sql
    assert r"\s)" not in sql
