from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.client import ClickHouseClient, PendingBatchSnapshot
from backend.core.clickhouse.constants import _QUERY_SETTINGS
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.rollup import ROLLUP_DETECTIONS, ROLLUP_SHAPES, rollup_base_sql
from backend.high_scale.insights.sql_queries import DETECTIONS
from backend.high_scale.sampling import clickhouse_sample_weight_sql
from tests.high_scale._ch_test_helpers import ALL_FIELDS, complete_insight_history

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
            return self._handler(rewritten, params or {})
        return list(self._handler or [])


def _hours(start: datetime, end: datetime) -> list[int]:
    hour = int(start.timestamp()) // 3600 * 3600
    return list(range(hour, int(end.timestamp()) + 1, 3600))


def test_rollup_base_sql_reads_every_row_like_the_raw_query() -> None:
    for insight_id, shape in ROLLUP_DETECTIONS.items():
        sql = rollup_base_sql(DETECTIONS[insight_id], insight_id, shape)
        raw_part, rollup_part = sql.split("UNION ALL", 1)
        assert "intDiv(toUnixTimestamp(event_timestamp), 300)" not in sql, insight_id
        assert "toDateTime(" not in sql, insight_id
        assert f"{clickhouse_sample_weight_sql()} AS n" in raw_part, insight_id
        assert "request_count AS n" in rollup_part, insight_id
        assert "bucket_start >= {rollup_start:DateTime64(3)} AND bucket_start < {rollup_end:DateTime64(3)}" in (
            rollup_part
        )


def test_evaluator_passes_rollup_span_and_uses_fast_coverage_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()

    now = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)

    def _handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            hours = _hours(params["baseline_start"], params["window_end"])
            return [
                {
                    **complete_insight_history(),
                    "earliest": now - timedelta(days=10),
                    "window_total": 5000,
                    "hours": hours,
                    "hour_rows": [10] * len(hours),
                    "hour_checksums": [str(h * 7) for h in hours],
                }
            ]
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
        service_id="svc-ch-rollup",
        client=client,
        cursor_secret=b"hs-test-secret-32-bytes-long!",
        request_watermark=lambda: now,
    )

    evaluator._evaluate(
        svc,
        24.0,
        168.0,
        None,
        now.isoformat(),
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
        query_settings={"max_threads": "3"},
    )

    cov_call = next(c for c in client.calls if "/* insight:rollup_coverage */" in c[0])
    assert cov_call[2] == {"max_threads": "6", "optimize_aggregation_in_order": "1"}

    for marker in ("/* insight:error_spikes */", "/* insight:referer_monoculture */"):
        sql, _params, settings = next(c for c in client.calls if marker in c[0])
        assert settings == {"max_threads": "3", "ignore_data_skipping_indices": "idx_publication_state"}
        rollup_branch = sql.split("UNION ALL", 1)[1]
        assert "bucket_start >= {rollup_start:DateTime64(3)} AND bucket_start < {rollup_end:DateTime64(3)}" in (
            rollup_branch
        )
        assert "toDateTime(" not in rollup_branch
        assert _params["rollup_start"] < _params["rollup_end"]


def test_coverage_query_respects_background_workload_thread_budget() -> None:
    from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, workload_scope

    now = datetime(2026, 12, 20, 14, 0, tzinfo=UTC)

    def _handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in sql:
            hours = _hours(now - timedelta(days=7), now - timedelta(hours=1))
            return [
                {
                    "earliest": now - timedelta(days=10),
                    "window_total": 5000,
                    "hours": hours,
                    "hour_rows": [10] * len(hours),
                    "hour_checksums": [str(h * 7) for h in hours],
                }
            ]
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
        service_id="svc-ch-rollup-bg",
        client=client,
        cursor_secret=b"hs-test-secret-32-bytes-long!",
        request_watermark=lambda: now,
    )

    with workload_scope(BACKGROUND_WORKLOAD):
        evaluator._evaluate(
            svc,
            24.0,
            168.0,
            None,
            now.isoformat(),
            False,
            "",
            {},
            frozenset(ALL_FIELDS),
            query_settings={"max_threads": "2"},
        )
    cov_call = next(c for c in client.calls if "/* insight:rollup_coverage */" in c[0])
    assert cov_call[2] == {"max_threads": "2", "optimize_aggregation_in_order": "1"}

    client.calls.clear()
    svc_default = HighScaleService(
        service_id="svc-ch-rollup-bg-default",
        client=client,
        cursor_secret=b"hs-test-secret-32-bytes-long!",
        request_watermark=lambda: now,
    )
    with workload_scope(BACKGROUND_WORKLOAD):
        evaluator._evaluate(
            svc_default,
            24.0,
            168.0,
            None,
            now.isoformat(),
            False,
            "",
            {},
            frozenset(ALL_FIELDS),
        )
    cov_call_default = next(c for c in client.calls if "/* insight:rollup_coverage */" in c[0])
    assert cov_call_default[2] == {
        "max_threads": evaluator._BACKGROUND_QUERY_MAX_THREADS,
        "optimize_aggregation_in_order": "1",
    }
