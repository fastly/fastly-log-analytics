from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale.performance import (
    DIMENSIONS_SEMANTIC_VERSION,
    _facts_percentile_rows,
    _projection_percentile_rows,
    build_performance_projection_rows,
    performance_aggregates,
)
from backend.models.analytics import PerformanceRequest

pytestmark = pytest.mark.no_postgres


class _Client:
    def __init__(self, responses: list[list[dict[str, Any]]] | None = None) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._responses = list(responses or [])

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(params or {})))
        if self._responses:
            return self._responses.pop(0)
        return []


def test_performance_rankings_break_metric_ties_deterministically() -> None:
    client = _Client()
    service = SimpleNamespace(service_id="svc-order", client=client)
    _projection_percentile_rows(
        service,
        marker="top_urls",
        dimension="url",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
        sort_column="p99_ms",
        min_requests=5,
    )
    _projection_percentile_rows(
        service,
        marker="top_asns",
        dimension="asn",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
        sort_column="p99_ms",
        min_requests=10,
    )
    _facts_percentile_rows(
        service,
        marker="top_asns",
        key_expr="custom_fields['asn']",
        where="service_id = {service_id:String}",
        params={"service_id": "svc-order"},
        sort_column="p99_ms",
        min_requests=10,
    )
    assert "max(latency_p" not in client.calls[0][0]
    assert "ORDER BY p99_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, value ASC" in client.calls[0][0]
    assert (
        "ORDER BY p99_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, toInt64OrNull(value) ASC NULLS LAST, value ASC"
        in client.calls[1][0]
    )
    assert (
        "ORDER BY p99_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, toInt64OrNull(value) ASC NULLS LAST, value ASC"
        in client.calls[2][0]
    )


def test_performance_request_defaults_to_p50_descending() -> None:
    req = PerformanceRequest()
    assert req.sort_by == "p50"
    client = _Client()
    service = SimpleNamespace(service_id="svc-default-p50", client=client)
    performance_aggregates(
        service,
        req,
        "2026-11-24T16:00:00Z",
        "2026-11-24T18:00:00Z",
        sections={"top_urls", "top_asns"},
    )
    sqls = [sql for sql, _ in client.calls]
    assert len(sqls) == 2
    url_sql = next(s for s in sqls if "/* perf:top_urls */" in s)
    asn_sql = next(s for s in sqls if "/* perf:top_asns */" in s)
    assert "ORDER BY p50_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, value ASC" in url_sql
    assert (
        "ORDER BY p50_ms DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, toInt64OrNull(value) ASC NULLS LAST, value ASC"
        in asn_sql
    )


def test_performance_projection_falls_back_to_facts_when_legacy_dimension_rows_exist() -> None:
    legacy_client = _Client(
        [
            [
                {
                    "value": "/legacy",
                    "req_count": 10,
                    "avg_ms": 50.0,
                    "p50_ms": 49.0,
                    "p95_ms": 80.0,
                    "p99_ms": 90.0,
                    "legacy_rows": 2,
                }
            ],
            [
                {
                    "value": "/recomputed",
                    "req_count": 10,
                    "avg_ms": 50.0,
                    "p50_ms": 49.55,
                    "p95_ms": 80.12,
                    "p99_ms": 90.34,
                }
            ],
        ]
    )
    service = SimpleNamespace(service_id="svc-legacy", client=legacy_client)
    rows = _projection_percentile_rows(
        service,
        marker="top_urls",
        dimension="url",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
        sort_column="p50_ms",
        min_requests=5,
    )
    assert [r["value"] for r in rows] == ["/recomputed"]
    assert len(legacy_client.calls) == 2
    assert "/* perf:top_urls_fallback */" in legacy_client.calls[1][0]
    assert "FROM request_facts" in legacy_client.calls[1][0]

    clean_client = _Client(
        [
            [
                {
                    "value": "/clean",
                    "req_count": 10,
                    "avg_ms": 50.0,
                    "p50_ms": 49.55,
                    "p95_ms": 80.12,
                    "p99_ms": 90.34,
                    "legacy_rows": 0,
                }
            ]
        ]
    )
    clean_rows = _projection_percentile_rows(
        SimpleNamespace(service_id="svc-clean", client=clean_client),
        marker="top_urls",
        dimension="url",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
        sort_column="p50_ms",
        min_requests=5,
    )
    assert [r["value"] for r in clean_rows] == ["/clean"]
    assert len(clean_client.calls) == 1


def test_dimension_row_records_semantic_version_and_min_max_us() -> None:
    proj = build_performance_projection_rows(
        (
            {
                "event_id": "e1",
                "timestamp": "2026-11-24T16:00:01Z",
                "url": "/a",
                "asn": 7922,
                "cache": "MISS",
                "elapsed": 100_000.0,
                "ttfb": 0.05,
            },
            {
                "event_id": "e2",
                "timestamp": "2026-11-24T16:00:02Z",
                "url": "/a",
                "asn": 7922,
                "cache": "HIT",
                "elapsed": 10_000_000.0,
                "ttfb": 0.01,
            },
        )
    )
    url_row = next(r for r in proj.dimension_rows if r["dimension"] == "url" and r["value"] == "/a")
    assert url_row["semantic_version"] == DIMENSIONS_SEMANTIC_VERSION
    assert url_row["latency_min_us"] == 100_000.0
    assert url_row["latency_max_us"] == 10_000_000.0
