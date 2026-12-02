from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale.performance import _facts_percentile_rows, _projection_percentile_rows

pytestmark = pytest.mark.no_postgres


class _Client:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(params or {})))
        return []


def test_performance_rankings_break_metric_ties_by_dimension_value() -> None:
    client = _Client()
    service = SimpleNamespace(service_id="svc-order", client=client)
    _projection_percentile_rows(
        service,
        marker="top_urls",
        dimension="url",
        start_time="2026-11-24T16:00:00Z",
        end_time="2026-11-24T18:00:00Z",
        sort_column="p95_ms",
        min_requests=5,
    )
    _facts_percentile_rows(
        service,
        marker="top_asns",
        key_expr="custom_fields['asn']",
        where="service_id = {service_id:String}",
        params={"service_id": "svc-order"},
        sort_column="p95_ms",
        min_requests=10,
    )
    assert all("ORDER BY p95_ms DESC NULLS LAST, value ASC" in sql for sql, _ in client.calls)
