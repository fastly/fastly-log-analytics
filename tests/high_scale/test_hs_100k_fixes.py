from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch

from backend.high_scale import performance as perf
from backend.high_scale.network import _batch_sql_literals


class _FakeClient:
    def __init__(self, rows_by_call: list[list[dict[str, Any]]]) -> None:
        self._rows_by_call = list(rows_by_call)
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(params or {})))
        return self._rows_by_call.pop(0) if self._rows_by_call else []


class _FakeService:
    def __init__(self, client: _FakeClient, service_id: str = "svc_perf_100k") -> None:
        self.client = client
        self.service_id = service_id


def test_legacy_dim_windows_cached_preserves_fence_reuses_hours_and_queries_only_missing() -> None:
    h10 = datetime(2027, 1, 2, 10, 0, tzinfo=UTC)
    h11 = h10 + timedelta(hours=1)
    h12 = h10 + timedelta(hours=2)
    client = _FakeClient(
        [
            [{"dimension": "url", "hr": h10, "lo": h10 + timedelta(minutes=5), "hi": h10 + timedelta(minutes=6)}],
            [],
        ]
    )
    svc = _FakeService(client)
    cache = perf._perf_legacy_precheck_cache.__class__(maxsize=64, ttl_seconds=60)
    with (
        patch.object(perf, "_perf_legacy_precheck_cache", cache),
        patch.object(perf, "_watermark_epoch", return_value="wm-1"),
        patch.object(perf, "client_cache_token", return_value="cid-1"),
    ):
        first = perf._legacy_dim_windows_cached(
            svc,  # type: ignore[arg-type]
            (h10 + timedelta(minutes=2)).isoformat(),
            (h11 + timedelta(minutes=15)).isoformat(),
            dimensions=["url"],
        )
        assert first == {"url": [(h10 + timedelta(minutes=5), h10 + timedelta(minutes=7))]}
        assert len(client.calls) == 1
        sql1 = client.calls[0][0]
        assert "publication_state='visible'" in sql1
        assert f"bucket_start >= toDateTime({int(h10.timestamp())}, 'UTC')" in sql1
        assert f"bucket_start < toDateTime({int(h12.timestamp())}, 'UTC')" in sql1

        shifted = perf._legacy_dim_windows_cached(
            svc,  # type: ignore[arg-type]
            (h10 + timedelta(minutes=4)).isoformat(),
            (h11 + timedelta(minutes=30)).isoformat(),
            dimensions=["url"],
        )
        assert shifted == {"url": [(h10 + timedelta(minutes=5), h10 + timedelta(minutes=7))]}
        assert len(client.calls) == 1

        extended = perf._legacy_dim_windows_cached(
            svc,  # type: ignore[arg-type]
            (h10 + timedelta(minutes=4)).isoformat(),
            (h12 + timedelta(minutes=10)).isoformat(),
            dimensions=["url"],
        )
        assert extended == {"url": [(h10 + timedelta(minutes=5), h10 + timedelta(minutes=7))]}
        assert len(client.calls) == 2
        sql2 = client.calls[1][0]
        assert f"bucket_start >= toDateTime({int(h12.timestamp())}, 'UTC')" in sql2
        assert f"toDateTime({int(h10.timestamp())}, 'UTC')" not in sql2
        assert f"toDateTime({int(h11.timestamp())}, 'UTC')" not in sql2


def test_legacy_dim_windows_cached_clips_to_minute_spans() -> None:
    h10 = datetime(2027, 1, 2, 10, 0, tzinfo=UTC)
    client = _FakeClient(
        [
            [
                {"dimension": "url", "hr": h10, "lo": h10 + timedelta(minutes=5), "hi": h10 + timedelta(minutes=6)},
                {"dimension": "url", "hr": h10, "lo": h10 + timedelta(minutes=20), "hi": h10 + timedelta(minutes=22)},
            ]
        ]
    )
    svc = _FakeService(client)
    cache = perf._perf_legacy_precheck_cache.__class__(maxsize=64, ttl_seconds=60)
    with (
        patch.object(perf, "_perf_legacy_precheck_cache", cache),
        patch.object(perf, "_watermark_epoch", return_value="wm-1"),
        patch.object(perf, "client_cache_token", return_value="cid-1"),
    ):
        spans = ((int((h10 + timedelta(minutes=15)).timestamp()), int((h10 + timedelta(minutes=45)).timestamp())),)
        out = perf._legacy_dim_windows_cached(
            svc,  # type: ignore[arg-type]
            h10.isoformat(),
            (h10 + timedelta(hours=1)).isoformat(),
            dimensions=["url"],
            minute_spans=spans,
        )
    assert out == {"url": [(h10 + timedelta(minutes=20), h10 + timedelta(minutes=23))]}


def test_batch_sql_literals_respects_max_bytes_and_preserves_every_value() -> None:
    values = [f"US\tCity-{i:04d}\tRegion\tMetro" for i in range(2500)]
    batches = _batch_sql_literals(values, max_bytes=32768)
    assert len(batches) > 1
    assert all(len(b) <= 32768 for b in batches)
    assert sum(len(b.split(", ")) for b in batches) == len(values)
