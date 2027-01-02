from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch

import pytest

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


@pytest.mark.no_postgres
def test_network_quality_scatter_uses_disjoint_complement_slices_without_duplicating_shape() -> None:
    import re

    from backend.high_scale import network as net

    start = datetime(2027, 1, 2, 7, 0, tzinfo=UTC)
    end = datetime(2027, 1, 2, 8, 0, tzinfo=UTC)
    first_slices = net._scatter_time_slices(start, end, est_rows=36_000_000.0)
    assert len(first_slices) >= 2
    client = _FakeClient(
        [
            [{"rtt_ms": 10.0, "ttfb_ms": 20.0, "cache_state": "HIT"}] * 20,
            [{"rtt_ms": 11.0, "ttfb_ms": 21.0, "cache_state": "MISS"}] * 50,
        ]
    )
    svc = _FakeService(client)
    with (
        patch.object(net, "is_real_clickhouse_client", return_value=True),
        patch.object(net, "_filter_clause", return_value=("", {})),
        patch.object(net, "_scatter_est_rows", return_value=36_000_000.0),
    ):
        rows = net._run_network_quality_scatter(svc, start, end, None, table="request_facts_v2")  # type: ignore[arg-type]

    assert len(rows) == 70
    assert len(client.calls) == 2

    def _ranges(sql: str) -> list[tuple[int, int]]:
        return [
            (int(lo), int(hi))
            for lo, hi in re.findall(
                r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)",
                sql,
            )
        ]

    r1 = _ranges(client.calls[0][0])
    r2 = _ranges(client.calls[1][0])
    assert r1 and r2
    assert len(r1) != len(r2)
    for lo1, hi1 in r1:
        for lo2, hi2 in r2:
            assert hi1 <= lo2 or hi2 <= lo1


@pytest.mark.no_postgres
def test_fetch_rollup_ja4_literals_aligns_to_30m_gap_buckets() -> None:
    from backend.high_scale import sessions as hs_sessions

    captured: list[tuple[datetime, datetime]] = []

    def _fake_build(_client: Any, _sid: str, s: datetime, e: datetime) -> tuple[str, dict[str, Any]]:
        captured.append((s, e))
        return "SELECT 'j1' AS ja4, 0 AS has_ipv6, 0 AS ipv6_observed", {}

    client = _FakeClient([[{"ja4": "j1", "has_ipv6": 0, "ipv6_observed": 0}]])
    svc = _FakeService(client)
    cache = hs_sessions._ja4_dict_cache.__class__(maxsize=32, ttl_seconds=60)
    with (
        patch.object(hs_sessions, "_ja4_dict_cache", cache),
        patch.object(hs_sessions, "_watermark_cache_key", return_value="wm-1"),
        patch.object(hs_sessions, "client_cache_token", return_value="cid-1"),
        patch.object(hs_sessions, "_build_ja4_dict_rollup_sql", side_effect=_fake_build),
    ):
        vals, has_v6 = hs_sessions._fetch_rollup_ja4_literals(
            svc,  # type: ignore[arg-type]
            datetime(2027, 1, 2, 7, 17, tzinfo=UTC),
            datetime(2027, 1, 2, 8, 17, tzinfo=UTC),
        )
    assert vals == ["", "j1"]
    assert has_v6 is False
    assert captured == [(datetime(2027, 1, 2, 7, 0, tzinfo=UTC), datetime(2027, 1, 2, 8, 30, tzinfo=UTC))]
