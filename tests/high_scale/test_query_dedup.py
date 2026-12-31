from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.client import ClickHouseClient, PendingBatchSnapshot
from backend.high_scale import cmcd as hs_cmcd
from backend.high_scale import network as hs_network
from backend.high_scale.aggregate_query import query_clickhouse_aggregates_batch
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.ingest_controller import HighScaleService
from backend.models.analytics import CmcdRequest, NetworkBundleRequest

pytestmark = pytest.mark.no_postgres


class _FakeRealCHClient(ClickHouseClient):
    """Fake ClickHouse client treated as a real server by is_real_clickhouse_client()."""

    def __init__(self, handler: Any) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._handler = handler
        self._http = SimpleNamespace(_transport=object())

    def _has_materialized_cf_columns(self) -> bool:
        return True

    def _get_pending_batches(self, _service_id: str) -> PendingBatchSnapshot | None:
        return None

    def execute(self, sql: str, params: dict[str, Any] | None = None, **_kw: Any) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(params or {})))
        return self._handler(sql, params or {})


def test_cmcd_timeseries_hoists_cte_and_short_circuits_sparse(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_cmcd._memo.cache.clear()
    end = datetime(2026, 11, 26, 0, 0, tzinfo=UTC)
    start_30d = end - timedelta(days=30)
    bucket_epoch = int((end - timedelta(hours=1)).timestamp())

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        is_sampled = "% 20 = 0" in sql
        if "/* cmcd:timeseries */" in sql:
            if is_sampled:
                return [
                    {
                        "is_probe": 1,
                        "row_kind": "probe",
                        "bd_k": "",
                        "bucket_ts": 0,
                        "events": 2,
                        "concurrent_sessions": 1,
                    }
                ]
            return [
                {
                    "is_probe": 0,
                    "row_kind": "ts",
                    "bd_k": "",
                    "bucket_ts": bucket_epoch,
                    "events": 100,
                    "concurrent_sessions": 5,
                },
                {
                    "is_probe": 1,
                    "row_kind": "probe",
                    "bd_k": "",
                    "bucket_ts": 0,
                    "events": 100,
                    "concurrent_sessions": 8,
                },
                {"is_probe": 1, "row_kind": "ot", "bd_k": "v", "events": 10},
            ]
        if "/* cmcd:sessions_and_breakdowns */" in sql:
            return [
                {"kind": "new_sessions", "k": str(bucket_epoch), "session_count": 4},
                {"kind": "content", "k": "c1", "session_count": 3},
            ]
        return []

    client = _FakeRealCHClient(_handler)
    svc = HighScaleService(
        service_id="svc-cmcd-sparse",
        client=client,
        cursor_secret=b"test-cmcd-secret-32-bytes-long!!",
        request_watermark=lambda: end,
    )
    res = hs_cmcd.cmcd_aggregates(
        svc,
        CmcdRequest(bucket_seconds=3600, top_n=10),
        start_30d.isoformat(),
        end.isoformat(),
        None,
        False,
    )
    assert res["has_data"] is True
    assert len(client.calls) == 4
    ts_sqls = [sql for sql, _ in client.calls if "/* cmcd:timeseries */" in sql]
    assert len(ts_sqls) == 2
    assert ts_sqls[0].startswith("/* cmcd:timeseries */ WITH _ts_events AS (")
    assert ts_sqls[0][:2000] != ts_sqls[1][:2000]


@pytest.mark.parametrize(("field", "expected_calls"), [("status", 1), ("url", 2)])
def test_minute_top_query_embeds_total_count_eliminating_separate_totals_query(field: str, expected_calls: int) -> None:
    calls: list[str] = []

    class _InlineTotalsClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "request_aggregates_1h" in sql:
                return []
            assert params
            rows = [
                {
                    "dimension": field,
                    "value": "/a" if field == "url" else "200",
                    "aggregate_count": 40,
                    "dim_total": 120,
                },
                {"dimension": "country", "value": "US", "aggregate_count": 90, "dim_total": 200},
            ]
            return [row for row in rows if row["dimension"] in params.values()]

    wm = ServingWatermark(
        "svc-dash-inline",
        "request",
        1,
        datetime(2026, 10, 23, 0, 0, tzinfo=UTC),
        datetime(2026, 10, 24, 1, 0, tzinfo=UTC),
        "cursor",
        "evt-1",
        "evt-1",
        True,
    )
    res = query_clickhouse_aggregates_batch(
        _InlineTotalsClient(),  # type: ignore[arg-type]
        service_id="svc-dash-inline",
        domain="request",
        dimensions=[field, "country"],
        start=datetime(2026, 10, 24, 0, 0, tzinfo=UTC),
        end=datetime(2026, 10, 24, 1, 0, tzinfo=UTC),
        watermark=wm,
        limits={"country": 250},
    )
    agg_calls = [c for c in calls if "request_aggregates" in c and "request_aggregates_1h" not in c]
    assert len(agg_calls) == expected_calls
    assert all("dim_total" in sql for sql in agg_calls)
    assert res[field].request_count == 120
    assert res["country"].request_count == 200


def test_network_bundle_shares_top_asns_between_quality_and_health(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_network._network_memo.cache.clear()
    hs_network._network_model_cache.clear()
    hs_network._network_json_cache.clear()
    hs_network._pop_rollup_cache.clear()
    hs_network._window_rows_cache.clear()

    end = datetime(2026, 11, 26, 6, 0, tzinfo=UTC)
    start = end - timedelta(hours=6)

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "FROM network_minute_dimensions" in sql and "/* network:v2_coverage */" not in sql:
            return [
                {
                    "dimension": "asn",
                    "label": "7922",
                    "rtt_ms": 20.0,
                    "reqs": 500,
                    "pop_reqs": 0,
                    "pop_errors": 0,
                    "p50_rtt_us": None,
                    "p95_ttfb_ms": None,
                },
                {
                    "dimension": "pop",
                    "label": "SJC",
                    "rtt_ms": 15.0,
                    "reqs": 500,
                    "pop_reqs": 500,
                    "pop_errors": 1,
                    "p50_rtt_us": 15000.0,
                    "p95_ttfb_ms": 40.0,
                },
            ]
        return []

    client = _FakeRealCHClient(_handler)
    svc = HighScaleService(
        service_id="svc-net-bundle-shared",
        client=client,
        cursor_secret=b"test-net-secret-32-bytes-long!!!",
        request_watermark=lambda: end,
    )
    hs_network.network_bundle(
        svc,
        NetworkBundleRequest(bucket_seconds=300, top_n=10),
        start.isoformat(),
        end.isoformat(),
    )
    assert not any(
        "FROM request_aggregates" in sql
        and "/* hs_network:window_rows */" not in sql
        and "/* hs_network:window_rows_plan */" not in sql
        and "/* network:v2_coverage */" not in sql
        and "/* hs_network:active_minutes */" not in sql
        for sql, _ in client.calls
    )
    heatmap_sql = next(sql for sql, _ in client.calls if "AS throughput_bps" in sql)
    assert "'7922'" in heatmap_sql


def test_network_health_runs_map_and_shielding_without_blocking_on_top_asn_fut(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import threading
    from concurrent.futures import Future

    from backend.models.analytics import NetworkHealthRequest

    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_network._network_memo.cache.clear()
    hs_network._network_model_cache.clear()
    hs_network._network_json_cache.clear()

    end = datetime(2026, 11, 26, 6, 0, tzinfo=UTC)
    start = end - timedelta(hours=6)

    map_and_shield_started = threading.Barrier(2, timeout=2.0)
    top_asn_fut: Future[list[int] | None] = Future()

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS lat" in sql and "AS rtt_quants" in sql:
            map_and_shield_started.wait()
            top_asn_fut.set_result([7922])
            return [
                {
                    "country": "US",
                    "city": "San Jose",
                    "region": "CA",
                    "metro": "807",
                    "bucket_ts": int(start.timestamp()),
                    "lat": "37.33",
                    "lon": "-121.89",
                    "rtt_quants": [10000.0, 20000.0],
                    "avg_ploss": 0.0,
                    "error_pct": 0.0,
                    "reqs": 10,
                }
            ]
        if "SELECT count() AS n" in sql:
            map_and_shield_started.wait()
            return [{"n": 0}]
        if "AS throughput_bps" in sql:
            assert top_asn_fut.done()
            return []
        return []

    client = _FakeRealCHClient(_handler)
    svc = HighScaleService(
        service_id="svc-net-health-nonblock",
        client=client,
        cursor_secret=b"test-net-secret-32-bytes-long!!!",
        request_watermark=lambda: end,
    )
    resp = hs_network.network_health(
        svc,
        NetworkHealthRequest(bucket_seconds=300, top_n=10),
        start.isoformat(),
        end.isoformat(),
        top_asn_fut=top_asn_fut,
    )
    assert resp.available is True
    assert any("AS throughput_bps" in sql and "'7922'" in sql for sql, _ in client.calls)

    # Error propagation from worker thread
    hs_network._network_memo.cache.clear()
    hs_network._network_model_cache.clear()
    hs_network._network_json_cache.clear()
    bad_fut: Future[list[int] | None] = Future()
    bad_fut.set_result([7922])

    def _failing_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS throughput_bps" in sql:
            raise RuntimeError("heatmap boom")
        return []

    bad_client = _FakeRealCHClient(_failing_handler)
    bad_svc = HighScaleService(
        service_id="svc-net-health-fail",
        client=bad_client,
        cursor_secret=b"test-net-secret-32-bytes-long!!!",
        request_watermark=lambda: end,
    )
    with pytest.raises(RuntimeError, match="heatmap boom"):
        hs_network.network_health(
            bad_svc,
            NetworkHealthRequest(bucket_seconds=300, top_n=10),
            start.isoformat(),
            end.isoformat(),
            top_asn_fut=bad_fut,
        )


def test_network_quality_filtered_runs_all_five_queries_concurrently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import threading

    from backend.models.analytics import NetworkQualityRequest

    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_network._network_memo.cache.clear()
    hs_network._window_rows_cache.clear()

    end = datetime(2026, 11, 26, 6, 0, tzinfo=UTC)
    start = end - timedelta(hours=6)
    barrier = threading.Barrier(5, timeout=2.0)

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_network:window_rows */" in sql or "/* hs_network:window_rows_plan */" in sql:
            return []
        barrier.wait()
        if "AS cache_state" in sql:
            return [{"rtt_ms": 10.0, "ttfb_ms": 20.0, "cache_state": "HIT"}] * 60
        return [{"label": "13335" if "asn" in sql else "US", "rtt_ms": 10.0, "reqs": 5}]

    client = _FakeRealCHClient(_handler)
    svc = HighScaleService(
        service_id="svc-net-q-par5",
        client=client,
        cursor_secret=b"test-net-secret-32-bytes-long!!!",
        request_watermark=lambda: end,
    )
    resp = hs_network.network_quality(
        svc,
        NetworkQualityRequest(filters={"country": {"mode": "include", "values": ["US"]}}),
        start.isoformat(),
        end.isoformat(),
    )
    assert resp.available is True
    window_calls = [sql for sql, _ in client.calls if "/* hs_network:window_rows */" in sql]
    data_calls = [
        sql
        for sql, _ in client.calls
        if "/* hs_network:window_rows */" not in sql and "/* hs_network:window_rows_plan */" not in sql
    ]
    assert len(window_calls) == 1
    assert len(data_calls) == 5


def test_network_bundle_shares_active_minutes_across_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_network._network_memo.cache.clear()
    hs_network._network_model_cache.clear()
    hs_network._network_json_cache.clear()
    hs_network._window_rows_cache.clear()
    hs_network._pop_fact_cache.clear()
    hs_network._pop_rollup_cache.clear()

    end = datetime(2026, 12, 28, 6, 30, tzinfo=UTC)
    start = end - timedelta(minutes=20)
    active_ts = int((start + timedelta(minutes=5)).timestamp())

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* hs_network:window_rows */" in sql:
            return [{"total_rows": 5_000_000}]
        if "/* network:v2_coverage */" in sql:
            return []
        if "/* hs_network:active_minutes */" in sql:
            return [{"active_mins": 1, "min_ts": active_ts, "max_ts": active_ts, "mins": [active_ts]}]
        if "AS pop_reqs_map" in sql:
            if f"toDateTime({active_ts}, 'UTC')" in sql:
                return [{"total_reqs": 10, "total_bytes": 1000, "rtt_quants": [1000.0] * 4}]
            return [{"total_reqs": 0}]
        if "SELECT 'region' AS dimension" in sql:
            if f"toDateTime({active_ts}, 'UTC')" in sql:
                return [{"dimension": "region", "label": "CA", "rtt_ms": 10.0, "reqs": 10}]
            return []
        if "dimension IN ('country', 'asn', 'pop')" in sql:
            return [{"dimension": "country", "label": "US", "rtt_ms": 10.0, "reqs": 10}]
        return []

    client = _FakeRealCHClient(_handler)
    svc = HighScaleService(
        service_id="svc-net-bundle-active-mins",
        client=client,
        cursor_secret=b"test-net-secret-32-bytes-long!!!",
        request_watermark=lambda: end,
    )
    hs_network.network_bundle(
        svc,
        NetworkBundleRequest(bucket_seconds=60, top_n=10, sections=["quality", "transport"]),
        start.isoformat(),
        end.isoformat(),
    )
    active_calls = [sql for sql, _ in client.calls if "/* hs_network:active_minutes */" in sql]
    assert len(active_calls) == 1


def test_network_health_map_metro_v2_splits_geo_after_groupby(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.models.analytics import NetworkHealthRequest

    hs_network._network_memo.cache.clear()
    monkeypatch.setattr(hs_network, "_network_v2_coverage_status", lambda *_a, **_kw: "v2")
    client = _FakeRealCHClient(lambda sql, _p: [{"asn": 7922, "cnt": 10}] if "top_asns_v2" in sql else [])
    svc = HighScaleService(
        service_id="svc-net-map-split",
        client=client,
        cursor_secret=b"test-net-secret-32-bytes-long!!!",
        request_watermark=lambda: datetime(2026, 12, 28, 6, 0, tzinfo=UTC),
    )
    hs_network.network_health(
        svc,
        NetworkHealthRequest(bucket_seconds=60),
        "2026-12-28T05:00:00Z",
        "2026-12-28T06:00:00Z",
    )
    mm_sql = next(sql for sql, _ in client.calls if "/* hs_network:map_metro_v2 */" in sql)
    assert "GROUP BY GROUPING SETS ((value, bucket_ts), (value))" in mm_sql
    assert "splitByChar('\\t', value) AS parts" in mm_sql
    assert "intDiv(toUnixTimestamp(bucket_start), 60) * 60" not in mm_sql
