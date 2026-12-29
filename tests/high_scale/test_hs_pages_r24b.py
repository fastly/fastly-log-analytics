"""Focused unit and chDB parity tests for R24b High-Scale 30d page optimizations."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from backend.core.clickhouse import ClickHouseError
from backend.high_scale import aggregate_query as aq
from backend.high_scale import dashboard as hs_dash
from backend.high_scale import network as hs_network
from backend.high_scale import origin as hs_origin
from backend.high_scale import performance as hs_perf
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.ingest_controller import HighScaleService
from backend.models.analytics import AggregatesRequest, NetworkBundleRequest
from backend.repositories.utils import response_cache as rc
from tests.high_scale._ch_test_helpers import (
    EmbeddedInsightClient,
    make_ch_test_service,
)
from tests.high_scale.test_perf_dims_v2_read import _init_chdb


@pytest.mark.no_postgres
def test_pinned_clean_pairs_predicate_coalesces_contiguous_hours() -> None:
    base = int(datetime(2027, 2, 1, 0, 0, tzinfo=UTC).timestamp())
    contiguous = tuple((base + i * 3600, 1) for i in range(720))
    pred = aq._pinned_clean_pairs_predicate_sql(contiguous)
    assert pred == (
        f"bucket_start >= toDateTime({base}, 'UTC') "
        f"AND bucket_start < toDateTime({base + 720 * 3600}, 'UTC') "
        "AND toStartOfHour(bucket_start) = bucket_start "
        "AND generation = toUInt64(1)"
    )
    assert len(pred) < 200
    assert aq._hourly_rollup_plan_cte(aq._HourlyRollupPlan(clean_pairs=contiguous, dirty_spans=())) == ""

    mixed = (
        (base + 3600, 2),
        (base, 1),
        (base + 3600, 1),  # duplicate hour keeps max gen (2)
        (base + 2 * 3600, 1),
        (base + 3 * 3600, 1),
        (base + 5 * 3600, 1),  # gap at hour 4
    )
    mixed_pred = aq._pinned_clean_pairs_predicate_sql(mixed)
    assert mixed_pred == (
        f"((bucket_start = toDateTime({base}, 'UTC') AND generation = toUInt64(1)) "
        f"OR (bucket_start = toDateTime({base + 3600}, 'UTC') AND generation = toUInt64(2)) "
        f"OR (bucket_start >= toDateTime({base + 2 * 3600}, 'UTC') "
        f"AND bucket_start < toDateTime({base + 4 * 3600}, 'UTC') "
        "AND toStartOfHour(bucket_start) = bucket_start AND generation = toUInt64(1)) "
        f"OR (bucket_start = toDateTime({base + 5 * 3600}, 'UTC') AND generation = toUInt64(1)))"
    )

    fragmented_ranges = tuple((base + i * 2 * 3600, 1) for i in range(aq._MAX_INLINE_CLEAN_PAIRS + 1))
    assert aq._pinned_clean_pairs_predicate_sql(fragmented_ranges) is None
    assert aq._hourly_rollup_plan_cte(aq._HourlyRollupPlan(clean_pairs=fragmented_ranges, dirty_spans=())).startswith(
        "WITH _clean_pairs AS (SELECT toDateTime(tupleElement(p, 1), 'UTC')"
    )

    too_many_gens = tuple((base + i * 3600, i + 1) for i in range(aq._MAX_INLINE_CLEAN_PAIRS_GENS + 1))
    assert aq._pinned_clean_pairs_predicate_sql(too_many_gens) is None


@pytest.mark.no_postgres
@pytest.mark.parametrize("analyzer", [0, 1])
def test_pinned_clean_pairs_predicate_matches_arrayjoin_chdb(tmp_path: Path, analyzer: int) -> None:
    pytest.importorskip("chdb")
    from chdb.session import Session

    base = datetime(2027, 2, 1, 0, 0, tzinfo=UTC)
    base_ts = int(base.timestamp())
    clean_pairs = (
        (base_ts, 1),
        (base_ts + 3600, 1),
        (base_ts + 2 * 3600, 1),
        (base_ts + 3 * 3600, 2),
        (base_ts + 5 * 3600, 1),
    )
    rows: list[str] = []
    for h in range(6):
        ts = (base + timedelta(hours=h)).strftime("%Y-%m-%d %H:%M:%S")
        rows.append(f"('svc-1', toDateTime('{ts}', 'UTC'), 'status', '200', {10 + h}, 1)")
        rows.append(f"('svc-1', toDateTime('{ts}', 'UTC'), 'status', '200', {100 + h}, 2)")
    pred = aq._pinned_clean_pairs_predicate_sql(clean_pairs)
    assert pred is not None
    ref_sql = aq._pinned_clean_pairs_sql(clean_pairs)
    with Session(str(tmp_path / f"aq-r24b-{analyzer}")) as db:
        db.query(f"SET enable_analyzer={analyzer}; SET session_timezone='UTC'")
        db.query(
            "CREATE TABLE request_aggregates_1h_v2 ("
            "service_id String, bucket_start DateTime('UTC'), dimension String, value String, "
            "request_count UInt64, generation UInt64) "
            "ENGINE = MergeTree ORDER BY (service_id, dimension, bucket_start, generation, value)"
        )
        db.query(f"INSERT INTO request_aggregates_1h_v2 VALUES {', '.join(rows)}")
        got = json.loads(
            str(
                db.query(
                    f"SELECT toUnixTimestamp(bucket_start) AS h, generation, request_count "
                    f"FROM request_aggregates_1h_v2 WHERE service_id = 'svc-1' AND {pred} ORDER BY h, generation",
                    "JSON",
                )
            )
        )["data"]
        expected = json.loads(
            str(
                db.query(
                    f"SELECT toUnixTimestamp(bucket_start) AS h, generation, request_count "
                    f"FROM request_aggregates_1h_v2 WHERE service_id = 'svc-1' "
                    f"AND (bucket_start, generation) IN ({ref_sql}) ORDER BY h, generation",
                    "JSON",
                )
            )
        )["data"]
    assert got == expected
    assert [(int(r["h"]), int(r["generation"])) for r in got] == list(clean_pairs)


@pytest.mark.no_postgres
def test_agg_hourly_plan_cache_invalidates_on_ingest_and_skips_errors() -> None:
    aq._invalidate_agg_hourly_plan_cache("")
    assert any(
        fn is aq._invalidate_agg_hourly_plan_cache and on_ingest for fn, on_ingest in rc._SERVICE_CACHE_INVALIDATORS
    )
    h_start = datetime(2027, 2, 1, 0, 0, tzinfo=UTC)
    h_end = h_start + timedelta(hours=3)
    calls = 0
    fail_once = False

    class _Client:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            nonlocal calls
            calls += 1
            if fail_once:
                raise ClickHouseError("transient error", query_id="q-err")
            return [{"hour_ts": int(h_start.timestamp()), "max_generation": 1}]

    client = _Client()
    p1 = aq._resolve_hourly_rollup_plan(client, "svc-cache", h_start, h_end)
    p2 = aq._resolve_hourly_rollup_plan(client, "svc-cache", h_start, h_end)
    assert p1 == p2 and p1 is not None
    assert calls == 1

    aq._invalidate_agg_hourly_plan_cache("svc-cache")
    fail_once = True
    assert aq._resolve_hourly_rollup_plan(client, "svc-cache", h_start, h_end) is None
    assert calls == 2
    fail_once = False
    p3 = aq._resolve_hourly_rollup_plan(client, "svc-cache", h_start, h_end)
    assert p3 == p1
    assert calls == 3


@pytest.mark.no_postgres
def test_dashboard_aggregates_shares_single_hourly_plan_across_client_ip_batch_and_ts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hs_dash._dashboard_memo.cache.clear()
    aq._invalidate_agg_hourly_plan_cache("")
    start = datetime(2027, 2, 1, 0, 0, tzinfo=UTC)
    end = start + timedelta(days=30)
    plan_calls = 0
    seen_plans: list[Any] = []

    def _fake_resolve(client: Any, service_id: str, h_start: datetime, h_end: datetime) -> aq._HourlyRollupPlan:
        nonlocal plan_calls
        plan_calls += 1
        return aq._HourlyRollupPlan(clean_pairs=((int(h_start.timestamp()), 1),), dirty_spans=())

    orig_single = aq.query_clickhouse_aggregate
    orig_batch = aq.query_clickhouse_aggregates_batch

    def _spy_single(*args: Any, **kwargs: Any) -> Any:
        seen_plans.append(("single", kwargs.get("hourly_plan")))
        return orig_single(*args, **kwargs)

    def _spy_batch(*args: Any, **kwargs: Any) -> Any:
        seen_plans.append(("batch", kwargs.get("hourly_plan")))
        return orig_batch(*args, **kwargs)

    monkeypatch.setattr(hs_dash, "_resolve_hourly_rollup_plan", _fake_resolve)
    monkeypatch.setattr(aq, "_resolve_hourly_rollup_plan", lambda *a, **k: pytest.fail("unshared resolve called"))
    monkeypatch.setattr(hs_dash, "query_clickhouse_aggregate", _spy_single)
    monkeypatch.setattr(hs_dash, "query_clickhouse_aggregates_batch", _spy_batch)

    class _Client:
        _http = SimpleNamespace(_transport=object())
        enable_hourly_rollups = True

        def execute(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            if "chart_bucket" in sql:
                return [{"chart_bucket": start.isoformat(), "value": 10}]
            if "total_count" in sql and "SELECT sum(agg_cnt)" in sql:
                return [{"total_count": 10}]
            if "dimension" in sql:
                return [{"dimension": "cache", "value": "HIT", "aggregate_count": 10, "total_count": 10}]
            return [{"value": "192.0.2.1", "aggregate_count": 10}]

    wm = ServingWatermark(
        service_id="svc-r24b",
        domain="request",
        owner_epoch=1,
        coverage_start=start,
        coverage_end=end,
        last_accepted_cursor="cur-1",
        last_archived_event_id="evt-1",
        last_visible_event_id="evt-1",
        exact=True,
    )
    svc = HighScaleService(service_id="svc-r24b", client=_Client(), cursor_secret=b"", request_watermark=wm)
    req = AggregatesRequest(fields=["ip", "status"], chart_metric="requests")
    hs_dash.dashboard_aggregates(svc, req, start.isoformat(), end.isoformat())
    assert plan_calls == 1
    assert {tag for tag, _ in seen_plans} == {"single", "batch"}
    assert all(isinstance(plan, aq._HourlyRollupPlan) for _, plan in seen_plans)

    # Also verify rollup chart metric path (hit_rate) shares the single plan.
    hs_dash._dashboard_memo.cache.clear()
    plan_calls = 0
    seen_plans.clear()
    req_hr = AggregatesRequest(fields=["ip", "status"], chart_metric="hit_rate")
    hs_dash.dashboard_aggregates(svc, req_hr, start.isoformat(), end.isoformat())
    assert plan_calls == 1
    assert all(isinstance(plan, aq._HourlyRollupPlan) for _, plan in seen_plans)


@pytest.mark.no_postgres
@pytest.mark.parametrize("analyzer", [0, 1])
def test_perf_hybrid_dim_percentile_batch_escapes_and_handles_empty_and_cap(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, analyzer: int
) -> None:
    pytest.importorskip("chdb.session")
    monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_READ", raising=False)
    start = datetime(2027, 2, 1, 0, 0, tzinfo=UTC)
    leg_start = start + timedelta(minutes=1)
    leg_end = start + timedelta(minutes=2)
    end = start + timedelta(minutes=10)
    bid = str(uuid4())
    ts_proj = start.strftime("%Y-%m-%d %H:%M:%S")
    ts_leg = leg_start.strftime("%Y-%m-%d %H:%M:%S")
    tricky_url = "/a'b\\c"
    tricky_sql = tricky_url.replace("\\", "\\\\").replace("'", "\\'")

    db = _init_chdb(tmp_path / f"perf-r24b-{analyzer}")
    try:
        db.query(f"SET enable_analyzer={analyzer}")
        db.query(
            "INSERT INTO high_scale_batch_publications "
            "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
            "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
            f"('{bid}', 'svc-r24b', 'request', '1', 'd', 10, 10, 1, 'visible', 1, toDateTime64('{ts_proj}.000', 3, 'UTC')), "
            f"('{bid}', 'svc-r24b', 'performance_dimensions', '1', 'd', 10, 10, 1, 'visible', 1, toDateTime64('{ts_proj}.000', 3, 'UTC'))"
        )
        db.query(
            "INSERT INTO performance_minute_dimensions "
            "(service_id, bucket_start, dimension, value, requests, latency_count, latency_sum_ms, "
            "latency_p50_ms, latency_p95_ms, latency_p99_ms, latency_min_us, latency_max_us, "
            "latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state) VALUES "
            f"('svc-r24b', toDateTime('{ts_proj}', 'UTC'), 'url', '{tricky_sql}', 4, 4, 8000.0, 2000.0, 2000.0, 2000.0, 2000.0, 2000.0, CAST([2000.0], 'Array(Float64)'), CAST([4], 'Array(UInt32)'), 2, toUUID('{bid}'), 'visible')"
        )
        vals = [
            f"('svc-r24b', toDateTime64('{ts_leg}.{idx:03d}', 3, 'UTC'), toUUID('{uuid4()}'), "
            f"'{tricky_sql}', map('asn', '64500', 'elapsed', '0.005'), toUUID('{bid}'), 'visible')"
            for idx in range(3)
        ]
        db.query(
            "INSERT INTO request_facts "
            "(service_id, event_timestamp, event_id, url, custom_fields, batch_id, publication_state) "
            f"VALUES {', '.join(vals)}"
        )

        calls: list[str] = []

        class _RealEmbedded(EmbeddedInsightClient):
            def __init__(self, session: Any) -> None:
                super().__init__(session)
                self._http = SimpleNamespace(_transport=object())

            def execute(
                self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None
            ) -> list[dict[str, Any]]:
                calls.append(sql)
                return super().execute(sql, params or {}, settings=settings)

        svc = make_ch_test_service(_RealEmbedded(db), "svc-r24b", b"")
        epoch_pairs = [(int(leg_start.timestamp()), int(leg_end.timestamp()))]

        batch = hs_perf._hybrid_dim_percentile_batch(
            svc,
            dimensions=["url", "asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
            epoch_pairs=epoch_pairs,
        )
        assert [r["value"] for r in batch["url"]] == [tricky_url]
        assert batch["asn"] == []
        stage2_sql = next(s for s in calls if "perf:top_dims_fallback" in s)
        assert "_elig_url" in stage2_sql and "_elig_asn" not in stage2_sql

        # Cap fallback reverts to eligible CTE and preserves exact result.
        calls.clear()
        monkeypatch.setattr(hs_perf, "_MAX_INLINE_ELIGIBLE_DIM_VALUES", 0)
        batch_fb = hs_perf._hybrid_dim_percentile_batch(
            svc,
            dimensions=["url", "asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
            epoch_pairs=epoch_pairs,
        )
        assert batch_fb == batch
        assert "eligible AS (" in next(s for s in calls if "perf:top_dims_fallback" in s)

        # Empty stage1 skips stage2 entirely.
        calls.clear()
        monkeypatch.setattr(hs_perf, "_MAX_INLINE_ELIGIBLE_DIM_VALUES", 5000)
        empty = hs_perf._hybrid_dim_percentile_batch(
            svc,
            dimensions=["asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
            epoch_pairs=epoch_pairs,
        )
        assert empty == {"asn": []}
        assert not any("perf:top_dims_fallback" in s for s in calls)
    finally:
        db.close()


@pytest.mark.no_postgres
@pytest.mark.parametrize("analyzer", [0, 1])
def test_origin_facts_dimensions_batch_preserves_oip_capture_and_escapes_chdb(tmp_path: Path, analyzer: int) -> None:
    pytest.importorskip("chdb.session")
    from tests.high_scale.test_origin_mixed_versions import _close_db, _event, _init_db, _RecordingClient, _seed_dataset

    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(hours=2)
    tricky_url = "/orig'a\\b"
    rows = [
        _event(base + timedelta(minutes=i), tricky_url, ottfb=50_000.0 + i * 1000.0, ost=200, oip=f"203.0.113.{i}")
        for i in range(10)
    ]
    db = _init_db(tmp_path / f"orig-r24b-{analyzer}", "svc-r24b-orig")
    try:
        db.query(f"SET enable_analyzer={analyzer}")
        _seed_dataset(db, "svc-r24b-orig", rows, legacy_summary_minutes=set(), legacy_dim_minutes=set())
        client = _RecordingClient(db, real_ch=True)
        svc = make_ch_test_service(client, "svc-r24b-orig", b"")
        scope = hs_origin._facts_scope(svc, base.isoformat(), end.isoformat(), {})

        # oip is capture_dim for ["oip", "url"] and no oip hits >= 10, yet url must still pass capture gate.
        res = hs_origin._facts_dimensions_batch(
            svc, scope, dimensions=["oip", "url"], min_requests=10, slow_limit=5, pop_limit=5, ip_limit=5
        )
        assert res["oip"] == []
        assert [r["value"] for r in res["url"]] == [tricky_url]
        assert int(res["url"][0]["requests"]) == 10

        # status-only skips stage2 completely.
        client.calls.clear()
        st = hs_origin._facts_dimensions_batch(
            svc, scope, dimensions=["status"], min_requests=10, slow_limit=5, pop_limit=5, ip_limit=5
        )
        assert [(r["value"], int(r["requests"])) for r in st["status"]] == [("200", 10)]
        assert not any("origin:facts_dimensions_batch" in s for s in client.calls)
    finally:
        _close_db(db)


@pytest.mark.no_postgres
def test_network_bundle_shares_v2_plan_hourly_plan_and_window_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    hs_network._invalidate_network_caches("all")
    start = datetime(2027, 2, 1, 0, 0, tzinfo=UTC)
    end = start + timedelta(days=30)
    counts = {"v2": 0, "hourly": 0, "window": 0}

    def _fake_v2(*args: Any, **kwargs: Any) -> hs_network._NetworkV2Plan:
        counts["v2"] += 1
        return hs_network._NetworkV2Plan("v2", gap_spans=(), has_pre_v3=False)

    def _fake_hourly(*args: Any, **kwargs: Any) -> hs_network._NetworkHourlyPlan:
        counts["hourly"] += 1
        return hs_network._NetworkHourlyPlan(clean_pairs=((int(start.timestamp()), 1),), minute_spans=())

    def _fake_window_rows(*args: Any, **kwargs: Any) -> float:
        counts["window"] += 1
        return 1000.0

    monkeypatch.setattr(hs_network, "_resolve_network_v2_plan", _fake_v2)
    monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", _fake_hourly)
    monkeypatch.setattr(hs_network, "_hs_window_rows_from_aggregates", _fake_window_rows)

    class _Client:
        _http = SimpleNamespace(_transport=object())
        enable_hourly_rollups = True

        def execute(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            if "hs_network:shield_edge_rollup" in sql:
                return []
            if "SELECT count() AS n" in sql:
                return [{"n": 0}]
            return []

    svc = make_ch_test_service(_Client(), "svc-r24b-net", b"")
    req = NetworkBundleRequest(start_time=start.isoformat(), end_time=end.isoformat())
    hs_network.network_bundle(svc, req, start.isoformat(), end.isoformat())
    assert counts["v2"] == 1
    assert counts["hourly"] == 1
    assert counts["window"] == 1


@pytest.mark.no_postgres
def test_shielding_analysis_stride_fallback_uses_end_ceil_ts(monkeypatch: pytest.MonkeyPatch) -> None:
    hs_network._invalidate_network_caches("all")
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start = datetime(2027, 2, 1, 0, 0, tzinfo=UTC)
    end = datetime(2027, 2, 2, 0, 0, 0, 500_000, tzinfo=UTC)
    end_ceil = int(end.timestamp()) + 1
    calls: list[str] = []

    class _Client:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            calls.append(sql)
            if "SELECT count() AS n" in sql:
                return [{"n": 10_001, "prids": ["p1"]}]
            return []

    monkeypatch.setattr(hs_network, "_SHIELD_EXACT_MAX_ROWS", 10)
    monkeypatch.setattr(
        hs_network, "_network_time_sample_windows", lambda *a, **k: [(int(start.timestamp()), end_ceil - 1)]
    )
    monkeypatch.setattr(hs_network, "_shield_edge_rollup_windows", lambda *a, **k: (False, None))
    svc = HighScaleService(service_id="svc-r24b-sh", client=_Client(), cursor_secret=b"s", request_watermark=None)
    hs_network._shielding_analysis(svc, start, end, None)
    join_sql = next(s for s in calls if "INNER JOIN" in s)
    edge_part, _ = join_sql.split("INNER JOIN", 1)
    assert f"toDateTime({end_ceil}, 'UTC')" in edge_part
