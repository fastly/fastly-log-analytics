from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.catalog import LOG_FIELD_CATALOG
from backend.core.clickhouse.constants import ROLLUP_HOUR_DIMENSIONS
from backend.high_scale import aggregate_query as aq
from backend.high_scale.archive import ServingWatermark

pytestmark = pytest.mark.no_postgres


def _wm(
    *,
    service_id: str = "svc-1",
    domain: str = "request",
    coverage_end: datetime | None = datetime(2026, 11, 18, 12, 0, tzinfo=UTC),
) -> ServingWatermark:
    return ServingWatermark(
        service_id=service_id,
        domain=domain,
        owner_epoch=1,
        coverage_start=datetime(2026, 11, 17, 12, 0, tzinfo=UTC),
        coverage_end=coverage_end,
        last_accepted_cursor="cur-1",
        last_archived_event_id="evt-1",
        last_visible_event_id="evt-1",
        exact=True,
    )


def test_aggregate_request_validate_edge_cases() -> None:
    t0 = datetime(2026, 11, 18, 10, 0, tzinfo=UTC)
    t1 = datetime(2026, 11, 18, 11, 0, tzinfo=UTC)

    aq.AggregateRequest(service_id="svc-1", domain="request", start=t0, end=t1).validate()

    with pytest.raises(ValueError, match="service id is required"):
        aq.AggregateRequest(service_id="  ", domain="request").validate()

    with pytest.raises(ValueError, match="unsupported aggregate domain"):
        aq.AggregateRequest(service_id="svc-1", domain="unknown").validate()

    with pytest.raises(ValueError, match="both start and end"):
        aq.AggregateRequest(service_id="svc-1", domain="request", start=t0, end=None).validate()

    with pytest.raises(ValueError, match="inverted"):
        aq.AggregateRequest(service_id="svc-1", domain="request", start=t1, end=t0).validate()


def test_aggregate_response_snapshot_and_freshness_clamping() -> None:
    wm = _wm(coverage_end=datetime(2026, 11, 18, 12, 0, tzinfo=UTC))
    resp = aq._aggregate_response(
        service_id="svc-1",
        domain="request",
        request_count=420,
        top_values=(("/api/v1", 300), ("/health", 120)),
        watermark=wm,
        now=datetime(2026, 11, 18, 12, 1, 30, tzinfo=UTC),
    )
    assert resp == aq.AggregateResponse(
        service_id="svc-1",
        domain="request",
        request_count=420,
        top_values=(("/api/v1", 300), ("/health", 120)),
        coverage=1.0,
        watermark=wm,
        freshness_lag_seconds=90.0,
        exact=True,
        approximation_error=None,
        counters=(("request_events", 420),),
    )

    ahead = aq._aggregate_response(
        service_id="svc-1",
        domain="cmcd",
        request_count=0,
        top_values=(),
        watermark=_wm(domain="cmcd", coverage_end=datetime(2026, 11, 18, 12, 5, tzinfo=UTC)),
        now=datetime(2026, 11, 18, 12, 0, tzinfo=UTC),
    )
    assert ahead.freshness_lag_seconds == 0.0
    assert ahead.coverage == 1.0
    assert ahead.counters == (("cmcd_events", 0),)


def test_dimension_query_params_strips_stale_dim_keys() -> None:
    placeholders, params = aq._dimension_query_params(
        {"service_id": "svc-1", "dim_0": "stale", "dim_99": "stale", "start": "x"},
        ("url", "country"),
    )
    assert placeholders == ["{dim_0:String}", "{dim_1:String}"]
    assert params == {"service_id": "svc-1", "start": "x", "dim_0": "url", "dim_1": "country"}


def test_partial_minute_window_and_require_window_bounds() -> None:
    t0 = datetime(2026, 11, 18, 12, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 11, 18, 12, 5, 0, tzinfo=UTC)
    assert aq._is_partial_minute_window(None, t1) is False
    assert aq._is_partial_minute_window(t0, t1) is False
    assert aq._is_partial_minute_window(t0.replace(second=15), t1) is True
    assert aq._is_partial_minute_window(t0, t1.replace(microsecond=1)) is True

    assert aq._require_window_bounds(t0, t1) == (t0, t1)
    with pytest.raises(ValueError, match="both range bounds"):
        aq._require_window_bounds(t0, None)


def test_can_use_hourly_rollup_and_edge_time_clause() -> None:
    client = SimpleNamespace(enable_hourly_rollups=True)
    st = datetime(2026, 11, 17, 10, 15, 0, tzinfo=UTC)
    et = datetime(2026, 11, 18, 12, 30, 0, tzinfo=UTC)

    bounds = aq.can_use_hourly_rollup(client, "request", st, et)
    assert bounds == (
        datetime(2026, 11, 17, 11, 0, 0, tzinfo=UTC),
        datetime(2026, 11, 18, 12, 0, 0, tzinfo=UTC),
    )
    assert aq._hourly_edge_time_clause(st, et, *bounds) == (
        "((bucket_start >= {start:DateTime64(3)} AND bucket_start < {h_start:DateTime64(3)}) "
        "OR (bucket_start >= {h_end:DateTime64(3)} AND bucket_start < {end:DateTime64(3)}))"
    )

    exact_st = datetime(2026, 11, 17, 11, 0, 0, tzinfo=UTC)
    exact_et = datetime(2026, 11, 18, 12, 0, 0, tzinfo=UTC)
    exact_bounds = aq.can_use_hourly_rollup(client, "request", exact_st, exact_et)
    assert exact_bounds == (exact_st, exact_et)
    assert aq._hourly_edge_time_clause(exact_st, exact_et, *exact_bounds) is None

    assert aq.can_use_hourly_rollup(client, "cmcd", st, et) is None
    assert aq.can_use_hourly_rollup(client, "request", st, st + timedelta(minutes=90)) is None
    assert aq.can_use_hourly_rollup(client, "request", st, st + timedelta(minutes=60)) is None
    assert aq.can_use_hourly_rollup(client, "request", exact_st, exact_st + timedelta(hours=1)) == (
        exact_st,
        exact_st + timedelta(hours=1),
    )
    assert aq.can_use_hourly_rollup(client, "request", exact_st, exact_st + timedelta(minutes=90)) == (
        exact_st,
        exact_st + timedelta(hours=1),
    )
    six_h = aq.can_use_hourly_rollup(client, "request", st, st + timedelta(hours=6))
    assert six_h == (
        datetime(2026, 11, 17, 11, 0, 0, tzinfo=UTC),
        datetime(2026, 11, 17, 16, 0, 0, tzinfo=UTC),
    )
    assert aq.can_use_hourly_rollup(client, "request", st.replace(second=1), et) is None
    assert aq.can_use_hourly_rollup(SimpleNamespace(enable_hourly_rollups=False), "request", st, et) is None


def test_can_use_hourly_rollup_never_bumps_h_end_past_end_for_recent_windows() -> None:
    real_like = SimpleNamespace(enable_hourly_rollups=False, _http=SimpleNamespace(_transport=SimpleNamespace()))
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    if now.minute == 0:
        end_utc = now - timedelta(minutes=1)
    else:
        end_utc = now
    start_utc = end_utc - timedelta(hours=3)
    expected_h_start = aq.ceil_utc_hour(start_utc)
    expected_h_end = aq.floor_utc_hour(end_utc)

    bounds = aq.can_use_hourly_rollup(real_like, "request", start_utc, end_utc)
    assert bounds == (expected_h_start, expected_h_end)
    assert bounds[1] <= end_utc
    edge_clause = aq._hourly_edge_time_clause(start_utc, end_utc, *bounds)
    assert edge_clause is not None
    assert "(bucket_start >= {h_end:DateTime64(3)} AND bucket_start < {end:DateTime64(3)})" in edge_clause


def test_batch_aggregates_splits_heavy_url_ua_dims_on_hourly_and_minute_paths() -> None:
    calls: list[tuple[str, dict]] = []

    class RecordingClient:
        enable_hourly_rollups = True

        def execute(self, sql: str, params: dict) -> list[dict]:
            calls.append((sql, dict(params)))
            if "request_aggregates_1h_v2" in sql and sql.startswith("WITH _clean_pairs AS ("):
                return [
                    {"dimension": "url", "value": "/products/1", "aggregate_count": 42, "total_count": 100},
                    {"dimension": "ua", "value": "Mozilla/5.0", "aggregate_count": 30, "total_count": 100},
                ]
            if "request_aggregates_1h_v2" in sql:
                return [
                    {"dimension": "status", "value": "200", "aggregate_count": 80, "total_count": 100},
                ]
            if "groupArraySorted" in sql:
                return [
                    {"dimension": "url", "value": "/products/1", "aggregate_count": 12, "dim_total": 20},
                    {"dimension": "client_ip", "value": "1.2.3.4", "aggregate_count": 8, "dim_total": 20},
                ]
            return [
                {"dimension": "status", "value": "200", "aggregate_count": 18, "dim_total": 20},
            ]

    client = RecordingClient()
    st_6h = datetime(2026, 11, 17, 10, 0, 0, tzinfo=UTC)
    et_6h = datetime(2026, 11, 17, 16, 0, 0, tzinfo=UTC)
    res_6h = aq.query_clickhouse_aggregates_batch(
        client,
        service_id="svc-1",
        domain="request",
        dimensions=["status", "url", "ua"],
        start=st_6h,
        end=et_6h,
        watermark=_wm(),
    )
    assert res_6h["status"].top_values == (("200", 80),)
    assert res_6h["url"].top_values == (("/products/1", 42),)
    assert res_6h["ua"].top_values == (("Mozilla/5.0", 30),)
    assert any("request_aggregates_1h_v2" in sql and "GROUP BY dimension, value" in sql for sql, _ in calls)
    assert any(
        "request_aggregates_1h_v2" in sql
        and sql.startswith("WITH _clean_pairs AS (")
        and "url" in p.values()
        and "ua" in p.values()
        for sql, p in calls
    )

    calls.clear()
    st_1h = datetime(2026, 11, 17, 15, 0, 0, tzinfo=UTC)
    et_1h = datetime(2026, 11, 17, 16, 0, 0, tzinfo=UTC)
    res_1h = aq.query_clickhouse_aggregates_batch(
        client,
        service_id="svc-1",
        domain="request",
        dimensions=["status", "url", "client_ip"],
        start=st_1h,
        end=et_1h,
        watermark=_wm(),
    )
    assert res_1h["status"].request_count == 100
    assert any("request_aggregates_1h_v2" in sql for sql, _ in calls)

    calls.clear()
    st_30m = datetime(2026, 11, 17, 15, 15, 0, tzinfo=UTC)
    et_30m = datetime(2026, 11, 17, 15, 45, 0, tzinfo=UTC)
    res_30m = aq.query_clickhouse_aggregates_batch(
        client,
        service_id="svc-1",
        domain="request",
        dimensions=["status", "url", "client_ip"],
        start=st_30m,
        end=et_30m,
        watermark=_wm(),
    )
    assert res_30m["status"].request_count == 20
    assert res_30m["url"].top_values == (("/products/1", 12),)
    assert res_30m["client_ip"].top_values == (("1.2.3.4", 8),)
    assert len(calls) == 2
    assert any("groupArraySorted" in sql and "url" in p.values() for sql, p in calls)


def test_near_unique_ja3_is_never_ranked_in_the_same_sort_as_the_small_fields() -> None:
    """A month of real browsers had 2.9 million JA3 values; sorted with 32 small fields they took 7 s of 8."""
    ranked: list[tuple[str, set[Any]]] = []

    class EmptyClient:
        enable_hourly_rollups = True

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            ranked.append((sql, set((params or {}).values())))
            return []

    aq.query_clickhouse_aggregates_batch(
        EmptyClient(),
        service_id="svc-1",
        domain="request",
        dimensions=["status", "country", "ja3"],
        start=datetime(2026, 11, 17, 10, tzinfo=UTC),
        end=datetime(2026, 11, 17, 16, tzinfo=UTC),
        watermark=_wm(),
    )
    for table in ("request_aggregates_1h_v2", "FROM request_aggregates "):
        together = [values for sql, values in ranked if table in sql and "PARTITION BY dimension" in sql]
        assert together and all("status" in values and "ja3" not in values for values in together)
        assert any(table in sql and "ja3" in values for sql, values in ranked)


def test_rows_that_mark_a_batchs_hours_come_from_fields_nobody_can_turn_off() -> None:
    optional = {field["id"] for field in LOG_FIELD_CATALOG if field.get("group")}
    assert optional and not optional & set(ROLLUP_HOUR_DIMENSIONS)


_HIDDEN = "batch_id IN (SELECT 'open')"


def _live_client(hidden: str | None) -> SimpleNamespace:
    return SimpleNamespace(
        _http=SimpleNamespace(_transport=object()),
        unpublished_batch_clause=lambda service_id, domain, param: hidden,
    )


def test_hourly_rollup_routes_clean_hours_to_v2_and_dirty_hours_to_source() -> None:
    sql = aq.hourly_rollup_sql(
        _live_client(_HIDDEN),
        "svc-1",
        select="value, sum(request_count) AS n",
        where="dimension='pop'",
        group_by="value",
    )
    assert sql.startswith("WITH _clean_pairs AS (")
    assert sql.count("request_aggregates_1h_v2_marker") == 1
    assert sql.count("request_aggregates_1h_v2_dirty") == 1
    sealed, live = sql.split(" UNION ALL ")
    assert "FROM request_aggregates_1h_v2 " in sealed
    assert "(bucket_start, generation) IN (SELECT bucket_start, max_generation FROM _clean_pairs)" in sealed
    assert "FROM request_aggregates " in live
    assert "toStartOfHour(bucket_start) NOT IN (SELECT bucket_start FROM _clean_pairs)" in live
    assert sealed.count("dimension='pop'") == live.count("dimension='pop'") == 1
    assert sealed.endswith("GROUP BY value") and live.endswith("GROUP BY value)")


@pytest.mark.parametrize("with_edge", [False, True])
def test_hourly_heavy_query_drops_inner_group_by_and_hoists_clean_pairs_cte(with_edge: bool) -> None:
    from backend.core.clickhouse import client as ch_client

    calls: list[tuple[str, dict[str, Any]]] = []
    heavy_dims = ("client_ip", "ttl", "age", "asn", "city", "url", "ua", "referer")

    class RecordingClient:
        enable_hourly_rollups = True

        def execute(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            calls.append((sql, dict(params)))
            if sql.startswith("WITH _clean_pairs AS ("):
                return [
                    {"dimension": dim, "value": f"v-{dim}", "aggregate_count": 10 + i, "total_count": 100 + i}
                    for i, dim in enumerate(heavy_dims)
                ]
            return [{"dimension": "status", "value": "200", "aggregate_count": 80, "total_count": 100}]

    start = datetime(2026, 11, 17, 10, 0, 0, tzinfo=UTC)
    end = datetime(2026, 11, 17, 16, 30 if with_edge else 0, 0, tzinfo=UTC)
    res = aq.query_clickhouse_aggregates_batch(
        RecordingClient(),
        service_id="svc-1",
        domain="request",
        dimensions=["status", *heavy_dims],
        start=start,
        end=end,
        watermark=_wm(),
    )

    assert len(calls) == 2
    heavy_calls = [(sql, params) for sql, params in calls if sql.startswith("WITH _clean_pairs AS (")]
    assert len(heavy_calls) == 1
    heavy_sql, heavy_params = heavy_calls[0]
    expected_branches = 1  # single consolidated scan across all heavy dims with bounded per-dim top-N
    expected_fences = expected_branches * (2 if with_edge else 1)

    assert heavy_sql.startswith("WITH _clean_pairs AS (")
    assert "_visible_batches" not in heavy_sql
    assert "ARRAY JOIN _top_items AS _top_item" in heavy_sql
    assert "groupArraySorted(10)((-item_count, value))" in heavy_sql
    assert heavy_sql.count("GROUP BY value") == 0
    assert heavy_sql.count("GROUP BY dimension, value") == 1
    assert heavy_sql.count("FROM request_aggregates_1h_v2 ") == expected_branches
    assert heavy_sql.count("request_aggregates_1h_v2_marker") == 1
    assert heavy_sql.count("request_aggregates_1h_v2_dirty") == 1
    assert heavy_sql.count("(bucket_start, generation) IN (SELECT bucket_start, max_generation FROM _clean_pairs)") == (
        expected_branches
    )
    assert heavy_sql.count("toStartOfHour(bucket_start) NOT IN (SELECT bucket_start FROM _clean_pairs)") == (
        expected_branches
    )
    assert heavy_sql.count("batch_id IN (SELECT batch_id FROM high_scale_batch_publications") == expected_fences
    assert heavy_sql.count("publication_state='visible' AND batch_id IN (") == (expected_branches if with_edge else 0)
    assert len(ch_client._PUB_FENCE_RE.findall(heavy_sql)) == expected_fences
    assert "sum(item_count) AS total_count" in heavy_sql
    assert {v for k, v in heavy_params.items() if k.startswith(("hdim_", "hgdim_"))} == set(heavy_dims)

    fake_ch = SimpleNamespace(
        _replicated_profile=lambda: False,
        _publication_table_replicated=lambda: False,
        _get_pending_batches=lambda _sid: ch_client.PendingBatchSnapshot(
            taken_at=datetime(2026, 11, 17, 16, 0, tzinfo=UTC),
            by_domain={"request_aggregate": ("11111111-1111-1111-1111-111111111111",)},
        ),
        _valid_pending_ids=ch_client.ClickHouseClient._valid_pending_ids.__get__(object(), ch_client.ClickHouseClient),
        _pending_delta_subquery=ch_client.ClickHouseClient._pending_delta_subquery,
    )
    rewritten = ch_client.ClickHouseClient.rewrite_publication_fence(
        fake_ch, heavy_sql, {"service_id": "svc-1"}, rewrite_cf=False
    )
    assert not ch_client._PUB_FENCE_RE.search(rewritten)
    assert (
        rewritten.count(
            "(batch_id NOT IN (toUUID('11111111-1111-1111-1111-111111111111')) "
            "AND batch_id NOT IN (SELECT toUUID(batch_id) FROM high_scale_batch_publications PREWHERE updated_at >= "
        )
        == expected_fences
    )

    assert res["status"].request_count == 100
    assert res["status"].top_values == (("200", 80),)
    for i, dim in enumerate(heavy_dims):
        assert res[dim].request_count == 100 + i
        assert res[dim].top_values == ((f"v-{dim}", 10 + i),)


def test_hourly_heavy_single_dim_hoists_clean_pairs_cte_without_extra_wrapper() -> None:
    from backend.core.clickhouse import client as ch_client

    calls: list[tuple[str, dict[str, Any]]] = []

    class RecordingClient:
        enable_hourly_rollups = True

        def execute(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            calls.append((sql, dict(params)))
            if "{hdim_0:String}" in sql:
                return [{"dimension": "url", "value": "/home", "aggregate_count": 15, "total_count": 50}]
            return [{"dimension": "status", "value": "200", "aggregate_count": 50, "total_count": 50}]

    start = datetime(2026, 11, 17, 10, 0, 0, tzinfo=UTC)
    end = datetime(2026, 11, 17, 16, 30, 0, tzinfo=UTC)
    res = aq.query_clickhouse_aggregates_batch(
        RecordingClient(),
        service_id="svc-1",
        domain="request",
        dimensions=["url", "status"],
        start=start,
        end=end,
        watermark=_wm(),
    )

    assert len(calls) == 2
    heavy_sql = next(sql for sql, _ in calls if "{hdim_0:String}" in sql)
    assert heavy_sql.startswith("WITH _clean_pairs AS (")
    assert "_visible_batches" not in heavy_sql
    assert (
        f") SELECT {{hdim_0:String}} AS dimension, value, sum({aq._REQUEST_AGG_WEIGHT}) AS aggregate_count" in heavy_sql
    )
    assert "FROM ((" not in heavy_sql
    assert heavy_sql.count("GROUP BY value") == 1
    assert heavy_sql.count("request_aggregates_1h_v2_marker") == 1
    assert heavy_sql.count("request_aggregates_1h_v2_dirty") == 1
    assert heavy_sql.count("batch_id IN (SELECT batch_id FROM high_scale_batch_publications") == 2
    assert len(ch_client._PUB_FENCE_RE.findall(heavy_sql)) == 2
    assert res["url"].request_count == 50
    assert res["url"].top_values == (("/home", 15),)


def test_hourly_rollup_v2_sql_materializes_clean_pairs_cte_once() -> None:
    sql = aq.hourly_rollup_v2_sql(select="value, sum(request_count) AS n", where="dimension='pop'", group_by="value")
    assert sql.startswith("WITH _clean_pairs AS (")
    assert "SELECT * FROM (" in sql
    assert sql.count("request_aggregates_1h_v2_marker") == 1
    assert sql.count("request_aggregates_1h_v2_dirty") == 1
    assert sql.count("GROUP BY value") == 2
    assert "high_scale_batch_publications" in sql


def test_hourly_heavy_isolates_client_ip_and_ja3_and_consolidates_remaining_dims() -> None:
    calls: list[tuple[str, dict[str, Any]]] = []
    heavy_dims = ("asn", "city", "digest", "client_ip", "ja3", "referer", "ua", "url")

    class RecordingClient:
        enable_hourly_rollups = True

        def execute(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            calls.append((sql, dict(params)))
            return [{"dimension": "asn", "value": "13335", "aggregate_count": 10, "total_count": 10}]

    aq.query_clickhouse_aggregates_batch(
        RecordingClient(),
        service_id="svc-1",
        domain="request",
        dimensions=list(heavy_dims),
        start=datetime(2026, 11, 17, 10, 0, 0, tzinfo=UTC),
        end=datetime(2026, 11, 17, 16, 0, 0, tzinfo=UTC),
        watermark=_wm(),
        limits={"asn": 64, "ua": 2001},
    )
    assert len(calls) == 1
    sql, params = calls[0]
    assert sql.count("FROM request_aggregates_1h_v2 ") == 1
    assert sql.count("GROUP BY dimension, value") == 1
    assert sql.count("GROUP BY value") == 0
    assert "groupArraySortedIf(64)((-item_count, value)," in sql
    assert "groupArraySortedIf(2001)((-item_count, value)," in sql
    assert "groupArraySortedIf(10)((-item_count, value)," in sql
    assert {v for k, v in params.items() if k.startswith("hgdim_")} == set(heavy_dims)


def test_dashboard_hourly_rollup_sites_prune_dirty_spans_and_do_not_fallback_on_timeout() -> None:
    from backend.core.clickhouse.constants import ClickHouseError
    from backend.high_scale import dashboard as hs_dashboard
    from backend.high_scale._common import pk_range_or_expr
    from backend.high_scale.ingest_controller import HighScaleService

    t0 = datetime(2026, 12, 27, 10, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 27, 13, 0, tzinfo=UTC)
    h10, h11, h12 = (int(t0.timestamp()) + i * 3600 for i in range(3))

    class _FakeRealClient:
        enable_hourly_rollups = True

        def __init__(self, *, fail_timeout: bool = False, all_clean: bool = False) -> None:
            self._http = SimpleNamespace(_transport=SimpleNamespace())
            self.calls: list[str] = []
            self._fail_timeout = fail_timeout
            self._all_clean = all_clean

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            del params
            self.calls.append(sql)
            if "AS hour_ts, max_generation" in sql:
                if self._all_clean:
                    return [
                        {"hour_ts": h10, "max_generation": 1},
                        {"hour_ts": h11, "max_generation": 1},
                        {"hour_ts": h12, "max_generation": 1},
                    ]
                return [{"hour_ts": h10, "max_generation": 1}, {"hour_ts": h12, "max_generation": 2}]
            if self._fail_timeout:
                raise ClickHouseError("timeout", query_id="q-to", ch_code=159)
            return [{"chart_bucket": t0.isoformat(), "value": 10, "num": 5, "den": 10}]

    svc = HighScaleService(service_id="svc-1", client=_FakeRealClient(), cursor_secret=b"s", request_watermark=_wm)
    hs_dashboard._time_series(svc, t0.isoformat(), t1.isoformat(), "1 hour")
    ts_sql = svc.client.calls[-1]
    assert "toStartOfHour(bucket_start) NOT IN" not in ts_sql
    assert pk_range_or_expr(((h11, h12),), column="bucket_start") in ts_sql

    svc_clean = HighScaleService(
        service_id="svc-1", client=_FakeRealClient(all_clean=True), cursor_secret=b"s", request_watermark=_wm
    )
    hs_dashboard._agg_chart_metric_time_series(svc_clean, t0.isoformat(), t1.isoformat(), "1 hour", "hit_rate")
    assert "FROM request_aggregates " not in svc_clean.client.calls[-1]

    svc_to = HighScaleService(
        service_id="svc-1", client=_FakeRealClient(fail_timeout=True), cursor_secret=b"s", request_watermark=_wm
    )
    with pytest.raises(ClickHouseError):
        hs_dashboard._time_series(svc_to, t0.isoformat(), t1.isoformat(), "1 hour")
    assert len(svc_to.client.calls) == 2
