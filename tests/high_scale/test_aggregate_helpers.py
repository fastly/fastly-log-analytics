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
    six_h = aq.can_use_hourly_rollup(client, "request", st, st + timedelta(hours=6))
    assert six_h == (
        datetime(2026, 11, 17, 11, 0, 0, tzinfo=UTC),
        datetime(2026, 11, 17, 16, 0, 0, tzinfo=UTC),
    )
    assert aq.can_use_hourly_rollup(client, "request", st.replace(second=1), et) is None
    assert aq.can_use_hourly_rollup(SimpleNamespace(enable_hourly_rollups=False), "request", st, et) is None


def test_batch_aggregates_splits_heavy_url_ua_dims_on_hourly_and_minute_paths() -> None:
    calls: list[tuple[str, dict]] = []

    class RecordingClient:
        enable_hourly_rollups = True

        def execute(self, sql: str, params: dict) -> list[dict]:
            calls.append((sql, dict(params)))
            if "request_aggregates_1h" in sql and "GROUP BY value" in sql:
                return [
                    {"dimension": "url", "value": "/products/1", "aggregate_count": 42, "total_count": 100},
                    {"dimension": "ua", "value": "Mozilla/5.0", "aggregate_count": 30, "total_count": 100},
                ]
            if "request_aggregates_1h" in sql:
                return [
                    {"dimension": "status", "value": "200", "aggregate_count": 80, "total_count": 100},
                ]
            if "GROUP BY value" in sql:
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
    assert any("request_aggregates_1h" in sql and "GROUP BY dimension, value" in sql for sql, _ in calls)
    assert any("request_aggregates_1h" in sql and "GROUP BY value" in sql and "url" in p.values() for sql, p in calls)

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
    assert res_1h["status"].request_count == 20
    assert res_1h["url"].top_values == (("/products/1", 12),)
    assert res_1h["client_ip"].top_values == (("1.2.3.4", 8),)
    assert len(calls) == 2
    assert any("GROUP BY value" in sql and "url" in p.values() for sql, p in calls)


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
    for table in ("request_aggregates_1h", "FROM request_aggregates "):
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


def test_hourly_rollup_filters_by_batch_only_in_hours_an_unpublished_batch_touches() -> None:
    sql = aq.hourly_rollup_sql(
        _live_client(_HIDDEN),
        "svc-1",
        select="value, sum(request_count) AS n",
        where="dimension='pop'",
        group_by="value",
    )
    settled, unsettled = sql.split(" UNION ALL ")
    open_hours = settled[settled.index("(SELECT groupUniqArray") : settled.index(", bucket_start) GROUP BY")]
    assert _HIDDEN in open_hours and "dimension IN ('cache', 'status')" in open_hours
    assert "batch_id" not in settled.replace(open_hours, "")
    assert unsettled.endswith(f"AND has({open_hours}, bucket_start) AND NOT ({_HIDDEN}) GROUP BY value")
    assert settled.count("dimension='pop'") == unsettled.count("dimension='pop'") == 1


# The last lists so many batches that repeating it per card would pass ClickHouse's query size limit.
@pytest.mark.parametrize(
    "client", [_live_client(None), SimpleNamespace(), object(), _live_client(f"batch_id IN ({'x' * 5000})")]
)
def test_hourly_rollup_filters_every_hour_when_unpublished_batches_are_unknown_or_many(client: object) -> None:
    sql = aq.hourly_rollup_sql(client, "svc-1", select="sum(request_count) AS n", where="dimension='pop'")
    assert "UNION ALL" not in sql
    assert "batch_id IN (SELECT batch_id FROM high_scale_batch_publications FINAL" in sql
