"""High-scale ClickHouse dimension aggregate queries."""

from __future__ import annotations

import concurrent.futures
import contextvars
import math
import re
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol

from backend.core.catalog import get_hs_dimension_sources, get_hs_extra_agg_dimensions, get_virtual_csv_columns
from backend.core.clickhouse import ClickHouseError
from backend.core.clickhouse.constants import (
    REQUEST_FACTS_V2_TABLE,
    request_aggregates_read_table,
    request_facts_read_table,
)
from backend.high_scale._common import (
    REQUEST_FACTS_V2_CLIENT_IP_SQL,
    clickhouse_string_literal,
    is_real_clickhouse_client,
    normalize_cache_bound,
    pk_range_or_expr,
    v2_typed_cf_string_expr,
    visible_publication_fence_sql,
    visible_rollup_publication_fence_sql,
)
from backend.repositories.utils.response_cache import (
    client_cache_token,
    coalesce,
    register_service_cache_invalidator,
)
from backend.utils.bounded_cache import BoundedTTLCache, CacheRegistry
from backend.utils.date_utils import ceil_utc_hour, floor_utc_hour

if TYPE_CHECKING:
    from backend.high_scale.archive import ServingWatermark


@dataclass(frozen=True)
class AggregateResponse:
    service_id: str
    domain: str
    request_count: int
    top_values: tuple[tuple[str, int], ...]
    coverage: float
    watermark: ServingWatermark
    freshness_lag_seconds: float
    exact: bool
    approximation_error: float | None
    counters: tuple[tuple[str, int], ...] = ()


@dataclass(frozen=True)
class AggregateRequest:
    service_id: str
    domain: str
    start: datetime | None = None
    end: datetime | None = None
    dimension: str | None = None

    def validate(self) -> None:
        if not self.service_id.strip():
            raise ValueError("service id is required")
        if self.domain not in {"request", "rum_vitals", "rum_errors", "cmcd"}:
            raise ValueError("unsupported aggregate domain")
        if (self.start is None) != (self.end is None):
            raise ValueError("aggregate range must include both start and end")
        if self.start is not None and self.end is not None and self.start > self.end:
            raise ValueError("aggregate range is inverted")


def _aggregate_response(
    *,
    service_id: str,
    domain: str,
    request_count: int,
    top_values: tuple[tuple[str, int], ...],
    watermark: ServingWatermark,
    now: datetime | None = None,
) -> AggregateResponse:
    observed = (now or datetime.now(UTC)).astimezone(UTC)
    freshness = max(0.0, (observed - watermark.coverage_end).total_seconds()) if watermark.coverage_end else 0.0
    return AggregateResponse(
        service_id=service_id,
        domain=domain,
        request_count=request_count,
        top_values=top_values,
        coverage=1.0 if top_values or watermark.coverage_end is not None else 0.0,
        watermark=watermark,
        freshness_lag_seconds=freshness,
        exact=True,
        approximation_error=None,
        counters=((f"{domain}_events", request_count),),
    )


class AggregateQueryClient(Protocol):
    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...


def _dimension_query_params(
    base_params: Mapping[str, Any],
    dimensions: tuple[str, ...],
    *,
    prefix: str = "dim",
) -> tuple[list[str], dict[str, Any]]:
    params = {key: value for key, value in base_params.items() if not key.startswith("dim_")}
    placeholders: list[str] = []
    for idx, dimension in enumerate(dimensions):
        key = f"{prefix}_{idx}"
        params[key] = dimension
        placeholders.append(f"{{{key}:String}}")
    return placeholders, params


_REQUEST_AGG_WEIGHT = "if(w_request_count > 0, w_request_count, toFloat64(request_count))"
_RUM_VITALS_AGG_WEIGHT = "if(w_event_count > 0, w_event_count, toFloat64(event_count))"
_RUM_ERROR_AGG_WEIGHT = "if(w_error_count > 0, w_error_count, toFloat64(error_count))"
_REQUEST_FACT_SAMPLE_PROB = "toFloat64OrNull(nullIf(custom_fields['sample_prob'], ''))"
_REQUEST_FACT_WEIGHT = (
    f"ifNull(if(isNotNull({_REQUEST_FACT_SAMPLE_PROB}) AND isFinite({_REQUEST_FACT_SAMPLE_PROB}) "
    f"AND {_REQUEST_FACT_SAMPLE_PROB} > 0 AND {_REQUEST_FACT_SAMPLE_PROB} <= 1, "
    f"1.0 / {_REQUEST_FACT_SAMPLE_PROB}, 1.0), 1.0)"
)
_V2_REQUEST_FACT_WEIGHT = (
    "ifNull(if(isNotNull(`_cf_sample_prob`) AND isFinite(`_cf_sample_prob`) "
    "AND `_cf_sample_prob` > 0 AND `_cf_sample_prob` <= 1, "
    "1.0 / `_cf_sample_prob`, 1.0), 1.0)"
)
_RUM_FACT_WEIGHT = (
    "ifNull(if(isFinite(sample_rate) AND sample_rate > 0 AND sample_rate <= 1, 1.0 / sample_rate, 1.0), 1.0)"
)

_DOMAIN_TABLES = {
    "request": ("request_aggregates", _REQUEST_AGG_WEIGHT),
    "rum_vitals": ("rum_vitals_aggregates", _RUM_VITALS_AGG_WEIGHT),
    "rum_errors": ("rum_error_aggregates", _RUM_ERROR_AGG_WEIGHT),
    "cmcd": ("cmcd_aggregates", "event_count"),
}


def _rounded_non_neg_int(value: Any) -> int:
    return max(0, int(round(float(value or 0))))


def _fact_weight_expr(domain: str, table: str) -> str:
    if domain == "request":
        return _V2_REQUEST_FACT_WEIGHT if table == REQUEST_FACTS_V2_TABLE else _REQUEST_FACT_WEIGHT
    if domain in {"rum_vitals", "rum_errors"}:
        return _RUM_FACT_WEIGHT
    return "toFloat64(1)"


def _domain_table(domain: str) -> tuple[str, str]:
    table, metric = _DOMAIN_TABLES[domain]
    if domain == "request":
        return request_aggregates_read_table(), metric
    return table, metric


_INTERNAL_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")
DEFAULT_AGGREGATE_DIMENSIONS = {
    "request": "url",
    "rum_vitals": "metric_name",
    "rum_errors": "error_message",
    "cmcd": "cmcd_session",
}
_FACT_TABLES = {
    "request": "request_facts",
    "rum_vitals": "rum_vitals_facts",
    "rum_errors": "rum_error_facts",
    "cmcd": "cmcd_projection_facts",
}
_REQUEST_CUSTOM_FIELD_DIMENSIONS = get_hs_extra_agg_dimensions()
_FACT_DIMENSION_EXPRESSIONS = {
    "request": {
        "url": "url",
        "country": "country",
        "client_ip": "client_ip",
        **{
            dim: f"custom_fields['{src}']"
            for dim, src in get_hs_dimension_sources().items()
            if dim not in ("url", "country", "client_ip")
        },
        **{dimension: f"custom_fields['{dimension}']" for dimension in _REQUEST_CUSTOM_FIELD_DIMENSIONS},
        **{vk: f"custom_fields['{src}']" for vk, src in get_virtual_csv_columns().items()},
        "cmcd_session": "cmcd['sid']",
    },
    "rum_vitals": {"metric_name": "metric_name"},
    "rum_errors": {"error_message": "error_message"},
    "cmcd": {"cmcd_session": "cmcd['sid']"},
}


def _is_partial_minute_window(start: datetime | None, end: datetime | None) -> bool:
    if start is None or end is None:
        return False
    return any(value.astimezone(UTC).second != 0 or value.astimezone(UTC).microsecond != 0 for value in (start, end))


def can_use_hourly_rollup(
    client: Any, domain: str, start: datetime | None, end: datetime | None
) -> tuple[datetime, datetime] | None:
    if domain != "request" or start is None or end is None:
        return None
    if _is_partial_minute_window(start, end):
        return None
    if not (getattr(client, "enable_hourly_rollups", False) or is_real_clickhouse_client(client)):
        return None
    start_utc = start.astimezone(UTC)
    end_utc = end.astimezone(UTC)
    h_start = ceil_utc_hour(start_utc)
    h_end = floor_utc_hour(end_utc)
    if h_start >= h_end:
        return None
    return h_start, h_end


def _hourly_edge_time_clause(start_utc: datetime, end_utc: datetime, h_start: datetime, h_end: datetime) -> str | None:
    parts: list[str] = []
    if start_utc < h_start:
        parts.append("(bucket_start >= {start:DateTime64(3)} AND bucket_start < {h_start:DateTime64(3)})")
    if h_end < end_utc:
        parts.append("(bucket_start >= {h_end:DateTime64(3)} AND bucket_start < {end:DateTime64(3)})")
    if not parts:
        return None
    return f"({' OR '.join(parts)})"


_ROLLUP_DOMAIN = "request_aggregate"
_HOURLY_ROLLUP_HOURS_SQL = "bucket_start >= {h_start:DateTime64(3)} AND bucket_start < {h_end:DateTime64(3)}"
_CLEAN_PAIRS_REF = "SELECT bucket_start, max_generation FROM _clean_pairs"
_MAX_PINNED_CLEAN_HOURS = 2500
_MAX_PINNED_DIRTY_SPANS = 64
_MAX_INLINE_CLEAN_PAIRS_GENS = 32
_MAX_INLINE_CLEAN_PAIRS = 48
# Keep >= 100.0 so ClickHouse matches the filtered proj_client_ip_ge_100 projection on request_aggregates_1h_v2.
_CLIENT_IP_PIGEONHOLE_SEED = 100.0
_CLIENT_IP_PIGEONHOLE_DIRTY_SEED = 100.0
_CLIENT_IP_PIGEONHOLE_MAX_DIRTY_HOURS = 2
_CLIENT_IP_PIGEONHOLE_MAX_CANDIDATES = 2000
_CLIENT_IP_PIGEONHOLE_CHUNK_SIZE = 500


_PLAN_UNSET: Any = object()
_agg_hourly_plan_cache: BoundedTTLCache[tuple[Any, ...], Any] = BoundedTTLCache(
    maxsize=256, ttl_seconds=30.0, name="high_scale.aggregate_query.hourly_plan"
)
CacheRegistry.register("high_scale.aggregate_query.hourly_plan", _agg_hourly_plan_cache)


def _invalidate_agg_hourly_plan_cache(service_id: str) -> int:
    if not service_id:
        cleared = len(_agg_hourly_plan_cache)
        _agg_hourly_plan_cache.clear()
        return cleared
    plan_keys = [k for k in _agg_hourly_plan_cache.keys() if k[0] == service_id]
    for pk in plan_keys:
        _agg_hourly_plan_cache.pop(pk, None)
    return len(plan_keys)


register_service_cache_invalidator(_invalidate_agg_hourly_plan_cache, on_ingest=True)


@dataclass(frozen=True)
class _HourlyRollupPlan:
    clean_pairs: tuple[tuple[int, int], ...]
    dirty_spans: tuple[tuple[int, int], ...]


def _is_clickhouse_timeout(exc: BaseException) -> bool:
    return getattr(exc, "reason", None) == "timeout" or getattr(exc, "ch_code", None) == 159


def _hourly_rollup_clean_pairs_sql() -> str:
    return (
        "SELECT m.bucket_start, m.max_generation FROM ("
        "SELECT bucket_start, max(generation) AS max_generation, argMax(built_at, generation) AS built_at "
        "FROM request_aggregates_1h_v2_marker WHERE service_id={service_id:String} AND "
        f"{_HOURLY_ROLLUP_HOURS_SQL} GROUP BY bucket_start) AS m "
        "LEFT JOIN (SELECT bucket_start, max(dirty_at) AS dirty_at "
        "FROM request_aggregates_1h_v2_dirty WHERE service_id={service_id:String} AND "
        f"{_HOURLY_ROLLUP_HOURS_SQL} GROUP BY bucket_start) AS d ON m.bucket_start = d.bucket_start "
        "WHERE ifNull(d.dirty_at, 0) < m.built_at"
    )


def _pinned_clean_pairs_sql(clean_pairs: tuple[tuple[int, int], ...]) -> str:
    tuples_sql = ", ".join(f"({hour_ts}, {gen})" for hour_ts, gen in clean_pairs)
    return (
        "SELECT toDateTime(tupleElement(p, 1), 'UTC') AS bucket_start, "
        "toUInt64(tupleElement(p, 2)) AS max_generation "
        f"FROM (SELECT arrayJoin([{tuples_sql}]) AS p)"
    )


def _pinned_clean_pairs_predicate_sql(clean_pairs: tuple[tuple[int, int], ...]) -> str | None:
    if not clean_pairs:
        return None
    gen_by_hour: dict[int, int] = {}
    for hour_ts, gen in clean_pairs:
        prev = gen_by_hour.get(hour_ts)
        gen_by_hour[hour_ts] = gen if prev is None else max(prev, gen)
    ranges: list[tuple[int, int, int]] = []
    for hour_ts, gen in sorted(gen_by_hour.items()):
        if ranges and ranges[-1][2] == gen and hour_ts == ranges[-1][1]:
            ranges[-1] = (ranges[-1][0], hour_ts + 3600, gen)
        else:
            ranges.append((hour_ts, hour_ts + 3600, gen))
    if len(ranges) > _MAX_INLINE_CLEAN_PAIRS:
        return None
    if len({gen for _, _, gen in ranges}) > _MAX_INLINE_CLEAN_PAIRS_GENS:
        return None
    clauses: list[str] = []
    for lo, hi, gen in ranges:
        if hi - lo == 3600:
            hour_pred = f"bucket_start = toDateTime({lo}, 'UTC')"
        else:
            hour_pred = (
                f"bucket_start >= toDateTime({lo}, 'UTC') AND bucket_start < toDateTime({hi}, 'UTC') "
                "AND toStartOfHour(bucket_start) = bucket_start"
            )
        clauses.append(f"{hour_pred} AND generation = toUInt64({gen})")
    if len(clauses) == 1:
        return clauses[0]
    return "(" + " OR ".join(f"({clause})" for clause in clauses) + ")"


def _hourly_rollup_plan_cte(plan: _HourlyRollupPlan | None) -> str:
    if plan is not None:
        if not plan.clean_pairs or _pinned_clean_pairs_predicate_sql(plan.clean_pairs) is not None:
            return ""
        return f"WITH _clean_pairs AS ({_pinned_clean_pairs_sql(plan.clean_pairs)}) "
    return f"WITH _clean_pairs AS ({_hourly_rollup_clean_pairs_sql()}) "


def _resolve_hourly_rollup_plan(
    client: Any,
    service_id: str,
    h_start: datetime,
    h_end: datetime,
    *,
    query_tag: str | None = None,
) -> _HourlyRollupPlan | None:
    """Snapshot clean sealed hours and merge complement dirty/unbuilt spans for PK pruning."""
    if not is_real_clickhouse_client(client):
        return None
    h_s = h_start.astimezone(UTC)
    h_e = h_end.astimezone(UTC)
    if h_s >= h_e or any(dt.minute or dt.second or dt.microsecond for dt in (h_s, h_e)):
        return None
    cache_key = (
        service_id,
        client_cache_token(client),
        request_aggregates_read_table(),
        normalize_cache_bound(h_s),
        normalize_cache_bound(h_e),
    )
    cached = _agg_hourly_plan_cache.get(cache_key)
    if isinstance(cached, _HourlyRollupPlan):
        return cached
    start_sec = int(h_s.timestamp())
    end_sec = int(h_e.timestamp())

    def _fetch() -> _HourlyRollupPlan | None:
        inner = _agg_hourly_plan_cache.get(cache_key)
        if isinstance(inner, _HourlyRollupPlan):
            return inner
        sql = (
            "SELECT toUInt64(toUnixTimestamp(bucket_start)) AS hour_ts, max_generation "
            f"FROM ({_hourly_rollup_clean_pairs_sql()}) ORDER BY hour_ts"
        )
        if query_tag:
            sql = f"/* {query_tag} */ {sql}"
        try:
            rows = client.execute(
                sql,
                {"service_id": service_id, "h_start": h_s, "h_end": h_e},
            )
        except ClickHouseError as exc:
            if _is_clickhouse_timeout(exc):
                raise
            return None
        clean_by_hour: dict[int, int] = {}
        for row in rows or ():
            if not isinstance(row, Mapping):
                return None
            try:
                raw_ts = row.get("hour_ts")
                raw_gen = row.get("max_generation")
                if raw_ts is None or raw_gen is None:
                    return None
                h_ts = int(raw_ts)
                gen = int(raw_gen)
            except (TypeError, ValueError):
                return None
            if gen <= 0:
                continue
            if h_ts < start_sec or h_ts >= end_sec or h_ts % 3600 != 0:
                return None
            clean_by_hour[h_ts] = max(clean_by_hour.get(h_ts, 0), gen)
        clean_pairs = tuple(sorted(clean_by_hour.items()))
        spans: list[tuple[int, int]] = []
        cursor = start_sec
        for hour_ts, _ in clean_pairs:
            if cursor < hour_ts:
                spans.append((cursor, hour_ts))
            cursor = hour_ts + 3600
        if cursor < end_sec:
            spans.append((cursor, end_sec))
        if len(clean_pairs) > _MAX_PINNED_CLEAN_HOURS or len(spans) > _MAX_PINNED_DIRTY_SPANS:
            return None
        plan = _HourlyRollupPlan(clean_pairs=clean_pairs, dirty_spans=tuple(spans))
        _agg_hourly_plan_cache[cache_key] = plan
        return plan

    fetched, _ = coalesce(f"hs_agg_hourly:{cache_key}", _fetch)
    return fetched if isinstance(fetched, _HourlyRollupPlan) else None


def hourly_rollup_params(h_start: datetime, h_end: datetime) -> dict[str, Any]:
    return {"h_start": h_start, "h_end": h_end, "rollup_domain": _ROLLUP_DOMAIN}


def _hourly_rollup_v2_sql(
    *,
    select: str,
    where: str,
    group_by: str = "",
    clean_pairs_sql: str | None = None,
    clean_hours_sql: str | None = None,
    plan: _HourlyRollupPlan | None = None,
) -> str:
    grouping = f" GROUP BY {group_by}" if group_by else ""
    if plan is not None:
        branches: list[str] = []
        if plan.clean_pairs:
            pairs_subquery = clean_pairs_sql if clean_pairs_sql is not None else _CLEAN_PAIRS_REF
            direct_pred = (
                _pinned_clean_pairs_predicate_sql(plan.clean_pairs) if pairs_subquery == _CLEAN_PAIRS_REF else None
            )
            pairs_pred = direct_pred if direct_pred is not None else f"(bucket_start, generation) IN ({pairs_subquery})"
            branches.append(
                f"SELECT {select} FROM request_aggregates_1h_v2 "
                f"WHERE service_id={{service_id:String}} AND {where} AND {_HOURLY_ROLLUP_HOURS_SQL} "
                f"AND {pairs_pred}{grouping}"
            )
        if plan.dirty_spans:
            fence = visible_rollup_publication_fence_sql(_ROLLUP_DOMAIN)
            time_pred = (
                pk_range_or_expr(plan.dirty_spans, column="bucket_start")
                if plan.clean_pairs
                else _HOURLY_ROLLUP_HOURS_SQL
            )
            branches.append(
                f"SELECT {select} FROM ("
                "SELECT service_id, toStartOfHour(bucket_start) AS bucket_start, dimension, value, request_count, w_request_count "
                f"FROM {request_aggregates_read_table()} "
                f"WHERE service_id={{service_id:String}} AND {where} AND {time_pred} AND {fence}){grouping}"
            )
        union_sql = " UNION ALL ".join(branches)
        if clean_pairs_sql is None and clean_hours_sql is None and plan.clean_pairs:
            return f"{_hourly_rollup_plan_cte(plan)}SELECT * FROM ({union_sql})"
        return union_sql
    wrap_cte = clean_pairs_sql is None and clean_hours_sql is None
    if wrap_cte:
        clean_pairs = _CLEAN_PAIRS_REF
        clean_hours = "SELECT bucket_start FROM _clean_pairs"
    else:
        clean_pairs = clean_pairs_sql if clean_pairs_sql is not None else _hourly_rollup_clean_pairs_sql()
        clean_hours = clean_hours_sql if clean_hours_sql is not None else f"SELECT bucket_start FROM ({clean_pairs})"
    fence = visible_rollup_publication_fence_sql(_ROLLUP_DOMAIN)
    sealed = (
        f"SELECT {select} FROM request_aggregates_1h_v2 "
        f"WHERE service_id={{service_id:String}} AND {where} AND {_HOURLY_ROLLUP_HOURS_SQL} "
        f"AND (bucket_start, generation) IN ({clean_pairs}){grouping}"
    )
    live = (
        f"SELECT {select} FROM ("
        "SELECT service_id, toStartOfHour(bucket_start) AS bucket_start, dimension, value, request_count, w_request_count "
        f"FROM {request_aggregates_read_table()} "
        f"WHERE service_id={{service_id:String}} AND {where} AND {_HOURLY_ROLLUP_HOURS_SQL} "
        f"AND toStartOfHour(bucket_start) NOT IN ({clean_hours}) AND {fence}){grouping}"
    )
    union_sql = f"{sealed} UNION ALL {live}"
    if wrap_cte:
        return f"WITH _clean_pairs AS ({_hourly_rollup_clean_pairs_sql()}) SELECT * FROM ({union_sql})"
    return union_sql


def hourly_rollup_v2_sql(*, select: str, where: str, group_by: str = "") -> str:
    """Published rows combining sealed ``request_aggregates_1h_v2`` hours with live ``request_aggregates`` hours.

    Clean sealed hours carry no ``batch_id`` and no duplicate projection. Any hour without a marker or with
    ``dirty_at >= built_at`` falls back to ``request_aggregates`` (floored to UTC hour) under the publication fence.
    """
    return _hourly_rollup_v2_sql(select=select, where=where, group_by=group_by)


def hourly_rollup_sql(client: Any, service_id: str, *, select: str, where: str, group_by: str = "") -> str:
    """Published hourly rollup rows from ``request_aggregates_1h_v2``, falling back to live ``request_aggregates``."""
    del client, service_id
    return hourly_rollup_v2_sql(select=select, where=where, group_by=group_by)


# Ranked one by one: sorting all their values together with the small fields' makes every card wait.
# Browsers randomize ja3 per connection, so it has nearly as many values as there are requests.
_HEAVY_REQUEST_DIMENSIONS = frozenset(
    {"client_ip", "ttl", "age", "asn", "city", "url", "ua", "referer", "digest", "ja3"}
)

_CONN_SMALL = "('2', '3', '4', '5', '2-5', '2\u20135')"
_CONN_MEDIUM = (
    "('6', '7', '8', '9', '10', '11', '12', '13', '14', '15', '16', '17', '18', '19', '20', '6-20', '6\u201320')"
)
_CONN_SENTINEL = "('', '0', '-', '?', 'null', 'NULL', 'none', 'None', 'N/A', 'n/a', 'unknown', 'Unknown', '(none)')"
_CONN_REQUESTS_BUCKET_SQL = (
    "CASE "
    "WHEN value IN ('1', '21+') THEN value "
    f"WHEN value IN {_CONN_SMALL} THEN '2\u20135' "
    f"WHEN value IN {_CONN_MEDIUM} THEN '6\u201320' "
    f"WHEN value NOT IN {_CONN_SENTINEL} AND value NOT LIKE '-%' THEN '21+' "
    "ELSE '' "
    "END"
)


def _bucketed_dim_value_sql(dim_expr: str = "dimension") -> str:
    """Bucket ``conn_requests`` integers in ANSI SQL before ``GROUP BY``/``LIMIT`` so ``21+`` keeps tail counts."""
    return f"CASE WHEN {dim_expr} = 'conn_requests' THEN ({_CONN_REQUESTS_BUCKET_SQL}) ELSE value END"


def _dim_subset_value_sql(dims_subset: tuple[str, ...] | list[str]) -> str:
    if "conn_requests" not in dims_subset:
        return "value"
    return _CONN_REQUESTS_BUCKET_SQL if len(dims_subset) == 1 else _bucketed_dim_value_sql()


def _require_window_bounds(start: datetime | None, end: datetime | None) -> tuple[datetime, datetime]:
    if start is None or end is None:
        raise ValueError("aggregate fact query requires both range bounds")
    return start, end


def _fact_dimension_expressions(domain: str, *, table: str | None = None) -> dict[str, str]:
    target = request_facts_read_table() if domain == "request" and table is None else table
    if domain != "request" or target != REQUEST_FACTS_V2_TABLE:
        return _FACT_DIMENSION_EXPRESSIONS[domain]
    return {
        "url": "url",
        "country": "country",
        "client_ip": REQUEST_FACTS_V2_CLIENT_IP_SQL,
        **{
            dim: v2_typed_cf_string_expr(src) or f"custom_fields['{src}']"
            for dim, src in get_hs_dimension_sources().items()
            if dim not in ("url", "country", "client_ip")
        },
        **{
            dimension: v2_typed_cf_string_expr(dimension) or f"custom_fields['{dimension}']"
            for dimension in _REQUEST_CUSTOM_FIELD_DIMENSIONS
        },
        **{
            vk: v2_typed_cf_string_expr(src) or f"custom_fields['{src}']"
            for vk, src in get_virtual_csv_columns().items()
        },
        "cmcd_session": "cmcd['sid']",
    }


def _query_fact_aggregates(
    client: AggregateQueryClient,
    *,
    service_id: str,
    domain: str,
    dimensions: list[str],
    start: datetime,
    end: datetime,
    limit: int = 10,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    table = request_facts_read_table() if domain == "request" else _FACT_TABLES[domain]
    expressions = _fact_dimension_expressions(domain, table=table)
    if any(dimension not in expressions for dimension in dimensions):
        raise ValueError("aggregate dimension cannot be read exactly from event-time facts")
    dimension_values: list[str] = []
    params: dict[str, Any] = {"service_id": service_id, "start": start.astimezone(UTC), "end": end.astimezone(UTC)}
    for idx, dimension in enumerate(dimensions):
        key = f"fact_dimension_{idx}"
        dimension_values.append(f"tuple({{{key}:String}}, toString({expressions[dimension]}))")
        params[key] = dimension
    end_operator = "<" if domain == "request" else "<="
    clauses = [
        "service_id={service_id:String}",
        "event_timestamp >= {start:DateTime64(3)}",
        f"event_timestamp {end_operator} {{end:DateTime64(3)}}",
        visible_publication_fence_sql(domain, table=table),
    ]
    weight_expr = _fact_weight_expr(domain, table)
    fact_values = (
        "SELECT tupleElement(dimension_value, 1) AS dimension, "
        f"tupleElement(dimension_value, 2) AS value, {weight_expr} AS _w "
        f"FROM {table} ARRAY JOIN [{', '.join(dimension_values)}] AS dimension_value "
        f"WHERE {' AND '.join(clauses)}"
    )
    totals = client.execute(f"SELECT dimension, sum(_w) AS total_count FROM ({fact_values}) GROUP BY dimension", params)
    fact_val_sql = _dim_subset_value_sql(dimensions)
    rows = client.execute(
        f"SELECT dimension, {fact_val_sql} AS value, sum(_w) AS aggregate_count FROM ({fact_values}) "
        "GROUP BY dimension, value "
        "ORDER BY dimension ASC, aggregate_count DESC, value ASC "
        f"LIMIT {max(1, int(limit))} BY dimension",
        params,
    )
    return totals, rows


def _intersect_spans_with_hours(
    spans: tuple[tuple[int, int], ...],
    hours: set[int],
) -> tuple[tuple[int, int], ...]:
    if not spans or not hours:
        return ()
    sorted_spans = sorted(spans)
    out: list[tuple[int, int]] = []
    for h_ts in sorted(hours):
        h_end = h_ts + 3600
        for s_lo, s_hi in sorted_spans:
            lo = max(s_lo, h_ts)
            hi = min(s_hi, h_end)
            if lo < hi:
                if out and out[-1][1] >= lo:
                    out[-1] = (out[-1][0], max(out[-1][1], hi))
                else:
                    out.append((lo, hi))
    return tuple(out)


def _subtract_spans(
    spans: tuple[tuple[int, int], ...],
    subtract: tuple[tuple[int, int], ...],
) -> tuple[tuple[int, int], ...]:
    if not subtract:
        return spans
    out: list[tuple[int, int]] = []
    for s_lo, s_hi in sorted(spans):
        cur = s_lo
        for k_lo, k_hi in subtract:
            if k_hi <= cur:
                continue
            if k_lo >= s_hi:
                break
            if cur < k_lo:
                out.append((cur, k_lo))
            cur = max(cur, k_hi)
            if cur >= s_hi:
                break
        if cur < s_hi:
            out.append((cur, s_hi))
    return tuple(out)


def _query_client_ip_pigeonhole(
    client: AggregateQueryClient,
    *,
    table: str,
    plan: _HourlyRollupPlan,
    cte_prefix: str,
    tot_union: str,
    edge_clause: str | None,
    fence: str,
    h_params: dict[str, Any],
    row_limit: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]] | None:
    """Exact 2-pass pigeonhole Top-N for ``client_ip`` over a pinned hourly rollup plan.

    Returns ``None`` whenever any exactness or bounding precondition fails so the caller falls back
    to the full exact hourly scan.
    """
    if not plan.clean_pairs:
        return None
    dirty_hours = sum((end_ts - start_ts + 3599) // 3600 for start_ts, end_ts in plan.dirty_spans)
    effective_dirty_spans = plan.dirty_spans
    excluded_dirty_spans: tuple[tuple[int, int], ...] = ()
    effective_tot_union = tot_union
    if dirty_hours > _CLIENT_IP_PIGEONHOLE_MAX_DIRTY_HOURS:
        plan_dirty_sql = pk_range_or_expr(plan.dirty_spans, column="bucket_start")
        probe_sql = (
            "SELECT toUInt64(toUnixTimestamp(h)) AS hour_ts FROM ("
            f"SELECT DISTINCT toStartOfHour(bucket_start) AS h FROM {table} "
            f"WHERE service_id={{service_id:String}} AND dimension={{dimension:String}} "
            f"AND {plan_dirty_sql} AND {fence} "
            f"LIMIT {_CLIENT_IP_PIGEONHOLE_MAX_DIRTY_HOURS + 1}"
            ")"
        )
        try:
            probe_rows = list(client.execute(probe_sql, h_params))
        except ClickHouseError as exc:
            if _is_clickhouse_timeout(exc):
                raise
            return None
        if len(probe_rows) > _CLIENT_IP_PIGEONHOLE_MAX_DIRTY_HOURS:
            return None
        populated_hours: set[int] = set()
        for row in probe_rows:
            raw_h = row.get("hour_ts") if isinstance(row, Mapping) else None
            if raw_h is None or isinstance(raw_h, bool):
                return None
            try:
                h_ts = int(raw_h)
            except (TypeError, ValueError):
                return None
            if h_ts < 0 or h_ts % 3600 != 0 or not _intersect_spans_with_hours(plan.dirty_spans, {h_ts}):
                return None
            populated_hours.add(h_ts)
        effective_dirty_spans = _intersect_spans_with_hours(plan.dirty_spans, populated_hours)
        excluded_dirty_spans = _subtract_spans(plan.dirty_spans, effective_dirty_spans)
        effective_plan = _HourlyRollupPlan(clean_pairs=plan.clean_pairs, dirty_spans=effective_dirty_spans)
        effective_tot_union = _hourly_rollup_v2_sql(
            select=f"sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt",
            where="dimension={dimension:String}",
            plan=effective_plan,
            clean_pairs_sql=_CLEAN_PAIRS_REF if effective_plan.clean_pairs else None,
        )
        if edge_clause is not None:
            effective_tot_union += (
                f" UNION ALL SELECT sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt FROM {table} "
                f"WHERE service_id={{service_id:String}} AND dimension={{dimension:String}} "
                f"AND {edge_clause} AND {fence}"
            )

    n_clean = len(plan.clean_pairs)
    seed = float(_CLIENT_IP_PIGEONHOLE_SEED)
    dirty_seed = float(_CLIENT_IP_PIGEONHOLE_DIRTY_SEED)
    dirty_time_parts: list[str] = []
    if effective_dirty_spans:
        dirty_time_parts.append(pk_range_or_expr(effective_dirty_spans, column="bucket_start"))
    if edge_clause is not None:
        dirty_time_parts.append(edge_clause)
    has_dirty = bool(dirty_time_parts)
    dirty_time_sql = (
        f"({' OR '.join(dirty_time_parts)})"
        if len(dirty_time_parts) > 1
        else (dirty_time_parts[0] if dirty_time_parts else "")
    )
    has_excluded = bool(excluded_dirty_spans)
    excluded_dirty_sql = pk_range_or_expr(excluded_dirty_spans, column="bucket_start") if has_excluded else ""

    direct_pred = _pinned_clean_pairs_predicate_sql(plan.clean_pairs)
    pairs_pred = direct_pred if direct_pred is not None else f"(bucket_start, generation) IN ({_CLEAN_PAIRS_REF})"
    tot_sql = f"{cte_prefix}SELECT sum(agg_cnt) AS total_count FROM ({effective_tot_union})"
    pass1_clean_sql = (
        f"{cte_prefix}SELECT value, sum({_REQUEST_AGG_WEIGHT}) AS observed_w, count() AS seen_clean_rows "
        "FROM request_aggregates_1h_v2 "
        f"WHERE service_id={{service_id:String}} AND dimension={{dimension:String}} AND {_HOURLY_ROLLUP_HOURS_SQL} "
        f"AND {pairs_pred} "
        f"AND {_REQUEST_AGG_WEIGHT} >= {{ph_seed:Float64}} "
        "GROUP BY value"
    )
    pass1_clean_params = {**h_params, "ph_seed": seed}
    pass1_dirty_sql = (
        f"SELECT value, sum({_REQUEST_AGG_WEIGHT}) AS dirty_w FROM {table} "
        f"WHERE service_id={{service_id:String}} AND dimension={{dimension:String}} "
        f"AND {dirty_time_sql} AND {fence} "
        "GROUP BY value HAVING dirty_w >= {ph_dirty_seed:Float64}"
    )
    pass1_dirty_params = {**h_params, "ph_dirty_seed": dirty_seed}
    # Re-check excluded dirty spans in parallel with Pass 1 so a late batch published after the probe fails closed.
    excluded_sql = (
        f"SELECT 1 AS has_row FROM {table} "
        f"WHERE service_id={{service_id:String}} AND dimension={{dimension:String}} "
        f"AND {excluded_dirty_sql} AND {fence} "
        "LIMIT 1"
    )

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=2 + int(has_dirty) + int(has_excluded)) as pool:
            tot_fut = pool.submit(contextvars.copy_context().run, client.execute, tot_sql, h_params)
            clean_fut = pool.submit(contextvars.copy_context().run, client.execute, pass1_clean_sql, pass1_clean_params)
            dirty_fut = (
                pool.submit(contextvars.copy_context().run, client.execute, pass1_dirty_sql, pass1_dirty_params)
                if has_dirty
                else None
            )
            excluded_fut = (
                pool.submit(contextvars.copy_context().run, client.execute, excluded_sql, h_params)
                if has_excluded
                else None
            )
            totals = list(tot_fut.result())
            pass1_clean_rows = list(clean_fut.result())
            pass1_dirty_rows = list(dirty_fut.result()) if dirty_fut is not None else []
            excluded_rows = list(excluded_fut.result()) if excluded_fut is not None else []
    except ClickHouseError as exc:
        if _is_clickhouse_timeout(exc):
            raise
        return None
    if excluded_rows:
        return None

    pass1_by_val: dict[str, tuple[float, int]] = {}
    for row in pass1_clean_rows:
        val = str(row["value"])
        obs = float(row.get("observed_w") or 0.0)
        seen_cnt = int(row.get("seen_clean_rows") or 0)
        if val in pass1_by_val or not math.isfinite(obs) or obs < 0 or seen_cnt < 0 or seen_cnt > n_clean:
            return None
        pass1_by_val[val] = (obs, seen_cnt)

    dirty_by_val: dict[str, float] = {}
    for row in pass1_dirty_rows:
        val = str(row["value"])
        dw = float(row.get("dirty_w") or 0.0)
        if val in dirty_by_val or not math.isfinite(dw) or dw < 0:
            return None
        dirty_by_val[val] = dw

    seen_values = set(pass1_by_val) | set(dirty_by_val)
    if len(seen_values) < row_limit:
        return None
    lbs = sorted(
        (pass1_by_val.get(v, (0.0, 0))[0] + dirty_by_val.get(v, 0.0) for v in seen_values),
        reverse=True,
    )
    threshold = lbs[row_limit - 1]
    dirty_bound = dirty_seed if has_dirty else 0.0
    tol = max(1e-6, 1e-9 * max(abs(threshold), 1.0))
    if seed * n_clean + dirty_bound >= threshold - tol:
        return None

    candidates: list[str] = []
    for v in seen_values:
        obs, seen_cnt = pass1_by_val.get(v, (0.0, 0))
        dw_opt = dirty_by_val.get(v)
        dirty_rem = 0.0 if (not has_dirty or dw_opt is not None) else dirty_bound
        if obs + (dw_opt or 0.0) + dirty_rem + seed * (n_clean - seen_cnt) >= threshold - tol:
            candidates.append(v)
    if len(candidates) < row_limit or len(candidates) > _CLIENT_IP_PIGEONHOLE_MAX_CANDIDATES:
        return None
    if any("\x00" in v or "\n" in v or "\r" in v for v in candidates):
        return None

    need_clean = [v for v in candidates if pass1_by_val.get(v, (0.0, 0))[1] < n_clean]
    need_dirty = [v for v in candidates if has_dirty and v not in dirty_by_val]
    clean_exact: dict[str, float] = {
        v: pass1_by_val[v][0] for v in candidates if pass1_by_val.get(v, (0.0, 0))[1] == n_clean
    }
    dirty_exact: dict[str, float] = {v: dirty_by_val[v] for v in candidates if v in dirty_by_val}

    def _fetch_clean() -> dict[str, float] | None:
        fetched: dict[str, float] = {}
        for i in range(0, len(need_clean), _CLIENT_IP_PIGEONHOLE_CHUNK_SIZE):
            literals = ", ".join(
                clickhouse_string_literal(v) for v in need_clean[i : i + _CLIENT_IP_PIGEONHOLE_CHUNK_SIZE]
            )
            sql = (
                f"{cte_prefix}SELECT value, sum({_REQUEST_AGG_WEIGHT}) AS clean_w "
                "FROM request_aggregates_1h_v2 "
                f"WHERE service_id={{service_id:String}} AND dimension={{dimension:String}} AND {_HOURLY_ROLLUP_HOURS_SQL} "
                f"AND {pairs_pred} "
                f"AND value IN ({literals}) GROUP BY value"
            )
            for row in client.execute(sql, h_params):
                cw = float(row.get("clean_w") or 0.0)
                if not math.isfinite(cw) or cw < 0:
                    return None
                val = str(row["value"])
                fetched[val] = fetched.get(val, 0.0) + cw
        return fetched

    def _fetch_dirty() -> dict[str, float] | None:
        fetched: dict[str, float] = {}
        for i in range(0, len(need_dirty), _CLIENT_IP_PIGEONHOLE_CHUNK_SIZE):
            literals = ", ".join(
                clickhouse_string_literal(v) for v in need_dirty[i : i + _CLIENT_IP_PIGEONHOLE_CHUNK_SIZE]
            )
            sql = (
                f"SELECT value, sum({_REQUEST_AGG_WEIGHT}) AS dirty_w FROM {table} "
                f"WHERE service_id={{service_id:String}} AND dimension={{dimension:String}} "
                f"AND {dirty_time_sql} AND {fence} "
                f"AND value IN ({literals}) GROUP BY value"
            )
            for row in client.execute(sql, h_params):
                dw = float(row.get("dirty_w") or 0.0)
                if not math.isfinite(dw) or dw < 0:
                    return None
                val = str(row["value"])
                fetched[val] = fetched.get(val, 0.0) + dw
        return fetched

    try:
        if need_clean and need_dirty:
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                c_fut = pool.submit(contextvars.copy_context().run, _fetch_clean)
                d_fut = pool.submit(contextvars.copy_context().run, _fetch_dirty)
                c_res, d_res = c_fut.result(), d_fut.result()
        else:
            c_res = _fetch_clean() if need_clean else {}
            d_res = _fetch_dirty() if need_dirty else {}
    except ClickHouseError as exc:
        if _is_clickhouse_timeout(exc):
            raise
        return None
    if c_res is None or d_res is None:
        return None
    clean_exact.update(c_res)
    dirty_exact.update(d_res)

    ranked = sorted(
        ((clean_exact.get(v, 0.0) + dirty_exact.get(v, 0.0), v) for v in candidates),
        key=lambda item: (-item[0], item[1]),
    )
    rows = [{"value": val, "aggregate_count": total} for total, val in ranked[:row_limit]]
    return totals, rows


def query_clickhouse_aggregate(
    client: AggregateQueryClient,
    request: AggregateRequest,
    *,
    watermark: ServingWatermark,
    now: datetime | None = None,
    limit: int = 10,
    hourly_plan: _HourlyRollupPlan | None = _PLAN_UNSET,
) -> AggregateResponse:
    """Read visible aggregate rows while preserving the aggregate contract."""
    request.validate()
    watermark.validate()
    if watermark.service_id != request.service_id or watermark.domain != request.domain:
        raise ValueError("watermark does not belong to this service and domain")
    table, metric = _domain_table(request.domain)
    dimension = request.dimension or DEFAULT_AGGREGATE_DIMENSIONS[request.domain]
    if not dimension or _INTERNAL_IDENTIFIER.fullmatch(dimension) is None:
        raise ValueError("aggregate dimension must be an internal identifier")
    clauses = [
        "service_id={service_id:String}",
        "dimension={dimension:String}",
        visible_publication_fence_sql(f"{request.domain}_aggregate"),
    ]
    params: dict[str, Any] = {"service_id": request.service_id, "dimension": dimension}
    partial_minute_window = _is_partial_minute_window(request.start, request.end)
    if partial_minute_window:
        if dimension not in _FACT_DIMENSION_EXPRESSIONS[request.domain]:
            raise ValueError("aggregate dimension cannot be read exactly from event-time facts")
    elif request.start is not None and request.end is not None:
        start = request.start.astimezone(UTC)
        end = request.end.astimezone(UTC)
        end_operator = "<" if request.domain == "request" else "<="
        clauses.extend(["bucket_start >= {start:DateTime64(3)}", f"bucket_start {end_operator} {{end:DateTime64(3)}}"])
        params.update({"start": start, "end": end})
    row_limit = max(1, int(limit))
    single_val_sql = _CONN_REQUESTS_BUCKET_SQL if dimension == "conn_requests" else "value"
    try:
        if partial_minute_window:
            start, end = _require_window_bounds(request.start, request.end)
            totals, rows = _query_fact_aggregates(
                client,
                service_id=request.service_id,
                domain=request.domain,
                dimensions=[dimension],
                start=start,
                end=end,
                limit=row_limit,
            )
        else:
            hourly_bounds = can_use_hourly_rollup(client, request.domain, request.start, request.end)
            totals = []
            rows = []
            if hourly_bounds is not None and request.start is not None and request.end is not None:
                h_start, h_end = hourly_bounds
                start_utc = request.start.astimezone(UTC)
                end_utc = request.end.astimezone(UTC)
                h_params = {**params, **hourly_rollup_params(h_start, h_end)}
                edge_clause = _hourly_edge_time_clause(start_utc, end_utc, h_start, h_end)
                fence = visible_publication_fence_sql("request_aggregate")
                plan = (
                    _resolve_hourly_rollup_plan(client, request.service_id, h_start, h_end)
                    if hourly_plan is _PLAN_UNSET
                    else hourly_plan
                )
                cte_prefix = _hourly_rollup_plan_cte(plan) if plan is not None else ""
                if plan is not None:
                    pair_ref = _CLEAN_PAIRS_REF if plan.clean_pairs else None
                    tot_union = _hourly_rollup_v2_sql(
                        select=f"sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt",
                        where="dimension={dimension:String}",
                        plan=plan,
                        clean_pairs_sql=pair_ref,
                    )
                    top_union = _hourly_rollup_v2_sql(
                        select=f"{single_val_sql} AS value, sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt",
                        where="dimension={dimension:String}",
                        group_by="value",
                        plan=plan,
                        clean_pairs_sql=pair_ref,
                    )
                else:
                    tot_union = hourly_rollup_sql(
                        client,
                        request.service_id,
                        select=f"sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt",
                        where="dimension={dimension:String}",
                    )
                    top_union = hourly_rollup_sql(
                        client,
                        request.service_id,
                        select=f"{single_val_sql} AS value, sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt",
                        where="dimension={dimension:String}",
                        group_by="value",
                    )
                if edge_clause is not None:
                    tot_union += (
                        f" UNION ALL SELECT sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt FROM {table} "
                        f"WHERE service_id={{service_id:String}} AND dimension={{dimension:String}} AND {edge_clause} AND {fence}"
                    )
                    top_union += (
                        f" UNION ALL SELECT {single_val_sql} AS value, sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt FROM {table} "
                        f"WHERE service_id={{service_id:String}} AND dimension={{dimension:String}} AND {edge_clause} AND {fence} "
                        "GROUP BY value"
                    )
                try:
                    pigeonhole_res = (
                        _query_client_ip_pigeonhole(
                            client,
                            table=table,
                            plan=plan,
                            cte_prefix=cte_prefix,
                            tot_union=tot_union,
                            edge_clause=edge_clause,
                            fence=fence,
                            h_params=h_params,
                            row_limit=row_limit,
                        )
                        if dimension == "client_ip" and plan is not None and plan.clean_pairs
                        else None
                    )
                    if pigeonhole_res is not None:
                        totals, rows = pigeonhole_res
                    else:
                        totals = client.execute(
                            f"{cte_prefix}SELECT sum(agg_cnt) AS total_count FROM ({tot_union})", h_params
                        )
                        rows = client.execute(
                            f"{cte_prefix}SELECT value, sum(agg_cnt) AS aggregate_count FROM ({top_union}) "
                            f"GROUP BY value ORDER BY aggregate_count DESC, value ASC LIMIT {row_limit}",
                            h_params,
                        )
                except ClickHouseError as exc:
                    if _is_clickhouse_timeout(exc):
                        raise
                    totals = []
                    rows = []
            if not totals and not rows:
                totals = client.execute(
                    f"SELECT sum({metric}) AS total_count FROM {table} WHERE {' AND '.join(clauses)}", params
                )
                rows = client.execute(
                    f"SELECT {single_val_sql} AS value, sum({metric}) AS aggregate_count "
                    f"FROM {table} WHERE {' AND '.join(clauses)} "
                    f"GROUP BY value ORDER BY aggregate_count DESC, value ASC LIMIT {row_limit}",
                    params,
                )
    except ClickHouseError as e:
        raise ValueError(f"ClickHouse server query failed (S3/FOS access credentials may be expired): {e}")
    values = tuple((str(row["value"]), _rounded_non_neg_int(row["aggregate_count"])) for row in rows)
    total_row = totals[0] if totals else {}
    request_count = _rounded_non_neg_int(total_row.get("total_count"))
    return _aggregate_response(
        service_id=request.service_id,
        domain=request.domain,
        request_count=request_count,
        top_values=values,
        watermark=watermark,
        now=now,
    )


def query_clickhouse_aggregates_batch(
    client: AggregateQueryClient,
    *,
    service_id: str,
    domain: str,
    dimensions: list[str] | tuple[str, ...],
    start: datetime | None,
    end: datetime | None,
    watermark: ServingWatermark,
    now: datetime | None = None,
    limits: Mapping[str, int] | None = None,
    hourly_plan: _HourlyRollupPlan | None = _PLAN_UNSET,
) -> dict[str, AggregateResponse]:
    """Read visible aggregate rows for multiple dimensions in batched ClickHouse queries."""
    unique_dims = list(dict.fromkeys(dimensions))
    if not unique_dims:
        return {}
    dim_limits = dict(limits or {})

    def _dim_limit(dim: str) -> int:
        return max(1, int(dim_limits.get(dim, 10)))

    if len(unique_dims) == 1:
        dim = unique_dims[0]
        return {
            dim: query_clickhouse_aggregate(
                client,
                AggregateRequest(service_id=service_id, domain=domain, start=start, end=end, dimension=dim),
                watermark=watermark,
                now=now,
                limit=_dim_limit(dim),
            )
        }
    watermark.validate()
    if watermark.service_id != service_id or watermark.domain != domain:
        raise ValueError("watermark does not belong to this service and domain")
    if domain not in _DOMAIN_TABLES:
        raise ValueError(f"unsupported aggregate domain: {domain}")
    table, metric = _domain_table(domain)
    partial_minute_window = _is_partial_minute_window(start, end)
    dim_placeholders: list[str] = []
    params: dict[str, Any] = {"service_id": service_id}
    for idx, dim in enumerate(unique_dims):
        if not dim or _INTERNAL_IDENTIFIER.fullmatch(dim) is None:
            raise ValueError("aggregate dimension must be an internal identifier")
        key = f"dim_{idx}"
        dim_placeholders.append(f"{{{key}:String}}")
        params[key] = dim
    if partial_minute_window:
        start, end = _require_window_bounds(start, end)
        max_limit = max(_dim_limit(dim) for dim in unique_dims)
        try:
            totals_rows, top_rows = _query_fact_aggregates(
                client,
                service_id=service_id,
                domain=domain,
                dimensions=unique_dims,
                start=start,
                end=end,
                limit=max_limit,
            )
        except ClickHouseError as e:
            raise ValueError(f"ClickHouse server query failed (S3/FOS access credentials may be expired): {e}")
        fact_totals_by_dim = {
            str(row.get("dimension") or ""): _rounded_non_neg_int(row.get("total_count")) for row in totals_rows
        }
        fact_tops_by_dim: dict[str, list[tuple[str, int]]] = {dimension: [] for dimension in unique_dims}
        for row in top_rows:
            dimension = str(row.get("dimension") or "")
            if dimension in fact_tops_by_dim and len(fact_tops_by_dim[dimension]) < _dim_limit(dimension):
                fact_tops_by_dim[dimension].append((str(row["value"]), _rounded_non_neg_int(row["aggregate_count"])))
        return {
            dimension: _aggregate_response(
                service_id=service_id,
                domain=domain,
                request_count=fact_totals_by_dim.get(dimension, 0),
                top_values=tuple(fact_tops_by_dim.get(dimension, ())),
                watermark=watermark,
                now=now,
            )
            for dimension in unique_dims
        }
    clauses = [
        "service_id={service_id:String}",
        f"dimension IN ({', '.join(dim_placeholders)})",
        visible_publication_fence_sql(f"{domain}_aggregate"),
    ]
    if start is not None and end is not None:
        start_utc = start.astimezone(UTC)
        end_utc = end.astimezone(UTC)
        end_operator = "<" if domain == "request" else "<="
        clauses.extend(["bucket_start >= {start:DateTime64(3)}", f"bucket_start {end_operator} {{end:DateTime64(3)}}"])
        params.update({"start": start_utc, "end": end_utc})

    def _per_dim_limit_expr(dims_subset: tuple[str, ...], sub_params: dict[str, Any]) -> tuple[int | None, str | None]:
        subset_limits = {_dim_limit(d) for d in dims_subset}
        if len(subset_limits) == 1:
            return next(iter(subset_limits)), None
        default_limit = 10
        clauses_when: list[str] = []
        for idx, d in enumerate(dims_subset):
            lim = _dim_limit(d)
            if lim != default_limit:
                k = f"cl_d_{idx}"
                sub_params[k] = d
                clauses_when.append(f"WHEN {{{k}:String}} THEN {lim}")
        return None, f"CASE dimension {' '.join(clauses_when)} ELSE {default_limit} END"

    def _build_minute_grouped_top_query(
        dims_subset: tuple[str, ...],
        *,
        param_prefix: str,
        val_sql: str,
    ) -> tuple[str, dict[str, Any]]:
        _, sub_params = _dimension_query_params(params, ())
        non_dim_clauses = [c for c in clauses if not c.startswith("dimension IN (")]
        dim_placeholders: list[str] = []
        placeholders_by_limit: dict[int, list[str]] = {}
        for idx, dim in enumerate(dims_subset):
            k = f"{param_prefix}_{idx}"
            sub_params[k] = dim
            ph = f"{{{k}:String}}"
            dim_placeholders.append(ph)
            placeholders_by_limit.setdefault(_dim_limit(dim), []).append(ph)
        dim_in = f"dimension IN ({', '.join(dim_placeholders)})"
        where_sql = " AND ".join([*non_dim_clauses, dim_in])
        if len(placeholders_by_limit) == 1:
            only_limit = next(iter(placeholders_by_limit))
            top_items_expr = f"groupArraySorted({only_limit})((-item_count, value))"
        else:
            parts: list[str] = []
            for lim, phs in placeholders_by_limit.items():
                cond = f"dimension={phs[0]}" if len(phs) == 1 else f"dimension IN ({', '.join(phs)})"
                parts.append(f"groupArraySortedIf({lim})((-item_count, value), {cond})")
            top_items_expr = f"arrayConcat({', '.join(parts)})"
        sql = (
            "SELECT dimension, tupleElement(_top_item, 2) AS value, "
            "if(tupleElement(_top_item, 1) = 0, 0.0, -toFloat64(tupleElement(_top_item, 1))) AS aggregate_count, "
            "dim_total FROM ("
            f"SELECT dimension, sum(item_count) AS dim_total, {top_items_expr} AS _top_items FROM ("
            f"SELECT dimension, {val_sql} AS value, sum({metric}) AS item_count "
            f"FROM {table} WHERE {where_sql} "
            "GROUP BY dimension, value"
            ") GROUP BY dimension"
            ") ARRAY JOIN _top_items AS _top_item "
            "ORDER BY dimension ASC, aggregate_count DESC, value ASC"
        )
        return sql, sub_params

    def _build_minute_top_query(dims_subset: tuple[str, ...]) -> tuple[str, dict[str, Any]]:
        sub_placeholders, sub_params = _dimension_query_params(params, dims_subset)
        sub_clauses = [
            f"dimension IN ({', '.join(sub_placeholders)})" if c.startswith("dimension IN (") else c for c in clauses
        ]
        val_sql = _dim_subset_value_sql(dims_subset)
        uniform_limit, _ = _per_dim_limit_expr(dims_subset, sub_params)
        if uniform_limit is not None:
            sql = (
                f"SELECT dimension, {val_sql} AS value, sum({metric}) AS aggregate_count, "
                f"sum(sum({metric})) OVER (PARTITION BY dimension) AS dim_total "
                f"FROM {table} WHERE {' AND '.join(sub_clauses)} "
                "GROUP BY dimension, value "
                "ORDER BY dimension ASC, aggregate_count DESC, value ASC "
                f"LIMIT {uniform_limit} BY dimension"
            )
            return sql, sub_params
        return _build_minute_grouped_top_query(dims_subset, param_prefix="dim", val_sql=val_sql)

    def _build_minute_heavy_query(dims_subset: tuple[str, ...]) -> tuple[str, dict[str, Any]]:
        _, sub_params = _dimension_query_params(params, ())
        non_dim_clauses = [c for c in clauses if not c.startswith("dimension IN (")]
        if len(dims_subset) == 1:
            dim = dims_subset[0]
            sub_params["mdim_0"] = dim
            # ClickHouse otherwise resolves dimension to the constant SELECT alias.
            where_sql = " AND ".join([*non_dim_clauses, "src.dimension={mdim_0:String}"])
            return (
                f"SELECT {{mdim_0:String}} AS dimension, value, sum({metric}) AS aggregate_count, "
                f"sum(sum({metric})) OVER () AS dim_total "
                f"FROM {table} AS src WHERE {where_sql} "
                f"GROUP BY value ORDER BY aggregate_count DESC, value ASC LIMIT {_dim_limit(dim)}",
                sub_params,
            )
        return _build_minute_grouped_top_query(dims_subset, param_prefix="mdim", val_sql="value")

    try:
        totals_sql = (
            f"SELECT dimension, sum({metric}) AS total_count "
            f"FROM {table} WHERE {' AND '.join(clauses)} "
            "GROUP BY dimension"
        )
        top_sql, top_params = _build_minute_top_query(tuple(unique_dims))
        if hasattr(client, "responses"):
            totals_rows = client.execute(totals_sql, params)
            if totals_rows and "dimension" not in totals_rows[0]:
                return {
                    dim: query_clickhouse_aggregate(
                        client,
                        AggregateRequest(service_id=service_id, domain=domain, start=start, end=end, dimension=dim),
                        watermark=watermark,
                        now=now,
                        limit=_dim_limit(dim),
                    )
                    for dim in unique_dims
                }
            top_rows = client.execute(top_sql, top_params)
        else:
            from backend.utils.telemetry.metrics import get_queries

            get_queries()
            hourly_bounds = can_use_hourly_rollup(client, domain, start, end)
            totals_rows = []
            top_rows = []
            if hourly_bounds is not None and start is not None and end is not None:
                h_start, h_end = hourly_bounds
                start_utc = start.astimezone(UTC)
                end_utc = end.astimezone(UTC)
                h_params = {**params, **hourly_rollup_params(h_start, h_end)}
                edge_clause = _hourly_edge_time_clause(start_utc, end_utc, h_start, h_end)
                fence = visible_publication_fence_sql("request_aggregate")
                plan = (
                    _resolve_hourly_rollup_plan(client, service_id, h_start, h_end)
                    if hourly_plan is _PLAN_UNSET
                    else hourly_plan
                )

                def _build_hourly_fast_query(dims_subset: tuple[str, ...]) -> tuple[str, dict[str, Any]]:
                    sub_placeholders, sub_params = _dimension_query_params(h_params, dims_subset)
                    dim_in = f"dimension IN ({', '.join(sub_placeholders)})"
                    fast_val_sql = _dim_subset_value_sql(dims_subset)
                    cte_prefix = _hourly_rollup_plan_cte(plan) if plan is not None else ""
                    if plan is not None:
                        union_sql = _hourly_rollup_v2_sql(
                            select=f"dimension, {fast_val_sql} AS value, sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt",
                            where=dim_in,
                            group_by="dimension, value",
                            plan=plan,
                            clean_pairs_sql=_CLEAN_PAIRS_REF if plan.clean_pairs else None,
                        )
                    else:
                        union_sql = hourly_rollup_sql(
                            client,
                            service_id,
                            select=f"dimension, {fast_val_sql} AS value, sum({_REQUEST_AGG_WEIGHT}) AS agg_cnt",
                            where=dim_in,
                            group_by="dimension, value",
                        )
                    if edge_clause is not None:
                        union_sql += (
                            f" UNION ALL SELECT dimension, {fast_val_sql} AS value, {_REQUEST_AGG_WEIGHT} AS agg_cnt FROM {table} "
                            f"WHERE service_id={{service_id:String}} AND {dim_in} AND {edge_clause} AND {fence}"
                        )
                    uniform_limit, multi_limit_expr = _per_dim_limit_expr(dims_subset, sub_params)
                    if uniform_limit is not None:
                        sql = (
                            f"{cte_prefix}SELECT dimension, value, sum(agg_cnt) AS aggregate_count, "
                            "sum(sum(agg_cnt)) OVER (PARTITION BY dimension) AS total_count "
                            f"FROM ({union_sql}) "
                            "GROUP BY dimension, value "
                            "ORDER BY dimension ASC, aggregate_count DESC, value ASC "
                            f"LIMIT {uniform_limit} BY dimension"
                        )
                        return sql, sub_params
                    sql = (
                        f"{cte_prefix}SELECT dimension, value, aggregate_count, total_count FROM ("
                        "SELECT dimension, value, sum(agg_cnt) AS aggregate_count, "
                        "sum(sum(agg_cnt)) OVER (PARTITION BY dimension) AS total_count, "
                        "row_number() OVER (PARTITION BY dimension ORDER BY sum(agg_cnt) DESC, value ASC) AS _rn "
                        f"FROM ({union_sql}) "
                        "GROUP BY dimension, value"
                        f") WHERE _rn <= {multi_limit_expr} "
                        "ORDER BY dimension ASC, aggregate_count DESC, value ASC"
                    )
                    return sql, sub_params

                def _build_hourly_heavy_query(dims_subset: tuple[str, ...]) -> tuple[str, dict[str, Any]]:
                    _, sub_params = _dimension_query_params(h_params, ())
                    pair_ref = _CLEAN_PAIRS_REF if (plan is None or plan.clean_pairs) else None
                    hours_ref = "SELECT bucket_start FROM _clean_pairs" if plan is None else None
                    cte_prefix = _hourly_rollup_plan_cte(plan)
                    if len(dims_subset) == 1:
                        dim = dims_subset[0]
                        sub_params["hdim_0"] = dim
                        u_sql = _hourly_rollup_v2_sql(
                            select="value, request_count, w_request_count",
                            where="dimension={hdim_0:String}",
                            group_by="",
                            clean_pairs_sql=pair_ref,
                            clean_hours_sql=hours_ref,
                            plan=plan,
                        )
                        if edge_clause is not None:
                            u_sql += (
                                f" UNION ALL SELECT value, request_count, w_request_count FROM {table} "
                                f"WHERE service_id={{service_id:String}} AND dimension={{hdim_0:String}} AND {edge_clause} AND {fence}"
                            )
                        return (
                            f"{cte_prefix}SELECT {{hdim_0:String}} AS dimension, value, sum({_REQUEST_AGG_WEIGHT}) AS aggregate_count, "
                            f"sum(sum({_REQUEST_AGG_WEIGHT})) OVER () AS total_count "
                            f"FROM ({u_sql}) GROUP BY value ORDER BY aggregate_count DESC, value ASC LIMIT {_dim_limit(dim)}",
                            sub_params,
                        )
                    dim_placeholders: list[str] = []
                    placeholders_by_limit: dict[int, list[str]] = {}
                    for idx, dim in enumerate(dims_subset):
                        k = f"hgdim_{idx}"
                        sub_params[k] = dim
                        ph = f"{{{k}:String}}"
                        dim_placeholders.append(ph)
                        placeholders_by_limit.setdefault(_dim_limit(dim), []).append(ph)
                    dim_in = f"dimension IN ({', '.join(dim_placeholders)})"
                    u_sql = _hourly_rollup_v2_sql(
                        select="dimension, value, request_count, w_request_count",
                        where=dim_in,
                        group_by="",
                        clean_pairs_sql=pair_ref,
                        clean_hours_sql=hours_ref,
                        plan=plan,
                    )
                    if edge_clause is not None:
                        u_sql += (
                            f" UNION ALL SELECT dimension, value, request_count, w_request_count FROM {table} "
                            f"WHERE service_id={{service_id:String}} AND {dim_in} AND {edge_clause} AND {fence}"
                        )
                    if len(placeholders_by_limit) == 1:
                        only_limit = next(iter(placeholders_by_limit))
                        top_items_expr = f"groupArraySorted({only_limit})((-item_count, value))"
                    else:
                        parts: list[str] = []
                        for lim, phs in placeholders_by_limit.items():
                            cond = f"dimension={phs[0]}" if len(phs) == 1 else f"dimension IN ({', '.join(phs)})"
                            parts.append(f"groupArraySortedIf({lim})((-item_count, value), {cond})")
                        top_items_expr = f"arrayConcat({', '.join(parts)})"
                    sql = (
                        f"{cte_prefix}SELECT dimension, tupleElement(_top_item, 2) AS value, "
                        "if(tupleElement(_top_item, 1) = 0, 0.0, -tupleElement(_top_item, 1)) AS aggregate_count, "
                        "total_count FROM ("
                        f"SELECT dimension, sum(item_count) AS total_count, {top_items_expr} AS _top_items FROM ("
                        f"SELECT dimension, value, sum({_REQUEST_AGG_WEIGHT}) AS item_count "
                        f"FROM ({u_sql}) GROUP BY dimension, value"
                        ") GROUP BY dimension"
                        ") ARRAY JOIN _top_items AS _top_item "
                        "ORDER BY dimension ASC, aggregate_count DESC, value ASC"
                    )
                    return sql, sub_params

                heavy_dims = tuple(d for d in unique_dims if d in _HEAVY_REQUEST_DIMENSIONS)
                fast_dims = tuple(d for d in unique_dims if d not in _HEAVY_REQUEST_DIMENSIONS)
                try:
                    fast_res: list[dict[str, Any]] = []
                    heavy_res: list[dict[str, Any]] = []
                    if fast_dims and heavy_dims:
                        h_fast_sql, h_fast_params = _build_hourly_fast_query(fast_dims)
                        h_heavy_sql, h_heavy_params = _build_hourly_heavy_query(heavy_dims)
                        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                            fast_fut = pool.submit(
                                contextvars.copy_context().run, client.execute, h_fast_sql, h_fast_params
                            )
                            heavy_fut = pool.submit(
                                contextvars.copy_context().run, client.execute, h_heavy_sql, h_heavy_params
                            )
                            fast_res = list(fast_fut.result())
                            heavy_res = list(heavy_fut.result())
                    elif heavy_dims:
                        h_heavy_sql, h_heavy_params = _build_hourly_heavy_query(heavy_dims)
                        heavy_res = list(client.execute(h_heavy_sql, h_heavy_params))
                    else:
                        h_fast_sql, h_fast_params = _build_hourly_fast_query(fast_dims)
                        fast_res = list(client.execute(h_fast_sql, h_fast_params))

                    top_rows = fast_res + heavy_res
                    dim_sums: dict[str, float] = {}
                    for r in fast_res:
                        d = str(r.get("dimension") or "")
                        if d:
                            dim_sums[d] = dim_sums.get(d, 0.0) + float(r.get("aggregate_count") or 0)
                    seen_tot_dims: set[str] = set()
                    totals_rows = []
                    for r in fast_res:
                        d = str(r.get("dimension") or "")
                        if d and d not in seen_tot_dims:
                            seen_tot_dims.add(d)
                            tot_val = (
                                float(r["total_count"]) if r.get("total_count") is not None else dim_sums.get(d, 0.0)
                            )
                            totals_rows.append({"dimension": d, "total_count": tot_val})
                    heavy_tot_by_dim: dict[str, float] = {}
                    for r in heavy_res:
                        d = str(r.get("dimension") or "")
                        if d and d not in heavy_tot_by_dim and r.get("total_count") is not None:
                            heavy_tot_by_dim[d] = float(r["total_count"])
                    for d, total in heavy_tot_by_dim.items():
                        totals_rows.append({"dimension": d, "total_count": total})
                except ClickHouseError as exc:
                    if _is_clickhouse_timeout(exc):
                        raise
                    totals_rows = []
                    top_rows = []
            if not totals_rows and not top_rows:
                min_heavy_dims = (
                    tuple(d for d in unique_dims if d in _HEAVY_REQUEST_DIMENSIONS) if domain == "request" else ()
                )
                min_fast_dims = tuple(d for d in unique_dims if d not in min_heavy_dims)
                if min_fast_dims and min_heavy_dims:
                    fast_sql, fast_params = _build_minute_top_query(min_fast_dims)
                    heavy_sql, heavy_params = _build_minute_heavy_query(min_heavy_dims)
                    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                        fast_fut = pool.submit(contextvars.copy_context().run, client.execute, fast_sql, fast_params)
                        heavy_fut = pool.submit(contextvars.copy_context().run, client.execute, heavy_sql, heavy_params)
                        top_rows = list(fast_fut.result()) + list(heavy_fut.result())
                elif len(min_heavy_dims) > 1:
                    heavy_sql, heavy_params = _build_minute_heavy_query(min_heavy_dims)
                    top_rows = list(client.execute(heavy_sql, heavy_params))
                else:
                    top_rows = list(client.execute(top_sql, top_params))
                if top_rows and all(r.get("dim_total") is not None for r in top_rows if "dimension" in r):
                    seen_min_dims: set[str] = set()
                    totals_rows = []
                    for r in top_rows:
                        d = str(r.get("dimension") or "")
                        if d and d not in seen_min_dims:
                            seen_min_dims.add(d)
                            totals_rows.append({"dimension": d, "total_count": float(r["dim_total"])})
                elif top_rows:
                    totals_rows = client.execute(totals_sql, params)
                else:
                    totals_rows = [{"dimension": d, "total_count": 0} for d in unique_dims]
            if totals_rows and "dimension" not in totals_rows[0]:
                return {
                    dim: query_clickhouse_aggregate(
                        client,
                        AggregateRequest(service_id=service_id, domain=domain, start=start, end=end, dimension=dim),
                        watermark=watermark,
                        now=now,
                        limit=_dim_limit(dim),
                    )
                    for dim in unique_dims
                }
        if top_rows and "dimension" not in top_rows[0]:
            return {
                dim: query_clickhouse_aggregate(
                    client,
                    AggregateRequest(service_id=service_id, domain=domain, start=start, end=end, dimension=dim),
                    watermark=watermark,
                    now=now,
                    limit=_dim_limit(dim),
                )
                for dim in unique_dims
            }
    except ClickHouseError as e:
        raise ValueError(f"ClickHouse server query failed (S3/FOS access credentials may be expired): {e}")
    totals_by_dim: dict[str, int] = {}
    for row in totals_rows:
        d = str(row.get("dimension") or "")
        totals_by_dim[d] = _rounded_non_neg_int(row.get("total_count"))
    tops_by_dim: dict[str, list[tuple[str, int]]] = {d: [] for d in unique_dims}
    for row in top_rows:
        d = str(row.get("dimension") or "")
        if d in tops_by_dim and len(tops_by_dim[d]) < _dim_limit(d):
            tops_by_dim[d].append((str(row["value"]), _rounded_non_neg_int(row["aggregate_count"])))
    out: dict[str, AggregateResponse] = {}
    for dim in unique_dims:
        values = tuple(tops_by_dim.get(dim, ()))
        req_count = totals_by_dim.get(dim, 0)
        out[dim] = _aggregate_response(
            service_id=service_id,
            domain=domain,
            request_count=req_count,
            top_values=values,
            watermark=watermark,
            now=now,
        )
    return out


if (_hs_pkg := sys.modules.get("backend.high_scale")) is not None:
    setattr(_hs_pkg, "aggregate_query", sys.modules[__name__])
