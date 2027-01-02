"""High-scale network health, transport quality, POP health, shielding analysis, and minute projections."""

from __future__ import annotations

import bisect
import contextvars
import math
import os
import sys
import threading
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from dataclasses import field as _dc_field
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import TYPE_CHECKING, Any, Literal

from backend.core.cache_state import ch_outcome_in, ch_ratio_predicates, ratio_value
from backend.core.cache_state import classify as _classify_cache_state
from backend.core.clickhouse.constants import (
    REQUEST_FACTS_V2_TABLE,
    request_aggregates_read_table,
    request_facts_read_table,
)
from backend.core.request_telemetry import HighScaleSections
from backend.high_scale._common import (
    HIST_BOUNDS_SQL,
    clickhouse_string_literal,
    is_real_clickhouse_client,
    normalize_cache_bound,
    parse_time_window,
    pk_range_or_expr,
    resolve_asn_display_labels,
    visible_publication_fence_sql,
)
from backend.high_scale._common import bucket as _bucket
from backend.high_scale._common import (
    build_clickhouse_filters as _build_clickhouse_filters,
)
from backend.high_scale._common import (
    f64_key_to_val_expr as _f64_key_to_val_expr,
)
from backend.high_scale._common import (
    f64_order_key_expr as _f64_order_key_expr,
)
from backend.high_scale._common import (
    finite_float as _finite_float,
)
from backend.high_scale._common import (
    percentiles as _percentiles,
)
from backend.high_scale._common import (
    range_value as _range_value,
)
from backend.high_scale._common import (
    text as _text,
)
from backend.high_scale.capture import capture_mask, captured_sources
from backend.high_scale.network_hourly_rollup import (
    NETWORK_HOURLY_V1_DIRTY_TABLE,
    NETWORK_HOURLY_V1_MARKER_TABLE,
    NETWORK_HOURLY_V1_TABLE,
)
from backend.high_scale.origin import (
    _gated_col_expr,
    _gated_sk_wf_expr,
    _sample_weight_expr,
    _sk_slot_expr,
    _sk_slot_keys_to_f64_keys_expr,
    _sk_slot_to_mid_expr,
    _weighted_sketch,
)
from backend.high_scale.sampling import canonical_sample_prob
from backend.repositories.utils.response_cache import (
    ResponseMemo,
    cache_result,
    client_cache_token,
    coalesce,
    digest_cache_key,
    register_service_cache_invalidator,
    serialize_filters_for_key,
    service_digest_key,
)
from backend.utils.bounded_cache import BoundedTTLCache, CacheRegistry
from backend.utils.date_utils import ceil_utc_hour, ensure_utc, floor_utc_hour
from backend.utils.date_utils import to_utc_epoch_s as _to_utc_epoch_s

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService

_network_memo = ResponseMemo(ttl=60.0, maxsize=128, prewarmer=False, invalidate_on_ingest=False)
CacheRegistry.register("high_scale.network", _network_memo.cache)
_v2_fanout_sem = threading.Semaphore(3)

_network_model_cache: BoundedTTLCache = BoundedTTLCache(maxsize=128, ttl_seconds=60.0)
CacheRegistry.register("high_scale.network.models", _network_model_cache)
_network_json_cache: BoundedTTLCache = BoundedTTLCache(maxsize=128, ttl_seconds=60.0)
CacheRegistry.register("high_scale.network.json", _network_json_cache)
_pop_rollup_cache: BoundedTTLCache = BoundedTTLCache(maxsize=128, ttl_seconds=60.0)
CacheRegistry.register("high_scale.network.pop_rollup", _pop_rollup_cache)
_pop_fact_cache: BoundedTTLCache = BoundedTTLCache(maxsize=128, ttl_seconds=60.0)
CacheRegistry.register("high_scale.network.pop_fact", _pop_fact_cache)
_SHIELD_ACTIVE_CACHE: BoundedTTLCache = BoundedTTLCache(maxsize=128, ttl_seconds=600)
CacheRegistry.register("high_scale.network._SHIELD_ACTIVE_CACHE", _SHIELD_ACTIVE_CACHE)
_window_rows_cache: BoundedTTLCache = BoundedTTLCache(maxsize=256, ttl_seconds=30.0)
CacheRegistry.register("high_scale.network.window_rows", _window_rows_cache)
_bucket_rows_cache: BoundedTTLCache = BoundedTTLCache(maxsize=256, ttl_seconds=30.0)
CacheRegistry.register("high_scale.network.bucket_rows", _bucket_rows_cache)
_WINDOW_ROWS_MISS: object = object()
_NET_UNSET: Any = object()
_network_v2_cov_cache: BoundedTTLCache = BoundedTTLCache(maxsize=256, ttl_seconds=30.0)
CacheRegistry.register("high_scale.network.v2_coverage", _network_v2_cov_cache)
_network_v2_plan_cache: BoundedTTLCache = BoundedTTLCache(maxsize=256, ttl_seconds=30.0)
CacheRegistry.register("high_scale.network.v2_plan", _network_v2_plan_cache)
_network_hourly_plan_cache: BoundedTTLCache = BoundedTTLCache(maxsize=256, ttl_seconds=30.0)
CacheRegistry.register("high_scale.network.hourly_plan", _network_hourly_plan_cache)
_NETWORK_DIMENSIONS_V2_SEMANTIC_VERSION = 3
_NETWORK_DIMENSIONS_V2_MIN_SEMANTIC_VERSION = 2
_NETWORK_V2_MAX_GAP_MINUTES = 60
_NETWORK_V2_MAX_GAP_SPANS = 16
_NETWORK_V2_MAX_MIXED_GAP_SPANS = 64
_ACTIVE_SLICE_MAX_WINDOWS = 32
_MAX_PINNED_NETWORK_HOURLY_HOURS = 2500
_MAX_PINNED_NETWORK_MINUTE_SPANS = 64
_TOP_ASN_WAIT_TIMEOUT_S = 5.0


def _await_top_asn_fut(top_asn_fut: Future[list[int] | None] | None) -> list[int] | None:
    if top_asn_fut is None:
        return None
    try:
        return top_asn_fut.result(timeout=_TOP_ASN_WAIT_TIMEOUT_S)
    except TimeoutError:
        return None


def _invalidate_network_caches(_service_id: str) -> int:
    n = (
        len(_network_model_cache)
        + len(_network_json_cache)
        + len(_pop_rollup_cache)
        + len(_pop_fact_cache)
        + len(_SHIELD_ACTIVE_CACHE)
        + len(_window_rows_cache)
        + len(_bucket_rows_cache)
        + len(_network_v2_cov_cache)
        + len(_network_v2_plan_cache)
        + len(_network_hourly_plan_cache)
    )
    _network_model_cache.clear()
    _network_json_cache.clear()
    _pop_rollup_cache.clear()
    _pop_fact_cache.clear()
    _SHIELD_ACTIVE_CACHE.clear()
    _window_rows_cache.clear()
    _bucket_rows_cache.clear()
    _network_v2_cov_cache.clear()
    _network_v2_plan_cache.clear()
    _network_hourly_plan_cache.clear()
    return n


register_service_cache_invalidator(_invalidate_network_caches, on_ingest=False)


def _pop_fact_key(
    service: HighScaleService,
    start: datetime | None,
    end: datetime | None,
    filters: Any,
    *,
    table: str | None = None,
) -> tuple[Any, ...] | None:
    if start is None or end is None:
        return None
    target = request_facts_read_table() if table is None else table
    f_items = digest_cache_key(serialize_filters_for_key(filters or {}), {"service_id": service.service_id})
    base: tuple[Any, ...] = (
        service.service_id,
        client_cache_token(service.client),
        normalize_cache_bound(start),
        normalize_cache_bound(end),
        f_items,
    )
    return (*base, target) if target == REQUEST_FACTS_V2_TABLE else base


def _fast_model_hit(memo_key: str) -> Any | None:
    if (cached := _network_memo.get_with_telemetry(memo_key)) is None:
        return None
    if (cached_model := _network_model_cache.get(memo_key)) is None:
        return None
    hit_resp = cached_model.model_copy(
        update={
            "is_cached": True,
            "response_cache": cached.get("_response_cache") or cached.get("response_cache"),
            "debug_queries": [],
            "debug_calls": [],
            "debug_sqlite": [],
            "debug_postgres": [],
        }
    )
    if (cached_json := _network_json_cache.get(memo_key)) is not None:
        object.__setattr__(
            hit_resp,
            "_cached_json_dict",
            {
                **cached_json,
                "_is_cached": True,
                "_response_cache": cached.get("_response_cache") or cached.get("response_cache"),
                "_debug_queries": [],
                "_debug_calls": [],
                "_debug_sqlite": [],
                "_debug_postgres": [],
            },
        )
    return hit_resp


from backend.high_scale._common import optional_int as _finite_int


def _asn_text(value: object) -> str:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    if (parsed := _finite_int(value)) is not None:
        return str(parsed)
    return ""


from backend.models.analytics import (
    NetworkBundleRequest,
    NetworkBundleResponse,
    NetworkCityEntry,
    NetworkHealthResponse,
    NetworkHealthSummary,
    NetworkQualityRequest,
    NetworkQualityResponse,
    NetworkWorstEntry,
    PopHealthItem,
    PopHealthListResponse,
    ShieldingAnalysis,
    ShieldingRow,
    TransportMetrics,
    TransportProtocolShare,
)
from backend.models.common import SectionTimingEntry
from backend.repositories.utils.response_shaping import (
    build_asn_speed_mix,
    build_network_asn_leaderboard,
    clamp_bucket_seconds,
    compute_network_global_summary,
    deduplicate_metro_leaderboard,
    generate_epoch_aligned_buckets,
    normalized_codepoint_key,
    shape_protocol_distribution,
)
from backend.repositories.utils.response_shaping import (
    compute_network_health_score as _health_score,
)
from backend.repositories.utils.response_shaping import (
    enrich_row_with_pop_distance as _enrich_with_distance,
)
from backend.repositories.utils.response_shaping import (
    opt_float as _flt,
)
from backend.repositories.utils.response_shaping import (
    parse_metro_code as _parse_metro_code,
)
from backend.utils.countries import COUNTRY_MAP, format_city_label


def _fmt_ts(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=UTC).replace(tzinfo=None).isoformat()


def _network_sample_stride(span_s: float) -> int:
    if span_s >= 1_728_000:
        return 1000
    if span_s >= 1209600:
        return 500
    if span_s >= 604800:
        return 100
    if span_s >= 172800:
        return 50
    if span_s >= 43200:
        return 20
    if span_s >= 21600:
        return 5
    return 1


def _pk_range_or_clause(windows: list[tuple[int, int]]) -> str:
    return f" AND {pk_range_or_expr(windows)}"


_HS_EXACT_MAX_ROWS = 1_500_000
_NETWORK_ROW_SAMPLE_TIERS: tuple[int, ...] = (5, 10, 20, 50, 100, 500, 1000)


def _network_row_count_stride(est_window_rows: float, *, max_rows: int = _HS_EXACT_MAX_ROWS) -> int:
    if est_window_rows <= max_rows:
        return 1
    needed = est_window_rows / max_rows
    for stride in _NETWORK_ROW_SAMPLE_TIERS:
        if needed <= stride:
            return stride
    return _NETWORK_ROW_SAMPLE_TIERS[-1]


def _window_rows_cache_key(
    client: Any,
    service_id: str,
    start: datetime,
    end: datetime,
) -> tuple[tuple[Any, ...], datetime, datetime, str] | None:
    start_utc, end_utc = ensure_utc(start), ensure_utc(end)
    start_min = start_utc.replace(second=0, microsecond=0)
    end_floor = end_utc.replace(second=0, microsecond=0)
    end_min = end_floor if end_floor == end_utc else end_floor + timedelta(minutes=1)
    if start_min >= end_min:
        return None
    agg_table = request_aggregates_read_table()
    cache_key = (
        service_id,
        client_cache_token(client),
        agg_table,
        normalize_cache_bound(start_min),
        normalize_cache_bound(end_min),
    )
    return cache_key, start_min, end_min, agg_table


def _cached_window_rows(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
) -> float | None:
    if start is None or end is None:
        return None
    key_info = _window_rows_cache_key(client, service_id, start, end)
    if key_info is None:
        return None
    cached = _window_rows_cache.get(key_info[0])
    if cached is None or cached is _WINDOW_ROWS_MISS:
        return None
    return float(cached)


def _hs_window_rows_from_aggregates(
    client: Any,
    service_id: str,
    start: datetime,
    end: datetime,
) -> float | None:
    key_info = _window_rows_cache_key(client, service_id, start, end)
    if key_info is None:
        return None
    cache_key, start_min, end_min, agg_table = key_info
    cached = _window_rows_cache.get(cache_key)
    if cached is _WINDOW_ROWS_MISS:
        return None
    if cached is not None:
        return float(cached)

    def _fetch() -> float | None:
        inner = _window_rows_cache.get(cache_key)
        if inner is _WINDOW_ROWS_MISS:
            return None
        if inner is not None:
            return float(inner)
        try:
            agg_fence = visible_publication_fence_sql("request_aggregate", client=client, service_id=service_id)
            from backend.high_scale.aggregate_query import (
                _CLEAN_PAIRS_REF,
                _hourly_edge_time_clause,
                _hourly_rollup_plan_cte,
                _hourly_rollup_v2_sql,
                _resolve_hourly_rollup_plan,
                can_use_hourly_rollup,
                hourly_rollup_params,
                hourly_rollup_sql,
            )
            from backend.utils.date_utils import floor_utc_hour

            raw_h_bounds = can_use_hourly_rollup(client, "request", start_min, end_min)
            h_start_end: tuple[datetime, datetime] | None = None
            if raw_h_bounds is not None:
                cand_start, cand_end = raw_h_bounds[0], min(raw_h_bounds[1], floor_utc_hour(end_min))
                if cand_start < cand_end:
                    h_start_end = (cand_start, cand_end)
            if h_start_end is not None:
                h_start, h_end = h_start_end
                edge_clause = _hourly_edge_time_clause(start_min, end_min, h_start, h_end)
                plan = _resolve_hourly_rollup_plan(
                    client,
                    service_id,
                    h_start,
                    h_end,
                    query_tag="hs_network:window_rows_plan",
                )
                cte_prefix = _hourly_rollup_plan_cte(plan) if plan is not None else ""
                union_sql = (
                    _hourly_rollup_v2_sql(
                        select="sum(request_count) AS request_count",
                        where="dimension='cache'",
                        plan=plan,
                        clean_pairs_sql=_CLEAN_PAIRS_REF if plan.clean_pairs else None,
                    )
                    if plan is not None
                    else hourly_rollup_sql(
                        client,
                        service_id,
                        select="sum(request_count) AS request_count",
                        where="dimension='cache'",
                    )
                )
                if edge_clause is not None:
                    union_sql += (
                        f" UNION ALL SELECT sum(request_count) AS request_count FROM {agg_table} "
                        "WHERE service_id={service_id:String} AND dimension='cache' "
                        f"AND {edge_clause} AND {agg_fence}"
                    )
                sql = f"/* hs_network:window_rows */ {cte_prefix}SELECT sum(request_count) AS total_rows FROM ({union_sql})"
                rows = client.execute(
                    sql,
                    {
                        "service_id": service_id,
                        "start": start_min,
                        "end": end_min,
                        **hourly_rollup_params(h_start, h_end),
                    },
                )
            elif 0 < (ensure_utc(end) - ensure_utc(start)).total_seconds() <= 86400.0:
                sql = (
                    "/* hs_network:window_rows */ "
                    "SELECT toUInt32(toUnixTimestamp(toStartOfMinute(bucket_start))) AS minute_ts, "
                    "sum(request_count) AS row_count "
                    f"FROM {agg_table} "
                    "PREWHERE service_id={service_id:String} "
                    "AND bucket_start >= {start:DateTime64(3)} "
                    "AND bucket_start < {end:DateTime64(3)} "
                    "AND dimension='cache' "
                    f"WHERE {agg_fence} "
                    "GROUP BY minute_ts "
                    "HAVING row_count > 0 "
                    "ORDER BY minute_ts ASC "
                    "LIMIT 1441"
                )
                rows = client.execute(sql, {"service_id": service_id, "start": start_min, "end": end_min})
                counts = _parse_bucket_rows(rows)
                if counts is not None:
                    total = float(sum(counts.values()))
                    _window_rows_cache[cache_key] = total
                    _bucket_rows_cache[cache_key] = counts
                    return total
                _bucket_rows_cache[cache_key] = _WINDOW_ROWS_MISS
            else:
                sql = (
                    "/* hs_network:window_rows */ "
                    "SELECT sum(request_count) AS total_rows "
                    f"FROM {agg_table} "
                    "WHERE service_id={service_id:String} "
                    "AND dimension='cache' "
                    "AND bucket_start >= {start:DateTime64(3)} "
                    "AND bucket_start < {end:DateTime64(3)} "
                    f"AND {agg_fence}"
                )
                rows = client.execute(sql, {"service_id": service_id, "start": start_min, "end": end_min})
            if not rows or "total_rows" not in rows[0]:
                _window_rows_cache[cache_key] = _WINDOW_ROWS_MISS
                return None
            raw_total = rows[0]["total_rows"]
            if raw_total is None or isinstance(raw_total, bool):
                _window_rows_cache[cache_key] = _WINDOW_ROWS_MISS
                return None
            total = max(0.0, float(int(raw_total)))
            _window_rows_cache[cache_key] = total
            return total
        except Exception:
            return None

    fetched, _ = coalesce(f"hs_net_win_rows:{cache_key}", _fetch)
    return None if fetched is None else float(fetched)


def _parse_bucket_rows(rows: list[dict[str, Any]] | None) -> dict[int, int] | None:
    if not rows:
        return None
    counts: dict[int, int] = {}
    valid_any = False
    for row in rows:
        if "minute_ts" not in row or "row_count" not in row:
            continue
        m_ts = _strict_nonneg_int(row["minute_ts"])
        cnt = _strict_nonneg_int(row["row_count"])
        if m_ts is None or cnt is None:
            continue
        valid_any = True
        if cnt > 0:
            counts[m_ts] = counts.get(m_ts, 0) + cnt
    return counts if valid_any else None


def _hs_bucket_rows_from_aggregates(
    client: Any,
    service_id: str,
    start: datetime,
    end: datetime,
    *,
    bucket_seconds: int,
) -> dict[int, int] | None:
    if bucket_seconds <= 0:
        return None
    start_utc, end_utc = ensure_utc(start), ensure_utc(end)
    span_s = (end_utc - start_utc).total_seconds()
    if span_s <= 0 or span_s > 86400.0:
        return None
    key_info = _window_rows_cache_key(client, service_id, start_utc, end_utc)
    if key_info is None:
        return None
    cache_key, start_min, end_min, agg_table = key_info
    if _window_rows_cache.get(cache_key) is _WINDOW_ROWS_MISS:
        return None
    cached_mins = _bucket_rows_cache.get(cache_key)
    if cached_mins is not None and _window_rows_cache.get(cache_key) is not None:
        return None if cached_mins is _WINDOW_ROWS_MISS else dict(cached_mins)

    def _fetch() -> dict[int, int] | None:
        if _window_rows_cache.get(cache_key) is _WINDOW_ROWS_MISS:
            return None
        inner = _bucket_rows_cache.get(cache_key)
        if inner is not None and _window_rows_cache.get(cache_key) is not None:
            return None if inner is _WINDOW_ROWS_MISS else dict(inner)
        try:
            agg_fence = visible_publication_fence_sql("request_aggregate", client=client, service_id=service_id)
            sql = (
                "/* hs_network:bucket_rows */ "
                "SELECT toUInt32(toUnixTimestamp(toStartOfMinute(bucket_start))) AS minute_ts, "
                "sum(request_count) AS row_count "
                f"FROM {agg_table} "
                "PREWHERE service_id={service_id:String} "
                "AND bucket_start >= {start:DateTime64(3)} "
                "AND bucket_start < {end:DateTime64(3)} "
                "AND dimension='cache' "
                f"WHERE {agg_fence} "
                "GROUP BY minute_ts "
                "HAVING row_count > 0 "
                "ORDER BY minute_ts ASC "
                "LIMIT 1441"
            )
            rows = client.execute(sql, {"service_id": service_id, "start": start_min, "end": end_min})
            counts = _parse_bucket_rows(rows)
            if counts is None:
                if _window_rows_cache.get(cache_key) is None:
                    _window_rows_cache[cache_key] = _WINDOW_ROWS_MISS
                _bucket_rows_cache[cache_key] = _WINDOW_ROWS_MISS
                return None
            _window_rows_cache[cache_key] = float(sum(counts.values()))
            _bucket_rows_cache[cache_key] = counts
            return dict(counts)
        except Exception:
            return None

    fetched, _ = coalesce(f"hs_net_bkt_rows:{cache_key}", _fetch)
    return None if fetched is None else dict(fetched)


def _net_col(col: str, *, alias: str | None = None, is_float: bool = False) -> str:
    return _gated_col_expr(col, _NETWORK_DIMENSIONS_V2_SEMANTIC_VERSION, alias=alias, is_float=is_float)


def _net_sk_wf(col: str, *, alias: str | None = None, v3_only: bool = False) -> str:
    if v3_only:
        expr = f"{col}_sk_wf"
        return f"{expr} AS {alias}" if alias else expr
    return _gated_sk_wf_expr(col, _NETWORK_DIMENSIONS_V2_SEMANTIC_VERSION, alias=alias)


def _sk_slot_keys_to_mid_expr(slot_arr_expr: str, bounds_name: str = "_hist_bounds") -> str:
    """Convert aggregated Int32 log-grid slots into Float64 centroid keys."""
    mid_body = _sk_slot_to_mid_expr("_rs", bounds_name)
    return f"arrayMap(_rs -> {mid_body}, {slot_arr_expr})"


def _weighted_sketch_map_sql(
    col: str, *, cond: str | None = None, v3_only: bool = False, raw_float: bool = False
) -> str:
    keys = f"{col}_sk_v" if raw_float else f"arrayMap(_v -> {_f64_order_key_expr('_v')}, {col}_sk_v)"
    weights = _net_sk_wf(col, v3_only=v3_only)
    if cond:
        return f"sumMapIf({keys}, {weights}, {cond})"
    return f"sumMap({keys}, {weights})"


def _hourly_sketch_map_sql(col: str, *, cond: str | None = None, raw_float: bool = False) -> str:
    keys = f"{col}_sk_v" if raw_float else f"arrayMap(_v -> {_f64_order_key_expr('_v')}, {col}_sk_v)"
    weights = f"{col}_sk_wf"
    if cond:
        return f"sumMapIf({keys}, {weights}, {cond})"
    return f"sumMap({keys}, {weights})"


def _weighted_sketch_merge_q_sql(
    map_alias: str,
    quantiles: tuple[float, ...],
    *,
    scale: str = "",
    raw_float: bool = False,
    tot_col: str | None = None,
    cs_col: str | None = None,
) -> str:
    q_list = ", ".join(str(q) for q in quantiles)
    k_to_v = "if(_k = 0.0, 0.0, _k)" if raw_float else _f64_key_to_val_expr("_k")
    if tot_col and cs_col:
        return (
            f"if({tot_col} > 0, "
            f"arrayMap(_k -> ({k_to_v}){scale}, "
            f"arrayMap(_q -> arrayFirst((_p, _c) -> _c >= _q * {tot_col}, {map_alias}.1, {cs_col}), [{q_list}])), "
            "CAST([], 'Array(Float64)'))"
        )
    return (
        f"arrayFirst(_r -> true, arrayMap(_tot -> if(_tot > 0, "
        f"arrayFirst(_r2 -> true, arrayMap(_cs -> "
        f"arrayMap(_k -> ({k_to_v}){scale}, "
        f"arrayMap(_q -> arrayFirst((_p, _c) -> _c >= _q * _tot, {map_alias}.1, _cs), [{q_list}])), "
        f"[arrayCumSum({map_alias}.2)])), "
        f"CAST([], 'Array(Float64)')), [arraySum({map_alias}.2)]))"
    )


def _weighted_sketch_merge_single_sql(
    map_alias: str,
    quantile: float,
    *,
    scale: str = "",
    raw_float: bool = False,
    tot_col: str | None = None,
    cs_col: str | None = None,
) -> str:
    if tot_col and cs_col:
        pick = f"arrayFirst((_p, _c) -> _c >= {quantile} * {tot_col}, {map_alias}.1, {cs_col})"
        if raw_float:
            return f"if({tot_col} > 0, ({pick} + 0.0){scale}, CAST(NULL, 'Nullable(Float64)'))"
        return f"if({tot_col} > 0, arrayElement(arrayMap(_k -> ({_f64_key_to_val_expr('_k')}){scale}, [{pick}]), 1), CAST(NULL, 'Nullable(Float64)'))"
    return (
        f"arrayElement(arrayMap(_qs -> if(empty(_qs), CAST(NULL, 'Nullable(Float64)'), _qs[1]{scale}), "
        f"[{_weighted_sketch_merge_q_sql(map_alias, (quantile,), raw_float=raw_float)}]), 1)"
    )


@dataclass(frozen=True)
class _NetworkV2Plan:
    status: str
    gap_spans: tuple[tuple[datetime, datetime], ...] = ()
    edges: tuple[tuple[datetime, datetime], ...] = ()
    mixed_gap_spans: tuple[tuple[datetime, datetime], ...] = ()
    has_pre_v3: bool = True

    @property
    def raw_spans(self) -> tuple[tuple[datetime, datetime], ...]:
        return (*self.edges, *self.gap_spans)

    @property
    def stitch_gap_spans(self) -> tuple[tuple[datetime, datetime], ...]:
        return self.gap_spans if self.status == "v2" else self.mixed_gap_spans

    @property
    def can_stitch_v2(self) -> bool:
        return self.status == "v2" or bool(self.mixed_gap_spans)

    @property
    def stitch_raw_spans(self) -> tuple[tuple[datetime, datetime], ...]:
        return (*self.edges, *self.stitch_gap_spans)


def _network_v2_split_minutes(
    start_utc: datetime, end_utc: datetime
) -> tuple[datetime, datetime, tuple[tuple[datetime, datetime], ...]]:
    floor_start = start_utc.replace(second=0, microsecond=0)
    int_start = floor_start if floor_start == start_utc else floor_start + timedelta(minutes=1)
    int_end = end_utc.replace(second=0, microsecond=0)
    edges = tuple((lo, hi) for lo, hi in ((start_utc, int_start), (int_end, end_utc)) if lo < hi)
    return int_start, int_end, edges


def _network_v2_parse_gap_spans(
    row0: Mapping[str, Any], int_start: datetime, int_end: datetime
) -> tuple[tuple[datetime, datetime], ...] | None:
    gap_minutes = int(row0.get("uncovered_minutes") or 0)
    if gap_minutes == 0:
        return ()
    window_minutes = int((int_end - int_start).total_seconds() // 60)
    if gap_minutes < 0 or gap_minutes > _NETWORK_V2_MAX_GAP_MINUTES or gap_minutes * 2 > window_minutes:
        return None
    raw_buckets = row0.get("gap_buckets")
    if not isinstance(raw_buckets, list) or len(raw_buckets) != gap_minutes:
        return None
    parsed: list[datetime] = []
    for raw in raw_buckets:
        if isinstance(raw, bool) or not isinstance(raw, int):
            return None
        dt = datetime.fromtimestamp(raw, UTC)
        if dt.second != 0 or dt.microsecond != 0 or not (int_start <= dt < int_end):
            return None
        parsed.append(dt)
    unique = sorted(set(parsed))
    if len(unique) != gap_minutes:
        return None
    one_min = timedelta(minutes=1)
    spans: list[tuple[datetime, datetime]] = []
    for dt in unique:
        if spans and spans[-1][1] == dt:
            spans[-1] = (spans[-1][0], dt + one_min)
        else:
            spans.append((dt, dt + one_min))
    if len(spans) > _NETWORK_V2_MAX_GAP_SPANS:
        return None
    return tuple(spans)


def _network_v2_gap_exclude_sql(gap_spans: tuple[tuple[datetime, datetime], ...]) -> str:
    if not gap_spans:
        return ""
    preds = [
        f"(bucket_start >= toDateTime('{lo:%Y-%m-%d %H:%M:%S}', 'UTC') "
        f"AND bucket_start < toDateTime('{hi:%Y-%m-%d %H:%M:%S}', 'UTC'))"
        for lo, hi in gap_spans
    ]
    return f" AND NOT {preds[0]}" if len(preds) == 1 else f" AND NOT ({' OR '.join(preds)})"


def _network_v2_raw_pred(
    raw_spans: tuple[tuple[datetime, datetime], ...], params: dict[str, Any], prefix: str = "net_raw"
) -> str:
    parts: list[str] = []
    for idx, (lo, hi) in enumerate(raw_spans):
        lk, hk = f"{prefix}_{idx}_s", f"{prefix}_{idx}_e"
        params[lk] = lo
        params[hk] = hi
        parts.append(f"(event_timestamp >= {{{lk}:DateTime64(3)}} AND event_timestamp < {{{hk}:DateTime64(3)}})")
    return parts[0] if len(parts) == 1 else f"({' OR '.join(parts)})"


@dataclass(frozen=True)
class _NetworkHourlyPlan:
    clean_pairs: tuple[tuple[int, int], ...]
    minute_spans: tuple[tuple[int, int], ...]


def _network_hourly_pairs_cond_sql(clean_pairs: tuple[tuple[int, int], ...]) -> str:
    tuples_sql = ", ".join(f"({hour_ts}, {gen})" for hour_ts, gen in clean_pairs)
    return (
        "(bucket_start, generation) IN ("
        "SELECT toDateTime(tupleElement(_hp, 1), 'UTC'), toUInt64(tupleElement(_hp, 2)) "
        f"FROM (SELECT arrayJoin([{tuples_sql}]) AS _hp))"
    )


def _network_hourly_pairs_split(clean_pairs: tuple[tuple[int, int], ...]) -> tuple[str, str]:
    from backend.high_scale.aggregate_query import _pinned_clean_pairs_predicate_sql

    inline = _pinned_clean_pairs_predicate_sql(clean_pairs)
    if inline is not None:
        return f" AND {inline}", ""
    return "", _network_hourly_pairs_cond_sql(clean_pairs)


def _network_hourly_bounds_sql(clean_pairs: tuple[tuple[int, int], ...]) -> str:
    min_ts = clean_pairs[0][0]
    max_ts = clean_pairs[-1][0] + 3600
    return f"bucket_start >= toDateTime({min_ts}, 'UTC') AND bucket_start < toDateTime({max_ts}, 'UTC')"


def _resolve_network_hourly_plan(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
    gap_spans: tuple[tuple[datetime, datetime], ...] = (),
) -> _NetworkHourlyPlan | None:
    """Snapshot clean sealed ``network_hourly_dimensions_v1`` hours and complement minute spans.

    Fails closed to ``None`` (routing all reads to ``network_minute_dimensions``) when the hourly
    tables do not exist yet, have no clean sealed hours, or exceed pinned-span caps.
    """
    if not is_real_clickhouse_client(client) or start is None or end is None:
        return None
    int_start, int_end, _ = _network_v2_split_minutes(ensure_utc(start), ensure_utc(end))
    if int_start >= int_end:
        return None
    h_start = ceil_utc_hour(int_start)
    h_end = floor_utc_hour(int_end)
    if h_start >= h_end:
        return None
    gapped_hours: set[int] = set()
    for g_lo, g_hi in gap_spans:
        cur = floor_utc_hour(ensure_utc(g_lo))
        hi = ensure_utc(g_hi)
        while cur < hi:
            gapped_hours.add(int(cur.timestamp()))
            cur += timedelta(hours=1)
    cache_key = (
        service_id,
        client_cache_token(client),
        normalize_cache_bound(int_start),
        normalize_cache_bound(int_end),
        tuple(sorted(gapped_hours)),
    )
    cached = _network_hourly_plan_cache.get(cache_key)
    if cached is not None:
        return cached if isinstance(cached, _NetworkHourlyPlan) else None

    def _fetch() -> _NetworkHourlyPlan | None:
        inner = _network_hourly_plan_cache.get(cache_key)
        if inner is not None:
            return inner if isinstance(inner, _NetworkHourlyPlan) else None
        sql = (
            "/* network:hourly_plan */ "
            "SELECT toUInt64(toUnixTimestamp(m.bucket_start)) AS hour_ts, m.max_generation "
            "FROM ("
            "SELECT bucket_start, max(generation) AS max_generation, argMax(built_at, generation) AS built_at "
            f"FROM {NETWORK_HOURLY_V1_MARKER_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {h_start:DateTime64(3)} AND bucket_start < {h_end:DateTime64(3)} "
            "GROUP BY bucket_start"
            ") AS m "
            "LEFT JOIN ("
            "SELECT bucket_start, max(dirty_at) AS dirty_at "
            f"FROM {NETWORK_HOURLY_V1_DIRTY_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {h_start:DateTime64(3)} AND bucket_start < {h_end:DateTime64(3)} "
            "GROUP BY bucket_start"
            ") AS d ON m.bucket_start = d.bucket_start "
            "WHERE ifNull(d.dirty_at, 0) < m.built_at "
            "ORDER BY hour_ts"
        )
        try:
            rows = client.execute(sql, {"service_id": service_id, "h_start": h_start, "h_end": h_end})
        except Exception as exc:
            if getattr(exc, "reason", None) == "timeout" or getattr(exc, "ch_code", None) == 159:
                raise
            _network_hourly_plan_cache[cache_key] = _WINDOW_ROWS_MISS
            return None
        h_start_sec = int(h_start.timestamp())
        h_end_sec = int(h_end.timestamp())
        clean_by_hour: dict[int, int] = {}
        for row in rows or ():
            if not isinstance(row, Mapping):
                _network_hourly_plan_cache[cache_key] = _WINDOW_ROWS_MISS
                return None
            try:
                raw_ts = row.get("hour_ts")
                raw_gen = row.get("max_generation")
                if raw_ts is None or raw_gen is None:
                    _network_hourly_plan_cache[cache_key] = _WINDOW_ROWS_MISS
                    return None
                h_ts = int(raw_ts)
                gen = int(raw_gen)
            except (TypeError, ValueError):
                _network_hourly_plan_cache[cache_key] = _WINDOW_ROWS_MISS
                return None
            if gen <= 0 or h_ts in gapped_hours:
                continue
            if h_ts < h_start_sec or h_ts >= h_end_sec or h_ts % 3600 != 0:
                _network_hourly_plan_cache[cache_key] = _WINDOW_ROWS_MISS
                return None
            clean_by_hour[h_ts] = max(clean_by_hour.get(h_ts, 0), gen)
        if not clean_by_hour:
            _network_hourly_plan_cache[cache_key] = _WINDOW_ROWS_MISS
            return None
        clean_pairs = tuple(sorted(clean_by_hour.items()))
        int_start_sec = int(int_start.timestamp())
        int_end_sec = int(int_end.timestamp())
        minute_spans: list[tuple[int, int]] = []
        cursor = int_start_sec
        for hour_ts, _ in clean_pairs:
            if cursor < hour_ts:
                minute_spans.append((cursor, hour_ts))
            cursor = hour_ts + 3600
        if cursor < int_end_sec:
            minute_spans.append((cursor, int_end_sec))
        if len(clean_pairs) > _MAX_PINNED_NETWORK_HOURLY_HOURS or len(minute_spans) > _MAX_PINNED_NETWORK_MINUTE_SPANS:
            _network_hourly_plan_cache[cache_key] = _WINDOW_ROWS_MISS
            return None
        plan = _NetworkHourlyPlan(clean_pairs=clean_pairs, minute_spans=tuple(minute_spans))
        _network_hourly_plan_cache[cache_key] = plan
        return plan

    fetched, _ = coalesce(f"hs_net_hourly:{cache_key}", _fetch)
    return fetched if isinstance(fetched, _NetworkHourlyPlan) else None


def _network_v2_dim_union_sql(
    plan: _NetworkHourlyPlan,
    *,
    hourly_select: str,
    minute_select: str,
    dim_prewhere: str,
    minute_fence: str,
    extra_where: str = "",
    minute_gap_excl: str = "",
    group_by: str = "",
    hourly_group_by: str | None = None,
    minute_wrap_select: str | None = None,
) -> str:
    grouping = f" GROUP BY {group_by}" if group_by else ""
    eff_hourly_group_by = group_by if hourly_group_by is None else hourly_group_by
    hourly_grouping = f" GROUP BY {eff_hourly_group_by}" if eff_hourly_group_by else ""
    extra = f" AND {extra_where}" if extra_where else ""
    hourly_branch = (
        f"SELECT {hourly_select} FROM {NETWORK_HOURLY_V1_TABLE} "
        f"PREWHERE service_id={{service_id:String}} AND {_network_hourly_bounds_sql(plan.clean_pairs)} "
        f"AND {dim_prewhere} "
        f"WHERE {_network_hourly_pairs_cond_sql(plan.clean_pairs)}{extra}{hourly_grouping}"
    )
    if not plan.minute_spans:
        return hourly_branch
    minute_bounds = f"{pk_range_or_expr(plan.minute_spans, column='bucket_start')}{minute_gap_excl}"
    minute_inner = (
        f"SELECT {minute_select} FROM network_minute_dimensions "
        f"PREWHERE service_id={{service_id:String}} AND {minute_bounds} "
        f"AND {dim_prewhere} "
        f"WHERE {minute_fence}{extra}{grouping}"
    )
    minute_branch = (
        f"SELECT {minute_wrap_select} FROM ({minute_inner})" if minute_wrap_select is not None else minute_inner
    )
    return f"{hourly_branch} UNION ALL {minute_branch}"


def _network_v2_centroid_expr(col: str, bounds_name: str = "_hist_bounds") -> str:
    mag = f"abs({col})"
    raw_s = f"toInt32(floor(log(greatest(1e-300, {mag}) / 100.0) / log(600000.0) * 672.0))"
    s0 = f"greatest(0, least(671, {raw_s}))"
    b_idx = (
        f"if({s0} + 1 < 672 AND {mag} >= {bounds_name}[{s0} + 2], {s0} + 2, "
        f"if({s0} > 0 AND {mag} < {bounds_name}[{s0} + 1], {s0}, {s0} + 1))"
    )
    in_range_mid = f"sqrt(toFloat64({bounds_name}[{b_idx}]) * toFloat64({bounds_name}[{b_idx} + 1]))"
    s_out = f"if({mag} < 100.0, least(-1, {raw_s}), greatest(672, {raw_s}))"
    out_mid = f"100.0 * pow(600000.0, (toFloat64({s_out}) + 0.5) / 672.0)"
    mid = f"if({mag} >= 100.0 AND {mag} < 60000000.0, {in_range_mid}, {out_mid})"
    return f"if({col} == 0.0, 0.0, if({col} < 0.0, -({mid}), {mid}))"


def _network_v2_coverage_inner_sql(agg_table: str, net_fence: str, agg_fence: str) -> str:
    return (
        "SELECT bucket_start, "
        "sum(d_legacy) AS d_legacy, "
        "sum(d_pre_v3) AS d_pre_v3, "
        "sum(summary_rows) AS summary_rows, "
        "max(has_v2) AS has_v2, "
        "sum(net_reqs) AS net_reqs, "
        "max(has_agg) AS has_agg, "
        "sum(agg_status_reqs) AS agg_status_reqs, "
        "sum(agg_cache_reqs) AS agg_cache_reqs "
        "FROM ("
        "SELECT bucket_start, "
        "countIf(semantic_version < {net_sem_ver:UInt8}) AS d_legacy, "
        "countIf(semantic_version < {net_wf_sem_ver:UInt8}) AS d_pre_v3, "
        "countIf(dimension = 'summary' AND semantic_version >= {net_sem_ver:UInt8}) AS summary_rows, "
        "toUInt8(countIf(dimension = 'summary' AND semantic_version >= {net_sem_ver:UInt8}) > 0) AS has_v2, "
        "sumIf(requests, dimension = 'summary' AND semantic_version >= {net_sem_ver:UInt8}) AS net_reqs, "
        "toUInt8(0) AS has_agg, "
        "toUInt64(0) AS agg_status_reqs, "
        "toUInt64(0) AS agg_cache_reqs "
        "FROM network_minute_dimensions "
        "PREWHERE service_id={service_id:String} "
        "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
        f"WHERE {net_fence} "
        "GROUP BY bucket_start "
        "UNION ALL "
        "SELECT bucket_start, "
        "toUInt64(0) AS d_legacy, "
        "toUInt64(0) AS d_pre_v3, "
        "toUInt64(0) AS summary_rows, "
        "toUInt8(0) AS has_v2, "
        "toUInt64(0) AS net_reqs, "
        "toUInt8(1) AS has_agg, "
        "sumIf(request_count, dimension = 'status') AS agg_status_reqs, "
        "sumIf(request_count, dimension = 'cache') AS agg_cache_reqs "
        f"FROM {agg_table} "
        "PREWHERE service_id={service_id:String} "
        "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
        "AND dimension IN ('status', 'cache') "
        f"WHERE {agg_fence} "
        "GROUP BY bucket_start"
        ") GROUP BY bucket_start"
    )


def _fetch_network_non_v2_spans(
    client: Any,
    service_id: str,
    int_start: datetime,
    int_end: datetime,
    *,
    agg_table: str,
    net_fence: str,
    agg_fence: str,
    non_v2_cond: str,
    max_spans: int,
) -> tuple[tuple[datetime, datetime], ...] | None:
    inner_sql = _network_v2_coverage_inner_sql(agg_table, net_fence, agg_fence)
    sql = (
        "/* network:non_v2_spans */ "
        "SELECT toUInt32(min(ts)) AS span_lo, toUInt32(max(ts) + 60) AS span_hi "
        "FROM ("
        "SELECT ts, ts - toInt64(row_number() OVER (ORDER BY ts)) * 60 AS grp "
        "FROM ("
        f"SELECT toInt64(toUnixTimestamp(bucket_start)) AS ts FROM ({inner_sql}) WHERE {non_v2_cond}"
        ")"
        ") GROUP BY grp ORDER BY span_lo "
        f"LIMIT {max_spans + 1}"
    )
    try:
        rows = client.execute(
            sql,
            {
                "service_id": service_id,
                "start": int_start,
                "end": int_end,
                "net_sem_ver": _NETWORK_DIMENSIONS_V2_MIN_SEMANTIC_VERSION,
                "net_wf_sem_ver": _NETWORK_DIMENSIONS_V2_SEMANTIC_VERSION,
            },
        )
    except Exception:
        return None
    if not rows or len(rows) > max_spans:
        return None
    spans: list[tuple[datetime, datetime]] = []
    for row in rows:
        lo_ts = _strict_nonneg_int(row.get("span_lo"))
        hi_ts = _strict_nonneg_int(row.get("span_hi"))
        if lo_ts is None or hi_ts is None or hi_ts <= lo_ts:
            return None
        lo_dt = datetime.fromtimestamp(lo_ts, UTC)
        hi_dt = datetime.fromtimestamp(hi_ts, UTC)
        if (
            lo_dt.second != 0
            or lo_dt.microsecond != 0
            or hi_dt.second != 0
            or hi_dt.microsecond != 0
            or lo_dt < int_start
            or hi_dt > int_end
        ):
            return None
        if spans and lo_dt <= spans[-1][1]:
            spans[-1] = (spans[-1][0], max(spans[-1][1], hi_dt))
        else:
            spans.append((lo_dt, hi_dt))
    return tuple(spans) if spans and len(spans) <= max_spans else None


def _network_v2_coverage_plan(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
) -> _NetworkV2Plan:
    if not is_real_clickhouse_client(client) or start is None or end is None:
        return _NetworkV2Plan("unavailable")
    start_utc, end_utc = ensure_utc(start), ensure_utc(end)
    if start_utc >= end_utc:
        return _NetworkV2Plan("unavailable")
    int_start, int_end, edges = _network_v2_split_minutes(start_utc, end_utc)
    if int_start >= int_end:
        return _NetworkV2Plan("unavailable")
    agg_table = request_aggregates_read_table()
    cache_key = (
        service_id,
        client_cache_token(client),
        agg_table,
        normalize_cache_bound(start_utc),
        normalize_cache_bound(end_utc),
    )
    cached = _network_v2_plan_cache.get(cache_key)
    if isinstance(cached, _NetworkV2Plan):
        return cached

    def _fetch() -> _NetworkV2Plan | None:
        inner = _network_v2_plan_cache.get(cache_key)
        if isinstance(inner, _NetworkV2Plan):
            return inner
        try:
            net_fence = visible_publication_fence_sql("network_dimensions", client=client, service_id=service_id)
            agg_fence = visible_publication_fence_sql("request_aggregate", client=client, service_id=service_id)
            gap_cond = (
                "(has_agg = 0 AND has_v2 = 1) "
                "OR (has_agg = 1 AND (has_v2 = 0 OR agg_status_reqs > net_reqs OR agg_cache_reqs != net_reqs))"
            )
            legacy_gap_cond = (
                "(has_agg = 0 AND has_v2 = 1) "
                "OR (has_agg = 1 AND d_legacy = 0 "
                "AND (has_v2 = 0 OR agg_status_reqs > net_reqs OR agg_cache_reqs != net_reqs))"
            )
            v2_covered_cond = f"d_legacy = 0 AND has_v2 = 1 AND NOT ({gap_cond})"
            non_v2_cond = f"d_legacy > 0 OR ({gap_cond})"
            inner_sql = _network_v2_coverage_inner_sql(agg_table, net_fence, agg_fence)
            sql = (
                "/* network:v2_coverage */ "
                "SELECT "
                "sum(d_legacy) AS dim_legacy, "
                "sum(d_pre_v3) AS dim_pre_v3, "
                "sum(summary_rows) AS summary_rows, "
                "sum(agg_cache_reqs) AS total_rows, "
                f"countIf({gap_cond}) AS uncovered_minutes, "
                f"countIf({legacy_gap_cond}) AS legacy_uncovered_minutes, "
                f"countIf({v2_covered_cond}) AS v2_covered_minutes, "
                f"countIf({non_v2_cond}) AS non_v2_minutes, "
                f"arraySort(groupArrayIf({_NETWORK_V2_MAX_GAP_MINUTES})("
                f"toUInt32(toUnixTimestamp(bucket_start)), {gap_cond})) AS gap_buckets "
                f"FROM ({inner_sql})"
            )
            rows = client.execute(
                sql,
                {
                    "service_id": service_id,
                    "start": int_start,
                    "end": int_end,
                    "net_sem_ver": _NETWORK_DIMENSIONS_V2_MIN_SEMANTIC_VERSION,
                    "net_wf_sem_ver": _NETWORK_DIMENSIONS_V2_SEMANTIC_VERSION,
                },
            )
            if not rows or "summary_rows" not in rows[0] or "dim_legacy" not in rows[0]:
                plan = _NetworkV2Plan("unavailable")
                _network_v2_plan_cache[cache_key] = plan
                return plan
            row0 = rows[0]
            dim_legacy = int(row0.get("dim_legacy") or 0)
            raw_pre_v3 = row0.get("dim_pre_v3")
            has_pre_v3 = (
                True
                if "dim_pre_v3" not in row0 or raw_pre_v3 is None or isinstance(raw_pre_v3, bool)
                else int(raw_pre_v3) > 0
            )
            summary_rows = int(row0.get("summary_rows") or 0)
            uncovered_minutes = int(row0.get("uncovered_minutes") or 0)
            legacy_uncovered_minutes = int(row0.get("legacy_uncovered_minutes", uncovered_minutes) or 0)
            if dim_legacy == 0 and summary_rows > 0:
                if uncovered_minutes == 0:
                    plan = _NetworkV2Plan("v2", (), edges, has_pre_v3=has_pre_v3)
                elif (gap_spans := _network_v2_parse_gap_spans(row0, int_start, int_end)) is not None:
                    plan = _NetworkV2Plan("v2", gap_spans, edges, has_pre_v3=has_pre_v3)
                else:
                    plan = _NetworkV2Plan("incomplete", has_pre_v3=has_pre_v3)
            elif dim_legacy > 0 and legacy_uncovered_minutes == 0:
                plan = _NetworkV2Plan("legacy", (), edges, has_pre_v3=has_pre_v3)
            else:
                plan = _NetworkV2Plan("incomplete", has_pre_v3=has_pre_v3)
            window_minutes = int((int_end - int_start).total_seconds() // 60)
            v2_covered_minutes = _strict_nonneg_int(row0.get("v2_covered_minutes")) or 0
            non_v2_minutes = _strict_nonneg_int(row0.get("non_v2_minutes")) or 0
            if (
                plan.status != "v2"
                and v2_covered_minutes > 0
                and 0 < non_v2_minutes
                and non_v2_minutes * 2 <= window_minutes
            ):
                mixed_spans = _fetch_network_non_v2_spans(
                    client,
                    service_id,
                    int_start,
                    int_end,
                    agg_table=agg_table,
                    net_fence=net_fence,
                    agg_fence=agg_fence,
                    non_v2_cond=non_v2_cond,
                    max_spans=_NETWORK_V2_MAX_MIXED_GAP_SPANS,
                )
                if mixed_spans:
                    plan = _NetworkV2Plan(
                        plan.status,
                        plan.gap_spans,
                        edges,
                        mixed_gap_spans=mixed_spans,
                        has_pre_v3=has_pre_v3,
                    )
            if (
                not edges
                and (uncovered_minutes == 0 or (dim_legacy > 0 and legacy_uncovered_minutes == 0))
                and "total_rows" in row0
            ):
                raw_total = row0["total_rows"]
                if raw_total is not None and not isinstance(raw_total, bool):
                    win_key_info = _window_rows_cache_key(client, service_id, start_utc, end_utc)
                    if win_key_info is not None:
                        _window_rows_cache[win_key_info[0]] = max(0.0, float(int(raw_total)))
            _network_v2_plan_cache[cache_key] = plan
            return plan
        except Exception:
            return None

    fetched, _ = coalesce(f"hs_net_v2_cov:{cache_key}", _fetch)
    return fetched if isinstance(fetched, _NetworkV2Plan) else _NetworkV2Plan("unavailable")


def _network_v2_coverage_status(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
) -> str:
    """Return ``'v2'`` when fully v2-covered, ``'legacy'`` when v1/mixed rows cover active minutes without v2 gaps, ``'incomplete'`` when missing/partial, or ``'unavailable'``."""
    plan = _network_v2_coverage_plan(client, service_id, start, end)
    if plan.status == "unavailable" or plan.edges:
        return "unavailable"
    if plan.status == "v2":
        return "v2" if not plan.gap_spans else "incomplete"
    return plan.status


_DEFAULT_NETWORK_V2_COVERAGE_STATUS = _network_v2_coverage_status


def _resolve_network_v2_plan(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
) -> _NetworkV2Plan:
    if _network_v2_coverage_status is not _DEFAULT_NETWORK_V2_COVERAGE_STATUS:
        return _NetworkV2Plan(_network_v2_coverage_status(client, service_id, start, end))
    return _network_v2_coverage_plan(client, service_id, start, end)


def _strict_nonneg_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        parsed = int(val)
    except (ValueError, TypeError):
        return None
    return parsed if parsed >= 0 else None


def _proto_clean_sql(expr: str) -> str:
    return (
        f"caseWithExpression({expr}, '3.0', 'HTTP/3', '3', 'HTTP/3', '2.0', 'HTTP/2', '2', 'HTTP/2', "
        f"'1.1', 'HTTP/1.1', '1.0', 'HTTP/1.0', if(empty({expr}), 'Other', {expr}))"
    )


def _execute_request_aggregate_rollup(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
    *,
    outer_select: str,
    inner_select: str,
    where: str,
    group_by: str = "",
    order_by: str = "",
    comment: str = "",
    edge_inner_select: str | None = None,
    direct_inner_select: str | None = None,
) -> list[dict[str, Any]] | None:
    if start is None or end is None:
        return None
    from backend.high_scale.aggregate_query import (
        _CLEAN_PAIRS_REF,
        _hourly_edge_time_clause,
        _hourly_rollup_plan_cte,
        _hourly_rollup_v2_sql,
        _is_partial_minute_window,
        _resolve_hourly_rollup_plan,
        can_use_hourly_rollup,
        hourly_rollup_params,
        hourly_rollup_sql,
    )
    from backend.utils.date_utils import floor_utc_hour

    if _is_partial_minute_window(start, end):
        return None
    start_utc, end_utc = ensure_utc(start), ensure_utc(end)
    if start_utc >= end_utc:
        return None
    agg_table = request_aggregates_read_table()
    prefix = f"/* {comment} */ " if comment else ""
    grouping = f" GROUP BY {group_by}" if group_by else ""
    ordering = f" ORDER BY {order_by}" if order_by else ""
    edge_sel = edge_inner_select if edge_inner_select is not None else inner_select
    direct_sel = direct_inner_select if direct_inner_select is not None else inner_select
    try:
        agg_fence = visible_publication_fence_sql("request_aggregate", client=client, service_id=service_id)
        raw_h_bounds = can_use_hourly_rollup(client, "request", start_utc, end_utc)
        h_start_end: tuple[datetime, datetime] | None = None
        if raw_h_bounds is not None:
            cand_start, cand_end = raw_h_bounds[0], min(raw_h_bounds[1], floor_utc_hour(end_utc))
            if cand_start < cand_end:
                h_start_end = (cand_start, cand_end)
        if h_start_end is not None:
            h_start, h_end = h_start_end
            edge_clause = _hourly_edge_time_clause(start_utc, end_utc, h_start, h_end)
            plan = _resolve_hourly_rollup_plan(
                client,
                service_id,
                h_start,
                h_end,
                query_tag=f"{comment}_plan" if comment else None,
            )
            cte_prefix = _hourly_rollup_plan_cte(plan) if plan is not None else ""
            union_sql = (
                _hourly_rollup_v2_sql(
                    select=inner_select,
                    where=where,
                    group_by=group_by,
                    plan=plan,
                    clean_pairs_sql=_CLEAN_PAIRS_REF if plan.clean_pairs else None,
                )
                if plan is not None
                else hourly_rollup_sql(
                    client,
                    service_id,
                    select=inner_select,
                    where=where,
                    group_by=group_by,
                )
            )
            if edge_clause is not None:
                union_sql += (
                    f" UNION ALL SELECT {edge_sel} FROM {agg_table} "
                    f"WHERE service_id={{service_id:String}} AND {where} "
                    f"AND {edge_clause} AND {agg_fence}{grouping}"
                )
            sql = f"{prefix}{cte_prefix}SELECT {outer_select} FROM ({union_sql}){grouping}{ordering}"
            return client.execute(
                sql,
                {
                    "service_id": service_id,
                    "start": start_utc,
                    "end": end_utc,
                    **hourly_rollup_params(h_start, h_end),
                },
            )
        sql = (
            f"{prefix}SELECT {direct_sel} FROM {agg_table} "
            f"WHERE service_id={{service_id:String}} AND {where} "
            "AND bucket_start >= {start:DateTime64(3)} "
            "AND bucket_start < {end:DateTime64(3)} "
            f"AND {agg_fence}{grouping}{ordering}"
        )
        return client.execute(sql, {"service_id": service_id, "start": start_utc, "end": end_utc})
    except Exception:
        return None


def _fetch_proto_rollup(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
) -> tuple[list[dict[str, Any]], int] | None:
    if start is None or end is None:
        return None
    from backend.high_scale.aggregate_query import _is_partial_minute_window

    if _is_partial_minute_window(start, end):
        return None
    window_rows = _hs_window_rows_from_aggregates(client, service_id, start, end)
    if window_rows is None or window_rows <= 0:
        return None
    expected_total = int(window_rows)
    proto_expr = _proto_clean_sql("value")
    rows = _execute_request_aggregate_rollup(
        client,
        service_id,
        start,
        end,
        outer_select="proto_clean, sum(reqs) AS reqs",
        inner_select=f"{proto_expr} AS proto_clean, sum(request_count) AS reqs",
        where="dimension='proto'",
        group_by="proto_clean",
        order_by="reqs DESC",
        comment="hs_network:proto_rollup",
    )
    if not rows:
        return None
    parsed: list[dict[str, Any]] = []
    total = 0
    for row in rows:
        if "proto_clean" not in row or "reqs" not in row:
            return None
        cnt = _strict_nonneg_int(row.get("reqs"))
        if cnt is None:
            return None
        parsed.append({"proto_clean": str(row["proto_clean"] or "Other"), "reqs": cnt})
        total += cnt
    if total <= 0 or total != expected_total:
        return None
    parsed.sort(key=lambda item: item["reqs"], reverse=True)
    return parsed, expected_total


def _shield_edge_rollup_windows(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
    *,
    window_rows: float | None = _NET_UNSET,
) -> tuple[bool, tuple[tuple[int, int], ...] | None]:
    """Return ``(no_shields, active_windows)`` from ``dimension IN ('cache', 'edge')`` rollups.

    A bucket is skipped only when ``cache_rows > 0``, ``edge_false_rows == 0``, and both
    ``edge_true_rows`` and ``total_edge_rows`` equal ``cache_rows``. Partial, legacy, missing,
    or unexpected-value buckets stay in ``active_windows``; coverage ``>= 50%`` returns ``None``.
    """
    if start is None or end is None:
        return False, None
    from backend.high_scale.aggregate_query import _is_partial_minute_window

    if _is_partial_minute_window(start, end):
        return False, None
    start_utc, end_utc = ensure_utc(start), ensure_utc(end)
    if start_utc >= end_utc:
        return False, None
    resolved_window_rows = (
        _hs_window_rows_from_aggregates(client, service_id, start, end) if window_rows is _NET_UNSET else window_rows
    )
    if resolved_window_rows is None or resolved_window_rows <= 0:
        return False, None
    expected_total = int(resolved_window_rows)
    counts_sql = (
        "sumIf(request_count, dimension = 'cache') AS cache_rows, "
        "sumIf(request_count, dimension = 'edge' AND value = 'true') AS edge_true_rows, "
        "sumIf(request_count, dimension = 'edge' AND value = 'false') AS edge_false_rows, "
        "sumIf(request_count, dimension = 'edge') AS total_edge_rows"
    )
    hourly_inner = f"toUInt32(toUnixTimestamp(bucket_start)) AS bucket_ts, toUInt16(3600) AS bucket_s, {counts_sql}"
    minute_inner = f"toUInt32(toUnixTimestamp(bucket_start)) AS bucket_ts, toUInt16(60) AS bucket_s, {counts_sql}"
    direct_inner = (
        f"toUInt32(toUnixTimestamp(toStartOfHour(bucket_start))) AS bucket_ts, toUInt16(3600) AS bucket_s, {counts_sql}"
        if (end_utc - start_utc).total_seconds() > 86400.0
        else minute_inner
    )
    rows = _execute_request_aggregate_rollup(
        client,
        service_id,
        start,
        end,
        outer_select=(
            "bucket_ts, max(bucket_s) AS bucket_s, "
            "sum(cache_rows) AS cache_rows, "
            "sum(edge_true_rows) AS edge_true_rows, "
            "sum(edge_false_rows) AS edge_false_rows, "
            "sum(total_edge_rows) AS total_edge_rows"
        ),
        inner_select=hourly_inner,
        edge_inner_select=minute_inner,
        direct_inner_select=direct_inner,
        where="dimension IN ('cache', 'edge')",
        group_by="bucket_ts",
        order_by="bucket_ts",
        comment="hs_network:shield_edge_rollup",
    )
    if not rows:
        return False, None
    start_ts = _to_utc_epoch_s(start_utc)
    end_ceil_ts = _to_utc_epoch_s(end_utc) + (1 if end_utc.microsecond else 0)
    span_s = end_ceil_ts - start_ts
    if span_s <= 0:
        return False, None
    total_cache = 0
    total_edge_true = 0
    total_edge_false = 0
    total_edge = 0
    raw_active: list[tuple[int, int]] = []
    for row in rows:
        bucket_ts = _strict_nonneg_int(row.get("bucket_ts"))
        bucket_s = _strict_nonneg_int(row.get("bucket_s"))
        cache_rows = _strict_nonneg_int(row.get("cache_rows"))
        edge_true = _strict_nonneg_int(row.get("edge_true_rows"))
        edge_false = _strict_nonneg_int(row.get("edge_false_rows"))
        edge_total = _strict_nonneg_int(row.get("total_edge_rows"))
        if (
            bucket_ts is None
            or bucket_ts <= 0
            or bucket_s not in (60, 3600)
            or cache_rows is None
            or edge_true is None
            or edge_false is None
            or edge_total is None
        ):
            return False, None
        total_cache += cache_rows
        total_edge_true += edge_true
        total_edge_false += edge_false
        total_edge += edge_total
        if cache_rows == 0 and edge_total == 0:
            continue
        if edge_false == 0 and cache_rows > 0 and edge_true == cache_rows and edge_total == cache_rows:
            continue
        lo = max(start_ts, bucket_ts)
        hi = min(end_ceil_ts, bucket_ts + bucket_s)
        if hi > lo:
            raw_active.append((lo, hi))
    if total_cache != expected_total:
        return False, None
    if total_edge_false == 0 and total_edge_true == expected_total and total_edge == expected_total and not raw_active:
        return True, None
    if not raw_active:
        return False, None
    raw_active.sort()
    merged: list[tuple[int, int]] = []
    for lo, hi in raw_active:
        if merged and lo <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
        else:
            merged.append((lo, hi))
    collapsed = _collapse_shield_windows(merged)
    covered_s = sum(hi - lo for lo, hi in collapsed)
    if covered_s <= 0 or covered_s * 2 >= span_s:
        return False, None
    return False, collapsed


def _hs_estimated_window_rows(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
    *,
    query_aggregates: bool = False,
    window_rows_fn: Callable[[], float | None] | None = None,
) -> float | None:
    if start is None or end is None:
        return None
    if query_aggregates and service_id and is_real_clickhouse_client(client):
        rollup_rows = (
            window_rows_fn()
            if window_rows_fn is not None
            else _hs_window_rows_from_aggregates(client, service_id, start, end)
        )
        if rollup_rows is not None:
            return rollup_rows
    try:
        from backend.high_scale.dashboard import _header_metrics_cache

        cached = _header_metrics_cache.get_stale((service_id, client_cache_token(client)))
        if not cached:
            return None
        req_info = cached.get("request") or {}
        total_rows = int(req_info.get("total_rows") or 0)
        earliest_raw = req_info.get("earliest_log_at")
        latest_raw = req_info.get("latest_log_at")
        if total_rows <= 0 or not earliest_raw or not latest_raw:
            return None
        earliest_dt = datetime.fromisoformat(str(earliest_raw).replace("Z", "+00:00"))
        latest_dt = datetime.fromisoformat(str(latest_raw).replace("Z", "+00:00"))
        total_span_s = max(1.0, (latest_dt - earliest_dt).total_seconds())
        win_span_s = max(1.0, (end - start).total_seconds())
        return total_rows * min(1.0, win_span_s / total_span_s)
    except Exception:
        return None


def _hs_effective_network_stride(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
    *,
    respect_pytest: bool = False,
    window_rows_fn: Callable[[], float | None] | None = None,
) -> int:
    span_s = (end - start).total_seconds() if start is not None and end is not None else 0.0
    stride = _network_sample_stride(span_s) if (not respect_pytest or not os.getenv("PYTEST_CURRENT_TEST")) else 1
    if stride >= _NETWORK_ROW_SAMPLE_TIERS[-1] and span_s > 86400.0:
        return stride
    est_rows = _hs_estimated_window_rows(
        client, service_id, start, end, query_aggregates=True, window_rows_fn=window_rows_fn
    )
    if est_rows is not None:
        row_stride = _network_row_count_stride(est_rows)
        if row_stride > 1:
            stride = max(stride, row_stride)
        elif stride > 1 and span_s <= 86400.0:
            stride = 1
    if start is not None and end is not None and span_s <= stride:
        return 1
    return stride


def _hs_window_small_enough_for_exact(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
    *,
    max_rows: int = _HS_EXACT_MAX_ROWS,
    max_span_s: float = 86400.0,
    query_aggregates: bool = True,
) -> bool:
    if start is None or end is None or (end - start).total_seconds() > max_span_s:
        return False
    est_rows = _hs_estimated_window_rows(client, service_id, start, end, query_aggregates=query_aggregates)
    return est_rows is not None and est_rows <= max_rows


def _network_dim_sample_stride(span_s: float) -> int:
    if span_s >= 1_728_000:
        return 20
    if span_s >= 1_209_600:
        return 10
    if span_s > 604_800:
        return 5
    return 1


def _network_approximation(sample_stride: int | float, *, approximate_quantiles: bool) -> dict[str, Any]:
    notes: list[str] = []
    if approximate_quantiles:
        notes.append("RTT percentiles use approximate quantiles.")
    if sample_stride > 1:
        stride_txt = (
            str(int(round(sample_stride)))
            if abs(sample_stride - round(sample_stride)) < 1e-6
            else f"{sample_stride:.2f}"
        )
        notes.append(
            f"Request counts are sampled at 1/{stride_txt} and scaled; health metrics are estimated from that sample."
        )
    if not notes:
        return {"_approx": False}
    return {
        "_approx": True,
        "_approx_note": " ".join(notes),
    }


def _network_dim_time_sample_clause(
    stride: int,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
) -> tuple[str, int | float]:
    """Monotonic minute-aligned `bucket_start` PK disjunction for `network_minute_dimensions`."""
    if stride <= 1 or start is None or end is None:
        return "", 1
    start_ts, end_ts = _to_utc_epoch_s(start), _to_utc_epoch_s(end)
    first_min = ((start_ts + 59) // 60) * 60
    last_min = (end_ts // 60) * 60
    total_mins = (last_min - first_min) // 60
    if total_mins <= stride * 2:
        return "", 1
    sampled_mins = max(1, total_mins // stride)
    n_win = min(16, sampled_mins)
    start_min = first_min // 60
    end_min = last_min // 60
    base_w, rem_w = divmod(sampled_mins, n_win)
    step_m = total_mins // n_win
    windows: list[tuple[int, int]] = []
    actual_mins = 0
    for i in range(n_win):
        slot_lo = start_min + i * step_m
        slot_hi = end_min if i == n_win - 1 else start_min + (i + 1) * step_m
        w_mins = min(base_w + (1 if i < rem_w else 0), slot_hi - slot_lo)
        if w_mins <= 0:
            continue
        slack = (slot_hi - slot_lo) - w_mins
        offset = ((i * 13) % 24) * slack // 24 if slack > 0 else 0
        lo_m = slot_lo + offset
        hi_m = lo_m + w_mins
        windows.append((lo_m * 60, hi_m * 60))
        actual_mins += w_mins
    if not windows or actual_mins <= 0:
        return "", 1
    raw_scale = total_mins / actual_mins
    scale: int | float = int(round(raw_scale)) if abs(raw_scale - round(raw_scale)) < 1e-6 else round(raw_scale, 4)
    return f" AND {pk_range_or_expr(windows, column='bucket_start')}", scale


def _burst_ordinal_fallback_stride(span_s: float, stride: int) -> int:
    """Intermediate ordinal stride when a PK time-window sample misses concentrated bursts."""
    return min(stride, 10) if stride > 1 and span_s > stride else 1


_ACTIVE_MIN_MAX_WINDOWS = 64
_ACTIVE_MIN_MAX_ROWS = 2048


def _hs_active_minute_pk_clause(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
) -> str:
    """Return monotonic active-minute PK bounds from request aggregates, or ``''`` to fall back to a full scan."""
    if start is None or end is None:
        return ""
    start_utc, end_utc = ensure_utc(start), ensure_utc(end)
    if start_utc >= end_utc:
        return ""
    start_min = start_utc.replace(second=0, microsecond=0)
    end_floor = end_utc.replace(second=0, microsecond=0)
    end_min = end_floor if end_floor == end_utc else end_floor + timedelta(minutes=1)
    if start_min >= end_min:
        return ""
    agg_table = request_aggregates_read_table()
    try:
        agg_fence = visible_publication_fence_sql("request_aggregate", client=client, service_id=service_id)
        sql = (
            "/* hs_network:active_minutes */ "
            "SELECT count() AS active_mins, "
            "min(toUInt32(toUnixTimestamp(bucket_start))) AS min_ts, "
            "max(toUInt32(toUnixTimestamp(bucket_start))) AS max_ts, "
            f"arraySort(groupArray({_ACTIVE_MIN_MAX_ROWS})(toUInt32(toUnixTimestamp(bucket_start)))) AS mins "
            "FROM ("
            f"SELECT bucket_start FROM {agg_table} "
            "PREWHERE service_id={service_id:String} "
            "AND bucket_start >= {start_min:DateTime64(3)} AND bucket_start < {end_min:DateTime64(3)} "
            "AND dimension='cache' "
            f"WHERE {agg_fence} "
            "GROUP BY bucket_start HAVING sum(request_count) > 0"
            ")"
        )
        rows = client.execute(
            sql,
            {"service_id": service_id, "start_min": start_min, "end_min": end_min},
        )
    except Exception:
        return ""
    if not rows:
        return ""
    row0 = rows[0]
    active_mins = _strict_nonneg_int(row0.get("active_mins"))
    if not active_mins:
        return ""
    start_ts = _to_utc_epoch_s(start_utc)
    end_ceil_ts = _to_utc_epoch_s(end_utc) + (1 if end_utc.microsecond else 0)
    raw_mins = row0.get("mins")
    spans: list[tuple[int, int]] = []
    if active_mins <= _ACTIVE_MIN_MAX_ROWS and isinstance(raw_mins, (list, tuple)) and len(raw_mins) == active_mins:
        parsed_mins: list[int] = []
        for raw_m in raw_mins:
            m_ts = _strict_nonneg_int(raw_m)
            if m_ts is None:
                parsed_mins = []
                break
            parsed_mins.append(m_ts)
        if parsed_mins:
            for m_ts in sorted(set(parsed_mins)):
                lo = max(start_ts, m_ts)
                hi = min(end_ceil_ts, m_ts + 60)
                if hi <= lo:
                    continue
                if spans and lo <= spans[-1][1]:
                    spans[-1] = (spans[-1][0], max(spans[-1][1], hi))
                else:
                    spans.append((lo, hi))
            while len(spans) > _ACTIVE_MIN_MAX_WINDOWS:
                best_idx = min(range(len(spans) - 1), key=lambda idx: spans[idx + 1][0] - spans[idx][1])
                spans[best_idx : best_idx + 2] = [(spans[best_idx][0], spans[best_idx + 1][1])]
    if not spans:
        min_ts = _strict_nonneg_int(row0.get("min_ts"))
        max_ts = _strict_nonneg_int(row0.get("max_ts"))
        if min_ts is None or max_ts is None or max_ts < min_ts:
            return ""
        lo = max(start_ts, min_ts)
        hi = min(end_ceil_ts, max_ts + 60)
        if hi <= lo:
            return ""
        spans = [(lo, hi)]
    if spans == [(start_ts, end_ceil_ts)]:
        return ""
    return _pk_range_or_clause(spans)


def _build_active_slices_from_buckets(
    buckets: Sequence[tuple[int, int, int]],
    *,
    max_rows: int = _HS_EXACT_MAX_ROWS,
    max_slices: int = _ACTIVE_SLICE_MAX_WINDOWS,
) -> tuple[str, float]:
    """Return bounded monotonic PK ranges covering active traffic (exact if ``<= max_rows``, else stratified)."""
    active = [(lo, hi, cnt) for lo, hi, cnt in buckets if hi > lo and cnt > 0]
    total_rows = sum(cnt for _, _, cnt in active)
    if total_rows <= 0:
        return "", 1.0
    if total_rows <= max_rows:
        spans: list[tuple[int, int]] = []
        for lo, hi, _cnt in active:
            if spans and lo <= spans[-1][1]:
                spans[-1] = (spans[-1][0], max(spans[-1][1], hi))
            else:
                spans.append((lo, hi))
        while len(spans) > max_slices:
            best_idx = min(range(len(spans) - 1), key=lambda idx: spans[idx + 1][0] - spans[idx][1])
            spans[best_idx : best_idx + 2] = [(spans[best_idx][0], spans[best_idx + 1][1])]
        return _pk_range_or_clause(spans), 1.0

    cum_ends: list[int] = []
    running = 0
    for _, _, cnt in active:
        running += cnt
        cum_ends.append(running)
    n_strata = min(max_slices, len(active))
    stratum_budget = max(1.0, float(max_rows)) / n_strata
    budget_by_idx: dict[int, float] = {}
    for s_idx in range(n_strata):
        pos = (s_idx + 0.5) * total_rows / n_strata
        b_idx = min(len(active) - 1, bisect.bisect_right(cum_ends, pos))
        budget_by_idx[b_idx] = budget_by_idx.get(b_idx, 0.0) + stratum_budget

    windows: list[tuple[int, int]] = []
    sampled_est = 0.0
    for b_idx, budget in sorted(budget_by_idx.items()):
        lo, hi, cnt = active[b_idx]
        dur = hi - lo
        frac = min(1.0, budget / cnt)
        w_dur = max(1, min(dur, int(round(dur * frac))))
        slack = dur - w_dur
        offset = ((b_idx * 13) % 24) * slack // 24 if slack > 0 else 0
        w_lo, w_hi = lo + offset, lo + offset + w_dur
        if windows and w_lo <= windows[-1][1]:
            windows[-1] = (windows[-1][0], max(windows[-1][1], w_hi))
        else:
            windows.append((w_lo, w_hi))
        sampled_est += cnt * (w_dur / dur)
    if not windows or sampled_est <= 0.0:
        return "", 1.0
    raw_scale = total_rows / sampled_est
    scale = round(raw_scale) if abs(raw_scale - round(raw_scale)) < 1e-6 else round(raw_scale, 4)
    return _pk_range_or_clause(windows), float(max(1.0, scale))


def _hs_active_slice_pk_clause(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
    *,
    max_rows: int = _HS_EXACT_MAX_ROWS,
    max_slices: int = _ACTIVE_SLICE_MAX_WINDOWS,
) -> tuple[str, float]:
    """Query request aggregates for bounded monotonic PK ranges covering active traffic across large spans."""
    if start is None or end is None:
        return "", 1.0
    start_utc, end_utc = ensure_utc(start), ensure_utc(end)
    if start_utc >= end_utc:
        return "", 1.0
    span_s = (end_utc - start_utc).total_seconds()
    use_hourly = span_s > 48 * 3600
    bucket_w = 3600 if use_hourly else 60
    bucket_expr = "toStartOfHour(bucket_start)" if use_hourly else "bucket_start"
    start_min = start_utc.replace(second=0, microsecond=0)
    end_floor = end_utc.replace(second=0, microsecond=0)
    end_min = end_floor if end_floor == end_utc else end_floor + timedelta(minutes=1)
    if start_min >= end_min:
        return "", 1.0
    agg_table = request_aggregates_read_table()
    try:
        agg_fence = visible_publication_fence_sql("request_aggregate", client=client, service_id=service_id)
        sql = (
            "/* hs_network:active_slices */ "
            f"SELECT toUInt32(toUnixTimestamp({bucket_expr})) AS bucket_ts, "
            "toUInt64(sum(request_count)) AS row_count "
            f"FROM {agg_table} "
            "PREWHERE service_id={service_id:String} "
            "AND bucket_start >= {start_min:DateTime64(3)} AND bucket_start < {end_min:DateTime64(3)} "
            "AND dimension='cache' "
            f"WHERE {agg_fence} "
            "GROUP BY bucket_ts HAVING row_count > 0 "
            "ORDER BY bucket_ts ASC"
        )
        rows = client.execute(sql, {"service_id": service_id, "start_min": start_min, "end_min": end_min})
    except Exception:
        return "", 1.0
    if not rows:
        return "", 1.0
    start_ts = _to_utc_epoch_s(start_utc)
    end_ceil_ts = _to_utc_epoch_s(end_utc) + (1 if end_utc.microsecond else 0)
    buckets: list[tuple[int, int, int]] = []
    for row in rows:
        b_ts = _strict_nonneg_int(row.get("bucket_ts"))
        cnt = _strict_nonneg_int(row.get("row_count"))
        if b_ts is None or cnt is None or cnt <= 0:
            continue
        lo = max(start_ts, b_ts)
        hi = min(end_ceil_ts, b_ts + bucket_w)
        if hi > lo:
            buckets.append((lo, hi, cnt))
    if not buckets:
        return "", 1.0
    buckets.sort()
    win_key_info = _window_rows_cache_key(client, service_id, start_utc, end_utc)
    if win_key_info is not None:
        _window_rows_cache[win_key_info[0]] = float(sum(cnt for _, _, cnt in buckets))
    return _build_active_slices_from_buckets(buckets, max_rows=max_rows, max_slices=max_slices)


def _network_time_sample_windows(stride: int, *, start: datetime, end: datetime) -> list[tuple[int, int]]:
    """Return disjoint ``[lo, hi)`` UTC epoch-second windows sampling ~1/``stride`` of ``[start, end)``."""
    if stride <= 1:
        return []
    start_ts, end_ts = _to_utc_epoch_s(start), _to_utc_epoch_s(end)
    span_s = end_ts - start_ts
    if span_s <= stride:
        return []
    target_sampled_s = max(1, span_s // stride)
    if target_sampled_s >= 120:
        n_windows = min(16, max(1, target_sampled_s // 120))
        base_w, rem_w = max(1, target_sampled_s // n_windows), 0
    elif span_s >= 120 and target_sampled_s >= 4:
        # Spread sub-120s samples across the window so a quiet leading edge does not trigger a full-scan fallback.
        n_windows = min(16, max(2, min(span_s // 60, target_sampled_s // 4)))
        base_w, rem_w = divmod(target_sampled_s, n_windows)
    else:
        n_windows = 1
        base_w, rem_w = target_sampled_s, 0
    step_s = span_s // n_windows
    windows: list[tuple[int, int]] = []
    for i in range(n_windows):
        slot_lo = start_ts + i * step_s
        slot_hi = end_ts if i == n_windows - 1 else start_ts + (i + 1) * step_s
        slot_dur = slot_hi - slot_lo
        w_dur = min(base_w + (1 if i < rem_w else 0), slot_dur)
        if w_dur <= 0:
            continue
        slack = slot_dur - w_dur
        offset = ((i * 13) % 24) * slack // 24 if slack > 0 else 0
        windows.append((slot_lo + offset, slot_lo + offset + w_dur))
    return windows


def _pad_and_merge_windows(
    windows: list[tuple[int, int]], *, pad_s: int, min_ts: int, max_ts: int
) -> list[tuple[int, int]]:
    merged: list[tuple[int, int]] = []
    for lo, hi in windows:
        p_lo, p_hi = max(min_ts, lo - pad_s), min(max_ts, hi + pad_s)
        if p_hi <= p_lo:
            continue
        if merged and p_lo <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], p_hi))
        else:
            merged.append((p_lo, p_hi))
    return merged


_SCATTER_TARGET_MULTIPLIER = 16
_SCATTER_COLD_MAX_SLICE_S = 30
# Accept a multi-slice scatter well below _SCATTER_SAMPLE so an idle slot
# under LIMIT per_slice BY _sl doesn't trigger a redundant baseline retry.
_SCATTER_SUFFICIENT_ROWS = 250


def _scatter_time_slices(
    start: datetime | None,
    end: datetime | None,
    *,
    max_slices: int = 16,
    est_rows: float | None = None,
    target_rows: int | None = None,
    cap_cold: bool = True,
) -> list[tuple[int, int]]:
    """Return disjoint PK-ordered ``[lo, hi)`` slices spread deterministically across ``[start, end)``."""
    if start is None or end is None:
        return []
    start_ts, end_ts = _to_utc_epoch_s(start), _to_utc_epoch_s(end)
    span_s = end_ts - start_ts
    if span_s < 2:
        return []
    n_slices = min(max_slices, max(1, span_s // 60))
    if n_slices <= 1:
        return []
    scatter_stride = 16 if span_s <= 86400 else 64
    step_s = span_s // n_slices
    frac: float | None = None
    if est_rows is not None and math.isfinite(est_rows) and est_rows > 0:
        eff_target = _SCATTER_SAMPLE * _SCATTER_TARGET_MULTIPLIER if target_rows is None else target_rows
        frac = min(1.0, max(0.0, float(eff_target) / float(est_rows)))
    windows: list[tuple[int, int]] = []
    for i in range(n_slices):
        slot_lo = start_ts + i * step_s
        slot_hi = end_ts if i == n_slices - 1 else start_ts + (i + 1) * step_s
        slot_dur = slot_hi - slot_lo
        if frac is not None:
            w_dur = max(1, min(slot_dur, int(math.ceil(slot_dur * frac))))
        elif cap_cold:
            w_dur = max(1, min(slot_dur, slot_dur // scatter_stride, _SCATTER_COLD_MAX_SLICE_S))
        else:
            w_dur = max(1, min(slot_dur, slot_dur // scatter_stride))
        slack = slot_dur - w_dur
        offset = ((i * 13) % 24) * slack // 24 if slack > 0 else 0
        windows.append((slot_lo + offset, slot_lo + offset + w_dur))
    return windows


def _scatter_est_rows(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
    *,
    has_filters: bool = False,
) -> float | None:
    cached = _cached_window_rows(client, service_id, start, end)
    if cached is not None and math.isfinite(cached) and cached >= 0:
        if has_filters and cached > _SCATTER_SAMPLE * 2:
            return None
        return cached
    if has_filters:
        return None
    return None


def _run_network_quality_scatter(
    service: HighScaleService,
    start: datetime | None,
    end: datetime | None,
    filters: Any,
    *,
    table: str,
) -> list[dict[str, Any]]:
    is_real_ch = is_real_clickhouse_client(service.client)
    filter_sql, filter_params = _filter_clause(service.service_id, filters, table=table)
    rtt_expr = _rtt_expr(table)
    ttfb_expr = _ttfb_expr(table)
    base_where = _base_where(table)
    rtt_prewhere_cond = _rtt_prewhere_cond(table)
    ttfb_prewhere_cond = _ttfb_prewhere_cond(table)
    params = {"service_id": service.service_id, "start": start, "end": end, **filter_params}
    if not is_real_ch:
        scatter_sql = _ch_fact_query(
            f"{rtt_expr} / 1000.0 AS rtt_ms, {ttfb_expr} * 1000.0 AS ttfb_ms, "
            "if(custom_fields['cache'] = '', 'UNKNOWN', custom_fields['cache']) AS cache_state",
            f"{_rtt_filter(table)}{filter_sql} AND {ttfb_expr} > 0",
            order_by="cityHash64(event_id)",
            limit=_SCATTER_SAMPLE,
            table=table,
        )
        return service.client.execute(scatter_sql, params)

    def _scatter_query(sample_clause: str, *, limit: int = _SCATTER_SAMPLE) -> str:
        return (
            f"SELECT {rtt_expr} / 1000.0 AS rtt_ms, {ttfb_expr} * 1000.0 AS ttfb_ms, "
            "if(custom_fields['cache'] = '', 'UNKNOWN', custom_fields['cache']) AS cache_state "
            f"FROM {table} PREWHERE {base_where}{filter_sql}{sample_clause} "
            f"AND {rtt_prewhere_cond} "
            f"AND {ttfb_prewhere_cond} "
            f"WHERE {rtt_expr} > 0 AND {ttfb_expr} > 0 LIMIT {limit}"
        )

    def _subtract_intervals(base: list[tuple[int, int]], covered: list[tuple[int, int]]) -> list[tuple[int, int]]:
        out: list[tuple[int, int]] = []
        for lo, hi in base:
            segs = [(lo, hi)]
            for c_lo, c_hi in covered:
                nxt: list[tuple[int, int]] = []
                for s_lo, s_hi in segs:
                    if c_hi <= s_lo or c_lo >= s_hi:
                        nxt.append((s_lo, s_hi))
                    else:
                        if s_lo < c_lo:
                            nxt.append((s_lo, c_lo))
                        if c_hi < s_hi:
                            nxt.append((c_hi, s_hi))
                segs = nxt
                if not segs:
                    break
            out.extend(segs)
        return out

    def _sliced_query(slices: list[tuple[int, int]], *, sample_limit: int = _SCATTER_SAMPLE) -> str:
        per_slice = max(1, (sample_limit + len(slices) - 1) // len(slices))
        slice_expr = (
            "multiIf("
            + ", ".join(
                f"event_timestamp >= toDateTime({s}, 'UTC') AND event_timestamp < toDateTime({e}, 'UTC'), {idx}"
                for idx, (s, e) in enumerate(slices)
            )
            + f", {len(slices)})"
        )
        return (
            "SELECT rtt_ms, ttfb_ms, cache_state FROM ("
            f"SELECT {rtt_expr} / 1000.0 AS rtt_ms, {ttfb_expr} * 1000.0 AS ttfb_ms, "
            "if(custom_fields['cache'] = '', 'UNKNOWN', custom_fields['cache']) AS cache_state, "
            f"{slice_expr} AS _sl "
            f"FROM {table} PREWHERE {base_where}{filter_sql}{_pk_range_or_clause(slices)} "
            f"AND {rtt_prewhere_cond} "
            f"AND {ttfb_prewhere_cond} "
            f"WHERE {rtt_expr} > 0 AND {ttfb_expr} > 0 "
            f"LIMIT {per_slice} BY _sl) "
            f"LIMIT {sample_limit}"
        )

    est_rows = _scatter_est_rows(service.client, service.service_id, start, end, has_filters=bool(filter_sql))
    if est_rows is not None and est_rows <= _SCATTER_SAMPLE * 2:
        return service.client.execute(_scatter_query(""), params)

    slices = _scatter_time_slices(start, end, est_rows=est_rows)
    if slices:
        fast_rows = list(service.client.execute(_sliced_query(slices), params))
        if len(fast_rows) >= _SCATTER_SUFFICIENT_ROWS:
            return fast_rows
        if est_rows is not None:
            baseline_slices = _scatter_time_slices(start, end, cap_cold=False)
            extra_slices = _subtract_intervals(baseline_slices, slices)
            if extra_slices:
                need = max(1, _SCATTER_SAMPLE - len(fast_rows))
                extra_rows = list(service.client.execute(_sliced_query(extra_slices, sample_limit=need), params))
                combined = (fast_rows + extra_rows)[:_SCATTER_SAMPLE]
                if len(combined) >= 50:
                    return combined
            elif len(fast_rows) >= 50:
                return fast_rows
        elif len(fast_rows) >= 50:
            return fast_rows
    return service.client.execute(_scatter_query(""), params)


def _network_time_sample_clause(
    stride: int,
    *,
    bucket_seconds: int | None = None,
    start: datetime | None = None,
    end: datetime | None = None,
) -> str:
    """Granule- and partition-skipping primary-key time-window sample clause for ClickHouse PREWHERE.

    `request_facts` is partitioned by `toYYYYMMDD(event_timestamp)` and ordered by
    `(service_id, toStartOfHour(event_timestamp), event_timestamp)` (or `(service_id, event_timestamp, event_id)`).
    Modulo predicates like `intDiv(toUnixTimestamp(event_timestamp), 30) % stride = 0` or
    `line_ordinal % stride = 0` are non-monotonic so ClickHouse's `KeyCondition` cannot prune
    partitions or granules and still scans 100% of rows. Explicit `(event_timestamp >= ... AND
    event_timestamp < ...)` range disjunctions are monotonic on the primary key and let
    ClickHouse skip ~(1 - 1/stride) of granules before reading `_cf_*` columns.
    """
    if stride <= 1:
        return ""
    if start is None or end is None:
        if bucket_seconds is not None:
            if bucket_seconds < stride:
                return f" AND line_ordinal % {stride} = 0"
            chunk_s = max(1, min(30, bucket_seconds // stride))
        else:
            chunk_s = 30
        return f" AND intDiv(toUnixTimestamp(event_timestamp), {chunk_s}) % {stride} = 0"

    start_ts, end_ts = _to_utc_epoch_s(start), _to_utc_epoch_s(end)
    span_s = end_ts - start_ts
    if span_s <= stride:
        return ""

    if bucket_seconds is not None:
        first_b = (start_ts // bucket_seconds) * bucket_seconds
        last_b = ((end_ts - 1) // bucket_seconds) * bucket_seconds
        n_buckets = ((last_b - first_b) // bucket_seconds) + 1
        if bucket_seconds >= stride and n_buckets <= 25:
            windows: list[tuple[int, int]] = []
            for idx in range(n_buckets):
                b_lo = max(start_ts, first_b + idx * bucket_seconds)
                b_hi = min(end_ts, first_b + (idx + 1) * bucket_seconds)
                b_dur = b_hi - b_lo
                if b_dur < stride:
                    continue
                win_s = max(1, b_dur // stride)
                slack = b_dur - win_s
                offset = ((idx * 13) % 60) * slack // 60 if slack > 0 else 0
                windows.append((b_lo + offset, b_lo + offset + win_s))
            return _pk_range_or_clause(windows) if windows else ""
        if span_s <= 86400:
            return f" AND line_ordinal % {stride} = 0"
        if n_buckets <= 1000 and (pk_stride := math.gcd(bucket_seconds, stride)) > 1:
            win_s = bucket_seconds // pk_stride
            ord_stride = stride // pk_stride
            slots: list[str] = []
            for idx in range(n_buckets):
                b_lo = max(start_ts, first_b + idx * bucket_seconds)
                b_hi = min(end_ts, first_b + (idx + 1) * bucket_seconds)
                aligned_lo = ((b_lo + win_s - 1) // win_s) * win_s
                n_slots = (b_hi - aligned_lo) // win_s
                if n_slots >= 1:
                    slot_ts = aligned_lo + ((idx * 13) % n_slots) * win_s
                elif b_hi > b_lo:
                    slot_ts = (b_lo // win_s) * win_s
                else:
                    continue
                slots.append(f"toDateTime({slot_ts}, 'UTC')")
            if slots:
                ord_sql = f" AND line_ordinal % {ord_stride} = 0" if ord_stride > 1 else ""
                return (
                    f" AND toStartOfInterval(event_timestamp, INTERVAL {win_s} SECOND) IN ({', '.join(slots)}){ord_sql}"
                )

    windows = _network_time_sample_windows(stride, start=start, end=end)
    return _pk_range_or_clause(windows) if windows else ""


_BUDGETED_MAX_WINDOWS = 64


def _n_buckets_for_clause(start: datetime, end: datetime, bucket_seconds: int) -> int:
    if bucket_seconds <= 0:
        return 0
    start_ts, end_ts = _to_utc_epoch_s(start), _to_utc_epoch_s(end)
    if end_ts <= start_ts:
        return 0
    first_b = (start_ts // bucket_seconds) * bucket_seconds
    last_b = ((end_ts - 1) // bucket_seconds) * bucket_seconds
    return ((last_b - first_b) // bucket_seconds) + 1


def _active_seconds_slice(
    segments: list[tuple[int, int, float]],
    offset_s: int,
    length_s: int,
) -> list[tuple[int, int]]:
    out: list[tuple[int, int]] = []
    remaining = length_s
    skip = offset_s
    for lo, hi, _cnt in segments:
        dur = hi - lo
        if skip >= dur:
            skip -= dur
            continue
        start_s = lo + skip
        skip = 0
        take = min(remaining, hi - start_s)
        if take > 0:
            if out and start_s <= out[-1][1]:
                out[-1] = (out[-1][0], max(out[-1][1], start_s + take))
            else:
                out.append((start_s, start_s + take))
            remaining -= take
            if remaining <= 0:
                break
    return out


def _stratum_sample(
    segments: list[tuple[int, int, float]],
    seed: int,
    p_time: float,
) -> tuple[list[tuple[int, int]], float, float]:
    s_dur = sum(hi - lo for lo, hi, _ in segments)
    s_rows = sum(cnt for _, _, cnt in segments)
    if s_dur <= 0:
        return [], 0.0, 0.0
    win_s = min(s_dur, int(math.floor(s_dur * p_time + 1e-9)))
    if win_s <= 0:
        return [], 0.0, s_rows * p_time
    slack = s_dur - win_s
    offset = ((seed * 13) % 60) * slack // 60 if slack > 0 else 0
    chosen = _active_seconds_slice(segments, offset, win_s)
    est = 0.0
    for w_lo, w_hi in chosen:
        for lo, hi, cnt in segments:
            ov = min(w_hi, hi) - max(w_lo, lo)
            if ov > 0:
                est += ov * (cnt / (hi - lo))
    return chosen, est, s_rows * p_time


def _merge_sorted_windows(windows: list[tuple[int, int]]) -> list[tuple[int, int]]:
    if not windows:
        return []
    ordered = sorted(windows)
    merged = [ordered[0]]
    for lo, hi in ordered[1:]:
        if lo <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
        else:
            merged.append((lo, hi))
    return merged


def _network_budgeted_sample_clause(
    stride: int,
    *,
    bucket_seconds: int | None = None,
    start: datetime | None = None,
    end: datetime | None = None,
    minute_counts: Mapping[int, int] | None = None,
    max_rows: int = _HS_EXACT_MAX_ROWS,
) -> tuple[str, float]:
    """Density-stratified PK range clause with uniform inclusion probability across active buckets."""
    fallback_stride = float(max(1, stride))
    if bucket_seconds is None or bucket_seconds <= 0 or start is None or end is None or not minute_counts:
        clause = _network_time_sample_clause(stride, bucket_seconds=bucket_seconds, start=start, end=end)
        return clause, (fallback_stride if clause else 1.0)
    start_ts, end_ts = _to_utc_epoch_s(start), _to_utc_epoch_s(end)
    span_s = end_ts - start_ts
    n_buckets = _n_buckets_for_clause(start, end, bucket_seconds)
    if span_s <= 0 or span_s > 86400 or n_buckets <= 0 or n_buckets > 25 or max_rows <= 0:
        clause = _network_time_sample_clause(stride, bucket_seconds=bucket_seconds, start=start, end=end)
        return clause, (fallback_stride if clause else 1.0)
    if span_s <= max(1, stride):
        return "", 1.0

    first_b = (start_ts // bucket_seconds) * bucket_seconds
    by_bucket: dict[int, list[tuple[int, int, float]]] = {}
    r_total = 0.0
    for raw_m_ts, raw_cnt in sorted(minute_counts.items()):
        m_cnt = int(raw_cnt)
        if m_cnt <= 0:
            continue
        m_lo = max(start_ts, int(raw_m_ts))
        m_hi = min(end_ts, int(raw_m_ts) + 60)
        if m_hi <= m_lo:
            continue
        idx_lo = (m_lo - first_b) // bucket_seconds
        idx_hi = ((m_hi - 1) - first_b) // bucket_seconds
        for idx in range(idx_lo, idx_hi + 1):
            b_lo = max(start_ts, first_b + idx * bucket_seconds)
            b_hi = min(end_ts, first_b + (idx + 1) * bucket_seconds)
            ov_lo = max(m_lo, b_lo)
            ov_hi = min(m_hi, b_hi)
            if ov_hi <= ov_lo:
                continue
            w_cnt = float(m_cnt) * (ov_hi - ov_lo) / 60.0
            by_bucket.setdefault(idx, []).append((ov_lo, ov_hi, w_cnt))
            r_total += w_cnt
    if r_total <= 0.0 or not by_bucket:
        clause = _network_time_sample_clause(stride, bucket_seconds=bucket_seconds, start=start, end=end)
        return clause, (fallback_stride if clause else 1.0)

    p = min(1.0, 1.0 / max(1, stride), max_rows / r_total)
    if p >= 1.0:
        return "", 1.0

    # Quantize time sampling to k/60 so every full active minute shares identical inclusion probability.
    if p * 60.0 + 1e-9 >= 1.0:
        ord_stride = 1
        k = int(math.floor(p * 60.0 + 1e-9))
        if k >= 60:
            return "", 1.0
        p_time = k / 60.0
    else:
        ord_stride = max(2, math.ceil((1.0 / 60.0) / p - 1e-12))
        k = 1
        p_time = 1.0 / 60.0

    strata: list[tuple[int, list[tuple[int, int, float]]]] = [
        (b_idx, sorted(segs)) for b_idx, segs in sorted(by_bucket.items())
    ]
    blocked: set[int] = set()
    # Split high-skew strata by mean density so burst spikes stay near target_rows without skipping quiet minutes.
    while True:
        best_idx = -1
        best_err = 0.0
        for s_pos, (seed, segs) in enumerate(strata):
            if s_pos in blocked or len(segs) < 2:
                continue
            _chosen, est_rows, target_rows = _stratum_sample(segs, seed, p_time)
            err = abs(est_rows - target_rows)
            if err <= max(1.0, 0.20 * target_rows):
                continue
            rates = [cnt / (hi - lo) for lo, hi, cnt in segs]
            if max(rates) <= min(rates) * 1.1:
                blocked.add(s_pos)
                continue
            if err > best_err:
                best_err = err
                best_idx = s_pos
        if best_idx < 0:
            break
        seed, segs = strata[best_idx]
        s_dur = sum(hi - lo for lo, hi, _ in segs)
        avg_rate = sum(cnt for _, _, cnt in segs) / s_dur
        above = [seg for seg in segs if seg[2] / (seg[1] - seg[0]) > avg_rate]
        below = [seg for seg in segs if seg[2] / (seg[1] - seg[0]) <= avg_rate]
        if (
            not above
            or not below
            or sum(hi - lo for lo, hi, _ in above) * p_time + 1e-9 < 1.0
            or sum(hi - lo for lo, hi, _ in below) * p_time + 1e-9 < 1.0
        ):
            blocked.add(best_idx)
            continue
        candidate = list(strata)
        candidate[best_idx : best_idx + 1] = [(seed, above), (seed + 1009, below)]
        cand_windows: list[tuple[int, int]] = []
        for c_seed, c_segs in candidate:
            c_w, _, _ = _stratum_sample(c_segs, c_seed, p_time)
            cand_windows.extend(c_w)
        if len(_merge_sorted_windows(cand_windows)) > _BUDGETED_MAX_WINDOWS:
            break
        strata = candidate
        blocked = {i if i < best_idx else i + 1 for i in blocked if i != best_idx}

    all_windows: list[tuple[int, int]] = []
    for seed, segs in strata:
        w, _, _ = _stratum_sample(segs, seed, p_time)
        all_windows.extend(w)
    merged = _merge_sorted_windows(all_windows)
    if not merged:
        return "", 1.0

    raw_eff_stride = (60.0 / k) * ord_stride
    if len(strata) == 1:
        sole_dur = sum(hi - lo for lo, hi, _ in strata[0][1])
        sole_win = sum(w_hi - w_lo for w_lo, w_hi in merged)
        if sole_dur < 60 and sole_win > 0:
            raw_eff_stride = (sole_dur / sole_win) * ord_stride
    effective_stride = (
        float(round(raw_eff_stride)) if abs(raw_eff_stride - round(raw_eff_stride)) < 1e-6 else raw_eff_stride
    )
    ord_sql = f" AND line_ordinal % {ord_stride} = 0" if ord_stride > 1 else ""
    return f"{_pk_range_or_clause(merged)}{ord_sql}", effective_stride


def _ch_bucket_expr(bucket_seconds: int) -> str:
    return f"intDiv(toUnixTimestamp(event_timestamp), {bucket_seconds}) * {bucket_seconds}"


def _ch_fact_query(
    select_cols: str,
    where_sql: str,
    *,
    group_by: str = "",
    having: str = "",
    order_by: str = "",
    limit: int | None = None,
    table: str | None = None,
) -> str:
    target = request_facts_read_table() if table is None else table
    parts = [f"SELECT {select_cols} FROM {target} WHERE {where_sql}"]
    if group_by:
        parts.append(f"GROUP BY {group_by}")
    if having:
        parts.append(f"HAVING {having}")
    if order_by:
        parts.append(f"ORDER BY {order_by}")
    if limit is not None:
        parts.append(f"LIMIT {limit}")
    return " ".join(parts)


_RTT = "toFloat64OrNull(custom_fields['tcp_rtt'])"
_RTT_MIN = "toFloat64OrNull(custom_fields['rtt_min'])"
_RTT_VAR = "toFloat64OrNull(custom_fields['rtt_var'])"
_PLOSS = "toFloat64OrNull(custom_fields['ploss'])"
_STATUS = "toInt32OrZero(custom_fields['status'])"
_ASN = "toInt32OrNull(custom_fields['asn'])"


def _valid_metro_sql(expr: str) -> str:
    return (
        f"toFloat64OrNull({expr}) > 0 AND isFinite(toFloat64OrNull({expr})) "
        f"AND toFloat64OrNull({expr}) = floor(toFloat64OrNull({expr}))"
    )


_VALID_METRO = _valid_metro_sql("metro")
_BASE_WHERE = (
    f"service_id={{service_id:String}} AND {visible_publication_fence_sql('request')} "
    "AND event_timestamp >= {start:DateTime64(3)} AND event_timestamp < {end:DateTime64(3)}"
)
_RTT_FILTER = f"{_BASE_WHERE} AND {_RTT} > 0"
_TTFB = "toFloat64OrNull(custom_fields['ttfb'])"
_ELAPSED = "toFloat64OrZero(custom_fields['elapsed'])"
_RESP_BYTES = "toFloat64OrZero(custom_fields['resp_bytes'])"
_CACHE = "custom_fields['cache']"
_NET_HIT = ch_outcome_in(_CACHE, "hit")
_HIT_RATIO_NUM, _HIT_RATIO_DEN = ch_ratio_predicates("hit_ratio", _CACHE)


def _is_v2_table(table: str | None) -> bool:
    return (request_facts_read_table() if table is None else table) == REQUEST_FACTS_V2_TABLE


def _rtt_expr(table: str | None = None) -> str:
    return "toFloat64(`_cf_tcp_rtt`)" if _is_v2_table(table) else _RTT


def _rtt_min_expr(table: str | None = None) -> str:
    return "toFloat64(`_cf_rtt_min`)" if _is_v2_table(table) else _RTT_MIN


def _rtt_var_expr(table: str | None = None) -> str:
    return "toFloat64(`_cf_rtt_var`)" if _is_v2_table(table) else _RTT_VAR


def _ploss_expr(table: str | None = None) -> str:
    return "`_cf_ploss`" if _is_v2_table(table) else _PLOSS


def _status_expr(table: str | None = None) -> str:
    return "toInt32(ifNull(`_cf_status`, 0))" if _is_v2_table(table) else _STATUS


def _asn_expr(table: str | None = None) -> str:
    return "toInt32(`_cf_asn`)" if _is_v2_table(table) else _ASN


def _ttfb_expr(table: str | None = None) -> str:
    return "`_cf_ttfb`" if _is_v2_table(table) else _TTFB


def _elapsed_expr(table: str | None = None) -> str:
    return "ifNull(toFloat64(`_cf_elapsed`), 0.0)" if _is_v2_table(table) else _ELAPSED


def _resp_bytes_expr(table: str | None = None) -> str:
    return "ifNull(toFloat64(`_cf_resp_bytes`), 0.0)" if _is_v2_table(table) else _RESP_BYTES


def _resp_bytes_i64_expr(table: str | None = None) -> str:
    return (
        "ifNull(toInt64(`_cf_resp_bytes`), 0)" if _is_v2_table(table) else "toInt64OrZero(custom_fields['resp_bytes'])"
    )


def _metro_expr(table: str | None = None) -> str:
    return "ifNull(toString(`_cf_metro`), '')" if _is_v2_table(table) else "custom_fields['metro']"


def _base_where(table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    return (
        f"service_id={{service_id:String}} AND {visible_publication_fence_sql('request', table=target)} "
        "AND event_timestamp >= {start:DateTime64(3)} AND event_timestamp < {end:DateTime64(3)}"
    )


def _rtt_filter(table: str | None = None) -> str:
    return f"{_base_where(table)} AND {_rtt_expr(table)} > 0"


def _rtt_prewhere_cond(table: str | None = None) -> str:
    return (
        "`_cf_tcp_rtt` > 0"
        if _is_v2_table(table)
        else "custom_fields['tcp_rtt'] != '' AND custom_fields['tcp_rtt'] != '0'"
    )


def _ttfb_prewhere_cond(table: str | None = None) -> str:
    return "`_cf_ttfb` > 0" if _is_v2_table(table) else "custom_fields['ttfb'] != '' AND custom_fields['ttfb'] != '0'"


def _edge_cond(is_edge: bool, table: str | None = None, *, mixed_case: bool = False) -> str:
    if _is_v2_table(table):
        return "`_cf_edge` = 1" if is_edge else "`_cf_edge` = 0"
    if mixed_case:
        return (
            "custom_fields['edge'] IN ('true', '1', 'True', 'TRUE')"
            if is_edge
            else "custom_fields['edge'] IN ('false', '0', 'False', 'FALSE')"
        )
    return (
        "lower(custom_fields['edge']) IN ('true', '1')" if is_edge else "lower(custom_fields['edge']) IN ('false', '0')"
    )


def _quality_bar_specs(table: str | None = None) -> tuple[tuple[str, str, str], ...]:
    return (
        ("country", "country", ""),
        ("asn", _asn_expr(table), ""),
        ("region", "custom_fields['region']", " AND country = {region_country:String}"),
        ("pop", "custom_fields['pop']", ""),
    )


_CORE_SECTIONS = frozenset(
    {"summary", "heatmap", "buckets", "leaderboard", "metro_leaderboard", "cities", "map_buckets"}
)
_SCATTER_SAMPLE = 2000
_SHIELDING_ROUTE_LIMIT = 50
_SHIELD_EXACT_MAX_ROWS = 10_000
_SHIELD_EDGE_PAD_SECONDS = 60
_SHIELD_MAX_TIME_WINDOWS = 64
_TRANSPORT_FIELDS = ("tcp_rtt", "retrans", "ploss", "delivery_rate")
_QUALITY_BAR_SPECS: tuple[tuple[str, str, str], ...] = (
    ("country", "country", ""),
    ("asn", _ASN, ""),
    ("region", "custom_fields['region']", " AND country = {region_country:String}"),
    ("pop", "custom_fields['pop']", ""),
)
_TRANSPORT_ROUND_SPECS: tuple[tuple[str, str, int], ...] = (
    ("tcp_rtt_p50_ms", "rtt_p50", 2),
    ("tcp_rtt_p90_ms", "rtt_p90", 2),
    ("tcp_rtt_p95_ms", "rtt_p95", 2),
    ("tcp_rtt_p99_ms", "rtt_p99", 2),
    ("retrans_rate_pct", "avg_retrans", 3),
    ("packet_loss_pct", "avg_ploss_pct", 3),
    ("delivery_rate_mbps", "avg_del_rate_mbps", 2),
)


def _filter_clause(
    service_id: str, filters: Any, *, drop_asn: bool = False, table: str | None = None
) -> tuple[str, dict[str, Any]]:
    spec = dict(filters or {})
    if drop_asn:
        spec.pop("asn", None)
    target = request_facts_read_table() if table is None else table
    clause, params = _build_clickhouse_filters(spec, service_id=service_id, table=target)
    return ("", {}) if clause == "1=1" else (f" AND {clause}", params)


def _want_core(sections: Any) -> bool:
    return not sections or "health" in sections or bool(_CORE_SECTIONS & set(sections))


def _want_shielding(sections: Any) -> bool:
    return not sections or "health" in sections or "shielding_analysis" in sections


def _is_service_edge_only(service_id: str) -> bool:
    from backend import config as svcconfig

    try:
        cfg = svcconfig.load_config(service_id)
    except RuntimeError:
        return False
    return svcconfig.is_edge_only(cfg)


def _parse_shield_time_bounds(row: Mapping[str, Any] | None) -> tuple[int, int] | None:
    if not row:
        return None
    raw_min = row.get("min_ts")
    raw_max = row.get("max_ts")
    if raw_min is None or raw_max is None or isinstance(raw_min, bool) or isinstance(raw_max, bool):
        return None
    try:
        min_epoch = int(raw_min)
        max_epoch = int(raw_max)
    except (TypeError, ValueError):
        return None
    if min_epoch <= 0 or max_epoch < min_epoch:
        return None
    return (min_epoch, max_epoch + 1)


def _parse_shield_time_windows(row: Mapping[str, Any] | None) -> tuple[tuple[int, int], ...] | None:
    if not row:
        return None
    raw_lo_map = row.get("hr_lo_map")
    raw_hi_map = row.get("hr_hi_map")
    spans: list[tuple[int, int]] = []
    if (
        isinstance(raw_lo_map, (list, tuple))
        and len(raw_lo_map) == 2
        and isinstance(raw_hi_map, (list, tuple))
        and len(raw_hi_map) == 2
    ):
        lo_keys, lo_vals = raw_lo_map
        hi_keys, hi_vals = raw_hi_map
        hi_by_hr: dict[int, int] = {}
        for k, v in zip(hi_keys, hi_vals, strict=False):
            if not isinstance(k, bool) and not isinstance(v, bool):
                try:
                    hi_by_hr[int(k)] = int(v)
                except (TypeError, ValueError):
                    continue
        for k, v in zip(lo_keys, lo_vals, strict=False):
            if isinstance(k, bool) or isinstance(v, bool):
                continue
            try:
                hr = int(k)
                lo_ts = int(v)
                hi_ts = hi_by_hr.get(hr)
            except (TypeError, ValueError):
                continue
            if hi_ts is not None and lo_ts > 0 and hi_ts >= lo_ts:
                spans.append((lo_ts, hi_ts + 1))
    elif isinstance(raw_lo_map, Mapping) and isinstance(raw_hi_map, Mapping):
        for k, v in raw_lo_map.items():
            hi_raw = raw_hi_map.get(k)
            if hi_raw is None or isinstance(v, bool) or isinstance(hi_raw, bool):
                continue
            try:
                lo_ts, hi_ts = int(v), int(hi_raw)
            except (TypeError, ValueError):
                continue
            if lo_ts > 0 and hi_ts >= lo_ts:
                spans.append((lo_ts, hi_ts + 1))
    if not spans:
        bounds = _parse_shield_time_bounds(row)
        return (bounds,) if bounds is not None else None
    spans.sort()
    merged: list[tuple[int, int]] = []
    for lo_ts, hi_ts in spans:
        if merged and lo_ts <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi_ts))
        else:
            merged.append((lo_ts, hi_ts))
    return _collapse_shield_windows(merged)


def _collapse_shield_windows(windows: list[tuple[int, int]]) -> tuple[tuple[int, int], ...]:
    merged = list(windows)
    while len(merged) > _SHIELD_MAX_TIME_WINDOWS:
        best_idx = min(range(len(merged) - 1), key=lambda i: merged[i + 1][0] - merged[i][1])
        merged[best_idx] = (merged[best_idx][0], max(merged[best_idx][1], merged[best_idx + 1][1]))
        del merged[best_idx + 1]
    return tuple(merged)


def _intersect_windows(left: list[tuple[int, int]], right: list[tuple[int, int]]) -> list[tuple[int, int]]:
    out: list[tuple[int, int]] = []
    i = j = 0
    while i < len(left) and j < len(right):
        lo = max(left[i][0], right[j][0])
        hi = min(left[i][1], right[j][1])
        if hi > lo:
            if out and lo <= out[-1][1]:
                out[-1] = (out[-1][0], max(out[-1][1], hi))
            else:
                out.append((lo, hi))
        if left[i][1] < right[j][1]:
            i += 1
        else:
            j += 1
    return out


def _shielding_analysis(
    service: HighScaleService,
    start: datetime,
    end: datetime,
    filters: Any,
    *,
    window_rows_fn: Callable[[], float | None] | None = None,
) -> ShieldingAnalysis:
    if _is_service_edge_only(service.service_id):
        return ShieldingAnalysis(
            **cache_result({}, state="bypass", prewarmer=False), has_data=False, edge_only=True, rows=[]
        )
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    base_where = _base_where(table)
    is_real_ch = is_real_clickhouse_client(service.client)
    filter_sql, filter_params = _filter_clause(service.service_id, filters, table=table)
    shield_where = f"{base_where} AND {_edge_cond(False, table)} AND custom_fields['prid'] != ''"
    sh_span_s = (end - start).total_seconds() if start is not None and end is not None else 0.0
    sh_join_stride = 1
    shield_prids: tuple[str, ...] = ()
    shield_time_windows: tuple[tuple[int, int], ...] | None = None
    if is_real_ch:
        shield_cache_key: tuple[Any, ...] = (
            (service.service_id, client_cache_token(service.client), table)
            if is_v2
            else (service.service_id, client_cache_token(service.client))
        )
        shield_win_key: tuple[Any, ...] | None = (
            (
                (
                    service.service_id,
                    client_cache_token(service.client),
                    normalize_cache_bound(start),
                    normalize_cache_bound(end),
                    table,
                )
                if is_v2
                else (
                    service.service_id,
                    client_cache_token(service.client),
                    normalize_cache_bound(start),
                    normalize_cache_bound(end),
                )
            )
            if start is not None and end is not None
            else None
        )
        use_shield_cache = not os.getenv("PYTEST_CURRENT_TEST")
        if use_shield_cache and _SHIELD_ACTIVE_CACHE.get(shield_cache_key) is False:
            return ShieldingAnalysis(
                **cache_result({}, state="bypass", prewarmer=False), has_data=False, edge_only=None, rows=[]
            )
        cached_win = (
            _SHIELD_ACTIVE_CACHE.get(shield_win_key) if (use_shield_cache and shield_win_key is not None) else None
        )
        if cached_win is False:
            return ShieldingAnalysis(
                **cache_result({}, state="bypass", prewarmer=False), has_data=False, edge_only=None, rows=[]
            )
        if isinstance(cached_win, tuple) and len(cached_win) in (2, 3, 4) and cached_win[0] == "count":
            est_shield_rows = int(cached_win[1])
            if len(cached_win) >= 3 and isinstance(cached_win[2], tuple):
                shield_prids = cached_win[2]
            if len(cached_win) == 4 and isinstance(cached_win[3], tuple) and cached_win[3]:
                raw_w = cached_win[3]
                if len(raw_w) == 2 and isinstance(raw_w[0], int) and isinstance(raw_w[1], int):
                    shield_time_windows = ((raw_w[0], raw_w[1]),)
                elif all(
                    isinstance(w, tuple) and len(w) == 2 and isinstance(w[0], int) and isinstance(w[1], int)
                    for w in raw_w
                ):
                    shield_time_windows = raw_w
        else:
            shield_active = _SHIELD_ACTIVE_CACHE.get(shield_cache_key) if use_shield_cache else None
            cached_win_rows = _cached_window_rows(service.client, service.service_id, start, end)
            rollup_windows: tuple[tuple[int, int], ...] | None = None
            if not filter_sql and (
                sh_span_s > 604800
                or (
                    shield_active is not True
                    and (window_rows_fn is not None or (cached_win_rows is not None and cached_win_rows > 0))
                )
            ):
                resolved_win_rows = (
                    window_rows_fn()
                    if window_rows_fn is not None
                    else (cached_win_rows if cached_win_rows is not None else _NET_UNSET)
                )
                no_shields, rollup_windows = _shield_edge_rollup_windows(
                    service.client,
                    service.service_id,
                    start,
                    end,
                    window_rows=resolved_win_rows,
                )
                if no_shields:
                    if use_shield_cache and shield_win_key is not None:
                        _SHIELD_ACTIVE_CACHE[shield_win_key] = False
                    return ShieldingAnalysis(
                        **cache_result({}, state="bypass", prewarmer=False), has_data=False, edge_only=None, rows=[]
                    )
            probe_stride = 1
            probe_sample = ""
            if rollup_windows is not None:
                probe_sample = _pk_range_or_clause(list(rollup_windows))
            elif (
                use_shield_cache
                and sh_span_s > 604800
                and not _hs_window_small_enough_for_exact(
                    service.client,
                    service.service_id,
                    start,
                    end,
                    max_rows=5_000_000,
                    max_span_s=31 * 86400.0,
                    query_aggregates=True,
                )
            ):
                candidate_stride = min(50, _network_sample_stride(sh_span_s))
                probe_sample = _network_time_sample_clause(candidate_stride, start=start, end=end)
                if probe_sample:
                    probe_stride = candidate_stride

            def _run_shield_probe(stride: int, sample: str) -> tuple[int, int, Any, tuple[tuple[int, int], ...] | None]:
                from backend.high_scale.insights.sql_queries import split_visible_fact_clauses

                limit = max(1, _SHIELD_EXACT_MAX_ROWS // stride) + 1
                pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
                prewhere = (
                    f"{pk_scope} AND event_timestamp >= {{start:DateTime64(3)}} AND event_timestamp < {{end:DateTime64(3)}}"
                    f"{sample} AND {_edge_cond(False, table, mixed_case=True)}"
                )
                where_parts = [p for p in (batch_fence, "custom_fields['prid'] != ''") if p]
                where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""
                rows = service.client.execute(
                    "SELECT count() AS n, groupUniqArray(501)(prid) AS prids, "
                    "toUnixTimestamp(min(ts)) AS min_ts, toUnixTimestamp(max(ts)) AS max_ts, "
                    "minMap([toUnixTimestamp(toStartOfHour(ts))], [toUnixTimestamp(ts)]) AS hr_lo_map, "
                    "maxMap([toUnixTimestamp(toStartOfHour(ts))], [toUnixTimestamp(ts)]) AS hr_hi_map FROM "
                    "(SELECT custom_fields['prid'] AS prid, event_timestamp AS ts "
                    f"FROM {table} PREWHERE {prewhere}{where_sql} LIMIT {limit})",
                    {"service_id": service.service_id, "start": start, "end": end},
                )
                row0 = rows[0] if rows else None
                n = int(row0["n"]) if row0 else 0
                raw = row0.get("prids") if row0 else None
                return n, limit, raw, _parse_shield_time_windows(row0)

            probed_n, probe_limit, raw_prids, raw_windows = _run_shield_probe(probe_stride, probe_sample)
            if probed_n <= 0 and probe_stride > 1:
                probe_stride = 1
                probed_n, probe_limit, raw_prids, raw_windows = _run_shield_probe(1, "")
            if probed_n <= 0:
                if use_shield_cache and probe_stride == 1 and shield_win_key is not None:
                    _SHIELD_ACTIVE_CACHE[shield_win_key] = False
                return ShieldingAnalysis(
                    **cache_result({}, state="bypass", prewarmer=False), has_data=False, edge_only=None, rows=[]
                )
            est_shield_rows = probed_n * probe_stride
            if probe_stride == 1 and probed_n < probe_limit:
                if raw_windows is not None and rollup_windows is not None:
                    tightened = _intersect_windows(list(raw_windows), list(rollup_windows))
                    shield_time_windows = _collapse_shield_windows(tightened) if tightened else rollup_windows
                else:
                    shield_time_windows = raw_windows if raw_windows is not None else rollup_windows
                # Keep the exact IN list capped at 500: with bloom_filter(0.01), >500 keys exceed 99% false-positive rate.
                if isinstance(raw_prids, (list, tuple)) and 1 <= len(raw_prids) <= 500:
                    cleaned_prids = tuple(str(p) for p in raw_prids if p)
                    if len(cleaned_prids) == len(raw_prids):
                        shield_prids = cleaned_prids
            elif rollup_windows is not None:
                shield_time_windows = rollup_windows
            if use_shield_cache:
                _SHIELD_ACTIVE_CACHE[shield_cache_key] = True
                if shield_win_key is not None:
                    if shield_time_windows is not None:
                        cache_val: tuple[Any, ...] = ("count", est_shield_rows, shield_prids, shield_time_windows)
                    elif shield_prids:
                        cache_val = ("count", est_shield_rows, shield_prids)
                    else:
                        cache_val = ("count", est_shield_rows)
                    _SHIELD_ACTIVE_CACHE[shield_win_key] = cache_val
        if est_shield_rows > _SHIELD_EXACT_MAX_ROWS and sh_span_s >= 1800 and not os.getenv("PYTEST_CURRENT_TEST"):
            sh_join_stride = max(_network_sample_stride(sh_span_s), 10 if sh_span_s >= 21_600 else 4)
    params = {"service_id": service.service_id, "start": start, "end": end, **filter_params}
    hop_ms = (
        "coalesce(toFloat64(`_cf_ottfb`), `_cf_ttfb` * 1000000.0)"
        if is_v2
        else "coalesce(toFloat64OrNull(custom_fields['ottfb']), toFloat64OrNull(custom_fields['ttfb']) * 1000000.0)"
    )
    if is_real_ch:
        if shield_prids and sh_join_stride == 1:
            prid_placeholders = []
            for idx, prid_val in enumerate(shield_prids):
                pname = f"shield_prid_{idx}"
                params[pname] = prid_val
                prid_placeholders.append(f"{{{pname}:String}}")
            edge_rid_filter = f" AND custom_fields['rid'] IN ({', '.join(prid_placeholders)})"
        else:
            edge_rid_filter = " AND custom_fields['rid'] != ''"
        shield_time_filter = ""
        edge_time_filter = ""
        edge_hash = ""
        shield_hash = ""
        sh_count_scale: int | float = 1

        def _apply_window_filters(windows: list[tuple[int, int]], *, min_ts: int, max_ts: int) -> tuple[str, str]:
            s_filter = ""
            e_filter = ""
            if windows:
                if windows != [(min_ts, max_ts)]:
                    s_filter = _pk_range_or_clause(windows)
                e_windows = _pad_and_merge_windows(
                    windows,
                    pad_s=_SHIELD_EDGE_PAD_SECONDS,
                    min_ts=min_ts,
                    max_ts=max_ts,
                )
                if e_windows and e_windows != [(min_ts, max_ts)]:
                    e_filter = _pk_range_or_clause(e_windows)
            return s_filter, e_filter

        if sh_join_stride > 1:
            start_ts = _to_utc_epoch_s(start) if start is not None else 0
            end_utc = ensure_utc(end) if end is not None else None
            end_ts = _to_utc_epoch_s(end_utc) if end_utc is not None else 0
            end_ceil_ts = end_ts + (1 if end_utc is not None and end_utc.microsecond else 0)
            span_s = end_ts - start_ts
            shield_windows = (
                _network_time_sample_windows(sh_join_stride, start=start, end=end)
                if start is not None and end is not None
                else []
            )
            if shield_time_windows is not None and start is not None and end is not None:
                clamped_windows = _pad_and_merge_windows(
                    list(shield_time_windows), pad_s=0, min_ts=start_ts, max_ts=end_ceil_ts
                )
                active_s = sum(hi - lo for lo, hi in clamped_windows)
                intersected = _intersect_windows(shield_windows, clamped_windows) if shield_windows else []
                sampled_s = sum(hi - lo for lo, hi in intersected)
                if (
                    clamped_windows
                    and active_s * sh_join_stride > (end_ceil_ts - start_ts) * 2
                    and intersected
                    and sampled_s > 0
                    and active_s / sampled_s <= sh_join_stride * 2
                ):
                    shield_time_filter, edge_time_filter = _apply_window_filters(
                        intersected, min_ts=start_ts, max_ts=end_ceil_ts
                    )
                    raw_scale = active_s / sampled_s
                    sh_count_scale = (
                        int(round(raw_scale)) if abs(raw_scale - round(raw_scale)) < 1e-6 else round(raw_scale, 4)
                    )
                else:
                    shield_time_filter, edge_time_filter = _apply_window_filters(
                        clamped_windows, min_ts=start_ts, max_ts=end_ceil_ts
                    )
                    edge_hash = f" AND cityHash64(custom_fields['rid']) % {sh_join_stride} = 0"
                    shield_hash = f" AND cityHash64(custom_fields['prid']) % {sh_join_stride} = 0"
                    sh_count_scale = sh_join_stride
            else:
                sampled_s = sum(hi - lo for lo, hi in shield_windows)
                if shield_windows and span_s > 0 and sampled_s > 0 and span_s / sampled_s <= sh_join_stride * 2:
                    edge_windows = _pad_and_merge_windows(
                        shield_windows, pad_s=_SHIELD_EDGE_PAD_SECONDS, min_ts=start_ts, max_ts=end_ceil_ts
                    )
                    shield_time_filter = _pk_range_or_clause(shield_windows)
                    edge_time_filter = _pk_range_or_clause(edge_windows)
                    raw_scale = span_s / sampled_s
                    sh_count_scale = (
                        int(round(raw_scale)) if abs(raw_scale - round(raw_scale)) < 1e-6 else round(raw_scale, 4)
                    )
                else:
                    edge_hash = f" AND cityHash64(custom_fields['rid']) % {sh_join_stride} = 0"
                    shield_hash = f" AND cityHash64(custom_fields['prid']) % {sh_join_stride} = 0"
                    sh_count_scale = sh_join_stride
        elif shield_time_windows is not None and start is not None and end is not None:
            start_ts = _to_utc_epoch_s(start)
            end_utc = ensure_utc(end)
            end_ceil_ts = _to_utc_epoch_s(end_utc) + (1 if end_utc.microsecond else 0)
            clamped_windows = _pad_and_merge_windows(
                list(shield_time_windows), pad_s=0, min_ts=start_ts, max_ts=end_ceil_ts
            )
            shield_time_filter, edge_time_filter = _apply_window_filters(
                clamped_windows, min_ts=start_ts, max_ts=end_ceil_ts
            )
        edge_hop_ms = (
            "coalesce(toFloat64(e.edge_ottfb), e.edge_ttfb * 1000000.0)"
            if is_v2
            else "coalesce(toFloat64OrNull(e.edge_ottfb), toFloat64OrNull(e.edge_ttfb) * 1000000.0)"
        )
        edge_ottfb_sel = "`_cf_ottfb` AS edge_ottfb" if is_v2 else "custom_fields['ottfb'] AS edge_ottfb"
        edge_ttfb_sel = "`_cf_ttfb` AS edge_ttfb" if is_v2 else "custom_fields['ttfb'] AS edge_ttfb"
        edge_sub = (
            f"SELECT custom_fields['rid'] AS rid, custom_fields['pop'] AS edge_pop, "
            f"{edge_ottfb_sel}, {edge_ttfb_sel} "
            f"FROM {table} PREWHERE {base_where}{edge_time_filter}{filter_sql} "
            f"AND {_edge_cond(True, table, mixed_case=True)}{edge_rid_filter}{edge_hash}"
        )
        shield_sub = (
            f"SELECT custom_fields['prid'] AS prid, custom_fields['pop'] AS shield_pop, {hop_ms} AS hop_us "
            f"FROM {table} PREWHERE {base_where}{shield_time_filter} "
            f"AND {_edge_cond(False, table, mixed_case=True)} AND custom_fields['prid'] != ''{shield_hash}"
        )
        pairs = service.client.execute(
            "SELECT edge_pop, shield_pop, requests, "
            "toFloat64(ifNotFinite(quants[1] / 1000.0, 0)) AS p50_ms, "
            "toFloat64(ifNotFinite(quants[2] / 1000.0, 0)) AS p95_ms, "
            "toFloat64(ifNotFinite(quants[3] / 1000.0, 0)) AS p99_ms "
            "FROM (SELECT e.edge_pop AS edge_pop, s.shield_pop AS shield_pop, "
            f"count() * {sh_count_scale} AS requests, "
            f"quantilesTDigest(0.50, 0.95, 0.99)({edge_hop_ms} - s.hop_us) AS quants "
            f"FROM ({edge_sub}) AS e INNER JOIN ({shield_sub}) AS s ON s.prid = e.rid GROUP BY edge_pop, shield_pop)",
            params,
        )
    else:
        edge_sub = _ch_fact_query(
            f"custom_fields['rid'] AS rid, custom_fields['pop'] AS edge_pop, {hop_ms} AS hop_us",
            f"{base_where}{filter_sql} AND {_edge_cond(True, table)} AND custom_fields['rid'] != ''",
            table=table,
        )
        shield_sub = _ch_fact_query(
            f"custom_fields['prid'] AS prid, custom_fields['pop'] AS shield_pop, {hop_ms} AS hop_us",
            shield_where,
            table=table,
        )
        pairs = service.client.execute(
            "SELECT e.edge_pop AS edge_pop, s.shield_pop AS shield_pop, count() AS requests, "
            "quantile(0.50)(e.hop_us - s.hop_us) / 1000.0 AS p50_ms, "
            "quantile(0.95)(e.hop_us - s.hop_us) / 1000.0 AS p95_ms, "
            "quantile(0.99)(e.hop_us - s.hop_us) / 1000.0 AS p99_ms "
            f"FROM ({edge_sub}) AS e INNER JOIN ({shield_sub}) AS s ON s.prid = e.rid GROUP BY edge_pop, shield_pop",
            params,
        )
    if not pairs:
        return ShieldingAnalysis(
            **cache_result({}, state="bypass", prewarmer=False), has_data=False, edge_only=None, rows=[]
        )

    by_requests = sorted(pairs, key=lambda r: int(r["requests"]), reverse=True)[:_SHIELDING_ROUTE_LIMIT]
    by_overhead = sorted(
        pairs, key=lambda r: float(r["p50_ms"]) if r["p50_ms"] is not None else float("-inf"), reverse=True
    )[:_SHIELDING_ROUTE_LIMIT]
    kept = {(r["edge_pop"], r["shield_pop"]): r for r in by_requests + by_overhead}
    rows = [
        ShieldingRow(
            **_enrich_with_distance(
                {
                    "edge_pop": r["edge_pop"],
                    "shield_pop": r["shield_pop"],
                    "requests": int(r["requests"]),
                    "p50_ms": _flt(r["p50_ms"]),
                    "p95_ms": _flt(r["p95_ms"]),
                    "p99_ms": _flt(r["p99_ms"]),
                }
            )
        )
        for r in sorted(kept.values(), key=lambda r: int(r["requests"]), reverse=True)
    ]
    return ShieldingAnalysis(
        **cache_result({}, state="bypass", prewarmer=False),
        has_data=True,
        rows=rows,
        total_routes=len(pairs),
        truncated=len(pairs) > len(rows),
    )


def network_health(
    service: HighScaleService,
    req: Any,
    start_time: str | None,
    end_time: str | None,
    *,
    top_asn_fut: Future[list[int] | None] | None = None,
    v2_plan: _NetworkV2Plan = _NET_UNSET,
    hourly_plan_fn: Callable[[tuple[tuple[datetime, datetime], ...]], _NetworkHourlyPlan | None] | None = None,
    window_rows_fn: Callable[[], float | None] | None = None,
) -> NetworkHealthResponse:
    start, end = parse_time_window(start_time, end_time, utc=True)
    bs = int(getattr(req, "bucket_seconds", 300) or 300)
    top_n = int(getattr(req, "top_n", 30) or 30)
    map_asn = str(getattr(req, "map_asn", "all") or "all")
    sections = getattr(req, "sections", None)

    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    trace = HighScaleSections(service.service_id, "network.health")
    if start is not None and end is not None and _want_core(sections):
        bs = clamp_bucket_seconds(bs, start, end) or bs
    memo_key = service_digest_key(
        service.service_id,
        {
            "ep": "hs_network_health",
            "cid": client_cache_token(service.client),
            "s": normalize_cache_bound(start),
            "e": normalize_cache_bound(end),
            "f": serialize_filters_for_key(getattr(req, "filters", None) or {}),
            "bs": int(bs),
            "tn": int(top_n),
            "ma": str(map_asn),
            "sec": sorted(sections) if sections is not None else None,
            "m": str(getattr(req, "metric", "health_score") or "health_score"),
            "eo": _is_service_edge_only(service.service_id),
            "t": request_aggregates_read_table(),
            "rt": table,
        },
    )
    if (hit := _fast_model_hit(memo_key)) is not None:
        return hit
    if (cached := _network_memo.get_with_telemetry(memo_key)) is not None:
        return NetworkHealthResponse.with_telemetry(**cached)
    is_real_ch = is_real_clickhouse_client(service.client)
    eff_window_rows_fn = window_rows_fn
    if (
        eff_window_rows_fn is None
        and is_real_ch
        and start is not None
        and end is not None
        and not getattr(req, "filters", None)
    ):

        def _eff_window_rows() -> float | None:
            return _hs_window_rows_from_aggregates(service.client, service.service_id, start, end)

        eff_window_rows_fn = _eff_window_rows

    def _compute_health() -> NetworkHealthResponse:
        if (inner_hit := _fast_model_hit(memo_key)) is not None:
            return inner_hit
        if not _want_core(sections):
            shielding_only = (
                trace.run(
                    "shielding_analysis",
                    lambda: _shielding_analysis(
                        service, start, end, getattr(req, "filters", None), window_rows_fn=eff_window_rows_fn
                    ),
                    source="fact",
                )
                if _want_shielding(sections)
                else None
            )
            sh_payload: dict[str, Any] = {
                "available": True,
                "shielding_analysis": shielding_only,
                "section_timings": trace.timings(),
            }
            _network_memo.put(memo_key, dict(sh_payload))
            sh_resp = NetworkHealthResponse.with_telemetry(
                **_network_memo.result(sh_payload, state="miss"),
            )
            _network_model_cache[memo_key] = sh_resp
            if is_real_ch:
                sh_dumped = sh_resp.model_dump(mode="json", by_alias=True)
                _network_json_cache[memo_key] = sh_dumped
                object.__setattr__(sh_resp, "_cached_json_dict", sh_dumped)
            return sh_resp
        filter_sql, filter_params = _filter_clause(
            service.service_id, getattr(req, "filters", None), drop_asn=map_asn != "all", table=table
        )
        rtt_expr = _rtt_expr(table)
        rtt_min_expr = _rtt_min_expr(table)
        rtt_var_expr = _rtt_var_expr(table)
        ploss_expr = _ploss_expr(table)
        status_expr = _status_expr(table)
        asn_expr = _asn_expr(table)
        elapsed_expr = _elapsed_expr(table)
        resp_bytes_expr = _resp_bytes_expr(table)
        metro_expr = _metro_expr(table)
        base_where = _base_where(table)
        params = {"service_id": service.service_id, "start": start, "end": end, **filter_params}
        rtt_where, bucket_expr = f"{_rtt_filter(table)}{filter_sql}", _ch_bucket_expr(bs)
        map_asn_sql = ""
        if map_asn != "all":
            map_asn_sql, params["map_asn"] = f" AND {asn_expr} = {{map_asn:Int32}}", int(map_asn)

        err_pct_expr = f"countIf({status_expr} >= 500) * 100.0 / count() AS error_pct"
        map_only = sections is not None and len(sections) > 0 and set(sections) <= {"buckets", "cities", "map_buckets"}
        health_v2_plan = (
            (
                _resolve_network_v2_plan(service.client, service.service_id, start, end)
                if v2_plan is _NET_UNSET
                else v2_plan
            )
            if (is_real_ch and not filter_sql and map_asn == "all" and bs >= 60 and bs % 60 == 0)
            else _NetworkV2Plan("unavailable")
        )
        use_v2_health = health_v2_plan.can_stitch_v2
        v2_truncated_notes: list[str] = []
        if use_v2_health:
            v3_only = not health_v2_plan.has_pre_v3
            net_fence = visible_publication_fence_sql(
                "network_dimensions", client=service.client, service_id=service.service_id
            )
            bucket_expr_dim = (
                "toUnixTimestamp(bucket_start)" if bs == 60 else f"intDiv(toUnixTimestamp(bucket_start), {bs}) * {bs}"
            )
            gap_spans = health_v2_plan.stitch_gap_spans
            raw_spans = health_v2_plan.stitch_raw_spans
            v2_gap_excl = _network_v2_gap_exclude_sql(gap_spans)
            health_hourly_plan = (
                hourly_plan_fn(gap_spans)
                if hourly_plan_fn is not None
                else _resolve_network_hourly_plan(service.client, service.service_id, start, end, gap_spans)
            )
            hourly_for_buckets = health_hourly_plan is not None and bs >= 3600 and bs % 3600 == 0
            split_whole_hourly = health_hourly_plan is not None and not hourly_for_buckets
            pure_hourly = health_hourly_plan is not None and not raw_spans and not health_hourly_plan.minute_spans
            raw_bucket_expr = (
                "toUnixTimestamp(toStartOfMinute(event_timestamp))"
                if bs == 60
                else f"intDiv(toUnixTimestamp(event_timestamp), {bs}) * {bs}"
            )
            v2_params = dict(params)
            if raw_spans and start is not None and end is not None:
                int_s, int_e, _ = _network_v2_split_minutes(ensure_utc(start), ensure_utc(end))
                v2_params["net_int_start"] = int_s
                v2_params["net_int_end"] = int_e
                v2_dim_bounds = (
                    "bucket_start >= {net_int_start:DateTime64(3)} AND bucket_start < {net_int_end:DateTime64(3)}"
                    f"{v2_gap_excl}"
                )
                raw_time_pred = _network_v2_raw_pred(raw_spans, v2_params)
                raw_fact_fence = visible_publication_fence_sql(
                    "request", client=service.client, service_id=service.service_id, table=table
                )
                raw_lat_expr = "`_cf_lat`" if is_v2 else "toFloat64OrNull(custom_fields['lat'])"
                raw_lon_expr = "`_cf_lon`" if is_v2 else "toFloat64OrNull(custom_fields['lon'])"
            else:
                v2_dim_bounds = "bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)}"
                raw_time_pred = ""
                raw_fact_fence = ""
                raw_lat_expr = ""
                raw_lon_expr = ""
            raw_city_col = "`_cf_city`" if is_v2 else "custom_fields['city']"
            raw_region_col = "`_cf_region`" if is_v2 else "custom_fields['region']"
            raw_c_speed_col = "`_cf_c_speed`" if is_v2 else "custom_fields['c_speed']"
            geo_hourly_sel = (
                "value, "
                f"{bucket_expr_dim} AS bucket_ts, "
                "lat AS i_lat, "
                "lon AS i_lon, "
                "tcp_rtt_sk_v AS rtt_v, "
                "tcp_rtt_sk_wf AS rtt_w, "
                "ploss_sum AS p_sum, "
                "ploss_count AS p_cnt, "
                "errors AS i_errs, "
                "requests AS i_reqs"
            )
            geo_minute_sel = (
                "value, "
                f"{bucket_expr_dim} AS bucket_ts, "
                "anyIf(lat, isNotNull(lat) AND isFinite(lat)) AS i_lat, "
                "anyIf(lon, isNotNull(lon) AND isFinite(lon)) AS i_lon, "
                f"{_weighted_sketch_map_sql('tcp_rtt', v3_only=v3_only, raw_float=True)} AS rtt_m, "
                f"sum({_net_col('ploss_sum', is_float=True)}) AS p_sum, "
                f"sum({_net_col('ploss_count')}) AS p_cnt, "
                f"sum({_net_col('errors')}) AS i_errs, "
                f"sum({_net_col('requests')}) AS i_reqs"
            )
            geo_map_unpack_cols = (
                "value, bucket_ts, i_lat, i_lon, rtt_m.1 AS rtt_v, rtt_m.2 AS rtt_w, p_sum, p_cnt, i_errs, i_reqs"
            )
            asn_hourly_raw_sel = (
                "toInt32OrNull(value) AS asn, "
                f"{bucket_expr_dim} AS bucket_ts, "
                "tcp_rtt_count AS i_reqs, "
                "tcp_rtt_sum AS rtt_sum, "
                "ploss_sum AS p_sum, "
                "ploss_count AS p_cnt, "
                "errors AS i_errs, "
                "requests AS i_total_reqs, "
                "throughput_sk_v AS tp_v, throughput_sk_wf AS tp_w, "
                "tcp_rtt_sk_v AS rtt_v, tcp_rtt_sk_wf AS rtt_w, "
                "rtt_min_sk_v AS min_v, rtt_min_sk_wf AS min_w, "
                f"arrayMap(_v -> {_f64_order_key_expr('_v')}, rtt_cong_sk_v) AS cong_v, rtt_cong_sk_wf AS cong_w, "
                "rtt_var_sk_v AS var_v, rtt_var_sk_wf AS var_w, "
                "if(c_speed != '', [toString(c_speed)], CAST([], 'Array(String)')) AS sp_k, "
                "if(c_speed != '', [tcp_rtt_count], CAST([], 'Array(Float64)')) AS sp_v"
            )
            asn_minute_sel = (
                "toInt32OrNull(value) AS asn, "
                f"{bucket_expr_dim} AS bucket_ts, "
                f"sum({_net_col('tcp_rtt_count')}) AS i_reqs, "
                f"sum({_net_col('tcp_rtt_sum', is_float=True)}) AS rtt_sum, "
                f"sum({_net_col('ploss_sum', is_float=True)}) AS p_sum, "
                f"sum({_net_col('ploss_count')}) AS p_cnt, "
                f"sum({_net_col('errors')}) AS i_errs, "
                f"sum({_net_col('requests')}) AS i_total_reqs, "
                f"{_weighted_sketch_map_sql('throughput', v3_only=v3_only, raw_float=True)} AS tp_m, "
                f"{_weighted_sketch_map_sql('tcp_rtt', v3_only=v3_only, raw_float=True)} AS rtt_m, "
                f"{_weighted_sketch_map_sql('rtt_min', v3_only=v3_only, raw_float=True)} AS min_m, "
                f"{_weighted_sketch_map_sql('rtt_cong', v3_only=v3_only, raw_float=True)} AS cong_m, "
                f"{_weighted_sketch_map_sql('rtt_var', v3_only=v3_only, raw_float=True)} AS var_m, "
                f"sumMapIf([toString(c_speed)], [{_net_col('tcp_rtt_count')}], c_speed != '') AS sp_m"
            )
            asn_map_unpack_cols = (
                "asn, bucket_ts, i_reqs, rtt_sum, p_sum, p_cnt, i_errs, i_total_reqs, "
                "tp_m.1 AS tp_v, tp_m.2 AS tp_w, "
                "rtt_m.1 AS rtt_v, rtt_m.2 AS rtt_w, "
                "min_m.1 AS min_v, min_m.2 AS min_w, "
                f"arrayMap(_v -> {_f64_order_key_expr('_v')}, cong_m.1) AS cong_v, cong_m.2 AS cong_w, "
                "var_m.1 AS var_v, var_m.2 AS var_w, "
                "sp_m.1 AS sp_k, sp_m.2 AS sp_v"
            )
            if raw_spans or hourly_for_buckets:
                geo_dim_src = (
                    _network_v2_dim_union_sql(
                        health_hourly_plan,
                        hourly_select=geo_hourly_sel,
                        minute_select=geo_minute_sel,
                        dim_prewhere="dimension = 'geo'",
                        minute_fence=net_fence,
                        minute_gap_excl=v2_gap_excl,
                        group_by="value, bucket_ts",
                        hourly_group_by="",
                        minute_wrap_select=geo_map_unpack_cols,
                    )
                    if hourly_for_buckets and health_hourly_plan is not None
                    else (
                        f"SELECT {geo_map_unpack_cols} FROM ("
                        f"SELECT {geo_minute_sel} "
                        "FROM network_minute_dimensions "
                        f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                        "AND dimension = 'geo' "
                        f"WHERE {net_fence} "
                        "GROUP BY value, bucket_ts)"
                    )
                )
                if raw_spans:
                    geo_raw_src = (
                        "SELECT value, bucket_ts, i_lat, i_lon, "
                        f"{_sk_slot_keys_to_mid_expr('rtt_m.1')} AS rtt_v, rtt_m.2 AS rtt_w, "
                        "p_sum, p_cnt, i_errs, i_reqs FROM ("
                        "SELECT value, bucket_ts, "
                        "anyIf(_raw_lat, isNotNull(_raw_lat) AND isFinite(_raw_lat)) AS i_lat, "
                        "anyIf(_raw_lon, isNotNull(_raw_lon) AND isFinite(_raw_lon)) AS i_lon, "
                        "sumMapIf([rtt_s], [_sample_weight], rtt_ok) AS rtt_m, "
                        "sum(ploss_v) AS p_sum, sum(ploss_c) AS p_cnt, sum(err_v) AS i_errs, sum(req_v) AS i_reqs "
                        "FROM ("
                        "SELECT value, bucket_ts, _raw_lat, _raw_lon, "
                        f"_sample_weight, rtt_ok, if(rtt_ok, {_sk_slot_expr('rtt_val')}, toInt32(0)) AS rtt_s, "
                        "ploss_v, ploss_c, err_v, req_v FROM ("
                        f"WITH {_sample_weight_expr(table)} AS _sample_weight "
                        f"SELECT concat(country, '\\t', {raw_city_col}, '\\t', {raw_region_col}, '\\t', "
                        f"if({metro_expr} IS NULL, '', toString({metro_expr}))) AS value, "
                        f"{raw_bucket_expr} AS bucket_ts, "
                        f"{raw_lat_expr} AS _raw_lat, "
                        f"{raw_lon_expr} AS _raw_lon, "
                        f"_sample_weight, ifNull({rtt_expr} > 0 AND isFinite({rtt_expr}), 0) AS rtt_ok, "
                        f"toFloat64(if({rtt_expr} > 0 AND isFinite({rtt_expr}), ifNull({rtt_expr}, 0.0), 0.0)) AS rtt_val, "
                        f"ifNull({ploss_expr}, 0.0) * _sample_weight AS ploss_v, "
                        f"if({ploss_expr} IS NOT NULL, _sample_weight, toFloat64(0)) AS ploss_c, "
                        f"if({status_expr} >= 500, _sample_weight, toFloat64(0)) AS err_v, _sample_weight AS req_v "
                        f"FROM {table} "
                        f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence} "
                        f"AND country != '' AND {rtt_expr} > 0)) "
                        "GROUP BY value, bucket_ts)"
                    )
                    asn_raw_src = (
                        "SELECT asn, bucket_ts, i_reqs, rtt_sum, p_sum, p_cnt, i_errs, i_total_reqs, "
                        f"{_sk_slot_keys_to_mid_expr('tp_m.1')} AS tp_v, tp_m.2 AS tp_w, "
                        f"{_sk_slot_keys_to_mid_expr('rtt_m.1')} AS rtt_v, rtt_m.2 AS rtt_w, "
                        f"{_sk_slot_keys_to_mid_expr('min_m.1')} AS min_v, min_m.2 AS min_w, "
                        f"{_sk_slot_keys_to_f64_keys_expr('cong_m.1')} AS cong_v, cong_m.2 AS cong_w, "
                        f"{_sk_slot_keys_to_mid_expr('var_m.1')} AS var_v, var_m.2 AS var_w, "
                        "sp_m.1 AS sp_k, sp_m.2 AS sp_v FROM ("
                        f"SELECT _a AS asn, {raw_bucket_expr} AS bucket_ts, "
                        "sumIf(_sample_weight, rtt_ok) AS i_reqs, sumIf(rtt_val * _sample_weight, rtt_ok) AS rtt_sum, "
                        "sum(ploss_v) AS p_sum, sum(ploss_c) AS p_cnt, "
                        "sum(err_v) AS i_errs, sum(_sample_weight) AS i_total_reqs, "
                        "sumMapIf([tp_s], [_sample_weight], tp_ok) AS tp_m, "
                        "sumMapIf([rtt_s], [_sample_weight], rtt_ok) AS rtt_m, "
                        "sumMapIf([min_s], [_sample_weight], min_ok) AS min_m, "
                        "sumMapIf([cong_s], [_sample_weight], cong_ok) AS cong_m, "
                        "sumMapIf([var_s], [_sample_weight], var_ok) AS var_m, "
                        "sumMapIf([c_speed_v], [_sample_weight], rtt_ok AND c_speed_v != '') AS sp_m "
                        "FROM ("
                        "SELECT _a, event_timestamp, _sample_weight, rtt_ok, rtt_val, min_ok, cong_ok, var_ok, tp_ok, "
                        "c_speed_v, ploss_v, ploss_c, err_v, "
                        f"if(rtt_ok, {_sk_slot_expr('rtt_val')}, toInt32(0)) AS rtt_s, "
                        f"if(min_ok, {_sk_slot_expr('min_val')}, toInt32(0)) AS min_s, "
                        f"if(cong_ok, {_sk_slot_expr('cong_val')}, toInt32(0)) AS cong_s, "
                        f"if(var_ok, {_sk_slot_expr('var_val')}, toInt32(0)) AS var_s, "
                        f"if(tp_ok, {_sk_slot_expr('tp_val_f')}, toInt32(0)) AS tp_s "
                        "FROM ("
                        "SELECT _a, event_timestamp, _sample_weight, rtt_ok, rtt_val, min_ok, var_ok, tp_ok, "
                        "ifNull(min_ok AND isFinite(rtt_val - min_val), 0) AS cong_ok, "
                        "min_val, toFloat64(if(min_ok AND isFinite(rtt_val - min_val), rtt_val - min_val, 0.0)) AS cong_val, "
                        "var_val, tp_val_f, c_speed_v, ploss_v, ploss_c, err_v "
                        "FROM ("
                        f"WITH {_sample_weight_expr(table)} AS _sample_weight, "
                        f"ifNull({rtt_expr} > 0 AND isFinite({rtt_expr}), 0) AS rtt_ok, "
                        f"toFloat64(if(rtt_ok, ifNull({rtt_expr}, 0.0), 0.0)) AS rtt_val, "
                        f"ifNull(rtt_ok AND isNotNull({rtt_min_expr}) AND isFinite({rtt_min_expr}), 0) AS min_ok, "
                        f"toFloat64(if(min_ok, ifNull({rtt_min_expr}, 0.0), 0.0)) AS min_val, "
                        f"ifNull(rtt_ok AND isNotNull({rtt_var_expr}) AND isFinite({rtt_var_expr}), 0) AS var_ok, "
                        f"toFloat64(if(var_ok, ifNull({rtt_var_expr}, 0.0), 0.0)) AS var_val, "
                        f"if({_NET_HIT} AND {elapsed_expr} > 0, {resp_bytes_expr} * 1000000.0 / {elapsed_expr}, NULL) AS tp_val, "
                        "ifNull(isNotNull(tp_val) AND isFinite(tp_val), 0) AS tp_ok, "
                        "toFloat64(if(tp_ok, ifNull(tp_val, 0.0), 0.0)) AS tp_val_f "
                        f"SELECT {asn_expr} AS _a, event_timestamp, _sample_weight, "
                        "rtt_ok, rtt_val, min_ok, min_val, var_ok, var_val, tp_ok, tp_val_f, "
                        f"trimBoth({raw_c_speed_col}) AS c_speed_v, "
                        f"ifNull({ploss_expr}, 0.0) * _sample_weight AS ploss_v, "
                        f"if({ploss_expr} IS NOT NULL, _sample_weight, toFloat64(0)) AS ploss_c, "
                        f"if({status_expr} >= 500, _sample_weight, toFloat64(0)) AS err_v "
                        f"FROM {table} "
                        f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence} "
                        f"AND {asn_expr} IN ({{__asn_num_in__}}){{__raw_prewhere_extra__}}{{__raw_extra__}}))) "
                        "GROUP BY asn, bucket_ts)"
                    )
                    geo_src_sql = f"({geo_dim_src} UNION ALL {geo_raw_src})"
                else:
                    geo_src_sql = f"({geo_dim_src})"
            else:
                geo_src_sql = ""
            raw_bounds_cte = f"WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds " if raw_spans else ""
            # Split the tab-delimited geo key only after aggregation (verified 1:1 with the 4-tuple).
            if hourly_for_buckets and pure_hourly and health_hourly_plan is not None:
                map_sql_v2 = (
                    "/* hs_network:map_v2 */ "
                    "SELECT country, city, region, metro, bucket_ts, lat, lon, "
                    f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants, "
                    "avg_ploss, error_pct, reqs FROM ("
                    "SELECT country, city, region, metro, bucket_ts, lat, lon, rtt_m, "
                    "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                    "avg_ploss, error_pct, reqs FROM ("
                    "SELECT parts[1] AS country, parts[2] AS city, parts[3] AS region, parts[4] AS metro, "
                    "bucket_ts, lat, lon, rtt_m, avg_ploss, error_pct, reqs FROM ("
                    "SELECT splitByChar('\\t', value) AS parts, "
                    f"{bucket_expr_dim} AS bucket_ts, "
                    "anyIf(lat, isNotNull(lat) AND isFinite(lat)) AS lat, "
                    "anyIf(lon, isNotNull(lon) AND isFinite(lon)) AS lon, "
                    f"{_hourly_sketch_map_sql('tcp_rtt', raw_float=True)} AS rtt_m, "
                    "sum(ploss_sum) / nullIf(sum(ploss_count), 0) AS avg_ploss, "
                    "sum(errors) * 100.0 / nullIf(sum(requests), 0) AS error_pct, "
                    "sum(requests) AS reqs "
                    f"FROM {NETWORK_HOURLY_V1_TABLE} "
                    f"PREWHERE service_id={{service_id:String}} AND {_network_hourly_bounds_sql(health_hourly_plan.clean_pairs)} "
                    "AND dimension = 'geo' "
                    f"WHERE {_network_hourly_pairs_cond_sql(health_hourly_plan.clean_pairs)} "
                    "GROUP BY value, bucket_ts "
                    "HAVING reqs > 0) "
                    "ORDER BY bucket_ts DESC, reqs DESC LIMIT 100 BY bucket_ts LIMIT 20000)) "
                    "ORDER BY bucket_ts DESC, reqs DESC"
                )
            elif raw_spans or hourly_for_buckets:
                map_sql_v2 = (
                    f"/* hs_network:map_v2 */ {raw_bounds_cte}"
                    "SELECT country, city, region, metro, bucket_ts, lat, lon, "
                    f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants, "
                    "avg_ploss, error_pct, reqs FROM ("
                    "SELECT country, city, region, metro, bucket_ts, lat, lon, rtt_m, "
                    "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                    "avg_ploss, error_pct, reqs FROM ("
                    "SELECT parts[1] AS country, parts[2] AS city, parts[3] AS region, parts[4] AS metro, "
                    "bucket_ts, lat, lon, rtt_m, avg_ploss, error_pct, reqs FROM ("
                    "SELECT splitByChar('\\t', value) AS parts, bucket_ts, "
                    "anyIf(i_lat, isNotNull(i_lat) AND isFinite(i_lat)) AS lat, "
                    "anyIf(i_lon, isNotNull(i_lon) AND isFinite(i_lon)) AS lon, "
                    "sumMap(rtt_v, rtt_w) AS rtt_m, "
                    "sum(p_sum) / nullIf(sum(p_cnt), 0) AS avg_ploss, "
                    "sum(i_errs) * 100.0 / nullIf(sum(i_reqs), 0) AS error_pct, "
                    "sum(i_reqs) AS reqs "
                    f"FROM {geo_src_sql} "
                    "GROUP BY value, bucket_ts HAVING reqs > 0) "
                    "ORDER BY bucket_ts DESC, reqs DESC LIMIT 100 BY bucket_ts LIMIT 20000)) "
                    "ORDER BY bucket_ts DESC, reqs DESC"
                )
            else:
                map_sql_v2 = (
                    "/* hs_network:map_v2 */ "
                    "SELECT country, city, region, metro, bucket_ts, lat, lon, "
                    f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants, "
                    "avg_ploss, error_pct, reqs FROM ("
                    "SELECT country, city, region, metro, bucket_ts, lat, lon, rtt_m, "
                    "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                    "avg_ploss, error_pct, reqs FROM ("
                    "SELECT parts[1] AS country, parts[2] AS city, parts[3] AS region, parts[4] AS metro, "
                    "bucket_ts, lat, lon, rtt_m, avg_ploss, error_pct, reqs FROM ("
                    "SELECT splitByChar('\\t', value) AS parts, "
                    f"{bucket_expr_dim} AS bucket_ts, "
                    "anyIf(lat, isNotNull(lat) AND isFinite(lat)) AS lat, "
                    "anyIf(lon, isNotNull(lon) AND isFinite(lon)) AS lon, "
                    f"{_weighted_sketch_map_sql('tcp_rtt', v3_only=v3_only, raw_float=True)} AS rtt_m, "
                    f"sum({_net_col('ploss_sum', is_float=True)}) / nullIf(sum({_net_col('ploss_count')}), 0) AS avg_ploss, "
                    f"sum({_net_col('errors')}) * 100.0 / nullIf(sum({_net_col('requests')}), 0) AS error_pct, "
                    f"sum({_net_col('requests')}) AS reqs "
                    "FROM network_minute_dimensions "
                    f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                    "AND dimension = 'geo' "
                    f"WHERE {net_fence} "
                    "GROUP BY value, bucket_ts "
                    "HAVING reqs > 0) "
                    "ORDER BY bucket_ts DESC, reqs DESC LIMIT 100 BY bucket_ts LIMIT 20000)) "
                    "ORDER BY bucket_ts DESC, reqs DESC"
                )
            metro_whole_sql_v2 = ""
            if not map_only and split_whole_hourly and health_hourly_plan is not None:
                valid_metro_val = _valid_metro_sql("splitByChar('\\t', value)[4]")
                if pure_hourly:
                    metro_whole_sql_v2 = (
                        "/* hs_network:metro_whole_v2 */ "
                        "SELECT country, city, region, metro, "
                        f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants, "
                        "avg_ploss, error_pct, reqs AS total_reqs FROM ("
                        "SELECT country, city, region, metro, rtt_m, "
                        "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                        "avg_ploss, error_pct, reqs FROM ("
                        "SELECT parts[1] AS country, parts[2] AS city, parts[3] AS region, parts[4] AS metro, "
                        "rtt_m, avg_ploss, error_pct, reqs FROM ("
                        "SELECT splitByChar('\\t', value) AS parts, "
                        f"{_hourly_sketch_map_sql('tcp_rtt', raw_float=True)} AS rtt_m, "
                        "sum(ploss_sum) / nullIf(sum(ploss_count), 0) AS avg_ploss, "
                        "sum(errors) * 100.0 / nullIf(sum(requests), 0) AS error_pct, "
                        "sum(requests) AS reqs "
                        f"FROM {NETWORK_HOURLY_V1_TABLE} "
                        f"PREWHERE service_id={{service_id:String}} AND {_network_hourly_bounds_sql(health_hourly_plan.clean_pairs)} "
                        "AND dimension = 'geo' "
                        f"WHERE {_network_hourly_pairs_cond_sql(health_hourly_plan.clean_pairs)} "
                        f"AND {valid_metro_val} "
                        "GROUP BY value HAVING reqs > 0) "
                        "ORDER BY reqs DESC, country ASC, city ASC, region ASC, metro ASC LIMIT 200)) "
                        "ORDER BY total_reqs DESC, country ASC, city ASC, region ASC, metro ASC"
                    )
                else:
                    geo_whole_dim_src = _network_v2_dim_union_sql(
                        health_hourly_plan,
                        hourly_select=(
                            "value, "
                            "tcp_rtt_sk_v AS rtt_v, "
                            "tcp_rtt_sk_wf AS rtt_w, "
                            "ploss_sum AS p_sum, "
                            "ploss_count AS p_cnt, "
                            "errors AS i_errs, "
                            "requests AS i_reqs"
                        ),
                        minute_select=(
                            "value, "
                            f"{_weighted_sketch_map_sql('tcp_rtt', v3_only=v3_only, raw_float=True)} AS rtt_m, "
                            f"sum({_net_col('ploss_sum', is_float=True)}) AS p_sum, "
                            f"sum({_net_col('ploss_count')}) AS p_cnt, "
                            f"sum({_net_col('errors')}) AS i_errs, "
                            f"sum({_net_col('requests')}) AS i_reqs"
                        ),
                        dim_prewhere="dimension = 'geo'",
                        minute_fence=net_fence,
                        extra_where=valid_metro_val,
                        minute_gap_excl=v2_gap_excl,
                        group_by="value",
                        hourly_group_by="",
                        minute_wrap_select="value, rtt_m.1 AS rtt_v, rtt_m.2 AS rtt_w, p_sum, p_cnt, i_errs, i_reqs",
                    )
                    if raw_spans:
                        raw_metro_str = f"if({metro_expr} IS NULL, '', toString({metro_expr}))"
                        geo_whole_raw_src = (
                            "SELECT value, "
                            f"{_sk_slot_keys_to_mid_expr('rtt_m.1')} AS rtt_v, rtt_m.2 AS rtt_w, "
                            "p_sum, p_cnt, i_errs, i_reqs FROM ("
                            "SELECT value, "
                            "sumMapIf([rtt_s], [_sample_weight], rtt_ok) AS rtt_m, "
                            "sum(ploss_v) AS p_sum, sum(ploss_c) AS p_cnt, sum(err_v) AS i_errs, sum(req_v) AS i_reqs "
                            "FROM ("
                            "SELECT value, "
                            f"_sample_weight, rtt_ok, if(rtt_ok, {_sk_slot_expr('rtt_val')}, toInt32(0)) AS rtt_s, "
                            "ploss_v, ploss_c, err_v, req_v FROM ("
                            f"WITH {_sample_weight_expr(table)} AS _sample_weight "
                            f"SELECT concat(country, '\\t', {raw_city_col}, '\\t', {raw_region_col}, '\\t', "
                            f"{raw_metro_str}) AS value, "
                            f"_sample_weight, ifNull({rtt_expr} > 0 AND isFinite({rtt_expr}), 0) AS rtt_ok, "
                            f"toFloat64(if({rtt_expr} > 0 AND isFinite({rtt_expr}), ifNull({rtt_expr}, 0.0), 0.0)) AS rtt_val, "
                            f"ifNull({ploss_expr}, 0.0) * _sample_weight AS ploss_v, "
                            f"if({ploss_expr} IS NOT NULL, _sample_weight, toFloat64(0)) AS ploss_c, "
                            f"if({status_expr} >= 500, _sample_weight, toFloat64(0)) AS err_v, _sample_weight AS req_v "
                            f"FROM {table} "
                            f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence} "
                            f"AND country != '' AND {rtt_expr} > 0 "
                            f"WHERE {_valid_metro_sql(raw_metro_str)})) "
                            "GROUP BY value)"
                        )
                        metro_whole_src = f"({geo_whole_dim_src} UNION ALL {geo_whole_raw_src})"
                    else:
                        metro_whole_src = f"({geo_whole_dim_src})"
                    metro_whole_sql_v2 = (
                        f"/* hs_network:metro_whole_v2 */ {raw_bounds_cte}"
                        "SELECT country, city, region, metro, "
                        f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants, "
                        "avg_ploss, error_pct, reqs AS total_reqs FROM ("
                        "SELECT country, city, region, metro, rtt_m, "
                        "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                        "avg_ploss, error_pct, reqs FROM ("
                        "SELECT parts[1] AS country, parts[2] AS city, parts[3] AS region, parts[4] AS metro, "
                        "rtt_m, avg_ploss, error_pct, reqs FROM ("
                        "SELECT splitByChar('\\t', value) AS parts, "
                        "sumMap(rtt_v, rtt_w) AS rtt_m, "
                        "sum(p_sum) / nullIf(sum(p_cnt), 0) AS avg_ploss, "
                        "sum(i_errs) * 100.0 / nullIf(sum(i_reqs), 0) AS error_pct, "
                        "sum(i_reqs) AS reqs "
                        f"FROM {metro_whole_src} "
                        "GROUP BY value HAVING reqs > 0) "
                        "ORDER BY reqs DESC, country ASC, city ASC, region ASC, metro ASC LIMIT 200)) "
                        "ORDER BY total_reqs DESC, country ASC, city ASC, region ASC, metro ASC"
                    )
            elif not map_only:
                map_metro_sketches_sql_fn: Callable[[str], str] | None = None
                raw_geo_val_sql = (
                    f"concat(country, '\\t', {raw_city_col}, '\\t', {raw_region_col}, '\\t', "
                    f"if({metro_expr} IS NULL, '', toString({metro_expr})))"
                )
                min_wf_expr = _net_sk_wf("tcp_rtt", v3_only=v3_only)
                if hourly_for_buckets and health_hourly_plan is not None:
                    h_bounds_sql = _network_hourly_bounds_sql(health_hourly_plan.clean_pairs)
                    h_pairs_sql = _network_hourly_pairs_cond_sql(health_hourly_plan.clean_pairs)
                    if pure_hourly:
                        mm_s1_src = (
                            "SELECT value, "
                            f"{bucket_expr_dim} AS bucket_ts, "
                            "lat AS i_lat, lon AS i_lon, "
                            "ploss_sum AS p_sum, ploss_count AS p_cnt, "
                            "errors AS i_errs, requests AS i_reqs "
                            f"FROM {NETWORK_HOURLY_V1_TABLE} "
                            f"PREWHERE service_id={{service_id:String}} AND {h_bounds_sql} "
                            "AND dimension = 'geo' "
                            f"WHERE {h_pairs_sql}"
                        )
                        mm_fallback_src = (
                            "SELECT value, "
                            f"{bucket_expr_dim} AS bucket_ts, "
                            "lat AS i_lat, lon AS i_lon, "
                            "tcp_rtt_sk_v AS sk_v, tcp_rtt_sk_wf AS sk_w, "
                            "ploss_sum AS p_sum, ploss_count AS p_cnt, "
                            "errors AS i_errs, requests AS i_reqs "
                            f"FROM {NETWORK_HOURLY_V1_TABLE} "
                            f"PREWHERE service_id={{service_id:String}} AND {h_bounds_sql} "
                            "AND dimension = 'geo' "
                            f"WHERE {h_pairs_sql}"
                        )

                        def _build_pure_hourly_sketches_sql(vals_in_sql: str) -> str:
                            return (
                                "/* hs_network:map_metro_v2_sketches */ "
                                "SELECT is_metro, value, bucket_ts, "
                                f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants "
                                "FROM ("
                                "SELECT is_metro, value, bucket_ts, rtt_m, "
                                "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs "
                                "FROM ("
                                "SELECT grouping(bucket_ts) AS is_metro, value, "
                                f"{bucket_expr_dim} AS bucket_ts, "
                                "sumMap(tcp_rtt_sk_v, tcp_rtt_sk_wf) AS rtt_m "
                                f"FROM {NETWORK_HOURLY_V1_TABLE} "
                                f"PREWHERE service_id={{service_id:String}} AND {h_bounds_sql} "
                                "AND dimension = 'geo' "
                                f"WHERE ({h_pairs_sql}) AND value IN ({vals_in_sql}) "
                                "GROUP BY GROUPING SETS ((value, bucket_ts), (value))))"
                            )

                        map_metro_sketches_sql_fn = _build_pure_hourly_sketches_sql
                    else:
                        mm_s1_parts = [
                            "SELECT value, "
                            f"{bucket_expr_dim} AS bucket_ts, "
                            "lat AS i_lat, lon AS i_lon, "
                            "ploss_sum AS p_sum, ploss_count AS p_cnt, "
                            "errors AS i_errs, requests AS i_reqs "
                            f"FROM {NETWORK_HOURLY_V1_TABLE} "
                            f"PREWHERE service_id={{service_id:String}} AND {h_bounds_sql} "
                            "AND dimension = 'geo' "
                            f"WHERE {h_pairs_sql}"
                        ]
                        mm_fb_parts = [
                            "SELECT value, "
                            f"{bucket_expr_dim} AS bucket_ts, "
                            "lat AS i_lat, lon AS i_lon, "
                            "tcp_rtt_sk_v AS sk_v, tcp_rtt_sk_wf AS sk_w, "
                            "ploss_sum AS p_sum, ploss_count AS p_cnt, "
                            "errors AS i_errs, requests AS i_reqs "
                            f"FROM {NETWORK_HOURLY_V1_TABLE} "
                            f"PREWHERE service_id={{service_id:String}} AND {h_bounds_sql} "
                            "AND dimension = 'geo' "
                            f"WHERE {h_pairs_sql}"
                        ]
                        minute_bounds_sql = (
                            f"{pk_range_or_expr(health_hourly_plan.minute_spans, column='bucket_start')}{v2_gap_excl}"
                            if health_hourly_plan.minute_spans
                            else ""
                        )
                        if minute_bounds_sql:
                            mm_s1_parts.append(
                                "SELECT value, "
                                f"{bucket_expr_dim} AS bucket_ts, "
                                "anyIf(lat, isNotNull(lat) AND isFinite(lat)) AS i_lat, "
                                "anyIf(lon, isNotNull(lon) AND isFinite(lon)) AS i_lon, "
                                f"sum({_net_col('ploss_sum', is_float=True)}) AS p_sum, "
                                f"sum({_net_col('ploss_count')}) AS p_cnt, "
                                f"sum({_net_col('errors')}) AS i_errs, "
                                f"sum({_net_col('requests')}) AS i_reqs "
                                "FROM network_minute_dimensions "
                                f"PREWHERE service_id={{service_id:String}} AND {minute_bounds_sql} "
                                "AND dimension = 'geo' "
                                f"WHERE {net_fence} "
                                "GROUP BY value, bucket_ts"
                            )
                            mm_fb_parts.append(
                                "SELECT value, bucket_ts, i_lat, i_lon, rtt_m.1 AS sk_v, rtt_m.2 AS sk_w, "
                                "p_sum, p_cnt, i_errs, i_reqs FROM ("
                                "SELECT value, "
                                f"{bucket_expr_dim} AS bucket_ts, "
                                "anyIf(lat, isNotNull(lat) AND isFinite(lat)) AS i_lat, "
                                "anyIf(lon, isNotNull(lon) AND isFinite(lon)) AS i_lon, "
                                f"sumMap(tcp_rtt_sk_v, {min_wf_expr}) AS rtt_m, "
                                f"sum({_net_col('ploss_sum', is_float=True)}) AS p_sum, "
                                f"sum({_net_col('ploss_count')}) AS p_cnt, "
                                f"sum({_net_col('errors')}) AS i_errs, "
                                f"sum({_net_col('requests')}) AS i_reqs "
                                "FROM network_minute_dimensions "
                                f"PREWHERE service_id={{service_id:String}} AND {minute_bounds_sql} "
                                "AND dimension = 'geo' "
                                f"WHERE {net_fence} "
                                "GROUP BY value, bucket_ts)"
                            )
                        if raw_spans:
                            mm_s1_parts.append(
                                "SELECT value, bucket_ts, "
                                "anyIf(_raw_lat, isNotNull(_raw_lat) AND isFinite(_raw_lat)) AS i_lat, "
                                "anyIf(_raw_lon, isNotNull(_raw_lon) AND isFinite(_raw_lon)) AS i_lon, "
                                "sum(ploss_v) AS p_sum, sum(ploss_c) AS p_cnt, sum(err_v) AS i_errs, sum(req_v) AS i_reqs "
                                "FROM ("
                                f"WITH {_sample_weight_expr(table)} AS _sample_weight "
                                f"SELECT {raw_geo_val_sql} AS value, "
                                f"{raw_bucket_expr} AS bucket_ts, "
                                f"{raw_lat_expr} AS _raw_lat, "
                                f"{raw_lon_expr} AS _raw_lon, "
                                f"ifNull({ploss_expr}, 0.0) * _sample_weight AS ploss_v, "
                                f"if({ploss_expr} IS NOT NULL, _sample_weight, toFloat64(0)) AS ploss_c, "
                                f"if({status_expr} >= 500, _sample_weight, toFloat64(0)) AS err_v, _sample_weight AS req_v "
                                f"FROM {table} "
                                f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence} "
                                f"AND country != '' AND {rtt_expr} > 0) "
                                "GROUP BY value, bucket_ts"
                            )
                            mm_fb_parts.append(
                                "SELECT value, bucket_ts, i_lat, i_lon, "
                                f"{_sk_slot_keys_to_mid_expr('rtt_m.1')} AS sk_v, rtt_m.2 AS sk_w, "
                                "p_sum, p_cnt, i_errs, i_reqs FROM ("
                                "SELECT value, bucket_ts, "
                                "anyIf(_raw_lat, isNotNull(_raw_lat) AND isFinite(_raw_lat)) AS i_lat, "
                                "anyIf(_raw_lon, isNotNull(_raw_lon) AND isFinite(_raw_lon)) AS i_lon, "
                                "sumMapIf([rtt_s], [_sample_weight], rtt_ok) AS rtt_m, "
                                "sum(ploss_v) AS p_sum, sum(ploss_c) AS p_cnt, sum(err_v) AS i_errs, sum(req_v) AS i_reqs "
                                "FROM ("
                                "SELECT value, bucket_ts, _raw_lat, _raw_lon, "
                                f"_sample_weight, rtt_ok, if(rtt_ok, {_sk_slot_expr('rtt_val')}, toInt32(0)) AS rtt_s, "
                                "ploss_v, ploss_c, err_v, req_v FROM ("
                                f"WITH {_sample_weight_expr(table)} AS _sample_weight "
                                f"SELECT {raw_geo_val_sql} AS value, "
                                f"{raw_bucket_expr} AS bucket_ts, "
                                f"{raw_lat_expr} AS _raw_lat, "
                                f"{raw_lon_expr} AS _raw_lon, "
                                f"_sample_weight, ifNull({rtt_expr} > 0 AND isFinite({rtt_expr}), 0) AS rtt_ok, "
                                f"toFloat64(if({rtt_expr} > 0 AND isFinite({rtt_expr}), ifNull({rtt_expr}, 0.0), 0.0)) AS rtt_val, "
                                f"ifNull({ploss_expr}, 0.0) * _sample_weight AS ploss_v, "
                                f"if({ploss_expr} IS NOT NULL, _sample_weight, toFloat64(0)) AS ploss_c, "
                                f"if({status_expr} >= 500, _sample_weight, toFloat64(0)) AS err_v, _sample_weight AS req_v "
                                f"FROM {table} "
                                f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence} "
                                f"AND country != '' AND {rtt_expr} > 0)) "
                                "GROUP BY value, bucket_ts)"
                            )
                        mm_s1_src = " UNION ALL ".join(mm_s1_parts)
                        mm_fallback_src = " UNION ALL ".join(mm_fb_parts)

                        def _build_hybrid_hourly_sketches_sql(vals_in_sql: str) -> str:
                            sk_parts = [
                                "SELECT value, "
                                f"{bucket_expr_dim} AS bucket_ts, "
                                "tcp_rtt_sk_v AS sk_v, tcp_rtt_sk_wf AS sk_w "
                                f"FROM {NETWORK_HOURLY_V1_TABLE} "
                                f"PREWHERE service_id={{service_id:String}} AND {h_bounds_sql} "
                                "AND dimension = 'geo' "
                                f"WHERE ({h_pairs_sql}) AND value IN ({vals_in_sql})"
                            ]
                            if minute_bounds_sql:
                                sk_parts.append(
                                    "SELECT value, bucket_ts, rtt_m.1 AS sk_v, rtt_m.2 AS sk_w FROM ("
                                    "SELECT value, "
                                    f"{bucket_expr_dim} AS bucket_ts, "
                                    f"sumMap(tcp_rtt_sk_v, {min_wf_expr}) AS rtt_m "
                                    "FROM network_minute_dimensions "
                                    f"PREWHERE service_id={{service_id:String}} AND {minute_bounds_sql} "
                                    "AND dimension = 'geo' "
                                    f"WHERE ({net_fence}) AND value IN ({vals_in_sql}) "
                                    "GROUP BY value, bucket_ts)"
                                )
                            if raw_spans:
                                sk_parts.append(
                                    "SELECT value, bucket_ts, "
                                    f"{_sk_slot_keys_to_mid_expr('rtt_m.1')} AS sk_v, rtt_m.2 AS sk_w FROM ("
                                    "SELECT value, bucket_ts, "
                                    "sumMapIf([rtt_s], [_sample_weight], rtt_ok) AS rtt_m FROM ("
                                    f"SELECT value, bucket_ts, _sample_weight, rtt_ok, if(rtt_ok, {_sk_slot_expr('rtt_val')}, toInt32(0)) AS rtt_s FROM ("
                                    f"WITH {_sample_weight_expr(table)} AS _sample_weight "
                                    f"SELECT {raw_geo_val_sql} AS value, "
                                    f"{raw_bucket_expr} AS bucket_ts, "
                                    f"_sample_weight, ifNull({rtt_expr} > 0 AND isFinite({rtt_expr}), 0) AS rtt_ok, "
                                    f"toFloat64(if({rtt_expr} > 0 AND isFinite({rtt_expr}), ifNull({rtt_expr}, 0.0), 0.0)) AS rtt_val "
                                    f"FROM {table} "
                                    f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence} "
                                    f"AND country != '' AND {rtt_expr} > 0) "
                                    f"WHERE value IN ({vals_in_sql})) "
                                    "GROUP BY value, bucket_ts)"
                                )
                            return (
                                f"/* hs_network:map_metro_v2_sketches */ {raw_bounds_cte}"
                                "SELECT is_metro, value, bucket_ts, "
                                f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants "
                                "FROM ("
                                "SELECT is_metro, value, bucket_ts, rtt_m, "
                                "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs "
                                "FROM ("
                                "SELECT grouping(bucket_ts) AS is_metro, value, bucket_ts, "
                                "sumMap(sk_v, sk_w) AS rtt_m FROM ("
                                f"{' UNION ALL '.join(sk_parts)}"
                                ") GROUP BY GROUPING SETS ((value, bucket_ts), (value))))"
                            )

                        map_metro_sketches_sql_fn = _build_hybrid_hourly_sketches_sql
                elif raw_spans:
                    mm_s1_src = (
                        "SELECT value, "
                        f"{bucket_expr_dim} AS bucket_ts, "
                        "anyIf(lat, isNotNull(lat) AND isFinite(lat)) AS i_lat, "
                        "anyIf(lon, isNotNull(lon) AND isFinite(lon)) AS i_lon, "
                        f"sum({_net_col('ploss_sum', is_float=True)}) AS p_sum, "
                        f"sum({_net_col('ploss_count')}) AS p_cnt, "
                        f"sum({_net_col('errors')}) AS i_errs, "
                        f"sum({_net_col('requests')}) AS i_reqs "
                        "FROM network_minute_dimensions "
                        f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                        "AND dimension = 'geo' "
                        f"WHERE {net_fence} "
                        "GROUP BY value, bucket_ts "
                        "UNION ALL "
                        "SELECT value, bucket_ts, "
                        "anyIf(_raw_lat, isNotNull(_raw_lat) AND isFinite(_raw_lat)) AS i_lat, "
                        "anyIf(_raw_lon, isNotNull(_raw_lon) AND isFinite(_raw_lon)) AS i_lon, "
                        "sum(ploss_v) AS p_sum, sum(ploss_c) AS p_cnt, sum(err_v) AS i_errs, sum(req_v) AS i_reqs "
                        "FROM ("
                        f"WITH {_sample_weight_expr(table)} AS _sample_weight "
                        f"SELECT {raw_geo_val_sql} AS value, "
                        f"{raw_bucket_expr} AS bucket_ts, "
                        f"{raw_lat_expr} AS _raw_lat, "
                        f"{raw_lon_expr} AS _raw_lon, "
                        f"ifNull({ploss_expr}, 0.0) * _sample_weight AS ploss_v, "
                        f"if({ploss_expr} IS NOT NULL, _sample_weight, toFloat64(0)) AS ploss_c, "
                        f"if({status_expr} >= 500, _sample_weight, toFloat64(0)) AS err_v, _sample_weight AS req_v "
                        f"FROM {table} "
                        f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence} "
                        f"AND country != '' AND {rtt_expr} > 0) "
                        "GROUP BY value, bucket_ts"
                    )
                    mm_fallback_src = (
                        "SELECT value, bucket_ts, i_lat, i_lon, rtt_v AS sk_v, rtt_w AS sk_w, "
                        f"p_sum, p_cnt, i_errs, i_reqs FROM {geo_src_sql}"
                    )

                    def _build_minute_raw_sketches_sql(vals_in_sql: str) -> str:
                        return (
                            f"/* hs_network:map_metro_v2_sketches */ {raw_bounds_cte}"
                            "SELECT is_metro, value, bucket_ts, "
                            f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants "
                            "FROM ("
                            "SELECT is_metro, value, bucket_ts, rtt_m, "
                            "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs "
                            "FROM ("
                            "SELECT grouping(bucket_ts) AS is_metro, value, bucket_ts, "
                            "sumMap(sk_v, sk_w) AS rtt_m FROM ("
                            "SELECT value, bucket_ts, rtt_m.1 AS sk_v, rtt_m.2 AS sk_w FROM ("
                            "SELECT value, "
                            f"{bucket_expr_dim} AS bucket_ts, "
                            f"sumMap(tcp_rtt_sk_v, {min_wf_expr}) AS rtt_m "
                            "FROM network_minute_dimensions "
                            f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                            "AND dimension = 'geo' "
                            f"WHERE ({net_fence}) AND value IN ({vals_in_sql}) "
                            "GROUP BY value, bucket_ts) "
                            "UNION ALL "
                            "SELECT value, bucket_ts, "
                            f"{_sk_slot_keys_to_mid_expr('rtt_m.1')} AS sk_v, rtt_m.2 AS sk_w FROM ("
                            "SELECT value, bucket_ts, "
                            "sumMapIf([rtt_s], [_sample_weight], rtt_ok) AS rtt_m FROM ("
                            f"SELECT value, bucket_ts, _sample_weight, rtt_ok, if(rtt_ok, {_sk_slot_expr('rtt_val')}, toInt32(0)) AS rtt_s FROM ("
                            f"WITH {_sample_weight_expr(table)} AS _sample_weight "
                            f"SELECT {raw_geo_val_sql} AS value, "
                            f"{raw_bucket_expr} AS bucket_ts, "
                            f"_sample_weight, ifNull({rtt_expr} > 0 AND isFinite({rtt_expr}), 0) AS rtt_ok, "
                            f"toFloat64(if({rtt_expr} > 0 AND isFinite({rtt_expr}), ifNull({rtt_expr}, 0.0), 0.0)) AS rtt_val "
                            f"FROM {table} "
                            f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence} "
                            f"AND country != '' AND {rtt_expr} > 0) "
                            f"WHERE value IN ({vals_in_sql})) "
                            "GROUP BY value, bucket_ts)"
                            ") GROUP BY GROUPING SETS ((value, bucket_ts), (value))))"
                        )

                    map_metro_sketches_sql_fn = _build_minute_raw_sketches_sql
                else:
                    mm_s1_src = (
                        "SELECT value, "
                        f"{bucket_expr_dim} AS bucket_ts, "
                        "anyIf(lat, isNotNull(lat) AND isFinite(lat)) AS i_lat, "
                        "anyIf(lon, isNotNull(lon) AND isFinite(lon)) AS i_lon, "
                        f"sum({_net_col('ploss_sum', is_float=True)}) AS p_sum, "
                        f"sum({_net_col('ploss_count')}) AS p_cnt, "
                        f"sum({_net_col('errors')}) AS i_errs, "
                        f"sum({_net_col('requests')}) AS i_reqs "
                        "FROM network_minute_dimensions "
                        f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                        "AND dimension = 'geo' "
                        f"WHERE {net_fence} "
                        "GROUP BY value, bucket_ts"
                    )
                    mm_fallback_src = (
                        "SELECT value, bucket_ts, i_lat, i_lon, rtt_m.1 AS sk_v, rtt_m.2 AS sk_w, "
                        "p_sum, p_cnt, i_errs, i_reqs FROM ("
                        "SELECT value, "
                        f"{bucket_expr_dim} AS bucket_ts, "
                        "anyIf(lat, isNotNull(lat) AND isFinite(lat)) AS i_lat, "
                        "anyIf(lon, isNotNull(lon) AND isFinite(lon)) AS i_lon, "
                        f"sumMap(tcp_rtt_sk_v, {min_wf_expr}) AS rtt_m, "
                        f"sum({_net_col('ploss_sum', is_float=True)}) AS p_sum, "
                        f"sum({_net_col('ploss_count')}) AS p_cnt, "
                        f"sum({_net_col('errors')}) AS i_errs, "
                        f"sum({_net_col('requests')}) AS i_reqs "
                        "FROM network_minute_dimensions "
                        f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                        "AND dimension = 'geo' "
                        f"WHERE {net_fence} "
                        "GROUP BY value, bucket_ts)"
                    )

                    def _build_minute_sketches_sql(vals_in_sql: str) -> str:
                        return (
                            "/* hs_network:map_metro_v2_sketches */ "
                            "SELECT is_metro, value, bucket_ts, "
                            f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants "
                            "FROM ("
                            "SELECT is_metro, value, bucket_ts, rtt_m, "
                            "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs "
                            "FROM ("
                            "SELECT grouping(bucket_ts) AS is_metro, value, "
                            f"{bucket_expr_dim} AS bucket_ts, "
                            f"sumMap(tcp_rtt_sk_v, {min_wf_expr}) AS rtt_m "
                            "FROM network_minute_dimensions "
                            f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                            "AND dimension = 'geo' "
                            f"WHERE ({net_fence}) AND value IN ({vals_in_sql}) "
                            "GROUP BY GROUPING SETS ((value, bucket_ts), (value))))"
                        )

                    map_metro_sketches_sql_fn = _build_minute_sketches_sql

                combined_sql_v2 = (
                    "/* hs_network:map_metro_v2 */ "
                    "SELECT is_metro, value, country, city, region, metro, bucket_ts, lat, lon, "
                    "avg_ploss, error_pct, reqs FROM ("
                    "SELECT is_metro, value, country, city, region, metro, bucket_ts, lat, lon, "
                    "avg_ploss, error_pct, reqs, "
                    "row_number() OVER (PARTITION BY is_metro, bucket_ts ORDER BY reqs DESC) AS rn FROM ("
                    "SELECT is_metro, value, parts[1] AS country, parts[2] AS city, parts[3] AS region, parts[4] AS metro, "
                    "bucket_ts, lat, lon, avg_ploss, error_pct, reqs FROM ("
                    "SELECT grouping(bucket_ts) AS is_metro, "
                    "value, "
                    "splitByChar('\\t', value) AS parts, "
                    "bucket_ts, "
                    "anyIf(i_lat, isNotNull(i_lat) AND isFinite(i_lat)) AS lat, "
                    "anyIf(i_lon, isNotNull(i_lon) AND isFinite(i_lon)) AS lon, "
                    "sum(p_sum) / nullIf(sum(p_cnt), 0) AS avg_ploss, "
                    "sum(i_errs) * 100.0 / nullIf(sum(i_reqs), 0) AS error_pct, "
                    "sum(i_reqs) AS reqs "
                    f"FROM ({mm_s1_src}) "
                    "GROUP BY GROUPING SETS ((value, bucket_ts), (value)) "
                    "HAVING reqs > 0)) "
                    f"WHERE (is_metro = 1 AND {_VALID_METRO}) OR is_metro = 0 "
                    "ORDER BY is_metro DESC, bucket_ts DESC, reqs DESC "
                    "LIMIT 200 BY is_metro, bucket_ts LIMIT 40200) "
                    "WHERE (is_metro = 1 AND rn <= 200) OR (is_metro = 0 AND rn <= 100) "
                    "ORDER BY is_metro DESC, bucket_ts DESC, reqs DESC LIMIT 20200"
                )
                map_metro_fallback_sql = (
                    f"/* hs_network:map_metro_v2 */ {raw_bounds_cte}"
                    "SELECT is_metro, country, city, region, metro, bucket_ts, lat, lon, "
                    f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants, "
                    "avg_ploss, error_pct, reqs FROM ("
                    "SELECT is_metro, country, city, region, metro, bucket_ts, lat, lon, rtt_m, "
                    "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                    "avg_ploss, error_pct, reqs FROM ("
                    "SELECT is_metro, country, city, region, metro, bucket_ts, lat, lon, rtt_m, avg_ploss, error_pct, reqs, "
                    "row_number() OVER (PARTITION BY is_metro, bucket_ts ORDER BY reqs DESC) AS rn FROM ("
                    "SELECT is_metro, parts[1] AS country, parts[2] AS city, parts[3] AS region, parts[4] AS metro, "
                    "bucket_ts, lat, lon, rtt_m, avg_ploss, error_pct, reqs FROM ("
                    "SELECT grouping(bucket_ts) AS is_metro, "
                    "splitByChar('\\t', value) AS parts, "
                    "bucket_ts, "
                    "anyIf(i_lat, isNotNull(i_lat) AND isFinite(i_lat)) AS lat, "
                    "anyIf(i_lon, isNotNull(i_lon) AND isFinite(i_lon)) AS lon, "
                    "sumMap(sk_v, sk_w) AS rtt_m, "
                    "sum(p_sum) / nullIf(sum(p_cnt), 0) AS avg_ploss, "
                    "sum(i_errs) * 100.0 / nullIf(sum(i_reqs), 0) AS error_pct, "
                    "sum(i_reqs) AS reqs "
                    f"FROM ({mm_fallback_src}) "
                    "GROUP BY GROUPING SETS ((value, bucket_ts), (value)) "
                    "HAVING reqs > 0)) "
                    f"WHERE (is_metro = 1 AND {_VALID_METRO}) OR is_metro = 0 "
                    "ORDER BY is_metro DESC, bucket_ts DESC, reqs DESC "
                    "LIMIT 200 BY is_metro, bucket_ts LIMIT 40200) "
                    "WHERE (is_metro = 1 AND rn <= 200) OR (is_metro = 0 AND rn <= 100) "
                    "ORDER BY is_metro DESC, bucket_ts DESC, reqs DESC LIMIT 20200) "
                    "ORDER BY is_metro DESC, bucket_ts DESC, reqs DESC"
                )

                def _split_map_metro_rows(
                    raw_rows: list[dict[str, Any]],
                ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
                    map_rows: list[dict[str, Any]] = []
                    metro_rows: list[dict[str, Any]] = []
                    map_counts: dict[Any, int] = {}
                    for r in raw_rows:
                        if int(r["is_metro"]) == 1:
                            if len(metro_rows) < 200:
                                r["total_reqs"] = r.pop("reqs")
                                r.pop("bucket_ts", None)
                                r.pop("lat", None)
                                r.pop("lon", None)
                                r.pop("is_metro", None)
                                metro_rows.append(r)
                        elif len(map_rows) < 20000:
                            b = r["bucket_ts"]
                            cnt = map_counts.get(b, 0)
                            if cnt < 100:
                                r.pop("is_metro", None)
                                map_rows.append(r)
                                map_counts[b] = cnt + 1
                    return map_rows, metro_rows

                def _resolve_map_metro_v2() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
                    with _v2_fanout_sem:
                        rows = service.client.execute(combined_sql_v2, v2_params)
                        map_rows, metro_rows = _split_map_metro_rows(rows)
                        if map_metro_sketches_sql_fn is not None and (map_rows or metro_rows):
                            uniq_vals = sorted(
                                {str(r["value"]) for r in map_rows} | {str(r["value"]) for r in metro_rows}
                            )
                            safe_vals = all("\x00" not in v and "\n" not in v and "\r" not in v for v in uniq_vals)
                            if safe_vals:
                                quant_map: dict[tuple[int, str, int], Any] = {}
                                for batch_sql in _batch_sql_literals(uniq_vals, max_bytes=32768):
                                    sk_rows = service.client.execute(map_metro_sketches_sql_fn(batch_sql), v2_params)
                                    for sr in sk_rows:
                                        is_m = int(sr["is_metro"])
                                        bkt_k = 0 if is_m == 1 else int(sr["bucket_ts"])
                                        quant_map[(is_m, str(sr["value"]), bkt_k)] = sr["rtt_quants"]
                                for r in metro_rows:
                                    r["rtt_quants"] = quant_map.get((1, str(r.pop("value")), 0), [])
                                for r in map_rows:
                                    r["rtt_quants"] = quant_map.get((0, str(r.pop("value")), int(r["bucket_ts"])), [])
                            else:
                                fb_rows = service.client.execute(map_metro_fallback_sql, v2_params)
                                map_rows, metro_rows = _split_map_metro_rows(fb_rows)
                    if len(map_rows) >= 20000:
                        v2_truncated_notes.append(
                            "Older map buckets truncated at display cap; latest buckets retained."
                        )
                    map_rows.sort(key=lambda r: (int(r["bucket_ts"]), -int(r["reqs"])))
                    return map_rows, metro_rows

            def _resolve_top_asns_and_heatmap_v2() -> list[dict[str, Any]]:
                shared_asns = _await_top_asn_fut(top_asn_fut)
                local_top_asns = [asn for asn in shared_asns or [] if asn > 0][:top_n]
                if not local_top_asns:
                    if health_hourly_plan is not None:
                        top_asn_dim_src = _network_v2_dim_union_sql(
                            health_hourly_plan,
                            hourly_select="toInt32OrNull(value) AS asn, sum(tcp_rtt_count) AS cnt",
                            minute_select=f"toInt32OrNull(value) AS asn, sum({_net_col('tcp_rtt_count')}) AS cnt",
                            dim_prewhere="dimension = 'asn' AND value != ''",
                            minute_fence=net_fence,
                            extra_where="tcp_rtt_count > 0",
                            minute_gap_excl=v2_gap_excl,
                            group_by="asn",
                        )
                        if raw_spans:
                            top_asn_sql = (
                                "/* hs_network:top_asns_v2 */ "
                                f"SELECT asn, sum(cnt) AS cnt FROM ({top_asn_dim_src} "
                                "UNION ALL "
                                f"SELECT {asn_expr} AS asn, sumIf({_sample_weight_expr(table)}, {rtt_expr} > 0) AS cnt "
                                f"FROM {table} PREWHERE service_id={{service_id:String}} AND {raw_time_pred} "
                                f"AND {raw_fact_fence} AND {asn_expr} > 0 AND {rtt_expr} > 0 GROUP BY asn"
                                f") GROUP BY asn HAVING asn > 0 ORDER BY cnt DESC LIMIT {top_n}"
                            )
                        else:
                            top_asn_sql = (
                                "/* hs_network:top_asns_v2 */ "
                                f"SELECT asn, sum(cnt) AS cnt FROM ({top_asn_dim_src}) "
                                f"GROUP BY asn HAVING asn > 0 ORDER BY cnt DESC LIMIT {top_n}"
                            )
                    elif raw_spans:
                        top_asn_sql = (
                            "/* hs_network:top_asns_v2 */ "
                            "SELECT asn, sum(cnt) AS cnt FROM ("
                            f"SELECT toInt32OrNull(value) AS asn, sum({_net_col('tcp_rtt_count')}) AS cnt "
                            "FROM network_minute_dimensions "
                            f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                            "AND dimension = 'asn' AND value != '' "
                            f"WHERE tcp_rtt_count > 0 AND {net_fence} GROUP BY asn "
                            "UNION ALL "
                            f"SELECT {asn_expr} AS asn, sumIf({_sample_weight_expr(table)}, {rtt_expr} > 0) AS cnt "
                            f"FROM {table} PREWHERE service_id={{service_id:String}} AND {raw_time_pred} "
                            f"AND {raw_fact_fence} AND {asn_expr} > 0 AND {rtt_expr} > 0 GROUP BY asn"
                            f") GROUP BY asn HAVING asn > 0 ORDER BY cnt DESC LIMIT {top_n}"
                        )
                    else:
                        top_asn_sql = (
                            "/* hs_network:top_asns_v2 */ "
                            f"SELECT toInt32OrNull(value) AS asn, sum({_net_col('tcp_rtt_count')}) AS cnt "
                            "FROM network_minute_dimensions "
                            f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                            "AND dimension = 'asn' AND value != '' "
                            f"WHERE tcp_rtt_count > 0 AND {net_fence} "
                            f"GROUP BY asn HAVING asn > 0 ORDER BY cnt DESC LIMIT {top_n}"
                        )

                    def _run_top_asns() -> Any:
                        with _v2_fanout_sem:
                            return service.client.execute(top_asn_sql, v2_params)

                    top_asn_rows = trace.run(
                        "top_asns",
                        _run_top_asns,
                        source="mixed" if raw_spans else "projection",
                    )
                    local_top_asns = [int(r["asn"]) for r in top_asn_rows if int(r.get("asn") or 0) > 0][:top_n]
                if not local_top_asns:
                    return []
                asn_str_in = ", ".join(repr(str(int(a))) for a in local_top_asns)
                asn_num_in = ", ".join(str(int(a)) for a in local_top_asns)
                use_bucket_pre_pass = (
                    start is not None
                    and end is not None
                    and (ensure_utc(end) - ensure_utc(start)).total_seconds() > 200 * bs
                )

                def _build_h_whole_sql() -> str:
                    if pure_hourly and health_hourly_plan is not None:
                        return (
                            "/* hs_network:heatmap_whole_v2 */ "
                            "SELECT 1 AS is_whole, asn, reqs, "
                            f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5, 0.95, 0.99), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants, "
                            "avg_ploss, error_pct "
                            "FROM ("
                            "SELECT asn, reqs, rtt_m, arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                            "avg_ploss, error_pct "
                            "FROM ("
                            "SELECT toInt32OrNull(value) AS asn, "
                            "sum(tcp_rtt_count) AS reqs, "
                            f"{_hourly_sketch_map_sql('tcp_rtt', raw_float=True)} AS rtt_m, "
                            "sum(ploss_sum) / nullIf(sum(ploss_count), 0) AS avg_ploss, "
                            "sum(errors) * 100.0 / nullIf(sum(requests), 0) AS error_pct "
                            f"FROM {NETWORK_HOURLY_V1_TABLE} "
                            f"PREWHERE service_id={{service_id:String}} AND {_network_hourly_bounds_sql(health_hourly_plan.clean_pairs)} "
                            f"AND dimension = 'asn' AND value IN ({asn_str_in}) "
                            f"WHERE {_network_hourly_pairs_cond_sql(health_hourly_plan.clean_pairs)} "
                            "GROUP BY asn "
                            "HAVING reqs > 0 "
                            f"ORDER BY reqs DESC, asn ASC LIMIT {top_n})) "
                            "ORDER BY reqs DESC, asn ASC"
                        )
                    if health_hourly_plan is not None or raw_spans:
                        whole_minute_sel = (
                            "toInt32OrNull(value) AS asn, "
                            f"sum({_net_col('tcp_rtt_count')}) AS i_reqs, "
                            f"sum({_net_col('ploss_sum', is_float=True)}) AS p_sum, "
                            f"sum({_net_col('ploss_count')}) AS p_cnt, "
                            f"sum({_net_col('errors')}) AS i_errs, "
                            f"sum({_net_col('requests')}) AS i_total_reqs, "
                            f"{_weighted_sketch_map_sql('tcp_rtt', v3_only=v3_only, raw_float=True)} AS rtt_m"
                        )
                        whole_wrap_cols = (
                            "asn, i_reqs, p_sum, p_cnt, i_errs, i_total_reqs, rtt_m.1 AS rtt_v, rtt_m.2 AS rtt_w"
                        )
                        if health_hourly_plan is not None:
                            asn_whole_dim_src = _network_v2_dim_union_sql(
                                health_hourly_plan,
                                hourly_select=(
                                    "toInt32OrNull(value) AS asn, "
                                    "tcp_rtt_count AS i_reqs, "
                                    "ploss_sum AS p_sum, "
                                    "ploss_count AS p_cnt, "
                                    "errors AS i_errs, "
                                    "requests AS i_total_reqs, "
                                    "tcp_rtt_sk_v AS rtt_v, "
                                    "tcp_rtt_sk_wf AS rtt_w"
                                ),
                                minute_select=whole_minute_sel,
                                dim_prewhere=f"dimension = 'asn' AND value IN ({asn_str_in})",
                                minute_fence=net_fence,
                                minute_gap_excl=v2_gap_excl,
                                group_by="asn",
                                hourly_group_by="",
                                minute_wrap_select=whole_wrap_cols,
                            )
                        else:
                            asn_whole_dim_src = (
                                f"SELECT {whole_wrap_cols} FROM ("
                                f"SELECT {whole_minute_sel} "
                                "FROM network_minute_dimensions "
                                f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                                f"AND dimension = 'asn' AND value IN ({asn_str_in}) "
                                f"WHERE {net_fence} "
                                "GROUP BY asn)"
                            )
                        if raw_spans:
                            asn_whole_raw_src = (
                                "SELECT asn, i_reqs, p_sum, p_cnt, i_errs, i_total_reqs, "
                                f"{_sk_slot_keys_to_mid_expr('rtt_m.1')} AS rtt_v, rtt_m.2 AS rtt_w "
                                "FROM ("
                                "SELECT _a AS asn, sumIf(_sample_weight, rtt_ok) AS i_reqs, "
                                "sum(ploss_v) AS p_sum, sum(ploss_c) AS p_cnt, "
                                "sum(err_v) AS i_errs, sum(_sample_weight) AS i_total_reqs, "
                                "sumMapIf([rtt_s], [_sample_weight], rtt_ok) AS rtt_m "
                                "FROM ("
                                f"SELECT _a, _sample_weight, rtt_ok, if(rtt_ok, {_sk_slot_expr('rtt_val')}, toInt32(0)) AS rtt_s, "
                                "ploss_v, ploss_c, err_v FROM ("
                                f"WITH {_sample_weight_expr(table)} AS _sample_weight, "
                                f"ifNull({rtt_expr} > 0 AND isFinite({rtt_expr}), 0) AS rtt_ok, "
                                f"toFloat64(if(rtt_ok, ifNull({rtt_expr}, 0.0), 0.0)) AS rtt_val "
                                f"SELECT {asn_expr} AS _a, _sample_weight, rtt_ok, rtt_val, "
                                f"ifNull({ploss_expr}, 0.0) * _sample_weight AS ploss_v, "
                                f"if({ploss_expr} IS NOT NULL, _sample_weight, toFloat64(0)) AS ploss_c, "
                                f"if({status_expr} >= 500, _sample_weight, toFloat64(0)) AS err_v "
                                f"FROM {table} "
                                f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence} "
                                f"AND {asn_expr} IN ({asn_num_in}))) "
                                "GROUP BY asn)"
                            )
                            asn_whole_src = f"({asn_whole_dim_src} UNION ALL {asn_whole_raw_src})"
                        else:
                            asn_whole_src = f"({asn_whole_dim_src})"
                        return (
                            f"/* hs_network:heatmap_whole_v2 */ {raw_bounds_cte}"
                            "SELECT 1 AS is_whole, asn, reqs, "
                            f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5, 0.95, 0.99), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants, "
                            "avg_ploss, error_pct "
                            "FROM ("
                            "SELECT asn, reqs, rtt_m, arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                            "avg_ploss, error_pct "
                            "FROM ("
                            "SELECT asn, sum(i_reqs) AS reqs, "
                            "sumMap(rtt_v, rtt_w) AS rtt_m, "
                            "sum(p_sum) / nullIf(sum(p_cnt), 0) AS avg_ploss, "
                            "sum(i_errs) * 100.0 / nullIf(sum(i_total_reqs), 0) AS error_pct "
                            f"FROM {asn_whole_src} "
                            "GROUP BY asn "
                            "HAVING reqs > 0 "
                            f"ORDER BY reqs DESC, asn ASC LIMIT {top_n})) "
                            "ORDER BY reqs DESC, asn ASC"
                        )
                    return (
                        "/* hs_network:heatmap_whole_v2 */ "
                        "SELECT 1 AS is_whole, asn, reqs, "
                        f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5, 0.95, 0.99), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants, "
                        "avg_ploss, error_pct "
                        "FROM ("
                        "SELECT asn, reqs, rtt_m, arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                        "avg_ploss, error_pct "
                        "FROM ("
                        "SELECT toInt32OrNull(value) AS asn, "
                        f"sum({_net_col('tcp_rtt_count')}) AS reqs, "
                        f"{_weighted_sketch_map_sql('tcp_rtt', v3_only=v3_only, raw_float=True)} AS rtt_m, "
                        f"sum({_net_col('ploss_sum', is_float=True)}) / nullIf(sum({_net_col('ploss_count')}), 0) AS avg_ploss, "
                        f"sum({_net_col('errors')}) * 100.0 / nullIf(sum({_net_col('requests')}), 0) AS error_pct "
                        "FROM network_minute_dimensions "
                        f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                        f"AND dimension = 'asn' AND value IN ({asn_str_in}) "
                        f"WHERE {net_fence} "
                        "GROUP BY asn "
                        "HAVING reqs > 0 "
                        f"ORDER BY reqs DESC, asn ASC LIMIT {top_n})) "
                        "ORDER BY reqs DESC, asn ASC"
                    )

                def _build_h_bucket_pre_sql() -> str:
                    dim_pre_where = f"dimension = 'asn' AND value IN ({asn_str_in})"
                    if hourly_for_buckets and pure_hourly and health_hourly_plan is not None:
                        inner_pre = (
                            f"SELECT toInt32OrNull(value) AS asn, {bucket_expr_dim} AS bucket_ts, "
                            "sum(tcp_rtt_count) AS reqs "
                            f"FROM {NETWORK_HOURLY_V1_TABLE} "
                            f"PREWHERE service_id={{service_id:String}} AND {_network_hourly_bounds_sql(health_hourly_plan.clean_pairs)} "
                            f"AND {dim_pre_where} "
                            f"WHERE {_network_hourly_pairs_cond_sql(health_hourly_plan.clean_pairs)} "
                            "GROUP BY asn, bucket_ts"
                        )
                    elif raw_spans or hourly_for_buckets:
                        pre_dim_src = (
                            _network_v2_dim_union_sql(
                                health_hourly_plan,
                                hourly_select=(
                                    f"toInt32OrNull(value) AS asn, {bucket_expr_dim} AS bucket_ts, "
                                    "sum(tcp_rtt_count) AS i_reqs"
                                ),
                                minute_select=(
                                    f"toInt32OrNull(value) AS asn, {bucket_expr_dim} AS bucket_ts, "
                                    f"sum({_net_col('tcp_rtt_count')}) AS i_reqs"
                                ),
                                dim_prewhere=dim_pre_where,
                                minute_fence=net_fence,
                                minute_gap_excl=v2_gap_excl,
                                group_by="asn, bucket_ts",
                            )
                            if hourly_for_buckets and health_hourly_plan is not None
                            else (
                                f"SELECT toInt32OrNull(value) AS asn, {bucket_expr_dim} AS bucket_ts, "
                                f"sum({_net_col('tcp_rtt_count')}) AS i_reqs "
                                "FROM network_minute_dimensions "
                                f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                                f"AND {dim_pre_where} "
                                f"WHERE {net_fence} "
                                "GROUP BY asn, bucket_ts"
                            )
                        )
                        if raw_spans:
                            pre_raw_src = (
                                f"SELECT {asn_expr} AS asn, {raw_bucket_expr} AS bucket_ts, "
                                f"sumIf({_sample_weight_expr(table)}, ifNull({rtt_expr} > 0 AND isFinite({rtt_expr}), 0)) AS i_reqs "
                                f"FROM {table} PREWHERE service_id={{service_id:String}} AND {raw_time_pred} "
                                f"AND {raw_fact_fence} AND {asn_expr} IN ({asn_num_in}) "
                                "GROUP BY asn, bucket_ts"
                            )
                            pre_union = f"({pre_dim_src} UNION ALL {pre_raw_src})"
                        else:
                            pre_union = f"({pre_dim_src})"
                        inner_pre = (
                            f"SELECT asn, bucket_ts, sum(i_reqs) AS reqs FROM {pre_union} GROUP BY asn, bucket_ts"
                        )
                    else:
                        inner_pre = (
                            f"SELECT toInt32OrNull(value) AS asn, {bucket_expr_dim} AS bucket_ts, "
                            f"sum({_net_col('tcp_rtt_count')}) AS reqs "
                            "FROM network_minute_dimensions "
                            f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds} "
                            f"AND {dim_pre_where} "
                            f"WHERE {net_fence} "
                            "GROUP BY asn, bucket_ts"
                        )
                    return (
                        "/* hs_network:heatmap_buckets_pre_v2 */ "
                        "SELECT asn, min(bucket_ts) AS min_ts FROM ("
                        f"{inner_pre} "
                        "HAVING reqs > 0 "
                        "ORDER BY bucket_ts DESC, reqs DESC "
                        f"LIMIT 200 BY asn LIMIT {top_n * 200}) "
                        "GROUP BY asn"
                    )

                def _build_h_bucket_sql(
                    bucket_asn_str_in: str,
                    bucket_asn_num_in: str,
                    dim_prewhere_extra: str = "",
                    dim_where_extra: str = "",
                    raw_prewhere_extra: str = "",
                    raw_where_extra: str = "",
                    *,
                    fused: bool = False,
                ) -> str:
                    dim_prewhere_sql = f" AND {dim_prewhere_extra}" if dim_prewhere_extra else ""
                    dim_extra_sql = f" AND {dim_where_extra}" if dim_where_extra else ""
                    is_whole_sel = "grouping(bucket_ts) AS is_whole" if fused else "0 AS is_whole"
                    group_by_sql = (
                        "GROUP BY GROUPING SETS ((asn, bucket_ts), (asn))" if fused else "GROUP BY asn, bucket_ts"
                    )
                    limit_sql = (
                        f"ORDER BY is_whole DESC, bucket_ts DESC, reqs DESC, asn ASC LIMIT 200 BY is_whole, asn LIMIT {top_n * 201}"
                        if fused
                        else f"ORDER BY bucket_ts DESC, reqs DESC LIMIT 200 BY asn LIMIT {top_n * 200}"
                    )
                    outer_order_sql = (
                        "ORDER BY is_whole DESC, bucket_ts DESC, reqs DESC, asn ASC"
                        if fused
                        else "ORDER BY bucket_ts DESC, reqs DESC"
                    )
                    hoist_cols = (
                        "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                        "if(is_whole = 0, arraySum(tp_m.2), 0.0) AS tp_m_tot, "
                        "if(is_whole = 0, arrayCumSum(tp_m.2), CAST([], 'Array(Float64)')) AS tp_m_cs, "
                        "if(is_whole = 0, arraySum(min_m.2), 0.0) AS min_m_tot, "
                        "if(is_whole = 0, arrayCumSum(min_m.2), CAST([], 'Array(Float64)')) AS min_m_cs, "
                        "if(is_whole = 0, arraySum(cong_m.2), 0.0) AS cong_m_tot, "
                        "if(is_whole = 0, arrayCumSum(cong_m.2), CAST([], 'Array(Float64)')) AS cong_m_cs, "
                        "if(is_whole = 0, arraySum(var_m.2), 0.0) AS var_m_tot, "
                        "if(is_whole = 0, arrayCumSum(var_m.2), CAST([], 'Array(Float64)')) AS var_m_cs"
                        if fused
                        else (
                            "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                            "arraySum(tp_m.2) AS tp_m_tot, arrayCumSum(tp_m.2) AS tp_m_cs, "
                            "arraySum(min_m.2) AS min_m_tot, arrayCumSum(min_m.2) AS min_m_cs, "
                            "arraySum(cong_m.2) AS cong_m_tot, arrayCumSum(cong_m.2) AS cong_m_cs, "
                            "arraySum(var_m.2) AS var_m_tot, arrayCumSum(var_m.2) AS var_m_cs"
                        )
                    )
                    outer_select = (
                        "SELECT is_whole, asn, bucket_ts, reqs, "
                        f"if(is_whole = 0, {_weighted_sketch_merge_single_sql('tp_m', 0.5, raw_float=True, tot_col='tp_m_tot', cs_col='tp_m_cs')}, CAST(NULL, 'Nullable(Float64)')) AS throughput_bps, "
                        "if(is_whole = 0, rtt_avg_us, CAST(NULL, 'Nullable(Float64)')) AS rtt_avg_us, "
                        f"{_weighted_sketch_merge_q_sql('rtt_m', (0.1, 0.5, 0.95, 0.99), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS rtt_quants, "
                        f"if(is_whole = 0, {_weighted_sketch_merge_single_sql('min_m', 0.5, raw_float=True, tot_col='min_m_tot', cs_col='min_m_cs')}, CAST(NULL, 'Nullable(Float64)')) AS rtt_baseline_us, "
                        f"if(is_whole = 0, {_weighted_sketch_merge_single_sql('cong_m', 0.5, tot_col='cong_m_tot', cs_col='cong_m_cs')}, CAST(NULL, 'Nullable(Float64)')) AS rtt_congestion_us, "
                        "avg_ploss, "
                        f"if(is_whole = 0, {_weighted_sketch_merge_single_sql('var_m', 0.5, raw_float=True, tot_col='var_m_tot', cs_col='var_m_cs')}, CAST(NULL, 'Nullable(Float64)')) AS rtt_jitter_us, "
                        "error_pct, "
                        "if(is_whole = 0, speed_map, CAST(map(), 'Map(String, Float64)')) AS speed_map "
                        "FROM ("
                        "SELECT is_whole, asn, bucket_ts, reqs, tp_m, rtt_avg_us, rtt_m, min_m, cong_m, avg_ploss, var_m, error_pct, speed_map, "
                        f"{hoist_cols} FROM ("
                    )
                    if hourly_for_buckets and pure_hourly and health_hourly_plan is not None:
                        h_pairs_pre, h_pairs_where = _network_hourly_pairs_split(health_hourly_plan.clean_pairs)
                        h_where_parts = [p for p in (h_pairs_where, dim_where_extra) if p]
                        h_where_sql = f"WHERE {' AND '.join(h_where_parts)} " if h_where_parts else ""
                        return (
                            f"/* hs_network:heatmap_v2 */ {outer_select}"
                            f"SELECT {is_whole_sel}, toInt32OrNull(value) AS asn, {bucket_expr_dim} AS bucket_ts, "
                            "sum(tcp_rtt_count) AS reqs, "
                            f"{_hourly_sketch_map_sql('throughput', raw_float=True)} AS tp_m, "
                            "sum(tcp_rtt_sum) / nullIf(sum(tcp_rtt_count), 0) AS rtt_avg_us, "
                            f"{_hourly_sketch_map_sql('tcp_rtt', raw_float=True)} AS rtt_m, "
                            f"{_hourly_sketch_map_sql('rtt_min', raw_float=True)} AS min_m, "
                            f"{_hourly_sketch_map_sql('rtt_cong')} AS cong_m, "
                            "sum(ploss_sum) / nullIf(sum(ploss_count), 0) AS avg_ploss, "
                            f"{_hourly_sketch_map_sql('rtt_var', raw_float=True)} AS var_m, "
                            "sum(errors) * 100.0 / nullIf(sum(requests), 0) AS error_pct, "
                            "sumMapIf([c_speed], [tcp_rtt_count], c_speed != '') AS speed_map "
                            f"FROM {NETWORK_HOURLY_V1_TABLE} "
                            f"PREWHERE service_id={{service_id:String}} AND {_network_hourly_bounds_sql(health_hourly_plan.clean_pairs)}"
                            f"{dim_prewhere_sql} "
                            f"AND dimension = 'asn' AND value IN ({bucket_asn_str_in}){h_pairs_pre} "
                            f"{h_where_sql}"
                            f"{group_by_sql} "
                            "HAVING reqs > 0 "
                            f"{limit_sql})) "
                            f"{outer_order_sql}"
                        )
                    if raw_spans or hourly_for_buckets:
                        if hourly_for_buckets and health_hourly_plan is not None:
                            dim_prewhere = f"dimension = 'asn' AND value IN ({bucket_asn_str_in})"
                            h_pairs_pre, h_pairs_where = _network_hourly_pairs_split(health_hourly_plan.clean_pairs)
                            h_where_parts = [p for p in (h_pairs_where, dim_where_extra) if p]
                            h_where_sql = f" WHERE {' AND '.join(h_where_parts)}" if h_where_parts else ""
                            hourly_branch = (
                                f"SELECT {asn_hourly_raw_sel} FROM {NETWORK_HOURLY_V1_TABLE} "
                                f"PREWHERE service_id={{service_id:String}} AND {_network_hourly_bounds_sql(health_hourly_plan.clean_pairs)}"
                                f"{dim_prewhere_sql} "
                                f"AND {dim_prewhere}{h_pairs_pre}"
                                f"{h_where_sql}"
                            )
                            if health_hourly_plan.minute_spans:
                                minute_bounds = (
                                    f"{pk_range_or_expr(health_hourly_plan.minute_spans, column='bucket_start')}"
                                    f"{v2_gap_excl}"
                                )
                                minute_branch = (
                                    f"SELECT {asn_map_unpack_cols} FROM ("
                                    f"SELECT {asn_minute_sel} FROM network_minute_dimensions "
                                    f"PREWHERE service_id={{service_id:String}} AND {minute_bounds}{dim_prewhere_sql} "
                                    f"AND {dim_prewhere} "
                                    f"WHERE {net_fence}{dim_extra_sql} "
                                    "GROUP BY asn, bucket_ts)"
                                )
                                b_asn_dim_src = f"{hourly_branch} UNION ALL {minute_branch}"
                            else:
                                b_asn_dim_src = hourly_branch
                        else:
                            b_asn_dim_src = (
                                f"SELECT {asn_map_unpack_cols} FROM ("
                                f"SELECT {asn_minute_sel} "
                                "FROM network_minute_dimensions "
                                f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds}{dim_prewhere_sql} "
                                f"AND dimension = 'asn' AND value IN ({bucket_asn_str_in}) "
                                f"WHERE {net_fence}{dim_extra_sql} "
                                "GROUP BY asn, bucket_ts)"
                            )
                        if raw_spans:
                            raw_pre_sql = f" AND {raw_prewhere_extra}" if raw_prewhere_extra else ""
                            raw_extra_sql = f" WHERE {raw_where_extra}" if raw_where_extra else ""
                            b_asn_raw_src = (
                                asn_raw_src.replace("({__asn_num_in__})", f"({bucket_asn_num_in})")
                                .replace("{__raw_prewhere_extra__}", raw_pre_sql)
                                .replace("{__raw_extra__}", raw_extra_sql)
                            )
                            b_asn_src = f"({b_asn_dim_src} UNION ALL {b_asn_raw_src})"
                        else:
                            b_asn_src = f"({b_asn_dim_src})"
                        return (
                            f"/* hs_network:heatmap_v2 */ {raw_bounds_cte}{outer_select}"
                            f"SELECT {is_whole_sel}, asn, bucket_ts, "
                            "sum(i_reqs) AS reqs, "
                            "sumMap(tp_v, tp_w) AS tp_m, "
                            "sum(rtt_sum) / nullIf(sum(i_reqs), 0) AS rtt_avg_us, "
                            "sumMap(rtt_v, rtt_w) AS rtt_m, "
                            "sumMap(min_v, min_w) AS min_m, "
                            "sumMap(cong_v, cong_w) AS cong_m, "
                            "sum(p_sum) / nullIf(sum(p_cnt), 0) AS avg_ploss, "
                            "sumMap(var_v, var_w) AS var_m, "
                            "sum(i_errs) * 100.0 / nullIf(sum(i_total_reqs), 0) AS error_pct, "
                            "sumMap(sp_k, sp_v) AS speed_map "
                            f"FROM {b_asn_src} "
                            f"{group_by_sql} "
                            "HAVING reqs > 0 "
                            f"{limit_sql})) "
                            f"{outer_order_sql}"
                        )
                    return (
                        f"/* hs_network:heatmap_v2 */ {outer_select}"
                        f"SELECT {is_whole_sel}, toInt32OrNull(value) AS asn, {bucket_expr_dim} AS bucket_ts, "
                        f"sum({_net_col('tcp_rtt_count')}) AS reqs, "
                        f"{_weighted_sketch_map_sql('throughput', v3_only=v3_only, raw_float=True)} AS tp_m, "
                        f"sum({_net_col('tcp_rtt_sum', is_float=True)}) / nullIf(sum({_net_col('tcp_rtt_count')}), 0) AS rtt_avg_us, "
                        f"{_weighted_sketch_map_sql('tcp_rtt', v3_only=v3_only, raw_float=True)} AS rtt_m, "
                        f"{_weighted_sketch_map_sql('rtt_min', v3_only=v3_only, raw_float=True)} AS min_m, "
                        f"{_weighted_sketch_map_sql('rtt_cong', v3_only=v3_only)} AS cong_m, "
                        f"sum({_net_col('ploss_sum', is_float=True)}) / nullIf(sum({_net_col('ploss_count')}), 0) AS avg_ploss, "
                        f"{_weighted_sketch_map_sql('rtt_var', v3_only=v3_only, raw_float=True)} AS var_m, "
                        f"sum({_net_col('errors')}) * 100.0 / nullIf(sum({_net_col('requests')}), 0) AS error_pct, "
                        f"sumMapIf([c_speed], [{_net_col('tcp_rtt_count')}], c_speed != '') AS speed_map "
                        "FROM network_minute_dimensions "
                        f"PREWHERE service_id={{service_id:String}} AND {v2_dim_bounds}{dim_prewhere_sql} "
                        f"AND dimension = 'asn' AND value IN ({bucket_asn_str_in}) "
                        f"WHERE {net_fence}{dim_extra_sql} "
                        f"{group_by_sql} "
                        "HAVING reqs > 0 "
                        f"{limit_sql})) "
                        f"{outer_order_sql}"
                    )

                fuse_whole = (not use_bucket_pre_pass) and (not split_whole_hourly)
                if fuse_whole:
                    h_fused_sql_v2 = _build_h_bucket_sql(asn_str_in, asn_num_in, fused=True)
                    with _v2_fanout_sem:
                        return service.client.execute(h_fused_sql_v2, v2_params)

                h_whole_sql_v2 = _build_h_whole_sql()

                def _run_hm_whole() -> list[dict[str, Any]]:
                    with _v2_fanout_sem:
                        return service.client.execute(h_whole_sql_v2, v2_params)

                def _run_hm_buckets() -> list[dict[str, Any]]:
                    b_asn_str_in = asn_str_in
                    b_asn_num_in = asn_num_in
                    dim_pre_extra = ""
                    dim_where_extra = ""
                    raw_pre_extra = ""
                    raw_where_extra = ""
                    if use_bucket_pre_pass:
                        pre_sql = _build_h_bucket_pre_sql()
                        with _v2_fanout_sem:
                            pre_rows = service.client.execute(pre_sql, v2_params)
                        cutoffs: dict[int, int] = {}
                        pre_ok = True
                        for r in pre_rows:
                            a_raw = r.get("asn")
                            if a_raw is None:
                                continue
                            min_ts = _strict_nonneg_int(r.get("min_ts"))
                            if min_ts is None:
                                pre_ok = False
                                break
                            cutoffs[int(a_raw)] = min_ts
                        if pre_ok:
                            kept_asns = [a for a in local_top_asns if a in cutoffs]
                            if not kept_asns:
                                return []
                            b_asn_str_in = ", ".join(repr(str(int(a))) for a in kept_asns)
                            b_asn_num_in = ", ".join(str(int(a)) for a in kept_asns)
                            global_min_ts = min(cutoffs[a] for a in kept_asns)
                            per_asn_dim = " OR ".join(
                                f"(value = {repr(str(int(a)))} AND bucket_start >= toDateTime64({cutoffs[a]}, 3, 'UTC'))"
                                for a in kept_asns
                            )
                            per_asn_raw = " OR ".join(
                                f"({asn_expr} = {int(a)} AND event_timestamp >= toDateTime64({cutoffs[a]}, 3, 'UTC'))"
                                for a in kept_asns
                            )
                            dim_pre_extra = f"bucket_start >= toDateTime64({global_min_ts}, 3, 'UTC')"
                            dim_where_extra = f"({per_asn_dim})"
                            raw_pre_extra = f"event_timestamp >= toDateTime64({global_min_ts}, 3, 'UTC')"
                            raw_where_extra = f"({per_asn_raw})"
                    h_bucket_sql_v2 = _build_h_bucket_sql(
                        b_asn_str_in, b_asn_num_in, dim_pre_extra, dim_where_extra, raw_pre_extra, raw_where_extra
                    )
                    with _v2_fanout_sem:
                        return service.client.execute(h_bucket_sql_v2, v2_params)

                hm_res = trace.run_parallel(
                    [("heatmap_whole", _run_hm_whole), ("heatmap_buckets", _run_hm_buckets)],
                    source="mixed" if raw_spans else "projection",
                    max_workers=2,
                    thread_name_prefix="hs-net-hm-v2",
                )
                return [*hm_res["heatmap_whole"], *hm_res["heatmap_buckets"]]

            def _run_map_v2() -> Any:
                with _v2_fanout_sem:
                    return service.client.execute(map_sql_v2, v2_params)

            v2_tasks: list[tuple[str, Callable[[], Any]]] = []
            if not map_only:
                v2_tasks.insert(0, ("heatmap", _resolve_top_asns_and_heatmap_v2))
                if split_whole_hourly and health_hourly_plan is not None:

                    def _run_metro_whole_v2() -> Any:
                        with _v2_fanout_sem:
                            return service.client.execute(metro_whole_sql_v2, v2_params)

                    v2_tasks.append(("map", _run_map_v2))
                    v2_tasks.append(("metro", _run_metro_whole_v2))
                else:
                    v2_tasks.append(("map_metro", _resolve_map_metro_v2))
            else:
                v2_tasks.append(("map", _run_map_v2))
            if not map_only and _want_shielding(sections):
                v2_tasks.append(
                    (
                        "shielding_analysis",
                        lambda: _shielding_analysis(
                            service, start, end, getattr(req, "filters", None), window_rows_fn=eff_window_rows_fn
                        ),
                    )
                )
            v2_results = trace.run_parallel(
                v2_tasks,
                source="mixed" if raw_spans else "projection",
                max_workers=len(v2_tasks),
                thread_name_prefix="hs-net-health-v2",
            )
            if not map_only and not split_whole_hourly:
                v2_results["map"], v2_results["metro"] = v2_results.pop("map_metro")
            else:
                if len(v2_results.get("map", [])) >= 20000:
                    v2_truncated_notes.append("Older map buckets truncated at display cap; latest buckets retained.")
                v2_results["map"] = sorted(
                    v2_results.get("map", []), key=lambda r: (int(r["bucket_ts"]), -float(r["reqs"]))
                )
            approx_stride: int | float = 1
            shielding = v2_results.get("shielding_analysis") if (not map_only and _want_shielding(sections)) else None

            def _unpack_v2_quants(row: dict[str, Any], expect: int) -> dict[str, Any]:
                quants = row.get("rtt_quants")
                if isinstance(quants, (list, tuple)) and len(quants) == expect:
                    if expect == 4:
                        return {
                            **row,
                            "rtt_p10_us": quants[0],
                            "rtt_med_us": quants[1],
                            "rtt_p95_us": quants[2],
                            "rtt_p99_us": quants[3],
                        }
                    return {**row, "rtt_p10_us": quants[0], "rtt_med_us": quants[1]}
                return row

            all_heatmap_rows = [_unpack_v2_quants(r, 4) for r in v2_results.get("heatmap", [])]
            heatmap_rows = [r for r in all_heatmap_rows if int(r.get("is_whole") or 0) == 0]
            if not map_only and heatmap_rows:
                asn_bkt_counts: dict[int, int] = {}
                for hr in heatmap_rows:
                    if hr.get("asn") is not None:
                        aid = int(hr["asn"])
                        asn_bkt_counts[aid] = asn_bkt_counts.get(aid, 0) + 1
                if any(cnt >= 200 for cnt in asn_bkt_counts.values()):
                    v2_truncated_notes.append(
                        "Older heatmap buckets truncated at 200 buckets per ASN; latest buckets retained."
                    )
            whole_asn_rows = [r for r in all_heatmap_rows if int(r.get("is_whole") or 0) == 1]
            raw_map_rows = [_unpack_v2_quants(r, 2) for r in v2_results.get("map", [])]
            metro_rows = [_unpack_v2_quants(r, 2) for r in v2_results.get("metro", [])]
            pct_acc: dict[int, list[float]] = {}
            speed_acc: dict[tuple[int, str], float] = {}
            asn_whole_scores_raw: dict[int, float] = {}
            whole_pct_rows: list[dict[str, Any]] = []
            for wr in whole_asn_rows:
                if wr.get("asn") is None:
                    continue
                a_int = int(wr["asn"])
                whole_pct_rows.append({"asn": a_int, "p95": wr.get("rtt_p95_us"), "p99": wr.get("rtt_p99_us")})
                w_med = _flt(wr.get("rtt_med_us"))
                w_p10 = _flt(wr.get("rtt_p10_us"))
                if w_p10 is None:
                    w_p10 = _flt(wr.get("rtt_baseline_us"))
                w_pkt = _flt(wr.get("avg_ploss"))
                w_err = _flt(wr.get("error_pct"))
                if w_med is not None:
                    asn_whole_scores_raw[a_int] = _health_score(
                        w_med, max(1.0, w_p10 if w_p10 is not None else w_med), w_pkt, w_err
                    )
            for hr in heatmap_rows:
                if hr.get("asn") is None:
                    continue
                a_int = int(hr["asn"])
                for cs, cnt in _unpack_sum_map(hr.get("speed_map")):
                    if cs:
                        k_cs = (a_int, str(cs))
                        speed_acc[k_cs] = speed_acc.get(k_cs, 0.0) + float(cnt)
            pct_rows = whole_pct_rows or [
                {"asn": a_int, "p95": (v[0] / v[1]) if v[1] > 0 else None, "p99": (v[2] / v[3]) if v[3] > 0 else None}
                for a_int, v in pct_acc.items()
            ]
            coord_lookup = {}
            for mr in raw_map_rows:
                if _flt(mr.get("lat")) is not None and _flt(mr.get("lon")) is not None:
                    ckey = (str(mr.get("country") or ""), str(mr.get("city") or ""))
                    if ckey not in coord_lookup:
                        coord_lookup[ckey] = (mr.get("lat"), mr.get("lon"))
            map_rows = [
                {
                    **mr,
                    "lat": mr.get("lat")
                    if _flt(mr.get("lat")) is not None
                    else coord_lookup.get((str(mr.get("country") or ""), str(mr.get("city") or "")), (None, None))[0],
                    "lon": mr.get("lon")
                    if _flt(mr.get("lon")) is not None
                    else coord_lookup.get((str(mr.get("country") or ""), str(mr.get("city") or "")), (None, None))[1],
                }
                for mr in raw_map_rows
            ]
            speed_rows = [
                {"asn": a_int, "c_speed": cs, "cnt": int(round(cnt))} for (a_int, cs), cnt in speed_acc.items()
            ]
        elif is_real_ch:
            nh_span_s = (end - start).total_seconds() if start is not None and end is not None else 0.0
            sample_stride = _hs_effective_network_stride(
                service.client, service.service_id, start, end, respect_pytest=True
            )
            minute_counts: dict[int, int] | None = None
            if (
                sample_stride > 1
                and start is not None
                and end is not None
                and 0.0 < nh_span_s <= 86400.0
                and 0 < _n_buckets_for_clause(start, end, bs) <= 25
            ):
                key_info = _window_rows_cache_key(service.client, service.service_id, start, end)
                cached_mins = _bucket_rows_cache.get(key_info[0]) if key_info is not None else None
                cached_total = _cached_window_rows(service.client, service.service_id, start, end)
                if cached_mins is not None and cached_total is not None:
                    minute_counts = None if cached_mins is _WINDOW_ROWS_MISS else dict(cached_mins)
                elif cached_total is not None and cached_total > _HS_EXACT_MAX_ROWS:
                    minute_counts = _hs_bucket_rows_from_aggregates(
                        service.client, service.service_id, start, end, bucket_seconds=bs
                    )
            stride_sql, effective_stride = _network_budgeted_sample_clause(
                sample_stride,
                bucket_seconds=bs,
                start=start,
                end=end,
                minute_counts=minute_counts,
            )
            if not stride_sql:
                sample_stride = 1
                effective_stride = 1.0
            rtt_prewhere = f"{base_where}{filter_sql}{stride_sql} AND {_rtt_prewhere_cond(table)}"
            lat_any_expr = (
                "anyIf(ifNull(toString(`_cf_lat`), ''), isNotNull(`_cf_lat`)) AS lat, "
                "anyIf(ifNull(toString(`_cf_lon`), ''), isNotNull(`_cf_lon`)) AS lon, "
                if is_v2
                else (
                    "anyIf(custom_fields['lat'], custom_fields['lat'] != '') AS lat, "
                    "anyIf(custom_fields['lon'], custom_fields['lon'] != '') AS lon, "
                )
            )
            separate_metro = not map_only and map_asn != "all"
            combine_metro_in_map = not map_only and not separate_metro
            if combine_metro_in_map:
                # Aggregate each geo-bucket once before rolling up metro totals so ClickHouse updates TDigest states once per row.
                map_sql = (
                    "SELECT grouping(bucket_ts) AS is_metro, country, city, region, metro, bucket_ts, "
                    "anyIf(lat, lat != '') AS lat, anyIf(lon, lon != '') AS lon, "
                    "quantilesTDigestMerge(0.1, 0.5)(rtt_st) AS rtt_quants, "
                    "sum(pl_sum) / nullIf(sum(pl_cnt), 0) AS avg_ploss, "
                    "sum(err_cnt) * 100.0 / sum(n) AS error_pct, sum(n) AS reqs "
                    "FROM ("
                    f"WITH {rtt_expr} AS _rtt, {ploss_expr} AS _pl "
                    "SELECT country AS country, custom_fields['city'] AS city, custom_fields['region'] AS region, "
                    f"{metro_expr} AS metro, {bucket_expr} AS bucket_ts, "
                    f"{lat_any_expr}"
                    "quantilesTDigestState(0.1, 0.5)(_rtt) AS rtt_st, "
                    f"sum(_pl) AS pl_sum, count(_pl) AS pl_cnt, countIf({status_expr} >= 500) AS err_cnt, count() AS n "
                    f"FROM {table} PREWHERE {rtt_prewhere} AND country != ''{map_asn_sql} "
                    f"{'' if is_v2 else 'WHERE _rtt > 0 '}"
                    "GROUP BY country, city, region, metro, bucket_ts"
                    ") "
                    "GROUP BY GROUPING SETS ((country, city, region, metro, bucket_ts), (country, city, region, metro)) "
                    f"HAVING is_metro = 0 OR ({_VALID_METRO}) "
                    "QUALIFY row_number() OVER (PARTITION BY is_metro, bucket_ts ORDER BY reqs DESC) "
                    "<= if(is_metro = 1, 200, 100) "
                    "ORDER BY is_metro DESC, bucket_ts ASC, reqs DESC LIMIT 20000 BY is_metro"
                )
            else:
                map_sql = (
                    f"WITH {rtt_expr} AS _rtt "
                    "SELECT country AS country, custom_fields['city'] AS city, custom_fields['region'] AS region, "
                    f"{metro_expr} AS metro, {bucket_expr} AS bucket_ts, "
                    f"{lat_any_expr}"
                    "quantilesTDigest(0.1, 0.5)(_rtt) AS rtt_quants, "
                    f"avg({ploss_expr}) AS avg_ploss, {err_pct_expr}, count() AS reqs "
                    f"FROM {table} PREWHERE {rtt_prewhere} AND country != ''{map_asn_sql} "
                    f"{'' if is_v2 else 'WHERE _rtt > 0 '}"
                    "GROUP BY country, city, region, metro, bucket_ts "
                    "ORDER BY bucket_ts ASC, reqs DESC LIMIT 100 BY bucket_ts LIMIT 20000"
                )
            metro_sql = (
                f"WITH {rtt_expr} AS _rtt "
                f"SELECT country AS country, custom_fields['city'] AS city, custom_fields['region'] AS region, "
                f"{metro_expr} AS metro, "
                f"quantilesTDigest(0.1, 0.5)(_rtt) AS rtt_quants, "
                f"avg({ploss_expr}) AS avg_ploss, {err_pct_expr}, count() AS total_reqs "
                f"FROM {table} PREWHERE {rtt_prewhere} AND country != '' "
                f"WHERE {'' if is_v2 else '_rtt > 0 AND '}{_VALID_METRO} "
                "GROUP BY country, city, region, metro ORDER BY total_reqs DESC LIMIT 200"
            )

            def _resolve_top_asns_and_heatmap() -> tuple[list[dict[str, Any]], list[dict[str, Any]] | None, str]:
                local_top_asns: list[int] = []
                local_speed_rows: list[dict[str, Any]] | None = None
                if not filter_sql and start is not None and end is not None:
                    shared_asns = _await_top_asn_fut(top_asn_fut)
                    local_top_asns = [asn for asn in shared_asns or [] if asn > 0][:top_n]
                    if not local_top_asns:
                        from backend.high_scale.aggregate_query import (
                            _CLEAN_PAIRS_REF,
                            _hourly_edge_time_clause,
                            _hourly_rollup_plan_cte,
                            _hourly_rollup_v2_sql,
                            _resolve_hourly_rollup_plan,
                            can_use_hourly_rollup,
                            hourly_rollup_params,
                            hourly_rollup_sql,
                        )

                        hourly_bounds = can_use_hourly_rollup(service.client, "request", start, end)
                        agg_table = request_aggregates_read_table()
                        agg_fence = visible_publication_fence_sql(
                            "request_aggregate", client=service.client, service_id=service.service_id
                        )
                        if hourly_bounds is not None:
                            h_start, h_end = hourly_bounds
                            edge_clause = _hourly_edge_time_clause(start, end, h_start, h_end)
                            plan = _resolve_hourly_rollup_plan(
                                service.client,
                                service.service_id,
                                h_start,
                                h_end,
                                query_tag="hs_network:top_asns_plan",
                            )
                            cte_prefix = _hourly_rollup_plan_cte(plan) if plan is not None else ""
                            union_sql = (
                                _hourly_rollup_v2_sql(
                                    select="value AS asn_s, sum(request_count) AS cnt",
                                    where="dimension='asn' AND value != ''",
                                    group_by="asn_s",
                                    plan=plan,
                                    clean_pairs_sql=_CLEAN_PAIRS_REF if plan.clean_pairs else None,
                                )
                                if plan is not None
                                else hourly_rollup_sql(
                                    service.client,
                                    service.service_id,
                                    select="value AS asn_s, sum(request_count) AS cnt",
                                    where="dimension='asn' AND value != ''",
                                    group_by="asn_s",
                                )
                            )
                            if edge_clause is not None:
                                union_sql += (
                                    f" UNION ALL SELECT value AS asn_s, sum(request_count) AS cnt FROM {agg_table} "
                                    f"WHERE service_id={{service_id:String}} AND dimension='asn' AND value != '' AND {edge_clause} AND {agg_fence} GROUP BY asn_s"
                                )
                            top_asn_sql = (
                                f"{cte_prefix}SELECT toInt32OrNull(asn_s) AS asn, sum(cnt) AS cnt FROM ({union_sql}) "
                                f"GROUP BY asn HAVING asn > 0 ORDER BY cnt DESC LIMIT {top_n}"
                            )
                            top_asn_rows = trace.run(
                                "top_asns",
                                lambda: service.client.execute(
                                    top_asn_sql, {**params, **hourly_rollup_params(h_start, h_end)}
                                ),
                                source="projection",
                            )
                        else:
                            top_asn_sql = (
                                f"SELECT toInt32OrNull(value) AS asn, sum(request_count) AS cnt FROM {agg_table} "
                                f"WHERE service_id={{service_id:String}} AND dimension='asn' AND value != '' "
                                f"AND bucket_start >= {{start:DateTime64(3)}} AND bucket_start < {{end:DateTime64(3)}} AND {agg_fence} "
                                f"GROUP BY asn HAVING asn > 0 ORDER BY cnt DESC LIMIT {top_n}"
                            )
                            top_asn_rows = trace.run(
                                "top_asns",
                                lambda: service.client.execute(top_asn_sql, params),
                                source="projection",
                            )
                        local_top_asns = [int(r["asn"]) for r in top_asn_rows if int(r.get("asn") or 0) > 0][:top_n]
                if not local_top_asns:
                    asn_non_empty = "`_cf_asn` IS NOT NULL" if is_v2 else "custom_fields['asn'] != ''"
                    speed_sql = (
                        f"SELECT {asn_expr} AS asn, custom_fields['c_speed'] AS c_speed, count() AS cnt "
                        f"FROM {table} PREWHERE {rtt_prewhere} AND {asn_non_empty} "
                        f"WHERE {asn_expr} > 0{'' if is_v2 else f' AND {rtt_expr} > 0'} GROUP BY asn, c_speed ORDER BY cnt DESC LIMIT {top_n * 20}"
                    )
                    local_speed_rows = trace.run(
                        "speed", lambda: service.client.execute(speed_sql, params), source="fact"
                    )
                    asn_totals: dict[int, int] = {}
                    for r in local_speed_rows:
                        if (a_int := int(r.get("asn") or 0)) > 0:
                            asn_totals[a_int] = asn_totals.get(a_int, 0) + int(r["cnt"])
                    local_top_asns = sorted(asn_totals, key=lambda a: asn_totals[a], reverse=True)[:top_n]
                if is_v2:
                    asn_in_filter = (
                        f" AND `_cf_asn` IN ({', '.join(str(int(a)) for a in local_top_asns)})"
                        if local_top_asns
                        else " AND 1=0"
                    )
                else:
                    asn_str_in = ", ".join(repr(str(a)) for a in local_top_asns)
                    asn_in_filter = f" AND custom_fields['asn'] IN ({asn_str_in})" if local_top_asns else " AND 1=0"
                h_sql = (
                    "SELECT _iw AS is_whole, asn, _bkt AS bucket_ts, sum(n) AS reqs, "
                    "quantileTDigestMergeIf(0.5)(tp_st, _iw = 0) AS throughput_bps, "
                    "sum(rtt_sum) / nullIf(sum(rtt_cnt), 0) AS rtt_avg_us, "
                    "quantilesTDigestMerge(0.1, 0.5, 0.95, 0.99)(rtt_st) AS rtt_quants, "
                    "quantileTDigestMerge(0.5)(rmin_st) AS rtt_baseline_us, "
                    "quantileTDigestMergeIf(0.5)(rcong_st, _iw = 0) AS rtt_congestion_us, "
                    "sum(pl_sum) / nullIf(sum(pl_cnt), 0) AS avg_ploss, "
                    "quantileTDigestMergeIf(0.5)(rvar_st, _iw = 0) AS rtt_jitter_us, "
                    "sum(err_cnt) * 100.0 / sum(n) AS error_pct, "
                    "sumMapIf(speed_map_st.1, speed_map_st.2, _iw = 0) AS speed_map "
                    "FROM ("
                    f"WITH {rtt_expr} AS _rtt, {rtt_min_expr} AS _rtt_min, {rtt_var_expr} AS _rtt_var, "
                    f"{elapsed_expr} AS _elapsed, {ploss_expr} AS _pl, custom_fields['c_speed'] AS _c_speed "
                    f"SELECT {asn_expr} AS asn, {bucket_expr} AS bucket_ts, "
                    "count() AS n, "
                    f"quantileTDigestState(0.5)(if({_NET_HIT} AND _elapsed > 0, {resp_bytes_expr} * 1000000.0 / _elapsed, NULL)) AS tp_st, "
                    "sum(_rtt) AS rtt_sum, count(_rtt) AS rtt_cnt, "
                    "quantilesTDigestState(0.1, 0.5, 0.95, 0.99)(_rtt) AS rtt_st, "
                    "quantileTDigestState(0.5)(_rtt_min) AS rmin_st, "
                    "quantileTDigestState(0.5)(_rtt - _rtt_min) AS rcong_st, "
                    "sum(_pl) AS pl_sum, count(_pl) AS pl_cnt, "
                    "quantileTDigestState(0.5)(_rtt_var) AS rvar_st, "
                    f"countIf({status_expr} >= 500) AS err_cnt, "
                    "sumMapIf([_c_speed], [toUInt64(1)], _c_speed != '') AS speed_map_st "
                    f"FROM {table} PREWHERE {rtt_prewhere}{asn_in_filter} "
                    f"{'' if is_v2 else 'WHERE _rtt > 0 '}"
                    "GROUP BY asn, bucket_ts"
                    ") "
                    "ARRAY JOIN [toUInt8(0), toUInt8(1)] AS _iw "
                    "GROUP BY _iw, asn, if(_iw = 1, toInt64(0), toInt64(bucket_ts)) AS _bkt "
                    f"ORDER BY is_whole DESC, reqs DESC LIMIT {top_n * 201}"
                )
                return service.client.execute(h_sql, params), local_speed_rows, h_sql

            parallel_tasks: list[tuple[str, Callable[[], Any]]] = [
                ("map", partial(service.client.execute, map_sql, params)),
            ]
            if not map_only:
                parallel_tasks.insert(0, ("heatmap_pipeline", _resolve_top_asns_and_heatmap))
            if separate_metro:
                parallel_tasks.append(("metro", partial(service.client.execute, metro_sql, params)))
            if not map_only and _want_shielding(sections):
                parallel_tasks.append(
                    (
                        "shielding_analysis",
                        lambda: _shielding_analysis(
                            service, start, end, getattr(req, "filters", None), window_rows_fn=eff_window_rows_fn
                        ),
                    )
                )
            q_results = trace.run_parallel(
                parallel_tasks,
                source="fact",
                max_workers=len(parallel_tasks),
                thread_name_prefix="hs-net-health",
            )
            raw_speed_rows: list[dict[str, Any]] | None = None
            heatmap_sql = ""
            if not map_only:
                raw_heatmap_rows, raw_speed_rows, heatmap_sql = q_results["heatmap_pipeline"]
                q_results["heatmap"] = raw_heatmap_rows
            section_strides: dict[str, int | float] = {
                "heatmap": effective_stride,
                "map": effective_stride,
                "metro": effective_stride,
            }
            if sample_stride > 1:
                fallback_specs: list[tuple[str, str]] = []
                if not map_only and heatmap_sql and not q_results.get("heatmap") and " AND 1=0" not in heatmap_sql:
                    fallback_specs.append(("heatmap", heatmap_sql))
                if not q_results.get("map"):
                    fallback_specs.append(("map", map_sql))
                if separate_metro and not q_results.get("metro"):
                    fallback_specs.append(("metro", metro_sql))
                if fallback_specs:
                    if nh_span_s > 86400:
                        slice_clause, slice_scale = _hs_active_slice_pk_clause(
                            service.client, service.service_id, start, end
                        )
                        if slice_clause:
                            slice_tasks = [
                                (
                                    f"{name}_fallback",
                                    partial(service.client.execute, sql.replace(stride_sql, slice_clause), params),
                                )
                                for name, sql in fallback_specs
                            ]
                            slice_res = trace.run_parallel(
                                slice_tasks,
                                source="fact",
                                max_workers=len(slice_tasks),
                                thread_name_prefix="hs-net-health-fb",
                            )
                            for name, _ in fallback_specs:
                                fb_rows = slice_res.get(f"{name}_fallback", [])
                                if fb_rows:
                                    q_results[name] = fb_rows
                                    section_strides[name] = slice_scale
                        elif _hs_window_small_enough_for_exact(
                            service.client, service.service_id, start, end, max_span_s=math.inf
                        ):
                            exact_tasks = [
                                (
                                    f"{name}_fallback",
                                    partial(service.client.execute, sql.replace(stride_sql, ""), params),
                                )
                                for name, sql in fallback_specs
                            ]
                            exact_res = trace.run_parallel(
                                exact_tasks,
                                source="fact",
                                max_workers=len(exact_tasks),
                                thread_name_prefix="hs-net-health-fb",
                            )
                            for name, _ in fallback_specs:
                                q_results[name] = exact_res.get(f"{name}_fallback", [])
                                section_strides[name] = 1
                        else:
                            wider_stride = max(10, int(sample_stride) // 10)
                            wider_clause = _network_time_sample_clause(wider_stride, start=start, end=end)
                            if wider_clause and wider_clause != stride_sql:
                                wider_tasks = [
                                    (
                                        f"{name}_fallback",
                                        partial(service.client.execute, sql.replace(stride_sql, wider_clause), params),
                                    )
                                    for name, sql in fallback_specs
                                ]
                                wider_res = trace.run_parallel(
                                    wider_tasks,
                                    source="fact",
                                    max_workers=len(wider_tasks),
                                    thread_name_prefix="hs-net-health-fb",
                                )
                                for name, _ in fallback_specs:
                                    fb_rows = wider_res.get(f"{name}_fallback", [])
                                    if fb_rows:
                                        q_results[name] = fb_rows
                                        section_strides[name] = wider_stride
                    else:
                        fb_stride = _burst_ordinal_fallback_stride(nh_span_s, sample_stride)
                        ord_clause = f" AND line_ordinal % {fb_stride} = 0"
                        if fb_stride > 1 and ord_clause != stride_sql:
                            ord_tasks = [
                                (
                                    f"{name}_fallback",
                                    partial(service.client.execute, sql.replace(stride_sql, ord_clause), params),
                                )
                                for name, sql in fallback_specs
                            ]
                            ord_res = trace.run_parallel(
                                ord_tasks,
                                source="fact",
                                max_workers=len(ord_tasks),
                                thread_name_prefix="hs-net-health-fb",
                            )
                            still_empty: list[tuple[str, str]] = []
                            for name, sql in fallback_specs:
                                fb_rows = ord_res.get(f"{name}_fallback", [])
                                if fb_rows:
                                    q_results[name] = fb_rows
                                    section_strides[name] = fb_stride
                                else:
                                    still_empty.append((name, sql))
                            fallback_specs = still_empty
                        if fallback_specs:
                            exact_tasks = [
                                (
                                    f"{name}_fallback",
                                    partial(service.client.execute, sql.replace(stride_sql, ""), params),
                                )
                                for name, sql in fallback_specs
                            ]
                            exact_res = trace.run_parallel(
                                exact_tasks,
                                source="fact",
                                max_workers=len(exact_tasks),
                                thread_name_prefix="hs-net-health-fb",
                            )
                            for name, _ in fallback_specs:
                                q_results[name] = exact_res.get(f"{name}_fallback", [])
                                section_strides[name] = 1
            heatmap_stride = section_strides["heatmap"]
            map_stride = section_strides["map"]
            metro_stride = section_strides["metro"]
            active_sections = ["map"]
            if not map_only:
                active_sections.append("heatmap")
            if separate_metro:
                active_sections.append("metro")
            approx_stride = max((section_strides[name] for name in active_sections), default=1)
            shielding = q_results.get("shielding_analysis") if (not map_only and _want_shielding(sections)) else None

            def _unpack_rtt_quants(row: dict[str, Any], expect: int) -> dict[str, Any]:
                quants = row.get("rtt_quants")
                if isinstance(quants, (list, tuple)) and len(quants) == expect:
                    if expect == 4:
                        return {
                            **row,
                            "rtt_p10_us": quants[0],
                            "rtt_med_us": quants[1],
                            "rtt_p95_us": quants[2],
                            "rtt_p99_us": quants[3],
                        }
                    return {**row, "rtt_p10_us": quants[0], "rtt_med_us": quants[1]}
                return row

            all_heatmap_rows = [_unpack_rtt_quants(r, 4) for r in q_results.get("heatmap", [])]
            heatmap_rows = [r for r in all_heatmap_rows if int(r.get("is_whole") or 0) == 0]
            whole_asn_rows = [r for r in all_heatmap_rows if int(r.get("is_whole") or 0) == 1]
            raw_map_rows = []
            metro_rows = [
                {**_unpack_rtt_quants(r, 2), "total_reqs": int(round(int(r.get("total_reqs") or 0) * metro_stride))}
                for r in q_results.get("metro", [])
            ]
            for row in q_results.get("map", []):
                mr = _unpack_rtt_quants(row, 2)
                if int(mr.get("is_metro") or 0):
                    metro_rows.append({**mr, "total_reqs": int(round(int(mr["reqs"]) * map_stride))})
                else:
                    raw_map_rows.append(mr)
            pct_acc = {}
            speed_acc_f: dict[tuple[int, str], float] = {}
            asn_whole_scores_raw = {}
            whole_pct_rows = []
            for wr in whole_asn_rows:
                if wr.get("asn") is None:
                    continue
                a_int = int(wr["asn"])
                whole_pct_rows.append(
                    {
                        "asn": a_int,
                        "p95": wr.get("rtt_p95_us"),
                        "p99": wr.get("rtt_p99_us"),
                    }
                )
                w_med = _flt(wr.get("rtt_med_us"))
                w_p10 = _flt(wr.get("rtt_p10_us"))
                if w_p10 is None:
                    w_p10 = _flt(wr.get("rtt_baseline_us"))
                w_pkt = _flt(wr.get("avg_ploss"))
                w_err = _flt(wr.get("error_pct"))
                if w_med is not None:
                    asn_whole_scores_raw[a_int] = _health_score(
                        w_med, max(1.0, w_p10 if w_p10 is not None else w_med), w_pkt, w_err
                    )
            for hr in heatmap_rows:
                if hr.get("asn") is None:
                    continue
                a_int = int(hr["asn"])
                rq = float(hr.get("reqs") or 0)
                if rq > 0 and not whole_pct_rows:
                    acc = pct_acc.setdefault(a_int, [0.0, 0.0, 0.0, 0.0])
                    if hr.get("rtt_p95_us") is not None:
                        acc[0] += float(hr["rtt_p95_us"]) * rq
                        acc[1] += rq
                    if hr.get("rtt_p99_us") is not None:
                        acc[2] += float(hr["rtt_p99_us"]) * rq
                        acc[3] += rq
                sm = hr.get("speed_map")
                pairs: list[tuple[Any, Any]]
                if isinstance(sm, Mapping):
                    pairs = list(sm.items())
                elif isinstance(sm, (list, tuple)) and len(sm) == 2 and isinstance(sm[0], (list, tuple)):
                    pairs = list(zip(sm[0], sm[1], strict=False))
                else:
                    pairs = []
                for cs, cnt in pairs:
                    if cs:
                        k_cs = (a_int, str(cs))
                        speed_acc_f[k_cs] = speed_acc_f.get(k_cs, 0.0) + int(cnt) * heatmap_stride
            pct_rows = whole_pct_rows or [
                {
                    "asn": a_int,
                    "p95": (v[0] / v[1]) if v[1] > 0 else None,
                    "p99": (v[2] / v[3]) if v[3] > 0 else None,
                }
                for a_int, v in pct_acc.items()
            ]
            if heatmap_stride > 1:
                heatmap_rows = [
                    {**r, "reqs": int(round(int(r.get("reqs") or 0) * heatmap_stride))} for r in heatmap_rows
                ]
            if map_stride > 1:
                raw_map_rows = [
                    {**mr, "reqs": int(round(int(mr.get("reqs") or 0) * map_stride))} for mr in raw_map_rows
                ]
            coord_lookup = {}
            for mr in raw_map_rows:
                if _flt(mr.get("lat")) is not None and _flt(mr.get("lon")) is not None:
                    ckey = (str(mr.get("country") or ""), str(mr.get("city") or ""))
                    if ckey not in coord_lookup:
                        coord_lookup[ckey] = (mr.get("lat"), mr.get("lon"))
            map_rows = [
                {
                    **mr,
                    "lat": mr.get("lat")
                    if _flt(mr.get("lat")) is not None
                    else coord_lookup.get((str(mr.get("country") or ""), str(mr.get("city") or "")), (None, None))[0],
                    "lon": mr.get("lon")
                    if _flt(mr.get("lon")) is not None
                    else coord_lookup.get((str(mr.get("country") or ""), str(mr.get("city") or "")), (None, None))[1],
                }
                for mr in raw_map_rows
            ]
            if raw_speed_rows is not None:
                speed_rows = [
                    {**r, "cnt": int(round(int(r.get("cnt") or 0) * effective_stride))}
                    for r in raw_speed_rows
                    if r.get("c_speed")
                ]
            else:
                speed_rows = [
                    {"asn": a_int, "c_speed": cs, "cnt": int(round(cnt))} for (a_int, cs), cnt in speed_acc_f.items()
                ]
        else:
            top_asn_subquery = (
                f"SELECT {asn_expr} FROM {table} "
                f"WHERE {rtt_where} AND {asn_expr} > 0 "
                f"GROUP BY {asn_expr} ORDER BY count() DESC LIMIT {top_n}"
            )
            lat_lon_expr = (
                "any(`_cf_lat`) AS lat, any(`_cf_lon`) AS lon, "
                if is_v2
                else "any(toFloat64OrNull(custom_fields['lat'])) AS lat, any(toFloat64OrNull(custom_fields['lon'])) AS lon, "
            )
            health_queries: tuple[tuple[str, str], ...] = (
                (
                    "heatmap",
                    _ch_fact_query(
                        f"{asn_expr} AS asn, {bucket_expr} AS bucket_ts, count() AS reqs, "
                        f"median(if({_NET_HIT} AND {elapsed_expr} > 0, {resp_bytes_expr} * 1000000.0 / {elapsed_expr}, NULL)) AS throughput_bps, "
                        f"avg({rtt_expr}) AS rtt_avg_us, median({rtt_expr}) AS rtt_med_us, quantile(0.1)({rtt_expr}) AS rtt_p10_us, "
                        f"median({rtt_min_expr}) AS rtt_baseline_us, "
                        f"median({rtt_expr} - {rtt_min_expr}) AS rtt_congestion_us, avg({ploss_expr}) AS avg_ploss, "
                        f"median({rtt_var_expr}) AS rtt_jitter_us, {err_pct_expr}",
                        f"{rtt_where} AND {asn_expr} > 0 AND {asn_expr} IN ({top_asn_subquery})",
                        group_by="asn, bucket_ts",
                        order_by="reqs DESC",
                        limit=top_n * 200,
                        table=table,
                    ),
                ),
                (
                    "map",
                    _ch_fact_query(
                        "country AS country, custom_fields['city'] AS city, "
                        f"{lat_lon_expr}"
                        f"{metro_expr} AS metro, {bucket_expr} AS bucket_ts, "
                        f"median({rtt_expr}) AS rtt_med_us, quantile(0.1)({rtt_expr}) AS rtt_p10_us, "
                        f"avg({ploss_expr}) AS avg_ploss, {err_pct_expr}, count() AS reqs",
                        f"{rtt_where} AND country != ''{map_asn_sql}",
                        group_by="country, city, metro, bucket_ts",
                        order_by="bucket_ts ASC, reqs DESC LIMIT 50 BY bucket_ts",
                        limit=15000,
                        table=table,
                    ),
                ),
                (
                    "metro",
                    _ch_fact_query(
                        "country AS country, custom_fields['city'] AS city, custom_fields['region'] AS region, "
                        f"{metro_expr} AS metro, median({rtt_expr}) AS rtt_med_us, quantile(0.1)({rtt_expr}) AS rtt_p10_us, "
                        f"avg({ploss_expr}) AS avg_ploss, {err_pct_expr}, count() AS total_reqs",
                        f"{rtt_where} AND country != '' AND {_VALID_METRO}",
                        group_by="country, city, region, metro",
                        order_by="total_reqs DESC",
                        limit=200,
                        table=table,
                    ),
                ),
                (
                    "speed",
                    _ch_fact_query(
                        f"{asn_expr} AS asn, custom_fields['c_speed'] AS c_speed, count() AS cnt",
                        f"{rtt_where} AND {asn_expr} > 0 AND custom_fields['c_speed'] != ''",
                        group_by="asn, c_speed",
                        order_by="cnt DESC",
                        limit=top_n * 20,
                        table=table,
                    ),
                ),
                (
                    "percentiles",
                    _ch_fact_query(
                        f"{asn_expr} AS asn, quantile(0.95)({rtt_expr}) AS p95, quantile(0.99)({rtt_expr}) AS p99",
                        f"{rtt_where} AND {asn_expr} > 0",
                        group_by="asn",
                        order_by="count() DESC",
                        limit=top_n * 5,
                        table=table,
                    ),
                ),
            )
            active_queries = tuple((name, sql) for name, sql in health_queries if not map_only or name == "map")
            parallel_tasks = [(name, partial(service.client.execute, sql, params)) for name, sql in active_queries]
            if _want_shielding(sections):
                parallel_tasks.append(
                    (
                        "shielding_analysis",
                        lambda: _shielding_analysis(
                            service, start, end, getattr(req, "filters", None), window_rows_fn=eff_window_rows_fn
                        ),
                    )
                )
            q_results = trace.run_parallel(
                parallel_tasks,
                source="fact",
                max_workers=len(parallel_tasks),
                thread_name_prefix="hs-net-health",
            )
            shielding = q_results.get("shielding_analysis") if _want_shielding(sections) else None
            heatmap_rows, map_rows, metro_rows, speed_rows, pct_rows = (
                q_results.get(k, []) for k in ("heatmap", "map", "metro", "speed", "percentiles")
            )
            asn_whole_scores_raw = {}

        heatmap_rows = [r for r in heatmap_rows if int(r.get("asn") or 0) > 0]
        all_asns_seen: dict[int, int] = {}
        for r in heatmap_rows:
            all_asns_seen[int(r["asn"])] = all_asns_seen.get(int(r["asn"]), 0) + int(r["reqs"])
        top_asns = sorted(all_asns_seen, key=lambda a: all_asns_seen[a], reverse=True)[:top_n]
        top_asn_set, asn_labels = set(top_asns), resolve_asn_display_labels(service.service_id, top_asns)

        all_buckets = (
            generate_epoch_aligned_buckets(start, end - timedelta(microseconds=1), bs)
            if start is not None and end is not None and end > start
            else []
        )
        bucket_idx = {b: i for i, b in enumerate(all_buckets)}

        asn_speed_mix = build_asn_speed_mix(
            (r["asn"], r["c_speed"], r["cnt"]) for r in speed_rows if r["asn"] is not None
        )
        asn_rtt_pct = {
            int(r["asn"]): {"p95_rtt_us": _flt(r["p95"]), "p99_rtt_us": _flt(r["p99"])}
            for r in pct_rows
            if r["asn"] is not None
        }

        asn_bucket_data: dict[int, dict[str, dict]] = {}
        for r in heatmap_rows:
            if (
                r["asn"] is None
                or (asn := int(r["asn"])) not in top_asn_set
                or (bucket := _fmt_ts(int(r["bucket_ts"]))) not in bucket_idx
            ):
                continue
            tp, rtt_med, rtt_cong, pkt, jitter, err = (
                _flt(r.get("throughput_bps")),
                _flt(r.get("rtt_med_us")),
                _flt(r["rtt_congestion_us"]),
                _flt(r["avg_ploss"]),
                _flt(r["rtt_jitter_us"]),
                _flt(r["error_pct"]),
            )
            rtt_base = _flt(r.get("rtt_p10_us"))
            if rtt_base is None:
                rtt_base = _flt(r.get("rtt_baseline_us"))
            hs = (
                _health_score(rtt_med, max(1.0, rtt_base if rtt_base is not None else rtt_med), pkt, err)
                if rtt_med is not None
                else _health_score(tp, rtt_cong, pkt, jitter, err)
            )
            asn_bucket_data.setdefault(asn, {})[bucket] = {
                "bucket_idx": bucket_idx[bucket],
                "bucket": bucket,
                "throughput_bps": _flt(tp, 0),
                "rtt_med_us": _flt(rtt_med, 0),
                "rtt_baseline_us": _flt(r["rtt_baseline_us"], 0),
                "rtt_congestion_us": _flt(rtt_cong, 0),
                "avg_ploss": _flt(pkt, 5),
                "rtt_jitter_us": _flt(jitter, 0),
                "error_pct": _flt(err, 2),
                "health_score": hs,
                "reqs": int(r["reqs"]),
            }

        heatmap = [
            {
                "asn": asn,
                "label": asn_labels.get(asn, f"AS{asn}"),
                "total_reqs": all_asns_seen.get(asn, 0),
                "buckets": list(asn_bucket_data.get(asn, {}).values()),
            }
            for asn in top_asns
        ]

        has_metro = any(_parse_metro_code(r.get("metro")) is not None for r in (*map_rows, *metro_rows))
        cbsa_map: dict = {}
        if has_metro:
            try:
                from backend.core import fos_client as _db

                cbsa_map = _db._get_cbsa_map()
            except Exception:
                cbsa_map = {}

        cities_list: list[dict[str, Any]] = []
        cities_index: dict[tuple[str, float | None, float | None], int] = {}

        def _intern_city(name: str, lat: float | None, lon: float | None) -> int:
            if (idx := cities_index.get((name, lat, lon))) is None:
                idx = cities_index[(name, lat, lon)] = len(cities_list)
                cities_list.append({"name": name, "lat": lat, "lon": lon})
            return idx

        def _geo_health_score(row: Mapping[str, Any], pkt: float | None, err: float | None) -> float:
            rtt_med = _flt(row.get("rtt_med_us"))
            if rtt_med is None:
                return _health_score(None, None, pkt, None, err)
            rtt_base = _flt(row.get("rtt_p10_us"))
            if rtt_base is None:
                rtt_base = _flt(row.get("rtt_baseline_us"))
            return _health_score(rtt_med, max(1.0, rtt_base if rtt_base is not None else rtt_med), pkt, err)

        map_by_bucket: dict[str, list[dict]] = {}
        countries_set: set[str] = set()
        # Accumulate full-window per-country health scores across all map_rows before
        # per-bucket LIMIT 50 truncation so worst_country does not shift with bucket_seconds (NET-02).
        country_health_agg: dict[str, list[float]] = {}
        for r in map_rows:
            if ctry := (r["country"] or ""):
                countries_set.add(ctry)
            pkt, err = _flt(r["avg_ploss"]), _flt(r["error_pct"])
            row_reqs = int(r["reqs"])
            row_hs = _geo_health_score(r, pkt, err)
            if ctry and row_reqs > 0:
                c_acc = country_health_agg.setdefault(ctry, [0.0, 0.0])
                c_acc[0] += row_hs * row_reqs
                c_acc[1] += row_reqs
            if (bucket := _fmt_ts(int(r["bucket_ts"]))) not in bucket_idx:
                continue
            metro_code, city = _parse_metro_code(r.get("metro")), r["city"] or ""
            display_city = (
                cbsa_map.get(str(metro_code), city.title() if city else "")
                if metro_code is not None
                else (city.title() if city else "")
            )
            bucket_list = map_by_bucket.setdefault(bucket, [])
            if len(bucket_list) < 50:
                bucket_list.append(
                    {
                        "country": ctry,
                        "city_idx": _intern_city(display_city, _flt(r["lat"]), _flt(r["lon"])),
                        "metro_code": metro_code,
                        "rtt_med_us": _flt(r.get("rtt_med_us")),
                        "avg_ploss": pkt,
                        "error_pct": _flt(err, 2),
                        "health_score": row_hs,
                        "reqs": row_reqs,
                    }
                )

        map_buckets = (
            [{"bucket_idx": i, "bucket": b, "cities": map_by_bucket.get(b, [])} for i, b in enumerate(all_buckets)]
            if map_by_bucket
            else []
        )

        raw_metro_entries: list[dict[str, Any]] = []
        for r in metro_rows:
            metro_code = _parse_metro_code(r.get("metro"))
            if metro_code is None:
                continue
            ctry, city, region = r["country"] or "", r["city"] or "", r["region"] or ""
            pkt, err = _flt(r["avg_ploss"]), _flt(r["error_pct"])
            hs, reqs = _geo_health_score(r, pkt, err), int(r["total_reqs"])
            city_name = cbsa_map.get(str(metro_code), city)
            display = format_city_label(city_name, ctry, region)
            raw_metro_entries.append(
                {
                    "country": ctry,
                    "region": region,
                    "raw_city": city,
                    "city": display,
                    "total_reqs": reqs,
                    "health_score": hs,
                }
            )
        metro_leaderboard = deduplicate_metro_leaderboard(raw_metro_entries)

        leaderboard = build_network_asn_leaderboard(
            top_asns=top_asns,
            asn_bucket_data=asn_bucket_data,
            all_buckets=all_buckets,
            bucket_seconds=bs,
            all_asns_seen=all_asns_seen,
            asn_speed_mix=asn_speed_mix,
            asn_rtt_pct=asn_rtt_pct,
            asn_labels=asn_labels,
            asn_whole_scores=asn_whole_scores_raw or None,
        )

        rtt_pairs = [
            (
                float(r["rtt_avg_us"]) if r.get("rtt_avg_us") is not None else float(r["rtt_med_us"]),
                max(0, int(r.get("reqs") or 0)),
            )
            for r in heatmap_rows
            if (r.get("rtt_avg_us") if r.get("rtt_avg_us") is not None else r.get("rtt_med_us")) is not None
        ]
        raw_summary = compute_network_global_summary(
            leaderboard=leaderboard,
            rtt_values=[v for v, _ in rtt_pairs],
            rtt_weights=[w for _, w in rtt_pairs],
            total_reqs=sum(int(r["reqs"]) for r in heatmap_rows),
            map_buckets=map_buckets,
            cities_list=cities_list,
        )
        worst_country_entry = raw_summary["worst_country"]
        if country_health_agg:
            total_country_reqs = sum(v[1] for v in country_health_agg.values())
            scored_countries = [
                (ctry, round(v[0] / v[1], 1), v[1]) for ctry, v in country_health_agg.items() if v[1] > 0
            ]
            sig_countries = [c for c in scored_countries if c[2] > total_country_reqs * 0.01]
            pool = sig_countries or scored_countries
            if pool:
                wc_code, wc_score, _ = min(
                    pool,
                    key=lambda c: (
                        c[1],
                        -c[2],
                        normalized_codepoint_key(COUNTRY_MAP.get(c[0], c[0])),
                        normalized_codepoint_key(c[0]),
                    ),
                )
                worst_country_entry = {"label": COUNTRY_MAP.get(wc_code, wc_code), "score": wc_score}
        summary = NetworkHealthSummary(
            global_health_score=raw_summary["global_health_score"],
            avg_rtt_ms=raw_summary["avg_rtt_ms"],
            total_reqs=raw_summary["total_reqs"],
            worst_asn=NetworkWorstEntry(**raw_summary["worst_asn"]) if raw_summary["worst_asn"] else None,
            worst_country=NetworkWorstEntry(**worst_country_entry) if worst_country_entry else None,
        )
        want_map = not sections or bool(set(sections) & {"health", "map_buckets", "cities"})
        req_metric = str(getattr(req, "metric", "health_score") or "health_score")
        approx_meta_health = _network_approximation(
            approx_stride if is_real_ch else 1, approximate_quantiles=is_real_ch
        )
        if v2_truncated_notes:
            existing_note = str(approx_meta_health.get("_approx_note") or "").strip()
            trunc_text = " ".join(v2_truncated_notes)
            approx_meta_health["_approx_note"] = (
                f"{existing_note} {trunc_text}".strip() if existing_note else trunc_text
            )
        payload: dict[str, Any] = {
            **approx_meta_health,
            "available": True,
            "has_data": bool(heatmap_rows or map_rows),
            "section_timings": trace.timings(),
            "metric": req_metric,
            "bucket_seconds": bs,
            "buckets": all_buckets,
            "heatmap": heatmap,
            "map_buckets": map_buckets if want_map else [],
            "cities": [NetworkCityEntry(**c) for c in cities_list] if want_map else [],
            "leaderboard": leaderboard,
            "metro_leaderboard": metro_leaderboard,
            "summary": summary,
            "countries": sorted(countries_set),
            "has_metro": has_metro,
            "shielding_analysis": shielding,
        }
        _network_memo.put(memo_key, dict(payload))
        resp = NetworkHealthResponse.with_telemetry(
            **_network_memo.result(payload, state="miss"),
        )
        _network_model_cache[memo_key] = resp
        if is_real_ch:
            dumped = resp.model_dump(mode="json", by_alias=True)
            _network_json_cache[memo_key] = dumped
            object.__setattr__(resp, "_cached_json_dict", dumped)
        return resp

    if is_real_ch:
        resp, is_leader = coalesce(f"hs_net_health:{memo_key}", _compute_health)
        if not is_leader and (follower_hit := _fast_model_hit(memo_key)) is not None:
            return follower_hit
        return resp
    return _compute_health()


def _unpack_sum_map(val: Any) -> list[tuple[Any, Any]]:
    if isinstance(val, Mapping):
        return list(val.items())
    if isinstance(val, (list, tuple)) and len(val) == 2 and isinstance(val[0], (list, tuple)):
        return list(zip(val[0], val[1], strict=False))
    return []


def network_quality(
    service: HighScaleService,
    req: Any,
    start_time: str | None,
    end_time: str | None,
    *,
    pop_rollup_sink: Future[dict[str, tuple[int, int, Any, Any]] | None] | None = None,
    top_asn_sink: Future[list[int] | None] | None = None,
    active_minutes_fn: Callable[[], str] | None = None,
    v2_plan: _NetworkV2Plan = _NET_UNSET,
    hourly_plan_fn: Callable[[tuple[tuple[datetime, datetime], ...]], _NetworkHourlyPlan | None] | None = None,
    window_rows_fn: Callable[[], float | None] | None = None,
    scatter_fut: Future[list[dict[str, Any]]] | None = None,
    scatter_trace: HighScaleSections | None = None,
) -> NetworkQualityResponse:
    start, end = parse_time_window(start_time, end_time, utc=True)
    region_country = getattr(req, "region_country", "US") or "US"
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    is_real_ch = is_real_clickhouse_client(service.client)
    pop_rollup_cache_key: tuple[Any, ...] | None = (
        (
            service.service_id,
            client_cache_token(service.client),
            normalize_cache_bound(start),
            normalize_cache_bound(end),
        )
        if is_real_ch and start_time is not None and end_time is not None and not getattr(req, "filters", None)
        else None
    )

    def _finish_pop_rollup(val: dict[str, tuple[int, int, Any, Any]] | None) -> None:
        if pop_rollup_sink is not None and not pop_rollup_sink.done():
            pop_rollup_sink.set_result(val)

    def _finish_top_asn(val: list[int] | None) -> None:
        if top_asn_sink is not None and not top_asn_sink.done():
            top_asn_sink.set_result(val)

    def _asns_from_payload(payload_dict: Mapping[str, Any]) -> list[int] | None:
        rows = payload_dict.get("by_asn") or []
        asns = [int(r["value"]) for r in rows if str(r.get("value", "")).isdecimal() and int(r["value"]) > 0]
        return asns or None

    try:
        memo_key: str | None = None
        if is_real_ch and start_time is not None and end_time is not None:
            memo_key = service_digest_key(
                service.service_id,
                {
                    "ep": "hs_network_quality",
                    "cid": client_cache_token(service.client),
                    "s": normalize_cache_bound(start),
                    "e": normalize_cache_bound(end),
                    "f": serialize_filters_for_key(getattr(req, "filters", None) or {}),
                    "rc": str(region_country),
                    "rt": table,
                },
            )
            if (cached := _network_memo.get_with_telemetry(memo_key)) is not None:
                _finish_pop_rollup(
                    _pop_rollup_cache.get(pop_rollup_cache_key) if pop_rollup_cache_key is not None else None
                )
                _finish_top_asn(_asns_from_payload(cached))
                return NetworkQualityResponse.with_telemetry(**cached)

        def _compute_quality() -> dict[str, Any]:
            if memo_key is not None and (cached_inner := _network_memo.get_with_telemetry(memo_key)) is not None:
                _finish_pop_rollup(
                    _pop_rollup_cache.get(pop_rollup_cache_key) if pop_rollup_cache_key is not None else None
                )
                _finish_top_asn(_asns_from_payload(cached_inner))
                return cached_inner
            filter_sql, filter_params = _filter_clause(service.service_id, getattr(req, "filters", None), table=table)
            rtt_expr = _rtt_expr(table)
            asn_expr = _asn_expr(table)
            base_where = _base_where(table)
            rtt_prewhere_cond = _rtt_prewhere_cond(table)
            params = {
                "service_id": service.service_id,
                "start": start,
                "end": end,
                "region_country": region_country,
                **filter_params,
            }
            rtt_where = f"{_rtt_filter(table)}{filter_sql}"

            def _bar(group_expr: str, extra_where: str = "") -> list[dict]:
                scale_factor = (
                    _hs_effective_network_stride(service.client, service.service_id, start, end) if is_real_ch else 1
                )
                hash_clause = _network_time_sample_clause(scale_factor, start=start, end=end)
                if not hash_clause:
                    scale_factor = 1
                if is_real_ch and group_expr != asn_expr:
                    sql = (
                        f"SELECT {group_expr} AS label, avg({rtt_expr} / 1000.0) AS rtt_ms, count() AS reqs "
                        f"FROM {table} PREWHERE {base_where}{filter_sql}{extra_where}{hash_clause} "
                        f"AND {group_expr} != '' AND {rtt_prewhere_cond} "
                        f"WHERE {rtt_expr} > 0 GROUP BY label ORDER BY reqs DESC LIMIT 25"
                    )
                elif is_real_ch:
                    asn_non_empty = "`_cf_asn` IS NOT NULL" if is_v2 else "custom_fields['asn'] != ''"
                    sql = (
                        f"SELECT {group_expr} AS label, avg({rtt_expr} / 1000.0) AS rtt_ms, count() AS reqs "
                        f"FROM {table} PREWHERE {base_where}{filter_sql}{extra_where}{hash_clause} "
                        f"AND {asn_non_empty} AND {rtt_prewhere_cond} "
                        f"WHERE {group_expr} > 0 AND {rtt_expr} > 0 GROUP BY label ORDER BY reqs DESC LIMIT 25"
                    )
                else:
                    if group_expr == asn_expr:
                        extra_where += f" AND {asn_expr} > 0"
                    sql = _ch_fact_query(
                        f"{group_expr} AS label, avg({rtt_expr} / 1000.0) AS rtt_ms, count() AS reqs",
                        f"{rtt_where}{extra_where}",
                        group_by="label",
                        order_by="reqs DESC",
                        limit=25,
                        table=table,
                    )
                rows = service.client.execute(sql, params)
                if scale_factor > 1 and not rows:
                    scale_factor = 1
                    rows = service.client.execute(sql.replace(hash_clause, ""), params)
                return [
                    {
                        "value": str(r["label"]),
                        "label": str(r["label"]),
                        "rtt_ms": _flt(r["rtt_ms"], 2) or 0.0,
                        "reqs": int(r["reqs"]) * scale_factor,
                    }
                    for r in rows
                    if r["label"] is not None and r["label"] != ""
                ]

            trace = HighScaleSections(service.service_id, "network.quality")
            quality_v2_plan = (
                (
                    _resolve_network_v2_plan(service.client, service.service_id, start, end)
                    if v2_plan is _NET_UNSET
                    else v2_plan
                )
                if (is_real_ch and not filter_sql)
                else _NetworkV2Plan("unavailable")
            )
            v2_cov_status = (
                "incomplete"
                if (quality_v2_plan.status == "v2" and quality_v2_plan.gap_spans)
                else quality_v2_plan.status
            )
            use_v2_quality = quality_v2_plan.can_stitch_v2
            q_span_s = (end - start).total_seconds() if start is not None and end is not None else 0.0
            if not use_v2_quality:
                region_scale = (
                    _hs_effective_network_stride(
                        service.client, service.service_id, start, end, window_rows_fn=window_rows_fn
                    )
                    if is_real_ch
                    else 1
                )
                region_hash = _network_time_sample_clause(region_scale, start=start, end=end)
                if not region_hash:
                    region_scale = 1
            else:
                region_scale = 1
                region_hash = ""

            def _build_region_sql(r_hash: str, r_scale: int | float) -> str:
                reqs_expr = (
                    f"toUInt64(count() * {int(round(r_scale))}) AS reqs"
                    if abs(r_scale - round(r_scale)) < 1e-6
                    else f"toUInt64(round(count() * {r_scale})) AS reqs"
                )
                return (
                    f"SELECT 'region' AS dimension, custom_fields['region'] AS label, avg({rtt_expr} / 1000.0) AS rtt_ms, "
                    f"{reqs_expr} "
                    f"FROM {table} PREWHERE {base_where}{r_hash} AND country = {{region_country:String}} "
                    f"AND custom_fields['region'] != '' AND {rtt_prewhere_cond} "
                    f"WHERE {rtt_expr} > 0 GROUP BY label ORDER BY reqs DESC LIMIT 25"
                )

            def _rollup_bars_only() -> tuple[dict[str, list[dict]], dict[str, tuple[int, int, Any, Any]]]:
                fence = visible_publication_fence_sql(
                    "network_dimensions", client=service.client, service_id=service.service_id
                )
                want_pop_rollup = pop_rollup_sink is not None or (
                    pop_rollup_cache_key is not None and _pop_rollup_cache.get(pop_rollup_cache_key) is None
                )
                dim_stride = (
                    _network_dim_sample_stride(q_span_s) if (is_real_ch and not os.getenv("PYTEST_CURRENT_TEST")) else 1
                )
                dim_sample, dim_scale = _network_dim_time_sample_clause(dim_stride, start=start, end=end)
                outer_cols = (
                    "dimension, label, rtt_ms, reqs, pop_reqs, pop_errors, p50_rtt_us, p95_ttfb_ms"
                    if want_pop_rollup
                    else "dimension, label, rtt_ms, reqs"
                )
                dim_where = (
                    f"(dimension = 'pop' OR tcp_rtt_count > 0) AND {fence}"
                    if want_pop_rollup
                    else f"tcp_rtt_count > 0 AND {fence}"
                )
                dim_having = "(reqs > 0 OR dimension = 'pop')" if want_pop_rollup else "reqs > 0"
                dim_limit = 200 if want_pop_rollup else (30 if top_asn_sink is not None else 25)

                def _build_dim_bars_sql(d_sample: str, d_scale: int | float) -> str:
                    scale_mul = f" * {d_scale}" if d_scale != 1 else ""
                    reqs_expr = (
                        f"toUInt64(round(sum({_net_col('tcp_rtt_count')}){scale_mul})) AS reqs"
                        if scale_mul
                        else f"toUInt64(round(sum({_net_col('tcp_rtt_count')}))) AS reqs"
                    )
                    if want_pop_rollup:
                        p_reqs = (
                            f"toUInt64(round(sum({_net_col('requests')}){scale_mul}))"
                            if scale_mul
                            else f"toUInt64(round(sum({_net_col('requests')})))"
                        )
                        p_errs = (
                            f"toUInt64(round(sum({_net_col('errors')}){scale_mul}))"
                            if scale_mul
                            else f"toUInt64(round(sum({_net_col('errors')})))"
                        )
                        pop_cols = (
                            f", {p_reqs} AS pop_reqs, {p_errs} AS pop_errors, "
                            f"sum(tcp_rtt_p50_us * {_net_col('tcp_rtt_count')}) / nullIf(sum({_net_col('tcp_rtt_count')}), 0) AS p50_rtt_us, "
                            f"sum(ttfb_p95_us * {_net_col('requests')}) / nullIf(sumIf({_net_col('requests')}, ttfb_p95_us IS NOT NULL), 0) * 1000.0 AS p95_ttfb_ms"
                        )
                    else:
                        pop_cols = ""
                    return (
                        f"SELECT {outer_cols} FROM ("
                        "SELECT dimension, value AS label, "
                        f"coalesce(sum({_net_col('tcp_rtt_sum', is_float=True)}), sum(tcp_rtt_p50_us * {_net_col('tcp_rtt_count')})) "
                        f"/ nullIf(sum({_net_col('tcp_rtt_count')}), 0) / 1000.0 AS rtt_ms, "
                        f"{reqs_expr}{pop_cols} "
                        "FROM network_minute_dimensions "
                        "PREWHERE service_id={service_id:String} "
                        f"AND bucket_start >= {{start:DateTime64(3)}} AND bucket_start < {{end:DateTime64(3)}}{d_sample} "
                        "AND dimension IN ('country', 'asn', 'pop') AND value != '' "
                        "AND (dimension != 'asn' OR toInt32OrNull(value) > 0) "
                        f"WHERE {dim_where} "
                        f"GROUP BY dimension, label HAVING {dim_having} "
                        f"ORDER BY dimension ASC, reqs DESC LIMIT {dim_limit} BY dimension)"
                    )

                out: dict[str, list[dict]] = {"country": [], "asn": [], "pop": []}
                pop_rollup: dict[str, tuple[int, int, Any, Any]] = {}
                try:
                    bar_rows = service.client.execute(_build_dim_bars_sql(dim_sample, dim_scale), params)
                    if dim_sample and not any(
                        str(r.get("dimension") or "") in ("country", "asn", "pop") for r in bar_rows
                    ):
                        bar_rows = service.client.execute(_build_dim_bars_sql("", 1), params)
                    for r in bar_rows:
                        dim = str(r.get("dimension") or "")
                        lbl = str(r.get("label") or "")
                        if not lbl or (dim == "asn" and (not lbl.isdecimal() or int(lbl) <= 0)):
                            continue
                        reqs_val = int(r.get("reqs") or 0)
                        if dim == "pop" and want_pop_rollup:
                            pop_reqs = int(r.get("pop_reqs") or reqs_val)
                            pop_rollup[lbl] = (
                                pop_reqs,
                                int(r.get("pop_errors") or 0),
                                r.get("p50_rtt_us"),
                                r.get("p95_ttfb_ms"),
                            )
                        if dim in out and reqs_val > 0:
                            out[dim].append(
                                {
                                    "value": lbl,
                                    "label": lbl,
                                    "rtt_ms": _flt(r["rtt_ms"], 2) or 0.0,
                                    "reqs": reqs_val,
                                }
                            )
                    for dim_rows in out.values():
                        dim_rows.sort(key=lambda row: row["reqs"], reverse=True)
                    if top_asn_sink is not None:
                        shared_asn_ints = [int(row["value"]) for row in out["asn"]]
                        _finish_top_asn(shared_asn_ints or None)
                    for dim, dim_rows in out.items():
                        if len(dim_rows) > 25:
                            out[dim] = dim_rows[:25]
                    if want_pop_rollup:
                        if pop_rollup_cache_key is not None and pop_rollup:
                            _pop_rollup_cache[pop_rollup_cache_key] = pop_rollup
                        _finish_pop_rollup(pop_rollup)
                    return out, pop_rollup
                finally:
                    _finish_top_asn(None)
                    if want_pop_rollup:
                        _finish_pop_rollup(None)

            def _region_bars_only() -> list[dict[str, Any]]:
                return service.client.execute(_build_region_sql(region_hash, region_scale), params)

            def _run_scatter() -> list[dict[str, Any]]:
                return _run_network_quality_scatter(service, start, end, getattr(req, "filters", None), table=table)

            if use_v2_quality:

                def _rollup_v2_bars_only() -> tuple[dict[str, list[dict]], dict[str, tuple[int, int, Any, Any]]]:
                    fence = visible_publication_fence_sql(
                        "network_dimensions", client=service.client, service_id=service.service_id
                    )
                    want_pop_rollup = False
                    dim_limit = 30 if top_asn_sink is not None else 25
                    geo_parts = "splitByChar('\\t', value)"
                    pop_cols = ""
                    q_gap_spans = quality_v2_plan.stitch_gap_spans
                    q_raw_spans = quality_v2_plan.stitch_raw_spans
                    q_gap_excl = _network_v2_gap_exclude_sql(q_gap_spans)
                    q_hourly_plan = (
                        hourly_plan_fn(q_gap_spans)
                        if hourly_plan_fn is not None
                        else _resolve_network_hourly_plan(service.client, service.service_id, start, end, q_gap_spans)
                    )
                    q_params = dict(params)
                    q_dim_prewhere = "dimension IN ('country', 'asn', 'pop', 'geo') AND value != ''"
                    q_extra_where = (
                        "(dimension != 'asn' OR toInt32OrNull(value) > 0) "
                        f"AND (dimension != 'geo' OR (arrayElement({geo_parts}, 1) = {{region_country:String}} "
                        f"AND arrayElement({geo_parts}, 3) != ''))"
                    )
                    q_hourly_sel = (
                        "if(dimension = 'geo', 'region', dimension) AS dim_out, "
                        f"if(dimension = 'geo', arrayElement({geo_parts}, 3), value) AS label, "
                        "tcp_rtt_sum, tcp_rtt_count"
                    )
                    q_minute_sel = (
                        "if(dimension = 'geo', 'region', dimension) AS dim_out, "
                        f"if(dimension = 'geo', arrayElement({geo_parts}, 3), value) AS label, "
                        f"{_net_col('tcp_rtt_sum', alias='tcp_rtt_sum', is_float=True)}, "
                        f"{_net_col('tcp_rtt_count', alias='tcp_rtt_count')}"
                    )

                    def _build_q_raw_src() -> str:
                        raw_time_pred = _network_v2_raw_pred(q_raw_spans, q_params)
                        raw_fact_fence = visible_publication_fence_sql(
                            "request", client=service.client, service_id=service.service_id, table=table
                        )
                        return (
                            "SELECT tupleElement(_dp, 1) AS dim_out, tupleElement(_dp, 2) AS label, "
                            "if(rtt_ok, rtt_val * _sample_weight, toFloat64(0)) AS tcp_rtt_sum, "
                            "if(rtt_ok, _sample_weight, toFloat64(0)) AS tcp_rtt_count "
                            "FROM ("
                            f"WITH {_sample_weight_expr(table)} AS _sample_weight, "
                            f"ifNull({rtt_expr} > 0 AND isFinite({rtt_expr}), 0) AS rtt_ok, "
                            f"if(rtt_ok, ifNull({rtt_expr}, 0.0), 0.0) AS rtt_val, "
                            f"if(ifNull({asn_expr}, 0) > 0, toString({asn_expr}), '') AS _asn_s, "
                            "if(country = {region_country:String}, custom_fields['region'], '') AS _reg_s "
                            "SELECT rtt_ok, rtt_val, _sample_weight, "
                            "[tuple('country', country), tuple('asn', _asn_s), "
                            "tuple('pop', custom_fields['pop']), tuple('region', _reg_s)] AS _dps "
                            f"FROM {table} "
                            f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence}"
                            ") ARRAY JOIN _dps AS _dp "
                            "WHERE tupleElement(_dp, 2) != '' AND (rtt_ok = 1 OR tupleElement(_dp, 1) = 'pop')"
                        )

                    if q_hourly_plan is not None:
                        q_dim_src = _network_v2_dim_union_sql(
                            q_hourly_plan,
                            hourly_select=q_hourly_sel,
                            minute_select=q_minute_sel,
                            dim_prewhere=q_dim_prewhere,
                            minute_fence=fence,
                            extra_where=q_extra_where,
                            minute_gap_excl=q_gap_excl,
                        )
                        q_union = (
                            f"{q_dim_src} UNION ALL {_build_q_raw_src()}"
                            if (q_raw_spans and start is not None and end is not None)
                            else q_dim_src
                        )
                        sql = (
                            "/* hs_network:quality_v2 */ "
                            "SELECT dim_out AS dimension, label, "
                            "sum(tcp_rtt_sum) / nullIf(sum(tcp_rtt_count), 0) / 1000.0 AS rtt_ms, "
                            f"toUInt64(round(sum(tcp_rtt_count))) AS reqs{pop_cols} "
                            f"FROM ({q_union}) "
                            "GROUP BY dim_out, label HAVING (reqs > 0 OR dim_out = 'pop') "
                            f"ORDER BY dim_out ASC, reqs DESC LIMIT {dim_limit} BY dim_out"
                        )
                    elif q_raw_spans and start is not None and end is not None:
                        int_s, int_e, _ = _network_v2_split_minutes(ensure_utc(start), ensure_utc(end))
                        q_params["net_int_start"] = int_s
                        q_params["net_int_end"] = int_e
                        q_raw_src = _build_q_raw_src()
                        sql = (
                            "/* hs_network:quality_v2 */ "
                            "SELECT dim_out AS dimension, label, "
                            "sum(tcp_rtt_sum) / nullIf(sum(tcp_rtt_count), 0) / 1000.0 AS rtt_ms, "
                            "toUInt64(round(sum(tcp_rtt_count))) AS reqs "
                            "FROM ("
                            f"SELECT {q_minute_sel} "
                            "FROM network_minute_dimensions "
                            "PREWHERE service_id={service_id:String} "
                            "AND bucket_start >= {net_int_start:DateTime64(3)} AND bucket_start < {net_int_end:DateTime64(3)}"
                            f"{q_gap_excl} "
                            f"AND {q_dim_prewhere} "
                            f"WHERE {fence} AND {q_extra_where} "
                            f"UNION ALL {q_raw_src}"
                            ") "
                            "GROUP BY dim_out, label HAVING (reqs > 0 OR dim_out = 'pop') "
                            f"ORDER BY dim_out ASC, reqs DESC LIMIT {dim_limit} BY dim_out"
                        )
                    else:
                        sql = (
                            "/* hs_network:quality_v2 */ "
                            "SELECT dim_out AS dimension, label, "
                            "sum(tcp_rtt_sum) / nullIf(sum(tcp_rtt_count), 0) / 1000.0 AS rtt_ms, "
                            f"toUInt64(round(sum(tcp_rtt_count))) AS reqs{pop_cols} "
                            "FROM ("
                            f"SELECT {q_minute_sel}, "
                            f"{_net_col('requests', alias='requests')}, "
                            f"{_net_col('errors', alias='errors')} "
                            "FROM network_minute_dimensions "
                            "PREWHERE service_id={service_id:String} "
                            "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
                            f"AND {q_dim_prewhere} "
                            f"WHERE {fence} AND {q_extra_where}"
                            ") "
                            "GROUP BY dim_out, label HAVING (reqs > 0 OR dim_out = 'pop') "
                            f"ORDER BY dim_out ASC, reqs DESC LIMIT {dim_limit} BY dim_out"
                        )
                    out: dict[str, list[dict]] = {"country": [], "asn": [], "pop": [], "region": []}
                    pop_rollup: dict[str, tuple[int, int, Any, Any]] = {}
                    try:

                        def _run_bars() -> list[dict[str, Any]]:
                            with _v2_fanout_sem:
                                return service.client.execute(sql, q_params)

                        bar_rows = _run_bars()
                        for r in bar_rows:
                            dim = str(r.get("dimension") or "")
                            lbl = str(r.get("label") or "")
                            if not lbl or (dim == "asn" and (not lbl.isdecimal() or int(lbl) <= 0)):
                                continue
                            reqs_val = int(r.get("reqs") or 0)
                            if dim in out and reqs_val > 0:
                                out[dim].append(
                                    {
                                        "value": lbl,
                                        "label": lbl,
                                        "rtt_ms": _flt(r["rtt_ms"], 2) or 0.0,
                                        "reqs": reqs_val,
                                    }
                                )
                        for dim_rows in out.values():
                            dim_rows.sort(key=lambda row: row["reqs"], reverse=True)
                        if top_asn_sink is not None:
                            _finish_top_asn([int(row["value"]) for row in out["asn"]] or None)
                        for dim in tuple(out):
                            if len(out[dim]) > 25:
                                out[dim] = out[dim][:25]
                        return out, pop_rollup
                    finally:
                        _finish_top_asn(None)
                        _finish_pop_rollup(None)

                q_v2_tasks: list[tuple[str, Callable[[], Any]]] = [("rollup_bars", _rollup_v2_bars_only)]
                if scatter_fut is None:
                    q_v2_tasks.append(("scatter", _run_scatter))
                q_res_v2: dict[str, Any] = trace.run_parallel(
                    q_v2_tasks,
                    source="projection",
                    max_workers=len(q_v2_tasks),
                    thread_name_prefix="hs-net-quality-v2",
                )
                v2_bars, _ = q_res_v2["rollup_bars"]
                by_country = v2_bars["country"]
                by_asn = v2_bars["asn"]
                by_pop = v2_bars["pop"]
                by_region = v2_bars["region"]
                scatter_rows = scatter_fut.result() if scatter_fut is not None else q_res_v2["scatter"]
            elif is_real_ch and not filter_sql and v2_cov_status != "incomplete":
                q_mixed_tasks: list[tuple[str, Callable[[], Any]]] = [
                    ("rollup_bars", _rollup_bars_only),
                    ("region_bars", _region_bars_only),
                ]
                if scatter_fut is None:
                    q_mixed_tasks.append(("scatter", _run_scatter))
                q_res_mixed: dict[str, Any] = trace.run_parallel(
                    q_mixed_tasks,
                    source="projection",
                    max_workers=len(q_mixed_tasks),
                    thread_name_prefix="hs-net-quality",
                )
                rollup_bars, _ = q_res_mixed["rollup_bars"]
                region_rows = q_res_mixed["region_bars"]
                by_country = rollup_bars.get("country", [])
                by_asn = rollup_bars.get("asn") or _bar(asn_expr, "")
                by_pop = rollup_bars.get("pop", [])
                if region_hash and not region_rows and any(row["value"] == region_country for row in by_country):
                    cached_win_rows = _cached_window_rows(service.client, service.service_id, start, end)
                    large_known = (
                        q_span_s > 86400 and cached_win_rows is not None and cached_win_rows > _HS_EXACT_MAX_ROWS
                    )
                    active_clause = (
                        ""
                        if large_known
                        else (
                            active_minutes_fn()
                            if active_minutes_fn is not None
                            else _hs_active_minute_pk_clause(service.client, service.service_id, start, end)
                        )
                    )
                    if active_clause:
                        region_rows = trace.run(
                            "region_bars_fallback",
                            lambda: service.client.execute(
                                _build_region_sql(active_clause, 1),
                                params,
                            ),
                            source="fact",
                        )
                    if not region_rows:
                        if q_span_s > 86400:
                            if not active_clause:
                                slice_clause, slice_scale = _hs_active_slice_pk_clause(
                                    service.client, service.service_id, start, end
                                )
                                if slice_clause:
                                    region_rows = trace.run(
                                        "region_bars_fallback",
                                        lambda: service.client.execute(
                                            _build_region_sql(slice_clause, slice_scale),
                                            params,
                                        ),
                                        source="fact",
                                    )
                            if not region_rows and _hs_window_small_enough_for_exact(
                                service.client, service.service_id, start, end, max_span_s=math.inf
                            ):
                                region_rows = trace.run(
                                    "region_bars_fallback",
                                    lambda: service.client.execute(_build_region_sql("", 1), params),
                                    source="fact",
                                )
                            elif not region_rows and not active_clause and not slice_clause:
                                wider_stride = max(10, region_scale // 10)
                                wider_clause = _network_time_sample_clause(wider_stride, start=start, end=end)
                                if wider_clause and wider_clause != region_hash:
                                    region_rows = trace.run(
                                        "region_bars_fallback",
                                        lambda: service.client.execute(
                                            _build_region_sql(wider_clause, wider_stride),
                                            params,
                                        ),
                                        source="fact",
                                    )
                        else:
                            region_rows = trace.run(
                                "region_bars_fallback",
                                lambda: service.client.execute(_build_region_sql("", 1), params),
                                source="fact",
                            )
                by_region = [
                    {
                        "value": str(r["label"]),
                        "label": str(r["label"]),
                        "rtt_ms": _flt(r["rtt_ms"], 2) or 0.0,
                        "reqs": int(r["reqs"] or 0),
                    }
                    for r in region_rows
                    if r.get("label")
                ]
                by_region.sort(key=lambda row: row["reqs"], reverse=True)
                by_region = by_region[:25]
                scatter_rows = scatter_fut.result() if scatter_fut is not None else q_res_mixed["scatter"]
            else:
                q_tasks: list[tuple[str, Callable[[], list[dict[str, Any]]]]] = [
                    *((name, partial(_bar, expr, extra)) for name, expr, extra in _quality_bar_specs(table)),
                ]
                if scatter_fut is None:
                    q_tasks.append(("scatter", _run_scatter))
                q_res: dict[str, list[dict[str, Any]]] = trace.run_parallel(
                    q_tasks,
                    source="fact",
                    max_workers=len(q_tasks),
                    thread_name_prefix="hs-net-quality",
                )
                by_country, by_asn, by_region, by_pop = (q_res[k] for k in ("country", "asn", "region", "pop"))
                scatter_rows = scatter_fut.result() if scatter_fut is not None else q_res["scatter"]
            for row in by_country:
                row["label"] = COUNTRY_MAP.get(row["value"], row["label"])
            if by_asn:
                labels = resolve_asn_display_labels(
                    service.service_id, [int(r["value"]) for r in by_asn if r["value"].isdigit()]
                )
                for row in by_asn:
                    if row["value"].isdigit():
                        row["label"] = labels[int(row["value"])]
            section_timings = trace.timings()
            if scatter_trace is not None:
                section_timings.extend(scatter_trace.timings())
            payload = {
                "available": True,
                "section_timings": section_timings,
                "by_country": by_country,
                "by_asn": by_asn,
                "by_region": by_region,
                "region_country": region_country,
                "by_pop": by_pop,
                "scatter": [
                    {
                        "rtt_ms": round(float(r["rtt_ms"]), 2),
                        "ttfb_ms": round(float(r["ttfb_ms"]), 2),
                        "cache": str(r["cache_state"]),
                    }
                    for r in scatter_rows
                ],
                "countries": sorted({row["value"] for row in by_country}),
            }
            if memo_key is not None:
                _network_memo.put(memo_key, dict(payload))
            return payload

        if memo_key is not None:
            result = _network_memo.coalesce(f"hs_net_quality:{memo_key}", _compute_quality)
            _finish_pop_rollup(
                _pop_rollup_cache.get(pop_rollup_cache_key) if pop_rollup_cache_key is not None else None
            )
            _finish_top_asn(_asns_from_payload(result))
            return NetworkQualityResponse.with_telemetry(**result)
        return NetworkQualityResponse.with_telemetry(
            **cache_result({}, state="bypass", prewarmer=False),
            **_compute_quality(),
        )
    finally:
        _finish_pop_rollup(None)
        _finish_top_asn(None)


_PopTransportV2Fn = Callable[
    [_NetworkHourlyPlan | None, HighScaleSections, str],
    list[dict[str, Any]] | None,
]


def _pop_health_memo_key(service: HighScaleService, start: datetime, end: datetime, filters: Any, table: str) -> str:
    return service_digest_key(
        service.service_id,
        {
            "ep": "hs_pop_health",
            "cid": client_cache_token(service.client),
            "s": normalize_cache_bound(start),
            "e": normalize_cache_bound(end),
            "f": serialize_filters_for_key(filters or {}),
            "rt": table,
        },
    )


def _transport_memo_key(service: HighScaleService, start: datetime, end: datetime, filters: Any, table: str) -> str:
    return service_digest_key(
        service.service_id,
        {
            "ep": "hs_transport_metrics",
            "cid": client_cache_token(service.client),
            "s": normalize_cache_bound(start),
            "e": normalize_cache_bound(end),
            "f": serialize_filters_for_key(filters or {}),
            "t": request_aggregates_read_table(),
            "rt": table,
        },
    )


def _build_pop_transport_v2_sql(
    *,
    client: Any,
    service_id: str,
    table: str,
    start: datetime,
    end: datetime,
    v2_plan: _NetworkV2Plan,
    hourly_plan: _NetworkHourlyPlan | None,
) -> tuple[str, dict[str, Any], Literal["projection", "mixed"]] | None:
    edges = v2_plan.edges
    if hourly_plan is not None and not edges and not hourly_plan.minute_spans:
        return None
    net_fence = visible_publication_fence_sql("network_dimensions", client=client, service_id=service_id)
    v3_only = not v2_plan.has_pre_v3
    dim_prewhere = "dimension IN ('pop', 'summary', 'proto') AND (dimension != 'pop' OR value != '')"
    pt_params: dict[str, Any] = {"service_id": service_id, "start": start, "end": end}
    outer_select = (
        "SELECT dimension, value, "
        "toUInt64(round(requests)) AS requests, "
        "toUInt64(round(errors)) AS errors, "
        f"if(dimension = 'pop', {_weighted_sketch_merge_single_sql('rtt_m', 0.5, raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')}, CAST(NULL, 'Nullable(Float64)')) AS p50_rtt_us, "
        f"if(dimension = 'summary', {_weighted_sketch_merge_q_sql('rtt_m', (0.50, 0.90, 0.95, 0.99), raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')}, CAST([], 'Array(Float64)')) AS rtt_quants, "
        f"if(dimension = 'pop', {_weighted_sketch_merge_single_sql('ttfb_m', 0.95, scale=' * 1000.0', raw_float=True, tot_col='ttfb_m_tot', cs_col='ttfb_m_cs')}, CAST(NULL, 'Nullable(Float64)')) AS p95_ttfb_ms, "
        "toUInt64(round(cache_hits)) AS cache_hits, "
        "toUInt64(round(cache_cacheable)) AS cache_cacheable, "
        "toUInt64(round(bandwidth_bytes)) AS bandwidth_bytes, "
        "avg_retrans, avg_ploss_pct, avg_del_rate_mbps "
        "FROM ("
        "SELECT dimension, value, requests, errors, rtt_m, ttfb_m, "
        "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
        "arraySum(ttfb_m.2) AS ttfb_m_tot, arrayCumSum(ttfb_m.2) AS ttfb_m_cs, "
        "cache_hits, cache_cacheable, bandwidth_bytes, "
        "avg_retrans, avg_ploss_pct, avg_del_rate_mbps FROM ("
    )
    rtt_map_sql = _weighted_sketch_map_sql(
        "tcp_rtt", cond="dimension IN ('pop', 'summary')", v3_only=v3_only, raw_float=True
    )
    ttfb_map_sql = _weighted_sketch_map_sql("ttfb", cond="dimension = 'pop'", v3_only=v3_only, raw_float=True)
    if edges or hourly_plan is not None:
        pt_hourly_sel = (
            "dimension, value, requests, errors, "
            "if(dimension IN ('pop', 'summary'), tcp_rtt_sk_v, CAST([], 'Array(Float64)')) AS rtt_v, "
            "if(dimension IN ('pop', 'summary'), tcp_rtt_sk_wf, CAST([], 'Array(Float64)')) AS rtt_w, "
            "if(dimension = 'pop', ttfb_sk_v, CAST([], 'Array(Float64)')) AS ttfb_v, "
            "if(dimension = 'pop', ttfb_sk_wf, CAST([], 'Array(Float64)')) AS ttfb_w, "
            "cache_hits, cache_cacheable, bytes AS bandwidth_bytes, "
            "non_tq_count AS non_tq, retrans_unverified_count AS unver, "
            "retrans_pos_count AS rt_pos, tcp_count AS tcp_n, "
            "ploss_sum AS pl_sum, ploss_count AS pl_cnt, "
            "delivery_rate_sum AS dr_sum, delivery_rate_count AS dr_cnt"
        )
        pt_minute_sel = (
            "dimension, value, "
            f"sum({_net_col('requests')}) AS requests, "
            f"sum({_net_col('errors')}) AS errors, "
            f"{rtt_map_sql} AS rtt_m, "
            f"{ttfb_map_sql} AS ttfb_m, "
            f"sum({_net_col('cache_hits')}) AS cache_hits, "
            f"sum({_net_col('cache_cacheable')}) AS cache_cacheable, "
            f"sum({_net_col('bytes')}) AS bandwidth_bytes, "
            f"sum({_net_col('non_tq_count')}) AS non_tq, "
            f"sum({_net_col('retrans_unverified_count')}) AS unver, "
            f"sum({_net_col('retrans_pos_count')}) AS rt_pos, "
            f"sum({_net_col('tcp_count')}) AS tcp_n, "
            f"sum({_net_col('ploss_sum', is_float=True)}) AS pl_sum, "
            f"sum({_net_col('ploss_count')}) AS pl_cnt, "
            f"sum({_net_col('delivery_rate_sum', is_float=True)}) AS dr_sum, "
            f"sum({_net_col('delivery_rate_count')}) AS dr_cnt"
        )
        pt_wrap_cols = (
            "dimension, value, requests, errors, rtt_m.1 AS rtt_v, rtt_m.2 AS rtt_w, "
            "ttfb_m.1 AS ttfb_v, ttfb_m.2 AS ttfb_w, "
            "cache_hits, cache_cacheable, bandwidth_bytes, "
            "non_tq, unver, rt_pos, tcp_n, pl_sum, pl_cnt, dr_sum, dr_cnt"
        )
        if hourly_plan is not None:
            pt_dim_src = _network_v2_dim_union_sql(
                hourly_plan,
                hourly_select=pt_hourly_sel,
                minute_select=pt_minute_sel,
                dim_prewhere=dim_prewhere,
                minute_fence=net_fence,
                group_by="dimension, value",
                hourly_group_by="",
                minute_wrap_select=pt_wrap_cols,
            )
        else:
            int_s, int_e, _ = _network_v2_split_minutes(ensure_utc(start), ensure_utc(end))
            pt_params["net_int_start"] = int_s
            pt_params["net_int_end"] = int_e
            pt_dim_src = (
                f"SELECT {pt_wrap_cols} FROM ("
                f"SELECT {pt_minute_sel} "
                "FROM network_minute_dimensions "
                "PREWHERE service_id={service_id:String} "
                "AND bucket_start >= {net_int_start:DateTime64(3)} AND bucket_start < {net_int_end:DateTime64(3)} "
                f"AND {dim_prewhere} "
                f"WHERE {net_fence} "
                "GROUP BY dimension, value)"
            )
        if edges:
            is_v2 = _is_v2_table(table)
            pop_raw_pop_col = "`_cf_pop`" if is_v2 else "custom_fields['pop']"
            del_rate_expr = (
                "toFloat64(`_cf_delivery_rate`)" if is_v2 else "toFloat64OrNull(custom_fields['delivery_rate'])"
            )
            retrans_pos = "`_cf_retrans` > 0" if is_v2 else "toFloat64OrNull(trimBoth(custom_fields['retrans'])) > 0"
            status_expr = _status_expr(table)
            rtt_expr = _rtt_expr(table)
            ttfb_expr = _ttfb_expr(table)
            ploss_expr = _ploss_expr(table)
            resp_bytes_i64 = _resp_bytes_i64_expr(table)
            proto_clean_expr = _proto_clean_sql("custom_fields['proto']")
            tcp = "custom_fields['transport'] = 'tcp'"
            raw_time_pred = _network_v2_raw_pred(edges, pt_params)
            raw_fact_fence = visible_publication_fence_sql("request", client=client, service_id=service_id, table=table)
            pt_raw_src = (
                "SELECT dimension, value, requests, errors, "
                f"{_sk_slot_keys_to_mid_expr('rtt_m.1')} AS rtt_v, rtt_m.2 AS rtt_w, "
                f"{_sk_slot_keys_to_mid_expr('ttfb_m.1')} AS ttfb_v, ttfb_m.2 AS ttfb_w, "
                "cache_hits, cache_cacheable, bandwidth_bytes, "
                "non_tq, unver, rt_pos, tcp_n, pl_sum, pl_cnt, dr_sum, dr_cnt FROM ("
                "SELECT tupleElement(_dp, 1) AS dimension, tupleElement(_dp, 2) AS value, "
                "sum(_sample_weight) AS requests, sum(err_v) AS errors, "
                "sumMapIf([rtt_s], [_sample_weight], tupleElement(_dp, 1) IN ('pop', 'summary') AND rtt_ok) AS rtt_m, "
                "sumMapIf([ttfb_s], [_sample_weight], tupleElement(_dp, 1) = 'pop' AND ttfb_ok) AS ttfb_m, "
                "sum(hit_v) AS cache_hits, sum(cach_v) AS cache_cacheable, sum(bytes_v) AS bandwidth_bytes, "
                "sum(non_tq_v) AS non_tq, sum(unver_v) AS unver, sum(rt_pos_v) AS rt_pos, sum(tcp_v) AS tcp_n, "
                "sum(pl_v) AS pl_sum, sum(pl_c) AS pl_cnt, sum(dr_v) AS dr_sum, sum(dr_c) AS dr_cnt "
                "FROM ("
                "SELECT _sample_weight, err_v, rtt_ok, ttfb_ok, "
                f"if(rtt_ok, {_sk_slot_expr('rtt_val')}, toInt32(0)) AS rtt_s, "
                f"if(ttfb_ok, {_sk_slot_expr('ttfb_val')}, toInt32(0)) AS ttfb_s, "
                "hit_v, cach_v, bytes_v, non_tq_v, unver_v, rt_pos_v, tcp_v, pl_v, pl_c, dr_v, dr_c, _dps "
                "FROM ("
                f"WITH {_sample_weight_expr(table)} AS _sample_weight, "
                f"ifNull({rtt_expr} > 0 AND isFinite({rtt_expr}), 0) AS rtt_ok, "
                f"toFloat64(if(rtt_ok, ifNull({rtt_expr}, 0.0), 0.0)) AS rtt_val, "
                f"ifNull({ttfb_expr} > 0 AND isFinite({ttfb_expr}), 0) AS ttfb_ok, "
                f"toFloat64(if(ttfb_ok, ifNull({ttfb_expr}, 0.0), 0.0)) AS ttfb_val "
                "SELECT _sample_weight, "
                f"if({status_expr} >= 500, _sample_weight, toFloat64(0)) AS err_v, "
                "rtt_ok, rtt_val, ttfb_ok, ttfb_val, "
                f"if({_HIT_RATIO_NUM}, _sample_weight, toFloat64(0)) AS hit_v, "
                f"if({_HIT_RATIO_DEN}, _sample_weight, toFloat64(0)) AS cach_v, "
                f"toFloat64(greatest(0, {resp_bytes_i64})) * _sample_weight AS bytes_v, "
                "if(custom_fields['transport'] NOT IN ('tcp', 'quic'), _sample_weight, toFloat64(0)) AS non_tq_v, "
                f"if({tcp} AND bitAnd(capture_v1, {capture_mask('retrans_verified')}) = 0, _sample_weight, toFloat64(0)) AS unver_v, "
                f"if({tcp} AND {retrans_pos}, _sample_weight, toFloat64(0)) AS rt_pos_v, "
                f"if({tcp}, _sample_weight, toFloat64(0)) AS tcp_v, "
                f"ifNull({ploss_expr}, 0.0) * _sample_weight AS pl_v, "
                f"if({ploss_expr} IS NOT NULL, _sample_weight, toFloat64(0)) AS pl_c, "
                f"ifNull({del_rate_expr}, 0.0) * _sample_weight AS dr_v, "
                f"if({del_rate_expr} IS NOT NULL, _sample_weight, toFloat64(0)) AS dr_c, "
                f"if({pop_raw_pop_col} != '', [tuple('pop', {pop_raw_pop_col}), tuple('summary', ''), tuple('proto', {proto_clean_expr})], "
                f"[tuple('summary', ''), tuple('proto', {proto_clean_expr})]) AS _dps "
                f"FROM {table} "
                f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence}"
                ")) ARRAY JOIN _dps AS _dp "
                "GROUP BY dimension, value)"
            )
            pt_union = f"{pt_dim_src} UNION ALL {pt_raw_src}"
            pt_cte = f"WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
            source: Literal["projection", "mixed"] = "mixed"
        else:
            pt_union = pt_dim_src
            pt_cte = ""
            source = "projection"
        sql = (
            f"/* hs_network:pop_transport_v2 */ {pt_cte}{outer_select}"
            "SELECT dimension, value, "
            "sum(requests) AS requests, sum(errors) AS errors, "
            "sumMapIf(rtt_v, rtt_w, dimension IN ('pop', 'summary')) AS rtt_m, "
            "sumMapIf(ttfb_v, ttfb_w, dimension = 'pop') AS ttfb_m, "
            "sum(cache_hits) AS cache_hits, sum(cache_cacheable) AS cache_cacheable, "
            "sum(bandwidth_bytes) AS bandwidth_bytes, "
            "if(sum(non_tq) = 0 AND sum(unver) = 0, "
            "sum(rt_pos) * 100.0 / nullIf(sum(tcp_n), 0), NULL) AS avg_retrans, "
            "sum(pl_sum) / nullIf(sum(pl_cnt), 0) * 100.0 AS avg_ploss_pct, "
            "sum(dr_sum) / nullIf(sum(dr_cnt), 0) * 8.0 / 1e6 AS avg_del_rate_mbps "
            f"FROM ({pt_union}) GROUP BY dimension, value))"
        )
        return sql, pt_params, source
    sql = (
        f"/* hs_network:pop_transport_v2 */ {outer_select}"
        "SELECT dimension, value, "
        f"sum({_net_col('requests')}) AS requests, "
        f"sum({_net_col('errors')}) AS errors, "
        f"{rtt_map_sql} AS rtt_m, "
        f"{ttfb_map_sql} AS ttfb_m, "
        f"sum({_net_col('cache_hits')}) AS cache_hits, "
        f"sum({_net_col('cache_cacheable')}) AS cache_cacheable, "
        f"sum({_net_col('bytes')}) AS bandwidth_bytes, "
        f"if(sum({_net_col('non_tq_count')}) = 0 AND sum({_net_col('retrans_unverified_count')}) = 0, "
        f"sum({_net_col('retrans_pos_count')}) * 100.0 / nullIf(sum({_net_col('tcp_count')}), 0), NULL) AS avg_retrans, "
        f"sum({_net_col('ploss_sum', is_float=True)}) / nullIf(sum({_net_col('ploss_count')}), 0) * 100.0 AS avg_ploss_pct, "
        f"sum({_net_col('delivery_rate_sum', is_float=True)}) / nullIf(sum({_net_col('delivery_rate_count')}), 0) * 8.0 / 1e6 AS avg_del_rate_mbps "
        "FROM network_minute_dimensions "
        "PREWHERE service_id={service_id:String} "
        "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
        f"AND {dim_prewhere} "
        f"WHERE {net_fence} "
        "GROUP BY dimension, value))"
    )
    return sql, pt_params, "projection"


def _batch_sql_literals(values: Sequence[str], *, max_bytes: int = 32768) -> list[str]:
    batches: list[str] = []
    current: list[str] = []
    current_len = 0
    for val in values:
        lit = clickhouse_string_literal(val)
        added = len(lit) + (2 if current else 0)
        if current and current_len + added > max_bytes:
            batches.append(", ".join(current))
            current = [lit]
            current_len = len(lit)
        else:
            current.append(lit)
            current_len += added
    if current:
        batches.append(", ".join(current))
    return batches


def _shape_transport_v2_rows(
    tr_rows: list[dict[str, Any]],
    *,
    req_col: str = "total_reqs",
    bytes_col: str = "total_bytes",
    proto_col: str = "proto_clean",
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    r_raw_v2: Mapping[str, Any] = next(
        (row for row in tr_rows if str(row.get("dimension") or "") == "summary"),
        {},
    )
    quants = r_raw_v2.get("rtt_quants")
    q_vals = (
        [float(x) / 1000.0 if x is not None else None for x in quants]
        if isinstance(quants, (list, tuple)) and len(quants) == 4
        else [None, None, None, None]
    )
    r = {
        **r_raw_v2,
        "total_reqs": int(round(float(r_raw_v2.get(req_col) or 0.0))),
        "total_bytes": int(round(float(r_raw_v2.get(bytes_col) or 0.0))),
        "rtt_p50": q_vals[0],
        "rtt_p90": q_vals[1],
        "rtt_p95": q_vals[2],
        "rtt_p99": q_vals[3],
    }
    p_rows = [
        {"proto_clean": proto_name, "reqs": reqs}
        for proto_name, reqs in sorted(
            (
                (str(row.get(proto_col) or "Other"), int(round(float(row.get(req_col) or 0.0))))
                for row in tr_rows
                if str(row.get("dimension") or "") == "proto"
            ),
            key=lambda pair: (-pair[1], pair[0]),
        )
    ]
    return r, p_rows


def get_pop_health(
    service: HighScaleService,
    start_time: datetime | None,
    end_time: datetime | None,
    *,
    filters: Any = None,
    pop_rollup_fut: Future[dict[str, tuple[int, int, Any, Any]] | None] | None = None,
    pop_fact_fut: Future[tuple[list[dict[str, Any]], int] | None] | None = None,
    v2_plan: _NetworkV2Plan = _NET_UNSET,
    hourly_plan_fn: Callable[[tuple[tuple[datetime, datetime], ...]], _NetworkHourlyPlan | None] | None = None,
    pop_transport_v2_fn: _PopTransportV2Fn | None = None,
) -> PopHealthListResponse:
    table = request_facts_read_table()
    end = end_time or datetime.now(UTC)
    start = start_time or (end - timedelta(hours=24))
    start, end = (ensure_utc(dt) for dt in (start, end))
    filter_sql, filter_params = _filter_clause(service.service_id, filters, table=table)
    is_real_ch = is_real_clickhouse_client(service.client)
    memo_key: str | None = _pop_health_memo_key(service, start, end, filters, table) if is_real_ch else None
    if memo_key is not None and (cached := _network_memo.get_with_telemetry(memo_key)) is not None:
        return PopHealthListResponse.with_telemetry(**cached)

    def _compute_pop_health() -> dict[str, Any]:
        if memo_key is not None and (cached_inner := _network_memo.get_with_telemetry(memo_key)) is not None:
            return cached_inner
        trace = HighScaleSections(service.service_id, "network")
        params = {"service_id": service.service_id, "start": start, "end": end, **filter_params}
        base_where = f"{_base_where(table)}{filter_sql}"
        status_expr = _status_expr(table)
        rtt_expr = _rtt_expr(table)
        ttfb_expr = _ttfb_expr(table)
        resp_bytes_i64 = _resp_bytes_i64_expr(table)
        approx_meta: dict[str, Any] = {"_approx": False}
        pop_v2_plan = (
            (
                _resolve_network_v2_plan(service.client, service.service_id, start, end)
                if v2_plan is _NET_UNSET
                else v2_plan
            )
            if (is_real_ch and not filter_sql)
            else _NetworkV2Plan("unavailable")
        )
        pop_v2_cov = pop_v2_plan.status
        if pop_v2_plan.can_stitch_v2:
            net_fence = visible_publication_fence_sql(
                "network_dimensions", client=service.client, service_id=service.service_id
            )
            pop_gap_spans = pop_v2_plan.stitch_gap_spans
            pop_raw_spans = pop_v2_plan.stitch_raw_spans
            pop_hourly_plan = (
                hourly_plan_fn(pop_gap_spans)
                if hourly_plan_fn is not None
                else _resolve_network_hourly_plan(service.client, service.service_id, start, end, pop_gap_spans)
            )
            pop_v3_only = not pop_v2_plan.has_pre_v3
            pop_params = dict(params)
            pop_pure_hourly = pop_hourly_plan is not None and not pop_raw_spans and not pop_hourly_plan.minute_spans
            pop_raw_pop_col = "`_cf_pop`" if _is_v2_table(table) else "custom_fields['pop']"
            if pop_pure_hourly and pop_hourly_plan is not None:
                pop_v2_sql = (
                    "/* hs_network:pop_v2 */ "
                    "SELECT pop, "
                    "toUInt64(round(requests)) AS requests, "
                    "toUInt64(round(errors)) AS errors, "
                    f"{_weighted_sketch_merge_single_sql('rtt_m', 0.5, raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS p50_rtt_us, "
                    f"{_weighted_sketch_merge_single_sql('ttfb_m', 0.95, scale=' * 1000.0', raw_float=True, tot_col='ttfb_m_tot', cs_col='ttfb_m_cs')} AS p95_ttfb_ms, "
                    "toUInt64(round(cache_hits)) AS cache_hits, "
                    "toUInt64(round(cache_cacheable)) AS cache_cacheable, "
                    "toUInt64(round(bandwidth_bytes)) AS bandwidth_bytes "
                    "FROM ("
                    "SELECT pop, requests, errors, rtt_m, ttfb_m, "
                    "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                    "arraySum(ttfb_m.2) AS ttfb_m_tot, arrayCumSum(ttfb_m.2) AS ttfb_m_cs, "
                    "cache_hits, cache_cacheable, bandwidth_bytes FROM ("
                    "SELECT value AS pop, "
                    "sum(requests) AS requests, sum(errors) AS errors, "
                    f"{_hourly_sketch_map_sql('tcp_rtt', raw_float=True)} AS rtt_m, "
                    f"{_hourly_sketch_map_sql('ttfb', raw_float=True)} AS ttfb_m, "
                    "sum(cache_hits) AS cache_hits, sum(cache_cacheable) AS cache_cacheable, "
                    "sum(bytes) AS bandwidth_bytes "
                    f"FROM {NETWORK_HOURLY_V1_TABLE} "
                    f"PREWHERE service_id={{service_id:String}} AND {_network_hourly_bounds_sql(pop_hourly_plan.clean_pairs)} "
                    "AND dimension='pop' AND value != '' "
                    f"WHERE {_network_hourly_pairs_cond_sql(pop_hourly_plan.clean_pairs)} "
                    "GROUP BY pop)) "
                    "ORDER BY requests DESC"
                )
            elif pop_raw_spans or pop_hourly_plan is not None:
                pop_gap_excl = _network_v2_gap_exclude_sql(pop_gap_spans)
                pop_hourly_sel = (
                    "value AS pop, requests, errors, "
                    "tcp_rtt_sk_v AS rtt_v, "
                    "tcp_rtt_sk_wf AS rtt_w, "
                    "ttfb_sk_v AS ttfb_v, "
                    "ttfb_sk_wf AS ttfb_w, "
                    "cache_hits, cache_cacheable, bytes AS bandwidth_bytes"
                )
                pop_minute_sel = (
                    "value AS pop, "
                    f"sum({_net_col('requests')}) AS requests, "
                    f"sum({_net_col('errors')}) AS errors, "
                    f"{_weighted_sketch_map_sql('tcp_rtt', v3_only=pop_v3_only, raw_float=True)} AS rtt_m, "
                    f"{_weighted_sketch_map_sql('ttfb', v3_only=pop_v3_only, raw_float=True)} AS ttfb_m, "
                    f"sum({_net_col('cache_hits')}) AS cache_hits, "
                    f"sum({_net_col('cache_cacheable')}) AS cache_cacheable, "
                    f"sum({_net_col('bytes')}) AS bandwidth_bytes"
                )
                pop_wrap_cols = (
                    "pop, requests, errors, rtt_m.1 AS rtt_v, rtt_m.2 AS rtt_w, "
                    "ttfb_m.1 AS ttfb_v, ttfb_m.2 AS ttfb_w, "
                    "cache_hits, cache_cacheable, bandwidth_bytes"
                )
                if pop_hourly_plan is not None:
                    pop_dim_src = _network_v2_dim_union_sql(
                        pop_hourly_plan,
                        hourly_select=pop_hourly_sel,
                        minute_select=pop_minute_sel,
                        dim_prewhere="dimension='pop' AND value != ''",
                        minute_fence=net_fence,
                        minute_gap_excl=pop_gap_excl,
                        group_by="pop",
                        hourly_group_by="",
                        minute_wrap_select=pop_wrap_cols,
                    )
                else:
                    int_s, int_e, _ = _network_v2_split_minutes(ensure_utc(start), ensure_utc(end))
                    pop_params["net_int_start"] = int_s
                    pop_params["net_int_end"] = int_e
                    pop_dim_src = (
                        f"SELECT {pop_wrap_cols} FROM ("
                        f"SELECT {pop_minute_sel} "
                        "FROM network_minute_dimensions "
                        "PREWHERE service_id={service_id:String} "
                        "AND bucket_start >= {net_int_start:DateTime64(3)} AND bucket_start < {net_int_end:DateTime64(3)}"
                        f"{pop_gap_excl} "
                        "AND dimension='pop' AND value != '' "
                        f"WHERE {net_fence} GROUP BY pop)"
                    )
                if pop_raw_spans and start is not None and end is not None:
                    raw_time_pred = _network_v2_raw_pred(pop_raw_spans, pop_params)
                    raw_fact_fence = visible_publication_fence_sql(
                        "request", client=service.client, service_id=service.service_id, table=table
                    )
                    pop_raw_src = (
                        "SELECT pop, requests, errors, "
                        f"{_sk_slot_keys_to_mid_expr('rtt_m.1')} AS rtt_v, rtt_m.2 AS rtt_w, "
                        f"{_sk_slot_keys_to_mid_expr('ttfb_m.1')} AS ttfb_v, ttfb_m.2 AS ttfb_w, "
                        "cache_hits, cache_cacheable, bandwidth_bytes FROM ("
                        "SELECT pop, sum(_sample_weight) AS requests, sum(err_v) AS errors, "
                        "sumMapIf([rtt_s], [_sample_weight], rtt_ok) AS rtt_m, "
                        "sumMapIf([ttfb_s], [_sample_weight], ttfb_ok) AS ttfb_m, "
                        "sum(hit_v) AS cache_hits, sum(cach_v) AS cache_cacheable, sum(bytes_v) AS bandwidth_bytes "
                        "FROM ("
                        "SELECT pop, _sample_weight, err_v, rtt_ok, ttfb_ok, "
                        f"if(rtt_ok, {_sk_slot_expr('rtt_val')}, toInt32(0)) AS rtt_s, "
                        f"if(ttfb_ok, {_sk_slot_expr('ttfb_val')}, toInt32(0)) AS ttfb_s, "
                        "hit_v, cach_v, bytes_v FROM ("
                        f"WITH {_sample_weight_expr(table)} AS _sample_weight "
                        f"SELECT {pop_raw_pop_col} AS pop, _sample_weight, "
                        f"if({status_expr} >= 500, _sample_weight, toFloat64(0)) AS err_v, "
                        f"ifNull({rtt_expr} > 0 AND isFinite({rtt_expr}), 0) AS rtt_ok, "
                        f"toFloat64(if({rtt_expr} > 0 AND isFinite({rtt_expr}), ifNull({rtt_expr}, 0.0), 0.0)) AS rtt_val, "
                        f"ifNull({ttfb_expr} > 0 AND isFinite({ttfb_expr}), 0) AS ttfb_ok, "
                        f"toFloat64(if({ttfb_expr} > 0 AND isFinite({ttfb_expr}), ifNull({ttfb_expr}, 0.0), 0.0)) AS ttfb_val, "
                        f"if({_HIT_RATIO_NUM}, _sample_weight, toFloat64(0)) AS hit_v, "
                        f"if({_HIT_RATIO_DEN}, _sample_weight, toFloat64(0)) AS cach_v, "
                        f"toFloat64(greatest(0, {resp_bytes_i64})) * _sample_weight AS bytes_v "
                        f"FROM {table} "
                        f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence} "
                        f"AND {pop_raw_pop_col} != '')) "
                        "GROUP BY pop)"
                    )
                    pop_union = f"{pop_dim_src} UNION ALL {pop_raw_src}"
                    pop_cte = f"WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
                else:
                    pop_union = pop_dim_src
                    pop_cte = ""
                pop_v2_sql = (
                    f"/* hs_network:pop_v2 */ {pop_cte}"
                    "SELECT pop, "
                    "toUInt64(round(requests)) AS requests, "
                    "toUInt64(round(errors)) AS errors, "
                    f"{_weighted_sketch_merge_single_sql('rtt_m', 0.5, raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS p50_rtt_us, "
                    f"{_weighted_sketch_merge_single_sql('ttfb_m', 0.95, scale=' * 1000.0', raw_float=True, tot_col='ttfb_m_tot', cs_col='ttfb_m_cs')} AS p95_ttfb_ms, "
                    "toUInt64(round(cache_hits)) AS cache_hits, "
                    "toUInt64(round(cache_cacheable)) AS cache_cacheable, "
                    "toUInt64(round(bandwidth_bytes)) AS bandwidth_bytes "
                    "FROM ("
                    "SELECT pop, requests, errors, rtt_m, ttfb_m, "
                    "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                    "arraySum(ttfb_m.2) AS ttfb_m_tot, arrayCumSum(ttfb_m.2) AS ttfb_m_cs, "
                    "cache_hits, cache_cacheable, bandwidth_bytes FROM ("
                    "SELECT pop, "
                    "sum(requests) AS requests, sum(errors) AS errors, "
                    "sumMap(rtt_v, rtt_w) AS rtt_m, sumMap(ttfb_v, ttfb_w) AS ttfb_m, "
                    "sum(cache_hits) AS cache_hits, sum(cache_cacheable) AS cache_cacheable, "
                    "sum(bandwidth_bytes) AS bandwidth_bytes "
                    f"FROM ({pop_union}) "
                    "GROUP BY pop)) "
                    "ORDER BY requests DESC"
                )
            else:
                pop_v2_sql = (
                    "/* hs_network:pop_v2 */ "
                    "SELECT pop, "
                    "toUInt64(round(requests)) AS requests, "
                    "toUInt64(round(errors)) AS errors, "
                    f"{_weighted_sketch_merge_single_sql('rtt_m', 0.5, raw_float=True, tot_col='rtt_m_tot', cs_col='rtt_m_cs')} AS p50_rtt_us, "
                    f"{_weighted_sketch_merge_single_sql('ttfb_m', 0.95, scale=' * 1000.0', raw_float=True, tot_col='ttfb_m_tot', cs_col='ttfb_m_cs')} AS p95_ttfb_ms, "
                    "toUInt64(round(cache_hits)) AS cache_hits, "
                    "toUInt64(round(cache_cacheable)) AS cache_cacheable, "
                    "toUInt64(round(bandwidth_bytes)) AS bandwidth_bytes "
                    "FROM ("
                    "SELECT pop, requests, errors, rtt_m, ttfb_m, "
                    "arraySum(rtt_m.2) AS rtt_m_tot, arrayCumSum(rtt_m.2) AS rtt_m_cs, "
                    "arraySum(ttfb_m.2) AS ttfb_m_tot, arrayCumSum(ttfb_m.2) AS ttfb_m_cs, "
                    "cache_hits, cache_cacheable, bandwidth_bytes FROM ("
                    "SELECT value AS pop, "
                    f"sum({_net_col('requests')}) AS requests, "
                    f"sum({_net_col('errors')}) AS errors, "
                    f"{_weighted_sketch_map_sql('tcp_rtt', v3_only=pop_v3_only, raw_float=True)} AS rtt_m, "
                    f"{_weighted_sketch_map_sql('ttfb', v3_only=pop_v3_only, raw_float=True)} AS ttfb_m, "
                    f"sum({_net_col('cache_hits')}) AS cache_hits, "
                    f"sum({_net_col('cache_cacheable')}) AS cache_cacheable, "
                    f"sum({_net_col('bytes')}) AS bandwidth_bytes "
                    "FROM network_minute_dimensions "
                    "PREWHERE service_id={service_id:String} "
                    "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
                    "AND dimension='pop' AND value != '' "
                    f"WHERE {net_fence} "
                    "GROUP BY pop)) "
                    "ORDER BY requests DESC"
                )

            pt_rows: list[dict[str, Any]] | None = None
            if (
                pop_transport_v2_fn is not None
                and pop_v2_plan.status == "v2"
                and not pop_v2_plan.gap_spans
                and not pop_pure_hourly
            ):
                pt_rows = pop_transport_v2_fn(pop_hourly_plan, trace, "pop_health")
            if pt_rows is not None:
                rows = sorted(
                    ({**row, "pop": row.get("value")} for row in pt_rows if str(row.get("dimension") or "") == "pop"),
                    key=lambda r: int(r.get("requests") or 0),
                    reverse=True,
                )
            else:

                def _run_pop_v2() -> Any:
                    with _v2_fanout_sem:
                        return service.client.execute(pop_v2_sql, pop_params)

                rows = trace.run(
                    "pop_health",
                    _run_pop_v2,
                    source="mixed" if pop_raw_spans else "projection",
                )
            approx_meta = _network_approximation(1, approximate_quantiles=True)
        elif is_real_ch:
            pop_span_s = (end - start).total_seconds()
            pop_stride: int | float = _network_sample_stride(pop_span_s)
            if pop_stride > 1 and _hs_window_small_enough_for_exact(service.client, service.service_id, start, end):
                pop_stride = 1
            dim_stride = 1
            hash_clause = _network_time_sample_clause(int(pop_stride), start=start, end=end)

            def _run_pop_fact_fallback(
                base_sql: str, *, allow_burst_fallback: bool
            ) -> tuple[list[dict[str, Any]], int | float]:
                if not allow_burst_fallback:
                    return (
                        trace.run(
                            "pop_health_fallback",
                            lambda: service.client.execute(base_sql.replace(hash_clause, ""), params),
                            source="fact",
                        ),
                        1,
                    )
                if pop_span_s > 86400:
                    slice_clause, slice_scale = _hs_active_slice_pk_clause(
                        service.client, service.service_id, start, end
                    )
                    if slice_clause:
                        return (
                            trace.run(
                                "pop_health_fallback",
                                lambda: service.client.execute(base_sql.replace(hash_clause, slice_clause), params),
                                source="fact",
                            ),
                            slice_scale,
                        )
                    if _hs_window_small_enough_for_exact(
                        service.client, service.service_id, start, end, max_span_s=math.inf
                    ):
                        return (
                            trace.run(
                                "pop_health_fallback",
                                lambda: service.client.execute(base_sql.replace(hash_clause, ""), params),
                                source="fact",
                            ),
                            1,
                        )
                    wider_stride = max(10, int(pop_stride) // 10)
                    wider_clause = _network_time_sample_clause(wider_stride, start=start, end=end)
                    if wider_clause and wider_clause != hash_clause:
                        return (
                            trace.run(
                                "pop_health_fallback",
                                lambda: service.client.execute(base_sql.replace(hash_clause, wider_clause), params),
                                source="fact",
                            ),
                            wider_stride,
                        )
                    return [], pop_stride
                fb_stride = _burst_ordinal_fallback_stride(pop_span_s, int(pop_stride))
                if fb_stride > 1:
                    fb_rows = trace.run(
                        "pop_health_fallback",
                        lambda: service.client.execute(
                            base_sql.replace(hash_clause, f" AND line_ordinal % {fb_stride} = 0"),
                            params,
                        ),
                        source="fact",
                    )
                    if fb_rows:
                        return fb_rows, fb_stride
                return (
                    trace.run(
                        "pop_health_fallback",
                        lambda: service.client.execute(base_sql.replace(hash_clause, ""), params),
                        source="fact",
                    ),
                    1,
                )

            fact_sql = (
                f"SELECT custom_fields['pop'] AS pop, count() AS requests, countIf({status_expr} >= 500) AS errors, "
                f"quantileTDigest(0.5)({rtt_expr}) AS p50_rtt_us, quantileTDigest(0.95)({ttfb_expr}) * 1000.0 AS p95_ttfb_ms, "
                f"countIf({_HIT_RATIO_NUM}) AS cache_hits, countIf({_HIT_RATIO_DEN}) AS cache_cacheable, "
                f"sum({resp_bytes_i64}) AS bandwidth_bytes "
                f"FROM {table} PREWHERE {base_where}{hash_clause} AND custom_fields['pop'] != '' "
                "GROUP BY pop ORDER BY requests DESC"
            )
            rollup_by_pop: dict[str, tuple[int, int, Any, Any]] = {}
            if not filter_sql and pop_v2_cov != "incomplete":
                pop_rollup_cache_key = (
                    service.service_id,
                    client_cache_token(service.client),
                    normalize_cache_bound(start),
                    normalize_cache_bound(end),
                )
                pop_fact_cache_key = _pop_fact_key(service, start, end, filters, table=table)
                shared_rollup = pop_rollup_fut.result() if pop_rollup_fut is not None else None
                if shared_rollup is None:
                    shared_rollup = _pop_rollup_cache.get(pop_rollup_cache_key)
                shared_fact = pop_fact_fut.result() if pop_fact_fut is not None else None
                if shared_fact is None and pop_fact_cache_key is not None:
                    shared_fact = _pop_fact_cache.get(pop_fact_cache_key)
                dim_stride = _network_dim_sample_stride(pop_span_s) if not os.getenv("PYTEST_CURRENT_TEST") else 1
                dim_sample, dim_scale = _network_dim_time_sample_clause(dim_stride, start=start, end=end)

                def _pop_rollup_sql(d_sample: str, d_scale: int | float, fence_sql: str) -> str:
                    scale_mul = f" * {d_scale}" if d_scale != 1 else ""
                    r_expr = f"toUInt64(round(sum({_net_col('requests')}){scale_mul}))"
                    e_expr = f"toUInt64(round(sum({_net_col('errors')}){scale_mul}))"
                    return (
                        f"SELECT value AS pop, {r_expr} AS req_count, "
                        f"{e_expr} AS errors, "
                        f"sum(tcp_rtt_p50_us * {_net_col('tcp_rtt_count')}) / nullIf(sum({_net_col('tcp_rtt_count')}), 0) AS p50_rtt_us, "
                        f"sum(ttfb_p95_us * {_net_col('requests')}) / nullIf(sumIf({_net_col('requests')}, ttfb_p95_us IS NOT NULL), 0) * 1000.0 AS p95_ttfb_ms "
                        "FROM network_minute_dimensions "
                        "PREWHERE service_id={service_id:String} "
                        f"AND bucket_start >= {{start:DateTime64(3)}} AND bucket_start < {{end:DateTime64(3)}}{d_sample} "
                        "AND dimension='pop' AND value != '' "
                        f"WHERE {fence_sql} "
                        "GROUP BY pop"
                    )

                light_sql = (
                    "SELECT custom_fields['pop'] AS pop, count() AS requests, "
                    f"countIf({_HIT_RATIO_NUM}) AS cache_hits, countIf({_HIT_RATIO_DEN}) AS cache_cacheable, "
                    f"sum({resp_bytes_i64}) AS bandwidth_bytes "
                    f"FROM {table} PREWHERE {base_where}{hash_clause} AND custom_fields['pop'] != '' "
                    "GROUP BY pop ORDER BY requests DESC"
                )
                if shared_rollup is not None and shared_fact is not None:
                    rollup_by_pop = shared_rollup
                    fact_rows, pop_stride = shared_fact
                    trace.run("pop_health", lambda: None, source="projection" if rollup_by_pop else "fact")
                elif shared_rollup is not None:
                    rollup_by_pop = shared_rollup
                    if pop_fact_cache_key is not None:

                        def _fetch_pop_fact() -> tuple[list[dict[str, Any]], int | float]:
                            if (cached := _pop_fact_cache.get(pop_fact_cache_key)) is not None:
                                return cached
                            rows = trace.run(
                                "pop_health",
                                lambda: service.client.execute(light_sql, params),
                                source="fact",
                            )
                            if rows:
                                _pop_fact_cache[pop_fact_cache_key] = (rows, pop_stride)
                            return rows, pop_stride

                        (fact_rows, pop_stride), is_leader = coalesce(
                            f"hs_pop_fact:{pop_fact_cache_key}",
                            _fetch_pop_fact,
                        )
                        if not is_leader:
                            trace.run("pop_health", lambda: None, source="fact")
                    else:
                        fact_rows = trace.run(
                            "pop_health",
                            lambda: service.client.execute(light_sql, params),
                            source="fact",
                        )
                elif shared_fact is not None:
                    fact_rows, pop_stride = shared_fact
                    fence = visible_publication_fence_sql(
                        "network_dimensions", client=service.client, service_id=service.service_id
                    )
                    rollup_sql = _pop_rollup_sql(dim_sample, dim_scale, fence)

                    def _fetch_pop_rollup() -> dict[str, tuple[int, int, Any, Any]]:
                        if (cached := _pop_rollup_cache.get(pop_rollup_cache_key)) is not None:
                            return cached
                        r_rows = trace.run(
                            "pop_health",
                            lambda: service.client.execute(rollup_sql, params),
                            source="projection",
                        )
                        if dim_sample and not r_rows:
                            r_rows = trace.run(
                                "pop_health_rollup_fallback",
                                lambda: service.client.execute(_pop_rollup_sql("", 1, fence), params),
                                source="projection",
                            )
                        loaded: dict[str, tuple[int, int, Any, Any]] = {}
                        for rr in r_rows:
                            if rr.get("pop"):
                                loaded[str(rr["pop"])] = (
                                    int(rr.get("req_count") or 0),
                                    int(rr.get("errors") or 0),
                                    rr.get("p50_rtt_us"),
                                    rr.get("p95_ttfb_ms"),
                                )
                        if loaded:
                            _pop_rollup_cache[pop_rollup_cache_key] = loaded
                        return loaded

                    rollup_by_pop, is_leader = coalesce(f"hs_pop_rollup:{pop_rollup_cache_key}", _fetch_pop_rollup)
                    if not is_leader:
                        trace.run("pop_health", lambda: None, source="projection")
                else:
                    fence = visible_publication_fence_sql(
                        "network_dimensions", client=service.client, service_id=service.service_id
                    )
                    scale_mul = f" * {dim_scale}" if dim_scale != 1 else ""
                    comb_reqs = f"toUInt64(round(sum({_net_col('requests')}){scale_mul}))"
                    comb_errs = f"CAST(toUInt64(round(sum({_net_col('errors')}){scale_mul})), 'Nullable(UInt64)')"
                    combined_sql = (
                        f"SELECT 'rollup' AS kind, value AS pop, {comb_reqs} AS req_count, "
                        f"{comb_errs} AS errors, "
                        f"sum(tcp_rtt_p50_us * {_net_col('tcp_rtt_count')}) / nullIf(sum({_net_col('tcp_rtt_count')}), 0) AS p50_rtt_us, "
                        f"sum(ttfb_p95_us * {_net_col('requests')}) / nullIf(sumIf({_net_col('requests')}, ttfb_p95_us IS NOT NULL), 0) * 1000.0 AS p95_ttfb_ms, "
                        "toUInt64(0) AS cache_hits, toUInt64(0) AS cache_cacheable, toInt64(0) AS bandwidth_bytes "
                        "FROM network_minute_dimensions "
                        "PREWHERE service_id={service_id:String} "
                        f"AND bucket_start >= {{start:DateTime64(3)}} AND bucket_start < {{end:DateTime64(3)}}{dim_sample} "
                        "AND dimension='pop' AND value != '' "
                        f"WHERE {fence} "
                        "GROUP BY pop "
                        "UNION ALL "
                        "SELECT 'fact' AS kind, custom_fields['pop'] AS pop, toUInt64(count()) AS req_count, "
                        "CAST(NULL, 'Nullable(UInt64)') AS errors, "
                        "CAST(NULL, 'Nullable(Float64)') AS p50_rtt_us, "
                        "CAST(NULL, 'Nullable(Float64)') AS p95_ttfb_ms, "
                        f"toUInt64(countIf({_HIT_RATIO_NUM})) AS cache_hits, "
                        f"toUInt64(countIf({_HIT_RATIO_DEN})) AS cache_cacheable, "
                        f"toInt64(sum({resp_bytes_i64})) AS bandwidth_bytes "
                        f"FROM {table} PREWHERE {base_where}{hash_clause} AND custom_fields['pop'] != '' "
                        "GROUP BY pop"
                    )

                    def _run_combined() -> tuple[
                        dict[str, tuple[int, int, Any, Any]], list[dict[str, Any]], int | float
                    ]:
                        combined_rows = trace.run(
                            "pop_health",
                            lambda: service.client.execute(combined_sql, params),
                            source="fact",
                        )
                        loaded_rollup: dict[str, tuple[int, int, Any, Any]] = {}
                        loaded_facts: list[dict[str, Any]] = []
                        for cr in combined_rows:
                            if cr.get("kind") == "rollup":
                                if cr.get("pop"):
                                    loaded_rollup[str(cr["pop"])] = (
                                        int(cr.get("req_count") or 0),
                                        int(cr.get("errors") or 0),
                                        cr.get("p50_rtt_us"),
                                        cr.get("p95_ttfb_ms"),
                                    )
                            else:
                                loaded_facts.append({**cr, "requests": cr.get("req_count", cr.get("requests"))})
                        if dim_sample and loaded_facts and not loaded_rollup:
                            fb_rollup_rows = trace.run(
                                "pop_health_rollup_fallback",
                                lambda: service.client.execute(_pop_rollup_sql("", 1, fence), params),
                                source="projection",
                            )
                            for rr in fb_rollup_rows:
                                if rr.get("pop"):
                                    loaded_rollup[str(rr["pop"])] = (
                                        int(rr.get("req_count") or 0),
                                        int(rr.get("errors") or 0),
                                        rr.get("p50_rtt_us"),
                                        rr.get("p95_ttfb_ms"),
                                    )
                        if loaded_rollup:
                            _pop_rollup_cache[pop_rollup_cache_key] = loaded_rollup
                        if pop_fact_cache_key is not None and loaded_facts:
                            _pop_fact_cache[pop_fact_cache_key] = (loaded_facts, pop_stride)
                        return loaded_rollup, loaded_facts, pop_stride

                    if pop_fact_cache_key is not None:

                        def _fetch_pop_combined() -> tuple[
                            dict[str, tuple[int, int, Any, Any]], list[dict[str, Any]], int | float
                        ]:
                            cached_r = _pop_rollup_cache.get(pop_rollup_cache_key)
                            cached_f = _pop_fact_cache.get(pop_fact_cache_key)
                            if cached_r is not None and cached_f is not None:
                                return cached_r, cached_f[0], cached_f[1]
                            return _run_combined()

                        (rollup_by_pop, fact_rows, pop_stride), is_leader = coalesce(
                            f"hs_pop_combined:{pop_rollup_cache_key}:{pop_fact_cache_key}",
                            _fetch_pop_combined,
                        )
                        if not is_leader:
                            trace.run("pop_health", lambda: None, source="fact")
                    else:
                        rollup_by_pop, fact_rows, pop_stride = _run_combined()
                if (not fact_rows and (shared_fact is None or pop_stride > 1)) or (
                    not rollup_by_pop and pop_stride == 1 and shared_fact is None
                ):
                    base_fb_sql = light_sql if rollup_by_pop else fact_sql
                    allow_burst = not fact_rows and pop_stride > 1 and bool(hash_clause)
                    fact_rows, pop_stride = _run_pop_fact_fallback(base_fb_sql, allow_burst_fallback=allow_burst)
                    if pop_fact_cache_key is not None and fact_rows and rollup_by_pop:
                        _pop_fact_cache[pop_fact_cache_key] = (fact_rows, pop_stride)
            else:
                fact_rows = trace.run(
                    "pop_health",
                    lambda: service.client.execute(fact_sql, params),
                    source="fact",
                )
                if pop_stride > 1 and not fact_rows and hash_clause:
                    fact_rows, pop_stride = _run_pop_fact_fallback(fact_sql, allow_burst_fallback=True)
            rows = []
            seen_pops: set[str] = set()
            for r in fact_rows:
                pop_key = str(r["pop"])
                seen_pops.add(pop_key)
                r_entry = rollup_by_pop.get(pop_key, (0, 0, None, None))
                sampled_reqs = max(1, int(r.get("requests") or 0))
                if pop_stride > 1:
                    exact_reqs = r_entry[0] if r_entry[0] > 0 else int(round(sampled_reqs * pop_stride))
                    scale = exact_reqs / sampled_reqs
                    row_reqs = exact_reqs
                    row_errors = (
                        r_entry[1]
                        if (r_entry[0] > 0 and r.get("errors") is None)
                        else min(exact_reqs, int(round(int(r.get("errors") or 0) * scale)))
                    )
                    row_hits = min(exact_reqs, int(round(int(r.get("cache_hits") or 0) * scale)))
                    row_cacheable = min(exact_reqs, int(round(int(r.get("cache_cacheable") or 0) * scale)))
                    row_bytes = int(round(int(r.get("bandwidth_bytes") or 0) * scale))
                else:
                    row_reqs = (
                        r_entry[0] if (r_entry[0] > 0 and r.get("errors") is None) else int(r.get("requests") or 0)
                    )
                    row_errors = (
                        r_entry[1] if (r_entry[0] > 0 and r.get("errors") is None) else int(r.get("errors") or 0)
                    )
                    row_hits = int(r.get("cache_hits") or 0)
                    row_cacheable = int(r.get("cache_cacheable") or 0)
                    row_bytes = int(r.get("bandwidth_bytes") or 0)
                rows.append(
                    {
                        **r,
                        "requests": row_reqs,
                        "errors": row_errors,
                        "cache_hits": row_hits,
                        "cache_cacheable": row_cacheable,
                        "bandwidth_bytes": row_bytes,
                        "p50_rtt_us": r.get("p50_rtt_us") if r.get("p50_rtt_us") is not None else r_entry[2],
                        "p95_ttfb_ms": r.get("p95_ttfb_ms") if r.get("p95_ttfb_ms") is not None else r_entry[3],
                    }
                )
            for pop_key, r_entry in rollup_by_pop.items():
                if pop_key not in seen_pops and r_entry[0] > 0:
                    rows.append(
                        {
                            "pop": pop_key,
                            "requests": r_entry[0],
                            "errors": r_entry[1],
                            "cache_hits": None,
                            "cache_cacheable": None,
                            "bandwidth_bytes": 0,
                            "p50_rtt_us": r_entry[2],
                            "p95_ttfb_ms": r_entry[3],
                        }
                    )
            rows.sort(key=lambda x: int(x.get("requests") or 0), reverse=True)
            approx_meta = _network_approximation(
                max(pop_stride, dim_stride if rollup_by_pop else 1),
                approximate_quantiles=True,
            )
        else:
            sql = _ch_fact_query(
                f"custom_fields['pop'] AS pop, count() AS requests, countIf({status_expr} >= 500) AS errors, "
                f"quantile(0.5)({rtt_expr}) AS p50_rtt_us, quantile(0.95)({ttfb_expr}) * 1000.0 AS p95_ttfb_ms, "
                f"countIf({_HIT_RATIO_NUM}) AS cache_hits, countIf({_HIT_RATIO_DEN}) AS cache_cacheable, "
                f"sum({resp_bytes_i64}) AS bandwidth_bytes",
                f"{base_where} AND custom_fields['pop'] != ''",
                group_by="pop",
                order_by="requests DESC",
                table=table,
            )
            rows = trace.run(
                "pop_health",
                lambda: service.client.execute(sql, params),
                source="fact",
            )
        data = [
            PopHealthItem(
                pop=str(r["pop"]),
                requests=(requests := int(r["requests"])),
                errors=(errors := int(r["errors"])),
                error_rate=round(errors * 100.0 / requests, 2) if requests else 0.0,
                p50_rtt_us=_flt(r["p50_rtt_us"]),
                p95_ttfb_ms=_flt(r["p95_ttfb_ms"]),
                cache_hit_rate=round(
                    ratio_value(int(r["cache_hits"] or 0), int(r.get("cache_cacheable") or 0), scale=100.0) or 0.0, 2
                ),
                cache_hits=None if r["cache_hits"] is None else int(r["cache_hits"]),
                cache_cacheable=None if r.get("cache_cacheable") is None else int(r["cache_cacheable"]),
                bandwidth_bytes=int(r["bandwidth_bytes"] or 0),
            )
            for r in rows
        ]
        payload = {"data": data, "section_timings": trace.timings(), **approx_meta}
        if memo_key is not None:
            _network_memo.put(memo_key, dict(payload))
        return payload

    if memo_key is not None:
        return PopHealthListResponse.with_telemetry(
            **_network_memo.coalesce(f"hs_pop_health:{memo_key}", _compute_pop_health)
        )
    return PopHealthListResponse.with_telemetry(
        **cache_result({}, state="bypass", prewarmer=False), **_compute_pop_health()
    )


def _with_transport_settings(service_id: str, payload: Mapping[str, Any]) -> dict[str, Any]:
    """Name the transport fields the service's log field settings leave off; outside the memo so an edit shows at once."""
    from backend import config as svcconfig

    try:
        cfg = svcconfig.load_config(service_id) or {}
    except Exception:
        cfg = {}
    enabled = set(svcconfig.active_log_field_ids(cfg))
    missing = [f for f in (*_TRANSPORT_FIELDS, "transport") if f not in enabled]
    return {**payload, "missing_fields": missing, "has_transport_data": any(f in enabled for f in _TRANSPORT_FIELDS)}


def get_transport_metrics(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    filters: Any = None,
    *,
    pop_fact_sink: Future[tuple[list[dict[str, Any]], int] | None] | None = None,
    active_minutes_fn: Callable[[], str] | None = None,
    v2_plan: _NetworkV2Plan = _NET_UNSET,
    hourly_plan_fn: Callable[[tuple[tuple[datetime, datetime], ...]], _NetworkHourlyPlan | None] | None = None,
    pop_transport_v2_fn: _PopTransportV2Fn | None = None,
) -> TransportMetrics:
    start, end = parse_time_window(start_time, end_time, utc=True)
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    is_real_ch = is_real_clickhouse_client(service.client)

    def _finish_pop_fact(val: tuple[list[dict[str, Any]], int] | None) -> None:
        if pop_fact_sink is not None and not pop_fact_sink.done():
            pop_fact_sink.set_result(val)

    try:
        memo_key: str | None = None
        if is_real_ch and start_time is not None and end_time is not None:
            memo_key = _transport_memo_key(service, start, end, filters, table)
            if (cached := _network_memo.get_with_telemetry(memo_key)) is not None:
                _finish_pop_fact(None)
                return TransportMetrics(**_with_transport_settings(service.service_id, cached))

        def _compute_transport() -> dict[str, Any]:
            if memo_key is not None and (cached_inner := _network_memo.get_with_telemetry(memo_key)) is not None:
                _finish_pop_fact(None)
                return cached_inner
            filter_sql, filter_params = _filter_clause(service.service_id, filters, table=table)
            rtt_expr = _rtt_expr(table)
            ploss_expr = _ploss_expr(table)
            resp_bytes_i64 = _resp_bytes_i64_expr(table)
            del_rate_expr = (
                "toFloat64(`_cf_delivery_rate`)" if is_v2 else "toFloat64OrNull(custom_fields['delivery_rate'])"
            )
            retrans_pos = "`_cf_retrans` > 0" if is_v2 else "toFloat64OrNull(trimBoth(custom_fields['retrans'])) > 0"
            params = {"service_id": service.service_id, "start": start, "end": end, **filter_params}
            base_where = f"{_base_where(table)}{filter_sql}"
            proto_clean_expr = _proto_clean_sql("custom_fields['proto']")
            trace = HighScaleSections(service.service_id, "network.transport")
            tcp = "custom_fields['transport'] = 'tcp'"
            retrans_expr = (
                "if(countIf(custom_fields['transport'] NOT IN ('tcp', 'quic')) = 0 AND "
                f"countIf({tcp} AND bitAnd(capture_v1, {capture_mask('retrans_verified')}) = 0) = 0, "
                f"countIf({tcp} AND {retrans_pos}) * 100.0 / "
                f"nullIf(countIf({tcp}), 0), NULL)"
            )
            scale_factor = 1
            tr_v2_plan = (
                (
                    _resolve_network_v2_plan(service.client, service.service_id, start, end)
                    if v2_plan is _NET_UNSET
                    else v2_plan
                )
                if (is_real_ch and not filter_sql)
                else _NetworkV2Plan("unavailable")
            )
            tr_v2_cov = "incomplete" if (tr_v2_plan.status == "v2" and tr_v2_plan.gap_spans) else tr_v2_plan.status
            if tr_v2_cov == "v2":
                _finish_pop_fact(None)
                net_fence = visible_publication_fence_sql(
                    "network_dimensions", client=service.client, service_id=service.service_id
                )
                tr_edges = tr_v2_plan.edges
                tr_hourly_plan = (
                    hourly_plan_fn(tr_v2_plan.gap_spans)
                    if hourly_plan_fn is not None
                    else _resolve_network_hourly_plan(
                        service.client, service.service_id, start, end, tr_v2_plan.gap_spans
                    )
                )
                tr_v3_only = not tr_v2_plan.has_pre_v3
                tr_params = dict(params)
                tr_pure_hourly = tr_hourly_plan is not None and not tr_edges and not tr_hourly_plan.minute_spans
                if tr_pure_hourly and tr_hourly_plan is not None:
                    sum_rtt_hourly_map_sql = _hourly_sketch_map_sql("tcp_rtt", cond="dimension = 'summary'")
                    tr_v2_sql = (
                        "/* hs_network:transport_v2 */ "
                        "SELECT dimension, proto_clean, total_reqs, total_bytes, "
                        f"if(dimension = 'summary', {_weighted_sketch_merge_q_sql('rtt_m', (0.50, 0.90, 0.95, 0.99))}, CAST([], 'Array(Float64)')) AS rtt_quants, "
                        "avg_retrans, avg_ploss_pct, avg_del_rate_mbps "
                        "FROM ("
                        "SELECT dimension, value AS proto_clean, "
                        "sum(requests) AS total_reqs, "
                        "sum(bytes) AS total_bytes, "
                        f"{sum_rtt_hourly_map_sql} AS rtt_m, "
                        "if(sum(non_tq_count) = 0 AND sum(retrans_unverified_count) = 0, "
                        "sum(retrans_pos_count) * 100.0 / nullIf(sum(tcp_count), 0), NULL) AS avg_retrans, "
                        "sum(ploss_sum) / nullIf(sum(ploss_count), 0) * 100.0 AS avg_ploss_pct, "
                        "sum(delivery_rate_sum) / nullIf(sum(delivery_rate_count), 0) * 8.0 / 1e6 AS avg_del_rate_mbps "
                        f"FROM {NETWORK_HOURLY_V1_TABLE} "
                        f"PREWHERE service_id={{service_id:String}} AND {_network_hourly_bounds_sql(tr_hourly_plan.clean_pairs)} "
                        "AND dimension IN ('summary', 'proto') "
                        f"WHERE {_network_hourly_pairs_cond_sql(tr_hourly_plan.clean_pairs)} "
                        "GROUP BY dimension, proto_clean)"
                    )
                elif tr_edges or tr_hourly_plan is not None:
                    sum_rtt_map_sql = _weighted_sketch_map_sql(
                        "tcp_rtt", cond="dimension = 'summary'", v3_only=tr_v3_only
                    )
                    tr_hourly_sel = (
                        "dimension, value AS proto_clean, "
                        "requests AS total_reqs, "
                        "bytes AS total_bytes, "
                        f"if(dimension = 'summary', arrayMap(_v -> {_f64_order_key_expr('_v')}, tcp_rtt_sk_v), CAST([], 'Array(UInt64)')) AS rtt_v, "
                        "if(dimension = 'summary', tcp_rtt_sk_wf, CAST([], 'Array(Float64)')) AS rtt_w, "
                        "non_tq_count AS non_tq, "
                        "retrans_unverified_count AS unver, "
                        "retrans_pos_count AS rt_pos, "
                        "tcp_count AS tcp_n, "
                        "ploss_sum AS pl_sum, "
                        "ploss_count AS pl_cnt, "
                        "delivery_rate_sum AS dr_sum, "
                        "delivery_rate_count AS dr_cnt"
                    )
                    tr_minute_sel = (
                        "dimension, value AS proto_clean, "
                        f"sum({_net_col('requests')}) AS total_reqs, "
                        f"sum({_net_col('bytes')}) AS total_bytes, "
                        f"{sum_rtt_map_sql} AS rtt_m, "
                        f"sum({_net_col('non_tq_count')}) AS non_tq, "
                        f"sum({_net_col('retrans_unverified_count')}) AS unver, "
                        f"sum({_net_col('retrans_pos_count')}) AS rt_pos, "
                        f"sum({_net_col('tcp_count')}) AS tcp_n, "
                        f"sum({_net_col('ploss_sum', is_float=True)}) AS pl_sum, "
                        f"sum({_net_col('ploss_count')}) AS pl_cnt, "
                        f"sum({_net_col('delivery_rate_sum', is_float=True)}) AS dr_sum, "
                        f"sum({_net_col('delivery_rate_count')}) AS dr_cnt"
                    )
                    tr_wrap_cols = (
                        "dimension, proto_clean, total_reqs, total_bytes, rtt_m.1 AS rtt_v, rtt_m.2 AS rtt_w, "
                        "non_tq, unver, rt_pos, tcp_n, pl_sum, pl_cnt, dr_sum, dr_cnt"
                    )
                    if tr_hourly_plan is not None:
                        tr_dim_src = _network_v2_dim_union_sql(
                            tr_hourly_plan,
                            hourly_select=tr_hourly_sel,
                            minute_select=tr_minute_sel,
                            dim_prewhere="dimension IN ('summary', 'proto')",
                            minute_fence=net_fence,
                            group_by="dimension, proto_clean",
                            hourly_group_by="",
                            minute_wrap_select=tr_wrap_cols,
                        )
                    else:
                        int_s, int_e, _ = _network_v2_split_minutes(ensure_utc(start), ensure_utc(end))
                        tr_params["net_int_start"] = int_s
                        tr_params["net_int_end"] = int_e
                        tr_dim_src = (
                            f"SELECT {tr_wrap_cols} FROM ("
                            f"SELECT {tr_minute_sel} "
                            "FROM network_minute_dimensions "
                            "PREWHERE service_id={service_id:String} "
                            "AND bucket_start >= {net_int_start:DateTime64(3)} AND bucket_start < {net_int_end:DateTime64(3)} "
                            "AND dimension IN ('summary', 'proto') "
                            f"WHERE {net_fence} "
                            "GROUP BY dimension, proto_clean)"
                        )
                    if tr_edges and start is not None and end is not None:
                        raw_time_pred = _network_v2_raw_pred(tr_edges, tr_params)
                        raw_fact_fence = visible_publication_fence_sql(
                            "request", client=service.client, service_id=service.service_id, table=table
                        )
                        tr_raw_src = (
                            "SELECT dimension, proto_clean, total_reqs, total_bytes, "
                            f"{_sk_slot_keys_to_f64_keys_expr('rtt_m.1')} AS rtt_v, rtt_m.2 AS rtt_w, "
                            "non_tq, unver, rt_pos, tcp_n, pl_sum, pl_cnt, dr_sum, dr_cnt FROM ("
                            "SELECT tupleElement(_dp, 1) AS dimension, tupleElement(_dp, 2) AS proto_clean, "
                            "sum(_sample_weight) AS total_reqs, sum(bytes_v) AS total_bytes, "
                            "sumMapIf([rtt_s], [_sample_weight], tupleElement(_dp, 1) = 'summary' AND rtt_ok) AS rtt_m, "
                            "sum(non_tq_v) AS non_tq, sum(unver_v) AS unver, sum(rt_pos_v) AS rt_pos, sum(tcp_v) AS tcp_n, "
                            "sum(pl_v) AS pl_sum, sum(pl_c) AS pl_cnt, sum(dr_v) AS dr_sum, sum(dr_c) AS dr_cnt "
                            "FROM ("
                            f"SELECT _sample_weight, bytes_v, rtt_ok, {_sk_slot_expr('rtt_val')} AS rtt_s, "
                            "non_tq_v, unver_v, rt_pos_v, tcp_v, pl_v, pl_c, dr_v, dr_c, _dps FROM ("
                            f"WITH {_sample_weight_expr(table)} AS _sample_weight, "
                            f"ifNull({rtt_expr} > 0 AND isFinite({rtt_expr}), 0) AS rtt_ok, "
                            f"toFloat64(if(rtt_ok, ifNull({rtt_expr}, 0.0), 0.0)) AS rtt_val "
                            "SELECT _sample_weight, "
                            f"toFloat64(greatest(0, {resp_bytes_i64})) * _sample_weight AS bytes_v, "
                            "rtt_ok, rtt_val, "
                            "if(custom_fields['transport'] NOT IN ('tcp', 'quic'), _sample_weight, toFloat64(0)) AS non_tq_v, "
                            f"if({tcp} AND bitAnd(capture_v1, {capture_mask('retrans_verified')}) = 0, _sample_weight, toFloat64(0)) AS unver_v, "
                            f"if({tcp} AND {retrans_pos}, _sample_weight, toFloat64(0)) AS rt_pos_v, "
                            f"if({tcp}, _sample_weight, toFloat64(0)) AS tcp_v, "
                            f"ifNull({ploss_expr}, 0.0) * _sample_weight AS pl_v, "
                            f"if({ploss_expr} IS NOT NULL, _sample_weight, toFloat64(0)) AS pl_c, "
                            f"ifNull({del_rate_expr}, 0.0) * _sample_weight AS dr_v, "
                            f"if({del_rate_expr} IS NOT NULL, _sample_weight, toFloat64(0)) AS dr_c, "
                            f"[tuple('summary', ''), tuple('proto', {proto_clean_expr})] AS _dps "
                            f"FROM {table} "
                            f"PREWHERE service_id={{service_id:String}} AND {raw_time_pred} AND {raw_fact_fence}"
                            ")) ARRAY JOIN _dps AS _dp "
                            "GROUP BY dimension, proto_clean)"
                        )
                        tr_union = f"{tr_dim_src} UNION ALL {tr_raw_src}"
                        tr_cte = f"WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
                    else:
                        tr_union = tr_dim_src
                        tr_cte = ""
                    tr_v2_sql = (
                        f"/* hs_network:transport_v2 */ {tr_cte}"
                        "SELECT dimension, proto_clean, total_reqs, total_bytes, "
                        f"if(dimension = 'summary', {_weighted_sketch_merge_q_sql('rtt_m', (0.50, 0.90, 0.95, 0.99))}, CAST([], 'Array(Float64)')) AS rtt_quants, "
                        "avg_retrans, avg_ploss_pct, avg_del_rate_mbps "
                        "FROM ("
                        "SELECT dimension, proto_clean, "
                        "sum(total_reqs) AS total_reqs, "
                        "sum(total_bytes) AS total_bytes, "
                        "sumMapIf(rtt_v, rtt_w, dimension = 'summary') AS rtt_m, "
                        "if(sum(non_tq) = 0 AND sum(unver) = 0, "
                        "sum(rt_pos) * 100.0 / nullIf(sum(tcp_n), 0), NULL) AS avg_retrans, "
                        "sum(pl_sum) / nullIf(sum(pl_cnt), 0) * 100.0 AS avg_ploss_pct, "
                        "sum(dr_sum) / nullIf(sum(dr_cnt), 0) * 8.0 / 1e6 AS avg_del_rate_mbps "
                        f"FROM ({tr_union}) GROUP BY dimension, proto_clean)"
                    )
                else:
                    sum_rtt_sql = _weighted_sketch_map_sql("tcp_rtt", cond="dimension = 'summary'", v3_only=tr_v3_only)
                    tr_v2_sql = (
                        "/* hs_network:transport_v2 */ "
                        "SELECT dimension, proto_clean, total_reqs, total_bytes, "
                        f"if(dimension = 'summary', {_weighted_sketch_merge_q_sql('rtt_m', (0.50, 0.90, 0.95, 0.99))}, CAST([], 'Array(Float64)')) AS rtt_quants, "
                        "avg_retrans, avg_ploss_pct, avg_del_rate_mbps "
                        "FROM ("
                        "SELECT dimension, value AS proto_clean, "
                        f"sum({_net_col('requests')}) AS total_reqs, "
                        f"sum({_net_col('bytes')}) AS total_bytes, "
                        f"{sum_rtt_sql} AS rtt_m, "
                        f"if(sum({_net_col('non_tq_count')}) = 0 AND sum({_net_col('retrans_unverified_count')}) = 0, "
                        f"sum({_net_col('retrans_pos_count')}) * 100.0 / nullIf(sum({_net_col('tcp_count')}), 0), NULL) AS avg_retrans, "
                        f"sum({_net_col('ploss_sum', is_float=True)}) / nullIf(sum({_net_col('ploss_count')}), 0) * 100.0 AS avg_ploss_pct, "
                        f"sum({_net_col('delivery_rate_sum', is_float=True)}) / nullIf(sum({_net_col('delivery_rate_count')}), 0) * 8.0 / 1e6 AS avg_del_rate_mbps "
                        "FROM network_minute_dimensions "
                        "PREWHERE service_id={service_id:String} "
                        "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
                        "AND dimension IN ('summary', 'proto') "
                        f"WHERE {net_fence} "
                        "GROUP BY dimension, proto_clean)"
                    )

                pt_rows: list[dict[str, Any]] | None = None
                if pop_transport_v2_fn is not None and not tr_pure_hourly:
                    pt_rows = pop_transport_v2_fn(tr_hourly_plan, trace, "summary")
                if pt_rows is not None:
                    r, p_rows = _shape_transport_v2_rows(
                        pt_rows, req_col="requests", bytes_col="bandwidth_bytes", proto_col="value"
                    )
                else:

                    def _run_tr_v2() -> Any:
                        with _v2_fanout_sem:
                            return service.client.execute(tr_v2_sql, tr_params)

                    tr_rows = trace.run(
                        "summary",
                        _run_tr_v2,
                        source="mixed" if tr_edges else "projection",
                    )
                    r, p_rows = _shape_transport_v2_rows(tr_rows)
            elif is_real_ch:
                scale_factor = _hs_effective_network_stride(service.client, service.service_id, start, end)
                hash_clause = _network_time_sample_clause(scale_factor, start=start, end=end)
                if not hash_clause:
                    scale_factor = 1
                pop_fact_cache_key = (
                    _pop_fact_key(service, start, end, filters, table=table) if not filter_sql else None
                )
                want_pop_fact = not filter_sql and (
                    pop_fact_sink is not None
                    or (pop_fact_cache_key is not None and _pop_fact_cache.get(pop_fact_cache_key) is None)
                )
                proto_rollup_result: tuple[list[dict[str, Any]], int] | None = None
                if not filter_sql and start is not None and end is not None:
                    from backend.high_scale.aggregate_query import _is_partial_minute_window

                    cached_win_rows = _cached_window_rows(service.client, service.service_id, start, end)
                    if (
                        cached_win_rows is not None
                        and cached_win_rows > 0
                        and not _is_partial_minute_window(start, end)
                        and (scale_factor > 1 or not want_pop_fact)
                    ):
                        proto_rollup_result = trace.run(
                            "protocols",
                            lambda: _fetch_proto_rollup(service.client, service.service_id, start, end),
                            source="projection",
                        )
                proto_rollup_rows, proto_window_rows = (
                    proto_rollup_result if proto_rollup_result is not None else (None, None)
                )
                use_proto_rollup = proto_rollup_rows is not None
                # Group low-cardinality dimensions first so cache-state regexes and sumMap array allocations run on hundreds of groups instead of every row.
                proto_clean_outer = _proto_clean_sql("proto")
                retrans_outer = (
                    "if(sum(non_tq) = 0 AND sum(unver) = 0, sum(rt_pos) * 100.0 / nullIf(sum(tcp_n), 0), NULL)"
                )
                if use_proto_rollup and not want_pop_fact:
                    combined_sql = (
                        f"WITH {rtt_expr} AS _rtt, {ploss_expr} AS _pl, "
                        f"{del_rate_expr} AS _dr "
                        "SELECT count() AS total_reqs, "
                        f"sum({resp_bytes_i64}) AS total_bytes, "
                        "quantilesTDigest(0.50, 0.90, 0.95, 0.99)(_rtt) AS rtt_quants, "
                        f"{retrans_expr} AS avg_retrans, "
                        "sum(_pl) / nullIf(count(_pl), 0) * 100.0 AS avg_ploss_pct, "
                        "sum(_dr) / nullIf(count(_dr), 0) * 8.0 / 1e6 AS avg_del_rate_mbps "
                        f"FROM {table} PREWHERE {base_where}{hash_clause}"
                    )
                else:
                    if want_pop_fact:
                        pop_hit_num, pop_hit_den = ch_ratio_predicates("hit_ratio", "cache")
                        pop_select = (
                            ", sumMap(if(pop != '', [pop], []), if(pop != '', [reqs], [])) AS pop_reqs_map, "
                            f"sumMap(if(pop != '' AND {pop_hit_num}, [pop], []), if(pop != '' AND {pop_hit_num}, [reqs], [])) AS pop_hits_map, "
                            f"sumMap(if(pop != '' AND {pop_hit_den}, [pop], []), if(pop != '' AND {pop_hit_den}, [reqs], [])) AS pop_cacheable_map, "
                            "sumMap(if(pop != '', [pop], []), if(pop != '', [bytes], [])) AS pop_bytes_map"
                        )
                        if use_proto_rollup:
                            inner_dims = "custom_fields['pop'] AS pop, custom_fields['cache'] AS cache"
                            inner_group = "pop, cache"
                        else:
                            inner_dims = (
                                "custom_fields['pop'] AS pop, custom_fields['cache'] AS cache, "
                                "custom_fields['proto'] AS proto"
                            )
                            inner_group = "pop, cache, proto"
                    else:
                        pop_select = ""
                        inner_dims = "custom_fields['proto'] AS proto"
                        inner_group = "proto"
                    proto_select = "" if use_proto_rollup else f", sumMap([{proto_clean_outer}], [reqs]) AS proto_map"
                    combined_sql = (
                        "SELECT sum(reqs) AS total_reqs, sum(bytes) AS total_bytes, "
                        "quantilesTDigestMerge(0.50, 0.90, 0.95, 0.99)(rtt_st) AS rtt_quants, "
                        f"{retrans_outer} AS avg_retrans, "
                        "sum(pl_sum) / nullIf(sum(pl_cnt), 0) * 100.0 AS avg_ploss_pct, "
                        "sum(dr_sum) / nullIf(sum(dr_cnt), 0) * 8.0 / 1e6 AS avg_del_rate_mbps"
                        f"{proto_select}{pop_select} "
                        "FROM ("
                        f"WITH {rtt_expr} AS _rtt, {ploss_expr} AS _pl, "
                        f"{del_rate_expr} AS _dr "
                        f"SELECT {inner_dims}, count() AS reqs, "
                        f"sum({resp_bytes_i64}) AS bytes, "
                        "quantilesTDigestState(0.50, 0.90, 0.95, 0.99)(_rtt) AS rtt_st, "
                        "countIf(custom_fields['transport'] NOT IN ('tcp', 'quic')) AS non_tq, "
                        f"countIf({tcp} AND bitAnd(capture_v1, {capture_mask('retrans_verified')}) = 0) AS unver, "
                        f"countIf({tcp} AND {retrans_pos}) AS rt_pos, "
                        f"countIf({tcp}) AS tcp_n, "
                        "sum(_pl) AS pl_sum, count(_pl) AS pl_cnt, "
                        "sum(_dr) AS dr_sum, count(_dr) AS dr_cnt "
                        f"FROM {table} PREWHERE {base_where}{hash_clause} "
                        f"GROUP BY {inner_group}"
                        ")"
                    )
                rows = trace.run("summary", lambda: service.client.execute(combined_sql, params), source="fact")
                if scale_factor > 1 and hash_clause and (not rows or int(rows[0].get("total_reqs") or 0) == 0):
                    active_clause = (
                        active_minutes_fn()
                        if active_minutes_fn is not None
                        else _hs_active_minute_pk_clause(service.client, service.service_id, start, end)
                    )
                    if active_clause:
                        scale_factor = 1
                        rows = trace.run(
                            "summary_fallback",
                            lambda: service.client.execute(
                                combined_sql.replace(hash_clause, active_clause),
                                params,
                            ),
                            source="fact",
                        )
                    if not rows or int(rows[0].get("total_reqs") or 0) == 0:
                        scale_factor = 1
                        rows = trace.run(
                            "summary_fallback",
                            lambda: service.client.execute(combined_sql.replace(hash_clause, ""), params),
                            source="fact",
                        )
                r_raw: Mapping[str, Any] = rows[0] if rows else {}
                if want_pop_fact:
                    reqs_d = {str(k): int(v) for k, v in _unpack_sum_map(r_raw.get("pop_reqs_map")) if k}
                    hits_d = {str(k): int(v) for k, v in _unpack_sum_map(r_raw.get("pop_hits_map")) if k}
                    cacheable_d = {str(k): int(v) for k, v in _unpack_sum_map(r_raw.get("pop_cacheable_map")) if k}
                    bytes_d = {str(k): int(v) for k, v in _unpack_sum_map(r_raw.get("pop_bytes_map")) if k}
                    pop_fact_rows: list[dict[str, Any]] = [
                        {
                            "pop": pop_code,
                            "requests": req_cnt,
                            "cache_hits": hits_d.get(pop_code, 0),
                            "cache_cacheable": cacheable_d.get(pop_code, 0),
                            "bandwidth_bytes": bytes_d.get(pop_code, 0),
                        }
                        for pop_code, req_cnt in sorted(reqs_d.items(), key=lambda kv: kv[1], reverse=True)
                    ]
                    pop_fact_val = (pop_fact_rows, scale_factor)
                    if pop_fact_cache_key is not None and pop_fact_rows:
                        _pop_fact_cache[pop_fact_cache_key] = pop_fact_val
                    _finish_pop_fact(pop_fact_val)
                quants = r_raw.get("rtt_quants")
                q_vals = (
                    [float(x) / 1000.0 if x is not None else None for x in quants]
                    if isinstance(quants, (list, tuple)) and len(quants) == 4
                    else [None, None, None, None]
                )
                raw_total_reqs = int(r_raw.get("total_reqs") or 0)
                r = {
                    **r_raw,
                    "total_reqs": raw_total_reqs * scale_factor,
                    "total_bytes": int(r_raw.get("total_bytes") or 0) * scale_factor,
                    "rtt_p50": q_vals[0],
                    "rtt_p90": q_vals[1],
                    "rtt_p95": q_vals[2],
                    "rtt_p99": q_vals[3],
                }
                if use_proto_rollup and proto_rollup_rows is not None:
                    if scale_factor == 1 and proto_window_rows is not None and raw_total_reqs != proto_window_rows:
                        proto_fb_sql = (
                            f"SELECT {proto_clean_expr} AS proto_clean, count() AS reqs "
                            f"FROM {table} PREWHERE {base_where} "
                            "GROUP BY proto_clean ORDER BY reqs DESC"
                        )
                        p_rows = trace.run(
                            "protocols_fallback",
                            lambda: service.client.execute(proto_fb_sql, params),
                            source="fact",
                        )
                    else:
                        p_rows = proto_rollup_rows
                else:
                    p_pairs = _unpack_sum_map(r_raw.get("proto_map"))
                    p_rows = [
                        {"proto_clean": str(k), "reqs": int(v) * scale_factor}
                        for k, v in sorted(p_pairs, key=lambda kv: int(kv[1]), reverse=True)
                    ]
            else:
                sql = _ch_fact_query(
                    f"count() AS total_reqs, sum({resp_bytes_i64}) AS total_bytes, "
                    f"quantile(0.50)({rtt_expr}) / 1000.0 AS rtt_p50, quantile(0.90)({rtt_expr}) / 1000.0 AS rtt_p90, "
                    f"quantile(0.95)({rtt_expr}) / 1000.0 AS rtt_p95, quantile(0.99)({rtt_expr}) / 1000.0 AS rtt_p99, "
                    f"{retrans_expr} AS avg_retrans, avg({ploss_expr}) * 100.0 AS avg_ploss_pct, "
                    f"avg({del_rate_expr}) * 8.0 / 1e6 AS avg_del_rate_mbps",
                    base_where,
                    table=table,
                )
                proto_sql = _ch_fact_query(
                    f"{proto_clean_expr} AS proto_clean, count() AS reqs",
                    base_where,
                    group_by="proto_clean",
                    order_by="reqs DESC",
                    table=table,
                )
                q_res = trace.run_parallel(
                    [
                        ("summary", lambda: service.client.execute(sql, params)),
                        ("protocols", lambda: service.client.execute(proto_sql, params)),
                    ],
                    source="fact",
                    max_workers=2,
                    thread_name_prefix="hs-net-transport",
                )
                rows, p_rows = q_res["summary"], q_res["protocols"]
                r = rows[0] if rows else {}
            total_requests = int(r.get("total_reqs") or 0)
            _transport_vals: dict[str, Any] = {attr: _flt(r.get(col), nd) for attr, col, nd in _TRANSPORT_ROUND_SPECS}
            payload = {
                **_network_approximation(scale_factor, approximate_quantiles=is_real_ch),
                "section_timings": [SectionTimingEntry.model_validate(t) for t in trace.timings()],
                **_transport_vals,
                "bandwidth_bytes": int(r.get("total_bytes") or 0),
                "total_requests": total_requests,
                "protocol_distribution": [
                    TransportProtocolShare(**item)
                    for item in shape_protocol_distribution(
                        ((pr.get("proto_clean", "Other"), pr.get("reqs", 0)) for pr in p_rows),
                        total_requests=total_requests,
                    )
                ],
            }
            if memo_key is not None:
                _network_memo.put(memo_key, dict(payload))
            return payload

        if memo_key is not None:
            computed = _network_memo.coalesce(f"hs_transport_metrics:{memo_key}", _compute_transport)
            return TransportMetrics(**_with_transport_settings(service.service_id, computed))
        return TransportMetrics(
            **cache_result({}, state="bypass", prewarmer=False),
            **_with_transport_settings(service.service_id, _compute_transport()),
        )
    finally:
        _finish_pop_fact(None)


def network_bundle(
    service: HighScaleService, req: NetworkBundleRequest, start_time: str | None, end_time: str | None
) -> NetworkBundleResponse:
    sections = set(req.sections) if req.sections else None
    is_real_ch = is_real_clickhouse_client(service.client)
    memo_key: str | None = None
    bundle_start: datetime | None = None
    bundle_end: datetime | None = None
    if is_real_ch and start_time is not None and end_time is not None:
        from backend import config as svcconfig

        bundle_start, bundle_end = parse_time_window(start_time, end_time, utc=True)
        start, end = bundle_start, bundle_end
        try:
            _svc_cfg = svcconfig.load_config(service.service_id) or {}
        except Exception:
            _svc_cfg = {}
        memo_key = service_digest_key(
            service.service_id,
            {
                "ep": "hs_network_bundle",
                "cid": client_cache_token(service.client),
                "s": normalize_cache_bound(start),
                "e": normalize_cache_bound(end),
                "f": serialize_filters_for_key(getattr(req, "filters", None) or {}),
                "bs": int(getattr(req, "bucket_seconds", 300) or 300),
                "tn": int(getattr(req, "top_n", 30) or 30),
                "ma": str(getattr(req, "map_asn", "all") or "all"),
                "rc": str(getattr(req, "region_country", "US") or "US"),
                "sec": sorted(sections) if sections is not None else None,
                "m": str(getattr(req, "metric", "health_score") or "health_score"),
                "af": sorted(svcconfig.active_log_field_ids(_svc_cfg)),
                "eo": svcconfig.is_edge_only(_svc_cfg),
                "rt": request_facts_read_table(),
            },
        )
        if (hit := _fast_model_hit(memo_key)) is not None:
            return hit

    def _compute_bundle() -> NetworkBundleResponse:
        if memo_key is not None and (inner_hit := _fast_model_hit(memo_key)) is not None:
            return inner_hit
        q_req = NetworkQualityRequest(
            region_country=req.region_country, filters=req.filters, start_time=start_time, end_time=end_time
        )
        want_health = (
            sections is None or "health" in sections or bool(sections & (_CORE_SECTIONS | {"shielding_analysis"}))
        )
        want_quality = sections is None or "quality" in sections
        want_pop = sections is None or "pop_health" in sections
        want_transport = sections is None or "transport" in sections
        share_pop_rollup = is_real_ch and want_quality and want_pop and not getattr(req, "filters", None)
        bundle_unfiltered = is_real_ch and not getattr(req, "filters", None)
        eff_start, eff_end = (
            (bundle_start, bundle_end)
            if (bundle_start is not None and bundle_end is not None)
            else parse_time_window(start_time, end_time, utc=True)
        )
        q_memo_key: str | None = None
        if is_real_ch and want_quality and bundle_start is not None and bundle_end is not None:
            q_memo_key = service_digest_key(
                service.service_id,
                {
                    "ep": "hs_network_quality",
                    "cid": client_cache_token(service.client),
                    "s": normalize_cache_bound(bundle_start),
                    "e": normalize_cache_bound(bundle_end),
                    "f": serialize_filters_for_key(getattr(req, "filters", None) or {}),
                    "rc": str(getattr(q_req, "region_country", "US") or "US"),
                    "rt": request_facts_read_table(),
                },
            )
        prefetch_v2_plan = bundle_unfiltered and eff_start is not None and eff_end is not None
        prefetch_scatter = (
            prefetch_v2_plan
            and want_quality
            and bundle_start is not None
            and bundle_end is not None
            and (q_memo_key is None or _network_memo.get_with_telemetry(q_memo_key) is None)
        )
        scatter_trace: HighScaleSections | None = (
            HighScaleSections(service.service_id, "network.quality") if prefetch_scatter else None
        )
        scatter_fut: Future[list[dict[str, Any]]] | None = None
        pool_workers = 5 if prefetch_scatter else 4
        with ThreadPoolExecutor(max_workers=pool_workers, thread_name_prefix="hs-net-bundle") as pool:
            if prefetch_v2_plan:
                v2_plan_fut = pool.submit(
                    contextvars.copy_context().run,
                    _resolve_network_v2_plan,
                    service.client,
                    service.service_id,
                    eff_start,
                    eff_end,
                )
                if scatter_trace is not None:
                    q_table = request_facts_read_table()
                    scatter_fut = scatter_trace.submit(
                        pool,
                        "scatter",
                        lambda: _run_network_quality_scatter(
                            service, bundle_start, bundle_end, req.filters, table=q_table
                        ),
                        source="fact",
                    )
                bundle_v2_plan = v2_plan_fut.result()
            else:
                bundle_v2_plan = _NetworkV2Plan("unavailable")
            bundle_can_stitch = bundle_v2_plan.can_stitch_v2
            pop_rollup_fut: Future[dict[str, tuple[int, int, Any, Any]] | None] | None = (
                Future()
                if (share_pop_rollup and not bundle_can_stitch and bundle_v2_plan.status != "incomplete")
                else None
            )
            pop_fact_fut: Future[tuple[list[dict[str, Any]], int] | None] | None = (
                Future()
                if (
                    share_pop_rollup
                    and want_transport
                    and not bundle_can_stitch
                    and bundle_v2_plan.status != "incomplete"
                )
                else None
            )
            top_asn_fut: Future[list[int] | None] | None = (
                Future()
                if (is_real_ch and want_quality and want_health and not getattr(req, "filters", None))
                else None
            )
            active_minutes_lock = threading.Lock()
            active_minutes_slot: list[Future[str]] = []

            def _shared_active_minutes() -> str:
                with active_minutes_lock:
                    if active_minutes_slot:
                        fut = active_minutes_slot[0]
                        owner = False
                    else:
                        fut = Future()
                        active_minutes_slot.append(fut)
                        owner = True
                if not owner:
                    return fut.result()
                try:
                    res = _hs_active_minute_pk_clause(service.client, service.service_id, bundle_start, bundle_end)
                except Exception as exc:
                    fut.set_exception(exc)
                    raise
                fut.set_result(res)
                return res

            window_rows_lock = threading.Lock()
            window_rows_slot: list[Future[float | None]] = []

            def _shared_window_rows() -> float | None:
                if eff_start is None or eff_end is None:
                    return None
                with window_rows_lock:
                    if window_rows_slot:
                        fut = window_rows_slot[0]
                        owner = False
                    else:
                        fut = Future()
                        window_rows_slot.append(fut)
                        owner = True
                if not owner:
                    return fut.result()
                try:
                    res = _hs_window_rows_from_aggregates(service.client, service.service_id, eff_start, eff_end)
                except Exception as exc:
                    fut.set_exception(exc)
                    raise
                fut.set_result(res)
                return res

            hourly_plan_lock = threading.Lock()
            hourly_plan_slots: dict[tuple[tuple[datetime, datetime], ...], Future[_NetworkHourlyPlan | None]] = {}

            def _shared_hourly_plan(gap_spans: tuple[tuple[datetime, datetime], ...] = ()) -> _NetworkHourlyPlan | None:
                key = tuple(gap_spans)
                with hourly_plan_lock:
                    existing = hourly_plan_slots.get(key)
                    if existing is not None:
                        fut = existing
                        owner = False
                    else:
                        fut = Future()
                        hourly_plan_slots[key] = fut
                        owner = True
                if not owner:
                    return fut.result()
                try:
                    res = _resolve_network_hourly_plan(service.client, service.service_id, eff_start, eff_end, key)
                except Exception as exc:
                    fut.set_exception(exc)
                    raise
                fut.set_result(res)
                return res

            shared_active_fn: Callable[[], str] | None = (
                _shared_active_minutes if (is_real_ch and want_quality and want_transport) else None
            )
            shared_v2_plan: _NetworkV2Plan = bundle_v2_plan if bundle_unfiltered else _NET_UNSET
            shared_hourly_fn: Callable[[tuple[tuple[datetime, datetime], ...]], _NetworkHourlyPlan | None] | None = (
                _shared_hourly_plan if (bundle_unfiltered and eff_start is not None and eff_end is not None) else None
            )
            shared_window_rows_fn: Callable[[], float | None] | None = (
                _shared_window_rows if (bundle_unfiltered and eff_start is not None and eff_end is not None) else None
            )
            pt_table = request_facts_read_table()
            pt_both_cold = True
            if bundle_start is not None and bundle_end is not None:
                pt_pop_key = _pop_health_memo_key(service, bundle_start, bundle_end, req.filters, pt_table)
                pt_tr_key = _transport_memo_key(service, bundle_start, bundle_end, req.filters, pt_table)
                pt_both_cold = (
                    _network_memo.get_with_telemetry(pt_pop_key) is None
                    and _network_memo.get_with_telemetry(pt_tr_key) is None
                )
            fuse_pop_transport = (
                bundle_unfiltered
                and want_pop
                and want_transport
                and bundle_v2_plan.status == "v2"
                and not bundle_v2_plan.gap_spans
                and eff_start is not None
                and eff_end is not None
                and pt_both_cold
            )
            pt_lock = threading.Lock()
            pt_slot: list[Future[tuple[list[dict[str, Any]] | None, Literal["projection", "mixed"]]]] = []

            def _shared_pop_transport_v2(
                hourly_plan: _NetworkHourlyPlan | None,
                caller_trace: HighScaleSections,
                section_name: str,
            ) -> list[dict[str, Any]] | None:
                if (
                    eff_start is None
                    or eff_end is None
                    or (hourly_plan is not None and not bundle_v2_plan.edges and not hourly_plan.minute_spans)
                ):
                    return None
                with pt_lock:
                    if pt_slot:
                        fut = pt_slot[0]
                        owner = False
                    else:
                        fut = Future()
                        pt_slot.append(fut)
                        owner = True
                if not owner:
                    rows, src = fut.result()
                    if rows is not None:
                        caller_trace.run(section_name, lambda: None, source=src)
                    return rows
                built = _build_pop_transport_v2_sql(
                    client=service.client,
                    service_id=service.service_id,
                    table=pt_table,
                    start=eff_start,
                    end=eff_end,
                    v2_plan=bundle_v2_plan,
                    hourly_plan=hourly_plan,
                )
                if built is None:
                    fut.set_result((None, "projection"))
                    return None
                pt_sql, pt_params, pt_src = built
                try:

                    def _exec_pt() -> list[dict[str, Any]]:
                        with _v2_fanout_sem:
                            return service.client.execute(pt_sql, pt_params)

                    rows = caller_trace.run(section_name, _exec_pt, source=pt_src)
                except Exception as exc:
                    fut.set_exception(exc)
                    raise
                fut.set_result((rows, pt_src))
                return rows

            shared_pop_transport_v2_fn: _PopTransportV2Fn | None = (
                _shared_pop_transport_v2 if fuse_pop_transport else None
            )
            bundle_specs: tuple[tuple[str, bool, Callable[[], Any]], ...] = (
                (
                    "health",
                    want_health,
                    lambda: network_health(
                        service,
                        req,
                        start_time,
                        end_time,
                        top_asn_fut=top_asn_fut,
                        v2_plan=shared_v2_plan,
                        hourly_plan_fn=shared_hourly_fn,
                        window_rows_fn=shared_window_rows_fn,
                    ),
                ),
                (
                    "quality",
                    want_quality,
                    lambda: network_quality(
                        service,
                        q_req,
                        start_time,
                        end_time,
                        pop_rollup_sink=pop_rollup_fut,
                        top_asn_sink=top_asn_fut,
                        active_minutes_fn=shared_active_fn,
                        v2_plan=shared_v2_plan,
                        hourly_plan_fn=shared_hourly_fn,
                        window_rows_fn=shared_window_rows_fn,
                        scatter_fut=scatter_fut,
                        scatter_trace=scatter_trace,
                    ),
                ),
                (
                    "pop",
                    want_pop,
                    lambda: get_pop_health(
                        service,
                        _range_value(start_time),
                        _range_value(end_time),
                        filters=req.filters,
                        pop_rollup_fut=pop_rollup_fut,
                        pop_fact_fut=pop_fact_fut,
                        v2_plan=shared_v2_plan,
                        hourly_plan_fn=shared_hourly_fn,
                        pop_transport_v2_fn=shared_pop_transport_v2_fn,
                    ),
                ),
                (
                    "transport",
                    want_transport,
                    lambda: get_transport_metrics(
                        service,
                        start_time,
                        end_time,
                        req.filters,
                        pop_fact_sink=pop_fact_fut,
                        active_minutes_fn=shared_active_fn,
                        v2_plan=shared_v2_plan,
                        hourly_plan_fn=shared_hourly_fn,
                        pop_transport_v2_fn=shared_pop_transport_v2_fn,
                    ),
                ),
            )
            futs = [(k, pool.submit(contextvars.copy_context().run, fn)) for k, want, fn in bundle_specs if want]
            res = {k: fut.result() for k, fut in futs}
        health_resp, quality_resp, pop_response, transport_resp = (
            res.get("health"),
            res.get("quality"),
            res.get("pop"),
            res.get("transport"),
        )
        combined_timings = [
            t
            for r in (health_resp, quality_resp, pop_response, transport_resp)
            if r is not None
            for t in (getattr(r, "section_timings", None) or [])
        ]
        approx_notes = [
            str(getattr(r, "approx_note"))
            for r in (pop_response, health_resp, quality_resp, transport_resp)
            if r is not None and getattr(r, "approx", False) and getattr(r, "approx_note", None)
        ]
        is_approx = any(
            getattr(r, "approx", False) is True
            for r in (pop_response, health_resp, quality_resp, transport_resp)
            if r is not None
        )
        payload: dict[str, Any] = {
            "available": True,
            "section_timings": combined_timings,
            "component_observations": {"pop_health": pop_response} if pop_response is not None else None,
            "health": health_resp,
            "quality": quality_resp,
            "pop_health": pop_response.data if pop_response is not None else None,
            "transport": transport_resp,
            **({"approx": True, "approx_note": " ".join(dict.fromkeys(approx_notes)) or None} if is_approx else {}),
        }
        if memo_key is not None:
            _network_memo.put(memo_key, dict(payload))
            bundle_resp = NetworkBundleResponse.with_telemetry(**_network_memo.result(payload, state="miss"))
            _network_model_cache[memo_key] = bundle_resp
            dumped = bundle_resp.model_dump(mode="json", by_alias=True)
            _network_json_cache[memo_key] = dumped
            object.__setattr__(bundle_resp, "_cached_json_dict", dumped)
            return bundle_resp
        return NetworkBundleResponse.with_telemetry(
            **cache_result({}, state="bypass", prewarmer=False),
            **payload,
        )

    if memo_key is not None:
        resp, is_leader = coalesce(f"hs_net_bundle:{memo_key}", _compute_bundle)
        if not is_leader and (follower_hit := _fast_model_hit(memo_key)) is not None:
            return follower_hit
        return resp
    return _compute_bundle()


@dataclass(frozen=True)
class NetworkProjection:
    dimension_rows: tuple[dict[str, Any], ...]


_U64_MAX = (1 << 64) - 1
_I128_MIN = -(1 << 127)
_I128_UPPER = 1 << 127
_RETRANS_VERIFIED_MASK = capture_mask("retrans_verified")


@dataclass
class _NetworkAccumulator:
    requests: int = 0
    w_requests: float = 0.0
    errors: int = 0
    w_errors: float = 0.0
    tcp_rtts: list[float] = _dc_field(default_factory=list)
    tcp_rtt_weights: list[float] = _dc_field(default_factory=list)
    w_tcp_rtt_count: float = 0.0
    w_tcp_rtt_sum: float = 0.0
    ttfbs: list[float] = _dc_field(default_factory=list)
    ttfb_weights: list[float] = _dc_field(default_factory=list)
    w_ttfb_count: float = 0.0
    ploss_sum: float = 0.0
    w_ploss_sum: float = 0.0
    ploss_count: int = 0
    w_ploss_count: float = 0.0
    bytes: int = 0
    w_bytes: float = 0.0
    cache_hits: int = 0
    w_cache_hits: float = 0.0
    cache_cacheable: int = 0
    w_cache_cacheable: float = 0.0
    delivery_rate_sum: float = 0.0
    w_delivery_rate_sum: float = 0.0
    delivery_rate_count: int = 0
    w_delivery_rate_count: float = 0.0
    non_tq_count: int = 0
    w_non_tq_count: float = 0.0
    retrans_pos_count: int = 0
    w_retrans_pos_count: float = 0.0
    retrans_unverified_count: int = 0
    w_retrans_unverified_count: float = 0.0
    tcp_count: int = 0
    w_tcp_count: float = 0.0
    lat: float | None = None
    lon: float | None = None
    rtt_mins: list[float] = _dc_field(default_factory=list)
    rtt_min_weights: list[float] = _dc_field(default_factory=list)
    rtt_congs: list[float] = _dc_field(default_factory=list)
    rtt_cong_weights: list[float] = _dc_field(default_factory=list)
    rtt_vars: list[float] = _dc_field(default_factory=list)
    rtt_var_weights: list[float] = _dc_field(default_factory=list)
    throughputs: list[float] = _dc_field(default_factory=list)
    throughput_weights: list[float] = _dc_field(default_factory=list)


_UNSET: Any = object()


def _clean_network_proto(raw: str) -> str:
    if raw in ("3.0", "3"):
        return "HTTP/3"
    if raw in ("2.0", "2"):
        return "HTTP/2"
    if raw == "1.1":
        return "HTTP/1.1"
    if raw == "1.0":
        return "HTTP/1.0"
    return raw or "Other"


def _metro_text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, float):
        return str(value) if math.isfinite(value) else ""
    if isinstance(value, (str, bool, int)):
        return str(value)
    return ""


def _accumulate_network_row(
    dimensions: dict[tuple[datetime, str, str, str], _NetworkAccumulator],
    row: Mapping[str, Any],
    bucket: datetime,
    *,
    ttfb: Any = _UNSET,
    asn_text: Any = _UNSET,
    pop: Any = _UNSET,
    cache_outcome: Any = _UNSET,
    elapsed: Any = _UNSET,
) -> None:
    w = 1.0 / canonical_sample_prob(row.get("sample_prob"))
    status = _finite_int(row.get("status"))
    is_error = status is not None and _I128_MIN <= status < _I128_UPPER and status >= 500
    tcp_rtt = _finite_float(row.get("tcp_rtt"))
    ttfb_val = _finite_float(row.get("ttfb")) if ttfb is _UNSET else ttfb
    ploss = _finite_float(row.get("ploss"))
    c_speed = _text(row.get("c_speed"))
    resp_bytes_raw = _finite_int(row.get("resp_bytes"))
    resp_bytes = min(resp_bytes_raw, _U64_MAX) if resp_bytes_raw is not None and 0 < resp_bytes_raw < _I128_UPPER else 0
    outcome = _classify_cache_state(_text(row.get("cache"))).outcome if cache_outcome is _UNSET else cache_outcome
    is_hit = outcome == "hit"
    is_cacheable = is_hit or outcome == "miss"
    delivery_rate = _finite_float(row.get("delivery_rate"))
    transport = _text(row.get("transport"))
    is_tcp = transport == "tcp"
    is_non_tq = transport != "tcp" and transport != "quic"
    retrans_val = _finite_float(row.get("retrans")) if is_tcp else None
    retrans_pos = is_tcp and retrans_val is not None and retrans_val > 0.0
    retrans_unverified = is_tcp and (captured_sources(row, verify_retrans=True) & _RETRANS_VERIFIED_MASK) == 0
    rtt_min = _finite_float(row.get("rtt_min"))
    rtt_var = _finite_float(row.get("rtt_var"))
    lat_val = _finite_float(row.get("lat"))
    lon_val = _finite_float(row.get("lon"))
    elapsed_val = _finite_float(row.get("elapsed")) if elapsed is _UNSET else elapsed
    throughput_bps = (
        float(resp_bytes) * 1_000_000.0 / elapsed_val
        if (is_hit and elapsed_val is not None and elapsed_val > 0.0)
        else None
    )

    def _update(dimension: str, value: str, cs: str) -> None:
        _network_update(
            dimensions[(bucket, dimension, value, cs)],
            dimension,
            is_error,
            tcp_rtt,
            ttfb_val,
            ploss,
            resp_bytes,
            is_hit,
            is_cacheable,
            delivery_rate,
            is_non_tq,
            retrans_pos,
            retrans_unverified,
            is_tcp,
            lat_val,
            lon_val,
            rtt_min,
            rtt_var,
            throughput_bps,
            w=w,
        )

    country = _text(row.get("country"))
    if country:
        _update("country", country, "")
    asn_val = _asn_text(row.get("asn")) if asn_text is _UNSET else asn_text
    if asn_val:
        _update("asn", asn_val, c_speed)
    pop_val = _text(row.get("pop")) if pop is _UNSET else pop
    if pop_val:
        _update("pop", pop_val, "")
    region = _text(row.get("region"))
    if region:
        _update("region", region, "")
    _update("summary", "", "")
    _update("proto", _clean_network_proto(_text(row.get("proto"))), "")
    if country and tcp_rtt is not None and tcp_rtt > 0.0:
        city = _text(row.get("city"))
        metro = _metro_text(row.get("metro"))
        _update("geo", f"{country}\t{city}\t{region}\t{metro}", "")


def _finalize_network_projection(
    dimensions: dict[tuple[datetime, str, str, str], _NetworkAccumulator],
    *,
    emit_weighted: bool = False,
) -> NetworkProjection:
    return NetworkProjection(
        dimension_rows=tuple(
            _network_dimension_row(b, d, v, cs, acc, emit_weighted=emit_weighted)
            for (b, d, v, cs), acc in sorted(dimensions.items())
        )
    )


def build_network_projection_rows(
    rows: tuple[Mapping[str, Any], ...],
    *,
    emit_weighted: bool = False,
) -> NetworkProjection:
    dimensions: dict[tuple[datetime, str, str, str], _NetworkAccumulator] = defaultdict(_NetworkAccumulator)
    for row in rows:
        if (bucket := _bucket(row.get("timestamp"))) is None:
            continue
        _accumulate_network_row(dimensions, row, bucket)
    return _finalize_network_projection(dimensions, emit_weighted=emit_weighted)


def _network_update(
    acc: _NetworkAccumulator,
    dimension: str,
    is_error: bool,
    tcp_rtt: float | None,
    ttfb: float | None,
    ploss: float | None,
    resp_bytes: int,
    is_hit: bool,
    is_cacheable: bool,
    delivery_rate: float | None,
    is_non_tq: bool,
    retrans_pos: bool,
    retrans_unverified: bool,
    is_tcp: bool,
    lat: float | None,
    lon: float | None,
    rtt_min: float | None,
    rtt_var: float | None,
    throughput_bps: float | None,
    *,
    w: float = 1.0,
) -> None:
    acc.requests += 1
    acc.w_requests += w
    if is_error:
        acc.errors += 1
        acc.w_errors += w
    if tcp_rtt is not None and tcp_rtt > 0:
        acc.tcp_rtts.append(tcp_rtt)
        acc.tcp_rtt_weights.append(w)
        acc.w_tcp_rtt_count += w
        acc.w_tcp_rtt_sum += tcp_rtt * w
        if dimension == "asn":
            if rtt_min is not None:
                acc.rtt_mins.append(rtt_min)
                acc.rtt_min_weights.append(w)
                acc.rtt_congs.append(tcp_rtt - rtt_min)
                acc.rtt_cong_weights.append(w)
            if rtt_var is not None:
                acc.rtt_vars.append(rtt_var)
                acc.rtt_var_weights.append(w)
    if ttfb is not None and ttfb > 0:
        acc.ttfbs.append(ttfb)
        acc.ttfb_weights.append(w)
        acc.w_ttfb_count += w
    if ploss is not None:
        acc.ploss_sum += ploss
        acc.w_ploss_sum += ploss * w
        acc.ploss_count += 1
        acc.w_ploss_count += w
    acc.bytes = min(acc.bytes + resp_bytes, _U64_MAX)
    acc.w_bytes += float(resp_bytes) * w
    if is_hit:
        acc.cache_hits += 1
        acc.w_cache_hits += w
    if is_cacheable:
        acc.cache_cacheable += 1
        acc.w_cache_cacheable += w
    if delivery_rate is not None:
        acc.delivery_rate_sum += delivery_rate
        acc.w_delivery_rate_sum += delivery_rate * w
        acc.delivery_rate_count += 1
        acc.w_delivery_rate_count += w
    if is_non_tq:
        acc.non_tq_count += 1
        acc.w_non_tq_count += w
    if retrans_pos:
        acc.retrans_pos_count += 1
        acc.w_retrans_pos_count += w
    if retrans_unverified:
        acc.retrans_unverified_count += 1
        acc.w_retrans_unverified_count += w
    if is_tcp:
        acc.tcp_count += 1
        acc.w_tcp_count += w
    if dimension == "geo":
        if acc.lat is None:
            acc.lat = lat
        if acc.lon is None:
            acc.lon = lon
    if dimension == "asn" and throughput_bps is not None:
        acc.throughputs.append(throughput_bps)
        acc.throughput_weights.append(w)


def _network_dimension_row(
    bucket: datetime,
    dimension: str,
    value: str,
    c_speed: str,
    acc: _NetworkAccumulator,
    *,
    emit_weighted: bool = False,
) -> dict[str, Any]:
    rtt_p50, rtt_p95, rtt_p99 = _percentiles(acc.tcp_rtts, (0.50, 0.95, 0.99))
    ttfb_p50, ttfb_p95 = _percentiles(acc.ttfbs, (0.50, 0.95))
    rtt_sk_v, rtt_sk_w, rtt_sk_wf = _weighted_sketch(acc.tcp_rtts, acc.tcp_rtt_weights)
    ttfb_sk_v, ttfb_sk_w, ttfb_sk_wf = _weighted_sketch(acc.ttfbs, acc.ttfb_weights)
    rtt_min_sk_v, rtt_min_sk_w, rtt_min_sk_wf = _weighted_sketch(acc.rtt_mins, acc.rtt_min_weights)
    rtt_cong_sk_v, rtt_cong_sk_w, rtt_cong_sk_wf = _weighted_sketch(acc.rtt_congs, acc.rtt_cong_weights)
    rtt_var_sk_v, rtt_var_sk_w, rtt_var_sk_wf = _weighted_sketch(acc.rtt_vars, acc.rtt_var_weights)
    tp_sk_v, tp_sk_w, tp_sk_wf = _weighted_sketch(acc.throughputs, acc.throughput_weights)
    row: dict[str, Any] = {
        "bucket_start": bucket.isoformat(),
        "dimension": dimension,
        "value": value,
        "c_speed": c_speed,
        "requests": acc.requests,
        "errors": acc.errors,
        "tcp_rtt_count": len(acc.tcp_rtts),
        "tcp_rtt_sum": sum(acc.tcp_rtts) if acc.tcp_rtts else None,
        "tcp_rtt_p50_us": rtt_p50,
        "tcp_rtt_p95_us": rtt_p95,
        "tcp_rtt_p99_us": rtt_p99,
        "ploss_sum": acc.ploss_sum if acc.ploss_count > 0 else None,
        "ploss_count": acc.ploss_count,
        "ttfb_p50_us": ttfb_p50,
        "ttfb_p95_us": ttfb_p95,
        "bytes": acc.bytes,
        "cache_hits": acc.cache_hits,
        "cache_cacheable": acc.cache_cacheable,
        "delivery_rate_sum": acc.delivery_rate_sum,
        "delivery_rate_count": acc.delivery_rate_count,
        "non_tq_count": acc.non_tq_count,
        "retrans_pos_count": acc.retrans_pos_count,
        "retrans_unverified_count": acc.retrans_unverified_count,
        "tcp_count": acc.tcp_count,
        "lat": acc.lat,
        "lon": acc.lon,
        "ttfb_count": len(acc.ttfbs),
        "tcp_rtt_sk_v": rtt_sk_v,
        "tcp_rtt_sk_w": rtt_sk_w,
        "ttfb_sk_v": ttfb_sk_v,
        "ttfb_sk_w": ttfb_sk_w,
        "rtt_min_sk_v": rtt_min_sk_v,
        "rtt_min_sk_w": rtt_min_sk_w,
        "rtt_cong_sk_v": rtt_cong_sk_v,
        "rtt_cong_sk_w": rtt_cong_sk_w,
        "rtt_var_sk_v": rtt_var_sk_v,
        "rtt_var_sk_w": rtt_var_sk_w,
        "throughput_sk_v": tp_sk_v,
        "throughput_sk_w": tp_sk_w,
        "semantic_version": _NETWORK_DIMENSIONS_V2_MIN_SEMANTIC_VERSION,
    }
    if emit_weighted:
        row.update(
            {
                "w_requests": acc.w_requests,
                "w_errors": acc.w_errors,
                "w_tcp_rtt_count": acc.w_tcp_rtt_count,
                "w_ploss_count": acc.w_ploss_count,
                "w_bytes": acc.w_bytes,
                "w_cache_hits": acc.w_cache_hits,
                "w_cache_cacheable": acc.w_cache_cacheable,
                "w_delivery_rate_sum": acc.w_delivery_rate_sum,
                "w_delivery_rate_count": acc.w_delivery_rate_count,
                "w_non_tq_count": acc.w_non_tq_count,
                "w_retrans_pos_count": acc.w_retrans_pos_count,
                "w_retrans_unverified_count": acc.w_retrans_unverified_count,
                "w_tcp_count": acc.w_tcp_count,
                "w_ttfb_count": acc.w_ttfb_count,
                "w_tcp_rtt_sum": acc.w_tcp_rtt_sum if acc.tcp_rtts else None,
                "w_ploss_sum": acc.w_ploss_sum if acc.ploss_count > 0 else None,
                "tcp_rtt_sk_wf": rtt_sk_wf,
                "ttfb_sk_wf": ttfb_sk_wf,
                "rtt_min_sk_wf": rtt_min_sk_wf,
                "rtt_cong_sk_wf": rtt_cong_sk_wf,
                "rtt_var_sk_wf": rtt_var_sk_wf,
                "throughput_sk_wf": tp_sk_wf,
                "semantic_version": _NETWORK_DIMENSIONS_V2_SEMANTIC_VERSION,
            }
        )
    return row


if (_hs_pkg := sys.modules.get("backend.high_scale")) is not None:
    setattr(_hs_pkg, "network", sys.modules[__name__])
