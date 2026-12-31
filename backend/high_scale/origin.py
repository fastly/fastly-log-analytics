"""High-scale origin latency, summary, slow URLs, status codes, and minute projections."""

from __future__ import annotations

import threading
from collections import defaultdict
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal

from backend.high_scale._common import (
    bucket as _bucket,
)
from backend.high_scale._common import (
    finite_float as _finite_float,
)
from backend.high_scale._common import (
    percentiles as _percentiles,
)
from backend.high_scale._common import (
    text as _text,
)

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService


from dataclasses import dataclass
from dataclasses import field as _dc_field

from backend.core import cache_state as _cache_state
from backend.core.cache_state import classify as classify_cache_state
from backend.core.clickhouse.constants import REQUEST_FACTS_TABLE, REQUEST_FACTS_V2_TABLE, request_facts_read_table
from backend.core.request_telemetry import HighScaleSections
from backend.core.sql_validator import escape_sql_literal
from backend.high_scale._common import (
    _TIMESERIES_METRICS,
    HIST_BOUNDS_SQL,
    RELATIVE_ERROR,
    build_clickhouse_filters,
    build_published_facts_where,
    clickhouse_string_literal,
    f64_key_to_val_expr,
    f64_order_key_expr,
    is_real_clickhouse_client,
    normalize_cache_bound,
    pk_range_or_expr,
    range_value,
    visible_publication_fence_sql,
)
from backend.high_scale._common import build_published_projection_where as _where
from backend.high_scale._common import optional_int as _integer
from backend.high_scale.capture import ALL_CAPTURED, captured_sources, covers
from backend.high_scale.origin_hourly_rollup import (
    ORIGIN_HOURLY_V1_DIRTY_TABLE,
    ORIGIN_HOURLY_V1_MARKER_TABLE,
    ORIGIN_HOURLY_V1_TABLE,
)
from backend.high_scale.sampling import canonical_sample_prob, clickhouse_sample_weight_sql
from backend.high_scale.value_rollup import split_minute_window
from backend.repositories.utils.response_cache import (
    ResponseMemo,
    client_cache_token,
    coalesce,
    register_service_cache_invalidator,
    serialize_filters_for_key,
    service_digest_key,
)
from backend.repositories.utils.response_shaping import (
    empty_origin_aggregates,
    empty_origin_summary,
    opt_float,
    shape_origin_ip_health_response,
    shape_origin_ip_health_row,
    shape_origin_path_breakdown,
    shape_origin_path_row,
    shape_origin_slow_url_row,
    shape_origin_slow_urls_response,
    shape_origin_summary,
    shape_pop_latency_rows,
    shape_status_code_rows,
    us_to_ms,
)
from backend.utils.bounded_cache import BoundedTTLCache, CacheRegistry
from backend.utils.date_utils import ceil_utc_hour, ensure_utc, floor_utc_hour, safe_iso

_origin_memo = ResponseMemo(ttl=60.0, maxsize=256, prewarmer=False, invalidate_on_ingest=False)
CacheRegistry.register("high_scale.origin", _origin_memo.cache)
_LEGACY_PRECHECK_TTL = 120.0
_legacy_precheck_cache: BoundedTTLCache[str, tuple[tuple[datetime, datetime], ...]] = BoundedTTLCache(
    maxsize=512, ttl_seconds=_LEGACY_PRECHECK_TTL, name="high_scale.origin.legacy_windows"
)
CacheRegistry.register("high_scale.origin.legacy_windows", _legacy_precheck_cache)
_LEGACY_REQUESTS_HOUR_TTL = 3600.0
_LEGACY_REQUESTS_MAX_SPAN = timedelta(days=35)
_legacy_requests_hour_cache: BoundedTTLCache[tuple[str, int, Any, int, str], bool] = BoundedTTLCache(
    maxsize=4096, ttl_seconds=_LEGACY_REQUESTS_HOUR_TTL, name="high_scale.origin.legacy_requests_hours"
)
CacheRegistry.register("high_scale.origin.legacy_requests_hours", _legacy_requests_hour_cache)
_MAX_PINNED_ORIGIN_HOURLY_HOURS = 2500
_MAX_PINNED_ORIGIN_MINUTE_SPANS = 64
_ORIGIN_PLAN_MISS: object = object()
_origin_hourly_plan_cache: BoundedTTLCache[tuple[Any, ...], Any] = BoundedTTLCache(
    maxsize=256, ttl_seconds=30.0, name="high_scale.origin.hourly_plan"
)
CacheRegistry.register("high_scale.origin.hourly_plan", _origin_hourly_plan_cache)


@dataclass(frozen=True)
class _OriginHourlyPlan:
    clean_pairs: tuple[tuple[int, int], ...]
    minute_spans: tuple[tuple[int, int], ...]


def _invalidate_legacy_precheck_cache(service_id: str) -> int:
    cleared = 0
    if not service_id:
        cleared = len(_legacy_precheck_cache) + len(_legacy_requests_hour_cache) + len(_origin_hourly_plan_cache)
        _legacy_precheck_cache.clear()
        _legacy_requests_hour_cache.clear()
        _origin_hourly_plan_cache.clear()
        return cleared
    prefix = f"{service_id}:"
    keys = [k for k in _legacy_precheck_cache.keys() if k.startswith(prefix)]
    for k in keys:
        _legacy_precheck_cache.pop(k, None)
        cleared += 1
    hour_keys = [k for k in _legacy_requests_hour_cache.keys() if k[0] == service_id]
    for hk in hour_keys:
        _legacy_requests_hour_cache.pop(hk, None)
        cleared += 1
    plan_keys = [k for k in _origin_hourly_plan_cache.keys() if k[0] == service_id]
    for pk in plan_keys:
        _origin_hourly_plan_cache.pop(pk, None)
        cleared += 1
    return cleared


register_service_cache_invalidator(_invalidate_legacy_precheck_cache, on_ingest=False)


def _origin_hourly_pairs_cond_sql(clean_pairs: tuple[tuple[int, int], ...]) -> str:
    tuples_sql = ", ".join(f"({hour_ts}, {gen})" for hour_ts, gen in clean_pairs)
    return (
        "(bucket_start, generation) IN ("
        "SELECT toDateTime(tupleElement(_hp, 1), 'UTC'), toUInt64(tupleElement(_hp, 2)) "
        f"FROM (SELECT arrayJoin([{tuples_sql}]) AS _hp))"
    )


def _origin_hourly_bounds_sql(clean_pairs: tuple[tuple[int, int], ...]) -> str:
    min_ts = clean_pairs[0][0]
    max_ts = clean_pairs[-1][0] + 3600
    return f"bucket_start >= toDateTime({min_ts}, 'UTC') AND bucket_start < toDateTime({max_ts}, 'UTC')"


def _resolve_origin_hourly_plan(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
    gap_spans: tuple[tuple[datetime, datetime], ...] = (),
) -> _OriginHourlyPlan | None:
    """Snapshot clean sealed ``origin_hourly_dimensions_v1`` hours and complement minute spans.

    Fails closed to ``None`` (routing all reads to ``origin_minute_dimensions``) when the
    hourly tables do not exist yet, have no clean sealed hours, or exceed pinned-span caps.
    """
    if not is_real_clickhouse_client(client) or start is None or end is None:
        return None
    int_start, int_end, _ = split_minute_window(ensure_utc(start), ensure_utc(end))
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
        "origin_minute_dimensions",
        normalize_cache_bound(int_start),
        normalize_cache_bound(int_end),
        tuple(sorted(gapped_hours)),
    )
    cached = _origin_hourly_plan_cache.get(cache_key)
    if cached is not None:
        return cached if isinstance(cached, _OriginHourlyPlan) else None

    def _fetch() -> _OriginHourlyPlan | None:
        inner = _origin_hourly_plan_cache.get(cache_key)
        if inner is not None:
            return inner if isinstance(inner, _OriginHourlyPlan) else None
        sql = (
            "/* origin:hourly_plan */ "
            "SELECT toUInt64(toUnixTimestamp(m.bucket_start)) AS hour_ts, m.max_generation "
            "FROM ("
            "SELECT bucket_start, max(generation) AS max_generation, argMax(built_at, generation) AS built_at "
            f"FROM {ORIGIN_HOURLY_V1_MARKER_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {h_start:DateTime64(3)} AND bucket_start < {h_end:DateTime64(3)} "
            "GROUP BY bucket_start"
            ") AS m "
            "LEFT JOIN ("
            "SELECT bucket_start, max(dirty_at) AS dirty_at "
            f"FROM {ORIGIN_HOURLY_V1_DIRTY_TABLE} "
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
            _origin_hourly_plan_cache[cache_key] = _ORIGIN_PLAN_MISS
            return None
        h_start_sec = int(h_start.timestamp())
        h_end_sec = int(h_end.timestamp())
        clean_by_hour: dict[int, int] = {}
        for row in rows or ():
            if not isinstance(row, Mapping):
                _origin_hourly_plan_cache[cache_key] = _ORIGIN_PLAN_MISS
                return None
            try:
                raw_ts = row.get("hour_ts")
                raw_gen = row.get("max_generation")
                if raw_ts is None or raw_gen is None:
                    _origin_hourly_plan_cache[cache_key] = _ORIGIN_PLAN_MISS
                    return None
                h_ts = int(raw_ts)
                gen = int(raw_gen)
            except (TypeError, ValueError):
                _origin_hourly_plan_cache[cache_key] = _ORIGIN_PLAN_MISS
                return None
            if gen <= 0 or h_ts in gapped_hours:
                continue
            if h_ts < h_start_sec or h_ts >= h_end_sec or h_ts % 3600 != 0:
                _origin_hourly_plan_cache[cache_key] = _ORIGIN_PLAN_MISS
                return None
            clean_by_hour[h_ts] = max(clean_by_hour.get(h_ts, 0), gen)
        if not clean_by_hour:
            _origin_hourly_plan_cache[cache_key] = _ORIGIN_PLAN_MISS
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
        if len(clean_pairs) > _MAX_PINNED_ORIGIN_HOURLY_HOURS or len(minute_spans) > _MAX_PINNED_ORIGIN_MINUTE_SPANS:
            _origin_hourly_plan_cache[cache_key] = _ORIGIN_PLAN_MISS
            return None
        plan = _OriginHourlyPlan(clean_pairs=clean_pairs, minute_spans=tuple(minute_spans))
        _origin_hourly_plan_cache[cache_key] = plan
        return plan

    fetched, _ = coalesce(f"hs_origin_hourly:{cache_key}", _fetch)
    return fetched if isinstance(fetched, _OriginHourlyPlan) else None


def _origin_dim_union_sql(
    plan: _OriginHourlyPlan,
    *,
    hourly_select: str,
    minute_select: str,
    hourly_prewhere: str,
    minute_where: str,
    extra_hourly_where: str = "",
    extra_minute_where: str = "",
) -> str:
    h_where = _origin_hourly_pairs_cond_sql(plan.clean_pairs)
    if extra_hourly_where:
        h_where = f"{h_where} AND {extra_hourly_where}"
    hourly_branch = f"SELECT {hourly_select} FROM {ORIGIN_HOURLY_V1_TABLE} PREWHERE {hourly_prewhere} WHERE {h_where}"
    if not plan.minute_spans:
        return hourly_branch
    m_where = f"{minute_where} AND {pk_range_or_expr(plan.minute_spans, column='bucket_start')}"
    if extra_minute_where:
        m_where = f"{m_where} AND {extra_minute_where}"
    minute_branch = f"SELECT {minute_select} FROM origin_minute_dimensions AS src WHERE {m_where}"
    return f"{hourly_branch} UNION ALL {minute_branch}"


def _plan_overlaps_spans(plan: _OriginHourlyPlan, spans: list[tuple[datetime, datetime]]) -> bool:
    for h_ts, _ in plan.clean_pairs:
        h_lo = datetime.fromtimestamp(h_ts, tz=UTC)
        h_hi = h_lo + timedelta(hours=1)
        for lo, hi in spans:
            if h_lo < hi and lo < h_hi:
                return True
    return False


def _watermark_epoch(service: HighScaleService) -> Any:
    wm_raw = getattr(service, "request_watermark", None)
    # Real ClickHouse supplies a lazy callable; skip resolving it to avoid an extra query.
    if wm_raw is None or callable(wm_raw):
        return None
    return getattr(wm_raw, "owner_epoch", None)


def _valid_utc_range(start_time: str | None, end_time: str | None) -> tuple[datetime, datetime] | None:
    if start_time is None or end_time is None:
        return None
    rs = range_value(start_time)
    re = range_value(end_time)
    if rs is None or re is None:
        return None
    start_dt, end_dt = ensure_utc(rs), ensure_utc(re)
    return (start_dt, end_dt) if start_dt < end_dt else None


_EMPTY = empty_origin_aggregates(include_has_data=False)

_APPROX_NOTE = (
    "Latency percentiles are merged from per-minute log-histogram sketches "
    f"(relative error at most {RELATIVE_ERROR:.0%}). Request counts and error rates are exact."
)
_APPROX: dict[str, Any] = {"_approx": True, "_approx_note": _APPROX_NOTE}
_NOT_APPROX: dict[str, Any] = {"_approx": False}

_CACHE = "custom_fields['cache']"
ORIGIN_SEMANTIC_VERSION = 3
ORIGIN_UNWEIGHTED_SEMANTIC_VERSION = 2
_ORIGIN_MIN_SUPPORTED_SEMANTIC_VERSION = 2
_V2_SAMPLE_WEIGHT_SQL = (
    "ifNull(if(isFinite(`_cf_sample_prob`) "
    "AND `_cf_sample_prob` > 0 "
    "AND `_cf_sample_prob` <= 1, "
    "1.0 / `_cf_sample_prob`, 1.0), 1.0)"
)


def _sample_weight_expr(table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    return _V2_SAMPLE_WEIGHT_SQL if target == REQUEST_FACTS_V2_TABLE else clickhouse_sample_weight_sql()


def _sk_slot_expr(val_expr: str, bounds_name: str = "_hist_bounds") -> str:
    """Map any finite Float64 value onto a strictly monotonic, invertible Int32 672-bucket log-grid slot."""
    mag = f"abs({val_expr})"
    raw_s = f"toInt32(floor(log(greatest(1e-300, {mag}) / 100.0) / log(600000.0) * 672.0))"
    s0 = f"greatest(0, least(671, {raw_s}))"
    s_in = (
        f"if({s0} + 1 < 672 AND {mag} >= {bounds_name}[{s0} + 2], {s0} + 1, "
        f"if({s0} > 0 AND {mag} < {bounds_name}[{s0} + 1], {s0} - 1, {s0}))"
    )
    s_out = f"if({mag} < 100.0, least(-1, {raw_s}), greatest(672, {raw_s}))"
    slot_s = f"if({mag} >= 100.0 AND {mag} < 60000000.0, {s_in}, {s_out})"
    return f"if({val_expr} == 0.0, toInt32(0), if({val_expr} < 0.0, toInt32(-({slot_s} + 100000)), toInt32({slot_s} + 100000)))"


def _sk_slot_to_mid_expr(slot_expr: str, bounds_name: str = "_hist_bounds") -> str:
    """Inverse of ``_sk_slot_expr`` back to the log-grid centroid."""
    a = f"(abs({slot_expr}) - 100000)"
    ai = f"greatest(0, least(671, {a}))"
    in_r = f"sqrt(toFloat64({bounds_name}[{ai} + 1]) * toFloat64({bounds_name}[{ai} + 2]))"
    out_r = f"100.0 * pow(600000.0, (toFloat64({a}) + 0.5) / 672.0)"
    mid = f"if({a} >= 0 AND {a} < 672, {in_r}, {out_r})"
    return f"if({slot_expr} == 0, 0.0, if({slot_expr} < 0, -({mid}), {mid}))"


def _gated_col_expr(col: str, new_ver: int, *, alias: str | None = None, is_float: bool = False) -> str:
    old_expr = col if is_float else f"toFloat64({col})"
    expr = f"if(semantic_version >= {new_ver}, w_{col}, {old_expr})"
    return f"{expr} AS {alias}" if alias else expr


def _gated_sk_wf_expr(col: str, new_ver: int, *, alias: str | None = None) -> str:
    expr = f"if(semantic_version >= {new_ver}, {col}_sk_wf, arrayMap(_w -> toFloat64(_w), {col}_sk_w))"
    return f"{expr} AS {alias}" if alias else expr


def _weighted_sketch_map_state_sql(
    col: str,
    new_ver: int,
    *,
    cond: str | None = None,
    bounds_name: str = "_hist_bounds",
) -> str:
    keys = f"arrayMap(_v -> {_sk_slot_expr('_v', bounds_name)}, {col}_sk_v)"
    weights = _gated_sk_wf_expr(col, new_ver)
    if cond:
        return f"sumMapIfState({keys}, {weights}, {cond})"
    return f"sumMapState({keys}, {weights})"


def _sk_slot_keys_to_f64_keys_expr(slot_arr_expr: str, bounds_name: str = "_hist_bounds") -> str:
    """Convert aggregated Int32 log-grid slots into order-preserving UInt64 centroid keys."""
    mid_body = _sk_slot_to_mid_expr("_rs", bounds_name)
    key_body = f64_order_key_expr("_rm")
    return f"arrayMap(_rm -> {key_body}, arrayMap(_rs -> {mid_body}, {slot_arr_expr}))"


def _raw_quantized_f64_key_expr(val_expr: str, bounds_name: str = "_hist_bounds") -> str:
    """Quantize a finite Float64 expression onto the log-grid centroid and encode as an order-preserving UInt64."""
    slot_body = _sk_slot_expr("_rv", bounds_name)
    mid_body = _sk_slot_to_mid_expr("_rs", bounds_name)
    key_body = f64_order_key_expr("_rm")
    return (
        f"arrayElement(arrayMap(_rm -> {key_body}, arrayMap(_rs -> {mid_body}, "
        f"arrayMap(_rv -> {slot_body}, [toFloat64({val_expr})]))), 1)"
    )


def _weighted_map_quantiles_sql(
    map_alias: str,
    quantiles: tuple[float, ...],
    *,
    scale: str = "",
) -> str:
    q_list = ", ".join(str(q) for q in quantiles)
    k_to_v = f64_key_to_val_expr("_k")
    return (
        "arrayElement(arrayMap((_wq_tot, _wq_cs) -> "
        "if(_wq_tot > 0, "
        f"arrayMap(_k -> ({k_to_v}){scale}, "
        f"arrayMap(_q -> arrayFirst((_p, _c) -> _c >= _q * _wq_tot, {map_alias}.1, _wq_cs), [{q_list}])), "
        "CAST([], 'Array(Float64)')), "
        f"[arraySum({map_alias}.2)], [arrayCumSum({map_alias}.2)]), 1)"
    )


def _weighted_sketch(values: list[float], weights: list[float]) -> tuple[list[float], list[int], list[float]]:
    """Return ``(centroids, unweighted_counts, float_weights)`` sorted by centroid."""
    from backend.high_scale._common import _centroid

    counts: dict[float, int] = defaultdict(int)
    wsums: dict[float, float] = defaultdict(float)
    for val, w in zip(values, weights, strict=True):
        c = _centroid(val)
        counts[c] += 1
        wsums[c] += w
    centroids = sorted(counts)
    return centroids, [counts[c] for c in centroids], [wsums[c] for c in centroids]


_LEGACY_MAX_WINDOWS = 32
_SUMMARY_SECTIONS = frozenset({"summary", "timeseries"})
_DIM_SECTIONS = frozenset({"slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"})


def _ch_base_in_expr(base_col: str, wanted: Any) -> str:
    exact = [s for s, v in _cache_state._BASE_STATES.items() if wanted(*v)]
    has_prefix = any(wanted(*v) for v in _cache_state._BASE_PREFIXES.values())
    if not has_prefix and exact:
        if len(exact) == 1:
            return f"{base_col} = '{escape_sql_literal(exact[0])}'"
        quoted = ", ".join(f"'{escape_sql_literal(s)}'" for s in exact)
        return f"{base_col} IN ({quoted})"
    regex = _cache_state._base_regex(wanted)
    return f"match({base_col}, '{escape_sql_literal(regex)}')" if regex else "0"


_CACHE_SUFFIX_RUN_SQL = escape_sql_literal(_cache_state._SUFFIX_RUN)
_CACHE_NORM_EXPR = f"upper(trim(BOTH {_cache_state._CH_WHITESPACE} FROM custom_fields['cache'])) AS _cache_norm"
_CACHE_BASE_EXPR = f"replaceRegexpOne(_cache_norm, '{_CACHE_SUFFIX_RUN_SQL}+$', '') AS _cache_base"
_CACHE_ORIGIN_NONE_EXPR = (
    f"({_ch_base_in_expr('_cache_base', lambda _, o: o == 'none')} "
    f"AND NOT match(_cache_norm, '-{_cache_state._REFRESH_SUFFIX}{_CACHE_SUFFIX_RUN_SQL}*$'))"
)
_CACHE_MISS_EXPR = _ch_base_in_expr("_cache_base", lambda outcome, _: outcome == "miss")
_CACHE_PASS_EXPR = _ch_base_in_expr("_cache_base", lambda outcome, _: outcome == "pass")


def _latency_us_expr(table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    ttfb_expr = "_ttfb_s * 1000000.0" if target == REQUEST_FACTS_V2_TABLE else "toFloat64OrNull(_ttfb_s) * 1000000.0"
    return (
        "multiIf(_ottfb_us IS NOT NULL, _ottfb_us, "
        f"NOT {_CACHE_ORIGIN_NONE_EXPR}, "
        f"{ttfb_expr}, CAST(NULL, 'Nullable(Float64)')) "
        "AS latency_us"
    )


def _summary_inner_columns(table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    if target == REQUEST_FACTS_V2_TABLE:
        return (
            "event_timestamp, capture_v1, "
            f"{_sample_weight_expr(target)} AS _sample_weight, "
            "toFloat64(`_cf_ottfb`) AS _ottfb_us, "
            "`_cf_ttfb` AS _ttfb_s, "
            "toInt32(`_cf_ost`) AS status, "
            f"{_CACHE_NORM_EXPR}, {_CACHE_BASE_EXPR}, "
            "toFloat64(`_cf_ottlb`) AS ottlb_us, "
            "toFloat64(`_cf_elapsed`) AS elapsed_us, "
            "toInt64(`_cf_obytes`) AS obytes"
        )
    return (
        "event_timestamp, capture_v1, "
        f"{_sample_weight_expr(target)} AS _sample_weight, "
        "toFloat64OrNull(custom_fields['ottfb']) AS _ottfb_us, "
        "custom_fields['ttfb'] AS _ttfb_s, "
        "toInt32OrNull(custom_fields['ost']) AS status, "
        f"{_CACHE_NORM_EXPR}, {_CACHE_BASE_EXPR}, "
        "toFloat64OrNull(custom_fields['ottlb']) AS ottlb_us, "
        "toFloat64OrNull(custom_fields['elapsed']) AS elapsed_us, "
        "toInt64OrNull(custom_fields['obytes']) AS obytes"
    )


def _base_inner_columns(table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    edge_expr = (
        "multiIf(`_cf_edge` = 1, 'true', `_cf_edge` = 0, 'false', '') AS edge_s, "
        if target == REQUEST_FACTS_V2_TABLE
        else "multiIf(lower(custom_fields['edge']) IN ('true', '1'), 'true', "
        "lower(custom_fields['edge']) IN ('false', '0'), 'false', '') AS edge_s, "
    )
    return f"{_summary_inner_columns(target)}, url, custom_fields['pop'] AS pop, {edge_expr}custom_fields['oip'] AS oip"


def _summary_base_columns(table: str | None = None) -> str:
    return (
        f"event_timestamp, capture_v1, _sample_weight, {_latency_us_expr(table)}, "
        "status, _cache_base, ottlb_us, elapsed_us, obytes"
    )


def _base_columns(table: str | None = None) -> str:
    return f"{_summary_base_columns(table)}, url, pop, edge_s, oip"


_LATENCY_US_EXPR = _latency_us_expr(REQUEST_FACTS_TABLE)
_SUMMARY_INNER_COLUMNS = _summary_inner_columns(REQUEST_FACTS_TABLE)
_BASE_INNER_COLUMNS = _base_inner_columns(REQUEST_FACTS_TABLE)
_SUMMARY_BASE_COLUMNS = _summary_base_columns(REQUEST_FACTS_TABLE)
_BASE_COLUMNS = _base_columns(REQUEST_FACTS_TABLE)
_ORDER_BY_P95 = "ifNotFinite(latency_q[2], -1.0) DESC"
_ORDER_BY_P50 = "ifNotFinite(latency_q[1], -1.0) DESC, requests DESC, value ASC"
_RANGE_CAPTURE = "groupBitAnd(groupBitAnd(capture_v1)) OVER () AS captured"
_DIM_FIELDS = {
    "url": ("ottfb", "url"),
    "status": ("ost",),
    "edge": ("ottfb", "edge"),
    "pop": ("ottfb", "pop"),
    "oip": ("ottfb", "ost", "oip"),
}
_LATENCY_DIMENSIONS = {
    "edge": ("edge_s", "latency_us IS NOT NULL AND edge_s != ''", 0),
    "pop": ("pop", "latency_us IS NOT NULL AND pop != ''", 0),
    "oip": ("oip", "status IS NOT NULL AND oip != ''", 10),
}


@dataclass(frozen=True)
class FactsScope:
    base: str
    params: dict[str, Any]


@dataclass(frozen=True)
class _MinuteEdges:
    slices: tuple[tuple[datetime, datetime], ...]
    proj_start: str | None
    proj_end: str | None


def _split_minute_edges(start_time: str | None, end_time: str | None) -> tuple[bool, _MinuteEdges | None]:
    """Return ``(use_full_facts, edges)`` for an unfiltered query with optional sub-minute bounds."""
    start, end = range_value(start_time), range_value(end_time)
    start_utc = ensure_utc(start) if start is not None else None
    end_utc = ensure_utc(end) if end is not None else None
    slices: list[tuple[datetime, datetime]] = []
    int_start = start_utc
    int_end = end_utc
    if start_utc is not None and (start_utc.second or start_utc.microsecond):
        int_start = start_utc.replace(second=0, microsecond=0) + timedelta(minutes=1)
        slices.append((start_utc, int_start))
    if end_utc is not None and (end_utc.second or end_utc.microsecond):
        int_end = end_utc.replace(second=0, microsecond=0)
        slices.append((int_end, end_utc))
    if not slices:
        return False, None
    if int_start is not None and int_end is not None and int_start >= int_end:
        return True, None
    return False, _MinuteEdges(
        slices=tuple(slices),
        proj_start=int_start.isoformat() if int_start is not None else None,
        proj_end=int_end.isoformat() if int_end is not None else None,
    )


def _edge_time_clause(slices: tuple[tuple[datetime, datetime], ...], params: dict[str, Any]) -> str:
    parts: list[str] = []
    for idx, (lo, hi) in enumerate(slices):
        lo_k, hi_k = f"edge_{idx}_s", f"edge_{idx}_e"
        params[lo_k] = lo
        params[hi_k] = hi
        parts.append(f"(event_timestamp >= {{{lo_k}:DateTime64(3)}} AND event_timestamp < {{{hi_k}:DateTime64(3)}})")
    return parts[0] if len(parts) == 1 else f"({' OR '.join(parts)})"


def _hybrid_proj_where(proj_where: str, epoch_pairs: list[tuple[int, int]]) -> str:
    if not epoch_pairs:
        return proj_where
    return f"{proj_where} AND NOT ({pk_range_or_expr(epoch_pairs, column='bucket_start')})"


def _check_legacy_requests(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    *,
    is_real_ch: bool,
) -> list[dict[str, Any]]:
    table = request_facts_read_table()
    bounds = _valid_utc_range(start_time, end_time) if is_real_ch else None
    if bounds is None or (bounds[1] - bounds[0]) > _LEGACY_REQUESTS_MAX_SPAN:
        leg_where, leg_params = build_published_facts_where(
            service.service_id, start_time, end_time, end_inclusive=False, table=table
        )
        return service.client.execute(
            f"/* origin:legacy_requests */ SELECT 1 AS legacy FROM {table} "
            f"PREWHERE capture_v1 = 0 AND {leg_where} LIMIT 1",
            leg_params,
        )
    range_start, range_end = bounds
    cutoff = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
    first_full = (
        range_start
        if range_start.minute == 0 and range_start.second == 0 and range_start.microsecond == 0
        else range_start.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    )
    last_full_end = min(range_end.replace(minute=0, second=0, microsecond=0), cutoff)
    cid = client_cache_token(service.client)
    wm_ep = _watermark_epoch(service)
    uncached_spans: list[tuple[datetime, datetime]] = []
    uncached_hours: list[tuple[datetime, tuple[str, int, Any, int, str]]] = []
    if first_full < last_full_end:
        if range_start < first_full:
            uncached_spans.append((range_start, first_full))
        hr = first_full
        while hr < last_full_end:
            hr_end = hr + timedelta(hours=1)
            cache_key = (service.service_id, cid, wm_ep, int(hr.timestamp()), table)
            cached = _legacy_requests_hour_cache.get(cache_key)
            if cached is True:
                return [{"legacy": 1}]
            if cached is None:
                uncached_spans.append((hr, hr_end))
                uncached_hours.append((hr, cache_key))
            hr = hr_end
        if last_full_end < range_end:
            uncached_spans.append((last_full_end, range_end))
    else:
        uncached_spans.append((range_start, range_end))
    if not uncached_spans:
        return []
    collapsed = _collapse_legacy_windows(uncached_spans)
    if len(collapsed) == 1 and collapsed[0] == (range_start, range_end):
        leg_where, leg_params = build_published_facts_where(
            service.service_id, start_time, end_time, end_inclusive=False, table=table
        )
    else:
        base_where, leg_params = build_published_facts_where(
            service.service_id, None, None, end_inclusive=False, table=table
        )
        range_parts: list[str] = []
        for idx, (lo, hi) in enumerate(collapsed):
            lo_k, hi_k = f"lr_{idx}_s", f"lr_{idx}_e"
            leg_params[lo_k] = lo
            leg_params[hi_k] = hi
            range_parts.append(
                f"(event_timestamp >= {{{lo_k}:DateTime64(3)}} AND event_timestamp < {{{hi_k}:DateTime64(3)}})"
            )
        time_sql = range_parts[0] if len(range_parts) == 1 else f"({' OR '.join(range_parts)})"
        leg_where = f"{base_where} AND {time_sql}"
    rows = service.client.execute(
        f"/* origin:legacy_requests */ SELECT toStartOfHour(event_timestamp) AS hr FROM {table} "
        f"PREWHERE capture_v1 = 0 AND {leg_where} LIMIT 1",
        leg_params,
    )
    if rows:
        hr_dt = _utc_minute_bound(rows[0].get("hr"))
        if hr_dt is not None:
            hit_hr = hr_dt.replace(minute=0, second=0, microsecond=0)
            hit_key = next((ck for h, ck in uncached_hours if h == hit_hr), None)
            if hit_key is not None:
                _legacy_requests_hour_cache.set(hit_key, True)
        return [{"legacy": 1}]
    for _, cache_key in uncached_hours:
        _legacy_requests_hour_cache.set(cache_key, False)
    return []


def _facts_scope_sql(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    filters: Mapping[str, Any] | None,
    *,
    extra_prewhere: tuple[str, ...] = (),
    summary_only: bool = False,
) -> FactsScope:
    table = request_facts_read_table()
    filter_sql, filter_params = build_clickhouse_filters(filters, service_id=service.service_id, table=table)
    prewhere_clauses = ["service_id={service_id:String}", visible_publication_fence_sql("request", table=table)]
    params: dict[str, Any] = {"service_id": service.service_id, **filter_params}
    start, end = range_value(start_time), range_value(end_time)
    if start is not None:
        prewhere_clauses.append("event_timestamp >= {start:DateTime64(3)}")
        params["start"] = start
    if end is not None:
        prewhere_clauses.append("event_timestamp < {end:DateTime64(3)}")
        params["end"] = end
    prewhere_clauses.extend(extra_prewhere)
    where_clause = f" WHERE {filter_sql}" if filter_sql != "1=1" else ""
    inner_cols = _summary_inner_columns(table) if summary_only else _base_inner_columns(table)
    outer_cols = _summary_base_columns(table) if summary_only else _base_columns(table)
    return FactsScope(
        f"(SELECT {outer_cols} FROM (SELECT {inner_cols} FROM {table} "
        f"PREWHERE {' AND '.join(prewhere_clauses)}{where_clause}))",
        params,
    )


def _facts_scope(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    filters: Mapping[str, Any] | None,
    *,
    summary_only: bool = False,
) -> FactsScope:
    return _facts_scope_sql(service, start_time, end_time, filters, summary_only=summary_only)


def _legacy_projection_rows(service: HighScaleService, start_time: str | None, end_time: str | None) -> int:
    """Rows in range written before ``_ORIGIN_MIN_SUPPORTED_SEMANTIC_VERSION``, whose cache-state counts must not be mixed in."""
    summary_where, params = _where(service.service_id, "origin_summary", start_time, end_time)
    dimension_where, dimension_params = _where(service.service_id, "origin_dimensions", start_time, end_time)
    dimension_where = dimension_where.replace("{publication_domain:String}", "{dimension_publication_domain:String}")
    params["dimension_publication_domain"] = dimension_params["publication_domain"]
    params["origin_semantic_version"] = _ORIGIN_MIN_SUPPORTED_SEMANTIC_VERSION
    legacy = "countIf(semantic_version < {origin_semantic_version:UInt8})"
    rows = service.client.execute(
        f"/* origin:semantic_versions */ SELECT (SELECT {legacy} FROM origin_minute_summary WHERE {summary_where}) + "
        f"(SELECT {legacy} FROM origin_minute_dimensions WHERE {dimension_where}) AS legacy_rows",
        params,
    )
    return int(rows[0].get("legacy_rows") or 0) if rows else 0


def _utc_minute_bound(value: object) -> datetime | None:
    if isinstance(value, datetime):
        return ensure_utc(value).replace(second=0, microsecond=0)
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return None
        return ensure_utc(range_value(stripped)).replace(second=0, microsecond=0)
    return None


def _collapse_legacy_windows(
    spans: list[tuple[datetime, datetime]],
    *,
    max_windows: int = _LEGACY_MAX_WINDOWS,
) -> list[tuple[datetime, datetime]]:
    """Merge overlapping/adjacent ``[lo, hi)`` UTC spans and cap disjoint count by merging smallest gaps."""
    if not spans:
        return []
    ordered = sorted(spans)
    merged: list[tuple[datetime, datetime]] = [ordered[0]]
    for lo, hi in ordered[1:]:
        prev_lo, prev_hi = merged[-1]
        if lo <= prev_hi:
            merged[-1] = (prev_lo, max(prev_hi, hi))
        else:
            merged.append((lo, hi))
    while len(merged) > max_windows:
        best = min(range(len(merged) - 1), key=lambda i: merged[i + 1][0] - merged[i][1])
        merged[best : best + 2] = [(merged[best][0], max(merged[best][1], merged[best + 1][1]))]
    return merged


def _legacy_windows(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    *,
    include_summary: bool,
    include_dimensions: bool,
) -> list[tuple[datetime, datetime]]:
    """Return collapsed ``[lo, hi)`` UTC minute spans holding rows with ``semantic_version < _ORIGIN_MIN_SUPPORTED_SEMANTIC_VERSION``."""
    branches: list[str] = []
    params: dict[str, Any] = {"origin_semantic_version": _ORIGIN_MIN_SUPPORTED_SEMANTIC_VERSION}
    if include_summary:
        summary_where, summary_params = _where(service.service_id, "origin_summary", start_time, end_time)
        params.update(summary_params)
        branches.append(
            "SELECT toStartOfHour(bucket_start) AS hr, min(bucket_start) AS lo, max(bucket_start) AS hi "
            f"FROM origin_minute_summary WHERE {summary_where} "
            "AND semantic_version < {origin_semantic_version:UInt8} GROUP BY hr"
        )
    if include_dimensions:
        dimension_where, dimension_params = _where(service.service_id, "origin_dimensions", start_time, end_time)
        if include_summary:
            dimension_where = dimension_where.replace(
                "{publication_domain:String}", "{dimension_publication_domain:String}"
            )
            params["dimension_publication_domain"] = dimension_params["publication_domain"]
        else:
            params.update(dimension_params)
        branches.append(
            "SELECT toStartOfHour(bucket_start) AS hr, min(bucket_start) AS lo, max(bucket_start) AS hi "
            f"FROM origin_minute_dimensions WHERE {dimension_where} "
            "AND semantic_version < {origin_semantic_version:UInt8} GROUP BY hr"
        )
    if not branches:
        return []
    if len(branches) == 1:
        sql = f"/* origin:legacy_windows */ {branches[0]} ORDER BY hr"
    else:
        sql = (
            "/* origin:legacy_windows */ SELECT hr, min(lo) AS lo, max(hi) AS hi "
            f"FROM ({' UNION ALL '.join(branches)}) GROUP BY hr ORDER BY hr"
        )
    rows = service.client.execute(sql, params)
    range_start = ensure_utc(range_value(start_time)) if start_time is not None else None
    range_end = ensure_utc(range_value(end_time)) if end_time is not None else None
    spans: list[tuple[datetime, datetime]] = []
    for row in rows:
        lo = _utc_minute_bound(row.get("lo"))
        hi_bucket = _utc_minute_bound(row.get("hi"))
        if lo is None or hi_bucket is None:
            continue
        hi = hi_bucket + timedelta(minutes=1)
        if range_start is not None:
            lo = max(lo, range_start)
        if range_end is not None:
            hi = min(hi, range_end)
        if lo < hi:
            spans.append((lo, hi))
    return _collapse_legacy_windows(spans)


def _legacy_windows_cached(
    service: HighScaleService,
    start_time: str,
    end_time: str,
    *,
    include_summary: bool,
    include_dimensions: bool,
    dim_minute_spans: tuple[tuple[int, int], ...] | None = None,
    trace: HighScaleSections | None = None,
) -> tuple[list[tuple[datetime, datetime]], list[tuple[datetime, datetime]]]:
    """Return cached per-table ``[lo, hi)`` UTC spans with ``semantic_version < ORIGIN_SEMANTIC_VERSION``."""
    bounds = _valid_utc_range(start_time, end_time)
    if bounds is None or (not include_summary and not include_dimensions):
        return [], []
    range_start, range_end = bounds
    requested: list[tuple[str, str]] = []
    if include_summary:
        requested.append(("summary", "origin_minute_summary"))
    if include_dimensions:
        requested.append(("dimensions", "origin_minute_dimensions"))
    results: dict[str, list[tuple[datetime, datetime]]] = {}
    missing: list[tuple[str, str, str]] = []
    wm_ep = _watermark_epoch(service)
    cid = client_cache_token(service.client)
    norm_s = normalize_cache_bound(start_time)
    norm_e = normalize_cache_bound(end_time)
    for label, table in requested:
        key_payload: dict[str, Any] = {
            "ep": "hs_origin_legacy_windows",
            "tbl": table,
            "cid": cid,
            "wm_ep": wm_ep,
            "s": norm_s,
            "e": norm_e,
        }
        if label == "dimensions" and dim_minute_spans is not None:
            key_payload["ms"] = list(dim_minute_spans)
        key = service_digest_key(service.service_id, key_payload)
        cached = _legacy_precheck_cache.get(key)
        if cached is not None:
            results[label] = list(cached)
        else:
            missing.append((label, table, key))
    if missing:
        branches: list[str] = []
        params: dict[str, Any] = {"origin_semantic_version": _ORIGIN_MIN_SUPPORTED_SEMANTIC_VERSION}
        missing_labels = {label for label, _, _ in missing}
        if "summary" in missing_labels:
            summary_where, summary_params = _where(service.service_id, "origin_summary", start_time, end_time)
            params.update(summary_params)
            branches.append(
                "SELECT 'summary' AS tbl, toStartOfHour(bucket_start) AS hr, "
                "min(bucket_start) AS lo, max(bucket_start) AS hi "
                f"FROM origin_minute_summary WHERE {summary_where} "
                "AND semantic_version < {origin_semantic_version:UInt8} GROUP BY hr"
            )
        if "dimensions" in missing_labels:
            dimension_where, dimension_params = _where(service.service_id, "origin_dimensions", start_time, end_time)
            if "summary" in missing_labels:
                dimension_where = dimension_where.replace(
                    "{publication_domain:String}", "{dimension_publication_domain:String}"
                )
                params["dimension_publication_domain"] = dimension_params["publication_domain"]
            else:
                params.update(dimension_params)
            dim_extra = f" AND {pk_range_or_expr(dim_minute_spans, column='bucket_start')}" if dim_minute_spans else ""
            branches.append(
                "SELECT 'dimensions' AS tbl, toStartOfHour(bucket_start) AS hr, "
                "min(bucket_start) AS lo, max(bucket_start) AS hi "
                f"FROM origin_minute_dimensions WHERE {dimension_where}{dim_extra} "
                "AND semantic_version < {origin_semantic_version:UInt8} GROUP BY hr"
            )
        sql = f"/* origin:legacy_precheck */ {' UNION ALL '.join(branches)}"
        rows = (
            trace.run(
                "legacy_precheck",
                lambda: service.client.execute(sql, params),
                source="projection",
                activity="overhead",
            )
            if trace is not None
            else service.client.execute(sql, params)
        )
        spans_by_label: dict[str, list[tuple[datetime, datetime]]] = {label: [] for label, _, _ in missing}
        for row in rows:
            tbl_label = str(row.get("tbl") or "")
            if tbl_label not in spans_by_label:
                continue
            lo = _utc_minute_bound(row.get("lo"))
            hi_bucket = _utc_minute_bound(row.get("hi"))
            if lo is None or hi_bucket is None:
                continue
            hi = hi_bucket + timedelta(minutes=1)
            lo = max(lo, range_start)
            hi = min(hi, range_end)
            if lo < hi:
                spans_by_label[tbl_label].append((lo, hi))
        for label, _, key in missing:
            collapsed = tuple(_collapse_legacy_windows(spans_by_label[label]))
            _legacy_precheck_cache.set(key, collapsed)
            results[label] = list(collapsed)
    return results.get("summary", []), results.get("dimensions", [])


def _covers_full_window(windows: list[tuple[datetime, datetime]], start_time: str | None, end_time: str | None) -> bool:
    if start_time is None or end_time is None or len(windows) != 1:
        return False
    range_start = ensure_utc(range_value(start_time))
    range_end = ensure_utc(range_value(end_time))
    return windows[0][0] <= range_start and windows[0][1] >= range_end


def _is_majority_legacy(
    windows: list[tuple[datetime, datetime]],
    start_time: str | None,
    end_time: str | None,
) -> bool:
    if start_time is None or end_time is None or not windows:
        return False
    rs = range_value(start_time)
    re = range_value(end_time)
    if rs is None or re is None:
        return False
    range_start = ensure_utc(rs)
    range_end = ensure_utc(re)
    total_s = (range_end - range_start).total_seconds()
    if total_s <= 0:
        return False
    covered_s = sum(
        max(0.0, (min(hi, range_end) - max(lo, range_start)).total_seconds())
        for lo, hi in _collapse_legacy_windows(windows)
    )
    return covered_s >= total_s * 0.5


def _legacy_facts_scope(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    filters: Mapping[str, Any] | None,
    epoch_pairs: list[tuple[int, int]],
    *,
    summary_only: bool = False,
    edges: _MinuteEdges | None = None,
) -> FactsScope:
    if edges is not None:
        edge_params: dict[str, Any] = {}
        edge_sql = _edge_time_clause(edges.slices, edge_params)
        win_sql = (
            f"({pk_range_or_expr(epoch_pairs, column='event_timestamp')} OR {edge_sql})" if epoch_pairs else edge_sql
        )
        scope = _facts_scope_sql(service, None, None, filters, extra_prewhere=(win_sql,), summary_only=summary_only)
        return FactsScope(scope.base, {**scope.params, **edge_params})
    win_sql = pk_range_or_expr(epoch_pairs, column="event_timestamp")
    return _facts_scope_sql(
        service, start_time, end_time, filters, extra_prewhere=(win_sql,), summary_only=summary_only
    )


def _centroid_expr(col: str, bounds_name: str = "_hist_bounds") -> str:
    """ClickHouse expression matching ``_common._centroid`` for a non-null finite Float64 ``col``."""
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


def _safe_float_expr(col: str) -> str:
    return f"if(isFinite(ifNull({col}, 0.0)), ifNull({col}, 0.0), 0.0)"


def _sketch_map_select(
    alias: str,
    column: str,
    *,
    is_slot: bool = False,
    already_gated_wf: bool = False,
    new_ver: int = ORIGIN_SEMANTIC_VERSION,
) -> str:
    """Aggregate a per-minute sketch into a ``sumMap`` of ``(UInt64 order key, Float64 weight)``."""
    if is_slot:
        return f"sumMap({column}_sk_k, {column}_sk_wf) AS {alias}_m"
    keys = f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, {column}_sk_v)"
    weights = f"{column}_sk_wf" if already_gated_wf else _gated_sk_wf_expr(column, new_ver)
    return f"sumMap({keys}, {weights}) AS {alias}_m"


def _sketch_select(alias: str, column: str, quantiles: tuple[float, ...]) -> str:
    """Merge the per-minute ``{column}_sk_v/_sk_wf`` histograms via ``sumMap`` and read ``quantiles``."""
    map_expr = _sketch_map_select(alias, column).rsplit(" AS ", 1)[0]
    return (
        f"{_weighted_map_quantiles_sql(f'({map_expr})', quantiles)} AS {alias}_q, arraySum(({map_expr}).2) AS {alias}_n"
    )


def _sketch_quantiles_from_map(
    alias: str,
    quantiles: tuple[float, ...],
) -> str:
    return f"{_weighted_map_quantiles_sql(f'{alias}_m', quantiles)} AS {alias}_q, arraySum({alias}_m.2) AS {alias}_n"


def _quantile(row: Mapping[str, Any], alias: str, index: int, count_key: str | None = None) -> float | None:
    """The ``index``-th requested quantile in milliseconds-ready microseconds; None with no observations."""
    if float(row.get(count_key or f"{alias}_n") or 0.0) <= 0.0:
        return None
    values = row.get(alias if count_key else f"{alias}_q") or []
    return _float_or_none(values[index]) if index < len(values) else None


def _resolve_timeseries_metric(req: Any) -> tuple[str, str, float]:
    if getattr(req, "split_by_leg", False):
        raise ValueError("high-scale Origin timeseries does not support split_by_leg")
    if req.bucket_minutes < 1:
        raise ValueError("high-scale Origin timeseries requires bucket_minutes of at least 1")
    metric_name = getattr(req, "timeseries_metric", None) or getattr(req, "metric", "ttfb") or "ttfb"
    percentile_name = getattr(req, "timeseries_percentile", None) or getattr(req, "percentile", "p95") or "p95"
    metric = _TIMESERIES_METRICS.get((metric_name, percentile_name))
    if metric is None:
        raise ValueError("high-scale Origin timeseries does not support the requested metric and percentile")
    fact_col, level = metric
    proj_col = "latency" if fact_col == "latency_us" else "ttlb"
    return fact_col, proj_col, level


def _shape_origin_summary_row(row: Mapping[str, Any]) -> dict[str, Any]:
    requests = float(row.get("requests") or 0.0)
    latency_p50 = _quantile(row, "latency", 0)
    if requests <= 0.0 or latency_p50 is None or not covers(int(row.get("captured") or 0), "ottfb"):
        return empty_origin_summary()
    status_count = float(row.get("status_count") or 0.0)
    summary = shape_origin_summary(
        int(round(float(row.get("misses") or 0.0))),
        int(round(float(row.get("passes") or 0.0))),
        _milliseconds(latency_p50),
        _milliseconds(_quantile(row, "latency", 1)),
        _milliseconds(_quantile(row, "latency", 2)),
        _milliseconds(_quantile(row, "latency", 3)),
        ottlb_p50_ms=_milliseconds(_quantile(row, "ttlb", 0)),
        ottlb_p95_ms=_milliseconds(_quantile(row, "ttlb", 1)),
        cdn_overhead_p50_ms=_milliseconds(_quantile(row, "overhead", 0)),
        origin_error_rate=(float(row.get("origin_5xx") or 0.0) / status_count if status_count > 0.0 else None),
        obytes_p50=_quantile(row, "bytes", 0),
        **_APPROX,
    )
    return _covered_summary(summary, int(row["captured"]))


def _append_map_spans(
    spans: list[tuple[datetime, datetime]],
    lo_map: object,
    hi_map: object,
    range_start: datetime | None,
    range_end: datetime | None,
) -> None:
    if (
        not isinstance(lo_map, list | tuple)
        or not isinstance(hi_map, list | tuple)
        or len(lo_map) < 2
        or len(hi_map) < 2
    ):
        return
    lo_by_hr = dict(zip(lo_map[0], lo_map[1], strict=False))
    for hr_key, hi_ts in zip(hi_map[0], hi_map[1], strict=False):
        lo_ts = lo_by_hr.get(hr_key)
        if lo_ts is None:
            continue
        lo = ensure_utc(datetime.fromtimestamp(int(lo_ts), tz=UTC)).replace(second=0, microsecond=0)
        hi = ensure_utc(datetime.fromtimestamp(int(hi_ts), tz=UTC)).replace(second=0, microsecond=0) + timedelta(
            minutes=1
        )
        if range_start is not None:
            lo = max(lo, range_start)
        if range_end is not None:
            hi = min(hi, range_end)
        if lo < hi:
            spans.append((lo, hi))


def _inline_legacy_spans_from_rows(
    rows: list[dict[str, Any]],
    start_time: str | None,
    end_time: str | None,
) -> list[tuple[datetime, datetime]] | None:
    if not rows:
        return []
    range_start = ensure_utc(range_value(start_time)) if start_time is not None else None
    range_end = ensure_utc(range_value(end_time)) if end_time is not None else None
    spans: list[tuple[datetime, datetime]] = []
    saw_key = False
    for row in rows:
        if "legacy_lo_map" in row and "legacy_hi_map" in row:
            saw_key = True
            if int(row.get("legacy_rows") or 0) > 0:
                _append_map_spans(spans, row.get("legacy_lo_map"), row.get("legacy_hi_map"), range_start, range_end)
        elif "legacy_lo" in row and "legacy_hi" in row:
            saw_key = True
            if int(row.get("legacy_rows") or 0) > 0:
                lo = _utc_minute_bound(row.get("legacy_lo"))
                hi_bucket = _utc_minute_bound(row.get("legacy_hi"))
                if lo is not None and hi_bucket is not None:
                    hi = hi_bucket + timedelta(minutes=1)
                    if range_start is not None:
                        lo = max(lo, range_start)
                    if range_end is not None:
                        hi = min(hi, range_end)
                    if lo < hi:
                        spans.append((lo, hi))
    if not saw_key:
        return None
    return _collapse_legacy_windows(spans)


def _summary_and_timeseries(
    service: HighScaleService,
    req: Any,
    start_time: str | None,
    end_time: str | None,
    *,
    legacy_event: threading.Event | None = None,
) -> tuple[dict[str, Any], dict[str, Any], list[tuple[datetime, datetime]] | None]:
    _, metric_column, level = _resolve_timeseries_metric(req)
    lat_levels: tuple[float, ...] = (0.5, 0.75, 0.95, 0.99)
    ttlb_levels: tuple[float, ...] = (0.5, 0.95)
    value_alias: str | None
    if metric_column == "latency":
        value_alias = "latency"
        if level in lat_levels:
            value_idx = lat_levels.index(level)
        else:
            lat_levels = (*lat_levels, level)
            value_idx = len(lat_levels) - 1
    elif metric_column == "ttlb":
        value_alias = "ttlb"
        if level in ttlb_levels:
            value_idx = ttlb_levels.index(level)
        else:
            ttlb_levels = (*ttlb_levels, level)
            value_idx = len(ttlb_levels) - 1
    else:
        value_alias = None
        value_idx = 0
    extra_value_select = f", {_sketch_quantiles_from_map('value', (level,))}" if value_alias is None else ""
    extra_value_map = f", {_sketch_map_select('value', metric_column)}" if value_alias is None else ""
    where, params = _where(service.service_id, "origin_summary", start_time, end_time)
    bucket_minutes = int(req.bucket_minutes)
    params["bucket_minutes"] = bucket_minutes
    params["origin_semantic_version"] = _ORIGIN_MIN_SUPPORTED_SEMANTIC_VERSION
    use_hours = bucket_minutes > 60
    leg_cond = "semantic_version < {origin_semantic_version:UInt8}"
    leg_span_select = (
        f"minMapIf([toUnixTimestamp(toStartOfHour(bucket_start))], [toUnixTimestamp(bucket_start)], {leg_cond}) "
        "AS legacy_lo_map, "
        f"maxMapIf([toUnixTimestamp(toStartOfHour(bucket_start))], [toUnixTimestamp(bucket_start)], {leg_cond}) "
        "AS legacy_hi_map"
        if use_hours
        else f"minIf(bucket_start, {leg_cond}) AS legacy_lo, maxIf(bucket_start, {leg_cond}) AS legacy_hi"
    )
    rows = service.client.execute(
        "/* origin:summary_ts */ "
        "SELECT out_is_summary, time, captured, legacy_rows, "
        f"{'legacy_lo_map, legacy_hi_map' if use_hours else 'legacy_lo, legacy_hi'}, "
        "requests, misses, passes, origin_5xx, status_count, "
        f"{_sketch_quantiles_from_map('latency', lat_levels)}, "
        f"{_sketch_quantiles_from_map('ttlb', ttlb_levels)}, "
        f"{_sketch_quantiles_from_map('overhead', (0.5,))}, "
        f"{_sketch_quantiles_from_map('bytes', (0.5,))}"
        f"{extra_value_select} "
        "FROM ("
        "SELECT "
        "grouping(time) AS out_is_summary, "
        "time, "
        "groupBitAnd(capture_v1) AS captured, "
        f"countIf({leg_cond}) AS legacy_rows, "
        f"{leg_span_select}, "
        f"sum({_gated_col_expr('requests', ORIGIN_SEMANTIC_VERSION)}) AS requests, "
        f"sum({_gated_col_expr('misses', ORIGIN_SEMANTIC_VERSION)}) AS misses, "
        f"sum({_gated_col_expr('passes', ORIGIN_SEMANTIC_VERSION)}) AS passes, "
        f"sum({_gated_col_expr('origin_5xx', ORIGIN_SEMANTIC_VERSION)}) AS origin_5xx, "
        f"sum({_gated_col_expr('status_count', ORIGIN_SEMANTIC_VERSION)}) AS status_count, "
        f"{_sketch_map_select('latency', 'latency')}, "
        f"{_sketch_map_select('ttlb', 'ttlb')}, "
        f"{_sketch_map_select('overhead', 'overhead')}, "
        f"{_sketch_map_select('bytes', 'origin_bytes')}"
        f"{extra_value_map} "
        "FROM ("
        "SELECT bucket_start, capture_v1, semantic_version, "
        "requests, w_requests, misses, w_misses, passes, w_passes, "
        "origin_5xx, w_origin_5xx, status_count, w_status_count, "
        "latency_sk_v, latency_sk_w, latency_sk_wf, "
        "ttlb_sk_v, ttlb_sk_w, ttlb_sk_wf, "
        "overhead_sk_v, overhead_sk_w, overhead_sk_wf, "
        "origin_bytes_sk_v, origin_bytes_sk_w, origin_bytes_sk_wf, "
        "toStartOfInterval(bucket_start, toIntervalMinute({bucket_minutes:UInt32})) AS time "
        f"FROM origin_minute_summary WHERE {where}"
        ") "
        "GROUP BY GROUPING SETS ((time), ())"
        ") "
        "ORDER BY out_is_summary ASC, time ASC",
        params,
    )
    summary_row = next((r for r in rows if int(r.get("out_is_summary") or 0) == 1), None)
    global_captured = int(summary_row.get("captured") or 0) if summary_row is not None else 0
    val_n_key = f"{value_alias}_n" if value_alias is not None else "value_n"
    val_q_key = f"{value_alias}_q" if value_alias is not None else "value_q"
    ts_rows = [
        {
            **r,
            "captured": global_captured,
            "miss_count": int(round(float(r.get("misses") or 0.0))),
            **(
                {
                    "value_n": r.get(val_n_key),
                    "value_q": [q[value_idx]] if (q := r.get(val_q_key) or []) and value_idx < len(q) else [],
                }
                if value_alias is not None
                else {}
            ),
        }
        for r in rows
        if int(r.get("out_is_summary") or 0) == 0 and float(r.get(val_n_key) or 0.0) > 0.0
    ]
    legacy_spans: list[tuple[datetime, datetime]] | None = None
    if summary_row is not None and int(summary_row.get("legacy_rows") or 0) > 0:
        if legacy_event is not None:
            legacy_event.set()
        span_source = [summary_row] if use_hours else [r for r in rows if int(r.get("out_is_summary") or 0) == 0]
        legacy_spans = _inline_legacy_spans_from_rows(span_source, start_time, end_time)
    return (
        _shape_origin_summary_row(summary_row or {}),
        _shape_origin_timeseries_rows(ts_rows, metric_column=metric_column),
        legacy_spans,
    )


def _hybrid_summary_and_timeseries(
    service: HighScaleService,
    req: Any,
    start_time: str | None,
    end_time: str | None,
    facts: FactsScope,
    epoch_pairs: list[tuple[int, int]],
) -> tuple[dict[str, Any], dict[str, Any]]:
    _, metric_column, level = _resolve_timeseries_metric(req)
    lat_levels: tuple[float, ...] = (0.5, 0.75, 0.95, 0.99)
    ttlb_levels: tuple[float, ...] = (0.5, 0.95)
    if metric_column == "latency":
        value_alias = "latency"
        if level in lat_levels:
            value_idx = lat_levels.index(level)
        else:
            lat_levels = (*lat_levels, level)
            value_idx = len(lat_levels) - 1
    else:
        value_alias = "ttlb"
        if level in ttlb_levels:
            value_idx = ttlb_levels.index(level)
        else:
            ttlb_levels = (*ttlb_levels, level)
            value_idx = len(ttlb_levels) - 1
    proj_where, proj_params = _where(service.service_id, "origin_summary", start_time, end_time)
    proj_where_eff = _hybrid_proj_where(proj_where, epoch_pairs)
    params = {**proj_params, **facts.params, "bucket_minutes": int(req.bucket_minutes)}
    proj_leg = (
        "SELECT capture_v1 AS captured, "
        "toStartOfInterval(bucket_start, toIntervalMinute({bucket_minutes:UInt32})) AS time, "
        f"{_gated_col_expr('requests', ORIGIN_SEMANTIC_VERSION, alias='requests')}, "
        f"{_gated_col_expr('misses', ORIGIN_SEMANTIC_VERSION, alias='misses')}, "
        f"{_gated_col_expr('passes', ORIGIN_SEMANTIC_VERSION, alias='passes')}, "
        f"{_gated_col_expr('origin_5xx', ORIGIN_SEMANTIC_VERSION, alias='origin_5xx')}, "
        f"{_gated_col_expr('status_count', ORIGIN_SEMANTIC_VERSION, alias='status_count')}, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, latency_sk_v) AS latency_sk_k, "
        f"{_gated_sk_wf_expr('latency', ORIGIN_SEMANTIC_VERSION, alias='latency_sk_wf')}, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, ttlb_sk_v) AS ttlb_sk_k, "
        f"{_gated_sk_wf_expr('ttlb', ORIGIN_SEMANTIC_VERSION, alias='ttlb_sk_wf')}, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, overhead_sk_v) AS overhead_sk_k, "
        f"{_gated_sk_wf_expr('overhead', ORIGIN_SEMANTIC_VERSION, alias='overhead_sk_wf')}, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, origin_bytes_sk_v) AS origin_bytes_sk_k, "
        f"{_gated_sk_wf_expr('origin_bytes', ORIGIN_SEMANTIC_VERSION, alias='origin_bytes_sk_wf')} "
        f"FROM origin_minute_summary WHERE {proj_where_eff}"
    )
    facts_leg = (
        "SELECT capture_v1 AS captured, time, requests, misses, passes, origin_5xx, status_count, "
        f"{_sk_slot_keys_to_f64_keys_expr('lat_m.1')} AS latency_sk_k, lat_m.2 AS latency_sk_wf, "
        f"{_sk_slot_keys_to_f64_keys_expr('ttlb_m.1')} AS ttlb_sk_k, ttlb_m.2 AS ttlb_sk_wf, "
        f"{_sk_slot_keys_to_f64_keys_expr('ovh_m.1')} AS overhead_sk_k, ovh_m.2 AS overhead_sk_wf, "
        f"{_sk_slot_keys_to_f64_keys_expr('byt_m.1')} AS origin_bytes_sk_k, byt_m.2 AS origin_bytes_sk_wf "
        "FROM ("
        "SELECT "
        "groupBitAnd(capture_v1) AS capture_v1, "
        "toDateTime(toStartOfInterval(event_timestamp, toIntervalMinute({bucket_minutes:UInt32})), 'UTC') AS time, "
        "sumIf(_sample_weight, latency_us IS NOT NULL) AS requests, "
        f"sumIf(_sample_weight, latency_us IS NOT NULL AND {_CACHE_MISS_EXPR}) AS misses, "
        f"sumIf(_sample_weight, latency_us IS NOT NULL AND {_CACHE_PASS_EXPR}) AS passes, "
        "sumIf(_sample_weight, latency_us IS NOT NULL AND status BETWEEN 500 AND 599) AS origin_5xx, "
        "sumIf(_sample_weight, latency_us IS NOT NULL AND status IS NOT NULL) AS status_count, "
        "sumMapIf([lat_s], [_sample_weight], lat_ok) AS lat_m, "
        "sumMapIf([ttlb_s], [_sample_weight], ttlb_ok) AS ttlb_m, "
        "sumMapIf([ovh_s], [_sample_weight], ovh_ok) AS ovh_m, "
        "sumMapIf([byt_s], [_sample_weight], byt_ok) AS byt_m "
        "FROM ("
        "SELECT event_timestamp, capture_v1, _sample_weight, latency_us, status, _cache_base, "
        "lat_ok, ttlb_ok, ovh_ok, byt_ok, "
        f"{_sk_slot_expr('lat_v')} AS lat_s, "
        f"{_sk_slot_expr('ttlb_v')} AS ttlb_s, "
        f"{_sk_slot_expr('ovh_v')} AS ovh_s, "
        f"{_sk_slot_expr('byt_v')} AS byt_s "
        "FROM ("
        "SELECT event_timestamp, capture_v1, _sample_weight, latency_us, status, _cache_base, "
        "latency_us IS NOT NULL AND isFinite(ifNull(latency_us, 0.0)) AS lat_ok, "
        "latency_us IS NOT NULL AND ottlb_us IS NOT NULL AND isFinite(ifNull(ottlb_us, 0.0)) AS ttlb_ok, "
        "latency_us IS NOT NULL AND ottlb_us IS NOT NULL AND elapsed_us IS NOT NULL "
        "AND isFinite(ifNull(elapsed_us - ottlb_us, 0.0)) AS ovh_ok, "
        "latency_us IS NOT NULL AND obytes >= 0 AS byt_ok, "
        f"{_safe_float_expr('latency_us')} AS lat_v, "
        f"{_safe_float_expr('ottlb_us')} AS ttlb_v, "
        f"{_safe_float_expr('elapsed_us - ottlb_us')} AS ovh_v, "
        "toFloat64(if(obytes >= 0, ifNull(obytes, 0), 0)) AS byt_v "
        f"FROM {facts.base}"
        ")"
        ") GROUP BY time"
        ")"
    )
    rows = service.client.execute(
        f"/* origin:summary_ts */ WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
        "SELECT out_is_summary, time, captured, requests, misses, passes, origin_5xx, status_count, "
        f"{_sketch_quantiles_from_map('latency', lat_levels)}, "
        f"{_sketch_quantiles_from_map('ttlb', ttlb_levels)}, "
        f"{_sketch_quantiles_from_map('overhead', (0.5,))}, "
        f"{_sketch_quantiles_from_map('bytes', (0.5,))} "
        "FROM ("
        "SELECT "
        "grouping(time) AS out_is_summary, "
        "time, "
        "groupBitAnd(captured) AS captured, "
        "sum(requests) AS requests, sum(misses) AS misses, sum(passes) AS passes, "
        "sum(origin_5xx) AS origin_5xx, sum(status_count) AS status_count, "
        f"{_sketch_map_select('latency', 'latency', is_slot=True)}, "
        f"{_sketch_map_select('ttlb', 'ttlb', is_slot=True)}, "
        f"{_sketch_map_select('overhead', 'overhead', is_slot=True)}, "
        f"{_sketch_map_select('bytes', 'origin_bytes', is_slot=True)} "
        f"FROM ({proj_leg} UNION ALL {facts_leg}) "
        "GROUP BY GROUPING SETS ((time), ())"
        ") "
        "ORDER BY out_is_summary ASC, time ASC",
        params,
    )
    summary_row = next((r for r in rows if int(r.get("out_is_summary") or 0) == 1), None)
    global_captured = int(summary_row.get("captured") or 0) if summary_row is not None else 0
    val_n_key = f"{value_alias}_n"
    val_q_key = f"{value_alias}_q"
    ts_rows = [
        {
            **r,
            "captured": global_captured,
            "miss_count": int(round(float(r.get("misses") or 0.0))),
            "value_n": r.get(val_n_key),
            "value_q": [q[value_idx]] if (q := r.get(val_q_key) or []) and value_idx < len(q) else [],
        }
        for r in rows
        if int(r.get("out_is_summary") or 0) == 0 and float(r.get(val_n_key) or 0.0) > 0.0
    ]
    return (
        _shape_origin_summary_row(summary_row or {}),
        _shape_origin_timeseries_rows(ts_rows, metric_column=metric_column),
    )


def _origin_summary(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    *,
    legacy_event: threading.Event | None = None,
) -> dict[str, Any]:
    where, params = _where(service.service_id, "origin_summary", start_time, end_time)
    params["origin_semantic_version"] = _ORIGIN_MIN_SUPPORTED_SEMANTIC_VERSION
    rows = service.client.execute(
        "/* origin:summary */ "
        "SELECT captured, legacy_rows, requests, misses, passes, origin_5xx, status_count, "
        f"{_sketch_quantiles_from_map('latency', (0.5, 0.75, 0.95, 0.99))}, "
        f"{_sketch_quantiles_from_map('ttlb', (0.5, 0.95))}, "
        f"{_sketch_quantiles_from_map('overhead', (0.5,))}, "
        f"{_sketch_quantiles_from_map('bytes', (0.5,))} "
        "FROM ("
        "SELECT "
        "groupBitAnd(capture_v1) AS captured, "
        "countIf(semantic_version < {origin_semantic_version:UInt8}) AS legacy_rows, "
        f"sum({_gated_col_expr('requests', ORIGIN_SEMANTIC_VERSION)}) AS requests, "
        f"sum({_gated_col_expr('misses', ORIGIN_SEMANTIC_VERSION)}) AS misses, "
        f"sum({_gated_col_expr('passes', ORIGIN_SEMANTIC_VERSION)}) AS passes, "
        f"sum({_gated_col_expr('origin_5xx', ORIGIN_SEMANTIC_VERSION)}) AS origin_5xx, "
        f"sum({_gated_col_expr('status_count', ORIGIN_SEMANTIC_VERSION)}) AS status_count, "
        f"{_sketch_map_select('latency', 'latency')}, "
        f"{_sketch_map_select('ttlb', 'ttlb')}, "
        f"{_sketch_map_select('overhead', 'overhead')}, "
        f"{_sketch_map_select('bytes', 'origin_bytes')} "
        f"FROM origin_minute_summary WHERE {where})",
        params,
    )
    row = rows[0] if rows else {}
    if legacy_event is not None and int(row.get("legacy_rows") or 0) > 0:
        legacy_event.set()
    return _shape_origin_summary_row(row)


def _hybrid_summary(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    facts: FactsScope,
    epoch_pairs: list[tuple[int, int]],
) -> dict[str, Any]:
    proj_where, proj_params = _where(service.service_id, "origin_summary", start_time, end_time)
    proj_where_eff = _hybrid_proj_where(proj_where, epoch_pairs)
    params = {**proj_params, **facts.params}
    facts_leg = (
        "SELECT capture_v1 AS captured, requests, misses, passes, origin_5xx, status_count, "
        f"{_sk_slot_keys_to_f64_keys_expr('lat_m.1')} AS latency_sk_k, lat_m.2 AS latency_sk_wf, "
        f"{_sk_slot_keys_to_f64_keys_expr('ttlb_m.1')} AS ttlb_sk_k, ttlb_m.2 AS ttlb_sk_wf, "
        f"{_sk_slot_keys_to_f64_keys_expr('ovh_m.1')} AS overhead_sk_k, ovh_m.2 AS overhead_sk_wf, "
        f"{_sk_slot_keys_to_f64_keys_expr('byt_m.1')} AS origin_bytes_sk_k, byt_m.2 AS origin_bytes_sk_wf "
        "FROM ("
        "SELECT "
        "groupBitAnd(capture_v1) AS capture_v1, "
        "sumIf(_sample_weight, latency_us IS NOT NULL) AS requests, "
        f"sumIf(_sample_weight, latency_us IS NOT NULL AND {_CACHE_MISS_EXPR}) AS misses, "
        f"sumIf(_sample_weight, latency_us IS NOT NULL AND {_CACHE_PASS_EXPR}) AS passes, "
        "sumIf(_sample_weight, latency_us IS NOT NULL AND status BETWEEN 500 AND 599) AS origin_5xx, "
        "sumIf(_sample_weight, latency_us IS NOT NULL AND status IS NOT NULL) AS status_count, "
        "sumMapIf([lat_s], [_sample_weight], lat_ok) AS lat_m, "
        "sumMapIf([ttlb_s], [_sample_weight], ttlb_ok) AS ttlb_m, "
        "sumMapIf([ovh_s], [_sample_weight], ovh_ok) AS ovh_m, "
        "sumMapIf([byt_s], [_sample_weight], byt_ok) AS byt_m "
        "FROM ("
        "SELECT capture_v1, _sample_weight, latency_us, status, _cache_base, lat_ok, ttlb_ok, ovh_ok, byt_ok, "
        f"{_sk_slot_expr('lat_v')} AS lat_s, "
        f"{_sk_slot_expr('ttlb_v')} AS ttlb_s, "
        f"{_sk_slot_expr('ovh_v')} AS ovh_s, "
        f"{_sk_slot_expr('byt_v')} AS byt_s "
        "FROM ("
        "SELECT capture_v1, _sample_weight, latency_us, status, _cache_base, "
        "latency_us IS NOT NULL AND isFinite(ifNull(latency_us, 0.0)) AS lat_ok, "
        "latency_us IS NOT NULL AND ottlb_us IS NOT NULL AND isFinite(ifNull(ottlb_us, 0.0)) AS ttlb_ok, "
        "latency_us IS NOT NULL AND ottlb_us IS NOT NULL AND elapsed_us IS NOT NULL "
        "AND isFinite(ifNull(elapsed_us - ottlb_us, 0.0)) AS ovh_ok, "
        "latency_us IS NOT NULL AND obytes >= 0 AS byt_ok, "
        f"{_safe_float_expr('latency_us')} AS lat_v, "
        f"{_safe_float_expr('ottlb_us')} AS ttlb_v, "
        f"{_safe_float_expr('elapsed_us - ottlb_us')} AS ovh_v, "
        "toFloat64(if(obytes >= 0, ifNull(obytes, 0), 0)) AS byt_v "
        f"FROM {facts.base}"
        ")"
        ") GROUP BY () HAVING count() > 0"
        ")"
    )
    proj_leg = (
        "SELECT capture_v1 AS captured, "
        f"{_gated_col_expr('requests', ORIGIN_SEMANTIC_VERSION, alias='requests')}, "
        f"{_gated_col_expr('misses', ORIGIN_SEMANTIC_VERSION, alias='misses')}, "
        f"{_gated_col_expr('passes', ORIGIN_SEMANTIC_VERSION, alias='passes')}, "
        f"{_gated_col_expr('origin_5xx', ORIGIN_SEMANTIC_VERSION, alias='origin_5xx')}, "
        f"{_gated_col_expr('status_count', ORIGIN_SEMANTIC_VERSION, alias='status_count')}, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, latency_sk_v) AS latency_sk_k, "
        f"{_gated_sk_wf_expr('latency', ORIGIN_SEMANTIC_VERSION, alias='latency_sk_wf')}, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, ttlb_sk_v) AS ttlb_sk_k, "
        f"{_gated_sk_wf_expr('ttlb', ORIGIN_SEMANTIC_VERSION, alias='ttlb_sk_wf')}, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, overhead_sk_v) AS overhead_sk_k, "
        f"{_gated_sk_wf_expr('overhead', ORIGIN_SEMANTIC_VERSION, alias='overhead_sk_wf')}, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, origin_bytes_sk_v) AS origin_bytes_sk_k, "
        f"{_gated_sk_wf_expr('origin_bytes', ORIGIN_SEMANTIC_VERSION, alias='origin_bytes_sk_wf')} "
        f"FROM origin_minute_summary WHERE {proj_where_eff}"
    )
    rows = service.client.execute(
        f"/* origin:summary */ WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
        "SELECT captured, requests, misses, passes, origin_5xx, status_count, "
        f"{_sketch_quantiles_from_map('latency', (0.5, 0.75, 0.95, 0.99))}, "
        f"{_sketch_quantiles_from_map('ttlb', (0.5, 0.95))}, "
        f"{_sketch_quantiles_from_map('overhead', (0.5,))}, "
        f"{_sketch_quantiles_from_map('bytes', (0.5,))} "
        "FROM ("
        "SELECT "
        "groupBitAnd(captured) AS captured, "
        "sum(requests) AS requests, sum(misses) AS misses, sum(passes) AS passes, "
        "sum(origin_5xx) AS origin_5xx, sum(status_count) AS status_count, "
        f"{_sketch_map_select('latency', 'latency', is_slot=True)}, "
        f"{_sketch_map_select('ttlb', 'ttlb', is_slot=True)}, "
        f"{_sketch_map_select('overhead', 'overhead', is_slot=True)}, "
        f"{_sketch_map_select('bytes', 'origin_bytes', is_slot=True)} "
        f"FROM ({proj_leg} UNION ALL {facts_leg}))",
        params,
    )
    return _shape_origin_summary_row(rows[0] if rows else {})


def _covered_summary(summary: dict[str, Any], captured: int) -> dict[str, Any]:
    if not covers(captured, "ottlb"):
        summary["ottlb_p50_ms"] = summary["ottlb_p95_ms"] = None
    if not covers(captured, "ottlb", "elapsed"):
        summary["cdn_overhead_p50_ms"] = None
    if not covers(captured, "obytes"):
        summary["obytes_p50"] = None
    if not covers(captured, "ost"):
        summary["origin_error_rate"] = None
    if not covers(captured, "cache"):
        summary["total_misses"] = summary["total_passes"] = None
    return summary


def _shape_origin_timeseries_rows(rows: list[dict[str, Any]], *, metric_column: str) -> dict[str, Any]:
    required = ("ottfb", "ottlb") if metric_column == "ttlb" else ("ottfb",)
    if rows and not covers(int(rows[0].get("captured") or 0), *required):
        rows = []
    return {
        "has_data": bool(rows),
        "series": [
            {
                "time": safe_iso(row["time"]),
                "miss_count": int(round(float(row.get("miss_count") or 0.0))),
                "value": _milliseconds(_quantile(row, "value", 0)),
            }
            for row in rows
        ],
        **_APPROX,
    }


def _timeseries(
    service: HighScaleService,
    req: Any,
    start_time: str | None,
    end_time: str | None,
    *,
    legacy_event: threading.Event | None = None,
) -> dict[str, Any]:
    _, metric_column, level = _resolve_timeseries_metric(req)
    where, params = _where(service.service_id, "origin_summary", start_time, end_time)
    params["bucket_minutes"] = int(req.bucket_minutes)
    params["origin_semantic_version"] = _ORIGIN_MIN_SUPPORTED_SEMANTIC_VERSION
    rows = service.client.execute(
        "/* origin:timeseries */ "
        f"SELECT groupBitAnd(capture_v1) OVER () AS captured, legacy_rows, time, miss_count, "
        f"{_sketch_quantiles_from_map('value', (level,))} "
        "FROM ("
        "SELECT "
        "groupBitAnd(capture_v1) AS capture_v1, "
        "sum(countIf(semantic_version < {origin_semantic_version:UInt8})) OVER () AS legacy_rows, "
        "toStartOfInterval(bucket_start, toIntervalMinute({bucket_minutes:UInt32})) AS time, "
        f"sum({_gated_col_expr('misses', ORIGIN_SEMANTIC_VERSION)}) AS miss_count, "
        f"{_sketch_map_select('value', metric_column)} "
        f"FROM origin_minute_summary WHERE {where} "
        "GROUP BY time"
        ") QUALIFY value_n > 0 ORDER BY time",
        params,
    )
    if legacy_event is not None and any(int(r.get("legacy_rows") or 0) > 0 for r in rows):
        legacy_event.set()
    return _shape_origin_timeseries_rows(rows, metric_column=metric_column)


def _hybrid_timeseries(
    service: HighScaleService,
    req: Any,
    start_time: str | None,
    end_time: str | None,
    facts: FactsScope,
    epoch_pairs: list[tuple[int, int]],
) -> dict[str, Any]:
    fact_col, metric_column, level = _resolve_timeseries_metric(req)
    proj_where, proj_params = _where(service.service_id, "origin_summary", start_time, end_time)
    proj_where_eff = _hybrid_proj_where(proj_where, epoch_pairs)
    params = {**proj_params, **facts.params, "bucket_minutes": int(req.bucket_minutes)}
    proj_leg = (
        "SELECT capture_v1, "
        "toStartOfInterval(bucket_start, toIntervalMinute({bucket_minutes:UInt32})) AS time, "
        f"{_gated_col_expr('misses', ORIGIN_SEMANTIC_VERSION, alias='miss_count')}, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, {metric_column}_sk_v) AS value_sk_k, "
        f"{_gated_sk_wf_expr(metric_column, ORIGIN_SEMANTIC_VERSION, alias='value_sk_wf')} "
        f"FROM origin_minute_summary WHERE {proj_where_eff}"
    )
    facts_leg = (
        f"SELECT capture_v1, time, miss_count, {_sk_slot_keys_to_f64_keys_expr('val_m.1')} AS value_sk_k, val_m.2 AS value_sk_wf "
        "FROM ("
        "SELECT "
        "groupBitAnd(capture_v1) AS capture_v1, "
        "toDateTime(toStartOfInterval(event_timestamp, toIntervalMinute({bucket_minutes:UInt32})), 'UTC') AS time, "
        f"sumIf(_sample_weight, latency_us IS NOT NULL AND {_CACHE_MISS_EXPR}) AS miss_count, "
        "sumMapIf([val_s], [_sample_weight], val_ok) AS val_m "
        "FROM ("
        "SELECT event_timestamp, capture_v1, _sample_weight, latency_us, _cache_base, val_ok, "
        f"{_sk_slot_expr('val_v')} AS val_s "
        "FROM ("
        "SELECT event_timestamp, capture_v1, _sample_weight, latency_us, _cache_base, "
        f"latency_us IS NOT NULL AND {fact_col} IS NOT NULL AND isFinite(ifNull({fact_col}, 0.0)) AS val_ok, "
        f"{_safe_float_expr(fact_col)} AS val_v "
        f"FROM {facts.base}"
        ")"
        ") GROUP BY time"
        ")"
    )
    rows = service.client.execute(
        f"/* origin:timeseries */ WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
        f"SELECT groupBitAnd(capture_v1) OVER () AS captured, time, miss_count, "
        f"{_sketch_quantiles_from_map('value', (level,))} "
        "FROM ("
        "SELECT groupBitAnd(capture_v1) AS capture_v1, time, "
        "sum(miss_count) AS miss_count, "
        f"{_sketch_map_select('value', 'value', is_slot=True)} "
        f"FROM ({proj_leg} UNION ALL {facts_leg}) "
        "GROUP BY time"
        ") QUALIFY value_n > 0 ORDER BY time",
        params,
    )
    return _shape_origin_timeseries_rows(rows, metric_column=metric_column)


_FACTS_DIM_SPECS: dict[str, tuple[str, str, str]] = {
    "url": ("url_key", "if(latency_us IS NOT NULL, url, '')", "url_key != '' AND count() >= {min_requests:UInt64}"),
    "status": (
        "status_key",
        "toInt32(multiIf(status IS NULL, -2, status BETWEEN 100 AND 599, status, -1))",
        "status_key != -2",
    ),
    "edge": ("edge_key", "if(latency_us IS NOT NULL AND edge_s != '', edge_s, '')", "edge_key != ''"),
    "pop": ("pop_key", "if(latency_us IS NOT NULL AND pop != '', pop, '')", "pop_key != ''"),
    "oip": ("oip_key", "if(status IS NOT NULL AND oip != '', oip, '')", "oip_key != '' AND count() >= 10"),
}


def _shape_facts_summary_row(row: Mapping[str, Any]) -> dict[str, Any]:
    requests = int(row.get("requests") or 0)
    if requests == 0 or not covers(int(row.get("captured") or 0), "ottfb"):
        return empty_origin_summary(**_NOT_APPROX)
    status_count = int(row.get("status_count") or 0)
    overhead_n = int(row.get("overhead_n") or 0)
    bytes_n = int(row.get("bytes_n") or 0)
    summary = shape_origin_summary(
        int(row.get("misses") or 0),
        int(row.get("passes") or 0),
        _milliseconds(_quantile(row, "latency_q", 0, "requests")),
        _milliseconds(_quantile(row, "latency_q", 1, "requests")),
        _milliseconds(_quantile(row, "latency_q", 2, "requests")),
        _milliseconds(_quantile(row, "latency_q", 3, "requests")),
        ottlb_p50_ms=_milliseconds(_quantile(row, "ttlb_q", 0, "ttlb_n")),
        ottlb_p95_ms=_milliseconds(_quantile(row, "ttlb_q", 1, "ttlb_n")),
        cdn_overhead_p50_ms=_milliseconds(float(row["overhead_q"])) if overhead_n else None,
        origin_error_rate=int(row.get("origin_5xx") or 0) / status_count if status_count else None,
        obytes_p50=float(row["bytes_q"]) if bytes_n else None,
        **_NOT_APPROX,
    )
    return _covered_summary(summary, int(row["captured"]))


def _shape_facts_timeseries_rows(
    rows: list[dict[str, Any]],
    *,
    column: str,
    captured: int,
    time_key: str = "time",
    miss_key: str = "miss_count",
    value_key: str = "value",
    value_n_key: str = "value_n",
) -> dict[str, Any]:
    required = ("ottfb", "ottlb") if column == "ottlb_us" else ("ottfb",)
    if rows and not covers(captured, *required):
        rows = []
    return {
        "has_data": bool(rows),
        "series": [
            {
                "time": safe_iso(row[time_key]),
                "miss_count": int(row.get(miss_key) or 0),
                "value": _milliseconds(row[value_key]) if int(row.get(value_n_key) or 0) else None,
            }
            for row in rows
        ],
        **_NOT_APPROX,
    }


def _facts_summary(service: HighScaleService, facts: FactsScope) -> dict[str, Any]:
    rows = service.client.execute(
        "/* origin:facts_summary */ SELECT "
        "groupBitAnd(capture_v1) AS captured, "
        "countIf(latency_us IS NOT NULL) AS requests, "
        f"countIf(latency_us IS NOT NULL AND {_CACHE_MISS_EXPR}) AS misses, "
        f"countIf(latency_us IS NOT NULL AND {_CACHE_PASS_EXPR}) AS passes, "
        "countIf(latency_us IS NOT NULL AND status BETWEEN 500 AND 599) AS origin_5xx, "
        "countIf(latency_us IS NOT NULL AND status IS NOT NULL) AS status_count, "
        "quantilesExact(0.5, 0.75, 0.95, 0.99)(latency_us) AS latency_q, "
        "countIf(latency_us IS NOT NULL AND ottlb_us IS NOT NULL) AS ttlb_n, "
        "quantilesExactIf(0.5, 0.95)(ottlb_us, latency_us IS NOT NULL AND ottlb_us IS NOT NULL) AS ttlb_q, "
        "countIf(latency_us IS NOT NULL AND ottlb_us IS NOT NULL AND elapsed_us IS NOT NULL) AS overhead_n, "
        "quantileExactIf(0.5)(elapsed_us - ottlb_us, "
        "latency_us IS NOT NULL AND ottlb_us IS NOT NULL AND elapsed_us IS NOT NULL) AS overhead_q, "
        "countIf(latency_us IS NOT NULL AND obytes >= 0) AS bytes_n, "
        "quantileExactIf(0.5)(toFloat64(obytes), latency_us IS NOT NULL AND obytes >= 0) AS bytes_q "
        f"FROM {facts.base}",
        facts.params,
    )
    return _shape_facts_summary_row(rows[0] if rows else {})


def _facts_timeseries(service: HighScaleService, facts: FactsScope, req: Any) -> dict[str, Any]:
    column, _, level = _resolve_timeseries_metric(req)
    rows = service.client.execute(
        "/* origin:facts_timeseries */ SELECT "
        f"{_RANGE_CAPTURE}, "
        "toStartOfInterval(event_timestamp, toIntervalMinute({bucket_minutes:UInt32})) AS time, "
        f"countIf(latency_us IS NOT NULL AND {_CACHE_MISS_EXPR}) AS miss_count, "
        f"countIf(latency_us IS NOT NULL AND {column} IS NOT NULL) AS value_n, "
        f"quantileExactIf({level})({column}, latency_us IS NOT NULL) AS value "
        f"FROM {facts.base} GROUP BY time QUALIFY value_n > 0 ORDER BY time",
        {**facts.params, "bucket_minutes": int(req.bucket_minutes)},
    )
    captured = int(rows[0].get("captured") or 0) if rows else 0
    return _shape_facts_timeseries_rows(rows, column=column, captured=captured)


def _facts_summary_and_timeseries(
    service: HighScaleService, facts: FactsScope, req: Any
) -> tuple[dict[str, Any], dict[str, Any]]:
    column, metric_column, level = _resolve_timeseries_metric(req)
    lat_levels: tuple[float, ...] = (0.5, 0.75, 0.95, 0.99)
    ttlb_levels: tuple[float, ...] = (0.5, 0.95)
    if metric_column == "latency":
        value_q_key = "latency_q"
        value_n_key = "requests"
        if level in lat_levels:
            value_idx = lat_levels.index(level)
        else:
            lat_levels = (*lat_levels, level)
            value_idx = len(lat_levels) - 1
    else:
        value_q_key = "ttlb_q"
        value_n_key = "ttlb_n"
        if level in ttlb_levels:
            value_idx = ttlb_levels.index(level)
        else:
            ttlb_levels = (*ttlb_levels, level)
            value_idx = len(ttlb_levels) - 1
    lat_levels_sql = ", ".join(str(x) for x in lat_levels)
    ttlb_levels_sql = ", ".join(str(x) for x in ttlb_levels)
    rows = service.client.execute(
        "/* origin:facts_summary_ts */ SELECT "
        "grouping(ts_bucket) AS out_is_summary, "
        "ts_bucket AS out_time, "
        "groupBitAnd(b_captured) AS captured, "
        "sum(b_requests) AS requests, "
        "sum(b_misses) AS misses, "
        "sum(b_passes) AS passes, "
        "sum(b_origin_5xx) AS origin_5xx, "
        "sum(b_status_count) AS status_count, "
        f"quantilesExactMerge({lat_levels_sql})(b_latency_st) AS latency_q, "
        "sum(b_ttlb_n) AS ttlb_n, "
        f"quantilesExactIfMerge({ttlb_levels_sql})(b_ttlb_st) AS ttlb_q, "
        "sum(b_overhead_n) AS overhead_n, "
        "quantileExactIfMerge(0.5)(b_overhead_st) AS overhead_q, "
        "sum(b_bytes_n) AS bytes_n, "
        "quantileExactIfMerge(0.5)(b_bytes_st) AS bytes_q "
        "FROM ("
        "SELECT ts_bucket, "
        "groupBitAnd(capture_v1) AS b_captured, "
        "countIf(latency_us IS NOT NULL) AS b_requests, "
        f"countIf(latency_us IS NOT NULL AND {_CACHE_MISS_EXPR}) AS b_misses, "
        f"countIf(latency_us IS NOT NULL AND {_CACHE_PASS_EXPR}) AS b_passes, "
        "countIf(latency_us IS NOT NULL AND status BETWEEN 500 AND 599) AS b_origin_5xx, "
        "countIf(latency_us IS NOT NULL AND status IS NOT NULL) AS b_status_count, "
        f"quantilesExactState({lat_levels_sql})(latency_us) AS b_latency_st, "
        "countIf(latency_us IS NOT NULL AND ottlb_us IS NOT NULL) AS b_ttlb_n, "
        f"quantilesExactIfState({ttlb_levels_sql})(ottlb_us, latency_us IS NOT NULL AND ottlb_us IS NOT NULL) AS b_ttlb_st, "
        "countIf(latency_us IS NOT NULL AND ottlb_us IS NOT NULL AND elapsed_us IS NOT NULL) AS b_overhead_n, "
        "quantileExactIfState(0.5)(elapsed_us - ottlb_us, "
        "latency_us IS NOT NULL AND ottlb_us IS NOT NULL AND elapsed_us IS NOT NULL) AS b_overhead_st, "
        "countIf(latency_us IS NOT NULL AND obytes >= 0) AS b_bytes_n, "
        "quantileExactIfState(0.5)(toFloat64(obytes), latency_us IS NOT NULL AND obytes >= 0) AS b_bytes_st "
        "FROM ("
        "SELECT event_timestamp, capture_v1, latency_us, status, _cache_base, ottlb_us, elapsed_us, obytes, "
        "toStartOfInterval(event_timestamp, toIntervalMinute({bucket_minutes:UInt32})) AS ts_bucket "
        f"FROM {facts.base}"
        ") GROUP BY ts_bucket"
        ") GROUP BY GROUPING SETS ((ts_bucket), ()) "
        "ORDER BY out_is_summary ASC, out_time ASC",
        {**facts.params, "bucket_minutes": int(req.bucket_minutes)},
    )
    summary_row = next((r for r in rows if int(r.get("out_is_summary") or 0) == 1), None)
    ts_rows = [
        {
            **r,
            "ts_value_n": int(r.get(value_n_key) or 0),
            "ts_value": q[value_idx] if (q := r.get(value_q_key) or []) and value_idx < len(q) else None,
        }
        for r in rows
        if int(r.get("out_is_summary") or 0) == 0 and int(r.get(value_n_key) or 0) > 0
    ]
    global_captured = int(summary_row.get("captured") or 0) if summary_row is not None else 0
    summary = _shape_facts_summary_row(summary_row or {})
    timeseries = _shape_facts_timeseries_rows(
        ts_rows,
        column=column,
        captured=global_captured,
        time_key="out_time",
        miss_key="misses",
        value_key="ts_value",
        value_n_key="ts_value_n",
    )
    return summary, timeseries


_MAX_INLINE_ELIGIBLE_VALUES = 5000
_MAX_INLINE_ELIGIBLE_BYTES = 65_536


def _facts_dim_rank_key(row: Mapping[str, Any]) -> tuple[str, float, int, str]:
    dim = str(row.get("dimension") or "")
    q = row.get("latency_q") or []
    if dim == "status":
        rank = float(row.get("requests") or 0)
    elif dim == "url":
        raw = float(q[0]) if len(q) > 0 and q[0] is not None else -1.0
        rank = raw if raw == raw and abs(raw) != float("inf") else -1.0
    else:
        raw = float(q[1]) if len(q) > 1 and q[1] is not None else -1.0
        rank = raw if raw == raw and abs(raw) != float("inf") else -1.0
    return (dim, -rank, -int(row.get("requests") or 0), str(row.get("value") or ""))


def _facts_dimensions_batch(
    service: HighScaleService,
    facts: FactsScope,
    *,
    dimensions: list[str],
    min_requests: int,
    slow_limit: int,
    pop_limit: int,
    ip_limit: int,
) -> dict[str, list[dict[str, Any]]]:
    if not dimensions:
        return {}
    # Pick the lowest-cardinality dim to carry the global capture_v1 mask, avoiding a full-table () grouping set.
    capture_dim = next(d for d in ("edge", "status", "pop", "oip", "url") if d in dimensions)
    stage1_dims = [d for d in dimensions if d in ("status", "url", "oip")]
    edge_pop_dims = [d for d in dimensions if d in ("edge", "pop")]
    capture_in_stage1 = capture_dim in stage1_dims
    params: dict[str, Any] = {**facts.params, "min_requests": int(min_requests)}

    stage1_cte_sql = ""
    s1_status_rows: list[dict[str, Any]] = []
    eligible_urls: list[str] = []
    eligible_oips: list[str] = []
    stage1_captured = 0
    use_inline_eligible = False

    if stage1_dims:
        s1_proj = [f"{_FACTS_DIM_SPECS[d][1]} AS {_FACTS_DIM_SPECS[d][0]}" for d in stage1_dims]
        if capture_in_stage1:
            s1_proj.insert(0, "capture_v1")
        s1_gsets = [f"({_FACTS_DIM_SPECS[d][0]})" for d in stage1_dims]
        s1_dim_arms = ", ".join(f"grouping({_FACTS_DIM_SPECS[d][0]}) = 0, '{d}'" for d in stage1_dims)
        s1_val_arms = ", ".join(
            f"grouping({_FACTS_DIM_SPECS[d][0]}) = 0, "
            + (f"toString({_FACTS_DIM_SPECS[d][0]})" if d == "status" else _FACTS_DIM_SPECS[d][0])
            for d in stage1_dims
        )
        s1_cap_expr = "groupBitAnd(capture_v1) AS grp_captured" if capture_in_stage1 else "toUInt32(0) AS grp_captured"
        s1_having = [
            f"(grouping({_FACTS_DIM_SPECS[d][0]}) = 0)"
            if d == capture_dim
            else f"(grouping({_FACTS_DIM_SPECS[d][0]}) = 0 AND {_FACTS_DIM_SPECS[d][2]})"
            for d in stage1_dims
        ]
        stage1_cte_sql = (
            f"SELECT multiIf({s1_dim_arms}, '') AS out_dim, multiIf({s1_val_arms}, '') AS out_val, "
            f"count() AS cnt, {s1_cap_expr} "
            f"FROM (SELECT {', '.join(s1_proj)} FROM {facts.base}) "
            f"GROUP BY GROUPING SETS ({', '.join(s1_gsets)}) "
            f"HAVING {' OR '.join(s1_having)}"
        )
        keep_parts: list[str] = []
        if "status" in stage1_dims:
            keep_parts.append("(out_dim = 'status')")
        if "url" in stage1_dims:
            keep_parts.append("(out_dim = 'url' AND out_val != '' AND cnt >= {min_requests:UInt64})")
        if "oip" in stage1_dims:
            keep_parts.append("(out_dim = 'oip' AND out_val != '' AND cnt >= 10)")
        keep_where = " OR ".join(keep_parts)
        if capture_in_stage1:
            stage1_query = (
                "/* origin:facts_dimensions_stage1 */ "
                "SELECT out_dim, out_val, cnt, captured FROM ("
                "SELECT out_dim, out_val, cnt, "
                f"groupBitAndIf(grp_captured, out_dim = '{capture_dim}') OVER () AS captured, "
                "row_number() OVER (PARTITION BY out_dim ORDER BY cnt DESC, out_val ASC) AS _cap_rn "
                f"FROM ({stage1_cte_sql})"
                f") WHERE ({keep_where}) OR (out_dim = '{capture_dim}' AND _cap_rn = 1)"
            )
        else:
            stage1_query = (
                "/* origin:facts_dimensions_stage1 */ "
                f"SELECT out_dim, out_val, cnt, toUInt32(0) AS captured FROM ({stage1_cte_sql}) "
                f"WHERE {keep_where}"
            )
        # Execute stage1 once so ClickHouse does not re-scan facts.base per eligible CTE reference.
        s1_rows = service.client.execute(stage1_query, params)
        if capture_in_stage1:
            stage1_captured = int(s1_rows[0].get("captured") or 0) if s1_rows else 0
        seen_urls: set[str] = set()
        seen_oips: set[str] = set()
        total_encoded_bytes = 0
        has_unsafe_char = False
        for row in s1_rows or ():
            dim = str(row.get("out_dim") or "")
            val = str(row.get("out_val") if row.get("out_val") is not None else "")
            cnt = int(row.get("cnt") or 0)
            if dim == "status" and "status" in dimensions and val != "-2":
                s1_status_rows.append(
                    {
                        "dimension": "status",
                        "value": val,
                        "requests": cnt,
                        "origin_5xx": 0,
                        "latency_n": 0,
                        "latency_q": [],
                        "captured": stage1_captured,
                    }
                )
            elif dim == "url" and "url" in dimensions and val != "" and cnt >= int(min_requests):
                if val not in seen_urls:
                    seen_urls.add(val)
                    if "\x00" in val or "\n" in val or "\r" in val:
                        has_unsafe_char = True
                    total_encoded_bytes += len(clickhouse_string_literal(val)) + 2
                    eligible_urls.append(val)
            elif dim == "oip" and "oip" in dimensions and val != "" and cnt >= 10:
                if val not in seen_oips:
                    seen_oips.add(val)
                    if "\x00" in val or "\n" in val or "\r" in val:
                        has_unsafe_char = True
                    total_encoded_bytes += len(clickhouse_string_literal(val)) + 2
                    eligible_oips.append(val)
        use_inline_eligible = (
            not has_unsafe_char
            and (len(eligible_urls) + len(eligible_oips)) <= _MAX_INLINE_ELIGIBLE_VALUES
            and total_encoded_bytes <= _MAX_INLINE_ELIGIBLE_BYTES
        )

    # ClickHouse forbids grouping() inside aggregate functions (code 184), so split status,
    # edge/pop, eligible url, and eligible oip into separate GROUPING SETS branches.
    ctes: list[str] = []
    branches: list[str] = []
    if stage1_dims and not use_inline_eligible:
        ctes.append(f"stage1 AS ({stage1_cte_sql})")
        if "url" in stage1_dims:
            ctes.append(
                "eligible_url AS ("
                "SELECT out_val FROM stage1 "
                "WHERE out_dim = 'url' AND out_val != '' AND cnt >= {min_requests:UInt64}"
                ")"
            )
        if "oip" in stage1_dims:
            ctes.append(
                "eligible_oip AS (SELECT out_val FROM stage1 WHERE out_dim = 'oip' AND out_val != '' AND cnt >= 10)"
            )
        if capture_in_stage1:
            ctes.append(
                f"cap AS (SELECT groupBitAnd(grp_captured) AS captured FROM stage1 WHERE out_dim = '{capture_dim}')"
            )
        if "status" in dimensions:
            status_filter = " AND out_val != '-2'" if capture_dim == "status" else ""
            branches.append(
                "SELECT out_dim, out_val, cnt AS requests, toUInt64(0) AS origin_5xx, "
                "toUInt64(0) AS latency_n, CAST([], 'Array(Float64)') AS latency_q, toUInt32(0) AS grp_captured "
                f"FROM stage1 WHERE out_dim = 'status'{status_filter}"
            )
    if edge_pop_dims:
        ep_proj = [f"{_FACTS_DIM_SPECS[d][1]} AS {_FACTS_DIM_SPECS[d][0]}" for d in edge_pop_dims]
        ep_gsets = [f"({_FACTS_DIM_SPECS[d][0]})" for d in edge_pop_dims]
        ep_dim_arms = ", ".join(f"grouping({_FACTS_DIM_SPECS[d][0]}) = 0, '{d}'" for d in edge_pop_dims)
        ep_val_arms = ", ".join(
            f"grouping({_FACTS_DIM_SPECS[d][0]}) = 0, {_FACTS_DIM_SPECS[d][0]}" for d in edge_pop_dims
        )
        ep_having = [
            f"(grouping({_FACTS_DIM_SPECS[d][0]}) = 0)"
            if d == capture_dim
            else f"(grouping({_FACTS_DIM_SPECS[d][0]}) = 0 AND {_FACTS_DIM_SPECS[d][2]})"
            for d in edge_pop_dims
        ]
        branches.append(
            f"SELECT multiIf({ep_dim_arms}, '') AS out_dim, multiIf({ep_val_arms}, '') AS out_val, "
            "count() AS requests, toUInt64(0) AS origin_5xx, "
            "countIf(latency_us IS NOT NULL) AS latency_n, "
            "quantilesExact(0.5, 0.95, 0.99)(latency_us) AS latency_q, "
            "groupBitAnd(capture_v1) AS grp_captured "
            f"FROM (SELECT capture_v1, latency_us, {', '.join(ep_proj)} FROM {facts.base}) "
            f"GROUP BY GROUPING SETS ({', '.join(ep_gsets)}) "
            f"HAVING {' OR '.join(ep_having)}"
        )
    if "url" in dimensions:
        if use_inline_eligible:
            if eligible_urls:
                url_lits = ", ".join(clickhouse_string_literal(v) for v in eligible_urls)
                branches.append(
                    "SELECT 'url' AS out_dim, url AS out_val, count() AS requests, toUInt64(0) AS origin_5xx, "
                    "countIf(latency_us IS NOT NULL) AS latency_n, "
                    "quantilesExact(0.5, 0.95, 0.99)(latency_us) AS latency_q, "
                    "toUInt32(0) AS grp_captured "
                    f"FROM {facts.base} "
                    f"WHERE latency_us IS NOT NULL AND url IN ({url_lits}) "
                    "GROUP BY GROUPING SETS ((url))"
                )
        else:
            branches.append(
                "SELECT 'url' AS out_dim, url AS out_val, count() AS requests, toUInt64(0) AS origin_5xx, "
                "countIf(latency_us IS NOT NULL) AS latency_n, "
                "quantilesExact(0.5, 0.95, 0.99)(latency_us) AS latency_q, "
                "toUInt32(0) AS grp_captured "
                f"FROM {facts.base} "
                "WHERE latency_us IS NOT NULL AND url IN (SELECT out_val FROM eligible_url) "
                "GROUP BY GROUPING SETS ((url))"
            )
    if "oip" in dimensions:
        if use_inline_eligible:
            if eligible_oips:
                oip_lits = ", ".join(clickhouse_string_literal(v) for v in eligible_oips)
                branches.append(
                    "SELECT 'oip' AS out_dim, oip AS out_val, count() AS requests, "
                    "countIf(status BETWEEN 500 AND 599) AS origin_5xx, "
                    "countIf(latency_us IS NOT NULL) AS latency_n, "
                    "quantilesExact(0.5, 0.95, 0.99)(latency_us) AS latency_q, "
                    "toUInt32(0) AS grp_captured "
                    f"FROM {facts.base} "
                    f"WHERE status IS NOT NULL AND oip IN ({oip_lits}) "
                    "GROUP BY GROUPING SETS ((oip))"
                )
        else:
            branches.append(
                "SELECT 'oip' AS out_dim, oip AS out_val, count() AS requests, "
                "countIf(status BETWEEN 500 AND 599) AS origin_5xx, "
                "countIf(latency_us IS NOT NULL) AS latency_n, "
                "quantilesExact(0.5, 0.95, 0.99)(latency_us) AS latency_q, "
                "toUInt32(0) AS grp_captured "
                f"FROM {facts.base} "
                "WHERE status IS NOT NULL AND oip IN (SELECT out_val FROM eligible_oip) "
                "GROUP BY GROUPING SETS ((oip))"
            )

    rows: list[dict[str, Any]] = []
    if branches:
        rn_prefix = "(out_dim = 'pop' AND out_val = '') ASC, " if capture_dim == "pop" else ""
        limit_clauses: list[str] = []
        for dim in dimensions:
            if dim == "url":
                if not use_inline_eligible or eligible_urls:
                    params["slow_limit"] = int(slow_limit)
                    limit_clauses.append("(out_dim = 'url' AND rn <= {slow_limit:UInt32})")
            elif dim == "pop":
                params["pop_limit"] = int(pop_limit)
                extra = " AND out_val != ''" if dim == capture_dim else ""
                limit_clauses.append(f"(out_dim = 'pop'{extra} AND rn <= {{pop_limit:UInt32}})")
            elif dim == "oip":
                if not use_inline_eligible or eligible_oips:
                    params["ip_limit"] = int(ip_limit)
                    limit_clauses.append("(out_dim = 'oip' AND rn <= {ip_limit:UInt32})")
            elif dim == "status":
                if not use_inline_eligible:
                    limit_clauses.append("(out_dim = 'status')")
            else:
                extra = " AND out_val != ''" if dim == capture_dim else ""
                limit_clauses.append(f"(out_dim = '{dim}'{extra})")
        rank_expr = (
            "multiIf("
            "out_dim = 'status', toFloat64(requests), "
            "out_dim = 'url', toFloat64(ifNotFinite(latency_q[1], -1.0)), "
            "toFloat64(ifNotFinite(latency_q[2], -1.0)))"
        )
        outer_rank_expr = (
            "multiIf("
            "dimension = 'status', toFloat64(requests), "
            "dimension = 'url', toFloat64(ifNotFinite(latency_q[1], -1.0)), "
            "toFloat64(ifNotFinite(latency_q[2], -1.0)))"
        )
        if capture_in_stage1:
            captured_expr = (
                f"toUInt32({stage1_captured}) AS captured"
                if use_inline_eligible
                else "(SELECT captured FROM cap) AS captured"
            )
        else:
            captured_expr = f"groupBitAndIf(grp_captured, out_dim = '{capture_dim}') OVER () AS captured"
        with_sql = f"WITH {', '.join(ctes)} " if ctes else ""
        rows = list(
            service.client.execute(
                "/* origin:facts_dimensions_batch */ "
                f"{with_sql}"
                "SELECT out_dim AS dimension, out_val AS value, requests, origin_5xx, latency_n, latency_q, captured "
                "FROM ("
                "SELECT out_dim, out_val, requests, origin_5xx, latency_n, latency_q, "
                f"{captured_expr}, "
                f"row_number() OVER (PARTITION BY out_dim ORDER BY {rn_prefix}{rank_expr} DESC, requests DESC, out_val ASC) AS rn "
                f"FROM ({' UNION ALL '.join(branches)})"
                ") "
                f"WHERE {' OR '.join(limit_clauses)} "
                f"ORDER BY dimension ASC, {outer_rank_expr} DESC, requests DESC, value ASC",
                params,
            )
        )
    if use_inline_eligible:
        global_captured = stage1_captured if capture_in_stage1 else (int(rows[0].get("captured") or 0) if rows else 0)
        if s1_status_rows:
            rows = sorted(
                [*rows, *({**r, "captured": global_captured} for r in s1_status_rows)],
                key=_facts_dim_rank_key,
            )
    else:
        global_captured = int(rows[0].get("captured") or 0) if rows else 0
    grouped: dict[str, list[dict[str, Any]]] = {dim: [] for dim in dimensions}
    for row in rows:
        dim = str(row.get("dimension") or "")
        if dim in grouped and covers(global_captured, *_DIM_FIELDS[dim]):
            grouped[dim].append(row)
    return grouped


def _facts_slow_urls(service: HighScaleService, facts: FactsScope, req: Any) -> dict[str, Any]:
    min_requests = int(getattr(req, "slow_urls_min_requests", None) or getattr(req, "min_requests", 10) or 10)
    limit = int(getattr(req, "slow_urls_limit", None) or getattr(req, "limit", 20) or 20)
    rows = service.client.execute(
        "/* origin:facts_slow_urls */ SELECT if(latency_us IS NOT NULL, url, '') AS value, count() AS requests, "
        f"{_RANGE_CAPTURE}, "
        "quantilesExact(0.5, 0.95, 0.99)(latency_us) AS latency_q "
        f"FROM {facts.base} GROUP BY value QUALIFY value != '' AND requests >= {{min_requests:UInt64}} "
        f"ORDER BY {_ORDER_BY_P50} LIMIT {{limit:UInt32}}",
        {**facts.params, "min_requests": min_requests, "limit": limit},
    )
    return shape_origin_slow_urls_response(
        [
            shape_origin_slow_url_row(
                row["value"],
                row["requests"],
                _milliseconds(_quantile(row, "latency_q", 0, "requests")),
                _milliseconds(_quantile(row, "latency_q", 1, "requests")),
                _milliseconds(_quantile(row, "latency_q", 2, "requests")),
            )
            for row in rows
            if covers(int(row.get("captured") or 0), *_DIM_FIELDS["url"])
        ],
        **_NOT_APPROX,
    )


def _facts_status_codes(service: HighScaleService, facts: FactsScope) -> dict[str, Any]:
    rows = service.client.execute(
        "/* origin:facts_status_codes */ SELECT "
        f"{_RANGE_CAPTURE}, "
        "toInt32(multiIf(status IS NULL, -2, status BETWEEN 100 AND 599, status, -1)) AS value, count() AS requests "
        f"FROM {facts.base} GROUP BY value QUALIFY value != -2 ORDER BY requests DESC",
        facts.params,
    )
    return shape_status_code_rows(_covered_dimension(rows, "status"), round_pct=False, **_NOT_APPROX)


def _facts_latency_dimension(
    service: HighScaleService, facts: FactsScope, *, marker: str, dimension: str, limit: int | None = None
) -> list[dict[str, Any]]:
    column, predicate, minimum = _LATENCY_DIMENSIONS[dimension]
    params = dict(facts.params)
    suffix = f" AND requests >= {minimum}" if minimum else ""
    suffix += f" ORDER BY {_ORDER_BY_P95}"
    if limit is not None:
        params["limit"] = int(limit)
        suffix += " LIMIT {limit:UInt32}"
    rows = service.client.execute(
        f"/* origin:facts_{marker} */ SELECT if({predicate}, {column}, '') AS value, count() AS requests, "
        f"{_RANGE_CAPTURE}, "
        "countIf(status BETWEEN 500 AND 599) AS origin_5xx, "
        "countIf(latency_us IS NOT NULL) AS latency_n, "
        "quantilesExact(0.5, 0.95)(latency_us) AS latency_q "
        f"FROM {facts.base} GROUP BY value QUALIFY value != ''{suffix}",
        params,
    )
    return _covered_dimension(rows, dimension)


def _covered_dimension(rows: list[dict[str, Any]], dimension: str) -> list[dict[str, Any]]:
    if rows and not covers(int(rows[0].get("captured") or 0), *_DIM_FIELDS[dimension]):
        return []
    return rows


def _dimension_eligible_source(
    where: str,
    gated_dims: list[str],
    *,
    hourly_plan: _OriginHourlyPlan | None = None,
) -> str:
    gated_in = ", ".join(f"'{d}'" for d in gated_dims)
    minute_select = (
        "src.dimension AS dimension, src.value AS value, "
        f"{_gated_col_expr('requests', ORIGIN_SEMANTIC_VERSION, alias='requests')}"
    )
    dim_filter = f"src.capture_v1 != 0 AND src.dimension IN ({gated_in})"
    if hourly_plan is None:
        return f"SELECT {minute_select} FROM origin_minute_dimensions AS src WHERE {where} AND {dim_filter}"
    hourly_select = "dimension, value, requests"
    hourly_prewhere = f"service_id={{service_id:String}} AND {_origin_hourly_bounds_sql(hourly_plan.clean_pairs)}"
    return _origin_dim_union_sql(
        hourly_plan,
        hourly_select=hourly_select,
        minute_select=minute_select,
        hourly_prewhere=hourly_prewhere,
        minute_where=where,
        extra_hourly_where=f"capture_v1 != 0 AND dimension IN ({gated_in})",
        extra_minute_where=dim_filter,
    )


def _dimension_source(
    where: str,
    dimensions: str,
    *,
    hourly_plan: _OriginHourlyPlan | None = None,
    include_legacy_cols: bool = True,
    eligible_cte: str | None = None,
    eligible_dims: list[str] | None = None,
    preserve_legacy_rows: bool = False,
) -> str:
    # Older minutes have no sentinel. Fold their rows into one before filtering or applying thresholds.
    legacy_min_col = "semantic_version, " if include_legacy_cols else ""
    elig_cond_m = ""
    elig_cond_h = ""
    sk_keep_m = "capture_v1 != 0 AND src.dimension != 'status'"
    if eligible_cte and eligible_dims:
        gated_in = ", ".join(f"'{d}'" for d in eligible_dims)
        base_keep_m = (
            f"(src.capture_v1 = 0 OR src.dimension NOT IN ({gated_in}) OR (src.dimension, src.value) IN {eligible_cte})"
        )
        base_keep_h = f"(capture_v1 = 0 OR dimension NOT IN ({gated_in}) OR (dimension, value) IN {eligible_cte})"
        elig_cond_h = f" AND {base_keep_h}"
        if preserve_legacy_rows:
            elig_cond_m = f" AND ({base_keep_m} OR src.semantic_version < {{origin_semantic_version:UInt8}})"
            sk_keep_m = (
                f"src.capture_v1 != 0 AND src.dimension != 'status' "
                f"AND (src.dimension NOT IN ({gated_in}) OR (src.dimension, src.value) IN {eligible_cte})"
            )
        else:
            elig_cond_m = f" AND {base_keep_m}"
    minute_select = (
        "bucket_start, if(capture_v1 = 0, '_capture', src.dimension) AS dimension, "
        "if(capture_v1 = 0, '', src.value) AS value, capture_v1, "
        f"{legacy_min_col}"
        f"{_gated_col_expr('requests', ORIGIN_SEMANTIC_VERSION, alias='requests')}, "
        f"{_gated_col_expr('origin_5xx', ORIGIN_SEMANTIC_VERSION, alias='origin_5xx')}, "
        f"if({sk_keep_m}, src.latency_sk_v, CAST([], 'Array(Float64)')) AS latency_sk_v, "
        f"if({sk_keep_m}, {_gated_sk_wf_expr('src.latency', ORIGIN_SEMANTIC_VERSION)}, "
        "CAST([], 'Array(Float64)')) AS latency_sk_wf"
    )
    dim_filter = f"(src.dimension IN ({dimensions}, '_capture') OR src.capture_v1 = 0){elig_cond_m}"
    if hourly_plan is None:
        return (
            f"(SELECT {minute_select} FROM origin_minute_dimensions AS src "
            f"WHERE {where} AND {dim_filter}) AS origin_minute_dimensions"
        )
    legacy_hr_col = f"toUInt8({ORIGIN_SEMANTIC_VERSION}) AS semantic_version, " if include_legacy_cols else ""
    hourly_select = (
        f"bucket_start, dimension, value, capture_v1, {legacy_hr_col}requests, origin_5xx, latency_sk_v, latency_sk_wf"
    )
    hourly_prewhere = f"service_id={{service_id:String}} AND {_origin_hourly_bounds_sql(hourly_plan.clean_pairs)}"
    union_sql = _origin_dim_union_sql(
        hourly_plan,
        hourly_select=hourly_select,
        minute_select=minute_select,
        hourly_prewhere=hourly_prewhere,
        minute_where=where,
        extra_hourly_where=f"dimension IN ({dimensions}, '_capture'){elig_cond_h}",
        extra_minute_where=dim_filter,
    )
    return f"({union_sql}) AS origin_minute_dimensions"


def _hybrid_dim_source(
    proj_where: str,
    dim_placeholders: str,
    facts: FactsScope,
    epoch_pairs: list[tuple[int, int]],
    dimensions: list[str],
    *,
    hourly_plan: _OriginHourlyPlan | None = None,
    eligible_cte: str | None = None,
    eligible_dims: list[str] | None = None,
) -> str:
    proj_inner = _dimension_source(
        _hybrid_proj_where(proj_where, epoch_pairs),
        dim_placeholders,
        hourly_plan=hourly_plan,
        include_legacy_cols=False,
        eligible_cte=eligible_cte,
        eligible_dims=eligible_dims,
    )
    proj_leg = (
        "SELECT dimension, value, capture_v1, requests, origin_5xx, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, latency_sk_v) AS latency_sk_k, latency_sk_wf "
        f"FROM {proj_inner}"
    )
    key_projections = [f"{_FACTS_DIM_SPECS[dim][1]} AS {_FACTS_DIM_SPECS[dim][0]}" for dim in dimensions]
    gsets = [f"({_FACTS_DIM_SPECS[dim][0]})" for dim in dimensions] + ["()"]
    dim_arms = ", ".join(f"grouping({_FACTS_DIM_SPECS[dim][0]}) = 0, '{dim}'" for dim in dimensions)
    val_arms = ", ".join(
        f"grouping({_FACTS_DIM_SPECS[dim][0]}) = 0, "
        + (f"toString({_FACTS_DIM_SPECS[dim][0]})" if dim == "status" else _FACTS_DIM_SPECS[dim][0])
        for dim in dimensions
    )
    key_havings = {
        "url": "url_key != ''",
        "status": "status_key != -2",
        "edge": "edge_key != ''",
        "pop": "pop_key != ''",
        "oip": "oip_key != ''",
    }
    having_clauses = [f"(grouping({_FACTS_DIM_SPECS[dim][0]}) = 0 AND {key_havings[dim]})" for dim in dimensions]
    having_clauses.append(
        "(" + " AND ".join(f"grouping({_FACTS_DIM_SPECS[dim][0]}) = 1" for dim in dimensions) + " AND count() > 0)"
    )
    facts_having = " OR ".join(having_clauses)
    if eligible_cte and eligible_dims:
        gated_in = ", ".join(f"'{d}'" for d in eligible_dims)
        facts_having = f"({facts_having}) AND (out_dim NOT IN ({gated_in}) OR (out_dim, out_val) IN {eligible_cte})"
    facts_leg = (
        "SELECT out_dim AS dimension, out_val AS value, out_capture AS capture_v1, "
        "if(out_dim = '_capture', toFloat64(0), out_requests) AS requests, "
        "if(out_dim = '_capture', toFloat64(0), out_origin_5xx) AS origin_5xx, "
        f"if(out_dim IN ('status', '_capture'), CAST([], 'Array(UInt64)'), {_sk_slot_keys_to_f64_keys_expr('lat_m.1')}) AS latency_sk_k, "
        "if(out_dim IN ('status', '_capture'), CAST([], 'Array(Float64)'), lat_m.2) AS latency_sk_wf "
        "FROM ("
        f"SELECT multiIf({dim_arms}, '_capture') AS out_dim, "
        f"multiIf({val_arms}, '') AS out_val, "
        "groupBitAnd(capture_v1) AS out_capture, "
        "sum(_sample_weight) AS out_requests, "
        "sumIf(_sample_weight, status BETWEEN 500 AND 599) AS out_origin_5xx, "
        "sumMapIf([lat_s], [_sample_weight], lat_ok) AS lat_m "
        "FROM ("
        f"SELECT capture_v1, _sample_weight, status, lat_ok, {_sk_slot_expr('lat_v')} AS lat_s, "
        f"{', '.join(_FACTS_DIM_SPECS[dim][0] for dim in dimensions)} "
        "FROM ("
        "SELECT capture_v1, _sample_weight, status, "
        "latency_us IS NOT NULL AND isFinite(ifNull(latency_us, 0.0)) AS lat_ok, "
        f"{_safe_float_expr('latency_us')} AS lat_v, "
        f"{', '.join(key_projections)} "
        f"FROM {facts.base}"
        ")"
        ") "
        f"GROUP BY GROUPING SETS ({', '.join(gsets)}) "
        f"HAVING {facts_having}"
        ")"
    )
    return f"({proj_leg} UNION ALL {facts_leg}) AS origin_minute_dimensions"


def _dimension_rows(
    service: HighScaleService,
    *,
    marker: str,
    dimension: str,
    start_time: str | None,
    end_time: str | None,
    inner_select: str,
    outer_select: str,
    order_by: str,
    limit: int | None = None,
    having: str | None = None,
    extra_params: dict[str, Any] | None = None,
    legacy_event: threading.Event | None = None,
    hybrid: tuple[FactsScope, list[tuple[int, int]]] | None = None,
    hourly_plan: _OriginHourlyPlan | None = None,
) -> list[dict[str, Any]]:
    where, params = _where(service.service_id, "origin_dimensions", start_time, end_time)
    params["dimension"] = dimension
    suffix = f" HAVING {having} OR value = ''" if having else ""
    outer_suffix = " QUALIFY value != ''"
    params.update(extra_params or {})
    if limit is not None:
        params["limit"] = int(limit)
        outer_suffix += " ORDER BY " + order_by + " LIMIT {limit:UInt32}"
    else:
        outer_suffix += " ORDER BY " + order_by
    if hybrid is not None:
        hybrid_facts, epoch_pairs = hybrid
        params.update(hybrid_facts.params)
        source = _hybrid_dim_source(
            where, "{dimension:String}", hybrid_facts, epoch_pairs, [dimension], hourly_plan=hourly_plan
        )
        legacy_col = ""
        outer_legacy = ""
    else:
        params["origin_semantic_version"] = _ORIGIN_MIN_SUPPORTED_SEMANTIC_VERSION
        source = _dimension_source(where, "{dimension:String}", hourly_plan=hourly_plan)
        legacy_col = "sum(countIf(semantic_version < {origin_semantic_version:UInt8})) OVER () AS legacy_rows, "
        outer_legacy = "legacy_rows, "
    bounds_cte = f"WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds " if hybrid is not None else ""
    rows = service.client.execute(
        f"/* origin:{marker} */ {bounds_cte}"
        f"SELECT value, captured, {outer_legacy}{outer_select} "
        "FROM ("
        f"SELECT value, groupBitAnd(capture_v1) AS captured, {legacy_col}{inner_select} "
        f"FROM {source} GROUP BY value{suffix}"
        f"){outer_suffix}",
        params,
    )
    if hybrid is None and legacy_event is not None and any(int(row.get("legacy_rows") or 0) > 0 for row in rows):
        legacy_event.set()
    return _covered_dimension(rows, dimension)


def _dimensions_batch_rows(
    service: HighScaleService,
    *,
    dimensions: list[str],
    start_time: str | None,
    end_time: str | None,
    min_requests: int,
    per_dim_limit: int,
    legacy_event: threading.Event | None = None,
    hybrid: tuple[FactsScope, list[tuple[int, int]]] | None = None,
    pre_dims_windows: list[tuple[datetime, datetime]] | None = None,
    hourly_plan: _OriginHourlyPlan | None = None,
) -> tuple[dict[str, list[dict[str, Any]]], list[tuple[datetime, datetime]] | None]:
    if not dimensions:
        return {}, None
    where, params = _where(service.service_id, "origin_dimensions", start_time, end_time)
    dim_placeholders = ", ".join(f"{{dim_{i}:String}}" for i in range(len(dimensions)))
    for i, dim in enumerate(dimensions):
        params[f"dim_{i}"] = dim
    params["min_requests"] = int(min_requests)
    limit_val = max(1, int(per_dim_limit))
    order_clause = (
        "ORDER BY dimension ASC, "
        "multiIf(dimension = 'status', toFloat64(requests), "
        "dimension = 'url', toFloat64(ifNotFinite(latency_q[1], -1.0)), "
        "toFloat64(ifNotFinite(latency_q[2], -1.0))) DESC, "
        "requests DESC, value ASC "
        f"LIMIT {limit_val} BY dimension"
    )
    gated_dims = [dim for dim in dimensions if dim in ("url", "oip")]
    eligible_having = " OR ".join(
        "(dimension = 'url' AND sum(requests) >= {min_requests:UInt64})"
        if dim == "url"
        else "(dimension = 'oip' AND sum(requests) >= 10)"
        for dim in gated_dims
    )
    eligible_cte_name = "eligible" if gated_dims else None
    if hybrid is not None:
        hybrid_facts, epoch_pairs = hybrid
        params.update(hybrid_facts.params)
        ctes = [f"CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds"]
        if gated_dims:
            proj_elig = _dimension_eligible_source(
                _hybrid_proj_where(where, epoch_pairs), gated_dims, hourly_plan=hourly_plan
            )
            f_key_projs = [f"{_FACTS_DIM_SPECS[dim][1]} AS {_FACTS_DIM_SPECS[dim][0]}" for dim in gated_dims]
            f_gsets = [f"({_FACTS_DIM_SPECS[dim][0]})" for dim in gated_dims]
            f_dim_arms = ", ".join(f"grouping({_FACTS_DIM_SPECS[dim][0]}) = 0, '{dim}'" for dim in gated_dims[:-1])
            f_val_arms = ", ".join(
                f"grouping({_FACTS_DIM_SPECS[dim][0]}) = 0, {_FACTS_DIM_SPECS[dim][0]}" for dim in gated_dims[:-1]
            )
            last_f_dim = gated_dims[-1]
            last_f_col = _FACTS_DIM_SPECS[last_f_dim][0]
            f_havings = " OR ".join(
                f"(grouping({_FACTS_DIM_SPECS[dim][0]}) = 0 AND {_FACTS_DIM_SPECS[dim][0]} != '')" for dim in gated_dims
            )
            dim_expr = f"multiIf({f_dim_arms}, '{last_f_dim}')" if f_dim_arms else f"'{last_f_dim}'"
            val_expr = f"multiIf({f_val_arms}, {last_f_col})" if f_val_arms else last_f_col
            facts_elig = (
                f"SELECT {dim_expr} AS dimension, {val_expr} AS value, sum(_sample_weight) AS requests "
                f"FROM (SELECT _sample_weight, {', '.join(f_key_projs)} FROM {hybrid_facts.base}) "
                f"GROUP BY GROUPING SETS ({', '.join(f_gsets)}) HAVING {f_havings}"
                if len(gated_dims) > 1
                else (
                    f"SELECT '{last_f_dim}' AS dimension, {last_f_col} AS value, sum(_sample_weight) AS requests "
                    f"FROM (SELECT _sample_weight, {f_key_projs[0]} FROM {hybrid_facts.base}) "
                    f"WHERE {last_f_col} != '' GROUP BY {last_f_col}"
                )
            )
            ctes.append(
                f"eligible AS (SELECT dimension, value FROM ({proj_elig} UNION ALL {facts_elig}) "
                f"GROUP BY dimension, value HAVING {eligible_having})"
            )
        source = _hybrid_dim_source(
            where,
            dim_placeholders,
            hybrid_facts,
            epoch_pairs,
            dimensions,
            hourly_plan=hourly_plan,
            eligible_cte=eligible_cte_name,
            eligible_dims=gated_dims or None,
        )
        sql = (
            f"/* origin:dimensions_batch */ WITH {', '.join(ctes)} "
            "SELECT dimension, value, "
            "groupBitAnd(capture_v1) OVER () AS captured, requests, origin_5xx, latency_q, latency_n "
            "FROM ("
            "SELECT dimension, value, capture_v1, requests, origin_5xx, "
            f"{_sketch_quantiles_from_map('latency', (0.5, 0.95, 0.99))} "
            "FROM ("
            "SELECT dimension, value, groupBitAnd(capture_v1) AS capture_v1, "
            "sum(requests) AS requests, "
            "sum(origin_5xx) AS origin_5xx, "
            f"{_sketch_map_select('latency', 'latency', is_slot=True)} "
            f"FROM {source} "
            "GROUP BY dimension, value "
            "HAVING (dimension != 'url' OR requests >= {min_requests:UInt64}) "
            "AND (dimension != 'oip' OR requests >= 10)"
            ")"
            ") "
            "QUALIFY dimension != '_capture' "
            f"{order_clause}"
        )
    else:
        skip_legacy = pre_dims_windows is not None and not pre_dims_windows
        elig_with = ""
        if gated_dims:
            elig_src = _dimension_eligible_source(where, gated_dims, hourly_plan=hourly_plan)
            elig_with = (
                f"WITH eligible AS (SELECT dimension, value FROM ({elig_src}) "
                f"GROUP BY dimension, value HAVING {eligible_having}) "
            )
        source = _dimension_source(
            where,
            dim_placeholders,
            hourly_plan=hourly_plan,
            include_legacy_cols=not skip_legacy,
            eligible_cte=eligible_cte_name,
            eligible_dims=gated_dims or None,
            preserve_legacy_rows=not skip_legacy,
        )
        if skip_legacy:
            sql = (
                f"/* origin:dimensions_batch */ {elig_with}"
                "SELECT dimension, value, "
                "groupBitAnd(grp_captured) OVER () AS captured, "
                "toUInt64(0) AS legacy_rows, "
                "CAST(([], []), 'Tuple(Array(UInt32), Array(UInt32))') AS legacy_lo_map, "
                "CAST(([], []), 'Tuple(Array(UInt32), Array(UInt32))') AS legacy_hi_map, "
                "requests, origin_5xx, latency_q, latency_n "
                "FROM ("
                "SELECT dimension, value, grp_captured, requests, origin_5xx, "
                f"{_sketch_quantiles_from_map('latency', (0.5, 0.95, 0.99))} "
                "FROM ("
                "SELECT dimension, value, "
                "groupBitAnd(capture_v1) AS grp_captured, "
                "sum(origin_minute_dimensions.requests) AS requests, "
                "sum(origin_5xx) AS origin_5xx, "
                f"{_sketch_map_select('latency', 'latency', already_gated_wf=True)} "
                f"FROM {source} "
                "GROUP BY dimension, value "
                "HAVING (dimension != 'url' OR sum(origin_minute_dimensions.requests) >= {min_requests:UInt64}) "
                "AND (dimension != 'oip' OR sum(origin_minute_dimensions.requests) >= 10)"
                ")"
                ") "
                "QUALIFY dimension != '_capture' "
                f"{order_clause}"
            )
        else:
            params["origin_semantic_version"] = _ORIGIN_MIN_SUPPORTED_SEMANTIC_VERSION
            leg_cond = "semantic_version < {origin_semantic_version:UInt8}"
            sql = (
                f"/* origin:dimensions_batch */ {elig_with}"
                "SELECT dimension, value, "
                "groupBitAnd(grp_captured) OVER () AS captured, "
                "sum(grp_legacy_rows) OVER () AS legacy_rows, "
                "minMap(grp_legacy_lo_map) OVER () AS legacy_lo_map, "
                "maxMap(grp_legacy_hi_map) OVER () AS legacy_hi_map, "
                "requests, origin_5xx, latency_q, latency_n "
                "FROM ("
                "SELECT dimension, value, grp_captured, grp_legacy_rows, grp_legacy_lo_map, grp_legacy_hi_map, "
                "requests, origin_5xx, "
                f"{_sketch_quantiles_from_map('latency', (0.5, 0.95, 0.99))} "
                "FROM ("
                "SELECT dimension, value, "
                "groupBitAnd(capture_v1) AS grp_captured, "
                f"countIf({leg_cond}) AS grp_legacy_rows, "
                f"minMapIf([toUnixTimestamp(toStartOfHour(bucket_start))], [toUnixTimestamp(bucket_start)], {leg_cond}) "
                "AS grp_legacy_lo_map, "
                f"maxMapIf([toUnixTimestamp(toStartOfHour(bucket_start))], [toUnixTimestamp(bucket_start)], {leg_cond}) "
                "AS grp_legacy_hi_map, "
                "sum(origin_minute_dimensions.requests) AS requests, "
                "sum(origin_5xx) AS origin_5xx, "
                f"{_sketch_map_select('latency', 'latency', already_gated_wf=True)} "
                f"FROM {source} "
                "GROUP BY dimension, value "
                "HAVING ((dimension != 'url' OR sum(origin_minute_dimensions.requests) >= {min_requests:UInt64}) "
                "AND (dimension != 'oip' OR sum(origin_minute_dimensions.requests) >= 10)) "
                "OR grp_legacy_rows > 0"
                ")"
                ") "
                "QUALIFY dimension != '_capture' "
                "AND (dimension != 'url' OR requests >= {min_requests:UInt64}) "
                "AND (dimension != 'oip' OR requests >= 10) "
                f"{order_clause}"
            )
    rows = service.client.execute(sql, params)
    inline_legacy_spans: list[tuple[datetime, datetime]] | None = None
    if hybrid is None and any(int(row.get("legacy_rows") or 0) > 0 for row in rows):
        if legacy_event is not None:
            legacy_event.set()
        inline_legacy_spans = _inline_legacy_spans_from_rows(rows[:1], start_time, end_time)
    grouped: dict[str, list[dict[str, Any]]] = {dim: [] for dim in dimensions}
    for row in rows:
        dim = str(row.get("dimension") or "")
        if dim in grouped and covers(int(row.get("captured") or 0), *_DIM_FIELDS[dim]):
            grouped[dim].append(row)
    return grouped, inline_legacy_spans


def _shape_slow_urls(rows: list[dict[str, Any]], *, approx: dict[str, Any]) -> dict[str, Any]:
    return shape_origin_slow_urls_response(
        [
            shape_origin_slow_url_row(
                row["value"],
                int(round(float(row["requests"]))),
                _milliseconds(_quantile(row, "latency", 0)),
                _milliseconds(_quantile(row, "latency", 1)),
                _milliseconds(_quantile(row, "latency", 2)),
            )
            for row in rows
        ],
        **approx,
    )


def _slow_urls(
    service: HighScaleService,
    req: Any,
    start_time: str | None,
    end_time: str | None,
    *,
    legacy_event: threading.Event | None = None,
    hybrid: tuple[FactsScope, list[tuple[int, int]]] | None = None,
    hourly_plan: _OriginHourlyPlan | None = None,
) -> dict[str, Any]:
    min_requests = int(getattr(req, "slow_urls_min_requests", None) or getattr(req, "min_requests", 10) or 10)
    limit = int(getattr(req, "slow_urls_limit", None) or getattr(req, "limit", 20) or 20)
    rows = _dimension_rows(
        service,
        marker="slow_urls",
        dimension="url",
        start_time=start_time,
        end_time=end_time,
        inner_select=(
            "sum(origin_minute_dimensions.requests) AS requests, "
            f"{_sketch_map_select('latency', 'latency', is_slot=hybrid is not None, already_gated_wf=True)}"
        ),
        outer_select=f"requests, {_sketch_quantiles_from_map('latency', (0.5, 0.95, 0.99))}",
        having="sum(origin_minute_dimensions.requests) >= {min_requests:UInt64}",
        order_by=_ORDER_BY_P50,
        limit=limit,
        extra_params={"min_requests": min_requests},
        legacy_event=legacy_event,
        hybrid=hybrid,
        hourly_plan=hourly_plan,
    )
    return _shape_slow_urls(rows, approx=_APPROX)


def _status_codes(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    *,
    legacy_event: threading.Event | None = None,
    hybrid: tuple[FactsScope, list[tuple[int, int]]] | None = None,
    hourly_plan: _OriginHourlyPlan | None = None,
) -> dict[str, Any]:
    rows = _dimension_rows(
        service,
        marker="status_codes",
        dimension="status",
        start_time=start_time,
        end_time=end_time,
        inner_select=(
            "sum(origin_minute_dimensions.requests) AS requests, "
            "sum(sum(origin_minute_dimensions.requests)) OVER () AS total_requests"
        ),
        outer_select="requests, total_requests",
        order_by="requests DESC",
        legacy_event=legacy_event,
        hybrid=hybrid,
        hourly_plan=hourly_plan,
    )
    return shape_status_code_rows(
        [
            {
                **r,
                "requests": int(round(float(r.get("requests") or 0.0))),
                "total_requests": int(round(float(r.get("total_requests") or 0.0))),
            }
            for r in rows
        ],
        round_pct=False,
    )


def _latency_dimension(
    service: HighScaleService,
    *,
    marker: str,
    dimension: str,
    start_time: str | None,
    end_time: str | None,
    limit: int | None = None,
    having: str | None = None,
    legacy_event: threading.Event | None = None,
    hybrid: tuple[FactsScope, list[tuple[int, int]]] | None = None,
    hourly_plan: _OriginHourlyPlan | None = None,
) -> list[dict[str, Any]]:
    return _dimension_rows(
        service,
        marker=marker,
        dimension=dimension,
        start_time=start_time,
        end_time=end_time,
        inner_select=(
            "sum(origin_minute_dimensions.requests) AS requests, "
            "sum(origin_5xx) AS origin_5xx, "
            f"{_sketch_map_select('latency', 'latency', is_slot=hybrid is not None, already_gated_wf=True)}"
        ),
        outer_select=f"requests, origin_5xx, {_sketch_quantiles_from_map('latency', (0.5, 0.95))}",
        order_by="latency_q[2] DESC",
        limit=limit,
        having=having,
        legacy_event=legacy_event,
        hybrid=hybrid,
        hourly_plan=hourly_plan,
    )


def _milliseconds(value: object) -> float | None:
    return us_to_ms(value)


def _float_or_none(value: object) -> float | None:
    return opt_float(value)


def origin_aggregates(
    service: HighScaleService, req: Any, start_time: str | None, end_time: str | None, *, sections: set[str] | None
) -> dict[str, Any]:
    sections = sections or set(_EMPTY)
    is_real_ch = is_real_clickhouse_client(service.client)
    memo_key: str | None = None
    if is_real_ch and start_time is not None and end_time is not None:
        memo_key = service_digest_key(
            service.service_id,
            {
                "ep": "hs_origin_aggregates",
                "cid": client_cache_token(service.client),
                "s": normalize_cache_bound(start_time),
                "e": normalize_cache_bound(end_time),
                "f": serialize_filters_for_key(getattr(req, "filters", None) or {}),
                "sec": sorted(sections),
                "bm": getattr(req, "bucket_minutes", None),
                "tm": getattr(req, "timeseries_metric", None) or getattr(req, "metric", None),
                "tp": getattr(req, "timeseries_percentile", None) or getattr(req, "percentile", None),
                "sl": getattr(req, "slow_urls_limit", None) or getattr(req, "limit", None),
                "sm": getattr(req, "slow_urls_min_requests", None) or getattr(req, "min_requests", None),
                "rt": request_facts_read_table(),
            },
        )

    def _compute() -> dict[str, Any]:
        trace = HighScaleSections(service.service_id, "origin")
        filter_sql, _ = build_clickhouse_filters(req.filters, table=request_facts_read_table())
        edges: _MinuteEdges | None = None
        if filter_sql != "1=1":
            facts: FactsScope | None = _facts_scope(
                service, start_time, end_time, req.filters, summary_only=sections <= _SUMMARY_SECTIONS
            )
        elif is_real_ch:
            use_full_facts_for_edges, edges = _split_minute_edges(start_time, end_time)
            facts = (
                _facts_scope(service, start_time, end_time, req.filters, summary_only=sections <= _SUMMARY_SECTIONS)
                if use_full_facts_for_edges
                else None
            )
        else:
            partial_minutes = any(
                bound is not None and (bound.second or bound.microsecond)
                for bound in (range_value(start_time), range_value(end_time))
            )
            facts = (
                _facts_scope(service, start_time, end_time, req.filters, summary_only=sections <= _SUMMARY_SECTIONS)
                if partial_minutes
                else None
            )
        proj_start_time = edges.proj_start if edges is not None else start_time
        proj_end_time = edges.proj_end if edges is not None else end_time

        _DIM_SECTION_MAP = (
            ("slow_urls", "url"),
            ("status_codes", "status"),
            ("path_breakdown", "edge"),
            ("pop_latency", "pop"),
            ("ip_health", "oip"),
        )
        min_requests = int(getattr(req, "slow_urls_min_requests", None) or getattr(req, "min_requests", 10) or 10)
        slow_limit = int(getattr(req, "slow_urls_limit", None) or getattr(req, "limit", 20) or 20)
        pop_limit = int(getattr(req, "pop_latency_limit", None) or getattr(req, "limit", 30) or 30)
        ip_limit = int(getattr(req, "ip_health_limit", None) or getattr(req, "limit", 30) or 30)
        per_dim_limit = max(slow_limit, pop_limit, ip_limit, 100)

        def _build_tasks(
            facts_scope: FactsScope | None,
            approx_flags: dict[str, Any],
            summary_legacy_ev: threading.Event | None,
            dims_legacy_ev: threading.Event | None,
            hybrid: tuple[FactsScope, list[tuple[int, int]]] | None = None,
            *,
            include_sections: set[str] | None = None,
            dims_prechecked_windows: list[tuple[datetime, datetime]] | None = None,
            hourly_plan: _OriginHourlyPlan | None = None,
        ) -> tuple[list[tuple[str, Any]], bool, bool, bool]:
            target_sections = sections if include_sections is None else include_sections

            def latency_rows(marker: str, dimension: str, limit: int | None = None, having: str | None = None):
                if facts_scope is not None:
                    return _facts_latency_dimension(
                        service, facts_scope, marker=marker, dimension=dimension, limit=limit
                    )
                return _latency_dimension(
                    service,
                    marker=marker,
                    dimension=dimension,
                    start_time=proj_start_time,
                    end_time=proj_end_time,
                    limit=limit,
                    having=having,
                    legacy_event=dims_legacy_ev,
                    hybrid=hybrid,
                    hourly_plan=hourly_plan,
                )

            def _build_path_breakdown() -> dict[str, Any]:
                rows = latency_rows("path_breakdown", "edge")
                return shape_origin_path_breakdown(
                    [
                        shape_origin_path_row(
                            row["value"] == "true",
                            int(round(float(row["requests"]))),
                            _milliseconds(_quantile(row, "latency", 0)),
                            _milliseconds(_quantile(row, "latency", 1)),
                        )
                        for row in rows
                    ],
                    shielding_detected=any(row["value"] == "false" for row in rows),
                    **approx_flags,
                )

            def _build_pop_latency() -> dict[str, Any]:
                rows = latency_rows("pop_latency", "pop", limit=pop_limit)
                shaped_inputs = [
                    {
                        "pop": row["value"],
                        "requests": int(round(float(row["requests"]))),
                        "p50_ms": _milliseconds(_quantile(row, "latency", 0)),
                        "p95_ms": _milliseconds(_quantile(row, "latency", 1)),
                    }
                    for row in rows
                ]
                return shape_pop_latency_rows(shaped_inputs, include_median_when_empty=True, **approx_flags)

            def _build_ip_health() -> dict[str, Any]:
                rows = latency_rows(
                    "ip_health", "oip", limit=ip_limit, having="sum(origin_minute_dimensions.requests) >= 10"
                )
                return shape_origin_ip_health_response(
                    [
                        shape_origin_ip_health_row(
                            row["value"],
                            int(round(float(row["requests"]))),
                            _milliseconds(_quantile(row, "latency", 0)),
                            _milliseconds(_quantile(row, "latency", 1)),
                            round(float(row.get("origin_5xx") or 0.0) * 100.0 / float(row["requests"]), 1),
                        )
                        for row in rows
                        if float(row["requests"]) > 0.0
                    ],
                    has_data=bool(rows),
                    **approx_flags,
                )

            tasks: list[tuple[str, Any]] = []
            use_fact_summary_ts = (
                is_real_ch and facts_scope is not None and {"summary", "timeseries"} <= target_sections
            )
            use_proj_summary_ts = is_real_ch and facts_scope is None and {"summary", "timeseries"} <= target_sections
            if use_fact_summary_ts and facts_scope is not None:
                tasks.append(("facts_summary_ts", lambda: _facts_summary_and_timeseries(service, facts_scope, req)))
            elif use_proj_summary_ts:
                if hybrid is not None:
                    h_scope, h_pairs = hybrid
                    tasks.append(
                        (
                            "summary_ts",
                            lambda: _hybrid_summary_and_timeseries(
                                service, req, proj_start_time, proj_end_time, h_scope, h_pairs
                            ),
                        )
                    )
                else:
                    tasks.append(
                        (
                            "summary_ts",
                            lambda: _summary_and_timeseries(
                                service, req, proj_start_time, proj_end_time, legacy_event=summary_legacy_ev
                            ),
                        )
                    )
            else:
                if "summary" in target_sections:
                    tasks.append(
                        (
                            "summary",
                            lambda: (
                                _hybrid_summary(service, proj_start_time, proj_end_time, hybrid[0], hybrid[1])
                                if hybrid is not None
                                else (
                                    _origin_summary(
                                        service, proj_start_time, proj_end_time, legacy_event=summary_legacy_ev
                                    )
                                    if facts_scope is None
                                    else _facts_summary(service, facts_scope)
                                )
                            ),
                        )
                    )
                if "timeseries" in target_sections:
                    tasks.append(
                        (
                            "timeseries",
                            lambda: (
                                _hybrid_timeseries(service, req, proj_start_time, proj_end_time, hybrid[0], hybrid[1])
                                if hybrid is not None
                                else (
                                    _timeseries(
                                        service, req, proj_start_time, proj_end_time, legacy_event=summary_legacy_ev
                                    )
                                    if facts_scope is None
                                    else _facts_timeseries(service, facts_scope, req)
                                )
                            ),
                        )
                    )
            batched_dims = [dim for sec, dim in _DIM_SECTION_MAP if sec in target_sections] if is_real_ch else []
            use_dim_batch = len(batched_dims) >= 2
            if use_dim_batch and facts_scope is not None:
                tasks.append(
                    (
                        "dimensions_batch",
                        lambda: _facts_dimensions_batch(
                            service,
                            facts_scope,
                            dimensions=batched_dims,
                            min_requests=min_requests,
                            slow_limit=slow_limit,
                            pop_limit=pop_limit,
                            ip_limit=ip_limit,
                        ),
                    )
                )
            elif use_dim_batch:
                tasks.append(
                    (
                        "dimensions_batch",
                        lambda: _dimensions_batch_rows(
                            service,
                            dimensions=batched_dims,
                            start_time=proj_start_time,
                            end_time=proj_end_time,
                            min_requests=min_requests,
                            per_dim_limit=per_dim_limit,
                            legacy_event=dims_legacy_ev,
                            hybrid=hybrid,
                            pre_dims_windows=dims_prechecked_windows,
                            hourly_plan=hourly_plan,
                        ),
                    )
                )
            else:
                if "slow_urls" in target_sections:
                    tasks.append(
                        (
                            "slow_urls",
                            lambda: (
                                _slow_urls(
                                    service,
                                    req,
                                    proj_start_time,
                                    proj_end_time,
                                    legacy_event=dims_legacy_ev,
                                    hybrid=hybrid,
                                    hourly_plan=hourly_plan,
                                )
                                if facts_scope is None
                                else _facts_slow_urls(service, facts_scope, req)
                            ),
                        )
                    )
                if "status_codes" in target_sections:
                    tasks.append(
                        (
                            "status_codes",
                            lambda: (
                                _status_codes(
                                    service,
                                    proj_start_time,
                                    proj_end_time,
                                    legacy_event=dims_legacy_ev,
                                    hybrid=hybrid,
                                    hourly_plan=hourly_plan,
                                )
                                if facts_scope is None
                                else _facts_status_codes(service, facts_scope)
                            ),
                        )
                    )
                if "path_breakdown" in target_sections:
                    tasks.append(("path_breakdown", _build_path_breakdown))
                if "pop_latency" in target_sections:
                    tasks.append(("pop_latency", _build_pop_latency))
                if "ip_health" in target_sections:
                    tasks.append(("ip_health", _build_ip_health))
            return tasks, use_dim_batch, use_fact_summary_ts, use_proj_summary_ts

        def _shape_dim_batch(res: dict[str, Any], approx_flags: dict[str, Any], *, facts_mode: bool) -> None:
            grouped = res.pop("dimensions_batch", {})
            if "slow_urls" in sections:
                if facts_mode:
                    res["slow_urls"] = shape_origin_slow_urls_response(
                        [
                            shape_origin_slow_url_row(
                                row["value"],
                                row["requests"],
                                _milliseconds(_quantile(row, "latency_q", 0, "requests")),
                                _milliseconds(_quantile(row, "latency_q", 1, "requests")),
                                _milliseconds(_quantile(row, "latency_q", 2, "requests")),
                            )
                            for row in grouped.get("url", [])[:slow_limit]
                        ],
                        **approx_flags,
                    )
                else:
                    res["slow_urls"] = _shape_slow_urls(grouped.get("url", [])[:slow_limit], approx=approx_flags)
            if "status_codes" in sections:
                st_rows = grouped.get("status", [])
                st_total = int(round(sum(float(r["requests"]) for r in st_rows)))
                extra_status = approx_flags if facts_mode else {}
                res["status_codes"] = shape_status_code_rows(
                    [{**r, "requests": int(round(float(r["requests"]))), "total_requests": st_total} for r in st_rows],
                    round_pct=False,
                    **extra_status,
                )
            lat_alias = "latency_q" if facts_mode else "latency"
            lat_count_key = "latency_n" if facts_mode else None
            if "path_breakdown" in sections:
                edge_rows = grouped.get("edge", [])
                res["path_breakdown"] = shape_origin_path_breakdown(
                    [
                        shape_origin_path_row(
                            row["value"] == "true",
                            int(round(float(row["requests"]))),
                            _milliseconds(_quantile(row, lat_alias, 0, lat_count_key)),
                            _milliseconds(_quantile(row, lat_alias, 1, lat_count_key)),
                        )
                        for row in edge_rows
                    ],
                    shielding_detected=any(row["value"] == "false" for row in edge_rows),
                    **approx_flags,
                )
            if "pop_latency" in sections:
                pop_rows = grouped.get("pop", [])[:pop_limit]
                res["pop_latency"] = shape_pop_latency_rows(
                    [
                        {
                            "pop": row["value"],
                            "requests": int(round(float(row["requests"]))),
                            "p50_ms": _milliseconds(_quantile(row, lat_alias, 0, lat_count_key)),
                            "p95_ms": _milliseconds(_quantile(row, lat_alias, 1, lat_count_key)),
                        }
                        for row in pop_rows
                    ],
                    include_median_when_empty=True,
                    **approx_flags,
                )
            if "ip_health" in sections:
                ip_rows = grouped.get("oip", [])[:ip_limit]
                res["ip_health"] = shape_origin_ip_health_response(
                    [
                        shape_origin_ip_health_row(
                            row["value"],
                            int(round(float(row["requests"]))),
                            _milliseconds(_quantile(row, lat_alias, 0, lat_count_key)),
                            _milliseconds(_quantile(row, lat_alias, 1, lat_count_key)),
                            round(float(row.get("origin_5xx") or 0.0) * 100.0 / float(row["requests"]), 1),
                        )
                        for row in ip_rows
                        if float(row["requests"]) > 0.0
                    ],
                    has_data=bool(ip_rows),
                    **approx_flags,
                )

        def _unpack_batched(
            res: dict[str, Any],
            approx_flags: dict[str, Any],
            *,
            dim_batch: bool,
            summary_ts: bool,
            proj_summary_ts: bool,
            facts_mode: bool,
        ) -> tuple[list[tuple[datetime, datetime]] | None, list[tuple[datetime, datetime]] | None]:
            inline_sum_spans: list[tuple[datetime, datetime]] | None = None
            inline_dims_spans: list[tuple[datetime, datetime]] | None = None
            if summary_ts and "facts_summary_ts" in res:
                res["summary"], res["timeseries"] = res.pop("facts_summary_ts")
            if proj_summary_ts and "summary_ts" in res:
                unpacked = res.pop("summary_ts")
                if len(unpacked) == 3:
                    res["summary"], res["timeseries"], inline_sum_spans = unpacked
                else:
                    res["summary"], res["timeseries"] = unpacked
            if dim_batch:
                dim_val = res.get("dimensions_batch")
                if isinstance(dim_val, tuple) and len(dim_val) == 2:
                    res["dimensions_batch"], inline_dims_spans = dim_val
                _shape_dim_batch(res, approx_flags, facts_mode=facts_mode)
            return inline_sum_spans, inline_dims_spans

        def _use_full_facts(group_windows: list[tuple[datetime, datetime]]) -> bool:
            return (
                not group_windows
                or _covers_full_window(group_windows, proj_start_time, proj_end_time)
                or _is_majority_legacy(group_windows, proj_start_time, proj_end_time)
            )

        approx = _APPROX if facts is None else _NOT_APPROX
        summary_legacy_event = threading.Event() if facts is None else None
        dims_legacy_event = threading.Event() if facts is None else None
        sum_secs_all = sections & _SUMMARY_SECTIONS
        dim_secs_all = sections & _DIM_SECTIONS
        sum_mode = "proj"
        dim_mode = "proj"
        pre_sum_windows: list[tuple[datetime, datetime]] = []
        pre_dims_windows: list[tuple[datetime, datetime]] | None = None
        dim_hourly_plan: _OriginHourlyPlan | None = None
        if (
            facts is None
            and is_real_ch
            and proj_start_time is not None
            and proj_end_time is not None
            and _valid_utc_range(proj_start_time, proj_end_time) is not None
        ):
            proj_s_dt = range_value(proj_start_time)
            proj_e_dt = range_value(proj_end_time)
            need_precheck_dims = bool(dim_secs_all)
            dim_minute_spans: tuple[tuple[int, int], ...] | None = None
            if dim_secs_all:
                dim_hourly_plan = trace.run(
                    "hourly_plan",
                    lambda: _resolve_origin_hourly_plan(service.client, service.service_id, proj_s_dt, proj_e_dt),
                    source="projection",
                    activity="overhead",
                )
                if dim_hourly_plan is not None:
                    if not dim_hourly_plan.minute_spans:
                        pre_dims_windows = []
                        need_precheck_dims = False
                    else:
                        dim_minute_spans = dim_hourly_plan.minute_spans
            if sum_secs_all or need_precheck_dims:
                pre_sum_windows, checked_dims_windows = _legacy_windows_cached(
                    service,
                    proj_start_time,
                    proj_end_time,
                    include_summary=bool(sum_secs_all),
                    include_dimensions=need_precheck_dims,
                    dim_minute_spans=dim_minute_spans,
                    trace=trace,
                )
                if need_precheck_dims:
                    pre_dims_windows = checked_dims_windows
            if sum_secs_all and pre_sum_windows:
                sum_mode = "full_facts" if _use_full_facts(pre_sum_windows) else "hybrid"
            if dim_secs_all and pre_dims_windows:
                dim_mode = "full_facts" if _use_full_facts(pre_dims_windows) else "hybrid"
                if (
                    dim_mode == "hybrid"
                    and dim_hourly_plan is not None
                    and _plan_overlaps_spans(dim_hourly_plan, pre_dims_windows)
                ):
                    dim_hourly_plan = _resolve_origin_hourly_plan(
                        service.client,
                        service.service_id,
                        proj_s_dt,
                        proj_e_dt,
                        gap_spans=tuple(pre_dims_windows),
                    )

        if facts is None:
            tasks: list[tuple[str, Any]] = []
            task_sources: dict[str, Literal["fact", "projection", "projected_fact", "mixed", "unknown"]] = {}
            wave1_meta: list[tuple[bool, bool, bool, bool]] = []

            def _queue_wave1_group(g_secs: set[str], g_mode: str, g_wins: list[tuple[datetime, datetime]]) -> None:
                if not g_secs:
                    return
                g_summary_only = g_secs <= _SUMMARY_SECTIONS
                g_hourly_plan = dim_hourly_plan if (g_secs & _DIM_SECTIONS) else None
                g_src: Literal["fact", "projection", "projected_fact", "mixed", "unknown"]
                if g_mode == "full_facts":
                    g_facts = _facts_scope(service, start_time, end_time, req.filters, summary_only=g_summary_only)
                    g_tasks, g_db, g_fst, g_pst = _build_tasks(
                        g_facts, _NOT_APPROX, None, None, include_sections=g_secs
                    )
                    g_src, g_fm = "fact", True
                elif g_mode == "hybrid" or edges is not None:
                    g_pairs = [(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in g_wins]
                    g_hf = _legacy_facts_scope(
                        service,
                        proj_start_time,
                        proj_end_time,
                        req.filters,
                        g_pairs,
                        summary_only=g_summary_only,
                        edges=edges,
                    )
                    g_tasks, g_db, g_fst, g_pst = _build_tasks(
                        None,
                        _APPROX,
                        None,
                        None,
                        hybrid=(g_hf, g_pairs),
                        include_sections=g_secs,
                        hourly_plan=g_hourly_plan,
                    )
                    g_src, g_fm = "fact", False
                else:
                    g_tasks, g_db, g_fst, g_pst = _build_tasks(
                        None,
                        _APPROX,
                        summary_legacy_event,
                        dims_legacy_event,
                        include_sections=g_secs,
                        dims_prechecked_windows=pre_dims_windows,
                        hourly_plan=g_hourly_plan,
                    )
                    g_src, g_fm = "projection", False
                tasks.extend(g_tasks)
                for key, _ in g_tasks:
                    task_sources[key] = g_src
                wave1_meta.append((g_db, g_fst, g_pst, g_fm))

            if sum_mode == dim_mode and (sum_mode != "hybrid" or pre_sum_windows == (pre_dims_windows or [])):
                _queue_wave1_group(sum_secs_all | dim_secs_all, sum_mode, pre_sum_windows)
            else:
                _queue_wave1_group(sum_secs_all, sum_mode, pre_sum_windows)
                _queue_wave1_group(dim_secs_all, dim_mode, pre_dims_windows or [])

            need_legacy_requests = (bool(sum_secs_all) and sum_mode != "full_facts") or (
                bool(dim_secs_all) and dim_mode != "full_facts"
            )
            if need_legacy_requests:
                tasks.append(
                    (
                        "legacy_requests",
                        lambda: _check_legacy_requests(service, start_time, end_time, is_real_ch=is_real_ch),
                    )
                )
                task_sources["legacy_requests"] = "fact"
            result = trace.run_parallel(
                tasks,
                source=lambda key: task_sources[key],
                activity=lambda key: "overhead" if key == "legacy_requests" else "compute",
            )
            legacy_requests = result.pop("legacy_requests", None)
            inline_sum_spans: list[tuple[datetime, datetime]] | None = None
            inline_dims_spans: list[tuple[datetime, datetime]] | None = None
            for g_db, g_fst, g_pst, g_fm in wave1_meta:
                s_sp, d_sp = _unpack_batched(
                    result,
                    _NOT_APPROX if g_fm else _APPROX,
                    dim_batch=g_db,
                    summary_ts=g_fst,
                    proj_summary_ts=g_pst,
                    facts_mode=g_fm,
                )
                if s_sp is not None:
                    inline_sum_spans = s_sp
                if d_sp is not None:
                    inline_dims_spans = d_sp
        else:
            tasks, use_dim_batch, use_fact_summary_ts, use_proj_summary_ts = _build_tasks(facts, approx, None, None)
            result = trace.run_parallel(tasks, source="fact")
            legacy_requests = None
            inline_sum_spans, inline_dims_spans = _unpack_batched(
                result,
                approx,
                dim_batch=use_dim_batch,
                summary_ts=use_fact_summary_ts,
                proj_summary_ts=use_proj_summary_ts,
                facts_mode=True,
            )

        pre_hybrid = (bool(sum_secs_all) and sum_mode == "hybrid") or (bool(dim_secs_all) and dim_mode == "hybrid")
        sum_is_legacy = facts is None and summary_legacy_event is not None and summary_legacy_event.is_set()
        dims_is_legacy = facts is None and dims_legacy_event is not None and dims_legacy_event.is_set()
        if sum_is_legacy or dims_is_legacy:
            sum_windows: list[tuple[datetime, datetime]] = (
                inline_sum_spans if sum_is_legacy and inline_sum_spans is not None else []
            )
            dims_windows: list[tuple[datetime, datetime]] = (
                inline_dims_spans if dims_is_legacy and inline_dims_spans is not None else []
            )
            need_sum_windows = sum_is_legacy and inline_sum_spans is None
            need_dims_windows = dims_is_legacy and inline_dims_spans is None
            if need_sum_windows or need_dims_windows:
                fetched_windows = trace.run(
                    "legacy_windows",
                    lambda: _legacy_windows(
                        service,
                        start_time,
                        end_time,
                        include_summary=need_sum_windows and bool(sections & _SUMMARY_SECTIONS),
                        include_dimensions=need_dims_windows and bool(sections & _DIM_SECTIONS),
                    ),
                    source="projection",
                    activity="overhead",
                )
                if need_sum_windows:
                    sum_windows = fetched_windows
                if need_dims_windows:
                    dims_windows = fetched_windows

            def _run_group(group_sections: set[str], group_windows: list[tuple[datetime, datetime]]) -> bool:
                if not group_sections:
                    return False
                summary_only = group_sections <= _SUMMARY_SECTIONS
                if _use_full_facts(group_windows):
                    group_facts = _facts_scope(service, start_time, end_time, req.filters, summary_only=summary_only)
                    g_tasks, g_dim_batch, g_fact_sum_ts, g_proj_sum_ts = _build_tasks(
                        group_facts, _NOT_APPROX, None, None, include_sections=group_sections
                    )
                    g_res = trace.run_parallel(g_tasks, source="fact")
                    _unpack_batched(
                        g_res,
                        _NOT_APPROX,
                        dim_batch=g_dim_batch,
                        summary_ts=g_fact_sum_ts,
                        proj_summary_ts=g_proj_sum_ts,
                        facts_mode=True,
                    )
                    result.update(g_res)
                    return False
                epoch_pairs = [(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in group_windows]
                hybrid_facts = _legacy_facts_scope(
                    service, start_time, end_time, req.filters, epoch_pairs, summary_only=summary_only
                )
                g_tasks, g_dim_batch, g_fact_sum_ts, g_proj_sum_ts = _build_tasks(
                    None,
                    _APPROX,
                    None,
                    None,
                    hybrid=(hybrid_facts, epoch_pairs),
                    include_sections=group_sections,
                )
                g_res = trace.run_parallel(g_tasks, source="fact")
                _unpack_batched(
                    g_res,
                    _APPROX,
                    dim_batch=g_dim_batch,
                    summary_ts=g_fact_sum_ts,
                    proj_summary_ts=g_proj_sum_ts,
                    facts_mode=False,
                )
                result.update(g_res)
                return True

            sum_secs = sections & _SUMMARY_SECTIONS if sum_is_legacy else set()
            dim_secs = sections & _DIM_SECTIONS if dims_is_legacy else set()
            used_hybrid = False
            if sum_secs and dim_secs and sum_windows == dims_windows:
                used_hybrid = _run_group(sum_secs | dim_secs, sum_windows)
            elif sum_secs and dim_secs:
                combined_tasks: list[tuple[str, Any]] = []
                group_meta: list[tuple[bool, bool, bool, bool, bool]] = []
                for g_secs, g_wins in ((sum_secs, sum_windows), (dim_secs, dims_windows)):
                    g_summary_only = g_secs <= _SUMMARY_SECTIONS
                    if _use_full_facts(g_wins):
                        g_facts = _facts_scope(service, start_time, end_time, req.filters, summary_only=g_summary_only)
                        g_tasks, g_db, g_fst, g_pst = _build_tasks(
                            g_facts, _NOT_APPROX, None, None, include_sections=g_secs
                        )
                        group_meta.append((g_db, g_fst, g_pst, True, False))
                    else:
                        g_pairs = [(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in g_wins]
                        g_hf = _legacy_facts_scope(
                            service, start_time, end_time, req.filters, g_pairs, summary_only=g_summary_only
                        )
                        g_tasks, g_db, g_fst, g_pst = _build_tasks(
                            None, _APPROX, None, None, hybrid=(g_hf, g_pairs), include_sections=g_secs
                        )
                        group_meta.append((g_db, g_fst, g_pst, False, True))
                    combined_tasks.extend(g_tasks)
                g_res = trace.run_parallel(combined_tasks, source="fact")
                for g_db, g_fst, g_pst, g_fm, g_hyb in group_meta:
                    _unpack_batched(
                        g_res,
                        _NOT_APPROX if g_fm else _APPROX,
                        dim_batch=g_db,
                        summary_ts=g_fst,
                        proj_summary_ts=g_pst,
                        facts_mode=g_fm,
                    )
                    used_hybrid = used_hybrid or g_hyb
                result.update(g_res)
            else:
                if sum_secs:
                    used_hybrid = _run_group(sum_secs, sum_windows) or used_hybrid
                if dim_secs:
                    used_hybrid = _run_group(dim_secs, dims_windows) or used_hybrid
            remaining_proj = (bool(sum_secs_all) and sum_mode == "proj" and not sum_is_legacy) or (
                bool(dim_secs_all) and dim_mode == "proj" and not dims_is_legacy
            )
            if (
                (used_hybrid or pre_hybrid or remaining_proj)
                and legacy_requests
                and any(section.get("has_data") for section in result.values())
            ):
                empty = empty_origin_aggregates(include_has_data=False)
                empty["summary"] = empty_origin_summary()
                result = {section: empty[section] for section in result}
        elif facts is None and legacy_requests and any(section.get("has_data") for section in result.values()):
            empty = empty_origin_aggregates(include_has_data=False)
            empty["summary"] = empty_origin_summary()
            result = {section: empty[section] for section in result}

        summary = result.get("summary", _EMPTY["summary"])
        return {"has_data": bool(summary.get("has_data")), **result, "section_timings": trace.timings()}

    if memo_key is not None:
        return _origin_memo.get_or_build(memo_key, "hs_origin_agg", _compute)
    return _compute()


def origin_section(
    service: HighScaleService, req: Any, start_time: str | None, end_time: str | None, section: str
) -> dict[str, Any]:
    agg = origin_aggregates(service, req, start_time, end_time, sections={section})
    sec = {k: v for k, v in agg[section].items() if k not in ("_approx", "_approx_note")}
    out: dict[str, Any] = {**sec, "section_timings": agg.get("section_timings", [])}
    if "_is_cached" in agg:
        out["_is_cached"] = agg["_is_cached"]
    if "_response_cache" in agg:
        out["_response_cache"] = agg["_response_cache"]
    return out


@dataclass(frozen=True)
class OriginProjection:
    summary_rows: tuple[dict[str, Any], ...]
    dimension_rows: tuple[dict[str, Any], ...]


@dataclass
class _OriginAccumulator:
    captured: int = ALL_CAPTURED
    requests: int = 0
    w_requests: float = 0.0
    misses: int = 0
    w_misses: float = 0.0
    passes: int = 0
    w_passes: float = 0.0
    origin_5xx: int = 0
    w_origin_5xx: float = 0.0
    status_count: int = 0
    w_status_count: float = 0.0
    origin_bytes: int = 0
    w_origin_bytes: float = 0.0
    w_latency_count: float = 0.0
    w_ttlb_count: float = 0.0
    w_overhead_count: float = 0.0
    w_origin_bytes_count: float = 0.0
    latencies: list[float] = _dc_field(default_factory=list)
    latency_weights: list[float] = _dc_field(default_factory=list)
    ttlb_values: list[float] = _dc_field(default_factory=list)
    ttlb_weights: list[float] = _dc_field(default_factory=list)
    overhead_values: list[float] = _dc_field(default_factory=list)
    overhead_weights: list[float] = _dc_field(default_factory=list)
    byte_values: list[float] = _dc_field(default_factory=list)
    byte_weights: list[float] = _dc_field(default_factory=list)


_UNSET: Any = object()


def _accumulate_origin_row(
    summaries: dict[datetime, _OriginAccumulator],
    dimensions: dict[tuple[datetime, str, str], _OriginAccumulator],
    row: Mapping[str, Any],
    bucket: datetime,
    *,
    cache_outcome: Any = _UNSET,
    no_origin: Any = _UNSET,
    ttfb: Any = _UNSET,
    ottfb: Any = _UNSET,
    ottlb: Any = _UNSET,
    elapsed: Any = _UNSET,
    url: Any = _UNSET,
    pop: Any = _UNSET,
) -> None:
    # A minute without any origin readings must still participate in the range proof.
    w = 1.0 / canonical_sample_prob(row.get("sample_prob"))
    summary = summaries[bucket]
    summary.captured &= captured_sources(row)
    raw_ottfb = _finite_float(row.get("ottfb")) if ottfb is _UNSET else ottfb
    if raw_ottfb is not None:
        latency: float | None = raw_ottfb
    else:
        cache_no_origin = (
            classify_cache_state(_text(row.get("cache"))).origin == "none" if no_origin is _UNSET else no_origin
        )
        if cache_no_origin:
            latency = None
        else:
            raw_ttfb = _finite_float(row.get("ttfb")) if ttfb is _UNSET else ttfb
            latency = raw_ttfb * 1_000_000.0 if raw_ttfb is not None else None
    status = _integer(row.get("ost"))
    origin_bytes = _non_negative_integer(row.get("obytes"))
    if latency is not None:
        _add_latency_metrics(
            summary,
            row,
            latency,
            status,
            origin_bytes,
            w=w,
            cache_outcome=cache_outcome,
            ottlb=ottlb,
            elapsed=elapsed,
        )

    if status is not None:
        status_value = str(status if 100 <= status <= 599 else -1)
        status_acc = dimensions[(bucket, "status", status_value)]
        status_acc.requests += 1
        status_acc.w_requests += w
        if 500 <= status < 600:
            status_acc.origin_5xx += 1
            status_acc.w_origin_5xx += w

    if latency is not None:
        for dimension, value in _latency_dimensions(row, url=url, pop=pop):
            acc = dimensions[(bucket, dimension, value)]
            acc.requests += 1
            acc.w_requests += w
            _add_dimension_metrics(acc, latency, status, origin_bytes, w=w)

    origin_ip = _text(row.get("oip"))
    if origin_ip and status is not None:
        acc = dimensions[(bucket, "oip", origin_ip)]
        acc.requests += 1
        acc.w_requests += w
        _add_dimension_metrics(acc, latency, status, origin_bytes, w=w)


def _finalize_origin_projection(
    summaries: dict[datetime, _OriginAccumulator],
    dimensions: dict[tuple[datetime, str, str], _OriginAccumulator],
    *,
    emit_weighted: bool = False,
) -> OriginProjection:
    for bucket in summaries:
        dimensions[(bucket, "_capture", "")] = _OriginAccumulator()
    return OriginProjection(
        summary_rows=tuple(
            _origin_summary_row(bucket, acc, emit_weighted=emit_weighted) for bucket, acc in sorted(summaries.items())
        ),
        dimension_rows=tuple(
            _origin_dimension_row(
                bucket, dimension, value, acc, summaries[bucket].captured, emit_weighted=emit_weighted
            )
            for (bucket, dimension, value), acc in sorted(dimensions.items())
        ),
    )


def build_origin_projection_rows(
    rows: tuple[Mapping[str, Any], ...],
    *,
    emit_weighted: bool = False,
) -> OriginProjection:
    summaries: dict[datetime, _OriginAccumulator] = defaultdict(_OriginAccumulator)
    dimensions: dict[tuple[datetime, str, str], _OriginAccumulator] = defaultdict(_OriginAccumulator)
    for row in rows:
        bucket = _bucket(row.get("timestamp"))
        if bucket is None:
            continue
        _accumulate_origin_row(summaries, dimensions, row, bucket)
    return _finalize_origin_projection(summaries, dimensions, emit_weighted=emit_weighted)


def _add_latency_metrics(
    acc: _OriginAccumulator,
    row: Mapping[str, Any],
    latency: float,
    status: int | None,
    origin_bytes: int | None,
    *,
    w: float = 1.0,
    cache_outcome: Any = _UNSET,
    ottlb: Any = _UNSET,
    elapsed: Any = _UNSET,
) -> None:
    acc.requests += 1
    acc.w_requests += w
    acc.latencies.append(latency)
    acc.latency_weights.append(w)
    acc.w_latency_count += w
    outcome = classify_cache_state(_text(row.get("cache"))).outcome if cache_outcome is _UNSET else cache_outcome
    if outcome == "miss":
        acc.misses += 1
        acc.w_misses += w
    if outcome == "pass":
        acc.passes += 1
        acc.w_passes += w
    if status is not None and 500 <= status < 600:
        acc.origin_5xx += 1
        acc.w_origin_5xx += w
    if status is not None:
        acc.status_count += 1
        acc.w_status_count += w
    if origin_bytes is not None:
        acc.origin_bytes += origin_bytes
        acc.w_origin_bytes += float(origin_bytes) * w
        acc.byte_values.append(float(origin_bytes))
        acc.byte_weights.append(w)
        acc.w_origin_bytes_count += w
    ttlb = _finite_float(row.get("ottlb")) if ottlb is _UNSET else ottlb
    if ttlb is not None:
        acc.ttlb_values.append(ttlb)
        acc.ttlb_weights.append(w)
        acc.w_ttlb_count += w
        elapsed_val = _finite_float(row.get("elapsed")) if elapsed is _UNSET else elapsed
        if elapsed_val is not None:
            acc.overhead_values.append(elapsed_val - ttlb)
            acc.overhead_weights.append(w)
            acc.w_overhead_count += w


def _add_dimension_metrics(
    acc: _OriginAccumulator,
    latency: float | None,
    status: int | None,
    origin_bytes: int | None,
    *,
    w: float = 1.0,
) -> None:
    if latency is not None:
        acc.latencies.append(latency)
        acc.latency_weights.append(w)
        acc.w_latency_count += w
    if status is not None and 500 <= status < 600:
        acc.origin_5xx += 1
        acc.w_origin_5xx += w
    if origin_bytes is not None:
        acc.origin_bytes += origin_bytes
        acc.w_origin_bytes += float(origin_bytes) * w


def _origin_summary_row(
    bucket: datetime,
    acc: _OriginAccumulator,
    *,
    emit_weighted: bool = False,
) -> dict[str, Any]:
    lat_p50, lat_p75, lat_p95, lat_p99 = _percentiles(acc.latencies, (0.50, 0.75, 0.95, 0.99))
    ttlb_p50, ttlb_p95 = _percentiles(acc.ttlb_values, (0.50, 0.95))
    (overhead_p50,) = _percentiles(acc.overhead_values, (0.50,))
    (bytes_p50,) = _percentiles(acc.byte_values, (0.50,))
    latency_sk = _weighted_sketch(acc.latencies, acc.latency_weights)
    ttlb_sk = _weighted_sketch(acc.ttlb_values, acc.ttlb_weights)
    overhead_sk = _weighted_sketch(acc.overhead_values, acc.overhead_weights)
    bytes_sk = _weighted_sketch(acc.byte_values, acc.byte_weights)
    row: dict[str, Any] = {
        "bucket_start": bucket.isoformat(),
        "capture_v1": acc.captured,
        "requests": acc.requests,
        "misses": acc.misses,
        "passes": acc.passes,
        "origin_5xx": acc.origin_5xx,
        "status_count": acc.status_count,
        "origin_bytes": acc.origin_bytes,
        "latency_count": len(acc.latencies),
        "ttlb_count": len(acc.ttlb_values),
        "overhead_count": len(acc.overhead_values),
        "origin_bytes_count": len(acc.byte_values),
        "latency_p50_us": lat_p50,
        "latency_p75_us": lat_p75,
        "latency_p95_us": lat_p95,
        "latency_p99_us": lat_p99,
        "ttlb_p50_us": ttlb_p50,
        "ttlb_p95_us": ttlb_p95,
        "cdn_overhead_p50_us": overhead_p50,
        "origin_bytes_p50": bytes_p50,
        "latency_sk_v": latency_sk[0],
        "latency_sk_w": latency_sk[1],
        "ttlb_sk_v": ttlb_sk[0],
        "ttlb_sk_w": ttlb_sk[1],
        "overhead_sk_v": overhead_sk[0],
        "overhead_sk_w": overhead_sk[1],
        "origin_bytes_sk_v": bytes_sk[0],
        "origin_bytes_sk_w": bytes_sk[1],
        "semantic_version": ORIGIN_SEMANTIC_VERSION if emit_weighted else ORIGIN_UNWEIGHTED_SEMANTIC_VERSION,
    }
    if emit_weighted:
        row.update(
            {
                "w_requests": acc.w_requests,
                "w_misses": acc.w_misses,
                "w_passes": acc.w_passes,
                "w_origin_5xx": acc.w_origin_5xx,
                "w_status_count": acc.w_status_count,
                "w_origin_bytes": acc.w_origin_bytes,
                "w_latency_count": acc.w_latency_count,
                "w_ttlb_count": acc.w_ttlb_count,
                "w_overhead_count": acc.w_overhead_count,
                "w_origin_bytes_count": acc.w_origin_bytes_count,
                "latency_sk_wf": latency_sk[2],
                "ttlb_sk_wf": ttlb_sk[2],
                "overhead_sk_wf": overhead_sk[2],
                "origin_bytes_sk_wf": bytes_sk[2],
            }
        )
    return row


def _origin_dimension_row(
    bucket: datetime,
    dimension: str,
    value: str,
    acc: _OriginAccumulator,
    captured: int,
    *,
    emit_weighted: bool = False,
) -> dict[str, Any]:
    lat_p50, lat_p95, lat_p99 = _percentiles(acc.latencies, (0.50, 0.95, 0.99))
    latency_sk = _weighted_sketch(acc.latencies, acc.latency_weights)
    row: dict[str, Any] = {
        "bucket_start": bucket.isoformat(),
        "capture_v1": captured,
        "dimension": dimension,
        "value": value,
        "requests": acc.requests,
        "origin_5xx": acc.origin_5xx,
        "origin_bytes": acc.origin_bytes,
        "latency_count": len(acc.latencies),
        "latency_p50_us": lat_p50,
        "latency_p95_us": lat_p95,
        "latency_p99_us": lat_p99,
        "latency_sk_v": latency_sk[0],
        "latency_sk_w": latency_sk[1],
        "semantic_version": ORIGIN_SEMANTIC_VERSION if emit_weighted else ORIGIN_UNWEIGHTED_SEMANTIC_VERSION,
    }
    if emit_weighted:
        row.update(
            {
                "w_requests": acc.w_requests,
                "w_origin_5xx": acc.w_origin_5xx,
                "w_origin_bytes": acc.w_origin_bytes,
                "w_latency_count": acc.w_latency_count,
                "latency_sk_wf": latency_sk[2],
            }
        )
    return row


def _latency_dimensions(row: Mapping[str, Any], *, url: Any = _UNSET, pop: Any = _UNSET) -> tuple[tuple[str, str], ...]:
    values: list[tuple[str, str]] = []
    url_val = _text(row.get("url")) if url is _UNSET else url
    if url_val:
        values.append(("url", url_val))
    pop_val = _text(row.get("pop")) if pop is _UNSET else pop
    if pop_val:
        values.append(("pop", pop_val))
    edge = row.get("edge")
    if isinstance(edge, bool):
        values.append(("edge", "true" if edge else "false"))
    return tuple(values)


def _origin_latency_us(row: Mapping[str, Any]) -> float | None:
    ottfb = _finite_float(row.get("ottfb"))
    if ottfb is not None:
        return ottfb
    if classify_cache_state(_text(row.get("cache"))).origin == "none":
        return None
    ttfb = _finite_float(row.get("ttfb"))
    return ttfb * 1_000_000.0 if ttfb is not None else None


def _non_negative_integer(value: object) -> int | None:
    parsed = _integer(value)
    return parsed if parsed is not None and parsed >= 0 else None


aggregates = origin_aggregates
