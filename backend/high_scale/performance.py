"""High-scale performance projections and aggregate queries."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from backend.core.cache_state import Outcome
    from backend.high_scale.ingest_controller import HighScaleService

import contextvars
import hashlib
import heapq
import logging
import math
import os
from collections import defaultdict
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from dataclasses import field as _dc_field

from backend.core.cache_state import ch_base_state, ch_origin_is, ch_outcome_in, ch_ratio_predicates
from backend.core.cache_state import classify as classify_cache_state
from backend.core.catalog import VALID_NAME_RE
from backend.core.clickhouse.client import has_non_publication_subquery
from backend.core.clickhouse.constants import (
    _PARAM_NAME,
    REQUEST_FACTS_V2_TABLE,
    VALUE_SUMMARY_TABLE,
    performance_dimensions_read_table,
    request_aggregates_read_table,
    request_facts_read_table,
    value_rollup_read_enabled,
)
from backend.core.clickhouse.params import _parameter
from backend.core.request_telemetry import HighScaleSections
from backend.high_scale._common import (
    _FIELD_DIMENSIONS,
    _UNSUPPORTED,
    HIST_BOUNDS_SQL,
    clickhouse_string_literal,
    f64_key_to_val_expr,
    f64_order_key_expr,
    is_real_clickhouse_client,
    normalize_cache_bound,
    pk_range_or_expr,
    range_value,
    visible_publication_fence_sql,
)
from backend.high_scale._common import bucket as _bucket
from backend.high_scale._common import build_clickhouse_filters as _build_clickhouse_filters
from backend.high_scale._common import build_published_facts_where as _facts_where
from backend.high_scale._common import build_published_projection_where as _where
from backend.high_scale._common import finite_float as _finite_float
from backend.high_scale._common import percentiles as _percentiles
from backend.high_scale._common import text as _text
from backend.high_scale.origin import (
    _append_map_spans,
    _collapse_legacy_windows,
    _covers_full_window,
    _gated_col_expr,
    _gated_sk_wf_expr,
    _safe_float_expr,
    _sample_weight_expr,
    _sk_slot_expr,
    _sk_slot_keys_to_f64_keys_expr,
    _sk_slot_to_mid_expr,
    _utc_minute_bound,
    _valid_utc_range,
    _watermark_epoch,
    _weighted_map_quantiles_sql,
    _weighted_sketch,
)
from backend.high_scale.performance_hourly_rollup import (
    PERF_HOURLY_V1_DIRTY_TABLE,
    PERF_HOURLY_V1_MARKER_TABLE,
    PERF_HOURLY_V1_TABLE,
)
from backend.high_scale.sampling import canonical_sample_prob
from backend.high_scale.value_rollup import (
    _LN_600K,
    VALUE_SUMMARY_SEMANTIC_VERSION,
    ValueRollupResult,
    query_value_rollup_buckets,
    split_minute_window,
)
from backend.models.analytics import PerformanceAggregatesResponse, ValueSummaryResponse
from backend.repositories.utils.filters import iter_filter_specs, normalize_filter_key
from backend.repositories.utils.response_cache import (
    ResponseMemo,
    client_cache_token,
    coalesce,
    register_service_cache_invalidator,
    serialize_filters_for_key,
    service_digest_key,
)
from backend.repositories.utils.response_shaping import (
    PERF_TTL_BUCKETS,
    chart_interval_seconds,
    shape_perf_top_url_row,
    shape_perf_ttl_dist_rows,
    shape_performance_asn_rows,
    shape_waterfall_avg,
)
from backend.utils.bounded_cache import BoundedTTLCache, CacheRegistry
from backend.utils.date_utils import ceil_utc_hour, ensure_utc, floor_utc_hour, parse_iso_utc

logger = logging.getLogger(__name__)

DIMENSIONS_SEMANTIC_VERSION = 3
DIMENSIONS_UNWEIGHTED_SEMANTIC_VERSION = 2
_DIMENSIONS_MIN_SUPPORTED_VERSION = 2
SCATTER_SAMPLE_SIZE = 300
SCATTER_SEMANTIC_VERSION = 2
WATERFALL_SEMANTIC_VERSION = 4
WATERFALL_UNWEIGHTED_SEMANTIC_VERSION = 3
_WATERFALL_MIN_SUPPORTED_VERSION = 3
TTL_SEMANTIC_VERSION = 2
TTL_UNWEIGHTED_SEMANTIC_VERSION = 1
_TTL_MIN_SUPPORTED_VERSION = 1
_LEGACY_PRECHECK_TTL = 120.0
_perf_legacy_precheck_cache: BoundedTTLCache[str, tuple[tuple[datetime, datetime], ...]] = BoundedTTLCache(
    maxsize=512, ttl_seconds=_LEGACY_PRECHECK_TTL, name="high_scale.performance.legacy_dim_windows"
)
CacheRegistry.register("high_scale.performance.legacy_dim_windows", _perf_legacy_precheck_cache)
_MAX_PINNED_PERF_HOURLY_HOURS = 2500
_MAX_PINNED_PERF_MINUTE_SPANS = 64
_PERF_PLAN_MISS: object = object()
_perf_hourly_plan_cache: BoundedTTLCache[tuple[Any, ...], Any] = BoundedTTLCache(
    maxsize=256, ttl_seconds=30.0, name="high_scale.performance.hourly_plan"
)
CacheRegistry.register("high_scale.performance.hourly_plan", _perf_hourly_plan_cache)


@dataclass(frozen=True)
class _PerfHourlyPlan:
    clean_pairs: tuple[tuple[int, int], ...]
    minute_spans: tuple[tuple[int, int], ...]


def _invalidate_perf_legacy_precheck_cache(service_id: str) -> int:
    if not service_id:
        cleared = len(_perf_legacy_precheck_cache) + len(_perf_hourly_plan_cache)
        _perf_legacy_precheck_cache.clear()
        _perf_hourly_plan_cache.clear()
        return cleared
    cleared = 0
    prefix = f"{service_id}:"
    keys = [k for k in _perf_legacy_precheck_cache.keys() if k.startswith(prefix)]
    for k in keys:
        _perf_legacy_precheck_cache.pop(k, None)
        cleared += 1
    plan_keys = [k for k in _perf_hourly_plan_cache.keys() if k[0] == service_id]
    for pk in plan_keys:
        _perf_hourly_plan_cache.pop(pk, None)
        cleared += 1
    return cleared


register_service_cache_invalidator(_invalidate_perf_legacy_precheck_cache, on_ingest=False)


def _perf_hourly_pairs_cond_sql(clean_pairs: tuple[tuple[int, int], ...]) -> str:
    tuples_sql = ", ".join(f"({hour_ts}, {gen})" for hour_ts, gen in clean_pairs)
    return (
        "(bucket_start, generation) IN ("
        "SELECT toDateTime(tupleElement(_hp, 1), 'UTC'), toUInt64(tupleElement(_hp, 2)) "
        f"FROM (SELECT arrayJoin([{tuples_sql}]) AS _hp))"
    )


def _perf_hourly_bounds_sql(clean_pairs: tuple[tuple[int, int], ...]) -> str:
    min_ts = clean_pairs[0][0]
    max_ts = clean_pairs[-1][0] + 3600
    return f"bucket_start >= toDateTime({min_ts}, 'UTC') AND bucket_start < toDateTime({max_ts}, 'UTC')"


def _resolve_perf_hourly_plan(
    client: Any,
    service_id: str,
    start: datetime | None,
    end: datetime | None,
    gap_spans: tuple[tuple[datetime, datetime], ...] = (),
) -> _PerfHourlyPlan | None:
    """Snapshot clean sealed ``performance_hourly_dimensions_v1`` hours and complement minute spans.

    Fails closed to ``None`` (routing all reads to ``performance_minute_dimensions(_v2)``) when the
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
        performance_dimensions_read_table(),
        normalize_cache_bound(int_start),
        normalize_cache_bound(int_end),
        tuple(sorted(gapped_hours)),
    )
    cached = _perf_hourly_plan_cache.get(cache_key)
    if cached is not None:
        return cached if isinstance(cached, _PerfHourlyPlan) else None

    def _fetch() -> _PerfHourlyPlan | None:
        inner = _perf_hourly_plan_cache.get(cache_key)
        if inner is not None:
            return inner if isinstance(inner, _PerfHourlyPlan) else None
        sql = (
            "/* perf:hourly_plan */ "
            "SELECT toUInt64(toUnixTimestamp(m.bucket_start)) AS hour_ts, m.max_generation "
            "FROM ("
            "SELECT bucket_start, max(generation) AS max_generation, argMax(built_at, generation) AS built_at "
            f"FROM {PERF_HOURLY_V1_MARKER_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND bucket_start >= {h_start:DateTime64(3)} AND bucket_start < {h_end:DateTime64(3)} "
            "GROUP BY bucket_start"
            ") AS m "
            "LEFT JOIN ("
            "SELECT bucket_start, max(dirty_at) AS dirty_at "
            f"FROM {PERF_HOURLY_V1_DIRTY_TABLE} "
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
            _perf_hourly_plan_cache[cache_key] = _PERF_PLAN_MISS
            return None
        h_start_sec = int(h_start.timestamp())
        h_end_sec = int(h_end.timestamp())
        clean_by_hour: dict[int, int] = {}
        for row in rows or ():
            if not isinstance(row, Mapping):
                _perf_hourly_plan_cache[cache_key] = _PERF_PLAN_MISS
                return None
            try:
                raw_ts = row.get("hour_ts")
                raw_gen = row.get("max_generation")
                if raw_ts is None or raw_gen is None:
                    _perf_hourly_plan_cache[cache_key] = _PERF_PLAN_MISS
                    return None
                h_ts = int(raw_ts)
                gen = int(raw_gen)
            except (TypeError, ValueError):
                _perf_hourly_plan_cache[cache_key] = _PERF_PLAN_MISS
                return None
            if gen <= 0 or h_ts in gapped_hours:
                continue
            if h_ts < h_start_sec or h_ts >= h_end_sec or h_ts % 3600 != 0:
                _perf_hourly_plan_cache[cache_key] = _PERF_PLAN_MISS
                return None
            clean_by_hour[h_ts] = max(clean_by_hour.get(h_ts, 0), gen)
        if not clean_by_hour:
            _perf_hourly_plan_cache[cache_key] = _PERF_PLAN_MISS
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
        if len(clean_pairs) > _MAX_PINNED_PERF_HOURLY_HOURS or len(minute_spans) > _MAX_PINNED_PERF_MINUTE_SPANS:
            _perf_hourly_plan_cache[cache_key] = _PERF_PLAN_MISS
            return None
        plan = _PerfHourlyPlan(clean_pairs=clean_pairs, minute_spans=tuple(minute_spans))
        _perf_hourly_plan_cache[cache_key] = plan
        return plan

    fetched, _ = coalesce(f"hs_perf_hourly:{cache_key}", _fetch)
    return fetched if isinstance(fetched, _PerfHourlyPlan) else None


def _perf_dim_union_sql(
    plan: _PerfHourlyPlan,
    *,
    perf_table: str,
    hourly_select: str,
    minute_select: str,
    hourly_prewhere: str,
    minute_prewhere: str,
    minute_fence: str,
    extra_hourly_where: str = "",
    extra_minute_where: str = "",
) -> str:
    h_where = _perf_hourly_pairs_cond_sql(plan.clean_pairs)
    if extra_hourly_where:
        h_where = f"{h_where} AND {extra_hourly_where}"
    hourly_branch = f"SELECT {hourly_select} FROM {PERF_HOURLY_V1_TABLE} PREWHERE {hourly_prewhere} WHERE {h_where}"
    if not plan.minute_spans:
        return hourly_branch
    m_where = minute_fence
    if extra_minute_where:
        m_where = f"{m_where} AND {extra_minute_where}"
    minute_branch = f"SELECT {minute_select} FROM {perf_table} PREWHERE {minute_prewhere} WHERE {m_where}"
    return f"{hourly_branch} UNION ALL {minute_branch}"


@dataclass(frozen=True)
class PerformanceProjection:
    dimension_rows: tuple[dict[str, Any], ...]
    summary_rows: tuple[dict[str, Any], ...] = ()
    scatter_rows: tuple[dict[str, Any], ...] = ()


@dataclass
class _Accumulator:
    requests: int = 0
    w_requests: float = 0.0
    latencies: list[float] = _dc_field(default_factory=list)
    latency_weights: list[float] = _dc_field(default_factory=list)
    w_latency_count: float = 0.0
    w_latency_sum_ms: float = 0.0


@dataclass
class _WaterfallSums:
    count: int = 0
    w_count: float = 0.0
    first_byte_count: int = 0
    w_first_byte_count: float = 0.0
    last_byte_count: int = 0
    w_last_byte_count: float = 0.0
    edge_processing: float = 0.0
    w_edge_processing: float = 0.0
    origin_wait: float = 0.0
    w_origin_wait: float = 0.0
    origin_download: float = 0.0
    w_origin_download: float = 0.0
    client_download: float = 0.0
    w_client_download: float = 0.0
    ttl_lt_60s: int = 0
    w_ttl_lt_60s: float = 0.0
    ttl_1m_1h: int = 0
    w_ttl_1m_1h: float = 0.0
    ttl_1h_1d: int = 0
    w_ttl_1h_1d: float = 0.0
    ttl_gt_1d: int = 0
    w_ttl_gt_1d: float = 0.0


def _asn_text(value: Any) -> str:
    if isinstance(value, bool):
        return ""
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return _text(value)


_UNSET: Any = object()


def _accumulate_performance_row(
    dimensions: dict[tuple[datetime, str, str], _Accumulator],
    waterfalls: dict[datetime, _WaterfallSums],
    scatter_candidates: list[tuple[int, int, dict[str, Any]]],
    row: Mapping[str, Any],
    index: int,
    bucket: datetime,
    *,
    elapsed: Any = _UNSET,
    ttfb: Any = _UNSET,
    ottfb: Any = _UNSET,
    ottlb: Any = _UNSET,
    cache_text: Any = _UNSET,
    no_origin: Any = _UNSET,
    url: Any = _UNSET,
    asn_text: Any = _UNSET,
    ngwaf_bot: Any = _UNSET,
) -> None:
    w = 1.0 / canonical_sample_prob(row.get("sample_prob"))
    elapsed_val = _finite_float(row.get("elapsed")) if elapsed is _UNSET else elapsed
    _add_waterfall_and_scatter(
        row,
        index,
        bucket,
        elapsed_val,
        waterfalls,
        scatter_candidates,
        w=w,
        ttfb=ttfb,
        ottfb=ottfb,
        ottlb=ottlb,
        cache_text=cache_text,
        no_origin=no_origin,
    )
    ttl_val = _finite_float(row.get("ttl"))
    if ttl_val is not None:
        sums = waterfalls[bucket]
        if ttl_val < 60:
            sums.ttl_lt_60s += 1
            sums.w_ttl_lt_60s += w
        elif ttl_val < 3600:
            sums.ttl_1m_1h += 1
            sums.w_ttl_1m_1h += w
        elif ttl_val < 86400:
            sums.ttl_1h_1d += 1
            sums.w_ttl_1h_1d += w
        else:
            sums.ttl_gt_1d += 1
            sums.w_ttl_gt_1d += w
    url_val = _text(row.get("url")) if url is _UNSET else url
    if url_val:
        acc = dimensions[(bucket, "url", url_val)]
        acc.requests += 1
        acc.w_requests += w
        if elapsed_val is not None:
            acc.latencies.append(elapsed_val)
            acc.latency_weights.append(w)
            acc.w_latency_count += w
            acc.w_latency_sum_ms += elapsed_val * w
    asn_val = _asn_text(row.get("asn")) if asn_text is _UNSET else asn_text
    if asn_val:
        acc = dimensions[(bucket, "asn", asn_val)]
        acc.requests += 1
        acc.w_requests += w
        if elapsed_val is not None:
            acc.latencies.append(elapsed_val)
            acc.latency_weights.append(w)
            acc.w_latency_count += w
            acc.w_latency_sum_ms += elapsed_val * w
    bot_val = _text(row.get("_ngwaf_bot_name")) if ngwaf_bot is _UNSET else ngwaf_bot
    if bot_val:
        acc = dimensions[(bucket, "bot", bot_val)]
        acc.requests += 1
        acc.w_requests += w
        if elapsed_val is not None:
            acc.latencies.append(elapsed_val)
            acc.latency_weights.append(w)
            acc.w_latency_count += w
            acc.w_latency_sum_ms += elapsed_val * w


def _finalize_performance_projection(
    dimensions: dict[tuple[datetime, str, str], _Accumulator],
    waterfalls: dict[datetime, _WaterfallSums],
    scatter_candidates: list[tuple[int, int, dict[str, Any]]],
    *,
    emit_weighted: bool = False,
) -> PerformanceProjection:
    return PerformanceProjection(
        dimension_rows=tuple(
            _dimension_row(bucket, dimension, value, acc, emit_weighted=emit_weighted)
            for (bucket, dimension, value), acc in sorted(dimensions.items())
        ),
        summary_rows=tuple(
            _summary_row(bucket, sums, emit_weighted=emit_weighted)
            for bucket, sums in sorted(waterfalls.items())
            if sums.count > 0 or (sums.ttl_lt_60s + sums.ttl_1m_1h + sums.ttl_1h_1d + sums.ttl_gt_1d) > 0
        ),
        scatter_rows=tuple(
            row for _, _, row in heapq.nsmallest(SCATTER_SAMPLE_SIZE, scatter_candidates, key=lambda c: c[:2])
        ),
    )


def build_performance_projection_rows(
    rows: tuple[Mapping[str, Any], ...],
    *,
    emit_weighted: bool = False,
) -> PerformanceProjection:
    dimensions: dict[tuple[datetime, str, str], _Accumulator] = defaultdict(_Accumulator)
    waterfalls: dict[datetime, _WaterfallSums] = defaultdict(_WaterfallSums)
    scatter_candidates: list[tuple[int, int, dict[str, Any]]] = []
    for index, row in enumerate(rows):
        bucket = _bucket(row.get("timestamp"))
        if bucket is None:
            continue
        _accumulate_performance_row(dimensions, waterfalls, scatter_candidates, row, index, bucket)
    return _finalize_performance_projection(dimensions, waterfalls, scatter_candidates, emit_weighted=emit_weighted)


def _add_waterfall_and_scatter(
    row: Mapping[str, Any],
    index: int,
    bucket: datetime,
    elapsed_us: float | None,
    waterfalls: dict[datetime, _WaterfallSums],
    scatter_candidates: list[tuple[int, int, dict[str, Any]]],
    *,
    w: float = 1.0,
    ttfb: Any = _UNSET,
    ottfb: Any = _UNSET,
    ottlb: Any = _UNSET,
    cache_text: Any = _UNSET,
    no_origin: Any = _UNSET,
) -> None:
    """Build waterfall components and scatter points using their independent eligibility rules."""
    ttfb_s = _finite_float(row.get("ttfb")) if ttfb is _UNSET else ttfb
    if ttfb_s is None:
        return
    ttfb_ms = ttfb_s * 1000.0
    raw_ottfb = _finite_float(row.get("ottfb")) if ottfb is _UNSET else ottfb
    cache_val = _text(row.get("cache")) if cache_text is _UNSET else cache_text
    is_no_origin = classify_cache_state(cache_val).origin == "none" if no_origin is _UNSET else no_origin
    ottfb_ms = raw_ottfb / 1000.0 if raw_ottfb is not None and raw_ottfb >= 0 else (0.0 if is_no_origin else None)
    raw_ottlb = _finite_float(row.get("ottlb")) if ottlb is _UNSET else ottlb
    ottlb_ms = (
        0.0
        if is_no_origin and raw_ottfb is None
        else (raw_ottlb / 1000.0 if ottfb_ms is not None and raw_ottlb is not None and raw_ottlb >= 0 else None)
    )
    if elapsed_us is not None:
        elapsed_ms = elapsed_us / 1000.0
        sums = waterfalls[bucket]
        sums.count += 1
        sums.w_count += w
        if ottfb_ms is not None:
            edge_val = max(0.0, ttfb_ms - ottfb_ms)
            sums.first_byte_count += 1
            sums.w_first_byte_count += w
            sums.edge_processing += edge_val
            sums.w_edge_processing += edge_val * w
            sums.origin_wait += ottfb_ms
            sums.w_origin_wait += ottfb_ms * w
        if ottlb_ms is not None and ottfb_ms is not None:
            odl_val = max(0.0, ottlb_ms - ottfb_ms)
            cdl_val = max(0.0, elapsed_ms - max(ottlb_ms, ttfb_ms))
            sums.last_byte_count += 1
            sums.w_last_byte_count += w
            sums.origin_download += odl_val
            sums.w_origin_download += odl_val * w
            sums.client_download += cdl_val
            sums.w_client_download += cdl_val * w
    if raw_ottfb is None or raw_ottfb <= 0:
        return
    origin_ms = raw_ottfb / 1000.0
    edge_ms = ttfb_ms - origin_ms
    if edge_ms < 0:
        return
    sample_key = _sample_key(row, index)
    if len(scatter_candidates) >= SCATTER_SAMPLE_SIZE and sample_key > scatter_candidates[0][0]:
        return
    scatter_candidates.append(
        (
            sample_key,
            index,
            {
                "bucket_start": bucket.isoformat(),
                "sample_key": sample_key,
                "origin_ms": origin_ms,
                "edge_ms": edge_ms,
                "cache": cache_val,
                "semantic_version": SCATTER_SEMANTIC_VERSION,
            },
        )
    )
    if len(scatter_candidates) in (SCATTER_SAMPLE_SIZE, SCATTER_SAMPLE_SIZE * 2):
        scatter_candidates[:] = heapq.nsmallest(SCATTER_SAMPLE_SIZE, scatter_candidates, key=lambda c: c[:2])[::-1]


def _sample_key(row: Mapping[str, Any], index: int) -> int:
    identity = _text(row.get("event_id")) or f"{row.get('timestamp')}|{row.get('url')}|{index}"
    return int.from_bytes(hashlib.blake2b(identity.encode(), digest_size=8).digest(), "big")


def _summary_row(
    bucket: datetime,
    sums: _WaterfallSums,
    *,
    emit_weighted: bool = False,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "bucket_start": bucket.isoformat(),
        "component_count": sums.count,
        "first_byte_count": sums.first_byte_count,
        "last_byte_count": sums.last_byte_count,
        "semantic_version": WATERFALL_SEMANTIC_VERSION if emit_weighted else WATERFALL_UNWEIGHTED_SEMANTIC_VERSION,
        "edge_processing_sum_ms": sums.edge_processing,
        "origin_wait_sum_ms": sums.origin_wait,
        "origin_download_sum_ms": sums.origin_download,
        "client_download_sum_ms": sums.client_download,
        "ttl_lt_60s": sums.ttl_lt_60s,
        "ttl_1m_1h": sums.ttl_1m_1h,
        "ttl_1h_1d": sums.ttl_1h_1d,
        "ttl_gt_1d": sums.ttl_gt_1d,
        "ttl_semantic_version": TTL_SEMANTIC_VERSION if emit_weighted else TTL_UNWEIGHTED_SEMANTIC_VERSION,
    }
    if emit_weighted:
        row.update(
            {
                "w_component_count": sums.w_count,
                "w_first_byte_count": sums.w_first_byte_count,
                "w_last_byte_count": sums.w_last_byte_count,
                "w_edge_processing_sum_ms": sums.w_edge_processing,
                "w_origin_wait_sum_ms": sums.w_origin_wait,
                "w_origin_download_sum_ms": sums.w_origin_download,
                "w_client_download_sum_ms": sums.w_client_download,
                "w_ttl_lt_60s": sums.w_ttl_lt_60s,
                "w_ttl_1m_1h": sums.w_ttl_1m_1h,
                "w_ttl_1h_1d": sums.w_ttl_1h_1d,
                "w_ttl_gt_1d": sums.w_ttl_gt_1d,
            }
        )
    return row


def _dimension_row(
    bucket: datetime,
    dimension: str,
    value: str,
    acc: _Accumulator,
    *,
    emit_weighted: bool = False,
) -> dict[str, Any]:
    lat_p50, lat_p95, lat_p99 = _percentiles(acc.latencies, (0.50, 0.95, 0.99))
    latency_sk = _weighted_sketch(acc.latencies, acc.latency_weights)
    row: dict[str, Any] = {
        "bucket_start": bucket.isoformat(),
        "dimension": dimension,
        "value": value,
        "requests": acc.requests,
        "latency_count": len(acc.latencies),
        "latency_sum_ms": sum(acc.latencies) if acc.latencies else None,
        "latency_p50_ms": lat_p50,
        "latency_p95_ms": lat_p95,
        "latency_p99_ms": lat_p99,
        "latency_min_us": min(acc.latencies) if acc.latencies else None,
        "latency_max_us": max(acc.latencies) if acc.latencies else None,
        "latency_sk_v": latency_sk[0],
        "latency_sk_w": latency_sk[1],
        "semantic_version": DIMENSIONS_SEMANTIC_VERSION if emit_weighted else DIMENSIONS_UNWEIGHTED_SEMANTIC_VERSION,
    }
    if emit_weighted:
        row.update(
            {
                "w_requests": acc.w_requests,
                "w_latency_count": acc.w_latency_count,
                "w_latency_sum_ms": acc.w_latency_sum_ms if acc.latencies else None,
                "latency_sk_wf": latency_sk[2],
            }
        )
    return row


_HS_PERF_CACHE_TTL = float(os.getenv("HS_PERF_CACHE_TTL_SECONDS", "60"))
_perf_memo = ResponseMemo(ttl=_HS_PERF_CACHE_TTL, maxsize=128, prewarmer=False)
CacheRegistry.register("hs_performance_aggregates_memo", _perf_memo.cache)
_ALL_SECTIONS = frozenset({"top_urls", "top_asns", "ttl_dist", "waterfall", "scatter"})
_SORT_COLUMNS = {"avg": "avg_ms", "p50": "p50_ms", "p95": "p95_ms", "p99": "p99_ms"}
_MIN_URL_REQUESTS = 5
_MIN_ASN_REQUESTS = 10
_TOP_N = 20
_TTL_EDGES = PERF_TTL_BUCKETS
_TTL_BUCKET_CASES: tuple[tuple[int, str], ...] = (
    (60, "< 60s"),
    (3600, "1m - 1h"),
    (86400, "1h - 1d"),
)
_TTL_SUMMARY_BUCKETS: tuple[tuple[str, str], ...] = (
    ("ttl_lt_60s", "< 60s"),
    ("ttl_1m_1h", "1m - 1h"),
    ("ttl_1h_1d", "1h - 1d"),
    ("ttl_gt_1d", "> 1d"),
)


def _ttl_bucket_expr(column: str) -> str:
    arms = ", ".join(f"{column} < {limit}, '{label}'" for limit, label in _TTL_BUCKET_CASES)
    return f"multiIf({arms}, '> 1d')"


_CACHE = "custom_fields['cache']"
_ELAPSED_US = "toFloat64OrNull(custom_fields['elapsed'])"
_ELAPSED_MS = f"{_ELAPSED_US} / 1000.0"
_TTFB_MS = "toFloat64OrNull(custom_fields['ttfb']) * 1000.0"
_OTTFB_MS = "if(toFloat64OrNull(custom_fields['ottfb']) > 0, toFloat64OrNull(custom_fields['ottfb']) / 1000.0, 0.0)"
_OTTLB_MS = (
    "if(toFloat64OrNull(custom_fields['ottfb']) > 0 AND toFloat64OrNull(custom_fields['ottlb']) > 0, "
    "toFloat64OrNull(custom_fields['ottlb']) / 1000.0, 0.0)"
)


def _is_v2_table(table: str | None) -> bool:
    return (request_facts_read_table() if table is None else table) == REQUEST_FACTS_V2_TABLE


def _elapsed_us_expr(table: str | None = None) -> str:
    return "toFloat64(`_cf_elapsed`)" if _is_v2_table(table) else _ELAPSED_US


def _elapsed_ms_expr(table: str | None = None) -> str:
    return "toFloat64(`_cf_elapsed`) / 1000.0" if _is_v2_table(table) else _ELAPSED_MS


def _ttfb_ms_expr(table: str | None = None) -> str:
    return "`_cf_ttfb` * 1000.0" if _is_v2_table(table) else _TTFB_MS


def _ottfb_us_expr(table: str | None = None) -> str:
    return "toFloat64(`_cf_ottfb`)" if _is_v2_table(table) else "toFloat64OrNull(custom_fields['ottfb'])"


def _ottlb_us_expr(table: str | None = None) -> str:
    return "toFloat64(`_cf_ottlb`)" if _is_v2_table(table) else "toFloat64OrNull(custom_fields['ottlb'])"


def _ttl_float_expr(table: str | None = None) -> str:
    return "`_cf_ttl`" if _is_v2_table(table) else "toFloat64OrNull(custom_fields['ttl'])"


def _asn_key_expr(table: str | None = None) -> str:
    return "ifNull(toString(`_cf_asn`), '')" if _is_v2_table(table) else "custom_fields['asn']"


def _active_filters(req: Any) -> dict[str, Any]:
    """Filters that actually constrain rows; reject synthetic unsupported keys and invalid names."""
    active: dict[str, Any] = {}
    for field_name, config in (getattr(req, "filters", None) or {}).items():
        if field_name == "filter_mode":
            continue
        if isinstance(config, (list, tuple)) and not (
            config and all(isinstance(item, Mapping) or hasattr(item, "values") for item in config)
        ):
            has_values = bool(config)
        else:
            has_values = any(
                bool(spec.get("values") if isinstance(spec, Mapping) else getattr(spec, "values", None))
                for spec in iter_filter_specs(config)
            )
        if not has_values:
            continue
        norm_key = normalize_filter_key(str(field_name))
        if (
            not norm_key
            or norm_key in _UNSUPPORTED
            or (norm_key not in _FIELD_DIMENSIONS and not VALID_NAME_RE.fullmatch(norm_key))
        ):
            raise ValueError(f"unsupported Performance filter field for high-scale: {field_name}")
        active[field_name] = config
    return active


@dataclass(frozen=True)
class _MinuteEdges:
    where: str
    params: dict[str, Any]


def _performance_sources(
    service_id: str, start_time: str | None, end_time: str | None, filters: dict[str, Any]
) -> tuple[dict[str, Any] | None, _MinuteEdges | None]:
    """Select facts only, projections only, or projections plus disjoint clipped fact intervals."""
    if filters:
        return filters, None
    start, end = range_value(start_time), range_value(end_time)
    parts = []
    bounds = {}
    if start and (start.second or start.microsecond):
        bounds["edge_start"] = start
        start = start.replace(second=0, microsecond=0) + timedelta(minutes=1)
        bounds["start"] = start
        parts.append("(event_timestamp >= {edge_start:DateTime64(3)} AND event_timestamp < {start:DateTime64(3)})")
    if end and (end.second or end.microsecond):
        bounds["edge_end"] = end
        end = end.replace(second=0, microsecond=0)
        bounds["end"] = end
        parts.append("(event_timestamp >= {end:DateTime64(3)} AND event_timestamp < {edge_end:DateTime64(3)})")
    if not parts:
        return None, None
    if start and end and ensure_utc(start) >= ensure_utc(end):
        return filters, None
    where, params = _facts_where(service_id, None, None, {}, end_inclusive=False, table=request_facts_read_table())
    return None, _MinuteEdges(f"{where} AND ({' OR '.join(parts)})", {**params, **bounds})


def _effective_proj_bounds(
    start_time: str | None, end_time: str | None, edges: _MinuteEdges | None
) -> tuple[str | None, str | None]:
    if edges is None:
        return start_time, end_time
    eff_start = edges.params["start"].isoformat() if "start" in edges.params else start_time
    eff_end = edges.params["end"].isoformat() if "end" in edges.params else end_time
    return eff_start, eff_end


def _append_clipped_span(
    spans: list[tuple[datetime, datetime]],
    lo_val: object,
    hi_val: object,
    range_start: datetime | None,
    range_end: datetime | None,
) -> None:
    lo = _utc_minute_bound(lo_val)
    hi_bucket = _utc_minute_bound(hi_val)
    if lo is None or hi_bucket is None:
        return
    hi = hi_bucket + timedelta(minutes=1)
    if range_start is not None:
        lo = max(lo, range_start)
    if range_end is not None:
        hi = min(hi, range_end)
    if lo < hi:
        spans.append((lo, hi))


def _edge_time_predicates(edges: _MinuteEdges | None) -> list[str]:
    if edges is None:
        return []
    preds: list[str] = []
    if "edge_start" in edges.params:
        preds.append("(event_timestamp >= {edge_start:DateTime64(3)} AND event_timestamp < {start:DateTime64(3)})")
    if "edge_end" in edges.params:
        preds.append("(event_timestamp >= {end:DateTime64(3)} AND event_timestamp < {edge_end:DateTime64(3)})")
    return preds


def _hybrid_facts_where(
    service_id: str,
    epoch_pairs: list[tuple[int, int]],
    edges: _MinuteEdges | None,
    *,
    table: str | None = None,
) -> tuple[str, dict[str, Any]]:
    base_where, base_params = _facts_where(
        service_id, None, None, {}, end_inclusive=False, table=request_facts_read_table() if table is None else table
    )
    time_preds = [pk_range_or_expr(epoch_pairs, column="event_timestamp"), *_edge_time_predicates(edges)]
    time_sql = time_preds[0] if len(time_preds) == 1 else f"({' OR '.join(time_preds)})"
    params = {**base_params, **(edges.params if edges is not None else {})}
    return f"{base_where} AND {time_sql}", params


def _legacy_dim_windows_cached(
    service: HighScaleService,
    start_time: str,
    end_time: str,
    *,
    dimensions: Sequence[str],
    edges: _MinuteEdges | None = None,
    minute_spans: tuple[tuple[int, int], ...] | None = None,
    trace: HighScaleSections | None = None,
) -> dict[str, list[tuple[datetime, datetime]]]:
    """Return cached per-dimension ``[lo, hi)`` UTC spans with ``semantic_version < DIMENSIONS_SEMANTIC_VERSION``."""
    eff_start, eff_end = _effective_proj_bounds(start_time, end_time, edges)
    if _valid_utc_range(eff_start, eff_end) is None or not dimensions:
        return {d: [] for d in dimensions}
    if minute_spans == ():
        return {d: [] for d in dimensions}
    raw_start = range_value(eff_start)
    raw_end = range_value(eff_end)
    if raw_start is None or raw_end is None:
        return {d: [] for d in dimensions}
    range_start = ensure_utc(raw_start)
    range_end = ensure_utc(raw_end)
    hour_set: set[datetime] = set()
    if minute_spans is not None:
        clip_spans = [
            (datetime.fromtimestamp(lo_s, tz=UTC), datetime.fromtimestamp(hi_s, tz=UTC))
            for lo_s, hi_s in minute_spans
            if lo_s < hi_s
        ]
        for lo_dt, hi_dt in clip_spans:
            cur = lo_dt.replace(minute=0, second=0, microsecond=0)
            while cur < hi_dt:
                hour_set.add(cur)
                cur += timedelta(hours=1)
    else:
        clip_spans = [(range_start, range_end)]
        cur = range_start.replace(minute=0, second=0, microsecond=0)
        while cur < range_end:
            hour_set.add(cur)
            cur += timedelta(hours=1)
    hour_starts = sorted(hour_set)
    if not hour_starts:
        return {d: [] for d in dimensions}
    perf_table = performance_dimensions_read_table()
    wm_ep = _watermark_epoch(service)
    cid = client_cache_token(service.client)
    raw_by_dim: dict[str, list[tuple[datetime, datetime]]] = {d: [] for d in dimensions}
    missing_pairs: list[tuple[str, datetime, str]] = []
    for dim in dimensions:
        for hr in hour_starts:
            key = service_digest_key(
                service.service_id,
                {
                    "ep": "hs_perf_legacy_dim_hr",
                    "tbl": perf_table,
                    "dim": dim,
                    "cid": cid,
                    "wm_ep": wm_ep,
                    "hr": hr.isoformat(),
                },
            )
            cached = _perf_legacy_precheck_cache.get(key)
            if cached is not None:
                raw_by_dim[dim].extend(cached)
            else:
                missing_pairs.append((dim, hr, key))
    if missing_pairs:
        missing_dims = sorted({dim for dim, _, _ in missing_pairs})
        missing_hours = sorted({hr for _, hr, _ in missing_pairs})
        where, params = _where(service.service_id, "performance_dimensions", None, None)
        hr_windows = [(int(hr.timestamp()), int((hr + timedelta(hours=1)).timestamp())) for hr in missing_hours]
        where = f"{where} AND {pk_range_or_expr(hr_windows, column='bucket_start')}"
        if len(missing_dims) == 1:
            where = f"{where} AND dimension = {{dim_0:String}}"
            params["dim_0"] = missing_dims[0]
        else:
            placeholders = ", ".join(f"{{dim_{i}:String}}" for i in range(len(missing_dims)))
            where = f"{where} AND dimension IN ({placeholders})"
            params.update({f"dim_{i}": d for i, d in enumerate(missing_dims)})
        params["dimensions_semantic_version"] = _DIMENSIONS_MIN_SUPPORTED_VERSION
        sql = (
            "/* perf:legacy_precheck */ "
            "SELECT dimension, toStartOfHour(bucket_start) AS hr, min(bucket_start) AS lo, max(bucket_start) AS hi "
            f"FROM {perf_table} WHERE {where} "
            "AND semantic_version < {dimensions_semantic_version:UInt8} GROUP BY dimension, hr"
        )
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
        found: dict[tuple[str, datetime], list[tuple[datetime, datetime]]] = {}
        for row in rows:
            dim = str(row.get("dimension") or "")
            hr_raw = _utc_minute_bound(row.get("hr"))
            if hr_raw is None:
                continue
            hr_key = hr_raw.replace(minute=0, second=0, microsecond=0)
            spans = found.setdefault((dim, hr_key), [])
            _append_clipped_span(spans, row.get("lo"), row.get("hi"), hr_key, hr_key + timedelta(hours=1))
        for dim, hr, key in missing_pairs:
            collapsed = tuple(_collapse_legacy_windows(found.get((dim, hr), [])))
            _perf_legacy_precheck_cache.set(key, collapsed)
            raw_by_dim[dim].extend(collapsed)
    results: dict[str, list[tuple[datetime, datetime]]] = {}
    for dim in dimensions:
        clipped: list[tuple[datetime, datetime]] = []
        for lo, hi in _collapse_legacy_windows(raw_by_dim[dim]):
            for win_lo, win_hi in clip_spans:
                eff_lo = max(lo, win_lo, range_start)
                eff_hi = min(hi, win_hi, range_end)
                if eff_lo < eff_hi:
                    clipped.append((eff_lo, eff_hi))
        results[dim] = _collapse_legacy_windows(clipped)
    return results


def _legacy_dim_windows(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    *,
    dimensions: Sequence[str],
    edges: _MinuteEdges | None = None,
) -> list[tuple[datetime, datetime]]:
    if not dimensions:
        return []
    if len(dimensions) == 1:
        where, params = _where(
            service.service_id, "performance_dimensions", start_time, end_time, dimension=dimensions[0]
        )
    else:
        where, params = _where(service.service_id, "performance_dimensions", start_time, end_time)
        placeholders = ", ".join(f"{{dim_{i}:String}}" for i in range(len(dimensions)))
        where = f"{where} AND dimension IN ({placeholders})"
        params.update({f"dim_{i}": d for i, d in enumerate(dimensions)})
    if edges is not None:
        params.update(edges.params)
    params["dimensions_semantic_version"] = _DIMENSIONS_MIN_SUPPORTED_VERSION
    perf_table = performance_dimensions_read_table()
    rows = service.client.execute(
        "/* perf:legacy_windows */ "
        "SELECT toStartOfHour(bucket_start) AS hr, min(bucket_start) AS lo, max(bucket_start) AS hi "
        f"FROM {perf_table} WHERE {where} "
        "AND semantic_version < {dimensions_semantic_version:UInt8} GROUP BY hr ORDER BY hr",
        params,
    )
    range_start = ensure_utc(params["start"]) if "start" in params else None
    range_end = ensure_utc(params["end"]) if "end" in params else None
    spans: list[tuple[datetime, datetime]] = []
    for row in rows:
        _append_clipped_span(spans, row.get("lo"), row.get("hi"), range_start, range_end)
    return _collapse_legacy_windows(spans)


def _legacy_summary_spans_from_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    include_waterfall: bool,
    include_ttl: bool,
    range_start: datetime | None,
    range_end: datetime | None,
) -> tuple[list[tuple[datetime, datetime]], list[tuple[datetime, datetime]]] | None:
    """Extract collapsed legacy spans from inline ``perf:ttl_waterfall`` / ``ttl_dist`` / ``waterfall`` rows."""
    if not rows:
        return [], []
    sample = rows[0]
    wf_has_bounds = "wf_legacy_lo" in sample and "wf_legacy_hi" in sample
    wf_has_map = "wf_legacy_lo_map" in sample and "wf_legacy_hi_map" in sample
    ttl_has_bounds = "ttl_legacy_lo" in sample and "ttl_legacy_hi" in sample
    ttl_has_map = "ttl_legacy_lo_map" in sample and "ttl_legacy_hi_map" in sample
    if (include_waterfall and not (wf_has_bounds or wf_has_map)) or (
        include_ttl and not (ttl_has_bounds or ttl_has_map)
    ):
        return None
    wf_spans: list[tuple[datetime, datetime]] = []
    ttl_spans: list[tuple[datetime, datetime]] = []
    for row in rows:
        if include_waterfall and int(row.get("legacy_rows") or 0) > 0:
            if wf_has_map:
                _append_map_spans(
                    wf_spans, row.get("wf_legacy_lo_map"), row.get("wf_legacy_hi_map"), range_start, range_end
                )
            else:
                _append_clipped_span(wf_spans, row.get("wf_legacy_lo"), row.get("wf_legacy_hi"), range_start, range_end)
        if include_ttl and int(row.get("ttl_legacy_rows") or 0) > 0:
            if ttl_has_map:
                _append_map_spans(
                    ttl_spans, row.get("ttl_legacy_lo_map"), row.get("ttl_legacy_hi_map"), range_start, range_end
                )
            else:
                _append_clipped_span(
                    ttl_spans, row.get("ttl_legacy_lo"), row.get("ttl_legacy_hi"), range_start, range_end
                )
    return _collapse_legacy_windows(wf_spans), _collapse_legacy_windows(ttl_spans)


def _inline_legacy_summary_selects(
    *,
    include_waterfall: bool,
    include_ttl: bool,
    use_hours: bool,
) -> list[str]:
    selects: list[str] = []
    if include_waterfall:
        wf_cond = "semantic_version < {waterfall_semantic_version:UInt8}"
        selects.append(f"countIf({wf_cond}) AS legacy_rows")
        if use_hours:
            selects.append(
                f"minMapIf([toUnixTimestamp(toStartOfHour(bucket_start))], [toUnixTimestamp(bucket_start)], {wf_cond}) "
                "AS wf_legacy_lo_map"
            )
            selects.append(
                f"maxMapIf([toUnixTimestamp(toStartOfHour(bucket_start))], [toUnixTimestamp(bucket_start)], {wf_cond}) "
                "AS wf_legacy_hi_map"
            )
        else:
            selects.append(f"minIf(bucket_start, {wf_cond}) AS wf_legacy_lo")
            selects.append(f"maxIf(bucket_start, {wf_cond}) AS wf_legacy_hi")
    if include_ttl:
        ttl_cond = "ttl_semantic_version < {ttl_semantic_version:UInt8}"
        selects.append(f"countIf({ttl_cond}) AS ttl_legacy_rows")
        if use_hours:
            selects.append(
                f"minMapIf([toUnixTimestamp(toStartOfHour(bucket_start))], [toUnixTimestamp(bucket_start)], {ttl_cond}) "
                "AS ttl_legacy_lo_map"
            )
            selects.append(
                f"maxMapIf([toUnixTimestamp(toStartOfHour(bucket_start))], [toUnixTimestamp(bucket_start)], {ttl_cond}) "
                "AS ttl_legacy_hi_map"
            )
        else:
            selects.append(f"minIf(bucket_start, {ttl_cond}) AS ttl_legacy_lo")
            selects.append(f"maxIf(bucket_start, {ttl_cond}) AS ttl_legacy_hi")
    return selects


def _legacy_summary_windows(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    *,
    include_waterfall: bool,
    include_ttl: bool,
    edges: _MinuteEdges | None = None,
) -> tuple[list[tuple[datetime, datetime]], list[tuple[datetime, datetime]]]:
    if not include_waterfall and not include_ttl:
        return [], []
    where, params = _where(service.service_id, "performance_summary", start_time, end_time)
    if edges is not None:
        params.update(edges.params)
    conds: list[str] = []
    selects: list[str] = ["toStartOfHour(bucket_start) AS hr"]
    if include_waterfall:
        params["waterfall_semantic_version"] = _WATERFALL_MIN_SUPPORTED_VERSION
        wf_cond = "semantic_version < {waterfall_semantic_version:UInt8}"
        conds.append(wf_cond)
        selects.extend(
            [
                f"countIf({wf_cond}) AS wf_cnt",
                f"minIf(bucket_start, {wf_cond}) AS wf_lo",
                f"maxIf(bucket_start, {wf_cond}) AS wf_hi",
            ]
        )
    if include_ttl:
        params["ttl_semantic_version"] = _TTL_MIN_SUPPORTED_VERSION
        ttl_cond = "ttl_semantic_version < {ttl_semantic_version:UInt8}"
        conds.append(ttl_cond)
        selects.extend(
            [
                f"countIf({ttl_cond}) AS ttl_cnt",
                f"minIf(bucket_start, {ttl_cond}) AS ttl_lo",
                f"maxIf(bucket_start, {ttl_cond}) AS ttl_hi",
            ]
        )
    rows = service.client.execute(
        f"/* perf:legacy_windows */ SELECT {', '.join(selects)} "
        f"FROM performance_minute_summary WHERE {where} AND ({' OR '.join(conds)}) "
        "GROUP BY hr ORDER BY hr",
        params,
    )
    range_start = ensure_utc(params["start"]) if "start" in params else None
    range_end = ensure_utc(params["end"]) if "end" in params else None
    wf_spans: list[tuple[datetime, datetime]] = []
    ttl_spans: list[tuple[datetime, datetime]] = []
    for row in rows:
        if include_waterfall and int(row.get("wf_cnt") or 0) > 0:
            _append_clipped_span(wf_spans, row.get("wf_lo"), row.get("wf_hi"), range_start, range_end)
        if include_ttl and int(row.get("ttl_cnt") or 0) > 0:
            _append_clipped_span(ttl_spans, row.get("ttl_lo"), row.get("ttl_hi"), range_start, range_end)
    return _collapse_legacy_windows(wf_spans), _collapse_legacy_windows(ttl_spans)


def _hybrid_dim_percentile_rows(
    service: HighScaleService,
    *,
    marker: str,
    dimension: str,
    start_time: str | None,
    end_time: str | None,
    sort_column: str,
    min_requests: int,
    epoch_pairs: list[tuple[int, int]],
    edges: _MinuteEdges | None = None,
    hourly_plan: _PerfHourlyPlan | None = None,
) -> list[dict[str, Any]]:
    eff_plan = hourly_plan
    proj_where, proj_params = _where(
        service.service_id, "performance_dimensions", start_time, end_time, dimension=dimension
    )
    if edges is not None:
        proj_params.update(edges.params)
    proj_excl = pk_range_or_expr(epoch_pairs, column="bucket_start")
    table = request_facts_read_table()
    facts_where, facts_params = _hybrid_facts_where(service.service_id, epoch_pairs, edges, table=table)
    params = {**proj_params, **facts_params, "limit": _TOP_N}
    key = _asn_key_expr(table) if dimension == "asn" else "url"
    key_order = _key_tie_order_sql(dimension == "asn")
    p50_expr = _hist_nearest_rank_q_us_sql("0.5", "q_arr[1]")
    p95_expr = _hist_nearest_rank_q_us_sql("0.95", "q_arr[2]")
    p99_expr = _hist_nearest_rank_q_us_sql("0.99", "q_arr[3]")
    perf_table = performance_dimensions_read_table()
    minute_proj_cols = (
        "value, latency_count AS raw_lat_cnt, "
        f"{_gated_col_expr('latency_count', DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_cnt')}, "
        f"{_gated_col_expr('latency_sum_ms', DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_sum', is_float=True)}, "
        "latency_min_us, latency_max_us, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, latency_sk_v) AS latency_sk_k, "
        f"{_gated_sk_wf_expr('latency', DIMENSIONS_SEMANTIC_VERSION, alias='latency_sk_wf')}, "
        "toUInt64(sumArray(latency_sk_w)) AS raw_sk_w_sum"
    )
    if isinstance(eff_plan, _PerfHourlyPlan):
        hourly_proj_cols = (
            "value, raw_latency_count AS raw_lat_cnt, "
            "latency_count AS g_lat_cnt, latency_sum_ms AS g_lat_sum, "
            "latency_min_us, latency_max_us, "
            f"arrayMap(_v -> {f64_order_key_expr('_v')}, latency_sk_v) AS latency_sk_k, "
            "latency_sk_wf, raw_sk_w_sum"
        )
        minute_proj_arr_cols = (
            "value, latency_count AS raw_lat_cnt, "
            f"{_gated_col_expr('latency_count', DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_cnt')}, "
            f"{_gated_col_expr('latency_sum_ms', DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_sum', is_float=True)}, "
            "latency_min_us, latency_max_us, "
            f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, latency_sk_v) AS latency_sk_k, "
            f"{_gated_sk_wf_expr('latency', DIMENSIONS_SEMANTIC_VERSION, alias='latency_sk_wf')}, "
            "toUInt64(arraySum(latency_sk_w)) AS raw_sk_w_sum"
        )
        minute_pre = (
            f"service_id={{service_id:String}} AND {pk_range_or_expr(eff_plan.minute_spans, column='bucket_start')} "
            "AND dimension={dimension:String}"
            if eff_plan.minute_spans
            else ""
        )
        proj_leg = _perf_dim_union_sql(
            eff_plan,
            perf_table=perf_table,
            hourly_select=hourly_proj_cols,
            minute_select=minute_proj_arr_cols,
            hourly_prewhere=(
                f"service_id={{service_id:String}} AND {_perf_hourly_bounds_sql(eff_plan.clean_pairs)} "
                "AND dimension={dimension:String}"
            ),
            minute_prewhere=minute_pre,
            minute_fence=visible_publication_fence_sql("performance_dimensions"),
            extra_minute_where=f"NOT ({proj_excl})",
        )
    else:
        proj_leg = (
            f"SELECT {minute_proj_cols} "
            f"FROM {perf_table} WHERE {proj_where} AND NOT ({proj_excl}) "
            "GROUP BY value, raw_lat_cnt, g_lat_cnt, g_lat_sum, latency_min_us, latency_max_us, latency_sk_k, latency_sk_wf"
        )
    facts_leg = (
        "SELECT value, raw_cnt AS raw_lat_cnt, cnt AS g_lat_cnt, toNullable(sum_us) AS g_lat_sum, "
        "toNullable(min_us) AS latency_min_us, toNullable(max_us) AS latency_max_us, "
        f"{_sk_slot_keys_to_f64_keys_expr('lat_m.1')} AS latency_sk_k, lat_m.2 AS latency_sk_wf, raw_cnt AS raw_sk_w_sum "
        "FROM ("
        "  SELECT value, count() AS raw_cnt, sum(_sample_weight) AS cnt, sum(us * _sample_weight) AS sum_us, "
        "  min(us) AS min_us, max(us) AS max_us, "
        "  sumMap([mid_s], [_sample_weight]) AS lat_m "
        "  FROM ("
        f"    SELECT value, _sample_weight, us, {_sk_slot_expr('us')} AS mid_s "
        "    FROM ("
        f"      SELECT value, _sample_weight, raw_us, {_safe_float_expr('raw_us')} AS us "
        "      FROM ("
        f"        SELECT {key} AS value, {_sample_weight_expr(table)} AS _sample_weight, {_elapsed_us_expr(table)} AS raw_us "
        f"        FROM {table} WHERE {facts_where}"
        "      ) "
        "      WHERE value != '' AND raw_us IS NOT NULL AND isFinite(raw_us)"
        "    )"
        "  ) "
        "  GROUP BY value"
        ")"
    )
    return service.client.execute(
        f"/* perf:{marker} */ WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
        "SELECT value, req_count, "
        "round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p50_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p50_ms, "
        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p95_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p95_ms, "
        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p99_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p99_ms "
        "FROM ("
        "  SELECT value, raw_req_count, req_count, sum_us, min_us, max_us, raw_total_w, "
        "  arraySum(lat_m.2) AS total_w, "
        f"  {_weighted_map_quantiles_sql('lat_m', (0.5, 0.95, 0.99))} AS q_arr "
        "  FROM ("
        "    SELECT value, sum(raw_lat_cnt) AS raw_req_count, sum(g_lat_cnt) AS req_count, "
        "    sum(g_lat_sum) AS sum_us, min(latency_min_us) AS min_us, max(latency_max_us) AS max_us, "
        "    sum(raw_sk_w_sum) AS raw_total_w, sumMap(latency_sk_k, latency_sk_wf) AS lat_m "
        f"    FROM ({proj_leg} UNION ALL {facts_leg}) GROUP BY value "
        f"    HAVING req_count > {min_requests}"
        "  )"
        ") "
        f"ORDER BY {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {key_order} "
        "LIMIT {limit:UInt32}",
        params,
    )


_MAX_INLINE_ELIGIBLE_DIM_VALUES = 5000
_MAX_INLINE_ELIGIBLE_DIM_BYTES = 65_536


def _hybrid_facts_coarse_bounds_sql(q_val: float) -> tuple[str, str, str]:
    """Compute sound O(1)-memory IEEE-754 exponent+2-mantissa-bit quantile bounds for ``stage1_facts``."""
    q_lo = max(0.0, q_val - 1e-9)
    q_hi = min(1.0, q_val + 1e-9)
    bk_expr = (
        "if(us == 0.0, toInt64(0), "
        "if(us > 0.0, toInt64(bitShiftRight(reinterpretAsUInt64(us), 50)) + 1, "
        "-toInt64(bitShiftRight(reinterpretAsUInt64(-us), 50)) - 1))"
    )
    lo_from_k = (
        "multiIf(_k == 0, 0.0, "
        f"_k > 0, {_CENTROID_DN_BOUND} * reinterpretAsFloat64(bitShiftLeft(toUInt64(greatest(0, _k - 1)), 50)), "
        f"-{_CENTROID_UP_BOUND} * reinterpretAsFloat64(bitShiftLeft(toUInt64(greatest(0, -_k)), 50)))"
    )
    hi_from_k = (
        "multiIf(_k == 0, 0.0, "
        f"_k > 0, {_CENTROID_UP_BOUND} * reinterpretAsFloat64(bitShiftLeft(toUInt64(greatest(0, _k)), 50)), "
        f"-{_CENTROID_DN_BOUND} * reinterpretAsFloat64(bitShiftLeft(toUInt64(greatest(0, -_k - 1)), 50)))"
    )
    agg_expr = f", sumMap([{bk_expr}], [_sample_weight]) AS _bm"
    bounds_tuple = (
        ", arrayElement(arrayMap((_tot, _cs) -> "
        "if(length(_bm.1) > 0 AND _tot > 0.0, "
        "arrayElement(arrayMap((_ihi, _ilo) -> ("
        f"arrayElement(arrayMap(_k -> {hi_from_k}, [_bm.1[if(_ihi > 0, _ihi, length(_bm.1))]]), 1), "
        f"arrayElement(arrayMap(_k -> {lo_from_k}, [_bm.1[if(_ilo > 0, _ilo, 1)]]), 1)), "
        f"[arrayFirstIndex(_c -> _c >= {q_hi} * _tot, _cs)], "
        f"[arrayFirstIndex(_c -> _c >= {q_lo} * _tot, _cs)]), 1), "
        "(max_us, min_us)), "
        "[arraySum(_bm.2)], [arrayCumSum(_bm.2)]), 1) AS _q_bounds"
    )
    outer_cols = (
        ", toNullable(if(isFinite(tupleElement(_q_bounds, 1)), "
        "greatest(min_us, least(max_us, tupleElement(_q_bounds, 1))), max_us)) AS row_ub_us"
        ", toNullable(if(isFinite(tupleElement(_q_bounds, 2)), "
        "greatest(min_us, least(max_us, tupleElement(_q_bounds, 2))), min_us)) AS row_lb_us"
    )
    return agg_expr, bounds_tuple, outer_cols


def _top_dims_proj_bound_sqls(q_spec: tuple[str, float, int] | None) -> tuple[str, str, str, str, str, str, str]:
    """Return projection/hourly per-row quantile bound SQL fragments and aggregate clauses."""
    if q_spec is None:
        return "", "", "", "", "", "", ""
    q_col, _, q_pct = q_spec
    row_is_unweighted = (
        f"(semantic_version = {_DIMENSIONS_MIN_SUPPORTED_VERSION} "
        f"OR (semantic_version >= {DIMENSIONS_SEMANTIC_VERSION} AND w_latency_count = toFloat64(latency_count)))"
    )
    safe_n_minus_1 = "if(latency_count > 0, toInt64(latency_count) - 1, toInt64(0))"
    ub_floor_ok = (
        "latency_count >= 1"
        if q_pct == 50
        else (
            f"latency_count >= 1 AND (intDiv({safe_n_minus_1} * {q_pct}, 100) + 1) * 100 "
            f">= toInt64(latency_count) * {q_pct}"
        )
    )
    lb_ceil_ok = (
        f"latency_count >= 1 AND intDiv({safe_n_minus_1} * {q_pct} + 99, 100) * 100 < toInt64(latency_count) * {q_pct}"
    )
    q_valid = f"{q_col} IS NOT NULL AND isFinite(ifNull({q_col}, 0.0)) AND ifNull({q_col}, -1.0) >= 0.0"
    row_ub_proj = (
        f", if(latency_count > 0, if({row_is_unweighted} AND {ub_floor_ok} AND {q_valid}, "
        f"ifNull({q_col}, 0.0) * {_CENTROID_UP_BOUND}, latency_max_us), CAST(NULL, 'Nullable(Float64)')) "
        "AS row_ub_us"
    )
    row_lb_proj = (
        f", if(latency_count > 0, if({row_is_unweighted} AND {lb_ceil_ok} AND {q_valid}, "
        f"ifNull({q_col}, 0.0) * {_CENTROID_DN_BOUND}, latency_min_us), CAST(NULL, 'Nullable(Float64)')) "
        "AS row_lb_us"
    )
    row_ub_hourly = (
        f", if(latency_count > 0.0, if(p{q_pct}_ub_us IS NOT NULL AND isFinite(ifNull(p{q_pct}_ub_us, 0.0)), "
        f"p{q_pct}_ub_us, latency_max_us), CAST(NULL, 'Nullable(Float64)')) AS row_ub_us"
    )
    row_lb_hourly = (
        f", if(latency_count > 0.0, if(p{q_pct}_lb_us IS NOT NULL AND isFinite(ifNull(p{q_pct}_lb_us, 0.0)), "
        f"p{q_pct}_lb_us, latency_min_us), CAST(NULL, 'Nullable(Float64)')) AS row_lb_us"
    )
    bound_aggs = ", max(row_ub_us) AS max_row_ub_us, min(row_lb_us) AS min_row_lb_us"
    bound_cols = ", max_row_ub_us, min_row_lb_us"
    ranked_bound_cols = ", ranked.max_row_ub_us AS max_row_ub_us, ranked.min_row_lb_us AS min_row_lb_us"
    return row_ub_proj, row_lb_proj, row_ub_hourly, row_lb_hourly, bound_aggs, bound_cols, ranked_bound_cols


def _hybrid_dim_percentile_batch(
    service: HighScaleService,
    *,
    dimensions: list[str],
    start_time: str | None,
    end_time: str | None,
    sort_column: str,
    epoch_pairs: list[tuple[int, int]],
    edges: _MinuteEdges | None = None,
    hourly_plan: _PerfHourlyPlan | None = None,
) -> dict[str, list[dict[str, Any]]]:
    eff_plan = hourly_plan
    prewhere_clauses = ["service_id={service_id:String}"]
    proj_params: dict[str, Any] = {"service_id": service.service_id}
    start, end = range_value(start_time), range_value(end_time)
    if start is not None:
        prewhere_clauses.append("bucket_start >= {start:DateTime64(3)}")
        proj_params["start"] = start
    if end is not None:
        prewhere_clauses.append("bucket_start < {end:DateTime64(3)}")
        proj_params["end"] = end
    if edges is not None:
        proj_params.update(edges.params)
    placeholders = ", ".join(f"{{dim_{i}:String}}" for i in range(len(dimensions)))
    proj_params.update({f"dim_{i}": d for i, d in enumerate(dimensions)})
    prewhere_clauses.append(f"dimension IN ({placeholders})")
    proj_prewhere = " AND ".join(prewhere_clauses)
    proj_where = visible_publication_fence_sql("performance_dimensions")
    proj_excl = pk_range_or_expr(epoch_pairs, column="bucket_start")
    table = request_facts_read_table()
    facts_where, facts_params = _hybrid_facts_where(service.service_id, epoch_pairs, edges, table=table)
    stage1_params = {**proj_params, **facts_params}
    params = {**stage1_params, "limit": _TOP_N}
    asn_key = _asn_key_expr(table)
    key_projections = [("asn_key", asn_key) if d == "asn" else ("url_key", "url") for d in dimensions]
    gsets = [f"({key_alias})" for key_alias, _ in key_projections]
    dim_arms = ", ".join(
        f"grouping({key_alias}) = 0, '{d}'" for d, (key_alias, _) in zip(dimensions, key_projections, strict=True)
    )
    val_arms = ", ".join(f"grouping({key_alias}) = 0, {key_alias}" for key_alias, _ in key_projections)
    min_reqs_expr = f"if(dimension = 'asn', {_MIN_ASN_REQUESTS}, {_MIN_URL_REQUESTS})"
    tie_expr = "if(dimension = 'asn', toInt64OrNull(value), CAST(NULL, 'Nullable(Int64)')) ASC NULLS LAST, value ASC"
    p50_expr = _hist_nearest_rank_q_us_sql("0.5", "q_arr[1]")
    p95_expr = _hist_nearest_rank_q_us_sql("0.95", "q_arr[2]")
    p99_expr = _hist_nearest_rank_q_us_sql("0.99", "q_arr[3]")
    perf_table = performance_dimensions_read_table()
    q_spec = _SORT_QUANTILE_SPECS.get(sort_column)
    row_ub_proj, row_lb_proj, row_ub_hourly, row_lb_hourly, bound_aggs, _, _ = _top_dims_proj_bound_sqls(q_spec)
    sum_expr = _gated_col_expr("latency_sum_ms", DIMENSIONS_SEMANTIC_VERSION, is_float=True)
    missing_bounds_expr = (
        f"toUInt64(latency_count > 0 AND (latency_min_us IS NULL OR latency_max_us IS NULL OR ({sum_expr}) IS NULL "
        f"OR NOT isFinite(ifNull(latency_min_us, 0.0)) OR NOT isFinite(ifNull(latency_max_us, 0.0)) "
        f"OR NOT isFinite(ifNull({sum_expr}, 0.0)))) AS missing_bounds"
    )
    hourly_missing_bounds_expr = (
        "toUInt64(latency_count > 0.0 AND (latency_min_us IS NULL OR latency_max_us IS NULL "
        "OR latency_sum_ms IS NULL OR NOT isFinite(ifNull(latency_min_us, 0.0)) "
        "OR NOT isFinite(ifNull(latency_max_us, 0.0)) OR NOT isFinite(ifNull(latency_sum_ms, 0.0)))) "
        "AS missing_bounds"
    )
    stage1_min_basic_cols = (
        f"dimension, value, {_gated_col_expr('latency_count', DIMENSIONS_SEMANTIC_VERSION, alias='latency_count')}"
    )
    stage1_min_cols = (
        f"dimension, value, {_gated_col_expr('latency_count', DIMENSIONS_SEMANTIC_VERSION, alias='latency_count')}, "
        f"{sum_expr} AS g_lat_sum, "
        f"toUInt64(semantic_version < {DIMENSIONS_SEMANTIC_VERSION}) AS is_v2, "
        f"toUInt64(semantic_version >= {DIMENSIONS_SEMANTIC_VERSION} "
        "AND w_latency_count != toFloat64(latency_count)) AS is_weighted, "
        f"latency_min_us, latency_max_us, {missing_bounds_expr}{row_ub_proj}{row_lb_proj}"
    )
    stage1_hourly_cols = (
        "dimension, value, latency_count, latency_sum_ms AS g_lat_sum, "
        "toUInt64(0) AS is_v2, toUInt64(0) AS is_weighted, "
        f"latency_min_us, latency_max_us, {hourly_missing_bounds_expr}{row_ub_hourly}{row_lb_hourly}"
    )
    dim_in = f"dimension IN ({placeholders})"
    h_pre = (
        f"service_id={{service_id:String}} AND {_perf_hourly_bounds_sql(eff_plan.clean_pairs)} AND {dim_in}"
        if isinstance(eff_plan, _PerfHourlyPlan)
        else ""
    )
    m_pre = (
        f"service_id={{service_id:String}} AND {pk_range_or_expr(eff_plan.minute_spans, column='bucket_start')} "
        f"AND {dim_in}"
        if isinstance(eff_plan, _PerfHourlyPlan) and eff_plan.minute_spans
        else ""
    )
    if isinstance(eff_plan, _PerfHourlyPlan):
        stage1_proj = _perf_dim_union_sql(
            eff_plan,
            perf_table=perf_table,
            hourly_select=stage1_hourly_cols,
            minute_select=stage1_min_cols,
            hourly_prewhere=h_pre,
            minute_prewhere=m_pre,
            minute_fence=proj_where,
            extra_minute_where=f"NOT ({proj_excl})",
        )
    else:
        stage1_proj = f"SELECT {stage1_min_cols} FROM {perf_table} PREWHERE {proj_prewhere} WHERE {proj_where} AND NOT ({proj_excl})"
    facts_inner = (
        f"SELECT {', '.join(f'{expr} AS {alias}' for alias, expr in key_projections)}, "
        f"{_sample_weight_expr(table)} AS _sample_weight, {_elapsed_us_expr(table)} AS raw_us "
        f"FROM {table} WHERE {facts_where}"
    )
    if q_spec is not None:
        bm_agg, bm_tuple, bm_outer = _hybrid_facts_coarse_bounds_sql(q_spec[1])
        stage1_facts = (
            "SELECT out_dim AS dimension, out_val AS value, cnt AS latency_count, "
            "toNullable(sum_us) AS g_lat_sum, toUInt64(0) AS is_v2, toUInt64(0) AS is_weighted, "
            "toNullable(min_us) AS latency_min_us, toNullable(max_us) AS latency_max_us, "
            f"toUInt64(0) AS missing_bounds{bm_outer} "
            "FROM ("
            f"  SELECT out_dim, out_val, cnt, sum_us, min_us, max_us{bm_tuple} "
            "  FROM ("
            f"    SELECT multiIf({dim_arms}, '') AS out_dim, multiIf({val_arms}, '') AS out_val, "
            f"    sum(_sample_weight) AS cnt, sum(us * _sample_weight) AS sum_us, min(us) AS min_us, max(us) AS max_us{bm_agg} "
            "    FROM ("
            f"      SELECT {', '.join(k for k, _ in key_projections)}, _sample_weight, {_safe_float_expr('raw_us')} AS us "
            f"      FROM ({facts_inner}) "
            "      WHERE raw_us IS NOT NULL AND isFinite(raw_us)"
            "    ) "
            f"    GROUP BY GROUPING SETS ({', '.join(gsets)}) "
            "    HAVING out_dim != '' AND out_val != ''"
            "  )"
            ")"
        )
    else:
        stage1_facts = (
            "SELECT out_dim AS dimension, out_val AS value, cnt AS latency_count, "
            "toNullable(sum_us) AS g_lat_sum, toUInt64(0) AS is_v2, toUInt64(0) AS is_weighted, "
            "toNullable(min_us) AS latency_min_us, toNullable(max_us) AS latency_max_us, "
            "toUInt64(0) AS missing_bounds "
            "FROM ("
            f"  SELECT multiIf({dim_arms}, '') AS out_dim, multiIf({val_arms}, '') AS out_val, "
            "  sum(_sample_weight) AS cnt, sum(us * _sample_weight) AS sum_us, min(us) AS min_us, max(us) AS max_us "
            "  FROM ("
            f"    SELECT {', '.join(k for k, _ in key_projections)}, _sample_weight, {_safe_float_expr('raw_us')} AS us "
            f"    FROM ({facts_inner}) "
            "    WHERE raw_us IS NOT NULL AND isFinite(raw_us)"
            "  ) "
            f"  GROUP BY GROUPING SETS ({', '.join(gsets)}) "
            "  HAVING out_dim != '' AND out_val != ''"
            ")"
        )
    # Materialize eligible candidate bounds in Pass 1 so Pass 2 skips non-candidate sketch decoding and merging.
    cand_rows = service.client.execute(
        f"/* perf:top_dims_eligible */ SELECT dimension, value, "
        "sum(latency_count) AS req_count, sum(g_lat_sum) AS sum_us, "
        "min(latency_min_us) AS min_us, max(latency_max_us) AS max_us, "
        "sum(is_v2) AS v2_rows, sum(is_weighted) AS weighted_rows, "
        f"sum(missing_bounds) AS missing_bounds{bound_aggs} "
        f"FROM ({stage1_proj} UNION ALL {stage1_facts}) "
        f"GROUP BY dimension, value HAVING sum(latency_count) > {min_reqs_expr}",
        stage1_params,
    )
    kept_by_dim, pruned_thresholds, has_eligible = _select_top_dims_candidates(cand_rows, dimensions, sort_column)
    if not has_eligible:
        return {d: [] for d in dimensions}

    has_v2_rows = any("v2_rows" not in r or int(r.get("v2_rows") or 0) > 0 for r in cand_rows)
    has_weighted_rows = any("weighted_rows" not in r or int(r.get("weighted_rows") or 0) > 0 for r in cand_rows)
    s2_sk_wf_sql = (
        _gated_sk_wf_expr("latency", DIMENSIONS_SEMANTIC_VERSION, alias="latency_sk_wf")
        if has_v2_rows
        else "latency_sk_wf"
    )
    # Only skip reading latency_sk_w when every eligible row is unweighted v3; weighted rows still need raw counts.
    s2_raw_sk_w_sum_sql = (
        "toUInt64(arraySum(latency_sk_w)) AS raw_sk_w_sum"
        if has_v2_rows or has_weighted_rows
        else "toUInt64(arraySum(latency_sk_wf)) AS raw_sk_w_sum"
    )
    stage2_min_cols = (
        "dimension, value, latency_count AS raw_lat_cnt, "
        f"{_gated_col_expr('latency_count', DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_cnt')}, "
        f"{_gated_col_expr('latency_sum_ms', DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_sum', is_float=True)}, "
        "latency_min_us, latency_max_us, "
        f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, latency_sk_v) AS latency_sk_k, "
        f"{s2_sk_wf_sql}, "
        f"{s2_raw_sk_w_sum_sql}"
    )
    stage2_hourly_cols = (
        "dimension, value, raw_latency_count AS raw_lat_cnt, "
        "latency_count AS g_lat_cnt, latency_sum_ms AS g_lat_sum, "
        "latency_min_us, latency_max_us, "
        f"arrayMap(_v -> {f64_order_key_expr('_v')}, latency_sk_v) AS latency_sk_k, "
        "latency_sk_wf, raw_sk_w_sum"
    )

    request_fn = getattr(service.client, "_request", None)
    rewrite_fence_fn = getattr(service.client, "rewrite_publication_fence", None)
    can_use_array_params = callable(request_fn) and callable(rewrite_fence_fn)

    def _can_inline(cands: dict[str, list[str]]) -> bool:
        total_vals = 0
        total_bytes = 0
        for d in dimensions:
            for val in cands.get(d, ()):
                if "\x00" in val or "\n" in val or "\r" in val:
                    return False
                total_vals += 1
                total_bytes += len(clickhouse_string_literal(val)) + 2
        return total_vals <= _MAX_INLINE_ELIGIBLE_DIM_VALUES and total_bytes <= _MAX_INLINE_ELIGIBLE_DIM_BYTES

    def _run_stage2(
        target_dims: list[str], cand_filter: dict[str, list[str]] | None
    ) -> tuple[dict[str, list[dict[str, Any]]], bool]:
        if cand_filter is None:
            mode = "unpruned"
            cand_array_params: dict[str, str] = {}
        elif can_use_array_params:
            cand_array_params = {f"cands_{d}": _ch_string_array_param(vals) for d, vals in cand_filter.items() if vals}
            if cand_array_params and all(
                len(v.encode("utf-8")) <= _MAX_CAND_ARRAY_PARAM_BYTES for v in cand_array_params.values()
            ):
                mode = "array_params"
            elif _can_inline(cand_filter):
                mode = "inline"
                cand_array_params = {}
            else:
                mode = "eligible_cte"
                cand_array_params = {}
        elif _can_inline(cand_filter):
            mode = "inline"
            cand_array_params = {}
        else:
            mode = "eligible_cte"
            cand_array_params = {}

        active_dims = (
            [d for d in target_dims if cand_filter is not None and cand_filter.get(d)]
            if mode in ("array_params", "inline")
            else list(target_dims)
        )
        active_key_projections = [("asn_key", asn_key) if d == "asn" else ("url_key", "url") for d in active_dims]
        active_gsets = [f"({key_alias})" for key_alias, _ in active_key_projections]
        active_dim_arms = ", ".join(
            f"grouping({key_alias}) = 0, '{d}'"
            for d, (key_alias, _) in zip(active_dims, active_key_projections, strict=True)
        )
        active_val_arms = ", ".join(
            f"grouping({key_alias}) = 0, {key_alias}" for key_alias, _ in active_key_projections
        )
        active_facts_inner = (
            f"SELECT {', '.join(f'{expr} AS {alias}' for alias, expr in active_key_projections)}, "
            f"{_sample_weight_expr(table)} AS _sample_weight, {_elapsed_us_expr(table)} AS raw_us "
            f"FROM {table} WHERE {facts_where}"
        )
        target_dim_clause = (
            ""
            if active_dims == dimensions
            else f"dimension IN ({', '.join(f'{{dim_{dimensions.index(d)}:String}}' for d in active_dims)})"
        )
        if mode == "array_params" and cand_filter is not None:
            elig_clause = _cand_dim_value_clause(
                "dimension", "value", {d: cand_filter[d] for d in active_dims}, use_array_params=True
            )
            elig_checks = [
                f"{alias} IN {{cands_{d}:Array(String)}}"
                for d, (alias, _) in zip(active_dims, active_key_projections, strict=True)
            ]
            stage2_ctes_sql = f"WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
            s2_pre = f"{proj_prewhere} AND {elig_clause}"
            s2_h_pre = f"{h_pre} AND {elig_clause}" if h_pre else ""
            s2_m_pre = f"{m_pre} AND {elig_clause}" if m_pre else ""
            s2_extra_h = ""
            s2_extra_m = f"NOT ({proj_excl})"
        elif mode == "inline" and cand_filter is not None:
            elig_ctes = [
                f"[{', '.join(clickhouse_string_literal(v) for v in cand_filter[d])}] AS _elig_{d}" for d in active_dims
            ]
            proj_elig_terms = [f"(dimension = '{d}' AND value IN _elig_{d})" for d in active_dims]
            elig_clause = proj_elig_terms[0] if len(proj_elig_terms) == 1 else f"({' OR '.join(proj_elig_terms)})"
            elig_checks = [
                f"{alias} IN _elig_{d}" for d, (alias, _) in zip(active_dims, active_key_projections, strict=True)
            ]
            stage2_ctes_sql = f"WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds, {', '.join(elig_ctes)} "
            s2_pre = f"{proj_prewhere} AND {elig_clause}"
            s2_h_pre = f"{h_pre} AND {elig_clause}" if h_pre else ""
            s2_m_pre = f"{m_pre} AND {elig_clause}" if m_pre else ""
            s2_extra_h = ""
            s2_extra_m = f"NOT ({proj_excl})"
        elif mode == "eligible_cte":
            if isinstance(eff_plan, _PerfHourlyPlan):
                elig_proj_sql = _perf_dim_union_sql(
                    eff_plan,
                    perf_table=perf_table,
                    hourly_select="dimension, value, latency_count",
                    minute_select=stage1_min_basic_cols,
                    hourly_prewhere=h_pre,
                    minute_prewhere=m_pre,
                    minute_fence=proj_where,
                    extra_minute_where=f"NOT ({proj_excl})",
                )
            else:
                elig_proj_sql = (
                    f"SELECT {stage1_min_basic_cols} FROM {perf_table} "
                    f"PREWHERE {proj_prewhere} WHERE {proj_where} AND NOT ({proj_excl})"
                )
            elig_facts_sql = (
                "SELECT out_dim AS dimension, out_val AS value, cnt AS latency_count "
                "FROM ("
                f"  SELECT multiIf({dim_arms}, '') AS out_dim, multiIf({val_arms}, '') AS out_val, sum(_sample_weight) AS cnt "
                f"  FROM ({facts_inner}) "
                "  WHERE raw_us IS NOT NULL AND isFinite(raw_us) "
                f"  GROUP BY GROUPING SETS ({', '.join(gsets)}) "
                "  HAVING out_dim != '' AND out_val != ''"
                ")"
            )
            elig_clause = "(dimension, value) IN (SELECT dimension, value FROM eligible)"
            elig_checks = [
                f"{alias} IN (SELECT value FROM eligible WHERE dimension = '{d}')"
                for d, (alias, _) in zip(active_dims, active_key_projections, strict=True)
            ]
            stage2_ctes_sql = (
                f"WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds, eligible AS ("
                f"  SELECT dimension, value FROM ({elig_proj_sql} UNION ALL {elig_facts_sql}) "
                f"  GROUP BY dimension, value HAVING sum(latency_count) > {min_reqs_expr}"
                ") "
            )
            s2_pre = proj_prewhere
            s2_h_pre = h_pre
            s2_m_pre = m_pre
            s2_extra_h = elig_clause
            s2_extra_m = f"NOT ({proj_excl}) AND {elig_clause}"
        else:
            elig_checks = []
            stage2_ctes_sql = f"WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
            s2_pre = f"{proj_prewhere} AND {target_dim_clause}" if target_dim_clause else proj_prewhere
            s2_h_pre = f"{h_pre} AND {target_dim_clause}" if h_pre and target_dim_clause else h_pre
            s2_m_pre = f"{m_pre} AND {target_dim_clause}" if m_pre and target_dim_clause else m_pre
            s2_extra_h = ""
            s2_extra_m = f"NOT ({proj_excl})"

        if isinstance(eff_plan, _PerfHourlyPlan):
            stage2_proj = _perf_dim_union_sql(
                eff_plan,
                perf_table=perf_table,
                hourly_select=stage2_hourly_cols,
                minute_select=stage2_min_cols,
                hourly_prewhere=s2_h_pre,
                minute_prewhere=s2_m_pre,
                minute_fence=proj_where,
                extra_hourly_where=s2_extra_h,
                extra_minute_where=s2_extra_m,
            )
        else:
            extra_m = f" AND {s2_extra_m}" if s2_extra_m else ""
            stage2_proj = f"SELECT {stage2_min_cols} FROM {perf_table} PREWHERE {s2_pre} WHERE {proj_where}{extra_m}"

        if elig_checks:
            masked_keys = ", ".join(
                f"if({chk}, {alias}, '') AS {alias}"
                for chk, (_, (alias, _)) in zip(
                    elig_checks, zip(active_dims, active_key_projections, strict=True), strict=True
                )
            )
            facts_filter = f"raw_us IS NOT NULL AND isFinite(raw_us) AND ({' OR '.join(elig_checks)})"
        else:
            masked_keys = ", ".join(alias for alias, _ in active_key_projections)
            facts_filter = "raw_us IS NOT NULL AND isFinite(raw_us)"

        stage2_facts = (
            "SELECT out_dim AS dimension, out_val AS value, raw_cnt AS raw_lat_cnt, cnt AS g_lat_cnt, "
            "toNullable(sum_us) AS g_lat_sum, toNullable(min_us) AS latency_min_us, "
            "toNullable(max_us) AS latency_max_us, "
            f"{_sk_slot_keys_to_f64_keys_expr('lat_m.1')} AS latency_sk_k, lat_m.2 AS latency_sk_wf, "
            "raw_cnt AS raw_sk_w_sum "
            "FROM ("
            f"  SELECT multiIf({active_dim_arms}, '') AS out_dim, multiIf({active_val_arms}, '') AS out_val, "
            "  count() AS raw_cnt, sum(_sample_weight) AS cnt, sum(us * _sample_weight) AS sum_us, "
            "  min(us) AS min_us, max(us) AS max_us, "
            "  sumMap([mid_s], [_sample_weight]) AS lat_m "
            "  FROM ("
            f"    SELECT {', '.join(k for k, _ in active_key_projections)}, _sample_weight, us, {_sk_slot_expr('us')} AS mid_s "
            "    FROM ("
            f"      SELECT {masked_keys}, _sample_weight, raw_us, {_safe_float_expr('raw_us')} AS us "
            f"      FROM ({active_facts_inner}) "
            f"      WHERE {facts_filter}"
            "    )"
            "  ) "
            f"  GROUP BY GROUPING SETS ({', '.join(active_gsets)}) "
            "  HAVING out_dim != '' AND out_val != ''"
            ")"
        )
        having_sql = f" HAVING req_count > {min_reqs_expr}" if mode == "unpruned" else ""
        sql = (
            f"/* perf:top_dims_fallback */ {stage2_ctes_sql}"
            "SELECT dimension, value, req_count, "
            "round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
            f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p50_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p50_ms, "
            f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p95_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p95_ms, "
            f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p99_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p99_ms "
            "FROM ("
            "  SELECT dimension, value, raw_req_count, req_count, sum_us, min_us, max_us, raw_total_w, "
            "  arraySum(lat_m.2) AS total_w, "
            f"  {_weighted_map_quantiles_sql('lat_m', (0.5, 0.95, 0.99))} AS q_arr "
            "  FROM ("
            "    SELECT dimension, value, sum(raw_lat_cnt) AS raw_req_count, sum(g_lat_cnt) AS req_count, "
            "    sum(g_lat_sum) AS sum_us, min(latency_min_us) AS min_us, max(latency_max_us) AS max_us, "
            "    sum(raw_sk_w_sum) AS raw_total_w, sumMap(latency_sk_k, latency_sk_wf) AS lat_m "
            f"    FROM ({stage2_proj} UNION ALL {stage2_facts}) "
            f"    GROUP BY dimension, value{having_sql}"
            "  )"
            ") "
            f"ORDER BY dimension ASC, {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {tie_expr} "
            "LIMIT {limit:UInt32} BY dimension"
        )
        if mode == "array_params" and callable(request_fn) and callable(rewrite_fence_fn):
            rewritten_sql = rewrite_fence_fn(sql, params)
            form: dict[str, str] = {"query": rewritten_sql}
            for name, value in params.items():
                if not isinstance(name, str) or not _PARAM_NAME.fullmatch(name):
                    raise ValueError("invalid ClickHouse parameter name")
                form[f"param_{name}"] = _parameter(value)
            for name, encoded in cand_array_params.items():
                if not _PARAM_NAME.fullmatch(name):
                    raise ValueError("invalid ClickHouse parameter name")
                form[f"param_{name}"] = encoded
            rows_out = request_fn("execute", data=form, settings=None) or []
        else:
            rows_out = service.client.execute(sql, params)
        grouped_out: dict[str, list[dict[str, Any]]] = {d: [] for d in target_dims}
        for row in rows_out:
            dim = str(row.get("dimension") or "")
            if dim in grouped_out:
                grouped_out[dim].append(row)
        return grouped_out, mode in ("array_params", "inline")

    grouped, pruned_used = _run_stage2(dimensions, kept_by_dim)
    if pruned_used and pruned_thresholds:
        retry_dims = [
            d
            for d, threshold in pruned_thresholds.items()
            if sum(1 for r in grouped[d] if r.get(sort_column) is not None and float(r[sort_column]) >= threshold)
            < _TOP_N
        ]
        if retry_dims:
            full_grouped, _ = _run_stage2(retry_dims, None)
            for d in retry_dims:
                grouped[d] = full_grouped[d]
    return grouped


def _weighted(column: str, count_column: str = "latency_count") -> str:
    return f"sum({column} * {count_column}) / nullIf(sum(if({column} IS NOT NULL, {count_column}, 0.0)), 0.0)"


def _key_tie_order_sql(is_asn: bool) -> str:
    return "toInt64OrNull(value) ASC NULLS LAST, value ASC" if is_asn else "value ASC"


def _hist_nearest_rank_q_us_sql(q: str, mid_expr: str) -> str:
    """Nearest-rank quantile matching Cloud ``Histogram.quantile(q)`` with min/max clamping."""
    rank = f"greatest(toFloat64(0.0), least(toFloat64(total_w), toFloat64({q}) * toFloat64(total_w)))"
    return (
        f"multiIf("
        f"{rank} <= 1.0 AND min_us IS NOT NULL, min_us, "
        f"{rank} >= toFloat64(total_w) AND max_us IS NOT NULL, max_us, "
        f"{mid_expr} <= 0 AND min_us IS NOT NULL, min_us, "
        f"min_us IS NOT NULL AND max_us IS NOT NULL, greatest(min_us, least(max_us, {mid_expr})), "
        f"{mid_expr})"
    )


def _hist_nearest_rank_us_sql(q: str) -> str:
    """Nearest-rank quantile matching Cloud ``Histogram.quantile(q)`` with min/max clamping."""
    rank = f"greatest(toFloat64(0.0), least(toFloat64(total_w), toFloat64({q}) * toFloat64(total_w)))"
    return _hist_nearest_rank_q_us_sql(q, f"arrayFirst((p, c) -> c >= {rank}, sk_pairs, cum_w).1")


def _hist_slot_expr(us_expr: str) -> str:
    """Map rounded Int64 microseconds to a UInt16 log-grid slot (0 for non-positive values)."""
    raw_s = f"toInt32(floor(log(greatest(1.0, toFloat64({us_expr})) / 100.0) / log(600000.0) * 672.0))"
    s0 = f"greatest(0, least(671, {raw_s}))"
    s_in = (
        f"if({s0} + 1 < 672 AND {us_expr} >= _hist_bounds[{s0} + 2], {s0} + 1, "
        f"if({s0} > 0 AND {us_expr} < _hist_bounds[{s0} + 1], {s0} - 1, {s0}))"
    )
    s_out = f"if({us_expr} < 100, least(-1, {raw_s}), greatest(672, {raw_s}))"
    return (
        f"if({us_expr} <= 0, toUInt16(0), "
        f"toUInt16(if({us_expr} >= 100 AND {us_expr} < 60000000, {s_in}, {s_out}) + 1000))"
    )


def _hist_slot_mid_us_sql(slot_expr: str) -> str:
    """Map a UInt16 slot from ``_hist_slot_expr`` back to its 672-bucket log-grid centroid."""
    idx = f"greatest(1, least(672, toInt32({slot_expr}) - 999))"
    return (
        f"if({slot_expr} = 0, 0.0, "
        f"if({slot_expr} >= 1000 AND {slot_expr} < 1672, "
        f"sqrt(toFloat64(_hist_bounds[{idx}]) * toFloat64(_hist_bounds[{idx} + 1])), "
        f"100.0 * pow(600000.0, (toFloat64(toInt32({slot_expr}) - 1000) + 0.5) / 672.0)))"
    )


def _facts_histogram_percentile_rows(
    service: HighScaleService,
    *,
    marker: str,
    dimension: str,
    start_time: str | None,
    end_time: str | None,
    sort_column: str,
    min_requests: int,
) -> list[dict[str, Any]]:
    """Compute 672-bucket histogram quantiles from ``request_facts`` when legacy projection rows exist."""
    table = request_facts_read_table()
    where, params = _facts_where(service.service_id, start_time, end_time, {}, end_inclusive=False, table=table)
    params["limit"] = _TOP_N
    key_expr = _asn_key_expr(table) if dimension == "asn" else "url"
    key_order = _key_tie_order_sql(dimension == "asn")
    mid_expr = _hist_slot_mid_us_sql("slot")
    sql = (
        f"/* perf:{marker} */ WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
        "SELECT value, req_count, "
        "round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
        f"round({_hist_nearest_rank_us_sql('0.5')} / 1000.0, 2) AS p50_ms, "
        f"round({_hist_nearest_rank_us_sql('0.95')} / 1000.0, 2) AS p95_ms, "
        f"round({_hist_nearest_rank_us_sql('0.99')} / 1000.0, 2) AS p99_ms "
        "FROM ("
        "  SELECT *, arrayCumSum(x -> x.2, sk_pairs) AS cum_w, arraySum(x -> x.2, sk_pairs) AS total_w "
        "  FROM ("
        "    SELECT value, sum(cnt) AS req_count, sum(part_sum_us) AS sum_us, "
        "    min(part_min_us) AS min_us, max(part_max_us) AS max_us, "
        f"    arraySort(x -> x.1, groupArray(({mid_expr}, toUInt64(cnt)))) AS sk_pairs "
        "    FROM ("
        "      SELECT value, slot, count() AS cnt, "
        "      sum(toFloat64(us)) AS part_sum_us, min(toFloat64(us)) AS part_min_us, max(toFloat64(us)) AS part_max_us "
        "      FROM ("
        f"        SELECT value, us, {_hist_slot_expr('us')} AS slot "
        "        FROM ("
        "          SELECT value, toInt64(assumeNotNull(round(raw_elapsed))) AS us "
        "          FROM ("
        f"            SELECT {key_expr} AS value, {_elapsed_us_expr(table)} AS raw_elapsed "
        f"            FROM {table} WHERE {where}"
        "          ) "
        "          WHERE value != '' AND raw_elapsed IS NOT NULL AND isFinite(raw_elapsed) AND abs(raw_elapsed) < 9e18"
        "        )"
        "      ) "
        "      GROUP BY value, slot"
        "    ) "
        f"    GROUP BY value HAVING req_count > {min_requests}"
        "  )"
        ") "
        f"ORDER BY {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {key_order} "
        "LIMIT {limit:UInt32}"
    )
    return service.client.execute(sql, params)


def _facts_histogram_percentile_batch(
    service: HighScaleService,
    *,
    dimensions: list[str],
    start_time: str | None,
    end_time: str | None,
    sort_column: str,
) -> dict[str, list[dict[str, Any]]]:
    """Compute 672-bucket histogram quantiles for multiple dimensions in one ``request_facts`` scan."""
    table = request_facts_read_table()
    where, params = _facts_where(service.service_id, start_time, end_time, {}, end_inclusive=False, table=table)
    params["limit"] = _TOP_N
    asn_key = _asn_key_expr(table)
    key_projections = [("asn_key", asn_key) if d == "asn" else ("url_key", "url") for d in dimensions]
    gsets = [f"({key_alias}, slot)" for key_alias, _ in key_projections]
    dim_arms = ", ".join(
        f"grouping({key_alias}) = 0, '{d}'" for d, (key_alias, _) in zip(dimensions, key_projections, strict=True)
    )
    val_arms = ", ".join(f"grouping({key_alias}) = 0, {key_alias}" for key_alias, _ in key_projections)
    min_reqs_expr = f"if(out_dim = 'asn', {_MIN_ASN_REQUESTS}, {_MIN_URL_REQUESTS})"
    tie_expr = "if(out_dim = 'asn', toInt64OrNull(out_val), CAST(NULL, 'Nullable(Int64)')) ASC NULLS LAST, out_val ASC"
    mid_expr = _hist_slot_mid_us_sql("slot")
    sql = (
        f"/* perf:top_dims_fallback */ WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
        "SELECT out_dim AS dimension, out_val AS value, req_count, avg_ms, p50_ms, p95_ms, p99_ms "
        "FROM ("
        "  SELECT out_dim, out_val, req_count, avg_ms, p50_ms, p95_ms, p99_ms, "
        f"  row_number() OVER (PARTITION BY out_dim ORDER BY {sort_column} DESC NULLS LAST, "
        f"  avg_ms DESC NULLS LAST, req_count DESC, {tie_expr}) AS rn "
        "  FROM ("
        "    SELECT out_dim, out_val, req_count, "
        "    round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
        f"    round({_hist_nearest_rank_us_sql('0.5')} / 1000.0, 2) AS p50_ms, "
        f"    round({_hist_nearest_rank_us_sql('0.95')} / 1000.0, 2) AS p95_ms, "
        f"    round({_hist_nearest_rank_us_sql('0.99')} / 1000.0, 2) AS p99_ms "
        "    FROM ("
        "      SELECT *, arrayCumSum(x -> x.2, sk_pairs) AS cum_w, arraySum(x -> x.2, sk_pairs) AS total_w "
        "      FROM ("
        "        SELECT out_dim, out_val, sum(cnt) AS req_count, sum(part_sum_us) AS sum_us, "
        "        min(part_min_us) AS min_us, max(part_max_us) AS max_us, "
        f"        arraySort(x -> x.1, groupArray(({mid_expr}, toUInt64(cnt)))) AS sk_pairs "
        "        FROM ("
        f"          SELECT multiIf({dim_arms}, '') AS out_dim, multiIf({val_arms}, '') AS out_val, "
        "          slot, count() AS cnt, "
        "          sum(toFloat64(us)) AS part_sum_us, min(toFloat64(us)) AS part_min_us, max(toFloat64(us)) AS part_max_us "
        "          FROM ("
        f"            SELECT {', '.join(k for k, _ in key_projections)}, us, {_hist_slot_expr('us')} AS slot "
        "            FROM ("
        f"              SELECT {', '.join(k for k, _ in key_projections)}, toInt64(assumeNotNull(round(raw_elapsed))) AS us "
        "              FROM ("
        f"                SELECT {', '.join(f'{expr} AS {alias}' for alias, expr in key_projections)}, "
        f"                {_elapsed_us_expr(table)} AS raw_elapsed "
        f"                FROM {table} WHERE {where}"
        "              ) "
        "              WHERE raw_elapsed IS NOT NULL AND isFinite(raw_elapsed) AND abs(raw_elapsed) < 9e18"
        "            )"
        "          ) "
        f"          GROUP BY GROUPING SETS ({', '.join(gsets)}) "
        "          HAVING out_dim != '' AND out_val != ''"
        "        ) "
        f"        GROUP BY out_dim, out_val HAVING req_count > {min_reqs_expr}"
        "      )"
        "    )"
        "  )"
        ") "
        "WHERE rn <= {limit:UInt32} "
        f"ORDER BY dimension ASC, {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, "
        "if(dimension = 'asn', toInt64OrNull(value), CAST(NULL, 'Nullable(Int64)')) ASC NULLS LAST, value ASC"
    )
    rows = service.client.execute(sql, params)
    grouped: dict[str, list[dict[str, Any]]] = {d: [] for d in dimensions}
    for row in rows:
        dim = str(row.get("dimension") or "")
        if dim in grouped:
            grouped[dim].append(row)
    return grouped


def _inline_legacy_dim_spans(
    dim_rows_by_name: dict[str, list[dict[str, Any]]],
    legacy_dims: list[str],
    start_time: str | None,
    end_time: str | None,
    edges: _MinuteEdges | None,
) -> list[tuple[datetime, datetime]] | None:
    eff_start, eff_end = _effective_proj_bounds(start_time, end_time, edges)
    rs = range_value(eff_start) if eff_start is not None else None
    re = range_value(eff_end) if eff_end is not None else None
    range_start = ensure_utc(rs) if rs is not None else None
    range_end = ensure_utc(re) if re is not None else None
    spans: list[tuple[datetime, datetime]] = []
    for dim in legacy_dims:
        rows = dim_rows_by_name.get(dim) or []
        if not rows:
            continue
        sample = rows[0]
        if "legacy_lo_map" not in sample or "legacy_hi_map" not in sample:
            return None
        _append_map_spans(spans, sample.get("legacy_lo_map"), sample.get("legacy_hi_map"), range_start, range_end)
    return _collapse_legacy_windows(spans)


_MAX_PREWHERE_CANDIDATES = 2000
# Chunk Array(String) params well below ClickHouse 26.9's 128 KiB http_max_field_value_size.
_MAX_CAND_ARRAY_PARAM_BYTES = 65_536
_MAX_CAND_ARRAY_CHUNKS = 32
_CENTROID_UP_BOUND = 1.02
_CENTROID_DN_BOUND = 0.98
_SORT_QUANTILE_SPECS: dict[str, tuple[str, float, int]] = {
    "p50_ms": ("latency_p50_ms", 0.5, 50),
    "p95_ms": ("latency_p95_ms", 0.95, 95),
    "p99_ms": ("latency_p99_ms", 0.99, 99),
}


def _ch_string_literal(value: str) -> str:
    return (
        "'"
        + value.replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t")
        .replace("\0", "\\0")
        + "'"
    )


def _ch_string_array_param(values: Sequence[str]) -> str:
    return "[" + ",".join(_ch_string_literal(v) for v in values) + "]"


def _chunk_cand_array_params(
    cand_by_dim: dict[str, list[str]],
    *,
    max_bytes: int | None = None,
    max_chunks: int = _MAX_CAND_ARRAY_CHUNKS,
) -> tuple[dict[str, list[str]], dict[str, str]] | None:
    """Split candidate arrays across bounded ``Array(String)`` params, preserving ``cands_{d}`` when single-chunk."""
    limit_bytes = _MAX_CAND_ARRAY_PARAM_BYTES if max_bytes is None else max_bytes
    chunk_names_by_dim: dict[str, list[str]] = {}
    params_out: dict[str, str] = {}
    total_chunks = 0
    for dim, vals in cand_by_dim.items():
        if not vals:
            continue
        full_encoded = _ch_string_array_param(vals)
        if len(full_encoded.encode("utf-8")) <= limit_bytes:
            total_chunks += 1
            if total_chunks > max_chunks:
                return None
            name = f"cands_{dim}"
            chunk_names_by_dim[dim] = [name]
            params_out[name] = full_encoded
            continue
        names: list[str] = []
        chunk: list[str] = []
        chunk_bytes = 2
        for val in vals:
            item_encoded = _ch_string_literal(val)
            item_bytes = len(item_encoded.encode("utf-8"))
            if item_bytes + 2 > limit_bytes:
                return None
            added = item_bytes + (1 if chunk else 0)
            if chunk and chunk_bytes + added > limit_bytes:
                total_chunks += 1
                if total_chunks > max_chunks:
                    return None
                name = f"cands_{dim}_{len(names)}"
                names.append(name)
                params_out[name] = _ch_string_array_param(chunk)
                chunk = [val]
                chunk_bytes = 2 + item_bytes
            else:
                chunk.append(val)
                chunk_bytes += added
        if chunk:
            total_chunks += 1
            if total_chunks > max_chunks:
                return None
            name = f"cands_{dim}_{len(names)}"
            names.append(name)
            params_out[name] = _ch_string_array_param(chunk)
        chunk_names_by_dim[dim] = names
    return (chunk_names_by_dim, params_out) if params_out else None


def _cand_dim_value_clause(
    dim_col: str,
    val_col: str,
    cand_by_dim: dict[str, list[str]],
    *,
    use_array_params: bool = False,
    chunk_names_by_dim: dict[str, list[str]] | None = None,
) -> str:
    arms: list[str] = []
    for d, vals in cand_by_dim.items():
        if not vals:
            continue
        if use_array_params:
            names = chunk_names_by_dim.get(d) if chunk_names_by_dim is not None else [f"cands_{d}"]
            if not names:
                continue
            rhs = (
                f"{{{names[0]}:Array(String)}}"
                if len(names) == 1
                else f"arrayConcat({', '.join(f'{{{n}:Array(String)}}' for n in names)})"
            )
            arms.append(f"({dim_col} = '{d}' AND {val_col} IN {rhs})")
        else:
            arms.append(f"({dim_col} = '{d}' AND {val_col} IN ({', '.join(_ch_string_literal(v) for v in vals)}))")
    if not arms:
        return "0"
    return arms[0] if len(arms) == 1 else f"({' OR '.join(arms)})"


def _single_weighted_map_q_expr(q_val: float, map_col: str, tot_col: str, cs_col: str) -> str:
    k_to_v = f64_key_to_val_expr("_k")
    pick = f"arrayFirst((_p, _c) -> _c >= {q_val} * {tot_col}, {map_col}.1, {cs_col})"
    return f"if({tot_col} > 0, arrayElement(arrayMap(_k -> {k_to_v}, [{pick}]), 1), 0.0)"


def _select_top_dims_candidates(
    rows: list[dict[str, Any]],
    dimensions: list[str],
    sort_column: str,
) -> tuple[dict[str, list[str]], dict[str, float], bool]:
    """Return ``(kept_by_dim, pruned_thresholds, has_eligible)`` with 100% exact scalar pruning."""
    min_reqs = {d: (_MIN_ASN_REQUESTS if d == "asn" else _MIN_URL_REQUESTS) for d in dimensions}
    eligible_by_dim: dict[str, list[dict[str, Any]]] = {d: [] for d in dimensions}
    has_eligible = False
    for row in rows:
        dim = str(row.get("dimension") or "")
        if dim not in eligible_by_dim:
            continue
        req_count = float(row.get("req_count") or 0.0)
        if req_count > min_reqs[dim]:
            eligible_by_dim[dim].append(row)
            has_eligible = True
    if not has_eligible:
        return {d: [] for d in dimensions}, {}, False

    kept_by_dim: dict[str, list[str]] = {d: [] for d in dimensions}
    pruned_thresholds: dict[str, float] = {}
    q_spec = _SORT_QUANTILE_SPECS.get(sort_column)

    for dim in dimensions:
        rows_d = eligible_by_dim[dim]
        if len(rows_d) <= _TOP_N or (sort_column != "avg_ms" and q_spec is None):
            kept_by_dim[dim] = [str(r.get("value") or "") for r in rows_d]
            continue

        if sort_column == "avg_ms":
            bounded_avgs: list[float] = []
            scored: list[tuple[str, float | None]] = []
            for r in rows_d:
                val = str(r.get("value") or "")
                missing = int(r.get("missing_bounds") or 0)
                req_c = float(r.get("req_count") or 0.0)
                sum_us = r.get("sum_us")
                if missing > 0 or sum_us is None or req_c <= 0.0:
                    scored.append((val, None))
                    continue
                avg_raw = float(sum_us) / req_c / 1000.0
                if not math.isfinite(avg_raw):
                    scored.append((val, None))
                    continue
                bounded_avgs.append(avg_raw)
                scored.append((val, avg_raw))
            if len(bounded_avgs) < _TOP_N:
                kept_by_dim[dim] = [val for val, _ in scored]
                continue
            bounded_avgs.sort(reverse=True)
            cutoff = bounded_avgs[_TOP_N - 1] - 0.01
            kept = [val for val, avg_raw in scored if avg_raw is None or avg_raw >= cutoff]
            kept_by_dim[dim] = kept
            if len(kept) < len(rows_d):
                pruned_thresholds[dim] = cutoff
            continue

        if q_spec is None:
            kept_by_dim[dim] = [str(r.get("value") or "") for r in rows_d]
            continue
        _, q_val, _ = q_spec
        bounded_lbs: list[float] = []
        bounds_list: list[tuple[str, float | None]] = []
        for r in rows_d:
            val = str(r.get("value") or "")
            missing = int(r.get("missing_bounds") or 0)
            req_c = float(r.get("req_count") or 0.0)
            min_raw = r.get("min_us")
            max_raw = r.get("max_us")
            sum_raw = r.get("sum_us")
            if missing > 0 or min_raw is None or max_raw is None or sum_raw is None or req_c <= 0.0:
                bounds_list.append((val, None))
                continue
            min_us = float(min_raw)
            max_us = float(max_raw)
            sum_us = float(sum_raw)
            if not (math.isfinite(min_us) and math.isfinite(max_us) and math.isfinite(sum_us)):
                bounds_list.append((val, None))
                continue
            mu_us = sum_us / req_c
            ub_us = max_us
            row_ub_raw = r.get("max_row_ub_us")
            if row_ub_raw is not None:
                row_ub_us = float(row_ub_raw)
                if math.isfinite(row_ub_us):
                    ub_us = min(ub_us, row_ub_us)
            if min_us >= 0.0:
                ub_us = min(ub_us, (_CENTROID_UP_BOUND / (1.0 - q_val)) * mu_us)
            ub_us = max(min_us, ub_us)

            lb_us = min_us
            row_lb_raw = r.get("min_row_lb_us")
            if row_lb_raw is not None:
                row_lb_us = float(row_lb_raw)
                if math.isfinite(row_lb_us):
                    lb_us = max(lb_us, row_lb_us)
            if min_us >= 0.0 and q_val * req_c > 1.0:
                lb_us = max(lb_us, _CENTROID_DN_BOUND * (mu_us - (1.0 - q_val) * max_us) / q_val)
            lb_us = min(max_us, lb_us)

            lb_ms = math.floor(lb_us / 10.0) / 100.0
            ub_ms = math.ceil(ub_us / 10.0) / 100.0
            bounded_lbs.append(lb_ms)
            bounds_list.append((val, ub_ms))
        if len(bounded_lbs) < _TOP_N:
            kept_by_dim[dim] = [val for val, _ in bounds_list]
            continue
        bounded_lbs.sort(reverse=True)
        threshold_ms = bounded_lbs[_TOP_N - 1]
        kept = [val for val, ub_ms in bounds_list if ub_ms is None or ub_ms >= threshold_ms]
        kept_by_dim[dim] = kept
        if len(kept) < len(rows_d):
            pruned_thresholds[dim] = threshold_ms

    return kept_by_dim, pruned_thresholds, True


def _projection_percentile_batch(
    service: HighScaleService,
    *,
    dimensions: list[str],
    start_time: str | None,
    end_time: str | None,
    sort_column: str,
    edges: _MinuteEdges | None = None,
    include_legacy: bool = True,
    hourly_plan: _PerfHourlyPlan | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Compute top-N URL and ASN latency percentiles in one ``performance_minute_dimensions`` scan."""
    eff_plan = hourly_plan
    active_plan = eff_plan if isinstance(eff_plan, _PerfHourlyPlan) else None
    effective_include_legacy = include_legacy and not (active_plan is not None and not active_plan.minute_spans)
    prewhere_clauses = ["service_id={service_id:String}"]
    params: dict[str, Any] = {"service_id": service.service_id}
    start, end = range_value(start_time), range_value(end_time)
    if start is not None:
        prewhere_clauses.append("bucket_start >= {start:DateTime64(3)}")
        params["start"] = start
    if end is not None:
        prewhere_clauses.append("bucket_start < {end:DateTime64(3)}")
        params["end"] = end
    placeholders = ", ".join(f"{{dim_{i}:String}}" for i in range(len(dimensions)))
    params.update({f"dim_{i}": d for i, d in enumerate(dimensions)})
    prewhere_clauses.append(f"dimension IN ({placeholders})")
    proj_prewhere = " AND ".join(prewhere_clauses)
    proj_where = visible_publication_fence_sql("performance_dimensions")
    dim_in = f"dimension IN ({placeholders})"
    h_prewhere_base = (
        f"service_id={{service_id:String}} AND {_perf_hourly_bounds_sql(active_plan.clean_pairs)} AND {dim_in}"
        if active_plan is not None
        else ""
    )
    m_prewhere_base = (
        f"service_id={{service_id:String}} AND {pk_range_or_expr(active_plan.minute_spans, column='bucket_start')} "
        f"AND {dim_in}"
        if active_plan is not None and active_plan.minute_spans
        else proj_prewhere
    )
    params["limit"] = _TOP_N
    if effective_include_legacy:
        params["dimensions_semantic_version"] = _DIMENSIONS_MIN_SUPPORTED_VERSION
    if edges:
        params.update(edges.params)
    perf_table = performance_dimensions_read_table()
    min_reqs_expr = f"if(dimension = 'asn', {_MIN_ASN_REQUESTS}, {_MIN_URL_REQUESTS})"
    tie_expr = "if(dimension = 'asn', toInt64OrNull(value), CAST(NULL, 'Nullable(Int64)')) ASC NULLS LAST, value ASC"
    sum_expr = _gated_col_expr("latency_sum_ms", DIMENSIONS_SEMANTIC_VERSION, is_float=True)
    q_spec = _SORT_QUANTILE_SPECS.get(sort_column)
    row_ub_proj, row_lb_proj, row_ub_hourly, row_lb_hourly, bound_aggs, bound_cols, ranked_bound_cols = (
        _top_dims_proj_bound_sqls(q_spec)
    )
    if q_spec is not None:
        _, q_val, _ = q_spec
        edge_q_slot_expr = (
            f"arrayMap((_tot, _cs) -> arrayFirst((_p, _c) -> _c >= {q_val} * _tot, lat_m.1, _cs), "
            "[arraySum(lat_m.2)], [arrayCumSum(lat_m.2)])[1]"
        )
        edge_lat_m_agg = f", sumMap([{_sk_slot_expr('assumeNotNull(us)')}], [_sample_weight]) AS lat_m"
        edge_q_mid_select = f", {edge_q_slot_expr} AS edge_q_slot, arraySum(lat_m.2) AS edge_w"
        edge_q_mid_expr = _sk_slot_to_mid_expr("edge_q_slot")
        row_ub_edge = f", toNullable(greatest({edge_q_mid_expr}, min_us)) AS row_ub_us"
        row_lb_edge = (
            f", toNullable(if({q_val} * edge_w <= 1.0, least({edge_q_mid_expr}, min_us), "
            f"least({edge_q_mid_expr}, max_us))) AS row_lb_us"
        )
    else:
        edge_lat_m_agg = edge_q_mid_select = row_ub_edge = row_lb_edge = ""

    missing_bounds_expr = (
        f"toUInt64(latency_count > 0 AND (latency_min_us IS NULL OR latency_max_us IS NULL OR ({sum_expr}) IS NULL "
        f"OR NOT isFinite(ifNull(latency_min_us, 0.0)) OR NOT isFinite(ifNull(latency_max_us, 0.0)) "
        f"OR NOT isFinite(ifNull({sum_expr}, 0.0)))) AS missing_bounds"
    )
    hourly_missing_bounds_expr = (
        "toUInt64(latency_count > 0.0 AND (latency_min_us IS NULL OR latency_max_us IS NULL "
        "OR latency_sum_ms IS NULL OR NOT isFinite(ifNull(latency_min_us, 0.0)) "
        "OR NOT isFinite(ifNull(latency_max_us, 0.0)) OR NOT isFinite(ifNull(latency_sum_ms, 0.0)))) "
        "AS missing_bounds"
    )
    minute_q1_cols = (
        "dimension, value, "
        f"{_gated_col_expr('latency_count', DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_cnt')}, "
        f"{sum_expr} AS g_lat_sum, "
        f"toUInt64(semantic_version < {DIMENSIONS_SEMANTIC_VERSION}) AS is_v2, "
        f"toUInt64(semantic_version >= {DIMENSIONS_SEMANTIC_VERSION} "
        "AND w_latency_count != toFloat64(latency_count)) AS is_weighted, "
        f"latency_min_us, latency_max_us, {missing_bounds_expr}{row_ub_proj}{row_lb_proj}"
    )
    if active_plan is not None:
        hourly_q1_cols = (
            "dimension, value, latency_count AS g_lat_cnt, latency_sum_ms AS g_lat_sum, "
            "toUInt64(0) AS is_v2, toUInt64(0) AS is_weighted, "
            f"latency_min_us, latency_max_us, {hourly_missing_bounds_expr}{row_ub_hourly}{row_lb_hourly}"
        )
        stage_proj_q1 = _perf_dim_union_sql(
            active_plan,
            perf_table=perf_table,
            hourly_select=hourly_q1_cols,
            minute_select=minute_q1_cols,
            hourly_prewhere=h_prewhere_base,
            minute_prewhere=m_prewhere_base,
            minute_fence=proj_where,
        )
    else:
        stage_proj_q1 = f"SELECT {minute_q1_cols} FROM {perf_table} PREWHERE {proj_prewhere} WHERE {proj_where}"

    edge_key_projections: list[tuple[str, str]] = []
    edge_gsets: list[str] = []
    edge_dim_arms = edge_val_arms = edge_inner = ""
    if edges:
        table = request_facts_read_table()
        asn_key = _asn_key_expr(table)
        edge_key_projections = [("asn_key", asn_key) if d == "asn" else ("url_key", "url") for d in dimensions]
        edge_gsets = [f"({key_alias})" for key_alias, _ in edge_key_projections]
        edge_dim_arms = ", ".join(
            f"grouping({key_alias}) = 0, '{d}'"
            for d, (key_alias, _) in zip(dimensions, edge_key_projections, strict=True)
        )
        edge_val_arms = ", ".join(f"grouping({key_alias}) = 0, {key_alias}" for key_alias, _ in edge_key_projections)
        edge_inner = (
            f"SELECT {', '.join(f'{expr} AS {alias}' for alias, expr in edge_key_projections)}, "
            f"{_sample_weight_expr(table)} AS _sample_weight, {_elapsed_us_expr(table)} AS us "
            f"FROM {table} WHERE {edges.where}"
        )
        edge_leg_q1_inner = (
            f"  SELECT multiIf({edge_dim_arms}, '') AS out_dim, multiIf({edge_val_arms}, '') AS out_val, "
            "  sum(_sample_weight) AS cnt, sum(us * _sample_weight) AS sum_us, min(us) AS min_us, max(us) AS max_us"
            f"{edge_lat_m_agg} "
            f"  FROM ({edge_inner}) "
            "  WHERE us IS NOT NULL AND isFinite(us) "
            f"  GROUP BY GROUPING SETS ({', '.join(edge_gsets)}) "
            "  HAVING out_dim != '' AND out_val != ''"
        )
        edge_leg_q1_mid = (
            f"SELECT out_dim, out_val, cnt, sum_us, min_us, max_us{edge_q_mid_select} FROM ({edge_leg_q1_inner})"
            if edge_q_mid_select
            else edge_leg_q1_inner
        )
        edge_leg_q1 = (
            "SELECT out_dim AS dimension, out_val AS value, cnt AS g_lat_cnt, "
            "toNullable(sum_us) AS g_lat_sum, toUInt64(0) AS is_v2, toUInt64(0) AS is_weighted, "
            "toNullable(min_us) AS latency_min_us, "
            f"toNullable(max_us) AS latency_max_us, toUInt64(0) AS missing_bounds{row_ub_edge}{row_lb_edge} "
            f"FROM ({edge_leg_q1_mid})"
        )
        stage_q1_source = f"({stage_proj_q1} UNION ALL {edge_leg_q1})"
    else:
        stage_q1_source = f"({stage_proj_q1})"

    if effective_include_legacy:
        leg_cte = (
            "leg AS ("
            "  SELECT dimension, "
            "  count() AS legacy_rows, "
            "  minMap([toUnixTimestamp(toStartOfHour(bucket_start))], [toUnixTimestamp(bucket_start)]) AS legacy_lo_map, "
            "  maxMap([toUnixTimestamp(toStartOfHour(bucket_start))], [toUnixTimestamp(bucket_start)]) AS legacy_hi_map "
            f"  FROM {perf_table} "
            f"  PREWHERE {m_prewhere_base} "
            f"  WHERE {proj_where} AND semantic_version < {{dimensions_semantic_version:UInt8}} "
            "  GROUP BY dimension"
            "), "
        )
        q1_final = (
            "SELECT dimension, ranked.value AS value, ranked.req_count AS req_count, "
            "ranked.sum_us AS sum_us, ranked.min_us AS min_us, ranked.max_us AS max_us, "
            "ranked.v2_rows AS v2_rows, ranked.weighted_rows AS weighted_rows, "
            f"ranked.missing_bounds AS missing_bounds{ranked_bound_cols}, "
            "leg.legacy_rows AS legacy_rows, leg.legacy_lo_map AS legacy_lo_map, leg.legacy_hi_map AS legacy_hi_map "
            "FROM ranked FULL OUTER JOIN leg USING (dimension)"
        )
    else:
        leg_cte = ""
        q1_final = (
            "SELECT dimension, value, req_count, sum_us, min_us, max_us, v2_rows, weighted_rows, "
            f"missing_bounds{bound_cols} FROM ranked"
        )
    q2_final = "SELECT dimension, value, req_count, avg_ms, p50_ms, p95_ms, p99_ms FROM ranked "

    q1_bounds_cte = (
        f"CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds, " if (edges and q_spec is not None) else ""
    )
    q1_sql = (
        f"/* perf:top_dims_candidates */ WITH {q1_bounds_cte}{leg_cte}"
        "ranked AS ("
        "  SELECT dimension, value, "
        "  sum(g_lat_cnt) AS req_count, "
        "  sum(g_lat_sum) AS sum_us, "
        "  min(latency_min_us) AS min_us, "
        "  max(latency_max_us) AS max_us, "
        "  sum(is_v2) AS v2_rows, "
        "  sum(is_weighted) AS weighted_rows, "
        f"  sum(missing_bounds) AS missing_bounds{bound_aggs} "
        f"  FROM {stage_q1_source} GROUP BY dimension, value "
        f"  HAVING req_count > {min_reqs_expr}"
        ") "
        f"{q1_final}"
    )
    cand_rows = service.client.execute(q1_sql, params)
    legacy_by_dim: dict[str, dict[str, Any]] = {}
    if effective_include_legacy:
        for row in cand_rows:
            dim = str(row.get("dimension") or "")
            if dim in dimensions and dim not in legacy_by_dim and int(row.get("legacy_rows") or 0) > 0:
                legacy_by_dim[dim] = {
                    "legacy_rows": row.get("legacy_rows"),
                    "legacy_lo_map": row.get("legacy_lo_map"),
                    "legacy_hi_map": row.get("legacy_hi_map"),
                }
    kept_by_dim, pruned_thresholds, has_eligible = _select_top_dims_candidates(cand_rows, dimensions, sort_column)
    if not has_eligible:
        grouped_empty: dict[str, list[dict[str, Any]]] = {d: [] for d in dimensions}
        if effective_include_legacy:
            for dim in dimensions:
                leg_info = legacy_by_dim.get(dim)
                if leg_info is not None:
                    grouped_empty[dim].append(
                        {
                            "dimension": dim,
                            "value": "",
                            "req_count": 0,
                            "avg_ms": None,
                            "p50_ms": None,
                            "p95_ms": None,
                            "p99_ms": None,
                            **leg_info,
                        }
                    )
        return grouped_empty

    has_v2_rows = any("v2_rows" not in r or int(r.get("v2_rows") or 0) > 0 for r in cand_rows)
    has_weighted_rows = any("weighted_rows" not in r or int(r.get("weighted_rows") or 0) > 0 for r in cand_rows)
    s2_sk_wf_sql = (
        _gated_sk_wf_expr("latency", DIMENSIONS_SEMANTIC_VERSION, alias="latency_sk_wf")
        if has_v2_rows
        else "latency_sk_wf"
    )
    # Only skip reading latency_sk_w when every eligible row is unweighted v3; weighted rows still need raw counts.
    s2_raw_sk_w_sum_sql = (
        "toUInt64(arraySum(latency_sk_w)) AS raw_sk_w_sum"
        if has_v2_rows or has_weighted_rows
        else "toUInt64(arraySum(latency_sk_wf)) AS raw_sk_w_sum"
    )

    request_fn = getattr(service.client, "_request", None)
    rewrite_fence_fn = getattr(service.client, "rewrite_publication_fence", None)
    can_use_array_params = callable(request_fn) and callable(rewrite_fence_fn)
    cand_array_params: dict[str, str] = {}
    cand_chunk_names: dict[str, list[str]] | None = None
    if can_use_array_params:
        chunked = _chunk_cand_array_params(kept_by_dim)
        if chunked is not None:
            cand_chunk_names, cand_array_params = chunked
            active_cands: dict[str, list[str]] | None = kept_by_dim
        else:
            active_cands = None
    else:
        total_kept = sum(len(kept_by_dim[d]) for d in dimensions)
        active_cands = kept_by_dim if total_kept <= _MAX_PREWHERE_CANDIDATES else None
    bounds_cte = f"CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds, " if edges else ""
    q_cols = (("p50_ms", 0.5), ("p95_ms", 0.95), ("p99_ms", 0.99))

    def _run_stage2(
        target_dims: list[str], cand_filter: dict[str, list[str]] | None
    ) -> dict[str, list[dict[str, Any]]]:
        use_arr = cand_filter is not None and can_use_array_params and cand_chunk_names is not None
        cand_sql = (
            _cand_dim_value_clause(
                "dimension",
                "value",
                cand_filter,
                use_array_params=use_arr,
                chunk_names_by_dim=cand_chunk_names if use_arr else None,
            )
            if cand_filter is not None
            else ""
        )
        s2_prewhere = f"{proj_prewhere} AND {cand_sql}" if cand_sql else proj_prewhere
        s2_minute_cols = (
            "dimension, value, latency_count AS raw_lat_cnt, "
            f"{_gated_col_expr('latency_count', DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_cnt')}, "
            f"{_gated_col_expr('latency_sum_ms', DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_sum', is_float=True)}, "
            "latency_min_us, latency_max_us, "
            f"arrayMap(_v -> {f64_order_key_expr('toFloat64(_v)')}, latency_sk_v) AS latency_sk_k, "
            f"{s2_sk_wf_sql}, "
            f"{s2_raw_sk_w_sum_sql}"
        )
        if active_plan is not None:
            s2_h_pre = f"{h_prewhere_base} AND {cand_sql}" if cand_sql else h_prewhere_base
            s2_m_pre = f"{m_prewhere_base} AND {cand_sql}" if cand_sql else m_prewhere_base
            s2_hourly_cols = (
                "dimension, value, raw_latency_count AS raw_lat_cnt, "
                "latency_count AS g_lat_cnt, latency_sum_ms AS g_lat_sum, "
                "latency_min_us, latency_max_us, "
                f"arrayMap(_v -> {f64_order_key_expr('_v')}, latency_sk_v) AS latency_sk_k, "
                "latency_sk_wf, raw_sk_w_sum"
            )
            stage_proj = _perf_dim_union_sql(
                active_plan,
                perf_table=perf_table,
                hourly_select=s2_hourly_cols,
                minute_select=s2_minute_cols,
                hourly_prewhere=s2_h_pre,
                minute_prewhere=s2_m_pre,
                minute_fence=proj_where,
            )
        else:
            stage_proj = f"SELECT {s2_minute_cols} FROM {perf_table} PREWHERE {s2_prewhere} WHERE {proj_where}"
        if edges:
            edge_having = "out_dim != '' AND out_val != ''"
            if cand_filter is not None:
                edge_having = (
                    f"{edge_having} AND "
                    f"{_cand_dim_value_clause('out_dim', 'out_val', cand_filter, use_array_params=use_arr, chunk_names_by_dim=cand_chunk_names if use_arr else None)}"
                )
            edge_leg = (
                "SELECT out_dim AS dimension, out_val AS value, raw_cnt AS raw_lat_cnt, "
                "cnt AS g_lat_cnt, toNullable(sum_us) AS g_lat_sum, toNullable(min_us) AS latency_min_us, "
                "toNullable(max_us) AS latency_max_us, "
                f"{_sk_slot_keys_to_f64_keys_expr('lat_m.1')} AS latency_sk_k, lat_m.2 AS latency_sk_wf, "
                "raw_cnt AS raw_sk_w_sum "
                "FROM ("
                f"  SELECT multiIf({edge_dim_arms}, '') AS out_dim, multiIf({edge_val_arms}, '') AS out_val, "
                "  count() AS raw_cnt, sum(_sample_weight) AS cnt, sum(us * _sample_weight) AS sum_us, "
                "  min(us) AS min_us, max(us) AS max_us, "
                f"  sumMap([{_sk_slot_expr('assumeNotNull(us)')}], [_sample_weight]) AS lat_m "
                f"  FROM ({edge_inner}) "
                "  WHERE us IS NOT NULL AND isFinite(us) "
                f"  GROUP BY GROUPING SETS ({', '.join(edge_gsets)}) "
                f"  HAVING {edge_having}"
                ")"
            )
            stage_source = f"({stage_proj} UNION ALL {edge_leg})"
        else:
            stage_source = f"({stage_proj})"
        with_prefix = f"WITH {bounds_cte}" if bounds_cte else "WITH "
        agg_sql = (
            "SELECT dimension, value, "
            "sum(raw_lat_cnt) AS raw_req_count, "
            "sum(g_lat_cnt) AS req_count, "
            "sum(g_lat_sum) AS sum_us, "
            "min(latency_min_us) AS min_us, "
            "max(latency_max_us) AS max_us, "
            "sum(raw_sk_w_sum) AS raw_total_w, "
            "sumMap(latency_sk_k, latency_sk_wf) AS lat_m "
            f"FROM {stage_source} GROUP BY dimension, value "
            f"HAVING req_count > {min_reqs_expr}"
        )
        if q_spec is not None:
            _, sort_q_val, _ = q_spec
            sort_mid = _single_weighted_map_q_expr(sort_q_val, "lat_m", "total_w", "cum_w")
            sort_q_expr = (
                f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, "
                f"{_hist_nearest_rank_q_us_sql(str(sort_q_val), sort_mid)}, "
                "CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2)"
            )
            outer_q_exprs = ", ".join(
                (
                    f"{sort_column}"
                    if name == sort_column
                    else (
                        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, "
                        f"{_hist_nearest_rank_q_us_sql(str(qv), _single_weighted_map_q_expr(qv, 'lat_m', 'total_w', 'cum_w'))}, "
                        f"CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS {name}"
                    )
                )
                for name, qv in q_cols
            )
            ranked_body = (
                f"SELECT dimension, value, req_count, avg_ms, {outer_q_exprs} "
                "FROM ("
                "  SELECT dimension, value, raw_req_count, req_count, avg_ms, min_us, max_us, raw_total_w, "
                f"  total_w, cum_w, lat_m, {sort_q_expr} AS {sort_column} "
                "  FROM ("
                "    SELECT dimension, value, raw_req_count, req_count, "
                "    round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
                "    min_us, max_us, raw_total_w, lat_m, "
                "    arraySum(lat_m.2) AS total_w, arrayCumSum(lat_m.2) AS cum_w "
                f"    FROM ({agg_sql})"
                "  ) "
                f"  ORDER BY dimension ASC, {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {tie_expr} "
                "  LIMIT {limit:UInt32} BY dimension"
                ")"
            )
        else:
            outer_q_exprs = ", ".join(
                f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, "
                f"{_hist_nearest_rank_q_us_sql(str(qv), _single_weighted_map_q_expr(qv, 'lat_m', 'total_w', 'cum_w'))}, "
                f"CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS {name}"
                for name, qv in q_cols
            )
            ranked_body = (
                f"SELECT dimension, value, req_count, avg_ms, {outer_q_exprs} "
                "FROM ("
                "  SELECT dimension, value, raw_req_count, req_count, avg_ms, min_us, max_us, raw_total_w, "
                "  total_w, arrayCumSum(lat_m.2) AS cum_w, lat_m "
                "  FROM ("
                "    SELECT dimension, value, raw_req_count, req_count, "
                "    round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
                "    min_us, max_us, raw_total_w, lat_m, arraySum(lat_m.2) AS total_w "
                f"    FROM ({agg_sql})"
                "  ) "
                f"  ORDER BY dimension ASC, {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {tie_expr} "
                "  LIMIT {limit:UInt32} BY dimension"
                ")"
            )
        sql = (
            f"/* perf:top_dims */ {with_prefix}"
            f"ranked AS ({ranked_body}) "
            f"{q2_final}"
            f"ORDER BY dimension ASC, {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {tie_expr}"
        )
        if use_arr and callable(request_fn) and callable(rewrite_fence_fn):
            rewritten_sql = rewrite_fence_fn(sql, params)
            form: dict[str, str] = {"query": rewritten_sql}
            for name, value in params.items():
                if not isinstance(name, str) or not _PARAM_NAME.fullmatch(name):
                    raise ValueError("invalid ClickHouse parameter name")
                form[f"param_{name}"] = _parameter(value)
            for name, encoded in cand_array_params.items():
                if not _PARAM_NAME.fullmatch(name):
                    raise ValueError("invalid ClickHouse parameter name")
                form[f"param_{name}"] = encoded
            rows_out = request_fn("execute", data=form, settings=None) or []
        else:
            rows_out = service.client.execute(sql, params)
        grouped_out: dict[str, list[dict[str, Any]]] = {d: [] for d in target_dims}
        for row in rows_out:
            dim = str(row.get("dimension") or "")
            if dim in grouped_out:
                grouped_out[dim].append(row)
        return grouped_out

    grouped = _run_stage2(dimensions, active_cands)
    if active_cands is not None and pruned_thresholds:
        retry_dims = [
            d
            for d, threshold in pruned_thresholds.items()
            if sum(1 for r in grouped[d] if r.get(sort_column) is not None and float(r[sort_column]) >= threshold)
            < _TOP_N
        ]
        if retry_dims:
            full_grouped = _run_stage2(dimensions, None)
            for d in retry_dims:
                grouped[d] = full_grouped[d]
    if effective_include_legacy:
        for dim in dimensions:
            leg_info = legacy_by_dim.get(dim)
            if leg_info is None:
                continue
            if grouped[dim]:
                for row in grouped[dim]:
                    row.update(leg_info)
            else:
                grouped[dim].append(
                    {
                        "dimension": dim,
                        "value": "",
                        "req_count": 0,
                        "avg_ms": None,
                        "p50_ms": None,
                        "p95_ms": None,
                        "p99_ms": None,
                        **leg_info,
                    }
                )
    return grouped


def _projection_percentile_rows(
    service: HighScaleService,
    *,
    marker: str,
    dimension: str,
    start_time: str | None,
    end_time: str | None,
    sort_column: str,
    min_requests: int,
    edges: _MinuteEdges | None = None,
    fallback_to_facts: bool = True,
    hourly_plan: _PerfHourlyPlan | None = None,
) -> list[dict[str, Any]]:
    eff_plan = hourly_plan
    where, params = _where(service.service_id, "performance_dimensions", start_time, end_time, dimension=dimension)
    minute_cols = (
        "value, latency_count AS raw_lat_cnt, "
        f"{_gated_col_expr('latency_count', DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_cnt')}, "
        f"{_gated_col_expr('latency_sum_ms', DIMENSIONS_SEMANTIC_VERSION, alias='g_lat_sum', is_float=True)}, "
        "latency_min_us, latency_max_us, latency_sk_v, "
        "toUInt64(arraySum(latency_sk_w)) AS raw_sk_w_sum, "
        f"{_gated_sk_wf_expr('latency', DIMENSIONS_SEMANTIC_VERSION, alias='latency_sk_wf')}, "
        "semantic_version, latency_p50_ms, latency_p95_ms, latency_p99_ms"
    )
    if isinstance(eff_plan, _PerfHourlyPlan):
        hourly_cols = (
            "value, raw_latency_count AS raw_lat_cnt, "
            "latency_count AS g_lat_cnt, latency_sum_ms AS g_lat_sum, "
            "latency_min_us, latency_max_us, latency_sk_v, raw_sk_w_sum, latency_sk_wf, "
            "toUInt8(3) AS semantic_version, latency_p50_ms, latency_p95_ms, latency_p99_ms"
        )
        m_pre = (
            f"service_id={{service_id:String}} AND {pk_range_or_expr(eff_plan.minute_spans, column='bucket_start')} "
            "AND dimension={dimension:String}"
            if eff_plan.minute_spans
            else ""
        )
        proj_src = _perf_dim_union_sql(
            eff_plan,
            perf_table=performance_dimensions_read_table(),
            hourly_select=hourly_cols,
            minute_select=minute_cols,
            hourly_prewhere=(
                f"service_id={{service_id:String}} AND {_perf_hourly_bounds_sql(eff_plan.clean_pairs)} "
                "AND dimension={dimension:String}"
            ),
            minute_prewhere=m_pre,
            minute_fence=visible_publication_fence_sql("performance_dimensions"),
        )
    else:
        proj_src = f"SELECT {minute_cols} FROM {performance_dimensions_read_table()} WHERE {where}"
    source = f"({proj_src})"
    if edges:
        table = request_facts_read_table()
        params.update(edges.params)
        key = _asn_key_expr(table) if dimension == "asn" else "url"
        # A clipped event is a single exact sample. Merge it before eligibility, quantiles and LIMIT.
        source = (
            f"({proj_src} UNION ALL "
            "SELECT value, toUInt64(1), _sample_weight, us * _sample_weight, us, us, "
            "[assumeNotNull(us)], toUInt64(1), [_sample_weight], "
            "{dimensions_semantic_version:UInt8}, us, us, us "
            f"FROM (SELECT {key} AS value, {_sample_weight_expr(table)} AS _sample_weight, {_elapsed_us_expr(table)} AS us "
            f"FROM {table} WHERE {edges.where}) WHERE value != '' AND isFinite(us))"
        )
    params["limit"] = _TOP_N
    params["dimensions_semantic_version"] = _DIMENSIONS_MIN_SUPPORTED_VERSION
    key_order = _key_tie_order_sql(dimension == "asn")
    p50_expr = _hist_nearest_rank_us_sql("0.5")
    p95_expr = _hist_nearest_rank_us_sql("0.95")
    p99_expr = _hist_nearest_rank_us_sql("0.99")
    rows = service.client.execute(
        f"/* perf:{marker} */ SELECT value, req_count, "
        "round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p50_expr}, leg_p50) / 1000.0, 2) AS p50_ms, "
        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p95_expr}, leg_p95) / 1000.0, 2) AS p95_ms, "
        f"round(if(raw_total_w > 0 AND raw_total_w >= raw_req_count, {p99_expr}, leg_p99) / 1000.0, 2) AS p99_ms, "
        "sum(grp_legacy_rows) OVER () AS legacy_rows "
        "FROM ("
        "  SELECT *, arrayCumSum(x -> toFloat64(x.2), sk_pairs) AS cum_w, "
        "  arraySum(x -> toFloat64(x.2), sk_pairs) AS total_w "
        "  FROM ("
        "    SELECT value, "
        "    sum(raw_lat_cnt) AS raw_req_count, "
        "    sum(g_lat_cnt) AS req_count, "
        "    sum(g_lat_sum) AS sum_us, "
        "    min(latency_min_us) AS min_us, "
        "    max(latency_max_us) AS max_us, "
        "    sum(raw_sk_w_sum) AS raw_total_w, "
        "    countIf(semantic_version < {dimensions_semantic_version:UInt8}) AS grp_legacy_rows, "
        "    arraySort(x -> x.1, arrayZip(groupArrayArray(latency_sk_v), groupArrayArray(latency_sk_wf))) AS sk_pairs, "
        f"    {_weighted('latency_p50_ms', 'g_lat_cnt')} AS leg_p50, "
        f"    {_weighted('latency_p95_ms', 'g_lat_cnt')} AS leg_p95, "
        f"    {_weighted('latency_p99_ms', 'g_lat_cnt')} AS leg_p99 "
        f"    FROM {source} GROUP BY value "
        f"    HAVING req_count > {min_requests}"
        "  )"
        ") "
        f"ORDER BY {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {key_order} "
        "LIMIT {limit:UInt32}",
        params,
    )
    if fallback_to_facts and rows and int(rows[0].get("legacy_rows") or 0) > 0:
        eff_start, eff_end = _effective_proj_bounds(start_time, end_time, edges)
        windows = _legacy_dim_windows(service, start_time, end_time, dimensions=[dimension], edges=edges)
        if windows and not _covers_full_window(windows, eff_start, eff_end):
            return _hybrid_dim_percentile_rows(
                service,
                marker=f"{marker}_fallback",
                dimension=dimension,
                start_time=start_time,
                end_time=end_time,
                sort_column=sort_column,
                min_requests=min_requests,
                epoch_pairs=[(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in windows],
                edges=edges,
                hourly_plan=eff_plan,
            )
        return _facts_histogram_percentile_rows(
            service,
            marker=f"{marker}_fallback",
            dimension=dimension,
            start_time=start_time,
            end_time=end_time,
            sort_column=sort_column,
            min_requests=min_requests,
        )
    return rows


def _facts_percentile_rows(
    service: HighScaleService,
    *,
    marker: str,
    key_expr: str,
    where: str,
    params: dict[str, Any],
    sort_column: str,
    min_requests: int,
    table: str | None = None,
) -> list[dict[str, Any]]:
    target = request_facts_read_table() if table is None else table
    key_order = _key_tie_order_sql("asn" in key_expr)
    return service.client.execute(
        f"/* perf:{marker} */ SELECT value, count() AS req_count, "
        "round(avg(elapsed_ms), 2) AS avg_ms, "
        "round(quantile(0.5)(elapsed_ms), 2) AS p50_ms, "
        "round(quantile(0.95)(elapsed_ms), 2) AS p95_ms, "
        "round(quantile(0.99)(elapsed_ms), 2) AS p99_ms "
        f"FROM (SELECT {key_expr} AS value, {_elapsed_ms_expr(target)} AS elapsed_ms FROM {target} WHERE {where}) "
        f"WHERE value != '' AND elapsed_ms IS NOT NULL AND isFinite(elapsed_ms) GROUP BY value "
        f"HAVING req_count > {min_requests} "
        f"ORDER BY {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {key_order} LIMIT {{limit:UInt32}}",
        {**params, "limit": _TOP_N},
    )


def _facts_percentile_batch(
    service: HighScaleService,
    *,
    dimensions: list[str],
    where: str,
    params: dict[str, Any],
    sort_column: str,
    table: str | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Compute top-N URL and ASN latency percentiles in a single ``request_facts`` ``GROUPING SETS`` scan."""
    target = request_facts_read_table() if table is None else table
    asn_key = _asn_key_expr(target)
    key_projections = [("asn_key", asn_key) if d == "asn" else ("url_key", "url") for d in dimensions]
    gsets = [f"({key_alias})" for key_alias, _ in key_projections]
    dim_arms = ", ".join(
        f"grouping({key_alias}) = 0, '{d}'" for d, (key_alias, _) in zip(dimensions, key_projections, strict=True)
    )
    val_arms = ", ".join(f"grouping({key_alias}) = 0, {key_alias}" for key_alias, _ in key_projections)
    having_clauses = [
        f"(grouping({key_alias}) = 0 AND {key_alias} != '' AND count() > "
        f"{_MIN_ASN_REQUESTS if d == 'asn' else _MIN_URL_REQUESTS})"
        for d, (key_alias, _) in zip(dimensions, key_projections, strict=True)
    ]
    tie_expr = "if(out_dim = 'asn', toInt64OrNull(out_val), CAST(NULL, 'Nullable(Int64)')) ASC NULLS LAST, out_val ASC"
    sql = (
        "/* perf:top_dims */ "
        "SELECT out_dim AS dimension, out_val AS value, req_count, avg_ms, p50_ms, p95_ms, p99_ms "
        "FROM ("
        "SELECT out_dim, out_val, req_count, avg_ms, p50_ms, p95_ms, p99_ms, "
        f"row_number() OVER (PARTITION BY out_dim ORDER BY {sort_column} DESC NULLS LAST, "
        f"avg_ms DESC NULLS LAST, req_count DESC, {tie_expr}) AS rn "
        "FROM ("
        "SELECT out_dim, out_val, req_count, avg_ms, "
        "round(_qs[1], 2) AS p50_ms, round(_qs[2], 2) AS p95_ms, round(_qs[3], 2) AS p99_ms "
        "FROM ("
        f"SELECT multiIf({dim_arms}, '') AS out_dim, "
        f"multiIf({val_arms}, '') AS out_val, "
        "count() AS req_count, "
        "round(avg(elapsed_ms), 2) AS avg_ms, "
        "quantiles(0.5, 0.95, 0.99)(elapsed_ms) AS _qs "
        "FROM ("
        f"SELECT {', '.join(f'{expr} AS {alias}' for alias, expr in key_projections)}, "
        f"{_elapsed_ms_expr(target)} AS elapsed_ms FROM {target} WHERE {where}"
        ") "
        "WHERE elapsed_ms IS NOT NULL AND isFinite(elapsed_ms) "
        f"GROUP BY GROUPING SETS ({', '.join(gsets)}) "
        f"HAVING {' OR '.join(having_clauses)}"
        ")"
        ")"
        ") "
        "WHERE rn <= {limit:UInt32} "
        f"ORDER BY dimension ASC, {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, "
        "if(dimension = 'asn', toInt64OrNull(value), CAST(NULL, 'Nullable(Int64)')) ASC NULLS LAST, value ASC"
    )
    rows = service.client.execute(sql, {**params, "limit": _TOP_N})
    grouped: dict[str, list[dict[str, Any]]] = {d: [] for d in dimensions}
    for row in rows:
        dim = str(row.get("dimension") or "")
        if dim in grouped:
            grouped[dim].append(row)
    return grouped


def _asn_rows(service: HighScaleService, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Attach the same ``label`` the standard path's ``_resolve_asns`` adds."""
    return shape_performance_asn_rows(service.service_id, rows, ndigits=2)


def _shape_ttl_summary_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    totals = [0.0, 0.0, 0.0, 0.0]
    for row in rows:
        for idx, (col, _) in enumerate(_TTL_SUMMARY_BUCKETS):
            totals[idx] += float(row.get(col) or 0.0)
    return shape_perf_ttl_dist_rows(
        [
            {"bucket": label, "count": int(round(count))}
            for (_, label), count in zip(_TTL_SUMMARY_BUCKETS, totals, strict=True)
            if count > 0.0
        ]
    )


def _ttl_facts_totals(where: str, *, table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    ttl_ok = "ttl_val IS NOT NULL AND isFinite(ttl_val)"
    w_expr = _sample_weight_expr(target)
    ttl_inner = (
        f"SELECT `_cf_ttl` AS ttl_val, sum({w_expr}) AS weight FROM {target} WHERE {where} GROUP BY ttl_val"
        if target == REQUEST_FACTS_V2_TABLE
        else (
            "SELECT toFloat64OrNull(raw_ttl) AS ttl_val, weight FROM ("
            f"SELECT custom_fields['ttl'] AS raw_ttl, sum({w_expr}) AS weight FROM {target} WHERE {where} GROUP BY raw_ttl"
            ")"
        )
    )
    return (
        f"SELECT sumIf(weight, {ttl_ok} AND ttl_val < 60) AS ttl_lt_60s, "
        f"sumIf(weight, {ttl_ok} AND ttl_val >= 60 AND ttl_val < 3600) AS ttl_1m_1h, "
        f"sumIf(weight, {ttl_ok} AND ttl_val >= 3600 AND ttl_val < 86400) AS ttl_1h_1d, "
        f"sumIf(weight, {ttl_ok} AND ttl_val >= 86400) AS ttl_gt_1d, "
        f"{TTL_SEMANTIC_VERSION} AS ttl_semantic_version "
        f"FROM ({ttl_inner})"
    )


def _ttl_dist_facts(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    facts_filters: Mapping[str, Any],
    *,
    marker: str = "ttl_dist",
) -> list[dict[str, Any]]:
    table = request_facts_read_table()
    where, params = _facts_where(
        service.service_id, start_time, end_time, facts_filters, end_inclusive=False, table=table
    )
    source = (
        f"SELECT `_cf_ttl` AS ttl, count() AS weight FROM {table} WHERE {where} GROUP BY ttl"
        if table == REQUEST_FACTS_V2_TABLE
        else (
            "SELECT toFloat64OrNull(raw_ttl) AS ttl, weight FROM ("
            f"SELECT custom_fields['ttl'] AS raw_ttl, count() AS weight FROM {table} WHERE {where} GROUP BY raw_ttl"
            ")"
        )
    )
    rows = service.client.execute(
        f"/* perf:{marker} */ SELECT {_ttl_bucket_expr('ttl')} AS bucket, sum(weight) AS count, min(ttl) AS min_ttl "
        f"FROM ({source}) WHERE ttl IS NOT NULL AND isFinite(ttl) GROUP BY bucket ORDER BY min_ttl",
        params,
    )
    return shape_perf_ttl_dist_rows(rows)


def _gated_ttl_expr(col: str, *, alias: str | None = None) -> str:
    expr = f"if(ttl_semantic_version >= {TTL_SEMANTIC_VERSION}, w_{col}, toFloat64({col}))"
    return f"{expr} AS {alias}" if alias else expr


def _hybrid_ttl_dist(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    epoch_pairs: list[tuple[int, int]],
    edges: _MinuteEdges | None,
) -> list[dict[str, Any]]:
    proj_where, proj_params = _where(service.service_id, "performance_summary", start_time, end_time)
    if edges is not None:
        proj_params.update(edges.params)
    proj_excl = pk_range_or_expr(epoch_pairs, column="bucket_start")
    facts_where, facts_params = _hybrid_facts_where(service.service_id, epoch_pairs, edges)
    params = {**proj_params, **facts_params}
    source = (
        f"(SELECT {_gated_ttl_expr('ttl_lt_60s', alias='ttl_lt_60s')}, "
        f"{_gated_ttl_expr('ttl_1m_1h', alias='ttl_1m_1h')}, "
        f"{_gated_ttl_expr('ttl_1h_1d', alias='ttl_1h_1d')}, "
        f"{_gated_ttl_expr('ttl_gt_1d', alias='ttl_gt_1d')} "
        f"FROM performance_minute_summary WHERE {proj_where} AND NOT ({proj_excl}) "
        f"UNION ALL SELECT ttl_lt_60s, ttl_1m_1h, ttl_1h_1d, ttl_gt_1d FROM ({_ttl_facts_totals(facts_where)}))"
    )
    rows = service.client.execute(
        "/* perf:ttl_dist_fallback */ SELECT "
        "sum(ttl_lt_60s) AS ttl_lt_60s, "
        "sum(ttl_1m_1h) AS ttl_1m_1h, "
        "sum(ttl_1h_1d) AS ttl_1h_1d, "
        "sum(ttl_gt_1d) AS ttl_gt_1d "
        f"FROM {source}",
        params,
    )
    return _shape_ttl_summary_rows(rows)


def _ttl_dist(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    facts_filters: Mapping[str, Any] | None,
    edges: _MinuteEdges | None,
) -> list[dict[str, Any]]:
    if facts_filters is not None:
        return _ttl_dist_facts(service, start_time, end_time, facts_filters)
    where, params = _where(service.service_id, "performance_summary", start_time, end_time)
    params["ttl_semantic_version"] = _TTL_MIN_SUPPORTED_VERSION
    source = (
        "(SELECT bucket_start, "
        f"{_gated_ttl_expr('ttl_lt_60s', alias='ttl_lt_60s')}, "
        f"{_gated_ttl_expr('ttl_1m_1h', alias='ttl_1m_1h')}, "
        f"{_gated_ttl_expr('ttl_1h_1d', alias='ttl_1h_1d')}, "
        f"{_gated_ttl_expr('ttl_gt_1d', alias='ttl_gt_1d')}, "
        "ttl_semantic_version "
        f"FROM performance_minute_summary WHERE {where})"
    )
    if edges:
        params.update(edges.params)
        source = (
            f"({source} UNION ALL SELECT toDateTime(0, 'UTC') AS bucket_start, "
            "ttl_lt_60s, ttl_1m_1h, ttl_1h_1d, ttl_gt_1d, ttl_semantic_version "
            f"FROM ({_ttl_facts_totals(edges.where)}))"
        )
    use_hours = _waterfall_bucket_seconds(start_time, end_time) > 3600
    ttl_legacy_selects = ", ".join(
        _inline_legacy_summary_selects(include_waterfall=False, include_ttl=True, use_hours=use_hours)
    )
    sql = (
        f"/* perf:ttl_dist */ SELECT {ttl_legacy_selects}, "
        "sum(ttl_lt_60s) AS ttl_lt_60s, "
        "sum(ttl_1m_1h) AS ttl_1m_1h, "
        "sum(ttl_1h_1d) AS ttl_1h_1d, "
        "sum(ttl_gt_1d) AS ttl_gt_1d "
        f"FROM {source}"
    )
    rows = service.client.execute(sql, params)
    if any(int(r.get("ttl_legacy_rows") or 0) > 0 for r in rows):
        eff_start, eff_end = _effective_proj_bounds(start_time, end_time, edges)
        range_start = ensure_utc(params["start"]) if "start" in params else None
        range_end = ensure_utc(params["end"]) if "end" in params else None
        inline_spans = _legacy_summary_spans_from_rows(
            rows, include_waterfall=False, include_ttl=True, range_start=range_start, range_end=range_end
        )
        if inline_spans is not None:
            _, ttl_windows = inline_spans
        else:
            _, ttl_windows = _legacy_summary_windows(
                service, start_time, end_time, include_waterfall=False, include_ttl=True, edges=edges
            )
        if ttl_windows and not _covers_full_window(ttl_windows, eff_start, eff_end):
            return _hybrid_ttl_dist(
                service,
                start_time,
                end_time,
                [(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in ttl_windows],
                edges,
            )
        return _ttl_dist_facts(service, start_time, end_time, {}, marker="ttl_dist_fallback")
    return _shape_ttl_summary_rows(rows)


def _waterfall_bucket_seconds(start_time: str | None, end_time: str | None) -> int:
    start_dt = parse_iso_utc(start_time) if start_time else None
    end_dt = parse_iso_utc(end_time) if end_time else None
    if start_dt is None or end_dt is None or end_dt <= start_dt:
        return 3600
    span_s = (end_dt - start_dt).total_seconds()
    if span_s <= 7200:
        return 60
    if span_s <= 21600:
        return 300
    if span_s <= 172800:
        return 3600
    if span_s <= 1209600:
        return 14400
    return 86400


def _waterfall_bucket_expr(col: str, bucket_sec: int) -> str:
    return f"toDateTime(intDiv(toUInt32({col}), {bucket_sec}) * {bucket_sec}, 'UTC')"


def _format_bucket_iso(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return ensure_utc(value).isoformat().replace("+00:00", "Z")
    text = str(value).strip()
    if not text:
        return None
    parsed = parse_iso_utc(text)
    if parsed is not None:
        return parsed.isoformat().replace("+00:00", "Z")
    return text


def _aggregate_waterfall_buckets(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    if not rows:
        return {"avg": None, "total_requests": 0, "first_byte_requests": 0, "last_byte_requests": 0, "timeseries": []}
    if not any("edge_processing_sum_ms" in r or "origin_wait_sum_ms" in r for r in rows):
        row = rows[0]
        counts = {
            key: int(row.get(key) or 0) for key in ("total_requests", "first_byte_requests", "last_byte_requests")
        }
        if counts["total_requests"] == 0:
            return {"avg": None, **counts, "timeseries": []}
        return {**shape_waterfall_avg(row), **counts, "timeseries": []}
    total_reqs = 0.0
    first_reqs = 0.0
    last_reqs = 0.0
    edge_sum = 0.0
    wait_sum = 0.0
    odl_sum = 0.0
    cdl_sum = 0.0
    timeseries: list[dict[str, Any]] = []
    for row in rows:
        t = float(row.get("total_requests") or 0.0)
        f = float(row.get("first_byte_requests") or 0.0)
        lb = float(row.get("last_byte_requests") or 0.0)
        e_s = float(row.get("edge_processing_sum_ms") or 0.0)
        w_s = float(row.get("origin_wait_sum_ms") or 0.0)
        o_s = float(row.get("origin_download_sum_ms") or 0.0)
        c_s = float(row.get("client_download_sum_ms") or 0.0)
        total_reqs += t
        first_reqs += f
        last_reqs += lb
        edge_sum += e_s
        wait_sum += w_s
        odl_sum += o_s
        cdl_sum += c_s
        bucket_iso = _format_bucket_iso(row.get("bucket"))
        if bucket_iso is not None and t > 0.0:
            avg_pt = shape_waterfall_avg(
                {
                    "edge_processing": (e_s / f) if f > 0.0 else None,
                    "origin_wait": (w_s / f) if f > 0.0 else None,
                    "origin_download": (o_s / lb) if lb > 0.0 else None,
                    "client_download": (c_s / lb) if lb > 0.0 else None,
                }
            )["avg"]
            timeseries.append(
                {
                    "bucket": bucket_iso,
                    "edge_processing": None if avg_pt is None else avg_pt["edge_processing"],
                    "origin_wait": None if avg_pt is None else avg_pt["origin_wait"],
                    "origin_download": None if avg_pt is None else avg_pt["origin_download"],
                    "client_download": None if avg_pt is None else avg_pt["client_download"],
                    "total_requests": int(round(t)),
                    "first_byte_requests": int(round(f)),
                    "last_byte_requests": int(round(lb)),
                }
            )
    timeseries.sort(key=lambda pt: pt["bucket"])
    counts = {
        "total_requests": int(round(total_reqs)),
        "first_byte_requests": int(round(first_reqs)),
        "last_byte_requests": int(round(last_reqs)),
    }
    if total_reqs <= 0.0:
        return {"avg": None, **counts, "timeseries": []}
    overall_avg = shape_waterfall_avg(
        {
            "edge_processing": (edge_sum / first_reqs) if first_reqs > 0.0 else None,
            "origin_wait": (wait_sum / first_reqs) if first_reqs > 0.0 else None,
            "origin_download": (odl_sum / last_reqs) if last_reqs > 0.0 else None,
            "client_download": (cdl_sum / last_reqs) if last_reqs > 0.0 else None,
        }
    )
    return {**overall_avg, **counts, "timeseries": timeseries}


def _waterfall_facts_totals(where: str, *, bucket_sec: int | None = None, table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    first = _ottfb_us_expr(target)
    last = _ottlb_us_expr(target)
    no_origin = ch_origin_is(_CACHE, "none")
    first_ms = f"multiIf({first} >= 0, {first} / 1000.0, {no_origin}, 0.0, NULL)"
    last_ms = (
        f"multiIf(isNull({first}) AND {no_origin}, 0.0, isNotNull(ottfb_ms) AND {last} >= 0, {last} / 1000.0, NULL)"
    )
    bucket_col = f"{_waterfall_bucket_expr('event_timestamp', bucket_sec)} AS bucket_start, " if bucket_sec else ""
    bucket_sel = "event_timestamp, " if bucket_sec else ""
    group_by = " GROUP BY bucket_start ORDER BY bucket_start ASC" if bucket_sec else ""
    return (
        f"SELECT {bucket_col}sum(_sample_weight) AS total_requests, "
        "sumIf(_sample_weight, isNotNull(ottfb_ms)) AS first_byte_requests, "
        "sumIf(_sample_weight, isNotNull(ottlb_ms)) AS last_byte_requests, "
        "sumIf(greatest(0, ttfb_ms - ottfb_ms) * _sample_weight, isNotNull(ottfb_ms)) AS edge_processing_sum_ms, "
        "sumIf(ottfb_ms * _sample_weight, isNotNull(ottfb_ms)) AS origin_wait_sum_ms, "
        "sumIf(greatest(0, ottlb_ms - ottfb_ms) * _sample_weight, isNotNull(ottlb_ms)) AS origin_download_sum_ms, "
        "sumIf(greatest(0, elapsed_ms - greatest(ottlb_ms, ttfb_ms)) * _sample_weight, isNotNull(ottlb_ms)) AS client_download_sum_ms, "
        f"{WATERFALL_SEMANTIC_VERSION} AS semantic_version "
        f"FROM (SELECT {bucket_sel}{_sample_weight_expr(target)} AS _sample_weight, "
        f"{_elapsed_ms_expr(target)} AS elapsed_ms, {_ttfb_ms_expr(target)} AS ttfb_ms, "
        f"{first_ms} AS ottfb_ms, {last_ms} AS ottlb_ms FROM {target} WHERE {where}) "
        f"WHERE elapsed_ms IS NOT NULL AND ttfb_ms IS NOT NULL{group_by}"
    )


def _ttl_dist_and_waterfall_facts(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    facts_filters: Mapping[str, Any],
    *,
    marker: str = "ttl_waterfall",
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Compute both ``ttl_dist`` and time-bucketed ``waterfall`` in one ``request_facts`` ``GROUPING SETS`` scan."""
    table = request_facts_read_table()
    where, params = _facts_where(
        service.service_id, start_time, end_time, facts_filters, end_inclusive=False, table=table
    )
    bucket_sec = _waterfall_bucket_seconds(start_time, end_time)
    wf_bucket_expr = _waterfall_bucket_expr("event_timestamp", bucket_sec)
    first = _ottfb_us_expr(table)
    last = _ottlb_us_expr(table)
    no_origin = ch_origin_is(_CACHE, "none")
    first_ms = f"multiIf({first} >= 0, {first} / 1000.0, {no_origin}, 0.0, NULL)"
    last_ms = (
        f"multiIf(isNull({first}) AND {no_origin}, 0.0, isNotNull(ottfb_ms) AND {last} >= 0, {last} / 1000.0, NULL)"
    )
    wf_ok = "elapsed_ms IS NOT NULL AND ttfb_ms IS NOT NULL"
    ttl_ok = "ttl_val IS NOT NULL AND isFinite(ttl_val)"
    ttl_bucket_arms = ", ".join(f"ttl_val < {limit}, '{label}'" for limit, label in _TTL_BUCKET_CASES)
    rows = service.client.execute(
        f"/* perf:{marker} */ "
        "SELECT grouping(ttl_grp) AS out_is_wf, ttl_grp AS out_ttl_bucket, wf_bucket AS out_wf_bucket, "
        f"countIf({ttl_ok}) AS count, minIf(ttl_val, {ttl_ok}) AS min_ttl, "
        f"countIf({wf_ok}) AS total_requests, "
        f"countIf({wf_ok} AND isNotNull(ottfb_ms)) AS first_byte_requests, "
        f"countIf({wf_ok} AND isNotNull(ottlb_ms)) AS last_byte_requests, "
        f"sumIf(greatest(0, ttfb_ms - ottfb_ms), {wf_ok} AND isNotNull(ottfb_ms)) AS edge_processing_sum_ms, "
        f"sumIf(ottfb_ms, {wf_ok} AND isNotNull(ottfb_ms)) AS origin_wait_sum_ms, "
        f"sumIf(greatest(0, ottlb_ms - ottfb_ms), {wf_ok} AND isNotNull(ottlb_ms)) AS origin_download_sum_ms, "
        f"sumIf(greatest(0, elapsed_ms - greatest(ottlb_ms, ttfb_ms)), {wf_ok} AND isNotNull(ottlb_ms)) AS client_download_sum_ms "
        "FROM ("
        f"SELECT {wf_bucket_expr} AS wf_bucket, ttl_val, "
        f"if({ttl_ok}, multiIf({ttl_bucket_arms}, '> 1d'), '') AS ttl_grp, "
        "elapsed_ms, ttfb_ms, ottfb_ms, ottlb_ms "
        "FROM ("
        f"SELECT event_timestamp, {_ttl_float_expr(table)} AS ttl_val, "
        f"{_elapsed_ms_expr(table)} AS elapsed_ms, {_ttfb_ms_expr(table)} AS ttfb_ms, "
        f"{first_ms} AS ottfb_ms, {last_ms} AS ottlb_ms "
        f"FROM {table} WHERE {where}"
        ")"
        ") "
        "GROUP BY GROUPING SETS ((ttl_grp), (wf_bucket)) "
        "ORDER BY out_is_wf ASC, min_ttl ASC, out_wf_bucket ASC",
        params,
    )
    ttl_rows = [
        {"bucket": r["out_ttl_bucket"], "count": r["count"], "min_ttl": r["min_ttl"]}
        for r in rows
        if int(r.get("out_is_wf") or 0) == 0 and r.get("out_ttl_bucket")
    ]
    wf_rows = [{**r, "bucket": r.get("out_wf_bucket")} for r in rows if int(r.get("out_is_wf") or 0) == 1]
    return shape_perf_ttl_dist_rows(ttl_rows), _aggregate_waterfall_buckets(wf_rows)


def _waterfall_fact_rows(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    facts_filters: Mapping[str, Any],
    *,
    bucket_sec: int,
    marker: str,
) -> list[dict[str, Any]]:
    table = request_facts_read_table()
    where, params = _facts_where(
        service.service_id, start_time, end_time, facts_filters, end_inclusive=False, table=table
    )
    return service.client.execute(
        f"/* perf:{marker} */ SELECT bucket_start AS bucket, total_requests, first_byte_requests, last_byte_requests, "
        "edge_processing_sum_ms, origin_wait_sum_ms, origin_download_sum_ms, client_download_sum_ms "
        f"FROM ({_waterfall_facts_totals(where, bucket_sec=bucket_sec, table=table)})",
        params,
    )


def _waterfall_and_ttl_facts_totals(
    where: str,
    *,
    bucket_sec: int,
    wf_pred: str | None = None,
    ttl_pred: str | None = None,
    table: str | None = None,
) -> str:
    target = request_facts_read_table() if table is None else table
    first = _ottfb_us_expr(target)
    last = _ottlb_us_expr(target)
    no_origin = ch_origin_is(_CACHE, "none")
    first_ms = f"multiIf({first} >= 0, {first} / 1000.0, {no_origin}, 0.0, NULL)"
    last_ms = (
        f"multiIf(isNull({first}) AND {no_origin}, 0.0, isNotNull(ottfb_ms) AND {last} >= 0, {last} / 1000.0, NULL)"
    )
    wf_ok = "elapsed_ms IS NOT NULL AND ttfb_ms IS NOT NULL" + (f" AND {wf_pred}" if wf_pred else "")
    ttl_ok = "ttl_val IS NOT NULL AND isFinite(ttl_val)" + (f" AND {ttl_pred}" if ttl_pred else "")
    return (
        f"SELECT {_waterfall_bucket_expr('event_timestamp', bucket_sec)} AS bucket_start, "
        f"sumIf(_sample_weight, {wf_ok}) AS component_count, "
        f"sumIf(_sample_weight, {wf_ok} AND isNotNull(ottfb_ms)) AS first_byte_count, "
        f"sumIf(_sample_weight, {wf_ok} AND isNotNull(ottlb_ms)) AS last_byte_count, "
        f"sumIf(greatest(0, ttfb_ms - ottfb_ms) * _sample_weight, {wf_ok} AND isNotNull(ottfb_ms)) AS edge_processing_sum_ms, "
        f"sumIf(ottfb_ms * _sample_weight, {wf_ok} AND isNotNull(ottfb_ms)) AS origin_wait_sum_ms, "
        f"sumIf(greatest(0, ottlb_ms - ottfb_ms) * _sample_weight, {wf_ok} AND isNotNull(ottlb_ms)) AS origin_download_sum_ms, "
        f"sumIf(greatest(0, elapsed_ms - greatest(ottlb_ms, ttfb_ms)) * _sample_weight, {wf_ok} AND isNotNull(ottlb_ms)) AS client_download_sum_ms, "
        f"{WATERFALL_SEMANTIC_VERSION} AS semantic_version, "
        f"sumIf(_sample_weight, {ttl_ok} AND ttl_val < 60) AS ttl_lt_60s, "
        f"sumIf(_sample_weight, {ttl_ok} AND ttl_val >= 60 AND ttl_val < 3600) AS ttl_1m_1h, "
        f"sumIf(_sample_weight, {ttl_ok} AND ttl_val >= 3600 AND ttl_val < 86400) AS ttl_1h_1d, "
        f"sumIf(_sample_weight, {ttl_ok} AND ttl_val >= 86400) AS ttl_gt_1d, "
        f"{TTL_SEMANTIC_VERSION} AS ttl_semantic_version "
        f"FROM (SELECT event_timestamp, {_sample_weight_expr(target)} AS _sample_weight, "
        f"{_ttl_float_expr(target)} AS ttl_val, "
        f"{_elapsed_ms_expr(target)} AS elapsed_ms, {_ttfb_ms_expr(target)} AS ttfb_ms, "
        f"{first_ms} AS ottfb_ms, {last_ms} AS ottlb_ms FROM {target} WHERE {where}) "
        "GROUP BY bucket_start ORDER BY bucket_start ASC"
    )


def _wf_gated_cols_sql() -> str:
    return (
        f"{_gated_col_expr('component_count', WATERFALL_SEMANTIC_VERSION, alias='component_count')}, "
        f"{_gated_col_expr('first_byte_count', WATERFALL_SEMANTIC_VERSION, alias='first_byte_count')}, "
        f"{_gated_col_expr('last_byte_count', WATERFALL_SEMANTIC_VERSION, alias='last_byte_count')}, "
        f"{_gated_col_expr('edge_processing_sum_ms', WATERFALL_SEMANTIC_VERSION, alias='edge_processing_sum_ms', is_float=True)}, "
        f"{_gated_col_expr('origin_wait_sum_ms', WATERFALL_SEMANTIC_VERSION, alias='origin_wait_sum_ms', is_float=True)}, "
        f"{_gated_col_expr('origin_download_sum_ms', WATERFALL_SEMANTIC_VERSION, alias='origin_download_sum_ms', is_float=True)}, "
        f"{_gated_col_expr('client_download_sum_ms', WATERFALL_SEMANTIC_VERSION, alias='client_download_sum_ms', is_float=True)}"
    )


def _hybrid_waterfall(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    epoch_pairs: list[tuple[int, int]],
    edges: _MinuteEdges | None,
    *,
    bucket_sec: int,
) -> list[dict[str, Any]]:
    proj_where, proj_params = _where(service.service_id, "performance_summary", start_time, end_time)
    if edges is not None:
        proj_params.update(edges.params)
    proj_excl = pk_range_or_expr(epoch_pairs, column="bucket_start")
    facts_where, facts_params = _hybrid_facts_where(service.service_id, epoch_pairs, edges)
    params = {**proj_params, **facts_params}
    source = (
        f"(SELECT bucket_start, {_wf_gated_cols_sql()} "
        f"FROM performance_minute_summary WHERE {proj_where} AND NOT ({proj_excl}) "
        "UNION ALL SELECT bucket_start, total_requests AS component_count, "
        "first_byte_requests AS first_byte_count, last_byte_requests AS last_byte_count, "
        "edge_processing_sum_ms, origin_wait_sum_ms, origin_download_sum_ms, client_download_sum_ms "
        f"FROM ({_waterfall_facts_totals(facts_where, bucket_sec=bucket_sec)}))"
    )
    return service.client.execute(
        f"/* perf:waterfall_fallback */ SELECT {_waterfall_bucket_expr('bucket_start', bucket_sec)} AS bucket, "
        "sum(component_count) AS total_requests, "
        "sum(first_byte_count) AS first_byte_requests, "
        "sum(last_byte_count) AS last_byte_requests, "
        "sum(edge_processing_sum_ms) AS edge_processing_sum_ms, "
        "sum(origin_wait_sum_ms) AS origin_wait_sum_ms, "
        "sum(origin_download_sum_ms) AS origin_download_sum_ms, "
        "sum(client_download_sum_ms) AS client_download_sum_ms "
        f"FROM {source} GROUP BY bucket ORDER BY bucket ASC",
        params,
    )


def _hybrid_waterfall_and_ttl_dist(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    wf_pairs: list[tuple[int, int]],
    ttl_pairs: list[tuple[int, int]],
    edges: _MinuteEdges | None,
    *,
    bucket_sec: int,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    proj_where, proj_params = _where(service.service_id, "performance_summary", start_time, end_time)
    if edges is not None:
        proj_params.update(edges.params)
    if wf_pairs == ttl_pairs:
        proj_excl = pk_range_or_expr(wf_pairs, column="bucket_start")
        facts_where, facts_params = _hybrid_facts_where(service.service_id, wf_pairs, edges)
        proj_leg = (
            f"SELECT bucket_start, {_wf_gated_cols_sql()}, "
            f"{_gated_ttl_expr('ttl_lt_60s', alias='ttl_lt_60s')}, "
            f"{_gated_ttl_expr('ttl_1m_1h', alias='ttl_1m_1h')}, "
            f"{_gated_ttl_expr('ttl_1h_1d', alias='ttl_1h_1d')}, "
            f"{_gated_ttl_expr('ttl_gt_1d', alias='ttl_gt_1d')} "
            f"FROM performance_minute_summary WHERE {proj_where} AND NOT ({proj_excl})"
        )
        facts_inner = _waterfall_and_ttl_facts_totals(facts_where, bucket_sec=bucket_sec)
    else:
        wf_proj_excl = pk_range_or_expr(wf_pairs, column="bucket_start")
        ttl_proj_excl = pk_range_or_expr(ttl_pairs, column="bucket_start")
        wf_fact_pred = pk_range_or_expr(wf_pairs, column="event_timestamp")
        ttl_fact_pred = pk_range_or_expr(ttl_pairs, column="event_timestamp")
        edge_preds = _edge_time_predicates(edges)
        base_where, base_params = _facts_where(
            service.service_id, None, None, {}, end_inclusive=False, table=request_facts_read_table()
        )
        facts_params = {**base_params, **(edges.params if edges is not None else {})}
        facts_where = f"{base_where} AND ({' OR '.join([wf_fact_pred, ttl_fact_pred, *edge_preds])})"
        wf_match = f"({wf_fact_pred} OR {' OR '.join(edge_preds)})" if edge_preds else wf_fact_pred
        ttl_match = f"({ttl_fact_pred} OR {' OR '.join(edge_preds)})" if edge_preds else ttl_fact_pred
        proj_leg = (
            "SELECT bucket_start, "
            f"if(NOT ({wf_proj_excl}), {_gated_col_expr('component_count', WATERFALL_SEMANTIC_VERSION)}, toFloat64(0)) AS component_count, "
            f"if(NOT ({wf_proj_excl}), {_gated_col_expr('first_byte_count', WATERFALL_SEMANTIC_VERSION)}, toFloat64(0)) AS first_byte_count, "
            f"if(NOT ({wf_proj_excl}), {_gated_col_expr('last_byte_count', WATERFALL_SEMANTIC_VERSION)}, toFloat64(0)) AS last_byte_count, "
            f"if(NOT ({wf_proj_excl}), {_gated_col_expr('edge_processing_sum_ms', WATERFALL_SEMANTIC_VERSION, is_float=True)}, 0.0) AS edge_processing_sum_ms, "
            f"if(NOT ({wf_proj_excl}), {_gated_col_expr('origin_wait_sum_ms', WATERFALL_SEMANTIC_VERSION, is_float=True)}, 0.0) AS origin_wait_sum_ms, "
            f"if(NOT ({wf_proj_excl}), {_gated_col_expr('origin_download_sum_ms', WATERFALL_SEMANTIC_VERSION, is_float=True)}, 0.0) AS origin_download_sum_ms, "
            f"if(NOT ({wf_proj_excl}), {_gated_col_expr('client_download_sum_ms', WATERFALL_SEMANTIC_VERSION, is_float=True)}, 0.0) AS client_download_sum_ms, "
            f"if(NOT ({ttl_proj_excl}), {_gated_ttl_expr('ttl_lt_60s')}, toFloat64(0)) AS ttl_lt_60s, "
            f"if(NOT ({ttl_proj_excl}), {_gated_ttl_expr('ttl_1m_1h')}, toFloat64(0)) AS ttl_1m_1h, "
            f"if(NOT ({ttl_proj_excl}), {_gated_ttl_expr('ttl_1h_1d')}, toFloat64(0)) AS ttl_1h_1d, "
            f"if(NOT ({ttl_proj_excl}), {_gated_ttl_expr('ttl_gt_1d')}, toFloat64(0)) AS ttl_gt_1d "
            f"FROM performance_minute_summary WHERE {proj_where}"
        )
        facts_inner = _waterfall_and_ttl_facts_totals(
            facts_where, bucket_sec=bucket_sec, wf_pred=wf_match, ttl_pred=ttl_match
        )
    params = {**proj_params, **facts_params}
    facts_leg = (
        "SELECT bucket_start, component_count, first_byte_count, last_byte_count, "
        "edge_processing_sum_ms, origin_wait_sum_ms, origin_download_sum_ms, client_download_sum_ms, "
        f"ttl_lt_60s, ttl_1m_1h, ttl_1h_1d, ttl_gt_1d FROM ({facts_inner})"
    )
    rows = service.client.execute(
        f"/* perf:ttl_waterfall_fallback */ SELECT {_waterfall_bucket_expr('bucket_start', bucket_sec)} AS bucket, "
        "sum(component_count) AS total_requests, "
        "sum(first_byte_count) AS first_byte_requests, "
        "sum(last_byte_count) AS last_byte_requests, "
        "sum(edge_processing_sum_ms) AS edge_processing_sum_ms, "
        "sum(origin_wait_sum_ms) AS origin_wait_sum_ms, "
        "sum(origin_download_sum_ms) AS origin_download_sum_ms, "
        "sum(client_download_sum_ms) AS client_download_sum_ms, "
        "sum(ttl_lt_60s) AS ttl_lt_60s, "
        "sum(ttl_1m_1h) AS ttl_1m_1h, "
        "sum(ttl_1h_1d) AS ttl_1h_1d, "
        "sum(ttl_gt_1d) AS ttl_gt_1d "
        f"FROM ({proj_leg} UNION ALL {facts_leg}) GROUP BY bucket ORDER BY bucket ASC",
        params,
    )
    return _shape_ttl_summary_rows(rows), _aggregate_waterfall_buckets(rows)


def _waterfall_and_ttl_dist_summary(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    edges: _MinuteEdges | None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    bucket_sec = _waterfall_bucket_seconds(start_time, end_time)
    where, params = _where(service.service_id, "performance_summary", start_time, end_time)
    params["waterfall_semantic_version"] = _WATERFALL_MIN_SUPPORTED_VERSION
    params["ttl_semantic_version"] = _TTL_MIN_SUPPORTED_VERSION
    source = (
        f"(SELECT bucket_start, {_wf_gated_cols_sql()}, semantic_version, "
        f"{_gated_ttl_expr('ttl_lt_60s', alias='ttl_lt_60s')}, "
        f"{_gated_ttl_expr('ttl_1m_1h', alias='ttl_1m_1h')}, "
        f"{_gated_ttl_expr('ttl_1h_1d', alias='ttl_1h_1d')}, "
        f"{_gated_ttl_expr('ttl_gt_1d', alias='ttl_gt_1d')}, ttl_semantic_version "
        f"FROM performance_minute_summary WHERE {where})"
    )
    if edges:
        params.update(edges.params)
        source = f"({source} UNION ALL {_waterfall_and_ttl_facts_totals(edges.where, bucket_sec=bucket_sec)})"
    inline_legacy_selects = ", ".join(
        _inline_legacy_summary_selects(include_waterfall=True, include_ttl=True, use_hours=bucket_sec > 3600)
    )
    sql = (
        f"/* perf:ttl_waterfall */ SELECT {_waterfall_bucket_expr('bucket_start', bucket_sec)} AS bucket, "
        f"{inline_legacy_selects}, "
        "sum(component_count) AS total_requests, "
        "sum(first_byte_count) AS first_byte_requests, "
        "sum(last_byte_count) AS last_byte_requests, "
        "sum(edge_processing_sum_ms) AS edge_processing_sum_ms, "
        "sum(origin_wait_sum_ms) AS origin_wait_sum_ms, "
        "sum(origin_download_sum_ms) AS origin_download_sum_ms, "
        "sum(client_download_sum_ms) AS client_download_sum_ms, "
        "sum(ttl_lt_60s) AS ttl_lt_60s, "
        "sum(ttl_1m_1h) AS ttl_1m_1h, "
        "sum(ttl_1h_1d) AS ttl_1h_1d, "
        "sum(ttl_gt_1d) AS ttl_gt_1d "
        f"FROM {source} GROUP BY bucket ORDER BY bucket ASC"
    )
    rows = service.client.execute(sql, params)
    wf_legacy = any(int(r.get("legacy_rows") or 0) > 0 for r in rows)
    ttl_legacy = any(int(r.get("ttl_legacy_rows") or 0) > 0 for r in rows)
    if not wf_legacy and not ttl_legacy:
        return _shape_ttl_summary_rows(rows), _aggregate_waterfall_buckets(rows)
    eff_start, eff_end = _effective_proj_bounds(start_time, end_time, edges)
    range_start = ensure_utc(params["start"]) if "start" in params else None
    range_end = ensure_utc(params["end"]) if "end" in params else None
    inline_spans = _legacy_summary_spans_from_rows(
        rows,
        include_waterfall=wf_legacy,
        include_ttl=ttl_legacy,
        range_start=range_start,
        range_end=range_end,
    )
    if inline_spans is not None:
        wf_windows, ttl_windows = inline_spans
    else:
        wf_windows, ttl_windows = _legacy_summary_windows(
            service, start_time, end_time, include_waterfall=wf_legacy, include_ttl=ttl_legacy, edges=edges
        )
    wf_hybrid = wf_legacy and bool(wf_windows) and not _covers_full_window(wf_windows, eff_start, eff_end)
    ttl_hybrid = ttl_legacy and bool(ttl_windows) and not _covers_full_window(ttl_windows, eff_start, eff_end)
    wf_full = wf_legacy and not wf_hybrid
    ttl_full = ttl_legacy and not ttl_hybrid
    if wf_full or ttl_full:
        if wf_legacy and ttl_legacy:
            return _ttl_dist_and_waterfall_facts(service, start_time, end_time, {}, marker="ttl_waterfall_fallback")
        if wf_full:
            wf_rows = _waterfall_fact_rows(
                service, start_time, end_time, {}, bucket_sec=bucket_sec, marker="waterfall_fallback"
            )
            return _shape_ttl_summary_rows(rows), _aggregate_waterfall_buckets(wf_rows)
        return _ttl_dist_facts(
            service, start_time, end_time, {}, marker="ttl_dist_fallback"
        ), _aggregate_waterfall_buckets(rows)
    wf_pairs = [(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in wf_windows]
    ttl_pairs = [(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in ttl_windows]
    if wf_hybrid and ttl_hybrid:
        wf_span = sum(hi - lo for lo, hi in wf_pairs)
        ttl_span = sum(hi - lo for lo, hi in ttl_pairs)
        if wf_pairs != ttl_pairs and ttl_span > 2 * wf_span:
            with ThreadPoolExecutor(max_workers=2, thread_name_prefix="hs-perf-hyb") as pool:
                ttl_fut = pool.submit(_hybrid_ttl_dist, service, start_time, end_time, ttl_pairs, edges)
                wf_fut = pool.submit(
                    _hybrid_waterfall, service, start_time, end_time, wf_pairs, edges, bucket_sec=bucket_sec
                )
                return ttl_fut.result(), _aggregate_waterfall_buckets(wf_fut.result())
        return _hybrid_waterfall_and_ttl_dist(
            service, start_time, end_time, wf_pairs, ttl_pairs, edges, bucket_sec=bucket_sec
        )
    if wf_hybrid:
        wf_rows = _hybrid_waterfall(service, start_time, end_time, wf_pairs, edges, bucket_sec=bucket_sec)
        return _shape_ttl_summary_rows(rows), _aggregate_waterfall_buckets(wf_rows)
    return _hybrid_ttl_dist(service, start_time, end_time, ttl_pairs, edges), _aggregate_waterfall_buckets(rows)


def _waterfall(
    service: HighScaleService,
    start_time: str | None,
    end_time: str | None,
    facts_filters: Mapping[str, Any] | None,
    edges: _MinuteEdges | None,
) -> dict[str, Any]:
    bucket_sec = _waterfall_bucket_seconds(start_time, end_time)
    if facts_filters is not None:
        rows = _waterfall_fact_rows(
            service, start_time, end_time, facts_filters, bucket_sec=bucket_sec, marker="waterfall"
        )
    else:
        where, params = _where(service.service_id, "performance_summary", start_time, end_time)
        params["waterfall_semantic_version"] = _WATERFALL_MIN_SUPPORTED_VERSION
        source = f"(SELECT bucket_start, {_wf_gated_cols_sql()}, semantic_version FROM performance_minute_summary WHERE {where})"
        if edges:
            params.update(edges.params)
            source = f"({source} UNION ALL {_waterfall_facts_totals(edges.where, bucket_sec=bucket_sec)})"
        wf_legacy_selects = ", ".join(
            _inline_legacy_summary_selects(include_waterfall=True, include_ttl=False, use_hours=bucket_sec > 3600)
        )
        sql = (
            f"/* perf:waterfall */ SELECT {_waterfall_bucket_expr('bucket_start', bucket_sec)} AS bucket, "
            f"{wf_legacy_selects}, "
            "sum(component_count) AS total_requests, "
            "sum(first_byte_count) AS first_byte_requests, "
            "sum(last_byte_count) AS last_byte_requests, "
            "sum(edge_processing_sum_ms) AS edge_processing_sum_ms, "
            "sum(origin_wait_sum_ms) AS origin_wait_sum_ms, "
            "sum(origin_download_sum_ms) AS origin_download_sum_ms, "
            "sum(client_download_sum_ms) AS client_download_sum_ms "
            f"FROM {source} GROUP BY bucket ORDER BY bucket ASC"
        )
        rows = service.client.execute(sql, params)
        if any(int(r.get("legacy_rows") or 0) > 0 for r in rows):
            eff_start, eff_end = _effective_proj_bounds(start_time, end_time, edges)
            range_start = ensure_utc(params["start"]) if "start" in params else None
            range_end = ensure_utc(params["end"]) if "end" in params else None
            inline_spans = _legacy_summary_spans_from_rows(
                rows, include_waterfall=True, include_ttl=False, range_start=range_start, range_end=range_end
            )
            if inline_spans is not None:
                wf_windows, _ = inline_spans
            else:
                wf_windows, _ = _legacy_summary_windows(
                    service, start_time, end_time, include_waterfall=True, include_ttl=False, edges=edges
                )
            if wf_windows and not _covers_full_window(wf_windows, eff_start, eff_end):
                rows = _hybrid_waterfall(
                    service,
                    start_time,
                    end_time,
                    [(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in wf_windows],
                    edges,
                    bucket_sec=bucket_sec,
                )
            else:
                rows = _waterfall_fact_rows(
                    service, start_time, end_time, {}, bucket_sec=bucket_sec, marker="waterfall_fallback"
                )
    return _aggregate_waterfall_buckets(rows)


def performance_aggregates(
    service: HighScaleService,
    req: Any,
    start_time: str | None,
    end_time: str | None,
    *,
    sections: set[str] | None = None,
) -> PerformanceAggregatesResponse:
    table = request_facts_read_table()
    wanted = _ALL_SECTIONS if sections is None else sections
    filters = _active_filters(req)
    sort_by = getattr(req, "sort_by", "p50")
    sort_column = _SORT_COLUMNS.get(sort_by, "p50_ms")
    cache_key: str | None = None
    norm_start = normalize_cache_bound(start_time)
    norm_end = normalize_cache_bound(end_time)
    if _HS_PERF_CACHE_TTL > 0 and norm_start is not None and norm_end is not None:
        cache_key = service_digest_key(
            service.service_id,
            {
                "ep": "hs_performance_aggregates",
                "svc": service.service_id,
                "cid": client_cache_token(service.client),
                "s": norm_start,
                "e": norm_end,
                "f": serialize_filters_for_key(filters),
                "sb": sort_by,
                "sec": sorted(wanted),
                "t": performance_dimensions_read_table(),
                "rt": table,
            },
        )
        cached = _perf_memo.get_with_telemetry(cache_key)
        if cached is not None:
            return PerformanceAggregatesResponse.with_telemetry(**cached)
    is_real_ch = is_real_clickhouse_client(service.client)

    def _compute() -> dict[str, Any]:
        if cache_key is not None and (cached_inner := _perf_memo.get_with_telemetry(cache_key)) is not None:
            return cached_inner
        facts_filters, edges = _performance_sources(service.service_id, start_time, end_time, filters)
        facts_where_params: tuple[str, dict[str, Any]] | None = None
        if facts_filters is not None and wanted & {"top_urls", "top_asns"}:
            facts_where_params = _facts_where(
                service.service_id, start_time, end_time, filters, end_inclusive=False, table=table
            )
        trace = HighScaleSections(service.service_id, "performance")
        tasks: list[tuple[str, Any]] = []
        task_sources: dict[str, Literal["fact", "projection", "projected_fact", "mixed", "unknown"]] = {}
        default_src: Literal["fact", "projection", "projected_fact", "mixed", "unknown"] = (
            "fact" if facts_filters is not None else "mixed" if edges else "projection"
        )
        dim_wanted = [d for d, sec in (("url", "top_urls"), ("asn", "top_asns")) if sec in wanted]
        eff_start, eff_end = _effective_proj_bounds(start_time, end_time, edges)
        hourly_plan: _PerfHourlyPlan | None = None
        pre_dim_windows: dict[str, list[tuple[datetime, datetime]]] = {}
        precheck_ran = False
        if (
            is_real_ch
            and facts_where_params is None
            and dim_wanted
            and start_time is not None
            and end_time is not None
            and _valid_utc_range(eff_start, eff_end) is not None
        ):
            eff_s_dt = range_value(eff_start)
            eff_e_dt = range_value(eff_end)
            hourly_plan = trace.run(
                "hourly_plan",
                lambda: _resolve_perf_hourly_plan(service.client, service.service_id, eff_s_dt, eff_e_dt),
                source="projection",
                activity="overhead",
            )
            if hourly_plan is not None and not hourly_plan.minute_spans:
                pre_dim_windows = {d: [] for d in dim_wanted}
            else:
                pre_dim_windows = _legacy_dim_windows_cached(
                    service,
                    start_time,
                    end_time,
                    dimensions=dim_wanted,
                    edges=edges,
                    minute_spans=hourly_plan.minute_spans if hourly_plan is not None else None,
                    trace=trace,
                )
            precheck_ran = True
        legacy_pre_dims = [d for d in dim_wanted if pre_dim_windows.get(d)]
        batch_top_facts = is_real_ch and facts_where_params is not None and {"top_urls", "top_asns"} <= wanted
        batch_top_proj = (
            is_real_ch and facts_where_params is None and {"top_urls", "top_asns"} <= wanted and not legacy_pre_dims
        )
        batch_top_legacy = (
            is_real_ch
            and facts_where_params is None
            and {"top_urls", "top_asns"} <= wanted
            and legacy_pre_dims == ["url", "asn"]
        )
        batch_ttl_wf = is_real_ch and {"ttl_dist", "waterfall"} <= wanted
        if batch_top_facts and facts_where_params is not None:
            where, params = facts_where_params
            tasks.append(
                (
                    "top_dims",
                    lambda: _facts_percentile_batch(
                        service,
                        dimensions=["url", "asn"],
                        where=where,
                        params=params,
                        sort_column=sort_column,
                    ),
                )
            )
            task_sources["top_dims"] = "fact"
        elif batch_top_legacy:
            combined_wins = _collapse_legacy_windows([*pre_dim_windows["url"], *pre_dim_windows["asn"]])
            use_hybrid_batch = bool(combined_wins) and not _covers_full_window(combined_wins, eff_start, eff_end)
            epoch_pairs_batch = (
                [(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in combined_wins] if use_hybrid_batch else []
            )
            tasks.append(
                (
                    "top_dims_fallback",
                    lambda: (
                        _hybrid_dim_percentile_batch(
                            service,
                            dimensions=["url", "asn"],
                            start_time=start_time,
                            end_time=end_time,
                            sort_column=sort_column,
                            epoch_pairs=epoch_pairs_batch,
                            edges=edges,
                            hourly_plan=hourly_plan,
                        )
                        if use_hybrid_batch
                        else _facts_histogram_percentile_batch(
                            service,
                            dimensions=["url", "asn"],
                            start_time=start_time,
                            end_time=end_time,
                            sort_column=sort_column,
                        )
                    ),
                )
            )
            task_sources["top_dims_fallback"] = "fact"
        elif batch_top_proj:
            tasks.append(
                (
                    "top_dims",
                    lambda: _projection_percentile_batch(
                        service,
                        dimensions=["url", "asn"],
                        start_time=start_time,
                        end_time=end_time,
                        sort_column=sort_column,
                        edges=edges,
                        include_legacy=not precheck_ran,
                        hourly_plan=hourly_plan,
                    ),
                )
            )
        else:
            if "top_urls" in wanted:
                url_pre_wins = pre_dim_windows.get("url") or []

                def _fetch_top_urls(pre_wins: list[tuple[datetime, datetime]] = url_pre_wins) -> list[dict[str, Any]]:
                    if facts_where_params is not None:
                        where, params = facts_where_params
                        rows = _facts_percentile_rows(
                            service,
                            marker="top_urls",
                            key_expr="url",
                            where=where,
                            params=params,
                            sort_column=sort_column,
                            min_requests=_MIN_URL_REQUESTS,
                        )
                        return [shape_perf_top_url_row(row, normalize_float=True, ndigits=2) for row in rows]
                    if pre_wins:
                        use_hybrid = not _covers_full_window(pre_wins, eff_start, eff_end)
                        rows = (
                            _hybrid_dim_percentile_rows(
                                service,
                                marker="top_urls_fallback",
                                dimension="url",
                                start_time=start_time,
                                end_time=end_time,
                                sort_column=sort_column,
                                min_requests=_MIN_URL_REQUESTS,
                                epoch_pairs=[(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in pre_wins],
                                edges=edges,
                                hourly_plan=hourly_plan,
                            )
                            if use_hybrid
                            else _facts_histogram_percentile_rows(
                                service,
                                marker="top_urls_fallback",
                                dimension="url",
                                start_time=start_time,
                                end_time=end_time,
                                sort_column=sort_column,
                                min_requests=_MIN_URL_REQUESTS,
                            )
                        )
                        return [shape_perf_top_url_row(row, normalize_float=True, ndigits=2) for row in rows]
                    rows = _projection_percentile_rows(
                        service,
                        marker="top_urls",
                        dimension="url",
                        edges=edges,
                        start_time=start_time,
                        end_time=end_time,
                        sort_column=sort_column,
                        min_requests=_MIN_URL_REQUESTS,
                        fallback_to_facts=not batch_top_proj,
                        hourly_plan=hourly_plan,
                    )
                    if batch_top_proj:
                        return rows
                    return [shape_perf_top_url_row(row, normalize_float=True, ndigits=2) for row in rows]

                tasks.append(("top_urls", _fetch_top_urls))
                if url_pre_wins:
                    task_sources["top_urls"] = "fact"
            if "top_asns" in wanted:
                asn_pre_wins = pre_dim_windows.get("asn") or []

                def _fetch_top_asns(pre_wins: list[tuple[datetime, datetime]] = asn_pre_wins) -> list[dict[str, Any]]:
                    if facts_where_params is not None:
                        where, params = facts_where_params
                        return _facts_percentile_rows(
                            service,
                            marker="top_asns",
                            key_expr=_asn_key_expr(table),
                            where=where,
                            params=params,
                            sort_column=sort_column,
                            min_requests=_MIN_ASN_REQUESTS,
                            table=table,
                        )
                    if pre_wins:
                        use_hybrid = not _covers_full_window(pre_wins, eff_start, eff_end)
                        return (
                            _hybrid_dim_percentile_rows(
                                service,
                                marker="top_asns_fallback",
                                dimension="asn",
                                start_time=start_time,
                                end_time=end_time,
                                sort_column=sort_column,
                                min_requests=_MIN_ASN_REQUESTS,
                                epoch_pairs=[(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in pre_wins],
                                edges=edges,
                                hourly_plan=hourly_plan,
                            )
                            if use_hybrid
                            else _facts_histogram_percentile_rows(
                                service,
                                marker="top_asns_fallback",
                                dimension="asn",
                                start_time=start_time,
                                end_time=end_time,
                                sort_column=sort_column,
                                min_requests=_MIN_ASN_REQUESTS,
                            )
                        )
                    return _projection_percentile_rows(
                        service,
                        marker="top_asns",
                        dimension="asn",
                        edges=edges,
                        start_time=start_time,
                        end_time=end_time,
                        sort_column=sort_column,
                        min_requests=_MIN_ASN_REQUESTS,
                        fallback_to_facts=not batch_top_proj,
                        hourly_plan=hourly_plan,
                    )

                tasks.append(("top_asns", _fetch_top_asns))
                if asn_pre_wins:
                    task_sources["top_asns"] = "fact"
        if batch_ttl_wf:
            tasks.append(
                (
                    "ttl_waterfall",
                    (lambda ff=facts_filters: _ttl_dist_and_waterfall_facts(service, start_time, end_time, ff))
                    if facts_filters is not None
                    else (lambda: _waterfall_and_ttl_dist_summary(service, start_time, end_time, edges)),
                )
            )
        else:
            if "ttl_dist" in wanted:
                tasks.append(("ttl_dist", lambda: _ttl_dist(service, start_time, end_time, facts_filters, edges)))
            if "waterfall" in wanted:
                tasks.append(("waterfall", lambda: _waterfall(service, start_time, end_time, facts_filters, edges)))
        if "scatter" in wanted:
            result_has_scatter = True
        else:
            result_has_scatter = False
        result = trace.run_parallel(tasks, source=lambda key: task_sources.get(key, default_src))
        if result_has_scatter:
            result["scatter"] = []
        if batch_top_legacy and "top_dims_fallback" in result:
            grouped = result.pop("top_dims_fallback")
            result["top_urls"] = [
                shape_perf_top_url_row(row, normalize_float=True, ndigits=2) for row in grouped.get("url", [])
            ]
            result["top_asns"] = grouped.get("asn", [])
        elif batch_top_facts and "top_dims" in result:
            grouped = result.pop("top_dims")
            result["top_urls"] = [
                shape_perf_top_url_row(row, normalize_float=True, ndigits=2) for row in grouped.get("url", [])
            ]
            result["top_asns"] = grouped.get("asn", [])
        elif batch_top_proj:
            grouped_proj = result.pop("top_dims", {})
            url_rows = grouped_proj.get("url", [])
            asn_rows = grouped_proj.get("asn", [])
            legacy_dims = [
                dim
                for dim, dim_rows in (("url", url_rows), ("asn", asn_rows))
                if dim_rows and int(dim_rows[0].get("legacy_rows") or 0) > 0
            ]
            if legacy_dims:
                eff_start, eff_end = _effective_proj_bounds(start_time, end_time, edges)
                inline_windows = _inline_legacy_dim_spans(
                    {"url": url_rows, "asn": asn_rows}, legacy_dims, start_time, end_time, edges
                )
                if inline_windows is not None:
                    windows = inline_windows
                else:
                    windows = trace.run(
                        "legacy_windows",
                        lambda: _legacy_dim_windows(service, start_time, end_time, dimensions=legacy_dims, edges=edges),
                        source="projection",
                        activity="overhead",
                    )
                use_hybrid = bool(windows) and not _covers_full_window(windows, eff_start, eff_end)
                epoch_pairs = [(int(lo.timestamp()), int(hi.timestamp())) for lo, hi in windows] if use_hybrid else []
                if len(legacy_dims) >= 2:
                    grouped = trace.run(
                        "top_dims_fallback",
                        lambda: (
                            _hybrid_dim_percentile_batch(
                                service,
                                dimensions=legacy_dims,
                                start_time=start_time,
                                end_time=end_time,
                                sort_column=sort_column,
                                epoch_pairs=epoch_pairs,
                                edges=edges,
                                hourly_plan=hourly_plan,
                            )
                            if use_hybrid
                            else _facts_histogram_percentile_batch(
                                service,
                                dimensions=legacy_dims,
                                start_time=start_time,
                                end_time=end_time,
                                sort_column=sort_column,
                            )
                        ),
                        source="fact",
                    )
                    url_rows = grouped.get("url", [])
                    asn_rows = grouped.get("asn", [])
                elif legacy_dims == ["url"]:
                    url_rows = trace.run(
                        "top_urls_fallback",
                        lambda: (
                            _hybrid_dim_percentile_rows(
                                service,
                                marker="top_urls_fallback",
                                dimension="url",
                                start_time=start_time,
                                end_time=end_time,
                                sort_column=sort_column,
                                min_requests=_MIN_URL_REQUESTS,
                                epoch_pairs=epoch_pairs,
                                edges=edges,
                                hourly_plan=hourly_plan,
                            )
                            if use_hybrid
                            else _facts_histogram_percentile_rows(
                                service,
                                marker="top_urls_fallback",
                                dimension="url",
                                start_time=start_time,
                                end_time=end_time,
                                sort_column=sort_column,
                                min_requests=_MIN_URL_REQUESTS,
                            )
                        ),
                        source="fact",
                    )
                elif legacy_dims == ["asn"]:
                    asn_rows = trace.run(
                        "top_asns_fallback",
                        lambda: (
                            _hybrid_dim_percentile_rows(
                                service,
                                marker="top_asns_fallback",
                                dimension="asn",
                                start_time=start_time,
                                end_time=end_time,
                                sort_column=sort_column,
                                min_requests=_MIN_ASN_REQUESTS,
                                epoch_pairs=epoch_pairs,
                                edges=edges,
                                hourly_plan=hourly_plan,
                            )
                            if use_hybrid
                            else _facts_histogram_percentile_rows(
                                service,
                                marker="top_asns_fallback",
                                dimension="asn",
                                start_time=start_time,
                                end_time=end_time,
                                sort_column=sort_column,
                                min_requests=_MIN_ASN_REQUESTS,
                            )
                        ),
                        source="fact",
                    )
            result["top_urls"] = [shape_perf_top_url_row(row, normalize_float=True, ndigits=2) for row in url_rows]
            result["top_asns"] = asn_rows
        if batch_ttl_wf and "ttl_waterfall" in result:
            result["ttl_dist"], result["waterfall"] = result.pop("ttl_waterfall")
        if "top_asns" in result:
            result["top_asns"] = trace.run(
                "asn_labels", lambda: _asn_rows(service, result["top_asns"]), activity="overhead"
            )
        payload = {**result, "_approx": facts_filters is None, "section_timings": trace.timings()}
        if cache_key is not None:
            _perf_memo.put(cache_key, payload)
        return payload

    if is_real_ch and cache_key is not None:
        return PerformanceAggregatesResponse.with_telemetry(**_perf_memo.coalesce(f"hs_perf_agg:{cache_key}", _compute))
    return PerformanceAggregatesResponse.with_telemetry(
        **_perf_memo.result(_compute(), state="miss" if cache_key is not None else "bypass")
    )


def _agg_dim_top_query(
    client: Any,
    service_id: str,
    *,
    tag: str,
    dimension: str,
    alias: str,
    limit: int,
    order_by: str,
    start_dt: datetime | None,
    end_dt: datetime | None,
    raw_edge_sql_fn: Any = None,
) -> tuple[str, dict[str, Any]]:
    from backend.high_scale.aggregate_query import (
        can_use_hourly_rollup,
        hourly_rollup_params,
        hourly_rollup_sql,
    )

    agg_table = request_aggregates_read_table()
    agg_params: dict[str, Any] = {"service_id": service_id}
    edges: tuple[tuple[datetime, datetime], ...] = ()
    int_start = start_dt
    int_end = end_dt
    if start_dt is not None and end_dt is not None:
        int_start, int_end, edges = split_minute_window(start_dt, end_dt)
        agg_params["start"] = int_start
        agg_params["end"] = int_end
    else:
        if start_dt is not None:
            agg_params["start"] = start_dt
        if end_dt is not None:
            agg_params["end"] = end_dt

    hourly_bounds = (
        can_use_hourly_rollup(client, "request", int_start, int_end)
        if int_start is not None and int_end is not None and int_start < int_end
        else None
    )
    if hourly_bounds is not None and int_start is not None and int_end is not None:
        h_start, h_end = hourly_bounds
        agg_edge_parts: list[str] = []
        if int_start < h_start:
            agg_edge_parts.append("(bucket_start >= {start:DateTime64(3)} AND bucket_start < {h_start:DateTime64(3)})")
        if h_end < int_end:
            agg_edge_parts.append("(bucket_start >= {h_end:DateTime64(3)} AND bucket_start < {end:DateTime64(3)})")
        union_sql = hourly_rollup_sql(
            client,
            service_id,
            select=f"value AS {alias}, sum(request_count) AS cnt",
            where=f"dimension='{dimension}' AND value != ''",
            group_by=alias,
        )
        if agg_edge_parts:
            union_sql += (
                f" UNION ALL SELECT value AS {alias}, sum(request_count) AS cnt FROM {agg_table} "
                f"WHERE service_id={{service_id:String}} AND dimension='{dimension}' AND value != '' "
                f"AND ({' OR '.join(agg_edge_parts)}) AND {visible_publication_fence_sql('request_aggregate')} "
                f"GROUP BY {alias}"
            )
        agg_params.update(hourly_rollup_params(h_start, h_end))
    else:
        agg_clauses = [
            "service_id={service_id:String}",
            visible_publication_fence_sql("request_aggregate"),
            f"dimension='{dimension}'",
            "value != ''",
        ]
        if int_start is not None:
            agg_clauses.append("bucket_start >= {start:DateTime64(3)}")
        if int_end is not None:
            agg_clauses.append("bucket_start < {end:DateTime64(3)}")
        union_sql = (
            f"SELECT value AS {alias}, sum(request_count) AS cnt FROM {agg_table} "
            f"WHERE {' AND '.join(agg_clauses)} GROUP BY {alias}"
        )

    if edges and callable(raw_edge_sql_fn):
        edge_parts: list[str] = []
        for idx, (lo, hi) in enumerate(edges):
            lo_k, hi_k = f"edge_{idx}_s", f"edge_{idx}_e"
            agg_params[lo_k] = lo
            agg_params[hi_k] = hi
            edge_parts.append(
                f"(event_timestamp >= {{{lo_k}:DateTime64(3)}} AND event_timestamp < {{{hi_k}:DateTime64(3)}})"
            )
        edge_clause = edge_parts[0] if len(edge_parts) == 1 else f"({' OR '.join(edge_parts)})"
        raw_edge_sql = raw_edge_sql_fn(edge_clause)
        sql = (
            f"/* {tag} */ SELECT {alias}, sum(cnt) AS cnt FROM ({union_sql} UNION ALL {raw_edge_sql}) "
            f"GROUP BY {alias} ORDER BY {order_by} LIMIT {limit}"
        )
        return sql, agg_params
    if hourly_bounds is not None:
        sql = (
            f"/* {tag} */ SELECT {alias}, sum(cnt) AS cnt FROM ({union_sql}) "
            f"GROUP BY {alias} ORDER BY {order_by} LIMIT {limit}"
        )
        return sql, agg_params
    sql = f"/* {tag} */ {union_sql} ORDER BY {order_by} LIMIT {limit}"
    return sql, agg_params


def value_summary(
    service: HighScaleService,
    req: Any,
    start_time: str | None,
    end_time: str | None,
    *,
    sections: set[str] | None = None,
) -> ValueSummaryResponse:
    from backend.repositories import value as value_repo
    from backend.repositories.value import (
        _shape_caching_and_overview_buckets,
        _shape_raw_network_buckets,
    )
    from backend.utils.date_utils import parse_iso_utc, safe_iso

    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    use_value_rollup = value_rollup_read_enabled()
    wanted = sections or {"overview", "caching", "security", "bots", "performance", "network", "io"}
    filters = _active_filters(req)
    chart_interval = getattr(req, "chart_interval", "1 day") or "1 day"
    bucket_sec = max(60, chart_interval_seconds(chart_interval, default=86400))
    norm_start = normalize_cache_bound(start_time)
    norm_end = normalize_cache_bound(end_time)
    cache_key: str | None = None
    if _HS_PERF_CACHE_TTL > 0 and norm_start is not None and norm_end is not None:
        key_payload: dict[str, Any] = {
            "ep": "hs_value_summary",
            "svc": service.service_id,
            "cid": client_cache_token(service.client),
            "s": norm_start,
            "e": norm_end,
            "f": serialize_filters_for_key(filters),
            "ci": chart_interval,
            "sec": sorted(wanted),
            "rt": table,
        }
        if use_value_rollup:
            key_payload["vt"] = VALUE_SUMMARY_TABLE
        if not filters and ({"security", "bots"} & wanted):
            key_payload["t"] = request_aggregates_read_table()
        cache_key = service_digest_key(service.service_id, key_payload)

    is_real_ch = is_real_clickhouse_client(service.client)

    def _compute() -> dict[str, Any]:
        trace = HighScaleSections(service.service_id, "value_summary")
        filter_sql, filter_params = _build_clickhouse_filters(filters, service_id=service.service_id, table=table)
        pub_fence = visible_publication_fence_sql("request", table=table)
        prewhere_clauses = ["service_id={service_id:String}"]
        params: dict[str, Any] = {"service_id": service.service_id, **filter_params}
        req_s_bound, req_e_bound = range_value(start_time), range_value(end_time)
        if req_s_bound is not None:
            prewhere_clauses.append("event_timestamp >= {start:DateTime64(3)}")
            params["start"] = req_s_bound
        if req_e_bound is not None:
            prewhere_clauses.append("event_timestamp < {end:DateTime64(3)}")
            params["end"] = req_e_bound
        eff_pub_fence = (
            service.client.rewrite_publication_fence(pub_fence, params)
            if is_real_ch and hasattr(service.client, "rewrite_publication_fence")
            else pub_fence
        )
        bucket_prewhere_clauses = list(prewhere_clauses)
        bucket_where_parts = [filter_sql] if filter_sql != "1=1" else []
        if not has_non_publication_subquery(eff_pub_fence):
            bucket_prewhere_clauses.append(eff_pub_fence)
        else:
            bucket_where_parts.append(eff_pub_fence)
        bucket_prewhere = " AND ".join(bucket_prewhere_clauses)
        bucket_where_clause = f" WHERE {' AND '.join(bucket_where_parts)}" if bucket_where_parts else ""
        where = " AND ".join([prewhere_clauses[0], pub_fence, filter_sql, *prewhere_clauses[1:]])
        ready_cf_fn = getattr(service.client, "_ready_materialized_cf_keys", None) if is_real_ch else None
        ready_cf_keys = (ready_cf_fn(table=table) if is_v2 else ready_cf_fn()) if callable(ready_cf_fn) else frozenset()

        def _single_cf_or_coalesce(first: str, second: str) -> str:
            if is_real_ch:
                has_first = first in ready_cf_keys
                has_second = second in ready_cf_keys
                if has_first != has_second:
                    return f"custom_fields['{first if has_first else second}']"
            return f"coalesce(nullIf(custom_fields['{first}'], ''), custom_fields['{second}'])"

        if is_v2:
            shield_cond = "(ifNull(`_cf_is_shield`, 0) = 1 OR ifNull(`_cf_edge`, 1) = 0)"
            waf_cond = "ifNull(`_cf_waf`, 0) = 1"
            bytes_expr = "ifNull(toInt64(coalesce(`_cf_resp_bytes`, `_cf_bytes`)), 0)"
            ssl_expr = "multiIf(`_cf_is_ssl` = 1, 'true', `_cf_is_ssl` = 0, 'false', '')"
            ipv6_expr = "multiIf(coalesce(`_cf_is_ipv6`, `_cf_ipv6`) = 1, 'true', coalesce(`_cf_is_ipv6`, `_cf_ipv6`) = 0, 'false', '')"
            waf_blocked_cond = "_is_waf AND `_cf_waf_resp` = 406"
            waf_not_blocked_cond = "_is_waf AND ifNull(`_cf_waf_resp`, 0) != 406"
            waf_passed_resp_cond = "_is_waf AND `_cf_waf_resp` = 200"
            waf_sample_cond = "isNotNull(`_cf_waf`)"
        else:
            has_is_shield = is_real_ch and "is_shield" in ready_cf_keys
            has_edge = is_real_ch and "edge" in ready_cf_keys
            if has_is_shield and not has_edge:
                shield_cond = "lower(custom_fields['is_shield']) IN ('true', '1')"
            elif has_edge and not has_is_shield:
                shield_cond = "lower(custom_fields['edge']) IN ('false', '0')"
            else:
                shield_cond = "(lower(custom_fields['is_shield']) IN ('true', '1') OR lower(custom_fields['edge']) IN ('false', '0'))"
            waf_cond = "lower(custom_fields['waf']) IN ('1', 'true')"
            bytes_expr = f"toInt64OrZero({_single_cf_or_coalesce('resp_bytes', 'bytes')})"
            ssl_expr = "lower(custom_fields['is_ssl'])"
            ipv6_expr = _single_cf_or_coalesce("is_ipv6", "ipv6")
            waf_blocked_cond = "_is_waf AND custom_fields['waf_resp'] = '406'"
            waf_not_blocked_cond = "_is_waf AND custom_fields['waf_resp'] != '406'"
            waf_passed_resp_cond = "_is_waf AND custom_fields['waf_resp'] = '200'"
            waf_sample_cond = "custom_fields['waf'] != '' AND custom_fields['waf'] != '-'"
        _info_waf_exact = (
            "'bot-analysis', 'datacenter', 'site-flagged-ip', 'tor-exit', 'corporate-proxy', "
            "'residential-proxy', 'public-proxy', 'vpn', 'verified-bot', 'suspected-bot', 'suspected-bad-bot'"
        )
        _info_waf_prefix_re = "^(verified-bot|suspected-(bad-)?bot|site)[.][a-z0-9_.-]+$"
        _has_attack_waf_sig = (
            f"if(custom_fields['waf_sig'] IN ({_info_waf_exact}), 0, "
            f"arrayExists(x -> x != '' AND x NOT IN ({_info_waf_exact}) "
            f"AND NOT match(x, '{_info_waf_prefix_re}'), "
            "arrayMap(t -> lower(trim(BOTH ' \\t\\n\\v\\f\\r' FROM t)), splitByChar(',', custom_fields['waf_sig']))))"
        )
        proto_expr = f"upper(trimBoth({_single_cf_or_coalesce('proto', 'protocol')}))"
        tls_expr = f"lower(trimBoth({_single_cf_or_coalesce('tls_version', 'tls')}))"

        need_cache = bool({"overview", "caching", "performance"} & wanted)
        need_bytes = bool({"overview", "caching"} & wanted)
        need_shield = "caching" in wanted
        need_elapsed = bool({"overview", "performance"} & wanted)
        need_waf_basic = bool({"overview", "security", "bots"} & wanted)
        need_waf_threats = "overview" in wanted
        need_waf_detail = "security" in wanted
        need_waf_sig_cnt = bool({"security", "bots"} & wanted)
        need_network = "network" in wanted
        need_bots_inline = is_real_ch and "bots" in wanted
        fold_p99 = is_real_ch and "performance" in wanted
        skip_combined_buckets = wanted == {"io"}

        req_start_dt = parse_iso_utc(start_time) if start_time else None
        req_end_dt = parse_iso_utc(end_time) if end_time else None
        # Fetch hourly buckets when chart_interval > 1h so hour-aligned Fastly Platform Metrics
        # windows reuse the single combined_buckets scan instead of issuing a second full scan.
        use_hourly_for_reported = (
            "overview" in wanted
            and not filters
            and need_bytes
            and bucket_sec > 3600
            and req_start_dt is not None
            and req_end_dt is not None
            and 0 < (req_end_dt - req_start_dt).total_seconds() <= 31 * 86400
        )
        query_bucket_sec = 3600 if use_hourly_for_reported else bucket_sec

        def _exec_reported_window_raw(reported: dict[str, Any]) -> dict[str, Any]:
            w_prewhere_clauses = ["service_id={service_id:String}"]
            w_params: dict[str, Any] = {"service_id": service.service_id}
            w_s, w_e = range_value(reported["window_start"]), range_value(reported["window_end"])
            if w_s is not None:
                w_prewhere_clauses.append("event_timestamp >= {start:DateTime64(3)}")
                w_params["start"] = w_s
            if w_e is not None:
                w_prewhere_clauses.append("event_timestamp < {end:DateTime64(3)}")
                w_params["end"] = w_e
            w_pub_fence = (
                service.client.rewrite_publication_fence(pub_fence, w_params)
                if is_real_ch and hasattr(service.client, "rewrite_publication_fence")
                else pub_fence
            )
            if not has_non_publication_subquery(w_pub_fence):
                w_prewhere_clauses.append(w_pub_fence)
                w_where_clause = ""
            else:
                w_where_clause = f" WHERE {w_pub_fence}"
            w_rows = service.client.execute(
                f"/* value:fastly_reported_window */ SELECT count() AS requests, "
                f"sum({bytes_expr}) AS bandwidth_bytes FROM {table} "
                f"PREWHERE {' AND '.join(w_prewhere_clauses)}{w_where_clause}",
                w_params,
            )
            return w_rows[0] if w_rows else {}

        def _exec_reported_window_rollup(rep_s: datetime, rep_e: datetime) -> dict[str, Any]:
            w_params: dict[str, Any] = {"service_id": service.service_id, "start": rep_s, "end": rep_e}
            w_rows = service.client.execute(
                f"/* value:fastly_reported_window */ SELECT "
                f"sum(if(semantic_version >= {VALUE_SUMMARY_SEMANTIC_VERSION}, w_requests, toFloat64(requests))) AS requests, "
                f"sum(if(semantic_version >= {VALUE_SUMMARY_SEMANTIC_VERSION}, w_total_bytes, toFloat64(total_bytes))) AS bandwidth_bytes "
                f"FROM {VALUE_SUMMARY_TABLE} "
                f"WHERE service_id={{service_id:String}} AND {visible_publication_fence_sql('value_summary')} "
                "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)}",
                w_params,
            )
            return w_rows[0] if w_rows else {}

        def _fetch_fastly_reported() -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
            try:
                coverage_end = getattr(service.watermark_for("request"), "coverage_end", None)
                reported = value_repo.fetch_fastly_reported(
                    service.service_id, start_time, end_time, coverage_end=coverage_end
                )
            except Exception:
                logger.warning("Fastly-reported stats unavailable for %s", service.service_id, exc_info=True)
                return None, None
            if reported is None:
                return None, None
            rep_start_dt = parse_iso_utc(reported.get("window_start")) if reported.get("window_start") else None
            rep_end_dt = parse_iso_utc(reported.get("window_end")) if reported.get("window_end") else None
            if (
                need_bytes
                and req_start_dt is not None
                and req_end_dt is not None
                and rep_start_dt is not None
                and rep_end_dt is not None
            ):
                if rep_start_dt == req_start_dt and rep_end_dt == req_end_dt:
                    return reported, None
                if (
                    query_bucket_sec <= 3600
                    and req_start_dt <= rep_start_dt < rep_end_dt <= req_end_dt
                    and (use_hourly_for_reported or is_real_ch or int(req_start_dt.timestamp()) % query_bucket_sec == 0)
                    and int(rep_start_dt.timestamp()) % query_bucket_sec == 0
                    and int(rep_end_dt.timestamp()) % query_bucket_sec == 0
                ):
                    return reported, {"_from_buckets": (rep_start_dt, rep_end_dt)}
            if use_value_rollup and is_real_ch and not filters and rep_start_dt is not None and rep_end_dt is not None:
                return reported, {"_deferred_window": (rep_start_dt, rep_end_dt)}
            return reported, trace.run(
                "fastly_reported_window",
                lambda: _exec_reported_window_raw(reported),
                source="fact",
            )

        reported_future: Future[tuple[dict[str, Any] | None, dict[str, Any] | None]] | None = None
        if "overview" in wanted and not filters:
            stats_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="hs-val-stats")
            reported_future = trace.submit(
                stats_pool, "fastly_reported_stats", _fetch_fastly_reported, activity="overhead"
            )
            stats_pool.shutdown(wait=False)

        def _run_bucket_scan(
            *,
            prewhere_sql: str | None = None,
            where_clause: str | None = None,
            scan_params: dict[str, Any] | None = None,
            for_rollup_edge: bool = False,
        ) -> list[dict[str, Any]]:
            p = "_" if need_cache else ""
            eff_prewhere = bucket_prewhere if prewhere_sql is None else prewhere_sql
            eff_where = bucket_where_clause if where_clause is None else where_clause
            eff_params = params if scan_params is None else scan_params
            tag = "value:rollup_edges" if for_rollup_edge else "value:combined_buckets"
            inner_with: list[str] = []
            if for_rollup_edge:
                inner_with.append(f"{_sample_weight_expr(table)} AS _sample_weight")
            inner_cols = [
                f"toDateTime(intDiv(toUInt32(event_timestamp), {query_bucket_sec}) * {query_bucket_sec}, 'UTC') AS bucket",
            ]
            outer_with: list[str] = []
            outer_cols: list[str] = ["bucket", "sum(_rows) AS total"]
            row_w_agg = "sum(_sample_weight)" if for_rollup_edge else "count()"
            sum_if_w = (
                (lambda cond: f"sumIf(_sample_weight, {cond})")
                if for_rollup_edge
                else (lambda cond: f"countIf({cond})")
            )
            if need_cache:
                inner_cols.extend([f"{_CACHE} AS _cache_raw", f"{row_w_agg} AS _rows"])
                cache_base_expr = ch_base_state("_cache_raw")
                cache_base_col = "_cache_base"

                def _cache_pred(*outcomes: Outcome) -> str:
                    return ch_outcome_in("_cache_raw", *outcomes).replace(cache_base_expr, cache_base_col)

                cache_hit = _cache_pred("hit")
                cache_miss = _cache_pred("miss")
                cache_pass = _cache_pred("pass")
                cache_synth = _cache_pred("synthetic")
                outer_with.extend(
                    [
                        f"{cache_base_expr} AS {cache_base_col}",
                        f"{cache_hit} AS _is_hit",
                        f"{cache_miss} AS _is_miss",
                        f"{cache_pass} AS _is_pass",
                        f"{cache_synth} AS _is_synth",
                    ]
                )
                outer_cols.extend(
                    [
                        "sumIf(_rows, _is_hit) AS hit_cnt",
                        "sumIf(_rows, _is_miss) AS miss_cnt",
                        "sumIf(_rows, _is_pass) AS pass_cnt",
                        "sumIf(_rows, _is_synth) AS synth_cnt",
                    ]
                )
            else:
                inner_cols.append(f"{row_w_agg} AS total")
            if need_bytes:
                outer_with.append(f"{_cache_pred('miss', 'pass', 'error')} AS _is_origin")
                bytes_agg = f"sum({bytes_expr} * _sample_weight)" if for_rollup_edge else f"sum({bytes_expr})"
                inner_cols.append(f"{bytes_agg} AS _sum_bytes")
                outer_cols.extend(
                    [
                        "sumIf(_sum_bytes, _is_hit) AS bandwidth_saved",
                        "sum(_sum_bytes) AS total_bytes",
                        "sumIf(_rows, _is_origin) AS origin_cnt",
                    ]
                )
            if need_shield:
                cache_ratio_num, cache_ratio_den = ch_ratio_predicates("hit_ratio", "_cache_raw")
                shield_num_raw = cache_ratio_num.replace(cache_base_expr, cache_base_col)
                shield_den_raw = cache_ratio_den.replace(cache_base_expr, cache_base_col)
                shield_num_expr = "_is_hit" if shield_num_raw == cache_hit else shield_num_raw
                shield_den_expr = (
                    "(_is_hit OR _is_miss)" if shield_den_raw == _cache_pred("hit", "miss") else shield_den_raw
                )
                inner_cols.append(f"{sum_if_w(shield_cond)} AS _shield_rows")
                outer_cols.extend(
                    [
                        f"sumIf(_shield_rows, {shield_num_expr}) AS shield_hit",
                        f"sumIf(_shield_rows, {shield_den_expr}) AS shield_cacheable",
                    ]
                )
            if need_waf_threats or need_waf_detail:
                inner_with.append(f"({waf_cond}) AS _is_waf")
                if need_cache:
                    inner_cols.append(f"{sum_if_w(waf_blocked_cond)} AS {p}waf_blocked")
                    if need_waf_threats and not for_rollup_edge:
                        outer_cols.append("sum(_waf_blocked) AS threats_cnt")
                elif need_waf_detail:
                    inner_cols.append(f"{sum_if_w(waf_blocked_cond)} AS waf_blocked")
                    if need_waf_threats and not for_rollup_edge:
                        inner_cols.append("waf_blocked AS threats_cnt")
                else:
                    inner_cols.append(
                        f"{sum_if_w(waf_blocked_cond)} AS {'waf_blocked' if for_rollup_edge else 'threats_cnt'}"
                    )
            if need_waf_basic:
                inner_cols.append(f"{sum_if_w(waf_sample_cond)} AS {p}waf_sample_cnt")
                if need_cache:
                    outer_cols.append("sum(_waf_sample_cnt) AS waf_sample_cnt")
            if need_elapsed:
                inner_with.append(f"{_elapsed_us_expr(table)} AS _elapsed_us")
                el_sum = (
                    "sumIf(_elapsed_us * _sample_weight, _elapsed_us IS NOT NULL)"
                    if for_rollup_edge
                    else "sum(_elapsed_us)"
                )
                el_cnt = "sumIf(_sample_weight, _elapsed_us IS NOT NULL)" if for_rollup_edge else "count(_elapsed_us)"
                inner_cols.extend(
                    [
                        f"{el_sum} AS _sum_elapsed",
                        f"{el_cnt} AS _cnt_elapsed",
                    ]
                )
                outer_cols.extend(
                    [
                        "sumIf(_sum_elapsed, _is_hit) AS sum_hit_elapsed",
                        "sumIf(_cnt_elapsed, _is_hit) AS cnt_hit_elapsed",
                        "sumIf(_sum_elapsed, _is_miss) AS sum_miss_elapsed",
                        "sumIf(_cnt_elapsed, _is_miss) AS cnt_miss_elapsed",
                    ]
                )
            if need_waf_detail:
                inner_with.append(
                    f"if({waf_not_blocked_cond} AND custom_fields['waf_sig'] != '', "
                    f"{_has_attack_waf_sig}, 0) AS _has_atk_sig"
                )
                inner_cols.extend(
                    [
                        f"{sum_if_w('_is_waf')} AS {p}waf_inspected",
                        f"{sum_if_w(f'{waf_not_blocked_cond} AND _has_atk_sig')} AS {p}waf_logged",
                        f"{sum_if_w(f'{waf_passed_resp_cond} AND NOT _has_atk_sig')} AS {p}waf_passed",
                    ]
                )
                if need_cache:
                    outer_cols.extend(
                        [
                            "sum(_waf_inspected) AS waf_inspected",
                            "sum(_waf_blocked) AS waf_blocked",
                            "sum(_waf_logged) AS waf_logged",
                            "sum(_waf_passed) AS waf_passed",
                        ]
                    )
            elif for_rollup_edge and need_waf_threats and need_cache:
                outer_cols.append("sum(_waf_blocked) AS waf_blocked")
            if need_waf_sig_cnt:
                waf_sig_nonempty = "custom_fields['waf_sig'] != ''"
                inner_cols.append(f"{sum_if_w(waf_sig_nonempty)} AS {p}waf_sig_cnt")
                if need_cache:
                    outer_cols.append("sum(_waf_sig_cnt) AS waf_sig_cnt")
            if need_network:
                inner_with.extend(
                    [
                        f"{proto_expr} AS _proto",
                        f"{tls_expr} AS _tls",
                        f"{ssl_expr} AS _ssl",
                        f"lower({ipv6_expr}) AS _ipv6",
                    ]
                )
                proto_ok = "_proto NOT IN ('', '-', 'NULL')"
                proto_h3 = "_proto IN ('3.0', '3', 'HTTP/3', 'HTTP/3.0', 'H3')"
                proto_h2 = "_proto IN ('2.0', '2', 'HTTP/2', 'HTTP/2.0', 'H2')"
                proto_h11 = "_proto IN ('1.1', 'HTTP/1.1')"
                tls_sample = "_ssl IN ('true', '1', 'false', '0') OR _tls NOT IN ('', '-', 'null')"
                tls_yes = "_ssl IN ('true', '1') OR (_ssl NOT IN ('false', '0') AND _tls NOT IN ('', '-', 'null'))"
                ipv6_yes = "_ipv6 IN ('true', '1')"
                ipv6_sample = "_ipv6 IN ('true', '1', 'false', '0')"
                inner_cols.extend(
                    [
                        f"{sum_if_w(proto_ok)} AS {p}proto_sample_cnt",
                        f"{sum_if_w(proto_h3)} AS {p}http3_cnt",
                        f"{sum_if_w(proto_h2)} AS {p}h2_cnt",
                        f"{sum_if_w(proto_h11)} AS {p}h11_cnt",
                        f"{sum_if_w(tls_sample)} AS {p}tls_sample_cnt",
                        f"{sum_if_w(tls_yes)} AS {p}tls_cnt",
                        f"{sum_if_w(ipv6_yes)} AS {p}ipv6_cnt",
                        f"{sum_if_w(ipv6_sample)} AS {p}ipv6_sample_cnt",
                    ]
                )
                if need_cache:
                    outer_cols.extend(
                        [
                            "sum(_proto_sample_cnt) AS proto_sample_cnt",
                            "sum(_http3_cnt) AS http3_cnt",
                            "sum(_h2_cnt) AS h2_cnt",
                            "sum(_h11_cnt) AS h11_cnt",
                            *([] if for_rollup_edge else ["total - http3_cnt - h2_cnt - h11_cnt AS other_proto_cnt"]),
                            "sum(_tls_sample_cnt) AS tls_sample_cnt",
                            "sum(_tls_cnt) AS tls_cnt",
                            "sum(_ipv6_cnt) AS ipv6_cnt",
                            "sum(_ipv6_sample_cnt) AS ipv6_sample_cnt",
                        ]
                    )
                elif not for_rollup_edge:
                    inner_cols.append("total - http3_cnt - h2_cnt - h11_cnt AS other_proto_cnt")
            if need_bots_inline:
                bot_cond = "custom_fields['_bot_name'] != ''"
                ver_bot_cond = "custom_fields['waf_sig'] != '' AND positionCaseInsensitive(custom_fields['waf_sig'], 'VERIFIED-BOT.') > 0"
                ua_cond = "custom_fields['ua'] != ''"
                inner_cols.extend(
                    [
                        f"{sum_if_w(bot_cond)} AS {p}bot_requests",
                        f"{sum_if_w(ver_bot_cond)} AS {p}verified_bots",
                        f"{sum_if_w(ua_cond)} AS {p}ua_cnt",
                    ]
                )
                if need_cache:
                    outer_cols.extend(
                        [
                            "sum(_bot_requests) AS bot_requests",
                            "sum(_verified_bots) AS verified_bots",
                            "sum(_ua_cnt) AS ua_cnt",
                        ]
                    )
            if fold_p99 and not for_rollup_edge:
                inner_cols.append("quantileTDigestState(0.99)(_elapsed_us) AS _p99_state")
            inner_with_sql = f"WITH {', '.join(inner_with)} " if inner_with else ""
            if need_cache:
                inner_sql = (
                    f"{inner_with_sql}SELECT {', '.join(inner_cols)} "
                    f"FROM {table} PREWHERE {eff_prewhere}{eff_where} GROUP BY bucket, _cache_raw"
                )
                if fold_p99 and not for_rollup_edge:
                    outer_aliases = [col.rsplit(" AS ", 1)[-1].strip() for col in outer_cols]
                    outer_cols_with_state = [
                        *outer_cols,
                        "quantileTDigestMergeState(0.99)(_p99_state) AS _bucket_p99_state",
                    ]
                    final_cols = [
                        *outer_aliases,
                        "quantileTDigestMerge(0.99)(_bucket_p99_state) OVER () / 1000.0 AS p99_ms",
                    ]
                    sql = (
                        f"/* {tag} */ SELECT {', '.join(final_cols)} "
                        f"FROM (WITH {', '.join(outer_with)} "
                        f"SELECT {', '.join(outer_cols_with_state)} FROM ({inner_sql}) GROUP BY bucket) "
                        "ORDER BY bucket"
                    )
                else:
                    sql = (
                        f"/* {tag} */ WITH {', '.join(outer_with)} "
                        f"SELECT {', '.join(outer_cols)} FROM ({inner_sql}) GROUP BY bucket ORDER BY bucket"
                    )
            else:
                sql = (
                    f"/* {tag} */ {inner_with_sql}SELECT {', '.join(inner_cols)} "
                    f"FROM {table} PREWHERE {eff_prewhere}{eff_where} GROUP BY bucket ORDER BY bucket"
                )
            return service.client.execute(sql, eff_params)

        from datetime import datetime as _dt_cls

        def _edge_hist_bucket_key(raw_bkt: Any) -> _dt_cls | str:
            b_dt = raw_bkt if isinstance(raw_bkt, _dt_cls) else parse_iso_utc(str(raw_bkt or ""))
            return ensure_utc(b_dt) if b_dt is not None else str(raw_bkt or "")

        def _run_edge_hist_scan(
            prewhere_sql: str,
            edge_where_parts: list[str],
            scan_params: dict[str, Any],
        ) -> dict[datetime | str, dict[int, float]]:
            el_expr = _elapsed_us_expr(table)
            el_nonnull = "ifNull(_elapsed_us, -1.0)"
            el_pos_finite = f"(isFinite({el_nonnull}) AND {el_nonnull} > 0)"
            slot_sql = (
                f"toUInt16(if({el_pos_finite}, "
                f"least(2047, greatest(1, toInt64(floor((log(if({el_pos_finite}, {el_nonnull}, 100.0) / 100.0) "
                f"/ {_LN_600K!r}) * 672.0)) + 256)), 0))"
            )
            where_parts = [*edge_where_parts, "_elapsed_us IS NOT NULL", f"isFinite({el_nonnull})"]
            hist_sql = (
                f"/* value:rollup_edges_hist */ WITH {el_expr} AS _elapsed_us "
                "SELECT "
                f"toDateTime(intDiv(toUInt32(event_timestamp), {query_bucket_sec}) * {query_bucket_sec}, 'UTC') AS bucket, "
                f"{slot_sql} AS slot, sum({_sample_weight_expr(table)}) AS cnt "
                f"FROM {table} PREWHERE {prewhere_sql} "
                f"WHERE {' AND '.join(where_parts)} "
                "GROUP BY bucket, slot"
            )
            hist_by_bucket: dict[datetime | str, dict[int, float]] = {}
            for hr in service.client.execute(hist_sql, scan_params):
                raw_slot = hr.get("slot")
                cnt = float(hr.get("cnt") or 0.0)
                if raw_slot is None or cnt <= 0.0:
                    continue
                key = _edge_hist_bucket_key(hr.get("bucket"))
                bkt_hist = hist_by_bucket.setdefault(key, {})
                slot = int(raw_slot)
                bkt_hist[slot] = bkt_hist.get(slot, 0.0) + cnt
            return hist_by_bucket

        def _run_edge_bucket_scan(edges: tuple[tuple[datetime, datetime], ...]) -> list[dict[str, Any]]:
            edge_params = {k: v for k, v in params.items() if k not in ("start", "end")}
            edge_time_parts: list[str] = []
            for idx, (lo, hi) in enumerate(edges):
                lo_k, hi_k = f"edge_{idx}_s", f"edge_{idx}_e"
                edge_params[lo_k] = lo
                edge_params[hi_k] = hi
                edge_time_parts.append(
                    f"(event_timestamp >= {{{lo_k}:DateTime64(3)}} AND event_timestamp < {{{hi_k}:DateTime64(3)}})"
                )
            edge_time_expr = edge_time_parts[0] if len(edge_time_parts) == 1 else f"({' OR '.join(edge_time_parts)})"
            edge_prewhere_clauses = ["service_id={service_id:String}", edge_time_expr]
            edge_where_parts = [filter_sql] if filter_sql != "1=1" else []
            if not has_non_publication_subquery(eff_pub_fence):
                edge_prewhere_clauses.append(eff_pub_fence)
            else:
                edge_where_parts.append(eff_pub_fence)
            edge_where_clause = f" WHERE {' AND '.join(edge_where_parts)}" if edge_where_parts else ""
            edge_prewhere = " AND ".join(edge_prewhere_clauses)
            if "performance" not in wanted:
                return _run_bucket_scan(
                    prewhere_sql=edge_prewhere,
                    where_clause=edge_where_clause,
                    scan_params=edge_params,
                    for_rollup_edge=True,
                )
            with ThreadPoolExecutor(max_workers=2, thread_name_prefix="hs-val-edge") as pool:
                rows_fut = pool.submit(
                    contextvars.copy_context().run,
                    lambda: _run_bucket_scan(
                        prewhere_sql=edge_prewhere,
                        where_clause=edge_where_clause,
                        scan_params=edge_params,
                        for_rollup_edge=True,
                    ),
                )
                hist_fut = pool.submit(
                    contextvars.copy_context().run,
                    _run_edge_hist_scan,
                    edge_prewhere,
                    edge_where_parts,
                    edge_params,
                )
                edge_rows = rows_fut.result()
                hist_by_bucket = hist_fut.result()
            return [
                {**row, "elapsed_hist": hist_by_bucket.get(_edge_hist_bucket_key(row.get("bucket")), {})}
                for row in edge_rows
            ]

        def _run_p99() -> list[dict[str, Any]]:
            return service.client.execute(
                f"/* value:p99 */ SELECT quantileTDigest(0.99)({_elapsed_ms_expr(table)}) AS p99_ms FROM {table} WHERE {where}",
                params,
            )

        rollup_result: ValueRollupResult | None = None
        rollup_int_window: tuple[datetime, datetime] | None = None
        if use_value_rollup and not skip_combined_buckets and is_real_ch and not filters:
            rollup_result = query_value_rollup_buckets(
                service,
                req_start_dt,
                req_end_dt,
                query_bucket_sec,
                wanted,
                trace=trace,
                edge_query_fn=_run_edge_bucket_scan,
            )
            if rollup_result is not None and req_start_dt is not None and req_end_dt is not None:
                int_s, int_e, _ = split_minute_window(req_start_dt, req_end_dt)
                rollup_int_window = (int_s, int_e)
        if rollup_result is not None:
            buckets = rollup_result.buckets
        elif skip_combined_buckets:
            buckets = []
        else:
            buckets = trace.run("combined_buckets", _run_bucket_scan, source="fact")

        raw_buckets = buckets
        if use_hourly_for_reported and raw_buckets:
            from datetime import UTC, datetime

            merged: dict[int, dict[str, Any]] = {}
            for b in raw_buckets:
                b_dt = parse_iso_utc(b.get("bucket"))
                if b_dt is None:
                    continue
                coarse_ts = (int(b_dt.timestamp()) // bucket_sec) * bucket_sec
                acc = merged.get(coarse_ts)
                if acc is None:
                    acc = {"bucket": datetime.fromtimestamp(coarse_ts, UTC).strftime("%Y-%m-%d %H:%M:%S")}
                    merged[coarse_ts] = acc
                for key, val in b.items():
                    if key in ("bucket", "p99_ms") or val is None:
                        continue
                    prev = acc.get(key)
                    if isinstance(val, float) or isinstance(prev, float):
                        acc[key] = float(prev or 0.0) + float(val)
                    else:
                        acc[key] = int(prev or 0) + int(val)
            buckets = [merged[ts] for ts in sorted(merged)]

        total_requests_f = sum(float(b.get("total", 0) or 0) for b in buckets)
        total_requests = int(round(total_requests_f))
        from backend import config as svcconfig

        try:
            svc_cfg = svcconfig.load_config(service.service_id)
        except Exception:
            svc_cfg = None
        if svc_cfg is not None:
            active_fields = set(svcconfig.active_log_field_ids(svc_cfg))
            has_resp_bytes = "resp_bytes" in active_fields
            has_shield = "edge" in active_fields
            has_elapsed = "elapsed" in active_fields
        else:
            has_resp_bytes = True
            has_shield = True
            has_elapsed = True
        has_waf = any(float(b.get("waf_sample_cnt") or 0) > 0.0 for b in buckets)
        result: dict[str, Any] = {}
        shaped: dict[str, Any] = {}

        if {"caching", "overview", "performance"} & wanted:
            shaped = _shape_caching_and_overview_buckets(
                buckets,
                include_overview="overview" in wanted,
                has_resp_bytes=has_resp_bytes,
                has_shield=has_shield,
                has_waf=has_waf,
                has_elapsed=has_elapsed,
                include_performance="performance" in wanted,
            )
            if "caching" in wanted and "caching" in shaped:
                c = dict(shaped["caching"])
                for k in (
                    "total_requests",
                    "hit_requests",
                    "miss_requests",
                    "pass_requests",
                    "synth_requests",
                    "bandwidth_saved_bytes",
                ):
                    if c.get(k) is not None:
                        c[k] = int(round(float(c[k])))
                result["caching"] = c
            if "overview" in wanted and "overview" in shaped:
                ov = dict(shaped["overview"])
                for k in (
                    "total_requests",
                    "threats_blocked",
                    "total_bandwidth_bytes",
                    "edge_hit_requests",
                    "origin_requests",
                ):
                    if ov.get(k) is not None:
                        ov[k] = int(round(float(ov[k])))
                result["overview"] = ov

        def _apply_reported(reported: dict[str, Any] | None, w_row: dict[str, Any] | None) -> None:
            if reported is None:
                return
            if w_row is None:
                logged_requests = total_requests
                logged_bandwidth_bytes = int(round(sum(float(b.get("total_bytes") or 0) for b in buckets)))
            elif "_from_buckets" in w_row:
                rep_s, rep_e = w_row["_from_buckets"]
                logged_requests_f = 0.0
                logged_bandwidth_bytes_f = 0.0
                for b in raw_buckets:
                    b_dt = parse_iso_utc(b.get("bucket"))
                    if b_dt is not None and rep_s <= b_dt < rep_e:
                        logged_requests_f += float(b.get("total") or 0)
                        logged_bandwidth_bytes_f += float(b.get("total_bytes") or 0)
                logged_requests = int(round(logged_requests_f))
                logged_bandwidth_bytes = int(round(logged_bandwidth_bytes_f))
            else:
                logged_requests = int(round(float(w_row.get("requests") or 0)))
                logged_bandwidth_bytes = int(round(float(w_row.get("bandwidth_bytes") or 0)))
            result["fastly_reported"] = {
                **reported,
                "logged_requests": logged_requests,
                "logged_bandwidth_bytes": logged_bandwidth_bytes,
            }

        def _reported_window_task(
            reported: dict[str, Any], rep_s: datetime, rep_e: datetime
        ) -> tuple[Any, Literal["fact", "projection"]]:
            can_rollup_win = (
                rollup_result is not None
                and rollup_int_window is not None
                and not (rep_s.second or rep_s.microsecond or rep_e.second or rep_e.microsecond)
                and rollup_int_window[0] <= rep_s < rep_e <= rollup_int_window[1]
                and not any(rep_s < g_hi and g_lo < rep_e for g_lo, g_hi in rollup_result.gap_spans)
            )
            if can_rollup_win:
                return (lambda: _exec_reported_window_rollup(rep_s, rep_e)), "projection"
            return (lambda: _exec_reported_window_raw(reported)), "fact"

        deferred_reported: dict[str, Any] | None = None
        reported_resolved = False
        if reported_future is not None and reported_future.done():
            reported, w_row = reported_future.result()
            reported_resolved = True
            if w_row is not None and "_deferred_window" in w_row and reported is not None:
                deferred_reported = {"reported": reported, "window": w_row["_deferred_window"]}
            else:
                _apply_reported(reported, w_row)
        if "performance" in wanted and "performance_from_buckets" in shaped:
            pf = shaped["performance_from_buckets"]
            if rollup_result is not None:
                p99_val = rollup_result.p99_ms
            elif fold_p99:
                p99_val = _finite_float(raw_buckets[0].get("p99_ms")) if raw_buckets else None
            else:
                p99_rows = trace.run("performance_p99", _run_p99, source="fact")
                p99_val = _finite_float(p99_rows[0].get("p99_ms")) if p99_rows else None
            result["performance"] = {
                "cache_accel_factor": pf["cache_accel_factor"],
                "avg_hit_latency_ms": pf["avg_hit_latency_ms"],
                "avg_miss_latency_ms": pf["avg_miss_latency_ms"],
                "p99_latency_ms": round(p99_val, 2) if p99_val is not None else None,
                "total_requests": int(round(float(pf["total_requests"]))),
                "latency_time_series": pf["latency_time_series"],
            }

        def _sec_sum(k: str) -> int:
            return int(round(sum(float(b.get(k, 0) or 0) for b in buckets)))

        bot_req = 0
        ver_bots = 0
        ua_cnt = 0
        waf_sig_cnt = 0
        if "bots" in wanted:
            if is_real_ch:
                bot_req = _sec_sum("bot_requests")
                ver_bots = _sec_sum("verified_bots")
                ua_cnt = _sec_sum("ua_cnt")
                waf_sig_cnt = _sec_sum("waf_sig_cnt")
            else:
                bot_rows = trace.run(
                    "bots",
                    lambda: service.client.execute(
                        f"/* value:bots */ SELECT "
                        f"countIf(custom_fields['_bot_name'] != '') AS bot_requests, "
                        f"countIf(positionCaseInsensitive(custom_fields['waf_sig'], 'VERIFIED-BOT.') > 0) AS verified_bots, "
                        f"countIf(custom_fields['ua'] != '') AS ua_cnt, "
                        f"countIf(custom_fields['waf_sig'] != '') AS waf_sig_cnt "
                        f"FROM {table} WHERE {where}",
                        params,
                    ),
                    source="fact",
                )
                bot_req = int(bot_rows[0].get("bot_requests") or 0) if bot_rows else 0
                ver_bots = int(bot_rows[0].get("verified_bots") or 0) if bot_rows else 0
                ua_cnt = int(bot_rows[0].get("ua_cnt") or 0) if bot_rows else 0
                waf_sig_cnt = (
                    int(bot_rows[0].get("waf_sig_cnt") or 0)
                    if bot_rows and "waf_sig_cnt" in bot_rows[0]
                    else sum(int(b.get("waf_sig_cnt", 0) or 0) for b in buckets)
                )

        agg_edges: tuple[tuple[datetime, datetime], ...] = ()
        if req_start_dt is not None and req_end_dt is not None:
            agg_int_s, agg_int_e, agg_edges = split_minute_window(req_start_dt, req_end_dt)
            can_use_agg_followups = not filters and agg_int_s < agg_int_e
        else:
            can_use_agg_followups = not filters
        residual_tasks: list[tuple[str, Any]] = []
        residual_sources: dict[str, Literal["fact", "projection", "projected_fact", "mixed", "unknown"]] = {}
        if deferred_reported is not None:
            rep_s, rep_e = deferred_reported["window"]
            rep_fn, rep_src = _reported_window_task(deferred_reported["reported"], rep_s, rep_e)
            residual_tasks.append(("fastly_reported_window", rep_fn))
            residual_sources["fastly_reported_window"] = rep_src
        if "security" in wanted and _sec_sum("waf_sig_cnt") > 0:
            if can_use_agg_followups:
                sig_sql, sig_params = _agg_dim_top_query(
                    service.client,
                    service.service_id,
                    tag="value:waf_signals",
                    dimension="waf_sig_ind",
                    alias="signal",
                    limit=10,
                    order_by="cnt DESC, signal ASC",
                    start_dt=req_start_dt,
                    end_dt=req_end_dt,
                    raw_edge_sql_fn=(
                        lambda edge_clause: (
                            "SELECT trimBoth(sig) AS signal, toUInt64(count()) AS cnt "
                            f"FROM {table} ARRAY JOIN splitByChar(',', custom_fields['waf_sig']) AS sig "
                            f"WHERE service_id={{service_id:String}} AND {pub_fence} AND {edge_clause} "
                            "AND custom_fields['waf_sig'] != '' AND trimBoth(sig) != '' "
                            "GROUP BY signal"
                        )
                    ),
                )
                residual_tasks.append(("security_top_signals", lambda: service.client.execute(sig_sql, sig_params)))
                residual_sources["security_top_signals"] = "mixed" if agg_edges else "projection"
            else:
                residual_tasks.append(
                    (
                        "security_top_signals",
                        lambda: service.client.execute(
                            f"/* value:waf_signals */ SELECT trimBoth(sig) AS signal, count() AS cnt "
                            f"FROM {table} ARRAY JOIN splitByChar(',', custom_fields['waf_sig']) AS sig "
                            f"WHERE {where} AND custom_fields['waf_sig'] != '' AND trimBoth(sig) != '' "
                            f"GROUP BY signal ORDER BY cnt DESC LIMIT 10",
                            params,
                        ),
                    )
                )
        if "bots" in wanted:
            from backend.high_scale import security as hs_security
            from backend.repositories.security import _BOT_UA_CLASSIFY_LIMIT
            from backend.utils.bot_sources import build_matcher, build_well_known_bots_matcher, load_source

            if bot_req > 0:
                has_mat_bot_name = is_v2 or (is_real_ch and "_bot_name" in ready_cf_keys)
                bot_prewhere = (
                    f"{bucket_prewhere} AND custom_fields['_bot_name'] != ''" if has_mat_bot_name else bucket_prewhere
                )
                bot_where_parts = (
                    bucket_where_parts
                    if has_mat_bot_name
                    else [*bucket_where_parts, "custom_fields['_bot_name'] != ''"]
                )
                bot_where_clause = f" WHERE {' AND '.join(bot_where_parts)}" if bot_where_parts else ""
                residual_tasks.append(
                    (
                        "top_bots",
                        lambda: service.client.execute(
                            f"/* value:top_bots */ SELECT custom_fields['_bot_name'] AS name, count() AS cnt "
                            f"FROM {table} PREWHERE {bot_prewhere}{bot_where_clause} "
                            f"GROUP BY name ORDER BY cnt DESC LIMIT 10",
                            params,
                        ),
                    )
                )
            elif ua_cnt > 0:
                if can_use_agg_followups:
                    ua_sql, ua_params = _agg_dim_top_query(
                        service.client,
                        service.service_id,
                        tag="value:bot_uas",
                        dimension="ua",
                        alias="ua",
                        limit=int(_BOT_UA_CLASSIFY_LIMIT),
                        order_by="cnt DESC, ua ASC",
                        start_dt=req_start_dt,
                        end_dt=req_end_dt,
                        raw_edge_sql_fn=(
                            lambda edge_clause: (
                                "SELECT custom_fields['ua'] AS ua, toUInt64(count()) AS cnt "
                                f"FROM {table} WHERE service_id={{service_id:String}} AND {pub_fence} "
                                f"AND {edge_clause} AND custom_fields['ua'] != '' GROUP BY ua"
                            )
                        ),
                    )
                    residual_tasks.append(("bot_uas", lambda: service.client.execute(ua_sql, ua_params)))
                    residual_sources["bot_uas"] = "mixed" if agg_edges else "projection"
                else:
                    residual_tasks.append(
                        (
                            "bot_uas",
                            lambda: service.client.execute(
                                f"/* value:bot_uas */ SELECT custom_fields['ua'] AS ua, count() AS cnt "
                                f"FROM {table} WHERE {where} AND custom_fields['ua'] != '' "
                                f"GROUP BY ua ORDER BY cnt DESC, ua ASC LIMIT {int(_BOT_UA_CLASSIFY_LIMIT)}",
                                params,
                            ),
                        )
                    )

        fold_io_summary = skip_combined_buckets or rollup_result is not None
        if "io" in wanted:
            ctype_expr = (
                "lower(coalesce(nullIf(custom_fields['resp_header_content_type'], ''), custom_fields['content_type']))"
            )
            url_lc = "lower(url)"
            url_img_ext_expr = (
                f"(endsWith({url_lc}, '.png') OR endsWith({url_lc}, '.jpg') "
                f"OR endsWith({url_lc}, '.jpeg') OR endsWith({url_lc}, '.gif') "
                f"OR endsWith({url_lc}, '.svg') OR endsWith({url_lc}, '.webp') "
                f"OR endsWith({url_lc}, '.ico'))"
            )
            is_img_expr = f"(startsWith({ctype_expr}, 'image/') OR ({ctype_expr} = '' AND {url_img_ext_expr}))"
            url_img_fmt_expr = (
                f"CASE "
                f"WHEN endsWith({url_lc}, '.png') THEN 'png' "
                f"WHEN endsWith({url_lc}, '.jpg') OR endsWith({url_lc}, '.jpeg') THEN 'jpeg' "
                f"WHEN endsWith({url_lc}, '.gif') THEN 'gif' "
                f"WHEN endsWith({url_lc}, '.svg') THEN 'svg' "
                f"WHEN endsWith({url_lc}, '.webp') THEN 'webp' "
                f"WHEN endsWith({url_lc}, '.ico') THEN 'ico' "
                f"ELSE NULL END"
            )
            url_raster_ext_expr = (
                f"(endsWith({url_lc}, '.jpg') OR endsWith({url_lc}, '.jpeg') "
                f"OR endsWith({url_lc}, '.png') OR endsWith({url_lc}, '.gif'))"
            )
            ofmt_expr = "nullIf(coalesce(nullIf(custom_fields['io_output_format'], ''), custom_fields['ofmt']), '')"
            ifmt_expr = "nullIf(coalesce(nullIf(custom_fields['io_input_format'], ''), custom_fields['ifmt']), '')"
            io_in_expr = "toInt64OrNull(nullIf(custom_fields['io_input_bytes'], ''))"
            io_out_expr = "toInt64OrNull(nullIf(custom_fields['io_output_bytes'], ''))"

            def _io_where_clause(*extra: str) -> str:
                parts = [*bucket_where_parts, *extra]
                return f" WHERE {' AND '.join(parts)}" if parts else ""

            io_summary_cols = (
                f"countIf({is_img_expr}) AS image_requests, "
                f"sumIf({bytes_expr}, {is_img_expr}) AS image_bytes, "
                f"countIf({ofmt_expr} IS NOT NULL) AS io_count, "
                f"sumIf({bytes_expr}, {ofmt_expr} IS NOT NULL) AS io_bytes, "
                f"sumIf({bytes_expr}, {ofmt_expr} IS NOT NULL AND {shield_cond}) AS io_shield_bytes, "
                f"sumIf({io_in_expr}, {io_out_expr} IS NOT NULL) AS input_bytes, "
                f"sumIf({io_out_expr}, {io_in_expr} IS NOT NULL) AS output_bytes, "
                f"sumIf({io_in_expr} - {io_out_expr}, {io_in_expr} IS NOT NULL AND {io_out_expr} IS NOT NULL) AS actual_saved, "
                f"countIf({io_in_expr} IS NOT NULL AND {io_out_expr} IS NOT NULL) AS io_pair_count"
            )
            io_series_cols = (
                f"toDateTime(intDiv(toUInt32(event_timestamp), {bucket_sec}) * {bucket_sec}, 'UTC') AS bucket, "
                + (
                    f"{'count() AS total, ' if skip_combined_buckets else ''}{io_summary_cols}"
                    if fold_io_summary
                    else (
                        f"countIf({ofmt_expr} IS NOT NULL) AS io_count, "
                        f"sumIf({bytes_expr}, {ofmt_expr} IS NOT NULL) AS io_bytes, "
                        f"sumIf({io_in_expr} - {io_out_expr}, {io_in_expr} IS NOT NULL AND {io_out_expr} IS NOT NULL) AS actual_saved"
                    )
                )
            )
            if not fold_io_summary:
                residual_tasks.append(
                    (
                        "io_summary",
                        lambda: service.client.execute(
                            f"/* value:io_summary */ SELECT {io_summary_cols} "
                            f"FROM {table} PREWHERE {bucket_prewhere}{_io_where_clause()}",
                            params,
                        ),
                    )
                )
            opp_ctype_cond = (
                f"({ctype_expr} IN ('image/jpeg', 'image/jpg', 'image/png', 'image/gif') "
                f"OR ({ctype_expr} = '' AND {url_raster_ext_expr}))"
            )
            residual_tasks.extend(
                [
                    (
                        "io_formats",
                        lambda: service.client.execute(
                            f"/* value:io_formats */ SELECT coalesce("
                            f"{ofmt_expr}, "
                            f"if(startsWith({ctype_expr}, 'image/'), nullIf(splitByChar('/', {ctype_expr})[2], ''), NULL), "
                            f"if({ctype_expr} = '', {url_img_fmt_expr}, NULL)"
                            f") AS format, "
                            f"count() AS cnt FROM {table} "
                            f"PREWHERE {bucket_prewhere}{_io_where_clause(f'({ofmt_expr} IS NOT NULL OR {is_img_expr})')} "
                            f"GROUP BY format HAVING format IS NOT NULL AND format != '' ORDER BY cnt DESC",
                            params,
                        ),
                    ),
                    (
                        "io_opportunities",
                        lambda: service.client.execute(
                            f"/* value:io_opportunities */ SELECT url, count() AS request_count, "
                            f"sum({bytes_expr}) AS total_bytes, avg({bytes_expr}) / 1024.0 AS avg_kb "
                            f"FROM {table} "
                            f"PREWHERE {bucket_prewhere}{_io_where_clause(opp_ctype_cond, f'{ofmt_expr} IS NULL', f'{bytes_expr} > 51200')} "
                            f"GROUP BY url ORDER BY total_bytes DESC LIMIT 20",
                            params,
                        ),
                    ),
                    (
                        "io_conversions",
                        lambda: service.client.execute(
                            f"/* value:io_conversions */ SELECT {ifmt_expr} AS input_format, {ofmt_expr} AS output_format, "
                            f"count() AS cnt, avg({io_in_expr} / nullIf(toFloat64({io_out_expr}), 0)) AS avg_ratio "
                            f"FROM {table} "
                            f"PREWHERE {bucket_prewhere}{_io_where_clause(f'{ifmt_expr} IS NOT NULL AND {ofmt_expr} IS NOT NULL')} "
                            f"GROUP BY input_format, output_format ORDER BY cnt DESC LIMIT 20",
                            params,
                        ),
                    ),
                    (
                        "io_series",
                        lambda: service.client.execute(
                            f"/* value:io_series */ SELECT {io_series_cols} "
                            f"FROM {table} PREWHERE {bucket_prewhere}{_io_where_clause()} "
                            f"GROUP BY bucket ORDER BY bucket",
                            params,
                        ),
                    ),
                ]
            )

        residual_res = (
            trace.run_parallel(
                residual_tasks,
                source=lambda key: residual_sources.get(key, "fact"),
                max_workers=len(residual_tasks),
                thread_name_prefix="hs-val-res",
            )
            if residual_tasks
            else {}
        )
        if deferred_reported is not None:
            _apply_reported(deferred_reported["reported"], residual_res.get("fastly_reported_window"))
        elif reported_future is not None and not reported_resolved:
            reported, w_row = reported_future.result()
            if w_row is not None and "_deferred_window" in w_row and reported is not None:
                rep_s, rep_e = w_row["_deferred_window"]
                rep_fn, rep_src = _reported_window_task(reported, rep_s, rep_e)
                _apply_reported(reported, trace.run("fastly_reported_window", rep_fn, source=rep_src))
            else:
                _apply_reported(reported, w_row)

        if "security" in wanted:
            threat_ts: list[dict[str, Any]] = []
            for b in buckets:
                t_str = safe_iso(b["bucket"])
                if float(b.get("waf_blocked") or 0) > 0.0:
                    threat_ts.append(
                        {"time": t_str, "value": int(round(float(b["waf_blocked"]))), "category": "blocked"}
                    )
                if float(b.get("waf_logged") or 0) > 0.0:
                    threat_ts.append({"time": t_str, "value": int(round(float(b["waf_logged"]))), "category": "logged"})
            sig_rows = residual_res.get("security_top_signals") or []
            top_signals = [{"signal": str(r["signal"]), "count": int(r["cnt"])} for r in sig_rows]
            result["security"] = {
                "total_requests": total_requests,
                "waf_inspected": _sec_sum("waf_inspected") if has_waf else 0,
                "waf_blocked": _sec_sum("waf_blocked") if has_waf else None,
                "waf_logged": _sec_sum("waf_logged") if has_waf else None,
                "waf_passed": _sec_sum("waf_passed") if has_waf else None,
                "threat_time_series": threat_ts,
                "top_waf_signals": top_signals,
            }

        if "network" in wanted:

            def complete(field: str) -> bool:
                field_sum = sum(float(b.get(field) or 0) for b in buckets)
                return total_requests_f > 0.0 and abs(field_sum - total_requests_f) <= 1e-6 * max(1.0, total_requests_f)

            has_protocol = any(float(b.get("proto_sample_cnt") or 0) > 0.0 for b in buckets)
            has_is_ssl = complete("tls_sample_cnt")
            has_ipv6 = complete("ipv6_sample_cnt")
            net = _shape_raw_network_buckets(
                buckets,
                total_requests,
                has_protocol=has_protocol,
                has_is_ssl=has_is_ssl,
                has_ipv6=has_ipv6,
            )
            if total_requests_f > 0.0:
                if has_protocol:
                    net["http3_pct"] = round(
                        sum(float(b.get("http3_cnt") or 0) for b in buckets) * 100.0 / total_requests_f, 1
                    )
                    net["h2_pct"] = round(
                        sum(float(b.get("h2_cnt") or 0) for b in buckets) * 100.0 / total_requests_f, 1
                    )
                if has_is_ssl:
                    net["tls_pct"] = round(
                        sum(float(b.get("tls_cnt") or 0) for b in buckets) * 100.0 / total_requests_f, 1
                    )
                if has_ipv6:
                    net["ipv6_pct"] = round(
                        sum(float(b.get("ipv6_cnt") or 0) for b in buckets) * 100.0 / total_requests_f, 1
                    )
            result["network"] = net

        if "bots" in wanted:
            top_bots_list: list[dict[str, Any]] = []
            if bot_req > 0:
                tb_rows = residual_res.get("top_bots") or []
                top_bots_list = [{"name": str(r["name"]), "count": int(r["cnt"])} for r in tb_rows]
            elif ua_cnt > 0:
                ua_rows = residual_res.get("bot_uas") or []
                if ua_rows:
                    classified = hs_security.classify_ua_counts(ua_rows, 10)
                    top_bots_list = [{"name": str(b["name"]), "count": int(b["request_count"])} for b in classified]
                    use_primary = hasattr(build_matcher, "_mock_name") or bool(load_source("well-known-bots"))
                    match_ua = build_matcher() if use_primary else build_well_known_bots_matcher()
                    bot_req = sum(int(r.get("cnt") or 0) for r in ua_rows if r.get("ua") and match_ua(str(r["ua"])))
            ver_out = ver_bots if (has_waf or waf_sig_cnt > 0 or ver_bots > 0) else None
            result["bots"] = {
                "total_requests": total_requests,
                "bot_requests": bot_req,
                "verified_bots": ver_out,
                "top_bots": top_bots_list,
            }

        if "io" in wanted:
            io_ser_rows = residual_res["io_series"]
            if fold_io_summary:

                def _sum_opt_int(key: str) -> int | None:
                    vals = [int(r[key]) for r in io_ser_rows if r.get(key) is not None]
                    return sum(vals) if vals else None

                if skip_combined_buckets:
                    total_requests = sum(int(r.get("total") or 0) for r in io_ser_rows)
                io_s: dict[str, Any] = {
                    "image_requests": sum(int(r.get("image_requests") or 0) for r in io_ser_rows),
                    "image_bytes": _sum_opt_int("image_bytes"),
                    "io_count": sum(int(r.get("io_count") or 0) for r in io_ser_rows),
                    "io_bytes": _sum_opt_int("io_bytes"),
                    "io_shield_bytes": _sum_opt_int("io_shield_bytes"),
                    "input_bytes": _sum_opt_int("input_bytes"),
                    "output_bytes": _sum_opt_int("output_bytes"),
                    "actual_saved": _sum_opt_int("actual_saved"),
                    "io_pair_count": _sum_opt_int("io_pair_count"),
                }
            else:
                io_sum_rows = residual_res["io_summary"]
                io_s = io_sum_rows[0] if io_sum_rows else {}
            io_count = int(io_s.get("io_count") or 0)
            img_count = int(io_s.get("image_requests") or 0)
            has_io_pairs = int(io_s.get("io_pair_count") or 0) > 0 or (
                io_s.get("io_pair_count") is None and io_s.get("actual_saved") is not None and io_count > 0
            )
            in_b = io_s.get("input_bytes")
            out_b = io_s.get("output_bytes")
            actual_saved = io_s.get("actual_saved") if has_io_pairs else None
            fmt_rows = residual_res["io_formats"]
            fmt_total = sum(int(r.get("cnt") or 0) for r in fmt_rows)
            fmt_dist = [
                {
                    "format": str(r["format"]),
                    "count": int(r["cnt"]),
                    "pct": round(int(r["cnt"]) * 100.0 / fmt_total, 2),
                }
                for r in fmt_rows
                if int(r.get("cnt") or 0) > 0 and fmt_total > 0
            ]
            modern_cnt = sum(
                int(r["cnt"]) for r in fmt_rows if str(r.get("format", "")).lower() in ("webp", "avif", "jpegxl", "jxl")
            )
            opp_rows = residual_res["io_opportunities"]
            conv_rows = residual_res["io_conversions"]
            io_ts = [{"time": safe_iso(r["bucket"]), "value": int(r["io_count"])} for r in io_ser_rows]
            io_bw_ts = [
                {"time": safe_iso(r["bucket"]), "value": int(r["io_bytes"])}
                for r in io_ser_rows
                if r.get("io_bytes") is not None
            ]
            io_comp_ts = [
                {"time": safe_iso(r["bucket"]), "value": int(r["actual_saved"])}
                for r in io_ser_rows
                if r.get("actual_saved") is not None
            ]
            result["io"] = {
                "total_requests": total_requests,
                "io_transforms": io_count,
                "io_bandwidth_bytes": int(io_s["io_bytes"])
                if io_count > 0 and io_s.get("io_bytes") is not None
                else None,
                "io_shield_bandwidth_bytes": int(io_s["io_shield_bytes"])
                if io_count > 0 and io_s.get("io_shield_bytes") is not None
                else None,
                "io_pct_of_traffic": round(io_count * 100.0 / total_requests, 2) if total_requests > 0 else None,
                "io_estimated_cost_usd": None,
                "format_distribution": fmt_dist,
                "modern_format_pct": round(modern_cnt * 100.0 / fmt_total, 2) if fmt_total > 0 else None,
                "optimization_opportunities": [
                    {
                        "url": str(r.get("url") or ""),
                        "request_count": int(r.get("request_count") or 0),
                        "total_bytes": int(r.get("total_bytes") or 0),
                        "avg_kb": round(float(r["avg_kb"]), 2) if r.get("avg_kb") is not None else None,
                    }
                    for r in opp_rows
                ],
                "io_actual_bandwidth_saved_bytes": int(actual_saved) if actual_saved is not None else None,
                "io_actual_compression_ratio": (
                    round(float(in_b) / float(out_b), 2)
                    if out_b is not None and float(out_b) > 0 and in_b is not None
                    else None
                ),
                "io_format_conversion_pairs": [
                    {
                        "input_format": str(r.get("input_format") or ""),
                        "output_format": str(r.get("output_format") or ""),
                        "count": int(r.get("cnt") or 0),
                        "avg_ratio": round(float(r["avg_ratio"]), 2) if r.get("avg_ratio") is not None else None,
                    }
                    for r in conv_rows
                ],
                "image_request_count": img_count,
                "image_bandwidth_bytes": int(io_s["image_bytes"])
                if img_count > 0 and io_s.get("image_bytes") is not None
                else None,
                "io_time_series": io_ts,
                "io_bandwidth_time_series": io_bw_ts,
                "io_compression_time_series": io_comp_ts,
            }

        extra: dict[str, Any] = {"section_timings": trace.timings()}
        if rollup_result is not None and rollup_result.approx:
            extra["_approx"] = True
            extra["_approx_note"] = "p99 latency is estimated from minute-rollup histograms."
        return {**result, **extra}

    if cache_key is not None:
        return ValueSummaryResponse.with_telemetry(**_perf_memo.get_or_build(cache_key, "hs_value_summary", _compute))
    return ValueSummaryResponse.with_telemetry(**_perf_memo.result(_compute(), state="bypass"))
