"""High-scale performance projections and aggregate queries."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from backend.core.cache_state import Outcome
    from backend.high_scale.ingest_controller import HighScaleService

import contextvars
import hashlib
import heapq
import logging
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
    REQUEST_FACTS_V2_TABLE,
    VALUE_SUMMARY_TABLE,
    performance_dimensions_read_table,
    request_aggregates_read_table,
    request_facts_read_table,
    value_rollup_read_enabled,
)
from backend.core.request_telemetry import HighScaleSections
from backend.high_scale._common import (
    _FIELD_DIMENSIONS,
    _UNSUPPORTED,
    HIST_BOUNDS_SQL,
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
from backend.high_scale._common import sketch as _sketch
from backend.high_scale._common import text as _text
from backend.high_scale.origin import (
    _append_map_spans,
    _centroid_expr,
    _collapse_legacy_windows,
    _covers_full_window,
    _safe_float_expr,
    _utc_minute_bound,
    _valid_utc_range,
    _watermark_epoch,
)
from backend.high_scale.value_rollup import (
    _LN_600K,
    ValueRollupResult,
    query_value_rollup_buckets,
    split_minute_window,
)
from backend.models.analytics import PerformanceAggregatesResponse, ValueSummaryResponse
from backend.repositories.utils.filters import iter_filter_specs, normalize_filter_key
from backend.repositories.utils.response_cache import (
    ResponseMemo,
    client_cache_token,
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
from backend.utils.date_utils import ensure_utc, parse_iso_utc

logger = logging.getLogger(__name__)

DIMENSIONS_SEMANTIC_VERSION = 2
SCATTER_SAMPLE_SIZE = 300
SCATTER_SEMANTIC_VERSION = 2
WATERFALL_SEMANTIC_VERSION = 3
TTL_SEMANTIC_VERSION = 1
_LEGACY_PRECHECK_TTL = 120.0
_perf_legacy_precheck_cache: BoundedTTLCache[str, tuple[tuple[datetime, datetime], ...]] = BoundedTTLCache(
    maxsize=512, ttl_seconds=_LEGACY_PRECHECK_TTL, name="high_scale.performance.legacy_dim_windows"
)
CacheRegistry.register("high_scale.performance.legacy_dim_windows", _perf_legacy_precheck_cache)


def _invalidate_perf_legacy_precheck_cache(service_id: str) -> int:
    if not service_id:
        cleared = len(_perf_legacy_precheck_cache)
        _perf_legacy_precheck_cache.clear()
        return cleared
    prefix = f"{service_id}:"
    keys = [k for k in _perf_legacy_precheck_cache.keys() if k.startswith(prefix)]
    for k in keys:
        _perf_legacy_precheck_cache.pop(k, None)
    return len(keys)


register_service_cache_invalidator(_invalidate_perf_legacy_precheck_cache, on_ingest=False)


@dataclass(frozen=True)
class PerformanceProjection:
    dimension_rows: tuple[dict[str, Any], ...]
    summary_rows: tuple[dict[str, Any], ...] = ()
    scatter_rows: tuple[dict[str, Any], ...] = ()


@dataclass
class _Accumulator:
    requests: int = 0
    latencies: list[float] = _dc_field(default_factory=list)


@dataclass
class _WaterfallSums:
    count: int = 0
    first_byte_count: int = 0
    last_byte_count: int = 0
    edge_processing: float = 0.0
    origin_wait: float = 0.0
    origin_download: float = 0.0
    client_download: float = 0.0
    ttl_lt_60s: int = 0
    ttl_1m_1h: int = 0
    ttl_1h_1d: int = 0
    ttl_gt_1d: int = 0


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
    elapsed_val = _finite_float(row.get("elapsed")) if elapsed is _UNSET else elapsed
    _add_waterfall_and_scatter(
        row,
        index,
        bucket,
        elapsed_val,
        waterfalls,
        scatter_candidates,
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
        elif ttl_val < 3600:
            sums.ttl_1m_1h += 1
        elif ttl_val < 86400:
            sums.ttl_1h_1d += 1
        else:
            sums.ttl_gt_1d += 1
    url_val = _text(row.get("url")) if url is _UNSET else url
    if url_val:
        acc = dimensions[(bucket, "url", url_val)]
        acc.requests += 1
        if elapsed_val is not None:
            acc.latencies.append(elapsed_val)
    asn_val = _asn_text(row.get("asn")) if asn_text is _UNSET else asn_text
    if asn_val:
        acc = dimensions[(bucket, "asn", asn_val)]
        acc.requests += 1
        if elapsed_val is not None:
            acc.latencies.append(elapsed_val)
    bot_val = _text(row.get("_ngwaf_bot_name")) if ngwaf_bot is _UNSET else ngwaf_bot
    if bot_val:
        acc = dimensions[(bucket, "bot", bot_val)]
        acc.requests += 1
        if elapsed_val is not None:
            acc.latencies.append(elapsed_val)


def _finalize_performance_projection(
    dimensions: dict[tuple[datetime, str, str], _Accumulator],
    waterfalls: dict[datetime, _WaterfallSums],
    scatter_candidates: list[tuple[int, int, dict[str, Any]]],
) -> PerformanceProjection:
    return PerformanceProjection(
        dimension_rows=tuple(
            _dimension_row(bucket, dimension, value, acc)
            for (bucket, dimension, value), acc in sorted(dimensions.items())
        ),
        summary_rows=tuple(
            _summary_row(bucket, sums)
            for bucket, sums in sorted(waterfalls.items())
            if sums.count > 0 or (sums.ttl_lt_60s + sums.ttl_1m_1h + sums.ttl_1h_1d + sums.ttl_gt_1d) > 0
        ),
        scatter_rows=tuple(
            row for _, _, row in heapq.nsmallest(SCATTER_SAMPLE_SIZE, scatter_candidates, key=lambda c: c[:2])
        ),
    )


def build_performance_projection_rows(rows: tuple[Mapping[str, Any], ...]) -> PerformanceProjection:
    dimensions: dict[tuple[datetime, str, str], _Accumulator] = defaultdict(_Accumulator)
    waterfalls: dict[datetime, _WaterfallSums] = defaultdict(_WaterfallSums)
    scatter_candidates: list[tuple[int, int, dict[str, Any]]] = []
    for index, row in enumerate(rows):
        bucket = _bucket(row.get("timestamp"))
        if bucket is None:
            continue
        _accumulate_performance_row(dimensions, waterfalls, scatter_candidates, row, index, bucket)
    return _finalize_performance_projection(dimensions, waterfalls, scatter_candidates)


def _add_waterfall_and_scatter(
    row: Mapping[str, Any],
    index: int,
    bucket: datetime,
    elapsed_us: float | None,
    waterfalls: dict[datetime, _WaterfallSums],
    scatter_candidates: list[tuple[int, int, dict[str, Any]]],
    *,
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
        if ottfb_ms is not None:
            sums.first_byte_count += 1
            sums.edge_processing += max(0.0, ttfb_ms - ottfb_ms)
            sums.origin_wait += ottfb_ms
        if ottlb_ms is not None and ottfb_ms is not None:
            sums.last_byte_count += 1
            sums.origin_download += max(0.0, ottlb_ms - ottfb_ms)
            sums.client_download += max(0.0, elapsed_ms - max(ottlb_ms, ttfb_ms))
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


def _summary_row(bucket: datetime, sums: _WaterfallSums) -> dict[str, Any]:
    return {
        "bucket_start": bucket.isoformat(),
        "component_count": sums.count,
        "first_byte_count": sums.first_byte_count,
        "last_byte_count": sums.last_byte_count,
        "semantic_version": WATERFALL_SEMANTIC_VERSION,
        "edge_processing_sum_ms": sums.edge_processing,
        "origin_wait_sum_ms": sums.origin_wait,
        "origin_download_sum_ms": sums.origin_download,
        "client_download_sum_ms": sums.client_download,
        "ttl_lt_60s": sums.ttl_lt_60s,
        "ttl_1m_1h": sums.ttl_1m_1h,
        "ttl_1h_1d": sums.ttl_1h_1d,
        "ttl_gt_1d": sums.ttl_gt_1d,
        "ttl_semantic_version": TTL_SEMANTIC_VERSION,
    }


def _dimension_row(bucket: datetime, dimension: str, value: str, acc: _Accumulator) -> dict[str, Any]:
    lat_p50, lat_p95, lat_p99 = _percentiles(acc.latencies, (0.50, 0.95, 0.99))
    latency_sk = _sketch(acc.latencies)
    return {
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
        "semantic_version": DIMENSIONS_SEMANTIC_VERSION,
    }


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
    trace: HighScaleSections | None = None,
) -> dict[str, list[tuple[datetime, datetime]]]:
    """Return cached per-dimension ``[lo, hi)`` UTC spans with ``semantic_version < DIMENSIONS_SEMANTIC_VERSION``."""
    eff_start, eff_end = _effective_proj_bounds(start_time, end_time, edges)
    if _valid_utc_range(eff_start, eff_end) is None or not dimensions:
        return {d: [] for d in dimensions}
    perf_table = performance_dimensions_read_table()
    wm_ep = _watermark_epoch(service)
    cid = client_cache_token(service.client)
    norm_s = normalize_cache_bound(eff_start)
    norm_e = normalize_cache_bound(eff_end)
    results: dict[str, list[tuple[datetime, datetime]]] = {}
    missing: list[tuple[str, str]] = []
    for dim in dimensions:
        key = service_digest_key(
            service.service_id,
            {
                "ep": "hs_perf_legacy_dim_windows",
                "tbl": perf_table,
                "dim": dim,
                "cid": cid,
                "wm_ep": wm_ep,
                "s": norm_s,
                "e": norm_e,
            },
        )
        cached = _perf_legacy_precheck_cache.get(key)
        if cached is not None:
            results[dim] = list(cached)
        else:
            missing.append((dim, key))
    if missing:
        missing_dims = [dim for dim, _ in missing]
        if len(missing_dims) == 1:
            where, params = _where(
                service.service_id, "performance_dimensions", start_time, end_time, dimension=missing_dims[0]
            )
        else:
            where, params = _where(service.service_id, "performance_dimensions", start_time, end_time)
            placeholders = ", ".join(f"{{dim_{i}:String}}" for i in range(len(missing_dims)))
            where = f"{where} AND dimension IN ({placeholders})"
            params.update({f"dim_{i}": d for i, d in enumerate(missing_dims)})
        if edges is not None:
            params.update(edges.params)
        params["dimensions_semantic_version"] = DIMENSIONS_SEMANTIC_VERSION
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
        range_start = ensure_utc(params["start"]) if "start" in params else None
        range_end = ensure_utc(params["end"]) if "end" in params else None
        spans_by_dim: dict[str, list[tuple[datetime, datetime]]] = {d: [] for d in missing_dims}
        for row in rows:
            dim = str(row.get("dimension") or "")
            if dim in spans_by_dim:
                _append_clipped_span(spans_by_dim[dim], row.get("lo"), row.get("hi"), range_start, range_end)
        for dim, key in missing:
            collapsed = tuple(_collapse_legacy_windows(spans_by_dim[dim]))
            _perf_legacy_precheck_cache.set(key, collapsed)
            results[dim] = list(collapsed)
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
    params["dimensions_semantic_version"] = DIMENSIONS_SEMANTIC_VERSION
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
        params["waterfall_semantic_version"] = WATERFALL_SEMANTIC_VERSION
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
        params["ttl_semantic_version"] = TTL_SEMANTIC_VERSION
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
) -> list[dict[str, Any]]:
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
    proj_leg = (
        "SELECT value, latency_count, latency_sum_ms, latency_min_us, latency_max_us, "
        "latency_sk_v, CAST(latency_sk_w, 'Array(UInt64)') AS latency_sk_w "
        f"FROM {perf_table} WHERE {proj_where} AND NOT ({proj_excl})"
    )
    facts_leg = (
        "SELECT value, cnt AS latency_count, toNullable(sum_us) AS latency_sum_ms, "
        "toNullable(min_us) AS latency_min_us, toNullable(max_us) AS latency_max_us, "
        "lat_m.1 AS latency_sk_v, lat_m.2 AS latency_sk_w "
        "FROM ("
        "  SELECT value, count() AS cnt, sum(us) AS sum_us, min(us) AS min_us, max(us) AS max_us, "
        "  sumMap([mid_us], [toUInt64(1)]) AS lat_m "
        "  FROM ("
        f"    WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
        f"    SELECT value, us, {_centroid_expr('us')} AS mid_us "
        "    FROM ("
        f"      SELECT value, raw_us, {_safe_float_expr('raw_us')} AS us "
        "      FROM ("
        f"        SELECT {key} AS value, {_elapsed_us_expr(table)} AS raw_us "
        f"        FROM {table} WHERE {facts_where}"
        "      ) "
        "      WHERE value != '' AND raw_us IS NOT NULL AND isFinite(raw_us)"
        "    )"
        "  ) "
        "  GROUP BY value"
        ")"
    )
    return service.client.execute(
        f"/* perf:{marker} */ SELECT value, req_count, "
        "round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
        f"round(if(total_w > 0 AND total_w >= req_count, {p50_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p50_ms, "
        f"round(if(total_w > 0 AND total_w >= req_count, {p95_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p95_ms, "
        f"round(if(total_w > 0 AND total_w >= req_count, {p99_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p99_ms "
        "FROM ("
        "  SELECT value, sum(latency_count) AS req_count, sum(latency_sum_ms) AS sum_us, "
        "  min(latency_min_us) AS min_us, max(latency_max_us) AS max_us, "
        "  sumArray(latency_sk_w) AS total_w, "
        "  quantilesExactWeightedArray(0.5, 0.95, 0.99)(latency_sk_v, latency_sk_w) AS q_arr "
        f"  FROM ({proj_leg} UNION ALL {facts_leg}) GROUP BY value "
        f"  HAVING req_count > {min_requests}"
        ") "
        f"ORDER BY {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {key_order} "
        "LIMIT {limit:UInt32}",
        params,
    )


def _hybrid_dim_percentile_batch(
    service: HighScaleService,
    *,
    dimensions: list[str],
    start_time: str | None,
    end_time: str | None,
    sort_column: str,
    epoch_pairs: list[tuple[int, int]],
    edges: _MinuteEdges | None = None,
) -> dict[str, list[dict[str, Any]]]:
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
    params = {**proj_params, **facts_params, "limit": _TOP_N}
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
    stage1_proj = (
        f"SELECT dimension, value, latency_count FROM {perf_table} "
        f"PREWHERE {proj_prewhere} WHERE {proj_where} AND NOT ({proj_excl})"
    )
    stage1_facts = (
        "SELECT out_dim AS dimension, out_val AS value, cnt AS latency_count "
        "FROM ("
        f"  SELECT multiIf({dim_arms}, '') AS out_dim, multiIf({val_arms}, '') AS out_val, count() AS cnt "
        "  FROM ("
        f"    SELECT {', '.join(f'{expr} AS {alias}' for alias, expr in key_projections)}, "
        f"    {_elapsed_us_expr(table)} AS raw_us "
        f"    FROM {table} WHERE {facts_where}"
        "  ) "
        "  WHERE raw_us IS NOT NULL AND isFinite(raw_us) "
        f"  GROUP BY GROUPING SETS ({', '.join(gsets)}) "
        "  HAVING out_dim != '' AND out_val != ''"
        ")"
    )
    stage2_proj = (
        "SELECT dimension, value, latency_count, latency_sum_ms, latency_min_us, latency_max_us, "
        "latency_sk_v, CAST(latency_sk_w, 'Array(UInt64)') AS latency_sk_w "
        f"FROM {perf_table} PREWHERE {proj_prewhere} "
        f"WHERE {proj_where} AND NOT ({proj_excl}) "
        "AND (dimension, value) IN (SELECT dimension, value FROM eligible)"
    )
    elig_checks = [
        f"{alias} IN (SELECT value FROM eligible WHERE dimension = '{d}')"
        for d, (alias, _) in zip(dimensions, key_projections, strict=True)
    ]
    masked_keys = ", ".join(
        f"if({chk}, {alias}, '') AS {alias}"
        for chk, (_, (alias, _)) in zip(elig_checks, zip(dimensions, key_projections, strict=True), strict=True)
    )
    stage2_facts = (
        "SELECT out_dim AS dimension, out_val AS value, cnt AS latency_count, "
        "toNullable(sum_us) AS latency_sum_ms, toNullable(min_us) AS latency_min_us, "
        "toNullable(max_us) AS latency_max_us, lat_m.1 AS latency_sk_v, lat_m.2 AS latency_sk_w "
        "FROM ("
        f"  SELECT multiIf({dim_arms}, '') AS out_dim, multiIf({val_arms}, '') AS out_val, "
        "  count() AS cnt, sum(us) AS sum_us, min(us) AS min_us, max(us) AS max_us, "
        "  sumMap([mid_us], [toUInt64(1)]) AS lat_m "
        "  FROM ("
        f"    WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS _hist_bounds "
        f"    SELECT {', '.join(k for k, _ in key_projections)}, us, {_centroid_expr('us')} AS mid_us "
        "    FROM ("
        f"      SELECT {masked_keys}, raw_us, {_safe_float_expr('raw_us')} AS us "
        "      FROM ("
        f"        SELECT {', '.join(f'{expr} AS {alias}' for alias, expr in key_projections)}, "
        f"        {_elapsed_us_expr(table)} AS raw_us "
        f"        FROM {table} WHERE {facts_where}"
        "      ) "
        f"      WHERE raw_us IS NOT NULL AND isFinite(raw_us) AND ({' OR '.join(elig_checks)})"
        "    )"
        "  ) "
        f"  GROUP BY GROUPING SETS ({', '.join(gsets)}) "
        "  HAVING out_dim != '' AND out_val != ''"
        ")"
    )
    rows = service.client.execute(
        "/* perf:top_dims_fallback */ "
        "WITH eligible AS ("
        f"  SELECT dimension, value FROM ({stage1_proj} UNION ALL {stage1_facts}) "
        f"  GROUP BY dimension, value HAVING sum(latency_count) > {min_reqs_expr}"
        ") "
        "SELECT dimension, value, req_count, "
        "round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
        f"round(if(total_w > 0 AND total_w >= req_count, {p50_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p50_ms, "
        f"round(if(total_w > 0 AND total_w >= req_count, {p95_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p95_ms, "
        f"round(if(total_w > 0 AND total_w >= req_count, {p99_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p99_ms "
        "FROM ("
        "  SELECT dimension, value, sum(latency_count) AS req_count, sum(latency_sum_ms) AS sum_us, "
        "  min(latency_min_us) AS min_us, max(latency_max_us) AS max_us, "
        "  sumArray(latency_sk_w) AS total_w, "
        "  quantilesExactWeightedArray(0.5, 0.95, 0.99)(latency_sk_v, latency_sk_w) AS q_arr "
        f"  FROM ({stage2_proj} UNION ALL {stage2_facts}) "
        "  GROUP BY dimension, value"
        ") "
        f"ORDER BY dimension ASC, {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {tie_expr} "
        "LIMIT {limit:UInt32} BY dimension",
        params,
    )
    grouped: dict[str, list[dict[str, Any]]] = {d: [] for d in dimensions}
    for row in rows:
        dim = str(row.get("dimension") or "")
        if dim in grouped:
            grouped[dim].append(row)
    return grouped


def _weighted(column: str, count_column: str = "latency_count") -> str:
    return f"sum({column} * {count_column}) / nullIf(sum(if({column} IS NOT NULL, {count_column}, 0)), 0)"


def _key_tie_order_sql(is_asn: bool) -> str:
    return "toInt64OrNull(value) ASC NULLS LAST, value ASC" if is_asn else "value ASC"


def _hist_nearest_rank_q_us_sql(q: str, mid_expr: str) -> str:
    """Nearest-rank quantile matching Cloud ``Histogram.quantile(q)`` with min/max clamping."""
    rank = f"greatest(toUInt64(1), least(total_w, toUInt64(ceil({q} * toFloat64(total_w)))))"
    return (
        f"multiIf("
        f"{rank} = 1 AND min_us IS NOT NULL, min_us, "
        f"{rank} = total_w AND max_us IS NOT NULL, max_us, "
        f"{mid_expr} <= 0 AND min_us IS NOT NULL, min_us, "
        f"min_us IS NOT NULL AND max_us IS NOT NULL, greatest(min_us, least(max_us, {mid_expr})), "
        f"{mid_expr})"
    )


def _hist_nearest_rank_us_sql(q: str) -> str:
    """Nearest-rank quantile matching Cloud ``Histogram.quantile(q)`` with min/max clamping."""
    rank = f"greatest(toUInt64(1), least(total_w, toUInt64(ceil({q} * toFloat64(total_w)))))"
    return _hist_nearest_rank_q_us_sql(q, f"arrayFirst((p, c) -> c >= {rank}, sk_pairs, cum_w).1")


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
    sql = (
        f"/* perf:{marker} */ SELECT "
        "value, req_count, "
        "round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
        f"round({_hist_nearest_rank_us_sql('0.5')} / 1000.0, 2) AS p50_ms, "
        f"round({_hist_nearest_rank_us_sql('0.95')} / 1000.0, 2) AS p95_ms, "
        f"round({_hist_nearest_rank_us_sql('0.99')} / 1000.0, 2) AS p99_ms "
        "FROM ("
        "  SELECT *, arrayCumSum(x -> x.2, sk_pairs) AS cum_w, arraySum(x -> x.2, sk_pairs) AS total_w "
        "  FROM ("
        "    SELECT value, sum(cnt) AS req_count, sum(part_sum_us) AS sum_us, "
        "    min(part_min_us) AS min_us, max(part_max_us) AS max_us, "
        "    arraySort(x -> x.1, groupArray((mid_us, toUInt64(cnt)))) AS sk_pairs "
        "    FROM ("
        "      SELECT value, mid_us, count() AS cnt, "
        "      sum(toFloat64(us)) AS part_sum_us, min(toFloat64(us)) AS part_min_us, max(toFloat64(us)) AS part_max_us "
        "      FROM ("
        "        SELECT value, us, "
        "        if(us <= 0, 0.0, "
        "          if(us >= 100 AND us < 60000000, "
        "            sqrt(toFloat64(b_lo) * toFloat64(b_hi)), "
        "            100.0 * pow(600000.0, (toFloat64(s_out) + 0.5) / 672.0))) AS mid_us "
        "        FROM ("
        f"          WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS bounds "
        "          SELECT value, us, "
        "          if(us < 100, least(-1, raw_s), greatest(672, raw_s)) AS s_out, "
        "          bounds[if(s0 + 1 < 672 AND us >= bounds[s0 + 2], s0 + 2, if(s0 > 0 AND us < bounds[s0 + 1], s0, s0 + 1))] AS b_lo, "
        "          bounds[if(s0 + 1 < 672 AND us >= bounds[s0 + 2], s0 + 3, if(s0 > 0 AND us < bounds[s0 + 1], s0 + 1, s0 + 2))] AS b_hi "
        "          FROM ("
        "            SELECT value, us, raw_s, greatest(0, least(671, raw_s)) AS s0 "
        "            FROM ("
        "              SELECT value, toInt64(assumeNotNull(round(raw_elapsed))) AS us, "
        "              toInt32(floor(log(greatest(1.0, toFloat64(abs(toInt64(assumeNotNull(round(raw_elapsed)))))) / 100.0) / log(600000.0) * 672.0)) AS raw_s "
        "              FROM ("
        f"                SELECT {key_expr} AS value, {_elapsed_us_expr(table)} AS raw_elapsed "
        f"                FROM {table} WHERE {where}"
        "              ) "
        "              WHERE value != '' AND raw_elapsed IS NOT NULL AND isFinite(raw_elapsed) AND abs(raw_elapsed) < 9e18"
        "            )"
        "          )"
        "        ) "
        "      ) "
        "      GROUP BY value, mid_us"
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
    gsets = [f"({key_alias}, mid_us)" for key_alias, _ in key_projections]
    dim_arms = ", ".join(
        f"grouping({key_alias}) = 0, '{d}'" for d, (key_alias, _) in zip(dimensions, key_projections, strict=True)
    )
    val_arms = ", ".join(f"grouping({key_alias}) = 0, {key_alias}" for key_alias, _ in key_projections)
    min_reqs_expr = f"if(out_dim = 'asn', {_MIN_ASN_REQUESTS}, {_MIN_URL_REQUESTS})"
    tie_expr = "if(out_dim = 'asn', toInt64OrNull(out_val), CAST(NULL, 'Nullable(Int64)')) ASC NULLS LAST, out_val ASC"
    sql = (
        "/* perf:top_dims_fallback */ "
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
        "        arraySort(x -> x.1, groupArray((mid_us, toUInt64(cnt)))) AS sk_pairs "
        "        FROM ("
        f"          SELECT multiIf({dim_arms}, '') AS out_dim, multiIf({val_arms}, '') AS out_val, "
        "          mid_us, count() AS cnt, "
        "          sum(toFloat64(us)) AS part_sum_us, min(toFloat64(us)) AS part_min_us, max(toFloat64(us)) AS part_max_us "
        "          FROM ("
        f"            SELECT {', '.join(k for k, _ in key_projections)}, us, "
        "            if(us <= 0, 0.0, "
        "              if(us >= 100 AND us < 60000000, "
        "                sqrt(toFloat64(b_lo) * toFloat64(b_hi)), "
        "                100.0 * pow(600000.0, (toFloat64(s_out) + 0.5) / 672.0))) AS mid_us "
        "            FROM ("
        f"              WITH CAST([{HIST_BOUNDS_SQL}] AS Array(Int64)) AS bounds "
        f"              SELECT {', '.join(k for k, _ in key_projections)}, us, "
        "              if(us < 100, least(-1, raw_s), greatest(672, raw_s)) AS s_out, "
        "              bounds[if(s0 + 1 < 672 AND us >= bounds[s0 + 2], s0 + 2, if(s0 > 0 AND us < bounds[s0 + 1], s0, s0 + 1))] AS b_lo, "
        "              bounds[if(s0 + 1 < 672 AND us >= bounds[s0 + 2], s0 + 3, if(s0 > 0 AND us < bounds[s0 + 1], s0 + 1, s0 + 2))] AS b_hi "
        "              FROM ("
        f"                SELECT {', '.join(k for k, _ in key_projections)}, us, raw_s, greatest(0, least(671, raw_s)) AS s0 "
        "                FROM ("
        f"                  SELECT {', '.join(k for k, _ in key_projections)}, toInt64(assumeNotNull(round(raw_elapsed))) AS us, "
        "                  toInt32(floor(log(greatest(1.0, toFloat64(abs(toInt64(assumeNotNull(round(raw_elapsed)))))) / 100.0) / log(600000.0) * 672.0)) AS raw_s "
        "                  FROM ("
        f"                    SELECT {', '.join(f'{expr} AS {alias}' for alias, expr in key_projections)}, "
        f"                    {_elapsed_us_expr(table)} AS raw_elapsed "
        f"                    FROM {table} WHERE {where}"
        "                  ) "
        "                  WHERE raw_elapsed IS NOT NULL AND isFinite(raw_elapsed) AND abs(raw_elapsed) < 9e18"
        "                )"
        "              )"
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


def _projection_percentile_batch(
    service: HighScaleService,
    *,
    dimensions: list[str],
    start_time: str | None,
    end_time: str | None,
    sort_column: str,
    edges: _MinuteEdges | None = None,
    include_legacy: bool = True,
) -> dict[str, list[dict[str, Any]]]:
    """Compute top-N URL and ASN latency percentiles in one ``performance_minute_dimensions`` scan."""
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
    params["limit"] = _TOP_N
    if include_legacy:
        params["dimensions_semantic_version"] = DIMENSIONS_SEMANTIC_VERSION
    perf_table = performance_dimensions_read_table()
    stage_proj = (
        "SELECT dimension, value, latency_count, latency_sum_ms, latency_min_us, latency_max_us, "
        f"latency_sk_v, latency_sk_w FROM {perf_table} "
        f"PREWHERE {proj_prewhere} WHERE {proj_where}"
    )
    if edges:
        table = request_facts_read_table()
        params.update(edges.params)
        asn_key = _asn_key_expr(table)
        key_projections = [("asn_key", asn_key) if d == "asn" else ("url_key", "url") for d in dimensions]
        gsets = [f"({key_alias})" for key_alias, _ in key_projections]
        dim_arms = ", ".join(
            f"grouping({key_alias}) = 0, '{d}'" for d, (key_alias, _) in zip(dimensions, key_projections, strict=True)
        )
        val_arms = ", ".join(f"grouping({key_alias}) = 0, {key_alias}" for key_alias, _ in key_projections)
        edge_inner = (
            f"SELECT {', '.join(f'{expr} AS {alias}' for alias, expr in key_projections)}, "
            f"{_elapsed_us_expr(table)} AS us FROM {table} WHERE {edges.where}"
        )
        edge_leg = (
            "SELECT out_dim AS dimension, out_val AS value, "
            "cnt AS latency_count, toNullable(sum_us) AS latency_sum_ms, toNullable(min_us) AS latency_min_us, "
            "toNullable(max_us) AS latency_max_us, lat_m.1 AS latency_sk_v, lat_m.2 AS latency_sk_w "
            "FROM ("
            f"  SELECT multiIf({dim_arms}, '') AS out_dim, multiIf({val_arms}, '') AS out_val, "
            "  count() AS cnt, sum(us) AS sum_us, min(us) AS min_us, max(us) AS max_us, "
            "  sumMap([assumeNotNull(us)], [toUInt32(1)]) AS lat_m "
            f"  FROM ({edge_inner}) "
            "  WHERE us IS NOT NULL AND isFinite(us) "
            f"  GROUP BY GROUPING SETS ({', '.join(gsets)}) "
            "  HAVING out_dim != '' AND out_val != ''"
            ")"
        )
        stage_source = f"({stage_proj} UNION ALL {edge_leg})"
    else:
        stage_source = f"{perf_table} PREWHERE {proj_prewhere} WHERE {proj_where}"
    min_reqs_expr = f"if(dimension = 'asn', {_MIN_ASN_REQUESTS}, {_MIN_URL_REQUESTS})"
    tie_expr = "if(dimension = 'asn', toInt64OrNull(value), CAST(NULL, 'Nullable(Int64)')) ASC NULLS LAST, value ASC"
    p50_expr = _hist_nearest_rank_q_us_sql("0.5", "q_arr[1]")
    p95_expr = _hist_nearest_rank_q_us_sql("0.95", "q_arr[2]")
    p99_expr = _hist_nearest_rank_q_us_sql("0.99", "q_arr[3]")
    if include_legacy:
        leg_cte = (
            "leg AS ("
            "  SELECT dimension, "
            "  count() AS legacy_rows, "
            "  minMap([toUnixTimestamp(toStartOfHour(bucket_start))], [toUnixTimestamp(bucket_start)]) AS legacy_lo_map, "
            "  maxMap([toUnixTimestamp(toStartOfHour(bucket_start))], [toUnixTimestamp(bucket_start)]) AS legacy_hi_map "
            f"  FROM {perf_table} "
            f"  PREWHERE {proj_prewhere} "
            f"  WHERE {proj_where} AND semantic_version < {{dimensions_semantic_version:UInt8}} "
            "  GROUP BY dimension"
            "), "
        )
        final_select = (
            "SELECT dimension, ranked.value AS value, ranked.req_count AS req_count, "
            "ranked.avg_ms AS avg_ms, ranked.p50_ms AS p50_ms, ranked.p95_ms AS p95_ms, ranked.p99_ms AS p99_ms, "
            "leg.legacy_rows AS legacy_rows, leg.legacy_lo_map AS legacy_lo_map, leg.legacy_hi_map AS legacy_hi_map "
            "FROM ranked FULL OUTER JOIN leg USING (dimension) "
        )
    else:
        leg_cte = ""
        final_select = "SELECT dimension, value, req_count, avg_ms, p50_ms, p95_ms, p99_ms FROM ranked "
    rows = service.client.execute(
        "/* perf:top_dims */ "
        "WITH "
        f"{leg_cte}"
        "ranked AS ("
        "  SELECT dimension, value, req_count, "
        "  round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
        f"  round(if(total_w > 0 AND total_w >= req_count, {p50_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p50_ms, "
        f"  round(if(total_w > 0 AND total_w >= req_count, {p95_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p95_ms, "
        f"  round(if(total_w > 0 AND total_w >= req_count, {p99_expr}, CAST(NULL, 'Nullable(Float64)')) / 1000.0, 2) AS p99_ms "
        "  FROM ("
        "    SELECT dimension, value, "
        "    sum(latency_count) AS req_count, "
        "    sum(latency_sum_ms) AS sum_us, "
        "    min(latency_min_us) AS min_us, "
        "    max(latency_max_us) AS max_us, "
        "    sumArray(latency_sk_w) AS total_w, "
        "    quantilesExactWeightedArray(0.5, 0.95, 0.99)(latency_sk_v, latency_sk_w) AS q_arr "
        f"    FROM {stage_source} GROUP BY dimension, value "
        f"    HAVING req_count > {min_reqs_expr}"
        "  ) "
        f"  ORDER BY dimension ASC, {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {tie_expr} "
        "  LIMIT {limit:UInt32} BY dimension"
        ") "
        f"{final_select}"
        f"ORDER BY dimension ASC, {sort_column} DESC NULLS LAST, avg_ms DESC NULLS LAST, req_count DESC, {tie_expr}",
        params,
    )
    grouped: dict[str, list[dict[str, Any]]] = {d: [] for d in dimensions}
    for row in rows:
        dim = str(row.get("dimension") or "")
        if dim in grouped:
            grouped[dim].append(row)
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
) -> list[dict[str, Any]]:
    where, params = _where(service.service_id, "performance_dimensions", start_time, end_time, dimension=dimension)
    source = f"{performance_dimensions_read_table()} WHERE {where}"
    if edges:
        table = request_facts_read_table()
        params.update(edges.params)
        key = _asn_key_expr(table) if dimension == "asn" else "url"
        # A clipped event is a single exact sample. Merge it before eligibility, quantiles and LIMIT.
        source = (
            "(SELECT value, latency_count, latency_sum_ms, latency_min_us, latency_max_us, "
            "latency_sk_v, latency_sk_w, semantic_version, latency_p50_ms, latency_p95_ms, latency_p99_ms "
            f"FROM {source} UNION ALL "
            "SELECT value, 1, us, us, us, [assumeNotNull(us)], [1], {dimensions_semantic_version:UInt8}, us, us, us "
            f"FROM (SELECT {key} AS value, {_elapsed_us_expr(table)} AS us "
            f"FROM {table} WHERE {edges.where}) WHERE value != '' AND isFinite(us))"
        )
    params["limit"] = _TOP_N
    params["dimensions_semantic_version"] = DIMENSIONS_SEMANTIC_VERSION
    key_order = _key_tie_order_sql(dimension == "asn")
    p50_expr = _hist_nearest_rank_us_sql("0.5")
    p95_expr = _hist_nearest_rank_us_sql("0.95")
    p99_expr = _hist_nearest_rank_us_sql("0.99")
    rows = service.client.execute(
        f"/* perf:{marker} */ SELECT value, req_count, "
        "round(sum_us / nullIf(req_count, 0) / 1000.0, 2) AS avg_ms, "
        f"round(if(total_w > 0 AND total_w >= req_count, {p50_expr}, leg_p50) / 1000.0, 2) AS p50_ms, "
        f"round(if(total_w > 0 AND total_w >= req_count, {p95_expr}, leg_p95) / 1000.0, 2) AS p95_ms, "
        f"round(if(total_w > 0 AND total_w >= req_count, {p99_expr}, leg_p99) / 1000.0, 2) AS p99_ms, "
        "sum(grp_legacy_rows) OVER () AS legacy_rows "
        "FROM ("
        "  SELECT *, arrayCumSum(x -> toUInt64(x.2), sk_pairs) AS cum_w, "
        "  arraySum(x -> toUInt64(x.2), sk_pairs) AS total_w "
        "  FROM ("
        "    SELECT value, "
        "    sum(latency_count) AS req_count, "
        "    sum(latency_sum_ms) AS sum_us, "
        "    min(latency_min_us) AS min_us, "
        "    max(latency_max_us) AS max_us, "
        "    countIf(semantic_version < {dimensions_semantic_version:UInt8}) AS grp_legacy_rows, "
        "    arraySort(x -> x.1, arrayZip(groupArrayArray(latency_sk_v), groupArrayArray(latency_sk_w))) AS sk_pairs, "
        f"    {_weighted('latency_p50_ms')} AS leg_p50, "
        f"    {_weighted('latency_p95_ms')} AS leg_p95, "
        f"    {_weighted('latency_p99_ms')} AS leg_p99 "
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
        f"SELECT multiIf({dim_arms}, '') AS out_dim, "
        f"multiIf({val_arms}, '') AS out_val, "
        "count() AS req_count, "
        "round(avg(elapsed_ms), 2) AS avg_ms, "
        "round(quantile(0.5)(elapsed_ms), 2) AS p50_ms, "
        "round(quantile(0.95)(elapsed_ms), 2) AS p95_ms, "
        "round(quantile(0.99)(elapsed_ms), 2) AS p99_ms "
        "FROM ("
        f"SELECT {', '.join(f'{expr} AS {alias}' for alias, expr in key_projections)}, "
        f"{_elapsed_ms_expr(target)} AS elapsed_ms FROM {target} WHERE {where}"
        ") "
        "WHERE elapsed_ms IS NOT NULL AND isFinite(elapsed_ms) "
        f"GROUP BY GROUPING SETS ({', '.join(gsets)}) "
        f"HAVING {' OR '.join(having_clauses)}"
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
    totals = [0, 0, 0, 0]
    for row in rows:
        for idx, (col, _) in enumerate(_TTL_SUMMARY_BUCKETS):
            totals[idx] += int(row.get(col) or 0)
    return shape_perf_ttl_dist_rows(
        [
            {"bucket": label, "count": count}
            for (_, label), count in zip(_TTL_SUMMARY_BUCKETS, totals, strict=True)
            if count > 0
        ]
    )


def _ttl_facts_totals(where: str, *, table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    ttl_ok = "ttl_val IS NOT NULL AND isFinite(ttl_val)"
    ttl_inner = (
        f"SELECT `_cf_ttl` AS ttl_val, count() AS weight FROM {target} WHERE {where} GROUP BY ttl_val"
        if target == REQUEST_FACTS_V2_TABLE
        else (
            "SELECT toFloat64OrNull(raw_ttl) AS ttl_val, weight FROM ("
            f"SELECT custom_fields['ttl'] AS raw_ttl, count() AS weight FROM {target} WHERE {where} GROUP BY raw_ttl"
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
        "(SELECT ttl_lt_60s, ttl_1m_1h, ttl_1h_1d, ttl_gt_1d "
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
    params["ttl_semantic_version"] = TTL_SEMANTIC_VERSION
    source = f"performance_minute_summary WHERE {where}"
    if edges:
        params.update(edges.params)
        source = (
            "(SELECT bucket_start, ttl_lt_60s, ttl_1m_1h, ttl_1h_1d, ttl_gt_1d, ttl_semantic_version "
            f"FROM {source} UNION ALL SELECT toDateTime(0, 'UTC') AS bucket_start, "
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
    total_reqs = 0
    first_reqs = 0
    last_reqs = 0
    edge_sum = 0.0
    wait_sum = 0.0
    odl_sum = 0.0
    cdl_sum = 0.0
    timeseries: list[dict[str, Any]] = []
    for row in rows:
        t = int(row.get("total_requests") or 0)
        f = int(row.get("first_byte_requests") or 0)
        lb = int(row.get("last_byte_requests") or 0)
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
        if bucket_iso is not None and t > 0:
            avg_pt = shape_waterfall_avg(
                {
                    "edge_processing": (e_s / f) if f else None,
                    "origin_wait": (w_s / f) if f else None,
                    "origin_download": (o_s / lb) if lb else None,
                    "client_download": (c_s / lb) if lb else None,
                }
            )["avg"]
            timeseries.append(
                {
                    "bucket": bucket_iso,
                    "edge_processing": None if avg_pt is None else avg_pt["edge_processing"],
                    "origin_wait": None if avg_pt is None else avg_pt["origin_wait"],
                    "origin_download": None if avg_pt is None else avg_pt["origin_download"],
                    "client_download": None if avg_pt is None else avg_pt["client_download"],
                    "total_requests": t,
                    "first_byte_requests": f,
                    "last_byte_requests": lb,
                }
            )
    timeseries.sort(key=lambda pt: pt["bucket"])
    counts = {
        "total_requests": total_reqs,
        "first_byte_requests": first_reqs,
        "last_byte_requests": last_reqs,
    }
    if total_reqs == 0:
        return {"avg": None, **counts, "timeseries": []}
    overall_avg = shape_waterfall_avg(
        {
            "edge_processing": (edge_sum / first_reqs) if first_reqs else None,
            "origin_wait": (wait_sum / first_reqs) if first_reqs else None,
            "origin_download": (odl_sum / last_reqs) if last_reqs else None,
            "client_download": (cdl_sum / last_reqs) if last_reqs else None,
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
        f"SELECT {bucket_col}count() AS total_requests, "
        "count(ottfb_ms) AS first_byte_requests, count(ottlb_ms) AS last_byte_requests, "
        "sumIf(greatest(0, ttfb_ms - ottfb_ms), isNotNull(ottfb_ms)) AS edge_processing_sum_ms, "
        "sumIf(ottfb_ms, isNotNull(ottfb_ms)) AS origin_wait_sum_ms, "
        "sumIf(greatest(0, ottlb_ms - ottfb_ms), isNotNull(ottlb_ms)) AS origin_download_sum_ms, "
        "sumIf(greatest(0, elapsed_ms - greatest(ottlb_ms, ttfb_ms)), isNotNull(ottlb_ms)) AS client_download_sum_ms, "
        f"{WATERFALL_SEMANTIC_VERSION} AS semantic_version "
        f"FROM (SELECT {bucket_sel}{_elapsed_ms_expr(target)} AS elapsed_ms, {_ttfb_ms_expr(target)} AS ttfb_ms, "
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
        f"countIf({wf_ok}) AS component_count, "
        f"countIf({wf_ok} AND isNotNull(ottfb_ms)) AS first_byte_count, "
        f"countIf({wf_ok} AND isNotNull(ottlb_ms)) AS last_byte_count, "
        f"sumIf(greatest(0, ttfb_ms - ottfb_ms), {wf_ok} AND isNotNull(ottfb_ms)) AS edge_processing_sum_ms, "
        f"sumIf(ottfb_ms, {wf_ok} AND isNotNull(ottfb_ms)) AS origin_wait_sum_ms, "
        f"sumIf(greatest(0, ottlb_ms - ottfb_ms), {wf_ok} AND isNotNull(ottlb_ms)) AS origin_download_sum_ms, "
        f"sumIf(greatest(0, elapsed_ms - greatest(ottlb_ms, ttfb_ms)), {wf_ok} AND isNotNull(ottlb_ms)) AS client_download_sum_ms, "
        f"{WATERFALL_SEMANTIC_VERSION} AS semantic_version, "
        f"countIf({ttl_ok} AND ttl_val < 60) AS ttl_lt_60s, "
        f"countIf({ttl_ok} AND ttl_val >= 60 AND ttl_val < 3600) AS ttl_1m_1h, "
        f"countIf({ttl_ok} AND ttl_val >= 3600 AND ttl_val < 86400) AS ttl_1h_1d, "
        f"countIf({ttl_ok} AND ttl_val >= 86400) AS ttl_gt_1d, "
        f"{TTL_SEMANTIC_VERSION} AS ttl_semantic_version "
        f"FROM (SELECT event_timestamp, {_ttl_float_expr(target)} AS ttl_val, "
        f"{_elapsed_ms_expr(target)} AS elapsed_ms, {_ttfb_ms_expr(target)} AS ttfb_ms, "
        f"{first_ms} AS ottfb_ms, {last_ms} AS ottlb_ms FROM {target} WHERE {where}) "
        "GROUP BY bucket_start ORDER BY bucket_start ASC"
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
        "(SELECT bucket_start, component_count, first_byte_count, last_byte_count, "
        "edge_processing_sum_ms, origin_wait_sum_ms, origin_download_sum_ms, client_download_sum_ms "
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
            "SELECT bucket_start, component_count, first_byte_count, last_byte_count, "
            "edge_processing_sum_ms, origin_wait_sum_ms, origin_download_sum_ms, client_download_sum_ms, "
            "ttl_lt_60s, ttl_1m_1h, ttl_1h_1d, ttl_gt_1d "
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
            f"if(NOT ({wf_proj_excl}), component_count, toUInt64(0)) AS component_count, "
            f"if(NOT ({wf_proj_excl}), first_byte_count, toUInt64(0)) AS first_byte_count, "
            f"if(NOT ({wf_proj_excl}), last_byte_count, toUInt64(0)) AS last_byte_count, "
            f"if(NOT ({wf_proj_excl}), edge_processing_sum_ms, 0.0) AS edge_processing_sum_ms, "
            f"if(NOT ({wf_proj_excl}), origin_wait_sum_ms, 0.0) AS origin_wait_sum_ms, "
            f"if(NOT ({wf_proj_excl}), origin_download_sum_ms, 0.0) AS origin_download_sum_ms, "
            f"if(NOT ({wf_proj_excl}), client_download_sum_ms, 0.0) AS client_download_sum_ms, "
            f"if(NOT ({ttl_proj_excl}), ttl_lt_60s, toUInt64(0)) AS ttl_lt_60s, "
            f"if(NOT ({ttl_proj_excl}), ttl_1m_1h, toUInt64(0)) AS ttl_1m_1h, "
            f"if(NOT ({ttl_proj_excl}), ttl_1h_1d, toUInt64(0)) AS ttl_1h_1d, "
            f"if(NOT ({ttl_proj_excl}), ttl_gt_1d, toUInt64(0)) AS ttl_gt_1d "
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
    params["waterfall_semantic_version"] = WATERFALL_SEMANTIC_VERSION
    params["ttl_semantic_version"] = TTL_SEMANTIC_VERSION
    source = f"performance_minute_summary WHERE {where}"
    if edges:
        params.update(edges.params)
        source = (
            "(SELECT bucket_start, component_count, first_byte_count, last_byte_count, "
            "edge_processing_sum_ms, origin_wait_sum_ms, origin_download_sum_ms, "
            "client_download_sum_ms, semantic_version, "
            "ttl_lt_60s, ttl_1m_1h, ttl_1h_1d, ttl_gt_1d, ttl_semantic_version "
            f"FROM {source} UNION ALL {_waterfall_and_ttl_facts_totals(edges.where, bucket_sec=bucket_sec)})"
        )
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
        params["waterfall_semantic_version"] = WATERFALL_SEMANTIC_VERSION
        source = f"performance_minute_summary WHERE {where}"
        if edges:
            params.update(edges.params)
            source = (
                "(SELECT bucket_start, component_count, first_byte_count, last_byte_count, "
                "edge_processing_sum_ms, origin_wait_sum_ms, origin_download_sum_ms, "
                f"client_download_sum_ms, semantic_version FROM {source} "
                f"UNION ALL {_waterfall_facts_totals(edges.where, bucket_sec=bucket_sec)})"
            )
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
            pre_dim_windows = _legacy_dim_windows_cached(
                service, start_time, end_time, dimensions=dim_wanted, edges=edges, trace=trace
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
                f"/* value:fastly_reported_window */ SELECT sum(requests) AS requests, "
                f"sum(total_bytes) AS bandwidth_bytes FROM {VALUE_SUMMARY_TABLE} "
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
            inner_cols = [
                f"toDateTime(intDiv(toUInt32(event_timestamp), {query_bucket_sec}) * {query_bucket_sec}, 'UTC') AS bucket",
            ]
            outer_with: list[str] = []
            outer_cols: list[str] = ["bucket", "sum(_rows) AS total"]
            if need_cache:
                inner_cols.extend([f"{_CACHE} AS _cache_raw", "count() AS _rows"])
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
                inner_cols.append("count() AS total")
            if need_bytes:
                outer_with.append(f"{_cache_pred('miss', 'pass', 'error')} AS _is_origin")
                inner_cols.append(f"sum({bytes_expr}) AS _sum_bytes")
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
                inner_cols.append(f"countIf({shield_cond}) AS _shield_rows")
                outer_cols.extend(
                    [
                        f"sumIf(_shield_rows, {shield_num_expr}) AS shield_hit",
                        f"sumIf(_shield_rows, {shield_den_expr}) AS shield_cacheable",
                    ]
                )
            if need_waf_threats or need_waf_detail:
                inner_with.append(f"({waf_cond}) AS _is_waf")
                if need_cache:
                    inner_cols.append(f"countIf({waf_blocked_cond}) AS {p}waf_blocked")
                    if need_waf_threats and not for_rollup_edge:
                        outer_cols.append("sum(_waf_blocked) AS threats_cnt")
                elif need_waf_detail:
                    inner_cols.append(f"countIf({waf_blocked_cond}) AS waf_blocked")
                    if need_waf_threats and not for_rollup_edge:
                        inner_cols.append("waf_blocked AS threats_cnt")
                else:
                    inner_cols.append(
                        f"countIf({waf_blocked_cond}) AS {'waf_blocked' if for_rollup_edge else 'threats_cnt'}"
                    )
            if need_waf_basic:
                inner_cols.append(f"countIf({waf_sample_cond}) AS {p}waf_sample_cnt")
                if need_cache:
                    outer_cols.append("sum(_waf_sample_cnt) AS waf_sample_cnt")
            if need_elapsed:
                inner_with.append(f"{_elapsed_us_expr(table)} AS _elapsed_us")
                inner_cols.extend(
                    [
                        "sum(_elapsed_us) AS _sum_elapsed",
                        "count(_elapsed_us) AS _cnt_elapsed",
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
                        f"countIf(_is_waf) AS {p}waf_inspected",
                        f"countIf({waf_not_blocked_cond} AND _has_atk_sig) AS {p}waf_logged",
                        f"countIf({waf_passed_resp_cond} AND NOT _has_atk_sig) AS {p}waf_passed",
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
                inner_cols.append(f"countIf(custom_fields['waf_sig'] != '') AS {p}waf_sig_cnt")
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
                inner_cols.extend(
                    [
                        f"countIf(_proto NOT IN ('', '-', 'NULL')) AS {p}proto_sample_cnt",
                        f"countIf(_proto IN ('3.0', '3', 'HTTP/3', 'HTTP/3.0', 'H3')) AS {p}http3_cnt",
                        f"countIf(_proto IN ('2.0', '2', 'HTTP/2', 'HTTP/2.0', 'H2')) AS {p}h2_cnt",
                        f"countIf(_proto IN ('1.1', 'HTTP/1.1')) AS {p}h11_cnt",
                        f"countIf(_ssl IN ('true', '1', 'false', '0') OR _tls NOT IN ('', '-', 'null')) AS {p}tls_sample_cnt",
                        f"countIf(_ssl IN ('true', '1') OR (_ssl NOT IN ('false', '0') AND _tls NOT IN ('', '-', 'null'))) AS {p}tls_cnt",
                        f"countIf(_ipv6 IN ('true', '1')) AS {p}ipv6_cnt",
                        f"countIf(_ipv6 IN ('true', '1', 'false', '0')) AS {p}ipv6_sample_cnt",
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
                inner_cols.extend(
                    [
                        f"countIf(custom_fields['_bot_name'] != '') AS {p}bot_requests",
                        f"countIf(custom_fields['waf_sig'] != '' AND positionCaseInsensitive(custom_fields['waf_sig'], 'VERIFIED-BOT.') > 0) AS {p}verified_bots",
                        f"countIf(custom_fields['ua'] != '') AS {p}ua_cnt",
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
        ) -> dict[datetime | str, dict[int, int]]:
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
                f"{slot_sql} AS slot, count() AS cnt "
                f"FROM {table} PREWHERE {prewhere_sql} "
                f"WHERE {' AND '.join(where_parts)} "
                "GROUP BY bucket, slot"
            )
            hist_by_bucket: dict[datetime | str, dict[int, int]] = {}
            for hr in service.client.execute(hist_sql, scan_params):
                raw_slot = hr.get("slot")
                cnt = int(hr.get("cnt") or 0)
                if raw_slot is None or cnt <= 0:
                    continue
                key = _edge_hist_bucket_key(hr.get("bucket"))
                bkt_hist = hist_by_bucket.setdefault(key, {})
                slot = int(raw_slot)
                bkt_hist[slot] = bkt_hist.get(slot, 0) + cnt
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

        total_requests = sum(int(b.get("total", 0) or 0) for b in buckets)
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
        has_waf = any(int(b.get("waf_sample_cnt") or 0) > 0 for b in buckets)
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
                result["caching"] = shaped["caching"]
            if "overview" in wanted and "overview" in shaped:
                result["overview"] = shaped["overview"]

        def _apply_reported(reported: dict[str, Any] | None, w_row: dict[str, Any] | None) -> None:
            if reported is None:
                return
            if w_row is None:
                logged_requests = total_requests
                logged_bandwidth_bytes = sum(int(b.get("total_bytes") or 0) for b in buckets)
            elif "_from_buckets" in w_row:
                rep_s, rep_e = w_row["_from_buckets"]
                logged_requests = 0
                logged_bandwidth_bytes = 0
                for b in raw_buckets:
                    b_dt = parse_iso_utc(b.get("bucket"))
                    if b_dt is not None and rep_s <= b_dt < rep_e:
                        logged_requests += int(b.get("total") or 0)
                        logged_bandwidth_bytes += int(b.get("total_bytes") or 0)
            else:
                logged_requests = int(w_row.get("requests") or 0)
                logged_bandwidth_bytes = int(w_row.get("bandwidth_bytes") or 0)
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
                "total_requests": pf["total_requests"],
                "latency_time_series": pf["latency_time_series"],
            }

        def _sec_sum(k: str) -> int:
            return sum(int(b.get(k, 0) or 0) for b in buckets)

        bot_req = 0
        ver_bots = 0
        ua_cnt = 0
        waf_sig_cnt = 0
        if "bots" in wanted:
            if is_real_ch:
                bot_req = sum(int(b.get("bot_requests", 0) or 0) for b in buckets)
                ver_bots = sum(int(b.get("verified_bots", 0) or 0) for b in buckets)
                ua_cnt = sum(int(b.get("ua_cnt", 0) or 0) for b in buckets)
                waf_sig_cnt = sum(int(b.get("waf_sig_cnt", 0) or 0) for b in buckets)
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
                if int(b.get("waf_blocked") or 0):
                    threat_ts.append({"time": t_str, "value": int(b["waf_blocked"]), "category": "blocked"})
                if int(b.get("waf_logged") or 0):
                    threat_ts.append({"time": t_str, "value": int(b["waf_logged"]), "category": "logged"})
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
                return total_requests > 0 and sum(int(b.get(field) or 0) for b in buckets) == total_requests

            result["network"] = _shape_raw_network_buckets(
                buckets,
                total_requests,
                has_protocol=any(int(b.get("proto_sample_cnt") or 0) > 0 for b in buckets),
                has_is_ssl=complete("tls_sample_cnt"),
                has_ipv6=complete("ipv6_sample_cnt"),
            )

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
