"""High-scale session analytics and detail queries."""

from __future__ import annotations

import inspect
import ipaddress
import logging
import sys
import threading
from collections.abc import Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from contextvars import copy_context
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from backend.core import json_compat
from backend.core.clickhouse.client import has_non_publication_subquery
from backend.core.clickhouse.constants import (
    REQUEST_FACTS_V2_TABLE,
    SESSION_GAP_BUCKETS_SETTLED_TABLE,
    SESSION_GAP_BUCKETS_TABLE,
    request_aggregates_read_table,
    request_facts_read_table,
    session_rollup_read_enabled,
)
from backend.core.clickhouse.params import _date_value
from backend.core.clickhouse.rowbinary import _parse_ch_ipv6_or_null
from backend.core.request_telemetry import HighScaleSections
from backend.high_scale._common import (
    REQUEST_FACTS_V2_CLIENT_IP_SQL,
    is_real_clickhouse_client,
    normalize_cache_bound,
    parse_time_window,
    pk_range_or_expr,
    range_value,
    request_filter_clauses,
    request_timestamp_sql,
    visible_fact_clauses,
    visible_publication_fence_sql,
    visible_rollup_publication_fence_sql,
)
from backend.high_scale._common import (
    REQUEST_TIMESTAMP_SQL as _REQUEST_TIMESTAMP,  # noqa: F401
)
from backend.high_scale._common import (
    format_iso_utc_or_empty as _iso,
)
from backend.high_scale.session_settled_rollup import (
    SettledSessionBucketJoin,
    SettledSessionBucketMarker,
    read_settled_session_bucket_joins,
    read_settled_session_buckets,
    split_settled_session_spans,
)
from backend.models.analytics import SessionDetailRequest, SessionsRequest
from backend.repositories.utils.response_cache import (
    ResponseMemo,
    client_cache_token,
    coalesce,
    register_service_cache_invalidator,
    service_digest_key,
)
from backend.repositories.utils.response_shaping import (
    SESSIONS_DEFAULT_MIN_4XX_PCT_FLAG,
    SESSIONS_DEFAULT_MIN_REQS_FLAG,
    SESSIONS_SORTABLE_COLUMNS,
    build_asn_label_map,
    normalize_sessions_sort,
    shape_sessions_envelope,
)
from backend.utils.bounded_cache import BoundedTTLCache
from backend.utils.bounded_cache import CacheRegistry as _CacheRegistry
from backend.utils.date_utils import ensure_utc

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService

_sessions_memo = ResponseMemo(ttl=30.0, maxsize=128)
logger = logging.getLogger(__name__)
_CacheRegistry.register("high_scale.sessions._response_cache", _sessions_memo.cache)
_ja4_dict_cache: BoundedTTLCache[str, tuple[tuple[str, ...], bool, bool]] = BoundedTTLCache(
    maxsize=256, ttl_seconds=60.0, name="high_scale.sessions._ja4_dict_cache"
)
_CacheRegistry.register("high_scale.sessions._ja4_dict_cache", _ja4_dict_cache)
_session_rollup_visibility_cache: BoundedTTLCache[tuple[Any, ...], bool] = BoundedTTLCache(
    maxsize=256, ttl_seconds=5.0, name="session_gap_buckets_visibility"
)
_CacheRegistry.register("high_scale.sessions._session_rollup_visibility_cache", _session_rollup_visibility_cache)
_session_ip_form_cache: BoundedTTLCache[tuple[Any, ...], int] = BoundedTTLCache(
    maxsize=256, ttl_seconds=600.0, name="high_scale.sessions._session_ip_form_cache"
)
_CacheRegistry.register("high_scale.sessions._session_ip_form_cache", _session_ip_form_cache)
_COV_MISS = object()
_session_rollup_coverage_cache: BoundedTTLCache[tuple[Any, ...], Any] = BoundedTTLCache(
    maxsize=256, ttl_seconds=5.0, name="session_gap_buckets_coverage"
)
_CacheRegistry.register("high_scale.sessions._session_rollup_coverage_cache", _session_rollup_coverage_cache)
_settled_w_reqs_cache: BoundedTTLCache[tuple[Any, ...], bool] = BoundedTTLCache(
    maxsize=256, ttl_seconds=300.0, name="high_scale.sessions._settled_w_reqs_cache"
)
_CacheRegistry.register("high_scale.sessions._settled_w_reqs_cache", _settled_w_reqs_cache)


def _invalidate_ja4_dict_cache(service_id: str = "") -> int:
    if not service_id:
        count = len(_ja4_dict_cache)
        _ja4_dict_cache.clear()
        return count
    prefix = f"{service_id}:"
    keys = [k for k in _ja4_dict_cache.keys() if k.startswith(prefix)]
    for k in keys:
        _ja4_dict_cache.pop(k, None)
    return len(keys)


def _invalidate_session_ip_form_cache(service_id: str = "") -> int:
    if not service_id:
        count = len(_session_ip_form_cache)
        _session_ip_form_cache.clear()
        return count
    removed = 0
    for key, _ in _session_ip_form_cache.items():
        if key and key[0] == service_id and _session_ip_form_cache.delete(key):
            removed += 1
    return removed


def _invalidate_session_rollup_visibility_cache(service_id: str = "") -> int:
    if not service_id:
        count = len(_session_rollup_visibility_cache)
        _session_rollup_visibility_cache.clear()
        return count
    removed = 0
    for key, _ in _session_rollup_visibility_cache.items():
        if key and key[0] == service_id and _session_rollup_visibility_cache.delete(key):
            removed += 1
    return removed


def _invalidate_session_rollup_coverage_cache(service_id: str = "") -> int:
    if not service_id:
        count = len(_session_rollup_coverage_cache)
        _session_rollup_coverage_cache.clear()
        return count
    removed = 0
    for key, _ in _session_rollup_coverage_cache.items():
        if key and key[0] == service_id and _session_rollup_coverage_cache.delete(key):
            removed += 1
    return removed


def _invalidate_settled_w_reqs_cache(service_id: str = "") -> int:
    if not service_id:
        count = len(_settled_w_reqs_cache)
        _settled_w_reqs_cache.clear()
        return count
    removed = 0
    for key, _ in _settled_w_reqs_cache.items():
        if key and key[0] == service_id and _settled_w_reqs_cache.delete(key):
            removed += 1
    return removed


register_service_cache_invalidator(_invalidate_ja4_dict_cache)
register_service_cache_invalidator(_invalidate_session_ip_form_cache, on_ingest=False)
register_service_cache_invalidator(_invalidate_session_rollup_visibility_cache, on_ingest=True)
register_service_cache_invalidator(_invalidate_session_rollup_coverage_cache, on_ingest=True)
register_service_cache_invalidator(_invalidate_settled_w_reqs_cache, on_ingest=False)


def _watermark_cache_key(service: HighScaleService) -> tuple[Any, ...] | None:
    wm_raw = getattr(service, "request_watermark", None)
    # Real ClickHouse supplies a lazy callable; skip resolving it to avoid an extra query.
    if wm_raw is None or callable(wm_raw):
        return None
    return (
        wm_raw.owner_epoch,
        wm_raw.coverage_start.isoformat() if isinstance(wm_raw.coverage_start, datetime) else wm_raw.coverage_start,
        wm_raw.coverage_end.isoformat() if isinstance(wm_raw.coverage_end, datetime) else wm_raw.coverage_end,
        wm_raw.last_accepted_cursor,
        wm_raw.last_archived_event_id,
        wm_raw.last_visible_event_id,
        wm_raw.exact,
    )


_sessions_ch_sem = threading.Semaphore(2)
_DEFAULT_MIN_REQS_FLAG = SESSIONS_DEFAULT_MIN_REQS_FLAG
_DEFAULT_MIN_4XX_PCT_FLAG = SESSIONS_DEFAULT_MIN_4XX_PCT_FLAG
_SORTABLE = SESSIONS_SORTABLE_COLUMNS
_HELPER_COLUMNS = (
    "sid",
    "total_sessions",
    "any_rtt",
    "any_ja4",
    "any_edge",
    "any_edge_sid",
    "any_cmcd",
    "streaming_reqs",
    "has_rtt_row",
    "has_edge_sid_row",
    "observed_4xx",
    "observed_5xx",
    "status_missing",
)
_DETAIL_LIMIT = 500
_MAX_PACKED_JA4 = 256
_MAX_ENRICH_TIME_WINDOWS = 16
_IPV6_TRUE_VALUES = ("true", "1", "t", "yes")
_IPV6_FALSE_VALUES = ("false", "0", "f", "no")
_IPV6_TRUE_VALUES_SQL = f"({', '.join(repr(v) for v in _IPV6_TRUE_VALUES)})"
_IPV6_OBSERVED_VALUES_SQL = f"({', '.join(repr(v) for v in (*_IPV6_TRUE_VALUES, *_IPV6_FALSE_VALUES))})"
# Constant-folded via toIPv6 so byte order matches reinterpretAsUInt128 on any host endianness.
_V4_MAPPED_MASK_SQL = "reinterpretAsUInt128(reinterpretAsFixedString(toIPv6('ffff:ffff:ffff:ffff:ffff:ffff::')))"
_V4_MAPPED_PREFIX_SQL = "reinterpretAsUInt128(reinterpretAsFixedString(toIPv6('::ffff:0.0.0.0')))"
_SAMPLE_PROB = "toFloat64OrNull(nullIf(custom_fields['sample_prob'], ''))"


def _request_weight_expr(table: str | None = None) -> str:
    target = request_facts_read_table() if table is None else table
    prob = "`_cf_sample_prob`" if target == REQUEST_FACTS_V2_TABLE else _SAMPLE_PROB
    return f"ifNull(if(isNotNull({prob}) AND isFinite({prob}) AND {prob} > 0 AND {prob} <= 1, 1.0 / {prob}, 1.0), 1.0)"


def _raw_weight_with_sql(table: str) -> tuple[str, str]:
    prob = "`_cf_sample_prob`" if table == REQUEST_FACTS_V2_TABLE else _SAMPLE_PROB
    return (
        f"{prob} AS _sp",
        "ifNull(if(isNotNull(_sp) AND isFinite(_sp) AND _sp > 0 AND _sp <= 1, 1.0 / _sp, 1.0), 1.0)",
    )


_FULL_CTE_SORTS = frozenset({"unique_urls", "median_rtt_ms"})
_INDEX_FAST_SORTS = frozenset({"req_count", "session_start", "session_end", "ip", "ja4"})
_GAP_BUCKET_SECONDS = 1800
_MAX_SESSION_GAP_SPANS = 4
_MAX_SESSION_GAP_BUCKETS = 4
_SUFFIX_MAX_NEEDED = 500
_SUFFIX_INITIAL_BUCKETS = 2
_SUFFIX_LARGE_WINDOW_SLOTS = 24
_SUFFIX_LARGE_WINDOW_INITIAL_BUCKETS = 8
_SUFFIX_MAX_BUCKETS = 16
_SUFFIX_MAX_EXTEND_BUCKETS = 16


def _suffix_initial_buckets(slot_count: int) -> int:
    return _SUFFIX_LARGE_WINDOW_INITIAL_BUCKETS if slot_count >= _SUFFIX_LARGE_WINDOW_SLOTS else _SUFFIX_INITIAL_BUCKETS


# Caps non-replicated fence expansion (<=16 fences) under ClickHouse's 256 KiB default max_query_size.
_BOUNDARY_EDGE_UNION_BATCH_SIZE = 8
# Fits a 24h run (48 full or 49-50 with clipped edges) in 1 query (~10 KiB raw, ~22 KiB with 250 pending IDs) while chunking 7d/30d runs.
_BOUNDARY_FUSED_MAX_LIVE_SLOTS = 64


def _coalesce_30m_spans(buckets: list[datetime]) -> tuple[tuple[datetime, datetime], ...]:
    half_hour = timedelta(seconds=_GAP_BUCKET_SECONDS)
    spans: list[tuple[datetime, datetime]] = []
    for dt in sorted(set(buckets)):
        if spans and spans[-1][1] == dt:
            spans[-1] = (spans[-1][0], dt + half_hour)
        else:
            spans.append((dt, dt + half_hour))
    return tuple(spans)


def _parse_session_gap_buckets(
    cov: dict[str, Any], int_start: datetime, int_end: datetime
) -> tuple[tuple[datetime, ...], tuple[tuple[datetime, datetime], ...]] | None:
    gap_count = int(cov.get("gap_count") or 0)
    if gap_count == 0:
        return (), ()
    window_buckets = int((int_end - int_start).total_seconds() // _GAP_BUCKET_SECONDS)
    if gap_count < 0 or gap_count > _MAX_SESSION_GAP_BUCKETS or gap_count * 2 > window_buckets:
        return None
    raw_buckets = cov.get("gap_buckets")
    if not isinstance(raw_buckets, list) or len(raw_buckets) != gap_count:
        return None
    parsed: list[datetime] = []
    for raw in raw_buckets:
        if isinstance(raw, bool) or not isinstance(raw, int):
            return None
        if raw % _GAP_BUCKET_SECONDS != 0:
            return None
        dt = datetime.fromtimestamp(raw, tz=UTC)
        if not (int_start <= dt < int_end):
            return None
        parsed.append(dt)
    unique = sorted(set(parsed))
    if len(unique) != gap_count:
        return None
    spans = _coalesce_30m_spans(unique)
    if len(spans) > _MAX_SESSION_GAP_SPANS:
        return None
    return tuple(unique), spans


def _session_gap_exclude_sql(gap_buckets: tuple[datetime, ...]) -> str:
    if not gap_buckets:
        return ""
    literals = ", ".join(f"toDateTime('{dt:%Y-%m-%d %H:%M:%S}', 'UTC')" for dt in gap_buckets)
    return f" AND gap_bucket NOT IN ({literals})"


def _log_session_rollup(
    service_id: str,
    reason: str,
    int_start: datetime,
    int_end: datetime,
    *,
    gap_buckets: tuple[datetime, ...] = (),
    gap_spans: tuple[tuple[datetime, datetime], ...] = (),
    s_unfenced: int | None = None,
    gap_count: int | None = None,
    covered_buckets: int | None = None,
    orphan_buckets: int | None = None,
    uncovered_buckets: int | None = None,
    short_buckets: int | None = None,
) -> None:
    logger.info(
        "sessions_rollup service=%s reason=%s window=%s..%s covered=%s gap_count=%s "
        "orphan=%s uncovered=%s short=%s s_unfenced=%s gap_buckets=%s gap_spans=%s",
        service_id,
        reason,
        int_start.isoformat(),
        int_end.isoformat(),
        covered_buckets,
        gap_count if gap_count is not None else len(gap_buckets),
        orphan_buckets,
        uncovered_buckets,
        short_buckets,
        s_unfenced,
        [dt.isoformat() for dt in gap_buckets],
        [[lo.isoformat(), hi.isoformat()] for lo, hi in gap_spans],
    )


def _split_30m_window(
    start_dt: datetime, end_dt: datetime
) -> tuple[datetime, datetime, list[tuple[datetime, datetime]]]:
    """Split ``[start_dt, end_dt)`` into aligned interior 30m buckets and disjoint raw edges."""
    start_utc = ensure_utc(start_dt)
    end_utc = ensure_utc(end_dt)
    start_s = int(start_utc.timestamp())
    end_s = int(end_utc.timestamp())
    floor_start_s = start_s - (start_s % _GAP_BUCKET_SECONDS)
    int_start_s = (
        floor_start_s
        if (start_s == floor_start_s and start_utc.microsecond == 0)
        else floor_start_s + _GAP_BUCKET_SECONDS
    )
    int_end_s = end_s - (end_s % _GAP_BUCKET_SECONDS)
    int_start = datetime.fromtimestamp(int_start_s, tz=UTC)
    int_end = datetime.fromtimestamp(int_end_s, tz=UTC)
    edges: list[tuple[datetime, datetime]] = []
    if start_utc < int_start:
        edges.append((start_utc, int_start))
    if int_end < end_utc:
        edges.append((int_end, end_utc))
    return int_start, int_end, edges


def _subtract_30m_buckets(
    spans: tuple[tuple[int, int], ...], buckets: tuple[datetime, ...]
) -> tuple[tuple[int, int], ...]:
    if not spans or not buckets:
        return spans
    excluded = {int(dt.timestamp()) for dt in buckets}
    out: list[tuple[int, int]] = []
    for lo, hi in spans:
        for b in range(lo, hi, _GAP_BUCKET_SECONDS):
            if b in excluded:
                continue
            if out and b == out[-1][1]:
                out[-1] = (out[-1][0], b + _GAP_BUCKET_SECONDS)
            else:
                out.append((b, b + _GAP_BUCKET_SECONDS))
    return tuple(out)


_SettledSnapshot = tuple[int, int, Mapping[int, SettledSessionBucketMarker]]


_SESSION_WEIGHT_W_COND = "(w_b_reqs > 0 OR w_b_reqs < 0 OR NOT isFinite(w_b_reqs))"
_SESSION_WEIGHT_U_COND = "((w_b_reqs = 0 AND b_reqs > 0) OR w_b_reqs < 0 OR NOT isFinite(w_b_reqs))"


def _session_rollup_weight_mode(cov: Mapping[str, Any]) -> str:
    if "s_w_rows" in cov and "s_u_rows" in cov:
        has_w = int(cov.get("s_w_rows") or 0) > 0
        has_u = int(cov.get("s_u_rows") or 0) > 0
        if has_w and not has_u:
            return "weighted"
        if has_u and not has_w:
            return "unweighted"
    return "mixed"


def _coalesce_int_spans(spans: list[tuple[int, int]]) -> list[tuple[int, int]]:
    merged: list[tuple[int, int]] = []
    for lo, hi in sorted(spans):
        if hi <= lo:
            continue
        if merged and lo <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
        else:
            merged.append((lo, hi))
    return merged


def _store_live_edge_coverage_row(
    service: HighScaleService,
    b_start: datetime,
    vis_key: tuple[Any, ...],
    cov_key: tuple[Any, ...],
    cached_vis: bool | None,
    row: Mapping[str, Any],
) -> bool:
    b_end = b_start + timedelta(seconds=_GAP_BUCKET_SECONDS)
    bucket_check_vis = cached_vis is None
    s_unfenced = int(row.get("s_unfenced") or 0) if bucket_check_vis else 0
    has_sess = int(row.get("has_sess") or 0)
    has_agg = int(row.get("has_agg") or 0)
    sess_reqs = int(row.get("m_sess_reqs") or 0)
    agg_reqs = int(row.get("m_agg_reqs") or 0)
    covered_ok = has_sess == 1 and sess_reqs > 0 and has_agg == 1 and sess_reqs == agg_reqs
    if bucket_check_vis:
        if s_unfenced == 0:
            _session_rollup_visibility_cache[vis_key] = True
        else:
            _session_rollup_coverage_cache.pop(cov_key, None)
            if not covered_ok and sess_reqs <= 0:
                _session_rollup_visibility_cache[vis_key] = False
                _log_session_rollup(service.service_id, "unfenced_rows", b_start, b_end, s_unfenced=s_unfenced)
                return False
            _session_rollup_visibility_cache.pop(vis_key, None)
    if covered_ok:
        if s_unfenced == 0:
            _session_rollup_coverage_cache[cov_key] = (((), ()), _session_rollup_weight_mode(row))
        return True
    if s_unfenced == 0:
        _session_rollup_coverage_cache[cov_key] = _COV_MISS
    return False


def _fetch_session_rollup_coverage(
    service: HighScaleService,
    int_start: datetime,
    int_end: datetime,
    *,
    include_settled: bool,
    return_weight_mode: bool = False,
    settled_bounds: tuple[datetime, datetime] | None = None,
    return_settled_snapshot: bool = False,
) -> Any:
    token = client_cache_token(service.client)
    wm = _watermark_cache_key(service)
    vis_key = (
        service.service_id,
        token,
        normalize_cache_bound(int_start),
        normalize_cache_bound(int_end),
    )
    base_cov_key = (*vis_key, wm)
    cov_key = (*base_cov_key, "settled") if include_settled else base_cov_key
    cached_vis = _session_rollup_visibility_cache.get(vis_key)
    if not include_settled and cached_vis is False:
        _log_session_rollup(service.service_id, "unfenced_cached", int_start, int_end)
        return None
    if include_settled:
        cached_cov = _session_rollup_coverage_cache.get(cov_key)
        if cached_cov is _COV_MISS:
            return None
        if cached_cov is not None:
            packed = cached_cov if return_weight_mode else cached_cov[0]
            return (packed, None) if return_settled_snapshot else packed
    elif cached_vis is True:
        cached_cov = _session_rollup_coverage_cache.get(cov_key)
        if cached_cov is _COV_MISS:
            return None
        if cached_cov is not None:
            packed = cached_cov if return_weight_mode else cached_cov[0]
            return (packed, None) if return_settled_snapshot else packed

    def _fetch() -> tuple[Any, _SettledSnapshot | None]:
        inner_vis = _session_rollup_visibility_cache.get(vis_key)
        settled_snapshot: _SettledSnapshot | None = None
        extra_edges: list[tuple[int, datetime, tuple[Any, ...], tuple[Any, ...], bool | None]] = []
        core_s = int(ensure_utc(int_start).timestamp())
        core_e = int(ensure_utc(int_end).timestamp())
        if include_settled:
            inner_cov = _session_rollup_coverage_cache.get(cov_key)
            if inner_cov is _COV_MISS:
                return None, None
            if inner_cov is not None:
                return inner_cov, None
            if settled_bounds is not None:
                q_start = min(ensure_utc(int_start), ensure_utc(settled_bounds[0]))
                q_end = max(ensure_utc(int_end), ensure_utc(settled_bounds[1]))
            else:
                q_start = ensure_utc(int_start)
                q_end = ensure_utc(int_end)
            settled_map = read_settled_session_buckets(service.client, service.service_id, q_start, q_end)
            settled_snapshot = (int(q_start.timestamp()), int(q_end.timestamp()), settled_map)
            settled_pairs, unsettled_spans = split_settled_session_spans(int_start, int_end, settled_map)
            nonzero_settled = tuple((b, settled_map[b]) for b, _ in settled_pairs if settled_map[b].source_requests > 0)
            # Fold unsettled partial edge buckets from settled_bounds into this query so boundary_totals hits cache.
            if settled_bounds is not None:
                sb_s = int(ensure_utc(settled_bounds[0]).timestamp())
                sb_e = int(ensure_utc(settled_bounds[1]).timestamp())
                candidate_edges: list[int] = []
                if sb_s <= core_s - _GAP_BUCKET_SECONDS and (core_s - _GAP_BUCKET_SECONDS) % _GAP_BUCKET_SECONDS == 0:
                    candidate_edges.append(core_s - _GAP_BUCKET_SECONDS)
                if (
                    sb_e >= core_e + _GAP_BUCKET_SECONDS
                    and core_e % _GAP_BUCKET_SECONDS == 0
                    and core_e not in candidate_edges
                ):
                    candidate_edges.append(core_e)
                for b_s in candidate_edges:
                    marker = settled_map.get(b_s)
                    if marker is not None and marker.generation > 0:
                        continue
                    e_start = datetime.fromtimestamp(b_s, tz=UTC)
                    e_end = e_start + timedelta(seconds=_GAP_BUCKET_SECONDS)
                    e_vis_key = (
                        service.service_id,
                        token,
                        normalize_cache_bound(e_start),
                        normalize_cache_bound(e_end),
                    )
                    e_cov_key = (*e_vis_key, wm)
                    e_cached_vis = _session_rollup_visibility_cache.get(e_vis_key)
                    if e_cached_vis is False:
                        continue
                    if e_cached_vis is True and _session_rollup_coverage_cache.get(e_cov_key) is not None:
                        continue
                    extra_edges.append((b_s, e_start, e_vis_key, e_cov_key, e_cached_vis))
        else:
            settled_pairs = ()
            unsettled_spans = ((core_s, core_e),)
            nonzero_settled = ()
        if not settled_pairs and inner_vis is False:
            _log_session_rollup(service.service_id, "unfenced_cached", int_start, int_end)
            return None, settled_snapshot
        if not include_settled and inner_vis is True:
            inner_cov = _session_rollup_coverage_cache.get(cov_key)
            if inner_cov is _COV_MISS:
                return None, None
            if inner_cov is not None:
                return inner_cov, None
        has_live = bool(unsettled_spans) or bool(extra_edges)
        core_include_vis = bool(unsettled_spans) and inner_vis is None
        include_visibility = core_include_vis or any(e[4] is None for e in extra_edges)
        sess_fence = visible_rollup_publication_fence_sql("session_gap_buckets")
        agg_table = request_aggregates_read_table()
        agg_fence = visible_publication_fence_sql("request_aggregate")
        gap_cond = "(has_agg = 0 AND has_sess = 1) OR (has_agg = 1 AND (has_sess = 0 OR m_sess_reqs != m_agg_reqs))"
        if extra_edges:
            in_core = f"(toUnixTimestamp(gap_bucket) >= {core_s} AND toUnixTimestamp(gap_bucket) < {core_e})"
            select_cols = [
                f"sumIf(m_sess_reqs, {in_core} AND NOT ({gap_cond})) AS sess_reqs",
                f"countIf({in_core} AND has_sess = 1 AND NOT ({gap_cond})) AS covered_buckets",
                f"countIf({in_core} AND has_agg = 0 AND has_sess = 1) AS orphan_buckets",
                f"countIf({in_core} AND has_agg = 1 AND has_sess = 0) AS uncovered_buckets",
                f"countIf({in_core} AND has_agg = 1 AND has_sess = 1 AND m_sess_reqs != m_agg_reqs) AS short_buckets",
                f"countIf({in_core} AND ({gap_cond})) AS gap_count",
                f"arraySort(groupArrayIf({_MAX_SESSION_GAP_BUCKETS})("
                f"toUInt32(toUnixTimestamp(gap_bucket)), {in_core} AND ({gap_cond}))) AS gap_buckets",
                f"sumIf(m_w_rows, {in_core}) AS s_w_rows",
                f"sumIf(m_u_rows, {in_core}) AS s_u_rows",
            ]
        else:
            in_core = ""
            select_cols = [
                "sumIf(m_sess_reqs, NOT (" + gap_cond + ")) AS sess_reqs",
                f"countIf(has_sess = 1 AND NOT ({gap_cond})) AS covered_buckets",
                "countIf(has_agg = 0 AND has_sess = 1) AS orphan_buckets",
                "countIf(has_agg = 1 AND has_sess = 0) AS uncovered_buckets",
                "countIf(has_agg = 1 AND has_sess = 1 AND m_sess_reqs != m_agg_reqs) AS short_buckets",
                f"countIf({gap_cond}) AS gap_count",
                f"arraySort(groupArrayIf({_MAX_SESSION_GAP_BUCKETS})("
                f"toUInt32(toUnixTimestamp(gap_bucket)), {gap_cond})) AS gap_buckets",
                "sum(m_w_rows) AS s_w_rows",
                "sum(m_u_rows) AS s_u_rows",
            ]
        sess_branches: list[str] = []
        mid_weight = ",\n                sum(w_rows) AS m_w_rows,\n                sum(u_rows) AS m_u_rows"
        zero_weight = ",\n                    toUInt64(0) AS w_rows,\n                    toUInt64(0) AS u_rows"
        if include_visibility:
            select_cols.append(
                f"sumIf(m_unfenced, {in_core}) AS s_unfenced" if extra_edges else "sum(m_unfenced) AS s_unfenced"
            )
            mid_unfenced = ",\n                sum(unfenced_rows) AS m_unfenced"
            zero_unfenced = ",\n                    toUInt64(0) AS unfenced_rows"
        else:
            mid_unfenced = ""
            zero_unfenced = ""
        if extra_edges:
            edge_unf_col = "m_unfenced" if include_visibility else "toUInt64(0)"
            select_cols.append(
                "groupArrayIf((toUInt32(toUnixTimestamp(gap_bucket)), has_sess, has_agg, m_sess_reqs, m_agg_reqs, "
                f"m_w_rows, m_u_rows, {edge_unf_col}), NOT {in_core}) AS edge_stats"
            )
        if nonzero_settled:
            pairs_lit = ", ".join(f"(toUInt32({b}), toUInt64({m.source_requests}))" for b, m in nonzero_settled)
            sess_branches.append(
                "SELECT\n"
                "                    toDateTime(t.1, 'UTC') AS gap_bucket,\n"
                "                    toUInt8(1) AS has_sess,\n"
                "                    toUInt8(0) AS has_agg,\n"
                "                    t.2 AS sess_reqs,\n"
                f"                    toUInt64(0) AS agg_reqs{zero_weight}{zero_unfenced}\n"
                f"                FROM (SELECT arrayJoin([{pairs_lit}]) AS t)"
            )
        if has_live:
            live_spans = _coalesce_int_spans(
                [*unsettled_spans, *((b_s, b_s + _GAP_BUCKET_SECONDS) for b_s, *_rest in extra_edges)]
            )
            live_time_pred = (
                f"AND {pk_range_or_expr(live_spans, column='gap_bucket')}"
                if (settled_pairs or extra_edges)
                else "AND gap_bucket >= {sgb_start:DateTime64(3)}\n                  AND gap_bucket < {sgb_end:DateTime64(3)}"
            )
            w_cond = _SESSION_WEIGHT_W_COND
            u_cond = _SESSION_WEIGHT_U_COND
            if include_visibility:
                sess_vis_pred = f"publication_state='visible' AND {sess_fence}"
                sess_branches.append(f"""SELECT
                    toDateTime(gap_bucket, 'UTC') AS gap_bucket,
                    toUInt8(countIf({sess_vis_pred}) > 0) AS has_sess,
                    toUInt8(0) AS has_agg,
                    toUInt64(sumIf(b_reqs, {sess_vis_pred})) AS sess_reqs,
                    toUInt64(0) AS agg_reqs,
                    toUInt64(countIf({w_cond} AND {sess_vis_pred})) AS w_rows,
                    toUInt64(countIf({u_cond} AND {sess_vis_pred})) AS u_rows,
                    toUInt64(countIf(NOT ({sess_vis_pred}))) AS unfenced_rows
                FROM {SESSION_GAP_BUCKETS_TABLE}
                WHERE service_id={{service_id:String}}
                  {live_time_pred}
                GROUP BY gap_bucket""")
            else:
                sess_branches.append(f"""SELECT
                    toDateTime(gap_bucket, 'UTC') AS gap_bucket,
                    toUInt8(1) AS has_sess,
                    toUInt8(0) AS has_agg,
                    toUInt64(sum(b_reqs)) AS sess_reqs,
                    toUInt64(0) AS agg_reqs,
                    toUInt64(countIf({w_cond})) AS w_rows,
                    toUInt64(countIf({u_cond})) AS u_rows
                FROM {SESSION_GAP_BUCKETS_TABLE}
                WHERE service_id={{service_id:String}}
                  AND publication_state='visible'
                  AND {sess_fence}
                  {live_time_pred}
                GROUP BY gap_bucket""")
        if extra_edges:
            agg_spans = _coalesce_int_spans(
                [(core_s, core_e), *((b_s, b_s + _GAP_BUCKET_SECONDS) for b_s, *_rest in extra_edges)]
            )
            agg_time_pred = f"AND {pk_range_or_expr(agg_spans, column='bucket_start')}"
        else:
            agg_time_pred = (
                "AND bucket_start >= {sgb_start:DateTime64(3)}\n"
                "                  AND bucket_start < {sgb_end:DateTime64(3)}"
            )
        agg_branch = f"""SELECT
                    toStartOfInterval(toDateTime(bucket_start, 'UTC'), INTERVAL 1800 SECOND) AS gap_bucket,
                    toUInt8(0) AS has_sess,
                    toUInt8(1) AS has_agg,
                    toUInt64(0) AS sess_reqs,
                    toUInt64(sum(request_count)) AS agg_reqs{zero_weight}{zero_unfenced}
                FROM {agg_table}
                WHERE service_id={{service_id:String}}
                  AND {agg_fence}
                  {agg_time_pred}
                  AND dimension = 'status'
                GROUP BY gap_bucket"""
        union_sql = "\n                UNION ALL\n                ".join([*sess_branches, agg_branch])
        cov_sql = f"""
        /* sessions:rollup_coverage */
        SELECT {", ".join(select_cols)}
        FROM (
            SELECT
                gap_bucket,
                max(has_sess) AS has_sess,
                max(has_agg) AS has_agg,
                sum(sess_reqs) AS m_sess_reqs,
                sum(agg_reqs) AS m_agg_reqs{mid_weight}{mid_unfenced}
            FROM (
                {union_sql}
            )
            GROUP BY gap_bucket
        )
    """
        cov_rows = service.client.execute(
            cov_sql,
            {"service_id": service.service_id, "sgb_start": int_start, "sgb_end": int_end},
        )
        if not cov_rows:
            _log_session_rollup(service.service_id, "empty_coverage", int_start, int_end)
            _session_rollup_coverage_cache[cov_key] = _COV_MISS
            return None, settled_snapshot
        cov = cov_rows[0]
        if extra_edges:
            edge_by_epoch = {
                int(item[0]): {
                    "has_sess": item[1],
                    "has_agg": item[2],
                    "m_sess_reqs": item[3],
                    "m_agg_reqs": item[4],
                    "s_w_rows": item[5],
                    "s_u_rows": item[6],
                    "s_unfenced": item[7],
                }
                for item in (cov.get("edge_stats") or ())
            }
            for e_b_s, e_start, e_vis_key, e_cov_key, e_cached_vis in extra_edges:
                _store_live_edge_coverage_row(
                    service,
                    e_start,
                    e_vis_key,
                    e_cov_key,
                    e_cached_vis,
                    edge_by_epoch.get(e_b_s, {}),
                )
        s_unfenced = int(cov.get("s_unfenced") or 0) if core_include_vis else 0
        covered_buckets = int(cov.get("covered_buckets") or 0)
        orphan_buckets = int(cov.get("orphan_buckets") or 0)
        uncovered_buckets = int(cov.get("uncovered_buckets") or 0)
        short_buckets = int(cov.get("short_buckets") or 0)
        gap_count = int(cov.get("gap_count") or 0)
        sess_reqs = int(cov.get("sess_reqs") or 0)
        if core_include_vis:
            if s_unfenced == 0:
                _session_rollup_visibility_cache[vis_key] = True
            else:
                _session_rollup_coverage_cache.pop(cov_key, None)
                if not settled_pairs and (covered_buckets <= 0 or sess_reqs <= 0):
                    _session_rollup_visibility_cache[vis_key] = False
                    _log_session_rollup(service.service_id, "unfenced_rows", int_start, int_end, s_unfenced=s_unfenced)
                    return None, settled_snapshot
                _session_rollup_visibility_cache.pop(vis_key, None)
        if covered_buckets <= 0 or sess_reqs <= 0:
            _log_session_rollup(
                service.service_id,
                "no_covered_buckets",
                int_start,
                int_end,
                s_unfenced=s_unfenced,
                covered_buckets=covered_buckets,
                gap_count=gap_count,
                orphan_buckets=orphan_buckets,
                uncovered_buckets=uncovered_buckets,
                short_buckets=short_buckets,
            )
            if s_unfenced == 0:
                _session_rollup_coverage_cache[cov_key] = _COV_MISS
            return None, settled_snapshot
        parsed = _parse_session_gap_buckets(cov, int_start, int_end)
        if parsed is None:
            _log_session_rollup(
                service.service_id,
                "gap_limit_exceeded",
                int_start,
                int_end,
                s_unfenced=s_unfenced,
                covered_buckets=covered_buckets,
                gap_count=gap_count,
                orphan_buckets=orphan_buckets,
                uncovered_buckets=uncovered_buckets,
                short_buckets=short_buckets,
            )
            if s_unfenced == 0:
                _session_rollup_coverage_cache[cov_key] = _COV_MISS
            return None, settled_snapshot
        gap_buckets, gap_spans = parsed
        if gap_buckets or s_unfenced > 0:
            _log_session_rollup(
                service.service_id,
                "stitching_gaps" if gap_buckets else "unfenced_rows_fenced",
                int_start,
                int_end,
                gap_buckets=gap_buckets,
                gap_spans=gap_spans,
                s_unfenced=s_unfenced,
                covered_buckets=covered_buckets,
                gap_count=gap_count,
                orphan_buckets=orphan_buckets,
                uncovered_buckets=uncovered_buckets,
                short_buckets=short_buckets,
            )
        weight_mode = _session_rollup_weight_mode(cov)
        if include_settled:
            active_settled = tuple((b, m.generation) for b, m in nonzero_settled)
            value: Any = (gap_buckets, gap_spans, active_settled, unsettled_spans)
        else:
            value = (gap_buckets, gap_spans)
        packed = (value, weight_mode)
        if s_unfenced == 0:
            _session_rollup_coverage_cache[cov_key] = packed
        return packed, settled_snapshot

    raw_result, _ = coalesce(f"hs_sess_cov:{cov_key}", _fetch)
    packed, settled_snapshot = raw_result
    if packed is None:
        return None
    out = packed if return_weight_mode else packed[0]
    return (out, settled_snapshot) if return_settled_snapshot else out


def _session_rollup_coverage(
    service: HighScaleService, int_start: datetime, int_end: datetime
) -> tuple[tuple[datetime, ...], tuple[tuple[datetime, datetime], ...]] | None:
    return _fetch_session_rollup_coverage(service, int_start, int_end, include_settled=False)


def _session_rollup_coverage_with_settled(
    service: HighScaleService, int_start: datetime, int_end: datetime
) -> (
    tuple[
        tuple[datetime, ...],
        tuple[tuple[datetime, datetime], ...],
        tuple[tuple[int, int], ...],
        tuple[tuple[int, int], ...],
    ]
    | None
):
    return _fetch_session_rollup_coverage(service, int_start, int_end, include_settled=True)


def _precise_time_bounds(
    req_ts_sql: str, start_dt: datetime, end_dt: datetime, *, start: str, end: str, end_floor: str
) -> list[str]:
    """Millisecond bounds that recover the precise timestamp only for rows in the first and last second."""
    if req_ts_sql == "event_timestamp":
        return [
            *([f"event_timestamp >= {{{start}:DateTime64(3)}}"] if start_dt.microsecond else []),
            *([f"event_timestamp < {{{end}:DateTime64(3)}}"] if end_dt.microsecond else []),
        ]
    bounds = []
    if start_dt.microsecond:
        bounds.append(f"(event_timestamp >= {{{start}:DateTime64(3)}} OR {req_ts_sql} >= {{{start}:DateTime64(3)}})")
    if end_dt.microsecond:
        bounds.append(f"(event_timestamp < {{{end_floor}:DateTime64(3)}} OR {req_ts_sql} < {{{end}:DateTime64(3)}})")
    return bounds


@dataclass(frozen=True)
class _RawSessionArm:
    """One raw ``request_facts`` range feeding a sessions page."""

    timestamp: str
    filter_sql: str
    start_param: str
    end_param: str


@dataclass(frozen=True)
class _SessionPageSources:
    table: str
    arms: tuple[_RawSessionArm, ...]
    rollup_filter_sql: str | None = None
    settled_rollup_filter_sql: str | None = None
    live_weight_mode: str = "mixed"
    settled_pairs: tuple[tuple[int, int], ...] = ()
    settled_w_ready: bool = False

    @property
    def has_rollup(self) -> bool:
        return self.rollup_filter_sql is not None or self.settled_rollup_filter_sql is not None


def _settled_pairs_have_w_reqs(
    service: HighScaleService,
    settled_pairs: tuple[tuple[int, int], ...],
    settled_snapshot: _SettledSnapshot | None,
) -> bool:
    if not settled_pairs:
        return False
    cache_key = (service.service_id, client_cache_token(service.client), settled_pairs)
    if settled_snapshot is not None:
        _snap_s, _snap_e, snap_map = settled_snapshot
        all_present = True
        ready = True
        for b, _g in settled_pairs:
            marker = snap_map.get(b)
            if marker is None:
                all_present = False
                break
            if not (
                marker.source_digest.startswith("sha256-v2:")
                or marker.source_w_requests > 0
                or marker.source_requests == 0
            ):
                ready = False
                break
        if all_present:
            _settled_w_reqs_cache.set(cache_key, ready)
            return ready
    cached = _settled_w_reqs_cache.get(cache_key)
    return bool(cached) if cached is not None else False


def _settled_req_expr(settled_w_ready: bool) -> str:
    return "w_b_reqs" if settled_w_ready else "if(w_b_reqs > 0, w_b_reqs, toFloat64(b_reqs))"


def _rollup_ip_render_sql(ip_col: str = "client_ip") -> str:
    return (
        "if("
        "has_ip = 0, "
        "'', "
        "if("
        f"bitAnd(reinterpretAsUInt128(reinterpretAsFixedString({ip_col})), {_V4_MAPPED_MASK_SQL}) = {_V4_MAPPED_PREFIX_SQL}, "
        f"substring(IPv6NumToString({ip_col}), 8), "
        f"IPv6NumToString({ip_col})"
        "))"
    )


def _session_rollup_sources(
    service: HighScaleService,
    *,
    table: str,
    req_ts_sql: str,
    int_start: datetime,
    int_end: datetime,
    edges: list[tuple[datetime, datetime]],
    is_real_ch: bool,
    gap_buckets: tuple[datetime, ...] = (),
    gap_spans: tuple[tuple[datetime, datetime], ...] = (),
    settled_pairs: tuple[tuple[int, int], ...] = (),
    unsettled_spans: tuple[tuple[int, int], ...] | None = None,
    live_weight_mode: str = "mixed",
    settled_w_ready: bool = False,
) -> tuple[_SessionPageSources, dict[str, Any]]:
    sess_fence = visible_rollup_publication_fence_sql("session_gap_buckets")
    eff_sess_fence = (
        service.client.rewrite_publication_fence(sess_fence, {"service_id": service.service_id})
        if is_real_ch and hasattr(service.client, "rewrite_publication_fence")
        else sess_fence
    )
    extra_params: dict[str, Any] = {"sgb_start": int_start, "sgb_end": int_end}
    gap_exclude_sql = _session_gap_exclude_sql(gap_buckets)
    excluded_ts = {int(dt.timestamp()) for dt in gap_buckets}
    active_settled = tuple((b, g) for b, g in settled_pairs if b not in excluded_ts)
    settled_rollup_filter_sql: str | None = None
    if active_settled:
        pairs_sql = ", ".join(f"(toDateTime({b}, 'UTC'), toUInt64({g}))" for b, g in active_settled)
        settled_rollup_filter_sql = f"""PREWHERE service_id={{service_id:String}}
          AND (gap_bucket, generation) IN ({pairs_sql})"""
    rollup_filter_sql: str | None
    if unsettled_spans is None:
        rollup_filter_sql = f"""PREWHERE service_id={{service_id:String}}
          AND gap_bucket >= {{sgb_start:DateTime64(3)}}
          AND gap_bucket < {{sgb_end:DateTime64(3)}}{gap_exclude_sql}
          AND publication_state='visible'
        WHERE {eff_sess_fence}"""
    else:
        active_live_spans = _subtract_30m_buckets(unsettled_spans, gap_buckets)
        if not active_live_spans:
            rollup_filter_sql = None
        elif not settled_pairs:
            rollup_filter_sql = f"""PREWHERE service_id={{service_id:String}}
          AND gap_bucket >= {{sgb_start:DateTime64(3)}}
          AND gap_bucket < {{sgb_end:DateTime64(3)}}{gap_exclude_sql}
          AND publication_state='visible'
        WHERE {eff_sess_fence}"""
        else:
            live_range_sql = pk_range_or_expr(list(active_live_spans), column="gap_bucket")
            rollup_filter_sql = f"""PREWHERE service_id={{service_id:String}}
          AND {live_range_sql}
          AND publication_state='visible'
        WHERE {eff_sess_fence}"""
    arms: list[_RawSessionArm] = []
    raw_spans: list[tuple[datetime, datetime]] = []
    for span_start, span_end in sorted([*edges, *gap_spans]):
        if span_end <= span_start:
            continue
        if (
            raw_spans
            and span_start <= raw_spans[-1][1]
            and (
                table == REQUEST_FACTS_V2_TABLE
                or not is_real_ch
                or bool(raw_spans[-1][0].microsecond or raw_spans[-1][1].microsecond)
                == bool(span_start.microsecond or span_end.microsecond)
            )
        ):
            raw_spans[-1] = (raw_spans[-1][0], max(raw_spans[-1][1], span_end))
        else:
            raw_spans.append((span_start, span_end))
    if raw_spans:
        fact_clauses = visible_fact_clauses(
            "request", client=service.client, service_id=service.service_id, table=table
        )
        for idx, (edge_start, edge_end) in enumerate(raw_spans):
            prefix = f"sgb_e{idx}"
            extra_params[f"{prefix}_scan"] = edge_start.replace(microsecond=0)
            extra_params[f"{prefix}_start"] = edge_start
            extra_params[f"{prefix}_end"] = edge_end
            has_subsec = bool(edge_start.microsecond or edge_end.microsecond)
            edge_ts_expr = "event_timestamp" if (is_real_ch and not has_subsec) else req_ts_sql
            edge_clauses = [
                *fact_clauses,
                f"event_timestamp >= {{{prefix}_scan:DateTime64(3)}}",
                f"event_timestamp < {{{prefix}_end:DateTime64(3)}}",
                *_precise_time_bounds(
                    req_ts_sql,
                    edge_start,
                    edge_end,
                    start=f"{prefix}_start",
                    end=f"{prefix}_end",
                    end_floor=f"{prefix}_end_floor",
                ),
            ]
            if edge_end.microsecond:
                extra_params[f"{prefix}_end_floor"] = edge_end.replace(microsecond=0)
            edge_where = " AND ".join(edge_clauses)
            eff_edge_where = (
                service.client.rewrite_publication_fence(edge_where, extra_params)
                if is_real_ch and hasattr(service.client, "rewrite_publication_fence")
                else edge_where
            )
            filter_kw = "PREWHERE" if (is_real_ch and not has_non_publication_subquery(eff_edge_where)) else "WHERE"
            arms.append(
                _RawSessionArm(
                    timestamp=edge_ts_expr,
                    filter_sql=f"{filter_kw} {eff_edge_where if filter_kw == 'PREWHERE' else edge_where}",
                    start_param=f"{prefix}_scan",
                    end_param=f"{prefix}_end",
                )
            )
    return (
        _SessionPageSources(
            table,
            tuple(arms),
            rollup_filter_sql,
            settled_rollup_filter_sql,
            live_weight_mode=live_weight_mode,
            settled_pairs=active_settled,
            settled_w_ready=settled_w_ready,
        ),
        extra_params,
    )


def _build_session_rollup_cte(sources: _SessionPageSources) -> str:
    is_v2 = sources.table == REQUEST_FACTS_V2_TABLE
    prob_binding, raw_w = _raw_weight_with_sql(sources.table)
    if is_v2:
        raw_with = f"WITH {prob_binding}, ifNull(client_ip, toIPv6('::')) AS _ip_nn\n        "
        has_ip_expr = "toUInt8(isNotNull(client_ip))"
        ip_v6_expr = "_ip_nn"
    else:
        raw_with = f"WITH {prob_binding}, toIPv6OrNull(client_ip) AS _ip_parsed\n        "
        has_ip_expr = "toUInt8(isNotNull(_ip_parsed))"
        ip_v6_expr = "ifNull(_ip_parsed, toIPv6('::'))"
    branches: list[str] = []
    if sources.settled_rollup_filter_sql is not None:
        branches.append(
            f"""SELECT
            has_ip,
            client_ip AS client_ip_v6,
            ja4,
            intDiv(toInt64(toUnixTimestamp(gap_bucket)), 1800) AS gap_bucket_id,
            b_min_ms,
            b_max_ms,
            if(w_b_reqs > 0, w_b_reqs, toFloat64(b_reqs)) AS b_reqs
        FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE}
        {sources.settled_rollup_filter_sql}"""
        )
    if sources.rollup_filter_sql is not None:
        branches.append(
            f"""SELECT
            has_ip,
            client_ip AS client_ip_v6,
            ja4,
            intDiv(toInt64(toUnixTimestamp(gap_bucket)), 1800) AS gap_bucket_id,
            toInt64(min(b_min_ms)) AS b_min_ms,
            toInt64(max(b_max_ms)) AS b_max_ms,
            sum(batch_w_reqs) AS b_reqs
        FROM (
            SELECT
                gap_bucket,
                has_ip,
                client_ip,
                ja4,
                batch_id,
                min(b_min_ms) AS b_min_ms,
                max(b_max_ms) AS b_max_ms,
                if(sum(w_b_reqs) > 0, sum(w_b_reqs), toFloat64(sum(b_reqs))) AS batch_w_reqs
            FROM {SESSION_GAP_BUCKETS_TABLE}
            {sources.rollup_filter_sql}
            GROUP BY gap_bucket, has_ip, client_ip, ja4, batch_id
        )
        GROUP BY gap_bucket, has_ip, client_ip, ja4"""
        )
    for arm in sources.arms:
        branches.append(
            f"""{raw_with}SELECT
            {has_ip_expr} AS has_ip,
            {ip_v6_expr} AS client_ip_v6,
            custom_fields['ja4'] AS ja4,
            intDiv(toInt64(toUnixTimestamp64Milli({arm.timestamp})), 1800000) AS gap_bucket_id,
            toInt64(min(toUnixTimestamp64Milli({arm.timestamp}))) AS b_min_ms,
            toInt64(max(toUnixTimestamp64Milli({arm.timestamp}))) AS b_max_ms,
            sum({raw_w}) AS b_reqs
        FROM {sources.table}
        {arm.filter_sql}
        GROUP BY has_ip, client_ip_v6, ja4, gap_bucket_id"""
        )
    ip_render_sql = _rollup_ip_render_sql("client_ip_v6")
    return f"""
    WITH gap_buckets AS (
        {" UNION ALL ".join(branches)}
    ),
    pair_grouped AS (
        SELECT
            has_ip,
            client_ip_v6,
            ja4,
            min(b_min_ms) AS p_min_ms,
            max(b_max_ms) AS p_max_ms,
            sum(b_reqs) AS p_reqs,
            if(
                intDiv(max(b_max_ms), 1000) - intDiv(min(b_min_ms), 1000) > 1800,
                groupArray((b_min_ms, b_max_ms, b_reqs)),
                CAST([], 'Array(Tuple(Int64, Int64, Float64))')
            ) AS raw_buckets
        FROM gap_buckets
        GROUP BY has_ip, client_ip_v6, ja4
    ),
    pair_sorted AS (
        SELECT
            *,
            arraySort(x -> x.1, raw_buckets) AS sorted_b
        FROM pair_grouped
    ),
    pair_sessions AS (
        SELECT
            *,
            if(
                intDiv(p_max_ms, 1000) - intDiv(p_min_ms, 1000) <= 1800,
                [toUInt32(1)],
                arrayFilter(
                    i -> i = 1 OR toInt64(intDiv(sorted_b[i].1, 1000)) - toInt64(intDiv(sorted_b[i - 1].2, 1000)) > 1800,
                    arrayEnumerate(sorted_b)
                )
            ) AS starts
        FROM pair_sorted
    ),
    sessions_agg AS (
        SELECT
            {ip_render_sql} AS ip,
            ja4,
            fromUnixTimestamp64Milli(if(sess_idx = 0, toInt64(p_min_ms), toInt64(sorted_b[starts[sess_idx]].1)), 'UTC') AS session_start,
            fromUnixTimestamp64Milli(if(
                sess_idx = 0,
                toInt64(p_max_ms),
                toInt64(sorted_b[if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - 1, toInt64(length(sorted_b)))].2)
            ), 'UTC') AS session_end,
            if(
                sess_idx = 0,
                toUInt64(round(p_reqs)),
                toUInt64(round(arraySum(x -> x.3, arraySlice(
                    sorted_b,
                    greatest(toUInt64(starts[sess_idx]), 1),
                    toUInt64(greatest(if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - toInt64(starts[sess_idx]), toInt64(length(sorted_b)) - toInt64(starts[sess_idx]) + 1), 0))
                ))))
            ) AS req_count,
            CAST(NULL, 'Nullable(UInt64)') AS reqs_4xx,
            CAST(NULL, 'Nullable(UInt64)') AS reqs_5xx,
            toUInt64(0) AS total_bytes,
            toUInt64(0) AS edge_count,
            toUInt64(0) AS shield_count,
            toUInt8(0) AS has_rtt_row,
            toUInt8(0) AS has_edge_sid_row,
            toUInt64(0) AS streaming_reqs,
            if(sess_idx = 0, toUInt32(1), sess_idx) AS sid
        FROM pair_sessions
        ARRAY JOIN if(length(starts) <= 1, [toUInt32(0)], arrayEnumerate(starts)) AS sess_idx
    ),
    flagged_sessions AS (
        SELECT
            *,
            if(req_count >= {{min_reqs_flag:UInt32}} OR {{min_4xx_pct_flag:Float64}} <= 0,
                toUInt8(1), CAST(NULL, 'Nullable(UInt8)')) AS flagged,
            (streaming_reqs > 0) AS is_streaming
        FROM sessions_agg
    )
"""


def _v2_ip_to_ch_ipv6(value: str) -> str | None:
    """Parse an IPv4/IPv6 string into canonical ClickHouse ``toIPv6`` text (IPv4 as ``::ffff:a.b.c.d``)."""
    packed = _parse_ch_ipv6_or_null(value)
    if packed is None:
        return None
    addr = ipaddress.IPv6Address(packed)
    if addr.ipv4_mapped is not None:
        return f"::ffff:{addr.ipv4_mapped}"
    return str(addr)


def _merged_enrich_time_windows(
    intervals: list[tuple[int, int]], *, max_windows: int = _MAX_ENRICH_TIME_WINDOWS
) -> list[tuple[int, int]]:
    if not intervals:
        return []
    ordered = sorted(intervals)
    merged: list[list[int]] = [[ordered[0][0], ordered[0][1]]]
    for lo, hi in ordered[1:]:
        if lo <= merged[-1][1] + 60:
            merged[-1][1] = max(merged[-1][1], hi)
        else:
            merged.append([lo, hi])
    while len(merged) > max_windows:
        best_idx = min(range(len(merged) - 1), key=lambda i: merged[i + 1][0] - merged[i][1])
        merged[best_idx][1] = max(merged[best_idx][1], merged[best_idx + 1][1])
        del merged[best_idx + 1]
    return [(lo, hi) for lo, hi in merged]


def _build_ja4_dict_facts_sql(table: str, eff_where: str) -> str:
    if table == REQUEST_FACTS_V2_TABLE:
        v6_expr = (
            "bitAnd("
            "reinterpretAsUInt128(reinterpretAsFixedString(ifNull(client_ip, toIPv6('::')))), "
            f"{_V4_MAPPED_MASK_SQL}) != {_V4_MAPPED_PREFIX_SQL} "
            "OR client_ip = toIPv6('::ffff:0.0.0.0')"
        )
        fb_expr = "client_ip IS NULL OR client_ip = toIPv6('::')"
    else:
        v6_expr = "position(client_ip, ':') > 0 OR client_ip = '0.0.0.0'"
        fb_expr = "client_ip = '' OR client_ip = '::'"
    filter_kw = "WHERE" if has_non_publication_subquery(eff_where) else "PREWHERE"
    return (
        "/* sessions:ja4_dict */ SELECT custom_fields['ja4'] AS ja4, "
        f"max(toUInt8({v6_expr})) AS has_ipv6, "
        f"max(toUInt8({fb_expr})) AS has_fallback_ip "
        f"FROM {table} {filter_kw} {eff_where} GROUP BY ja4 LIMIT {_MAX_PACKED_JA4 + 1}"
    )


def _build_ja4_dict_rollup_sql(
    client: Any,
    service_id: str,
    start_utc: datetime,
    end_utc: datetime,
) -> tuple[str, dict[str, Any]]:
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

    agg_table = request_aggregates_read_table()
    agg_fence = visible_publication_fence_sql("request_aggregate", client=client, service_id=service_id)
    dim_where = "dimension IN ('ja4', 'is_ipv6')"
    hourly_bounds = can_use_hourly_rollup(client, "request", start_utc, end_utc)
    query_params: dict[str, Any] = {"service_id": service_id, "start": start_utc, "end": end_utc}
    cte_prefix = ""
    if hourly_bounds is not None:
        h_start, h_end = hourly_bounds
        query_params.update(hourly_rollup_params(h_start, h_end))
        edge_clause = _hourly_edge_time_clause(start_utc, end_utc, h_start, h_end)
        plan = _resolve_hourly_rollup_plan(client, service_id, h_start, h_end)
        if plan is not None:
            cte_prefix = _hourly_rollup_plan_cte(plan)
            source_sql = _hourly_rollup_v2_sql(
                select="dimension, value, sum(request_count) AS request_count",
                where=dim_where,
                group_by="dimension, value",
                plan=plan,
                clean_pairs_sql=_CLEAN_PAIRS_REF if plan.clean_pairs else None,
            )
        else:
            source_sql = hourly_rollup_sql(
                client,
                service_id,
                select="dimension, value, sum(request_count) AS request_count",
                where=dim_where,
                group_by="dimension, value",
            )
        if edge_clause is not None:
            source_sql += (
                f" UNION ALL SELECT dimension, value, request_count FROM {agg_table} "
                f"WHERE service_id={{service_id:String}} AND {dim_where} AND {edge_clause} AND {agg_fence}"
            )
    else:
        source_sql = (
            f"SELECT dimension, value, request_count FROM {agg_table} "
            f"WHERE service_id={{service_id:String}} AND {dim_where} "
            "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
            f"AND {agg_fence}"
        )
    sql = (
        f"/* sessions:ja4_dict */ {cte_prefix}"
        "SELECT ja4, has_ipv6, ipv6_observed FROM ("
        "SELECT "
        "if(dimension = 'ja4', value, '') AS ja4, "
        f"toUInt8(dimension = 'is_ipv6' AND lower(value) IN {_IPV6_TRUE_VALUES_SQL}) AS has_ipv6, "
        f"toUInt8(dimension = 'is_ipv6' AND lower(value) IN {_IPV6_OBSERVED_VALUES_SQL}) AS ipv6_observed "
        f"FROM ({source_sql}) "
        f"WHERE dimension = 'ja4' OR (dimension = 'is_ipv6' AND lower(value) IN {_IPV6_OBSERVED_VALUES_SQL}) "
        "GROUP BY dimension, value "
        "HAVING sum(request_count) > 0"
        ") "
        "GROUP BY has_ipv6, ipv6_observed, ja4 "
        "ORDER BY has_ipv6 DESC, ipv6_observed DESC, ja4 ASC "
        f"LIMIT {_MAX_PACKED_JA4 + 1} BY has_ipv6, ipv6_observed"
    )
    return sql, query_params


_V2_EDGE_STR_SQL = "multiIf(`_cf_edge` = 1, 'true', `_cf_edge` = 0, 'false', '')"
_SESSIONS_V2_REPLACEMENTS: tuple[tuple[str, str], ...] = (
    ("FROM request_facts", f"FROM {REQUEST_FACTS_V2_TABLE}"),
    ("client_ip AS ip,", f"{REQUEST_FACTS_V2_CLIENT_IP_SQL} AS ip,"),
    ("toFloat64OrNull(custom_fields['tcp_rtt'])", "toFloat64(`_cf_tcp_rtt`)"),
    (
        "lower(custom_fields['edge']) IN ('1', 'true') OR lower(custom_fields['edge']) IN ('0', 'false')",
        "`_cf_edge` IS NOT NULL",
    ),
    ("lower(custom_fields['edge']) IN ('1', 'true')", "ifNull(`_cf_edge` = 1, 0)"),
    ("lower(custom_fields['edge']) IN ('0', 'false')", "ifNull(`_cf_edge` = 0, 0)"),
    ("custom_fields['edge'] AS edge,", f"{_V2_EDGE_STR_SQL} AS edge,"),
    ("toInt64OrZero(custom_fields['resp_bytes'])", "ifNull(toInt64(`_cf_resp_bytes`), 0)"),
    ("toInt32OrNull(custom_fields['status'])", "toInt32(`_cf_status`)"),
    ("toInt32OrZero(custom_fields['status'])", "ifNull(toInt32(`_cf_status`), 0)"),
    ("toInt32OrNull(custom_fields['asn'])", "toInt32(`_cf_asn`)"),
)


def _rewrite_sessions_sql_for_table(sql: str, table: str) -> str:
    if table != REQUEST_FACTS_V2_TABLE:
        return sql
    for old, new in _SESSIONS_V2_REPLACEMENTS:
        sql = sql.replace(old, new)
    return sql


def _build_packed_sessions_page_sql(
    where: str,
    *,
    ja4_values: list[str],
    base_s: int,
    end_s: int,
    sort_by: str,
    sort_dir: str,
    allow_ipv6: bool = False,
    table: str | None = None,
    assume_bounds_enforced: bool = False,
    flag_ja4: bool = True,
    include_total_window: bool = True,
    offset_is_zero: bool = False,
    end_ceil_s: int | None = None,
) -> tuple[str, dict[str, Any]] | None:
    """Pack session GROUP BY keys into fixed-width integers when all bits fit.

    Uses a single UInt64 (IPv4, ja4_id, 30-min bucket) when ``allow_ipv6`` is false,
    or (UInt128 IPv6/IPv4-mapped addr, UInt32 (is_v4, ja4_id, 30-min bucket)) when true.
    Sentinel rows (invalid/unspecified IP, non-canonical IPv6, out-of-range timestamp,
    or JA4 unseen by the dict probe) set needs_fallback=1 so the caller reruns the
    general CTE.
    """
    if not (1 <= len(ja4_values) <= _MAX_PACKED_JA4):
        return None
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    unknown_jid = len(ja4_values)
    j_bits = max(1, unknown_jid.bit_length())
    j_mask = (1 << j_bits) - 1
    eff_end_s = end_s if end_ceil_s is None else end_ceil_s
    window_span_s = eff_end_s - base_s
    single_pass = window_span_s <= _GAP_BUCKET_SECONDS
    two_bucket_split_ms = (
        (base_s + _GAP_BUCKET_SECONDS) * 1000
        if (not single_pass and window_span_s <= 2 * _GAP_BUCKET_SECONDS)
        else None
    )
    max_gb = max(0, (end_s - base_s) // _GAP_BUCKET_SECONDS + 1)
    g_bits = max(1, max_gb.bit_length())
    ja4_params = {f"jk{i}": v for i, v in enumerate(ja4_values)}
    ja4_keys_sql = ", ".join(f"{{jk{i}:String}}" for i in range(len(ja4_values)))
    ja4_ids_sql = ", ".join(str(i) for i in range(len(ja4_values)))
    ja4_id_expr = (
        "toUInt64(if(custom_fields['ja4'] = {jk0:String}, 0, 1))"
        if len(ja4_values) == 1
        else f"toUInt64(transform(custom_fields['ja4'], [{ja4_keys_sql}], [{ja4_ids_sql}], {unknown_jid}))"
    )
    max_s = base_s + (1 << g_bits) * _GAP_BUCKET_SECONDS
    guard_end_s = eff_end_s if (single_pass or two_bucket_split_ms is not None) else max_s
    packed_sort_by = _PACKED_SORT_COLS.get(sort_by, sort_by)
    prob_binding, raw_w = _raw_weight_with_sql(target)
    with_exprs: list[str] = [prob_binding]
    range_guard_sql = (
        f"event_timestamp >= toDateTime({base_s}, 'UTC')\n"
        f"                AND event_timestamp < toDateTime({guard_end_s}, 'UTC')"
    )
    if allow_ipv6:
        if 1 + j_bits + (0 if single_pass else g_bits) > 32:
            return None
        v4_shift = j_bits if single_pass else j_bits + g_bits
        unknown_jg = unknown_jid if single_pass else unknown_jid << g_bits
        if is_v2:
            with_exprs.extend(
                [
                    "ifNull(client_ip, toIPv6('::')) AS _ip_nn",
                    "reinterpretAsUInt128(reinterpretAsFixedString(_ip_nn)) AS _ip128_raw",
                ]
            )
            in_range_sql = "" if assume_bounds_enforced else range_guard_sql
            ip128_expr = "_ip128_raw"
            is_v4_expr = f"bitAnd(_ip128_raw, {_V4_MAPPED_MASK_SQL}) = {_V4_MAPPED_PREFIX_SQL}"
        else:
            range_prefix = "" if assume_bounds_enforced else f"{range_guard_sql}\n                AND "
            in_range_cond = "if(_is_v4, 1, IPv6NumToString(_ip16) = client_ip)"
            with_exprs.extend(
                [
                    "position(client_ip, ':') = 0 AS _is_v4",
                    "IPv6StringToNumOrDefault(client_ip) AS _ip16",
                    f"{range_prefix}{in_range_cond} AS _in_range",
                ]
            )
            in_range_sql = "_in_range"
            ip128_expr = "reinterpretAsUInt128(_ip16)"
            is_v4_expr = "_is_v4"
        if single_pass:
            jg_expr = f"""toUInt32(bitOr(
                    bitShiftLeft(toUInt64({is_v4_expr}), {v4_shift}),
                    {ja4_id_expr}
                ))"""
            key_alias = "pjf"
        else:
            jg_expr = f"""toUInt32(bitOr(
                    bitShiftLeft(toUInt64({is_v4_expr}), {v4_shift}),
                    bitOr(
                        bitShiftLeft({ja4_id_expr}, {g_bits}),
                        toUInt64(intDiv(toInt64(toUnixTimestamp(event_timestamp)) - {base_s}, {_GAP_BUCKET_SECONDS}))
                    )
                ))"""
            key_alias = "jg"
        if in_range_sql:
            gap_buckets_select = f"""
            if(
                {in_range_sql},
                {ip128_expr},
                toUInt128(0)
            ) AS ip128,
            if(
                {in_range_sql},
                {jg_expr},
                toUInt32({unknown_jg})
            ) AS {key_alias}"""
        else:
            gap_buckets_select = f"""
            {ip128_expr} AS ip128,
            {jg_expr} AS {key_alias}"""
        gap_buckets_group = f"ip128, {key_alias}"
        pair_key_select = f"ip128,\n            bitShiftRight(jg, {g_bits}) AS pjf"
        pair_key_group = "ip128, pjf"
        pair_key_cols = "ip128,\n            pjf"
        ip16_expr = "toFixedString(reinterpretAsFixedString(ip128), 16)"
        ip_expr = (
            f"if(bitAnd(bitShiftRight(pjf, {j_bits}), 1) = 1, "
            f"substring(IPv6NumToString({ip16_expr}), 8), IPv6NumToString({ip16_expr}))"
        )
        jid_expr = f"bitAnd(pjf, {j_mask})"
        needs_fallback_expr = f"toUInt8(ip128 = 0 OR bitAnd(pjf, {j_mask}) = {unknown_jid})"
    else:
        if 32 + j_bits + (0 if single_pass else g_bits) > 64:
            return None
        ip_shift = j_bits if single_pass else j_bits + g_bits
        unknown_key = unknown_jid if single_pass else unknown_jid << g_bits
        if is_v2:
            with_exprs.extend(
                [
                    "ifNull(client_ip, toIPv6('::')) AS _ip_nn",
                    "reinterpretAsUInt128(reinterpretAsFixedString(_ip_nn)) AS _ip_num",
                ]
            )
            ipv4_num_expr = (
                f"if(bitAnd(_ip_num, {_V4_MAPPED_MASK_SQL}) = {_V4_MAPPED_PREFIX_SQL}, "
                "toUInt32(byteSwap(_ip_num)), toUInt32(0))"
            )
        else:
            ipv4_num_expr = "IPv4StringToNumOrDefault(client_ip)"
        if single_pass:
            k_expr = f"""bitOr(
                    bitShiftLeft(toUInt64({ipv4_num_expr}), {ip_shift}),
                    {ja4_id_expr}
                )"""
            key_alias = "pk"
        else:
            k_expr = f"""bitOr(
                    bitShiftLeft(toUInt64({ipv4_num_expr}), {ip_shift}),
                    bitOr(
                        bitShiftLeft({ja4_id_expr}, {g_bits}),
                        toUInt64(intDiv(toInt64(toUnixTimestamp(event_timestamp)) - {base_s}, {_GAP_BUCKET_SECONDS}))
                    )
                )"""
            key_alias = "k"
        if assume_bounds_enforced:
            gap_buckets_select = f"\n            {k_expr} AS {key_alias}"
        else:
            gap_buckets_select = f"""
            if(
                {range_guard_sql},
                {k_expr},
                toUInt64({unknown_key})
            ) AS {key_alias}"""
        gap_buckets_group = key_alias
        pair_key_select = f"bitShiftRight(k, {g_bits}) AS pk"
        pair_key_group = "pk"
        pair_key_cols = "pk"
        ip_expr = f"IPv4NumToString(toUInt32(bitShiftRight(pk, {j_bits})))"
        jid_expr = f"bitAnd(pk, {j_mask})"
        needs_fallback_expr = f"toUInt8(bitShiftRight(pk, {j_bits}) = 0 OR bitAnd(pk, {j_mask}) = {unknown_jid})"
    gap_buckets_with = "\n        WITH\n            " + ",\n            ".join(with_exprs)
    empty_jid = ja4_values.index("") if "" in ja4_values else None
    any_ja4_expr = (
        (f"max(toUInt8(jid != {empty_jid})) OVER ()" if empty_jid is not None else "toUInt8(1)")
        if flag_ja4
        else "toUInt8(0)"
    )
    filter_kw = "WHERE" if has_non_publication_subquery(where) else "PREWHERE"
    if single_pass:
        sql = f"""/* sessions:page */
    WITH sessions_raw AS ({gap_buckets_with}
        SELECT{gap_buckets_select},
            toInt64(toUnixTimestamp64Milli(min(event_timestamp))) AS ss_ms,
            toInt64(toUnixTimestamp64Milli(max(event_timestamp))) AS se_ms,
            toUInt64(round(sum({raw_w}))) AS req_count,
            toUInt32(1) AS sid,
            {needs_fallback_expr} AS needs_fallback_row
        FROM {target}
        {filter_kw} {where}
        GROUP BY {gap_buckets_group}
    )
"""
    else:
        sql = f"""/* sessions:page */
    WITH gap_buckets AS ({gap_buckets_with}
        SELECT{gap_buckets_select},
            toInt64(toUnixTimestamp64Milli(min(event_timestamp))) AS b_min_ms,
            toInt64(toUnixTimestamp64Milli(max(event_timestamp))) AS b_max_ms,
            sum({raw_w}) AS b_reqs
        FROM {target}
        {filter_kw} {where}
        GROUP BY {gap_buckets_group}
    ),""" + _packed_sessions_ctes_sql(
            pair_key_select=pair_key_select,
            pair_key_group=pair_key_group,
            pair_key_cols=pair_key_cols,
            pair_partition_by=pair_key_select.split(" AS ")[0]
            if "\n" not in pair_key_select
            else "ip128, " + pair_key_select.split("\n")[1].strip().split(" AS ")[0],
            needs_fallback_expr=needs_fallback_expr,
            two_bucket_split_ms=two_bucket_split_ms,
        )
    sql += _packed_sessions_select_sql(
        ip_expr=ip_expr,
        jid_expr=jid_expr,
        pair_key_cols=pair_key_cols,
        ja4_select_expr="jid",
        any_ja4_expr=any_ja4_expr,
        order_by=f"{packed_sort_by} {sort_dir}, {_PACKED_MS_TIE_ORDER_SQL}",
        include_total_window=include_total_window,
        offset_is_zero=offset_is_zero,
    )
    return sql, ja4_params


_PACKED_SORT_COLS = {"ja4": "jid", "session_start": "ss_ms", "session_end": "se_ms"}
_PACKED_MS_TIE_ORDER_SQL = "ip ASC, jid ASC, ss_ms ASC, se_ms ASC"


def _canonical_ipv4_sql(ip4: str) -> str:
    """True when ``client_ip`` is exactly how ClickHouse prints the parsed address ``ip4``.

    A parsed dotted quad can only differ from the printed one by leading zeros, so comparing lengths is enough.
    """
    digits = " + ".join(
        f"(bitAnd(bitShiftRight({ip4}, {shift}), 255) > {limit})" for shift in (24, 16, 8, 0) for limit in (9, 99)
    )
    return f"(({ip4} != 0 AND length(client_ip) = 7 + {digits}) OR client_ip = '0.0.0.0')"


def _packed_sessions_ctes_sql(
    *,
    pair_key_select: str,
    pair_key_group: str,
    pair_key_cols: str,
    pair_partition_by: str,  # noqa: ARG001
    needs_fallback_expr: str,
    two_bucket_split_ms: int | None = None,
    omit_reqs: bool = False,
) -> str:
    """Split per-bucket integer-keyed groups into sessions with a single GROUP BY per pair."""
    if two_bucket_split_ms is not None:
        if omit_reqs:
            return f"""
    pair_2b AS (
        SELECT
            {pair_key_cols},
            countIf(b_min_ms < {two_bucket_split_ms}) > 0 AS has_b0,
            countIf(b_min_ms >= {two_bucket_split_ms}) > 0 AS has_b1,
            minIf(b_min_ms, b_min_ms < {two_bucket_split_ms}) AS b0_min_ms,
            maxIf(b_max_ms, b_min_ms < {two_bucket_split_ms}) AS b0_max_ms,
            minIf(b_min_ms, b_min_ms >= {two_bucket_split_ms}) AS b1_min_ms,
            maxIf(b_max_ms, b_min_ms >= {two_bucket_split_ms}) AS b1_max_ms
        FROM (
            SELECT
                {pair_key_select},
                b_min_ms,
                b_max_ms
            FROM gap_buckets
        )
        GROUP BY {pair_key_group}
    ),
    pair_2b_flags AS (
        SELECT
            {pair_key_cols},
            has_b0,
            has_b1,
            b0_min_ms,
            b0_max_ms,
            b1_min_ms,
            b1_max_ms,
            (has_b0 AND has_b1 AND toInt64(intDiv(b1_min_ms, 1000)) - toInt64(intDiv(b0_max_ms, 1000)) > 1800) AS is_split,
            {needs_fallback_expr} AS needs_fallback_row
        FROM pair_2b
    ),
    sessions_raw AS (
        SELECT
            {pair_key_cols},
            if(has_b0, toInt64(b0_min_ms), toInt64(b1_min_ms)) AS ss_ms,
            if(is_split, toInt64(b0_max_ms), if(has_b1, toInt64(b1_max_ms), toInt64(b0_max_ms))) AS se_ms,
            toUInt64(0) AS req_count,
            toUInt32(1) AS sid,
            needs_fallback_row
        FROM pair_2b_flags
        UNION ALL
        SELECT
            {pair_key_cols},
            toInt64(b1_min_ms) AS ss_ms,
            toInt64(b1_max_ms) AS se_ms,
            toUInt64(0) AS req_count,
            toUInt32(2) AS sid,
            needs_fallback_row
        FROM pair_2b_flags
        WHERE is_split
    )
"""
        return f"""
    pair_2b AS (
        SELECT
            {pair_key_cols},
            countIf(b_min_ms < {two_bucket_split_ms}) > 0 AS has_b0,
            countIf(b_min_ms >= {two_bucket_split_ms}) > 0 AS has_b1,
            minIf(b_min_ms, b_min_ms < {two_bucket_split_ms}) AS b0_min_ms,
            maxIf(b_max_ms, b_min_ms < {two_bucket_split_ms}) AS b0_max_ms,
            sumIf(b_reqs, b_min_ms < {two_bucket_split_ms}) AS b0_reqs,
            minIf(b_min_ms, b_min_ms >= {two_bucket_split_ms}) AS b1_min_ms,
            maxIf(b_max_ms, b_min_ms >= {two_bucket_split_ms}) AS b1_max_ms,
            sumIf(b_reqs, b_min_ms >= {two_bucket_split_ms}) AS b1_reqs
        FROM (
            SELECT
                {pair_key_select},
                b_min_ms,
                b_max_ms,
                b_reqs
            FROM gap_buckets
        )
        GROUP BY {pair_key_group}
    ),
    pair_2b_flags AS (
        SELECT
            {pair_key_cols},
            has_b0,
            has_b1,
            b0_min_ms,
            b0_max_ms,
            b0_reqs,
            b1_min_ms,
            b1_max_ms,
            b1_reqs,
            (has_b0 AND has_b1 AND toInt64(intDiv(b1_min_ms, 1000)) - toInt64(intDiv(b0_max_ms, 1000)) > 1800) AS is_split,
            {needs_fallback_expr} AS needs_fallback_row
        FROM pair_2b
    ),
    sessions_raw AS (
        SELECT
            {pair_key_cols},
            if(has_b0, toInt64(b0_min_ms), toInt64(b1_min_ms)) AS ss_ms,
            if(is_split, toInt64(b0_max_ms), if(has_b1, toInt64(b1_max_ms), toInt64(b0_max_ms))) AS se_ms,
            toUInt64(round(if(is_split, b0_reqs, b0_reqs + b1_reqs))) AS req_count,
            toUInt32(1) AS sid,
            needs_fallback_row
        FROM pair_2b_flags
        UNION ALL
        SELECT
            {pair_key_cols},
            toInt64(b1_min_ms) AS ss_ms,
            toInt64(b1_max_ms) AS se_ms,
            toUInt64(round(b1_reqs)) AS req_count,
            toUInt32(2) AS sid,
            needs_fallback_row
        FROM pair_2b_flags
        WHERE is_split
    )
"""
    if omit_reqs:
        return f"""
    pair_grouped AS (
        SELECT
            {pair_key_cols},
            min(b_min_ms) AS p_min_ms,
            max(b_max_ms) AS p_max_ms,
            if(
                intDiv(max(b_max_ms), 1000) - intDiv(min(b_min_ms), 1000) > 1800,
                groupArray((b_min_ms, b_max_ms)),
                CAST([], 'Array(Tuple(Int64, Int64))')
            ) AS raw_buckets
        FROM (
            SELECT
                {pair_key_select},
                b_min_ms,
                b_max_ms
            FROM gap_buckets
        )
        GROUP BY {pair_key_group}
    ),
    pair_sorted AS (
        SELECT
            {pair_key_cols},
            p_min_ms,
            p_max_ms,
            raw_buckets,
            if(empty(raw_buckets), raw_buckets, arraySort(x -> (x.1, x.2), raw_buckets)) AS sorted_b
        FROM pair_grouped
    ),
    pair_sessions AS (
        SELECT
            {pair_key_cols},
            p_min_ms,
            p_max_ms,
            sorted_b,
            if(
                intDiv(p_max_ms, 1000) - intDiv(p_min_ms, 1000) <= 1800,
                [toUInt32(1)],
                arrayFilter(
                    i -> i = 1 OR toInt64(intDiv(sorted_b[i].1, 1000)) - toInt64(intDiv(sorted_b[i - 1].2, 1000)) > 1800,
                    arrayEnumerate(sorted_b)
                )
            ) AS starts
        FROM pair_sorted
    ),
    sessions_raw AS (
        SELECT
            {pair_key_cols},
            if(sess_idx = 0, toInt64(p_min_ms), toInt64(sorted_b[starts[sess_idx]].1)) AS ss_ms,
            if(
                sess_idx = 0,
                toInt64(p_max_ms),
                toInt64(sorted_b[if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - 1, toInt64(length(sorted_b)))].2)
            ) AS se_ms,
            toUInt64(0) AS req_count,
            if(sess_idx = 0, toUInt32(1), sess_idx) AS sid,
            {needs_fallback_expr} AS needs_fallback_row
        FROM pair_sessions
        ARRAY JOIN if(length(starts) <= 1, [toUInt32(0)], arrayEnumerate(starts)) AS sess_idx
    )
"""
    return f"""
    pair_grouped AS (
        SELECT
            {pair_key_cols},
            min(b_min_ms) AS p_min_ms,
            max(b_max_ms) AS p_max_ms,
            sum(b_reqs) AS p_reqs,
            if(
                intDiv(max(b_max_ms), 1000) - intDiv(min(b_min_ms), 1000) > 1800,
                groupArray((b_min_ms, b_max_ms, b_reqs)),
                CAST([], 'Array(Tuple(Int64, Int64, Float64))')
            ) AS raw_buckets
        FROM (
            SELECT
                {pair_key_select},
                b_min_ms,
                b_max_ms,
                b_reqs
            FROM gap_buckets
        )
        GROUP BY {pair_key_group}
    ),
    pair_sorted AS (
        SELECT
            {pair_key_cols},
            p_min_ms,
            p_max_ms,
            p_reqs,
            raw_buckets,
            if(empty(raw_buckets), raw_buckets, arraySort(x -> (x.1, x.2), raw_buckets)) AS sorted_b
        FROM pair_grouped
    ),
    pair_sessions AS (
        SELECT
            {pair_key_cols},
            p_min_ms,
            p_max_ms,
            p_reqs,
            sorted_b,
            if(
                intDiv(p_max_ms, 1000) - intDiv(p_min_ms, 1000) <= 1800,
                [toUInt32(1)],
                arrayFilter(
                    i -> i = 1 OR toInt64(intDiv(sorted_b[i].1, 1000)) - toInt64(intDiv(sorted_b[i - 1].2, 1000)) > 1800,
                    arrayEnumerate(sorted_b)
                )
            ) AS starts
        FROM pair_sorted
    ),
    sessions_raw AS (
        SELECT
            {pair_key_cols},
            if(sess_idx = 0, toInt64(p_min_ms), toInt64(sorted_b[starts[sess_idx]].1)) AS ss_ms,
            if(
                sess_idx = 0,
                toInt64(p_max_ms),
                toInt64(sorted_b[if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - 1, toInt64(length(sorted_b)))].2)
            ) AS se_ms,
            if(
                sess_idx = 0,
                toUInt64(round(p_reqs)),
                toUInt64(round(arraySum(x -> x.3, arraySlice(
                    sorted_b,
                    greatest(toUInt64(starts[sess_idx]), 1),
                    toUInt64(greatest(if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - toInt64(starts[sess_idx]), toInt64(length(sorted_b)) - toInt64(starts[sess_idx]) + 1), 0))
                ))))
            ) AS req_count,
            if(sess_idx = 0, toUInt32(1), sess_idx) AS sid,
            {needs_fallback_expr} AS needs_fallback_row
        FROM pair_sessions
        ARRAY JOIN if(length(starts) <= 1, [toUInt32(0)], arrayEnumerate(starts)) AS sess_idx
    )
"""


def _packed_sessions_select_sql(
    *,
    ip_expr: str,
    jid_expr: str,
    pair_key_cols: str,
    ja4_select_expr: str,
    any_ja4_expr: str,
    order_by: str,
    include_total_window: bool = True,
    offset_is_zero: bool = False,
) -> str:
    # Keep window aggregations over fixed-width integer keys and format IP strings only outside the window step.
    if include_total_window:
        total_expr = "count() OVER () AS total_sessions"
        fb_expr = "max(needs_fallback_row) OVER () AS needs_fallback"
        inner_order = order_by
        outer_order = order_by
    elif offset_is_zero:
        total_expr = "toUInt64(0) AS total_sessions"
        fb_expr = "needs_fallback_row AS needs_fallback"
        inner_order = f"needs_fallback DESC, {order_by}"
        outer_order = f"needs_fallback DESC, {order_by}"
    else:
        total_expr = "toUInt64(0) AS total_sessions"
        fb_expr = "max(needs_fallback_row) OVER () AS needs_fallback"
        inner_order = order_by
        outer_order = order_by
    has_window = "OVER ()" in total_expr or "OVER ()" in any_ja4_expr or "OVER ()" in fb_expr
    if has_window:
        inner_from = f"""(
        SELECT
            {ip_expr} AS ip,
            jid,
            ss_ms,
            se_ms,
            req_count,
            sid,
            total_sessions,
            any_ja4,
            needs_fallback
        FROM (
            SELECT
                {pair_key_cols},
                {jid_expr} AS jid,
                ss_ms,
                se_ms,
                req_count,
                sid,
                {total_expr},
                {any_ja4_expr} AS any_ja4,
                {fb_expr}
            FROM sessions_raw
        )
        ORDER BY {inner_order}
        LIMIT {{limit:UInt32}} OFFSET {{offset:UInt32}}
    )"""
    else:
        inner_from = f"""(
        SELECT
            {ip_expr} AS ip,
            {jid_expr} AS jid,
            ss_ms,
            se_ms,
            req_count,
            sid,
            {total_expr},
            {any_ja4_expr} AS any_ja4,
            {fb_expr}
        FROM sessions_raw
        ORDER BY {inner_order}
        LIMIT {{limit:UInt32}} OFFSET {{offset:UInt32}}
    )"""
    return f"""    SELECT
        ip,
        {ja4_select_expr},
        fromUnixTimestamp64Milli(ss_ms, 'UTC') AS session_start,
        fromUnixTimestamp64Milli(se_ms, 'UTC') AS session_end,
        req_count,
        CAST(NULL, 'Nullable(UInt64)') AS reqs_4xx,
        CAST(NULL, 'Nullable(UInt64)') AS reqs_5xx,
        toUInt64(0) AS total_bytes,
        toUInt64(0) AS edge_count,
        toUInt64(0) AS shield_count,
        toUInt8(0) AS has_rtt_row,
        toUInt8(0) AS has_edge_sid_row,
        toUInt64(0) AS streaming_reqs,
        sid,
        if(req_count >= {{min_reqs_flag:UInt32}} OR {{min_4xx_pct_flag:Float64}} <= 0,
            toUInt8(1), CAST(NULL, 'Nullable(UInt8)')) AS flagged,
        (toUInt64(0) > 0) AS is_streaming,
        total_sessions,
        toUInt8(0) AS any_rtt,
        any_ja4,
        toUInt8(0) AS any_edge,
        toUInt8(0) AS any_edge_sid,
        toUInt8(0) AS any_cmcd,
        needs_fallback
    FROM {inner_from}
    ORDER BY {outer_order}"""


_IP_FORM_V4 = 0
_IP_FORM_V6 = 1
_IP_FORM_NONE = 2
_MAX_INLINE_JA4 = 65_535

_KEY_LOW_BITS = 30
_KEY_IP = 0
_KEY_BLANK_IP = 1
_KEY_OTHER_IP = 2

_FALLBACK_UNKNOWN_JA4 = 1
_FALLBACK_OTHER_IP = 2


def _session_ip_form_probe_sql(sources: _SessionPageSources) -> str:
    """Sample the page's rows for IPv6 clients, which need the wider session key."""
    mapped = (
        f"bitAnd(reinterpretAsUInt128(reinterpretAsFixedString(ip)), {_V4_MAPPED_MASK_SQL}) = {_V4_MAPPED_PREFIX_SQL}"
    )
    if sources.arms:
        arm = sources.arms[0]
        is_v2 = sources.table == REQUEST_FACTS_V2_TABLE
        ip_sql = "ifNull(client_ip, toIPv6('::ffff:0.0.0.0'))" if is_v2 else "client_ip"
        is_v6 = f"NOT ({mapped})" if is_v2 else "position(ip, ':') > 0"
        source = f"""FROM {sources.table}
        WHERE service_id={{service_id:String}}
          AND event_timestamp >= {{{arm.start_param}:DateTime64(3)}}
          AND event_timestamp < {{{arm.end_param}:DateTime64(3)}}"""
    else:
        ip_sql = "if(has_ip = 0, toIPv6('::ffff:0.0.0.0'), client_ip)"
        is_v6 = f"NOT ({mapped})"
        if sources.settled_rollup_filter_sql is not None and sources.rollup_filter_sql is None:
            source = f"""FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE}
        {sources.settled_rollup_filter_sql}"""
        else:
            source = f"""FROM {SESSION_GAP_BUCKETS_TABLE}
        WHERE service_id={{service_id:String}}
          AND gap_bucket >= {{sgb_start:DateTime64(3)}}
          AND gap_bucket < {{sgb_end:DateTime64(3)}}"""
    return f"""/* sessions:ip_form */
    SELECT max({is_v6}) AS has_ipv6 FROM (
        SELECT {ip_sql} AS ip {source}
        LIMIT 65536
    )"""


def _build_keyed_sessions_page_sql(
    sources: _SessionPageSources,
    *,
    base_s: int,
    end_s: int,
    sort_by: str,
    sort_dir: str,
    ip_form: int,
    flag_ja4: bool,
    ja4_values: list[str] | None = None,
    extra_params: dict[str, Any] | None = None,
    include_total_window: bool = True,
    offset_is_zero: bool = False,
    end_ceil_s: int | None = None,
    omit_reqs: bool = False,
) -> str | None:
    """Sessions page grouped on fixed-width integer keys, with the JA4 ids assigned inside the query.

    The low 30 key bits hold (ja4 id, 30-minute bucket). The IPv4 form adds the address and a row class in one
    UInt64; the IPv6 form adds a UInt128 address and covers rollup pages only, because parsing every logged
    address costs more than it saves. ``needs_fallback`` is nonzero when any row does not fit.
    """
    start_bucket_s = base_s - base_s % _GAP_BUCKET_SECONDS
    g_bits = max(1, ((end_s - start_bucket_s) // _GAP_BUCKET_SECONDS).bit_length())
    j_bits = _KEY_LOW_BITS - g_bits
    if j_bits < 8:
        return None
    max_ja4 = min(_MAX_INLINE_JA4, (1 << j_bits) - 1)
    use_literal_ja4 = ja4_values is not None and 1 <= len(ja4_values) <= max_ja4
    wide = ip_form == _IP_FORM_V6
    is_v2 = sources.table == REQUEST_FACTS_V2_TABLE
    has_rollup = sources.has_rollup
    # Without a rollup the page shows client_ip as logged; with one it shows the parsed address.
    keep_text = not has_rollup and not is_v2
    ja4_ids_sql = (
        f"[{', '.join(f'toUInt64({i})' for i in range(1, len(ja4_values) + 1))}]"
        if use_literal_ja4 and ja4_values is not None
        else "arrayMap(x -> toUInt64(x), arrayEnumerate(jd))"
    )

    def low_bits(bucket_ts: str) -> str:
        return (
            f"bitOr(bitShiftLeft(transform(custom_fields['ja4'], jd, {ja4_ids_sql}, "
            f"toUInt64(0)), {g_bits}), "
            f"toUInt64(intDiv(toInt64(toUnixTimestamp({bucket_ts})) - {start_bucket_s}, {_GAP_BUCKET_SECONDS})))"
        )

    def key(row_class: str, ip_sql: str, low: str, *, use_wide: bool = wide) -> str:
        if use_wide:
            return f"{ip_sql} AS ip128,\n            toUInt32(bitOr(bitShiftLeft(toUInt64({row_class}), {_KEY_LOW_BITS}), {low})) AS kg"
        return (
            f"bitOr(bitShiftLeft(toUInt64({row_class}), 62), "
            f"bitOr(bitShiftLeft(toUInt64({ip_sql}), {_KEY_LOW_BITS}), {low})) AS k"
        )

    def parsed_ip_key(has_ip: str, ip_v6: str, low: str) -> str:
        ip128 = f"reinterpretAsUInt128(reinterpretAsFixedString({ip_v6}))"
        if wide:
            return key(f"if({has_ip}, {_KEY_IP}, {_KEY_BLANK_IP})", ip128, low)
        is_v4 = f"bitAnd({ip128}, {_V4_MAPPED_MASK_SQL}) = {_V4_MAPPED_PREFIX_SQL}"
        row_class = f"multiIf(NOT ({has_ip}), {_KEY_BLANK_IP}, {is_v4}, {_KEY_IP}, {_KEY_OTHER_IP})"
        return key(row_class, f"if({has_ip}, toUInt32(byteSwap({ip128})), 0)", low)

    def text_ip_key(low: str) -> str:
        if wide:
            return parsed_ip_key("isNotNull(_ip_parsed)", "ifNull(_ip_parsed, toIPv6('::'))", low)
        is_blank = "client_ip = ''" if keep_text else "isNull(_ip_parsed)"
        return key(
            f"multiIf({_canonical_ipv4_sql('_ip4')}, {_KEY_IP}, {is_blank}, {_KEY_BLANK_IP}, {_KEY_OTHER_IP})",
            "_ip4",
            low,
        )

    ja4_sources = []
    branches = []
    group_by = "ip128, kg" if wide else "k"
    rollup_cte_sql = ""
    drop_reqs = omit_reqs and has_rollup and sort_by != "req_count"
    req_proj = "" if drop_reqs else ",\n            b_reqs"
    if has_rollup:
        ja4_id_expr = f"transform(ja4, jd, {ja4_ids_sql}, toUInt64(0))"
        rollup_cte_arms: list[str] = []
        if sources.settled_rollup_filter_sql is not None:
            ja4_sources.append(
                f"""SELECT ja4 FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE}
            WHERE indexHint(service_id={{service_id:String}}
                AND gap_bucket >= {{sgb_start:DateTime64(3)}} AND gap_bucket < {{sgb_end:DateTime64(3)}})
            GROUP BY ja4"""
            )
            settled_req_col = (
                "" if drop_reqs else f",\n            {_settled_req_expr(sources.settled_w_ready)} AS b_reqs"
            )
            rollup_cte_arms.append(
                f"""SELECT has_ip, client_ip, {ja4_id_expr} AS ja4_id,
            b_min_ms,
            b_max_ms{settled_req_col}
        FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE}
        {sources.settled_rollup_filter_sql}"""
            )
        if sources.rollup_filter_sql is not None:
            ja4_sources.append(
                f"""SELECT ja4 FROM {SESSION_GAP_BUCKETS_TABLE}
            WHERE indexHint(service_id={{service_id:String}}
                AND gap_bucket >= {{sgb_start:DateTime64(3)}} AND gap_bucket < {{sgb_end:DateTime64(3)}})
            GROUP BY ja4"""
            )
            if drop_reqs:
                rollup_cte_arms.append(
                    f"""SELECT has_ip, client_ip, {ja4_id_expr} AS ja4_id,
            toInt64(min(b_min_ms)) AS b_min_ms,
            toInt64(max(b_max_ms)) AS b_max_ms
        FROM {SESSION_GAP_BUCKETS_TABLE}
        {sources.rollup_filter_sql}
        GROUP BY gap_bucket, has_ip, client_ip, ja4"""
                )
            elif sources.live_weight_mode in ("weighted", "unweighted"):
                reqs_expr = (
                    "sum(w_b_reqs) AS b_reqs"
                    if sources.live_weight_mode == "weighted"
                    else "toFloat64(sum(b_reqs)) AS b_reqs"
                )
                rollup_cte_arms.append(
                    f"""SELECT has_ip, client_ip, {ja4_id_expr} AS ja4_id,
            toInt64(min(b_min_ms)) AS b_min_ms,
            toInt64(max(b_max_ms)) AS b_max_ms,
            {reqs_expr}
        FROM {SESSION_GAP_BUCKETS_TABLE}
        {sources.rollup_filter_sql}
        GROUP BY gap_bucket, has_ip, client_ip, ja4"""
                )
            else:
                rollup_cte_arms.append(
                    f"""SELECT has_ip, client_ip, {ja4_id_expr} AS ja4_id,
            toInt64(min(b_min_ms)) AS b_min_ms,
            toInt64(max(b_max_ms)) AS b_max_ms,
            sum(batch_w_reqs) AS b_reqs
        FROM (
            SELECT gap_bucket, has_ip, client_ip, ja4, batch_id,
                min(b_min_ms) AS b_min_ms,
                max(b_max_ms) AS b_max_ms,
                if(sum(w_b_reqs) > 0, sum(w_b_reqs), toFloat64(sum(b_reqs))) AS batch_w_reqs
            FROM {SESSION_GAP_BUCKETS_TABLE}
            {sources.rollup_filter_sql}
            GROUP BY gap_bucket, has_ip, client_ip, ja4, batch_id
        )
        GROUP BY gap_bucket, has_ip, client_ip, ja4"""
                )
        # Aggregate on each table's ORDER BY prefix so optimize_aggregation_in_order streams in bounded RAM.
        rollup_cte_sql = f"""rollup_gap_buckets AS (
        {" UNION ALL ".join(rollup_cte_arms)}
    ),\n    """
        if wide:
            branches.append(
                f"""SELECT
            reinterpretAsUInt128(reinterpretAsFixedString(client_ip)) AS ip128,
            toUInt32(bitOr(
                bitShiftLeft(toUInt64(if(has_ip = 1, {_KEY_IP}, {_KEY_BLANK_IP})), {j_bits}),
                ja4_id
            )) AS pj,
            b_min_ms,
            b_max_ms{req_proj}
        FROM rollup_gap_buckets"""
            )
        else:
            branches.append(
                f"""WITH reinterpretAsUInt128(reinterpretAsFixedString(client_ip)) AS _ip_num
        SELECT
            bitOr(
                bitShiftLeft(toUInt64(multiIf(has_ip != 1, {_KEY_BLANK_IP}, bitAnd(_ip_num, {_V4_MAPPED_MASK_SQL}) = {_V4_MAPPED_PREFIX_SQL}, {_KEY_IP}, {_KEY_OTHER_IP})), {32 + j_bits}),
                bitOr(
                    bitShiftLeft(toUInt64(if(has_ip = 1, toUInt32(byteSwap(_ip_num)), 0)), {j_bits}),
                    ja4_id
                )
            ) AS pk,
            b_min_ms,
            b_max_ms{req_proj}
        FROM rollup_gap_buckets"""
            )
    raw_with_exprs: list[str] = []
    if drop_reqs:
        raw_w = ""
    else:
        prob_binding, raw_w = _raw_weight_with_sql(sources.table)
        raw_with_exprs.append(prob_binding)
    if is_v2:
        raw_with_exprs.append("ifNull(client_ip, toIPv6('::')) AS _ip_nn")
    elif wide:
        raw_with_exprs.append("toIPv6OrNull(client_ip) AS _ip_parsed")
    else:
        raw_with_exprs.append("IPv4StringToNumOrDefault(client_ip) AS _ip4")
        if not keep_text:
            raw_with_exprs.append("toIPv6OrNull(client_ip) AS _ip_parsed")
    raw_with_sql = f"WITH {', '.join(raw_with_exprs)}\n        " if raw_with_exprs else ""
    raw_req_col = "" if drop_reqs else f",\n            sum({raw_w}) AS b_reqs"
    raw_outer_req = "" if drop_reqs else ", b_reqs"
    for arm in sources.arms:
        ja4_sources.append(
            f"""SELECT custom_fields['ja4'] AS ja4 FROM {sources.table}
            WHERE indexHint(service_id={{service_id:String}}
                AND event_timestamp >= {{{arm.start_param}:DateTime64(3)}}
                AND event_timestamp < {{{arm.end_param}:DateTime64(3)}})
            GROUP BY ja4"""
        )
        low = low_bits("event_timestamp")
        ip_key = parsed_ip_key("isNotNull(client_ip)", "_ip_nn", low) if is_v2 else text_ip_key(low)
        inner_arm = f"""{raw_with_sql}SELECT
            {ip_key},
            toInt64(toUnixTimestamp64Milli(min({arm.timestamp}))) AS b_min_ms,
            toInt64(toUnixTimestamp64Milli(max({arm.timestamp}))) AS b_max_ms{raw_req_col}
        FROM {sources.table}
        {arm.filter_sql}
        GROUP BY {group_by}"""
        if has_rollup:
            proj = f"ip128, bitShiftRight(kg, {g_bits}) AS pj" if wide else f"bitShiftRight(k, {g_bits}) AS pk"
            branches.append(f"SELECT {proj}, b_min_ms, b_max_ms{raw_outer_req} FROM (\n        {inner_arm}\n        )")
        else:
            branches.append(inner_arm)

    if wide:
        ip16 = "toFixedString(reinterpretAsFixedString(ip128), 16)"
        is_mapped = f"bitAnd(ip128, {_V4_MAPPED_MASK_SQL}) = {_V4_MAPPED_PREFIX_SQL}"
        row_class = f"bitShiftRight(pj, {j_bits})"
        jid_expr = f"bitAnd(pj, {(1 << j_bits) - 1})"
        ip_expr = (
            f"multiIf({row_class} = {_KEY_BLANK_IP}, '', {is_mapped}, "
            f"substring(IPv6NumToString({ip16}), 8), IPv6NumToString({ip16}))"
        )
        if has_rollup:
            pair_select, pair_part, pair_cols, pair_group = (
                "ip128,\n            pj",
                "ip128, pj",
                "ip128,\n            pj",
                "ip128, pj",
            )
        else:
            pair_select = f"ip128,\n            bitShiftRight(kg, {g_bits}) AS pj"
            pair_part = f"ip128, bitShiftRight(kg, {g_bits})"
            pair_cols, pair_group = "ip128,\n            pj", "ip128, pj"
    else:
        row_class = f"bitShiftRight(pk, {32 + j_bits})"
        jid_expr = f"bitAnd(pk, {(1 << j_bits) - 1})"
        ip_expr = f"if({row_class} = {_KEY_BLANK_IP}, '', IPv4NumToString(toUInt32(bitShiftRight(pk, {j_bits}))))"
        if has_rollup:
            pair_select, pair_part, pair_cols, pair_group = "pk", "pk", "pk", "pk"
        else:
            pair_select = f"bitShiftRight(k, {g_bits}) AS pk"
            pair_part = f"bitShiftRight(k, {g_bits})"
            pair_cols, pair_group = "pk", "pk"
    needs_fallback = (
        f"toUInt8(multiIf({row_class} = {_KEY_OTHER_IP}, {_FALLBACK_OTHER_IP}, "
        f"{jid_expr} = 0, {_FALLBACK_UNKNOWN_JA4}, 0))"
    )
    order_by = f"{_PACKED_SORT_COLS.get(sort_by, sort_by)} {sort_dir}, {_PACKED_MS_TIE_ORDER_SQL}"
    eff_end_s = end_s if end_ceil_s is None else end_ceil_s
    num_buckets = ((eff_end_s - 1) - start_bucket_s) // _GAP_BUCKET_SECONDS + 1 if eff_end_s > start_bucket_s else 1
    two_bucket_split_ms = (
        (start_bucket_s + _GAP_BUCKET_SECONDS) * 1000
        if num_buckets == 2 and all(arm.timestamp == "event_timestamp" for arm in sources.arms)
        else None
    )
    sessions_ctes = _packed_sessions_ctes_sql(
        pair_key_select=pair_select,
        pair_key_group=pair_group,
        pair_key_cols=pair_cols,
        pair_partition_by=pair_part,
        needs_fallback_expr=needs_fallback,
        two_bucket_split_ms=two_bucket_split_ms,
        omit_reqs=drop_reqs,
    )
    page_select = _packed_sessions_select_sql(
        ip_expr=ip_expr,
        jid_expr=jid_expr,
        pair_key_cols=pair_cols,
        ja4_select_expr="jd[jid] AS ja4",
        any_ja4_expr="max(toUInt8(jid != indexOf(jd, ''))) OVER ()" if flag_ja4 else "toUInt8(0)",
        order_by=order_by,
        include_total_window=include_total_window,
        offset_is_zero=offset_is_zero,
    )
    if use_literal_ja4 and ja4_values is not None:
        ja4_params = {f"kjd{i}": v for i, v in enumerate(ja4_values)}
        if extra_params is not None:
            extra_params.update(ja4_params)
        jd_cte = f"[{', '.join(f'{{kjd{i}:String}}' for i in range(len(ja4_values)))}] AS jd"
    else:
        jd_cte = f"""(
        SELECT arraySort(groupUniqArray({max_ja4})(ja4)) FROM (
            {" UNION ALL ".join(ja4_sources)}
        )
    ) AS jd"""
    return f"""/* sessions:page */
    WITH {jd_cte},
    {rollup_cte_sql}gap_buckets AS (
        {" UNION ALL ".join(branches)}
    ),{sessions_ctes}
    {page_select}"""


def _fetch_rollup_ja4_literals(
    service: HighScaleService, start_dt: datetime, end_dt: datetime
) -> tuple[list[str] | None, bool]:
    start_s = int(start_dt.astimezone(UTC).timestamp())
    end_utc = end_dt.astimezone(UTC)
    end_s = int(end_utc.timestamp()) + (1 if end_utc.microsecond else 0)
    # Match sessions:page's 30-minute gap-bucket alignment so boundary buckets never miss a JA4.
    rollup_start = datetime.fromtimestamp(start_s - (start_s % _GAP_BUCKET_SECONDS), tz=UTC)
    end_rem = end_s % _GAP_BUCKET_SECONDS
    rollup_end = datetime.fromtimestamp(end_s if end_rem == 0 else end_s + (_GAP_BUCKET_SECONDS - end_rem), tz=UTC)
    ja4_cache_key = service_digest_key(
        service.service_id,
        {
            "ep": "hs_sessions_keyed_ja4_dict",
            "cid": client_cache_token(service.client),
            "wm": _watermark_cache_key(service),
            "s": rollup_start.isoformat(),
            "e": rollup_end.isoformat(),
            "t": request_aggregates_read_table(),
        },
    )
    cached_ja4 = _ja4_dict_cache.get(ja4_cache_key)
    if cached_ja4 is not None:
        return list(cached_ja4[0]), bool(cached_ja4[1])
    ja4_dict_sql, ja4_dict_params = _build_ja4_dict_rollup_sql(
        service.client, service.service_id, rollup_start, rollup_end
    )
    ja4_rows = service.client.execute(ja4_dict_sql, ja4_dict_params)
    seen_ja4_row = False
    seen_ipv6_true = False
    ja4_set = {""}
    for r in ja4_rows:
        if int(r.get("has_ipv6") or 0):
            seen_ipv6_true = True
        elif not int(r.get("ipv6_observed") or 0):
            seen_ja4_row = True
            ja4_set.add(str(r.get("ja4") or ""))
    if not seen_ja4_row:
        return None, seen_ipv6_true
    values = sorted(ja4_set)
    if len(values) > _MAX_INLINE_JA4:
        return None, seen_ipv6_true
    _ja4_dict_cache.set(ja4_cache_key, (tuple(values), seen_ipv6_true, False))
    return values, seen_ipv6_true


def _fetch_live_session_edge_coverage(
    service: HighScaleService,
    bucket_starts: list[datetime],
) -> dict[int, bool]:
    """Return ``{bucket_epoch_s: covered_gap_free}`` for unsettled 30m edge buckets in at most one query."""
    deduped = sorted({int(ensure_utc(dt).timestamp()): ensure_utc(dt) for dt in bucket_starts}.items())
    results: dict[int, bool] = {}
    uncached: list[tuple[int, datetime, tuple[Any, ...], tuple[Any, ...], bool | None]] = []
    token = client_cache_token(service.client)
    wm = _watermark_cache_key(service)
    for b_s, b_start in deduped:
        b_end = b_start + timedelta(seconds=_GAP_BUCKET_SECONDS)
        vis_key = (
            service.service_id,
            token,
            normalize_cache_bound(b_start),
            normalize_cache_bound(b_end),
        )
        cov_key = (*vis_key, wm)
        cached_vis = _session_rollup_visibility_cache.get(vis_key)
        if cached_vis is False:
            _log_session_rollup(service.service_id, "unfenced_cached", b_start, b_end)
            results[b_s] = False
            continue
        if cached_vis is True:
            cached_cov = _session_rollup_coverage_cache.get(cov_key)
            if cached_cov is _COV_MISS:
                results[b_s] = False
                continue
            if cached_cov is not None:
                results[b_s] = not cached_cov[0][0]
                continue
        uncached.append((b_s, b_start, vis_key, cov_key, cached_vis))

    if not uncached:
        return results
    if len(uncached) == 1:
        b_s, b_start, _vis_key, _cov_key, _cached_vis = uncached[0]
        live_cov = _fetch_session_rollup_coverage(
            service, b_start, b_start + timedelta(seconds=_GAP_BUCKET_SECONDS), include_settled=False
        )
        results[b_s] = live_cov is not None and not live_cov[0]
        return results

    include_vis = any(cached_vis is None for *_rest, cached_vis in uncached)
    spans = [(b_s, b_s + _GAP_BUCKET_SECONDS) for b_s, *_rest in uncached]
    sess_fence = visible_rollup_publication_fence_sql("session_gap_buckets")
    agg_table = request_aggregates_read_table()
    agg_fence = visible_publication_fence_sql("request_aggregate")
    sess_time_pred = pk_range_or_expr(spans, column="gap_bucket")
    agg_time_pred = pk_range_or_expr(spans, column="bucket_start")
    if include_vis:
        sess_vis_pred = f"publication_state='visible' AND {sess_fence}"
        sess_branch = (
            "SELECT toDateTime(gap_bucket, 'UTC') AS gap_bucket, "
            f"toUInt8(countIf({sess_vis_pred}) > 0) AS has_sess, "
            "toUInt8(0) AS has_agg, "
            f"toUInt64(sumIf(b_reqs, {sess_vis_pred})) AS sess_reqs, "
            "toUInt64(0) AS agg_reqs, "
            f"toUInt64(countIf({_SESSION_WEIGHT_W_COND} AND {sess_vis_pred})) AS w_rows, "
            f"toUInt64(countIf({_SESSION_WEIGHT_U_COND} AND {sess_vis_pred})) AS u_rows, "
            f"toUInt64(countIf(NOT ({sess_vis_pred}))) AS unfenced_rows "
            f"FROM {SESSION_GAP_BUCKETS_TABLE} "
            f"WHERE service_id={{service_id:String}} AND {sess_time_pred} "
            "GROUP BY gap_bucket"
        )
        zero_unfenced = ", toUInt64(0) AS unfenced_rows"
        sel_unfenced = ", sum(unfenced_rows) AS s_unfenced"
    else:
        sess_branch = (
            "SELECT toDateTime(gap_bucket, 'UTC') AS gap_bucket, "
            "toUInt8(1) AS has_sess, "
            "toUInt8(0) AS has_agg, "
            "toUInt64(sum(b_reqs)) AS sess_reqs, "
            "toUInt64(0) AS agg_reqs, "
            f"toUInt64(countIf({_SESSION_WEIGHT_W_COND})) AS w_rows, "
            f"toUInt64(countIf({_SESSION_WEIGHT_U_COND})) AS u_rows "
            f"FROM {SESSION_GAP_BUCKETS_TABLE} "
            f"WHERE service_id={{service_id:String}} AND publication_state='visible' AND {sess_fence} "
            f"AND {sess_time_pred} "
            "GROUP BY gap_bucket"
        )
        zero_unfenced = ""
        sel_unfenced = ""
    agg_branch = (
        "SELECT toStartOfInterval(toDateTime(bucket_start, 'UTC'), INTERVAL 1800 SECOND) AS gap_bucket, "
        "toUInt8(0) AS has_sess, "
        "toUInt8(1) AS has_agg, "
        "toUInt64(0) AS sess_reqs, "
        "toUInt64(sum(request_count)) AS agg_reqs, "
        f"toUInt64(0) AS w_rows, toUInt64(0) AS u_rows{zero_unfenced} "
        f"FROM {agg_table} "
        f"WHERE service_id={{service_id:String}} AND {agg_fence} AND {agg_time_pred} "
        "AND dimension = 'status' "
        "GROUP BY gap_bucket"
    )
    cov_sql = (
        "/* sessions:rollup_coverage */ "
        "SELECT toUInt32(toUnixTimestamp(gap_bucket)) AS bucket_epoch, "
        "max(has_sess) AS has_sess, max(has_agg) AS has_agg, "
        "sum(sess_reqs) AS m_sess_reqs, sum(agg_reqs) AS m_agg_reqs, "
        f"sum(w_rows) AS s_w_rows, sum(u_rows) AS s_u_rows{sel_unfenced} "
        f"FROM ({sess_branch} UNION ALL {agg_branch}) "
        "GROUP BY gap_bucket"
    )
    rows = service.client.execute(cov_sql, {"service_id": service.service_id}) or []
    by_epoch = {int(r.get("bucket_epoch") or 0): r for r in rows}
    for b_s, b_start, vis_key, cov_key, cached_vis in uncached:
        results[b_s] = _store_live_edge_coverage_row(
            service, b_start, vis_key, cov_key, cached_vis, by_epoch.get(b_s, {})
        )
    return results


def _build_two_settled_buckets_merge_sql(
    b0: tuple[int, int],
    b1: tuple[int, int],
    *,
    sort_by: str,
    sort_dir: str,
    flag_ja4: bool,
    settled_w_ready: bool,
    include_total_window: bool,
    omit_reqs: bool,
) -> str:
    b0_s, b0_g = b0
    b1_s, b1_g = b1
    req_expr = _settled_req_expr(settled_w_ready)
    req_col = "" if omit_reqs else f", {req_expr} AS b_reqs"
    ip_render = _rollup_ip_render_sql("client_ip")
    sort_col = {
        "session_start": "ss_ms",
        "session_end": "se_ms",
        "req_count": "req_count",
        "ip": "ip",
        "ja4": "ja4",
    }.get(sort_by, sort_by)
    order_by = f"{sort_col} {sort_dir}, ip ASC, ja4 ASC, ss_ms ASC, se_ms ASC"
    total_expr = "count() OVER () AS total_sessions" if include_total_window else "toUInt64(0) AS total_sessions"
    any_ja4_expr = "max(toUInt8(ja4 != '')) OVER () AS any_ja4" if flag_ja4 else "toUInt8(0) AS any_ja4"
    if omit_reqs:
        joined_req_cols = ""
        raw_req_expr = "toUInt64(0) AS req_count"
    else:
        joined_req_cols = """
            ifNull(b0.b_reqs, 0.0) AS b0_reqs,
            ifNull(b1.b_reqs, 0.0) AS b1_reqs,"""
        raw_req_expr = (
            "toUInt64(round(if(is_split AND idx = 2, b1_reqs, if(is_split, b0_reqs, b0_reqs + b1_reqs)))) AS req_count"
        )
    return f"""/* sessions:page */
    WITH joined AS (
        SELECT
            if(ifNull(b0.ok, 0) = 1, b0.has_ip, b1.has_ip) AS has_ip,
            if(ifNull(b0.ok, 0) = 1, b0.client_ip, b1.client_ip) AS client_ip,
            if(ifNull(b0.ok, 0) = 1, b0.ja4, b1.ja4) AS ja4,
            ifNull(b0.ok, 0) AS has_b0,
            ifNull(b1.ok, 0) AS has_b1,
            ifNull(b0.b_min_ms, toInt64(0)) AS b0_min_ms,
            ifNull(b0.b_max_ms, toInt64(0)) AS b0_max_ms,
            ifNull(b1.b_min_ms, toInt64(0)) AS b1_min_ms,
            ifNull(b1.b_max_ms, toInt64(0)) AS b1_max_ms,{joined_req_cols}
            (ifNull(b0.ok, 0) = 1 AND ifNull(b1.ok, 0) = 1
                AND toInt64(intDiv(b1.b_min_ms, 1000)) - toInt64(intDiv(b0.b_max_ms, 1000)) > {_GAP_BUCKET_SECONDS}) AS is_split
        FROM (
            SELECT toUInt8(1) AS ok, has_ip, client_ip, ja4, b_min_ms, b_max_ms{req_col}
            FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE}
            WHERE service_id={{service_id:String}}
                AND gap_bucket = toDateTime({b0_s}, 'UTC')
                AND generation = toUInt64({b0_g})
        ) AS b0
        FULL OUTER JOIN (
            SELECT toUInt8(1) AS ok, has_ip, client_ip, ja4, b_min_ms, b_max_ms{req_col}
            FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE}
            WHERE service_id={{service_id:String}}
                AND gap_bucket = toDateTime({b1_s}, 'UTC')
                AND generation = toUInt64({b1_g})
        ) AS b1
        ON b0.has_ip = b1.has_ip AND b0.client_ip = b1.client_ip AND b0.ja4 = b1.ja4
    ),
    sessions_raw AS (
        SELECT
            {ip_render} AS ip,
            ja4,
            if(is_split AND idx = 2, toInt64(b1_min_ms), if(has_b0 = 1, toInt64(b0_min_ms), toInt64(b1_min_ms))) AS ss_ms,
            if(is_split AND idx = 2, toInt64(b1_max_ms), if(is_split, toInt64(b0_max_ms), if(has_b1 = 1, toInt64(b1_max_ms), toInt64(b0_max_ms)))) AS se_ms,
            {raw_req_expr},
            toUInt32(if(is_split AND idx = 2, 2, 1)) AS sid
        FROM joined
        ARRAY JOIN if(is_split, [toUInt8(1), toUInt8(2)], [toUInt8(1)]) AS idx
    )
    SELECT
        ip,
        ja4,
        fromUnixTimestamp64Milli(ss_ms, 'UTC') AS session_start,
        fromUnixTimestamp64Milli(se_ms, 'UTC') AS session_end,
        req_count,
        CAST(NULL, 'Nullable(UInt64)') AS reqs_4xx,
        CAST(NULL, 'Nullable(UInt64)') AS reqs_5xx,
        toUInt64(0) AS total_bytes,
        toUInt64(0) AS edge_count,
        toUInt64(0) AS shield_count,
        toUInt8(0) AS has_rtt_row,
        toUInt8(0) AS has_edge_sid_row,
        toUInt64(0) AS streaming_reqs,
        sid,
        if(req_count >= {{min_reqs_flag:UInt32}} OR {{min_4xx_pct_flag:Float64}} <= 0,
            toUInt8(1), CAST(NULL, 'Nullable(UInt8)')) AS flagged,
        (toUInt64(0) > 0) AS is_streaming,
        total_sessions,
        toUInt8(0) AS any_rtt,
        any_ja4,
        toUInt8(0) AS any_edge,
        toUInt8(0) AS any_edge_sid,
        toUInt8(0) AS any_cmcd
    FROM (
        SELECT
            ip,
            ja4,
            ss_ms,
            se_ms,
            req_count,
            sid,
            {total_expr},
            {any_ja4_expr}
        FROM sessions_raw
    )
    ORDER BY {order_by}
    LIMIT {{limit:UInt32}} OFFSET {{offset:UInt32}}"""


def _keyed_sessions_page(
    service: HighScaleService,
    sources: _SessionPageSources,
    params: dict[str, Any],
    *,
    base_s: int,
    end_s: int,
    sort_by: str,
    sort_dir: str,
    flag_ja4: bool,
    ja4_start_dt: datetime | None = None,
    ja4_end_dt: datetime | None = None,
    use_rollup_ja4: bool = False,
    prefetched_ja4: tuple[list[str] | None, bool] | None = None,
    include_total_window: bool = True,
    end_ceil_s: int | None = None,
    omit_reqs: bool = False,
) -> list[Any] | None:
    """Return one sessions page from the integer-key query, or None when only the general query is exact."""
    supports_settings = "settings" in inspect.signature(service.client.execute).parameters
    if (
        supports_settings
        and not sources.arms
        and sources.rollup_filter_sql is None
        and len(sources.settled_pairs) == 2
        and sources.settled_pairs[1][0] == sources.settled_pairs[0][0] + _GAP_BUCKET_SECONDS
    ):
        merge_sql = _build_two_settled_buckets_merge_sql(
            sources.settled_pairs[0],
            sources.settled_pairs[1],
            sort_by=sort_by,
            sort_dir=sort_dir,
            flag_ja4=flag_ja4,
            settled_w_ready=sources.settled_w_ready,
            include_total_window=include_total_window,
            omit_reqs=omit_reqs and sort_by != "req_count",
        )
        return service.client.execute(merge_sql, params, settings={"join_algorithm": "full_sorting_merge"})
    form_key = (
        service.service_id,
        client_cache_token(service.client),
        sources.table,
        not sources.has_rollup,
    )
    ipv6_form = _IP_FORM_NONE if not sources.has_rollup else _IP_FORM_V6
    # Pulling JA4 (and is_ipv6) from minute rollups avoids rescanning session_gap_buckets and
    # prevents LIMIT 65536 from missing IPv6 rows sorted after ::ffff: IPv4-mapped addresses.
    ja4_literals: list[str] | None = None
    rollup_has_ipv6 = False
    if use_rollup_ja4 and prefetched_ja4 is not None:
        ja4_literals = list(prefetched_ja4[0]) if prefetched_ja4[0] is not None else None
        rollup_has_ipv6 = bool(prefetched_ja4[1])
    elif use_rollup_ja4 and ja4_start_dt is not None and ja4_end_dt is not None:
        ja4_literals, rollup_has_ipv6 = _fetch_rollup_ja4_literals(service, ja4_start_dt, ja4_end_dt)
    ip_form = _session_ip_form_cache.get(form_key)
    if rollup_has_ipv6 and ip_form != ipv6_form:
        ip_form = ipv6_form
        _session_ip_form_cache.set(form_key, ip_form)
    elif ip_form is None:
        sampled = service.client.execute(_session_ip_form_probe_sql(sources), params)
        ip_form = ipv6_form if sampled and int(sampled[0].get("has_ipv6") or 0) else _IP_FORM_V4
        _session_ip_form_cache.set(form_key, ip_form)
    exec_settings = {"optimize_aggregation_in_order": "1"} if sources.has_rollup and supports_settings else None
    while ip_form != _IP_FORM_NONE:
        if ja4_literals is not None and len(ja4_literals) > _MAX_INLINE_JA4:
            return None
        extra_params: dict[str, Any] = {}
        sql = _build_keyed_sessions_page_sql(
            sources,
            base_s=base_s,
            end_s=end_s,
            sort_by=sort_by,
            sort_dir=sort_dir,
            ip_form=ip_form,
            flag_ja4=flag_ja4,
            ja4_values=ja4_literals,
            extra_params=extra_params,
            include_total_window=include_total_window,
            offset_is_zero=int(params.get("offset") or 0) == 0,
            end_ceil_s=end_ceil_s,
            omit_reqs=omit_reqs,
        )
        if sql is None:
            return None
        query_params = {**params, **extra_params} if extra_params else params
        rows = (
            service.client.execute(sql, query_params, settings=exec_settings)
            if exec_settings is not None
            else service.client.execute(sql, query_params)
        )
        if not rows:
            return rows if not params["offset"] else None
        needs_fallback = int(rows[0].get("needs_fallback") or 0)
        if needs_fallback == 0:
            return [{k: v for k, v in dict(row).items() if k != "needs_fallback"} for row in rows]
        if needs_fallback == _FALLBACK_UNKNOWN_JA4:
            if ja4_literals is not None:
                ja4_literals = None
                continue
            return None
        ip_form = ipv6_form if ip_form == _IP_FORM_V4 else _IP_FORM_NONE
        _session_ip_form_cache.set(form_key, ip_form)
    return None


# A half-open 30-minute bucket cannot contain a session break (>1800 whole seconds).
# Its first and last event suffice for the gaps to both neighboring buckets.
_SESSIONS_INDEX_FAST_CTE = """
    WITH raw_events AS (
        SELECT
            client_ip AS ip,
            custom_fields['ja4'] AS ja4,
            toUInt64(toUnixTimestamp64Milli({request_timestamp})) AS ts_ms,
            {sample_weight} AS _w,
            toUInt8(toFloat64OrNull(custom_fields['tcp_rtt']) IS NOT NULL) AS has_rtt,
            toUInt8(lower(custom_fields['edge']) IN ('1', 'true') OR lower(custom_fields['edge']) IN ('0', 'false')) AS has_edge,
            toUInt8(custom_fields['edge_sid'] != '') AS has_esid,
            toUInt8(cmcd['sid'] != '') AS has_cmcd
        FROM request_facts
        {where_clause}
    ),
    gap_buckets AS (
        SELECT
            ip,
            ja4,
            intDiv(ts_ms, 1800000) AS gap_bucket,
            toUInt64(min(ts_ms)) AS b_min_ms,
            toUInt64(max(ts_ms)) AS b_max_ms,
            sum(_w) AS b_reqs,
            toUInt8(max(has_rtt)) AS b_rtt,
            toUInt8(max(has_edge)) AS b_edge,
            toUInt8(max(has_esid)) AS b_esid,
            toUInt8(max(has_cmcd)) AS b_cmcd
        FROM raw_events
        GROUP BY ip, ja4, gap_bucket
    ),
    pair_grouped AS (
        SELECT
            ip,
            ja4,
            min(b_min_ms) AS p_min_ms,
            max(b_max_ms) AS p_max_ms,
            sum(b_reqs) AS p_reqs,
            max(b_rtt) AS p_rtt,
            max(b_edge) AS p_edge,
            max(b_esid) AS p_esid,
            max(b_cmcd) AS p_cmcd,
            if(intDiv(max(b_max_ms), 1000) - intDiv(min(b_min_ms), 1000) > 1800, groupArray((b_min_ms, b_max_ms, b_reqs)), CAST([], 'Array(Tuple(UInt64, UInt64, Float64))')) AS raw_buckets
        FROM gap_buckets
        GROUP BY ip, ja4
    ),
    pair_sorted AS (
        SELECT
            *,
            arraySort(x -> x.1, raw_buckets) AS sorted_b
        FROM pair_grouped
    ),
    pair_sessions AS (
        SELECT
            *,
            if(
                intDiv(p_max_ms, 1000) - intDiv(p_min_ms, 1000) <= 1800,
                [toUInt32(1)],
                arrayFilter(
                    i -> i = 1 OR toInt64(intDiv(sorted_b[i].1, 1000)) - toInt64(intDiv(sorted_b[i - 1].2, 1000)) > 1800,
                    arrayEnumerate(sorted_b)
                )
            ) AS starts
        FROM pair_sorted
    ),
    sessions_agg AS (
        SELECT
            ip,
            ja4,
            fromUnixTimestamp64Milli(if(sess_idx = 0, toInt64(p_min_ms), toInt64(sorted_b[starts[sess_idx]].1)), 'UTC') AS session_start,
            fromUnixTimestamp64Milli(if(
                sess_idx = 0,
                toInt64(p_max_ms),
                toInt64(sorted_b[if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - 1, toInt64(length(sorted_b)))].2)
            ), 'UTC') AS session_end,
            if(
                sess_idx = 0,
                toUInt64(round(p_reqs)),
                toUInt64(round(arraySum(x -> x.3, arraySlice(
                    sorted_b,
                    greatest(toUInt64(starts[sess_idx]), 1),
                    toUInt64(greatest(if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - toInt64(starts[sess_idx]), toInt64(length(sorted_b)) - toInt64(starts[sess_idx]) + 1), 0))
                ))))
            ) AS req_count,
            CAST(NULL, 'Nullable(UInt64)') AS reqs_4xx,
            CAST(NULL, 'Nullable(UInt64)') AS reqs_5xx,
            toUInt64(0) AS total_bytes,
            toUInt64(p_edge) AS edge_count,
            toUInt64(0) AS shield_count,
            p_rtt AS has_rtt_row,
            p_esid AS has_edge_sid_row,
            toUInt64(p_cmcd) AS streaming_reqs,
            if(sess_idx = 0, toUInt32(1), sess_idx) AS sid
        FROM pair_sessions
        ARRAY JOIN if(length(starts) <= 1, [toUInt32(0)], arrayEnumerate(starts)) AS sess_idx
    ),
    flagged_sessions AS (
        SELECT
            *,
            if(req_count >= {{min_reqs_flag:UInt32}} OR {{min_4xx_pct_flag:Float64}} <= 0,
                toUInt8(1), CAST(NULL, 'Nullable(UInt8)')) AS flagged,
            (streaming_reqs > 0) AS is_streaming
        FROM sessions_agg
    )
"""
_SESSIONS_SLIM_INDEX_FAST_CTE = """
    WITH raw_events AS (
        SELECT
            client_ip AS ip,
            custom_fields['ja4'] AS ja4,
            toUInt64(toUnixTimestamp64Milli({request_timestamp})) AS ts_ms,
            {sample_weight} AS _w
        FROM request_facts
        {where_clause}
    ),
    gap_buckets AS (
        SELECT
            ip,
            ja4,
            intDiv(ts_ms, 1800000) AS gap_bucket,
            toUInt64(min(ts_ms)) AS b_min_ms,
            toUInt64(max(ts_ms)) AS b_max_ms,
            sum(_w) AS b_reqs
        FROM raw_events
        GROUP BY ip, ja4, gap_bucket
    ),
    pair_grouped AS (
        SELECT
            ip,
            ja4,
            min(b_min_ms) AS p_min_ms,
            max(b_max_ms) AS p_max_ms,
            sum(b_reqs) AS p_reqs,
            if(intDiv(max(b_max_ms), 1000) - intDiv(min(b_min_ms), 1000) > 1800, groupArray((b_min_ms, b_max_ms, b_reqs)), CAST([], 'Array(Tuple(UInt64, UInt64, Float64))')) AS raw_buckets
        FROM gap_buckets
        GROUP BY ip, ja4
    ),
    pair_sorted AS (
        SELECT
            *,
            arraySort(x -> x.1, raw_buckets) AS sorted_b
        FROM pair_grouped
    ),
    pair_sessions AS (
        SELECT
            *,
            if(
                intDiv(p_max_ms, 1000) - intDiv(p_min_ms, 1000) <= 1800,
                [toUInt32(1)],
                arrayFilter(
                    i -> i = 1 OR toInt64(intDiv(sorted_b[i].1, 1000)) - toInt64(intDiv(sorted_b[i - 1].2, 1000)) > 1800,
                    arrayEnumerate(sorted_b)
                )
            ) AS starts
        FROM pair_sorted
    ),
    sessions_agg AS (
        SELECT
            ip,
            ja4,
            fromUnixTimestamp64Milli(if(sess_idx = 0, toInt64(p_min_ms), toInt64(sorted_b[starts[sess_idx]].1)), 'UTC') AS session_start,
            fromUnixTimestamp64Milli(if(
                sess_idx = 0,
                toInt64(p_max_ms),
                toInt64(sorted_b[if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - 1, toInt64(length(sorted_b)))].2)
            ), 'UTC') AS session_end,
            if(
                sess_idx = 0,
                toUInt64(round(p_reqs)),
                toUInt64(round(arraySum(x -> x.3, arraySlice(
                    sorted_b,
                    greatest(toUInt64(starts[sess_idx]), 1),
                    toUInt64(greatest(if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - toInt64(starts[sess_idx]), toInt64(length(sorted_b)) - toInt64(starts[sess_idx]) + 1), 0))
                ))))
            ) AS req_count,
            CAST(NULL, 'Nullable(UInt64)') AS reqs_4xx,
            CAST(NULL, 'Nullable(UInt64)') AS reqs_5xx,
            toUInt64(0) AS total_bytes,
            toUInt64(0) AS edge_count,
            toUInt64(0) AS shield_count,
            toUInt8(0) AS has_rtt_row,
            toUInt8(0) AS has_edge_sid_row,
            toUInt64(0) AS streaming_reqs,
            if(sess_idx = 0, toUInt32(1), sess_idx) AS sid
        FROM pair_sessions
        ARRAY JOIN if(length(starts) <= 1, [toUInt32(0)], arrayEnumerate(starts)) AS sess_idx
    ),
    flagged_sessions AS (
        SELECT
            *,
            if(req_count >= {{min_reqs_flag:UInt32}} OR {{min_4xx_pct_flag:Float64}} <= 0,
                toUInt8(1), CAST(NULL, 'Nullable(UInt8)')) AS flagged,
            (streaming_reqs > 0) AS is_streaming
        FROM sessions_agg
    )
"""
_SESSIONS_FAST_CTE = """
    WITH raw_events AS (
        SELECT
            client_ip AS ip,
            custom_fields['ja4'] AS ja4,
            toUInt64(toUnixTimestamp64Milli({request_timestamp})) AS ts_ms,
            {sample_weight} AS _w,
            toFloat64(greatest(toInt64OrZero(custom_fields['resp_bytes']), 0)) AS resp_bytes,
            toUInt64(ifNull(toInt32OrNull(custom_fields['status']) > 0, 0) = 0) AS status_missing_flag,
            toUInt8(toInt32OrZero(custom_fields['status']) >= 400 AND toInt32OrZero(custom_fields['status']) < 500) AS is_4xx,
            toUInt8(toInt32OrZero(custom_fields['status']) >= 500) AS is_5xx,
            toUInt8(lower(custom_fields['edge']) IN ('1', 'true')) AS is_edge,
            toUInt8(lower(custom_fields['edge']) IN ('0', 'false')) AS is_shield,
            toUInt8(toFloat64OrNull(custom_fields['tcp_rtt']) IS NOT NULL) AS has_rtt,
            toUInt8(custom_fields['edge_sid'] != '') AS has_esid,
            toUInt8(cmcd['sid'] != '') AS is_cmcd
        FROM request_facts
        {where_clause}
    ),
    gap_buckets AS (
        SELECT
            ip,
            ja4,
            intDiv(ts_ms, 1800000) AS gap_bucket,
            toUInt64(min(ts_ms)) AS b_min_ms,
            toUInt64(max(ts_ms)) AS b_max_ms,
            sum(_w) AS b_reqs,
            sumIf(_w, is_4xx = 1) AS b_4xx,
            sumIf(_w, is_5xx = 1) AS b_5xx,
            toUInt64(sum(status_missing_flag)) AS b_missing,
            sum(resp_bytes * _w) AS b_bytes,
            sumIf(_w, is_edge = 1) AS b_edge,
            sumIf(_w, is_shield = 1) AS b_shield,
            toUInt8(max(has_rtt)) AS b_rtt,
            toUInt8(max(has_esid)) AS b_esid,
            sumIf(_w, is_cmcd = 1) AS b_stream
        FROM raw_events
        GROUP BY ip, ja4, gap_bucket
    ),
    pair_grouped AS (
        SELECT
            ip,
            ja4,
            min(b_min_ms) AS p_min_ms,
            max(b_max_ms) AS p_max_ms,
            sum(b_reqs) AS p_reqs,
            sum(b_4xx) AS p_4xx,
            sum(b_5xx) AS p_5xx,
            sum(b_missing) AS p_missing,
            sum(b_bytes) AS p_bytes,
            sum(b_edge) AS p_edge,
            sum(b_shield) AS p_shield,
            max(b_rtt) AS p_rtt,
            max(b_esid) AS p_esid,
            sum(b_stream) AS p_stream,
            if(intDiv(max(b_max_ms), 1000) - intDiv(min(b_min_ms), 1000) > 1800, groupArray((b_min_ms, b_max_ms, b_reqs, b_4xx, b_5xx, b_missing, b_bytes, b_edge, b_shield, b_rtt, b_esid, b_stream)), CAST([], 'Array(Tuple(UInt64, UInt64, Float64, Float64, Float64, UInt64, Float64, Float64, Float64, UInt8, UInt8, Float64))')) AS raw_buckets
        FROM gap_buckets
        GROUP BY ip, ja4
    ),
    pair_sorted AS (
        SELECT
            *,
            arraySort(x -> x.1, raw_buckets) AS sorted_b
        FROM pair_grouped
    ),
    pair_sessions AS (
        SELECT
            *,
            if(
                intDiv(p_max_ms, 1000) - intDiv(p_min_ms, 1000) <= 1800,
                [toUInt32(1)],
                arrayFilter(
                    i -> i = 1 OR toInt64(intDiv(sorted_b[i].1, 1000)) - toInt64(intDiv(sorted_b[i - 1].2, 1000)) > 1800,
                    arrayEnumerate(sorted_b)
                )
            ) AS starts
        FROM pair_sorted
    ),
    sessions_sliced AS (
        SELECT
            ip,
            ja4,
            p_min_ms,
            p_max_ms,
            p_reqs,
            p_4xx,
            p_5xx,
            p_missing,
            p_bytes,
            p_edge,
            p_shield,
            p_rtt,
            p_esid,
            p_stream,
            sess_idx,
            if(
                sess_idx = 0,
                CAST([], 'Array(Tuple(UInt64, UInt64, Float64, Float64, Float64, UInt64, Float64, Float64, Float64, UInt8, UInt8, Float64))'),
                arraySlice(
                    sorted_b,
                    greatest(toUInt64(starts[sess_idx]), 1),
                    toUInt64(greatest(if(sess_idx < length(starts), toInt64(starts[sess_idx + 1]) - toInt64(starts[sess_idx]), toInt64(length(sorted_b)) - toInt64(starts[sess_idx]) + 1), 0))
                )
            ) AS s_b
        FROM pair_sessions
        ARRAY JOIN if(length(starts) <= 1, [toUInt32(0)], arrayEnumerate(starts)) AS sess_idx
    ),
    sessions_agg AS (
        SELECT
            ip,
            ja4,
            fromUnixTimestamp64Milli(if(sess_idx = 0, toInt64(p_min_ms), toInt64(s_b[1].1)), 'UTC') AS session_start,
            fromUnixTimestamp64Milli(if(sess_idx = 0, toInt64(p_max_ms), toInt64(s_b[-1].2)), 'UTC') AS session_end,
            if(sess_idx = 0, toUInt64(round(p_reqs)), toUInt64(round(arraySum(x -> x.3, s_b)))) AS req_count,
            if(sess_idx = 0, toUInt64(round(p_4xx)), toUInt64(round(arraySum(x -> x.4, s_b)))) AS observed_4xx,
            if(sess_idx = 0, toUInt64(round(p_5xx)), toUInt64(round(arraySum(x -> x.5, s_b)))) AS observed_5xx,
            if(sess_idx = 0, toUInt64(p_missing), toUInt64(arraySum(x -> x.6, s_b))) AS status_missing,
            if(sess_idx = 0, toUInt64(round(p_bytes)), toUInt64(round(arraySum(x -> x.7, s_b)))) AS total_bytes,
            if(sess_idx = 0, toUInt64(round(p_edge)), toUInt64(round(arraySum(x -> x.8, s_b)))) AS edge_count,
            if(sess_idx = 0, toUInt64(round(p_shield)), toUInt64(round(arraySum(x -> x.9, s_b)))) AS shield_count,
            if(sess_idx = 0, toUInt8(p_rtt), toUInt8(arrayMax(x -> x.10, s_b))) AS has_rtt_row,
            if(sess_idx = 0, toUInt8(p_esid), toUInt8(arrayMax(x -> x.11, s_b))) AS has_edge_sid_row,
            if(sess_idx = 0, toUInt64(round(p_stream)), toUInt64(round(arraySum(x -> x.12, s_b)))) AS streaming_reqs,
            if(sess_idx = 0, toUInt32(1), sess_idx) AS sid
        FROM sessions_sliced
    ),
    flagged_sessions AS (
        SELECT
            *,
            if(status_missing = 0, observed_4xx, NULL) AS reqs_4xx,
            if(status_missing = 0, observed_5xx, NULL) AS reqs_5xx,
            multiIf(req_count >= {{min_reqs_flag:UInt32}}
                OR (req_count > 0 AND (observed_4xx * 100.0 / req_count) >= {{min_4xx_pct_flag:Float64}}),
                toUInt8(1), status_missing > 0, CAST(NULL, 'Nullable(UInt8)'), toUInt8(0)) AS flagged,
            (streaming_reqs > 0) AS is_streaming
        FROM sessions_agg
    )
"""
_SESSIONS_CTE = """
    WITH raw_events AS (
        SELECT
            client_ip AS ip,
            custom_fields['ja4'] AS ja4,
            {request_timestamp} AS ts,
            {sample_weight} AS _w,
            country,
            toInt32OrNull(custom_fields['asn']) AS asn,
            url,
            custom_fields['edge'] AS edge,
            custom_fields['edge_sid'] AS edge_sid,
            custom_fields['ua'] AS ua,
            if(toInt32OrNull(custom_fields['status']) > 0, toInt32OrNull(custom_fields['status']), NULL) AS status,
            toFloat64(greatest(toInt64OrZero(custom_fields['resp_bytes']), 0)) AS resp_bytes,
            toFloat64OrNull(custom_fields['tcp_rtt']) AS tcp_rtt,
            cmcd['sid'] AS cmcd_sid
        FROM request_facts
        {where_clause}
    ),
    base AS (
        SELECT
            ip,
            ja4,
            toStartOfMinute(ts) AS bucket_ts,
            min(ts) AS min_ts,
            max(ts) AS max_ts,
            sum(_w) AS req_count,
            min(asn) AS asn,
            min(country) AS country,
            uniqState(url) AS url_state,
            min(ua) AS ua,
            sumIf(_w, status >= 400 AND status < 500) AS observed_4xx,
            sumIf(_w, status >= 500) AS observed_5xx,
            countIf(status IS NULL) AS status_missing,
            sum(resp_bytes * _w) AS total_bytes,
            medianState(tcp_rtt) AS rtt_state,
            sumIf(_w, lower(edge) IN ('1', 'true')) AS edge_count,
            sumIf(_w, lower(edge) IN ('0', 'false')) AS shield_count,
            max(edge_sid) AS edge_sid,
            sumIf(_w, cmcd_sid != '') AS streaming_reqs
        FROM raw_events
        GROUP BY ip, ja4, bucket_ts
    ),
    gaps AS (
        SELECT
            *,
            dateDiff('second', lagInFrame(max_ts) OVER (PARTITION BY ip, ja4 ORDER BY min_ts), min_ts) AS gap
        FROM base
    ),
    sessions_raw AS (
        SELECT
            *,
            sum(if(gap IS NULL OR gap > 1800, 1, 0)) OVER (
                PARTITION BY ip, ja4 ORDER BY min_ts
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS sid
        FROM gaps
    ),
    sessions_agg AS (
        SELECT
            ip,
            ja4,
            min(min_ts) AS session_start,
            max(max_ts) AS session_end,
            toUInt64(round(sum(req_count))) AS req_count,
            min(asn) AS asn,
            min(country) AS country,
            uniqMerge(url_state) AS unique_urls,
            min(ua) AS ua,
            toUInt64(round(sum(observed_4xx))) AS observed_4xx,
            toUInt64(round(sum(observed_5xx))) AS observed_5xx,
            sum(status_missing) AS status_missing,
            toUInt64(round(sum(total_bytes))) AS total_bytes,
            medianMerge(rtt_state) / 1000.0 AS median_rtt_ms,
            toUInt64(round(sum(edge_count))) AS edge_count,
            toUInt64(round(sum(shield_count))) AS shield_count,
            max(edge_sid) AS edge_sid,
            toUInt64(round(sum(streaming_reqs))) AS streaming_reqs,
            sid
        FROM sessions_raw
        GROUP BY ip, ja4, sid
    ),
    flagged_sessions AS (
        SELECT
            *,
            toUInt8(median_rtt_ms IS NOT NULL) AS has_rtt_row,
            toUInt8(edge_sid != '') AS has_edge_sid_row,
            if(status_missing = 0, observed_4xx, NULL) AS reqs_4xx,
            if(status_missing = 0, observed_5xx, NULL) AS reqs_5xx,
            multiIf(req_count >= {{min_reqs_flag:UInt32}}
                OR (req_count > 0 AND (observed_4xx * 100.0 / req_count) >= {{min_4xx_pct_flag:Float64}}),
                toUInt8(1), status_missing > 0, CAST(NULL, 'Nullable(UInt8)'), toUInt8(0)) AS flagged,
            (streaming_reqs > 0) AS is_streaming
        FROM sessions_agg
    )
"""
_FILTERED = """
    FROM flagged_sessions
    WHERE (({streaming_only:UInt8} = 0) OR is_streaming = 1)
      AND (({flagged_only:UInt8} = 0) OR flagged = 1)
"""
_asn_label_map = build_asn_label_map


def _as_dt(val: Any) -> datetime | None:
    if isinstance(val, datetime):
        return val
    if isinstance(val, str):
        return range_value(val) if val else None
    return None


def _enrich_paginated_sessions(
    service: HighScaleService,
    rows: list[dict[str, Any]],
    where: str,
    params: dict[str, Any],
    *,
    request_timestamp: str | None = None,
    include_rtt: bool = True,
    include_cmcd: bool = True,
    table: str | None = None,
) -> None:
    target = request_facts_read_table() if table is None else table
    is_v2 = target == REQUEST_FACTS_V2_TABLE
    req_ts_sql = request_timestamp_sql(target) if request_timestamp is None else request_timestamp
    pk_idxs: list[int] = []
    pk_ips: list[str] = []
    pk_ja4s: list[str] = []
    pk_starts: list[str] = []
    pk_ends: list[str] = []
    intervals: list[tuple[int, int]] = []
    orig_scan_start = _as_dt(params.get("scan_start"))
    orig_end_time = _as_dt(params.get("end_time"))
    enrich_params: dict[str, Any] = dict(params)
    min_start: datetime | None = None
    max_end: datetime | None = None
    unique_ips: list[str] = []
    seen_ips: set[str] = set()
    has_null_ip = False
    for idx, row in enumerate(rows):
        row.setdefault("asn", None)
        row.setdefault("country", "")
        row.setdefault("unique_urls", 0)
        row.setdefault("ua", "")
        row.setdefault("median_rtt_ms", None)
        row.setdefault("edge_sid", "")
        s_dt, e_dt = _as_dt(row.get("session_start")), _as_dt(row.get("session_end"))
        if s_dt is None or e_dt is None:
            continue
        ip_val = str(row.get("ip") or "")
        if is_v2:
            if ip_val == "":
                pk_ip_val = ""
            else:
                pk_ip_v6 = _v2_ip_to_ch_ipv6(ip_val)
                if pk_ip_v6 is None:
                    continue
                pk_ip_val = pk_ip_v6
        else:
            pk_ip_val = ip_val
        s_utc, e_utc = ensure_utc(s_dt), ensure_utc(e_dt)
        if min_start is None or s_utc < min_start:
            min_start = s_utc
        if max_end is None or e_utc > max_end:
            max_end = e_utc
        e_utc_excl = e_utc + timedelta(milliseconds=1)
        lo_s = int(s_utc.replace(microsecond=0).timestamp())
        hi_s = int(e_utc_excl.replace(microsecond=0).timestamp()) + (1 if e_utc_excl.microsecond else 0)
        if hi_s > lo_s:
            intervals.append((lo_s, hi_s))
        ja4_val = str(row.get("ja4") or "")
        if is_v2 and pk_ip_val == "":
            has_null_ip = True
        elif pk_ip_val not in seen_ips:
            seen_ips.add(pk_ip_val)
            unique_ips.append(pk_ip_val)
        pk_idxs.append(idx)
        pk_ips.append(pk_ip_val)
        pk_ja4s.append(ja4_val)
        pk_starts.append(_date_value(s_dt))
        pk_ends.append(_date_value(e_dt))
    if not pk_idxs or (not unique_ips and not has_null_ip):
        return
    if min_start is not None:
        enrich_params["start_time"] = min_start
        enrich_params["scan_start"] = min_start.replace(microsecond=0)
    if max_end is not None:
        enrich_params["end_time"] = max_end + timedelta(milliseconds=1)
    enrich_params["en_idxs"] = json_compat.dumps(pk_idxs).decode("utf-8")
    enrich_params["en_ips"] = json_compat.dumps(pk_ips).decode("utf-8")
    enrich_params["en_ja4s"] = json_compat.dumps(pk_ja4s).decode("utf-8")
    enrich_params["en_starts"] = json_compat.dumps(pk_starts).decode("utf-8")
    enrich_params["en_ends"] = json_compat.dumps(pk_ends).decode("utf-8")
    if is_v2:
        # Match raw Nullable(IPv6) literals so ClickHouse evaluates idx_client_ip bloom filter.
        uip_v6_literals = ", ".join(f"toIPv6('{v6}')" for v6 in unique_ips)
        if unique_ips and has_null_ip:
            uip_in = f"(isNull(client_ip) OR client_ip IN ({uip_v6_literals}))"
        elif has_null_ip:
            uip_in = "isNull(client_ip)"
        elif len(unique_ips) == 1:
            uip_in = f"client_ip = toIPv6('{unique_ips[0]}')"
        else:
            uip_in = f"client_ip IN ({uip_v6_literals})"
        if has_null_ip:
            pk_ip_select = "toIPv6OrNull(t.2) AS pk_ip,"
            pk_join_on = (
                "ifNull(client_ip, toIPv6('::')) = ifNull(pk.pk_ip, toIPv6('::')) "
                "AND isNull(client_ip) = isNull(pk.pk_ip) AND custom_fields['ja4'] = pk.pk_ja4"
            )
        else:
            pk_ip_select = "toIPv6(t.2) AS pk_ip,"
            pk_join_on = "client_ip = pk.pk_ip AND custom_fields['ja4'] = pk.pk_ja4"
    else:
        enrich_params["en_uips"] = json_compat.dumps(unique_ips).decode("utf-8")
        uip_in = "client_ip IN JSONExtract({en_uips:String}, 'Array(String)')"
        pk_ip_select = "t.2 AS pk_ip,"
        pk_join_on = "client_ip = pk.pk_ip AND custom_fields['ja4'] = pk.pk_ja4"
    merged_windows = _merged_enrich_time_windows(intervals)
    time_windows_sql = ""
    if merged_windows:
        full_span = merged_windows[-1][1] - merged_windows[0][0]
        covered_span = sum(hi - lo for lo, hi in merged_windows)
        if len(merged_windows) >= 2 and full_span > 0 and covered_span * 4 < full_span * 3:
            time_windows_sql = f" AND {pk_range_or_expr(merged_windows)}"
        elif orig_scan_start is not None and orig_end_time is not None:
            orig_lo_s = int(ensure_utc(orig_scan_start).replace(microsecond=0).timestamp())
            orig_end_utc = ensure_utc(orig_end_time)
            orig_hi_s = int(orig_end_utc.replace(microsecond=0).timestamp()) + (1 if orig_end_utc.microsecond else 0)
            if merged_windows[0][0] > orig_lo_s or merged_windows[-1][1] < orig_hi_s:
                time_windows_sql = f" AND {pk_range_or_expr([(merged_windows[0][0], merged_windows[-1][1])])}"
    is_real_ch = is_real_clickhouse_client(service.client)
    use_prewhere = is_real_ch and not has_non_publication_subquery(where)
    enrich_filter_sql = (
        f"PREWHERE {where} AND {uip_in}{time_windows_sql} WHERE {req_ts_sql} >= pk.pk_start AND {req_ts_sql} <= pk.pk_end "
        if use_prewhere
        else f"WHERE {where} AND {uip_in}{time_windows_sql} AND {req_ts_sql} >= pk.pk_start AND {req_ts_sql} <= pk.pk_end "
    )
    rtt_expr = "toFloat64(`_cf_tcp_rtt`)" if is_v2 else "toFloat64OrNull(custom_fields['tcp_rtt'])"
    asn_expr = "toInt32(`_cf_asn`)" if is_v2 else "toInt32OrNull(custom_fields['asn'])"
    status_expr = "ifNull(toInt32(`_cf_status`), 0)" if is_v2 else "toInt32OrZero(custom_fields['status'])"
    bytes_expr = (
        "toFloat64(greatest(ifNull(toInt64(`_cf_resp_bytes`), 0), 0))"
        if is_v2
        else "toFloat64(greatest(toInt64OrZero(custom_fields['resp_bytes']), 0))"
    )
    enrich_w = _request_weight_expr(target)
    edge_expr = f"lower({_V2_EDGE_STR_SQL})" if is_v2 else "lower(custom_fields['edge'])"
    rtt_src_col = f"        {rtt_expr} AS en_tcp_rtt, " if include_rtt else ""
    rtt_select_expr = (
        f"    {'quantileTDigest(0.5)(en_tcp_rtt)' if is_real_ch else 'median(en_tcp_rtt)'} / 1000.0 AS en_median_rtt_ms, "
        if include_rtt
        else ""
    )
    cmcd_src_col = ",         cmcd['sid'] AS en_cmcd_sid " if include_cmcd else " "
    cmcd_select_expr = (
        "    toUInt64(round(sumIf(en_w, en_cmcd_sid != ''))) AS en_streaming_reqs "
        if include_cmcd
        else "    toUInt64(0) AS en_streaming_reqs "
    )
    enrich_sql = (
        "/* sessions:enrich */ "
        "WITH page_keys AS ("
        "    SELECT"
        "        t.1 AS pk_idx,"
        f"        {pk_ip_select}"
        "        t.3 AS pk_ja4,"
        "        toDateTime64(t.4, 3, 'UTC') AS pk_start,"
        "        toDateTime64(t.5, 3, 'UTC') AS pk_end "
        "    FROM ("
        "        SELECT arrayJoin(arrayZip("
        "            JSONExtract({en_idxs:String}, 'Array(UInt32)'),"
        "            JSONExtract({en_ips:String}, 'Array(String)'),"
        "            JSONExtract({en_ja4s:String}, 'Array(String)'),"
        "            JSONExtract({en_starts:String}, 'Array(String)'),"
        "            JSONExtract({en_ends:String}, 'Array(String)')"
        "        )) AS t"
        "    )"
        "), "
        "en_rows AS ("
        "    SELECT "
        "        pk.pk_idx AS row_idx, "
        f"        {req_ts_sql} AS en_ts, "
        f"        {asn_expr} AS en_asn_val, "
        "        country, "
        "        url, "
        "        custom_fields['ua'] AS en_ua_val, "
        f"{rtt_src_col}"
        "        custom_fields['edge_sid'] AS en_edge_sid_val, "
        f"        {status_expr} AS en_status, "
        f"        {bytes_expr} AS en_bytes, "
        f"        {edge_expr} AS en_edge, "
        f"        {enrich_w} AS en_w{cmcd_src_col}"
        f"    FROM {target} "
        "    INNER JOIN page_keys AS pk "
        f"        ON {pk_join_on} "
        f"    {enrich_filter_sql}"
        ") "
        "SELECT "
        "    row_idx, "
        "    count() AS en_req_count, "
        "    min(en_ts) AS en_session_start, "
        "    max(en_ts) AS en_session_end, "
        "    min(en_asn_val) AS en_asn, "
        "    min(country) AS en_country, "
        "    uniq(url) AS en_unique_urls, "
        "    min(en_ua_val) AS en_ua, "
        f"{rtt_select_expr}"
        "    max(en_edge_sid_val) AS en_edge_sid, "
        "    toUInt64(round(sumIf(en_w, en_status >= 400 AND en_status < 500))) AS en_reqs_4xx, "
        "    toUInt64(round(sumIf(en_w, en_status >= 500))) AS en_reqs_5xx, "
        "    countIf(en_status > 0) AS en_status_known, "
        "    toUInt64(round(sum(en_bytes * en_w))) AS en_total_bytes, "
        "    toUInt64(round(sumIf(en_w, en_edge IN ('1', 'true')))) AS en_edge_count, "
        "    toUInt64(round(sumIf(en_w, en_edge IN ('0', 'false')))) AS en_shield_count, "
        f"{cmcd_select_expr}"
        "FROM en_rows "
        "GROUP BY row_idx"
    )
    enriched_rows = service.client.execute(enrich_sql, enrich_params)
    for en_row in enriched_rows:
        idx = int(en_row["row_idx"])
        if 0 <= idx < len(rows):
            rows[idx]["asn"] = en_row.get("en_asn", en_row.get("asn"))
            rows[idx]["country"] = en_row.get("en_country", en_row.get("country")) or ""
            rows[idx]["unique_urls"] = int(en_row.get("en_unique_urls", en_row.get("unique_urls")) or 0)
            rows[idx]["ua"] = en_row.get("en_ua", en_row.get("ua")) or ""
            rows[idx]["median_rtt_ms"] = en_row.get("en_median_rtt_ms", en_row.get("median_rtt_ms"))
            rows[idx]["edge_sid"] = en_row.get("en_edge_sid", en_row.get("edge_sid")) or ""
            if "en_reqs_4xx" in en_row:
                r_cnt = int(rows[idx].get("req_count") or 0)
                raw_cnt = int(en_row["en_req_count"]) if en_row.get("en_req_count") is not None else r_cnt
                r_4xx = int(en_row.get("en_reqs_4xx") or 0)
                r_stream = int(en_row.get("en_streaming_reqs") or 0)
                min_reqs = int(params.get("min_reqs_flag", _DEFAULT_MIN_REQS_FLAG))
                min_4xx_pct = float(params.get("min_4xx_pct_flag", _DEFAULT_MIN_4XX_PCT_FLAG))
                status_known = int(en_row.get("en_status_known") or 0)
                complete = status_known == raw_cnt
                rows[idx]["reqs_4xx"] = r_4xx if complete else None
                rows[idx]["reqs_5xx"] = int(en_row.get("en_reqs_5xx") or 0) if complete else None
                rows[idx]["total_bytes"] = int(en_row.get("en_total_bytes") or 0)
                rows[idx]["edge_count"] = int(en_row.get("en_edge_count") or 0)
                rows[idx]["shield_count"] = int(en_row.get("en_shield_count") or 0)
                rows[idx]["streaming_reqs"] = r_stream
                proven = (r_cnt >= min_reqs) or (r_cnt > 0 and (r_4xx * 100.0 / r_cnt) >= min_4xx_pct)
                rows[idx]["flagged"] = True if proven else False if complete else None
                rows[idx]["is_streaming"] = bool(r_stream > 0)


@dataclass(frozen=True)
class _SessionSlot:
    start_dt: datetime
    end_dt: datetime
    kind: str  # "settled" | "empty" | "live" | "raw"
    generation: int = 0


def _build_session_slots(
    start_dt: datetime,
    end_dt: datetime,
    int_start: datetime,
    int_end: datetime,
    gap_buckets: tuple[datetime, ...],
    settled_pairs: tuple[tuple[int, int], ...],
    unsettled_spans: tuple[tuple[int, int], ...],
) -> tuple[_SessionSlot, ...]:
    start_utc = ensure_utc(start_dt)
    end_utc = ensure_utc(end_dt)
    gap_set = {int(dt.timestamp()) for dt in gap_buckets}
    settled_map = dict(settled_pairs)
    live_set = {b for lo, hi in unsettled_spans for b in range(lo, hi, _GAP_BUCKET_SECONDS) if b not in gap_set}
    slots: list[_SessionSlot] = []
    if start_utc < int_start:
        slots.append(_SessionSlot(start_utc, int_start, "raw"))
    for b in range(int(int_start.timestamp()), int(int_end.timestamp()), _GAP_BUCKET_SECONDS):
        slot_start = datetime.fromtimestamp(b, tz=UTC)
        slot_end = slot_start + timedelta(seconds=_GAP_BUCKET_SECONDS)
        if b in gap_set:
            slots.append(_SessionSlot(slot_start, slot_end, "raw"))
        elif b in settled_map:
            slots.append(_SessionSlot(slot_start, slot_end, "settled", generation=settled_map[b]))
        elif b in live_set:
            slots.append(_SessionSlot(slot_start, slot_end, "live"))
        else:
            slots.append(_SessionSlot(slot_start, slot_end, "empty"))
    if int_end < end_utc:
        slots.append(_SessionSlot(int_end, end_utc, "raw"))
    return tuple(slots)


def _count_missing_settled_rows(
    slots: tuple[_SessionSlot, ...],
    joins_map: dict[tuple[int, int, int], SettledSessionBucketJoin],
) -> tuple[int, int]:
    rows_known = {(b, g) for (b, g, _pg) in joins_map}
    settled_count = 0
    missing_count = 0
    for slot in slots:
        if slot.kind != "settled":
            continue
        settled_count += 1
        if (int(slot.start_dt.timestamp()), slot.generation) not in rows_known:
            missing_count += 1
    return settled_count, missing_count


def _row_ts_ms(val: Any) -> int:
    dt = _as_dt(val)
    if dt is None:
        return 0
    utc = ensure_utc(dt)
    return int(utc.replace(microsecond=0).timestamp()) * 1000 + (utc.microsecond // 1000)


def _row_start_sec(row: dict[str, Any]) -> int:
    return _row_ts_ms(row.get("session_start")) // 1000


def _row_ip_to_key_pair(ip_str: str) -> tuple[int, str] | None:
    if ip_str == "":
        return (0, "::")
    ip_v6 = _v2_ip_to_ch_ipv6(ip_str)
    if ip_v6 is None:
        return None
    return (1, ip_v6)


def _escape_sql_str(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _slot_keyed_sql_and_params(
    service: HighScaleService,
    slot: _SessionSlot,
    *,
    prefix: str,
    table: str,
    req_ts_sql: str,
    is_real_ch: bool,
    include_reqs: bool = False,
    keys: list[tuple[int, str, str]] | None = None,
) -> tuple[str, dict[str, Any]]:
    params: dict[str, Any] = {}
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    req_col_settled = ", if(w_b_reqs > 0, w_b_reqs, toFloat64(b_reqs)) AS b_reqs" if include_reqs else ""
    req_col_live = ", sum(batch_w_reqs) AS b_reqs" if include_reqs else ""
    if slot.kind == "settled":
        params[f"{prefix}_b"] = slot.start_dt
        params[f"{prefix}_g"] = slot.generation
        key_pred = ""
        if keys is not None:
            tup_sql = ", ".join(
                f"(toUInt8({h}), toIPv6({_escape_sql_str(ip)}), {_escape_sql_str(j)})" for h, ip, j in keys
            )
            key_pred = f" AND (has_ip, client_ip, ja4) IN ({tup_sql})"
        sql = (
            "SELECT toUInt8(1) AS ok, has_ip, client_ip, ja4, b_min_ms, b_max_ms"
            f"{req_col_settled} "
            f"FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
            "WHERE service_id={service_id:String} "
            f"AND gap_bucket=toDateTime({{{prefix}_b:DateTime64(3, 'UTC')}}) "
            f"AND generation={{{prefix}_g:UInt64}}{key_pred}"
        )
        return sql, params
    if slot.kind == "live":
        sess_fence = visible_rollup_publication_fence_sql("session_gap_buckets")
        params[f"{prefix}_b"] = slot.start_dt
        key_pred = ""
        if keys is not None:
            tup_sql = ", ".join(
                f"(toUInt8({h}), toIPv6({_escape_sql_str(ip)}), {_escape_sql_str(j)})" for h, ip, j in keys
            )
            key_pred = f" AND (has_ip, client_ip, ja4) IN ({tup_sql})"
        if include_reqs:
            sql = (
                "SELECT toUInt8(1) AS ok, has_ip, client_ip, ja4, "
                f"toInt64(min(b_min_ms)) AS b_min_ms, toInt64(max(b_max_ms)) AS b_max_ms{req_col_live} "
                "FROM ("
                "SELECT has_ip, client_ip, ja4, batch_id, "
                "min(b_min_ms) AS b_min_ms, max(b_max_ms) AS b_max_ms, "
                "if(sum(w_b_reqs) > 0, sum(w_b_reqs), toFloat64(sum(b_reqs))) AS batch_w_reqs "
                f"FROM {SESSION_GAP_BUCKETS_TABLE} "
                "WHERE service_id={service_id:String} "
                f"AND gap_bucket=toDateTime({{{prefix}_b:DateTime64(3, 'UTC')}}) "
                f"AND publication_state='visible' AND {sess_fence}{key_pred} "
                "GROUP BY has_ip, client_ip, ja4, batch_id"
                ") GROUP BY has_ip, client_ip, ja4"
            )
        else:
            sql = (
                "SELECT toUInt8(1) AS ok, has_ip, client_ip, ja4, "
                "toInt64(min(b_min_ms)) AS b_min_ms, toInt64(max(b_max_ms)) AS b_max_ms "
                f"FROM {SESSION_GAP_BUCKETS_TABLE} "
                "WHERE service_id={service_id:String} "
                f"AND gap_bucket=toDateTime({{{prefix}_b:DateTime64(3, 'UTC')}}) "
                f"AND publication_state='visible' AND {sess_fence}{key_pred} "
                "GROUP BY has_ip, client_ip, ja4"
            )
        return sql, params
    params[f"{prefix}_scan"] = slot.start_dt.replace(microsecond=0)
    params[f"{prefix}_start"] = slot.start_dt
    params[f"{prefix}_end"] = slot.end_dt
    if slot.end_dt.microsecond:
        params[f"{prefix}_end_floor"] = slot.end_dt.replace(microsecond=0)
    has_subsec = bool(slot.start_dt.microsecond or slot.end_dt.microsecond)
    ts_expr = "event_timestamp" if (is_real_ch and not has_subsec) else req_ts_sql
    clauses = [
        *visible_fact_clauses("request", client=service.client, service_id=service.service_id, table=table),
        f"event_timestamp >= {{{prefix}_scan:DateTime64(3)}}",
        f"event_timestamp < {{{prefix}_end:DateTime64(3)}}",
        *_precise_time_bounds(
            req_ts_sql,
            slot.start_dt,
            slot.end_dt,
            start=f"{prefix}_start",
            end=f"{prefix}_end",
            end_floor=f"{prefix}_end_floor",
        ),
    ]
    if keys is not None:
        ja4_lits = ", ".join(_escape_sql_str(j) for j in sorted({j for _h, _ip, j in keys}))
        if is_v2:
            want_null = any(h == 0 for h, _ip, _j in keys)
            non_null_ips = sorted({ip for h, ip, _j in keys if h == 1})
            ip_parts: list[str] = []
            if want_null:
                ip_parts.append("isNull(client_ip)")
            if non_null_ips:
                ip_lits = ", ".join(f"toIPv6({_escape_sql_str(ip)})" for ip in non_null_ips)
                ip_parts.append(f"client_ip IN ({ip_lits})")
            if ip_parts:
                clauses.append("(" + " OR ".join(ip_parts) + ")")
        clauses.append(f"custom_fields['ja4'] IN ({ja4_lits})")
    where_sql = " AND ".join(clauses)
    eff_where = (
        service.client.rewrite_publication_fence(where_sql, params)
        if is_real_ch and hasattr(service.client, "rewrite_publication_fence")
        else where_sql
    )
    prob_binding, raw_w = _raw_weight_with_sql(table)
    if is_v2:
        with_parts = ["ifNull(client_ip, toIPv6('::')) AS _ip_nn"]
        has_ip_expr = "toUInt8(isNotNull(client_ip))"
        ip_expr = "_ip_nn"
    else:
        with_parts = ["toIPv6OrNull(client_ip) AS _ip_parsed"]
        has_ip_expr = "toUInt8(isNotNull(_ip_parsed))"
        ip_expr = "ifNull(_ip_parsed, toIPv6('::'))"
    if include_reqs:
        with_parts.append(prob_binding)
    req_select = f", sum({raw_w}) AS b_reqs" if include_reqs else ""
    req_outer = ", b_reqs" if include_reqs else ""
    outer_key_filter = ""
    if keys is not None and not is_v2:
        tup_sql = ", ".join(f"(toUInt8({h}), toIPv6({_escape_sql_str(ip)}), {_escape_sql_str(j)})" for h, ip, j in keys)
        outer_key_filter = f" HAVING (has_ip, client_ip_v6, ja4) IN ({tup_sql})"
    sql = (
        f"SELECT ok, has_ip, client_ip_v6 AS client_ip, ja4, b_min_ms, b_max_ms{req_outer} FROM ("
        f"WITH {', '.join(with_parts)} "
        f"SELECT toUInt8(1) AS ok, {has_ip_expr} AS has_ip, {ip_expr} AS client_ip_v6, "
        "custom_fields['ja4'] AS ja4, "
        f"toInt64(min(toUnixTimestamp64Milli({ts_expr}))) AS b_min_ms, "
        f"toInt64(max(toUnixTimestamp64Milli({ts_expr}))) AS b_max_ms{req_select} "
        f"FROM {table} WHERE {eff_where} "
        f"GROUP BY has_ip, client_ip_v6, ja4{outer_key_filter}"
        ")"
    )
    return sql, params


def _partial_edge_info(slots: tuple[_SessionSlot, ...], idx: int) -> tuple[str, int, int] | None:
    """Return ``(side, bucket_epoch_s, bound_ms)`` when ``slots[idx]`` is an untruncated partial raw edge."""
    if len(slots) < 2:
        return None
    slot = slots[idx]
    if slot.kind != "raw":
        return None
    start_utc = ensure_utc(slot.start_dt)
    end_utc = ensure_utc(slot.end_dt)
    if start_utc.microsecond % 1000 != 0 or end_utc.microsecond % 1000 != 0:
        return None
    start_ms = _row_ts_ms(start_utc)
    end_ms = _row_ts_ms(end_utc)
    if end_ms <= start_ms:
        return None
    if idx == 0:
        end_s = int(end_utc.timestamp())
        if end_s % _GAP_BUCKET_SECONDS != 0 or end_utc.microsecond != 0:
            return None
        bucket_s = end_s - _GAP_BUCKET_SECONDS
        if not (bucket_s * 1000 < start_ms < end_s * 1000):
            return None
        if not all(ensure_utc(s.start_dt) >= end_utc for s in slots[1:]):
            return None
        return ("leading", bucket_s, start_ms)
    if idx == len(slots) - 1:
        start_s = int(start_utc.timestamp())
        if start_s % _GAP_BUCKET_SECONDS != 0 or start_utc.microsecond != 0:
            return None
        bucket_s = start_s
        if not (bucket_s * 1000 < end_ms < (bucket_s + _GAP_BUCKET_SECONDS) * 1000):
            return None
        if not all(ensure_utc(s.end_dt) <= start_utc for s in slots[:-1]):
            return None
        return ("trailing", bucket_s, end_ms)
    return None


def _plan_boundary_totals(
    slots: tuple[_SessionSlot, ...],
    joins_map: dict[tuple[int, int, int], SettledSessionBucketJoin],
) -> tuple[int, list[int], list[tuple[int, int]]]:
    rows_by_bucket_gen: dict[tuple[int, int], tuple[int, int]] = {}
    cont_by_edge: dict[tuple[int, int, int], int] = {}
    for (b, cur_gen, prev_gen), jrow in joins_map.items():
        cont_by_edge[(b, cur_gen, prev_gen)] = jrow.prev_continued_sessions
        existing = rows_by_bucket_gen.get((b, cur_gen))
        if existing is None or jrow.built_at >= existing[0]:
            rows_by_bucket_gen[(b, cur_gen)] = (jrow.built_at, jrow.bucket_rows)

    total_delta = 0
    need_rows: list[int] = []
    need_edges: list[tuple[int, int]] = []
    for idx, slot in enumerate(slots):
        if slot.kind == "empty":
            continue
        b = int(slot.start_dt.timestamp())
        row_entry = rows_by_bucket_gen.get((b, slot.generation)) if slot.kind == "settled" else None
        if row_entry is not None:
            total_delta += row_entry[1]
        else:
            need_rows.append(idx)
        if idx > 0:
            prev_slot = slots[idx - 1]
            if prev_slot.kind != "empty" and prev_slot.end_dt == slot.start_dt:
                if (
                    prev_slot.kind == "settled"
                    and slot.kind == "settled"
                    and (b, slot.generation, prev_slot.generation) in cont_by_edge
                ):
                    total_delta -= cont_by_edge[(b, slot.generation, prev_slot.generation)]
                else:
                    need_edges.append((idx - 1, idx))
    return total_delta, need_rows, need_edges


def _compute_boundary_total_sessions(
    service: HighScaleService,
    slots: tuple[_SessionSlot, ...],
    joins_map: dict[tuple[int, int, int], SettledSessionBucketJoin],
    *,
    table: str,
    req_ts_sql: str,
    is_real_ch: bool,
    settled_snapshot: _SettledSnapshot | None = None,
) -> int:
    total_delta, need_rows, need_edges = _plan_boundary_totals(slots, joins_map)
    if not need_rows and not need_edges:
        return max(0, total_delta)

    need_rows_set = set(need_rows)
    need_slot_idxs = sorted(need_rows_set | {idx for pair in need_edges for idx in pair})

    resolved_kinds: dict[int, str] = {idx: slots[idx].kind for idx in need_slot_idxs}
    resolved_gens: dict[int, int] = {idx: slots[idx].generation for idx in need_slot_idxs}
    bucket_epochs: dict[int, int] = {idx: int(slots[idx].start_dt.timestamp()) for idx in need_slot_idxs}
    edge_clip_preds: dict[int, str] = {}
    empty_edge_idxs: set[int] = set()

    edge_infos: list[tuple[int, str, int, int]] = []
    for idx in need_slot_idxs:
        edge_info = _partial_edge_info(slots, idx)
        if edge_info is None:
            continue
        side, bucket_s, bound_ms = edge_info
        edge_infos.append((idx, side, bucket_s, bound_ms))

    edge_markers: dict[int, SettledSessionBucketMarker] = {}
    uncovered_buckets: list[datetime] = []
    snap_s, snap_e, snap_map = settled_snapshot if settled_snapshot is not None else (0, 0, {})
    for _idx, _side, bucket_s, _bound_ms in edge_infos:
        if settled_snapshot is not None and snap_s <= bucket_s < snap_e:
            marker = snap_map.get(bucket_s)
            if marker is not None:
                edge_markers[bucket_s] = marker
        else:
            uncovered_buckets.append(datetime.fromtimestamp(bucket_s, tz=UTC))

    if uncovered_buckets:
        uncovered_dts = sorted(set(uncovered_buckets))
        edge_markers.update(
            read_settled_session_buckets(
                service.client,
                service.service_id,
                uncovered_dts[0],
                uncovered_dts[-1] + timedelta(seconds=_GAP_BUCKET_SECONDS),
                buckets=uncovered_dts,
            )
        )

    unsettled_edges: list[tuple[int, str, int, int]] = []
    for idx, side, bucket_s, bound_ms in edge_infos:
        marker = edge_markers.get(bucket_s)
        if marker is not None and marker.generation > 0:
            if marker.source_rows == 0 and marker.source_requests == 0:
                empty_edge_idxs.add(idx)
                continue
            resolved_kinds[idx] = "settled"
            resolved_gens[idx] = marker.generation
            bucket_epochs[idx] = bucket_s
            edge_clip_preds[idx] = (
                f"b_max_ms >= toInt64({bound_ms})" if side == "leading" else f"b_min_ms < toInt64({bound_ms})"
            )
            continue
        unsettled_edges.append((idx, side, bucket_s, bound_ms))

    if unsettled_edges:
        live_edge_cov = _fetch_live_session_edge_coverage(
            service, [datetime.fromtimestamp(bucket_s, tz=UTC) for _idx, _side, bucket_s, _bound_ms in unsettled_edges]
        )
        for idx, side, bucket_s, bound_ms in unsettled_edges:
            if live_edge_cov.get(bucket_s):
                resolved_kinds[idx] = "live"
                bucket_epochs[idx] = bucket_s
                edge_clip_preds[idx] = (
                    f"b_max_ms >= toInt64({bound_ms})" if side == "leading" else f"b_min_ms < toInt64({bound_ms})"
                )

    if empty_edge_idxs:
        need_rows_set -= empty_edge_idxs
        need_edges = [(p, c) for p, c in need_edges if p not in empty_edge_idxs and c not in empty_edge_idxs]
        if not need_rows_set and not need_edges:
            return max(0, total_delta)

    sess_fence = visible_rollup_publication_fence_sql("session_gap_buckets")
    supports_settings = "settings" in inspect.signature(service.client.execute).parameters
    in_order_settings = {"optimize_aggregation_in_order": "1"} if supports_settings else None

    def _live_having_cond(clip: str) -> str:
        if clip.startswith("b_max_ms "):
            return f"max(b_max_ms){clip[len('b_max_ms') :]}"
        if clip.startswith("b_min_ms "):
            return f"min(b_min_ms){clip[len('b_min_ms') :]}"
        return clip

    def _neighbor_bound_clip(idx: int, live_epoch: int, *, side: str) -> str | None:
        if resolved_kinds[idx] not in ("settled", "live"):
            return None
        if side == "prev" and bucket_epochs[idx] == live_epoch - _GAP_BUCKET_SECONDS:
            return f"b_max_ms >= toInt64({(live_epoch - _GAP_BUCKET_SECONDS) * 1000})"
        if side == "next" and bucket_epochs[idx] == live_epoch + _GAP_BUCKET_SECONDS:
            return f"b_min_ms < toInt64({(live_epoch + 2 * _GAP_BUCKET_SECONDS) * 1000})"
        return None

    def _slot_side_sql_and_params(
        idx: int,
        *,
        prefix: str,
        bound_col: str | None,
        include_ok: bool,
        extra_clip: str | None = None,
    ) -> tuple[str, dict[str, Any], bool]:
        kind = resolved_kinds[idx]
        clips = [c for c in (edge_clip_preds.get(idx), extra_clip) if c is not None]
        clip = " AND ".join(clips) if clips else None
        if kind == "live":
            cols = [*(["toUInt8(1) AS ok"] if include_ok else []), "has_ip", "client_ip", "ja4"]
            if bound_col == "both":
                cols.append("toInt64(min(b_min_ms)) AS b_min_ms")
                cols.append("toInt64(max(b_max_ms)) AS b_max_ms")
            elif bound_col == "b_max_ms":
                cols.append("toInt64(max(b_max_ms)) AS b_max_ms")
            elif bound_col == "b_min_ms":
                cols.append("toInt64(min(b_min_ms)) AS b_min_ms")
            inner_sql = (
                f"SELECT {', '.join(cols)} "
                f"FROM {SESSION_GAP_BUCKETS_TABLE} "
                f"WHERE service_id={{service_id:String}} "
                f"AND gap_bucket = toDateTime({bucket_epochs[idx]}, 'UTC') "
                f"AND publication_state='visible' AND {sess_fence} "
                "GROUP BY gap_bucket, has_ip, client_ip, ja4"
            )
            if clip is not None:
                # Filter outside GROUP BY because aliasing b_max_ms/b_min_ms makes ClickHouse reject HAVING max(b_max_ms).
                return f"SELECT * FROM ({inner_sql}) WHERE {clip}", {}, True
            return inner_sql, {}, True
        if kind == "settled":
            cols = [*(["toUInt8(1) AS ok"] if include_ok else []), "has_ip", "client_ip", "toString(ja4) AS ja4"]
            if bound_col is not None:
                cols.append(f"toInt64({bound_col}) AS {bound_col}")
            clip_sql = f" AND {clip}" if clip is not None else ""
            return (
                f"SELECT {', '.join(cols)} "
                f"FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
                f"WHERE service_id={{service_id:String}} "
                f"AND gap_bucket = toDateTime({bucket_epochs[idx]}, 'UTC') "
                f"AND generation = toUInt64({resolved_gens[idx]}){clip_sql}",
                {},
                False,
            )
        r_sql, r_params = _slot_keyed_sql_and_params(
            service,
            slots[idx],
            prefix=prefix,
            table=table,
            req_ts_sql=req_ts_sql,
            is_real_ch=is_real_ch,
            include_reqs=False,
        )
        cols = [*(["ok"] if include_ok else []), "has_ip", "client_ip", "ja4"]
        if bound_col is not None:
            cols.append(f"toInt64({bound_col}) AS {bound_col}")
        return f"SELECT {', '.join(cols)} FROM ({r_sql})", r_params, False

    def _run_delta(sql: str, params: dict[str, Any], *, uses_live: bool) -> int:
        rows = (
            service.client.execute(sql, params, settings=in_order_settings)
            if uses_live and in_order_settings is not None
            else service.client.execute(sql, params)
        )
        return sum(int(row.get("delta") or 0) for row in rows)

    # Consume overlapping row counts inside edge queries and batch same-shape edges with UNION ALL
    # so each branch scopes its own per-bucket GROUP BY / JOIN without a global WINDOW sort.
    # Fuse contiguous edge runs that share any live slot so each live session_gap_buckets partition
    # is scanned once instead of once per incident edge.
    def _split_live_runs(edges: list[tuple[int, int]]) -> list[list[tuple[int, int]]]:
        runs: list[list[tuple[int, int]]] = []
        cur: list[tuple[int, int]] = []
        for p_idx, c_idx in edges:
            if cur and cur[-1][1] == p_idx and resolved_kinds[p_idx] == "live":
                cur.append((p_idx, c_idx))
            else:
                if cur:
                    runs.append(cur)
                cur = [(p_idx, c_idx)]
        if cur:
            runs.append(cur)
        return runs

    def _chunk_fused_run(run: list[tuple[int, int]]) -> list[list[tuple[int, int]]]:
        chunks: list[list[tuple[int, int]]] = []
        cur: list[tuple[int, int]] = []
        cur_live: set[int] = set()
        for p_idx, c_idx in run:
            next_live = cur_live | {i for i in (p_idx, c_idx) if resolved_kinds[i] == "live"}
            if cur and len(next_live) > _BOUNDARY_FUSED_MAX_LIVE_SLOTS:
                chunks.append(cur)
                cur = [(p_idx, c_idx)]
                cur_live = {i for i in (p_idx, c_idx) if resolved_kinds[i] == "live"}
            else:
                cur.append((p_idx, c_idx))
                cur_live = next_live
        if cur:
            chunks.append(cur)
        return chunks

    pending_rows = set(need_rows_set)
    gap_ok = f"intDiv(cur.b_min_ms, 1000) - intDiv(prev.b_max_ms, 1000) <= {_GAP_BUCKET_SECONDS}"
    join_on = "ON prev.has_ip = cur.has_ip AND prev.client_ip = cur.client_ip AND prev.ja4 = cur.ja4"
    remaining_edges: list[tuple[int, int]] = []
    triple_groups: list[list[tuple[int, int, int, int]]] = []
    triple_group_epochs: list[set[int]] = []
    fused_idx = 0
    for run in _split_live_runs(need_edges):
        for chunk in _chunk_fused_run(run):
            chunk_slots = [chunk[0][0], *(c_idx for _p_idx, c_idx in chunk)]
            live_slots = [i for i in chunk_slots if resolved_kinds[i] == "live"]
            live_epochs_unique = len({bucket_epochs[i] for i in live_slots}) == len(live_slots)
            has_shared_live = len(chunk) >= 2 and live_slots and live_epochs_unique
            if not has_shared_live:
                remaining_edges.extend(chunk)
                continue

            if (
                len(chunk) == 2
                and len(live_slots) == 1
                and live_slots[0] == chunk_slots[1]
                and live_slots[0] not in edge_clip_preds
            ):
                p_idx, l_idx, c_idx = chunk_slots
                if p_idx not in pending_rows and c_idx not in pending_rows:
                    l_need = 1 if l_idx in pending_rows else 0
                    pending_rows.discard(l_idx)
                    l_epoch = bucket_epochs[l_idx]
                    placed = False
                    for grp, grp_epochs in zip(triple_groups, triple_group_epochs, strict=True):
                        if l_epoch not in grp_epochs:
                            grp.append((p_idx, l_idx, c_idx, l_need))
                            grp_epochs.add(l_epoch)
                            placed = True
                            break
                    if not placed:
                        triple_groups.append([(p_idx, l_idx, c_idx, l_need)])
                        triple_group_epochs.append({l_epoch})
                    continue

            pos_by_idx = {idx: pos for pos, idx in enumerate(chunk_slots)}
            need_by_idx = {idx: (1 if idx in pending_rows else 0) for idx in chunk_slots}
            for idx in chunk_slots:
                pending_rows.discard(idx)

            if len(live_slots) == 1:
                live_bucket_pred = f"gap_bucket = toDateTime({bucket_epochs[live_slots[0]]}, 'UTC')"
                pos_expr = f"toUInt16({pos_by_idx[live_slots[0]]})"
            else:
                bucket_lits = ", ".join(f"toDateTime({bucket_epochs[i]}, 'UTC')" for i in live_slots)
                live_bucket_pred = f"gap_bucket IN ({bucket_lits})"
                multi_args = ", ".join(
                    f"gap_bucket = toDateTime({bucket_epochs[i]}, 'UTC'), {pos_by_idx[i]}" for i in live_slots[:-1]
                )
                pos_expr = f"toUInt16(multiIf({multi_args}, {pos_by_idx[live_slots[-1]]}))"

            live_needs = {need_by_idx[i] for i in live_slots}
            if live_needs == {1}:
                need_expr = "toUInt8(1)"
            elif live_needs == {0}:
                need_expr = "toUInt8(0)"
            else:
                need_args = ", ".join(
                    f"gap_bucket = toDateTime({bucket_epochs[i]}, 'UTC'), {need_by_idx[i]}" for i in live_slots[:-1]
                )
                need_expr = f"toUInt8(multiIf({need_args}, {need_by_idx[live_slots[-1]]}))"

            live_inner = (
                "SELECT gap_bucket, has_ip, client_ip, ja4, "
                "toInt64(min(b_min_ms)) AS b_min_ms, toInt64(max(b_max_ms)) AS b_max_ms "
                f"FROM {SESSION_GAP_BUCKETS_TABLE} "
                f"WHERE service_id={{service_id:String}} AND {live_bucket_pred} "
                f"AND publication_state='visible' AND {sess_fence} "
                "GROUP BY gap_bucket, has_ip, client_ip, ja4"
            )
            live_clips = [(i, edge_clip_preds[i]) for i in live_slots if i in edge_clip_preds]
            if live_clips:
                clip_sql = " AND ".join(
                    f"(gap_bucket != toDateTime({bucket_epochs[i]}, 'UTC') OR {clip})" if len(live_slots) > 1 else clip
                    for i, clip in live_clips
                )
                live_src = f"SELECT * FROM ({live_inner}) WHERE {clip_sql}"
            else:
                live_src = live_inner

            union_branches = [
                f"SELECT {pos_expr} AS pos, {need_expr} AS need_row, "
                "toUInt8(has_ip) AS has_ip, client_ip, toString(ja4) AS ja4, "
                "intDiv(toInt64(b_min_ms), 1000) AS min_s, intDiv(toInt64(b_max_ms), 1000) AS max_s "
                f"FROM ({live_src})"
            ]
            fused_params: dict[str, Any] = {"service_id": service.service_id}
            last_idx = chunk_slots[-1]
            for ext_idx in (chunk_slots[0], last_idx):
                if resolved_kinds[ext_idx] == "live":
                    continue
                is_left_ext = ext_idx == chunk_slots[0]
                adj_live_idx = chunk_slots[1] if is_left_ext else chunk_slots[-2]
                ext_clip = (
                    _neighbor_bound_clip(ext_idx, bucket_epochs[adj_live_idx], side="prev" if is_left_ext else "next")
                    if resolved_kinds[adj_live_idx] == "live"
                    else None
                )
                ext_sql, ext_params, _ = _slot_side_sql_and_params(
                    ext_idx,
                    prefix=f"bt_f{fused_idx}{'p' if is_left_ext else 'c'}",
                    bound_col="b_max_ms" if is_left_ext else "b_min_ms",
                    include_ok=False,
                    extra_clip=ext_clip,
                )
                fused_params.update(ext_params)
                min_s_expr = "toInt64(0)" if is_left_ext else "intDiv(toInt64(b_min_ms), 1000)"
                max_s_expr = "intDiv(toInt64(b_max_ms), 1000)" if is_left_ext else "toInt64(0)"
                union_branches.append(
                    f"SELECT toUInt16({pos_by_idx[ext_idx]}) AS pos, toUInt8({need_by_idx[ext_idx]}) AS need_row, "
                    "toUInt8(has_ip) AS has_ip, client_ip, toString(ja4) AS ja4, "
                    f"{min_s_expr} AS min_s, {max_s_expr} AS max_s "
                    f"FROM ({ext_sql})"
                )
            fused_idx += 1
            fused_sql = (
                "/* sessions:boundary_totals */ "
                "SELECT toInt64(sum(need_cnt)) - toInt64(sum(cont_cnt)) AS delta FROM ("
                "SELECT has_ip, client_ip, ja4, "
                "sum(need_row) AS need_cnt, "
                "arraySort(x -> x.1, groupArray((pos, min_s, max_s))) AS arr, "
                "toUInt64(arrayCount(i -> (arr[i + 1].1 = arr[i].1 + 1) "
                f"AND (arr[i + 1].2 - arr[i].3 <= {_GAP_BUCKET_SECONDS}), arrayEnumerate(arrayPopBack(arr)))) AS cont_cnt "
                f"FROM ({' UNION ALL '.join(union_branches)}) "
                "GROUP BY has_ip, client_ip, ja4)"
            )
            total_delta += _run_delta(fused_sql, fused_params, uses_live=True)

    def _settled_pair_pred(pairs: list[tuple[int, int]]) -> str:
        if len(pairs) == 1:
            b, g = pairs[0]
            return f"gap_bucket = toDateTime({b}, 'UTC') AND generation = toUInt64({g})"
        lits = ", ".join(f"(toDateTime({b}, 'UTC'), toUInt64({g}))" for b, g in pairs)
        return f"(gap_bucket, generation) IN ({lits})"

    def _settled_clip_sql(pairs: list[tuple[int, int]], clip_map: dict[tuple[int, int], str | None]) -> str:
        clips = [(b, g, clip_map[(b, g)]) for b, g in pairs if clip_map.get((b, g)) is not None]
        if not clips:
            return ""
        if len(pairs) == 1:
            return f" AND {clips[0][2]}"
        return " AND " + " AND ".join(
            f"(gap_bucket != toDateTime({b}, 'UTC') OR generation != toUInt64({g}) OR ({c}))" for b, g, c in clips
        )

    for triples in triple_groups:
        l_epochs = [bucket_epochs[l_idx] for _p, l_idx, _c, _ln in triples]
        needed_epochs = [bucket_epochs[l_idx] for _p, l_idx, _c, ln in triples if ln == 1]
        if len(triples) == 1:
            live_pred = f"gap_bucket = toDateTime({l_epochs[0]}, 'UTC')"
        else:
            bucket_lits = ", ".join(f"toDateTime({ep}, 'UTC')" for ep in l_epochs)
            live_pred = f"gap_bucket IN ({bucket_lits})"
        if len(needed_epochs) == len(triples):
            need_term = "toInt64(count())"
        elif not needed_epochs:
            need_term = "toInt64(0)"
        elif len(needed_epochs) == 1:
            need_term = f"toInt64(countIf(l_epoch = toInt64({needed_epochs[0]})))"
        else:
            needed_lits = ", ".join(f"toInt64({ep})" for ep in needed_epochs)
            need_term = f"toInt64(countIf(l_epoch IN ({needed_lits})))"

        p_settled: dict[tuple[int, int], str | None] = {}
        c_settled: dict[tuple[int, int], str | None] = {}
        s_ep = "toInt64(toUnixTimestamp(gap_bucket))"
        # Single GROUP BY with bitmask presence (1=live, 2=prev, 4=cur) avoids extra aggregate state and LEFT JOIN hash table.
        n_branches: list[str] = [
            f"SELECT {s_ep} AS l_epoch, toUInt8(1) AS mask_bit, has_ip, client_ip, ja4, "
            "toInt64(b_min_ms) AS b_min_ms, toInt64(b_max_ms) AS b_max_ms "
            f"FROM {SESSION_GAP_BUCKETS_TABLE} "
            f"WHERE service_id={{service_id:String}} AND {live_pred} "
            f"AND publication_state='visible' AND {sess_fence}"
        ]
        fused_params = {"service_id": service.service_id}
        for t_idx, (p_idx, l_idx, c_idx, _l_need) in enumerate(triples):
            l_epoch = bucket_epochs[l_idx]
            if (
                resolved_kinds[p_idx] == "settled"
                and bucket_epochs[p_idx] == l_epoch - _GAP_BUCKET_SECONDS
                and (bucket_epochs[p_idx], resolved_gens[p_idx]) not in p_settled
            ):
                p_settled[(bucket_epochs[p_idx], resolved_gens[p_idx])] = edge_clip_preds.get(p_idx)
            else:
                p_sql, p_params, _ = _slot_side_sql_and_params(
                    p_idx,
                    prefix=f"bt_f{fused_idx}_{t_idx}p",
                    bound_col="b_max_ms",
                    include_ok=False,
                    extra_clip=_neighbor_bound_clip(p_idx, l_epoch, side="prev"),
                )
                fused_params.update(p_params)
                n_branches.append(
                    f"SELECT toInt64({l_epoch}) AS l_epoch, toUInt8(2) AS mask_bit, "
                    "has_ip, client_ip, toString(ja4) AS ja4, "
                    f"toInt64(0) AS b_min_ms, toInt64(b_max_ms) AS b_max_ms FROM ({p_sql})"
                )
            if (
                resolved_kinds[c_idx] == "settled"
                and bucket_epochs[c_idx] == l_epoch + _GAP_BUCKET_SECONDS
                and (bucket_epochs[c_idx], resolved_gens[c_idx]) not in c_settled
            ):
                c_settled[(bucket_epochs[c_idx], resolved_gens[c_idx])] = edge_clip_preds.get(c_idx)
            else:
                c_sql, c_params, _ = _slot_side_sql_and_params(
                    c_idx,
                    prefix=f"bt_f{fused_idx}_{t_idx}c",
                    bound_col="b_min_ms",
                    include_ok=False,
                    extra_clip=_neighbor_bound_clip(c_idx, l_epoch, side="next"),
                )
                fused_params.update(c_params)
                n_branches.append(
                    f"SELECT toInt64({l_epoch}) AS l_epoch, toUInt8(4) AS mask_bit, "
                    "has_ip, client_ip, toString(ja4) AS ja4, "
                    f"toInt64(b_min_ms) AS b_min_ms, toInt64(0) AS b_max_ms FROM ({c_sql})"
                )

        shared_pairs = {k for k in p_settled if k in c_settled and p_settled[k] == c_settled[k]}
        p_only_pairs = sorted(k for k in p_settled if k not in shared_pairs)
        c_only_pairs = sorted(k for k in c_settled if k not in shared_pairs)
        both_pairs = sorted(shared_pairs)
        if p_only_pairs:
            if len(p_only_pairs) == 1:
                p_b = p_only_pairs[0][0]
                p_target_sql = f"toInt64({p_b + _GAP_BUCKET_SECONDS})"
                p_bound_sql = f"b_max_ms >= toInt64({p_b * 1000})"
            else:
                p_target_sql = f"{s_ep} + {_GAP_BUCKET_SECONDS}"
                p_bound_sql = f"b_max_ms >= {s_ep} * 1000"
            n_branches.append(
                f"SELECT {p_target_sql} AS l_epoch, toUInt8(2) AS mask_bit, "
                "has_ip, client_ip, toString(ja4) AS ja4, "
                "toInt64(0) AS b_min_ms, toInt64(b_max_ms) AS b_max_ms "
                f"FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
                f"WHERE service_id={{service_id:String}} AND {_settled_pair_pred(p_only_pairs)} "
                f"AND {p_bound_sql}{_settled_clip_sql(p_only_pairs, p_settled)}"
            )
        if c_only_pairs:
            if len(c_only_pairs) == 1:
                c_b = c_only_pairs[0][0]
                c_target_sql = f"toInt64({c_b - _GAP_BUCKET_SECONDS})"
                c_bound_sql = f"b_min_ms < toInt64({(c_b + _GAP_BUCKET_SECONDS) * 1000})"
            else:
                c_target_sql = f"{s_ep} - {_GAP_BUCKET_SECONDS}"
                c_bound_sql = f"b_min_ms < ({s_ep} + {_GAP_BUCKET_SECONDS}) * 1000"
            n_branches.append(
                f"SELECT {c_target_sql} AS l_epoch, toUInt8(4) AS mask_bit, "
                "has_ip, client_ip, toString(ja4) AS ja4, "
                "toInt64(b_min_ms) AS b_min_ms, toInt64(0) AS b_max_ms "
                f"FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
                f"WHERE service_id={{service_id:String}} AND {_settled_pair_pred(c_only_pairs)} "
                f"AND {c_bound_sql}{_settled_clip_sql(c_only_pairs, c_settled)}"
            )
        if both_pairs:
            p_cond = f"b_max_ms >= {s_ep} * 1000"
            c_cond = f"b_min_ms < ({s_ep} + {_GAP_BUCKET_SECONDS}) * 1000"
            n_branches.append(
                "SELECT tgt.1 AS l_epoch, tgt.2 AS mask_bit, has_ip, client_ip, toString(ja4) AS ja4, "
                "if(tgt.2 = 4, toInt64(b_min_ms), toInt64(0)) AS b_min_ms, "
                "if(tgt.2 = 2, toInt64(b_max_ms), toInt64(0)) AS b_max_ms "
                "FROM ("
                f"WITH {s_ep} AS _ep "
                "SELECT _ep, has_ip, client_ip, ja4, b_min_ms, b_max_ms, "
                "arrayJoin(multiIf("
                f"b_max_ms >= _ep * 1000 AND b_min_ms < (_ep + {_GAP_BUCKET_SECONDS}) * 1000, "
                f"[(_ep + {_GAP_BUCKET_SECONDS}, toUInt8(2)), (_ep - {_GAP_BUCKET_SECONDS}, toUInt8(4))], "
                f"b_max_ms >= _ep * 1000, [(_ep + {_GAP_BUCKET_SECONDS}, toUInt8(2))], "
                f"[(_ep - {_GAP_BUCKET_SECONDS}, toUInt8(4))]"
                ")) AS tgt "
                f"FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
                f"WHERE service_id={{service_id:String}} AND {_settled_pair_pred(both_pairs)} "
                f"AND ({p_cond} OR {c_cond}){_settled_clip_sql(both_pairs, p_settled)})"
            )
        fused_idx += 1
        fused_sql = (
            "/* sessions:boundary_totals */ "
            f"SELECT {need_term} "
            f"- toInt64(countIf(bitAnd(mask, 2) != 0 AND intDiv(l_min_ms, 1000) - intDiv(p_max_ms, 1000) <= {_GAP_BUCKET_SECONDS})) "
            f"- toInt64(countIf(bitAnd(mask, 4) != 0 AND intDiv(c_min_ms, 1000) - intDiv(l_max_ms, 1000) <= {_GAP_BUCKET_SECONDS})) AS delta "
            "FROM ("
            "SELECT l_epoch, has_ip, client_ip, ja4, "
            "groupBitOr(mask_bit) AS mask, "
            "minIf(b_min_ms, mask_bit = 1) AS l_min_ms, "
            "maxIf(b_max_ms, mask_bit = 1) AS l_max_ms, "
            "maxIf(b_max_ms, mask_bit = 2) AS p_max_ms, "
            "minIf(b_min_ms, mask_bit = 4) AS c_min_ms "
            f"FROM ({' UNION ALL '.join(n_branches)}) "
            "GROUP BY l_epoch, has_ip, client_ip, ja4 "
            "HAVING bitAnd(mask, 1) != 0)"
        )
        total_delta += _run_delta(fused_sql, fused_params, uses_live=True)

    edge_batches: dict[str, list[tuple[str, dict[str, Any], bool]]] = {
        "full": [],
        "left": [],
        "inner": [],
    }
    for e_idx, (p_idx, c_idx) in enumerate(remaining_edges):
        p_need = p_idx in pending_rows
        c_need = c_idx in pending_rows
        p_clip = (
            _neighbor_bound_clip(p_idx, bucket_epochs[c_idx], side="prev") if resolved_kinds[c_idx] == "live" else None
        )
        c_clip = (
            _neighbor_bound_clip(c_idx, bucket_epochs[p_idx], side="next") if resolved_kinds[p_idx] == "live" else None
        )
        p_sql, p_params, p_live = _slot_side_sql_and_params(
            p_idx,
            prefix=f"bt_e{e_idx}p",
            bound_col="b_max_ms",
            include_ok=c_need,
            extra_clip=p_clip,
        )
        c_sql, c_params, c_live = _slot_side_sql_and_params(
            c_idx,
            prefix=f"bt_e{e_idx}c",
            bound_col="b_min_ms",
            include_ok=p_need,
            extra_clip=c_clip,
        )
        if p_need and c_need:
            pending_rows.discard(p_idx)
            pending_rows.discard(c_idx)
            shape = "full"
            branch_sql = (
                f"SELECT toInt32({e_idx}) AS edge_idx, "
                "toInt64(countIf(ifNull(prev.ok, 0) = 1)) "
                "+ toInt64(countIf(ifNull(cur.ok, 0) = 1)) "
                f"- toInt64(countIf(ifNull(prev.ok, 0) = 1 AND ifNull(cur.ok, 0) = 1 AND ifNull({gap_ok}, 0))) AS delta "
                f"FROM ({p_sql}) AS prev FULL OUTER JOIN ({c_sql}) AS cur {join_on}"
            )
        elif p_need:
            pending_rows.discard(p_idx)
            shape = "left"
            branch_sql = (
                f"SELECT toInt32({e_idx}) AS edge_idx, "
                f"toInt64(count()) - toInt64(countIf(ifNull(cur.ok, 0) = 1 AND ifNull({gap_ok}, 0))) AS delta "
                f"FROM ({p_sql}) AS prev LEFT JOIN ({c_sql}) AS cur {join_on}"
            )
        elif c_need:
            pending_rows.discard(c_idx)
            # Flip RIGHT JOIN to LEFT JOIN so settled->live and live->settled edges share one UNION ALL shape.
            shape = "left"
            branch_sql = (
                f"SELECT toInt32({e_idx}) AS edge_idx, "
                f"toInt64(count()) - toInt64(countIf(ifNull(prev.ok, 0) = 1 AND ifNull({gap_ok}, 0))) AS delta "
                f"FROM ({c_sql}) AS cur LEFT JOIN ({p_sql}) AS prev {join_on}"
            )
        else:
            shape = "inner"
            branch_sql = (
                f"SELECT toInt32({e_idx}) AS edge_idx, "
                "-toInt64(count()) AS delta "
                f"FROM ({p_sql}) AS prev INNER JOIN ({c_sql}) AS cur {join_on} "
                f"WHERE {gap_ok}"
            )
        edge_batches[shape].append((branch_sql, {**p_params, **c_params}, p_live or c_live))

    for shape in ("full", "left", "inner"):
        branches = edge_batches[shape]
        for start_i in range(0, len(branches), _BOUNDARY_EDGE_UNION_BATCH_SIZE):
            batch = branches[start_i : start_i + _BOUNDARY_EDGE_UNION_BATCH_SIZE]
            batch_params: dict[str, Any] = {"service_id": service.service_id}
            for _b_sql, b_params, _b_live in batch:
                batch_params.update(b_params)
            batch_sql = "/* sessions:boundary_totals */ " + " UNION ALL ".join(b_sql for b_sql, _p, _l in batch)
            total_delta += _run_delta(batch_sql, batch_params, uses_live=any(b_live for _s, _p, b_live in batch))

    rem_idxs = sorted(pending_rows)
    live_rem = [idx for idx in rem_idxs if resolved_kinds[idx] == "live"]
    settled_rem = [idx for idx in rem_idxs if resolved_kinds[idx] == "settled"]
    raw_rem = [idx for idx in rem_idxs if resolved_kinds[idx] == "raw"]

    if live_rem:
        if len(live_rem) == 1:
            live_bucket_pred = f"gap_bucket = toDateTime({bucket_epochs[live_rem[0]]}, 'UTC')"
        else:
            bucket_lits = ", ".join(f"toDateTime({bucket_epochs[idx]}, 'UTC')" for idx in live_rem)
            live_bucket_pred = f"gap_bucket IN ({bucket_lits})"
        live_clips = [(idx, _live_having_cond(edge_clip_preds[idx])) for idx in live_rem if idx in edge_clip_preds]
        having_sql = (
            " HAVING "
            + " AND ".join(
                f"(gap_bucket != toDateTime({bucket_epochs[i]}, 'UTC') OR {cond})" if len(live_rem) > 1 else cond
                for i, cond in live_clips
            )
            if live_clips
            else ""
        )
        live_sql = (
            "/* sessions:boundary_totals */ "
            "SELECT toInt64(count()) AS delta FROM ("
            f"SELECT 1 FROM {SESSION_GAP_BUCKETS_TABLE} "
            f"WHERE service_id={{service_id:String}} AND {live_bucket_pred} "
            f"AND publication_state='visible' AND {sess_fence} "
            f"GROUP BY gap_bucket, has_ip, client_ip, ja4{having_sql})"
        )
        total_delta += _run_delta(live_sql, {"service_id": service.service_id}, uses_live=True)

    if settled_rem:
        if len(settled_rem) == 1:
            s_idx = settled_rem[0]
            settled_pred = (
                f"gap_bucket = toDateTime({bucket_epochs[s_idx]}, 'UTC') "
                f"AND generation = toUInt64({resolved_gens[s_idx]})"
            )
        else:
            pair_lits = ", ".join(
                f"(toDateTime({bucket_epochs[idx]}, 'UTC'), toUInt64({resolved_gens[idx]}))" for idx in settled_rem
            )
            settled_pred = f"(gap_bucket, generation) IN ({pair_lits})"
        settled_clips = [(idx, edge_clip_preds[idx]) for idx in settled_rem if idx in edge_clip_preds]
        settled_clip_sql = (
            " AND "
            + " AND ".join(
                f"(gap_bucket != toDateTime({bucket_epochs[i]}, 'UTC') OR {cond})" if len(settled_rem) > 1 else cond
                for i, cond in settled_clips
            )
            if settled_clips
            else ""
        )
        settled_sql = (
            "/* sessions:boundary_totals */ "
            f"SELECT toInt64(count()) AS delta FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
            f"WHERE service_id={{service_id:String}} AND {settled_pred}{settled_clip_sql}"
        )
        total_delta += _run_delta(settled_sql, {"service_id": service.service_id}, uses_live=False)

    for r_idx in raw_rem:
        r_sql, r_params = _slot_keyed_sql_and_params(
            service,
            slots[r_idx],
            prefix=f"bt_r{r_idx}",
            table=table,
            req_ts_sql=req_ts_sql,
            is_real_ch=is_real_ch,
            include_reqs=False,
        )
        total_delta += _run_delta(
            f"/* sessions:boundary_totals */ SELECT toInt64(count()) AS delta FROM ({r_sql})",
            {"service_id": service.service_id, **r_params},
            uses_live=False,
        )

    return max(0, total_delta)


def _sources_for_slots(
    service: HighScaleService,
    tail_slots: tuple[_SessionSlot, ...],
    *,
    table: str,
    req_ts_sql: str,
    is_real_ch: bool,
) -> tuple[_SessionPageSources, dict[str, Any]]:
    settled_pairs = tuple((int(s.start_dt.timestamp()), s.generation) for s in tail_slots if s.kind == "settled")
    live_epochs = [int(s.start_dt.timestamp()) for s in tail_slots if s.kind == "live"]
    unsettled_list: list[tuple[int, int]] = []
    for b in live_epochs:
        if unsettled_list and b == unsettled_list[-1][1]:
            unsettled_list[-1] = (unsettled_list[-1][0], b + _GAP_BUCKET_SECONDS)
        else:
            unsettled_list.append((b, b + _GAP_BUCKET_SECONDS))
    gap_buckets_list: list[datetime] = []
    edges: list[tuple[datetime, datetime]] = []
    for s in tail_slots:
        if s.kind != "raw":
            continue
        is_aligned = (
            int(s.start_dt.timestamp()) % _GAP_BUCKET_SECONDS == 0
            and s.start_dt.microsecond == 0
            and (s.end_dt - s.start_dt).total_seconds() == _GAP_BUCKET_SECONDS
        )
        if is_aligned:
            gap_buckets_list.append(s.start_dt)
        else:
            edges.append((s.start_dt, s.end_dt))
    gap_buckets = tuple(gap_buckets_list)
    gap_spans = tuple((dt, dt + timedelta(seconds=_GAP_BUCKET_SECONDS)) for dt in gap_buckets)
    tail_start = tail_slots[0].start_dt
    tail_end = tail_slots[-1].end_dt
    int_start, int_end, _ = _split_30m_window(tail_start, tail_end)
    return _session_rollup_sources(
        service,
        table=table,
        req_ts_sql=req_ts_sql,
        int_start=int_start,
        int_end=int_end,
        edges=edges,
        is_real_ch=is_real_ch,
        gap_buckets=gap_buckets,
        gap_spans=gap_spans,
        settled_pairs=settled_pairs,
        unsettled_spans=tuple(unsettled_list),
    )


_SUFFIX_EXTEND_KEY_CHUNK_SIZE = 200


def _query_slots_for_keys(
    service: HighScaleService,
    slot_items: list[tuple[int, _SessionSlot]],
    *,
    tag: str,
    prefix: str,
    table: str,
    req_ts_sql: str,
    is_real_ch: bool,
    keys: list[tuple[int, str, str]],
) -> dict[int, dict[tuple[int, str, str], tuple[int, int, float]]]:
    if not slot_items or not keys:
        return {}
    settled_items = [(idx, s) for idx, s in slot_items if s.kind == "settled"]
    live_items = [(idx, s) for idx, s in slot_items if s.kind == "live"]
    raw_items = [(idx, s) for idx, s in slot_items if s.kind == "raw"]
    settled_by_epoch = {int(s.start_dt.timestamp()): idx for idx, s in settled_items}
    live_by_epoch = {int(s.start_dt.timestamp()): idx for idx, s in live_items}
    by_slot_key: dict[int, dict[tuple[int, str, str], tuple[int, int, float]]] = {}
    sess_fence = visible_rollup_publication_fence_sql("session_gap_buckets") if live_items else ""

    chunks = [
        keys[chunk_start : chunk_start + _SUFFIX_EXTEND_KEY_CHUNK_SIZE]
        for chunk_start in range(0, len(keys), _SUFFIX_EXTEND_KEY_CHUNK_SIZE)
    ]

    def _run_chunk(chunk_idx: int, chunk: list[tuple[int, str, str]]) -> list[dict[str, Any]]:
        tup_sql = ", ".join(
            f"(toUInt8({h}), toIPv6({_escape_sql_str(ip)}), {_escape_sql_str(j)})" for h, ip, j in chunk
        )
        branches: list[str] = []
        q_params: dict[str, Any] = {"service_id": service.service_id}
        if settled_items:
            if len(settled_items) == 1:
                _idx, s = settled_items[0]
                settled_pred = (
                    f"gap_bucket = toDateTime({int(s.start_dt.timestamp())}, 'UTC') "
                    f"AND generation = toUInt64({s.generation})"
                )
            else:
                pair_lits = ", ".join(
                    f"(toDateTime({int(s.start_dt.timestamp())}, 'UTC'), toUInt64({s.generation}))"
                    for _idx, s in settled_items
                )
                settled_pred = f"(gap_bucket, generation) IN ({pair_lits})"
            branches.append(
                "SELECT toUInt8(0) AS kind_code, toInt64(toUnixTimestamp(gap_bucket)) AS bucket_key, "
                "has_ip, IPv6NumToString(client_ip) AS ip_v6, toString(ja4) AS ja4, "
                "toInt64(b_min_ms) AS b_min_ms, toInt64(b_max_ms) AS b_max_ms, "
                "if(w_b_reqs > 0, w_b_reqs, toFloat64(b_reqs)) AS b_reqs "
                f"FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
                f"WHERE service_id={{service_id:String}} AND {settled_pred} "
                f"AND (has_ip, client_ip, ja4) IN ({tup_sql})"
            )
        if live_items:
            if len(live_items) == 1:
                _idx, s = live_items[0]
                live_bucket_pred = f"gap_bucket = toDateTime({int(s.start_dt.timestamp())}, 'UTC')"
            else:
                bucket_lits = ", ".join(f"toDateTime({int(s.start_dt.timestamp())}, 'UTC')" for _idx, s in live_items)
                live_bucket_pred = f"gap_bucket IN ({bucket_lits})"
            branches.append(
                "SELECT toUInt8(1) AS kind_code, toInt64(toUnixTimestamp(gap_bucket)) AS bucket_key, "
                "has_ip, IPv6NumToString(client_ip) AS ip_v6, toString(ja4) AS ja4, "
                "toInt64(min(b_min_ms)) AS b_min_ms, toInt64(max(b_max_ms)) AS b_max_ms, "
                "sum(batch_w_reqs) AS b_reqs "
                "FROM ("
                "SELECT gap_bucket, has_ip, client_ip, ja4, batch_id, "
                "min(b_min_ms) AS b_min_ms, max(b_max_ms) AS b_max_ms, "
                "if(sum(w_b_reqs) > 0, sum(w_b_reqs), toFloat64(sum(b_reqs))) AS batch_w_reqs "
                f"FROM {SESSION_GAP_BUCKETS_TABLE} "
                f"WHERE service_id={{service_id:String}} AND {live_bucket_pred} "
                f"AND publication_state='visible' AND {sess_fence} "
                f"AND (has_ip, client_ip, ja4) IN ({tup_sql}) "
                "GROUP BY gap_bucket, has_ip, client_ip, ja4, batch_id"
                ") GROUP BY gap_bucket, has_ip, client_ip, ja4"
            )
        for s_idx, slot in raw_items:
            s_sql, s_params = _slot_keyed_sql_and_params(
                service,
                slot,
                prefix=f"{prefix}_{chunk_idx}_{s_idx}" if len(chunks) > 1 else f"{prefix}_{s_idx}",
                table=table,
                req_ts_sql=req_ts_sql,
                is_real_ch=is_real_ch,
                include_reqs=True,
                keys=chunk,
            )
            q_params.update(s_params)
            branches.append(
                f"SELECT toUInt8(2) AS kind_code, toInt64({s_idx}) AS bucket_key, "
                "has_ip, IPv6NumToString(client_ip) AS ip_v6, toString(ja4) AS ja4, "
                f"toInt64(b_min_ms) AS b_min_ms, toInt64(b_max_ms) AS b_max_ms, toFloat64(b_reqs) AS b_reqs FROM ({s_sql})"
            )
        return service.client.execute(f"/* {tag} */ {' UNION ALL '.join(branches)}", q_params) or []

    if len(chunks) == 1:
        chunk_results = [_run_chunk(0, chunks[0])]
    else:
        with ThreadPoolExecutor(max_workers=min(2, len(chunks)), thread_name_prefix="hs-sessions-extend") as pool:
            futs = [pool.submit(copy_context().run, _run_chunk, idx, chunk) for idx, chunk in enumerate(chunks)]
            chunk_results = [fut.result() for fut in futs]

    for rows in chunk_results:
        for r in rows:
            kind_code = int(r.get("kind_code") or 0)
            bucket_key = int(r.get("bucket_key") or 0)
            if kind_code == 0:
                slot_idx = settled_by_epoch.get(bucket_key)
            elif kind_code == 1:
                slot_idx = live_by_epoch.get(bucket_key)
            else:
                slot_idx = bucket_key
            if slot_idx is None:
                continue
            raw_ip = str(r.get("ip_v6") or "")
            canon_ip = _v2_ip_to_ch_ipv6(raw_ip) or raw_ip
            by_slot_key.setdefault(slot_idx, {})[(int(r.get("has_ip") or 0), canon_ip, str(r.get("ja4") or ""))] = (
                int(r.get("b_min_ms") or 0),
                int(r.get("b_max_ms") or 0),
                float(r.get("b_reqs") or 0.0),
            )
    return by_slot_key


def _populate_page_req_counts(
    service: HighScaleService,
    page_rows: list[dict[str, Any]],
    slots: tuple[_SessionSlot, ...],
    *,
    table: str,
    req_ts_sql: str,
    is_real_ch: bool,
    min_reqs_flag: int,
    min_4xx_pct_flag: float,
) -> bool:
    if not page_rows:
        return True
    row_spans: list[tuple[tuple[int, str, str], int, int]] = []
    keys_set: set[tuple[int, str, str]] = set()
    for row in page_rows:
        pair = _row_ip_to_key_pair(str(row.get("ip") or ""))
        if pair is None:
            return False
        k = (pair[0], pair[1], str(row.get("ja4") or ""))
        ss_ms = _row_ts_ms(row.get("session_start"))
        se_ms = _row_ts_ms(row.get("session_end"))
        row_spans.append((k, ss_ms, se_ms))
        keys_set.add(k)
    slot_items: list[tuple[int, _SessionSlot]] = []
    for s_idx, slot in enumerate(slots):
        if slot.kind == "empty":
            continue
        slot_start_ms = _row_ts_ms(slot.start_dt)
        slot_end_ms = _row_ts_ms(slot.end_dt)
        if any(slot_start_ms <= se_ms and slot_end_ms > ss_ms for _k, ss_ms, se_ms in row_spans):
            slot_items.append((s_idx, slot))
    by_slot = _query_slots_for_keys(
        service,
        slot_items,
        tag="sessions:page_reqs",
        prefix="prq",
        table=table,
        req_ts_sql=req_ts_sql,
        is_real_ch=is_real_ch,
        keys=sorted(keys_set),
    )
    by_key_buckets: dict[tuple[int, str, str], list[tuple[int, int, float]]] = {}
    for s_idx, _slot in slot_items:
        slot_map = by_slot.get(s_idx)
        if not slot_map:
            continue
        for k, hit in slot_map.items():
            by_key_buckets.setdefault(k, []).append(hit)
    for row, (k, ss_ms, se_ms) in zip(page_rows, row_spans, strict=True):
        key_buckets = sorted(by_key_buckets.get(k, []), key=lambda x: x[0])
        req_sum = sum(reqs for b_min, b_max, reqs in key_buckets if b_min >= ss_ms and b_max <= se_ms)
        req_count = int(round(req_sum))
        row["req_count"] = req_count
        row["flagged"] = 1 if (req_count >= min_reqs_flag or min_4xx_pct_flag <= 0) else None
    return True


def _extend_session_end_suspects(
    service: HighScaleService,
    page_rows: list[dict[str, Any]],
    slots: tuple[_SessionSlot, ...],
    cut_idx: int,
    suspect_idxs: list[int],
    *,
    table: str,
    req_ts_sql: str,
    is_real_ch: bool,
    fetch_req_count: bool = True,
) -> bool:
    active: dict[int, tuple[int, str, str, int, int]] = {}
    for idx in suspect_idxs:
        row = page_rows[idx]
        pair = _row_ip_to_key_pair(str(row.get("ip") or ""))
        if pair is None:
            return False
        active[idx] = (
            pair[0],
            pair[1],
            str(row.get("ja4") or ""),
            _row_ts_ms(row.get("session_start")),
            _row_ts_ms(row.get("session_end")),
        )
    lookback_items: list[tuple[int, _SessionSlot]] = []
    for slot_idx in range(cut_idx - 1, -1, -1):
        slot = slots[slot_idx]
        if slot.kind == "empty":
            break
        if len(lookback_items) >= _SUFFIX_MAX_EXTEND_BUCKETS:
            break
        lookback_items.append((slot_idx, slot))
    if not lookback_items:
        return True

    keys = sorted({(h, ip, j) for h, ip, j, _s, _e in active.values()})
    lookback_by_slot = _query_slots_for_keys(
        service,
        lookback_items,
        tag="sessions:suffix_extend",
        prefix="ext",
        table=table,
        req_ts_sql=req_ts_sql,
        is_real_ch=is_real_ch,
        keys=keys,
    )

    extended: dict[int, tuple[int, int]] = {}
    earliest_slot = cut_idx
    for slot_idx, _slot in lookback_items:
        if not active:
            break
        by_key = lookback_by_slot.get(slot_idx, {})
        for idx, (h, ip, j, cur_min_ms, se_ms) in list(active.items()):
            hit = by_key.get((h, ip, j))
            if hit is None or (cur_min_ms // 1000) - (hit[1] // 1000) > _GAP_BUCKET_SECONDS:
                del active[idx]
                continue
            extended[idx] = (slot_idx, hit[0])
            earliest_slot = min(earliest_slot, slot_idx)
            active[idx] = (h, ip, j, hit[0], se_ms)

    if active:
        return False
    if not extended:
        return True

    if not fetch_req_count:
        for idx, (_e_slot, new_ss_ms) in extended.items():
            row = page_rows[idx]
            sec, ms = divmod(new_ss_ms, 1000)
            new_dt = datetime.fromtimestamp(sec, tz=UTC).replace(microsecond=ms * 1000)
            row["session_start"] = (
                f"{new_dt.strftime('%Y-%m-%d %H:%M:%S')}.{ms:03d}"
                if isinstance(row.get("session_start"), str)
                else new_dt
            )
        return True

    ext_keys_set: set[tuple[int, str, str]] = set()
    for idx in extended:
        pair = _row_ip_to_key_pair(str(page_rows[idx].get("ip") or ""))
        if pair is None:
            return False
        ext_keys_set.add((pair[0], pair[1], str(page_rows[idx].get("ja4") or "")))
    ext_keys = sorted(ext_keys_set)

    tail_items = [(s_idx, slots[s_idx]) for s_idx in range(cut_idx, len(slots)) if slots[s_idx].kind != "empty"]
    tail_by_slot = _query_slots_for_keys(
        service,
        tail_items,
        tag="sessions:suffix_extend_reqs",
        prefix="exr",
        table=table,
        req_ts_sql=req_ts_sql,
        is_real_ch=is_real_ch,
        keys=ext_keys,
    )

    by_key_buckets: dict[tuple[int, str, str], list[tuple[int, int, float]]] = {}
    for s_idx in range(earliest_slot, len(slots)):
        slot_map = lookback_by_slot.get(s_idx) if s_idx < cut_idx else tail_by_slot.get(s_idx)
        if not slot_map:
            continue
        for k in ext_keys:
            hit = slot_map.get(k)
            if hit is not None:
                by_key_buckets.setdefault(k, []).append(hit)
    for idx, (_e_slot, new_ss_ms) in extended.items():
        row = page_rows[idx]
        pair = _row_ip_to_key_pair(str(row.get("ip") or ""))
        if pair is None:
            return False
        se_ms = _row_ts_ms(row.get("session_end"))
        key_buckets = by_key_buckets.get((pair[0], pair[1], str(row.get("ja4") or "")), [])
        req_sum = sum(reqs for b_min, b_max, reqs in key_buckets if b_min >= new_ss_ms and b_max <= se_ms)
        sec, ms = divmod(new_ss_ms, 1000)
        new_dt = datetime.fromtimestamp(sec, tz=UTC).replace(microsecond=ms * 1000)
        row["session_start"] = (
            f"{new_dt.strftime('%Y-%m-%d %H:%M:%S')}.{ms:03d}" if isinstance(row.get("session_start"), str) else new_dt
        )
        row["req_count"] = int(round(req_sum))
    return True


def _suffix_initial_cut_idx(slots: tuple[_SessionSlot, ...]) -> int:
    if not any(s.kind != "empty" for s in slots):
        return 0
    initial_buckets = _suffix_initial_buckets(len(slots))
    cut_idx = len(slots)
    included_30m = 0
    while cut_idx > 0:
        cut_idx -= 1
        slot = slots[cut_idx]
        if (
            slot.start_dt.timestamp() % _GAP_BUCKET_SECONDS == 0
            and (slot.end_dt - slot.start_dt).total_seconds() == _GAP_BUCKET_SECONDS
        ):
            included_30m += 1
        if cut_idx > 0 and slots[cut_idx - 1].kind == "empty" and any(s.kind != "empty" for s in slots[cut_idx:]):
            break
        if included_30m >= initial_buckets:
            break
    return cut_idx


def _is_aligned_two_bucket_settled(slots: tuple[_SessionSlot, ...]) -> bool:
    if len(slots) != 2:
        return False
    b0, b1 = slots
    return (
        b0.kind == "settled"
        and b1.kind == "settled"
        and b0.end_dt == b1.start_dt
        and b0.start_dt.microsecond == 0
        and b1.start_dt.microsecond == 0
        and int(b0.start_dt.timestamp()) % _GAP_BUCKET_SECONDS == 0
        and int(b1.start_dt.timestamp()) % _GAP_BUCKET_SECONDS == 0
        and int((b0.end_dt - b0.start_dt).total_seconds()) == _GAP_BUCKET_SECONDS
        and int((b1.end_dt - b1.start_dt).total_seconds()) == _GAP_BUCKET_SECONDS
    )


def _try_two_bucket_settled_suffix_page(
    service: HighScaleService,
    slots: tuple[_SessionSlot, ...],
    *,
    offset: int,
    limit: int,
    sort_by: str,
    settled_w_ready: bool,
    min_reqs_flag: int,
    min_4xx_pct_flag: float,
) -> list[dict[str, Any]] | None:
    need = offset + limit
    if need <= 0 or need > _SUFFIX_MAX_NEEDED or not _is_aligned_two_bucket_settled(slots):
        return None
    b0, b1 = slots
    b0_s = int(b0.start_dt.timestamp())
    b1_s = int(b1.start_dt.timestamp())
    b0_g = b0.generation
    b1_g = b1.generation
    ip_render = _rollup_ip_render_sql("client_ip")
    req_expr = _settled_req_expr(settled_w_ready)

    def _probe_b0(
        keys: list[tuple[int, str, str]], *, include_reqs: bool
    ) -> dict[tuple[int, str, str], tuple[int, int, float, Any]]:
        out: dict[tuple[int, str, str], tuple[int, int, float, Any]] = {}
        extra_col = (
            f", {req_expr} AS b_reqs, fromUnixTimestamp64Milli(b_min_ms, 'UTC') AS b_min_ts" if include_reqs else ""
        )
        for start_i in range(0, len(keys), _SUFFIX_EXTEND_KEY_CHUNK_SIZE):
            chunk = keys[start_i : start_i + _SUFFIX_EXTEND_KEY_CHUNK_SIZE]
            tup_sql = ", ".join(
                f"(toUInt8({h}), toIPv6({_escape_sql_str(ip)}), {_escape_sql_str(j)})" for h, ip, j in chunk
            )
            q = (
                "/* sessions:two_bucket_probe */ "
                "SELECT has_ip, IPv6NumToString(client_ip) AS ip_v6, toString(ja4) AS ja4, "
                f"toInt64(b_min_ms) AS b_min_ms, toInt64(b_max_ms) AS b_max_ms{extra_col} "
                f"FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
                "WHERE service_id={service_id:String} "
                f"AND gap_bucket = toDateTime({b0_s}, 'UTC') "
                f"AND generation = toUInt64({b0_g}) "
                f"AND (has_ip, client_ip, ja4) IN ({tup_sql})"
            )
            for r in service.client.execute(q, {"service_id": service.service_id}) or []:
                raw_ip = str(r.get("ip_v6") or "")
                canon_ip = _v2_ip_to_ch_ipv6(raw_ip) or raw_ip
                key = (int(r.get("has_ip") or 0), canon_ip, str(r.get("ja4") or ""))
                out[key] = (
                    int(r.get("b_min_ms") or 0),
                    int(r.get("b_max_ms") or 0),
                    float(r.get("b_reqs") or 0.0) if include_reqs else 0.0,
                    r.get("b_min_ts") if include_reqs else None,
                )
        return out

    def _shape_row(r: dict[str, Any], *, session_start: Any, session_end: Any, req_float: float) -> dict[str, Any]:
        req_count = int(round(req_float))
        return {
            "ip": str(r.get("ip") or ""),
            "ja4": str(r.get("ja4") or ""),
            "session_start": session_start,
            "session_end": session_end,
            "req_count": req_count,
            "reqs_4xx": None,
            "reqs_5xx": None,
            "total_bytes": 0,
            "edge_count": 0,
            "shield_count": 0,
            "has_rtt_row": 0,
            "has_edge_sid_row": 0,
            "streaming_reqs": 0,
            "sid": 1,
            "flagged": 1 if (req_count >= min_reqs_flag or min_4xx_pct_flag <= 0) else None,
            "is_streaming": False,
            "total_sessions": 0,
            "any_rtt": 0,
            "any_ja4": 0,
            "any_edge": 0,
            "any_edge_sid": 0,
            "any_cmcd": 0,
        }

    if sort_by == "session_end":
        q_b1 = (
            "/* sessions:two_bucket_suffix */ "
            "SELECT has_ip, IPv6NumToString(client_ip) AS ip_v6, "
            f"{ip_render} AS ip, toString(ja4) AS ja4, "
            "toInt64(b_min_ms) AS b_min_ms, toInt64(b_max_ms) AS b_max_ms, "
            "fromUnixTimestamp64Milli(b_min_ms, 'UTC') AS session_start, "
            f"fromUnixTimestamp64Milli(b_max_ms, 'UTC') AS session_end, {req_expr} AS b_reqs "
            f"FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
            "WHERE service_id={service_id:String} "
            f"AND gap_bucket = toDateTime({b1_s}, 'UTC') "
            f"AND generation = toUInt64({b1_g}) "
            "ORDER BY b_max_ms DESC, ip ASC, ja4 ASC "
            "LIMIT {need:UInt32}"
        )
        b1_rows = service.client.execute(q_b1, {"service_id": service.service_id, "need": need}) or []
        if len(b1_rows) < need:
            return None
        slice_rows = [dict(r) for r in b1_rows[offset:need]]
        suspect_keys: list[tuple[int, str, str]] = []
        row_keys: list[tuple[int, str, str]] = []
        for r in slice_rows:
            raw_ip = str(r.get("ip_v6") or "")
            canon_ip = _v2_ip_to_ch_ipv6(raw_ip) or raw_ip
            key = (int(r.get("has_ip") or 0), canon_ip, str(r.get("ja4") or ""))
            row_keys.append(key)
            if int(r.get("b_min_ms") or 0) // 1000 < b1_s + _GAP_BUCKET_SECONDS:
                suspect_keys.append(key)
        b0_map = _probe_b0(sorted(set(suspect_keys)), include_reqs=True) if suspect_keys else {}
        out_rows: list[dict[str, Any]] = []
        for r, key in zip(slice_rows, row_keys, strict=True):
            ss_ms = int(r.get("b_min_ms") or 0)
            session_start = r.get("session_start")
            session_end = r.get("session_end")
            req_f = float(r.get("b_reqs") or 0.0)
            hit = b0_map.get(key)
            if hit is not None and (ss_ms // 1000) - (hit[1] // 1000) <= _GAP_BUCKET_SECONDS:
                session_start = hit[3]
                req_f += hit[2]
            out_rows.append(_shape_row(r, session_start=session_start, session_end=session_end, req_float=req_f))
        return out_rows

    if sort_by == "session_start":
        batch_size = max(need * 2, 100)
        max_batches = 3
        accepted: list[dict[str, Any]] = []
        cur_offset = 0
        for _ in range(max_batches):
            q_b1 = (
                "/* sessions:two_bucket_suffix */ "
                "SELECT has_ip, IPv6NumToString(client_ip) AS ip_v6, "
                f"{ip_render} AS ip, toString(ja4) AS ja4, "
                "toInt64(b_min_ms) AS b_min_ms, toInt64(b_max_ms) AS b_max_ms, "
                "fromUnixTimestamp64Milli(b_min_ms, 'UTC') AS session_start, "
                f"fromUnixTimestamp64Milli(b_max_ms, 'UTC') AS session_end, {req_expr} AS b_reqs "
                f"FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
                "WHERE service_id={service_id:String} "
                f"AND gap_bucket = toDateTime({b1_s}, 'UTC') "
                f"AND generation = toUInt64({b1_g}) "
                "ORDER BY b_min_ms DESC, ip ASC, ja4 ASC "
                "LIMIT {limit:UInt32} OFFSET {offset:UInt32}"
            )
            batch = (
                service.client.execute(
                    q_b1, {"service_id": service.service_id, "limit": batch_size, "offset": cur_offset}
                )
                or []
            )
            if not batch:
                return None
            row_keys = []
            probe_keys: list[tuple[int, str, str]] = []
            for r in batch:
                raw_ip = str(r.get("ip_v6") or "")
                canon_ip = _v2_ip_to_ch_ipv6(raw_ip) or raw_ip
                key = (int(r.get("has_ip") or 0), canon_ip, str(r.get("ja4") or ""))
                row_keys.append(key)
                if int(r.get("b_min_ms") or 0) // 1000 < b1_s + _GAP_BUCKET_SECONDS:
                    probe_keys.append(key)
            b0_map = _probe_b0(sorted(set(probe_keys)), include_reqs=False) if probe_keys else {}
            for r, key in zip(batch, row_keys, strict=True):
                ss_ms = int(r.get("b_min_ms") or 0)
                hit = b0_map.get(key)
                if hit is not None and (ss_ms // 1000) - (hit[1] // 1000) <= _GAP_BUCKET_SECONDS:
                    continue
                accepted.append(
                    _shape_row(
                        r,
                        session_start=r.get("session_start"),
                        session_end=r.get("session_end"),
                        req_float=float(r.get("b_reqs") or 0.0),
                    )
                )
                if len(accepted) >= need:
                    return accepted[offset:need]
            if len(batch) < batch_size:
                return None
            cur_offset += len(batch)
        return None
    return None


def _try_suffix_sessions_page_rows(
    service: HighScaleService,
    slots: tuple[_SessionSlot, ...],
    *,
    table: str,
    req_ts_sql: str,
    is_real_ch: bool,
    params: dict[str, Any],
    offset: int,
    limit: int,
    sort_by: str,
    sort_dir: str,
    end_dt: datetime,
    rollup_outer_select: str,
    use_rollup_ja4: bool,
    ja4_start_dt: datetime | None = None,
    prefetched_ja4: tuple[list[str] | None, bool] | None = None,
    omit_reqs: bool = False,
    used_omit_reqs_out: list[bool] | None = None,
) -> list[dict[str, Any]] | None:
    need = offset + limit
    if need <= 0:
        return None
    non_empty_idxs = [i for i, s in enumerate(slots) if s.kind != "empty"]
    if not non_empty_idxs:
        return []

    cut_idx = _suffix_initial_cut_idx(slots)
    if cut_idx == 0:
        return None

    ja4_window_start = slots[0].start_dt if ja4_start_dt is None else ja4_start_dt
    resolved_ja4 = prefetched_ja4

    while cut_idx > 0:
        tail_slots = slots[cut_idx:]
        tail_start = tail_slots[0].start_dt
        cut_s = int(tail_start.timestamp())
        prev_is_empty = slots[cut_idx - 1].kind == "empty"
        used_omitted = False
        if not any(s.kind != "empty" for s in tail_slots):
            tail_rows: list[dict[str, Any]] = []
        else:
            tail_sources, tail_extra = _sources_for_slots(
                service, tail_slots, table=table, req_ts_sql=req_ts_sql, is_real_ch=is_real_ch
            )
            tail_params = {**params, **tail_extra, "limit": need, "offset": 0}
            can_keyed = is_real_ch and tail_sources.has_rollup
            raw_tail: list[Any] | None = None
            if can_keyed:
                if use_rollup_ja4 and resolved_ja4 is None:
                    resolved_ja4 = _fetch_rollup_ja4_literals(service, ja4_window_start, end_dt)
                raw_tail = _keyed_sessions_page(
                    service,
                    tail_sources,
                    tail_params,
                    base_s=cut_s,
                    end_s=int(end_dt.timestamp()) + 1,
                    end_ceil_s=int(end_dt.timestamp()) + (1 if end_dt.microsecond else 0),
                    sort_by=sort_by,
                    sort_dir=sort_dir,
                    flag_ja4=False,
                    ja4_start_dt=ja4_window_start,
                    ja4_end_dt=end_dt,
                    use_rollup_ja4=use_rollup_ja4,
                    prefetched_ja4=resolved_ja4,
                    include_total_window=False,
                    omit_reqs=omit_reqs,
                )
                if raw_tail is not None and omit_reqs and sort_by != "req_count":
                    used_omitted = True
            if raw_tail is None:
                tail_cte = _build_session_rollup_cte(tail_sources)
                tail_sql = (
                    "/* sessions:page */ "
                    + tail_cte
                    + rollup_outer_select
                    + f"ORDER BY {sort_by} {sort_dir}, ip ASC, ja4 ASC, session_start ASC, session_end ASC "
                    "LIMIT {limit:UInt32} OFFSET {offset:UInt32}"
                )
                raw_tail = service.client.execute(tail_sql, tail_params)
            tail_rows = [dict(r) for r in raw_tail]

        no_earlier_data = all(s.kind == "empty" for s in slots[:cut_idx])
        if sort_by == "session_start":
            complete = no_earlier_data or (
                len(tail_rows) >= need
                and (prev_is_empty or _row_start_sec(tail_rows[need - 1]) >= cut_s + _GAP_BUCKET_SECONDS)
            )
            if complete:
                if used_omit_reqs_out is not None and used_omitted:
                    used_omit_reqs_out.append(True)
                return tail_rows[offset:need]
        else:
            if no_earlier_data or len(tail_rows) >= need:
                page_rows = tail_rows[offset:need]
                if not prev_is_empty and not no_earlier_data and page_rows:
                    suspects = [i for i, r in enumerate(page_rows) if _row_start_sec(r) < cut_s + _GAP_BUCKET_SECONDS]
                    if suspects and not _extend_session_end_suspects(
                        service,
                        page_rows,
                        slots,
                        cut_idx,
                        suspects,
                        table=table,
                        req_ts_sql=req_ts_sql,
                        is_real_ch=is_real_ch,
                        fetch_req_count=not used_omitted,
                    ):
                        return None
                if used_omit_reqs_out is not None and used_omitted:
                    used_omit_reqs_out.append(True)
                return page_rows

        included = len(slots) - cut_idx
        if included >= _SUFFIX_MAX_BUCKETS or included * 2 >= len(slots):
            return None
        next_target = min(_SUFFIX_MAX_BUCKETS, max(included + 2, included * 2))
        step = min(cut_idx, next_target - included)
        if step <= 0 or (included + step) * 2 >= len(slots):
            return None
        cut_idx -= step
        if cut_idx == 0:
            return None
    return None


def _try_suffix_sessions_page(
    service: HighScaleService,
    slots: tuple[_SessionSlot, ...],
    joins_map: dict[tuple[int, int, int], SettledSessionBucketJoin],
    *,
    table: str,
    req_ts_sql: str,
    is_real_ch: bool,
    params: dict[str, Any],
    offset: int,
    limit: int,
    sort_by: str,
    sort_dir: str,
    end_dt: datetime,
    rollup_outer_select: str,
    use_rollup_ja4: bool,
    settled_snapshot: _SettledSnapshot | None = None,
    ja4_start_dt: datetime | None = None,
    prefetched_ja4: tuple[list[str] | None, bool] | None = None,
) -> tuple[list[dict[str, Any]], int] | None:
    page_rows = _try_suffix_sessions_page_rows(
        service,
        slots,
        table=table,
        req_ts_sql=req_ts_sql,
        is_real_ch=is_real_ch,
        params=params,
        offset=offset,
        limit=limit,
        sort_by=sort_by,
        sort_dir=sort_dir,
        end_dt=end_dt,
        rollup_outer_select=rollup_outer_select,
        use_rollup_ja4=use_rollup_ja4,
        ja4_start_dt=ja4_start_dt,
        prefetched_ja4=prefetched_ja4,
    )
    if page_rows is None:
        return None
    if not any(s.kind != "empty" for s in slots):
        return [], 0
    total = _compute_boundary_total_sessions(
        service,
        slots,
        joins_map,
        table=table,
        req_ts_sql=req_ts_sql,
        is_real_ch=is_real_ch,
        settled_snapshot=settled_snapshot,
    )
    return page_rows, total


def sessions_endpoint(
    service: HighScaleService, req: SessionsRequest, start_time: str | None, end_time: str | None
) -> dict[str, Any]:
    table = request_facts_read_table()
    req_ts_sql = request_timestamp_sql(table)
    start_dt, end_dt = parse_time_window(start_time, end_time, timedelta(days=7))
    min_reqs_flag = req.min_reqs_flag if req.min_reqs_flag is not None else _DEFAULT_MIN_REQS_FLAG
    min_4xx_pct_flag = req.min_4xx_pct_flag if req.min_4xx_pct_flag is not None else _DEFAULT_MIN_4XX_PCT_FLAG
    filter_clauses, filter_params = request_filter_clauses(req.filters, service_id=service.service_id, table=table)
    precise_bounds = _precise_time_bounds(
        req_ts_sql, start_dt, end_dt, start="start_time", end="end_time", end_floor="end_floor"
    )
    where = " AND ".join(
        [
            *visible_fact_clauses("request", client=service.client, service_id=service.service_id, table=table),
            "event_timestamp >= {scan_start:DateTime64(3)}",
            "event_timestamp < {end_time:DateTime64(3)}",
            *precise_bounds,
            *filter_clauses,
        ]
    )
    params: dict[str, Any] = {
        "service_id": service.service_id,
        "start_time": start_dt,
        "scan_start": start_dt.replace(microsecond=0),
        "end_time": end_dt,
        **({"end_floor": end_dt.replace(microsecond=0)} if end_dt.microsecond else {}),
        "min_reqs_flag": min_reqs_flag,
        "min_4xx_pct_flag": min_4xx_pct_flag,
        "flagged_only": 1 if req.flagged_only else 0,
        "streaming_only": 1 if req.streaming_only else 0,
        **filter_params,
    }
    is_real_ch = is_real_clickhouse_client(service.client)
    sort_by, sort_dir = normalize_sessions_sort(req.sort_by, str(req.sort_dir))
    use_index_fast = not req.flagged_only and not req.streaming_only and sort_by in _INDEX_FAST_SORTS
    eff_where = (
        service.client.rewrite_publication_fence(where, params)
        if is_real_ch and hasattr(service.client, "rewrite_publication_fence")
        else where
    )
    request_timestamp_expr = "event_timestamp" if (is_real_ch and not precise_bounds) else req_ts_sql
    use_slim_index = is_real_ch and use_index_fast
    use_fast_prewhere = is_real_ch and not has_non_publication_subquery(eff_where)
    sample_weight_expr = _request_weight_expr(table)
    if use_slim_index:
        fast_cte = _rewrite_sessions_sql_for_table(
            _SESSIONS_SLIM_INDEX_FAST_CTE.format(
                where_clause=f"PREWHERE {eff_where}" if use_fast_prewhere else f"WHERE {eff_where}",
                request_timestamp=request_timestamp_expr,
                sample_weight=sample_weight_expr,
            ),
            table,
        )
    elif use_index_fast:
        fast_cte = _rewrite_sessions_sql_for_table(
            _SESSIONS_INDEX_FAST_CTE.format(
                where_clause=f"WHERE {where}",
                request_timestamp=request_timestamp_expr,
                sample_weight=sample_weight_expr,
            ),
            table,
        )
    else:
        fast_cte = _rewrite_sessions_sql_for_table(
            _SESSIONS_FAST_CTE.format(
                where_clause=f"PREWHERE {eff_where}" if use_fast_prewhere else f"WHERE {where}",
                request_timestamp=request_timestamp_expr,
                sample_weight=sample_weight_expr,
            ),
            table,
        )
    cte = (
        _rewrite_sessions_sql_for_table(
            _SESSIONS_CTE.format(
                where_clause=f"PREWHERE {eff_where}" if use_fast_prewhere else f"WHERE {where}",
                request_timestamp=request_timestamp_expr,
                sample_weight=sample_weight_expr,
            ),
            table,
        )
        if sort_by in _FULL_CTE_SORTS
        else fast_cte
    )
    memo_key = service_digest_key(
        service.service_id,
        {
            "cid": client_cache_token(service.client),
            "s": start_dt.isoformat() if start_time else start_dt.strftime("%Y-%m-%dT%H:%M"),
            "e": end_dt.isoformat() if end_time else end_dt.strftime("%Y-%m-%dT%H:%M"),
            "p": req.page,
            "l": req.limit,
            "sb": sort_by,
            "sd": sort_dir,
            "mr": min_reqs_flag,
            "m4": min_4xx_pct_flag,
            "fo": bool(req.flagged_only),
            "so": bool(req.streaming_only),
            "fc": list(filter_clauses),
            "fp": sorted((k, str(v)) for k, v in filter_params.items()),
            "rt": table,
            "sr": bool(session_rollup_read_enabled()),
        },
    )
    cached = _sessions_memo.get_with_telemetry(memo_key)
    if cached is not None:
        return {**cached, "sessions": [dict(r) for r in cached.get("sessions", [])]}

    from backend import config as svcconfig

    try:
        svc_cfg = svcconfig.load_config(service.service_id)
    except Exception:
        svc_cfg = None

    def _compute() -> dict[str, Any]:
        if (cached_inner := _sessions_memo.get_with_telemetry(memo_key)) is not None:
            return cached_inner
        trace = HighScaleSections(service.service_id, "sessions")
        if svc_cfg is not None:
            outer_select = (
                """
    SELECT *,
           count() OVER () AS total_sessions,
           toUInt8(0) AS any_rtt,
           toUInt8(0) AS any_ja4,
           toUInt8(0) AS any_edge,
           toUInt8(0) AS any_edge_sid,
           toUInt8(0) AS any_cmcd
    FROM flagged_sessions
    """
                if use_slim_index and cte is fast_cte
                else """
    SELECT *,
           count() OVER () AS total_sessions,
           toUInt8(0) AS any_rtt,
           toUInt8(0) AS any_ja4,
           toUInt8(0) AS any_edge,
           toUInt8(0) AS any_edge_sid,
           toUInt8(0) AS any_cmcd
    FROM flagged_sessions
    WHERE (({streaming_only:UInt8} = 0) OR is_streaming = 1)
      AND (({flagged_only:UInt8} = 0) OR flagged = 1)
    """
            )
        else:
            outer_select = (
                """
    SELECT *,
           count() OVER () AS total_sessions,
           toUInt8(0) AS any_rtt,
           max(ja4 != '') OVER () AS any_ja4,
           toUInt8(0) AS any_edge,
           toUInt8(0) AS any_edge_sid,
           toUInt8(0) AS any_cmcd
    FROM flagged_sessions
    """
                if use_slim_index and cte is fast_cte
                else """
    SELECT *,
           count() OVER () AS total_sessions,
           max(has_rtt_row) OVER () AS any_rtt,
           max(ja4 != '') OVER () AS any_ja4,
           max(edge_count + shield_count > 0) OVER () AS any_edge,
           max(has_edge_sid_row) OVER () AS any_edge_sid,
           max(streaming_reqs > 0) OVER () AS any_cmcd
    FROM flagged_sessions
    WHERE (({streaming_only:UInt8} = 0) OR is_streaming = 1)
      AND (({flagged_only:UInt8} = 0) OR flagged = 1)
    """
            )
        page_sql = (
            "/* sessions:page */ "
            + cte
            + outer_select
            + f"ORDER BY {sort_by} {sort_dir}, ip ASC, ja4 ASC, session_start ASC, session_end ASC "
            "LIMIT {limit:UInt32} OFFSET {offset:UInt32}"
        )
        page_params = {**params, "limit": req.limit, "offset": (req.page - 1) * req.limit}
        active_fields = set(svcconfig.active_log_field_ids(svc_cfg)) if svc_cfg is not None else None
        include_rtt = active_fields is None or ("tcp_rtt" in active_fields) or ("client_rtt_us" in active_fields)
        include_cmcd = (
            svc_cfg is None
            or active_fields is None
            or svcconfig.is_cmcd_enabled(svc_cfg)
            or ("cmcd_sid" in active_fields)
        )
        keyed_page_args: dict[str, Any] = {
            "base_s": int(start_dt.timestamp()),
            "end_s": int(end_dt.timestamp()) + 1,
            "end_ceil_s": int(end_dt.timestamp()) + (1 if end_dt.microsecond else 0),
            "sort_by": sort_by,
            "sort_dir": sort_dir,
            "flag_ja4": svc_cfg is None,
            "ja4_start_dt": start_dt,
            "ja4_end_dt": end_dt,
            "use_rollup_ja4": not filter_clauses,
        }
        packed_ja4_values: list[str] | None = None
        used_session_rollup = False
        boundary_total: int | None = None
        page_slots: tuple[_SessionSlot, ...] | None = None
        page_needs_req_counts = False
        total_pool: ThreadPoolExecutor | None = None
        boundary_total_fut: Future[int] | None = None
        count_cte = fast_cte
        count_params = params
        raw_page_rows = None
        try:
            if session_rollup_read_enabled() and use_index_fast and not filter_clauses:
                int_start, int_end, edges = _split_30m_window(start_dt, end_dt)
                if int_start < int_end:
                    rollup_outer_select_total = (
                        """
    SELECT *,
           count() OVER () AS total_sessions,
           toUInt8(0) AS any_rtt,
           toUInt8(0) AS any_ja4,
           toUInt8(0) AS any_edge,
           toUInt8(0) AS any_edge_sid,
           toUInt8(0) AS any_cmcd
    FROM flagged_sessions
    """
                        if svc_cfg is not None
                        else """
    SELECT *,
           count() OVER () AS total_sessions,
           toUInt8(0) AS any_rtt,
           max(ja4 != '') OVER () AS any_ja4,
           toUInt8(0) AS any_edge,
           toUInt8(0) AS any_edge_sid,
           toUInt8(0) AS any_cmcd
    FROM flagged_sessions
    """
                    )
                    rollup_outer_select_no_total = (
                        """
    SELECT *,
           toUInt64(0) AS total_sessions,
           toUInt8(0) AS any_rtt,
           toUInt8(0) AS any_ja4,
           toUInt8(0) AS any_edge,
           toUInt8(0) AS any_edge_sid,
           toUInt8(0) AS any_cmcd
    FROM flagged_sessions
    """
                        if svc_cfg is not None
                        else """
    SELECT *,
           toUInt64(0) AS total_sessions,
           toUInt8(0) AS any_rtt,
           max(ja4 != '') OVER () AS any_ja4,
           toUInt8(0) AS any_edge,
           toUInt8(0) AS any_edge_sid,
           toUInt8(0) AS any_cmcd
    FROM flagged_sessions
    """
                    )

                    def _try_rollup_page() -> list[Any] | None:
                        nonlocal used_session_rollup, boundary_total, count_cte, count_params
                        nonlocal total_pool, boundary_total_fut, page_slots, page_needs_req_counts
                        start_utc = ensure_utc(start_dt)
                        end_utc = ensure_utc(end_dt)
                        settled_start = (
                            int_start - timedelta(seconds=_GAP_BUCKET_SECONDS)
                            if start_utc < int_start and start_utc.microsecond % 1000 == 0
                            else int_start
                        )
                        settled_end = (
                            int_end + timedelta(seconds=_GAP_BUCKET_SECONDS)
                            if int_end < end_utc and end_utc.microsecond % 1000 == 0
                            else int_end
                        )
                        settled_bounds = (
                            (settled_start, settled_end)
                            if settled_start != int_start or settled_end != int_end
                            else None
                        )
                        meta_tasks: list[tuple[str, Any]] = [
                            (
                                "rollup_coverage",
                                lambda: _fetch_session_rollup_coverage(
                                    service,
                                    int_start,
                                    int_end,
                                    include_settled=True,
                                    return_weight_mode=True,
                                    settled_bounds=settled_bounds,
                                    return_settled_snapshot=True,
                                ),
                            ),
                            (
                                "settled_joins",
                                lambda: read_settled_session_bucket_joins(
                                    service.client, service.service_id, int_start, int_end
                                ),
                            ),
                        ]
                        if is_real_ch:
                            meta_tasks.append(
                                ("ja4_dict", lambda: _fetch_rollup_ja4_literals(service, start_dt, end_dt))
                            )
                        meta_results = trace.run_parallel(
                            meta_tasks,
                            source="projection",
                            max_workers=len(meta_tasks),
                            thread_name_prefix="hs-sessions-meta",
                        )
                        cov_result = meta_results["rollup_coverage"]
                        if cov_result is None:
                            return None
                        (coverage, live_weight_mode), settled_snapshot = cov_result
                        gap_buckets, gap_spans, settled_pairs, unsettled_spans = coverage
                        slots = _build_session_slots(
                            start_dt, end_dt, int_start, int_end, gap_buckets, settled_pairs, unsettled_spans
                        )
                        page_slots = slots
                        settled_w_ready = _settled_pairs_have_w_reqs(service, settled_pairs, settled_snapshot)
                        joins_map = meta_results["settled_joins"]
                        prefetched_ja4: tuple[list[str] | None, bool] | None = meta_results.get("ja4_dict")
                        settled_count, missing_settled = (
                            _count_missing_settled_rows(slots, joins_map) if joins_map is not None else (0, 0)
                        )
                        joins_usable = (
                            joins_map is not None
                            and settled_count > 0
                            and missing_settled < settled_count
                            and missing_settled <= 4
                        )
                        joins_only_exact = False
                        suffix_eligible = (
                            joins_usable
                            and joins_map is not None
                            and svc_cfg is not None
                            and sort_by in ("session_start", "session_end")
                            and sort_dir.lower() == "desc"
                            and (page_params["offset"] + page_params["limit"]) <= _SUFFIX_MAX_NEEDED
                            and _suffix_initial_cut_idx(slots) > 0
                        )
                        if joins_usable and joins_map is not None:
                            joins_delta, bt_need_rows, bt_need_edges = _plan_boundary_totals(slots, joins_map)
                            joins_only_exact = not bt_need_rows and not bt_need_edges
                            if joins_only_exact:
                                boundary_total = max(0, joins_delta)
                            elif suffix_eligible and any(s.kind != "empty" for s in slots):
                                total_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="hs-sessions-total")
                                boundary_total_fut = trace.submit(
                                    total_pool,
                                    "boundary_totals",
                                    lambda: _compute_boundary_total_sessions(
                                        service,
                                        slots,
                                        joins_map,
                                        table=table,
                                        req_ts_sql=request_timestamp_expr,
                                        is_real_ch=is_real_ch,
                                        settled_snapshot=settled_snapshot,
                                    ),
                                    source="mixed",
                                )
                        omit_reqs = sort_by != "req_count"
                        if (
                            joins_only_exact
                            and is_real_ch
                            and svc_cfg is not None
                            and sort_by in ("session_start", "session_end")
                            and sort_dir.lower() == "desc"
                            and (page_params["offset"] + page_params["limit"]) <= _SUFFIX_MAX_NEEDED
                            and _is_aligned_two_bucket_settled(slots)
                        ):
                            two_b_rows = trace.run(
                                "suffix_page",
                                lambda: _try_two_bucket_settled_suffix_page(
                                    service,
                                    slots,
                                    offset=page_params["offset"],
                                    limit=page_params["limit"],
                                    sort_by=sort_by,
                                    settled_w_ready=settled_w_ready,
                                    min_reqs_flag=min_reqs_flag,
                                    min_4xx_pct_flag=min_4xx_pct_flag,
                                ),
                                source="projection",
                            )
                            if two_b_rows is not None:
                                used_session_rollup = True
                                return two_b_rows
                        if suffix_eligible:
                            used_omitted_flag: list[bool] = []
                            suffix_rows = trace.run(
                                "suffix_page",
                                lambda: _try_suffix_sessions_page_rows(
                                    service,
                                    slots,
                                    table=table,
                                    req_ts_sql=request_timestamp_expr,
                                    is_real_ch=is_real_ch,
                                    params=params,
                                    offset=page_params["offset"],
                                    limit=page_params["limit"],
                                    sort_by=sort_by,
                                    sort_dir=sort_dir,
                                    end_dt=end_dt,
                                    rollup_outer_select=rollup_outer_select_no_total,
                                    use_rollup_ja4=not filter_clauses,
                                    ja4_start_dt=start_dt,
                                    prefetched_ja4=prefetched_ja4,
                                    omit_reqs=omit_reqs,
                                    used_omit_reqs_out=used_omitted_flag,
                                ),
                                source="mixed",
                            )
                            if suffix_rows is not None:
                                used_session_rollup = True
                                page_needs_req_counts = bool(used_omitted_flag)
                                return suffix_rows
                        sources, rollup_extra = _session_rollup_sources(
                            service,
                            table=table,
                            req_ts_sql=request_timestamp_expr,
                            int_start=int_start,
                            int_end=int_end,
                            edges=edges,
                            is_real_ch=is_real_ch,
                            gap_buckets=gap_buckets,
                            gap_spans=gap_spans,
                            settled_pairs=settled_pairs,
                            unsettled_spans=unsettled_spans,
                            live_weight_mode=live_weight_mode,
                            settled_w_ready=settled_w_ready,
                        )
                        rollup_cte = _build_session_rollup_cte(sources)
                        rollup_params = {**params, **rollup_extra}
                        include_total_window = not (joins_only_exact or boundary_total_fut is not None)
                        rollup_outer_select = (
                            rollup_outer_select_total if include_total_window else rollup_outer_select_no_total
                        )
                        rollup_page_sql = (
                            "/* sessions:page */ "
                            + rollup_cte
                            + rollup_outer_select
                            + f"ORDER BY {sort_by} {sort_dir}, ip ASC, ja4 ASC, session_start ASC, session_end ASC "
                            "LIMIT {limit:UInt32} OFFSET {offset:UInt32}"
                        )
                        used_session_rollup = True
                        count_cte = rollup_cte
                        count_params = rollup_params
                        rollup_page_params = {**page_params, **rollup_extra}
                        if is_real_ch:
                            keyed_rows = trace.run(
                                "rollup_page",
                                lambda: _keyed_sessions_page(
                                    service,
                                    sources,
                                    rollup_page_params,
                                    include_total_window=include_total_window,
                                    prefetched_ja4=prefetched_ja4,
                                    omit_reqs=omit_reqs,
                                    **keyed_page_args,
                                ),
                                source="mixed",
                            )
                            if keyed_rows is not None:
                                page_needs_req_counts = omit_reqs and sources.has_rollup
                                return keyed_rows
                        return trace.run(
                            "rollup_page",
                            lambda: service.client.execute(rollup_page_sql, rollup_page_params),
                            source="mixed",
                        )

                    if is_real_ch:
                        with _sessions_ch_sem:
                            if (cached_sem := _sessions_memo.get_with_telemetry(memo_key)) is not None:
                                return cached_sem
                            raw_page_rows = _try_rollup_page()
                    else:
                        raw_page_rows = _try_rollup_page()
            if raw_page_rows is not None:
                pass
            elif is_real_ch:
                with _sessions_ch_sem:
                    if (cached_sem := _sessions_memo.get_with_telemetry(memo_key)) is not None:
                        return cached_sem
                    raw_page_rows = None
                    if use_slim_index and cte is fast_cte and (not precise_bounds or table == REQUEST_FACTS_V2_TABLE):
                        has_ipv6 = False
                        skip_packed = False
                        ja4_disabled = active_fields is not None and "ja4" not in active_fields
                        if ja4_disabled:
                            ja4_values = [""]
                        else:
                            start_utc = start_dt.astimezone(UTC)
                            end_utc = end_dt.astimezone(UTC)
                            # Rollup buckets are minute-aligned; cover rolling windows with [floor, ceil).
                            use_rollup_ja4 = not filter_clauses
                            rollup_start = start_utc.replace(second=0, microsecond=0)
                            rollup_end = (
                                end_utc
                                if end_utc.second == 0 and end_utc.microsecond == 0
                                else end_utc.replace(second=0, microsecond=0) + timedelta(minutes=1)
                            )
                            ja4_cache_key = service_digest_key(
                                service.service_id,
                                {
                                    "ep": "hs_sessions_ja4_dict",
                                    "cid": client_cache_token(service.client),
                                    "wm": _watermark_cache_key(service),
                                    "s": (
                                        rollup_start.isoformat()
                                        if use_rollup_ja4
                                        else (
                                            start_dt.replace(microsecond=0).isoformat()
                                            if start_time
                                            else start_dt.strftime("%Y-%m-%dT%H:%M")
                                        )
                                    ),
                                    "e": (
                                        rollup_end.isoformat()
                                        if use_rollup_ja4
                                        else (end_dt.isoformat() if end_time else end_dt.strftime("%Y-%m-%dT%H:%M"))
                                    ),
                                    "fc": list(filter_clauses),
                                    "fp": sorted((k, str(v)) for k, v in filter_params.items()),
                                    "t": request_aggregates_read_table() if use_rollup_ja4 else table,
                                },
                            )
                            cached_ja4 = _ja4_dict_cache.get(ja4_cache_key)
                            if cached_ja4 is not None:
                                cached_values, has_ipv6, skip_packed = cached_ja4
                                ja4_values = list(cached_values)
                            elif use_rollup_ja4:
                                ja4_dict_sql, ja4_dict_params = _build_ja4_dict_rollup_sql(
                                    service.client, service.service_id, rollup_start, rollup_end
                                )
                                ja4_rows = trace.run(
                                    "ja4_dict",
                                    lambda: service.client.execute(ja4_dict_sql, ja4_dict_params),
                                    source="projection",
                                )
                                seen_ipv6_true = False
                                seen_ipv6_observed = False
                                ja4_set = {""}
                                for r in ja4_rows:
                                    if int(r.get("has_ipv6") or 0):
                                        seen_ipv6_true = True
                                        seen_ipv6_observed = True
                                    elif int(r.get("ipv6_observed") or 0):
                                        seen_ipv6_observed = True
                                    else:
                                        ja4_set.add(str(r.get("ja4") or ""))
                                # Default to IPv6 packing when is_ipv6 was never observed so IPv6 rows avoid a fallback scan.
                                has_ipv6 = seen_ipv6_true or not seen_ipv6_observed
                                ja4_values = sorted(ja4_set)
                                if ja4_rows:
                                    _ja4_dict_cache.set(ja4_cache_key, (tuple(ja4_values), has_ipv6, False))
                            else:
                                ja4_dict_sql = _build_ja4_dict_facts_sql(table, eff_where)
                                ja4_rows = trace.run(
                                    "ja4_dict",
                                    lambda: service.client.execute(ja4_dict_sql, params),
                                    source="fact",
                                )
                                ja4_values = sorted({str(r.get("ja4") or "") for r in ja4_rows})
                                has_ipv6 = any(int(r.get("has_ipv6") or 0) for r in ja4_rows)
                                skip_packed = any(int(r.get("has_fallback_ip") or 0) for r in ja4_rows)
                                if ja4_values:
                                    _ja4_dict_cache.set(ja4_cache_key, (tuple(ja4_values), has_ipv6, skip_packed))
                        packed = (
                            None
                            if skip_packed
                            else _build_packed_sessions_page_sql(
                                eff_where,
                                ja4_values=ja4_values,
                                base_s=int(start_dt.replace(microsecond=0).timestamp()),
                                end_s=int(end_dt.timestamp()) + 1,
                                end_ceil_s=int(end_dt.timestamp()) + (1 if end_dt.microsecond else 0),
                                sort_by=sort_by,
                                sort_dir=sort_dir,
                                allow_ipv6=has_ipv6,
                                table=table,
                                assume_bounds_enforced=True,
                                flag_ja4=(svc_cfg is None),
                                offset_is_zero=(page_params["offset"] == 0),
                            )
                        )
                        if packed is not None:
                            packed_sql, ja4_params = packed
                            candidate_rows = trace.run(
                                "page",
                                lambda: service.client.execute(packed_sql, {**page_params, **ja4_params}),
                                source="fact",
                            )
                            if not candidate_rows or int(candidate_rows[0].get("needs_fallback") or 0) == 0:
                                raw_page_rows = candidate_rows
                                packed_ja4_values = ja4_values
                    elif use_slim_index and cte is fast_cte and not filter_clauses:
                        raw_filter_kw = "PREWHERE" if use_fast_prewhere else "WHERE"
                        raw_arm = _RawSessionArm(
                            request_timestamp_expr, f"{raw_filter_kw} {eff_where}", "scan_start", "end_time"
                        )
                        raw_page_rows = trace.run(
                            "page",
                            lambda: _keyed_sessions_page(
                                service, _SessionPageSources(table, (raw_arm,)), page_params, **keyed_page_args
                            ),
                            source="fact",
                        )
                    if raw_page_rows is None:
                        raw_page_rows = trace.run(
                            "page",
                            lambda: service.client.execute(page_sql, page_params),
                            source="fact",
                        )
            else:
                raw_page_rows = trace.run(
                    "page",
                    lambda: service.client.execute(page_sql, page_params),
                    source="fact",
                )
            rows = [dict(r) for r in raw_page_rows]
            if packed_ja4_values is not None:
                for row in rows:
                    row["ja4"] = packed_ja4_values[int(row.pop("jid"))]
                    row.pop("needs_fallback", None)
            if page_needs_req_counts and rows and page_slots is not None:
                if not trace.run(
                    "page_reqs",
                    lambda: _populate_page_req_counts(
                        service,
                        rows,
                        page_slots,
                        table=table,
                        req_ts_sql=request_timestamp_expr,
                        is_real_ch=is_real_ch,
                        min_reqs_flag=min_reqs_flag,
                        min_4xx_pct_flag=min_4xx_pct_flag,
                    ),
                    source="mixed",
                ):
                    raise RuntimeError("failed to populate session request counts for omitted rollup page")
            if rows and "unique_urls" not in rows[0]:
                trace.run(
                    "enrich",
                    lambda: _enrich_paginated_sessions(
                        service,
                        rows,
                        eff_where if (use_slim_index or (not use_index_fast and use_fast_prewhere)) else where,
                        params,
                        request_timestamp=request_timestamp_expr,
                        include_rtt=include_rtt,
                        include_cmcd=include_cmcd,
                        table=table,
                    ),
                    source="fact",
                )
            if boundary_total_fut is not None:
                boundary_total = boundary_total_fut.result()
        finally:
            if total_pool is not None:
                total_pool.shutdown(wait=True)
        if boundary_total is not None:
            total = boundary_total
        elif rows:
            total = int(rows[0]["total_sessions"])
        elif req.page > 1:
            counted = trace.run(
                "count",
                lambda: service.client.execute(
                    "/* sessions:count */ " + count_cte + "SELECT count() AS total_sessions" + _FILTERED, count_params
                ),
                source="mixed" if used_session_rollup else "fact",
            )
            total = int(counted[0]["total_sessions"]) if counted else 0
        else:
            total = 0
        first = rows[0] if rows else {}
        sessions: list[dict[str, Any]] = []
        for row in rows:
            session = {key: value for key, value in row.items() if key not in _HELPER_COLUMNS}
            session["session_start"] = _iso(session.get("session_start"))
            session["session_end"] = _iso(session.get("session_end"))
            session["flagged"] = None if session.get("flagged") is None else bool(session["flagged"])
            session["is_streaming"] = bool(session.get("is_streaming"))
            sessions.append(session)
        if svc_cfg is not None and active_fields is not None:
            has_rtt = ("tcp_rtt" in active_fields) or ("client_rtt_us" in active_fields)
            has_ja4 = "ja4" in active_fields
            has_edge = "edge" in active_fields
            has_edge_sid = "edge_sid" in active_fields
            has_cmcd = include_cmcd
        else:
            post_enrich_flags = use_slim_index or used_session_rollup
            has_rtt = bool(first.get("any_rtt")) or (
                post_enrich_flags and any(r.get("median_rtt_ms") is not None for r in rows)
            )
            has_ja4 = (
                (bool(first.get("any_ja4")) or any(bool(r.get("ja4")) for r in rows))
                if packed_ja4_values is not None
                else bool(first.get("any_ja4"))
            )
            has_edge = bool(first.get("any_edge")) or (
                post_enrich_flags
                and any((int(r.get("edge_count") or 0) + int(r.get("shield_count") or 0)) > 0 for r in rows)
            )
            has_edge_sid = bool(first.get("any_edge_sid")) or (
                post_enrich_flags and any(bool(r.get("edge_sid")) for r in rows)
            )
            has_cmcd = bool(first.get("any_cmcd")) or (
                post_enrich_flags and any(int(r.get("streaming_reqs") or 0) > 0 for r in rows)
            )
        result = shape_sessions_envelope(
            sessions,
            total=total,
            page=req.page,
            limit=req.limit,
            has_rtt=has_rtt,
            has_ja4=has_ja4,
            has_edge=has_edge,
            has_edge_sid=has_edge_sid,
            has_cmcd=has_cmcd,
            min_reqs_flag=min_reqs_flag,
            min_4xx_pct_flag=min_4xx_pct_flag,
            service_id=service.service_id,
            asn_label_resolver=_asn_label_map,
        )
        _sessions_memo.put(memo_key, result)
        return result

    out = _sessions_memo.coalesce(f"hs_sessions:{memo_key}", _compute)
    return {**out, "sessions": [dict(r) for r in out.get("sessions", [])]}


def sessions_detail(
    service: HighScaleService,
    req: SessionDetailRequest,
    start_time: str | None,
    end_time: str | None,
    ip: str,
    ja4: str | None,
) -> dict[str, Any]:
    table = request_facts_read_table()
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    req_ts_sql = request_timestamp_sql(table)
    ip_expr = REQUEST_FACTS_V2_CLIENT_IP_SQL if is_v2 else "client_ip"
    start_dt, end_dt = parse_time_window(start_time, end_time, timedelta(days=7))
    ja4_filter = (ja4 or "") if req.session_token or ja4 else None
    is_real_ch = is_real_clickhouse_client(service.client)
    memo_key: str | None = None
    if is_real_ch and start_time is not None and end_time is not None:
        memo_key = service_digest_key(
            service.service_id,
            {
                "ep": "hs_sessions_detail",
                "cid": client_cache_token(service.client),
                "s": start_dt.isoformat(),
                "e": end_dt.isoformat(),
                "ip": ip,
                "ja4": ja4_filter,
                "rt": table,
            },
        )
        if (cached := _sessions_memo.get_with_telemetry(memo_key)) is not None:
            return cached
    params: dict[str, Any] = {
        "service_id": service.service_id,
        "start_time": start_dt,
        "scan_start": start_dt.replace(microsecond=0),
        "end_time": end_dt,
    }
    if is_v2:
        if ip == "":
            ip_clause = "isNull(client_ip)"
        elif (ip_v6 := _v2_ip_to_ch_ipv6(ip)) is not None:
            ip_clause = "client_ip = toIPv6({ip_v6:String})"
            params["ip_v6"] = ip_v6
        else:
            ip_clause = "0 = 1"
    else:
        ip_clause = "client_ip = {ip:String}"
        params["ip"] = ip
    clauses = [
        *visible_fact_clauses("request", table=table),
        ip_clause,
        "event_timestamp >= {scan_start:DateTime64(3)}",
        "event_timestamp <= {end_time:DateTime64(3)}",
        "precise_timestamp >= {start_time:DateTime64(3)}",
        "precise_timestamp <= {end_time:DateTime64(3)}",
    ]
    if ja4_filter is not None:
        clauses.append("custom_fields['ja4'] = {ja4:String}")
        params["ja4"] = ja4_filter
    status_expr = "ifNull(toInt32(`_cf_status`), 0)" if is_v2 else "toInt32OrZero(custom_fields['status'])"
    resp_bytes_expr = "ifNull(toInt64(`_cf_resp_bytes`), 0)" if is_v2 else "toInt64OrZero(custom_fields['resp_bytes'])"
    elapsed_expr = "toFloat64(`_cf_elapsed`)" if is_v2 else "toFloat64OrNull(custom_fields['elapsed'])"
    tcp_rtt_expr = "ifNull(toFloat64(`_cf_tcp_rtt`), 0.0)" if is_v2 else "toFloat64OrZero(custom_fields['tcp_rtt'])"
    edge_expr = _V2_EDGE_STR_SQL if is_v2 else "custom_fields['edge']"
    asn_expr = "toInt32(`_cf_asn`)" if is_v2 else "toInt32OrNull(custom_fields['asn'])"
    trace = HighScaleSections(service.service_id, "sessions")
    data = trace.run(
        "detail",
        lambda: service.client.execute(
            f"""
    /* sessions:detail */
    WITH {req_ts_sql} AS precise_timestamp
    SELECT
        {ip_expr} AS ip,
        custom_fields['ja4'] AS ja4,
        precise_timestamp AS timestamp,
        country,
        custom_fields['host'] AS host,
        url,
        {status_expr} AS status,
        custom_fields['method'] AS method,
        custom_fields['proto'] AS protocol,
        {resp_bytes_expr} AS resp_bytes,
        {elapsed_expr} AS elapsed,
        {tcp_rtt_expr} AS tcp_rtt,
        custom_fields['cache'] AS cache,
        custom_fields['pop'] AS pop,
        {edge_expr} AS edge,
        custom_fields['edge_sid'] AS edge_sid,
        custom_fields['ua'] AS ua,
        {asn_expr} AS asn,
        nullIf(cmcd['ot'], '') AS cmcd_ot,
        toInt64OrNull(cmcd['br']) AS cmcd_br,
        toInt64OrNull(cmcd['bl']) AS cmcd_bl,
        nullIf(cmcd['sf'], '') AS cmcd_sf,
        nullIf(cmcd['st'], '') AS cmcd_st,
        toInt64OrNull(cmcd['d']) AS cmcd_d,
        toInt64OrNull(cmcd['mtp']) AS cmcd_mtp,
        toInt64OrNull(cmcd['tb']) AS cmcd_tb,
        if(cmcd['bs'] = '', NULL, lower(cmcd['bs']) IN ('true', '1')) AS cmcd_bs,
        if(cmcd['su'] = '', NULL, lower(cmcd['su']) IN ('true', '1')) AS cmcd_su,
        nullIf(cmcd['cid'], '') AS cmcd_cid,
        nullIf(cmcd['sid'], '') AS cmcd_sid,
        toInt32OrNull(cmcd['v']) AS cmcd_v
    FROM {table}
    WHERE """
            + " AND ".join(clauses)
            + f" ORDER BY timestamp ASC LIMIT {_DETAIL_LIMIT}",
            params,
        ),
        source="fact",
    )
    for row in data:
        if row.get("timestamp"):
            row["timestamp"] = _iso(row["timestamp"])
    out = {"data": data, "columns": list(data[0].keys()) if data else []}
    if memo_key is not None:
        _sessions_memo.put(memo_key, dict(out))
        return _sessions_memo.result(out, state="miss")
    return out


if (_hs_pkg := sys.modules.get("backend.high_scale")) is not None:
    setattr(_hs_pkg, "sessions", sys.modules[__name__])
