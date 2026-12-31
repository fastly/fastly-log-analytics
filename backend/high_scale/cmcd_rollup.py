"""Minute-rollup reader for high-scale CMCD aggregates."""

from __future__ import annotations

import logging
import math
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from backend.core.clickhouse.constants import (
    CMCD_DIMS_TABLE,
    CMCD_SESSION_MINUTE_TABLE,
    CMCD_SUMMARY_TABLE,
    request_aggregates_read_table,
)
from backend.core.request_telemetry import HighScaleSections
from backend.high_scale._common import (
    normalize_cache_bound,
    pk_range_or_expr,
    visible_publication_fence_sql,
    visible_rollup_publication_fence_sql,
)
from backend.high_scale.cmcd_session_hourly_rollup import (
    CMCD_SESSION_CORE_MINUTE_V1_TABLE,
    CMCD_SESSION_HOURLY_ASN_V1_TABLE,
    CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE,
    CMCD_SESSION_HOURLY_V1_DIRTY_TABLE,
    CMCD_SESSION_HOURLY_V1_MARKER_TABLE,
)
from backend.models.analytics import CmcdRequest
from backend.repositories.utils.response_cache import client_cache_token, register_service_cache_invalidator
from backend.repositories.utils.response_shaping import CMCD_TS_DEFAULTS, enrich_asn_rows
from backend.utils.bounded_cache import BoundedTTLCache, CacheRegistry
from backend.utils.date_utils import ceil_utc_hour, floor_utc_hour

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService

CMCD_ROLLUP_SEMANTIC_VERSION = 2
_CMCD_MIN_SUPPORTED_SEMANTIC_VERSION = 1
MAX_GAP_SPANS = 16
MAX_GAP_MINUTES = 720
MAX_GAP_PROBE_MINUTES = 256
GAP_PROBE_CHUNK_MINUTES = 64
_MAX_PINNED_CMCD_HOURLY_HOURS = 2500
_MAX_PINNED_CMCD_MINUTE_SPANS = 64

PRES_BL = 1 << 0
PRES_BR = 1 << 1
PRES_BS = 1 << 2
PRES_MTP = 1 << 3
PRES_OT = 1 << 4
PRES_SF = 1 << 5
PRES_ST = 1 << 6
PRES_SU = 1 << 7
PRES_TB = 1 << 8
PRES_CID = 1 << 9
PRES_COUNTRY = 1 << 10
PRES_ASN = 1 << 11
PRES_MISSING_SID = 1 << 12

_DIMS_REQUIRED_MASK = PRES_OT | PRES_SF | PRES_ST
_APPROX_NOTE = "Throughput percentiles use approximate quantiles."
logger = logging.getLogger(__name__)
_VISIBILITY_CACHE_TTL_S = 5.0
_SESSION_HOURLY_PLAN_CACHE_TTL_S = 30.0
_PLAN_MISS = object()
_visibility_cache: BoundedTTLCache[tuple[Any, ...], bool] = BoundedTTLCache(
    maxsize=256,
    ttl_seconds=_VISIBILITY_CACHE_TTL_S,
    name="cmcd_rollup_visibility",
)
_session_hourly_plan_cache: BoundedTTLCache[tuple[Any, ...], Any] = BoundedTTLCache(
    maxsize=256,
    ttl_seconds=_SESSION_HOURLY_PLAN_CACHE_TTL_S,
    name="cmcd_session_hourly_plan",
)
CacheRegistry.register("high_scale.cmcd_rollup._visibility_cache", _visibility_cache)
CacheRegistry.register("high_scale.cmcd_rollup._session_hourly_plan_cache", _session_hourly_plan_cache)


@dataclass(frozen=True)
class _CmcdSessionHourlyPlan:
    clean_pairs: tuple[tuple[int, int], ...]
    minute_spans: tuple[tuple[int, int], ...]
    core_clean_pairs: tuple[tuple[int, int], ...] = ()
    core_minute_spans: tuple[tuple[int, int], ...] = ()
    core_min_ts: int = 0
    core_max_ts: int = 0


def _clear_service_cache(cache: BoundedTTLCache[tuple[Any, ...], Any], service_id: str) -> int:
    if not service_id:
        count = len(cache)
        cache.clear()
        return count
    removed = 0
    for key, _ in cache.items():
        if key and key[0] == service_id and cache.delete(key):
            removed += 1
    return removed


def _invalidate_visibility_cache(service_id: str) -> int:
    return _clear_service_cache(_visibility_cache, service_id) + _clear_service_cache(
        _session_hourly_plan_cache, service_id
    )


register_service_cache_invalidator(_invalidate_visibility_cache, on_ingest=True)


def _cmcd_hourly_bounds_sql(clean_pairs: tuple[tuple[int, int], ...]) -> str:
    min_ts = clean_pairs[0][0]
    max_ts = clean_pairs[-1][0] + 3600
    return f"bucket_start >= toDateTime({min_ts}, 'UTC') AND bucket_start < toDateTime({max_ts}, 'UTC')"


def _cmcd_core_bounds_sql(plan: _CmcdSessionHourlyPlan) -> str:
    return (
        f"bucket_start >= toDateTime({plan.core_min_ts}, 'UTC') "
        f"AND bucket_start < toDateTime({plan.core_max_ts}, 'UTC')"
    )


def _cmcd_hourly_pairs_cond_sql(bucket_expr: str, clean_pairs: tuple[tuple[int, int], ...]) -> str:
    tuples_sql = ", ".join(f"({hour_ts}, {gen})" for hour_ts, gen in clean_pairs)
    return (
        f"({bucket_expr}, generation) IN ("
        "SELECT toDateTime(tupleElement(_hp, 1), 'UTC'), toUInt64(tupleElement(_hp, 2)) "
        f"FROM (SELECT arrayJoin([{tuples_sql}]) AS _hp))"
    )


def _resolve_cmcd_session_hourly_plan(
    client: Any,
    service_id: str,
    rollup_start: datetime,
    rollup_end: datetime,
) -> _CmcdSessionHourlyPlan | None:
    """Snapshot clean sealed CMCD session hourly generations and complement minute spans.

    Fails closed to ``None`` (routing all session reads to ``cmcd_session_minute``) when the hourly
    tables are absent, return unexpected rows, hit a non-timeout error, or exceed span caps.
    """
    h_start = ceil_utc_hour(rollup_start)
    h_end = floor_utc_hour(rollup_end)
    if h_start >= h_end:
        return None
    core_h_start = floor_utc_hour(rollup_start)
    core_h_end = ceil_utc_hour(rollup_end)
    cache_key = (
        service_id,
        client_cache_token(client),
        normalize_cache_bound(rollup_start),
        normalize_cache_bound(rollup_end),
    )
    cached = _session_hourly_plan_cache.get(cache_key)
    if cached is not None:
        return cached if isinstance(cached, _CmcdSessionHourlyPlan) else None
    sql = (
        "/* cmcd_rollup:session_hourly_plan */ "
        "SELECT toUInt64(toUnixTimestamp(m.bucket_start)) AS hour_ts, m.max_generation "
        "FROM ("
        "SELECT bucket_start, max(generation) AS max_generation, argMax(built_at, generation) AS built_at "
        f"FROM {CMCD_SESSION_HOURLY_V1_MARKER_TABLE} "
        "WHERE service_id={service_id:String} "
        "AND bucket_start >= {h_start:DateTime64(3)} AND bucket_start < {h_end:DateTime64(3)} "
        "GROUP BY bucket_start"
        ") AS m "
        "LEFT JOIN ("
        "SELECT bucket_start, max(dirty_at) AS dirty_at "
        f"FROM {CMCD_SESSION_HOURLY_V1_DIRTY_TABLE} "
        "WHERE service_id={service_id:String} "
        "AND bucket_start >= {h_start:DateTime64(3)} AND bucket_start < {h_end:DateTime64(3)} "
        "GROUP BY bucket_start"
        ") AS d ON m.bucket_start = d.bucket_start "
        "WHERE ifNull(d.dirty_at, 0) < m.built_at "
        "ORDER BY hour_ts"
    )
    try:
        rows = client.execute(sql, {"service_id": service_id, "h_start": core_h_start, "h_end": core_h_end})
    except Exception as exc:
        if getattr(exc, "reason", None) == "timeout" or getattr(exc, "ch_code", None) == 159:
            raise
        _session_hourly_plan_cache[cache_key] = _PLAN_MISS
        return None
    h_start_sec = int(h_start.timestamp())
    h_end_sec = int(h_end.timestamp())
    core_h_start_sec = int(core_h_start.timestamp())
    core_h_end_sec = int(core_h_end.timestamp())
    clean_by_hour: dict[int, int] = {}
    for row in rows or ():
        if not isinstance(row, Mapping):
            _session_hourly_plan_cache[cache_key] = _PLAN_MISS
            return None
        try:
            raw_ts = row.get("hour_ts")
            raw_gen = row.get("max_generation")
            if raw_ts is None or raw_gen is None:
                _session_hourly_plan_cache[cache_key] = _PLAN_MISS
                return None
            h_ts = int(raw_ts)
            gen = int(raw_gen)
        except (TypeError, ValueError):
            _session_hourly_plan_cache[cache_key] = _PLAN_MISS
            return None
        if gen <= 0:
            continue
        if h_ts < core_h_start_sec or h_ts >= core_h_end_sec or h_ts % 3600 != 0:
            _session_hourly_plan_cache[cache_key] = _PLAN_MISS
            return None
        clean_by_hour[h_ts] = max(clean_by_hour.get(h_ts, 0), gen)
    if not clean_by_hour:
        _session_hourly_plan_cache[cache_key] = _PLAN_MISS
        return None
    core_clean_pairs = tuple(sorted(clean_by_hour.items()))
    start_sec = int(rollup_start.timestamp())
    end_sec = int(rollup_end.timestamp())
    core_minute_spans: list[tuple[int, int]] = []
    cursor = start_sec
    for hour_ts, _ in core_clean_pairs:
        span_start = max(hour_ts, start_sec)
        span_end = min(hour_ts + 3600, end_sec)
        if cursor < span_start:
            core_minute_spans.append((cursor, span_start))
        cursor = max(cursor, span_end)
    if cursor < end_sec:
        core_minute_spans.append((cursor, end_sec))
    clean_pairs = tuple((hour_ts, gen) for hour_ts, gen in core_clean_pairs if h_start_sec <= hour_ts < h_end_sec)
    minute_spans: list[tuple[int, int]] = []
    cursor = start_sec
    for hour_ts, _ in clean_pairs:
        if cursor < hour_ts:
            minute_spans.append((cursor, hour_ts))
        cursor = hour_ts + 3600
    if cursor < end_sec:
        minute_spans.append((cursor, end_sec))
    if (
        len(core_clean_pairs) > _MAX_PINNED_CMCD_HOURLY_HOURS
        or len(core_minute_spans) > _MAX_PINNED_CMCD_MINUTE_SPANS
        or len(minute_spans) > _MAX_PINNED_CMCD_MINUTE_SPANS
    ):
        _session_hourly_plan_cache[cache_key] = _PLAN_MISS
        return None
    plan = _CmcdSessionHourlyPlan(
        clean_pairs=clean_pairs,
        minute_spans=tuple(minute_spans),
        core_clean_pairs=core_clean_pairs,
        core_minute_spans=tuple(core_minute_spans),
        core_min_ts=max(core_clean_pairs[0][0], start_sec),
        core_max_ts=min(core_clean_pairs[-1][0] + 3600, end_sec),
    )
    _session_hourly_plan_cache[cache_key] = plan
    return plan


def _hist_mids_sql(col: str) -> str:
    return f"arrayMap(k -> if(k = 0, 0.0, 100.0 * pow(600000.0, (toFloat64(k) - 256.0 + 0.5) / 672.0)), mapKeys({col}))"


def _exact_hist_cdf_sql(map_alias: str, quantiles: tuple[float, ...], *, is_tuple: bool = False) -> str:
    """Exact Float64 weighted CDF quantiles from a ``Map(UInt16, Float64)`` or ``Tuple(Array(UInt16), Array(Float64))`` alias."""
    q_list = ", ".join(str(q) for q in quantiles)
    zip_expr = (
        f"arrayZip({map_alias}.1, {map_alias}.2)"
        if is_tuple
        else f"arrayZip(mapKeys({map_alias}), mapValues({map_alias}))"
    )
    pairs = f"arraySort(x -> x.1, {zip_expr})"
    cum = f"arrayCumSum(x -> x.2, {pairs})"
    tot = f"arraySum(x -> x.2, {pairs})"
    return (
        f"if({tot} > 0, "
        "arrayMap(k -> if(k = 0, 0.0, 100.0 * pow(600000.0, (toFloat64(k) - 256.0 + 0.5) / 672.0)), "
        f"arrayMap(q -> arrayFirst((p, c) -> c >= q * {tot}, {pairs}, {cum}).1, [{q_list}])), "
        "CAST([], 'Array(Float64)'))"
    )


def _exact_hist_median_sql(map_alias: str, *, empty_expr: str = "CAST(NULL, 'Nullable(Float64)')") -> str:
    tot = f"arraySum(mapValues({map_alias}))"
    return f"if({tot} > 0, arrayElement({_exact_hist_cdf_sql(map_alias, (0.5,))}, 1), {empty_expr})"


_BLAKE2B_IV: tuple[int, ...] = (
    0x6A09E667F3BCC908,
    0xBB67AE8584CAA73B,
    0x3C6EF372FE94F82B,
    0xA54FF53A5F1D36F1,
    0x510E527FADE682D1,
    0x9B05688C2B3E6C1F,
    0x1F83D9ABFB41BD6B,
    0x5BE0CD19137E2179,
)
_BLAKE2B_SIGMA: tuple[tuple[int, ...], ...] = (
    (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15),
    (14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3),
    (11, 8, 12, 0, 5, 2, 15, 13, 10, 14, 3, 6, 7, 1, 9, 4),
    (7, 9, 3, 1, 13, 12, 11, 14, 2, 6, 5, 10, 4, 0, 15, 8),
    (9, 0, 5, 7, 2, 4, 10, 15, 14, 1, 11, 12, 6, 8, 3, 13),
    (2, 12, 6, 10, 0, 11, 8, 3, 4, 13, 7, 5, 15, 14, 1, 9),
    (12, 5, 1, 15, 14, 13, 4, 10, 0, 7, 6, 3, 9, 2, 8, 11),
    (13, 11, 7, 14, 12, 1, 3, 9, 5, 0, 15, 4, 8, 6, 2, 10),
    (6, 15, 14, 9, 11, 3, 0, 8, 12, 2, 13, 7, 1, 4, 10, 5),
    (10, 2, 8, 4, 7, 6, 1, 5, 15, 11, 9, 14, 3, 12, 13, 0),
    (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15),
    (14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3),
)


def _ch_ssa(name: str, expr: str, body: str) -> str:
    return f"arrayMap({name} -> {body}, [{expr}])[1]"


def _build_blake2b_64_be_template() -> str:
    # ClickHouse has no built-in BLAKE2b(digest_size=8), while cmcd_session_minute.sid_h uses blake2b_64_be.
    sched: list[str] = []
    for r in _BLAKE2B_SIGMA:
        sched.append(f"(0,{r[0] + 1},{r[2] + 1},{r[4] + 1},{r[6] + 1},{r[1] + 1},{r[3] + 1},{r[5] + 1},{r[7] + 1})")
        sched.append(
            f"(1,{r[8] + 1},{r[10] + 1},{r[12] + 1},{r[14] + 1},{r[9] + 1},{r[11] + 1},{r[13] + 1},{r[15] + 1})"
        )
    g_body = _ch_ssa(
        "a1",
        "t.1 + t.2 + t.5",
        _ch_ssa(
            "d1",
            "bitRotateRight(bitXor(t.4, a1), 32)",
            _ch_ssa(
                "c1",
                "t.3 + d1",
                _ch_ssa(
                    "b1",
                    "bitRotateRight(bitXor(t.2, c1), 24)",
                    _ch_ssa(
                        "a2",
                        "a1 + b1 + t.6",
                        _ch_ssa(
                            "d2",
                            "bitRotateRight(bitXor(d1, a2), 16)",
                            _ch_ssa("c2", "c1 + d2", "(a2, bitRotateRight(bitXor(b1, c2), 63), c2, d2)"),
                        ),
                    ),
                ),
            ),
        ),
    )
    step_fn = (
        "((st, r) -> "
        + _ch_ssa(
            "g",
            f"arrayMap(t -> {g_body}, arrayZip("
            "st.1, "
            "if(r.1 = 1, [st.2[2], st.2[3], st.2[4], st.2[1]], st.2), "
            "if(r.1 = 1, [st.3[3], st.3[4], st.3[1], st.3[2]], st.3), "
            "if(r.1 = 1, [st.4[4], st.4[1], st.4[2], st.4[3]], st.4), "
            "[st.5[r.2], st.5[r.3], st.5[r.4], st.5[r.5]], "
            "[st.5[r.6], st.5[r.7], st.5[r.8], st.5[r.9]]"
            "))",
            "(arrayMap(x -> x.1, g), "
            "if(r.1 = 1, [g[4].2, g[1].2, g[2].2, g[3].2], arrayMap(x -> x.2, g)), "
            "if(r.1 = 1, [g[3].3, g[4].3, g[1].3, g[2].3], arrayMap(x -> x.3, g)), "
            "if(r.1 = 1, [g[2].4, g[3].4, g[4].4, g[1].4], arrayMap(x -> x.4, g)), "
            "st.5)",
        )
        + ")"
    )
    iv_h = (_BLAKE2B_IV[0] ^ 0x01010008, *_BLAKE2B_IV[1:])
    iv_h_sql = ",".join(f"toUInt64({x})" for x in iv_h)
    iv_lo_sql = ",".join(f"toUInt64({x})" for x in _BLAKE2B_IV[:4])
    m_sql = (
        "arrayMap(j -> reinterpretAsUInt64("
        "substring(concat(substring(__COL__, bi * 128 + 1, 128), repeat(char(0), 128)), j * 8 + 1, 8)), "
        "[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15])"
    )
    n_blocks = "greatest(1, intDiv(length(__COL__) + 127, 128))"
    t_lo = f"bitXor(toUInt64({_BLAKE2B_IV[4]}), toUInt64(if(bi + 1 = {n_blocks}, length(__COL__), (bi + 1) * 128)))"
    f0 = f"bitXor(toUInt64({_BLAKE2B_IV[6]}), toUInt64(if(bi + 1 = {n_blocks}, 18446744073709551615, 0)))"
    return (
        "byteSwap(arrayFold((h, bi) -> "
        "arrayMap(stf -> arrayMap(k -> "
        "bitXor(bitXor(h[k], if(k <= 4, stf.1[k], stf.2[k - 4])), if(k <= 4, stf.3[k], stf.4[k - 4])), "
        "[1,2,3,4,5,6,7,8]), "
        f"[arrayFold({step_fn}, [{','.join(sched)}], "
        f"([h[1], h[2], h[3], h[4]], [h[5], h[6], h[7], h[8]], [{iv_lo_sql}], "
        f"[{t_lo}, toUInt64({_BLAKE2B_IV[5]}), {f0}, toUInt64({_BLAKE2B_IV[7]})], {m_sql}))]"
        f")[1], range(0, {n_blocks}), [{iv_h_sql}])[1])"
    )


_BLAKE2B_64_BE_TEMPLATE = _build_blake2b_64_be_template()


def _blake2b_64_be_sql(col: str) -> str:
    return _BLAKE2B_64_BE_TEMPLATE.replace("__COL__", col)


def _exact_hist_median_from_maps(maps: Sequence[Mapping[Any, Any] | None]) -> float | None:
    merged: dict[int, float] = {}
    for hist in maps:
        if not isinstance(hist, Mapping):
            continue
        for raw_k, raw_v in hist.items():
            try:
                slot = int(raw_k)
                weight = float(raw_v)
            except (TypeError, ValueError):
                continue
            if weight != 0.0 and math.isfinite(weight):
                merged[slot] = merged.get(slot, 0.0) + weight
    if not merged:
        return None
    total = sum(merged.values())
    if not (total > 0.0 and math.isfinite(total)):
        return None
    target = 0.5 * total
    cum = 0.0
    for slot in sorted(merged):
        cum += merged[slot]
        if cum >= target:
            if slot == 0:
                return 0.0
            val = 100.0 * math.pow(600000.0, (float(slot) - 256.0 + 0.5) / 672.0)
            return val if math.isfinite(val) else None
    return None


def _edge_ladder_mask_sql() -> str:
    tier_expr = "multiIf(br < 1000, 1, br < 2500, 2, br < 5000, 3, br < 10000, 4, 5)"
    return (
        "toUInt16(groupBitOr(if(br IS NOT NULL AND br > 0 AND (ot = 'v' OR ot = ''), "
        f"bitShiftLeft(toUInt16(1), toUInt16({tier_expr} + if(ot = 'v', -1, 4))), toUInt16(0))))"
    )


def _cmcd_gated_col(col: str, *, alias: str | None = None, is_float: bool = False) -> str:
    old_expr = col if is_float else f"toFloat64({col})"
    expr = f"if(semantic_version >= {CMCD_ROLLUP_SEMANTIC_VERSION}, w_{col}, {old_expr})"
    return f"{expr} AS {alias}" if alias else expr


def _cmcd_gated_hist(col: str, *, alias: str | None = None) -> str:
    expr = f"if(semantic_version >= {CMCD_ROLLUP_SEMANTIC_VERSION}, w_{col}, CAST({col}, 'Map(UInt16, Float64)'))"
    return f"{expr} AS {alias}" if alias else expr


def _rollup_where(domain: str, *, sem_ver_filter: bool = True) -> str:
    clauses = [
        "service_id={service_id:String}",
        "publication_state='visible'",
        visible_rollup_publication_fence_sql(domain),
        "bucket_start >= {start:DateTime64(3)}",
        "bucket_start < {end:DateTime64(3)}",
    ]
    if sem_ver_filter:
        clauses.append(f"semantic_version IN ({_CMCD_MIN_SUPPORTED_SEMANTIC_VERSION}, {{sem_ver:UInt8}})")
    return " AND ".join(clauses)


def _coverage_sql(
    *,
    include_visibility: bool = True,
    session_hourly_plan: _CmcdSessionHourlyPlan | None = None,
) -> str:
    agg_table = request_aggregates_read_table()
    agg_where = (
        f"service_id={{service_id:String}} AND {visible_publication_fence_sql('request_aggregate')} "
        "AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)}"
    )
    uncovered_cond = "has_agg = 1 AND has_sum = 0"
    missing_dim_cond = (
        "has_sum = 1 AND (bitAnd(m_pres, {dims_mask:UInt32}) != 0 OR m_ot_empty_br_sum > 0) AND has_dim = 0"
    )
    missing_sess_cond = "has_sum = 1 AND m_events > 0 AND bitAnd(m_pres, {missing_sid_bit:UInt32}) = 0 AND has_sess = 0"
    select_cols = [
        "sum(m_events) AS events",
        "groupBitOr(m_pres) AS presence_bits",
        "countIf(has_sum = 0 AND (has_dim = 1 OR has_sess = 1)) AS orphan_minutes",
        f"countIf({uncovered_cond}) AS uncovered_minutes",
        "sum(m_bad_ver) AS bad_ver",
        f"countIf({missing_dim_cond}) AS missing_dim_minutes",
        f"countIf({missing_sess_cond}) AS missing_session_minutes",
        f"arraySort(groupArrayIf({MAX_GAP_MINUTES})(toUInt32(toUnixTimestamp(bucket_start)), {uncovered_cond})) AS uncovered_buckets",
        f"arraySort(groupArrayIf({MAX_GAP_MINUTES})(toUInt32(toUnixTimestamp(bucket_start)), {missing_dim_cond})) AS missing_dim_buckets",
        f"arraySort(groupArrayIf({MAX_GAP_MINUTES})(toUInt32(toUnixTimestamp(bucket_start)), {missing_sess_cond})) AS missing_sess_buckets",
    ]
    time_where = "service_id={service_id:String} AND bucket_start >= {start:DateTime64(3)} AND bucket_start < {end:DateTime64(3)}"
    if include_visibility:
        sum_fence = visible_rollup_publication_fence_sql("cmcd_summary")
        dim_fence = visible_rollup_publication_fence_sql("cmcd_dims")
        sess_fence = visible_rollup_publication_fence_sql("cmcd_session_minute")
        select_cols.extend(
            [
                "sum(m_s_unf) AS s_unfenced",
                "sum(m_d_unf) AS d_unfenced",
                "sum(m_m_unf) AS m_unfenced",
            ]
        )
        outer_unf_agg = ", sum(s_unf) AS m_s_unf, sum(d_unf) AS m_d_unf, sum(m_unf) AS m_m_unf"
        sum_branch = f"""
                SELECT
                    bucket_start,
                    sumIf(events, is_vis) AS ev,
                    groupBitOrIf(presence_bits, is_vis) AS pres,
                    sumIf({_cmcd_gated_col("br_sum", is_float=True)}, is_vis AND ot = '') AS ot_empty_br_sum,
                    toUInt8(countIf(is_vis) > 0) AS has_sum,
                    toUInt8(0) AS has_dim,
                    toUInt8(0) AS has_sess,
                    toUInt8(0) AS has_agg,
                    countIf(is_vis AND semantic_version NOT IN ({_CMCD_MIN_SUPPORTED_SEMANTIC_VERSION}, {{sem_ver:UInt8}})) AS bad_ver,
                    countIf(NOT is_vis) AS s_unf,
                    toUInt64(0) AS d_unf,
                    toUInt64(0) AS m_unf
                FROM (
                    SELECT bucket_start, ot, semantic_version, events, presence_bits, br_sum, w_br_sum,
                        toUInt8(publication_state='visible' AND {sum_fence}) AS is_vis
                    FROM {CMCD_SUMMARY_TABLE}
                    WHERE {time_where}
                )
                GROUP BY bucket_start"""
        dim_branch = f"""
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(countIf(is_vis) > 0), toUInt8(0), toUInt8(0),
                    countIf(is_vis AND semantic_version NOT IN ({_CMCD_MIN_SUPPORTED_SEMANTIC_VERSION}, {{sem_ver:UInt8}})),
                    toUInt64(0), countIf(NOT is_vis), toUInt64(0)
                FROM (
                    SELECT bucket_start, semantic_version,
                        toUInt8(publication_state='visible' AND {dim_fence}) AS is_vis
                    FROM {CMCD_DIMS_TABLE}
                    WHERE {time_where}
                )
                GROUP BY bucket_start"""
        sess_core_branch = (
            f"""
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(0), toUInt8(1), toUInt8(0),
                    toUInt64(0),
                    toUInt64(0), toUInt64(0), toUInt64(0)
                FROM {CMCD_SESSION_CORE_MINUTE_V1_TABLE}
                WHERE service_id={{service_id:String}}
                    AND {_cmcd_core_bounds_sql(session_hourly_plan)}
                    AND {_cmcd_hourly_pairs_cond_sql("toStartOfHour(bucket_start)", session_hourly_plan.core_clean_pairs)}
                GROUP BY bucket_start"""
            if session_hourly_plan is not None and session_hourly_plan.core_clean_pairs
            else ""
        )
        if (
            session_hourly_plan is not None
            and session_hourly_plan.core_clean_pairs
            and not session_hourly_plan.core_minute_spans
        ):
            sess_branch = sess_core_branch
        else:
            sess_extra_where = (
                f" AND {pk_range_or_expr(session_hourly_plan.core_minute_spans, column='bucket_start')}"
                if session_hourly_plan is not None and session_hourly_plan.core_clean_pairs
                else ""
            )
            sess_raw_branch = f"""
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(0), toUInt8(countIf(is_vis) > 0), toUInt8(0),
                    countIf(is_vis AND semantic_version NOT IN ({_CMCD_MIN_SUPPORTED_SEMANTIC_VERSION}, {{sem_ver:UInt8}})),
                    toUInt64(0), toUInt64(0), countIf(NOT is_vis)
                FROM (
                    SELECT bucket_start, semantic_version,
                        toUInt8(publication_state='visible' AND {sess_fence}) AS is_vis
                    FROM {CMCD_SESSION_MINUTE_TABLE}
                    WHERE {time_where}{sess_extra_where}
                )
                GROUP BY bucket_start"""
            sess_branch = (
                f"{sess_core_branch}\n                UNION ALL{sess_raw_branch}"
                if sess_core_branch
                else sess_raw_branch
            )
        agg_unf_cols = ", toUInt64(0), toUInt64(0), toUInt64(0)"
    else:
        sum_where = _rollup_where("cmcd_summary", sem_ver_filter=False)
        dim_where = _rollup_where("cmcd_dims", sem_ver_filter=False)
        sess_where = _rollup_where("cmcd_session_minute", sem_ver_filter=False)
        outer_unf_agg = ""
        sum_branch = f"""
                SELECT
                    bucket_start,
                    sum(events) AS ev,
                    groupBitOr(presence_bits) AS pres,
                    sumIf({_cmcd_gated_col("br_sum", is_float=True)}, ot = '') AS ot_empty_br_sum,
                    toUInt8(1) AS has_sum,
                    toUInt8(0) AS has_dim,
                    toUInt8(0) AS has_sess,
                    toUInt8(0) AS has_agg,
                    countIf(semantic_version NOT IN ({_CMCD_MIN_SUPPORTED_SEMANTIC_VERSION}, {{sem_ver:UInt8}})) AS bad_ver
                FROM {CMCD_SUMMARY_TABLE}
                WHERE {sum_where}
                GROUP BY bucket_start"""
        dim_branch = f"""
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(1), toUInt8(0), toUInt8(0),
                    countIf(semantic_version NOT IN ({_CMCD_MIN_SUPPORTED_SEMANTIC_VERSION}, {{sem_ver:UInt8}}))
                FROM {CMCD_DIMS_TABLE}
                WHERE {dim_where}
                GROUP BY bucket_start"""
        sess_core_branch = (
            f"""
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(0), toUInt8(1), toUInt8(0),
                    toUInt64(0)
                FROM {CMCD_SESSION_CORE_MINUTE_V1_TABLE}
                WHERE service_id={{service_id:String}}
                    AND {_cmcd_core_bounds_sql(session_hourly_plan)}
                    AND {_cmcd_hourly_pairs_cond_sql("toStartOfHour(bucket_start)", session_hourly_plan.core_clean_pairs)}
                GROUP BY bucket_start"""
            if session_hourly_plan is not None and session_hourly_plan.core_clean_pairs
            else ""
        )
        if (
            session_hourly_plan is not None
            and session_hourly_plan.core_clean_pairs
            and not session_hourly_plan.core_minute_spans
        ):
            sess_branch = sess_core_branch
        else:
            sess_extra_where = (
                f" AND {pk_range_or_expr(session_hourly_plan.core_minute_spans, column='bucket_start')}"
                if session_hourly_plan is not None and session_hourly_plan.core_clean_pairs
                else ""
            )
            sess_raw_branch = f"""
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(0), toUInt8(1), toUInt8(0),
                    countIf(semantic_version NOT IN ({_CMCD_MIN_SUPPORTED_SEMANTIC_VERSION}, {{sem_ver:UInt8}}))
                FROM {CMCD_SESSION_MINUTE_TABLE}
                WHERE {sess_where}{sess_extra_where}
                GROUP BY bucket_start"""
            sess_branch = (
                f"{sess_core_branch}\n                UNION ALL{sess_raw_branch}"
                if sess_core_branch
                else sess_raw_branch
            )
        agg_unf_cols = ""
    return f"""
        /* cmcd_rollup:coverage */
        SELECT
            {", ".join(select_cols)}
        FROM (
            SELECT
                bucket_start,
                sum(ev) AS m_events,
                groupBitOr(pres) AS m_pres,
                sum(ot_empty_br_sum) AS m_ot_empty_br_sum,
                max(has_sum) AS has_sum,
                max(has_dim) AS has_dim,
                max(has_sess) AS has_sess,
                max(has_agg) AS has_agg,
                sum(bad_ver) AS m_bad_ver{outer_unf_agg}
            FROM ({sum_branch}
                UNION ALL{dim_branch}
                UNION ALL{sess_branch}
                UNION ALL
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(0), toUInt8(0), toUInt8(1),
                    toUInt64(0){agg_unf_cols}
                FROM {agg_table}
                WHERE {agg_where} AND dimension = 'status'
                GROUP BY bucket_start
            )
            GROUP BY bucket_start
        )
    """


def _safe_ratio(num: Any, den: Any) -> float | None:
    count = float(den or 0.0)
    if count <= 0.0:
        return None
    val = float(num or 0.0) / count
    return val if math.isfinite(val) else None


def _q_item(row: Mapping[str, Any], col: str, index: int) -> float | None:
    vals = row.get(col)
    if not isinstance(vals, (list, tuple)) or index >= len(vals):
        return None
    item = vals[index]
    if item is None:
        return None
    try:
        parsed = float(item)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _scalar_float(val: Any) -> float | None:
    if val is None:
        return None
    try:
        parsed = float(val)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def _ineligible_window_reason(start: datetime, end: datetime, bucket_seconds: int) -> str | None:
    if start >= end:
        return "invalid_window"
    # Whole-minute alignment check for callers that cannot stitch sub-minute edges via SQL BLAKE2b.
    if start.second or start.microsecond or end.second or end.microsecond:
        return "unaligned_window"
    if bucket_seconds < 60 or bucket_seconds % 60 != 0:
        return "invalid_bucket_seconds"
    return None


def _eligible_window(start: datetime, end: datetime, bucket_seconds: int) -> bool:
    return _ineligible_window_reason(start, end, bucket_seconds) is None


def _parse_gap_minutes(
    raw_buckets: Any, expected_count: int, start: datetime, end: datetime
) -> tuple[datetime, ...] | None:
    if expected_count == 0:
        return ()
    window_minutes = int((end - start).total_seconds() // 60)
    if expected_count < 0 or expected_count > MAX_GAP_MINUTES or expected_count * 2 > window_minutes:
        return None
    if not isinstance(raw_buckets, list) or len(raw_buckets) != expected_count:
        return None
    parsed: list[datetime] = []
    for raw in raw_buckets:
        if isinstance(raw, bool) or not isinstance(raw, int):
            return None
        dt = datetime.fromtimestamp(raw, UTC)
        if dt.second != 0 or dt.microsecond != 0 or not (start <= dt < end):
            return None
        parsed.append(dt)
    unique = sorted(set(parsed))
    if len(unique) != expected_count:
        return None
    return tuple(unique)


def _minutes_to_spans(minutes: Sequence[datetime]) -> tuple[tuple[datetime, datetime], ...]:
    one_min = timedelta(minutes=1)
    spans: list[tuple[datetime, datetime]] = []
    for dt in sorted(set(minutes)):
        if spans and spans[-1][1] == dt:
            spans[-1] = (spans[-1][0], dt + one_min)
        else:
            spans.append((dt, dt + one_min))
    return tuple(spans)


def _spans_to_minutes(spans: Sequence[tuple[datetime, datetime]]) -> tuple[datetime, ...]:
    one_min = timedelta(minutes=1)
    minutes: list[datetime] = []
    for lo, hi in spans:
        cur = lo
        while cur < hi:
            minutes.append(cur)
            cur += one_min
    return tuple(sorted(set(minutes)))


def _split_probe_spans(
    spans: Sequence[tuple[datetime, datetime]],
) -> tuple[tuple[datetime, ...], tuple[tuple[datetime, datetime], ...]]:
    one_min = timedelta(minutes=1)
    whole_minutes: list[datetime] = []
    sub_spans: list[tuple[datetime, datetime]] = []
    for lo, hi in spans:
        if lo >= hi:
            continue
        if lo.second == 0 and lo.microsecond == 0 and hi.second == 0 and hi.microsecond == 0:
            cur = lo
            while cur < hi:
                whole_minutes.append(cur)
                cur += one_min
        else:
            sub_spans.append((lo, hi))
    return tuple(sorted(set(whole_minutes))), tuple(sub_spans)


def _minute_in_pred_sql(col: str, minutes: Sequence[datetime]) -> str:
    lits = ", ".join(f"toDateTime('{m:%Y-%m-%d %H:%M:%S}', 'UTC')" for m in minutes)
    return f"toStartOfMinute({col}) IN ({lits})"


def _parse_gap_spans(
    raw_buckets: Any,
    expected_count: int,
    start: datetime,
    end: datetime,
    *,
    max_spans: int | None = MAX_GAP_SPANS,
) -> tuple[tuple[datetime, datetime], ...] | None:
    unique = _parse_gap_minutes(raw_buckets, expected_count, start, end)
    if unique is None:
        return None
    spans = _minutes_to_spans(unique)
    if max_spans is not None and len(spans) > max_spans:
        return None
    return spans


def _merge_spans(
    spans_a: Sequence[tuple[datetime, datetime]],
    spans_b: Sequence[tuple[datetime, datetime]],
) -> tuple[tuple[datetime, datetime], ...]:
    items = sorted((*spans_a, *spans_b), key=lambda pair: (pair[0], pair[1]))
    merged: list[tuple[datetime, datetime]] = []
    for lo, hi in items:
        if lo >= hi:
            continue
        if merged and merged[-1][1] >= lo:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
        else:
            merged.append((lo, hi))
    return tuple(merged)


def _span_minutes(spans: Sequence[tuple[datetime, datetime]]) -> int:
    return sum(int((hi - lo).total_seconds() // 60) for lo, hi in spans)


_NON_SESSION_SECTIONS = frozenset({"buffer_health_ts", "bitrate_ts", "throughput_ts", "startup_ts", "object_type_dist"})


def _format_dt64_ms(dt: datetime) -> str:
    utc = dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    return utc.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def _span_pred_sql(col: str, spans: Sequence[tuple[datetime, datetime]], *, dt64: bool = False) -> str:
    if dt64:
        preds = [
            f"({col} >= toDateTime64('{_format_dt64_ms(lo)}', 3, 'UTC') "
            f"AND {col} < toDateTime64('{_format_dt64_ms(hi)}', 3, 'UTC'))"
            for lo, hi in spans
        ]
    else:
        preds = [
            f"({col} >= toDateTime('{lo:%Y-%m-%d %H:%M:%S}', 'UTC') "
            f"AND {col} < toDateTime('{hi:%Y-%m-%d %H:%M:%S}', 'UTC'))"
            for lo, hi in spans
        ]
    return preds[0] if len(preds) == 1 else f"({' OR '.join(preds)})"


def _span_exclude_sql(col: str, spans: Sequence[tuple[datetime, datetime]]) -> str:
    return f" AND NOT {_span_pred_sql(col, spans)}" if spans else ""


def _span_bucket_ranges(
    spans: Sequence[tuple[datetime, datetime]],
    bucket_seconds: int,
    window_start: datetime,
    window_end: datetime,
) -> tuple[tuple[datetime, datetime], ...]:
    raw_ranges: list[tuple[datetime, datetime]] = []
    for lo, hi in spans:
        lo_epoch = int(lo.timestamp())
        hi_last_epoch = math.ceil(hi.timestamp()) - 1
        b_start_epoch = (lo_epoch // bucket_seconds) * bucket_seconds
        b_end_epoch = ((hi_last_epoch // bucket_seconds) + 1) * bucket_seconds
        b_start = max(datetime.fromtimestamp(b_start_epoch, UTC), window_start)
        b_end = min(datetime.fromtimestamp(b_end_epoch, UTC), window_end)
        if b_start < b_end:
            raw_ranges.append((b_start, b_end))
    return _merge_spans(raw_ranges, ())


def _bucket_epochs_in_spans(
    ranges: Sequence[tuple[datetime, datetime]],
    bucket_seconds: int,
) -> set[int]:
    epochs: set[int] = set()
    for lo, hi in ranges:
        cur = (int(lo.timestamp()) // bucket_seconds) * bucket_seconds
        end_epoch = int(hi.timestamp())
        while cur < end_epoch:
            epochs.add(cur)
            cur += bucket_seconds
    return epochs


def _merge_additive_rows(
    base: Mapping[str, Any],
    extra: Mapping[str, Any],
) -> dict[str, Any]:
    float_keys = (
        "events",
        "bs_true_cnt",
        "su_true_cnt",
        "br_cnt_v",
        "br_cnt_all",
        "bl_cnt_v",
        "bl_cnt_all",
        "util_cnt_v",
        "util_cnt_all",
        "br_sum_v",
        "br_sum_all",
        "bl_sum_v",
        "bl_sum_all",
        "util_sum_v",
        "util_sum_all",
    )
    merged = dict(base)
    for key in float_keys:
        if key in base or key in extra:
            merged[key] = float(base.get(key) or 0.0) + float(extra.get(key) or 0.0)
    return merged


def _merge_dim_rows(
    rollup_rows: Sequence[Mapping[str, Any]],
    gap_rows: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    if not gap_rows:
        return [dict(r) for r in rollup_rows]
    merged: dict[tuple[str, str], dict[str, Any]] = {}
    for row in (*rollup_rows, *gap_rows):
        dim = str(row.get("dimension") or "")
        val = str(row.get("value") or "")
        key = (dim, val)
        acc = merged.get(key)
        if acc is None:
            merged[key] = {
                "dimension": dim,
                "value": val,
                "request_count": float(row.get("request_count") or 0.0),
                "bs_true_cnt": float(row.get("bs_true_cnt") or 0.0),
                "br_sum": float(row.get("br_sum") or 0.0),
                "br_cnt": float(row.get("br_cnt") or 0.0),
            }
        else:
            acc["request_count"] += float(row.get("request_count") or 0.0)
            acc["bs_true_cnt"] += float(row.get("bs_true_cnt") or 0.0)
            acc["br_sum"] += float(row.get("br_sum") or 0.0)
            acc["br_cnt"] += float(row.get("br_cnt") or 0.0)
    return list(merged.values())


def _log_cmcd_rollup(
    service_id: str,
    reason: str,
    start: datetime,
    end: datetime,
    *,
    bucket_seconds: int,
    failed: Iterable[str] = (),
    events: int | None = None,
    presence_bits: int | None = None,
    s_unfenced: int | None = None,
    d_unfenced: int | None = None,
    m_unfenced: int | None = None,
    orphan_minutes: int | None = None,
    uncovered_minutes: int | None = None,
    bad_ver: int | None = None,
    missing_dim_minutes: int | None = None,
    missing_session_minutes: int | None = None,
    gap_spans: Sequence[tuple[datetime, datetime]] = (),
    raw_sections: Iterable[str] = (),
) -> None:
    logger.info(
        "cmcd_rollup service=%s reason=%s window=%s..%s bucket_seconds=%d failed=%s "
        "events=%s presence_bits=%s s_unfenced=%s d_unfenced=%s m_unfenced=%s "
        "orphan_minutes=%s uncovered_minutes=%s bad_ver=%s "
        "missing_dim_minutes=%s missing_session_minutes=%s gap_spans=%s raw_sections=%s",
        service_id,
        reason,
        start.isoformat(),
        end.isoformat(),
        bucket_seconds,
        list(failed),
        events,
        presence_bits,
        s_unfenced,
        d_unfenced,
        m_unfenced,
        orphan_minutes,
        uncovered_minutes,
        bad_ver,
        missing_dim_minutes,
        missing_session_minutes,
        [[lo.isoformat(), hi.isoformat()] for lo, hi in gap_spans],
        list(raw_sections),
    )


def try_cmcd_rollup_aggregates(
    service: HighScaleService,
    req: CmcdRequest,
    start: datetime,
    end: datetime,
    sections: set[Any] | None,
    *,
    cmcd_available: bool,
    trace: HighScaleSections,
    format_bucket_ts: Callable[[Any], str],
    pad_fn: Callable[
        [datetime, datetime, int, dict[str, dict[str, Any]], dict[str, Any]],
        list[dict[str, Any]],
    ],
    round_fn: Callable[[Any], float | None],
    sessions_ts_fn: Callable[[Iterable[dict[str, Any]], Mapping[str, int]], dict[str, dict[str, Any]]],
    asn_names_fn: Callable[[str, list[int]], dict[int, str]],
    duration_buckets: Mapping[int, str],
    bitrate_ladder_tiers: Mapping[int, str],
    raw_top_content_fn: Callable[[bool], list[dict[str, Any]]] | None = None,
    raw_gap_probe_fn: Callable[[tuple[tuple[datetime, datetime], ...]], dict[str, Any]] | None = None,
    raw_gap_summary_fn: Callable[..., dict[str, Any]] | None = None,
    raw_gap_quantiles_fn: (
        Callable[
            [tuple[tuple[datetime, datetime], ...], bool, dict[str, bool], int],
            list[dict[str, Any]],
        ]
        | None
    ) = None,
    raw_gap_dims_fn: (Callable[[tuple[tuple[datetime, datetime], ...], list[str]], list[dict[str, Any]]] | None) = None,
    raw_non_additive_fn: Callable[[set[str]], dict[str, Any]] | None = None,
    raw_gap_sessions_sql_fn: (Callable[[tuple[tuple[datetime, datetime], ...], Sequence[str]], str] | None) = None,
) -> dict[str, Any] | None:
    """Serve unfiltered CMCD aggregates from rollups, stitching raw edges for sub-minute windows."""
    from backend.high_scale.value_rollup import split_minute_window

    bucket_seconds = int(req.bucket_seconds)
    gap_callbacks_ok = (
        raw_gap_probe_fn is not None
        and raw_gap_summary_fn is not None
        and raw_gap_quantiles_fn is not None
        and raw_gap_dims_fn is not None
        and raw_non_additive_fn is not None
    )
    orig_start, orig_end = start, end
    int_start, int_end, edge_spans = split_minute_window(orig_start, orig_end)
    if orig_start >= orig_end:
        ineligible_reason: str | None = "invalid_window"
    elif bucket_seconds < 60 or bucket_seconds % 60 != 0:
        ineligible_reason = "invalid_bucket_seconds"
    elif edge_spans and (
        int_start >= int_end
        or not gap_callbacks_ok
        or (raw_gap_sessions_sql_fn is None and sections is not None and not (_NON_SESSION_SECTIONS & sections))
    ):
        ineligible_reason = "unaligned_window"
    else:
        ineligible_reason = None
    if ineligible_reason is not None:
        _log_cmcd_rollup(
            service.service_id,
            ineligible_reason,
            orig_start,
            orig_end,
            bucket_seconds=bucket_seconds,
            failed=[ineligible_reason],
        )
        return None
    rollup_start, rollup_end = int_start, int_end

    execute = service.client.execute
    params: dict[str, Any] = {
        "service_id": service.service_id,
        "start": rollup_start,
        "end": rollup_end,
        "bucket_seconds": bucket_seconds,
        "top_n": int(req.top_n),
        "sem_ver": CMCD_ROLLUP_SEMANTIC_VERSION,
        "dims_mask": _DIMS_REQUIRED_MASK,
        "missing_sid_bit": PRES_MISSING_SID,
    }
    vis_key = (
        service.service_id,
        client_cache_token(service.client),
        normalize_cache_bound(rollup_start),
        normalize_cache_bound(rollup_end),
    )
    cached_vis = _visibility_cache.get(vis_key)
    if cached_vis is False:
        _log_cmcd_rollup(
            service.service_id,
            "unfenced_cached",
            start,
            end,
            bucket_seconds=bucket_seconds,
            failed=["visibility_cache"],
        )
        return None
    session_hourly_plan = _resolve_cmcd_session_hourly_plan(
        service.client, service.service_id, rollup_start, rollup_end
    )
    include_visibility = cached_vis is None
    cov_rows = trace.run(
        "rollup_coverage",
        lambda: execute(
            _coverage_sql(include_visibility=include_visibility, session_hourly_plan=session_hourly_plan),
            params,
        ),
        source="projection",
        activity="overhead",
    )
    if not cov_rows:
        _log_cmcd_rollup(
            service.service_id,
            "empty_coverage",
            start,
            end,
            bucket_seconds=bucket_seconds,
            failed=["cov_rows"],
        )
        return None
    cov = cov_rows[0]
    s_unfenced = int(cov.get("s_unfenced") or 0) if include_visibility else None
    d_unfenced = int(cov.get("d_unfenced") or 0) if include_visibility else None
    m_unfenced = int(cov.get("m_unfenced") or 0) if include_visibility else None
    cov_fields = (
        "orphan_minutes",
        "uncovered_minutes",
        "bad_ver",
        "missing_dim_minutes",
        "missing_session_minutes",
    )
    cov_counts = {k: int(cov.get(k) or 0) for k in cov_fields}
    failed_cov = [k for k in cov_fields if cov_counts[k] != 0]
    events = int(cov.get("events") or 0)
    pres = int(cov.get("presence_bits") or 0)
    failed_vis: list[str] = []
    if include_visibility:
        failed_vis = [k for k in ("s_unfenced", "d_unfenced", "m_unfenced") if int(cov.get(k) or 0) != 0]
        if not failed_vis:
            _visibility_cache[vis_key] = True
        elif events <= 0:
            _visibility_cache[vis_key] = False
            _log_cmcd_rollup(
                service.service_id,
                "unfenced_rows",
                start,
                end,
                bucket_seconds=bucket_seconds,
                failed=failed_vis,
                s_unfenced=s_unfenced,
                d_unfenced=d_unfenced,
                m_unfenced=m_unfenced,
            )
            return None
        else:
            # Keep re-checking visibility while unfenced rows remain; every rollup read already applies the batch fence.
            _visibility_cache.pop(vis_key, None)
    hard_failed = [k for k in ("orphan_minutes", "bad_ver") if cov_counts[k] != 0]
    if hard_failed:
        _log_cmcd_rollup(
            service.service_id,
            "coverage_incomplete",
            start,
            end,
            bucket_seconds=bucket_seconds,
            failed=failed_cov,
            events=events,
            presence_bits=pres,
            s_unfenced=s_unfenced,
            d_unfenced=d_unfenced,
            m_unfenced=m_unfenced,
            orphan_minutes=cov_counts["orphan_minutes"],
            uncovered_minutes=cov_counts["uncovered_minutes"],
            bad_ver=cov_counts["bad_ver"],
            missing_dim_minutes=cov_counts["missing_dim_minutes"],
            missing_session_minutes=cov_counts["missing_session_minutes"],
        )
        return None
    gap_fields = ("uncovered_minutes", "missing_dim_minutes", "missing_session_minutes")
    failed_gap = [k for k in gap_fields if cov_counts[k] != 0]
    interior_uncovered_spans: tuple[tuple[datetime, datetime], ...] = ()
    uncovered_spans: tuple[tuple[datetime, datetime], ...] = ()
    missing_dim_spans: tuple[tuple[datetime, datetime], ...] = ()
    missing_sess_spans: tuple[tuple[datetime, datetime], ...] = ()
    all_gap_spans: tuple[tuple[datetime, datetime], ...] = ()
    if failed_gap:
        bucket_keys = {
            "uncovered_minutes": "uncovered_buckets",
            "missing_dim_minutes": "missing_dim_buckets",
            "missing_session_minutes": "missing_sess_buckets",
        }
        if not gap_callbacks_ok or any(bucket_keys[k] not in cov for k in failed_gap):
            _log_cmcd_rollup(
                service.service_id,
                "coverage_incomplete",
                orig_start,
                orig_end,
                bucket_seconds=bucket_seconds,
                failed=failed_cov,
                events=events,
                presence_bits=pres,
                s_unfenced=s_unfenced,
                d_unfenced=d_unfenced,
                m_unfenced=m_unfenced,
                orphan_minutes=cov_counts["orphan_minutes"],
                uncovered_minutes=cov_counts["uncovered_minutes"],
                bad_ver=cov_counts["bad_ver"],
                missing_dim_minutes=cov_counts["missing_dim_minutes"],
                missing_session_minutes=cov_counts["missing_session_minutes"],
            )
            return None
        parsed_unc = _parse_gap_spans(
            cov.get("uncovered_buckets"),
            cov_counts["uncovered_minutes"],
            rollup_start,
            rollup_end,
            max_spans=None,
        )
        parsed_dim = _parse_gap_spans(
            cov.get("missing_dim_buckets"), cov_counts["missing_dim_minutes"], rollup_start, rollup_end
        )
        parsed_sess = _parse_gap_spans(
            cov.get("missing_sess_buckets"), cov_counts["missing_session_minutes"], rollup_start, rollup_end
        )
        window_minutes = int((rollup_end - rollup_start).total_seconds() // 60)
        if parsed_unc is None or parsed_dim is None or parsed_sess is None:
            _log_cmcd_rollup(
                service.service_id,
                "gap_limit_exceeded",
                orig_start,
                orig_end,
                bucket_seconds=bucket_seconds,
                failed=failed_gap,
                events=events,
                presence_bits=pres,
                s_unfenced=s_unfenced,
                d_unfenced=d_unfenced,
                m_unfenced=m_unfenced,
                orphan_minutes=cov_counts["orphan_minutes"],
                uncovered_minutes=cov_counts["uncovered_minutes"],
                bad_ver=cov_counts["bad_ver"],
                missing_dim_minutes=cov_counts["missing_dim_minutes"],
                missing_session_minutes=cov_counts["missing_session_minutes"],
            )
            return None
        interior_uncovered_spans = parsed_unc
        missing_dim_spans = parsed_dim
        missing_sess_spans = parsed_sess
        all_gap_spans = _merge_spans(_merge_spans(interior_uncovered_spans, missing_dim_spans), missing_sess_spans)
        total_gap_minutes = _span_minutes(all_gap_spans)
        known_gap_spans = _merge_spans(missing_dim_spans, missing_sess_spans)
        unc_minutes = _span_minutes(interior_uncovered_spans)
        if (
            total_gap_minutes > MAX_GAP_MINUTES
            or total_gap_minutes * 2 > window_minutes
            or len(known_gap_spans) > MAX_GAP_SPANS
            or (len(interior_uncovered_spans) > MAX_GAP_SPANS and unc_minutes > MAX_GAP_PROBE_MINUTES)
        ):
            _log_cmcd_rollup(
                service.service_id,
                "gap_limit_exceeded",
                orig_start,
                orig_end,
                bucket_seconds=bucket_seconds,
                failed=failed_gap,
                events=events,
                presence_bits=pres,
                s_unfenced=s_unfenced,
                d_unfenced=d_unfenced,
                m_unfenced=m_unfenced,
                orphan_minutes=cov_counts["orphan_minutes"],
                uncovered_minutes=cov_counts["uncovered_minutes"],
                bad_ver=cov_counts["bad_ver"],
                missing_dim_minutes=cov_counts["missing_dim_minutes"],
                missing_session_minutes=cov_counts["missing_session_minutes"],
                gap_spans=all_gap_spans,
            )
            return None

    uncovered_spans = _merge_spans(interior_uncovered_spans, edge_spans)
    all_gap_spans = _merge_spans(all_gap_spans, edge_spans)
    uncovered_has_events = False
    if uncovered_spans:
        if raw_gap_probe_fn is None:
            raise RuntimeError("raw_gap_probe_fn must be provided when uncovered_spans is non-empty")
        gap_probe = trace.run(
            "gap_probe",
            lambda: raw_gap_probe_fn(uncovered_spans),
            source="projected_fact",
            activity="overhead",
        )
        gap_events = int(gap_probe.get("events") or 0)
        if gap_events > 0:
            uncovered_has_events = True
            events += gap_events
            pres |= int(gap_probe.get("presence_bits") or 0)
            if "non_empty_minutes" in gap_probe and interior_uncovered_spans:
                probed_interior = set(_spans_to_minutes(interior_uncovered_spans))
                raw_non_empty = gap_probe.get("non_empty_minutes")
                non_empty_interior: list[datetime] = []
                if isinstance(raw_non_empty, (list, tuple, set)):
                    for item in raw_non_empty:
                        if isinstance(item, bool) or not isinstance(item, int):
                            continue
                        dt = datetime.fromtimestamp(item, UTC)
                        if dt in probed_interior:
                            non_empty_interior.append(dt)
                interior_uncovered_spans = _minutes_to_spans(non_empty_interior)
                if "edge_events" in gap_probe:
                    active_edge_spans = edge_spans if int(gap_probe.get("edge_events") or 0) > 0 else ()
                else:
                    active_edge_spans = edge_spans
                uncovered_spans = _merge_spans(interior_uncovered_spans, active_edge_spans)
            non_empty_known_spans = _merge_spans(
                _merge_spans(interior_uncovered_spans, missing_dim_spans), missing_sess_spans
            )
            all_gap_spans = _merge_spans(non_empty_known_spans, uncovered_spans)
            if len(non_empty_known_spans) > MAX_GAP_SPANS:
                _log_cmcd_rollup(
                    service.service_id,
                    "gap_limit_exceeded",
                    orig_start,
                    orig_end,
                    bucket_seconds=bucket_seconds,
                    failed=failed_gap,
                    events=events,
                    presence_bits=pres,
                    s_unfenced=s_unfenced,
                    d_unfenced=d_unfenced,
                    m_unfenced=m_unfenced,
                    orphan_minutes=cov_counts["orphan_minutes"],
                    uncovered_minutes=cov_counts["uncovered_minutes"],
                    bad_ver=cov_counts["bad_ver"],
                    missing_dim_minutes=cov_counts["missing_dim_minutes"],
                    missing_session_minutes=cov_counts["missing_session_minutes"],
                    gap_spans=all_gap_spans,
                )
                return None
        else:
            interior_uncovered_spans = ()
            uncovered_spans = ()

    dim_gap_spans = _merge_spans(uncovered_spans, missing_dim_spans)
    sess_gap_spans = _merge_spans(uncovered_spans, missing_sess_spans)
    sess_gap_active = bool(sess_gap_spans)
    edge_sess_stitch = bool(
        sess_gap_active
        and edge_spans
        and not interior_uncovered_spans
        and not missing_sess_spans
        and raw_gap_sessions_sql_fn is not None
    )
    sess_gap_raw = sess_gap_active and not edge_sess_stitch
    if failed_gap and not uncovered_has_events and not dim_gap_spans and not sess_gap_active:
        _log_cmcd_rollup(
            service.service_id,
            "gap_empty_served_from_rollup",
            start,
            end,
            bucket_seconds=bucket_seconds,
            failed=failed_gap,
            events=events,
            presence_bits=pres,
            s_unfenced=s_unfenced,
            d_unfenced=d_unfenced,
            m_unfenced=m_unfenced,
            orphan_minutes=cov_counts["orphan_minutes"],
            uncovered_minutes=cov_counts["uncovered_minutes"],
            bad_ver=cov_counts["bad_ver"],
            missing_dim_minutes=cov_counts["missing_dim_minutes"],
            missing_session_minutes=cov_counts["missing_session_minutes"],
            gap_spans=all_gap_spans,
        )

    if events <= 0:
        _log_cmcd_rollup(
            service.service_id,
            "no_events",
            start,
            end,
            bucket_seconds=bucket_seconds,
            failed=["events"],
            events=events,
            presence_bits=pres,
            s_unfenced=s_unfenced,
            d_unfenced=d_unfenced,
            m_unfenced=m_unfenced,
            orphan_minutes=cov_counts["orphan_minutes"],
            uncovered_minutes=cov_counts["uncovered_minutes"],
            bad_ver=cov_counts["bad_ver"],
            missing_dim_minutes=cov_counts["missing_dim_minutes"],
            missing_session_minutes=cov_counts["missing_session_minutes"],
        )
        return None
    sessions_known = not bool(pres & PRES_MISSING_SID)
    has = {
        "bl": bool(pres & PRES_BL),
        "br": bool(pres & PRES_BR),
        "bs": bool(pres & PRES_BS),
        "mtp": bool(pres & PRES_MTP),
        "ot": bool(pres & PRES_OT),
        "sf": bool(pres & PRES_SF),
        "st": bool(pres & PRES_ST),
        "su": bool(pres & PRES_SU),
        "tb": bool(pres & PRES_TB),
        "cid": bool(pres & PRES_CID),
    }
    has_country = bool(pres & PRES_COUNTRY)
    has_asn = bool(pres & PRES_ASN)
    has_video_filter = has["ot"]
    has_bs_effective = has["bs"] or has["bl"]

    def wanted(name: str) -> bool:
        return sections is None or name in sections

    want_overview = wanted("overview")
    req_ts = {
        "sessions_ts": wanted("sessions_ts"),
        "buffer_health_ts": wanted("buffer_health_ts"),
        "bitrate_ts": wanted("bitrate_ts"),
        "throughput_ts": wanted("throughput_ts"),
        "startup_ts": wanted("startup_ts"),
    }
    want_duration_dist = wanted("session_duration_dist")
    req_content = wanted("top_content")
    req_country = wanted("rebuffer_by_country")
    req_asn = wanted("rebuffer_by_asn")
    req_ot = wanted("object_type_dist")
    req_sf = wanted("streaming_format_dist")
    req_ladder = wanted("bitrate_ladder")
    req_st = wanted("stream_type_dist")

    # Raw cmcd.py top_content does not filter sid != '' — sid-less rows with cid != '' contribute
    # to avg_bitrate, avg_buffer_length, and session_count ordering. cmcd_session_minute drops all
    # sid='' rows at ingest (cmcd_rollup.rs), and v1 presence_bits ORs PRES_MISSING_SID and PRES_CID
    # independently, so top_content must read raw whenever both bits are set while unaffected
    # summary/dims sections can still come from rollups.
    defer_top_content = not sessions_known and req_content and has["cid"]
    need_summary = want_overview or any(
        req_ts[k] for k in ("buffer_health_ts", "bitrate_ts", "throughput_ts", "startup_ts")
    )
    dim_names: list[str] = []
    if req_ot and has["ot"]:
        dim_names.append("'ot'")
    if req_ladder and has["br"] and not (sess_gap_raw and sessions_known):
        dim_names.append("'ladder'")
    if req_st and has["st"] and not (sess_gap_raw and sessions_known):
        dim_names.append("'st'")

    stitch_overview_mtp = bool(edge_sess_stitch and uncovered_has_events and want_overview and has["mtp"])
    raw_non_additive_sections: set[str] = set()
    if sess_gap_raw and sessions_known:
        if want_overview:
            raw_non_additive_sections.add("overview")
        if req_ts["sessions_ts"]:
            raw_non_additive_sections.add("sessions_ts")
        if want_duration_dist:
            raw_non_additive_sections.add("session_duration_dist")
        if req_content and has["cid"]:
            raw_non_additive_sections.add("top_content")
        if req_country and has_country and has_bs_effective:
            raw_non_additive_sections.add("rebuffer_by_country")
        if req_asn and has_asn and has_bs_effective:
            raw_non_additive_sections.add("rebuffer_by_asn")
        if req_sf and has["sf"]:
            raw_non_additive_sections.add("streaming_format_dist")
        if req_ladder and has["br"]:
            raw_non_additive_sections.add("bitrate_ladder")
        if req_st and has["st"]:
            raw_non_additive_sections.add("stream_type_dist")
    elif uncovered_has_events and want_overview and has["mtp"] and not stitch_overview_mtp:
        raw_non_additive_sections.add("overview")

    if defer_top_content:
        if raw_top_content_fn is None or not (need_summary or dim_names):
            _log_cmcd_rollup(
                service.service_id,
                "missing_sid_with_cid",
                start,
                end,
                bucket_seconds=bucket_seconds,
                failed=["PRES_MISSING_SID", "PRES_CID", "top_content"],
                events=events,
                presence_bits=pres,
                s_unfenced=s_unfenced,
                d_unfenced=d_unfenced,
                m_unfenced=m_unfenced,
                orphan_minutes=cov_counts["orphan_minutes"],
                uncovered_minutes=cov_counts["uncovered_minutes"],
                bad_ver=cov_counts["bad_ver"],
                missing_dim_minutes=cov_counts["missing_dim_minutes"],
                missing_session_minutes=cov_counts["missing_session_minutes"],
                gap_spans=all_gap_spans,
                raw_sections=["top_content"],
            )
            return None
        _log_cmcd_rollup(
            service.service_id,
            "partial_top_content_raw",
            start,
            end,
            bucket_seconds=bucket_seconds,
            failed=["PRES_MISSING_SID", "PRES_CID", "top_content"],
            events=events,
            presence_bits=pres,
            s_unfenced=s_unfenced,
            d_unfenced=d_unfenced,
            m_unfenced=m_unfenced,
            orphan_minutes=cov_counts["orphan_minutes"],
            uncovered_minutes=cov_counts["uncovered_minutes"],
            bad_ver=cov_counts["bad_ver"],
            missing_dim_minutes=cov_counts["missing_dim_minutes"],
            missing_session_minutes=cov_counts["missing_session_minutes"],
            gap_spans=all_gap_spans,
            raw_sections=["top_content"],
        )

    if uncovered_has_events or dim_gap_spans or sess_gap_active:
        stitched_raw_sections = sorted(raw_non_additive_sections)
        if dim_gap_spans and dim_names:
            stitched_raw_sections.append("dims_gap")
        if edge_sess_stitch and sessions_known:
            stitched_raw_sections.append("sessions_edge")
        if uncovered_has_events and need_summary:
            stitched_raw_sections.append("summary_gap")
        _log_cmcd_rollup(
            service.service_id,
            "partial_gap_stitched",
            start,
            end,
            bucket_seconds=bucket_seconds,
            failed=failed_gap,
            events=events,
            presence_bits=pres,
            s_unfenced=s_unfenced,
            d_unfenced=d_unfenced,
            m_unfenced=m_unfenced,
            orphan_minutes=cov_counts["orphan_minutes"],
            uncovered_minutes=cov_counts["uncovered_minutes"],
            bad_ver=cov_counts["bad_ver"],
            missing_dim_minutes=cov_counts["missing_dim_minutes"],
            missing_session_minutes=cov_counts["missing_session_minutes"],
            gap_spans=all_gap_spans,
            raw_sections=stitched_raw_sections,
        )
    elif failed_vis and not failed_gap:
        _log_cmcd_rollup(
            service.service_id,
            "unfenced_rows_fenced",
            start,
            end,
            bucket_seconds=bucket_seconds,
            failed=failed_vis,
            events=events,
            presence_bits=pres,
            s_unfenced=s_unfenced,
            d_unfenced=d_unfenced,
            m_unfenced=m_unfenced,
            orphan_minutes=cov_counts["orphan_minutes"],
            uncovered_minutes=cov_counts["uncovered_minutes"],
            bad_ver=cov_counts["bad_ver"],
            missing_dim_minutes=cov_counts["missing_dim_minutes"],
            missing_session_minutes=cov_counts["missing_session_minutes"],
        )

    sum_where = _rollup_where("cmcd_summary") + _span_exclude_sql("bucket_start", interior_uncovered_spans)
    dim_where = _rollup_where("cmcd_dims") + _span_exclude_sql(
        "bucket_start", _merge_spans(interior_uncovered_spans, missing_dim_spans)
    )
    sess_where = _rollup_where("cmcd_session_minute")
    sess_unsealed_where = (
        f"{sess_where} AND {pk_range_or_expr(session_hourly_plan.minute_spans, column='bucket_start')}"
        if session_hourly_plan is not None and session_hourly_plan.clean_pairs and session_hourly_plan.minute_spans
        else sess_where
    )
    sess_core_unsealed_where = (
        f"{sess_where} AND {pk_range_or_expr(session_hourly_plan.core_minute_spans, column='bucket_start')}"
        if session_hourly_plan is not None
        and session_hourly_plan.core_clean_pairs
        and session_hourly_plan.core_minute_spans
        else sess_where
    )

    def _core_session_src(
        sealed_cols: str,
        minute_cols: str,
        extra_where: str = "",
    ) -> str:
        cond = f" AND ({extra_where})" if extra_where else ""
        if session_hourly_plan is None or not session_hourly_plan.core_clean_pairs:
            return f"SELECT {minute_cols} FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where}{cond}"
        sealed_sql = (
            f"SELECT {sealed_cols} FROM {CMCD_SESSION_CORE_MINUTE_V1_TABLE} "
            f"PREWHERE service_id={{service_id:String}} AND {_cmcd_core_bounds_sql(session_hourly_plan)} "
            f"WHERE {_cmcd_hourly_pairs_cond_sql('toStartOfHour(bucket_start)', session_hourly_plan.core_clean_pairs)}{cond}"
        )
        if not session_hourly_plan.core_minute_spans:
            return sealed_sql
        unsealed_sql = f"SELECT {minute_cols} FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_core_unsealed_where}{cond}"
        return f"{sealed_sql} UNION ALL {unsealed_sql}"

    def _split_hourly_session_src(
        table: str,
        sealed_cols: str,
        minute_cols: str,
        minute_extra_where: str,
    ) -> str:
        if session_hourly_plan is None or not session_hourly_plan.clean_pairs:
            return (
                f"SELECT {minute_cols} FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} AND ({minute_extra_where})"
            )
        sealed_sql = (
            f"SELECT {sealed_cols} FROM {table} "
            f"PREWHERE service_id={{service_id:String}} AND {_cmcd_hourly_bounds_sql(session_hourly_plan.clean_pairs)} "
            f"WHERE {_cmcd_hourly_pairs_cond_sql('bucket_start', session_hourly_plan.clean_pairs)}"
        )
        if not session_hourly_plan.minute_spans:
            return sealed_sql
        unsealed_sql = (
            f"SELECT {minute_cols} FROM {CMCD_SESSION_MINUTE_TABLE} "
            f"WHERE {sess_unsealed_where} AND ({minute_extra_where})"
        )
        return f"{sealed_sql} UNION ALL {unsealed_sql}"

    need_ts_quantiles = bool((req_ts["buffer_health_ts"] and has["bl"]) or (req_ts["throughput_ts"] and has["mtp"]))
    gap_bucket_ranges = (
        _span_bucket_ranges(uncovered_spans, bucket_seconds, orig_start, orig_end)
        if uncovered_has_events and need_ts_quantiles
        else ()
    )
    gap_bucket_epochs = _bucket_epochs_in_spans(gap_bucket_ranges, bucket_seconds) if gap_bucket_ranges else set()
    fold_gap_quantiles = bool(gap_bucket_ranges and gap_bucket_ranges == uncovered_spans)
    rollup_q_filter = f"NOT {_span_pred_sql('bucket_start', gap_bucket_ranges)}" if gap_bucket_ranges else ""

    tasks: list[tuple[str, Callable[[], dict[str, Any]]]] = []
    if has_video_filter:
        br_sum_col, br_cnt_col, br_alias = "br_sum_v", "br_cnt_v", "avg_br"
        bl_sum_col, bl_cnt_col, bl_alias = "bl_sum_v", "bl_cnt_v", "avg_bl"
        util_sum_col, util_cnt_col = "util_sum_v", "util_cnt_v"
        mtp_col, mtp_alias, req_alias = "mtp_hist_v", "median_mtp", "mtp_reqs"
    else:
        br_sum_col, br_cnt_col, br_alias = "br_sum_all", "br_cnt_all", "avg_br_all"
        bl_sum_col, bl_cnt_col, bl_alias = "bl_sum_all", "bl_cnt_all", "avg_bl_all"
        util_sum_col, util_cnt_col = "util_sum_all", "util_cnt_all"
        mtp_col, mtp_alias, req_alias = "mtp_hist_all", "median_mtp_all", "mtp_reqs_all"

    if need_summary:
        need_ts_group = any(req_ts[k] for k in ("buffer_health_ts", "bitrate_ts", "throughput_ts", "startup_ts"))
        sel = [
            "grouping(bucket_ts) AS is_overall" if need_ts_group else "toUInt8(1) AS is_overall",
            "bucket_ts" if need_ts_group else "toUInt32(0) AS bucket_ts",
            "sum(events) AS events",
            "sum(bs_true_cnt) AS bs_true_cnt",
            "sum(su_true_cnt) AS su_true_cnt",
        ]
        if has_video_filter:
            sel += [
                f"sumIf(br_sum, ot = 'v') AS {br_sum_col}",
                f"sumIf(br_cnt, ot = 'v') AS {br_cnt_col}",
                f"sumIf(bl_sum, ot = 'v') AS {bl_sum_col}",
                f"sumIf(bl_cnt, ot = 'v') AS {bl_cnt_col}",
                f"sumIf(util_sum, ot = 'v') AS {util_sum_col}",
                f"sumIf(util_cnt, ot = 'v') AS {util_cnt_col}",
            ]
        else:
            sel += [
                f"sum(br_sum) AS {br_sum_col}",
                f"sum(br_cnt) AS {br_cnt_col}",
                f"sum(bl_sum) AS {bl_sum_col}",
                f"sum(bl_cnt) AS {bl_cnt_col}",
                f"sum(util_sum) AS {util_sum_col}",
                f"sum(util_cnt) AS {util_cnt_col}",
            ]
        q_cond_v = f"ot = 'v' AND {rollup_q_filter}" if rollup_q_filter else "ot = 'v'"
        q_cond_all = rollup_q_filter
        extra_q_dummies: list[tuple[str, str]] = []
        outer_q_exprs: list[str] = []
        if req_ts["buffer_health_ts"] and has["bl"]:
            if has_video_filter:
                sel.append(f"sumMapIf(bl_hist, {q_cond_v}) AS _bl_m")
                outer_q_exprs.append(f"{_exact_hist_cdf_sql('_bl_m', (0.5, 0.95))} AS _bl_q")
                extra_q_dummies.append(("_bl_q", "CAST([], 'Array(Float64)')"))
            elif q_cond_all:
                sel.append(f"sumMapIf(bl_hist, {q_cond_all}) AS _bl_m")
                outer_q_exprs.append(f"{_exact_hist_cdf_sql('_bl_m', (0.5, 0.95))} AS _bl_q_all")
                extra_q_dummies.append(("_bl_q_all", "CAST([], 'Array(Float64)')"))
            else:
                sel.append("sumMap(bl_hist) AS _bl_m")
                outer_q_exprs.append(f"{_exact_hist_cdf_sql('_bl_m', (0.5, 0.95))} AS _bl_q_all")
                extra_q_dummies.append(("_bl_q_all", "CAST([], 'Array(Float64)')"))
        if req_ts["throughput_ts"] and has["mtp"]:
            if has_video_filter:
                sel.append(f"sumMapIf(mtp_hist, {q_cond_v}) AS _mtp_m")
                outer_q_exprs.append(f"{_exact_hist_cdf_sql('_mtp_m', (0.5, 0.95, 0.99))} AS _mtp_q")
                extra_q_dummies.append(("_mtp_q", "CAST([], 'Array(Float64)')"))
            elif q_cond_all:
                sel.append(f"sumMapIf(mtp_hist, {q_cond_all}) AS _mtp_m")
                outer_q_exprs.append(f"{_exact_hist_cdf_sql('_mtp_m', (0.5, 0.95, 0.99))} AS _mtp_q_all")
                extra_q_dummies.append(("_mtp_q_all", "CAST([], 'Array(Float64)')"))
            else:
                sel.append("sumMap(mtp_hist) AS _mtp_m")
                outer_q_exprs.append(f"{_exact_hist_cdf_sql('_mtp_m', (0.5, 0.95, 0.99))} AS _mtp_q_all")
                extra_q_dummies.append(("_mtp_q_all", "CAST([], 'Array(Float64)')"))
            if stitch_overview_mtp:
                empty_map_sql = "CAST(map(), 'Map(UInt16, Float64)')"
                if rollup_q_filter and not fold_gap_quantiles:
                    sel.append(
                        "sumMapIf(mtp_hist, ot = 'v') AS _ov_mtp_raw"
                        if has_video_filter
                        else "sumMap(mtp_hist) AS _ov_mtp_raw"
                    )
                    ov_mtp_src = "_ov_mtp_raw"
                else:
                    ov_mtp_src = "_mtp_m"
                outer_q_exprs.append(f"if(is_overall = 1, {ov_mtp_src}, {empty_map_sql}) AS _ov_mtp_m")
                extra_q_dummies.append(("_ov_mtp_m", empty_map_sql))
        elif want_overview and has["mtp"] and (not uncovered_has_events or stitch_overview_mtp):
            if has_video_filter:
                sel.append("sumMapIf(mtp_hist, ot = 'v') AS _mtp_m")
                if stitch_overview_mtp:
                    empty_map_sql = "CAST(map(), 'Map(UInt16, Float64)')"
                    outer_q_exprs.append(f"if(is_overall = 1, _mtp_m, {empty_map_sql}) AS _ov_mtp_m")
                    extra_q_dummies.append(("_ov_mtp_m", empty_map_sql))
                else:
                    empty_f64 = "CAST(0.0, 'Float64')"
                    outer_q_exprs.append(f"{_exact_hist_median_sql('_mtp_m', empty_expr=empty_f64)} AS _med_mtp_v")
                    extra_q_dummies.append(("_med_mtp_v", empty_f64))
            else:
                sel.append("sumMap(mtp_hist) AS _mtp_m")
                if stitch_overview_mtp:
                    empty_map_sql = "CAST(map(), 'Map(UInt16, Float64)')"
                    outer_q_exprs.append(f"if(is_overall = 1, _mtp_m, {empty_map_sql}) AS _ov_mtp_m")
                    extra_q_dummies.append(("_ov_mtp_m", empty_map_sql))
                else:
                    empty_f64 = "CAST(0.0, 'Float64')"
                    outer_q_exprs.append(f"{_exact_hist_median_sql('_mtp_m', empty_expr=empty_f64)} AS _med_mtp_all")
                    extra_q_dummies.append(("_med_mtp_all", empty_f64))
        if need_ts_group and want_overview:
            group_sql = "GROUP BY GROUPING SETS ((bucket_ts), ())"
        elif need_ts_group:
            group_sql = "GROUP BY bucket_ts"
        else:
            group_sql = ""
        bucket_col_sql = "bucket_start, " if rollup_q_filter else ""
        sum_base_cols = (
            f"is_overall, bucket_ts, events, bs_true_cnt, su_true_cnt, "
            f"{br_sum_col}, {br_cnt_col}, {bl_sum_col}, {bl_cnt_col}, {util_sum_col}, {util_cnt_col}"
        )
        summary_inner = (
            f"SELECT {', '.join(sel)} FROM ("
            "SELECT toUnixTimestamp(toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND)) AS bucket_ts, "
            f"{bucket_col_sql}ot, "
            f"{_cmcd_gated_col('events', alias='events')}, "
            f"{_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt')}, "
            f"{_cmcd_gated_col('su_true_cnt', alias='su_true_cnt')}, "
            f"{_cmcd_gated_col('br_sum', alias='br_sum', is_float=True)}, "
            f"{_cmcd_gated_col('br_cnt', alias='br_cnt')}, "
            f"{_cmcd_gated_col('bl_sum', alias='bl_sum', is_float=True)}, "
            f"{_cmcd_gated_col('bl_cnt', alias='bl_cnt')}, "
            f"{_cmcd_gated_col('util_sum', alias='util_sum', is_float=True)}, "
            f"{_cmcd_gated_col('util_cnt', alias='util_cnt')}, "
            f"{_cmcd_gated_hist('bl_hist', alias='bl_hist')}, "
            f"{_cmcd_gated_hist('mtp_hist', alias='mtp_hist')} "
            f"FROM {CMCD_SUMMARY_TABLE} WHERE {sum_where}) {group_sql}"
        )
        summary_body = (
            f"SELECT {sum_base_cols}, {', '.join(outer_q_exprs)} FROM ({summary_inner})"
            if outer_q_exprs
            else summary_inner
        )
        if dim_names:
            sum_out_cols = [
                "'summary' AS row_kind",
                "'' AS dimension",
                "'' AS value",
                "is_overall",
                "bucket_ts",
                "events",
                "bs_true_cnt",
                "su_true_cnt",
                br_sum_col,
                br_cnt_col,
                bl_sum_col,
                bl_cnt_col,
                util_sum_col,
                util_cnt_col,
                *(alias for alias, _ in extra_q_dummies),
            ]
            dims_out_cols = [
                "'dims' AS row_kind",
                "dimension",
                "value",
                "toUInt8(0) AS is_overall",
                "toUInt32(0) AS bucket_ts",
                f"sum({_cmcd_gated_col('request_count')}) AS events",
                f"sum({_cmcd_gated_col('bs_true_cnt')}) AS bs_true_cnt",
                "toFloat64(0) AS su_true_cnt",
                f"sum({_cmcd_gated_col('br_sum', is_float=True)}) AS {br_sum_col}",
                f"sum({_cmcd_gated_col('br_cnt')}) AS {br_cnt_col}",
                f"toFloat64(0) AS {bl_sum_col}",
                f"toFloat64(0) AS {bl_cnt_col}",
                f"toFloat64(0) AS {util_sum_col}",
                f"toFloat64(0) AS {util_cnt_col}",
                *(f"{dummy} AS {alias}" for alias, dummy in extra_q_dummies),
            ]
            summary_and_dims_sql = (
                f"/* cmcd_rollup:summary_and_dims */ SELECT {', '.join(sum_out_cols)} FROM ({summary_body}) "
                f"UNION ALL SELECT {', '.join(dims_out_cols)} "
                f"FROM {CMCD_DIMS_TABLE} WHERE {dim_where} AND dimension IN ({', '.join(dim_names)}) "
                "GROUP BY dimension, value"
            )

            def _run_summary_and_dims() -> dict[str, Any]:
                rows = execute(summary_and_dims_sql, params)
                overall: dict[str, Any] = {}
                ts_rows: list[dict[str, Any]] = []
                dim_rows: list[dict[str, Any]] = []
                for row in rows:
                    if row.get("row_kind") == "dims":
                        dim_rows.append(
                            {
                                "dimension": row.get("dimension"),
                                "value": row.get("value"),
                                "request_count": row.get("events"),
                                "bs_true_cnt": row.get("bs_true_cnt"),
                                "br_sum": row.get(br_sum_col),
                                "br_cnt": row.get(br_cnt_col),
                            }
                        )
                    elif int(row.get("is_overall") or 0) == 1:
                        overall = row
                    elif need_ts_group:
                        ts_rows.append(row)
                ts_rows.sort(key=lambda r: int(r.get("bucket_ts") or 0))
                return {"_summary_overall": overall, "_summary_ts": ts_rows, "_dim_rows": dim_rows}

            tasks.append(("summary_and_dims", _run_summary_and_dims))
        else:
            order_sql = (
                " ORDER BY is_overall, bucket_ts"
                if need_ts_group and want_overview
                else (" ORDER BY bucket_ts" if need_ts_group else "")
            )
            summary_sql = f"/* cmcd_rollup:summary */ {summary_body}{order_sql}"

            def _run_summary() -> dict[str, Any]:
                rows = execute(summary_sql, params)
                overall = next((r for r in rows if int(r.get("is_overall") or 0) == 1), {})
                ts_rows = [r for r in rows if int(r.get("is_overall") or 0) == 0] if need_ts_group else []
                return {"_summary_overall": overall, "_summary_ts": ts_rows}

            tasks.append(("summary", _run_summary))
        if uncovered_has_events and raw_gap_summary_fn is not None:
            _gap_summary_cb = raw_gap_summary_fn

            def _run_gap_summary() -> dict[str, Any]:
                if stitch_overview_mtp:
                    return _gap_summary_cb(
                        uncovered_spans,
                        has_video_filter,
                        req_ts,
                        want_overview,
                        bucket_seconds,
                        fold_gap_quantiles,
                        True,
                    )
                return _gap_summary_cb(
                    uncovered_spans,
                    has_video_filter,
                    req_ts,
                    want_overview,
                    bucket_seconds,
                    fold_gap_quantiles,
                )

            tasks.append(("gap_summary", _run_gap_summary))
        if gap_bucket_ranges and not fold_gap_quantiles and raw_gap_quantiles_fn is not None:
            tasks.append(
                (
                    "gap_quantiles",
                    lambda: {
                        "_gap_quantile_rows": raw_gap_quantiles_fn(
                            gap_bucket_ranges,
                            has_video_filter,
                            req_ts,
                            bucket_seconds,
                        )
                    },
                )
            )
    elif dim_names:
        dims_sql = (
            "/* cmcd_rollup:dims */ SELECT dimension, value, "
            f"sum({_cmcd_gated_col('request_count')}) AS request_count, "
            f"sum({_cmcd_gated_col('bs_true_cnt')}) AS bs_true_cnt, "
            f"sum({_cmcd_gated_col('br_sum', is_float=True)}) AS br_sum, "
            f"sum({_cmcd_gated_col('br_cnt')}) AS br_cnt "
            f"FROM {CMCD_DIMS_TABLE} WHERE {dim_where} AND dimension IN ({', '.join(dim_names)}) "
            "GROUP BY dimension, value"
        )
        tasks.append(("dims", lambda: {"_dim_rows": execute(dims_sql, params)}))

    if dim_names and dim_gap_spans and raw_gap_dims_fn is not None:
        tasks.append(("gap_dims", lambda: {"_gap_dim_rows": raw_gap_dims_fn(dim_gap_spans, dim_names)}))

    if raw_non_additive_sections and raw_non_additive_fn is not None:
        tasks.append(
            ("raw_non_additive", lambda: {"_raw_non_additive": raw_non_additive_fn(raw_non_additive_sections)})
        )

    need_sf_sess = req_sf and has["sf"] and sessions_known and not sess_gap_raw
    need_st_sess = req_st and has["st"] and sessions_known and not sess_gap_raw
    need_ladder_sess = req_ladder and has["br"] and sessions_known and not sess_gap_raw
    need_sess_ts = sessions_known and not sess_gap_raw and (req_ts["sessions_ts"] or want_overview)
    need_sess_life = (
        sessions_known
        and not sess_gap_raw
        and (want_overview or req_ts["sessions_ts"] or want_duration_dist or need_ladder_sess)
    )
    if need_sess_ts or need_sess_life:
        ladder_tiers = sorted(bitrate_ladder_tiers) if need_ladder_sess else []
        life_tag_exprs: list[str] = []
        if want_overview:
            life_tag_exprs.append("('overall', '')")
        if req_ts["sessions_ts"]:
            life_tag_exprs.append(
                "('new_sessions', toString(toUnixTimestamp(toStartOfInterval("
                "fromUnixTimestamp64Milli(sess_first_ts_ms), INTERVAL {bucket_seconds:UInt32} SECOND))))"
            )
        if want_duration_dist:
            life_tag_exprs.append(
                "('duration', toString(multiIf(duration < 30, 1, duration < 120, 2, "
                "duration < 300, 3, duration < 600, 4, duration < 1800, 5, duration < 3600, 6, 7)))"
            )
        for tier in ladder_tiers:
            bit = (1 << (tier - 1)) if has_video_filter else (1 << (tier + 4))
            key = str(tier) if has_video_filter else f"all:{tier}"
            life_tag_exprs.append(f"if(bitAnd(sess_ladder, {bit}) != 0, ('ladder', '{key}'), ('', ''))")
        life_tags_sql = (
            f"arrayFilter(t -> t.1 != '', [{', '.join(life_tag_exprs)}])"
            if ladder_tiers
            else f"[{', '.join(life_tag_exprs)}]"
        )
        ladder_agg_sql = ", groupBitOr(ladder_mask) AS sess_ladder" if ladder_tiers else ""
        ladder_col_sql = ", ladder_mask" if ladder_tiers else ""
        if need_sess_ts and need_sess_life:
            int_src = _core_session_src(
                "toUInt32(toUnixTimestamp(toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND))) AS bucket_ts, "
                f"sid_h, first_ts_ms, last_ts_ms, bs_true_cnt{ladder_col_sql}",
                "toUInt32(toUnixTimestamp(toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND))) AS bucket_ts, "
                f"sid_h, toInt64(first_ts_ms) AS first_ts_ms, toInt64(last_ts_ms) AS last_ts_ms, "
                f"{_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt')}{ladder_col_sql}",
            )
            if edge_sess_stitch and raw_gap_sessions_sql_fn is not None:
                edge_cols = ["ts", "sid", "bs", *(["ot", "br"] if ladder_tiers else [])]
                edge_ev = raw_gap_sessions_sql_fn(edge_spans, edge_cols)
                edge_ladder = f", {_edge_ladder_mask_sql()} AS ladder_mask" if ladder_tiers else ""
                edge_src = (
                    f"SELECT toUInt32(bucket_ts) AS bucket_ts, {_blake2b_64_be_sql('sid')} AS sid_h, "
                    f"first_ts_ms, last_ts_ms, bs_true_cnt{ladder_col_sql} FROM ("
                    "SELECT toUnixTimestamp(toStartOfInterval(ts, INTERVAL {bucket_seconds:UInt32} SECOND)) AS bucket_ts, "
                    "sid, toInt64(min(toUnixTimestamp64Milli(ts))) AS first_ts_ms, "
                    "toInt64(max(toUnixTimestamp64Milli(ts))) AS last_ts_ms, "
                    f"toFloat64(sumIf(sample_w, bs = 1)) AS bs_true_cnt{edge_ladder} "
                    f"FROM ({edge_ev}) GROUP BY bucket_ts, sid)"
                )
                life_src = f"{int_src} UNION ALL {edge_src}"
            else:
                life_src = int_src
            middle_sql = (
                "SELECT grouping(bucket_ts) AS g_bkt, bucket_ts, "
                "min(first_ts_ms) AS sess_first_ts_ms, "
                "(max(last_ts_ms) - min(first_ts_ms)) / 1000.0 AS duration, "
                f"toUInt8(max(bs_true_cnt) > 0) AS had_reb{ladder_agg_sql} "
                f"FROM ({life_src}) "
                "GROUP BY GROUPING SETS ((bucket_ts, sid_h), (sid_h))"
            )
            tags_sql = (
                f"if(g_bkt = 0, [('ts', toString(bucket_ts))], {life_tags_sql})"
                if life_tag_exprs
                else "[('ts', toString(bucket_ts))]"
            )
        elif need_sess_life:
            int_src = _core_session_src(
                f"sid_h, first_ts_ms, last_ts_ms, bs_true_cnt{ladder_col_sql}",
                "sid_h, toInt64(first_ts_ms) AS first_ts_ms, toInt64(last_ts_ms) AS last_ts_ms, "
                f"{_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt')}{ladder_col_sql}",
            )
            if edge_sess_stitch and raw_gap_sessions_sql_fn is not None:
                edge_cols = ["ts", "sid", "bs", *(["ot", "br"] if ladder_tiers else [])]
                edge_ev = raw_gap_sessions_sql_fn(edge_spans, edge_cols)
                edge_ladder = f", {_edge_ladder_mask_sql()} AS ladder_mask" if ladder_tiers else ""
                edge_src = (
                    f"SELECT {_blake2b_64_be_sql('sid')} AS sid_h, "
                    f"first_ts_ms, last_ts_ms, bs_true_cnt{ladder_col_sql} FROM ("
                    "SELECT sid, toInt64(min(toUnixTimestamp64Milli(ts))) AS first_ts_ms, "
                    "toInt64(max(toUnixTimestamp64Milli(ts))) AS last_ts_ms, "
                    f"toFloat64(sumIf(sample_w, bs = 1)) AS bs_true_cnt{edge_ladder} "
                    f"FROM ({edge_ev}) GROUP BY sid)"
                )
                life_src = f"{int_src} UNION ALL {edge_src}"
            else:
                life_src = int_src
            middle_sql = (
                "SELECT min(first_ts_ms) AS sess_first_ts_ms, "
                "(max(last_ts_ms) - min(first_ts_ms)) / 1000.0 AS duration, "
                f"toUInt8(max(bs_true_cnt) > 0) AS had_reb{ladder_agg_sql} "
                f"FROM ({life_src}) GROUP BY sid_h"
            )
            tags_sql = life_tags_sql
        else:
            int_src = _core_session_src(
                "toUInt32(toUnixTimestamp(toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND))) AS bucket_ts, "
                "sid_h, bs_true_cnt",
                "toUInt32(toUnixTimestamp(toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND))) AS bucket_ts, "
                f"sid_h, {_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt')}",
            )
            if edge_sess_stitch and raw_gap_sessions_sql_fn is not None:
                edge_ev = raw_gap_sessions_sql_fn(edge_spans, ["ts", "sid", "bs"])
                edge_src = (
                    f"SELECT toUInt32(bucket_ts) AS bucket_ts, {_blake2b_64_be_sql('sid')} AS sid_h, "
                    "bs_true_cnt FROM ("
                    "SELECT toUnixTimestamp(toStartOfInterval(ts, INTERVAL {bucket_seconds:UInt32} SECOND)) AS bucket_ts, "
                    "sid, toFloat64(sumIf(sample_w, bs = 1)) AS bs_true_cnt "
                    f"FROM ({edge_ev}) GROUP BY bucket_ts, sid)"
                )
                life_src = f"{int_src} UNION ALL {edge_src}"
            else:
                life_src = int_src
            middle_sql = (
                "SELECT bucket_ts, "
                "toFloat64(0) AS duration, toUInt8(max(bs_true_cnt) > 0) AS had_reb "
                f"FROM ({life_src}) GROUP BY bucket_ts, sid_h"
            )
            tags_sql = "[('ts', toString(bucket_ts))]"
        sessions_life_ts_sql = (
            "/* cmcd_rollup:sessions_life_ts */ SELECT kind, k, "
            "toUInt64(count()) AS session_count, toUInt64(sum(had_reb)) AS rebuffer_sessions, "
            "toFloat64(sumIf(duration, duration > 0)) AS pos_dur_sum, "
            "toUInt64(countIf(duration > 0)) AS pos_dur_cnt "
            "FROM (SELECT tag.1 AS kind, tag.2 AS k, duration, had_reb "
            f"FROM ({middle_sql}) ARRAY JOIN {tags_sql} AS tag) GROUP BY kind, k"
        )

        def _run_sessions_life_ts() -> dict[str, Any]:
            rows = execute(sessions_life_ts_sql, params)
            out: dict[str, Any] = {}
            ts_rows: list[dict[str, Any]] = []
            new_sessions: dict[str, int] = {}
            dur_rows: list[dict[str, Any]] = []
            ladder_rows: list[dict[str, Any]] = []
            for row in rows:
                kind = row.get("kind")
                if kind == "ts":
                    b_ts = int(row["k"])
                    cnt = int(row.get("session_count") or 0)
                    reb = int(row.get("rebuffer_sessions") or 0)
                    ts_rows.append(
                        {
                            "bucket_ts": b_ts,
                            "bucket": format_bucket_ts(b_ts),
                            "concurrent_sessions": cnt,
                            "rebuffer_session_pct": (reb * 100.0 / cnt) if cnt > 0 else None,
                        }
                    )
                elif kind == "overall":
                    out["_sess_overall"] = row
                elif kind == "new_sessions":
                    new_sessions[format_bucket_ts(row["k"])] = int(row.get("session_count") or 0)
                elif kind == "duration":
                    dur_rows.append(row)
                elif kind == "ladder":
                    ladder_rows.append({"kind": "ladder", "k": row["k"], "session_count": row.get("session_count")})
            if need_sess_ts:
                ts_rows.sort(key=lambda r: int(r["bucket_ts"]))
                out["_peak_viewers"] = max((int(r.get("concurrent_sessions") or 0) for r in ts_rows), default=0)
                if req_ts["sessions_ts"]:
                    out["_sess_ts"] = ts_rows
                    out["_new_sessions"] = new_sessions
            if want_duration_dist:
                dur_rows.sort(key=lambda r: int(r["k"]))
                out["session_duration_dist"] = [
                    {"duration_bucket": duration_buckets[int(r["k"])], "session_count": int(r["session_count"] or 0)}
                    for r in dur_rows
                ]
                out["_dur_rows"] = dur_rows
            if ladder_rows:
                out["_ladder_sess_rows"] = ladder_rows
            return out

        if life_tag_exprs or need_sess_ts:
            tasks.append(("sessions_life_ts", _run_sessions_life_ts))

    if req_content and has["cid"] and defer_top_content and not (sess_gap_raw and sessions_known):
        if raw_top_content_fn is not None:
            tasks.append(("top_content_raw", lambda: {"_top_content_raw": raw_top_content_fn(has_video_filter)}))

    need_content_sess = req_content and has["cid"] and not defer_top_content and not (sess_gap_raw and sessions_known)
    need_country_sess = req_country and has_country and has_bs_effective and sessions_known and not sess_gap_raw
    need_asn_sess = req_asn and has_asn and has_bs_effective and sessions_known and not sess_gap_raw
    bd_branches: list[tuple[str, str]] = []
    null_f64 = "CAST(NULL, 'Nullable(Float64)')"
    edge_br_cond = "ot = 'v' AND br IS NOT NULL" if has_video_filter else "br IS NOT NULL"
    edge_bl_cond = "ot = 'v' AND bl IS NOT NULL" if has_video_filter else "bl IS NOT NULL"
    edge_mtp_cond = (
        "ot = 'v' AND mtp IS NOT NULL AND isFinite(ifNull(mtp, 0.0))"
        if has_video_filter
        else "mtp IS NOT NULL AND isFinite(ifNull(mtp, 0.0))"
    )
    use_edge_bd = bool(edge_sess_stitch and raw_gap_sessions_sql_fn is not None)

    def _bd_br_bl_src(dims: tuple[str, ...], where_cond: str) -> str:
        dim_sql = ", ".join(dims)
        sealed_cols = f"{dim_sql}, sid_h, bs_true_cnt, {br_sum_col}, {br_cnt_col}, {bl_sum_col}, {bl_cnt_col}"
        minute_cols = (
            f"{dim_sql}, sid_h, {_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt')}, "
            f"{_cmcd_gated_col(br_sum_col, alias=br_sum_col, is_float=True)}, "
            f"{_cmcd_gated_col(br_cnt_col, alias=br_cnt_col)}, "
            f"{_cmcd_gated_col(bl_sum_col, alias=bl_sum_col, is_float=True)}, "
            f"{_cmcd_gated_col(bl_cnt_col, alias=bl_cnt_col)}"
        )
        if session_hourly_plan is not None and dims == ("asn",):
            int_sql = _split_hourly_session_src(CMCD_SESSION_HOURLY_ASN_V1_TABLE, sealed_cols, minute_cols, where_cond)
        elif session_hourly_plan is not None and dims == ("cid",):
            int_sql = _core_session_src(sealed_cols, minute_cols, where_cond)
        else:
            int_sql = f"SELECT {minute_cols} FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} AND ({where_cond})"
        if not use_edge_bd or raw_gap_sessions_sql_fn is None:
            return int_sql
        edge_cols = ["sid", *dims, "bs", "br", "bl", *(["ot"] if has_video_filter else [])]
        edge_ev = raw_gap_sessions_sql_fn(edge_spans, edge_cols)
        edge_sql = (
            f"SELECT {dim_sql}, {_blake2b_64_be_sql('sid')} AS sid_h, "
            "bs_true_cnt, "
            f"{br_sum_col}, {br_cnt_col}, {bl_sum_col}, {bl_cnt_col} FROM ("
            f"SELECT {dim_sql}, sid, toFloat64(sumIf(sample_w, bs = 1)) AS bs_true_cnt, "
            f"toFloat64(sumIf(br * sample_w, {edge_br_cond})) AS {br_sum_col}, "
            f"toFloat64(sumIf(sample_w, {edge_br_cond})) AS {br_cnt_col}, "
            f"toFloat64(sumIf(bl * sample_w, {edge_bl_cond})) AS {bl_sum_col}, "
            f"toFloat64(sumIf(sample_w, {edge_bl_cond})) AS {bl_cnt_col} "
            f"FROM ({edge_ev}) WHERE ({where_cond}) GROUP BY {dim_sql}, sid)"
        )
        return f"{int_sql} UNION ALL {edge_sql}"

    fused_dims: list[tuple[str, str, str, str]] = []
    # Fuse all requested session breakdowns into one scan when reading cmcd_session_minute directly;
    # when sealed split tables are active, each reads its own much smaller table in parallel.
    if session_hourly_plan is None and (need_content_sess or need_asn_sess or need_country_sess):
        if need_content_sess:
            fused_dims.append(("content", "cid", "cid", "cid != ''"))
        if need_asn_sess:
            fused_dims.append(("asn", "asn", "toString(asn)", "asn > 0"))
        if need_country_sess:
            fused_dims.append(("country", "country", "country", "country != ''"))
        if need_sf_sess:
            fused_dims.append(("sf", "sf", "sf", "sf != ''"))
        if need_st_sess:
            fused_dims.append(("st", "st", "st", "st != ''"))
    fused_all_sessions = len(fused_dims) >= 2
    if fused_all_sessions:
        need_br_bl = need_content_sess or need_asn_sess
        need_mtp = need_country_sess
        dim_cols_tuple = tuple(col for _, col, _, _ in fused_dims)
        dim_sql = ", ".join(dim_cols_tuple)
        where_any = " OR ".join(cond for _, _, _, cond in fused_dims)
        has_sdim_in_fused = need_sf_sess or need_st_sess
        rn_where = "kind IN ('sf', 'st') OR rn <= {top_n:UInt32}" if has_sdim_in_fused else "rn <= {top_n:UInt32}"
        metric_minute_parts = [_cmcd_gated_col("bs_true_cnt", alias="bs_true_cnt")]
        if need_br_bl:
            metric_minute_parts += [
                _cmcd_gated_col(br_sum_col, alias=br_sum_col, is_float=True),
                _cmcd_gated_col(br_cnt_col, alias=br_cnt_col),
                _cmcd_gated_col(bl_sum_col, alias=bl_sum_col, is_float=True),
                _cmcd_gated_col(bl_cnt_col, alias=bl_cnt_col),
            ]
        if need_mtp:
            metric_minute_parts.append(_cmcd_gated_hist(mtp_col, alias="_mh"))
        int_fused_sql = (
            f"SELECT {dim_sql}, sid_h, {', '.join(metric_minute_parts)} "
            f"FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} AND ({where_any})"
        )
        if use_edge_bd and raw_gap_sessions_sql_fn is not None:
            edge_cols = ["sid", *dim_cols_tuple, "bs"]
            if need_br_bl:
                edge_cols += ["br", "bl"]
            if need_mtp:
                edge_cols += ["mtp", "mtp_slot"]
            if has_video_filter:
                edge_cols.append("ot")
            edge_ev = raw_gap_sessions_sql_fn(edge_spans, edge_cols)
            edge_outer_metrics = ["bs_true_cnt"]
            edge_inner_metrics = ["toFloat64(sumIf(sample_w, bs = 1)) AS bs_true_cnt"]
            if need_br_bl:
                edge_outer_metrics += [br_sum_col, br_cnt_col, bl_sum_col, bl_cnt_col]
                edge_inner_metrics += [
                    f"toFloat64(sumIf(br * sample_w, {edge_br_cond})) AS {br_sum_col}",
                    f"toFloat64(sumIf(sample_w, {edge_br_cond})) AS {br_cnt_col}",
                    f"toFloat64(sumIf(bl * sample_w, {edge_bl_cond})) AS {bl_sum_col}",
                    f"toFloat64(sumIf(sample_w, {edge_bl_cond})) AS {bl_cnt_col}",
                ]
            if need_mtp:
                edge_outer_metrics.append("_mh")
                edge_inner_metrics.append(
                    f"CAST(sumMapIf([mtp_slot], [sample_w], {edge_mtp_cond}), 'Map(UInt16, Float64)') AS _mh"
                )
            edge_fused_sql = (
                f"SELECT {dim_sql}, {_blake2b_64_be_sql('sid')} AS sid_h, {', '.join(edge_outer_metrics)} FROM ("
                f"SELECT {dim_sql}, sid, {', '.join(edge_inner_metrics)} "
                f"FROM ({edge_ev}) WHERE ({where_any}) GROUP BY {dim_sql}, sid)"
            )
            fused_src = f"{int_fused_sql} UNION ALL {edge_fused_sql}"
        else:
            fused_src = int_fused_sql
        if need_mtp:
            # ClickHouse forbids grouping() inside aggregate functions (Code 184 ILLEGAL_AGGREGATION);
            # ARRAY JOIN lets sumMapIf restrict map merges strictly to kind = 'country' in one scan.
            tag_items = ", ".join(
                f"('{kind}', if(asn > 0, toString(asn), ''))" if col == "asn" else f"('{kind}', {col})"
                for kind, col, _, _ in fused_dims
            )
            reb_cond = "kind NOT IN ('sf', 'st')" if has_sdim_in_fused else "1"
            br_bl_mid_aggs = (
                f"sumIf({br_sum_col}, _tag.1 IN ('content', 'asn')) AS {br_sum_col}, "
                f"sumIf({br_cnt_col}, _tag.1 IN ('content', 'asn')) AS {br_cnt_col}, "
                f"sumIf({bl_sum_col}, _tag.1 IN ('content', 'asn')) AS {bl_sum_col}, "
                f"sumIf({bl_cnt_col}, _tag.1 IN ('content', 'asn')) AS {bl_cnt_col}, "
                if need_br_bl
                else ""
            )
            br_bl_outer = (
                f"if(kind IN ('content', 'asn'), toNullable(sum({br_sum_col}) / nullIf(sum({br_cnt_col}), 0)), {null_f64}) AS {br_alias}, "
                f"if(kind IN ('content', 'asn'), toNullable(sum({bl_sum_col}) / nullIf(sum({bl_cnt_col}), 0)), {null_f64}) AS {bl_alias}, "
                if need_br_bl
                else f"{null_f64} AS {br_alias}, {null_f64} AS {bl_alias}, "
            )
            mid_br_bl_pass = f"{br_sum_col}, {br_cnt_col}, {bl_sum_col}, {bl_cnt_col}, " if need_br_bl else ""
            reb_mid_expr = (
                "maxIf(bs_true_cnt, _tag.1 IN ('content', 'asn', 'country')) > 0 AS had_reb, "
                if has_sdim_in_fused
                else "max(bs_true_cnt) > 0 AS had_reb, "
            )
            reb_outer_expr = (
                f"if({reb_cond}, toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)), {null_f64}) AS rebuffer_rate, "
                if has_sdim_in_fused
                else "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
            )
            fused_body = (
                f"SELECT kind, k, session_count, rebuffer_rate, {br_alias}, {bl_alias}, {mtp_alias} "
                "FROM ("
                f"SELECT kind, k, session_count, rebuffer_rate, {br_alias}, {bl_alias}, {mtp_alias}, "
                "row_number() OVER (PARTITION BY kind ORDER BY session_count DESC, k ASC) AS rn "
                "FROM ("
                "SELECT kind, k, toUInt64(count()) AS session_count, "
                f"{reb_outer_expr}{br_bl_outer}"
                f"if(kind = 'country', toNullable(sumIf({mtp_alias} * {req_alias}, {req_alias} > 0 AND {mtp_alias} IS NOT NULL AND isFinite(ifNull({mtp_alias}, 0.0))) "
                f"/ nullIf(sumIf({req_alias}, {req_alias} > 0 AND {mtp_alias} IS NOT NULL AND isFinite(ifNull({mtp_alias}, 0.0))), 0)), {null_f64}) AS {mtp_alias} "
                "FROM ("
                f"SELECT kind, k, sid_h, had_reb, {mid_br_bl_pass}"
                f"if(kind = 'country', {_exact_hist_median_sql('_mh')}, {null_f64}) AS {mtp_alias}, "
                f"if(kind = 'country', arraySum(mapValues(_mh)), toFloat64(0)) AS {req_alias} "
                "FROM ("
                "SELECT _tag.1 AS kind, _tag.2 AS k, sid_h, "
                f"{reb_mid_expr}{br_bl_mid_aggs}"
                "sumMapIf(_mh, _tag.1 = 'country') AS _mh "
                f"FROM ({fused_src}) "
                f"ARRAY JOIN arrayFilter(_t -> _t.2 != '', [{tag_items}]) AS _tag "
                "GROUP BY _tag.1, _tag.2, sid_h"
                ")) GROUP BY kind, k)) "
                f"WHERE {rn_where}"
            )
            bd_branches.append(("session_breakdowns", fused_body))
        else:
            g_flags = ", ".join(f"grouping({col}) AS g_{col}" for _, col, _, _ in fused_dims)
            kind_arms = ", ".join(f"g_{col} = 0, '{kind}'" for kind, col, _, _ in fused_dims[:-1])
            k_arms = ", ".join(f"g_{col} = 0, {k_expr}" for _, col, k_expr, _ in fused_dims[:-1])
            last_kind, _, last_k_expr, _ = fused_dims[-1]
            gsets = ", ".join(f"({col}, sid_h)" for _, col, _, _ in fused_dims)
            having_any = " OR ".join(f"(grouping({col}) = 0 AND {cond})" for _, col, _, cond in fused_dims)
            reb_outer_expr = (
                f"if(kind NOT IN ('sf', 'st'), toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)), {null_f64}) AS rebuffer_rate, "
                if has_sdim_in_fused
                else "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
            )
            br_bl_inner_aggs = (
                f"sum({br_sum_col}) AS {br_sum_col}, sum({br_cnt_col}) AS {br_cnt_col}, "
                f"sum({bl_sum_col}) AS {bl_sum_col}, sum({bl_cnt_col}) AS {bl_cnt_col} "
                if need_br_bl
                else ""
            )
            br_bl_outer = (
                f"if(kind IN ('content', 'asn'), toNullable(sum({br_sum_col}) / nullIf(sum({br_cnt_col}), 0)), {null_f64}) AS {br_alias}, "
                f"if(kind IN ('content', 'asn'), toNullable(sum({bl_sum_col}) / nullIf(sum({bl_cnt_col}), 0)), {null_f64}) AS {bl_alias} "
                if need_br_bl
                else f"{null_f64} AS {br_alias}, {null_f64} AS {bl_alias} "
            )
            tag_name = (
                "content_and_asn"
                if not has_sdim_in_fused and need_content_sess and need_asn_sess
                else "session_breakdowns"
            )
            fused_body = (
                f"SELECT kind, k, session_count, rebuffer_rate, {br_alias}, {bl_alias}, {null_f64} AS {mtp_alias} "
                "FROM ("
                f"SELECT kind, k, session_count, rebuffer_rate, {br_alias}, {bl_alias}, "
                "row_number() OVER (PARTITION BY kind ORDER BY session_count DESC, k ASC) AS rn "
                "FROM ("
                "SELECT kind, k, toUInt64(count()) AS session_count, "
                f"{reb_outer_expr}{br_bl_outer}"
                "FROM ("
                f"SELECT {g_flags}, "
                f"multiIf({kind_arms}, '{last_kind}') AS kind, "
                f"multiIf({k_arms}, {last_k_expr}) AS k, "
                f"max(bs_true_cnt) > 0 AS had_reb{', ' if br_bl_inner_aggs else ''}"
                f"{br_bl_inner_aggs}"
                f"FROM ({fused_src}) "
                f"GROUP BY GROUPING SETS ({gsets}) "
                f"HAVING {having_any}"
                ") GROUP BY kind, k)) "
                f"WHERE {rn_where}"
            )
            bd_branches.append((tag_name, fused_body))
    else:
        if need_content_sess:
            cid_src = _bd_br_bl_src(("cid",), "cid != ''")
            content_body = (
                "SELECT 'content' AS kind, cid AS k, toUInt64(count()) AS session_count, "
                "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
                f"toNullable(sum({br_sum_col}) / nullIf(sum({br_cnt_col}), 0)) AS {br_alias}, "
                f"toNullable(sum({bl_sum_col}) / nullIf(sum({bl_cnt_col}), 0)) AS {bl_alias}, "
                f"{null_f64} AS {mtp_alias} "
                "FROM (SELECT cid, sid_h, max(bs_true_cnt) > 0 AS had_reb, "
                f"sum({br_sum_col}) AS {br_sum_col}, sum({br_cnt_col}) AS {br_cnt_col}, "
                f"sum({bl_sum_col}) AS {bl_sum_col}, sum({bl_cnt_col}) AS {bl_cnt_col} "
                f"FROM ({cid_src}) "
                "GROUP BY cid, sid_h) GROUP BY cid ORDER BY session_count DESC, k ASC LIMIT {top_n:UInt32}"
            )
            bd_branches.append(("top_content", content_body))
        if need_asn_sess:
            asn_body = (
                "SELECT 'asn' AS kind, toString(asn) AS k, toUInt64(count()) AS session_count, "
                "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
                f"toNullable(sum({br_sum_col}) / nullIf(sum({br_cnt_col}), 0)) AS {br_alias}, "
                f"toNullable(sum({bl_sum_col}) / nullIf(sum({bl_cnt_col}), 0)) AS {bl_alias}, "
                f"{null_f64} AS {mtp_alias} "
                "FROM (SELECT asn, sid_h, max(bs_true_cnt) > 0 AS had_reb, "
                f"sum({br_sum_col}) AS {br_sum_col}, sum({br_cnt_col}) AS {br_cnt_col}, "
                f"sum({bl_sum_col}) AS {bl_sum_col}, sum({bl_cnt_col}) AS {bl_cnt_col} "
                f"FROM ({_bd_br_bl_src(('asn',), 'asn > 0')}) "
                "GROUP BY asn, sid_h) GROUP BY asn ORDER BY session_count DESC, k ASC LIMIT {top_n:UInt32}"
            )
            bd_branches.append(("rebuffer_by_asn", asn_body))

    if need_country_sess and not fused_all_sessions:
        int_country = _split_hourly_session_src(
            CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE,
            f"country, sid_h, bs_true_cnt, {mtp_col} AS _mh",
            f"country, sid_h, {_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt')}, {_cmcd_gated_hist(mtp_col, alias='_mh')}",
            "country != ''",
        )
        if use_edge_bd and raw_gap_sessions_sql_fn is not None:
            edge_cols = ["sid", "country", "bs", "mtp", "mtp_slot", *(["ot"] if has_video_filter else [])]
            edge_ev = raw_gap_sessions_sql_fn(edge_spans, edge_cols)
            edge_country = (
                f"SELECT country, {_blake2b_64_be_sql('sid')} AS sid_h, bs_true_cnt, _mh FROM ("
                "SELECT country, sid, toFloat64(sumIf(sample_w, bs = 1)) AS bs_true_cnt, "
                f"CAST(sumMapIf([mtp_slot], [sample_w], {edge_mtp_cond}), 'Map(UInt16, Float64)') AS _mh "
                f"FROM ({edge_ev}) WHERE country != '' GROUP BY country, sid)"
            )
            country_inner = (
                "SELECT country, sid_h, max(bs_true_cnt) > 0 AS had_reb, sumMap(_mh) AS _mh "
                f"FROM ({int_country} UNION ALL {edge_country}) GROUP BY country, sid_h"
            )
        elif session_hourly_plan is not None and session_hourly_plan.clean_pairs:
            country_inner = (
                "SELECT country, sid_h, max(bs_true_cnt) > 0 AS had_reb, sumMap(_mh) AS _mh "
                f"FROM ({int_country}) GROUP BY country, sid_h"
            )
        else:
            country_inner = (
                f"SELECT country, sid_h, max({_cmcd_gated_col('bs_true_cnt')}) > 0 AS had_reb, "
                f"sumMap({_cmcd_gated_hist(mtp_col)}) AS _mh "
                f"FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} AND country != '' "
                "GROUP BY country, sid_h"
            )
        country_body = (
            "SELECT 'country' AS kind, country AS k, toUInt64(count()) AS session_count, "
            "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
            f"{null_f64} AS {br_alias}, {null_f64} AS {bl_alias}, "
            f"toNullable(sumIf({mtp_alias} * {req_alias}, {req_alias} > 0 AND isFinite({mtp_alias})) "
            f"/ nullIf(sumIf({req_alias}, {req_alias} > 0 AND isFinite({mtp_alias})), 0)) AS {mtp_alias} "
            "FROM (SELECT country, sid_h, had_reb, "
            f"{_exact_hist_median_sql('_mh')} AS {mtp_alias}, "
            f"arraySum(mapValues(_mh)) AS {req_alias} "
            f"FROM ({country_inner})) "
            "GROUP BY country ORDER BY session_count DESC, k ASC LIMIT {top_n:UInt32}"
        )
        bd_branches.append(("rebuffer_by_country", country_body))

    def _bd_sdim_src(dims: tuple[str, ...], where_cond: str) -> str:
        dim_sql = ", ".join(dims)
        int_sql = _core_session_src(f"{dim_sql}, sid_h", f"{dim_sql}, sid_h", where_cond)
        if not use_edge_bd or raw_gap_sessions_sql_fn is None:
            return int_sql
        edge_ev = raw_gap_sessions_sql_fn(edge_spans, ["sid", *dims])
        edge_sql = (
            f"SELECT {dim_sql}, {_blake2b_64_be_sql('sid')} AS sid_h "
            f"FROM (SELECT {dim_sql}, sid FROM ({edge_ev}) WHERE ({where_cond}) GROUP BY {dim_sql}, sid)"
        )
        return f"{int_sql} UNION ALL {edge_sql}"

    if not fused_all_sessions and need_sf_sess and need_st_sess:
        sf_st_src = _bd_sdim_src(("sf", "st"), "sf != '' OR st != ''")
        sf_st_body = (
            "SELECT multiIf(g_sf = 0, 'sf', 'st') AS kind, multiIf(g_sf = 0, sf, st) AS k, "
            "session_count, "
            f"{null_f64} AS rebuffer_rate, {null_f64} AS {br_alias}, {null_f64} AS {bl_alias}, {null_f64} AS {mtp_alias} "
            "FROM ("
            "SELECT grouping(sf) AS g_sf, grouping(st) AS g_st, sf, st, toUInt64(uniqExact(sid_h)) AS session_count "
            f"FROM ({sf_st_src}) "
            "GROUP BY GROUPING SETS ((sf), (st)) "
            "HAVING (g_sf = 0 AND sf != '') OR (g_st = 0 AND st != ''))"
        )
        bd_branches.append(("session_dims", sf_st_body))
    elif not fused_all_sessions and need_sf_sess:
        sf_src = _bd_sdim_src(("sf",), "sf != ''")
        bd_branches.append(
            (
                "session_dims",
                "SELECT 'sf' AS kind, sf AS k, toUInt64(uniqExact(sid_h)) AS session_count, "
                f"{null_f64} AS rebuffer_rate, {null_f64} AS {br_alias}, {null_f64} AS {bl_alias}, {null_f64} AS {mtp_alias} "
                f"FROM ({sf_src}) GROUP BY sf",
            )
        )
    elif not fused_all_sessions and need_st_sess:
        st_src = _bd_sdim_src(("st",), "st != ''")
        bd_branches.append(
            (
                "session_dims",
                "SELECT 'st' AS kind, st AS k, toUInt64(uniqExact(sid_h)) AS session_count, "
                f"{null_f64} AS rebuffer_rate, {null_f64} AS {br_alias}, {null_f64} AS {bl_alias}, {null_f64} AS {mtp_alias} "
                f"FROM ({st_src}) GROUP BY st",
            )
        )

    if bd_branches:
        if session_hourly_plan is not None and len(bd_branches) > 1:
            for bd_tag, bd_sql_body in bd_branches:
                bd_sql = f"/* cmcd_rollup:{bd_tag} */ {bd_sql_body}"

                def _run_one_breakdown(sql_text: str = bd_sql) -> dict[str, Any]:
                    rows = execute(sql_text, params)
                    c_rows: list[dict[str, Any]] = []
                    a_rows: list[dict[str, Any]] = []
                    co_rows: list[dict[str, Any]] = []
                    sd_rows: list[dict[str, Any]] = []
                    for row in rows:
                        rk = row.get("kind")
                        if rk == "content":
                            c_rows.append(row)
                        elif rk == "asn":
                            a_rows.append(row)
                        elif rk == "country":
                            co_rows.append(row)
                        elif rk in ("sf", "st"):
                            sd_rows.append(row)
                    out: dict[str, Any] = {}
                    if c_rows:
                        out["_content_rows"] = c_rows
                    if a_rows:
                        out["_asn_rows"] = a_rows
                    if co_rows:
                        out["_country_rows"] = co_rows
                    if sd_rows:
                        out["_sdim_rows"] = sd_rows
                    return out

                tasks.append((bd_tag, _run_one_breakdown))
        else:
            if len(bd_branches) == 1:
                bd_tag, bd_sql_body = bd_branches[0]
                bd_sql = f"/* cmcd_rollup:{bd_tag} */ {bd_sql_body}"
            else:
                bd_tag = "session_breakdowns"
                wrapped = [
                    f"SELECT kind, k, session_count, rebuffer_rate, {br_alias}, {bl_alias}, {mtp_alias} FROM ({body})"
                    if " LIMIT " in body
                    else body
                    for _, body in bd_branches
                ]
                bd_sql = f"/* cmcd_rollup:{bd_tag} */ " + " UNION ALL ".join(wrapped)

            def _run_session_breakdowns() -> dict[str, Any]:
                rows = execute(bd_sql, params)
                c_rows: list[dict[str, Any]] = []
                a_rows: list[dict[str, Any]] = []
                co_rows: list[dict[str, Any]] = []
                sd_rows: list[dict[str, Any]] = []
                for row in rows:
                    rk = row.get("kind")
                    if rk == "content":
                        c_rows.append(row)
                    elif rk == "asn":
                        a_rows.append(row)
                    elif rk == "country":
                        co_rows.append(row)
                    elif rk in ("sf", "st"):
                        sd_rows.append(row)
                return {
                    "_content_rows": c_rows,
                    "_asn_rows": a_rows,
                    "_country_rows": co_rows,
                    "_sdim_rows": sd_rows,
                }

            tasks.append((bd_tag, _run_session_breakdowns))

    raw_results: dict[str, Any] = {}
    parallel_out = trace.run_parallel(
        tasks,
        source=lambda key: (
            "projected_fact"
            if key in ("top_content_raw", "gap_summary", "gap_quantiles", "gap_dims", "raw_non_additive")
            else "projection"
        ),
        activity="compute",
        max_workers=8,
    )
    for part in parallel_out.values():
        raw_results.update(part)

    result: dict[str, Any] = {
        "available": cmcd_available,
        "has_data": True,
        "_approx": True,
        "_approx_note": _APPROX_NOTE,
    }
    raw_non_add = raw_results.get("_raw_non_additive") or {}

    sum_overall = raw_results.get("_summary_overall") or {}
    if "_gap_summary_overall" in raw_results:
        sum_overall = _merge_additive_rows(sum_overall, raw_results["_gap_summary_overall"] or {})
    sum_ts_rows: list[dict[str, Any]] = raw_results.get("_summary_ts") or []
    by_sum_bucket: dict[str, dict[str, Any]] = {format_bucket_ts(r["bucket_ts"]): dict(r) for r in sum_ts_rows}
    for g_row in raw_results.get("_gap_summary_ts") or []:
        b_key = format_bucket_ts(g_row["bucket_ts"])
        if b_key in by_sum_bucket:
            merged_row = _merge_additive_rows(by_sum_bucket[b_key], g_row)
            if fold_gap_quantiles and int(g_row["bucket_ts"]) in gap_bucket_epochs:
                for q_name in ("_bl_q", "_bl_q_all", "_mtp_q", "_mtp_q_all"):
                    if q_name in g_row:
                        merged_row[q_name] = g_row[q_name]
            by_sum_bucket[b_key] = merged_row
        else:
            by_sum_bucket[b_key] = dict(g_row)
    for q_row in raw_results.get("_gap_quantile_rows") or []:
        b_key = format_bucket_ts(q_row["bucket_ts"])
        target_row = by_sum_bucket.setdefault(b_key, {"bucket_ts": q_row["bucket_ts"]})
        for q_name in ("_bl_q", "_bl_q_all", "_mtp_q", "_mtp_q_all"):
            if q_name in q_row:
                target_row[q_name] = q_row[q_name]

    if req_ts["sessions_ts"] and sessions_known:
        if sess_gap_raw:
            if "sessions_ts" in raw_non_add:
                result["sessions_ts"] = raw_non_add["sessions_ts"]
        else:
            sessions_map = sessions_ts_fn(raw_results.get("_sess_ts") or [], raw_results.get("_new_sessions") or {})
            if not has_bs_effective:
                for entry in sessions_map.values():
                    entry["rebuffer_session_pct"] = None
            result["sessions_ts"] = pad_fn(start, end, bucket_seconds, sessions_map, CMCD_TS_DEFAULTS["sessions_ts"])

    if req_ts["buffer_health_ts"] and has["bl"]:
        q_col = "_bl_q" if has_video_filter else "_bl_q_all"
        result["buffer_health_ts"] = pad_fn(
            start,
            end,
            bucket_seconds,
            {
                bucket: {
                    "p50_buffer": round_fn(_q_item(row, q_col, 0)),
                    "p95_buffer": round_fn(_q_item(row, q_col, 1)),
                    "starvation_rate": (
                        round_fn(float(row.get("bs_true_cnt") or 0.0) * 100.0 / float(row["events"]))
                        if has_bs_effective and float(row.get("events") or 0.0) > 0.0
                        else None
                    ),
                }
                for bucket, row in by_sum_bucket.items()
            },
            CMCD_TS_DEFAULTS["buffer_health_ts"],
        )

    if req_ts["bitrate_ts"] and has["br"]:
        br_s, br_c = ("br_sum_v", "br_cnt_v") if has_video_filter else ("br_sum_all", "br_cnt_all")
        ut_s, ut_c = ("util_sum_v", "util_cnt_v") if has_video_filter else ("util_sum_all", "util_cnt_all")
        result["bitrate_ts"] = pad_fn(
            start,
            end,
            bucket_seconds,
            {
                bucket: {
                    "avg_bitrate": round_fn(_safe_ratio(row.get(br_s), row.get(br_c))),
                    "utilization_ratio": round_fn(_safe_ratio(row.get(ut_s), row.get(ut_c))),
                }
                for bucket, row in by_sum_bucket.items()
            },
            CMCD_TS_DEFAULTS["bitrate_ts"],
        )

    if req_ts["throughput_ts"] and has["mtp"]:
        q_col = "_mtp_q" if has_video_filter else "_mtp_q_all"
        result["throughput_ts"] = pad_fn(
            start,
            end,
            bucket_seconds,
            {
                bucket: {
                    "p50": round_fn(_q_item(row, q_col, 0)),
                    "p95": round_fn(_q_item(row, q_col, 1)),
                    "p99": round_fn(_q_item(row, q_col, 2)),
                }
                for bucket, row in by_sum_bucket.items()
            },
            CMCD_TS_DEFAULTS["throughput_ts"],
        )

    if req_ts["startup_ts"] and has["su"]:
        result["startup_ts"] = pad_fn(
            start,
            end,
            bucket_seconds,
            {
                bucket: {
                    "startup_ratio": (
                        round_fn(float(row.get("su_true_cnt") or 0.0) * 100.0 / float(row["events"]))
                        if float(row.get("events") or 0.0) > 0.0
                        else None
                    )
                }
                for bucket, row in by_sum_bucket.items()
            },
            CMCD_TS_DEFAULTS["startup_ts"],
        )

    if sessions_known:
        if sess_gap_raw and want_duration_dist and "session_duration_dist" in raw_non_add:
            result["session_duration_dist"] = raw_non_add["session_duration_dist"]
        elif "session_duration_dist" in raw_results:
            result["session_duration_dist"] = raw_results["session_duration_dist"]

    def _pick(row: Mapping[str, Any], col: str) -> Any:
        return row.get(col) if has_video_filter else row.get(f"{col}_all")

    if req_content and has["cid"]:
        if sess_gap_raw and sessions_known:
            if "top_content" in raw_non_add:
                result["top_content"] = raw_non_add["top_content"]
        elif defer_top_content:
            result["top_content"] = list(raw_results.get("_top_content_raw") or [])
        else:
            c_rows = sorted(
                raw_results.get("_content_rows") or [],
                key=lambda r: (-int(r["session_count"]), str(r["k"])),
            )
            result["top_content"] = [
                {
                    "content_id": row["k"],
                    "session_count": int(row["session_count"]),
                    "rebuffer_rate": round_fn(row.get("rebuffer_rate")) if has_bs_effective else None,
                    "avg_bitrate": round_fn(_pick(row, "avg_br")),
                    "avg_buffer_length": round_fn(_pick(row, "avg_bl")),
                }
                for row in c_rows
            ]

    if req_country and has_country and has_bs_effective and sessions_known:
        if sess_gap_raw:
            if "rebuffer_by_country" in raw_non_add:
                result["rebuffer_by_country"] = raw_non_add["rebuffer_by_country"]
        else:
            co_rows = sorted(
                raw_results.get("_country_rows") or [],
                key=lambda r: (-int(r["session_count"]), str(r["k"])),
            )
            result["rebuffer_by_country"] = [
                {
                    "country": row["k"],
                    "rebuffer_rate": round_fn(row.get("rebuffer_rate")),
                    "session_count": int(row["session_count"]),
                    "median_throughput": round_fn(_pick(row, "median_mtp")),
                }
                for row in co_rows
            ]

    if req_asn and has_asn and has_bs_effective and sessions_known:
        if sess_gap_raw:
            if "rebuffer_by_asn" in raw_non_add:
                result["rebuffer_by_asn"] = raw_non_add["rebuffer_by_asn"]
        else:
            a_rows = sorted(
                raw_results.get("_asn_rows") or [],
                key=lambda r: (-int(r["session_count"]), int(r["k"])),
            )
            result["rebuffer_by_asn"] = [
                {
                    "asn": int(row["k"]),
                    "label": "",
                    "rebuffer_rate": round_fn(row.get("rebuffer_rate")),
                    "session_count": int(row["session_count"]),
                    "avg_bitrate": round_fn(_pick(row, "avg_br")),
                    "avg_buffer_length": round_fn(_pick(row, "avg_bl")),
                }
                for row in a_rows
            ]

    dim_by_kind: dict[str, list[dict[str, Any]]] = {}
    for row in _merge_dim_rows(raw_results.get("_dim_rows") or [], raw_results.get("_gap_dim_rows") or []):
        dim_by_kind.setdefault(str(row.get("dimension") or ""), []).append(row)
    sess_by_kind: dict[str, dict[str, int]] = {}
    for row in (*(raw_results.get("_sdim_rows") or []), *(raw_results.get("_ladder_sess_rows") or [])):
        sess_by_kind.setdefault(str(row.get("kind") or ""), {})[str(row.get("k") or "")] = int(
            row.get("session_count") or 0
        )

    if req_ot and has["ot"]:
        ot_rows = sorted(
            dim_by_kind.get("ot", []),
            key=lambda r: (-float(r["request_count"] or 0.0), str(r["value"])),
        )
        result["object_type_dist"] = [
            {"object_type": row["value"], "request_count": int(round(float(row["request_count"] or 0.0)))}
            for row in ot_rows
        ]

    if req_sf and has["sf"] and sessions_known:
        if sess_gap_raw:
            if "streaming_format_dist" in raw_non_add:
                result["streaming_format_dist"] = raw_non_add["streaming_format_dist"]
        else:
            sf_items = sorted(sess_by_kind.get("sf", {}).items(), key=lambda kv: (-kv[1], kv[0]))
            result["streaming_format_dist"] = [
                {"streaming_format": key, "session_count": count} for key, count in sf_items
            ]

    if req_ladder and has["br"]:
        if sess_gap_raw and sessions_known:
            if "bitrate_ladder" in raw_non_add:
                result["bitrate_ladder"] = raw_non_add["bitrate_ladder"]
        else:
            all_ladder = dim_by_kind.get("ladder", [])
            if has_video_filter:
                filtered_ladder = [r for r in all_ladder if not str(r["value"]).startswith("all:")]
            else:
                pref_all = [r for r in all_ladder if str(r["value"]).startswith("all:")]
                filtered_ladder = pref_all if pref_all else all_ladder
            ladder_rows = sorted(
                filtered_ladder,
                key=lambda r: int(str(r["value"]).removeprefix("all:")),
            )
            ladder_sess = sess_by_kind.get("ladder", {})
            result["bitrate_ladder"] = [
                {
                    "tier": bitrate_ladder_tiers[int(str(row["value"]).removeprefix("all:"))],
                    "request_count": int(round(float(row.get("request_count") or 0.0))),
                    "session_count": ladder_sess.get(str(row["value"]), 0) if sessions_known else None,
                    "avg_bitrate": round_fn(_safe_ratio(row.get("br_sum"), row.get("br_cnt"))),
                    "rebuffer_rate": (
                        round_fn(float(row.get("bs_true_cnt") or 0.0) * 100.0 / float(row["request_count"]))
                        if has_bs_effective and float(row.get("request_count") or 0.0) > 0.0
                        else None
                    ),
                }
                for row in ladder_rows
                if int(str(row["value"]).removeprefix("all:")) in bitrate_ladder_tiers
            ]

    if req_st and has["st"]:
        if sess_gap_raw and sessions_known:
            if "stream_type_dist" in raw_non_add:
                result["stream_type_dist"] = raw_non_add["stream_type_dist"]
        else:
            st_sess = sess_by_kind.get("st", {})
            st_rows = sorted(
                dim_by_kind.get("st", []),
                key=lambda r: (-(st_sess.get(str(r["value"]), 0) if sessions_known else 0), str(r["value"])),
            )
            result["stream_type_dist"] = [
                {
                    "stream_type": row["value"],
                    "session_count": st_sess.get(str(row["value"]), 0) if sessions_known else None,
                    "request_count": int(round(float(row.get("request_count") or 0.0))),
                }
                for row in st_rows
            ]

    if want_overview:
        br_s, br_c = ("br_sum_v", "br_cnt_v") if has_video_filter else ("br_sum_all", "br_cnt_all")
        bl_s, bl_c = ("bl_sum_v", "bl_cnt_v") if has_video_filter else ("bl_sum_all", "bl_cnt_all")
        if sess_gap_raw and sessions_known and "overview" in raw_non_add:
            raw_ov = raw_non_add["overview"]
            result["overview"] = {
                "active_sessions": raw_ov.get("active_sessions"),
                "rebuffer_rate": raw_ov.get("rebuffer_rate"),
                "avg_bitrate": (
                    round_fn(_safe_ratio(sum_overall.get(br_s), sum_overall.get(br_c))) if has["br"] else None
                ),
                "avg_buffer_length": (
                    round_fn(_safe_ratio(sum_overall.get(bl_s), sum_overall.get(bl_c))) if has["bl"] else None
                ),
                "median_throughput": raw_ov.get("median_throughput") if has["mtp"] else None,
                "peak_viewers": raw_ov.get("peak_viewers"),
                "avg_session_duration": raw_ov.get("avg_session_duration"),
            }
        else:
            sess_overall = raw_results.get("_sess_overall") or {}
            raw_sessions = int(sess_overall.get("session_count") or 0)
            rebuffer_sessions = int(sess_overall.get("rebuffer_sessions") or 0)
            rebuffer_rate = (rebuffer_sessions * 100.0 / raw_sessions) if raw_sessions > 0 else None
            pos_cnt = int(sess_overall.get("pos_dur_cnt") or 0)
            avg_duration = (float(sess_overall.get("pos_dur_sum") or 0.0) / pos_cnt) if pos_cnt > 0 else None
            if stitch_overview_mtp:
                med_mtp = _exact_hist_median_from_maps(
                    (
                        sum_overall.get("_ov_mtp_m"),
                        (raw_results.get("_gap_summary_overall") or {}).get("_ov_mtp_m"),
                    )
                )
            elif uncovered_has_events:
                med_mtp = (raw_non_add.get("overview") or {}).get("median_throughput") if has["mtp"] else None
            elif req_ts["throughput_ts"] and has["mtp"]:
                q_col = "_mtp_q" if has_video_filter else "_mtp_q_all"
                med_mtp = _q_item(sum_overall, q_col, 0)
            else:
                m_col = "_med_mtp_v" if has_video_filter else "_med_mtp_all"
                med_mtp = _scalar_float(sum_overall.get(m_col))
            result["overview"] = {
                "active_sessions": raw_sessions if sessions_known else None,
                "rebuffer_rate": round_fn(rebuffer_rate) if sessions_known and has_bs_effective else None,
                "avg_bitrate": (
                    round_fn(_safe_ratio(sum_overall.get(br_s), sum_overall.get(br_c))) if has["br"] else None
                ),
                "avg_buffer_length": (
                    round_fn(_safe_ratio(sum_overall.get(bl_s), sum_overall.get(bl_c))) if has["bl"] else None
                ),
                "median_throughput": round_fn(med_mtp) if has["mtp"] else None,
                "peak_viewers": int(raw_results.get("_peak_viewers") or 0) if sessions_known else None,
                "avg_session_duration": (
                    int(round(float(avg_duration))) if sessions_known and avg_duration is not None else None
                ),
            }

    if "rebuffer_by_asn" in result and not (sess_gap_raw and sessions_known):
        trace.run(
            "asn_labels",
            lambda: enrich_asn_rows(
                result["rebuffer_by_asn"],
                service.service_id,
                asn_key="asn",
                name_lookup=asn_names_fn,
            ),
            activity="overhead",
        )
    result["section_timings"] = trace.timings()
    return result
