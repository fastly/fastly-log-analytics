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
    core_h_start = floor_utc_hour(rollup_start)
    core_h_end = ceil_utc_hour(rollup_end)
    if core_h_start >= core_h_end:
        return None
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
    return _ch_ssa(
        "_cdf_p",
        f"arraySort(x -> x.1, {zip_expr})",
        _ch_ssa(
            "_cdf_c",
            "arrayCumSum(x -> x.2, _cdf_p)",
            _ch_ssa(
                "_cdf_t",
                "if(empty(_cdf_c), 0.0, toFloat64(_cdf_c[length(_cdf_c)]))",
                "if(_cdf_t > 0, "
                "arrayMap(k -> if(k = 0, 0.0, 100.0 * pow(600000.0, (toFloat64(k) - 256.0 + 0.5) / 672.0)), "
                f"arrayMap(q -> arrayFirst((p, c) -> c >= q * _cdf_t, _cdf_p, _cdf_c).1, [{q_list}])), "
                "CAST([], 'Array(Float64)'))",
            ),
        ),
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


def _exact_hist_cdf_from_maps(
    maps: Sequence[Mapping[Any, Any] | None],
    quantiles: tuple[float, ...],
) -> list[float]:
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
        return []
    total = sum(merged.values())
    if not (total > 0.0 and math.isfinite(total)):
        return []
    sorted_slots = sorted(merged)
    out: list[float] = []
    cum = 0.0
    idx = 0
    for q in quantiles:
        target = q * total
        while idx < len(sorted_slots) and cum < target:
            cum += merged[sorted_slots[idx]]
            idx += 1
        slot = sorted_slots[max(0, idx - 1)]
        if slot == 0:
            out.append(0.0)
        else:
            val = 100.0 * math.pow(600000.0, (float(slot) - 256.0 + 0.5) / 672.0)
            if not math.isfinite(val):
                return []
            out.append(val)
    return out


def _exact_hist_median_from_maps(maps: Sequence[Mapping[Any, Any] | None]) -> float | None:
    vals = _exact_hist_cdf_from_maps(maps, (0.5,))
    return vals[0] if vals else None


def _edge_ladder_mask_sql() -> str:
    tier_expr = "multiIf(br < 1000, 1, br < 2500, 2, br < 5000, 3, br < 10000, 4, 5)"
    return (
        "toUInt16(groupBitOr(if(br IS NOT NULL AND br > 0 AND (ot = 'v' OR ot = ''), "
        f"bitShiftLeft(toUInt16(1), toUInt16({tier_expr} + if(ot = 'v', -1, 4))), toUInt16(0))))"
    )


def _cmcd_gated_col(col: str, *, alias: str | None = None, is_float: bool = False, weighted_only: bool = False) -> str:
    if weighted_only:
        expr = f"w_{col}"
    else:
        old_expr = col if is_float else f"toFloat64({col})"
        expr = f"if(semantic_version >= {CMCD_ROLLUP_SEMANTIC_VERSION}, w_{col}, {old_expr})"
    return f"{expr} AS {alias}" if alias else expr


def _cmcd_gated_hist(col: str, *, alias: str | None = None, weighted_only: bool = False) -> str:
    expr = (
        f"w_{col}"
        if weighted_only
        else f"if(semantic_version >= {CMCD_ROLLUP_SEMANTIC_VERSION}, w_{col}, CAST({col}, 'Map(UInt16, Float64)'))"
    )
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
        "min(m_min_ver) AS min_sem_ver",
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
                    toUInt8(if(countIf(is_vis) > 0, minIf(semantic_version, is_vis), 255)) AS min_ver,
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
                    toUInt8(if(countIf(is_vis) > 0, minIf(semantic_version, is_vis), 255)),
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
                    toUInt8(255),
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
                    toUInt8(if(countIf(is_vis) > 0, minIf(semantic_version, is_vis), 255)),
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
                    countIf(semantic_version NOT IN ({_CMCD_MIN_SUPPORTED_SEMANTIC_VERSION}, {{sem_ver:UInt8}})) AS bad_ver,
                    toUInt8(min(semantic_version)) AS min_ver
                FROM {CMCD_SUMMARY_TABLE}
                WHERE {sum_where}
                GROUP BY bucket_start"""
        dim_branch = f"""
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(1), toUInt8(0), toUInt8(0),
                    countIf(semantic_version NOT IN ({_CMCD_MIN_SUPPORTED_SEMANTIC_VERSION}, {{sem_ver:UInt8}})),
                    toUInt8(min(semantic_version))
                FROM {CMCD_DIMS_TABLE}
                WHERE {dim_where}
                GROUP BY bucket_start"""
        sess_core_branch = (
            f"""
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(0), toUInt8(1), toUInt8(0),
                    toUInt64(0),
                    toUInt8(255)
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
                    countIf(semantic_version NOT IN ({_CMCD_MIN_SUPPORTED_SEMANTIC_VERSION}, {{sem_ver:UInt8}})),
                    toUInt8(min(semantic_version))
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
                sum(bad_ver) AS m_bad_ver,
                min(min_ver) AS m_min_ver{outer_unf_agg}
            FROM ({sum_branch}
                UNION ALL{dim_branch}
                UNION ALL{sess_branch}
                UNION ALL
                SELECT
                    bucket_start,
                    toUInt64(0), toUInt32(0), toFloat64(0),
                    toUInt8(0), toUInt8(0), toUInt8(0), toUInt8(1),
                    toUInt64(0), toUInt8(255){agg_unf_cols}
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
    raw_min_sem_ver = cov.get("min_sem_ver")
    try:
        min_sem_ver = int(raw_min_sem_ver) if raw_min_sem_ver is not None else 0
    except (TypeError, ValueError):
        min_sem_ver = 0
    weighted_only = min_sem_ver >= CMCD_ROLLUP_SEMANTIC_VERSION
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
        *,
        sealed_extra_where: str = "",
    ) -> str:
        if session_hourly_plan is None or not session_hourly_plan.clean_pairs:
            return (
                f"SELECT {minute_cols} FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} AND ({minute_extra_where})"
            )
        sealed_cond = f" AND ({sealed_extra_where})" if sealed_extra_where else ""
        sealed_sql = (
            f"SELECT {sealed_cols} FROM {table} "
            f"PREWHERE service_id={{service_id:String}} AND {_cmcd_hourly_bounds_sql(session_hourly_plan.clean_pairs)} "
            f"WHERE {_cmcd_hourly_pairs_cond_sql('bucket_start', session_hourly_plan.clean_pairs)}{sealed_cond}"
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
    gap_bkt_in = f"bucket_ts IN ({', '.join(str(e) for e in sorted(gap_bucket_epochs))})" if gap_bucket_epochs else ""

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
        empty_map_sql = "CAST(map(), 'Map(UInt16, Float64)')"
        empty_arr_sql = "CAST([], 'Array(Float64)')"
        extra_q_dummies: list[tuple[str, str]] = []
        outer_q_exprs: list[str] = []
        if req_ts["buffer_health_ts"] and has["bl"]:
            sel.append("sumMapIf(bl_hist, ot = 'v') AS _bl_m" if has_video_filter else "sumMap(bl_hist) AS _bl_m")
            q_alias = "_bl_q" if has_video_filter else "_bl_q_all"
            if gap_bkt_in:
                outer_q_exprs.append(
                    f"if(is_overall = 0 AND {gap_bkt_in}, {empty_arr_sql}, {_exact_hist_cdf_sql('_bl_m', (0.5, 0.95))}) AS {q_alias}"
                )
                outer_q_exprs.append(f"if(is_overall = 0 AND {gap_bkt_in}, _bl_m, {empty_map_sql}) AS _bl_gap_m")
                extra_q_dummies.append((q_alias, empty_arr_sql))
                extra_q_dummies.append(("_bl_gap_m", empty_map_sql))
            else:
                outer_q_exprs.append(f"{_exact_hist_cdf_sql('_bl_m', (0.5, 0.95))} AS {q_alias}")
                extra_q_dummies.append((q_alias, empty_arr_sql))
        if req_ts["throughput_ts"] and has["mtp"]:
            sel.append("sumMapIf(mtp_hist, ot = 'v') AS _mtp_m" if has_video_filter else "sumMap(mtp_hist) AS _mtp_m")
            q_alias = "_mtp_q" if has_video_filter else "_mtp_q_all"
            if gap_bkt_in:
                outer_q_exprs.append(
                    f"if(is_overall = 0 AND {gap_bkt_in}, {empty_arr_sql}, {_exact_hist_cdf_sql('_mtp_m', (0.5, 0.95, 0.99))}) AS {q_alias}"
                )
                outer_q_exprs.append(f"if(is_overall = 0 AND {gap_bkt_in}, _mtp_m, {empty_map_sql}) AS _mtp_gap_m")
                extra_q_dummies.append((q_alias, empty_arr_sql))
                extra_q_dummies.append(("_mtp_gap_m", empty_map_sql))
            else:
                outer_q_exprs.append(f"{_exact_hist_cdf_sql('_mtp_m', (0.5, 0.95, 0.99))} AS {q_alias}")
                extra_q_dummies.append((q_alias, empty_arr_sql))
            if stitch_overview_mtp:
                outer_q_exprs.append(f"if(is_overall = 1, _mtp_m, {empty_map_sql}) AS _ov_mtp_m")
                extra_q_dummies.append(("_ov_mtp_m", empty_map_sql))
        elif want_overview and has["mtp"] and (not uncovered_has_events or stitch_overview_mtp):
            sel.append("sumMapIf(mtp_hist, ot = 'v') AS _mtp_m" if has_video_filter else "sumMap(mtp_hist) AS _mtp_m")
            if stitch_overview_mtp:
                outer_q_exprs.append(f"if(is_overall = 1, _mtp_m, {empty_map_sql}) AS _ov_mtp_m")
                extra_q_dummies.append(("_ov_mtp_m", empty_map_sql))
            else:
                empty_f64 = "CAST(0.0, 'Float64')"
                med_alias = "_med_mtp_v" if has_video_filter else "_med_mtp_all"
                outer_q_exprs.append(f"{_exact_hist_median_sql('_mtp_m', empty_expr=empty_f64)} AS {med_alias}")
                extra_q_dummies.append((med_alias, empty_f64))
        if need_ts_group and want_overview:
            group_sql = "GROUP BY GROUPING SETS ((bucket_ts), ())"
        elif need_ts_group:
            group_sql = "GROUP BY bucket_ts"
        else:
            group_sql = ""
        sum_base_cols = (
            f"is_overall, bucket_ts, events, bs_true_cnt, su_true_cnt, "
            f"{br_sum_col}, {br_cnt_col}, {bl_sum_col}, {bl_cnt_col}, {util_sum_col}, {util_cnt_col}"
        )
        summary_inner = (
            f"SELECT {', '.join(sel)} FROM ("
            "SELECT toUnixTimestamp(toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND)) AS bucket_ts, "
            f"ot, "
            f"{_cmcd_gated_col('events', alias='events', weighted_only=weighted_only)}, "
            f"{_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt', weighted_only=weighted_only)}, "
            f"{_cmcd_gated_col('su_true_cnt', alias='su_true_cnt', weighted_only=weighted_only)}, "
            f"{_cmcd_gated_col('br_sum', alias='br_sum', is_float=True, weighted_only=weighted_only)}, "
            f"{_cmcd_gated_col('br_cnt', alias='br_cnt', weighted_only=weighted_only)}, "
            f"{_cmcd_gated_col('bl_sum', alias='bl_sum', is_float=True, weighted_only=weighted_only)}, "
            f"{_cmcd_gated_col('bl_cnt', alias='bl_cnt', weighted_only=weighted_only)}, "
            f"{_cmcd_gated_col('util_sum', alias='util_sum', is_float=True, weighted_only=weighted_only)}, "
            f"{_cmcd_gated_col('util_cnt', alias='util_cnt', weighted_only=weighted_only)}, "
            f"{_cmcd_gated_hist('bl_hist', alias='bl_hist', weighted_only=weighted_only)}, "
            f"{_cmcd_gated_hist('mtp_hist', alias='mtp_hist', weighted_only=weighted_only)} "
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
                f"sum({_cmcd_gated_col('request_count', weighted_only=weighted_only)}) AS events",
                f"sum({_cmcd_gated_col('bs_true_cnt', weighted_only=weighted_only)}) AS bs_true_cnt",
                "toFloat64(0) AS su_true_cnt",
                f"sum({_cmcd_gated_col('br_sum', is_float=True, weighted_only=weighted_only)}) AS {br_sum_col}",
                f"sum({_cmcd_gated_col('br_cnt', weighted_only=weighted_only)}) AS {br_cnt_col}",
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
                        bool(gap_bucket_epochs),
                        True,
                    )
                return _gap_summary_cb(
                    uncovered_spans,
                    has_video_filter,
                    req_ts,
                    want_overview,
                    bucket_seconds,
                    bool(gap_bucket_epochs),
                )

            tasks.append(("gap_summary", _run_gap_summary))
    elif dim_names:
        dims_sql = (
            "/* cmcd_rollup:dims */ SELECT dimension, value, "
            f"sum({_cmcd_gated_col('request_count', weighted_only=weighted_only)}) AS request_count, "
            f"sum({_cmcd_gated_col('bs_true_cnt', weighted_only=weighted_only)}) AS bs_true_cnt, "
            f"sum({_cmcd_gated_col('br_sum', is_float=True, weighted_only=weighted_only)}) AS br_sum, "
            f"sum({_cmcd_gated_col('br_cnt', weighted_only=weighted_only)}) AS br_cnt "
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
    need_content_sess = req_content and has["cid"] and not defer_top_content and not (sess_gap_raw and sessions_known)
    need_country_sess = req_country and has_country and has_bs_effective and sessions_known and not sess_gap_raw
    need_asn_sess = req_asn and has_asn and has_bs_effective and sessions_known and not sess_gap_raw
    ladder_tiers = sorted(bitrate_ladder_tiers) if need_ladder_sess else []
    ladder_agg_sql = ", groupBitOr(ladder_mask) AS ladder_mask" if ladder_tiers else ""
    ladder_col_sql = ", ladder_mask" if ladder_tiers else ""
    ladder_cnt_cols = "".join(
        f", toUInt64(countIf(is_sess = 1 AND bitAnd(sess_ladder, {(1 << (tier - 1)) if has_video_filter else (1 << (tier + 4))}) != 0)) AS _l{tier}"
        for tier in ladder_tiers
    )
    ladder_cnt_cols_direct = "".join(
        f", toUInt64(countIf(bitAnd(sess_ladder, {(1 << (tier - 1)) if has_video_filter else (1 << (tier + 4))}) != 0)) AS _l{tier}"
        for tier in ladder_tiers
    )
    dur_bkt_ms_expr = (
        "toUInt8(multiIf("
        "(last_ts_ms - first_ts_ms) < 30000, 1, "
        "(last_ts_ms - first_ts_ms) < 120000, 2, "
        "(last_ts_ms - first_ts_ms) < 300000, 3, "
        "(last_ts_ms - first_ts_ms) < 600000, 4, "
        "(last_ts_ms - first_ts_ms) < 1800000, 5, "
        "(last_ts_ms - first_ts_ms) < 3600000, 6, 7))"
    )
    new_bkt_expr = (
        "toUInt32(toUnixTimestamp(toStartOfInterval("
        "fromUnixTimestamp64Milli(first_ts_ms), INTERVAL {bucket_seconds:UInt32} SECOND)))"
    )
    null_f64 = "CAST(NULL, 'Nullable(Float64)')"
    edge_br_cond = "ot = 'v' AND br IS NOT NULL" if has_video_filter else "br IS NOT NULL"
    edge_bl_cond = "ot = 'v' AND bl IS NOT NULL" if has_video_filter else "bl IS NOT NULL"
    edge_mtp_cond = (
        "ot = 'v' AND mtp IS NOT NULL AND isFinite(ifNull(mtp, 0.0))"
        if has_video_filter
        else "mtp IS NOT NULL AND isFinite(ifNull(mtp, 0.0))"
    )
    use_edge_bd = bool(edge_sess_stitch and raw_gap_sessions_sql_fn is not None)

    def _unpack_session_rows(rows: list[dict[str, Any]], *, include_life: bool) -> dict[str, Any]:
        out: dict[str, Any] = {}
        ts_rows: list[dict[str, Any]] = []
        new_sessions: dict[str, int] = {}
        dur_rows: list[dict[str, Any]] = []
        ladder_rows: list[dict[str, Any]] = []
        c_rows: list[dict[str, Any]] = []
        a_rows: list[dict[str, Any]] = []
        co_rows: list[dict[str, Any]] = []
        sd_rows: list[dict[str, Any]] = []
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
                if want_overview:
                    out["_sess_overall"] = row
                for tier in ladder_tiers:
                    l_cnt = int(row.get(f"_l{tier}") or 0)
                    if l_cnt > 0:
                        l_key = str(tier) if has_video_filter else f"all:{tier}"
                        ladder_rows.append({"kind": "ladder", "k": l_key, "session_count": l_cnt})
            elif kind == "new_sessions":
                new_sessions[format_bucket_ts(row["k"])] = int(row.get("session_count") or 0)
            elif kind == "duration":
                dur_rows.append(row)
            elif kind == "content":
                c_rows.append(row)
            elif kind == "asn":
                a_rows.append(row)
            elif kind == "country":
                co_rows.append(row)
            elif kind in ("sf", "st"):
                sd_rows.append(row)
        if include_life and need_sess_ts:
            ts_rows.sort(key=lambda r: int(r["bucket_ts"]))
            out["_peak_viewers"] = max((int(r.get("concurrent_sessions") or 0) for r in ts_rows), default=0)
            if req_ts["sessions_ts"]:
                out["_sess_ts"] = ts_rows
                out["_new_sessions"] = new_sessions
        if include_life and want_duration_dist:
            dur_rows.sort(key=lambda r: int(r["k"]))
            out["session_duration_dist"] = [
                {"duration_bucket": duration_buckets[int(r["k"])], "session_count": int(r["session_count"] or 0)}
                for r in dur_rows
            ]
            out["_dur_rows"] = dur_rows
        if ladder_rows:
            out["_ladder_sess_rows"] = ladder_rows
        if c_rows:
            out["_content_rows"] = c_rows
        if a_rows:
            out["_asn_rows"] = a_rows
        if co_rows:
            out["_country_rows"] = co_rows
        if sd_rows:
            out["_sdim_rows"] = sd_rows
        return out

    def _build_country_body() -> str:
        if session_hourly_plan is not None and session_hourly_plan.clean_pairs:
            country_src = _split_hourly_session_src(
                CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE,
                f"country, sid_h, bs_true_cnt, {mtp_col} AS _mh",
                f"country, sid_h, {_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt', weighted_only=weighted_only)}, "
                f"{_cmcd_gated_hist(mtp_col, alias='_mh', weighted_only=weighted_only)}",
                "country != ''",
            )
        else:
            country_src = (
                f"SELECT country, sid_h, "
                f"{_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt', weighted_only=weighted_only)}, "
                f"{_cmcd_gated_hist(mtp_col, alias='_mh', weighted_only=weighted_only)} "
                f"FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {sess_where} AND country != ''"
            )
        if use_edge_bd and raw_gap_sessions_sql_fn is not None:
            edge_country_cols = ["sid", "country", "bs", "mtp", "mtp_slot", *(["ot"] if has_video_filter else [])]
            edge_country_ev = raw_gap_sessions_sql_fn(edge_spans, edge_country_cols)
            edge_country = (
                f"SELECT country, {_blake2b_64_be_sql('sid')} AS sid_h, bs_true_cnt, _mh FROM ("
                "SELECT country, sid, toFloat64(sumIf(sample_w, bs = 1)) AS bs_true_cnt, "
                f"CAST(sumMapIf([mtp_slot], [sample_w], {edge_mtp_cond}), 'Map(UInt16, Float64)') AS _mh "
                f"FROM ({edge_country_ev}) WHERE country != '' GROUP BY country, sid)"
            )
            country_src = f"{country_src} UNION ALL {edge_country}"
        return (
            "SELECT 'country' AS kind, country AS k, "
            "toUInt64(count()) AS session_count, "
            "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
            f"{null_f64} AS {br_alias}, {null_f64} AS {bl_alias}, "
            f"toNullable(sumIf({mtp_alias} * {req_alias}, {req_alias} > 0 AND isFinite({mtp_alias})) "
            f"/ nullIf(sumIf({req_alias}, {req_alias} > 0 AND isFinite({mtp_alias})), 0)) AS {mtp_alias} "
            "FROM ("
            "SELECT country, sid_h, had_reb, "
            f"{_exact_hist_median_sql('_mh')} AS {mtp_alias}, "
            f"arraySum(mapValues(_mh)) AS {req_alias} "
            "FROM ("
            "SELECT country, sid_h, max(bs_true_cnt) > 0 AS had_reb, sumMap(_mh) AS _mh "
            f"FROM ({country_src}) GROUP BY country, sid_h"
            ")"
            ") GROUP BY country ORDER BY session_count DESC, k ASC LIMIT {top_n:UInt32}"
        )

    def _build_life_outer_clause(*, has_row_branch: bool) -> tuple[str, str, str, str, str]:
        want_overall_row = want_overview or bool(ladder_tiers)
        outer_gsets: list[str] = []
        kind_arms: list[str] = []
        k_arms: list[str] = []
        g_selects: list[str] = []
        having_arms: list[str] = []
        active_g_vars: list[str] = []
        if has_row_branch:
            outer_gsets.append("(kind, k, k_ord)")
            g_selects.append("grouping(kind) AS g_kind")
            active_g_vars.append("g_kind")
            kind_arms.append("g_kind = 0, kind")
            k_arms.append("g_kind = 0, k")
            having_arms.append("(g_kind = 0 AND kind != 'sess')")
        if req_ts["sessions_ts"]:
            outer_gsets.append("(is_sess, new_bkt)")
            g_selects.append("grouping(new_bkt) AS g_nb")
            active_g_vars.append("g_nb")
            kind_arms.append("g_nb = 0, 'new_sessions'")
            k_arms.append("g_nb = 0, toString(new_bkt)")
            having_arms.append("(g_nb = 0 AND is_sess = 1)")
        if want_duration_dist:
            outer_gsets.append("(is_sess, dur_bkt)")
            g_selects.append("grouping(dur_bkt) AS g_db")
            active_g_vars.append("g_db")
            kind_arms.append("g_db = 0, 'duration'")
            k_arms.append("g_db = 0, toString(dur_bkt)")
            having_arms.append("(g_db = 0 AND is_sess = 1)")
        if want_overall_row:
            outer_gsets.append("(is_sess)")
            overall_cond = " AND ".join(f"{gv} = 1" for gv in active_g_vars)
            having_arms.append(f"({overall_cond} AND is_sess = 1)" if overall_cond else "(is_sess = 1)")
        if len(outer_gsets) == 1:
            only = outer_gsets[0]
            if only == "(is_sess)":
                return "", "'overall'", "''", "", "WHERE is_sess = 1"
            if only == "(is_sess, new_bkt)":
                return "", "'new_sessions'", "toString(new_bkt)", "GROUP BY new_bkt", "WHERE is_sess = 1"
            return "", "'duration'", "toString(dur_bkt)", "GROUP BY dur_bkt", "WHERE is_sess = 1"
        if want_overall_row:
            kind_sql = f"multiIf({', '.join(kind_arms)}, 'overall')"
            k_sql = f"multiIf({', '.join(k_arms)}, '')"
        else:
            kind_sql = f"multiIf({', '.join(kind_arms[:-1])}, {kind_arms[-1].split(', ', 1)[1]})"
            k_sql = f"multiIf({', '.join(k_arms[:-1])}, {k_arms[-1].split(', ', 1)[1]})"
        return (
            ", ".join(g_selects),
            kind_sql,
            k_sql,
            f"GROUP BY GROUPING SETS ({', '.join(outer_gsets)}) HAVING {' OR '.join(having_arms)}",
            "",
        )

    if req_content and has["cid"] and defer_top_content and not (sess_gap_raw and sessions_known):
        if raw_top_content_fn is not None:
            tasks.append(("top_content_raw", lambda: {"_top_content_raw": raw_top_content_fn(has_video_filter)}))

    if session_hourly_plan is None:
        # Unsealed path: at most 2 scans of cmcd_session_minute.
        # Scan 1: rebuffer_by_country alone so mtp_hist is never replicated across scalar grouping sets.
        # Scan 2: fuse top_content + rebuffer_by_asn + sf + st + sessions_life_ts with fixed-width scalars only.
        scalar_bd_tags: list[str] = []
        if need_content_sess:
            scalar_bd_tags.append("top_content")
        if need_asn_sess:
            scalar_bd_tags.append("rebuffer_by_asn")
        if need_sf_sess or need_st_sess:
            scalar_bd_tags.append("session_dims")
        has_scalar_bd = bool(scalar_bd_tags)
        has_sess_life_or_ts = need_sess_ts or need_sess_life

        if need_country_sess:
            country_tag = "session_breakdowns:rebuffer_by_country" if has_scalar_bd else "rebuffer_by_country"
            country_sql = f"/* cmcd_rollup:{country_tag} */ {_build_country_body()}"

            def _run_country_unsealed(sql_text: str = country_sql) -> dict[str, Any]:
                return _unpack_session_rows(execute(sql_text, params), include_life=False)

            tasks.append(("rebuffer_by_country", _run_country_unsealed))

        if has_scalar_bd or has_sess_life_or_ts:
            need_bs_agg = need_content_sess or need_asn_sess or need_sess_ts or need_sess_life
            need_br_bl_agg = need_content_sess or need_asn_sess

            int_cols: list[str] = []
            dim_nonempty_conds: list[str] = []
            if need_sess_ts:
                int_cols.append(
                    "toUInt32(toUnixTimestamp(toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND))) AS bucket_ts"
                )
            int_cols.append("sid_h")
            if need_content_sess:
                int_cols.append("cid")
                dim_nonempty_conds.append("cid != ''")
            if need_asn_sess:
                int_cols.append("asn")
                dim_nonempty_conds.append("asn > 0")
            if need_sf_sess:
                int_cols.append("sf")
                dim_nonempty_conds.append("sf != ''")
            if need_st_sess:
                int_cols.append("st")
                dim_nonempty_conds.append("st != ''")
            if need_sess_life:
                int_cols.append("toInt64(first_ts_ms) AS first_ts_ms")
                int_cols.append("toInt64(last_ts_ms) AS last_ts_ms")
            if need_bs_agg:
                int_cols.append(_cmcd_gated_col("bs_true_cnt", alias="bs_true_cnt", weighted_only=weighted_only))
            if ladder_tiers:
                int_cols.append("ladder_mask")
            if need_br_bl_agg:
                int_cols.append(
                    _cmcd_gated_col(br_sum_col, alias=br_sum_col, is_float=True, weighted_only=weighted_only)
                )
                int_cols.append(_cmcd_gated_col(br_cnt_col, alias=br_cnt_col, weighted_only=weighted_only))
                int_cols.append(
                    _cmcd_gated_col(bl_sum_col, alias=bl_sum_col, is_float=True, weighted_only=weighted_only)
                )
                int_cols.append(_cmcd_gated_col(bl_cnt_col, alias=bl_cnt_col, weighted_only=weighted_only))

            fused_where = sess_where if has_sess_life_or_ts else f"{sess_where} AND ({' OR '.join(dim_nonempty_conds)})"
            fused_src = f"SELECT {', '.join(int_cols)} FROM {CMCD_SESSION_MINUTE_TABLE} WHERE {fused_where}"

            if use_edge_bd and raw_gap_sessions_sql_fn is not None:
                edge_cols_set: dict[str, None] = {"sid": None}
                edge_group_cols: list[str] = []
                edge_outer_cols: list[str] = []
                edge_inner_cols: list[str] = []
                if need_sess_ts:
                    edge_cols_set["ts"] = None
                    edge_inner_cols.append(
                        "toUInt32(toUnixTimestamp(toStartOfInterval(ts, INTERVAL {bucket_seconds:UInt32} SECOND))) AS bucket_ts"
                    )
                    edge_group_cols.append("bucket_ts")
                    edge_outer_cols.append("bucket_ts")
                edge_group_cols.append("sid")
                edge_outer_cols.append(f"{_blake2b_64_be_sql('sid')} AS sid_h")
                for active_flag, col_name in (
                    (need_content_sess, "cid"),
                    (need_asn_sess, "asn"),
                    (need_sf_sess, "sf"),
                    (need_st_sess, "st"),
                ):
                    if active_flag:
                        edge_cols_set[col_name] = None
                        edge_inner_cols.append(col_name)
                        edge_group_cols.append(col_name)
                        edge_outer_cols.append(col_name)
                if need_sess_life:
                    edge_cols_set["ts"] = None
                    edge_inner_cols.append("toInt64(min(toUnixTimestamp64Milli(ts))) AS first_ts_ms")
                    edge_inner_cols.append("toInt64(max(toUnixTimestamp64Milli(ts))) AS last_ts_ms")
                    edge_outer_cols.extend(("first_ts_ms", "last_ts_ms"))
                if need_bs_agg:
                    edge_cols_set["bs"] = None
                    edge_inner_cols.append("toFloat64(sumIf(sample_w, bs = 1)) AS bs_true_cnt")
                    edge_outer_cols.append("bs_true_cnt")
                if ladder_tiers:
                    edge_cols_set["ot"] = None
                    edge_cols_set["br"] = None
                    edge_inner_cols.append(f"{_edge_ladder_mask_sql()} AS ladder_mask")
                    edge_outer_cols.append("ladder_mask")
                if need_br_bl_agg:
                    edge_cols_set["br"] = None
                    edge_cols_set["bl"] = None
                    if has_video_filter:
                        edge_cols_set["ot"] = None
                    edge_inner_cols.append(f"toFloat64(sumIf(br * sample_w, {edge_br_cond})) AS {br_sum_col}")
                    edge_inner_cols.append(f"toFloat64(sumIf(sample_w, {edge_br_cond})) AS {br_cnt_col}")
                    edge_inner_cols.append(f"toFloat64(sumIf(bl * sample_w, {edge_bl_cond})) AS {bl_sum_col}")
                    edge_inner_cols.append(f"toFloat64(sumIf(sample_w, {edge_bl_cond})) AS {bl_cnt_col}")
                    edge_outer_cols.extend((br_sum_col, br_cnt_col, bl_sum_col, bl_cnt_col))
                edge_inner_cols.append("sid")
                edge_ev = raw_gap_sessions_sql_fn(edge_spans, list(edge_cols_set))
                edge_where = "" if has_sess_life_or_ts else f"WHERE ({' OR '.join(dim_nonempty_conds)})"
                edge_src = (
                    f"SELECT {', '.join(edge_outer_cols)} FROM ("
                    f"SELECT {', '.join(edge_inner_cols)} FROM ({edge_ev}) {edge_where} "
                    f"GROUP BY {', '.join(edge_group_cols)})"
                )
                fused_src = f"{fused_src} UNION ALL {edge_src}"

            inner_gsets: list[str] = []
            inner_g_cols: list[tuple[str, str]] = []
            inner_kind_arms: list[str] = []
            inner_k_arms: list[str] = []
            inner_having_arms: list[str] = []
            if need_content_sess:
                inner_gsets.append("(cid, sid_h)")
                inner_g_cols.append(("g_cid", "cid"))
                inner_kind_arms.append("g_cid = 0, 'content'")
                inner_k_arms.append("g_cid = 0, cid")
                inner_having_arms.append("(g_cid = 0 AND cid != '')")
            if need_asn_sess:
                inner_gsets.append("(asn, sid_h)")
                inner_g_cols.append(("g_asn", "asn"))
                inner_kind_arms.append("g_asn = 0, 'asn'")
                inner_k_arms.append("g_asn = 0, toString(asn)")
                inner_having_arms.append("(g_asn = 0 AND asn > 0)")
            if need_sf_sess:
                inner_gsets.append("(sf, sid_h)")
                inner_g_cols.append(("g_sf", "sf"))
                inner_kind_arms.append("g_sf = 0, 'sf'")
                inner_k_arms.append("g_sf = 0, toString(sf)")
                inner_having_arms.append("(g_sf = 0 AND sf != '')")
            if need_st_sess:
                inner_gsets.append("(st, sid_h)")
                inner_g_cols.append(("g_st", "st"))
                inner_kind_arms.append("g_st = 0, 'st'")
                inner_k_arms.append("g_st = 0, toString(st)")
                inner_having_arms.append("(g_st = 0 AND st != '')")
            if need_sess_ts:
                inner_gsets.append("(bucket_ts, sid_h)")
                inner_g_cols.append(("g_bkt", "bucket_ts"))
                inner_kind_arms.append("g_bkt = 0, 'ts'")
                inner_k_arms.append("g_bkt = 0, toString(bucket_ts)")
                inner_having_arms.append("(g_bkt = 0)")
            if need_sess_life:
                inner_gsets.append("(sid_h)")
                if inner_g_cols:
                    sess_cond = " AND ".join(f"{alias} = 1" for alias, _ in inner_g_cols)
                    inner_having_arms.append(f"({sess_cond})")

            use_inner_gsets = len(inner_gsets) > 1
            inner_selects: list[str] = []
            if use_inner_gsets:
                for g_alias, g_col in inner_g_cols:
                    inner_selects.append(f"grouping({g_col}) AS {g_alias}")
                if need_sess_life:
                    inner_selects.append(f"multiIf({', '.join(inner_kind_arms)}, 'sess') AS kind")
                    inner_selects.append(f"multiIf({', '.join(inner_k_arms)}, '') AS k")
                    sess_cond = " AND ".join(f"{alias} = 1" for alias, _ in inner_g_cols)
                    inner_selects.append(f"toUInt8({sess_cond}) AS is_sess")
                else:
                    inner_selects.append(
                        f"multiIf({', '.join(inner_kind_arms[:-1])}, {inner_kind_arms[-1].split(', ', 1)[1]}) AS kind"
                    )
                    inner_selects.append(
                        f"multiIf({', '.join(inner_k_arms[:-1])}, {inner_k_arms[-1].split(', ', 1)[1]}) AS k"
                    )
                    inner_selects.append("toUInt8(0) AS is_sess")
                if need_asn_sess:
                    inner_selects.append("if(g_asn = 0, asn, toUInt32(0)) AS k_ord")
                else:
                    inner_selects.append("toUInt32(0) AS k_ord")
                inner_group_sql = f"GROUP BY GROUPING SETS ({', '.join(inner_gsets)})"
                inner_having_sql = f"HAVING {' OR '.join(inner_having_arms)}" if inner_having_arms else ""
            else:
                only_inner = inner_gsets[0]
                if only_inner == "(cid, sid_h)":
                    inner_selects.extend(
                        ("'content' AS kind", "cid AS k", "toUInt32(0) AS k_ord", "toUInt8(0) AS is_sess")
                    )
                    inner_group_sql = "GROUP BY cid, sid_h"
                elif only_inner == "(asn, sid_h)":
                    inner_selects.extend(
                        ("'asn' AS kind", "toString(asn) AS k", "asn AS k_ord", "toUInt8(0) AS is_sess")
                    )
                    inner_group_sql = "GROUP BY asn, sid_h"
                elif only_inner == "(sf, sid_h)":
                    inner_selects.extend(
                        ("'sf' AS kind", "toString(sf) AS k", "toUInt32(0) AS k_ord", "toUInt8(0) AS is_sess")
                    )
                    inner_group_sql = "GROUP BY sf, sid_h"
                elif only_inner == "(st, sid_h)":
                    inner_selects.extend(
                        ("'st' AS kind", "toString(st) AS k", "toUInt32(0) AS k_ord", "toUInt8(0) AS is_sess")
                    )
                    inner_group_sql = "GROUP BY st, sid_h"
                elif only_inner == "(bucket_ts, sid_h)":
                    inner_selects.extend(
                        ("'ts' AS kind", "toString(bucket_ts) AS k", "toUInt32(0) AS k_ord", "toUInt8(0) AS is_sess")
                    )
                    inner_group_sql = "GROUP BY bucket_ts, sid_h"
                else:
                    inner_selects.extend(("'sess' AS kind", "'' AS k", "toUInt32(0) AS k_ord", "toUInt8(1) AS is_sess"))
                    inner_group_sql = "GROUP BY sid_h"
                inner_having_sql = ""

            if need_bs_agg:
                inner_selects.append("toUInt8(max(bs_true_cnt) > 0) AS had_reb")
            if need_br_bl_agg:
                inner_selects.append(f"sum({br_sum_col}) AS {br_sum_col}")
                inner_selects.append(f"sum({br_cnt_col}) AS {br_cnt_col}")
                inner_selects.append(f"sum({bl_sum_col}) AS {bl_sum_col}")
                inner_selects.append(f"sum({bl_cnt_col}) AS {bl_cnt_col}")
            if need_sess_life:
                inner_selects.append("min(first_ts_ms) AS first_ts_ms")
                inner_selects.append("max(last_ts_ms) AS last_ts_ms")
            if ladder_tiers:
                inner_selects.append("groupBitOr(ladder_mask) AS sess_ladder")

            inner_sql = (
                f"SELECT {', '.join(inner_selects)} FROM ({fused_src}) {inner_group_sql} {inner_having_sql}".strip()
            )

            has_row_branch = has_scalar_bd or need_sess_ts
            mid_cols = ["kind", "k", "k_ord", "is_sess"]
            if need_bs_agg:
                mid_cols.append("had_reb")
            if need_br_bl_agg:
                mid_cols.extend((br_sum_col, br_cnt_col, bl_sum_col, bl_cnt_col))
            if ladder_tiers:
                mid_cols.append("sess_ladder")
            if need_sess_life:
                mid_cols.append("if(is_sess = 1, (last_ts_ms - first_ts_ms) / 1000.0, 0.0) AS duration")
                if req_ts["sessions_ts"]:
                    mid_cols.append(f"if(is_sess = 1, {new_bkt_expr}, toUInt32(0)) AS new_bkt")
                if want_duration_dist:
                    mid_cols.append(f"if(is_sess = 1, {dur_bkt_ms_expr}, toUInt8(0)) AS dur_bkt")
                mid_sql = f"SELECT {', '.join(mid_cols)} FROM ({inner_sql})"
            else:
                mid_sql = inner_sql

            if need_sess_life:
                g_sel, out_kind_expr, out_k_expr, outer_group_sql, outer_where_sql = _build_life_outer_clause(
                    has_row_branch=has_row_branch
                )
                out_k_ord_expr = "if(g_kind = 0, k_ord, toUInt32(0))" if has_row_branch and g_sel else "toUInt32(0)"
                use_g_kind_guard = has_row_branch and bool(g_sel)
                pos_dur_cols = (
                    "toFloat64(sumIf(duration, is_sess = 1 AND duration > 0)) AS pos_dur_sum, "
                    "toUInt64(countIf(is_sess = 1 AND duration > 0)) AS pos_dur_cnt"
                )
            else:
                g_sel = ""
                out_kind_expr = "kind"
                out_k_expr = "k"
                out_k_ord_expr = "k_ord"
                outer_group_sql = "GROUP BY kind, k, k_ord"
                outer_where_sql = ""
                use_g_kind_guard = False
                pos_dur_cols = "toFloat64(0) AS pos_dur_sum, toUInt64(0) AS pos_dur_cnt"

            outer_selects: list[str] = []
            if g_sel:
                outer_selects.append(g_sel)
            outer_selects.append(f"{out_kind_expr} AS out_kind")
            outer_selects.append(f"{out_k_expr} AS out_k")
            if need_content_sess or need_asn_sess:
                outer_selects.append(f"{out_k_ord_expr} AS out_k_ord")
            outer_selects.append("toUInt64(count()) AS session_count")
            outer_selects.append(
                "toUInt64(sum(had_reb)) AS rebuffer_sessions" if need_bs_agg else "toUInt64(0) AS rebuffer_sessions"
            )
            kind_is_bd_metric = (
                "g_kind = 0 AND kind IN ('content', 'asn')"
                if use_g_kind_guard
                else ("kind IN ('content', 'asn')" if has_row_branch else "")
            )
            outer_selects.append(
                f"if({kind_is_bd_metric}, toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)), {null_f64}) AS rebuffer_rate"
                if need_bs_agg and kind_is_bd_metric
                else f"{null_f64} AS rebuffer_rate"
            )
            if need_br_bl_agg and kind_is_bd_metric:
                br_ratio = f"toNullable(sum({br_sum_col}) / nullIf(sum({br_cnt_col}), 0))"
                bl_ratio = f"toNullable(sum({bl_sum_col}) / nullIf(sum({bl_cnt_col}), 0))"
                outer_selects.append(f"if({kind_is_bd_metric}, {br_ratio}, {null_f64}) AS {br_alias}")
                outer_selects.append(f"if({kind_is_bd_metric}, {bl_ratio}, {null_f64}) AS {bl_alias}")
            else:
                outer_selects.append(f"{null_f64} AS {br_alias}")
                outer_selects.append(f"{null_f64} AS {bl_alias}")
            outer_selects.append(f"{null_f64} AS {mtp_alias}")
            outer_selects.append(pos_dur_cols)
            if ladder_tiers:
                outer_selects.append(ladder_cnt_cols.lstrip(", "))

            outer_body = (
                f"SELECT {', '.join(outer_selects)} FROM ({mid_sql}) {outer_where_sql} {outer_group_sql}".strip()
            )
            final_cols = [
                "out_kind AS kind",
                "out_k AS k",
                "session_count",
                "rebuffer_sessions",
                "rebuffer_rate",
                br_alias,
                bl_alias,
                mtp_alias,
                "pos_dur_sum",
                "pos_dur_cnt",
                *(f"_l{tier}" for tier in ladder_tiers),
            ]
            if need_content_sess or need_asn_sess:
                ranked_cols = [
                    "out_kind",
                    "out_k",
                    "session_count",
                    "rebuffer_sessions",
                    "rebuffer_rate",
                    br_alias,
                    bl_alias,
                    mtp_alias,
                    "pos_dur_sum",
                    "pos_dur_cnt",
                    *(f"_l{tier}" for tier in ladder_tiers),
                    "row_number() OVER (PARTITION BY out_kind ORDER BY session_count DESC, out_k_ord ASC, out_k ASC) AS rn",
                ]
                fused_body = (
                    f"SELECT {', '.join(final_cols)} FROM ("
                    f"SELECT {', '.join(ranked_cols)} FROM ({outer_body})"
                    ") WHERE kind NOT IN ('content', 'asn') OR rn <= {top_n:UInt32}"
                )
            else:
                fused_body = f"SELECT {', '.join(final_cols)} FROM ({outer_body})"

            if has_sess_life_or_ts and has_scalar_bd:
                fused_tag_prefix = "/* cmcd_rollup:sessions_life_ts */ /* cmcd_rollup:session_breakdowns:scalar */"
                fused_task_name = "sessions_and_breakdowns"
            elif has_sess_life_or_ts:
                fused_tag_prefix = "/* cmcd_rollup:sessions_life_ts */"
                fused_task_name = "sessions_life_ts"
            elif not need_country_sess and len(scalar_bd_tags) == 1:
                fused_tag_prefix = f"/* cmcd_rollup:{scalar_bd_tags[0]} */"
                fused_task_name = scalar_bd_tags[0]
            else:
                fused_tag_prefix = "/* cmcd_rollup:session_breakdowns:scalar */"
                fused_task_name = "session_breakdowns_scalar"
            fused_sql = f"{fused_tag_prefix} {fused_body}"

            def _run_fused_scalar(sql_text: str = fused_sql, inc_life: bool = has_sess_life_or_ts) -> dict[str, Any]:
                return _unpack_session_rows(execute(sql_text, params), include_life=inc_life)

            tasks.append((fused_task_name, _run_fused_scalar))
    else:
        # Split-table path (session_hourly_plan is not None): keep separate tagged queries
        # so sealed core/country/asn tables serve their respective sections cleanly.
        if need_sess_ts or need_sess_life:
            ts_bucket_expr = "toUInt32(toUnixTimestamp(toStartOfInterval(bucket_start, INTERVAL {bucket_seconds:UInt32} SECOND))) AS bucket_ts"
            if need_sess_ts and need_sess_life:
                int_src = _core_session_src(
                    f"{ts_bucket_expr}, sid_h, first_ts_ms, last_ts_ms, bs_true_cnt{ladder_col_sql}",
                    f"{ts_bucket_expr}, sid_h, toInt64(first_ts_ms) AS first_ts_ms, toInt64(last_ts_ms) AS last_ts_ms, "
                    f"{_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt', weighted_only=weighted_only)}{ladder_col_sql}",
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

                inner_gs = (
                    "SELECT grouping(bucket_ts) AS is_sess, bucket_ts, "
                    "min(first_ts_ms) AS first_ts_ms, max(last_ts_ms) AS last_ts_ms, "
                    f"toUInt8(max(bs_true_cnt) > 0) AS had_reb{ladder_agg_sql} "
                    f"FROM ({life_src}) GROUP BY GROUPING SETS ((bucket_ts, sid_h), (sid_h))"
                )
                mid_life_cols = [
                    "is_sess",
                    "bucket_ts",
                    "had_reb",
                    "if(is_sess = 1, (last_ts_ms - first_ts_ms) / 1000.0, 0.0) AS duration",
                ]
                if ladder_tiers:
                    mid_life_cols.append("ladder_mask AS sess_ladder")
                if req_ts["sessions_ts"]:
                    mid_life_cols.append(f"if(is_sess = 1, {new_bkt_expr}, toUInt32(0)) AS new_bkt")
                if want_duration_dist:
                    mid_life_cols.append(f"if(is_sess = 1, {dur_bkt_ms_expr}, toUInt8(0)) AS dur_bkt")
                want_overall_row = want_overview or bool(ladder_tiers)
                outer_gsets = ["(is_sess, bucket_ts)"]
                g_selects = ["grouping(bucket_ts) AS g_ts"]
                kind_arms = ["g_ts = 0, 'ts'"]
                k_arms = ["g_ts = 0, toString(bucket_ts)"]
                having_arms = ["(g_ts = 0 AND is_sess = 0)"]
                active_g_vars = ["g_ts"]
                if req_ts["sessions_ts"]:
                    outer_gsets.append("(is_sess, new_bkt)")
                    g_selects.append("grouping(new_bkt) AS g_nb")
                    active_g_vars.append("g_nb")
                    kind_arms.append("g_nb = 0, 'new_sessions'")
                    k_arms.append("g_nb = 0, toString(new_bkt)")
                    having_arms.append("(g_nb = 0 AND is_sess = 1)")
                if want_duration_dist:
                    outer_gsets.append("(is_sess, dur_bkt)")
                    g_selects.append("grouping(dur_bkt) AS g_db")
                    active_g_vars.append("g_db")
                    kind_arms.append("g_db = 0, 'duration'")
                    k_arms.append("g_db = 0, toString(dur_bkt)")
                    having_arms.append("(g_db = 0 AND is_sess = 1)")
                if want_overall_row:
                    outer_gsets.append("(is_sess)")
                    overall_cond = " AND ".join(f"{gv} = 1" for gv in active_g_vars)
                    having_arms.append(f"({overall_cond} AND is_sess = 1)")
                    kind_sql = f"multiIf({', '.join(kind_arms)}, 'overall')"
                    k_sql = f"multiIf({', '.join(k_arms)}, '')"
                else:
                    kind_sql = f"multiIf({', '.join(kind_arms[:-1])}, {kind_arms[-1].split(', ', 1)[1]})"
                    k_sql = f"multiIf({', '.join(k_arms[:-1])}, {k_arms[-1].split(', ', 1)[1]})"
                sessions_life_ts_sql = (
                    f"/* cmcd_rollup:sessions_life_ts */ SELECT {', '.join(g_selects)}, "
                    f"{kind_sql} AS kind, {k_sql} AS k, "
                    "toUInt64(count()) AS session_count, toUInt64(sum(had_reb)) AS rebuffer_sessions, "
                    "toFloat64(sumIf(duration, is_sess = 1 AND duration > 0)) AS pos_dur_sum, "
                    f"toUInt64(countIf(is_sess = 1 AND duration > 0)) AS pos_dur_cnt{ladder_cnt_cols} "
                    f"FROM (SELECT {', '.join(mid_life_cols)} FROM ({inner_gs})) "
                    f"GROUP BY GROUPING SETS ({', '.join(outer_gsets)}) "
                    f"HAVING {' OR '.join(having_arms)}"
                )
            elif need_sess_ts:
                int_src = _core_session_src(
                    f"{ts_bucket_expr}, sid_h, bs_true_cnt",
                    f"{ts_bucket_expr}, sid_h, {_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt', weighted_only=weighted_only)}",
                )
                if edge_sess_stitch and raw_gap_sessions_sql_fn is not None:
                    edge_ev = raw_gap_sessions_sql_fn(edge_spans, ["ts", "sid", "bs"])
                    edge_src = (
                        f"SELECT toUInt32(bucket_ts) AS bucket_ts, {_blake2b_64_be_sql('sid')} AS sid_h, bs_true_cnt FROM ("
                        "SELECT toUnixTimestamp(toStartOfInterval(ts, INTERVAL {bucket_seconds:UInt32} SECOND)) AS bucket_ts, "
                        "sid, toFloat64(sumIf(sample_w, bs = 1)) AS bs_true_cnt "
                        f"FROM ({edge_ev}) GROUP BY bucket_ts, sid)"
                    )
                    life_src = f"{int_src} UNION ALL {edge_src}"
                else:
                    life_src = int_src
                sessions_life_ts_sql = (
                    "/* cmcd_rollup:sessions_life_ts */ SELECT 'ts' AS kind, toString(bucket_ts) AS k, "
                    "toUInt64(count()) AS session_count, toUInt64(sum(had_reb)) AS rebuffer_sessions, "
                    "toFloat64(0) AS pos_dur_sum, toUInt64(0) AS pos_dur_cnt "
                    "FROM (SELECT bucket_ts, sid_h, toUInt8(max(bs_true_cnt) > 0) AS had_reb "
                    f"FROM ({life_src}) GROUP BY bucket_ts, sid_h) GROUP BY bucket_ts"
                )
            else:
                int_src = _core_session_src(
                    f"sid_h, first_ts_ms, last_ts_ms, bs_true_cnt{ladder_col_sql}",
                    "sid_h, toInt64(first_ts_ms) AS first_ts_ms, toInt64(last_ts_ms) AS last_ts_ms, "
                    f"{_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt', weighted_only=weighted_only)}{ladder_col_sql}",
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
                sess_src_sql = (
                    "SELECT min(first_ts_ms) AS first_ts_ms, "
                    "(max(last_ts_ms) - min(first_ts_ms)) / 1000.0 AS duration, "
                    f"toUInt8(max(bs_true_cnt) > 0) AS had_reb"
                    f"{', groupBitOr(ladder_mask) AS sess_ladder' if ladder_tiers else ''} "
                    f"FROM ({life_src}) GROUP BY sid_h"
                )
                want_overall_row = want_overview or bool(ladder_tiers)
                sess_gsets: list[str] = []
                sess_key_cols: list[str] = []
                kind_arms = []
                k_arms = []
                if req_ts["sessions_ts"]:
                    sess_gsets.append("(new_bkt)")
                    sess_key_cols.append(f"{new_bkt_expr} AS new_bkt")
                    kind_arms.append("grouping(new_bkt) = 0, 'new_sessions'")
                    k_arms.append("grouping(new_bkt) = 0, toString(new_bkt)")
                if want_duration_dist:
                    sess_gsets.append("(dur_bkt)")
                    sess_key_cols.append(
                        "toUInt8(multiIf(duration < 30, 1, duration < 120, 2, "
                        "duration < 300, 3, duration < 600, 4, duration < 1800, 5, duration < 3600, 6, 7)) AS dur_bkt"
                    )
                    kind_arms.append("grouping(dur_bkt) = 0, 'duration'")
                    k_arms.append("grouping(dur_bkt) = 0, toString(dur_bkt)")
                if want_overall_row:
                    sess_gsets.append("()")
                if len(sess_gsets) == 1 and sess_gsets[0] == "()":
                    kind_sql, k_sql, sess_group_clause = "'overall'", "''", ""
                elif len(sess_gsets) == 1:
                    only_kind = "new_sessions" if req_ts["sessions_ts"] else "duration"
                    only_key = "new_bkt" if req_ts["sessions_ts"] else "dur_bkt"
                    kind_sql, k_sql, sess_group_clause = (
                        f"'{only_kind}'",
                        f"toString({only_key})",
                        f"GROUP BY {only_key}",
                    )
                else:
                    if want_overall_row:
                        kind_sql = f"multiIf({', '.join(kind_arms)}, 'overall')"
                        k_sql = f"multiIf({', '.join(k_arms)}, '')"
                    else:
                        kind_sql = f"multiIf({kind_arms[0]}, 'duration')"
                        k_sql = f"multiIf({k_arms[0]}, toString(dur_bkt))"
                    sess_group_clause = f"GROUP BY GROUPING SETS ({', '.join(sess_gsets)})"
                sess_key_select = f", {', '.join(sess_key_cols)}" if sess_key_cols else ""
                sess_ladder_select = ", sess_ladder" if ladder_tiers else ""
                sessions_life_ts_sql = (
                    f"/* cmcd_rollup:sessions_life_ts */ SELECT {kind_sql} AS kind, {k_sql} AS k, "
                    "toUInt64(count()) AS session_count, toUInt64(sum(had_reb)) AS rebuffer_sessions, "
                    "toFloat64(sumIf(duration, duration > 0)) AS pos_dur_sum, "
                    f"toUInt64(countIf(duration > 0)) AS pos_dur_cnt{ladder_cnt_cols_direct} "
                    f"FROM (SELECT duration, had_reb{sess_ladder_select}{sess_key_select} "
                    f"FROM ({sess_src_sql})) {sess_group_clause}"
                )

            def _run_sessions_life_ts(sql_text: str = sessions_life_ts_sql) -> dict[str, Any]:
                return _unpack_session_rows(execute(sql_text, params), include_life=True)

            tasks.append(("sessions_life_ts", _run_sessions_life_ts))

        bd_branches: list[tuple[str, str]] = []

        def _bd_br_bl_src(dims: tuple[str, ...], where_cond: str) -> str:
            dim_sql = ", ".join(dims)
            sealed_cols = f"{dim_sql}, sid_h, bs_true_cnt, {br_sum_col}, {br_cnt_col}, {bl_sum_col}, {bl_cnt_col}"
            minute_cols = (
                f"{dim_sql}, sid_h, {_cmcd_gated_col('bs_true_cnt', alias='bs_true_cnt', weighted_only=weighted_only)}, "
                f"{_cmcd_gated_col(br_sum_col, alias=br_sum_col, is_float=True, weighted_only=weighted_only)}, "
                f"{_cmcd_gated_col(br_cnt_col, alias=br_cnt_col, weighted_only=weighted_only)}, "
                f"{_cmcd_gated_col(bl_sum_col, alias=bl_sum_col, is_float=True, weighted_only=weighted_only)}, "
                f"{_cmcd_gated_col(bl_cnt_col, alias=bl_cnt_col, weighted_only=weighted_only)}"
            )
            if dims == ("asn",):
                int_sql = _split_hourly_session_src(
                    CMCD_SESSION_HOURLY_ASN_V1_TABLE, sealed_cols, minute_cols, where_cond
                )
            elif dims == ("cid",):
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
                "SELECT 'asn' AS kind, toString(asn) AS k, session_count, rebuffer_rate, "
                f"{br_alias}, {bl_alias}, {null_f64} AS {mtp_alias} "
                "FROM (SELECT asn, toUInt64(count()) AS session_count, "
                "toNullable(sum(had_reb) * 100.0 / nullIf(count(), 0)) AS rebuffer_rate, "
                f"toNullable(sum({br_sum_col}) / nullIf(sum({br_cnt_col}), 0)) AS {br_alias}, "
                f"toNullable(sum({bl_sum_col}) / nullIf(sum({bl_cnt_col}), 0)) AS {bl_alias} "
                "FROM (SELECT asn, sid_h, max(bs_true_cnt) > 0 AS had_reb, "
                f"sum({br_sum_col}) AS {br_sum_col}, sum({br_cnt_col}) AS {br_cnt_col}, "
                f"sum({bl_sum_col}) AS {bl_sum_col}, sum({bl_cnt_col}) AS {bl_cnt_col} "
                f"FROM ({_bd_br_bl_src(('asn',), 'asn > 0')}) "
                "GROUP BY asn, sid_h) GROUP BY asn ORDER BY session_count DESC, asn ASC LIMIT {top_n:UInt32})"
            )
            bd_branches.append(("rebuffer_by_asn", asn_body))
        if need_country_sess:
            bd_branches.append(("rebuffer_by_country", _build_country_body()))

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

        if need_sf_sess and need_st_sess:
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
        elif need_sf_sess:
            sf_src = _bd_sdim_src(("sf",), "sf != ''")
            bd_branches.append(
                (
                    "session_dims",
                    "SELECT 'sf' AS kind, sf AS k, toUInt64(uniqExact(sid_h)) AS session_count, "
                    f"{null_f64} AS rebuffer_rate, {null_f64} AS {br_alias}, {null_f64} AS {bl_alias}, {null_f64} AS {mtp_alias} "
                    f"FROM ({sf_src}) GROUP BY sf",
                )
            )
        elif need_st_sess:
            st_src = _bd_sdim_src(("st",), "st != ''")
            bd_branches.append(
                (
                    "session_dims",
                    "SELECT 'st' AS kind, st AS k, toUInt64(uniqExact(sid_h)) AS session_count, "
                    f"{null_f64} AS rebuffer_rate, {null_f64} AS {br_alias}, {null_f64} AS {bl_alias}, {null_f64} AS {mtp_alias} "
                    f"FROM ({st_src}) GROUP BY st",
                )
            )

        for bd_tag, bd_sql_body in bd_branches:
            bd_sql = f"/* cmcd_rollup:{bd_tag} */ {bd_sql_body}"

            def _run_one_breakdown(sql_text: str = bd_sql) -> dict[str, Any]:
                return _unpack_session_rows(execute(sql_text, params), include_life=False)

            tasks.append((bd_tag, _run_one_breakdown))

    raw_results: dict[str, Any] = {}
    parallel_out = trace.run_parallel(
        tasks,
        source=lambda key: (
            "projected_fact"
            if key in ("top_content_raw", "gap_summary", "gap_dims", "raw_non_additive")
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
    gap_bl_maps: dict[str, list[Any]] = {}
    gap_mtp_maps: dict[str, list[Any]] = {}
    if gap_bucket_epochs:
        for r in sum_ts_rows:
            if int(r["bucket_ts"]) in gap_bucket_epochs:
                b_key = format_bucket_ts(r["bucket_ts"])
                gap_bl_maps[b_key] = [r.get("_bl_gap_m")]
                gap_mtp_maps[b_key] = [r.get("_mtp_gap_m")]
    for g_row in raw_results.get("_gap_summary_ts") or []:
        b_key = format_bucket_ts(g_row["bucket_ts"])
        if b_key in by_sum_bucket:
            by_sum_bucket[b_key] = _merge_additive_rows(by_sum_bucket[b_key], g_row)
            if gap_bucket_epochs and int(g_row["bucket_ts"]) in gap_bucket_epochs:
                gap_bl_maps.setdefault(b_key, []).append(g_row.get("_bl_gap_m"))
                gap_mtp_maps.setdefault(b_key, []).append(g_row.get("_mtp_gap_m"))
        else:
            by_sum_bucket[b_key] = dict(g_row)
            if gap_bucket_epochs and int(g_row["bucket_ts"]) in gap_bucket_epochs:
                gap_bl_maps[b_key] = [g_row.get("_bl_gap_m")]
                gap_mtp_maps[b_key] = [g_row.get("_mtp_gap_m")]
    if gap_bucket_epochs:
        if req_ts["buffer_health_ts"] and has["bl"]:
            q_col = "_bl_q" if has_video_filter else "_bl_q_all"
            for b_key, maps in gap_bl_maps.items():
                by_sum_bucket[b_key][q_col] = _exact_hist_cdf_from_maps(maps, (0.5, 0.95))
        if req_ts["throughput_ts"] and has["mtp"]:
            q_col = "_mtp_q" if has_video_filter else "_mtp_q_all"
            for b_key, maps in gap_mtp_maps.items():
                by_sum_bucket[b_key][q_col] = _exact_hist_cdf_from_maps(maps, (0.5, 0.95, 0.99))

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
